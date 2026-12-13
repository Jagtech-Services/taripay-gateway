package eventwatcher

import (
	"context"
	"errors"
	"fmt"
	"log"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/Jagtech-Services/taripay-gateway/internal/invoice"
	"github.com/Jagtech-Services/taripay-gateway/internal/ootle"
)

// ListOotleOutputsFunc returns the outputs the merchant's Ootle wallet has received
// in the resource invoices are paid in (ootle.Client.ListOutputs bound to the
// configured resource and account) for which keep returns true, calling keep once
// for each output in the order it reads them. A nil keep keeps every output.
//
// Anyone can add outputs to the wallet's list, so what a poll holds must not grow
// with it. The poller's keep (outputSieve) drops, as the list is read, every output
// it would skip anyway: one that carries no invoice payment ID, has no value, or is
// unchanged since the poller last fed it through the ledger. It takes the others
// itself, in batches, and returns false for them too: a batch is checked against
// the database in one query, and only outputs whose payment ID belongs to an
// invoice are kept. So the list function returns nothing to the poller, and holds
// nothing for it.
type ListOotleOutputsFunc func(ctx context.Context, keep func(ootle.Output) bool) ([]ootle.Output, error)

// ootleLookupBatch is how many listed outputs the poller collects before it asks
// the database, in one query, which of their payment IDs belong to an invoice
// (outputSieve). It bounds the outputs a poll holds that may turn out to match no
// invoice. Not a policy value: a few hundred kilobytes of outputs, one query of a
// thousand indexed IDs.
const ootleLookupBatch = 1000

// OotlePoller finds payments to Ootle invoices. The Ootle wallet daemon has no
// per-payment lookup, so each pass lists the wallet's received outputs and feeds
// every one that carries an invoice's payment ID as its destination tag through
// the same ledger and lifecycle rules as a layer-1 payment (applyChainTransaction):
// part payments, top-ups, overpayments and late payments all behave the same on
// both chains. The output's ID is its ledger transaction ID, so an output is
// counted once however often it is listed.
//
// An OotlePoller is not safe for concurrent use; run one Poll at a time.
type OotlePoller struct {
	watcher *Watcher
	list    ListOotleOutputsFunc
	// resource is the resource Ootle invoices are paid in (WithResource); an output
	// listed in another is not counted. Empty skips that check.
	resource string
	// applied remembers, per output ID, the state last fed through the ledger, so
	// an unchanged output costs no database work on later passes. It is only a
	// cache: after a restart every output is fed through again, which the ledger
	// makes harmless.
	applied map[string]string
	// heldBack remembers, per output ID, the date the poll that first saw an output
	// gave it, for an output held back because its invoice was waiting for a wallet
	// check (errHeldForWallet). Later polls date it the same way, not as an output
	// they have just found: the poll that counts and releases the invoice moves the
	// date new outputs get later, and the output had been listed before that.
	heldBack map[string]time.Time
	// lastComplete is when the pass new outputs are dated by started (see Poll): the
	// last pass that listed and recorded every output and counted, in this run of
	// the gateway or (stored in the database) an earlier one; until one has, the
	// first pass since the gateway started that listed the wallet's outputs; zero
	// before that.
	lastComplete time.Time
	// loaded reports that the start of the last counted pass of an earlier run has
	// been read from the database; fromEarlierRun, that lastComplete is still that
	// value, or the fallback loadLastCounted used (for the log).
	loaded, fromEarlierRun bool
	// earlierRunText names the value lastComplete was loaded from (for the log).
	earlierRunText string
	// completedBefore reports that a pass has completed since the gateway started
	// (for the log).
	completedBefore bool
	// answeringSince is when the first pass of the current run of passes in which
	// the daemon answered started; zero after a pass in which it did not.
	answeringSince time.Time
	// recovering reports that complete passes are not counting yet because the
	// daemon has only just answered again (for the log).
	recovering bool
}

// NewOotlePoller builds a poller that records what list returns against w's
// invoices.
func (w *Watcher) NewOotlePoller(list ListOotleOutputsFunc) *OotlePoller {
	w.ootleView.mu.Lock()
	w.ootleView.polled = true
	w.ootleView.mu.Unlock()
	return &OotlePoller{watcher: w, list: list, applied: map[string]string{}, heldBack: map[string]time.Time{}}
}

// WithResource makes the poller count only outputs the daemon lists in resource,
// the resource Ootle invoices are paid in. The daemon is asked for that resource
// alone, so this is a second check, in case it ever answers with another.
func (p *OotlePoller) WithResource(resource string) *OotlePoller {
	p.resource = resource
	return p
}

// ootleOutputStatus maps a wallet output to the ledger's transaction status.
//
// Ootle finalises a transaction when it commits; there is no confirmation depth
// to wait for, so an output the wallet reports on chain is confirmed. A spent or
// burnt output was necessarily on chain first (the merchant has since moved it),
// so it stays confirmed. "Invalid" is the wallet's word for an output that will
// never be spendable, treated like a rejected layer-1 transaction. Anything else
// is known to the wallet but not yet on chain.
//
// That holds only for an output the merchant alone can spend. One that is not
// (ootle.Output.CreditProblem: a condition-tree output whose conditions the payer
// can meet, a frozen one, one in another resource) is rejected whatever its status:
// the payer could take it back once the store has shipped, and the wallet would
// then list it as Spent, which must not read as the merchant having moved it.
// resource is the resource invoices are paid in ("" skips that check).
func ootleOutputStatus(o ootle.Output, resource string) string {
	switch {
	case o.CreditProblem(resource) != "":
		return invoice.StatusRejected
	case o.Status == ootle.OutputStatusInvalid:
		return invoice.StatusRejected
	case o.OnChain, o.Status == ootle.OutputStatusSpent, o.Status == ootle.OutputStatusBurnt:
		return invoice.StatusConfirmed
	default:
		return invoice.StatusSeen
	}
}

// Poll runs one pass. It returns how many outputs it fed through the ledger (new
// outputs and ones whose state changed since the last pass, among those whose
// payment ID belongs to an invoice: see outputSieve). A failure on one
// output is retried on the next pass; the pass tries every output, then returns
// one error giving the number that failed and the first failure (like Reconcile,
// so a database outage is not a log line per output per poll), and does not count
// as a complete look at the wallet for the expiry sweep (see walletcheck.go). An output the ledger can never record
// (neverRecordable) is the exception: it is logged for manual review and skipped,
// and does not stop the pass counting. An output first seen after the deadline of
// an invoice the expiry sweep is holding, or after the expires_at of one the settle
// grace keeps open for an on-time payment, is not a failure either: it is left for
// a pass after the invoice has been decided (errHeldForWallet), and keeps the date
// the pass that first saw it gave it. Nor is an output whose payment ID matches no
// invoice in this database: it is set aside as the list is read (outputSieve,
// which looks payment IDs up a batch at a time), and its payment ID is logged once
// per run of the gateway, together with the others the pass met (unknownPayments).
// A failure to list the wallet's outputs, or to look their payment IDs up, fails
// the pass before anything is recorded.
//
// An output this pass sees for the first time was not listed when the last
// complete pass that counted listed the wallet's outputs, so it reached the
// daemon's list after that pass started; and the daemon lists an output at most
// the list lag (Watcher.WithOotleListLag) after it commits. So the output committed
// no earlier than the list lag before that pass started, and it is dated then, the
// earliest it can have committed: a payment made before an invoice's deadline is
// not turned into a late one because polls were failing, or because the daemon
// had not scanned it yet. The start of the last pass that counted is kept in the
// database (invoice.Store's SetLastCountedOotlePoll), so the same holds across a
// restart of the gateway: the payer gets the benefit of the doubt for the length
// of the downtime, as for an outage of the daemon. A pass whose start cannot be
// stored does not count.
//
// Those starts come from the gateway's clock. One after the start of the current
// pass means the clock has been set back since (a fast clock corrected, while the
// gateway ran or across a restart): it is logged as a WARNING and replaced by the
// current pass's start, so no output is ever dated after the pass that found it,
// and a pass that counts stores its own start even though it is earlier. Dating
// across a restart trusts the clock that stored the value: once a fast clock has
// stored one, a deadline more than the list lag before the restart cannot be
// judged in the payer's favour.
//
// With no pass that counted stored, but Ootle invoices open (no pass counted in any
// run: a gateway's first run issued them and went down within the list lag), new
// outputs are dated from the creation of the oldest open Ootle invoice, the
// earliest a payment to any of them can have been made. Migration 0009 stores the
// same date when it upgrades a database from a release that did not store the
// start. With neither (the first run of the gateway with Ootle on), new outputs
// are dated the list lag before the first pass since the gateway started that
// listed the wallet's outputs, the date the next pass would give an output it found
// for the first time. An output the first pass lists may have committed long
// before; dating it by that pass's start instead would date a payer whose output
// the daemon had already listed later than one whose output it lists next.
//
// A list that fails may mean the daemon was restarted, and a restarted daemon
// answers before it has finished scanning for outputs it missed. So after a pass
// in which the list failed, complete passes count (move the date new outputs get,
// and count as a look at the wallet for the expiry sweep) only once the daemon has
// answered for the list lag. The same holds when the gateway starts, since the
// daemon may have started with it (a host restart).
func (p *OotlePoller) Poll(ctx context.Context) (int, error) {
	defer p.watcher.unknown.flush(invoice.ChainOotle)
	if !p.loaded {
		if err := p.loadLastCounted(ctx); err != nil {
			return 0, err
		}
	}
	start := time.Now()
	lag := p.watcher.OotleListLag()
	sieve := &outputSieve{p: p, ctx: ctx}
	listed, err := p.list(ctx, sieve.keep)
	if err != nil {
		p.answeringSince = time.Time{}
		return 0, fmt.Errorf("eventwatcher: poll ootle: list outputs: %w", err)
	}
	sieve.flush()
	// A list function that ignores keep returns the outputs itself.
	outputs := append(sieve.kept, listed...)
	if p.answeringSince.IsZero() || p.answeringSince.After(start) {
		p.answeringSince = start
	}
	switch {
	case p.lastComplete.IsZero():
		p.lastComplete = start
	case p.lastComplete.After(start):
		// The clock has been set back since that poll started (corrected
		// while the gateway ran, or across a restart, by NTP or a move to
		// another host). Dated by it, new outputs would be dated after the poll
		// that found them, so later than they can have committed, and the value
		// would stay until real time passed it.
		log.Printf("eventwatcher: poll ootle: WARNING: the date new outputs are dated by, the start of %s (%s), is after this poll started (%s): the clock has been set back since. New outputs are dated by this poll instead; a payment the daemon listed in between may be dated later than it was made", p.datedByText(), p.lastComplete.UTC().Format(time.RFC3339), start.UTC().Format(time.RFC3339))
		p.lastComplete, p.fromEarlierRun = start, false
	}

	if sieve.err != nil {
		// Like an output that could not be recorded: retried on the next poll,
		// which then has the whole list to go through again.
		return 0, fmt.Errorf("eventwatcher: poll ootle: look up which listed outputs carry an invoice's payment ID: %w", sieve.err)
	}

	observedAt := p.lastComplete.Add(-lag)
	applied, failed := 0, 0
	var firstFailure error
	for _, o := range outputs {
		if ctx.Err() != nil {
			return applied, ctx.Err()
		}
		if !p.wanted(o) {
			// The list function is asked to drop these as it reads them; a
			// second check costs nothing.
			continue
		}
		paymentID := string(o.DestinationTag)
		problem := o.CreditProblem(p.resource)
		state := outputState(o, problem)
		walletStatus := fmt.Sprintf("ootle output %s, on chain: %t", o.Status, o.OnChain)
		if problem != "" {
			// Recorded as rejected (ootleOutputStatus), so the ledger and the
			// admin UI show it, and reported for review once it is recorded.
			walletStatus += ", NOT COUNTED: " + problem
		}
		dated, heldBack := p.heldBack[o.ID]
		if !heldBack {
			dated = observedAt
		}
		deliveries, err := p.watcher.applyChainTransaction(ctx, invoice.ChainOotle, paymentID, o.ID, ootleOutputStatus(o, p.resource), walletStatus, o.Value, dated)
		if errors.Is(err, errHeldForWallet) {
			// Late on an invoice expiry is holding, or that the settle grace
			// keeps open: left (uncached) for a poll after the invoice has
			// been decided. Not a failure, or the poll that decides it could
			// never complete. It keeps the date this poll gave it.
			if !heldBack {
				p.heldBack[o.ID] = dated
			}
			continue
		}
		if err != nil && neverRecordable(err) {
			// Retrying cannot help, and counting it as a failure would leave every
			// later poll incomplete: no overdue Ootle invoice would ever expire,
			// none would be issued, and Ootle would be reported down for good. It
			// is reported once per run of the gateway (and again if its state
			// changes) and otherwise left alone.
			log.Printf("eventwatcher: poll ootle: output %s (payment_id=%q, value %d, %s) can never be recorded and is skipped: %v — NEEDS MANUAL REVIEW", o.ID, paymentID, o.Value, walletStatus, err)
			p.applied[o.ID] = state
			delete(p.heldBack, o.ID)
			continue
		}
		if err != nil {
			failed++
			if firstFailure == nil {
				firstFailure = fmt.Errorf("output %s (payment_id=%q): %w", o.ID, paymentID, err)
			}
			continue
		}
		p.applied[o.ID] = state
		delete(p.heldBack, o.ID)
		applied++
		if problem != "" {
			p.reportNotCounted(ctx, o, paymentID, problem)
		}
		p.watcher.attemptAll(ctx, deliveries)
	}
	if failed > 0 {
		return applied, fmt.Errorf("eventwatcher: poll ootle: %d output(s) could not be recorded and will be retried on the next poll (first: %w)", failed, firstFailure)
	}
	counts := start.Sub(p.answeringSince) >= lag
	if counts {
		if err := p.storeCounted(ctx, start); err != nil {
			return applied, err
		}
	}
	p.watcher.noteOotlePoll(start, time.Now(), counts)
	switch {
	case counts:
		if p.recovering {
			p.recovering = false
			log.Printf("eventwatcher: poll ootle: the wallet daemon has answered for %s; Ootle polls count", lag)
		}
		p.lastComplete, p.fromEarlierRun = start, false
	case p.recovering:
	case !p.completedBefore:
		p.recovering = true
		log.Printf("eventwatcher: poll ootle: the wallet daemon answers, but may have started with the gateway and still be scanning for outputs: until it has answered for %s, Ootle invoices past their deadline stay open, and new outputs are dated by %s (started %s)", lag, p.datedByText(), p.lastComplete.UTC().Format(time.RFC3339))
	default:
		p.recovering = true
		log.Printf("eventwatcher: poll ootle: the wallet daemon answers again, but may still be scanning for outputs it missed: until it has answered for %s, Ootle invoices past their deadline stay open, and new outputs are dated by the last poll that counted (started %s)", lag, p.lastComplete.UTC().Format(time.RFC3339))
	}
	p.completedBefore = true
	return applied, nil
}

// wanted reports whether a pass has anything to do with o: it carries an invoice's
// payment ID and a value, and it is new or its state has changed since the poller
// last fed it through the ledger. Every payment ID the gateway issues is a
// canonical UUID string, so anything else is skipped before it costs a database
// call. It is the keep function Poll passes to the list function.
func (p *OotlePoller) wanted(o ootle.Output) bool {
	if !isInvoicePaymentID(string(o.DestinationTag)) || o.Value == 0 {
		return false
	}
	return p.applied[o.ID] != outputState(o, o.CreditProblem(p.resource))
}

// outputSieve is the keep function of one poll (see ListOotleOutputsFunc). It
// collects the outputs the poll wants (OotlePoller.wanted) in batches of
// ootleLookupBatch, asks the database which of their payment IDs belong to an
// invoice (invoice.Store.KnownPaymentIDs), keeps those outputs, and settles the
// others as feeding them through the ledger would have: their payment IDs go to
// the unknown-payment log (unknownPayments) and they are remembered as applied, so
// later polls skip them. Before, every such output was held in full until the list
// had been read and then cost a database transaction of its own, after every
// restart of the gateway: anyone can tag outputs to the merchant's account with
// made-up payment IDs of the right form, and a list of some hundred thousand of
// them took longer than the poll's time limit, so Ootle polls failed (Ootle
// invoices held, none issued, GET /health reporting Ootle down) until enough polls
// had worked through them. Now a poll holds at most one batch of outputs that
// match no invoice, and spends one query per batch on them.
//
// A failed lookup stops the sieve: it takes nothing more, and the poll fails (err)
// and is retried. A poller without an invoice store (tests of the poller's own
// logic) keeps every output it wants.
type outputSieve struct {
	p     *OotlePoller
	ctx   context.Context
	batch []ootle.Output
	kept  []ootle.Output
	err   error
}

// keep takes o if the poll wants it, and always returns false: the sieve holds
// what it keeps itself.
func (s *outputSieve) keep(o ootle.Output) bool {
	if s.err != nil || !s.p.wanted(o) {
		return false
	}
	s.batch = append(s.batch, o)
	if len(s.batch) >= ootleLookupBatch {
		s.flush()
	}
	return false
}

// flush settles the batch: see outputSieve.
func (s *outputSieve) flush() {
	if len(s.batch) == 0 || s.err != nil {
		return
	}
	defer func() { s.batch = s.batch[:0] }()
	store := s.p.watcher.invoiceStore
	if store == nil {
		s.kept = append(s.kept, s.batch...)
		return
	}
	ids := make([]string, 0, len(s.batch))
	for _, o := range s.batch {
		ids = append(ids, string(o.DestinationTag))
	}
	known, err := store.KnownPaymentIDs(s.ctx, ids)
	if err != nil {
		s.err = err
		return
	}
	for _, o := range s.batch {
		paymentID := string(o.DestinationTag)
		if known[paymentID] {
			s.kept = append(s.kept, o)
			continue
		}
		s.p.watcher.unknown.note(invoice.ChainOotle, paymentID, o.ID, strconv.FormatUint(o.Value, 10))
		s.p.applied[o.ID] = outputState(o, o.CreditProblem(s.p.resource))
		delete(s.p.heldBack, o.ID)
	}
}

// outputState is what the poller remembers of an output it has fed through the
// ledger (OotlePoller.applied): a change in any part is fed through again.
func outputState(o ootle.Output, problem string) string {
	return fmt.Sprintf("%s/%t/%s", o.Status, o.OnChain, problem)
}

// datedByText names the poll new outputs are dated by, for the log.
func (p *OotlePoller) datedByText() string {
	if p.fromEarlierRun {
		return p.earlierRunText
	}
	if p.completedBefore {
		return "the last poll that counted"
	}
	return "the first poll since the gateway started"
}

// reportNotCounted logs an output that carries an Ootle invoice's payment ID but is
// not counted as a payment (problem, from ootle.Output.CreditProblem), once per
// state of the output per run of the gateway (the caller's applied cache). An output
// whose payment ID matches no Ootle invoice is left to the unknown-payment log
// (unknown.go), so a flood of such outputs is not a line each.
//
// The ledger never takes back a confirmed transaction (invoice.RecordTransactionTx),
// so an output a release before these checks (8ad504e) had already counted as
// confirmed stays counted and keeps paying its invoice although it is now recorded
// as rejected. That is reported as what it is, PAYMENT COUNTED BEFORE THIS CHECK,
// rather than as not paying the invoice: the order may have shipped against it.
func (p *OotlePoller) reportNotCounted(ctx context.Context, o ootle.Output, paymentID, problem string) {
	store := p.watcher.invoiceStore
	if store == nil {
		return
	}
	inv, err := store.GetByPaymentID(ctx, paymentID)
	switch {
	case errors.Is(err, invoice.ErrNotFound):
		return
	case err != nil:
		log.Printf("eventwatcher: poll ootle: PAYMENT NOT COUNTED: output %s (payment_id=%q, value %d, status %s) is not counted as a payment, because %s; it is recorded as rejected (the invoice could not be read: %v) — NEEDS MANUAL REVIEW", o.ID, paymentID, o.Value, o.Status, problem, err)
		return
	case inv.Chain != invoice.ChainOotle:
		return
	}
	ledger, err := store.TransactionStatus(ctx, inv.ID, o.ID)
	switch {
	case err == nil && ledger == invoice.StatusConfirmed:
		log.Printf("eventwatcher: poll ootle: PAYMENT COUNTED BEFORE THIS CHECK: invoice %s (order_ref=%q, status %q) has an output %s (value %d, status %s) carrying its payment ID that this release would not count as a payment, because %s. An earlier release of the gateway already counted it as confirmed, and it stays counted: it is part of the invoice's amount received, and paid it if that covered the amount. If the order was shipped against it, the merchant may not be able to keep these funds — NEEDS MANUAL REVIEW: check the order, and settle with the customer outside the gateway", inv.ID, inv.OrderRef, inv.Status, o.ID, o.Value, o.Status, problem)
	case err != nil && !errors.Is(err, invoice.ErrNotFound):
		log.Printf("eventwatcher: poll ootle: PAYMENT NOT COUNTED: invoice %s (order_ref=%q, status %q) has an output %s (value %d, status %s) carrying its payment ID that is not counted as a payment, because %s. It is recorded as rejected, unless an earlier release already counted it as confirmed, which then stays counted (the ledger could not be read to tell: %v). Do not ship against it — NEEDS MANUAL REVIEW: check the invoice's ledger in the admin UI, and settle with the customer outside the gateway", inv.ID, inv.OrderRef, inv.Status, o.ID, o.Value, o.Status, problem, err)
	default:
		log.Printf("eventwatcher: poll ootle: PAYMENT NOT COUNTED: invoice %s (order_ref=%q, status %q) has an output %s (value %d, status %s) carrying its payment ID that is not counted as a payment, because %s. It is recorded as rejected and does not pay the invoice. Do not ship against it — NEEDS MANUAL REVIEW: settle with the customer outside the gateway", inv.ID, inv.OrderRef, inv.Status, o.ID, o.Value, o.Status, problem)
	}
}

// loadLastCounted reads the start of the last pass that counted in an earlier run
// of the gateway, if one was stored, as the time new outputs are dated by; if none
// was, the creation of the oldest open Ootle invoice (see Poll). A watcher without
// an invoice store (tests of the poller's own logic) has neither.
func (p *OotlePoller) loadLastCounted(ctx context.Context) error {
	if store := p.watcher.invoiceStore; store != nil {
		at, err := store.LastCountedOotlePoll(ctx)
		if err != nil {
			return fmt.Errorf("eventwatcher: poll ootle: %w", err)
		}
		// After an upgrade (migration 0009) the stored value is the oldest open
		// Ootle invoice's creation instead.
		text := "the last poll that counted before the gateway started (or, after an upgrade, the creation of the oldest open Ootle invoice)"
		if at.IsZero() {
			if at, err = store.OldestOpenCreatedAt(ctx, invoice.ChainOotle); err != nil {
				return fmt.Errorf("eventwatcher: poll ootle: %w", err)
			}
			text = "the creation of the oldest open Ootle invoice (no poll that counted has been stored)"
		}
		if !at.IsZero() {
			p.lastComplete, p.fromEarlierRun, p.earlierRunText = at, true, text
		}
	}
	p.loaded = true
	return nil
}

// storeCounted stores start as the start of the last pass that counted, so a later
// run of the gateway dates new outputs by it.
func (p *OotlePoller) storeCounted(ctx context.Context, start time.Time) error {
	if store := p.watcher.invoiceStore; store != nil {
		if err := store.SetLastCountedOotlePoll(ctx, start); err != nil {
			return fmt.Errorf("eventwatcher: poll ootle: the poll is complete but does not count, as when it started could not be stored: %w", err)
		}
	}
	return nil
}

// neverRecordable reports whether err, from recording one output, will recur however
// often the output is retried, so the output must be set aside rather than leave
// every later poll incomplete. That is so when the ledger refuses the transaction
// itself (invoice.ErrInvalidTransaction: a value beyond the BIGINT column, which a
// 64-bit Ootle output in a resource with many decimals can carry), or when the
// database rejects a value the output brings (SQLSTATE class 22, "data exception":
// for example an invoice total that would overflow BIGINT, or text it cannot
// store). Anything else (the database unreachable, a missing table, a timeout, a
// serialization failure) may pass on a later poll.
func neverRecordable(err error) bool {
	if errors.Is(err, invoice.ErrInvalidTransaction) {
		return true
	}
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && strings.HasPrefix(pgErr.Code, "22")
}

// isInvoicePaymentID reports whether s can be an invoice's payment ID: the
// canonical (lower-case, hyphenated) string form of a UUID, which is the only form
// the gateway issues (invoice.Store). Anything else — including tags carrying a
// NUL byte, which the database would reject on every pass — is not an invoice
// payment.
func isInvoicePaymentID(s string) bool {
	id, err := uuid.Parse(s)
	return err == nil && id.String() == s
}
