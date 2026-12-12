package eventwatcher

import (
	"context"
	"errors"
	"fmt"
	"log"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/Jagtech-Services/taripay-gateway/internal/invoice"
	"github.com/Jagtech-Services/taripay-gateway/internal/ootle"
)

// ListOotleOutputsFunc returns every output the merchant's Ootle wallet has
// received in the resource invoices are paid in (ootle.Client.ListOutputs bound to
// the configured resource and account).
type ListOotleOutputsFunc func(ctx context.Context) ([]ootle.Output, error)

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
	// applied remembers, per output ID, the state last fed through the ledger, so
	// an unchanged output costs no database work on later passes. It is only a
	// cache: after a restart every output is fed through again, which the ledger
	// makes harmless.
	applied map[string]string
	// lastComplete is when the last pass that listed and recorded every output
	// started; zero until the first one.
	lastComplete time.Time
}

// NewOotlePoller builds a poller that records what list returns against w's
// invoices.
func (w *Watcher) NewOotlePoller(list ListOotleOutputsFunc) *OotlePoller {
	w.ootleView.mu.Lock()
	w.ootleView.watched = true
	w.ootleView.mu.Unlock()
	return &OotlePoller{watcher: w, list: list, applied: map[string]string{}}
}

// ootleOutputStatus maps a wallet output to the ledger's transaction status.
//
// Ootle finalises a transaction when it commits; there is no confirmation depth
// to wait for, so an output the wallet reports on chain is confirmed. A spent or
// burnt output was necessarily on chain first (the merchant has since moved it),
// so it stays confirmed. "Invalid" is the wallet's word for an output that will
// never be spendable, treated like a rejected layer-1 transaction. Anything else
// is known to the wallet but not yet on chain.
func ootleOutputStatus(o ootle.Output) string {
	switch {
	case o.Status == ootle.OutputStatusInvalid:
		return invoice.StatusRejected
	case o.OnChain, o.Status == ootle.OutputStatusSpent, o.Status == ootle.OutputStatusBurnt:
		return invoice.StatusConfirmed
	default:
		return invoice.StatusSeen
	}
}

// Poll runs one pass. It returns how many outputs it fed through the ledger (new
// outputs and ones whose state changed since the last pass). A failure on one
// output is logged and retried on the next pass; the pass then returns an error
// after trying every output, and does not count as a complete look at the wallet
// for the expiry sweep (see walletcheck.go). An output the ledger can never record
// (neverRecordable) is the exception: it is logged for manual review and skipped,
// and does not stop the pass counting. An output first seen after the deadline of
// an invoice the expiry sweep is holding is not a failure either: it is left for a
// pass after the invoice has been decided (errHeldForWallet). A failure to list
// the wallet's outputs is returned at once.
//
// An output this pass sees for the first time was not in the wallet when the last
// complete pass listed its outputs, so it arrived after that pass started. It is
// dated at that time, the earliest it can have arrived: while polls are failing,
// a payment made before an invoice's deadline is not turned into a late one just
// because the gateway could not see it. On the first pass after the gateway starts
// there is no such time, and new outputs are dated now.
func (p *OotlePoller) Poll(ctx context.Context) (int, error) {
	start := time.Now()
	outputs, err := p.list(ctx)
	if err != nil {
		return 0, fmt.Errorf("eventwatcher: poll ootle: list outputs: %w", err)
	}

	observedAt := p.lastComplete
	applied, failed := 0, 0
	for _, o := range outputs {
		if ctx.Err() != nil {
			return applied, ctx.Err()
		}
		paymentID := string(o.DestinationTag)
		if !isInvoicePaymentID(paymentID) || o.Value == 0 {
			// Not addressed to an invoice (or nothing to record). Every payment
			// ID the gateway issues is a canonical UUID string, so anything else
			// is skipped before it costs a database call.
			continue
		}
		state := fmt.Sprintf("%s/%t", o.Status, o.OnChain)
		if p.applied[o.ID] == state {
			continue
		}
		walletStatus := fmt.Sprintf("ootle output %s, on chain: %t", o.Status, o.OnChain)
		deliveries, err := p.watcher.applyChainTransaction(ctx, invoice.ChainOotle, paymentID, o.ID, ootleOutputStatus(o), walletStatus, o.Value, observedAt)
		if errors.Is(err, errHeldForWallet) {
			// Late on an invoice expiry is holding: left (uncached) for a
			// poll after the invoice has been decided. Not a failure, or the
			// poll that decides it could never complete.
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
			continue
		}
		if err != nil {
			failed++
			log.Printf("eventwatcher: poll ootle: apply output %s (payment_id=%q): %v (will retry next pass)", o.ID, paymentID, err)
			continue
		}
		p.applied[o.ID] = state
		applied++
		p.watcher.attemptAll(ctx, deliveries)
	}
	if failed > 0 {
		return applied, fmt.Errorf("eventwatcher: poll ootle: %d output(s) could not be recorded", failed)
	}
	p.lastComplete = start
	p.watcher.noteOotlePoll(start)
	return applied, nil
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
