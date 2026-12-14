// Package eventwatcher implements Phase 1b's background loop: consuming the wallet's
// live transaction-event stream and updating invoice status accordingly, firing a
// webhook exactly once per invoice-status transition.
package eventwatcher

import (
	"context"
	"errors"
	"fmt"
	"log"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/Jagtech-Services/go-tari-grpc-lib/v3/tari_generated"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/Jagtech-Services/taripay-gateway/internal/invoice"
	"github.com/Jagtech-Services/taripay-gateway/internal/webhook"
)

// EventSourceFunc matches (*walletGRPC.Client).StreamTransactionEvents' exact
// signature, which the gateway passes in as it is. Tests inject a fake event source
// instead of the real method so they never touch a real wallet gRPC connection —
// same DI pattern Phase 1a used for invoice.Store's ResolveAddressFunc.
type EventSourceFunc func(ctx context.Context) (<-chan *tari_generated.TransactionEventResponse, <-chan error)

// transactionEventDirectionInbound is the wire value tari_generated.TransactionEvent.Direction
// (populated by StreamTransactionEvents) uses for an inbound payment: the short
// form "Inbound".
//
// This is DELIBERATELY NOT the same as the long enum-name form
// ("TRANSACTION_DIRECTION_INBOUND") that tari_generated.TransactionInfo.Direction
// (a different generated struct, populated by GetCompletedTransactions /
// GetBlockHeightTransactions) uses. Both fields represent "is this an inbound
// payment?", and it looks like they should share a wire format, but they don't:
//
//   - TransactionEvent.Direction/Status are plain proto `string` fields, and
//     minotari_console_wallet's gRPC server (applications/minotari_console_wallet/
//     src/grpc/mod.rs's convert_to_transaction_event) populates them by calling
//     `.to_string()` on the wallet's internal Rust TransactionDirection/
//     LegacyTransactionStatus enums, whose Display impls emit short, human-readable
//     forms ("Inbound", "Outbound"; "Mined Confirmed", "One-Sided Confirmed", etc.).
//   - TransactionInfo.Direction/Status ARE real proto enums (TransactionDirection/
//     TransactionStatus from wallet.proto), which protobuf/grpc serialize as their
//     full enum-name form ("TRANSACTION_DIRECTION_INBOUND",
//     "TRANSACTION_STATUS_MINED_CONFIRMED").
//
// Confirmed live on 2026-09-13 against a real minotari_console_wallet (Esmeralda
// testnet): a genuine inbound one-sided payment made StreamTransactionEvents emit
// direction: "Inbound", while GetCompletedTransactions for the SAME transaction
// returned direction: "TRANSACTION_DIRECTION_INBOUND" on TransactionInfo. Also cross-
// checked against minotari_console_wallet's own source
// (base_layer/common_types/src/transaction.rs's `impl Display for
// TransactionDirection`, which only ever emits "Inbound"/"Outbound"/"Unknown" — never
// the TRANSACTION_DIRECTION_* form). Do NOT add the long form here: this specific
// field/RPC never emits it, and doing so would just resurrect the confusion that
// caused this bug.
const transactionEventDirectionInbound = "Inbound"

// Watcher consumes a wallet transaction-event stream and drives invoice status
// updates + webhook delivery from it.
type Watcher struct {
	invoiceStore *invoice.Store
	webhookStore *webhook.Store
	sender       webhook.SenderInterface
	callbackURL  string
	events       EventSourceFunc
	settleGrace  time.Duration

	// Confirmation depth gating (WithConfirmationDepth). tipHeight nil means off:
	// the wallet's own confirmed status is trusted.
	confirmationDepth uint64
	tipHeight         TipHeightFunc
	lookup            GetCompletedByPaymentIDFunc
	// noTipLogged is set once a wallet check has logged that the wallet reports
	// no chain height, until one finds a height (noteTipKnown).
	noTipLogged atomic.Bool

	// Expiry waits for the wallet (WithExpiryGate; see walletcheck.go).
	gate         expiryGate
	walletStatus WalletStatusFunc
	l1View       walletView
	ootleView    walletView
	heldLog      heldLog
	held         heldTxs

	// unknown logs payments whose payment ID matches no invoice (unknown.go).
	unknown unknownPayments

	// worker sends the webhooks this watcher queues. By default the watcher runs
	// it inline after each commit; WithAsyncDelivery hands sending to a worker
	// running on its own goroutine instead.
	worker *webhook.Worker
	async  bool

	// afterCommit is a seam for tests, nil otherwise: recordDecidedTx calls it
	// right after its database transaction has committed, and so released the
	// invoice's row lock, so that a test can close the invoice in that moment,
	// as the expiry sweep or a cancel running then would.
	afterCommit func()
}

// NewWatcher builds a Watcher. callbackURL is the merchant's configured webhook
// callback URL (cfg.WebhookCallbackURL) — if empty, Run still processes events and
// updates invoice status, but skips webhook delivery entirely (logging once per
// skipped delivery), matching the "webhook delivery unconfigured is not fatal"
// treatment used for this same field in internal/config.
func NewWatcher(invoiceStore *invoice.Store, webhookStore *webhook.Store, sender webhook.SenderInterface, callbackURL string, events EventSourceFunc) *Watcher {
	return &Watcher{
		invoiceStore: invoiceStore,
		webhookStore: webhookStore,
		sender:       sender,
		callbackURL:  callbackURL,
		events:       events,
		worker:       webhook.NewWorker(webhookStore, sender).WithCallbackURL(callbackURL),
	}
}

// WithAsyncDelivery makes the watcher only nudge worker after queueing webhooks,
// instead of sending them itself. The caller must be running worker.Run. This is
// how the gateway runs, so a slow or unreachable store endpoint never holds up
// processing of wallet events; without it (tests, simple tools) webhooks are sent
// inline, through the same queue.
func (w *Watcher) WithAsyncDelivery(worker *webhook.Worker) *Watcher {
	w.worker = worker
	w.async = true
	return w
}

// Webhook "event" values. Each names what just happened; the payload's "status" is
// the invoice's status after it.
const (
	EventPaymentSeen      = "payment.seen"      // first payment seen, not yet confirmed
	EventPaymentUnderpaid = "payment.underpaid" // confirmed funds received, less than invoiced
	EventPaymentConfirmed = "payment.confirmed" // invoice paid in full
	EventPaymentRejected  = "payment.rejected"  // the only payment seen was rejected; invoice is payable again
	EventPaymentOverpaid  = "payment.overpaid"  // further confirmed payment on an already-confirmed invoice
	EventPaymentLate      = "payment.late"      // confirmed payment on an expired/cancelled invoice
	EventInvoiceExpired   = "invoice.expired"   // invoice closed unpaid or part-paid
	EventInvoiceCancelled = "invoice.cancelled" // invoice cancelled by the store before any payment
)

// WithSettleGrace sets how long past its expires_at an invoice stays open while a
// payment that was first seen on time is still waiting to confirm (see deadline).
// The default is zero: no grace.
func (w *Watcher) WithSettleGrace(grace time.Duration) *Watcher {
	w.settleGrace = grace
	return w
}

// mapStatus maps a wallet-reported transaction status to the status recorded for
// that transaction in the ledger: invoice.StatusConfirmed, invoice.StatusSeen or
// invoice.StatusRejected. It returns "" for a status it does not recognise, which
// callers must ignore rather than treat as a rejection.
//
// PLACEHOLDER, NEEDS REVIEW: a best-effort mapping derived from the wallet's
// TransactionStatus names, not one the project owner has signed off on.
//
// mapStatus itself does not count confirmations: it reports what the wallet
// says. When WithConfirmationDepth is set (as it is in the gateway), depthStatus
// applies the configured depth on top, and the wallet's "Mined Confirmed" /
// "One-Sided Confirmed" alone is not enough to count a payment as confirmed.
//
// Input format: the event stream's Status is a plain string in the wallet's
// human-readable, spaced form ("Broadcast", "Mined Unconfirmed", "One-Sided
// Confirmed", "Rejected", ...), NOT the TRANSACTION_STATUS_* enum-name form that
// TransactionInfo.Status uses (Reconcile converts that with
// transactionInfoStatusText). Matching is case-insensitive.
//
// "Completed" (an interactive payment negotiated but not yet broadcast), "Queued",
// "Imported" and the coinbase statuses map to seen: the wallet knows about the
// payment, it is not final.
func mapStatus(status string) string {
	upper := strings.ToUpper(status)
	switch {
	case strings.Contains(upper, "REJECTED"), strings.Contains(upper, "NOT IN BLOCK CHAIN"):
		return invoice.StatusRejected
	case strings.Contains(upper, "LOCKED"):
		// Confirmed, but the payment cannot be spent until a later block (see
		// lockedUntil). Never counted from the status text alone.
		return invoice.StatusSeen
	case strings.Contains(upper, "MINED CONFIRMED"), strings.Contains(upper, "ONE-SIDED CONFIRMED"):
		return invoice.StatusConfirmed
	case strings.Contains(upper, "BROADCAST"), strings.Contains(upper, "PENDING"),
		strings.Contains(upper, "MINED UNCONFIRMED"), strings.Contains(upper, "ONE-SIDED UNCONFIRMED"),
		strings.Contains(upper, "COMPLETED"), strings.Contains(upper, "QUEUED"),
		strings.Contains(upper, "IMPORTED"), strings.Contains(upper, "COINBASE"):
		return invoice.StatusSeen
	default:
		return ""
	}
}

// isTerminalStatus reports whether status is one of invoice.TerminalStatuses — see
// that var's doc comment (task brief part 1, S2/AI-05 fix) for the full rationale.
// A terminal (closed) invoice never changes status again; applyTransaction still
// records and reports confirmed money that arrives on one.
func isTerminalStatus(status string) bool {
	return invoice.TerminalStatuses[status]
}

// isLedgerStatus reports whether status is one the ledger records a transaction in:
// invoice.StatusSeen, StatusConfirmed or StatusRejected.
func isLedgerStatus(status string) bool {
	switch status {
	case invoice.StatusSeen, invoice.StatusConfirmed, invoice.StatusRejected:
		return true
	}
	return false
}

// Run opens the wallet's transaction-event stream and processes events until the
// stream ends (cleanly, or with an error) or ctx is cancelled. On a stream error
// (non-nil value from the error channel) it returns the error; on ctx
// cancellation it returns ctx.Err(); on a clean end of stream it returns nil.
//
// This function deliberately has NO retry/backoff logic of its own — restart-with-
// backoff on error is cmd/gateway/main.go's job (a supervisor loop around Run), per
// the task brief. Nor does it log the stream's error: the supervisor does, without
// repeating it on every reconnect while the wallet stays down.
func (w *Watcher) Run(ctx context.Context) error {
	eventsCh, errCh := w.events(ctx)

	for {
		select {
		case <-ctx.Done():
			return ctx.Err()

		case err, ok := <-errCh:
			// A closed-with-no-value read on errCh isn't authoritative on its
			// own (see the eventsCh case below, which double-checks errCh
			// once the stream has actually ended) — only an actual non-nil
			// error is treated as terminal here. This avoids a race where
			// errCh closing (per go-tari-lib's StreamTransactionEvents, which
			// closes errCh before eventsCh) could be picked by select before
			// eventsCh's own remaining buffered events are drained.
			if ok && err != nil {
				return err
			}

		case ev, ok := <-eventsCh:
			if !ok {
				// Stream ended. Do one last non-blocking check of errCh for a
				// trailing error that may have been sent just before the
				// stream's goroutine closed both channels.
				select {
				case err, ok2 := <-errCh:
					if ok2 && err != nil {
						return err
					}
				default:
				}
				return nil
			}
			w.handleEvent(ctx, ev)
		}
	}
}

// handleEvent processes a single live-stream transaction event: filters to inbound
// events, then normalizes it down to handleTransaction's plain
// (paymentID, txID, status, amount) shape and calls that shared core logic.
func (w *Watcher) handleEvent(ctx context.Context, ev *tari_generated.TransactionEventResponse) {
	defer w.unknown.flush(invoice.ChainL1)
	if ev == nil || ev.Transaction == nil {
		log.Printf("eventwatcher: received event with nil Transaction, skipping")
		return
	}
	txn := ev.Transaction

	// strings.EqualFold rather than == : minotari_console_wallet's gRPC server
	// hardcodes a lowercase "inbound"/"outbound" literal for one specific edge case
	// (a cancelled-while-still-pending transaction, handled via its
	// TransactionWrapper::Inbound/Outbound branches in grpc/mod.rs) instead of the
	// Display-derived "Inbound"/"Outbound" used everywhere else — EqualFold treats
	// both consistently without needing a second constant for that corner case. See
	// transactionEventDirectionInbound's doc comment for the full, live-confirmed
	// explanation of why this does NOT compare against
	// "TRANSACTION_DIRECTION_INBOUND".
	if !strings.EqualFold(txn.Direction, transactionEventDirectionInbound) {
		// Outbound events are this wallet's own sends, not incoming payments —
		// not an error, just not relevant to invoice tracking.
		log.Printf("eventwatcher: skipping non-inbound event (direction=%s, tx_id=%s)", txn.Direction, txn.TxId)
		return
	}

	paymentID := string(txn.UserPaymentId)
	if !isInvoicePaymentID(paymentID) {
		// Every invoice's payment ID is a canonical UUID string; a payment
		// without one, or with anything else, cannot be for an invoice.
		log.Printf("eventwatcher: inbound payment tx_id=%s (%d utari) carries no invoice payment ID — not an invoice payment, ignoring", txn.TxId, txn.Amount)
		return
	}
	if w.depthGated() {
		w.handleGatedEvent(ctx, paymentID, txn.TxId, txn.Status, txn.Amount)
		return
	}
	w.handleTransaction(ctx, paymentID, txn.TxId, txn.Status, txn.Amount, time.Time{})
}

// handleTransaction is the shared entry point for one wallet transaction, from
// either the live event stream (handleEvent) or Reconcile. observedAt is when the
// transaction was first observed: now for a live event, the wallet's own timestamp
// for a transaction Reconcile found in history (so a payment that arrived on time
// while the gateway was down is not treated as late).
//
// All database writes happen in applyTransaction, inside a single database
// transaction; the webhook HTTP sends happen here, after that commit, since an
// outbound HTTP call has no business holding a database transaction and an invoice
// row lock open around it.
func (w *Watcher) handleTransaction(ctx context.Context, paymentID, txID, status string, amount uint64, observedAt time.Time) {
	deliveries, err := w.applyTransaction(ctx, paymentID, txID, status, amount, observedAt)
	if errors.Is(err, errHeldForWallet) {
		return // logged by applyChainTransaction; a later wallet check records it
	}
	if err != nil {
		// Nothing was committed (applyTransaction rolls back on any error), so
		// this event had no effect at all. A later event for the same payment,
		// or the next Reconcile pass, re-reads the transaction from the wallet
		// and applies it — safely, since the ledger makes that idempotent.
		log.Printf("eventwatcher: apply transaction (payment_id=%q, tx_id=%s, status=%q): %v (skipping event)", paymentID, txID, status, err)
		return
	}
	w.attemptAll(ctx, deliveries)
}

// attemptAll gets queued deliveries sent: by nudging the delivery worker (async
// mode) or by draining the queue here. Either way the queue decides what goes out
// and in what order; deliveries only says whether there is anything new.
func (w *Watcher) attemptAll(ctx context.Context, deliveries []*webhook.Delivery) {
	if len(deliveries) == 0 {
		return
	}
	if w.async {
		w.worker.Nudge()
		return
	}
	if _, err := w.worker.DeliverDue(ctx); err != nil {
		log.Printf("eventwatcher: deliver queued webhooks: %v", err)
	}
}

// deadline is the moment after which inv, if still not paid in full, expires.
// Normally that is its expires_at. If a payment that was first seen on time is
// still waiting to confirm, the invoice stays open for settleGrace longer, so a
// customer who paid in time is not expired by a slow chain.
func (w *Watcher) deadline(inv *invoice.Invoice, summary invoice.LedgerSummary) time.Time {
	if summary.OnTimeInFlight {
		return inv.ExpiresAt.Add(w.settleGrace)
	}
	return inv.ExpiresAt
}

// deriveStatus is the status an OPEN (non-terminal, not past its deadline) invoice
// has, given its ledger. It depends only on the ledger, never on which event
// happened to arrive last, which is what keeps status from moving backwards: a
// second payment being merely "seen" cannot turn an underpaid invoice back into a
// seen one, because confirmed funds outrank unconfirmed ones.
func deriveStatus(confirmedTotal, invoiced uint64, seenCount int) (status, webhookEvent string) {
	switch {
	case confirmedTotal >= invoiced:
		return invoice.StatusConfirmed, EventPaymentConfirmed
	case confirmedTotal > 0:
		return invoice.StatusUnderpaid, EventPaymentUnderpaid
	case seenCount > 0:
		return invoice.StatusSeen, EventPaymentSeen
	default:
		// Only reachable as a transition when the one payment that had been seen
		// was rejected by the wallet: the invoice is payable again.
		return invoice.StatusPending, EventPaymentRejected
	}
}

// queueWebhook writes a pending webhook-delivery row inside tx. Returns nil (and
// logs) if no callback URL is configured.
func (w *Watcher) queueWebhook(ctx context.Context, tx pgx.Tx, inv *invoice.Invoice, status, event, txID string, received uint64, confirmedAt *time.Time) (*webhook.Delivery, error) {
	if w.callbackURL == "" {
		log.Printf("eventwatcher: webhook callback URL not configured, skipping webhook for invoice %s (event=%s)", inv.ID, event)
		return nil, nil
	}
	payload := webhook.Payload{
		InvoiceID:           inv.ID.String(),
		PaymentID:           inv.PaymentID,
		OrderRef:            inv.OrderRef,
		Status:              status,
		AmountUTari:         inv.AmountUTari,
		AmountReceivedUTari: received,
		TxID:                txID,
		Event:               event,
		Chain:               inv.Chain,
	}
	if confirmedAt != nil {
		payload.ConfirmedAt = confirmedAt.UTC().Format(time.RFC3339)
	}
	create := w.webhookStore.CreateEventTx
	if mergeableEvents[event] {
		create = w.webhookStore.MergeOrCreateEventTx
	}
	delivery, err := create(ctx, tx, inv.ID, w.callbackURL, payload)
	if err != nil {
		return nil, fmt.Errorf("create delivery row: %w", err)
	}
	return delivery, nil
}

// mergeableEvents are the events that only report a further payment, with the
// invoice's running received total: one not sent yet is brought up to date by the
// next of the same kind on the same invoice rather than followed by another
// (webhook.Store.MergeOrCreateEventTx). Anyone holding an invoice address can send it
// any number of dust payments; one webhook each would queue ahead of every other
// customer's webhooks.
var mergeableEvents = map[string]bool{
	EventPaymentUnderpaid: true,
	EventPaymentOverpaid:  true,
	EventPaymentLate:      true,
}

// applyTransaction records one wallet transaction against its invoice and applies
// whatever follows from it, atomically: the ledger upsert, the recomputed received
// total, any status update, and the pending webhook-delivery rows all commit
// together or not at all. The invoice row is locked (SELECT ... FOR UPDATE) for the
// duration, so events for the same invoice are serialized and the expiry sweep
// cannot change the invoice's status between the decision and the write.
//
// Returns the delivery rows to attempt (possibly none).
//
// Lifecycle rules (the timing/tolerance choices here are DEFAULTS PENDING SIGN-OFF
// by the project owner, not settled policy — see also config.
// DefaultPaymentSettleGraceMinutes):
//
//   - Accounting goes through the invoice_transactions ledger, keyed on tx_id, so a
//     transaction is never counted twice, and only confirmed transactions count.
//   - An open invoice's status is derived from its ledger (deriveStatus), so it
//     never moves backwards except when the wallet rejects the only payment seen.
//   - "On time" means the payment was first SEEN at or before expires_at; it does
//     not have to confirm by then (deadline).
//   - A transaction first seen after an invoice's expires_at never pays it or
//     changes its status. While the settle grace keeps the invoice open for an
//     on-time payment, it is not recorded yet (errHeldForWallet): the grace is for
//     on-time payments only. Past the deadline, if the sweep has not closed the
//     invoice yet, it is closed here first, unless expiry is still waiting for a
//     wallet check: then the transaction is not recorded yet either. A rejected
//     one is not held in either case: it is recorded at once, as it can neither
//     pay the invoice nor keep it open, and the invoice is left open.
//   - A newly confirmed transaction on a closed invoice is still recorded in the
//     received total and reported: "payment.overpaid" on a confirmed invoice,
//     "payment.late" on an expired/cancelled/rejected one. The invoice's status is
//     not changed; what to do with the money is the merchant's decision.
//   - A wallet status this gateway does not recognise is logged and ignored. It is
//     never treated as a rejection.
//   - A transaction already confirmed in the ledger is never un-counted by a later
//     non-confirmed status (possible reorg; logged, not handled automatically).
func (w *Watcher) applyTransaction(ctx context.Context, paymentID, txID, status string, amount uint64, observedAt time.Time) ([]*webhook.Delivery, error) {
	txStatus := mapStatus(status)
	if txStatus == "" {
		log.Printf("eventwatcher: unrecognised wallet status %q (payment_id=%q, tx_id=%s) — ignoring event", status, paymentID, txID)
		return nil, nil
	}
	return w.applyChainTransaction(ctx, invoice.ChainL1, paymentID, txID, txStatus, status, amount, observedAt)
}

// errHeldForWallet is returned by applyChainTransaction, with nothing recorded,
// for a transaction that must wait for a later wallet check:
//
//   - one first seen after the deadline of an invoice that is still open because
//     expiry is waiting for a wallet check (see walletcheck.go). Recording it would
//     close the invoice before the gateway can know whether it was paid on time;
//   - with expiry waiting for the wallet, a layer-1 transaction the gateway has no
//     date for (a live event whose wallet record could not be read) on an open
//     invoice past its expires_at. Dated now it would count as late for good
//     (first_seen_at is set once), although it may have been mined before the
//     deadline; the wallet's record dates it by its block;
//   - one first seen after the expires_at of an invoice that the settle grace
//     keeps open for an on-time payment. The grace is for that payment: recorded,
//     a late payment would count towards the invoice.
//
// A rejected transaction in the first or the last case is not held: it is recorded
// at once (recordDecidedTx), with the invoice left open, so that the refusal is in
// the ledger, and survives a restart of the gateway, before the invoice is decided.
//
// It is not a failure: callers leave the transaction for a later wallet check (a
// Reconcile pass while the invoice is open, ReconcileClosed or a live event once it
// is closed, the next Ootle poll) and do not count it against the completeness of
// the current one, which is what lets the invoice be decided. applyChainTransaction
// also remembers it (Watcher.held), so that if the invoice is then expired or
// cancelled, the transaction is recorded in the same database transaction
// (closeInvoiceTx).
var errHeldForWallet = errors.New("eventwatcher: invoice is waiting for a wallet check")

// applyChainTransaction is applyTransaction for a payment seen on the given chain,
// with the wallet's status already mapped to txStatus (confirmed, seen or
// rejected). A payment only ever counts towards an invoice on the same chain: the
// two chains carry different assets, so a payment on one must never settle an
// invoice issued on the other, even if it quotes that invoice's payment ID.
//
// observedAt is when the transaction was first seen (see handleTransaction); zero
// means the gateway has no date for it but now.
//
// A transaction first seen after the deadline of an open invoice that expiry is
// holding for a wallet check is not recorded, nor is one first seen after the
// expires_at of an invoice the settle grace keeps open, nor (with expiry waiting
// for the wallet) is an undated layer-1 transaction on an open invoice past its
// expires_at: it returns errHeldForWallet.
func (w *Watcher) applyChainTransaction(ctx context.Context, chain, paymentID, txID, txStatus, status string, amount uint64, observedAt time.Time) ([]*webhook.Delivery, error) {
	deliveries, _, err := w.applyDecided(ctx, chain, paymentID, txID, amount, observedAt, ledgerDecision{txStatus: txStatus, walletStatus: status}, nil)
	return deliveries, err
}

// ledgerDecision is what applyDecided records for one transaction.
type ledgerDecision struct {
	// skip leaves the ledger as it is: nothing is recorded or held for the
	// transaction, nothing else changes, and applyDecided succeeds.
	skip bool
	// txStatus is the ledger status recorded for the transaction (confirmed, seen
	// or rejected), and walletStatus the wallet's status text recorded beside it.
	txStatus     string
	walletStatus string
}

// decideFunc decides what applyDecided records for a transaction, once inv, the
// invoice it pays, is locked: row is the transaction's ledger row, nil when the
// ledger has none (invoice.Store.LedgerRowTx). It must not change inv.
type decideFunc func(inv *invoice.Invoice, row *invoice.LedgerRow) ledgerDecision

// applyDecided is applyChainTransaction with what is recorded for the transaction
// decided under the invoice's row lock, so that a chain can decide each
// transaction against what the ledger already holds for it. With decide nil it
// records given and reads no ledger row: that is applyChainTransaction, which
// records the status the wallet reports. Otherwise decide decides, after the
// invoice is locked and found to be on chain. A failure to read the transaction's
// ledger row fails the call, and so does a decision that names no ledger status
// (invoice_transactions.status has no CHECK constraint, so the ledger would take
// any text), both with nothing recorded. A decision to skip returns before
// anything is recorded or held, and leaves the ledger as it was. Whatever is
// decided then goes through the same ledger and lifecycle rules (recordDecidedTx).
//
// It returns the decision it applied, or the zero ledgerDecision when it decided
// nothing: the payment ID matches no invoice, or the invoice is on another chain.
func (w *Watcher) applyDecided(ctx context.Context, chain, paymentID, txID string, amount uint64, observedAt time.Time, given ledgerDecision, decide decideFunc) ([]*webhook.Delivery, ledgerDecision, error) {
	tx, err := w.invoiceStore.Pool().Begin(ctx)
	if err != nil {
		return nil, ledgerDecision{}, fmt.Errorf("begin tx: %w", err)
	}
	// Rollback after a successful Commit is a harmless no-op (pgx.ErrTxClosed).
	defer func() { _ = tx.Rollback(ctx) }()

	inv, err := w.invoiceStore.GetByPaymentIDForUpdateTx(ctx, tx, paymentID)
	if err != nil {
		if errors.Is(err, invoice.ErrNotFound) {
			// Not for an invoice in this database. Logged once per payment ID
			// per run, together with the others the pass met, not on a line
			// per payment (unknown.go).
			w.unknown.note(chain, paymentID, txID, strconv.FormatUint(amount, 10))
			return nil, ledgerDecision{}, nil
		}
		return nil, ledgerDecision{}, fmt.Errorf("lookup invoice: %w", err)
	}
	if inv.Chain != chain {
		log.Printf("eventwatcher: WRONG CHAIN: a payment on chain %q (tx_id=%s, amount=%d) quotes payment_id %q, which belongs to invoice %s on chain %q — not counted", chain, txID, amount, paymentID, inv.ID, inv.Chain)
		return nil, ledgerDecision{}, nil
	}
	decision := given
	if decide != nil {
		row, err := w.invoiceStore.LedgerRowTx(ctx, tx, inv.ID, txID)
		if err != nil {
			return nil, ledgerDecision{}, fmt.Errorf("ledger row for invoice %s: %w", inv.ID, err)
		}
		decision = decide(inv, row)
		if !decision.skip && !isLedgerStatus(decision.txStatus) {
			return nil, ledgerDecision{}, fmt.Errorf("invoice %s: no ledger status decided for tx_id=%s (got %q)", inv.ID, txID, decision.txStatus)
		}
	}
	if decision.skip {
		return nil, decision, nil
	}
	deliveries, err := w.recordDecidedTx(ctx, tx, inv, chain, paymentID, txID, decision.txStatus, decision.walletStatus, amount, observedAt)
	return deliveries, decision, err
}

// recordDecidedTx is the rest of applyDecided, in its database transaction tx with
// inv, the invoice paymentID belongs to, locked and on chain: it records the
// transaction as txStatus, with the wallet's status text beside it, and applies
// the lifecycle rules (see applyTransaction), committing tx unless it fails or the
// transaction is held (errHeldForWallet).
func (w *Watcher) recordDecidedTx(ctx context.Context, tx pgx.Tx, inv *invoice.Invoice, chain, paymentID, txID, txStatus, status string, amount uint64, observedAt time.Time) ([]*webhook.Delivery, error) {
	if observedAt.IsZero() && chain == invoice.ChainL1 && w.gate.enabled && !isTerminalStatus(inv.Status) && time.Now().After(inv.ExpiresAt) {
		// Dated now, this transaction would be late for good, whether or not
		// expiry is holding the invoice (it may be open for the settle grace),
		// although it may have been mined before the deadline. The next Reconcile
		// pass, which runs while the invoice is open and which expiry waits for,
		// records it dated by the wallet's record.
		log.Printf("eventwatcher: invoice %s is past its expires_at and tx_id=%s has no date from the wallet's records yet; it is left for the next wallet check, which dates it by its block", inv.ID, txID)
		w.held.note(paymentID, heldTx{txID: txID, txStatus: txStatus, walletStatus: status, amount: amount})
		return nil, errHeldForWallet
	}
	if txStatus == invoice.StatusRejected {
		// A refusal supersedes whatever was held for the transaction (a
		// payment seen before, say), and from here on it is never held: it is
		// recorded whatever the invoice's state, unless the ledger already
		// counts the transaction. What was held is dropped now, under the
		// invoice's row lock and before anything is written, not once the
		// commit has succeeded as for other transactions (commit). The expiry
		// sweep and Cancel read what is held only once they hold that lock
		// (expireOne, cancelOne): one that closed the invoice right after this
		// commit, or after this attempt failed, would otherwise record the
		// stale entry in the refusal's place (closeInvoiceTx), and an Ootle
		// output that looked clean by then would be counted from it. A
		// refusal that is not recorded is decided again: the Ootle poller
		// keeps it held back and does not mark the output done
		// (OotlePoller.Poll), and the next layer-1 wallet check reads the
		// wallet's record again.
		w.held.forget(paymentID, txID)
	}

	total, alreadyConfirmed, err := w.invoiceStore.RecordTransactionTx(ctx, tx, inv.ID, txID, amount, txStatus, status, observedAt)
	if err != nil {
		return nil, fmt.Errorf("record transaction for invoice %s: %w", inv.ID, err)
	}
	if alreadyConfirmed && txStatus != invoice.StatusConfirmed {
		log.Printf("eventwatcher: invoice %s: tx_id=%s is already recorded as confirmed but the wallet now reports %q — ignoring (possible reorg; not handled automatically)", inv.ID, txID, status)
		return nil, nil
	}
	newlyConfirmed := txStatus == invoice.StatusConfirmed && !alreadyConfirmed

	summary, err := w.invoiceStore.LedgerSummaryTx(ctx, tx, inv.ID, txID, inv.ExpiresAt)
	if err != nil {
		return nil, fmt.Errorf("ledger summary for invoice %s: %w", inv.ID, err)
	}

	var deliveries []*webhook.Delivery
	queue := func(invStatus, event, eventTxID string, confirmedAt *time.Time) error {
		delivery, err := w.queueWebhook(ctx, tx, inv, invStatus, event, eventTxID, total, confirmedAt)
		if err != nil {
			return err
		}
		if delivery != nil {
			deliveries = append(deliveries, delivery)
		}
		return nil
	}
	// commit commits, leaving the invoice in status final. The transaction is no
	// longer held, and once the invoice is closed nothing is held for it.
	//
	// Except for a refusal's (dropped above), what was held is forgotten only
	// once the commit has succeeded: a commit that fails leaves the invoice and
	// what is held for it as they were, for whatever closes the invoice to
	// record. A close can take the row lock between the commit and the forget
	// only if the invoice stays open, and a held transaction is recorded on an
	// open invoice only once a wallet check has dated on time a layer-1
	// transaction that a live event left undated (a held Ootle output stays
	// late). With the confirmation depth the gateway sets, what such an event
	// left is seen or rejected: recorded by the close over what was just
	// committed, it pays nothing (a confirmed row is never overwritten), and
	// ConfirmDue and ReconcileClosed replace it from the wallet's record.
	commit := func(final string) ([]*webhook.Delivery, error) {
		if err := tx.Commit(ctx); err != nil {
			return nil, fmt.Errorf("commit tx: %w", err)
		}
		if w.afterCommit != nil {
			w.afterCommit()
		}
		w.held.forget(paymentID, txID)
		if isTerminalStatus(final) {
			w.held.forgetAll(paymentID)
		}
		return deliveries, nil
	}

	now := time.Now().UTC()
	currentStatus := inv.Status

	// A transaction made after the invoice's expires_at, on an invoice that is
	// still open. It never pays the invoice or changes its status.
	txIsLate := summary.TxFirstSeenAt.After(inv.ExpiresAt)
	if deadline := w.deadline(inv, summary); !isTerminalStatus(currentStatus) && txIsLate {
		inGrace := !now.After(deadline)
		if txStatus == invoice.StatusRejected && (inGrace || w.heldForWallet(chain, deadline)) {
			// A refusal is recorded at once, although any other late
			// transaction is left for a later wallet check here (below). A
			// rejected row cannot decide the invoice: it adds nothing to
			// amount_received_utari (only confirmed rows do), and it is
			// neither seen nor on time in flight (LedgerSummaryTx counts seen
			// rows only), so it neither pays the invoice nor keeps it open.
			// The invoice's status is left as it is, and nothing is queued.
			// Held instead, the refusal would live only in memory
			// (Watcher.held, and the Ootle poller's heldBack): after a
			// restart of the gateway before the invoice was decided, an
			// Ootle output refused when it was first seen would be decided
			// again from what the wallet then lists, and counted if it looked
			// clean by then. Recorded, it stays refused (decideOotle). What was
			// held for it before has already been dropped (above).
			return commit(currentStatus)
		}
		held := heldTx{txID: txID, txStatus: txStatus, walletStatus: status, amount: amount, observedAt: observedAt}
		if inGrace {
			// The settle grace keeps the invoice open for an on-time payment
			// still waiting to confirm. The grace is for that payment only:
			// recorded now, a confirmed late payment would count towards the
			// invoice like an on-time one, so a payer could keep the grace open
			// with a dust payment made in time (time-locked, it stays unconfirmed
			// for the whole grace) and pay the rest late. So nothing is recorded
			// (the deferred Rollback undoes the ledger write) until the invoice
			// has been decided: the sweep that expires it records the
			// transaction (closeInvoiceTx) and reports it as payment.late; if an
			// on-time payment confirms it instead, the next wallet check records
			// the transaction as an overpayment. Every wallet check meets it again
			// while the grace lasts, so it is logged once, and again only if what
			// would be recorded for it changes (heldTxs.note).
			if w.held.note(paymentID, held) {
				log.Printf("eventwatcher: invoice %s is open past its expires_at only for the settle grace period of an on-time payment (until %s); tx_id=%s (%d utari, %s), made %s (after the expires_at), does not count towards it and is left for a later wallet check, which records it once the invoice has been decided", inv.ID, deadline.UTC().Format(time.RFC3339), txID, amount, txStatus, summary.TxFirstSeenAt.UTC().Format(time.RFC3339))
			}
			return nil, errHeldForWallet
		}
		// Past the deadline: close the invoice first, then treat the transaction
		// as a payment on a closed invoice (below).
		if w.heldForWallet(chain, deadline) {
			// Expiry is still waiting for a wallet check (see walletcheck.go): a
			// payment made on time may not have been recorded yet. Closing the
			// invoice now would turn that payment into a late one, so nothing
			// is recorded; the deferred Rollback undoes the ledger write.
			// Remembered, so that it is recorded together with whatever
			// closes the invoice (closeInvoiceTx). Every wallet check holds it
			// again while the invoice is held, so it is logged once, and again
			// only if what would be recorded for it changes (heldTxs.note).
			if w.held.note(paymentID, held) {
				log.Printf("eventwatcher: invoice %s is past its deadline and waiting for a wallet check; tx_id=%s, first seen %s (after the deadline), is left for a later wallet check, which records it once the invoice has been decided", inv.ID, txID, summary.TxFirstSeenAt.UTC().Format(time.RFC3339))
			}
			return nil, errHeldForWallet
		}
		if err := w.invoiceStore.UpdateStatusTx(ctx, tx, inv.ID, invoice.StatusExpired, nil); err != nil {
			return nil, fmt.Errorf("update status to %q: %w", invoice.StatusExpired, err)
		}
		if err := queue(invoice.StatusExpired, EventInvoiceExpired, "", nil); err != nil {
			return nil, err
		}
		currentStatus = invoice.StatusExpired
	}

	if isTerminalStatus(currentStatus) {
		if newlyConfirmed {
			event := EventPaymentLate
			if currentStatus == invoice.StatusConfirmed {
				event = EventPaymentOverpaid
			}
			log.Printf("eventwatcher: PAYMENT ON CLOSED INVOICE: invoice %s (payment_id=%s, order_ref=%q, status=%q) received a confirmed transaction (tx_id=%s, %d utari; received total now %d/%d utari) — recorded, status unchanged, firing %s", inv.ID, inv.PaymentID, inv.OrderRef, currentStatus, txID, amount, total, inv.AmountUTari, event)
			if err := queue(currentStatus, event, txID, nil); err != nil {
				return nil, err
			}
		}
		return commit(currentStatus)
	}

	newStatus, event := deriveStatus(total, inv.AmountUTari, summary.SeenCount)
	if newStatus == currentStatus {
		// No transition. The one case still worth telling the merchant about is
		// a further partial payment: the status is unchanged but the amount
		// received is not.
		if newStatus == invoice.StatusUnderpaid && newlyConfirmed {
			if err := queue(newStatus, event, txID, nil); err != nil {
				return nil, err
			}
		}
		return commit(newStatus)
	}

	var confirmedAt *time.Time
	if newStatus == invoice.StatusConfirmed {
		confirmedAt = &now
	}
	if err := w.invoiceStore.UpdateStatusTx(ctx, tx, inv.ID, newStatus, confirmedAt); err != nil {
		return nil, fmt.Errorf("update status to %q: %w", newStatus, err)
	}
	if err := queue(newStatus, event, txID, confirmedAt); err != nil {
		return nil, err
	}
	return commit(newStatus)
}

// ExpireDue is the expiry sweep: it closes every open invoice that is past its
// deadline (see deadline) and fires "invoice.expired" for each, carrying whatever
// amount was received. Returns the number of invoices expired.
//
// Each invoice is decided under its own row lock, in its own database transaction,
// so the sweep and a concurrent payment event for the same invoice cannot both act
// on a stale view of it. A payment the gateway saw while the invoice was held for a
// wallet check, and so did not record then, is recorded in the same transaction
// (closeInvoiceTx).
//
// An invoice that cannot be decided (its database transaction fails) is left for the
// next sweep, and the others are still decided. The returned error then gives the
// number left and the first failure, rather than a log line for each on every
// sweep; the count of invoices expired is returned with it.
func (w *Watcher) ExpireDue(ctx context.Context) (int, error) {
	ids, err := w.invoiceStore.ListExpiryCandidates(ctx)
	if err != nil {
		return 0, fmt.Errorf("eventwatcher: expire due: %w", err)
	}

	expired, failed := 0, 0
	var firstFailure error
	held := map[string]int{}
	for _, id := range ids {
		if ctx.Err() != nil {
			return expired, ctx.Err()
		}
		deliveries, outcome, err := w.expireOne(ctx, id, true)
		if errors.Is(err, errRecordHeld) && neverRecordable(err) {
			// Retrying cannot help, and the invoice must not stay open for it.
			log.Printf("eventwatcher: expire due: invoice %s: %v — expiring it without that transaction, which a later wallet check may record — NEEDS MANUAL REVIEW", id, err)
			deliveries, outcome, err = w.expireOne(ctx, id, false)
		}
		if err != nil {
			failed++
			if firstFailure == nil {
				firstFailure = fmt.Errorf("invoice %s: %w", id, err)
			}
			continue
		}
		switch outcome.result {
		case expireDone:
			expired++
		case expireHeld:
			held[outcome.chain]++
		}
		w.attemptAll(ctx, deliveries)
	}
	w.logHeld(held)
	if failed > 0 {
		return expired, fmt.Errorf("eventwatcher: expire due: %d invoice(s) could not be decided and are left for the next sweep (first: %w)", failed, firstFailure)
	}
	return expired, nil
}

// expireResult says what expireOne did with an invoice.
type expireResult int

const (
	expireNotDue expireResult = iota // closed already, or not past its deadline
	expireDone                       // expired now
	expireHeld                       // past its deadline, held for a wallet check
)

type expireOutcome struct {
	result expireResult
	chain  string
}

// expireOne expires one invoice if it is due. withHeld records the transactions
// held for it (closeInvoiceTx); ExpireDue turns it off only for a held transaction
// the ledger can never record.
func (w *Watcher) expireOne(ctx context.Context, id uuid.UUID, withHeld bool) ([]*webhook.Delivery, expireOutcome, error) {
	tx, err := w.invoiceStore.Pool().Begin(ctx)
	if err != nil {
		return nil, expireOutcome{}, fmt.Errorf("begin tx: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	inv, err := w.invoiceStore.GetByIDForUpdateTx(ctx, tx, id)
	if err != nil {
		return nil, expireOutcome{}, fmt.Errorf("lookup invoice: %w", err)
	}
	if isTerminalStatus(inv.Status) {
		return nil, expireOutcome{}, nil
	}
	summary, err := w.invoiceStore.LedgerSummaryTx(ctx, tx, inv.ID, "", inv.ExpiresAt)
	if err != nil {
		return nil, expireOutcome{}, fmt.Errorf("ledger summary: %w", err)
	}
	deadline := w.deadline(inv, summary)
	if !time.Now().UTC().After(deadline) {
		return nil, expireOutcome{}, nil
	}
	if w.heldForWallet(inv.Chain, deadline) {
		// A payment made on time may be waiting in a wallet the gateway has not
		// been able to look at since the deadline. Expiring now would turn it
		// into a late payment on a closed invoice.
		return nil, expireOutcome{result: expireHeld, chain: inv.Chain}, nil
	}

	var held []heldTx
	if withHeld {
		held = w.held.list(inv.PaymentID)
	}
	deliveries, err := w.closeInvoiceTx(ctx, tx, inv, invoice.StatusExpired, EventInvoiceExpired, held)
	if err != nil {
		return nil, expireOutcome{}, err
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, expireOutcome{}, fmt.Errorf("commit tx: %w", err)
	}
	w.held.forgetAll(inv.PaymentID)
	return deliveries, expireOutcome{result: expireDone, chain: inv.Chain}, nil
}

// errRecordHeld wraps a failure to record a held transaction in closeInvoiceTx.
var errRecordHeld = errors.New("eventwatcher: record a transaction held for a wallet check")

// closeInvoiceTx closes inv, locked in tx, as status (expired or cancelled) and
// queues event for it. First it records held, the transactions applyChainTransaction
// left for a later wallet check while the invoice was held (errHeldForWallet): the
// gateway has seen them, so the invoice must show them, in amount_seen_utari or
// amount_received_utari, from the moment it is closed. Otherwise a store reading
// the closed invoice would see nothing received or seen and bill the order again,
// and the payment would only be recorded by the next closed-invoice look-back
// (ReconcileClosed, every 30 minutes) or a later wallet event. Each is recorded as
// that call would have recorded it on a closed invoice: its amount and date as
// held, a confirmed one reported as "payment.late" after event, which carries the
// received total. A held transaction that is not confirmed yet is settled later by
// ConfirmDue (layer 1) or the next Ootle poll, like any payment on a closed
// invoice. A failure to record one wraps errRecordHeld; the caller rolls back.
func (w *Watcher) closeInvoiceTx(ctx context.Context, tx pgx.Tx, inv *invoice.Invoice, status, event string, held []heldTx) ([]*webhook.Delivery, error) {
	if err := w.invoiceStore.UpdateStatusTx(ctx, tx, inv.ID, status, nil); err != nil {
		return nil, fmt.Errorf("update status to %q: %w", status, err)
	}
	received := inv.AmountReceivedUTari
	var late []heldTx
	for _, h := range held {
		total, alreadyConfirmed, err := w.invoiceStore.RecordTransactionTx(ctx, tx, inv.ID, h.txID, h.amount, h.txStatus, h.walletStatus, h.observedAt)
		if err != nil {
			return nil, fmt.Errorf("%w: tx_id=%s (%d utari, %s): %w", errRecordHeld, h.txID, h.amount, h.walletStatus, err)
		}
		received = total
		if h.txStatus == invoice.StatusConfirmed && !alreadyConfirmed {
			late = append(late, h)
		}
	}
	if len(held) > 0 {
		log.Printf("eventwatcher: invoice %s (payment_id=%s, order_ref=%q) closed as %q with %d transaction(s) held for a wallet check recorded on it (received total now %d/%d utari)", inv.ID, inv.PaymentID, inv.OrderRef, status, len(held), received, inv.AmountUTari)
	}

	var deliveries []*webhook.Delivery
	queue := func(event, txID string) error {
		delivery, err := w.queueWebhook(ctx, tx, inv, status, event, txID, received, nil)
		if err != nil {
			return err
		}
		if delivery != nil {
			deliveries = append(deliveries, delivery)
		}
		return nil
	}
	if err := queue(event, ""); err != nil {
		return nil, err
	}
	for _, h := range late {
		log.Printf("eventwatcher: PAYMENT ON CLOSED INVOICE: invoice %s (payment_id=%s, order_ref=%q, status=%q) received a confirmed transaction (tx_id=%s, %d utari; received total now %d/%d utari) — recorded, status unchanged, firing %s", inv.ID, inv.PaymentID, inv.OrderRef, status, h.txID, h.amount, received, inv.AmountUTari, EventPaymentLate)
		if err := queue(EventPaymentLate, h.txID); err != nil {
			return nil, err
		}
	}
	return deliveries, nil
}

// GetCompletedByPaymentIDFunc looks up a payment ID's completed transactions in the
// layer-1 wallet: in production the wallet client's
// (*walletGRPC.Client).GetCompletedTransactionsByPaymentID, each call bounded by
// cmd/gateway's walletRPCTimeout. Tests inject a fake instead, same DI pattern as
// EventSourceFunc above, so they never touch a real wallet gRPC connection.
type GetCompletedByPaymentIDFunc func(paymentID string) ([]*tari_generated.TransactionInfo, error)

// Reconcile catches up on layer-1 payments the live event stream did not deliver:
// the stream only reports what happens while it is connected, so a payment that
// lands during a deploy, a restart or a wallet outage — or whose event could not
// be recorded because the database was briefly down — would otherwise be missed.
// For every open (non-terminal) layer-1 invoice it reads the wallet's
// transactions for the invoice's payment ID and applies each inbound one through
// the same ledger and lifecycle rules as a live event; the ledger makes repeats
// harmless. The gateway runs it when the event stream (re)connects and on a
// timer.
//
// Each pass also tells the expiry sweep whether the gateway has had a complete
// look at the wallet (see walletcheck.go). A pass is incomplete when the wallet's
// state cannot be read or any invoice cannot be checked; it then returns an error
// naming the problem. When the wallet's state cannot be read the pass stops
// there, looking nothing up: it cannot count however the lookups go, and while
// the wallet is down every reconnect attempt and every timer tick would otherwise
// make one failing call per open invoice. Otherwise it checks every invoice it
// can, and its error gives the number that failed and the first failure (they are
// not logged one by one). It returns the number of layer-1 invoices examined.
func (w *Watcher) Reconcile(ctx context.Context, getCompletedByPaymentID GetCompletedByPaymentIDFunc) (int, error) {
	defer w.unknown.flush(invoice.ChainL1)
	start := time.Now()
	invoices, err := w.invoiceStore.ListNonTerminal(ctx)
	if err != nil {
		w.noteL1Pass(start, WalletStatus{}, false, "could not list open invoices: "+err.Error())
		return 0, fmt.Errorf("eventwatcher: reconcile: list non-terminal invoices: %w", err)
	}

	status, known, statusErr := w.readWalletStatus(ctx)
	if statusErr != nil {
		open := 0
		for _, inv := range invoices {
			if inv.Chain == invoice.ChainL1 {
				open++
			}
		}
		problem := "could not read the wallet's state: " + statusErr.Error()
		w.noteL1Pass(start, status, known, problem)
		return 0, fmt.Errorf("eventwatcher: reconcile incomplete: %s (%d open layer-1 invoice(s) not looked up)", problem, open)
	}
	// With depth gating on, a wallet that has scanned nothing yet (height 0) is
	// not fatal: mined payments are then held as seen and ConfirmDue settles them
	// later. The pass does not count as a complete wallet check, though (see
	// walletcheck.go).
	var tip uint64
	if w.depthGated() {
		tip = status.ScannedHeight
		w.noteTipKnown(tip != 0)
	}

	examined, failed := 0, 0
	problem := ""
	for _, inv := range invoices {
		if ctx.Err() != nil {
			return examined, ctx.Err()
		}
		if inv.Chain != invoice.ChainL1 {
			// Not a layer-1 invoice: this wallet has nothing to say about it.
			continue
		}
		examined++

		if _, err := w.applyPaymentHistory(ctx, inv.PaymentID, getCompletedByPaymentID, tip); err != nil {
			failed++
			if problem == "" {
				problem = fmt.Sprintf("payment_id %s: %v", inv.PaymentID, err)
			}
		}
	}
	if failed > 0 {
		problem = fmt.Sprintf("%d of %d invoice(s) could not be checked (first: %s)", failed, examined, problem)
	}
	w.noteL1Pass(start, status, known, problem)
	if problem != "" {
		return examined, fmt.Errorf("eventwatcher: reconcile incomplete: %s", problem)
	}
	return examined, nil
}

// ReconcileClosed looks up, in the layer-1 wallet, every layer-1 invoice that has
// closed (expired, been cancelled or confirmed) and that closed, or whose expiry
// passed, after since (invoice.Store.ListClosedPaymentIDsSince), and applies what
// it finds. It catches payments to recently closed invoices —
// late payments and overpayments — that the live event stream missed, which
// Reconcile (open invoices only) and ConfirmDue (payments already recorded) do
// not. It returns the number of invoices examined.
//
// Like Reconcile, it stops at once, looking nothing up, when the wallet's chain
// height cannot be read, and otherwise reports failed lookups in its error (the
// number and the first one) rather than one log line each.
func (w *Watcher) ReconcileClosed(ctx context.Context, getCompletedByPaymentID GetCompletedByPaymentIDFunc, since time.Time) (int, error) {
	defer w.unknown.flush(invoice.ChainL1)
	paymentIDs, err := w.invoiceStore.ListClosedPaymentIDsSince(ctx, invoice.ChainL1, since)
	if err != nil {
		return 0, fmt.Errorf("eventwatcher: reconcile closed: %w", err)
	}
	if len(paymentIDs) == 0 {
		return 0, nil
	}
	tip, err := w.chainTip(ctx)
	switch {
	case errors.Is(err, errTipUnknown):
		w.noteTipKnown(false)
	case err != nil:
		return 0, fmt.Errorf("eventwatcher: reconcile closed: %w (%d recently closed invoice(s) not looked up)", err, len(paymentIDs))
	default:
		w.noteTipKnown(true)
	}
	examined, failed := 0, 0
	var first error
	for _, paymentID := range paymentIDs {
		if ctx.Err() != nil {
			return examined, ctx.Err()
		}
		examined++
		if _, err := w.applyPaymentHistory(ctx, paymentID, getCompletedByPaymentID, tip); err != nil {
			failed++
			if first == nil {
				first = fmt.Errorf("payment_id %s: %w", paymentID, err)
			}
		}
	}
	if failed > 0 {
		return examined, fmt.Errorf("eventwatcher: reconcile closed: %d of %d invoice(s) could not be checked (first: %w)", failed, examined, first)
	}
	return examined, nil
}

// ErrNotCancellable is returned by Cancel for an invoice that has a payment against
// it or is already closed in some other way.
var ErrNotCancellable = errors.New("eventwatcher: invoice cannot be cancelled")

// Cancel closes an invoice the store no longer wants paid (an abandoned or cancelled
// order) and fires "invoice.cancelled". It returns the invoice as it stands
// afterwards.
//
// Only a "pending" invoice — one no payment has been seen for — can be cancelled.
// Once a payment is seen or part-confirmed, money is involved and cancelling would
// hide that from the merchant, so those are ErrNotCancellable (as are confirmed and
// expired invoices). Cancelling an already-cancelled invoice succeeds and changes
// nothing, so the call is safe to retry.
//
// A customer can still pay the address of a cancelled invoice. Such a payment is
// recorded and reported as "payment.late"; it never reopens the invoice. One the
// gateway has already seen but held for a wallet check (a payment first seen after
// the deadline of an invoice expiry is holding) is recorded with the cancel
// (closeInvoiceTx), so the cancelled invoice shows it.
//
// The decision is made under the invoice's row lock, in one database transaction
// with the status change and the webhook rows, like every other status change.
func (w *Watcher) Cancel(ctx context.Context, id uuid.UUID) (*invoice.Invoice, error) {
	inv, deliveries, err := w.cancelOne(ctx, id, true)
	if errors.Is(err, errRecordHeld) && neverRecordable(err) {
		log.Printf("eventwatcher: cancel: invoice %s: %v — cancelling it without that transaction, which a later wallet check may record — NEEDS MANUAL REVIEW", id, err)
		inv, deliveries, err = w.cancelOne(ctx, id, false)
	}
	if err != nil {
		return inv, err
	}
	w.attemptAll(ctx, deliveries)
	return inv, nil
}

// cancelOne is Cancel's database transaction; withHeld is expireOne's.
func (w *Watcher) cancelOne(ctx context.Context, id uuid.UUID, withHeld bool) (*invoice.Invoice, []*webhook.Delivery, error) {
	tx, err := w.invoiceStore.Pool().Begin(ctx)
	if err != nil {
		return nil, nil, fmt.Errorf("eventwatcher: cancel: begin tx: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	inv, err := w.invoiceStore.GetByIDForUpdateTx(ctx, tx, id)
	if err != nil {
		return nil, nil, err
	}
	switch inv.Status {
	case invoice.StatusCancelled:
		return inv, nil, nil
	case invoice.StatusPending:
	default:
		return inv, nil, fmt.Errorf("%w: invoice %s is %q", ErrNotCancellable, inv.ID, inv.Status)
	}

	var held []heldTx
	if withHeld {
		held = w.held.list(inv.PaymentID)
	}
	deliveries, err := w.closeInvoiceTx(ctx, tx, inv, invoice.StatusCancelled, EventInvoiceCancelled, held)
	if err != nil {
		return nil, nil, fmt.Errorf("eventwatcher: cancel: %w", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, nil, fmt.Errorf("eventwatcher: cancel: commit tx: %w", err)
	}
	w.held.forgetAll(inv.PaymentID)
	inv.Status = invoice.StatusCancelled
	return inv, deliveries, nil
}

// transactionInfoObservedAt is when a transaction found in wallet history should be
// considered first seen: the wallet's own timestamp for it (Unix seconds), unless
// that is missing or in the future, in which case now. Only ever used for a
// transaction the ledger has not recorded yet (first_seen_at is set once).
//
// This trusts the wallet's timestamp to decide on-time vs late for payments that
// arrived while the gateway was not running. NOT VERIFIED against a live wallet:
// whether that timestamp is the block time or the time the wallet imported the
// output. Either is no later than the gateway would otherwise assume (now).
func transactionInfoObservedAt(txn *tari_generated.TransactionInfo, now time.Time) time.Time {
	if txn.Timestamp == 0 || txn.Timestamp > uint64(now.Unix()) {
		return now
	}
	return time.Unix(int64(txn.Timestamp), 0).UTC()
}

// transactionInfoIsInbound reports whether txn represents an inbound payment, per
// TransactionInfo.Direction's real proto enum (as opposed to
// TransactionEvent.Direction's plain string field — see
// transactionEventDirectionInbound's doc comment for the full format-difference
// rationale this mirrors).
func transactionInfoIsInbound(txn *tari_generated.TransactionInfo) bool {
	return txn.Direction == tari_generated.TransactionDirection_TRANSACTION_DIRECTION_INBOUND
}

// transactionInfoStatusText converts a TransactionInfo.Status enum value into the
// same short, space/hyphen-separated status text form mapStatus expects (mirroring
// TransactionEvent.Status's wire format) — see transactionEventDirectionInbound's
// doc comment for the full TransactionInfo-vs-TransactionEvent format-difference
// rationale this mirrors for Status too. TransactionInfo.Status is a real proto enum
// (unlike TransactionEvent.Status's plain string field), and its own .String() form
// is the long TRANSACTION_STATUS_* enum-name form (e.g.
// "TRANSACTION_STATUS_MINED_CONFIRMED"), which mapStatus's Contains-based matching
// does NOT understand as-is: the enum-name form uses underscores throughout (no
// hyphens at all), so a naive underscore-to-space substitution would turn
// "TRANSACTION_STATUS_ONE_SIDED_CONFIRMED" into "ONE SIDED CONFIRMED" — missing the
// hyphen mapStatus's "ONE-SIDED CONFIRMED" case actually requires. Rather than teach
// mapStatus two incompatible wire formats, this small, explicit adapter table
// converts every known TransactionStatus value to the exact short form its
// TransactionEvent.Status counterpart would use for the equivalent chain state, so
// mapStatus itself needs no changes to serve both callers.
func transactionInfoStatusText(status tari_generated.TransactionStatus) string {
	switch status {
	case tari_generated.TransactionStatus_TRANSACTION_STATUS_COMPLETED:
		return "Completed"
	case tari_generated.TransactionStatus_TRANSACTION_STATUS_BROADCAST:
		return "Broadcast"
	case tari_generated.TransactionStatus_TRANSACTION_STATUS_MINED_UNCONFIRMED:
		return "Mined Unconfirmed"
	case tari_generated.TransactionStatus_TRANSACTION_STATUS_IMPORTED:
		return "Imported"
	case tari_generated.TransactionStatus_TRANSACTION_STATUS_PENDING:
		return "Pending"
	case tari_generated.TransactionStatus_TRANSACTION_STATUS_COINBASE:
		return "Coinbase"
	case tari_generated.TransactionStatus_TRANSACTION_STATUS_MINED_CONFIRMED:
		return "Mined Confirmed"
	case tari_generated.TransactionStatus_TRANSACTION_STATUS_REJECTED:
		return "Rejected"
	case tari_generated.TransactionStatus_TRANSACTION_STATUS_ONE_SIDED_UNCONFIRMED:
		return "One-Sided Unconfirmed"
	case tari_generated.TransactionStatus_TRANSACTION_STATUS_ONE_SIDED_CONFIRMED:
		return "One-Sided Confirmed"
	case tari_generated.TransactionStatus_TRANSACTION_STATUS_QUEUED:
		return "Queued"
	case tari_generated.TransactionStatus_TRANSACTION_STATUS_NOT_FOUND:
		return "Not Found"
	case tari_generated.TransactionStatus_TRANSACTION_STATUS_COINBASE_UNCONFIRMED:
		return "Coinbase Unconfirmed"
	case tari_generated.TransactionStatus_TRANSACTION_STATUS_COINBASE_CONFIRMED:
		return "Coinbase Confirmed"
	case tari_generated.TransactionStatus_TRANSACTION_STATUS_COINBASE_NOT_IN_BLOCK_CHAIN:
		return "Coinbase Not In Block Chain"
	case tari_generated.TransactionStatus_TRANSACTION_STATUS_MINED_CONFIRMED_LOCKED:
		return "Mined Confirmed Locked"
	case tari_generated.TransactionStatus_TRANSACTION_STATUS_ONE_SIDED_CONFIRMED_LOCKED:
		return "One-Sided Confirmed Locked"
	case tari_generated.TransactionStatus_TRANSACTION_STATUS_COINBASE_CONFIRMED_LOCKED:
		return "Coinbase Confirmed Locked"
	default:
		// Genuinely unrecognized enum value (e.g. a future wallet.proto addition
		// this gateway doesn't know about yet) — fall back to the enum's own
		// String() form. mapStatus's default branch will treat this as
		// rejection-shaped, same as any other unrecognized status string.
		return status.String()
	}
}
