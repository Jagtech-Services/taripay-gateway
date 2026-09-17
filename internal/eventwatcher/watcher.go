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
	"time"

	"github.com/Jagtech-Services/go-tari-grpc-lib/v3/tari_generated"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/Jagtech-Services/taripay-gateway/internal/invoice"
	"github.com/Jagtech-Services/taripay-gateway/internal/webhook"
)

// EventSourceFunc matches walletGRPC.StreamTransactionEvents' exact signature. Tests
// inject a fake event source instead of the real function so they never touch a real
// wallet gRPC connection — same DI pattern Phase 1a used for invoice.Store's
// ResolveAddressFunc.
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

	// worker sends the webhooks this watcher queues. By default the watcher runs
	// it inline after each commit; WithAsyncDelivery hands sending to a worker
	// running on its own goroutine instead.
	worker *webhook.Worker
	async  bool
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
		worker:       webhook.NewWorker(webhookStore, sender),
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
// This does NOT count confirmations against config.ConfirmationDepth: "Mined
// Confirmed" / "One-Sided Confirmed" are trusted as-is, on the assumption the
// wallet's own confirmation threshold decided when to report them.
// config.ConfirmationDepth remains unused until block-height tracking is built.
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

// Run opens the wallet's transaction-event stream and processes events until the
// stream ends (cleanly, or with an error) or ctx is cancelled. On a stream error
// (non-nil value from the error channel) it logs and returns the error; on ctx
// cancellation it returns ctx.Err(); on a clean end of stream it returns nil.
//
// This function deliberately has NO retry/backoff logic of its own — restart-with-
// backoff on error is cmd/gateway/main.go's job (a supervisor loop around Run), per
// the task brief.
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
				log.Printf("eventwatcher: stream error: %v", err)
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
						log.Printf("eventwatcher: stream error: %v", err)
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
	}
	if confirmedAt != nil {
		payload.ConfirmedAt = confirmedAt.UTC().Format(time.RFC3339)
	}
	delivery, err := w.webhookStore.CreateEventTx(ctx, tx, inv.ID, w.callbackURL, payload)
	if err != nil {
		return nil, fmt.Errorf("create delivery row: %w", err)
	}
	return delivery, nil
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
//   - A transaction first seen after an invoice's deadline does not reopen or pay
//     it. If the sweep has not closed the invoice yet, it is closed here first.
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

	tx, err := w.invoiceStore.Pool().Begin(ctx)
	if err != nil {
		return nil, fmt.Errorf("begin tx: %w", err)
	}
	// Rollback after a successful Commit is a harmless no-op (pgx.ErrTxClosed).
	defer func() { _ = tx.Rollback(ctx) }()

	inv, err := w.invoiceStore.GetByPaymentIDForUpdateTx(ctx, tx, paymentID)
	if err != nil {
		if errors.Is(err, invoice.ErrNotFound) {
			log.Printf("eventwatcher: no invoice found for payment_id %q, skipping (tx_id=%s)", paymentID, txID)
			return nil, nil
		}
		return nil, fmt.Errorf("lookup invoice: %w", err)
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
	commit := func() ([]*webhook.Delivery, error) {
		if err := tx.Commit(ctx); err != nil {
			return nil, fmt.Errorf("commit tx: %w", err)
		}
		return deliveries, nil
	}

	now := time.Now().UTC()
	currentStatus := inv.Status

	// A transaction first seen after the deadline, on an invoice the sweep has
	// not closed yet: close the invoice first, then treat the transaction as a
	// payment on a closed invoice (below).
	txIsLate := summary.TxFirstSeenAt.After(inv.ExpiresAt)
	if !isTerminalStatus(currentStatus) && txIsLate && now.After(w.deadline(inv, summary)) {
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
			log.Printf("eventwatcher: PAYMENT ON CLOSED INVOICE: invoice %s (payment_id=%s, order_ref=%s, status=%q) received a confirmed transaction (tx_id=%s, %d utari; received total now %d/%d utari) — recorded, status unchanged, firing %s", inv.ID, inv.PaymentID, inv.OrderRef, currentStatus, txID, amount, total, inv.AmountUTari, event)
			if err := queue(currentStatus, event, txID, nil); err != nil {
				return nil, err
			}
		}
		return commit()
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
		return commit()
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
	return commit()
}

// ExpireDue is the expiry sweep: it closes every open invoice that is past its
// deadline (see deadline) and fires "invoice.expired" for each, carrying whatever
// amount was received. Returns the number of invoices expired.
//
// Each invoice is decided under its own row lock, in its own database transaction,
// so the sweep and a concurrent payment event for the same invoice cannot both act
// on a stale view of it.
func (w *Watcher) ExpireDue(ctx context.Context) (int, error) {
	ids, err := w.invoiceStore.ListExpiryCandidates(ctx)
	if err != nil {
		return 0, fmt.Errorf("eventwatcher: expire due: %w", err)
	}

	expired := 0
	for _, id := range ids {
		if ctx.Err() != nil {
			return expired, ctx.Err()
		}
		delivery, didExpire, err := w.expireOne(ctx, id)
		if err != nil {
			log.Printf("eventwatcher: expire due: invoice %s: %v (skipping)", id, err)
			continue
		}
		if didExpire {
			expired++
		}
		if delivery != nil {
			w.attemptAll(ctx, []*webhook.Delivery{delivery})
		}
	}
	return expired, nil
}

func (w *Watcher) expireOne(ctx context.Context, id uuid.UUID) (*webhook.Delivery, bool, error) {
	tx, err := w.invoiceStore.Pool().Begin(ctx)
	if err != nil {
		return nil, false, fmt.Errorf("begin tx: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	inv, err := w.invoiceStore.GetByIDForUpdateTx(ctx, tx, id)
	if err != nil {
		return nil, false, fmt.Errorf("lookup invoice: %w", err)
	}
	if isTerminalStatus(inv.Status) {
		return nil, false, nil
	}
	summary, err := w.invoiceStore.LedgerSummaryTx(ctx, tx, inv.ID, "", inv.ExpiresAt)
	if err != nil {
		return nil, false, fmt.Errorf("ledger summary: %w", err)
	}
	if !time.Now().UTC().After(w.deadline(inv, summary)) {
		return nil, false, nil
	}

	if err := w.invoiceStore.UpdateStatusTx(ctx, tx, inv.ID, invoice.StatusExpired, nil); err != nil {
		return nil, false, fmt.Errorf("update status to %q: %w", invoice.StatusExpired, err)
	}
	delivery, err := w.queueWebhook(ctx, tx, inv, invoice.StatusExpired, EventInvoiceExpired, "", inv.AmountReceivedUTari, nil)
	if err != nil {
		return nil, false, err
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, false, fmt.Errorf("commit tx: %w", err)
	}
	return delivery, true, nil
}

// GetCompletedByPaymentIDFunc matches walletGRPC.GetCompletedTransactionsByPaymentID's
// exact signature — confirmed directly against the real go-tari-lib@def118969dbc
// dependency this repo pins (see that function's own doc comment in
// go-tari-lib/walletGRPC/wallet.go). Tests inject a fake instead of the real
// function, same DI pattern as EventSourceFunc above, so they never touch a real
// wallet gRPC connection.
type GetCompletedByPaymentIDFunc func(paymentID string) ([]*tari_generated.TransactionInfo, error)

// Reconcile is the reconciliation-after-downtime fix (task brief part 1, S2/I7): the
// live event-stream (Run/handleEvent above) only ever sees transaction events that
// are emitted WHILE it is connected — any payment that lands during a deploy, a
// crash-restart, or the restart-with-backoff window in cmd/gateway's
// runEventWatcherWithBackoff is missed forever unless something else catches it up
// afterwards. Reconcile is that catch-up: for every invoice this gateway still
// considers non-terminal (invoice.Store.ListNonTerminal — pending, seen, underpaid),
// it calls getCompletedByPaymentID with that invoice's PaymentID, and for every
// returned TransactionInfo, applies the exact same status-mapping/amount-check/
// terminal-guard/webhook decision handleEvent's live-stream path uses — via the
// shared handleTransaction helper, so neither path duplicates that logic (see
// handleTransaction's doc comment).
//
// TransactionInfo's Direction/Status fields use the long enum-name wire form
// (unlike TransactionEvent's short string form — see
// transactionEventDirectionInbound's doc comment for the full, live-confirmed
// explanation of why these two structs differ), and TxId is a uint64 rather than a
// string, so this function is also where that adaptation happens: transactionInfoIsInbound
// checks Direction, transactionInfoStatusText normalizes Status down to the same
// short form mapStatus expects, and strconv.FormatUint converts TxId to a string —
// all so handleTransaction itself never needs to know which wallet-gRPC shape a
// given call originated from.
//
// Returns the number of non-terminal invoices actually examined (regardless of
// whether any of them turned out to have a matching completed transaction) — the
// task brief's (int, error) return shape doesn't pin down exactly what the int
// means, so this is the definition chosen and documented here. A non-nil error is
// only returned for an infra-level failure listing non-terminal invoices in the
// first place (ListNonTerminal); a per-invoice getCompletedByPaymentID failure is
// logged and that invoice is skipped (not fatal to the rest of the pass) — same
// "log and keep going" precedent handleTransaction itself uses for a transient
// invoice-lookup failure.
//
// getCompletedByPaymentID returns EVERY known transaction for a payment ID, including
// ones this gateway has already processed. That is safe: handleTransaction records
// each transaction in the invoice_transactions ledger keyed on its tx_id, so
// re-applying history on every restart/reconnect never counts an amount twice. This
// relies on TransactionInfo.TxId (uint64, formatted in decimal here) and the live
// stream's TransactionEvent.TxId (string) being the same decimal form for the same
// transaction.
func (w *Watcher) Reconcile(ctx context.Context, getCompletedByPaymentID GetCompletedByPaymentIDFunc) (int, error) {
	invoices, err := w.invoiceStore.ListNonTerminal(ctx)
	if err != nil {
		return 0, fmt.Errorf("eventwatcher: reconcile: list non-terminal invoices: %w", err)
	}

	examined := 0
	for _, inv := range invoices {
		if ctx.Err() != nil {
			return examined, ctx.Err()
		}
		examined++

		txns, err := getCompletedByPaymentID(inv.PaymentID)
		if err != nil {
			log.Printf("eventwatcher: reconcile: get completed transactions for payment_id %q (invoice %s): %v (skipping)", inv.PaymentID, inv.ID, err)
			continue
		}

		for _, txn := range txns {
			if txn == nil {
				continue
			}
			if !transactionInfoIsInbound(txn) {
				// Outbound (this wallet's own sends) — not relevant to invoice
				// tracking, same treatment as handleEvent's own direction
				// filter above.
				continue
			}
			txID := strconv.FormatUint(txn.TxId, 10)
			status := transactionInfoStatusText(txn.Status)
			w.handleTransaction(ctx, inv.PaymentID, txID, status, txn.Amount, transactionInfoObservedAt(txn, time.Now()))
		}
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
// recorded and reported as "payment.late"; it never reopens the invoice.
//
// The decision is made under the invoice's row lock, in one database transaction
// with the status change and the webhook row, like every other status change.
func (w *Watcher) Cancel(ctx context.Context, id uuid.UUID) (*invoice.Invoice, error) {
	tx, err := w.invoiceStore.Pool().Begin(ctx)
	if err != nil {
		return nil, fmt.Errorf("eventwatcher: cancel: begin tx: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	inv, err := w.invoiceStore.GetByIDForUpdateTx(ctx, tx, id)
	if err != nil {
		return nil, err
	}
	switch inv.Status {
	case invoice.StatusCancelled:
		return inv, nil
	case invoice.StatusPending:
	default:
		return inv, fmt.Errorf("%w: invoice %s is %q", ErrNotCancellable, inv.ID, inv.Status)
	}

	if err := w.invoiceStore.UpdateStatusTx(ctx, tx, inv.ID, invoice.StatusCancelled, nil); err != nil {
		return nil, fmt.Errorf("eventwatcher: cancel: update status: %w", err)
	}
	delivery, err := w.queueWebhook(ctx, tx, inv, invoice.StatusCancelled, EventInvoiceCancelled, "", inv.AmountReceivedUTari, nil)
	if err != nil {
		return nil, fmt.Errorf("eventwatcher: cancel: %w", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, fmt.Errorf("eventwatcher: cancel: commit tx: %w", err)
	}
	inv.Status = invoice.StatusCancelled

	if delivery != nil {
		w.attemptAll(ctx, []*webhook.Delivery{delivery})
	}
	return inv, nil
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
	default:
		// Genuinely unrecognized enum value (e.g. a future wallet.proto addition
		// this gateway doesn't know about yet) — fall back to the enum's own
		// String() form. mapStatus's default branch will treat this as
		// rejection-shaped, same as any other unrecognized status string.
		return status.String()
	}
}

// PollOotleInvoiceFunc matches internal/ootlepay.Client.PollInvoice's exact signature
// (task brief "Ootle L2 stablecoin/native-resource payment support in
// taripay-gateway", section 3/4). Passed as a parameter to PollOotleInvoices below —
// same "pass the external-call func in per call, not stored on Watcher" precedent
// Reconcile's own GetCompletedByPaymentIDFunc parameter already sets for this package
// — rather than added to NewWatcher's constructor, which would force every existing
// 5-arg NewWatcher call site (including every test in this package) to change for a
// feature most deployments (L1-only merchants) never use. Tests inject a fake so they
// never touch a real Ootle indexer.
type PollOotleInvoiceFunc func(ctx context.Context, componentAddress string) (paid bool, heldResources []string, err error)

// PollOotleInvoices is the Ootle L2 polling loop's single pass (task brief section
// 4): for every non-terminal chain='ootle' invoice (invoice.Store.ListNonTerminalOotle),
// it calls pollInvoice against that invoice's OotleComponentAddress and applies the
// task brief's exact status-transition rule:
//
//   - paid == true -> StatusConfirmed, reusing fireWebhook (the SAME atomic
//     status-update + webhook-delivery path handleTransaction's live-stream/Reconcile
//     callers already use — see confirmOotleInvoice), so an Ootle
//     confirmation fires exactly the same "payment.confirmed" webhook shape an L1
//     confirmation does. The Invoice template's `pay()` is an exact-amount match
//     only (tari-ootle-invoice/src/lib.rs, "no tolerance range" per its own README),
//     so the confirmed amount is always the invoice's own AmountUTari — there is no
//     underpaid/overpaid concept on this chain in v1.
//   - paid == false && len(heldResources) > 0 -> invoice.Store.FlagTrapdoor(inv.ID),
//     NOT a status change (per the task brief's explicit instruction: money stuck is
//     a distinct, admin-panel-visible signal, not a new invoice.Status value) and NOT
//     a webhook (per this dispatch's "What NOT to do" section: no payment.trapdoor
//     webhook event is added without a project-owner decision).
//   - paid == false && len(heldResources) == 0 -> no change (still waiting for a
//     payment).
//
// Mirrors Reconcile's own (examined int, err error) shape/semantics: examined counts
// every non-terminal Ootle invoice looked at regardless of outcome; a per-invoice
// pollInvoice failure is logged and that invoice skipped (not fatal to the rest of
// the pass), matching handleTransaction/Reconcile's own "log and keep going"
// precedent for a single bad read. A non-nil error is only returned for an
// infra-level failure listing non-terminal Ootle invoices in the first place
// (ListNonTerminalOotle).
//
// NOTE (this dispatch's confirmed open question, cited in internal/ootlepay's own
// package doc comment): pollInvoice's real implementation (ootlepay.Client.PollInvoice)
// currently always reports paid=false — a confirmed github.com/tari-project/ootle-go
// v0.2.0 API gap, not a bug in this method — so in practice, until that upstream gap
// is resolved, this loop will only ever flag trapdoors, never auto-confirm an Ootle
// invoice. This method's own logic is written against the FULL documented contract
// above regardless, so it needs no changes once that gap is closed upstream — see
// this package's own tests, which exercise the paid==true path directly via a fake
// pollInvoice.
func (w *Watcher) PollOotleInvoices(ctx context.Context, pollInvoice PollOotleInvoiceFunc) (int, error) {
	invoices, err := w.invoiceStore.ListNonTerminalOotle(ctx)
	if err != nil {
		return 0, fmt.Errorf("eventwatcher: poll ootle invoices: list non-terminal ootle invoices: %w", err)
	}

	examined := 0
	for _, inv := range invoices {
		if ctx.Err() != nil {
			return examined, ctx.Err()
		}
		examined++

		if inv.OotleComponentAddress == nil || *inv.OotleComponentAddress == "" {
			log.Printf("eventwatcher: poll ootle invoices: invoice %s has chain=ootle but no ootle_component_address, skipping", inv.ID)
			continue
		}
		componentAddress := *inv.OotleComponentAddress

		paid, heldResources, err := pollInvoice(ctx, componentAddress)
		if err != nil {
			log.Printf("eventwatcher: poll ootle invoices: poll component %s (invoice %s): %v (skipping)", componentAddress, inv.ID, err)
			continue
		}

		switch {
		case paid:
			if err := w.confirmOotleInvoice(ctx, inv.ID, componentAddress); err != nil {
				log.Printf("eventwatcher: poll ootle invoices: confirm invoice %s: %v (skipping)", inv.ID, err)
			}
		case len(heldResources) > 0:
			if err := w.invoiceStore.FlagTrapdoor(ctx, inv.ID); err != nil {
				log.Printf("eventwatcher: poll ootle invoices: flag trapdoor for invoice %s: %v", inv.ID, err)
			}
		default:
			// No change: still waiting for a payment, nothing held.
		}
	}
	return examined, nil
}

// confirmOotleInvoice marks an Ootle invoice paid in full, the same way an L1
// payment does: under the invoice's row lock, in one database transaction, it
// records the payment in the ledger (keyed on the invoice's component address, so a
// repeated poll never counts it twice), sets the status to confirmed and queues
// "payment.confirmed". The Invoice template only reports paid for an exact-amount
// payment, so the amount recorded is the invoiced amount. An invoice that has been
// closed in the meantime is left alone apart from the ledger entry.
func (w *Watcher) confirmOotleInvoice(ctx context.Context, id uuid.UUID, componentAddress string) error {
	tx, err := w.invoiceStore.Pool().Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin tx: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	inv, err := w.invoiceStore.GetByIDForUpdateTx(ctx, tx, id)
	if err != nil {
		return fmt.Errorf("lookup invoice: %w", err)
	}
	total, alreadyConfirmed, err := w.invoiceStore.RecordTransactionTx(ctx, tx, inv.ID, componentAddress, inv.AmountUTari, invoice.StatusConfirmed, "ootle invoice component paid", time.Time{})
	if err != nil {
		return fmt.Errorf("record payment: %w", err)
	}

	var delivery *webhook.Delivery
	switch {
	case isTerminalStatus(inv.Status):
		if !alreadyConfirmed {
			log.Printf("eventwatcher: PAYMENT ON CLOSED INVOICE: ootle invoice %s (order_ref=%s, status=%q) was paid on-chain (component %s) after it was closed — recorded, status unchanged, firing %s", inv.ID, inv.OrderRef, inv.Status, componentAddress, EventPaymentLate)
			if delivery, err = w.queueWebhook(ctx, tx, inv, inv.Status, EventPaymentLate, componentAddress, total, nil); err != nil {
				return err
			}
		}
	default:
		now := time.Now().UTC()
		if err := w.invoiceStore.UpdateStatusTx(ctx, tx, inv.ID, invoice.StatusConfirmed, &now); err != nil {
			return fmt.Errorf("update status: %w", err)
		}
		if delivery, err = w.queueWebhook(ctx, tx, inv, invoice.StatusConfirmed, EventPaymentConfirmed, componentAddress, total, &now); err != nil {
			return err
		}
	}

	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("commit tx: %w", err)
	}
	if delivery != nil {
		w.attemptAll(ctx, []*webhook.Delivery{delivery})
	}
	return nil
}
