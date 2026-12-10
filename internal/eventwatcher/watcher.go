// Package eventwatcher implements Phase 1b's background loop: consuming the wallet's
// live transaction-event stream and updating invoice status accordingly, firing a
// webhook exactly once per invoice-status transition.
package eventwatcher

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"strconv"
	"strings"
	"time"

	"github.com/Jagtech-Services/go-tari-grpc-lib/v3/tari_generated"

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
	}
}

// mapStatus maps a tari_generated.TransactionEvent's wallet-reported Status string to
// an invoice status + the webhook "event" field that should accompany that
// transition, per the task brief's exact mapping table.
//
// PLACEHOLDER, NEEDS REVIEW: this is a best-effort v1 heuristic derived from the real
// TransactionStatus enum names (tari_protos/wallet.proto), not a mapping the project
// owner (Alex) has explicitly signed off on — same "flag as unconfirmed" treatment as
// Phase 1a's DefaultConfirmationDepth/DefaultInvoiceTTLMinutes placeholders.
//
// This deliberately does NOT independently count confirmations against
// config.ConfirmationDepth: MINED_CONFIRMED is trusted as-is, on the assumption the
// wallet's own daemon-side confirmation threshold already decided when to emit that
// status. Doing our own block-height-based confirmation counting would require also
// consuming base-node chain height data this gateway doesn't have wired up in this
// pass — see the task brief's explicit "don't build that in this pass" instruction.
// config.ConfirmationDepth therefore remains unused/aspirational until that's built.
//
// IMPORTANT, LIVE-CONFIRMED 2026-09-13: unlike TransactionInfo.Status (from
// GetCompletedTransactions/GetBlockHeightTransactions, which really does use the
// long TRANSACTION_STATUS_* enum-name form, e.g. "TRANSACTION_STATUS_MINED_CONFIRMED"
// — confirmed via grpcurl against a real minotari_console_wallet on Esmeralda
// testnet), TransactionEvent.Status (this function's input, from
// StreamTransactionEvents) is a plain proto `string` field, not an enum, and the
// wallet daemon populates it with minotari_console_wallet's
// LegacyTransactionStatus/TransactionStatus Display impl's human-readable, spaced
// form instead: "Broadcast", "Pending", "Mined Unconfirmed", "Mined Confirmed",
// "One-Sided Unconfirmed", "One-Sided Confirmed", "Rejected", etc. — confirmed live
// by triggering real one-sided/self transactions against a real wallet and observing
// StreamTransactionEvents emit e.g. status="One-Sided Unconfirmed" then
// status="Mined Confirmed"/"One-Sided Confirmed" for the same transaction, and cross-
// checked directly against minotari_console_wallet's own source
// (base_layer/common_types/src/transaction.rs's `impl Display for
// LegacyTransactionStatus`). The matching below is therefore done against the
// space/hyphen-separated short form (case-insensitively, via an upper-cased
// comparison, to tolerate any casing drift) — NOT the TRANSACTION_STATUS_* long form,
// which this field never emits. Do not "fix" this back to underscore-separated
// TRANSACTION_STATUS_* matching; that is TransactionInfo.Status's format, not this
// one's.
//
// FIX (S5/AI-06, 2026-09-13 deep readiness review, live-verified evidence cited in
// this fix's own commit): a normal interactive payment's very first status is
// "Completed" (negotiated, not yet broadcast) — this is NOT a rejection, but before
// this fix it fell into the default branch below and fired a false
// payment.rejected webhook before the same payment later correctly progressed to
// seen/confirmed. "Queued"/"Imported"/"Coinbase" are the same story: all
// legitimate, in-progress-or-otherwise-valid, non-terminal wallet states, none of
// them a rejection. The default branch below is now scoped to genuinely
// unexpected/rejection-shaped statuses only ("Rejected", unrecognized values) — see
// its own comment.
func mapStatus(status string) (invoiceStatus, webhookEvent string) {
	upper := strings.ToUpper(status)
	switch {
	case strings.Contains(upper, "MINED CONFIRMED"), strings.Contains(upper, "ONE-SIDED CONFIRMED"):
		return invoice.StatusConfirmed, "payment.confirmed"
	case strings.Contains(upper, "BROADCAST"), strings.Contains(upper, "PENDING"),
		strings.Contains(upper, "MINED UNCONFIRMED"), strings.Contains(upper, "ONE-SIDED UNCONFIRMED"):
		return invoice.StatusSeen, "payment.seen"
	case strings.Contains(upper, "COMPLETED"), strings.Contains(upper, "QUEUED"),
		strings.Contains(upper, "IMPORTED"), strings.Contains(upper, "COINBASE"):
		// All valid, in-progress/non-terminal wallet states (S5/AI-06 fix, see
		// this function's doc comment) — "Completed" in particular is a normal
		// interactive payment's very first status, pre-broadcast, not a
		// rejection.
		return invoice.StatusSeen, "payment.seen"
	default:
		// Genuinely unexpected/rejection-shaped statuses only: REJECTED,
		// NOT_FOUND, or any other truly unrecognized value — treat as a
		// chain-level rejection, distinct from a merchant/customer-initiated
		// cancellation — see invoice.StatusRejected's doc comment for why this
		// is its own status value rather than reusing invoice.StatusCancelled.
		// This is deliberately NOT a catch-all for "anything not on the happy
		// path" anymore (that was the S5/AI-06 bug this fix closes) — every
		// known valid in-progress/non-terminal status has its own explicit
		// case above now.
		return invoice.StatusRejected, "payment.rejected"
	}
}

// isTerminalStatus reports whether status is one of invoice.TerminalStatuses — see
// that var's doc comment (task brief part 1, S2/AI-05 fix) for the full rationale.
// Used by handleEvent to guard against a later wallet event (a stray re-broadcast
// status echo, or a reorg-driven re-emit of an unconfirmed status for an
// already-mined tx) moving an already-terminal invoice backwards.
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
	w.handleTransaction(ctx, paymentID, txn.TxId, txn.Status, txn.Amount)
}

// handleTransaction is the shared core "given a payment_id-correlated transaction
// status + amount, decide the new invoice state and possibly fire a webhook" logic,
// called from two places: the live event-stream path (handleEvent above, adapting a
// *tari_generated.TransactionEvent) and the reconciliation path (Reconcile below,
// adapting a *tari_generated.TransactionInfo).
//
// status must already be in the short, space/hyphen-separated wire form mapStatus
// expects — transactionInfoStatusText below is the adapter that produces this form
// from TransactionInfo.Status's long enum-name form.
//
// All database writes for one transaction happen in applyTransaction, inside a single
// database transaction; the webhook HTTP send (if any) happens here, after that
// commit, since an outbound HTTP call has no business holding a database
// transaction and an invoice row lock open around it.
func (w *Watcher) handleTransaction(ctx context.Context, paymentID, txID, status string, amount uint64) {
	delivery, err := w.applyTransaction(ctx, paymentID, txID, status, amount)
	if err != nil {
		// Nothing was committed (applyTransaction rolls back on any error), so
		// this event had no effect at all. A later event for the same payment,
		// or the next Reconcile pass, re-reads the transaction from the wallet
		// and applies it — safely, since the ledger makes that idempotent.
		log.Printf("eventwatcher: apply transaction (payment_id=%q, tx_id=%s, status=%q): %v (skipping event)", paymentID, txID, status, err)
		return
	}
	if delivery == nil {
		return
	}
	if err := webhook.Attempt(ctx, w.webhookStore, w.sender, delivery); err != nil {
		log.Printf("eventwatcher: webhook delivery attempt bookkeeping for invoice %s: %v", delivery.InvoiceID, err)
	}
}

// applyTransaction records one wallet transaction against its invoice and applies
// whatever invoice status transition follows from it, atomically: the ledger upsert,
// the recomputed received total, the status update, and the pending webhook-delivery
// row (if a transition happened and a callback URL is configured) all commit
// together or not at all. The invoice row is locked (SELECT ... FOR UPDATE) for the
// duration, so events for the same invoice are serialized and the TTL sweep cannot
// change the invoice's status between the decision and the write.
//
// Returns the delivery row to attempt, or nil if there is nothing to send.
//
// Received-amount accounting goes through the invoice_transactions ledger
// (invoice.Store.RecordTransactionTx), keyed on tx_id: seeing the same transaction
// again — a duplicate stream event, or Reconcile re-reading wallet history after a
// restart/reconnect — never counts its amount twice. Only transactions the wallet
// reports as confirmed count toward the received total.
//
// The ledger is updated even when the invoice is already terminal. The terminal
// guard still means no status change and no webhook, but a payment that confirms
// after the invoice expired/was rejected (or a second payment to an already
// confirmed invoice) is now recorded and reflected in AmountReceivedUTari instead
// of leaving only a log line.
func (w *Watcher) applyTransaction(ctx context.Context, paymentID, txID, status string, amount uint64) (*webhook.Delivery, error) {
	tx, err := w.invoiceStore.Pool().Begin(ctx)
	if err != nil {
		return nil, fmt.Errorf("begin tx: %w", err)
	}
	// Rollback is a safe no-op once Commit has succeeded.
	defer func() { _ = tx.Rollback(ctx) }()

	inv, err := w.invoiceStore.GetByPaymentIDForUpdateTx(ctx, tx, paymentID)
	if err != nil {
		if errors.Is(err, invoice.ErrNotFound) {
			// Could be unrelated wallet activity — not an error.
			log.Printf("eventwatcher: no invoice found for payment_id %q, skipping (tx_id=%s)", paymentID, txID)
			return nil, nil
		}
		return nil, fmt.Errorf("lookup invoice: %w", err)
	}

	mappedStatus, webhookEvent := mapStatus(status)
	previousStatus := inv.Status

	total, alreadyConfirmed, err := w.invoiceStore.RecordTransactionTx(ctx, tx, inv.ID, txID, amount, mappedStatus, status)
	if err != nil {
		return nil, fmt.Errorf("record transaction for invoice %s: %w", inv.ID, err)
	}

	// Terminal-state guard (S2/AI-05): once an invoice has reached a terminal
	// status (invoice.TerminalStatuses), no later event may change its status or
	// fire a webhook. The ledger row and received total written above are still
	// committed.
	if isTerminalStatus(previousStatus) {
		if err := tx.Commit(ctx); err != nil {
			return nil, fmt.Errorf("commit tx: %w", err)
		}
		if mappedStatus == invoice.StatusConfirmed && !alreadyConfirmed {
			log.Printf("eventwatcher: PAYMENT ON TERMINAL INVOICE: invoice %s (payment_id=%s, order_ref=%s, status=%q) received a confirmed transaction (tx_id=%s, %d utari; received total now %d/%d utari) — recorded, status unchanged, no webhook", inv.ID, inv.PaymentID, inv.OrderRef, previousStatus, txID, amount, total, inv.AmountUTari)
		} else {
			log.Printf("eventwatcher: invoice %s already in terminal status %q, ignoring post-terminal event (tx_id=%s, computed_status=%q)", inv.ID, previousStatus, txID, mappedStatus)
		}
		return nil, nil
	}

	// This transaction is already confirmed in the ledger and the wallet now
	// reports it as something else. RecordTransactionTx left the ledger untouched
	// (see its doc comment: reorg handling is not built yet), and the invoice
	// must not move backwards (e.g. underpaid -> seen/rejected) on the strength of
	// a stale or reorg-driven status for funds already counted.
	if alreadyConfirmed && mappedStatus != invoice.StatusConfirmed {
		log.Printf("eventwatcher: invoice %s: tx_id=%s is already recorded as confirmed but the wallet now reports %q — ignoring (possible reorg; not handled automatically)", inv.ID, txID, status)
		return nil, nil
	}

	newStatus := mappedStatus
	var confirmedAt *time.Time

	if mappedStatus == invoice.StatusConfirmed {
		// "received >= invoiced" is the pass condition (design decision from the
		// C2 fix, not reopened here): overpayment confirms normally, underpayment
		// lands in StatusUnderpaid until further confirmed transactions bring the
		// ledger total up to the invoiced amount.
		now := time.Now().UTC()
		switch {
		case total < inv.AmountUTari:
			newStatus = invoice.StatusUnderpaid
			webhookEvent = "payment.underpaid"
		case now.After(inv.ExpiresAt):
			// TTL confirm-time check: the periodic ExpireStale sweep alone can
			// lose a race against a payment landing between expires_at passing
			// and the next sweep tick. The payment is recorded in the ledger
			// (above); the invoice goes to expired and — unchanged from before,
			// and still an open decision for the project owner — no webhook
			// fires for it.
			log.Printf("eventwatcher: LATE PAYMENT: invoice %s (payment_id=%s, order_ref=%s) received a confirming amount (%d/%d utari, tx_id=%s) AFTER its expires_at (%s, now %s) — setting status expired, NOT firing payment.confirmed", inv.ID, inv.PaymentID, inv.OrderRef, total, inv.AmountUTari, txID, inv.ExpiresAt.Format(time.RFC3339), now.Format(time.RFC3339))
			if err := w.invoiceStore.UpdateStatusTx(ctx, tx, inv.ID, invoice.StatusExpired, nil); err != nil {
				return nil, fmt.Errorf("update status to %q (late payment): %w", invoice.StatusExpired, err)
			}
			if err := tx.Commit(ctx); err != nil {
				return nil, fmt.Errorf("commit tx: %w", err)
			}
			return nil, nil
		default:
			confirmedAt = &now
		}
	}

	if previousStatus == newStatus {
		// No status transition (e.g. a repeat event) — commit the ledger write,
		// fire no webhook.
		if err := tx.Commit(ctx); err != nil {
			return nil, fmt.Errorf("commit tx: %w", err)
		}
		return nil, nil
	}

	if err := w.invoiceStore.UpdateStatusTx(ctx, tx, inv.ID, newStatus, confirmedAt); err != nil {
		return nil, fmt.Errorf("update status to %q: %w", newStatus, err)
	}

	var delivery *webhook.Delivery
	if w.callbackURL == "" {
		log.Printf("eventwatcher: webhook callback URL not configured, skipping webhook for invoice %s (event=%s)", inv.ID, webhookEvent)
	} else {
		payload := webhook.Payload{
			InvoiceID:           inv.ID.String(),
			PaymentID:           inv.PaymentID,
			OrderRef:            inv.OrderRef,
			Status:              newStatus,
			AmountUTari:         inv.AmountUTari,
			AmountReceivedUTari: total,
			TxID:                txID,
			Event:               webhookEvent,
		}
		if confirmedAt != nil {
			payload.ConfirmedAt = confirmedAt.Format(time.RFC3339)
		}
		body, err := json.Marshal(payload)
		if err != nil {
			return nil, fmt.Errorf("marshal webhook payload: %w", err)
		}
		// The delivery row is created in the same transaction as the status
		// update, so an invoice can never transition without a delivery row
		// existing for webhook.RetryFailedDeliveries to find.
		delivery, err = w.webhookStore.CreateTx(ctx, tx, inv.ID, w.callbackURL, body)
		if err != nil {
			return nil, fmt.Errorf("create delivery row: %w", err)
		}
	}

	if err := tx.Commit(ctx); err != nil {
		return nil, fmt.Errorf("commit tx: %w", err)
	}
	return delivery, nil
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
			w.handleTransaction(ctx, inv.PaymentID, txID, status, txn.Amount)
		}
	}
	return examined, nil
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
