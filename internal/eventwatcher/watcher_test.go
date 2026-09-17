package eventwatcher

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/Jagtech-Services/go-tari-grpc-lib/v3/tari_generated"

	"github.com/Jagtech-Services/taripay-gateway/internal/db"
	"github.com/Jagtech-Services/taripay-gateway/internal/invoice"
	"github.com/Jagtech-Services/taripay-gateway/internal/webhook"
)

// setupStores connects to TARIPAY_TEST_POSTGRES_DSN, migrates a clean schema, and
// returns an invoice.Store and webhook.Store both backed by the same real Postgres
// pool — matching Phase 1a's DI precedent of only faking the pieces that talk to an
// external system (here: the wallet event stream and the HTTP sender), not the
// database layer. Skips the calling test if no live Postgres DSN is configured.
func setupStores(t *testing.T) (*invoice.Store, *webhook.Store) {
	t.Helper()
	dsn := os.Getenv("TARIPAY_TEST_POSTGRES_DSN")
	if dsn == "" {
		t.Skip("SKIP: TARIPAY_TEST_POSTGRES_DSN not set, no live Postgres to test against")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatalf("pgxpool.New: %v", err)
	}
	t.Cleanup(pool.Close)

	database := &db.DB{Pool: pool}
	if _, err := pool.Exec(ctx, `DROP TABLE IF EXISTS schema_migrations, invoice_transactions, webhook_deliveries, invoices CASCADE`); err != nil {
		t.Fatalf("cleanup before test: %v", err)
	}
	if err := database.Migrate(ctx); err != nil {
		t.Fatalf("Migrate() error = %v", err)
	}

	invoiceStore := invoice.NewStore(pool, func(paymentID string) (string, error) {
		return "fake-address-for-" + paymentID, nil
	})
	return invoiceStore, webhook.NewStore(pool)
}

// spySender records every Send call (without performing real HTTP requests) and
// always reports success — sufficient for this package's tests, which only assert
// HOW MANY TIMES a webhook was fired and for which invoices, not delivery-outcome
// bookkeeping (that's webhook package's own TestAttempt_* tests' job).
type spySender struct {
	mu    sync.Mutex
	calls int
}

func (s *spySender) Send(ctx context.Context, callbackURL string, payload []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls++
	return 200, nil
}

func (s *spySender) callCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.calls
}

// fakeEventSource returns an EventSourceFunc that yields exactly the given events (in
// order) on a buffered channel, then closes both channels cleanly with no error —
// simulating a normal end-of-stream. This exercises the same channel-closing sequence
// go-tari-lib's real StreamTransactionEvents uses (errCh closes, then eventsCh
// closes), per that function's own doc comment.
func fakeEventSource(evs []*tari_generated.TransactionEventResponse) EventSourceFunc {
	return func(ctx context.Context) (<-chan *tari_generated.TransactionEventResponse, <-chan error) {
		events := make(chan *tari_generated.TransactionEventResponse, len(evs))
		errs := make(chan error)
		for _, ev := range evs {
			events <- ev
		}
		close(errs)
		close(events)
		return events, errs
	}
}

// inboundEvent/outboundEvent's Direction fixtures use "Inbound"/"Outbound" — the
// SHORT form tari_generated.TransactionEvent.Direction actually uses on the wire
// (confirmed live against a real minotari_console_wallet on 2026-09-13; see
// transactionEventDirectionInbound's doc comment in watcher.go). Earlier revisions
// of these fixtures used the long enum-name form
// ("TRANSACTION_DIRECTION_INBOUND"/"_OUTBOUND"), which is what
// tari_generated.TransactionInfo.Direction (a different struct, from
// GetCompletedTransactions) uses — that mismatch let watcher.go's Direction check
// ship broken against real traffic while these mock-fixture-based tests kept passing
// against the same wrong assumption. Don't revert this back to the long form.
func inboundEvent(paymentID, status, txID string) *tari_generated.TransactionEventResponse {
	return inboundEventWithAmount(paymentID, status, txID, 1000)
}

// inboundEventWithAmount is inboundEvent with an explicit txn.Amount, for the C2
// amount-received-check tests below (TestRun_Underpaid*/TestRun_Overpayment) that need
// to control the received amount independently of invA/invB/invC's shared 1000
// default.
func inboundEventWithAmount(paymentID, status, txID string, amount uint64) *tari_generated.TransactionEventResponse {
	return &tari_generated.TransactionEventResponse{
		Transaction: &tari_generated.TransactionEvent{
			Event:         "Received",
			TxId:          txID,
			Status:        status,
			Direction:     "Inbound",
			Amount:        amount,
			UserPaymentId: []byte(paymentID),
		},
	}
}

func outboundEvent(paymentID, status, txID string) *tari_generated.TransactionEventResponse {
	return &tari_generated.TransactionEventResponse{
		Transaction: &tari_generated.TransactionEvent{
			Event:         "Sent",
			TxId:          txID,
			Status:        status,
			Direction:     "Outbound",
			Amount:        1000,
			UserPaymentId: []byte(paymentID),
		},
	}
}

// inboundCompletedTxn builds a *tari_generated.TransactionInfo for
// TestReconcile_*/getCompletedByPaymentID mocks below — the TransactionInfo-shaped
// (long enum-name Direction/Status form, uint64 TxId) counterpart of
// inboundEventWithAmount above, exercising Reconcile's own adapter step
// (transactionInfoIsInbound/transactionInfoStatusText) rather than
// handleEvent's.
func inboundCompletedTxn(status tari_generated.TransactionStatus, txID uint64, amount uint64) *tari_generated.TransactionInfo {
	return &tari_generated.TransactionInfo{
		TxId:      txID,
		Status:    status,
		Direction: tari_generated.TransactionDirection_TRANSACTION_DIRECTION_INBOUND,
		Amount:    amount,
	}
}

func outboundCompletedTxn(status tari_generated.TransactionStatus, txID uint64, amount uint64) *tari_generated.TransactionInfo {
	return &tari_generated.TransactionInfo{
		TxId:      txID,
		Status:    status,
		Direction: tari_generated.TransactionDirection_TRANSACTION_DIRECTION_OUTBOUND,
		Amount:    amount,
	}
}

// TestRun_FullSequence exercises the brief's required scenario: an event for an
// unrelated/unknown payment_id, a first-time "seen" transition, a first-time
// "confirmed" transition, a repeat "confirmed" event that must NOT refire a webhook,
// and a "rejected" transition on a separate invoice.
func TestRun_FullSequence(t *testing.T) {
	invoiceStore, webhookStore := setupStores(t)
	ctx := context.Background()

	// invB's invoiced amount matches inboundEvent's fixed Amount (1000) exactly:
	// the C2 amount-received-check fix (see watcher.go's handleEvent) means an
	// event's confirmed transition now only sticks if the cumulative received
	// amount is >= the invoiced amount, so this fixture must actually pay the
	// invoice in full for this test's "first-time confirmed" expectation to
	// hold. See TestRun_Underpaid*/TestRun_Overpayment below for dedicated
	// coverage of the received-vs-invoiced comparison itself.
	invB, err := invoiceStore.Create(ctx, "order-b", 1000, time.Hour)
	if err != nil {
		t.Fatalf("create invB: %v", err)
	}
	invC, err := invoiceStore.Create(ctx, "order-c", 7000, time.Hour)
	if err != nil {
		t.Fatalf("create invC: %v", err)
	}
	invA, err := invoiceStore.Create(ctx, "order-a", 100, time.Hour)
	if err != nil {
		t.Fatalf("create invA (untouched control): %v", err)
	}

	// Status fixtures use "Broadcast"/"Mined Confirmed"/"Rejected" — the short,
	// space-separated form tari_generated.TransactionEvent.Status actually uses on
	// the wire (confirmed live on 2026-09-13; see mapStatus's doc comment in
	// watcher.go). The long TRANSACTION_STATUS_* enum-name form is what
	// tari_generated.TransactionInfo.Status (from GetCompletedTransactions) uses,
	// not this field.
	events := []*tari_generated.TransactionEventResponse{
		inboundEvent("unrelated-payment-id-does-not-exist", "Broadcast", "tx-unrelated"),
		outboundEvent(invB.PaymentID, "Mined Confirmed", "tx-outbound-ignored"),
		inboundEvent(invB.PaymentID, "Broadcast", "tx-b-1"),       // first-time seen
		inboundEvent(invB.PaymentID, "Mined Confirmed", "tx-b-2"), // first-time confirmed
		inboundEvent(invB.PaymentID, "Mined Confirmed", "tx-b-2"), // repeat confirmed - must NOT refire
		inboundEvent(invC.PaymentID, "Rejected", "tx-c-1"),        // a rejected payment that was never seen: invoice stays payable
	}

	spy := &spySender{}
	w := NewWatcher(invoiceStore, webhookStore, spy, "https://merchant.example/webhook", fakeEventSource(events))

	if err := w.Run(ctx); err != nil {
		t.Fatalf("Run() error = %v, want nil (clean end of stream)", err)
	}

	gotB, err := invoiceStore.GetByID(ctx, invB.ID)
	if err != nil {
		t.Fatalf("GetByID(invB) error = %v", err)
	}
	if gotB.Status != invoice.StatusConfirmed {
		t.Errorf("invB.Status = %q, want %q", gotB.Status, invoice.StatusConfirmed)
	}

	gotC, err := invoiceStore.GetByID(ctx, invC.ID)
	if err != nil {
		t.Fatalf("GetByID(invC) error = %v", err)
	}
	if gotC.Status != invoice.StatusPending {
		t.Errorf("invC.Status = %q, want %q (a rejected transaction must not close the invoice)", gotC.Status, invoice.StatusPending)
	}

	gotA, err := invoiceStore.GetByID(ctx, invA.ID)
	if err != nil {
		t.Fatalf("GetByID(invA) error = %v", err)
	}
	if gotA.Status != invoice.StatusPending {
		t.Errorf("invA.Status = %q, want %q (untouched by unrelated event)", gotA.Status, invoice.StatusPending)
	}

	// Exactly 2 webhooks fired: invB seen, invB confirmed. The repeat confirmed
	// event for invB must NOT have fired another, and invC never changed status.
	if got := spy.callCount(); got != 2 {
		t.Errorf("spy.callCount() = %d, want 2 (seen + confirmed, no refire on repeat confirmed)", got)
	}

	deliveries, err := webhookStore.ListRecent(ctx, 10)
	if err != nil {
		t.Fatalf("ListRecent() error = %v", err)
	}
	if len(deliveries) != 2 {
		t.Fatalf("len(deliveries) = %d, want 2", len(deliveries))
	}
	for _, d := range deliveries {
		if d.Status != webhook.StatusDelivered {
			t.Errorf("delivery %s status = %q, want %q", d.ID, d.Status, webhook.StatusDelivered)
		}
	}
}

// TestRun_NoCallbackURLSkipsWebhookButStillUpdatesStatus verifies invoice status
// updates happen even when webhook delivery is unconfigured (empty callbackURL) —
// per NewWatcher's doc comment, this must not be fatal.
func TestRun_NoCallbackURLSkipsWebhookButStillUpdatesStatus(t *testing.T) {
	invoiceStore, webhookStore := setupStores(t)
	ctx := context.Background()

	inv, err := invoiceStore.Create(ctx, "order-nocallback", 100, time.Hour)
	if err != nil {
		t.Fatalf("create invoice: %v", err)
	}

	events := []*tari_generated.TransactionEventResponse{
		inboundEvent(inv.PaymentID, "Mined Confirmed", "tx-1"),
	}
	spy := &spySender{}
	w := NewWatcher(invoiceStore, webhookStore, spy, "", fakeEventSource(events))

	if err := w.Run(ctx); err != nil {
		t.Fatalf("Run() error = %v, want nil", err)
	}

	got, err := invoiceStore.GetByID(ctx, inv.ID)
	if err != nil {
		t.Fatalf("GetByID() error = %v", err)
	}
	if got.Status != invoice.StatusConfirmed {
		t.Errorf("Status = %q, want %q", got.Status, invoice.StatusConfirmed)
	}
	if spy.callCount() != 0 {
		t.Errorf("spy.callCount() = %d, want 0 (no callback URL configured)", spy.callCount())
	}

	deliveries, err := webhookStore.ListRecent(ctx, 10)
	if err != nil {
		t.Fatalf("ListRecent() error = %v", err)
	}
	if len(deliveries) != 0 {
		t.Errorf("len(deliveries) = %d, want 0", len(deliveries))
	}
}

// TestRun_UnderpaidSingleEvent covers the C2-fix's core new behavior: a single
// confirmed-mapped event whose amount is less than the invoice's invoiced amount must
// NOT confirm the invoice — it must land in StatusUnderpaid instead, and the webhook
// fired must be "payment.underpaid" carrying both the invoiced and actually-received
// amounts.
func TestRun_UnderpaidSingleEvent(t *testing.T) {
	invoiceStore, webhookStore := setupStores(t)
	ctx := context.Background()

	inv, err := invoiceStore.Create(ctx, "order-underpaid", 5000, time.Hour)
	if err != nil {
		t.Fatalf("create invoice: %v", err)
	}

	events := []*tari_generated.TransactionEventResponse{
		inboundEventWithAmount(inv.PaymentID, "Mined Confirmed", "tx-underpaid-1", 3000),
	}
	spy := &spySender{}
	w := NewWatcher(invoiceStore, webhookStore, spy, "https://merchant.example/webhook", fakeEventSource(events))

	if err := w.Run(ctx); err != nil {
		t.Fatalf("Run() error = %v, want nil", err)
	}

	got, err := invoiceStore.GetByID(ctx, inv.ID)
	if err != nil {
		t.Fatalf("GetByID() error = %v", err)
	}
	if got.Status != invoice.StatusUnderpaid {
		t.Errorf("Status = %q, want %q", got.Status, invoice.StatusUnderpaid)
	}
	if got.ConfirmedAt != nil {
		t.Errorf("ConfirmedAt = %v, want nil (invoice never actually confirmed)", got.ConfirmedAt)
	}
	if got.AmountReceivedUTari != 3000 {
		t.Errorf("AmountReceivedUTari = %d, want 3000", got.AmountReceivedUTari)
	}

	if spy.callCount() != 1 {
		t.Fatalf("spy.callCount() = %d, want 1", spy.callCount())
	}

	deliveries, err := webhookStore.ListRecent(ctx, 10)
	if err != nil {
		t.Fatalf("ListRecent() error = %v", err)
	}
	if len(deliveries) != 1 {
		t.Fatalf("len(deliveries) = %d, want 1", len(deliveries))
	}

	var payload webhook.Payload
	if err := json.Unmarshal(deliveries[0].Payload, &payload); err != nil {
		t.Fatalf("unmarshal delivery payload: %v", err)
	}
	if payload.Event != "payment.underpaid" {
		t.Errorf("payload.Event = %q, want %q", payload.Event, "payment.underpaid")
	}
	if payload.Status != invoice.StatusUnderpaid {
		t.Errorf("payload.Status = %q, want %q", payload.Status, invoice.StatusUnderpaid)
	}
	if payload.AmountUTari != 5000 {
		t.Errorf("payload.AmountUTari (invoiced) = %d, want 5000", payload.AmountUTari)
	}
	if payload.AmountReceivedUTari != 3000 {
		t.Errorf("payload.AmountReceivedUTari = %d, want 3000", payload.AmountReceivedUTari)
	}
}

// TestRun_UnderpaidThenTopUpConfirms covers the "cumulative received amount" part of
// the C2 fix: an initial underpayment followed by a second event whose additional
// amount brings the running total exactly up to the invoiced amount must transition
// the invoice underpaid -> confirmed and fire exactly one "payment.confirmed" webhook
// — critically, NOT a second "payment.underpaid" webhook for the second event.
func TestRun_UnderpaidThenTopUpConfirms(t *testing.T) {
	invoiceStore, webhookStore := setupStores(t)
	ctx := context.Background()

	inv, err := invoiceStore.Create(ctx, "order-topup", 5000, time.Hour)
	if err != nil {
		t.Fatalf("create invoice: %v", err)
	}

	events := []*tari_generated.TransactionEventResponse{
		inboundEventWithAmount(inv.PaymentID, "Mined Confirmed", "tx-topup-1", 3000), // underpaid
		inboundEventWithAmount(inv.PaymentID, "Mined Confirmed", "tx-topup-2", 2000), // brings total to exactly 5000
	}
	spy := &spySender{}
	w := NewWatcher(invoiceStore, webhookStore, spy, "https://merchant.example/webhook", fakeEventSource(events))

	if err := w.Run(ctx); err != nil {
		t.Fatalf("Run() error = %v, want nil", err)
	}

	got, err := invoiceStore.GetByID(ctx, inv.ID)
	if err != nil {
		t.Fatalf("GetByID() error = %v", err)
	}
	if got.Status != invoice.StatusConfirmed {
		t.Errorf("Status = %q, want %q", got.Status, invoice.StatusConfirmed)
	}
	if got.ConfirmedAt == nil {
		t.Error("ConfirmedAt is nil, want it set once the invoice actually confirms")
	}
	if got.AmountReceivedUTari != 5000 {
		t.Errorf("AmountReceivedUTari = %d, want 5000 (cumulative across both events)", got.AmountReceivedUTari)
	}

	// Exactly 2 webhooks: payment.underpaid (first event), payment.confirmed
	// (second event) — NOT a duplicate payment.underpaid or any extra webhook.
	if spy.callCount() != 2 {
		t.Fatalf("spy.callCount() = %d, want 2", spy.callCount())
	}

	deliveries, err := webhookStore.ListRecent(ctx, 10)
	if err != nil {
		t.Fatalf("ListRecent() error = %v", err)
	}
	if len(deliveries) != 2 {
		t.Fatalf("len(deliveries) = %d, want 2", len(deliveries))
	}

	var deliveredEvents []string
	for _, d := range deliveries {
		var payload webhook.Payload
		if err := json.Unmarshal(d.Payload, &payload); err != nil {
			t.Fatalf("unmarshal delivery payload: %v", err)
		}
		deliveredEvents = append(deliveredEvents, payload.Event)
	}
	wantEvents := map[string]int{"payment.underpaid": 1, "payment.confirmed": 1}
	gotEvents := map[string]int{}
	for _, e := range deliveredEvents {
		gotEvents[e]++
	}
	for event, want := range wantEvents {
		if gotEvents[event] != want {
			t.Errorf("delivered event %q count = %d, want %d (got events: %v)", event, gotEvents[event], want, deliveredEvents)
		}
	}
	if len(gotEvents) != len(wantEvents) {
		t.Errorf("delivered events = %v, want exactly %v (no extra/duplicate events)", gotEvents, wantEvents)
	}
}

// TestRun_OverpaymentConfirmsNormally covers the design decision's other half:
// received > invoiced confirms normally, on the first event, with no special
// "overpaid" status.
func TestRun_OverpaymentConfirmsNormally(t *testing.T) {
	invoiceStore, webhookStore := setupStores(t)
	ctx := context.Background()

	inv, err := invoiceStore.Create(ctx, "order-overpaid", 1000, time.Hour)
	if err != nil {
		t.Fatalf("create invoice: %v", err)
	}

	events := []*tari_generated.TransactionEventResponse{
		inboundEventWithAmount(inv.PaymentID, "Mined Confirmed", "tx-overpaid-1", 1500),
	}
	spy := &spySender{}
	w := NewWatcher(invoiceStore, webhookStore, spy, "https://merchant.example/webhook", fakeEventSource(events))

	if err := w.Run(ctx); err != nil {
		t.Fatalf("Run() error = %v, want nil", err)
	}

	got, err := invoiceStore.GetByID(ctx, inv.ID)
	if err != nil {
		t.Fatalf("GetByID() error = %v", err)
	}
	if got.Status != invoice.StatusConfirmed {
		t.Errorf("Status = %q, want %q (overpayment confirms normally)", got.Status, invoice.StatusConfirmed)
	}
	if got.ConfirmedAt == nil {
		t.Error("ConfirmedAt is nil, want it set")
	}
	if got.AmountReceivedUTari != 1500 {
		t.Errorf("AmountReceivedUTari = %d, want 1500", got.AmountReceivedUTari)
	}

	if spy.callCount() != 1 {
		t.Fatalf("spy.callCount() = %d, want 1", spy.callCount())
	}

	deliveries, err := webhookStore.ListRecent(ctx, 10)
	if err != nil {
		t.Fatalf("ListRecent() error = %v", err)
	}
	if len(deliveries) != 1 {
		t.Fatalf("len(deliveries) = %d, want 1", len(deliveries))
	}
	var payload webhook.Payload
	if err := json.Unmarshal(deliveries[0].Payload, &payload); err != nil {
		t.Fatalf("unmarshal delivery payload: %v", err)
	}
	if payload.Event != "payment.confirmed" {
		t.Errorf("payload.Event = %q, want %q (no special overpaid event)", payload.Event, "payment.confirmed")
	}
	if payload.Status != invoice.StatusConfirmed {
		t.Errorf("payload.Status = %q, want %q", payload.Status, invoice.StatusConfirmed)
	}
	if payload.AmountUTari != 1000 {
		t.Errorf("payload.AmountUTari (invoiced) = %d, want 1000", payload.AmountUTari)
	}
	if payload.AmountReceivedUTari != 1500 {
		t.Errorf("payload.AmountReceivedUTari = %d, want 1500", payload.AmountReceivedUTari)
	}
}

// TestRun_TerminalStatusGuard_ConfirmedIgnoresLaterSeenEvent covers the S2/AI-05 fix
// (task brief part 1): once an invoice is confirmed (a terminal status), a later
// event that would otherwise map to "seen" must be completely ignored — status stays
// confirmed, confirmed_at is NOT nulled, and no second webhook fires.
func TestRun_TerminalStatusGuard_ConfirmedIgnoresLaterSeenEvent(t *testing.T) {
	invoiceStore, webhookStore := setupStores(t)
	ctx := context.Background()

	inv, err := invoiceStore.Create(ctx, "order-terminal-seen", 1000, time.Hour)
	if err != nil {
		t.Fatalf("create invoice: %v", err)
	}

	events := []*tari_generated.TransactionEventResponse{
		inboundEventWithAmount(inv.PaymentID, "Mined Confirmed", "tx-1", 1000), // confirms
		inboundEvent(inv.PaymentID, "Broadcast", "tx-2"),                       // stray later "seen" event, must be ignored
	}
	spy := &spySender{}
	w := NewWatcher(invoiceStore, webhookStore, spy, "https://merchant.example/webhook", fakeEventSource(events))

	if err := w.Run(ctx); err != nil {
		t.Fatalf("Run() error = %v, want nil", err)
	}

	got, err := invoiceStore.GetByID(ctx, inv.ID)
	if err != nil {
		t.Fatalf("GetByID() error = %v", err)
	}
	if got.Status != invoice.StatusConfirmed {
		t.Errorf("Status = %q, want %q (must not regress to seen)", got.Status, invoice.StatusConfirmed)
	}
	if got.ConfirmedAt == nil {
		t.Error("ConfirmedAt is nil, want it still set (must not be nulled by the later ignored event)")
	}

	if got := spy.callCount(); got != 1 {
		t.Errorf("spy.callCount() = %d, want 1 (only the initial confirm; the later post-terminal event fires no webhook)", got)
	}

	deliveries, err := webhookStore.ListRecent(ctx, 10)
	if err != nil {
		t.Fatalf("ListRecent() error = %v", err)
	}
	if len(deliveries) != 1 {
		t.Errorf("len(deliveries) = %d, want 1", len(deliveries))
	}
}

// TestRun_TerminalStatusGuard_ConfirmedIgnoresLaterRejectedEvent is the same guard,
// exercised with a later event that would otherwise map to "rejected" instead of
// "seen" — confirms the guard isn't accidentally scoped to only one downgrade
// direction.
func TestRun_TerminalStatusGuard_ConfirmedIgnoresLaterRejectedEvent(t *testing.T) {
	invoiceStore, webhookStore := setupStores(t)
	ctx := context.Background()

	inv, err := invoiceStore.Create(ctx, "order-terminal-rejected-after-confirm", 1000, time.Hour)
	if err != nil {
		t.Fatalf("create invoice: %v", err)
	}

	events := []*tari_generated.TransactionEventResponse{
		inboundEventWithAmount(inv.PaymentID, "Mined Confirmed", "tx-1", 1000), // confirms
		inboundEvent(inv.PaymentID, "Rejected", "tx-2"),                        // stray later "rejected" event, must be ignored
	}
	spy := &spySender{}
	w := NewWatcher(invoiceStore, webhookStore, spy, "https://merchant.example/webhook", fakeEventSource(events))

	if err := w.Run(ctx); err != nil {
		t.Fatalf("Run() error = %v, want nil", err)
	}

	got, err := invoiceStore.GetByID(ctx, inv.ID)
	if err != nil {
		t.Fatalf("GetByID() error = %v", err)
	}
	if got.Status != invoice.StatusConfirmed {
		t.Errorf("Status = %q, want %q (must not downgrade to rejected)", got.Status, invoice.StatusConfirmed)
	}
	if got.ConfirmedAt == nil {
		t.Error("ConfirmedAt is nil, want it still set (must not be nulled by the later ignored event)")
	}

	if got := spy.callCount(); got != 1 {
		t.Errorf("spy.callCount() = %d, want 1 (only the initial confirm; no webhook for the ignored rejected event)", got)
	}

	deliveries, err := webhookStore.ListRecent(ctx, 10)
	if err != nil {
		t.Fatalf("ListRecent() error = %v", err)
	}
	if len(deliveries) != 1 {
		t.Errorf("len(deliveries) = %d, want 1", len(deliveries))
	}
}

// TestRun_TerminalStatusGuard_RejectedInvoiceIsNotRevived: the gateway no longer
// moves invoices to "rejected" itself, but invoices rejected by earlier versions
// (or cancelled ones) are still closed. A confirmed payment to one must not revive
// it; the funds are recorded and reported as payment.late.
func TestRun_TerminalStatusGuard_RejectedInvoiceIsNotRevived(t *testing.T) {
	invoiceStore, webhookStore := setupStores(t)
	ctx := context.Background()

	inv, err := invoiceStore.Create(ctx, "order-terminal-rejected-revive", 1000, time.Hour)
	if err != nil {
		t.Fatalf("create invoice: %v", err)
	}
	if err := invoiceStore.UpdateStatus(ctx, inv.ID, invoice.StatusRejected, nil); err != nil {
		t.Fatalf("reject invoice: %v", err)
	}

	events := []*tari_generated.TransactionEventResponse{
		inboundEventWithAmount(inv.PaymentID, "Mined Confirmed", "tx-2", 1000),
	}
	spy := &spySender{}
	w := NewWatcher(invoiceStore, webhookStore, spy, "https://merchant.example/webhook", fakeEventSource(events))

	if err := w.Run(ctx); err != nil {
		t.Fatalf("Run() error = %v, want nil", err)
	}

	got, err := invoiceStore.GetByID(ctx, inv.ID)
	if err != nil {
		t.Fatalf("GetByID() error = %v", err)
	}
	if got.Status != invoice.StatusRejected {
		t.Errorf("Status = %q, want %q (must not be revived to confirmed)", got.Status, invoice.StatusRejected)
	}
	if got.ConfirmedAt != nil {
		t.Errorf("ConfirmedAt = %v, want nil (invoice never actually confirmed)", got.ConfirmedAt)
	}
	if got.AmountReceivedUTari != 1000 {
		t.Errorf("AmountReceivedUTari = %d, want 1000 (a confirmed payment to a closed invoice must still be recorded)", got.AmountReceivedUTari)
	}
	wantEvents(t, webhookStore, EventPaymentLate)
}

// TestApplyTransaction_RollsBackEverythingOnDeliveryRowFailure proves the ledger
// write, the received total, the status update and the delivery row really are one
// atomic unit: the delivery-row insert is forced to fail (the webhook_deliveries
// table is dropped), and nothing else may be left committed.
func TestApplyTransaction_RollsBackEverythingOnDeliveryRowFailure(t *testing.T) {
	invoiceStore, webhookStore := setupStores(t)
	ctx := context.Background()

	inv, err := invoiceStore.Create(ctx, "order-atomic-rollback", 1000, time.Hour)
	if err != nil {
		t.Fatalf("create invoice: %v", err)
	}

	if _, err := invoiceStore.Pool().Exec(ctx, `DROP TABLE webhook_deliveries`); err != nil {
		t.Fatalf("drop webhook_deliveries: %v", err)
	}

	spy := &spySender{}
	w := NewWatcher(invoiceStore, webhookStore, spy, "https://merchant.example/webhook", nil)

	delivery, err := w.applyTransaction(ctx, inv.PaymentID, "tx-1", "Mined Confirmed", 1000, time.Time{})
	if err == nil {
		t.Fatal("applyTransaction() error = nil, want a non-nil error from the failed delivery-row insert")
	}
	if delivery != nil {
		t.Errorf("applyTransaction() delivery = %v, want nil", delivery)
	}

	got, err := invoiceStore.GetByID(ctx, inv.ID)
	if err != nil {
		t.Fatalf("GetByID() error = %v", err)
	}
	if got.Status != invoice.StatusPending {
		t.Errorf("Status = %q, want %q (status update must have been rolled back)", got.Status, invoice.StatusPending)
	}
	if got.ConfirmedAt != nil {
		t.Errorf("ConfirmedAt = %v, want nil", got.ConfirmedAt)
	}
	if got.AmountReceivedUTari != 0 {
		t.Errorf("AmountReceivedUTari = %d, want 0 (received total must have been rolled back)", got.AmountReceivedUTari)
	}
	if n := ledgerRowCount(t, invoiceStore, inv); n != 0 {
		t.Errorf("ledger rows = %d, want 0 (ledger write must have been rolled back)", n)
	}
	if spy.callCount() != 0 {
		t.Errorf("spy.callCount() = %d, want 0", spy.callCount())
	}
}

// ledgerRowCount returns how many invoice_transactions rows exist for inv.
func ledgerRowCount(t *testing.T, invoiceStore *invoice.Store, inv *invoice.Invoice) int {
	t.Helper()
	var n int
	if err := invoiceStore.Pool().QueryRow(context.Background(), `SELECT count(*) FROM invoice_transactions WHERE invoice_id = $1`, inv.ID).Scan(&n); err != nil {
		t.Fatalf("count ledger rows: %v", err)
	}
	return n
}

// ---- ledger / double-counting tests ----

// TestRun_RepeatedConfirmedEventForSameTxDoesNotDoubleCount: the wallet emitting
// "Mined Confirmed" twice for the same underpaying transaction must not turn an
// underpaid invoice into a confirmed one.
func TestRun_RepeatedConfirmedEventForSameTxDoesNotDoubleCount(t *testing.T) {
	invoiceStore, webhookStore := setupStores(t)
	ctx := context.Background()

	inv, err := invoiceStore.Create(ctx, "order-dup-event", 5000, time.Hour)
	if err != nil {
		t.Fatalf("create invoice: %v", err)
	}

	events := []*tari_generated.TransactionEventResponse{
		inboundEventWithAmount(inv.PaymentID, "Mined Confirmed", "7001", 2500),
		inboundEventWithAmount(inv.PaymentID, "Mined Confirmed", "7001", 2500),
		inboundEventWithAmount(inv.PaymentID, "Mined Confirmed", "7001", 2500),
	}
	spy := &spySender{}
	w := NewWatcher(invoiceStore, webhookStore, spy, "https://merchant.example/webhook", fakeEventSource(events))
	if err := w.Run(ctx); err != nil {
		t.Fatalf("Run() error = %v, want nil", err)
	}

	got, err := invoiceStore.GetByID(ctx, inv.ID)
	if err != nil {
		t.Fatalf("GetByID() error = %v", err)
	}
	if got.Status != invoice.StatusUnderpaid {
		t.Errorf("Status = %q, want %q (one 2500 payment against a 5000 invoice)", got.Status, invoice.StatusUnderpaid)
	}
	if got.AmountReceivedUTari != 2500 {
		t.Errorf("AmountReceivedUTari = %d, want 2500", got.AmountReceivedUTari)
	}
	if got := spy.callCount(); got != 1 {
		t.Errorf("spy.callCount() = %d, want 1 (one payment.underpaid, nothing for the repeats)", got)
	}
}

// TestReconcile_RepeatedPassesDoNotDoubleCount is the payment-bypass regression
// test: an underpaid invoice must stay underpaid, with the same received total, no
// matter how many times Reconcile re-reads the same transaction from the wallet
// (it runs on every gateway start and every stream reconnect).
func TestReconcile_RepeatedPassesDoNotDoubleCount(t *testing.T) {
	invoiceStore, webhookStore := setupStores(t)
	ctx := context.Background()

	inv, err := invoiceStore.Create(ctx, "order-reconcile-repeat", 5000, time.Hour)
	if err != nil {
		t.Fatalf("create invoice: %v", err)
	}

	getCompleted := func(paymentID string) ([]*tari_generated.TransactionInfo, error) {
		return []*tari_generated.TransactionInfo{
			inboundCompletedTxn(tari_generated.TransactionStatus_TRANSACTION_STATUS_MINED_CONFIRMED, 7002, 2500),
		}, nil
	}
	spy := &spySender{}
	w := NewWatcher(invoiceStore, webhookStore, spy, "https://merchant.example/webhook", nil)

	for i := 0; i < 4; i++ {
		if _, err := w.Reconcile(ctx, getCompleted); err != nil {
			t.Fatalf("Reconcile() pass %d error = %v", i+1, err)
		}
	}

	got, err := invoiceStore.GetByID(ctx, inv.ID)
	if err != nil {
		t.Fatalf("GetByID() error = %v", err)
	}
	if got.Status != invoice.StatusUnderpaid {
		t.Errorf("Status = %q, want %q after 4 reconcile passes over one 2500 payment", got.Status, invoice.StatusUnderpaid)
	}
	if got.AmountReceivedUTari != 2500 {
		t.Errorf("AmountReceivedUTari = %d, want 2500", got.AmountReceivedUTari)
	}
	if n := ledgerRowCount(t, invoiceStore, inv); n != 1 {
		t.Errorf("ledger rows = %d, want 1", n)
	}
	if got := spy.callCount(); got != 1 {
		t.Errorf("spy.callCount() = %d, want 1", got)
	}
}

// TestReconcile_AfterLiveEventForSameTxDoesNotDoubleCount: a transaction first seen
// on the live stream (string tx_id) and then re-read by Reconcile (uint64 tx_id) is
// the same ledger row, and a genuine second transaction still tops the invoice up.
func TestReconcile_AfterLiveEventForSameTxDoesNotDoubleCount(t *testing.T) {
	invoiceStore, webhookStore := setupStores(t)
	ctx := context.Background()

	inv, err := invoiceStore.Create(ctx, "order-live-then-reconcile", 5000, time.Hour)
	if err != nil {
		t.Fatalf("create invoice: %v", err)
	}

	spy := &spySender{}
	live := []*tari_generated.TransactionEventResponse{
		inboundEventWithAmount(inv.PaymentID, "Mined Confirmed", "7003", 2500),
	}
	w := NewWatcher(invoiceStore, webhookStore, spy, "https://merchant.example/webhook", fakeEventSource(live))
	if err := w.Run(ctx); err != nil {
		t.Fatalf("Run() error = %v, want nil", err)
	}

	history := []*tari_generated.TransactionInfo{
		inboundCompletedTxn(tari_generated.TransactionStatus_TRANSACTION_STATUS_MINED_CONFIRMED, 7003, 2500),
	}
	getCompleted := func(paymentID string) ([]*tari_generated.TransactionInfo, error) { return history, nil }

	if _, err := w.Reconcile(ctx, getCompleted); err != nil {
		t.Fatalf("Reconcile() error = %v", err)
	}
	got, err := invoiceStore.GetByID(ctx, inv.ID)
	if err != nil {
		t.Fatalf("GetByID() error = %v", err)
	}
	if got.Status != invoice.StatusUnderpaid || got.AmountReceivedUTari != 2500 {
		t.Fatalf("after reconcile of the same tx: Status = %q, AmountReceivedUTari = %d, want %q, 2500", got.Status, got.AmountReceivedUTari, invoice.StatusUnderpaid)
	}

	// A real top-up transaction appears in wallet history.
	history = append(history, inboundCompletedTxn(tari_generated.TransactionStatus_TRANSACTION_STATUS_MINED_CONFIRMED, 7004, 2500))
	if _, err := w.Reconcile(ctx, getCompleted); err != nil {
		t.Fatalf("Reconcile() error = %v", err)
	}
	got, err = invoiceStore.GetByID(ctx, inv.ID)
	if err != nil {
		t.Fatalf("GetByID() error = %v", err)
	}
	if got.Status != invoice.StatusConfirmed || got.AmountReceivedUTari != 5000 {
		t.Errorf("after top-up: Status = %q, AmountReceivedUTari = %d, want %q, 5000", got.Status, got.AmountReceivedUTari, invoice.StatusConfirmed)
	}
	if got := spy.callCount(); got != 2 {
		t.Errorf("spy.callCount() = %d, want 2 (payment.underpaid, then payment.confirmed)", got)
	}
}

// TestRun_StaleStatusForConfirmedTxDoesNotRegressInvoice: once a transaction is
// confirmed in the ledger, a later non-confirmed status for that same transaction
// must not move an underpaid invoice backwards or reject it.
func TestRun_StaleStatusForConfirmedTxDoesNotRegressInvoice(t *testing.T) {
	invoiceStore, webhookStore := setupStores(t)
	ctx := context.Background()

	inv, err := invoiceStore.Create(ctx, "order-stale-status", 5000, time.Hour)
	if err != nil {
		t.Fatalf("create invoice: %v", err)
	}

	events := []*tari_generated.TransactionEventResponse{
		inboundEventWithAmount(inv.PaymentID, "Mined Confirmed", "7005", 2500),
		inboundEventWithAmount(inv.PaymentID, "Mined Unconfirmed", "7005", 2500),
		inboundEventWithAmount(inv.PaymentID, "Rejected", "7005", 2500),
	}
	spy := &spySender{}
	w := NewWatcher(invoiceStore, webhookStore, spy, "https://merchant.example/webhook", fakeEventSource(events))
	if err := w.Run(ctx); err != nil {
		t.Fatalf("Run() error = %v, want nil", err)
	}

	got, err := invoiceStore.GetByID(ctx, inv.ID)
	if err != nil {
		t.Fatalf("GetByID() error = %v", err)
	}
	if got.Status != invoice.StatusUnderpaid {
		t.Errorf("Status = %q, want %q", got.Status, invoice.StatusUnderpaid)
	}
	if got.AmountReceivedUTari != 2500 {
		t.Errorf("AmountReceivedUTari = %d, want 2500", got.AmountReceivedUTari)
	}
	if got := spy.callCount(); got != 1 {
		t.Errorf("spy.callCount() = %d, want 1", got)
	}
}

// TestRun_PaymentAfterSweepExpiryIsRecorded: an invoice already expired by the
// sweep stays expired when a payment later confirms; the funds are recorded against
// it and reported once as payment.late.
func TestRun_PaymentAfterSweepExpiryIsRecorded(t *testing.T) {
	invoiceStore, webhookStore := setupStores(t)
	ctx := context.Background()

	inv, err := invoiceStore.Create(ctx, "order-paid-after-expiry", 1000, time.Hour)
	if err != nil {
		t.Fatalf("create invoice: %v", err)
	}
	if err := invoiceStore.UpdateStatus(ctx, inv.ID, invoice.StatusExpired, nil); err != nil {
		t.Fatalf("expire invoice: %v", err)
	}

	events := []*tari_generated.TransactionEventResponse{
		inboundEventWithAmount(inv.PaymentID, "Mined Confirmed", "7006", 1000),
	}
	spy := &spySender{}
	w := NewWatcher(invoiceStore, webhookStore, spy, "https://merchant.example/webhook", fakeEventSource(events))
	if err := w.Run(ctx); err != nil {
		t.Fatalf("Run() error = %v, want nil", err)
	}

	got, err := invoiceStore.GetByID(ctx, inv.ID)
	if err != nil {
		t.Fatalf("GetByID() error = %v", err)
	}
	if got.Status != invoice.StatusExpired {
		t.Errorf("Status = %q, want %q", got.Status, invoice.StatusExpired)
	}
	if got.AmountReceivedUTari != 1000 {
		t.Errorf("AmountReceivedUTari = %d, want 1000 (payment to an expired invoice must be recorded)", got.AmountReceivedUTari)
	}
	if got := spy.callCount(); got != 1 {
		t.Errorf("spy.callCount() = %d, want 1", got)
	}
	wantEvents(t, webhookStore, EventPaymentLate)
}

// TestRun_StreamErrorIsReturned verifies a non-nil error from the error channel is
// logged and returned as-is (no retry logic inside Run itself).
func TestRun_StreamErrorIsReturned(t *testing.T) {
	invoiceStore, webhookStore := setupStores(t)

	wantErr := errors.New("stream: connection lost")
	events := func(ctx context.Context) (<-chan *tari_generated.TransactionEventResponse, <-chan error) {
		eventsCh := make(chan *tari_generated.TransactionEventResponse)
		errCh := make(chan error, 1)
		errCh <- wantErr
		close(errCh)
		close(eventsCh)
		return eventsCh, errCh
	}

	spy := &spySender{}
	w := NewWatcher(invoiceStore, webhookStore, spy, "https://merchant.example/webhook", events)

	err := w.Run(context.Background())
	if !errors.Is(err, wantErr) {
		t.Errorf("Run() error = %v, want %v", err, wantErr)
	}
}

// TestRun_ContextCancellationReturnsContextErr verifies Run returns promptly with
// ctx.Err() when ctx is cancelled and the stream never produces anything.
func TestRun_ContextCancellationReturnsContextErr(t *testing.T) {
	invoiceStore, webhookStore := setupStores(t)

	events := func(ctx context.Context) (<-chan *tari_generated.TransactionEventResponse, <-chan error) {
		// Channels that never yield anything and never close - only
		// ctx.Done() can end Run() in this scenario.
		return make(chan *tari_generated.TransactionEventResponse), make(chan error)
	}

	spy := &spySender{}
	w := NewWatcher(invoiceStore, webhookStore, spy, "https://merchant.example/webhook", events)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	err := w.Run(ctx)
	if !errors.Is(err, context.Canceled) {
		t.Errorf("Run() error = %v, want context.Canceled", err)
	}
}

// ---- Reconcile tests (task brief part 1, S2/I7 reconciliation-after-downtime fix)
// ----

// TestReconcile_NonTerminalInvoiceConfirmsAndFiresWebhook covers Reconcile's core
// scenario: a non-terminal invoice whose getCompletedByPaymentID mock returns a
// confirmed transaction transitions to confirmed and fires a webhook — the exact
// same outcome as if the equivalent event had arrived live.
func TestReconcile_NonTerminalInvoiceConfirmsAndFiresWebhook(t *testing.T) {
	invoiceStore, webhookStore := setupStores(t)
	ctx := context.Background()

	inv, err := invoiceStore.Create(ctx, "order-reconcile-confirm", 1000, time.Hour)
	if err != nil {
		t.Fatalf("create invoice: %v", err)
	}

	calls := map[string]int{}
	getCompleted := func(paymentID string) ([]*tari_generated.TransactionInfo, error) {
		calls[paymentID]++
		if paymentID != inv.PaymentID {
			return nil, nil
		}
		return []*tari_generated.TransactionInfo{
			inboundCompletedTxn(tari_generated.TransactionStatus_TRANSACTION_STATUS_MINED_CONFIRMED, 42, 1000),
		}, nil
	}

	spy := &spySender{}
	w := NewWatcher(invoiceStore, webhookStore, spy, "https://merchant.example/webhook", nil)

	n, err := w.Reconcile(ctx, getCompleted)
	if err != nil {
		t.Fatalf("Reconcile() error = %v", err)
	}
	if n != 1 {
		t.Errorf("Reconcile() examined = %d, want 1", n)
	}
	if calls[inv.PaymentID] != 1 {
		t.Errorf("getCompletedByPaymentID called %d times for %s, want 1", calls[inv.PaymentID], inv.PaymentID)
	}

	got, err := invoiceStore.GetByID(ctx, inv.ID)
	if err != nil {
		t.Fatalf("GetByID() error = %v", err)
	}
	if got.Status != invoice.StatusConfirmed {
		t.Errorf("Status = %q, want %q", got.Status, invoice.StatusConfirmed)
	}
	if got.ConfirmedAt == nil {
		t.Error("ConfirmedAt is nil, want it set")
	}

	if got := spy.callCount(); got != 1 {
		t.Errorf("spy.callCount() = %d, want 1", got)
	}

	deliveries, err := webhookStore.ListRecent(ctx, 10)
	if err != nil {
		t.Fatalf("ListRecent() error = %v", err)
	}
	if len(deliveries) != 1 {
		t.Fatalf("len(deliveries) = %d, want 1", len(deliveries))
	}
	var payload webhook.Payload
	if err := json.Unmarshal(deliveries[0].Payload, &payload); err != nil {
		t.Fatalf("unmarshal delivery payload: %v", err)
	}
	if payload.Event != "payment.confirmed" {
		t.Errorf("payload.Event = %q, want %q", payload.Event, "payment.confirmed")
	}
}

// TestReconcile_NoMatchingTransactionsLeavesInvoiceUntouched covers the "nothing to
// reconcile" case: a non-terminal invoice whose getCompletedByPaymentID mock returns
// no transactions at all must be left exactly as it was.
func TestReconcile_NoMatchingTransactionsLeavesInvoiceUntouched(t *testing.T) {
	invoiceStore, webhookStore := setupStores(t)
	ctx := context.Background()

	inv, err := invoiceStore.Create(ctx, "order-reconcile-untouched", 1000, time.Hour)
	if err != nil {
		t.Fatalf("create invoice: %v", err)
	}

	getCompleted := func(paymentID string) ([]*tari_generated.TransactionInfo, error) {
		return nil, nil
	}

	spy := &spySender{}
	w := NewWatcher(invoiceStore, webhookStore, spy, "https://merchant.example/webhook", nil)

	n, err := w.Reconcile(ctx, getCompleted)
	if err != nil {
		t.Fatalf("Reconcile() error = %v", err)
	}
	if n != 1 {
		t.Errorf("Reconcile() examined = %d, want 1", n)
	}

	got, err := invoiceStore.GetByID(ctx, inv.ID)
	if err != nil {
		t.Fatalf("GetByID() error = %v", err)
	}
	if got.Status != invoice.StatusPending {
		t.Errorf("Status = %q, want %q (untouched)", got.Status, invoice.StatusPending)
	}

	if got := spy.callCount(); got != 0 {
		t.Errorf("spy.callCount() = %d, want 0", got)
	}
}

// TestReconcile_AlreadyTerminalInvoiceIsNeverQueried proves ListNonTerminal's
// filtering is actually doing its job inside Reconcile — not just that the
// terminal-guard inside handleTransaction would have caught it anyway — by
// confirming getCompletedByPaymentID is never even CALLED for an already-terminal
// invoice.
func TestReconcile_AlreadyTerminalInvoiceIsNeverQueried(t *testing.T) {
	invoiceStore, webhookStore := setupStores(t)
	ctx := context.Background()

	terminal, err := invoiceStore.Create(ctx, "order-reconcile-terminal", 1000, time.Hour)
	if err != nil {
		t.Fatalf("create invoice: %v", err)
	}
	now := time.Now().UTC()
	if err := invoiceStore.UpdateStatus(ctx, terminal.ID, invoice.StatusConfirmed, &now); err != nil {
		t.Fatalf("UpdateStatus(terminal): %v", err)
	}

	nonTerminal, err := invoiceStore.Create(ctx, "order-reconcile-nonterminal", 1000, time.Hour)
	if err != nil {
		t.Fatalf("create invoice: %v", err)
	}

	var calledFor []string
	getCompleted := func(paymentID string) ([]*tari_generated.TransactionInfo, error) {
		calledFor = append(calledFor, paymentID)
		return nil, nil
	}

	spy := &spySender{}
	w := NewWatcher(invoiceStore, webhookStore, spy, "https://merchant.example/webhook", nil)

	n, err := w.Reconcile(ctx, getCompleted)
	if err != nil {
		t.Fatalf("Reconcile() error = %v", err)
	}
	if n != 1 {
		t.Errorf("Reconcile() examined = %d, want 1 (only the non-terminal invoice)", n)
	}

	for _, paymentID := range calledFor {
		if paymentID == terminal.PaymentID {
			t.Errorf("getCompletedByPaymentID was called for the already-terminal invoice's payment_id %q, want it never queried at all", terminal.PaymentID)
		}
	}
	if len(calledFor) != 1 || calledFor[0] != nonTerminal.PaymentID {
		t.Errorf("getCompletedByPaymentID calls = %v, want exactly [%q]", calledFor, nonTerminal.PaymentID)
	}

	// The terminal invoice must remain exactly as it was.
	gotTerminal, err := invoiceStore.GetByID(ctx, terminal.ID)
	if err != nil {
		t.Fatalf("GetByID(terminal) error = %v", err)
	}
	if gotTerminal.Status != invoice.StatusConfirmed {
		t.Errorf("terminal invoice Status = %q, want %q (untouched)", gotTerminal.Status, invoice.StatusConfirmed)
	}
}

// TestReconcile_OutboundTransactionsAreIgnored confirms Reconcile's direction filter
// (transactionInfoIsInbound) mirrors handleEvent's own: an outbound TransactionInfo
// for a non-terminal invoice must not affect it at all.
func TestReconcile_OutboundTransactionsAreIgnored(t *testing.T) {
	invoiceStore, webhookStore := setupStores(t)
	ctx := context.Background()

	inv, err := invoiceStore.Create(ctx, "order-reconcile-outbound", 1000, time.Hour)
	if err != nil {
		t.Fatalf("create invoice: %v", err)
	}

	getCompleted := func(paymentID string) ([]*tari_generated.TransactionInfo, error) {
		return []*tari_generated.TransactionInfo{
			outboundCompletedTxn(tari_generated.TransactionStatus_TRANSACTION_STATUS_MINED_CONFIRMED, 99, 1000),
		}, nil
	}

	spy := &spySender{}
	w := NewWatcher(invoiceStore, webhookStore, spy, "https://merchant.example/webhook", nil)

	if _, err := w.Reconcile(ctx, getCompleted); err != nil {
		t.Fatalf("Reconcile() error = %v", err)
	}

	got, err := invoiceStore.GetByID(ctx, inv.ID)
	if err != nil {
		t.Fatalf("GetByID() error = %v", err)
	}
	if got.Status != invoice.StatusPending {
		t.Errorf("Status = %q, want %q (outbound transaction must be ignored)", got.Status, invoice.StatusPending)
	}
	if got := spy.callCount(); got != 0 {
		t.Errorf("spy.callCount() = %d, want 0", got)
	}
}

// ---- lifecycle tests: expiry, late payments, status derivation ----

const testCallbackURL = "https://merchant.example/webhook"

// webhookEvents returns the "event" of every webhook delivery row, sorted (rows
// written in one database transaction share a created_at, so order is not
// meaningful).
func webhookEvents(t *testing.T, webhookStore *webhook.Store) []string {
	t.Helper()
	deliveries, err := webhookStore.ListRecent(context.Background(), 100)
	if err != nil {
		t.Fatalf("ListRecent() error = %v", err)
	}
	events := make([]string, 0, len(deliveries))
	for _, d := range deliveries {
		var p webhook.Payload
		if err := json.Unmarshal(d.Payload, &p); err != nil {
			t.Fatalf("unmarshal payload: %v", err)
		}
		events = append(events, p.Event)
	}
	sort.Strings(events)
	return events
}

func wantEvents(t *testing.T, webhookStore *webhook.Store, want ...string) {
	t.Helper()
	sort.Strings(want)
	got := webhookEvents(t, webhookStore)
	if strings.Join(got, ",") != strings.Join(want, ",") {
		t.Errorf("webhook events = %v, want %v", got, want)
	}
}

func mustInvoice(t *testing.T, invoiceStore *invoice.Store, id uuid.UUID) *invoice.Invoice {
	t.Helper()
	got, err := invoiceStore.GetByID(context.Background(), id)
	if err != nil {
		t.Fatalf("GetByID() error = %v", err)
	}
	return got
}

// makeOverdue moves inv's expires_at one minute into the past and backdates any
// ledger rows it already has to ten minutes ago, i.e. "everything recorded so far
// happened before the invoice expired".
func makeOverdue(t *testing.T, invoiceStore *invoice.Store, inv *invoice.Invoice) {
	t.Helper()
	ctx := context.Background()
	if _, err := invoiceStore.Pool().Exec(ctx, `UPDATE invoices SET expires_at = now() - interval '1 minute' WHERE id = $1`, inv.ID); err != nil {
		t.Fatalf("backdate expires_at: %v", err)
	}
	if _, err := invoiceStore.Pool().Exec(ctx, `UPDATE invoice_transactions SET first_seen_at = now() - interval '10 minutes' WHERE invoice_id = $1`, inv.ID); err != nil {
		t.Fatalf("backdate first_seen_at: %v", err)
	}
}

func TestMapStatus(t *testing.T) {
	for _, tc := range []struct {
		status string
		want   string
	}{
		{"Mined Confirmed", invoice.StatusConfirmed},
		{"One-Sided Confirmed", invoice.StatusConfirmed},
		{"one-sided confirmed", invoice.StatusConfirmed},
		{"Broadcast", invoice.StatusSeen},
		{"Pending", invoice.StatusSeen},
		{"Mined Unconfirmed", invoice.StatusSeen},
		{"One-Sided Unconfirmed", invoice.StatusSeen},
		// A normal interactive payment's first status; not a rejection.
		{"Completed", invoice.StatusSeen},
		{"Queued", invoice.StatusSeen},
		{"Imported", invoice.StatusSeen},
		{"Coinbase", invoice.StatusSeen},
		{"Rejected", invoice.StatusRejected},
		{"Coinbase Not In Block Chain", invoice.StatusRejected},
		// Unrecognised statuses are ignored, never treated as a rejection.
		{"Not Found", ""},
		{"Some Future Status", ""},
		{"", ""},
	} {
		if got := mapStatus(tc.status); got != tc.want {
			t.Errorf("mapStatus(%q) = %q, want %q", tc.status, got, tc.want)
		}
	}
}

// A payment first seen after the invoice's expires_at does not pay it: the invoice
// is closed, and the money is still recorded and reported.
func TestLifecycle_PaymentFirstSeenAfterExpiryIsLate(t *testing.T) {
	invoiceStore, webhookStore := setupStores(t)
	ctx := context.Background()
	inv, err := invoiceStore.Create(ctx, "order-late", 1000, -time.Minute)
	if err != nil {
		t.Fatalf("create invoice: %v", err)
	}
	w := NewWatcher(invoiceStore, webhookStore, &spySender{}, testCallbackURL, nil).WithSettleGrace(time.Hour)

	w.handleEvent(ctx, inboundEventWithAmount(inv.PaymentID, "Mined Confirmed", "tx-late", 1000))

	got := mustInvoice(t, invoiceStore, inv.ID)
	if got.Status != invoice.StatusExpired {
		t.Errorf("Status = %q, want %q", got.Status, invoice.StatusExpired)
	}
	if got.ConfirmedAt != nil {
		t.Errorf("ConfirmedAt = %v, want nil", got.ConfirmedAt)
	}
	if got.AmountReceivedUTari != 1000 {
		t.Errorf("AmountReceivedUTari = %d, want 1000 (late money is still recorded)", got.AmountReceivedUTari)
	}
	wantEvents(t, webhookStore, EventInvoiceExpired, EventPaymentLate)
}

// The bug this replaces: a customer who paid before expires_at was expired because
// the chain confirmed the payment after it.
func TestLifecycle_OnTimePaymentConfirmingAfterExpiryStillConfirms(t *testing.T) {
	invoiceStore, webhookStore := setupStores(t)
	ctx := context.Background()
	inv, err := invoiceStore.Create(ctx, "order-on-time", 1000, time.Hour)
	if err != nil {
		t.Fatalf("create invoice: %v", err)
	}
	w := NewWatcher(invoiceStore, webhookStore, &spySender{}, testCallbackURL, nil).WithSettleGrace(time.Hour)

	w.handleEvent(ctx, inboundEventWithAmount(inv.PaymentID, "One-Sided Unconfirmed", "tx-1", 1000))
	makeOverdue(t, invoiceStore, inv)

	expired, err := w.ExpireDue(ctx)
	if err != nil {
		t.Fatalf("ExpireDue() error = %v", err)
	}
	if expired != 0 {
		t.Errorf("ExpireDue() = %d, want 0 (an on-time payment is in flight, within the grace period)", expired)
	}
	if got := mustInvoice(t, invoiceStore, inv.ID); got.Status != invoice.StatusSeen {
		t.Fatalf("Status after sweep = %q, want %q", got.Status, invoice.StatusSeen)
	}

	w.handleEvent(ctx, inboundEventWithAmount(inv.PaymentID, "One-Sided Confirmed", "tx-1", 1000))

	got := mustInvoice(t, invoiceStore, inv.ID)
	if got.Status != invoice.StatusConfirmed {
		t.Errorf("Status = %q, want %q", got.Status, invoice.StatusConfirmed)
	}
	if got.ConfirmedAt == nil {
		t.Error("ConfirmedAt = nil, want set")
	}
	wantEvents(t, webhookStore, EventPaymentSeen, EventPaymentConfirmed)
}

// Once the grace period has run out the invoice is closed, and a confirmation
// arriving after that is a late payment.
func TestLifecycle_OnTimePaymentStillUnconfirmedAfterGraceExpires(t *testing.T) {
	invoiceStore, webhookStore := setupStores(t)
	ctx := context.Background()
	inv, err := invoiceStore.Create(ctx, "order-grace-over", 1000, time.Hour)
	if err != nil {
		t.Fatalf("create invoice: %v", err)
	}
	// Zero grace: expires_at alone decides.
	w := NewWatcher(invoiceStore, webhookStore, &spySender{}, testCallbackURL, nil)

	w.handleEvent(ctx, inboundEventWithAmount(inv.PaymentID, "Broadcast", "tx-1", 1000))
	makeOverdue(t, invoiceStore, inv)

	expired, err := w.ExpireDue(ctx)
	if err != nil {
		t.Fatalf("ExpireDue() error = %v", err)
	}
	if expired != 1 {
		t.Errorf("ExpireDue() = %d, want 1", expired)
	}

	w.handleEvent(ctx, inboundEventWithAmount(inv.PaymentID, "Mined Confirmed", "tx-1", 1000))

	got := mustInvoice(t, invoiceStore, inv.ID)
	if got.Status != invoice.StatusExpired {
		t.Errorf("Status = %q, want %q", got.Status, invoice.StatusExpired)
	}
	if got.AmountReceivedUTari != 1000 {
		t.Errorf("AmountReceivedUTari = %d, want 1000", got.AmountReceivedUTari)
	}
	wantEvents(t, webhookStore, EventPaymentSeen, EventInvoiceExpired, EventPaymentLate)
}

func TestExpireDue(t *testing.T) {
	invoiceStore, webhookStore := setupStores(t)
	ctx := context.Background()
	w := NewWatcher(invoiceStore, webhookStore, &spySender{}, testCallbackURL, nil).WithSettleGrace(time.Hour)

	create := func(orderRef string) *invoice.Invoice {
		inv, err := invoiceStore.Create(ctx, orderRef, 1000, time.Hour)
		if err != nil {
			t.Fatalf("create %s: %v", orderRef, err)
		}
		return inv
	}

	unpaid := create("order-unpaid-overdue")
	makeOverdue(t, invoiceStore, unpaid)

	// Part-paid with confirmed funds and nothing in flight: no grace applies.
	partPaid := create("order-part-paid-overdue")
	w.handleEvent(ctx, inboundEventWithAmount(partPaid.PaymentID, "Mined Confirmed", "tx-part", 400))
	makeOverdue(t, invoiceStore, partPaid)

	inFlight := create("order-in-flight-overdue")
	w.handleEvent(ctx, inboundEventWithAmount(inFlight.PaymentID, "Broadcast", "tx-flight", 1000))
	makeOverdue(t, invoiceStore, inFlight)

	fresh := create("order-fresh")

	paid := create("order-paid-overdue")
	w.handleEvent(ctx, inboundEventWithAmount(paid.PaymentID, "Mined Confirmed", "tx-paid", 1000))
	makeOverdue(t, invoiceStore, paid)

	expired, err := w.ExpireDue(ctx)
	if err != nil {
		t.Fatalf("ExpireDue() error = %v", err)
	}
	if expired != 2 {
		t.Errorf("ExpireDue() = %d, want 2", expired)
	}

	for _, tc := range []struct {
		inv  *invoice.Invoice
		want string
	}{
		{unpaid, invoice.StatusExpired},
		{partPaid, invoice.StatusExpired},
		{inFlight, invoice.StatusSeen},
		{fresh, invoice.StatusPending},
		{paid, invoice.StatusConfirmed},
	} {
		if got := mustInvoice(t, invoiceStore, tc.inv.ID); got.Status != tc.want {
			t.Errorf("%s: Status = %q, want %q", tc.inv.OrderRef, got.Status, tc.want)
		}
	}

	// The part-paid invoice's expiry webhook must carry what was received.
	deliveries, err := webhookStore.ListRecent(ctx, 100)
	if err != nil {
		t.Fatalf("ListRecent() error = %v", err)
	}
	expiredPayloads := map[string]uint64{}
	for _, d := range deliveries {
		var p webhook.Payload
		if err := json.Unmarshal(d.Payload, &p); err != nil {
			t.Fatalf("unmarshal payload: %v", err)
		}
		if p.Event == EventInvoiceExpired {
			if p.Status != invoice.StatusExpired {
				t.Errorf("invoice.expired payload status = %q, want %q", p.Status, invoice.StatusExpired)
			}
			expiredPayloads[p.OrderRef] = p.AmountReceivedUTari
		}
	}
	if len(expiredPayloads) != 2 {
		t.Fatalf("invoice.expired webhooks = %v, want exactly the two expired invoices", expiredPayloads)
	}
	if got := expiredPayloads[partPaid.OrderRef]; got != 400 {
		t.Errorf("part-paid invoice.expired amount_received_utari = %d, want 400", got)
	}

	// A second sweep finds nothing left to do.
	again, err := w.ExpireDue(ctx)
	if err != nil {
		t.Fatalf("second ExpireDue() error = %v", err)
	}
	if again != 0 {
		t.Errorf("second ExpireDue() = %d, want 0", again)
	}
}

// Observed on Esmeralda (2026-12-10): a top-up payment being merely seen moved an
// underpaid invoice back to "seen" and re-fired payment.seen.
func TestLifecycle_TopUpDoesNotMoveUnderpaidBackwards(t *testing.T) {
	invoiceStore, webhookStore := setupStores(t)
	ctx := context.Background()
	inv, err := invoiceStore.Create(ctx, "order-top-up", 1000, time.Hour)
	if err != nil {
		t.Fatalf("create invoice: %v", err)
	}
	w := NewWatcher(invoiceStore, webhookStore, &spySender{}, testCallbackURL, nil)

	w.handleEvent(ctx, inboundEventWithAmount(inv.PaymentID, "One-Sided Confirmed", "tx-1", 400))
	wantEvents(t, webhookStore, EventPaymentUnderpaid)

	w.handleEvent(ctx, inboundEventWithAmount(inv.PaymentID, "One-Sided Unconfirmed", "tx-2", 100))
	if got := mustInvoice(t, invoiceStore, inv.ID); got.Status != invoice.StatusUnderpaid {
		t.Errorf("Status after top-up seen = %q, want %q", got.Status, invoice.StatusUnderpaid)
	}
	wantEvents(t, webhookStore, EventPaymentUnderpaid)

	// A further partial payment: status unchanged, but the merchant is told the
	// new amount.
	w.handleEvent(ctx, inboundEventWithAmount(inv.PaymentID, "One-Sided Confirmed", "tx-2", 100))
	if got := mustInvoice(t, invoiceStore, inv.ID); got.Status != invoice.StatusUnderpaid || got.AmountReceivedUTari != 500 {
		t.Errorf("after second partial: Status = %q, received = %d; want %q, 500", got.Status, got.AmountReceivedUTari, invoice.StatusUnderpaid)
	}
	wantEvents(t, webhookStore, EventPaymentUnderpaid, EventPaymentUnderpaid)

	w.handleEvent(ctx, inboundEventWithAmount(inv.PaymentID, "One-Sided Confirmed", "tx-3", 500))
	if got := mustInvoice(t, invoiceStore, inv.ID); got.Status != invoice.StatusConfirmed || got.AmountReceivedUTari != 1000 {
		t.Errorf("after final payment: Status = %q, received = %d; want %q, 1000", got.Status, got.AmountReceivedUTari, invoice.StatusConfirmed)
	}
	wantEvents(t, webhookStore, EventPaymentUnderpaid, EventPaymentUnderpaid, EventPaymentConfirmed)
}

// A rejected transaction does not close the invoice: the customer can pay again.
func TestLifecycle_RejectedPaymentReturnsInvoiceToPending(t *testing.T) {
	invoiceStore, webhookStore := setupStores(t)
	ctx := context.Background()
	inv, err := invoiceStore.Create(ctx, "order-rejected", 1000, time.Hour)
	if err != nil {
		t.Fatalf("create invoice: %v", err)
	}
	w := NewWatcher(invoiceStore, webhookStore, &spySender{}, testCallbackURL, nil)

	w.handleEvent(ctx, inboundEventWithAmount(inv.PaymentID, "Broadcast", "tx-1", 1000))
	w.handleEvent(ctx, inboundEventWithAmount(inv.PaymentID, "Rejected", "tx-1", 1000))

	if got := mustInvoice(t, invoiceStore, inv.ID); got.Status != invoice.StatusPending {
		t.Errorf("Status after rejection = %q, want %q", got.Status, invoice.StatusPending)
	}
	wantEvents(t, webhookStore, EventPaymentSeen, EventPaymentRejected)

	w.handleEvent(ctx, inboundEventWithAmount(inv.PaymentID, "Mined Confirmed", "tx-2", 1000))
	if got := mustInvoice(t, invoiceStore, inv.ID); got.Status != invoice.StatusConfirmed || got.AmountReceivedUTari != 1000 {
		t.Errorf("after retry: Status = %q, received = %d; want %q, 1000", got.Status, got.AmountReceivedUTari, invoice.StatusConfirmed)
	}
	wantEvents(t, webhookStore, EventPaymentSeen, EventPaymentRejected, EventPaymentConfirmed)
}

// A rejection of one payment while another is still in flight changes nothing.
func TestLifecycle_RejectedPaymentWithAnotherInFlightKeepsSeen(t *testing.T) {
	invoiceStore, webhookStore := setupStores(t)
	ctx := context.Background()
	inv, err := invoiceStore.Create(ctx, "order-rejected-one-of-two", 1000, time.Hour)
	if err != nil {
		t.Fatalf("create invoice: %v", err)
	}
	w := NewWatcher(invoiceStore, webhookStore, &spySender{}, testCallbackURL, nil)

	w.handleEvent(ctx, inboundEventWithAmount(inv.PaymentID, "Broadcast", "tx-1", 1000))
	w.handleEvent(ctx, inboundEventWithAmount(inv.PaymentID, "Broadcast", "tx-2", 1000))
	w.handleEvent(ctx, inboundEventWithAmount(inv.PaymentID, "Rejected", "tx-1", 1000))

	if got := mustInvoice(t, invoiceStore, inv.ID); got.Status != invoice.StatusSeen {
		t.Errorf("Status = %q, want %q", got.Status, invoice.StatusSeen)
	}
	wantEvents(t, webhookStore, EventPaymentSeen)
}

func TestLifecycle_UnrecognisedWalletStatusIsIgnored(t *testing.T) {
	invoiceStore, webhookStore := setupStores(t)
	ctx := context.Background()
	inv, err := invoiceStore.Create(ctx, "order-unknown-status", 1000, time.Hour)
	if err != nil {
		t.Fatalf("create invoice: %v", err)
	}
	w := NewWatcher(invoiceStore, webhookStore, &spySender{}, testCallbackURL, nil)

	w.handleEvent(ctx, inboundEventWithAmount(inv.PaymentID, "Some Future Status", "tx-1", 1000))

	if got := mustInvoice(t, invoiceStore, inv.ID); got.Status != invoice.StatusPending {
		t.Errorf("Status = %q, want %q", got.Status, invoice.StatusPending)
	}
	if n := ledgerRowCount(t, invoiceStore, inv); n != 0 {
		t.Errorf("ledger rows = %d, want 0", n)
	}
	wantEvents(t, webhookStore)
}

func TestLifecycle_ExtraPaymentOnConfirmedInvoiceFiresOverpaid(t *testing.T) {
	invoiceStore, webhookStore := setupStores(t)
	ctx := context.Background()
	inv, err := invoiceStore.Create(ctx, "order-paid-twice", 1000, time.Hour)
	if err != nil {
		t.Fatalf("create invoice: %v", err)
	}
	w := NewWatcher(invoiceStore, webhookStore, &spySender{}, testCallbackURL, nil)

	w.handleEvent(ctx, inboundEventWithAmount(inv.PaymentID, "Mined Confirmed", "tx-1", 1000))
	first := mustInvoice(t, invoiceStore, inv.ID)
	w.handleEvent(ctx, inboundEventWithAmount(inv.PaymentID, "Mined Confirmed", "tx-2", 1000))
	// The same extra payment reported again must not fire a second time.
	w.handleEvent(ctx, inboundEventWithAmount(inv.PaymentID, "Mined Confirmed", "tx-2", 1000))

	got := mustInvoice(t, invoiceStore, inv.ID)
	if got.Status != invoice.StatusConfirmed || got.AmountReceivedUTari != 2000 {
		t.Errorf("Status = %q, received = %d; want %q, 2000", got.Status, got.AmountReceivedUTari, invoice.StatusConfirmed)
	}
	if got.ConfirmedAt == nil || first.ConfirmedAt == nil || !got.ConfirmedAt.Equal(*first.ConfirmedAt) {
		t.Errorf("ConfirmedAt changed from %v to %v, want unchanged", first.ConfirmedAt, got.ConfirmedAt)
	}
	wantEvents(t, webhookStore, EventPaymentConfirmed, EventPaymentOverpaid)
}

// A payment that arrived on time while the gateway was down is found by Reconcile
// after expires_at has passed. The wallet's timestamp for it, not the time the
// gateway came back, decides whether it was on time.
func TestReconcile_PaymentThatArrivedOnTimeDuringDowntimeConfirms(t *testing.T) {
	invoiceStore, webhookStore := setupStores(t)
	ctx := context.Background()
	w := NewWatcher(invoiceStore, webhookStore, &spySender{}, testCallbackURL, nil)

	onTime, err := invoiceStore.Create(ctx, "order-downtime-on-time", 1000, time.Hour)
	if err != nil {
		t.Fatalf("create invoice: %v", err)
	}
	late, err := invoiceStore.Create(ctx, "order-downtime-late", 1000, time.Hour)
	if err != nil {
		t.Fatalf("create invoice: %v", err)
	}
	makeOverdue(t, invoiceStore, onTime)
	makeOverdue(t, invoiceStore, late)

	txns := map[string]*tari_generated.TransactionInfo{
		onTime.PaymentID: inboundCompletedTxn(tari_generated.TransactionStatus_TRANSACTION_STATUS_ONE_SIDED_CONFIRMED, 9001, 1000),
		late.PaymentID:   inboundCompletedTxn(tari_generated.TransactionStatus_TRANSACTION_STATUS_ONE_SIDED_CONFIRMED, 9002, 1000),
	}
	txns[onTime.PaymentID].Timestamp = uint64(time.Now().Add(-10 * time.Minute).Unix())
	txns[late.PaymentID].Timestamp = uint64(time.Now().Add(-10 * time.Second).Unix())

	if _, err := w.Reconcile(ctx, func(paymentID string) ([]*tari_generated.TransactionInfo, error) {
		return []*tari_generated.TransactionInfo{txns[paymentID]}, nil
	}); err != nil {
		t.Fatalf("Reconcile() error = %v", err)
	}

	if got := mustInvoice(t, invoiceStore, onTime.ID); got.Status != invoice.StatusConfirmed {
		t.Errorf("on-time invoice Status = %q, want %q", got.Status, invoice.StatusConfirmed)
	}
	if got := mustInvoice(t, invoiceStore, late.ID); got.Status != invoice.StatusExpired || got.AmountReceivedUTari != 1000 {
		t.Errorf("late invoice Status = %q, received = %d; want %q, 1000", got.Status, got.AmountReceivedUTari, invoice.StatusExpired)
	}
	wantEvents(t, webhookStore, EventPaymentConfirmed, EventInvoiceExpired, EventPaymentLate)
}

func TestTransactionInfoObservedAt(t *testing.T) {
	now := time.Unix(1_800_000_000, 0)
	for _, tc := range []struct {
		name      string
		timestamp uint64
		want      time.Time
	}{
		{"missing timestamp falls back to now", 0, now},
		{"future timestamp falls back to now", uint64(now.Unix()) + 60, now},
		{"past timestamp is used", uint64(now.Unix()) - 600, time.Unix(now.Unix()-600, 0)},
	} {
		got := transactionInfoObservedAt(&tari_generated.TransactionInfo{Timestamp: tc.timestamp}, now)
		if !got.Equal(tc.want) {
			t.Errorf("%s: got %v, want %v", tc.name, got, tc.want)
		}
	}
}

// In async mode (how the gateway runs) the watcher never sends a webhook itself: it
// queues the delivery and nudges the worker, so a slow store endpoint cannot hold up
// wallet events.
func TestWatcher_AsyncDeliveryQueuesAndLeavesSendingToTheWorker(t *testing.T) {
	invoiceStore, webhookStore := setupStores(t)
	ctx := context.Background()
	inv, err := invoiceStore.Create(ctx, "order-async", 1000, time.Hour)
	if err != nil {
		t.Fatalf("create invoice: %v", err)
	}

	spy := &spySender{}
	worker := webhook.NewWorker(webhookStore, spy)
	w := NewWatcher(invoiceStore, webhookStore, spy, testCallbackURL, nil).WithAsyncDelivery(worker)

	w.handleEvent(ctx, inboundEventWithAmount(inv.PaymentID, "Mined Confirmed", "tx-1", 1000))

	if got := mustInvoice(t, invoiceStore, inv.ID); got.Status != invoice.StatusConfirmed {
		t.Errorf("Status = %q, want %q", got.Status, invoice.StatusConfirmed)
	}
	if got := spy.callCount(); got != 0 {
		t.Errorf("spy.callCount() = %d, want 0 (the watcher must not send inline)", got)
	}
	deliveries, err := webhookStore.ListRecent(ctx, 10)
	if err != nil {
		t.Fatalf("ListRecent() error = %v", err)
	}
	if len(deliveries) != 1 || deliveries[0].Status != webhook.StatusPending {
		t.Fatalf("deliveries = %d (first status %v), want 1 pending", len(deliveries), deliveries)
	}

	// The queued webhook carries its own delivery ID in the signed body.
	var p webhook.Payload
	if err := json.Unmarshal(deliveries[0].Payload, &p); err != nil {
		t.Fatalf("unmarshal payload: %v", err)
	}
	if p.DeliveryID != deliveries[0].ID.String() || p.CreatedAt == "" {
		t.Errorf("payload delivery_id = %q, created_at = %q; want the delivery ID %s and a timestamp", p.DeliveryID, p.CreatedAt, deliveries[0].ID)
	}

	// The worker, once it runs, sends it.
	if n, err := worker.DeliverDue(ctx); err != nil || n != 1 {
		t.Fatalf("DeliverDue() = %d, %v; want 1, nil", n, err)
	}
	if got := spy.callCount(); got != 1 {
		t.Errorf("spy.callCount() after the worker ran = %d, want 1", got)
	}
}

// ---- Cancel ----

func TestCancel_PendingInvoiceIsCancelledAndReported(t *testing.T) {
	invoiceStore, webhookStore := setupStores(t)
	ctx := context.Background()
	inv, err := invoiceStore.Create(ctx, "order-cancel", 1000, time.Hour)
	if err != nil {
		t.Fatalf("create invoice: %v", err)
	}
	w := NewWatcher(invoiceStore, webhookStore, &spySender{}, testCallbackURL, nil)

	got, err := w.Cancel(ctx, inv.ID)
	if err != nil {
		t.Fatalf("Cancel() error = %v", err)
	}
	if got.Status != invoice.StatusCancelled {
		t.Errorf("returned Status = %q, want %q", got.Status, invoice.StatusCancelled)
	}
	if stored := mustInvoice(t, invoiceStore, inv.ID); stored.Status != invoice.StatusCancelled {
		t.Errorf("stored Status = %q, want %q", stored.Status, invoice.StatusCancelled)
	}
	wantEvents(t, webhookStore, EventInvoiceCancelled)

	// Cancelling again succeeds and does not fire a second webhook.
	if _, err := w.Cancel(ctx, inv.ID); err != nil {
		t.Errorf("repeat Cancel() error = %v, want nil", err)
	}
	wantEvents(t, webhookStore, EventInvoiceCancelled)

	// Money that still arrives is recorded and reported; the invoice stays cancelled.
	w.handleEvent(ctx, inboundEventWithAmount(inv.PaymentID, "Mined Confirmed", "tx-after-cancel", 1000))
	stored := mustInvoice(t, invoiceStore, inv.ID)
	if stored.Status != invoice.StatusCancelled || stored.AmountReceivedUTari != 1000 {
		t.Errorf("after a payment: Status = %q, received = %d; want %q, 1000", stored.Status, stored.AmountReceivedUTari, invoice.StatusCancelled)
	}
	wantEvents(t, webhookStore, EventInvoiceCancelled, EventPaymentLate)
}

func TestCancel_InvoiceWithAPaymentCannotBeCancelled(t *testing.T) {
	invoiceStore, webhookStore := setupStores(t)
	ctx := context.Background()
	w := NewWatcher(invoiceStore, webhookStore, &spySender{}, testCallbackURL, nil)

	for _, tc := range []struct {
		orderRef     string
		walletStatus string
		amount       uint64
		wantStatus   string
	}{
		{"order-cancel-seen", "Broadcast", 1000, invoice.StatusSeen},
		{"order-cancel-underpaid", "Mined Confirmed", 400, invoice.StatusUnderpaid},
		{"order-cancel-confirmed", "Mined Confirmed", 1000, invoice.StatusConfirmed},
	} {
		inv, err := invoiceStore.Create(ctx, tc.orderRef, 1000, time.Hour)
		if err != nil {
			t.Fatalf("create %s: %v", tc.orderRef, err)
		}
		w.handleEvent(ctx, inboundEventWithAmount(inv.PaymentID, tc.walletStatus, "tx-"+tc.orderRef, tc.amount))

		got, err := w.Cancel(ctx, inv.ID)
		if !errors.Is(err, ErrNotCancellable) {
			t.Errorf("%s: Cancel() error = %v, want ErrNotCancellable", tc.orderRef, err)
		}
		if got == nil || got.Status != tc.wantStatus {
			t.Errorf("%s: Cancel() returned invoice %v, want one with status %q", tc.orderRef, got, tc.wantStatus)
		}
		if stored := mustInvoice(t, invoiceStore, inv.ID); stored.Status != tc.wantStatus {
			t.Errorf("%s: stored Status = %q, want %q (unchanged)", tc.orderRef, stored.Status, tc.wantStatus)
		}
	}

	if _, err := w.Cancel(ctx, uuid.New()); !errors.Is(err, invoice.ErrNotFound) {
		t.Errorf("Cancel() of an unknown invoice: error = %v, want invoice.ErrNotFound", err)
	}
}

// ---- PollOotleInvoices tests (task brief "Ootle L2 stablecoin/native-resource
// payment support in taripay-gateway", section 4/6) ----

func createOotleInvoice(t *testing.T, invoiceStore *invoice.Store, orderRef, componentAddress string, amount uint64) *invoice.Invoice {
	t.Helper()
	instantiate := func(ctx context.Context, paymentID string, resourceAddress string, expectedAmount uint64) (string, error) {
		return componentAddress, nil
	}
	inv, err := invoiceStore.CreateOotle(context.Background(), orderRef, "resource_00", amount, time.Hour, instantiate)
	if err != nil {
		t.Fatalf("CreateOotle(%s) error = %v", orderRef, err)
	}
	return inv
}

// TestPollOotleInvoices_ConfirmedFiresWebhookAndUpdatesStatus covers the "confirmed"
// case (task brief section 6): a fake pollInvoice reporting paid=true must transition
// the invoice to StatusConfirmed and fire a payment.confirmed webhook, via the SAME
// fireWebhook path handleTransaction/Reconcile use.
func TestPollOotleInvoices_ConfirmedFiresWebhookAndUpdatesStatus(t *testing.T) {
	invoiceStore, webhookStore := setupStores(t)
	ctx := context.Background()

	inv := createOotleInvoice(t, invoiceStore, "order-ootle-confirmed", "component_confirmed", 1000)

	pollInvoice := func(ctx context.Context, componentAddress string) (bool, []string, error) {
		if componentAddress != *inv.OotleComponentAddress {
			t.Errorf("pollInvoice called with componentAddress = %q, want %q", componentAddress, *inv.OotleComponentAddress)
		}
		return true, nil, nil
	}

	spy := &spySender{}
	w := NewWatcher(invoiceStore, webhookStore, spy, "https://merchant.example/webhook", nil)

	n, err := w.PollOotleInvoices(ctx, pollInvoice)
	if err != nil {
		t.Fatalf("PollOotleInvoices() error = %v", err)
	}
	if n != 1 {
		t.Errorf("PollOotleInvoices() examined = %d, want 1", n)
	}

	got, err := invoiceStore.GetByID(ctx, inv.ID)
	if err != nil {
		t.Fatalf("GetByID() error = %v", err)
	}
	if got.Status != invoice.StatusConfirmed {
		t.Errorf("Status = %q, want %q", got.Status, invoice.StatusConfirmed)
	}
	if got.ConfirmedAt == nil {
		t.Error("ConfirmedAt is nil, want it set")
	}
	if got.OotleTrapdoorFlagged {
		t.Error("OotleTrapdoorFlagged = true, want false (a confirmed payment is not a trapdoor)")
	}

	if got := spy.callCount(); got != 1 {
		t.Errorf("spy.callCount() = %d, want 1", got)
	}
	deliveries, err := webhookStore.ListRecent(ctx, 10)
	if err != nil {
		t.Fatalf("ListRecent() error = %v", err)
	}
	if len(deliveries) != 1 {
		t.Fatalf("len(deliveries) = %d, want 1", len(deliveries))
	}
	var payload webhook.Payload
	if err := json.Unmarshal(deliveries[0].Payload, &payload); err != nil {
		t.Fatalf("unmarshal delivery payload: %v", err)
	}
	if payload.Event != "payment.confirmed" {
		t.Errorf("payload.Event = %q, want %q", payload.Event, "payment.confirmed")
	}
	if payload.AmountUTari != 1000 {
		t.Errorf("payload.AmountUTari = %d, want 1000 (exact-match, no underpaid/overpaid concept for Ootle)", payload.AmountUTari)
	}
}

// TestPollOotleInvoices_TrapdoorFlagsWithoutStatusChangeOrWebhook covers the
// "trapdoor-flag" case (task brief section 6): paid=false with non-empty
// heldResources must flag the trapdoor, WITHOUT changing status and WITHOUT firing a
// webhook (per this dispatch's explicit "What NOT to do" section: no
// payment.trapdoor webhook event).
func TestPollOotleInvoices_TrapdoorFlagsWithoutStatusChangeOrWebhook(t *testing.T) {
	invoiceStore, webhookStore := setupStores(t)
	ctx := context.Background()

	inv := createOotleInvoice(t, invoiceStore, "order-ootle-trapdoor", "component_trapdoor", 1000)

	pollInvoice := func(ctx context.Context, componentAddress string) (bool, []string, error) {
		return false, []string{"resource_wrong"}, nil
	}

	spy := &spySender{}
	w := NewWatcher(invoiceStore, webhookStore, spy, "https://merchant.example/webhook", nil)

	n, err := w.PollOotleInvoices(ctx, pollInvoice)
	if err != nil {
		t.Fatalf("PollOotleInvoices() error = %v", err)
	}
	if n != 1 {
		t.Errorf("PollOotleInvoices() examined = %d, want 1", n)
	}

	got, err := invoiceStore.GetByID(ctx, inv.ID)
	if err != nil {
		t.Fatalf("GetByID() error = %v", err)
	}
	if got.Status != invoice.StatusPending {
		t.Errorf("Status = %q, want unchanged %q (trapdoor is not a status transition)", got.Status, invoice.StatusPending)
	}
	if !got.OotleTrapdoorFlagged {
		t.Error("OotleTrapdoorFlagged = false, want true")
	}
	if got.ConfirmedAt != nil {
		t.Errorf("ConfirmedAt = %v, want nil", got.ConfirmedAt)
	}

	if got := spy.callCount(); got != 0 {
		t.Errorf("spy.callCount() = %d, want 0 (no payment.trapdoor webhook per this dispatch's explicit scope)", got)
	}
}

// TestPollOotleInvoices_NoChangeLeavesInvoiceUntouched covers the "no-change" case
// (task brief section 6): paid=false with no held resources must leave the invoice
// exactly as it was.
func TestPollOotleInvoices_NoChangeLeavesInvoiceUntouched(t *testing.T) {
	invoiceStore, webhookStore := setupStores(t)
	ctx := context.Background()

	inv := createOotleInvoice(t, invoiceStore, "order-ootle-nochange", "component_nochange", 1000)

	pollInvoice := func(ctx context.Context, componentAddress string) (bool, []string, error) {
		return false, nil, nil
	}

	spy := &spySender{}
	w := NewWatcher(invoiceStore, webhookStore, spy, "https://merchant.example/webhook", nil)

	n, err := w.PollOotleInvoices(ctx, pollInvoice)
	if err != nil {
		t.Fatalf("PollOotleInvoices() error = %v", err)
	}
	if n != 1 {
		t.Errorf("PollOotleInvoices() examined = %d, want 1", n)
	}

	got, err := invoiceStore.GetByID(ctx, inv.ID)
	if err != nil {
		t.Fatalf("GetByID() error = %v", err)
	}
	if got.Status != invoice.StatusPending {
		t.Errorf("Status = %q, want unchanged %q", got.Status, invoice.StatusPending)
	}
	if got.OotleTrapdoorFlagged {
		t.Error("OotleTrapdoorFlagged = true, want false")
	}
	if got := spy.callCount(); got != 0 {
		t.Errorf("spy.callCount() = %d, want 0", got)
	}
}

// TestPollOotleInvoices_IgnoresL1Invoices confirms L1 (chain='l1') invoices are never
// examined by PollOotleInvoices, even when non-terminal.
func TestPollOotleInvoices_IgnoresL1Invoices(t *testing.T) {
	invoiceStore, webhookStore := setupStores(t)
	ctx := context.Background()

	if _, err := invoiceStore.Create(ctx, "order-l1-ignored", 1000, time.Hour); err != nil {
		t.Fatalf("Create() error = %v", err)
	}

	pollCalls := 0
	pollInvoice := func(ctx context.Context, componentAddress string) (bool, []string, error) {
		pollCalls++
		return false, nil, nil
	}

	spy := &spySender{}
	w := NewWatcher(invoiceStore, webhookStore, spy, "https://merchant.example/webhook", nil)

	n, err := w.PollOotleInvoices(ctx, pollInvoice)
	if err != nil {
		t.Fatalf("PollOotleInvoices() error = %v", err)
	}
	if n != 0 {
		t.Errorf("PollOotleInvoices() examined = %d, want 0 (L1 invoices must be ignored)", n)
	}
	if pollCalls != 0 {
		t.Errorf("pollInvoice called %d times, want 0", pollCalls)
	}
}

// TestPollOotleInvoices_PollErrorSkipsInvoiceWithoutFailingPass confirms a
// per-invoice pollInvoice failure is logged and skipped, not fatal to the rest of the
// pass — same "log and keep going" precedent handleTransaction/Reconcile use for a
// single bad read.
func TestPollOotleInvoices_PollErrorSkipsInvoiceWithoutFailingPass(t *testing.T) {
	invoiceStore, webhookStore := setupStores(t)
	ctx := context.Background()

	inv := createOotleInvoice(t, invoiceStore, "order-ootle-poll-error", "component_poll_error", 1000)

	pollInvoice := func(ctx context.Context, componentAddress string) (bool, []string, error) {
		return false, nil, errors.New("ootlepay: indexer unreachable")
	}

	spy := &spySender{}
	w := NewWatcher(invoiceStore, webhookStore, spy, "https://merchant.example/webhook", nil)

	n, err := w.PollOotleInvoices(ctx, pollInvoice)
	if err != nil {
		t.Fatalf("PollOotleInvoices() error = %v, want nil (a per-invoice poll error must not fail the whole pass)", err)
	}
	if n != 1 {
		t.Errorf("PollOotleInvoices() examined = %d, want 1", n)
	}

	got, err := invoiceStore.GetByID(ctx, inv.ID)
	if err != nil {
		t.Fatalf("GetByID() error = %v", err)
	}
	if got.Status != invoice.StatusPending {
		t.Errorf("Status = %q, want unchanged %q", got.Status, invoice.StatusPending)
	}
}
