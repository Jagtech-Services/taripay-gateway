package eventwatcher

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/Jagtech-Services/go-tari-grpc-lib/v3/tari_generated"

	"github.com/Jagtech-Services/taripay-gateway/internal/invoice"
	"github.com/Jagtech-Services/taripay-gateway/internal/ootle"
)

// fakeWallet is the layer-1 wallet as the expiry gate sees it: its sync state, and
// the transactions it holds per payment ID.
type fakeWallet struct {
	fakeChain
	online    bool
	statusErr error
	lookupErr error
}

func newFakeWallet(tip uint64) *fakeWallet {
	return &fakeWallet{fakeChain: fakeChain{tip: tip, txns: map[string][]*tari_generated.TransactionInfo{}}, online: true}
}

func (f *fakeWallet) status(context.Context) (WalletStatus, error) {
	if f.statusErr != nil {
		return WalletStatus{}, f.statusErr
	}
	return WalletStatus{ScannedHeight: f.tip, Online: f.online}, nil
}

func (f *fakeWallet) lookup(paymentID string) ([]*tari_generated.TransactionInfo, error) {
	if f.lookupErr != nil {
		return nil, f.lookupErr
	}
	return f.fakeChain.lookup(paymentID)
}

// gatedWatcher is a production-shaped watcher: depth 10, settle grace one hour, and
// expiry waiting for the wallet, with no margin and no recovery delay unless the
// test asks for them.
func gatedWatcher(t *testing.T, wallet *fakeWallet, staleAfter, recovery time.Duration) (*invoice.Store, *Watcher, func(...string)) {
	t.Helper()
	invoiceStore, webhookStore := setupStores(t)
	w := NewWatcher(invoiceStore, webhookStore, &spySender{}, testCallbackURL, nil).
		WithSettleGrace(time.Hour).
		WithConfirmationDepth(10, wallet.tipHeight, wallet.lookup).
		WithExpiryGate(wallet.status, 0, staleAfter, recovery)
	return invoiceStore, w, func(want ...string) {
		t.Helper()
		wantEvents(t, webhookStore, want...)
	}
}

func mustExpire(t *testing.T, w *Watcher, want int) {
	t.Helper()
	n, err := w.ExpireDue(context.Background())
	if err != nil || n != want {
		t.Fatalf("ExpireDue() = %d, %v; want %d, nil", n, err, want)
	}
}

func TestExpiryGate_HoldsLayer1InvoiceUntilTheWalletIsChecked(t *testing.T) {
	wallet := newFakeWallet(100)
	store, w, wantWebhooks := gatedWatcher(t, wallet, 0, 0)
	ctx := context.Background()
	inv, err := store.Create(ctx, "order-gate-l1", 1000, time.Hour)
	if err != nil {
		t.Fatalf("create invoice: %v", err)
	}
	makeOverdue(t, store, inv)

	// No complete wallet check since the deadline: the invoice stays open.
	mustExpire(t, w, 0)
	if got := mustInvoice(t, store, inv.ID); got.Status != invoice.StatusPending {
		t.Fatalf("status %q before any wallet check, want pending", got.Status)
	}

	if _, err := w.Reconcile(ctx, wallet.lookup); err != nil {
		t.Fatalf("Reconcile() error = %v", err)
	}
	mustExpire(t, w, 1)
	wantWebhooks(EventInvoiceExpired)
}

// The scenario the gate exists for: the wallet is unreachable at the deadline, the
// customer paid on time, and the payment only becomes visible once the wallet is
// back. The invoice must settle as paid, not be expired with the payment reported
// late.
func TestExpiryGate_OnTimePaymentFoundAfterWalletOutageIsNotLate(t *testing.T) {
	wallet := newFakeWallet(100)
	store, w, wantWebhooks := gatedWatcher(t, wallet, 0, 0)
	ctx := context.Background()
	inv, err := store.Create(ctx, "order-gate-outage", 1000, time.Hour)
	if err != nil {
		t.Fatalf("create invoice: %v", err)
	}
	makeOverdue(t, store, inv)

	wallet.statusErr = errors.New("connection refused")
	wallet.lookupErr = errors.New("connection refused")
	if _, err := w.Reconcile(ctx, wallet.lookup); err == nil {
		t.Fatalf("Reconcile() with the wallet down: error = nil, want an incomplete pass")
	}
	mustExpire(t, w, 0)

	// The wallet comes back holding a payment mined before the deadline, already
	// at depth.
	wallet.statusErr, wallet.lookupErr = nil, nil
	txn := minedTxn(oneSidedConfirmed, 7, 1000, 90)
	txn.Timestamp = uint64(time.Now().Add(-5 * time.Minute).Unix())
	wallet.txns[inv.PaymentID] = []*tari_generated.TransactionInfo{txn}
	if _, err := w.Reconcile(ctx, wallet.lookup); err != nil {
		t.Fatalf("Reconcile() error = %v", err)
	}
	mustExpire(t, w, 0)
	if got := mustInvoice(t, store, inv.ID); got.Status != invoice.StatusConfirmed || got.AmountReceivedUTari != 1000 {
		t.Fatalf("status %q received %d, want confirmed / 1000", got.Status, got.AmountReceivedUTari)
	}
	wantWebhooks(EventPaymentConfirmed)
}

func TestExpiryGate_IncompleteChecksDoNotCount(t *testing.T) {
	for _, tc := range []struct {
		name   string
		break_ func(*fakeWallet)
	}{
		{"wallet offline", func(f *fakeWallet) { f.online = false }},
		{"no chain height yet", func(f *fakeWallet) { f.tip = 0 }},
		{"state unreadable", func(f *fakeWallet) { f.statusErr = errors.New("unavailable") }},
		{"lookup fails", func(f *fakeWallet) { f.lookupErr = errors.New("unavailable") }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			wallet := newFakeWallet(100)
			store, w, wantWebhooks := gatedWatcher(t, wallet, 0, 0)
			ctx := context.Background()
			inv, err := store.Create(ctx, "order-gate-"+tc.name, 1000, time.Hour)
			if err != nil {
				t.Fatalf("create invoice: %v", err)
			}
			makeOverdue(t, store, inv)
			tc.break_(wallet)
			_, _ = w.Reconcile(ctx, wallet.lookup)
			mustExpire(t, w, 0)
			if !w.WalletCheckedAt(invoice.ChainL1).IsZero() {
				t.Errorf("WalletCheckedAt = %v after an incomplete pass, want zero", w.WalletCheckedAt(invoice.ChainL1))
			}
			wantWebhooks()
		})
	}
}

func TestExpiryGate_StuckWalletHeightHoldsExpiry(t *testing.T) {
	wallet := newFakeWallet(100)
	store, w, wantWebhooks := gatedWatcher(t, wallet, time.Nanosecond, 0)
	ctx := context.Background()
	inv, err := store.Create(ctx, "order-gate-stuck", 1000, time.Hour)
	if err != nil {
		t.Fatalf("create invoice: %v", err)
	}

	// The first pass sees height 100 move (from nothing); it counts.
	if _, err := w.Reconcile(ctx, wallet.lookup); err != nil {
		t.Fatalf("Reconcile() error = %v", err)
	}
	first := w.WalletCheckedAt(invoice.ChainL1)
	if first.IsZero() {
		t.Fatalf("first pass did not count")
	}
	// The deadline falls after that pass, so only a later pass can release it.
	time.Sleep(2 * time.Millisecond)
	setExpiresAt(t, store, inv, time.Now())
	time.Sleep(2 * time.Millisecond)

	// The height has not moved for longer than staleAfter: the wallet is
	// treated as stuck and the pass does not count.
	_, _ = w.Reconcile(ctx, wallet.lookup)
	if got := w.WalletCheckedAt(invoice.ChainL1); !got.Equal(first) {
		t.Fatalf("WalletCheckedAt moved to %v on a stuck wallet", got)
	}
	mustExpire(t, w, 0)

	// A new block: checks count again.
	wallet.tip = 101
	if _, err := w.Reconcile(ctx, wallet.lookup); err != nil {
		t.Fatalf("Reconcile() error = %v", err)
	}
	mustExpire(t, w, 1)
	wantWebhooks(EventInvoiceExpired)
}

func TestExpiryGate_RecoveryDelayAfterAnOutage(t *testing.T) {
	wallet := newFakeWallet(100)
	store, w, wantWebhooks := gatedWatcher(t, wallet, 0, time.Hour)
	ctx := context.Background()
	inv, err := store.Create(ctx, "order-gate-recovery", 1000, time.Hour)
	if err != nil {
		t.Fatalf("create invoice: %v", err)
	}
	makeOverdue(t, store, inv)

	// Healthy passes, but not yet for the recovery delay: they do not count.
	for i := 0; i < 2; i++ {
		if _, err := w.Reconcile(ctx, wallet.lookup); err != nil {
			t.Fatalf("Reconcile() error = %v", err)
		}
	}
	mustExpire(t, w, 0)
	if !w.WalletCheckedAt(invoice.ChainL1).IsZero() {
		t.Fatalf("a pass counted inside the recovery delay")
	}
	wantWebhooks()
}

func TestNoteL1Pass_HealthyPassThatStartedBeforeAFailureDoesNotCount(t *testing.T) {
	w := (&Watcher{}).WithExpiryGate(nil, 0, 0, 0)
	t0 := time.Now()
	t1 := t0.Add(time.Second)
	healthy := WalletStatus{ScannedHeight: 100, Online: true}

	w.noteL1Pass(t1, WalletStatus{}, true, "wallet unreachable")
	w.noteL1Pass(t0, healthy, true, "")
	if got := w.WalletCheckedAt(invoice.ChainL1); !got.IsZero() {
		t.Fatalf("WalletCheckedAt = %v; a pass that started before a failure must not count", got)
	}
	t2 := t1.Add(time.Second)
	w.noteL1Pass(t2, healthy, true, "")
	if got := w.WalletCheckedAt(invoice.ChainL1); !got.Equal(t2) {
		t.Fatalf("WalletCheckedAt = %v, want %v", got, t2)
	}
}

func TestExpiryGate_OffByDefault(t *testing.T) {
	invoiceStore, webhookStore := setupStores(t)
	w := NewWatcher(invoiceStore, webhookStore, &spySender{}, testCallbackURL, nil)
	ctx := context.Background()
	inv, err := invoiceStore.Create(ctx, "order-gate-off", 1000, time.Hour)
	if err != nil {
		t.Fatalf("create invoice: %v", err)
	}
	makeOverdue(t, invoiceStore, inv)
	mustExpire(t, w, 1)
}

// A missed event on an invoice that has since closed is found by the look-back,
// and reported as a late payment.
func TestReconcileClosed_FindsLatePaymentTheStreamMissed(t *testing.T) {
	wallet := newFakeWallet(100)
	store, w, wantWebhooks := gatedWatcher(t, wallet, 0, 0)
	ctx := context.Background()
	inv, err := store.Create(ctx, "order-lookback", 1000, time.Hour)
	if err != nil {
		t.Fatalf("create invoice: %v", err)
	}
	makeOverdue(t, store, inv)
	if _, err := w.Reconcile(ctx, wallet.lookup); err != nil {
		t.Fatalf("Reconcile() error = %v", err)
	}
	mustExpire(t, w, 1)

	txn := minedTxn(oneSidedConfirmed, 7, 1000, 80)
	txn.Timestamp = uint64(time.Now().Unix())
	wallet.txns[inv.PaymentID] = []*tari_generated.TransactionInfo{txn}

	// Reconcile only looks at open invoices.
	if n, err := w.Reconcile(ctx, wallet.lookup); err != nil || n != 0 {
		t.Fatalf("Reconcile() = %d, %v; want 0 open invoices", n, err)
	}
	// A window that ends before the invoice's expiry does not include it.
	if n, err := w.ReconcileClosed(ctx, wallet.lookup, time.Now()); err != nil || n != 0 {
		t.Fatalf("ReconcileClosed(now) = %d, %v; want 0, nil", n, err)
	}
	if n, err := w.ReconcileClosed(ctx, wallet.lookup, time.Now().Add(-24*time.Hour)); err != nil || n != 1 {
		t.Fatalf("ReconcileClosed(-24h) = %d, %v; want 1, nil", n, err)
	}
	if got := mustInvoice(t, store, inv.ID); got.Status != invoice.StatusExpired || got.AmountReceivedUTari != 1000 {
		t.Fatalf("status %q received %d, want expired / 1000", got.Status, got.AmountReceivedUTari)
	}
	wantWebhooks(EventInvoiceExpired, EventPaymentLate)
}

// A transaction whose database write fails is not treated as handled: the next
// pass records it.
func TestReconcile_RetriesWhatTheDatabaseRefused(t *testing.T) {
	wallet := newFakeWallet(100)
	store, w, wantWebhooks := gatedWatcher(t, wallet, 0, 0)
	ctx := context.Background()
	inv, err := store.Create(ctx, "order-db-retry", 1000, time.Hour)
	if err != nil {
		t.Fatalf("create invoice: %v", err)
	}
	wallet.txns[inv.PaymentID] = []*tari_generated.TransactionInfo{minedTxn(oneSidedConfirmed, 7, 1000, 90)}

	pool := store.Pool()
	if _, err := pool.Exec(ctx, `ALTER TABLE invoice_transactions RENAME TO invoice_transactions_away`); err != nil {
		t.Fatalf("hide ledger table: %v", err)
	}
	restored := false
	restore := func() {
		if !restored {
			restored = true
			if _, err := pool.Exec(ctx, `ALTER TABLE invoice_transactions_away RENAME TO invoice_transactions`); err != nil {
				t.Fatalf("restore ledger table: %v", err)
			}
		}
	}
	t.Cleanup(restore)

	// A live event during the failure records nothing, and neither does the pass.
	w.handleEvent(ctx, inboundEventWithAmount(inv.PaymentID, "One-Sided Confirmed", "7", 1000))
	if _, err := w.Reconcile(ctx, wallet.lookup); err == nil {
		t.Fatalf("Reconcile() while the ledger is unavailable: error = nil, want an incomplete pass")
	}
	if !w.WalletCheckedAt(invoice.ChainL1).IsZero() {
		t.Fatalf("a pass that could not record a payment counted as a complete check")
	}
	restore()

	if _, err := w.Reconcile(ctx, wallet.lookup); err != nil {
		t.Fatalf("Reconcile() error = %v", err)
	}
	if got := mustInvoice(t, store, inv.ID); got.Status != invoice.StatusConfirmed {
		t.Fatalf("status %q, want confirmed", got.Status)
	}
	wantWebhooks(EventPaymentConfirmed)
}

func TestLockedPaymentsAreHeldUntilTheyUnlock(t *testing.T) {
	w := (&Watcher{}).WithConfirmationDepth(10, func(context.Context) (uint64, error) { return 0, nil }, nil)
	locked := tari_generated.TransactionStatus_TRANSACTION_STATUS_ONE_SIDED_CONFIRMED_LOCKED
	for _, tc := range []struct {
		name       string
		status     tari_generated.TransactionStatus
		lockHeight uint64
		cancelled  bool
		tip        uint64
		want       string
	}{
		{"ordinary payment at depth", oneSidedConfirmed, 0, false, 120, invoice.StatusConfirmed},
		{"lock height above tip", oneSidedConfirmed, 150, false, 120, invoice.StatusSeen},
		{"lock height reached", oneSidedConfirmed, 120, false, 120, invoice.StatusConfirmed},
		{"lock height set, tip unknown", oneSidedConfirmed, 50, false, 0, invoice.StatusSeen},
		{"locked status, lock height above tip", locked, 150, false, 120, invoice.StatusSeen},
		{"locked status, lock height reached", locked, 110, false, 120, invoice.StatusConfirmed},
		{"locked status, no lock height", locked, 0, false, 500, invoice.StatusSeen},
		{"mined locked status, no lock height", tari_generated.TransactionStatus_TRANSACTION_STATUS_MINED_CONFIRMED_LOCKED, 0, false, 500, invoice.StatusSeen},
		{"cancelled", oneSidedConfirmed, 0, true, 120, invoice.StatusRejected},
	} {
		t.Run(tc.name, func(t *testing.T) {
			txn := minedTxn(tc.status, 7, 1000, 100)
			txn.LockHeight = tc.lockHeight
			txn.IsCancelled = tc.cancelled
			got, recorded := w.walletTransactionStatus(txn, tc.tip)
			if got != tc.want {
				t.Errorf("status = %q (%q), want %q", got, recorded, tc.want)
			}
		})
	}
}

// Every wallet status the gateway can be sent maps to a ledger status (except
// "not found", which is not a transaction), and a locked one is never counted as
// confirmed from its text alone. A status added to wallet.proto fails here until
// it is mapped.
func TestEveryWalletStatusIsMapped(t *testing.T) {
	for value, name := range tari_generated.TransactionStatus_name {
		status := tari_generated.TransactionStatus(value)
		text := transactionInfoStatusText(status)
		got := mapStatus(text)
		switch {
		case status == tari_generated.TransactionStatus_TRANSACTION_STATUS_NOT_FOUND:
			continue
		case got == "":
			t.Errorf("%s (%q) maps to no ledger status", name, text)
		case strings.Contains(name, "LOCKED") && got != invoice.StatusSeen:
			t.Errorf("%s (%q) maps to %q, want %q", name, text, got, invoice.StatusSeen)
		}
	}
}

func TestOotlePoll_DatesNewPaymentsFromTheLastCompletePoll(t *testing.T) {
	store, w, wantWebhooks := ootleStores(t)
	inv := ootleInvoice(t, store, "order-ootle-dating", 1000)
	wallet := &walletOutputs{}
	p := w.NewOotlePoller(wallet.list)
	ctx := context.Background()

	mustPoll(t, p, 0) // a complete pass that saw nothing
	lastComplete := w.WalletCheckedAt(invoice.ChainOotle)
	if lastComplete.IsZero() {
		t.Fatalf("a complete poll was not recorded")
	}

	// Polls fail for a while; meanwhile the invoice's deadline passes and the
	// customer's payment lands.
	time.Sleep(2 * time.Millisecond)
	setExpiresAt(t, store, inv, time.Now())
	time.Sleep(2 * time.Millisecond)
	wallet.err = errors.New("daemon restarting")
	if _, err := p.Poll(ctx); err == nil {
		t.Fatalf("Poll() with a failing list: error = nil")
	}
	wallet.err = nil
	wallet.outputs = []ootle.Output{out("utxo-1", 1000, inv.PaymentID, ootle.OutputStatusUnspent, true)}
	mustPoll(t, p, 1)

	// The payment cannot have arrived before the last complete poll, and may have
	// arrived any time after it: it gets the benefit of the doubt.
	got := mustInvoice(t, store, inv.ID)
	if got.Status != invoice.StatusConfirmed {
		t.Fatalf("status %q, want confirmed (the payment may have been on time)", got.Status)
	}
	wantWebhooks(EventPaymentConfirmed)
}

func TestOotlePoll_FirstPassAfterStartDatesNow(t *testing.T) {
	store, w, wantWebhooks := ootleStores(t)
	inv := ootleInvoice(t, store, "order-ootle-first", 1000)
	makeOverdue(t, store, inv)
	wallet := &walletOutputs{outputs: []ootle.Output{out("utxo-1", 1000, inv.PaymentID, ootle.OutputStatusUnspent, true)}}
	mustPoll(t, w.NewOotlePoller(wallet.list), 1)
	if got := mustInvoice(t, store, inv.ID); got.Status != invoice.StatusExpired {
		t.Fatalf("status %q, want expired (nothing says the payment was on time)", got.Status)
	}
	wantWebhooks(EventInvoiceExpired, EventPaymentLate)
}

func TestExpiryGate_OotleInvoiceWaitsForACompletePoll(t *testing.T) {
	store, w, wantWebhooks := ootleStores(t)
	w.WithExpiryGate(nil, 0, 0, 0)
	inv := ootleInvoice(t, store, "order-ootle-gate", 1000)
	wallet := &walletOutputs{err: errors.New("daemon down")}
	p := w.NewOotlePoller(wallet.list)
	makeOverdue(t, store, inv)

	if _, err := p.Poll(context.Background()); err == nil {
		t.Fatalf("Poll() error = nil, want the list failure")
	}
	mustExpire(t, w, 0)

	wallet.err = nil
	mustPoll(t, p, 0)
	mustExpire(t, w, 1)
	wantWebhooks(EventInvoiceExpired)
}

func TestExpiryGate_UnwatchedOotleExpiresAsBefore(t *testing.T) {
	store, w, wantWebhooks := ootleStores(t)
	w.WithExpiryGate(nil, 0, 0, 0)
	inv := ootleInvoice(t, store, "order-ootle-unwatched", 1000)
	makeOverdue(t, store, inv)
	// No poller: nothing will ever check this chain, so holding the invoice
	// would only leave it open for ever.
	mustExpire(t, w, 1)
	wantWebhooks(EventInvoiceExpired)
}

// setExpiresAt moves an invoice's deadline to at, a time taken from this process's
// clock (the database's own clock may differ slightly).
func setExpiresAt(t *testing.T, store *invoice.Store, inv *invoice.Invoice, at time.Time) {
	t.Helper()
	if _, err := store.Pool().Exec(context.Background(), `UPDATE invoices SET expires_at = $2 WHERE id = $1`, inv.ID, at); err != nil {
		t.Fatalf("set expires_at: %v", err)
	}
}
