package eventwatcher

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/Jagtech-Services/go-tari-grpc-lib/v3/ootle/walletd"
	"github.com/Jagtech-Services/go-tari-grpc-lib/v3/tari_generated"

	"github.com/Jagtech-Services/taripay-gateway/internal/invoice"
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

// A wallet whose scanned height has not moved holds expiry, and the log and the
// expiry sweep say why; once it takes in new blocks at the chain's pace, the
// invoice is released. The times are an hour or more apart, so the database's
// clock need not agree with this process's.
func TestExpiryGate_StuckWalletHeightHoldsExpiry(t *testing.T) {
	wallet := newFakeWallet(100)
	store, w, wantWebhooks := gatedWatcher(t, wallet, 20*time.Minute, 0)
	ctx := context.Background()
	inv, err := store.Create(ctx, "order-gate-stuck", 1000, time.Hour)
	if err != nil {
		t.Fatalf("create invoice: %v", err)
	}
	// Two hours ago the wallet was at block 100, and it has not moved since. The
	// invoice's deadline was an hour ago.
	w.noteL1Pass(time.Now().Add(-2*time.Hour), WalletStatus{ScannedHeight: 100, Online: true}, true, "")
	setExpiresAt(t, store, inv, time.Now().Add(-time.Hour))
	logged := captureLog(t)

	if _, err := w.Reconcile(ctx, wallet.lookup); err != nil {
		t.Fatalf("Reconcile() error = %v", err)
	}
	if got := w.WalletCheckedAt(invoice.ChainL1); !got.IsZero() {
		t.Fatalf("WalletCheckedAt = %v on a stuck wallet, want zero", got)
	}
	mustExpire(t, w, 0)
	if got := logged.String(); strings.Count(got, "stuck") != 2 || !strings.Contains(got, "holding 1 l1 invoice(s)") {
		t.Errorf("the log should say once that the wallet is stuck, and the sweep that it holds the invoice because of it:\n%s", got)
	}

	// New blocks at the chain's pace: the first pass after them starts a run of
	// healthy passes, the next sees a new block after a pass of that run, and the
	// one after that confirms it.
	for _, tip := range []uint64{101, 102} {
		wallet.tip = tip
		if _, err := w.Reconcile(ctx, wallet.lookup); err != nil {
			t.Fatalf("Reconcile() error = %v", err)
		}
		mustExpire(t, w, 0)
	}
	if _, err := w.Reconcile(ctx, wallet.lookup); err != nil {
		t.Fatalf("Reconcile() error = %v", err)
	}
	mustExpire(t, w, 1)
	wantWebhooks(EventInvoiceExpired)
}

// At startup no pass counts until the wallet has looked healthy for the recovery
// delay (TestNoteL1Pass_RecoveryDelayAtStartupAndAfterAnOutage covers an outage,
// and the delay ending).
func TestExpiryGate_RecoveryDelayAtStartup(t *testing.T) {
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
	// A window that starts after the invoice expired and closed does not include
	// it. (A minute ahead, in case the database's clock, which dates the close,
	// runs a little ahead of this process's.)
	if n, err := w.ReconcileClosed(ctx, wallet.lookup, time.Now().Add(time.Minute)); err != nil || n != 0 {
		t.Fatalf("ReconcileClosed(now+1m) = %d, %v; want 0, nil", n, err)
	}
	if n, err := w.ReconcileClosed(ctx, wallet.lookup, time.Now().Add(-24*time.Hour)); err != nil || n != 1 {
		t.Fatalf("ReconcileClosed(-24h) = %d, %v; want 1, nil", n, err)
	}
	if got := mustInvoice(t, store, inv.ID); got.Status != invoice.StatusExpired || got.AmountReceivedUTari != 1000 {
		t.Fatalf("status %q received %d, want expired / 1000", got.Status, got.AmountReceivedUTari)
	}
	wantWebhooks(EventInvoiceExpired, EventPaymentLate)
}

// An invoice the expiry gate held open past the look-back window (its deadline is
// 25 hours old when the wallet comes back) has only just closed, so the look-back
// still covers it: a payment to it from a stale checkout page whose live event was
// missed is recorded and reported late. The window counts from when the invoice
// closed, not from its deadline.
func TestReconcileClosed_FindsPaymentToAnInvoiceHeldPastTheWindow(t *testing.T) {
	wallet := newFakeWallet(100)
	store, w, wantWebhooks := gatedWatcher(t, wallet, 0, 0)
	ctx := context.Background()
	inv, err := store.Create(ctx, "order-held-past-window", 1000, time.Hour)
	if err != nil {
		t.Fatalf("create invoice: %v", err)
	}
	setExpiresAt(t, store, inv, time.Now().Add(-25*time.Hour))

	// The wallet is down: the invoice is held.
	wallet.statusErr = errors.New("connection refused")
	if _, err := w.Reconcile(ctx, wallet.lookup); err == nil {
		t.Fatal("Reconcile() with the wallet down: error = nil")
	}
	mustExpire(t, w, 0)

	// The wallet is back, nothing was paid: the invoice is expired now.
	wallet.statusErr = nil
	if _, err := w.Reconcile(ctx, wallet.lookup); err != nil {
		t.Fatalf("Reconcile() error = %v", err)
	}
	mustExpire(t, w, 1)

	// A payment arrives after it closed, and its live event is missed.
	txn := minedTxn(oneSidedConfirmed, 9, 1000, 90)
	txn.Timestamp = uint64(time.Now().Unix())
	wallet.txns[inv.PaymentID] = []*tari_generated.TransactionInfo{txn}

	if n, err := w.ReconcileClosed(ctx, wallet.lookup, time.Now().Add(-24*time.Hour)); err != nil || n != 1 {
		t.Fatalf("ReconcileClosed(-24h) = %d, %v; want the invoice that closed just now, although its deadline is 25 hours old", n, err)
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
	notInChain := tari_generated.TransactionStatus_TRANSACTION_STATUS_COINBASE_NOT_IN_BLOCK_CHAIN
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
		// A rejected record never unlocks into anything countable, and a status
		// the gateway does not know is ignored, lock or no lock.
		{"rejected, lock height above tip", tari_generated.TransactionStatus_TRANSACTION_STATUS_REJECTED, 150, false, 120, invoice.StatusRejected},
		{"not in chain, lock height above tip", notInChain, 150, false, 120, invoice.StatusRejected},
		{"not in chain, lock height set, tip unknown", notInChain, 150, false, 0, invoice.StatusRejected},
		{"not found, lock height above tip", tari_generated.TransactionStatus_TRANSACTION_STATUS_NOT_FOUND, 150, false, 120, ""},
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

// Locked and cancelled records are judged the same way on every path that reads
// them from the wallet, not only by walletTransactionStatus on its own.
func TestLockedAndCancelledPaymentsThroughReconcileAndConfirmDue(t *testing.T) {
	wallet := newFakeWallet(120)
	store, w, wantWebhooks := gatedWatcher(t, wallet, 0, 0)
	ctx := context.Background()
	inv, err := store.Create(ctx, "order-locked-e2e", 1000, time.Hour)
	if err != nil {
		t.Fatalf("create invoice: %v", err)
	}
	locked := minedTxn(oneSidedConfirmed, 7, 1000, 100)
	locked.LockHeight = 150
	cancelled := minedTxn(oneSidedConfirmed, 8, 1000, 100)
	cancelled.IsCancelled = true
	wallet.txns[inv.PaymentID] = []*tari_generated.TransactionInfo{locked, cancelled}

	if _, err := w.Reconcile(ctx, wallet.lookup); err != nil {
		t.Fatalf("Reconcile() error = %v", err)
	}
	if got := mustInvoice(t, store, inv.ID); got.Status != invoice.StatusSeen || got.AmountReceivedUTari != 0 {
		t.Fatalf("after Reconcile: status %q received %d, want seen / 0 (locked and cancelled payments do not count)", got.Status, got.AmountReceivedUTari)
	}

	wallet.tip = 149 // one block short of the lock height
	if _, err := w.ConfirmDue(ctx, wallet.lookup); err != nil {
		t.Fatalf("ConfirmDue() error = %v", err)
	}
	if got := mustInvoice(t, store, inv.ID); got.Status != invoice.StatusSeen || got.AmountReceivedUTari != 0 {
		t.Fatalf("below the lock height: status %q received %d, want seen / 0", got.Status, got.AmountReceivedUTari)
	}

	wallet.tip = 150 // the lock height is reached
	if _, err := w.ConfirmDue(ctx, wallet.lookup); err != nil {
		t.Fatalf("ConfirmDue() error = %v", err)
	}
	if got := mustInvoice(t, store, inv.ID); got.Status != invoice.StatusConfirmed || got.AmountReceivedUTari != 1000 {
		t.Fatalf("after unlock: status %q received %d, want confirmed / 1000 (the cancelled record never counts)", got.Status, got.AmountReceivedUTari)
	}
	wantWebhooks(EventPaymentSeen, EventPaymentConfirmed)
}

func TestLockedPaymentLiveEventIsHeld(t *testing.T) {
	wallet := newFakeWallet(120)
	store, w, wantWebhooks := gatedWatcher(t, wallet, 0, 0)
	ctx := context.Background()
	inv, err := store.Create(ctx, "order-locked-event", 1000, time.Hour)
	if err != nil {
		t.Fatalf("create invoice: %v", err)
	}
	locked := minedTxn(oneSidedConfirmed, 7, 1000, 100)
	locked.LockHeight = 150
	wallet.txns[inv.PaymentID] = []*tari_generated.TransactionInfo{locked}

	w.handleEvent(ctx, inboundEventWithAmount(inv.PaymentID, "One-Sided Confirmed", "7", 1000))
	if got := mustInvoice(t, store, inv.ID); got.Status != invoice.StatusSeen || got.AmountReceivedUTari != 0 {
		t.Fatalf("status %q received %d, want seen / 0 (locked until block 150)", got.Status, got.AmountReceivedUTari)
	}
	wantWebhooks(EventPaymentSeen)
}

// A rejected record carrying a lock height (an orphaned coinbase carries its
// maturity) is not shown to the store as a payment on its way.
func TestReconcile_RejectedRecordWithALockHeightIsNotSeen(t *testing.T) {
	wallet := newFakeWallet(120)
	store, w, wantWebhooks := gatedWatcher(t, wallet, 0, 0)
	ctx := context.Background()
	inv, err := store.Create(ctx, "order-orphan", 1000, time.Hour)
	if err != nil {
		t.Fatalf("create invoice: %v", err)
	}
	orphan := minedTxn(tari_generated.TransactionStatus_TRANSACTION_STATUS_COINBASE_NOT_IN_BLOCK_CHAIN, 7, 1000, 0)
	orphan.LockHeight = 150
	wallet.txns[inv.PaymentID] = []*tari_generated.TransactionInfo{orphan}

	w.handleEvent(ctx, inboundEventWithAmount(inv.PaymentID, "Coinbase Not In Block Chain", "7", 1000))
	if _, err := w.Reconcile(ctx, wallet.lookup); err != nil {
		t.Fatalf("Reconcile() error = %v", err)
	}
	if got := mustInvoice(t, store, inv.ID); got.Status != invoice.StatusPending {
		t.Fatalf("status %q, want pending (the payment was rejected)", got.Status)
	}
	wantWebhooks()
}

// A layer-1 payment that carries no invoice payment ID (none, or anything but a
// canonical UUID string, which is the only form the gateway issues) cannot be for
// an invoice, and is dropped before it costs a wallet lookup or a database call.
func TestHandleEvent_IgnoresLayer1PaymentsWithoutAnInvoicePaymentID(t *testing.T) {
	wallet := newFakeWallet(100)
	store, w, wantWebhooks := gatedWatcher(t, wallet, 0, 0)
	ctx := context.Background()
	inv, err := store.Create(ctx, "order-l1-not-a-tag", 1000, time.Hour)
	if err != nil {
		t.Fatalf("create invoice: %v", err)
	}
	// The upper-case and NUL-carrying IDs would reach a wallet lookup (and, with
	// a NUL, a failing database query) without the check. An empty ID never
	// reaches a lookup; it is here for completeness.
	for i, id := range []string{"", "abc\x00", strings.ToUpper(inv.PaymentID), inv.PaymentID + "\x00"} {
		wallet.txns[id] = []*tari_generated.TransactionInfo{minedTxn(oneSidedConfirmed, uint64(100+i), 1000, 50)}
		w.handleEvent(ctx, inboundEventWithAmount(id, "One-Sided Confirmed", "100", 1000))
	}
	if wallet.lookups != 0 {
		t.Errorf("wallet looked up %d time(s) for payments that carry no invoice payment ID", wallet.lookups)
	}
	var rows int
	if err := store.Pool().QueryRow(ctx, `SELECT count(*) FROM invoice_transactions`).Scan(&rows); err != nil {
		t.Fatalf("count ledger rows: %v", err)
	}
	if rows != 0 {
		t.Errorf("ledger has %d row(s), want none", rows)
	}
	if got := mustInvoice(t, store, inv.ID); got.Status != invoice.StatusPending || got.AmountReceivedUTari != 0 {
		t.Errorf("status %q received %d, want pending / 0", got.Status, got.AmountReceivedUTari)
	}
	wantWebhooks()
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
	// customer's payment lands. The gaps are wide (that poll ran ten minutes ago,
	// the deadline was five minutes ago) rather than slept, so a regression that
	// dated the output from the database's now() is caught even when the
	// database's clock runs behind this process's.
	backdateOotlePolls(p, 10*time.Minute)
	setExpiresAt(t, store, inv, time.Now().Add(-5*time.Minute))
	wallet.err = errors.New("daemon restarting")
	if _, err := p.Poll(ctx); err == nil {
		t.Fatalf("Poll() with a failing list: error = nil")
	}
	wallet.err = nil
	wallet.outputs = []walletd.UTXO{out("utxo-1", 1000, inv.PaymentID, walletd.OutputUnspent, true)}
	mustPoll(t, p, 1)

	// The payment cannot have arrived before the last complete poll, and may have
	// arrived any time after it: it gets the benefit of the doubt.
	got := mustInvoice(t, store, inv.ID)
	if got.Status != invoice.StatusConfirmed {
		t.Fatalf("status %q, want confirmed (the payment may have been on time)", got.Status)
	}
	wantWebhooks(EventPaymentConfirmed)
}

// The deadline passes while a complete poll is still running, after the daemon has
// returned its list. An output missing from that list may have landed just after
// the list was taken and before the deadline, so it must be dated from the START of
// that poll, not its end.
func TestOotlePoll_DatesFromTheStartNotTheEndOfTheLastCompletePoll(t *testing.T) {
	store, w, wantWebhooks := ootleStores(t)
	inv := ootleInvoice(t, store, "order-ootle-dating-start", 1000)
	var outputs []walletd.UTXO
	first := true
	p := w.NewOotlePoller(func(context.Context, func(*walletd.UTXO) bool) ([]walletd.UTXO, error) {
		if first {
			first = false
			time.Sleep(20 * time.Millisecond)
			setExpiresAt(t, store, inv, time.Now().Add(-10*time.Millisecond)) // between this poll's start and end
			time.Sleep(5 * time.Millisecond)
			return nil, nil
		}
		return outputs, nil
	})

	mustPoll(t, p, 0) // complete; the deadline passed while it was running
	outputs = []walletd.UTXO{out("utxo-1", 1000, inv.PaymentID, walletd.OutputUnspent, true)}
	mustPoll(t, p, 1)

	if got := mustInvoice(t, store, inv.ID); got.Status != invoice.StatusConfirmed {
		t.Fatalf("status %q, want confirmed (the payment may have landed before the deadline)", got.Status)
	}
	wantWebhooks(EventPaymentConfirmed)
}

// The daemon lists an output only after its next scan, so an output missing from a
// poll may have committed up to the list lag before that poll started. An invoice
// is not expired until a poll that started the list lag after its deadline has
// completed, and an output found after that is dated the list lag before the last
// poll that did not list it.
func TestOotlePoll_AllowsForTheDaemonsListLag(t *testing.T) {
	store, w, wantWebhooks := ootleStores(t)
	const lag = time.Hour
	w.WithExpiryGate(nil, 0, 0, 0).WithOotleListLag(lag)
	paid := ootleInvoice(t, store, "order-ootle-lag-paid", 1000)
	unpaid := ootleInvoice(t, store, "order-ootle-lag-unpaid", 1000)
	wallet := &walletOutputs{}
	p := w.NewOotlePoller(wallet.list)
	answeredFor(p, lag)

	mustPoll(t, p, 0)
	start := w.WalletCheckedAt(invoice.ChainOotle)
	// Both deadlines passed after the payment committed but less than the list
	// lag before that poll: the daemon may not have scanned the payment yet.
	setExpiresAt(t, store, paid, start.Add(-30*time.Minute))
	setExpiresAt(t, store, unpaid, start.Add(-30*time.Minute))
	mustPoll(t, p, 0) // still not listed
	mustExpire(t, w, 0)

	wallet.outputs = []walletd.UTXO{out("utxo-1", 1000, paid.PaymentID, walletd.OutputUnspent, true)}
	mustPoll(t, p, 1)
	if got := mustInvoice(t, store, paid.ID); got.Status != invoice.StatusConfirmed {
		t.Fatalf("status %q, want confirmed (the payment may have committed before the deadline)", got.Status)
	}

	// Once a poll has started the list lag after the deadline, the unpaid
	// invoice expires.
	setExpiresAt(t, store, unpaid, time.Now().Add(-lag-time.Minute))
	mustPoll(t, p, 0)
	mustExpire(t, w, 1)
	wantWebhooks(EventPaymentConfirmed, EventInvoiceExpired)
}

// The daemon is down across an invoice's deadline and the customer paid before it.
// A restarted daemon answers before it has finished scanning for what it missed, so
// its first polls must neither release held invoices nor move the date new outputs
// get past the deadline.
func TestOotlePoll_DaemonStillScanningAfterAnOutage(t *testing.T) {
	store, w, wantWebhooks := ootleStores(t)
	const lag = time.Hour
	w.WithExpiryGate(nil, 0, 0, 0).WithOotleListLag(lag)
	paid := ootleInvoice(t, store, "order-ootle-outage-paid", 1000)
	unpaid := ootleInvoice(t, store, "order-ootle-outage-unpaid", 1000)
	wallet := &walletOutputs{}
	p := w.NewOotlePoller(wallet.list)
	logBuf := captureLog(t)

	// The daemon has been answering for the list lag, so polls count.
	answeredFor(p, lag)
	mustPoll(t, p, 0)
	if w.WalletCheckedAt(invoice.ChainOotle).IsZero() {
		t.Fatalf("a poll of a daemon that has answered for the list lag did not count")
	}
	// That was three hours ago; the deadlines fell during the outage that
	// followed, two hours ago.
	backdateOotlePolls(p, 3*time.Hour)
	setExpiresAt(t, store, paid, time.Now().Add(-2*time.Hour))
	setExpiresAt(t, store, unpaid, time.Now().Add(-2*time.Hour))

	wallet.err = errors.New("connection refused")
	if _, err := p.Poll(context.Background()); err == nil {
		t.Fatalf("Poll() with the daemon down: error = nil")
	}
	mustExpire(t, w, 0)

	// The daemon is back but has not finished its scan: nothing new is listed.
	wallet.err = nil
	mustPoll(t, p, 0)
	mustExpire(t, w, 0)
	if !strings.Contains(logBuf.String(), "may still be scanning") {
		t.Errorf("log does not say polls are not counting yet:\n%s", logBuf.String())
	}

	// Its scan finds the payment made before the deadline.
	wallet.outputs = []walletd.UTXO{out("utxo-1", 1000, paid.PaymentID, walletd.OutputUnspent, true)}
	mustPoll(t, p, 1)
	if got := mustInvoice(t, store, paid.ID); got.Status != invoice.StatusConfirmed {
		t.Fatalf("status %q, want confirmed (the payment was made before the deadline)", got.Status)
	}

	// Once the daemon has answered for the list lag, polls count again and the
	// unpaid invoice expires.
	p.answeringSince = p.answeringSince.Add(-lag)
	mustPoll(t, p, 0)
	mustExpire(t, w, 1)
	if !strings.Contains(logBuf.String(), "Ootle polls count") {
		t.Errorf("log does not say polls count again:\n%s", logBuf.String())
	}
	wantWebhooks(EventPaymentConfirmed, EventInvoiceExpired)
}

// A daemon that keeps failing before it has answered for the list lag never lets
// polls count, so overdue Ootle invoices are held open indefinitely. Polls still
// complete now and then, but health must not look fine for longer than the stale
// limit plus the list lag.
func TestOotlePollHealth_PollsThatNeverCountAreReported(t *testing.T) {
	const lag = time.Hour
	const staleAfter = time.Minute
	w := NewWatcher(nil, nil, nil, "", nil).WithOotleListLag(lag)
	wallet := &walletOutputs{}
	p := w.NewOotlePoller(wallet.list)
	answeredFor(p, lag)
	ctx := context.Background()
	flake := func() {
		t.Helper()
		wallet.err = errors.New("timeout")
		if _, err := p.Poll(ctx); err == nil {
			t.Fatalf("Poll() with a failing list: error = nil")
		}
		wallet.err = nil
		mustPoll(t, p, 0)
	}

	if err := w.OotlePollHealth(time.Now(), staleAfter); err == nil {
		t.Fatalf("health before any poll = nil, want an error")
	}
	mustPoll(t, p, 0)
	if err := w.OotlePollHealth(time.Now(), staleAfter); err != nil {
		t.Fatalf("health after a complete poll = %v, want nil", err)
	}

	// The daemon fails once and answers again: an ordinary recovery, healthy.
	backdateOotlePolls(p, 3*time.Hour)
	flake()
	if err := w.OotlePollHealth(time.Now(), staleAfter); err != nil {
		t.Fatalf("health at the start of a recovery = %v, want nil", err)
	}

	// Two hours on, it is still failing every so often: polls complete but have
	// not counted since.
	backdateOotlePolls(p, 2*time.Hour)
	flake()
	err := w.OotlePollHealth(time.Now(), staleAfter)
	if err == nil || !strings.Contains(err.Error(), "have not counted") {
		t.Fatalf("health after two hours of polls that do not count = %v, want an error saying so", err)
	}

	// Once the daemon has answered for the list lag, polls count again.
	p.answeringSince = p.answeringSince.Add(-lag)
	mustPoll(t, p, 0)
	if err := w.OotlePollHealth(time.Now(), staleAfter); err != nil {
		t.Fatalf("health once polls count again = %v, want nil", err)
	}
}

// The gateway starts, perhaps together with the daemon (a host restart), after
// invoices' deadlines passed. A daemon that has just started answers before it has
// scanned for outputs, so the first polls must not release the invoices. An output
// they then find is dated by the first complete poll, not by when it was found.
func TestOotlePoll_AfterTheGatewayStartsPollsCountOnceTheDaemonHasAnsweredForTheListLag(t *testing.T) {
	store, w, wantWebhooks := ootleStores(t)
	const lag = time.Hour
	w.WithExpiryGate(nil, 0, 0, 0).WithOotleListLag(lag)
	paid := ootleInvoice(t, store, "order-ootle-start-paid", 1000)
	unpaid := ootleInvoice(t, store, "order-ootle-start-unpaid", 1000)
	// The paid invoice's deadline was less than the list lag before the gateway
	// started, the unpaid one's more.
	setExpiresAt(t, store, paid, time.Now().Add(-30*time.Minute))
	setExpiresAt(t, store, unpaid, time.Now().Add(-2*time.Hour))
	wallet := &walletOutputs{}
	p := w.NewOotlePoller(wallet.list)
	logBuf := captureLog(t)

	mustPoll(t, p, 0) // nothing listed yet
	if got := w.WalletCheckedAt(invoice.ChainOotle); !got.IsZero() {
		t.Fatalf("WalletCheckedAt = %v after the first poll, want none counted yet", got)
	}
	mustExpire(t, w, 0)
	if err := w.OotlePollHealth(time.Now(), time.Minute); err != nil {
		t.Errorf("health after a complete poll = %v, want nil", err)
	}
	if !strings.Contains(logBuf.String(), "may have started with the gateway") {
		t.Errorf("log does not say polls are not counting yet:\n%s", logBuf.String())
	}

	// The daemon's scan finds a payment made before the deadline: it is dated the
	// list lag before the first poll, so it is on time.
	wallet.outputs = []walletd.UTXO{out("utxo-1", 1000, paid.PaymentID, walletd.OutputUnspent, true)}
	mustPoll(t, p, 1)
	if got := mustInvoice(t, store, paid.ID); got.Status != invoice.StatusConfirmed {
		t.Fatalf("status %q, want confirmed (the payment may have been made before the deadline)", got.Status)
	}
	mustExpire(t, w, 0)

	// Once the daemon has answered for the list lag, polls count and the unpaid
	// invoice expires.
	p.answeringSince = p.answeringSince.Add(-lag)
	mustPoll(t, p, 0)
	mustExpire(t, w, 1)
	if !strings.Contains(logBuf.String(), "Ootle polls count") {
		t.Errorf("log does not say polls count:\n%s", logBuf.String())
	}
	wantWebhooks(EventPaymentConfirmed, EventInvoiceExpired)
}

// answeredFor makes p behave as if the daemon had already answered every poll for
// d, so the next complete poll counts even with a list lag of up to d.
func answeredFor(p *OotlePoller, d time.Duration) {
	p.answeringSince = time.Now().Add(-d)
}

// backdateOotlePolls moves what p and its watcher know about earlier polls back by
// d, as if those polls had run d earlier.
func backdateOotlePolls(p *OotlePoller, d time.Duration) {
	back := func(t *time.Time) {
		if !t.IsZero() {
			*t = t.Add(-d)
		}
	}
	back(&p.lastComplete)
	back(&p.answeringSince)
	v := &p.watcher.ootleView
	v.mu.Lock()
	defer v.mu.Unlock()
	back(&v.checkedAt)
	back(&v.completedAt)
	back(&v.uncountedSince)
}

// With no counted poll to date by, here or before the gateway started, the first
// poll dates what it finds as the next poll would date an output it finds: the list
// lag before the first poll. (Without a list lag that is the first poll's start, so
// an output found then for an invoice already past its deadline is late.)
func TestOotlePoll_FirstPassAfterStartDatesByThatPass(t *testing.T) {
	store, w, wantWebhooks := ootleStores(t)
	inv := ootleInvoice(t, store, "order-ootle-first", 1000)
	makeOverdue(t, store, inv)
	wallet := &walletOutputs{outputs: []walletd.UTXO{out("utxo-1", 1000, inv.PaymentID, walletd.OutputUnspent, true)}}
	mustPoll(t, w.NewOotlePoller(wallet.list), 1)
	if got := mustInvoice(t, store, inv.ID); got.Status != invoice.StatusExpired {
		t.Fatalf("status %q, want expired (nothing says the payment was on time)", got.Status)
	}
	wantWebhooks(EventInvoiceExpired, EventPaymentLate)
}

// Two invoices' deadlines fall while the gateway is being redeployed; customer A
// paid before customer B, both before the deadline. When the gateway is back the
// daemon has listed A, and lists B only after its next scan. Nothing is stored
// from before the restart (the first run of this version), so the first poll has no
// counted poll to date by. A must not be dated later than B: the first poll dates
// A the list lag before it, as the second poll dates B, and both are on time.
func TestOotlePoll_FirstPassAfterStartDoesNotDateAnEarlierPaymentLater(t *testing.T) {
	store, w, wantWebhooks := ootleStores(t)
	w.WithExpiryGate(nil, DefaultWalletCheckMargin, 0, 0).WithOotleListLag(DefaultOotleListLag)
	a := ootleInvoice(t, store, "order-ootle-restart-a", 1000)
	b := ootleInvoice(t, store, "order-ootle-restart-b", 1000)
	deadline := time.Now().Add(-30 * time.Second)
	setExpiresAt(t, store, a, deadline)
	setExpiresAt(t, store, b, deadline)
	wallet := &walletOutputs{outputs: []walletd.UTXO{out("utxo-a", 1000, a.PaymentID, walletd.OutputUnspent, true)}}
	p := w.NewOotlePoller(wallet.list) // the gateway has just started

	mustPoll(t, p, 1)
	wallet.outputs = append(wallet.outputs, out("utxo-b", 1000, b.PaymentID, walletd.OutputUnspent, true))
	mustPoll(t, p, 1)
	for _, inv := range []*invoice.Invoice{a, b} {
		if got := mustInvoice(t, store, inv.ID); got.Status != invoice.StatusConfirmed {
			t.Errorf("invoice %s (%s): status %q, want confirmed", inv.OrderRef, inv.PaymentID, got.Status)
		}
	}
	if fa, fb := firstSeenAt(t, store, a, txID("utxo-a")), firstSeenAt(t, store, b, txID("utxo-b")); fa.After(fb) {
		t.Errorf("A, listed first, is dated %v, after B (%v)", fa, fb)
	}
	wantWebhooks(EventPaymentConfirmed, EventPaymentConfirmed)
}

// The start of the last poll that counted is kept in the database, so across a
// restart of the gateway an output first seen afterwards is dated by it, exactly as
// across a daemon outage: a payment made during the downtime, before an invoice's
// deadline, is on time however late the gateway finds it, whichever poll after the
// restart lists it. An unpaid invoice is still held until a poll counts.
func TestOotlePoll_DatesFromTheLastCountedPollBeforeARestart(t *testing.T) {
	store, w, wantWebhooks := ootleStores(t)
	const lag = time.Hour
	w.WithExpiryGate(nil, 0, 0, 0).WithOotleListLag(lag)
	ctx := context.Background()

	// Before the restart: a poll counts, and its start is stored.
	before := w.NewOotlePoller((&walletOutputs{}).list)
	answeredFor(before, lag)
	mustPoll(t, before, 0)
	stored, err := store.LastCountedOotlePoll(ctx)
	if err != nil || !stored.Equal(w.WalletCheckedAt(invoice.ChainOotle).Truncate(time.Microsecond)) {
		t.Fatalf("stored start = %v, %v; want the counted poll's start %v", stored, err, w.WalletCheckedAt(invoice.ChainOotle))
	}

	// That was three hours ago (the gateway then went down); the deadlines fell
	// during the downtime, two hours ago, and both customers paid before them.
	if _, err := store.Pool().Exec(ctx, `UPDATE ootle_poll_state SET last_counted_started_at = now() - interval '3 hours'`); err != nil {
		t.Fatalf("backdate the stored poll: %v", err)
	}
	a := ootleInvoice(t, store, "order-ootle-down-a", 1000)
	b := ootleInvoice(t, store, "order-ootle-down-b", 1000)
	unpaid := ootleInvoice(t, store, "order-ootle-down-unpaid", 1000)
	for _, inv := range []*invoice.Invoice{a, b, unpaid} {
		setExpiresAt(t, store, inv, time.Now().Add(-2*time.Hour))
	}

	// The restart: a new watcher and poller. The first poll lists A, the next B.
	after := NewWatcher(store, w.webhookStore, &spySender{}, testCallbackURL, nil).WithExpiryGate(nil, 0, 0, 0).WithOotleListLag(lag)
	wallet := &walletOutputs{outputs: []walletd.UTXO{out("utxo-a", 1000, a.PaymentID, walletd.OutputUnspent, true)}}
	p := after.NewOotlePoller(wallet.list)
	logBuf := captureLog(t)
	mustPoll(t, p, 1)
	wallet.outputs = append(wallet.outputs, out("utxo-b", 1000, b.PaymentID, walletd.OutputUnspent, true))
	mustPoll(t, p, 1)
	for _, inv := range []*invoice.Invoice{a, b} {
		if got := mustInvoice(t, store, inv.ID); got.Status != invoice.StatusConfirmed {
			t.Errorf("invoice %s: status %q, want confirmed (paid during the downtime, before the deadline)", inv.OrderRef, got.Status)
		}
	}
	if !strings.Contains(logBuf.String(), "before the gateway started") {
		t.Errorf("log does not say new outputs are dated by the last poll before the restart:\n%s", logBuf.String())
	}
	if n, err := after.ExpireDue(ctx); err != nil || n != 0 {
		t.Fatalf("ExpireDue() = %d, %v before a poll has counted since the restart; want 0", n, err)
	}

	// Once the daemon has answered for the list lag, polls count again and the
	// unpaid invoice expires.
	answeredFor(p, lag)
	mustPoll(t, p, 0)
	if n, err := after.ExpireDue(ctx); err != nil || n != 1 {
		t.Fatalf("ExpireDue() = %d, %v once a poll counts; want 1", n, err)
	}
	wantWebhooks(EventPaymentConfirmed, EventPaymentConfirmed, EventInvoiceExpired)
}

// A poll whose start cannot be stored does not count: otherwise the gateway would,
// after a restart, date new outputs by an older poll than the ones it counted.
func TestOotlePoll_DoesNotCountUnlessItsStartIsStored(t *testing.T) {
	store, w, _ := ootleStores(t)
	ctx := context.Background()
	p := w.NewOotlePoller((&walletOutputs{}).list)
	mustPoll(t, p, 0)
	checked := w.WalletCheckedAt(invoice.ChainOotle)
	if checked.IsZero() {
		t.Fatalf("a complete poll with no list lag did not count")
	}
	if _, err := store.Pool().Exec(ctx, `DROP TABLE ootle_poll_state`); err != nil {
		t.Fatalf("drop ootle_poll_state: %v", err)
	}
	if _, err := p.Poll(ctx); err == nil || !strings.Contains(err.Error(), "store when") {
		t.Errorf("Poll() with the poll state unwritable: error = %v, want the store failure", err)
	}
	if got := w.WalletCheckedAt(invoice.ChainOotle); !got.Equal(checked) {
		t.Errorf("WalletCheckedAt moved to %v, want %v: a poll whose start was not stored counted", got, checked)
	}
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

// Ootle is switched off (TARIPAY_OOTLE_WALLETD_URL dropped on a redeploy) while an
// Ootle invoice is open, and its customer paid on time. Nothing polls the Ootle
// wallet, so nothing can show the invoice unpaid: it is held past its deadline, not
// expired unchecked, and the held line says why. Once Ootle is back, the payment is
// found and pays the invoice.
func TestExpiryGate_OotleInvoiceWithNoPollerIsHeld(t *testing.T) {
	store, w, wantWebhooks := ootleStores(t)
	w.WithExpiryGate(nil, DefaultWalletCheckMargin, 0, 0)
	inv := ootleInvoice(t, store, "order-ootle-off", 1000)
	makeOverdue(t, store, inv)
	logBuf := captureLog(t)
	mustExpire(t, w, 0)
	if !strings.Contains(logBuf.String(), "not configured") {
		t.Errorf("held line does not say Ootle is not configured:\n%s", logBuf.String())
	}

	// The next run has Ootle on again.
	again := NewWatcher(store, w.webhookStore, &spySender{}, testCallbackURL, nil).
		WithExpiryGate(nil, DefaultWalletCheckMargin, 0, 0).WithOotleListLag(DefaultOotleListLag)
	wallet := &walletOutputs{outputs: []walletd.UTXO{out("utxo-1", 1000, inv.PaymentID, walletd.OutputUnspent, true)}}
	mustPoll(t, again.NewOotlePoller(wallet.list), 1)
	if got := mustInvoice(t, store, inv.ID); got.Status != invoice.StatusConfirmed {
		t.Errorf("status %q, want confirmed (paid on time while Ootle was off)", got.Status)
	}
	wantWebhooks(EventPaymentConfirmed)
}

// setExpiresAt moves an invoice's deadline to at, a time taken from this process's
// clock (the database's own clock may differ slightly).
func setExpiresAt(t *testing.T, store *invoice.Store, inv *invoice.Invoice, at time.Time) {
	t.Helper()
	if _, err := store.Pool().Exec(context.Background(), `UPDATE invoices SET expires_at = $2 WHERE id = $1`, inv.ID, at); err != nil {
		t.Fatalf("set expires_at: %v", err)
	}
}

// backdateCreatedAt moves inv's created_at back by d, for a test whose payments
// are dated before the moment the test created the invoice: the ledger never dates
// a payment before its invoice was created.
func backdateCreatedAt(t *testing.T, store *invoice.Store, inv *invoice.Invoice, d time.Duration) {
	t.Helper()
	if _, err := store.Pool().Exec(context.Background(), `UPDATE invoices SET created_at = created_at - $2::interval WHERE id = $1`, inv.ID, d.String()); err != nil {
		t.Fatalf("backdate created_at: %v", err)
	}
}

// heldOverdueInvoice creates an invoice whose deadline passed while the wallet
// could not be reached, so expiry is holding it for a wallet check, and brings the
// wallet back.
func heldOverdueInvoice(t *testing.T, store *invoice.Store, w *Watcher, wallet *fakeWallet, orderRef string) *invoice.Invoice {
	t.Helper()
	ctx := context.Background()
	inv, err := store.Create(ctx, orderRef, 1000, time.Hour)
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
	wallet.statusErr, wallet.lookupErr = nil, nil
	return inv
}

// failNextLedgerInsert makes the next insert into the ledger fail once, as a brief
// database fault would. The count is kept in a sequence, which the failed
// transaction's rollback does not undo.
func failNextLedgerInsert(t *testing.T, store *invoice.Store) {
	t.Helper()
	ctx := context.Background()
	pool := store.Pool()
	for _, q := range []string{
		`DROP SEQUENCE IF EXISTS test_fail_once_seq`,
		`CREATE SEQUENCE test_fail_once_seq`,
		`CREATE OR REPLACE FUNCTION test_fail_once() RETURNS trigger LANGUAGE plpgsql AS $$
		 BEGIN
		   IF nextval('test_fail_once_seq') = 1 THEN
		     RAISE EXCEPTION 'test: transient ledger failure';
		   END IF;
		   RETURN NEW;
		 END $$`,
		`CREATE TRIGGER test_fail_once BEFORE INSERT ON invoice_transactions FOR EACH ROW EXECUTE FUNCTION test_fail_once()`,
	} {
		if _, err := pool.Exec(ctx, q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	t.Cleanup(func() {
		ctx := context.Background()
		_, _ = pool.Exec(ctx, `DROP TRIGGER IF EXISTS test_fail_once ON invoice_transactions`)
		_, _ = pool.Exec(ctx, `DROP FUNCTION IF EXISTS test_fail_once()`)
		_, _ = pool.Exec(ctx, `DROP SEQUENCE IF EXISTS test_fail_once_seq`)
	})
}

// failNextLedgerCommit makes the next commit of a database transaction that wrote
// to the ledger fail once, after everything in it succeeded, as a database fault at
// that moment would: a deferred constraint trigger raises at commit. The count is
// kept in a sequence, which the failed transaction's rollback does not undo.
func failNextLedgerCommit(t *testing.T, store *invoice.Store) {
	t.Helper()
	ctx := context.Background()
	pool := store.Pool()
	for _, q := range []string{
		`DROP SEQUENCE IF EXISTS test_fail_commit_seq`,
		`CREATE SEQUENCE test_fail_commit_seq`,
		`CREATE OR REPLACE FUNCTION test_fail_commit() RETURNS trigger LANGUAGE plpgsql AS $$
		 BEGIN
		   IF nextval('test_fail_commit_seq') = 1 THEN
		     RAISE EXCEPTION 'test: commit failed';
		   END IF;
		   RETURN NULL;
		 END $$`,
		`CREATE CONSTRAINT TRIGGER test_fail_commit AFTER INSERT OR UPDATE ON invoice_transactions DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION test_fail_commit()`,
	} {
		if _, err := pool.Exec(ctx, q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	t.Cleanup(func() {
		ctx := context.Background()
		_, _ = pool.Exec(ctx, `DROP TRIGGER IF EXISTS test_fail_commit ON invoice_transactions`)
		_, _ = pool.Exec(ctx, `DROP FUNCTION IF EXISTS test_fail_commit()`)
		_, _ = pool.Exec(ctx, `DROP SEQUENCE IF EXISTS test_fail_commit_seq`)
	})
}

// firstSeenAt returns the ledger's first_seen_at for one of inv's transactions.
func firstSeenAt(t *testing.T, store *invoice.Store, inv *invoice.Invoice, txID string) time.Time {
	t.Helper()
	var at time.Time
	if err := store.Pool().QueryRow(context.Background(), `SELECT first_seen_at FROM invoice_transactions WHERE invoice_id = $1 AND tx_id = $2`, inv.ID, txID).Scan(&at); err != nil {
		t.Fatalf("ledger row for tx_id=%s: %v", txID, err)
	}
	return at
}

// A live event for a payment mined before the deadline arrives after the deadline,
// and the gateway cannot read the payment's date from the wallet at that moment
// (the lookup fails, or recording the wallet's record fails). The payment must not
// be dated "now" and so made late: it is dated by the wallet's record (straight
// away when the event's lookup returned it, otherwise by the next wallet check,
// which expiry waits for), and it settles as paid.
func TestExpiryGate_LiveEventFallbackDoesNotMakeAnOnTimePaymentLate(t *testing.T) {
	lookupFails := func(_ *testing.T, _ *invoice.Store, wallet *fakeWallet) func() {
		wallet.lookupErr = errors.New("rpc error: code = DeadlineExceeded desc = context deadline exceeded")
		return func() { wallet.lookupErr = nil }
	}
	insertFailsOnce := func(t *testing.T, store *invoice.Store, _ *fakeWallet) func() {
		failNextLedgerInsert(t, store)
		return func() {}
	}
	for _, tc := range []struct {
		name string
		// held: expiry is holding the invoice because the wallet was down at
		// the deadline. margin: it is holding it because the deadline is more
		// recent than the check margin, with the wallet healthy throughout.
		// checked: a complete check after the deadline found nothing, so it is
		// not holding it at all.
		state  string
		margin time.Duration
		fail   func(*testing.T, *invoice.Store, *fakeWallet) (restore func())
	}{
		{"lookup fails", "held", 0, lookupFails},
		{"ledger insert fails once", "held", 0, insertFailsOnce},
		{"lookup fails inside the check margin", "margin", 5 * time.Minute, lookupFails},
		{"ledger insert fails once after a complete check", "checked", 0, insertFailsOnce},
	} {
		t.Run(tc.name, func(t *testing.T) {
			wallet := newFakeWallet(100)
			invoiceStore, webhookStore := setupStores(t)
			w := NewWatcher(invoiceStore, webhookStore, &spySender{}, testCallbackURL, nil).
				WithSettleGrace(time.Hour).
				WithConfirmationDepth(10, wallet.tipHeight, wallet.lookup).
				WithExpiryGate(wallet.status, tc.margin, 0, 0)
			ctx := context.Background()
			var inv *invoice.Invoice
			if tc.state == "held" {
				inv = heldOverdueInvoice(t, invoiceStore, w, wallet, "order-fallback-held")
			} else {
				var err error
				if inv, err = invoiceStore.Create(ctx, "order-fallback-"+tc.state, 1000, time.Hour); err != nil {
					t.Fatalf("create invoice: %v", err)
				}
				makeOverdue(t, invoiceStore, inv)
				if _, err := w.Reconcile(ctx, wallet.lookup); err != nil {
					t.Fatalf("Reconcile() error = %v", err)
				}
				if held := w.heldForWallet(invoice.ChainL1, mustInvoice(t, invoiceStore, inv.ID).ExpiresAt); held != (tc.state == "margin") {
					t.Fatalf("heldForWallet = %t in state %q", held, tc.state)
				}
			}
			// The invoice was created an hour before its deadline, which
			// makeOverdue moved to a minute ago, so before the payment below.
			backdateCreatedAt(t, invoiceStore, inv, time.Hour)

			// Mined five minutes ago (four before the deadline), 2 of 10
			// confirmations.
			txn := minedTxn(oneSidedUnconfirmed, 7, 1000, 99)
			txn.Timestamp = uint64(time.Now().Add(-5 * time.Minute).Unix())
			wallet.txns[inv.PaymentID] = []*tari_generated.TransactionInfo{txn}

			restore := tc.fail(t, invoiceStore, wallet)
			w.handleEvent(ctx, inboundEventWithAmount(inv.PaymentID, "One-Sided Unconfirmed", "7", 1000))
			restore()
			if got := mustInvoice(t, invoiceStore, inv.ID); got.Status == invoice.StatusExpired {
				t.Fatalf("status %q right after the event: an on-time payment closed the invoice", got.Status)
			}

			if _, err := w.Reconcile(ctx, wallet.lookup); err != nil {
				t.Fatalf("Reconcile() error = %v", err)
			}
			mustExpire(t, w, 0)
			if got, want := firstSeenAt(t, invoiceStore, inv, "7"), time.Unix(int64(txn.Timestamp), 0); !got.Equal(want) {
				t.Errorf("first_seen_at = %v, want the wallet's date %v", got, want)
			}
			wallet.tip = 120
			if _, err := w.ConfirmDue(ctx, wallet.lookup); err != nil {
				t.Fatalf("ConfirmDue() error = %v", err)
			}
			if got := mustInvoice(t, invoiceStore, inv.ID); got.Status != invoice.StatusConfirmed || got.AmountReceivedUTari != 1000 {
				t.Fatalf("status %q received %d, want confirmed / 1000", got.Status, got.AmountReceivedUTari)
			}
			wantEvents(t, webhookStore, EventPaymentSeen, EventPaymentConfirmed)
		})
	}
}

// The same fallback while the invoice is not held but open past its expires_at
// because an on-time payment is still confirming (the settle grace). A top-up mined
// before expires_at whose live event arrives now, while the wallet lookup fails, must
// not be dated by the event: dated now it would be late for good, the first payment's
// confirmation would end the grace, and the invoice would expire with the top-up
// reported late although both payments were made on time.
func TestExpiryGate_LiveEventFallbackInTheSettleGraceDoesNotMakeAnOnTimeTopUpLate(t *testing.T) {
	wallet := newFakeWallet(100)
	store, w, wantWebhooks := gatedWatcher(t, wallet, 0, 0)
	ctx := context.Background()
	inv, err := store.Create(ctx, "order-grace-top-up", 2000, time.Hour)
	if err != nil {
		t.Fatalf("create invoice: %v", err)
	}
	// Created before either payment below was mined.
	backdateCreatedAt(t, store, inv, time.Hour)
	// A: half the amount, mined ten minutes ago, 6 of 10 confirmations.
	a := minedTxn(oneSidedUnconfirmed, 7, 1000, 95)
	a.Timestamp = uint64(time.Now().Add(-10 * time.Minute).Unix())
	wallet.txns[inv.PaymentID] = []*tari_generated.TransactionInfo{a}
	if _, err := w.Reconcile(ctx, wallet.lookup); err != nil {
		t.Fatalf("Reconcile() error = %v", err)
	}
	// The deadline passed five minutes ago; A keeps the invoice open (grace).
	setExpiresAt(t, store, inv, time.Now().Add(-5*time.Minute))
	if _, err := w.Reconcile(ctx, wallet.lookup); err != nil {
		t.Fatalf("Reconcile() error = %v", err)
	}

	// B: the rest, mined seven minutes ago (before the deadline). Its live event
	// arrives while the wallet lookup fails.
	b := minedTxn(oneSidedUnconfirmed, 8, 1000, 99)
	b.Timestamp = uint64(time.Now().Add(-7 * time.Minute).Unix())
	wallet.txns[inv.PaymentID] = []*tari_generated.TransactionInfo{a, b}
	wallet.lookupErr = errors.New("rpc error: code = DeadlineExceeded desc = context deadline exceeded")
	w.handleEvent(ctx, inboundEventWithAmount(inv.PaymentID, "One-Sided Unconfirmed", "8", 1000))
	wallet.lookupErr = nil

	// A reaches depth; the next wallet check also records B, by its block's date.
	wallet.tip = 105
	if _, err := w.Reconcile(ctx, wallet.lookup); err != nil {
		t.Fatalf("Reconcile() error = %v", err)
	}
	if got, want := firstSeenAt(t, store, inv, "8"), time.Unix(int64(b.Timestamp), 0); !got.Equal(want) {
		t.Errorf("B first_seen_at = %v, want the wallet's date %v", got, want)
	}
	mustExpire(t, w, 0)
	wallet.tip = 120
	if _, err := w.ConfirmDue(ctx, wallet.lookup); err != nil {
		t.Fatalf("ConfirmDue() error = %v", err)
	}
	if got := mustInvoice(t, store, inv.ID); got.Status != invoice.StatusConfirmed || got.AmountReceivedUTari != 2000 {
		t.Fatalf("status %q received %d, want confirmed / 2000 (both payments were mined before the deadline)", got.Status, got.AmountReceivedUTari)
	}
	wantWebhooks(EventPaymentSeen, EventPaymentUnderpaid, EventPaymentConfirmed)
}

// While expiry holds an invoice past its deadline (the wallet is down), the store
// asks for its order again. The held invoice is not closed: a payment made on time
// may still confirm it, so the request must not mint a second invoice and address
// for the order. When the wallet comes back with the on-time payment, the order has
// one invoice, paid.
func TestExpiryGate_HeldInvoiceIsNotBilledAgain(t *testing.T) {
	wallet := newFakeWallet(100)
	store, w, wantWebhooks := gatedWatcher(t, wallet, 0, 0)
	ctx := context.Background()
	held := heldOverdueInvoice(t, store, w, wallet, "order-rebill")
	// heldOverdueInvoice brought the wallet back; it is down again.
	wallet.statusErr = errors.New("connection refused")
	wallet.lookupErr = errors.New("connection refused")
	if _, err := w.Reconcile(ctx, wallet.lookup); err == nil {
		t.Fatalf("Reconcile() with the wallet down: error = nil, want an incomplete pass")
	}
	mustExpire(t, w, 0)

	again, created, err := store.CreateOrGetOn(ctx, invoice.ChainL1, "order-rebill", 1000, time.Hour)
	if !errors.Is(err, invoice.ErrOrderRefOverdue) || created || again == nil || again.ID != held.ID {
		t.Fatalf("CreateOrGetOn() for the held invoice's order = %+v, created %v, err %v; want the held invoice back with ErrOrderRefOverdue, nothing created", again, created, err)
	}

	// The wallet comes back holding the customer's on-time payment.
	wallet.statusErr, wallet.lookupErr = nil, nil
	txn := minedTxn(oneSidedConfirmed, 7, 1000, 90)
	txn.Timestamp = uint64(time.Now().Add(-5 * time.Minute).Unix())
	wallet.txns[held.PaymentID] = []*tari_generated.TransactionInfo{txn}
	if _, err := w.Reconcile(ctx, wallet.lookup); err != nil {
		t.Fatalf("Reconcile() error = %v", err)
	}
	if got := mustInvoice(t, store, held.ID); got.Status != invoice.StatusConfirmed || got.AmountReceivedUTari != 1000 {
		t.Fatalf("held invoice: status %q received %d, want confirmed / 1000", got.Status, got.AmountReceivedUTari)
	}
	var invoices int
	if err := store.Pool().QueryRow(ctx, `SELECT count(*) FROM invoices WHERE order_ref = 'order-rebill'`).Scan(&invoices); err != nil {
		t.Fatalf("count invoices: %v", err)
	}
	if invoices != 1 {
		t.Errorf("the order has %d invoices, want 1: it was billed again while its invoice was held", invoices)
	}
	wantWebhooks(EventPaymentConfirmed)
}

// A rejected transaction says nothing about whether the invoice was paid on time,
// so it must not close an invoice that expiry is holding.
func TestExpiryGate_RejectedEventDoesNotCloseAHeldInvoice(t *testing.T) {
	wallet := newFakeWallet(100)
	store, w, wantWebhooks := gatedWatcher(t, wallet, 0, 0)
	ctx := context.Background()
	inv := heldOverdueInvoice(t, store, w, wallet, "order-rejected-held")

	w.handleEvent(ctx, inboundEventWithAmount(inv.PaymentID, "Rejected", "9", 1000))
	if got := mustInvoice(t, store, inv.ID); got.Status != invoice.StatusPending {
		t.Fatalf("status %q after a rejected event, want pending (still held)", got.Status)
	}

	onTime := minedTxn(oneSidedConfirmed, 7, 1000, 80)
	onTime.Timestamp = uint64(time.Now().Add(-5 * time.Minute).Unix())
	wallet.txns[inv.PaymentID] = []*tari_generated.TransactionInfo{onTime}
	if _, err := w.Reconcile(ctx, wallet.lookup); err != nil {
		t.Fatalf("Reconcile() error = %v", err)
	}
	if got := mustInvoice(t, store, inv.ID); got.Status != invoice.StatusConfirmed {
		t.Fatalf("status %q, want confirmed (paid on time)", got.Status)
	}
	wantWebhooks(EventPaymentConfirmed)
}

// A payment first seen after the deadline does not close an invoice that expiry is
// holding: it is left for a later wallet check, the pass still counts as
// complete, and once the invoice has been decided the payment is recorded and
// reported as late.
func TestExpiryGate_LatePaymentWaitsForTheInvoiceToBeDecided(t *testing.T) {
	wallet := newFakeWallet(100)
	store, w, wantWebhooks := gatedWatcher(t, wallet, 0, 0)
	ctx := context.Background()
	inv := heldOverdueInvoice(t, store, w, wallet, "order-late-held")

	late := minedTxn(oneSidedConfirmed, 8, 1000, 80)
	late.Timestamp = uint64(time.Now().Add(-10 * time.Second).Unix())
	wallet.txns[inv.PaymentID] = []*tari_generated.TransactionInfo{late}
	if _, err := w.Reconcile(ctx, wallet.lookup); err != nil {
		t.Fatalf("Reconcile() error = %v; a payment left for later must not make the pass incomplete", err)
	}
	if got := mustInvoice(t, store, inv.ID); got.Status != invoice.StatusPending || got.AmountReceivedUTari != 0 {
		t.Fatalf("status %q received %d while held, want pending / 0", got.Status, got.AmountReceivedUTari)
	}
	wantWebhooks()

	mustExpire(t, w, 1)
	if _, err := w.ReconcileClosed(ctx, wallet.lookup, time.Now().Add(-24*time.Hour)); err != nil {
		t.Fatalf("ReconcileClosed() error = %v", err)
	}
	if got := mustInvoice(t, store, inv.ID); got.Status != invoice.StatusExpired || got.AmountReceivedUTari != 1000 {
		t.Fatalf("status %q received %d, want expired / 1000", got.Status, got.AmountReceivedUTari)
	}
	wantWebhooks(EventInvoiceExpired, EventPaymentLate)
}

// The wallet's history is applied oldest payment first, whatever order the wallet
// returns it in (its payment-ID query has no ORDER BY). Applied the other way, a
// late payment would close the invoice before an on-time one was recorded, and the
// on-time one would then be reported late.
func TestReconcile_AppliesWalletRecordsOldestFirst(t *testing.T) {
	for _, gate := range []string{"held", "open"} {
		for _, depth := range []string{"at depth", "in flight"} {
			for _, order := range []string{"late first", "on time first"} {
				t.Run(gate+"/"+depth+"/"+order, func(t *testing.T) {
					wallet := newFakeWallet(100)
					store, w, wantWebhooks := gatedWatcher(t, wallet, 0, 0)
					ctx := context.Background()
					var inv *invoice.Invoice
					if gate == "held" {
						inv = heldOverdueInvoice(t, store, w, wallet, "order-oldest-first")
					} else {
						// A complete check after the deadline found nothing; the
						// wallet only finds both payments afterwards.
						var err error
						if inv, err = store.Create(ctx, "order-oldest-first", 1000, time.Hour); err != nil {
							t.Fatalf("create invoice: %v", err)
						}
						makeOverdue(t, store, inv)
						if _, err := w.Reconcile(ctx, wallet.lookup); err != nil {
							t.Fatalf("Reconcile() error = %v", err)
						}
					}
					mined := uint64(90) // 11 confirmations at tip 100
					if depth == "in flight" {
						mined = 99 // 2 confirmations
					}
					onTime := minedTxn(oneSidedConfirmed, 7, 1000, mined)
					onTime.Timestamp = uint64(time.Now().Add(-5 * time.Minute).Unix())
					late := minedTxn(oneSidedConfirmed, 8, 1000, mined)
					late.Timestamp = uint64(time.Now().Add(-10 * time.Second).Unix())
					wallet.txns[inv.PaymentID] = []*tari_generated.TransactionInfo{late, onTime}
					if order == "on time first" {
						wallet.txns[inv.PaymentID] = []*tari_generated.TransactionInfo{onTime, late}
					}

					if _, err := w.Reconcile(ctx, wallet.lookup); err != nil {
						t.Fatalf("Reconcile() error = %v", err)
					}
					got := mustInvoice(t, store, inv.ID)
					if depth == "at depth" {
						if got.Status != invoice.StatusConfirmed || got.AmountReceivedUTari != 2000 {
							t.Fatalf("status %q received %d, want confirmed / 2000 (paid on time, then overpaid)", got.Status, got.AmountReceivedUTari)
						}
						wantWebhooks(EventPaymentConfirmed, EventPaymentOverpaid)
						return
					}
					if got.Status != invoice.StatusSeen {
						t.Fatalf("status %q, want seen (an on-time payment is waiting to confirm)", got.Status)
					}
					wantWebhooks(EventPaymentSeen)
				})
			}
		}
	}
}

// An Ootle output first seen after the deadline is left for a later poll while
// the invoice is held, without making the poll incomplete, and is recorded by the
// first poll after the invoice has been decided.
func TestOotlePoll_LateOutputLeavesAHeldInvoiceOpen(t *testing.T) {
	store, w, wantWebhooks := ootleStores(t)
	w.WithExpiryGate(nil, 0, 0, 0)
	inv := ootleInvoice(t, store, "order-ootle-late-held", 1000)
	makeOverdue(t, store, inv)
	// The first poll since the gateway started has no earlier poll to date from,
	// so the output is dated now: after the deadline.
	wallet := &walletOutputs{outputs: []walletd.UTXO{out("utxo-late", 1000, inv.PaymentID, walletd.OutputUnspent, true)}}
	p := w.NewOotlePoller(wallet.list)

	mustPoll(t, p, 0)
	if got := mustInvoice(t, store, inv.ID); got.Status != invoice.StatusPending {
		t.Fatalf("status %q after the first poll, want pending (held until a complete poll)", got.Status)
	}
	mustExpire(t, w, 1)
	mustPoll(t, p, 1)
	if got := mustInvoice(t, store, inv.ID); got.Status != invoice.StatusExpired || got.AmountReceivedUTari != 1000 {
		t.Fatalf("status %q received %d, want expired / 1000", got.Status, got.AmountReceivedUTari)
	}
	wantWebhooks(EventInvoiceExpired, EventPaymentLate)
}

// An output first seen after the deadline of an invoice expiry is holding is held
// back (errHeldForWallet) and keeps the date the poll that first saw it gave it.
// The poll that counts and releases the invoice moves the date later polls give new
// outputs; the held-back output is recorded with its own, earlier date, not as an
// output that poll has just found.
func TestOotlePoll_HeldBackOutputKeepsTheDateOfThePollThatFirstSawIt(t *testing.T) {
	store, w, wantWebhooks := ootleStores(t)
	const lag = time.Hour
	w.WithExpiryGate(nil, 0, 0, 0).WithOotleListLag(lag)
	inv := ootleInvoice(t, store, "order-ootle-held-back", 1000)
	// The deadline passed more than the list lag before the gateway started.
	setExpiresAt(t, store, inv, time.Now().Add(-2*lag))
	wallet := &walletOutputs{outputs: []walletd.UTXO{out("utxo-1", 1000, inv.PaymentID, walletd.OutputUnspent, true)}}
	p := w.NewOotlePoller(wallet.list)

	mustPoll(t, p, 0) // dated the list lag before this poll, after the deadline: held back
	dated := p.lastComplete.Add(-lag)
	if got := mustInvoice(t, store, inv.ID); got.Status != invoice.StatusPending || got.AmountReceivedUTari != 0 {
		t.Fatalf("status %q received %d after the first poll, want pending / 0 (held)", got.Status, got.AmountReceivedUTari)
	}

	// A poll counts; the invoice expires, and the output is recorded as late.
	answeredFor(p, lag)
	mustPoll(t, p, 0)
	if !p.lastComplete.After(dated.Add(lag)) {
		t.Fatalf("the counted poll did not move the date new outputs get")
	}
	mustExpire(t, w, 1)
	mustPoll(t, p, 1)
	if got := mustInvoice(t, store, inv.ID); got.Status != invoice.StatusExpired || got.AmountReceivedUTari != 1000 {
		t.Fatalf("status %q received %d, want expired / 1000", got.Status, got.AmountReceivedUTari)
	}
	if got := firstSeenAt(t, store, inv, txID("utxo-1")); !got.Equal(dated.Truncate(time.Microsecond)) {
		t.Errorf("first_seen_at = %v, want %v, the date the poll that first saw it gave it", got, dated)
	}
	if len(p.heldBack) != 0 {
		t.Errorf("heldBack = %v after the output was recorded, want empty", p.heldBack)
	}
	wantWebhooks(EventInvoiceExpired, EventPaymentLate)
}

// linesMentioning counts the log lines that mention any of the invoices.
func linesMentioning(logged string, invoices []*invoice.Invoice) int {
	n := 0
	for _, line := range strings.Split(logged, "\n") {
		for _, inv := range invoices {
			if strings.Contains(line, inv.PaymentID) {
				n++
				break
			}
		}
	}
	return n
}

func createInvoices(t *testing.T, store *invoice.Store, n int, prefix string) []*invoice.Invoice {
	t.Helper()
	invoices := make([]*invoice.Invoice, n)
	for i := range invoices {
		inv, err := store.Create(context.Background(), prefix+"-"+uitoa(uint64(i)), 1000, time.Hour)
		if err != nil {
			t.Fatalf("create invoice: %v", err)
		}
		invoices[i] = inv
	}
	return invoices
}

// While the wallet's state cannot be read the pass cannot count, so it stops
// there: one failing call and one summary error, not one lookup and one log line
// per open invoice on every reconnect attempt and every timer tick.
func TestReconcile_StopsWhenTheWalletStateCannotBeRead(t *testing.T) {
	wallet := newFakeWallet(100)
	store, w, _ := gatedWatcher(t, wallet, 0, 0)
	ctx := context.Background()
	invoices := createInvoices(t, store, 3, "order-state-down")
	wallet.statusErr = errors.New("connection refused")
	wallet.lookupErr = errors.New("connection refused")
	logged := captureLog(t)

	n, err := w.Reconcile(ctx, wallet.lookup)
	if err == nil || !strings.Contains(err.Error(), "could not read the wallet's state: connection refused") || !strings.Contains(err.Error(), "3 open layer-1 invoice(s)") {
		t.Fatalf("Reconcile() = %d, %v; want an incomplete pass naming the state failure and the 3 invoices not looked up", n, err)
	}
	if wallet.lookups != 0 {
		t.Errorf("looked up %d payment(s) with the wallet's state unreadable, want 0", wallet.lookups)
	}
	if !w.WalletCheckedAt(invoice.ChainL1).IsZero() {
		t.Errorf("an incomplete pass counted as a wallet check")
	}
	if got := linesMentioning(logged.String(), invoices); got != 0 {
		t.Errorf("%d log line(s) name an invoice, want none:\n%s", got, logged)
	}
}

// When lookups fail one by one, the pass's error carries the count and the first
// failure, and no line is logged per invoice.
func TestReconcile_SummarisesFailedLookups(t *testing.T) {
	wallet := newFakeWallet(100)
	store, w, _ := gatedWatcher(t, wallet, 0, 0)
	ctx := context.Background()
	invoices := createInvoices(t, store, 3, "order-lookups-down")
	wallet.lookupErr = errors.New("deadline exceeded")
	logged := captureLog(t)

	_, err := w.Reconcile(ctx, wallet.lookup)
	if err == nil || !strings.Contains(err.Error(), "3 of 3 invoice(s) could not be checked (first: payment_id ") || !strings.Contains(err.Error(), "deadline exceeded") {
		t.Fatalf("Reconcile() error = %v; want the count and the first failure", err)
	}
	if !w.WalletCheckedAt(invoice.ChainL1).IsZero() {
		t.Errorf("an incomplete pass counted as a wallet check")
	}
	// The gate's own "check incomplete" line quotes the first failure once.
	if got := linesMentioning(logged.String(), invoices); got > 1 {
		t.Errorf("%d log lines name an invoice, want at most 1:\n%s", got, logged)
	}
}

func TestReconcileClosed_StopsWhenTheChainHeightCannotBeRead(t *testing.T) {
	wallet := newFakeWallet(100)
	store, w, _ := gatedWatcher(t, wallet, 0, 0)
	ctx := context.Background()
	invoices := createInvoices(t, store, 3, "order-closed-down")
	for _, inv := range invoices {
		makeOverdue(t, store, inv)
	}
	if _, err := w.Reconcile(ctx, wallet.lookup); err != nil {
		t.Fatalf("Reconcile() error = %v", err)
	}
	mustExpire(t, w, 3)
	wallet.tipErr = errors.New("connection refused")
	wallet.lookupErr = errors.New("connection refused")
	before := wallet.lookups
	logged := captureLog(t)

	n, err := w.ReconcileClosed(ctx, wallet.lookup, time.Now().Add(-24*time.Hour))
	if err == nil || !strings.Contains(err.Error(), "connection refused") || !strings.Contains(err.Error(), "3 recently closed invoice(s)") {
		t.Fatalf("ReconcileClosed() = %d, %v; want the height failure and the 3 invoices not looked up", n, err)
	}
	if wallet.lookups != before {
		t.Errorf("looked up %d payment(s) with the chain height unreadable, want 0", wallet.lookups-before)
	}
	if logged.Len() != 0 {
		t.Errorf("ReconcileClosed logged %q; its error is the one report", logged)
	}

	// The height readable, the lookups failing: one summary with the first.
	wallet.tipErr = nil
	if _, err := w.ReconcileClosed(ctx, wallet.lookup, time.Now().Add(-24*time.Hour)); err == nil || !strings.Contains(err.Error(), "3 of 3 invoice(s) could not be checked (first: payment_id ") {
		t.Fatalf("ReconcileClosed() error = %v; want the count and the first failure", err)
	}
	if got := linesMentioning(logged.String(), invoices); got != 0 {
		t.Errorf("%d log line(s) name an invoice, want none:\n%s", got, logged)
	}
}

// The expiry sweep's "held" line says what held Ootle invoices are waiting for,
// as it does for layer 1: no poll yet, the daemon's recovery window, or a poll far
// enough past the deadline.
func TestWaitingFor_Ootle(t *testing.T) {
	w := (&Watcher{}).WithExpiryGate(nil, time.Minute, 0, 0).WithOotleListLag(2 * time.Minute)
	// With Ootle off, the remedy is configuring it again; cancelling is not
	// offered as an equal alternative (it gives up on payments already made).
	if got := w.waitingFor(invoice.ChainOotle); !strings.Contains(got, "set it again") || strings.Contains(got, "or cancel") || !strings.Contains(got, "gives up on any payment") {
		t.Errorf("with Ootle off: %q", got)
	}
	w.ootleView.polled = true
	if got := w.waitingFor(invoice.ChainOotle); got != "no complete poll of the Ootle wallet daemon yet" {
		t.Errorf("before any poll: %q", got)
	}
	t0 := time.Date(2026, 12, 12, 10, 0, 0, 0, time.UTC)
	w.noteOotlePoll(t0, t0.Add(time.Second), false)
	if got := w.waitingFor(invoice.ChainOotle); !strings.Contains(got, "have not counted since 2026-12-12T10:00:00Z") || !strings.Contains(got, "answered for 2m0s") {
		t.Errorf("in the daemon's recovery window: %q", got)
	}
	w.noteOotlePoll(t0.Add(2*time.Minute), t0.Add(2*time.Minute+time.Second), true)
	if got := w.waitingFor(invoice.ChainOotle); !strings.Contains(got, "a complete poll that started at least 2m0s after the deadline") || !strings.Contains(got, "2026-12-12T10:02:01Z") {
		t.Errorf("after a poll that counted: %q", got)
	}
	if got := w.waitingFor(invoice.ChainL1); got != "no wallet check has run yet" {
		t.Errorf("layer 1 is described by its own view: %q", got)
	}
}
