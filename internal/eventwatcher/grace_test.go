package eventwatcher

import (
	"context"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/Jagtech-Services/go-tari-grpc-lib/v3/ootle/walletd"
	"github.com/Jagtech-Services/go-tari-grpc-lib/v3/tari_generated"

	"github.com/Jagtech-Services/taripay-gateway/internal/invoice"
)

// The settle grace keeps an invoice open past its expires_at for an on-time
// payment that has not confirmed yet. It is for that payment only: a payment made
// after the expires_at must never count towards the invoice, or a payer could
// keep the grace open with a dust payment made in time (time-locked, it stays
// unconfirmed for the whole grace) and pay the invoice late.

// graceTx is a layer-1 payment in a graceClock scenario.
type graceTx struct {
	txID       uint64
	amount     uint64
	mined      uint64 // block height; block 1000 is mined at the invoice's expires_at
	lockHeight uint64 // 0: none
}

// graceClock drives a production-shaped watcher (gatedWatcher: depth 10, one-hour
// grace, expiry waiting for the wallet) through time with two-minute blocks.
type graceClock struct {
	t      *testing.T
	store  *invoice.Store
	w      *Watcher
	wallet *fakeWallet
	inv    *invoice.Invoice
	txs    []graceTx
	prevT  time.Time
}

func newGraceClock(t *testing.T, amount uint64, txs ...graceTx) (*graceClock, func(...string)) {
	t.Helper()
	wallet := newFakeWallet(1000)
	store, w, wantWebhooks := gatedWatcher(t, wallet, 0, 0)
	inv, err := store.Create(context.Background(), "order-grace", amount, 30*time.Minute)
	if err != nil {
		t.Fatalf("create invoice: %v", err)
	}
	return &graceClock{t: t, store: store, w: w, wallet: wallet, inv: inv, txs: txs}, wantWebhooks
}

// at makes now m minutes after the invoice's expires_at T, by moving the invoice's
// dates and the ledger's first_seen_at back, puts the wallet's tip at block
// 1000 + m/2 with the payments mined by then (each dated by its block), and runs
// the gateway's passes: Reconcile, ConfirmDue, ExpireDue.
func (c *graceClock) at(m int) *invoice.Invoice {
	c.t.Helper()
	ctx := context.Background()
	pool := c.store.Pool()
	T := time.Now().Add(-time.Duration(m) * time.Minute).UTC()
	if _, err := pool.Exec(ctx, `UPDATE invoices SET expires_at = $2::timestamptz, created_at = $2::timestamptz - interval '30 minutes' WHERE id = $1`, c.inv.ID, T); err != nil {
		c.t.Fatalf("move invoice dates: %v", err)
	}
	if !c.prevT.IsZero() {
		if _, err := pool.Exec(ctx, `UPDATE invoice_transactions SET first_seen_at = first_seen_at + make_interval(secs => $2::float8) WHERE invoice_id = $1`, c.inv.ID, T.Sub(c.prevT).Seconds()); err != nil {
			c.t.Fatalf("move ledger dates: %v", err)
		}
	}
	c.prevT = T

	tip := uint64(1000 + m/2)
	c.wallet.tip = tip
	var txns []*tari_generated.TransactionInfo
	for _, p := range c.txs {
		if p.mined > tip {
			continue // a one-sided payment is invisible until it is mined
		}
		txn := minedTxn(tari_generated.TransactionStatus_TRANSACTION_STATUS_ONE_SIDED_CONFIRMED, p.txID, p.amount, p.mined)
		txn.LockHeight = p.lockHeight
		txn.Timestamp = uint64(T.Add(time.Duration(2*(int64(p.mined)-1000)) * time.Minute).Unix())
		txns = append(txns, txn)
	}
	c.wallet.txns[c.inv.PaymentID] = txns

	if _, err := c.w.Reconcile(ctx, c.wallet.lookup); err != nil {
		c.t.Fatalf("T+%dm: Reconcile: %v", m, err)
	}
	if _, err := c.w.ConfirmDue(ctx, c.wallet.lookup); err != nil {
		c.t.Fatalf("T+%dm: ConfirmDue: %v", m, err)
	}
	if _, err := c.w.ExpireDue(ctx); err != nil {
		c.t.Fatalf("T+%dm: ExpireDue: %v", m, err)
	}
	return mustInvoice(c.t, c.store, c.inv.ID)
}

// recorded reports whether the ledger holds txID for the invoice.
func (c *graceClock) recorded(txID uint64) bool {
	c.t.Helper()
	var n int
	if err := c.store.Pool().QueryRow(context.Background(), `SELECT count(*) FROM invoice_transactions WHERE invoice_id = $1 AND tx_id = $2`, c.inv.ID, strconv.FormatUint(txID, 10)).Scan(&n); err != nil {
		c.t.Fatalf("ledger lookup: %v", err)
	}
	return n > 0
}

// A dust payment mined before the deadline and time-locked keeps the grace open;
// the full amount, mined after the deadline, reaches ten confirmations inside the
// grace. It must not confirm the invoice: while the invoice is open it shows the
// dust at most, and the late payment is not even in its ledger; once the grace is
// over (or the dust has confirmed, which ends it) the invoice expires and the
// payment is recorded on it and reported as payment.late.
func TestSettleGrace_LatePaymentDoesNotPayAnInvoiceKeptOpenForAnOnTimeOne(t *testing.T) {
	for _, tc := range []struct {
		name      string
		dustLock  uint64
		fullMined uint64
	}{
		{"dust locked for ever", 1 << 40, 1002},
		// The dust unlocks at block 1015 (T+30m), after the late payment's
		// tenth confirmation (block 1011, T+22m).
		{"dust locked past the late payment's confirmations", 1015, 1002},
		// Ten confirmations at block 1029 (T+58m), still inside the grace.
		{"full amount mined 40 minutes late", 1 << 40, 1020},
	} {
		t.Run(tc.name, func(t *testing.T) {
			logs := captureLog(t)
			c, wantWebhooks := newGraceClock(t, 1_000_000,
				graceTx{txID: 1, amount: 1, mined: 999, lockHeight: tc.dustLock},
				graceTx{txID: 2, amount: 1_000_000, mined: tc.fullMined},
			)
			for _, m := range []int{1, 5, 16, 22, 24, 30, 40, 50, 58, 62} {
				got := c.at(m)
				if got.Status == invoice.StatusConfirmed {
					t.Fatalf("T+%dm: the invoice is confirmed by a payment made after its expires_at", m)
				}
				if isTerminalStatus(got.Status) {
					continue
				}
				if got.AmountReceivedUTari > 1 {
					t.Fatalf("T+%dm: open invoice (%q) shows %d received, want at most the dust", m, got.Status, got.AmountReceivedUTari)
				}
				if c.recorded(2) {
					t.Fatalf("T+%dm: the late payment is in the ledger of the open invoice (%q)", m, got.Status)
				}
			}
			if !strings.Contains(logs.String(), "only for the settle grace period of an on-time payment") {
				t.Errorf("the late payment held during the grace was not logged:\n%s", logs.String())
			}

			got := mustInvoice(t, c.store, c.inv.ID)
			if got.Status != invoice.StatusExpired || got.AmountReceivedUTari < 1_000_000 {
				t.Fatalf("after the grace: status %q received %d, want expired with the late payment recorded", got.Status, got.AmountReceivedUTari)
			}
			if !c.recorded(2) {
				t.Fatalf("after the grace: the late payment is not in the ledger")
			}
			late := webhookPayload(t, c.w.webhookStore, EventPaymentLate)
			if late.TxID != "2" || late.Status != invoice.StatusExpired {
				t.Errorf("payment.late: tx_id %q status %q, want 2 / expired", late.TxID, late.Status)
			}
			if tc.dustLock == 1015 {
				// The dust unlocked (block 1015, T+30m) and confirmed in time.
				wantWebhooks(EventPaymentSeen, EventPaymentUnderpaid, EventInvoiceExpired, EventPaymentLate)
			} else {
				wantWebhooks(EventPaymentSeen, EventInvoiceExpired, EventPaymentLate)
			}
		})
	}
}

// The grace still does its job: an on-time payment that confirms during it
// confirms the invoice. A late payment that confirmed earlier in the grace does
// not count towards that, and is recorded once the invoice has been decided, as an
// overpayment.
func TestSettleGrace_OnTimePaymentConfirmsAndALateOneIsAnOverpayment(t *testing.T) {
	c, wantWebhooks := newGraceClock(t, 1_000_000,
		// On time, locked until block 1012 (T+24m).
		graceTx{txID: 1, amount: 1_000_000, mined: 999, lockHeight: 1012},
		// Late, ten confirmations at block 1010 (T+20m).
		graceTx{txID: 2, amount: 400_000, mined: 1001},
	)
	for _, m := range []int{1, 5, 20, 22} {
		got := c.at(m)
		if got.Status != invoice.StatusSeen || got.AmountReceivedUTari != 0 {
			t.Fatalf("T+%dm: status %q received %d, want seen / 0", m, got.Status, got.AmountReceivedUTari)
		}
		if c.recorded(2) {
			t.Fatalf("T+%dm: the late payment is in the open invoice's ledger", m)
		}
	}
	got := c.at(24)
	if got.Status != invoice.StatusConfirmed || got.AmountReceivedUTari != 1_400_000 {
		t.Fatalf("T+24m: status %q received %d, want confirmed / 1400000", got.Status, got.AmountReceivedUTari)
	}
	confirmed := webhookPayload(t, c.w.webhookStore, EventPaymentConfirmed)
	if confirmed.TxID != "1" || confirmed.AmountReceivedUTari != 1_000_000 {
		t.Errorf("payment.confirmed: tx_id %q received %d, want the on-time payment alone (1 / 1000000)", confirmed.TxID, confirmed.AmountReceivedUTari)
	}
	overpaid := webhookPayload(t, c.w.webhookStore, EventPaymentOverpaid)
	if overpaid.TxID != "2" || overpaid.AmountReceivedUTari != 1_400_000 {
		t.Errorf("payment.overpaid: tx_id %q received %d, want 2 / 1400000", overpaid.TxID, overpaid.AmountReceivedUTari)
	}
	wantWebhooks(EventPaymentSeen, EventPaymentConfirmed, EventPaymentOverpaid)
}

// The same without the expiry gate (the watcher a test or tool builds): the late
// payment is held in memory during the grace and recorded by the sweep that
// expires the invoice.
func TestSettleGrace_LatePaymentIsHeldWithoutTheExpiryGate(t *testing.T) {
	invoiceStore, webhookStore := setupStores(t)
	ctx := context.Background()
	inv, err := invoiceStore.Create(ctx, "order-grace-ungated", 1_000_000, 30*time.Minute)
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	setExpiresAt(t, invoiceStore, inv, time.Now().Add(-5*time.Minute))
	backdateCreatedAt(t, invoiceStore, inv, 40*time.Minute)
	inv = mustInvoice(t, invoiceStore, inv.ID)

	dust := minedTxn(tari_generated.TransactionStatus_TRANSACTION_STATUS_ONE_SIDED_CONFIRMED, 1, 1, 150)
	dust.LockHeight = 1 << 40
	dust.Timestamp = uint64(inv.ExpiresAt.Add(-2 * time.Minute).Unix())
	full := minedTxn(tari_generated.TransactionStatus_TRANSACTION_STATUS_ONE_SIDED_CONFIRMED, 2, 1_000_000, 185)
	full.Timestamp = uint64(inv.ExpiresAt.Add(3 * time.Minute).Unix())
	chain := &fakeChain{tip: 200, txns: map[string][]*tari_generated.TransactionInfo{inv.PaymentID: {dust, full}}}
	w := NewWatcher(invoiceStore, webhookStore, &spySender{}, testCallbackURL, nil).
		WithSettleGrace(time.Hour).
		WithConfirmationDepth(10, chain.tipHeight, chain.lookup)

	logs := captureLog(t)
	for i := 0; i < 3; i++ {
		if _, err := w.Reconcile(ctx, chain.lookup); err != nil {
			t.Fatalf("Reconcile: %v", err)
		}
		mustExpire(t, w, 0)
	}
	if got := mustInvoice(t, invoiceStore, inv.ID); got.Status != invoice.StatusSeen || got.AmountReceivedUTari != 0 {
		t.Fatalf("in the grace: status %q received %d, want seen / 0", got.Status, got.AmountReceivedUTari)
	}
	// Every wallet check meets the held payment again; it is logged once.
	if n := strings.Count(logs.String(), "only for the settle grace period of an on-time payment"); n != 1 {
		t.Errorf("the held late payment was logged %d times over three wallet checks, want once:\n%s", n, logs.String())
	}

	// The grace ends.
	setExpiresAt(t, invoiceStore, inv, time.Now().Add(-61*time.Minute))
	mustExpire(t, w, 1)
	if got := mustInvoice(t, invoiceStore, inv.ID); got.Status != invoice.StatusExpired || got.AmountReceivedUTari != 1_000_000 {
		t.Fatalf("after the grace: status %q received %d, want expired / 1000000", got.Status, got.AmountReceivedUTari)
	}
	wantEvents(t, webhookStore, EventPaymentSeen, EventInvoiceExpired, EventPaymentLate)
}

// On Ootle the same: an output first seen after the deadline is held back while the
// grace keeps the invoice open for an output seen in time, and recorded, as late,
// when the invoice expires.
func TestSettleGrace_LateOotleOutputDoesNotPay(t *testing.T) {
	store, w, wantWebhooks := ootleStores(t)
	w.WithSettleGrace(time.Hour)
	inv := ootleInvoice(t, store, "order-ootle-grace", 1000)
	// Seen in time, not committed yet (synthetic: see
	// TestOotlePoll_PartPaymentThenTopUp).
	wallet := &walletOutputs{outputs: []walletd.UTXO{out("utxo-on-time", 1, inv.PaymentID, walletd.OutputLockedUnconfirmed, false)}}
	p := w.NewOotlePoller(wallet.list)
	mustPoll(t, p, 1)
	makeOverdue(t, store, inv)

	// The full amount arrives after the deadline, inside the grace.
	wallet.outputs = append(wallet.outputs, out("utxo-late", 1000, inv.PaymentID, walletd.OutputUnspent, true))
	mustPoll(t, p, 0)
	mustExpire(t, w, 0)
	if got := mustInvoice(t, store, inv.ID); got.Status != invoice.StatusSeen || got.AmountReceivedUTari != 0 {
		t.Fatalf("in the grace: status %q received %d, want seen / 0", got.Status, got.AmountReceivedUTari)
	}
	if _, ok := p.heldBack[txID("utxo-late")]; !ok {
		t.Errorf("the late output is not held back: %v", p.heldBack)
	}

	// The grace ends: the invoice expires with the late output recorded on it.
	setExpiresAt(t, store, inv, time.Now().Add(-61*time.Minute))
	mustExpire(t, w, 1)
	if got := mustInvoice(t, store, inv.ID); got.Status != invoice.StatusExpired || got.AmountReceivedUTari != 1000 {
		t.Fatalf("after the grace: status %q received %d, want expired / 1000", got.Status, got.AmountReceivedUTari)
	}
	mustPoll(t, p, 1) // recorded already: the ledger keeps it once
	if got := mustInvoice(t, store, inv.ID); got.Status != invoice.StatusExpired || got.AmountReceivedUTari != 1000 {
		t.Fatalf("after the next poll: status %q received %d, want expired / 1000", got.Status, got.AmountReceivedUTari)
	}
	wantWebhooks(EventPaymentSeen, EventInvoiceExpired, EventPaymentLate)
}
