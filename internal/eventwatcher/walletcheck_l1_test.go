package eventwatcher

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/Jagtech-Services/go-tari-grpc-lib/v3/ootle/walletd"
	"github.com/Jagtech-Services/go-tari-grpc-lib/v3/tari_generated"

	"github.com/Jagtech-Services/taripay-gateway/internal/invoice"
)

// Tests of when the layer-1 wallet counts as checked for expiry (walletcheck.go).
// Most drive the gate pass by pass with made-up pass times, so a test can lay out
// hours of wallet behaviour with the gateway's real settings, without waiting and
// without involving the database's clock.

// l1Script feeds Reconcile-pass outcomes to a gate, with pass start times given
// relative to t0.
type l1Script struct {
	t  *testing.T
	w  *Watcher
	t0 time.Time
}

// productionGate is a gate with the gateway's own settings.
func productionGate(t *testing.T) l1Script {
	w := (&Watcher{}).WithExpiryGate(nil, DefaultWalletCheckMargin, DefaultWalletStaleAfter, DefaultWalletRecoveryDelay)
	return l1Script{t: t, w: w, t0: time.Unix(1_800_000_000, 0)}
}

func (s l1Script) at(d time.Duration) time.Time { return s.t0.Add(d) }

// pass notes a pass that started at t0+at, found the wallet online at height and
// had every lookup answered.
func (s l1Script) pass(at time.Duration, height uint64) {
	s.w.noteL1Pass(s.at(at), WalletStatus{ScannedHeight: height, Online: true}, true, "")
}

// fail notes a pass that started at t0+at and could not read the wallet's state.
func (s l1Script) fail(at time.Duration) {
	s.w.noteL1Pass(s.at(at), WalletStatus{}, true, "could not read the wallet's state: connection refused")
}

func (s l1Script) rel(at time.Time) string {
	if at.IsZero() {
		return "never"
	}
	if d := at.Sub(s.t0); d < 0 {
		return "t0" + d.String()
	} else {
		return "t0+" + d.String()
	}
}

func (s l1Script) checkedAt() time.Time { return s.w.WalletCheckedAt(invoice.ChainL1) }

// mustHold fails the test unless an invoice whose deadline is t0+deadline is held.
func (s l1Script) mustHold(step string, deadline time.Duration) {
	s.t.Helper()
	if !s.w.heldForWallet(invoice.ChainL1, s.at(deadline)) {
		s.t.Fatalf("%s: an invoice with deadline %s was released (wallet checked up to %s)", step, s.rel(s.at(deadline)), s.rel(s.checkedAt()))
	}
}

// mustRelease fails the test unless an invoice whose deadline is t0+deadline is
// released.
func (s l1Script) mustRelease(step string, deadline time.Duration) {
	s.t.Helper()
	if s.w.heldForWallet(invoice.ChainL1, s.at(deadline)) {
		s.t.Fatalf("%s: an invoice with deadline %s is still held (wallet checked up to %s)", step, s.rel(s.at(deadline)), s.rel(s.checkedAt()))
	}
}

func (s l1Script) mustBeCheckedUpTo(step string, want time.Duration) {
	s.t.Helper()
	if got := s.checkedAt(); !got.Equal(s.at(want)) {
		s.t.Fatalf("%s: wallet checked up to %s, want %s", step, s.rel(got), s.rel(s.at(want)))
	}
}

// A restart of the gateway must not forget that the wallet is stuck. The wallet
// answers and reports itself online, but its height has not moved since before the
// restart: nothing the gateway sees says that it would find a payment, so nothing
// is released, however long that lasts.
func TestL1Gate_RestartOntoAStuckWalletHoldsExpiry(t *testing.T) {
	s := productionGate(t)
	for at := time.Duration(0); at <= time.Hour; at += 2 * time.Minute {
		s.pass(at, 100)
		s.mustHold(fmt.Sprintf("stuck at block 100, pass at %s", s.rel(s.at(at))), -30*time.Minute)
		s.mustHold(fmt.Sprintf("stuck at block 100, pass at %s", s.rel(s.at(at))), 10*time.Minute)
	}

	// The base node recovers and the wallet follows the chain again. The stuck
	// passes did not count, so the wallet must first look healthy for the
	// recovery delay, then be seen to take in a new block, then be looked at once
	// more.
	s.pass(62*time.Minute, 101)
	s.pass(64*time.Minute, 101)
	s.mustHold("settled, no new block yet", 10*time.Minute)
	s.pass(66*time.Minute, 102)
	s.mustHold("a new block was just seen", 10*time.Minute)
	s.pass(68*time.Minute, 102)
	s.mustRelease("a pass after the new block", 10*time.Minute)
	s.mustBeCheckedUpTo("a pass after the new block", 64*time.Minute)
}

// End to end, with the database: a gateway that restarts while the wallet's base
// node is stuck keeps the invoice open, and the on-time payment the wallet finds
// once its base node recovers pays it.
func TestExpiryGate_RestartOntoAStuckWalletDoesNotMakeAnOnTimePaymentLate(t *testing.T) {
	wallet := newFakeWallet(100)
	store, w, wantWebhooks := gatedWatcher(t, wallet, DefaultWalletStaleAfter, 0)
	ctx := context.Background()
	inv, err := store.Create(ctx, "order-restart-stuck", 1000, time.Hour)
	if err != nil {
		t.Fatalf("create invoice: %v", err)
	}
	deadline := time.Now().Add(-30 * time.Minute)
	setExpiresAt(t, store, inv, deadline)

	for i := 0; i < 3; i++ {
		if _, err := w.Reconcile(ctx, wallet.lookup); err != nil {
			t.Fatalf("Reconcile() error = %v", err)
		}
		mustExpire(t, w, 0)
	}

	// The base node recovers. The payment was mined in block 101, five minutes
	// before the deadline, and is at depth.
	txn := minedTxn(oneSidedConfirmed, 7, 1000, 101)
	txn.Timestamp = uint64(deadline.Add(-5 * time.Minute).Unix())
	wallet.txns[inv.PaymentID] = []*tari_generated.TransactionInfo{txn}
	wallet.tip = 111
	if _, err := w.Reconcile(ctx, wallet.lookup); err != nil {
		t.Fatalf("Reconcile() error = %v", err)
	}
	if got := mustInvoice(t, store, inv.ID); got.Status != invoice.StatusConfirmed || got.AmountReceivedUTari != 1000 {
		t.Fatalf("status %q received %d, want confirmed / 1000 (paid on time)", got.Status, got.AmountReceivedUTari)
	}
	wantWebhooks(EventPaymentConfirmed)
}

// A base node that stalls holds every deadline after its last block, from the
// first minute: a pass that reads the same height as the one before proves
// nothing. When the node catches up, the invoice is released one pass after the
// new blocks were seen, so a pass that read the height while the node was still
// taking them in does not decide it.
func TestL1Gate_BaseNodeStallHoldsEveryLaterDeadline(t *testing.T) {
	s := productionGate(t)
	// Normal running: a block every two minutes, blocks 100 to 115.
	for i := 0; i <= 15; i++ {
		s.pass(time.Duration(i)*2*time.Minute, uint64(100+i))
	}
	s.mustRelease("normal running", 20*time.Minute)

	// The base node stalls; the wallet stays online at block 115. An invoice's
	// deadline falls five minutes into the stall.
	for at := 32 * time.Minute; at <= 48*time.Minute; at += 2 * time.Minute {
		s.pass(at, 115)
		s.mustHold(fmt.Sprintf("stalled, pass at %s", s.rel(s.at(at))), 35*time.Minute)
	}
	// The node catches up on the eight blocks it missed.
	s.pass(50*time.Minute, 123)
	s.mustHold("the new blocks were just seen", 35*time.Minute)
	s.pass(52*time.Minute, 123)
	s.mustRelease("a pass after the new blocks", 35*time.Minute)
	s.mustBeCheckedUpTo("a pass after the new blocks", 48*time.Minute)
}

// A wallet coming back from a long outage scans the blocks it missed. While its
// height climbs much faster than the chain makes blocks it is catching up, and
// its passes do not count: the recovery delay starts only once it moves at the
// chain's pace.
func TestL1Gate_CatchingUpAfterAnOutageDoesNotCount(t *testing.T) {
	s := productionGate(t)
	for i := 0; i <= 5; i++ {
		s.pass(time.Duration(i)*2*time.Minute, uint64(1000+i))
	}
	// The wallet's host is down for three hours; an invoice's deadline falls an
	// hour into that.
	for at := 12 * time.Minute; at < 3*time.Hour; at += 2 * time.Minute {
		s.fail(at)
	}
	s.mustHold("during the outage", time.Hour)

	// Back at the height it had saved, it scans the ninety blocks it missed.
	for i, height := range []uint64{1005, 1030, 1060, 1090, 1095} {
		at := 3*time.Hour + time.Duration(i)*2*time.Minute
		s.pass(at, height)
		s.mustHold(fmt.Sprintf("catching up, at block %d", height), time.Hour)
	}
	s.pass(3*time.Hour+10*time.Minute, 1096)
	s.pass(3*time.Hour+12*time.Minute, 1097)
	s.mustHold("caught up and settled, a new block just seen", time.Hour)
	s.pass(3*time.Hour+14*time.Minute, 1097)
	s.mustRelease("a pass after the new block", time.Hour)
	s.mustBeCheckedUpTo("a pass after the new block", 3*time.Hour+10*time.Minute)
}

// A height that goes down (the wallet rescanning from an older height, or a chain
// reorganisation) is treated like a wallet catching up.
func TestL1Gate_HeightGoingDownDoesNotCount(t *testing.T) {
	s := productionGate(t)
	for i := 0; i <= 10; i++ {
		s.pass(time.Duration(i)*2*time.Minute, uint64(100+i))
	}
	s.mustBeCheckedUpTo("normal running", 16*time.Minute)
	for i, height := range []uint64{90, 91, 92, 93} {
		at := 22*time.Minute + time.Duration(i)*2*time.Minute
		s.pass(at, height)
		s.mustHold(fmt.Sprintf("after the height went down, at block %d", height), 19*time.Minute)
	}
	s.pass(30*time.Minute, 93)
	s.mustRelease("settled again, and a pass after a new block", 19*time.Minute)
	s.mustBeCheckedUpTo("settled again", 26*time.Minute)
}

// catchUpWallet only finds a payment once its scanned height reaches the
// payment's block, the way a wallet finds a one-sided payment by scanning.
type catchUpWallet struct {
	*fakeWallet
	unscanned map[string]*tari_generated.TransactionInfo
}

func (c *catchUpWallet) lookup(paymentID string) ([]*tari_generated.TransactionInfo, error) {
	if txn, ok := c.unscanned[paymentID]; ok && c.tip >= txn.MinedInBlockHeight {
		c.txns[paymentID] = []*tari_generated.TransactionInfo{txn}
	}
	return c.fakeWallet.lookup(paymentID)
}

// End to end, with the database and real Reconcile passes: after an outage the
// wallet scans the blocks it missed, and an invoice whose on-time payment is in a
// block it has not reached yet is not expired.
func TestExpiryGate_WalletCatchingUpDoesNotExpireAnOnTimePayment(t *testing.T) {
	fw := newFakeWallet(1000)
	wallet := &catchUpWallet{fakeWallet: fw, unscanned: map[string]*tari_generated.TransactionInfo{}}
	store, webhookStore := setupStores(t)
	w := NewWatcher(store, webhookStore, &spySender{}, testCallbackURL, nil).
		WithSettleGrace(time.Hour).
		WithConfirmationDepth(10, fw.tipHeight, wallet.lookup).
		WithExpiryGate(fw.status, 0, DefaultWalletStaleAfter, 0)
	ctx := context.Background()

	// Hours ago the gateway saw the wallet follow the chain, then lost it.
	now := time.Now()
	for i := 0; i < 4; i++ {
		w.noteL1Pass(now.Add(-5*time.Hour+time.Duration(i)*2*time.Minute), WalletStatus{ScannedHeight: uint64(990 + i), Online: true}, true, "")
	}
	w.noteL1Pass(now.Add(-4*time.Hour), WalletStatus{}, true, "could not read the wallet's state: connection refused")

	inv, err := store.Create(ctx, "order-catching-up", 1000, time.Hour)
	if err != nil {
		t.Fatalf("create invoice: %v", err)
	}
	deadline := now.Add(-3 * time.Hour)
	setExpiresAt(t, store, inv, deadline)
	txn := minedTxn(oneSidedConfirmed, 7, 1000, 1500)
	txn.Timestamp = uint64(deadline.Add(-10 * time.Minute).Unix())
	wallet.unscanned[inv.PaymentID] = txn

	// The wallet is back at its saved height, then scans towards the tip.
	for _, tip := range []uint64{1000, 1300, 1450} {
		fw.tip = tip
		if _, err := w.Reconcile(ctx, wallet.lookup); err != nil {
			t.Fatalf("Reconcile() at block %d: error = %v", tip, err)
		}
		mustExpire(t, w, 0)
	}
	fw.tip = 1600
	if _, err := w.Reconcile(ctx, wallet.lookup); err != nil {
		t.Fatalf("Reconcile() error = %v", err)
	}
	if got := mustInvoice(t, store, inv.ID); got.Status != invoice.StatusConfirmed || got.AmountReceivedUTari != 1000 {
		t.Fatalf("status %q received %d, want confirmed / 1000 (paid on time)", got.Status, got.AmountReceivedUTari)
	}
	wantEvents(t, webhookStore, EventPaymentConfirmed)
}

// The recovery delay applies at startup and again after every outage, and it
// ends. Nothing counts until the wallet has looked healthy for the delay and has
// then been seen to take in a new block, and been looked at once more.
func TestNoteL1Pass_RecoveryDelayAtStartupAndAfterAnOutage(t *testing.T) {
	s := productionGate(t)
	s.pass(0, 100)
	s.pass(2*time.Minute, 101)
	s.pass(4*time.Minute, 102)
	if !s.checkedAt().IsZero() {
		t.Fatalf("checked up to %s before a pass after the first new block since the recovery delay", s.rel(s.checkedAt()))
	}
	s.pass(6*time.Minute, 102)
	s.mustBeCheckedUpTo("the startup delay is over", 2*time.Minute)

	// An outage: the delay starts again when the wallet is back.
	s.fail(8 * time.Minute)
	s.mustHold("during the outage", 8*time.Minute)
	s.pass(10*time.Minute, 104)
	s.pass(12*time.Minute, 105)
	s.pass(14*time.Minute, 106)
	s.mustBeCheckedUpTo("inside the delay after the outage", 2*time.Minute)
	s.pass(16*time.Minute, 106)
	s.mustBeCheckedUpTo("the delay after the outage is over", 12*time.Minute)
	s.mustRelease("the delay after the outage is over", 8*time.Minute)
}

// The gateway's log tells the operator when layer-1 checks stop counting and why,
// whenever that starts (at startup, inside the settle window, after a pass that
// finished out of order), and when expiry resumes.
func TestL1Gate_LogsWhenChecksStopAndResume(t *testing.T) {
	const incomplete, resumed = "layer-1 wallet check incomplete", "complete again"
	for _, tc := range []struct {
		name                     string
		script                   func(s l1Script)
		wantIncomplete, wantBack int
		wantText                 string
	}{
		{"a quiet startup", func(s l1Script) {
			for i := 0; i <= 5; i++ {
				s.pass(time.Duration(i)*2*time.Minute, uint64(100+i))
			}
		}, 0, 0, ""},
		{"the wallet is down at startup", func(s l1Script) {
			s.fail(0)
			for i := 1; i <= 5; i++ {
				s.pass(time.Duration(i)*2*time.Minute, uint64(100+i))
			}
		}, 1, 1, "connection refused"},
		{"the wallet goes offline inside the settle window", func(s l1Script) {
			s.pass(0, 100)
			s.w.noteL1Pass(s.at(time.Minute), WalletStatus{ScannedHeight: 100, Online: false}, true, "")
			s.w.noteL1Pass(s.at(3*time.Minute), WalletStatus{ScannedHeight: 100, Online: false}, true, "")
			for i := 1; i <= 5; i++ {
				s.pass(3*time.Minute+time.Duration(i)*2*time.Minute, uint64(100+i))
			}
		}, 1, 1, "no working connection to its base node"},
		{"an outage after a pass that finished out of order", func(s l1Script) {
			s.pass(0, 100)
			s.pass(3*time.Minute, 101)
			s.pass(-time.Second, 100) // started first, finished last
			s.fail(5 * time.Minute)
		}, 1, 0, "connection refused"},
		{"an outage in steady running", func(s l1Script) {
			for i := 0; i <= 5; i++ {
				s.pass(time.Duration(i)*2*time.Minute, uint64(100+i))
			}
			s.fail(12 * time.Minute)
			s.fail(14 * time.Minute)
			for i := 0; i <= 5; i++ {
				s.pass(16*time.Minute+time.Duration(i)*2*time.Minute, uint64(106+i))
			}
		}, 1, 1, "connection refused"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			logged := captureLog(t)
			tc.script(productionGate(t))
			got := logged.String()
			if n := strings.Count(got, incomplete); n != tc.wantIncomplete {
				t.Errorf("%d %q line(s), want %d:\n%s", n, incomplete, tc.wantIncomplete, got)
			}
			if n := strings.Count(got, resumed); n != tc.wantBack {
				t.Errorf("%d %q line(s), want %d:\n%s", n, resumed, tc.wantBack, got)
			}
			if tc.wantText != "" && !strings.Contains(got, tc.wantText) {
				t.Errorf("log does not say why (%q):\n%s", tc.wantText, got)
			}
		})
	}
}

// A wallet check counts from when it started: a pass that was already running
// when the deadline (plus the margin) passed may have looked the invoice up before
// a payment made just before the deadline reached the wallet. The margin here is
// an hour, so the deadline is an hour in the past when the sweep runs and the
// database's clock need not agree with this process's for the invoice to be due.
func TestExpiryGate_PassThatStartedBeforeTheDeadlineDoesNotCount(t *testing.T) {
	const margin = time.Hour
	wallet := newFakeWallet(100)
	store, webhookStore := setupStores(t)
	w := NewWatcher(store, webhookStore, &spySender{}, testCallbackURL, nil).
		WithSettleGrace(time.Hour).
		WithConfirmationDepth(10, wallet.tipHeight, wallet.lookup).
		WithExpiryGate(wallet.status, margin, 0, 0)
	ctx := context.Background()
	inv, err := store.Create(ctx, "order-gate-midpass", 1000, time.Hour)
	if err != nil {
		t.Fatalf("create invoice: %v", err)
	}
	duringPass := func(paymentID string) ([]*tari_generated.TransactionInfo, error) {
		time.Sleep(5 * time.Millisecond)
		setExpiresAt(t, store, inv, time.Now().Add(-margin))
		time.Sleep(5 * time.Millisecond)
		return wallet.lookup(paymentID)
	}
	if _, err := w.Reconcile(ctx, duringPass); err != nil {
		t.Fatalf("Reconcile() error = %v", err)
	}
	mustExpire(t, w, 0)
	if got := mustInvoice(t, store, inv.ID); got.Status != invoice.StatusPending {
		t.Fatalf("status %q, want pending", got.Status)
	}

	// A pass that starts after the deadline and the margin releases it.
	if _, err := w.Reconcile(ctx, wallet.lookup); err != nil {
		t.Fatalf("Reconcile() error = %v", err)
	}
	mustExpire(t, w, 1)
	wantEvents(t, webhookStore, EventInvoiceExpired)
}

func TestExpiryGate_OotlePollThatStartedBeforeTheDeadlineDoesNotCount(t *testing.T) {
	const margin = time.Hour
	store, w, wantWebhooks := ootleStores(t)
	w.WithExpiryGate(nil, margin, 0, 0)
	inv := ootleInvoice(t, store, "order-ootle-midpoll", 1000)
	first := true
	p := w.NewOotlePoller(func(context.Context, func(*walletd.UTXO) bool) ([]walletd.UTXO, error) {
		if first {
			first = false
			time.Sleep(5 * time.Millisecond)
			setExpiresAt(t, store, inv, time.Now().Add(-margin))
			time.Sleep(5 * time.Millisecond)
		}
		return nil, nil
	})
	mustPoll(t, p, 0)
	mustExpire(t, w, 0)

	mustPoll(t, p, 0)
	mustExpire(t, w, 1)
	wantWebhooks(EventInvoiceExpired)
}

// The margin: a check must start at least the margin after the deadline.
func TestHeldForWallet_WaitsTheMargin(t *testing.T) {
	deadline := time.Unix(1_800_000_000, 0)
	healthy := func(height uint64) WalletStatus { return WalletStatus{ScannedHeight: height, Online: true} }

	t.Run("layer 1, without height checks", func(t *testing.T) {
		w := (&Watcher{}).WithExpiryGate(nil, time.Minute, 0, 0)
		w.noteL1Pass(deadline.Add(30*time.Second), healthy(100), true, "")
		if !w.heldForWallet(invoice.ChainL1, deadline) {
			t.Fatalf("a check 30s after the deadline released the invoice; the 1-minute margin must hold it")
		}
		w.noteL1Pass(deadline.Add(61*time.Second), healthy(100), true, "")
		if w.heldForWallet(invoice.ChainL1, deadline) {
			t.Fatalf("a check 61s after the deadline still holds the invoice")
		}
	})
	t.Run("layer 1, with height checks", func(t *testing.T) {
		w := (&Watcher{}).WithExpiryGate(nil, time.Minute, 20*time.Minute, 0)
		w.noteL1Pass(deadline.Add(-90*time.Second), healthy(99), true, "")
		w.noteL1Pass(deadline.Add(30*time.Second), healthy(100), true, "")
		w.noteL1Pass(deadline.Add(150*time.Second), healthy(101), true, "")
		w.noteL1Pass(deadline.Add(270*time.Second), healthy(101), true, "")
		if !w.heldForWallet(invoice.ChainL1, deadline) {
			t.Fatalf("checked up to %v, 30s after the deadline, released the invoice; the 1-minute margin must hold it", w.WalletCheckedAt(invoice.ChainL1).Sub(deadline))
		}
		w.noteL1Pass(deadline.Add(390*time.Second), healthy(102), true, "")
		w.noteL1Pass(deadline.Add(510*time.Second), healthy(102), true, "")
		if w.heldForWallet(invoice.ChainL1, deadline) {
			t.Fatalf("checked up to %v after the deadline, still held", w.WalletCheckedAt(invoice.ChainL1).Sub(deadline))
		}
	})
	t.Run("ootle", func(t *testing.T) {
		w := (&Watcher{}).WithExpiryGate(nil, time.Minute, 0, 0)
		w.ootleView.polled = true
		w.noteOotlePoll(deadline.Add(30*time.Second), deadline.Add(31*time.Second), true)
		if !w.heldForWallet(invoice.ChainOotle, deadline) {
			t.Fatalf("an Ootle poll 30s after the deadline released the invoice")
		}
		w.noteOotlePoll(deadline.Add(61*time.Second), deadline.Add(62*time.Second), true)
		if w.heldForWallet(invoice.ChainOotle, deadline) {
			t.Fatalf("an Ootle poll 61s after the deadline still holds the invoice")
		}
	})
}

// End to end: a Reconcile pass that starts inside the margin does not release an
// overdue invoice; one well past it does. The margin is an hour and the deadlines
// are half an hour and two hours in the past, so the database's clock need not
// agree with this process's.
func TestExpiryGate_ReconcileInsideTheMarginDoesNotRelease(t *testing.T) {
	wallet := newFakeWallet(100)
	store, webhookStore := setupStores(t)
	w := NewWatcher(store, webhookStore, &spySender{}, testCallbackURL, nil).
		WithSettleGrace(time.Hour).
		WithConfirmationDepth(10, wallet.tipHeight, wallet.lookup).
		WithExpiryGate(wallet.status, time.Hour, 0, 0)
	ctx := context.Background()
	inv, err := store.Create(ctx, "order-gate-margin", 1000, time.Hour)
	if err != nil {
		t.Fatalf("create invoice: %v", err)
	}
	setExpiresAt(t, store, inv, time.Now().Add(-30*time.Minute))
	if _, err := w.Reconcile(ctx, wallet.lookup); err != nil {
		t.Fatalf("Reconcile() error = %v", err)
	}
	mustExpire(t, w, 0)
	if got := mustInvoice(t, store, inv.ID); got.Status != invoice.StatusPending {
		t.Fatalf("status %q after a check inside the margin, want pending", got.Status)
	}
	setExpiresAt(t, store, inv, time.Now().Add(-2*time.Hour))
	mustExpire(t, w, 1)
	wantEvents(t, webhookStore, EventInvoiceExpired)
}

// The gate measures wallet checks against the invoice's deadline, which is the
// settle-grace deadline while an on-time payment is still confirming, not its
// expires_at: a check made during the grace does not release it.
func TestExpiryGate_UsesTheSettleGraceDeadline(t *testing.T) {
	wallet := newFakeWallet(100)
	store, webhookStore := setupStores(t)
	w := NewWatcher(store, webhookStore, &spySender{}, testCallbackURL, nil).
		WithSettleGrace(30*time.Minute).
		WithConfirmationDepth(10, wallet.tipHeight, wallet.lookup).
		WithExpiryGate(wallet.status, 0, 0, 0)
	ctx := context.Background()
	inv, err := store.Create(ctx, "order-gate-grace", 1000, time.Hour)
	if err != nil {
		t.Fatalf("create invoice: %v", err)
	}
	// Six of ten confirmations. A live event, not a Reconcile pass, so no wallet
	// check is recorded.
	wallet.txns[inv.PaymentID] = []*tari_generated.TransactionInfo{minedTxn(oneSidedUnconfirmed, 7, 1000, 95)}
	w.handleEvent(ctx, inboundEventWithAmount(inv.PaymentID, "One-Sided Unconfirmed", "7", 1000))
	if got := mustInvoice(t, store, inv.ID); got.Status != invoice.StatusSeen {
		t.Fatalf("status %q, want seen", got.Status)
	}
	// expires_at two hours ago and the payment seen before it: the deadline is
	// the end of the grace, an hour and a half ago.
	expires := time.Now().Add(-2 * time.Hour)
	setExpiresAt(t, store, inv, expires)
	if _, err := store.Pool().Exec(ctx, `UPDATE invoice_transactions SET first_seen_at = $2 WHERE invoice_id = $1`, inv.ID, expires.Add(-10*time.Minute)); err != nil {
		t.Fatalf("backdate first_seen_at: %v", err)
	}

	// A complete check during the grace, after expires_at: then nothing more.
	w.noteL1Pass(expires.Add(15*time.Minute), WalletStatus{ScannedHeight: 100, Online: true}, true, "")
	mustExpire(t, w, 0)
	if got := mustInvoice(t, store, inv.ID); got.Status != invoice.StatusSeen {
		t.Fatalf("status %q, want seen (held for a wallet check after the grace deadline)", got.Status)
	}

	// A complete check after the grace deadline releases it.
	w.noteL1Pass(expires.Add(45*time.Minute), WalletStatus{ScannedHeight: 100, Online: true}, true, "")
	mustExpire(t, w, 1)
	wantEvents(t, webhookStore, EventPaymentSeen, EventInvoiceExpired)
}

// A test network whose blocks come much faster than the target (Esmeralda's are
// often under a minute apart) is not taken for a wallet catching up, and a burst
// that is only delays expiry for a few minutes: nothing is held for ever.
func TestL1Gate_FastTestnetBlocksDoNotHoldForEver(t *testing.T) {
	s := productionGate(t)
	height := uint64(5000)
	for at := time.Duration(0); at <= 20*time.Minute; at += 2 * time.Minute {
		height += 5 // two and a half blocks a minute
		s.pass(at, height)
	}
	s.mustRelease("five blocks every pass", 10*time.Minute)

	// A burst of 15 blocks in one pass counts as catching up; expiry resumes
	// once the wallet has moved at a normal pace for the recovery delay.
	s.pass(22*time.Minute, height+15)
	s.mustBeCheckedUpTo("a burst of blocks", 16*time.Minute)
	height += 15
	for at := 24 * time.Minute; at <= 32*time.Minute; at += 2 * time.Minute {
		height += 3
		s.pass(at, height)
	}
	s.mustRelease("after the burst", 25*time.Minute)
}

// The log names a problem again when its kind changes (an outage that ends with
// the wallet catching up), not every time its text does.
func TestL1Gate_LogsAChangeOfProblemOnce(t *testing.T) {
	logged := captureLog(t)
	s := productionGate(t)
	for i := 0; i <= 5; i++ {
		s.pass(time.Duration(i)*2*time.Minute, uint64(100+i))
	}
	s.fail(12 * time.Minute)
	s.fail(14 * time.Minute)
	s.pass(60*time.Minute, 150)
	s.pass(62*time.Minute, 180)
	s.pass(64*time.Minute, 128)
	got := logged.String()
	for _, want := range []struct {
		text string
		n    int
	}{
		{"layer-1 wallet check incomplete: could not read the wallet's state", 1},
		{"still incomplete, now because the wallet is catching up", 1},
		{"still incomplete, now because the wallet's scanned height went down from block 180 to 128", 1},
		{"complete again", 0},
	} {
		if n := strings.Count(got, want.text); n != want.n {
			t.Errorf("%d line(s) containing %q, want %d:\n%s", n, want.text, want.n, got)
		}
	}
}

// Passes overlap (a reconnect's catch-up and the periodic check). A healthy pass
// that started before one already noted tells nothing new and changes nothing;
// one that failed still ends the run of healthy passes.
func TestNoteL1Pass_OverlappingPasses(t *testing.T) {
	s := productionGate(t)
	for i := 0; i <= 5; i++ {
		s.pass(time.Duration(i)*2*time.Minute, uint64(100+i))
	}
	before := s.checkedAt()
	// Started before the last pass noted, read an older height: ignored, and
	// not taken for the height going down.
	s.pass(10*time.Minute-time.Second, 104)
	s.pass(12*time.Minute, 106)
	if !s.checkedAt().After(before) {
		t.Fatalf("an out-of-order healthy pass stopped checks counting (checked up to %s)", s.rel(s.checkedAt()))
	}
	// Started before the last pass noted, and failed: the run ends.
	s.fail(12*time.Minute - time.Second)
	s.pass(14*time.Minute, 107)
	s.pass(16*time.Minute, 108)
	s.mustBeCheckedUpTo("inside the delay after a failed pass", 8*time.Minute)
}

// GET /health fails once no layer-1 check has counted for twice the stuck-height
// limit, counted from the last one that did or from the gateway's first pass, and
// says why.
func TestL1CheckOverdue(t *testing.T) {
	t.Run("off", func(t *testing.T) {
		if err := (&Watcher{}).L1CheckOverdue(time.Now()); err != nil {
			t.Fatalf("gate off: %v", err)
		}
		w := (&Watcher{}).WithExpiryGate(nil, time.Minute, 0, 0)
		w.noteL1Pass(time.Now().Add(-48*time.Hour), WalletStatus{ScannedHeight: 1, Online: true}, true, "boom")
		if err := w.L1CheckOverdue(time.Now()); err != nil {
			t.Fatalf("height checks off: %v", err)
		}
	})
	t.Run("restart onto a stuck wallet", func(t *testing.T) {
		s := productionGate(t)
		if err := s.w.L1CheckOverdue(s.at(time.Hour)); err != nil {
			t.Fatalf("before any pass: %v", err)
		}
		for at := time.Duration(0); at <= 50*time.Minute; at += 2 * time.Minute {
			s.pass(at, 100)
		}
		if err := s.w.L1CheckOverdue(s.at(40 * time.Minute)); err != nil {
			t.Fatalf("40 minutes after start: %v", err)
		}
		err := s.w.L1CheckOverdue(s.at(41 * time.Minute))
		if err == nil || !strings.Contains(err.Error(), "none since the gateway started") || !strings.Contains(err.Error(), "stuck") {
			t.Fatalf("41 minutes after start: %v; want an error saying no check has counted and the wallet is stuck", err)
		}
	})
	t.Run("a stall in steady running", func(t *testing.T) {
		s := productionGate(t)
		for i := 0; i <= 10; i++ {
			s.pass(time.Duration(i)*2*time.Minute, uint64(100+i))
		}
		// The base node stalls at block 110, seen first at 20m. The last pass to
		// count is the one at 22m, which confirms that rise.
		for at := 22 * time.Minute; at <= 70*time.Minute; at += 2 * time.Minute {
			s.pass(at, 110)
		}
		if err := s.w.L1CheckOverdue(s.at(62 * time.Minute)); err != nil {
			t.Fatalf("40 minutes after the last check counted: %v", err)
		}
		err := s.w.L1CheckOverdue(s.at(63 * time.Minute))
		if err == nil || !strings.Contains(err.Error(), "stayed at block 110") {
			t.Fatalf("41 minutes after the last check counted: %v; want an error naming the stuck height", err)
		}
		// New blocks: once a check counts again, health recovers.
		for i, at := 0, 72*time.Minute; at <= 80*time.Minute; i, at = i+1, at+2*time.Minute {
			s.pass(at, uint64(111+i))
		}
		if err := s.w.L1CheckOverdue(s.at(81 * time.Minute)); err != nil {
			t.Fatalf("after the wallet moved again: %v", err)
		}
	})
}

// GET /health logs a failure again when its kind changes, not when only its text
// does (the text carries ages and heights that change on every probe). So the
// errors L1CheckOverdue and OotlePollHealth return are HealthErrors whose Kind
// stays the same while the reason does, and changes when it does.
// GET /health fails on a healthy chain in two ways, as walletCheckOverdueFactor's
// comment says: a single gap of about 36 minutes, or a quiet spell long enough to
// be called stuck followed by a second long gap, together about 40 minutes. The
// block that ends a stuck spell does not count: the gateway waits for the recovery
// delay and then for another block. Two gaps of the same total whose first is under
// the stuck limit do not fail it. (Counting the age from the block that ends a stuck
// spell would hide a chain that only makes a block every 25 minutes: see
// TestL1CheckOverdue_BlocksSlowerThanTheStuckLimitFailHealth.)
func TestL1CheckOverdue_AStuckSpellThenALongGapFailsHealth(t *testing.T) {
	for _, tc := range []struct {
		name                string
		firstGap, secondGap time.Duration
		wantFail            bool
	}{
		{"18m then 18m", 18 * time.Minute, 18 * time.Minute, false},
		{"22m then 18m", 22 * time.Minute, 18 * time.Minute, false},
		{"24m (stuck) then 18m", 24 * time.Minute, 18 * time.Minute, true},
		{"26m (stuck) then 18m", 26 * time.Minute, 18 * time.Minute, true},
		{"26m (stuck) then 6m", 26 * time.Minute, 6 * time.Minute, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := productionGate(t)
			captureLog(t)
			// Passes every two minutes on the even minute; blocks scanned on the
			// odd minute: 1m to 9m, then the two gaps, then every two minutes.
			var blocks []time.Duration
			for m := time.Minute; m <= 9*time.Minute; m += 2 * time.Minute {
				blocks = append(blocks, m)
			}
			b1 := 9*time.Minute + tc.firstGap
			b2 := b1 + tc.secondGap
			blocks = append(blocks, b1, b2)
			for b := b2 + 2*time.Minute; b < 2*time.Hour; b += 2 * time.Minute {
				blocks = append(blocks, b)
			}
			height := func(at time.Duration) uint64 {
				n := uint64(100)
				for _, b := range blocks {
					if b <= at {
						n++
					}
				}
				return n
			}
			var failed error
			for at := time.Duration(0); at <= 100*time.Minute; at += 2 * time.Minute {
				s.pass(at, height(at))
				for probe := at; probe < at+2*time.Minute; probe += 15 * time.Second {
					if err := s.w.L1CheckOverdue(s.at(probe)); err != nil && failed == nil {
						failed = err
					}
				}
			}
			if (failed != nil) != tc.wantFail {
				t.Fatalf("GET /health failure: %v; want a failure: %t", failed, tc.wantFail)
			}
		})
	}
}

// A chain (or base node) that makes a block only every 25 minutes: every gap is
// called stuck and the block that ends it never counts, so no check counts and
// invoices are held. GET /health must say so rather than reset its clock at each
// block.
func TestL1CheckOverdue_BlocksSlowerThanTheStuckLimitFailHealth(t *testing.T) {
	s := productionGate(t)
	captureLog(t)
	for at := time.Duration(0); at <= 3*time.Hour; at += 2 * time.Minute {
		s.pass(at, 100+uint64((at+time.Minute)/(25*time.Minute)))
	}
	if !s.checkedAt().IsZero() {
		t.Fatalf("a check counted (up to %s) with a block every 25 minutes", s.rel(s.checkedAt()))
	}
	if err := s.w.L1CheckOverdue(s.at(3 * time.Hour)); err == nil {
		t.Fatal("GET /health does not fail although no check has counted for three hours")
	}
}

func TestHealthErrors_KindSaysWhatIsWrongNotForHowLong(t *testing.T) {
	kind := func(t *testing.T, err error) string {
		t.Helper()
		var he *HealthError
		if !errors.As(err, &he) || he.Kind == "" {
			t.Fatalf("error %v is not a HealthError with a kind", err)
		}
		return he.Kind
	}
	t.Run("layer 1", func(t *testing.T) {
		s := productionGate(t)
		for at := time.Duration(0); at <= 50*time.Minute; at += 2 * time.Minute {
			s.pass(at, 100)
		}
		stuck41, stuck45 := s.w.L1CheckOverdue(s.at(41*time.Minute)), s.w.L1CheckOverdue(s.at(45*time.Minute))
		if stuck41.Error() == stuck45.Error() || kind(t, stuck41) != kind(t, stuck45) {
			t.Errorf("stuck, four minutes apart: %q (%s) and %q (%s); want new text, same kind", stuck41, kind(t, stuck41), stuck45, kind(t, stuck45))
		}
		s.pass(52*time.Minute, 200) // 100 blocks in two minutes
		catchingUp := s.w.L1CheckOverdue(s.at(53 * time.Minute))
		if kind(t, catchingUp) == kind(t, stuck45) {
			t.Errorf("stuck, then catching up: both of kind %q", kind(t, catchingUp))
		}
		s.pass(54*time.Minute, 201)
		settling := s.w.L1CheckOverdue(s.at(55 * time.Minute))
		if kind(t, settling) == kind(t, catchingUp) {
			t.Errorf("catching up, then settling: both of kind %q", kind(t, settling))
		}
	})
	t.Run("ootle", func(t *testing.T) {
		const staleAfter, lag = time.Minute, 2 * time.Minute
		w := (&Watcher{}).WithOotleListLag(lag)
		t0 := time.Unix(1_800_000_000, 0)
		none := w.OotlePollHealth(t0, staleAfter)
		w.noteOotlePoll(t0, t0, true)
		stale1, stale2 := w.OotlePollHealth(t0.Add(2*time.Minute), staleAfter), w.OotlePollHealth(t0.Add(3*time.Minute), staleAfter)
		if stale1.Error() == stale2.Error() || kind(t, stale1) != kind(t, stale2) {
			t.Errorf("stale, a minute apart: %q (%s) and %q (%s); want new text, same kind", stale1, kind(t, stale1), stale2, kind(t, stale2))
		}
		if kind(t, none) == kind(t, stale1) {
			t.Errorf("no poll yet, then stale: both of kind %q", kind(t, none))
		}
		// Polls complete again but do not count for longer than staleAfter plus
		// the list lag.
		w.noteOotlePoll(t0.Add(4*time.Minute), t0.Add(4*time.Minute), false)
		w.noteOotlePoll(t0.Add(8*time.Minute), t0.Add(8*time.Minute), false)
		uncounted := w.OotlePollHealth(t0.Add(8*time.Minute), staleAfter)
		if kind(t, uncounted) == kind(t, stale2) {
			t.Errorf("stale, then not counting: both of kind %q (%v)", kind(t, uncounted), uncounted)
		}
	})
}

// Step 3 confirms a rise only with a pass that started at least the margin after
// the pass that saw it, so a wallet still taking in a run of blocks has time to
// finish. A reconnect's catch-up pass runs at any moment relative to the periodic
// check: one seconds after the rise must not confirm it.
func TestL1Gate_APassSoonAfterTheRiseDoesNotConfirmIt(t *testing.T) {
	s := productionGate(t)
	s.pass(0, 100)
	s.pass(2*time.Minute, 101)
	s.pass(4*time.Minute, 102) // the rise from the pass at 2m, seen at 4m
	s.pass(4*time.Minute+10*time.Second, 102)
	if !s.checkedAt().IsZero() {
		t.Fatalf("a catch-up pass 10s after the rise confirmed it: checked up to %s", s.rel(s.checkedAt()))
	}
	s.pass(5*time.Minute-time.Second, 102)
	if !s.checkedAt().IsZero() {
		t.Fatalf("a pass just short of the margin after the rise confirmed it: checked up to %s", s.rel(s.checkedAt()))
	}
	s.pass(5*time.Minute, 102)
	s.mustBeCheckedUpTo("a pass the margin after the rise", 2*time.Minute)
}

// How far the wallet's height may rise between two passes before it counts as
// catching up grows with the time between them: one block per block target, plus
// the slack (README: "more than 10 blocks faster than one every two minutes").
func TestL1Gate_CatchUpAllowanceGrowsWithTheGap(t *testing.T) {
	for _, tc := range []struct {
		name   string
		gap    time.Duration
		blocks uint64
		want   bool // catching up
	}{
		{"11 blocks in one 2-minute gap", 2 * time.Minute, 11, false},
		{"12 blocks in one 2-minute gap", 2 * time.Minute, 12, true},
		{"20 blocks in a 20-minute gap", 20 * time.Minute, 20, false},
		{"21 blocks in a 20-minute gap", 20 * time.Minute, 21, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := productionGate(t)
			captureLog(t)
			s.pass(0, 100)
			s.pass(2*time.Minute, 101)
			s.pass(2*time.Minute+tc.gap, 101+tc.blocks)
			s.w.l1View.mu.Lock()
			kind := s.w.l1View.problemKind
			s.w.l1View.mu.Unlock()
			if got := kind == problemCatchingUp; got != tc.want {
				t.Errorf("catching up = %v (problem kind %q), want %v", got, kind, tc.want)
			}
		})
	}
}

// With the gateway's own Ootle values (15-second polls, so a stale limit of 105s,
// less than the 2-minute list lag), an ordinary restart of the daemon must not fail
// health while polls wait out the list lag before they count; polls that keep not
// counting for longer than the stale limit plus the list lag must.
func TestOotlePollHealth_AnOrdinaryDaemonRestartIsHealthy(t *testing.T) {
	const staleAfter = 105 * time.Second // cmd/gateway's ootleStaleAfter(15s)
	w := (&Watcher{}).WithOotleListLag(DefaultOotleListLag)
	t0 := time.Unix(1_800_000_000, 0)
	w.noteOotlePoll(t0, t0.Add(time.Second), true)
	restart := t0.Add(time.Minute) // a failed poll at t0+15s..t0+45s, then answers again
	poll := func(until time.Duration) {
		for d := time.Duration(0); d <= until; d += 15 * time.Second {
			at := restart.Add(d)
			w.noteOotlePoll(at, at.Add(time.Second), false)
		}
	}
	poll(DefaultOotleListLag - 15*time.Second)
	if err := w.OotlePollHealth(restart.Add(110*time.Second), staleAfter); err != nil {
		t.Fatalf("health 110s into an ordinary recovery = %v, want nil", err)
	}
	// The daemon keeps failing just before the list lag is up, so no poll counts.
	poll(staleAfter + DefaultOotleListLag + 15*time.Second)
	if err := w.OotlePollHealth(restart.Add(staleAfter+DefaultOotleListLag-time.Second), staleAfter); err != nil {
		t.Errorf("health just short of the stale limit plus the list lag = %v, want nil", err)
	}
	if err := w.OotlePollHealth(restart.Add(staleAfter+DefaultOotleListLag+time.Second), staleAfter); err == nil {
		t.Errorf("health just past the stale limit plus the list lag = nil, want an error")
	}
}
