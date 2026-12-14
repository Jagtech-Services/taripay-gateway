package eventwatcher

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/Jagtech-Services/go-tari-grpc-lib/v3/ootle/walletd"
	"github.com/Jagtech-Services/go-tari-grpc-lib/v3/tari_generated"

	"github.com/Jagtech-Services/taripay-gateway/internal/invoice"
	"github.com/Jagtech-Services/taripay-gateway/internal/webhook"
)

// webhookPayload returns the payload of the one queued webhook for event, failing
// the test if there is not exactly one.
func webhookPayload(t *testing.T, webhookStore *webhook.Store, event string) webhook.Payload {
	t.Helper()
	deliveries, err := webhookStore.ListRecent(context.Background(), 100)
	if err != nil {
		t.Fatalf("ListRecent() error = %v", err)
	}
	var found []webhook.Payload
	for _, d := range deliveries {
		var p webhook.Payload
		if err := json.Unmarshal(d.Payload, &p); err != nil {
			t.Fatalf("unmarshal payload: %v", err)
		}
		if p.Event == event {
			found = append(found, p)
		}
	}
	if len(found) != 1 {
		t.Fatalf("%d %s webhooks queued, want 1", len(found), event)
	}
	return found[0]
}

// mustSnapshot reads an invoice with its unconfirmed total, as GET /invoice does.
func mustSnapshot(t *testing.T, store *invoice.Store, inv *invoice.Invoice) *invoice.Snapshot {
	t.Helper()
	snap, err := store.GetSnapshot(context.Background(), inv.ID)
	if err != nil {
		t.Fatalf("GetSnapshot() error = %v", err)
	}
	return snap
}

// A layer-1 payment first seen after the deadline of an invoice expiry is holding
// is not recorded while the invoice is held (errHeldForWallet). When the sweep then
// expires the invoice, the payment the gateway has already seen must be on the
// invoice when invoice.expired goes out, in the same database transaction: a store
// that reads the expired invoice must see the money and not bill the order again.
// Before, it showed nothing received or seen until the next closed-invoice
// look-back, up to 30 minutes later.
func TestExpiryGate_HeldLatePaymentIsRecordedWithInvoiceExpired(t *testing.T) {
	for _, tc := range []struct {
		name string
		// minedAt is the payment's block at tip 100 with depth 10: 98 is in
		// flight, 80 is at depth.
		minedAt      uint64
		wantSeen     uint64
		wantReceived uint64
		wantEvents   []string
		// liveEvent: the payment arrives as a live event while the invoice is
		// held, and expiry is released without a Reconcile pass reading it again.
		liveEvent bool
	}{
		{"found by a wallet check, in flight", 98, 1000, 0, []string{EventInvoiceExpired}, false},
		{"found by a wallet check, at depth", 80, 0, 1000, []string{EventInvoiceExpired, EventPaymentLate}, false},
		{"live event, in flight", 98, 1000, 0, []string{EventInvoiceExpired}, true},
		{"live event, at depth", 80, 0, 1000, []string{EventInvoiceExpired, EventPaymentLate}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			wallet := newFakeWallet(100)
			invoiceStore, webhookStore := setupStores(t)
			w := NewWatcher(invoiceStore, webhookStore, &spySender{}, testCallbackURL, nil).
				WithSettleGrace(time.Hour).
				WithConfirmationDepth(10, wallet.tipHeight, wallet.lookup).
				WithExpiryGate(wallet.status, 0, 0, 0)
			ctx := context.Background()
			inv := heldOverdueInvoice(t, invoiceStore, w, wallet, "order-held-late")

			status := tari_generated.TransactionStatus_TRANSACTION_STATUS_ONE_SIDED_UNCONFIRMED
			if tc.minedAt <= 91 {
				status = oneSidedConfirmed
			}
			late := minedTxn(status, 12, 1000, tc.minedAt)
			late.Timestamp = uint64(time.Now().Add(-30 * time.Second).Unix()) // after the deadline
			wallet.txns[inv.PaymentID] = []*tari_generated.TransactionInfo{late}

			if tc.liveEvent {
				w.handleEvent(ctx, inboundEventWithAmount(inv.PaymentID, "One-Sided Unconfirmed", "12", 1000))
				if snap := mustSnapshot(t, invoiceStore, inv); snap.Invoice.Status != invoice.StatusPending || snap.AmountSeenUTari != 0 {
					t.Fatalf("after the live event: status %q seen %d, want pending / 0 (held)", snap.Invoice.Status, snap.AmountSeenUTari)
				}
				// A complete check that did not read the payment again releases
				// the invoice.
				w.noteL1Pass(time.Now(), WalletStatus{ScannedHeight: 100, Online: true}, true, "")
			} else {
				if _, err := w.Reconcile(ctx, wallet.lookup); err != nil {
					t.Fatalf("Reconcile() error = %v", err)
				}
				if snap := mustSnapshot(t, invoiceStore, inv); snap.Invoice.Status != invoice.StatusPending || snap.AmountSeenUTari != 0 {
					t.Fatalf("after the releasing pass: status %q seen %d, want pending / 0 (held)", snap.Invoice.Status, snap.AmountSeenUTari)
				}
			}

			mustExpire(t, w, 1)
			snap := mustSnapshot(t, invoiceStore, inv)
			if snap.Invoice.Status != invoice.StatusExpired || snap.AmountSeenUTari != tc.wantSeen || snap.Invoice.AmountReceivedUTari != tc.wantReceived {
				t.Fatalf("after expiry: status %q seen %d received %d, want expired / %d / %d: the store would read nothing received and bill the order again",
					snap.Invoice.Status, snap.AmountSeenUTari, snap.Invoice.AmountReceivedUTari, tc.wantSeen, tc.wantReceived)
			}
			if got := webhookPayload(t, webhookStore, EventInvoiceExpired).AmountReceivedUTari; got != tc.wantReceived {
				t.Errorf("invoice.expired amount_received_utari = %d, want %d", got, tc.wantReceived)
			}
			if got, want := firstSeenAt(t, invoiceStore, inv, "12"), time.Unix(int64(late.Timestamp), 0); !got.Equal(want) {
				t.Errorf("first_seen_at = %v, want the wallet's date %v", got, want)
			}
			wantEvents(t, webhookStore, tc.wantEvents...)
			if n := len(w.held.list(inv.PaymentID)); n != 0 {
				t.Errorf("%d held transaction(s) still remembered after the invoice closed, want 0", n)
			}

			// The order may not be billed again: the store reads money on it.
			// Later wallet checks change nothing.
			if _, err := w.ReconcileClosed(ctx, wallet.lookup, time.Now().Add(-24*time.Hour)); err != nil {
				t.Fatalf("ReconcileClosed() error = %v", err)
			}
			wantEvents(t, webhookStore, tc.wantEvents...)
		})
	}
}

// The same for an Ootle output held back while its invoice was held: it is on the
// invoice when invoice.expired goes out, not only after the next poll.
func TestOotlePoll_HeldOutputIsRecordedWithInvoiceExpired(t *testing.T) {
	store, w, wantWebhooks := ootleStores(t)
	w.WithExpiryGate(nil, 0, 0, 0)
	inv := ootleInvoice(t, store, "order-ootle-held-expired", 1000)
	makeOverdue(t, store, inv)
	wallet := &walletOutputs{outputs: []walletd.UTXO{out("utxo-late", 1000, inv.PaymentID, walletd.OutputUnspent, true)}}
	p := w.NewOotlePoller(wallet.list)

	mustPoll(t, p, 0) // held, and the poll releases the invoice
	mustExpire(t, w, 1)
	if got := mustInvoice(t, store, inv.ID); got.Status != invoice.StatusExpired || got.AmountReceivedUTari != 1000 {
		t.Fatalf("right after expiry: status %q received %d, want expired / 1000", got.Status, got.AmountReceivedUTari)
	}
	wantWebhooks(EventInvoiceExpired, EventPaymentLate)

	// The next poll finds it recorded and reports nothing more.
	mustPoll(t, p, 1)
	wantWebhooks(EventInvoiceExpired, EventPaymentLate)
	if len(p.heldBack) != 0 {
		t.Errorf("heldBack = %v after the output was recorded, want empty", p.heldBack)
	}
}

// Cancelling an invoice whose late payment the gateway has seen but held records
// the payment with the cancel, so the cancelled invoice shows it.
func TestCancel_RecordsAHeldLatePayment(t *testing.T) {
	wallet := newFakeWallet(100)
	store, w, wantWebhooks := gatedWatcher(t, wallet, 0, 0)
	ctx := context.Background()
	inv := heldOverdueInvoice(t, store, w, wallet, "order-held-cancel")
	late := minedTxn(oneSidedUnconfirmed, 12, 1000, 98)
	late.Timestamp = uint64(time.Now().Add(-30 * time.Second).Unix())
	wallet.txns[inv.PaymentID] = []*tari_generated.TransactionInfo{late}
	w.handleEvent(ctx, inboundEventWithAmount(inv.PaymentID, "One-Sided Unconfirmed", "12", 1000))

	if _, err := w.Cancel(ctx, inv.ID); err != nil {
		t.Fatalf("Cancel() error = %v", err)
	}
	if snap := mustSnapshot(t, store, inv); snap.Invoice.Status != invoice.StatusCancelled || snap.AmountSeenUTari != 1000 {
		t.Fatalf("after cancel: status %q seen %d, want cancelled / 1000", snap.Invoice.Status, snap.AmountSeenUTari)
	}
	wantWebhooks(EventInvoiceCancelled)
	if n := len(w.held.list(inv.PaymentID)); n != 0 {
		t.Errorf("%d held transaction(s) still remembered after the cancel, want 0", n)
	}

	// It confirms later: reported as late.
	wallet.tip = 120
	if _, err := w.ConfirmDue(ctx, wallet.lookup); err != nil {
		t.Fatalf("ConfirmDue() error = %v", err)
	}
	wantWebhooks(EventInvoiceCancelled, EventPaymentLate)
}

// A held transaction the ledger can never record must not keep its invoice from
// expiring: the invoice is expired without it, and the log says so.
func TestExpiryGate_HeldTransactionThatCannotBeRecordedDoesNotBlockExpiry(t *testing.T) {
	wallet := newFakeWallet(100)
	store, w, wantWebhooks := gatedWatcher(t, wallet, 0, 0)
	inv := heldOverdueInvoice(t, store, w, wallet, "order-held-unrecordable")
	// Remembered as held, with an amount the ledger refuses.
	w.held.note(inv.PaymentID, heldTx{txID: "13", txStatus: invoice.StatusConfirmed, walletStatus: "One-Sided Confirmed", amount: 1 << 63, observedAt: time.Now()})
	w.noteL1Pass(time.Now(), WalletStatus{ScannedHeight: 100, Online: true}, true, "")

	logged := captureLog(t)
	mustExpire(t, w, 1)
	if got := mustInvoice(t, store, inv.ID); got.Status != invoice.StatusExpired || got.AmountReceivedUTari != 0 {
		t.Fatalf("status %q received %d, want expired / 0", got.Status, got.AmountReceivedUTari)
	}
	wantWebhooks(EventInvoiceExpired)
	if !strings.Contains(logged.String(), "NEEDS MANUAL REVIEW") {
		t.Errorf("log does not flag the transaction that could not be recorded:\n%s", logged)
	}
}

// A late layer-1 payment held for a wallet check as seen, which the next wallet
// check finds rejected but cannot record: what was held for it is dropped all the
// same, so a cancel before the next check does not record it as seen and the
// cancelled invoice shows nothing in flight. The closed-invoice look-back then
// records the refusal.
func TestCancel_DoesNotRecordAHeldPaymentWhoseRefusalFailed(t *testing.T) {
	wallet := newFakeWallet(100)
	store, w, wantWebhooks := gatedWatcher(t, wallet, 0, 0)
	ctx := context.Background()
	inv := heldOverdueInvoice(t, store, w, wallet, "order-held-refusal-failed")
	late := minedTxn(oneSidedUnconfirmed, 12, 1000, 98)
	late.Timestamp = uint64(time.Now().Add(-30 * time.Second).Unix())
	wallet.txns[inv.PaymentID] = []*tari_generated.TransactionInfo{late}
	w.handleEvent(ctx, inboundEventWithAmount(inv.PaymentID, "One-Sided Unconfirmed", "12", 1000))
	if held := w.held.list(inv.PaymentID); len(held) != 1 || held[0].txStatus != invoice.StatusSeen {
		t.Fatalf("held = %+v, want the payment held as seen", held)
	}

	// The wallet now reports it rejected, and recording that fails.
	late.Status = tari_generated.TransactionStatus_TRANSACTION_STATUS_REJECTED
	failNextLedgerInsert(t, store)
	if _, err := w.Reconcile(ctx, wallet.lookup); err == nil || !strings.Contains(err.Error(), "test: transient ledger failure") {
		t.Fatalf("Reconcile() error = %v, want the refusal's failure", err)
	}
	if held := w.held.list(inv.PaymentID); len(held) != 0 {
		t.Errorf("held = %+v, want nothing: the refusal supersedes it", held)
	}
	if _, err := w.Cancel(ctx, inv.ID); err != nil {
		t.Fatalf("Cancel() error = %v", err)
	}
	if snap := mustSnapshot(t, store, inv); snap.Invoice.Status != invoice.StatusCancelled || snap.AmountSeenUTari != 0 {
		t.Errorf("after cancel: status %q seen %d, want cancelled / 0: the cancel recorded the payment as seen", snap.Invoice.Status, snap.AmountSeenUTari)
	}

	if _, err := w.ReconcileClosed(ctx, wallet.lookup, time.Now().Add(-24*time.Hour)); err != nil {
		t.Fatalf("ReconcileClosed() error = %v", err)
	}
	if row := ledgerRowOf(t, store, inv.ID, "12"); row == nil || row.Status != invoice.StatusRejected {
		t.Errorf("ledger row %+v after the look-back, want rejected", row)
	}
	wantWebhooks(EventInvoiceCancelled)
}

// A transient failure recording a held transaction leaves the invoice for the next
// sweep, rather than expiring it without the payment.
func TestExpiryGate_HeldTransactionRecordFailureIsRetried(t *testing.T) {
	wallet := newFakeWallet(100)
	store, w, wantWebhooks := gatedWatcher(t, wallet, 0, 0)
	ctx := context.Background()
	inv := heldOverdueInvoice(t, store, w, wallet, "order-held-retry")
	late := minedTxn(oneSidedUnconfirmed, 12, 1000, 98)
	late.Timestamp = uint64(time.Now().Add(-30 * time.Second).Unix())
	wallet.txns[inv.PaymentID] = []*tari_generated.TransactionInfo{late}
	if _, err := w.Reconcile(ctx, wallet.lookup); err != nil {
		t.Fatalf("Reconcile() error = %v", err)
	}

	failNextLedgerInsert(t, store)
	// The sweep reports the invoice it had to leave in its error.
	if n, err := w.ExpireDue(ctx); n != 0 || err == nil || !strings.Contains(err.Error(), "1 invoice(s) could not be decided and are left for the next sweep (first: invoice "+inv.ID.String()) {
		t.Fatalf("ExpireDue() = %d, %v; want 0 and an error naming the invoice left", n, err)
	}
	if got := mustInvoice(t, store, inv.ID); got.Status != invoice.StatusPending {
		t.Fatalf("status %q after a failed expiry, want pending", got.Status)
	}
	mustExpire(t, w, 1)
	if snap := mustSnapshot(t, store, inv); snap.Invoice.Status != invoice.StatusExpired || snap.AmountSeenUTari != 1000 {
		t.Fatalf("status %q seen %d, want expired / 1000", snap.Invoice.Status, snap.AmountSeenUTari)
	}
	wantWebhooks(EventInvoiceExpired)
}

// A held transaction that is later recorded some other way (here: the invoice is
// paid on time after all, and the late payment is recorded as an overpayment) is
// forgotten.
func TestHeldTransactionsAreForgottenOnceRecorded(t *testing.T) {
	wallet := newFakeWallet(100)
	store, w, _ := gatedWatcher(t, wallet, 0, 0)
	ctx := context.Background()
	inv := heldOverdueInvoice(t, store, w, wallet, "order-held-forget")
	late := minedTxn(oneSidedConfirmed, 12, 1000, 80)
	late.Timestamp = uint64(time.Now().Add(-30 * time.Second).Unix())
	wallet.txns[inv.PaymentID] = []*tari_generated.TransactionInfo{late}
	w.handleEvent(ctx, inboundEventWithAmount(inv.PaymentID, "One-Sided Confirmed", "12", 1000))
	if n := len(w.held.list(inv.PaymentID)); n != 1 {
		t.Fatalf("%d held transaction(s) remembered, want 1", n)
	}

	onTime := minedTxn(oneSidedConfirmed, 11, 1000, 80)
	onTime.Timestamp = uint64(time.Now().Add(-5 * time.Minute).Unix())
	wallet.txns[inv.PaymentID] = []*tari_generated.TransactionInfo{late, onTime}
	if _, err := w.Reconcile(ctx, wallet.lookup); err != nil {
		t.Fatalf("Reconcile() error = %v", err)
	}
	if got := mustInvoice(t, store, inv.ID); got.Status != invoice.StatusConfirmed || got.AmountReceivedUTari != 2000 {
		t.Fatalf("status %q received %d, want confirmed / 2000", got.Status, got.AmountReceivedUTari)
	}
	if n := len(w.held.list(inv.PaymentID)); n != 0 {
		t.Errorf("%d held transaction(s) still remembered, want 0", n)
	}
}

// A late layer-1 payment the wallet reports rejected, on an invoice that expiry
// holds for a wallet check or that the settle grace keeps open, is recorded as
// rejected as soon as the gateway has a date for it, although any other late
// payment is held there: at once when a wallet check finds it, and at the next
// wallet check when a live event, which carries no date, reports it first. It pays
// nothing and changes nothing on the invoice: its status stays, no webhook is
// queued, and nothing stays held for it.
func TestLateRejectedLayer1PaymentIsRecordedOnceDated(t *testing.T) {
	type setup struct {
		store        *invoice.Store
		w            *Watcher
		wallet       *fakeWallet
		inv          *invoice.Invoice
		status       string   // the invoice's status before the rejected payment
		events       []string // the webhooks queued before it
		wantWebhooks func(...string)
	}
	held := func(t *testing.T) setup {
		wallet := newFakeWallet(100)
		store, w, wantWebhooks := gatedWatcher(t, wallet, 0, 0)
		inv := heldOverdueInvoice(t, store, w, wallet, "order-late-rejected-held")
		return setup{store, w, wallet, inv, invoice.StatusPending, nil, wantWebhooks}
	}
	// grace has no expiry gate, so that only the settle grace holds a late
	// payment back.
	grace := func(t *testing.T) setup {
		ctx := context.Background()
		wallet := newFakeWallet(100)
		store, webhookStore := setupStores(t)
		w := NewWatcher(store, webhookStore, &spySender{}, testCallbackURL, nil).
			WithSettleGrace(time.Hour).
			WithConfirmationDepth(10, wallet.tipHeight, wallet.lookup)
		inv, err := store.Create(ctx, "order-late-rejected-grace", 1000, 30*time.Minute)
		if err != nil {
			t.Fatalf("create invoice: %v", err)
		}
		setExpiresAt(t, store, inv, time.Now().Add(-5*time.Minute))
		backdateCreatedAt(t, store, inv, 40*time.Minute)
		inv = mustInvoice(t, store, inv.ID)
		onTime := minedTxn(oneSidedUnconfirmed, 11, 1000, 98) // in flight
		onTime.Timestamp = uint64(inv.ExpiresAt.Add(-2 * time.Minute).Unix())
		wallet.txns[inv.PaymentID] = []*tari_generated.TransactionInfo{onTime}
		if _, err := w.Reconcile(ctx, wallet.lookup); err != nil {
			t.Fatalf("Reconcile() error = %v", err)
		}
		mustExpire(t, w, 0) // the grace keeps it open
		return setup{store, w, wallet, inv, invoice.StatusSeen, []string{EventPaymentSeen}, func(want ...string) {
			t.Helper()
			wantEvents(t, webhookStore, want...)
		}}
	}
	for _, tc := range []struct {
		name      string
		setup     func(t *testing.T) setup
		liveEvent bool
	}{
		{"held for a wallet check, found by a wallet check", held, false},
		{"held for a wallet check, reported by a live event first", held, true},
		{"settle grace, found by a wallet check", grace, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := tc.setup(t)
			ctx := context.Background()
			rejected := inboundCompletedTxn(tari_generated.TransactionStatus_TRANSACTION_STATUS_REJECTED, 12, 1000)
			rejected.Timestamp = uint64(time.Now().Add(-30 * time.Second).Unix()) // after the expires_at
			s.wallet.txns[s.inv.PaymentID] = append(s.wallet.txns[s.inv.PaymentID], rejected)

			if tc.liveEvent {
				s.w.handleEvent(ctx, inboundEventWithAmount(s.inv.PaymentID, "Rejected", "12", 1000))
				if row := ledgerRowOf(t, s.store, s.inv.ID, "12"); row != nil {
					t.Fatalf("ledger row %+v after the live event, want none: the gateway has no date for it yet", row)
				}
				if held := s.w.held.list(s.inv.PaymentID); len(held) != 1 || held[0].txStatus != invoice.StatusRejected {
					t.Fatalf("held = %+v after the live event, want the rejection held for the next wallet check", held)
				}
			}
			if _, err := s.w.Reconcile(ctx, s.wallet.lookup); err != nil {
				t.Fatalf("Reconcile() error = %v", err)
			}

			if row := ledgerRowOf(t, s.store, s.inv.ID, "12"); row == nil || row.Status != invoice.StatusRejected {
				t.Fatalf("ledger row %+v, want rejected at once", row)
			}
			if got := mustInvoice(t, s.store, s.inv.ID); got.Status != s.status || got.AmountReceivedUTari != 0 {
				t.Errorf("Status = %q, received = %d; want %s, 0: a refusal changes nothing on the invoice", got.Status, got.AmountReceivedUTari, s.status)
			}
			if held := s.w.held.list(s.inv.PaymentID); len(held) != 0 {
				t.Errorf("held = %+v, want nothing held for the refused payment", held)
			}
			s.wantWebhooks(s.events...)
		})
	}
}

// What the README warns against: a store cancels a pending invoice before its
// deadline and bills the order again, while a payment the customer has just sent is
// not visible yet (layer 1: not mined and scanned; Ootle: not listed by the daemon
// yet). The payment then lands on the cancelled invoice, reported as payment.late,
// and the replacement invoice is a second bill for the order.
func TestCancel_PaymentSentJustBeforeACancelIsReportedLate(t *testing.T) {
	ctx := context.Background()
	check := func(t *testing.T, store *invoice.Store, cancelled, replacement *invoice.Invoice, wantWebhooks func(...string)) {
		t.Helper()
		if got := mustInvoice(t, store, cancelled.ID); got.Status != invoice.StatusCancelled || got.AmountReceivedUTari != 1000 {
			t.Errorf("cancelled invoice: status %q received %d, want cancelled / 1000", got.Status, got.AmountReceivedUTari)
		}
		if got := mustInvoice(t, store, replacement.ID); got.Status != invoice.StatusPending {
			t.Errorf("replacement invoice: status %q, want pending (a second bill for the order)", got.Status)
		}
		wantWebhooks(EventInvoiceCancelled, EventPaymentLate)
	}

	t.Run("layer 1", func(t *testing.T) {
		wallet := newFakeWallet(100)
		store, w, wantWebhooks := gatedWatcher(t, wallet, 0, 0)
		inv, err := store.Create(ctx, "order-cancel-in-flight", 1000, time.Hour)
		if err != nil {
			t.Fatalf("create invoice: %v", err)
		}
		if _, err := w.Reconcile(ctx, wallet.lookup); err != nil { // nothing visible yet
			t.Fatalf("Reconcile() error = %v", err)
		}
		if _, err := w.Cancel(ctx, inv.ID); err != nil {
			t.Fatalf("Cancel() error = %v", err)
		}
		replacement, created, err := store.CreateOrGetOn(ctx, invoice.ChainL1, "order-cancel-in-flight", 1000, time.Hour)
		if err != nil || !created {
			t.Fatalf("replacement: created %t, error %v", created, err)
		}
		paid := minedTxn(oneSidedConfirmed, 7, 1000, 80)
		paid.Timestamp = uint64(time.Now().Add(-30 * time.Second).Unix()) // before the cancel
		wallet.txns[inv.PaymentID] = []*tari_generated.TransactionInfo{paid}
		if _, err := w.ReconcileClosed(ctx, wallet.lookup, time.Now().Add(-24*time.Hour)); err != nil {
			t.Fatalf("ReconcileClosed() error = %v", err)
		}
		check(t, store, inv, replacement, wantWebhooks)
	})

	t.Run("Ootle", func(t *testing.T) {
		store, w, wantWebhooks := ootleStores(t)
		w.WithExpiryGate(nil, 0, 0, 0)
		inv := ootleInvoice(t, store, "order-cancel-in-flight", 1000)
		wallet := &walletOutputs{}
		p := w.NewOotlePoller(wallet.list)
		mustPoll(t, p, 0) // not listed yet
		if _, err := w.Cancel(ctx, inv.ID); err != nil {
			t.Fatalf("Cancel() error = %v", err)
		}
		replacement := ootleInvoice(t, store, "order-cancel-in-flight", 1000)
		if replacement.ID == inv.ID {
			t.Fatal("no replacement invoice was created")
		}
		wallet.outputs = []walletd.UTXO{out("utxo-1", 1000, inv.PaymentID, walletd.OutputUnspent, true)}
		mustPoll(t, p, 1)
		check(t, store, inv, replacement, wantWebhooks)
	})
}

const heldLateLine = "is left for a later wallet check, which records it once the invoice has been decided"

// heldTxs.note reports news only: a transaction not held before, or one whose
// ledger status, amount or date changed, not one held again unchanged or with
// only a new confirmation count in the wallet's status text.
func TestHeldTxs_NoteReportsNewsOnly(t *testing.T) {
	var h heldTxs
	at := time.Date(2026, 12, 12, 10, 0, 0, 0, time.UTC)
	tx := heldTx{txID: "8", txStatus: invoice.StatusSeen, walletStatus: "Mined Unconfirmed (3 confirmations)", amount: 1000, observedAt: at}
	if !h.note("p", tx) {
		t.Error("a new transaction is not news")
	}
	tx.walletStatus = "Mined Unconfirmed (4 confirmations)"
	if h.note("p", tx) {
		t.Error("the same transaction held again, with one more confirmation, is news")
	}
	undated := tx
	undated.observedAt = time.Time{}
	if h.note("p", undated) {
		t.Error("an undated live event for a dated held transaction is news; it keeps the date")
	}
	if got := h.list("p"); len(got) != 1 || !got[0].observedAt.Equal(at) {
		t.Errorf("held = %+v, want tx 8 dated %v", got, at)
	}
	tx.txStatus = invoice.StatusConfirmed
	if !h.note("p", tx) {
		t.Error("a change of ledger status is not news")
	}
	tx.observedAt = at.Add(-time.Minute)
	if !h.note("p", tx) {
		t.Error("a change of date is not news")
	}
	if !h.note("p", heldTx{txID: "9", txStatus: invoice.StatusSeen, amount: 5}) {
		t.Error("a second transaction on the same payment ID is not news")
	}
	h.forget("p", "8")
	if !h.note("p", tx) {
		t.Error("a transaction held again after it was forgotten is not news")
	}
}

// While the wallet answers but has no base node, no layer-1 check counts and an
// overdue invoice stays held; every Reconcile pass (every two minutes in the
// gateway) reads the late payment in its history again. It is logged once, not
// on every pass.
func TestExpiryGate_HeldLatePaymentIsLoggedOnce(t *testing.T) {
	wallet := newFakeWallet(100)
	store, w, _ := gatedWatcher(t, wallet, 0, 0)
	ctx := context.Background()
	inv := heldOverdueInvoice(t, store, w, wallet, "order-held-logged-once")
	wallet.online = false
	late := minedTxn(oneSidedConfirmed, 8, 1000, 80)
	late.Timestamp = uint64(time.Now().Add(-10 * time.Second).Unix()) // after the deadline
	wallet.txns[inv.PaymentID] = []*tari_generated.TransactionInfo{late}
	logged := captureLog(t)

	for i := 0; i < 5; i++ {
		_, _ = w.Reconcile(ctx, wallet.lookup) // incomplete: the wallet is offline
		if _, err := w.ConfirmDue(ctx, wallet.lookup); err != nil {
			t.Fatalf("ConfirmDue() error = %v", err)
		}
		mustExpire(t, w, 0)
	}
	if n := strings.Count(logged.String(), heldLateLine); n != 1 {
		t.Fatalf("the held late payment was logged %d time(s) over five passes, want 1:\n%s", n, logged)
	}
	if !strings.Contains(logged.String(), "tx_id=8, first seen ") {
		t.Errorf("the line does not name the transaction:\n%s", logged)
	}
	if got := w.held.list(inv.PaymentID); len(got) != 1 || got[0].txID != "8" {
		t.Errorf("held = %+v, want tx 8", got)
	}

	// The wallet is back: the invoice is decided with the payment on it.
	wallet.online = true
	if _, err := w.Reconcile(ctx, wallet.lookup); err != nil {
		t.Fatalf("Reconcile() error = %v", err)
	}
	mustExpire(t, w, 1)
	if got := mustInvoice(t, store, inv.ID); got.Status != invoice.StatusExpired || got.AmountReceivedUTari != 1000 {
		t.Errorf("after release: status %q received %d, want expired / 1000", got.Status, got.AmountReceivedUTari)
	}
	if n := strings.Count(logged.String(), heldLateLine); n != 1 {
		t.Errorf("the held late payment was logged %d time(s) in all, want 1:\n%s", n, logged)
	}
}

// The same on Ootle: right after a restart no poll counts until the daemon has
// answered for the list lag, so an overdue invoice stays held, and every poll
// (every 15 seconds in the gateway) feeds its late output through again. It is
// logged once, and the invoice is expired with the amount once released.
func TestOotlePoll_HeldLateOutputIsLoggedOnce(t *testing.T) {
	store, w, _ := ootleStores(t)
	ctx := context.Background()
	w.WithExpiryGate(nil, DefaultWalletCheckMargin, 0, 0).WithOotleListLag(DefaultOotleListLag)
	inv := ootleInvoice(t, store, "order-ootle-held-logged-once", 1000)
	backdateCreatedAt(t, store, inv, time.Hour)
	setExpiresAt(t, store, inv, time.Now().Add(-5*time.Minute))
	// The earlier run's last counted poll: new outputs are dated by it, after the
	// deadline.
	if err := store.SetLastCountedOotlePoll(ctx, time.Now().Add(-30*time.Second)); err != nil {
		t.Fatalf("SetLastCountedOotlePoll() error = %v", err)
	}
	wallet := &walletOutputs{outputs: []walletd.UTXO{out("utxo-late", 1000, inv.PaymentID, walletd.OutputUnspent, true)}}
	p := w.NewOotlePoller(wallet.list)
	logged := captureLog(t)

	for i := 0; i < 5; i++ {
		mustPoll(t, p, 0)
		mustExpire(t, w, 0)
	}
	if n := strings.Count(logged.String(), heldLateLine); n != 1 {
		t.Fatalf("the held late output was logged %d time(s) over five polls, want 1:\n%s", n, logged)
	}

	answeredFor(p, DefaultOotleListLag)
	mustPoll(t, p, 0) // counts, and releases the invoice
	mustExpire(t, w, 1)
	if got := mustInvoice(t, store, inv.ID); got.Status != invoice.StatusExpired || got.AmountReceivedUTari != 1000 {
		t.Errorf("after release: status %q received %d, want expired / 1000", got.Status, got.AmountReceivedUTari)
	}
}
