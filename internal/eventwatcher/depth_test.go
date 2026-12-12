package eventwatcher

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/Jagtech-Services/go-tari-grpc-lib/v3/tari_generated"

	"github.com/Jagtech-Services/taripay-gateway/internal/invoice"
)

const (
	oneSidedConfirmed   = tari_generated.TransactionStatus_TRANSACTION_STATUS_ONE_SIDED_CONFIRMED
	oneSidedUnconfirmed = tari_generated.TransactionStatus_TRANSACTION_STATUS_ONE_SIDED_UNCONFIRMED
)

// fakeChain stands in for the wallet: a chain height and the transactions it
// holds per payment ID.
type fakeChain struct {
	tip     uint64
	tipErr  error
	txns    map[string][]*tari_generated.TransactionInfo
	lookups int
}

func (c *fakeChain) tipHeight(context.Context) (uint64, error) { return c.tip, c.tipErr }

func (c *fakeChain) lookup(paymentID string) ([]*tari_generated.TransactionInfo, error) {
	c.lookups++
	return c.txns[paymentID], nil
}

func minedTxn(status tari_generated.TransactionStatus, txID, amount, height uint64) *tari_generated.TransactionInfo {
	txn := inboundCompletedTxn(status, txID, amount)
	txn.MinedInBlockHeight = height
	return txn
}

func TestDepthStatus(t *testing.T) {
	w := (&Watcher{}).WithConfirmationDepth(10, func(context.Context) (uint64, error) { return 0, nil }, nil)
	cases := []struct {
		name         string
		walletStatus string
		mined, tip   uint64
		want         string
	}{
		{"wallet confirmed, 1 confirmation", "One-Sided Confirmed", 100, 100, invoice.StatusSeen},
		{"wallet confirmed, 9 confirmations", "Mined Confirmed", 100, 108, invoice.StatusSeen},
		{"wallet confirmed, 10 confirmations", "Mined Confirmed", 100, 109, invoice.StatusConfirmed},
		{"wallet unconfirmed, 10 confirmations", "One-Sided Unconfirmed", 100, 109, invoice.StatusConfirmed},
		{"deep", "One-Sided Confirmed", 100, 5000, invoice.StatusConfirmed},
		{"tip unknown", "One-Sided Confirmed", 100, 0, invoice.StatusSeen},
		{"mined height unknown", "One-Sided Confirmed", 0, 5000, invoice.StatusSeen},
		{"tip behind mined height", "One-Sided Confirmed", 100, 99, invoice.StatusSeen},
		{"not mined", "Broadcast", 0, 5000, invoice.StatusSeen},
		{"rejected", "Rejected", 100, 5000, invoice.StatusRejected},
		{"unknown status", "Something New", 100, 5000, ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, _ := w.depthStatus(tc.walletStatus, tc.mined, tc.tip)
			if got != tc.want {
				t.Errorf("depthStatus(%q, mined %d, tip %d) = %q, want %q", tc.walletStatus, tc.mined, tc.tip, got, tc.want)
			}
		})
	}

	// Without WithConfirmationDepth the wallet's word is taken as-is.
	if got, _ := (&Watcher{}).depthStatus("One-Sided Confirmed", 100, 100); got != invoice.StatusConfirmed {
		t.Errorf("ungated depthStatus = %q, want %q", got, invoice.StatusConfirmed)
	}
	// A depth below 1 is treated as 1.
	one := (&Watcher{}).WithConfirmationDepth(0, func(context.Context) (uint64, error) { return 0, nil }, nil)
	if got, _ := one.depthStatus("One-Sided Unconfirmed", 100, 100); got != invoice.StatusConfirmed {
		t.Errorf("depth 0 → 1: depthStatus = %q, want %q", got, invoice.StatusConfirmed)
	}
}

// A payment the wallet already calls confirmed is held as seen until it reaches
// the gateway's depth, then confirmed by ConfirmDue, with one webhook per step.
func TestDepth_LiveEventHeldThenConfirmedByConfirmDue(t *testing.T) {
	invoiceStore, webhookStore := setupStores(t)
	ctx := context.Background()
	inv, err := invoiceStore.Create(ctx, "order-depth", 1000, time.Hour)
	if err != nil {
		t.Fatalf("create invoice: %v", err)
	}
	chain := &fakeChain{tip: 102, txns: map[string][]*tari_generated.TransactionInfo{
		inv.PaymentID: {minedTxn(oneSidedConfirmed, 7, 1000, 100)},
	}}
	w := NewWatcher(invoiceStore, webhookStore, &spySender{}, testCallbackURL, nil).
		WithConfirmationDepth(10, chain.tipHeight, chain.lookup)

	w.handleEvent(ctx, inboundEventWithAmount(inv.PaymentID, "One-Sided Confirmed", "7", 1000))
	if got := mustInvoice(t, invoiceStore, inv.ID); got.Status != invoice.StatusSeen || got.AmountReceivedUTari != 0 {
		t.Fatalf("after event at 3 confirmations: status %q received %d, want seen / 0", got.Status, got.AmountReceivedUTari)
	}

	// Still short of the depth: repeated passes change nothing and send nothing.
	chain.tip = 108
	for i := 0; i < 2; i++ {
		if n, err := w.ConfirmDue(ctx, chain.lookup); err != nil || n != 1 {
			t.Fatalf("ConfirmDue() = %d, %v, want 1, nil", n, err)
		}
	}
	if got := mustInvoice(t, invoiceStore, inv.ID); got.Status != invoice.StatusSeen {
		t.Fatalf("at 9 confirmations: status %q, want seen", got.Status)
	}
	wantEvents(t, webhookStore, EventPaymentSeen)

	chain.tip = 109
	if _, err := w.ConfirmDue(ctx, chain.lookup); err != nil {
		t.Fatalf("ConfirmDue() error = %v", err)
	}
	got := mustInvoice(t, invoiceStore, inv.ID)
	if got.Status != invoice.StatusConfirmed || got.AmountReceivedUTari != 1000 {
		t.Fatalf("at 10 confirmations: status %q received %d, want confirmed / 1000", got.Status, got.AmountReceivedUTari)
	}
	wantEvents(t, webhookStore, EventPaymentSeen, EventPaymentConfirmed)

	// Nothing is left waiting, so the wallet is not asked again.
	before := chain.lookups
	if n, err := w.ConfirmDue(ctx, chain.lookup); err != nil || n != 0 {
		t.Fatalf("ConfirmDue() after settling = %d, %v, want 0, nil", n, err)
	}
	if chain.lookups != before {
		t.Errorf("ConfirmDue() looked up %d payment(s) with nothing waiting", chain.lookups-before)
	}
}

// A live event for a payment already deep enough confirms at once.
func TestDepth_LiveEventAlreadyDeepConfirmsImmediately(t *testing.T) {
	invoiceStore, webhookStore := setupStores(t)
	ctx := context.Background()
	inv, err := invoiceStore.Create(ctx, "order-deep", 1000, time.Hour)
	if err != nil {
		t.Fatalf("create invoice: %v", err)
	}
	chain := &fakeChain{tip: 500, txns: map[string][]*tari_generated.TransactionInfo{
		inv.PaymentID: {minedTxn(oneSidedConfirmed, 7, 1000, 100)},
	}}
	w := NewWatcher(invoiceStore, webhookStore, &spySender{}, testCallbackURL, nil).
		WithConfirmationDepth(10, chain.tipHeight, chain.lookup)

	w.handleEvent(ctx, inboundEventWithAmount(inv.PaymentID, "One-Sided Confirmed", "7", 1000))
	if got := mustInvoice(t, invoiceStore, inv.ID); got.Status != invoice.StatusConfirmed {
		t.Fatalf("status %q, want confirmed", got.Status)
	}
	wantEvents(t, webhookStore, EventPaymentConfirmed)
}

// If the wallet's records do not include the event's transaction yet, or the
// chain height cannot be read, the payment is still recorded, as seen.
func TestDepth_LiveEventFallsBackToSeen(t *testing.T) {
	invoiceStore, webhookStore := setupStores(t)
	ctx := context.Background()
	inv, err := invoiceStore.Create(ctx, "order-fallback", 1000, time.Hour)
	if err != nil {
		t.Fatalf("create invoice: %v", err)
	}
	chain := &fakeChain{tipErr: errors.New("wallet down"), txns: map[string][]*tari_generated.TransactionInfo{}}
	w := NewWatcher(invoiceStore, webhookStore, &spySender{}, testCallbackURL, nil).
		WithConfirmationDepth(10, chain.tipHeight, chain.lookup)

	w.handleEvent(ctx, inboundEventWithAmount(inv.PaymentID, "One-Sided Confirmed", "7", 1000))
	if got := mustInvoice(t, invoiceStore, inv.ID); got.Status != invoice.StatusSeen || got.AmountReceivedUTari != 0 {
		t.Fatalf("status %q received %d, want seen / 0", got.Status, got.AmountReceivedUTari)
	}

	// The height is unreadable: ConfirmDue reports it and confirms nothing.
	chain.txns[inv.PaymentID] = []*tari_generated.TransactionInfo{minedTxn(oneSidedConfirmed, 7, 1000, 100)}
	if _, err := w.ConfirmDue(ctx, chain.lookup); err == nil {
		t.Fatal("ConfirmDue() error = nil, want the chain-height failure")
	}
	if got := mustInvoice(t, invoiceStore, inv.ID); got.Status != invoice.StatusSeen {
		t.Fatalf("status %q after failed pass, want seen", got.Status)
	}

	chain.tipErr, chain.tip = nil, 200
	if _, err := w.ConfirmDue(ctx, chain.lookup); err != nil {
		t.Fatalf("ConfirmDue() error = %v", err)
	}
	if got := mustInvoice(t, invoiceStore, inv.ID); got.Status != invoice.StatusConfirmed {
		t.Fatalf("status %q, want confirmed", got.Status)
	}
	wantEvents(t, webhookStore, EventPaymentSeen, EventPaymentConfirmed)
}

// A live event whose transaction the wallet's history holds, but with a status the
// gateway cannot record, is still recorded as seen from the event itself, so an
// on-time payment is in the ledger before the invoice's deadline.
func TestDepth_LiveEventFallsBackWhenHistoryRecordUnrecognised(t *testing.T) {
	for _, st := range []tari_generated.TransactionStatus{
		tari_generated.TransactionStatus(999),
		tari_generated.TransactionStatus_TRANSACTION_STATUS_NOT_FOUND,
	} {
		t.Run(st.String(), func(t *testing.T) {
			invoiceStore, webhookStore := setupStores(t)
			ctx := context.Background()
			inv, err := invoiceStore.Create(ctx, "order-unrecognised", 1000, time.Hour)
			if err != nil {
				t.Fatalf("create invoice: %v", err)
			}
			chain := &fakeChain{tip: 100, txns: map[string][]*tari_generated.TransactionInfo{
				inv.PaymentID: {minedTxn(st, 7, 1000, 95)},
			}}
			w := NewWatcher(invoiceStore, webhookStore, &spySender{}, testCallbackURL, nil).
				WithConfirmationDepth(10, chain.tipHeight, chain.lookup)

			w.handleEvent(ctx, inboundEventWithAmount(inv.PaymentID, "Mined Unconfirmed", "7", 1000))
			if got := mustInvoice(t, invoiceStore, inv.ID); got.Status != invoice.StatusSeen {
				t.Fatalf("status %q, want seen (the event must be recorded when its history record is not)", got.Status)
			}
			wantEvents(t, webhookStore, EventPaymentSeen)
		})
	}
}

// Reconcile (startup) applies the depth too, and a wallet that has scanned
// nothing yet (height 0) confirms nothing.
func TestDepth_ReconcileAppliesDepth(t *testing.T) {
	invoiceStore, webhookStore := setupStores(t)
	ctx := context.Background()
	inv, err := invoiceStore.Create(ctx, "order-reconcile", 1000, time.Hour)
	if err != nil {
		t.Fatalf("create invoice: %v", err)
	}
	chain := &fakeChain{tip: 0, txns: map[string][]*tari_generated.TransactionInfo{
		inv.PaymentID: {minedTxn(oneSidedUnconfirmed, 7, 1000, 100)},
	}}
	w := NewWatcher(invoiceStore, webhookStore, &spySender{}, testCallbackURL, nil).
		WithConfirmationDepth(2, chain.tipHeight, chain.lookup)

	for _, step := range []struct {
		tip  uint64
		want string
	}{{0, invoice.StatusSeen}, {100, invoice.StatusSeen}, {101, invoice.StatusConfirmed}} {
		chain.tip = step.tip
		if _, err := w.Reconcile(ctx, chain.lookup); err != nil {
			t.Fatalf("Reconcile() error = %v", err)
		}
		if got := mustInvoice(t, invoiceStore, inv.ID); got.Status != step.want {
			t.Fatalf("tip %d: status %q, want %q", step.tip, got.Status, step.want)
		}
	}
	wantEvents(t, webhookStore, EventPaymentSeen, EventPaymentConfirmed)
}

// A late payment on a closed invoice is not visited by Reconcile; ConfirmDue is
// what confirms it once it is deep enough.
func TestDepth_ConfirmDueSettlesLatePaymentOnClosedInvoice(t *testing.T) {
	invoiceStore, webhookStore := setupStores(t)
	ctx := context.Background()
	inv, err := invoiceStore.Create(ctx, "order-late", 1000, time.Hour)
	if err != nil {
		t.Fatalf("create invoice: %v", err)
	}
	chain := &fakeChain{tip: 100, txns: map[string][]*tari_generated.TransactionInfo{}}
	w := NewWatcher(invoiceStore, webhookStore, &spySender{}, testCallbackURL, nil).
		WithConfirmationDepth(10, chain.tipHeight, chain.lookup)

	makeOverdue(t, invoiceStore, inv)
	if n, err := w.ExpireDue(ctx); err != nil || n != 1 {
		t.Fatalf("ExpireDue() = %d, %v, want 1, nil", n, err)
	}

	txn := minedTxn(oneSidedConfirmed, 7, 1000, 100)
	txn.Timestamp = uint64(time.Now().Unix())
	chain.txns[inv.PaymentID] = []*tari_generated.TransactionInfo{txn}
	w.handleEvent(ctx, inboundEventWithAmount(inv.PaymentID, "One-Sided Confirmed", "7", 1000))
	if got := mustInvoice(t, invoiceStore, inv.ID); got.Status != invoice.StatusExpired || got.AmountReceivedUTari != 0 {
		t.Fatalf("before depth: status %q received %d, want expired / 0", got.Status, got.AmountReceivedUTari)
	}

	chain.tip = 109
	if n, err := w.ConfirmDue(ctx, chain.lookup); err != nil || n != 1 {
		t.Fatalf("ConfirmDue() = %d, %v, want 1, nil", n, err)
	}
	got := mustInvoice(t, invoiceStore, inv.ID)
	if got.Status != invoice.StatusExpired || got.AmountReceivedUTari != 1000 {
		t.Fatalf("after depth: status %q received %d, want expired / 1000", got.Status, got.AmountReceivedUTari)
	}
	wantEvents(t, webhookStore, EventInvoiceExpired, EventPaymentLate)
}

// The recorded wallet status says how far along a held payment is.
func TestDepthStatus_RecordedText(t *testing.T) {
	w := (&Watcher{}).WithConfirmationDepth(10, func(context.Context) (uint64, error) { return 0, nil }, nil)
	if _, text := w.depthStatus("One-Sided Confirmed", 100, 103); !strings.Contains(text, "4 of 10 confirmations") {
		t.Errorf("recorded text = %q, want it to mention 4 of 10 confirmations", text)
	}
}
