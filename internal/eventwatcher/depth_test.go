package eventwatcher

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/Jagtech-Services/go-tari-grpc-lib/v3/tari_generated"
	"github.com/google/uuid"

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

// A payment whose lookup fails is looked up again on the next pass without
// stopping the others, and is reported once in the pass's error (the number that
// failed and the first failure), not in a log line of its own on every pass: the
// gateway passes that error to the confirmation loop's failure log.
func TestConfirmDue_LookupFailuresAreReturnedNotLoggedOneByOne(t *testing.T) {
	invoiceStore, webhookStore := setupStores(t)
	ctx := context.Background()
	failing, err := invoiceStore.Create(ctx, "order-confirm-lookup-fails", 1000, time.Hour)
	if err != nil {
		t.Fatalf("create invoice: %v", err)
	}
	working, err := invoiceStore.Create(ctx, "order-confirm-lookup-works", 1000, time.Hour)
	if err != nil {
		t.Fatalf("create invoice: %v", err)
	}
	chain := &fakeChain{tip: 102, txns: map[string][]*tari_generated.TransactionInfo{
		failing.PaymentID: {minedTxn(oneSidedConfirmed, 7, 1000, 100)},
		working.PaymentID: {minedTxn(oneSidedConfirmed, 8, 1000, 100)},
	}}
	w := NewWatcher(invoiceStore, webhookStore, &spySender{}, testCallbackURL, nil).
		WithConfirmationDepth(10, chain.tipHeight, chain.lookup)
	w.handleEvent(ctx, inboundEventWithAmount(failing.PaymentID, "One-Sided Confirmed", "7", 1000))
	w.handleEvent(ctx, inboundEventWithAmount(working.PaymentID, "One-Sided Confirmed", "8", 1000))

	logged := captureLog(t)
	chain.tip = 109
	lookup := func(paymentID string) ([]*tari_generated.TransactionInfo, error) {
		if paymentID == failing.PaymentID {
			return nil, errors.New("rpc error: code = DeadlineExceeded desc = context deadline exceeded")
		}
		return chain.lookup(paymentID)
	}
	for i := 0; i < 3; i++ {
		n, err := w.ConfirmDue(ctx, lookup)
		want := "1 of 2 payment(s) waiting for confirmations could not be checked and are looked up again on the next pass (first: payment_id " + failing.PaymentID + ": rpc error: code = DeadlineExceeded"
		if i > 0 {
			want = "1 of 1 payment(s) waiting for confirmations could not be checked" // the other one is confirmed
		}
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("pass %d: ConfirmDue() = %d, %v; want an error containing %q", i+1, n, err, want)
		}
	}
	if got := mustInvoice(t, invoiceStore, working.ID); got.Status != invoice.StatusConfirmed {
		t.Errorf("the other payment's invoice is %q, want confirmed", got.Status)
	}
	if got := mustInvoice(t, invoiceStore, failing.ID); got.Status != invoice.StatusSeen {
		t.Errorf("the failing payment's invoice is %q, want still seen", got.Status)
	}
	if strings.Contains(logged.String(), failing.PaymentID) {
		t.Errorf("the failed lookup was logged by the pass itself:\n%s", logged)
	}
}

// A transaction a pass cannot record is reported in the pass's error, not in an
// "apply transaction" line of its own on every pass; a live event that cannot be
// recorded, which no pass reports, still logs one.
func TestConfirmDue_RecordFailureIsReturnedNotLogged(t *testing.T) {
	invoiceStore, webhookStore := setupStores(t)
	ctx := context.Background()
	inv, err := invoiceStore.Create(ctx, "order-confirm-record-fails", 1000, time.Hour)
	if err != nil {
		t.Fatalf("create invoice: %v", err)
	}
	chain := &fakeChain{tip: 102, txns: map[string][]*tari_generated.TransactionInfo{}}
	w := NewWatcher(invoiceStore, webhookStore, &spySender{}, testCallbackURL, nil).
		WithConfirmationDepth(10, chain.tipHeight, chain.lookup)
	logged := captureLog(t)

	// The live event: the wallet's records do not hold it yet, and recording it
	// from the event fails. Nothing else reports that, so it is logged.
	failNextLedgerInsert(t, invoiceStore)
	w.handleEvent(ctx, inboundEventWithAmount(inv.PaymentID, "One-Sided Confirmed", "7", 1000))
	if n := strings.Count(logged.String(), "apply transaction (payment_id=\""+inv.PaymentID+"\", tx_id=7"); n != 1 {
		t.Fatalf("the live event's failure was logged %d time(s), want 1:\n%s", n, logged)
	}
	w.handleEvent(ctx, inboundEventWithAmount(inv.PaymentID, "One-Sided Confirmed", "7", 1000))
	if got := mustInvoice(t, invoiceStore, inv.ID); got.Status != invoice.StatusSeen {
		t.Fatalf("status %q, want seen", got.Status)
	}

	chain.tip = 109
	chain.txns[inv.PaymentID] = []*tari_generated.TransactionInfo{minedTxn(oneSidedConfirmed, 7, 1000, 100)}
	// failNextLedgerInsert's trigger fails the next insert again.
	if _, err := invoiceStore.Pool().Exec(ctx, `ALTER SEQUENCE test_fail_once_seq RESTART`); err != nil {
		t.Fatalf("restart the failure sequence: %v", err)
	}
	if _, err := w.ConfirmDue(ctx, chain.lookup); err == nil || !strings.Contains(err.Error(), "record tx_id=7: ") || !strings.Contains(err.Error(), "test: transient ledger failure") {
		t.Fatalf("ConfirmDue() error = %v; want the failed record", err)
	}
	if n := strings.Count(logged.String(), "apply transaction"); n != 1 {
		t.Errorf("the pass logged its failure itself (%d apply transaction lines, want the live event's 1):\n%s", n, logged)
	}
	if _, err := w.ConfirmDue(ctx, chain.lookup); err != nil {
		t.Fatalf("ConfirmDue() error = %v", err)
	}
	if got := mustInvoice(t, invoiceStore, inv.ID); got.Status != invoice.StatusConfirmed {
		t.Fatalf("status %q, want confirmed", got.Status)
	}
}

// A new wallet can report no chain height for hours. The wallet checks (every two
// minutes, every 30 minutes, and on every reconnect of the event stream) log that
// once, not on every check, and again only after the wallet has had a height.
func TestWalletChecks_NoChainHeightIsLoggedOnce(t *testing.T) {
	invoiceStore, webhookStore := setupStores(t)
	ctx := context.Background()
	closed, err := invoiceStore.Create(ctx, "order-no-height-closed", 1000, time.Hour)
	if err != nil {
		t.Fatalf("create invoice: %v", err)
	}
	chain := &fakeChain{txns: map[string][]*tari_generated.TransactionInfo{}}
	w := NewWatcher(invoiceStore, webhookStore, &spySender{}, testCallbackURL, nil).
		WithConfirmationDepth(10, chain.tipHeight, chain.lookup)
	if _, err := w.Cancel(ctx, closed.ID); err != nil {
		t.Fatalf("Cancel() error = %v", err)
	}
	if _, err := invoiceStore.Create(ctx, "order-no-height-open", 1000, time.Hour); err != nil {
		t.Fatalf("create invoice: %v", err)
	}
	logged := captureLog(t)
	const line = "the layer-1 wallet reports no chain height yet"
	checks := func() {
		t.Helper()
		for i := 0; i < 3; i++ {
			if _, err := w.Reconcile(ctx, chain.lookup); err != nil {
				t.Fatalf("Reconcile() error = %v", err)
			}
			if n, err := w.ReconcileClosed(ctx, chain.lookup, time.Now().Add(-time.Hour)); err != nil || n != 1 {
				t.Fatalf("ReconcileClosed() = %d, %v; want 1, nil", n, err)
			}
		}
	}

	checks()
	if n := strings.Count(logged.String(), line); n != 1 {
		t.Fatalf("logged %d time(s) over six checks, want 1:\n%s", n, logged)
	}
	chain.tip = 100
	checks()
	chain.tip = 0
	checks()
	if n := strings.Count(logged.String(), line); n != 2 {
		t.Fatalf("logged %d time(s), want 2 (once more after the wallet had a height):\n%s", n, logged)
	}
}

// Layer 1 dates a payment by the wallet's record of it: the block's timestamp (which
// a miner may set before the time it mines the block) or the wallet's clock. Either
// can be before the invoice was created; the ledger dates the payment no earlier
// than that, and it stays on time.
func TestReconcile_PaymentIsNotDatedBeforeItsInvoice(t *testing.T) {
	invoiceStore, webhookStore := setupStores(t)
	ctx := context.Background()
	inv, err := invoiceStore.Create(ctx, "order-l1-dated-before-invoice", 1000, time.Hour)
	if err != nil {
		t.Fatalf("create invoice: %v", err)
	}
	created := mustInvoice(t, invoiceStore, inv.ID).CreatedAt
	txn := minedTxn(oneSidedConfirmed, 7, 1000, 100)
	txn.Timestamp = uint64(created.Add(-5 * time.Minute).Unix())
	chain := &fakeChain{tip: 200, txns: map[string][]*tari_generated.TransactionInfo{inv.PaymentID: {txn}}}
	w := NewWatcher(invoiceStore, webhookStore, &spySender{}, testCallbackURL, nil).
		WithConfirmationDepth(10, chain.tipHeight, chain.lookup)
	if _, err := w.Reconcile(ctx, chain.lookup); err != nil {
		t.Fatalf("Reconcile() error = %v", err)
	}
	if got := firstSeenAt(t, invoiceStore, inv, "7"); !got.Equal(created) {
		t.Errorf("first_seen_at = %v, want the invoice's created_at %v (the wallet dated it %v)", got, created, time.Unix(int64(txn.Timestamp), 0).UTC())
	}
	if got := mustInvoice(t, invoiceStore, inv.ID); got.Status != invoice.StatusConfirmed {
		t.Errorf("status %q, want confirmed", got.Status)
	}
	wantEvents(t, webhookStore, EventPaymentConfirmed)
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

// A live event the gateway cannot record because the database is down is logged
// once, and the line does not promise a retry no check makes: the periodic wallet
// checks take their payment IDs from the database, so they find the transaction
// again only if its invoice is open or recently closed.
func TestGatedEvent_UnrecordedEventDoesNotPromiseARetry(t *testing.T) {
	invoiceStore, webhookStore := setupStores(t)
	ctx := context.Background()
	paymentID := uuid.NewString()
	chain := &fakeChain{tip: 500, txns: map[string][]*tari_generated.TransactionInfo{
		paymentID: {minedTxn(oneSidedUnconfirmed, 3, 1000, 495)},
	}}
	w := NewWatcher(invoiceStore, webhookStore, &spySender{}, testCallbackURL, nil).
		WithConfirmationDepth(10, chain.tipHeight, chain.lookup)
	invoiceStore.Pool().Close() // the database is down
	logged := captureLog(t)

	w.handleEvent(ctx, inboundEventWithAmount(paymentID, "Mined Unconfirmed", "3", 1000))
	const want = "(not recorded: a later wallet check finds it if its payment ID is an open or recently closed invoice's; a payment ID that matches no invoice is not looked at again)"
	if n := strings.Count(logged.String(), "eventwatcher: apply transaction (payment_id="); n != 1 || !strings.Contains(logged.String(), want) {
		t.Errorf("logged %d apply-transaction line(s), want 1 ending %q:\n%s", n, want, logged)
	}
	if strings.Contains(logged.String(), "will retry") {
		t.Errorf("the line promises a retry:\n%s", logged)
	}
}

// A live event while the wallet reports no chain height yet is held as seen, and
// its line reads as the deployment guide quotes it, with "eventwatcher:" once.
func TestGatedEvent_NoChainHeightLineHasOnePrefix(t *testing.T) {
	invoiceStore, webhookStore := setupStores(t)
	ctx := context.Background()
	inv, err := invoiceStore.Create(ctx, "order-no-height", 1000, time.Hour)
	if err != nil {
		t.Fatalf("Create() error = %v", err)
	}
	chain := &fakeChain{tip: 0, txns: map[string][]*tari_generated.TransactionInfo{
		inv.PaymentID: {minedTxn(oneSidedConfirmed, 7, 1000, 100)},
	}}
	w := NewWatcher(invoiceStore, webhookStore, &spySender{}, testCallbackURL, nil).
		WithConfirmationDepth(10, chain.tipHeight, chain.lookup)
	logged := captureLog(t)

	w.handleEvent(ctx, inboundEventWithAmount(inv.PaymentID, "One-Sided Confirmed", "7", 1000))
	if !strings.Contains(logged.String(), " eventwatcher: wallet reports no chain height yet (holding tx_id=7 as seen)\n") {
		t.Errorf("the line is not as the guide quotes it:\n%s", logged)
	}
	if strings.Contains(logged.String(), "eventwatcher: eventwatcher:") {
		t.Errorf("a line repeats its prefix:\n%s", logged)
	}
	if got := mustInvoice(t, invoiceStore, inv.ID); got.AmountReceivedUTari != 0 {
		t.Errorf("received %d with no chain height, want 0 (held as seen)", got.AmountReceivedUTari)
	}
}
