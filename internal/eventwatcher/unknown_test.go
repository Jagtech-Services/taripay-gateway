package eventwatcher

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/Jagtech-Services/go-tari-grpc-lib/v3/ootle/walletd"
	"github.com/Jagtech-Services/go-tari-grpc-lib/v3/tari_generated"
	"github.com/google/uuid"

	"github.com/Jagtech-Services/taripay-gateway/internal/invoice"
)

const unknownLine = "eventwatcher: no invoice found for "

// A pass that meets many unknown payment IDs names every one of them, each with
// the transaction and amount it was seen with, on lines of a bounded size. An ID
// already logged is not logged again, and a chain's IDs wait for that chain's
// pass.
func TestUnknownPayments_EveryIDNamedOncePerRun(t *testing.T) {
	logged := captureLog(t)
	u := unknownPayments{perLine: 5}
	ids := make([]string, 12)
	for i := range ids {
		ids[i] = fmt.Sprintf("00000000-0000-4000-8000-%012d", i)
		u.note(invoice.ChainL1, ids[i], fmt.Sprint(100+i), fmt.Sprint(1000+i))
	}
	u.note(invoice.ChainL1, ids[0], "999", "5") // a second payment to the same ID
	u.note(invoice.ChainOotle, "00000000-0000-4000-8000-ffffffffffff", "utxo-1", "7")
	u.flush(invoice.ChainL1)

	lines := logLinesOf(logged.String())
	if len(lines) != 3 {
		t.Fatalf("logged %d line(s) for 12 IDs at 5 a line, want 3:\n%s", len(lines), logged)
	}
	for i, part := range []string{"(1-5 of 12)", "(6-10 of 12)", "(11-12 of 12)"} {
		want := unknownLine + "12 payment ID(s) seen on l1 for the first time since the gateway started " + part + ": "
		if !strings.Contains(lines[i], want) {
			t.Errorf("line %d does not contain %q:\n%s", i+1, want, lines[i])
		}
		// Each line explains itself, so a search for one ID finds the reason.
		for _, want := range []string{
			"payment IDs of the form this gateway issues for invoices, but no invoice in this database has them",
			"expected after a database restore",
			"each payment ID is logged once per run of the gateway",
		} {
			if !strings.Contains(lines[i], want) {
				t.Errorf("line %d does not contain %q:\n%s", i+1, want, lines[i])
			}
		}
		if strings.Contains(lines[i], "Normal for") {
			t.Errorf("line %d calls these payments normal:\n%s", i+1, lines[i])
		}
	}
	for i, id := range ids {
		named := "payment_id=" + id + fmt.Sprintf(" (tx_id=%d, amount_utari=%d)", 100+i, 1000+i)
		if n := strings.Count(logged.String(), "payment_id="+id); n != 1 {
			t.Errorf("%s named %d time(s), want 1", id, n)
		} else if !strings.Contains(lines[i/5], named) {
			t.Errorf("line %d does not name %q:\n%s", i/5+1, named, lines[i/5])
		}
	}
	if strings.Contains(logged.String(), "ffffffffffff") {
		t.Errorf("an l1 pass named another chain's ID:\n%s", logged)
	}

	// Seen again: nothing new to log.
	for _, id := range ids {
		u.note(invoice.ChainL1, id, "1", "1")
	}
	u.flush(invoice.ChainL1)
	if n := len(logLinesOf(logged.String())); n != 3 {
		t.Fatalf("IDs already logged were logged again:\n%s", logged)
	}

	// The Ootle ID waited for an Ootle pass, and names the output. One line is
	// enough for it, so it gives no part.
	u.flush(invoice.ChainOotle)
	lines = logLinesOf(logged.String())
	if len(lines) != 4 || !strings.Contains(lines[3], "1 payment ID(s) seen on ootle for the first time since the gateway started: ") || !strings.Contains(lines[3], "(output=utxo-1, value=7).") {
		t.Fatalf("Ootle line: %q", lines)
	}
	u.flush(invoice.ChainOotle)
	if n := len(logLinesOf(logged.String())); n != 4 {
		t.Fatalf("an empty pass logged a line:\n%s", logged)
	}
}

// At the default bound, a pass that meets no more than unknownPaymentsPerLine IDs
// names them all on one line.
func TestUnknownPayments_DefaultBoundFitsOnOneLine(t *testing.T) {
	logged := captureLog(t)
	var u unknownPayments
	for i := 0; i < unknownPaymentsPerLine; i++ {
		u.note(invoice.ChainL1, fmt.Sprintf("00000000-0000-4000-8000-%012d", i), fmt.Sprint(i), "1")
	}
	u.flush(invoice.ChainL1)
	lines := logLinesOf(logged.String())
	if len(lines) != 1 || strings.Count(lines[0], "payment_id=") != unknownPaymentsPerLine || strings.Contains(lines[0], fmt.Sprintf(" of %d)", unknownPaymentsPerLine)) {
		t.Fatalf("%d IDs logged %q; want one line naming them all", unknownPaymentsPerLine, lines)
	}
}

// The set of IDs already logged is bounded: past the bound the oldest is
// forgotten, and logged again if it is seen again.
func TestUnknownPayments_RemembersABoundedNumber(t *testing.T) {
	logged := captureLog(t)
	u := unknownPayments{max: 3}
	for _, id := range []string{"a", "b", "c", "d"} {
		u.note(invoice.ChainL1, id, "1", "1")
	}
	u.flush(invoice.ChainL1)
	if len(u.logged) != 3 || len(u.ring) != 3 {
		t.Fatalf("remembers %d IDs in a ring of %d, want 3 and 3", len(u.logged), len(u.ring))
	}
	u.note(invoice.ChainL1, "d", "1", "1") // still remembered
	u.note(invoice.ChainL1, "a", "1", "1") // forgotten: logged again, forgetting b
	u.note(invoice.ChainL1, "b", "1", "1") // forgotten too, forgetting c
	u.flush(invoice.ChainL1)
	lines := logLinesOf(logged.String())
	if len(lines) != 2 || !strings.Contains(lines[1], "2 payment ID(s)") || !strings.Contains(lines[1], "payment_id=a ") || !strings.Contains(lines[1], "payment_id=b ") {
		t.Fatalf("lines %q; want a second line naming a and b only", lines)
	}
	if len(u.logged) != 3 {
		t.Errorf("remembers %d IDs, want 3", len(u.logged))
	}
	for _, id := range []string{"d", "a", "b"} {
		if _, ok := u.logged[id]; !ok {
			t.Errorf("%s is not remembered; remembered: %v", id, u.logged)
		}
	}
}

// Observed on the Esmeralda rig: a gateway started on a restored database in
// front of an Ootle wallet with history logged a line for every output whose
// payment ID was not in the database, at every start. A poll now logs them
// together, every one named, and a later pass in the same run (here a new poller,
// which feeds every output through again) logs none.
func TestOotlePoll_UnknownPaymentIDsAreSummarised(t *testing.T) {
	store, w, wantWebhooks := ootleStores(t)
	inv := ootleInvoice(t, store, "order-ootle-known", 1000)
	wallet := &walletOutputs{}
	var lost []string
	for i := 0; i < 11; i++ {
		lost = append(lost, uuid.NewString())
		wallet.outputs = append(wallet.outputs, out(fmt.Sprintf("utxo-old-%d", i), 500, lost[i], walletd.OutputUnspent, true))
	}
	wallet.outputs = append(wallet.outputs, out("utxo-paid", 1000, inv.PaymentID, walletd.OutputUnspent, true))
	logged := captureLog(t)

	// Only the known invoice's output is fed through the ledger.
	mustPoll(t, w.NewOotlePoller(wallet.list), 1)
	mustPoll(t, w.NewOotlePoller(wallet.list), 1)
	if n := strings.Count(logged.String(), unknownLine); n != 1 {
		t.Fatalf("%d unknown-payment line(s) over two passes, want 1:\n%s", n, logged)
	}
	if !strings.Contains(logged.String(), unknownLine+"11 payment ID(s) seen on ootle") {
		t.Errorf("the line does not give the count:\n%s", logged)
	}
	for i, id := range lost {
		if named := fmt.Sprintf("payment_id=%s (output=%s, value=500)", id, txID(fmt.Sprintf("utxo-old-%d", i))); strings.Count(logged.String(), named) != 1 {
			t.Errorf("%q is not named once:\n%s", named, logged)
		}
	}
	if got := mustInvoice(t, store, inv.ID); got.Status != invoice.StatusConfirmed {
		t.Errorf("the known invoice is %q, want confirmed", got.Status)
	}
	wantWebhooks(EventPaymentConfirmed)
}

// After a database restore, the payments to invoices the restore lost are exactly
// what the operator needs to find: every one is named in the log, once, however
// many there are, over several polls of one run and when their outputs change
// state; a lost payment that arrives later is named when it does.
func TestOotlePoll_RestoreNamesEveryLostPaymentOnce(t *testing.T) {
	store, w, _ := ootleStores(t)
	inv := ootleInvoice(t, store, "order-ootle-kept", 1000)
	wallet := &walletOutputs{}
	const lostCount = 30
	lost := make([]string, lostCount)
	for i := range lost {
		lost[i] = uuid.NewString()
		wallet.outputs = append(wallet.outputs, out(fmt.Sprintf("lost-%02d", i), uint64(500+i), lost[i], walletd.OutputLockedUnconfirmed, false))
	}
	wallet.outputs = append(wallet.outputs, out("kept", 1000, inv.PaymentID, walletd.OutputLockedUnconfirmed, false))
	logged := captureLog(t)

	poller := w.NewOotlePoller(wallet.list)
	mustPoll(t, poller, 1) // the lost payments are not fed through the ledger
	mustPoll(t, poller, 0)
	mustPoll(t, poller, 0)
	// The outputs reach the chain, and one more lost payment arrives.
	for i := range wallet.outputs {
		wallet.outputs[i].Status, wallet.outputs[i].IsOnChain = walletd.OutputUnspent, true
	}
	late := uuid.NewString()
	wallet.outputs = append(wallet.outputs, out("lost-late", 700, late, walletd.OutputUnspent, true))
	mustPoll(t, poller, 1)
	mustPoll(t, poller, 0)
	mustPoll(t, poller, 0)

	for i, id := range lost {
		if n := strings.Count(logged.String(), "payment_id="+id); n != 1 {
			t.Errorf("lost payment %d (%s) named %d time(s), want 1", i, id, n)
		}
	}
	if n := strings.Count(logged.String(), "payment_id="+late+" (output="+txID("lost-late")+", value=700)"); n != 1 {
		t.Errorf("the lost payment that arrived later is named %d time(s), want 1:\n%s", n, logged)
	}
	if strings.Contains(logged.String(), "payment_id="+inv.PaymentID) {
		t.Errorf("the payment to an invoice in the database was logged as unknown:\n%s", logged)
	}
	if strings.Contains(logged.String(), "Normal for") {
		t.Errorf("the log calls these payments normal:\n%s", logged)
	}
	// 30 on the first poll at 20 a line: two lines, then one for the late one.
	if n := strings.Count(logged.String(), unknownLine); n != 3 {
		t.Errorf("%d unknown-payment line(s), want 3:\n%s", n, logged)
	}
	for _, part := range []string{"(1-20 of 30)", "(21-30 of 30)"} {
		if !strings.Contains(logged.String(), unknownLine+"30 payment ID(s) seen on ootle for the first time since the gateway started "+part+": ") {
			t.Errorf("no line names part %s:\n%s", part, logged)
		}
	}
}

// Layer 1: a live event for a payment ID that matches no invoice reads the
// payment's history from the wallet, every record of which matches nothing. That
// is one line, naming the ID once, and a later event for the same ID adds none.
func TestLiveEvent_UnknownPaymentIDIsLoggedOnce(t *testing.T) {
	invoiceStore, webhookStore := setupStores(t)
	ctx := context.Background()
	unknown := uuid.NewString()
	chain := &fakeChain{tip: 500, txns: map[string][]*tari_generated.TransactionInfo{
		unknown: {minedTxn(oneSidedConfirmed, 7, 1000, 100), minedTxn(oneSidedConfirmed, 8, 2000, 101)},
	}}
	w := NewWatcher(invoiceStore, webhookStore, &spySender{}, testCallbackURL, nil).
		WithConfirmationDepth(10, chain.tipHeight, chain.lookup)
	logged := captureLog(t)

	w.handleEvent(ctx, inboundEventWithAmount(unknown, "One-Sided Confirmed", "7", 1000))
	w.handleEvent(ctx, inboundEventWithAmount(unknown, "One-Sided Confirmed", "8", 2000))
	if n := strings.Count(logged.String(), unknownLine); n != 1 {
		t.Fatalf("%d unknown-payment line(s) for two events to one ID, want 1:\n%s", n, logged)
	}
	if !strings.Contains(logged.String(), unknownLine+"1 payment ID(s) seen on l1 for the first time since the gateway started: payment_id="+unknown+" (tx_id=7, amount_utari=1000).") {
		t.Errorf("the line does not name the ID, its transaction and amount:\n%s", logged)
	}
}

// On layer 1 the periodic wallet checks take their payment IDs from the
// database: Reconcile from open invoices, ReconcileClosed from recently closed
// ones, ConfirmDue from payments already recorded. So a payment in the wallet
// whose invoice the database does not have (lost in a restore) is never looked up
// by them, and never logged as unknown: only a live event can meet it. The
// deployment guide says so; this pins it.
func TestLayer1WalletChecks_NeverLookUpAPaymentIDWithNoInvoice(t *testing.T) {
	wallet := newFakeWallet(500)
	store, w, _ := gatedWatcher(t, wallet, 0, 0)
	ctx := context.Background()
	looked := map[string]int{}
	lookup := func(paymentID string) ([]*tari_generated.TransactionInfo, error) {
		looked[paymentID]++
		return wallet.lookup(paymentID)
	}

	open, err := store.Create(ctx, "order-gap-open", 1000, time.Hour)
	if err != nil {
		t.Fatalf("Create() error = %v", err)
	}
	cancelled, err := store.Create(ctx, "order-gap-cancelled", 1000, time.Hour)
	if err != nil {
		t.Fatalf("Create() error = %v", err)
	}
	if _, err := w.Cancel(ctx, cancelled.ID); err != nil {
		t.Fatalf("Cancel() error = %v", err)
	}
	seen, err := store.Create(ctx, "order-gap-seen", 1000, time.Hour)
	if err != nil {
		t.Fatalf("Create() error = %v", err)
	}
	wallet.txns[seen.PaymentID] = []*tari_generated.TransactionInfo{minedTxn(oneSidedUnconfirmed, 7, 1000, 495)}
	w.handleEvent(ctx, inboundEventWithAmount(seen.PaymentID, "One-Sided Unconfirmed", "7", 1000))
	// A payment to an invoice this database does not have.
	gap := uuid.NewString()
	wallet.txns[gap] = []*tari_generated.TransactionInfo{minedTxn(oneSidedConfirmed, 8, 2000, 400)}

	logged := captureLog(t)
	for i := 0; i < 2; i++ {
		if _, err := w.Reconcile(ctx, lookup); err != nil {
			t.Fatalf("Reconcile() error = %v", err)
		}
		if _, err := w.ReconcileClosed(ctx, lookup, time.Now().Add(-24*time.Hour)); err != nil {
			t.Fatalf("ReconcileClosed() error = %v", err)
		}
		if _, err := w.ConfirmDue(ctx, lookup); err != nil {
			t.Fatalf("ConfirmDue() error = %v", err)
		}
	}
	for _, inv := range []*invoice.Invoice{open, cancelled, seen} {
		if looked[inv.PaymentID] == 0 {
			t.Errorf("invoice %s was never looked up: the checks did not run as this test expects (lookups: %v)", inv.OrderRef, looked)
		}
	}
	if looked[gap] != 0 {
		t.Errorf("a payment ID with no invoice was looked up %d time(s) by the periodic checks, want 0", looked[gap])
	}
	if strings.Contains(logged.String(), unknownLine) {
		t.Errorf("the periodic checks logged an unknown payment:\n%s", logged)
	}

	// A live event for it is what logs it.
	w.handleEvent(ctx, inboundEventWithAmount(gap, "One-Sided Confirmed", "8", 2000))
	if !strings.Contains(logged.String(), unknownLine+"1 payment ID(s) seen on l1 for the first time since the gateway started: payment_id="+gap+" (tx_id=8, amount_utari=2000).") {
		t.Errorf("a live event for the payment did not log it:\n%s", logged)
	}
}

func logLinesOf(s string) []string {
	s = strings.TrimSuffix(s, "\n")
	if s == "" {
		return nil
	}
	return strings.Split(s, "\n")
}

// A pass that meets more unknown payment IDs than it names (perPass) names that
// many and counts the rest, so a flood of made-up payment IDs neither grows what a
// pass holds nor floods the log. The ones it did not name are not taken as logged:
// a later pass that meets them names them.
func TestUnknownPayments_PassNamesABoundedNumber(t *testing.T) {
	logged := captureLog(t)
	u := unknownPayments{perLine: 5, perPass: 10}
	ids := make([]string, 25)
	for i := range ids {
		ids[i] = fmt.Sprintf("00000000-0000-4000-8000-%012d", i)
		u.note(invoice.ChainOotle, ids[i], fmt.Sprintf("utxo-%d", i), "1")
	}
	if n := len(u.pending[invoice.ChainOotle]); n != 10 {
		t.Fatalf("the pass holds %d payment IDs, want 10", n)
	}
	u.note(invoice.ChainL1, "00000000-0000-4000-8000-ffffffffffff", "1", "1") // another chain's pass has its own bound
	u.flush(invoice.ChainOotle)

	lines := logLinesOf(logged.String())
	if len(lines) != 3 {
		t.Fatalf("logged %d line(s), want 2 naming 10 IDs and 1 counting 15:\n%s", len(lines), logged)
	}
	for _, id := range ids[:10] {
		if !strings.Contains(logged.String(), "payment_id="+id) {
			t.Errorf("%s is not named", id)
		}
	}
	for _, id := range ids[10:] {
		if strings.Contains(logged.String(), id) {
			t.Errorf("%s is named past the bound", id)
		}
	}
	if want := "eventwatcher: WARNING: no invoice found for 15 more payment ID(s) seen on ootle in the same pass, not named here: one pass names at most 10."; !strings.Contains(lines[2], want) {
		t.Errorf("the last line does not count the rest (%q):\n%s", want, lines[2])
	}

	// The next pass names the next ten, and counts the five it cannot.
	logged = captureLog(t)
	for i, id := range ids {
		u.note(invoice.ChainOotle, id, fmt.Sprintf("utxo-%d", i), "1")
	}
	u.flush(invoice.ChainOotle)
	for _, id := range ids[10:20] {
		if !strings.Contains(logged.String(), "payment_id="+id) {
			t.Errorf("%s is not named by the next pass", id)
		}
	}
	if !strings.Contains(logged.String(), "no invoice found for 5 more payment ID(s)") {
		t.Errorf("the next pass does not count the rest:\n%s", logged)
	}
	u.flush(invoice.ChainL1)
	if !strings.Contains(logged.String(), "ffffffffffff") {
		t.Errorf("the l1 ID was not named:\n%s", logged)
	}
}
