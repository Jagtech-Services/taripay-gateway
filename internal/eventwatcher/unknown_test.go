package eventwatcher

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/Jagtech-Services/go-tari-grpc-lib/v3/tari_generated"
	"github.com/google/uuid"

	"github.com/Jagtech-Services/taripay-gateway/internal/invoice"
	"github.com/Jagtech-Services/taripay-gateway/internal/ootle"
)

const unknownLine = "eventwatcher: no invoice found for "

// A pass that meets many unknown payment IDs logs one line: how many, and the
// first five with the transaction and amount each was seen with. An ID already
// logged is not logged again, and a chain's IDs wait for that chain's pass.
func TestUnknownPayments_OneLinePerPassEachIDOnce(t *testing.T) {
	logged := captureLog(t)
	var u unknownPayments
	ids := make([]string, 12)
	for i := range ids {
		ids[i] = fmt.Sprintf("00000000-0000-4000-8000-%012d", i)
		u.note(invoice.ChainL1, ids[i], fmt.Sprint(100+i), uint64(1000+i))
	}
	u.note(invoice.ChainL1, ids[0], "999", 5) // a second payment to the same ID
	u.note(invoice.ChainOotle, "00000000-0000-4000-8000-ffffffffffff", "utxo-1", 7)
	u.flush(invoice.ChainL1)

	lines := logLinesOf(logged.String())
	if len(lines) != 1 {
		t.Fatalf("logged %d line(s), want 1:\n%s", len(lines), logged)
	}
	for _, want := range []string{
		unknownLine + "12 payment ID(s) seen on l1 for the first time since the gateway started: ",
		"payment_id=" + ids[0] + " (tx_id=100, amount_utari=1000), ",
		"payment_id=" + ids[4] + " (tx_id=104, amount_utari=1004) and 7 more.",
		"each payment ID is logged once per run of the gateway",
	} {
		if !strings.Contains(lines[0], want) {
			t.Errorf("line does not contain %q:\n%s", want, lines[0])
		}
	}
	if strings.Contains(lines[0], ids[5]) || strings.Contains(lines[0], "ffffffffffff") {
		t.Errorf("line names more than five IDs, or another chain's:\n%s", lines[0])
	}

	// Seen again: nothing new to log.
	for _, id := range ids {
		u.note(invoice.ChainL1, id, "1", 1)
	}
	u.flush(invoice.ChainL1)
	if n := len(logLinesOf(logged.String())); n != 1 {
		t.Fatalf("IDs already logged were logged again:\n%s", logged)
	}

	// The Ootle ID waited for an Ootle pass, and names the output.
	u.flush(invoice.ChainOotle)
	lines = logLinesOf(logged.String())
	if len(lines) != 2 || !strings.Contains(lines[1], "1 payment ID(s) seen on ootle") || !strings.Contains(lines[1], "(output=utxo-1, value=7).") {
		t.Fatalf("Ootle line: %q", lines)
	}
	u.flush(invoice.ChainOotle)
	if n := len(logLinesOf(logged.String())); n != 2 {
		t.Fatalf("an empty pass logged a line:\n%s", logged)
	}
}

// The set of IDs already logged is bounded: past the bound the oldest is
// forgotten, and logged again if it is seen again.
func TestUnknownPayments_RemembersABoundedNumber(t *testing.T) {
	logged := captureLog(t)
	u := unknownPayments{max: 3}
	for _, id := range []string{"a", "b", "c", "d"} {
		u.note(invoice.ChainL1, id, "1", 1)
	}
	u.flush(invoice.ChainL1)
	if len(u.logged) != 3 || len(u.ring) != 3 {
		t.Fatalf("remembers %d IDs in a ring of %d, want 3 and 3", len(u.logged), len(u.ring))
	}
	u.note(invoice.ChainL1, "d", "1", 1) // still remembered
	u.note(invoice.ChainL1, "a", "1", 1) // forgotten: logged again, forgetting b
	u.note(invoice.ChainL1, "b", "1", 1) // forgotten too, forgetting c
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
// payment ID was not in the database, at every start. A poll now logs one line
// for them, and a later pass in the same run (here a new poller, which feeds
// every output through again) logs none.
func TestOotlePoll_UnknownPaymentIDsAreSummarised(t *testing.T) {
	store, w, wantWebhooks := ootleStores(t)
	inv := ootleInvoice(t, store, "order-ootle-known", 1000)
	wallet := &walletOutputs{}
	for i := 0; i < 11; i++ {
		wallet.outputs = append(wallet.outputs, out(fmt.Sprintf("utxo-old-%d", i), 500, uuid.NewString(), ootle.OutputStatusUnspent, true))
	}
	wallet.outputs = append(wallet.outputs, out("utxo-paid", 1000, inv.PaymentID, ootle.OutputStatusUnspent, true))
	logged := captureLog(t)

	mustPoll(t, w.NewOotlePoller(wallet.list), 12)
	mustPoll(t, w.NewOotlePoller(wallet.list), 12)
	if n := strings.Count(logged.String(), unknownLine); n != 1 {
		t.Fatalf("%d unknown-payment line(s) over two passes, want 1:\n%s", n, logged)
	}
	if !strings.Contains(logged.String(), unknownLine+"11 payment ID(s) seen on ootle") || !strings.Contains(logged.String(), "(output=utxo-old-0, value=500)") {
		t.Errorf("the line does not give the count and the first output:\n%s", logged)
	}
	if got := mustInvoice(t, store, inv.ID); got.Status != invoice.StatusConfirmed {
		t.Errorf("the known invoice is %q, want confirmed", got.Status)
	}
	wantWebhooks(EventPaymentConfirmed)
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

func logLinesOf(s string) []string {
	s = strings.TrimSuffix(s, "\n")
	if s == "" {
		return nil
	}
	return strings.Split(s, "\n")
}
