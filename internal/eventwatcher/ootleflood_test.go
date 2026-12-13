package eventwatcher

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/Jagtech-Services/go-tari-grpc-lib/v3/ootle/walletd"

	"github.com/Jagtech-Services/taripay-gateway/internal/invoice"
)

// flood returns n outputs tagged with made-up payment IDs of the form invoices
// carry, as anyone can send to the merchant's account.
func flood(n int) []walletd.UTXO {
	outputs := make([]walletd.UTXO, n)
	for i := range outputs {
		outputs[i] = out(fmt.Sprintf("dust-%06d", i), 1, fmt.Sprintf("0d8f7a0e-6f0b-4c53-9d0e-%012x", i), walletd.OutputUnspent, true)
	}
	return outputs
}

// Tens of thousands of dust outputs tagged with made-up payment IDs: every poll
// after a restart meets them all again. Each used to cost a database transaction
// of its own (about half a millisecond), so a poll took longer than its time limit
// and failed, again and again, until enough polls had worked through them; Ootle
// was down meanwhile. They are now looked up a batch at a time, and the poll that
// meets them still records the real payment in time.
func TestOotlePoll_FloodOfMadeUpPaymentIDsAfterARestart(t *testing.T) {
	store, w, wantWebhooks := ootleStores(t)
	logs := captureLog(t)
	inv := ootleInvoice(t, store, "order-ootle-flood", 1000)
	const n = 50_000
	wallet := &walletOutputs{outputs: append(flood(n), out("utxo-paid", 1000, inv.PaymentID, walletd.OutputUnspent, true))}

	var firstPoll string
	for i, p := range []*OotlePoller{w.NewOotlePoller(wallet.list), w.NewOotlePoller(wallet.list)} { // the second: after a restart
		// Well below the gateway's own limit (twice the 30-second Ootle call
		// timeout): before, this poll took about 25 seconds.
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		applied, err := p.Poll(ctx)
		cancel()
		if err != nil || applied != 1 {
			t.Fatalf("poll %d: applied %d, error %v; want 1, nil", i+1, applied, err)
		}
		if len(p.applied) != n+1 {
			t.Errorf("poll %d: %d outputs remembered, want all %d", i+1, len(p.applied), n+1)
		}
		mustPoll(t, p, 0)
		if i == 0 {
			firstPoll = logs.String()
		}
	}
	if got := mustInvoice(t, store, inv.ID); got.Status != invoice.StatusConfirmed || got.AmountReceivedUTari != 1000 {
		t.Errorf("status %q received %d, want confirmed / 1000", got.Status, got.AmountReceivedUTari)
	}
	wantWebhooks(EventPaymentConfirmed)

	// The first poll named as many as one pass names, and counted the rest.
	want := fmt.Sprintf("no invoice found for %d more payment ID(s) seen on ootle in the same pass, not named here: one pass names at most %d", n-maxUnknownPaymentsPerPass, maxUnknownPaymentsPerPass)
	if !strings.Contains(firstPoll, want) {
		t.Errorf("the log does not count the unnamed payment IDs (%q)", want)
	}
	if lines := strings.Count(firstPoll, unknownLine+fmt.Sprint(maxUnknownPaymentsPerPass)+" payment ID(s) seen on ootle"); lines != maxUnknownPaymentsPerPass/unknownPaymentsPerLine {
		t.Errorf("the first poll logged %d line(s) naming payment IDs, want %d", lines, maxUnknownPaymentsPerPass/unknownPaymentsPerLine)
	}
}

// The poll holds at most one batch of outputs whose payment ID it has not looked
// up yet, plus the outputs of real invoices; however long the list, the outputs
// that match no invoice are set aside as it is read.
func TestOutputSieve_HoldsAtMostOneBatchOfUnknownOutputs(t *testing.T) {
	store, w, _ := ootleStores(t)
	var known []*invoice.Invoice
	for i := 0; i < 3; i++ {
		known = append(known, ootleInvoice(t, store, fmt.Sprintf("order-sieve-%d", i), 1000))
	}
	p := w.NewOotlePoller(nil)
	s := &outputSieve{p: p, ctx: context.Background()}
	outputs := flood(5 * ootleLookupBatch / 2)
	paid := map[walletd.UTXOID]bool{}
	for i, inv := range known {
		at := (i + 1) * ootleLookupBatch * 2 / 3
		o := out("paid-"+inv.ID.String(), 1000, inv.PaymentID, walletd.OutputUnspent, true)
		paid[o.Address.ID] = true
		outputs = append(outputs[:at], append([]walletd.UTXO{o}, outputs[at:]...)...)
	}
	for _, o := range outputs {
		if s.keep(&o) {
			t.Fatalf("keep(%s) = true: the list function would hold it", o.Address.ID)
		}
		if len(s.batch) >= ootleLookupBatch || len(s.kept) > len(known) {
			t.Fatalf("the sieve holds %d unchecked and %d kept outputs", len(s.batch), len(s.kept))
		}
	}
	s.flush()
	if s.err != nil || len(s.kept) != len(known) || len(s.batch) != 0 {
		t.Fatalf("after the list: kept %d, batch %d, error %v; want %d, 0, nil", len(s.kept), len(s.batch), s.err, len(known))
	}
	for _, o := range s.kept {
		if !paid[o.Address.ID] {
			t.Errorf("kept %s, which matches no invoice", o.Address.ID)
		}
	}
	if want := len(outputs) - len(known); len(p.applied) != want {
		t.Errorf("%d outputs set aside as applied, want %d", len(p.applied), want)
	}
}

// When the payment IDs cannot be looked up, the poll fails before recording
// anything, as when an output cannot be recorded; the next one does the work.
func TestOotlePoll_FailedPaymentIDLookupFailsThePoll(t *testing.T) {
	store, w, wantWebhooks := ootleStores(t)
	inv := ootleInvoice(t, store, "order-ootle-lookup", 1000)
	wallet := &walletOutputs{outputs: append(flood(10), out("utxo-paid", 1000, inv.PaymentID, walletd.OutputUnspent, true))}
	var cancelPoll context.CancelFunc
	p := w.NewOotlePoller(func(ctx context.Context, keep func(*walletd.UTXO) bool) ([]walletd.UTXO, error) {
		if cancelPoll != nil {
			cancelPoll() // the database goes away while the list is read
		}
		return wallet.list(ctx, keep)
	})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	cancelPoll = cancel
	_, err := p.Poll(ctx)
	if err == nil || !strings.Contains(err.Error(), "look up which listed outputs carry an invoice's payment ID") {
		t.Fatalf("Poll() error = %v, want the lookup's failure", err)
	}
	if got := mustInvoice(t, store, inv.ID); got.Status != invoice.StatusPending {
		t.Errorf("status %q after the failed poll, want pending", got.Status)
	}
	if len(p.applied) != 0 {
		t.Errorf("the failed poll remembered %v as applied", p.applied)
	}

	cancelPoll = nil
	mustPoll(t, p, 1)
	if got := mustInvoice(t, store, inv.ID); got.Status != invoice.StatusConfirmed {
		t.Errorf("status %q after the next poll, want confirmed", got.Status)
	}
	if len(p.applied) != 11 {
		t.Errorf("%d outputs remembered after the next poll, want 11", len(p.applied))
	}
	wantWebhooks(EventPaymentConfirmed)
}
