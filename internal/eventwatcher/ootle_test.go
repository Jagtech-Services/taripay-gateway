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

// ootleStores is setupStores with Ootle invoices enabled (the address resolver is
// a stand-in; these tests are about payments, not addresses).
func ootleStores(t *testing.T) (*invoice.Store, *Watcher, func(...string)) {
	t.Helper()
	invoiceStore, webhookStore := setupStores(t)
	invoiceStore.WithChainResolver(invoice.ChainOotle, func(paymentID string) (string, error) {
		return "otl-address-for-" + paymentID, nil
	})
	w := NewWatcher(invoiceStore, webhookStore, &spySender{}, testCallbackURL, nil)
	return invoiceStore, w, func(want ...string) {
		t.Helper()
		wantEvents(t, webhookStore, want...)
	}
}

func ootleInvoice(t *testing.T, s *invoice.Store, orderRef string, amount uint64) *invoice.Invoice {
	t.Helper()
	inv, _, err := s.CreateOrGetOn(context.Background(), invoice.ChainOotle, orderRef, amount, time.Hour)
	if err != nil {
		t.Fatalf("create ootle invoice: %v", err)
	}
	return inv
}

func out(id string, value uint64, tag, status string, onChain bool) ootle.Output {
	var t []byte
	if tag != "" {
		t = []byte(tag)
	}
	return ootle.Output{ID: id, Value: value, Status: status, OnChain: onChain, DestinationTag: t}
}

// walletOutputs is a ListOotleOutputsFunc over a slice the test edits between
// polls.
type walletOutputs struct {
	outputs []ootle.Output
	err     error
}

func (w *walletOutputs) list(context.Context) ([]ootle.Output, error) { return w.outputs, w.err }

func mustPoll(t *testing.T, p *OotlePoller, wantApplied int) {
	t.Helper()
	n, err := p.Poll(context.Background())
	if err != nil {
		t.Fatalf("Poll() error = %v", err)
	}
	if n != wantApplied {
		t.Errorf("Poll() applied %d output(s), want %d", n, wantApplied)
	}
}

func TestOotleOutputStatus(t *testing.T) {
	for _, tc := range []struct {
		status  string
		onChain bool
		want    string
	}{
		{ootle.OutputStatusUnspent, true, invoice.StatusConfirmed},
		{ootle.OutputStatusUnspent, false, invoice.StatusSeen},
		{ootle.OutputStatusLockedUnconfirmed, false, invoice.StatusSeen},
		{ootle.OutputStatusLockedForSpend, true, invoice.StatusConfirmed},
		{ootle.OutputStatusSpent, false, invoice.StatusConfirmed},
		{ootle.OutputStatusBurnt, false, invoice.StatusConfirmed},
		{ootle.OutputStatusInvalid, true, invoice.StatusRejected},
		{ootle.OutputStatusInvalid, false, invoice.StatusRejected},
		{"SomethingNew", false, invoice.StatusSeen},
	} {
		if got := ootleOutputStatus(ootle.Output{Status: tc.status, OnChain: tc.onChain}); got != tc.want {
			t.Errorf("status %q onChain %t -> %q, want %q", tc.status, tc.onChain, got, tc.want)
		}
	}
}

func TestOotlePoll_PaymentConfirmsInvoiceOnce(t *testing.T) {
	store, w, wantWebhooks := ootleStores(t)
	inv := ootleInvoice(t, store, "order-ootle-1", 1000)
	wallet := &walletOutputs{outputs: []ootle.Output{
		out("utxo-untagged", 5000, "", ootle.OutputStatusUnspent, true),
		out("utxo-1", 1000, inv.PaymentID, ootle.OutputStatusUnspent, true),
	}}
	p := w.NewOotlePoller(wallet.list)

	mustPoll(t, p, 1)
	got := mustInvoice(t, store, inv.ID)
	if got.Status != invoice.StatusConfirmed || got.AmountReceivedUTari != 1000 || got.ConfirmedAt == nil {
		t.Fatalf("after payment: Status = %q, received = %d, ConfirmedAt = %v", got.Status, got.AmountReceivedUTari, got.ConfirmedAt)
	}
	wantWebhooks(EventPaymentConfirmed)

	// Later polls list the same output again; nothing more happens.
	mustPoll(t, p, 0)
	// The merchant spends the output: still the same payment.
	wallet.outputs[1] = out("utxo-1", 1000, inv.PaymentID, ootle.OutputStatusSpent, false)
	mustPoll(t, p, 1)
	// A restarted gateway (fresh poller, empty cache) feeds everything through
	// again, and the ledger still counts the output once.
	mustPoll(t, w.NewOotlePoller(wallet.list), 1)

	if got := mustInvoice(t, store, inv.ID); got.Status != invoice.StatusConfirmed || got.AmountReceivedUTari != 1000 {
		t.Errorf("after repeats: Status = %q, received = %d; want confirmed, 1000", got.Status, got.AmountReceivedUTari)
	}
	wantWebhooks(EventPaymentConfirmed)
}

func TestOotlePoll_PartPaymentThenTopUp(t *testing.T) {
	store, w, wantWebhooks := ootleStores(t)
	inv := ootleInvoice(t, store, "order-ootle-parts", 1000)
	wallet := &walletOutputs{outputs: []ootle.Output{out("utxo-a", 400, inv.PaymentID, ootle.OutputStatusUnspent, true)}}
	p := w.NewOotlePoller(wallet.list)

	mustPoll(t, p, 1)
	if got := mustInvoice(t, store, inv.ID); got.Status != invoice.StatusUnderpaid || got.AmountReceivedUTari != 400 {
		t.Fatalf("after part payment: Status = %q, received = %d", got.Status, got.AmountReceivedUTari)
	}

	// The top-up is known to the wallet before it is on chain, then lands.
	wallet.outputs = append(wallet.outputs, out("utxo-b", 700, inv.PaymentID, ootle.OutputStatusUnspent, false))
	mustPoll(t, p, 1)
	if got := mustInvoice(t, store, inv.ID); got.Status != invoice.StatusUnderpaid || got.AmountReceivedUTari != 400 {
		t.Errorf("top-up not on chain yet: Status = %q, received = %d; want underpaid, 400", got.Status, got.AmountReceivedUTari)
	}
	wallet.outputs[1].OnChain = true
	mustPoll(t, p, 1)
	if got := mustInvoice(t, store, inv.ID); got.Status != invoice.StatusConfirmed || got.AmountReceivedUTari != 1100 {
		t.Errorf("after top-up: Status = %q, received = %d; want confirmed, 1100", got.Status, got.AmountReceivedUTari)
	}
	wantWebhooks(EventPaymentUnderpaid, EventPaymentConfirmed)
}

func TestOotlePoll_SeenThenConfirmedAndInvalid(t *testing.T) {
	store, w, wantWebhooks := ootleStores(t)
	inv := ootleInvoice(t, store, "order-ootle-seen", 1000)
	wallet := &walletOutputs{outputs: []ootle.Output{out("utxo-1", 1000, inv.PaymentID, ootle.OutputStatusUnspent, false)}}
	p := w.NewOotlePoller(wallet.list)

	mustPoll(t, p, 1)
	if got := mustInvoice(t, store, inv.ID); got.Status != invoice.StatusSeen {
		t.Fatalf("not on chain yet: Status = %q, want seen", got.Status)
	}
	// It never makes it: the invoice is payable again.
	wallet.outputs[0].Status = ootle.OutputStatusInvalid
	mustPoll(t, p, 1)
	if got := mustInvoice(t, store, inv.ID); got.Status != invoice.StatusPending || got.AmountReceivedUTari != 0 {
		t.Errorf("after invalid output: Status = %q, received = %d; want pending, 0", got.Status, got.AmountReceivedUTari)
	}
	wantWebhooks(EventPaymentSeen, EventPaymentRejected)
}

func TestOotlePoll_LatePaymentIsRecordedNotConfirmed(t *testing.T) {
	store, w, wantWebhooks := ootleStores(t)
	inv := ootleInvoice(t, store, "order-ootle-late", 1000)
	makeOverdue(t, store, inv)
	wallet := &walletOutputs{outputs: []ootle.Output{out("utxo-late", 1000, inv.PaymentID, ootle.OutputStatusUnspent, true)}}

	mustPoll(t, w.NewOotlePoller(wallet.list), 1)
	got := mustInvoice(t, store, inv.ID)
	if got.Status != invoice.StatusExpired || got.AmountReceivedUTari != 1000 {
		t.Errorf("late payment: Status = %q, received = %d; want expired, 1000", got.Status, got.AmountReceivedUTari)
	}
	wantWebhooks(EventInvoiceExpired, EventPaymentLate)
}

// The two chains carry different assets, so a payment on one must never settle an
// invoice issued on the other, even when it quotes that invoice's payment ID.
func TestOotlePoll_PaymentsNeverCrossChains(t *testing.T) {
	store, w, wantWebhooks := ootleStores(t)
	ctx := context.Background()
	l1Inv, err := store.Create(ctx, "order-l1", 1000, time.Hour)
	if err != nil {
		t.Fatalf("create l1 invoice: %v", err)
	}
	ootleInv := ootleInvoice(t, store, "order-ootle", 1000)

	// An Ootle output tagged with the layer-1 invoice's payment ID.
	wallet := &walletOutputs{outputs: []ootle.Output{out("utxo-x", 1000, l1Inv.PaymentID, ootle.OutputStatusUnspent, true)}}
	mustPoll(t, w.NewOotlePoller(wallet.list), 1)
	if got := mustInvoice(t, store, l1Inv.ID); got.Status != invoice.StatusPending || got.AmountReceivedUTari != 0 {
		t.Errorf("l1 invoice after an ootle payment: Status = %q, received = %d; want untouched", got.Status, got.AmountReceivedUTari)
	}

	// A layer-1 transaction carrying the Ootle invoice's payment ID.
	w.handleEvent(ctx, inboundEventWithAmount(ootleInv.PaymentID, "One-Sided Confirmed", "l1-tx-1", 1000))
	if got := mustInvoice(t, store, ootleInv.ID); got.Status != invoice.StatusPending || got.AmountReceivedUTari != 0 {
		t.Errorf("ootle invoice after an l1 payment: Status = %q, received = %d; want untouched", got.Status, got.AmountReceivedUTari)
	}
	wantWebhooks()

	// Reconcile does not ask the layer-1 wallet about Ootle invoices.
	asked := map[string]bool{}
	if _, err := w.Reconcile(ctx, func(paymentID string) ([]*tari_generated.TransactionInfo, error) {
		asked[paymentID] = true
		return nil, nil
	}); err != nil {
		t.Fatalf("Reconcile() error = %v", err)
	}
	if asked[ootleInv.PaymentID] || !asked[l1Inv.PaymentID] {
		t.Errorf("Reconcile asked the l1 wallet about %v; want only the l1 invoice", asked)
	}
}

func TestOotlePoll_IgnoresWhatIsNotAnInvoicePayment(t *testing.T) {
	store, w, wantWebhooks := ootleStores(t)
	inv := ootleInvoice(t, store, "order-ootle-ignore", 1000)
	wallet := &walletOutputs{outputs: []ootle.Output{
		out("utxo-untagged", 1000, "", ootle.OutputStatusUnspent, true),
		out("utxo-unknown", 1000, "6f1c2a4e-9b7d-4c3a-8e2f-1a2b3c4d5e6f", ootle.OutputStatusUnspent, true),
		out("utxo-not-a-uuid", 1000, "no-such-payment-id", ootle.OutputStatusUnspent, true),
		out("utxo-zero", 0, inv.PaymentID, ootle.OutputStatusUnspent, true),
		{ID: "utxo-binary", Value: 1000, Status: ootle.OutputStatusUnspent, OnChain: true, DestinationTag: []byte{0xff, 0xfe, 0x00}},
		// A NUL byte is valid UTF-8 but Postgres rejects it in text: before
		// the tag check, such an output failed (and was logged) on every pass.
		{ID: "utxo-nul", Value: 1000, Status: ootle.OutputStatusUnspent, OnChain: true, DestinationTag: []byte{0x00}},
		{ID: "utxo-nul-suffix", Value: 1000, Status: ootle.OutputStatusUnspent, OnChain: true, DestinationTag: []byte(inv.PaymentID + "\x00")},
		// Other spellings of the invoice's own UUID are not its payment ID.
		out("utxo-upper", 1000, strings.ToUpper(inv.PaymentID), ootle.OutputStatusUnspent, true),
		out("utxo-braces", 1000, "{"+inv.PaymentID+"}", ootle.OutputStatusUnspent, true),
		out("utxo-urn", 1000, "urn:uuid:"+inv.PaymentID, ootle.OutputStatusUnspent, true),
	}}
	p := w.NewOotlePoller(wallet.list)
	// Only the well-formed but unknown payment ID reaches the ledger lookup (and
	// finds nothing). Every pass completes: nothing is retried.
	mustPoll(t, p, 1)
	mustPoll(t, p, 0)
	if got := mustInvoice(t, store, inv.ID); got.Status != invoice.StatusPending || got.AmountReceivedUTari != 0 {
		t.Errorf("Status = %q, received = %d; want pending, 0", got.Status, got.AmountReceivedUTari)
	}
	wantWebhooks()
}

func TestOotlePoll_ListFailureIsReported(t *testing.T) {
	_, w, _ := ootleStores(t)
	wallet := &walletOutputs{err: errors.New("wallet daemon down")}
	if n, err := w.NewOotlePoller(wallet.list).Poll(context.Background()); err == nil || n != 0 {
		t.Errorf("Poll() = %d, %v; want an error", n, err)
	}
}
