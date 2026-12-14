package eventwatcher

import (
	"strings"
	"testing"

	"github.com/Jagtech-Services/go-tari-grpc-lib/v3/ootle"
	"github.com/Jagtech-Services/go-tari-grpc-lib/v3/ootle/walletd"

	"github.com/Jagtech-Services/taripay-gateway/internal/invoice"
)

// A release before the spend checks (a6c0240) counted an output the merchant's
// account cannot spend alone, and the invoice was confirmed. An output counted
// while it passed every check can also be burnt, or marked Invalid, afterwards.
// The ledger never takes back a confirmed transaction, so it still pays the
// invoice. The review line must say so, not that it "does not pay the invoice":
// the order may well have shipped against it.
func TestOotlePoll_OutputCountedBeforeTheCheckIsReportedAsCounted(t *testing.T) {
	for _, c := range []struct {
		name string
		edit func(o *walletd.UTXO)
	}{
		{"script", func(o *walletd.UTXO) { o.Auth = testAuth(ootle.SpendAuthScript) }},
		{"key-and-script", func(o *walletd.UTXO) { o.Auth = testAuth(ootle.SpendAuthKeyAndScript) }},
		{"frozen", func(o *walletd.UTXO) { o.IsFrozen = true }},
		{"burnt", func(o *walletd.UTXO) { o.Status = walletd.OutputBurnt }},
		{"invalid", func(o *walletd.UTXO) { o.Status = walletd.OutputInvalid }},
	} {
		t.Run(c.name, func(t *testing.T) {
			store, w, wantWebhooks := ootleStores(t)
			inv := ootleInvoice(t, store, "order-upgrade-"+c.name, 1000)
			// What the earlier release saw: no spend check failed.
			wallet := &walletOutputs{outputs: []walletd.UTXO{out("utxo-old", 1000, inv.PaymentID, walletd.OutputUnspent, true)}}
			mustPoll(t, w.NewOotlePoller(wallet.list).WithResource(ootle.NativeTariResourceAddress), 1)

			// After the upgrade (a new poller, as after a restart) the output
			// fails a check.
			c.edit(&wallet.outputs[0])
			logs := captureLog(t)
			p := w.NewOotlePoller(wallet.list).WithResource(ootle.NativeTariResourceAddress)
			mustPoll(t, p, 1)
			mustPoll(t, p, 0)

			if got := mustInvoice(t, store, inv.ID); got.Status != invoice.StatusConfirmed || got.AmountReceivedUTari != 1000 {
				t.Errorf("Status = %q, received = %d; want confirmed, 1000 (the ledger keeps it counted)", got.Status, got.AmountReceivedUTari)
			}
			if st, err := store.TransactionStatus(t.Context(), inv.ID, txID("utxo-old")); err != nil || st != invoice.StatusConfirmed {
				t.Errorf("ledger status = %q, %v; want confirmed", st, err)
			}
			text := logs.String()
			if n := strings.Count(text, "PAYMENT COUNTED BEFORE THIS CHECK: invoice "+inv.ID.String()); n != 1 {
				t.Errorf("PAYMENT COUNTED BEFORE THIS CHECK logged %d time(s), want 1:\n%s", n, text)
			}
			for _, want := range []string{"output " + txID("utxo-old"), "already counted it as confirmed, and it stays counted", "NEEDS MANUAL REVIEW"} {
				if !strings.Contains(text, want) {
					t.Errorf("the line does not say %q:\n%s", want, text)
				}
			}
			for _, wrong := range []string{"PAYMENT NOT COUNTED", "does not pay the invoice"} {
				if strings.Contains(text, wrong) {
					t.Errorf("the log says %q of an output that still pays the invoice:\n%s", wrong, text)
				}
			}
			wantWebhooks(EventPaymentConfirmed) // from the earlier release; nothing new
		})
	}
}

// TransactionStatus reads a ledger row's status, and reports a missing one.
func TestTransactionStatus_NotFound(t *testing.T) {
	store, _, _ := ootleStores(t)
	inv := ootleInvoice(t, store, "order-ledger-missing", 1000)
	if _, err := store.TransactionStatus(t.Context(), inv.ID, "no-such-output"); err != invoice.ErrNotFound {
		t.Errorf("TransactionStatus() error = %v, want ErrNotFound", err)
	}
}
