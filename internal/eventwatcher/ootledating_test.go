package eventwatcher

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/Jagtech-Services/taripay-gateway/internal/invoice"
	"github.com/Jagtech-Services/taripay-gateway/internal/ootle"
)

// The start of the last counted Ootle poll was stored by a run whose clock was
// fast, and the clock was corrected across the restart, so the stored start is
// after now. Dating new outputs by it would date them after the poll that found
// them; kept, it would stay in the database and in memory until real time passed
// it, and every payment found meanwhile would be dated too late. The poller must
// warn, date by its own poll instead, and store the corrected value once a poll
// counts. An invoice created after the restart whose on-time payment is listed
// after its deadline is then confirmed.
func TestOotlePoll_StoredStartAfterNowIsNotTrusted(t *testing.T) {
	store, w, wantWebhooks := ootleStores(t)
	ctx := context.Background()
	w.WithExpiryGate(nil, DefaultWalletCheckMargin, 0, 0).WithOotleListLag(DefaultOotleListLag)
	future := time.Now().Add(40 * time.Minute)
	if err := store.SetLastCountedOotlePoll(ctx, future); err != nil {
		t.Fatalf("SetLastCountedOotlePoll() error = %v", err)
	}
	wallet := &walletOutputs{}
	p := w.NewOotlePoller(wallet.list)

	logged := captureLog(t)
	mustPoll(t, p, 0)
	if !strings.Contains(logged.String(), "WARNING") || !strings.Contains(logged.String(), "set back") {
		t.Errorf("log does not warn that the stored start is after the poll:\n%s", logged)
	}
	if p.lastComplete.After(time.Now()) {
		t.Fatalf("new outputs are dated by %v, after now", p.lastComplete)
	}
	answeredFor(p, DefaultOotleListLag)
	mustPoll(t, p, 0) // counts
	stored, err := store.LastCountedOotlePoll(ctx)
	if err != nil || stored.After(time.Now()) || p.lastComplete.After(time.Now()) {
		t.Fatalf("after a counted poll: stored %v (%v), in memory %v; want neither after now (%v)", stored, err, p.lastComplete, time.Now())
	}
	backdateOotlePolls(p, 30*time.Second) // that counted poll was 30 seconds ago

	// An invoice created after the restart; its customer paid shortly before the
	// deadline, a minute ago, and the daemon lists the output only now.
	inv := ootleInvoice(t, store, "order-ootle-after-clock-fix", 1000)
	setExpiresAt(t, store, inv, time.Now().Add(-time.Minute))
	wallet.outputs = []ootle.Output{out("utxo-1", 1000, inv.PaymentID, ootle.OutputStatusUnspent, true)}
	mustPoll(t, p, 1)
	if _, err := w.ExpireDue(ctx); err != nil {
		t.Fatalf("ExpireDue() error = %v", err)
	}
	if got := mustInvoice(t, store, inv.ID); got.Status != invoice.StatusConfirmed {
		t.Fatalf("status %q, want confirmed: the output was dated after the poll that found it", got.Status)
	}
	wantWebhooks(EventPaymentConfirmed)
}

// The same while the gateway runs: the clock is set back after a poll counted. The
// next poll dates new outputs by itself, and a poll that counts replaces the
// remembered and stored start, though it is earlier.
func TestOotlePoll_ClockSetBackDuringARunHeals(t *testing.T) {
	store, w, wantWebhooks := ootleStores(t)
	ctx := context.Background()
	w.WithExpiryGate(nil, DefaultWalletCheckMargin, 0, 0).WithOotleListLag(DefaultOotleListLag)
	wallet := &walletOutputs{}
	p := w.NewOotlePoller(wallet.list)
	mustPoll(t, p, 0)
	answeredFor(p, DefaultOotleListLag)
	// The poll that counted before the clock was set back 45 minutes.
	future := time.Now().Add(40 * time.Minute)
	p.lastComplete = future
	if err := store.SetLastCountedOotlePoll(ctx, future); err != nil {
		t.Fatalf("SetLastCountedOotlePoll() error = %v", err)
	}

	inv := ootleInvoice(t, store, "order-ootle-clock-back", 1000)
	setExpiresAt(t, store, inv, time.Now().Add(-time.Minute))
	wallet.outputs = []ootle.Output{out("utxo-1", 1000, inv.PaymentID, ootle.OutputStatusUnspent, true)}
	mustPoll(t, p, 1) // counts, with the corrected clock
	if got := mustInvoice(t, store, inv.ID); got.Status != invoice.StatusConfirmed {
		t.Fatalf("status %q, want confirmed (dated the list lag before the poll that found it)", got.Status)
	}
	stored, err := store.LastCountedOotlePoll(ctx)
	if err != nil || stored.After(time.Now()) || p.lastComplete.After(time.Now()) {
		t.Errorf("after a counted poll: stored %v (%v), in memory %v; want neither after now (%v)", stored, err, p.lastComplete, time.Now())
	}
	wantWebhooks(EventPaymentConfirmed)
}
