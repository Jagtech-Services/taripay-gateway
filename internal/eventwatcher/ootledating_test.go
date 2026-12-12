package eventwatcher

import (
	"context"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/Jagtech-Services/taripay-gateway/internal/db"
	"github.com/Jagtech-Services/taripay-gateway/internal/invoice"
	"github.com/Jagtech-Services/taripay-gateway/internal/ootle"
	"github.com/Jagtech-Services/taripay-gateway/internal/webhook"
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

// The first start after upgrading from a release that kept the start of the last
// counted Ootle poll in memory only (main, migration 0007). An open Ootle invoice's
// deadline fell during the upgrade downtime, and its customer paid before it, but
// the old gateway had not recorded the payment. Migration 0009 stores when the
// oldest open Ootle invoice was created, so the first poll does not date the
// payment by itself (after the deadline): the invoice is confirmed, not expired with
// the payment reported late. An invoice the old gateway had already expired stays
// expired, with any payment to it reported late, however early it is dated.
func TestOotlePoll_FirstStartAfterAnUpgradeDatesDowntimePaymentsOnTime(t *testing.T) {
	dsn := os.Getenv("TARIPAY_TEST_POSTGRES_DSN")
	if dsn == "" {
		t.Skip("SKIP: TARIPAY_TEST_POSTGRES_DSN not set, no live Postgres to test against")
	}
	ctx := context.Background()
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatalf("pgxpool.New: %v", err)
	}
	t.Cleanup(pool.Close)
	if _, err := pool.Exec(ctx, `DROP TABLE IF EXISTS schema_migrations, invoice_transactions, webhook_deliveries, invoices, ootle_poll_state CASCADE`); err != nil {
		t.Fatalf("cleanup before test: %v", err)
	}
	if _, err := pool.Exec(ctx, `CREATE TABLE schema_migrations (version TEXT PRIMARY KEY, applied_at TIMESTAMPTZ NOT NULL DEFAULT now())`); err != nil {
		t.Fatalf("create schema_migrations: %v", err)
	}
	files, err := filepath.Glob("../db/migrations/000[1-7]_*.up.sql")
	if err != nil || len(files) != 7 {
		t.Fatalf("migrations 0001 to 0007: %v, %v", files, err)
	}
	sort.Strings(files)
	for _, f := range files {
		sql, err := os.ReadFile(f)
		if err != nil {
			t.Fatalf("read %s: %v", f, err)
		}
		if _, err := pool.Exec(ctx, string(sql)); err != nil {
			t.Fatalf("apply %s: %v", f, err)
		}
		if _, err := pool.Exec(ctx, `INSERT INTO schema_migrations (version) VALUES ($1)`, strings.TrimSuffix(filepath.Base(f), ".up.sql")); err != nil {
			t.Fatalf("record %s: %v", f, err)
		}
	}
	// Invoices as the old gateway left them.
	seeds := []struct {
		name             string
		status           string
		created, expires time.Duration
	}{
		{"open", "pending", -20 * time.Minute, -5 * time.Minute},   // deadline during the downtime
		{"expired", "expired", -3 * time.Hour, -2 * time.Hour},     // expired before it
		{"future", "pending", -20 * time.Minute, 40 * time.Minute}, // deadline still ahead
	}
	ids := map[string]uuid.UUID{}
	for _, s := range seeds {
		id := uuid.New()
		ids[s.name] = id
		if _, err := pool.Exec(ctx, `INSERT INTO invoices (id, payment_id, order_ref, amount_utari, address, status, created_at, expires_at, chain)
			VALUES ($1, $2, $3, 1000, $4, $5, now() + $6::interval, now() + $7::interval, 'ootle')`,
			id, id.String(), "order-upgrade-"+s.name, "addr-"+s.name, s.status, s.created.String(), s.expires.String()); err != nil {
			t.Fatalf("insert %s: %v", s.name, err)
		}
	}
	if err := (&db.DB{Pool: pool}).Migrate(ctx); err != nil {
		t.Fatalf("Migrate() from 0007 error = %v", err)
	}

	store := invoice.NewStore(pool, func(string) (string, error) { return "unused", nil })
	webhookStore := webhook.NewStore(pool)
	w := NewWatcher(store, webhookStore, &spySender{}, testCallbackURL, nil).
		WithExpiryGate(nil, DefaultWalletCheckMargin, 0, 0).
		WithOotleListLag(DefaultOotleListLag)
	wallet := &walletOutputs{}
	for _, name := range []string{"open", "expired", "future"} {
		wallet.outputs = append(wallet.outputs, out("utxo-"+name, 1000, ids[name].String(), ootle.OutputStatusUnspent, true))
	}
	p := w.NewOotlePoller(wallet.list)
	mustPoll(t, p, 3) // dated as the upgrade seeded: every payment is on time
	answeredFor(p, DefaultOotleListLag)
	mustPoll(t, p, 0)
	if _, err := w.ExpireDue(ctx); err != nil {
		t.Fatalf("ExpireDue() error = %v", err)
	}
	mustPoll(t, p, 0)

	for name, want := range map[string]string{"open": invoice.StatusConfirmed, "expired": invoice.StatusExpired, "future": invoice.StatusConfirmed} {
		if got := mustInvoice(t, store, ids[name]); got.Status != want || got.AmountReceivedUTari != 1000 {
			t.Errorf("invoice %q: status %q received %d, want %q / 1000", name, got.Status, got.AmountReceivedUTari, want)
		}
	}
	wantEvents(t, webhookStore, EventPaymentConfirmed, EventPaymentConfirmed, EventPaymentLate)
}

// With nothing stored (no poll has ever counted: say a gateway's first run issued
// an Ootle invoice and went down within the daemon's list lag), the poller dates new
// outputs from the creation of the oldest open Ootle invoice, the earliest a
// payment to any of them can have been made, so a payment made during the downtime,
// before the invoice's deadline, is on time.
func TestOotlePoll_WithNothingStoredDatesFromTheOldestOpenOotleInvoice(t *testing.T) {
	store, w, wantWebhooks := ootleStores(t)
	ctx := context.Background()
	w.WithExpiryGate(nil, DefaultWalletCheckMargin, 0, 0).WithOotleListLag(DefaultOotleListLag)
	inv := ootleInvoice(t, store, "order-ootle-nothing-stored", 1000)
	if _, err := store.Pool().Exec(ctx, `UPDATE invoices SET created_at = now() - interval '20 minutes', expires_at = now() - interval '5 minutes' WHERE id = $1`, inv.ID); err != nil {
		t.Fatalf("backdate invoice: %v", err)
	}
	if at, err := store.LastCountedOotlePoll(ctx); err != nil || !at.IsZero() {
		t.Fatalf("LastCountedOotlePoll() = %v, %v; want nothing stored", at, err)
	}
	wallet := &walletOutputs{outputs: []ootle.Output{out("utxo-1", 1000, inv.PaymentID, ootle.OutputStatusUnspent, true)}}
	p := w.NewOotlePoller(wallet.list)
	logged := captureLog(t)
	mustPoll(t, p, 1)
	if !strings.Contains(logged.String(), "oldest open Ootle invoice") {
		t.Errorf("log does not say what new outputs are dated by:\n%s", logged)
	}
	answeredFor(p, DefaultOotleListLag)
	mustPoll(t, p, 0)
	if _, err := w.ExpireDue(ctx); err != nil {
		t.Fatalf("ExpireDue() error = %v", err)
	}
	if got := mustInvoice(t, store, inv.ID); got.Status != invoice.StatusConfirmed {
		t.Fatalf("status %q, want confirmed (paid before the deadline, during the downtime)", got.Status)
	}
	wantWebhooks(EventPaymentConfirmed)
}

// Seen on Esmeralda: after a restart, an output is dated from the stored start of
// the last poll that counted, minus the list lag, which can be before an invoice
// created just before the restart. The ledger dates it no earlier than the
// invoice's creation, and it stays on time.
func TestOotlePoll_OutputIsNotDatedBeforeItsInvoice(t *testing.T) {
	store, w, wantWebhooks := ootleStores(t)
	ctx := context.Background()
	w.WithExpiryGate(nil, DefaultWalletCheckMargin, 0, 0).WithOotleListLag(DefaultOotleListLag)
	// The last poll that counted before the restart started ten minutes ago; the
	// invoice was created after it.
	if err := store.SetLastCountedOotlePoll(ctx, time.Now().Add(-10*time.Minute)); err != nil {
		t.Fatalf("SetLastCountedOotlePoll() error = %v", err)
	}
	inv := ootleInvoice(t, store, "order-ootle-created-after-last-poll", 1000)
	created := mustInvoice(t, store, inv.ID).CreatedAt
	wallet := &walletOutputs{outputs: []ootle.Output{out("utxo-1", 1000, inv.PaymentID, ootle.OutputStatusUnspent, true)}}
	p := w.NewOotlePoller(wallet.list)
	mustPoll(t, p, 1)
	if got := firstSeenAt(t, store, inv, "utxo-1"); !got.Equal(created) {
		t.Errorf("first_seen_at = %v, want the invoice's created_at %v (the poll dated it %v)", got, created, p.lastComplete.Add(-DefaultOotleListLag))
	}
	if got := mustInvoice(t, store, inv.ID); got.Status != invoice.StatusConfirmed {
		t.Errorf("status %q, want confirmed", got.Status)
	}
	wantWebhooks(EventPaymentConfirmed)
}
