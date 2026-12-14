package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Jagtech-Services/go-tari-grpc-lib/v3/ootle"
	"github.com/Jagtech-Services/go-tari-grpc-lib/v3/ootle/walletd"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/Jagtech-Services/taripay-gateway/internal/config"
	"github.com/Jagtech-Services/taripay-gateway/internal/db"
	"github.com/Jagtech-Services/taripay-gateway/internal/eventwatcher"
	"github.com/Jagtech-Services/taripay-gateway/internal/invoice"
	"github.com/Jagtech-Services/taripay-gateway/internal/webhook"
)

// syncOotleClient is a fake wallet daemon that the poll loop's goroutine and the
// test can share.
type syncOotleClient struct {
	mu           sync.Mutex
	account      walletd.AccountGetResponse
	listErr      error
	accountCalls int
	listCalls    int
}

var _ ootleWalletClient = (*syncOotleClient)(nil)

func (f *syncOotleClient) GetAccount(ctx context.Context, _ walletd.ComponentAddressOrName) (walletd.AccountGetResponse, error) {
	return f.GetDefaultAccount(ctx)
}

func (f *syncOotleClient) GetDefaultAccount(ctx context.Context) (walletd.AccountGetResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.accountCalls++
	if err := ctx.Err(); err != nil {
		return walletd.AccountGetResponse{}, err
	}
	return f.account, nil
}

func (f *syncOotleClient) ListStealthUTXOs(ctx context.Context, _ walletd.StealthUTXOsListRequest, _ func(*walletd.UTXO) bool) ([]walletd.UTXO, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.listCalls++
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return nil, f.listErr
}

func (f *syncOotleClient) set(change func(*syncOotleClient)) {
	f.mu.Lock()
	defer f.mu.Unlock()
	change(f)
}

func (f *syncOotleClient) calls() (account, list int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.accountCalls, f.listCalls
}

// syncBuffer is a log destination the test can read while a goroutine logs.
type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// newTestStore is a migrated, empty database with an invoice store whose layer-1
// resolver is a stand-in.
func newTestStore(t *testing.T) (*invoice.Store, *pgxpool.Pool) {
	t.Helper()
	dsn := os.Getenv("TARIPAY_TEST_POSTGRES_DSN")
	if dsn == "" {
		t.Skip("SKIP: TARIPAY_TEST_POSTGRES_DSN not set, no live Postgres to test against")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatalf("pgxpool.New: %v", err)
	}
	t.Cleanup(pool.Close)
	if _, err := pool.Exec(ctx, `DROP TABLE IF EXISTS schema_migrations, invoice_transactions, webhook_deliveries, invoices, ootle_poll_state CASCADE`); err != nil {
		t.Fatalf("cleanup before test: %v", err)
	}
	if err := (&db.DB{Pool: pool}).Migrate(ctx); err != nil {
		t.Fatalf("Migrate() error = %v", err)
	}
	return invoice.NewStore(pool, func(paymentID string) (string, error) { return "fake-address-for-" + paymentID, nil }), pool
}

// TestStartOotle runs the Ootle wiring main uses: the poll loop on the daemon
// (checking the account before each poll), the guard on Ootle invoice creation and
// the health check GET /health reports.
func TestStartOotle(t *testing.T) {
	store, pool := newTestStore(t)
	watcher := eventwatcher.NewWatcher(store, webhook.NewStore(pool), nil, "", nil)
	client := &syncOotleClient{
		account: testOotleAccount(t, testOotleAddress),
		listErr: errors.New("daemon still starting"),
	}
	cfg := &config.Config{Network: testOotleNetwork, OotleResourceAddress: ootle.NativeTariResourceAddress}
	logBuf := &syncBuffer{}
	prevLog := log.Writer()
	log.SetOutput(logBuf)
	t.Cleanup(func() { log.SetOutput(prevLog) })

	ctx, cancel := context.WithCancel(context.Background())
	stopped := false
	stop := func() {
		if !stopped {
			stopped = true
			cancel()
			// Let the poll loop see the cancellation before the database closes.
			time.Sleep(50 * time.Millisecond)
		}
	}
	t.Cleanup(stop)
	const interval = 10 * time.Millisecond
	const listLag = 200 * time.Millisecond
	health, err := startOotle(ctx, client, cfg, interval, listLag, store, watcher)
	if err != nil {
		t.Fatalf("startOotle() error = %v", err)
	}
	if health == nil {
		t.Fatal("startOotle() returned no health check")
	}
	if got := watcher.OotleListLag(); got != listLag {
		t.Errorf("Ootle list lag = %s, want %s", got, listLag)
	}
	srv := httptest.NewServer(newHandler(store, 30*time.Minute, pool, fakeWalletConnectivityOnline, health, nil, "test", testAPIToken, watcher.Cancel))
	t.Cleanup(srv.Close)

	createOotle := func(orderRef string) (int, invoiceResponse) {
		t.Helper()
		resp, err := postInvoice(srv.URL, []byte(`{"order_ref":"`+orderRef+`","amount_utari":1000,"chain":"ootle"}`))
		if err != nil {
			t.Fatalf("POST /invoice: %v", err)
		}
		defer func() { _ = resp.Body.Close() }()
		var out invoiceResponse
		_ = json.NewDecoder(resp.Body).Decode(&out)
		return resp.StatusCode, out
	}
	getHealth := func() (int, healthResponse) {
		t.Helper()
		resp, err := http.Get(srv.URL + "/health")
		if err != nil {
			t.Fatalf("GET /health: %v", err)
		}
		defer func() { _ = resp.Body.Close() }()
		raw, _ := io.ReadAll(resp.Body)
		var out healthResponse
		if err := json.Unmarshal(raw, &out); err != nil {
			t.Fatalf("decode /health %s: %v", raw, err)
		}
		return resp.StatusCode, out
	}

	// The daemon answers but its polls fail: no Ootle invoice is issued, and
	// /health says so.
	waitFor(t, "two failed polls", func() bool { _, list := client.calls(); return list >= 2 })
	if status, _ := createOotle("order-before-poll"); status != http.StatusBadGateway {
		t.Errorf("POST /invoice (ootle) before any complete poll: status = %d, want 502", status)
	}
	if status, got := getHealth(); status != http.StatusServiceUnavailable || got.OotleConnected == nil || *got.OotleConnected {
		t.Errorf("GET /health before any complete poll: status = %d, ootle_connected = %v; want 503, false", status, got.OotleConnected)
	}
	verifyNoRowForOrderRef(t, "order-before-poll")

	// Polls complete: invoices are issued, tagged with their payment IDs.
	answering := time.Now()
	client.set(func(f *syncOotleClient) { f.listErr = nil })
	waitFor(t, "a complete poll", func() bool { return health(context.Background()) == nil })
	status, inv := createOotle("order-after-poll")
	if status != http.StatusCreated {
		t.Fatalf("POST /invoice (ootle) after a complete poll: status = %d, want 201", status)
	}
	if addr, err := ootle.ParseAddress(inv.Address); err != nil || string(addr.DestinationTag()) != inv.PaymentID {
		t.Errorf("invoice address %q (%v) does not carry the payment ID %s", inv.Address, err, inv.PaymentID)
	}
	if status, got := getHealth(); status != http.StatusOK || got.OotleConnected == nil || !*got.OotleConnected {
		t.Errorf("GET /health after a complete poll: status = %d, ootle_connected = %v; want 200, true", status, got.OotleConnected)
	}

	// The daemon may have started with the gateway, so polls count as a look at
	// the wallet for the expiry sweep only once it has answered for the list lag.
	// (The slack allows for a poll that started just before the list stopped
	// failing.)
	waitFor(t, "a poll that counts", func() bool { return !watcher.WalletCheckedAt(invoice.ChainOotle).IsZero() })
	if counted := watcher.WalletCheckedAt(invoice.ChainOotle); counted.Sub(answering) < listLag-50*time.Millisecond {
		t.Errorf("the first poll that counted started %s after the daemon answered, want at least the list lag (%s)", counted.Sub(answering), listLag)
	}

	// The daemon now serves another account under the configured name while an
	// invoice issued for the old one is open: every poll stops at the account
	// check, lists nothing and does not count.
	other := testOotleAccount(t, testOtherOotleAddress)
	client.set(func(f *syncOotleClient) { f.account = other })
	daemonCalls := func() int { a, l := client.calls(); return a + l }
	base := daemonCalls()
	waitFor(t, "a poll after the switch", func() bool { return daemonCalls() >= base+2 })
	checked := watcher.WalletCheckedAt(invoice.ChainOotle)
	_, listed := client.calls()
	n := daemonCalls()
	waitFor(t, "three more polls", func() bool { return daemonCalls() >= n+3 })
	if got := watcher.WalletCheckedAt(invoice.ChainOotle); !got.Equal(checked) {
		t.Errorf("WalletCheckedAt moved to %v after the account changed, want %v", got, checked)
	}
	if _, got := client.calls(); got != listed {
		t.Errorf("ListOutputs called %d more time(s) after the account changed, want none", got-listed)
	}
	if status, _ := createOotle("order-while-switched"); status != http.StatusBadGateway {
		t.Errorf("POST /invoice (ootle) while the account change is refused: status = %d, want 502", status)
	}

	// Once that invoice is closed, the gateway moves to the new account without a
	// restart: polls count again and new invoices are addressed to it.
	if _, err := watcher.Cancel(context.Background(), uuid.MustParse(inv.ID)); err != nil {
		t.Fatalf("cancel the old account's invoice: %v", err)
	}
	waitFor(t, "a poll that counts on the new account", func() bool { return watcher.WalletCheckedAt(invoice.ChainOotle).After(checked) })
	waitFor(t, "a healthy poller", func() bool { return health(context.Background()) == nil })
	status, moved := createOotle("order-new-account")
	if status != http.StatusCreated {
		t.Fatalf("POST /invoice (ootle) on the new account: status = %d, want 201", status)
	}
	if addr, err := ootle.ParseAddress(moved.Address); err != nil || !addr.SameAccount(other.Address) {
		t.Errorf("invoice address %q (%v) is not the new account's", moved.Address, err)
	}
	stop()
	if logs := logBuf.String(); !strings.Contains(logs, "ootle wallet daemon check") || !strings.Contains(logs, other.Account.ComponentAddress.String()) {
		t.Errorf("poll loop log does not report the account change:\n%s", logs)
	}
}

// The gateway issued an Ootle invoice for one account and is restarted against a
// daemon that serves another. It starts (layer 1 carries on) but says so at once;
// polls do not count, so the overdue invoice is held open rather than expired as
// unpaid, and no Ootle invoice is issued. Once the daemon serves the invoice's
// account again, everything resumes.
func TestStartOotle_AccountChangedAcrossARestart(t *testing.T) {
	store, pool := newTestStore(t)
	watcher := eventwatcher.NewWatcher(store, webhook.NewStore(pool), nil, "", nil).WithExpiryGate(nil, 0, 0, 0)
	ctx := context.Background()

	// Before the restart: an invoice on one account, now overdue.
	before := newOotleWallet(&fakeOotleClient{account: testOotleAccount(t, testOotleAddress)}, testOotleNetwork, "", testNativeTari)
	store.WithChainResolver(invoice.ChainOotle, before.invoiceAddress)
	inv, _, err := store.CreateOrGetOn(ctx, invoice.ChainOotle, "order-old-account", 1000, time.Hour)
	if err != nil {
		t.Fatalf("create invoice: %v", err)
	}
	if _, err := pool.Exec(ctx, `UPDATE invoices SET expires_at = now() - interval '10 minutes' WHERE id = $1`, inv.ID); err != nil {
		t.Fatalf("backdate expires_at: %v", err)
	}

	// After it: the daemon serves another.
	client := &syncOotleClient{account: testOotleAccount(t, testOtherOotleAddress)}
	logBuf := &syncBuffer{}
	prevLog := log.Writer()
	log.SetOutput(logBuf)
	t.Cleanup(func() { log.SetOutput(prevLog) })
	pollCtx, cancel := context.WithCancel(ctx)
	t.Cleanup(func() {
		cancel()
		time.Sleep(50 * time.Millisecond) // let the poll loop stop before the database closes
	})
	cfg := &config.Config{Network: testOotleNetwork, OotleResourceAddress: ootle.NativeTariResourceAddress}
	health, err := startOotle(pollCtx, client, cfg, 10*time.Millisecond, 50*time.Millisecond, store, watcher)
	if err != nil {
		t.Fatalf("startOotle() error = %v, want the gateway to start", err)
	}
	if logs := logBuf.String(); !strings.Contains(logs, "WARNING") || !strings.Contains(logs, inv.ID.String()) {
		t.Errorf("startup log does not warn about the invoice issued for another account:\n%s", logs)
	}

	waitFor(t, "a few polls", func() bool { n, _ := client.calls(); return n >= 5 })
	if got := watcher.WalletCheckedAt(invoice.ChainOotle); !got.IsZero() {
		t.Errorf("WalletCheckedAt = %v, want no counted poll of the wrong account", got)
	}
	if n, err := watcher.ExpireDue(ctx); err != nil || n != 0 {
		t.Errorf("ExpireDue() = %d, %v; want the invoice held", n, err)
	}
	if err := health(ctx); err == nil {
		t.Error("health = nil while the daemon serves the wrong account")
	}
	if _, _, err := store.CreateOrGetOn(ctx, invoice.ChainOotle, "order-new", 1000, time.Hour); !errors.Is(err, invoice.ErrAddressUnavailable) {
		t.Errorf("new Ootle invoice: error = %v, want ErrAddressUnavailable", err)
	}
	if _, listed := client.calls(); listed != 0 {
		t.Errorf("the wrong account's outputs were listed %d time(s)", listed)
	}

	// The daemon serves the invoice's account again.
	original := testOotleAccount(t, testOotleAddress)
	client.set(func(f *syncOotleClient) { f.account = original })
	waitFor(t, "a poll that counts", func() bool { return !watcher.WalletCheckedAt(invoice.ChainOotle).IsZero() })
	if err := health(ctx); err != nil {
		t.Errorf("health once the invoice's account is served = %v, want nil", err)
	}
	if n, err := watcher.ExpireDue(ctx); err != nil || n != 1 {
		t.Errorf("ExpireDue() = %d, %v; want the unpaid invoice expired once its account is polled", n, err)
	}
}

// The gateway issued an Ootle invoice in one resource and is restarted configured
// with another. Polls would list only the new resource, so a payment to the invoice
// would never be seen: it starts, but warns, polls do not count, the overdue
// invoice is held rather than expired as unpaid, and no Ootle invoice is issued.
// Once the invoice is closed (cancelled), polls count and new invoices are issued,
// in the new resource.
func TestStartOotle_ResourceChangedAcrossARestart(t *testing.T) {
	store, pool := newTestStore(t)
	watcher := eventwatcher.NewWatcher(store, webhook.NewStore(pool), nil, "", nil).WithExpiryGate(nil, 0, 0, 0)
	ctx := context.Background()
	account := testOotleAccount(t, testOotleAddress)

	// Before the restart: an invoice in the old resource, now overdue.
	before := newOotleWallet(&fakeOotleClient{account: account}, testOotleNetwork, "", mustOotleResource(testOldOotleResource))
	store.WithChainResolver(invoice.ChainOotle, before.invoiceAddress).WithOotleResource(testOldOotleResource)
	inv, _, err := store.CreateOrGetOn(ctx, invoice.ChainOotle, "order-old-resource", 1000, time.Hour)
	if err != nil {
		t.Fatalf("create invoice: %v", err)
	}
	if _, err := pool.Exec(ctx, `UPDATE invoices SET expires_at = now() - interval '10 minutes' WHERE id = $1`, inv.ID); err != nil {
		t.Fatalf("backdate expires_at: %v", err)
	}

	// After it: the gateway is configured with the native Tari resource.
	client := &syncOotleClient{account: account}
	logBuf := &syncBuffer{}
	prevLog := log.Writer()
	log.SetOutput(logBuf)
	t.Cleanup(func() { log.SetOutput(prevLog) })
	pollCtx, cancel := context.WithCancel(ctx)
	t.Cleanup(func() {
		cancel()
		time.Sleep(50 * time.Millisecond) // let the poll loop stop before the database closes
	})
	cfg := &config.Config{Network: testOotleNetwork, OotleResourceAddress: ootle.NativeTariResourceAddress}
	health, err := startOotle(pollCtx, client, cfg, 10*time.Millisecond, 0, store, watcher)
	if err != nil {
		t.Fatalf("startOotle() error = %v, want the gateway to start", err)
	}
	if logs := logBuf.String(); !strings.Contains(logs, "WARNING") || !strings.Contains(logs, inv.ID.String()) || !strings.Contains(logs, "TARIPAY_OOTLE_RESOURCE_ADDRESS") {
		t.Errorf("startup log does not warn about the invoice issued in another resource:\n%s", logs)
	}

	waitFor(t, "a few polls", func() bool { n, _ := client.calls(); return n >= 5 })
	if got := watcher.WalletCheckedAt(invoice.ChainOotle); !got.IsZero() {
		t.Errorf("WalletCheckedAt = %v, want no counted poll of the wrong resource", got)
	}
	if n, err := watcher.ExpireDue(ctx); err != nil || n != 0 {
		t.Errorf("ExpireDue() = %d, %v; want the invoice held", n, err)
	}
	if err := health(ctx); err == nil {
		t.Error("health = nil while open invoices were issued in another resource")
	}
	if _, _, err := store.CreateOrGetOn(ctx, invoice.ChainOotle, "order-new", 1000, time.Hour); !errors.Is(err, invoice.ErrAddressUnavailable) {
		t.Errorf("new Ootle invoice: error = %v, want ErrAddressUnavailable", err)
	}
	if _, listed := client.calls(); listed != 0 {
		t.Errorf("outputs were listed %d time(s) with the invoice's resource not polled", listed)
	}

	// The invoice is cancelled: polls count, and new invoices are in the new resource.
	if _, err := watcher.Cancel(ctx, inv.ID); err != nil {
		t.Fatalf("cancel: %v", err)
	}
	waitFor(t, "a poll that counts", func() bool { return !watcher.WalletCheckedAt(invoice.ChainOotle).IsZero() })
	waitFor(t, "a healthy poller", func() bool { return health(ctx) == nil })
	fresh, _, err := store.CreateOrGetOn(ctx, invoice.ChainOotle, "order-new", 1000, time.Hour)
	if err != nil || fresh.OotleResource != ootle.NativeTariResourceAddress {
		t.Errorf("new Ootle invoice = %+v, %v; want one in %s", fresh, err, ootle.NativeTariResourceAddress)
	}
}

// The gateway starts with Ootle switched off (TARIPAY_OOTLE_WALLETD_URL dropped on
// a redeploy) while an Ootle invoice is open. Nothing can check its payments, so it
// is held (eventwatcher), and the operator is told: a startup WARNING naming it,
// and GET /health failing with ootle_connected false, until it is closed. Then
// /health is healthy again, without ootle_connected, as on a gateway that never had
// Ootle invoices.
func TestOotleOff_ReportsOpenOotleInvoices(t *testing.T) {
	store, pool := newTestStore(t)
	ctx := context.Background()
	watcher := eventwatcher.NewWatcher(store, webhook.NewStore(pool), nil, "", nil)
	logBuf := captureLog(t)

	// No Ootle invoice open: nothing to report, and nothing can open one.
	if health := ootleOff(ctx, store.ListNonTerminal); health != nil {
		t.Errorf("ootleOff() with no Ootle invoice open returned a health check")
	}

	store.WithChainResolver(invoice.ChainOotle, func(paymentID string) (string, error) { return "otl-address-for-" + paymentID, nil })
	inv, _, err := store.CreateOrGetOn(ctx, invoice.ChainOotle, "order-ootle-off", 1000, time.Hour)
	if err != nil {
		t.Fatalf("create Ootle invoice: %v", err)
	}
	if _, _, err := store.CreateOrGetOn(ctx, invoice.ChainL1, "order-l1", 1000, time.Hour); err != nil {
		t.Fatalf("create layer-1 invoice: %v", err)
	}
	health := ootleOff(ctx, store.ListNonTerminal)
	if health == nil {
		t.Fatal("ootleOff() with an Ootle invoice open returned no health check")
	}
	if logs := logBuf.String(); !strings.Contains(logs, "WARNING") || !strings.Contains(logs, inv.ID.String()) || !strings.Contains(logs, "TARIPAY_OOTLE_WALLETD_URL") {
		t.Errorf("startup log does not warn about the open Ootle invoice:\n%s", logs)
	}

	srv := httptest.NewServer(newHandler(store, 30*time.Minute, pool, fakeWalletConnectivityOnline, health, nil, "test", testAPIToken, watcher.Cancel))
	t.Cleanup(srv.Close)
	getHealth := func() (int, map[string]any) {
		t.Helper()
		resp, err := http.Get(srv.URL + "/health")
		if err != nil {
			t.Fatalf("GET /health: %v", err)
		}
		defer func() { _ = resp.Body.Close() }()
		var fields map[string]any
		if err := json.NewDecoder(resp.Body).Decode(&fields); err != nil {
			t.Fatalf("decode /health: %v", err)
		}
		return resp.StatusCode, fields
	}
	if status, fields := getHealth(); status != http.StatusServiceUnavailable || fields["ootle_connected"] != false {
		t.Errorf("GET /health with an Ootle invoice open and Ootle off: status %d, body %v; want 503 with ootle_connected false", status, fields)
	}

	if _, err := watcher.Cancel(ctx, inv.ID); err != nil {
		t.Fatalf("cancel the Ootle invoice: %v", err)
	}
	if status, fields := getHealth(); status != http.StatusOK {
		t.Errorf("GET /health once no Ootle invoice is open: status %d, body %v; want 200", status, fields)
	} else if _, present := fields["ootle_connected"]; present {
		t.Errorf("GET /health once no Ootle invoice is open reports ootle_connected: %v", fields)
	}
}

// A wallet daemon on another network stops the gateway before anything is wired.
func TestStartOotle_WrongNetworkIsFatal(t *testing.T) {
	client := &syncOotleClient{account: testOotleAccount(t, testOotleAddress)}
	_, err := startOotle(context.Background(), client, &config.Config{Network: "mainnet", OotleResourceAddress: ootle.NativeTariResourceAddress}, time.Second, time.Second, nil, nil)
	if !errors.Is(err, config.ErrWrongNetwork) {
		t.Fatalf("startOotle() error = %v, want ErrWrongNetwork", err)
	}
}

// The Ootle resolver hands out an address only while the poller is healthy, and
// never asks the wallet daemon otherwise.
func TestGuardOotleResolver(t *testing.T) {
	watcher := eventwatcher.NewWatcher(nil, nil, nil, "", nil)
	var listErr error
	poller := watcher.NewOotlePoller(func(context.Context, func(*walletd.UTXO) bool) ([]walletd.UTXO, error) { return nil, listErr })
	interval := 15 * time.Second
	now := time.Now()
	health := ootlePollHealth(watcher, interval, func() time.Time { return now })
	resolved := 0
	resolve := guardOotleResolver(health, func(paymentID string) (string, error) {
		resolved++
		return "addr-" + paymentID, nil
	})

	if addr, err := resolve("p"); err == nil {
		t.Fatalf("resolve() before any poll = %q, want an error", addr)
	}
	if _, err := poller.Poll(context.Background()); err != nil {
		t.Fatalf("Poll() error = %v", err)
	}
	now = time.Now()
	if addr, err := resolve("p"); err != nil || addr != "addr-p" {
		t.Fatalf("resolve() after a complete poll = %q, %v; want addr-p", addr, err)
	}
	now = now.Add(ootleStaleAfter(interval) + time.Second)
	if addr, err := resolve("p"); err == nil {
		t.Fatalf("resolve() once polls are stale = %q, want an error", addr)
	}
	if resolved != 1 {
		t.Errorf("the address was resolved %d times, want only while healthy (1)", resolved)
	}
}

// A poll checks the daemon's account before listing: if the check fails nothing is
// listed and the poll does not count as a look at the wallet.
func TestOotleWallet_PollOutputsChecksFirst(t *testing.T) {
	client := &fakeOotleClient{account: testOotleAccount(t, testOotleAddress)}
	var open []*invoice.Invoice
	w := newOotleWallet(client, testOotleNetwork, "merchant", testNativeTari).
		withOpenInvoices(func(context.Context) ([]*invoice.Invoice, error) { return open, nil })
	watcher := eventwatcher.NewWatcher(nil, nil, nil, "", nil)
	poller := watcher.NewOotlePoller(w.pollOutputs)

	if _, err := poller.Poll(context.Background()); err != nil {
		t.Fatalf("Poll() error = %v", err)
	}
	checked := watcher.WalletCheckedAt(invoice.ChainOotle)
	if checked.IsZero() || client.listedAccount() != componentOf(t, testOotleAddress) {
		t.Fatalf("first poll: checked at %v, listed account %q", checked, client.listedAccount())
	}
	issued, err := w.invoiceAddress("payment-1")
	if err != nil {
		t.Fatalf("invoiceAddress() error = %v", err)
	}
	open = []*invoice.Invoice{{ID: uuid.New(), Chain: invoice.ChainOotle, Address: issued}}

	// The daemon now serves another account, and an invoice for the old one is open.
	client.listReq = nil
	client.account = testOotleAccount(t, testOtherOotleAddress)
	if _, err := poller.Poll(context.Background()); err == nil || !strings.Contains(err.Error(), componentOf(t, testOtherOotleAddress)) {
		t.Errorf("Poll() after the account changed: error = %v, want the account check's", err)
	}
	if client.listReq != nil {
		t.Errorf("the poll listed account %q after the check failed", client.listedAccount())
	}
	if got := watcher.WalletCheckedAt(invoice.ChainOotle); !got.Equal(checked) {
		t.Errorf("WalletCheckedAt = %v after a failed check, want %v", got, checked)
	}
}

// A wallet daemon that keeps failing is logged when the poll loop starts failing
// and when it recovers, not on every poll (the layer-1 checks' failureLog), and
// every poll still runs with its own deadline.
func TestRunOotlePollLoop_LogsARepeatedFailureOnce(t *testing.T) {
	logged := captureLog(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var mu sync.Mutex
	calls, noDeadline := 0, 0
	poll := func(ctx context.Context) (int, error) {
		mu.Lock()
		defer mu.Unlock()
		calls++
		if _, ok := ctx.Deadline(); !ok {
			noDeadline++
		}
		if calls <= 5 {
			return 0, errors.New("ootle wallet daemon check: connection refused")
		}
		return 0, nil
	}
	done := make(chan struct{})
	go func() {
		runOotlePollLoop(ctx, poll, time.Millisecond)
		close(done)
	}()
	for deadline := time.Now().Add(5 * time.Second); ; time.Sleep(time.Millisecond) {
		mu.Lock()
		n := calls
		mu.Unlock()
		if n >= 7 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("the loop polled %d time(s) in 5s", n)
		}
	}
	cancel()
	<-done

	if noDeadline != 0 {
		t.Errorf("%d poll(s) ran without a deadline", noDeadline)
	}
	lines := strings.Split(strings.TrimSpace(logged.String()), "\n")
	if len(lines) != 2 || !strings.Contains(lines[0], "gateway: ootle poll loop: ootle wallet daemon check: connection refused") || !strings.Contains(lines[1], "gateway: ootle poll loop: succeeding again") || !strings.Contains(lines[1], "4 repeat(s) not logged") {
		t.Errorf("five failures then success logged:\n%s\nwant the first failure and the recovery only", logged.String())
	}
}

// probingOotleClient is a syncOotleClient whose daemon answers the gateway's
// anonymous-auth probe (walletd.Client.AnonymousAuthAccepted).
type probingOotleClient struct {
	*syncOotleClient
	open   bool
	err    error
	probes int
}

func (p *probingOotleClient) AnonymousAuthAccepted(context.Context) (bool, error) {
	p.probes++
	return p.open, p.err
}

// A wallet daemon with authentication "none" gives anyone who can reach it any
// permission, spending included. At startup the gateway asks the daemon whether it
// hands out tokens without credentials, whether or not the gateway has an API key
// itself, and logs INSECURE if it does. A daemon that refuses is not warned about;
// one that cannot be asked is logged as unchecked, and Ootle starts either way.
func TestStartOotle_WarnsWhenTheDaemonAsksForNoCredentials(t *testing.T) {
	store, pool := newTestStore(t)
	for _, tc := range []struct {
		name     string
		apiKey   string
		open     bool
		err      error
		insecure bool
		warning  bool
	}{
		{"none mode, no key", "", true, nil, true, false},
		{"none mode, with a key", "a-key", true, nil, true, false},
		{"authentication on", "a-key", false, nil, false, false},
		{"cannot ask", "a-key", false, errors.New("connection refused"), false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			watcher := eventwatcher.NewWatcher(store, webhook.NewStore(pool), nil, "", nil)
			client := &probingOotleClient{
				syncOotleClient: &syncOotleClient{account: testOotleAccount(t, testOotleAddress)},
				open:            tc.open,
				err:             tc.err,
			}
			logBuf := &syncBuffer{}
			prevLog := log.Writer()
			log.SetOutput(logBuf)
			defer log.SetOutput(prevLog)
			ctx, cancel := context.WithCancel(context.Background())
			defer func() {
				cancel()
				time.Sleep(50 * time.Millisecond) // let the poll loop stop
			}()
			cfg := &config.Config{Network: testOotleNetwork, OotleResourceAddress: ootle.NativeTariResourceAddress, OotleWalletdAPIKey: tc.apiKey}
			if _, err := startOotle(ctx, client, cfg, time.Hour, 0, store, watcher); err != nil {
				t.Fatalf("startOotle() error = %v, want the gateway to start", err)
			}
			if client.probes != 1 {
				t.Errorf("the daemon was probed %d time(s), want once", client.probes)
			}
			logs := logBuf.String()
			if got := strings.Contains(logs, "gateway: INSECURE: the Ootle wallet daemon gave the gateway a token without any credentials"); got != tc.insecure {
				t.Errorf("INSECURE logged: %v, want %v:\n%s", got, tc.insecure, logs)
			}
			if got := strings.Contains(logs, "gateway: WARNING: could not check whether the Ootle wallet daemon asks for credentials"); got != tc.warning {
				t.Errorf("unchecked WARNING logged: %v, want %v:\n%s", got, tc.warning, logs)
			}
			if !strings.Contains(logs, "ootle invoices enabled") {
				t.Errorf("Ootle did not start:\n%s", logs)
			}
		})
	}
}
