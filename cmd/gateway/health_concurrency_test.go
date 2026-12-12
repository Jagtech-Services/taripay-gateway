package main

import (
	"context"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/Jagtech-Services/go-tari-grpc-lib/v3/tari_generated"
)

// shortHealthBudget shortens healthCheckTimeout for one test and returns it. The
// restore is registered before the test's server, so it runs after the server
// has closed (cleanups run last-in, first-out) and no handler still reads it.
func shortHealthBudget(t *testing.T) time.Duration {
	t.Helper()
	prev := healthCheckTimeout
	healthCheckTimeout = 500 * time.Millisecond
	t.Cleanup(func() { healthCheckTimeout = prev })
	return healthCheckTimeout
}

// walletTimingOut behaves like production's getWalletConnectivity against a wedged
// wallet: it uses its whole budget, then fails.
func walletTimingOut(budget time.Duration) getWalletConnectivityFunc {
	return func() (*tari_generated.CheckConnectivityResponse, error) {
		time.Sleep(budget)
		return nil, context.DeadlineExceeded
	}
}

// wedgedPostgres returns a pool whose server accepts TCP connections and never
// answers, so Ping blocks until its context is done.
func wedgedPostgres(t *testing.T) *pgxpool.Pool {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	var mu sync.Mutex
	var conns []net.Conn
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			mu.Lock()
			conns = append(conns, c)
			mu.Unlock()
		}
	}()
	t.Cleanup(func() {
		_ = ln.Close()
		mu.Lock()
		defer mu.Unlock()
		for _, c := range conns {
			_ = c.Close()
		}
	})
	pool, err := pgxpool.New(context.Background(), "postgres://u:p@"+ln.Addr().String()+"/db?sslmode=disable")
	if err != nil {
		t.Fatalf("pgxpool.New: %v", err)
	}
	t.Cleanup(pool.Close)
	return pool
}

func getHealth(t *testing.T, url string, clientTimeout time.Duration) (int, healthResponse, time.Duration) {
	t.Helper()
	client := &http.Client{Timeout: clientTimeout}
	start := time.Now()
	resp, err := client.Get(url + "/health")
	elapsed := time.Since(start)
	if err != nil {
		t.Fatalf("GET /health after %v: %v", elapsed, err)
	}
	defer resp.Body.Close()
	var got healthResponse
	if err := json.NewDecoder(resp.Body).Decode(&got); err != nil {
		t.Fatalf("decode /health: %v", err)
	}
	return resp.StatusCode, got, elapsed
}

// A wallet that uses its whole budget does not make a reachable database look
// down: the database check has a budget of its own, not what the wallet left.
func TestHealth_SlowWalletDoesNotFailTheDatabase(t *testing.T) {
	dsn := os.Getenv("TARIPAY_TEST_POSTGRES_DSN")
	if dsn == "" {
		t.Skip("SKIP: TARIPAY_TEST_POSTGRES_DSN not set, no live Postgres to test against")
	}
	budget := shortHealthBudget(t)
	pool, err := pgxpool.New(context.Background(), dsn)
	if err != nil {
		t.Fatalf("pgxpool.New: %v", err)
	}
	t.Cleanup(pool.Close)
	srv := httptest.NewServer(newHandler(nil, 30*time.Minute, pool, walletTimingOut(budget), nil, nil, "test", testAPIToken, nil))
	t.Cleanup(srv.Close)

	status, got, _ := getHealth(t, srv.URL, 4*budget)
	if status != http.StatusServiceUnavailable || got.WalletConnected {
		t.Errorf("status = %d, wallet_connected = %v; want 503 and false", status, got.WalletConnected)
	}
	if !got.DBConnected {
		t.Error("db_connected = false although the database is reachable: the slow wallet used up the database's budget")
	}
}

// With the wallet and the database both wedged, the answer arrives after about one
// budget, not two (which would miss a 5-second probe with the 3-second default),
// and not never.
func TestHealth_WalletAndDatabaseAreCheckedConcurrently(t *testing.T) {
	budget := shortHealthBudget(t)
	srv := httptest.NewServer(newHandler(nil, 30*time.Minute, wedgedPostgres(t), walletTimingOut(budget), nil, nil, "test", testAPIToken, nil))
	t.Cleanup(srv.Close)

	status, got, elapsed := getHealth(t, srv.URL, 4*budget)
	if status != http.StatusServiceUnavailable || got.WalletConnected || got.DBConnected {
		t.Errorf("status = %d, wallet_connected = %v, db_connected = %v; want 503, false, false", status, got.WalletConnected, got.DBConnected)
	}
	if limit := budget * 3 / 2; elapsed > limit {
		t.Errorf("/health answered after %v, want at most %v: the checks must run side by side, each within its budget", elapsed, limit)
	}
}

// Requests that arrive while a health check is running share it: N concurrent
// GET /health requests make one wallet call between them, and all get its
// answer. Nothing is kept afterwards: a request that arrives once the check has
// finished makes a new call.
func TestHealth_ConcurrentRequestsShareOneCheck(t *testing.T) {
	var calls atomic.Int32
	release := make(chan struct{})
	wallet := func() (*tari_generated.CheckConnectivityResponse, error) {
		calls.Add(1)
		<-release
		return &tari_generated.CheckConnectivityResponse{Status: tari_generated.CheckConnectivityResponse_Online}, nil
	}
	endpoint := newHealthEndpoint(nil, wallet, nil, nil, "test")
	const n = 10
	var joined atomic.Int32
	allJoined := make(chan struct{})
	endpoint.shared.joined = func() {
		if joined.Add(1) == n-1 {
			close(allJoined)
		}
	}
	srv := httptest.NewServer(endpoint)
	t.Cleanup(srv.Close)

	type answer struct {
		status int
		body   healthResponse
		err    error
	}
	answers := make(chan answer, n)
	get := func() answer {
		resp, err := http.Get(srv.URL)
		if err != nil {
			return answer{err: err}
		}
		defer func() { _ = resp.Body.Close() }()
		var body healthResponse
		err = json.NewDecoder(resp.Body).Decode(&body)
		return answer{status: resp.StatusCode, body: body, err: err}
	}
	for i := 0; i < n; i++ {
		go func() { answers <- get() }()
	}
	// One request is checking the wallet; the other n-1 have joined its check.
	select {
	case <-allJoined:
	case <-time.After(5 * time.Second):
		t.Fatalf("after 5s, %d of %d requests had joined the running check (wallet calls: %d)", joined.Load(), n-1, calls.Load())
	}
	close(release)
	for i := 0; i < n; i++ {
		a := <-answers
		if a.err != nil {
			t.Fatalf("GET /health: %v", a.err)
		}
		// No database in this test: 503, with the wallet reported connected.
		if a.status != http.StatusServiceUnavailable || !a.body.WalletConnected || a.body.DBConnected {
			t.Errorf("answer %d: status %d, wallet_connected %v, db_connected %v; want 503, true, false", i, a.status, a.body.WalletConnected, a.body.DBConnected)
		}
	}
	if got := calls.Load(); got != 1 {
		t.Fatalf("%d concurrent requests made %d wallet call(s), want 1", n, got)
	}

	// The check has finished: the next request checks again.
	if a := get(); a.err != nil || !a.body.WalletConnected {
		t.Fatalf("GET /health after the check: %+v", a)
	}
	if got := calls.Load(); got != 2 {
		t.Errorf("a request after the shared check finished made %d wallet call(s) in all, want 2 (a new check)", got)
	}
}
