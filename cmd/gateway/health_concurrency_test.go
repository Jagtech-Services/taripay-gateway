package main

import (
	"context"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"sync"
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
