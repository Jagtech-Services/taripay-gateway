package main

import (
	"errors"
	"log"
	"net"
	"net/http"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/Jagtech-Services/go-tari-lib/v3/address"
)

// setUpTestLogging runs setUpLogging, as main does, with a buffer standing in for
// stderr, and puts the standard logger's previous output back when the test ends.
func setUpTestLogging(t *testing.T) *syncBuffer {
	t.Helper()
	stderr := &syncBuffer{}
	prev := log.Writer()
	t.Cleanup(func() { log.SetOutput(prev) })
	setUpLogging(stderr)
	return stderr
}

// TestSetUpLogging_KeepsEachEntryOnOneLine checks the writer setUpLogging installs:
// an entry with line breaks inside it, such as pgx's connection error, comes out
// as one line that still starts with its timestamp and keeps all its text, and a
// normal entry comes out exactly as the standard logger wrote it.
func TestSetUpLogging_KeepsEachEntryOnOneLine(t *testing.T) {
	stderr := setUpTestLogging(t)
	pgxErr := errors.New("failed to connect to `user=taripay database=taripay_e2e`:\n\t127.0.0.1:55434 (127.0.0.1): dial error: dial tcp 127.0.0.1:55434: connect: connection refused")
	log.Printf("gateway: wallet check: %v", pgxErr)
	log.Printf("gateway: shutting down")

	lines := logLines(stderr.String())
	if len(lines) != 2 {
		t.Fatalf("two entries were logged as %d lines, want 2:\n%s", len(lines), stderr.String())
	}
	const joined = " gateway: wallet check: failed to connect to `user=taripay database=taripay_e2e`: | 127.0.0.1:55434 (127.0.0.1): dial error: dial tcp 127.0.0.1:55434: connect: connection refused"
	if !logTimestamp.MatchString(lines[0]) || !strings.HasSuffix(lines[0], joined) {
		t.Errorf("multi-line entry logged as %q, want a timestamp then%s", lines[0], joined)
	}
	if !logTimestamp.MatchString(lines[1]) || !strings.HasSuffix(lines[1], " gateway: shutting down") {
		t.Errorf("one-line entry logged as %q, want a timestamp then gateway: shutting down", lines[1])
	}
}

// logTimestamp matches the date and time the standard logger puts at the start
// of every line (log.LstdFlags).
var logTimestamp = regexp.MustCompile(`^\d{4}/\d{2}/\d{2} \d{2}:\d{2}:\d{2} `)

// TestNewHTTPServer_LogsAHandlerPanicOnOneLine serves a handler that panics with
// the server main uses. net/http recovers the panic and logs it with its stack
// trace, dozens of lines, through the server's ErrorLog; with the writer main
// installs, that is one line.
func TestNewHTTPServer_LogsAHandlerPanicOnOneLine(t *testing.T) {
	stderr := setUpTestLogging(t)
	srv := newHTTPServer("127.0.0.1:0", http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		panic("test handler panic")
	}))
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(func() { _ = srv.Close() })

	// The panic closes the connection, so the request itself fails.
	if resp, err := http.Get("http://" + lis.Addr().String() + "/"); err == nil {
		_ = resp.Body.Close()
	}
	deadline := time.Now().Add(10 * time.Second)
	for !strings.Contains(stderr.String(), "test handler panic") && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}

	out := stderr.String()
	lines := logLines(out)
	if len(lines) != 1 {
		t.Fatalf("the panic was logged as %d lines, want 1:\n%s", len(lines), out)
	}
	for _, want := range []string{"http: panic serving 127.0.0.1:", ": test handler panic | goroutine ", " | net/http.(*conn).serve"} {
		if !strings.Contains(lines[0], want) {
			t.Errorf("the panic's line does not contain %q:\n%s", want, lines[0])
		}
	}
	if !logTimestamp.MatchString(lines[0]) {
		t.Errorf("the panic's line does not start with a timestamp:\n%s", lines[0])
	}
}

// TestGatewayMain_LogsEveryEntryOnOneLine runs main itself, as the Esmeralda test
// rig did when Postgres was down: against a stand-in wallet it passes the wallet
// checks, then fails to reach a database at either of two addresses where nothing
// listens. pgx reports that on three lines (one per address it tried); main must
// log it, and every other entry, as one line that starts with its timestamp.
func TestGatewayMain_LogsEveryEntryOnOneLine(t *testing.T) {
	srv, caFile := startTestTLSWallet(t, address.MainNet)
	first, second := unusedLocalAddr(t), unusedLocalAddr(t)

	out, err := runGatewayMain(t,
		"TARIPAY_NETWORK=mainnet",
		"TARIPAY_WALLET_GRPC_ADDR="+srv.Addr,
		"TARIPAY_WALLET_GRPC_USERNAME="+testWalletUser,
		"TARIPAY_WALLET_GRPC_PASSWORD="+testWalletPassword,
		"TARIPAY_WALLET_GRPC_TLS_CA_FILE="+caFile,
		"TARIPAY_WALLET_GRPC_TLS_SERVER_NAME=localhost",
		"TARIPAY_HTTP_LISTEN_ADDR=127.0.0.1:0",
		"TARIPAY_POSTGRES_DSN=postgres://taripay@"+first+","+second+"/taripay?sslmode=disable&connect_timeout=5",
	)
	if err == nil {
		t.Errorf("main exited cleanly, want it to stop at the missing database")
	}

	var dbLine string
	for _, line := range logLines(out) {
		if !logTimestamp.MatchString(line) {
			t.Errorf("line does not start with a timestamp, so it is part of a split entry: %q\nfull output:\n%s", line, out)
		}
		if strings.Contains(line, "gateway: db: ") {
			dbLine = line
		}
	}
	for _, want := range []string{
		"gateway: db: ping: failed to connect to `user=taripay database=taripay`: | " + first + " (127.0.0.1): dial error: ",
		" | " + second + " (127.0.0.1): dial error: ",
	} {
		if !strings.Contains(dbLine, want) {
			t.Errorf("the database error's line does not contain %q:\n%s\nfull output:\n%s", want, dbLine, out)
		}
	}
}
