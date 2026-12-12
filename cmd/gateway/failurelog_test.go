package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/Jagtech-Services/go-tari-grpc-lib/v3/tari_generated"

	"github.com/Jagtech-Services/taripay-gateway/internal/eventwatcher"
	"github.com/Jagtech-Services/taripay-gateway/internal/webhook"
)

// logLines splits captured log output into its lines, without the trailing empty
// one.
func logLines(s string) []string {
	s = strings.TrimSuffix(s, "\n")
	if s == "" {
		return nil
	}
	return strings.Split(s, "\n")
}

func TestFailureLog_LogsChangesAndRemindersOnly(t *testing.T) {
	logged := captureLog(t)
	now := time.Date(2026, 12, 11, 22, 46, 0, 0, time.UTC)
	l := newFailureLog("gateway: wallet check")
	l.now = func() time.Time { return now }

	l.fail("connection refused", "connection refused")
	for i := 0; i < 5; i++ {
		now = now.Add(2 * time.Second)
		l.fail("connection refused", "connection refused")
	}
	if got := logLines(logged.String()); len(got) != 1 || !strings.HasSuffix(got[0], "gateway: wallet check: connection refused") {
		t.Fatalf("after six identical failures, logged %q; want the first only", got)
	}

	// A different failure is logged at once.
	now = now.Add(2 * time.Second)
	l.fail("deadline exceeded", "deadline exceeded")
	got := logLines(logged.String())
	if len(got) != 2 || !strings.Contains(got[1], "gateway: wallet check: deadline exceeded (failing since 2026-12-11T22:46:00Z; 5 repeat(s) not logged)") {
		t.Fatalf("after a change, logged %q", got)
	}

	// The same failure again is logged once failureLogEvery has passed.
	now = now.Add(failureLogEvery - time.Second)
	l.fail("deadline exceeded", "deadline exceeded")
	if got := logLines(logged.String()); len(got) != 2 {
		t.Fatalf("before the reminder is due, logged %q", got)
	}
	now = now.Add(time.Second)
	l.fail("deadline exceeded", "deadline exceeded")
	got = logLines(logged.String())
	if len(got) != 3 || !strings.Contains(got[2], "deadline exceeded (failing since 2026-12-11T22:46:00Z; 1 repeat(s) not logged)") {
		t.Fatalf("reminder: logged %q", got)
	}

	// Success ends the run, once.
	now = now.Add(time.Minute)
	l.ok()
	l.ok()
	got = logLines(logged.String())
	if len(got) != 4 || !strings.Contains(got[3], "gateway: wallet check: succeeding again (failing since 2026-12-11T22:46:00Z)") {
		t.Fatalf("recovery: logged %q", got)
	}

	// A new run starts afresh.
	l.fail("connection refused", "connection refused")
	got = logLines(logged.String())
	if len(got) != 5 || !strings.HasSuffix(got[4], "gateway: wallet check: connection refused") {
		t.Fatalf("new run: logged %q", got)
	}
}

// The key decides what counts as the same failure; the message logged is the
// latest one.
func TestFailureLog_KeyDecidesSameness(t *testing.T) {
	logged := captureLog(t)
	l := newFailureLog("gateway: health: ootle")
	l.fail("ootle", "no complete poll since 22:49:48 (1m58s ago)")
	l.fail("ootle", "no complete poll since 22:49:48 (2m7s ago)")
	if got := logLines(logged.String()); len(got) != 1 {
		t.Fatalf("logged %q; want one line for one failure", got)
	}
}

func TestFailureLog_NothingLoggedWithoutFailures(t *testing.T) {
	logged := captureLog(t)
	l := newFailureLog("gateway: wallet check")
	l.ok()
	if logged.Len() != 0 {
		t.Fatalf("logged %q", logged)
	}
}

// A health probe every few seconds must not write a line per probe while the
// wallet is unreachable.
func TestHealth_RepeatedWalletFailureIsLoggedOnce(t *testing.T) {
	logged := captureLog(t)
	down := func() (*tari_generated.CheckConnectivityResponse, error) {
		return nil, errors.New("rpc error: code = Unavailable desc = connection refused")
	}
	// Each probe's Ootle error carries a new age, as the real ones do.
	probes := 0
	srv := httptest.NewServer(newHandler(nil, 30*time.Minute, nil, down, func(context.Context) error {
		probes++
		return &eventwatcher.HealthError{Kind: "polls stale", Err: fmt.Errorf("ootle: no complete poll of the Ootle wallet daemon since 22:49:48 (%ds ago)", 110+probes)}
	}, nil, "test", testAPIToken, nil))
	defer srv.Close()

	for i := 0; i < 5; i++ {
		resp, err := http.Get(srv.URL + "/health")
		if err != nil {
			t.Fatalf("GET /health: %v", err)
		}
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusServiceUnavailable {
			t.Fatalf("GET /health = %d, want 503", resp.StatusCode)
		}
	}
	for _, want := range []string{"gateway: health: wallet connectivity check: ", "gateway: health: ootle: "} {
		if n := strings.Count(logged.String(), want); n != 1 {
			t.Errorf("%q logged %d time(s) over five probes, want 1:\n%s", want, n, logged)
		}
	}
}

// The event stream's reconnect loop and the periodic timer run the same check;
// sharing its loggedCheck, a wallet that stays down is reported once between
// them, and a pass cut short by shutdown is not reported at all.
func TestLoggedCheck_CallersShareOneLog(t *testing.T) {
	logged := captureLog(t)
	failing := true
	check := loggedCheck{
		run: func(context.Context) (int, error) {
			if failing {
				return 0, errors.New("eventwatcher: reconcile incomplete: could not read the wallet's state: connection refused (2 open layer-1 invoice(s) not looked up)")
			}
			return 2, nil
		},
		log: newFailureLog("gateway: wallet check"),
	}
	ctx := context.Background()
	for i := 0; i < 4; i++ { // reconnect attempts and timer ticks alike
		_, _ = check.do(ctx)
	}
	if n := len(logLines(logged.String())); n != 1 {
		t.Fatalf("logged %d line(s) for four identical failures, want 1:\n%s", n, logged)
	}

	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	failing = false
	_, _ = check.do(cancelled)
	if n := len(logLines(logged.String())); n != 1 {
		t.Fatalf("a pass during shutdown was reported:\n%s", logged)
	}
	_, _ = check.do(ctx)
	if got := logLines(logged.String()); len(got) != 2 || !strings.Contains(got[1], "gateway: wallet check: succeeding again (failing since ") || !strings.Contains(got[1], "3 repeat(s) not logged") {
		t.Fatalf("recovery: logged %q", got)
	}
}

// GET /health keys the Ootle and layer-1-check failures it logs on their kind
// (eventwatcher.HealthError): a failure whose age changes on every probe is logged
// once, a change of reason at once, and the end of the failure once.
func TestHealth_ANewKindOfFailureIsLoggedAtOnce(t *testing.T) {
	logged := captureLog(t)
	probe, ootleKind, l1Kind := 0, "polls stale", "stuck"
	failing := true
	srv := httptest.NewServer(newHandler(nil, 30*time.Minute, nil, fakeWalletConnectivityOnline,
		func(context.Context) error {
			if !failing {
				return nil
			}
			return &eventwatcher.HealthError{Kind: ootleKind, Err: fmt.Errorf("ootle: %s (%ds ago)", ootleKind, 100+probe)}
		},
		func() error {
			if !failing {
				return nil
			}
			return &eventwatcher.HealthError{Kind: l1Kind, Err: fmt.Errorf("no layer-1 wallet check has counted for expiry (%dm0s ago): %s", 40+probe, l1Kind)}
		}, "test", testAPIToken, nil))
	defer srv.Close()
	get := func() {
		t.Helper()
		probe++
		resp, err := http.Get(srv.URL + "/health")
		if err != nil {
			t.Fatalf("GET /health: %v", err)
		}
		_ = resp.Body.Close()
	}
	count := func(prefix string) int { return strings.Count(logged.String(), prefix) }
	const ootleLine, l1Line = "gateway: health: ootle: ", "gateway: health: layer-1 wallet checks: "

	for i := 0; i < 3; i++ {
		get()
	}
	if count(ootleLine) != 1 || count(l1Line) != 1 {
		t.Fatalf("three probes, one reason each: %d Ootle and %d layer-1 line(s), want 1 and 1:\n%s", count(ootleLine), count(l1Line), logged)
	}
	ootleKind, l1Kind = "polls not counting", "catching up"
	get()
	get()
	if count(ootleLine) != 2 || count(l1Line) != 2 {
		t.Fatalf("after the reasons changed: %d Ootle and %d layer-1 line(s), want 2 and 2:\n%s", count(ootleLine), count(l1Line), logged)
	}
	if !strings.Contains(logged.String(), "polls not counting") || !strings.Contains(logged.String(), "catching up") {
		t.Errorf("the new reasons are not in the log:\n%s", logged)
	}
	failing = false
	get()
	get()
	for _, want := range []string{ootleLine + "succeeding again", l1Line + "succeeding again"} {
		if n := count(want); n != 1 {
			t.Errorf("%q logged %d time(s) after recovery, want 1:\n%s", want, n, logged)
		}
	}
}

// syncLog sends the standard logger's output to a buffer the test can read while
// a goroutine logs, for the rest of the test.
func syncLog(t *testing.T) *syncBuffer {
	t.Helper()
	logged := &syncBuffer{}
	prev := log.Writer()
	log.SetOutput(logged)
	t.Cleanup(func() { log.SetOutput(prev) })
	return logged
}

// The expiry sweep runs once a minute; while the database is down every sweep
// fails the same way, and that is logged once, then once more when it recovers,
// not on every sweep. Invoices a sweep expires are still logged, even by a sweep
// that also failed on some.
func TestRunTTLSweepLoop_RepeatedFailureIsLoggedOnce(t *testing.T) {
	logged := syncLog(t)
	var calls atomic.Int32
	sweep := func(context.Context) (int, error) {
		switch n := calls.Add(1); {
		case n <= 5:
			return 0, errors.New("eventwatcher: expire due: failed to connect to the database: connection refused")
		case n == 6:
			return 2, errors.New("eventwatcher: expire due: 1 invoice(s) could not be decided and are left for the next sweep (first: invoice 1: refused)")
		default:
			return 0, nil
		}
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		runTTLSweepLoop(ctx, sweep, time.Millisecond)
	}()
	waitFor(t, "eight sweeps", func() bool { return calls.Load() >= 8 })
	cancel()
	<-done

	out := logged.String()
	for want, n := range map[string]int{
		"gateway: ttl sweep loop: eventwatcher: expire due: failed to connect":      1,
		"gateway: ttl sweep loop: eventwatcher: expire due: 1 invoice(s) could not": 1,
		"gateway: ttl sweep loop: expired 2 invoice(s)":                             1,
		"gateway: ttl sweep loop: succeeding again (failing since ":                 1,
	} {
		if got := strings.Count(out, want); got != n {
			t.Errorf("%q logged %d time(s), want %d:\n%s", want, got, n, out)
		}
	}
	if n := len(logLines(out)); n != 4 {
		t.Errorf("%d line(s) over %d sweeps, want 4:\n%s", n, calls.Load(), out)
	}
}

// The webhook worker looks at its queue every interval and on every nudge; while
// the database is down that fails every time, and the gateway's worker logs it
// once, not on every pass.
func TestNewWebhookWorker_RepeatedPassFailureIsLoggedOnce(t *testing.T) {
	logged := syncLog(t)
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	addr := ln.Addr().String()
	_ = ln.Close() // nothing listens there now: every connection is refused
	pool, err := pgxpool.New(context.Background(), "postgres://u:p@"+addr+"/db?sslmode=disable&connect_timeout=2")
	if err != nil {
		t.Fatalf("pgxpool.New: %v", err)
	}
	t.Cleanup(pool.Close)
	worker := newWebhookWorker(webhook.NewStore(pool), webhook.NewSender("secret"), "https://shop.example/webhook")

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		worker.Run(ctx, time.Millisecond)
	}()
	waitFor(t, "the first failed pass", func() bool {
		return strings.Contains(logged.String(), "webhook: worker: claim next delivery")
	})
	for i := 0; i < 20; i++ { // a nudge is a pass too
		worker.Nudge()
		time.Sleep(time.Millisecond)
	}
	cancel()
	<-done
	if n := strings.Count(logged.String(), "webhook: worker: claim next delivery"); n != 1 {
		t.Errorf("a failed pass logged %d time(s) over 20 nudges and as many ticks, want 1:\n%s", n, logged)
	}
}

// A wallet that answers GET /health's check but is not Online (not connected to
// its base node) fails the check: /health reports it down, so the log names its
// status, and recovery is logged once, when the wallet is Online again, not when
// it first answers.
func TestHealth_WalletNotOnlineIsLoggedAsAFailure(t *testing.T) {
	logged := captureLog(t)
	type step struct {
		name   string
		resp   *tari_generated.CheckConnectivityResponse
		err    error
		online bool
		// newLine is a fragment of the one line the step should log, "" for none.
		newLine string
	}
	status := func(s tari_generated.CheckConnectivityResponse_OnlineStatus) *tari_generated.CheckConnectivityResponse {
		return &tari_generated.CheckConnectivityResponse{Status: s}
	}
	steps := []step{
		{name: "unreachable", err: errors.New("rpc error: code = Unavailable desc = connection refused"), newLine: "rpc error: code = Unavailable desc = connection refused"},
		{name: "Offline", resp: status(tari_generated.CheckConnectivityResponse_Offline), newLine: "the wallet reports its connectivity status as Offline, not Online"},
		{name: "Offline again", resp: status(tari_generated.CheckConnectivityResponse_Offline)},
		{name: "Connecting", resp: status(tari_generated.CheckConnectivityResponse_Connecting), newLine: "the wallet reports its connectivity status as Connecting, not Online"},
		{name: "Online", resp: status(tari_generated.CheckConnectivityResponse_Online), online: true, newLine: "succeeding again (failing since "},
		{name: "Online again", resp: status(tari_generated.CheckConnectivityResponse_Online), online: true},
	}
	var current step
	wallet := func() (*tari_generated.CheckConnectivityResponse, error) { return current.resp, current.err }
	// With a database, the Online step is also the first answer of 200; without
	// one every answer is 503, and only the wallet's part of it is checked.
	var pool *pgxpool.Pool
	if dsn := os.Getenv("TARIPAY_TEST_POSTGRES_DSN"); dsn != "" {
		var err error
		if pool, err = pgxpool.New(context.Background(), dsn); err != nil {
			t.Fatalf("pgxpool.New: %v", err)
		}
		defer pool.Close()
	}
	srv := httptest.NewServer(newHealthEndpoint(pool, wallet, nil, nil, "test"))
	defer srv.Close()

	const prefix = "gateway: health: wallet connectivity check: "
	before := 0
	for _, s := range steps {
		current = s
		status, got, _ := getHealth(t, srv.URL, 5*time.Second)
		if got.WalletConnected != s.online {
			t.Errorf("%s: wallet_connected = %v, want %v", s.name, got.WalletConnected, s.online)
		}
		want := http.StatusServiceUnavailable
		if pool != nil && s.online {
			want = http.StatusOK
		}
		if status != want {
			t.Errorf("%s: status = %d, want %d (database: %v)", s.name, status, want, pool != nil)
		}
		lines := logLines(logged.String())
		added := lines[before:]
		before = len(lines)
		switch {
		case s.newLine == "" && len(added) != 0:
			t.Errorf("%s: logged %q, want nothing", s.name, added)
		case s.newLine != "" && (len(added) != 1 || !strings.Contains(added[0], prefix+s.newLine)):
			t.Errorf("%s: logged %q, want one line containing %q", s.name, added, prefix+s.newLine)
		}
	}
	if n := strings.Count(logged.String(), "succeeding again"); n != 1 {
		t.Errorf("%q logged %d time(s), want 1 (at the Online step):\n%s", "succeeding again", n, logged)
	}
}

// A wallet that is Offline from the first check is logged once, with its status,
// however many probes follow.
func TestHealth_WalletOfflineFromTheStartIsLoggedOnce(t *testing.T) {
	logged := captureLog(t)
	wallet := func() (*tari_generated.CheckConnectivityResponse, error) {
		return &tari_generated.CheckConnectivityResponse{Status: tari_generated.CheckConnectivityResponse_Offline}, nil
	}
	srv := httptest.NewServer(newHealthEndpoint(nil, wallet, nil, nil, "test"))
	defer srv.Close()
	for i := 0; i < 4; i++ {
		if _, got, _ := getHealth(t, srv.URL, 5*time.Second); got.WalletConnected {
			t.Fatalf("probe %d: wallet_connected = true for an Offline wallet", i)
		}
	}
	got := logLines(logged.String())
	if len(got) != 1 || !strings.HasSuffix(got[0], "gateway: health: wallet connectivity check: the wallet reports its connectivity status as Offline, not Online") {
		t.Fatalf("four probes of an Offline wallet logged %q, want one line naming its status", got)
	}
}
