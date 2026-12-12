package main

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/Jagtech-Services/go-tari-grpc-lib/v3/tari_generated"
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
	srv := httptest.NewServer(newHandler(nil, 30*time.Minute, nil, down, func(context.Context) error {
		return errors.New("ootle: no complete poll of the Ootle wallet daemon yet")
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
