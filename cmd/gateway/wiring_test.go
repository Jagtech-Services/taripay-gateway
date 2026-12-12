package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/http"
	"net/http/httptest"
	"regexp"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Jagtech-Services/taripay-gateway/internal/eventwatcher"
)

// fakeLayer1 is the layer-1 watcher as startLayer1Checks drives it: it counts
// calls, and its event stream stays open until the context ends.
type fakeLayer1 struct {
	mu    sync.Mutex
	calls map[string]int
	// reconcileErr, if set, is what every Reconcile returns.
	reconcileErr error
	sinces       []time.Time
	// atFirstRun is what had been called when the stream was first opened.
	atFirstRun map[string]int
}

func newFakeLayer1() *fakeLayer1 { return &fakeLayer1{calls: map[string]int{}} }

func (f *fakeLayer1) note(name string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls[name]++
}

func (f *fakeLayer1) counts() map[string]int {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make(map[string]int, len(f.calls))
	for k, v := range f.calls {
		out[k] = v
	}
	return out
}

func (f *fakeLayer1) Run(ctx context.Context) error {
	if f.counts()["run"] == 0 {
		at := f.counts()
		f.mu.Lock()
		f.atFirstRun = at
		f.mu.Unlock()
	}
	f.note("run")
	<-ctx.Done()
	return ctx.Err()
}

func (f *fakeLayer1) Reconcile(context.Context, eventwatcher.GetCompletedByPaymentIDFunc) (int, error) {
	f.note("reconcile")
	f.mu.Lock()
	defer f.mu.Unlock()
	return 0, f.reconcileErr
}

func (f *fakeLayer1) ReconcileClosed(_ context.Context, _ eventwatcher.GetCompletedByPaymentIDFunc, since time.Time) (int, error) {
	f.mu.Lock()
	f.sinces = append(f.sinces, since)
	f.mu.Unlock()
	f.note("look-back")
	return 0, nil
}

func (f *fakeLayer1) ConfirmDue(context.Context, eventwatcher.GetCompletedByPaymentIDFunc) (int, error) {
	f.note("confirm")
	return 0, nil
}

// The layer-1 wiring runs every check on its timer, not only when the event stream
// reconnects: while the stream stays up, the periodic wallet check is the only
// thing that lets the expiry sweep expire a layer-1 invoice, and the periodic
// look-back the only thing that finds a missed payment to a closed one. Everything
// stops when the context ends.
func TestStartLayer1Checks_RunsEveryCheckOnItsTimerAndStopsOnCancel(t *testing.T) {
	captureLog(t)
	f := newFakeLayer1()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	const window = 24 * time.Hour
	schedule := layer1Schedule{
		reconcileEvery: 2 * time.Millisecond,
		lookBackEvery:  3 * time.Millisecond,
		lookBackWindow: window,
		confirmEvery:   2 * time.Millisecond,
		backoff:        eventWatcherBackoff{initial: time.Millisecond, max: time.Millisecond, healthyRun: time.Hour},
	}
	started := time.Now()
	wait := startLayer1Checks(ctx, f, nil, schedule)

	// The stream stays open throughout, so its catch-up runs once: every call
	// after the first of each comes from a timer.
	for deadline := time.Now().Add(5 * time.Second); ; time.Sleep(time.Millisecond) {
		c := f.counts()
		if c["reconcile"] >= 3 && c["look-back"] >= 3 && c["confirm"] >= 2 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("after 5s: calls %v; want reconcile and look-back at least 3 times, confirm at least twice", c)
		}
	}
	cancel()
	done := make(chan struct{})
	go func() {
		wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("the layer-1 checks did not stop within 5s of the context ending")
	}
	stopped := time.Now()
	after := f.counts()
	time.Sleep(20 * time.Millisecond)
	if again := f.counts(); len(again) != len(after) || again["reconcile"] != after["reconcile"] || again["look-back"] != after["look-back"] || again["confirm"] != after["confirm"] {
		t.Errorf("calls went on after the checks stopped: %v, then %v", after, again)
	}
	if after["run"] != 1 {
		t.Errorf("the event stream was opened %d time(s), want once", after["run"])
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	// The stream's own catch-up runs both checks before it opens (the timers'
	// first ticks come later).
	if f.atFirstRun["reconcile"] < 1 || f.atFirstRun["look-back"] < 1 {
		t.Errorf("when the stream opened, calls were %v; want the wallet check and the look-back first", f.atFirstRun)
	}
	for _, since := range f.sinces {
		if since.Before(started.Add(-window)) || since.After(stopped.Add(-window)) {
			t.Errorf("look-back since %v, want the look-back window (%s) before the call", since, window)
		}
	}
}

// The stream's catch-up and the periodic timer run the same wallet check and share
// its failureLog: a wallet check that keeps failing the same way is logged once
// between them, not once per caller.
func TestStartLayer1Checks_WalletCheckFailuresShareOneLog(t *testing.T) {
	logged := &syncBuffer{}
	prevLog := log.Writer()
	log.SetOutput(logged)
	t.Cleanup(func() { log.SetOutput(prevLog) })
	f := newFakeLayer1()
	f.reconcileErr = errors.New("eventwatcher: reconcile incomplete: could not read the wallet's state: connection refused")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	schedule := layer1Schedule{
		reconcileEvery: 2 * time.Millisecond,
		lookBackEvery:  time.Hour,
		lookBackWindow: time.Hour,
		confirmEvery:   time.Hour,
		backoff:        eventWatcherBackoff{initial: time.Millisecond, max: time.Millisecond, healthyRun: time.Hour},
	}
	wait := startLayer1Checks(ctx, f, nil, schedule)
	for deadline := time.Now().Add(5 * time.Second); f.counts()["reconcile"] < 4; time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("after 5s: calls %v; want the wallet check at least 4 times", f.counts())
		}
	}
	cancel()
	wait()
	if n := strings.Count(logged.String(), "gateway: wallet check: "); n != 1 {
		t.Errorf("%d wallet check line(s) over %d failing checks (catch-up and timer), want 1:\n%s", n, f.counts()["reconcile"], logged)
	}
}

// Before every attempt to open the event stream, the gateway catches up on what
// the stream may have missed: the wallet check of open invoices, then the
// look-back over closed ones. Without a look-back it runs the wallet check alone.
func TestRunEventWatcherWithBackoff_CatchesUpBeforeEveryConnect(t *testing.T) {
	captureLog(t)
	for _, tc := range []struct {
		name     string
		lookBack bool
		want     string
	}{
		{"with look-back", true, "reconcile,look-back,run,reconcile,look-back,run,reconcile,look-back,run"},
		{"without look-back", false, "reconcile,run,reconcile,run,reconcile,run"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			var seq []string
			check := func(name string) loggedCheck {
				return loggedCheck{
					run: func(context.Context) (int, error) {
						seq = append(seq, name)
						return 0, nil
					},
					log: newFailureLog("test: " + name),
				}
			}
			run := func(context.Context) error {
				seq = append(seq, "run")
				if strings.Count(strings.Join(seq, ","), "run") == 3 {
					cancel()
					return context.Canceled
				}
				return errors.New("stream broke")
			}
			lookBack := loggedCheck{}
			if tc.lookBack {
				lookBack = check("look-back")
			}
			runEventWatcherWithBackoff(ctx, run, check("reconcile"), lookBack, eventWatcherBackoff{initial: time.Millisecond, max: 2 * time.Millisecond, healthyRun: time.Hour})
			if got := strings.Join(seq, ","); got != tc.want {
				t.Errorf("calls = %s\nwant    %s", got, tc.want)
			}
		})
	}
}

// The reconnect wait doubles while the stream keeps failing, up to its cap, and
// starts again from the beginning after a stream that stayed open long enough to
// count as working: one long outage does not slow every later reconnect.
func TestRunEventWatcherWithBackoff_StartsAgainAfterAHealthyRun(t *testing.T) {
	logged := captureLog(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	b := eventWatcherBackoff{initial: time.Millisecond, max: 4 * time.Millisecond, healthyRun: 50 * time.Millisecond}
	runs := 0
	run := func(ctx context.Context) error {
		runs++
		switch runs {
		case 5:
			time.Sleep(60 * time.Millisecond) // longer than healthyRun
		case 7:
			cancel()
			return ctx.Err()
		}
		// A different error each time, so that every failure is logged with its
		// wait (a repeated one is only counted).
		return fmt.Errorf("stream broke %d", runs)
	}
	nop := loggedCheck{run: func(context.Context) (int, error) { return 0, nil }, log: newFailureLog("test")}
	runEventWatcherWithBackoff(ctx, run, nop, loggedCheck{}, b)

	var waits []string
	for _, m := range regexp.MustCompile(`stream broke \d+ \(restarting in ([^)]+)\)`).FindAllStringSubmatch(logged.String(), -1) {
		waits = append(waits, m[1])
	}
	want := "1ms,2ms,4ms,4ms,1ms,2ms"
	if got := strings.Join(waits, ","); got != want {
		t.Errorf("waits between reconnects = %s, want %s (doubling to the cap, then back to the start after the healthy run)", got, want)
	}
}

// While the wallet stays down, the reconnect loop does not log three lines per
// attempt. The stream's failure is logged once per cause (a new cause at once),
// "opening" and the catch-up counts only for the first attempt and the first
// attempt after a failure, and a stream that has been failing and then stays open
// past the backoff-reset time logs one recovery line while it is still open.
func TestRunEventWatcherWithBackoff_AnOutageIsNotLoggedOnEveryAttempt(t *testing.T) {
	logged := &syncBuffer{}
	prevLog := log.Writer()
	log.SetOutput(logged)
	t.Cleanup(func() { log.SetOutput(prevLog) })
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	b := eventWatcherBackoff{initial: time.Millisecond, max: 2 * time.Millisecond, healthyRun: 50 * time.Millisecond}
	const recovered = "gateway: eventwatcher: transaction event stream: succeeding again (failing since "
	runs := 0
	run := func(ctx context.Context) error {
		runs++
		switch {
		case runs <= 5:
			return errors.New("rpc error: code = Unavailable desc = connection refused")
		case runs == 6:
			return errors.New("rpc error: code = PermissionDenied desc = method not allowed")
		case runs == 7:
			// Stays open: the recovery is logged while the stream is open.
			waitFor(t, "the recovery line while the stream is open", func() bool {
				return strings.Contains(logged.String(), recovered)
			})
			return errors.New("rpc error: code = Unavailable desc = connection refused")
		default:
			cancel()
			return ctx.Err()
		}
	}
	reconcile := loggedCheck{run: func(context.Context) (int, error) { return 2, nil }, log: newFailureLog("test: reconcile")}
	runEventWatcherWithBackoff(ctx, run, reconcile, loggedCheck{}, b)

	out := logged.String()
	count := func(s string) int { return strings.Count(out, s) }
	// Attempts 1 (the first), 2 (the first after a failure) and 8 (the first after
	// a stream that worked) are announced; 3 to 7, retries while it kept failing,
	// are not.
	if n := count("gateway: eventwatcher: opening the wallet's transaction event stream"); n != 3 {
		t.Errorf("%d opening line(s) over 8 attempts, want 3:\n%s", n, out)
	}
	if n := count("gateway: eventwatcher: reconcile: checked 2 open layer-1 invoice(s)"); n != 3 {
		t.Errorf("%d reconcile count line(s) over 8 attempts, want 3:\n%s", n, out)
	}
	// Failures: the first, the new cause at once, and the first after the recovery.
	if n := count("connection refused (restarting in "); n != 2 {
		t.Errorf("%d line(s) for the repeated cause, want 2 (its first failure, and its first after the recovery):\n%s", n, out)
	}
	if n := count("method not allowed (restarting in "); n != 1 {
		t.Errorf("%d line(s) for the new cause, want 1:\n%s", n, out)
	}
	if !strings.Contains(out, "gateway: eventwatcher: transaction event stream: rpc error: code = PermissionDenied desc = method not allowed (restarting in 2ms) (failing since ") ||
		!strings.Contains(out, "4 repeat(s) not logged") {
		t.Errorf("the new cause's line does not give the run so far:\n%s", out)
	}
	if n := count(recovered); n != 1 {
		t.Errorf("%d recovery line(s), want 1:\n%s", n, out)
	}
	if n := len(logLines(out)); n != 10 {
		t.Errorf("%d line(s) for 8 attempts, want 10:\n%s", n, out)
	}
}

// A stream that ends cleanly is the healthy path: every reconnect is logged as
// before, with its catch-up count and its "opening" line.
func TestRunEventWatcherWithBackoff_CleanEndsAreLoggedEveryTime(t *testing.T) {
	logged := captureLog(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	runs := 0
	run := func(ctx context.Context) error {
		runs++
		if runs == 4 {
			cancel()
			return ctx.Err()
		}
		return nil
	}
	reconcile := loggedCheck{run: func(context.Context) (int, error) { return 0, nil }, log: newFailureLog("test: reconcile")}
	runEventWatcherWithBackoff(ctx, run, reconcile, loggedCheck{}, eventWatcherBackoff{initial: time.Millisecond, max: time.Millisecond, healthyRun: time.Hour})
	out := logged.String()
	for want, n := range map[string]int{
		"gateway: eventwatcher: reconcile: checked 0 open layer-1 invoice(s)":  4,
		"gateway: eventwatcher: opening the wallet's transaction event stream": 4,
		"gateway: eventwatcher: stream ended cleanly (restarting in 1ms)":      3,
	} {
		if got := strings.Count(out, want); got != n {
			t.Errorf("%q logged %d time(s), want %d:\n%s", want, got, n, out)
		}
	}
	if strings.Contains(out, "succeeding again") {
		t.Errorf("a recovery was logged with nothing failing:\n%s", out)
	}
}

// The production policy: 1s doubling to 30s while the stream keeps failing, and
// back to 1s after a stream that stayed open for eventWatcherHealthyRun.
func TestEventWatcherBackoff_RestartWait(t *testing.T) {
	b := defaultEventWatcherBackoff
	backoff := b.initial
	var waits []time.Duration
	for i := 0; i < 8; i++ {
		var wait time.Duration
		wait, backoff = b.restartWait(backoff, time.Second)
		waits = append(waits, wait)
	}
	want := []time.Duration{1 * time.Second, 2 * time.Second, 4 * time.Second, 8 * time.Second, 16 * time.Second, 30 * time.Second, 30 * time.Second, 30 * time.Second}
	for i := range want {
		if waits[i] != want[i] {
			t.Fatalf("waits after quick failures = %v, want %v", waits, want)
		}
	}
	if wait, _ := b.restartWait(backoff, eventWatcherHealthyRun-time.Millisecond); wait != eventWatcherMaxBackoff {
		t.Errorf("wait after a run just short of eventWatcherHealthyRun = %s, want %s", wait, eventWatcherMaxBackoff)
	}
	wait, next := b.restartWait(backoff, eventWatcherHealthyRun)
	if wait != eventWatcherInitialBackoff || next != 2*eventWatcherInitialBackoff {
		t.Errorf("after a healthy run: wait %s then %s, want %s then %s", wait, next, eventWatcherInitialBackoff, 2*eventWatcherInitialBackoff)
	}
}

// The handler main serves reports the expiry gate's two "held" signals in GET
// /health: wallet_checked (the watcher's layer-1 checks) and ootle_connected (the
// Ootle health check it is given). A wiring that dropped either would turn /health
// back to 200 while invoices are held indefinitely.
func TestGatewayHandler_ReportsTheExpiryGateInHealth(t *testing.T) {
	captureLog(t)
	watcher := eventwatcher.NewWatcher(nil, nil, nil, "", nil).
		WithExpiryGate(nil, eventwatcher.DefaultWalletCheckMargin, eventwatcher.DefaultWalletStaleAfter, eventwatcher.DefaultWalletRecoveryDelay)
	ootleDown := func(context.Context) error {
		return errors.New("ootle: no complete poll of the Ootle wallet daemon yet")
	}
	srv := httptest.NewServer(gatewayHandler(nil, 30*time.Minute, nil, fakeWalletConnectivityOnline, ootleDown, watcher, "test", testAPIToken))
	defer srv.Close()

	resp, err := http.Get(srv.URL + "/health")
	if err != nil {
		t.Fatalf("GET /health: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()
	var fields map[string]any
	if err := json.NewDecoder(resp.Body).Decode(&fields); err != nil {
		t.Fatalf("decode /health: %v", err)
	}
	if got, present := fields["wallet_checked"]; !present || got != true {
		t.Errorf("wallet_checked = %v (present %v), want true: the watcher's layer-1 check is not wired in", got, present)
	}
	if got, present := fields["ootle_connected"]; !present || got != false {
		t.Errorf("ootle_connected = %v (present %v), want false: the Ootle health check is not wired in", got, present)
	}
}
