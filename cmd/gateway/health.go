package main

import (
	"context"
	"errors"
	"net/http"
	"sync"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/Jagtech-Services/go-tari-grpc-lib/v3/tari_generated"
)

// healthEndpoint serves GET /health: it checks the layer-1 wallet and the
// database, reads the expiry gate's two signals (ootleHealth, walletChecked) and
// answers 200 if all is well, 503 otherwise.
//
// The wallet and the database are asked on every check, so requests that arrive
// while a check is running share it (sharedHealthCheck) rather than each making
// their own calls: a monitor polling often, or many clients at once, add no load
// on the wallet beyond one check at a time. Nothing is kept once a check has
// finished, so a request that arrives after it runs a new one, and every answer
// reflects the state at most one check old.
type healthEndpoint struct {
	pool                  *pgxpool.Pool
	getWalletConnectivity getWalletConnectivityFunc
	ootleHealth           ootleHealthFunc
	walletChecked         walletCheckedFunc
	buildVersion          string

	shared sharedHealthCheck

	// A probe calls GET /health every few seconds, so its failures go through
	// failureLogs: while a dependency stays down, a line when it starts failing,
	// when the failure changes and every failureLogEvery, not one per probe. The
	// Ootle and layer-1-check failures are keyed on their kind
	// (healthFailureKind): their text carries an age that changes on every probe.
	walletLog, dbLog, ootleLog, walletCheckedLog *failureLog
}

// newHealthEndpoint builds GET /health's handler. pool and getWalletConnectivity
// may be nil (tests): their check then reports unreachable. ootleHealth and
// walletChecked may be nil: their field is then left out (see newHandler).
func newHealthEndpoint(pool *pgxpool.Pool, getWalletConnectivity getWalletConnectivityFunc, ootleHealth ootleHealthFunc, walletChecked walletCheckedFunc, buildVersion string) *healthEndpoint {
	return &healthEndpoint{
		pool:                  pool,
		getWalletConnectivity: getWalletConnectivity,
		ootleHealth:           ootleHealth,
		walletChecked:         walletChecked,
		buildVersion:          buildVersion,
		walletLog:             newFailureLog("gateway: health: wallet connectivity check"),
		dbLog:                 newFailureLog("gateway: health: db ping"),
		ootleLog:              newFailureLog("gateway: health: ootle"),
		walletCheckedLog:      newFailureLog("gateway: health: layer-1 wallet checks"),
	}
}

func (e *healthEndpoint) ServeHTTP(w http.ResponseWriter, _ *http.Request) {
	result := e.shared.do(e.check)
	writeJSON(w, result.status, result.body)
}

// healthResult is one check's answer.
type healthResult struct {
	status int
	body   healthResponse
}

// check runs every health check once. It runs for whichever request started it
// and every request that joined it, so it uses none of their contexts: a client
// that gives up must not fail the check for the others. Each check is bounded by
// healthCheckTimeout instead.
func (e *healthEndpoint) check() healthResult {
	ctx := context.Background()
	// The wallet and database checks run side by side, each with its own budget,
	// so a slow wallet cannot make the database look down (or the other way
	// round), and the JSON body arrives before the probe's own deadline.
	var (
		wg              sync.WaitGroup
		walletConnected bool
		dbConnected     bool
	)
	if e.getWalletConnectivity != nil {
		wg.Add(1)
		go func() {
			defer wg.Done()
			// getWalletConnectivity bounds its own call by healthCheckTimeout.
			// A wallet that answers but is not Online (Connecting, Offline or
			// Degraded: not connected to its base node) fails this check as
			// much as one that does not answer: /health reports it down, so the
			// log names why, and does not call it a recovery.
			resp, err := e.getWalletConnectivity()
			switch {
			case err != nil:
				e.walletLog.fail(err.Error(), err.Error())
			case resp.GetStatus() != tari_generated.CheckConnectivityResponse_Online:
				status := resp.GetStatus().String()
				e.walletLog.fail("status "+status, "the wallet reports its connectivity status as "+status+", not Online")
			default:
				e.walletLog.ok()
				walletConnected = true
			}
		}()
	}
	if e.pool != nil {
		wg.Add(1)
		go func() {
			defer wg.Done()
			pingCtx, cancel := context.WithTimeout(ctx, healthCheckTimeout)
			defer cancel()
			if err := e.pool.Ping(pingCtx); err != nil {
				e.dbLog.fail(err.Error(), err.Error())
			} else {
				e.dbLog.ok()
				dbConnected = true
			}
		}()
	}

	var ootleConnected *bool
	if e.ootleHealth != nil {
		ok := true
		err := e.ootleHealth(ctx)
		switch {
		case errors.Is(err, errOotleNotInUse):
			// Ootle is off and no Ootle invoice is open: nothing to report.
			e.ootleLog.ok()
		case err != nil:
			e.ootleLog.fail(healthFailureKind(err), err.Error())
			ok = false
			ootleConnected = &ok
		default:
			e.ootleLog.ok()
			ootleConnected = &ok
		}
	}
	var l1Checked *bool
	if e.walletChecked != nil {
		ok := true
		if err := e.walletChecked(); err != nil {
			e.walletCheckedLog.fail(healthFailureKind(err), err.Error())
			ok = false
		} else {
			e.walletCheckedLog.ok()
		}
		l1Checked = &ok
	}
	wg.Wait()

	status := http.StatusOK
	overall := "ok"
	if !walletConnected || !dbConnected || (ootleConnected != nil && !*ootleConnected) || (l1Checked != nil && !*l1Checked) {
		// 503, not 200 (task brief part 4's explicit requirement): an
		// orchestrator's health/readiness probe must actually reflect
		// readiness, not just "the HTTP listener answered".
		status = http.StatusServiceUnavailable
		overall = "unavailable"
	}
	return healthResult{status: status, body: healthResponse{
		Status:          overall,
		WalletConnected: walletConnected,
		DBConnected:     dbConnected,
		OotleConnected:  ootleConnected,
		WalletChecked:   l1Checked,
		Version:         e.buildVersion,
	}}
}

// sharedHealthCheck runs one health check at a time: a caller that arrives while a
// check is running waits for it and gets its result, instead of starting another
// (in the manner of golang.org/x/sync/singleflight). The result is not kept after
// the check finishes: the next caller runs a new one. Its zero value is ready to
// use.
type sharedHealthCheck struct {
	mu      sync.Mutex
	running *healthRun
	// joined, if set (tests), is called when a caller joins a running check.
	joined func()
}

type healthRun struct {
	done   chan struct{}
	result healthResult
}

// do returns the result of the running check, or runs check and returns its.
func (s *sharedHealthCheck) do(check func() healthResult) healthResult {
	s.mu.Lock()
	if run := s.running; run != nil {
		joined := s.joined
		s.mu.Unlock()
		if joined != nil {
			joined()
		}
		<-run.done
		return run.result
	}
	run := &healthRun{done: make(chan struct{})}
	s.running = run
	s.mu.Unlock()

	defer func() {
		s.mu.Lock()
		s.running = nil
		s.mu.Unlock()
		close(run.done)
	}()
	run.result = check()
	return run.result
}
