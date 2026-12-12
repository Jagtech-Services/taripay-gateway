package main

import (
	"context"
	"fmt"
	"log"
	"sync"
	"time"
)

// failureLogEvery is how often a failure that keeps repeating unchanged is logged
// again. 10 minutes is a PLACEHOLDER, UNCONFIRMED value: the same cadence as the
// expiry sweep's reminder of how many invoices it is holding
// (eventwatcher.heldLogEvery), so during an outage the log restates each failing
// check about as often as it restates what the outage is holding up, instead of
// once per reconnect attempt, timer tick or health probe.
const failureLogEvery = 10 * time.Minute

// failureLog writes one kind of recurring failure to the log without flooding it:
// the first failure of a run, any failure that differs from the last one logged,
// and a reminder every failureLogEvery while the same failure keeps repeating;
// the repeats in between are only counted. When the operation succeeds again it
// says so, once. It is safe for concurrent use.
type failureLog struct {
	prefix string
	every  time.Duration
	now    func() time.Time

	mu       sync.Mutex
	failing  bool
	since    time.Time // when the current run of failures started
	last     string    // key of the failure last logged
	loggedAt time.Time // when a failure was last logged
	unlogged int       // failures since then that were not logged
}

func newFailureLog(prefix string) *failureLog {
	return &failureLog{prefix: prefix, every: failureLogEvery, now: time.Now}
}

// fail records one failure. key says which failure it is (two failures with the
// same key are the same failure); msg is what is logged.
func (l *failureLog) fail(key, msg string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	now := l.now()
	if !l.failing {
		l.failing, l.since = true, now
		log.Printf("%s: %s", l.prefix, msg)
	} else {
		if key == l.last && now.Sub(l.loggedAt) < l.every {
			l.unlogged++
			return
		}
		log.Printf("%s: %s (%s)", l.prefix, msg, l.runSoFar())
	}
	l.last, l.loggedAt, l.unlogged = key, now, 0
}

// ok records a success, which ends the current run of failures.
func (l *failureLog) ok() {
	l.mu.Lock()
	defer l.mu.Unlock()
	if !l.failing {
		return
	}
	log.Printf("%s: succeeding again (%s)", l.prefix, l.runSoFar())
	l.failing, l.last, l.unlogged = false, "", 0
}

func (l *failureLog) runSoFar() string {
	s := "failing since " + l.since.UTC().Format(time.RFC3339)
	if l.unlogged > 0 {
		s += fmt.Sprintf("; %d repeat(s) not logged", l.unlogged)
	}
	return s
}

// loggedCheck is one of the gateway's recurring wallet checks with the failureLog
// its failures go to. The event stream's reconnect loop and a timer both run the
// open-invoice check and the closed-invoice look-back, so both callers of a check
// share its log: a wallet that stays down is reported a few times an hour, not on
// every reconnect attempt and every tick.
type loggedCheck struct {
	run func(ctx context.Context) (int, error)
	log *failureLog
}

// do runs the check and records its outcome; nothing is recorded when ctx has
// been cancelled (the gateway is shutting down).
func (c loggedCheck) do(ctx context.Context) (int, error) {
	n, err := c.run(ctx)
	switch {
	case ctx.Err() != nil:
	case err != nil:
		c.log.fail(err.Error(), err.Error())
	default:
		c.log.ok()
	}
	return n, err
}
