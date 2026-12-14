package main

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/Jagtech-Services/go-tari-grpc-lib/v3/ootle/walletd"

	"github.com/Jagtech-Services/taripay-gateway/internal/eventwatcher"
)

func TestOotlePollHealth(t *testing.T) {
	// 3 * 15 s poll interval + 2 * 30 s ootleCallTimeout, written out so that a
	// change to the formula or to ootleCallTimeout fails here.
	const interval = 15 * time.Second
	const wantStale = 105 * time.Second
	if got := ootleStaleAfter(interval); got != wantStale {
		t.Fatalf("ootleStaleAfter(%s) = %s, want %s", interval, got, wantStale)
	}

	watcher := eventwatcher.NewWatcher(nil, nil, nil, "", nil)
	var listErr error
	const pollTakes = 100 * time.Millisecond
	poller := watcher.NewOotlePoller(func(context.Context, func(*walletd.UTXO) bool) ([]walletd.UTXO, error) {
		time.Sleep(pollTakes)
		return []walletd.UTXO{}, listErr
	})
	now := time.Now()
	health := ootlePollHealth(watcher, interval, func() time.Time { return now })
	ctx := context.Background()

	if err := health(ctx); err == nil {
		t.Fatalf("health before any poll = nil, want an error")
	}

	if _, err := poller.Poll(ctx); err != nil {
		t.Fatalf("Poll() error = %v", err)
	}
	finished := time.Now()
	// The limit runs from when the last complete poll finished, not from when it
	// started: polls slower than the interval run back to back, and must not make
	// a working poller look stale.
	now = finished.Add(wantStale - pollTakes/2)
	if err := health(ctx); err != nil {
		t.Fatalf("health within the limit of when the last poll finished = %v, want nil", err)
	}

	// Polls start failing: health holds until the last complete poll finished
	// longer ago than the limit.
	listErr = errors.New("daemon down")
	if _, err := poller.Poll(ctx); err == nil {
		t.Fatalf("Poll() with a failing list: error = nil")
	}
	now = finished.Add(wantStale + time.Millisecond)
	if err := health(ctx); err == nil {
		t.Fatalf("health past the stale limit = nil, want an error")
	}
}
