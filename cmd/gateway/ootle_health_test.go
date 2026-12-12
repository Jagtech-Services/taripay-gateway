package main

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/Jagtech-Services/taripay-gateway/internal/eventwatcher"
	"github.com/Jagtech-Services/taripay-gateway/internal/ootle"
)

func TestOotlePollHealth(t *testing.T) {
	watcher := eventwatcher.NewWatcher(nil, nil, nil, "", nil)
	outputs := []ootle.Output{}
	var listErr error
	poller := watcher.NewOotlePoller(func(context.Context) ([]ootle.Output, error) { return outputs, listErr })

	interval := 15 * time.Second
	now := time.Now()
	clock := func() time.Time { return now }
	health := ootlePollHealth(watcher, interval, clock)

	if err := health(context.Background()); err == nil {
		t.Fatalf("health before any poll = nil, want an error")
	}

	if _, err := poller.Poll(context.Background()); err != nil {
		t.Fatalf("Poll() error = %v", err)
	}
	now = time.Now()
	if err := health(context.Background()); err != nil {
		t.Fatalf("health right after a complete poll = %v, want nil", err)
	}

	// Polls start failing: health holds until the last complete poll is older
	// than three intervals plus the longest a poll may take.
	listErr = errors.New("daemon down")
	if _, err := poller.Poll(context.Background()); err == nil {
		t.Fatalf("Poll() with a failing list: error = nil")
	}
	now = now.Add(ootleStaleAfter(interval) - time.Second)
	if err := health(context.Background()); err != nil {
		t.Fatalf("health within the stale limit = %v, want nil", err)
	}
	now = now.Add(2 * time.Second)
	if err := health(context.Background()); err == nil {
		t.Fatalf("health past the stale limit = nil, want an error")
	}
}
