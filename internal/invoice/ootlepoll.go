package invoice

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
)

// LastCountedOotlePoll returns when the last Ootle poll that counted started, as
// stored by SetLastCountedOotlePoll, or the zero time if none has been stored. The
// Ootle poller (internal/eventwatcher's OotlePoller) dates outputs it finds after a
// restart by it (migration 0009).
func (s *Store) LastCountedOotlePoll(ctx context.Context) (time.Time, error) {
	var at time.Time
	err := s.db.QueryRow(ctx, `SELECT last_counted_started_at FROM ootle_poll_state`).Scan(&at)
	switch {
	case errors.Is(err, pgx.ErrNoRows):
		return time.Time{}, nil
	case err != nil:
		return time.Time{}, fmt.Errorf("invoice: read when the last counted Ootle poll started: %w", err)
	}
	return at, nil
}

// SetLastCountedOotlePoll stores startedAt as the start of the last Ootle poll that
// counted. The stored time never moves backwards.
func (s *Store) SetLastCountedOotlePoll(ctx context.Context, startedAt time.Time) error {
	if _, err := s.db.Exec(ctx, `
		INSERT INTO ootle_poll_state (singleton, last_counted_started_at) VALUES (true, $1)
		ON CONFLICT (singleton) DO UPDATE
		SET last_counted_started_at = GREATEST(ootle_poll_state.last_counted_started_at, EXCLUDED.last_counted_started_at)
	`, startedAt); err != nil {
		return fmt.Errorf("invoice: store when the last counted Ootle poll started: %w", err)
	}
	return nil
}
