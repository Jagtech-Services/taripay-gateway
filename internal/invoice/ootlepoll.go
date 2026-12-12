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
// counted, replacing what was stored even if it is later: polls run one at a time,
// so a later stored value can only come from a clock that was fast and has since
// been set back, and keeping it would date every output after the poll that found
// it until real time passed it. An earlier date only gives a payer more benefit of
// the doubt.
func (s *Store) SetLastCountedOotlePoll(ctx context.Context, startedAt time.Time) error {
	if _, err := s.db.Exec(ctx, `
		INSERT INTO ootle_poll_state (singleton, last_counted_started_at) VALUES (true, $1)
		ON CONFLICT (singleton) DO UPDATE
		SET last_counted_started_at = EXCLUDED.last_counted_started_at
	`, startedAt); err != nil {
		return fmt.Errorf("invoice: store when the last counted Ootle poll started: %w", err)
	}
	return nil
}

// OldestOpenCreatedAt returns when the oldest invoice on chain that is still open
// (not in TerminalStatuses) was created, or the zero time if none is open. No
// payment to an open invoice can have been made before it: the Ootle poller dates
// new outputs from it when no counted poll has been stored (internal/eventwatcher's
// OotlePoller), as migration 0009 does on an upgrade.
func (s *Store) OldestOpenCreatedAt(ctx context.Context, chain string) (time.Time, error) {
	terminal := make([]string, 0, len(TerminalStatuses))
	for status := range TerminalStatuses {
		terminal = append(terminal, status)
	}
	var at *time.Time
	if err := s.db.QueryRow(ctx, `
		SELECT MIN(created_at) FROM invoices WHERE chain = $1 AND status != ALL($2)
	`, chain, terminal).Scan(&at); err != nil {
		return time.Time{}, fmt.Errorf("invoice: oldest open %s invoice: %w", chain, err)
	}
	if at == nil {
		return time.Time{}, nil
	}
	return *at, nil
}
