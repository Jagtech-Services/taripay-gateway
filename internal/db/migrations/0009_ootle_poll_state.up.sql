-- 0009_ootle_poll_state: when the last Ootle poll that counted started.
--
-- The Ootle poller (internal/eventwatcher's OotlePoller) dates an output it sees for
-- the first time by the start of the last poll that counted, less the wallet
-- daemon's list lag: that poll did not list the output, so it cannot have been
-- sent much earlier. Kept only in memory, that time was lost when the gateway
-- restarted, and outputs found after a restart were dated as if they had arrived
-- then, so a payment made during the downtime, before an invoice's deadline, could
-- be reported as late. The poller reads this row when it starts and writes it from
-- every poll that counts (internal/invoice's LastCountedOotlePoll and
-- SetLastCountedOotlePoll).
--
-- One row at most (singleton is always true). Existing data: none; until the first
-- poll that counts writes it, the poller dates by its first poll, as before.

CREATE TABLE ootle_poll_state (
    singleton               BOOLEAN PRIMARY KEY DEFAULT true CHECK (singleton),
    last_counted_started_at TIMESTAMPTZ NOT NULL
);
