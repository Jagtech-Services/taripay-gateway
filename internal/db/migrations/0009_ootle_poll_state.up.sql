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
-- One row at most (singleton is always true).
--
-- Existing data: a release before this one kept the time in memory only, so on a
-- database upgraded from one there is nothing to carry over, and the first poll
-- after the upgrade would date every output it has not recorded by its own start.
-- A payment made during the upgrade downtime, before an open invoice's deadline
-- that also fell in the downtime, would then be dated after the deadline and
-- reported late once a poll counted. So the row is seeded with when the oldest
-- Ootle invoice that is still open was created: no payment to an open Ootle
-- invoice can have been made before it was created (its payment ID is generated
-- with it). That is lenient only for outputs first seen before the first poll
-- that counts after the upgrade, and only towards invoices that are still open,
-- which the store has not billed again (POST /invoice answers 409 for an open
-- invoice past its deadline); it extends the provisional "benefit of the doubt
-- for the downtime" policy restarts already get. With no open Ootle invoice
-- nothing is stored, and the poller falls back as on a first start (see
-- OotlePoller.loadLastCounted).
--
-- The terminal statuses listed must match internal/invoice.TerminalStatuses
-- exactly (as in 0004).

CREATE TABLE ootle_poll_state (
    singleton               BOOLEAN PRIMARY KEY DEFAULT true CHECK (singleton),
    last_counted_started_at TIMESTAMPTZ NOT NULL
);

INSERT INTO ootle_poll_state (singleton, last_counted_started_at)
SELECT true, MIN(created_at) FROM invoices
WHERE chain = 'ootle' AND status NOT IN ('confirmed', 'rejected', 'expired', 'cancelled')
HAVING MIN(created_at) IS NOT NULL;
