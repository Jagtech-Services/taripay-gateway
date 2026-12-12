-- 0009_ootle_poll_state down: drop the table added by 0009_ootle_poll_state.up.sql.
-- The Ootle poller then forgets, at every restart, when its last counted poll
-- started.

DROP TABLE IF EXISTS ootle_poll_state;
