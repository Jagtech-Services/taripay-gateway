-- 0011_webhook_callback_url_redacted down: nothing to undo. The callback URLs that
-- 0011_webhook_callback_url_redacted.up.sql replaced with a fingerprint are gone
-- for good, which is the point of it, and no older release reads the column for
-- anything but display.

SELECT 1;
