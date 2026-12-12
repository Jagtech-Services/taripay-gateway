-- 0011_webhook_callback_url_redacted: stop keeping the webhook callback URL in
-- webhook_deliveries.
--
-- Every delivery row used to store the callback URL it was queued with, whole. A
-- store can take a credential in that URL's user information, path or query, so
-- the database, its backups and anyone who could read them held it. The column was
-- history only (every attempt goes to the URL configured at the time), and the
-- gateway now stores just the URL's scheme, host and port and a fingerprint (see
-- internal/safeurl.Describe).
--
-- Existing rows keep only the fingerprint: the first 8 hex digits of the SHA-256
-- of the URL as it was stored, which is what safeurl.Fingerprint gives for it.
-- Rows that already hold a description are left alone.

UPDATE webhook_deliveries
SET callback_url = '(queued before migration 0011; sha256:'
    || substr(encode(sha256(convert_to(callback_url, 'UTF8')), 'hex'), 1, 8) || ')'
WHERE callback_url <> ''
  AND callback_url NOT LIKE '%(sha256:%)';
