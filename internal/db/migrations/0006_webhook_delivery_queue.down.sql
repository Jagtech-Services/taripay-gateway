DROP INDEX IF EXISTS idx_webhook_deliveries_invoice_seq;
DROP INDEX IF EXISTS idx_webhook_deliveries_due;
ALTER TABLE webhook_deliveries
    DROP COLUMN IF EXISTS next_attempt_at,
    DROP COLUMN IF EXISTS seq;
