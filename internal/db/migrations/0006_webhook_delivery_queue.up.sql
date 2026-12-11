-- 0006_webhook_delivery_queue: turns webhook_deliveries into a proper outbox queue.
--
-- seq gives deliveries a strict order (created_at alone can tie), so the delivery
-- worker can send one invoice's webhooks in the order they happened and hold later
-- ones back while an earlier one is still being retried.
--
-- next_attempt_at is when a delivery may next be attempted: now for a new row,
-- pushed into the future by a claim (so two workers cannot send the same delivery
-- at once) and by each failure (retry backoff).
ALTER TABLE webhook_deliveries
    ADD COLUMN seq BIGSERIAL,
    ADD COLUMN next_attempt_at TIMESTAMPTZ NOT NULL DEFAULT now();

CREATE INDEX idx_webhook_deliveries_due ON webhook_deliveries (next_attempt_at)
    WHERE status IN ('pending', 'failed');

CREATE INDEX idx_webhook_deliveries_invoice_seq ON webhook_deliveries (invoice_id, seq);
