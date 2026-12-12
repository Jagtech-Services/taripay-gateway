-- 0008_invoice_closed_at: when an invoice closed.
--
-- The look-back over recently closed invoices (internal/eventwatcher's
-- ReconcileClosed) used expires_at as the time an invoice closed. Since expiry
-- waits for the wallet, an unpaid invoice can be closed long after its expires_at
-- (for as long as the wallet is down, stuck or catching up), and the look-back
-- then missed it. closed_at is set when an invoice reaches a terminal status
-- (confirmed, rejected, expired or cancelled) and keeps that first time
-- (internal/invoice's updateStatus).
--
-- Existing data: no rows are backfilled. A NULL closed_at (an open invoice, or one
-- closed before this migration) leaves the look-back keyed on expires_at, as
-- before: it selects on GREATEST(expires_at, closed_at), and GREATEST ignores NULL.

ALTER TABLE invoices
    ADD COLUMN closed_at TIMESTAMPTZ;
