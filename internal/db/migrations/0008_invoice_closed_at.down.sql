-- 0008_invoice_closed_at down: drop the closed_at column added by
-- 0008_invoice_closed_at.up.sql. The look-back must go back to keying on
-- expires_at alone with it.

ALTER TABLE invoices
    DROP COLUMN IF EXISTS closed_at;
