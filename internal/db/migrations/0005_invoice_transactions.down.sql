-- 0005_invoice_transactions down: drop the ledger table added by
-- 0005_invoice_transactions.up.sql. invoices.amount_received_utari keeps whatever
-- value it last had.

DROP TABLE IF EXISTS invoice_transactions;
