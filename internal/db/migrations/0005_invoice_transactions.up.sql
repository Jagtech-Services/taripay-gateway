-- 0005_invoice_transactions: per-wallet-transaction ledger for invoices.
--
-- Before this, invoices.amount_received_utari was incremented once per wallet EVENT
-- with no notion of which transaction the event was about, so a repeated
-- "confirmed" event for the same transaction (a duplicate stream event, or
-- internal/eventwatcher's Reconcile re-reading the wallet's history after a restart
-- or stream reconnect) counted the same funds twice — enough to turn an underpaid
-- invoice into a confirmed one without any further payment.
--
-- One row per (invoice, wallet tx_id). invoices.amount_received_utari is now a
-- cached value, always recomputed as SUM(amount_utari) over this table's
-- 'confirmed' rows for the invoice, in the same database transaction that upserts
-- the row (see internal/invoice.Store.RecordTransactionTx).
--
-- Existing data: no rows are backfilled. For non-terminal invoices, Reconcile
-- re-reads every transaction from the wallet on startup and rebuilds their ledger
-- rows (and corrects any previously double-counted amount_received_utari). Terminal
-- invoices keep their pre-ledger amount_received_utari until a new transaction
-- arrives for them.

CREATE TABLE invoice_transactions (
    invoice_id    UUID NOT NULL REFERENCES invoices(id),
    tx_id         TEXT NOT NULL,          -- wallet transaction ID, decimal string
    amount_utari  BIGINT NOT NULL,        -- amount of this one transaction, microTari
    status        TEXT NOT NULL,          -- seen | confirmed | rejected (gateway's mapped status)
    wallet_status TEXT NOT NULL,          -- last wallet-reported status text, for diagnosis
    first_seen_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    confirmed_at  TIMESTAMPTZ,
    PRIMARY KEY (invoice_id, tx_id)
);
