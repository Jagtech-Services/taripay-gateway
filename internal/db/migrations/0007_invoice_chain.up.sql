-- Which network an invoice is paid on: 'l1' (Tari layer 1, the minotari wallet) or
-- 'ootle' (Tari Ootle layer 2, the Ootle wallet daemon). Existing invoices are all
-- layer 1. An invoice only ever accepts payments seen on its own chain.
ALTER TABLE invoices
    ADD COLUMN chain TEXT NOT NULL DEFAULT 'l1'
    CONSTRAINT invoices_chain_check CHECK (chain IN ('l1', 'ootle'));
