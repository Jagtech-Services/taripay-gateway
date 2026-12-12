-- 0010_invoice_ootle_resource: the Ootle resource an Ootle invoice is paid in.
--
-- Ootle invoices are paid in the one resource the gateway is configured with
-- (TARIPAY_OOTLE_RESOURCE_ADDRESS), and the poller lists the wallet's outputs in
-- that resource only. Changing the setting while Ootle invoices were open made the
-- gateway stop listing payments to them while its polls still counted, so they
-- were expired unpaid and their payments never recorded. With each Ootle invoice's
-- resource recorded, the gateway refuses to count polls of another resource while
-- such invoices are open (cmd/gateway's ootleWallet), as it does for another
-- account.
--
-- Existing data: NULL for layer-1 invoices, and for Ootle invoices created before
-- this migration, whose resource is not known; those are taken to be paid in the
-- configured resource.

ALTER TABLE invoices
    ADD COLUMN ootle_resource_address TEXT;
