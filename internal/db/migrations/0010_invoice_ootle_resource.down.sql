-- 0010_invoice_ootle_resource down: drop the column added by
-- 0010_invoice_ootle_resource.up.sql. A change of TARIPAY_OOTLE_RESOURCE_ADDRESS
-- while Ootle invoices are open then goes unnoticed again.

ALTER TABLE invoices
    DROP COLUMN IF EXISTS ootle_resource_address;
