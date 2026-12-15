-- Discarding completion identities makes a later retry unsafe. Roll back only before use.
CREATE TABLE preserve_durable_operation_receipts (remaining INTEGER CHECK (remaining = 0));
INSERT INTO preserve_durable_operation_receipts SELECT COUNT(*) FROM write_operation_receipts;
DROP TABLE preserve_durable_operation_receipts;
DROP TABLE write_operation_receipts;
