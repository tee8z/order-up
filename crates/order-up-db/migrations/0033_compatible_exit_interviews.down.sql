-- Losing a receipt would authorize a second paid dispatch after re-upgrade.
CREATE TABLE preserve_exit_receipts (remaining INTEGER CHECK (remaining = 0));
INSERT INTO preserve_exit_receipts SELECT COUNT(*) FROM exit_interviews;
DROP TABLE preserve_exit_receipts;
DROP TABLE exit_interviews;
