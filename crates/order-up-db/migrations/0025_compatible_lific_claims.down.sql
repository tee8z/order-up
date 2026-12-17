CREATE TABLE preserve_lific_claim (remaining INTEGER CHECK (remaining = 0));
INSERT INTO preserve_lific_claim SELECT COUNT(*) FROM buzz_intents WHERE lific_issue IS NOT NULL;
DROP TABLE preserve_lific_claim;
DROP INDEX buzz_lific_once;
ALTER TABLE buzz_intents DROP COLUMN lific_issue;
