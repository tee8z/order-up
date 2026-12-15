-- A lost binding could turn redelivery into another run. Only undo before use.
CREATE TABLE preserve_buzz_intents (remaining INTEGER CHECK (remaining = 0));
INSERT INTO preserve_buzz_intents SELECT COUNT(*) FROM buzz_intents;
INSERT INTO preserve_buzz_intents SELECT COUNT(*) FROM buzz_claim_attempts;
DROP TABLE preserve_buzz_intents;
DROP TABLE buzz_claim_attempts;
DROP TABLE buzz_intents;
