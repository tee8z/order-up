-- Dropping a planning fence could turn an old approval into another run.
CREATE TABLE preserve_buzz_build_offers (remaining INTEGER CHECK (remaining = 0));
INSERT INTO preserve_buzz_build_offers SELECT COUNT(*) FROM buzz_build_offers;
DROP TABLE preserve_buzz_build_offers;
DROP TRIGGER buzz_claim_fence;
ALTER TABLE buzz_claim_attempts DROP COLUMN planning_scope;
DROP TRIGGER buzz_build_fence;
ALTER TABLE buzz_intents DROP COLUMN planning_scope;
DROP TABLE buzz_build_offers;
