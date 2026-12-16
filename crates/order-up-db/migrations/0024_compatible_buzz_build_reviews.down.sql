-- Never turn a named offer into a solo build during rollback.
CREATE TABLE preserve_buzz_review (remaining INTEGER CHECK (remaining = 0));
INSERT INTO preserve_buzz_review SELECT COUNT(*) FROM buzz_build_offers WHERE reviewer IS NOT NULL;
INSERT INTO preserve_buzz_review SELECT COUNT(*) FROM buzz_build_reviews;
DROP TABLE preserve_buzz_review;
DROP TRIGGER buzz_review_active_land;
DROP TRIGGER buzz_review_draft_only;
DROP TRIGGER buzz_review_intent;
DROP TRIGGER buzz_review_claim;
ALTER TABLE buzz_claim_attempts DROP COLUMN reviewer_kitchen;
DROP TABLE buzz_build_reviews;
ALTER TABLE buzz_build_offers DROP COLUMN reviewer_kitchen;
ALTER TABLE buzz_build_offers DROP COLUMN reviewer;
