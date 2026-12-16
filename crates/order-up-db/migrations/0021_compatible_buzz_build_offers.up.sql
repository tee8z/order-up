-- One local decision per revision. Only fingerprints and stable IDs are retained.
CREATE TABLE buzz_build_offers (
    channel TEXT NOT NULL,
    root TEXT NOT NULL,
    revision INTEGER NOT NULL CHECK(revision > 0),
    scope_hash TEXT NOT NULL CHECK(length(scope_hash) = 64),
    brief_hash TEXT NOT NULL CHECK(length(brief_hash) = 64),
    offer_id TEXT NOT NULL UNIQUE,
    decision_id TEXT UNIQUE,
    handoff_id TEXT UNIQUE CHECK(handoff_id IS NULL OR
        (decision_id IS NOT NULL AND length(handoff_id) = 64 AND handoff_id NOT GLOB '*[^0-9a-f]*')),
    PRIMARY KEY(channel, root, revision)
) STRICT;

-- Older schedulers must not consume an accepted relay reservation that
-- they could not admit. Ordinary historical claims have no planning scope.
ALTER TABLE buzz_claim_attempts ADD COLUMN planning_scope TEXT;
CREATE TRIGGER buzz_claim_fence BEFORE INSERT ON buzz_claim_attempts
WHEN EXISTS (SELECT 1 FROM buzz_build_offers
             WHERE handoff_id=NEW.handoff_id AND scope_hash IS NOT NEW.planning_scope)
BEGIN
    SELECT RAISE(ABORT, 'Buzz build claim scope required');
END;

-- Unmodified writers omit this column. They can still admit ordinary intents
-- but cannot bypass the decision for a thread enrolled by a newer controller.
ALTER TABLE buzz_intents ADD COLUMN planning_scope TEXT;
CREATE TRIGGER buzz_build_fence BEFORE INSERT ON buzz_intents
WHEN EXISTS (SELECT 1 FROM buzz_build_offers WHERE channel=NEW.channel AND root=NEW.root)
 AND NOT EXISTS (
    SELECT 1 FROM buzz_build_offers
    WHERE channel=NEW.channel AND root=NEW.root
      AND handoff_id=NEW.handoff_id AND scope_hash=NEW.planning_scope
 )
BEGIN
    SELECT RAISE(ABORT, 'Buzz build decision required');
END;
