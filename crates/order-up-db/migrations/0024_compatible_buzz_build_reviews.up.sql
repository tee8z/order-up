-- Historical admissions retain their original hash. A controller without
-- review support must neither take a named offer nor recognize its run as
-- executable when reconstructing the original signed intent.
ALTER TABLE buzz_build_offers ADD COLUMN reviewer TEXT
    CHECK (reviewer IS NULL OR (length(reviewer)=64 AND reviewer NOT GLOB '*[^0-9a-f]*'));
ALTER TABLE buzz_build_offers ADD COLUMN reviewer_kitchen TEXT
    CHECK ((reviewer IS NULL) = (reviewer_kitchen IS NULL)
           AND (reviewer_kitchen IS NULL OR (length(reviewer_kitchen)=36
                AND reviewer_kitchen <> '00000000-0000-0000-0000-000000000000')));

-- Retain the signed event identity and decision, never a reusable host grant.
CREATE TABLE buzz_build_reviews (
    run_id TEXT NOT NULL,
    attempt INTEGER NOT NULL CHECK (attempt > 0),
    head TEXT NOT NULL CHECK (length(head)=40 AND head NOT GLOB '*[^0-9a-f]*'),
    handoff_id TEXT NOT NULL REFERENCES buzz_build_offers(handoff_id),
    scope_hash TEXT NOT NULL,
    brief_hash TEXT NOT NULL,
    reviewer TEXT NOT NULL,
    reviewer_kitchen TEXT NOT NULL,
    repository TEXT NOT NULL,
    action_id TEXT NOT NULL UNIQUE,
    event_id TEXT NOT NULL UNIQUE CHECK (length(event_id)=64 AND event_id NOT GLOB '*[^0-9a-f]*'),
    approved INTEGER NOT NULL CHECK (approved IN (0,1)),
    PRIMARY KEY (run_id,attempt,head)
) STRICT;

ALTER TABLE buzz_claim_attempts ADD COLUMN reviewer_kitchen TEXT;
CREATE TRIGGER buzz_review_claim BEFORE INSERT ON buzz_claim_attempts
WHEN EXISTS (
    SELECT 1 FROM buzz_build_offers
    WHERE handoff_id=NEW.handoff_id AND reviewer_kitchen IS NOT NEW.reviewer_kitchen
)
BEGIN
    SELECT RAISE(ABORT, 'Current review kitchen required');
END;

CREATE TRIGGER buzz_review_intent BEFORE INSERT ON buzz_intents
WHEN EXISTS (
    SELECT 1 FROM buzz_build_offers WHERE handoff_id=NEW.handoff_id AND reviewer IS NOT NULL
) AND (length(NEW.request_hash)<>74 OR substr(NEW.request_hash,1,10)<>'review-v1:'
       OR substr(NEW.request_hash,11) GLOB '*[^0-9a-f]*')
BEGIN
    SELECT RAISE(ABORT, 'Review-aware intent required');
END;

-- The land queue may push a rebased commit. Until it can request another
-- independent review, keep named builds on the draft-only route. Match the
-- publication claim too, even before the PR URL has been saved.
CREATE TRIGGER buzz_review_draft_only BEFORE INSERT ON land_queue
WHEN EXISTS (
    SELECT 1 FROM buzz_build_offers b
    JOIN buzz_intents i ON i.handoff_id=b.handoff_id
    JOIN runs r ON r.id=i.run_id
    LEFT JOIN publication_claims c ON c.run_id=r.id
    WHERE b.reviewer IS NOT NULL AND
      (r.id=NEW.run_id OR lower(r.pr_url)=lower(NEW.pr_url)
       OR (lower(i.repository)=lower(NEW.repository) AND r.published_branch=NEW.branch)
       OR (lower(c.repository)=lower(NEW.repository) AND c.branch=NEW.branch))
)
BEGIN
    SELECT RAISE(ABORT, 'Named review permits draft publication only');
END;

-- Also serialize the reverse race with a pre-existing queue entry.
CREATE TRIGGER buzz_review_active_land BEFORE INSERT ON publication_claims
WHEN EXISTS (
    SELECT 1 FROM buzz_build_offers b JOIN buzz_intents i USING(handoff_id)
    WHERE i.run_id=NEW.run_id AND b.reviewer IS NOT NULL
) AND EXISTS (
    SELECT 1 FROM land_queue l
    WHERE lower(l.repository)=lower(NEW.repository) AND l.branch=NEW.branch
      AND l.state IN ('queued','rebasing','verifying','waiting_checks','merging','blocked')
)
BEGIN
    SELECT RAISE(ABORT, 'Branch already in land queue');
END;
