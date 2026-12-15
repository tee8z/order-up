-- Attribute each observed signal to the passing review of the published
-- attempt, even after another attempt supersedes the run.
CREATE TABLE review_escapes (
    run_id TEXT NOT NULL REFERENCES runs(id),
    signal TEXT NOT NULL CHECK(signal IN ('revert','followup','stage','owner','ci')),
    review_id INTEGER NOT NULL REFERENCES rounds(id),
    observed TEXT NOT NULL,
    PRIMARY KEY(run_id, signal)
);
CREATE INDEX review_escapes_review ON review_escapes(review_id);
CREATE INDEX review_rounds_pass ON rounds(run_id,attempt,head,id)
    WHERE kind='review' AND outcome='pass';
CREATE INDEX review_followups ON runs(target_id,issue_id,created) WHERE stage_id='';

CREATE VIEW review_publications AS
SELECT r.id AS run_id, r.target_id, r.issue_id, r.tree, r.pr_url, d.attempt,
       d.head, d.published, d.merged, v.id AS review_id, v.finished
FROM (
    SELECT run_id,attempt,head,MIN(stamp) AS published, MAX(stage='merged') AS merged
    FROM delivery_events WHERE stage IN ('pr_open','merged') GROUP BY run_id,attempt,head
) d JOIN runs r ON r.id=d.run_id
JOIN rounds v ON v.id=(
    SELECT id FROM rounds
    WHERE run_id=d.run_id AND attempt=d.attempt AND head=d.head
      AND kind='review' AND outcome='pass'
    ORDER BY id DESC LIMIT 1
);
