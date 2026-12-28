-- A retained PR can revisit the same stage on the same attempt in one second.
-- Never reuse a generation while an old lookup could still be in flight.
CREATE TABLE needs_you_stops (
    generation INTEGER PRIMARY KEY AUTOINCREMENT,
    run_id TEXT UNIQUE NOT NULL REFERENCES runs(id) ON DELETE CASCADE,
    lookup_issue TEXT CHECK (lookup_issue IN ('pr_not_found','pr_unavailable','pr_timeout'))
);

INSERT INTO needs_you_stops(run_id) SELECT id FROM runs WHERE stage = 'needs_you';

CREATE TRIGGER needs_you_insert AFTER INSERT ON runs
BEGIN
    DELETE FROM needs_you_stops WHERE run_id = NEW.id;
    INSERT INTO needs_you_stops(run_id) SELECT NEW.id WHERE NEW.stage = 'needs_you';
END;

CREATE TRIGGER needs_you_change AFTER UPDATE OF id, stage, attempt, head, pr_url, summary, cancel ON runs
WHEN (OLD.stage = 'needs_you' OR NEW.stage = 'needs_you')
 AND (OLD.id IS NOT NEW.id OR OLD.stage IS NOT NEW.stage OR OLD.attempt IS NOT NEW.attempt
   OR OLD.head IS NOT NEW.head OR OLD.pr_url IS NOT NEW.pr_url
   OR OLD.summary IS NOT NEW.summary OR OLD.cancel IS NOT NEW.cancel)
BEGIN
    DELETE FROM needs_you_stops WHERE run_id = OLD.id;
    INSERT INTO needs_you_stops(run_id) SELECT NEW.id WHERE NEW.stage = 'needs_you';
END;
