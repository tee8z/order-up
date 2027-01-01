-- Additive N-1 compatible table storing validated bounded visual browser QA screenshots.
-- The UNIQUE constraint creates the covering index for (run_id, attempt, head, criterion, step, kind).
CREATE TABLE IF NOT EXISTS browser_visual_artifacts (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    artifact_id TEXT NOT NULL UNIQUE,
    run_id TEXT NOT NULL,
    attempt INTEGER NOT NULL,
    head TEXT NOT NULL,
    criterion TEXT NOT NULL,
    step INTEGER NOT NULL,
    kind TEXT NOT NULL CHECK (kind IN ('final', 'failure', 'keyframe')),
    outcome TEXT NOT NULL CHECK (outcome IN ('pass', 'fail')),
    mime TEXT NOT NULL CHECK (mime IN ('image/jpeg', 'image/png')),
    sha256 TEXT NOT NULL,
    byte_len INTEGER NOT NULL CHECK (byte_len > 0),
    width INTEGER,
    height INTEGER,
    bytes BLOB NOT NULL,
    created TEXT NOT NULL,
    UNIQUE(run_id, attempt, head, criterion, step, kind)
);
