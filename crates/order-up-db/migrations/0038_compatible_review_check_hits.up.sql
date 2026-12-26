-- Tracks configured base-branch [[review_checks]] rules alongside their last-seen,
-- trigger, and failure timestamps so never-fired and 60+ day quiet rules surface for pruning (OUOSS-35).
CREATE TABLE IF NOT EXISTS review_check_hits (
    target_id TEXT NOT NULL,
    check_id TEXT NOT NULL,
    why TEXT NOT NULL DEFAULT '',
    last_seen_at TEXT NOT NULL,
    last_triggered_at TEXT,
    last_failed_at TEXT,
    trigger_count INTEGER NOT NULL DEFAULT 0,
    fail_count INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (target_id, check_id)
) WITHOUT ROWID;
