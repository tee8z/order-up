-- Forward-compatible additive table for structured Orderup work lessons and
-- cross-model/PR review repeat-violation tracking (LAB-119).

CREATE TABLE IF NOT EXISTS work_lessons (
    id TEXT PRIMARY KEY,
    target_id TEXT NOT NULL,
    run_id TEXT,
    attempt INTEGER,
    issue_ref TEXT,
    pr_url TEXT,
    source_kind TEXT NOT NULL CHECK (
        source_kind IN ('review_finding', 'gate_retry', 'pr_comment', 'owner_decision')
    ),
    explicitness TEXT NOT NULL CHECK (
        explicitness IN ('instructed', 'stated', 'observed', 'inferred')
    ),
    scope TEXT NOT NULL CHECK (
        scope IN ('repo', 'area', 'owner_profile')
    ),
    rule_ref TEXT,
    repeat_violation INTEGER NOT NULL DEFAULT 0 CHECK (repeat_violation IN (0, 1)),
    deterministic_check_candidate INTEGER NOT NULL DEFAULT 0 CHECK (deterministic_check_candidate IN (0, 1)),
    summary TEXT NOT NULL,
    file_path TEXT,
    created_at TEXT NOT NULL,
    consolidated_at TEXT
);

CREATE INDEX IF NOT EXISTS idx_work_lessons_target_consolidated
    ON work_lessons (target_id, consolidated_at);

CREATE INDEX IF NOT EXISTS idx_work_lessons_target_repeat_rule
    ON work_lessons (target_id, rule_ref)
    WHERE repeat_violation = 1;
