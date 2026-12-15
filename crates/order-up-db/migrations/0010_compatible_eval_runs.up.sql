-- Forward-compatible additive tables for persisted reviewer evals (LAB-123)
-- and pinned-SHA coding benchmark runs (LAB-113), designed for direct UI
-- display and Fleet Parquet/DuckDB projection (LAB-143 / LAB-147).

CREATE TABLE IF NOT EXISTS eval_runs (
    id TEXT PRIMARY KEY,
    kind TEXT NOT NULL CHECK (kind IN ('review_eval', 'benchmark')),
    suite_slug TEXT NOT NULL,
    title TEXT NOT NULL,
    status TEXT NOT NULL CHECK (status IN ('queued', 'running', 'completed', 'failed', 'cancelled')),
    trigger_source TEXT NOT NULL DEFAULT 'cli',
    baseline_provider TEXT,
    baseline_model TEXT,
    challenger_provider TEXT,
    challenger_model TEXT,
    target_id TEXT,
    repository TEXT,
    repeats INTEGER NOT NULL DEFAULT 1,
    total_trials INTEGER NOT NULL DEFAULT 0,
    passed_trials INTEGER NOT NULL DEFAULT 0,
    failed_trials INTEGER NOT NULL DEFAULT 0,
    error_trials INTEGER NOT NULL DEFAULT 0,
    false_holds INTEGER NOT NULL DEFAULT 0,
    defects_passed INTEGER NOT NULL DEFAULT 0,
    blocker_misses INTEGER NOT NULL DEFAULT 0,
    total_elapsed_ms INTEGER NOT NULL DEFAULT 0,
    total_tokens INTEGER NOT NULL DEFAULT 0,
    summary_json TEXT NOT NULL DEFAULT '{}',
    error_message TEXT,
    created_at TEXT NOT NULL,
    finished_at TEXT
);

CREATE TABLE IF NOT EXISTS eval_trials (
    id TEXT PRIMARY KEY,
    eval_run_id TEXT NOT NULL REFERENCES eval_runs(id) ON DELETE CASCADE,
    case_id TEXT NOT NULL,
    profile_id TEXT NOT NULL,
    provider TEXT NOT NULL,
    model TEXT NOT NULL,
    topology TEXT,
    repeat_index INTEGER NOT NULL DEFAULT 1,
    outcome TEXT NOT NULL,
    passed INTEGER NOT NULL DEFAULT 0 CHECK (passed IN (0, 1)),
    false_hold INTEGER NOT NULL DEFAULT 0 CHECK (false_hold IN (0, 1)),
    defect_passed INTEGER NOT NULL DEFAULT 0 CHECK (defect_passed IN (0, 1)),
    expected_location_missed INTEGER CHECK (expected_location_missed IS NULL OR expected_location_missed IN (0, 1)),
    elapsed_ms INTEGER NOT NULL DEFAULT 0,
    input_tokens INTEGER NOT NULL DEFAULT 0,
    output_tokens INTEGER NOT NULL DEFAULT 0,
    total_tokens INTEGER NOT NULL DEFAULT 0,
    advisor_calls INTEGER NOT NULL DEFAULT 0,
    advisor_rescued INTEGER NOT NULL DEFAULT 0 CHECK (advisor_rescued IN (0, 1)),
    detail_json TEXT NOT NULL DEFAULT '{}',
    created_at TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_eval_runs_kind_created
    ON eval_runs (kind, created_at DESC);

CREATE INDEX IF NOT EXISTS idx_eval_runs_status_created
    ON eval_runs (status, created_at DESC);

CREATE INDEX IF NOT EXISTS idx_eval_trials_run_id
    ON eval_trials (eval_run_id, id);

CREATE INDEX IF NOT EXISTS idx_eval_trials_model
    ON eval_trials (provider, model, created_at DESC);
