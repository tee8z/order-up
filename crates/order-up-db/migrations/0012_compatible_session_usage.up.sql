-- Forward-compatible additive table for per-session token usage, execution churn,
-- and advisory reviewer efficiency telemetry (LAB-126).

CREATE TABLE IF NOT EXISTS session_usage (
    id TEXT PRIMARY KEY,
    target_id TEXT NOT NULL,
    run_id TEXT NOT NULL,
    attempt INTEGER NOT NULL,
    role TEXT NOT NULL CHECK (
        role IN ('implement', 'review', 'second-review', 'advisor', 'recon')
    ),
    provider TEXT NOT NULL,
    model TEXT NOT NULL,
    input_tokens INTEGER NOT NULL DEFAULT 0,
    output_tokens INTEGER NOT NULL DEFAULT 0,
    cached_tokens INTEGER NOT NULL DEFAULT 0,
    cache_write_tokens INTEGER NOT NULL DEFAULT 0,
    total_tokens INTEGER NOT NULL DEFAULT 0,
    cost_usd REAL NOT NULL DEFAULT 0.0,
    duration_secs INTEGER,
    tool_calls INTEGER NOT NULL DEFAULT 0,
    tool_errors INTEGER NOT NULL DEFAULT 0,
    repeated_file_reads INTEGER NOT NULL DEFAULT 0,
    files_changed INTEGER NOT NULL DEFAULT 0,
    insertions INTEGER NOT NULL DEFAULT 0,
    deletions INTEGER NOT NULL DEFAULT 0,
    efficiency_rating TEXT CHECK (
        efficiency_rating IS NULL OR efficiency_rating IN ('efficient', 'moderate', 'wasteful', 'unknown')
    ),
    efficiency_suggestions INTEGER NOT NULL DEFAULT 0,
    created_at TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_session_usage_run_attempt
    ON session_usage (run_id, attempt, role);

CREATE INDEX IF NOT EXISTS idx_session_usage_target_role
    ON session_usage (target_id, role, created_at);
