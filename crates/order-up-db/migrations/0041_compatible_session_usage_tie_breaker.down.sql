-- Reverse 0041_compatible_session_usage_tie_breaker, restoring the original
-- five-role CHECK constraint on `session_usage`. Refuses a lossy downgrade via
-- the restored CHECK constraint if any `role = 'tie-breaker'` usage rows exist.

CREATE TABLE session_usage_v1 (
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

INSERT INTO session_usage_v1 (
    id, target_id, run_id, attempt, role, provider, model,
    input_tokens, output_tokens, cached_tokens, cache_write_tokens, total_tokens,
    cost_usd, duration_secs, tool_calls, tool_errors, repeated_file_reads,
    files_changed, insertions, deletions, efficiency_rating, efficiency_suggestions, created_at
)
SELECT
    id, target_id, run_id, attempt, role, provider, model,
    input_tokens, output_tokens, cached_tokens, cache_write_tokens, total_tokens,
    cost_usd, duration_secs, tool_calls, tool_errors, repeated_file_reads,
    files_changed, insertions, deletions, efficiency_rating, efficiency_suggestions, created_at
FROM session_usage;

DROP TABLE session_usage;
ALTER TABLE session_usage_v1 RENAME TO session_usage;

CREATE INDEX IF NOT EXISTS idx_session_usage_run_attempt
    ON session_usage (run_id, attempt, role);

CREATE INDEX IF NOT EXISTS idx_session_usage_target_role
    ON session_usage (target_id, role, created_at);
