-- Forward-compatible additive table for non-blocking sampled post-run quality
-- scorers (LLM-as-a-judge, LAB-114).
--
-- Idempotency key: (target_id, run_id, attempt, role, source_event, scorer_id, scorer_version).
-- Pre-dispatch claims atomically reserve daily invocation & spend caps against `dispatch_utc_day`
-- and track `judge_run_uuid`/`judge_session_id`/`cleanup_pending` for crash/timeout agent cleanup.
-- Judge token/cost usage is stored strictly separately from coding `session_usage`.

CREATE TABLE IF NOT EXISTS post_run_quality_scores (
    id TEXT PRIMARY KEY,
    target_id TEXT NOT NULL,
    repository TEXT NOT NULL,
    forge_authority TEXT NOT NULL DEFAULT '',
    run_id TEXT NOT NULL,
    attempt INTEGER NOT NULL,
    role TEXT NOT NULL,
    source_event TEXT NOT NULL,
    scorer_id TEXT NOT NULL,
    scorer_version TEXT NOT NULL,
    status TEXT NOT NULL CHECK (
        status IN ('scored', 'skipped', 'invalid', 'unavailable')
    ),
    label TEXT,
    score REAL,
    passing_score REAL NOT NULL,
    passed INTEGER,
    reason TEXT,
    evidence_state TEXT NOT NULL CHECK (
        evidence_state IN ('complete', 'partial', 'missing')
    ),
    evidence_refs_json TEXT NOT NULL DEFAULT '[]',
    run_stage TEXT NOT NULL,
    work_type TEXT,
    coder_provider TEXT,
    coder_model TEXT,
    judge_provider TEXT,
    judge_model TEXT,
    prompt_version TEXT,
    checkout_sha TEXT,
    config_digest TEXT,
    worker_revision TEXT,
    judge_input_tokens INTEGER,
    judge_output_tokens INTEGER,
    judge_total_tokens INTEGER,
    judge_cost_usd REAL,
    judge_duration_ms INTEGER,
    dispatched INTEGER NOT NULL DEFAULT 0,
    dispatch_utc_day TEXT NOT NULL DEFAULT '',
    judge_run_uuid TEXT,
    judge_session_id TEXT,
    reserved_cost_usd REAL,
    cleanup_pending INTEGER NOT NULL DEFAULT 0,
    lease_owner TEXT,
    lease_expires_at TEXT,
    cleanup_attempts INTEGER NOT NULL DEFAULT 0,
    next_cleanup_at TEXT,
    schema_path TEXT,
    created_at TEXT NOT NULL,
    UNIQUE (
        target_id,
        run_id,
        attempt,
        role,
        source_event,
        scorer_id,
        scorer_version
    )
);

CREATE INDEX IF NOT EXISTS idx_quality_scores_target_created
    ON post_run_quality_scores (target_id, created_at DESC);

CREATE INDEX IF NOT EXISTS idx_quality_scores_run_created
    ON post_run_quality_scores (run_id, created_at DESC);

CREATE INDEX IF NOT EXISTS idx_quality_scores_repo_created
    ON post_run_quality_scores (repository, forge_authority, created_at DESC);

CREATE INDEX IF NOT EXISTS idx_quality_scores_target_day_dispatched
    ON post_run_quality_scores (target_id, dispatch_utc_day, dispatched);

CREATE INDEX IF NOT EXISTS idx_quality_scores_cleanup_pending
    ON post_run_quality_scores (cleanup_pending, next_cleanup_at, lease_expires_at)
    WHERE cleanup_pending = 1;

-- Immutable creation-time repository & forge authority provenance for runs so
-- reassigning a target to a different repository or forge can never expose
-- historical pre-publication runs under the new repository/forge (`LAB-114`).
CREATE TABLE IF NOT EXISTS run_provenance (
    run_id TEXT PRIMARY KEY,
    target_id TEXT NOT NULL,
    repository TEXT NOT NULL,
    forge_authority TEXT NOT NULL DEFAULT '',
    created_at TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_run_provenance_target_repo
    ON run_provenance (target_id, repository, forge_authority);
