-- Forward-compatible additive tables for Order Up's SQLite-native replayable
-- agent harness (LAB-173):
--   1. `attempt_events`: bounded, deduplicated structured event log per
--      `(run_id, attempt)` capturing Paseo/Buzz tool calls, milestones,
--      verifier stages, and recovery notes.
--   2. `run_checkpoints`: multi-backend workspace & progress snapshots
--      (`local_patch`, `buzz_sandbox`, `remote_git_ref`, `metadata_only`)
--      with deterministic verification state.
--   3. `verifier_stage_receipts`: intra-run stage replay cache keyed by
--      `(run_id, head, tree, stage_hash, phase, stage_name)` and
--      `inputs_digest`.

CREATE TABLE IF NOT EXISTS attempt_events (
    run_id          TEXT NOT NULL,
    attempt         INTEGER NOT NULL,
    seq             INTEGER NOT NULL,
    ts              TEXT NOT NULL,
    source          TEXT NOT NULL CHECK (
        source IN (
            'paseo_tool',
            'paseo_text',
            'buzz_thread',
            'lab_job',
            'verifier',
            'mcp_checkpoint',
            'sandbox',
            'controller'
        )
    ),
    kind            TEXT NOT NULL CHECK (
        kind IN (
            'tool_call',
            'tool_result',
            'checkpoint',
            'stage_pass',
            'stage_fail',
            'error',
            'note'
        )
    ),
    tool_name       TEXT,
    target          TEXT,
    status          TEXT,
    summary         TEXT NOT NULL,
    digest          TEXT,
    source_event_id TEXT NOT NULL,
    PRIMARY KEY (run_id, attempt, seq),
    UNIQUE (run_id, attempt, source_event_id)
);

CREATE INDEX IF NOT EXISTS idx_attempt_events_run_kind
    ON attempt_events (run_id, attempt, kind, seq);

CREATE TABLE IF NOT EXISTS run_checkpoints (
    id                  TEXT PRIMARY KEY,
    run_id              TEXT NOT NULL,
    attempt             INTEGER NOT NULL,
    seq                 INTEGER NOT NULL,
    created_at          TEXT NOT NULL,
    trigger             TEXT NOT NULL CHECK (
        trigger IN (
            'periodic',
            'mcp',
            'coder_error',
            'coder_timeout',
            'sandbox_ended',
            'verify_fail',
            'review_revision'
        )
    ),
    storage_kind        TEXT NOT NULL CHECK (
        storage_kind IN (
            'local_patch',
            'buzz_sandbox',
            'remote_git_ref',
            'metadata_only'
        )
    ),
    base_sha            TEXT NOT NULL,
    head_sha            TEXT,
    tree_sha            TEXT,
    patch_path          TEXT,
    remote_branch       TEXT,
    buzz_channel_id     TEXT,
    buzz_thread_root    TEXT,
    buzz_agent_pubkey   TEXT,
    buzz_sandbox_name   TEXT,
    buzz_checkpoint_key TEXT,
    buzz_checkpoint_src TEXT,
    provider            TEXT,
    model               TEXT,
    profile_hash        TEXT NOT NULL,
    stage_hash          TEXT,
    fingerprint         TEXT NOT NULL,
    changed_paths_json  TEXT NOT NULL DEFAULT '[]',
    diffstat            TEXT,
    progress_json       TEXT NOT NULL DEFAULT '{}',
    verification_status TEXT NOT NULL CHECK (
        verification_status IN ('pending', 'valid', 'invalidated', 'quarantined')
    ),
    invalidation_reason TEXT,
    verified_at         TEXT
);

CREATE INDEX IF NOT EXISTS idx_run_checkpoints_run
    ON run_checkpoints (run_id, attempt DESC, seq DESC);

CREATE TABLE IF NOT EXISTS verifier_stage_receipts (
    run_id        TEXT NOT NULL,
    head          TEXT NOT NULL,
    tree          TEXT NOT NULL,
    stage_hash    TEXT NOT NULL,
    phase         TEXT NOT NULL,
    stage_name    TEXT NOT NULL,
    inputs_digest TEXT NOT NULL,
    outcome       TEXT NOT NULL CHECK (outcome IN ('pass', 'fail')),
    duration_ms   INTEGER,
    attempt       INTEGER NOT NULL,
    recorded_at   TEXT NOT NULL,
    PRIMARY KEY (run_id, head, tree, stage_hash, phase, stage_name)
);

CREATE INDEX IF NOT EXISTS idx_verifier_stage_receipts_run
    ON verifier_stage_receipts (run_id, attempt, recorded_at DESC);
