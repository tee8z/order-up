-- Owner-approved, one-time, immutable staging image build approvals and builds.
CREATE TABLE staging_image_build_approvals (
    approval_id TEXT PRIMARY KEY,
    request_id TEXT NOT NULL UNIQUE,
    build_key TEXT NOT NULL,
    intent_hash TEXT NOT NULL,
    kind TEXT NOT NULL,
    repository TEXT NOT NULL,
    workflow TEXT NOT NULL,
    ref_name TEXT NOT NULL,
    git_ref TEXT NOT NULL,
    expected_sha TEXT NOT NULL,
    expected_worker_tree TEXT,
    expected_parent_digest TEXT,
    approved_by TEXT NOT NULL,
    origin_server_id TEXT NOT NULL,
    origin_agent_id TEXT NOT NULL,
    submission_id TEXT NOT NULL,
    approved_at INTEGER NOT NULL,
    expires_at INTEGER NOT NULL,
    consumed_at INTEGER,
    consumed_by_request_id TEXT
);

CREATE TABLE staging_image_builds (
    request_id TEXT PRIMARY KEY,
    build_key TEXT NOT NULL,
    intent_hash TEXT NOT NULL,
    kind TEXT NOT NULL,
    repository TEXT NOT NULL,
    workflow TEXT NOT NULL,
    ref_name TEXT NOT NULL,
    git_ref TEXT NOT NULL,
    expected_sha TEXT NOT NULL,
    expected_worker_tree TEXT,
    expected_parent_digest TEXT,
    status TEXT NOT NULL,
    approval_id TEXT NOT NULL UNIQUE REFERENCES staging_image_build_approvals(approval_id),
    approved_by TEXT NOT NULL,
    dispatch_started_at INTEGER NOT NULL,
    dispatched_at INTEGER,
    run_id TEXT,
    run_attempt INTEGER,
    run_url TEXT,
    evidence_json TEXT,
    hold_reason TEXT,
    error_message TEXT,
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL
);

CREATE UNIQUE INDEX idx_staging_image_builds_active_build_key
    ON staging_image_builds (build_key)
    WHERE status IN ('dispatching', 'dispatched', 'uncertain');

CREATE INDEX idx_staging_image_builds_build_key
    ON staging_image_builds (build_key, created_at DESC);
