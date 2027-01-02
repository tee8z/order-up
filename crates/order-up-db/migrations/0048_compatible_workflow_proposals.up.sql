-- Owner-authorized workflow draft proposals, durable single-use approval
-- event consumption, and append-only audit trail.
--
-- Forward-compatible (`0048_compatible_*`, leaving 0047 reserved for PR #401):
-- older releases can run beside these tables without touching them.

CREATE TABLE workflow_proposals (
    proposal_id TEXT PRIMARY KEY,
    target_id TEXT NOT NULL,
    developer TEXT NOT NULL,
    owner_pubkey TEXT NOT NULL,
    agent_pubkey TEXT NOT NULL,
    channel_id TEXT NOT NULL,
    thread_root TEXT NOT NULL,
    kitchen TEXT NOT NULL,
    run_id TEXT NOT NULL,
    session TEXT NOT NULL,
    attempt TEXT NOT NULL,
    project TEXT NOT NULL,
    repository TEXT NOT NULL,
    base_ref TEXT NOT NULL,
    base TEXT NOT NULL,
    branch TEXT NOT NULL,
    paths_json TEXT NOT NULL,
    candidate_ref TEXT NOT NULL,
    candidate_tree TEXT NOT NULL,
    patch_sha256 TEXT NOT NULL,
    retained_patch BLOB NOT NULL,
    state TEXT NOT NULL,
    created_at INTEGER NOT NULL,
    expires_at INTEGER NOT NULL,
    verified_at INTEGER,
    approved_event_id TEXT,
    approved_event_json TEXT,
    approved_at INTEGER,
    published_head TEXT,
    published_pr_url TEXT,
    last_failure_kind TEXT,
    last_failure_summary TEXT
);

CREATE INDEX idx_workflow_proposals_run_attempt
    ON workflow_proposals (run_id, attempt);

CREATE INDEX idx_workflow_proposals_pr_url
    ON workflow_proposals (published_pr_url)
    WHERE published_pr_url IS NOT NULL;

CREATE TABLE workflow_proposal_consumed_events (
    event_id TEXT PRIMARY KEY,
    proposal_id TEXT NOT NULL REFERENCES workflow_proposals(proposal_id) ON DELETE CASCADE,
    owner_pubkey TEXT NOT NULL,
    expires_at INTEGER NOT NULL,
    consumed_at INTEGER NOT NULL
);

CREATE TABLE workflow_proposal_audit (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    proposal_id TEXT NOT NULL REFERENCES workflow_proposals(proposal_id) ON DELETE CASCADE,
    event_kind TEXT NOT NULL,
    actor_role TEXT NOT NULL,
    failure_kind TEXT,
    summary TEXT NOT NULL,
    created_at INTEGER NOT NULL
);

CREATE INDEX idx_workflow_proposal_audit_proposal
    ON workflow_proposal_audit (proposal_id, id);

CREATE TABLE workflow_proposal_assignments (
    run_id TEXT NOT NULL,
    attempt TEXT NOT NULL,
    target_id TEXT NOT NULL,
    kitchen_id TEXT NOT NULL,
    session_id TEXT NOT NULL,
    agent_pubkey TEXT NOT NULL,
    channel_id TEXT NOT NULL,
    thread_root TEXT NOT NULL,
    project TEXT NOT NULL DEFAULT '',
    repository TEXT NOT NULL,
    base_ref TEXT NOT NULL,
    base TEXT NOT NULL,
    branch TEXT NOT NULL,
    allowed_paths_json TEXT NOT NULL,
    expires_at INTEGER NOT NULL,
    active INTEGER NOT NULL DEFAULT 1,
    PRIMARY KEY (run_id, attempt)
);

CREATE TABLE workflow_proposal_scopes (
    run_id TEXT NOT NULL,
    attempt TEXT NOT NULL,
    target_id TEXT NOT NULL,
    repository TEXT NOT NULL,
    base_ref TEXT NOT NULL,
    base TEXT NOT NULL,
    branch TEXT NOT NULL,
    allowed_paths_json TEXT NOT NULL,
    expires_at INTEGER NOT NULL,
    active INTEGER NOT NULL DEFAULT 1,
    PRIMARY KEY (run_id, attempt)
);

CREATE TABLE workflow_proposal_pending_deliveries (
    run_id TEXT NOT NULL,
    attempt TEXT NOT NULL,
    gk_proposal_id TEXT NOT NULL,
    repository TEXT NOT NULL,
    base_ref TEXT NOT NULL,
    base TEXT NOT NULL,
    branch TEXT NOT NULL,
    paths_json TEXT NOT NULL,
    denied_paths_json TEXT,
    candidate_tree TEXT NOT NULL,
    patch_sha256 TEXT NOT NULL,
    patch_bytes INTEGER NOT NULL,
    status TEXT NOT NULL,
    controller_proposal_id TEXT,
    last_error TEXT,
    created_at INTEGER NOT NULL,
    updated_at INTEGER NOT NULL,
    PRIMARY KEY (run_id, attempt)
);

CREATE TABLE workflow_proposal_scope_waits (
    run_id TEXT NOT NULL,
    attempt TEXT NOT NULL,
    base TEXT NOT NULL,
    waited_at INTEGER NOT NULL,
    resumed_at INTEGER,
    PRIMARY KEY (run_id, attempt)
);
