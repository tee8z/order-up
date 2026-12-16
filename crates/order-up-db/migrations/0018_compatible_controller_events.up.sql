-- Forward-compatible additive schema for scoped controller attempt events and
-- the interval identities projected from them (LAB-220).
--
-- Every object here is new or an additive nullable column, so an earlier
-- release keeps reading and writing this database beside it (the
-- `compatible` name mark), and Litestream replicas restore it unchanged.
--
-- `controller_events` is the append-only ledger of untrusted observer
-- telemetry. `execution_intervals`, `worker_claims`, `capacity_samples` and
-- `test_case_results` are projections rebuilt from it. None of these tables
-- feeds `verification_receipts` or `land_queue`.

-- One immutable identity per kitchen (database). It travels with the file
-- through Litestream and PV restores, so events can be scoped to it.
CREATE TABLE IF NOT EXISTS kitchen_identity (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    kitchen_id TEXT NOT NULL,
    created_at TEXT NOT NULL
);

-- Seed a random UUIDv4 exactly once.
INSERT INTO kitchen_identity (id, kitchen_id, created_at)
SELECT 1,
       lower(substr(h, 1, 8) || '-' || substr(h, 9, 4) || '-4' || substr(h, 14, 3) || '-'
             || substr('89ab', 1 + (abs(random()) % 4), 1) || substr(h, 18, 3) || '-'
             || substr(h, 21, 12)),
       strftime('%Y-%m-%dT%H:%M:%SZ', 'now')
FROM (SELECT hex(randomblob(16)) AS h)
WHERE NOT EXISTS (SELECT 1 FROM kitchen_identity);

CREATE TABLE IF NOT EXISTS controller_events (
    event_id TEXT PRIMARY KEY,
    schema_version INTEGER NOT NULL,
    observer TEXT NOT NULL CHECK (observer IN ('agent', 'gate', 'test_runner', 'verifier', 'controller')),
    kind TEXT NOT NULL CHECK (kind IN ('start', 'heartbeat', 'end', 'point')),
    source_event_id TEXT NOT NULL,
    interval_id TEXT,
    parent_interval_id TEXT,
    kitchen_id TEXT NOT NULL,
    repo TEXT NOT NULL,
    feature TEXT,
    workstream_id TEXT,
    contribution_id TEXT,
    run_id TEXT,
    attempt INTEGER,
    candidate_sha TEXT,
    target_sha TEXT,
    pr_number INTEGER,
    gate TEXT,
    source_time_ns INTEGER NOT NULL,
    received_at_ns INTEGER NOT NULL,
    payload_json TEXT NOT NULL CHECK (json_valid(payload_json)),
    payload_hash TEXT NOT NULL,
    UNIQUE (observer, source_event_id)
);

CREATE INDEX IF NOT EXISTS idx_controller_events_interval
    ON controller_events (interval_id, source_time_ns);
CREATE INDEX IF NOT EXISTS idx_controller_events_run
    ON controller_events (repo, run_id, attempt, source_time_ns);

-- A redelivery of `(observer, source_event_id)` with a different payload keeps
-- the original event and lands here instead of being silently dropped.
CREATE TABLE IF NOT EXISTS controller_event_conflicts (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    observer TEXT NOT NULL,
    source_event_id TEXT NOT NULL,
    original_event_id TEXT NOT NULL,
    original_payload_hash TEXT NOT NULL,
    conflicting_payload_hash TEXT NOT NULL,
    conflicting_payload_json TEXT NOT NULL CHECK (json_valid(conflicting_payload_json)),
    kitchen_id TEXT NOT NULL,
    repo TEXT NOT NULL,
    received_at_ns INTEGER NOT NULL,
    UNIQUE (observer, source_event_id, conflicting_payload_hash)
);

-- Rebuildable interval projection. `status_rank` only rises
-- (0 queued, 10 active, 20 terminal); a terminal row keeps its first
-- `finished_at_ns` and `end_reason`.
CREATE TABLE IF NOT EXISTS execution_intervals (
    interval_id TEXT PRIMARY KEY,
    parent_interval_id TEXT,
    kitchen_id TEXT NOT NULL,
    repo TEXT NOT NULL,
    feature TEXT,
    workstream_id TEXT,
    contribution_id TEXT,
    run_id TEXT,
    attempt INTEGER,
    kind TEXT NOT NULL CHECK (kind IN ('queue', 'admit', 'provision', 'setup', 'run', 'cleanup', 'review', 'verify', 'land', 'coding')),
    runtime TEXT NOT NULL CHECK (runtime IN ('local', 'remote')),
    worker TEXT,
    claim_name TEXT,
    claim_uid TEXT,
    slot TEXT,
    agent TEXT,
    provider TEXT,
    model TEXT,
    role TEXT,
    stage TEXT,
    queue_reason TEXT,
    requested_cpu_millis INTEGER,
    requested_mem_mib INTEGER,
    measured_cpu_millis INTEGER,
    measured_mem_mib INTEGER,
    started_at_ns INTEGER NOT NULL,
    finished_at_ns INTEGER,
    last_observed_at_ns INTEGER NOT NULL,
    end_reason TEXT,
    failure_category TEXT,
    status_rank INTEGER NOT NULL DEFAULT 0 CHECK (status_rank IN (0, 10, 20))
);

CREATE INDEX IF NOT EXISTS idx_execution_intervals_window
    ON execution_intervals (started_at_ns, finished_at_ns);
CREATE INDEX IF NOT EXISTS idx_execution_intervals_run
    ON execution_intervals (repo, run_id, attempt);
CREATE INDEX IF NOT EXISTS idx_execution_intervals_parent
    ON execution_intervals (parent_interval_id);

-- Worker claim identity, timings and lease, persisted before teardown.
CREATE TABLE IF NOT EXISTS worker_claims (
    claim_uid TEXT PRIMARY KEY,
    claim_name TEXT,
    kitchen_id TEXT NOT NULL,
    repo TEXT NOT NULL,
    run_id TEXT,
    attempt INTEGER,
    interval_id TEXT,
    worker TEXT,
    slot TEXT,
    lease_expires_at_ns INTEGER,
    first_observed_at_ns INTEGER NOT NULL,
    last_observed_at_ns INTEGER NOT NULL,
    released_at_ns INTEGER
);

-- Observed quota and usage snapshots.
CREATE TABLE IF NOT EXISTS capacity_samples (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    event_id TEXT NOT NULL UNIQUE,
    kitchen_id TEXT NOT NULL,
    repo TEXT NOT NULL,
    scope TEXT NOT NULL,
    quota_cpu_millis INTEGER,
    quota_mem_mib INTEGER,
    used_cpu_millis INTEGER,
    used_mem_mib INTEGER,
    slots_total INTEGER,
    slots_used INTEGER,
    observed_at_ns INTEGER NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_capacity_samples_observed
    ON capacity_samples (kitchen_id, observed_at_ns);

CREATE TABLE IF NOT EXISTS test_case_results (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    kitchen_id TEXT NOT NULL,
    repo TEXT NOT NULL,
    run_id TEXT NOT NULL,
    attempt INTEGER NOT NULL DEFAULT 0,
    interval_id TEXT,
    suite TEXT NOT NULL,
    case_name TEXT NOT NULL,
    outcome TEXT NOT NULL CHECK (outcome IN ('passed', 'failed', 'skipped', 'flaky', 'error')),
    duration_ms INTEGER,
    observed_at_ns INTEGER NOT NULL,
    UNIQUE (repo, run_id, attempt, suite, case_name)
);

-- Observer credentials scoped to one kitchen, repository, observer role and
-- optionally one run. Only the SHA-256 digest of the bearer token is stored.
CREATE TABLE IF NOT EXISTS controller_event_tokens (
    token_hash TEXT PRIMARY KEY,
    observer TEXT NOT NULL CHECK (observer IN ('agent', 'gate', 'test_runner', 'verifier', 'controller')),
    kitchen_id TEXT NOT NULL,
    repo TEXT NOT NULL CHECK (repo <> ''),
    run_id TEXT,
    created_at TEXT NOT NULL,
    revoked_at TEXT
);

-- Additive hardening of existing tables. Writers from earlier releases leave
-- `claim_id` NULL, so the partial unique index never rejects their inserts.
ALTER TABLE verification_receipts ADD COLUMN claim_id TEXT;
CREATE UNIQUE INDEX IF NOT EXISTS idx_verification_receipts_claim_identity
    ON verification_receipts (target_id, base_sha, tree_sha, policy_hash, profile_hash, tier, source)
    WHERE claim_id IS NOT NULL;

ALTER TABLE eval_runs ADD COLUMN suite_version TEXT;
ALTER TABLE eval_runs ADD COLUMN suite_hash TEXT;
ALTER TABLE eval_trials ADD COLUMN score REAL;
ALTER TABLE rounds ADD COLUMN reviewer_model TEXT;
