-- Revert migration 0028. Fails explicitly (without OR IGNORE) if multi-repo
-- or multi-run rows share an (observer, source_event_id) so rollback cannot
-- silently discard recorded events or conflicts.

DROP INDEX IF EXISTS idx_controller_event_tokens_run;
ALTER TABLE controller_event_tokens DROP COLUMN expires_at;
ALTER TABLE controller_event_tokens DROP COLUMN attempt;
ALTER TABLE controller_event_tokens DROP COLUMN capability;

CREATE TABLE controller_event_conflicts_v1 (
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

INSERT INTO controller_event_conflicts_v1 (
    id, observer, source_event_id, original_event_id, original_payload_hash,
    conflicting_payload_hash, conflicting_payload_json, kitchen_id, repo, received_at_ns
)
SELECT
    id, observer, source_event_id, original_event_id, original_payload_hash,
    conflicting_payload_hash, conflicting_payload_json, kitchen_id, repo, received_at_ns
FROM controller_event_conflicts;

DROP TABLE controller_event_conflicts;
ALTER TABLE controller_event_conflicts_v1 RENAME TO controller_event_conflicts;

CREATE TABLE controller_events_v1 (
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

INSERT INTO controller_events_v1 (
    event_id, schema_version, observer, kind, source_event_id, interval_id,
    parent_interval_id, kitchen_id, repo, feature, workstream_id, contribution_id,
    run_id, attempt, candidate_sha, target_sha, pr_number, gate, source_time_ns,
    received_at_ns, payload_json, payload_hash
)
SELECT
    event_id, schema_version, observer, kind, source_event_id, interval_id,
    parent_interval_id, kitchen_id, repo, feature, workstream_id, contribution_id,
    run_id, attempt, candidate_sha, target_sha, pr_number, gate, source_time_ns,
    received_at_ns, payload_json, payload_hash
FROM controller_events;

DROP TABLE controller_events;
ALTER TABLE controller_events_v1 RENAME TO controller_events;

CREATE INDEX idx_controller_events_interval
    ON controller_events (interval_id, source_time_ns);
CREATE INDEX idx_controller_events_run
    ON controller_events (repo, run_id, attempt, source_time_ns);
CREATE INDEX idx_controller_events_gate_points
    ON controller_events (kitchen_id, source_time_ns, event_id)
    WHERE observer = 'gate' AND kind = 'point';
