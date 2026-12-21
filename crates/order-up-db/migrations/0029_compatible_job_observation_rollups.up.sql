-- Incremental rollup tables for read-only worker job observation Prometheus totals.
-- Keeps /metrics scrapes O(1) instead of scanning controller_events while
-- preserving u64::saturating_add totals, durable arrival-order MAX_RUNNERS
-- pinning, and mixed-version compatibility when an older 0028 writer inserts
-- into controller_events while migration 0029 is installed.
CREATE TABLE IF NOT EXISTS job_observation_rollup_totals (
    kitchen_id TEXT PRIMARY KEY,
    heavy_gate_admitted TEXT NOT NULL DEFAULT '0',
    heavy_gate_timed_out TEXT NOT NULL DEFAULT '0',
    heavy_gate_denied TEXT NOT NULL DEFAULT '0',
    heavy_gate_wait_ms TEXT NOT NULL DEFAULT '0',
    work_split_samples TEXT NOT NULL DEFAULT '0',
    work_split_observed_ms TEXT NOT NULL DEFAULT '0',
    work_split_managed_ms TEXT NOT NULL DEFAULT '0',
    work_split_idle_ms TEXT NOT NULL DEFAULT '0',
    runner_results_total TEXT NOT NULL DEFAULT '0'
);

CREATE TABLE IF NOT EXISTS job_observation_rollup_runners (
    kitchen_id TEXT NOT NULL,
    runner TEXT NOT NULL,
    admitted_order INTEGER NOT NULL,
    passed_count TEXT NOT NULL DEFAULT '0',
    passed_duration_ms TEXT NOT NULL DEFAULT '0',
    failed_count TEXT NOT NULL DEFAULT '0',
    failed_duration_ms TEXT NOT NULL DEFAULT '0',
    skipped_count TEXT NOT NULL DEFAULT '0',
    skipped_duration_ms TEXT NOT NULL DEFAULT '0',
    errored_count TEXT NOT NULL DEFAULT '0',
    errored_duration_ms TEXT NOT NULL DEFAULT '0',
    PRIMARY KEY (kitchen_id, runner)
);

CREATE TABLE IF NOT EXISTS job_observation_rollup_pending (
    seq INTEGER PRIMARY KEY,
    kitchen_id TEXT NOT NULL,
    event_id TEXT NOT NULL,
    payload_json TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_job_observation_rollup_pending_kitchen
    ON job_observation_rollup_pending (kitchen_id, seq);

CREATE INDEX IF NOT EXISTS idx_job_observation_rollup_pending_event
    ON job_observation_rollup_pending (kitchen_id, event_id);

CREATE INDEX IF NOT EXISTS idx_controller_events_gate_points_rowid
    ON controller_events (kitchen_id)
    WHERE observer = 'gate' AND kind = 'point';

CREATE TRIGGER IF NOT EXISTS trg_controller_events_job_obs_pending
AFTER INSERT ON controller_events
WHEN NEW.observer = 'gate' AND NEW.kind = 'point'
BEGIN
    INSERT INTO job_observation_rollup_pending (kitchen_id, event_id, payload_json)
    VALUES (NEW.kitchen_id, NEW.event_id, NEW.payload_json);
END;
