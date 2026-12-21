DROP TRIGGER IF EXISTS trg_controller_events_job_obs_pending;
DROP INDEX IF EXISTS idx_controller_events_gate_points_rowid;
DROP INDEX IF EXISTS idx_job_observation_rollup_pending_event;
DROP INDEX IF EXISTS idx_job_observation_rollup_pending_kitchen;
DROP TABLE IF EXISTS job_observation_rollup_pending;
DROP TABLE IF EXISTS job_observation_rollup_runners;
DROP TABLE IF EXISTS job_observation_rollup_totals;
