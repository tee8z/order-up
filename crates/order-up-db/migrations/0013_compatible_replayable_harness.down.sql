-- Cleanly reverse 0013_compatible_replayable_harness.
DROP INDEX IF EXISTS idx_verifier_stage_receipts_run;
DROP TABLE IF EXISTS verifier_stage_receipts;
DROP INDEX IF EXISTS idx_run_checkpoints_run;
DROP TABLE IF EXISTS run_checkpoints;
DROP INDEX IF EXISTS idx_attempt_events_run_kind;
DROP TABLE IF EXISTS attempt_events;
