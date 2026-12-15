-- Cleanly reverse 0012_compatible_session_usage.
DROP INDEX IF EXISTS idx_session_usage_target_role;
DROP INDEX IF EXISTS idx_session_usage_run_attempt;
DROP TABLE IF EXISTS session_usage;
