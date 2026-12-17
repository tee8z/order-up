-- Revert migration 0027.

DROP INDEX IF EXISTS idx_run_thread_events_undelivered;
DROP TABLE IF EXISTS run_thread_events;

DROP INDEX IF EXISTS idx_run_questions_run_status;
DROP TABLE IF EXISTS run_questions;

DROP INDEX IF EXISTS idx_run_worker_sessions_run_attempt;
DROP INDEX IF EXISTS idx_run_worker_sessions_agent;
DROP TABLE IF EXISTS run_worker_sessions;

DROP INDEX IF EXISTS idx_run_paseo_bindings_server;
DROP INDEX IF EXISTS idx_run_paseo_bindings_conv;
DROP TABLE IF EXISTS run_paseo_bindings;
