-- The schema takes no new triggers. The application now invalidates
-- run_pr_observations in the transaction that writes runs.
--
-- An earlier release writing beside this one does not invalidate. A row is
-- therefore not proof that it describes the current runs.pr_url. A reader must
-- check that before it trusts a row.
DROP TRIGGER IF EXISTS run_pr_observations_insert;
DROP TRIGGER IF EXISTS run_pr_observations_update;
DROP TRIGGER IF EXISTS run_pr_observations_delete;
