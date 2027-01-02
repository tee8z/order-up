-- Cleanly reverse 0048_compatible_workflow_proposals.
DROP TABLE IF EXISTS workflow_proposal_scope_waits;
DROP TABLE IF EXISTS workflow_proposal_pending_deliveries;
DROP TABLE IF EXISTS workflow_proposal_scopes;
DROP TABLE IF EXISTS workflow_proposal_assignments;
DROP INDEX IF EXISTS idx_workflow_proposal_audit_proposal;
DROP TABLE IF EXISTS workflow_proposal_audit;
DROP TABLE IF EXISTS workflow_proposal_consumed_events;
DROP INDEX IF EXISTS idx_workflow_proposals_pr_url;
DROP INDEX IF EXISTS idx_workflow_proposals_run_attempt;
DROP TABLE IF EXISTS workflow_proposals;
