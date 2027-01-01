-- Refuse even an explicit data-loss downgrade while reconciliation is pending.
CREATE TEMP TABLE close_rollback_guard (pending INTEGER CHECK (pending = 0));
INSERT INTO close_rollback_guard SELECT EXISTS(SELECT 1 FROM pending_pr_closes);
DROP TABLE close_rollback_guard;
DROP TABLE pending_pr_closes;
