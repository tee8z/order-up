-- Cleanly reverse 0008_compatible_land_queue_stacks.
-- Blocked children cannot exist without the new index/state: dequeue them first.
UPDATE land_queue SET state = 'dequeued', reason = 'Stack support removed (migration rollback).'
    WHERE state = 'blocked';
DROP INDEX IF EXISTS idx_land_queue_depends_on;
DROP INDEX IF EXISTS idx_land_queue_active_pr;
CREATE UNIQUE INDEX IF NOT EXISTS idx_land_queue_active_pr
    ON land_queue (lower(repository), pr_number)
    WHERE state IN ('queued', 'rebasing', 'verifying', 'waiting_checks', 'merging');
ALTER TABLE land_queue DROP COLUMN stack_base;
ALTER TABLE land_queue DROP COLUMN depends_on_pr;
