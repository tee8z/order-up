-- Stack-aware Land Queue (LAB-135): `blocked` children wait on a parent PR.
-- Additive columns plus a recreated active-PR unique index that also covers `blocked`.

ALTER TABLE land_queue ADD COLUMN depends_on_pr INTEGER;
ALTER TABLE land_queue ADD COLUMN stack_base TEXT;

DROP INDEX IF EXISTS idx_land_queue_active_pr;
CREATE UNIQUE INDEX IF NOT EXISTS idx_land_queue_active_pr
    ON land_queue (lower(repository), pr_number)
    WHERE state IN ('queued', 'rebasing', 'verifying', 'waiting_checks', 'merging', 'blocked');

CREATE INDEX IF NOT EXISTS idx_land_queue_depends_on
    ON land_queue (lower(repository), depends_on_pr)
    WHERE depends_on_pr IS NOT NULL;
