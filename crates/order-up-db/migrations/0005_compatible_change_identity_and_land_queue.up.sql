-- Forward-compatible logical change identity (git patch-id --stable) and
-- per-repository serial/small-batch Land Queue tables.
CREATE TABLE IF NOT EXISTS change_identities (
    run_id TEXT NOT NULL REFERENCES runs(id),
    attempt INTEGER NOT NULL,
    head TEXT NOT NULL,
    base TEXT NOT NULL,
    patch_id TEXT NOT NULL,
    changed_paths TEXT NOT NULL DEFAULT '[]',
    review_passed INTEGER NOT NULL DEFAULT 0,
    review_detail TEXT,
    recorded_at TEXT NOT NULL,
    PRIMARY KEY(run_id, attempt, head)
);

CREATE INDEX IF NOT EXISTS idx_change_identities_run_patch
    ON change_identities (run_id, patch_id, review_passed DESC);

CREATE TABLE IF NOT EXISTS land_queue (
    id INTEGER PRIMARY KEY,
    repository TEXT NOT NULL,
    target_id TEXT NOT NULL,
    pr_number INTEGER NOT NULL,
    pr_url TEXT NOT NULL,
    branch TEXT NOT NULL,
    base_branch TEXT NOT NULL,
    queued_head TEXT NOT NULL,
    rebased_head TEXT,
    patch_id TEXT,
    run_id TEXT,
    state TEXT NOT NULL,
    reason TEXT NOT NULL DEFAULT '',
    failing_checks TEXT NOT NULL DEFAULT '[]',
    batch_id TEXT,
    queued_by TEXT NOT NULL DEFAULT '',
    queued_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);

CREATE UNIQUE INDEX IF NOT EXISTS idx_land_queue_active_pr
    ON land_queue (lower(repository), pr_number)
    WHERE state IN ('queued', 'rebasing', 'verifying', 'waiting_checks', 'merging');

CREATE INDEX IF NOT EXISTS idx_land_queue_repo_state
    ON land_queue (lower(repository), state, id ASC);
