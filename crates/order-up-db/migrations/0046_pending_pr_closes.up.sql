-- Older writers must not bypass an unresolved close on rollback.
CREATE TABLE pending_pr_closes (
    repository TEXT NOT NULL COLLATE NOCASE,
    pr_number INTEGER NOT NULL,
    run_id TEXT NOT NULL UNIQUE,
    target_id TEXT NOT NULL,
    branch TEXT NOT NULL,
    PRIMARY KEY (repository, pr_number)
);
