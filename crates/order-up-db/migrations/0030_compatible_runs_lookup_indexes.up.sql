-- Supporting indexes for issue-scoped and PR-URL-scoped run lookups so
-- `runs_for_issue` and `latest_run_id_for_pr_url` seek directly in reverse
-- `(created, rowid)` order without scanning `runs` or using a temp B-tree.
CREATE INDEX IF NOT EXISTS idx_runs_issue_created
    ON runs (issue_id, created);

CREATE INDEX IF NOT EXISTS idx_runs_pr_url_created
    ON runs (pr_url, created)
    WHERE pr_url IS NOT NULL;
