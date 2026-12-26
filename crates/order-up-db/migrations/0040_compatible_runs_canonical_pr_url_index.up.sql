-- Expression index supporting case-insensitive, trailing-slash-normalized
-- GitHub PR URL lookups (`runs_for_canonical_pr`) in reverse `(created, rowid)` order
-- without scanning `runs` or materializing a temp B-tree.
CREATE INDEX IF NOT EXISTS idx_runs_canonical_pr_url_created
    ON runs (lower(rtrim(pr_url, '/')), created)
    WHERE pr_url IS NOT NULL;
