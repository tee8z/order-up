-- Per-repository semantic merge risk gate assessments (`[targets.<id>.merge.risk_gate]`, OUOSS-71).
-- Crash-safe: a `pending` row (eligible=0) is inserted before launching the read-only
-- `merge_gate` agent session so restarts never silently reroll or grant implicit pass.
CREATE TABLE IF NOT EXISTS merge_risk_assessments (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    run_id TEXT NOT NULL,
    attempt INTEGER NOT NULL,
    target_id TEXT NOT NULL,
    pr_number INTEGER NOT NULL,
    pr_url TEXT NOT NULL,
    head TEXT NOT NULL,
    mode TEXT NOT NULL CHECK(mode IN ('observe', 'enforce')),
    status TEXT NOT NULL CHECK(status IN ('pending', 'completed', 'failed')),
    eligible INTEGER NOT NULL DEFAULT 0 CHECK(eligible IN (0, 1)),
    overall_risk TEXT CHECK(overall_risk IS NULL OR overall_risk IN ('low', 'medium', 'high')),
    effective_risk TEXT CHECK(effective_risk IS NULL OR effective_risk IN ('low', 'medium', 'high')),
    provider TEXT NOT NULL,
    model TEXT NOT NULL,
    session_id TEXT NOT NULL,
    assessment_json TEXT,
    decision_reason TEXT NOT NULL DEFAULT '',
    pr_comment_posted INTEGER NOT NULL DEFAULT 0 CHECK(pr_comment_posted IN (0, 1)),
    created TEXT NOT NULL,
    updated TEXT NOT NULL,
    UNIQUE(run_id, attempt, head)
);

CREATE INDEX IF NOT EXISTS idx_merge_risk_assessments_target
    ON merge_risk_assessments(target_id, mode, status, effective_risk);

CREATE INDEX IF NOT EXISTS idx_merge_risk_assessments_run
    ON merge_risk_assessments(run_id, head);
