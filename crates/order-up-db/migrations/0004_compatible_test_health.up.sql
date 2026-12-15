-- Forward-compatible test outcome history for flaky/broken test classification
-- (exposed to agents via GET /api/v1/tests and order-up-tests).
CREATE TABLE IF NOT EXISTS test_outcomes (
    id INTEGER PRIMARY KEY,
    repository TEXT NOT NULL,
    test_name TEXT NOT NULL,
    source TEXT NOT NULL,
    outcome TEXT NOT NULL,
    head TEXT,
    branch TEXT,
    run_id TEXT,
    detail_url TEXT,
    observed_at TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_test_outcomes_repo_name_time
    ON test_outcomes (repository, test_name, observed_at DESC);

CREATE INDEX IF NOT EXISTS idx_test_outcomes_observed_at
    ON test_outcomes (observed_at DESC);
