-- Forward-compatible additive table for speculative parallel Land Queue lanes
-- (LAB-107, opt-in for Kubernetes / high-capacity multi-node hosts).
--
-- Persists cumulative speculative stacks (`base + PR_0 + ... + PR_k`) and their
-- verified git tree SHA + policy digest so passing lanes can promote cleanly
-- across squash-merges and async GitHub check ticks while failing closed on
-- any external base drift.

CREATE TABLE IF NOT EXISTS land_speculative_lanes (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    train_id TEXT NOT NULL,
    entry_id INTEGER NOT NULL,
    repository TEXT NOT NULL,
    pr_number INTEGER NOT NULL,
    lane_index INTEGER NOT NULL,
    base_sha TEXT NOT NULL,
    queued_head TEXT NOT NULL,
    speculative_head TEXT NOT NULL,
    speculative_tree TEXT NOT NULL,
    policy_hash TEXT NOT NULL,
    predecessor_entry_ids TEXT NOT NULL DEFAULT '[]',
    state TEXT NOT NULL,
    detail TEXT NOT NULL DEFAULT '',
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_land_speculative_lanes_train
    ON land_speculative_lanes(train_id, lane_index);

CREATE INDEX IF NOT EXISTS idx_land_speculative_lanes_entry
    ON land_speculative_lanes(entry_id, id DESC);
