-- Forward-compatible additive table for unified trusted verification receipts
-- (LAB-165).
--
-- Records cryptographic verification evidence bound to `(target_id, base_sha,
-- tree_sha, policy_hash, profile_hash, tier)` whenever Order Up's isolated
-- verifier passes (pipeline runs, Land Queue, speculative lanes, batch tips,
-- or `order-up-pr verify`) so Land Queue can promote exact matching trees
-- without re-running redundant full gates.

CREATE TABLE IF NOT EXISTS verification_receipts (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    target_id TEXT NOT NULL,
    repository TEXT NOT NULL,
    base_sha TEXT NOT NULL,
    commit_sha TEXT NOT NULL,
    tree_sha TEXT NOT NULL,
    policy_hash TEXT NOT NULL,
    profile_hash TEXT NOT NULL,
    tier TEXT NOT NULL CHECK (tier IN ('pr', 'full')),
    source TEXT NOT NULL CHECK (source IN ('pipeline', 'land_queue', 'speculative_lane', 'batch', 'pr_verify')),
    patch_id TEXT,
    changed_paths_json TEXT NOT NULL DEFAULT '[]',
    passed_stages_json TEXT NOT NULL DEFAULT '[]',
    scope_json TEXT NOT NULL DEFAULT '{}',
    run_id TEXT,
    pr_number INTEGER,
    verified_at TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_verification_receipts_lookup
    ON verification_receipts (target_id, base_sha, tree_sha, policy_hash, profile_hash, id DESC);

CREATE INDEX IF NOT EXISTS idx_verification_receipts_repo_verified
    ON verification_receipts (repository, verified_at DESC);
