-- Bounded, untrusted repo/tooling friction complaints reported by coding agents
-- via the optional `order-up-friction` block (OUOSS-37).
CREATE TABLE IF NOT EXISTS coder_friction_complaints (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    run_id TEXT NOT NULL,
    attempt INTEGER NOT NULL,
    target_id TEXT NOT NULL,
    area TEXT,
    kind TEXT NOT NULL,
    fingerprint TEXT NOT NULL,
    summary TEXT NOT NULL,
    repro TEXT NOT NULL,
    cost TEXT NOT NULL,
    path TEXT,
    run_outcome TEXT,
    had_tool_errors INTEGER NOT NULL DEFAULT 0,
    created_at TEXT NOT NULL,
    consolidated_at TEXT,
    linked_issue_or_run TEXT,
    UNIQUE (run_id, attempt, fingerprint)
);

CREATE INDEX IF NOT EXISTS idx_coder_friction_target_fp
    ON coder_friction_complaints(target_id, fingerprint, created_at);

CREATE INDEX IF NOT EXISTS idx_coder_friction_unconsolidated
    ON coder_friction_complaints(target_id, consolidated_at, created_at);
