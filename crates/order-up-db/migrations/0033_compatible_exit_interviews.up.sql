-- One durable dispatch per trace, including ambiguous/crashed calls.
CREATE TABLE IF NOT EXISTS exit_interviews (
    run_id TEXT PRIMARY KEY REFERENCES runs(id) ON DELETE CASCADE,
    target_id TEXT NOT NULL,
    attempt INTEGER NOT NULL,
    role TEXT NOT NULL CHECK (role = 'implement'),
    session_uuid TEXT NOT NULL,
    schema_version INTEGER NOT NULL CHECK (schema_version = 1),
    evidence_id TEXT NOT NULL UNIQUE,
    status TEXT NOT NULL CHECK (status IN
        ('pending','skipped','unavailable','timeout','invalid','complete','withdrawn')),
    grant_expires_at INTEGER NOT NULL,
    -- A withdrawal may race an in-flight completion, including one with null usage.
    awaiting_usage INTEGER NOT NULL DEFAULT 0
        CHECK (awaiting_usage = 0 OR (awaiting_usage = 1 AND status = 'withdrawn')),
    input_tokens INTEGER CHECK (input_tokens BETWEEN 0 AND 4294967295),
    output_tokens INTEGER CHECK (output_tokens BETWEEN 0 AND 4294967295),
    cost_usd REAL CHECK (cost_usd >= 0),
    -- Only canonical category and impact codes. Render phrases on authorized reads.
    notes TEXT CHECK (length(notes) <= 512),
    CHECK ((status = 'complete') = (notes IS NOT NULL))
);
