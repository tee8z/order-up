-- Independent of transport sequence numbers and controller event retention.
-- Initial usage and the first completed turn can share a turn ID.
CREATE TABLE job_turn_usage (
    session_usage_id TEXT NOT NULL,
    turn_id TEXT NOT NULL,
    initial INTEGER NOT NULL CHECK (initial IN (0, 1)),
    input_tokens INTEGER,
    output_tokens INTEGER,
    total_tokens INTEGER,
    cache_read_tokens INTEGER,
    cache_write_tokens INTEGER,
    cost_microusd INTEGER,
    PRIMARY KEY (session_usage_id, turn_id, initial)
) WITHOUT ROWID;

-- Direct runner and work-split payloads omit session and project. Keep their
-- original binding for replay checks without changing historical event hashes.
CREATE TABLE direct_job_event_scopes (
    event_id TEXT PRIMARY KEY REFERENCES controller_events(event_id) ON DELETE CASCADE,
    session TEXT NOT NULL,
    project TEXT NOT NULL
) WITHOUT ROWID;
