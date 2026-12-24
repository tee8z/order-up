-- A hosted bridge advertises only the generic model "buzz". Workers report the
-- adapter and model that ran. Routing and accounting keep the assigned values.
-- More than one row for a session means the agent changed during the attempt.
CREATE TABLE reported_coding_agents (
    run_id TEXT NOT NULL,
    attempt INTEGER NOT NULL,
    session TEXT NOT NULL,
    adapter TEXT NOT NULL,
    model TEXT NOT NULL,
    first_reported_ns INTEGER NOT NULL,
    PRIMARY KEY (run_id, attempt, session, adapter, model)
) WITHOUT ROWID;
