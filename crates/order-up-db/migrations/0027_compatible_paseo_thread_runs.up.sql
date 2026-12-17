-- Compatible migration 0027: Paseo originating conversation bindings, per-run
-- worker session inventory, pending/answered run questions, and ordered
-- deduplicated run thread events.

CREATE TABLE IF NOT EXISTS run_paseo_bindings (
    run_id TEXT PRIMARY KEY REFERENCES runs(id) ON DELETE CASCADE,
    owner TEXT NOT NULL,
    paseo_server_id TEXT NOT NULL,
    conversation_agent_id TEXT NOT NULL,
    workspace_id TEXT,
    submission_id TEXT NOT NULL,
    mode TEXT NOT NULL DEFAULT 'managed',
    background_workspace_id TEXT,
    background_workspace_cwd TEXT,
    card_message_id TEXT,
    parent_unavailable INTEGER NOT NULL DEFAULT 0,
    parent_unavailable_reason TEXT,
    created TEXT NOT NULL,
    updated TEXT NOT NULL,
    UNIQUE(owner, paseo_server_id, conversation_agent_id, submission_id)
);

CREATE INDEX IF NOT EXISTS idx_run_paseo_bindings_conv
    ON run_paseo_bindings(owner, paseo_server_id, conversation_agent_id, created DESC);

CREATE INDEX IF NOT EXISTS idx_run_paseo_bindings_server
    ON run_paseo_bindings(paseo_server_id, parent_unavailable, updated DESC);

CREATE TABLE IF NOT EXISTS run_worker_sessions (
    run_id TEXT NOT NULL REFERENCES runs(id) ON DELETE CASCADE,
    attempt INTEGER NOT NULL,
    role TEXT NOT NULL,
    session_uuid TEXT NOT NULL,
    agent_id TEXT,
    workspace_id TEXT,
    provider TEXT NOT NULL DEFAULT '',
    model TEXT NOT NULL DEFAULT '',
    status TEXT NOT NULL DEFAULT 'starting',
    outcome TEXT,
    started TEXT NOT NULL,
    finished TEXT,
    PRIMARY KEY (run_id, attempt, role, session_uuid)
);

CREATE INDEX IF NOT EXISTS idx_run_worker_sessions_agent
    ON run_worker_sessions(agent_id);

CREATE INDEX IF NOT EXISTS idx_run_worker_sessions_run_attempt
    ON run_worker_sessions(run_id, attempt, started);

CREATE TABLE IF NOT EXISTS run_questions (
    question_id TEXT PRIMARY KEY,
    run_id TEXT NOT NULL REFERENCES runs(id) ON DELETE CASCADE,
    attempt INTEGER NOT NULL,
    worker_agent_id TEXT,
    prompt TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'pending',
    answer TEXT,
    answered_by TEXT,
    answered_at TEXT,
    reply_id TEXT,
    created TEXT NOT NULL,
    updated TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_run_questions_run_status
    ON run_questions(run_id, status, attempt);

CREATE TABLE IF NOT EXISTS run_thread_events (
    run_id TEXT NOT NULL REFERENCES runs(id) ON DELETE CASCADE,
    seq INTEGER NOT NULL,
    event_id TEXT NOT NULL UNIQUE,
    attempt INTEGER NOT NULL,
    kind TEXT NOT NULL,
    stage TEXT NOT NULL,
    summary TEXT NOT NULL,
    payload_json TEXT NOT NULL DEFAULT '{}',
    record_in_history INTEGER NOT NULL DEFAULT 0,
    delivered_to_chat INTEGER NOT NULL DEFAULT 0,
    created TEXT NOT NULL,
    PRIMARY KEY (run_id, seq)
);

CREATE INDEX IF NOT EXISTS idx_run_thread_events_undelivered
    ON run_thread_events(delivered_to_chat, run_id, seq);
