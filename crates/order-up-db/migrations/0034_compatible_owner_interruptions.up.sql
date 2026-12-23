-- A resolved tracker wait disappears from the live Paseo links. Keep only
-- first delivery and correlation keys, never messages or answers.
CREATE TABLE interruption_coverage (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    started INTEGER NOT NULL
);
INSERT INTO interruption_coverage VALUES (1, unixepoch());

CREATE TABLE delivered_decisions (
    issue_id INTEGER NOT NULL,
    wait_id INTEGER NOT NULL,
    request_hash TEXT NOT NULL,
    agent_id TEXT NOT NULL,
    surfaced INTEGER,
    PRIMARY KEY (issue_id, wait_id, request_hash)
);
-- Already delivered at upgrade. Don't count a reconnect as a new request.
INSERT OR IGNORE INTO delivered_decisions
SELECT j.value->>'issueId', j.value->>'waitId', j.value->>'requestHash',
       j.value->>'agentId', NULL
FROM settings s, json_each(CASE WHEN s.key='paseo_decision_chats'
                              AND json_valid(s.value) THEN s.value ELSE '[]' END) j
WHERE j.type='object' AND j.value->>'delivered'=1;

-- The controller always writes settings via INSERT OR REPLACE. An explicit
-- UPSERT keeps the outer REPLACE from moving an existing first delivery.
CREATE TRIGGER first_decision_delivery AFTER INSERT ON settings
WHEN NEW.key='paseo_decision_chats' AND json_valid(NEW.value)
BEGIN
    INSERT INTO delivered_decisions
    SELECT j.value->>'issueId', j.value->>'waitId', j.value->>'requestHash',
           j.value->>'agentId', unixepoch()
    FROM json_each(NEW.value) j
    WHERE j.type='object' AND j.value->>'delivered'=1
    ON CONFLICT DO NOTHING;
END;

-- Preserve the agent at the transition. A retry can change runs.agent_id.
-- Explicit questions already have their own durable identity in run_questions.
CREATE TABLE owner_calls (
    run_id TEXT NOT NULL,
    stage TEXT NOT NULL,
    revision TEXT NOT NULL,
    issue_id INTEGER NOT NULL,
    agent_id TEXT,
    surfaced INTEGER NOT NULL,
    PRIMARY KEY (run_id, stage, revision)
);
CREATE TRIGGER first_owner_call AFTER INSERT ON delivery_events
WHEN NEW.stage IN ('needs_you','ready','publication_attention')
BEGIN
    INSERT INTO owner_calls
    SELECT r.id, NEW.stage,
           CASE WHEN NEW.stage='needs_you' OR coalesce(NEW.head,'')=''
                THEN 'attempt:' || NEW.attempt ELSE NEW.head END,
           r.issue_id, r.agent_id, unixepoch(NEW.stamp)
    FROM runs r WHERE r.id=NEW.run_id AND unixepoch(NEW.stamp) IS NOT NULL
      AND NOT (NEW.stage='needs_you' AND EXISTS (
          SELECT 1 FROM run_questions q WHERE q.run_id=r.id
            AND q.attempt=NEW.attempt AND q.status='pending'))
    ON CONFLICT DO NOTHING;
END;
CREATE INDEX interruption_receipts ON verification_receipts(run_id, commit_sha);
CREATE INDEX interruption_deliveries ON delivery_events(run_id,attempt,stamp,head)
    WHERE stage IN ('merged','done');
CREATE INDEX interruption_shares ON run_thread_events(run_id,created) WHERE kind='share';
CREATE INDEX interruption_decision_agent ON delivered_decisions(issue_id,agent_id);
CREATE INDEX interruption_decision_hash ON delivered_decisions(issue_id,request_hash);
