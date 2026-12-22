-- An unconfirmed start has no expiry and cannot claim. Never store a bearer.
CREATE TABLE hosted_interviews (
    run_id TEXT PRIMARY KEY REFERENCES runs(id) ON DELETE CASCADE,
    attempt INTEGER NOT NULL,
    round_id INTEGER NOT NULL,
    session TEXT NOT NULL,
    token_hash TEXT UNIQUE,
    binding TEXT NOT NULL,
    deadline INTEGER NOT NULL,
    expires INTEGER,
    grant_json TEXT,
    checked INTEGER NOT NULL DEFAULT 0,
    result_hash TEXT,
    outcome TEXT
);

-- Direct producer order survives out-of-order delivery and controller event
-- pruning. Big-endian bytes sort numerically across the whole u64 range.
CREATE TABLE hosted_turns (
    run_id TEXT NOT NULL REFERENCES hosted_interviews(run_id) ON DELETE CASCADE,
    turn_id TEXT NOT NULL,
    seq BLOB NOT NULL CHECK(length(seq)=8),
    PRIMARY KEY(run_id,turn_id),
    UNIQUE(run_id,seq)
) WITHOUT ROWID;

-- Revocation is irreversible, even when a cancelled run is reopened.
CREATE TRIGGER hosted_run_change AFTER UPDATE ON runs
WHEN NEW.cancel OR NEW.stage IN ('cancelled','interrupted')
 OR NEW.attempt != OLD.attempt OR NEW.target_id != OLD.target_id
 OR (OLD.stage IN ('done','failed','merged','closed') AND NEW.stage != OLD.stage)
BEGIN
    DELETE FROM hosted_interviews WHERE run_id=OLD.id;
END;
CREATE TRIGGER hosted_assignment AFTER INSERT ON rounds WHEN NEW.kind='coder_assignment'
BEGIN
    DELETE FROM hosted_interviews WHERE run_id=NEW.run_id;
END;
CREATE TRIGGER hosted_session AFTER INSERT ON coding_sessions
BEGIN
    DELETE FROM hosted_interviews WHERE run_id=NEW.run_id;
END;
CREATE TRIGGER hosted_agent AFTER UPDATE ON coding_sessions
WHEN NEW.session != OLD.session OR NEW.provider != OLD.provider OR NEW.model != OLD.model
 OR (OLD.agent_id IS NOT NULL AND NEW.agent_id IS NOT OLD.agent_id)
BEGIN
    DELETE FROM hosted_interviews WHERE run_id=OLD.run_id AND attempt=OLD.attempt;
END;
CREATE TRIGGER hosted_worker_stop AFTER UPDATE ON run_worker_sessions
WHEN NEW.role='implement' AND (NEW.status IN ('cancelled','stopped','archived')
 OR NEW.outcome='launch_failed' OR (OLD.agent_id IS NOT NULL AND NEW.agent_id IS NOT OLD.agent_id))
BEGIN
    -- Normal cleanup revokes access but preserves the proof for late usage.
    DELETE FROM hosted_interviews WHERE run_id=OLD.run_id AND session=OLD.session_uuid
      AND (result_hash IS NULL OR NEW.status='cancelled' OR NEW.outcome='launch_failed'
           OR (OLD.agent_id IS NOT NULL AND NEW.agent_id IS NOT OLD.agent_id));
    UPDATE hosted_interviews SET token_hash=NULL
      WHERE run_id=OLD.run_id AND session=OLD.session_uuid;
END;

-- Re-evaluate the authoritative assignment and provenance on every exchange.
CREATE VIEW hosted_current AS
SELECT h.*, r.stage, c.agent_id, w.status, c.deadline AS current_deadline,
 t.turn_id AS final_turn,
 EXISTS(SELECT 1 FROM session_usage s JOIN job_turn_usage u ON u.session_usage_id=s.id
        WHERE s.id=h.run_id||':'||h.attempt||':implement:'||h.session
          AND s.target_id=r.target_id AND s.run_id=h.run_id AND s.attempt=h.attempt
          AND s.role='implement' AND s.model=c.model AND s.provider=c.provider
          AND u.turn_id=t.turn_id AND u.initial=0) AS durable,
 EXISTS(SELECT 1 FROM session_usage u WHERE u.run_id=r.id AND u.target_id=r.target_id
        AND u.tool_errors>0) AS tool_errors
FROM hosted_interviews h
LEFT JOIN hosted_turns t ON t.run_id=h.run_id
 AND t.seq=(SELECT max(latest.seq) FROM hosted_turns latest WHERE latest.run_id=h.run_id)
JOIN runs r ON r.id=h.run_id AND r.attempt=h.attempt AND r.cancel=0
JOIN kitchen_identity k ON k.id=1 AND k.kitchen_id=json_extract(h.binding,'$.scope.kitchen')
JOIN run_provenance p ON p.run_id=r.id AND p.target_id=r.target_id
JOIN coding_sessions c ON c.run_id=r.id AND c.attempt=r.attempt AND c.session=h.session
JOIN run_worker_sessions w ON w.run_id=r.id AND w.attempt=r.attempt AND w.session_uuid=c.session
 AND w.role='implement' AND w.provider=c.provider AND w.model=c.model AND w.agent_id IS c.agent_id
JOIN rounds a ON a.id=h.round_id AND a.run_id=r.id AND a.attempt=r.attempt
WHERE a.kind='coder_assignment' AND a.outcome='assigned'
 AND NOT EXISTS (SELECT 1 FROM rounds b WHERE b.run_id=r.id AND b.kind='coder_assignment' AND b.id>a.id)
 AND r.target_id=json_extract(h.binding,'$.target')
 AND p.repository=json_extract(h.binding,'$.repository')
 AND p.forge_authority=json_extract(h.binding,'$.forge')
 AND c.model=json_extract(h.binding,'$.model')
 AND h.session=json_extract(h.binding,'$.scope.session')
 AND h.run_id=json_extract(h.binding,'$.scope.run')
 AND CAST(h.attempt AS TEXT)=json_extract(h.binding,'$.scope.attempt')
 AND h.round_id=json_extract(h.binding,'$.round_id')
 -- Once granted, every check, submission and projection needs the same receipt.
 AND (h.grant_json IS NULL OR EXISTS (
    SELECT 1 FROM exit_interviews e
    WHERE e.run_id=h.run_id AND e.target_id=r.target_id AND e.attempt=h.attempt
      AND e.role='implement' AND e.session_uuid=h.session AND e.schema_version=1
      AND e.evidence_id=json_extract(h.grant_json,'$.evidence_id')
      AND e.grant_expires_at=json_extract(h.grant_json,'$.expires_at')
      AND ((h.result_hash IS NULL AND e.status='pending')
        OR (h.result_hash IS NOT NULL AND e.status!='pending'
            AND (e.status!='withdrawn' OR h.outcome='withdrawn')))));
