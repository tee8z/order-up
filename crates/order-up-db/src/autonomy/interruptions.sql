-- Clip the first and last UTC weeks, including the second of observation.
WITH RECURSIVE weeks(lo, hi) AS (
    SELECT max(started, ?1),
           min(unixepoch(date(max(started, ?1), 'unixepoch', '+1 day', 'weekday 1')), ?2)
    FROM interruption_coverage WHERE started < ?2
    UNION ALL
    SELECT hi, min(hi + 604800, ?2) FROM weeks WHERE hi < ?2
),
-- Group before applying the window. A later delivery of an already completed
-- issue must not move it into a new week. Ad hoc tasks may not have an issue.
completed(at) AS (
    SELECT min(unixepoch(d.stamp))
    FROM delivery_events d JOIN runs r ON r.id=d.run_id
    WHERE d.stage IN ('merged','done') AND r.stage IN ('merged','done')
      AND r.cancel=0 AND r.stage_id='' AND r.feedback_parent IS NULL
      AND coalesce(CASE WHEN json_valid(r.task_spec)
          THEN json_extract(r.task_spec,'$.inputs.kind') END,'') <> 'pr-review'
      AND (EXISTS (
          SELECT 1 FROM rounds v WHERE v.run_id=d.run_id AND v.attempt=d.attempt
            AND v.kind='full' AND v.outcome IN ('pass','passed')
            AND (v.head IS NULL OR v.head=d.head))
        OR EXISTS (
          SELECT 1 FROM verification_receipts v WHERE v.run_id=d.run_id
            AND v.commit_sha=d.head AND v.target_id=r.target_id
            AND unixepoch(v.verified_at)<=unixepoch(d.stamp)))
      AND coalesce((
          SELECT coalesce(v.outcome,'') FROM rounds v
          WHERE v.run_id=d.run_id AND v.attempt=d.attempt
            AND v.kind IN ('review','second_review')
            AND (v.head IS NULL OR v.head=d.head)
          ORDER BY v.id DESC LIMIT 1
      ),'pass') IN ('pass','passed','approve','approved')
    GROUP BY r.target_id, CASE WHEN r.issue_id>0 THEN 'issue:'||r.issue_id
        WHEN coalesce(r.order_id,'')<>'' THEN 'order:'||r.order_id ELSE 'run:'||r.id END
),
-- Match the inbox rule for generic Calls. A decision chat may have its own
-- agent, so a unique matching question on the issue also identifies a mirror.
mirrors AS (
    SELECT c.rowid AS call, min(d.rowid) AS decision, c.surfaced
    FROM owner_calls c JOIN delivered_decisions d
      ON d.issue_id=c.issue_id AND (d.request_hash=c.revision OR d.agent_id=c.agent_id)
    WHERE c.stage='needs_you'
    GROUP BY c.rowid HAVING count(*)=1
),
asks(at) AS (
    SELECT min(d.surfaced, coalesce(min(m.surfaced),d.surfaced))
    FROM delivered_decisions d LEFT JOIN mirrors m ON m.decision=d.rowid
    GROUP BY d.rowid
    UNION ALL
    SELECT surfaced FROM owner_calls WHERE rowid NOT IN (SELECT call FROM mirrors)
    UNION ALL
    SELECT unixepoch(created) FROM run_questions
    UNION ALL
    -- Share revisions can refresh an artifact without asking a new question.
    SELECT min(unixepoch(created)) FROM run_thread_events
    WHERE kind='share' AND CASE WHEN json_valid(payload_json)
        THEN trim(json_extract(payload_json,'$.question'))<>'' ELSE 0 END
    GROUP BY run_id, json_extract(payload_json,'$.item_id'), trim(json_extract(payload_json,'$.question'))
),
events(at, completion) AS (
    SELECT at, 1 FROM completed UNION ALL SELECT at, 0 FROM asks
),
totals AS (
    SELECT date(at, 'unixepoch','-6 days','weekday 1') AS monday,
           sum(completion) AS completed, sum(1-completion) AS interruptions
    FROM events WHERE at >= (SELECT min(lo) FROM weeks) AND at < ?2
    GROUP BY monday
)
SELECT strftime('%Y-%m-%dT%H:%M:%SZ',lo,'unixepoch') AS start,
       strftime('%Y-%m-%dT%H:%M:%SZ',hi,'unixepoch') AS end_exclusive,
       coalesce(completed,0) AS completed, coalesce(interruptions,0) AS interruptions
FROM weeks LEFT JOIN totals ON totals.monday=date(lo,'unixepoch','-6 days','weekday 1')
ORDER BY lo DESC
