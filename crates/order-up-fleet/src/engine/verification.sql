-- One verified kitchen per snapshot. Resolve the first full round BEFORE
-- testing eligibility. Only compare allowlisted fields inside SQLite. Never
-- project detail or consult routing.shadow, even to decide sample membership.
WITH executions AS (
  SELECT r.id, c.attempt, c.session, v.outcome, v.finished, MIN(allowed.key) AS ordinal
  FROM json_each(?1) allowed
  JOIN runs r ON r.id = allowed.value
  JOIN coding_sessions c ON c.run_id = r.id AND c.attempt = 1
  JOIN rounds v ON v.id = (
    SELECT id FROM rounds WHERE run_id = r.id AND attempt = 1 AND kind = 'full'
    ORDER BY id LIMIT 1
  )
  JOIN rounds a ON a.run_id = r.id AND a.attempt = 1 AND a.kind = 'coder_assignment'
  WHERE r.target_id = ?2 AND r.profile_hash = ?3 AND r.cancel = 0 AND r.stage <> 'cancelled'
    AND NOT EXISTS (SELECT 1 FROM exit_interviews WHERE run_id = r.id AND status = 'withdrawn')
    AND c.model = ?7 AND c.session <> '' AND c.provider <> ''
    AND a.id < v.id AND a.outcome = 'assigned'
    AND NOT EXISTS (SELECT 1 FROM rounds x WHERE x.run_id = a.run_id
                    AND x.attempt = a.attempt AND x.kind = a.kind AND x.id <> a.id)
    AND CASE WHEN json_valid(a.detail) THEN
      json_extract(a.detail,'$.assignment_version') = 1
      AND json_extract(a.detail,'$.role') = 'implement'
      AND json_extract(a.detail,'$.session') = c.session
      AND json_extract(a.detail,'$.coder.provider') = c.provider
      AND json_extract(a.detail,'$.coder.model') = c.model
      AND json_extract(a.detail,'$.routing.version') = 1
      AND json_extract(a.detail,'$.routing.stage_hash') = ?4
      AND json_extract(a.detail,'$.routing.task_kind') = ?5
      AND json_type(a.detail,'$.routing.selected_index') = 'integer'
      AND json_type(a.detail,'$.routing.candidates') = 'array'
      AND EXISTS (
        SELECT 1 FROM json_each(a.detail,'$.routing.candidates') candidate
        WHERE candidate.key = json_extract(a.detail,'$.routing.selected_index')
          AND CASE WHEN candidate.type = 'object' THEN
            json_extract(candidate.value,'$.adapter') = ?6
            AND json_extract(candidate.value,'$.model') = ?7
          ELSE 0 END
      )
    ELSE 0 END
    AND v.outcome IN ('pass','fail') AND v.head <> ''
    AND v.started <= v.finished AND v.finished >= ?8
    AND v.finished = strftime('%Y-%m-%dT%H:%M:%S+00:00', v.finished)
    AND EXISTS (
      -- The cache can be replaced in the same second, even for the same
      -- candidate. Only the marker and receipts from one execution share an ID.
      SELECT 1 FROM rounds m
      JOIN verifier_stage_receipts s ON s.run_id = m.run_id AND s.attempt = m.attempt
        AND s.execution_id = m.execution_id AND s.head = m.head AND s.outcome = m.outcome
      WHERE m.run_id = r.id AND m.attempt = 1 AND m.kind = 'coder_verification'
        AND m.id > v.id AND m.head = v.head AND m.started = v.started
        AND m.outcome = v.outcome AND m.detail = ?4 AND length(m.execution_id) = 36
        AND NOT EXISTS (
          SELECT 1 FROM rounds later WHERE later.run_id = r.id AND later.attempt = 1
            AND later.kind = 'full' AND later.id > v.id AND later.id < m.id
        )
        AND s.tree <> '' AND s.stage_hash = ?4 AND s.phase = 'verification'
        AND s.recorded_at BETWEEN v.started AND v.finished
        AND CASE WHEN json_valid(v.detail) THEN
          json_extract(v.detail,'$.tree') = s.tree
          AND json_extract(v.detail,'$.stage_hash') = s.stage_hash
          AND json_extract(v.detail,'$.profile_hash') = r.profile_hash
          AND json_extract(v.detail,'$.target_id') = r.target_id
          AND (v.outcome = 'pass' OR
               (s.stage_name <> '' AND json_extract(v.detail,'$.failed_stage') = s.stage_name))
        ELSE 0 END
    )
  GROUP BY r.id, c.attempt, c.session, v.outcome, v.finished
)
-- A quiet source still changes when a late clock catches up or the oldest
-- eligible observation leaves the inclusive 30-day window.
-- Group future timestamps together. They only schedule a refresh.
SELECT CASE WHEN finished <= ?9 THEN unixepoch(finished, 'start of day') END AS day,
       COUNT(*) FILTER (WHERE finished <= ?9),
       COUNT(*) FILTER (WHERE finished <= ?9 AND outcome = 'fail'),
       MIN(CASE WHEN finished > ?9 THEN unixepoch(finished)
                ELSE unixepoch(finished) + 30 * 86400 + 1 END),
       -- Return only positions in the verified allowlist, never identifiers.
       json_group_array(json_array(ordinal, outcome = 'fail'))
         FILTER (WHERE ?10 AND finished <= ?9)
FROM executions GROUP BY day ORDER BY day
