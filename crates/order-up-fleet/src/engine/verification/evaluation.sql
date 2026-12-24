-- Append to the exact training CTE. No forecast filter can remove a label.
-- Project only the selected position. A malformed array is an abstention.
, decisions AS (
  SELECT e.finished, e.outcome, a.detail AS d,
         -- The assignment writer stamps both fields at the same UTC second.
         -- Bad chronology invalidates forecasts, never the verified outcome.
         CASE WHEN a.started = a.finished
                   AND a.started = strftime('%Y-%m-%dT%H:%M:%S+00:00',unixepoch(a.started),'unixepoch')
                   AND unixepoch(a.started) <= unixepoch(e.verification_started)
                   AND unixepoch(e.verification_started) <= unixepoch(e.finished)
              THEN unixepoch(a.started) END AS decided,
         unixepoch(e.verification_started) AS verification_time,
         json_extract(a.detail,'$.routing.learning.scored_at') AS scored_at,
         json_extract(a.detail,'$.routing.learning.age_seconds') AS age,
         json_extract(a.detail,'$.routing.learning.window_end') AS window_end,
         json_extract(a.detail,'$.routing.shadow.status') AS status,
         json_array_length(a.detail,'$.routing.candidates') AS n,
         printf('[%d]',json_extract(a.detail,'$.routing.selected_index')) AS idx
  FROM executions e JOIN rounds a ON a.id = e.assignment_id
  WHERE e.finished <= ?9
), forecasts AS (
  SELECT finished, outcome,
    CASE WHEN decided IS NOT NULL
      AND json_extract(d,'$.routing.shadow.model') = 'first_full_failure_beta_v1'
      AND ((n = 1 AND status = 'score_only')
           OR (n > 1 AND status IN ('ranked','overlap','insufficient_history')))
      AND CASE WHEN status = 'ranked' THEN
            json_type(d,'$.routing.shadow.recommended_index') = 'integer'
            AND json_extract(d,'$.routing.shadow.recommended_index') BETWEEN 0 AND n - 1
          ELSE json_extract(d,'$.routing.shadow.recommended_index') IS NULL END
      AND json_array_length(d,'$.routing.shadow.scores') = n
      -- The weakest entry determines pool support. Only insufficient_history
      -- permits a sparse alternative. Malformed entries invalidate every status.
      AND (SELECT min(CASE
             WHEN s.type <> 'object' THEN -1
             WHEN json_type(s.value,'$.observations') IS NOT 'integer' THEN -1
             WHEN json_extract(s.value,'$.observations') >= 10
               AND json_type(s.value,'$.failure_probability') IN ('integer','real')
               AND json_extract(s.value,'$.failure_probability') BETWEEN 0 AND 1 THEN 1
             WHEN json_extract(s.value,'$.observations') BETWEEN 0 AND 9
               AND json_type(s.value,'$.failure_probability') = 'null' THEN 0
             ELSE -1 END)
           FROM json_each(d,'$.routing.shadow.scores') s)
          = CASE WHEN status = 'insufficient_history' THEN 0 ELSE 1 END
      THEN json_extract(d,'$.routing.shadow.scores'||idx) END AS local_score,
    CASE WHEN json_type(d,'$.routing.learning.version') = 'integer'
      AND json_extract(d,'$.routing.learning.version') = 1
      AND json_type(d,'$.routing.learning.fleet_version') = 'integer'
      AND json_extract(d,'$.routing.learning.fleet_version') > 0
      AND json_extract(d,'$.routing.learning.calibration') = 'unvalidated'
      -- Scoring can precede or follow the writer's transaction timestamp.
      -- Reconstruct the receiver's aligned valid_from only from scoring time.
      AND json_type(d,'$.routing.learning.scored_at') = 'integer'
      AND json_type(d,'$.routing.learning.age_seconds') = 'integer'
      AND json_type(d,'$.routing.learning.window_end') = 'integer'
      AND scored_at <= verification_time
      AND age BETWEEN 0 AND 2 * ?10 - 1
      AND (scored_at - age) % ?10 = 0
      AND scored_at - age >= window_end
      AND window_end = unixepoch(scored_at,'unixepoch','start of day')
      AND window_end = unixepoch(decided,'unixepoch','start of day')
      AND decided - (scored_at - age) BETWEEN 0 AND 2 * ?10 - 1
      AND json_array_length(d,'$.routing.learning.scores') = n
      AND json_type(d,'$.routing.learning.scores'||idx) = 'object'
      THEN json_extract(d,'$.routing.learning.scores'||idx) END AS peer_score
  FROM decisions
),
probabilities(day, failed, local, fleet, combined) AS (
  SELECT unixepoch(finished, 'start of day'), outcome = 'fail',
         CASE WHEN json_type(local_score,'$.observations') = 'integer'
                AND json_extract(local_score,'$.observations') >= 10
                AND json_type(local_score,'$.failure_probability') IN ('real','integer')
              THEN CAST(json_extract(local_score,'$.failure_probability') AS REAL) END,
         CASE WHEN json_type(peer_score,'$.fleet_observations') = 'integer'
                AND json_extract(peer_score,'$.fleet_observations') >= 10
                AND json_type(peer_score,'$.fleet_probability') IN ('real','integer')
              THEN CAST(json_extract(peer_score,'$.fleet_probability') AS REAL) END,
         CASE WHEN json_type(peer_score,'$.combined_probability') IN ('real','integer')
              THEN CAST(json_extract(peer_score,'$.combined_probability') AS REAL) END
  FROM forecasts
)
SELECT day, failed,
       CASE WHEN local BETWEEN 0 AND 1 THEN local END,
       CASE WHEN fleet BETWEEN 0 AND 1 THEN fleet END,
       -- The blend requires a supported peer even at cold start.
       CASE WHEN fleet BETWEEN 0 AND 1 AND combined BETWEEN 0 AND 1 THEN combined END
FROM probabilities
