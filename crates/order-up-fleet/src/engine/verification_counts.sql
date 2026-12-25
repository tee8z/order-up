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
