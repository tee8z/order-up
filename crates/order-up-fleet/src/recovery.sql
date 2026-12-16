-- Scope before any window or aggregation. Replays have their own stage key
-- so a cache hit cannot close a failure or start a new verification cycle.
WITH scoped AS (
    SELECT dev, repository, run_id, attempt, seq, provider, model, outcome,
           first_success, try_cast(stamp AS TIMESTAMPTZ) AS observed,
           CASE WHEN outcome = 'replay' THEN 0 ELSE stage_key END AS check_id
    FROM read_parquet({files}, hive_partitioning=true, hive_types_autocast=false, union_by_name=true)
    WHERE lower(repository) IN ({repos}) {developer}
      AND try_cast(stamp AS TIMESTAMPTZ) BETWEEN cast(? AS TIMESTAMPTZ) AND cast(? AS TIMESTAMPTZ)
), cycles AS (
    SELECT *,
           count(*) FILTER (WHERE outcome='pass') OVER (
               PARTITION BY dev, repository, run_id, check_id
               ORDER BY attempt, seq ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING
           ) AS prior_passes,
           row_number() OVER (
               PARTITION BY dev, repository, run_id, check_id ORDER BY attempt DESC, seq DESC
           ) AS reverse_position
    FROM scoped
), episodes AS (
    SELECT *, first_value(observed) OVER (
        PARTITION BY dev, repository, run_id, check_id, prior_passes ORDER BY attempt, seq
    ) AS started,
    first_value(outcome) OVER (
        PARTITION BY dev, repository, run_id, check_id, prior_passes ORDER BY attempt, seq
    ) AS initial_outcome
    FROM cycles
), measured AS (
    SELECT *, outcome='pass' AND initial_outcome='fail' AS recovered,
           epoch(observed)-epoch(started) AS duration_secs
    FROM episodes
)
SELECT provider, model, count(DISTINCT dev),
       count(DISTINCT (dev,repository,run_id)),
       count(DISTINCT (dev,repository,run_id)) FILTER (WHERE attempt=1),
       count(DISTINCT (dev,repository,run_id)) FILTER (WHERE first_success AND attempt=1 AND outcome='pass'),
       count(DISTINCT (dev,repository,run_id,attempt)) FILTER (WHERE attempt>1),
       count(*) FILTER (WHERE outcome='fail'),
       count(*) FILTER (WHERE outcome='pass'),
       count(*) FILTER (WHERE outcome='replay'),
       count(*) FILTER (WHERE recovered),
       count(*) FILTER (WHERE outcome='fail' AND reverse_position=1),
       count(*) FILTER (WHERE recovered AND duration_secs>=0),
       median(duration_secs) FILTER (WHERE recovered AND duration_secs>=0)
FROM measured GROUP BY provider, model ORDER BY provider, model
