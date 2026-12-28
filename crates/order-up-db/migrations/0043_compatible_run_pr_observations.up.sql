-- Disposable lexical observations of runs.pr_url, never repository provenance.
-- A missing row means unobserved. Even a parsed row can fail authority or u64
-- validation after LIMIT (e.g. internal NBSP or an overflowing decimal).
CREATE TABLE run_pr_observations (
    run_id TEXT PRIMARY KEY NOT NULL REFERENCES runs(id) ON DELETE CASCADE,
    parser_version INTEGER NOT NULL CHECK (parser_version > 0),
    state TEXT NOT NULL CHECK (state IN ('blank', 'invalid', 'parsed')),
    observed_authority TEXT,
    repository TEXT,
    route TEXT,
    number_digits TEXT,
    CHECK (
        (state IN ('blank', 'invalid')
            AND observed_authority IS NULL AND repository IS NULL
            AND route IS NULL AND number_digits IS NULL)
        OR
        (state = 'parsed'
            AND observed_authority IS NOT NULL AND observed_authority <> ''
            AND instr(CAST(observed_authority AS BLOB), x'00') = 0
            AND observed_authority NOT GLOB '*[A-Z@/?#]*'
            AND observed_authority NOT GLOB ('*[' || char(1) || '-' || char(32) || char(127) || ']*')
            AND repository IS NOT NULL AND instr(CAST(repository AS BLOB), x'00') = 0
            AND repository GLOB '?*/?*' AND repository NOT GLOB '*/*/*'
            AND repository NOT GLOB '*[^a-z0-9_./-]*'
            AND route IS NOT NULL AND route IN ('pull', 'mr')
            -- GLOB alone stops at the first NUL. Keep the full spelling as TEXT.
            AND number_digits IS NOT NULL AND instr(CAST(number_digits AS BLOB), x'00') = 0
            AND number_digits GLOB '[1-9]*' AND number_digits NOT GLOB '*[^0-9]*')
    )
) STRICT;

-- REPLACE can skip DELETE triggers when recursive_triggers is off. Invalidate
-- the inserted identity even if the replacement has the same URL.
CREATE TRIGGER run_pr_observations_insert AFTER INSERT ON runs
BEGIN
    DELETE FROM run_pr_observations WHERE run_id = NEW.id;
END;

CREATE TRIGGER run_pr_observations_update AFTER UPDATE OF id, pr_url ON runs
WHEN OLD.id IS NOT NEW.id
    OR typeof(OLD.pr_url) <> typeof(NEW.pr_url)
    OR CAST(OLD.pr_url AS BLOB) IS NOT CAST(NEW.pr_url AS BLOB)
BEGIN
    DELETE FROM run_pr_observations WHERE run_id IN (OLD.id, NEW.id);
END;

-- Older connections may have foreign key enforcement disabled.
CREATE TRIGGER run_pr_observations_delete AFTER DELETE ON runs
BEGIN
    DELETE FROM run_pr_observations WHERE run_id = OLD.id;
END;
