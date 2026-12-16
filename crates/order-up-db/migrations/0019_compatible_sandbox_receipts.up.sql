-- Private owner records. Only the controller can write these. An observer
-- event or a successful DELETE is never proof of a passing verification.
CREATE TABLE sandbox_receipts (
    task_id TEXT PRIMARY KEY NOT NULL,
    kitchen_id TEXT NOT NULL,
    attempt_json TEXT NOT NULL CHECK (json_valid(attempt_json)),
    completion_json TEXT CHECK (completion_json IS NULL OR json_valid(completion_json)),
    committed_at_ns INTEGER,
    released_at_ns INTEGER,
    claim_uid TEXT GENERATED ALWAYS AS (json_extract(attempt_json, '$.claim.claim_uid')) UNIQUE,
    repo TEXT GENERATED ALWAYS AS (json_extract(attempt_json, '$.request.repository')) NOT NULL,
    candidate_sha TEXT GENERATED ALWAYS AS (json_extract(attempt_json, '$.request.head')) NOT NULL,
    base_sha TEXT GENERATED ALWAYS AS (json_extract(attempt_json, '$.request.base')) NOT NULL,
    stage_hash TEXT GENERATED ALWAYS AS (json_extract(attempt_json, '$.request.stage_hash')) NOT NULL,
    profile_hash TEXT GENERATED ALWAYS AS (json_extract(attempt_json, '$.request.profile_hash')) NOT NULL,
    outcome TEXT GENERATED ALWAYS AS (json_extract(completion_json, '$.outcome')),
    CHECK ((completion_json IS NULL) = (committed_at_ns IS NULL)),
    CHECK (released_at_ns IS NULL OR committed_at_ns IS NOT NULL)
);

CREATE INDEX sandbox_receipts_pending ON sandbox_receipts(task_id)
    WHERE released_at_ns IS NULL AND claim_uid IS NOT NULL;
CREATE INDEX sandbox_receipts_candidate ON sandbox_receipts(repo, candidate_sha);
