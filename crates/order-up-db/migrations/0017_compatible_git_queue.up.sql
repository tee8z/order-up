-- Git-only extension of The Pass. A row is also the durable intent for the
-- next build, verification or push. A restarted controller reconciles landing
-- against the target ref before repeating a push.
CREATE TABLE git_queue (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    request TEXT NOT NULL CHECK(json_valid(request)),
    target TEXT GENERATED ALWAYS AS (json_extract(request,'$.target')) STORED NOT NULL,
    source_ref TEXT GENERATED ALWAYS AS (json_extract(request,'$.source_ref')) STORED NOT NULL,
    source_head TEXT GENERATED ALWAYS AS (json_extract(request,'$.source_head')) STORED NOT NULL,
    state TEXT NOT NULL CHECK(state IN ('queued','building','verifying','landing','merged','stale','needs_you','failed','cancelled')),
    base TEXT,
    candidate TEXT,
    receipt TEXT,
    rebuilds INTEGER NOT NULL DEFAULT 0,
    message TEXT,
    enqueued_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    CHECK(state NOT IN ('verifying','landing','merged') OR (base IS NOT NULL AND candidate IS NOT NULL)),
    CHECK(state NOT IN ('landing','merged') OR (receipt IS NOT NULL AND json_extract(receipt,'$.passed') IS 1 AND json_extract(receipt,'$.head') IS candidate AND json_extract(receipt,'$.base') IS base))
);
CREATE UNIQUE INDEX git_queue_active ON git_queue(target,source_ref)
    WHERE state IN ('queued','building','verifying','landing');
CREATE INDEX git_queue_state ON git_queue(state,id);
