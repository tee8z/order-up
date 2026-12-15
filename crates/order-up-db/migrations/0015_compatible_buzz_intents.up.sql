-- Only new verified admissions get a binding. Never infer one from existing runs.
-- A local claim may outlive a lost relay acknowledgement.
CREATE TABLE buzz_claim_attempts (
    handoff_id TEXT PRIMARY KEY CHECK(length(handoff_id)=64 AND handoff_id NOT GLOB '*[^0-9a-f]*')
) STRICT;
CREATE TABLE buzz_intents (
    handoff_id TEXT PRIMARY KEY CHECK(length(handoff_id)=64 AND handoff_id NOT GLOB '*[^0-9a-f]*'),
    channel TEXT NOT NULL,
    root TEXT NOT NULL,
    author TEXT NOT NULL,
    owner TEXT NOT NULL,
    repository TEXT NOT NULL,
    target_id TEXT NOT NULL,
    request_hash TEXT NOT NULL,
    run_id TEXT NOT NULL UNIQUE
) STRICT;
