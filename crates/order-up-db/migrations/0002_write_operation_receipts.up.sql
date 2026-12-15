-- Durable write receipt table required by sole-writer's `durable` command journal
-- (for crash-safe order_splits, outbox, and publication_claims replay).
-- A receipt commits with the business changes, so journal replay cannot apply them twice.
CREATE TABLE write_operation_receipts (
    operation_id TEXT PRIMARY KEY,
    queue TEXT NOT NULL,
    payload_hash BLOB NOT NULL CHECK (length(payload_hash) = 32),
    state TEXT NOT NULL CHECK (state IN ('succeeded', 'rejected')),
    error_code TEXT,
    completed_at TEXT NOT NULL
) STRICT;
