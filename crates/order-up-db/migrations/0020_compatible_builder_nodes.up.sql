-- Placement belongs to the recorded pod. Legacy events have no placement.
ALTER TABLE execution_intervals ADD COLUMN node_name TEXT;
ALTER TABLE worker_claims ADD COLUMN node_name TEXT;
CREATE INDEX idx_builder_remote ON execution_intervals
    (kitchen_id, runtime, finished_at_ns, last_observed_at_ns);
-- The journal suppresses repeated identical observations across restarts.
ALTER TABLE sandbox_receipts ADD COLUMN placement_at_ns INTEGER;
ALTER TABLE sandbox_receipts ADD COLUMN placement_json TEXT
    CHECK (placement_json IS NULL OR json_valid(placement_json));
