DROP INDEX idx_builder_remote;
ALTER TABLE worker_claims DROP COLUMN node_name;
ALTER TABLE execution_intervals DROP COLUMN node_name;
ALTER TABLE sandbox_receipts DROP COLUMN placement_json;
ALTER TABLE sandbox_receipts DROP COLUMN placement_at_ns;
