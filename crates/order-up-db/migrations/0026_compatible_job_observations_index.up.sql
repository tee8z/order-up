-- Partial index for read-only worker job observation summaries.
-- Keeps health window scans and Prometheus counter rollups off the full
-- controller_events table without altering verification or merge tables.
CREATE INDEX IF NOT EXISTS idx_controller_events_gate_points
    ON controller_events (kitchen_id, source_time_ns, event_id)
    WHERE observer = 'gate' AND kind = 'point';
