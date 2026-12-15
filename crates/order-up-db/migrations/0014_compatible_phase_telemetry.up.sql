-- Forward-compatible additive table for per-phase verification durations and
-- skipped-phase telemetry (LAB-167).

CREATE TABLE IF NOT EXISTS verification_phase_telemetry (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    target_id TEXT NOT NULL,
    repository TEXT NOT NULL,
    source TEXT NOT NULL CHECK (
        source IN ('pipeline', 'land_queue', 'speculative_lane', 'batch', 'pr_verify', 'nightly')
    ),
    tier TEXT NOT NULL,
    stage_key TEXT NOT NULL,
    phase_name TEXT NOT NULL,
    outcome TEXT NOT NULL CHECK (outcome IN ('passed', 'failed', 'skipped')),
    duration_ms INTEGER NOT NULL DEFAULT 0 CHECK (duration_ms >= 0),
    skip_reason TEXT,
    run_id TEXT,
    pr_number INTEGER,
    head_sha TEXT,
    recorded_at TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_verification_phase_telemetry_target_recorded
    ON verification_phase_telemetry (target_id, recorded_at DESC);

CREATE INDEX IF NOT EXISTS idx_verification_phase_telemetry_stage_phase
    ON verification_phase_telemetry (target_id, stage_key, phase_name, outcome);
