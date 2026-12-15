-- Baseline Shipyard runs.sqlite3 schema captured from Python factory/
-- (factory.py, orders.py, stations.py, task_definitions.py, delivery_history.py, phase.py).
--
-- Includes all 48 tables (45 core tables created by factory.Store plus the 3 lazily-created
-- tables yard_delivery_prs, yard_delivery_poll, and delivery_phase_activity), all 12 explicit
-- indexes (including partial unique indexes one_open_issue, one_open_offer, order_primary_issue),
-- and all 3 triggers (record_stage, delivery_start, delivery_transition).

-- Core runs and stage transition history (factory.py)
CREATE TABLE runs (
    id TEXT PRIMARY KEY,
    issue_id INTEGER NOT NULL,
    identifier TEXT NOT NULL,
    title TEXT NOT NULL,
    instructions TEXT NOT NULL,
    fingerprint TEXT NOT NULL,
    stage TEXT NOT NULL,
    attempt INTEGER NOT NULL DEFAULT 1,
    created TEXT NOT NULL,
    updated TEXT NOT NULL,
    head TEXT,
    tree TEXT,
    agent_id TEXT,
    summary TEXT NOT NULL DEFAULT '',
    pr_url TEXT,
    cancel INTEGER NOT NULL DEFAULT 0,
    base TEXT,
    target_id TEXT NOT NULL DEFAULT 'demo',
    profile_hash TEXT NOT NULL DEFAULT '',
    stage_id TEXT NOT NULL DEFAULT '',
    stage_hash TEXT,
    stage_spec TEXT,
    task_spec TEXT,
    feedback_parent TEXT,
    published_head TEXT,
    published_branch TEXT,
    order_id TEXT
);

CREATE TABLE verifier_deferrals (
    run_id TEXT PRIMARY KEY REFERENCES runs(id),
    attempt INTEGER NOT NULL,
    until REAL NOT NULL
);

CREATE TABLE first_quick_results (
    run_id TEXT NOT NULL REFERENCES runs(id),
    attempt INTEGER NOT NULL,
    finished TEXT NOT NULL,
    PRIMARY KEY(run_id, attempt)
);

CREATE TABLE browser_review_replies (
    session TEXT NOT NULL,
    head TEXT NOT NULL,
    request_id TEXT NOT NULL,
    command TEXT NOT NULL,
    reply TEXT,
    PRIMARY KEY(session, head, request_id)
);

CREATE TABLE browser_review_checks (
    session TEXT NOT NULL,
    head TEXT NOT NULL,
    criterion TEXT NOT NULL,
    step INTEGER NOT NULL,
    PRIMARY KEY(session, head, criterion)
);

CREATE TABLE verifier_results (
    run_id TEXT NOT NULL REFERENCES runs(id),
    attempt INTEGER NOT NULL,
    generation INTEGER NOT NULL,
    result TEXT NOT NULL,
    PRIMARY KEY(run_id, attempt, generation)
);

CREATE TABLE fleet_runs (
    run_id TEXT PRIMARY KEY REFERENCES runs(id),
    parent_id INTEGER NOT NULL,
    parent_hash TEXT NOT NULL,
    project_type TEXT NOT NULL
);

CREATE TABLE pr_repairs (
    child TEXT PRIMARY KEY REFERENCES runs(id),
    parent TEXT NOT NULL REFERENCES runs(id),
    parent_attempt INTEGER NOT NULL,
    repository TEXT NOT NULL,
    number INTEGER NOT NULL,
    url TEXT NOT NULL,
    branch TEXT NOT NULL,
    base_ref TEXT NOT NULL,
    expected TEXT NOT NULL,
    kind TEXT NOT NULL,
    event TEXT NOT NULL,
    body TEXT NOT NULL,
    digest TEXT NOT NULL,
    state TEXT NOT NULL,
    applied_at TEXT,
    UNIQUE(repository, number, event)
);

CREATE TABLE pr_repair_alerts (
    parent TEXT NOT NULL,
    head TEXT NOT NULL,
    reason TEXT NOT NULL,
    observed TEXT NOT NULL,
    PRIMARY KEY(parent, head, reason)
);

CREATE TABLE publication_claims (
    run_id TEXT PRIMARY KEY,
    repository TEXT NOT NULL,
    base_ref TEXT NOT NULL,
    branch TEXT NOT NULL,
    head TEXT NOT NULL
);

CREATE TABLE pr_ci_observations (
    run_id TEXT NOT NULL REFERENCES runs(id),
    attempt INTEGER NOT NULL,
    head TEXT NOT NULL,
    pr_url TEXT NOT NULL,
    observed TEXT NOT NULL,
    checks TEXT NOT NULL,
    PRIMARY KEY(run_id, attempt)
);

CREATE TABLE pr_flake_checks (
    run_id TEXT NOT NULL,
    attempt INTEGER NOT NULL,
    head TEXT NOT NULL,
    check_id INTEGER NOT NULL,
    job_attempt INTEGER NOT NULL,
    retry_after REAL NOT NULL,
    PRIMARY KEY(run_id, attempt, head, check_id, job_attempt)
);

CREATE TABLE pr_flake_proposals (
    source TEXT PRIMARY KEY,
    proposal TEXT NOT NULL,
    issue TEXT,
    retry_after REAL NOT NULL DEFAULT 0
);

CREATE TABLE pr_owner_feedback (
    run_id TEXT NOT NULL REFERENCES runs(id),
    attempt INTEGER NOT NULL,
    head TEXT NOT NULL,
    pr_url TEXT NOT NULL,
    owner TEXT NOT NULL,
    observed TEXT NOT NULL,
    reviews TEXT NOT NULL,
    PRIMARY KEY(run_id, attempt)
);

CREATE TABLE published_pr_times (
    run_id TEXT NOT NULL,
    attempt INTEGER NOT NULL,
    created_at TEXT NOT NULL,
    PRIMARY KEY(run_id, attempt)
);

CREATE TABLE abandoned_publications (
    run_id TEXT PRIMARY KEY,
    repository TEXT NOT NULL,
    base_ref TEXT NOT NULL,
    branch TEXT NOT NULL,
    head TEXT NOT NULL,
    recorded TEXT NOT NULL,
    reason TEXT NOT NULL,
    checked REAL NOT NULL DEFAULT 0,
    late_url TEXT
);

CREATE TABLE settings (
    key TEXT PRIMARY KEY,
    value TEXT NOT NULL
);

CREATE TABLE outbox (
    id INTEGER PRIMARY KEY,
    issue_id INTEGER NOT NULL,
    content TEXT NOT NULL,
    sent INTEGER DEFAULT 0
);

CREATE TABLE pending_review_cleanup (
    session TEXT PRIMARY KEY,
    run_id TEXT NOT NULL,
    agent_id TEXT
);

CREATE TABLE pending_coder_cleanup (
    session TEXT PRIMARY KEY,
    run_id TEXT NOT NULL,
    attempt INTEGER NOT NULL,
    provider TEXT NOT NULL,
    model TEXT NOT NULL,
    agent_id TEXT,
    manual INTEGER NOT NULL DEFAULT 0
);

CREATE TABLE released_coder_slots (
    session TEXT PRIMARY KEY,
    run_id TEXT NOT NULL,
    released TEXT NOT NULL
);

CREATE TABLE coding_sessions (
    run_id TEXT NOT NULL,
    attempt INTEGER NOT NULL,
    session TEXT NOT NULL UNIQUE,
    base TEXT NOT NULL,
    bundle TEXT NOT NULL,
    provider TEXT NOT NULL,
    model TEXT NOT NULL,
    preferences TEXT NOT NULL,
    deadline REAL NOT NULL,
    agent_id TEXT,
    coder_family TEXT,
    PRIMARY KEY(run_id, attempt)
);

CREATE TABLE assignment_models (
    provider TEXT NOT NULL,
    model TEXT NOT NULL,
    PRIMARY KEY(provider, model)
);

CREATE TABLE rounds (
    id INTEGER PRIMARY KEY,
    run_id TEXT NOT NULL REFERENCES runs(id),
    attempt INTEGER NOT NULL,
    round INTEGER NOT NULL,
    kind TEXT NOT NULL,
    head TEXT,
    started TEXT,
    finished TEXT,
    outcome TEXT,
    detail TEXT,
    reviewer_provider TEXT
);

CREATE TABLE review_handles (
    round_id INTEGER PRIMARY KEY REFERENCES rounds(id),
    session TEXT NOT NULL UNIQUE,
    deadline REAL NOT NULL,
    agent_id TEXT,
    reply TEXT
);

CREATE TABLE run_transitions (
    run_id TEXT NOT NULL,
    attempt INTEGER NOT NULL,
    stage TEXT NOT NULL,
    stamp TEXT,
    PRIMARY KEY(run_id, attempt, stage)
);

CREATE TABLE delivery_events (
    id INTEGER PRIMARY KEY,
    run_id TEXT NOT NULL,
    attempt INTEGER NOT NULL,
    stage TEXT NOT NULL,
    stamp TEXT NOT NULL,
    head TEXT,
    pr_url TEXT
);

CREATE TABLE delivery_rollouts (
    source TEXT NOT NULL,
    app TEXT NOT NULL,
    target TEXT NOT NULL,
    repository TEXT NOT NULL,
    branch TEXT NOT NULL,
    environment TEXT NOT NULL,
    profile_hash TEXT NOT NULL,
    revision TEXT NOT NULL,
    sample_key REAL NOT NULL,
    started REAL,
    finished REAL,
    duration REAL,
    observed REAL NOT NULL,
    PRIMARY KEY(source, app, revision, sample_key)
);

CREATE TABLE delivery_rollout_commits (
    repository TEXT NOT NULL,
    revision TEXT NOT NULL,
    branch TEXT NOT NULL,
    first_seen REAL NOT NULL,
    next_lookup REAL NOT NULL DEFAULT 0,
    PRIMARY KEY(repository, revision, branch)
);

CREATE TABLE delivery_rollout_prs (
    repository TEXT NOT NULL,
    revision TEXT NOT NULL,
    url TEXT NOT NULL,
    PRIMARY KEY(repository, revision, url)
);

CREATE TABLE delivery_deployments (
    run_id TEXT NOT NULL,
    attempt INTEGER NOT NULL,
    target TEXT NOT NULL,
    revision TEXT NOT NULL,
    environment TEXT NOT NULL,
    observed_at REAL NOT NULL,
    PRIMARY KEY(run_id, attempt, target, revision, environment, observed_at)
);

CREATE TABLE verifier_executions (
    run_id TEXT NOT NULL,
    attempt INTEGER NOT NULL,
    generation INTEGER NOT NULL,
    identity TEXT NOT NULL,
    inputs TEXT NOT NULL,
    PRIMARY KEY(run_id, attempt, generation)
);

CREATE TABLE task_seeds (
    run_id TEXT NOT NULL REFERENCES runs(id),
    attempt INTEGER NOT NULL,
    base TEXT NOT NULL,
    sha256 TEXT NOT NULL,
    quick TEXT NOT NULL,
    failed TEXT,
    diagnostic TEXT NOT NULL,
    PRIMARY KEY(run_id, attempt)
);

CREATE TABLE task_repetitions (
    run_id TEXT NOT NULL REFERENCES runs(id),
    attempt INTEGER NOT NULL,
    head TEXT NOT NULL,
    receipt TEXT NOT NULL,
    PRIMARY KEY(run_id, attempt, head)
);

CREATE TABLE starts (
    id INTEGER PRIMARY KEY,
    run_id TEXT,
    started TEXT
);

-- Each loaded kind version, once (kinds.py). The stored copy is the authority.
CREATE TABLE kind_versions (
    kind TEXT NOT NULL,
    version INTEGER NOT NULL,
    definition TEXT NOT NULL,
    sha256 TEXT NOT NULL,
    recorded TEXT NOT NULL,
    PRIMARY KEY(kind, version)
);

-- Work orders, routes, amendments, station evidence, splits, and offers (orders.py)
CREATE TABLE orders (
    id TEXT PRIMARY KEY,
    kind TEXT NOT NULL,
    kind_version INTEGER NOT NULL,
    kind_sha256 TEXT NOT NULL,
    inputs TEXT NOT NULL DEFAULT '[]',
    target_id TEXT NOT NULL DEFAULT '',
    title TEXT NOT NULL,
    state TEXT NOT NULL DEFAULT 'open',
    route_rev INTEGER NOT NULL DEFAULT 1,
    split_from TEXT,
    created TEXT NOT NULL,
    updated TEXT NOT NULL
);

CREATE TABLE order_issues (
    order_id TEXT NOT NULL,
    issue_id INTEGER NOT NULL,
    identifier TEXT NOT NULL,
    role TEXT NOT NULL,
    PRIMARY KEY(order_id, issue_id)
);

CREATE TABLE order_routes (
    order_id TEXT NOT NULL,
    rev INTEGER NOT NULL,
    stations TEXT NOT NULL,
    created TEXT NOT NULL,
    PRIMARY KEY(order_id, rev)
);

CREATE TABLE order_amendments (
    id TEXT PRIMARY KEY,
    order_id TEXT NOT NULL,
    action TEXT NOT NULL,
    from_rev INTEGER NOT NULL,
    to_rev INTEGER,
    detail TEXT NOT NULL DEFAULT '{}',
    actor TEXT NOT NULL,
    reason TEXT NOT NULL,
    at TEXT NOT NULL
);

CREATE TABLE station_evidence (
    id TEXT PRIMARY KEY,
    order_id TEXT NOT NULL,
    station_key TEXT NOT NULL,
    entry TEXT NOT NULL,
    payload TEXT NOT NULL DEFAULT '{}',
    actor TEXT NOT NULL,
    reason TEXT NOT NULL DEFAULT '',
    at TEXT NOT NULL
);

CREATE TABLE order_splits (
    order_id TEXT NOT NULL,
    rev INTEGER NOT NULL,
    identity TEXT NOT NULL,
    status TEXT NOT NULL,
    asks INTEGER NOT NULL DEFAULT 0,
    issue_id INTEGER,
    identifier TEXT,
    child_id TEXT,
    updated TEXT NOT NULL,
    PRIMARY KEY(order_id, rev)
);

CREATE TABLE route_offers (
    order_id TEXT NOT NULL,
    kind TEXT NOT NULL,
    from_version INTEGER NOT NULL,
    to_version INTEGER NOT NULL,
    proposed_rev INTEGER,
    state TEXT NOT NULL DEFAULT 'offered',
    offered TEXT NOT NULL,
    decided_by TEXT,
    decided_at TEXT,
    reason TEXT,
    PRIMARY KEY(order_id, kind, to_version)
);

-- Pinned task definitions (task_definitions.py)
CREATE TABLE task_texts (
    sha256 TEXT NOT NULL,
    name TEXT NOT NULL,
    body BLOB NOT NULL,
    recorded TEXT NOT NULL,
    PRIMARY KEY(sha256, name)
);

CREATE TABLE run_tasks (
    run_id TEXT PRIMARY KEY,
    kind TEXT NOT NULL,
    definition TEXT NOT NULL,
    prompt TEXT NOT NULL
);

-- GitHub delivery PR lifecycle cache and polling state (delivery_history.py)
CREATE TABLE yard_delivery_prs (
    issue_ref TEXT NOT NULL,
    repository TEXT NOT NULL,
    number INTEGER NOT NULL,
    opened_at TEXT NOT NULL,
    merged_at TEXT,
    closed_at TEXT,
    url TEXT NOT NULL,
    observed_at TEXT NOT NULL,
    PRIMARY KEY(issue_ref, repository, number)
);

CREATE TABLE yard_delivery_poll (
    repository TEXT,
    number INTEGER,
    attempted REAL,
    PRIMARY KEY(repository, number)
);

-- Post-staging-deploy phase observer (phase.py)
CREATE TABLE delivery_phase_activity (
    run_id TEXT,
    attempt INTEGER,
    target TEXT,
    revision TEXT,
    pid INTEGER,
    boot TEXT,
    started TEXT,
    PRIMARY KEY(run_id, attempt, target, revision)
);

-- Indexes
CREATE INDEX delivery_event_attempt ON delivery_events(run_id, attempt, id);
CREATE INDEX rollout_identity ON delivery_rollouts(repository, revision);
CREATE INDEX rollout_candidate ON delivery_rollouts(target, profile_hash, revision);
CREATE INDEX rollout_pull ON delivery_rollout_prs(url);
CREATE UNIQUE INDEX order_primary_issue ON order_issues(order_id) WHERE role='primary';
CREATE INDEX order_issue ON order_issues(issue_id);
CREATE INDEX order_amendment ON order_amendments(order_id, at);
CREATE INDEX station_evidence_order ON station_evidence(order_id, station_key);
CREATE UNIQUE INDEX one_open_offer ON route_offers(order_id) WHERE state='offered';
CREATE INDEX round_attempt ON rounds(run_id, attempt);
CREATE INDEX run_order ON runs(order_id);
CREATE UNIQUE INDEX one_open_issue ON runs(issue_id) WHERE feedback_parent IS NULL AND stage NOT IN ('failed', 'needs_you', 'interrupted', 'cancelled', 'done', 'merged', 'closed');

-- Triggers
CREATE TRIGGER record_stage AFTER UPDATE OF stage ON runs
WHEN old.stage != new.stage OR old.attempt != new.attempt
BEGIN
    -- Preserve a pre-upgrade outcome, even if the owner retries it.
    -- The old updated field can reflect an unrelated summary edit.
    INSERT OR IGNORE INTO run_transitions VALUES (old.id, old.attempt, old.stage, NULL);
    INSERT OR IGNORE INTO run_transitions VALUES (new.id, new.attempt, new.stage, new.updated);
END;

CREATE TRIGGER delivery_start AFTER INSERT ON runs
BEGIN
    INSERT INTO delivery_events(run_id, attempt, stage, stamp, head, pr_url)
    VALUES (new.id, new.attempt, new.stage, new.created, new.head, new.pr_url);
END;

CREATE TRIGGER delivery_transition AFTER UPDATE OF stage, attempt ON runs
WHEN old.stage != new.stage OR old.attempt != new.attempt
BEGIN
    INSERT INTO delivery_events(run_id, attempt, stage, stamp, head, pr_url)
    VALUES (new.id, new.attempt, new.stage, new.updated, new.head, new.pr_url);
END;
