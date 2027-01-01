//! Self-contained integration tests for `order-up-db` and `order-up-core`.
//!
//! Verifies:
//! 1. Strict read-only enforcement (`read_only(true)` + `PRAGMA query_only = ON`).
//! 2. Station derivation, soft rules, version offers, amendments, splits, and order detail.
//! 3. Flow map value-stream projection, shared capacity, workstreams history, runs overview,
//!    delivery ledger, and forecast read DB.

use std::path::Path;

use order_up_core::config::{Limits, ProjectRegistry};
use order_up_core::model::OrderState;
use order_up_core::stations::{soft_rows, StationStatus};
use order_up_core::workstreams::RECENT_DAYS;
use order_up_db::{ForecastReadDb, OrderLookup, OrderUpReadDb};
use serde_json::{json, Value};
use sqlx::sqlite::SqliteConnectOptions;
use sqlx::{ConnectOptions, Executor};
use tempfile::TempDir;
use time::OffsetDateTime;

const SCHEMA_SQL: &str = r#"
CREATE TABLE settings (key TEXT PRIMARY KEY, value TEXT NOT NULL);
CREATE TABLE kind_versions (
    kind TEXT NOT NULL, version INTEGER NOT NULL, definition TEXT NOT NULL,
    sha256 TEXT NOT NULL, recorded TEXT NOT NULL, PRIMARY KEY(kind, version)
);
CREATE TABLE orders (
    id TEXT PRIMARY KEY, kind TEXT NOT NULL, kind_version INTEGER NOT NULL,
    kind_sha256 TEXT NOT NULL, inputs TEXT NOT NULL DEFAULT '[]',
    target_id TEXT NOT NULL DEFAULT '', title TEXT NOT NULL,
    state TEXT NOT NULL DEFAULT 'open', route_rev INTEGER NOT NULL DEFAULT 1,
    split_from TEXT, created TEXT NOT NULL, updated TEXT NOT NULL
);
CREATE TABLE order_issues (
    order_id TEXT NOT NULL, issue_id INTEGER NOT NULL, identifier TEXT NOT NULL,
    role TEXT NOT NULL, PRIMARY KEY(order_id, issue_id)
);
CREATE TABLE order_routes (
    order_id TEXT NOT NULL, rev INTEGER NOT NULL, stations TEXT NOT NULL,
    created TEXT NOT NULL, PRIMARY KEY(order_id, rev)
);
CREATE TABLE order_amendments (
    id TEXT PRIMARY KEY, order_id TEXT NOT NULL, action TEXT NOT NULL,
    from_rev INTEGER NOT NULL, to_rev INTEGER, detail TEXT NOT NULL DEFAULT '{}',
    actor TEXT NOT NULL, reason TEXT NOT NULL, at TEXT NOT NULL
);
CREATE TABLE station_evidence (
    id TEXT PRIMARY KEY, order_id TEXT NOT NULL, station_key TEXT NOT NULL,
    entry TEXT NOT NULL, payload TEXT NOT NULL DEFAULT '{}',
    actor TEXT NOT NULL, reason TEXT NOT NULL DEFAULT '', at TEXT NOT NULL
);
CREATE TABLE order_splits (
    order_id TEXT NOT NULL, rev INTEGER NOT NULL, identity TEXT NOT NULL,
    status TEXT NOT NULL, asks INTEGER NOT NULL DEFAULT 0, issue_id INTEGER,
    identifier TEXT, child_id TEXT, updated TEXT NOT NULL,
    PRIMARY KEY(order_id, rev)
);
CREATE TABLE route_offers (
    order_id TEXT NOT NULL, kind TEXT NOT NULL, from_version INTEGER NOT NULL,
    to_version INTEGER NOT NULL, proposed_rev INTEGER, state TEXT NOT NULL DEFAULT 'offered',
    offered TEXT NOT NULL, decided_by TEXT, decided_at TEXT, reason TEXT,
    PRIMARY KEY(order_id, kind, to_version)
);
CREATE TABLE runs (
    id TEXT PRIMARY KEY, issue_id INTEGER NOT NULL, identifier TEXT NOT NULL,
    title TEXT NOT NULL, instructions TEXT NOT NULL, fingerprint TEXT NOT NULL,
    stage TEXT NOT NULL, attempt INTEGER NOT NULL DEFAULT 1,
    created TEXT NOT NULL, updated TEXT NOT NULL, head TEXT, tree TEXT,
    agent_id TEXT, summary TEXT NOT NULL DEFAULT '', pr_url TEXT,
    cancel INTEGER NOT NULL DEFAULT 0, base TEXT, target_id TEXT NOT NULL DEFAULT 'demo',
    profile_hash TEXT NOT NULL DEFAULT '', stage_id TEXT NOT NULL DEFAULT '',
    stage_hash TEXT, stage_spec TEXT, task_spec TEXT, feedback_parent TEXT,
    published_head TEXT, published_branch TEXT, order_id TEXT
);
CREATE TABLE run_transitions (
    run_id TEXT NOT NULL, attempt INTEGER NOT NULL, stage TEXT NOT NULL, stamp TEXT,
    PRIMARY KEY (run_id, attempt, stage)
);
CREATE TABLE delivery_events (
    id INTEGER PRIMARY KEY, run_id TEXT NOT NULL, attempt INTEGER NOT NULL,
    stage TEXT NOT NULL, stamp TEXT NOT NULL, head TEXT, pr_url TEXT
);
CREATE TABLE rounds (
    id INTEGER PRIMARY KEY, run_id TEXT NOT NULL, attempt INTEGER NOT NULL,
    round INTEGER NOT NULL, kind TEXT NOT NULL, head TEXT, started TEXT,
    finished TEXT, outcome TEXT, detail TEXT, reviewer_provider TEXT
);
CREATE TABLE review_handles (
    round_id INTEGER PRIMARY KEY, session TEXT NOT NULL UNIQUE,
    deadline REAL NOT NULL, agent_id TEXT, reply TEXT
);
CREATE TABLE coding_sessions (
    run_id TEXT NOT NULL, attempt INTEGER NOT NULL, session TEXT NOT NULL UNIQUE,
    base TEXT NOT NULL, bundle TEXT NOT NULL, provider TEXT NOT NULL, model TEXT NOT NULL,
    preferences TEXT NOT NULL, deadline REAL NOT NULL, agent_id TEXT, coder_family TEXT,
    PRIMARY KEY (run_id, attempt)
);
CREATE TABLE pending_coder_cleanup (
    session TEXT PRIMARY KEY, run_id TEXT NOT NULL, attempt INTEGER NOT NULL,
    provider TEXT NOT NULL, model TEXT NOT NULL, agent_id TEXT, manual INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE released_coder_slots (
    session TEXT PRIMARY KEY, run_id TEXT NOT NULL, released TEXT NOT NULL
);
CREATE TABLE published_pr_times (
    run_id TEXT NOT NULL, attempt INTEGER NOT NULL, created_at TEXT NOT NULL,
    PRIMARY KEY (run_id, attempt)
);
CREATE TABLE verifier_results (
    run_id TEXT NOT NULL, attempt INTEGER NOT NULL, generation INTEGER NOT NULL,
    result TEXT NOT NULL, PRIMARY KEY (run_id, attempt, generation)
);
CREATE TABLE delivery_deployments (
    run_id TEXT NOT NULL, attempt INTEGER NOT NULL, target TEXT NOT NULL,
    revision TEXT NOT NULL, environment TEXT NOT NULL, observed_at REAL NOT NULL,
    PRIMARY KEY (run_id, attempt, target, revision, environment, observed_at)
);
CREATE TABLE delivery_rollouts (
    source TEXT NOT NULL, app TEXT NOT NULL, target TEXT NOT NULL, repository TEXT NOT NULL,
    branch TEXT NOT NULL, environment TEXT NOT NULL, profile_hash TEXT NOT NULL,
    revision TEXT NOT NULL, sample_key REAL NOT NULL, started REAL, finished REAL,
    duration REAL, observed REAL NOT NULL,
    PRIMARY KEY (source, app, revision, sample_key)
);
CREATE TABLE delivery_rollout_prs (
    repository TEXT NOT NULL, revision TEXT NOT NULL, url TEXT NOT NULL,
    PRIMARY KEY (repository, revision, url)
);
CREATE TABLE starts (id INTEGER PRIMARY KEY, run_id TEXT, started TEXT);
"#;

async fn create_seed_db(path: &Path) -> sqlx::SqliteConnection {
    let mut conn = SqliteConnectOptions::new()
        .filename(path)
        .create_if_missing(true)
        .connect()
        .await
        .unwrap();
    conn.execute("PRAGMA journal_mode = WAL;").await.unwrap();
    conn.execute(SCHEMA_SQL).await.unwrap();
    conn
}

fn repair_v1_def() -> Value {
    json!({
        "kind": "repair",
        "version": 1,
        "name": "Repair",
        "description": "A fix from a signal.",
        "suggest_for": ["incident"],
        "inputs": ["signal"],
        "stations": [
            {"id": "reproduce", "name": "Reproduce", "type": "record", "needs": ["signal"], "expects": [], "produces": ["reproduction"], "decider": "agent"},
            {"id": "queued", "name": "Queued", "type": "software.queue", "needs": [], "expects": [], "produces": ["run"], "decider": "controller"},
            {"id": "coding", "name": "Coding", "type": "software.build", "needs": ["run"], "expects": ["reproduction"], "produces": ["candidate"], "decider": "agent", "task": "implement"},
            {"id": "verification", "name": "Verification", "type": "software.verify", "needs": ["candidate"], "expects": [], "produces": ["verification"], "decider": "controller"},
            {"id": "review", "name": "Review", "type": "software.review", "needs": ["candidate", "verification"], "expects": [], "produces": ["review"], "decider": "agent"},
            {"id": "decision", "name": "Your call", "type": "software.decision", "needs": ["review"], "expects": [], "produces": ["approval"], "decider": "owner"},
            {"id": "pr", "name": "Pull request", "type": "software.publish", "needs": ["approval"], "expects": [], "produces": ["pull-request"], "decider": "controller"},
            {"id": "merged", "name": "Merged", "type": "software.merge", "needs": ["pull-request"], "expects": [], "produces": ["merge"], "decider": "controller"},
            {"id": "deploy", "name": "Deployed", "type": "software.deploy", "needs": ["merge"], "expects": [], "produces": ["deployment"], "decider": "controller"},
            {"id": "confirm", "name": "Confirm the signal stopped", "type": "record", "needs": ["deployment"], "expects": [], "produces": ["signal-cleared"], "decider": "owner"}
        ]
    })
}

fn repair_v2_def() -> Value {
    let mut def = repair_v1_def();
    def["version"] = json!(2);
    def["stations"].as_array_mut().unwrap().push(json!({
        "id": "postmortem",
        "name": "Write postmortem",
        "type": "record",
        "needs": ["signal-cleared"],
        "expects": [],
        "produces": ["postmortem"],
        "decider": "owner"
    }));
    def
}

fn route_entries_from_kind(def: &Value) -> Value {
    let entries: Vec<Value> = def["stations"]
        .as_array()
        .unwrap()
        .iter()
        .map(|st| {
            json!({
                "key": st["id"],
                "origin": "kind",
                "station": st
            })
        })
        .collect();
    Value::Array(entries)
}

#[tokio::test]
async fn read_only_db_refuses_mutations_and_missing_files() {
    let dir = TempDir::new().unwrap();
    let missing = dir.path().join("does-not-exist.sqlite3");
    assert!(OrderUpReadDb::open(&missing).await.is_err());
    assert!(!missing.exists(), "read-only open must never create a DB");

    let db_path = dir.path().join("runs.sqlite3");
    let conn = create_seed_db(&db_path).await;
    drop(conn);

    let read_db = OrderUpReadDb::open(&db_path).await.unwrap();
    read_db.check_health().await.unwrap();

    // Every write attempt must fail closed due to read_only(true) + PRAGMA query_only = ON.
    let insert_err = sqlx::query("INSERT INTO settings(key, value) VALUES ('x', '1')")
        .execute(read_db.readers())
        .await;
    assert!(insert_err.is_err(), "INSERT unexpectedly succeeded");

    let ddl_err = sqlx::query("CREATE TABLE hacked(id INTEGER)")
        .execute(read_db.readers())
        .await;
    assert!(ddl_err.is_err(), "DDL unexpectedly succeeded");

    read_db.close().await;
}

#[tokio::test]
async fn coder_shadow_separates_abstention_withholding_and_read_errors() -> anyhow::Result<()> {
    let dir = TempDir::new()?;
    let path = dir.path().join("runs.sqlite3");
    let mut conn = create_seed_db(&path).await;
    conn.execute(
        r#"INSERT INTO runs(id,issue_id,identifier,title,instructions,fingerprint,stage,created,updated)
           VALUES ('r',1,'TEST-1','Synthetic','','fp','coding','now','now');
           INSERT INTO coding_sessions(run_id,attempt,session,base,bundle,provider,model,preferences,deadline)
           VALUES ('r',1,'session','base','bundle','provider','a','{"revision":1}',0);
           INSERT INTO rounds(run_id,attempt,round,kind,outcome,detail)
           VALUES ('r',1,1,'coder_assignment','assigned','{
             "assignment_version":1,"role":"implement","session":"session",
             "coder":{"provider":"provider","model":"a"},
             "routing":{"version":1,"preferences_revision":1,"reason":"priority","selected_index":0,
               "candidates":[{"adapter":"codex","model":"a"},{"adapter":"claude","model":"b"}],
               "shadow":{"model":"first_full_failure_beta_v1","status":"insufficient_history",
                 "scores":[{"observations":9,"failure_probability":null,"extra":"synthetic"},
                           {"observations":18,"failure_probability":0.1}]}}}');"#,
    ).await?;
    let db = OrderUpReadDb::open(&path).await?;
    let lookup = || order_up_db::coder_shadow::first_assignment(db.readers(), "r");
    let mut expected = json!({
        "model":"first_full_failure_beta_v1","status":"insufficient_history",
        "selected_index":0,"expected_index":0,"selection_matches_policy":true,
        "recommended_index":null,"selected_score":{"observations":9,"failure_probability":null}
    });
    assert_eq!(serde_json::to_value(lookup().await?)?, expected);

    // Each invalid input differs from the valid abstention by just one field.
    let original: String = sqlx::query_scalar("SELECT detail FROM rounds")
        .fetch_one(&mut conn)
        .await?;
    let valid: Value = serde_json::from_str(&original)?;
    for (field, value) in [
        ("/role", json!("review")),
        ("/assignment_version", json!(2)),
        ("/coder/provider", json!("other")),
        ("/routing/preferences_revision", json!(2)),
        ("/routing/version", json!(2)),
        ("/routing/shadow/model", json!("unknown")),
        ("/routing/shadow/scores/1/observations", json!(9)),
    ] {
        let mut detail = valid.clone();
        *detail.pointer_mut(field).unwrap() = value;
        sqlx::query("UPDATE rounds SET detail=?")
            .bind(detail.to_string())
            .execute(&mut conn)
            .await?;
        assert!(lookup().await?.is_none(), "{field}");
    }

    conn.execute("UPDATE rounds SET detail='invalid'").await?;
    assert!(lookup().await?.is_none(), "malformed JSON");

    sqlx::query(
        "UPDATE rounds SET detail=json_remove(
            json_set(?, '$.routing.shadow.status', 'unavailable'), '$.routing.shadow.scores')",
    )
    .bind(original)
    .execute(&mut conn)
    .await?;
    expected["status"] = json!("unavailable");
    expected["selected_score"] = Value::Null;
    assert_eq!(serde_json::to_value(lookup().await?)?, expected);

    conn.execute(
        "INSERT INTO rounds(run_id,attempt,round,kind,outcome,detail)
         SELECT run_id,attempt,2,kind,outcome,detail FROM rounds",
    )
    .await?;
    assert!(lookup().await?.is_none(), "ambiguous first assignment");
    conn.execute(
        "DELETE FROM rounds WHERE round=2;
         UPDATE rounds SET attempt=2;
         UPDATE coding_sessions SET attempt=2",
    )
    .await?;
    assert!(lookup().await?.is_none(), "retry only");
    conn.execute("UPDATE rounds SET attempt=1; UPDATE coding_sessions SET attempt=1")
        .await?;
    assert_eq!(serde_json::to_value(lookup().await?)?, expected);

    conn.execute("ALTER TABLE coding_sessions RENAME COLUMN preferences TO other")
        .await?;
    assert!(matches!(lookup().await, Err(sqlx::Error::Database(_))));
    db.close().await;
    Ok(())
}

#[tokio::test]
async fn order_detail_derives_stations_soft_rules_offers_and_splits() {
    let dir = TempDir::new().unwrap();
    let db_path = dir.path().join("runs.sqlite3");
    let mut conn = create_seed_db(&db_path).await;

    let v1 = repair_v1_def();
    let v2 = repair_v2_def();
    let route_v1 = route_entries_from_kind(&v1);
    let rev = "a".repeat(40);
    let pr_url = "https://github.com/example/demo/pull/999";

    sqlx::query(
        "INSERT INTO kind_versions VALUES ('repair', 1, ?, 'sha1', '2026-12-01T00:00:00+00:00')",
    )
    .bind(v1.to_string())
    .execute(&mut conn)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO kind_versions VALUES ('repair', 2, ?, 'sha2', '2026-12-02T00:00:00+00:00')",
    )
    .bind(v2.to_string())
    .execute(&mut conn)
    .await
    .unwrap();

    sqlx::query(
        "INSERT INTO orders(id, kind, kind_version, kind_sha256, inputs, target_id, title, state, route_rev, created, updated) \
         VALUES ('ord-1', 'repair', 1, 'sha1', '[\"signal\"]', 'demo', 'Fix queue stall', 'open', 1, \
                 '2026-12-08T10:00:00+00:00', '2026-12-08T12:00:00+00:00')",
    )
    .execute(&mut conn)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO order_issues(order_id, issue_id, identifier, role) VALUES ('ord-1', 42, 'DEMO-42', 'primary')",
    )
    .execute(&mut conn)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO order_routes(order_id, rev, stations, created) VALUES ('ord-1', 1, ?, '2026-12-08T10:00:00+00:00')",
    )
    .bind(route_v1.to_string())
    .execute(&mut conn)
    .await
    .unwrap();

    // Run completed merge and was deployed via rollout receipt — but 'reproduce' was never recorded!
    sqlx::query(
        "INSERT INTO runs(id, issue_id, identifier, title, instructions, fingerprint, stage, attempt, \
                          created, updated, head, summary, pr_url, target_id, profile_hash, order_id) \
         VALUES ('run-1', 42, 'DEMO-42', 'Fix queue stall', '', 'fp', 'merged', 1, \
                 '2026-12-08T10:01:00+00:00', '2026-12-08T11:30:00+00:00', ?, 'Merged', ?, 'demo', 'prof1', 'ord-1')",
    )
    .bind(&rev)
    .bind(pr_url)
    .execute(&mut conn)
    .await
    .unwrap();

    for (idx, (stage, stamp)) in [
        ("queued", "2026-12-08T10:01:00+00:00"),
        ("preparing", "2026-12-08T10:02:00+00:00"),
        ("coding", "2026-12-08T10:05:00+00:00"),
        ("verification_queued", "2026-12-08T10:20:00+00:00"),
        ("checking", "2026-12-08T10:21:00+00:00"),
        ("reviewing", "2026-12-08T10:40:00+00:00"),
        ("ready", "2026-12-08T10:50:00+00:00"),
        ("publish_queued", "2026-12-08T11:00:00+00:00"),
        ("pr_open", "2026-12-08T11:05:00+00:00"),
        ("merged", "2026-12-08T11:30:00+00:00"),
    ]
    .into_iter()
    .enumerate()
    {
        sqlx::query(
            "INSERT INTO delivery_events(id, run_id, attempt, stage, stamp, head, pr_url) \
             VALUES (?, 'run-1', 1, ?, ?, ?, ?)",
        )
        .bind((idx + 1) as i64)
        .bind(stage)
        .bind(stamp)
        .bind(&rev)
        .bind(pr_url)
        .execute(&mut conn)
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO run_transitions(run_id, attempt, stage, stamp) VALUES ('run-1', 1, ?, ?)",
        )
        .bind(stage)
        .bind(stamp)
        .execute(&mut conn)
        .await
        .unwrap();
    }

    sqlx::query(
        "INSERT INTO rounds(id, run_id, attempt, round, kind, head, outcome) \
         VALUES (1, 'run-1', 1, 1, 'full', ?, 'pass'), (2, 'run-1', 1, 1, 'review', ?, 'pass')",
    )
    .bind(&rev)
    .bind(&rev)
    .execute(&mut conn)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO published_pr_times(run_id, attempt, created_at) VALUES ('run-1', 1, '2026-12-08T11:05:00+00:00')",
    )
    .execute(&mut conn)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO delivery_rollouts(source, app, target, repository, branch, environment, profile_hash, revision, sample_key, started, finished, duration, observed) \
         VALUES ('autodeploy', 'demo', 'demo', 'example/demo', 'main', 'staging', 'prof1', ?, 1796728800.0, 1796728800.0, 1796729100.0, 300.0, 1796729100.0)",
    )
    .bind(&rev)
    .execute(&mut conn)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO delivery_rollout_prs(repository, revision, url) VALUES ('example/demo', ?, ?)",
    )
    .bind(&rev)
    .bind(pr_url)
    .execute(&mut conn)
    .await
    .unwrap();

    // Open offer for repair v2 (adds postmortem after confirm).
    sqlx::query(
        "INSERT INTO route_offers(order_id, kind, from_version, to_version, proposed_rev, state, offered) \
         VALUES ('ord-1', 'repair', 1, 2, 2, 'offered', '2026-12-08T11:35:00+00:00')",
    )
    .execute(&mut conn)
    .await
    .unwrap();

    // Waiting split receipt at rev 1.
    sqlx::query(
        "INSERT INTO order_splits(order_id, rev, identity, status, asks, updated) \
         VALUES ('ord-1', 1, '{\"kind\":\"repair\",\"title\":\"Follow-up\"}', 'creating', 1, '2026-12-08T11:40:00+00:00')",
    )
    .execute(&mut conn)
    .await
    .unwrap();

    drop(conn);

    let read_db = OrderUpReadDb::open(&db_path).await.unwrap();
    let orders = read_db.list_orders(Some(OrderState::Open)).await.unwrap();
    assert_eq!(orders.len(), 1);
    assert_eq!(orders[0].id, "ord-1");

    let status = read_db
        .order_status("ord-1", &["staging".to_owned()])
        .await
        .unwrap();
    assert_eq!(status.current.as_deref(), Some("confirm"));
    assert!(!status.complete);
    assert_eq!(status.stations[0].key, "reproduce");
    assert_eq!(status.stations[0].status, StationStatus::Skipped);
    assert!(status.stations[0].derived);
    assert_eq!(status.stations[2].key, "coding");
    assert_eq!(status.stations[2].missing.expects, vec!["reproduction"]);
    assert_eq!(status.stations[8].key, "deploy");
    assert_eq!(status.stations[8].status, StationStatus::Done);
    assert_eq!(status.stations[9].key, "confirm");
    assert_eq!(status.stations[9].status, StationStatus::Active);

    // Verify deterministic soft_rows UUIDv5 generation.
    let soft = soft_rows("ord-1", &status);
    assert_eq!(soft.len(), 2);
    assert_eq!(soft[0].station_key, "reproduce");
    assert_eq!(soft[0].entry, "skipped");
    assert_eq!(soft[1].station_key, "coding");
    assert_eq!(soft[1].entry, "missing-expected");

    // Verify full order_detail via RunId lookup.
    let detail = read_db
        .order_detail(
            OrderLookup::RunId("run-1".to_owned()),
            &["staging".to_owned()],
        )
        .await
        .unwrap();
    assert_eq!(detail.order.id, "ord-1");
    assert_eq!(detail.order.kind_name, "Repair");
    assert!(detail.held.is_some());
    assert_eq!(detail.splits.len(), 1);
    assert!(detail.splits[0].waiting);
    assert!(detail.splits[0].retry);
    assert!(detail.splits[0].abandon);

    let offer = detail
        .offer
        .as_ref()
        .expect("open offer should be described");
    assert_eq!(offer.to_version, 2);
    assert_eq!(offer.blocked, None);
    assert_eq!(offer.summary.as_deref(), Some("Pending stations: 1 added."));
    assert_eq!(
        offer.changes.as_ref().unwrap().added,
        vec!["postmortem".to_owned()]
    );

    // Verify flow map keeps this merged order visible because it waits on owner at `confirm`!
    let registry = ProjectRegistry::from_toml_str(
        r#"
version = 2
[targets.demo]
name = "Demo"
project = "DEMO"
repository = "example/demo"
branch = "main"
status_context = "local-gate"
deployment = "Staging"
"#,
    )
    .unwrap();
    let far_future = OffsetDateTime::from_unix_timestamp(1_850_000_000).unwrap();
    let flow = read_db
        .flow_map(
            &registry,
            &Limits::default(),
            far_future,
            RECENT_DAYS,
            &["staging".to_owned()],
        )
        .await
        .unwrap();
    // Paseo rejects numeric limits larger than JavaScript's safe integer range.
    assert_eq!(flow.shared.starts.limit, 9_007_199_254_740_991);
    assert_eq!(flow.shared.prs.limit, 9_007_199_254_740_991);
    let legacy = Limits {
        max_daily_starts: u64::MAX,
        max_open_prs: u64::MAX,
        ..Default::default()
    };
    let old = read_db
        .flow_map(&registry, &legacy, far_future, RECENT_DAYS, &[])
        .await
        .unwrap();
    assert_eq!(old.shared.starts.limit, flow.shared.starts.limit);
    assert_eq!(old.shared.prs.limit, flow.shared.prs.limit);
    assert_eq!(flow.targets.len(), 1);
    let demo = &flow.targets[0];
    assert_eq!(demo.deployed.tickets.len(), 1);
    assert_eq!(demo.routes.len(), 1);
    assert_eq!(demo.routes[0].kind.as_deref(), Some("repair"));
    let confirm_station = demo.routes[0]
        .stations
        .iter()
        .find(|s| s.id == "confirm")
        .unwrap();
    assert_eq!(confirm_station.tickets.len(), 1);
    assert_eq!(confirm_station.tickets[0].state, "decision");
    assert!(!confirm_station.tickets[0].waiting);

    // Workstream history + runs overview + delivery ledger.
    let history = read_db
        .workstream_history("DEMO-42", far_future)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(history.attempts.len(), 1);
    assert_eq!(history.live, vec!["staging"]);

    let overview = read_db.runs_overview(1_796_729_200.0).await.unwrap();
    assert_eq!(overview.runs.len(), 1);
    assert_eq!(overview.closed_count, 1);

    let ledger = read_db
        .delivery_ledger(&["DEMO-42".to_owned()], &[])
        .await
        .unwrap();
    assert_eq!(ledger.runs.len(), 1);
    assert_eq!(ledger.rollouts.len(), 1);
    assert_eq!(ledger.rollouts[0].environment, "staging");

    read_db.close().await;
}

#[tokio::test]
async fn forecast_read_db_reads_predictions_and_assessments_read_only() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("delivery-forecasts.sqlite3");
    let mut conn = SqliteConnectOptions::new()
        .filename(&path)
        .create_if_missing(true)
        .connect()
        .await
        .unwrap();
    conn.execute(
        "CREATE TABLE predictions(endpoint TEXT, cohort TEXT, subject TEXT, start REAL, bucket INTEGER, made REAL, result TEXT, PRIMARY KEY(endpoint, cohort, subject, start, bucket));\
         CREATE TABLE assessments(endpoint TEXT, cohort TEXT, asof REAL, scores TEXT, PRIMARY KEY(endpoint, cohort));\
         INSERT INTO predictions VALUES ('pr_merge', 'example/demo', 'https://github.com/example/demo/pull/1', 100.0, 1, 200.0, '{\"typical\":3600}');\
         INSERT INTO assessments VALUES ('pr_merge', 'example/demo', 300.0, '{\"scored\":12}');",
    )
    .await
    .unwrap();
    drop(conn);

    let forecasts = ForecastReadDb::open(&path).await.unwrap();
    forecasts.check_health().await.unwrap();
    let pred = forecasts
        .latest_prediction(
            "pr_merge",
            "example/demo",
            "https://github.com/example/demo/pull/1",
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(pred.result["typical"], 3600);
    let assessments = forecasts.assessments().await.unwrap();
    assert_eq!(assessments.len(), 1);
    assert_eq!(assessments[0].scores["scored"], 12);
    forecasts.close().await;
}

#[tokio::test]
async fn reviewed_assumptions_follow_only_the_current_target_attempt_and_head() {
    let tmp = TempDir::new().unwrap();
    let path = tmp.path().join("runs.sqlite3");
    let mut conn = create_seed_db(&path).await;
    sqlx::query(
        "INSERT INTO runs (id, issue_id, identifier, title, instructions, fingerprint,
                     stage, created, updated, head, pr_url, target_id)
                 VALUES ('run-1', 1, 'DEMO-1', 'Test', '', 'fp', 'merged', 'start', 'end', ?,
                         'https://github.com/example/demo/pull/999', 'demo')",
    )
    .bind("a".repeat(40))
    .execute(&mut conn)
    .await
    .unwrap();
    conn.execute(
        "INSERT INTO rounds (id, run_id, attempt, round, kind, head, finished, outcome, detail)
                  SELECT 2, id, 1, 1, 'review', head, 'done', 'pass', '{}' FROM runs",
    )
    .await
    .unwrap();
    let db = OrderUpReadDb::open(&path).await.unwrap();
    let lookup = || db.reviewed_assumptions("demo", "run-1");
    assert_eq!(lookup().await.unwrap(), None);

    let choice = json!({
        "file": "src/client.rs", "line": 17, "decision": "Delay by one second",
        "basis": "Match the other client", "impact": "Slower retry",
        "confidence": "medium", "reversibility": "easy"
    });
    let mut detail = json!({"coder": {"assumptions": [choice]}, "verdict": {"verdict":"pass"}});
    sqlx::query("UPDATE rounds SET finished = 'done', detail = ? WHERE id = 2")
        .bind(detail.to_string())
        .execute(&mut conn)
        .await
        .unwrap();
    // Coder-only data remains visible to the operator but cannot seed discovery.
    assert_eq!(lookup().await.unwrap(), None);
    let run = db.run_detail("run-1", &[]).await.unwrap().unwrap();
    assert_eq!(run.assumptions.unwrap().coder_disclosures.len(), 1);

    detail["verdict"]["assumptions"] = json!([choice, choice]);
    let carried = json!({
        "carried_review_from_head": "b".repeat(40),
        "prior_review_detail": detail.to_string()
    });
    for _ in 0..2 {
        sqlx::query("INSERT INTO rounds (run_id, attempt, round, kind, head, finished, outcome, detail)
                     SELECT id, attempt, 1, 'review', head, 'done', 'pass', ? FROM runs WHERE id = 'run-1'")
            .bind(carried.to_string()).execute(&mut conn).await.unwrap();
    }
    let evidence = lookup().await.unwrap().unwrap();
    assert_eq!(evidence.assumptions.len(), 1);
    assert_eq!(evidence.assumptions[0].line, 17);
    assert_eq!(evidence.outcome, "pass");
    assert_eq!(evidence.stage, "merged");
    assert_eq!(
        evidence.pr_url.as_deref(),
        Some("https://github.com/example/demo/pull/999")
    );
    assert_eq!(evidence.head, "a".repeat(40));
    assert_eq!(evidence.reviewed_head, "b".repeat(40));
    assert_eq!(
        db.reviewed_assumptions("other", "run-1").await.unwrap(),
        None
    );
    assert_eq!(db.reviewed_assumptions("", "run-1").await.unwrap(), None);
    assert_eq!(
        db.reviewed_assumptions("demo", "other").await.unwrap(),
        None
    );

    for (suffix, expected) in [
        ("/", evidence.pr_url.as_deref()),
        ("//", None),
        ("/files", None),
        ("?query=1", None),
        ("#fragment", None),
    ] {
        sqlx::query("UPDATE runs SET pr_url = ? WHERE id = 'run-1'")
            .bind(format!("https://github.com/Example/Demo/pull/999{suffix}"))
            .execute(&mut conn)
            .await
            .unwrap();
        let updated = lookup().await.unwrap().unwrap();
        assert_eq!(updated.pr_url.as_deref(), expected, "suffix {suffix}");
    }

    conn.execute("UPDATE runs SET stage = 'closed', pr_url = 'file:///private'")
        .await
        .unwrap();
    let updated = lookup().await.unwrap().unwrap();
    assert_eq!(updated.stage, "closed");
    assert_eq!(updated.pr_url, None);
    conn.execute("UPDATE runs SET published_head = 'changed'")
        .await
        .unwrap();
    assert_eq!(lookup().await.unwrap(), None);
    conn.execute("UPDATE runs SET published_head = NULL, attempt = 2")
        .await
        .unwrap();
    assert_eq!(lookup().await.unwrap(), None);
    conn.execute("UPDATE runs SET attempt = 1, head = 'other'")
        .await
        .unwrap();
    assert_eq!(lookup().await.unwrap(), None);
    conn.execute("UPDATE runs SET head = (SELECT head FROM rounds WHERE id = 2)")
        .await
        .unwrap();
    for bad in ["{".to_owned(), format!("{}{}", carried, " ".repeat(262144))] {
        sqlx::query("UPDATE rounds SET detail = ? WHERE id = (SELECT MAX(id) FROM rounds)")
            .bind(bad)
            .execute(&mut conn)
            .await
            .unwrap();
        assert_eq!(
            lookup().await.unwrap(),
            None,
            "never revive an older review"
        );
    }
}

#[tokio::test]
async fn expediter_summary_projects_aggregate_only_fresh_stale_future_off_and_corrupt() {
    use order_up_core::expediter::{
        DriveStateCounts, ExpediterActionKind, ExpediterConfig, ExpediterMode, ExpediterProposal,
        ExpediterState, ExpediterSummary, ExpediterSummaryDriveCounts, ExpediterSweepPlan,
        ExpediterThreadState, ThreadDriveState, TrackedRunDrive,
        MIN_EXPEDITER_SUMMARY_FRESHNESS_SECS, WORKSTREAM_EXPEDITER_SETTING_KEY,
    };

    async fn summary(db: &OrderUpReadDb, now: i64) -> Option<ExpediterSummary> {
        let (hold, aggregate) = db.expediter_summary_with_hold(now).await.unwrap();
        assert_eq!(hold, order_up_core::settings::ExecutionHoldState::Clear);
        aggregate
    }

    let tmp = TempDir::new().unwrap();
    let db_path = tmp.path().join("expediter_summary.sqlite3");
    let mut conn = SqliteConnectOptions::new()
        .filename(&db_path)
        .create_if_missing(true)
        .connect()
        .await
        .unwrap();
    conn.execute("CREATE TABLE settings (key TEXT PRIMARY KEY, value TEXT NOT NULL)")
        .await
        .unwrap();

    let db = OrderUpReadDb::open(&db_path).await.unwrap();
    let now = 1_800_000_000;

    // 1. Absent setting -> None.
    assert_eq!(summary(&db, now).await, None);

    // 2. Fresh shadow sweep with earlier proposals and rich per-run fields.
    let mut state = ExpediterState {
        config: ExpediterConfig::default(),
        thread: Some(ExpediterThreadState {
            agent_id: "12345678-1234-1234-1234-1234567890ab".to_owned(),
            created_at: now - 100,
            turn_count: 3,
            last_posted_at: now,
            rotations: 1,
            last_rotated_at: Some(now - 50),
        }),
        ..Default::default()
    };
    let first_plan = ExpediterSweepPlan {
        drive_counts: DriveStateCounts {
            driving: 2,
            waiting_external: 3,
            needs_owner: 1,
            done: 11,
            parked: 1,
        },
        tracked_runs: vec![TrackedRunDrive {
            run_id: "run-secret-1".to_owned(),
            identifier: "SECRET-IDENT-99".to_owned(),
            target_id: "private-target".to_owned(),
            stage: "pr_open".to_owned(),
            drive_state: ThreadDriveState::WaitingExternal,
            reason: "Private tracked reason".to_owned(),
            updated_at: now - 10,
            pr_url: Some("https://github.com/acme/private/pull/77".to_owned()),
            owner_brief: None,
        }],
        proposals: vec![ExpediterProposal {
            fingerprint: "fp-shadow-1".to_owned(),
            run_id: "run-secret-1".to_owned(),
            identifier: "SECRET-IDENT-99".to_owned(),
            target_id: "private-target".to_owned(),
            pr_url: Some("https://github.com/acme/private/pull/77".to_owned()),
            drive_state: ThreadDriveState::WaitingExternal,
            action: ExpediterActionKind::NudgeOwnerOrAutoLand,
            reason: "Private proposal detail".to_owned(),
            proposed_at: now,
            owner_brief: None,
        }],
        active_ci_authorizations: std::collections::BTreeMap::new(),
    };
    state.apply_sweep(&first_plan, now);
    sqlx::query("INSERT OR REPLACE INTO settings(key, value) VALUES (?, ?)")
        .bind(WORKSTREAM_EXPEDITER_SETTING_KEY)
        .bind(serde_json::to_string(&state).unwrap())
        .execute(&mut conn)
        .await
        .unwrap();

    assert_eq!(
        summary(&db, now + 10).await,
        Some(ExpediterSummary {
            mode: ExpediterMode::Shadow,
            corrupt: false,
            drive_counts: Some(ExpediterSummaryDriveCounts {
                driving: 2,
                waiting_external: 3,
                needs_owner: 1,
                done: 11,
                parked: 1,
            }),
            pending_proposals_count: 1,
        })
    );

    // 3. Fresh empty sweep after earlier proposals updates driveCounts and keeps
    //    bounded shadow history length matching Health.
    let t2 = now + 300;
    let empty_plan = ExpediterSweepPlan {
        drive_counts: DriveStateCounts {
            driving: 0,
            waiting_external: 0,
            needs_owner: 0,
            done: 15,
            parked: 0,
        },
        tracked_runs: Vec::new(),
        proposals: Vec::new(),
        active_ci_authorizations: std::collections::BTreeMap::new(),
    };
    assert!(state.apply_sweep(&empty_plan, t2).is_empty());
    sqlx::query("INSERT OR REPLACE INTO settings(key, value) VALUES (?, ?)")
        .bind(WORKSTREAM_EXPEDITER_SETTING_KEY)
        .bind(serde_json::to_string(&state).unwrap())
        .execute(&mut conn)
        .await
        .unwrap();
    assert_eq!(
        summary(&db, t2 + 10).await,
        Some(ExpediterSummary {
            mode: ExpediterMode::Shadow,
            corrupt: false,
            drive_counts: Some(ExpediterSummaryDriveCounts {
                driving: 0,
                waiting_external: 0,
                needs_owner: 0,
                done: 15,
                parked: 0,
            }),
            pending_proposals_count: 1,
        })
    );

    // 4. Stale sweep and future-dated sweep both scrub counts and proposal count.
    assert_eq!(
        summary(&db, t2 + MIN_EXPEDITER_SUMMARY_FRESHNESS_SECS + 1).await,
        Some(ExpediterSummary {
            mode: ExpediterMode::Shadow,
            corrupt: false,
            drive_counts: None,
            pending_proposals_count: 0,
        })
    );
    assert_eq!(
        summary(&db, t2 - 5).await,
        Some(ExpediterSummary {
            mode: ExpediterMode::Shadow,
            corrupt: false,
            drive_counts: None,
            pending_proposals_count: 0,
        })
    );

    // 5. Mode `off` scrubs leftover counts and proposals.
    let mut off_state = state.clone();
    off_state.config.mode = ExpediterMode::Off;
    sqlx::query("INSERT OR REPLACE INTO settings(key, value) VALUES (?, ?)")
        .bind(WORKSTREAM_EXPEDITER_SETTING_KEY)
        .bind(serde_json::to_string(&off_state).unwrap())
        .execute(&mut conn)
        .await
        .unwrap();
    assert_eq!(
        summary(&db, t2 + 10).await,
        Some(ExpediterSummary {
            mode: ExpediterMode::Off,
            corrupt: false,
            drive_counts: None,
            pending_proposals_count: 0,
        })
    );

    // 6. Duplicate key inside `cooldowns` of an otherwise 100% valid ledger fails
    //    closed with the fixed corrupt marker and zero key leakage.
    let valid_json = serde_json::to_string(&state).unwrap();
    let dup_raw = valid_json.replacen(
        r#""cooldowns":{"#,
        r#""cooldowns":{"secret_sentinel_key_xyz":1800000000,"secret_sentinel_key_xyz":1800000001,"#,
        1,
    );
    assert_ne!(dup_raw, valid_json);
    assert!(
        serde_json::from_str::<ExpediterState>(&dup_raw).is_ok(),
        "fixture must remain valid under permissive serde_json so duplicate-key rejection is isolated"
    );
    sqlx::query("INSERT OR REPLACE INTO settings(key, value) VALUES (?, ?)")
        .bind(WORKSTREAM_EXPEDITER_SETTING_KEY)
        .bind(&dup_raw)
        .execute(&mut conn)
        .await
        .unwrap();
    let corrupt = summary(&db, t2 + 10).await.unwrap();
    assert_eq!(corrupt, ExpediterSummary::corrupt());
    let serialized = serde_json::to_string(&corrupt).unwrap();
    assert!(!serialized.contains("secret_sentinel_key_xyz"));
}
