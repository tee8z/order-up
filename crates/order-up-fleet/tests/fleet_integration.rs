use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use axum::body::Body;
use axum::http::{header, Request, StatusCode};
use http_body_util::BodyExt;
use order_up_core::digest::{FleetAnalytics, FleetSnapshot};
use order_up_fleet::auth::FleetAuthenticator;
use order_up_fleet::config::{
    AuthPolicyConfig, DeveloperDimension, DeveloperDirectory, EngineConfig, SourceBinding,
    SourceRegistry, StaticTokenPolicy,
};
use order_up_fleet::engine::FleetEngine;
use order_up_fleet::ltx::{encode_sqlite_delta_as_ltx, encode_sqlite_snapshot_as_ltx};
use order_up_fleet::server::{router, FleetAppState};
use order_up_fleet::storage::LocalLtxStore;
use serde_json::{json, Value};
use sqlx::sqlite::{SqliteConnectOptions, SqliteJournalMode};
use sqlx::ConnectOptions;
use time::macros::datetime;
use tower::ServiceExt;

#[path = "fleet_integration/delivery.rs"]
mod delivery;
#[path = "fleet_integration/preenable.rs"]
mod preenable;
#[path = "fleet_integration/replica_gaps.rs"]
mod replica_gaps;
#[path = "fleet_integration/timeline.rs"]
mod timeline;
#[path = "fleet_integration/verification.rs"]
mod verification;

fn source(dev: &str) -> SourceBinding {
    let id = match dev {
        "alice" => 1,
        "bob" => 2,
        "carol" => 3,
        _ => unreachable!(),
    };
    let target = if dev == "carol" {
        "local-alias"
    } else {
        "alpha"
    };
    SourceBinding {
        prefix: dev.into(),
        kitchen_id: format!("00000000-0000-4000-8000-{id:012}"),
        dev_id: dev.into(),
        target_repositories: BTreeMap::from([(target.into(), "org/alpha".into())]),
    }
}

async fn identify(conn: &mut sqlx::SqliteConnection, dev: &str) {
    sqlx::query("CREATE TABLE kitchen_identity(id INTEGER PRIMARY KEY, kitchen_id TEXT NOT NULL)")
        .execute(&mut *conn)
        .await
        .unwrap();
    sqlx::query("INSERT INTO kitchen_identity VALUES (1, ?)")
        .bind(source(dev).kitchen_id)
        .execute(&mut *conn)
        .await
        .unwrap();
}

fn reader(token: &str, developers: &[&str], repos: &[&str]) -> StaticTokenPolicy {
    StaticTokenPolicy {
        subject: format!("{token}-reader"),
        token: token.into(),
        allowed_developers: developers.iter().map(|&dev| dev.into()).collect(),
        allowed_repos: repos.iter().map(|&repo| repo.into()).collect(),
        metrics: false,
    }
}

fn policy(sources: Vec<SourceBinding>) -> AuthPolicyConfig {
    let developers = ["alice", "bob", "carol"];
    AuthPolicyConfig {
        learning_grants: vec![],
        delivery_tokens: vec![],
        sources,
        tokens: vec![
            reader("tok-alpha", &developers, &["org/alpha"]),
            reader("tok-empty", &developers, &[]),
            StaticTokenPolicy {
                metrics: true,
                ..reader("tok-metrics", &[], &[])
            },
        ],
        jwt: None,
    }
}

async fn create_modern_alice_db(path: &Path) -> Vec<u8> {
    let mut conn = SqliteConnectOptions::new()
        .filename(path)
        .create_if_missing(true)
        .journal_mode(SqliteJournalMode::Delete)
        .connect()
        .await
        .unwrap();

    sqlx::raw_sql(
        "CREATE TABLE settings (key TEXT PRIMARY KEY, value TEXT NOT NULL);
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
             summary TEXT NOT NULL DEFAULT '',
             pr_url TEXT,
             cancel INTEGER NOT NULL DEFAULT 0,
             target_id TEXT NOT NULL,
             order_id TEXT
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
         CREATE TABLE attempt_events (
             run_id TEXT, attempt INTEGER, seq INTEGER, ts TEXT, source TEXT, kind TEXT,
             status TEXT, tool_name TEXT, target TEXT, summary TEXT, PRIMARY KEY(run_id,attempt,seq)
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
             coder_family TEXT,
             PRIMARY KEY(run_id, attempt)
         );
         CREATE TABLE rounds (
             id INTEGER PRIMARY KEY,
             run_id TEXT NOT NULL,
             attempt INTEGER NOT NULL,
             round INTEGER NOT NULL,
             kind TEXT NOT NULL,
             started TEXT,
             finished TEXT,
             outcome TEXT,
             detail TEXT,
             reviewer_provider TEXT
         );
         CREATE TABLE review_handles (
             round_id INTEGER PRIMARY KEY,
             session TEXT NOT NULL,
             deadline REAL NOT NULL,
             reply TEXT
         );
         CREATE TABLE test_outcomes (
             id INTEGER PRIMARY KEY,
             repository TEXT NOT NULL,
             test_name TEXT NOT NULL,
             source TEXT NOT NULL,
             outcome TEXT NOT NULL,
             head TEXT,
             branch TEXT,
             run_id TEXT,
             detail_url TEXT,
             observed_at TEXT NOT NULL
         );
         CREATE TABLE land_queue (
             id INTEGER PRIMARY KEY,
             repository TEXT NOT NULL,
             target_id TEXT NOT NULL,
             pr_number INTEGER NOT NULL,
             pr_url TEXT NOT NULL,
             branch TEXT NOT NULL,
             base_branch TEXT NOT NULL,
             queued_head TEXT NOT NULL,
             state TEXT NOT NULL,
             batch_id TEXT,
             run_id TEXT,
             queued_by TEXT NOT NULL,
             queued_at TEXT NOT NULL,
             updated_at TEXT NOT NULL
         );
         CREATE TABLE delivery_rollouts (
             source TEXT NOT NULL,
             app TEXT NOT NULL,
             target TEXT NOT NULL,
             repository TEXT NOT NULL,
             branch TEXT NOT NULL,
             environment TEXT NOT NULL,
             revision TEXT NOT NULL,
             sample_key REAL NOT NULL,
             started REAL,
             finished REAL,
             duration REAL,
             observed REAL NOT NULL
         );",
    )
    .execute(&mut conn)
    .await
    .unwrap();

    let fleet_meta = json!({
        "schema_version": 1,
        "owner": "alice",
        "host_alias": "alice-pod",
        "target_repositories": {
            "alpha": "org/alpha",
            "secret": "org/secret"
        }
    });
    sqlx::query("INSERT INTO settings (key, value) VALUES ('fleet_meta', ?)")
        .bind(fleet_meta.to_string())
        .execute(&mut conn)
        .await
        .unwrap();

    sqlx::raw_sql(
        "INSERT INTO runs (id, issue_id, identifier, title, instructions, fingerprint, stage, attempt, created, updated, summary, pr_url, cancel, target_id, order_id) VALUES
         ('a-run-1', 1, 'ALP-1', 'Ship fleet engine', 'SUPER_SECRET_PROMPT_1', 'fp1', 'merged', 1, '2026-12-12T10:00:00+00:00', '2026-12-12T11:30:00+00:00', 'PRIVATE_SUMMARY_1', 'https://github.com/org/alpha/pull/101', 0, 'alpha', 'ord-1'),
         ('a-run-2', 2, 'ALP-2', 'Active coding task', 'SUPER_SECRET_PROMPT_2', 'fp2', 'coding', 1, '2026-12-12T11:45:00+00:00', '2026-12-12T11:55:00+00:00', 'PRIVATE_SUMMARY_2', NULL, 0, 'alpha', 'ord-2'),
         ('a-secret-1', 3, 'SEC-1', 'Top secret feature', 'SUPER_SECRET_PROMPT_3', 'fp3', 'coding', 1, '2026-12-12T11:40:00+00:00', '2026-12-12T11:55:00+00:00', 'PRIVATE_SUMMARY_3', 'https://github.com/org/secret/pull/999', 0, 'secret', 'ord-3');

         INSERT INTO delivery_events (id, run_id, attempt, stage, stamp, head, pr_url) VALUES
         (1, 'a-run-1', 1, 'coding', '2026-12-12T10:00:00+00:00', 'h1', NULL),
         (2, 'a-run-1', 1, 'checking', '2026-12-12T10:10:00+00:00', 'h1', NULL),
         (3, 'a-run-1', 1, 'reviewing', '2026-12-12T10:15:00+00:00', 'h1', NULL),
         (4, 'a-run-1', 1, 'merged', '2026-12-12T10:25:00+00:00', 'h1', 'https://github.com/org/alpha/pull/101');

         INSERT INTO coding_sessions (run_id, attempt, session, base, bundle, provider, model, preferences, deadline, coder_family) VALUES
         ('a-run-1', 1, 's1', 'main', 'PRIVATE_BUNDLE_1', 'claude', 'opus-4', '{}', 0.0, 'claude'),
         ('a-run-2', 1, 's3', 'main', '', 'test', 'initial', '{}', 0.0, 'test'),
         ('a-run-2', 2, 's4', 'main', '', 'test', 'retry', '{}', 0.0, 'test'),
         ('a-secret-1', 1, 's2', 'main', 'PRIVATE_BUNDLE_SECRET', 'secret-prov', 'secret-model', '{}', 0.0, 'secret');

         INSERT INTO attempt_events VALUES
         ('a-run-1',1,1,'2026-12-12T10:14:00+00:00','verifier','stage_pass','ok','quick','lint','private'),
         ('a-run-2',1,1,'2026-12-12T11:46:00+00:00','verifier','stage_fail','fail','quick','PRIVATE_CHECK','PRIVATE_FAILURE'),
         ('a-run-2',1,2,'2026-12-12T11:47:00+00:00','verifier','stage_fail','fail','quick','PRIVATE_CHECK','second failure'),
         ('a-run-2',1,3,'2026-12-12T11:48:00+00:00','verifier','stage_fail','fail','full','PRIVATE_CHECK','other phase'),
         ('a-run-2',2,1,'2026-12-12T11:49:00+00:00','verifier','stage_pass','replayed','quick','PRIVATE_CHECK','cached'),
         ('a-run-2',2,2,'2026-12-12T11:51:00+00:00','verifier','stage_pass','ok','quick','PRIVATE_CHECK','fixed'),
         ('a-run-2',2,3,'2026-12-12T11:52:00+00:00','paseo_text','stage_pass','ok','full','PRIVATE_CHECK','ignored'),
         ('a-run-2',2,4,'2026-10-12T11:52:00+00:00','verifier','stage_pass','ok','full','PRIVATE_CHECK','outside window'),
         ('a-secret-1',1,1,'2026-12-12T11:30:00+00:00','verifier','stage_fail','fail','quick','secret','private');

         INSERT INTO rounds (id, run_id, attempt, round, kind, started, finished, outcome, detail, reviewer_provider) VALUES
         (1, 'a-run-1', 1, 1, 'review', '2026-12-12T10:15:00+00:00', '2026-12-12T10:18:00+00:00', 'rework', 'PRIVATE_ROUND_DETAIL_1', 'codex'),
         (2, 'a-run-1', 1, 2, 'review', '2026-12-12T10:20:00+00:00', '2026-12-12T10:23:00+00:00', 'pass', 'PRIVATE_ROUND_DETAIL_2', 'codex');

         INSERT INTO review_handles (round_id, session, deadline, reply) VALUES
         (1, 'rh1', 0.0, 'PRIVATE_REVIEW_REPLY_1');

         INSERT INTO test_outcomes (id, repository, test_name, source, outcome, head, branch, run_id, detail_url, observed_at) VALUES
         (1, 'org/alpha', 'tests::flaky_socket', 'ci', 'pass', 'h1', 'main', 'a-run-1', 'https://ci/1', '2026-12-12T10:05:00+00:00'),
         (2, 'org/alpha', 'tests::flaky_socket', 'ci', 'flaky', 'h1', 'main', 'a-run-1', 'https://ci/2', '2026-12-12T10:10:00+00:00'),
         (3, 'org/secret', 'tests::secret_fail', 'ci', 'fail', 'hs1', 'main', 'a-secret-1', 'https://ci/3', '2026-12-12T10:10:00+00:00'),
         (4, 'org/secret', 'tests::secret_fail', 'ci', 'fail', 'hs2', 'main', 'a-secret-1', 'https://ci/4', '2026-12-12T10:12:00+00:00');

         INSERT INTO land_queue (id, repository, target_id, pr_number, pr_url, branch, base_branch, queued_head, state, batch_id, run_id, queued_by, queued_at, updated_at) VALUES
         (1, 'org/alpha', 'alpha', 102, 'https://github.com/org/alpha/pull/102', 'feat/x', 'main', 'h2', 'verifying', 'batch-1', 'a-run-2', 'alice', '2026-12-12T11:50:00+00:00', '2026-12-12T11:56:00+00:00'),
         (2, 'org/secret', 'secret', 999, 'https://github.com/org/secret/pull/999', 'feat/s', 'main', 'hs', 'queued', NULL, 'a-secret-1', 'alice', '2026-12-12T11:50:00+00:00', '2026-12-12T11:56:00+00:00');

         INSERT INTO delivery_rollouts (source, app, target, repository, branch, environment, revision, sample_key, started, finished, duration, observed) VALUES
         ('autodeploy', 'alpha-api', 'alpha', 'org/alpha', 'main', 'production', 'rev1', 1.0, 1797070000.0, 1797070120.0, 120.0, 1797076000.0),
         ('autodeploy', 'secret-api', 'secret', 'org/secret', 'main', 'production', 'rev9', 1.0, 1797070000.0, 1797070500.0, 500.0, 1797076000.0);",
    )
    .execute(&mut conn)
    .await
    .unwrap();

    identify(&mut conn, "alice").await;
    drop(conn);
    fs::read(path).unwrap()
}

/// Simulates a developer running an older OrderUp schema:
/// - `runs` lacks `order_id`
/// - `coding_sessions` lacks `coder_family`
/// - `land_queue`, `test_outcomes`, `delivery_rollouts`, and `pr_flake_proposals` tables DO NOT EXIST
/// - only `settings['target_repositories']` exists (no `fleet_meta`)
async fn create_drifted_bob_db(path: &Path) -> Vec<u8> {
    let mut conn = SqliteConnectOptions::new()
        .filename(path)
        .create_if_missing(true)
        .journal_mode(SqliteJournalMode::Delete)
        .connect()
        .await
        .unwrap();

    sqlx::raw_sql(
        "CREATE TABLE settings (key TEXT PRIMARY KEY, value TEXT NOT NULL);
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
             summary TEXT NOT NULL DEFAULT '',
             pr_url TEXT,
             cancel INTEGER NOT NULL DEFAULT 0,
             target_id TEXT NOT NULL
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
             PRIMARY KEY(run_id, attempt)
         );",
    )
    .execute(&mut conn)
    .await
    .unwrap();

    sqlx::query("INSERT INTO settings (key, value) VALUES ('target_repositories', ?)")
        .bind(json!({ "alpha": "org/alpha" }).to_string())
        .execute(&mut conn)
        .await
        .unwrap();

    sqlx::raw_sql(
        "INSERT INTO runs (id, issue_id, identifier, title, instructions, fingerprint, stage, attempt, created, updated, summary, pr_url, cancel, target_id) VALUES
         ('b-run-1', 10, 'ALP-10', 'Bob PR in flight', 'BOB_SECRET_PROMPT', 'fpb1', 'pr_open', 1, '2026-12-12T11:00:00+00:00', '2026-12-12T11:40:00+00:00', 'BOB_PRIVATE_SUMMARY', 'https://github.com/org/alpha/pull/205', 0, 'alpha');

         INSERT INTO coding_sessions (run_id, attempt, session, base, bundle, provider, model, preferences, deadline) VALUES
         ('b-run-1', 1, 'bs1', 'main', 'BOB_PRIVATE_BUNDLE', 'codex', 'gpt-5.4', '{}', 0.0);",
    )
    .execute(&mut conn)
    .await
    .unwrap();

    identify(&mut conn, "bob").await;
    drop(conn);
    fs::read(path).unwrap()
}

fn write_ltx_file(store_root: &Path, dev_id: &str, txid: u64, bytes: &[u8]) {
    let dir = store_root.join(dev_id).join("ltx").join("0000");
    fs::create_dir_all(&dir).unwrap();
    let name = format!("{txid:016x}-{txid:016x}.ltx");
    fs::write(dir.join(name), bytes).unwrap();
}

#[tokio::test]
async fn fleet_end_to_end_schema_drift_acl_duckdb_sse_and_mcp() {
    let tmp = tempfile::tempdir().unwrap();
    let store_root = tmp.path().join("ltx-store");
    let work_dir = tmp.path().join("work");
    let src_dir = tmp.path().join("src");
    fs::create_dir_all(&src_dir).unwrap();

    let now = datetime!(2026-12-12 12:00:00 UTC);

    // Build alice (modern) and bob (older drifted schema) SQLite DBs and publish as LTX snapshots.
    let alice_db_path = src_dir.join("alice.db");
    let alice_v1 = create_modern_alice_db(&alice_db_path).await;
    let alice_ltx_1 =
        encode_sqlite_snapshot_as_ltx(&alice_v1, now.unix_timestamp() * 1000).unwrap();
    write_ltx_file(&store_root, "alice", 1, &alice_ltx_1);

    let bob_db_path = src_dir.join("bob.db");
    let bob_v1 = create_drifted_bob_db(&bob_db_path).await;
    let bob_ltx_1 = encode_sqlite_snapshot_as_ltx(&bob_v1, now.unix_timestamp() * 1000).unwrap();
    write_ltx_file(&store_root, "bob", 1, &bob_ltx_1);

    // Optional developer team/role sidecar.
    let mut developers = BTreeMap::new();
    developers.insert(
        "alice".to_owned(),
        DeveloperDimension {
            team: Some("platform".to_owned()),
            role: Some("staff".to_owned()),
        },
    );
    developers.insert(
        "bob".to_owned(),
        DeveloperDimension {
            team: Some("infra".to_owned()),
            role: Some("engineer".to_owned()),
        },
    );

    let mut cfg = EngineConfig::new(work_dir.clone());
    cfg.parquet_debounce = Duration::ZERO;
    cfg.developers = DeveloperDirectory { developers };
    let mut auth_policy = policy(vec![source("alice"), source("bob")]);
    auth_policy.sources[0]
        .target_repositories
        .insert("secret".into(), "org/secret".into());
    cfg.sources = SourceRegistry::new(&auth_policy.sources).unwrap();

    let store = Arc::new(LocalLtxStore::new(store_root.clone()));
    let engine = FleetEngine::with_fixed_now(store, cfg, now);
    let updated = engine.sync_once().await.unwrap();
    assert_eq!(updated, 2);

    let auth = FleetAuthenticator::from_policy(&auth_policy).unwrap();
    let app = router(FleetAppState::new(engine.clone(), auth));

    // 1. Unauthenticated request is rejected fail-closed (401).
    let unauth = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/api/v1/fleet/digest")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(unauth.status(), StatusCode::UNAUTHORIZED);

    // 2. Authorized caller (`org/alpha`) gets both alice + drifted bob runs, zero `org/secret`.
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/api/v1/fleet/digest?hours=24")
                .header(header::AUTHORIZATION, "Bearer tok-alpha")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let body = resp.into_body().collect().await.unwrap().to_bytes();
    let body_str = String::from_utf8(body.to_vec()).unwrap();
    let snap: FleetSnapshot = serde_json::from_str(&body_str).unwrap();

    assert_eq!(snap.digest.items.len(), 3); // a-run-1, a-run-2, b-run-1
    assert_eq!(snap.land_queue.len(), 1);
    assert_eq!(snap.land_queue[0].pr_number, 102);
    assert_eq!(snap.test_health.tests.len(), 1);
    assert_eq!(snap.test_health.tests[0].test_name, "tests::flaky_socket");
    // Alice has a second, hidden repository. Its database-wide counters are private.
    assert_eq!(snap.replicas.len(), 1);
    assert_eq!(snap.replicas[0].dev_id, "bob");
    assert_eq!(snap.replicas[0].lag_secs, Some(0));
    assert_eq!(snap.replicas[0].last_txid, Some(1));
    for forbidden in [
        "org/secret",
        "SUPER_SECRET_PROMPT",
        "PRIVATE_SUMMARY",
        "PRIVATE_BUNDLE",
        "PRIVATE_ROUND_DETAIL",
        "PRIVATE_REVIEW_REPLY",
        "BOB_SECRET_PROMPT",
        "secret_fail",
    ] {
        assert!(
            !body_str.contains(forbidden),
            "digest leaked forbidden marker `{forbidden}`"
        );
    }

    // 3. Empty allowlist sees zero runs/replicas/land_queue/tests (fail-closed).
    let empty_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/api/v1/fleet/digest")
                .header(header::AUTHORIZATION, "Bearer tok-empty")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(empty_resp.status(), StatusCode::OK);
    let empty_bytes = empty_resp.into_body().collect().await.unwrap().to_bytes();
    let empty_snap: FleetSnapshot = serde_json::from_slice(&empty_bytes).unwrap();
    assert!(empty_snap.digest.items.is_empty());
    assert!(empty_snap.land_queue.is_empty());
    assert!(empty_snap.test_health.tests.is_empty());
    assert!(empty_snap.replicas.is_empty());

    // 4. DuckDB analytics: forbidden explicit `?repo=org/secret` returns 403.
    let forbidden_analytics = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/api/v1/fleet/analytics?window=24h&repo=org/secret")
                .header(header::AUTHORIZATION, "Bearer tok-alpha")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(forbidden_analytics.status(), StatusCode::FORBIDDEN);

    // 5. DuckDB analytics accuracy across modern + drifted Parquet partitions.
    let analytics_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/api/v1/fleet/analytics?window=24h")
                .header(header::AUTHORIZATION, "Bearer tok-alpha")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(analytics_resp.status(), StatusCode::OK);
    let analytics_bytes = analytics_resp
        .into_body()
        .collect()
        .await
        .unwrap()
        .to_bytes();
    let analytics_str = String::from_utf8(analytics_bytes.to_vec()).unwrap();
    assert!(!analytics_str.contains("org/secret"));
    assert!(!analytics_str.contains("secret-model"));
    let analytics: FleetAnalytics = serde_json::from_str(&analytics_str).unwrap();

    assert!(!analytics_str.contains("PRIVATE_CHECK"));
    assert!(!analytics_str.contains("PRIVATE_FAILURE"));
    assert_eq!(analytics.recovery.len(), 3);
    let find = |name: &str| analytics.recovery.iter().find(|x| x.model == name).unwrap();
    assert_eq!(find("opus-4").first_attempt_successes, 1);
    let initial = find("initial");
    assert_eq!(
        (
            initial.first_attempts,
            initial.stage_failures,
            initial.unresolved_stages
        ),
        (1, 3, 1)
    );
    let retry = find("retry");
    assert_eq!(
        (
            retry.retries,
            retry.stage_passes,
            retry.replays,
            retry.recoveries
        ),
        (1, 1, 1, 1)
    );
    assert_eq!(retry.median_seconds_to_green, Some(300.0));
    let filtered = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/api/v1/fleet/analytics?repo=org/alpha&dev=alice&provider=test&model=retry")
                .header(header::AUTHORIZATION, "Bearer tok-alpha")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let body = filtered.into_body().collect().await.unwrap().to_bytes();
    let filtered: FleetAnalytics = serde_json::from_slice(&body).unwrap();
    assert_eq!(filtered.recovery, vec![retry.clone()]);

    assert_eq!(analytics.throughput.started, 3);
    assert_eq!(analytics.throughput.merged, 1);
    assert_eq!(analytics.throughput.pr_opened, 2);
    assert_eq!(analytics.throughput.active, 1);
    assert_eq!(analytics.by_repository.len(), 1);
    assert_eq!(analytics.by_repository[0].repository, "org/alpha");
    assert_eq!(analytics.by_repository[0].developers, 2);

    assert_eq!(analytics.by_developer.len(), 2);
    let alice_vel = analytics
        .by_developer
        .iter()
        .find(|d| d.dev_id == "alice")
        .unwrap();
    assert_eq!(alice_vel.team.as_deref(), Some("platform"));
    assert_eq!(alice_vel.role.as_deref(), Some("staff"));
    assert_eq!(alice_vel.merged, 1);
    let bob_vel = analytics
        .by_developer
        .iter()
        .find(|d| d.dev_id == "bob")
        .unwrap();
    assert_eq!(bob_vel.team.as_deref(), Some("infra"));
    assert_eq!(bob_vel.pr_opened, 1);

    // Cycle times computed from alice's delivery_events: coding=600s, checking=300s, reviewing=600s.
    let coding_ct = analytics
        .cycle_times
        .iter()
        .find(|c| c.stage == "coding")
        .expect("coding cycle time present");
    assert_eq!(coding_ct.samples, 1);
    assert!((coding_ct.p50_secs - 600.0).abs() < 1.0);

    // Model pass/rework metrics: claude/opus-4 has 1 session, 2 rounds (1 pass, 1 rework -> 0.5 / 0.5).
    let claude_m = analytics
        .models
        .iter()
        .find(|m| m.provider == "claude" && m.model == "opus-4")
        .expect("claude model metrics present");
    assert_eq!(claude_m.sessions, 1);
    assert_eq!(claude_m.review_rounds, 2);
    assert_eq!(claude_m.passed_rounds, 1);
    assert_eq!(claude_m.rework_rounds, 1);
    assert!((claude_m.pass_rate - 0.5).abs() < 0.01);
    assert!((claude_m.rework_rate - 0.5).abs() < 0.01);

    // Rollout stats: org/alpha production = 120s.
    assert_eq!(analytics.rollouts.len(), 1);
    assert_eq!(analytics.rollouts[0].repository, "org/alpha");
    assert_eq!(analytics.rollouts[0].p50_duration_secs, Some(120.0));

    // Org-wide Test Health from DuckDB Parquet: only org/alpha flaky test.
    assert_eq!(analytics.test_health.tests.len(), 1);
    assert_eq!(analytics.test_health.counts.flaky, 1);

    // 6. SSE live streaming delta test: connect to `/api/v1/fleet/stream`, then push txid=2 LTX delta.
    let sse_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/api/v1/fleet/stream")
                .header(header::AUTHORIZATION, "Bearer tok-alpha")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(sse_resp.status(), StatusCode::OK);
    let mut sse_body = sse_resp.into_body();
    let first_frame = sse_body.frame().await.unwrap().unwrap();
    let first_data = String::from_utf8(first_frame.into_data().unwrap().to_vec()).unwrap();
    assert!(first_data.contains("event: fleet"));
    assert!(first_data.contains("a-run-2"));
    assert!(!first_data.contains("org/secret"));

    // Mutate alice's SQLite DB (mark a-run-2 merged) and publish incremental LTX delta txid=2!
    {
        let mut conn = SqliteConnectOptions::new()
            .filename(&alice_db_path)
            .journal_mode(SqliteJournalMode::Delete)
            .connect()
            .await
            .unwrap();
        sqlx::query(
            "UPDATE runs SET stage = 'merged', updated = '2026-12-12T11:59:00+00:00', pr_url = 'https://github.com/org/alpha/pull/102' WHERE id = 'a-run-2'",
        )
        .execute(&mut conn)
        .await
        .unwrap();
    }
    let alice_v2 = fs::read(&alice_db_path).unwrap();
    let alice_ltx_2 =
        encode_sqlite_delta_as_ltx(&alice_v1, &alice_v2, 2, (now.unix_timestamp() + 1) * 1000)
            .unwrap();
    write_ltx_file(&store_root, "alice", 2, &alice_ltx_2);

    assert_eq!(engine.sync_once().await.unwrap(), 1);
    let second_frame = tokio::time::timeout(Duration::from_secs(2), sse_body.frame())
        .await
        .expect("SSE delta arrived promptly")
        .unwrap()
        .unwrap();
    let second_data = String::from_utf8(second_frame.into_data().unwrap().to_vec()).unwrap();
    assert!(second_data.contains("\"merged\":2"));
    assert!(!second_data.contains("org/secret"));

    // 7. MCP read-only tools: tools/list + all 5 tools + unauthorized repo rejection.
    let list_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/mcp")
                .header(header::AUTHORIZATION, "Bearer tok-alpha")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    json!({ "jsonrpc": "2.0", "id": 1, "method": "tools/list" }).to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(list_resp.status(), StatusCode::OK);
    let list_json: Value =
        serde_json::from_slice(&list_resp.into_body().collect().await.unwrap().to_bytes()).unwrap();
    let tool_names: Vec<&str> = list_json["result"]["tools"]
        .as_array()
        .unwrap()
        .iter()
        .map(|t| t["name"].as_str().unwrap())
        .collect();
    assert_eq!(
        tool_names,
        vec![
            "fleet_digest",
            "active_work",
            "company_usage",
            "test_health",
            "land_queue_status"
        ]
    );

    for (tool, args) in [
        ("fleet_digest", json!({ "hours": 24 })),
        ("active_work", json!({})),
        ("company_usage", json!({ "window": "24h" })),
        ("test_health", json!({ "query": "*flaky*" })),
        ("land_queue_status", json!({ "active_only": true })),
    ] {
        let call_resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/mcp")
                    .header(header::AUTHORIZATION, "Bearer tok-alpha")
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(
                        json!({
                            "jsonrpc": "2.0",
                            "id": 2,
                            "method": "tools/call",
                            "params": { "name": tool, "arguments": args }
                        })
                        .to_string(),
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(call_resp.status(), StatusCode::OK);
        let txt = String::from_utf8(
            call_resp
                .into_body()
                .collect()
                .await
                .unwrap()
                .to_bytes()
                .to_vec(),
        )
        .unwrap();
        assert!(!txt.contains("org/secret"), "MCP {tool} leaked org/secret");
        assert!(
            !txt.contains("SUPER_SECRET_PROMPT"),
            "MCP {tool} leaked prompt"
        );
        let parsed: Value = serde_json::from_str(&txt).unwrap();
        assert!(
            parsed["error"].is_null(),
            "MCP {tool} returned error: {parsed}"
        );
        if tool == "company_usage" {
            assert_eq!(
                parsed["result"]["structuredContent"]["recovery"],
                json!(analytics.recovery)
            );
        }
    }

    // MCP rejects unauthorized repository filter fail-closed.
    let denied_mcp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/mcp")
                .header(header::AUTHORIZATION, "Bearer tok-alpha")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    json!({
                        "jsonrpc": "2.0",
                        "id": 99,
                        "method": "tools/call",
                        "params": {
                            "name": "company_usage",
                            "arguments": { "repository": "org/secret" }
                        }
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    let denied_json: Value =
        serde_json::from_slice(&denied_mcp.into_body().collect().await.unwrap().to_bytes())
            .unwrap();
    assert_eq!(denied_json["error"]["code"], -32003);

    // 8. Readiness & Prometheus metrics endpoints.
    let ready_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/ready")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(ready_resp.status(), StatusCode::OK);

    for (credential, expected) in [
        (None, StatusCode::UNAUTHORIZED),
        (Some("Bearer tok-alpha"), StatusCode::FORBIDDEN),
    ] {
        let mut request = Request::builder().uri("/metrics");
        if let Some(header) = credential {
            request = request.header(header::AUTHORIZATION, header);
        }
        let denied = app
            .clone()
            .oneshot(request.body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(denied.status(), expected);
        let text = String::from_utf8(
            denied
                .into_body()
                .collect()
                .await
                .unwrap()
                .to_bytes()
                .to_vec(),
        )
        .unwrap();
        assert!(!text.contains("order_up_fleet") && !text.contains("alice"));
    }
    let metrics_resp = app
        .oneshot(
            Request::builder()
                .uri("/metrics")
                .header(header::AUTHORIZATION, "Bearer tok-metrics")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(metrics_resp.status(), StatusCode::OK);
    let metrics_text = String::from_utf8(
        metrics_resp
            .into_body()
            .collect()
            .await
            .unwrap()
            .to_bytes()
            .to_vec(),
    )
    .unwrap();
    assert!(metrics_text.contains("order_up_fleet_ltx_applied_total 3"));
    assert!(metrics_text.contains("order_up_fleet_replica_lag_seconds{dev=\"alice\"}"));
}

const EVALS_AND_LESSONS_DDL: &str = "
CREATE TABLE settings (key TEXT PRIMARY KEY, value TEXT NOT NULL);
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
    summary TEXT NOT NULL DEFAULT '',
    pr_url TEXT,
    cancel INTEGER NOT NULL DEFAULT 0,
    target_id TEXT NOT NULL,
    order_id TEXT
);
CREATE TABLE eval_runs (
    id TEXT PRIMARY KEY,
    kind TEXT NOT NULL,
    suite_slug TEXT NOT NULL,
    title TEXT NOT NULL,
    status TEXT NOT NULL,
    trigger_source TEXT NOT NULL DEFAULT 'cli',
    baseline_provider TEXT,
    baseline_model TEXT,
    challenger_provider TEXT,
    challenger_model TEXT,
    target_id TEXT,
    repository TEXT,
    repeats INTEGER NOT NULL DEFAULT 1,
    total_trials INTEGER NOT NULL DEFAULT 0,
    passed_trials INTEGER NOT NULL DEFAULT 0,
    failed_trials INTEGER NOT NULL DEFAULT 0,
    error_trials INTEGER NOT NULL DEFAULT 0,
    false_holds INTEGER NOT NULL DEFAULT 0,
    defects_passed INTEGER NOT NULL DEFAULT 0,
    blocker_misses INTEGER NOT NULL DEFAULT 0,
    total_elapsed_ms INTEGER NOT NULL DEFAULT 0,
    total_tokens INTEGER NOT NULL DEFAULT 0,
    summary_json TEXT NOT NULL DEFAULT '{}',
    error_message TEXT,
    created_at TEXT NOT NULL,
    finished_at TEXT
);
CREATE TABLE eval_trials (
    id TEXT PRIMARY KEY,
    eval_run_id TEXT NOT NULL,
    case_id TEXT NOT NULL,
    profile_id TEXT NOT NULL,
    provider TEXT NOT NULL,
    model TEXT NOT NULL,
    topology TEXT,
    repeat_index INTEGER NOT NULL DEFAULT 1,
    outcome TEXT NOT NULL,
    passed INTEGER NOT NULL DEFAULT 0,
    false_hold INTEGER NOT NULL DEFAULT 0,
    defect_passed INTEGER NOT NULL DEFAULT 0,
    expected_location_missed INTEGER,
    elapsed_ms INTEGER NOT NULL DEFAULT 0,
    input_tokens INTEGER NOT NULL DEFAULT 0,
    output_tokens INTEGER NOT NULL DEFAULT 0,
    total_tokens INTEGER NOT NULL DEFAULT 0,
    advisor_calls INTEGER NOT NULL DEFAULT 0,
    advisor_rescued INTEGER NOT NULL DEFAULT 0,
    detail_json TEXT NOT NULL DEFAULT '{}',
    created_at TEXT NOT NULL
);
CREATE TABLE work_lessons (
    id TEXT PRIMARY KEY,
    target_id TEXT NOT NULL,
    run_id TEXT,
    attempt INTEGER,
    issue_ref TEXT,
    pr_url TEXT,
    source_kind TEXT NOT NULL,
    explicitness TEXT NOT NULL,
    scope TEXT NOT NULL,
    rule_ref TEXT,
    repeat_violation INTEGER NOT NULL DEFAULT 0,
    deterministic_check_candidate INTEGER NOT NULL DEFAULT 0,
    summary TEXT NOT NULL,
    file_path TEXT,
    created_at TEXT NOT NULL,
    consolidated_at TEXT
);";

async fn create_alice_evals_db(path: &Path) -> Vec<u8> {
    let mut conn = SqliteConnectOptions::new()
        .filename(path)
        .create_if_missing(true)
        .journal_mode(SqliteJournalMode::Delete)
        .connect()
        .await
        .unwrap();

    sqlx::raw_sql(EVALS_AND_LESSONS_DDL)
        .execute(&mut conn)
        .await
        .unwrap();

    let fleet_meta = json!({
        "schema_version": 1,
        "owner": "alice",
        "host_alias": "alice-pod",
        "target_repositories": {
            "alpha": "org/alpha",
            "secret": "org/secret"
        }
    });
    sqlx::query("INSERT INTO settings (key, value) VALUES ('fleet_meta', ?)")
        .bind(fleet_meta.to_string())
        .execute(&mut conn)
        .await
        .unwrap();

    sqlx::raw_sql(
        "INSERT INTO eval_runs (
            id, kind, suite_slug, title, status, trigger_source,
            baseline_provider, baseline_model, challenger_provider, challenger_model,
            target_id, repository, repeats, total_trials, passed_trials, failed_trials,
            error_trials, false_holds, defects_passed, blocker_misses,
            total_elapsed_ms, total_tokens, summary_json, error_message, created_at, finished_at
         ) VALUES
         -- Synthetic repo-agnostic review_eval (visible to full-source readers)
         ('ev-alice-rev-1', 'review_eval', 'reviewer-eval-v1', 'claude/opus-4 vs codex/gpt-5.4', 'completed', 'ui',
          'claude', 'opus-4', 'codex', 'gpt-5.4', NULL, NULL, 1, 8, 6, 2, 0, 1, 1, 1, 12000, 0,
          '{\"secret\":\"SECRET_SUMMARY_JSON\"}', 'SECRET_ERROR_MSG',
          '2026-12-12T10:00:00+00:00', '2026-12-12T10:02:00+00:00'),
         -- Running synthetic review_eval (counted in eval_summary.running_runs, excluded from completed scorecard)
         ('ev-alice-rev-running', 'review_eval', 'reviewer-eval-v1', 'In-progress review eval', 'running', 'cli',
          'claude', 'opus-4', 'gemini', 'gemini-3-pro', NULL, NULL, 1, 0, 0, 0, 0, 0, 0, 0, 0, 0,
          '{}', NULL, '2026-12-12T11:55:00+00:00', NULL),
         -- Authorized benchmark resolved via target_id -> target_repositories['alpha'] = 'org/alpha'
         ('ev-alice-bench-alpha', 'benchmark', 'core-bench-v1', 'Alpha benchmark (2 profiles)', 'completed', 'cli',
          'claude', 'sonnet-4', 'claude', 'sonnet-4', 'alpha', NULL, 1, 4, 3, 1, 0, 0, 0, 0, 40000, 2500,
          '{}', NULL, '2026-12-12T11:00:00+00:00', '2026-12-12T11:05:00+00:00'),
         -- Unauthorized benchmark on org/secret (MUST NEVER LEAK)
         ('ev-alice-bench-secret', 'benchmark', 'secret-bench-v1', 'Secret benchmark', 'completed', 'cli',
          'secret-bench-prov', 'secret-bench-model', NULL, NULL, 'secret', 'org/secret', 1, 2, 2, 0, 0, 0, 0, 0, 10000, 900,
          '{}', NULL, '2026-12-12T11:10:00+00:00', '2026-12-12T11:11:00+00:00'),
         -- Unmapped benchmark with repository IS NULL (MUST BE DENIED fail-closed)
         ('ev-alice-bench-null', 'benchmark', 'unmapped-bench', 'Unmapped benchmark', 'completed', 'cli',
          'unmapped-prov', 'unmapped-model', NULL, NULL, 'unmapped', NULL, 1, 1, 1, 0, 0, 0, 0, 0, 1000, 100,
          '{}', NULL, '2026-12-12T11:12:00+00:00', '2026-12-12T11:13:00+00:00'),
         -- Unmapped target-scoped review_eval (MUST BE DENIED fail-closed)
         ('ev-alice-rev-unmapped-target', 'review_eval', 'reviewer-eval-v1', 'Unmapped target rev', 'completed', 'cli',
          'unmapped-rev-prov', 'unmapped-rev-model', NULL, NULL, 'unmapped-secret', NULL, 1, 1, 1, 0, 0, 0, 0, 0, 500, 0,
          '{}', NULL, '2026-12-12T11:14:00+00:00', '2026-12-12T11:15:00+00:00'),
         -- Repo-scoped review_eval on org/secret (MUST BE DENIED fail-closed)
         ('ev-alice-rev-secret', 'review_eval', 'reviewer-eval-v1', 'Secret repo rev', 'completed', 'cli',
          'secret-rev-prov', 'secret-rev-model', NULL, NULL, 'secret', 'org/secret', 1, 1, 1, 0, 0, 0, 0, 0, 500, 0,
          '{}', NULL, '2026-12-12T11:16:00+00:00', '2026-12-12T11:17:00+00:00');

         INSERT INTO eval_trials (
            id, eval_run_id, case_id, profile_id, provider, model, topology, repeat_index,
            outcome, passed, false_hold, defect_passed, expected_location_missed,
            elapsed_ms, input_tokens, output_tokens, total_tokens,
            advisor_calls, advisor_rescued, detail_json, created_at
         ) VALUES
         -- Alice synthetic review_eval: claude/opus-4 (2 clean pass, 2 defect caught)
         ('t-a1', 'ev-alice-rev-1', 'clean-1', 'baseline', 'claude', 'opus-4', NULL, 1, 'pass', 1, 0, 0, NULL, 1000, 0, 0, 0, 0, 0, '{\"raw\":\"SECRET_TRIAL_DETAIL\"}', '2026-12-12T10:00:10+00:00'),
         ('t-a2', 'ev-alice-rev-1', 'clean-2', 'baseline', 'claude', 'opus-4', NULL, 1, 'pass', 1, 0, 0, NULL, 1200, 0, 0, 0, 0, 0, '{}', '2026-12-12T10:00:20+00:00'),
         ('t-a3', 'ev-alice-rev-1', 'defect-1', 'baseline', 'claude', 'opus-4', NULL, 1, 'pass', 1, 0, 0, 0, 1400, 0, 0, 0, 0, 0, '{}', '2026-12-12T10:00:30+00:00'),
         ('t-a4', 'ev-alice-rev-1', 'defect-2', 'baseline', 'claude', 'opus-4', NULL, 1, 'pass', 1, 0, 0, 0, 1600, 0, 0, 0, 0, 0, '{}', '2026-12-12T10:00:40+00:00'),
         -- Alice synthetic review_eval: codex/gpt-5.4 (1 clean pass, 1 false_hold, 1 defect caught w/ loc miss, 1 defect_passed)
         ('t-a5', 'ev-alice-rev-1', 'clean-1', 'challenger', 'codex', 'gpt-5.4', NULL, 1, 'pass', 1, 0, 0, NULL, 1500, 0, 0, 0, 0, 0, '{}', '2026-12-12T10:00:50+00:00'),
         ('t-a6', 'ev-alice-rev-1', 'clean-2', 'challenger', 'codex', 'gpt-5.4', NULL, 1, 'false_hold', 0, 1, 0, NULL, 1700, 0, 0, 0, 0, 0, '{}', '2026-12-12T10:01:00+00:00'),
         ('t-a7', 'ev-alice-rev-1', 'defect-1', 'challenger', 'codex', 'gpt-5.4', NULL, 1, 'location_missed', 0, 0, 0, 1, 1800, 0, 0, 0, 0, 0, '{}', '2026-12-12T10:01:10+00:00'),
         ('t-a8', 'ev-alice-rev-1', 'defect-2', 'challenger', 'codex', 'gpt-5.4', NULL, 1, 'defect_passed', 0, 0, 1, 0, 1800, 0, 0, 0, 0, 0, '{}', '2026-12-12T10:01:20+00:00'),
         -- Alice alpha benchmark: single (1/2) and coder_advisor (2/2, 2 advisor calls, 1 rescued)
         ('t-b1', 'ev-alice-bench-alpha', 'task-1', 'single-sonnet', 'claude', 'sonnet-4', 'single', 1, 'verified_and_passed', 1, 0, 0, NULL, 8000, 300, 200, 500, 0, 0, '{}', '2026-12-12T11:01:00+00:00'),
         ('t-b2', 'ev-alice-bench-alpha', 'task-2', 'single-sonnet', 'claude', 'sonnet-4', 'single', 1, 'verify_failed', 0, 0, 0, NULL, 12000, 300, 200, 500, 0, 0, '{}', '2026-12-12T11:02:00+00:00'),
         ('t-b3', 'ev-alice-bench-alpha', 'task-1', 'adv-sonnet', 'claude', 'sonnet-4', 'coder_advisor', 1, 'verified_and_passed', 1, 0, 0, NULL, 9000, 400, 300, 700, 1, 0, '{}', '2026-12-12T11:03:00+00:00'),
         ('t-b4', 'ev-alice-bench-alpha', 'task-2', 'adv-sonnet', 'claude', 'sonnet-4', 'coder_advisor', 1, 'verified_and_passed', 1, 0, 0, NULL, 11000, 500, 300, 800, 1, 1, '{}', '2026-12-12T11:04:00+00:00'),
         -- Unauthorized / unmapped trials (MUST NEVER ENTER model_evals)
         ('t-s1', 'ev-alice-bench-secret', 'secret-task', 'p1', 'secret-bench-prov', 'secret-bench-model', 'single', 1, 'verified_and_passed', 1, 0, 0, NULL, 5000, 0, 0, 900, 0, 0, '{}', '2026-12-12T11:10:30+00:00'),
         ('t-u1', 'ev-alice-bench-null', 'u-task', 'p1', 'unmapped-prov', 'unmapped-model', 'single', 1, 'verified_and_passed', 1, 0, 0, NULL, 1000, 0, 0, 100, 0, 0, '{}', '2026-12-12T11:12:30+00:00'),
         ('t-u2', 'ev-alice-rev-unmapped-target', 'clean-1', 'baseline', 'unmapped-rev-prov', 'unmapped-rev-model', NULL, 1, 'pass', 1, 0, 0, NULL, 500, 0, 0, 0, 0, 0, '{}', '2026-12-12T11:14:30+00:00'),
         ('t-s2', 'ev-alice-rev-secret', 'clean-1', 'baseline', 'secret-rev-prov', 'secret-rev-model', NULL, 1, 'pass', 1, 0, 0, NULL, 500, 0, 0, 0, 0, 0, '{}', '2026-12-12T11:16:30+00:00');

         INSERT INTO work_lessons (
            id, target_id, run_id, attempt, issue_ref, pr_url, source_kind, explicitness,
            scope, rule_ref, repeat_violation, deterministic_check_candidate, summary,
            file_path, created_at, consolidated_at
         ) VALUES
         -- Authorized org/alpha lessons
         ('wl-a1', 'alpha', NULL, 1, 'ALP-1', NULL, 'review_finding', 'observed', 'repo', 'AGENTS.md#cargo-fmt', 1, 1, 'SECRET_LESSON_SUMMARY_ALPHA_1', 'src/lib.rs', '2026-12-12T09:00:00+00:00', NULL),
         ('wl-a2', 'alpha', NULL, 1, 'ALP-2', NULL, 'review_finding', 'instructed', 'area', 'AGENTS.md#cargo-fmt', 1, 0, 'SECRET_LESSON_SUMMARY_ALPHA_2', 'src/lib.rs', '2026-12-12T09:30:00+00:00', '2026-12-12T10:00:00+00:00'),
         ('wl-a3', 'alpha', NULL, 1, 'ALP-3', NULL, 'owner_decision', 'stated', 'owner_profile', 'PERSONAL#terse', 1, 0, 'SECRET_PERSONAL_SUMMARY', NULL, '2026-12-12T09:45:00+00:00', NULL),
         ('wl-a4', 'alpha', NULL, 1, 'ALP-4', NULL, 'gate_retry', 'observed', 'repo', NULL, 0, 0, 'SECRET_GATE_SUMMARY', NULL, '2026-12-12T10:15:00+00:00', NULL),
         -- Unauthorized org/secret lesson (MUST NEVER LEAK)
         ('wl-s1', 'secret', NULL, 1, 'SEC-1', NULL, 'review_finding', 'instructed', 'repo', 'SECRET_RULE#do-not-leak', 1, 1, 'SECRET_LESSON_SUMMARY_SECRET', 'secret.rs', '2026-12-12T10:20:00+00:00', NULL),
         -- Unmapped lesson with repository = NULL (MUST BE DENIED fail-closed)
         ('wl-u1', 'unmapped', NULL, 1, 'UNK-1', NULL, 'review_finding', 'observed', 'repo', 'UNMAPPED_RULE#hidden', 1, 1, 'SECRET_UNMAPPED_SUMMARY', NULL, '2026-12-12T10:25:00+00:00', NULL);",
    )
    .execute(&mut conn)
    .await
    .unwrap();

    identify(&mut conn, "alice").await;
    drop(conn);
    fs::read(path).unwrap()
}

async fn create_carol_evals_db(path: &Path) -> Vec<u8> {
    let mut conn = SqliteConnectOptions::new()
        .filename(path)
        .create_if_missing(true)
        .journal_mode(SqliteJournalMode::Delete)
        .connect()
        .await
        .unwrap();

    sqlx::raw_sql(EVALS_AND_LESSONS_DDL)
        .execute(&mut conn)
        .await
        .unwrap();

    let fleet_meta = json!({
        "schema_version": 1,
        "owner": "carol",
        "host_alias": "carol-pod",
        "target_repositories": {}
    });
    sqlx::query("INSERT INTO settings (key, value) VALUES ('fleet_meta', ?)")
        .bind(fleet_meta.to_string())
        .execute(&mut conn)
        .await
        .unwrap();

    sqlx::raw_sql(
        "INSERT INTO eval_runs (
            id, kind, suite_slug, title, status, trigger_source,
            baseline_provider, baseline_model, challenger_provider, challenger_model,
            target_id, repository, repeats, total_trials, passed_trials, failed_trials,
            error_trials, false_holds, defects_passed, blocker_misses,
            total_elapsed_ms, total_tokens, summary_json, error_message, created_at, finished_at
         ) VALUES
         ('ev-carol-rev-1', 'review_eval', 'reviewer-eval-v1', 'Carol claude/opus-4 eval', 'completed', 'cli',
          'claude', 'opus-4', NULL, NULL, NULL, NULL, 1, 2, 2, 0, 0, 0, 0, 0, 2600, 0,
          '{}', NULL, '2026-12-12T11:30:00+00:00', '2026-12-12T11:31:00+00:00');

         INSERT INTO eval_trials (
            id, eval_run_id, case_id, profile_id, provider, model, topology, repeat_index,
            outcome, passed, false_hold, defect_passed, expected_location_missed,
            elapsed_ms, input_tokens, output_tokens, total_tokens,
            advisor_calls, advisor_rescued, detail_json, created_at
         ) VALUES
         ('t-c1', 'ev-carol-rev-1', 'clean-1', 'baseline', 'claude', 'opus-4', NULL, 1, 'pass', 1, 0, 0, NULL, 1200, 0, 0, 0, 0, 0, '{}', '2026-12-12T11:30:10+00:00'),
         ('t-c2', 'ev-carol-rev-1', 'defect-1', 'baseline', 'claude', 'opus-4', NULL, 1, 'pass', 1, 0, 0, 0, 1400, 0, 0, 0, 0, 0, '{}', '2026-12-12T11:30:20+00:00');

         -- Lesson with a trusted target binding matching its pr_url (pr_url itself is never persisted to Parquet)
         INSERT INTO work_lessons (
            id, target_id, run_id, attempt, issue_ref, pr_url, source_kind, explicitness,
            scope, rule_ref, repeat_violation, deterministic_check_candidate, summary,
            file_path, created_at, consolidated_at
         ) VALUES
         ('wl-c1', 'local-alias', NULL, 1, 'ALP-99', 'https://github.com/org/alpha/pull/55', 'review_finding', 'observed', 'repo', 'AGENTS.md#cargo-fmt', 1, 1, 'CAROL_SECRET_LESSON_TEXT', 'src/main.rs', '2026-12-12T11:35:00+00:00', NULL);",
    )
    .execute(&mut conn)
    .await
    .unwrap();

    identify(&mut conn, "carol").await;
    drop(conn);
    fs::read(path).unwrap()
}

#[tokio::test]
async fn fleet_evals_model_scorecards_and_lessons_enforce_fail_closed_acl() {
    let tmp = tempfile::tempdir().unwrap();
    let store_root = tmp.path().join("ltx-store");
    let work_dir = tmp.path().join("work");
    let src_dir = tmp.path().join("src");
    fs::create_dir_all(&src_dir).unwrap();

    let now = datetime!(2026-12-12 12:00:00 UTC);

    let alice_bytes = create_alice_evals_db(&src_dir.join("alice.db")).await;
    write_ltx_file(
        &store_root,
        "alice",
        1,
        &encode_sqlite_snapshot_as_ltx(&alice_bytes, now.unix_timestamp() * 1000).unwrap(),
    );

    let carol_bytes = create_carol_evals_db(&src_dir.join("carol.db")).await;
    write_ltx_file(
        &store_root,
        "carol",
        1,
        &encode_sqlite_snapshot_as_ltx(&carol_bytes, now.unix_timestamp() * 1000).unwrap(),
    );

    // Bob runs a pre-migration schema with no eval_runs, eval_trials, or work_lessons tables.
    let bob_bytes = create_drifted_bob_db(&src_dir.join("bob.db")).await;
    write_ltx_file(
        &store_root,
        "bob",
        1,
        &encode_sqlite_snapshot_as_ltx(&bob_bytes, now.unix_timestamp() * 1000).unwrap(),
    );

    let mut cfg = EngineConfig::new(work_dir.clone());
    let auth_policy = policy(vec![source("alice"), source("bob"), source("carol")]);
    cfg.sources = SourceRegistry::new(&auth_policy.sources).unwrap();
    cfg.parquet_debounce = Duration::ZERO;
    let store = Arc::new(LocalLtxStore::new(store_root));
    let engine = FleetEngine::with_fixed_now(store, cfg, now);
    assert_eq!(engine.sync_once().await.unwrap(), 3);

    // Verify Hive-partitioned Parquet tables were projected for eval_runs, eval_trials, work_lessons.
    for table in ["eval_runs", "eval_trials", "work_lessons"] {
        assert!(
            work_dir
                .join("warehouse")
                .join(table)
                .join("dev=alice")
                .join("data.parquet")
                .is_file(),
            "missing Parquet partition for {table}/dev=alice"
        );
    }

    let auth = FleetAuthenticator::from_policy(&auth_policy).unwrap();
    let app = router(FleetAppState::new(engine.clone(), auth));

    // 1. Authorized caller (`org/alpha`) gets cross-host evals + lessons via both /analytics and /evals.
    let mut payloads = Vec::new();
    for uri in [
        "/api/v1/fleet/analytics?window=7d",
        "/api/v1/fleet/evals?window=7d",
    ] {
        let resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri(uri)
                    .header(header::AUTHORIZATION, "Bearer tok-alpha")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK, "uri={uri}");
        let bytes = resp.into_body().collect().await.unwrap().to_bytes();
        let text = String::from_utf8(bytes.to_vec()).unwrap();
        for forbidden in [
            "org/secret",
            "secret-bench-prov",
            "secret-bench-model",
            "secret-rev-prov",
            "secret-rev-model",
            "unmapped-prov",
            "unmapped-model",
            "unmapped-rev-prov",
            "SECRET_SUMMARY_JSON",
            "SECRET_ERROR_MSG",
            "SECRET_TRIAL_DETAIL",
            "SECRET_LESSON_SUMMARY",
            "CAROL_SECRET_LESSON_TEXT",
            "SECRET_PERSONAL_SUMMARY",
            "SECRET_RULE",
            "UNMAPPED_RULE",
            "PERSONAL#terse",
            "github.com/org/alpha/pull/55",
        ] {
            assert!(
                !text.contains(forbidden),
                "response for {uri} leaked forbidden marker `{forbidden}`"
            );
        }
        let parsed: FleetAnalytics = serde_json::from_str(&text).unwrap();
        payloads.push(parsed);
    }
    assert_eq!(payloads[0], payloads[1]);
    let analytics = &payloads[0];

    // Eval summary across alice + carol (excludes org/secret + unmapped runs)
    assert_eq!(analytics.eval_summary.total_runs, 4);
    assert_eq!(analytics.eval_summary.review_eval_runs, 3);
    assert_eq!(analytics.eval_summary.benchmark_runs, 1);
    assert_eq!(analytics.eval_summary.completed_runs, 3);
    assert_eq!(analytics.eval_summary.failed_runs, 0);
    assert_eq!(analytics.eval_summary.running_runs, 1);
    assert_eq!(analytics.eval_summary.total_trials, 14); // 8 + 0 + 4 + 2
    assert_eq!(analytics.eval_summary.developers, 2);

    // Cross-host model scorecard
    assert_eq!(analytics.model_evals.len(), 4);
    let opus = analytics
        .model_evals
        .iter()
        .find(|m| m.provider == "claude" && m.model == "opus-4" && m.topology.is_none())
        .expect("claude/opus-4 review eval scorecard present");
    assert_eq!(opus.developers, 2); // alice + carol
    assert_eq!(opus.eval_runs, 2);
    assert_eq!(opus.review_eval_trials, 6);
    assert_eq!(opus.review_clean_trials, 3);
    assert_eq!(opus.review_defect_trials, 3);
    assert_eq!(opus.false_holds, 0);
    assert_eq!(opus.defects_passed, 0);
    assert_eq!(opus.false_hold_rate, Some(0.0));
    assert_eq!(opus.defect_catch_rate, Some(1.0));

    let gpt = analytics
        .model_evals
        .iter()
        .find(|m| m.provider == "codex" && m.model == "gpt-5.4")
        .expect("codex/gpt-5.4 review eval scorecard present");
    assert_eq!(gpt.developers, 1);
    assert_eq!(gpt.review_eval_trials, 4);
    assert_eq!(gpt.false_holds, 1);
    assert_eq!(gpt.defects_passed, 1);
    assert_eq!(gpt.location_misses, 1);
    assert_eq!(gpt.false_hold_rate, Some(0.5));
    assert_eq!(gpt.defect_catch_rate, Some(0.5));

    let sonnet_single = analytics
        .model_evals
        .iter()
        .find(|m| {
            m.provider == "claude"
                && m.model == "sonnet-4"
                && m.topology.as_deref() == Some("single")
        })
        .expect("sonnet single benchmark row");
    assert_eq!(sonnet_single.benchmark_trials, 2);
    assert_eq!(sonnet_single.benchmark_passed, 1);
    assert_eq!(sonnet_single.benchmark_pass_rate, Some(0.5));
    assert_eq!(sonnet_single.total_tokens, 1000);

    let sonnet_adv = analytics
        .model_evals
        .iter()
        .find(|m| {
            m.provider == "claude"
                && m.model == "sonnet-4"
                && m.topology.as_deref() == Some("coder_advisor")
        })
        .expect("sonnet coder_advisor benchmark row");
    assert_eq!(sonnet_adv.benchmark_trials, 2);
    assert_eq!(sonnet_adv.benchmark_passed, 2);
    assert_eq!(sonnet_adv.benchmark_pass_rate, Some(1.0));
    assert_eq!(sonnet_adv.advisor_calls, 2);
    assert_eq!(sonnet_adv.advisor_rescued, 1);
    assert_eq!(sonnet_adv.total_tokens, 1500);

    // Recent eval runs properly attributed by dev
    assert_eq!(analytics.recent_eval_runs.len(), 4);
    assert!(analytics
        .recent_eval_runs
        .iter()
        .any(|r| r.dev_id == "carol" && r.id == "ev-carol-rev-1" && r.repository.is_none()));
    assert!(analytics
        .recent_eval_runs
        .iter()
        .any(|r| r.dev_id == "alice"
            && r.id == "ev-alice-bench-alpha"
            && r.repository.as_deref() == Some("org/alpha")));

    // Self-correction / work lessons rollups across alice + carol on org/alpha
    assert_eq!(analytics.lessons_summary.total_lessons, 5);
    assert_eq!(analytics.lessons_summary.unconsolidated_lessons, 4);
    assert_eq!(analytics.lessons_summary.consolidated_lessons, 1);
    assert_eq!(analytics.lessons_summary.review_findings, 3);
    assert_eq!(analytics.lessons_summary.repeat_violations, 4);
    assert_eq!(analytics.lessons_summary.review_repeat_violations, 3);
    assert_eq!(analytics.lessons_summary.deterministic_check_candidates, 2);
    assert_eq!(analytics.lessons_summary.developers, 2);
    assert_eq!(analytics.lessons_summary.repositories, 1);
    assert!((analytics.lessons_summary.repeat_rate - 0.8).abs() < 0.01);
    assert!((analytics.lessons_summary.review_repeat_rate - 1.0).abs() < 0.01);

    assert_eq!(analytics.top_repeat_rules.len(), 1);
    assert_eq!(analytics.top_repeat_rules[0].repository, "org/alpha");
    assert_eq!(
        analytics.top_repeat_rules[0].rule_ref,
        "AGENTS.md#cargo-fmt"
    );
    assert_eq!(analytics.top_repeat_rules[0].count, 3);
    assert_eq!(analytics.top_repeat_rules[0].unconsolidated_count, 2);
    assert_eq!(analytics.top_repeat_rules[0].deterministic_candidates, 2);
    assert_eq!(analytics.top_repeat_rules[0].developers, 2);

    // 2. Explicit repo filter (?repo=org/alpha) narrows to repo-scoped evals only (excludes repo-agnostic synthetic review_eval).
    let repo_scoped_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/api/v1/fleet/evals?window=7d&repo=org/alpha")
                .header(header::AUTHORIZATION, "Bearer tok-alpha")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(repo_scoped_resp.status(), StatusCode::OK);
    let repo_scoped: FleetAnalytics = serde_json::from_slice(
        &repo_scoped_resp
            .into_body()
            .collect()
            .await
            .unwrap()
            .to_bytes(),
    )
    .unwrap();
    assert_eq!(repo_scoped.eval_summary.total_runs, 1);
    assert_eq!(repo_scoped.eval_summary.benchmark_runs, 1);
    assert_eq!(repo_scoped.eval_summary.review_eval_runs, 0);
    assert_eq!(repo_scoped.lessons_summary.total_lessons, 5);

    // 3. Developer filter (?dev=carol) isolates carol's evals and lessons.
    let dev_scoped_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/api/v1/fleet/analytics?window=7d&dev=carol")
                .header(header::AUTHORIZATION, "Bearer tok-alpha")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(dev_scoped_resp.status(), StatusCode::OK);
    let dev_scoped: FleetAnalytics = serde_json::from_slice(
        &dev_scoped_resp
            .into_body()
            .collect()
            .await
            .unwrap()
            .to_bytes(),
    )
    .unwrap();
    assert_eq!(dev_scoped.eval_summary.total_runs, 1);
    assert_eq!(dev_scoped.eval_summary.developers, 1);
    assert_eq!(dev_scoped.lessons_summary.total_lessons, 1);
    assert_eq!(dev_scoped.top_repeat_rules.len(), 1);
    assert_eq!(dev_scoped.top_repeat_rules[0].count, 1);

    // 4. Empty allowlist is strictly fail-closed: ZERO evals (even synthetic review_eval) and ZERO lessons.
    let empty_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/api/v1/fleet/evals?window=7d")
                .header(header::AUTHORIZATION, "Bearer tok-empty")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(empty_resp.status(), StatusCode::OK);
    let empty_analytics: FleetAnalytics =
        serde_json::from_slice(&empty_resp.into_body().collect().await.unwrap().to_bytes())
            .unwrap();
    assert_eq!(empty_analytics.eval_summary.total_runs, 0);
    assert!(empty_analytics.model_evals.is_empty());
    assert!(empty_analytics.recent_eval_runs.is_empty());
    assert_eq!(empty_analytics.lessons_summary.total_lessons, 0);
    assert!(empty_analytics.top_repeat_rules.is_empty());

    // 5. Explicit unauthorized repo filter on /api/v1/fleet/evals returns 403 FORBIDDEN.
    let denied_resp = app
        .oneshot(
            Request::builder()
                .uri("/api/v1/fleet/evals?window=7d&repo=org/secret")
                .header(header::AUTHORIZATION, "Bearer tok-alpha")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(denied_resp.status(), StatusCode::FORBIDDEN);

    // 6. Verify on-disk Parquet contents directly: personal owner_profile rule_ref
    //    (`PERSONAL#terse`) must NEVER be persisted in warehouse Parquet.
    let alice_lessons_parquet = work_dir
        .join("warehouse")
        .join("work_lessons")
        .join("dev=alice")
        .join("data.parquet");
    let check_conn = duckdb::Connection::open_in_memory().unwrap();
    let parquet_path = alice_lessons_parquet.to_string_lossy().replace('\'', "''");
    let leaked_personal: i64 = check_conn
        .query_row(
            &format!(
                "SELECT COUNT(*)::BIGINT FROM read_parquet('{parquet_path}') \
                 WHERE scope = 'owner_profile' AND rule_ref IS NOT NULL"
            ),
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(
        leaked_personal, 0,
        "personal owner_profile rule_ref must be cleared before writing warehouse Parquet"
    );
    let leaked_marker: i64 = check_conn
        .query_row(
            &format!(
                "SELECT COUNT(*)::BIGINT FROM read_parquet('{parquet_path}') \
                 WHERE rule_ref = 'PERSONAL#terse'"
            ),
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(
        leaked_marker, 0,
        "PERSONAL#terse must not exist in work_lessons Parquet"
    );
}

#[tokio::test]
async fn recovery_keeps_colliding_runs_separate_and_reprojection_is_idempotent() {
    use order_up_core::digest::FleetAnalyticsWindow;
    use order_up_fleet::{replica::extract_replica, warehouse::FleetWarehouse};

    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("modern.db");
    create_modern_alice_db(&path).await;
    let mut alice = extract_replica(&source("alice"), &path).await.unwrap();
    assert!(!format!("{:?}", alice.verifier_events).contains("PRIVATE"));
    let mut bob = alice.clone();
    bob.dev_id = "bob".into();
    // Same identifiers, but only Alice fails and only Bob passes.
    alice.verifier_events.retain(|e| e.outcome == "fail");
    bob.verifier_events.retain(|e| e.outcome == "pass");
    let warehouse = FleetWarehouse::new(tmp.path().join("parquet"), DeveloperDirectory::default());
    for replica in [&alice, &bob, &alice] {
        warehouse.project_replica(replica).unwrap();
    }
    use order_up_fleet::warehouse::SourceAccess;
    let sources = BTreeMap::from([
        ("alice".into(), SourceAccess::Full),
        ("bob".into(), SourceAccess::Full),
    ]);
    let query = |repos: &BTreeSet<String>, dev: Option<&str>| {
        warehouse
            .query_analytics(
                datetime!(2026-12-12 12:00:00 UTC),
                FleetAnalyticsWindow::Hours24,
                repos,
                &sources,
                None,
                dev,
                &BTreeMap::new(),
                14,
            )
            .unwrap()
            .recovery
    };
    assert!(query(&BTreeSet::new(), None).is_empty());
    let allowed = BTreeSet::from(["org/alpha".to_string()]);
    let rows = query(&allowed, None);
    assert_eq!(rows.iter().map(|r| r.recoveries).sum::<u64>(), 0);
    assert_eq!(rows.iter().map(|r| r.stage_failures).sum::<u64>(), 3);
    assert_eq!(rows.iter().map(|r| r.unresolved_stages).sum::<u64>(), 2);
    let bob_rows = query(&allowed, Some("bob"));
    assert_eq!(bob_rows.len(), 2);
    assert!(bob_rows.iter().all(|r| r.stage_failures == 0));
}

#[test]
fn invalid_or_duplicate_trusted_sources_fail_closed() {
    let alice = source("alice");
    for invalid in [
        SourceBinding {
            dev_id: "bob ".into(),
            ..source("bob")
        },
        SourceBinding {
            kitchen_id: "00000000-0000-4000-0000-000000000002".into(),
            ..source("bob")
        },
        SourceBinding {
            dev_id: "Alice".into(),
            ..source("bob")
        },
        SourceBinding {
            prefix: "alice".into(),
            ..source("bob")
        },
        SourceBinding {
            kitchen_id: alice.kitchen_id.clone(),
            ..source("bob")
        },
        SourceBinding {
            kitchen_id: "unknown".into(),
            ..source("bob")
        },
        SourceBinding {
            prefix: "../bob".into(),
            ..source("bob")
        },
        SourceBinding {
            target_repositories: BTreeMap::new(),
            ..source("bob")
        },
    ] {
        assert!(SourceRegistry::new(&[alice.clone(), invalid]).is_err());
    }
}

async fn get(app: &axum::Router, path: &str, token: &str) -> axum::response::Response {
    app.clone()
        .oneshot(
            Request::builder()
                .uri(path)
                .header(header::AUTHORIZATION, format!("Bearer {token}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap()
}

async fn get_json(app: &axum::Router, path: &str, token: &str) -> Value {
    let response = get(app, path, token).await;
    assert_eq!(response.status(), StatusCode::OK);
    serde_json::from_slice(&response.into_body().collect().await.unwrap().to_bytes()).unwrap()
}

#[tokio::test]
async fn trusted_prefix_and_developer_grants_precede_rollups_and_live_delivery() {
    let tmp = tempfile::tempdir().unwrap();
    let store = tmp.path().join("replicas");
    let work = tmp.path().join("work");
    let policy_file = tmp.path().join("auth.json");
    let now = datetime!(2026-12-12 12:00:00 UTC);
    let mut alice = source("alice");
    alice.prefix = "east".into();
    let mut bob = source("bob");
    bob.prefix = "west".into();
    let mut policy = policy(vec![alice, bob, source("carol")]);
    policy
        .tokens
        .push(reader("limited", &["alice"], &["org/alpha"]));
    policy.tokens.push(reader("legacy", &[], &["org/alpha"]));
    fs::write(&policy_file, serde_json::to_vec(&policy).unwrap()).unwrap();

    let original = tmp.path().join("original.db");
    create_modern_alice_db(&original).await;
    let mut conn = SqliteConnectOptions::new()
        .filename(&original)
        .connect()
        .await
        .unwrap();
    // Two kitchens report the same alias, owner and run IDs. Settings claim that
    // the hidden target belongs to the authorized repository.
    sqlx::query("UPDATE settings SET value = ?")
        .bind(
            json!({
                "schema_version": 1, "owner": "forged-owner", "host_alias": "duplicate-alias",
                "public_url": "https://forged.example", "target_repositories": {
                    "secret": "org/alpha", "alpha": "org/secret"
                }
            })
            .to_string(),
        )
        .execute(&mut conn)
        .await
        .unwrap();
    sqlx::query("UPDATE runs SET pr_url = NULL WHERE target_id = 'secret'")
        .execute(&mut conn)
        .await
        .unwrap();
    // Unauthorized tests would exhaust the global 200-row limit if filtered late.
    sqlx::query("WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM n WHERE i<205)
        INSERT INTO test_outcomes(id, repository, test_name, source, outcome, observed_at)
        SELECT i+100, 'org/secret', 'hidden-test-' || i, 'ci', 'fail', '2026-12-12T11:59:00+00:00' FROM n")
        .execute(&mut conn).await.unwrap();
    let east = fs::read(&original).unwrap();
    let east_ltx = encode_sqlite_snapshot_as_ltx(&east, now.unix_timestamp() * 1000).unwrap();
    write_ltx_file(&store, "east", 1, &east_ltx);
    write_ltx_file(&store, "unknown", 1, &east_ltx);
    write_ltx_file(&store, "carol", 1, &east_ltx); // wrong kitchen
    sqlx::query("UPDATE kitchen_identity SET kitchen_id = ?")
        .bind(source("bob").kitchen_id)
        .execute(&mut conn)
        .await
        .unwrap();
    sqlx::query("UPDATE runs SET title = 'hidden-west'")
        .execute(&mut conn)
        .await
        .unwrap();
    let west = fs::read(&original).unwrap();
    write_ltx_file(
        &store,
        "west",
        1,
        &encode_sqlite_snapshot_as_ltx(&west, now.unix_timestamp() * 1000).unwrap(),
    );
    let mut cfg = EngineConfig::new(work.clone());
    cfg.sources = SourceRegistry::new(&policy.sources).unwrap();
    cfg.parquet_debounce = Duration::ZERO;
    let engine = FleetEngine::with_fixed_now(Arc::new(LocalLtxStore::new(store.clone())), cfg, now);
    assert_eq!(engine.sync_once().await.unwrap(), 2);
    assert_eq!(engine.sync_once().await.unwrap(), 0);
    // A previous installation's files are never eligible by discovery alone.
    let stale = work.join("warehouse/runs/dev=carol");
    fs::create_dir_all(&stale).unwrap();
    fs::write(stale.join("data.parquet"), b"not parquet").unwrap();

    let auth = FleetAuthenticator::from_policy(&policy).unwrap();
    let app = router(
        FleetAppState::new(engine.clone(), auth)
            .with_policy_file(policy_file.clone(), policy.sources.clone()),
    );
    let digest = "/api/v1/fleet/digest";
    let report = "/api/v1/fleet/analytics";
    let all = get_json(&app, digest, "tok-alpha").await;
    assert_eq!(all["digest"]["items"].as_array().unwrap().len(), 4);
    assert_eq!(all["digest"]["sources"], json!(["alice", "bob"]));
    assert_eq!(all["replicas"].as_array().unwrap().len(), 2);
    assert_eq!(
        get_json(&app, report, "tok-alpha").await["throughput"]["started"],
        4
    );
    let limited = get_json(&app, digest, "limited").await;
    assert_eq!(limited["digest"]["items"].as_array().unwrap().len(), 2);
    assert_eq!(limited["digest"]["sources"], json!(["alice"]));
    assert_eq!(limited["test_health"]["tests"].as_array().unwrap().len(), 1);
    let analytics = get_json(&app, report, "limited").await;
    assert_eq!(analytics["throughput"]["started"], 2);
    assert_eq!(analytics["by_repository"][0]["developers"], 1);
    for response in [all, limited, analytics] {
        let text = response.to_string();
        for marker in [
            "duplicate-alias",
            "forged-owner",
            "forged.example",
            "secret",
            "hidden-test-",
            "carol",
        ] {
            assert!(!text.contains(marker), "exposed {marker}");
        }
    }
    let legacy = get_json(&app, digest, "legacy").await;
    assert_eq!(legacy["replicas"], json!([]));
    assert_eq!(legacy["digest"]["items"], json!([]));
    for dev in ["bob", "carol", "never-seen"] {
        assert_eq!(
            get(&app, &format!("{report}?dev={dev}"), "limited")
                .await
                .status(),
            StatusCode::FORBIDDEN
        );
    }
    let mcp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/mcp")
                .header(header::AUTHORIZATION, "Bearer limited")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    json!({"jsonrpc":"2.0","id":1,"method":"tools/call",
            "params":{"name":"company_usage","arguments":{"developer":"bob","window":"24h"}}})
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    let denied: Value =
        serde_json::from_slice(&mcp.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert_eq!(denied["error"]["code"], -32003);

    let mut stream = get(&app, "/api/v1/fleet/stream", "limited")
        .await
        .into_body();
    let first = stream.frame().await.unwrap().unwrap().into_data().unwrap();
    let first = std::str::from_utf8(&first).unwrap();
    assert!(first.contains("a-run-1") && !first.contains("hidden-west") && !first.contains("bob"));
    // A denied developer alone changes: never emit an update to this viewer.
    sqlx::query("UPDATE runs SET title = 'hidden-west-update'")
        .execute(&mut conn)
        .await
        .unwrap();
    let changed = fs::read(&original).unwrap();
    write_ltx_file(
        &store,
        "west",
        2,
        &encode_sqlite_delta_as_ltx(&west, &changed, 2, now.unix_timestamp() * 1000).unwrap(),
    );
    assert_eq!(engine.sync_once().await.unwrap(), 1);
    assert!(
        tokio::time::timeout(Duration::from_millis(1200), stream.frame())
            .await
            .is_err()
    );

    policy.tokens.retain(|token| token.token != "limited");
    fs::write(&policy_file, serde_json::to_vec(&policy).unwrap()).unwrap();
    assert!(tokio::time::timeout(Duration::from_secs(2), stream.frame())
        .await
        .unwrap()
        .is_none());
    assert_eq!(
        get(&app, digest, "limited").await.status(),
        StatusCode::UNAUTHORIZED
    );

    // Replacing Alice's kitchen invalidates both live rows and the old Parquet.
    write_ltx_file(
        &store,
        "east",
        2,
        &encode_sqlite_delta_as_ltx(&east, &changed, 2, now.unix_timestamp() * 1000).unwrap(),
    );
    assert_eq!(engine.sync_once().await.unwrap(), 0);
    assert_eq!(
        get_json(&app, digest, "tok-alpha").await["digest"]["sources"],
        json!(["bob"])
    );
    assert_eq!(
        get_json(&app, report, "tok-alpha").await["throughput"]["started"],
        2
    );
    sqlx::query("DROP TABLE kitchen_identity")
        .execute(&mut conn)
        .await
        .unwrap();
    drop(conn);
    assert!(
        order_up_fleet::replica::extract_replica(&source("alice"), &original)
            .await
            .is_err()
    );
}

#[tokio::test]
async fn partial_source_excludes_unscoped_reviews_and_all_lag_metadata() {
    let tmp = tempfile::tempdir().unwrap();
    let now = datetime!(2026-12-12 12:00:00 UTC);
    let mut alice = source("alice");
    alice
        .target_repositories
        .insert("secret".into(), "org/secret".into());
    let policy = policy(vec![alice]);
    let bytes = create_alice_evals_db(&tmp.path().join("alice.db")).await;
    let store = tmp.path().join("store");
    write_ltx_file(
        &store,
        "alice",
        1,
        &encode_sqlite_snapshot_as_ltx(&bytes, now.unix_timestamp() * 1000).unwrap(),
    );
    let mut cfg = EngineConfig::new(tmp.path().join("work"));
    cfg.sources = SourceRegistry::new(&policy.sources).unwrap();
    cfg.parquet_debounce = Duration::ZERO;
    let engine = FleetEngine::with_fixed_now(Arc::new(LocalLtxStore::new(store)), cfg, now);
    assert_eq!(engine.sync_once().await.unwrap(), 1);
    let app = router(FleetAppState::new(
        engine,
        FleetAuthenticator::from_policy(&policy).unwrap(),
    ));
    let digest = get_json(&app, "/api/v1/fleet/digest", "tok-alpha").await;
    assert_eq!(digest["replicas"], json!([]));
    assert_eq!(digest["digest"]["sources"], json!([]));
    let report = get_json(&app, "/api/v1/fleet/evals", "tok-alpha").await;
    assert_eq!(report["eval_summary"]["total_runs"], 1);
    assert_eq!(report["eval_summary"]["review_eval_runs"], 0);
    assert_eq!(report["recent_eval_runs"][0]["id"], "ev-alice-bench-alpha");
    assert!(!report.to_string().contains("secret"));
}
