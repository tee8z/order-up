//! Multi-developer Fleet Verified Autonomy tests:
//! - overlapping `run_id`s across two developers stay isolated
//! - denied repositories are excluded before joins & aggregation
//! - retry LOC deduplication and cross-model pairing work through Parquet/DuckDB

use std::collections::{BTreeMap, BTreeSet};

use order_up_core::digest::FleetAnalyticsWindow;
use order_up_core::format_utc_seconds;
use order_up_fleet::config::{DeveloperDirectory, SourceBinding};
use order_up_fleet::replica::extract_replica;
use order_up_fleet::warehouse::{FleetWarehouse, SourceAccess};
use sqlx::sqlite::SqliteConnectOptions;
use sqlx::{ConnectOptions, Executor};
use tempfile::TempDir;
use time::macros::datetime;

const TEST_SCHEMA: &str = r#"
CREATE TABLE kitchen_identity (id INTEGER PRIMARY KEY, kitchen_id TEXT NOT NULL);
CREATE TABLE runs (
    id TEXT PRIMARY KEY,
    identifier TEXT NOT NULL,
    title TEXT NOT NULL,
    instructions TEXT NOT NULL DEFAULT '',
    fingerprint TEXT NOT NULL DEFAULT '',
    stage TEXT NOT NULL,
    attempt INTEGER NOT NULL DEFAULT 1,
    created TEXT NOT NULL,
    updated TEXT NOT NULL,
    pr_url TEXT,
    cancel INTEGER NOT NULL DEFAULT 0,
    target_id TEXT NOT NULL,
    order_id TEXT
);
CREATE TABLE run_transitions (
    run_id TEXT NOT NULL,
    attempt INTEGER NOT NULL,
    stage TEXT NOT NULL,
    stamp TEXT NOT NULL,
    PRIMARY KEY(run_id, attempt, stage)
);
CREATE TABLE coding_sessions (
    run_id TEXT NOT NULL,
    attempt INTEGER NOT NULL,
    session TEXT NOT NULL,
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
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    run_id TEXT NOT NULL,
    attempt INTEGER NOT NULL,
    round INTEGER NOT NULL,
    kind TEXT NOT NULL,
    started TEXT,
    finished TEXT,
    outcome TEXT,
    reviewer_provider TEXT
);
CREATE TABLE session_usage (
    id TEXT PRIMARY KEY,
    target_id TEXT NOT NULL,
    run_id TEXT NOT NULL,
    attempt INTEGER NOT NULL,
    role TEXT NOT NULL,
    provider TEXT NOT NULL,
    model TEXT NOT NULL,
    total_tokens INTEGER NOT NULL DEFAULT 0,
    cost_usd REAL NOT NULL DEFAULT 0.0,
    duration_secs REAL NOT NULL DEFAULT 0.0,
    files_changed INTEGER NOT NULL DEFAULT 0,
    insertions INTEGER NOT NULL DEFAULT 0,
    deletions INTEGER NOT NULL DEFAULT 0,
    created_at TEXT NOT NULL
);
"#;

async fn build_dev_db(
    path: &std::path::Path,
    kitchen_id: &str,
    stamp: &str,
    include_secret_repo: bool,
    retry_and_call: bool,
) {
    let mut conn = SqliteConnectOptions::new()
        .filename(path)
        .create_if_missing(true)
        .connect()
        .await
        .unwrap();
    conn.execute(TEST_SCHEMA).await.unwrap();
    sqlx::query("INSERT OR REPLACE INTO kitchen_identity (id, kitchen_id) VALUES (1, ?)")
        .bind(kitchen_id)
        .execute(&mut conn)
        .await
        .unwrap();

    // Both developers intentionally use the exact same run_id `shared-run-1`!
    let attempt = if retry_and_call { 2 } else { 1 };
    sqlx::query(
        "INSERT INTO runs (id, identifier, title, instructions, fingerprint, stage, attempt, created, updated, target_id)
         VALUES ('shared-run-1', 'LAB-1', 'Work', '', 'fp1', 'merged', ?, ?, ?, 'alpha')",
    )
    .bind(attempt)
    .bind(stamp)
    .bind(stamp)
    .execute(&mut conn)
    .await
    .unwrap();
    sqlx::query(
        "UPDATE runs SET pr_url = 'https://github.com/org/alpha/pull/42' WHERE id = 'shared-run-1'",
    )
    .execute(&mut conn)
    .await
    .unwrap();
    if retry_and_call {
        sqlx::query(
            "INSERT INTO run_transitions (run_id, attempt, stage, stamp) VALUES ('shared-run-1', 1, 'needs_you', ?)",
        )
        .bind(stamp)
        .execute(&mut conn)
        .await
        .unwrap();
    }
    sqlx::query(
        "INSERT INTO coding_sessions (run_id, attempt, session, base, bundle, provider, model, preferences, deadline, coder_family)
         VALUES ('shared-run-1', 1, 's1', 'b1', '', 'kitchen-claude', 'claude-opus-5-5', '{}', 0, 'anthropic')",
    )
    .execute(&mut conn)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO rounds (run_id, attempt, round, kind, outcome, reviewer_provider)
         VALUES ('shared-run-1', 1, 1, 'full', 'pass', NULL),
                ('shared-run-1', 1, 1, 'review', 'pass', 'kitchen-codex')",
    )
    .execute(&mut conn)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO session_usage (id, target_id, run_id, attempt, role, provider, model, total_tokens, cost_usd, duration_secs, files_changed, insertions, deletions, created_at)
         VALUES ('su1', 'alpha', 'shared-run-1', 1, 'implement', 'kitchen-claude', 'claude-opus-5-5', 20000, 0.20, 120.0, 1, 30, 10, ?),
                ('su2', 'alpha', 'shared-run-1', 1, 'review', 'kitchen-codex', 'gpt-5.3-codex', 5000, 0.05, 60.0, 0, 0, 0, ?)",
    )
    .bind(stamp)
    .bind(stamp)
    .execute(&mut conn)
    .await
    .unwrap();
    if retry_and_call {
        // Attempt 2 cumulative diff is 60 LOC (must replace attempt 1's 40, not add to it).
        sqlx::query(
            "INSERT INTO session_usage (id, target_id, run_id, attempt, role, provider, model, total_tokens, cost_usd, duration_secs, files_changed, insertions, deletions, created_at)
             VALUES ('su3', 'alpha', 'shared-run-1', 2, 'implement', 'kitchen-claude', 'claude-opus-5-5', 15000, 0.15, 120.0, 2, 45, 15, ?)",
        )
        .bind(stamp)
        .execute(&mut conn)
        .await
        .unwrap();
    }

    if include_secret_repo {
        sqlx::query(
            "INSERT INTO runs (id, identifier, title, instructions, fingerprint, stage, attempt, created, updated, target_id)
             VALUES ('secret-1', 'SEC-1', 'Hidden', '', 'fps', 'merged', 1, ?, ?, 'secret')",
        )
        .bind(stamp)
        .bind(stamp)
        .execute(&mut conn)
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO rounds (run_id, attempt, round, kind, outcome)
             VALUES ('secret-1', 1, 1, 'full', 'pass')",
        )
        .execute(&mut conn)
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO session_usage (id, target_id, run_id, attempt, role, provider, model, total_tokens, cost_usd, duration_secs, files_changed, insertions, deletions, created_at)
             VALUES ('su-sec', 'secret', 'secret-1', 1, 'implement', 'kitchen-claude', 'claude-opus-5-5', 10000, 0.10, 60.0, 5, 900, 100, ?)",
        )
        .bind(stamp)
        .execute(&mut conn)
        .await
        .unwrap();
    }
}

#[tokio::test]
async fn fleet_autonomy_isolates_overlapping_run_ids_and_enforces_repo_acls() {
    let tmp = TempDir::new().unwrap();
    let now = datetime!(2026-12-17 15:00:00 UTC);
    let stamp = format_utc_seconds(now - time::Duration::hours(2));

    let alice_db = tmp.path().join("alice.sqlite3");
    let bob_db = tmp.path().join("bob.sqlite3");
    build_dev_db(&alice_db, "k-alice", &stamp, true, false).await;
    build_dev_db(&bob_db, "k-bob", &stamp, false, true).await;

    let alice_src = SourceBinding {
        prefix: "alice".into(),
        kitchen_id: "k-alice".into(),
        dev_id: "alice".into(),
        target_repositories: BTreeMap::from([
            ("alpha".into(), "org/alpha".into()),
            ("secret".into(), "org/secret".into()),
        ]),
    };
    let bob_src = SourceBinding {
        prefix: "bob".into(),
        kitchen_id: "k-bob".into(),
        dev_id: "bob".into(),
        target_repositories: BTreeMap::from([("alpha".into(), "org/alpha".into())]),
    };

    let alice_ex = extract_replica(&alice_src, &alice_db).await.unwrap();
    let bob_ex = extract_replica(&bob_src, &bob_db).await.unwrap();

    let warehouse = FleetWarehouse::new(tmp.path().join("wh"), DeveloperDirectory::default());
    warehouse.project_replica(&alice_ex).unwrap();
    warehouse.project_replica(&bob_ex).unwrap();

    // Viewer authorized ONLY for `org/alpha` (NOT `org/secret`).
    let allowed_repos = BTreeSet::from(["org/alpha".to_owned()]);
    let sources = BTreeMap::from([
        ("alice".to_owned(), SourceAccess::Partial),
        ("bob".to_owned(), SourceAccess::Full),
    ]);

    let analytics = warehouse
        .query_analytics(
            now,
            FleetAnalyticsWindow::Days30,
            &allowed_repos,
            &sources,
            None,
            None,
            &BTreeMap::new(),
            30,
        )
        .unwrap();

    let autonomy = analytics.autonomy.expect("autonomy populated");
    let m = &autonomy.overall;
    // Alice's `shared-run-1` (40 LOC, 1st pass, unassisted) + Bob's `shared-run-1` (60 LOC, attempt 2, assisted).
    // `org/secret` (1000 LOC) MUST be completely excluded!
    assert_eq!(m.terminal_runs, 2);
    assert_eq!(m.verified_merged_runs, 2);
    // Both developers worked on the same PR. Count both costs, but only one merge.
    assert_eq!(m.merged_prs, 1);
    assert_eq!(m.runs_with_reported_cost, 2);
    assert_eq!(m.reported_cost_per_merged_pr_usd, Some(0.65));
    assert_eq!(m.first_pass_merged_runs, 1);
    assert_eq!(m.assisted_verified_runs, 1);
    assert_eq!(m.verified_loc, 100);
    assert_eq!(m.first_pass_yield, Some(0.75));
    assert_eq!(m.unassisted_rate, Some(0.5));
    assert_eq!(m.verified_autonomy_score, Some(0.375));
    assert_eq!(autonomy.by_repository.len(), 1);
    assert_eq!(autonomy.by_repository[0].repository, "org/alpha");
    assert_eq!(autonomy.by_pairing.len(), 1);
    assert!(autonomy.by_pairing[0].cross_model);
}
