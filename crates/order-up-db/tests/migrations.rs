use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use order_up_db::controller_events::ObserverScope;
use order_up_db::migrations::{execute, later_migrator, verify_baseline_schema, Action, Command};
use order_up_db::OrderUpReadDb;
use sqlx::{
    sqlite::{SqliteConnectOptions, SqliteJournalMode},
    Connection, SqliteConnection,
};
use tempfile::TempDir;

// The reversible migration unit test pins the exact version list. Here we
// check that each path applies the entire embedded sequence, including gaps.
fn assert_fully_migrated(report: &serde_json::Value) {
    let expected: Vec<_> = order_up_db::MIGRATOR
        .iter()
        .filter(|m| m.migration_type.is_up_migration())
        .map(|m| m.version)
        .collect();
    let applied: Vec<_> = report["applied"]
        .as_array()
        .unwrap()
        .iter()
        .map(|row| row["version"].as_i64().unwrap())
        .collect();
    assert_eq!(applied, expected);
}

async fn connect_rw(path: &Path) -> SqliteConnection {
    SqliteConnection::connect_with(
        &SqliteConnectOptions::new()
            .filename(path)
            .create_if_missing(true)
            .journal_mode(SqliteJournalMode::Wal)
            .foreign_keys(true),
    )
    .await
    .expect("open sqlite rw")
}

async fn table_row_counts(conn: &mut SqliteConnection) -> BTreeMap<String, i64> {
    let tables: Vec<String> = sqlx::query_scalar(
        "SELECT name FROM sqlite_schema
         WHERE type = 'table' AND name NOT LIKE 'sqlite_%' AND name != '_sqlx_migrations'
         ORDER BY name",
    )
    .fetch_all(&mut *conn)
    .await
    .expect("list tables");

    let mut counts = BTreeMap::new();
    for table in tables {
        // Table names come from sqlite_schema of our own test database.
        let count: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT COUNT(*) FROM \"{table}\""
        )))
        .fetch_one(&mut *conn)
        .await
        .expect("count rows");
        counts.insert(table, count);
    }
    counts
}

/// Seed a representative legacy Python-shaped `runs.sqlite3` (45 core tables,
/// 12 indexes, 3 triggers, NO `_sqlx_migrations`, NO lazy tables) with rows
/// across core tables to test adoption parity without requiring Python.
async fn create_legacy_python_like_db(path: &Path) {
    let mut conn = connect_rw(path).await;
    // Execute 0001_baseline.up.sql then drop the 3 lazy tables to mirror a
    // production Python Store database before first delivery_history / phase run.
    let baseline_sql = include_str!("../migrations/0001_baseline.up.sql");
    sqlx::raw_sql(baseline_sql)
        .execute(&mut conn)
        .await
        .expect("create baseline objects");
    for lazy in [
        "yard_delivery_prs",
        "yard_delivery_poll",
        "delivery_phase_activity",
    ] {
        sqlx::raw_sql(sqlx::AssertSqlSafe(format!("DROP TABLE {lazy}")))
            .execute(&mut conn)
            .await
            .expect("drop lazy table");
    }

    sqlx::query(
        "INSERT INTO kind_versions (kind, version, definition, sha256, recorded)
         VALUES ('refit', 1, '{\"kind\":\"refit\",\"version\":1,\"stations\":[{\"id\":\"implement\",\"kind\":\"run\"}]}', 'abc123', '2026-12-09T00:00:00+00:00')",
    )
    .execute(&mut conn)
    .await
    .unwrap();

    sqlx::query(
        "INSERT INTO orders (id, kind, kind_version, kind_sha256, inputs, target_id, title, state, route_rev, created, updated)
         VALUES ('ord-1', 'refit', 1, 'abc123', '[]', 'order-up', 'Adopt baseline', 'open', 1, '2026-12-09T00:00:00+00:00', '2026-12-09T00:00:00+00:00')",
    )
    .execute(&mut conn)
    .await
    .unwrap();

    sqlx::query(
        "INSERT INTO order_issues (order_id, issue_id, identifier, role)
         VALUES ('ord-1', 89, 'LAB-89', 'primary')",
    )
    .execute(&mut conn)
    .await
    .unwrap();

    sqlx::query(
        "INSERT INTO order_routes (order_id, rev, stations, created)
         VALUES ('ord-1', 1, '[{\"key\":\"implement\",\"origin\":\"kind\",\"station\":{\"id\":\"implement\",\"kind\":\"run\"}}]', '2026-12-09T00:00:00+00:00')",
    )
    .execute(&mut conn)
    .await
    .unwrap();

    sqlx::query(
        "INSERT INTO station_evidence (id, order_id, station_key, entry, payload, actor, reason, at)
         VALUES ('ev-1', 'ord-1', 'implement', 'note', '{}', 'owner', 'seeded', '2026-12-09T00:01:00+00:00')",
    )
    .execute(&mut conn)
    .await
    .unwrap();

    sqlx::query(
        "INSERT INTO runs (id, issue_id, identifier, title, instructions, fingerprint, stage, attempt, created, updated, target_id, order_id)
         VALUES ('run-1', 89, 'LAB-89', 'Adopt baseline', 'do it', 'fp-1', 'queued', 1, '2026-12-09T00:00:00+00:00', '2026-12-09T00:00:00+00:00', 'order-up', 'ord-1')",
    )
    .execute(&mut conn)
    .await
    .unwrap();

    // Update stage once so record_stage and delivery_transition triggers fire.
    sqlx::query(
        "UPDATE runs SET stage = 'coding', updated = '2026-12-09T00:02:00+00:00' WHERE id = 'run-1'",
    )
    .execute(&mut conn)
    .await
    .unwrap();

    sqlx::query(
        "INSERT INTO rounds (id, run_id, attempt, round, kind, outcome)
         VALUES (1, 'run-1', 1, 1, 'review', 'pass')",
    )
    .execute(&mut conn)
    .await
    .unwrap();

    sqlx::query(
        "INSERT INTO review_handles (round_id, session, deadline)
         VALUES (1, 'rev-sess-1', 1800000000.0)",
    )
    .execute(&mut conn)
    .await
    .unwrap();

    sqlx::query(
        "INSERT INTO coding_sessions (run_id, attempt, session, base, bundle, provider, model, preferences, deadline, coder_family)
         VALUES ('run-1', 1, 'code-sess-1', 'main', '/tmp/b', 'codex', 'gpt', '{}', 1800000000.0, 'openai')",
    )
    .execute(&mut conn)
    .await
    .unwrap();

    sqlx::query("INSERT INTO settings (key, value) VALUES ('orders_backfilled', '1')")
        .execute(&mut conn)
        .await
        .unwrap();

    sqlx::query("INSERT INTO outbox (issue_id, content, sent) VALUES (89, 'hello', 0)")
        .execute(&mut conn)
        .await
        .unwrap();

    sqlx::query(
        "INSERT INTO route_offers (order_id, kind, from_version, to_version, proposed_rev, state, offered)
         VALUES ('ord-1', 'refit', 1, 2, 2, 'offered', '2026-12-09T00:03:00+00:00')",
    )
    .execute(&mut conn)
    .await
    .unwrap();

    conn.close().await.unwrap();
}

#[tokio::test]
async fn fresh_migrate_up_create_triggers_indexes_and_rollback_guards() {
    let dir = TempDir::new().unwrap();
    let db_path = dir.path().join("fresh.sqlite3");

    // up without --create refuses a missing database.
    let err = execute(Command {
        action: Action::Up,
        path: db_path.clone(),
        target: None,
        create: false,
        allow_data_loss: false,
        backup: None,
    })
    .await
    .unwrap_err();
    assert!(err.to_string().contains("open database"));

    // up --create --to 2 creates and applies 0001 and 0002 so baseline schema verifies cleanly,
    // then `up` applies 0003 and renames legacy delivery tables + board setting.
    let report = execute(Command {
        action: Action::Up,
        path: db_path.clone(),
        target: Some(2),
        create: true,
        allow_data_loss: false,
        backup: None,
    })
    .await
    .unwrap();
    let applied = report["applied"].as_array().unwrap();
    assert_eq!(applied.len(), 2);
    assert_eq!(applied[0]["version"], 1);
    assert_eq!(applied[1]["version"], 2);

    // Verify full baseline schema + triggers + partial unique indexes + receipts constraints.
    let mut conn = connect_rw(&db_path).await;
    verify_baseline_schema(&mut conn, true).await.unwrap();
    sqlx::query("INSERT INTO settings (key, value) VALUES ('yard_board', '{\"projects\":[]}')")
        .execute(&mut conn)
        .await
        .unwrap();
    conn.close().await.unwrap();

    // Now apply remaining migrations and confirm status + tables.
    let report = execute(Command {
        action: Action::Up,
        path: db_path.clone(),
        target: None,
        create: false,
        allow_data_loss: false,
        backup: None,
    })
    .await
    .unwrap();
    assert_fully_migrated(&report);

    // Status reports clean, no adoption needed.
    let status = execute(Command {
        action: Action::Status,
        path: db_path.clone(),
        target: None,
        create: false,
        allow_data_loss: false,
        backup: None,
    })
    .await
    .unwrap();
    assert_eq!(status["needs_baseline_adoption"], false);
    assert_fully_migrated(&status);

    let mut conn = connect_rw(&db_path).await;
    let renamed_tables: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM sqlite_schema WHERE type = 'table' AND name IN ('order_up_delivery_prs', 'order_up_delivery_poll', 'work_lessons', 'eval_runs', 'eval_trials', 'session_usage', 'attempt_events', 'run_checkpoints', 'verifier_stage_receipts', 'post_run_quality_scores', 'run_provenance')",
    )
    .fetch_one(&mut conn)
    .await
    .unwrap();
    assert_eq!(renamed_tables, 11);
    let lesson_indexes: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM sqlite_schema WHERE type = 'index' AND tbl_name = 'work_lessons' AND name IN ('idx_work_lessons_target_consolidated', 'idx_work_lessons_target_repeat_rule')",
    )
    .fetch_one(&mut conn)
    .await
    .unwrap();
    assert_eq!(lesson_indexes, 2);
    let usage_indexes: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM sqlite_schema WHERE type = 'index' AND tbl_name = 'session_usage' AND name IN ('idx_session_usage_run_attempt', 'idx_session_usage_target_role')",
    )
    .fetch_one(&mut conn)
    .await
    .unwrap();
    assert_eq!(usage_indexes, 2);
    let board_val: String =
        sqlx::query_scalar("SELECT value FROM settings WHERE key = 'order_up_board'")
            .fetch_one(&mut conn)
            .await
            .unwrap();
    assert_eq!(board_val, "{\"projects\":[]}");
    conn.close().await.unwrap();

    // Re-running adopt-baseline AFTER migration 0003 remains idempotent.
    let post_rename_adopt = execute(Command {
        action: Action::AdoptBaseline,
        path: db_path.clone(),
        target: None,
        create: false,
        allow_data_loss: false,
        backup: None,
    })
    .await
    .unwrap();
    assert_eq!(post_rename_adopt["already_adopted"], true);
    assert!(post_rename_adopt["backup"].is_null());

    let mut conn = connect_rw(&db_path).await;

    // Triggers: delivery_start, record_stage, delivery_transition
    sqlx::query(
        "INSERT INTO runs (id, issue_id, identifier, title, instructions, fingerprint, stage, attempt, created, updated)
         VALUES ('r1', 100, 'LAB-100', 't', 'i', 'f', 'queued', 1, '2026-12-09T00:00:00Z', '2026-12-09T00:00:00Z')",
    )
    .execute(&mut conn)
    .await
    .unwrap();
    let ev_count: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM delivery_events WHERE run_id='r1'")
            .fetch_one(&mut conn)
            .await
            .unwrap();
    assert_eq!(ev_count, 1);

    sqlx::query("UPDATE runs SET stage='coding', updated='2026-12-09T00:05:00Z' WHERE id='r1'")
        .execute(&mut conn)
        .await
        .unwrap();
    let ev_count: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM delivery_events WHERE run_id='r1'")
            .fetch_one(&mut conn)
            .await
            .unwrap();
    assert_eq!(ev_count, 2);
    let tr_count: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM run_transitions WHERE run_id='r1'")
            .fetch_one(&mut conn)
            .await
            .unwrap();
    assert_eq!(tr_count, 2);

    // Partial unique index one_open_issue blocks duplicate open run on same issue_id.
    let dup = sqlx::query(
        "INSERT INTO runs (id, issue_id, identifier, title, instructions, fingerprint, stage, attempt, created, updated)
         VALUES ('r2', 100, 'LAB-100', 't', 'i', 'f', 'queued', 1, '2026-12-09T00:01:00Z', '2026-12-09T00:01:00Z')",
    )
    .execute(&mut conn)
    .await;
    assert!(dup.is_err(), "one_open_issue must reject second active run");

    // Feedback child is permitted alongside active parent run.
    sqlx::query(
        "INSERT INTO runs (id, issue_id, identifier, title, instructions, fingerprint, stage, attempt, created, updated, feedback_parent)
         VALUES ('r2-fb', 100, 'LAB-100', 't', 'i', 'f', 'queued', 1, '2026-12-09T00:01:00Z', '2026-12-09T00:01:00Z', 'r1')",
    )
    .execute(&mut conn)
    .await
    .unwrap();

    // Terminal stage releases the issue slot.
    sqlx::query("UPDATE runs SET stage='merged', updated='2026-12-09T00:10:00Z' WHERE id='r1'")
        .execute(&mut conn)
        .await
        .unwrap();
    sqlx::query(
        "INSERT INTO runs (id, issue_id, identifier, title, instructions, fingerprint, stage, attempt, created, updated)
         VALUES ('r3', 100, 'LAB-100', 't', 'i', 'f', 'queued', 1, '2026-12-09T00:11:00Z', '2026-12-09T00:11:00Z')",
    )
    .execute(&mut conn)
    .await
    .unwrap();

    // Partial unique index one_open_offer blocks two offered rows for the same order.
    sqlx::query(
        "INSERT INTO route_offers (order_id, kind, from_version, to_version, state, offered)
         VALUES ('o1', 'refit', 1, 2, 'offered', '2026-12-09T00:00:00Z')",
    )
    .execute(&mut conn)
    .await
    .unwrap();
    assert!(
        sqlx::query(
            "INSERT INTO route_offers (order_id, kind, from_version, to_version, state, offered)
             VALUES ('o1', 'repair', 1, 2, 'offered', '2026-12-09T00:01:00Z')",
        )
        .execute(&mut conn)
        .await
        .is_err(),
        "one_open_offer must reject second offered row for same order"
    );

    // write_operation_receipts enforces 32-byte payload_hash and valid state.
    assert!(
        sqlx::query(
            "INSERT INTO write_operation_receipts (operation_id, queue, payload_hash, state, completed_at)
             VALUES ('op-bad', 'splits', X'0102', 'succeeded', '2026-12-09T00:00:00Z')",
        )
        .execute(&mut conn)
        .await
        .is_err()
    );

    // Insert a real receipt and verify down --to 1 refuses to drop non-empty receipts.
    sqlx::query(
        "INSERT INTO write_operation_receipts (operation_id, queue, payload_hash, state, completed_at)
         VALUES ('op-1', 'splits', zeroblob(32), 'succeeded', '2026-12-09T00:00:00Z')",
    )
    .execute(&mut conn)
    .await
    .unwrap();
    conn.close().await.unwrap();

    assert!(
        execute(Command {
            action: Action::Down,
            path: db_path.clone(),
            target: Some(1),
            create: false,
            allow_data_loss: false,
            backup: None,
        })
        .await
        .is_err(),
        "rolling back 0002 with stored receipts must fail"
    );

    // Clear the receipt, place a non-empty WAL in .queues, and verify ensure_rollback_safe refuses.
    let mut conn = connect_rw(&db_path).await;
    sqlx::query("DELETE FROM write_operation_receipts")
        .execute(&mut conn)
        .await
        .unwrap();
    conn.close().await.unwrap();

    let queues_dir = dir.path().join("fresh.sqlite3.queues");
    std::fs::create_dir_all(&queues_dir).unwrap();
    let wal_file = queues_dir.join("splits.wal");
    std::fs::write(&wal_file, b"pending-entry").unwrap();

    let wal_err = execute(Command {
        action: Action::Down,
        path: db_path.clone(),
        target: Some(1),
        create: false,
        allow_data_loss: false,
        backup: None,
    })
    .await
    .unwrap_err();
    assert!(
        wal_err.to_string().contains("drain durable queue journals"),
        "unexpected error: {wal_err:#}"
    );

    // Truncate journal -> down --to 1 succeeds, then up reapplies 0002, then down --to 0 wipes cleanly.
    std::fs::write(&wal_file, b"").unwrap();
    let down1 = execute(Command {
        action: Action::Down,
        path: db_path.clone(),
        target: Some(1),
        create: false,
        allow_data_loss: false,
        backup: None,
    })
    .await
    .unwrap();
    assert_eq!(down1["applied"].as_array().unwrap().len(), 1);

    let reup = execute(Command {
        action: Action::Up,
        path: db_path.clone(),
        target: None,
        create: false,
        allow_data_loss: false,
        backup: None,
    })
    .await
    .unwrap();
    assert_fully_migrated(&reup);

    let down0 = execute(Command {
        action: Action::Down,
        path: db_path.clone(),
        target: Some(0),
        create: false,
        allow_data_loss: true,
        backup: None,
    })
    .await
    .unwrap();
    assert!(down0["applied"].as_array().unwrap().is_empty());

    let mut conn = connect_rw(&db_path).await;
    let remaining: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM sqlite_schema WHERE type = 'table' AND name NOT LIKE 'sqlite_%' AND name != '_sqlx_migrations'",
    )
    .fetch_one(&mut conn)
    .await
    .unwrap();
    assert_eq!(remaining, 0);
}

#[tokio::test]
async fn adopt_baseline_preserves_rows_creates_backup_and_is_idempotent() {
    let dir = TempDir::new().unwrap();
    let db_path = dir.path().join("runs.sqlite3");
    create_legacy_python_like_db(&db_path).await;

    let mut conn = connect_rw(&db_path).await;
    let before_counts = table_row_counts(&mut conn).await;
    conn.close().await.unwrap();

    // Status detects un-adopted legacy database.
    let status = execute(Command {
        action: Action::Status,
        path: db_path.clone(),
        target: None,
        create: false,
        allow_data_loss: false,
        backup: None,
    })
    .await
    .unwrap();
    assert_eq!(status["needs_baseline_adoption"], true);
    assert!(status["applied"].as_array().unwrap().is_empty());

    // `migrate up` refuses to blindly run 0001_baseline on an un-adopted DB.
    let up_err = execute(Command {
        action: Action::Up,
        path: db_path.clone(),
        target: None,
        create: false,
        allow_data_loss: false,
        backup: None,
    })
    .await
    .unwrap_err();
    assert!(
        up_err.to_string().contains("adopt-baseline"),
        "expected adopt-baseline guidance, got: {up_err:#}"
    );

    // Run adopt-baseline.
    let adopt = execute(Command {
        action: Action::AdoptBaseline,
        path: db_path.clone(),
        target: None,
        create: false,
        allow_data_loss: false,
        backup: None,
    })
    .await
    .unwrap();
    assert_eq!(adopt["already_adopted"], false);
    let backup = PathBuf::from(adopt["backup"].as_str().unwrap());
    assert!(backup.is_file(), "online backup must exist");
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = std::fs::metadata(&backup).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o600, "backup permissions must be 0600");
    }

    // Verify the backup itself is a valid SQLite DB with exact pre-adoption row counts.
    let mut backup_conn = connect_rw(&backup).await;
    assert_eq!(table_row_counts(&mut backup_conn).await, before_counts);
    backup_conn.close().await.unwrap();

    // Created all 3 lazily-created baseline tables atomically.
    let created_lazy: Vec<&str> = adopt["created_lazy_tables"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| v.as_str().unwrap())
        .collect();
    assert_eq!(
        created_lazy,
        vec![
            "yard_delivery_prs",
            "yard_delivery_poll",
            "delivery_phase_activity"
        ]
    );

    // Re-running adopt-baseline is strictly idempotent (no second backup).
    let adopt_again = execute(Command {
        action: Action::AdoptBaseline,
        path: db_path.clone(),
        target: None,
        create: false,
        allow_data_loss: false,
        backup: None,
    })
    .await
    .unwrap();
    assert_eq!(adopt_again["already_adopted"], true);
    assert!(adopt_again["backup"].is_null());

    // Now `migrate up` cleanly applies 0002 and 0003.
    let up = execute(Command {
        action: Action::Up,
        path: db_path.clone(),
        target: None,
        create: false,
        allow_data_loss: false,
        backup: None,
    })
    .await
    .unwrap();
    assert_fully_migrated(&up);

    // Assert every pre-existing table preserved 100% of its rows.
    let mut conn = connect_rw(&db_path).await;
    let after_counts = table_row_counts(&mut conn).await;
    for (table, count) in &before_counts {
        assert_eq!(
            after_counts.get(table),
            Some(count),
            "row count drift in table {table}"
        );
    }
    assert_eq!(after_counts.get("write_operation_receipts"), Some(&0));

    // Verify triggers still fire after adoption + migration.
    sqlx::query(
        "UPDATE runs SET stage = 'ready', updated = '2026-12-09T00:05:00+00:00' WHERE id = 'run-1'",
    )
    .execute(&mut conn)
    .await
    .unwrap();
    let evs: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM delivery_events WHERE run_id = 'run-1'")
            .fetch_one(&mut conn)
            .await
            .unwrap();
    assert_eq!(evs, 3);
    conn.close().await.unwrap();

    // Verify read-only OrderUpReadDb opens and reads the migrated DB cleanly.
    let read_db = OrderUpReadDb::open(&db_path).await.unwrap();
    read_db.check_health().await.unwrap();
    let orders = read_db.list_orders(None).await.unwrap();
    assert_eq!(orders.len(), 1);
    let run = read_db.run_detail("run-1", &[]).await.unwrap().unwrap();
    assert_eq!(run.run.stage, "ready");
    read_db.close().await;
}

#[tokio::test]
async fn adopt_baseline_rejects_drifted_or_incomplete_schema_without_modifying_db() {
    let dir = TempDir::new().unwrap();

    // Case 1: Missing trigger `record_stage`
    let missing_trigger = dir.path().join("no-trigger.sqlite3");
    create_legacy_python_like_db(&missing_trigger).await;
    let mut conn = connect_rw(&missing_trigger).await;
    sqlx::raw_sql("DROP TRIGGER record_stage")
        .execute(&mut conn)
        .await
        .unwrap();
    conn.close().await.unwrap();

    let backup_path = dir.path().join("should-not-exist.bak");
    let err = execute(Command {
        action: Action::AdoptBaseline,
        path: missing_trigger.clone(),
        target: None,
        create: false,
        allow_data_loss: false,
        backup: Some(backup_path.clone()),
    })
    .await
    .unwrap_err();
    assert!(
        err.to_string().contains("missing trigger record_stage"),
        "unexpected error: {err:#}"
    );
    assert!(
        !backup_path.exists(),
        "must not create backup on failed validation"
    );

    // Case 2: Old pre-LAB-53 route_offers PK (order_id, to_version)
    let old_offers = dir.path().join("old-offers.sqlite3");
    create_legacy_python_like_db(&old_offers).await;
    let mut conn = connect_rw(&old_offers).await;
    sqlx::raw_sql(
        "DROP INDEX one_open_offer;
         DROP TABLE route_offers;
         CREATE TABLE route_offers (
             order_id TEXT NOT NULL, kind TEXT NOT NULL, from_version INTEGER NOT NULL,
             to_version INTEGER NOT NULL, proposed_rev INTEGER, state TEXT NOT NULL DEFAULT 'offered',
             offered TEXT NOT NULL, decided_by TEXT, decided_at TEXT, reason TEXT,
             PRIMARY KEY(order_id, to_version)
         );
         CREATE UNIQUE INDEX one_open_offer ON route_offers(order_id) WHERE state='offered';",
    )
    .execute(&mut conn)
    .await
    .unwrap();
    conn.close().await.unwrap();

    let err = execute(Command {
        action: Action::AdoptBaseline,
        path: old_offers,
        target: None,
        create: false,
        allow_data_loss: false,
        backup: None,
    })
    .await
    .unwrap_err();
    assert!(
        err.to_string()
            .contains("route_offers primary key mismatch"),
        "unexpected error: {err:#}"
    );

    // Case 3: Missing ALTER'd column `coding_sessions.coder_family`
    let old_coding = dir.path().join("old-coding.sqlite3");
    create_legacy_python_like_db(&old_coding).await;
    let mut conn = connect_rw(&old_coding).await;
    sqlx::raw_sql(
        "DROP TABLE coding_sessions;
         CREATE TABLE coding_sessions (
             run_id TEXT NOT NULL, attempt INTEGER NOT NULL, session TEXT NOT NULL UNIQUE,
             base TEXT NOT NULL, bundle TEXT NOT NULL, provider TEXT NOT NULL, model TEXT NOT NULL,
             preferences TEXT NOT NULL, deadline REAL NOT NULL, agent_id TEXT,
             PRIMARY KEY (run_id, attempt)
         );",
    )
    .execute(&mut conn)
    .await
    .unwrap();
    conn.close().await.unwrap();

    let err = execute(Command {
        action: Action::AdoptBaseline,
        path: old_coding,
        target: None,
        create: false,
        allow_data_loss: false,
        backup: None,
    })
    .await
    .unwrap_err();
    assert!(
        err.to_string()
            .contains("coding_sessions is missing column coder_family"),
        "unexpected error: {err:#}"
    );
}

#[tokio::test]
async fn later_migrator_allows_compatible_and_refuses_breaking_future_migrations() {
    let dir = TempDir::new().unwrap();
    let db_path = dir.path().join("later.sqlite3");
    execute(Command {
        action: Action::Up,
        path: db_path.clone(),
        target: None,
        create: true,
        allow_data_loss: false,
        backup: None,
    })
    .await
    .unwrap();

    let mut conn = connect_rw(&db_path).await;
    assert!(later_migrator(&mut conn).await.unwrap().is_none());

    // Compatible future migration -> allowed with ignore_missing migrator.
    sqlx::query(
        "INSERT INTO _sqlx_migrations (version, description, success, checksum, execution_time)
         VALUES (99, 'compatible extra index', TRUE, zeroblob(48), 1)",
    )
    .execute(&mut conn)
    .await
    .unwrap();
    assert!(later_migrator(&mut conn).await.unwrap().is_some());

    // Breaking future migration -> refused.
    sqlx::query(
        "INSERT INTO _sqlx_migrations (version, description, success, checksum, execution_time)
         VALUES (100, 'drop legacy column', TRUE, zeroblob(48), 1)",
    )
    .execute(&mut conn)
    .await
    .unwrap();
    let err = later_migrator(&mut conn).await.unwrap_err();
    assert!(err.to_string().contains("migration 100"));
}

#[tokio::test]
async fn migrate_up_refuses_when_another_client_holds_a_transaction() {
    let dir = TempDir::new().unwrap();
    let db_path = dir.path().join("busy.sqlite3");
    execute(Command {
        action: Action::Up,
        path: db_path.clone(),
        target: Some(1),
        create: true,
        allow_data_loss: false,
        backup: None,
    })
    .await
    .unwrap();

    // Hold a live write transaction open simulating a running controller.
    let mut blocker = connect_rw(&db_path).await;
    let mut tx = blocker.begin().await.unwrap();
    sqlx::query("INSERT INTO settings (key, value) VALUES ('lock_test', '1')")
        .execute(&mut *tx)
        .await
        .unwrap();

    let err = execute(Command {
        action: Action::Up,
        path: db_path.clone(),
        target: None,
        create: false,
        allow_data_loss: false,
        backup: None,
    })
    .await
    .unwrap_err();
    assert!(
        err.to_string().contains("database is in use"),
        "expected lock refusal, got: {err:#}"
    );

    tx.rollback().await.unwrap();
    blocker.close().await.unwrap();

    // Once the client stops, migration succeeds cleanly.
    let ok = execute(Command {
        action: Action::Up,
        path: db_path,
        target: None,
        create: false,
        allow_data_loss: false,
        backup: None,
    })
    .await
    .unwrap();
    assert_fully_migrated(&ok);
}

#[tokio::test]
async fn verification_receipts_migration_down_up_and_tier_precedence() {
    let dir = TempDir::new().unwrap();
    let db_path = dir.path().join("receipts.sqlite3");

    // Migrate to version 10 (pre-0011): read/write gracefully no-op without table.
    execute(Command {
        action: Action::Up,
        path: db_path.clone(),
        target: Some(10),
        create: true,
        allow_data_loss: false,
        backup: None,
    })
    .await
    .unwrap();

    let store = order_up_db::ControllerStore::new(
        order_up_db::OrderUpReadStore,
        order_up_db::OrderUpWriteStore::new(order_up_db::OrderUpReadStore),
    );
    let now = time::OffsetDateTime::now_utc();
    let base = "1".repeat(40);
    let commit = "2".repeat(40);
    let tree = "3".repeat(40);
    let pr_req = order_up_db::RecordVerificationReceiptRequest {
        target_id: "demo".to_owned(),
        repository: "example/demo".to_owned(),
        base_sha: base.clone(),
        commit_sha: commit.clone(),
        tree_sha: tree.clone(),
        policy_hash: "pol-1".to_owned(),
        profile_hash: "prof-1".to_owned(),
        tier: order_up_core::land_queue::VerificationTier::Pr,
        source: order_up_core::land_queue::VerificationReceiptSource::PrVerify,
        patch_id: None,
        changed_paths: vec!["src/lib.rs".to_owned()],
        passed_stages: vec!["test".to_owned()],
        scope_json: "{}".to_owned(),
        run_id: None,
        pr_number: Some(2),
    };
    {
        let mut conn = connect_rw(&db_path).await;
        assert_eq!(
            store
                .record_verification_receipt(&mut conn, &pr_req, now)
                .await
                .unwrap(),
            None
        );
        let pool = sqlx::sqlite::SqlitePoolOptions::new()
            .max_connections(1)
            .connect_with(sqlx::sqlite::SqliteConnectOptions::new().filename(&db_path))
            .await
            .unwrap();
        assert_eq!(
            store
                .latest_verification_receipt(&pool, "demo", &base, &tree, "pol-1", "prof-1")
                .await
                .unwrap(),
            None
        );
        pool.close().await;
    }

    // Migrate up to 11, persist a `full` receipt followed by a newer `pr` receipt, and confirm
    // `latest_verification_receipt` prefers the stronger `full` tier.
    execute(Command {
        action: Action::Up,
        path: db_path.clone(),
        target: None,
        create: false,
        allow_data_loss: false,
        backup: None,
    })
    .await
    .unwrap();

    {
        let mut full_req = pr_req.clone();
        full_req.tier = order_up_core::land_queue::VerificationTier::Full;
        full_req.source = order_up_core::land_queue::VerificationReceiptSource::LandQueue;
        let mut conn = connect_rw(&db_path).await;
        let full_id = store
            .record_verification_receipt(&mut conn, &full_req, now)
            .await
            .unwrap()
            .expect("0011 table present");
        let _pr_id = store
            .record_verification_receipt(&mut conn, &pr_req, now)
            .await
            .unwrap()
            .expect("0011 table present");
        let pool = sqlx::sqlite::SqlitePoolOptions::new()
            .max_connections(1)
            .connect_with(sqlx::sqlite::SqliteConnectOptions::new().filename(&db_path))
            .await
            .unwrap();
        let best = store
            .latest_verification_receipt(&pool, "demo", &base, &tree, "pol-1", "prof-1")
            .await
            .unwrap()
            .expect("receipt found");
        assert_eq!(best.id, full_id);
        assert_eq!(best.tier, order_up_core::land_queue::VerificationTier::Full);
        pool.close().await;
    }

    // Roll back 11 -> 10 via 0011_compatible_verification_receipts.down.sql.
    execute(Command {
        action: Action::Down,
        path: db_path.clone(),
        target: Some(10),
        create: false,
        allow_data_loss: true,
        backup: None,
    })
    .await
    .unwrap();
    let mut conn = connect_rw(&db_path).await;
    let exists: bool = sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'verification_receipts')",
    )
    .fetch_one(&mut conn)
    .await
    .unwrap();
    assert!(
        !exists,
        "0011 down migration must drop verification_receipts"
    );
}

#[tokio::test]
async fn replayable_harness_migration_up_and_down_round_trip() {
    let dir = TempDir::new().unwrap();
    let db_path = dir.path().join("harness.sqlite3");

    execute(Command {
        action: Action::Up,
        path: db_path.clone(),
        target: Some(13),
        create: true,
        allow_data_loss: false,
        backup: None,
    })
    .await
    .unwrap();

    {
        let mut conn = connect_rw(&db_path).await;
        let tables: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM sqlite_master WHERE type = 'table' AND name IN ('attempt_events', 'run_checkpoints', 'verifier_stage_receipts')",
        )
        .fetch_one(&mut conn)
        .await
        .unwrap();
        assert_eq!(tables, 3);
        conn.close().await.unwrap();
    }

    execute(Command {
        action: Action::Down,
        path: db_path.clone(),
        target: Some(12),
        create: false,
        allow_data_loss: true,
        backup: None,
    })
    .await
    .unwrap();

    let mut conn = connect_rw(&db_path).await;
    let remaining: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM sqlite_master WHERE type = 'table' AND name IN ('attempt_events', 'run_checkpoints', 'verifier_stage_receipts')",
    )
    .fetch_one(&mut conn)
    .await
    .unwrap();
    assert_eq!(
        remaining, 0,
        "0013 down migration must drop all harness tables"
    );
}

#[tokio::test]
async fn review_pairing_preserves_verdicts_before_publication_migration() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("review.sqlite3");
    execute(Command {
        action: Action::Up,
        path: path.clone(),
        target: Some(15),
        create: true,
        allow_data_loss: false,
        backup: None,
    })
    .await
    .unwrap();
    let mut conn = connect_rw(&path).await;
    sqlx::raw_sql(
        "INSERT INTO runs(id,issue_id,identifier,title,instructions,fingerprint,stage,created,updated,head)
         VALUES ('r',7,'DEMO-7','Feature','','','merged','2026-01-01','2026-01-02','abc');
         INSERT INTO rounds(run_id,attempt,round,kind,outcome,head,reviewer_provider)
         VALUES('r',1,1,'review','pass','abc','reviewer');",
    )
    .execute(&mut conn)
    .await
    .unwrap();
    let snapshot = order_up_db::OrderUpReadStore
        .metrics_snapshot_data(&mut conn)
        .await
        .unwrap();
    assert_eq!(snapshot.rounds.len(), 1);
    let row = &snapshot.rounds[0];
    assert_eq!(row.outcome.as_deref(), Some("pass"));
    assert_eq!(row.reviewer_provider.as_deref(), Some("reviewer"));
    assert!(!row.published);
    assert!(row.signals.is_none());
}

#[tokio::test]
async fn phase_telemetry_migration_down_up_and_pre_0014_fallback() {
    let dir = TempDir::new().unwrap();
    let db_path = dir.path().join("phase_telemetry.sqlite3");

    // 1. Migrate to version 13 (pre-0014): read/write/metrics gracefully no-op without table.
    execute(Command {
        action: Action::Up,
        path: db_path.clone(),
        target: Some(13),
        create: true,
        allow_data_loss: false,
        backup: None,
    })
    .await
    .unwrap();

    let read_store = order_up_db::OrderUpReadStore;
    let ctrl_store = order_up_db::ControllerStore::new(
        order_up_db::OrderUpReadStore,
        order_up_db::OrderUpWriteStore::new(order_up_db::OrderUpReadStore),
    );
    let now = time::OffsetDateTime::now_utc();
    let sample_entries = vec![
        order_up_db::RecordPhaseTelemetryRequest {
            target_id: "demo".to_owned(),
            repository: "example/demo".to_owned(),
            source: order_up_core::land_queue::PhaseTelemetrySource::LandQueue,
            tier: "scoped".to_owned(),
            stage_key: "gate".to_owned(),
            phase_name: "rust".to_owned(),
            outcome: order_up_core::land_queue::PhaseTelemetryOutcome::Passed,
            duration_ms: 4_250,
            skip_reason: None,
            run_id: Some("run-1".to_owned()),
            pr_number: Some(42),
            head_sha: Some("a".repeat(40)),
        },
        order_up_db::RecordPhaseTelemetryRequest {
            target_id: "demo".to_owned(),
            repository: "example/demo".to_owned(),
            source: order_up_core::land_queue::PhaseTelemetrySource::LandQueue,
            tier: "scoped".to_owned(),
            stage_key: "gate".to_owned(),
            phase_name: "ui".to_owned(),
            outcome: order_up_core::land_queue::PhaseTelemetryOutcome::Skipped,
            duration_ms: 0,
            skip_reason: Some("no matching changed paths".to_owned()),
            run_id: Some("run-1".to_owned()),
            pr_number: Some(42),
            head_sha: Some("a".repeat(40)),
        },
    ];
    {
        let mut conn = connect_rw(&db_path).await;
        assert_eq!(
            ctrl_store
                .record_phase_telemetry(&mut conn, &sample_entries, now)
                .await
                .unwrap(),
            0,
            "pre-0014 write must gracefully no-op"
        );
        assert!(read_store
            .list_phase_telemetry(&mut conn, Some("demo"), None, None, 10)
            .await
            .unwrap()
            .is_empty());
        assert_eq!(
            read_store
                .summarize_phase_telemetry(&mut conn, Some("demo"))
                .await
                .unwrap(),
            order_up_core::land_queue::PhaseTelemetrySummary::default()
        );
        let snap = read_store.metrics_snapshot_data(&mut conn).await.unwrap();
        assert!(snap.phase_telemetry.is_empty());
    }

    // 2. Migrate up to latest, persist executed + skipped rows, and verify queries & summary.
    let up = execute(Command {
        action: Action::Up,
        path: db_path.clone(),
        target: None,
        create: false,
        allow_data_loss: false,
        backup: None,
    })
    .await
    .unwrap();
    assert_fully_migrated(&up);

    {
        let mut conn = connect_rw(&db_path).await;
        assert_eq!(
            ctrl_store
                .record_phase_telemetry(&mut conn, &sample_entries, now)
                .await
                .unwrap(),
            2
        );
        let rows = read_store
            .list_phase_telemetry(&mut conn, Some("demo"), Some("run-1"), Some(42), 10)
            .await
            .unwrap();
        assert_eq!(rows.len(), 2);
        let summary = read_store
            .summarize_phase_telemetry(&mut conn, Some("demo"))
            .await
            .unwrap();
        assert_eq!(summary.recorded_phases, 2);
        assert_eq!(summary.passed_phases, 1);
        assert_eq!(summary.failed_phases, 0);
        assert_eq!(summary.skipped_phases, 1);
        assert_eq!(summary.total_duration_ms, 4_250);

        let snap = read_store.metrics_snapshot_data(&mut conn).await.unwrap();
        assert_eq!(snap.phase_telemetry.len(), 2);
    }

    // 3. Roll back to 13 via 0014_compatible_phase_telemetry.down.sql and confirm drop.
    execute(Command {
        action: Action::Down,
        path: db_path.clone(),
        target: Some(13),
        create: false,
        allow_data_loss: false,
        backup: None,
    })
    .await
    .unwrap();
    let mut conn = connect_rw(&db_path).await;
    let exists: bool = sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'verification_phase_telemetry')",
    )
    .fetch_one(&mut conn)
    .await
    .unwrap();
    assert!(
        !exists,
        "0014 down migration must drop verification_phase_telemetry"
    );
}

#[tokio::test]
async fn phase_telemetry_caps_batch_and_prunes_old_and_excess_rows() {
    let dir = TempDir::new().unwrap();
    let db_path = dir.path().join("phase_telemetry_bounds.sqlite3");
    execute(Command {
        action: Action::Up,
        path: db_path.clone(),
        target: None,
        create: true,
        allow_data_loss: false,
        backup: None,
    })
    .await
    .unwrap();

    let read_store = order_up_db::OrderUpReadStore;
    let ctrl_store = order_up_db::ControllerStore::new(
        order_up_db::OrderUpReadStore,
        order_up_db::OrderUpWriteStore::new(order_up_db::OrderUpReadStore),
    );
    let now = time::OffsetDateTime::now_utc();
    let mut conn = connect_rw(&db_path).await;

    // 1. Insert an expired row (>30 days old) directly and verify recording a new batch prunes it.
    let expired_at = order_up_core::format_utc_seconds(now - time::Duration::days(45));
    sqlx::query(
        "INSERT INTO verification_phase_telemetry
         (target_id, repository, source, tier, stage_key, phase_name, outcome, duration_ms, recorded_at)
         VALUES ('demo', 'example/demo', 'land_queue', 'scoped', 'gate', 'expired', 'passed', 999, ?)",
    )
    .bind(&expired_at)
    .execute(&mut conn)
    .await
    .unwrap();

    // 2. Oversized batch (>256 entries) is capped at MAX_PHASE_TELEMETRY_BATCH (256).
    let oversized: Vec<order_up_db::RecordPhaseTelemetryRequest> = (0..300)
        .map(|i| order_up_db::RecordPhaseTelemetryRequest {
            target_id: "demo".to_owned(),
            repository: "example/demo".to_owned(),
            source: order_up_core::land_queue::PhaseTelemetrySource::LandQueue,
            tier: "scoped".to_owned(),
            stage_key: "gate".to_owned(),
            phase_name: format!("phase-{i}"),
            outcome: order_up_core::land_queue::PhaseTelemetryOutcome::Passed,
            duration_ms: 10,
            skip_reason: None,
            run_id: Some("run-cap".to_owned()),
            pr_number: Some(7),
            head_sha: None,
        })
        .collect();
    let inserted = ctrl_store
        .record_phase_telemetry(&mut conn, &oversized, now)
        .await
        .unwrap();
    assert_eq!(
        inserted as usize,
        order_up_db::controller_store::MAX_PHASE_TELEMETRY_BATCH
    );

    let summary = read_store
        .summarize_phase_telemetry(&mut conn, Some("demo"))
        .await
        .unwrap();
    assert_eq!(
        summary.recorded_phases as usize,
        order_up_db::controller_store::MAX_PHASE_TELEMETRY_BATCH,
        "expired >30d row must be pruned and batch capped at 256"
    );

    // 3. Row-count ceiling prunes oldest rows down to max_rows.
    let pruned =
        order_up_db::ControllerStore::prune_phase_telemetry_with_limits(&mut conn, now, 30, 10)
            .await
            .unwrap();
    assert_eq!(pruned as usize, 256 - 10);
    let summary_after = read_store
        .summarize_phase_telemetry(&mut conn, Some("demo"))
        .await
        .unwrap();
    assert_eq!(summary_after.recorded_phases, 10);
}

#[tokio::test]
async fn migration_0018_controller_events_up_down_and_n_minus_1_compatible() {
    let dir = TempDir::new().unwrap();
    let db_path = dir.path().join("controller_events_0018.sqlite3");

    // 1. Migrate to 17 (N-1): pre-0018 reads gracefully return empty/None.
    execute(Command {
        action: Action::Up,
        path: db_path.clone(),
        target: Some(17),
        create: true,
        allow_data_loss: false,
        backup: None,
    })
    .await
    .unwrap();
    {
        let pool = sqlx::SqlitePool::connect(&format!("sqlite://{}", db_path.display()))
            .await
            .unwrap();
        assert_eq!(
            order_up_db::controller_events::kitchen_id(&pool)
                .await
                .unwrap(),
            None
        );
        assert_eq!(
            order_up_db::controller_events::resolve_observer_token(
                &pool,
                "oue_missing",
                time::OffsetDateTime::now_utc(),
            )
            .await
            .unwrap(),
            None
        );
        let page = order_up_db::controller_events::query_intervals(
            &pool,
            &order_up_db::controller_events::IntervalQuery {
                from_ns: 0,
                to_ns: 1_000,
                repo: None,
                run_id: None,
                limit: None,
                now_ns: 1_000,
                stale_after_ns: 500,
            },
        )
        .await
        .unwrap();
        assert_eq!(page.total, 0);
        pool.close().await;
    }

    // 2. Migrate up to 18: verify tables, seeded UUIDv4 kitchen_id, and additive columns.
    let up = execute(Command {
        action: Action::Up,
        path: db_path.clone(),
        target: Some(18),
        create: false,
        allow_data_loss: false,
        backup: None,
    })
    .await
    .unwrap();
    assert_eq!(up["applied"].as_array().unwrap().len(), 18);

    {
        let mut conn = connect_rw(&db_path).await;
        let kid: String =
            sqlx::query_scalar("SELECT kitchen_id FROM kitchen_identity WHERE id = 1")
                .fetch_one(&mut conn)
                .await
                .unwrap();
        let parsed = uuid::Uuid::parse_str(&kid).expect("seeded kitchen_id must be a UUID");
        assert_eq!(parsed.get_version_num(), 4);

        for table in [
            "kitchen_identity",
            "controller_events",
            "controller_event_conflicts",
            "execution_intervals",
            "worker_claims",
            "capacity_samples",
            "test_case_results",
            "controller_event_tokens",
        ] {
            let exists: bool = sqlx::query_scalar(
                "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?)",
            )
            .bind(table)
            .fetch_one(&mut conn)
            .await
            .unwrap();
            assert!(exists, "0018 must create table {table}");
        }

        // Additive columns exist and N-1 NULL claim_id inserts remain allowed while
        // non-NULL claim_id enforces deduplication.
        for (table, col) in [
            ("verification_receipts", "claim_id"),
            ("eval_runs", "suite_version"),
            ("eval_runs", "suite_hash"),
            ("eval_trials", "score"),
            ("rounds", "reviewer_model"),
        ] {
            let has_col: bool = sqlx::query_scalar(
                "SELECT EXISTS(SELECT 1 FROM pragma_table_info(?) WHERE name = ?)",
            )
            .bind(table)
            .bind(col)
            .fetch_one(&mut conn)
            .await
            .unwrap();
            assert!(has_col, "0018 must add {table}.{col}");
        }

        // Two legacy rows with NULL claim_id are accepted (N-1 compatible).
        for _ in 0..2 {
            sqlx::query(
                "INSERT INTO verification_receipts
                 (target_id, repository, base_sha, commit_sha, tree_sha, policy_hash, profile_hash,
                  tier, source, verified_at)
                 VALUES ('t', 'o/r', 'b', 'c', 'tr', 'p', 'pr', 'pr', 'pipeline', '2026-12-15T00:00:00Z')",
            )
            .execute(&mut conn)
            .await
            .unwrap();
        }
        // Duplicate non-NULL claim_id on same receipt identity is rejected by unique index.
        sqlx::query(
            "INSERT INTO verification_receipts
             (target_id, repository, base_sha, commit_sha, tree_sha, policy_hash, profile_hash,
              tier, source, verified_at, claim_id)
             VALUES ('t', 'o/r', 'b', 'c', 'tr', 'p', 'pr', 'pr', 'pipeline', '2026-12-15T00:00:00Z', 'claim-1')",
        )
        .execute(&mut conn)
        .await
        .unwrap();
        let dup = sqlx::query(
            "INSERT INTO verification_receipts
             (target_id, repository, base_sha, commit_sha, tree_sha, policy_hash, profile_hash,
              tier, source, verified_at, claim_id)
             VALUES ('t', 'o/r', 'b', 'c', 'tr', 'p', 'pr', 'pr', 'pipeline', '2026-12-15T00:00:01Z', 'claim-2')",
        )
        .execute(&mut conn)
        .await;
        assert!(
            dup.is_err(),
            "partial unique index must deduplicate non-NULL claim_id receipts"
        );
    }

    // 3. Roll back 18 -> 17 cleanly.
    execute(Command {
        action: Action::Down,
        path: db_path.clone(),
        target: Some(17),
        create: false,
        allow_data_loss: false,
        backup: None,
    })
    .await
    .unwrap();
    let mut conn = connect_rw(&db_path).await;
    for table in [
        "kitchen_identity",
        "controller_events",
        "execution_intervals",
    ] {
        let exists: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?)",
        )
        .bind(table)
        .fetch_one(&mut conn)
        .await
        .unwrap();
        assert!(!exists, "0018 down must drop {table}");
    }
}

#[tokio::test]
async fn migration_0019_sandbox_receipts_is_additive_and_reversible() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("sandbox.sqlite3");
    for (action, target, create) in [
        (Action::Up, 18, true),
        (Action::Up, 19, false),
        (Action::Down, 18, false),
    ] {
        execute(Command {
            action,
            path: path.clone(),
            target: Some(target),
            create,
            allow_data_loss: false,
            backup: None,
        })
        .await
        .unwrap();
        let mut conn = connect_rw(&path).await;
        let present: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE name='sandbox_receipts')",
        )
        .fetch_one(&mut conn)
        .await
        .unwrap();
        assert_eq!(present, target == 19);
        let _: String = sqlx::query_scalar("SELECT kitchen_id FROM kitchen_identity WHERE id=1")
            .fetch_one(&mut conn)
            .await
            .unwrap();
    }
}

#[tokio::test]
async fn migration_0020_preserves_previous_verifier_data_and_rolls_back() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("builder.sqlite3");
    for (action, target, create) in [
        (Action::Up, 19, true),
        (Action::Up, 20, false),
        (Action::Down, 19, false),
    ] {
        execute(Command {
            action,
            path: path.clone(),
            target: Some(target),
            create,
            allow_data_loss: false,
            backup: None,
        })
        .await
        .unwrap();
        let mut conn = connect_rw(&path).await;
        if create {
            sqlx::query("INSERT INTO worker_claims(claim_uid,kitchen_id,repo,first_observed_at_ns,last_observed_at_ns)
                         SELECT 'uid',kitchen_id,'example/demo',1,1 FROM kitchen_identity")
                .execute(&mut conn).await.unwrap();
        }
        let cols: i64 = sqlx::query_scalar(
            "SELECT (SELECT COUNT(*) FROM pragma_table_info('worker_claims') WHERE name='node_name')
                  + (SELECT COUNT(*) FROM pragma_table_info('execution_intervals') WHERE name='node_name')
                  + (SELECT COUNT(*) FROM pragma_table_info('sandbox_receipts') WHERE name IN ('placement_at_ns','placement_json'))"
        ).fetch_one(&mut conn).await.unwrap();
        assert_eq!(cols, if target == 20 { 4 } else { 0 });
        let uid: String = sqlx::query_scalar("SELECT claim_uid FROM worker_claims")
            .fetch_one(&mut conn)
            .await
            .unwrap();
        assert_eq!(uid, "uid");
        if target == 20 {
            let node: Option<String> = sqlx::query_scalar("SELECT node_name FROM worker_claims")
                .fetch_one(&mut conn)
                .await
                .unwrap();
            assert_eq!(node, None);
        }
        conn.close().await.unwrap();
    }
}

#[tokio::test]
async fn migration_0021_preserves_ordinary_admission_and_fences_older_writers() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("brief.sqlite3");
    let migrate = |action, target, create| {
        execute(Command {
            action,
            path: path.clone(),
            target: Some(target),
            create,
            allow_data_loss: false,
            backup: None,
        })
    };
    migrate(Action::Up, 20, true).await.unwrap();
    let legacy = "INSERT INTO buzz_intents
        (handoff_id, channel, root, author, owner, repository, target_id, request_hash, run_id)
        VALUES (?, 'channel', ?, 'author', 'owner', 'repo', 'target', 'hash', ?)";
    let mut conn = connect_rw(&path).await;
    sqlx::query(legacy)
        .bind("a".repeat(64))
        .bind("old")
        .bind("old")
        .execute(&mut conn)
        .await
        .unwrap();
    conn.close().await.unwrap();
    migrate(Action::Up, 21, false).await.unwrap();
    migrate(Action::Down, 20, false).await.unwrap();
    migrate(Action::Up, 21, false).await.unwrap();
    let mut conn = connect_rw(&path).await;
    let old: Option<String> =
        sqlx::query_scalar("SELECT planning_scope FROM buzz_intents WHERE run_id='old'")
            .fetch_one(&mut conn)
            .await
            .unwrap();
    assert_eq!(old, None);
    let accepted = "b".repeat(64);
    sqlx::query(
        "INSERT INTO buzz_build_offers
        (channel, root, revision, scope_hash, brief_hash, offer_id, decision_id, handoff_id)
        VALUES ('channel', 'reserved', 1, ?, ?, 'offer', 'decision', ?)",
    )
    .bind("c".repeat(64))
    .bind("d".repeat(64))
    .bind(&accepted)
    .execute(&mut conn)
    .await
    .unwrap();
    assert!(
        sqlx::query("INSERT INTO buzz_claim_attempts(handoff_id) VALUES (?)")
            .bind(&accepted)
            .execute(&mut conn)
            .await
            .is_err()
    );
    sqlx::query("INSERT INTO buzz_claim_attempts(handoff_id) VALUES (?)")
        .bind("f".repeat(64))
        .execute(&mut conn)
        .await
        .unwrap();
    assert!(sqlx::query(legacy)
        .bind(accepted)
        .bind("reserved")
        .bind("blocked")
        .execute(&mut conn)
        .await
        .is_err());
    sqlx::query(legacy)
        .bind("e".repeat(64))
        .bind("other")
        .bind("other")
        .execute(&mut conn)
        .await
        .unwrap();
    conn.close().await.unwrap();
    assert!(migrate(Action::Down, 20, false).await.is_err());
}

#[tokio::test]
async fn migration_0024_preserves_solo_offers_and_refuses_to_drop_named_review() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("reviews.sqlite3");
    let migrate = |action, target, create| {
        execute(Command {
            action,
            path: path.clone(),
            target: Some(target),
            create,
            allow_data_loss: false,
            backup: None,
        })
    };
    migrate(Action::Up, 21, true).await.unwrap();
    let mut conn = connect_rw(&path).await;
    sqlx::query(
        "INSERT INTO buzz_build_offers(channel,root,revision,scope_hash,brief_hash,offer_id)
                 VALUES ('channel','solo',1,?,?,'original')",
    )
    .bind("a".repeat(64))
    .bind("b".repeat(64))
    .execute(&mut conn)
    .await
    .unwrap();
    conn.close().await.unwrap();
    migrate(Action::Up, 24, false).await.unwrap();
    let reader = order_up_db::OrderUpReadDb::open(&path).await.unwrap();
    let mut intent = order_up_db::buzz_intents::BuzzIntent {
        lific_issue: None,
        planning_scope: None,
        valid_until: None,
        handoff_id: "e".repeat(64),
        channel: "channel".into(),
        root: "solo".into(),
        author: "owner".into(),
        owner: "owner".into(),
        repository: "example/demo".into(),
        target_id: "demo".into(),
        request_hash: "d".repeat(64),
    };
    assert!(reader.lookup_buzz_intent(&intent).await.unwrap().is_none());
    intent.lific_issue = Some(1);
    assert!(reader.lookup_buzz_intent(&intent).await.is_err());
    reader.close().await;
    migrate(Action::Down, 21, false).await.unwrap();
    migrate(Action::Up, 24, false).await.unwrap();
    let mut conn = connect_rw(&path).await;
    let original: (String, Option<String>, Option<String>) = sqlx::query_as(
        "SELECT offer_id,reviewer,reviewer_kitchen FROM buzz_build_offers WHERE root='solo'",
    )
    .fetch_one(&mut conn)
    .await
    .unwrap();
    assert_eq!(original, ("original".to_owned(), None, None));
    let insert="INSERT INTO buzz_build_offers(channel,root,revision,scope_hash,brief_hash,offer_id,reviewer,reviewer_kitchen)
                 SELECT channel,'named',1,scope_hash,brief_hash,'second',?,? FROM buzz_build_offers WHERE root='solo'";
    assert!(sqlx::query(insert)
        .bind("d".repeat(64))
        .bind(None::<String>)
        .execute(&mut conn)
        .await
        .is_err());
    let kitchen = uuid::Uuid::new_v4().to_string();
    sqlx::query(insert)
        .bind("d".repeat(64))
        .bind(&kitchen)
        .execute(&mut conn)
        .await
        .unwrap();
    conn.close().await.unwrap();
    assert!(migrate(Action::Down, 21, false).await.is_err());
    let mut conn = connect_rw(&path).await;
    let retained: String =
        sqlx::query_scalar("SELECT reviewer_kitchen FROM buzz_build_offers WHERE root='named'")
            .fetch_one(&mut conn)
            .await
            .unwrap();
    assert_eq!(retained, kitchen);
    assert_0024_admission_compatibility(&mut conn, &kitchen).await;
    assert_0024_land_queue_fence(&mut conn).await;
}

async fn assert_0024_admission_compatibility(conn: &mut SqliteConnection, kitchen: &str) {
    let description: String =
        sqlx::query_scalar("SELECT description FROM _sqlx_migrations WHERE version=24")
            .fetch_one(&mut *conn)
            .await
            .unwrap();
    assert!(description.starts_with("compatible "));
    let scope = "a".repeat(64);
    let named = "e".repeat(64);
    let solo = "f".repeat(64);
    let plain = "1".repeat(64);
    for (root, id) in [("named", &named), ("solo", &solo)] {
        sqlx::query("UPDATE buzz_build_offers SET decision_id=root, handoff_id=? WHERE root=?")
            .bind(id)
            .bind(root)
            .execute(&mut *conn)
            .await
            .unwrap();
    }
    let claim = "INSERT INTO buzz_claim_attempts(handoff_id,planning_scope) VALUES (?,?)";
    let intent = "INSERT INTO buzz_intents
        (handoff_id,channel,root,author,owner,repository,target_id,request_hash,run_id,planning_scope)
        VALUES (?,'channel',?,'builder','owner','org/repo','demo',?,?,?)";
    // Older writers can still claim and admit both ordinary and planned solo builds.
    let ordinary = "2".repeat(64);
    for (root, id, planning) in [("ordinary", &ordinary, None), ("solo", &solo, Some(&scope))] {
        sqlx::query(claim)
            .bind(id)
            .bind(planning)
            .execute(&mut *conn)
            .await
            .unwrap();
        sqlx::query(intent)
            .bind(id)
            .bind(root)
            .bind(&plain)
            .bind(root)
            .bind(planning)
            .execute(&mut *conn)
            .await
            .unwrap();
    }

    // Even with the correct planning scope, the old writer lacks the reviewer pin.
    assert!(sqlx::query(claim)
        .bind(&named)
        .bind(&scope)
        .execute(&mut *conn)
        .await
        .is_err());
    let reviewed_claim = "INSERT INTO buzz_claim_attempts
        (handoff_id,planning_scope,reviewer_kitchen) VALUES (?,?,?)";
    assert!(sqlx::query(reviewed_claim)
        .bind(&named)
        .bind(&scope)
        .bind(uuid::Uuid::new_v4().to_string())
        .execute(&mut *conn)
        .await
        .is_err());
    sqlx::query(reviewed_claim)
        .bind(&named)
        .bind(&scope)
        .bind(kitchen)
        .execute(&mut *conn)
        .await
        .unwrap();
    let admit_named = |hash: String| {
        sqlx::query(intent)
            .bind(&named)
            .bind("named")
            .bind(hash)
            .bind("named")
            .bind(&scope)
    };
    assert!(admit_named(plain.clone())
        .execute(&mut *conn)
        .await
        .is_err());
    let reviewed = format!("review-v1:{plain}");
    admit_named(reviewed.clone())
        .execute(&mut *conn)
        .await
        .unwrap();
    let lookup = "SELECT run_id FROM buzz_intents WHERE handoff_id=? AND request_hash=?";
    for (id, hash, expected) in [
        (&named, &plain, None),
        (&named, &reviewed, Some("named")),
        (&solo, &plain, Some("solo")),
    ] {
        let run: Option<String> = sqlx::query_scalar(lookup)
            .bind(id)
            .bind(hash)
            .fetch_optional(&mut *conn)
            .await
            .unwrap();
        assert_eq!(run.as_deref(), expected);
    }
}

async fn assert_0024_land_queue_fence(conn: &mut SqliteConnection) {
    let named = "https://github.com/org/repo/pull/1";
    let other = "https://github.com/org/repo/pull/2";
    sqlx::query(
        "INSERT INTO runs(id,issue_id,identifier,title,instructions,fingerprint,stage,created,updated,pr_url)
         VALUES ('named',-1,'T','','','','pr_open','','',?)",
    )
    .bind(named)
    .execute(&mut *conn)
    .await
    .unwrap();
    let enqueue = "INSERT INTO land_queue
        (repository,target_id,pr_number,pr_url,branch,base_branch,queued_head,run_id,state,queued_at,updated_at)
        VALUES ('org/repo','demo',?,?,'feature','main','head',?,'queued','','')";
    // Isolate each identity. Neither a different URL nor a missing run ID bypasses the fence.
    for (number, url, run) in [(2, other, Some("named")), (1, named, None)] {
        assert!(sqlx::query(enqueue)
            .bind(number)
            .bind(url)
            .bind(run)
            .execute(&mut *conn)
            .await
            .is_err());
    }
    sqlx::query(enqueue)
        .bind(2)
        .bind(other)
        .bind(None::<&str>)
        .execute(&mut *conn)
        .await
        .unwrap();
    let claim = "INSERT INTO publication_claims(run_id,repository,base_ref,branch,head)
                 VALUES ('named','org/repo','main',?,'head')";
    assert!(sqlx::query(claim)
        .bind("feature")
        .execute(&mut *conn)
        .await
        .is_err());
    sqlx::query(claim)
        .bind("other")
        .execute(&mut *conn)
        .await
        .unwrap();
    let by_branch = "INSERT INTO land_queue
        (repository,target_id,pr_number,pr_url,branch,base_branch,queued_head,state,queued_at,updated_at)
        VALUES ('org/repo','demo',3,'https://github.com/org/repo/pull/3','other','main','head','queued','','')";
    assert!(sqlx::query(by_branch).execute(&mut *conn).await.is_err());
}

#[tokio::test]
async fn migration_0028_scopes_controller_events_and_enforces_token_expiry_and_rollback() {
    let dir = TempDir::new().unwrap();
    let db_path = dir.path().join("runs.sqlite3");
    execute(Command {
        action: Action::Up,
        path: db_path.clone(),
        target: None,
        create: true,
        allow_data_loss: false,
        backup: None,
    })
    .await
    .unwrap();

    let (wdb, writer) = order_up_db::OrderUpWriteDb::open(&db_path, 4, None)
        .await
        .unwrap();
    let cancel = tokio_util::sync::CancellationToken::new();
    let writer_handle = tokio::spawn({
        let cancel = cancel.clone();
        async move { writer.run(cancel).await }
    });
    let kid = order_up_db::controller_events::kitchen_id(wdb.readers())
        .await
        .unwrap()
        .unwrap();

    // Same (observer, source_event_id) across distinct repos/runs both succeed after migration 0028.
    let raw = serde_json::json!([
        {
            "schema_version": 1,
            "observer": "gate",
            "kind": "point",
            "source_event_id": "shared-id-1",
            "kitchen_id": kid,
            "repo": "acme/a",
            "run_id": "run-a",
            "source_time_ns": 1_000,
            "payload": { "message": "from-a" }
        },
        {
            "schema_version": 1,
            "observer": "gate",
            "kind": "point",
            "source_event_id": "shared-id-1",
            "kitchen_id": kid,
            "repo": "acme/b",
            "run_id": "run-b",
            "source_time_ns": 2_000,
            "payload": { "message": "from-b" }
        }
    ]);
    let batch =
        order_up_db::controller_events::decode_batch(&serde_json::to_vec(&raw).unwrap()).unwrap();
    let ack = wdb
        .ingest_controller_events(batch.authorize(ObserverScope::owner(kid)).unwrap())
        .await
        .unwrap();
    assert_eq!(ack.accepted, 2);
    assert_eq!(ack.conflicts, 0);

    // Expired token resolves to None even when revoked_at IS NULL.
    let minted = wdb
        .mint_observer_token(
            order_up_db::controller_events::Observer::Gate,
            "acme/a".to_owned(),
            Some("run-exp".to_owned()),
            Some(1),
            order_up_db::controller_events::TokenCapability::JobEvents,
            Some(60),
        )
        .await
        .unwrap();
    assert!(order_up_db::controller_events::resolve_observer_token(
        wdb.readers(),
        &minted.token,
        wdb.now(),
    )
    .await
    .unwrap()
    .is_some());
    drop(wdb);
    cancel.cancel();
    let _ = writer_handle.await;

    let mut conn = connect_rw(&db_path).await;
    sqlx::query("UPDATE controller_event_tokens SET expires_at = '2020-01-01T00:00:00Z'")
        .execute(&mut conn)
        .await
        .unwrap();
    drop(conn);

    let rdb = OrderUpReadDb::open(&db_path).await.unwrap();
    assert!(
        order_up_db::controller_events::resolve_observer_token(
            rdb.readers(),
            &minted.token,
            time::OffsetDateTime::now_utc(),
        )
        .await
        .unwrap()
        .is_none(),
        "expired token must not resolve"
    );
    rdb.close().await;

    // Roll back 0028 -> 0027 must fail explicitly (no silent OR IGNORE row loss)
    // while multi-repo colliding (observer, source_event_id) rows exist.
    assert!(
        execute(Command {
            action: Action::Down,
            path: db_path.clone(),
            target: Some(27),
            create: false,
            allow_data_loss: true,
            backup: None,
        })
        .await
        .is_err(),
        "0028 rollback must fail instead of silently dropping colliding multi-repo events"
    );

    // Once colliding rows are removed, rollback 0028 -> 0027 and re-apply 0028 succeed cleanly.
    let mut conn = connect_rw(&db_path).await;
    sqlx::query("DELETE FROM controller_events WHERE repo = 'acme/b'")
        .execute(&mut conn)
        .await
        .unwrap();
    drop(conn);

    execute(Command {
        action: Action::Down,
        path: db_path.clone(),
        target: Some(27),
        create: false,
        allow_data_loss: true,
        backup: None,
    })
    .await
    .unwrap();
    execute(Command {
        action: Action::Up,
        path: db_path.clone(),
        target: None,
        create: false,
        allow_data_loss: false,
        backup: None,
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn reserve_tie_breaker_session_is_atomic_and_rejects_uncertain_review_history() {
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("tie-breaker-reserve.sqlite3");

    execute(Command {
        action: Action::Up,
        path: db_path.clone(),
        target: None,
        create: true,
        allow_data_loss: false,
        backup: None,
    })
    .await
    .unwrap();

    let mut conn = connect_rw(&db_path).await;
    for (idx, run_id) in [
        "run-race",
        "run-null",
        "run-arr",
        "run-str",
        "run-missing",
        "run-used-in-round",
        "run-used-middle-layer",
        "run-invalid-prior",
        "run-over-depth",
        "run-carried-missing-prior-head",
        "run-carried-missing-prior-attempt",
        "run-carried-missing-prior-flag",
        "run-carried-malformed-bool-string",
        "run-carried-malformed-head-type",
        "run-carried-malformed-attempt-type",
        "run-carried-nested-malformed-marker",
        "run-dup-carried-forward",
        "run-dup-prior-review-detail",
    ]
    .iter()
    .enumerate()
    {
        sqlx::query(
            "INSERT INTO runs (id, issue_id, identifier, title, instructions, fingerprint, stage, attempt, created, updated)
             VALUES (?, ?, ?, 't', 'i', 'f', 'reviewing', 2, '2026-12-27T00:00:00Z', '2026-12-27T00:00:00Z')",
        )
        .bind(*run_id)
        .bind(900 + idx as i64)
        .bind(format!("LAB-{}", 900 + idx))
        .execute(&mut conn)
        .await
        .unwrap();
    }
    let innermost_clean = "{\"role\":\"review\"}";
    let middle_with_tb = serde_json::json!({
        "role": "review",
        "tie_breaker": { "status": "resolved" },
        "prior_review_detail": innermost_clean,
    })
    .to_string();
    let outer_carrying_middle_tb = serde_json::json!({
        "role": "review",
        "prior_review_detail": middle_with_tb,
    })
    .to_string();
    let invalid_prior_detail = serde_json::json!({
        "role": "review",
        "prior_review_detail": 12345,
    })
    .to_string();
    let mut over_depth_detail = "{\"role\":\"review\"}".to_owned();
    for _ in 0..8 {
        over_depth_detail = serde_json::json!({
            "role": "review",
            "prior_review_detail": over_depth_detail,
        })
        .to_string();
    }
    for (run_id, bad_detail) in [
        ("run-null", Some("null")),
        ("run-arr", Some("[]")),
        ("run-str", Some("\"not-an-object\"")),
        ("run-missing", None),
        (
            "run-used-in-round",
            Some("{\"role\":\"review\",\"tie_breaker\":{\"status\":\"resolved\"}}"),
        ),
        (
            "run-used-middle-layer",
            Some(outer_carrying_middle_tb.as_str()),
        ),
        ("run-invalid-prior", Some(invalid_prior_detail.as_str())),
        ("run-over-depth", Some(over_depth_detail.as_str())),
        (
            "run-carried-missing-prior-head",
            Some("{\"role\":\"review\",\"carried_review_from_head\":\"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa\"}"),
        ),
        (
            "run-carried-missing-prior-attempt",
            Some("{\"role\":\"review\",\"carried_review_from_attempt\":1}"),
        ),
        (
            "run-carried-missing-prior-flag",
            Some("{\"role\":\"review\",\"carried_forward\":true}"),
        ),
        (
            "run-carried-malformed-bool-string",
            Some("{\"role\":\"review\",\"carried_forward\":\"true\"}"),
        ),
        (
            "run-carried-malformed-head-type",
            Some("{\"role\":\"review\",\"carried_review_from_head\":123}"),
        ),
        (
            "run-carried-malformed-attempt-type",
            Some("{\"role\":\"review\",\"carried_review_from_attempt\":\"1\"}"),
        ),
        (
            "run-carried-nested-malformed-marker",
            Some("{\"role\":\"review\",\"prior_review_detail\":\"{\\\"role\\\":\\\"review\\\",\\\"carried_forward\\\":\\\"true\\\"}\"}"),
        ),
        (
            "run-dup-carried-forward",
            Some("{\"role\":\"review\",\"carried_forward\":\"true\",\"carried_forward\":false}"),
        ),
        (
            "run-dup-prior-review-detail",
            Some("{\"role\":\"review\",\"prior_review_detail\":\"{\\\"role\\\":\\\"review\\\",\\\"tie_breaker\\\":{\\\"status\\\":\\\"resolved\\\"}}\",\"prior_review_detail\":\"{\\\"role\\\":\\\"review\\\"}\"}"),
        ),
    ] {
        sqlx::query(
            "INSERT INTO rounds (run_id, attempt, round, kind, outcome, detail, started)
             VALUES (?, 1, 1, 'review', 'changes', ?, '2026-12-27T00:00:00Z')",
        )
        .bind(run_id)
        .bind(bad_detail)
        .execute(&mut conn)
        .await
        .unwrap();
    }
    drop(conn);

    let (wdb, handle) = order_up_db::OrderUpWriteDb::open(&db_path, 32, None)
        .await
        .unwrap();

    let mk_req = |run_id: &str, session: &str| order_up_db::RecordWorkerSessionRequest {
        run_id: run_id.to_owned(),
        attempt: 2,
        role: "tie-breaker".to_owned(),
        session_uuid: session.to_owned(),
        agent_id: None,
        workspace_id: None,
        provider: "gemini".to_owned(),
        model: "gemini-2.5-pro".to_owned(),
        status: "running".to_owned(),
        outcome: None,
    };

    // Two concurrent reservations for the same run with different session UUIDs:
    // exactly one reserves the budget and the competing caller observes BudgetExhausted.
    let (r1, r2) = tokio::join!(
        wdb.reserve_tie_breaker_session(mk_req("run-race", "sess-a")),
        wdb.reserve_tie_breaker_session(mk_req("run-race", "sess-b")),
    );
    let results = [r1.unwrap(), r2.unwrap()];
    assert_eq!(
        results
            .iter()
            .filter(|r| **r == order_up_db::TieBreakerReservation::Reserved)
            .count(),
        1,
        "exactly one competing caller may reserve: {results:?}"
    );
    assert_eq!(
        results
            .iter()
            .filter(|r| **r == order_up_db::TieBreakerReservation::BudgetExhausted)
            .count(),
        1,
        "competing caller must observe BudgetExhausted: {results:?}"
    );
    let sessions = wdb
        .read_handle()
        .run_worker_sessions("run-race")
        .await
        .unwrap();
    assert_eq!(sessions.len(), 1);

    // Structurally invalid / missing / over-depth review round details fail closed as BudgetUncertain.
    for run_id in [
        "run-null",
        "run-arr",
        "run-str",
        "run-missing",
        "run-invalid-prior",
        "run-over-depth",
        "run-carried-missing-prior-head",
        "run-carried-missing-prior-attempt",
        "run-carried-missing-prior-flag",
        "run-carried-malformed-bool-string",
        "run-carried-malformed-head-type",
        "run-carried-malformed-attempt-type",
        "run-carried-nested-malformed-marker",
        "run-dup-carried-forward",
        "run-dup-prior-review-detail",
    ] {
        let res = wdb
            .reserve_tie_breaker_session(mk_req(run_id, "sess-1"))
            .await
            .unwrap();
        assert!(
            matches!(res, order_up_db::TieBreakerReservation::BudgetUncertain(_)),
            "expected BudgetUncertain for {run_id}, got {res:?}"
        );
        assert!(wdb
            .read_handle()
            .run_worker_sessions(run_id)
            .await
            .unwrap()
            .is_empty());
    }

    // Prior review round containing a tie_breaker object (at outermost OR any intermediate
    // carried layer) exhausts budget without inserting a row.
    for run_id in ["run-used-in-round", "run-used-middle-layer"] {
        let used_res = wdb
            .reserve_tie_breaker_session(mk_req(run_id, "sess-2"))
            .await
            .unwrap();
        assert_eq!(
            used_res,
            order_up_db::TieBreakerReservation::BudgetExhausted,
            "expected BudgetExhausted for {run_id}"
        );
        assert!(wdb
            .read_handle()
            .run_worker_sessions(run_id)
            .await
            .unwrap()
            .is_empty());
    }

    drop(wdb);
    let shutdown = tokio_util::sync::CancellationToken::new();
    shutdown.cancel();
    handle.run(shutdown).await.unwrap();
}

#[tokio::test]
async fn migration_0041_admits_tie_breaker_session_usage_and_trace_retrieval() {
    let dir = tempfile::tempdir().unwrap();
    let db_path = dir.path().join("tie-breaker-usage.sqlite3");

    execute(Command {
        action: Action::Up,
        path: db_path.clone(),
        target: None,
        create: true,
        allow_data_loss: false,
        backup: None,
    })
    .await
    .unwrap();

    let (wdb, handle) = order_up_db::OrderUpWriteDb::open(&db_path, 16, None)
        .await
        .unwrap();
    let now = time::OffsetDateTime::now_utc();
    for role in [
        "implement",
        "review",
        "second-review",
        "tie-breaker",
        "advisor",
        "recon",
    ] {
        wdb.record_session_usage(order_up_db::RecordSessionUsageRequest {
            id: Some(format!("run-tb:1:{role}")),
            target_id: "demo".to_owned(),
            run_id: "run-tb".to_owned(),
            attempt: 1,
            role: role.to_owned(),
            provider: "gemini".to_owned(),
            model: "gemini-2.5-pro".to_owned(),
            input_tokens: 100,
            output_tokens: 50,
            cached_tokens: 0,
            cache_write_tokens: 0,
            total_tokens: 150,
            cost_usd: 0.01,
            duration_secs: Some(5),
            tool_calls: 2,
            tool_errors: 0,
            repeated_file_reads: 0,
            files_changed: 1,
            insertions: 10,
            deletions: 2,
            efficiency_rating: None,
            efficiency_suggestions: 0,
            created_at: Some(order_up_core::format_utc_seconds(now)),
        })
        .await
        .unwrap_or_else(|e| panic!("role `{role}` must persist cleanly: {e}"));
    }

    let rows = wdb.run_session_usage("run-tb", 1).await.unwrap();
    assert_eq!(rows.len(), 6);
    assert!(rows.iter().any(|r| r.role == "tie-breaker"));

    // Seed run, provenance, and scored quality grade so `read_trace` returns `session_usage` rows.
    let mut conn = connect_rw(&db_path).await;
    sqlx::query(
        "INSERT INTO runs (id, issue_id, identifier, title, instructions, fingerprint, stage, attempt, target_id, created, updated)
         VALUES ('run-tb', 1, 'LAB-1', 't', 'i', 'fp', 'ready', 1, 'demo', '2026-12-27T00:00:00Z', '2026-12-27T00:01:00Z')",
    )
    .execute(&mut conn)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO run_provenance (run_id, target_id, repository, forge_authority, created_at)
         VALUES ('run-tb', 'demo', 'acme/demo', 'github.com', '2026-12-27T00:00:00Z')",
    )
    .execute(&mut conn)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO post_run_quality_scores
            (id, target_id, repository, forge_authority, run_id, attempt, role, source_event, scorer_id, scorer_version, status, passing_score, evidence_state, run_stage, created_at)
         VALUES ('sc-1', 'demo', 'acme/demo', 'github.com', 'run-tb', 1, 'tie-breaker', 'review_complete', 's1', 'v1', 'scored', 0.8, 'complete', 'ready', '2026-12-27T00:02:00Z')",
    )
    .execute(&mut conn)
    .await
    .unwrap();
    drop(conn);

    let trace = wdb
        .read_handle()
        .execution_trace(&order_up_db::trace::TraceScope {
            target_id: "demo",
            repository: "acme/demo",
            forge_authority: "github.com",
            run_id: "run-tb",
            score_id: "sc-1",
        })
        .await
        .unwrap()
        .expect("trace must resolve");
    let trace_json = serde_json::to_value(&trace).unwrap();
    assert_eq!(trace_json["role"], "tie-breaker");
    let session_roles: Vec<&str> = trace_json["sessions"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|s| s["role"].as_str())
        .collect();
    assert!(
        session_roles.contains(&"tie-breaker"),
        "expected trace sessions to include tie-breaker: {session_roles:?}"
    );

    drop(wdb);
    let shutdown = tokio_util::sync::CancellationToken::new();
    shutdown.cancel();
    handle.run(shutdown).await.unwrap();

    // Refuses a lossy downgrade 0041 -> 0040 while tie-breaker usage rows exist,
    // leaving all 6 rows intact.
    let refused = execute(Command {
        action: Action::Down,
        path: db_path.clone(),
        target: Some(40),
        create: false,
        allow_data_loss: false,
        backup: None,
    })
    .await;
    assert!(
        refused.is_err(),
        "downgrade must refuse silent deletion of tie-breaker usage rows"
    );
    let mut conn = connect_rw(&db_path).await;
    let intact: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM session_usage")
        .fetch_one(&mut conn)
        .await
        .unwrap();
    assert_eq!(intact, 6);
    // Once tie-breaker rows are explicitly cleared, rollback 0041 -> 0040 and
    // re-upgrade 0040 -> 0041 succeed cleanly while preserving the five original roles.
    sqlx::query("DELETE FROM session_usage WHERE role = 'tie-breaker'")
        .execute(&mut conn)
        .await
        .unwrap();
    drop(conn);

    execute(Command {
        action: Action::Down,
        path: db_path.clone(),
        target: Some(40),
        create: false,
        allow_data_loss: false,
        backup: None,
    })
    .await
    .unwrap();
    let mut conn = connect_rw(&db_path).await;
    let remaining: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM session_usage")
        .fetch_one(&mut conn)
        .await
        .unwrap();
    assert_eq!(remaining, 5);
    drop(conn);

    execute(Command {
        action: Action::Up,
        path: db_path,
        target: None,
        create: false,
        allow_data_loss: false,
        backup: None,
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn pending_close_prevents_downgrade() {
    let mut conn = SqliteConnection::connect("sqlite::memory:").await.unwrap();
    let up = include_str!("../migrations/0046_pending_pr_closes.up.sql");
    let down = include_str!("../migrations/0046_pending_pr_closes.down.sql");
    sqlx::raw_sql(up).execute(&mut conn).await.unwrap();
    sqlx::query("INSERT INTO pending_pr_closes VALUES ('acme/demo',42,'run','target','branch')")
        .execute(&mut conn)
        .await
        .unwrap();
    let mut tx = conn.begin().await.unwrap();
    assert!(sqlx::raw_sql(down).execute(&mut *tx).await.is_err());
    tx.rollback().await.unwrap();
    assert_eq!(
        sqlx::query("DELETE FROM pending_pr_closes")
            .execute(&mut conn)
            .await
            .unwrap()
            .rows_affected(),
        1
    );
    sqlx::raw_sql(down).execute(&mut conn).await.unwrap();
}
