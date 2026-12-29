use order_up_db::{
    CompleteLandConflictRecoveryRequest, CompletePublicationRequest, ControllerStore,
    OrderUpWriteDb, RecordTerminalPrRequest, UpdateRunFieldsRequest, MIGRATOR,
};
use sole_writer::Writer;
use sqlx::{migrate::Migrator, sqlite::SqliteConnectOptions, Connection, SqliteConnection};
use tempfile::TempDir;
use time::OffsetDateTime;
use tokio_util::sync::CancellationToken;

const INSERT_RUN: &str = "INSERT INTO runs
    (id, issue_id, identifier, title, instructions, fingerprint, stage, created, updated, pr_url)
    VALUES ('r', 1, 'T-1', 'title', '', 'fp', 'merged', 'created', 'updated',
            'https://GitHub.com/Acme/Repo/pull/1')";

async fn fresh() -> SqliteConnection {
    let mut conn = SqliteConnection::connect("sqlite::memory:").await.unwrap();
    MIGRATOR.run(&mut conn).await.unwrap();
    sqlx::query(INSERT_RUN).execute(&mut conn).await.unwrap();
    conn
}

async fn observe(conn: &mut SqliteConnection) {
    sqlx::query(
        "INSERT INTO run_pr_observations
         (run_id, parser_version, state, observed_authority, repository, route, number_digits)
         VALUES ('r', 1, 'parsed', 'github.com', 'acme/repo', 'pull', '1')",
    )
    .execute(conn)
    .await
    .unwrap();
}

async fn count(conn: &mut SqliteConnection) -> i64 {
    sqlx::query_scalar("SELECT count(*) FROM run_pr_observations")
        .fetch_one(conn)
        .await
        .unwrap()
}

// A separate connection models legacy writers. All repairs go through the real writer.
async fn repair_fixture() -> (TempDir, OrderUpWriteDb, Writer, SqliteConnection) {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("runs.sqlite3");
    let (db, writer) = OrderUpWriteDb::open(&path, 16, None).await.unwrap();
    let conn = SqliteConnection::connect_with(&SqliteConnectOptions::new().filename(&path))
        .await
        .unwrap();
    (dir, db, writer, conn)
}

async fn close_writer(writer: Writer) {
    let shutdown = CancellationToken::new();
    shutdown.cancel();
    writer.run(shutdown).await.unwrap();
}

#[tokio::test]
async fn repair_bounds_current_pages_and_wraps_after_interruption_and_old_writes() {
    let (_dir, db, writer, mut conn) = repair_fixture().await;
    let empty = db.repair_run_pr_observations(None).await.unwrap().unwrap();
    assert_eq!((empty.scanned, empty.repaired, empty.next), (0, 0, None));
    sqlx::query(
        "WITH RECURSIVE seq(n) AS (VALUES(1) UNION ALL SELECT n+1 FROM seq WHERE n<33)
         INSERT INTO runs (rowid,id,issue_id,identifier,title,instructions,fingerprint,stage,created,updated)
         SELECT n-2, 'r'||n, n, 'T-'||n, 'title', '', 'fp'||n, 'merged', 'c', 'u' FROM seq",
    )
    .execute(&mut conn)
    .await
    .unwrap();
    let first = db.repair_run_pr_observations(None).await.unwrap().unwrap();
    assert_eq!((first.scanned, first.repaired), (32, 32));
    assert!(first.next.is_some());
    // Losing the cursor cannot scan past the first page to find a missing row.
    let replay = db.repair_run_pr_observations(None).await.unwrap().unwrap();
    assert_eq!(
        (replay.scanned, replay.repaired, replay.next),
        (32, 0, first.next)
    );
    sqlx::query("UPDATE runs SET pr_url = 'https://github.com/Acme/Repo/pull/9' WHERE id = 'r1'")
        .execute(&mut conn)
        .await
        .unwrap();
    sqlx::query(INSERT_RUN).execute(&mut conn).await.unwrap();
    let tail = db
        .repair_run_pr_observations(first.next)
        .await
        .unwrap()
        .unwrap();
    assert_eq!((tail.scanned, tail.repaired, tail.next), (1, 1, None));
    let wrap = db
        .repair_run_pr_observations(tail.next)
        .await
        .unwrap()
        .unwrap();
    assert_eq!((wrap.scanned, wrap.repaired), (32, 1));
    let end = db
        .repair_run_pr_observations(wrap.next)
        .await
        .unwrap()
        .unwrap();
    assert_eq!((end.scanned, end.repaired, end.next), (2, 1, None));
    let intact: bool = sqlx::query_scalar(
        "SELECT o.number_digits = '9' AND r.pr_url = 'https://github.com/Acme/Repo/pull/9'
            AND r.created = 'c' AND r.updated = 'u'
            AND (SELECT count(*) FROM delivery_events) = 34
            AND NOT EXISTS (SELECT 1 FROM run_provenance)
         FROM runs r JOIN run_pr_observations o ON o.run_id = r.id WHERE r.id = 'r1'",
    )
    .fetch_one(&mut conn)
    .await
    .unwrap();
    assert!(intact);
    close_writer(writer).await;
}

#[tokio::test]
async fn repair_skips_stale_identity_storage_bytes_and_newer_observations() {
    let (_dir, db, writer, mut conn) = repair_fixture().await;
    sqlx::query(
        "WITH seed(n, id, url) AS (VALUES
            (1, 'first', NULL), (2, 'deleted', NULL), (3, 'renamed', NULL),
            (4, 'nullable', NULL), (5, 'type', 'x'), (6, 'suffix', 'x'||char(0)||'a'),
            (7, 'newer', NULL), (8, 'web', char(11)||'https://A'||char(160)||
                'B/Org/Repo/pulls/18446744073709551616'))
         INSERT INTO runs (rowid,id,issue_id,identifier,title,instructions,fingerprint,stage,created,updated,pr_url)
         SELECT n, id, n, 'T-'||n, 'title', '', id, 'merged', 'c', 'u', url FROM seed",
    )
    .execute(&mut conn)
    .await
    .unwrap();
    // Inject changes after the page snapshot inside the same transaction.
    sqlx::query(
        "CREATE TRIGGER change_page AFTER INSERT ON run_pr_observations
         WHEN NEW.run_id = 'first' BEGIN
            DELETE FROM runs WHERE id = 'deleted';
            UPDATE runs SET id = 'changed' WHERE id = 'renamed';
            UPDATE runs SET pr_url = '' WHERE id = 'nullable';
            UPDATE runs SET pr_url = CAST(pr_url AS BLOB) WHERE id = 'type';
            UPDATE runs SET pr_url = 'x'||char(0)||'b' WHERE id = 'suffix';
            INSERT INTO run_pr_observations (run_id, parser_version, state)
                VALUES ('newer', 2, 'blank');
         END",
    )
    .execute(&mut conn)
    .await
    .unwrap();
    let page = db.repair_run_pr_observations(None).await.unwrap().unwrap();
    assert_eq!((page.scanned, page.repaired, page.next), (8, 2, None));
    let observed: Vec<(String, i64, String)> = sqlx::query_as(
        "SELECT run_id, parser_version, state FROM run_pr_observations ORDER BY run_id",
    )
    .fetch_all(&mut conn)
    .await
    .unwrap();
    assert_eq!(
        observed,
        [
            ("first".to_owned(), 1, "blank".to_owned()),
            ("newer".to_owned(), 2, "blank".to_owned()),
            ("web".to_owned(), 1, "parsed".to_owned()),
        ]
    );
    let digits: String = sqlx::query_scalar(
        "SELECT number_digits FROM run_pr_observations
         WHERE run_id = 'web' AND observed_authority = 'a'||char(160)||'b'",
    )
    .fetch_one(&mut conn)
    .await
    .unwrap();
    assert_eq!(digits, "18446744073709551616");
    let next = db.repair_run_pr_observations(None).await.unwrap().unwrap();
    assert_eq!((next.scanned, next.repaired), (7, 4));
    close_writer(writer).await;
}

#[tokio::test]
async fn repair_rolls_back_the_whole_page_and_tolerates_an_absent_table() {
    let (_dir, db, writer, mut conn) = repair_fixture().await;
    sqlx::query(INSERT_RUN).execute(&mut conn).await.unwrap();
    sqlx::query(
        "INSERT INTO runs (id,issue_id,identifier,title,instructions,fingerprint,stage,created,updated)
         VALUES ('second', 2, 'T-2', 'title', '', 'other', 'merged', 'c', 'u')",
    )
    .execute(&mut conn)
    .await
    .unwrap();
    sqlx::query(
        "CREATE TRIGGER fail_second BEFORE INSERT ON run_pr_observations
         WHEN NEW.run_id = 'second' AND EXISTS (SELECT 1 FROM run_pr_observations WHERE run_id = 'r')
         BEGIN SELECT RAISE(ABORT, 'forced page failure'); END",
    )
    .execute(&mut conn)
    .await
    .unwrap();
    let err = db.repair_run_pr_observations(None).await.unwrap_err();
    assert!(err.to_string().contains("forced page failure"));
    assert_eq!(count(&mut conn).await, 0);
    MIGRATOR.undo(&mut conn, 43 - 1).await.unwrap();
    assert!(db.repair_run_pr_observations(None).await.unwrap().is_none());
    close_writer(writer).await;
}

#[tokio::test]
async fn field_updates_observe_final_bytes_without_backfilling_or_downgrading() {
    let mut conn = fresh().await;
    let store = ControllerStore::default();
    let now = OffsetDateTime::UNIX_EPOCH;
    let mut req = UpdateRunFieldsRequest {
        run_id: "r".into(),
        summary: Some("progress".into()),
        ..Default::default()
    };
    store.update_run_fields(&mut conn, &req, now).await.unwrap();
    assert_eq!(count(&mut conn).await, 0);
    observe(&mut conn).await;
    sqlx::query("UPDATE run_pr_observations SET parser_version = 2")
        .execute(&mut conn)
        .await
        .unwrap();
    req.pr_url = Some("https://GitHub.com/Acme/Repo/pull/1".into());
    store.update_run_fields(&mut conn, &req, now).await.unwrap();
    let version: i64 = sqlx::query_scalar("SELECT parser_version FROM run_pr_observations")
        .fetch_one(&mut conn)
        .await
        .unwrap();
    assert_eq!(version, 2);

    for (url, expected) in [
        (" \x0b\t", "blank"),
        ("https://a@host/a/b/pull/2", "invalid"),
        ("https://a\x7fb/a/b/pull/2", "invalid"),
        ("https://host/a/b/pull/2#x\0y", "invalid"),
    ] {
        req.pr_url = Some(url.into());
        store.update_run_fields(&mut conn, &req, now).await.unwrap();
        let row: (String, String) = sqlx::query_as(
            "SELECT r.pr_url, o.state FROM runs r JOIN run_pr_observations o ON o.run_id = r.id",
        )
        .fetch_one(&mut conn)
        .await
        .unwrap();
        assert_eq!(row, (url.to_owned(), expected.to_owned()));
    }

    // Read after the statement, even when the caller's input was different.
    sqlx::query(
        "CREATE TRIGGER rewrite_url AFTER UPDATE OF pr_url ON runs WHEN NEW.pr_url = 'rewrite'
         BEGIN UPDATE runs SET pr_url = char(11) || 'https://A' || char(160) ||
             'B:8443/Org/Repo/-/merge_requests/18446744073709551616/files?x'
             WHERE id = NEW.id; END",
    )
    .execute(&mut conn)
    .await
    .unwrap();
    req.pr_url = Some("rewrite".into());
    store.update_run_fields(&mut conn, &req, now).await.unwrap();
    let observed: bool = sqlx::query_scalar(
        "SELECT state = 'parsed' AND parser_version = 1 AND observed_authority = ?
             AND repository = 'org/repo' AND route = 'mr' AND number_digits = '18446744073709551616'
             AND (SELECT count(*) FROM delivery_events) = 1
             AND NOT EXISTS (SELECT 1 FROM run_provenance)
         FROM run_pr_observations WHERE run_id = 'r'",
    )
    .bind("a\u{a0}b:8443")
    .fetch_one(&mut conn)
    .await
    .unwrap();
    assert!(observed);
}

#[tokio::test]
async fn legacy_storage_does_not_block_field_writes() {
    let mut conn = fresh().await;
    let store = ControllerStore::default();
    let now = OffsetDateTime::UNIX_EPOCH;
    let mut req = UpdateRunFieldsRequest {
        run_id: "r".into(),
        ..Default::default()
    };
    sqlx::query(
        "CREATE TRIGGER legacy_url AFTER UPDATE OF pr_url ON runs
         WHEN NEW.pr_url IN ('blob', 'text')
         BEGIN UPDATE runs SET pr_url = CASE NEW.pr_url
             WHEN 'blob' THEN x'ff' ELSE CAST(x'ff' AS TEXT) END WHERE id = NEW.id; END",
    )
    .execute(&mut conn)
    .await
    .unwrap();
    for kind in ["blob", "text"] {
        req.pr_url = Some(kind.into());
        store.update_run_fields(&mut conn, &req, now).await.unwrap();
        let preserved: bool = sqlx::query_scalar(
            "SELECT typeof(pr_url) = ? AND hex(pr_url) = 'FF' AND state = 'invalid'
             FROM runs r JOIN run_pr_observations o ON o.run_id = r.id",
        )
        .bind(kind)
        .fetch_one(&mut conn)
        .await
        .unwrap();
        assert!(preserved);
    }
    // Leave all versions below 0043 alone, including any intervening migration.
    MIGRATOR.undo(&mut conn, 43 - 1).await.unwrap();
    req.pr_url = Some("https://github.com/acme/repo/pull/9".into());
    store.update_run_fields(&mut conn, &req, now).await.unwrap();
    let url: Option<String> = sqlx::query_scalar("SELECT pr_url FROM runs WHERE id = 'r'")
        .fetch_one(&mut conn)
        .await
        .unwrap();
    assert_eq!(url, req.pr_url);
}

async fn observed_number(conn: &mut SqliteConnection) -> String {
    sqlx::query_scalar(
        "SELECT number_digits FROM run_pr_observations
         WHERE run_id = 'r' AND state = 'parsed' AND repository = 'acme/repo' AND route = 'pull'",
    )
    .fetch_one(conn)
    .await
    .unwrap()
}

#[tokio::test]
async fn publication_late_and_terminal_writes_observe_only_accepted_changes() {
    let mut conn = fresh().await;
    let store = ControllerStore::default();
    let now = OffsetDateTime::UNIX_EPOCH;
    store
        .complete_publication(
            &mut conn,
            &CompletePublicationRequest {
                run_id: "r".into(),
                pr_url: "https://github.com/Acme/Repo/pull/2".into(),
                summary: "published".into(),
            },
            now,
        )
        .await
        .unwrap();
    assert_eq!(observed_number(&mut conn).await, "2");
    let late = "https://github.com/Acme/Repo/pulls/3";
    store
        .record_late_abandoned_pr(&mut conn, "r", late, "open", now)
        .await
        .unwrap();
    assert_eq!(observed_number(&mut conn).await, "3");
    // Simulate an unobserved legacy row. A rejected write must leave it alone.
    sqlx::query("DELETE FROM run_pr_observations")
        .execute(&mut conn)
        .await
        .unwrap();
    let mut terminal = RecordTerminalPrRequest {
        run_id: "r".into(),
        attempt: 1,
        expected_stage: "pr_open".into(),
        expected_pr_url: None,
        merged_head: None,
        terminal_stage: "closed".into(),
        pr_url: "https://github.com/Acme/Repo/pull/4".into(),
        opened_at: "2026-01-01T00:00:00Z".into(),
        finished_at: "2026-01-02T00:00:00Z".into(),
    };
    assert!(!store
        .record_terminal_pr(&mut conn, &terminal, now)
        .await
        .unwrap());
    assert_eq!(count(&mut conn).await, 0);
    terminal.expected_pr_url = Some(late.into());
    assert!(store
        .record_terminal_pr(&mut conn, &terminal, now)
        .await
        .unwrap());
    assert_eq!(observed_number(&mut conn).await, "4");
    let event: (String, String) = sqlx::query_as(
        "SELECT pr_url, stamp FROM delivery_events WHERE run_id = 'r' AND stage = 'closed'",
    )
    .fetch_one(&mut conn)
    .await
    .unwrap();
    assert_eq!(event, (terminal.pr_url, terminal.finished_at));
}

#[tokio::test]
async fn conflict_recovery_observes_the_run_update_not_just_the_closed_round() {
    let mut conn = fresh().await;
    let store = ControllerStore::default();
    sqlx::query("UPDATE runs SET head = 'h' WHERE id = 'r'")
        .execute(&mut conn)
        .await
        .unwrap();
    for (round_id, attempt) in [(1, 2), (2, 1)] {
        sqlx::query(
            "INSERT INTO rounds (id, run_id, attempt, round, kind, outcome)
             VALUES (?, 'r', ?, ?, 'land_conflict', 'queued')",
        )
        .bind(round_id)
        .bind(attempt)
        .bind(round_id)
        .execute(&mut conn)
        .await
        .unwrap();
        let req = CompleteLandConflictRecoveryRequest {
            run_id: "r".into(),
            attempt,
            round_id,
            head: "h".into(),
            branch: "topic".into(),
            pr_url: "https://github.com/acme/repo/pull/5".into(),
            summary: "resolved".into(),
        };
        // The round closes in both cases, but only attempt 1 updates the run.
        assert!(store
            .complete_land_conflict_recovery(&mut conn, &req, OffsetDateTime::UNIX_EPOCH)
            .await
            .unwrap());
        if attempt == 2 {
            assert_eq!(count(&mut conn).await, 0);
        } else {
            assert_eq!(observed_number(&mut conn).await, "5");
        }
    }
}

#[tokio::test]
async fn observations_require_complete_lexical_fields_without_bounding_the_number() {
    let mut conn = fresh().await;
    observe(&mut conn).await;
    for sql in [
        "UPDATE run_pr_observations SET parser_version = 0",
        "UPDATE run_pr_observations SET state = 'unknown'",
        "UPDATE run_pr_observations SET state = 'blank', repository = NULL,
         route = NULL, number_digits = NULL",
        "UPDATE run_pr_observations SET state = 'invalid', observed_authority = NULL,
         repository = NULL, route = NULL",
        "UPDATE run_pr_observations SET observed_authority = NULL",
        "UPDATE run_pr_observations SET observed_authority = ''",
        "UPDATE run_pr_observations SET observed_authority = 'user@github.com'",
        "UPDATE run_pr_observations SET observed_authority = 'GitHub.com'",
        "UPDATE run_pr_observations SET observed_authority = 'git hub.com'",
        "UPDATE run_pr_observations SET repository = NULL",
        "UPDATE run_pr_observations SET repository = 'acme/'",
        "UPDATE run_pr_observations SET repository = 'acme/repo/other'",
        "UPDATE run_pr_observations SET repository = 'Acme/repo'",
        "UPDATE run_pr_observations SET route = NULL",
        "UPDATE run_pr_observations SET route = 'other'",
        "UPDATE run_pr_observations SET number_digits = NULL",
        "UPDATE run_pr_observations SET number_digits = ''",
        "UPDATE run_pr_observations SET number_digits = '0'",
        "UPDATE run_pr_observations SET number_digits = '01'",
        "UPDATE run_pr_observations SET number_digits = '1x'",
        "UPDATE run_pr_observations SET number_digits = '1' || char(0) || '2'",
    ] {
        let err = sqlx::query(sql).execute(&mut conn).await.unwrap_err();
        assert!(
            err.as_database_error()
                .is_some_and(|e| e.message().contains("CHECK constraint failed")),
            "{sql}: {err}"
        );
    }

    // Both can occupy a web LIMIT slot before final PrRef validation.
    let digits = "9".repeat(256);
    sqlx::query(
        "UPDATE run_pr_observations SET number_digits = ?, route = 'mr', observed_authority = ?",
    )
    .bind(&digits)
    .bind("git\u{a0}hub.com")
    .execute(&mut conn)
    .await
    .unwrap();
    let stored: String = sqlx::query_scalar("SELECT number_digits FROM run_pr_observations")
        .fetch_one(&mut conn)
        .await
        .unwrap();
    assert_eq!(stored, digits);

    for state in ["blank", "invalid"] {
        sqlx::query(
            "UPDATE run_pr_observations SET state = ?, observed_authority = NULL,
             repository = NULL, route = NULL, number_digits = NULL",
        )
        .bind(state)
        .execute(&mut conn)
        .await
        .unwrap();
    }
}

#[tokio::test]
async fn legacy_updates_invalidate_only_on_exact_url_or_identity_change() {
    let mut conn = fresh().await;
    for (before, after) in [
        (None, Some("")),
        (Some(""), None),
        (Some("A"), Some("a")),
        (Some("a\0x"), Some("a\0y")),
    ] {
        sqlx::query("UPDATE runs SET pr_url = ?")
            .bind(before)
            .execute(&mut conn)
            .await
            .unwrap();
        observe(&mut conn).await;
        sqlx::query("UPDATE runs SET id = id, pr_url = ?, summary = 'new'")
            .bind(before)
            .execute(&mut conn)
            .await
            .unwrap();
        assert_eq!(count(&mut conn).await, 1);
        sqlx::query("UPDATE runs SET pr_url = ?")
            .bind(after)
            .execute(&mut conn)
            .await
            .unwrap();
        assert_eq!(count(&mut conn).await, 0, "{before:?} -> {after:?}");
    }

    observe(&mut conn).await;
    sqlx::query("UPDATE runs SET pr_url = CAST(pr_url AS BLOB)")
        .execute(&mut conn)
        .await
        .unwrap();
    assert_eq!(count(&mut conn).await, 0);
    observe(&mut conn).await;
    sqlx::query("UPDATE runs SET id = 'new'")
        .execute(&mut conn)
        .await
        .unwrap();
    assert_eq!(count(&mut conn).await, 0);
}

#[tokio::test]
async fn insert_same_id_replace_and_delete_invalidate_without_recursive_triggers_or_foreign_keys() {
    let mut conn = fresh().await;
    sqlx::raw_sql("PRAGMA recursive_triggers = OFF; PRAGMA foreign_keys = OFF;")
        .execute(&mut conn)
        .await
        .unwrap();
    for pragma in ["PRAGMA recursive_triggers", "PRAGMA foreign_keys"] {
        let enabled: i64 = sqlx::query_scalar(pragma)
            .fetch_one(&mut conn)
            .await
            .unwrap();
        assert_eq!(enabled, 0);
    }
    observe(&mut conn).await;
    sqlx::query("INSERT OR REPLACE INTO runs SELECT * FROM runs WHERE id = 'r'")
        .execute(&mut conn)
        .await
        .unwrap();
    assert_eq!(count(&mut conn).await, 0);
    observe(&mut conn).await;
    sqlx::query("DELETE FROM runs WHERE id = 'r'")
        .execute(&mut conn)
        .await
        .unwrap();
    assert_eq!(count(&mut conn).await, 0);

    // Even an orphan left by a legacy connection cannot bind to a reused ID.
    observe(&mut conn).await;
    sqlx::query(INSERT_RUN).execute(&mut conn).await.unwrap();
    assert_eq!(count(&mut conn).await, 0);
}

async fn assert_evidence(conn: &mut SqliteConnection, url: Option<&str>) {
    let intact: bool = sqlx::query_scalar(
        "SELECT (SELECT count(*) FROM runs) = 1
            AND (SELECT count(*) FROM delivery_events) = 1
            AND (SELECT count(*) FROM run_provenance) = 1
            AND EXISTS (
                SELECT 1 FROM runs r
                JOIN delivery_events e ON e.run_id = r.id
                JOIN run_provenance p ON p.run_id = r.id
                WHERE r.id = 'r' AND r.created = 'created' AND r.updated = 'updated'
                  AND r.stage = 'merged' AND r.pr_url IS ?
                  AND e.stage = r.stage AND e.attempt = 1 AND e.stamp = r.created
                  AND e.pr_url = 'https://GitHub.com/Acme/Repo/pull/1'
                  AND p.target_id = r.target_id AND p.repository = 'acme/repo'
                  AND p.forge_authority = 'github.com' AND p.created_at = 'recorded'
            )",
    )
    .bind(url)
    .fetch_one(conn)
    .await
    .unwrap();
    assert!(intact);
}

#[tokio::test]
async fn upgrade_legacy_write_rollback_down_and_reapply_preserve_evidence() {
    let mut conn = SqliteConnection::connect("sqlite::memory:").await.unwrap();
    // Exercise 41 -> 43 independently of any intervening migration.
    let mut legacy = Migrator::with_migrations(
        MIGRATOR
            .iter()
            .filter(|m| m.version <= 41)
            .cloned()
            .collect(),
    );
    legacy.run(&mut conn).await.unwrap();
    sqlx::query(INSERT_RUN).execute(&mut conn).await.unwrap();
    sqlx::query(
        "INSERT INTO run_provenance (run_id, target_id, repository, forge_authority, created_at)
         VALUES ('r', 'demo', 'acme/repo', 'github.com', 'recorded')",
    )
    .execute(&mut conn)
    .await
    .unwrap();
    let original = Some("https://GitHub.com/Acme/Repo/pull/1");
    let upgrade = Migrator::with_migrations(
        MIGRATOR
            .iter()
            .filter(|m| m.version <= 41 || m.version == 43)
            .cloned()
            .collect(),
    );
    upgrade.run(&mut conn).await.unwrap();
    assert_eq!(count(&mut conn).await, 0);
    assert_evidence(&mut conn, original).await;
    observe(&mut conn).await;

    // Mirror the older writer's compatible-migration startup path.
    let description: String =
        sqlx::query_scalar("SELECT description FROM _sqlx_migrations WHERE version = 43")
            .fetch_one(&mut conn)
            .await
            .unwrap();
    assert!(description.starts_with(order_up_db::migrations::COMPATIBLE));
    legacy
        .set_ignore_missing(true)
        .run(&mut conn)
        .await
        .unwrap();
    let mut tx = conn.begin().await.unwrap();
    sqlx::query("UPDATE runs SET pr_url = NULL WHERE id = 'r'")
        .execute(&mut *tx)
        .await
        .unwrap();
    assert_eq!(count(&mut tx).await, 0);
    tx.rollback().await.unwrap();
    assert_eq!(count(&mut conn).await, 1);
    assert_evidence(&mut conn, original).await;

    upgrade.undo(&mut conn, 41).await.unwrap();
    let objects: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM sqlite_schema WHERE name GLOB 'run_pr_observations*'",
    )
    .fetch_one(&mut conn)
    .await
    .unwrap();
    assert_eq!(objects, 0);
    assert_evidence(&mut conn, original).await;
    sqlx::query("UPDATE runs SET pr_url = NULL WHERE id = 'r'")
        .execute(&mut conn)
        .await
        .unwrap();
    upgrade.run(&mut conn).await.unwrap();
    assert_eq!(count(&mut conn).await, 0);
    assert_evidence(&mut conn, None).await;

    sqlx::query(
        "INSERT INTO run_pr_observations (run_id, parser_version, state) VALUES ('r', 1, 'blank')",
    )
    .execute(&mut conn)
    .await
    .unwrap();
    assert_eq!(count(&mut conn).await, 1);
    sqlx::query("UPDATE runs SET pr_url = ? WHERE id = 'r'")
        .bind(original)
        .execute(&mut conn)
        .await
        .unwrap();
    assert_eq!(count(&mut conn).await, 0);
    assert_evidence(&mut conn, original).await;
}

#[tokio::test]
async fn migrator_fills_41_after_43_without_losing_observations_or_invalidation() {
    const VERSIONS: &str =
        "SELECT version FROM _sqlx_migrations WHERE version IN (41, 43) ORDER BY version";
    const TIE_BREAKER: &str = "INSERT INTO session_usage
        (id, target_id, run_id, attempt, role, provider, model, created_at)
        VALUES ('session', 'demo', 'r', 1, 'tie-breaker', 'provider', 'model', 'created')";

    let mut conn = SqliteConnection::connect("sqlite::memory:").await.unwrap();
    let with_gap = Migrator::with_migrations(
        MIGRATOR
            .iter()
            .filter(|m| m.version <= 40 || m.version == 43)
            .cloned()
            .collect(),
    );
    with_gap.run(&mut conn).await.unwrap();
    sqlx::query(INSERT_RUN).execute(&mut conn).await.unwrap();
    observe(&mut conn).await;
    let before: Vec<i64> = sqlx::query_scalar(VERSIONS)
        .fetch_all(&mut conn)
        .await
        .unwrap();
    assert_eq!(before, [43]);
    let err = sqlx::query(TIE_BREAKER)
        .execute(&mut conn)
        .await
        .unwrap_err();
    assert!(
        err.as_database_error()
            .is_some_and(|e| e.message().contains("CHECK constraint failed")),
        "{err}"
    );

    MIGRATOR
        .run_direct(Some(43), &mut conn, false)
        .await
        .unwrap();
    let after: Vec<i64> = sqlx::query_scalar(VERSIONS)
        .fetch_all(&mut conn)
        .await
        .unwrap();
    assert_eq!(after, [41, 43]);
    let inserted = sqlx::query(TIE_BREAKER).execute(&mut conn).await.unwrap();
    assert_eq!(inserted.rows_affected(), 1);
    let digits: String = sqlx::query_scalar(
        "SELECT number_digits FROM run_pr_observations WHERE run_id = 'r' AND state = 'parsed'",
    )
    .fetch_one(&mut conn)
    .await
    .unwrap();
    assert_eq!(digits, "1");
    sqlx::query("UPDATE runs SET pr_url = NULL WHERE id = 'r'")
        .execute(&mut conn)
        .await
        .unwrap();
    assert_eq!(count(&mut conn).await, 0);
}
