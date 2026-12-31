use order_up_db::{
    CompleteLandConflictRecoveryRequest, CompletePublicationRequest, ControllerStore,
    InsertRunRequest, OrderUpWriteDb, RecordTerminalPrRequest, UpdateRunFieldsRequest, MIGRATOR,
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

// An earlier release writes `pr_url` without touching the observation. No
// trigger removes the row, and its parser version is still the current one.
#[tokio::test]
async fn repair_replaces_a_stale_observation_at_the_same_parser_version() {
    let (_dir, db, writer, mut conn) = repair_fixture().await;
    sqlx::query(INSERT_RUN).execute(&mut conn).await.unwrap();
    let first = db.repair_run_pr_observations(None).await.unwrap().unwrap();
    assert_eq!(first.repaired, 1);
    for (url, expected) in [
        (
            Some("https://github.com/acme/repo/pull/2"),
            (1, "parsed", Some("2")),
        ),
        (Some("not a pull request"), (1, "invalid", None)),
        (None, (1, "blank", None)),
        (
            Some("https://github.com/acme/repo/pull/3"),
            (1, "parsed", Some("3")),
        ),
    ] {
        let before = observation(&mut conn).await;
        sqlx::query("UPDATE runs SET pr_url = ?")
            .bind(url)
            .execute(&mut conn)
            .await
            .unwrap();
        assert_eq!(observation(&mut conn).await, before, "nothing invalidates");
        let page = db.repair_run_pr_observations(None).await.unwrap().unwrap();
        assert_eq!((page.scanned, page.repaired), (1, 1), "{url:?}");
        let (version, state, digits) = expected;
        assert_eq!(
            observation(&mut conn).await,
            Some((version, state.to_owned(), digits.map(str::to_owned)))
        );
        let again = db.repair_run_pr_observations(None).await.unwrap().unwrap();
        assert_eq!(again.repaired, 0, "{url:?}");
    }

    // A newer parser's row cannot be checked by this one, so it stays.
    observe_as_newer_parser(&mut conn).await;
    let newer = observation(&mut conn).await;
    sqlx::query("UPDATE runs SET pr_url = NULL")
        .execute(&mut conn)
        .await
        .unwrap();
    let page = db.repair_run_pr_observations(None).await.unwrap().unwrap();
    assert_eq!((page.scanned, page.repaired), (1, 0));
    assert_eq!(observation(&mut conn).await, newer);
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
    // Both rows carry one parser version, so the second insert of the page fails.
    sqlx::query("CREATE UNIQUE INDEX fail_second ON run_pr_observations (parser_version)")
        .execute(&mut conn)
        .await
        .unwrap();
    let err = db.repair_run_pr_observations(None).await.unwrap_err();
    assert!(err.to_string().contains("UNIQUE constraint failed"));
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

async fn set_url(conn: &mut SqliteConnection, url: &str) {
    let req = UpdateRunFieldsRequest {
        run_id: "r".into(),
        pr_url: Some(url.into()),
        ..Default::default()
    };
    ControllerStore::default()
        .update_run_fields(conn, &req, OffsetDateTime::UNIX_EPOCH)
        .await
        .unwrap();
}

/// A row no write of this release can produce, so only removing it clears it.
async fn observe_as_newer_parser(conn: &mut SqliteConnection) {
    sqlx::query("DELETE FROM run_pr_observations")
        .execute(&mut *conn)
        .await
        .unwrap();
    observe(conn).await;
    sqlx::query("UPDATE run_pr_observations SET parser_version = 2")
        .execute(conn)
        .await
        .unwrap();
}

async fn observation(conn: &mut SqliteConnection) -> Option<(i64, String, Option<String>)> {
    sqlx::query_as(
        "SELECT parser_version, state, number_digits FROM run_pr_observations WHERE run_id = 'r'",
    )
    .fetch_optional(conn)
    .await
    .unwrap()
}

fn parsed(version: i64, number: &str) -> Option<(i64, String, Option<String>)> {
    Some((version, "parsed".into(), Some(number.into())))
}

#[tokio::test]
async fn application_writes_replace_an_observation_only_when_url_bytes_change() {
    let mut conn = fresh().await;
    for (before, after) in [
        (
            "https://github.com/acme/repo/pull/1",
            "https://github.com/Acme/repo/pull/1",
        ),
        (
            "https://github.com/acme/repo/pull/1#a\0x",
            "https://github.com/acme/repo/pull/1#a\0y",
        ),
    ] {
        set_url(&mut conn, before).await;
        observe_as_newer_parser(&mut conn).await;
        set_url(&mut conn, before).await;
        assert_eq!(observation(&mut conn).await, parsed(2, "1"), "{before:?}");
        set_url(&mut conn, after).await;
        let replaced = observation(&mut conn).await.unwrap();
        assert_eq!(replaced.0, 1, "{before:?} -> {after:?}");
    }
}

#[tokio::test]
async fn a_url_write_repairs_a_row_left_stale_by_an_earlier_release() {
    let mut conn = fresh().await;
    set_url(&mut conn, "https://github.com/acme/repo/pull/1").await;
    // An earlier release writes the URL and leaves the observation alone.
    sqlx::query("UPDATE runs SET pr_url = 'https://github.com/acme/repo/pull/2'")
        .execute(&mut conn)
        .await
        .unwrap();
    assert_eq!(observation(&mut conn).await, parsed(1, "1"));
    set_url(&mut conn, "https://github.com/acme/repo/pull/2").await;
    assert_eq!(observation(&mut conn).await, parsed(1, "2"));
}

#[tokio::test]
async fn insert_clears_an_orphan_and_delete_cascades() {
    let mut conn = SqliteConnection::connect("sqlite::memory:").await.unwrap();
    MIGRATOR.run(&mut conn).await.unwrap();
    // A connection without foreign keys can leave an observation behind.
    sqlx::query("PRAGMA foreign_keys = OFF")
        .execute(&mut conn)
        .await
        .unwrap();
    observe_as_newer_parser(&mut conn).await;
    ControllerStore::default()
        .insert_run(
            &mut conn,
            &InsertRunRequest {
                run_id: Some("r".into()),
                issue_id: 1,
                identifier: "T-1".into(),
                title: "title".into(),
                instructions: String::new(),
                fingerprint: "fp".into(),
                target_id: "demo".into(),
                profile_hash: String::new(),
                stage_id: String::new(),
                stage_hash: None,
                stage_spec: None,
                task_spec: None,
                feedback_parent: None,
                attach_kind: None,
                initial_stage: "queued".into(),
                initial_summary: String::new(),
            },
            OffsetDateTime::UNIX_EPOCH,
        )
        .await
        .unwrap();
    assert_eq!(
        observation(&mut conn).await,
        Some((1, "blank".into(), None))
    );

    // Application connections enforce foreign keys, which cascade the delete.
    let mut conn = fresh().await;
    observe(&mut conn).await;
    sqlx::query("DELETE FROM run_provenance")
        .execute(&mut conn)
        .await
        .unwrap();
    sqlx::query("DELETE FROM delivery_events")
        .execute(&mut conn)
        .await
        .unwrap();
    sqlx::query("DELETE FROM runs WHERE id = 'r'")
        .execute(&mut conn)
        .await
        .unwrap();
    assert_eq!(count(&mut conn).await, 0);
}

#[tokio::test]
async fn every_url_writer_removes_the_previous_observation() {
    let mut conn = fresh().await;
    let store = ControllerStore::default();
    let now = OffsetDateTime::UNIX_EPOCH;
    let url = |n: u32| format!("https://github.com/acme/repo/pull/{n}");
    sqlx::query("UPDATE runs SET head = 'h'")
        .execute(&mut conn)
        .await
        .unwrap();
    sqlx::query(
        "INSERT INTO rounds (id, run_id, attempt, round, kind, outcome)
         VALUES (1, 'r', 1, 1, 'land_conflict', 'queued')",
    )
    .execute(&mut conn)
    .await
    .unwrap();

    observe_as_newer_parser(&mut conn).await;
    set_url(&mut conn, &url(2)).await;
    assert_eq!(observation(&mut conn).await, parsed(1, "2"));

    observe_as_newer_parser(&mut conn).await;
    let recovery = CompleteLandConflictRecoveryRequest {
        run_id: "r".into(),
        attempt: 1,
        round_id: 1,
        head: "h".into(),
        branch: "topic".into(),
        pr_url: url(3),
        summary: "resolved".into(),
    };
    store
        .complete_land_conflict_recovery(&mut conn, &recovery, now)
        .await
        .unwrap();
    assert_eq!(observation(&mut conn).await, parsed(1, "3"));

    observe_as_newer_parser(&mut conn).await;
    let publication = CompletePublicationRequest {
        run_id: "r".into(),
        pr_url: url(4),
        summary: "published".into(),
    };
    store
        .complete_publication(&mut conn, &publication, now)
        .await
        .unwrap();
    assert_eq!(observation(&mut conn).await, parsed(1, "4"));

    observe_as_newer_parser(&mut conn).await;
    store
        .record_late_abandoned_pr(&mut conn, "r", &url(5), "open", now)
        .await
        .unwrap();
    assert_eq!(observation(&mut conn).await, parsed(1, "5"));

    observe_as_newer_parser(&mut conn).await;
    let terminal = RecordTerminalPrRequest {
        run_id: "r".into(),
        attempt: 1,
        expected_stage: sqlx::query_scalar("SELECT stage FROM runs")
            .fetch_one(&mut conn)
            .await
            .unwrap(),
        expected_pr_url: Some(url(5)),
        merged_head: None,
        terminal_stage: "closed".into(),
        pr_url: url(6),
        opened_at: "2026-01-01T00:00:00Z".into(),
        finished_at: "2026-01-02T00:00:00Z".into(),
    };
    assert!(store
        .record_terminal_pr(&mut conn, &terminal, now)
        .await
        .unwrap());
    assert_eq!(observation(&mut conn).await, parsed(1, "6"));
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
    let url = "https://GitHub.com/Acme/Repo/pull/1";
    let original = Some(url);
    let upgrade = Migrator::with_migrations(
        MIGRATOR
            .iter()
            .filter(|m| m.version <= 41 || m.version >= 43)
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
    set_url(&mut tx, "https://github.com/Acme/Repo/pull/2").await;
    assert_eq!(observation(&mut tx).await, parsed(1, "2"));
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

    set_url(&mut conn, url).await;
    assert_eq!(observation(&mut conn).await, parsed(1, "1"));
    let stored: Option<String> = sqlx::query_scalar("SELECT pr_url FROM runs WHERE id = 'r'")
        .fetch_one(&mut conn)
        .await
        .unwrap();
    assert_eq!(stored.as_deref(), original);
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

    MIGRATOR.run_direct(None, &mut conn, false).await.unwrap();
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
    set_url(&mut conn, "https://github.com/Acme/Repo/pull/2").await;
    assert_eq!(observation(&mut conn).await, parsed(1, "2"));
}

#[tokio::test]
async fn missing_close_table_on_migrated_storage_blocks_publication_changes() {
    let mut conn = fresh().await;
    sqlx::query("DROP TABLE pending_pr_closes")
        .execute(&mut conn)
        .await
        .unwrap();
    let req = UpdateRunFieldsRequest {
        run_id: "r".into(),
        pr_url: Some("https://github.com/acme/repo/pull/9".into()),
        ..Default::default()
    };
    assert!(ControllerStore::default()
        .update_run_fields(&mut conn, &req, OffsetDateTime::UNIX_EPOCH)
        .await
        .is_err());
    assert!(ControllerStore::default()
        .complete_publication(
            &mut conn,
            &CompletePublicationRequest {
                run_id: "r".into(),
                pr_url: "https://github.com/acme/repo/pull/9".into(),
                summary: "Delayed".into(),
            },
            OffsetDateTime::UNIX_EPOCH
        )
        .await
        .is_err());
    let original: String = sqlx::query_scalar("SELECT pr_url FROM runs WHERE id='r'")
        .fetch_one(&mut conn)
        .await
        .unwrap();
    assert_eq!(original, "https://GitHub.com/Acme/Repo/pull/1");
}
