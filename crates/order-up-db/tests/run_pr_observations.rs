use order_up_db::MIGRATOR;
use sqlx::{migrate::Migrator, Connection, SqliteConnection};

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
