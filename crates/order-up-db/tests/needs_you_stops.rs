use order_up_db::MIGRATOR;
use sqlx::{migrate::Migrator, Connection, SqliteConnection};

#[tokio::test]
async fn backfill_revisit_rollback_and_reapply_preserve_the_stop() {
    let mut conn = SqliteConnection::connect("sqlite::memory:").await.unwrap();
    let legacy = Migrator::with_migrations(
        MIGRATOR
            .iter()
            .filter(|m| m.version <= 43)
            .cloned()
            .collect(),
    );
    legacy.run(&mut conn).await.unwrap();
    sqlx::query("INSERT INTO runs
        (id, issue_id, identifier, title, instructions, fingerprint, stage, created, updated, summary)
        VALUES ('r', 1, 'T-1', 'title', '', 'fp', 'needs_you', 'created', 'updated', 'Keep me')")
        .execute(&mut conn).await.unwrap();
    MIGRATOR.run(&mut conn).await.unwrap();
    let generation = "SELECT generation FROM needs_you_stops WHERE run_id = 'r'";
    let old: i64 = sqlx::query_scalar(generation)
        .fetch_one(&mut conn)
        .await
        .unwrap();
    sqlx::raw_sql(
        "UPDATE needs_you_stops SET lookup_issue = 'pr_not_found';
        UPDATE runs SET stage = 'verification_queued';
        UPDATE runs SET stage = 'needs_you';",
    )
    .execute(&mut conn)
    .await
    .unwrap();
    let new: i64 = sqlx::query_scalar(generation)
        .fetch_one(&mut conn)
        .await
        .unwrap();
    assert!(new > old);
    MIGRATOR.undo(&mut conn, 43).await.unwrap();
    let summary: String = sqlx::query_scalar("SELECT summary FROM runs WHERE stage = 'needs_you'")
        .fetch_one(&mut conn)
        .await
        .unwrap();
    assert_eq!(summary, "Keep me");
    MIGRATOR.run(&mut conn).await.unwrap();
    let count: i64 =
        sqlx::query_scalar("SELECT count(*) FROM needs_you_stops WHERE lookup_issue IS NULL")
            .fetch_one(&mut conn)
            .await
            .unwrap();
    assert_eq!(count, 1);
}
