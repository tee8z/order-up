use order_up_db::MIGRATOR;
use sqlx::{Connection, SqliteConnection};

#[tokio::test]
async fn backfill_revisit_rollback_and_reapply_preserve_the_stop() {
    let mut conn = SqliteConnection::connect("sqlite::memory:").await.unwrap();
    MIGRATOR.run(&mut conn).await.unwrap();
    sqlx::query("INSERT INTO runs
        (id, issue_id, identifier, title, instructions, fingerprint, stage, created, updated, summary)
        VALUES ('r', 1, 'T-1', 'title', '', 'fp', 'needs_you', '2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z', 'Keep me')")
        .execute(&mut conn).await.unwrap();

    // Even the first stop has an identity. Revisit the very same stages
    // twice without touching the attempt, timestamp or stop summary.
    let generation = "SELECT MAX(id) FROM delivery_events WHERE run_id='r' AND attempt=1";
    let transitions = "SELECT MAX(rowid) FROM run_transitions WHERE run_id='r'";
    let cycle = "UPDATE runs SET stage='verification_queued';
                 UPDATE runs SET stage='needs_you';";
    let first: i64 = sqlx::query_scalar(generation)
        .fetch_one(&mut conn)
        .await
        .unwrap();
    sqlx::raw_sql(cycle).execute(&mut conn).await.unwrap();
    let second: i64 = sqlx::query_scalar(generation)
        .fetch_one(&mut conn)
        .await
        .unwrap();
    assert!(second > first);
    let backfilled: i64 = sqlx::query_scalar(transitions)
        .fetch_one(&mut conn)
        .await
        .unwrap();

    let mut tx = conn.begin().await.unwrap();
    sqlx::raw_sql(cycle).execute(&mut *tx).await.unwrap();
    tx.rollback().await.unwrap();
    assert_eq!(
        sqlx::query_scalar::<_, i64>(generation)
            .fetch_one(&mut conn)
            .await
            .unwrap(),
        second
    );
    sqlx::raw_sql(cycle).execute(&mut conn).await.unwrap();
    let third: i64 = sqlx::query_scalar(generation)
        .fetch_one(&mut conn)
        .await
        .unwrap();
    assert!(third > second);
    assert_eq!(
        sqlx::query_scalar::<_, i64>(transitions)
            .fetch_one(&mut conn)
            .await
            .unwrap(),
        backfilled
    );
    let summary: String = sqlx::query_scalar("SELECT summary FROM runs WHERE stage = 'needs_you'")
        .fetch_one(&mut conn)
        .await
        .unwrap();
    assert_eq!(summary, "Keep me");
    let stamps: i64 =
        sqlx::query_scalar("SELECT count(DISTINCT stamp) FROM delivery_events WHERE run_id='r'")
            .fetch_one(&mut conn)
            .await
            .unwrap();
    assert_eq!(stamps, 1);
}
