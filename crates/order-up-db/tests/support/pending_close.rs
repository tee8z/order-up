use order_up_db::{AdmitAutoReviseRunRequest, AutoReviseAdmitOutcome, OrderUpWriteDb};
use sqlx::SqliteConnection;

async fn snapshot(
    conn: &mut SqliteConnection,
) -> ((i64, i64, i64, i64, i64), Vec<(String, String)>) {
    let counts = sqlx::query_as(
        "SELECT (SELECT count(*) FROM runs), (SELECT count(*) FROM run_tasks),
                (SELECT count(*) FROM land_queue), (SELECT count(*) FROM git_queue),
                (SELECT count(*) FROM pending_pr_closes)",
    )
    .fetch_one(&mut *conn)
    .await
    .unwrap();
    // Includes the revision budget and the single-use Active CI authorization.
    let settings = sqlx::query_as("SELECT key, value FROM settings ORDER BY key")
        .fetch_all(conn)
        .await
        .unwrap();
    (counts, settings)
}

// Reopen the writer with just one matching identity at a time. No process-local
// lock survives the restart. The caller checks successful admission afterwards.
pub async fn assert_held_after_restart(
    dir: &tempfile::TempDir,
    conn: &mut SqliteConnection,
    parent: &str,
    number: i64,
    branch: &str,
    make_request: impl Fn() -> AdmitAutoReviseRunRequest,
) {
    for (run, repo, pr, target, source) in [
        (parent, "other/app", 99, "other", "order-up/other"),
        ("peer", "ACME/Demo", number, "other", "order-up/other"),
        ("peer", "other/app", 99, "demo", branch),
    ] {
        sqlx::query(
            "INSERT INTO pending_pr_closes(run_id, repository, pr_number, target_id, branch)
             VALUES (?, ?, ?, ?, ?)",
        )
        .bind(run)
        .bind(repo)
        .bind(pr)
        .bind(target)
        .bind(source)
        .execute(&mut *conn)
        .await
        .unwrap();
        let path = dir.path().join("runs.sqlite3");
        let (db, writer) = OrderUpWriteDb::open(&path, 32, None).await.unwrap();
        let before = snapshot(conn).await;
        assert_eq!(
            db.admit_auto_revise_run(make_request()).await.unwrap(),
            AutoReviseAdmitOutcome::ParentStale,
            "{run} {repo}#{pr} {target} {source}"
        );
        assert_eq!(snapshot(conn).await, before);
        super::close_writer(writer).await;
        drop(db);
        sqlx::query("DELETE FROM pending_pr_closes WHERE run_id = ?")
            .bind(run)
            .execute(&mut *conn)
            .await
            .unwrap();
    }
}
