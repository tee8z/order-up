//! The schema takes no new triggers. Also covers removing the three that
//! migration 0043 added, on every upgrade and downgrade path.

use order_up_db::{
    migrations::{execute, Action, Command},
    MIGRATOR,
};
use sqlx::{migrate::Migrator, sqlite::SqliteConnectOptions, Connection, SqliteConnection};
use std::path::Path;
use tempfile::TempDir;

/// Triggers that predate the rule. Do not add to this list.
const EXISTING: [(&str, &str); 12] = [
    ("buzz_build_fence", "buzz_intents"),
    ("buzz_claim_fence", "buzz_claim_attempts"),
    ("buzz_review_active_land", "publication_claims"),
    ("buzz_review_claim", "buzz_claim_attempts"),
    ("buzz_review_draft_only", "land_queue"),
    ("buzz_review_intent", "buzz_intents"),
    ("delivery_start", "runs"),
    ("delivery_transition", "runs"),
    ("first_decision_delivery", "settings"),
    ("first_owner_call", "delivery_events"),
    ("record_stage", "runs"),
    ("trg_controller_events_job_obs_pending", "controller_events"),
];

async fn connect(path: &Path) -> SqliteConnection {
    SqliteConnection::connect_with(
        &SqliteConnectOptions::new()
            .filename(path)
            .create_if_missing(true),
    )
    .await
    .unwrap()
}

async fn triggers(conn: &mut SqliteConnection) -> Vec<(String, String)> {
    sqlx::query_as("SELECT name, tbl_name FROM sqlite_schema WHERE type = 'trigger' ORDER BY name")
        .fetch_all(conn)
        .await
        .unwrap()
}

async fn assert_no_new_triggers(conn: &mut SqliteConnection) {
    let unexpected: Vec<_> = triggers(conn)
        .await
        .into_iter()
        .filter(|(name, table)| !EXISTING.contains(&(name.as_str(), table.as_str())))
        .collect();
    assert!(unexpected.is_empty(), "new triggers: {unexpected:?}");
}

/// The offline runner, as `order-up migrate up|down` calls it.
async fn migrate(path: &Path, action: Action, target: Option<i64>) {
    execute(Command {
        action,
        path: path.to_path_buf(),
        target,
        create: action == Action::Up,
        allow_data_loss: target == Some(0),
        backup: None,
    })
    .await
    .unwrap();
}

/// Every run and delivery row, and each observation, in a stable spelling.
async fn contents(path: &Path) -> Vec<String> {
    let mut conn = connect(path).await;
    let mut rows: Vec<String> = sqlx::query_scalar(
        "SELECT json_array(id, stage, attempt, created, updated, pr_url) FROM runs
         UNION ALL
         SELECT json_array(run_id, attempt, stage, stamp, head, pr_url) FROM delivery_events",
    )
    .fetch_all(&mut conn)
    .await
    .unwrap();
    let observed: bool = sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE name = 'run_pr_observations')",
    )
    .fetch_one(&mut conn)
    .await
    .unwrap();
    if observed {
        rows.extend(
            sqlx::query_scalar::<_, String>(
                "SELECT json_array(run_id, parser_version, state, number_digits)
                 FROM run_pr_observations",
            )
            .fetch_all(&mut conn)
            .await
            .unwrap(),
        );
    }
    conn.close().await.unwrap();
    rows.sort();
    rows
}

async fn seed(path: &Path) {
    let mut conn = connect(path).await;
    sqlx::query(
        "INSERT INTO runs
         (id, issue_id, identifier, title, instructions, fingerprint, stage, created, updated, pr_url)
         VALUES ('r', 1, 'T-1', 'title', '', 'fp', 'merged', 'c', 'u',
                 'https://github.com/acme/repo/pull/1')",
    )
    .execute(&mut conn)
    .await
    .unwrap();
    conn.close().await.unwrap();
}

#[tokio::test]
async fn migrated_schema_has_no_new_triggers() {
    let mut conn = SqliteConnection::connect("sqlite::memory:").await.unwrap();
    MIGRATOR.run(&mut conn).await.unwrap();
    assert_no_new_triggers(&mut conn).await;
}

#[tokio::test]
async fn upgrades_from_0037_and_0043_and_a_new_database_drop_the_triggers() {
    for start in [Some(37), Some(43), None] {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("runs.sqlite3");
        if let Some(version) = start {
            migrate(&path, Action::Up, Some(version)).await;
            seed(&path).await;
        }
        if start == Some(43) {
            // The database really has the triggers and an observation to keep.
            let mut conn = connect(&path).await;
            assert_eq!(triggers(&mut conn).await.len(), EXISTING.len() + 3);
            sqlx::query(
                "INSERT INTO run_pr_observations (run_id, parser_version, state)
                 VALUES ('r', 1, 'blank')",
            )
            .execute(&mut conn)
            .await
            .unwrap();
            conn.close().await.unwrap();
        }
        let before = match start {
            Some(_) => contents(&path).await,
            None => Vec::new(),
        };
        migrate(&path, Action::Up, None).await;
        assert_eq!(contents(&path).await, before, "from {start:?}");
        let mut conn = connect(&path).await;
        assert_no_new_triggers(&mut conn).await;
    }
}

#[tokio::test]
async fn downgrade_and_reupgrade_from_latest_keep_data_and_restore_no_trigger() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("runs.sqlite3");
    migrate(&path, Action::Up, None).await;
    seed(&path).await;
    let original = contents(&path).await;
    for target in [43, 41, 37] {
        migrate(&path, Action::Down, Some(target)).await;
        let mut conn = connect(&path).await;
        assert_no_new_triggers(&mut conn).await;
        conn.close().await.unwrap();
        assert_eq!(contents(&path).await, original, "down to {target}");
        migrate(&path, Action::Up, None).await;
        assert_eq!(contents(&path).await, original, "up from {target}");
    }

    // The whole chain, including 0043's down file with its triggers gone.
    migrate(&path, Action::Down, Some(0)).await;
    migrate(&path, Action::Up, None).await;
    let mut conn = connect(&path).await;
    assert_no_new_triggers(&mut conn).await;
}

#[tokio::test]
async fn an_earlier_release_at_0043_opens_a_database_at_0044() {
    let mut conn = SqliteConnection::connect("sqlite::memory:").await.unwrap();
    MIGRATOR.run(&mut conn).await.unwrap();
    let mut earlier = Migrator::with_migrations(
        MIGRATOR
            .iter()
            .filter(|m| m.version <= 43)
            .cloned()
            .collect(),
    );
    let later = order_up_db::migrations::later_migrator(&mut conn)
        .await
        .unwrap();
    assert!(later.is_none());
    let description: String =
        sqlx::query_scalar("SELECT description FROM _sqlx_migrations WHERE version = 44")
            .fetch_one(&mut conn)
            .await
            .unwrap();
    assert!(description.starts_with(order_up_db::migrations::COMPATIBLE));
    earlier
        .set_ignore_missing(true)
        .run(&mut conn)
        .await
        .unwrap();
    assert_no_new_triggers(&mut conn).await;
}
