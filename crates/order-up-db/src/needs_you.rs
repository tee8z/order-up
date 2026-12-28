//! Snapshot and commit guards for asynchronous owner-stop reconciliation.
use crate::controller_store::run_from_row;
use order_up_core::{model::RunRow, OrderUpError, Result};
use sqlx::{Row, SqliteConnection};
use std::sync::Arc;

pub type Ownership = Arc<dyn Fn(&str) -> bool + Send + Sync>;

pub struct Stop {
    pub run: RunRow,
    pub generation: i64,
    pub lookup_issue: Option<String>,
}

pub enum Observation {
    Close(order_up_core::needs_you::NeedsYouResolution),
    Lookup(Option<LookupIssue>),
}

pub enum LookupIssue {
    NotFound,
    Unavailable,
    Timeout,
}

impl LookupIssue {
    pub fn code(&self) -> &'static str {
        match self {
            Self::NotFound => "pr_not_found",
            Self::Unavailable => "pr_unavailable",
            Self::Timeout => "pr_timeout",
        }
    }
}

fn db_err(e: sqlx::Error) -> OrderUpError {
    OrderUpError::Database(e.to_string())
}

pub async fn held(conn: &mut SqliteConnection) -> Result<bool> {
    let raw: Option<String> =
        sqlx::query_scalar("SELECT value FROM settings WHERE key = 'execution_hold'")
            .fetch_optional(conn)
            .await
            .map_err(db_err)?;
    Ok(raw.is_some_and(|text| {
        !matches!(serde_json::from_str::<order_up_core::settings::ExecutionHoldSetting>(&text), Ok(hold) if !hold.enabled)
    }))
}

pub async fn waiting(pool: &sqlx::SqlitePool) -> Result<Vec<Stop>> {
    let mut conn = pool.acquire().await.map_err(db_err)?;
    if held(&mut conn).await? {
        return Ok(Vec::new());
    }
    let rows = sqlx::query(
        "SELECT runs.*, s.generation, s.lookup_issue FROM runs
        JOIN needs_you_stops s ON s.run_id = runs.id WHERE stage = 'needs_you' AND cancel = 0",
    )
    .fetch_all(&mut *conn)
    .await
    .map_err(db_err)?;
    Ok(rows
        .iter()
        .map(|row| Stop {
            run: run_from_row(row),
            generation: row.get("generation"),
            lookup_issue: row.get("lookup_issue"),
        })
        .collect())
}

pub(crate) async fn lookup_issue(
    conn: &mut SqliteConnection,
    run: &RunRow,
) -> Result<Option<String>> {
    if run.stage != "needs_you" || !crate::scorers::has_table(conn, "needs_you_stops").await? {
        return Ok(None);
    }
    sqlx::query_scalar("SELECT lookup_issue FROM needs_you_stops WHERE run_id = ? AND lookup_issue IN ('pr_not_found','pr_unavailable','pr_timeout')")
        .bind(&run.id).fetch_optional(conn).await.map_err(db_err)
}
