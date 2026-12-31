//! Snapshot and commit guards for asynchronous owner-stop reconciliation.
use crate::controller_store::try_run_from_row;
use order_up_core::{model::RunRow, OrderUpError, Result};
use serde::{Deserialize, Serialize};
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

#[derive(Clone, Copy, Serialize, Deserialize)]
pub enum LookupIssue {
    #[serde(rename = "pr_not_found")]
    NotFound,
    #[serde(rename = "pr_unavailable")]
    Unavailable,
    #[serde(rename = "pr_timeout")]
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

// The delivery ledger appends on insertion and every stage or attempt
// change. run_transitions only records the first visit to each stage.
// Select the event and run together so even an identical same-second
// re-entry gets a different identity. Missing evidence fails closed.
pub async fn waiting(pool: &sqlx::SqlitePool) -> Result<Vec<Stop>> {
    let mut conn = pool.acquire().await.map_err(db_err)?;
    if held(&mut conn).await? {
        return Ok(Vec::new());
    }
    let rows = sqlx::query(
        "SELECT r.*, e.id AS generation, s.value AS diagnostic FROM runs r
         JOIN delivery_events e ON e.id = (
            SELECT MAX(id) FROM delivery_events WHERE run_id = r.id AND attempt = r.attempt
         )
         LEFT JOIN settings s ON s.key = 'needs_you_lookup:' || r.id
         WHERE r.stage = 'needs_you' AND e.stage = r.stage AND r.cancel = 0",
    )
    .fetch_all(&mut *conn)
    .await
    .map_err(db_err)?;
    rows.iter()
        .map(|row| {
            let run = try_run_from_row(row)?;
            let generation = row.try_get("generation").map_err(db_err)?;
            let diagnostic: Option<String> = row.try_get("diagnostic").map_err(db_err)?;
            let lookup_issue = current_issue(diagnostic.as_deref(), &run, generation);
            Ok(Stop {
                run,
                generation,
                lookup_issue,
            })
        })
        .collect()
}

#[derive(Serialize, Deserialize)]
pub(crate) struct Diagnostic {
    event: i64,
    revision: String,
    issue: LookupIssue,
}

pub(crate) fn diagnostic_key(id: &str) -> order_up_core::settings::SettingKey<Diagnostic> {
    order_up_core::settings::SettingKey::dynamic_key(format!("needs_you_lookup:{id}"))
}

impl Diagnostic {
    pub(crate) fn new(stop: &Stop, issue: LookupIssue) -> Self {
        Self {
            event: stop.generation,
            revision: revision(&stop.run),
            issue,
        }
    }
}

// A head, URL or summary can also change in place without a stage transition.
fn revision(run: &RunRow) -> String {
    let fields = serde_json::json!([run.attempt, run.head, run.pr_url, run.summary]);
    order_up_core::workstreams::decision_text_hash(&fields.to_string())
}

fn current_issue(raw: Option<&str>, run: &RunRow, generation: i64) -> Option<String> {
    let saved: Diagnostic = serde_json::from_str(raw?).ok()?;
    (saved.event == generation && saved.revision == revision(run))
        .then(|| saved.issue.code().to_owned())
}

pub(crate) async fn lookup_issue(
    conn: &mut SqliteConnection,
    run: &RunRow,
) -> Result<Option<String>> {
    if run.stage != "needs_you" || run.is_cancelled() {
        return Ok(None);
    }
    let row: Option<(String, i64)> = sqlx::query_as(
        "SELECT s.value, e.id FROM settings s JOIN delivery_events e ON e.id = (
            SELECT MAX(id) FROM delivery_events WHERE run_id = ? AND attempt = ?
         ) WHERE s.key = ? AND e.stage = 'needs_you'",
    )
    .bind(&run.id)
    .bind(run.attempt)
    .bind(diagnostic_key(&run.id).as_str())
    .fetch_optional(conn)
    .await
    .map_err(db_err)?;
    Ok(row.and_then(|(raw, event)| current_issue(Some(&raw), run, event)))
}
