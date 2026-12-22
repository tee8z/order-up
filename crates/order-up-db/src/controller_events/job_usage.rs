//! Project scoped remote turn deltas into the controller's existing usage rows.
use super::{db_err, ControllerEvent};
use order_up_core::{format_utc_seconds, OrderUpError, Result};
use serde::{Deserialize, Serialize};
use sqlx::SqliteConnection;
use time::OffsetDateTime;
use uuid::Uuid;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TurnUsagePayload {
    pub session: Uuid,
    pub project: String,
    pub role: String,
    pub turn_id: Uuid,
    pub initial: bool,
    pub input_tokens: Option<i64>,
    pub output_tokens: Option<i64>,
    pub total_tokens: Option<i64>,
    pub cache_read_tokens: Option<i64>,
    pub cache_write_tokens: Option<i64>,
    pub cost_microusd: Option<i64>,
}

// Bound both a single delta and its session rollup. This leaves room for
// over 4 billion full sessions in SQLite's signed integer fleet sums.
// Even two maximum deltas fit before we check the new session total.
fn within_limits(tokens: [Option<i64>; 5], micros: Option<i64>) -> bool {
    tokens
        .into_iter()
        .flatten()
        .all(|n| (0..=i64::from(i32::MAX)).contains(&n))
        && micros.is_none_or(|n| (0..=1_000_000_000_000).contains(&n))
}

impl TurnUsagePayload {
    pub(super) fn is_valid(&self) -> bool {
        let tokens = [
            self.input_tokens,
            self.output_tokens,
            self.total_tokens,
            self.cache_read_tokens,
            self.cache_write_tokens,
        ];
        self.role == "implement"
            && !self.session.is_nil()
            && !self.turn_id.is_nil()
            && !self.project.is_empty()
            && (tokens.iter().any(Option::is_some) || self.cost_microusd.is_some())
            && within_limits(tokens, self.cost_microusd)
    }
}

pub(super) async fn assignment(
    conn: &mut SqliteConnection,
    event: &ControllerEvent,
    session: &str,
    project: &str,
) -> Result<Option<(String, String, String)>> {
    let (Some(run), Some(attempt)) = (event.run_id.as_deref(), event.attempt) else {
        return Ok(None);
    };
    verified_assignment(conn, run, attempt, session, &event.repo, project, None).await
}

/// Shared by usage ingestion and the read-only trace projection. Both must
/// match the recorded launch scope and the assigned coder.
pub(crate) async fn verified_assignment(
    conn: &mut SqliteConnection,
    run: &str,
    attempt: i64,
    session: &str,
    repository: &str,
    project: &str,
    round_id: Option<i64>,
) -> Result<Option<(String, String, String)>> {
    // The bearer authorizes the event scope. Only a matching remote assignment
    // may contribute to accounting. Never take target, provider or model from it.
    sqlx::query_as(
        "SELECT r.target_id, c.provider, c.model
         FROM coding_sessions c JOIN runs r ON r.id = c.run_id
         JOIN rounds a ON a.run_id = c.run_id AND a.attempt = c.attempt
         WHERE c.run_id = ? AND c.attempt = ? AND c.session = ?
           AND a.kind = 'coder_assignment' AND (? IS NULL OR a.id=?) AND CASE WHEN json_valid(a.detail) THEN
             json_extract(a.detail, '$.assignment_version') = 1
             AND json_extract(a.detail, '$.coder.provider') = c.provider
             AND json_extract(a.detail, '$.coder.model') = c.model
             AND json_extract(a.detail, '$.session') = c.session
             AND json_extract(a.detail, '$.role') = 'implement'
             AND json_extract(a.detail, '$.job_usage.target_id') = r.target_id
             AND json_extract(a.detail, '$.job_usage.repository') = ?
             AND json_extract(a.detail, '$.job_usage.project') = ?
           ELSE 0 END LIMIT 1",
    )
    .bind(run)
    .bind(attempt)
    .bind(session).bind(round_id).bind(round_id)
    .bind(repository)
    .bind(project)
    .fetch_optional(&mut *conn)
    .await
    .map_err(db_err)
}

pub(super) async fn record(
    conn: &mut SqliteConnection,
    event: &ControllerEvent,
    usage: &TurnUsagePayload,
    received_at_ns: i64,
) -> Result<()> {
    let forbidden = || OrderUpError::Forbidden("usage outside assigned coding session".into());
    let run = event.run_id.as_deref().ok_or_else(forbidden)?;
    let attempt = event.attempt.filter(|&a| a > 0).ok_or_else(forbidden)?;
    let (target, provider, model) =
        assignment(conn, event, &usage.session.to_string(), &usage.project)
            .await?
            .ok_or_else(forbidden)?;
    let id = format!("{run}:{attempt}:implement:{}", usage.session);
    // IS treats two absent measurements as equal and distinguishes absent from
    // zero. A second transport may deliver the same turn with a new event ID.
    let inserted = sqlx::query(
        "INSERT INTO job_turn_usage
         (session_usage_id, turn_id, initial, input_tokens, output_tokens, total_tokens,
          cache_read_tokens, cache_write_tokens, cost_microusd)
         VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
         ON CONFLICT(session_usage_id, turn_id, initial) DO UPDATE SET initial = excluded.initial
         WHERE input_tokens IS excluded.input_tokens AND output_tokens IS excluded.output_tokens
           AND total_tokens IS excluded.total_tokens AND cache_read_tokens IS excluded.cache_read_tokens
           AND cache_write_tokens IS excluded.cache_write_tokens AND cost_microusd IS excluded.cost_microusd")
        .bind(&id).bind(usage.turn_id.to_string()).bind(usage.initial)
        .bind(usage.input_tokens).bind(usage.output_tokens).bind(usage.total_tokens)
        .bind(usage.cache_read_tokens).bind(usage.cache_write_tokens).bind(usage.cost_microusd)
        .execute(&mut *conn).await.map_err(db_err)?;
    if inserted.rows_affected() == 0 {
        return Err(OrderUpError::InvalidInput("conflicting turn usage".into()));
    }
    let received = OffsetDateTime::from_unix_timestamp_nanos(i128::from(received_at_ns))
        .map_err(|e| OrderUpError::InvalidInput(e.to_string()))?;
    sqlx::query(
        "INSERT INTO session_usage (id, target_id, run_id, attempt, role, provider, model, created_at)
         VALUES (?, ?, ?, ?, 'implement', ?, ?, ?) ON CONFLICT(id) DO NOTHING")
        .bind(&id).bind(target).bind(run).bind(attempt).bind(provider).bind(model)
        .bind(format_utc_seconds(received)).execute(&mut *conn).await.map_err(db_err)?;
    refresh(conn, &id).await
}

/// Use a reported field only when present. Keep adapter-only fields, including
/// churn and unreported cost, in either delivery order. Sum before converting USD.
pub(crate) async fn refresh(conn: &mut SqliteConnection, id: &str) -> Result<()> {
    type Totals = (
        Option<i64>,
        Option<i64>,
        Option<i64>,
        Option<i64>,
        Option<i64>,
        Option<i64>,
    );
    let Some((input, output, total, read, write, micros)) = sqlx::query_as::<_, Totals>(
        "SELECT SUM(input_tokens), SUM(output_tokens), SUM(total_tokens),
                SUM(cache_read_tokens), SUM(cache_write_tokens), SUM(cost_microusd)
         FROM job_turn_usage WHERE session_usage_id = ? GROUP BY session_usage_id",
    )
    .bind(id)
    .fetch_optional(&mut *conn)
    .await
    .map_err(db_err)?
    else {
        return Ok(());
    };
    if !within_limits([input, output, total, read, write], micros) {
        return Err(OrderUpError::InvalidInput(
            "session usage exceeds accounting limits".into(),
        ));
    }
    sqlx::query(
        "UPDATE session_usage SET
           input_tokens = COALESCE(?, input_tokens), output_tokens = COALESCE(?, output_tokens),
           total_tokens = COALESCE(?, total_tokens), cached_tokens = COALESCE(?, cached_tokens),
           cache_write_tokens = COALESCE(?, cache_write_tokens),
           cost_usd = COALESCE(? / 1000000.0, cost_usd)
         WHERE id = ?",
    )
    .bind(input)
    .bind(output)
    .bind(total)
    .bind(read)
    .bind(write)
    .bind(micros)
    .bind(id)
    .execute(conn)
    .await
    .map_err(db_err)?;
    Ok(())
}
