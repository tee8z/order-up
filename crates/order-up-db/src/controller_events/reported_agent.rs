//! Record the adapter and model a hosted worker reports for its coding session.
//! This is untrusted telemetry. Never use it for routing, accounting or review
//! independence, which keep the provider and model from the assignment.
use super::{db_err, job_usage, redact_text, ControllerEvent};
use order_up_core::{OrderUpError, Result};
use serde::{Deserialize, Serialize};
use sqlx::SqliteConnection;
use uuid::Uuid;

const MAX_ADAPTER_BYTES: usize = 64;
const MAX_MODEL_BYTES: usize = 256;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReportedAgentPayload {
    pub session: Uuid,
    pub project: String,
    pub adapter: String,
    pub model: String,
}

impl ReportedAgentPayload {
    pub(super) fn is_valid(&self) -> bool {
        // The bridge's own labels say nothing about the agent behind it.
        !self.session.is_nil()
            && !self.project.is_empty()
            && (1..=MAX_ADAPTER_BYTES).contains(&self.adapter.len())
            && self
                .adapter
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
            && self.adapter != "paseo-buzz"
            && (1..=MAX_MODEL_BYTES).contains(&self.model.len())
            && self.model.bytes().all(|b| b.is_ascii_graphic())
            && !self.model.eq_ignore_ascii_case("buzz")
            && redact_text(&self.model) == self.model
    }
}

pub(super) async fn record(
    conn: &mut SqliteConnection,
    event: &ControllerEvent,
    agent: &ReportedAgentPayload,
    received_at_ns: i64,
) -> Result<()> {
    let forbidden = || OrderUpError::Forbidden("agent outside assigned coding session".into());
    let run = event.run_id.as_deref().ok_or_else(forbidden)?;
    let attempt = event.attempt.filter(|&a| a > 0).ok_or_else(forbidden)?;
    let session = agent.session.to_string();
    job_usage::assignment(conn, event, &session, &agent.project)
        .await?
        .ok_or_else(forbidden)?;
    sqlx::query(
        "INSERT INTO reported_coding_agents
         (run_id, attempt, session, adapter, model, first_reported_ns)
         VALUES (?, ?, ?, ?, ?, ?) ON CONFLICT DO NOTHING",
    )
    .bind(run)
    .bind(attempt)
    .bind(session)
    .bind(&agent.adapter)
    .bind(&agent.model)
    .bind(received_at_ns)
    .execute(conn)
    .await
    .map_err(db_err)?;
    Ok(())
}
