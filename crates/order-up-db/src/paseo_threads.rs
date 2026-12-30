//! Durable Paseo originating-conversation bindings, worker session inventory,
//! per-attempt questions, and sequenced thread events (`0027`).
//!
//! Order Up owns all run state. The Paseo plugin renders one live card per bound
//! run using [`RunThreadSnapshot`] plus sequenced [`RunThreadEvent`] items, records
//! questions and final outcomes once in conversation history, and routes replies
//! strictly through [`answer_run_question`].

use order_up_core::model::{AttemptCeiling, RunRow};
use order_up_core::{format_utc_seconds, OrderUpError, Result};
use serde::{Deserialize, Serialize};
use sqlx::{Row, SqliteConnection};
use time::OffsetDateTime;
use uuid::Uuid;

use crate::controller_store::{ControllerStore, InsertRunRequest, TERMINAL_STAGES};
use crate::store::OrderUpReadStore;

fn db_err(err: sqlx::Error) -> OrderUpError {
    OrderUpError::Database(err.to_string())
}

/// Binding linking an Order Up run to the originating Paseo conversation that
/// submitted it. `workspace_id` is retained only as navigation context; the
/// conversation is addressed strictly by `conversation_agent_id`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunPaseoBinding {
    pub run_id: String,
    pub owner: String,
    pub paseo_server_id: String,
    pub conversation_agent_id: String,
    pub workspace_id: Option<String>,
    pub submission_id: String,
    /// `"managed"` (default `enqueue_run`) or `"attached"` (`attach_session`).
    pub mode: String,
    pub background_workspace_id: Option<String>,
    pub background_workspace_cwd: Option<String>,
    pub card_message_id: Option<String>,
    pub parent_unavailable: bool,
    pub parent_unavailable_reason: Option<String>,
    pub created: String,
    pub updated: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CreatePaseoBindingRequest {
    pub owner: String,
    pub paseo_server_id: String,
    pub conversation_agent_id: String,
    pub workspace_id: Option<String>,
    pub submission_id: String,
    pub mode: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct InsertBoundRunOutcome {
    pub run_id: String,
    pub identifier: String,
    pub stage: String,
    pub order_id: Option<String>,
    pub deduplicated: bool,
    pub binding: RunPaseoBinding,
}

/// One worker session launched (or attached) for a run attempt and role.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunWorkerSession {
    pub run_id: String,
    pub attempt: i64,
    pub role: String,
    pub session_uuid: String,
    pub agent_id: Option<String>,
    pub workspace_id: Option<String>,
    pub provider: String,
    pub model: String,
    pub status: String,
    pub outcome: Option<String>,
    pub started: String,
    pub finished: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecordWorkerSessionRequest {
    pub run_id: String,
    pub attempt: i64,
    pub role: String,
    pub session_uuid: String,
    pub agent_id: Option<String>,
    pub workspace_id: Option<String>,
    pub provider: String,
    pub model: String,
    pub status: String,
    pub outcome: Option<String>,
}

/// One pending, answered, superseded, or cancelled worker question tied to a
/// specific `(run_id, attempt)`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunQuestion {
    pub question_id: String,
    pub run_id: String,
    pub attempt: i64,
    pub worker_agent_id: Option<String>,
    pub prompt: String,
    pub status: String,
    pub answer: Option<String>,
    pub answered_by: Option<String>,
    pub answered_at: Option<String>,
    pub reply_id: Option<String>,
    pub created: String,
    pub updated: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CreateRunQuestionRequest {
    pub question_id: Option<String>,
    pub run_id: String,
    pub attempt: i64,
    pub worker_agent_id: Option<String>,
    pub prompt: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AnswerRunQuestionRequest {
    /// A tracker decision may answer only the latest waiting run for this issue.
    pub decision_issue_id: Option<i64>,
    pub run_id: String,
    pub attempt: i64,
    pub question_id: String,
    pub owner: String,
    pub answer: String,
    pub reply_id: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AnswerRunQuestionOutcome {
    pub question: RunQuestion,
    pub run_stage: String,
    pub worker_agent_id: Option<String>,
}

/// Ordered, deduplicated thread event for card reconciliation and one-time
/// conversation history notices.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunThreadEvent {
    pub run_id: String,
    pub seq: i64,
    pub event_id: String,
    pub attempt: i64,
    pub kind: String,
    pub stage: String,
    pub summary: String,
    pub payload_json: String,
    pub record_in_history: bool,
    pub delivered_to_chat: bool,
    pub created: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AppendRunThreadEventRequest {
    pub run_id: String,
    pub event_id: String,
    pub attempt: i64,
    pub kind: String,
    pub stage: String,
    pub summary: String,
    pub payload_json: String,
    pub record_in_history: bool,
}

/// Recorded milestones only. Worker output and verification logs stay out of the card.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, sqlx::FromRow)]
pub struct CardMilestone {
    pub attempt: i64,
    pub stage: String,
    pub stamp: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, sqlx::FromRow)]
pub struct CardRound {
    pub attempt: i64,
    pub kind: String,
    pub started: Option<String>,
    pub finished: Option<String>,
    pub outcome: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CardHistory {
    pub created: String,
    pub milestones: Vec<CardMilestone>,
    pub rounds: Vec<CardRound>,
}

async fn card_history(conn: &mut SqliteConnection, run: &RunRow) -> Result<CardHistory> {
    // Unlike run_transitions, delivery_events retains repeat visits to a stage.
    // IDs order events that share a timestamp. Return the newest tail in route order.
    let mut milestones = sqlx::query_as::<_, CardMilestone>(
        "SELECT attempt, stage, stamp FROM delivery_events WHERE run_id = ?
         ORDER BY attempt DESC, id DESC LIMIT 96",
    )
    .bind(&run.id)
    .fetch_all(&mut *conn)
    .await
    .map_err(db_err)?;
    milestones.reverse();
    let mut rounds = sqlx::query_as::<_, CardRound>(
        "SELECT attempt, kind, started, finished, outcome FROM rounds
         WHERE run_id = ? AND kind IN ('quick', 'full', 'review')
         ORDER BY id DESC LIMIT 48",
    )
    .bind(&run.id)
    .fetch_all(&mut *conn)
    .await
    .map_err(db_err)?;
    rounds.reverse();
    Ok(CardHistory {
        created: run.created.clone(),
        milestones,
        rounds,
    })
}

/// Latest persisted runtime trace diff for one run (from its current passing
/// `regression_proof` round).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunRuntimeTraceRecord {
    pub round_id: i64,
    pub run_id: String,
    pub attempt: i64,
    pub head: Option<String>,
    pub outcome: Option<String>,
    pub started: Option<String>,
    pub finished: Option<String>,
    pub trace_diff: order_up_core::runtime_trace::RuntimeTraceDiffEvidence,
}

/// Loads the latest applicable passing `regression_proof` runtime trace diff for `run_id`.
///
/// Scopes strictly to the run's current `attempt`, latest `regression_proof` round
/// on that attempt, a `"pass"` outcome, and the run's active head (`published_head`
/// when present, otherwise `head`) so stale traces from earlier attempts, commits,
/// failed proofs, or superseded traceless proofs are never returned.
pub(crate) async fn latest_run_runtime_trace(
    conn: &mut SqliteConnection,
    run_id: &str,
) -> Result<Option<RunRuntimeTraceRecord>> {
    let Some(run_row) = sqlx::query("SELECT attempt, head, published_head FROM runs WHERE id = ?")
        .bind(run_id)
        .fetch_optional(&mut *conn)
        .await
        .map_err(db_err)?
    else {
        return Ok(None);
    };
    let current_attempt: i64 = run_row.try_get("attempt").map_err(db_err)?;
    let run_head: Option<String> = run_row.try_get("head").map_err(db_err)?;
    let published_head: Option<String> = run_row.try_get("published_head").map_err(db_err)?;
    let expected_head = published_head.or(run_head);

    let Some(row) = sqlx::query(
        "SELECT id, attempt, head, outcome, started, finished, detail FROM rounds
         WHERE run_id = ? AND attempt = ? AND kind = 'regression_proof'
         ORDER BY id DESC LIMIT 1",
    )
    .bind(run_id)
    .bind(current_attempt)
    .fetch_optional(&mut *conn)
    .await
    .map_err(db_err)?
    else {
        return Ok(None);
    };

    let outcome: Option<String> = row.try_get("outcome").map_err(db_err)?;
    if outcome.as_deref() != Some("pass") {
        return Ok(None);
    }
    let round_head: Option<String> = row.try_get("head").map_err(db_err)?;
    if let Some(expected) = expected_head.as_deref() {
        if round_head.as_deref() != Some(expected) {
            return Ok(None);
        }
    }
    let Some(raw): Option<String> = row.try_get("detail").map_err(db_err)? else {
        return Ok(None);
    };
    let Ok(order_up_core::rounds::RoundDetail::RegressionProof(rp)) =
        order_up_core::rounds::RoundDetail::parse_for_kind("regression_proof", &raw)
    else {
        return Ok(None);
    };
    let Some(trace_diff) = rp.trace_diff else {
        return Ok(None);
    };
    if trace_diff.validate().is_err() {
        return Ok(None);
    }

    Ok(Some(RunRuntimeTraceRecord {
        round_id: row.try_get("id").map_err(db_err)?,
        run_id: run_id.to_owned(),
        attempt: row.try_get("attempt").map_err(db_err)?,
        head: round_head,
        outcome,
        started: row.try_get("started").map_err(db_err)?,
        finished: row.try_get("finished").map_err(db_err)?,
        trace_diff,
    }))
}

/// Complete live card snapshot for one Paseo-bound run.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunThreadSnapshot {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reconciliation_issue: Option<String>,
    pub binding: RunPaseoBinding,
    pub run_id: String,
    pub identifier: String,
    pub target_id: String,
    pub title: String,
    pub stage: String,
    pub attempt: i64,
    pub summary: String,
    pub pr_url: Option<String>,
    pub pr_is_draft: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub superseded_by: Option<String>,
    pub published_branch: Option<String>,
    pub checks_status: Option<String>,
    pub review_status: Option<String>,
    pub next_actions: Vec<String>,
    pub pending_question: Option<RunQuestion>,
    #[serde(default)]
    pub shares: Vec<crate::run_shares::RunShare>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub history: Option<CardHistory>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub runtime_trace: Option<order_up_core::runtime_trace::RuntimeTraceSummary>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub runtime_trace_round_id: Option<i64>,
    pub attempts: Vec<RunWorkerSession>,
    pub events: Vec<RunThreadEvent>,
    pub latest_seq: i64,
    pub updated: String,
}

fn binding_from_row(row: &sqlx::sqlite::SqliteRow) -> Result<RunPaseoBinding> {
    Ok(RunPaseoBinding {
        run_id: row.try_get("run_id").map_err(db_err)?,
        owner: row.try_get("owner").map_err(db_err)?,
        paseo_server_id: row.try_get("paseo_server_id").map_err(db_err)?,
        conversation_agent_id: row.try_get("conversation_agent_id").map_err(db_err)?,
        workspace_id: row.try_get("workspace_id").map_err(db_err)?,
        submission_id: row.try_get("submission_id").map_err(db_err)?,
        mode: row.try_get("mode").map_err(db_err)?,
        background_workspace_id: row.try_get("background_workspace_id").map_err(db_err)?,
        background_workspace_cwd: row.try_get("background_workspace_cwd").map_err(db_err)?,
        card_message_id: row.try_get("card_message_id").map_err(db_err)?,
        parent_unavailable: row
            .try_get::<i64, _>("parent_unavailable")
            .map_err(db_err)?
            != 0,
        parent_unavailable_reason: row.try_get("parent_unavailable_reason").map_err(db_err)?,
        created: row.try_get("created").map_err(db_err)?,
        updated: row.try_get("updated").map_err(db_err)?,
    })
}

fn worker_session_from_row(row: &sqlx::sqlite::SqliteRow) -> Result<RunWorkerSession> {
    Ok(RunWorkerSession {
        run_id: row.try_get("run_id").map_err(db_err)?,
        attempt: row.try_get("attempt").map_err(db_err)?,
        role: row.try_get("role").map_err(db_err)?,
        session_uuid: row.try_get("session_uuid").map_err(db_err)?,
        agent_id: row.try_get("agent_id").map_err(db_err)?,
        workspace_id: row.try_get("workspace_id").map_err(db_err)?,
        provider: row.try_get("provider").map_err(db_err)?,
        model: row.try_get("model").map_err(db_err)?,
        status: row.try_get("status").map_err(db_err)?,
        outcome: row.try_get("outcome").map_err(db_err)?,
        started: row.try_get("started").map_err(db_err)?,
        finished: row.try_get("finished").map_err(db_err)?,
    })
}

fn question_from_row(row: &sqlx::sqlite::SqliteRow) -> Result<RunQuestion> {
    Ok(RunQuestion {
        question_id: row.try_get("question_id").map_err(db_err)?,
        run_id: row.try_get("run_id").map_err(db_err)?,
        attempt: row.try_get("attempt").map_err(db_err)?,
        worker_agent_id: row.try_get("worker_agent_id").map_err(db_err)?,
        prompt: row.try_get("prompt").map_err(db_err)?,
        status: row.try_get("status").map_err(db_err)?,
        answer: row.try_get("answer").map_err(db_err)?,
        answered_by: row.try_get("answered_by").map_err(db_err)?,
        answered_at: row.try_get("answered_at").map_err(db_err)?,
        reply_id: row.try_get("reply_id").map_err(db_err)?,
        created: row.try_get("created").map_err(db_err)?,
        updated: row.try_get("updated").map_err(db_err)?,
    })
}

fn event_from_row(row: &sqlx::sqlite::SqliteRow) -> Result<RunThreadEvent> {
    Ok(RunThreadEvent {
        run_id: row.try_get("run_id").map_err(db_err)?,
        seq: row.try_get("seq").map_err(db_err)?,
        event_id: row.try_get("event_id").map_err(db_err)?,
        attempt: row.try_get("attempt").map_err(db_err)?,
        kind: row.try_get("kind").map_err(db_err)?,
        stage: row.try_get("stage").map_err(db_err)?,
        summary: row.try_get("summary").map_err(db_err)?,
        payload_json: row.try_get("payload_json").map_err(db_err)?,
        record_in_history: row.try_get::<i64, _>("record_in_history").map_err(db_err)? != 0,
        delivered_to_chat: row.try_get::<i64, _>("delivered_to_chat").map_err(db_err)? != 0,
        created: row.try_get("created").map_err(db_err)?,
    })
}

/// Classify a run stage transition into `(thread_event_kind, record_in_history)`.
pub fn classify_stage_thread_event(stage: &str, notice: Option<&str>) -> (&'static str, bool) {
    match notice {
        Some("worker_missing_result") => return ("worker_missing_result", true),
        Some("background_workspace_error") => return ("background_workspace_error", true),
        Some("sandbox_failed") => return ("sandbox_failed", true),
        Some("review_complete") => return ("review_complete", true),
        Some("question") => return ("question", true),
        Some("review_changes") | Some("review_revision") => return ("review_changes", false),
        Some("retry") => return ("retry", false),
        _ => {}
    }
    match stage {
        "queued" | "claiming" | "preparing" => ("queued", false),
        "coding" | "packaging" => ("coding", false),
        "verification_queued" | "verifying" => ("verifying", false),
        "review_queued" | "reviewing" => ("reviewing", false),
        "publish_queued" | "publishing" | "publication_retry" => ("publishing", false),
        "ready" | "pr_open" => ("ready", true),
        "done" | "merged" | "closed" => ("merged", true),
        "failed" | "interrupted" | "publication_attention" => ("failed", true),
        "cancelled" => ("cancelled", true),
        "needs_you" => ("needs_input", true),
        _ => ("progress", false),
    }
}

/// Atomically persist a new run together with its originating Paseo chat binding
/// and initial `seq = 1` event, or deduplicate and return the existing run when
/// `(owner, paseo_server_id, conversation_agent_id, submission_id)` was already
/// persisted.
pub async fn insert_run_with_paseo_binding(
    controller: &ControllerStore,
    conn: &mut SqliteConnection,
    run_req: &InsertRunRequest,
    binding_req: &CreatePaseoBindingRequest,
    now: OffsetDateTime,
) -> Result<InsertBoundRunOutcome> {
    if let Some(existing) = lookup_binding_by_submission(
        conn,
        &binding_req.owner,
        &binding_req.paseo_server_id,
        &binding_req.conversation_agent_id,
        &binding_req.submission_id,
    )
    .await?
    {
        let read = OrderUpReadStore;
        let run = read
            .run_by_id(conn, &existing.run_id)
            .await?
            .ok_or_else(|| {
                OrderUpError::Database(format!(
                    "binding references missing run `{}`",
                    existing.run_id
                ))
            })?;
        return Ok(InsertBoundRunOutcome {
            run_id: run.id,
            identifier: run.identifier,
            stage: run.stage,
            order_id: run.order_id,
            deduplicated: true,
            binding: existing,
        });
    }

    let outcome = controller.insert_run(conn, run_req, now).await?;
    let stamp = format_utc_seconds(now);
    let mode = if binding_req.mode == "attached" {
        "attached"
    } else {
        "managed"
    };

    sqlx::query(
        "INSERT INTO run_paseo_bindings (
            run_id, owner, paseo_server_id, conversation_agent_id, workspace_id,
            submission_id, mode, created, updated
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
    )
    .bind(&outcome.run_id)
    .bind(&binding_req.owner)
    .bind(&binding_req.paseo_server_id)
    .bind(&binding_req.conversation_agent_id)
    .bind(&binding_req.workspace_id)
    .bind(&binding_req.submission_id)
    .bind(mode)
    .bind(&stamp)
    .bind(&stamp)
    .execute(&mut *conn)
    .await
    .map_err(db_err)?;

    let initial_kind = if mode == "attached" {
        "coding"
    } else {
        "queued"
    };
    let initial_summary = if run_req.initial_summary.trim().is_empty() {
        if mode == "attached" {
            "Attached existing coding session.".to_owned()
        } else {
            "Queued for Order Up.".to_owned()
        }
    } else {
        run_req.initial_summary.clone()
    };
    let _ = append_run_thread_event(
        conn,
        &AppendRunThreadEventRequest {
            run_id: outcome.run_id.clone(),
            event_id: format!("run:{}:att:1:{initial_kind}", outcome.run_id),
            attempt: 1,
            kind: initial_kind.to_owned(),
            stage: run_req.initial_stage.clone(),
            summary: initial_summary,
            payload_json: serde_json::json!({
                "mode": mode,
                "submission_id": binding_req.submission_id,
            })
            .to_string(),
            record_in_history: false,
        },
        now,
    )
    .await?;

    let binding = binding_for_run(conn, &outcome.run_id)
        .await?
        .ok_or_else(|| OrderUpError::Database("failed to read inserted Paseo binding".into()))?;
    Ok(InsertBoundRunOutcome {
        run_id: outcome.run_id,
        identifier: run_req.identifier.clone(),
        stage: run_req.initial_stage.clone(),
        order_id: outcome.order_id,
        deduplicated: false,
        binding,
    })
}

pub async fn lookup_binding_by_submission(
    conn: &mut SqliteConnection,
    owner: &str,
    paseo_server_id: &str,
    conversation_agent_id: &str,
    submission_id: &str,
) -> Result<Option<RunPaseoBinding>> {
    let row = sqlx::query(
        "SELECT run_id, owner, paseo_server_id, conversation_agent_id, workspace_id,
                submission_id, mode, background_workspace_id, background_workspace_cwd,
                card_message_id, parent_unavailable, parent_unavailable_reason, created, updated
         FROM run_paseo_bindings
         WHERE owner = ? AND paseo_server_id = ? AND conversation_agent_id = ? AND submission_id = ?",
    )
    .bind(owner)
    .bind(paseo_server_id)
    .bind(conversation_agent_id)
    .bind(submission_id)
    .fetch_optional(&mut *conn)
    .await
    .map_err(db_err)?;
    row.as_ref().map(binding_from_row).transpose()
}

pub async fn binding_for_run(
    conn: &mut SqliteConnection,
    run_id: &str,
) -> Result<Option<RunPaseoBinding>> {
    let row = sqlx::query(
        "SELECT run_id, owner, paseo_server_id, conversation_agent_id, workspace_id,
                submission_id, mode, background_workspace_id, background_workspace_cwd,
                card_message_id, parent_unavailable, parent_unavailable_reason, created, updated
         FROM run_paseo_bindings
         WHERE run_id = ?",
    )
    .bind(run_id)
    .fetch_optional(&mut *conn)
    .await
    .map_err(db_err)?;
    row.as_ref().map(binding_from_row).transpose()
}

pub async fn bindings_for_server(
    conn: &mut SqliteConnection,
    paseo_server_id: Option<&str>,
    conversation_agent_id: Option<&str>,
    limit: i64,
) -> Result<Vec<RunPaseoBinding>> {
    let limit = limit.clamp(1, 200);
    let rows = match (paseo_server_id, conversation_agent_id) {
        (Some(server), Some(conv)) => {
            sqlx::query(
                "SELECT run_id, owner, paseo_server_id, conversation_agent_id, workspace_id,
                        submission_id, mode, background_workspace_id, background_workspace_cwd,
                        card_message_id, parent_unavailable, parent_unavailable_reason, created, updated
                 FROM run_paseo_bindings
                 WHERE paseo_server_id = ? AND conversation_agent_id = ?
                 ORDER BY updated DESC, created DESC
                 LIMIT ?",
            )
            .bind(server)
            .bind(conv)
            .bind(limit)
            .fetch_all(&mut *conn)
            .await
            .map_err(db_err)?
        }
        (Some(server), None) => {
            sqlx::query(
                "SELECT run_id, owner, paseo_server_id, conversation_agent_id, workspace_id,
                        submission_id, mode, background_workspace_id, background_workspace_cwd,
                        card_message_id, parent_unavailable, parent_unavailable_reason, created, updated
                 FROM run_paseo_bindings
                 WHERE paseo_server_id = ?
                 ORDER BY updated DESC, created DESC
                 LIMIT ?",
            )
            .bind(server)
            .bind(limit)
            .fetch_all(&mut *conn)
            .await
            .map_err(db_err)?
        }
        (None, Some(conv)) => {
            sqlx::query(
                "SELECT run_id, owner, paseo_server_id, conversation_agent_id, workspace_id,
                        submission_id, mode, background_workspace_id, background_workspace_cwd,
                        card_message_id, parent_unavailable, parent_unavailable_reason, created, updated
                 FROM run_paseo_bindings
                 WHERE conversation_agent_id = ?
                 ORDER BY updated DESC, created DESC
                 LIMIT ?",
            )
            .bind(conv)
            .bind(limit)
            .fetch_all(&mut *conn)
            .await
            .map_err(db_err)?
        }
        (None, None) => {
            sqlx::query(
                "SELECT run_id, owner, paseo_server_id, conversation_agent_id, workspace_id,
                        submission_id, mode, background_workspace_id, background_workspace_cwd,
                        card_message_id, parent_unavailable, parent_unavailable_reason, created, updated
                 FROM run_paseo_bindings
                 ORDER BY updated DESC, created DESC
                 LIMIT ?",
            )
            .bind(limit)
            .fetch_all(&mut *conn)
            .await
            .map_err(db_err)?
        }
    };
    rows.iter().map(binding_from_row).collect()
}

pub async fn save_run_background_workspace(
    conn: &mut SqliteConnection,
    run_id: &str,
    workspace_id: &str,
    workspace_cwd: &str,
    now: OffsetDateTime,
) -> Result<()> {
    let stamp = format_utc_seconds(now);
    sqlx::query(
        "UPDATE run_paseo_bindings
         SET background_workspace_id = ?, background_workspace_cwd = ?, updated = ?
         WHERE run_id = ?",
    )
    .bind(workspace_id)
    .bind(workspace_cwd)
    .bind(&stamp)
    .bind(run_id)
    .execute(&mut *conn)
    .await
    .map_err(db_err)?;
    Ok(())
}

pub async fn mark_thread_card_placed(
    conn: &mut SqliteConnection,
    run_id: &str,
    card_message_id: &str,
    now: OffsetDateTime,
) -> Result<()> {
    let stamp = format_utc_seconds(now);
    sqlx::query(
        "UPDATE run_paseo_bindings
         SET card_message_id = COALESCE(card_message_id, ?),
             parent_unavailable = 0,
             parent_unavailable_reason = NULL,
             updated = ?
         WHERE run_id = ?",
    )
    .bind(card_message_id)
    .bind(&stamp)
    .bind(run_id)
    .execute(&mut *conn)
    .await
    .map_err(db_err)?;
    Ok(())
}

pub async fn mark_thread_parent_unavailable(
    conn: &mut SqliteConnection,
    run_id: &str,
    reason: &str,
    now: OffsetDateTime,
) -> Result<()> {
    let stamp = format_utc_seconds(now);
    let clipped: String = reason.trim().chars().take(500).collect();
    sqlx::query(
        "UPDATE run_paseo_bindings
         SET parent_unavailable = 1,
             parent_unavailable_reason = ?,
             updated = ?
         WHERE run_id = ?",
    )
    .bind(&clipped)
    .bind(&stamp)
    .bind(run_id)
    .execute(&mut *conn)
    .await
    .map_err(db_err)?;
    Ok(())
}

/// Structured diagnostic payload explaining why historical review evidence could
/// not be verified cleanly before reserving the one-per-run tie-breaker budget.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TieBreakerBudgetUncertainty {
    reason: String,
}

impl TieBreakerBudgetUncertainty {
    pub fn new(reason: impl Into<String>) -> Self {
        Self {
            reason: reason.into(),
        }
    }

    pub fn reason(&self) -> &str {
        &self.reason
    }
}

/// Outcome of atomically checking and reserving the one-per-run independent
/// tie-breaker budget inside a single SQLite write transaction.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TieBreakerReservation {
    /// Budget was verified unused and durably reserved for this session.
    Reserved,
    /// A prior tie-breaker session or review round already consumed the budget.
    BudgetExhausted,
    /// Historical review evidence was missing, malformed, or structurally invalid.
    BudgetUncertain(TieBreakerBudgetUncertainty),
}

impl TieBreakerReservation {
    fn uncertain(reason: impl Into<String>) -> Self {
        Self::BudgetUncertain(TieBreakerBudgetUncertainty::new(reason))
    }
}

/// Strict single-layer deserializer for `rounds.detail` budget verification.
///
/// Rejects non-objects and duplicate budget-relevant keys (`carried_forward`,
/// `carried_review_from_head`, `carried_review_from_attempt`, `prior_review_detail`)
/// before they can be collapsed by `serde_json::Value`.
struct StrictReviewBudgetLayer {
    has_tie_breaker: bool,
    carried_forward: Option<serde_json::Value>,
    carried_review_from_head: Option<serde_json::Value>,
    carried_review_from_attempt: Option<serde_json::Value>,
    prior_review_detail: Option<serde_json::Value>,
}

impl<'de> serde::Deserialize<'de> for StrictReviewBudgetLayer {
    fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        struct LayerVisitor;

        impl<'de> serde::de::Visitor<'de> for LayerVisitor {
            type Value = StrictReviewBudgetLayer;

            fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                formatter.write_str("a JSON object")
            }

            fn visit_map<A>(self, mut map: A) -> std::result::Result<Self::Value, A::Error>
            where
                A: serde::de::MapAccess<'de>,
            {
                let mut layer = StrictReviewBudgetLayer {
                    has_tie_breaker: false,
                    carried_forward: None,
                    carried_review_from_head: None,
                    carried_review_from_attempt: None,
                    prior_review_detail: None,
                };
                while let Some(key) = map.next_key::<String>()? {
                    match key.as_str() {
                        "tie_breaker" => {
                            let _: serde::de::IgnoredAny = map.next_value()?;
                            layer.has_tie_breaker = true;
                        }
                        "carried_forward" => {
                            if layer.carried_forward.is_some() {
                                return Err(serde::de::Error::duplicate_field("carried_forward"));
                            }
                            layer.carried_forward = Some(map.next_value()?);
                        }
                        "carried_review_from_head" => {
                            if layer.carried_review_from_head.is_some() {
                                return Err(serde::de::Error::duplicate_field(
                                    "carried_review_from_head",
                                ));
                            }
                            layer.carried_review_from_head = Some(map.next_value()?);
                        }
                        "carried_review_from_attempt" => {
                            if layer.carried_review_from_attempt.is_some() {
                                return Err(serde::de::Error::duplicate_field(
                                    "carried_review_from_attempt",
                                ));
                            }
                            layer.carried_review_from_attempt = Some(map.next_value()?);
                        }
                        "prior_review_detail" => {
                            if layer.prior_review_detail.is_some() {
                                return Err(serde::de::Error::duplicate_field(
                                    "prior_review_detail",
                                ));
                            }
                            layer.prior_review_detail = Some(map.next_value()?);
                        }
                        _ => {
                            let _: serde::de::IgnoredAny = map.next_value()?;
                        }
                    }
                }
                Ok(layer)
            }
        }

        deserializer.deserialize_map(LayerVisitor)
    }
}

pub async fn reserve_tie_breaker_session(
    conn: &mut SqliteConnection,
    req: &RecordWorkerSessionRequest,
    now: OffsetDateTime,
) -> Result<TieBreakerReservation> {
    if req.role != "tie-breaker" {
        return Err(OrderUpError::InvalidInput(format!(
            "reserve_tie_breaker_session requires role `tie-breaker`, got `{}`",
            req.role
        )));
    }
    let existing: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM run_worker_sessions WHERE run_id = ? AND role = 'tie-breaker'",
    )
    .bind(&req.run_id)
    .fetch_one(&mut *conn)
    .await
    .map_err(db_err)?;
    if existing > 0 {
        return Ok(TieBreakerReservation::BudgetExhausted);
    }

    let review_details: Vec<Option<String>> =
        sqlx::query_scalar("SELECT detail FROM rounds WHERE run_id = ? AND kind = 'review'")
            .bind(&req.run_id)
            .fetch_all(&mut *conn)
            .await
            .map_err(db_err)?;
    const MAX_PRIOR_REVIEW_CHAIN_DEPTH: usize = 8;
    for detail in review_details {
        let Some(raw) = detail.as_deref().map(str::trim).filter(|s| !s.is_empty()) else {
            return Ok(TieBreakerReservation::uncertain(
                "missing prior review detail prevents tie-breaker budget verification",
            ));
        };
        let mut current_raw = raw.to_owned();
        let mut depth = 0usize;
        loop {
            let layer: StrictReviewBudgetLayer = match serde_json::from_str(&current_raw) {
                Ok(v) => v,
                Err(err) => {
                    return Ok(TieBreakerReservation::uncertain(format!(
                        "malformed prior review detail prevents tie-breaker budget verification: {err}"
                    )));
                }
            };
            if layer.has_tie_breaker {
                return Ok(TieBreakerReservation::BudgetExhausted);
            }
            // Strictly validate carry-forward markers at every nesting level (never
            // relying on tolerant bool/string decoders that coerce malformed markers).
            let carried_forward = match layer.carried_forward.as_ref() {
                None => false,
                Some(serde_json::Value::Bool(b)) => *b,
                Some(_) => {
                    return Ok(TieBreakerReservation::uncertain(
                        "malformed carried_forward marker prevents tie-breaker budget verification",
                    ));
                }
            };
            let carried_from_head = match layer.carried_review_from_head.as_ref() {
                None => false,
                Some(serde_json::Value::String(s)) if !s.trim().is_empty() => true,
                Some(_) => {
                    return Ok(TieBreakerReservation::uncertain(
                        "malformed carried_review_from_head marker prevents tie-breaker budget verification",
                    ));
                }
            };
            let carried_from_attempt = match layer.carried_review_from_attempt.as_ref() {
                None => false,
                Some(serde_json::Value::Number(n)) if n.as_i64().is_some_and(|v| v > 0) => true,
                Some(_) => {
                    return Ok(TieBreakerReservation::uncertain(
                        "malformed carried_review_from_attempt marker prevents tie-breaker budget verification",
                    ));
                }
            };
            let has_carry_marker = carried_forward || carried_from_head || carried_from_attempt;
            match layer.prior_review_detail {
                None => {
                    if has_carry_marker {
                        return Ok(TieBreakerReservation::uncertain(
                            "carried review wrapper is missing required prior_review_detail",
                        ));
                    }
                    break;
                }
                Some(serde_json::Value::String(next_raw)) if !next_raw.trim().is_empty() => {
                    depth += 1;
                    if depth >= MAX_PRIOR_REVIEW_CHAIN_DEPTH {
                        return Ok(TieBreakerReservation::uncertain(
                            "carried review detail chain exceeded maximum depth",
                        ));
                    }
                    current_raw = next_raw;
                }
                Some(_) => {
                    return Ok(TieBreakerReservation::uncertain(
                        "malformed carried review detail prevents tie-breaker budget verification",
                    ));
                }
            }
        }
    }

    record_worker_session(conn, req, now).await?;
    Ok(TieBreakerReservation::Reserved)
}

pub async fn record_worker_session(
    conn: &mut SqliteConnection,
    req: &RecordWorkerSessionRequest,
    now: OffsetDateTime,
) -> Result<()> {
    let stamp = format_utc_seconds(now);
    let finished: Option<&str> = match req.status.as_str() {
        "done" | "failed" | "cancelled" | "needs_input" => Some(stamp.as_str()),
        _ => None,
    };
    sqlx::query(
        "INSERT INTO run_worker_sessions (
            run_id, attempt, role, session_uuid, agent_id, workspace_id,
            provider, model, status, outcome, started, finished
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT(run_id, attempt, role, session_uuid) DO UPDATE SET
            agent_id = COALESCE(excluded.agent_id, run_worker_sessions.agent_id),
            workspace_id = COALESCE(excluded.workspace_id, run_worker_sessions.workspace_id),
            provider = CASE WHEN excluded.provider != '' THEN excluded.provider ELSE run_worker_sessions.provider END,
            model = CASE WHEN excluded.model != '' THEN excluded.model ELSE run_worker_sessions.model END,
            status = excluded.status,
            outcome = COALESCE(excluded.outcome, run_worker_sessions.outcome),
            finished = COALESCE(excluded.finished, run_worker_sessions.finished)",
    )
    .bind(&req.run_id)
    .bind(req.attempt)
    .bind(&req.role)
    .bind(&req.session_uuid)
    .bind(&req.agent_id)
    .bind(&req.workspace_id)
    .bind(&req.provider)
    .bind(&req.model)
    .bind(&req.status)
    .bind(&req.outcome)
    .bind(&stamp)
    .bind(finished)
    .execute(&mut *conn)
    .await
    .map_err(db_err)?;
    Ok(())
}

#[allow(clippy::too_many_arguments)]
pub async fn update_worker_session_by_agent(
    conn: &mut SqliteConnection,
    run_id: &str,
    attempt: i64,
    role: &str,
    agent_id: &str,
    status: &str,
    outcome: Option<&str>,
    now: OffsetDateTime,
) -> Result<()> {
    let stamp = format_utc_seconds(now);
    let finished: Option<&str> = match status {
        "done" | "failed" | "cancelled" | "needs_input" => Some(stamp.as_str()),
        _ => None,
    };
    sqlx::query(
        "UPDATE run_worker_sessions
         SET status = ?,
             outcome = COALESCE(?, outcome),
             finished = COALESCE(?, finished)
         WHERE run_id = ? AND attempt = ? AND role = ? AND agent_id = ?",
    )
    .bind(status)
    .bind(outcome)
    .bind(finished)
    .bind(run_id)
    .bind(attempt)
    .bind(role)
    .bind(agent_id)
    .execute(&mut *conn)
    .await
    .map_err(db_err)?;
    Ok(())
}

pub async fn worker_sessions_for_run(
    conn: &mut SqliteConnection,
    run_id: &str,
) -> Result<Vec<RunWorkerSession>> {
    let rows = sqlx::query(
        "SELECT run_id, attempt, role, session_uuid, agent_id, workspace_id,
                provider, model, status, outcome, started, finished
         FROM run_worker_sessions
         WHERE run_id = ?
         ORDER BY attempt ASC, started ASC, role ASC",
    )
    .bind(run_id)
    .fetch_all(&mut *conn)
    .await
    .map_err(db_err)?;
    rows.iter().map(worker_session_from_row).collect()
}

pub async fn worker_session_belongs_to_run(
    conn: &mut SqliteConnection,
    run_id: &str,
    agent_id: &str,
) -> Result<bool> {
    let found: Option<i64> = sqlx::query_scalar(
        "SELECT 1 FROM run_worker_sessions WHERE run_id = ? AND agent_id = ? LIMIT 1",
    )
    .bind(run_id)
    .bind(agent_id)
    .fetch_optional(&mut *conn)
    .await
    .map_err(db_err)?;
    if found.is_some() {
        return Ok(true);
    }
    let from_coding: Option<i64> = sqlx::query_scalar(
        "SELECT 1 FROM coding_sessions WHERE run_id = ? AND agent_id = ? LIMIT 1",
    )
    .bind(run_id)
    .bind(agent_id)
    .fetch_optional(&mut *conn)
    .await
    .map_err(db_err)?;
    if from_coding.is_some() {
        return Ok(true);
    }
    let from_review: Option<i64> = sqlx::query_scalar(
        "SELECT 1 FROM review_handles rh
         JOIN rounds r ON r.id = rh.round_id
         WHERE r.run_id = ? AND rh.agent_id = ? LIMIT 1",
    )
    .bind(run_id)
    .bind(agent_id)
    .fetch_optional(&mut *conn)
    .await
    .map_err(db_err)?;
    Ok(from_review.is_some())
}

pub async fn append_run_thread_event(
    conn: &mut SqliteConnection,
    req: &AppendRunThreadEventRequest,
    now: OffsetDateTime,
) -> Result<Option<RunThreadEvent>> {
    let existing: Option<sqlx::sqlite::SqliteRow> = sqlx::query(
        "SELECT run_id, seq, event_id, attempt, kind, stage, summary, payload_json,
                record_in_history, delivered_to_chat, created
         FROM run_thread_events
         WHERE event_id = ?",
    )
    .bind(&req.event_id)
    .fetch_optional(&mut *conn)
    .await
    .map_err(db_err)?;
    if existing.is_some() {
        return Ok(None);
    }

    let next_seq: i64 = sqlx::query_scalar(
        "SELECT COALESCE(MAX(seq), 0) + 1 FROM run_thread_events WHERE run_id = ?",
    )
    .bind(&req.run_id)
    .fetch_one(&mut *conn)
    .await
    .map_err(db_err)?;

    let stamp = format_utc_seconds(now);
    let clipped_summary: String = req.summary.trim().chars().take(2000).collect();
    sqlx::query(
        "INSERT OR IGNORE INTO run_thread_events (
            run_id, seq, event_id, attempt, kind, stage, summary,
            payload_json, record_in_history, delivered_to_chat, created
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 0, ?)",
    )
    .bind(&req.run_id)
    .bind(next_seq)
    .bind(&req.event_id)
    .bind(req.attempt)
    .bind(&req.kind)
    .bind(&req.stage)
    .bind(&clipped_summary)
    .bind(&req.payload_json)
    .bind(i64::from(req.record_in_history))
    .bind(&stamp)
    .execute(&mut *conn)
    .await
    .map_err(db_err)?;

    sqlx::query("UPDATE run_paseo_bindings SET updated = ? WHERE run_id = ?")
        .bind(&stamp)
        .bind(&req.run_id)
        .execute(&mut *conn)
        .await
        .map_err(db_err)?;

    let row = sqlx::query(
        "SELECT run_id, seq, event_id, attempt, kind, stage, summary, payload_json,
                record_in_history, delivered_to_chat, created
         FROM run_thread_events
         WHERE event_id = ?",
    )
    .bind(&req.event_id)
    .fetch_optional(&mut *conn)
    .await
    .map_err(db_err)?;
    row.as_ref().map(event_from_row).transpose()
}

pub async fn mark_thread_events_delivered(
    conn: &mut SqliteConnection,
    run_id: &str,
    event_ids: &[String],
    now: OffsetDateTime,
) -> Result<usize> {
    if event_ids.is_empty() {
        return Ok(0);
    }
    let stamp = format_utc_seconds(now);
    let mut updated = 0usize;
    for event_id in event_ids {
        let res = sqlx::query(
            "UPDATE run_thread_events
             SET delivered_to_chat = 1
             WHERE run_id = ? AND event_id = ? AND delivered_to_chat = 0",
        )
        .bind(run_id)
        .bind(event_id)
        .execute(&mut *conn)
        .await
        .map_err(db_err)?;
        updated += res.rows_affected() as usize;
    }
    if updated > 0 {
        sqlx::query("UPDATE run_paseo_bindings SET updated = ? WHERE run_id = ?")
            .bind(&stamp)
            .bind(run_id)
            .execute(&mut *conn)
            .await
            .map_err(db_err)?;
    }
    Ok(updated)
}

// Select pending notices before pagination. The delivered resume marker
// supplies the observer identity for subsequent notices. One feedback receipt
// per run keeps a reconnect bounded without delaying owner questions.
async fn delivery_events(
    conn: &mut SqliteConnection,
    run_id: &str,
    attempt: i64,
    pending: Option<&RunQuestion>,
) -> Result<Vec<RunThreadEvent>> {
    let rows = sqlx::query(
        "SELECT run_id, seq, event_id, attempt, kind, stage, summary,
                CASE WHEN kind = 'share_reply' THEN '{}' ELSE payload_json END AS payload_json,
                record_in_history, delivered_to_chat, created
         FROM run_thread_events
         WHERE run_id = ?1 AND (
           (kind = 'pr_resume' AND attempt = ?2)
           OR (delivered_to_chat = 0 AND (
             (kind = 'pr_resume_notice' AND attempt = ?2)
             OR (record_in_history = 1 AND kind NOT IN ('share_reply', 'question'))
             OR (kind = 'question' AND attempt = ?2 AND json_extract(payload_json, '$.question_id') = ?3)
             OR seq = (SELECT MIN(seq) FROM run_thread_events
                       WHERE run_id = ?1 AND kind = 'share_reply'
                       AND record_in_history = 1 AND delivered_to_chat = 0)
           ))
         ) ORDER BY seq LIMIT 200",
    )
    .bind(run_id)
    .bind(attempt)
    .bind(pending.map(|q| q.question_id.as_str()))
    .fetch_all(conn)
    .await
    .map_err(db_err)?;
    rows.iter().map(event_from_row).collect()
}

pub async fn thread_events_since(
    conn: &mut SqliteConnection,
    run_id: &str,
    after_seq: i64,
    limit: i64,
) -> Result<Vec<RunThreadEvent>> {
    let rows = sqlx::query(
        "SELECT run_id, seq, event_id, attempt, kind, stage, summary, payload_json,
                record_in_history, delivered_to_chat, created
         FROM run_thread_events
         WHERE run_id = ? AND seq > ?
         ORDER BY seq ASC
         LIMIT ?",
    )
    .bind(run_id)
    .bind(after_seq)
    .bind(limit.clamp(1, 500))
    .fetch_all(&mut *conn)
    .await
    .map_err(db_err)?;
    rows.iter().map(event_from_row).collect()
}

/// Record a new pending question for `(run_id, attempt)`, superseding any older
/// pending questions for the run, and emit a `record_in_history = true` thread
/// event tied to `question_id`.
pub async fn create_run_question(
    conn: &mut SqliteConnection,
    req: &CreateRunQuestionRequest,
    now: OffsetDateTime,
) -> Result<RunQuestion> {
    let prompt = req.prompt.trim();
    if prompt.is_empty() || prompt.chars().count() > 8_000 {
        return Err(OrderUpError::InvalidInput(
            "Question prompt must be between 1 and 8,000 characters.".to_owned(),
        ));
    }
    let stamp = order_up_core::try_format_utc_rfc3339(now)
        .ok_or_else(|| OrderUpError::InvalidInput("invalid run_questions timestamp".to_owned()))?;
    // Avoid duplicating an identical pending question on the exact same attempt.
    if let Some(existing) = sqlx::query(
        "SELECT question_id, run_id, attempt, worker_agent_id, prompt, status,
                answer, answered_by, answered_at, reply_id, created, updated
         FROM run_questions
         WHERE run_id = ? AND attempt = ? AND status = 'pending' AND prompt = ?
         LIMIT 1",
    )
    .bind(&req.run_id)
    .bind(req.attempt)
    .bind(prompt)
    .fetch_optional(&mut *conn)
    .await
    .map_err(db_err)?
    {
        return question_from_row(&existing);
    }

    sqlx::query(
        "UPDATE run_questions
         SET status = 'superseded', updated = ?
         WHERE run_id = ? AND status = 'pending'",
    )
    .bind(&stamp)
    .bind(&req.run_id)
    .execute(&mut *conn)
    .await
    .map_err(db_err)?;

    let question_id = req
        .question_id
        .clone()
        .unwrap_or_else(|| Uuid::new_v4().to_string());
    sqlx::query(
        "INSERT INTO run_questions (
            question_id, run_id, attempt, worker_agent_id, prompt, status, created, updated
        ) VALUES (?, ?, ?, ?, ?, 'pending', ?, ?)",
    )
    .bind(&question_id)
    .bind(&req.run_id)
    .bind(req.attempt)
    .bind(&req.worker_agent_id)
    .bind(prompt)
    .bind(&stamp)
    .bind(&stamp)
    .execute(&mut *conn)
    .await
    .map_err(db_err)?;

    let _ = append_run_thread_event(
        conn,
        &AppendRunThreadEventRequest {
            run_id: req.run_id.clone(),
            event_id: format!(
                "run:{}:att:{}:question:{}",
                req.run_id, req.attempt, question_id
            ),
            attempt: req.attempt,
            kind: "question".to_owned(),
            stage: "needs_you".to_owned(),
            summary: prompt.to_owned(),
            payload_json: serde_json::json!({
                "question_id": question_id,
                "attempt": req.attempt,
                "worker_agent_id": req.worker_agent_id,
            })
            .to_string(),
            record_in_history: true,
        },
        now,
    )
    .await?;

    let row = sqlx::query(
        "SELECT question_id, run_id, attempt, worker_agent_id, prompt, status,
                answer, answered_by, answered_at, reply_id, created, updated
         FROM run_questions
         WHERE question_id = ?",
    )
    .bind(&question_id)
    .fetch_one(&mut *conn)
    .await
    .map_err(db_err)?;
    question_from_row(&row)
}

/// Supersede or cancel any pending questions for a run (called on retry,
/// review revision, auto-recovery, or cancellation).
pub async fn supersede_pending_questions(
    conn: &mut SqliteConnection,
    run_id: &str,
    new_status: &str,
    now: OffsetDateTime,
) -> Result<usize> {
    let status = if new_status == "cancelled" {
        "cancelled"
    } else {
        "superseded"
    };
    let stamp = order_up_core::try_format_utc_rfc3339(now)
        .ok_or_else(|| OrderUpError::InvalidInput("invalid run_questions timestamp".to_owned()))?;
    let res = sqlx::query(
        "UPDATE run_questions
         SET status = ?, updated = ?
         WHERE run_id = ? AND status = 'pending'",
    )
    .bind(status)
    .bind(&stamp)
    .bind(run_id)
    .execute(&mut *conn)
    .await
    .map_err(db_err)?;
    Ok(res.rows_affected() as usize)
}

/// Validate owner, current attempt, and pending status, then atomically record
/// the answer to a pending worker question. Rejects stale or duplicate answers
/// with [`OrderUpError::Conflict`] without side effects.
pub async fn answer_run_question(
    conn: &mut SqliteConnection,
    req: &AnswerRunQuestionRequest,
    now: OffsetDateTime,
) -> Result<AnswerRunQuestionOutcome> {
    let answer = req.answer.trim();
    if answer.is_empty() || answer.chars().count() > 12_000 {
        return Err(OrderUpError::InvalidInput(
            "Answer must be between 1 and 12,000 characters.".to_owned(),
        ));
    }
    let read = OrderUpReadStore;
    let run = read
        .run_by_id(conn, &req.run_id)
        .await?
        .ok_or_else(|| OrderUpError::NotFound(format!("run `{}` not found", req.run_id)))?;

    if let Some(binding) = binding_for_run(conn, &req.run_id).await? {
        if binding.owner != req.owner {
            return Err(OrderUpError::Conflict(
                "Only the run owner can answer this question.".to_owned(),
            ));
        }
    }

    if run.is_cancelled() || run.stage == "cancelled" {
        return Err(OrderUpError::Conflict(
            "This run was cancelled; the question is no longer active.".to_owned(),
        ));
    }
    if run.attempt != req.attempt {
        return Err(OrderUpError::Conflict(format!(
            "Stale reply: question was for attempt {}, but run is now on attempt {}.",
            req.attempt, run.attempt
        )));
    }

    // An upgraded home may already have competing work. Refuse before
    // committing the answer that authorizes delivery to a live worker.
    crate::dream_batches::check_retry(conn, &run).await?;

    // Clearing a tracker wait is a remote call. Recheck the binding inside
    // the answer write so a replacement cannot revive the previous worker.
    if let Some(issue_id) = req.decision_issue_id {
        let current = pending_decision_question(conn, issue_id, &run.identifier).await?;
        if !current.is_some_and(|q| {
            q.run_id == req.run_id && q.attempt == req.attempt && q.question_id == req.question_id
        }) {
            return Err(OrderUpError::Conflict(
                "The decision no longer matches the current worker question.".to_owned(),
            ));
        }
    }

    let q_row = sqlx::query(
        "SELECT question_id, run_id, attempt, worker_agent_id, prompt, status,
                answer, answered_by, answered_at, reply_id, created, updated
         FROM run_questions
         WHERE question_id = ? AND run_id = ?",
    )
    .bind(&req.question_id)
    .bind(&req.run_id)
    .fetch_optional(&mut *conn)
    .await
    .map_err(db_err)?
    .ok_or_else(|| OrderUpError::NotFound(format!("question `{}` not found", req.question_id)))?;
    let question = question_from_row(&q_row)?;

    if question.attempt != req.attempt {
        return Err(OrderUpError::Conflict(
            "Stale reply: question attempt does not match.".to_owned(),
        ));
    }
    match question.status.as_str() {
        "pending" => {}
        "answered" => {
            return Err(OrderUpError::Conflict(
                "Duplicate reply: this question was already answered.".to_owned(),
            ));
        }
        "superseded" | "cancelled" => {
            return Err(OrderUpError::Conflict(format!(
                "Stale reply: this question was already {}.",
                question.status
            )));
        }
        other => {
            return Err(OrderUpError::Conflict(format!(
                "Question is not pending (status={other})."
            )));
        }
    }

    let stamp = order_up_core::try_format_utc_rfc3339(now)
        .ok_or_else(|| OrderUpError::InvalidInput("invalid run_questions timestamp".to_owned()))?;
    let updated = sqlx::query(
        "UPDATE run_questions
         SET status = 'answered',
             answer = ?,
             answered_by = ?,
             answered_at = ?,
             reply_id = ?,
             updated = ?
         WHERE question_id = ? AND run_id = ? AND attempt = ? AND status = 'pending'",
    )
    .bind(answer)
    .bind(&req.owner)
    .bind(&stamp)
    .bind(&req.reply_id)
    .bind(&stamp)
    .bind(&req.question_id)
    .bind(&req.run_id)
    .bind(req.attempt)
    .execute(&mut *conn)
    .await
    .map_err(db_err)?;
    if updated.rows_affected() == 0 {
        return Err(OrderUpError::Conflict(
            "Question is no longer pending.".to_owned(),
        ));
    }

    let _ = append_run_thread_event(
        conn,
        &AppendRunThreadEventRequest {
            run_id: req.run_id.clone(),
            event_id: format!(
                "run:{}:att:{}:answer:{}",
                req.run_id, req.attempt, req.question_id
            ),
            attempt: req.attempt,
            kind: "answer".to_owned(),
            stage: run.stage.clone(),
            summary: format!(
                "Owner answered question: {}",
                answer.chars().take(400).collect::<String>()
            ),
            payload_json: serde_json::json!({
                "question_id": req.question_id,
                "attempt": req.attempt,
                "answered_by": req.owner,
                "release_approval": false,
            })
            .to_string(),
            record_in_history: false,
        },
        now,
    )
    .await?;

    let fresh_row = sqlx::query(
        "SELECT question_id, run_id, attempt, worker_agent_id, prompt, status,
                answer, answered_by, answered_at, reply_id, created, updated
         FROM run_questions
         WHERE question_id = ?",
    )
    .bind(&req.question_id)
    .fetch_one(&mut *conn)
    .await
    .map_err(db_err)?;
    let fresh = question_from_row(&fresh_row)?;
    let worker_agent_id = fresh.worker_agent_id.clone().or(run.agent_id.clone());

    Ok(AnswerRunQuestionOutcome {
        question: fresh,
        run_stage: run.stage,
        worker_agent_id,
    })
}

pub async fn questions_for_run(
    conn: &mut SqliteConnection,
    run_id: &str,
) -> Result<Vec<RunQuestion>> {
    let rows = sqlx::query(
        "SELECT question_id, run_id, attempt, worker_agent_id, prompt, status,
                answer, answered_by, answered_at, reply_id, created, updated
         FROM run_questions
         WHERE run_id = ?
         ORDER BY attempt ASC, created ASC",
    )
    .bind(run_id)
    .fetch_all(&mut *conn)
    .await
    .map_err(db_err)?;
    rows.iter().map(question_from_row).collect()
}

/// Only the owner of the originating conversation can follow this question.
#[derive(Debug, Serialize)]
pub struct InboxQuestion {
    pub parent_unavailable: bool,
    pub question_id: String,
    pub server_id: String,
    pub conversation_agent_id: String,
    pub worker_agent_id: Option<String>,
    pub created: String,
}

/// Read the current conversation and question together, without one lookup per run.
pub async fn inbox_questions(
    readers: &sqlx::SqlitePool,
    owner: &str,
) -> Result<std::collections::HashMap<(String, i64), InboxQuestion>> {
    let rows = sqlx::query(
        "SELECT q.run_id, q.attempt, q.question_id, q.worker_agent_id, q.created,
                b.paseo_server_id, b.conversation_agent_id, b.parent_unavailable
         FROM run_questions q
         JOIN run_paseo_bindings b ON b.run_id = q.run_id
         JOIN runs r ON r.id = q.run_id AND r.attempt = q.attempt
         WHERE b.owner = ? AND b.owner <> ''
           AND q.status = 'pending' AND r.stage = 'needs_you'",
    )
    .bind(owner)
    .fetch_all(readers)
    .await
    .map_err(db_err)?;
    rows.into_iter()
        .map(|row| {
            let key = (
                row.try_get("run_id").map_err(db_err)?,
                row.try_get("attempt").map_err(db_err)?,
            );
            let question = InboxQuestion {
                parent_unavailable: row.try_get("parent_unavailable").map_err(db_err)?,
                question_id: row.try_get("question_id").map_err(db_err)?,
                server_id: row.try_get("paseo_server_id").map_err(db_err)?,
                conversation_agent_id: row.try_get("conversation_agent_id").map_err(db_err)?,
                worker_agent_id: row.try_get("worker_agent_id").map_err(db_err)?,
                created: row.try_get("created").map_err(db_err)?,
            };
            Ok((key, question))
        })
        .collect()
}

/// Select the newest run before checking eligibility. A replacement run
/// must hide earlier pending questions, even if it is no longer active.
pub(crate) async fn pending_decision_question(
    conn: &mut SqliteConnection,
    issue_id: i64,
    identifier: &str,
) -> Result<Option<RunQuestion>> {
    let latest = sqlx::query_as::<_, (String, i64)>(
        "SELECT id, attempt FROM (
             SELECT id, attempt, identifier, stage, cancel FROM runs
             WHERE issue_id = ? ORDER BY created DESC, rowid DESC LIMIT 1
         ) WHERE identifier = ? AND stage = 'needs_you' AND cancel = 0",
    )
    .bind(issue_id)
    .bind(identifier)
    .fetch_optional(&mut *conn)
    .await
    .map_err(db_err)?;
    match latest {
        Some((id, attempt)) => pending_question_for_run(conn, &id, attempt).await,
        None => Ok(None),
    }
}

pub async fn pending_question_for_run(
    conn: &mut SqliteConnection,
    run_id: &str,
    attempt: i64,
) -> Result<Option<RunQuestion>> {
    let row = sqlx::query(
        "SELECT question_id, run_id, attempt, worker_agent_id, prompt, status,
                answer, answered_by, answered_at, reply_id, created, updated
         FROM run_questions
         WHERE run_id = ? AND attempt = ? AND status = 'pending'
         ORDER BY created DESC
         LIMIT 1",
    )
    .bind(run_id)
    .bind(attempt)
    .fetch_optional(&mut *conn)
    .await
    .map_err(db_err)?;
    row.as_ref().map(question_from_row).transpose()
}

pub async fn answered_questions_for_run(
    conn: &mut SqliteConnection,
    run_id: &str,
) -> Result<Vec<RunQuestion>> {
    let rows = sqlx::query(
        "SELECT question_id, run_id, attempt, worker_agent_id, prompt, status,
                answer, answered_by, answered_at, reply_id, created, updated
         FROM run_questions
         WHERE run_id = ? AND status = 'answered' AND answer IS NOT NULL
         ORDER BY answered_at ASC, created ASC",
    )
    .bind(run_id)
    .fetch_all(&mut *conn)
    .await
    .map_err(db_err)?;
    rows.iter().map(question_from_row).collect()
}

fn derive_next_actions(
    run: &RunRow,
    pending_question: Option<&RunQuestion>,
    ceiling: AttemptCeiling,
) -> Vec<String> {
    let mut actions = Vec::new();
    if pending_question.is_some() {
        actions.push("reply".to_owned());
    }
    if run.pr_url.is_some() {
        actions.push("open_pr".to_owned());
    }
    actions.push("view_attempts".to_owned());
    // Retry of a retained review resumes the same attempt without a coder.
    // Every other retry starts `attempt + 1`, which the runtime may not admit.
    let retry_admitted = run
        .retained_review_resume()
        .unwrap_or_else(|| ceiling.admits_next(run.attempt));
    if matches!(run.stage.as_str(), "needs_you" | "failed" | "interrupted")
        && pending_question.is_none()
        && retry_admitted
    {
        actions.push("retry".to_owned());
    }
    let cancellable = (!TERMINAL_STAGES.contains(&run.stage.as_str())
        && !matches!(
            run.stage.as_str(),
            "publishing" | "publication_retry" | "publication_attention" | "pr_open"
        ))
        || run.stage == "needs_you";
    if cancellable && !run.is_cancelled() {
        actions.push("cancel".to_owned());
    }
    actions
}

// A verified promotion applies only to this publication. Keep its identity
// independent of the display text and of the client's event pagination cursor.
fn promotion_id(run_id: &str, attempt: i64, head: &str, pr_url: &str) -> String {
    format!("run:{run_id}:att:{attempt}:pr_promoted:{head}:{pr_url}")
}

pub(crate) async fn record_pr_promotion(
    conn: &mut SqliteConnection,
    run_id: &str,
    attempt: i64,
    head: &str,
    pr_url: &str,
    summary: String,
    now: OffsetDateTime,
) -> Result<()> {
    if binding_for_run(conn, run_id).await?.is_none() {
        return Ok(());
    }
    append_run_thread_event(
        conn,
        &AppendRunThreadEventRequest {
            run_id: run_id.to_owned(),
            event_id: promotion_id(run_id, attempt, head, pr_url),
            attempt,
            kind: "pr_promoted".into(),
            stage: "pr_open".into(),
            summary,
            payload_json: "{}".into(),
            record_in_history: false,
        },
        now,
    )
    .await?;
    Ok(())
}

/// Assemble the complete [`RunThreadSnapshot`] for a bound run.
pub async fn run_thread_snapshot(
    conn: &mut SqliteConnection,
    run_id: &str,
    after_seq: i64,
    ceiling: AttemptCeiling,
) -> Result<Option<RunThreadSnapshot>> {
    snapshot_for_view(conn, run_id, ThreadView::Detail(after_seq), ceiling).await
}

#[derive(Clone, Copy)]
pub(crate) enum ThreadView {
    Detail(i64),
    Delivery,
}

pub(crate) async fn snapshot_for_view(
    conn: &mut SqliteConnection,
    run_id: &str,
    view: ThreadView,
    ceiling: AttemptCeiling,
) -> Result<Option<RunThreadSnapshot>> {
    let Some(binding) = binding_for_run(conn, run_id).await? else {
        return Ok(None);
    };
    let read = OrderUpReadStore;
    let Some(run) = read.run_by_id(conn, run_id).await? else {
        return Ok(None);
    };
    let pending_question = pending_question_for_run(conn, run_id, run.attempt).await?;
    let delivery = matches!(view, ThreadView::Delivery);
    let mut attempts = if delivery {
        Vec::new()
    } else {
        worker_sessions_for_run(conn, run_id).await?
    };
    // Backfill from `coding_sessions` if a session predates worker_sessions recording.
    if !delivery && attempts.is_empty() {
        let coding_rows = sqlx::query(
            "SELECT attempt, session, provider, model, agent_id
             FROM coding_sessions
             WHERE run_id = ?
             ORDER BY attempt ASC",
        )
        .bind(run_id)
        .fetch_all(&mut *conn)
        .await
        .map_err(db_err)?;
        for row in coding_rows {
            let attempt = row.try_get("attempt").map_err(db_err)?;
            attempts.push(RunWorkerSession {
                run_id: run_id.to_owned(),
                attempt,
                role: "implement".to_owned(),
                session_uuid: row.try_get("session").map_err(db_err)?,
                agent_id: row.try_get("agent_id").map_err(db_err)?,
                workspace_id: binding.background_workspace_id.clone(),
                provider: row.try_get("provider").map_err(db_err)?,
                model: row.try_get("model").map_err(db_err)?,
                status: if attempt < run.attempt {
                    "superseded".to_owned()
                } else if run.stage == "coding" {
                    "running".to_owned()
                } else {
                    run.stage.clone()
                },
                outcome: None,
                started: run.created.clone(),
                finished: None,
            });
        }
    }

    // Any worker can lose its final status when a run stops or retries.
    // Correct only the card. Cleanup still needs the original worker record.
    for session in &mut attempts {
        if !matches!(session.status.as_str(), "starting" | "running") {
            continue;
        }
        if session.attempt < run.attempt {
            session.status = "superseded".to_owned();
        } else if session.attempt == run.attempt && TERMINAL_STAGES.contains(&run.stage.as_str()) {
            session.status.clone_from(&run.stage);
        }
    }

    let checks_status: Option<String> = sqlx::query_scalar(
        "SELECT outcome FROM rounds
         WHERE run_id = ? AND attempt = ? AND kind IN ('quick', 'full')
         ORDER BY id DESC LIMIT 1",
    )
    .bind(run_id)
    .bind(run.attempt)
    .fetch_optional(&mut *conn)
    .await
    .map_err(db_err)?
    .flatten();

    let review_status: Option<String> = sqlx::query_scalar(
        "SELECT outcome FROM rounds
         WHERE run_id = ? AND attempt = ? AND kind = 'review'
         ORDER BY id DESC LIMIT 1",
    )
    .bind(run_id)
    .bind(run.attempt)
    .fetch_optional(&mut *conn)
    .await
    .map_err(db_err)?
    .flatten();

    let mut events = match view {
        ThreadView::Detail(after_seq) => thread_events_since(conn, run_id, after_seq, 200).await?,
        ThreadView::Delivery => {
            delivery_events(conn, run_id, run.attempt, pending_question.as_ref()).await?
        }
    };
    let latest_seq: i64 =
        sqlx::query_scalar("SELECT COALESCE(MAX(seq), 0) FROM run_thread_events WHERE run_id = ?")
            .bind(run_id)
            .fetch_one(&mut *conn)
            .await
            .map_err(db_err)?;

    let next_actions = derive_next_actions(&run, pending_question.as_ref(), ceiling);
    let mut pr_is_draft =
        run.pr_url.is_some() && !matches!(run.stage.as_str(), "merged" | "done" | "closed");
    // The watcher records a rebase in published_head, keeping the verified SHA in head.
    let current_head = run
        .head
        .as_deref()
        .filter(|head| run.published_head.as_deref().is_none_or(|tip| tip == *head));
    if let (Some(head), Some(url)) = (current_head, &run.pr_url) {
        let promotion: Option<String> = sqlx::query_scalar(
            "SELECT summary FROM run_thread_events WHERE event_id = ? AND run_id = ? AND kind = 'pr_promoted'",
        )
        .bind(promotion_id(run_id, run.attempt, head, url))
        .bind(run_id)
        .fetch_optional(&mut *conn)
        .await
        .map_err(db_err)?;
        if let Some(summary) = promotion {
            pr_is_draft = false;
            // The draft notice may still be waiting for the parent turn to finish.
            for event in &mut events {
                if event.attempt == run.attempt
                    && event.stage == "pr_open"
                    && event.kind == "ready"
                    && !event.delivered_to_chat
                {
                    event.summary.clone_from(&summary);
                }
            }
        }
    }

    let (runtime_trace, runtime_trace_round_id) = if delivery {
        (None, None)
    } else {
        match latest_run_runtime_trace(conn, run_id).await? {
            Some(rec) => (Some(rec.trace_diff.summary), Some(rec.round_id)),
            None => (None, None),
        }
    };

    Ok(Some(RunThreadSnapshot {
        reconciliation_issue: crate::needs_you::lookup_issue(conn, &run).await?,
        history: if matches!(view, ThreadView::Detail(0)) {
            Some(card_history(conn, &run).await?)
        } else {
            None
        },
        runtime_trace,
        runtime_trace_round_id,
        shares: if delivery {
            Vec::new()
        } else {
            crate::run_shares::latest(conn, run_id).await?
        },
        superseded_by: crate::replacements::replacement_id(conn, &run).await?,
        binding,
        run_id: run.id,
        identifier: run.identifier,
        target_id: run.target_id,
        title: run.title,
        stage: run.stage,
        attempt: run.attempt,
        summary: run.summary,
        pr_url: run.pr_url,
        pr_is_draft,
        published_branch: run.published_branch,
        checks_status,
        review_status,
        next_actions,
        pending_question,
        attempts,
        events,
        latest_seq,
        updated: run.updated,
    }))
}

/// Verified interactive conversation requesting a fresh review of an existing PR.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResumeObserver {
    pub owner: String,
    pub server_id: String,
    pub agent_id: String,
}

fn resume_marker(run_id: &str, attempt: i64) -> String {
    format!("run:{run_id}:att:{attempt}:pr_resume")
}

/// Recovery keeps the coding attempt. Mark a new sequence of stages so the old
/// verification and needs_input events cannot suppress the new ones.
pub(crate) async fn record_pr_resume(
    conn: &mut SqliteConnection,
    run: &RunRow,
    observer: Option<&ResumeObserver>,
    now: OffsetDateTime,
) -> Result<()> {
    let Some(binding) = binding_for_run(conn, &run.id).await? else {
        return Ok(());
    };
    let mut payload = serde_json::json!({});
    if let Some(chat) = observer {
        if binding.owner != chat.owner || binding.paseo_server_id != chat.server_id {
            return Err(OrderUpError::InvalidInput(
                "The requesting conversation does not belong to this run's owner and server."
                    .into(),
            ));
        }
        if chat.agent_id != binding.conversation_agent_id {
            payload = serde_json::json!({"observer_agent_id": chat.agent_id});
        }
    }
    append_run_thread_event(
        conn,
        &AppendRunThreadEventRequest {
            run_id: run.id.clone(),
            event_id: resume_marker(&run.id, run.attempt),
            attempt: run.attempt,
            kind: "pr_resume".into(),
            stage: "verification_queued".into(),
            summary: "Resumed review of the existing draft.".into(),
            payload_json: payload.to_string(),
            record_in_history: false,
        },
        now,
    )
    .await?;
    Ok(())
}

/// Automatically emit a sequenced `run_thread_events` row if `run_id` has a
/// Paseo conversation binding. Safe to call inside existing `sole_writer`
/// transitions (no-op for unbound runs).
pub async fn maybe_record_bound_stage_event(
    conn: &mut SqliteConnection,
    run_id: &str,
    attempt: i64,
    stage: &str,
    summary: &str,
    notice: Option<&str>,
    now: OffsetDateTime,
) -> Result<()> {
    let Some(resume): Option<Option<String>> = sqlx::query_scalar(
        "SELECT e.payload_json FROM run_paseo_bindings b
         LEFT JOIN run_thread_events e ON e.run_id = b.run_id AND e.event_id = ?
         WHERE b.run_id = ?",
    )
    .bind(resume_marker(run_id, attempt))
    .bind(run_id)
    .fetch_optional(&mut *conn)
    .await
    .map_err(db_err)?
    else {
        return Ok(());
    };
    let (kind, record_in_history) = classify_stage_thread_event(stage, notice);
    // Avoid generating a duplicate generic `needs_input` history notice when an
    // explicit `question` event already exists for this attempt.
    if stage == "needs_you" && notice.is_none() {
        let has_pending_q: Option<i64> = sqlx::query_scalar(
            "SELECT 1 FROM run_questions WHERE run_id = ? AND attempt = ? AND status = 'pending' LIMIT 1",
        )
        .bind(run_id)
        .bind(attempt)
        .fetch_optional(&mut *conn)
        .await
        .map_err(db_err)?;
        if has_pending_q.is_some() {
            return Ok(());
        }
    }
    let discriminator = notice.unwrap_or(stage);
    let prefix = if resume.is_some() {
        resume_marker(run_id, attempt)
    } else {
        format!("run:{run_id}:att:{attempt}")
    };
    let event_id = format!("{prefix}:{kind}:{discriminator}");
    let _ = append_run_thread_event(
        conn,
        &AppendRunThreadEventRequest {
            run_id: run_id.to_owned(),
            event_id,
            attempt,
            kind: kind.to_owned(),
            stage: stage.to_owned(),
            summary: summary.to_owned(),
            payload_json: "{}".to_owned(),
            record_in_history,
        },
        now,
    )
    .await?;
    // Acknowledge the requesting chat independently. The original binding, question
    // routing and delivery flags remain owned by the submitting conversation.
    let needs_notice = TERMINAL_STAGES.contains(&stage) || stage == "publication_attention";
    if let Some(payload) = resume.filter(|p| needs_notice && p != "{}") {
        append_run_thread_event(
            conn,
            &AppendRunThreadEventRequest {
                run_id: run_id.to_owned(),
                event_id: format!("{prefix}:notice:{stage}"),
                attempt,
                kind: "pr_resume_notice".into(),
                stage: stage.to_owned(),
                summary: String::new(),
                payload_json: payload,
                record_in_history: false,
            },
            now,
        )
        .await?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use order_up_core::model::REVIEW_INTERRUPTED;

    fn run(stage: &str, attempt: i64, summary: &str, pr_url: Option<&str>) -> RunRow {
        serde_json::from_value(serde_json::json!({
            "id": "r1", "issue_id": 1, "identifier": "T-1", "title": "t",
            "stage": stage, "attempt": attempt, "created": "c", "updated": "u",
            "summary": summary, "pr_url": pr_url, "cancel": 0, "target_id": "t",
            "profile_hash": "p", "stage_id": "",
        }))
        .unwrap()
    }

    fn question() -> RunQuestion {
        RunQuestion {
            question_id: "q".into(),
            run_id: "r1".into(),
            attempt: 3,
            worker_agent_id: None,
            prompt: "Which branch?".into(),
            status: "pending".into(),
            answer: None,
            answered_by: None,
            answered_at: None,
            reply_id: None,
            created: "c".into(),
            updated: "u".into(),
        }
    }

    fn retries(run: &RunRow, q: Option<&RunQuestion>, ceiling: AttemptCeiling) -> bool {
        derive_next_actions(run, q, ceiling).contains(&"retry".to_owned())
    }

    #[test]
    fn local_cook_ceiling_withholds_coder_retry_from_thread_actions() {
        let local = AttemptCeiling::LocalCook;
        for stage in ["needs_you", "failed", "interrupted"] {
            assert!(
                retries(&run(stage, 2, "boom", None), None, local),
                "{stage} raw 2"
            );
            for attempt in [3, 4] {
                let row = run(stage, attempt, "boom", None);
                let actions = derive_next_actions(&row, None, local);
                assert!(
                    !actions.contains(&"retry".to_owned()),
                    "{stage} raw {attempt}"
                );
                // Cancel and history stay available on a capped run.
                assert!(actions.contains(&"view_attempts".to_owned()));
                if stage == "needs_you" {
                    assert!(actions.contains(&"cancel".to_owned()));
                }
                // Remote and non-cook runtimes keep their existing behavior.
                assert!(
                    retries(&row, None, AttemptCeiling::Unbounded),
                    "{stage} unbounded"
                );
            }
        }
        let q = question();
        let asked = derive_next_actions(&run("needs_you", 2, "boom", None), Some(&q), local);
        assert!(asked.contains(&"reply".to_owned()));
        assert!(!asked.contains(&"retry".to_owned()));
    }

    #[test]
    fn retained_review_resume_survives_ceiling_but_uncertain_pickup_does_not() {
        let pr = Some("https://example.invalid/pr/1");
        let retained = run(
            "needs_you",
            3,
            "Invalid structured review: missing verdict",
            pr,
        );
        assert!(retained.retained_review_interruption());
        assert!(retries(&retained, None, AttemptCeiling::LocalCook));
        assert!(retries(&retained, None, AttemptCeiling::Unbounded));

        let uncertain = run("needs_you", 3, &format!("{REVIEW_INTERRUPTED}lost"), pr);
        assert!(uncertain.retained_review_interruption());
        for ceiling in [AttemptCeiling::LocalCook, AttemptCeiling::Unbounded] {
            assert!(!retries(&uncertain, None, ceiling));
        }
        let older = run(
            "needs_you",
            2,
            "Invalid structured review: unknown field `agentId`",
            pr,
        );
        assert!(!retries(&older, None, AttemptCeiling::Unbounded));
    }

    #[tokio::test]
    async fn run_questions_preserve_subsecond_monotonic_timestamps_on_answer_and_supersede() {
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("subsec_questions.sqlite3");
        let (write_db, writer) = crate::OrderUpWriteDb::open(&db_path, 16, None)
            .await
            .unwrap();
        drop(write_db);
        drop(writer);

        let pool = sqlx::sqlite::SqlitePoolOptions::new()
            .max_connections(1)
            .connect(&format!("sqlite://{}", db_path.display()))
            .await
            .unwrap();
        let mut conn = pool.acquire().await.unwrap();

        sqlx::query(
            "INSERT INTO runs (
                id, issue_id, identifier, title, instructions, fingerprint, target_id,
                profile_hash, stage_id, stage, attempt, cancel, summary, created, updated
            ) VALUES (
                'run-subsec-q', 1, 'DEMO-1', 't', '', 'fp-1', 'demo',
                'ph', '', 'needs_you', 1, 0, '',
                '2026-12-30T10:00:00Z', '2026-12-30T10:00:00Z'
            )",
        )
        .execute(&mut *conn)
        .await
        .unwrap();

        let t_create = order_up_core::parse_strict_rfc3339_utc("2026-12-30T10:00:00.900Z").unwrap();
        let t_resolve =
            order_up_core::parse_strict_rfc3339_utc("2026-12-30T10:00:00.950Z").unwrap();

        let q1 = create_run_question(
            &mut conn,
            &CreateRunQuestionRequest {
                question_id: Some("q-subsec-ans".to_owned()),
                run_id: "run-subsec-q".to_owned(),
                attempt: 1,
                worker_agent_id: None,
                prompt: "Answer within same second?".to_owned(),
            },
            t_create,
        )
        .await
        .unwrap();
        assert_eq!(q1.created, "2026-12-30T10:00:00.9Z");

        let ans_outcome = answer_run_question(
            &mut conn,
            &AnswerRunQuestionRequest {
                decision_issue_id: None,
                run_id: "run-subsec-q".to_owned(),
                attempt: 1,
                question_id: "q-subsec-ans".to_owned(),
                owner: "operator".to_owned(),
                answer: "Yes".to_owned(),
                reply_id: None,
            },
            t_resolve,
        )
        .await
        .unwrap();
        let answered_at = ans_outcome
            .question
            .answered_at
            .as_deref()
            .expect("answered_at populated");
        assert!(
            order_up_core::parse_strict_rfc3339_utc(answered_at).unwrap()
                > order_up_core::parse_strict_rfc3339_utc(&q1.created).unwrap(),
            "answered_at ({answered_at}) must be strictly after created ({})",
            q1.created
        );
        assert!(
            order_up_core::parse_strict_rfc3339_utc(&ans_outcome.question.updated).unwrap()
                > order_up_core::parse_strict_rfc3339_utc(&q1.created).unwrap(),
            "updated ({}) must be strictly after created ({})",
            ans_outcome.question.updated,
            q1.created
        );

        let q2 = create_run_question(
            &mut conn,
            &CreateRunQuestionRequest {
                question_id: Some("q-subsec-sup".to_owned()),
                run_id: "run-subsec-q".to_owned(),
                attempt: 1,
                worker_agent_id: None,
                prompt: "Supersede within same second?".to_owned(),
            },
            t_create,
        )
        .await
        .unwrap();
        let superseded =
            supersede_pending_questions(&mut conn, "run-subsec-q", "superseded", t_resolve)
                .await
                .unwrap();
        assert_eq!(superseded, 1);
        let sup_updated: String = sqlx::query_scalar(
            "SELECT updated FROM run_questions WHERE question_id = 'q-subsec-sup'",
        )
        .fetch_one(&mut *conn)
        .await
        .unwrap();
        assert!(
            order_up_core::parse_strict_rfc3339_utc(&sup_updated).unwrap()
                > order_up_core::parse_strict_rfc3339_utc(&q2.created).unwrap(),
            "superseded updated ({sup_updated}) must be strictly after created ({})",
            q2.created
        );
    }
}
