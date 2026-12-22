//! Optional feedback lives in the bound conversation's event log. Each receipt
//! contains the complete item so reads never depend on the card's event cursor.
use crate::controller_store::TERMINAL_STAGES;
use crate::paseo_threads::{
    append_run_thread_event, binding_for_run, worker_sessions_for_run, AppendRunThreadEventRequest,
    ResumeObserver,
};
use crate::store::OrderUpReadStore;
use order_up_core::{format_utc_seconds, OrderUpError, Result};
use serde::{Deserialize, Serialize};
use sqlx::SqliteConnection;
use time::OffsetDateTime;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PostShare {
    pub run_id: String,
    pub attempt: i64,
    pub item_id: String,
    pub revision: i64,
    pub recipient: String,
    pub author_agent_id: String,
    pub summary: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub question: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub recommendation: Option<String>,
    #[serde(default)]
    pub options: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub artifact_ref: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunShare {
    #[serde(flatten)]
    pub post: PostShare,
    pub conversation_agent_id: String,
    pub created: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub answer: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReplyShare {
    pub run_id: String,
    pub attempt: i64,
    pub item_id: String,
    pub revision: i64,
    pub recipient: String,
    pub conversation_agent_id: String,
    pub answer: String,
}

pub(crate) async fn latest(conn: &mut SqliteConnection, run_id: &str) -> Result<Vec<RunShare>> {
    let rows: Vec<String> = sqlx::query_scalar(
        "SELECT payload_json FROM run_thread_events WHERE run_id = ? AND seq IN (
            SELECT MAX(seq) FROM run_thread_events WHERE run_id = ?
            AND kind IN ('share', 'share_reply') GROUP BY json_extract(payload_json, '$.item_id')
        ) ORDER BY seq",
    )
    .bind(run_id)
    .bind(run_id)
    .fetch_all(conn)
    .await
    .map_err(|err| OrderUpError::Database(err.to_string()))?;
    rows.into_iter()
        .map(|row| {
            serde_json::from_str(&row).map_err(|err| OrderUpError::InvalidData(err.to_string()))
        })
        .collect()
}

fn valid(text: &str, limit: usize) -> bool {
    !text.trim().is_empty() && text.chars().count() <= limit
}

impl PostShare {
    fn validate(&self) -> Result<()> {
        if !valid(&self.item_id, 96)
            || !self
                .item_id
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"-_".contains(&b))
            || !(1..=9_007_199_254_740_991).contains(&self.revision)
            || !valid(&self.summary, 600)
            || self.question.as_ref().is_some_and(|s| !valid(s, 400))
            || self.recommendation.as_ref().is_some_and(|s| !valid(s, 400))
            || self.artifact_ref.as_ref().is_some_and(|s| !valid(s, 512))
            || self.options.len() > 8
            || self
                .options
                .iter()
                .enumerate()
                .any(|(i, s)| !valid(s, 120) || self.options[..i].contains(s))
            || (self.question.is_none()
                && (!self.options.is_empty() || self.recommendation.is_some()))
        {
            return Err(OrderUpError::InvalidInput(
                "Invalid share ID, revision, summary or feedback fields.".into(),
            ));
        }
        Ok(())
    }
}

pub enum Change {
    Publish(PostShare, ResumeObserver),
    Answer(ReplyShare),
}

pub(crate) async fn apply(
    conn: &mut SqliteConnection,
    change: Change,
    now: OffsetDateTime,
) -> Result<RunShare> {
    let (id, item, attempt, recipient) = match &change {
        Change::Publish(p, _) => (&p.run_id, &p.item_id, p.attempt, &p.recipient),
        Change::Answer(p) => (&p.run_id, &p.item_id, p.attempt, &p.recipient),
    };
    let missing = || OrderUpError::NotFound("Bound run not found.".into());
    let denied =
        || OrderUpError::Forbidden("Share does not belong to this owner or conversation.".into());
    let stale = || OrderUpError::Conflict("Share changed. Refresh before responding.".into());
    let binding = binding_for_run(conn, id).await?.ok_or_else(missing)?;
    if recipient != &binding.owner {
        return Err(denied());
    }
    let run = OrderUpReadStore
        .run_by_id(conn, id)
        .await?
        .ok_or_else(missing)?;
    if run.attempt != attempt
        || crate::replacements::replacement_id(conn, &run)
            .await?
            .is_some()
    {
        return Err(stale());
    }
    let current = latest(conn, id)
        .await?
        .into_iter()
        .find(|s| &s.post.item_id == item);
    let (share, kind, summary) = match change {
        Change::Publish(post, lead) => {
            if lead.agent_id != binding.conversation_agent_id
                || lead.server_id != binding.paseo_server_id
                || lead.owner != binding.owner
            {
                return Err(denied());
            }
            post.validate()?;
            if let Some(old) = current {
                if old.post == post {
                    return Ok(old);
                }
                if post.revision <= old.post.revision {
                    return Err(stale());
                }
            }
            if TERMINAL_STAGES.contains(&run.stage.as_str()) {
                return Err(stale());
            }
            // Only the signed lead may publish. Credit a visual contributor
            // only for an explicit artifact from this attempt's implementation.
            if post.author_agent_id != lead.agent_id
                && (post.artifact_ref.is_none()
                    || !worker_sessions_for_run(conn, &run.id)
                        .await?
                        .iter()
                        .any(|s| {
                            s.attempt == attempt
                                && matches!(s.role.as_str(), "implement" | "visual")
                                && s.agent_id.as_ref() == Some(&post.author_agent_id)
                        }))
            {
                return Err(denied());
            }
            let summary = post.summary.clone();
            (
                RunShare {
                    post,
                    conversation_agent_id: lead.agent_id,
                    created: format_utc_seconds(now),
                    answer: None,
                },
                "share",
                summary,
            )
        }
        Change::Answer(reply) => {
            if reply.conversation_agent_id != binding.conversation_agent_id {
                return Err(denied());
            }
            let mut share = current.ok_or_else(stale)?;
            if share.post.attempt != attempt
                || share.post.revision != reply.revision
                || share.post.question.is_none()
            {
                return Err(stale());
            }
            let answer = reply.answer.trim();
            // Reserve space for the label in the 2,000 UTF-16 unit Paseo notice.
            if answer.is_empty() || answer.encode_utf16().count() > 1600 {
                return Err(OrderUpError::InvalidInput(
                    "Provide feedback within 1,600 UTF-16 code units.".into(),
                ));
            }
            if let Some(old) = &share.answer {
                return if old == answer {
                    Ok(share)
                } else {
                    Err(stale())
                };
            }
            share.answer = Some(answer.into());
            let summary = format!(
                "Feedback on {} (revision {}): {answer}",
                reply.item_id, reply.revision
            );
            (share, "share_reply", summary)
        }
    };
    // The sole writer reads the binding and appends in one transaction.
    // Exact retries returned their stored receipt above without a mutation.
    if binding.parent_unavailable {
        return Err(OrderUpError::Conflict(
            "The originating conversation is unavailable. This share is read-only.".into(),
        ));
    }
    let event_id = format!(
        "{}:{kind}:{}:{}",
        run.id, share.post.item_id, share.post.revision
    );
    append_run_thread_event(
        conn,
        &AppendRunThreadEventRequest {
            run_id: run.id,
            event_id,
            attempt,
            kind: kind.into(),
            stage: run.stage,
            summary,
            payload_json: serde_json::to_string(&share)
                .map_err(|err| OrderUpError::InvalidData(err.to_string()))?,
            record_in_history: share.answer.is_some(),
        },
        now,
    )
    .await?
    .ok_or_else(stale)?;
    Ok(share)
}
