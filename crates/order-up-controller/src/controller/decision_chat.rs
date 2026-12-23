use std::collections::BTreeSet;

use anyhow::{bail, Result};
use order_up_adapters::tracker::{Issue, WaitRecord};
use order_up_adapters::AdapterError;
use order_up_core::workstreams::{decision_text_hash, PaseoDecisionChat, PASEO_DECISION_CHATS};
use order_up_core::OrderUpError;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::{clip_lesson_summary, Controller};
use crate::rpc::ReplyRunQuestionRpcRequest;

const NOTE_MARKER: &str = "Paseo decision";

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct DecisionCall {
    pub wait_id: i64,
    pub question: String,
    pub request_hash: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub agent_id: Option<Uuid>,
    pub delivered: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct PendingDecisionCallsRow {
    pub issue_id: i64,
    pub issue_ref: String,
    pub decision_calls: Vec<DecisionCall>,
}

fn deserialize_non_null_uuid<'de, D>(deserializer: D) -> std::result::Result<Option<Uuid>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    Uuid::deserialize(deserializer).map(Some)
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct LinkDecisionChatRequest {
    pub issue_id: i64,
    pub wait_id: i64,
    pub agent_id: Uuid,
    pub request_hash: String,
    #[serde(default)]
    pub delivered: bool,
    #[serde(default)]
    pub missing: bool,
    #[serde(default, deserialize_with = "deserialize_non_null_uuid")]
    pub previous_agent_id: Option<Uuid>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub struct LinkDecisionChatResponse {
    pub linked: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct ResolveDecisionChatRequest {
    pub issue_id: i64,
    pub wait_id: i64,
    pub agent_id: Uuid,
    pub request_hash: String,
    pub answer: String,
    #[serde(default)]
    pub amend: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ResolveDecisionChatResponse {
    pub resolved: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub amended: Option<bool>,
    #[serde(flatten)]
    delivery: Option<serde_json::Value>,
}

impl ResolveDecisionChatResponse {
    pub fn resolved_only(resolved: bool) -> Self {
        Self {
            resolved,
            amended: None,
            delivery: None,
        }
    }

    pub fn with_amendment(resolved: bool, amended: bool) -> Self {
        Self {
            resolved,
            amended: Some(amended),
            delivery: None,
        }
    }
}

pub(super) fn decision_wait<'a>(wait: &'a WaitRecord, owner: &str) -> Option<(i64, &'a str)> {
    if owner.is_empty()
        || wait.username.as_deref() != Some(owner)
        || !matches!(wait.kind.as_deref(), None | Some("user" | "person"))
        || !matches!(wait.state.as_deref(), None | Some("holding"))
    {
        return None;
    }
    let (marker, question) = wait.note.as_deref()?.trim().split_once('\n')?;
    if marker.trim_end_matches('\r') != NOTE_MARKER {
        return None;
    }
    let question = question.trim();
    let id = wait.id.filter(|id| *id > 0)?;
    if question.is_empty() || question.len() > 6_000 {
        return None;
    }
    Some((id, question))
}

fn validate_positive_id(id: i64, field: &str) -> Result<i64> {
    if id > 0 {
        Ok(id)
    } else {
        bail!("Invalid {field}")
    }
}

fn validate_non_empty<'a>(raw: &'a str, field: &str) -> Result<&'a str> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        bail!("Missing required field `{field}`")
    } else {
        Ok(trimmed)
    }
}

fn decode_decision_chats(
    prev: Option<serde_json::Value>,
) -> order_up_core::Result<Vec<PaseoDecisionChat>> {
    prev.map(serde_json::from_value)
        .transpose()
        .map(|chats| chats.unwrap_or_default())
        .map_err(|err| OrderUpError::InvalidData(err.to_string()))
}

fn encode_decision_chats(chats: &[PaseoDecisionChat]) -> order_up_core::Result<serde_json::Value> {
    serde_json::to_value(chats).map_err(|err| OrderUpError::InvalidData(err.to_string()))
}

impl Controller {
    pub(super) fn decision_calls(
        &self,
        issue: &Issue,
        chats: &[PaseoDecisionChat],
    ) -> Vec<DecisionCall> {
        if !matches!(issue.status.as_str(), "backlog" | "todo" | "active") {
            return Vec::new();
        }
        issue
            .waits
            .iter()
            .filter_map(|wait| decision_wait(wait, &self.deps.config.owner))
            .map(|(wait_id, question)| {
                let request_hash = decision_text_hash(question);
                let chat = chats.iter().find(|chat| {
                    chat.issue_id == issue.id
                        && chat.wait_id == wait_id
                        && chat.request_hash == request_hash
                });
                DecisionCall {
                    wait_id,
                    question: question.to_owned(),
                    request_hash,
                    agent_id: chat.map(|chat| chat.agent_id),
                    delivered: chat.is_some_and(|chat| chat.delivered),
                }
            })
            .collect()
    }

    pub(super) async fn pending_decision_calls(&self) -> Result<Vec<PendingDecisionCallsRow>> {
        let chats = self.deps.db.read_handle().paseo_decision_chats().await?;
        let issues = self.deps.tracker.issues().await?;
        let rows = issues
            .iter()
            .filter_map(|issue| {
                let decision_calls = self.decision_calls(issue, &chats);
                (!decision_calls.is_empty()).then(|| PendingDecisionCallsRow {
                    issue_id: issue.id,
                    issue_ref: issue.identifier.clone(),
                    decision_calls,
                })
            })
            .collect();
        Ok(rows)
    }

    pub(super) async fn remove_decision_chat(&self, issue_id: i64, wait_id: i64) -> Result<()> {
        self.deps
            .db
            .update_setting_atomic(PASEO_DECISION_CHATS.to_owned(), move |prev| {
                let mut chats = decode_decision_chats(prev)?;
                chats.retain(|chat| (chat.issue_id, chat.wait_id) != (issue_id, wait_id));
                Ok((encode_decision_chats(&chats)?, ()))
            })
            .await?;
        Ok(())
    }

    pub(super) async fn prune_decision_chats(&self) -> Result<()> {
        let initial = self.deps.db.read_handle().paseo_decision_chats().await?;
        if initial.is_empty() {
            return Ok(());
        }
        let issues = self.deps.tracker.issues().await?;
        let stale: BTreeSet<(i64, i64, String, Uuid)> = initial
            .into_iter()
            .filter(|chat| {
                !issues
                    .iter()
                    .find(|issue| issue.id == chat.issue_id)
                    .is_some_and(|issue| {
                        self.decision_calls(issue, std::slice::from_ref(chat))
                            .iter()
                            .any(|call| call.agent_id == Some(chat.agent_id))
                    })
            })
            .map(|chat| {
                (
                    chat.issue_id,
                    chat.wait_id,
                    chat.request_hash,
                    chat.agent_id,
                )
            })
            .collect();
        if stale.is_empty() {
            return Ok(());
        }
        self.deps
            .db
            .update_setting_atomic(PASEO_DECISION_CHATS.to_owned(), move |prev| {
                let mut chats = decode_decision_chats(prev)?;
                chats.retain(|chat| {
                    !stale.contains(&(
                        chat.issue_id,
                        chat.wait_id,
                        chat.request_hash.clone(),
                        chat.agent_id,
                    ))
                });
                Ok((encode_decision_chats(&chats)?, ()))
            })
            .await?;
        Ok(())
    }

    pub(super) async fn link_decision_chat(
        &self,
        request: LinkDecisionChatRequest,
    ) -> Result<LinkDecisionChatResponse> {
        let issue_id = validate_positive_id(request.issue_id, "issue_id")?;
        let wait_id = validate_positive_id(request.wait_id, "wait_id")?;
        let agent_id = request.agent_id;
        let hash = validate_non_empty(&request.request_hash, "request_hash")?.to_owned();
        let delivered = request.delivered;
        let missing = request.missing;
        let previous_agent_id = request.previous_agent_id;
        let _wait_guard = self.decision_wait_locks.lock((issue_id, wait_id)).await;
        let issue = self.deps.tracker.issue(issue_id, None).await?;
        if !self
            .decision_calls(&issue, &[])
            .iter()
            .any(|call| call.wait_id == wait_id && call.request_hash == hash)
        {
            bail!("The Paseo decision question is no longer current.");
        }
        let issue_ref = issue.identifier;
        self.deps
            .db
            .update_setting_atomic(PASEO_DECISION_CHATS.to_owned(), move |prev| {
                let mut chats = decode_decision_chats(prev)?;
                let current = chats.iter_mut().find(|other| {
                    other.issue_id == issue_id
                        && other.wait_id == wait_id
                        && other.request_hash == hash
                });
                if missing {
                    let Some(current) = current.filter(|current| current.agent_id == agent_id)
                    else {
                        return Err(OrderUpError::Conflict(
                            "The current decision chat link changed.".to_owned(),
                        ));
                    };
                    current.delivered = false;
                    return Ok((encode_decision_chats(&chats)?, ()));
                }
                match (current, delivered) {
                    (Some(current), _)
                        if current.agent_id == agent_id && (current.delivered || !delivered) =>
                    {
                        return Ok((encode_decision_chats(&chats)?, ()));
                    }
                    (Some(current), true) if current.agent_id == agent_id => {
                        current.delivered = true;
                    }
                    (_, true) => {
                        return Err(OrderUpError::Conflict(
                            "The current decision chat link changed.".to_owned(),
                        ));
                    }
                    (current, false) => {
                        if current.map(|current| current.agent_id) != previous_agent_id {
                            return Err(OrderUpError::Conflict(
                                "The current decision chat link changed.".to_owned(),
                            ));
                        }
                        chats
                            .retain(|other| (other.issue_id, other.wait_id) != (issue_id, wait_id));
                        chats.push(PaseoDecisionChat {
                            issue_id,
                            issue_ref,
                            wait_id,
                            request_hash: hash,
                            agent_id,
                            delivered: false,
                        });
                    }
                }
                Ok((encode_decision_chats(&chats)?, ()))
            })
            .await?;
        Ok(LinkDecisionChatResponse { linked: true })
    }

    // Pin the exact question before clearing the blocker. A later attempt must
    // never inherit delivery intended for a previous worker.
    async fn decision_reply(
        &self,
        issue: &Issue,
        wait_id: i64,
        question: &str,
        answer: &str,
    ) -> Result<Option<ReplyRunQuestionRpcRequest>> {
        let Some(pending) = self
            .deps
            .db
            .read_handle()
            .pending_decision_question(issue.id, &issue.identifier)
            .await?
        else {
            return Ok(None);
        };
        // Review interruptions and other stops also use needs_you. Only
        // answer a worker question when the blocker actually asks it.
        let prompt = question
            .strip_prefix("Question:")
            .or_else(|| question.rsplit_once("\nQuestion:").map(|(_, text)| text))
            .unwrap_or(question)
            .trim();
        if pending.prompt.trim() != question && pending.prompt.trim() != prompt {
            return Ok(None);
        }
        Ok(Some(ReplyRunQuestionRpcRequest {
            run_id: pending.run_id,
            attempt: pending.attempt,
            question_id: pending.question_id,
            answer: answer.to_owned(),
            reply_id: Some(format!("decision:{}:{wait_id}", issue.id)),
            owner: None,
        }))
    }

    pub(super) async fn resolve_decision_chat(
        &self,
        request: ResolveDecisionChatRequest,
        paseo_thread: Option<&str>,
    ) -> Result<ResolveDecisionChatResponse> {
        let issue_id = validate_positive_id(request.issue_id, "issue_id")?;
        let wait_id = validate_positive_id(request.wait_id, "wait_id")?;
        let agent_id = request.agent_id;
        let hash = validate_non_empty(&request.request_hash, "request_hash")?;
        let answer = request.answer.trim();
        if answer.is_empty() || answer.len() > 2_000 {
            bail!("Enter a decision of at most 2,000 bytes.");
        }
        let _guard = self.decision_wait_locks.lock((issue_id, wait_id)).await;
        let chats = self.deps.db.read_handle().paseo_decision_chats().await?;
        let projects = self.deps.tracker.projects().await?;
        let issue = self.deps.tracker.issue(issue_id, Some(&projects)).await?;
        let wait_exists = issue.waits.iter().any(|wait| wait.id == Some(wait_id));
        let amend = request.amend;
        if wait_exists {
            let calls = self.decision_calls(&issue, &chats);
            let Some(call) = calls.iter().find(|call| {
                call.wait_id == wait_id
                    && call.agent_id == Some(agent_id)
                    && call.request_hash == hash
            }) else {
                return Ok(ResolveDecisionChatResponse::with_amendment(false, false));
            };
            if !call.delivered {
                bail!("Order Up has not confirmed delivery of the Paseo decision question.");
            }
        }

        let prefix = format!("<!-- order-up-paseo-decision:{wait_id}:{hash}:");
        let chat_prefix = format!("{prefix}{agent_id}:");
        let answer_hash = decision_text_hash(answer);
        let marker = format!("{chat_prefix}{answer_hash} -->");
        let thread = paseo_thread.map_or_else(
            || format!("Paseo chat ID: `{agent_id}`"),
            |url| format!("[Paseo chat]({url})"),
        );
        let heading = if wait_exists {
            "Decision recorded from Paseo"
        } else {
            "Revised decision from Paseo"
        };
        let content = format!("{marker}\n**{heading}**\n\n{answer}\n\n{thread}");
        let mut offset = 0;
        let last_receipt = loop {
            let page = match self.deps.tracker.comments_page(issue_id, 200, offset).await {
                Ok(page) => page,
                Err(AdapterError::OversizedTrackerComment) => {
                    // Lific refuses a page only when the first row cannot fit.
                    // Its error explicitly permits skipping that one historical comment.
                    offset += 1;
                    continue;
                }
                Err(error) => return Err(error.into()),
            };
            if let Some(receipt) = page
                .iter()
                .filter_map(|comment| comment.get("content")?.as_str())
                .find(|body| body.starts_with(&prefix))
            {
                break Some(receipt.to_owned());
            }
            if page.is_empty() {
                break None;
            }
            offset += page.len();
        };
        let key = format!("{issue_id}:{wait_id}:{hash}");
        if !wait_exists {
            // A board refresh may already have pruned the link. Both initial and
            // finished-turn replays can arrive after the tracker cleared the wait.
            // Only the latest receipt for this question and chat can confirm one.
            let Some(receipt) = last_receipt.filter(|body| body.starts_with(&chat_prefix)) else {
                return Ok(ResolveDecisionChatResponse::with_amendment(false, false));
            };
            let original =
                format!("{marker}\n**Decision recorded from Paseo**\n\n{answer}\n\n{thread}");
            if receipt == original {
                let recorded = self
                    .deps
                    .db
                    .owner_decisions(&issue.identifier)
                    .await?
                    .iter()
                    .any(|row| row.paseo_key.as_deref() == Some(key.as_str()));
                if !recorded {
                    self.record_owner_decision_lesson(
                        &issue,
                        Some(format!("owner-paseo-decision:{key}")),
                        "stated",
                        clip_lesson_summary(answer, 800),
                    )
                    .await?;
                }
                self.remove_decision_chat(issue_id, wait_id).await?;
                return Ok(ResolveDecisionChatResponse::with_amendment(
                    !recorded,
                    amend && recorded,
                ));
            }
            if !amend {
                return Ok(ResolveDecisionChatResponse::with_amendment(false, false));
            }
            let changed = receipt != content;
            if changed {
                self.deps.tracker.comment(issue_id, &content).await?;
            }
            // A repeated answer after an intervening change is a new event. The
            // answer hash alone would collide with its previous history entry.
            let summary = format!("Revised decision: {}", clip_lesson_summary(answer, 780));
            if changed
                || !self
                    .deps
                    .db
                    .owner_decisions(&issue.identifier)
                    .await?
                    .iter()
                    .any(|row| {
                        row.paseo_key.as_deref() == Some(key.as_str()) && row.summary == summary
                    })
            {
                self.record_owner_decision_lesson(
                    &issue,
                    Some(format!(
                        "owner-paseo-amendment:{key}:{answer_hash}:{}",
                        Uuid::new_v4()
                    )),
                    "instructed",
                    summary,
                )
                .await?;
            }
            return Ok(ResolveDecisionChatResponse::with_amendment(false, true));
        }
        if last_receipt.as_deref() != Some(content.as_str()) {
            self.deps.tracker.comment(issue_id, &content).await?;
        }
        let current = self.deps.tracker.issue(issue_id, Some(&projects)).await?;
        if !current.waits.iter().any(|wait| wait.id == Some(wait_id)) {
            self.remove_decision_chat(issue_id, wait_id).await?;
            return Ok(ResolveDecisionChatResponse::resolved_only(false));
        }
        let call = self
            .decision_calls(&current, &[])
            .into_iter()
            .find(|call| call.wait_id == wait_id && call.request_hash == hash)
            .ok_or_else(|| {
                anyhow::anyhow!("The Paseo decision question changed before it could be cleared.")
            })?;
        let reply = self
            .decision_reply(&current, wait_id, &call.question, answer)
            .await?;
        // Lific 2.11.1 exposes create and delete for waits. A replacement gets a new ID
        // because issue_waits uses AUTOINCREMENT. DELETE checks both issue and wait IDs.
        // https://github.com/VoidNullable/lific/blob/v2.11.1/migrations/054_issue_waits.sql#L34
        // https://github.com/VoidNullable/lific/blob/v2.11.1/src/db/queries/waits.rs#L343-L351
        match self.deps.tracker.clear_wait(issue_id, wait_id).await {
            Ok(_) => {}
            Err(AdapterError::Refused {
                status: Some(404), ..
            }) => {
                self.remove_decision_chat(issue_id, wait_id).await?;
                return Ok(ResolveDecisionChatResponse::resolved_only(false));
            }
            Err(err) => return Err(err.into()),
        }
        self.record_owner_decision_lesson(
            &current,
            Some(format!("owner-paseo-decision:{key}")),
            "stated",
            clip_lesson_summary(answer, 800),
        )
        .await?;
        self.remove_decision_chat(issue_id, wait_id).await?;
        // The tracker has committed the decision. Report delivery separately
        // so a rejected reply cannot make a client retry the tracker mutation.
        let delivery = match reply {
            Some(request) => match self.rpc_reply_run_question(&request, Some(issue_id)).await {
                Ok(result) => result,
                Err(error) => {
                    tracing::warn!(issue_id, wait_id, run_id = %request.run_id, %error,
                        "decision recorded but worker reply failed");
                    serde_json::json!({
                        "delivery_mode": "recorded", "delivered": false, "release_approval": false,
                        "message": "Decision recorded. Check the current run before replying again."
                    })
                }
            },
            None => serde_json::json!({
                "delivery_mode": "no_waiting_run", "delivered": false, "release_approval": false,
                "message": "Decision recorded. No current run was waiting for this question."
            }),
        };
        Ok(ResolveDecisionChatResponse {
            delivery: Some(delivery),
            ..ResolveDecisionChatResponse::resolved_only(true)
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn decision_chat_requests_and_responses_match_wire_json() {
        let agent_id = Uuid::parse_str("f01fcb8a-97bb-47c2-827e-2091e9a9a140").unwrap();
        let prev_id = Uuid::parse_str("5ddef59f-e14d-4ec4-9aa7-6a468192e784").unwrap();

        let link: LinkDecisionChatRequest = serde_json::from_value(json!({
            "action": "link_decision_chat",
            "issue_id": 92,
            "wait_id": 11,
            "agent_id": agent_id.to_string(),
            "request_hash": "abc123",
            "previous_agent_id": prev_id.to_string()
        }))
        .unwrap();
        assert_eq!(link.issue_id, 92);
        assert_eq!(link.wait_id, 11);
        assert_eq!(link.agent_id, agent_id);
        assert!(!link.delivered);
        assert!(!link.missing);
        assert_eq!(link.previous_agent_id, Some(prev_id));

        let link_without_prev: LinkDecisionChatRequest = serde_json::from_value(json!({
            "action": "link_decision_chat",
            "issue_id": 92,
            "wait_id": 11,
            "agent_id": agent_id.to_string(),
            "request_hash": "abc123"
        }))
        .unwrap();
        assert_eq!(link_without_prev.previous_agent_id, None);

        // Explicit `null` for `previous_agent_id` must be rejected rather than treated as omitted.
        assert!(serde_json::from_value::<LinkDecisionChatRequest>(json!({
            "issue_id": 92,
            "wait_id": 11,
            "agent_id": agent_id.to_string(),
            "request_hash": "abc123",
            "previous_agent_id": null
        }))
        .is_err());

        assert!(serde_json::from_value::<LinkDecisionChatRequest>(json!({
            "issue_id": 92,
            "wait_id": 11,
            "agent_id": "not-a-uuid",
            "request_hash": "abc123"
        }))
        .is_err());

        let resolve: ResolveDecisionChatRequest = serde_json::from_value(json!({
            "action": "resolve_decision_chat",
            "issue_id": 92,
            "wait_id": 11,
            "agent_id": agent_id.to_string(),
            "request_hash": "abc123",
            "answer": "Ship it",
            "amend": true,
            "_paseo_thread": "paseo://h/host/agent/123"
        }))
        .unwrap();
        assert!(resolve.amend);
        assert_eq!(resolve.answer, "Ship it");

        assert_eq!(
            serde_json::to_value(LinkDecisionChatResponse { linked: true }).unwrap(),
            json!({ "linked": true })
        );
        assert_eq!(
            serde_json::to_value(ResolveDecisionChatResponse::resolved_only(true)).unwrap(),
            json!({ "resolved": true })
        );
        assert_eq!(
            serde_json::to_value(ResolveDecisionChatResponse::with_amendment(false, false))
                .unwrap(),
            json!({ "resolved": false, "amended": false })
        );
        assert_eq!(
            serde_json::to_value(PendingDecisionCallsRow {
                issue_id: 92,
                issue_ref: "LAB-92".to_owned(),
                decision_calls: vec![DecisionCall {
                    wait_id: 11,
                    question: "Proceed?".to_owned(),
                    request_hash: "deadbeef".to_owned(),
                    agent_id: None,
                    delivered: false,
                }],
            })
            .unwrap(),
            json!({
                "issueId": 92,
                "issueRef": "LAB-92",
                "decisionCalls": [{
                    "waitId": 11,
                    "question": "Proceed?",
                    "requestHash": "deadbeef",
                    "delivered": false
                }]
            })
        );
    }
}
