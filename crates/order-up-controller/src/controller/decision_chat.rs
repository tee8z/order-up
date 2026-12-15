use anyhow::{anyhow, bail, Result};
use order_up_adapters::tracker::{Issue, WaitRecord};
use order_up_adapters::AdapterError;
use order_up_core::workstreams::{PaseoDecisionChat, PASEO_DECISION_CHATS};
use serde::Serialize;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use super::{clip_lesson_summary, req_str, Controller};

const NOTE_MARKER: &str = "Paseo decision";

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct DecisionCall<'a> {
    pub(super) wait_id: i64,
    question: &'a str,
    request_hash: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) agent_id: Option<Uuid>,
    pub(super) delivered: bool,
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

fn text_hash(text: &str) -> String {
    format!("{:x}", Sha256::digest(text.as_bytes()))
}

fn positive_id(request: &Value, field: &str) -> Result<i64> {
    request
        .get(field)
        .and_then(Value::as_i64)
        .filter(|id| *id > 0)
        .ok_or_else(|| anyhow!("Invalid {field}"))
}

impl Controller {
    pub(super) fn decision_calls<'a>(
        &self,
        issue: &'a Issue,
        chats: &[PaseoDecisionChat],
    ) -> Vec<DecisionCall<'a>> {
        if !matches!(issue.status.as_str(), "backlog" | "todo" | "active") {
            return Vec::new();
        }
        issue
            .waits
            .iter()
            .filter_map(|wait| decision_wait(wait, &self.deps.config.owner))
            .map(|(wait_id, question)| {
                let request_hash = text_hash(question);
                let chat = chats.iter().find(|chat| {
                    chat.issue_id == issue.id
                        && chat.wait_id == wait_id
                        && chat.request_hash == request_hash
                });
                DecisionCall {
                    wait_id,
                    question,
                    request_hash,
                    agent_id: chat.map(|chat| chat.agent_id),
                    delivered: chat.is_some_and(|chat| chat.delivered),
                }
            })
            .collect()
    }

    pub(super) async fn pending_decision_calls(&self) -> Result<Value> {
        let chats = self.deps.db.read_handle().paseo_decision_chats().await?;
        let issues = self.deps.tracker.issues().await?;
        let rows: Vec<Value> = issues
            .iter()
            .filter_map(|issue| {
                let calls = self.decision_calls(issue, &chats);
                (!calls.is_empty()).then(|| {
                    json!({
                        "issueId": issue.id,
                        "issueRef": issue.identifier,
                        "decisionCalls": calls,
                    })
                })
            })
            .collect();
        Ok(json!(rows))
    }

    async fn save_decision_chats(&self, chats: &[PaseoDecisionChat]) -> Result<()> {
        self.deps
            .db
            .set_setting(
                PASEO_DECISION_CHATS.to_owned(),
                serde_json::to_value(chats)?,
            )
            .await?;
        Ok(())
    }

    pub(super) async fn remove_decision_chat(&self, issue_id: i64, wait_id: i64) -> Result<()> {
        let mut chats = self.deps.db.read_handle().paseo_decision_chats().await?;
        let before = chats.len();
        chats.retain(|chat| (chat.issue_id, chat.wait_id) != (issue_id, wait_id));
        if chats.len() != before {
            self.save_decision_chats(&chats).await?;
        }
        Ok(())
    }

    pub(super) async fn prune_decision_chats(&self) -> Result<()> {
        let _guard = self.decision_chats_lock.lock().await;
        let mut chats = self.deps.db.read_handle().paseo_decision_chats().await?;
        if chats.is_empty() {
            return Ok(());
        }
        let issues = self.deps.tracker.issues().await?;
        let before = chats.len();
        chats.retain(|chat| {
            issues
                .iter()
                .find(|issue| issue.id == chat.issue_id)
                .is_some_and(|issue| {
                    self.decision_calls(issue, std::slice::from_ref(chat))
                        .iter()
                        .any(|call| call.agent_id == Some(chat.agent_id))
                })
        });
        if chats.len() != before {
            self.save_decision_chats(&chats).await?;
        }
        Ok(())
    }

    pub(super) async fn link_decision_chat(&self, request: &Value) -> Result<Value> {
        let issue_id = positive_id(request, "issue_id")?;
        let wait_id = positive_id(request, "wait_id")?;
        let agent_id = Uuid::parse_str(req_str(request, "agent_id")?)?;
        let hash = req_str(request, "request_hash")?;
        let delivered = request.get("delivered").and_then(Value::as_bool) == Some(true);
        let missing = request.get("missing").and_then(Value::as_bool) == Some(true);
        let previous_agent_id = request
            .get("previous_agent_id")
            .map(|value| -> Result<Uuid> {
                let id = value
                    .as_str()
                    .ok_or_else(|| anyhow!("Invalid previous agent ID"))?;
                Uuid::parse_str(id).map_err(Into::into)
            })
            .transpose()?;
        let _guard = self.decision_chats_lock.lock().await;
        let issue = self.deps.tracker.issue(issue_id, None).await?;
        if !self
            .decision_calls(&issue, &[])
            .iter()
            .any(|call| call.wait_id == wait_id && call.request_hash == hash)
        {
            bail!("The Paseo decision question is no longer current.");
        }
        let mut chats = self.deps.db.read_handle().paseo_decision_chats().await?;
        let current = chats.iter_mut().find(|other| {
            other.issue_id == issue_id && other.wait_id == wait_id && other.request_hash == hash
        });
        if missing {
            let Some(current) = current.filter(|current| current.agent_id == agent_id) else {
                bail!("The current decision chat link changed.");
            };
            if current.delivered {
                current.delivered = false;
                self.save_decision_chats(&chats).await?;
            }
            return Ok(json!({ "linked": true }));
        }
        match (current, delivered) {
            (Some(current), _)
                if current.agent_id == agent_id && (current.delivered || !delivered) =>
            {
                return Ok(json!({ "linked": true }))
            }
            (Some(current), true) if current.agent_id == agent_id => current.delivered = true,
            (_, true) => bail!("The current decision chat link changed."),
            (current, false) => {
                if current.map(|current| current.agent_id) != previous_agent_id {
                    bail!("The current decision chat link changed.");
                }
                chats.retain(|other| (other.issue_id, other.wait_id) != (issue_id, wait_id));
                chats.push(PaseoDecisionChat {
                    issue_id,
                    issue_ref: issue.identifier,
                    wait_id,
                    request_hash: hash.to_owned(),
                    agent_id,
                    delivered: false,
                });
            }
        }
        self.save_decision_chats(&chats).await?;
        Ok(json!({ "linked": true }))
    }

    pub(super) async fn resolve_decision_chat(&self, request: &Value) -> Result<Value> {
        let issue_id = positive_id(request, "issue_id")?;
        let wait_id = positive_id(request, "wait_id")?;
        let agent_id = Uuid::parse_str(req_str(request, "agent_id")?)?;
        let hash = req_str(request, "request_hash")?;
        let answer = req_str(request, "answer")?.trim();
        if answer.is_empty() || answer.len() > 2_000 {
            bail!("Enter a decision of at most 2,000 bytes.");
        }
        let _guard = self.decision_chats_lock.lock().await;
        let chats = self.deps.db.read_handle().paseo_decision_chats().await?;
        let projects = self.deps.tracker.projects().await?;
        let issue = self.deps.tracker.issue(issue_id, Some(&projects)).await?;
        let wait_exists = issue.waits.iter().any(|wait| wait.id == Some(wait_id));
        let amend = request.get("amend").and_then(Value::as_bool) == Some(true);
        if wait_exists {
            let calls = self.decision_calls(&issue, &chats);
            let Some(call) = calls.iter().find(|call| {
                call.wait_id == wait_id
                    && call.agent_id == Some(agent_id)
                    && call.request_hash == hash
            }) else {
                return Ok(json!({ "resolved": false, "amended": false }));
            };
            if !call.delivered {
                bail!("Order Up has not confirmed delivery of the Paseo decision question.");
            }
        }

        let prefix = format!("<!-- order-up-paseo-decision:{wait_id}:{hash}:");
        let chat_prefix = format!("{prefix}{agent_id}:");
        let answer_hash = text_hash(answer);
        let marker = format!("{chat_prefix}{answer_hash} -->");
        let thread = request
            .get("_paseo_thread")
            .and_then(Value::as_str)
            .map_or_else(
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
                return Ok(json!({ "resolved": false, "amended": false }));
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
                return Ok(json!({ "resolved": !recorded, "amended": amend && recorded }));
            }
            if !amend {
                return Ok(json!({ "resolved": false, "amended": false }));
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
            return Ok(json!({ "resolved": false, "amended": true }));
        }
        if last_receipt.as_deref() != Some(content.as_str()) {
            self.deps.tracker.comment(issue_id, &content).await?;
        }
        let current = self.deps.tracker.issue(issue_id, Some(&projects)).await?;
        if !current.waits.iter().any(|wait| wait.id == Some(wait_id)) {
            self.remove_decision_chat(issue_id, wait_id).await?;
            return Ok(json!({ "resolved": false }));
        }
        if !self
            .decision_calls(&current, &[])
            .iter()
            .any(|call| call.wait_id == wait_id && call.request_hash == hash)
        {
            bail!("The Paseo decision question changed before it could be cleared.");
        }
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
                return Ok(json!({ "resolved": false }));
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
        Ok(json!({ "resolved": true }))
    }
}
