//! Strongly-typed controller RPC request envelopes and out-of-band trusted origin metadata.
//!
//! External HTTP JSON payloads decode into [`ControllerRpcRequest`] and can never
//! construct or spoof [`TrustedRpcOrigin`], which `order-up-server` supplies out-of-band
//! after verifying HMAC headers and server configuration.

use crate::controller::decision_chat::{LinkDecisionChatRequest, ResolveDecisionChatRequest};
use crate::paseo_origin::VerifiedPaseoOrigin;
use anyhow::{anyhow, bail, Result};
use serde::{Deserialize, Deserializer};
use serde_json::Value;

/// Server-verified metadata attached out-of-band to a controller RPC call.
///
/// Untrusted external JSON payloads can never supply or overwrite these fields.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TrustedRpcOrigin {
    pub verified_paseo_origin: Option<VerifiedPaseoOrigin>,
    pub paseo_thread: Option<String>,
}

/// Deserialize an optional field where omission yields `None` while explicit JSON `null`
/// fails decoding.
pub fn deserialize_non_null_option<'de, T, D>(
    deserializer: D,
) -> std::result::Result<Option<T>, D::Error>
where
    T: Deserialize<'de>,
    D: Deserializer<'de>,
{
    T::deserialize(deserializer).map(Some)
}

/// Deserialize a tri-state JSON patch field:
/// - omitted -> `None` (leave existing value unchanged)
/// - explicit `null` -> `Some(None)` (clear existing value)
/// - explicit value -> `Some(Some(val))` (set value)
pub fn deserialize_nullable_patch<'de, T, D>(
    deserializer: D,
) -> std::result::Result<Option<Option<T>>, D::Error>
where
    T: Deserialize<'de>,
    D: Deserializer<'de>,
{
    Option::<T>::deserialize(deserializer).map(Some)
}

/// Deserialize a presence-only marker field so even explicit `null` records `Some(())`.
fn deserialize_present_marker<'de, D>(deserializer: D) -> std::result::Result<Option<()>, D::Error>
where
    D: Deserializer<'de>,
{
    let _ = serde::de::IgnoredAny::deserialize(deserializer)?;
    Ok(Some(()))
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct LificStatusRpcRequest {
    pub root: String,
    pub handoff: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct DetailRpcRequest {
    pub issue_id: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct CreateIssueRpcRequest {
    pub project: String,
    pub title: String,
    #[serde(default)]
    pub description: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct ReplyIssueRpcRequest {
    pub issue_id: i64,
    pub content: String,
    #[serde(default)]
    pub context_only: Option<bool>,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct EditIssueRpcRequest {
    pub issue_id: i64,
    pub seq: i64,
    pub title: String,
    #[serde(default)]
    pub description: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct ClearWaitRpcRequest {
    pub issue_id: i64,
    pub wait_id: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct UpdateIssueRpcRequest {
    pub issue_id: i64,
    pub seq: i64,
    pub status: String,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct QueueIssueRpcRequest {
    #[serde(default)]
    pub issue_id: Option<i64>,
    #[serde(default)]
    pub seq: Option<i64>,
    #[serde(default)]
    pub target_id: Option<String>,
    #[serde(default)]
    pub stage_id: Option<String>,
    #[serde(default)]
    pub kind: Option<String>,
    #[serde(default)]
    pub task: Option<Value>,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct EnqueueRunRpcRequest {
    #[serde(
        default,
        alias = "handoffId",
        deserialize_with = "deserialize_present_marker"
    )]
    pub handoff_id_present: Option<()>,
    pub target_id: String,
    pub title: String,
    pub instructions: String,
    #[serde(default)]
    pub identifier: Option<String>,
    #[serde(default)]
    pub kind: Option<String>,
    #[serde(default)]
    pub pr_url: Option<String>,
    #[serde(default)]
    pub pr_number: Option<u64>,
    #[serde(default)]
    pub task: Option<Value>,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct PromoteRuleRpcRequest {
    pub target_id: String,
    pub proposal_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct ConsolidateSkillsRpcRequest {
    #[serde(default)]
    pub area: Option<String>,
    pub target_id: String,
    #[serde(default)]
    pub limit: Option<i64>,
    #[serde(default)]
    pub min_lessons: Option<u64>,
    #[serde(default)]
    pub dry_run: Option<bool>,
    #[serde(default)]
    pub title: Option<String>,
    #[serde(default)]
    pub identifier: Option<String>,
    #[serde(default)]
    pub kind: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct BootstrapVerificationRpcRequest {
    pub target_id: String,
    #[serde(default)]
    pub title: Option<String>,
    #[serde(default)]
    pub identifier: Option<String>,
    #[serde(default)]
    pub kind: Option<String>,
    #[serde(default)]
    pub surface: Option<String>,
    #[serde(default)]
    pub focus_features: Option<Vec<Value>>,
    #[serde(default)]
    pub instructions: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct MarkLessonsConsolidatedRpcRequest {
    #[serde(default)]
    pub lesson_ids: Option<Vec<Value>>,
    #[serde(default)]
    pub run_id: Option<String>,
    #[serde(default)]
    pub consolidated_at: Option<Value>,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct AttachSessionRpcRequest {
    #[serde(default)]
    pub target_id: Option<String>,
    #[serde(default)]
    pub title: Option<String>,
    #[serde(default)]
    pub instructions: Option<String>,
    #[serde(default)]
    pub agent_id: Option<String>,
    #[serde(default)]
    pub provider: Option<String>,
    #[serde(default)]
    pub identifier: Option<String>,
    #[serde(default)]
    pub kind: Option<String>,
    #[serde(default)]
    pub model: Option<String>,
    #[serde(default)]
    pub branch: Option<String>,
    #[serde(default)]
    pub pr_url: Option<String>,
    #[serde(default)]
    pub base: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct ReplyRunQuestionRpcRequest {
    pub run_id: String,
    pub question_id: String,
    pub attempt: i64,
    pub answer: String,
    #[serde(default)]
    pub reply_id: Option<String>,
    #[serde(default)]
    pub owner: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct RunIdRpcRequest {
    pub run_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PaseoPrRpcRequest {
    pub run_id: String,
    pub head: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UpdateBranchRpcRequest {
    pub run_id: String,
    pub head: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReconcilePrCloseRpcRequest {
    pub run_id: String,
    pub head: String,
    pub closed_head: String,
}

impl ReconcilePrCloseRpcRequest {
    /// Validate both the original publication and the separately confirmed closed head.
    pub fn validate(self) -> Result<(UpdateBranchRpcRequest, String)> {
        let original = UpdateBranchRpcRequest {
            run_id: self.run_id,
            head: self.head,
        };
        original.validate()?;
        if self.closed_head == original.head
            || !order_up_core::is_valid_git_sha1(&self.closed_head)
            || self.closed_head.bytes().any(|b| b.is_ascii_uppercase())
        {
            bail!("Expected a distinct lowercase closed head SHA");
        }
        Ok((original, self.closed_head))
    }
}

impl UpdateBranchRpcRequest {
    /// Validate that `run_id` is a canonical non-nil UUID and `head` is a full
    /// lowercase 40-hex commit SHA.
    pub fn validate(&self) -> Result<(uuid::Uuid, &str)> {
        if self.run_id.is_empty() {
            bail!("Missing required field `run_id`");
        }
        let run_uuid = uuid::Uuid::parse_str(&self.run_id)
            .map_err(|_| anyhow!("`run_id` must be a valid original run UUID"))?;
        if run_uuid.is_nil() || self.run_id != run_uuid.to_string() {
            bail!("`run_id` must be a canonical lowercase non-nil UUID");
        }
        if self.head.is_empty() {
            bail!("Missing required field `head`");
        }
        if self.head.len() != 40
            || !self
                .head
                .bytes()
                .all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
        {
            bail!("`head` must be a full lowercase 40-hex commit SHA");
        }
        Ok((run_uuid, self.head.as_str()))
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DraftDescriptionRpcRequest {
    pub run_id: String,
    pub head: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EditDraftDescriptionRpcRequest {
    pub run_id: String,
    pub head: String,
    pub body_sha256: String,
    pub old_text: String,
    pub new_text: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LinkReplacementRpcRequest {
    pub run_id: String,
    pub replacement_run_id: String,
    pub attempt: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct PublishRpcRequest {
    pub run_id: String,
    pub head: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct ScheduleRpcRequest {
    #[serde(default)]
    pub enabled: Option<bool>,
    #[serde(default, deserialize_with = "deserialize_non_null_option")]
    pub hour: Option<u64>,
    #[serde(default, deserialize_with = "deserialize_non_null_option")]
    pub minute: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct AgentsRpcRequest {
    #[serde(default)]
    pub revision: Option<u64>,
    #[serde(default)]
    pub operation: Option<String>,
    #[serde(default)]
    pub provider: Option<String>,
    #[serde(default)]
    pub model: Option<String>,
    #[serde(default, deserialize_with = "deserialize_nullable_patch")]
    pub coder: Option<Option<String>>,
    #[serde(default, deserialize_with = "deserialize_nullable_patch")]
    pub reviewer: Option<Option<String>>,
    #[serde(default, deserialize_with = "deserialize_nullable_patch")]
    pub advisor: Option<Option<String>>,
    #[serde(default, deserialize_with = "deserialize_nullable_patch")]
    pub recon: Option<Option<String>>,
    #[serde(default)]
    pub order: Option<Vec<Value>>,
    #[serde(default)]
    pub disabled: Option<Vec<Value>>,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct ReleaseCoderSlotRpcRequest {
    pub run_id: String,
    pub session: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct AbandonPublicationRpcRequest {
    pub run_id: String,
    pub head: String,
    pub reason: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct OrderStatusRpcRequest {
    pub order_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GitEnqueueRpcRequest {
    pub run_id: String,
    pub head: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct GitDequeueRpcRequest {
    pub id: i64,
}

#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct LandQueueAddRpcRequest {
    pub pr_number: u64,
    #[serde(default)]
    pub target_id: Option<String>,
    #[serde(default)]
    pub repository: Option<String>,
    #[serde(default)]
    pub after_pr: Option<Value>,
    #[serde(default)]
    pub queued_by: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct LandQueueRemoveRpcRequest {
    pub pr_number: u64,
    #[serde(default)]
    pub repository: Option<String>,
    #[serde(default)]
    pub target_id: Option<String>,
    #[serde(default)]
    pub reason: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct LandQueueStatusRpcRequest {
    #[serde(default)]
    pub repository: Option<String>,
    #[serde(default)]
    pub pr_number: Option<u64>,
    #[serde(default)]
    pub branch: Option<String>,
    #[serde(default)]
    pub active_only: Option<bool>,
    #[serde(default)]
    pub limit: Option<i64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LandQueueResolveFeedbackRpcRequest {
    pub pr_number: u64,
    #[serde(default)]
    pub repository: Option<String>,
    #[serde(default)]
    pub target_id: Option<String>,
    pub head_sha: String,
    pub snapshot_digest: String,
    pub decision: order_up_core::external_feedback::TrustedResolutionDecision,
    pub reason: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct PrVerifyRpcRequest {
    pub pr_number: u64,
    #[serde(default)]
    pub target_id: Option<String>,
    #[serde(default)]
    pub repository: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct BuilderWatcherRpcRequest {
    #[serde(default)]
    pub operation: Option<String>,
    #[serde(default)]
    pub enabled: Option<bool>,
    #[serde(default)]
    pub mode: Option<String>,
    #[serde(default)]
    pub tripwire_interval_secs: Option<u64>,
    #[serde(default)]
    pub audit_interval_secs: Option<u64>,
    #[serde(default)]
    pub anomaly_cooldown_secs: Option<u64>,
    #[serde(default)]
    pub max_remediations_per_hour: Option<u64>,
    #[serde(default)]
    pub max_issues_per_day: Option<u64>,
    #[serde(default, deserialize_with = "deserialize_nullable_patch")]
    pub provider: Option<Option<String>>,
    #[serde(default, deserialize_with = "deserialize_nullable_patch")]
    pub model: Option<Option<String>>,
    #[serde(default)]
    pub sync: Option<bool>,
    #[serde(default)]
    pub fingerprint: Option<String>,
    #[serde(default)]
    pub id: Option<String>,
}

/// Strongly-typed controller RPC envelope dispatched by `Controller::handle_rpc_with_origin`.
#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(tag = "action", rename_all = "snake_case")]
pub enum ControllerRpcRequest {
    LificStatus(LificStatusRpcRequest),
    Snapshot,
    ShareDigest {
        #[serde(skip)]
        server: String,
        before: Option<(String, String)>,
    },
    MarkShare {
        #[serde(skip)]
        server: String,
        #[serde(flatten)]
        request: order_up_db::share_digest::MarkShare,
    },
    Detail(DetailRpcRequest),
    Create(CreateIssueRpcRequest),
    Reply(ReplyIssueRpcRequest),
    Edit(EditIssueRpcRequest),
    ClearWait(ClearWaitRpcRequest),
    PendingDecisionCalls,
    LinkDecisionChat(Box<LinkDecisionChatRequest>),
    ResolveDecisionChat(Box<ResolveDecisionChatRequest>),
    Update(UpdateIssueRpcRequest),
    Queue(Box<QueueIssueRpcRequest>),
    EnqueueRun(Box<EnqueueRunRpcRequest>),
    PromoteRule(PromoteRuleRpcRequest),
    ConsolidateSkills(Box<ConsolidateSkillsRpcRequest>),
    BootstrapVerification(Box<BootstrapVerificationRpcRequest>),
    MarkLessonsConsolidated(MarkLessonsConsolidatedRpcRequest),
    AttachSession(Box<AttachSessionRpcRequest>),
    PostRunShare(Box<order_up_db::run_shares::PostShare>),
    ReplyRunShare(Box<order_up_db::run_shares::ReplyShare>),
    ReplyRunQuestion(Box<ReplyRunQuestionRpcRequest>),
    Cancel(RunIdRpcRequest),
    Retry(RunIdRpcRequest),
    PublishPr(PaseoPrRpcRequest),
    MergePr(PaseoPrRpcRequest),
    ResumePr(PaseoPrRpcRequest),
    VerifyPr(PaseoPrRpcRequest),
    RetryPrReview(PaseoPrRpcRequest),
    PrStatus(RunIdRpcRequest),
    UpdateBranch(UpdateBranchRpcRequest),
    ClosePr(UpdateBranchRpcRequest),
    ReconcilePrClose(ReconcilePrCloseRpcRequest),
    DraftDescription(DraftDescriptionRpcRequest),
    EditDraftDescription(Box<EditDraftDescriptionRpcRequest>),
    LinkReplacement(LinkReplacementRpcRequest),
    Publish(PublishRpcRequest),
    Schedule(ScheduleRpcRequest),
    Agents(Box<AgentsRpcRequest>),
    CoderSlots,
    ReleaseCoderSlot(ReleaseCoderSlotRpcRequest),
    AbandonPublication(AbandonPublicationRpcRequest),
    OrderStatus(OrderStatusRpcRequest),
    Enqueue(GitEnqueueRpcRequest),
    Dequeue(GitDequeueRpcRequest),
    QueueStatus,
    LandQueueAdd(LandQueueAddRpcRequest),
    LandQueueRemove(LandQueueRemoveRpcRequest),
    LandQueueStatus(LandQueueStatusRpcRequest),
    LandQueueResolveFeedback(LandQueueResolveFeedbackRpcRequest),
    PrVerify(PrVerifyRpcRequest),
    BuilderWatcher(Box<BuilderWatcherRpcRequest>),
}

impl ControllerRpcRequest {
    /// Decode a wire JSON RPC object into a typed [`ControllerRpcRequest`].
    ///
    /// Preserves clear action-level error messages for missing or unknown `"action"`
    /// values and rejects forbidden body origin fields on intake actions.
    pub fn from_value(value: Value) -> Result<Self> {
        let action = value
            .get("action")
            .and_then(Value::as_str)
            .ok_or_else(|| anyhow!("Missing RPC action"))?
            .to_owned();

        if matches!(action.as_str(), "enqueue_run" | "attach_session") {
            crate::paseo_origin::reject_untrusted_origin_fields(&value)
                .map_err(|err| anyhow!("{err}"))?;
        }
        if action == "enqueue_run"
            && (value.get("handoffId").is_some() || value.get("handoff_id").is_some())
        {
            bail!("Buzz handoffs require verified intake");
        }

        match serde_json::from_value::<Self>(value) {
            Ok(parsed) => Ok(parsed),
            Err(err) => {
                if !Self::is_known_action(&action) {
                    bail!("Unknown inbox action: {action}");
                }
                Err(anyhow!("Invalid {action} request: {err}"))
            }
        }
    }

    pub fn is_known_action(action: &str) -> bool {
        matches!(
            action,
            "lific_status"
                | "snapshot"
                | "share_digest"
                | "mark_share"
                | "detail"
                | "create"
                | "reply"
                | "edit"
                | "clear_wait"
                | "pending_decision_calls"
                | "link_decision_chat"
                | "resolve_decision_chat"
                | "update"
                | "queue"
                | "enqueue_run"
                | "promote_rule"
                | "consolidate_skills"
                | "bootstrap_verification"
                | "mark_lessons_consolidated"
                | "attach_session"
                | "post_run_share"
                | "reply_run_share"
                | "reply_run_question"
                | "cancel"
                | "retry"
                | "publish_pr"
                | "merge_pr"
                | "resume_pr"
                | "verify_pr"
                | "retry_pr_review"
                | "pr_status"
                | "update_branch"
                | "close_pr"
                | "reconcile_pr_close"
                | "draft_description"
                | "edit_draft_description"
                | "link_replacement"
                | "publish"
                | "schedule"
                | "agents"
                | "coder_slots"
                | "release_coder_slot"
                | "abandon_publication"
                | "order_status"
                | "enqueue"
                | "dequeue"
                | "queue_status"
                | "land_queue_add"
                | "land_queue_remove"
                | "land_queue_status"
                | "land_queue_resolve_feedback"
                | "pr_verify"
                | "builder_watcher"
        )
    }

    /// Whether a successful dispatch of this RPC should wake the controller tick loop.
    pub const fn wakes_controller(&self) -> bool {
        matches!(
            self,
            Self::Queue(_)
                | Self::EnqueueRun(_)
                | Self::PromoteRule(_)
                | Self::ConsolidateSkills(_)
                | Self::BootstrapVerification(_)
                | Self::ReplyRunQuestion(_)
                | Self::Cancel(_)
                | Self::Retry(_)
                | Self::Publish(_)
                | Self::PublishPr(_)
                | Self::MergePr(_)
                | Self::ResumePr(_)
                | Self::VerifyPr(_)
                | Self::RetryPrReview(_)
                | Self::ReleaseCoderSlot(_)
                | Self::AbandonPublication(_)
                | Self::Enqueue(_)
                | Self::LandQueueAdd(_)
                | Self::LandQueueResolveFeedback(_)
                | Self::PrVerify(_)
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn rpc_request_decodes_tagged_variants_and_rejects_unknown_fields_on_strict_actions() {
        let req = ControllerRpcRequest::from_value(json!({
            "action": "publish_pr",
            "run_id": "run-123",
            "head": "a".repeat(40)
        }))
        .unwrap();
        assert!(req.wakes_controller());
        assert!(matches!(req, ControllerRpcRequest::PublishPr(_)));

        // Strict actions reject extra fields, including spoofed internal origin keys.
        for action in [
            "publish_pr",
            "merge_pr",
            "resume_pr",
            "update_branch",
            "close_pr",
            "reconcile_pr_close",
            "draft_description",
            "enqueue",
        ] {
            let err = ControllerRpcRequest::from_value(json!({
                "action": action,
                "run_id": "run-123",
                "head": "a".repeat(40),
                "_verified_paseo_origin": {
                    "owner": "spoof",
                    "server_id": "srv",
                    "conversation_agent_id": "agent",
                    "workspace_id": null,
                    "submission_id": "sub-12345678"
                }
            }))
            .unwrap_err();
            assert!(
                err.to_string().contains("unknown field"),
                "action={action} err={err}"
            );
        }

        // Missing and unknown actions preserve exact error phrasing.
        assert!(ControllerRpcRequest::from_value(json!({}))
            .unwrap_err()
            .to_string()
            .contains("Missing RPC action"));
        assert!(
            ControllerRpcRequest::from_value(json!({ "action": "nonexistent_op" }))
                .unwrap_err()
                .to_string()
                .contains("Unknown inbox action: nonexistent_op")
        );
    }

    #[test]
    fn schedule_rejects_explicit_null_hour_and_agents_distinguishes_omitted_vs_null_clear() {
        // Explicit null for schedule hour must fail closed rather than silently defaulting.
        assert!(ControllerRpcRequest::from_value(json!({
            "action": "schedule",
            "enabled": true,
            "hour": null,
            "minute": 30
        }))
        .is_err());

        // Agents patch distinguishes omitted (`None`) from explicit `null` (`Some(None)`).
        let agents = ControllerRpcRequest::from_value(json!({
            "action": "agents",
            "coder": null,
            "reviewer": "codex"
        }))
        .unwrap();
        match agents {
            ControllerRpcRequest::Agents(req) => {
                assert_eq!(req.coder, Some(None));
                assert_eq!(req.reviewer, Some(Some("codex".to_owned())));
                assert_eq!(req.advisor, None);
                assert_eq!(req.recon, None);
            }
            other => panic!("expected Agents, got {other:?}"),
        }
    }

    #[test]
    fn external_json_cannot_spoof_trusted_origin_or_paseo_thread() {
        // Even if an external client supplies `_paseo_thread` or `_verified_paseo_origin`,
        // `ResolveDecisionChatRequest` does not carry them into `TrustedRpcOrigin`.
        let parsed = ControllerRpcRequest::from_value(json!({
            "action": "resolve_decision_chat",
            "issue_id": 92,
            "wait_id": 11,
            "agent_id": "f01fcb8a-97bb-47c2-827e-2091e9a9a140",
            "request_hash": "abc123",
            "answer": "Ship it",
            "_paseo_thread": "https://evil.example/hijack",
            "_verified_paseo_origin": { "owner": "attacker" }
        }))
        .unwrap();
        assert!(!parsed.wakes_controller());
        assert!(matches!(
            parsed,
            ControllerRpcRequest::ResolveDecisionChat(_)
        ));
    }

    #[test]
    fn reconcile_pr_close_requires_a_valid_original_and_distinct_lowercase_closed_head() {
        let req = ReconcilePrCloseRpcRequest {
            run_id: uuid::Uuid::new_v4().to_string(),
            head: "a".repeat(40),
            closed_head: "b".repeat(40),
        };
        let (original, closed) = req.clone().validate().unwrap();
        assert_eq!(original.head, req.head);
        assert_eq!(closed, req.closed_head);
        for closed_head in [
            req.head.clone(),
            "B".repeat(40),
            "b".repeat(39),
            "x".repeat(40),
        ] {
            assert!(ReconcilePrCloseRpcRequest {
                closed_head,
                ..req.clone()
            }
            .validate()
            .is_err());
        }
        assert!(ReconcilePrCloseRpcRequest {
            run_id: uuid::Uuid::nil().to_string(),
            ..req
        }
        .validate()
        .is_err());
    }

    #[test]
    fn update_branch_rpc_enforces_strict_uuid_lowercase_sha_and_no_extra_fields() {
        let run_id = uuid::Uuid::new_v4().to_string();
        let head = "a1b2c3d4e5".repeat(4);
        let parsed = ControllerRpcRequest::from_value(json!({
            "action": "update_branch",
            "run_id": run_id,
            "head": head,
        }))
        .unwrap();
        assert!(!parsed.wakes_controller());
        let ControllerRpcRequest::UpdateBranch(req) = parsed else {
            panic!("expected UpdateBranch");
        };
        assert!(req.validate().is_ok());

        // Reject uppercase hex, short SHA, non-UUID run_id, nil UUID.
        let bad_cases = [
            (run_id.clone(), "A1B2C3D4E5".repeat(4)),
            (run_id.clone(), "a".repeat(39)),
            ("not-a-uuid".to_owned(), head.clone()),
            (uuid::Uuid::nil().to_string(), head.clone()),
            (run_id.to_ascii_uppercase(), head.clone()),
        ];
        for (bad_run, bad_head) in bad_cases {
            let req = UpdateBranchRpcRequest {
                run_id: bad_run,
                head: bad_head,
            };
            assert!(req.validate().is_err());
        }

        // Reject any arbitrary/extra argument (text, repository, branch, owner, url).
        for extra_key in ["text", "repository", "branch", "owner", "url"] {
            let err = ControllerRpcRequest::from_value(json!({
                "action": "update_branch",
                "run_id": run_id,
                "head": head,
                extra_key: "forbidden"
            }))
            .unwrap_err();
            assert!(
                err.to_string().contains("unknown field"),
                "extra_key={extra_key} err={err}"
            );
        }
    }
}
