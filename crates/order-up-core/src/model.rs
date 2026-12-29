//! Stored SQLite row representations shared between `order-up-core` derivations and `order-up-db`.

use serde::{Deserialize, Serialize};
use serde_json::Value;

/// Order lifecycle state (`orders.state`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OrderState {
    Open,
    Done,
    Cancelled,
}

impl OrderState {
    pub fn parse(raw: &str) -> Option<Self> {
        match raw.trim() {
            "open" => Some(Self::Open),
            "done" => Some(Self::Done),
            "cancelled" => Some(Self::Cancelled),
            _ => None,
        }
    }

    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Open => "open",
            Self::Done => "done",
            Self::Cancelled => "cancelled",
        }
    }
}

impl std::fmt::Display for OrderState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Lifecycle stage of a controller run (`runs.stage`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RunStage {
    Claiming,
    Queued,
    Preparing,
    Coding,
    Packaging,
    VerificationQueued,
    Checking,
    ReviewQueued,
    Reviewing,
    Ready,
    PublishQueued,
    Publishing,
    PublicationRetry,
    PublicationAttention,
    PrOpen,
    Done,
    Merged,
    Closed,
    Failed,
    NeedsYou,
    Interrupted,
    Cancelled,
}

impl RunStage {
    pub fn parse(raw: &str) -> Option<Self> {
        match raw.trim() {
            "claiming" => Some(Self::Claiming),
            "queued" => Some(Self::Queued),
            "preparing" => Some(Self::Preparing),
            "coding" => Some(Self::Coding),
            "packaging" => Some(Self::Packaging),
            "verification_queued" => Some(Self::VerificationQueued),
            "checking" => Some(Self::Checking),
            "review_queued" => Some(Self::ReviewQueued),
            "reviewing" => Some(Self::Reviewing),
            "ready" => Some(Self::Ready),
            "publish_queued" => Some(Self::PublishQueued),
            "publishing" => Some(Self::Publishing),
            "publication_retry" => Some(Self::PublicationRetry),
            "publication_attention" => Some(Self::PublicationAttention),
            "pr_open" => Some(Self::PrOpen),
            "done" => Some(Self::Done),
            "merged" => Some(Self::Merged),
            "closed" => Some(Self::Closed),
            "failed" => Some(Self::Failed),
            "needs_you" => Some(Self::NeedsYou),
            "interrupted" => Some(Self::Interrupted),
            "cancelled" => Some(Self::Cancelled),
            _ => None,
        }
    }

    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Claiming => "claiming",
            Self::Queued => "queued",
            Self::Preparing => "preparing",
            Self::Coding => "coding",
            Self::Packaging => "packaging",
            Self::VerificationQueued => "verification_queued",
            Self::Checking => "checking",
            Self::ReviewQueued => "review_queued",
            Self::Reviewing => "reviewing",
            Self::Ready => "ready",
            Self::PublishQueued => "publish_queued",
            Self::Publishing => "publishing",
            Self::PublicationRetry => "publication_retry",
            Self::PublicationAttention => "publication_attention",
            Self::PrOpen => "pr_open",
            Self::Done => "done",
            Self::Merged => "merged",
            Self::Closed => "closed",
            Self::Failed => "failed",
            Self::NeedsYou => "needs_you",
            Self::Interrupted => "interrupted",
            Self::Cancelled => "cancelled",
        }
    }

    /// Stages where restarting `order-up-server` would interrupt active in-flight work.
    pub fn blocks_deploy(self) -> bool {
        matches!(
            self,
            Self::Claiming
                | Self::Preparing
                | Self::Coding
                | Self::Packaging
                | Self::Checking
                | Self::Reviewing
                | Self::Publishing
        )
    }

    /// Executing stages inspected by interrupted-run recovery.
    pub fn is_executing(self) -> bool {
        matches!(
            self,
            Self::Preparing
                | Self::Coding
                | Self::Packaging
                | Self::Checking
                | Self::Reviewing
                | Self::Publishing
        )
    }

    /// Terminal stages where a run is no longer advancing.
    pub fn is_terminal(self) -> bool {
        matches!(
            self,
            Self::Done
                | Self::Merged
                | Self::Closed
                | Self::Failed
                | Self::NeedsYou
                | Self::Interrupted
                | Self::Cancelled
        )
    }
}

impl std::fmt::Display for RunStage {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// One linked tracker issue row (`order_issues`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OrderIssue {
    pub issue_id: i64,
    pub identifier: String,
    pub role: String,
}

/// One work order row (`orders` + its `order_issues`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OrderRecord {
    pub id: String,
    pub kind: String,
    pub kind_version: i64,
    pub kind_sha256: String,
    pub inputs: Vec<String>,
    pub target_id: String,
    pub title: String,
    pub state: OrderState,
    pub route_rev: i64,
    pub split_from: Option<String>,
    pub created: String,
    pub updated: String,
    pub issues: Vec<OrderIssue>,
}

/// Summary row for listing work orders.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OrderSummary {
    pub id: String,
    pub kind: String,
    pub kind_version: i64,
    pub target_id: String,
    pub title: String,
    pub state: OrderState,
    pub route_rev: i64,
    pub split_from: Option<String>,
    pub created: String,
    pub updated: String,
    pub issues: Vec<OrderIssue>,
}

/// One row from `station_evidence`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EvidenceRow {
    pub id: String,
    pub station_key: String,
    pub entry: String,
    pub payload: Value,
    pub actor: String,
    pub reason: String,
    pub at: String,
}

/// One row from `order_amendments`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AmendmentRow {
    pub id: String,
    pub action: String,
    pub from_rev: i64,
    pub to_rev: Option<i64>,
    pub detail: Value,
    pub actor: String,
    pub reason: String,
    pub at: String,
}

/// One row from `route_offers`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OfferRow {
    pub kind: String,
    pub from_version: i64,
    pub to_version: i64,
    pub proposed_rev: Option<i64>,
    pub state: String,
    pub offered: String,
    pub decided_by: Option<String>,
    pub decided_at: Option<String>,
    pub reason: Option<String>,
}

/// One row from `order_splits`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SplitReceiptRow {
    pub order_id: String,
    pub rev: i64,
    pub identity: Value,
    pub status: String,
    pub asks: i64,
    pub issue_id: Option<i64>,
    pub identifier: Option<String>,
    pub child_id: Option<String>,
    pub updated: String,
}

/// One row from `runs`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunRow {
    pub id: String,
    pub issue_id: i64,
    pub identifier: String,
    pub title: String,
    #[serde(default)]
    pub instructions: String,
    #[serde(default)]
    pub fingerprint: String,
    pub stage: String,
    pub attempt: i64,
    pub created: String,
    pub updated: String,
    pub head: Option<String>,
    #[serde(default)]
    pub tree: Option<String>,
    #[serde(default)]
    pub agent_id: Option<String>,
    pub summary: String,
    pub pr_url: Option<String>,
    pub cancel: i64,
    #[serde(default)]
    pub base: Option<String>,
    pub target_id: String,
    pub profile_hash: String,
    pub stage_id: String,
    #[serde(default)]
    pub stage_hash: Option<String>,
    #[serde(default)]
    pub stage_spec: Option<String>,
    #[serde(default)]
    pub task_spec: Option<String>,
    pub feedback_parent: Option<String>,
    #[serde(default)]
    pub published_head: Option<String>,
    #[serde(default)]
    pub published_branch: Option<String>,
    pub order_id: Option<String>,
}

/// Stable prefix persisted in run summaries for hosted review transport failures.
pub const REVIEW_INTERRUPTED: &str = "Hosted review interrupted: ";

/// Highest raw attempt a local cook launcher accepts. Each attempt owns a
/// separate sandbox directory, so the bound applies to the raw counter, not to
/// the retry budget that excludes setup and review revision rounds.
pub const LOCAL_COOK_MAX_ATTEMPT: i64 = 3;

/// True when `attempt` is within the valid raw range accepted by local cook
/// sessions (`1..=LOCAL_COOK_MAX_ATTEMPT`).
pub const fn is_valid_local_cook_attempt(attempt: i64) -> bool {
    attempt >= 1 && attempt <= LOCAL_COOK_MAX_ATTEMPT
}

/// Exact error message emitted by local cook session setup when an attempt
/// falls outside `1..=LOCAL_COOK_MAX_ATTEMPT`.
pub fn invalid_cook_attempt_message(attempt: i64) -> String {
    format!("Invalid cook attempt {attempt}")
}

/// Upper bound on the raw `runs.attempt` counter for the active runtime.
/// Every writer that sets `attempt = attempt + 1` checks it before it writes.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AttemptCeiling {
    /// Remote and hosted coders name sessions without a raw attempt bound.
    #[default]
    Unbounded,
    /// Local cook sessions accept raw attempts `1..=LOCAL_COOK_MAX_ATTEMPT`.
    LocalCook,
}

impl AttemptCeiling {
    pub fn for_local_cook(local_cook: bool) -> Self {
        if local_cook {
            Self::LocalCook
        } else {
            Self::Unbounded
        }
    }

    pub fn cap(self) -> Option<i64> {
        match self {
            Self::Unbounded => None,
            Self::LocalCook => Some(LOCAL_COOK_MAX_ATTEMPT),
        }
    }

    /// True when a writer may move the raw counter from `attempt` to `attempt + 1`.
    pub fn admits_next(self, attempt: i64) -> bool {
        !matches!(self.cap(), Some(cap) if attempt >= cap)
    }

    /// Operator-facing refusal for a run at `attempt`, or `None` when the
    /// next attempt is admitted.
    pub fn refusal(self, attempt: i64) -> Option<String> {
        let cap = self.cap().filter(|_| !self.admits_next(attempt))?;
        Some(format!(
            "Local cook runs are limited to {cap} attempts (this run is at attempt {attempt}). Queue a fresh run after reviewing this one."
        ))
    }
}

/// Snapshot for retry decisions in the board and watcher. The writer
/// rechecks the same limits inside its transaction.
#[derive(Default)]
pub struct RetryBudgets {
    pub limits: crate::config::Limits,
    pub counts: std::collections::BTreeMap<String, RetryCounts>,
}

#[derive(Default, Clone, Copy)]
pub struct RetryCounts {
    pub setup: i64,
    pub revisions: i64,
}

impl RetryCounts {
    pub fn consumed(self, attempt: i64) -> i64 {
        (attempt - self.setup - self.revisions).max(1)
    }
    pub fn allows(self, attempt: i64, setup: bool, max_attempts: i64, max_setup: u32) -> bool {
        if setup {
            self.setup + 1 < i64::from(max_setup)
        } else {
            self.consumed(attempt) < max_attempts
        }
    }
}

pub const MAX_REVIEW_FIX_ROUNDS: i64 = 3;
impl RetryBudgets {
    pub fn for_run(&self, id: &str) -> RetryCounts {
        self.counts.get(id).copied().unwrap_or_default()
    }
    pub fn allows(&self, run: &RunRow) -> bool {
        self.limits.attempt_ceiling.admits_next(run.attempt)
            && self.for_run(&run.id).allows(
                run.effective_attempt(),
                run.is_setup_attempt(),
                self.limits.max_attempts as i64,
                self.limits.max_setup_failures,
            )
    }
    pub fn displayed_attempt(&self, run: &RunRow) -> i64 {
        self.for_run(&run.id)
            .consumed(run.effective_attempt())
            .min(self.limits.max_attempts as i64)
    }
    pub fn label(&self, run: &RunRow) -> String {
        let round = self.for_run(&run.id).revisions;
        if round > 0 {
            return format!("fix round {round}/{MAX_REVIEW_FIX_ROUNDS}");
        }
        format!(
            "{}/{}",
            self.displayed_attempt(run),
            self.limits.max_attempts
        )
    }
    pub fn can_retry(&self, run: &RunRow) -> bool {
        !run.retained_review_interruption()
            && run.feedback_parent.is_none()
            && matches!(run.stage.as_str(), "failed" | "needs_you" | "interrupted")
            && self.allows(run)
    }
}

impl RunRow {
    /// Launch or adoption sets agent_id. A frozen head or a stage run
    /// can bypass the coder entirely and still count as work.
    pub fn is_setup_attempt(&self) -> bool {
        self.agent_id.is_none() && self.head.is_none() && self.stage_id.is_empty()
    }

    /// A draft without a verdict must keep its candidate on retry. The writer
    /// separately verifies the quick check and the one-resume limit.
    pub fn retained_review_interruption(&self) -> bool {
        self.stage == "needs_you"
            && self.pr_url.is_some()
            && crate::lessons::run_task_kind(self.task_spec.as_deref()).as_deref()
                != Some(crate::lessons::PR_REVIEW_TASK)
            && (self.summary.starts_with("Invalid structured review:")
                || self.summary.starts_with(REVIEW_INTERRUPTED))
    }

    /// Retry on a retained review rechecks the same attempt without a coder, so
    /// no attempt budget or ceiling applies. `Some(true)` means that resume is
    /// safe; `Some(false)` means review pickup is uncertain and the owner must
    /// inspect first; `None` means Retry starts a new attempt instead.
    pub fn retained_review_resume(&self) -> Option<bool> {
        self.retained_review_interruption()
            .then(|| !self.review_pickup_uncertain())
    }

    pub fn review_pickup_uncertain(&self) -> bool {
        self.summary.starts_with(REVIEW_INTERRUPTED)
            // Older adapters reported a Paseo envelope as a schema error.
            || self.summary.starts_with("Invalid structured review: unknown field `agentId`")
    }

    pub fn effective_attempt(&self) -> i64 {
        if self.attempt == 0 {
            1
        } else {
            self.attempt
        }
    }

    pub fn is_cancelled(&self) -> bool {
        self.cancel != 0
    }
}

/// One row from `delivery_events`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DeliveryEventRow {
    pub id: i64,
    pub run_id: String,
    pub attempt: i64,
    pub stage: String,
    pub stamp: String,
    pub head: Option<String>,
    pub pr_url: Option<String>,
}

/// One row from `run_transitions`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunTransitionRow {
    pub run_id: String,
    pub attempt: i64,
    pub stage: String,
    pub stamp: Option<String>,
}

/// Parsed verifier verdict payload from `verifier_results.result`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct VerifierVerdict {
    pub phase: String,
    #[serde(default)]
    pub passed: bool,
    #[serde(default)]
    pub failed_stage: Option<String>,
}

/// One observed deployment timestamp and environment for a run or PR.
#[derive(Debug, Clone, PartialEq)]
pub struct ObservedDeployment {
    pub observed_at: Option<f64>,
    pub environment: String,
}

/// Active coding or review worker session handle.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkingAgent {
    #[serde(rename = "runId")]
    pub run_id: String,
    #[serde(rename = "agentId")]
    pub agent_id: String,
    pub session: String,
    pub role: String,
}

/// Split statuses that hold other amendments (`orders.py::SPLIT_WAITING`).
pub const SPLIT_WAITING: &[&str] = &["creating", "created", "linked"];

/// Split statuses a user can still retry or abandon (`orders.py::SPLIT_OPEN`).
pub const SPLIT_OPEN: &[&str] = &["creating", "created", "linked", "rejected"];

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn order_state_parses_formats_and_round_trips_json() {
        for (raw, expected) in [
            ("open", OrderState::Open),
            ("done", OrderState::Done),
            ("cancelled", OrderState::Cancelled),
        ] {
            assert_eq!(OrderState::parse(raw), Some(expected));
            assert_eq!(expected.as_str(), raw);
            assert_eq!(expected.to_string(), raw);
            let encoded = serde_json::to_string(&expected).unwrap();
            assert_eq!(encoded, format!("\"{raw}\""));
            assert_eq!(
                serde_json::from_str::<OrderState>(&encoded).unwrap(),
                expected
            );
        }
        assert_eq!(OrderState::parse(""), None);
        assert_eq!(OrderState::parse("OPEN"), None);
        assert_eq!(OrderState::parse("closed"), None);
        assert!(serde_json::from_str::<OrderState>("\"bogus\"").is_err());
    }

    #[test]
    fn run_stage_parses_and_classifies_deploy_blocking_stages() {
        let blocking = [
            RunStage::Claiming,
            RunStage::Preparing,
            RunStage::Coding,
            RunStage::Packaging,
            RunStage::Checking,
            RunStage::Reviewing,
            RunStage::Publishing,
        ];
        for stage in blocking {
            assert_eq!(RunStage::parse(stage.as_str()), Some(stage));
            assert!(stage.blocks_deploy(), "{stage:?} must block deploy");
            assert!(!stage.is_terminal());
            let json = serde_json::to_string(&stage).unwrap();
            assert_eq!(serde_json::from_str::<RunStage>(&json).unwrap(), stage);
        }

        let non_blocking = [
            RunStage::Queued,
            RunStage::VerificationQueued,
            RunStage::ReviewQueued,
            RunStage::Ready,
            RunStage::PublishQueued,
            RunStage::PublicationRetry,
            RunStage::PublicationAttention,
            RunStage::PrOpen,
            RunStage::Done,
            RunStage::Merged,
            RunStage::Closed,
            RunStage::Failed,
            RunStage::NeedsYou,
            RunStage::Interrupted,
            RunStage::Cancelled,
        ];
        for stage in non_blocking {
            assert_eq!(RunStage::parse(stage.as_str()), Some(stage));
            assert!(!stage.blocks_deploy(), "{stage:?} must not block deploy");
        }

        assert_eq!(RunStage::parse(""), None);
        assert_eq!(RunStage::parse("unknown_stage"), None);
        assert!(serde_json::from_str::<RunStage>("\"unknown_stage\"").is_err());
    }
}
