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
        match raw {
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
    pub state: String,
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
    pub state: String,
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

impl RunRow {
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
