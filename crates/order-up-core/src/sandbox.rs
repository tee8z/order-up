//! Owner-local sandbox verifier journal. Observer events are derived from
//! these records and cannot create, update or authorize a receipt.
use serde::{Deserialize, Serialize};
use serde_json::Value;

/// Handle returned after creating a worker SandboxClaim.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkerTaskHandle {
    pub claim_name: String,
    pub task_id: String,
    pub namespace: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub claim_uid: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sandbox_name: Option<String>,
}

/// Persisted before POST. A stable task name identifies a dispatch, while
/// this marker distinguishes independent creates for that same name.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SandboxCreate {
    pub namespace: String,
    pub template: String,
    pub marker: uuid::Uuid,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SandboxAttempt {
    pub task_id: String,
    /// Only the allowlisted request sent to the worker, for validation on restart.
    pub request: Value,
    pub started_at_ns: i64,
    pub lease_expires_at_ns: i64,
    /// Legacy bound attempts recover by their Kubernetes UID alone.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub create: Option<SandboxCreate>,
    /// An interrupted create can outlive its caller. Recover this intent only
    /// to release its claim, never to accept a late worker result.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub cancel_requested: bool,
    pub claim: Option<WorkerTaskHandle>,
    pub claimed_at_ns: Option<i64>,
}

#[derive(Debug, Copy, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SandboxDisposition {
    Passed,
    StageFailed,
    InfraLoss,
    Deferred,
    Cancelled,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SandboxCompletion {
    pub outcome: SandboxDisposition,
    pub observed_at_ns: i64,
    pub worker: Option<String>,
    pub node_name: Option<String>,
    pub exit_code: Option<i32>,
    /// Validated structured evidence only. Never raw termination messages.
    pub evidence: Option<Value>,
}

/// Metadata only, from the owning namespace. Never a verification result.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct SandboxPlacement {
    pub worker: Option<String>,
    pub node_name: Option<String>,
    pub running: bool,
    pub waiting_reason: Option<String>,
}

pub const PLACEMENT_REFRESH_NS: i64 = 60_000_000_000;

#[derive(Debug, Clone)]
pub enum SandboxUpdate {
    /// Durable intent, committed before the create request leaves the owner.
    /// The attempt has no claim yet. Its stable claim name lets recovery find
    /// a claim whose create response was lost, ambiguous or interrupted.
    Intent,
    CancelRequested,
    Claimed,
    Observed {
        placement: SandboxPlacement,
        observed_at_ns: i64,
    },
    Finished(SandboxCompletion),
    Released,
}

/// Monotonic SQLite `rowid` cursor for bounded pending sandbox claim pagination.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord)]
pub struct PendingSandboxCursor(pub i64);

impl PendingSandboxCursor {
    pub const fn start() -> Self {
        Self(0)
    }
}

/// Valid pending sandbox claim awaiting reconciliation or claim cleanup.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PendingSandboxClaim {
    pub cursor: PendingSandboxCursor,
    pub attempt: SandboxAttempt,
    pub committed: bool,
}

/// Corrupted or invariant-violating pending sandbox row isolated so pagination
/// can advance past it without stalling sibling claim cleanup.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InvalidPendingSandboxClaim {
    pub cursor: PendingSandboxCursor,
    pub task_id: String,
    pub error: String,
}

/// One row from a bounded pending-claim page.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PendingSandboxClaimItem {
    Valid(Box<PendingSandboxClaim>),
    Invalid(InvalidPendingSandboxClaim),
}

impl PendingSandboxClaimItem {
    pub fn valid(cursor: PendingSandboxCursor, attempt: SandboxAttempt, committed: bool) -> Self {
        Self::Valid(Box::new(PendingSandboxClaim {
            cursor,
            attempt,
            committed,
        }))
    }

    pub fn cursor(&self) -> PendingSandboxCursor {
        match self {
            Self::Valid(claim) => claim.cursor,
            Self::Invalid(invalid) => invalid.cursor,
        }
    }

    pub fn task_id(&self) -> &str {
        match self {
            Self::Valid(claim) => &claim.attempt.task_id,
            Self::Invalid(invalid) => &invalid.task_id,
        }
    }
}
