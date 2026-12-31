use std::time::Duration;

use thiserror::Error;

/// Convenience result alias for all order up adapters.
pub type AdapterResult<T> = Result<T, AdapterError>;

/// Unified error taxonomy shared across order up's external adapters.
///
/// Callers branch on variants (never on error message wording) so controller
/// retry/backoff, optimistic concurrency recovery, and operator escalation work
/// consistently across tracker, GitHub, Paseo, verifier, git, and notification
/// backends.
#[derive(Debug, Error)]
pub enum AdapterError {
    /// Delivery may have succeeded even though launch could not be confirmed.
    #[error("Worker mention outcome uncertain: {0}")]
    MentionUncertain(Box<AdapterError>),
    /// Transient unavailability: HTTP 408/429/5xx, network error, or push down.
    #[error("{message}")]
    Unavailable {
        status: Option<u16>,
        retry_after: Option<Duration>,
        message: String,
    },

    /// Optimistic concurrency or identity conflict (e.g., HTTP 409 `expected_seq`
    /// mismatch or multiple Paseo agents claiming one session).
    #[error("{message}")]
    Conflict {
        status: Option<u16>,
        message: String,
    },

    /// Permanent refusal or invalid caller/configuration input (non-retryable 4xx,
    /// policy rejection, or out-of-scope project).
    #[error("{message}")]
    Refused {
        status: Option<u16>,
        message: String,
    },

    /// The observed verifier claim or pod is gone, replaced or terminated
    /// without usable evidence. A transient API failure is not an observation.
    #[error("{0}")]
    SandboxLost(&'static str),

    /// Sandbox infrastructure produced no verdict: a capacity deferral, a
    /// lost, evicted or unprovisioned worker, or an unknown create outcome.
    /// Never evidence about the candidate. Retry the same attempt after
    /// `retry_after` instead of treating it as a verification failure.
    #[error("{message}")]
    SandboxInfra {
        retry_after: Duration,
        message: String,
    },

    /// A legacy tracker comment is too large to fit in a page, even by itself.
    #[error("A historical tracker comment is too large to include in a page.")]
    OversizedTrackerComment,

    /// Subprocess or HTTP operation exceeded its wall-clock budget.
    #[error("{operation} timed out after {timeout:?}")]
    Timeout {
        operation: String,
        timeout: Duration,
    },

    /// External system returned invalid JSON, unexpected schema/identity,
    /// invalid timestamps, or an invalid verifier control record.
    #[error("{message}")]
    Malformed { message: String },

    /// An invoked subprocess exited with a non-zero status code.
    #[error("{program} failed (exit {code:?}): {stderr_tail}")]
    CommandFailed {
        program: String,
        code: Option<i32>,
        stderr_tail: String,
    },

    /// Execution was cancelled before completion.
    #[error("{operation} cancelled")]
    Cancelled { operation: String },

    /// A bumpable `lab-gate` verification lease was preempted by higher-priority host work.
    /// Never evidence about the candidate; defer cleanly and retry when the host is idle.
    #[error("verification preempted by higher-priority lab-gate work: {reason}")]
    Preempted { reason: String },

    /// Local filesystem or OS error.
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),
}

impl AdapterError {
    pub fn unavailable(message: impl Into<String>) -> Self {
        Self::Unavailable {
            status: None,
            retry_after: None,
            message: message.into(),
        }
    }

    pub fn unavailable_status(
        status: u16,
        retry_after: Option<Duration>,
        message: impl Into<String>,
    ) -> Self {
        Self::Unavailable {
            status: Some(status),
            retry_after,
            message: message.into(),
        }
    }

    pub fn conflict(status: Option<u16>, message: impl Into<String>) -> Self {
        Self::Conflict {
            status,
            message: message.into(),
        }
    }

    pub fn refused(status: Option<u16>, message: impl Into<String>) -> Self {
        Self::Refused {
            status,
            message: message.into(),
        }
    }

    pub fn malformed(message: impl Into<String>) -> Self {
        Self::Malformed {
            message: message.into(),
        }
    }

    /// Whether retrying the operation later may succeed.
    pub fn is_retryable(&self) -> bool {
        matches!(
            self,
            Self::Unavailable { .. }
                | Self::Timeout { .. }
                | Self::SandboxInfra { .. }
                | Self::Preempted { .. }
        )
    }

    pub fn is_conflict(&self) -> bool {
        matches!(self, Self::Conflict { .. })
    }

    pub fn is_refused(&self) -> bool {
        matches!(self, Self::Refused { .. })
    }

    pub fn status_code(&self) -> Option<u16> {
        match self {
            Self::Unavailable { status, .. }
            | Self::Conflict { status, .. }
            | Self::Refused { status, .. } => *status,
            _ => None,
        }
    }
}

/// Truncate bytes to at most `max_bytes` from the tail and decode lossily as UTF-8.
pub(crate) fn bounded_utf8_tail(bytes: &[u8], max_bytes: usize) -> String {
    let slice = if bytes.len() > max_bytes {
        &bytes[bytes.len() - max_bytes..]
    } else {
        bytes
    };
    String::from_utf8_lossy(slice).trim().to_string()
}
