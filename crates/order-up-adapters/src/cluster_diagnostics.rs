//! Strict v1 boundary parser and validator for Ghost Kitchen's preserved
//! Sandbox failure diagnostics (`sandbox.voltage.cloud/failure-diagnostics`).
//!
//! Matches the contract in `voltagecloud/ghost-kitchen`
//! (`crates/buzz-backend-kubernetes/src/diagnostics.rs` and `docs/order-up.md`):
//! - Serialized payload is strictly bounded to [`MAX_FAILURE_DIAGNOSTICS_BYTES`] (1024 B).
//! - Rejects duplicate JSON keys, non-object shapes, unknown fields, and wrong versions.
//! - Enforces `generation` and `initial-pod-uid` binding so stale or cross-generation
//!   evidence never leaks onto a newer attempt.
//! - Validates every string token against strict ASCII grammars and length caps.
//! - Never infers `OOMKilled` from exit code `137` or presents configured `Pod.spec`
//!   limits as observed resource usage.

use serde::{Deserialize, Serialize};
use time::format_description::well_known::Rfc3339;
use time::OffsetDateTime;

use crate::buzz::parse_strict_json_value;
use crate::cluster::AGENT_CONTAINER_NAME;

/// Sandbox annotation carrying bounded, sanitized v1 JSON [`FailureDiagnostics`].
pub const FAILURE_DIAGNOSTICS_ANNOTATION: &str = "sandbox.voltage.cloud/failure-diagnostics";

/// Supported schema version for [`FailureDiagnostics`].
pub const FAILURE_DIAGNOSTICS_VERSION: u32 = 1;

/// Maximum serialized byte length of the [`FAILURE_DIAGNOSTICS_ANNOTATION`] value.
pub const MAX_FAILURE_DIAGNOSTICS_BYTES: usize = 1024;

/// Maximum character length of the formatted failure summary surfaced in user-visible notices.
pub const MAX_FAILURE_DETAIL_CHARS: usize = 200;

/// Maximum number of container entries accepted in [`FailureDiagnostics`].
pub const MAX_DIAGNOSTIC_CONTAINERS: usize = 2;

const MAX_TOKEN_LEN: usize = 64;
const MAX_CONTAINER_NAME_LEN: usize = 32;
const MAX_QUANTITY_LEN: usize = 24;
const MAX_TIMESTAMP_LEN: usize = 40;

/// Closed set of standard Kubernetes `PodStatus.phase` values.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum DiagnosticPodPhase {
    Pending,
    Running,
    Succeeded,
    Failed,
    Unknown,
}

impl DiagnosticPodPhase {
    /// Canonical Kubernetes spelling.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Pending => "Pending",
            Self::Running => "Running",
            Self::Succeeded => "Succeeded",
            Self::Failed => "Failed",
            Self::Unknown => "Unknown",
        }
    }
}

/// Sanitized `ContainerStateTerminated` facts (never includes raw `message`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TerminatedDiagnostics {
    /// Sanitized kubelet termination reason token (e.g. `OOMKilled`, `Error`).
    /// Never inferred from `exit_code`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    /// Container exit code reported by kubelet.
    pub exit_code: i32,
    /// POSIX signal number (`1..=128`) when reported by kubelet.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub signal: Option<i32>,
    /// Canonical RFC 3339 UTC `finishedAt` timestamp reported by kubelet.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub finished_at: Option<String>,
    /// `true` when extracted from `lastState.terminated` rather than current `state`.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub from_last_state: bool,
}

impl TerminatedDiagnostics {
    pub fn is_valid(&self) -> bool {
        if let Some(reason) = &self.reason {
            if !is_valid_reason_token(reason) {
                return false;
            }
        }
        if let Some(sig) = self.signal {
            if !(1..=128).contains(&sig) {
                return false;
            }
        }
        if let Some(finished_at) = &self.finished_at {
            if !is_valid_rfc3339(finished_at) {
                return false;
            }
        }
        true
    }

    fn format_detail(&self) -> String {
        let mut detail = match self.signal {
            Some(sig) => format!("exit {}, signal {sig}", self.exit_code),
            None => format!("exit {}", self.exit_code),
        };
        if self.from_last_state {
            detail.push_str(", last state");
        }
        match self.reason.as_deref() {
            Some(reason) => format!("{reason} ({detail})"),
            None => detail,
        }
    }

    fn format_compact(&self) -> String {
        match (self.reason.as_deref(), self.signal) {
            (Some(reason), Some(sig)) => format!("{reason}, exit {}, signal {sig}", self.exit_code),
            (Some(reason), None) => format!("{reason}, exit {}", self.exit_code),
            (None, Some(sig)) => format!("exit {}, signal {sig}", self.exit_code),
            (None, None) => format!("exit {}", self.exit_code),
        }
    }
}

/// Sanitized fatal `ContainerStateWaiting` facts (never includes raw `message`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WaitingDiagnostics {
    /// Sanitized kubelet waiting reason token (e.g. `CrashLoopBackOff`, `ImagePullBackOff`).
    pub reason: String,
    /// Optional prior non-zero termination from `lastState.terminated`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_terminated: Option<TerminatedDiagnostics>,
}

impl WaitingDiagnostics {
    pub fn is_valid(&self) -> bool {
        is_valid_reason_token(&self.reason)
            && self
                .last_terminated
                .as_ref()
                .is_none_or(TerminatedDiagnostics::is_valid)
    }

    pub fn is_provisioning_failure(&self) -> bool {
        matches!(
            self.reason.as_str(),
            "ImagePullBackOff"
                | "ErrImagePull"
                | "CreateContainerConfigError"
                | "CreateContainerError"
                | "InvalidImageName"
        )
    }

    fn format_detail(&self) -> String {
        match &self.last_terminated {
            Some(last) => format!("{} (last: {})", self.reason, last.format_compact()),
            None => self.reason.clone(),
        }
    }
}

/// Wrapped-struct enum of sanitized container failure states.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum ContainerFailureState {
    Terminated(TerminatedDiagnostics),
    Waiting(WaitingDiagnostics),
}

impl ContainerFailureState {
    pub fn is_valid(&self) -> bool {
        match self {
            Self::Terminated(t) => t.is_valid(),
            Self::Waiting(w) => w.is_valid(),
        }
    }

    fn format_detail(&self) -> String {
        match self {
            Self::Terminated(t) => t.format_detail(),
            Self::Waiting(w) => w.format_detail(),
        }
    }
}

/// Sanitized failure evidence for one container inside the Sandbox Pod.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ContainerDiagnostics {
    /// Sanitized container name (for example `agent` or `tools`).
    pub name: String,
    /// Structured container failure state.
    pub state: ContainerFailureState,
    /// Restart count when greater than zero.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub restart_count: Option<i32>,
}

impl ContainerDiagnostics {
    pub fn is_valid(&self) -> bool {
        if !is_valid_container_name(&self.name) {
            return false;
        }
        if let Some(rc) = self.restart_count {
            if rc <= 0 {
                return false;
            }
        }
        self.state.is_valid()
    }
}

/// Observed resource usage sample with explicit units and sample timestamp.
///
/// Kept strictly separate from configured `Pod.spec` resource limits.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ResourceUsageSample {
    /// Observed memory usage in bytes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub memory_bytes: Option<u64>,
    /// Observed CPU usage in millicores.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cpu_millicores: Option<u64>,
    /// Observed ephemeral storage usage in bytes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ephemeral_storage_bytes: Option<u64>,
    /// Canonical RFC 3339 UTC timestamp at which the usage sample was taken.
    pub sampled_at: String,
}

impl ResourceUsageSample {
    pub fn is_valid(&self) -> bool {
        is_valid_rfc3339(&self.sampled_at)
            && (self.memory_bytes.is_some()
                || self.cpu_millicores.is_some()
                || self.ephemeral_storage_bytes.is_some())
    }

    fn format_summary(&self) -> Option<String> {
        let mut metrics = Vec::new();
        if let Some(mem) = self.memory_bytes {
            metrics.push(format!("mem {mem}B"));
        }
        if let Some(cpu) = self.cpu_millicores {
            metrics.push(format!("cpu {cpu}m"));
        }
        if let Some(disk) = self.ephemeral_storage_bytes {
            metrics.push(format!("storage {disk}B"));
        }
        if metrics.is_empty() {
            return None;
        }
        Some(format!(
            "usage {} at {}",
            metrics.join(", "),
            self.sampled_at
        ))
    }
}

/// Configured container resource limits from `Pod.spec` (never observed usage).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ContainerResourceLimits {
    /// Sanitized container name (`agent`, `tools`, etc.).
    pub container: String,
    /// Configured memory limit quantity with unit (e.g. `4Gi`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub memory: Option<String>,
    /// Configured CPU limit quantity (e.g. `2`, `2000m`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cpu: Option<String>,
    /// Configured ephemeral-storage limit quantity with unit (e.g. `10Gi`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ephemeral_storage: Option<String>,
}

impl ContainerResourceLimits {
    pub fn is_valid(&self) -> bool {
        if !is_valid_container_name(&self.container) {
            return false;
        }
        if let Some(m) = &self.memory {
            if !is_valid_k8s_quantity(m) {
                return false;
            }
        }
        if let Some(c) = &self.cpu {
            if !is_valid_k8s_quantity(c) {
                return false;
            }
        }
        if let Some(e) = &self.ephemeral_storage {
            if !is_valid_k8s_quantity(e) {
                return false;
            }
        }
        self.memory.is_some() || self.cpu.is_some() || self.ephemeral_storage.is_some()
    }
}

/// Resource context captured alongside failure diagnostics, keeping observed
/// usage strictly separate from configured `Pod.spec` limits.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ResourceDiagnostics {
    /// Observed usage sample with units and sample timestamp, when available.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub usage: Option<ResourceUsageSample>,
    /// Configured container resource limits from `Pod.spec` (distinct from usage).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub limits: Vec<ContainerResourceLimits>,
}

impl ResourceDiagnostics {
    pub fn is_valid(&self) -> bool {
        if let Some(usage) = &self.usage {
            if !usage.is_valid() {
                return false;
            }
        }
        if self.limits.len() > MAX_DIAGNOSTIC_CONTAINERS {
            return false;
        }
        if self
            .limits
            .iter()
            .any(|limit| !ContainerResourceLimits::is_valid(limit))
        {
            return false;
        }
        self.usage.is_some() || !self.limits.is_empty()
    }
}

/// Persisted, generation-bound v1 failure diagnostics stored on a failed Sandbox
/// tombstone under [`FAILURE_DIAGNOSTICS_ANNOTATION`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FailureDiagnostics {
    /// Schema version (must equal [`FAILURE_DIAGNOSTICS_VERSION`]).
    pub version: u32,
    /// Owning Sandbox `sandbox.voltage.cloud/generation`; prevents cross-generation leakage.
    pub generation: String,
    /// Bound `initial-pod-uid` that produced this evidence, when known.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pod_uid: Option<String>,
    /// Canonical RFC 3339 UTC timestamp when diagnostics were captured.
    pub observed_at: String,
    /// Observed Kubernetes `PodStatus.phase`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pod_phase: Option<DiagnosticPodPhase>,
    /// Sanitized Kubernetes `PodStatus.reason` token (for example `Evicted`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pod_reason: Option<String>,
    /// Failing container states (at most 2: `agent` and/or failing sidecar/init such as `tools`).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub containers: Vec<ContainerDiagnostics>,
    /// Separate observed usage (when available) and configured `Pod.spec` limits.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resources: Option<ResourceDiagnostics>,
}

impl FailureDiagnostics {
    /// Parse and strictly validate a raw `sandbox.voltage.cloud/failure-diagnostics`
    /// annotation value against the owning Sandbox's `generation` and optional
    /// `initial-pod-uid`.
    ///
    /// Returns `None` for missing, legacy, oversized, malformed, duplicate-key,
    /// non-object, wrong-version, cross-generation, mismatched-pod-uid, or
    /// unsafe annotations so callers fall back cleanly.
    pub fn parse_bound(
        raw: &str,
        expected_generation: Option<&str>,
        expected_initial_pod_uid: Option<&str>,
    ) -> Option<Self> {
        if raw.is_empty() || raw.len() > MAX_FAILURE_DIAGNOSTICS_BYTES {
            return None;
        }
        let expected_generation = expected_generation.filter(|g| is_valid_identifier(g))?;
        if let Some(uid) = expected_initial_pod_uid {
            if !is_valid_identifier(uid) {
                return None;
            }
        }
        let value = parse_strict_json_value(raw).ok()?;
        if !value.is_object() {
            return None;
        }
        let parsed: Self = serde_json::from_value(value).ok()?;
        if parsed.version != FAILURE_DIAGNOSTICS_VERSION {
            return None;
        }
        if parsed.generation != expected_generation {
            return None;
        }
        if let Some(initial_uid) = expected_initial_pod_uid {
            if parsed.pod_uid.as_deref() != Some(initial_uid) {
                return None;
            }
        }
        parsed.is_valid().then_some(parsed)
    }

    /// Validate every field against strict sanitization and size invariants.
    pub fn is_valid(&self) -> bool {
        if self.version != FAILURE_DIAGNOSTICS_VERSION {
            return false;
        }
        if !is_valid_identifier(&self.generation) {
            return false;
        }
        if let Some(uid) = &self.pod_uid {
            if !is_valid_identifier(uid) {
                return false;
            }
        }
        if !is_valid_rfc3339(&self.observed_at) {
            return false;
        }
        if let Some(reason) = &self.pod_reason {
            if !is_valid_reason_token(reason) {
                return false;
            }
        }
        if self.containers.len() > MAX_DIAGNOSTIC_CONTAINERS {
            return false;
        }
        if self.containers.iter().any(|c| !c.is_valid()) {
            return false;
        }
        if let Some(resources) = &self.resources {
            if !resources.is_valid() {
                return false;
            }
        }
        self.pod_phase.is_some() || self.pod_reason.is_some() || !self.containers.is_empty()
    }

    /// Returns `true` when any recorded container failed in an explicit
    /// image-pull or container-creation waiting state before work could start.
    pub fn has_provisioning_waiting_failure(&self) -> bool {
        self.is_valid()
            && self.containers.iter().any(|c| match &c.state {
                ContainerFailureState::Waiting(w) => w.is_provisioning_failure(),
                ContainerFailureState::Terminated(_) => false,
            })
    }

    /// Serialize validated diagnostics into compact canonical JSON bounded to
    /// [`MAX_FAILURE_DIAGNOSTICS_BYTES`] for structured attempt-history retention.
    pub fn canonical_json(&self) -> Option<String> {
        if !self.is_valid() {
            return None;
        }
        serde_json::to_string(self)
            .ok()
            .filter(|json| json.len() <= MAX_FAILURE_DIAGNOSTICS_BYTES)
    }

    /// Format a concise, sanitized summary string (bounded to
    /// [`MAX_FAILURE_DETAIL_CHARS`]) for user-visible failure reporting.
    pub fn summary_detail(&self) -> Option<String> {
        if !self.is_valid() {
            return None;
        }
        let mut parts: Vec<String> = Vec::new();
        for container in &self.containers {
            let formatted = container.state.format_detail();
            if container.name == AGENT_CONTAINER_NAME {
                parts.push(formatted);
            } else {
                parts.push(format!("{}: {formatted}", container.name));
            }
        }

        if parts.is_empty() {
            match (self.pod_reason.as_deref(), self.pod_phase) {
                (Some(reason), Some(phase)) => {
                    parts.push(format!("pod {reason} (phase {})", phase.as_str()));
                }
                (Some(reason), None) => parts.push(format!("pod {reason}")),
                (None, Some(phase)) => parts.push(format!("pod phase {}", phase.as_str())),
                (None, None) => return None,
            }
        } else {
            match (self.pod_reason.as_deref(), self.pod_phase) {
                (Some(reason), Some(phase)) => {
                    parts.push(format!("pod {reason}, phase {}", phase.as_str()));
                }
                (Some(reason), None) => parts.push(format!("pod {reason}")),
                (None, Some(phase)) => parts.push(format!("pod phase {}", phase.as_str())),
                (None, None) => {}
            }
        }

        let mut out = parts.join("; ");

        if let Some(resources) = &self.resources {
            if let Some(usage) = &resources.usage {
                if let Some(usage_str) = usage.format_summary() {
                    let candidate = format!("{out}; {usage_str}");
                    if candidate.len() <= MAX_FAILURE_DETAIL_CHARS {
                        out = candidate;
                    }
                }
            }
            if let Some(limits_str) = format_limits_summary(&resources.limits) {
                let candidate = format!("{out}; {limits_str}");
                if candidate.len() <= MAX_FAILURE_DETAIL_CHARS {
                    out = candidate;
                }
            }
        }

        if out.len() > MAX_FAILURE_DETAIL_CHARS {
            out.truncate(MAX_FAILURE_DETAIL_CHARS);
        }
        Some(out)
    }
}

fn format_limits_summary(limits: &[ContainerResourceLimits]) -> Option<String> {
    let mut entries = Vec::new();
    for item in limits {
        let mut qs = Vec::new();
        if let Some(mem) = &item.memory {
            qs.push(format!("mem {mem}"));
        }
        if let Some(cpu) = &item.cpu {
            qs.push(format!("cpu {cpu}"));
        }
        if let Some(disk) = &item.ephemeral_storage {
            qs.push(format!("storage {disk}"));
        }
        if !qs.is_empty() {
            entries.push(format!("{} {}", item.container, qs.join("/")));
        }
    }
    if entries.is_empty() {
        return None;
    }
    Some(format!("limit {}", entries.join(", ")))
}

pub(crate) fn is_valid_identifier(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= MAX_TOKEN_LEN
        && value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
}

fn is_valid_reason_token(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= MAX_TOKEN_LEN
        && value.bytes().all(|b| b.is_ascii_alphanumeric())
}

fn is_valid_container_name(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= MAX_CONTAINER_NAME_LEN
        && value
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
}

fn is_valid_rfc3339(value: &str) -> bool {
    if value.is_empty() || value.len() > MAX_TIMESTAMP_LEN || !value.is_ascii() {
        return false;
    }
    if value.bytes().any(|b| b.is_ascii_control()) {
        return false;
    }
    OffsetDateTime::parse(value, &Rfc3339).is_ok()
}

fn is_valid_k8s_quantity(value: &str) -> bool {
    if value.is_empty() || value.len() > MAX_QUANTITY_LEN {
        return false;
    }
    let suffix_start = value
        .find(|c: char| !c.is_ascii_digit() && c != '.')
        .unwrap_or(value.len());
    let (number, suffix) = value.split_at(suffix_start);
    if number.is_empty() || number.starts_with('.') || number.ends_with('.') {
        return false;
    }
    if number.bytes().filter(|&b| b == b'.').count() > 1 {
        return false;
    }
    matches!(
        suffix,
        "" | "n"
            | "u"
            | "m"
            | "k"
            | "M"
            | "G"
            | "T"
            | "P"
            | "E"
            | "Ki"
            | "Mi"
            | "Gi"
            | "Ti"
            | "Pi"
            | "Ei"
    )
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;
    use crate::cluster::build_cluster_snapshot;

    fn tombstone_sandbox(
        job_session: Option<&str>,
        generation: Option<&str>,
        initial_pod_uid: Option<&str>,
        ended_reason: &str,
        raw_diag: Option<&str>,
    ) -> serde_json::Value {
        let mut annotations = serde_json::Map::new();
        annotations.insert("sandbox.voltage.cloud/lifecycle".into(), json!("ended"));
        annotations.insert(
            "sandbox.voltage.cloud/ended-reason".into(),
            json!(ended_reason),
        );
        if let Some(sess) = job_session {
            annotations.insert("sandbox.voltage.cloud/job-session-id".into(), json!(sess));
        }
        if let Some(gen) = generation {
            annotations.insert("sandbox.voltage.cloud/generation".into(), json!(gen));
        }
        if let Some(uid) = initial_pod_uid {
            annotations.insert("sandbox.voltage.cloud/initial-pod-uid".into(), json!(uid));
        }
        if let Some(diag) = raw_diag {
            annotations.insert(FAILURE_DIAGNOSTICS_ANNOTATION.into(), json!(diag));
        }
        json!({
            "metadata": {
                "name": "sb-worker-1",
                "annotations": annotations,
            },
            "spec": { "operatingMode": "Suspended" }
        })
    }

    #[test]
    fn eviction_after_pod_cleanup_is_validated_and_formatted() {
        let raw = json!({
            "version": 1,
            "generation": "gen-evict",
            "pod_uid": "pod-evict-1",
            "observed_at": "2027-01-01T02:00:00Z",
            "pod_phase": "Failed",
            "pod_reason": "Evicted"
        })
        .to_string();
        let sb_json = tombstone_sandbox(
            Some("ou-sess-evict"),
            Some("gen-evict"),
            Some("pod-evict-1"),
            "failed",
            Some(&raw),
        );
        let snap = build_cluster_snapshot(
            "buzz-agent-staging",
            "2027-01-01T02:00:05Z".into(),
            &[sb_json],
            &[],
            &[], // Pod already deleted
            &[],
            None,
        );
        let sb = &snap.sandboxes[0];
        assert_eq!(sb.pod_phase, None);
        assert_eq!(sb.effective_pod_phase("ou-sess-evict"), Some("Failed"));
        assert_eq!(sb.effective_pod_phase("other-sess"), None);
        assert!(!sb.failed_before_work());
        assert!(!sb.failed_before_work_for_session("ou-sess-evict"));
        assert_eq!(
            sb.concise_failure_cause_for_session("ou-sess-evict")
                .as_deref(),
            Some("pod Evicted (phase Failed)")
        );
        assert_eq!(sb.concise_failure_cause_for_session("other-sess"), None);
        let diag = sb.failure_diagnostics_for_session("ou-sess-evict").unwrap();
        let round_tripped = FailureDiagnostics::parse_bound(
            &diag.canonical_json().unwrap(),
            Some("gen-evict"),
            Some("pod-evict-1"),
        );
        assert_eq!(round_tripped.as_ref(), Some(diag));
    }

    #[test]
    fn explicit_oom_and_exit_137_stay_distinct_and_limits_never_become_usage() {
        let oom_raw = json!({
            "version": 1,
            "generation": "gen-oom",
            "pod_uid": "pod-oom-1",
            "observed_at": "2027-01-01T02:00:00Z",
            "pod_phase": "Failed",
            "containers": [{
                "name": "agent",
                "state": {
                    "kind": "terminated",
                    "reason": "OOMKilled",
                    "exit_code": 137,
                    "signal": 9,
                    "finished_at": "2027-01-01T01:59:59Z"
                }
            }],
            "resources": {
                "limits": [{
                    "container": "agent",
                    "memory": "4Gi",
                    "cpu": "2"
                }]
            }
        })
        .to_string();
        let oom_snap = build_cluster_snapshot(
            "buzz-agent-staging",
            "2027-01-01T02:00:05Z".into(),
            &[tombstone_sandbox(
                Some("ou-sess-oom"),
                Some("gen-oom"),
                Some("pod-oom-1"),
                "failed",
                Some(&oom_raw),
            )],
            &[],
            &[],
            &[],
            None,
        );
        let oom_sb = &oom_snap.sandboxes[0];
        let oom_diag = oom_sb
            .failure_diagnostics_for_session("ou-sess-oom")
            .unwrap();
        assert!(oom_diag.resources.as_ref().unwrap().usage.is_none());
        let oom_cause = oom_sb
            .concise_failure_cause_for_session("ou-sess-oom")
            .unwrap();
        assert_eq!(
            oom_cause,
            "OOMKilled (exit 137, signal 9); pod phase Failed; limit agent mem 4Gi/cpu 2"
        );
        assert!(!oom_cause.contains("usage"));

        // Exit 137 with reason "Error" or no reason must NEVER be turned into OOMKilled.
        for reason in [Some("Error"), None] {
            let mut state = json!({
                "kind": "terminated",
                "exit_code": 137,
                "signal": 9
            });
            if let Some(r) = reason {
                state["reason"] = json!(r);
            }
            let raw_137 = json!({
                "version": 1,
                "generation": "gen-137",
                "pod_uid": "pod-137",
                "observed_at": "2027-01-01T02:00:00Z",
                "pod_phase": "Failed",
                "containers": [{
                    "name": "agent",
                    "state": state
                }]
            })
            .to_string();
            let snap_137 = build_cluster_snapshot(
                "buzz-agent-staging",
                "2027-01-01T02:00:05Z".into(),
                &[tombstone_sandbox(
                    Some("ou-sess-137"),
                    Some("gen-137"),
                    Some("pod-137"),
                    "failed",
                    Some(&raw_137),
                )],
                &[],
                &[],
                &[],
                None,
            );
            let cause_137 = snap_137.sandboxes[0]
                .concise_failure_cause_for_session("ou-sess-137")
                .unwrap();
            assert!(!cause_137.contains("OOM"), "unexpected OOM in: {cause_137}");
            assert!(
                cause_137.contains("exit 137"),
                "missing exit 137: {cause_137}"
            );
        }
    }

    #[test]
    fn tools_sidecar_and_separate_usage_with_limits_are_preserved() {
        let raw = json!({
            "version": 1,
            "generation": "gen-tools",
            "pod_uid": "pod-tools-1",
            "observed_at": "2027-01-01T02:00:00Z",
            "pod_phase": "Running",
            "containers": [{
                "name": "tools",
                "restart_count": 3,
                "state": {
                    "kind": "waiting",
                    "reason": "CrashLoopBackOff",
                    "last_terminated": {
                        "reason": "Error",
                        "exit_code": 137,
                        "signal": 9,
                        "finished_at": "2027-01-01T01:59:50Z",
                        "from_last_state": true
                    }
                }
            }],
            "resources": {
                "usage": {
                    "memory_bytes": 3800000000u64,
                    "cpu_millicores": 1800,
                    "sampled_at": "2027-01-01T01:59:45Z"
                },
                "limits": [{
                    "container": "tools",
                    "memory": "4Gi",
                    "cpu": "2"
                }]
            }
        })
        .to_string();
        let snap = build_cluster_snapshot(
            "buzz-agent-staging",
            "2027-01-01T02:00:05Z".into(),
            &[tombstone_sandbox(
                Some("ou-sess-tools"),
                Some("gen-tools"),
                Some("pod-tools-1"),
                "failed",
                Some(&raw),
            )],
            &[],
            &[],
            &[],
            None,
        );
        let sb = &snap.sandboxes[0];
        let cause = sb
            .concise_failure_cause_for_session("ou-sess-tools")
            .unwrap();
        assert!(cause.starts_with(
            "tools: CrashLoopBackOff (last: Error, exit 137, signal 9); pod phase Running"
        ));
        assert!(cause.contains("usage mem 3800000000B, cpu 1800m at 2027-01-01T01:59:45Z"));
        assert!(cause.contains("limit tools mem 4Gi/cpu 2"));
        assert!(!cause.contains("OOM"));
    }

    #[test]
    fn rejects_stale_unbound_oversized_duplicate_key_and_unsafe_payloads() {
        let valid_raw = json!({
            "version": 1,
            "generation": "gen-1",
            "pod_uid": "pod-1",
            "observed_at": "2027-01-01T02:00:00Z",
            "pod_phase": "Failed",
            "pod_reason": "Evicted"
        })
        .to_string();

        // Cross-generation leak rejected
        assert_eq!(
            FailureDiagnostics::parse_bound(&valid_raw, Some("gen-2"), Some("pod-1")),
            None
        );
        // Mismatched initial-pod-uid rejected
        assert_eq!(
            FailureDiagnostics::parse_bound(&valid_raw, Some("gen-1"), Some("pod-2")),
            None
        );
        // Omitted pod_uid when Sandbox carries initial-pod-uid rejected
        let no_uid = json!({
            "version": 1,
            "generation": "gen-1",
            "observed_at": "2027-01-01T02:00:00Z",
            "pod_phase": "Failed"
        })
        .to_string();
        assert_eq!(
            FailureDiagnostics::parse_bound(&no_uid, Some("gen-1"), Some("pod-1")),
            None
        );
        // Allowed when Sandbox has no initial-pod-uid (e.g. binding-failed)
        assert!(FailureDiagnostics::parse_bound(&no_uid, Some("gen-1"), None).is_some());

        // Missing job-session-id on Sandbox rejected
        let missing_sess_snap = build_cluster_snapshot(
            "buzz-agent-staging",
            "2027-01-01T02:00:05Z".into(),
            &[tombstone_sandbox(
                None,
                Some("gen-1"),
                Some("pod-1"),
                "failed",
                Some(&valid_raw),
            )],
            &[],
            &[],
            &[],
            None,
        );
        assert_eq!(missing_sess_snap.sandboxes[0].failure_diagnostics, None);

        // Completed Sandbox never attaches stale failure diagnostics
        let completed_snap = build_cluster_snapshot(
            "buzz-agent-staging",
            "2027-01-01T02:00:05Z".into(),
            &[tombstone_sandbox(
                Some("ou-sess-1"),
                Some("gen-1"),
                Some("pod-1"),
                "completed",
                Some(&valid_raw),
            )],
            &[],
            &[],
            &[],
            None,
        );
        assert_eq!(completed_snap.sandboxes[0].failure_diagnostics, None);

        // Oversized (> 1024 bytes) rejected
        let oversized = "x".repeat(MAX_FAILURE_DIAGNOSTICS_BYTES + 1);
        assert_eq!(
            FailureDiagnostics::parse_bound(&oversized, Some("gen-1"), None),
            None
        );

        // Duplicate JSON keys rejected
        let dup_keys = r#"{"version":1,"version":1,"generation":"gen-1","observed_at":"2027-01-01T02:00:00Z","pod_phase":"Failed"}"#;
        assert_eq!(
            FailureDiagnostics::parse_bound(dup_keys, Some("gen-1"), None),
            None
        );

        // Non-object JSON array rejected
        let arr = r#"[1,"gen-1",null,"2027-01-01T02:00:00Z","Failed",null,[],null]"#;
        assert_eq!(
            FailureDiagnostics::parse_bound(arr, Some("gen-1"), None),
            None
        );

        // Wrong version, unknown field, unsafe token, bad signal, empty usage all rejected
        for bad in [
            json!({"version":2,"generation":"gen-1","observed_at":"2027-01-01T02:00:00Z","pod_phase":"Failed"}).to_string(),
            json!({"version":1,"generation":"gen-1","observed_at":"2027-01-01T02:00:00Z","pod_phase":"Failed","raw_message":"secret"}).to_string(),
            json!({"version":1,"generation":"gen-1","observed_at":"2027-01-01T02:00:00Z","pod_reason":"see https://evil.invalid"}).to_string(),
            json!({"version":1,"generation":"gen-1","observed_at":"2027-01-01T02:00:00Z","containers":[{"name":"agent","state":{"kind":"terminated","exit_code":1,"signal":129}}]}).to_string(),
            json!({"version":1,"generation":"gen-1","observed_at":"2027-01-01T02:00:00Z","pod_phase":"Failed","resources":{"usage":{"sampled_at":"2027-01-01T02:00:00Z"}}}).to_string(),
            json!({"version":1,"generation":"gen-1","observed_at":"2027-01-01T02:00:00Z","pod_phase":"Failed","resources":{"limits":[{"container":"agent","memory":"4Gi;rm -rf /"}]}}).to_string(),
            json!({"version":1,"generation":"gen-1","observed_at":"not-a-timestamp","pod_phase":"Failed"}).to_string(),
        ] {
            assert_eq!(
                FailureDiagnostics::parse_bound(&bad, Some("gen-1"), None),
                None,
                "expected rejection for: {bad}"
            );
        }
    }

    #[test]
    fn effective_pod_phase_and_failed_before_work_require_validated_matching_session() {
        let prov_raw = json!({
            "version": 1,
            "generation": "gen-prov",
            "pod_uid": "pod-prov",
            "observed_at": "2027-01-01T02:00:00Z",
            "pod_phase": "Pending",
            "containers": [{
                "name": "agent",
                "state": {
                    "kind": "waiting",
                    "reason": "ImagePullBackOff"
                }
            }]
        })
        .to_string();
        let snap = build_cluster_snapshot(
            "buzz-agent-staging",
            "2027-01-01T02:00:05Z".into(),
            &[tombstone_sandbox(
                Some("ou-sess-a"),
                Some("gen-prov"),
                Some("pod-prov"),
                "failed",
                Some(&prov_raw),
            )],
            &[],
            &[], // Pod already cleaned up; no live pod_phase
            &[],
            None,
        );
        let sb = &snap.sandboxes[0];
        assert_eq!(sb.pod_phase, None);

        // Matching session uses validated post-cleanup diagnostics.
        assert_eq!(sb.effective_pod_phase("ou-sess-a"), Some("Pending"));
        assert!(sb.failed_before_work_for_session("ou-sess-a"));
        // Sessionless failed_before_work never trusts failure_diagnostics.
        assert!(!sb.failed_before_work());

        // Cross-session and invalid session IDs never fall back to diagnostics without live phase.
        assert_eq!(sb.effective_pod_phase("ou-sess-b"), None);
        assert!(!sb.failed_before_work_for_session("ou-sess-b"));
        assert_eq!(sb.effective_pod_phase("bad/session"), None);
        assert!(!sb.failed_before_work_for_session("bad/session"));

        // Invalid diagnostics on matching session without live phase are rejected.
        let mut invalid_sb = sb.clone();
        invalid_sb.failure_diagnostics = Some(FailureDiagnostics {
            version: 2,
            generation: "gen-prov".into(),
            pod_uid: Some("pod-prov".into()),
            observed_at: "2027-01-01T02:00:00Z".into(),
            pod_phase: Some(DiagnosticPodPhase::Failed),
            pod_reason: Some("Evicted".into()),
            containers: vec![ContainerDiagnostics {
                name: "agent".into(),
                state: ContainerFailureState::Waiting(WaitingDiagnostics {
                    reason: "ImagePullBackOff".into(),
                    last_terminated: None,
                }),
                restart_count: None,
            }],
            resources: None,
        });
        assert_eq!(invalid_sb.effective_pod_phase("ou-sess-a"), None);
        assert!(!invalid_sb.failed_before_work_for_session("ou-sess-a"));
        assert!(!invalid_sb.failed_before_work());

        // Live Pod data is preserved even when diagnostics are cross-session or invalid.
        let mut live_sb = invalid_sb;
        live_sb.pod_phase = Some("Running".into());
        assert_eq!(live_sb.effective_pod_phase("ou-sess-b"), Some("Running"));
        let mut started_sb = sb.clone();
        started_sb.agent_started = Some(true);
        assert!(!started_sb.failed_before_work_for_session("ou-sess-a"));

        // Recoverable loss ("lost") preserves loss retry behavior even with provisioning diagnostics.
        let mut lost_sb = sb.clone();
        lost_sb.ended_reason = Some("lost".into());
        assert!(lost_sb.recoverable_loss());
        assert!(!lost_sb.failed_before_work_for_session("ou-sess-a"));
    }
}
