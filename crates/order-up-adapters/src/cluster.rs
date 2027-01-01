//! Pluggable Kubernetes cluster capacity, Sandbox lifecycle control, and headless
//! worker execution hooks for running OrderUp alongside hosted Buzz Paseo daemons
//! (tracks `LAB-109`).
//!
//! Targets Voltage Buzz's exact Kubernetes API surface using pure Rust (`reqwest` and
//! `rustls`, zero `kubectl` binary dependency) with a narrow namespace-scoped
//! ServiceAccount mounted into a sibling `order-up-server` container/pod:
//!
//! - Primary Sandboxes: `apis/agents.x-k8s.io/v1beta1/namespaces/{ns}/sandboxes`
//! - Worker SandboxClaims: `apis/extensions.agents.x-k8s.io/v1beta1/namespaces/{ns}/sandboxclaims`
//! - Pods & ResourceQuotas: `api/v1/namespaces/{ns}/{pods,resourcequotas}`
//! - Optional node-local `buzz-agent-gate` HTTP status endpoint.

use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;
use std::time::Duration;

use async_trait::async_trait;
use order_up_core::capacity::{
    CapacityBackend, CapacityLimits, CapacityScope, CapacityShape, CapacityUsage, CapacityVerdict,
    CapacityView, ObservedClaim,
};
use reqwest::header::{HeaderMap, HeaderValue, ACCEPT, AUTHORIZATION, CONTENT_TYPE, USER_AGENT};
use reqwest::{redirect, Certificate, Client, Method, Response, StatusCode};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use time::format_description::well_known::Rfc3339;
use time::OffsetDateTime;
use url::Url;

use crate::cluster_diagnostics::is_valid_identifier;
pub use crate::cluster_diagnostics::{
    ContainerDiagnostics, ContainerFailureState, ContainerResourceLimits, DiagnosticPodPhase,
    FailureDiagnostics, ResourceDiagnostics, ResourceUsageSample, TerminatedDiagnostics,
    WaitingDiagnostics, FAILURE_DIAGNOSTICS_ANNOTATION, FAILURE_DIAGNOSTICS_VERSION,
    MAX_DIAGNOSTIC_CONTAINERS, MAX_FAILURE_DETAIL_CHARS, MAX_FAILURE_DIAGNOSTICS_BYTES,
};
use crate::error::{bounded_utf8_tail, AdapterError, AdapterResult};
use crate::verifier::{SandboxPoll, SandboxResult, SandboxTask};
use order_up_core::sandbox::{SandboxCreate, SandboxPlacement};

pub const DEFAULT_K8S_TOKEN_PATH: &str = "/var/run/secrets/kubernetes.io/serviceaccount/token";
pub const DEFAULT_K8S_CA_PATH: &str = "/var/run/secrets/kubernetes.io/serviceaccount/ca.crt";
pub const DEFAULT_K8S_NAMESPACE_PATH: &str =
    "/var/run/secrets/kubernetes.io/serviceaccount/namespace";

pub const SANDBOX_API_GROUP: &str = "apis/agents.x-k8s.io/v1beta1";
pub const WORKER_CLAIM_API_GROUP: &str = "apis/extensions.agents.x-k8s.io/v1beta1";
pub const POD_METRICS_API_GROUP: &str = "apis/metrics.k8s.io/v1beta1";
pub const DEFAULT_WORKER_POOL: &str = "agent-worker";
pub const WORKER_TASK_LABEL: &str = "voltage.cloud/worker-task";
const CREATE_MARKER_LABEL: &str = "order-up.dev/create";
const VERIFIER_TASK_LABEL: &str = "sandbox.users.io/order-up-verification";
pub const AGENT_CONTAINER_NAME: &str = "agent";

const MAX_ERROR_BODY_BYTES: usize = 4096;
const MAX_WORKER_MINUTES: u32 = 120;

/// Namespace resource quota rollup derived from Kubernetes `ResourceQuota` objects.
///
/// The flat fields show, per resource, the single quota with the least headroom
/// (its `hard` and `used` read together, never mixed across quotas). Admission
/// reads [`ClusterQuotaSummary::entries`], which keeps every quota separately.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClusterQuotaSummary {
    pub sandboxes_used: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sandboxes_hard: Option<u64>,
    pub worker_claims_used: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub worker_claims_hard: Option<u64>,
    pub pods_used: u64,
    /// Nonterminal namespace pods plus sessions and claims awaiting a pod.
    /// Kept separate from quota status so the live classifier is unchanged.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pod_demand: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pods_hard: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub memory_used_bytes: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub memory_hard_bytes: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cpu_used_millicores: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cpu_hard_millicores: Option<u64>,
    /// Every `ResourceQuota`, keyed by its own name and scope.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub entries: Vec<ResourceQuotaEntry>,
}

/// Quota dimension: `count/sandboxes.agents.x-k8s.io` (primary coding sessions).
const DIM_SANDBOXES: &str = "sandboxes";
/// Quota dimension: `count/sandboxclaims.extensions.agents.x-k8s.io` (workers and verifiers).
const DIM_SANDBOXCLAIMS: &str = "sandboxclaims";
const DIM_PODS: &str = "pods";
/// CPU in millicores.
const DIM_CPU: &str = "cpu";
/// Memory in bytes.
const DIM_MEMORY: &str = "memory";

/// One Kubernetes `ResourceQuota`, kept separate so overlapping quotas
/// (`primary-sessions`, `worker-pods`, `agent-capacity`, ...) are each enforced.
/// Dimensions: `sandboxes`, `sandboxclaims`, `pods`, `cpu` (millicores), `memory` (bytes).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResourceQuotaEntry {
    pub name: String,
    /// `spec.scopes` or `spec.scopeSelector` limits which pods this quota counts.
    #[serde(default)]
    pub scoped: bool,
    #[serde(default)]
    pub hard: BTreeMap<String, u64>,
    #[serde(default)]
    pub used: BTreeMap<String, u64>,
}

impl ResourceQuotaEntry {
    /// Whether this quota constrains work in `scope`. An unscoped quota counts the
    /// whole namespace; a scoped one counts only the work its object-count names.
    fn applies_to(&self, count_dim: &str) -> bool {
        let names = |dim: &str| self.hard.contains_key(dim) || self.used.contains_key(dim);
        let has_count = names(DIM_SANDBOXES) || names(DIM_SANDBOXCLAIMS);
        !self.scoped || !has_count || names(count_dim)
    }
}

/// A pod that has not started yet (`status.phase = Pending`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PendingPodSummary {
    pub name: String,
    /// Owning Sandbox (primary or a worker claim's Sandbox).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner_sandbox: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub created_at: Option<String>,
    /// `PodScheduled=False` with reason `Unschedulable`.
    #[serde(default)]
    pub unschedulable: bool,
}

/// Observed state of one primary Buzz Agent Sandbox (`agents.x-k8s.io/v1beta1`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SandboxSummary {
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub channel_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub thread_root: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent_pubkey: Option<String>,
    /// Kubernetes can suspend a Sandbox independently of the session lifecycle.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub operating_mode: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lifecycle: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ended_reason: Option<String>,
    /// Validated Ghost Kitchen v1 failure diagnostics preserved across Pod cleanup.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub failure_diagnostics: Option<FailureDiagnostics>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub checkpoint: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub checkpoint_source: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pod_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pod_phase: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent_started: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub container_state: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub waiting_reason: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub node_name: Option<String>,
    /// Present when this Sandbox is owned by a `SandboxClaim` (`ownerReferences`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner_claim: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cpu_millicores: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub memory_bytes: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub created_at: Option<String>,
    pub deleting: bool,
}

impl SandboxSummary {
    pub fn recoverable_loss(&self) -> bool {
        matches!(
            self.ended_reason.as_deref(),
            Some("lost" | "replaced" | "stopped")
        )
    }

    /// Only explicit provisioning failures can override a recorded launch.
    pub fn failed_before_work(&self) -> bool {
        // A pending replacement says nothing about the previous worker.
        if self.recoverable_loss()
            || self.agent_started == Some(true)
            || self.container_state.as_deref() == Some("running")
        {
            return false;
        }
        if self.agent_started == Some(false) && self.fatal_failure_reason().is_some() {
            return true;
        }
        [self.ended_reason.as_deref(), self.waiting_reason.as_deref()]
            .into_iter()
            .flatten()
            .any(|reason| {
                reason.starts_with("init_exit_")
                    || (self.container_state.is_some()
                        && (reason.starts_with("exit_")
                            || matches!(reason, "CrashLoopBackOff" | "Error")))
                    || matches!(
                        reason,
                        "ImagePullBackOff"
                            | "ErrImagePull"
                            | "CreateContainerConfigError"
                            | "CreateContainerError"
                            | "InvalidImageName"
                            | "clone_failed"
                            | "checkout_failed"
                            | "setup_failed"
                            | "CloneFailed"
                            | "CheckoutFailed"
                    )
            })
    }

    /// Retained terminal pods consume no slots. A suspended Sandbox can still
    /// have a draining pod, but it will not provision one after it disappears.
    pub fn is_active(&self) -> bool {
        self.lifecycle.as_deref() != Some("ended")
            && !terminal_pod_phase(self.pod_phase.as_deref())
            && (self.operating_mode.as_deref() != Some("Suspended") || self.pod_name.is_some())
    }

    /// Returns a human-readable failure reason when the Sandbox or its Pod has
    /// already ended or entered a fatal startup/crash state, so Order Up does
    /// not wait for a 40+ minute coding window timeout on a dead worker.
    pub fn fatal_failure_reason(&self) -> Option<String> {
        if self.lifecycle.as_deref() == Some("ended") {
            return Some(
                self.ended_reason
                    .clone()
                    .unwrap_or_else(|| "ended".to_owned()),
            );
        }
        if self.pod_phase.as_deref() == Some("Failed") {
            return Some(
                self.waiting_reason
                    .clone()
                    .unwrap_or_else(|| "pod_failed".to_owned()),
            );
        }
        if self.container_state.as_deref() == Some("terminated")
            && self.waiting_reason.as_deref() != Some("Completed")
            && self.pod_phase.as_deref() != Some("Succeeded")
        {
            return Some(
                self.waiting_reason
                    .clone()
                    .unwrap_or_else(|| "container_terminated".to_owned()),
            );
        }
        if self.container_state.as_deref() == Some("waiting") {
            if let Some(reason) = self.waiting_reason.as_deref() {
                if matches!(
                    reason,
                    "CrashLoopBackOff"
                        | "ImagePullBackOff"
                        | "ErrImagePull"
                        | "CreateContainerConfigError"
                        | "CreateContainerError"
                        | "InvalidImageName"
                ) {
                    return Some(reason.to_owned());
                }
            }
        }
        None
    }

    /// Only explicit provisioning failures can override a recorded launch.
    /// Extends [`Self::failed_before_work`] with validated v1 failure diagnostics
    /// bound to `expected_job_session` after Pod cleanup, while preserving
    /// live Pod data and recoverable-loss retry behavior.
    pub fn failed_before_work_for_session(&self, expected_job_session: &str) -> bool {
        if self.recoverable_loss()
            || self.agent_started == Some(true)
            || self.container_state.as_deref() == Some("running")
        {
            return false;
        }
        if self.failed_before_work() {
            return true;
        }
        self.failure_diagnostics_for_session(expected_job_session)
            .is_some_and(FailureDiagnostics::has_provisioning_waiting_failure)
    }

    /// Returns validated v1 failure diagnostics only when this Sandbox is bound
    /// to `expected_job_session` and the diagnostics pass all schema invariants.
    pub fn failure_diagnostics_for_session(
        &self,
        expected_job_session: &str,
    ) -> Option<&FailureDiagnostics> {
        if !is_valid_identifier(expected_job_session)
            || self.session_id.as_deref() != Some(expected_job_session)
        {
            return None;
        }
        self.failure_diagnostics
            .as_ref()
            .filter(|diag| diag.is_valid())
    }

    /// Returns a concise, sanitized user-visible failure cause derived from
    /// validated v1 failure diagnostics for `expected_job_session`.
    pub fn concise_failure_cause_for_session(&self, expected_job_session: &str) -> Option<String> {
        self.failure_diagnostics_for_session(expected_job_session)
            .and_then(FailureDiagnostics::summary_detail)
    }

    /// Observed Pod phase from the live Pod when still present, falling back to
    /// the preserved `pod_phase` inside validated failure diagnostics for
    /// `expected_job_session` after Pod cleanup.
    pub fn effective_pod_phase(&self, expected_job_session: &str) -> Option<&str> {
        self.pod_phase.as_deref().or_else(|| {
            self.failure_diagnostics_for_session(expected_job_session)
                .and_then(|d| d.pod_phase)
                .map(DiagnosticPodPhase::as_str)
        })
    }
}

/// Observed state of one headless worker `SandboxClaim` (`extensions.agents.x-k8s.io/v1beta1`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkerClaimSummary {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub uid: Option<String>,
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub task: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pool: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sandbox_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ready: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub shutdown_time: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub created_at: Option<String>,
    /// True when the claim carries Order Up's create marker label (`order-up.dev/create`).
    #[serde(default)]
    pub order_up_managed: bool,
    pub deleting: bool,
}

/// Optional build/test gate summary read from `buzz-agent-gate` (or compatible gate).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct GateStatusSummary {
    pub active_slots: u64,
    pub total_slots: u64,
    pub waiting: u64,
}

/// Optional live namespace pod usage read from `metrics.k8s.io/v1beta1`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct NamespacePodMetrics {
    pub pods_measured: u64,
    pub cpu_used_millicores: u64,
    pub memory_used_bytes: u64,
}

/// Complete point-in-time cluster observation for a developer's agent namespace.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClusterSnapshot {
    pub namespace: String,
    pub collected_at: String,
    pub quotas: ClusterQuotaSummary,
    pub sandboxes: Vec<SandboxSummary>,
    pub worker_claims: Vec<WorkerClaimSummary>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub gate: Option<GateStatusSummary>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pod_metrics: Option<NamespacePodMetrics>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub warnings: Vec<String>,
    /// Pods still waiting to start (scheduling or image pull).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub pending_pods: Vec<PendingPodSummary>,
}

impl ClusterSnapshot {
    pub fn active_sandboxes(&self) -> u64 {
        self.sandboxes.iter().filter(|s| s.is_active()).count() as u64
    }

    pub fn active_worker_claims(&self) -> u64 {
        self.worker_claims.iter().filter(|w| !w.deleting).count() as u64
    }

    /// Work the cluster already reports, keyed for [`ReservationLedger::reconcile`]:
    /// primary Sandboxes by session ID (or name), worker claims by claim name.
    ///
    /// [`ReservationLedger::reconcile`]: order_up_core::capacity::ReservationLedger::reconcile
    pub fn observed_claims(&self) -> Vec<ObservedClaim> {
        let primaries = self
            .sandboxes
            .iter()
            .filter(|s| s.is_active())
            .map(|s| ObservedClaim {
                idem_key: s.session_id.clone().unwrap_or_else(|| s.name.clone()),
                scope: CapacityScope::Coding,
            });
        let workers = self
            .worker_claims
            .iter()
            .filter(|w| !w.deleting)
            .map(|w| ObservedClaim {
                idem_key: w.name.clone(),
                scope: CapacityScope::Verification,
            });
        primaries.chain(workers).collect()
    }
}

/// Request to dispatch a headless worker SandboxClaim (matches `buzz-agent/subagent.py`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkerTaskRequest {
    /// 1-40 lowercase ASCII letters, digits, or hyphens (must not start with `job-`).
    pub task_id: String,
    /// Focused instructions for the worker Sandbox.
    pub focus: String,
    /// Canonical `https://github.com/<owner>/<repo>` URL.
    pub repository_url: String,
    /// Base branch to branch `worker/<task_id>` from.
    pub base_branch: String,
    /// Harness runtime (`claude` or `codex`).
    pub runtime: String,
    /// Lifetime budget in minutes (`3..=120`).
    pub minutes: u32,
    /// Optional orchestrator session ID annotation for Grafana grouping.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_id: Option<String>,
}

pub use order_up_core::sandbox::WorkerTaskHandle;

/// Pluggable read-only cluster capacity and telemetry source (feeds Builder Board
/// and controller dispatch backpressure).
#[async_trait]
pub trait ClusterCapacitySource: Send + Sync {
    async fn snapshot(&self) -> AdapterResult<ClusterSnapshot>;
}

/// Pluggable Sandbox lifecycle control hook (cancel/reap stuck Sandboxes & inspect
/// checkpoint/tombstone state).
#[async_trait]
pub trait SandboxControl: Send + Sync {
    /// Placement hint only. The manager decides which accounts are available.
    async fn claude_runner_active(&self) -> AdapterResult<bool> {
        Ok(false)
    }

    async fn stop_sandbox(&self, sandbox_name: &str) -> AdapterResult<()>;

    async fn cancel_worker_claim(&self, claim_name: &str) -> AdapterResult<()>;

    async fn checkpoint_status(&self, session_id: &str) -> AdapterResult<Option<SandboxSummary>>;
}

/// Opaque positions from a single verifier observation. Never mix versions
/// between resource types, or reuse them across verifier attempts.
#[derive(Default)]
pub struct VerifierCursor {
    claim: Option<String>,
    pods: Option<String>,
    awaiting_binding: bool,
}

/// Pluggable remote worker execution hook for headless verification and Land Queue
/// / speculative landing lanes on Kubernetes.
#[async_trait]
pub trait RemoteExecutionBackend: Send + Sync {
    async fn spawn_worker(&self, req: &WorkerTaskRequest) -> AdapterResult<WorkerTaskHandle>;

    async fn worker_status(&self, claim_name: &str) -> AdapterResult<Option<WorkerClaimSummary>>;

    async fn cancel_worker(&self, claim_name: &str) -> AdapterResult<()>;

    /// Delete only the verifier claim this task created.
    async fn cancel_verifier(&self, handle: &WorkerTaskHandle) -> AdapterResult<()>;

    /// Namespace pinned in the durable intent before claim creation.
    fn verifier_namespace(&self) -> &str;

    /// Separate from coding-worker inputs so the public spawn endpoint cannot
    /// override admission, template, or command for a verification claim.
    async fn spawn_verifier(
        &self,
        create: &SandboxCreate,
        task: &SandboxTask,
        deadline: OffsetDateTime,
    ) -> AdapterResult<WorkerTaskHandle>;

    /// Read the bound verifier pod’s placement or its trusted terminal result.
    async fn poll_verifier(&self, handle: &WorkerTaskHandle) -> AdapterResult<SandboxPoll>;

    async fn observe_verifier(
        &self,
        handle: &WorkerTaskHandle,
        _cursor: &mut VerifierCursor,
    ) -> AdapterResult<SandboxPoll> {
        self.poll_verifier(handle).await
    }

    /// Backends without a change stream use the configured reconciliation bound.
    async fn wait_for_change(
        &self,
        _handle: &WorkerTaskHandle,
        _cursor: VerifierCursor,
        retry: Duration,
        limit: Duration,
    ) {
        tokio::time::sleep(retry.min(limit)).await;
    }

    /// Find the claim for `task` by its stable name after a lost, ambiguous
    /// or interrupted create. `Ok(None)` means no claim has that name. A claim
    /// whose ownership labels differ is a conflict: never adopt or delete it.
    /// Backends that cannot look up a claim fail closed, so an unbound intent
    /// stays pending instead of being treated as never created.
    async fn find_verifier(
        &self,
        _create: &SandboxCreate,
        _task: &SandboxTask,
        _deadline: OffsetDateTime,
    ) -> AdapterResult<Option<WorkerTaskHandle>> {
        Err(AdapterError::unavailable(
            "verifier claim lookup unsupported",
        ))
    }
}

/// Configuration for [`KubernetesClusterClient`].
#[derive(Clone)]
pub struct KubernetesClusterConfig {
    /// Kubernetes API server base URL (e.g. `https://10.96.0.1:443`).
    pub api_server: String,
    /// Target developer namespace (e.g. `buzz-agent-staging`).
    pub namespace: String,
    /// Path to projected kubelet ServiceAccount token (re-read per request for rotation).
    pub token_path: Option<PathBuf>,
    /// Optional explicit static bearer token (tests / dev).
    pub token_override: Option<String>,
    /// Optional cluster CA bundle PEM path for TLS verification.
    pub ca_cert_path: Option<PathBuf>,
    /// Warm pool name for worker SandboxClaims (default `agent-worker`).
    pub worker_pool: String,
    /// Optional HTTP JSON status URL for `buzz-agent-gate`.
    pub gate_status_url: Option<String>,
    /// Per-request HTTP timeout.
    pub timeout: Duration,
}

impl std::fmt::Debug for KubernetesClusterConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("KubernetesClusterConfig")
            .field("api_server", &self.api_server)
            .field("namespace", &self.namespace)
            .field("token_path", &self.token_path)
            .field(
                "token_override",
                &self.token_override.as_ref().map(|_| "[redacted]"),
            )
            .field("ca_cert_path", &self.ca_cert_path)
            .field("worker_pool", &self.worker_pool)
            .field("gate_status_url", &self.gate_status_url)
            .field("timeout", &self.timeout)
            .finish()
    }
}

impl KubernetesClusterConfig {
    /// Discover in-cluster Kubernetes API settings from standard pod environment
    /// variables (`KUBERNETES_SERVICE_HOST`, `KUBERNETES_SERVICE_PORT`) and
    /// `ORDER_UP_K8S_*` overrides.
    pub fn from_env() -> Option<Self> {
        let non_empty = |k: &str| {
            std::env::var(k)
                .ok()
                .map(|s| s.trim().to_owned())
                .filter(|s| !s.is_empty())
        };
        let api_server = non_empty("ORDER_UP_K8S_API_URL").or_else(|| {
            let host = non_empty("KUBERNETES_SERVICE_HOST")?;
            let port = non_empty("KUBERNETES_SERVICE_PORT").unwrap_or_else(|| "443".to_owned());
            if host.contains(':') && !host.starts_with('[') {
                Some(format!("https://[{host}]:{port}"))
            } else {
                Some(format!("https://{host}:{port}"))
            }
        })?;
        let token_path = non_empty("ORDER_UP_K8S_TOKEN_PATH")
            .map(PathBuf::from)
            .or_else(|| {
                let p = PathBuf::from(DEFAULT_K8S_TOKEN_PATH);
                p.exists().then_some(p)
            });
        let ca_cert_path = non_empty("ORDER_UP_K8S_CA_PATH")
            .map(PathBuf::from)
            .or_else(|| {
                let p = PathBuf::from(DEFAULT_K8S_CA_PATH);
                p.exists().then_some(p)
            });
        let namespace = non_empty("ORDER_UP_K8S_NAMESPACE").or_else(|| {
            std::fs::read_to_string(DEFAULT_K8S_NAMESPACE_PATH)
                .ok()
                .map(|s| s.trim().to_owned())
                .filter(|s| !s.is_empty())
        })?;
        Some(Self {
            api_server,
            namespace,
            token_path,
            token_override: non_empty("ORDER_UP_K8S_TOKEN"),
            ca_cert_path,
            worker_pool: non_empty("ORDER_UP_K8S_WORKER_POOL")
                .unwrap_or_else(|| DEFAULT_WORKER_POOL.to_owned()),
            gate_status_url: non_empty("ORDER_UP_GATE_URL"),
            timeout: Duration::from_secs(15),
        })
    }
}

/// Pure-Rust namespace-scoped Kubernetes API client implementing
/// [`ClusterCapacitySource`], [`SandboxControl`], and [`RemoteExecutionBackend`].
#[derive(Clone)]
pub struct KubernetesClusterClient {
    client: Client,
    api_server: String,
    namespace: String,
    token_path: Option<PathBuf>,
    token_override: Option<String>,
    worker_pool: String,
    gate_status_url: Option<String>,
    timeout: Duration,
}

impl KubernetesClusterClient {
    pub fn new(config: KubernetesClusterConfig) -> AdapterResult<Self> {
        validate_k8s_dns_label(&config.namespace, "namespace")?;
        validate_k8s_dns_label(&config.worker_pool, "worker_pool")?;
        validate_tls_or_loopback_url(&config.api_server, "Kubernetes api_server")?;

        let mut headers = HeaderMap::new();
        headers.insert(ACCEPT, HeaderValue::from_static("application/json"));
        headers.insert(USER_AGENT, HeaderValue::from_static("order-up"));

        let mut builder = Client::builder()
            .default_headers(headers)
            .redirect(redirect::Policy::none())
            .timeout(config.timeout);

        if let Some(ref ca_path) = config.ca_cert_path {
            let pem = std::fs::read(ca_path).map_err(|e| {
                AdapterError::refused(
                    None,
                    format!(
                        "failed to read Kubernetes CA cert {}: {e}",
                        ca_path.display()
                    ),
                )
            })?;
            let certs = Certificate::from_pem_bundle(&pem).map_err(|e| {
                AdapterError::refused(
                    None,
                    format!("invalid Kubernetes CA PEM {}: {e}", ca_path.display()),
                )
            })?;
            if certs.is_empty() {
                return Err(AdapterError::refused(
                    None,
                    format!(
                        "Kubernetes CA PEM {} contained no certificates",
                        ca_path.display()
                    ),
                ));
            }
            for cert in certs {
                builder = builder.add_root_certificate(cert);
            }
        }

        let client = builder
            .build()
            .map_err(|e| AdapterError::unavailable(format!("build Kubernetes HTTP client: {e}")))?;

        Ok(Self {
            client,
            api_server: config.api_server.trim_end_matches('/').to_owned(),
            namespace: config.namespace,
            token_path: config.token_path,
            token_override: config.token_override,
            worker_pool: config.worker_pool,
            gate_status_url: config.gate_status_url,
            timeout: config.timeout,
        })
    }

    pub fn namespace(&self) -> &str {
        &self.namespace
    }

    async fn read_bearer_token(&self) -> AdapterResult<Option<String>> {
        if let Some(ref token) = self.token_override {
            if !token.trim().is_empty() {
                return Ok(Some(token.trim().to_owned()));
            }
        }
        if let Some(ref path) = self.token_path {
            let raw = tokio::fs::read_to_string(path).await.map_err(|e| {
                AdapterError::unavailable(format!(
                    "read Kubernetes ServiceAccount token {}: {e}",
                    path.display()
                ))
            })?;
            let trimmed = raw.trim();
            if trimmed.is_empty() {
                return Err(AdapterError::unavailable(format!(
                    "Kubernetes ServiceAccount token {} was empty",
                    path.display()
                )));
            }
            return Ok(Some(trimmed.to_owned()));
        }
        Ok(None)
    }

    async fn k8s_request(
        &self,
        method: Method,
        path: &str,
        body: Option<Value>,
    ) -> AdapterResult<Response> {
        self.request_with_timeout(method, path, body, self.timeout)
            .await
    }

    async fn request_with_timeout(
        &self,
        method: Method,
        path: &str,
        body: Option<Value>,
        timeout: Duration,
    ) -> AdapterResult<Response> {
        let url = format!("{}/{}", self.api_server, path.trim_start_matches('/'));
        let mut req = self.client.request(method, &url).timeout(timeout);
        if let Some(token) = self.read_bearer_token().await? {
            req = req.header(AUTHORIZATION, format!("Bearer {token}"));
        }
        if let Some(payload) = body {
            req = req.header(CONTENT_TYPE, "application/json").json(&payload);
        }
        let resp = req.send().await.map_err(|err| {
            if err.is_timeout() {
                AdapterError::Timeout {
                    operation: format!("Kubernetes API {path}"),
                    timeout,
                }
            } else {
                AdapterError::unavailable(format!("Kubernetes API request failed: {err}"))
            }
        })?;
        check_k8s_status(resp, path).await
    }

    async fn read_claim(
        &self,
        claim_name: &str,
        version: &mut Option<String>,
    ) -> AdapterResult<Option<WorkerClaimSummary>> {
        validate_k8s_dns_label(claim_name, "claim_name")?;
        let path = format!(
            "{WORKER_CLAIM_API_GROUP}/namespaces/{}/sandboxclaims/{claim_name}",
            self.namespace
        );
        match self.k8s_request(Method::GET, &path, None).await {
            Ok(resp) => {
                let raw: Value = resp.json().await.map_err(|e| {
                    AdapterError::malformed(format!("invalid SandboxClaim JSON: {e}"))
                })?;
                *version = raw["metadata"]["resourceVersion"]
                    .as_str()
                    .map(str::to_owned);
                Ok(Some(parse_worker_claim(&raw)))
            }
            Err(err) if err.status_code() == Some(404) => Ok(None),
            Err(err) => Err(err),
        }
    }

    // Stream bytes are only a wakeup. The next GET/LIST must still pass all
    // UID, ownership, expiry and termination checks. Pace failed/expired watches.
    async fn watch_resource(&self, path: String, version: &str, limit: Duration) -> bool {
        let encoded: String = url::form_urlencoded::byte_serialize(version.as_bytes()).collect();
        let path = format!(
            "{path}&watch=true&resourceVersion={encoded}&timeoutSeconds={}",
            limit.as_secs().max(1)
        );
        let Ok(mut response) = self
            .request_with_timeout(Method::GET, &path, None, limit)
            .await
        else {
            return false;
        };
        // A JSON line may span several HTTP chunks. Bound the buffer and
        // never log watch contents, which may contain worker environment.
        let mut line = Vec::new();
        while let Ok(Some(chunk)) = response.chunk().await {
            let end = chunk.iter().position(|&b| b == b'\n');
            let data = &chunk[..end.unwrap_or(chunk.len())];
            if line.len() + data.len() > 4 * 1024 * 1024 {
                return false;
            }
            line.extend_from_slice(data);
            if end.is_some() {
                break;
            }
        }
        serde_json::from_slice::<Value>(&line).is_ok_and(|event| {
            matches!(
                event["type"].as_str(),
                Some("ADDED" | "MODIFIED" | "DELETED")
            )
        })
    }

    async fn get_list_items(&self, path: &str) -> AdapterResult<Vec<Value>> {
        let resp = self.k8s_request(Method::GET, path, None).await?;
        let mut body: Value = resp
            .json()
            .await
            .map_err(|e| AdapterError::malformed(format!("invalid Kubernetes JSON list: {e}")))?;
        Ok(match body.as_object_mut().and_then(|m| m.remove("items")) {
            Some(Value::Array(items)) => items,
            _ => Vec::new(),
        })
    }

    async fn create_worker_claim(
        &self,
        task_id: &str,
        payload: Value,
    ) -> AdapterResult<WorkerTaskHandle> {
        let path = format!(
            "{WORKER_CLAIM_API_GROUP}/namespaces/{}/sandboxclaims",
            self.namespace
        );
        let resp = self.k8s_request(Method::POST, &path, Some(payload)).await?;
        let created: Value = resp
            .json()
            .await
            .map_err(|e| AdapterError::malformed(format!("invalid SandboxClaim JSON: {e}")))?;
        let summary = parse_worker_claim(&created);
        Ok(WorkerTaskHandle {
            claim_name: summary.name,
            claim_uid: summary.uid,
            task_id: task_id.to_owned(),
            namespace: self.namespace.clone(),
            sandbox_name: summary.sandbox_name,
        })
    }

    async fn fetch_gate_status(&self) -> Option<GateStatusSummary> {
        let url = self.gate_status_url.as_deref()?;
        let resp = self.client.get(url).send().await.ok()?;
        if !resp.status().is_success() {
            return None;
        }
        let val: Value = resp.json().await.ok()?;
        let active_slots = val
            .get("active_slots")
            .or_else(|| val.get("active"))
            .and_then(Value::as_u64)
            .unwrap_or(0);
        let total_slots = val
            .get("total_slots")
            .or_else(|| val.get("slots"))
            .and_then(Value::as_u64)
            .unwrap_or(0);
        let waiting = val.get("waiting").and_then(Value::as_u64).unwrap_or(0);
        Some(GateStatusSummary {
            active_slots,
            total_slots,
            waiting,
        })
    }
}

#[async_trait]
impl ClusterCapacitySource for KubernetesClusterClient {
    async fn snapshot(&self) -> AdapterResult<ClusterSnapshot> {
        let ns = &self.namespace;
        let sandboxes_path = format!("{SANDBOX_API_GROUP}/namespaces/{ns}/sandboxes");
        let claims_path = format!("{WORKER_CLAIM_API_GROUP}/namespaces/{ns}/sandboxclaims");
        let pods_path = format!("api/v1/namespaces/{ns}/pods");
        let quotas_path = format!("api/v1/namespaces/{ns}/resourcequotas");
        let pod_metrics_path = format!("{POD_METRICS_API_GROUP}/namespaces/{ns}/pods");

        let pod_metrics_timeout = self.timeout.min(Duration::from_secs(3));
        let (sandboxes_res, claims_res, pods_res, quotas_res, pod_metrics_res, gate) = tokio::join!(
            self.get_list_items(&sandboxes_path),
            self.get_list_items(&claims_path),
            self.get_list_items(&pods_path),
            self.get_list_items(&quotas_path),
            tokio::time::timeout(pod_metrics_timeout, self.get_list_items(&pod_metrics_path)),
            self.fetch_gate_status(),
        );

        let raw_sandboxes = sandboxes_res?;
        let raw_pods = pods_res?;
        // Worker claims and resource quotas may be absent or restricted on minimal RBAC setups;
        // surface transient/auth failures for primary sandboxes/pods, degrade gracefully on 404.
        let raw_claims = match claims_res {
            Ok(v) => v,
            Err(err) if err.status_code() == Some(404) => Vec::new(),
            Err(err) => return Err(err),
        };
        let raw_quotas = match quotas_res {
            Ok(v) => v,
            Err(err) if err.status_code() == Some(404) => Vec::new(),
            Err(err) => return Err(err),
        };
        // Pod metrics (`metrics.k8s.io`) are strictly optional and short-timeout bounded:
        // degrade gracefully when metrics-server is slow, unavailable, or lacks RBAC.
        let raw_pod_metrics = pod_metrics_res.ok().and_then(Result::ok);

        let collected_at = OffsetDateTime::now_utc()
            .format(&Rfc3339)
            .unwrap_or_default();

        Ok(build_cluster_snapshot_with_metrics(
            ns,
            collected_at,
            &raw_sandboxes,
            &raw_claims,
            &raw_pods,
            &raw_quotas,
            raw_pod_metrics.as_deref(),
            gate,
        ))
    }
}

#[async_trait]
impl SandboxControl for KubernetesClusterClient {
    async fn claude_runner_active(&self) -> AdapterResult<bool> {
        let path = format!("api/v1/namespaces/{}/pods", self.namespace);
        let pods = self.get_list_items(&path).await?;
        Ok(pods.iter().any(holds_claude_account))
    }

    async fn stop_sandbox(&self, sandbox_name: &str) -> AdapterResult<()> {
        validate_k8s_dns_label(sandbox_name, "sandbox_name")?;
        let path = format!(
            "{SANDBOX_API_GROUP}/namespaces/{}/sandboxes/{sandbox_name}",
            self.namespace
        );
        match self.k8s_request(Method::DELETE, &path, None).await {
            Ok(_) => Ok(()),
            Err(err) if err.status_code() == Some(404) => Ok(()),
            Err(err) => Err(err),
        }
    }

    async fn cancel_worker_claim(&self, claim_name: &str) -> AdapterResult<()> {
        validate_k8s_dns_label(claim_name, "claim_name")?;
        let path = format!(
            "{WORKER_CLAIM_API_GROUP}/namespaces/{}/sandboxclaims/{claim_name}",
            self.namespace
        );
        match self.k8s_request(Method::DELETE, &path, None).await {
            Ok(_) => Ok(()),
            Err(err) if err.status_code() == Some(404) => Ok(()),
            Err(err) => Err(err),
        }
    }

    async fn checkpoint_status(&self, session_id: &str) -> AdapterResult<Option<SandboxSummary>> {
        let snap = self.snapshot().await?;
        Ok(snap.sandboxes.into_iter().find(|s| {
            s.session_id.as_deref() == Some(session_id)
                || s.name == session_id
                || s.thread_root.as_deref() == Some(session_id)
        }))
    }
}

#[async_trait]
impl RemoteExecutionBackend for KubernetesClusterClient {
    fn verifier_namespace(&self) -> &str {
        &self.namespace
    }

    async fn spawn_worker(&self, req: &WorkerTaskRequest) -> AdapterResult<WorkerTaskHandle> {
        validate_worker_task_id(&req.task_id)?;
        if !matches!(req.runtime.as_str(), "claude" | "codex") {
            return Err(AdapterError::refused(
                None,
                format!(
                    "unsupported worker runtime `{}` (expected claude or codex)",
                    req.runtime
                ),
            ));
        }
        if req.minutes < 3 || req.minutes > MAX_WORKER_MINUTES {
            return Err(AdapterError::refused(
                None,
                format!("worker minutes must be between 3 and {MAX_WORKER_MINUTES}"),
            ));
        }
        if !req.repository_url.starts_with("https://github.com/") {
            return Err(AdapterError::refused(
                None,
                "worker repository_url must start with https://github.com/",
            ));
        }
        let claim_name = format!("worker-{}", req.task_id);
        let shutdown_time = (OffsetDateTime::now_utc()
            + time::Duration::minutes(i64::from(req.minutes)))
        .format(&Rfc3339)
        .map_err(|e| AdapterError::malformed(format!("format shutdownTime: {e}")))?;

        let mut annotations = serde_json::Map::new();
        if let Some(ref sid) = req.session_id {
            annotations.insert("buzz.block.xyz/session-id".into(), json!(sid));
        }
        let worker_timeout_secs = u64::from(req.minutes) * 60 - 120;
        let payload = json!({
            "apiVersion": "extensions.agents.x-k8s.io/v1beta1",
            "kind": "SandboxClaim",
            "metadata": {
                "name": claim_name,
                "labels": {
                    WORKER_TASK_LABEL: req.task_id,
                }
            },
            "spec": {
                "warmPoolRef": { "name": self.worker_pool },
                "env": [
                    { "name": "BUZZ_WORKER_TASK", "value": req.task_id },
                    { "name": "BUZZ_WORKER_FOCUS", "value": req.focus },
                    { "name": "BUZZ_WORKER_REPO", "value": req.repository_url },
                    { "name": "BUZZ_WORKER_BASE", "value": req.base_branch },
                    { "name": "BUZZ_WORKER_RUNTIME", "value": req.runtime },
                    { "name": "BUZZ_WORKER_TIMEOUT", "value": worker_timeout_secs.to_string() },
                ],
                "lifecycle": {
                    "shutdownTime": shutdown_time,
                    "shutdownPolicy": "Delete",
                    "ttlSecondsAfterFinished": 3600,
                },
                "additionalPodMetadata": {
                    "annotations": annotations,
                }
            }
        });

        self.create_worker_claim(&req.task_id, payload).await
    }

    async fn spawn_verifier(
        &self,
        create: &SandboxCreate,
        task: &SandboxTask,
        deadline: OffsetDateTime,
    ) -> AdapterResult<WorkerTaskHandle> {
        validate_worker_task_id(&task.task_id)?;
        if create.namespace != self.namespace {
            return Err(AdapterError::refused(None, "wrong verifier namespace"));
        }
        let template = create.template.as_str();
        validate_k8s_dns_label(template, "remote_verifier_template")?;
        if let Some(req_tmpl) = task.sandbox_template() {
            if req_tmpl != template {
                return Err(AdapterError::refused(
                    None,
                    "sandbox_template does not match SandboxCreate.template",
                ));
            }
        }
        if template == self.worker_pool {
            return Err(AdapterError::refused(
                None,
                "Verification requires a dedicated pool separate from coding workers",
            ));
        }
        let shutdown = deadline
            .format(&Rfc3339)
            .map_err(|e| AdapterError::malformed(format!("format shutdownTime: {e}")))?;
        let mut labels = serde_json::Map::new();
        labels.insert(WORKER_TASK_LABEL.into(), json!(task.task_id));
        labels.insert(CREATE_MARKER_LABEL.into(), json!(create.marker));
        for (key, value) in task.labels() {
            labels.insert(key, json!(value));
        }
        let payload = json!({
            "apiVersion": "extensions.agents.x-k8s.io/v1beta1",
            "kind": "SandboxClaim",
            "metadata": {
                "name": format!("worker-{}", task.task_id),
                "labels": labels
            },
            "spec": {
                "warmPoolRef": { "name": template },
                "env": [{"name": "ORDER_UP_VERIFY", "containerName":"verifier", "value": json!(task).to_string()}],
                "lifecycle": {"shutdownTime": shutdown, "shutdownPolicy": "Delete", "ttlSecondsAfterFinished": 3600},
                "additionalPodMetadata": {"labels": {VERIFIER_TASK_LABEL: task.task_id}}
            }
        });
        self.create_worker_claim(&task.task_id, payload).await
    }

    async fn poll_verifier(&self, handle: &WorkerTaskHandle) -> AdapterResult<SandboxPoll> {
        self.observe_verifier(handle, &mut VerifierCursor::default())
            .await
    }

    async fn wait_for_change(
        &self,
        handle: &WorkerTaskHandle,
        cursor: VerifierCursor,
        retry: Duration,
        limit: Duration,
    ) {
        // Only fall back to the short retry interval on a missing cursor or
        // a failed watch. Healthy streams stay open until a real deadline.
        let retry_at = tokio::time::Instant::now() + retry.min(limit);
        let Some(version) = cursor.claim else {
            tokio::time::sleep_until(retry_at).await;
            return;
        };
        let claim = format!(
            "{WORKER_CLAIM_API_GROUP}/namespaces/{}/sandboxclaims?fieldSelector=metadata.name%3D{}",
            self.namespace, handle.claim_name
        );
        let pods = format!(
            "api/v1/namespaces/{}/pods?labelSelector={VERIFIER_TASK_LABEL}%3D{}",
            self.namespace, handle.task_id
        );
        let pod_watch = async {
            if cursor.awaiting_binding {
                return std::future::pending().await;
            }
            match cursor.pods {
                Some(rv) => self.watch_resource(pods, &rv, limit).await,
                None => false,
            }
        };
        let changed = tokio::select! {
            event = self.watch_resource(claim, &version, limit) => event,
            event = pod_watch => event,
            _ = tokio::time::sleep(limit) => return,
        };
        if !changed {
            tokio::time::sleep_until(retry_at).await;
        }
    }

    async fn observe_verifier(
        &self,
        handle: &WorkerTaskHandle,
        cursor: &mut VerifierCursor,
    ) -> AdapterResult<SandboxPoll> {
        *cursor = VerifierCursor::default();
        let Some(claim) = self
            .read_claim(&handle.claim_name, &mut cursor.claim)
            .await?
        else {
            return Err(AdapterError::SandboxLost("verifier claim lost"));
        };
        let expired = claim
            .shutdown_time
            .as_deref()
            .and_then(|t| OffsetDateTime::parse(t, &Rfc3339).ok())
            .is_none_or(|t| t <= OffsetDateTime::now_utc());
        if handle.namespace != self.namespace
            || handle.claim_uid.is_none()
            || claim.uid != handle.claim_uid
            || expired
            || claim.deleting
            || claim.task.as_ref() != Some(&handle.task_id)
            || claim.name != handle.claim_name
            || matches!(
                claim.reason.as_deref(),
                Some("Failed" | "Expired" | "ClaimExpired" | "Lost" | "Shutdown")
            )
        {
            return Err(AdapterError::SandboxLost("verifier claim lost or expired"));
        }
        let Some(name) = claim.sandbox_name else {
            cursor.awaiting_binding = true;
            return Ok(SandboxPoll::Active(SandboxPlacement::default()));
        };
        validate_worker_task_id(&handle.task_id)?;
        let path = format!(
            "api/v1/namespaces/{}/pods?labelSelector={VERIFIER_TASK_LABEL}%3D{}",
            self.namespace, handle.task_id
        );
        let list: Value = self
            .k8s_request(Method::GET, &path, None)
            .await?
            .json()
            .await
            .map_err(|e| AdapterError::malformed(format!("invalid Kubernetes JSON list: {e}")))?;
        cursor.pods = list["metadata"]["resourceVersion"]
            .as_str()
            .map(str::to_owned);
        let pods = list["items"]
            .as_array()
            .map(Vec::as_slice)
            .unwrap_or_default();
        if pods.is_empty() && claim.ready.as_deref() != Some("True") {
            return Ok(SandboxPoll::Active(SandboxPlacement::default()));
        }
        let [pod] = pods else {
            return Err(AdapterError::SandboxLost("verifier pod lost or ambiguous"));
        };
        let owned = pod["metadata"]["ownerReferences"]
            .as_array()
            .is_some_and(|owners| {
                owners
                    .iter()
                    .any(|owner| owner["kind"] == "Sandbox" && owner["name"] == name)
            });
        if !owned || pod.pointer("/metadata/deletionTimestamp").is_some() {
            return Err(AdapterError::SandboxLost("verifier pod lost or replaced"));
        }
        let status = pod["status"]["containerStatuses"]
            .as_array()
            .and_then(|all| all.iter().find(|s| s["name"] == "verifier"));
        let placement = || {
            SandboxPoll::Active(SandboxPlacement {
                worker: pod["metadata"]["name"].as_str().map(str::to_owned),
                node_name: pod["spec"]["nodeName"]
                    .as_str()
                    .filter(|name| !name.is_empty())
                    .map(str::to_owned),
                running: status.is_some_and(|s| s["state"]["running"].is_object()),
                waiting_reason: status
                    .and_then(|s| s["state"]["waiting"]["reason"].as_str())
                    .or_else(|| {
                        pod["status"]["conditions"]
                            .as_array()?
                            .iter()
                            .find(|c| c["type"] == "PodScheduled" && c["status"] == "False")?
                            ["reason"]
                            .as_str()
                    })
                    .map(str::to_owned),
            })
        };
        if let Some(terminated) = status.and_then(|s| s.pointer("/state/terminated")) {
            let exit_code = terminated["exitCode"]
                .as_i64()
                .and_then(|n| i32::try_from(n).ok())
                .ok_or_else(|| AdapterError::malformed("missing verifier exit code"))?;
            match pod["status"]["phase"].as_str() {
                Some("Unknown") => {
                    return Err(AdapterError::SandboxLost("verifier pod state unknown"))
                }
                Some("Failed") if exit_code == 0 => {
                    return Err(AdapterError::SandboxLost("verifier pod failed"))
                }
                Some("Succeeded" | "Failed") => {}
                _ => return Ok(placement()),
            }
            let message = terminated["message"].as_str().unwrap_or_default();
            return Ok(SandboxPoll::Finished(SandboxResult {
                worker: pod["metadata"]["name"].as_str().map(str::to_owned),
                node_name: pod["spec"]["nodeName"].as_str().map(str::to_owned),
                exit_code,
                message: message.to_owned(),
            }));
        }
        if matches!(
            pod["status"]["phase"].as_str(),
            Some("Failed" | "Succeeded" | "Unknown")
        ) {
            return Err(AdapterError::SandboxLost(
                "verifier pod stopped without a result",
            ));
        }
        Ok(placement())
    }

    async fn find_verifier(
        &self,
        create: &SandboxCreate,
        task: &SandboxTask,
        deadline: OffsetDateTime,
    ) -> AdapterResult<Option<WorkerTaskHandle>> {
        if create.namespace != self.namespace {
            // Keep the original intent pending until its namespace is available.
            return Err(AdapterError::unavailable("verifier namespace changed"));
        }
        validate_worker_task_id(&task.task_id)?;
        let name = format!("worker-{}", task.task_id);
        let path = format!(
            "{WORKER_CLAIM_API_GROUP}/namespaces/{}/sandboxclaims/{name}",
            self.namespace
        );
        let raw: Value = match self.k8s_request(Method::GET, &path, None).await {
            Ok(resp) => resp
                .json()
                .await
                .map_err(|e| AdapterError::malformed(format!("invalid SandboxClaim JSON: {e}")))?,
            Err(err) if err.status_code() == Some(404) => return Ok(None),
            Err(err) => return Err(err),
        };
        let labels = &raw["metadata"]["labels"];
        // Kubernetes may serialize lifecycle times at whole-second precision.
        let lease_matches = raw["spec"]["lifecycle"]["shutdownTime"]
            .as_str()
            .and_then(|value| OffsetDateTime::parse(value, &Rfc3339).ok())
            .is_some_and(|at| {
                at == deadline
                    || (at.nanosecond() == 0 && at.unix_timestamp() == deadline.unix_timestamp())
            });
        let owned = raw["metadata"]["name"] == name.as_str()
            && raw["metadata"]["namespace"] == create.namespace
            && labels[CREATE_MARKER_LABEL] == json!(create.marker)
            && raw["spec"]["warmPoolRef"]["name"] == create.template
            && lease_matches
            && labels[WORKER_TASK_LABEL] == task.task_id.as_str()
            && task
                .labels()
                .iter()
                .all(|(key, value)| labels[key] == value.as_str());
        if !owned {
            return Err(AdapterError::conflict(
                Some(409),
                "verifier claim name is held by a claim this intent does not own",
            ));
        }
        let summary = parse_worker_claim(&raw);
        let uid = summary
            .uid
            .filter(|uid| !uid.is_empty())
            .ok_or_else(|| AdapterError::malformed("verifier claim has no UID"))?;
        Ok(Some(WorkerTaskHandle {
            claim_name: name,
            task_id: task.task_id.clone(),
            namespace: self.namespace.clone(),
            claim_uid: Some(uid),
            sandbox_name: summary.sandbox_name,
        }))
    }

    async fn worker_status(&self, claim_name: &str) -> AdapterResult<Option<WorkerClaimSummary>> {
        self.read_claim(claim_name, &mut None).await
    }

    async fn cancel_verifier(&self, handle: &WorkerTaskHandle) -> AdapterResult<()> {
        validate_k8s_dns_label(&handle.claim_name, "claim_name")?;
        let uid = handle
            .claim_uid
            .as_deref()
            .filter(|s| !s.is_empty())
            .ok_or_else(|| AdapterError::malformed("missing verifier claim UID"))?;
        if handle.namespace != self.namespace
            || handle.claim_name != format!("worker-{}", handle.task_id)
        {
            return Err(AdapterError::malformed(
                "unexpected verifier claim identity",
            ));
        }
        let path = format!(
            "{WORKER_CLAIM_API_GROUP}/namespaces/{}/sandboxclaims/{}",
            self.namespace, handle.claim_name
        );
        let options = json!({"apiVersion":"v1","kind":"DeleteOptions","preconditions":{"uid":uid}});
        match self.k8s_request(Method::DELETE, &path, Some(options)).await {
            Ok(_) => Ok(()),
            Err(err) if err.status_code() == Some(404) => Ok(()),
            Err(err) if err.status_code() == Some(409) => {
                // Never retry with a new UID. Retire the old handle only once
                // we confirm that the original object is gone.
                match self.worker_status(&handle.claim_name).await? {
                    None => Ok(()),
                    Some(current)
                        if current.name == handle.claim_name
                            && current
                                .uid
                                .as_deref()
                                .is_some_and(|id| !id.is_empty() && id != uid) =>
                    {
                        Ok(())
                    }
                    _ => Err(err),
                }
            }
            Err(err) => Err(err),
        }
    }

    async fn cancel_worker(&self, claim_name: &str) -> AdapterResult<()> {
        self.cancel_worker_claim(claim_name).await
    }
}

/// Optional HTTP snapshot poller for setups where a cluster manager service
/// exposes a pre-aggregated [`ClusterSnapshot`] JSON endpoint.
#[derive(Clone)]
pub struct HttpClusterCapacitySource {
    client: Client,
    url: String,
    token: Option<String>,
}

impl HttpClusterCapacitySource {
    pub fn new(
        url: impl Into<String>,
        token: Option<String>,
        timeout: Duration,
    ) -> AdapterResult<Self> {
        let url = url.into();
        validate_tls_or_loopback_url(&url, "cluster snapshot_url")?;
        let client = Client::builder()
            .redirect(redirect::Policy::none())
            .timeout(timeout)
            .user_agent("order-up")
            .build()
            .map_err(|e| AdapterError::unavailable(format!("build cluster HTTP client: {e}")))?;
        Ok(Self {
            client,
            url,
            token: token.filter(|t| !t.trim().is_empty()),
        })
    }
}

#[async_trait]
impl ClusterCapacitySource for HttpClusterCapacitySource {
    async fn snapshot(&self) -> AdapterResult<ClusterSnapshot> {
        let mut req = self.client.get(&self.url);
        if let Some(ref token) = self.token {
            req = req.header(AUTHORIZATION, format!("Bearer {token}"));
        }
        let resp = req.send().await.map_err(|e| {
            AdapterError::unavailable(format!("cluster snapshot request failed: {e}"))
        })?;
        let resp = check_k8s_status(resp, &self.url).await?;
        resp.json::<ClusterSnapshot>()
            .await
            .map_err(|e| AdapterError::malformed(format!("invalid cluster snapshot JSON: {e}")))
    }
}

async fn check_k8s_status(mut resp: Response, path: &str) -> AdapterResult<Response> {
    let status = resp.status();
    if status.is_success() {
        return Ok(resp);
    }
    let code = status.as_u16();
    let retry_after = resp
        .headers()
        .get("retry-after")
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.trim().parse::<u64>().ok())
        .map(Duration::from_secs);
    let mut body = Vec::new();
    while body.len() < MAX_ERROR_BODY_BYTES {
        match resp.chunk().await {
            Ok(Some(chunk)) => {
                let take = (MAX_ERROR_BODY_BYTES - body.len()).min(chunk.len());
                body.extend_from_slice(&chunk[..take]);
            }
            _ => break,
        }
    }
    let snippet = bounded_utf8_tail(&body, MAX_ERROR_BODY_BYTES);
    let msg = if snippet.is_empty() {
        format!("Kubernetes API {path} returned HTTP {code}")
    } else {
        format!("Kubernetes API {path} returned HTTP {code}: {snippet}")
    };
    match status {
        StatusCode::CONFLICT | StatusCode::UNPROCESSABLE_ENTITY => {
            Err(AdapterError::conflict(Some(code), msg))
        }
        StatusCode::TOO_MANY_REQUESTS | StatusCode::REQUEST_TIMEOUT => {
            Err(AdapterError::unavailable_status(code, retry_after, msg))
        }
        s if s.is_server_error() => Err(AdapterError::unavailable_status(code, retry_after, msg)),
        _ => Err(AdapterError::refused(Some(code), msg)),
    }
}

pub(crate) fn validate_k8s_dns_label(value: &str, field: &str) -> AdapterResult<()> {
    let ok = !value.is_empty()
        && value.len() <= 63
        && !value.starts_with('-')
        && !value.ends_with('-')
        && value
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-');
    if !ok {
        return Err(AdapterError::refused(
            None,
            format!("invalid Kubernetes {field} `{value}`"),
        ));
    }
    Ok(())
}

fn validate_tls_or_loopback_url(raw: &str, field: &str) -> AdapterResult<()> {
    let parsed = Url::parse(raw)
        .map_err(|e| AdapterError::refused(None, format!("invalid {field} URL: {e}")))?;
    if !parsed.username().is_empty() || parsed.password().is_some() {
        return Err(AdapterError::refused(
            None,
            format!("{field} URL must not contain embedded credentials"),
        ));
    }
    match parsed.scheme() {
        "https" => Ok(()),
        "http" => {
            let is_loopback = matches!(
                parsed.host_str(),
                Some("127.0.0.1" | "localhost" | "[::1]" | "::1")
            );
            if is_loopback {
                Ok(())
            } else {
                Err(AdapterError::refused(
                    None,
                    format!("{field} URL must use https:// for non-loopback hosts"),
                ))
            }
        }
        other => Err(AdapterError::refused(
            None,
            format!("{field} URL has unsupported scheme `{other}`"),
        )),
    }
}

fn validate_worker_task_id(task_id: &str) -> AdapterResult<()> {
    let ok = !task_id.is_empty()
        && task_id.len() <= 40
        && !task_id.starts_with('-')
        && !task_id.ends_with('-')
        && !task_id.starts_with("job-")
        && task_id
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-');
    if !ok {
        return Err(AdapterError::refused(
            None,
            format!(
                "worker task_id `{task_id}` must be 1-40 lowercase letters, digits, or hyphens (not `job-*` or ending with `-`)"
            ),
        ));
    }
    Ok(())
}

fn terminal_pod_phase(phase: Option<&str>) -> bool {
    matches!(phase, Some("Succeeded" | "Failed"))
}

fn holds_claude_account(pod: &Value) -> bool {
    live_pod(pod)
        && pod
            .pointer("/metadata/labels/buzz.voltage.cloud~1claude-account")
            .and_then(Value::as_str)
            .is_some_and(|id| !id.is_empty())
}

fn live_pod(pod: &Value) -> bool {
    !terminal_pod_phase(pod.pointer("/status/phase").and_then(Value::as_str))
}

/// Pure decoder correlating Kubernetes Sandboxes, SandboxClaims, Pods, and ResourceQuotas
/// into a [`ClusterSnapshot`].
pub fn build_cluster_snapshot(
    namespace: &str,
    collected_at: String,
    raw_sandboxes: &[Value],
    raw_claims: &[Value],
    raw_pods: &[Value],
    raw_quotas: &[Value],
    gate: Option<GateStatusSummary>,
) -> ClusterSnapshot {
    build_cluster_snapshot_with_metrics(
        namespace,
        collected_at,
        raw_sandboxes,
        raw_claims,
        raw_pods,
        raw_quotas,
        None,
        gate,
    )
}

fn sandbox_voltage_annotation<'a>(sb: &'a Value, suffix: &str) -> Option<&'a str> {
    sb.pointer("/metadata/annotations")?
        .get(format!("sandbox.voltage.cloud/{suffix}").as_str())
        .and_then(Value::as_str)
}

fn sandbox_annotation<'a>(sb: &'a Value, suffix: &str) -> Option<&'a str> {
    let annotations = sb.pointer("/metadata/annotations")?;
    annotations
        .get(format!("sandbox.voltage.cloud/{suffix}").as_str())
        .or_else(|| annotations.get(format!("buzz.block.xyz/{suffix}").as_str()))
        .and_then(Value::as_str)
}

/// Pure decoder correlating Kubernetes Sandboxes, SandboxClaims, Pods, ResourceQuotas,
/// and optional `metrics.k8s.io/v1beta1` PodMetrics into a [`ClusterSnapshot`].
#[allow(clippy::too_many_arguments)]
pub fn build_cluster_snapshot_with_metrics(
    namespace: &str,
    collected_at: String,
    raw_sandboxes: &[Value],
    raw_claims: &[Value],
    raw_pods: &[Value],
    raw_quotas: &[Value],
    raw_pod_metrics: Option<&[Value]>,
    gate: Option<GateStatusSummary>,
) -> ClusterSnapshot {
    let (pod_usage_by_name, pod_metrics) = match raw_pod_metrics {
        Some(items) => parse_pod_metrics(items),
        None => (BTreeMap::new(), None),
    };
    let mut pods_by_owner: BTreeMap<&str, &Value> = BTreeMap::new();
    let mut pods_by_uid: BTreeMap<&str, &Value> = BTreeMap::new();
    let mut placed: BTreeSet<&str> = BTreeSet::new();
    let mut claim_sandboxes: BTreeMap<&str, &str> = BTreeMap::new();
    let mut warnings = Vec::new();
    let mut pending_pods = Vec::new();

    for pod in raw_pods {
        let pod_name = pod
            .pointer("/metadata/name")
            .and_then(Value::as_str)
            .unwrap_or_default();
        if pod.pointer("/status/phase").and_then(Value::as_str) == Some("Pending")
            && pod.pointer("/metadata/deletionTimestamp").is_none()
        {
            let unschedulable = pod
                .pointer("/status/conditions")
                .and_then(Value::as_array)
                .is_some_and(|conds| {
                    conds.iter().any(|c| {
                        c.get("type").and_then(Value::as_str) == Some("PodScheduled")
                            && c.get("status").and_then(Value::as_str) == Some("False")
                            && c.get("reason").and_then(Value::as_str) == Some("Unschedulable")
                    })
                });
            let owner_sandbox = pod
                .pointer("/metadata/ownerReferences")
                .and_then(Value::as_array)
                .and_then(|owners| {
                    owners
                        .iter()
                        .find(|o| o.get("kind").and_then(Value::as_str) == Some("Sandbox"))
                })
                .and_then(|o| o.get("name").and_then(Value::as_str))
                .map(ToOwned::to_owned);
            pending_pods.push(PendingPodSummary {
                name: pod_name.to_owned(),
                owner_sandbox,
                created_at: pod
                    .pointer("/metadata/creationTimestamp")
                    .and_then(Value::as_str)
                    .map(ToOwned::to_owned),
                unschedulable,
            });
        }
        if let Some(uid) = pod.pointer("/metadata/uid").and_then(Value::as_str) {
            pods_by_uid.insert(uid, pod);
        }
        if let Some(owners) = pod
            .pointer("/metadata/ownerReferences")
            .and_then(Value::as_array)
        {
            let pod_deleting = pod.pointer("/metadata/deletionTimestamp").is_some();
            for owner in owners {
                if owner.get("kind").and_then(Value::as_str) == Some("Sandbox") {
                    if let Some(name) = owner.get("name").and_then(Value::as_str) {
                        if live_pod(pod) {
                            placed.insert(name);
                        }
                        let replace = match pods_by_owner.get(name) {
                            None => true,
                            Some(existing) => {
                                let existing_deleting =
                                    existing.pointer("/metadata/deletionTimestamp").is_some();
                                (live_pod(pod), !pod_deleting)
                                    > (live_pod(existing), !existing_deleting)
                            }
                        };
                        if replace {
                            pods_by_owner.insert(name, pod);
                        }
                    }
                }
            }
        }
        // Surface critical container warnings (OOMKilled, ImagePullBackOff, CrashLoopBackOff).
        if let Some(statuses) = pod
            .pointer("/status/containerStatuses")
            .and_then(Value::as_array)
        {
            for cs in statuses {
                if let Some(reason) = cs.pointer("/state/waiting/reason").and_then(Value::as_str) {
                    if matches!(
                        reason,
                        "ImagePullBackOff"
                            | "ErrImagePull"
                            | "CrashLoopBackOff"
                            | "CreateContainerConfigError"
                            | "InvalidImageName"
                    ) {
                        warnings.push(format!("pod/{pod_name}: {reason}"));
                    }
                }
                if cs
                    .pointer("/lastState/terminated/reason")
                    .and_then(Value::as_str)
                    == Some("OOMKilled")
                    || cs
                        .pointer("/state/terminated/reason")
                        .and_then(Value::as_str)
                        == Some("OOMKilled")
                {
                    warnings.push(format!("pod/{pod_name}: OOMKilled"));
                }
            }
        }
    }

    let mut sandboxes = Vec::with_capacity(raw_sandboxes.len());
    for sb in raw_sandboxes {
        let name = sb
            .pointer("/metadata/name")
            .and_then(Value::as_str)
            .unwrap_or_default();
        if name.is_empty() {
            continue;
        }
        let initial_uid = sandbox_annotation(sb, "initial-pod-uid");
        if initial_uid
            .and_then(|uid| pods_by_uid.get(uid))
            .is_some_and(|pod| live_pod(pod))
        {
            placed.insert(name);
        }
        // A Sandbox can become visible before the claim's status is updated.
        let mut owner_claim = None;
        if let Some(owners) = sb
            .pointer("/metadata/ownerReferences")
            .and_then(Value::as_array)
        {
            for owner in owners {
                if owner.get("kind").and_then(Value::as_str) == Some("SandboxClaim") {
                    if let Some(claim) = owner.get("name").and_then(Value::as_str) {
                        owner_claim = Some(claim.to_owned());
                        claim_sandboxes.insert(claim, name);
                    }
                }
            }
        }
        let pod = pods_by_owner
            .get(name)
            .copied()
            .or_else(|| initial_uid.and_then(|u| pods_by_uid.get(u).copied()));

        let agent_cs = pod.and_then(|p| {
            p.pointer("/status/containerStatuses")
                .and_then(Value::as_array)
                .and_then(|arr| {
                    arr.iter().find(|c| {
                        c.get("name").and_then(Value::as_str) == Some(AGENT_CONTAINER_NAME)
                    })
                })
        });
        let agent_started = pod.map(|_| {
            agent_cs.is_some_and(|cs| {
                cs.pointer("/state/running").is_some()
                    || cs["started"] == true
                    || [
                        "/state/terminated/startedAt",
                        "/lastState/terminated/startedAt",
                    ]
                    .iter()
                    .any(|path| {
                        cs.pointer(path)
                            .and_then(Value::as_str)
                            .is_some_and(|s| !s.is_empty() && !s.starts_with("0001-"))
                    })
            })
        });
        let (pod_name, pod_phase, container_state, waiting_reason, node_name) = if let Some(p) = pod
        {
            let pname = p
                .pointer("/metadata/name")
                .and_then(Value::as_str)
                .map(ToOwned::to_owned);
            let phase = p
                .pointer("/status/phase")
                .and_then(Value::as_str)
                .map(ToOwned::to_owned);
            let node = p
                .pointer("/spec/nodeName")
                .and_then(Value::as_str)
                .map(ToOwned::to_owned);
            let (cstate, wreason) = match agent_cs.and_then(|c| c.get("state")) {
                Some(st) if st.get("running").is_some() => (Some("running".to_owned()), None),
                Some(st) if st.get("terminated").is_some() => {
                    let exit = st.pointer("/terminated/exitCode").and_then(Value::as_i64);
                    let reason = st
                        .pointer("/terminated/reason")
                        .and_then(Value::as_str)
                        .map(ToOwned::to_owned)
                        .or_else(|| exit.filter(|&c| c != 0).map(|c| format!("exit_{c}")));
                    (Some("terminated".to_owned()), reason)
                }
                Some(st)
                    if st.get("waiting").is_some()
                        && st.pointer("/waiting/reason").and_then(Value::as_str)
                            != Some("PodInitializing") =>
                {
                    (
                        Some("waiting".to_owned()),
                        st.pointer("/waiting/reason")
                            .and_then(Value::as_str)
                            .map(ToOwned::to_owned),
                    )
                }
                _ => {
                    // Check init containers (including the native `tools` sidecar) for fatal startup states.
                    let init_fatal = p
                        .pointer("/status/initContainerStatuses")
                        .and_then(Value::as_array)
                        .and_then(|arr| {
                            arr.iter().find_map(|c| {
                                let st = c.get("state")?;
                                // Pending init containers, including native sidecars, may restart.
                                let exhausted = phase.as_deref() == Some("Failed")
                                    || c.get("restartCount").and_then(Value::as_u64).unwrap_or(0)
                                        >= 3;
                                if let Some(reason) =
                                    st.pointer("/waiting/reason").and_then(Value::as_str)
                                {
                                    if (reason == "CrashLoopBackOff" && exhausted)
                                        || matches!(
                                            reason,
                                            "ImagePullBackOff"
                                                | "ErrImagePull"
                                                | "CreateContainerConfigError"
                                                | "CreateContainerError"
                                                | "InvalidImageName"
                                        )
                                    {
                                        return Some((
                                            Some("waiting".to_owned()),
                                            Some(reason.to_owned()),
                                        ));
                                    }
                                }
                                if let Some(code) =
                                    st.pointer("/terminated/exitCode").and_then(Value::as_i64)
                                {
                                    if code != 0 && exhausted {
                                        let reason = st
                                            .pointer("/terminated/reason")
                                            .and_then(Value::as_str)
                                            .map(ToOwned::to_owned)
                                            .unwrap_or_else(|| format!("init_exit_{code}"));
                                        return Some((Some("terminated".to_owned()), Some(reason)));
                                    }
                                }
                                None
                            })
                        });
                    if let Some(pair) = init_fatal {
                        pair
                    } else {
                        let unscheduled_reason = p
                            .pointer("/status/conditions")
                            .and_then(Value::as_array)
                            .and_then(|conds| {
                                conds.iter().find(|c| {
                                    c.get("type").and_then(Value::as_str) == Some("PodScheduled")
                                        && c.get("status").and_then(Value::as_str) == Some("False")
                                })
                            })
                            .and_then(|c| c.get("reason").and_then(Value::as_str))
                            .map(ToOwned::to_owned);
                        if unscheduled_reason.is_some() {
                            (Some("waiting".to_owned()), unscheduled_reason)
                        } else {
                            (None, None)
                        }
                    }
                }
            };
            (pname, phase, cstate, wreason, node)
        } else {
            (None, None, None, None, None)
        };

        let checkpoint_source = sandbox_annotation(sb, "checkpoint-source");
        if checkpoint_source == Some("quarantine") {
            warnings.push(format!("sandbox/{name}: checkpoint quarantined"));
        }

        let (cpu_millicores, memory_bytes) = pod_name
            .as_deref()
            .and_then(|name| pod_usage_by_name.get(name).copied())
            .map_or((None, None), |(cpu, mem)| (Some(cpu), Some(mem)));

        let ended_reason = sandbox_annotation(sb, "ended-reason").map(ToOwned::to_owned);
        let job_session_id =
            sandbox_voltage_annotation(sb, "job-session-id").filter(|id| is_valid_identifier(id));
        let failed_or_lost = ended_reason.as_deref() != Some("completed")
            && pod_phase.as_deref() != Some("Succeeded")
            && (matches!(
                ended_reason.as_deref(),
                Some("failed" | "binding-failed" | "lost")
            ) || matches!(pod_phase.as_deref(), Some("Failed" | "Unknown"))
                || (container_state.as_deref() == Some("terminated")
                    && waiting_reason.as_deref() != Some("Completed"))
                || (container_state.as_deref() == Some("waiting")
                    && matches!(
                        waiting_reason.as_deref(),
                        Some(
                            "CrashLoopBackOff"
                                | "ImagePullBackOff"
                                | "ErrImagePull"
                                | "CreateContainerConfigError"
                                | "CreateContainerError"
                                | "InvalidImageName"
                        )
                    )));
        let failure_diagnostics = if job_session_id.is_some() && failed_or_lost {
            sandbox_voltage_annotation(sb, "failure-diagnostics").and_then(|raw| {
                FailureDiagnostics::parse_bound(
                    raw,
                    sandbox_voltage_annotation(sb, "generation"),
                    sandbox_voltage_annotation(sb, "initial-pod-uid"),
                )
            })
        } else {
            None
        };

        sandboxes.push(SandboxSummary {
            name: name.to_owned(),
            session_id: sandbox_annotation(sb, "job-session-id")
                .or_else(|| sandbox_annotation(sb, "session-id"))
                .map(ToOwned::to_owned),
            channel_id: sandbox_annotation(sb, "channel-id").map(ToOwned::to_owned),
            thread_root: sandbox_annotation(sb, "thread-root").map(ToOwned::to_owned),
            agent_pubkey: sandbox_annotation(sb, "agent-pubkey-full").map(ToOwned::to_owned),
            operating_mode: sb
                .pointer("/spec/operatingMode")
                .and_then(Value::as_str)
                .map(ToOwned::to_owned),
            lifecycle: sandbox_annotation(sb, "lifecycle").map(ToOwned::to_owned),
            ended_reason,
            failure_diagnostics,
            checkpoint: sandbox_annotation(sb, "checkpoint").map(ToOwned::to_owned),
            checkpoint_source: checkpoint_source.map(ToOwned::to_owned),
            pod_name,
            pod_phase,
            agent_started,
            container_state,
            waiting_reason,
            node_name,
            owner_claim,
            cpu_millicores,
            memory_bytes,
            created_at: sb
                .pointer("/metadata/creationTimestamp")
                .and_then(Value::as_str)
                .map(ToOwned::to_owned),
            deleting: sb.pointer("/metadata/deletionTimestamp").is_some(),
        });
    }

    let worker_claims: Vec<WorkerClaimSummary> = raw_claims
        .iter()
        .map(parse_worker_claim)
        .filter(|w| !w.name.is_empty())
        .collect();

    let (mut quotas, has_pods_quota) = parse_resource_quotas(raw_quotas);
    if quotas.sandboxes_used == 0 {
        quotas.sandboxes_used = sandboxes.iter().filter(|s| s.is_active()).count() as u64;
    }
    if quotas.worker_claims_used == 0 {
        quotas.worker_claims_used = worker_claims.iter().filter(|w| !w.deleting).count() as u64;
    }
    let observed_pods = raw_pods.iter().filter(|p| live_pod(p)).count() as u64;
    // A session retires its reservation as soon as it is observed. Retain its
    // demand here until a pod takes over, including across claim status lag.
    let mut expected: BTreeSet<&str> = sandboxes
        .iter()
        .filter(|s| s.is_active() && !s.deleting)
        .map(|s| s.name.as_str())
        .collect();
    let mut unbound = 0u64;
    for claim in worker_claims
        .iter()
        .filter(|w| !w.deleting && w.ready.as_deref() != Some("True"))
    {
        if let Some(name) = claim
            .sandbox_name
            .as_deref()
            .or_else(|| claim_sandboxes.get(claim.name.as_str()).copied())
        {
            expected.insert(name);
        } else {
            unbound += 1;
        }
    }
    expected.retain(|name| !placed.contains(*name));
    quotas.pod_demand = Some(observed_pods + expected.len() as u64 + unbound);
    if !has_pods_quota {
        quotas.pods_used = observed_pods;
    }

    ClusterSnapshot {
        namespace: namespace.to_owned(),
        collected_at,
        quotas,
        sandboxes,
        worker_claims,
        gate,
        pod_metrics,
        warnings,
        pending_pods,
    }
}

/// Decode `metrics.k8s.io/v1beta1` `PodMetricsList.items` into per-pod
/// `(cpu_millicores, memory_bytes)` totals plus a namespace rollup.
fn parse_pod_metrics(
    raw_items: &[Value],
) -> (BTreeMap<&str, (u64, u64)>, Option<NamespacePodMetrics>) {
    let mut per_pod = BTreeMap::new();
    let mut total_cpu = 0u64;
    let mut total_mem = 0u64;
    for item in raw_items {
        let Some(pod_name) = item
            .pointer("/metadata/name")
            .and_then(Value::as_str)
            .filter(|name| !name.is_empty())
        else {
            continue;
        };
        let Some(containers) = item.get("containers").and_then(Value::as_array) else {
            continue;
        };
        let mut pod_cpu = 0u64;
        let mut pod_mem = 0u64;
        let mut measured = false;
        for c in containers {
            if let Some(cpu) = c
                .pointer("/usage/cpu")
                .and_then(Value::as_str)
                .and_then(parse_k8s_cpu_millicores)
            {
                pod_cpu = pod_cpu.saturating_add(cpu);
                measured = true;
            }
            if let Some(mem) = c
                .pointer("/usage/memory")
                .and_then(Value::as_str)
                .and_then(parse_k8s_quantity_int)
            {
                pod_mem = pod_mem.saturating_add(mem);
                measured = true;
            }
        }
        if measured {
            per_pod.insert(pod_name, (pod_cpu, pod_mem));
        }
    }
    for (pod_cpu, pod_mem) in per_pod.values() {
        total_cpu = total_cpu.saturating_add(*pod_cpu);
        total_mem = total_mem.saturating_add(*pod_mem);
    }
    let rollup = NamespacePodMetrics {
        pods_measured: per_pod.len() as u64,
        cpu_used_millicores: total_cpu,
        memory_used_bytes: total_mem,
    };
    (per_pod, Some(rollup))
}

fn parse_worker_claim(claim: &Value) -> WorkerClaimSummary {
    let ready_cond = claim
        .pointer("/status/conditions")
        .and_then(Value::as_array)
        .and_then(|arr| {
            arr.iter()
                .find(|c| c.get("type").and_then(Value::as_str) == Some("Ready"))
        });
    WorkerClaimSummary {
        uid: claim["metadata"]["uid"].as_str().map(str::to_owned),
        name: claim
            .pointer("/metadata/name")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_owned(),
        task: claim
            .pointer("/metadata/labels")
            .and_then(|l| l.get(WORKER_TASK_LABEL))
            .and_then(Value::as_str)
            .map(ToOwned::to_owned),
        pool: claim
            .pointer("/spec/warmPoolRef/name")
            .and_then(Value::as_str)
            .map(ToOwned::to_owned),
        sandbox_name: claim
            .pointer("/status/sandbox/name")
            .and_then(Value::as_str)
            .map(ToOwned::to_owned),
        ready: ready_cond
            .and_then(|c| c.get("status"))
            .and_then(Value::as_str)
            .map(ToOwned::to_owned),
        reason: ready_cond
            .and_then(|c| c.get("reason"))
            .and_then(Value::as_str)
            .map(ToOwned::to_owned),
        shutdown_time: claim
            .pointer("/spec/lifecycle/shutdownTime")
            .and_then(Value::as_str)
            .map(ToOwned::to_owned),
        created_at: claim
            .pointer("/metadata/creationTimestamp")
            .and_then(Value::as_str)
            .map(ToOwned::to_owned),
        order_up_managed: claim
            .pointer("/metadata/labels")
            .and_then(|l| l.get(CREATE_MARKER_LABEL))
            .and_then(Value::as_str)
            .is_some_and(|v| !v.is_empty()),
        deleting: claim.pointer("/metadata/deletionTimestamp").is_some(),
    }
}

fn parse_resource_quotas(raw_quotas: &[Value]) -> (ClusterQuotaSummary, bool) {
    // Each dimension reads the first key the quota sets in `hard` (else `used`), and
    // then reads `hard` and `used` with that same key so the pair stays consistent.
    const DIM_KEYS: &[(&str, &[&str])] = &[
        (DIM_SANDBOXES, &["count/sandboxes.agents.x-k8s.io"]),
        (
            DIM_SANDBOXCLAIMS,
            &["count/sandboxclaims.extensions.agents.x-k8s.io"],
        ),
        (DIM_PODS, &["pods", "count/pods"]),
        (DIM_CPU, &["requests.cpu", "cpu", "limits.cpu"]),
        (DIM_MEMORY, &["requests.memory", "memory", "limits.memory"]),
    ];
    let mut entries = Vec::with_capacity(raw_quotas.len());
    for (index, rq) in raw_quotas.iter().enumerate() {
        let hard = rq.pointer("/status/hard").and_then(Value::as_object);
        let used = rq.pointer("/status/used").and_then(Value::as_object);
        let scoped = rq
            .pointer("/spec/scopes")
            .and_then(Value::as_array)
            .is_some_and(|s| !s.is_empty())
            || rq
                .pointer("/spec/scopeSelector")
                .is_some_and(|s| !s.is_null());
        let mut entry = ResourceQuotaEntry {
            name: rq
                .pointer("/metadata/name")
                .and_then(Value::as_str)
                .map(ToOwned::to_owned)
                .unwrap_or_else(|| format!("quota-{index}")),
            scoped,
            ..Default::default()
        };
        for (dim, keys) in DIM_KEYS {
            let has = |map: Option<&serde_json::Map<String, Value>>, key: &&str| {
                map.is_some_and(|m| m.contains_key(*key))
            };
            let Some(key) = keys
                .iter()
                .find(|k| has(hard, k))
                .or_else(|| keys.iter().find(|k| has(used, k)))
            else {
                continue;
            };
            let read = |map: Option<&serde_json::Map<String, Value>>| {
                let raw = map?.get(*key)?.as_str()?;
                if *dim == DIM_CPU {
                    parse_k8s_cpu_millicores(raw)
                } else {
                    parse_k8s_quantity_int(raw)
                }
            };
            if let Some(h) = read(hard) {
                entry.hard.insert((*dim).to_owned(), h);
            }
            if let Some(u) = read(used) {
                entry.used.insert((*dim).to_owned(), u);
            }
        }
        entries.push(entry);
    }

    // Display rollup: the quota with the least headroom per dimension, never a
    // `min(hard)` from one quota beside a `max(used)` from another.
    let binding = |dim: &str| -> (Option<u64>, Option<u64>) {
        let tightest = entries
            .iter()
            .filter_map(|e| {
                let hard = *e.hard.get(dim)?;
                let used = e.used.get(dim).copied().unwrap_or(0);
                Some((hard.saturating_sub(used), hard, used))
            })
            .min_by_key(|(headroom, _, _)| *headroom);
        match tightest {
            Some((_, hard, used)) => (Some(hard), Some(used)),
            None => (
                None,
                entries
                    .iter()
                    .filter_map(|e| e.used.get(dim))
                    .max()
                    .copied(),
            ),
        }
    };
    let (sandboxes_hard, sandboxes_used) = binding(DIM_SANDBOXES);
    let (worker_claims_hard, worker_claims_used) = binding(DIM_SANDBOXCLAIMS);
    let (pods_hard, pods_used) = binding(DIM_PODS);
    let (memory_hard_bytes, memory_used_bytes) = binding(DIM_MEMORY);
    let (cpu_hard_millicores, cpu_used_millicores) = binding(DIM_CPU);
    let has_pods_quota = pods_hard.is_some() || pods_used.is_some();
    let summary = ClusterQuotaSummary {
        sandboxes_used: sandboxes_used.unwrap_or(0),
        sandboxes_hard,
        worker_claims_used: worker_claims_used.unwrap_or(0),
        worker_claims_hard,
        pods_used: pods_used.unwrap_or(0),
        pod_demand: None,
        pods_hard,
        memory_used_bytes,
        memory_hard_bytes,
        cpu_used_millicores,
        cpu_hard_millicores,
        entries,
    };
    (summary, has_pods_quota)
}

/// Thresholds for turning a [`ClusterSnapshot`] into a [`CapacityView`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClusterCapacityPolicy {
    /// A snapshot older than this is `Stale` and admits nothing.
    pub max_age_secs: u64,
    /// Claims or pods still provisioning after this long block further admission.
    pub provisioning_grace_secs: u64,
    /// What one admitted unit is assumed to request when reserving capacity.
    pub unit_shape: CapacityShape,
}

impl Default for ClusterCapacityPolicy {
    fn default() -> Self {
        Self {
            max_age_secs: 120,
            provisioning_grace_secs: 300,
            unit_shape: CapacityShape {
                cpu_millis: 0,
                mem_mib: 0,
                pods: 1,
                ephemeral_mib: None,
            },
        }
    }
}

fn unix_secs(raw: &str) -> Option<i64> {
    OffsetDateTime::parse(raw, &Rfc3339)
        .ok()
        .map(OffsetDateTime::unix_timestamp)
}

fn quota_entries_from_summary(q: &ClusterQuotaSummary) -> Cow<'_, [ResourceQuotaEntry]> {
    if !q.entries.is_empty() {
        return Cow::Borrowed(&q.entries);
    }
    // Pre-aggregated snapshots (HTTP sources) only carry the flat rollup.
    let mut entry = ResourceQuotaEntry {
        name: "namespace".to_owned(),
        ..Default::default()
    };
    let mut put = |dim: &str, hard: Option<u64>, used: Option<u64>| {
        if let Some(h) = hard {
            entry.hard.insert(dim.to_owned(), h);
            entry.used.insert(dim.to_owned(), used.unwrap_or(0));
        }
    };
    put(DIM_SANDBOXES, q.sandboxes_hard, Some(q.sandboxes_used));
    put(
        DIM_SANDBOXCLAIMS,
        q.worker_claims_hard,
        Some(q.worker_claims_used),
    );
    put(DIM_PODS, q.pods_hard, Some(q.pods_used));
    put(DIM_CPU, q.cpu_hard_millicores, q.cpu_used_millicores);
    put(DIM_MEMORY, q.memory_hard_bytes, q.memory_used_bytes);
    if entry.hard.is_empty() {
        Cow::Borrowed(&[])
    } else {
        Cow::Owned(vec![entry])
    }
}

/// Apply pending demand only to namespace-wide quotas before selecting the
/// tightest quota. The ledger accounts for the candidate's own scope separately.
pub fn classify_shadow_capacity(
    snapshot: &ClusterSnapshot,
    scope: CapacityScope,
    other: CapacityUsage,
    now: i64,
) -> CapacityView {
    let mut entries = quota_entries_from_summary(&snapshot.quotas).into_owned();
    for quota in entries.iter_mut().filter(|q| !q.scoped) {
        for (dim, observed, reserved) in [
            (
                DIM_PODS,
                snapshot.quotas.pod_demand.unwrap_or_default(),
                u64::from(other.pods),
            ),
            (DIM_CPU, 0, other.cpu_millis),
            (DIM_MEMORY, 0, other.mem_mib.saturating_mul(1024 * 1024)),
        ] {
            if quota.hard.contains_key(dim) {
                let used = quota.used.entry(dim.to_owned()).or_default();
                *used = (*used).max(observed).saturating_add(reserved);
            }
        }
    }
    classify_observation(
        snapshot,
        &ClusterCapacityPolicy::default(),
        scope,
        now,
        &entries,
    )
}

/// Classify a cluster observation into the shared [`CapacityView`] for `scope`.
///
/// Fails closed: a snapshot error is `Unknown`, an old snapshot is `Stale`, and a
/// zero quota is `Zero`. Every `ResourceQuota` is checked on its own, so primary
/// Sandboxes and worker/verifier claims are accounted independently while
/// namespace-wide pod, CPU, and memory quotas bound both. Never reads host sizing.
pub fn classify_cluster_capacity(
    snapshot: Result<&ClusterSnapshot, &str>,
    policy: &ClusterCapacityPolicy,
    scope: CapacityScope,
    now: i64,
) -> CapacityView {
    let backend = CapacityBackend::KubernetesClaims;
    let snap = match snapshot {
        Ok(snap) => snap,
        Err(reason) => return CapacityView::unknown(backend, "kubernetes", scope, now, reason),
    };
    classify_observation(
        snap,
        policy,
        scope,
        now,
        &quota_entries_from_summary(&snap.quotas),
    )
}

fn classify_observation(
    snap: &ClusterSnapshot,
    policy: &ClusterCapacityPolicy,
    scope: CapacityScope,
    now: i64,
    entries: &[ResourceQuotaEntry],
) -> CapacityView {
    let backend = CapacityBackend::KubernetesClaims;
    let source = snap.namespace.clone();
    let count_dim = match scope {
        CapacityScope::Coding => DIM_SANDBOXES,
        CapacityScope::Verification | CapacityScope::Landing => DIM_SANDBOXCLAIMS,
        CapacityScope::Provider => {
            return CapacityView::unknown(
                backend,
                source,
                scope,
                now,
                "Kubernetes does not measure provider capacity",
            )
        }
    };
    let Some(observed_at) = unix_secs(&snap.collected_at) else {
        return CapacityView::unknown(
            backend,
            source,
            scope,
            now,
            format!("unreadable snapshot time `{}`", snap.collected_at),
        );
    };

    // Work in this scope: what is active, and what is still provisioning (with age).
    let age = |created: Option<&str>| {
        created
            .and_then(unix_secs)
            .map_or(0, |t| now.saturating_sub(t).max(0).unsigned_abs())
    };
    let (active, provisioning_ages, scope_sandboxes): (u64, Vec<u64>, Vec<&str>) = match scope {
        CapacityScope::Coding => {
            let live: Vec<&SandboxSummary> = snap
                .sandboxes
                .iter()
                .filter(|s| s.is_active() && !s.deleting)
                .collect();
            let ages = live
                .iter()
                .filter(|s| s.pod_phase.is_none() || s.pod_phase.as_deref() == Some("Pending"))
                .map(|s| age(s.created_at.as_deref()))
                .collect();
            let names = live.iter().map(|s| s.name.as_str()).collect();
            (snap.active_sandboxes(), ages, names)
        }
        _ => {
            let live: Vec<&WorkerClaimSummary> =
                snap.worker_claims.iter().filter(|w| !w.deleting).collect();
            let ages = live
                .iter()
                .filter(|w| w.ready.as_deref() != Some("True"))
                .map(|w| age(w.created_at.as_deref()))
                .collect();
            let names = live
                .iter()
                .filter_map(|w| w.sandbox_name.as_deref())
                .collect();
            (snap.active_worker_claims(), ages, names)
        }
    };
    let pending = provisioning_ages.len() as u64;
    // Unschedulable pods of this scope's Sandboxes, or of no known Sandbox (the
    // namespace itself cannot place work), mean more admissions cannot start.
    let known_sandbox = |name: &str| {
        snap.sandboxes.iter().any(|s| s.name == name)
            || snap
                .worker_claims
                .iter()
                .any(|w| w.sandbox_name.as_deref() == Some(name))
    };
    let unschedulable_ages: Vec<u64> = snap
        .pending_pods
        .iter()
        .filter(|p| p.unschedulable)
        .filter(|p| match p.owner_sandbox.as_deref() {
            Some(owner) => scope_sandboxes.contains(&owner) || !known_sandbox(owner),
            None => true,
        })
        .map(|p| age(p.created_at.as_deref()))
        .collect();

    // Per-quota limits: the binding (least headroom) quota per dimension.
    let mut zero = false;
    let mut exhausted: Option<CapacityVerdict> = None;
    let mut binding: BTreeMap<&str, (u64, u64)> = BTreeMap::new();
    for entry in entries.iter().filter(|e| e.applies_to(count_dim)) {
        for dim in [count_dim, DIM_PODS, DIM_CPU, DIM_MEMORY] {
            let Some(&hard) = entry.hard.get(dim) else {
                continue;
            };
            let mut used = entry.used.get(dim).copied().unwrap_or(0);
            if dim == count_dim {
                used = used.max(active);
            }
            if hard == 0 {
                zero = true;
            } else if used >= hard && exhausted.is_none() {
                exhausted = Some(CapacityVerdict::QuotaExhausted {
                    quota: entry.name.clone(),
                    dim: dim.to_owned(),
                });
            }
            let tighter = binding
                .get(dim)
                .is_none_or(|(h, u)| hard.saturating_sub(used) < h.saturating_sub(*u));
            if tighter {
                binding.insert(dim, (hard, used));
            }
        }
    }
    let to_u32 = |v: u64| u32::try_from(v).unwrap_or(u32::MAX);
    const MIB: u64 = 1024 * 1024;
    let count_used = binding
        .get(count_dim)
        .map_or(active, |(_, u)| *u)
        .max(active);
    let limits = CapacityLimits {
        concurrent: binding.get(count_dim).map(|(h, _)| to_u32(*h)),
        cpu_millis: binding.get(DIM_CPU).map(|(h, _)| *h),
        mem_mib: binding.get(DIM_MEMORY).map(|(h, _)| *h / MIB),
        pods: binding.get(DIM_PODS).map(|(h, _)| to_u32(*h)),
    };
    let usage = CapacityUsage {
        running: to_u32(count_used.saturating_sub(pending)),
        pending: to_u32(pending),
        reserved: 0,
        cpu_millis: binding.get(DIM_CPU).map_or(0, |(_, u)| *u),
        mem_mib: binding.get(DIM_MEMORY).map_or(0, |(_, u)| u.div_ceil(MIB)),
        pods: binding.get(DIM_PODS).map_or(0, |(_, u)| to_u32(*u)),
    };

    let oldest_provisioning = provisioning_ages.iter().copied().max().unwrap_or(0);
    let gate_full = matches!(scope, CapacityScope::Verification | CapacityScope::Landing)
        && snap
            .gate
            .as_ref()
            .is_some_and(|g| g.total_slots > 0 && g.active_slots >= g.total_slots);
    let verdict = if zero {
        CapacityVerdict::Zero
    } else if let Some(exhausted) = exhausted {
        exhausted
    } else if !unschedulable_ages.is_empty() {
        CapacityVerdict::Provisioning {
            oldest_age_secs: unschedulable_ages.iter().copied().max().unwrap_or(0),
        }
    } else if oldest_provisioning > policy.provisioning_grace_secs {
        CapacityVerdict::Provisioning {
            oldest_age_secs: oldest_provisioning,
        }
    } else if gate_full {
        CapacityVerdict::Saturated {
            dim: "gate".to_owned(),
        }
    } else {
        CapacityVerdict::Available
    };
    let mut view = CapacityView {
        backend,
        source,
        scope,
        observed_at,
        limits,
        usage,
        verdict,
        fresh_after_secs: policy.max_age_secs,
    };
    view.verdict = view.effective_verdict(now);
    view
}

/// Parse Kubernetes integer/byte quantities (`10`, `512Mi`, `32Gi`, `1000k`, `2G`).
pub fn parse_k8s_quantity_int(raw: &str) -> Option<u64> {
    let s = raw.trim();
    if s.is_empty() {
        return None;
    }
    let suffixes: &[(&str, u64)] = &[
        ("Ki", 1024),
        ("Mi", 1024_u64.pow(2)),
        ("Gi", 1024_u64.pow(3)),
        ("Ti", 1024_u64.pow(4)),
        ("K", 1_000),
        ("k", 1_000),
        ("M", 1_000_000),
        ("G", 1_000_000_000),
        ("T", 1_000_000_000_000),
    ];
    for (suf, mult) in suffixes {
        if let Some(num) = s.strip_suffix(suf) {
            let val: f64 = num.trim().parse().ok()?;
            if val < 0.0 || !val.is_finite() {
                return None;
            }
            return Some((val * (*mult as f64)) as u64);
        }
    }
    s.parse::<u64>().ok()
}

/// Parse Kubernetes CPU quantities into millicores
/// (`250m` -> 250, `4` -> 4000, `1.5` -> 1500, `250000000n` -> 250, `125000u` -> 125).
pub fn parse_k8s_cpu_millicores(raw: &str) -> Option<u64> {
    let s = raw.trim();
    if let Some(nano) = s.strip_suffix('n') {
        let v = nano.trim().parse::<u64>().ok()?;
        return Some(v.saturating_add(500_000) / 1_000_000);
    }
    if let Some(micro) = s.strip_suffix('u') {
        let v = micro.trim().parse::<u64>().ok()?;
        return Some(v.saturating_add(500) / 1_000);
    }
    if let Some(milli) = s.strip_suffix('m') {
        return milli.trim().parse::<u64>().ok();
    }
    let cores: f64 = s.parse().ok()?;
    if cores < 0.0 || !cores.is_finite() {
        return None;
    }
    Some((cores * 1000.0).round() as u64)
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::http::HeaderMap as AxumHeaderMap;
    use axum::routing::{delete, get};
    use axum::{Json, Router};
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::Arc;
    use tokio::net::TcpListener;

    async fn spawn_mock_k8s(router: Router) -> String {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            axum::serve(listener, router).await.unwrap();
        });
        format!("http://{addr}")
    }

    #[tokio::test]
    async fn k8s_cluster_client_observes_sandboxes_quotas_gate_and_manages_workers() {
        let stopped_sb = Arc::new(AtomicBool::new(false));
        let stopped_sb_route = stopped_sb.clone();
        let deleted_claim = Arc::new(AtomicBool::new(false));
        let deleted_claim_route = deleted_claim.clone();

        let app = Router::new()
            .route(
                "/apis/agents.x-k8s.io/v1beta1/namespaces/buzz-agent-staging/sandboxes",
                get(|headers: AxumHeaderMap| async move {
                    assert_eq!(
                        headers.get("authorization").and_then(|v| v.to_str().ok()),
                        Some("Bearer sa-token-1")
                    );
                    Json(json!({
                        "items": [{
                            "metadata": {
                                "name": "sb-tyr-1",
                                "creationTimestamp": "2026-12-12T10:00:00Z",
                                "annotations": {
                                    "buzz.block.xyz/session-id": "sess-1",
                                    "buzz.block.xyz/channel-id": "00000000-0000-4000-8000-000000000001",
                                    "buzz.block.xyz/agent-pubkey-full": "a".repeat(64)
                                }
                            }
                        }]
                    }))
                }),
            )
            .route(
                "/apis/agents.x-k8s.io/v1beta1/namespaces/buzz-agent-staging/sandboxes/sb-tyr-1",
                delete(move || {
                    let flag = stopped_sb_route.clone();
                    async move {
                        flag.store(true, Ordering::SeqCst);
                        Json(json!({ "status": "Success" }))
                    }
                }),
            )
            .route(
                "/apis/extensions.agents.x-k8s.io/v1beta1/namespaces/buzz-agent-staging/sandboxclaims",
                get(|| async {
                    Json(json!({
                        "items": [{
                            "metadata": {
                                "name": "worker-land-1",
                                "labels": { "voltage.cloud/worker-task": "land-1" },
                                "creationTimestamp": "2026-12-12T10:05:00Z"
                            },
                            "spec": {
                                "warmPoolRef": { "name": "agent-worker" },
                                "lifecycle": { "shutdownTime": "2026-12-12T11:05:00Z" }
                            },
                            "status": {
                                "sandbox": { "name": "sb-worker-land-1" },
                                "conditions": [{ "type": "Ready", "status": "True", "reason": "Bound" }]
                            }
                        }]
                    }))
                })
                .post(|Json(body): Json<Value>| async move {
                    assert_eq!(body["kind"], "SandboxClaim");
                    assert_eq!(body["spec"]["warmPoolRef"]["name"], "agent-worker");
                    assert_eq!(body["metadata"]["name"], "worker-verify-pr-42");
                    Json(json!({
                        "metadata": body["metadata"],
                        "spec": body["spec"],
                        "status": {
                            "sandbox": { "name": "sb-worker-verify-pr-42" },
                            "conditions": [{ "type": "Ready", "status": "True" }]
                        }
                    }))
                }),
            )
            .route(
                "/apis/extensions.agents.x-k8s.io/v1beta1/namespaces/buzz-agent-staging/sandboxclaims/worker-verify-pr-42",
                delete(move || {
                    let flag = deleted_claim_route.clone();
                    async move {
                        flag.store(true, Ordering::SeqCst);
                        Json(json!({ "status": "Success" }))
                    }
                }),
            )
            .route(
                "/api/v1/namespaces/buzz-agent-staging/pods",
                get(|| async {
                    Json(json!({
                        "items": [{
                            "metadata": {
                                "name": "sb-tyr-1-pod",
                                "uid": "uid-1",
                                "ownerReferences": [{ "kind": "Sandbox", "name": "sb-tyr-1" }]
                            },
                            "spec": { "nodeName": "ip-10-0-1-10" },
                            "status": {
                                "phase": "Running",
                                "containerStatuses": [{
                                    "name": "agent",
                                    "state": { "running": { "startedAt": "2026-12-12T10:00:05Z" } }
                                }]
                            }
                        }]
                    }))
                }),
            )
            .route(
                "/api/v1/namespaces/buzz-agent-staging/resourcequotas",
                get(|| async {
                    Json(json!({
                        "items": [{
                            "status": {
                                "hard": {
                                    "count/sandboxes.agents.x-k8s.io": "10",
                                    "count/sandboxclaims.extensions.agents.x-k8s.io": "5",
                                    "pods": "15",
                                    "limits.memory": "64Gi",
                                    "requests.cpu": "16"
                                },
                                "used": {
                                    "count/sandboxes.agents.x-k8s.io": "1",
                                    "count/sandboxclaims.extensions.agents.x-k8s.io": "1",
                                    "pods": "2",
                                    "limits.memory": "8Gi",
                                    "requests.cpu": "2500m"
                                }
                            }
                        }]
                    }))
                }),
            )
            .route(
                "/gate/status",
                get(|| async { Json(json!({ "active": 2, "slots": 4, "waiting": 1 })) }),
            );

        let base = spawn_mock_k8s(app).await;
        let client = KubernetesClusterClient::new(KubernetesClusterConfig {
            api_server: base.clone(),
            namespace: "buzz-agent-staging".to_owned(),
            token_path: None,
            token_override: Some("sa-token-1".to_owned()),
            ca_cert_path: None,
            worker_pool: DEFAULT_WORKER_POOL.to_owned(),
            gate_status_url: Some(format!("{base}/gate/status")),
            timeout: Duration::from_secs(10),
        })
        .unwrap();

        let snap = client.snapshot().await.unwrap();
        assert_eq!(snap.namespace, "buzz-agent-staging");
        assert_eq!(snap.sandboxes.len(), 1);
        assert_eq!(snap.sandboxes[0].pod_name.as_deref(), Some("sb-tyr-1-pod"));
        assert_eq!(
            snap.sandboxes[0].container_state.as_deref(),
            Some("running")
        );
        assert_eq!(snap.sandboxes[0].node_name.as_deref(), Some("ip-10-0-1-10"));
        assert_eq!(snap.worker_claims.len(), 1);
        assert_eq!(snap.worker_claims[0].task.as_deref(), Some("land-1"));
        assert_eq!(snap.quotas.sandboxes_hard, Some(10));
        assert_eq!(snap.quotas.worker_claims_hard, Some(5));
        assert_eq!(snap.quotas.cpu_used_millicores, Some(2500));
        assert_eq!(snap.quotas.cpu_hard_millicores, Some(16000));
        let now = OffsetDateTime::now_utc().unix_timestamp();
        let policy = ClusterCapacityPolicy::default();
        for scope in [CapacityScope::Coding, CapacityScope::Verification] {
            let view = classify_cluster_capacity(Ok(&snap), &policy, scope, now);
            assert!(view.is_admissible(now), "{scope:?}: {:?}", view.verdict);
        }
        assert_eq!(
            snap.gate,
            Some(GateStatusSummary {
                active_slots: 2,
                total_slots: 4,
                waiting: 1,
            })
        );

        client.stop_sandbox("sb-tyr-1").await.unwrap();
        assert!(stopped_sb.load(Ordering::SeqCst));

        let handle = client
            .spawn_worker(&WorkerTaskRequest {
                task_id: "verify-pr-42".to_owned(),
                focus: "Run cargo test and push verified branch".to_owned(),
                repository_url: "https://github.com/example/buzz".to_owned(),
                base_branch: "main".to_owned(),
                runtime: "claude".to_owned(),
                minutes: 30,
                session_id: Some("sess-1".to_owned()),
            })
            .await
            .unwrap();
        assert_eq!(handle.claim_name, "worker-verify-pr-42");
        assert_eq!(
            handle.sandbox_name.as_deref(),
            Some("sb-worker-verify-pr-42")
        );

        client.cancel_worker("worker-verify-pr-42").await.unwrap();
        assert!(deleted_claim.load(Ordering::SeqCst));
    }

    #[tokio::test]
    async fn sandbox_claim_recovery_checks_create_and_retires_only_a_replaced_uid() {
        let request = serde_json::from_value(json!({
            "head":"a".repeat(40),"base":"b".repeat(40),"repository":"example/demo",
            "stage_hash":"c".repeat(64),"profile_hash":"d".repeat(64),"run_id":"one","attempt":1
        }))
        .unwrap();
        let task = SandboxTask::new(&request).unwrap();
        let create = SandboxCreate {
            namespace: "test".into(),
            template: "check-only".into(),
            marker: uuid::Uuid::new_v4(),
        };
        let deadline = OffsetDateTime::now_utc() + time::Duration::hours(1);
        let claims = format!("/{WORKER_CLAIM_API_GROUP}/namespaces/test/sandboxclaims");
        let object = Arc::new(std::sync::Mutex::new(Value::Null));
        let post = object.clone();
        let read = object.clone();
        let deletes = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let calls = deletes.clone();
        let app = Router::new()
            .route(
                &claims,
                axum::routing::post(move |Json(mut body): Json<Value>| async move {
                    body["metadata"]["namespace"] = json!("test");
                    body["metadata"]["uid"] = json!("original");
                    *post.lock().unwrap() = body.clone();
                    Json(body)
                }),
            )
            .route(
                &format!("{claims}/worker-{}", task.task_id),
                get(move || async move { Json(read.lock().unwrap().clone()) }).delete(
                    move |Json(options): Json<Value>| async move {
                        assert_eq!(options["preconditions"]["uid"], "original");
                        calls.fetch_add(1, Ordering::SeqCst);
                        StatusCode::CONFLICT
                    },
                ),
            );
        let client = KubernetesClusterClient::new(KubernetesClusterConfig {
            api_server: spawn_mock_k8s(app).await,
            namespace: "test".to_owned(),
            token_path: None,
            token_override: Some("secret".to_owned()),
            ca_cert_path: None,
            worker_pool: DEFAULT_WORKER_POOL.to_owned(),
            gate_status_url: None,
            timeout: Duration::from_secs(5),
        })
        .unwrap();
        let handle = client
            .spawn_verifier(&create, &task, deadline)
            .await
            .unwrap();
        let raw = object.lock().unwrap().clone();
        assert_eq!(
            raw["metadata"]["labels"][CREATE_MARKER_LABEL],
            json!(create.marker)
        );
        assert!(!raw["spec"]["env"]
            .to_string()
            .contains(&create.marker.to_string()));
        assert_eq!(
            client
                .find_verifier(&create, &task, deadline)
                .await
                .unwrap()
                .as_ref(),
            Some(&handle)
        );
        let moved = SandboxCreate {
            namespace: "other".into(),
            ..create.clone()
        };
        assert!(client
            .find_verifier(&moved, &task, deadline)
            .await
            .unwrap_err()
            .is_retryable());
        for (path, value) in [
            ("/metadata/namespace", json!("other")),
            (
                "/metadata/labels/order-up.dev~1create",
                json!(uuid::Uuid::new_v4()),
            ),
            ("/metadata/labels/order-up.dev~1create", Value::Null),
            ("/spec/warmPoolRef/name", json!("another-pool")),
            (
                "/spec/lifecycle/shutdownTime",
                json!("2035-02-03T00:00:00Z"),
            ),
        ] {
            let mut changed = raw.clone();
            *changed.pointer_mut(path).unwrap() = value;
            *object.lock().unwrap() = changed;
            assert!(
                client
                    .find_verifier(&create, &task, deadline)
                    .await
                    .unwrap_err()
                    .is_conflict(),
                "{path}"
            );
        }

        *object.lock().unwrap() = raw;
        assert!(client
            .cancel_verifier(&handle)
            .await
            .unwrap_err()
            .is_conflict());
        object.lock().unwrap()["metadata"]["uid"] = json!("replacement");
        client.cancel_verifier(&handle).await.unwrap();
        assert_eq!(deletes.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn verifier_watch_resumes_from_the_observed_version() {
        let app = Router::new().route(
            "/pods",
            get(|uri: axum::http::Uri| async move {
                assert_eq!(
                    uri.query(),
                    Some("labelSelector=test&watch=true&resourceVersion=17&timeoutSeconds=5")
                );
                "{\"type\":\"MODIFIED\"}\n"
            }),
        );
        let client = KubernetesClusterClient::new(KubernetesClusterConfig {
            api_server: spawn_mock_k8s(app).await,
            namespace: "test".to_owned(),
            token_path: None,
            token_override: Some("secret".to_owned()),
            ca_cert_path: None,
            worker_pool: DEFAULT_WORKER_POOL.to_owned(),
            gate_status_url: None,
            timeout: Duration::from_secs(5),
        })
        .unwrap();
        assert!(tokio::time::timeout(
            Duration::from_secs(2),
            client.watch_resource(
                "pods?labelSelector=test".into(),
                "17",
                Duration::from_secs(5)
            ),
        )
        .await
        .expect("watch should wake on a modification"));
    }

    #[tokio::test]
    async fn sandbox_claim_uses_only_dedicated_template_and_reads_verifier_termination() {
        let request = serde_json::from_value(json!({
            "head":"a".repeat(40),"base":"b".repeat(40),"repository":"example/demo",
            "stage_hash":"c".repeat(64),"profile_hash":"d".repeat(64),"token":"secret"
        }))
        .unwrap();
        let task = SandboxTask::new(&request).unwrap();
        let create = SandboxCreate {
            namespace: "test".into(),
            template: "check-only".into(),
            marker: uuid::Uuid::new_v4(),
        };
        let claim = format!("/{}/namespaces/test/sandboxclaims", WORKER_CLAIM_API_GROUP);
        let deadline = OffsetDateTime::now_utc() + time::Duration::hours(2);
        let current = json!({
            "metadata":{"uid":"claim-a","name":format!("worker-{}",task.task_id),"labels":{WORKER_TASK_LABEL:task.task_id}},
            "spec":{"lifecycle":{"shutdownTime":deadline.format(&Rfc3339).unwrap()}},
            "status":{"sandbox":{"name":"isolated"}}
        });
        let first_poll = Arc::new(AtomicBool::new(true));
        let app = Router::new()
            .route(&claim, axum::routing::post(|Json(mut body):Json<Value>| async move {
                assert_eq!(body["spec"]["warmPoolRef"]["name"], "check-only");
                assert!(body["spec"]["sandboxTemplateRef"].is_null());
                assert_eq!(body["spec"]["env"][0]["containerName"],"verifier");
                assert_eq!(body["spec"]["additionalPodMetadata"]["labels"][VERIFIER_TASK_LABEL],
                    body["metadata"]["labels"][WORKER_TASK_LABEL]);
                assert_eq!(body["spec"]["env"].as_array().unwrap().len(), 1);
                assert_eq!(body["spec"]["env"][0]["name"],"ORDER_UP_VERIFY");
                assert!(!body.to_string().contains("secret"));
                body["metadata"]["uid"] = json!("claim-a");
                Json(body)
            }))
            .route(&format!("{claim}/worker-{}",task.task_id),get(move || async move {Json(current)}).delete(|Json(options):Json<Value>| async move {
                assert_eq!(options["preconditions"]["uid"], "claim-a");
                StatusCode::OK
            }))
            .route("/api/v1/namespaces/test/pods",get(move ||async move {
                if first_poll.swap(false, Ordering::SeqCst) {
                    return Json(json!({"items":[{
                        "metadata":{"name":"pod-a","ownerReferences":[{"kind":"Sandbox","name":"isolated"}]},
                        "spec":{"nodeName":"node-a"},
                        "status":{"phase":"Running","containerStatuses":[{"name":"verifier","state":{"running":{}}}]}
                    }]}));
                }
                Json(json!({"items":[{
                    "metadata":{"ownerReferences":[{"kind":"Sandbox","name":"isolated"}]},
                    "status":{"phase":"Failed","containerStatuses":[{"name":"verifier","state":{"terminated":{"exitCode":20,"message":"failed"}}}]}
                }]}))
            }));
        let client = KubernetesClusterClient::new(KubernetesClusterConfig {
            api_server: spawn_mock_k8s(app).await,
            namespace: "test".to_owned(),
            token_path: None,
            token_override: Some("secret".to_owned()),
            ca_cert_path: None,
            worker_pool: DEFAULT_WORKER_POOL.to_owned(),
            gate_status_url: None,
            timeout: Duration::from_secs(5),
        })
        .unwrap();
        assert!(client
            .spawn_verifier(
                &SandboxCreate {
                    template: DEFAULT_WORKER_POOL.into(),
                    ..create.clone()
                },
                &task,
                deadline
            )
            .await
            .is_err());
        let handle = client
            .spawn_verifier(&create, &task, deadline)
            .await
            .unwrap();
        let SandboxPoll::Active(placement) = client.poll_verifier(&handle).await.unwrap() else {
            panic!("expected an active placement")
        };
        assert_eq!(placement.worker.as_deref(), Some("pod-a"));
        assert_eq!(placement.node_name.as_deref(), Some("node-a"));
        assert!(placement.running);
        let SandboxPoll::Finished(result) = client.poll_verifier(&handle).await.unwrap() else {
            panic!("expected terminal result")
        };
        assert_eq!(result.exit_code, 20);
        assert_eq!(result.message, "failed");
        client.cancel_verifier(&handle).await.unwrap();
        let mut replaced = handle;
        replaced.claim_uid = Some("claim-b".to_owned());
        assert!(client.poll_verifier(&replaced).await.is_err());
        replaced.namespace = "other".into();
        assert!(client.cancel_verifier(&replaced).await.is_err());
    }

    #[test]
    fn quantity_parsers_and_debug_redaction_work() {
        assert_eq!(
            parse_k8s_quantity_int("64Gi"),
            Some(64 * 1024 * 1024 * 1024)
        );
        assert_eq!(parse_k8s_quantity_int("512Mi"), Some(512 * 1024 * 1024));
        assert_eq!(parse_k8s_quantity_int("10"), Some(10));
        assert_eq!(parse_k8s_cpu_millicores("2500m"), Some(2500));
        assert_eq!(parse_k8s_cpu_millicores("1.5"), Some(1500));

        let cfg = KubernetesClusterConfig {
            api_server: "https://10.96.0.1:443".to_owned(),
            namespace: "buzz-agent-staging".to_owned(),
            token_path: None,
            token_override: Some("super-secret-sa-jwt".to_owned()),
            ca_cert_path: None,
            worker_pool: DEFAULT_WORKER_POOL.to_owned(),
            gate_status_url: None,
            timeout: Duration::from_secs(10),
        };
        let dbg = format!("{cfg:?}");
        assert!(!dbg.contains("super-secret-sa-jwt"));
        assert!(dbg.contains("[redacted]"));
    }

    const NOW: i64 = 1_800_000_000;

    fn ts(unix: i64) -> String {
        OffsetDateTime::from_unix_timestamp(unix)
            .unwrap()
            .format(&Rfc3339)
            .unwrap()
    }

    fn quota(name: &str, scoped: bool, hard: &[(&str, &str)], used: &[(&str, &str)]) -> Value {
        let map = |pairs: &[(&str, &str)]| {
            pairs
                .iter()
                .map(|(k, v)| ((*k).to_owned(), json!(v)))
                .collect::<serde_json::Map<_, _>>()
        };
        let mut spec = json!({});
        if scoped {
            spec = json!({ "scopeSelector": { "matchExpressions": [
                { "operator": "In", "scopeName": "PriorityClass", "values": ["worker"] }
            ]}});
        }
        json!({
            "metadata": { "name": name },
            "spec": spec,
            "status": { "hard": map(hard), "used": map(used) }
        })
    }

    fn sandbox(name: &str, created: i64) -> Value {
        json!({ "metadata": { "name": name, "creationTimestamp": ts(created) } })
    }

    #[test]
    fn only_live_claude_runners_hold_a_subscription() {
        let mut pod = running_pod("example");
        assert!(!holds_claude_account(&pod));
        pod["metadata"]["labels"] = json!({"buzz.voltage.cloud/claude-account":"opaque"});
        assert!(holds_claude_account(&pod));
        for phase in ["Pending", "Succeeded", "Failed"] {
            pod["status"]["phase"] = json!(phase);
            assert_eq!(holds_claude_account(&pod), phase == "Pending");
        }
    }

    #[test]
    fn startup_failures_respect_agent_history() {
        for reason in ["Error", "exit_128", "CrashLoopBackOff"] {
            let sb: SandboxSummary = serde_json::from_value(
                json!({"name":"worker","lifecycle":"ended","ended_reason":reason,"deleting":false}),
            )
            .unwrap();
            assert!(!sb.failed_before_work());
        }
        for (init, state, reason) in [
            (
                false,
                json!({"waiting":{"reason":"CrashLoopBackOff"}}),
                "CrashLoopBackOff",
            ),
            (
                false,
                json!({"terminated":{"reason":"Error","exitCode":1}}),
                "Error",
            ),
            (false, json!({"terminated":{"exitCode":128}}), "exit_128"),
            (
                true,
                json!({"waiting":{"reason":"CrashLoopBackOff"}}),
                "CrashLoopBackOff",
            ),
            (true, json!({"terminated":{"exitCode":1}}), "init_exit_1"),
            (
                true,
                json!({"terminated":{"exitCode":128,"reason":"Error"}}),
                "Error",
            ),
        ] {
            let mut pod = running_pod("worker");
            pod["status"]["containerStatuses"] = json!([{"name":"agent","state":state}]);
            if init {
                pod["status"]["initContainerStatuses"] = json!([{"name":"clone","state":state}]);
                pod["status"]["containerStatuses"][0]["state"] =
                    json!({"waiting":{"reason":"PodInitializing"}});
            }
            let snapshot = |pod: Value| {
                snapshot_of(&[sandbox("worker", NOW)], &[], &[pod], &[], NOW)
                    .sandboxes
                    .remove(0)
            };
            if init {
                pod["status"]["phase"] = json!("Pending");
                pod["spec"]["restartPolicy"] = json!("Never");
                pod["spec"]["initContainers"] = json!([{"name":"clone","restartPolicy":"Always"}]);
                pod["status"]["initContainerStatuses"][0]["restartCount"] = json!(1);
                assert!(snapshot(pod.clone()).fatal_failure_reason().is_none());
                let mut terminal = pod.clone();
                terminal["status"]["phase"] = json!("Failed");
                assert!(snapshot(terminal).failed_before_work());
                pod["status"]["initContainerStatuses"][0]["restartCount"] = json!(3);
            }
            let sb = snapshot(pod.clone());
            assert_eq!(sb.fatal_failure_reason().as_deref(), Some(reason));
            assert!(sb.failed_before_work());
            pod["status"]["containerStatuses"][0]["lastState"] =
                json!({"terminated":{"startedAt":ts(NOW)}});
            assert!(!snapshot(pod).failed_before_work());
        }
    }

    fn running_pod(owner: &str) -> Value {
        json!({
            "metadata": { "name": format!("{owner}-pod"), "ownerReferences": [{ "kind": "Sandbox", "name": owner }] },
            "status": { "phase": "Running" }
        })
    }

    fn claim(name: &str, created: i64, ready: bool) -> Value {
        json!({
            "metadata": { "name": name, "creationTimestamp": ts(created) },
            "spec": { "warmPoolRef": { "name": "agent-worker" } },
            "status": {
                "sandbox": { "name": format!("sb-{name}") },
                "conditions": [{ "type": "Ready", "status": if ready { "True" } else { "False" } }]
            }
        })
    }

    fn snapshot_of(
        sandboxes: &[Value],
        claims: &[Value],
        pods: &[Value],
        quotas: &[Value],
        collected: i64,
    ) -> ClusterSnapshot {
        build_cluster_snapshot(
            "buzz-agent-staging",
            ts(collected),
            sandboxes,
            claims,
            pods,
            quotas,
            None,
        )
    }

    fn classify(snap: &ClusterSnapshot, scope: CapacityScope) -> CapacityView {
        classify_cluster_capacity(Ok(snap), &ClusterCapacityPolicy::default(), scope, NOW)
    }

    fn exhausted(quota: &str, dim: &str) -> CapacityVerdict {
        CapacityVerdict::QuotaExhausted {
            quota: quota.into(),
            dim: dim.into(),
        }
    }

    #[test]
    fn overlapping_quotas_account_primary_sessions_and_worker_pods_independently() {
        let agent_capacity = quota(
            "agent-capacity",
            false,
            &[
                ("pods", "20"),
                ("requests.cpu", "16"),
                ("requests.memory", "64Gi"),
            ],
            &[
                ("pods", "5"),
                ("requests.cpu", "4"),
                ("requests.memory", "16Gi"),
            ],
        );
        // Workers have filled their scoped pod quota; primaries still have room.
        let worker_pods = quota(
            "worker-pods",
            true,
            &[
                ("count/sandboxclaims.extensions.agents.x-k8s.io", "4"),
                ("pods", "4"),
            ],
            &[
                ("count/sandboxclaims.extensions.agents.x-k8s.io", "4"),
                ("pods", "4"),
            ],
        );
        let primary_room = quota(
            "primary-sessions",
            false,
            &[("count/sandboxes.agents.x-k8s.io", "3")],
            &[("count/sandboxes.agents.x-k8s.io", "1")],
        );
        let quotas = [agent_capacity.clone(), worker_pods.clone(), primary_room];
        let snap = snapshot_of(
            &[sandbox("sb-1", NOW - 600)],
            &[],
            &[running_pod("sb-1")],
            &quotas,
            NOW,
        );
        assert_eq!(snap.quotas.entries.len(), 3);
        let coding = classify(&snap, CapacityScope::Coding);
        assert_eq!(coding.verdict, CapacityVerdict::Available);
        assert_eq!(coding.limits.concurrent, Some(3));
        assert_eq!(
            coding.limits.pods,
            Some(20),
            "scoped worker pods do not bound primaries"
        );
        assert_eq!(coding.limits.cpu_millis, Some(16_000));
        assert_eq!(coding.limits.mem_mib, Some(64 * 1024));
        assert_eq!(coding.usage.cpu_millis, 4_000);
        assert_eq!(
            classify(&snap, CapacityScope::Verification).verdict,
            exhausted("worker-pods", "sandboxclaims")
        );

        // Primaries full, workers with room: verification stays available.
        let primary_full = quota(
            "primary-sessions",
            false,
            &[("count/sandboxes.agents.x-k8s.io", "1")],
            &[("count/sandboxes.agents.x-k8s.io", "1")],
        );
        let worker_room = quota(
            "worker-pods",
            true,
            &[
                ("count/sandboxclaims.extensions.agents.x-k8s.io", "4"),
                ("pods", "4"),
            ],
            &[
                ("count/sandboxclaims.extensions.agents.x-k8s.io", "1"),
                ("pods", "1"),
            ],
        );
        let snap = snapshot_of(
            &[sandbox("sb-1", NOW - 600)],
            &[claim("worker-a", NOW - 600, true)],
            &[running_pod("sb-1")],
            &[agent_capacity, worker_room, primary_full],
            NOW,
        );
        assert_eq!(
            classify(&snap, CapacityScope::Coding).verdict,
            exhausted("primary-sessions", "sandboxes")
        );
        let verify = classify(&snap, CapacityScope::Verification);
        assert_eq!(verify.verdict, CapacityVerdict::Available);
        assert_eq!(verify.limits.concurrent, Some(4));
        assert_eq!(verify.limits.pods, Some(4), "least headroom quota binds");
        assert_eq!(verify.usage.running, 1);
    }

    #[test]
    fn ordinary_worker_claims_reduce_verifier_and_landing_availability() {
        // The quota controller has not caught up yet; observed claims still count.
        let quotas = [quota(
            "worker-pods",
            true,
            &[("count/sandboxclaims.extensions.agents.x-k8s.io", "3")],
            &[("count/sandboxclaims.extensions.agents.x-k8s.io", "0")],
        )];
        let two = [
            claim("worker-a", NOW - 60, true),
            claim("worker-b", NOW - 60, true),
        ];
        let snap = snapshot_of(&[], &two, &[], &quotas, NOW);
        let view = classify(&snap, CapacityScope::Verification);
        assert!(view.is_admissible(NOW));
        assert_eq!(view.usage.running, 2);
        let three = [
            two[0].clone(),
            two[1].clone(),
            claim("worker-c", NOW - 60, true),
        ];
        let snap = snapshot_of(&[], &three, &[], &quotas, NOW);
        for scope in [CapacityScope::Verification, CapacityScope::Landing] {
            assert_eq!(
                classify(&snap, scope).verdict,
                exhausted("worker-pods", "sandboxclaims")
            );
        }
        assert!(classify(&snap, CapacityScope::Coding).is_admissible(NOW));
    }

    #[test]
    fn cpu_and_memory_quota_exhaustion_blocks_every_scope() {
        for (hard, used, dim) in [
            (("requests.cpu", "4"), ("requests.cpu", "4000m"), "cpu"),
            (
                ("requests.memory", "32Gi"),
                ("requests.memory", "32Gi"),
                "memory",
            ),
        ] {
            let quotas = [quota("agent-capacity", false, &[hard], &[used])];
            let snap = snapshot_of(&[], &[], &[], &quotas, NOW);
            for scope in [CapacityScope::Coding, CapacityScope::Verification] {
                assert_eq!(
                    classify(&snap, scope).verdict,
                    exhausted("agent-capacity", dim)
                );
            }
        }
    }

    #[test]
    fn suspended_sandbox_without_a_tombstone_does_not_block_coding() {
        let mut suspended = sandbox("paused", NOW - 1_900_000);
        suspended["spec"] = json!({"operatingMode": "Suspended"});
        let snap = snapshot_of(&[suspended], &[], &[], &[], NOW);
        assert_eq!(snap.sandboxes[0].lifecycle, None);
        let view = classify(&snap, CapacityScope::Coding);
        assert_eq!(view.verdict, CapacityVerdict::Available);
        assert_eq!(view.usage.pending, 0);
        assert_eq!(snap.active_sandboxes(), 0);
        assert!(snap.observed_claims().is_empty());
        assert_eq!(snap.quotas.sandboxes_used, 0);
        assert_eq!(snap.quotas.pod_demand, Some(0));
    }

    #[test]
    fn retained_terminal_pods_do_not_count_as_coders_or_hide_a_live_replacement() {
        let sessions = [sandbox("sb", NOW - 900)];
        for phase in ["Failed", "Succeeded"] {
            let mut old = running_pod("sb");
            old["status"]["phase"] = json!(phase);
            old["metadata"]["name"] = json!("old");
            let snap = snapshot_of(&sessions, &[], std::slice::from_ref(&old), &[], NOW);
            assert_eq!(snap.sandboxes[0].pod_phase.as_deref(), Some(phase));
            assert_eq!(snap.active_sandboxes(), 0);
            assert_eq!(snap.quotas.pod_demand, Some(0));
            assert_eq!(classify(&snap, CapacityScope::Coding).usage.running, 0);

            let snap = snapshot_of(&sessions, &[], &[old, running_pod("sb")], &[], NOW);
            assert_eq!(snap.sandboxes[0].pod_name.as_deref(), Some("sb-pod"));
            assert_eq!(snap.active_sandboxes(), 1);
            assert_eq!(snap.quotas.pod_demand, Some(1));
        }
    }

    #[test]
    fn suspension_keeps_live_pods_and_real_provisioning_in_capacity_checks() {
        let mut draining = sandbox("draining", NOW - 900);
        draining["spec"] = json!({"operatingMode": "Suspended"});
        let pods = [running_pod("draining")];
        let mut starting = sandbox("starting", NOW - 600);
        for spec in [json!({}), json!({"operatingMode": "Running"})] {
            starting["spec"] = spec;
            let snap = snapshot_of(&[draining.clone(), starting.clone()], &[], &pods, &[], NOW);
            let view = classify(&snap, CapacityScope::Coding);
            assert_eq!(view.usage.running, 1);
            assert_eq!(view.usage.pending, 1);
            assert_eq!(snap.quotas.pod_demand, Some(2));
            assert_eq!(
                view.verdict,
                CapacityVerdict::Provisioning {
                    oldest_age_secs: 600
                }
            );
        }
    }

    #[test]
    fn pending_unschedulable_pods_and_old_claims_report_provisioning() {
        let young = snapshot_of(&[], &[claim("worker-a", NOW - 30, false)], &[], &[], NOW);
        let view = classify(&young, CapacityScope::Verification);
        assert_eq!(view.verdict, CapacityVerdict::Available);
        assert_eq!(view.usage.pending, 1);
        assert_eq!(view.usage.running, 0);

        let old = snapshot_of(&[], &[claim("worker-a", NOW - 600, false)], &[], &[], NOW);
        assert_eq!(
            classify(&old, CapacityScope::Verification).verdict,
            CapacityVerdict::Provisioning {
                oldest_age_secs: 600
            }
        );

        let unschedulable = json!({
            "metadata": {
                "name": "sb-1-pod",
                "creationTimestamp": ts(NOW - 45),
                "ownerReferences": [{ "kind": "Sandbox", "name": "sb-1" }]
            },
            "status": {
                "phase": "Pending",
                "conditions": [{ "type": "PodScheduled", "status": "False", "reason": "Unschedulable" }]
            }
        });
        let snap = snapshot_of(
            &[sandbox("sb-1", NOW - 50)],
            &[],
            &[unschedulable],
            &[],
            NOW,
        );
        assert_eq!(snap.pending_pods.len(), 1);
        assert!(snap.pending_pods[0].unschedulable);
        assert_eq!(
            classify(&snap, CapacityScope::Coding).verdict,
            CapacityVerdict::Provisioning {
                oldest_age_secs: 45
            }
        );
        assert!(
            classify(&snap, CapacityScope::Verification).is_admissible(NOW),
            "a primary's unschedulable pod does not block verifiers"
        );
    }

    #[test]
    fn stale_unknown_and_zero_fail_closed_and_stay_distinct() {
        let policy = ClusterCapacityPolicy::default();
        let stale = snapshot_of(&[], &[], &[], &[], NOW - 121);
        let view = classify(&stale, CapacityScope::Coding);
        assert_eq!(view.verdict, CapacityVerdict::Stale { age_secs: 121 });
        assert!(!view.is_admissible(NOW));
        assert!(classify(
            &snapshot_of(&[], &[], &[], &[], NOW - 120),
            CapacityScope::Coding
        )
        .is_admissible(NOW));

        let unknown = classify_cluster_capacity(
            Err("Kubernetes API request failed: connection refused"),
            &policy,
            CapacityScope::Coding,
            NOW,
        );
        assert!(matches!(unknown.verdict, CapacityVerdict::Unknown { .. }));
        assert!(!unknown.is_admissible(NOW));

        let mut garbled = snapshot_of(&[], &[], &[], &[], NOW);
        garbled.collected_at = "yesterday".into();
        assert!(matches!(
            classify(&garbled, CapacityScope::Coding).verdict,
            CapacityVerdict::Unknown { .. }
        ));
        assert!(matches!(
            classify(&garbled, CapacityScope::Provider).verdict,
            CapacityVerdict::Unknown { .. }
        ));

        let zero = snapshot_of(
            &[],
            &[],
            &[],
            &[quota(
                "primary-sessions",
                false,
                &[("count/sandboxes.agents.x-k8s.io", "0")],
                &[],
            )],
            NOW,
        );
        assert_eq!(
            classify(&zero, CapacityScope::Coding).verdict,
            CapacityVerdict::Zero
        );
    }

    #[test]
    fn a_quota_change_takes_effect_without_code_changes() {
        let with_hard = |hard: &str| {
            snapshot_of(
                &[sandbox("sb-1", NOW - 600), sandbox("sb-2", NOW - 600)],
                &[],
                &[running_pod("sb-1"), running_pod("sb-2")],
                &[quota(
                    "primary-sessions",
                    false,
                    &[("count/sandboxes.agents.x-k8s.io", hard)],
                    &[("count/sandboxes.agents.x-k8s.io", "2")],
                )],
                NOW,
            )
        };
        assert_eq!(
            classify(&with_hard("2"), CapacityScope::Coding).verdict,
            exhausted("primary-sessions", "sandboxes")
        );
        let raised = classify(&with_hard("3"), CapacityScope::Coding);
        assert_eq!(raised.verdict, CapacityVerdict::Available);
        assert_eq!(raised.limits.concurrent, Some(3));
        assert_eq!(raised.usage.running, 2);
    }

    #[test]
    fn pre_aggregated_snapshots_without_quota_entries_still_classify() {
        let snap = ClusterSnapshot {
            namespace: "ns".into(),
            collected_at: ts(NOW),
            quotas: ClusterQuotaSummary {
                sandboxes_used: 10,
                sandboxes_hard: Some(10),
                worker_claims_used: 1,
                worker_claims_hard: Some(5),
                ..Default::default()
            },
            ..Default::default()
        };
        assert_eq!(
            classify(&snap, CapacityScope::Coding).verdict,
            exhausted("namespace", "sandboxes")
        );
        assert!(classify(&snap, CapacityScope::Verification).is_admissible(NOW));
        assert_eq!(snap.observed_claims(), Vec::new());
    }

    #[test]
    fn build_cluster_snapshot_surfaces_unschedulable_reason_owner_claim_and_managed_label() {
        let raw_sandboxes = vec![
            json!({
                "metadata": { "name": "sb-unsched" }
            }),
            json!({
                "metadata": {
                    "name": "sb-worker-1",
                    "ownerReferences": [{ "kind": "SandboxClaim", "name": "worker-1" }]
                }
            }),
        ];
        let raw_pods = vec![json!({
            "metadata": {
                "name": "sb-unsched-pod",
                "ownerReferences": [{ "kind": "Sandbox", "name": "sb-unsched" }]
            },
            "status": {
                "phase": "Pending",
                "conditions": [{
                    "type": "PodScheduled",
                    "status": "False",
                    "reason": "Unschedulable"
                }]
            }
        })];
        let raw_claims = vec![json!({
            "metadata": {
                "name": "worker-1",
                "uid": "uid-1",
                "labels": { "order-up.dev/create": "marker-1" }
            },
            "spec": { "warmPoolRef": { "name": "order-up-verifier" } }
        })];

        let snap = build_cluster_snapshot(
            "agent-ns-dev",
            ts(NOW),
            &raw_sandboxes,
            &raw_claims,
            &raw_pods,
            &[],
            None,
        );
        let unsched = snap
            .sandboxes
            .iter()
            .find(|s| s.name == "sb-unsched")
            .unwrap();
        assert_eq!(unsched.container_state.as_deref(), Some("waiting"));
        assert_eq!(unsched.waiting_reason.as_deref(), Some("Unschedulable"));
        assert_eq!(unsched.owner_claim, None);
        let worker_sb = snap
            .sandboxes
            .iter()
            .find(|s| s.name == "sb-worker-1")
            .unwrap();
        assert_eq!(worker_sb.owner_claim.as_deref(), Some("worker-1"));
        assert!(snap.worker_claims[0].order_up_managed);
    }

    #[test]
    fn parse_k8s_cpu_millicores_handles_metrics_server_nanocores_and_microcores() {
        assert_eq!(parse_k8s_cpu_millicores("0n"), Some(0));
        assert_eq!(parse_k8s_cpu_millicores("250000000n"), Some(250));
        assert_eq!(parse_k8s_cpu_millicores("500000n"), Some(1));
        assert_eq!(parse_k8s_cpu_millicores("125000u"), Some(125));
        assert_eq!(parse_k8s_cpu_millicores("250m"), Some(250));
        assert_eq!(parse_k8s_cpu_millicores("1.5"), Some(1500));
    }

    #[tokio::test]
    async fn k8s_cluster_client_collects_pod_metrics_and_degrades_gracefully_on_forbidden() {
        let pod_metrics_route = || {
            Json(json!({
                "items": [
                    {
                        "metadata": { "name": "sb-tyr-1-pod" },
                        "containers": [
                            { "name": "agent", "usage": { "cpu": "750000000n", "memory": "1536Mi" } },
                            { "name": "tools", "usage": { "cpu": "50000u", "memory": "512Mi" } }
                        ]
                    },
                    {
                        "metadata": { "name": "other-pod" },
                        "containers": [
                            { "name": "worker", "usage": { "cpu": "200m", "memory": "256Mi" } }
                        ]
                    }
                ]
            }))
        };
        let base_routes = |with_metrics: bool| {
            let mut r = Router::new()
                .route(
                    "/apis/agents.x-k8s.io/v1beta1/namespaces/buzz-agent-staging/sandboxes",
                    get(|| async {
                        Json(json!({
                            "items": [{
                                "metadata": {
                                    "name": "sb-tyr-1",
                                    "creationTimestamp": "2026-12-12T10:00:00Z",
                                    "annotations": { "buzz.block.xyz/session-id": "sess-1" }
                                }
                            }]
                        }))
                    }),
                )
                .route(
                    "/apis/extensions.agents.x-k8s.io/v1beta1/namespaces/buzz-agent-staging/sandboxclaims",
                    get(|| async { Json(json!({ "items": [] })) }),
                )
                .route(
                    "/api/v1/namespaces/buzz-agent-staging/pods",
                    get(|| async {
                        Json(json!({
                            "items": [{
                                "metadata": {
                                    "name": "sb-tyr-1-pod",
                                    "ownerReferences": [{ "kind": "Sandbox", "name": "sb-tyr-1" }]
                                },
                                "spec": { "nodeName": "ip-10-0-1-42" },
                                "status": {
                                    "phase": "Running",
                                    "containerStatuses": [{ "name": "agent", "state": { "running": {} } }]
                                }
                            }]
                        }))
                    }),
                )
                .route(
                    "/api/v1/namespaces/buzz-agent-staging/resourcequotas",
                    get(|| async { Json(json!({ "items": [] })) }),
                );
            if with_metrics {
                r = r.route(
                    "/apis/metrics.k8s.io/v1beta1/namespaces/buzz-agent-staging/pods",
                    get(move || async move { pod_metrics_route() }),
                );
            } else {
                r = r.route(
                    "/apis/metrics.k8s.io/v1beta1/namespaces/buzz-agent-staging/pods",
                    get(|| async { axum::http::StatusCode::FORBIDDEN }),
                );
            }
            r
        };

        let url_ok = spawn_mock_k8s(base_routes(true)).await;
        let client_ok = KubernetesClusterClient::new(KubernetesClusterConfig {
            api_server: url_ok,
            namespace: "buzz-agent-staging".into(),
            token_path: None,
            token_override: Some("tok".into()),
            ca_cert_path: None,
            worker_pool: "agent-worker".into(),
            gate_status_url: None,
            timeout: Duration::from_secs(5),
        })
        .unwrap();
        let snap = client_ok.snapshot().await.unwrap();
        assert_eq!(snap.sandboxes.len(), 1);
        assert_eq!(snap.sandboxes[0].cpu_millicores, Some(800));
        assert_eq!(snap.sandboxes[0].memory_bytes, Some(2048 * 1024 * 1024));
        assert_eq!(
            snap.pod_metrics,
            Some(NamespacePodMetrics {
                pods_measured: 2,
                cpu_used_millicores: 1000,
                memory_used_bytes: 2304 * 1024 * 1024,
            })
        );

        let url_forbidden = spawn_mock_k8s(base_routes(false)).await;
        let client_forbidden = KubernetesClusterClient::new(KubernetesClusterConfig {
            api_server: url_forbidden,
            namespace: "buzz-agent-staging".into(),
            token_path: None,
            token_override: Some("tok".into()),
            ca_cert_path: None,
            worker_pool: "agent-worker".into(),
            gate_status_url: None,
            timeout: Duration::from_secs(5),
        })
        .unwrap();
        let snap = client_forbidden.snapshot().await.unwrap();
        assert_eq!(snap.sandboxes.len(), 1);
        assert_eq!(snap.sandboxes[0].cpu_millicores, None);
        assert_eq!(snap.pod_metrics, None);
    }

    #[test]
    fn capacity_sources_never_probe_host_sizing() {
        let banned = [
            ["/pr", "oc/"].concat(),
            ["sys", "conf"].concat(),
            ["num_", "cpus"].concat(),
            ["available_", "parallelism"].concat(),
        ];
        for (name, src) in [
            ("cluster.rs", include_str!("cluster.rs")),
            (
                "capacity.rs",
                include_str!("../../order-up-core/src/capacity.rs"),
            ),
        ] {
            let production = src.split("#[cfg(test)]").next().unwrap();
            for needle in &banned {
                assert!(
                    !production.contains(needle.as_str()),
                    "{name} uses {needle}"
                );
            }
        }
    }

    #[test]
    fn voltage_sandbox_annotations_and_fatal_pod_failures_are_decoded() {
        let raw_sandboxes = vec![json!({
            "metadata": {
                "name": "sb-tyr-crash",
                "annotations": {
                    "sandbox.voltage.cloud/job-session-id": "ou-sess-123",
                    "sandbox.voltage.cloud/session-id": "gen-abc",
                    "sandbox.voltage.cloud/channel-id": "00000000-0000-4000-8000-000000000001",
                    "sandbox.voltage.cloud/thread-root": "a".repeat(64),
                    "sandbox.voltage.cloud/agent-pubkey-full": "b".repeat(64),
                    "sandbox.voltage.cloud/initial-pod-uid": "pod-uid-9",
                }
            },
            "spec": { "operatingMode": "Running" }
        })];
        let raw_pods = vec![json!({
            "metadata": {
                "name": "sb-tyr-crash",
                "uid": "pod-uid-9",
                "ownerReferences": [{ "kind": "Sandbox", "name": "sb-tyr-crash" }]
            },
            "status": {
                "phase": "Failed",
                "containerStatuses": [{
                    "name": "agent",
                    "state": { "terminated": { "exitCode": 1, "reason": "Error" } }
                }]
            }
        })];
        let snap = build_cluster_snapshot(
            "buzz-agent-staging-dev1",
            "2026-12-19T22:00:00Z".into(),
            &raw_sandboxes,
            &[],
            &raw_pods,
            &[],
            None,
        );
        assert_eq!(snap.sandboxes.len(), 1);
        let sb = &snap.sandboxes[0];
        assert_eq!(sb.session_id.as_deref(), Some("ou-sess-123"));
        assert_eq!(sb.pod_phase.as_deref(), Some("Failed"));
        assert_eq!(sb.fatal_failure_reason().as_deref(), Some("Error"));
    }
}
