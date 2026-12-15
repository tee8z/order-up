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

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::time::Duration;

use async_trait::async_trait;
use reqwest::header::{HeaderMap, HeaderValue, ACCEPT, AUTHORIZATION, CONTENT_TYPE, USER_AGENT};
use reqwest::{redirect, Certificate, Client, Method, Response, StatusCode};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use time::format_description::well_known::Rfc3339;
use time::OffsetDateTime;
use url::Url;

use crate::error::{bounded_utf8_tail, AdapterError, AdapterResult};
use crate::verifier::{SandboxResult, SandboxTask};

pub const DEFAULT_K8S_TOKEN_PATH: &str = "/var/run/secrets/kubernetes.io/serviceaccount/token";
pub const DEFAULT_K8S_CA_PATH: &str = "/var/run/secrets/kubernetes.io/serviceaccount/ca.crt";
pub const DEFAULT_K8S_NAMESPACE_PATH: &str =
    "/var/run/secrets/kubernetes.io/serviceaccount/namespace";

pub const SANDBOX_API_GROUP: &str = "apis/agents.x-k8s.io/v1beta1";
pub const WORKER_CLAIM_API_GROUP: &str = "apis/extensions.agents.x-k8s.io/v1beta1";
pub const DEFAULT_WORKER_POOL: &str = "agent-worker";
pub const WORKER_TASK_LABEL: &str = "voltage.cloud/worker-task";
const VERIFIER_TASK_LABEL: &str = "sandbox.users.io/order-up-verification";
pub const AGENT_CONTAINER_NAME: &str = "agent";

const MAX_ERROR_BODY_BYTES: usize = 4096;
const MAX_WORKER_MINUTES: u32 = 120;

/// Namespace resource quota rollup derived from Kubernetes `ResourceQuota` objects.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClusterQuotaSummary {
    pub sandboxes_used: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sandboxes_hard: Option<u64>,
    pub worker_claims_used: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub worker_claims_hard: Option<u64>,
    pub pods_used: u64,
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
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lifecycle: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ended_reason: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub checkpoint: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub checkpoint_source: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pod_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pod_phase: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub container_state: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub waiting_reason: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub node_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub created_at: Option<String>,
    pub deleting: bool,
}

impl SandboxSummary {
    /// True when the Sandbox is actively occupying a live primary session slot
    /// (not tombstoned as `ended`).
    pub fn is_active(&self) -> bool {
        self.lifecycle.as_deref() != Some("ended")
    }
}

/// Observed state of one headless worker `SandboxClaim` (`extensions.agents.x-k8s.io/v1beta1`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkerClaimSummary {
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
    pub deleting: bool,
}

/// Optional build/test gate summary read from `buzz-agent-gate` (or compatible gate).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct GateStatusSummary {
    pub active_slots: u64,
    pub total_slots: u64,
    pub waiting: u64,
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
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub warnings: Vec<String>,
}

impl ClusterSnapshot {
    pub fn active_sandboxes(&self) -> u64 {
        self.sandboxes.iter().filter(|s| s.is_active()).count() as u64
    }

    pub fn active_worker_claims(&self) -> u64 {
        self.worker_claims.iter().filter(|w| !w.deleting).count() as u64
    }

    /// Whether the developer's namespace has room for another primary Sandbox session.
    pub fn has_primary_capacity(&self) -> bool {
        if let Some(hard) = self.quotas.sandboxes_hard {
            if self.quotas.sandboxes_used.max(self.active_sandboxes()) >= hard {
                return false;
            }
        }
        if let Some(hard) = self.quotas.pods_hard {
            if self.quotas.pods_used >= hard {
                return false;
            }
        }
        true
    }

    /// Whether the developer's namespace has room for another headless worker SandboxClaim.
    pub fn has_worker_capacity(&self) -> bool {
        if let Some(hard) = self.quotas.worker_claims_hard {
            if self
                .quotas
                .worker_claims_used
                .max(self.active_worker_claims())
                >= hard
            {
                return false;
            }
        }
        if let Some(hard) = self.quotas.pods_hard {
            if self.quotas.pods_used >= hard {
                return false;
            }
        }
        true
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

/// Handle returned after creating a worker SandboxClaim.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkerTaskHandle {
    pub claim_name: String,
    pub task_id: String,
    pub namespace: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sandbox_name: Option<String>,
}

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
    async fn stop_sandbox(&self, sandbox_name: &str) -> AdapterResult<()>;

    async fn cancel_worker_claim(&self, claim_name: &str) -> AdapterResult<()>;

    async fn checkpoint_status(&self, session_id: &str) -> AdapterResult<Option<SandboxSummary>>;
}

/// Pluggable remote worker execution hook for headless verification and Land Queue
/// / speculative landing lanes on Kubernetes.
#[async_trait]
pub trait RemoteExecutionBackend: Send + Sync {
    async fn spawn_worker(&self, req: &WorkerTaskRequest) -> AdapterResult<WorkerTaskHandle>;

    async fn worker_status(&self, claim_name: &str) -> AdapterResult<Option<WorkerClaimSummary>>;

    async fn cancel_worker(&self, claim_name: &str) -> AdapterResult<()>;

    /// Separate from coding-worker inputs so the public spawn endpoint cannot
    /// override admission, template, or command for a verification claim.
    async fn spawn_verifier(
        &self,
        template: &str,
        task: &SandboxTask,
        deadline: OffsetDateTime,
    ) -> AdapterResult<WorkerTaskHandle>;

    /// Read only the trusted verifier container's terminal result.
    async fn verifier_result(
        &self,
        handle: &WorkerTaskHandle,
    ) -> AdapterResult<Option<SandboxResult>>;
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
        let url = format!("{}/{}", self.api_server, path.trim_start_matches('/'));
        let mut req = self.client.request(method, &url);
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
                    timeout: self.timeout,
                }
            } else {
                AdapterError::unavailable(format!("Kubernetes API request failed: {err}"))
            }
        })?;
        check_k8s_status(resp, path).await
    }

    async fn get_list_items(&self, path: &str) -> AdapterResult<Vec<Value>> {
        let resp = self.k8s_request(Method::GET, path, None).await?;
        let body: Value = resp
            .json()
            .await
            .map_err(|e| AdapterError::malformed(format!("invalid Kubernetes JSON list: {e}")))?;
        Ok(body
            .get("items")
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default())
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

        let (sandboxes_res, claims_res, pods_res, quotas_res, gate) = tokio::join!(
            self.get_list_items(&sandboxes_path),
            self.get_list_items(&claims_path),
            self.get_list_items(&pods_path),
            self.get_list_items(&quotas_path),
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

        let collected_at = OffsetDateTime::now_utc()
            .format(&Rfc3339)
            .unwrap_or_default();

        Ok(build_cluster_snapshot(
            ns,
            collected_at,
            &raw_sandboxes,
            &raw_claims,
            &raw_pods,
            &raw_quotas,
            gate,
        ))
    }
}

#[async_trait]
impl SandboxControl for KubernetesClusterClient {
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
        Ok(snap
            .sandboxes
            .into_iter()
            .find(|s| s.session_id.as_deref() == Some(session_id)))
    }
}

#[async_trait]
impl RemoteExecutionBackend for KubernetesClusterClient {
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
        template: &str,
        task: &SandboxTask,
        deadline: OffsetDateTime,
    ) -> AdapterResult<WorkerTaskHandle> {
        validate_worker_task_id(&task.task_id)?;
        validate_k8s_dns_label(template, "remote_verifier_template")?;
        if template == self.worker_pool {
            return Err(AdapterError::refused(
                None,
                "Verification requires a dedicated pool separate from coding workers",
            ));
        }
        let shutdown = deadline
            .format(&Rfc3339)
            .map_err(|e| AdapterError::malformed(format!("format shutdownTime: {e}")))?;
        let payload = json!({
            "apiVersion": "extensions.agents.x-k8s.io/v1beta1",
            "kind": "SandboxClaim",
            "metadata": {
                "name": format!("worker-{}", task.task_id),
                "labels": { WORKER_TASK_LABEL: task.task_id }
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

    async fn verifier_result(
        &self,
        handle: &WorkerTaskHandle,
    ) -> AdapterResult<Option<SandboxResult>> {
        let Some(claim) = self.worker_status(&handle.claim_name).await? else {
            return Err(AdapterError::unavailable("verifier claim lost"));
        };
        let expired = claim
            .shutdown_time
            .as_deref()
            .and_then(|t| OffsetDateTime::parse(t, &Rfc3339).ok())
            .is_none_or(|t| t <= OffsetDateTime::now_utc());
        if expired
            || claim.deleting
            || claim.task.as_ref() != Some(&handle.task_id)
            || claim.name != handle.claim_name
            || matches!(
                claim.reason.as_deref(),
                Some("Failed" | "Expired" | "ClaimExpired" | "Lost" | "Shutdown")
            )
        {
            return Err(AdapterError::unavailable("verifier claim lost or expired"));
        }
        let Some(name) = claim.sandbox_name else {
            return Ok(None);
        };
        validate_worker_task_id(&handle.task_id)?;
        let pods = self
            .get_list_items(&format!(
                "api/v1/namespaces/{}/pods?labelSelector={VERIFIER_TASK_LABEL}%3D{}",
                self.namespace, handle.task_id
            ))
            .await?;
        if pods.is_empty() && claim.ready.as_deref() != Some("True") {
            return Ok(None);
        }
        let [pod] = pods.as_slice() else {
            return Err(AdapterError::unavailable("verifier pod lost or ambiguous"));
        };
        let owned = pod["metadata"]["ownerReferences"]
            .as_array()
            .is_some_and(|owners| {
                owners
                    .iter()
                    .any(|owner| owner["kind"] == "Sandbox" && owner["name"] == name)
            });
        if !owned || pod.pointer("/metadata/deletionTimestamp").is_some() {
            return Err(AdapterError::unavailable("verifier pod lost or replaced"));
        }
        let status = pod["status"]["containerStatuses"]
            .as_array()
            .and_then(|all| all.iter().find(|s| s["name"] == "verifier"));
        if let Some(terminated) = status.and_then(|s| s.pointer("/state/terminated")) {
            let exit_code = terminated["exitCode"]
                .as_i64()
                .and_then(|n| i32::try_from(n).ok())
                .ok_or_else(|| AdapterError::malformed("missing verifier exit code"))?;
            match pod["status"]["phase"].as_str() {
                Some("Unknown") => {
                    return Err(AdapterError::unavailable("verifier pod state unknown"))
                }
                Some("Failed") if exit_code == 0 => {
                    return Err(AdapterError::unavailable("verifier pod failed"))
                }
                Some("Succeeded" | "Failed") => {}
                _ => return Ok(None),
            }
            let message = terminated["message"].as_str().unwrap_or_default();
            return Ok(Some(SandboxResult {
                exit_code,
                message: message.to_owned(),
            }));
        }
        if matches!(
            pod["status"]["phase"].as_str(),
            Some("Failed" | "Succeeded" | "Unknown")
        ) {
            return Err(AdapterError::unavailable(
                "verifier pod stopped without a result",
            ));
        }
        Ok(None)
    }

    async fn worker_status(&self, claim_name: &str) -> AdapterResult<Option<WorkerClaimSummary>> {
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
                Ok(Some(parse_worker_claim(&raw)))
            }
            Err(err) if err.status_code() == Some(404) => Ok(None),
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

async fn check_k8s_status(resp: Response, path: &str) -> AdapterResult<Response> {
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
    let body = resp.bytes().await.unwrap_or_default();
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
    let mut pods_by_owner: BTreeMap<String, &Value> = BTreeMap::new();
    let mut pods_by_uid: BTreeMap<String, &Value> = BTreeMap::new();
    let mut warnings = Vec::new();

    for pod in raw_pods {
        let pod_name = pod
            .pointer("/metadata/name")
            .and_then(Value::as_str)
            .unwrap_or_default();
        if let Some(uid) = pod.pointer("/metadata/uid").and_then(Value::as_str) {
            pods_by_uid.insert(uid.to_owned(), pod);
        }
        if let Some(owners) = pod
            .pointer("/metadata/ownerReferences")
            .and_then(Value::as_array)
        {
            let pod_deleting = pod.pointer("/metadata/deletionTimestamp").is_some();
            for owner in owners {
                if owner.get("kind").and_then(Value::as_str) == Some("Sandbox") {
                    if let Some(name) = owner.get("name").and_then(Value::as_str) {
                        let replace = match pods_by_owner.get(name) {
                            None => true,
                            Some(existing) => {
                                let existing_deleting =
                                    existing.pointer("/metadata/deletionTimestamp").is_some();
                                existing_deleting && !pod_deleting
                            }
                        };
                        if replace {
                            pods_by_owner.insert(name.to_owned(), pod);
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
            .unwrap_or_default()
            .to_owned();
        if name.is_empty() {
            continue;
        }
        let ann = |key: &str| {
            sb.pointer("/metadata/annotations")
                .and_then(|a| a.get(key))
                .and_then(Value::as_str)
                .map(ToOwned::to_owned)
        };
        let initial_uid = ann("buzz.block.xyz/initial-pod-uid");
        let pod = pods_by_owner.get(&name).copied().or_else(|| {
            initial_uid
                .as_deref()
                .and_then(|u| pods_by_uid.get(u).copied())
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
            let agent_cs = p
                .pointer("/status/containerStatuses")
                .and_then(Value::as_array)
                .and_then(|arr| {
                    arr.iter()
                        .find(|c| {
                            c.get("name").and_then(Value::as_str) == Some(AGENT_CONTAINER_NAME)
                        })
                        .or_else(|| arr.first())
                });
            let (cstate, wreason) = match agent_cs.and_then(|c| c.get("state")) {
                Some(st) if st.get("running").is_some() => (Some("running".to_owned()), None),
                Some(st) if st.get("terminated").is_some() => (
                    Some("terminated".to_owned()),
                    st.pointer("/terminated/reason")
                        .and_then(Value::as_str)
                        .map(ToOwned::to_owned),
                ),
                Some(st) if st.get("waiting").is_some() => (
                    Some("waiting".to_owned()),
                    st.pointer("/waiting/reason")
                        .and_then(Value::as_str)
                        .map(ToOwned::to_owned),
                ),
                _ => (None, None),
            };
            (pname, phase, cstate, wreason, node)
        } else {
            (None, None, None, None, None)
        };

        let checkpoint_source = ann("buzz.block.xyz/checkpoint-source");
        if checkpoint_source.as_deref() == Some("quarantine") {
            warnings.push(format!("sandbox/{name}: checkpoint quarantined"));
        }

        sandboxes.push(SandboxSummary {
            name,
            session_id: ann("buzz.block.xyz/session-id"),
            channel_id: ann("buzz.block.xyz/channel-id"),
            thread_root: ann("buzz.block.xyz/thread-root"),
            agent_pubkey: ann("buzz.block.xyz/agent-pubkey-full"),
            lifecycle: ann("buzz.block.xyz/lifecycle"),
            ended_reason: ann("buzz.block.xyz/ended-reason"),
            checkpoint: ann("buzz.block.xyz/checkpoint"),
            checkpoint_source,
            pod_name,
            pod_phase,
            container_state,
            waiting_reason,
            node_name,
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
    if !has_pods_quota {
        quotas.pods_used = raw_pods
            .iter()
            .filter(|p| {
                !matches!(
                    p.pointer("/status/phase").and_then(Value::as_str),
                    Some("Succeeded" | "Failed")
                )
            })
            .count() as u64;
    }

    ClusterSnapshot {
        namespace: namespace.to_owned(),
        collected_at,
        quotas,
        sandboxes,
        worker_claims,
        gate,
        warnings,
    }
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
        deleting: claim.pointer("/metadata/deletionTimestamp").is_some(),
    }
}

fn parse_resource_quotas(raw_quotas: &[Value]) -> (ClusterQuotaSummary, bool) {
    let mut summary = ClusterQuotaSummary::default();
    let mut has_pods_quota = false;
    for rq in raw_quotas {
        let hard = rq.pointer("/status/hard").and_then(Value::as_object);
        let used = rq.pointer("/status/used").and_then(Value::as_object);
        let read_u64 =
            |map: Option<&serde_json::Map<String, Value>>, keys: &[&str]| -> Option<u64> {
                let m = map?;
                for k in keys {
                    if let Some(raw) = m.get(*k).and_then(Value::as_str) {
                        if let Some(n) = parse_k8s_quantity_int(raw) {
                            return Some(n);
                        }
                    }
                }
                None
            };
        if let Some(h) = read_u64(hard, &["count/sandboxes.agents.x-k8s.io"]) {
            summary.sandboxes_hard = Some(summary.sandboxes_hard.map_or(h, |prev| prev.min(h)));
        }
        if let Some(u) = read_u64(used, &["count/sandboxes.agents.x-k8s.io"]) {
            summary.sandboxes_used = summary.sandboxes_used.max(u);
        }
        if let Some(h) = read_u64(hard, &["count/sandboxclaims.extensions.agents.x-k8s.io"]) {
            summary.worker_claims_hard =
                Some(summary.worker_claims_hard.map_or(h, |prev| prev.min(h)));
        }
        if let Some(u) = read_u64(used, &["count/sandboxclaims.extensions.agents.x-k8s.io"]) {
            summary.worker_claims_used = summary.worker_claims_used.max(u);
        }
        if let Some(h) = read_u64(hard, &["pods", "count/pods"]) {
            summary.pods_hard = Some(summary.pods_hard.map_or(h, |prev| prev.min(h)));
            has_pods_quota = true;
        }
        if let Some(u) = read_u64(used, &["pods", "count/pods"]) {
            summary.pods_used = summary.pods_used.max(u);
            has_pods_quota = true;
        }
        for key in ["limits.memory", "requests.memory", "memory"] {
            let h = hard
                .and_then(|m| m.get(key))
                .and_then(Value::as_str)
                .and_then(parse_k8s_quantity_int);
            let u = used
                .and_then(|m| m.get(key))
                .and_then(Value::as_str)
                .and_then(parse_k8s_quantity_int);
            if h.is_some() || u.is_some() {
                if let Some(hv) = h {
                    summary.memory_hard_bytes =
                        Some(summary.memory_hard_bytes.map_or(hv, |prev| prev.min(hv)));
                }
                if let Some(uv) = u {
                    summary.memory_used_bytes =
                        Some(summary.memory_used_bytes.map_or(uv, |prev| prev.max(uv)));
                }
                break;
            }
        }
        for key in ["requests.cpu", "limits.cpu", "cpu"] {
            let h = hard
                .and_then(|m| m.get(key))
                .and_then(Value::as_str)
                .and_then(parse_k8s_cpu_millicores);
            let u = used
                .and_then(|m| m.get(key))
                .and_then(Value::as_str)
                .and_then(parse_k8s_cpu_millicores);
            if h.is_some() || u.is_some() {
                if let Some(hv) = h {
                    summary.cpu_hard_millicores =
                        Some(summary.cpu_hard_millicores.map_or(hv, |prev| prev.min(hv)));
                }
                if let Some(uv) = u {
                    summary.cpu_used_millicores =
                        Some(summary.cpu_used_millicores.map_or(uv, |prev| prev.max(uv)));
                }
                break;
            }
        }
    }
    (summary, has_pods_quota)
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

/// Parse Kubernetes CPU quantities into millicores (`250m` -> 250, `4` -> 4000, `1.5` -> 1500).
pub fn parse_k8s_cpu_millicores(raw: &str) -> Option<u64> {
    let s = raw.trim();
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
        assert!(snap.has_primary_capacity());
        assert!(snap.has_worker_capacity());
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
    async fn sandbox_claim_uses_only_dedicated_template_and_reads_verifier_termination() {
        let request = serde_json::from_value(json!({
            "head":"a".repeat(40),"base":"b".repeat(40),"repository":"example/demo",
            "stage_hash":"c".repeat(64),"profile_hash":"d".repeat(64),"token":"secret"
        }))
        .unwrap();
        let task = SandboxTask::new(&request).unwrap();
        let claim = format!("/{}/namespaces/test/sandboxclaims", WORKER_CLAIM_API_GROUP);
        let deadline = OffsetDateTime::now_utc() + time::Duration::hours(2);
        let current = json!({
            "metadata":{"name":format!("worker-{}",task.task_id),"labels":{WORKER_TASK_LABEL:task.task_id}},
            "spec":{"lifecycle":{"shutdownTime":deadline.format(&Rfc3339).unwrap()}},
            "status":{"sandbox":{"name":"isolated"}}
        });
        let app = Router::new()
            .route(&claim, axum::routing::post(|Json(body):Json<Value>| async move {
                assert_eq!(body["spec"]["warmPoolRef"]["name"], "check-only");
                assert!(body["spec"]["sandboxTemplateRef"].is_null());
                assert_eq!(body["spec"]["env"][0]["containerName"],"verifier");
                assert_eq!(body["spec"]["additionalPodMetadata"]["labels"][VERIFIER_TASK_LABEL],
                    body["metadata"]["labels"][WORKER_TASK_LABEL]);
                assert_eq!(body["spec"]["env"].as_array().unwrap().len(), 1);
                assert_eq!(body["spec"]["env"][0]["name"],"ORDER_UP_VERIFY");
                assert!(!body.to_string().contains("secret"));
                Json(body)
            }))
            .route(&format!("{claim}/worker-{}",task.task_id),get(move || async move {Json(current)}))
            .route("/api/v1/namespaces/test/pods",get(||async {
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
            .spawn_verifier(DEFAULT_WORKER_POOL, &task, deadline)
            .await
            .is_err());
        let handle = client
            .spawn_verifier("check-only", &task, deadline)
            .await
            .unwrap();
        let result = client.verifier_result(&handle).await.unwrap().unwrap();
        assert_eq!(result.exit_code, 20);
        assert_eq!(result.message, "failed");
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
}
