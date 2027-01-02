//! Buzz relay adapter for running OrderUp alongside a hosted Paseo daemon.
//!
//! Respects Buzz's core invariants:
//! - The relay is the only way into a Sandbox (no `kubectl exec`, SSH, or direct sockets).
//! - The Paseo daemon stays read-only on Git/GitHub while remote Buzz Sandboxes write,
//!   sign commits, push branches, and reply in their Buzz thread.
//! - Uses the `buzz` CLI (`--format json`) already installed in `paseo-daemon`, inheriting
//!   `BUZZ_RELAY_URL`, `BUZZ_PRIVATE_KEY`, `BUZZ_PASEO_OWNER`, and `BUZZ_AUTH_TAG`.

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
#[cfg(any(test, feature = "test-support"))]
use std::sync::Mutex;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use tokio::sync::watch;
use uuid::Uuid;

use crate::command::{run_checked, CommandRunner, CommandSpec};
use crate::error::{AdapterError, AdapterResult};
use crate::github::parse_pr_ref;
use crate::notify::{Capability, Notification, NotifyChannel};
use crate::paseo::{
    AgentInspection, AgentLogs, FindSessionQuery, LaunchCoderRequest, LaunchReviewRequest,
    ObserveReviewQuery, ObservedSession, Paseo, ProviderFailure, ProviderInfo, ProviderModel,
    RemoteCandidateRef, ReviewInventoryEntry,
};

pub const DEFAULT_BUZZ_CLI: &str = "/usr/local/bin/buzz";
pub const DEFAULT_JOB_RECEIVER_CLI: &str = "/usr/local/bin/buzz-job-receiver";
pub const CODER_RESULT_FENCE: &str = "order-up-result";
pub const REVIEW_RESULT_FENCE: &str = "order-up-review";
pub const JOB_BIND_MARKER_PREFIX: &str = "<!-- order-up-bind:";
pub const JOB_BIND_MARKER_SUFFIX: &str = " -->";
/// Exact second-line marker emitted only on authorized, verified direct
/// checkpoint recovery launches so hosted `buzz acp-bridge` knows to perform
/// a `resolve_checkpoint` lookup before signing. Carries no routing authority.
pub const JOB_CHECKPOINT_MARKER: &str = "<!-- order-up-checkpoint-v1 -->";
pub const MAX_JOB_EVENT_LIFETIME_SECS: u64 = 24 * 60 * 60;
const DEFAULT_JOB_EVENT_LIFETIME_SECS: u64 = 4 * 60 * 60;
const DEFAULT_JOB_BIND_TIMEOUT_SECS: u64 = 60;
const MAX_SCOPE_ID_BYTES: usize = 128;
const MAX_BUZZ_BINDINGS: usize = 4096;
const MAX_MANAGER_RESPONSE_BYTES: usize = 256 * 1024;

/// Optional pre-launch job-event binding settings for scoped worker telemetry.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BuzzJobEventsConfig {
    /// Path to the `buzz-job-receiver` executable (controller-only).
    #[serde(default = "default_job_receiver_cli")]
    pub receiver_cli_path: PathBuf,
    /// Controller-private `0700` grant issuance store shared with `buzz-job-receiver serve`.
    #[serde(default)]
    pub state_dir: PathBuf,
    /// Path to the controller job-event signing key file (`0400`/`0600`).
    #[serde(default)]
    pub key_file: PathBuf,
    /// Exact WebSocket URL of the Buzz relay (`ws://` or `wss://`, no credentials/query).
    #[serde(default)]
    pub relay_url: String,
    /// Optional internal dial address override for the relay.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub relay_addr: Option<String>,
    /// 64-hex Nostr public key of the sandbox manager that accepts `Op::JobBind`.
    #[serde(default)]
    pub manager_pubkey: String,
    /// 64-hex Nostr public key of the developer chat owner.
    #[serde(default)]
    pub chat_owner_pubkey: String,
    /// Developer Kubernetes namespace for the bound sandboxes.
    #[serde(default)]
    pub namespace: String,
    /// Signed grant lifetime in seconds (`1..=86400`, default 4h).
    #[serde(default = "default_job_event_lifetime_secs")]
    pub lifetime_secs: u64,
    /// Enable per-launch tool isolation on bound sandboxes (default `true`).
    #[serde(default = "default_job_event_isolated")]
    pub isolated: bool,
    /// Subprocess timeout in seconds for `buzz-job-receiver bind` (default 60s).
    #[serde(default = "default_job_bind_timeout_secs")]
    pub timeout_secs: u64,
    /// Optional base URL of the in-cluster `buzz-sandbox-manager` HTTP jobs API
    /// (e.g. `http://buzz-sandbox-manager.buzz-sandbox-manager.svc.cluster.local:8081`).
    /// When set, the `/api/v1/job-events/bind-thread` callback starts the job through
    /// `POST /v1/jobs/start` on the real thread root instead of `buzz-job-receiver bind`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sandbox_manager_url: Option<String>,
    /// Path to the rotating bearer token file for `sandbox_manager_url` (read per call).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sandbox_manager_token_file: Option<PathBuf>,
    /// Direct HTTP job-event ingest endpoint on `order-up-server`
    /// (e.g. `http://order-up-server.buzz-paseo.svc.cluster.local:8741/api/v1/job-events`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ingest_url: Option<String>,
    /// Optional developer identifier sent to `POST /v1/jobs/start` (defaults to `ControllerConfig.owner`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub developer: Option<String>,
    /// Opt-in rollout gate for sending `recovery: {"mode":"checkpoint"}` on
    /// `POST /v1/jobs/start` for already-authorized verified Buzz S3 checkpoint
    /// resumes on the same `(channel_id, thread_root)`. Defaults to `false` so
    /// older `buzz-sandbox-reaper` deployments remain wire-compatible.
    #[serde(default)]
    pub sandbox_checkpoint_recovery: bool,
}

fn default_job_receiver_cli() -> PathBuf {
    PathBuf::from(DEFAULT_JOB_RECEIVER_CLI)
}

const fn default_job_event_lifetime_secs() -> u64 {
    DEFAULT_JOB_EVENT_LIFETIME_SECS
}

const fn default_job_event_isolated() -> bool {
    true
}

const fn default_job_bind_timeout_secs() -> u64 {
    DEFAULT_JOB_BIND_TIMEOUT_SECS
}

impl BuzzJobEventsConfig {
    /// Returns `true` when direct `buzz-sandbox-manager` HTTP job startup is configured.
    pub fn uses_direct_sandbox_manager(&self) -> bool {
        self.sandbox_manager_url
            .as_deref()
            .is_some_and(|u| !u.trim().is_empty())
    }

    /// Whether a direct HTTP launch should Nostr-sign a `ScopeGrant` through
    /// `buzz-job-receiver issue`. Direct HTTP jobs already authenticate with the
    /// manager bearer token and a scoped `ingest_token`, so signing happens only
    /// when an operator explicitly configures both `key_file` and `state_dir`.
    pub fn signs_direct_jobs(&self) -> bool {
        !self.key_file.as_os_str().is_empty() && !self.state_dir.as_os_str().is_empty()
    }

    pub fn validate(&self) -> AdapterResult<()> {
        if self.lifetime_secs == 0 || self.lifetime_secs > MAX_JOB_EVENT_LIFETIME_SECS {
            return Err(AdapterError::refused(
                None,
                format!(
                    "job_events lifetime_secs must be 1..={MAX_JOB_EVENT_LIFETIME_SECS}, got {}",
                    self.lifetime_secs
                ),
            ));
        }

        if let Some(ref ingest) = self.ingest_url {
            if !is_valid_http_url(ingest) {
                return Err(AdapterError::refused(
                    None,
                    format!("Invalid job_events ingest_url: {ingest}"),
                ));
            }
        }

        if self.sandbox_checkpoint_recovery && !self.uses_direct_sandbox_manager() {
            return Err(AdapterError::refused(
                None,
                "job_events sandbox_checkpoint_recovery requires sandbox_manager_url",
            ));
        }

        if let Some(ref manager_url) = self.sandbox_manager_url {
            if self.key_file.as_os_str().is_empty() != self.state_dir.as_os_str().is_empty() {
                return Err(AdapterError::refused(
                    None,
                    "direct grant signing requires both key_file and state_dir",
                ));
            }
            if !is_valid_http_url(manager_url) {
                return Err(AdapterError::refused(
                    None,
                    format!("Invalid job_events sandbox_manager_url: {manager_url}"),
                ));
            }
            if self
                .sandbox_manager_token_file
                .as_deref()
                .is_none_or(|p| p.as_os_str().is_empty())
            {
                return Err(AdapterError::refused(
                    None,
                    "job_events sandbox_manager_token_file is required when sandbox_manager_url is set",
                ));
            }
            if self
                .ingest_url
                .as_deref()
                .is_none_or(|u| u.trim().is_empty())
            {
                return Err(AdapterError::refused(
                    None,
                    "job_events ingest_url is required when sandbox_manager_url is set",
                ));
            }
            let signed = self.signs_direct_jobs();
            if (signed || !self.relay_url.is_empty()) && !is_valid_ws_relay_url(&self.relay_url) {
                return Err(AdapterError::refused(
                    None,
                    "job_events relay_url must be a clean ws or wss endpoint",
                ));
            }
            if !self.manager_pubkey.trim().is_empty() && !is_hex64(&self.manager_pubkey) {
                return Err(AdapterError::refused(
                    None,
                    "job_events manager_pubkey must be 64 lowercase hex characters",
                ));
            }
            if (signed || !self.chat_owner_pubkey.is_empty()) && !is_hex64(&self.chat_owner_pubkey)
            {
                return Err(AdapterError::refused(
                    None,
                    "job_events chat_owner_pubkey must be 64 lowercase hex characters",
                ));
            }
            if (signed || !self.namespace.is_empty()) && !is_valid_k8s_namespace(&self.namespace) {
                return Err(AdapterError::refused(
                    None,
                    format!(
                        "Invalid job_events Kubernetes namespace: {}",
                        self.namespace
                    ),
                ));
            }
            return Ok(());
        }

        if !is_valid_ws_relay_url(&self.relay_url) {
            return Err(AdapterError::refused(
                None,
                format!("Invalid job_events relay_url: {}", self.relay_url),
            ));
        }
        if !is_hex64(&self.manager_pubkey) {
            return Err(AdapterError::refused(
                None,
                "job_events manager_pubkey must be 64 lowercase hex characters",
            ));
        }
        if !is_hex64(&self.chat_owner_pubkey) {
            return Err(AdapterError::refused(
                None,
                "job_events chat_owner_pubkey must be 64 lowercase hex characters",
            ));
        }
        if self.manager_pubkey == self.chat_owner_pubkey {
            return Err(AdapterError::refused(
                None,
                "job_events manager_pubkey and chat_owner_pubkey must be distinct",
            ));
        }
        if !is_valid_k8s_namespace(&self.namespace) {
            return Err(AdapterError::refused(
                None,
                format!(
                    "Invalid job_events Kubernetes namespace: {}",
                    self.namespace
                ),
            ));
        }
        if self.state_dir.as_os_str().is_empty() || self.key_file.as_os_str().is_empty() {
            return Err(AdapterError::refused(
                None,
                "job_events state_dir and key_file must be non-empty paths",
            ));
        }
        Ok(())
    }

    pub fn bind_timeout(&self) -> Duration {
        Duration::from_secs(self.timeout_secs.clamp(15, 300))
    }
}

/// Controller-trusted inputs passed to `buzz-job-receiver bind`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JobBindInput<'a> {
    pub producer: &'a str,
    pub channel_id: &'a str,
    pub thread_root: &'a str,
    pub repository: &'a str,
    pub attempt_number: u32,
    pub kitchen: &'a str,
    pub run: &'a str,
    pub session: &'a str,
    pub attempt: &'a str,
    pub project: &'a str,
    pub read_only: bool,
    pub review_pr: Option<&'a DirectReviewPrPin>,
}

/// Format an opaque single-use correlation marker prepended to a hosted Paseo prompt
/// so `buzz acp-bridge` can call back to `order-up-server` before publishing the mention.
pub fn format_job_bind_marker(nonce: &str) -> String {
    format!("{JOB_BIND_MARKER_PREFIX}{nonce}{JOB_BIND_MARKER_SUFFIX}")
}

/// The bridge consumes a binding marker only at the start of the message, and
/// an optional checkpoint marker on line 2. Keep both opaque marker lines
/// intact before the worker header when adding transport-specific context.
pub(crate) fn with_worker_header(body: &str, header: &str) -> String {
    if body.starts_with(JOB_BIND_MARKER_PREFIX) {
        return match body.split_once('\n') {
            Some((marker, rest)) => match rest.split_once('\n') {
                Some((second, tail)) if second == JOB_CHECKPOINT_MARKER => {
                    format!("{marker}\n{second}\n{header}\n{tail}")
                }
                None if rest == JOB_CHECKPOINT_MARKER => {
                    format!("{marker}\n{rest}\n{header}")
                }
                _ => format!("{marker}\n{header}\n{rest}"),
            },
            None => format!("{body}\n{header}"),
        };
    }
    format!("{header}\n{body}")
}

/// Check whether `value` matches the NIP-JE `ScopeIds` character and length rules.
pub fn is_valid_scope_id(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= MAX_SCOPE_ID_BYTES
        && value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'.' | b'-'))
}

/// Produce a valid NIP-JE `ScopeIds.project` identifier from a target ID or repository slug.
pub fn sanitize_scope_project(target_id: Option<&str>, repository: &str) -> String {
    if let Some(tid) = target_id.map(str::trim).filter(|s| is_valid_scope_id(s)) {
        return tid.to_owned();
    }
    let cleaned: String = repository
        .trim()
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || matches!(c, '_' | '.' | '-') {
                c
            } else {
                '-'
            }
        })
        .take(MAX_SCOPE_ID_BYTES)
        .collect();
    let trimmed = cleaned.trim_matches('-');
    if is_valid_scope_id(trimmed) {
        trimmed.to_owned()
    } else {
        "project".to_owned()
    }
}

/// Check whether `repo` is a clean `owner/repository` slug.
pub fn is_valid_repository(repo: &str) -> bool {
    let Some((owner, name)) = repo.split_once('/') else {
        return false;
    };
    !owner.is_empty()
        && !name.is_empty()
        && !name.contains('/')
        && !repo.chars().any(char::is_whitespace)
        && repo.len() <= 200
        && owner
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
}

/// Check whether `ns` is a valid Kubernetes DNS label namespace name.
pub fn is_valid_k8s_namespace(ns: &str) -> bool {
    !ns.is_empty()
        && ns.len() <= 63
        && !ns.starts_with('-')
        && !ns.ends_with('-')
        && ns
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
}

/// Check whether `raw` is a clean `ws://` or `wss://` relay endpoint without credentials/query.
pub fn is_valid_ws_relay_url(raw: &str) -> bool {
    if raw.len() > 2048 || raw.chars().any(char::is_whitespace) {
        return false;
    }
    let Ok(parsed) = url::Url::parse(raw) else {
        return false;
    };
    matches!(parsed.scheme(), "ws" | "wss")
        && parsed.host_str().is_some()
        && parsed.username().is_empty()
        && parsed.password().is_none()
        && parsed.query().is_none()
        && parsed.fragment().is_none()
}

/// Check whether `raw` is a clean `http://` or `https://` endpoint without embedded credentials,
/// query parameters, or fragments.
pub fn is_valid_http_url(raw: &str) -> bool {
    if raw.len() > 2048 || raw.chars().any(char::is_whitespace) {
        return false;
    }
    let Ok(parsed) = url::Url::parse(raw) else {
        return false;
    };
    matches!(parsed.scheme(), "http" | "https")
        && parsed.host_str().is_some()
        && parsed.username().is_empty()
        && parsed.password().is_none()
        && parsed.query().is_none()
        && parsed.fragment().is_none()
}

const MAX_MANAGER_TOKEN_BYTES: usize = 4096;

/// Scope identifiers for a direct sandbox manager job launch (`ScopeIds` wire format).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DirectJobScope {
    pub kitchen: String,
    pub run: String,
    pub session: String,
    pub attempt: String,
    pub project: String,
}

/// Exact PR checked out by the controller for a direct revision job.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DirectPrRevision {
    pub number: u64,
    pub branch: String,
    pub head: String,
}

/// Controller-pinned read-only PR review target for `POST /v1/jobs/start` and `Op::JobBind`.
/// Matches `buzz-sandbox-reaper`'s `job_binding::ReviewPrPin` contract (`number > 0`,
/// exact 40-char lowercase hex `expected_sha`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DirectReviewPrPin {
    pub number: u64,
    pub expected_sha: String,
}

impl DirectReviewPrPin {
    pub fn new(number: u64, expected_sha: &str) -> Option<Self> {
        if !(1..10_000_000_000).contains(&number)
            || expected_sha.len() != 40
            || !expected_sha.bytes().all(|b| b.is_ascii_hexdigit())
        {
            return None;
        }
        Some(Self {
            number,
            expected_sha: expected_sha.to_ascii_lowercase(),
        })
    }

    pub fn is_valid(&self) -> bool {
        (1..10_000_000_000).contains(&self.number)
            && self.expected_sha.len() == 40
            && self
                .expected_sha
                .bytes()
                .all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
    }
}

/// Controller-trusted job-event payload for `POST /v1/jobs/start`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DirectJobEventsSpec {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub grant: Option<Vec<String>>,
    pub scope: DirectJobScope,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub repository: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ingest_url: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ingest_token: Option<String>,
    #[serde(default)]
    pub allow_open_revision: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub revision: Option<DirectPrRevision>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub read_only: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub review_pr: Option<DirectReviewPrPin>,
    #[serde(default = "default_job_event_isolated")]
    pub isolated: bool,
}

/// Recovery mode for resuming an ended job Sandbox on the same `(channel_id, thread_root)`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum DirectJobRecoveryMode {
    Checkpoint,
    Fresh,
}

/// Explicit recovery directive for `POST /v1/jobs/start` matching
/// `buzz-sandbox-reaper`'s `DirectJobRecovery` contract.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DirectJobRecovery {
    pub mode: DirectJobRecoveryMode,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ended_before: Option<i64>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub unless_stopped: bool,
}

impl DirectJobRecovery {
    /// Request checkpoint recovery of an ended job Sandbox on the same thread.
    pub const fn checkpoint() -> Self {
        Self {
            mode: DirectJobRecoveryMode::Checkpoint,
            ended_before: None,
            unless_stopped: false,
        }
    }

    /// Validate recovery directive invariants at the direct-job boundary.
    pub fn validate(&self) -> AdapterResult<()> {
        if let Some(ts) = self.ended_before {
            if ts <= 0 {
                return Err(AdapterError::refused(
                    None,
                    "direct job recovery ended_before must be a positive Unix timestamp",
                ));
            }
        }
        Ok(())
    }
}

/// Verified prior-attempt checkpoint identity carried alongside
/// `recovery.mode = "checkpoint"` on `POST /v1/jobs/start`.
///
/// Keeps `job_events.scope` and telemetry bound to the new attempt while
/// giving `buzz-sandbox-manager` the verified prior attempt proof to match
/// against the tombstoned Sandbox.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DirectJobCheckpointSource {
    pub session: String,
    pub attempt: String,
    pub checkpoint_key: String,
}

impl DirectJobCheckpointSource {
    /// Validate prior-attempt proof against the new attempt's `job_events.scope`.
    pub fn validate(&self, new_scope: &DirectJobScope) -> AdapterResult<()> {
        if !is_valid_scope_id(&self.session) {
            return Err(AdapterError::refused(
                None,
                "direct job checkpoint_source.session must be a valid scope identifier",
            ));
        }
        if self.session == new_scope.session {
            return Err(AdapterError::refused(
                None,
                "direct job checkpoint_source.session must differ from the new attempt session",
            ));
        }
        let prior_attempt: u64 = self.attempt.parse().map_err(|_| {
            AdapterError::refused(
                None,
                "direct job checkpoint_source.attempt must be a positive integer string",
            )
        })?;
        if prior_attempt == 0 || self.attempt != prior_attempt.to_string() {
            return Err(AdapterError::refused(
                None,
                "direct job checkpoint_source.attempt must be a canonical positive integer string",
            ));
        }
        let new_attempt: u64 = new_scope.attempt.parse().map_err(|_| {
            AdapterError::refused(
                None,
                "direct job scope.attempt must be a positive integer string for checkpoint recovery",
            )
        })?;
        if new_scope.attempt != new_attempt.to_string()
            || prior_attempt.checked_add(1) != Some(new_attempt)
        {
            return Err(AdapterError::refused(
                None,
                "direct job checkpoint recovery must target the immediate next attempt",
            ));
        }
        let key = self.checkpoint_key.trim();
        if key != self.checkpoint_key
            || key.is_empty()
            || key.len() > 512
            || key == "missing"
            || key == "unconfigured"
            || key.starts_with('/')
            || key.contains("..")
            || key.chars().any(|c| c.is_control() || c.is_whitespace())
        {
            return Err(AdapterError::refused(
                None,
                "direct job checkpoint_source.checkpoint_key is invalid",
            ));
        }
        Ok(())
    }
}

/// Request body for `POST /v1/jobs/start` on `buzz-sandbox-manager`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DirectJobStartRequest {
    pub developer: String,
    pub agent_pubkey: String,
    pub channel_id: String,
    pub thread_root: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub relay_url: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub auth_tag: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner_pubkey: Option<String>,
    pub job_events: DirectJobEventsSpec,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub env: BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub recovery: Option<DirectJobRecovery>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub checkpoint_source: Option<DirectJobCheckpointSource>,
}

/// Response body from `POST /v1/jobs/start`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DirectJobStartResponse {
    pub ok: bool,
    pub sandbox_name: String,
    pub namespace: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pod_uid: Option<String>,
}

/// Request body for `POST /v1/jobs/stop` on `buzz-sandbox-manager`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DirectJobStopRequest {
    pub developer: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sandbox_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub agent_pubkey: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub channel_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub thread_root: Option<String>,
}

/// Response body from `POST /v1/jobs/stop`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DirectJobStopResponse {
    pub ok: bool,
    pub sandbox_name: String,
    pub namespace: String,
    pub state: String,
}

/// Client for direct in-cluster `buzz-sandbox-manager` HTTP job lifecycle calls
/// (`POST /v1/jobs/start` and `POST /v1/jobs/stop`).
#[async_trait]
pub trait DirectSandboxManagerClient: Send + Sync {
    async fn start_job(&self, req: &DirectJobStartRequest)
        -> AdapterResult<DirectJobStartResponse>;

    async fn stop_job(&self, req: &DirectJobStopRequest) -> AdapterResult<DirectJobStopResponse>;
}

/// Reqwest-backed HTTP implementation of [`DirectSandboxManagerClient`] that
/// reloads its rotating bearer token file on every call and fails closed on
/// invalid inputs, non-2xx responses, or `ok != true`.
#[derive(Debug, Clone)]
pub struct HttpDirectSandboxManagerClient {
    base_url: String,
    token_file: PathBuf,
    timeout: Duration,
    http: reqwest::Client,
}

impl HttpDirectSandboxManagerClient {
    pub fn new(base_url: &str, token_file: PathBuf, timeout: Duration) -> AdapterResult<Self> {
        let trimmed = base_url.trim().trim_end_matches('/');
        if !is_valid_http_url(trimmed) {
            return Err(AdapterError::refused(
                None,
                format!("Invalid sandbox_manager_url: {base_url}"),
            ));
        }
        if token_file.as_os_str().is_empty() {
            return Err(AdapterError::refused(
                None,
                "sandbox_manager_token_file must be a non-empty path",
            ));
        }
        let http = reqwest::Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .timeout(timeout)
            .build()
            .map_err(|err| {
                AdapterError::unavailable(format!(
                    "failed to build direct sandbox manager HTTP client: {err}"
                ))
            })?;
        Ok(Self {
            base_url: trimmed.to_owned(),
            token_file,
            timeout,
            http,
        })
    }

    async fn read_bearer_header(&self) -> AdapterResult<reqwest::header::HeaderValue> {
        let path = self.token_file.clone();
        let raw = tokio::task::spawn_blocking(move || read_bearer_token_file(&path))
            .await
            .map_err(|err| {
                AdapterError::unavailable(format!(
                    "failed to join sandbox manager token reader task: {err}"
                ))
            })??;
        let mut header =
            reqwest::header::HeaderValue::from_str(&format!("Bearer {raw}")).map_err(|_| {
                AdapterError::refused(
                    None,
                    "sandbox_manager_token_file contains invalid header bytes",
                )
            })?;
        header.set_sensitive(true);
        Ok(header)
    }

    fn validate_start_request(req: &DirectJobStartRequest) -> AdapterResult<()> {
        if req.developer.trim().is_empty() || req.developer.chars().any(char::is_control) {
            return Err(AdapterError::refused(
                None,
                "direct job start developer must be a non-empty printable string",
            ));
        }
        if !is_hex64(&req.agent_pubkey) {
            return Err(AdapterError::refused(
                None,
                "direct job start agent_pubkey must be 64 lowercase hex characters",
            ));
        }
        if Uuid::parse_str(req.channel_id.trim()).is_err() {
            return Err(AdapterError::refused(
                None,
                format!(
                    "Invalid direct job start channel_id UUID: {}",
                    req.channel_id
                ),
            ));
        }
        if !is_hex64(&req.thread_root) {
            return Err(AdapterError::refused(
                None,
                "direct job start thread_root must be 64 lowercase hex characters",
            ));
        }
        if let Some(ref relay) = req.relay_url {
            if !is_valid_ws_relay_url(relay) {
                return Err(AdapterError::refused(
                    None,
                    format!("Invalid direct job start relay_url: {relay}"),
                ));
            }
        }
        if let Some(ref owner_pk) = req.owner_pubkey {
            if !is_hex64(owner_pk) {
                return Err(AdapterError::refused(
                    None,
                    "direct job start owner_pubkey must be 64 lowercase hex characters",
                ));
            }
        }
        for (label, value) in [
            ("kitchen", req.job_events.scope.kitchen.as_str()),
            ("run", req.job_events.scope.run.as_str()),
            ("session", req.job_events.scope.session.as_str()),
            ("attempt", req.job_events.scope.attempt.as_str()),
            ("project", req.job_events.scope.project.as_str()),
        ] {
            if !is_valid_scope_id(value) {
                return Err(AdapterError::refused(
                    None,
                    format!("Invalid direct job start scope.{label}: {value}"),
                ));
            }
        }
        if let Some(ref repo) = req.job_events.repository {
            if !is_valid_repository(repo) {
                return Err(AdapterError::refused(
                    None,
                    format!("Invalid direct job start repository: {repo}"),
                ));
            }
        }
        if let Some(ref ingest) = req.job_events.ingest_url {
            if !is_valid_http_url(ingest) {
                return Err(AdapterError::refused(
                    None,
                    format!("Invalid direct job start ingest_url: {ingest}"),
                ));
            }
        }
        if req.job_events.read_only
            && (!req.job_events.isolated
                || req.job_events.allow_open_revision
                || req.job_events.revision.is_some()
                || req.job_events.repository.is_none())
        {
            return Err(AdapterError::refused(
                None,
                "read-only review direct job requires isolated=true, repository, and no write grants",
            ));
        }
        if let Some(ref pin) = req.job_events.review_pr {
            if !req.job_events.read_only || !pin.is_valid() {
                return Err(AdapterError::refused(
                    None,
                    "review_pr requires read_only=true and a valid PR number + 40-hex lowercase SHA",
                ));
            }
        }
        let has_http_ingest = req
            .job_events
            .ingest_url
            .as_deref()
            .is_some_and(|s| !s.trim().is_empty())
            && req
                .job_events
                .ingest_token
                .as_deref()
                .is_some_and(|s| !s.trim().is_empty());
        let has_nostr_grant = req.job_events.owner.as_deref().is_some_and(is_hex64)
            && req.job_events.grant.as_ref().is_some_and(|g| !g.is_empty());
        if req.job_events.read_only && !has_nostr_grant {
            return Err(AdapterError::refused(
                None,
                "read-only Git review requires the controller owner and signed job grant",
            ));
        }
        if !has_http_ingest && !has_nostr_grant {
            return Err(AdapterError::refused(
                None,
                "direct job start requires either (ingest_url + ingest_token) or (owner + grant)",
            ));
        }
        if let Some(ref recovery) = req.recovery {
            recovery.validate()?;
            if req.job_events.read_only {
                return Err(AdapterError::refused(
                    None,
                    "read-only review direct job must never request sandbox recovery",
                ));
            }
            if recovery.mode == DirectJobRecoveryMode::Checkpoint {
                let Some(ref source) = req.checkpoint_source else {
                    return Err(AdapterError::refused(
                        None,
                        "checkpoint recovery direct job requires verified checkpoint_source",
                    ));
                };
                source.validate(&req.job_events.scope)?;
            } else if req.checkpoint_source.is_some() {
                return Err(AdapterError::refused(
                    None,
                    "checkpoint_source is only permitted with recovery.mode=checkpoint",
                ));
            }
        } else if req.checkpoint_source.is_some() {
            return Err(AdapterError::refused(
                None,
                "checkpoint_source requires recovery.mode=checkpoint",
            ));
        }
        Ok(())
    }

    async fn post_json<Req: Serialize, Resp: for<'de> Deserialize<'de>>(
        &self,
        path: &str,
        operation: &str,
        body: &Req,
    ) -> AdapterResult<Resp> {
        let auth = self.read_bearer_header().await?;
        let url = format!("{}{path}", self.base_url);
        let mut resp = self
            .http
            .post(&url)
            .header(reqwest::header::AUTHORIZATION, auth)
            .json(body)
            .send()
            .await
            .map_err(|err| {
                if err.is_timeout() {
                    AdapterError::Timeout {
                        operation: operation.to_owned(),
                        timeout: self.timeout,
                    }
                } else {
                    AdapterError::unavailable(format!("{operation} transport error: {err}"))
                }
            })?;
        let status = resp.status();
        let status_code = status.as_u16();
        let mut raw_bytes = Vec::new();
        loop {
            let chunk = match resp.chunk().await {
                Ok(Some(chunk)) => chunk,
                Ok(None) => break,
                Err(err) => {
                    if !status.is_success() {
                        break;
                    }
                    return Err(if err.is_timeout() {
                        AdapterError::Timeout {
                            operation: operation.to_owned(),
                            timeout: self.timeout,
                        }
                    } else {
                        AdapterError::unavailable(format!("{operation} response error: {err}"))
                    });
                }
            };
            let remaining = MAX_MANAGER_RESPONSE_BYTES.saturating_sub(raw_bytes.len());
            if chunk.len() > remaining {
                if status.is_success() {
                    return Err(AdapterError::malformed(format!(
                        "{operation} response exceeded {MAX_MANAGER_RESPONSE_BYTES} bytes"
                    )));
                }
                raw_bytes.extend_from_slice(&chunk[..remaining]);
                break;
            }
            raw_bytes.extend_from_slice(&chunk);
        }
        if !status.is_success() {
            let raw_body = String::from_utf8_lossy(&raw_bytes);
            let parsed_err = serde_json::from_str::<Value>(&raw_body).ok();
            let code = parsed_err
                .as_ref()
                .and_then(|v| v.get("code").and_then(Value::as_str))
                .map(str::trim)
                .filter(|c| !c.is_empty());
            let reason = parsed_err
                .as_ref()
                .and_then(|v| v.get("error").and_then(Value::as_str).map(str::to_owned))
                .unwrap_or_else(|| {
                    let trimmed = raw_body.trim();
                    if trimmed.is_empty() {
                        format!("HTTP {status_code}")
                    } else {
                        trimmed.chars().take(256).collect()
                    }
                });
            let detail = match code {
                Some(code) => format!("{code}: {reason}"),
                None => reason,
            };
            if status.is_server_error() || status_code == 408 || status_code == 429 {
                return Err(AdapterError::unavailable_status(
                    status_code,
                    None,
                    format!("{operation} failed with HTTP {status_code}: {detail}"),
                ));
            }
            return Err(AdapterError::refused(
                Some(status_code),
                format!("{operation} refused with HTTP {status_code}: {detail}"),
            ));
        }
        serde_json::from_slice::<Resp>(&raw_bytes).map_err(|err| {
            AdapterError::malformed(format!("invalid {operation} response JSON: {err}"))
        })
    }
}

fn read_bearer_token_file(path: &Path) -> AdapterResult<String> {
    use std::io::Read;

    let file = std::fs::File::open(path).map_err(|err| {
        AdapterError::refused(
            None,
            format!(
                "failed to read sandbox_manager_token_file {}: {err}",
                path.display()
            ),
        )
    })?;
    let mut bytes = Vec::new();
    file.take((MAX_MANAGER_TOKEN_BYTES as u64).saturating_add(1))
        .read_to_end(&mut bytes)
        .map_err(|err| {
            AdapterError::refused(
                None,
                format!(
                    "failed to read sandbox_manager_token_file {}: {err}",
                    path.display()
                ),
            )
        })?;
    if bytes.len() > MAX_MANAGER_TOKEN_BYTES {
        return Err(AdapterError::refused(
            None,
            format!(
                "sandbox_manager_token_file {} exceeds {MAX_MANAGER_TOKEN_BYTES} bytes",
                path.display()
            ),
        ));
    }
    let text = String::from_utf8(bytes).map_err(|_| {
        AdapterError::refused(
            None,
            format!(
                "sandbox_manager_token_file {} is not valid UTF-8",
                path.display()
            ),
        )
    })?;
    let trimmed = text.trim();
    if trimmed.is_empty() || trimmed.chars().any(char::is_control) {
        return Err(AdapterError::refused(
            None,
            format!(
                "sandbox_manager_token_file {} is empty or contains control characters",
                path.display()
            ),
        ));
    }
    Ok(trimmed.to_owned())
}

#[async_trait]
impl DirectSandboxManagerClient for HttpDirectSandboxManagerClient {
    async fn start_job(
        &self,
        req: &DirectJobStartRequest,
    ) -> AdapterResult<DirectJobStartResponse> {
        Self::validate_start_request(req)?;
        let reply: DirectJobStartResponse = self
            .post_json("/v1/jobs/start", "direct sandbox manager start_job", req)
            .await?;
        if !reply.ok || reply.sandbox_name.trim().is_empty() || reply.namespace.trim().is_empty() {
            return Err(AdapterError::refused(
                None,
                "direct sandbox manager start_job did not confirm sandbox creation",
            ));
        }
        Ok(reply)
    }

    async fn stop_job(&self, req: &DirectJobStopRequest) -> AdapterResult<DirectJobStopResponse> {
        if req.developer.trim().is_empty() || req.developer.chars().any(char::is_control) {
            return Err(AdapterError::refused(
                None,
                "direct job stop developer must be a non-empty printable string",
            ));
        }
        let has_sandbox_name = req
            .sandbox_name
            .as_deref()
            .is_some_and(|s| !s.trim().is_empty());
        let has_thread_tuple = req
            .channel_id
            .as_deref()
            .is_some_and(|c| Uuid::parse_str(c.trim()).is_ok())
            && req.thread_root.as_deref().is_some_and(is_hex64);
        if !has_sandbox_name && !has_thread_tuple {
            return Err(AdapterError::refused(
                None,
                "direct job stop requires sandbox_name or (channel_id + thread_root)",
            ));
        }
        let reply: DirectJobStopResponse = self
            .post_json("/v1/jobs/stop", "direct sandbox manager stop_job", req)
            .await?;
        if !reply.ok {
            return Err(AdapterError::refused(
                None,
                "direct sandbox manager stop_job did not confirm stop",
            ));
        }
        Ok(reply)
    }
}

/// In-memory recording mock of [`DirectSandboxManagerClient`] for unit and
/// full-pipeline integration tests.
#[cfg(any(test, feature = "test-support"))]
#[derive(Debug, Default)]
pub struct MockDirectSandboxManagerClient {
    start_calls: Mutex<Vec<DirectJobStartRequest>>,
    stop_calls: Mutex<Vec<DirectJobStopRequest>>,
    fail_start_message: Mutex<Option<String>>,
}

#[cfg(any(test, feature = "test-support"))]
impl MockDirectSandboxManagerClient {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn fail_next_start(&self, message: impl Into<String>) {
        *self
            .fail_start_message
            .lock()
            .unwrap_or_else(|p| p.into_inner()) = Some(message.into());
    }

    pub fn start_calls(&self) -> Vec<DirectJobStartRequest> {
        self.start_calls
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone()
    }

    pub fn stop_calls(&self) -> Vec<DirectJobStopRequest> {
        self.stop_calls
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone()
    }
}

#[cfg(any(test, feature = "test-support"))]
#[async_trait]
impl DirectSandboxManagerClient for MockDirectSandboxManagerClient {
    async fn start_job(
        &self,
        req: &DirectJobStartRequest,
    ) -> AdapterResult<DirectJobStartResponse> {
        HttpDirectSandboxManagerClient::validate_start_request(req)?;
        if let Some(msg) = self
            .fail_start_message
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .take()
        {
            return Err(AdapterError::unavailable(msg));
        }
        let mut calls = self.start_calls.lock().unwrap_or_else(|p| p.into_inner());
        let idx = calls.len() + 1;
        calls.push(req.clone());
        Ok(DirectJobStartResponse {
            ok: true,
            sandbox_name: format!("sandbox-{idx}"),
            namespace: format!("buzz-agent-{}", req.developer),
            pod_uid: Some(format!("pod-uid-{idx}")),
        })
    }

    async fn stop_job(&self, req: &DirectJobStopRequest) -> AdapterResult<DirectJobStopResponse> {
        self.stop_calls
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .push(req.clone());
        Ok(DirectJobStopResponse {
            ok: true,
            sandbox_name: req
                .sandbox_name
                .clone()
                .unwrap_or_else(|| "sandbox-1".to_owned()),
            namespace: format!("buzz-agent-{}", req.developer),
            state: "ended".to_owned(),
        })
    }
}

fn encode_binding(cfg: &BuzzJobEventsConfig, input: &JobBindInput<'_>) -> AdapterResult<Vec<u8>> {
    cfg.validate()?;
    if !is_hex64(input.producer) {
        return Err(AdapterError::refused(
            None,
            "job_events producer pubkey must be 64 lowercase hex characters",
        ));
    }
    if input.producer == cfg.chat_owner_pubkey || input.producer == cfg.manager_pubkey {
        return Err(AdapterError::refused(
            None,
            "job_events producer pubkey must be distinct from chat owner and manager",
        ));
    }
    if Uuid::parse_str(input.channel_id).is_err() {
        return Err(AdapterError::refused(
            None,
            format!("Invalid job_events channel_id UUID: {}", input.channel_id),
        ));
    }
    if !is_hex64(input.thread_root) {
        return Err(AdapterError::refused(
            None,
            "job_events thread_root must be 64 lowercase hex characters",
        ));
    }
    if !is_valid_repository(input.repository) {
        return Err(AdapterError::refused(
            None,
            format!("Invalid job_events repository slug: {}", input.repository),
        ));
    }
    if input.attempt_number == 0 {
        return Err(AdapterError::refused(
            None,
            "job_events attempt_number must be >= 1",
        ));
    }
    for (label, value) in [
        ("kitchen", input.kitchen),
        ("run", input.run),
        ("session", input.session),
        ("attempt", input.attempt),
        ("project", input.project),
    ] {
        if !is_valid_scope_id(value) {
            return Err(AdapterError::refused(
                None,
                format!("Invalid job_events scope.{label}: {value}"),
            ));
        }
    }

    if let Some(pin) = input.review_pr {
        if !input.read_only || !pin.is_valid() {
            return Err(AdapterError::refused(
                None,
                "review_pr requires read_only=true and a valid PR number + 40-hex lowercase SHA",
            ));
        }
    }

    // Ghost Kitchen's `buzz_sdk::job_events::issuance::Binding` uses
    // `#[serde(deny_unknown_fields)]` and accepts only these nine top-level
    // fields. Read-only review flags (`read_only`, `isolated`, `review_pr`)
    // travel on the direct `POST /v1/jobs/start` `job_events` payload, never
    // in the `buzz-job-receiver issue` signing input.
    let payload = json!({
        "producer": input.producer,
        "chat_owner": cfg.chat_owner_pubkey,
        "relay": cfg.relay_url,
        "namespace": cfg.namespace,
        "channel_id": input.channel_id,
        "thread_root": input.thread_root,
        "repository": input.repository,
        "attempt_number": input.attempt_number,
        "scope": {
            "kitchen": input.kitchen,
            "run": input.run,
            "session": input.session,
            "attempt": input.attempt,
            "project": input.project,
        }
    });
    serde_json::to_vec(&payload)
        .map_err(|e| AdapterError::malformed(format!("serialize job binding JSON: {e}")))
}

/// Sign the launch scope required by isolated Git without registering a relay
/// binding. Never include the observer token in the signing subprocess input.
pub async fn sign_direct_job(
    runner: &dyn CommandRunner,
    cfg: &BuzzJobEventsConfig,
    req: &mut DirectJobStartRequest,
) -> AdapterResult<()> {
    #[derive(Deserialize)]
    struct Issued {
        owner: String,
        producer: String,
        scope: DirectJobScope,
        grant_tag: Vec<String>,
    }
    if req.job_events.read_only
        && (!req.job_events.isolated
            || req.job_events.allow_open_revision
            || req.job_events.revision.is_some()
            || req.job_events.repository.is_none())
    {
        return Err(AdapterError::refused(
            None,
            "read-only review direct job requires isolated=true, repository, and no write grants",
        ));
    }
    if let Some(ref pin) = req.job_events.review_pr {
        if !req.job_events.read_only || !pin.is_valid() {
            return Err(AdapterError::refused(
                None,
                "review_pr requires read_only=true and a valid PR number + 40-hex lowercase SHA",
            ));
        }
    }
    let scope = &req.job_events.scope;
    let binding = encode_binding(
        cfg,
        &JobBindInput {
            producer: &req.agent_pubkey,
            channel_id: &req.channel_id,
            thread_root: &req.thread_root,
            repository: req.job_events.repository.as_deref().unwrap_or_default(),
            attempt_number: scope
                .attempt
                .parse()
                .map_err(|_| AdapterError::refused(None, "invalid direct job attempt"))?,
            kitchen: &scope.kitchen,
            run: &scope.run,
            session: &scope.session,
            attempt: &scope.attempt,
            project: &scope.project,
            read_only: req.job_events.read_only,
            review_pr: req.job_events.review_pr.as_ref(),
        },
    )?;
    let args = vec![
        "issue".to_owned(),
        "--state-dir".to_owned(),
        cfg.state_dir.to_string_lossy().into_owned(),
        "--key-file".to_owned(),
        cfg.key_file.to_string_lossy().into_owned(),
        "--binding-file".to_owned(),
        "-".to_owned(),
        "--lifetime-secs".to_owned(),
        cfg.lifetime_secs.to_string(),
    ];
    let spec = CommandSpec::new(cfg.receiver_cli_path.to_string_lossy().into_owned(), args)
        .with_stdin(binding)
        .with_timeout(cfg.bind_timeout());
    let out = run_checked(runner, spec).await?;
    let grant: Issued = serde_json::from_slice(&out.stdout)
        .map_err(|_| AdapterError::malformed("invalid direct job grant"))?;
    if grant.producer != req.agent_pubkey
        || grant.scope != *scope
        || !is_hex64(&grant.owner)
        || grant.grant_tag.first().map(String::as_str) != Some("scope")
        || grant.grant_tag.get(1) != Some(&grant.owner)
    {
        return Err(AdapterError::refused(None, "unexpected direct job grant"));
    }
    req.job_events.owner = Some(grant.owner);
    req.job_events.grant = Some(grant.grant_tag);
    Ok(())
}

/// Issue a durable grant and bind the thread via `buzz-job-receiver bind`.
/// Fails closed if any input is invalid, read-only review flags are requested
/// over the unsupported relay bind path, the subprocess fails, or `{"ok": true}` is missing.
pub async fn bind_job_events(
    runner: &dyn CommandRunner,
    cfg: &BuzzJobEventsConfig,
    input: &JobBindInput<'_>,
) -> AdapterResult<()> {
    if input.read_only || input.review_pr.is_some() {
        return Err(AdapterError::refused(
            None,
            "read-only review jobs require direct sandbox manager launch; relay buzz-job-receiver bind does not support read_only or review_pr",
        ));
    }
    let binding_json = encode_binding(cfg, input)?;
    let mut args = vec![
        "bind".to_owned(),
        "--state-dir".to_owned(),
        cfg.state_dir.to_string_lossy().into_owned(),
        "--key-file".to_owned(),
        cfg.key_file.to_string_lossy().into_owned(),
        "--relay-url".to_owned(),
        cfg.relay_url.clone(),
        "--manager-pubkey".to_owned(),
        cfg.manager_pubkey.clone(),
        "--binding-file".to_owned(),
        "-".to_owned(),
        "--lifetime-secs".to_owned(),
        cfg.lifetime_secs.to_string(),
        "--timeout-secs".to_owned(),
        cfg.bind_timeout().as_secs().to_string(),
    ];
    if let Some(ref addr) = cfg.relay_addr {
        if !addr.trim().is_empty() {
            args.push("--relay-addr".to_owned());
            args.push(addr.trim().to_owned());
        }
    }
    if !cfg.isolated {
        args.push("--no-isolated".to_owned());
    }

    let spec = CommandSpec::new(cfg.receiver_cli_path.to_string_lossy().into_owned(), args)
        .with_stdin(binding_json)
        .with_timeout(cfg.bind_timeout() + Duration::from_secs(10));
    let out = run_checked(runner, spec).await?;
    let stdout = out.stdout_utf8()?;
    let val: Value = serde_json::from_str(stdout.trim()).map_err(|e| {
        AdapterError::malformed(format!("invalid buzz-job-receiver bind JSON: {e}"))
    })?;
    if val.get("ok").and_then(Value::as_bool) != Some(true) {
        let reason = val
            .get("error")
            .and_then(Value::as_str)
            .unwrap_or("job binding refused");
        return Err(AdapterError::refused(
            None,
            format!("buzz-job-receiver bind refused: {reason}"),
        ));
    }
    Ok(())
}

/// One remote Buzz agent enrolled in a developer's OrderUp instance.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BuzzAgentConfig {
    /// 64-hex Nostr public key of the remote Buzz agent to `@mention`.
    pub pubkey: String,
    /// Model vendor family (used by OrderUp for independent reviewer selection).
    pub family: String,
    /// Advertised model names for this Buzz agent.
    #[serde(default)]
    pub models: Vec<String>,
    /// Optional preferred review model name.
    #[serde(default)]
    pub review_model: Option<String>,
}

/// Configuration for [`BuzzRelayClient`] and [`BuzzNotifyClient`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BuzzConfig {
    #[serde(default = "default_buzz_cli")]
    pub cli_path: PathBuf,
    /// Default Buzz channel UUID where coding and review threads are posted.
    pub channel_id: String,
    /// Optional Buzz channel UUID for owner call notifications (defaults to `channel_id`).
    #[serde(default)]
    pub notify_channel_id: Option<String>,
    /// Path to atomic JSON persistence for `(session_uuid -> BuzzThreadBinding)`.
    pub state_file: PathBuf,
    /// Configured remote Buzz agents keyed by OrderUp provider name.
    #[serde(default)]
    pub agents: BTreeMap<String, BuzzAgentConfig>,
    /// Poll interval while waiting for a structured review reply in a Buzz thread.
    #[serde(default = "default_poll_interval_secs")]
    pub review_poll_interval_secs: u64,
    /// CLI subprocess timeout seconds.
    #[serde(default = "default_cli_timeout_secs")]
    pub timeout_secs: u64,
    /// Optional pre-launch job-event binding settings (disabled by default).
    #[serde(default)]
    pub job_events: Option<BuzzJobEventsConfig>,
}

fn default_buzz_cli() -> PathBuf {
    PathBuf::from(DEFAULT_BUZZ_CLI)
}

const fn default_poll_interval_secs() -> u64 {
    5
}

const fn default_cli_timeout_secs() -> u64 {
    30
}

impl BuzzConfig {
    pub fn validate(&self) -> AdapterResult<()> {
        if Uuid::parse_str(self.channel_id.trim()).is_err() {
            return Err(AdapterError::refused(
                None,
                format!("Invalid Buzz channel_id UUID: {}", self.channel_id),
            ));
        }
        if let Some(ref notify_ch) = self.notify_channel_id {
            if Uuid::parse_str(notify_ch.trim()).is_err() {
                return Err(AdapterError::refused(
                    None,
                    format!("Invalid Buzz notify_channel_id UUID: {notify_ch}"),
                ));
            }
        }
        for (name, agent) in &self.agents {
            if !is_hex64(&agent.pubkey) {
                return Err(AdapterError::refused(
                    None,
                    format!("Buzz agent `{name}` pubkey must be 64 lowercase hex characters"),
                ));
            }
        }
        if let Some(ref je) = self.job_events {
            je.validate()?;
        }
        Ok(())
    }

    pub fn notify_channel(&self) -> &str {
        self.notify_channel_id
            .as_deref()
            .filter(|s| !s.trim().is_empty())
            .unwrap_or(&self.channel_id)
    }
}

/// Persisted mapping between an OrderUp session UUID and its Buzz thread root event.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BuzzThreadBinding {
    pub session_id: String,
    pub run_id: String,
    pub role: String,
    pub provider: String,
    pub agent_pubkey: String,
    pub channel_id: String,
    pub root_event_id: String,
    /// A resumed session shares its thread with earlier attempts.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resume_event_id: Option<String>,
    /// Unix seconds. Older persisted bindings have only the mention ID.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resume_created_at: Option<i64>,
}

// The CLI caps replies independently of the thread root.
const MAX_THREAD_REPLIES: usize = 500;

fn thread_replies<'a>(events: &'a [BuzzEvent], root: &str) -> &'a [BuzzEvent] {
    match events {
        [first, rest @ ..] if first.id == root => rest,
        _ => events,
    }
}

impl BuzzThreadBinding {
    fn current_events(&self, mut events: Vec<BuzzEvent>) -> Vec<BuzzEvent> {
        let Some(id) = &self.resume_event_id else {
            return events;
        };
        if let Some(index) = events.iter().position(|e| &e.id == id) {
            // Thread order is authoritative even when sender clocks disagree.
            return events.split_off(index + 1);
        }
        events.retain(|e| e.id != self.root_event_id);
        if let Some(sent) = self.resume_created_at {
            // Allow two seconds for skew between the controller and worker.
            let earliest = sent.saturating_sub(2);
            events.retain(|e| e.created_at > 0 && e.created_at >= earliest);
        } else if events.len() < MAX_THREAD_REPLIES {
            // Legacy bindings can only infer eviction from a full reply window.
            events.clear();
        }
        events
    }
}

/// Minimal normalized Buzz relay event returned by `buzz --format json messages thread`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BuzzEvent {
    pub id: String,
    #[serde(default)]
    pub pubkey: String,
    #[serde(default)]
    pub content: String,
    #[serde(default)]
    pub created_at: i64,
}

/// Parsed milestone checkpoint posted by a remote Buzz coder via a fenced
/// `order-up-checkpoint` JSON block (`LAB-173`).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct RemoteCheckpointPayload {
    #[serde(default)]
    pub completed_steps: Vec<String>,
    #[serde(default)]
    pub verified_checks: Vec<String>,
    #[serde(default)]
    pub next_step: Option<String>,
    /// Optional pushed WIP branch for lightweight cross-provider failover.
    #[serde(default)]
    pub branch: Option<String>,
    /// Optional 40-hex commit SHA on `branch`.
    #[serde(default)]
    pub head: Option<String>,
}

/// Extracts the latest validated `order-up-checkpoint` JSON block authored
/// strictly by `expected_pubkey`. Invalid branch names or non-40-hex SHAs are
/// stripped fail-closed rather than trusted.
pub fn parse_latest_checkpoint(
    events: &[BuzzEvent],
    expected_pubkey: &str,
) -> Option<RemoteCheckpointPayload> {
    for ev in events.iter().rev() {
        if ev.pubkey != expected_pubkey {
            continue;
        }
        let Some(val) = extract_fenced_json(&ev.content, crate::paseo::CODER_CHECKPOINT_FENCE)
        else {
            continue;
        };
        let Ok(mut payload) = serde_json::from_value::<RemoteCheckpointPayload>(val) else {
            continue;
        };
        let branch_valid = payload
            .branch
            .as_deref()
            .map(str::trim)
            .filter(|b| is_safe_branch_name(b))
            .map(ToOwned::to_owned);
        let head_valid = payload
            .head
            .as_deref()
            .map(str::trim)
            .filter(|h| is_hex40(h))
            .map(ToOwned::to_owned);
        if branch_valid.is_some() && head_valid.is_some() {
            payload.branch = branch_valid;
            payload.head = head_valid;
        } else {
            payload.branch = None;
            payload.head = None;
        }
        return Some(payload);
    }
    None
}

/// Parsed coding session state from a Buzz thread.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CoderThreadState {
    Running,
    Done(RemoteCandidateRef),
    NeedsInput(String),
    Error(CoderFailureCategory),
}

fn is_hex(s: &str, len: usize) -> bool {
    s.len() == len && s.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

fn is_hex40(s: &str) -> bool {
    is_hex(s, 40)
}

fn is_hex64(s: &str) -> bool {
    is_hex(s, 64)
}

fn is_safe_branch_name(branch: &str) -> bool {
    !branch.is_empty()
        && branch.len() <= 200
        && !branch.starts_with('-')
        && !branch.starts_with('/')
        && !branch.ends_with('/')
        && !branch.contains("..")
        && !branch.contains("//")
        && branch
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'/' | b'-' | b'_' | b'.'))
}

/// Parse `event_id` from `buzz --format json messages send` stdout.
pub fn parse_send_event_id(raw: &str) -> AdapterResult<String> {
    parse_sent_message(raw).map(|sent| sent.id)
}

struct SentMessage {
    id: String,
    created_at: Option<i64>,
}

fn parse_sent_message(raw: &str) -> AdapterResult<SentMessage> {
    let val: Value = serde_json::from_str(raw.trim())
        .map_err(|e| AdapterError::malformed(format!("invalid buzz send JSON: {e}")))?;
    if val.get("accepted").and_then(Value::as_bool) == Some(false) {
        let msg = val
            .get("message")
            .and_then(Value::as_str)
            .unwrap_or("relay rejected event");
        return Err(AdapterError::refused(
            None,
            format!("Buzz relay refused message: {msg}"),
        ));
    }
    let event_id = val
        .get("event_id")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| is_hex64(s))
        .ok_or_else(|| AdapterError::malformed("buzz send response missing 64-hex event_id"))?;
    Ok(SentMessage {
        id: event_id.to_owned(),
        created_at: val
            .get("created_at")
            .and_then(Value::as_i64)
            .filter(|t| *t > 0),
    })
}

fn mention_error(error: AdapterError) -> AdapterError {
    use std::io::ErrorKind;
    let unsent = match &error {
        AdapterError::Io(e) => matches!(
            e.kind(),
            ErrorKind::NotFound
                | ErrorKind::PermissionDenied
                | ErrorKind::ConnectionRefused
                | ErrorKind::NetworkUnreachable
                | ErrorKind::HostUnreachable
        ),
        AdapterError::CommandFailed { stderr_tail, .. } => {
            let message = stderr_tail.to_ascii_lowercase();
            [
                "connection refused",
                "network is unreachable",
                "no such host",
                "relay unreachable",
                "unreachable relay",
            ]
            .iter()
            .any(|reason| message.contains(reason))
        }
        _ => error.is_refused(),
    };
    if unsent {
        error
    } else {
        AdapterError::MentionUncertain(Box::new(error))
    }
}

/// Parse normalized events array from `buzz --format json messages thread` stdout.
pub fn parse_thread_events(raw: &str) -> AdapterResult<Vec<BuzzEvent>> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Ok(Vec::new());
    }
    serde_json::from_str(trimmed)
        .map_err(|e| AdapterError::malformed(format!("invalid buzz thread JSON: {e}")))
}

/// Extract the last fenced JSON block tagged with `fence_tag` (e.g. ` ```order-up-result `)
/// or a plain ` ```json ` block from a message body.
pub fn extract_fenced_json(content: &str, fence_tag: &str) -> Option<Value> {
    let mut found: Option<Value> = None;
    let lines: Vec<&str> = content.lines().collect();
    let mut i = 0;
    while i < lines.len() {
        let trimmed = lines[i].trim();
        if let Some(rest) = trimmed.strip_prefix("```") {
            let tag = rest.trim();
            if tag == fence_tag || tag == "json" {
                let mut body = String::new();
                i += 1;
                while i < lines.len() && lines[i].trim() != "```" {
                    body.push_str(lines[i]);
                    body.push('\n');
                    i += 1;
                }
                if let Ok(val) = serde_json::from_str::<Value>(body.trim()) {
                    if tag == fence_tag {
                        return Some(val);
                    }
                    found = Some(val);
                }
            }
        }
        i += 1;
    }
    if found.is_some() {
        return found;
    }
    serde_json::from_str::<Value>(content.trim()).ok()
}

/// Inspect a Buzz thread for a completion or error reply authored strictly by
/// `expected_pubkey`. Messages from other pubkeys (e.g. teammate hints) are ignored.
pub fn parse_coder_reply(events: &[BuzzEvent], expected_pubkey: &str) -> CoderThreadState {
    parse_coder_messages(
        events
            .iter()
            .rev()
            .filter(|ev| ev.pubkey == expected_pubkey)
            .map(|ev| ev.content.as_str()),
    )
}

pub(crate) fn parse_coder_messages<'a>(
    messages_rev: impl Iterator<Item = &'a str>,
) -> CoderThreadState {
    for content in messages_rev {
        let Some(val) = extract_fenced_json(content, CODER_RESULT_FENCE) else {
            continue;
        };
        let Some(status) = val.get("status").and_then(Value::as_str) else {
            continue;
        };
        match status {
            "needs_input" | "question" | "needs_owner" => {
                let question = val
                    .get("question")
                    .or_else(|| val.get("prompt"))
                    .or_else(|| val.get("reason"))
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .unwrap_or("Worker needs your input to continue.")
                    .to_owned();
                return CoderThreadState::NeedsInput(question);
            }
            "error" | "failed" => {
                // Only the allow-listed category leaves the worker's reply.
                let denied =
                    val.get("category").and_then(Value::as_str) == Some("publication_unavailable");
                return CoderThreadState::Error(if denied {
                    CoderFailureCategory::PublicationUnavailable
                } else {
                    CoderFailureCategory::WorkerReported
                });
            }
            "done" | "ok" | "completed" => {
                let head = val
                    .get("head")
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .unwrap_or("");
                let branch = val
                    .get("branch")
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .unwrap_or("");
                if !is_hex40(head) || !is_safe_branch_name(branch) {
                    return CoderThreadState::Error(CoderFailureCategory::InvalidResult);
                }
                let pr_url = val
                    .get("pr_url")
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .and_then(|u| parse_pr_ref(u).ok().map(|_| u.to_owned()));
                return CoderThreadState::Done(RemoteCandidateRef {
                    head: head.to_owned(),
                    branch: branch.to_owned(),
                    pr_url,
                });
            }
            _ => {}
        }
    }
    CoderThreadState::Running
}

/// Allow-listed reason that a remote coder reported no usable candidate.
///
/// Worker prose can hold private data, so only this category is surfaced.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CoderFailureCategory {
    PublicationUnavailable,
    InvalidResult,
    WorkerReported,
}

impl CoderFailureCategory {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::PublicationUnavailable => "publication_unavailable",
            Self::InvalidResult => "invalid_result",
            Self::WorkerReported => "worker_reported_error",
        }
    }
}

/// Inspect a Buzz thread for a structured review verdict authored strictly by
/// `expected_pubkey`.
pub fn parse_review_reply(events: &[BuzzEvent], expected_pubkey: &str) -> Option<Value> {
    parse_review_reply_for_role(events, expected_pubkey, "review")
}

/// Inspect a Buzz thread for a role-appropriate structured review or tie-breaker
/// payload authored strictly by `expected_pubkey`.
pub fn parse_review_reply_for_role(
    events: &[BuzzEvent],
    expected_pubkey: &str,
    role: &str,
) -> Option<Value> {
    parse_review_messages_for_role(
        events
            .iter()
            .rev()
            .filter(|ev| ev.pubkey == expected_pubkey)
            .map(|ev| ev.content.as_str()),
        role,
    )
}

/// Validated role-shaped remote review or tie-breaker JSON object extracted
/// from a remote Buzz message, Paseo timeline, or CLI envelope.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ExtractedRemoteReview {
    payload: Value,
}

impl ExtractedRemoteReview {
    /// Centralized role-specific shape parser shared by Buzz and remote Paseo.
    pub(crate) fn parse_for_role(val: Value, role: &str) -> Option<Self> {
        if !val.is_object() {
            return None;
        }
        let valid = if role == "tie-breaker" {
            val.get("resolutions").and_then(Value::as_array).is_some()
                && val.get("summary").and_then(Value::as_str).is_some()
                && val.get("verdict").is_none()
        } else {
            val.get("verdict").and_then(Value::as_str).is_some()
        };
        valid.then_some(Self { payload: val })
    }

    pub(crate) fn into_value(self) -> Value {
        self.payload
    }
}

/// Outcome of role-aware structured review extraction from remote messages.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum RemoteReviewExtraction {
    /// Extracted a valid role-matching structured object.
    Found(ExtractedRemoteReview),
    /// No structured block for this role appeared in the inspected message(s).
    Missing,
    /// An authoritative message contained a malformed or schema-mismatched
    /// latest structured block; callers must fail closed without falling back.
    Malformed,
}

/// Strict JSON value deserializer that rejects duplicate object keys at every
/// nesting depth before `serde_json::Value` can silently collapse them.
pub(crate) struct StrictJsonValue(Value);

impl StrictJsonValue {
    pub(crate) fn into_inner(self) -> Value {
        self.0
    }
}

impl<'de> serde::Deserialize<'de> for StrictJsonValue {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        struct StrictVisitor;

        impl<'de> serde::de::Visitor<'de> for StrictVisitor {
            type Value = StrictJsonValue;

            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("any valid JSON value without duplicate object keys")
            }

            fn visit_bool<E>(self, v: bool) -> Result<Self::Value, E> {
                Ok(StrictJsonValue(Value::Bool(v)))
            }

            fn visit_i64<E>(self, v: i64) -> Result<Self::Value, E> {
                Ok(StrictJsonValue(Value::Number(v.into())))
            }

            fn visit_u64<E>(self, v: u64) -> Result<Self::Value, E> {
                Ok(StrictJsonValue(Value::Number(v.into())))
            }

            fn visit_f64<E: serde::de::Error>(self, v: f64) -> Result<Self::Value, E> {
                let num = serde_json::Number::from_f64(v)
                    .ok_or_else(|| E::custom("non-finite JSON number"))?;
                Ok(StrictJsonValue(Value::Number(num)))
            }

            fn visit_str<E>(self, v: &str) -> Result<Self::Value, E> {
                Ok(StrictJsonValue(Value::String(v.to_owned())))
            }

            fn visit_string<E>(self, v: String) -> Result<Self::Value, E> {
                Ok(StrictJsonValue(Value::String(v)))
            }

            fn visit_none<E>(self) -> Result<Self::Value, E> {
                Ok(StrictJsonValue(Value::Null))
            }

            fn visit_unit<E>(self) -> Result<Self::Value, E> {
                Ok(StrictJsonValue(Value::Null))
            }

            fn visit_seq<A: serde::de::SeqAccess<'de>>(
                self,
                mut seq: A,
            ) -> Result<Self::Value, A::Error> {
                let mut out = Vec::new();
                while let Some(elem) = seq.next_element::<StrictJsonValue>()? {
                    out.push(elem.0);
                }
                Ok(StrictJsonValue(Value::Array(out)))
            }

            fn visit_map<A: serde::de::MapAccess<'de>>(
                self,
                mut map: A,
            ) -> Result<Self::Value, A::Error> {
                let mut out = serde_json::Map::new();
                while let Some(key) = map.next_key::<String>()? {
                    if out.contains_key(&key) {
                        return Err(serde::de::Error::custom(format!(
                            "duplicate JSON object key `{key}`"
                        )));
                    }
                    let val = map.next_value::<StrictJsonValue>()?;
                    out.insert(key, val.0);
                }
                Ok(StrictJsonValue(Value::Object(out)))
            }
        }

        deserializer.deserialize_any(StrictVisitor)
    }
}

pub fn parse_strict_json_value(raw: &str) -> Result<Value, serde_json::Error> {
    serde_json::from_str::<StrictJsonValue>(raw).map(|s| s.0)
}

pub(crate) fn parse_strict_json_slice(raw: &[u8]) -> Result<Value, serde_json::Error> {
    serde_json::from_slice::<StrictJsonValue>(raw).map(|s| s.0)
}

/// Strip leading whitespace, Markdown decoration (`>`, `#`, `*`, `_`, `-`, `+`,
/// `` ` ``, punctuation), and ordered-list markers (`1.`, `2)`, `10.`) in a
/// loop so labels like `1. **Correction:**` or `> - _Correction:_` normalize
/// cleanly.
fn strip_markdown_prefix(mut s: &str) -> &str {
    loop {
        let trimmed = s.trim_start_matches(|c: char| {
            c.is_whitespace()
                || matches!(
                    c,
                    '.' | ';' | ',' | '-' | '—' | '+' | '*' | '_' | '>' | '#' | '`' | ')'
                )
        });
        let digit_len = trimmed.bytes().take_while(|b| b.is_ascii_digit()).count();
        let next = if digit_len > 0 {
            let after_digits = &trimmed[digit_len..];
            if let Some(rest) = after_digits
                .strip_prefix('.')
                .or_else(|| after_digits.strip_prefix(')'))
            {
                if rest.is_empty() || rest.starts_with(char::is_whitespace) {
                    rest
                } else {
                    trimmed
                }
            } else {
                trimmed
            }
        } else {
            trimmed
        };
        if next.len() == s.len() {
            return next;
        }
        s = next;
    }
}

fn is_correction_label(raw: &str) -> bool {
    let trimmed = strip_markdown_prefix(raw)
        .trim_end_matches(|c: char| c.is_whitespace() || matches!(c, '`' | '*' | '_'));
    let Some(before_colon) = trimmed.strip_suffix(':') else {
        return false;
    };
    let label = before_colon
        .trim_matches(|c: char| c.is_whitespace() || matches!(c, '*' | '_' | '`'))
        .to_ascii_lowercase();
    matches!(
        label.as_str(),
        "correction"
            | "update"
            | "updated"
            | "revised"
            | "revision"
            | "verdict"
            | "final"
            | "final verdict"
            | "result"
            | "ruling"
    )
}

fn matches_literal_or_truncated_prefix(s: &str, lit: &str) -> bool {
    if s.starts_with(lit) {
        return true;
    }
    let token = s
        .split(|c: char| c.is_whitespace() || matches!(c, '`' | ']' | ','))
        .next()
        .unwrap_or("");
    let rest = s[token.len()..].trim_start();
    let at_candidate_end = rest.is_empty() || rest.starts_with(['`', ']', ',']);
    !token.is_empty() && at_candidate_end && lit.starts_with(token)
}

/// Incremental O(n) line/segment tracker for `extract_latest_inline_json` so
/// untrusted single-line replies with many rejected brackets/braces (such as
/// `"x[foo]".repeat(50_000)`) never rescan the growing prefix quadratically.
struct InlineScanCursor {
    scanned_to: usize,
    line_start: usize,
    /// True while every byte in `line_start..scanned_to` can still be consumed by
    /// `strip_markdown_prefix` (once non-prefix content appears on a line, the rest
    /// of that line can never be at-line-start-after-markdown).
    line_still_md_only: bool,
    /// True when the most recent non-blank (after Markdown stripping) line before
    /// `line_start` since `prefix_start` satisfied `is_correction_label`.
    prev_non_empty_line_is_correction: bool,
    /// True once any non-whitespace char has appeared since `last_value_end`.
    seen_non_ws_since_value: bool,
    /// Byte index of the first non-whitespace character on the current segment,
    /// paired with `last_segment_core_byte` so `is_correction_label` inspects at
    /// most a small fixed window (<= 64 bytes) and stays O(1) per candidate even
    /// on inputs like `"x: [foo] ".repeat(50_000)`.
    first_segment_non_ws_byte: Option<usize>,
    /// Byte index of the last character on the current segment that is NOT
    /// whitespace or Markdown emphasis/code (`*`, `_`, `` ` ``), so we can test
    /// whether the current segment ends with `:` in O(1) without scanning backwards.
    last_segment_core_byte: Option<usize>,
}

impl InlineScanCursor {
    fn new(starts_after_value: bool) -> Self {
        Self {
            scanned_to: 0,
            line_start: 0,
            line_still_md_only: true,
            prev_non_empty_line_is_correction: false,
            seen_non_ws_since_value: !starts_after_value,
            first_segment_non_ws_byte: None,
            last_segment_core_byte: None,
        }
    }

    fn reset_after_value(&mut self, text: &str, value_start: usize, value_end: usize) {
        if let Some(rel_nl) = text[value_start..value_end].rfind('\n') {
            self.line_start = value_start + rel_nl + 1;
        }
        self.scanned_to = value_end;
        self.prev_non_empty_line_is_correction = false;
        self.seen_non_ws_since_value = false;
        self.first_segment_non_ws_byte = None;
        self.last_segment_core_byte = None;
        // A consumed value on the current line means this line is no longer Markdown-only.
        self.line_still_md_only = false;
    }

    fn advance_to(&mut self, text: &str, target: usize, prefix_start: usize) {
        if target <= self.scanned_to {
            return;
        }
        let slice = &text[self.scanned_to..target];
        for (rel, ch) in slice.char_indices() {
            let abs = self.scanned_to + rel;
            if ch == '\n' {
                let seg_start = self.line_start.max(prefix_start);
                if seg_start <= abs {
                    let seg = &text[seg_start..abs];
                    if !strip_markdown_prefix(seg).is_empty() {
                        self.prev_non_empty_line_is_correction = is_correction_label(seg);
                    }
                }
                self.line_start = abs + 1;
                self.line_still_md_only = true;
                self.first_segment_non_ws_byte = None;
                self.last_segment_core_byte = None;
                continue;
            }
            if !ch.is_whitespace() {
                self.seen_non_ws_since_value = true;
                if self.first_segment_non_ws_byte.is_none() {
                    self.first_segment_non_ws_byte = Some(abs);
                }
                if !matches!(ch, '`' | '*' | '_') {
                    self.last_segment_core_byte = Some(abs);
                }
                if self.line_still_md_only
                    && !ch.is_ascii_digit()
                    && !matches!(
                        ch,
                        '.' | ';' | ',' | '-' | '—' | '+' | '*' | '_' | '>' | '#' | '`' | ')'
                    )
                {
                    self.line_still_md_only = false;
                }
            }
        }
        self.scanned_to = target;
    }
}

fn is_json_candidate_at(
    text: &str,
    pos: usize,
    last_value_end: Option<usize>,
    cursor: &InlineScanCursor,
) -> bool {
    const MAX_CORRECTION_LABEL_BYTES: usize = 64;
    let at_line_start_after_markdown = cursor.line_still_md_only
        && strip_markdown_prefix(&text[cursor.line_start..pos]).is_empty();
    let immediately_after_value = last_value_end.is_some() && !cursor.seen_non_ws_since_value;
    let inline_correction_label = cursor
        .last_segment_core_byte
        .filter(|&idx| text.as_bytes().get(idx) == Some(&b':'))
        .and_then(|colon_idx| {
            let start = cursor.first_segment_non_ws_byte?;
            let end = colon_idx + 1;
            (start < end && end - start <= MAX_CORRECTION_LABEL_BYTES)
                .then(|| is_correction_label(&text[start..end]))
        })
        .unwrap_or(false);
    let after_correction_prefix = inline_correction_label
        || (at_line_start_after_markdown && cursor.prev_non_empty_line_is_correction);
    let preceded_by_boundary = at_line_start_after_markdown
        || immediately_after_value
        || after_correction_prefix
        || text[..pos]
            .chars()
            .next_back()
            .is_some_and(|c| c.is_whitespace() || c == ':' || c == '`');
    if !preceded_by_boundary {
        return false;
    }
    let slice = &text[pos..];
    if let Some(rest) = slice.strip_prefix('{') {
        let next = rest.trim_start();
        return at_line_start_after_markdown
            || immediately_after_value
            || after_correction_prefix
            || next.is_empty()
            || next.starts_with(['"', '}', '`']);
    }
    if let Some(rest) = slice.strip_prefix('[') {
        let next = rest.trim_start();
        return immediately_after_value
            || after_correction_prefix
            || next.is_empty()
            || next.starts_with(['"', '{', '[', ']', '-', '`'])
            || next.chars().next().is_some_and(|c| c.is_ascii_digit())
            || matches_literal_or_truncated_prefix(next, "true")
            || matches_literal_or_truncated_prefix(next, "false")
            || matches_literal_or_truncated_prefix(next, "null");
    }
    false
}

fn is_json_number_or_truncated_prefix(token: &str) -> bool {
    let bytes = token.as_bytes();
    if bytes.is_empty() {
        return false;
    }
    let mut i = 0;
    if bytes[i] == b'-' {
        i += 1;
        if i == bytes.len() {
            return true;
        }
    }
    if !bytes[i].is_ascii_digit() {
        return false;
    }
    if bytes[i] == b'0' {
        i += 1;
    } else {
        while i < bytes.len() && bytes[i].is_ascii_digit() {
            i += 1;
        }
    }
    if i == bytes.len() {
        return true;
    }
    if bytes[i] == b'.' {
        i += 1;
        if i == bytes.len() {
            return true;
        }
        if !bytes[i].is_ascii_digit() {
            return false;
        }
        while i < bytes.len() && bytes[i].is_ascii_digit() {
            i += 1;
        }
        if i == bytes.len() {
            return true;
        }
    }
    if matches!(bytes[i], b'e' | b'E') {
        i += 1;
        if i == bytes.len() {
            return true;
        }
        if matches!(bytes[i], b'+' | b'-') {
            i += 1;
            if i == bytes.len() {
                return true;
            }
        }
        if !bytes[i].is_ascii_digit() {
            return false;
        }
        while i < bytes.len() && bytes[i].is_ascii_digit() {
            i += 1;
        }
    }
    i == bytes.len()
}

fn is_exact_json_scalar_or_truncated(s: &str) -> bool {
    let trimmed = s.trim();
    if trimmed.is_empty() {
        return false;
    }
    if trimmed.starts_with('"') {
        return true;
    }
    if "null".starts_with(trimmed) || "true".starts_with(trimmed) || "false".starts_with(trimmed) {
        return true;
    }
    is_json_number_or_truncated_prefix(trimmed)
}

fn is_json_scalar_candidate(raw: &str) -> bool {
    let lead = raw.trim();
    if lead.is_empty() {
        return false;
    }
    // Explicitly delimited inline scalar (e.g. `` `0` — withdrawing ``,
    // `` `1e` — oops ``, or `**false** — note`) is always recognized regardless
    // of trailing explanatory prose.
    for delim in ["**", "__", "`", "*", "_"] {
        if let Some(after_open) = lead.strip_prefix(delim) {
            if let Some(close_idx) = after_open.find(delim) {
                let inner = &after_open[..close_idx];
                if is_exact_json_scalar_or_truncated(inner) {
                    return true;
                }
            }
        }
    }
    let trimmed = lead.trim_matches(|c: char| c.is_whitespace() || matches!(c, '`' | '*' | '_'));
    if trimmed.is_empty() {
        return false;
    }
    if trimmed.starts_with('"') {
        return true;
    }
    // Complete JSON literals (`null`, `true`, `false`) followed by end-of-line or
    // any non-alphanumeric boundary (e.g. `Correction: false—withdrawn`,
    // `Correction: null: retracting`, `Correction: true!`), while ignoring
    // ordinary words that merely share a prefix (`nullable`, `truly`).
    for lit in ["null", "true", "false"] {
        if let Some(after_lit) = trimmed.strip_prefix(lit) {
            if after_lit.is_empty() || after_lit.starts_with(|c: char| !c.is_alphanumeric()) {
                return true;
            }
        }
    }
    let token = trimmed
        .split(|c: char| c.is_whitespace() || matches!(c, '`' | '*' | '_' | ',' | ';'))
        .next()
        .unwrap_or("");
    if token.is_empty() {
        return false;
    }
    let rest = trimmed[token.len()..]
        .trim_matches(|c: char| c.is_whitespace() || matches!(c, '`' | '*' | '_'));
    if rest.is_empty()
        && ("null".starts_with(token) || "true".starts_with(token) || "false".starts_with(token))
    {
        return true;
    }
    if rest.is_empty() && is_json_number_or_truncated_prefix(token) {
        return true;
    }
    // Scan a leading complete RFC 8259 JSON number before checking for end-of-line
    // or any non-alphanumeric punctuation boundary (e.g. `Correction: 0. Withdrawn`,
    // `Correction: 42! Retracting`, `Correction: 0—withdrawn`, `Correction: 42: retracting`,
    // or `Correction: -1, oops`), while leaving ordinary prose like
    // `Correction: 2 files updated` alone.
    if let Some(num_len) = json_number_prefix_len(trimmed) {
        let raw_after_num = &trimmed[num_len..];
        let trimmed_after_num =
            raw_after_num.trim_matches(|c: char| c.is_whitespace() || matches!(c, '`' | '*' | '_'));
        if raw_after_num.is_empty()
            || trimmed_after_num.is_empty()
            || raw_after_num.starts_with(|c: char| !c.is_alphanumeric() && !c.is_whitespace())
            || trimmed_after_num.starts_with(|c: char| !c.is_alphanumeric())
        {
            return true;
        }
    }
    false
}

fn json_number_prefix_len(s: &str) -> Option<usize> {
    let bytes = s.as_bytes();
    if bytes.is_empty() {
        return None;
    }
    let mut i = 0;
    if bytes[i] == b'-' {
        i += 1;
        if i == bytes.len() {
            return None;
        }
    }
    if !bytes[i].is_ascii_digit() {
        return None;
    }
    if bytes[i] == b'0' {
        i += 1;
    } else {
        while i < bytes.len() && bytes[i].is_ascii_digit() {
            i += 1;
        }
    }
    if i < bytes.len() && bytes[i] == b'.' {
        let after_dot = i + 1;
        if after_dot < bytes.len() && bytes[after_dot].is_ascii_digit() {
            i = after_dot;
            while i < bytes.len() && bytes[i].is_ascii_digit() {
                i += 1;
            }
        }
    }
    if i < bytes.len() && matches!(bytes[i], b'e' | b'E') {
        let mut exp = i + 1;
        if exp < bytes.len() && matches!(bytes[exp], b'+' | b'-') {
            exp += 1;
        }
        if exp < bytes.len() && bytes[exp].is_ascii_digit() {
            i = exp;
            while i < bytes.len() && bytes[i].is_ascii_digit() {
                i += 1;
            }
        }
    }
    Some(i)
}

/// Detect a scalar JSON correction (e.g. `Correction: null`, `Correction: false`,
/// `**Correction:**\n\`null\``, or `Update: "pass"`) in trailing text after the
/// last parsed object/array so malformed scalar corrections fail closed instead
/// of falling back to an earlier verdict.
fn has_trailing_correction_scalar(remainder: &str) -> bool {
    let lines: Vec<&str> = remainder.lines().collect();
    let mut i = 0;
    while i < lines.len() {
        let line = lines[i];
        if let Some(colon) = line.find(':') {
            let label_part = &line[..=colon];
            if is_correction_label(label_part) {
                let after = line[colon + 1..]
                    .trim_start_matches(['*', '_'])
                    .trim_start();
                if !after.is_empty() {
                    if is_json_scalar_candidate(after) {
                        return true;
                    }
                } else {
                    for raw_next in &lines[i + 1..] {
                        let trimmed_raw = raw_next.trim();
                        if trimmed_raw.is_empty() {
                            continue;
                        }
                        if is_json_scalar_candidate(trimmed_raw) {
                            return true;
                        }
                        let without_bq =
                            trimmed_raw.trim_start_matches(|c: char| c == '>' || c.is_whitespace());
                        if without_bq.is_empty() {
                            continue;
                        }
                        if is_json_scalar_candidate(without_bq) {
                            return true;
                        }
                        let stripped = strip_markdown_prefix(raw_next);
                        if !stripped.is_empty() && is_json_scalar_candidate(stripped) {
                            return true;
                        }
                        break;
                    }
                }
            }
        }
        i += 1;
    }
    false
}

/// Detect a standalone JSON scalar reply (such as `"changes"`, `null`, `false`,
/// `true`, `0`, or backtick/blockquote-wrapped variants) in `remainder` so a
/// newer scalar reply fails closed instead of being ignored as prose and
/// recovering an earlier pass or `accept_coder` verdict.
fn is_standalone_json_scalar(remainder: &str) -> bool {
    let trimmed = remainder.trim();
    if trimmed.is_empty() {
        return false;
    }
    let unquoted_bq = if trimmed.starts_with('>') {
        remainder
            .lines()
            .map(|line| {
                let mut s = line.trim();
                while let Some(rest) = s.strip_prefix('>') {
                    s = rest.trim_start();
                }
                s
            })
            .filter(|s| !s.is_empty())
            .collect::<Vec<_>>()
            .join("\n")
    } else {
        String::new()
    };
    let candidates = [
        trimmed,
        trimmed.trim_matches('`').trim(),
        unquoted_bq.as_str(),
        unquoted_bq.trim_matches('`').trim(),
    ];
    let matched = candidates.into_iter().any(|cand| {
        let Some(&first) = cand.as_bytes().first() else {
            return false;
        };
        if matches!(first, b'-' | b'0'..=b'9') && json_number_prefix_len(cand) == Some(cand.len()) {
            return true;
        }
        matches!(first, b'"' | b'n' | b't' | b'f')
            && matches!(
                serde_json::from_str::<Value>(cand),
                Ok(Value::Null | Value::Bool(_) | Value::String(_))
            )
    });
    matched
}

/// Scan `tail` left-to-right for bare or inline structured JSON payloads (such as
/// `Correction: {"verdict":"changes"}` or truncated `Correction: {"verdict":"changes"`),
/// returning the latest parsed value or `Some(Err(()))` if a candidate fails to parse,
/// contains duplicate object keys, or ends with a scalar JSON correction or standalone
/// JSON scalar such as `Correction: null`, `"changes"`, or `null`.
fn extract_latest_inline_json(tail: &str, starts_after_value: bool) -> Option<Result<Value, ()>> {
    let mut latest: Option<Result<Value, ()>> = None;
    let mut last_value_end: Option<usize> = starts_after_value.then_some(0);
    let mut cursor = InlineScanCursor::new(starts_after_value);
    let mut pos = 0usize;
    while pos < tail.len() {
        let Some(rel) = tail[pos..].find(['{', '[']) else {
            break;
        };
        let candidate_pos = pos + rel;
        let prefix_start = last_value_end
            .filter(|&end| end <= candidate_pos)
            .unwrap_or(0);
        cursor.advance_to(tail, candidate_pos, prefix_start);
        if !is_json_candidate_at(tail, candidate_pos, last_value_end, &cursor) {
            pos = candidate_pos + 1;
            continue;
        }
        let mut stream = serde_json::Deserializer::from_str(&tail[candidate_pos..])
            .into_iter::<StrictJsonValue>();
        match stream.next() {
            Some(Ok(val)) => {
                latest = Some(Ok(val.0));
                let consumed = stream.byte_offset().max(1);
                pos = candidate_pos + consumed;
                last_value_end = Some(pos);
                cursor.reset_after_value(tail, candidate_pos, pos);
            }
            Some(Err(_)) => {
                return Some(Err(()));
            }
            None => break,
        }
    }
    let remainder = &tail[last_value_end.unwrap_or(0)..];
    if has_trailing_correction_scalar(remainder) || is_standalone_json_scalar(remainder) {
        return Some(Err(()));
    }
    latest
}

/// Extract the **latest** structured JSON block matching `fence_tag` or `json`
/// (or a trailing/inline bare JSON-shaped payload) from a single message. Returns:
/// - `Some(Ok(val))` when the latest structured block parses cleanly without duplicate keys,
/// - `Some(Err(()))` when the latest fenced block is unclosed/invalid JSON or has duplicate
///   keys, OR when a bare/inline JSON-shaped reply fails to parse or has duplicate keys,
/// - `None` when the message is ordinary prose with no matching fence or JSON payload.
pub(crate) fn extract_latest_fenced_block(
    content: &str,
    fence_tag: &str,
) -> Option<Result<Value, ()>> {
    let lines: Vec<&str> = content.lines().collect();
    let mut i = 0;
    let mut latest: Option<Result<Value, ()>> = None;
    let mut last_fence_end: usize = 0;
    while i < lines.len() {
        let trimmed = lines[i].trim();
        if let Some(rest) = trimmed.strip_prefix("```") {
            let tag = rest.trim();
            if tag == fence_tag || tag == "json" {
                let mut body = String::new();
                i += 1;
                let mut closed = false;
                while i < lines.len() {
                    if lines[i].trim() == "```" {
                        closed = true;
                        break;
                    }
                    body.push_str(lines[i]);
                    body.push('\n');
                    i += 1;
                }
                latest = Some(if closed {
                    parse_strict_json_value(body.trim()).map_err(|_| ())
                } else {
                    Err(())
                });
                last_fence_end = (i + 1).min(lines.len());
            }
        }
        i += 1;
    }
    // Check for any newer trailing or inline bare JSON payload after the last fence
    // (or anywhere in a message with no fence, e.g. `Correction: {"verdict":"changes"}`),
    // so an earlier fenced pass/accept cannot mask a valid or malformed correction.
    let search_start = if latest.is_some() { last_fence_end } else { 0 };
    let tail = lines[search_start..].join("\n");
    if let Some(inline) = extract_latest_inline_json(&tail, latest.is_some()) {
        return Some(inline);
    }
    latest
}

pub(crate) fn extract_review_messages_for_role<'a>(
    messages_rev: impl Iterator<Item = &'a str>,
    role: &str,
) -> RemoteReviewExtraction {
    for content in messages_rev {
        match extract_latest_fenced_block(content, REVIEW_RESULT_FENCE) {
            Some(Ok(val)) => {
                // Fail closed on the latest structured block for BOTH tie-breaker
                // and ordinary review roles: never skip a malformed latest correction
                // (in the same message or a later message) to fall back to a stale
                // earlier pass or accept_coder ruling.
                return match ExtractedRemoteReview::parse_for_role(val, role) {
                    Some(extracted) => RemoteReviewExtraction::Found(extracted),
                    None => RemoteReviewExtraction::Malformed,
                };
            }
            Some(Err(())) => return RemoteReviewExtraction::Malformed,
            None => continue,
        }
    }
    RemoteReviewExtraction::Missing
}

pub(crate) fn parse_review_messages_for_role<'a>(
    messages_rev: impl Iterator<Item = &'a str>,
    role: &str,
) -> Option<Value> {
    match extract_review_messages_for_role(messages_rev, role) {
        RemoteReviewExtraction::Found(extracted) => Some(extracted.into_value()),
        RemoteReviewExtraction::Missing | RemoteReviewExtraction::Malformed => None,
    }
}

fn parse_wait_timeout(raw: &str) -> Duration {
    let trimmed = raw.trim();
    if let Some(secs) = trimmed.strip_suffix('s') {
        if let Ok(n) = secs.parse::<u64>() {
            return Duration::from_secs(n.max(1));
        }
    }
    if let Some(mins) = trimmed.strip_suffix('m') {
        if let Ok(n) = mins.parse::<u64>() {
            return Duration::from_secs(n.saturating_mul(60).max(1));
        }
    }
    Duration::from_secs(900)
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct PersistedBinding {
    #[serde(flatten)]
    binding: BuzzThreadBinding,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    saved_seq: Option<u64>,
}

#[derive(Serialize)]
struct PersistedBindingRef<'a> {
    #[serde(flatten)]
    binding: &'a BuzzThreadBinding,
    #[serde(skip_serializing_if = "Option::is_none")]
    saved_seq: Option<u64>,
}

struct BuzzBindingsWriter {
    order: VecDeque<String>,
    seqs: HashMap<String, u64>,
    next_seq: u64,
}

struct BuzzBindingsStore {
    snapshot: watch::Sender<Arc<BTreeMap<String, BuzzThreadBinding>>>,
    writer: tokio::sync::Mutex<BuzzBindingsWriter>,
    max_bindings: usize,
}

impl BuzzBindingsStore {
    fn new(loaded: BTreeMap<String, PersistedBinding>, max_bindings: usize) -> Self {
        let cap = max_bindings.max(1);
        let mut entries: Vec<(u64, String, PersistedBinding)> = loaded
            .into_iter()
            .map(|(k, v)| (v.saved_seq.unwrap_or(0), k, v))
            .collect();
        // Order oldest-first by persisted recency sequence (falling back to key
        // order for legacy map-only files without `saved_seq`).
        entries.sort_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.cmp(&b.1)));
        let drop_count = entries.len().saturating_sub(cap);
        let mut map = BTreeMap::new();
        let mut order = VecDeque::with_capacity(entries.len() - drop_count);
        let mut seqs = HashMap::with_capacity(entries.len() - drop_count);
        let mut max_seq = 0u64;
        for (seq, key, persisted) in entries.into_iter().skip(drop_count) {
            if let Some(s) = persisted.saved_seq {
                max_seq = max_seq.max(s);
                seqs.insert(key.clone(), s);
            } else {
                max_seq = max_seq.max(seq);
            }
            order.push_back(key.clone());
            map.insert(key, persisted.binding);
        }
        let (snapshot, _) = watch::channel(Arc::new(map));
        Self {
            snapshot,
            writer: tokio::sync::Mutex::new(BuzzBindingsWriter {
                order,
                seqs,
                next_seq: max_seq.saturating_add(1).max(1),
            }),
            max_bindings: cap,
        }
    }
}

/// Buzz relay adapter implementing [`Paseo`] for per-daemon remote agent orchestration.
#[derive(Clone)]
pub struct BuzzRelayClient {
    runner: Arc<dyn CommandRunner>,
    config: BuzzConfig,
    bindings: Arc<BuzzBindingsStore>,
}

impl BuzzRelayClient {
    pub fn new(runner: Arc<dyn CommandRunner>, config: BuzzConfig) -> AdapterResult<Self> {
        config.validate()?;
        let loaded = load_bindings(&config.state_file);
        Ok(Self {
            runner,
            config,
            bindings: Arc::new(BuzzBindingsStore::new(loaded, MAX_BUZZ_BINDINGS)),
        })
    }

    #[cfg(test)]
    fn with_max_bindings(
        runner: Arc<dyn CommandRunner>,
        config: BuzzConfig,
        max_bindings: usize,
    ) -> AdapterResult<Self> {
        config.validate()?;
        let loaded = load_bindings(&config.state_file);
        Ok(Self {
            runner,
            config,
            bindings: Arc::new(BuzzBindingsStore::new(loaded, max_bindings)),
        })
    }

    fn timeout(&self) -> Duration {
        Duration::from_secs(self.config.timeout_secs.max(5))
    }

    fn agent_for_provider(&self, provider: &str) -> AdapterResult<&BuzzAgentConfig> {
        self.config.agents.get(provider).ok_or_else(|| {
            AdapterError::refused(
                None,
                format!("No Buzz remote agent configured for provider `{provider}`"),
            )
        })
    }

    async fn send_message(
        &self,
        channel_id: &str,
        mention_pubkey: Option<&str>,
        reply_to: Option<&str>,
        body: &str,
    ) -> AdapterResult<SentMessage> {
        let mut args = vec![
            "--format".to_owned(),
            "json".to_owned(),
            "messages".to_owned(),
            "send".to_owned(),
            "--channel".to_owned(),
            channel_id.to_owned(),
        ];
        if let Some(pk) = mention_pubkey {
            args.push("--mention".to_owned());
            args.push(pk.to_owned());
        }
        if let Some(parent) = reply_to {
            args.push("--reply-to".to_owned());
            args.push(parent.to_owned());
        }
        args.push("--content".to_owned());
        args.push("-".to_owned());

        let spec = CommandSpec::new(self.config.cli_path.to_string_lossy().into_owned(), args)
            .with_stdin(body.as_bytes().to_vec())
            .with_timeout(self.timeout());
        // Some CLI versions acknowledge the ID without the signed timestamp.
        let dispatched = time::OffsetDateTime::now_utc().unix_timestamp();
        let out = run_checked(self.runner.as_ref(), spec).await?;
        let mut sent = parse_sent_message(&out.stdout_utf8()?)?;
        sent.created_at.get_or_insert(dispatched);
        Ok(sent)
    }

    async fn read_thread(
        &self,
        channel_id: &str,
        root_event_id: &str,
        binding: Option<&BuzzThreadBinding>,
    ) -> AdapterResult<Vec<BuzzEvent>> {
        // The CLI returns the root and newest replies. Expand only when
        // needed so old history does not exhaust the command output budget.
        let resume_id = binding.and_then(|b| b.resume_event_id.as_deref());
        let mut limit = 128usize;
        let mut lower = 0usize;
        let mut upper: Option<usize> = None;
        loop {
            let mut args = vec![
                "--format".to_owned(),
                "json".to_owned(),
                "messages".to_owned(),
                "thread".to_owned(),
                "--channel".to_owned(),
                channel_id.to_owned(),
                "--event".to_owned(),
                root_event_id.to_owned(),
            ];
            if resume_id.is_some() {
                args.extend(["--limit".to_owned(), limit.to_string()]);
            }
            let spec = CommandSpec::new(self.config.cli_path.to_string_lossy().into_owned(), args)
                .with_timeout(self.timeout());
            let out = match run_checked(self.runner.as_ref(), spec).await {
                Ok(out) => out,
                // The next window may include large replies older than the
                // marker. Bisect until the marker fits or no size remains.
                Err(AdapterError::Malformed { .. }) if resume_id.is_some() && limit > lower + 1 => {
                    upper = Some(limit);
                    limit = lower.midpoint(limit);
                    continue;
                }
                Err(err) => return Err(err),
            };
            let events = parse_thread_events(&out.stdout_utf8()?)?;
            if resume_id.is_none_or(|id| events.iter().any(|e| e.id == id))
                || limit == MAX_THREAD_REPLIES
                || thread_replies(&events, root_event_id).len() < limit
            {
                return Ok(match binding {
                    Some(binding) => binding.current_events(events),
                    None => events,
                });
            }
            lower = limit;
            limit = match upper {
                Some(high) if high == lower + 1 => {
                    return Err(AdapterError::malformed(
                        "resume marker outside readable thread window",
                    ))
                }
                Some(high) => lower.midpoint(high),
                None => (limit * 2).min(MAX_THREAD_REPLIES),
            };
        }
    }

    async fn save_binding(&self, binding: BuzzThreadBinding) -> AdapterResult<()> {
        let store = Arc::clone(&self.bindings);
        let path = self.config.state_file.clone();
        // Run the entire lock -> persist -> recency -> snapshot transaction inside a
        // store-owned task so cancelling the caller mid-save never releases the writer
        // lock before the blocking write finishes or lets snapshot and disk diverge.
        tokio::spawn(async move {
            let mut writer = store.writer.lock().await;
            let mut next = (**store.snapshot.borrow()).clone();
            let key = binding.session_id.clone();
            let is_existing = next.insert(key.clone(), binding).is_some();

            let mut evicted = Vec::new();
            if next.len() > store.max_bindings {
                let excess = next.len() - store.max_bindings;
                for candidate in writer.order.iter() {
                    if evicted.len() >= excess {
                        break;
                    }
                    if candidate.as_str() != key.as_str() && next.remove(candidate).is_some() {
                        evicted.push(candidate.clone());
                    }
                }
                while next.len() > store.max_bindings {
                    let Some(fallback) = next.keys().find(|k| k.as_str() != key.as_str()).cloned()
                    else {
                        break;
                    };
                    next.remove(&fallback);
                    evicted.push(fallback);
                }
            }

            let new_seq = writer.next_seq;
            let mut persist_seqs = writer.seqs.clone();
            for ev in &evicted {
                persist_seqs.remove(ev);
            }
            persist_seqs.insert(key.clone(), new_seq);

            let next = Arc::new(next);
            let persist_map = Arc::clone(&next);
            let persisted_seqs = tokio::task::spawn_blocking(move || {
                persist_bindings(&path, &persist_map, &persist_seqs)?;
                Ok::<_, AdapterError>(persist_seqs)
            })
            .await
            .map_err(|err| {
                AdapterError::malformed(format!("buzz bindings persist task failed: {err}"))
            })??;

            if !evicted.is_empty() {
                writer.order.retain(|k| !evicted.iter().any(|e| e == k));
            }
            if is_existing {
                if let Some(pos) = writer.order.iter().position(|k| k.as_str() == key.as_str()) {
                    writer.order.remove(pos);
                }
            }
            writer.order.push_back(key);
            writer.seqs = persisted_seqs;
            writer.next_seq = new_seq.saturating_add(1);
            store.snapshot.send_replace(next);
            Ok(())
        })
        .await
        .map_err(|err| {
            AdapterError::malformed(format!("buzz bindings commit task failed: {err}"))
        })?
    }

    fn get_binding(&self, session_id: Uuid) -> Option<BuzzThreadBinding> {
        let key = session_id.to_string();
        self.bindings.snapshot.borrow().get(&key).cloned()
    }
}

fn load_bindings(path: &Path) -> BTreeMap<String, PersistedBinding> {
    std::fs::read_to_string(path)
        .ok()
        .and_then(|raw| serde_json::from_str(&raw).ok())
        .unwrap_or_default()
}

fn persist_bindings(
    path: &Path,
    map: &BTreeMap<String, BuzzThreadBinding>,
    seqs: &HashMap<String, u64>,
) -> AdapterResult<()> {
    static TMP_COUNTER: AtomicU64 = AtomicU64::new(0);
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let file_name = path
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or("buzz-threads.json");
    let tmp_name = format!(
        ".{file_name}.tmp.{}.{}",
        std::process::id(),
        TMP_COUNTER.fetch_add(1, Ordering::Relaxed)
    );
    let tmp = path.with_file_name(tmp_name);
    struct TempFileCleanup(Option<PathBuf>);
    impl Drop for TempFileCleanup {
        fn drop(&mut self) {
            if let Some(p) = self.0.take() {
                let _ = std::fs::remove_file(p);
            }
        }
    }
    let mut cleanup = TempFileCleanup(Some(tmp.clone()));
    let payload: BTreeMap<&str, PersistedBindingRef<'_>> = map
        .iter()
        .map(|(k, binding)| {
            (
                k.as_str(),
                PersistedBindingRef {
                    binding,
                    saved_seq: seqs.get(k).copied(),
                },
            )
        })
        .collect();
    let raw = serde_json::to_vec_pretty(&payload)
        .map_err(|e| AdapterError::malformed(format!("serialize buzz bindings: {e}")))?;
    std::fs::write(&tmp, raw)?;
    std::fs::rename(&tmp, path)?;
    cleanup.0 = None;
    Ok(())
}

#[async_trait]
impl Paseo for BuzzRelayClient {
    async fn providers(&self) -> AdapterResult<Vec<ProviderInfo>> {
        Ok(self
            .config
            .agents
            .keys()
            .map(|name| {
                let mut extra = serde_json::Map::new();
                extra.insert("status".to_owned(), Value::String("available".to_owned()));
                extra.insert("enabled".to_owned(), Value::Bool(true));
                ProviderInfo {
                    provider: name.clone(),
                    available: Some(true),
                    extra,
                }
            })
            .collect())
    }

    async fn provider_models(&self, provider: &str) -> AdapterResult<Vec<ProviderModel>> {
        let Some(agent) = self.config.agents.get(provider) else {
            return Ok(Vec::new());
        };
        let models = if agent.models.is_empty() {
            vec![provider.to_owned()]
        } else {
            agent.models.clone()
        };
        Ok(models
            .into_iter()
            .map(|id| ProviderModel {
                label: id.clone(),
                id,
            })
            .collect())
    }

    async fn inspect_agent(&self, agent_id: Uuid) -> AdapterResult<AgentInspection> {
        let Some(binding) = self.get_binding(agent_id) else {
            return Err(AdapterError::refused(
                Some(404),
                format!("No Buzz thread binding for session {agent_id}"),
            ));
        };
        let events = self
            .read_thread(&binding.channel_id, &binding.root_event_id, Some(&binding))
            .await?;
        let status = match parse_coder_reply(&events, &binding.agent_pubkey) {
            CoderThreadState::Running => "running",
            CoderThreadState::Done(_) | CoderThreadState::NeedsInput(_) => "idle",
            CoderThreadState::Error(_) => "error",
        };
        let model = self
            .config
            .agents
            .get(&binding.provider)
            .and_then(|a| a.models.first().cloned())
            .unwrap_or_else(|| binding.provider.clone());
        Ok(AgentInspection {
            id: agent_id.to_string(),
            status: status.to_owned(),
            provider: binding.provider,
            model,
            cwd: String::new(),
            archived: false,
            pending_permissions: false,
            last_usage: None,
            created_at: None,
            updated_at: None,
            workspace_id: None,
            background: false,
            labels: BTreeMap::new(),
        })
    }

    async fn wait_provider_failure(
        &self,
        _agent_id: Uuid,
    ) -> AdapterResult<Option<ProviderFailure>> {
        Ok(None)
    }

    async fn stop_agent(&self, agent_id: Uuid) -> AdapterResult<()> {
        let Some(binding) = self.get_binding(agent_id) else {
            return Ok(());
        };
        let msg = format!(
            "order up cancelled session `{}` for run `{}`. Please stop work on this thread.",
            binding.session_id, binding.run_id
        );
        let _ = self
            .send_message(
                &binding.channel_id,
                Some(&binding.agent_pubkey),
                Some(&binding.root_event_id),
                &msg,
            )
            .await;
        Ok(())
    }

    async fn stop_run(&self, run_id: Uuid) -> AdapterResult<Vec<String>> {
        let run_str = run_id.to_string();
        let snapshot = Arc::clone(&self.bindings.snapshot.borrow());
        let matching: Vec<BuzzThreadBinding> = snapshot
            .values()
            .filter(|b| b.run_id == run_str)
            .cloned()
            .collect();
        let mut stopped = Vec::new();
        for b in matching {
            if let Ok(sid) = Uuid::parse_str(&b.session_id) {
                let _ = self.stop_agent(sid).await;
                stopped.push(b.session_id);
            }
        }
        Ok(stopped)
    }

    async fn review_inventory(&self) -> AdapterResult<Vec<ReviewInventoryEntry>> {
        Ok(Vec::new())
    }

    async fn review_sessions(&self, _run_id: Uuid, _session: Uuid) -> AdapterResult<Vec<String>> {
        Ok(Vec::new())
    }

    async fn find_coder(&self, query: &FindSessionQuery) -> AdapterResult<Option<ObservedSession>> {
        let Some(binding) = self.get_binding(query.session) else {
            return Ok(None);
        };
        // The binding identifies the worker even when its thread cannot be read.
        let events = match self
            .read_thread(&binding.channel_id, &binding.root_event_id, Some(&binding))
            .await
        {
            Ok(events) => events,
            Err(_) => {
                return Ok(Some(ObservedSession::Found {
                    id: query.session,
                    status: crate::paseo::REPLY_UNREAD_STATUS.to_owned(),
                    recovered_verdict: None,
                    remote_candidate: None,
                    failure: None,
                }));
            }
        };
        // `read_thread` already starts at the latest launch or resume message,
        // so ordinary conversation never hides an earlier result.
        let mut failure = None;
        let (status, remote_candidate) = match parse_coder_reply(&events, &binding.agent_pubkey) {
            CoderThreadState::Running => ("running".to_owned(), None),
            CoderThreadState::Done(candidate) => ("idle".to_owned(), Some(candidate)),
            CoderThreadState::NeedsInput(_) => ("idle".to_owned(), None),
            CoderThreadState::Error(category) => {
                failure = Some(category);
                ("error".to_owned(), None)
            }
        };
        Ok(Some(ObservedSession::Found {
            id: query.session,
            status,
            recovered_verdict: None,
            remote_candidate,
            failure,
        }))
    }

    async fn observe_review(
        &self,
        query: &ObserveReviewQuery,
    ) -> AdapterResult<Option<ObservedSession>> {
        let Some(binding) = self.get_binding(query.base_query.session) else {
            return Ok(None);
        };
        let events = self
            .read_thread(&binding.channel_id, &binding.root_event_id, Some(&binding))
            .await?;
        let recovered =
            parse_review_reply_for_role(&events, &binding.agent_pubkey, &query.base_query.role);
        let status = if recovered.is_some() {
            "idle"
        } else {
            "running"
        };
        Ok(Some(ObservedSession::Found {
            id: query.base_query.session,
            status: status.to_owned(),
            recovered_verdict: recovered,
            remote_candidate: None,
            failure: None,
        }))
    }

    async fn agent_logs(&self, agent_id: Uuid, tail: usize) -> AdapterResult<AgentLogs> {
        let Some(binding) = self.get_binding(agent_id) else {
            return Ok(AgentLogs {
                agent_id: Some(agent_id.to_string()),
                items: Vec::new(),
            });
        };
        let events = self
            .read_thread(&binding.channel_id, &binding.root_event_id, Some(&binding))
            .await?;
        let start = events.len().saturating_sub(tail.max(1));
        let items = events[start..]
            .iter()
            .map(|e| {
                json!({
                    "id": e.id,
                    "pubkey": e.pubkey,
                    "from_assigned_agent": e.pubkey == binding.agent_pubkey,
                    "content": e.content,
                    "created_at": e.created_at,
                })
            })
            .collect();
        Ok(AgentLogs {
            agent_id: Some(agent_id.to_string()),
            items,
        })
    }

    async fn launch_coder(&self, req: &LaunchCoderRequest) -> AdapterResult<Uuid> {
        let agent = self.agent_for_provider(&req.provider)?;
        let prompt = format!(
            "order up task `{title}` (run `{run}`, session `{session}`, model `{model}`).\n\n\
             {body}\n\n\
             For long tasks, you may post a fenced `{cp_fence}` JSON block (`completed_steps`, `verified_checks`, `next_step`, and optional pushed WIP `branch`/`head`) so recovery resumes cleanly without repeating work.\n\
             When finished, push your signed branch to origin, open or update a draft PR (do not merge; omit `pr_url` only if the forge has no pull requests) and reply in this thread with a fenced `{fence}` JSON block:\n\
             ```{fence}\n\
             {{\"status\":\"done\",\"head\":\"<40-hex-commit-sha>\",\"branch\":\"<pushed-branch>\",\"pr_url\":\"<optional-draft-pr-url>\"}}\n\
             ```\n\
             If blocked or unable to complete, reply with `{{\"status\":\"error\",\"reason\":\"<concise reason>\"}}` inside a `{fence}` block.",
            title = req.title,
            run = req.run_id,
            session = req.session,
            model = req.model,
            body = req.prompt,
            cp_fence = crate::paseo::CODER_CHECKPOINT_FENCE,
            fence = CODER_RESULT_FENCE,
        );

        // Same-provider Voltage/Buzz S3 checkpoint recovery: reply inside the
        // existing Buzz thread so `buzz-sandbox-reaper --mention-launch`
        // restores the verified S3 workspace checkpoint into the new Pod.
        let resume_root = req.resume.as_ref().and_then(|r| {
            (r.buzz_agent_pubkey == agent.pubkey
                && r.buzz_channel_id == self.config.channel_id
                && is_hex64(&r.buzz_thread_root))
            .then_some(r.buzz_thread_root.as_str())
        });

        let (root_event_id, mention) = if let Some(ref je) = self.config.job_events {
            let kitchen = req
                .kitchen_id
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .ok_or_else(|| {
                    AdapterError::refused(
                        None,
                        "job_events enabled but launch request is missing kitchen_id",
                    )
                })?;
            let repository = req
                .repository
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .ok_or_else(|| {
                    AdapterError::refused(
                        None,
                        "job_events enabled but launch request is missing repository",
                    )
                })?;
            let project = sanitize_scope_project(req.target_id.as_deref(), repository);
            let run_str = req.run_id.to_string();
            let session_str = req.session.to_string();
            let attempt_str = req.attempt.to_string();

            // Establish thread_root without mentioning the agent so the sandbox
            // manager does not wake a Pod before Op::JobBind completes.
            let thread_root = match resume_root {
                Some(existing) => existing.to_owned(),
                None => {
                    let root_header = format!(
                        "order up task `{}` (run `{}`, attempt `{}`).",
                        req.title, req.run_id, req.attempt
                    );
                    self.send_message(&self.config.channel_id, None, None, &root_header)
                        .await?
                        .id
                }
            };
            bind_job_events(
                self.runner.as_ref(),
                je,
                &JobBindInput {
                    producer: &agent.pubkey,
                    channel_id: &self.config.channel_id,
                    thread_root: &thread_root,
                    repository,
                    attempt_number: req.attempt,
                    kitchen,
                    run: &run_str,
                    session: &session_str,
                    attempt: &attempt_str,
                    project: &project,
                    read_only: false,
                    review_pr: None,
                },
            )
            .await?;
            let mention = self
                .send_message(
                    &self.config.channel_id,
                    Some(&agent.pubkey),
                    Some(&thread_root),
                    &prompt,
                )
                .await
                .map_err(mention_error)?;
            (thread_root, mention)
        } else {
            let mention = self
                .send_message(
                    &self.config.channel_id,
                    Some(&agent.pubkey),
                    resume_root,
                    &prompt,
                )
                .await
                .map_err(mention_error)?;
            (resume_root.unwrap_or(&mention.id).to_owned(), mention)
        };
        self.save_binding(BuzzThreadBinding {
            session_id: req.session.to_string(),
            run_id: req.run_id.to_string(),
            role: "implement".to_owned(),
            provider: req.provider.clone(),
            agent_pubkey: agent.pubkey.clone(),
            channel_id: self.config.channel_id.clone(),
            root_event_id,
            resume_event_id: resume_root.map(|_| mention.id),
            resume_created_at: resume_root.and(mention.created_at),
        })
        .await
        .map_err(|err| AdapterError::MentionUncertain(Box::new(err)))?;
        Ok(req.session)
    }

    async fn launch_structured_review(&self, req: &LaunchReviewRequest) -> AdapterResult<Value> {
        if self.config.job_events.is_some() {
            return Err(AdapterError::refused(
                None,
                "Buzz relay cannot launch a read-only review with job events",
            ));
        }
        let agent = self.agent_for_provider(&req.provider)?;
        let header = format!(
            "order up independent review `{title}` (run `{run}`, session `{session}`, commit `{head}`, model `{model}`).\n",
            title = req.title,
            run = req.run_id,
            session = req.session,
            head = req.head,
            model = req.model,
        );
        let prompt = with_worker_header(&req.remote_prompt().await?, &header);
        let event_id = self
            .send_message(&self.config.channel_id, Some(&agent.pubkey), None, &prompt)
            .await?
            .id;
        self.save_binding(BuzzThreadBinding {
            session_id: req.session.to_string(),
            run_id: req.run_id.to_string(),
            role: req.role.clone(),
            provider: req.provider.clone(),
            agent_pubkey: agent.pubkey.clone(),
            channel_id: self.config.channel_id.clone(),
            root_event_id: event_id.clone(),
            resume_event_id: None,
            resume_created_at: None,
        })
        .await?;

        let deadline = Instant::now() + parse_wait_timeout(&req.wait_timeout);
        let poll = Duration::from_secs(self.config.review_poll_interval_secs.max(1));
        loop {
            let events = self
                .read_thread(&self.config.channel_id, &event_id, None)
                .await?;
            if let Some(verdict) = parse_review_reply_for_role(&events, &agent.pubkey, &req.role) {
                return Ok(verdict);
            }
            if Instant::now() >= deadline {
                return Err(AdapterError::Timeout {
                    operation: format!("buzz review thread {event_id}"),
                    timeout: parse_wait_timeout(&req.wait_timeout),
                });
            }
            tokio::time::sleep(poll).await;
        }
    }
}

/// Notification channel posting OrderUp owner calls to a Buzz channel via `buzz` CLI.
#[derive(Clone)]
pub struct BuzzNotifyClient {
    runner: Arc<dyn CommandRunner>,
    cli_path: PathBuf,
    channel_id: String,
    timeout: Duration,
}

impl BuzzNotifyClient {
    pub fn from_buzz_config(
        runner: Arc<dyn CommandRunner>,
        config: &BuzzConfig,
    ) -> AdapterResult<Self> {
        config.validate()?;
        Ok(Self {
            runner,
            cli_path: config.cli_path.clone(),
            channel_id: config.notify_channel().to_owned(),
            timeout: Duration::from_secs(config.timeout_secs.max(5)),
        })
    }
}

#[async_trait]
impl NotifyChannel for BuzzNotifyClient {
    fn name(&self) -> &'static str {
        "buzz"
    }

    fn capabilities(&self) -> &'static [Capability] {
        &[
            Capability::Push,
            Capability::Conversation,
            Capability::Record,
        ]
    }

    async fn notify(
        &self,
        person: &str,
        item: &Notification,
        link: Option<&str>,
    ) -> AdapterResult<bool> {
        let mut text = match item
            .title
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            Some(title) => format!("**{title}** (for {person})\n{}", item.body),
            None => format!("(for {person})\n{}", item.body),
        };
        if let Some(url) = link.map(str::trim).filter(|s| !s.is_empty()) {
            text.push_str(&format!("\n{url}"));
        }
        let args = vec![
            "--format".to_owned(),
            "json".to_owned(),
            "messages".to_owned(),
            "send".to_owned(),
            "--channel".to_owned(),
            self.channel_id.clone(),
            "--content".to_owned(),
            "-".to_owned(),
        ];
        let spec = CommandSpec::new(self.cli_path.to_string_lossy().into_owned(), args)
            .with_stdin(text.into_bytes())
            .with_timeout(self.timeout);
        let out = run_checked(self.runner.as_ref(), spec).await?;
        let _ = parse_send_event_id(&out.stdout_utf8()?)?;
        Ok(true)
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn coder_failure_categories_never_carry_worker_prose() {
        use super::{CoderFailureCategory as Category, CoderThreadState as State};
        let classify = |body: &str| {
            let message = format!("```{CODER_RESULT_FENCE}\n{body}\n```");
            super::parse_coder_messages(std::iter::once(message.as_str()))
        };
        assert_eq!(
            classify(
                r#"{"status":"error","category":"publication_unavailable","reason":"private"}"#
            ),
            State::Error(Category::PublicationUnavailable)
        );
        assert_eq!(
            classify(r#"{"status":"error","category":"private text","reason":"private"}"#),
            State::Error(Category::WorkerReported)
        );
        assert_eq!(
            classify(r#"{"status":"done","head":"abc","branch":"feat/x"}"#),
            State::Error(Category::InvalidResult)
        );
    }

    use super::*;

    #[tokio::test]
    async fn a_finished_reply_survives_conversation_until_the_next_launch() {
        let tmp = tempfile::tempdir().unwrap();
        let worker = "a".repeat(64);
        let owner = "b".repeat(64);
        let root = "c".repeat(64);
        let cfg = BuzzConfig {
            cli_path: PathBuf::from("/usr/local/bin/buzz"),
            channel_id: "11111111-1111-4111-8111-111111111111".to_owned(),
            notify_channel_id: None,
            state_file: tmp.path().join("threads.json"),
            agents: std::collections::BTreeMap::from([(
                "codex-sandbox".to_owned(),
                BuzzAgentConfig {
                    pubkey: worker.clone(),
                    family: "openai".to_owned(),
                    models: vec!["gpt-5.4".to_owned()],
                    review_model: None,
                },
            )]),
            review_poll_interval_secs: 1,
            timeout_secs: 10,
            job_events: None,
        };
        let accepted = |id: &str| format!(r#"{{"event_id":"{id}","accepted":true,"message":""}}"#);
        let resumed = "d".repeat(64);
        let runner = Arc::new(StubBuzzRunner::new(vec![
            accepted(&root),
            accepted(&resumed),
        ]));
        let client = BuzzRelayClient::new(runner.clone(), cfg).unwrap();
        let event = |id: &str, pubkey: &str, content: &str| BuzzEvent {
            id: id.to_owned(),
            pubkey: pubkey.to_owned(),
            content: content.to_owned(),
            created_at: 1_700_000_000,
        };
        let mut request = LaunchCoderRequest {
            run_id: Uuid::new_v4(),
            attempt: 1,
            session: Uuid::new_v4(),
            provider: "codex-sandbox".to_owned(),
            model: "gpt-5.4".to_owned(),
            mode: "workspace-write".to_owned(),
            cwd: tmp.path().to_path_buf(),
            prompt: "Synthetic task".to_owned(),
            title: "DEMO-1".to_owned(),
            identifier: None,
            project_name: None,
            task_title: None,
            kitchen_id: None,
            repository: None,
            target_id: None,
            extra_env: Vec::new(),
            resume: None,
            workspace_id: None,
        };
        client.launch_coder(&request).await.unwrap();
        let query = |session| FindSessionQuery {
            run_id: request.run_id,
            session,
            role: "implement".to_owned(),
            provider: "codex-sandbox".to_owned(),
            model: "gpt-5.4".to_owned(),
            expected_cwd: tmp.path().to_path_buf(),
            for_cleanup: false,
        };
        let observe = |session| {
            let query = query(session);
            let client = &client;
            async move {
                match client.find_coder(&query).await.unwrap() {
                    Some(ObservedSession::Found {
                        status,
                        remote_candidate,
                        failure,
                        ..
                    }) => (status, remote_candidate.map(|c| c.head), failure),
                    other => panic!("unexpected observation: {other:?}"),
                }
            }
        };

        let head = "1".repeat(40);
        let replies = [
            (
                format!(r#"{{"status":"done","head":"{head}","branch":"feat/synthetic"}}"#),
                ("idle".to_owned(), Some(head.clone()), None),
            ),
            (
                r#"{"status":"error","category":"publication_unavailable"}"#.to_owned(),
                (
                    "error".to_owned(),
                    None,
                    Some(CoderFailureCategory::PublicationUnavailable),
                ),
            ),
        ];
        let mut history = Vec::new();
        for (result, expected) in replies {
            history = vec![
                event(&root, &owner, "task"),
                event(
                    "result",
                    &worker,
                    &format!("```{CODER_RESULT_FENCE}\n{result}\n```"),
                ),
                event("comment", &owner, "Thanks, one question."),
                event("answer", &worker, "Answered in plain text."),
            ];
            *runner.thread.lock().unwrap() = Some(history.clone());
            assert_eq!(observe(request.session).await, expected);
            let inspected = client.inspect_agent(request.session).await.unwrap();
            assert_eq!(inspected.status, expected.0);
        }

        // A resume in the same thread is a new turn: the old result is gone.
        *runner.thread.lock().unwrap() = None;
        let first = request.session;
        request.session = Uuid::new_v4();
        request.attempt = 2;
        request.resume = Some(crate::paseo::CoderResumeTarget {
            buzz_channel_id: "11111111-1111-4111-8111-111111111111".to_owned(),
            buzz_thread_root: root.clone(),
            buzz_agent_pubkey: worker.clone(),
        });
        client.launch_coder(&request).await.unwrap();
        history.push(event(&resumed, &owner, "resume"));
        history.push(event("progress", &worker, "Working on it."));
        *runner.thread.lock().unwrap() = Some(history);
        assert_ne!(first, request.session);
        assert_eq!(
            observe(request.session).await,
            ("running".to_owned(), None, None)
        );

        // An unreadable thread keeps the bound worker identified.
        *runner.thread.lock().unwrap() = None;
        assert_eq!(
            observe(request.session).await,
            (crate::paseo::REPLY_UNREAD_STATUS.to_owned(), None, None)
        );
    }

    #[test]
    fn parse_coder_reply_ignores_non_agent_messages_and_validates_candidate() {
        let agent_pk = "a".repeat(64);
        let human_pk = "b".repeat(64);
        let sha = "1".repeat(40);
        let events = vec![
            BuzzEvent {
                id: "0".repeat(64),
                pubkey: human_pk.clone(),
                content: format!(
                    "```order-up-result\n{{\"status\":\"done\",\"head\":\"{sha}\",\"branch\":\"spoof\"}}\n```"
                ),
                created_at: 100,
            },
            BuzzEvent {
                id: "2".repeat(64),
                pubkey: agent_pk.clone(),
                content: "Working on it...".to_owned(),
                created_at: 101,
            },
        ];
        assert_eq!(
            parse_coder_reply(&events, &agent_pk),
            CoderThreadState::Running
        );

        let mut with_done = events;
        with_done.push(BuzzEvent {
            id: "3".repeat(64),
            pubkey: agent_pk.clone(),
            content: format!(
                "Done!\n```order-up-result\n{{\"status\":\"done\",\"head\":\"{sha}\",\"branch\":\"feat/buzz-1\",\"pr_url\":\"https://github.com/acme/repo/pull/42\"}}\n```"
            ),
            created_at: 102,
        });
        assert_eq!(
            parse_coder_reply(&with_done, &agent_pk),
            CoderThreadState::Done(RemoteCandidateRef {
                head: sha,
                branch: "feat/buzz-1".to_owned(),
                pr_url: Some("https://github.com/acme/repo/pull/42".to_owned()),
            })
        );
    }

    #[test]
    fn parse_coder_messages_preserves_trimmed_pr_spelling_or_omits_invalid_url() {
        let head = "1".repeat(40);
        let branch = "feat/buzz-1";
        let max = "https://github.com/Acme/Repo/pull/18446744073709551615";
        for (input, expected) in [
            (
                Some(" \thttps://github.com/Acme/Repo/pull/42/\n"),
                Some("https://github.com/Acme/Repo/pull/42/"),
            ),
            (Some(max), Some(max)),
            (Some("https://GitHub.com/acme/repo/pull/42"), None),
            (Some("https://example.com/acme/repo/pull/42"), None),
            (
                Some("https://github.com/acme/repo/pull/18446744073709551616"),
                None,
            ),
            (Some("https://github.com/acme/repo/pull/0"), None),
            (Some("https://github.com/acme/repo/pull/042"), None),
            (Some("https://github.com/acme/repo/pull/42?x"), None),
            (Some("https://github.com/acme/repo/pull/42//"), None),
            (Some(" \t\n"), None),
            (None, None),
        ] {
            let mut result = json!({"status": "done", "head": head, "branch": branch});
            if let Some(url) = input {
                result["pr_url"] = json!(url);
            }
            let message = format!("```order-up-result\n{result}\n```");
            assert_eq!(
                parse_coder_messages(std::iter::once(message.as_str())),
                CoderThreadState::Done(RemoteCandidateRef {
                    head: head.clone(),
                    branch: branch.to_owned(),
                    pr_url: expected.map(str::to_owned),
                }),
                "pr_url = {input:?}"
            );
        }
    }

    #[test]
    fn parse_review_reply_extracts_verdict_from_expected_reviewer_only() {
        let reviewer_pk = "c".repeat(64);
        let other_pk = "d".repeat(64);
        let events = vec![
            BuzzEvent {
                id: "1".repeat(64),
                pubkey: other_pk,
                content: "```order-up-review\n{\"verdict\":\"pass\",\"findings\":[],\"test_integrity\":{\"weakened\":false,\"hardcoded_or_special_cased\":false,\"notes\":\"spoof\"},\"within_task_scope\":true}\n```".to_owned(),
                created_at: 1,
            },
            BuzzEvent {
                id: "2".repeat(64),
                pubkey: reviewer_pk.clone(),
                content: "Looks solid.\n```order-up-review\n{\"verdict\":\"pass\",\"findings\":[],\"test_integrity\":{\"weakened\":false,\"hardcoded_or_special_cased\":false,\"notes\":\"verified cleanly\"},\"within_task_scope\":true}\n```".to_owned(),
                created_at: 2,
            },
        ];
        let verdict = parse_review_reply(&events, &reviewer_pk).expect("verdict");
        assert_eq!(verdict["verdict"], "pass");
        assert_eq!(verdict["test_integrity"]["notes"], "verified cleanly");
    }

    #[test]
    fn parse_review_reply_for_role_handles_tie_breaker_and_rejects_spoofs() {
        let tb_pk = "e".repeat(64);
        let other_pk = "f".repeat(64);
        let events = vec![
            BuzzEvent {
                id: "1".repeat(64),
                pubkey: other_pk,
                content: "```order-up-review\n{\"resolutions\":[{\"finding_id\":\"F1\",\"decision\":\"accept_coder\",\"rationale\":\"spoof\"}],\"summary\":\"spoof\"}\n```".to_owned(),
                created_at: 1,
            },
            BuzzEvent {
                id: "2".repeat(64),
                pubkey: tb_pk.clone(),
                content: "```order-up-review\n{\"verdict\":\"pass\",\"findings\":[],\"test_integrity\":{\"weakened\":false,\"hardcoded_or_special_cased\":false,\"notes\":\"wrong schema\"},\"within_task_scope\":true}\n```".to_owned(),
                created_at: 2,
            },
            BuzzEvent {
                id: "3".repeat(64),
                pubkey: tb_pk.clone(),
                content: "Adjudicated.\n```order-up-review\n{\"resolutions\":[{\"finding_id\":\"F1\",\"decision\":\"accept_coder\",\"rationale\":\"Invariant holds.\"}],\"summary\":\"Overturned F1.\"}\n```".to_owned(),
                created_at: 3,
            },
        ];
        // Tie-breaker role accepts the valid tie-breaker payload from expected pubkey only.
        let tb =
            parse_review_reply_for_role(&events, &tb_pk, "tie-breaker").expect("tie-breaker reply");
        assert_eq!(tb["summary"], "Overturned F1.");
        let validated = crate::paseo::evaluate_tie_breaker_verdict(&tb, &["F1".to_owned()])
            .expect("strict tie-breaker validation");
        assert!(validated.verdict().resolutions()[0].is_accept_coder());

        // Standard review role extracts the verdict payload when it is the latest block
        // from the assigned reviewer, and fails closed when a newer non-verdict block follows.
        let std =
            parse_review_reply_for_role(&events[..2], &tb_pk, "review").expect("standard reply");
        assert_eq!(std["verdict"], "pass");
        assert!(
            parse_review_reply_for_role(&events, &tb_pk, "review").is_none(),
            "ordinary review must fail closed on a newer non-verdict block instead of falling back"
        );

        // Ordinary review: earlier valid `pass` followed by a truncated fence, JSON array,
        // or same-message second malformed fence must fail closed instead of returning `pass`.
        let mut std_then_truncated = vec![events[1].clone()];
        std_then_truncated.push(BuzzEvent {
            id: "8".repeat(64),
            pubkey: tb_pk.clone(),
            content: "```order-up-review\n{\"verdict\":\"changes\"".to_owned(),
            created_at: 8,
        });
        assert!(parse_review_reply(&std_then_truncated, &tb_pk).is_none());

        let mut std_then_array = vec![events[1].clone()];
        std_then_array.push(BuzzEvent {
            id: "9".repeat(64),
            pubkey: tb_pk.clone(),
            content: "```order-up-review\n[\"pass\",[],{},true]\n```".to_owned(),
            created_at: 9,
        });
        assert!(parse_review_reply(&std_then_array, &tb_pk).is_none());

        let same_msg_std = vec![BuzzEvent {
            id: "a".repeat(64),
            pubkey: tb_pk.clone(),
            content: "```order-up-review\n{\"verdict\":\"pass\",\"findings\":[]}\n```\nCorrection:\n```order-up-review\n{\"findings\":[]}\n```".to_owned(),
            created_at: 10,
        }];
        assert!(parse_review_reply(&same_msg_std, &tb_pk).is_none());

        // Mixed fenced + trailing malformed bare JSON in the same message fails closed
        // for BOTH ordinary review and tie-breaker roles.
        let mixed_std = vec![BuzzEvent {
            id: "b".repeat(64),
            pubkey: tb_pk.clone(),
            content: "```order-up-review\n{\"verdict\":\"pass\",\"findings\":[]}\n```\n{\"verdict\":\"changes\"".to_owned(),
            created_at: 11,
        }];
        assert!(
            parse_review_reply(&mixed_std, &tb_pk).is_none(),
            "trailing malformed bare JSON after fenced pass must fail closed"
        );
        let mixed_tb = vec![BuzzEvent {
            id: "c".repeat(64),
            pubkey: tb_pk.clone(),
            content: "```order-up-review\n{\"resolutions\":[{\"finding_id\":\"F1\",\"decision\":\"accept_coder\",\"rationale\":\"ok\"}],\"summary\":\"Accept\"}\n```\n{\"resolutions\":[{\"finding_id\":\"F1\",\"decision\":\"uphold_reviewer\"".to_owned(),
            created_at: 12,
        }];
        assert!(
            parse_review_reply_for_role(&mixed_tb, &tb_pk, "tie-breaker").is_none(),
            "trailing malformed bare JSON after fenced tie-breaker accept must fail closed"
        );

        // Separate newer message with prose prefix + bare JSON (valid AND truncated)
        // supersedes earlier fenced pass/accept across both roles.
        let mut separate_std_truncated = vec![events[1].clone()];
        separate_std_truncated.push(BuzzEvent {
            id: "d".repeat(64),
            pubkey: tb_pk.clone(),
            content: "Correction:\n{\"verdict\":\"changes\"".to_owned(),
            created_at: 13,
        });
        assert!(
            parse_review_reply(&separate_std_truncated, &tb_pk).is_none(),
            "separate prose-prefixed truncated JSON must not fall back to earlier pass"
        );
        let mut separate_std_valid = vec![events[1].clone()];
        separate_std_valid.push(BuzzEvent {
            id: "e".repeat(64),
            pubkey: tb_pk.clone(),
            content: "Correction:\n{\"verdict\":\"changes\",\"findings\":[],\"test_integrity\":{\"weakened\":false,\"hardcoded_or_special_cased\":false,\"notes\":\"updated\"},\"within_task_scope\":true}".to_owned(),
            created_at: 14,
        });
        assert_eq!(
            parse_review_reply(&separate_std_valid, &tb_pk).unwrap()["verdict"],
            "changes"
        );
        let mut separate_tb_truncated = vec![events[2].clone()];
        separate_tb_truncated.push(BuzzEvent {
            id: "f".repeat(64),
            pubkey: tb_pk.clone(),
            content: "Correction:\n{\"resolutions\":[{\"finding_id\":\"F1\",\"decision\":\"uphold_reviewer\"".to_owned(),
            created_at: 15,
        });
        assert!(
            parse_review_reply_for_role(&separate_tb_truncated, &tb_pk, "tie-breaker").is_none(),
            "separate prose-prefixed truncated tie-breaker JSON must fail closed"
        );
        let mut separate_tb_valid = vec![events[2].clone()];
        separate_tb_valid.push(BuzzEvent {
            id: "0".repeat(64),
            pubkey: tb_pk.clone(),
            content: "Correction:\n{\"resolutions\":[{\"finding_id\":\"F1\",\"decision\":\"uphold_reviewer\",\"rationale\":\"Real bug.\"}],\"summary\":\"Upheld F1.\"}".to_owned(),
            created_at: 16,
        });
        assert_eq!(
            parse_review_reply_for_role(&separate_tb_valid, &tb_pk, "tie-breaker").unwrap()
                ["resolutions"][0]["decision"],
            "uphold_reviewer"
        );

        // Same-line inline structured corrections (valid AND malformed) for both roles.
        let mut inline_std_valid = vec![events[1].clone()];
        inline_std_valid.push(BuzzEvent {
            id: "1".repeat(64),
            pubkey: tb_pk.clone(),
            content: "Correction: {\"verdict\":\"changes\",\"findings\":[],\"test_integrity\":{\"weakened\":false,\"hardcoded_or_special_cased\":false,\"notes\":\"inline\"},\"within_task_scope\":true}".to_owned(),
            created_at: 17,
        });
        assert_eq!(
            parse_review_reply(&inline_std_valid, &tb_pk).unwrap()["verdict"],
            "changes"
        );
        let mut inline_std_malformed = vec![events[1].clone()];
        inline_std_malformed.push(BuzzEvent {
            id: "2".repeat(64),
            pubkey: tb_pk.clone(),
            content: "Correction: {\"verdict\":\"changes\"".to_owned(),
            created_at: 18,
        });
        assert!(parse_review_reply(&inline_std_malformed, &tb_pk).is_none());
        let mut inline_tb_valid = vec![events[2].clone()];
        inline_tb_valid.push(BuzzEvent {
            id: "3".repeat(64),
            pubkey: tb_pk.clone(),
            content: "Correction: {\"resolutions\":[{\"finding_id\":\"F1\",\"decision\":\"uphold_reviewer\",\"rationale\":\"Confirmed.\"}],\"summary\":\"Upheld.\"}".to_owned(),
            created_at: 19,
        });
        assert_eq!(
            parse_review_reply_for_role(&inline_tb_valid, &tb_pk, "tie-breaker").unwrap()
                ["resolutions"][0]["decision"],
            "uphold_reviewer"
        );
        let mut inline_tb_malformed = vec![events[2].clone()];
        inline_tb_malformed.push(BuzzEvent {
            id: "4".repeat(64),
            pubkey: tb_pk.clone(),
            content: "Correction: {\"resolutions\":[{\"finding_id\":\"F1\"".to_owned(),
            created_at: 20,
        });
        assert!(parse_review_reply_for_role(&inline_tb_malformed, &tb_pk, "tie-breaker").is_none());

        // Markdown inline-code backtick-wrapped corrections (valid AND truncated) for both roles.
        let mut backtick_std_valid = vec![events[1].clone()];
        backtick_std_valid.push(BuzzEvent {
            id: "5".repeat(64),
            pubkey: tb_pk.clone(),
            content: "Correction: `{\"verdict\":\"changes\",\"findings\":[],\"test_integrity\":{\"weakened\":false,\"hardcoded_or_special_cased\":false,\"notes\":\"bt\"},\"within_task_scope\":true}`".to_owned(),
            created_at: 21,
        });
        assert_eq!(
            parse_review_reply(&backtick_std_valid, &tb_pk).unwrap()["verdict"],
            "changes"
        );
        let mut backtick_std_truncated = vec![events[1].clone()];
        backtick_std_truncated.push(BuzzEvent {
            id: "6".repeat(64),
            pubkey: tb_pk.clone(),
            content: "Correction: `{\"verdict\":\"changes\"`".to_owned(),
            created_at: 22,
        });
        assert!(parse_review_reply(&backtick_std_truncated, &tb_pk).is_none());
        let mut backtick_tb_truncated = vec![events[2].clone()];
        backtick_tb_truncated.push(BuzzEvent {
            id: "7".repeat(64),
            pubkey: tb_pk.clone(),
            content: "Correction: `{\"resolutions\":[{\"finding_id\":\"F1\"`".to_owned(),
            created_at: 23,
        });
        assert!(
            parse_review_reply_for_role(&backtick_tb_truncated, &tb_pk, "tie-breaker").is_none()
        );
        // Truncated inline-code correction ending immediately after opening brace/bracket,
        // plus inline array corrections starting with numbers/booleans/null/minus, must
        // fail closed for both roles.
        for bad_inline in [
            "Correction: `{`",
            "Correction: `[`",
            "Correction: [1]",
            "Correction: [true",
            "Correction: [tru",
            "Correction: [fals",
            "Correction: [nul",
            "Correction: `[tru`",
            "Correction: [null]",
            "Correction: [-1]",
        ] {
            let mut std_brace = vec![events[1].clone()];
            std_brace.push(BuzzEvent {
                id: "8".repeat(64),
                pubkey: tb_pk.clone(),
                content: bad_inline.to_owned(),
                created_at: 24,
            });
            assert!(
                parse_review_reply(&std_brace, &tb_pk).is_none(),
                "truncated `{bad_inline}` must fail closed for review"
            );
            let mut tb_brace = vec![events[2].clone()];
            tb_brace.push(BuzzEvent {
                id: "9".repeat(64),
                pubkey: tb_pk.clone(),
                content: bad_inline.to_owned(),
                created_at: 25,
            });
            assert!(
                parse_review_reply_for_role(&tb_brace, &tb_pk, "tie-breaker").is_none(),
                "truncated `{bad_inline}` must fail closed for tie-breaker"
            );
        }

        // Duplicate JSON keys in either fenced or inline replies (e.g. conflicting
        // `decision` or `verdict` discriminants) must be rejected as Malformed.
        let dup_tb_fenced = vec![BuzzEvent {
            id: "a".repeat(64),
            pubkey: tb_pk.clone(),
            content: "```order-up-review\n{\"resolutions\":[{\"finding_id\":\"F1\",\"decision\":\"uphold_reviewer\",\"decision\":\"accept_coder\",\"rationale\":\"ok\"}],\"summary\":\"s\"}\n```".to_owned(),
            created_at: 26,
        }];
        assert!(parse_review_reply_for_role(&dup_tb_fenced, &tb_pk, "tie-breaker").is_none());
        let dup_tb_inline = vec![BuzzEvent {
            id: "b".repeat(64),
            pubkey: tb_pk.clone(),
            content: "Correction: {\"resolutions\":[{\"finding_id\":\"F1\",\"decision\":\"uphold_reviewer\",\"decision\":\"accept_coder\",\"rationale\":\"ok\"}],\"summary\":\"s\"}".to_owned(),
            created_at: 27,
        }];
        assert!(parse_review_reply_for_role(&dup_tb_inline, &tb_pk, "tie-breaker").is_none());
        let dup_std_fenced = vec![BuzzEvent {
            id: "c".repeat(64),
            pubkey: tb_pk.clone(),
            content: "```order-up-review\n{\"verdict\":\"changes\",\"verdict\":\"pass\",\"findings\":[]}\n```".to_owned(),
            created_at: 28,
        }];
        assert!(parse_review_reply(&dup_std_fenced, &tb_pk).is_none());

        // Adjacent JSON corrections immediately following a consumed JSON object (`}[tru`,
        // `}{"verdict":"changes"...}`, `}{"resolutions":[...`) must supersede or fail closed.
        let adj_std_trunc = vec![BuzzEvent {
            id: "d".repeat(64),
            pubkey: tb_pk.clone(),
            content: "{\"verdict\":\"pass\",\"findings\":[]}[tru".to_owned(),
            created_at: 29,
        }];
        assert!(parse_review_reply(&adj_std_trunc, &tb_pk).is_none());
        let adj_std_closed_bad = vec![BuzzEvent {
            id: "1".repeat(64),
            pubkey: tb_pk.clone(),
            content: "{\"verdict\":\"pass\",\"findings\":[]}[tru]".to_owned(),
            created_at: 33,
        }];
        assert!(parse_review_reply(&adj_std_closed_bad, &tb_pk).is_none());
        let adj_std_obj = vec![BuzzEvent {
            id: "e".repeat(64),
            pubkey: tb_pk.clone(),
            content:
                "{\"verdict\":\"pass\",\"findings\":[]}{\"verdict\":\"changes\",\"findings\":[]}"
                    .to_owned(),
            created_at: 30,
        }];
        assert_eq!(
            parse_review_reply(&adj_std_obj, &tb_pk).unwrap()["verdict"],
            "changes"
        );
        let adj_tb_trunc = vec![BuzzEvent {
            id: "f".repeat(64),
            pubkey: tb_pk.clone(),
            content: "{\"resolutions\":[{\"finding_id\":\"F1\",\"decision\":\"accept_coder\",\"rationale\":\"ok\"}],\"summary\":\"s\"}[tru".to_owned(),
            created_at: 31,
        }];
        assert!(parse_review_reply_for_role(&adj_tb_trunc, &tb_pk, "tie-breaker").is_none());
        let adj_tb_closed_bad = vec![BuzzEvent {
            id: "2".repeat(64),
            pubkey: tb_pk.clone(),
            content: "{\"resolutions\":[{\"finding_id\":\"F1\",\"decision\":\"accept_coder\",\"rationale\":\"ok\"}],\"summary\":\"s\"}[tru]".to_owned(),
            created_at: 34,
        }];
        assert!(parse_review_reply_for_role(&adj_tb_closed_bad, &tb_pk, "tie-breaker").is_none());

        // Same-line inline verdict followed by ` Correction: [invalid]` (or `. Correction: [invalid]`)
        // must also fail closed for both standard review and tie-breaker roles.
        for suffix in [
            " Correction: [invalid]",
            ". Correction: [invalid]",
            " Correction: `[invalid]`",
            " Correction:\n[invalid]",
            " Correction:\n`[invalid]`",
            ". Correction:\n\n[invalid]",
        ] {
            let same_line_std = vec![BuzzEvent {
                id: "9".repeat(64),
                pubkey: tb_pk.clone(),
                content: format!("{{\"verdict\":\"pass\",\"findings\":[]}}{suffix}"),
                created_at: 34,
            }];
            assert!(
                parse_review_reply(&same_line_std, &tb_pk).is_none(),
                "expected same-line inline `{suffix}` to fail closed"
            );
            let same_line_tb = vec![BuzzEvent {
                id: "a".repeat(64),
                pubkey: tb_pk.clone(),
                content: format!(
                    "{{\"resolutions\":[{{\"finding_id\":\"F1\",\"decision\":\"accept_coder\",\"rationale\":\"ok\"}}],\"summary\":\"s\"}}{suffix}"
                ),
                created_at: 34,
            }];
            assert!(
                parse_review_reply_for_role(&same_line_tb, &tb_pk, "tie-breaker").is_none(),
                "expected same-line tie-breaker `{suffix}` to fail closed"
            );
        }

        // Standalone `[tru]`, `Correction: [tru]` in a newer message, and post-fence
        // `[tru]` / `[bad]` in the same message must all fail closed for both roles.
        let earlier_std_pass = BuzzEvent {
            id: "3".repeat(64),
            pubkey: tb_pk.clone(),
            content: "```order-up-review\n{\"verdict\":\"pass\",\"findings\":[]}\n```".to_owned(),
            created_at: 35,
        };
        let earlier_tb_accept = BuzzEvent {
            id: "4".repeat(64),
            pubkey: tb_pk.clone(),
            content: "```order-up-review\n{\"resolutions\":[{\"finding_id\":\"F1\",\"decision\":\"accept_coder\",\"rationale\":\"ok\"}],\"summary\":\"s\"}\n```".to_owned(),
            created_at: 35,
        };
        for bad_sep in [
            "[tru]",
            "Correction: [tru]",
            "Correction: [fals]",
            "[nul]",
            "Correction: [invalid]",
            "Correction: `[invalid]`",
            "Correction:\n[invalid]",
            "Correction:\n`[invalid]`",
            "**Correction:**\n`[invalid]`",
            "**Correction**: `[invalid]`",
            "1. **Correction:**\n`[invalid]`",
            "2) *Correction:* [invalid]",
            "> 1. **Correction:**\n> `[invalid]`",
            "> **Correction:**\n>\n> `[invalid]`",
            "> _Correction:_ [invalid]",
            "Update: [invalid]",
            ">{\"verdict\":\"changes\"",
            ">{\"resolutions\":[{\"finding_id\":\"F1\"",
            "1. {\"verdict\":\"changes\"",
            ">[tru]",
            "Correction: null",
            "Correction: false",
            "Correction: true",
            "Correction: 0",
            "Correction: \"changes\"",
            "Correction: `null`",
            "**Correction:**\n`false`",
            "1. **Correction:**\n> `null`",
            "Correction: nul",
            "Correction: fals",
            "Correction: f",
            "Correction: n",
            "Correction: t",
            "Correction: -",
            "Correction: 1.",
            "Correction: 1e",
            "Correction: 1e+",
            "Correction: \"",
            "Correction:\n-",
            "Correction:\n1.",
            "> Correction:\n>\n> -",
            "> Correction:\n> 1.",
            "Correction: `0` — withdrawing my previous verdict",
            "Correction: 0 — withdrawing my previous verdict",
            "Correction: 0—withdrawn",
            "Correction: 0_withdrawn",
            "Correction: 0*withdrawn",
            "Correction: 0. Withdrawn",
            "Correction: 42! Retracting my verdict",
            "Correction: 42: retracting the previous verdict",
            "Correction: -1, retracting earlier ruling",
            "Correction: false—withdrawn",
            "Correction: null: retracting",
            "Correction: true. Withdrawn",
            "**Correction:** `42` (retracting earlier pass)",
            "\"changes\"",
            "null",
            "false",
            "true",
            "0",
            "42",
            "-1.5",
            "1e400",
            "-1e400",
            "`\"changes\"`",
            "`null`",
            "`1e400`",
            "> \"changes\"",
            "> null",
            "> null\n>",
            "> \"changes\"\n>",
            "> `1e400`\n>",
            ">\n> false",
        ] {
            let sep_std = vec![
                earlier_std_pass.clone(),
                BuzzEvent {
                    id: "5".repeat(64),
                    pubkey: tb_pk.clone(),
                    content: bad_sep.to_owned(),
                    created_at: 36,
                },
            ];
            assert!(
                parse_review_reply(&sep_std, &tb_pk).is_none(),
                "expected separate-message malformed array `{bad_sep}` to fail closed"
            );
            let sep_tb = vec![
                earlier_tb_accept.clone(),
                BuzzEvent {
                    id: "6".repeat(64),
                    pubkey: tb_pk.clone(),
                    content: bad_sep.to_owned(),
                    created_at: 36,
                },
            ];
            assert!(
                parse_review_reply_for_role(&sep_tb, &tb_pk, "tie-breaker").is_none(),
                "expected separate-message tie-breaker malformed array `{bad_sep}` to fail closed"
            );
        }
        // Valid Markdown-prefixed JSON corrections (e.g. blockquoted `>{"verdict":"changes",...}`
        // or ordered-list `1. {...}`) must supersede an earlier pass / accept_coder ruling.
        for valid_std_corr in [
            ">{\"verdict\":\"changes\",\"findings\":[]}",
            "1. {\"verdict\":\"changes\",\"findings\":[]}",
            "- {\"verdict\":\"changes\",\"findings\":[]}",
        ] {
            let events = vec![
                earlier_std_pass.clone(),
                BuzzEvent {
                    id: "a".repeat(64),
                    pubkey: tb_pk.clone(),
                    content: valid_std_corr.to_owned(),
                    created_at: 36,
                },
            ];
            let parsed = parse_review_reply(&events, &tb_pk)
                .unwrap_or_else(|| panic!("expected `{valid_std_corr}` to supersede earlier pass"));
            assert_eq!(parsed["verdict"], "changes");
        }
        for valid_tb_corr in [
            ">{\"resolutions\":[{\"finding_id\":\"F1\",\"decision\":\"uphold_reviewer\",\"rationale\":\"confirmed\"}],\"summary\":\"upheld\"}",
            "1. {\"resolutions\":[{\"finding_id\":\"F1\",\"decision\":\"uphold_reviewer\",\"rationale\":\"confirmed\"}],\"summary\":\"upheld\"}",
        ] {
            let events = vec![
                earlier_tb_accept.clone(),
                BuzzEvent {
                    id: "b".repeat(64),
                    pubkey: tb_pk.clone(),
                    content: valid_tb_corr.to_owned(),
                    created_at: 36,
                },
            ];
            let parsed = parse_review_reply_for_role(&events, &tb_pk, "tie-breaker")
                .unwrap_or_else(|| {
                    panic!("expected `{valid_tb_corr}` to supersede earlier accept_coder")
                });
            assert_eq!(parsed["resolutions"][0]["decision"], "uphold_reviewer");
        }
        // Long single-line untrusted replies with tens of thousands of rejected
        // bracket/brace candidates must stay strictly linear (no quadratic prefix rescan).
        for long_prose in [
            "x[foo]".repeat(50_000),
            "[foo] ".repeat(50_000),
            "x{foo} ".repeat(50_000),
            "x: [foo] ".repeat(50_000),
        ] {
            let events = vec![
                earlier_std_pass.clone(),
                BuzzEvent {
                    id: "c".repeat(64),
                    pubkey: tb_pk.clone(),
                    content: long_prose,
                    created_at: 36,
                },
            ];
            let parsed = parse_review_reply(&events, &tb_pk)
                .expect("ordinary non-JSON long prose must remain Missing without stalling");
            assert_eq!(parsed["verdict"], "pass");
        }
        for bad_post_fence in [
            "[tru]",
            "[invalid]",
            "Correction: [tru]",
            "Correction: [invalid]",
            "Correction: `[invalid]`",
            "Correction:\n[invalid]",
            "Correction: null",
            "Correction: false",
            "\"changes\"",
            "null",
            "false",
            "true",
            "0",
            "1e400",
            "`\"changes\"`",
            "`null`",
            "> null\n>",
            "> \"changes\"\n>",
            "> `1e400`\n>",
        ] {
            let pf_std = vec![BuzzEvent {
                id: "7".repeat(64),
                pubkey: tb_pk.clone(),
                content: format!(
                    "```order-up-review\n{{\"verdict\":\"pass\",\"findings\":[]}}\n```\n{bad_post_fence}"
                ),
                created_at: 37,
            }];
            assert!(
                parse_review_reply(&pf_std, &tb_pk).is_none(),
                "expected post-fence `{bad_post_fence}` to fail closed"
            );
            let pf_tb = vec![BuzzEvent {
                id: "8".repeat(64),
                pubkey: tb_pk.clone(),
                content: format!(
                    "```order-up-review\n{{\"resolutions\":[{{\"finding_id\":\"F1\",\"decision\":\"accept_coder\",\"rationale\":\"ok\"}}],\"summary\":\"s\"}}\n```\n{bad_post_fence}"
                ),
                created_at: 37,
            }];
            assert!(
                parse_review_reply_for_role(&pf_tb, &tb_pk, "tie-breaker").is_none(),
                "expected post-fence tie-breaker `{bad_post_fence}` to fail closed"
            );
        }
        let adj_tb_obj = vec![BuzzEvent {
            id: "0".repeat(64),
            pubkey: tb_pk.clone(),
            content: "{\"resolutions\":[{\"finding_id\":\"F1\",\"decision\":\"accept_coder\",\"rationale\":\"ok\"}],\"summary\":\"s\"}{\"resolutions\":[{\"finding_id\":\"F1\",\"decision\":\"uphold_reviewer\",\"rationale\":\"bug\"}],\"summary\":\"u\"}".to_owned(),
            created_at: 32,
        }];
        assert_eq!(
            parse_review_reply_for_role(&adj_tb_obj, &tb_pk, "tie-breaker").unwrap()["resolutions"]
                [0]["decision"],
            "uphold_reviewer"
        );

        // Spoofed pubkey is rejected for tie-breaker too.
        assert!(parse_review_reply_for_role(&events[..1], &tb_pk, "tie-breaker").is_none());

        // Malformed latest tie-breaker correction (missing summary OR broken JSON) must
        // fail closed instead of falling back to an earlier stale `accept_coder` ruling.
        let mut stale_then_missing_summary = vec![events[2].clone()];
        stale_then_missing_summary.push(BuzzEvent {
            id: "4".repeat(64),
            pubkey: tb_pk.clone(),
            content: "Correction.\n```order-up-review\n{\"resolutions\":[{\"finding_id\":\"F1\",\"decision\":\"uphold_reviewer\",\"rationale\":\"Wait, real bug.\"}]}\n```".to_owned(),
            created_at: 4,
        });
        assert!(
            parse_review_reply_for_role(&stale_then_missing_summary, &tb_pk, "tie-breaker")
                .is_none(),
            "malformed latest tie-breaker block must not fall back to earlier ruling"
        );

        let mut stale_then_broken_json = vec![events[2].clone()];
        stale_then_broken_json.push(BuzzEvent {
            id: "5".repeat(64),
            pubkey: tb_pk.clone(),
            content: "Correction.\n```order-up-review\n{not valid json\n```".to_owned(),
            created_at: 5,
        });
        assert!(
            parse_review_reply_for_role(&stale_then_broken_json, &tb_pk, "tie-breaker").is_none(),
            "unparseable latest tie-breaker fence must not fall back to earlier ruling"
        );

        // Same-message multiple fences: earlier valid `accept_coder` followed by a
        // malformed correction in the SAME message must fail closed.
        let same_message_correction = vec![BuzzEvent {
            id: "6".repeat(64),
            pubkey: tb_pk.clone(),
            content: "Initial thought:\n```order-up-review\n{\"resolutions\":[{\"finding_id\":\"F1\",\"decision\":\"accept_coder\",\"rationale\":\"ok\"}],\"summary\":\"Accept\"}\n```\nWait, actually:\n```order-up-review\n{\"resolutions\":[{\"finding_id\":\"F1\",\"decision\":\"uphold_reviewer\",\"rationale\":\"Real bug\"}]}\n```".to_owned(),
            created_at: 6,
        }];
        assert!(
            parse_review_reply_for_role(&same_message_correction, &tb_pk, "tie-breaker").is_none(),
            "same-message malformed later fence must not accept earlier stale ruling"
        );
        assert_eq!(
            extract_review_messages_for_role(
                std::iter::once(same_message_correction[0].content.as_str()),
                "tie-breaker"
            ),
            RemoteReviewExtraction::Malformed
        );

        // Truncated bare JSON correction after an earlier valid `accept_coder` must fail
        // closed as `Malformed` rather than falling back to the earlier ruling.
        let mut stale_then_truncated_bare_json = vec![events[2].clone()];
        stale_then_truncated_bare_json.push(BuzzEvent {
            id: "7".repeat(64),
            pubkey: tb_pk.clone(),
            content: r#"{"resolutions":[{"finding_id":"F1","decision":"uphold_reviewer""#
                .to_owned(),
            created_at: 7,
        });
        assert!(
            parse_review_reply_for_role(&stale_then_truncated_bare_json, &tb_pk, "tie-breaker")
                .is_none(),
            "truncated bare JSON tie-breaker correction must not fall back to earlier ruling"
        );
        assert_eq!(
            extract_review_messages_for_role(
                stale_then_truncated_bare_json
                    .iter()
                    .rev()
                    .map(|ev| ev.content.as_str()),
                "tie-breaker"
            ),
            RemoteReviewExtraction::Malformed
        );
    }

    #[test]
    fn mention_distinguishes_pre_dispatch_errors() {
        assert!(matches!(
            mention_error(AdapterError::Io(std::io::ErrorKind::NotFound.into())),
            AdapterError::Io(_)
        ));
        let failed = |s: &str| {
            mention_error(AdapterError::CommandFailed {
                program: "buzz".into(),
                code: Some(1),
                stderr_tail: s.into(),
            })
        };
        assert!(matches!(
            failed("dial tcp: connection refused"),
            AdapterError::CommandFailed { .. }
        ));
        assert!(matches!(
            failed("connection reset"),
            AdapterError::MentionUncertain(_)
        ));
    }
    #[test]
    fn parse_send_event_id_validates_acceptance_and_hex64() {
        let id = "f".repeat(64);
        let ok = format!(r#"{{"event_id":"{id}","accepted":true,"message":""}}"#);
        assert_eq!(parse_send_event_id(&ok).unwrap(), id);

        let rejected = format!(r#"{{"event_id":"{id}","accepted":false,"message":"denied"}}"#);
        assert!(parse_send_event_id(&rejected)
            .map_err(mention_error)
            .unwrap_err()
            .is_refused());
        assert!(matches!(
            parse_send_event_id("{}").map_err(mention_error),
            Err(AdapterError::MentionUncertain(_))
        ));
    }

    struct StubBuzzRunner {
        thread: Mutex<Option<Vec<BuzzEvent>>>,
        calls: Mutex<Vec<(Vec<String>, String)>>,
        responses: Mutex<std::collections::VecDeque<crate::command::CommandOutput>>,
    }

    impl StubBuzzRunner {
        fn new(responses: Vec<String>) -> Self {
            Self {
                calls: Mutex::new(Vec::new()),
                thread: Mutex::new(None),
                responses: Mutex::new(
                    responses
                        .into_iter()
                        .map(|stdout| crate::command::CommandOutput {
                            status_code: Some(0),
                            stdout: stdout.into_bytes(),
                            stderr: Vec::new(),
                        })
                        .collect(),
                ),
            }
        }
    }

    #[async_trait]
    impl CommandRunner for StubBuzzRunner {
        async fn run(&self, spec: CommandSpec) -> AdapterResult<crate::command::CommandOutput> {
            let stdin = spec
                .stdin
                .as_deref()
                .map(|b| String::from_utf8_lossy(b).into_owned())
                .unwrap_or_default();
            self.calls.lock().unwrap().push((spec.args.clone(), stdin));
            if let Some(thread) = self.thread.lock().unwrap().as_ref() {
                let limit = spec
                    .args
                    .windows(2)
                    .find(|pair| pair[0] == "--limit")
                    .map_or(128, |pair| pair[1].parse::<usize>().unwrap());
                let replies = &thread[1..];
                let start = replies.len().saturating_sub(limit.min(500));
                let window = [&thread[..1], &replies[start..]].concat();
                let stdout = serde_json::to_vec(&window).unwrap();
                if stdout.len() > spec.max_stdout_bytes {
                    return Err(AdapterError::malformed("stdout too large"));
                }
                return Ok(crate::command::CommandOutput {
                    status_code: Some(0),
                    stdout,
                    stderr: vec![],
                });
            }
            let resp = self
                .responses
                .lock()
                .unwrap()
                .pop_front()
                .ok_or_else(|| AdapterError::malformed("unexpected extra buzz CLI call"))?;
            Ok(resp)
        }

        async fn run_tail(
            &self,
            spec: CommandSpec,
            _tail_bytes: usize,
        ) -> AdapterResult<crate::command::CommandOutput> {
            self.run(spec).await
        }
    }

    #[tokio::test]
    async fn direct_job_grant_is_bound_to_scope_without_disclosing_ingest_credentials() {
        let owner = "1".repeat(64);
        let producer = "a".repeat(64);
        let cfg: BuzzJobEventsConfig = serde_json::from_value(json!({
            "sandbox_manager_url":"http://manager:8081","sandbox_manager_token_file":"/run/token",
            "ingest_url":"http://controller:8741/api/v1/job-events", "key_file":"/run/key",
            "state_dir":"/data", "namespace":"buzz-agent-test", "relay_url":"wss://relay.example",
            "chat_owner_pubkey":"2".repeat(64)
        }))
        .unwrap();
        let scope = json!({"kitchen":"k","run":"r","session":"s","attempt":"1","project":"p"});
        let mut req: DirectJobStartRequest = serde_json::from_value(json!({
            "developer":"alice","agent_pubkey":producer,"channel_id":Uuid::new_v4().to_string(),
            "thread_root":"b".repeat(64), "job_events":{"scope":scope,"repository":"test/repo","ingest_token":"observer-secret"}
        })).unwrap();
        let mut issued = json!({"owner":owner,"producer":producer,"scope":scope,"grant_tag":["scope",owner,"claims","signature"]});
        let valid = issued.to_string();
        issued["scope"]["attempt"] = json!("2");
        let runner = StubBuzzRunner::new(vec![issued.to_string(), valid]);
        assert!(sign_direct_job(&runner, &cfg, &mut req).await.is_err());
        assert!(req.job_events.grant.is_none());
        sign_direct_job(&runner, &cfg, &mut req).await.unwrap();
        assert_eq!(req.job_events.owner, Some(owner));
        assert!(req.job_events.grant.is_some());
        for (args, stdin) in runner.calls.lock().unwrap().iter() {
            assert_eq!(args[0], "issue");
            assert!(!stdin.contains("observer-secret"));
            assert_eq!(
                serde_json::from_str::<Value>(stdin).unwrap()["scope"],
                scope
            );
        }
    }

    #[tokio::test]
    async fn buzz_relay_client_launches_persists_observes_and_reviews_over_cli() {
        let tmp = tempfile::tempdir().unwrap();
        let state_file = tmp.path().join("buzz-threads.json");
        let channel_id = Uuid::new_v4().to_string();
        let coder_pk = "a".repeat(64);
        let reviewer_pk = "b".repeat(64);
        let root_id = "1".repeat(64);
        let review_root_id = "2".repeat(64);
        let head_sha = "3".repeat(40);

        let mut agents = BTreeMap::new();
        agents.insert(
            "codex-sandbox".to_owned(),
            BuzzAgentConfig {
                pubkey: coder_pk.clone(),
                family: "openai".to_owned(),
                models: vec!["gpt-5.4".to_owned()],
                review_model: None,
            },
        );
        agents.insert(
            "claude-sandbox".to_owned(),
            BuzzAgentConfig {
                pubkey: reviewer_pk.clone(),
                family: "anthropic".to_owned(),
                models: vec!["claude-sonnet-4-6".to_owned()],
                review_model: None,
            },
        );

        let cfg = BuzzConfig {
            cli_path: PathBuf::from("/usr/local/bin/buzz"),
            channel_id: channel_id.clone(),
            notify_channel_id: None,
            state_file: state_file.clone(),
            agents,
            review_poll_interval_secs: 1,
            timeout_secs: 10,
            job_events: None,
        };

        let thread_reply = serde_json::to_string(&vec![json!({
            "id": "9".repeat(64),
            "pubkey": coder_pk,
            "content": format!("Pushed!\n```order-up-result\n{{\"status\":\"done\",\"head\":\"{head_sha}\",\"branch\":\"order-up/demo-1\",\"pr_url\":\"https://github.com/acme/demo/pull/7\"}}\n```"),
            "created_at": 1700000000
        })])
        .unwrap();
        let review_reply = serde_json::to_string(&vec![json!({
            "id": "8".repeat(64),
            "pubkey": reviewer_pk,
            "content": "```order-up-review\n{\"verdict\":\"pass\",\"findings\":[],\"test_integrity\":{\"weakened\":false,\"hardcoded_or_special_cased\":false,\"notes\":\"\"},\"within_task_scope\":true}\n```",
            "created_at": 1700000010
        })])
        .unwrap();

        let runner = Arc::new(StubBuzzRunner::new(vec![
            format!(r#"{{"event_id":"{root_id}","accepted":true,"message":""}}"#),
            thread_reply,
            format!(r#"{{"event_id":"{review_root_id}","accepted":true,"message":""}}"#),
            review_reply,
            format!(
                r#"{{"event_id":"{}","accepted":true,"message":""}}"#,
                "7".repeat(64)
            ),
        ]));

        let client = BuzzRelayClient::new(runner.clone(), cfg.clone()).unwrap();
        let run_id = Uuid::new_v4();
        let session = Uuid::new_v4();
        let launched = client
            .launch_coder(&LaunchCoderRequest {
                run_id,
                attempt: 1,
                session,
                provider: "codex-sandbox".to_owned(),
                model: "gpt-5.4".to_owned(),
                mode: "workspace-write".to_owned(),
                cwd: tmp.path().to_path_buf(),
                prompt: "Add widget".to_owned(),
                title: "DEMO-1".to_owned(),
                identifier: Some("DEMO-1".to_owned()),
                project_name: Some("Demo".to_owned()),
                task_title: Some("Add widget".to_owned()),
                kitchen_id: None,
                repository: None,
                target_id: None,
                extra_env: Vec::new(),
                resume: None,
                workspace_id: None,
            })
            .await
            .unwrap();
        assert_eq!(launched, session);
        assert!(state_file.is_file());

        // Reload from disk to prove restart persistence works.
        let reloaded = BuzzRelayClient::new(runner.clone(), cfg.clone()).unwrap();
        let obs = reloaded
            .find_coder(&FindSessionQuery {
                run_id,
                session,
                role: "implement".to_owned(),
                provider: "codex-sandbox".to_owned(),
                model: "gpt-5.4".to_owned(),
                expected_cwd: tmp.path().to_path_buf(),
                for_cleanup: false,
            })
            .await
            .unwrap()
            .unwrap();
        match obs {
            ObservedSession::Found {
                id,
                status,
                remote_candidate,
                ..
            } => {
                assert_eq!(id, session);
                assert_eq!(status, "idle");
                assert_eq!(
                    remote_candidate,
                    Some(RemoteCandidateRef {
                        head: head_sha.clone(),
                        branch: "order-up/demo-1".to_owned(),
                        pr_url: Some("https://github.com/acme/demo/pull/7".to_owned()),
                    })
                );
            }
            ObservedSession::Conflict(msg) => panic!("unexpected conflict: {msg}"),
        }

        let review_session = Uuid::new_v4();
        let schema = crate::paseo::verdict_schema(&[]);
        std::fs::write(tmp.path().join("schema.json"), schema.to_string()).unwrap();
        let verdict = reloaded
            .launch_structured_review(&LaunchReviewRequest {
                run_id,
                session: review_session,
                role: "review".to_owned(),
                head: head_sha,
                provider: "claude-sandbox".to_owned(),
                model: "claude-sonnet-4-6".to_owned(),
                mode: "read-only".to_owned(),
                cwd: tmp.path().to_path_buf(),
                prompt: "Review diff".to_owned(),
                title: "Review DEMO-1".to_owned(),
                schema_path: tmp.path().join("schema.json"),
                wait_timeout: "10s".to_owned(),
                extra_env: Vec::new(),
                workspace_id: None,
            })
            .await
            .unwrap();
        assert_eq!(verdict["verdict"], "pass");

        let notifier = BuzzNotifyClient::from_buzz_config(runner.clone(), &cfg).unwrap();
        let sent = notifier
            .notify(
                "operator",
                &Notification::new("Ready for review", "PR #7 is ready"),
                Some("https://github.com/acme/demo/pull/7"),
            )
            .await
            .unwrap();
        assert!(sent);

        let calls = runner.calls.lock().unwrap();
        assert_eq!(calls.len(), 5);
        assert!(calls[0].0.contains(&"--mention".to_owned()));
        assert!(calls[1].0.contains(&"thread".to_owned()));
        assert!(calls[2].0.contains(&"--mention".to_owned()));
        assert!(calls[2].1.contains("`order-up-review`"));
        assert!(calls[2].1.contains(&schema.to_string()));
        assert!(calls[4].1.contains("Ready for review"));
    }

    #[tokio::test]
    async fn buzz_launch_coder_resumes_in_thread_for_matching_agent_and_parses_checkpoints() {
        let tmp = tempfile::tempdir().unwrap();
        let state_file = tmp.path().join("buzz-resume.json");
        let agent_pk = "a".repeat(64);
        let foreign_pk = "f".repeat(64);
        let prior_root = "9".repeat(64);
        let wip_head = "c".repeat(40);
        let channel_id = "00000000-0000-4000-8000-000000000001".to_owned();

        let events = vec![
            BuzzEvent {
                id: "1".repeat(64),
                pubkey: foreign_pk.clone(),
                content: "```order-up-checkpoint\n{\"next_step\":\"hijack\",\"branch\":\"bad\",\"head\":\"0000000000000000000000000000000000000000\"}\n```".to_owned(),
                created_at: 100,
            },
            BuzzEvent {
                id: "2".repeat(64),
                pubkey: agent_pk.clone(),
                content: format!(
                    "Progress:\n```order-up-checkpoint\n{{\"completed_steps\":[\"db\"],\"verified_checks\":[\"cargo test\"],\"next_step\":\"wire api\",\"branch\":\"kitchen/wip-1\",\"head\":\"{wip_head}\"}}\n```"
                ),
                created_at: 110,
            },
        ];
        let parsed = parse_latest_checkpoint(&events, &agent_pk).expect("checkpoint");
        assert_eq!(parsed.completed_steps, vec!["db".to_owned()]);
        assert_eq!(parsed.branch.as_deref(), Some("kitchen/wip-1"));
        assert_eq!(parsed.head.as_deref(), Some(wip_head.as_str()));

        let mut agents = BTreeMap::new();
        agents.insert(
            "codex-sandbox".to_owned(),
            BuzzAgentConfig {
                pubkey: agent_pk.clone(),
                family: "openai".to_owned(),
                models: vec!["gpt-5.4".to_owned()],
                review_model: None,
            },
        );
        let cfg = BuzzConfig {
            cli_path: PathBuf::from("/usr/local/bin/buzz"),
            channel_id: channel_id.clone(),
            notify_channel_id: None,
            state_file,
            agents,
            review_poll_interval_secs: 1,
            timeout_secs: 10,
            job_events: None,
        };
        let runner = Arc::new(StubBuzzRunner::new(vec![
            format!(
                r#"{{"event_id":"{}","accepted":true,"created_at":1700000000,"message":""}}"#,
                "8".repeat(64)
            ),
            format!(
                r#"{{"event_id":"{}","accepted":true,"message":""}}"#,
                "7".repeat(64)
            ),
        ]));

        // 1. Matching agent + channel replies inside existing thread (`--reply-to`).
        let s1 = Uuid::new_v4();
        let request = &LaunchCoderRequest {
            run_id: Uuid::new_v4(),
            attempt: 2,
            session: s1,
            provider: "codex-sandbox".to_owned(),
            model: "gpt-5.4".to_owned(),
            mode: "workspace-write".to_owned(),
            cwd: tmp.path().to_path_buf(),
            prompt: "Resume work".to_owned(),
            title: "DEMO-2".to_owned(),
            identifier: Some("DEMO-2".to_owned()),
            project_name: None,
            task_title: None,
            kitchen_id: None,
            repository: None,
            target_id: None,
            extra_env: Vec::new(),
            resume: Some(crate::paseo::CoderResumeTarget {
                buzz_channel_id: channel_id.clone(),
                buzz_thread_root: prior_root.clone(),
                buzz_agent_pubkey: agent_pk.clone(),
            }),
            workspace_id: None,
        };
        // An accepted mention followed by an unwritable binding is ambiguous.
        let accepted = format!(r#"{{"event_id":"{}","accepted":true}}"#, "a".repeat(64));
        let mut broken = cfg.clone();
        broken.state_file = tmp.path().to_owned();
        let unbound = BuzzRelayClient::new(
            Arc::new(StubBuzzRunner::new(vec![accepted.clone()])),
            broken,
        )
        .unwrap();
        assert!(matches!(
            unbound.launch_coder(request).await,
            Err(AdapterError::MentionUncertain(_))
        ));
        // ID-only acknowledgements still persist a dispatch time across restart.
        let mut id_only = cfg.clone();
        id_only.state_file = tmp.path().join("id-only.json");
        let stub = Arc::new(StubBuzzRunner::new(vec![accepted]));
        let before = time::OffsetDateTime::now_utc().unix_timestamp();
        BuzzRelayClient::new(stub.clone(), id_only.clone())
            .unwrap()
            .launch_coder(request)
            .await
            .unwrap();
        let restored = BuzzRelayClient::new(stub, id_only)
            .unwrap()
            .get_binding(s1)
            .unwrap();
        assert_eq!(restored.resume_event_id, Some("a".repeat(64)));
        assert!((before..=time::OffsetDateTime::now_utc().unix_timestamp())
            .contains(&restored.resume_created_at.unwrap()));

        let client = BuzzRelayClient::new(runner.clone(), cfg).unwrap();
        client.launch_coder(request).await.unwrap();

        let binding = client.get_binding(s1).unwrap();
        let history: Vec<BuzzEvent> = serde_json::from_value(json!([
            {"id":prior_root,"pubkey":agent_pk,"content":"prior checkpoint"},
            {"id":"8".repeat(64)},
            {"id":"new","pubkey":agent_pk,"content":"{\"status\":\"error\"}"}
        ]))
        .unwrap();
        assert!(binding.current_events(history[..1].to_vec()).is_empty());
        assert_eq!(binding.current_events(history.clone()), &history[2..]);

        // 2. Mismatched pubkey fails closed and starts a fresh thread (no `--reply-to`).
        let s2 = Uuid::new_v4();
        client
            .launch_coder(&LaunchCoderRequest {
                run_id: Uuid::new_v4(),
                attempt: 3,
                session: s2,
                provider: "codex-sandbox".to_owned(),
                model: "gpt-5.4".to_owned(),
                mode: "workspace-write".to_owned(),
                cwd: tmp.path().to_path_buf(),
                prompt: "Failover work".to_owned(),
                title: "DEMO-2".to_owned(),
                identifier: Some("DEMO-2".to_owned()),
                project_name: None,
                task_title: None,
                kitchen_id: None,
                repository: None,
                target_id: None,
                extra_env: Vec::new(),
                resume: Some(crate::paseo::CoderResumeTarget {
                    buzz_channel_id: channel_id,
                    buzz_thread_root: prior_root.clone(),
                    buzz_agent_pubkey: foreign_pk,
                }),
                workspace_id: None,
            })
            .await
            .unwrap();

        assert_eq!(binding.resume_created_at, Some(1_700_000_000));
        let mut long = history[..2].to_vec();
        for i in 0..1000 {
            long.push(BuzzEvent {
                id: i.to_string(),
                created_at: 1_700_000_001,
                ..history[0].clone()
            });
        }
        let result = BuzzEvent {
            content: "```order-up-result\n{\"status\":\"failed\"}\n```".into(),
            created_at: 1_700_000_002,
            ..history[2].clone()
        };
        long.push(result.clone());
        let window = [&long[..1], &long[long.len() - 500..]].concat();
        assert_eq!(binding.current_events(window.clone()), &window[1..]);
        // The mention has not propagated yet. Even a full thread with a
        // terminal result must stay running when all its replies are old.
        let mut stale = window.clone();
        for event in &mut stale[1..] {
            event.created_at = 1_699_999_997;
        }
        *runner.thread.lock().unwrap() = Some(stale.clone());
        assert_eq!(client.inspect_agent(s1).await.unwrap().status, "running");
        assert!(client.agent_logs(s1, 500).await.unwrap().items.is_empty());
        let mut persisted = serde_json::to_value(&binding).unwrap();
        persisted
            .as_object_mut()
            .unwrap()
            .remove("resume_created_at");
        let legacy: BuzzThreadBinding = serde_json::from_value(persisted).unwrap();
        assert_eq!(legacy.current_events(stale.clone()), &stale[1..]);
        assert!(legacy.current_events(stale[..500].to_vec()).is_empty());
        stale[1].created_at = 1_699_999_998;
        stale[2].created_at = 0;
        assert_eq!(binding.current_events(stale.clone()), &stale[1..2]);
        *runner.thread.lock().unwrap() = Some(long);
        assert_eq!(client.inspect_agent(s1).await.unwrap().status, "error");
        // The marker fits in 129 replies, but expanding to 256 exceeds
        // the output cap because the older replies are large.
        let mut recent = vec![history[0].clone()];
        recent.extend(vec![
            BuzzEvent {
                content: "x".repeat(140_000),
                id: "older".into(),
                ..history[0].clone()
            };
            128
        ]);
        recent.push(history[1].clone());
        recent.push(result.clone());
        *runner.thread.lock().unwrap() = Some(recent.clone());
        assert_eq!(client.inspect_agent(s1).await.unwrap().status, "error");
        recent.extend(vec![
            BuzzEvent {
                id: "later".into(),
                ..history[0].clone()
            };
            127
        ]);
        *runner.thread.lock().unwrap() = Some(recent);
        assert_eq!(client.inspect_agent(s1).await.unwrap().status, "error");
        let calls = runner.calls.lock().unwrap();
        assert!(
            calls[0].0.contains(&"--reply-to".to_owned()) && calls[0].0.contains(&prior_root),
            "same-provider resume must reply in-thread: {:?}",
            calls[0].0
        );
        assert!(
            !calls[1].0.contains(&"--reply-to".to_owned()),
            "foreign-pubkey resume must not reply in-thread: {:?}",
            calls[1].0
        );
    }

    #[test]
    fn buzz_job_events_config_validates_strictly() {
        let base = BuzzJobEventsConfig {
            receiver_cli_path: PathBuf::from(DEFAULT_JOB_RECEIVER_CLI),
            state_dir: PathBuf::from("/var/lib/order-up-job-events"),
            key_file: PathBuf::from("/etc/order-up-job-events/controller.key"),
            relay_url: "wss://relay.example.com".to_owned(),
            relay_addr: None,
            manager_pubkey: "1".repeat(64),
            chat_owner_pubkey: "2".repeat(64),
            namespace: "buzz-agent-dev".to_owned(),
            lifetime_secs: 14400,
            isolated: true,
            timeout_secs: 60,
            sandbox_manager_url: None,
            sandbox_manager_token_file: None,
            ingest_url: None,
            developer: None,
            sandbox_checkpoint_recovery: false,
        };
        assert!(base.validate().is_ok());
        assert!(!base.uses_direct_sandbox_manager());

        // Direct sandbox manager config validates fail-closed.
        let direct: BuzzJobEventsConfig = serde_json::from_value(json!({
            "sandbox_manager_url": "http://buzz-sandbox-manager.buzz-sandbox-manager.svc.cluster.local:8081",
            "sandbox_manager_token_file": "/run/secrets/sandbox-manager/token",
            "ingest_url": "http://order-up-server.buzz-paseo.svc.cluster.local:8741/api/v1/job-events"
        }))
        .unwrap();
        assert!(direct.uses_direct_sandbox_manager());
        assert!(direct.validate().is_ok());
        // Direct HTTP mode needs zero Nostr signing key files or relay keys.
        assert!(direct.key_file.as_os_str().is_empty());
        assert!(direct.state_dir.as_os_str().is_empty());
        assert!(direct.manager_pubkey.is_empty());
        assert!(!direct.signs_direct_jobs());
        let mut opted_in = direct.clone();
        opted_in.key_file = PathBuf::from("/etc/order-up-job-events/controller.key");
        opted_in.state_dir = PathBuf::from("/var/lib/order-up-job-events");
        assert!(opted_in.signs_direct_jobs());
        assert!(opted_in.validate().is_err());
        opted_in.relay_url.clone_from(&base.relay_url);
        opted_in
            .chat_owner_pubkey
            .clone_from(&base.chat_owner_pubkey);
        opted_in.namespace.clone_from(&base.namespace);
        assert!(opted_in.validate().is_ok());
        for relay in [
            "",
            " ",
            "wss://relay.example.com/?q=1",
            "wss://user@relay.example.com",
        ] {
            let mut bad = opted_in.clone();
            bad.relay_url = relay.into();
            assert!(bad.validate().is_err());
        }
        for owner in ["", " ", "invalid", &"A".repeat(64)] {
            let mut bad = opted_in.clone();
            bad.chat_owner_pubkey = owner.into();
            assert!(bad.validate().is_err());
        }
        for namespace in ["", " ", "Uppercase", "-bad", "bad-", &"a".repeat(64)] {
            let mut bad = opted_in.clone();
            bad.namespace = namespace.into();
            assert!(bad.validate().is_err());
        }
        let mut half = direct.clone();
        half.key_file = PathBuf::from("/etc/order-up-job-events/controller.key");
        assert!(half.validate().is_err());
        assert!(!half.signs_direct_jobs());

        let mut missing_token = direct.clone();
        missing_token.sandbox_manager_token_file = None;
        assert!(missing_token.validate().is_err());

        let mut missing_ingest = direct.clone();
        missing_ingest.ingest_url = None;
        assert!(missing_ingest.validate().is_err());

        let mut bad_url = direct.clone();
        bad_url.sandbox_manager_url = Some("ws://manager:8081".to_owned());
        assert!(bad_url.validate().is_err());

        let mut bad_scheme = base.clone();
        bad_scheme.relay_url = "https://relay.example.com".to_owned();
        assert!(bad_scheme.validate().is_err());

        let mut same_keys = base.clone();
        same_keys.manager_pubkey = same_keys.chat_owner_pubkey.clone();
        assert!(same_keys.validate().is_err());

        let mut bad_ns = base.clone();
        bad_ns.namespace = "Bad_Namespace".to_owned();
        assert!(bad_ns.validate().is_err());

        let mut bad_ttl = base.clone();
        bad_ttl.lifetime_secs = MAX_JOB_EVENT_LIFETIME_SECS + 1;
        assert!(bad_ttl.validate().is_err());

        assert_eq!(
            sanitize_scope_project(Some("acme-widget"), "acme/widget"),
            "acme-widget"
        );
        assert_eq!(sanitize_scope_project(None, "acme/widget"), "acme-widget");
        assert!(is_valid_scope_id(&sanitize_scope_project(
            Some("bad/target with spaces"),
            "acme/widget"
        )));
    }

    #[tokio::test]
    async fn buzz_relay_client_binds_job_events_before_mention_and_fails_closed() {
        let tmp = tempfile::tempdir().unwrap();
        let channel_id = Uuid::new_v4().to_string();
        let agent_pk = "a".repeat(64);
        let root_id = "c".repeat(64);
        let reply_id = "d".repeat(64);

        let mut agents = BTreeMap::new();
        agents.insert(
            "claude-sandbox".to_owned(),
            BuzzAgentConfig {
                pubkey: agent_pk.clone(),
                family: "anthropic".to_owned(),
                models: vec!["claude-sonnet-4-6".to_owned()],
                review_model: None,
            },
        );
        let je = BuzzJobEventsConfig {
            receiver_cli_path: PathBuf::from("/usr/local/bin/buzz-job-receiver"),
            state_dir: tmp.path().join("issuance"),
            key_file: tmp.path().join("controller.key"),
            relay_url: "wss://relay.example.com".to_owned(),
            relay_addr: Some("ws://relay.internal:8080".to_owned()),
            manager_pubkey: "1".repeat(64),
            chat_owner_pubkey: "2".repeat(64),
            namespace: "buzz-agent-dev".to_owned(),
            lifetime_secs: 7200,
            isolated: true,
            timeout_secs: 60,
            sandbox_manager_url: None,
            sandbox_manager_token_file: None,
            ingest_url: None,
            developer: None,
            sandbox_checkpoint_recovery: false,
        };
        let cfg = BuzzConfig {
            cli_path: PathBuf::from("/usr/local/bin/buzz"),
            channel_id: channel_id.clone(),
            notify_channel_id: None,
            state_file: tmp.path().join("buzz-threads.json"),
            agents,
            review_poll_interval_secs: 1,
            timeout_secs: 10,
            job_events: Some(je),
        };

        let runner = Arc::new(StubBuzzRunner::new(vec![
            format!(r#"{{"event_id":"{root_id}","accepted":true,"message":""}}"#),
            r#"{"ok":true,"slot":"slot1","expires_at":1700007200}"#.to_owned(),
            format!(r#"{{"event_id":"{reply_id}","accepted":true,"message":""}}"#),
        ]));
        let client = BuzzRelayClient::new(runner.clone(), cfg.clone()).unwrap();
        let run_id = Uuid::new_v4();
        let session = Uuid::new_v4();
        let kitchen_id = Uuid::new_v4().to_string();

        let err = client
            .launch_structured_review(&LaunchReviewRequest {
                run_id,
                session: Uuid::new_v4(),
                role: "review".into(),
                head: "c".repeat(40),
                provider: "claude-sandbox".into(),
                model: "claude-sonnet-4-6".into(),
                mode: "read-only".into(),
                cwd: tmp.path().into(),
                prompt: "Review".into(),
                title: "Read-only review".into(),
                schema_path: tmp.path().join("unused.json"),
                wait_timeout: "10s".into(),
                extra_env: Vec::new(),
                workspace_id: None,
            })
            .await
            .unwrap_err();
        assert!(
            err.to_string().contains("Buzz relay cannot launch"),
            "{err}"
        );
        assert!(runner.calls.lock().unwrap().is_empty());

        client
            .launch_coder(&LaunchCoderRequest {
                run_id,
                attempt: 1,
                session,
                provider: "claude-sandbox".to_owned(),
                model: "claude-sonnet-4-6".to_owned(),
                mode: "workspace-write".to_owned(),
                cwd: tmp.path().to_path_buf(),
                prompt: "Implement feature".to_owned(),
                title: "TASK-1".to_owned(),
                identifier: Some("TASK-1".to_owned()),
                project_name: Some("Widget".to_owned()),
                task_title: Some("Implement feature".to_owned()),
                kitchen_id: Some(kitchen_id.clone()),
                repository: Some("acme/widget".to_owned()),
                target_id: Some("acme-widget".to_owned()),
                extra_env: Vec::new(),
                resume: None,
                workspace_id: None,
            })
            .await
            .unwrap();

        {
            let calls = runner.calls.lock().unwrap();
            assert_eq!(calls.len(), 3);
            // 1) Non-mention root message establishes thread_root without waking the sandbox.
            assert!(!calls[0].0.contains(&"--mention".to_owned()));
            assert!(!calls[0].0.contains(&"--reply-to".to_owned()));
            // 2) buzz-job-receiver bind runs before mention with full trusted binding JSON.
            assert_eq!(calls[1].0[0], "bind");
            assert!(calls[1].0.contains(&"--relay-addr".to_owned()));
            let binding: Value = serde_json::from_str(&calls[1].1).unwrap();
            assert_eq!(binding["producer"], agent_pk);
            assert_eq!(binding["thread_root"], root_id);
            assert_eq!(binding["repository"], "acme/widget");
            assert_eq!(binding["attempt_number"], 1);
            assert_eq!(binding["scope"]["kitchen"], kitchen_id);
            assert_eq!(binding["scope"]["run"], run_id.to_string());
            assert_eq!(binding["scope"]["session"], session.to_string());
            assert_eq!(binding["scope"]["attempt"], "1");
            assert_eq!(binding["scope"]["project"], "acme-widget");
            // 3) Mention reply wakes the sandbox inside the already-bound thread.
            assert!(calls[2].0.contains(&"--mention".to_owned()));
            assert!(calls[2].0.contains(&"--reply-to".to_owned()));
            assert!(calls[2].0.contains(&root_id));
        }

        // Fail closed: if buzz-job-receiver refuses, never send the mention reply.
        let fail_runner = Arc::new(StubBuzzRunner::new(vec![
            format!(r#"{{"event_id":"{root_id}","accepted":true,"message":""}}"#),
            r#"{"ok":false,"error":"manager refused"}"#.to_owned(),
        ]));
        let fail_client = BuzzRelayClient::new(fail_runner.clone(), cfg).unwrap();
        let err = fail_client
            .launch_coder(&LaunchCoderRequest {
                run_id,
                attempt: 2,
                session: Uuid::new_v4(),
                provider: "claude-sandbox".to_owned(),
                model: "claude-sonnet-4-6".to_owned(),
                mode: "workspace-write".to_owned(),
                cwd: tmp.path().to_path_buf(),
                prompt: "Retry".to_owned(),
                title: "TASK-1".to_owned(),
                identifier: Some("TASK-1".to_owned()),
                project_name: Some("Widget".to_owned()),
                task_title: Some("Retry".to_owned()),
                kitchen_id: Some(kitchen_id),
                repository: Some("acme/widget".to_owned()),
                target_id: Some("acme-widget".to_owned()),
                extra_env: Vec::new(),
                resume: None,
                workspace_id: None,
            })
            .await
            .unwrap_err();
        assert!(err.to_string().contains("manager refused"));
        assert_eq!(fail_runner.calls.lock().unwrap().len(), 2);
    }

    #[tokio::test]
    async fn direct_sandbox_manager_client_posts_exact_payload_rotates_token_and_fails_closed() {
        use axum::extract::State;
        use axum::http::{HeaderMap, StatusCode};
        use axum::routing::post;
        use axum::{Json, Router};

        #[derive(Clone, Default)]
        struct ServerState {
            expected_token: Arc<Mutex<String>>,
            force_status: Arc<Mutex<Option<StatusCode>>>,
            captured_starts: Arc<Mutex<Vec<(String, Value)>>>,
            captured_stops: Arc<Mutex<Vec<(String, Value)>>>,
        }

        async fn handle_start(
            State(st): State<ServerState>,
            headers: HeaderMap,
            Json(body): Json<Value>,
        ) -> (StatusCode, Json<Value>) {
            let auth = headers
                .get(axum::http::header::AUTHORIZATION)
                .and_then(|v| v.to_str().ok())
                .unwrap_or("")
                .to_owned();
            st.captured_starts
                .lock()
                .unwrap()
                .push((auth.clone(), body));
            if let Some(code) = *st.force_status.lock().unwrap() {
                return (
                    code,
                    Json(json!({ "ok": false, "error": "forced failure" })),
                );
            }
            let expected = format!("Bearer {}", st.expected_token.lock().unwrap());
            if auth != expected {
                return (
                    StatusCode::UNAUTHORIZED,
                    Json(json!({ "ok": false, "error": "invalid bearer token" })),
                );
            }
            (
                StatusCode::OK,
                Json(json!({
                    "ok": true,
                    "sandbox_name": "sb-direct-1",
                    "namespace": "buzz-agent-tee8z",
                    "pod_uid": "uid-123"
                })),
            )
        }

        async fn handle_stop(
            State(st): State<ServerState>,
            headers: HeaderMap,
            Json(body): Json<Value>,
        ) -> (StatusCode, Json<Value>) {
            let auth = headers
                .get(axum::http::header::AUTHORIZATION)
                .and_then(|v| v.to_str().ok())
                .unwrap_or("")
                .to_owned();
            st.captured_stops.lock().unwrap().push((auth.clone(), body));
            let expected = format!("Bearer {}", st.expected_token.lock().unwrap());
            if auth != expected {
                return (
                    StatusCode::UNAUTHORIZED,
                    Json(json!({ "ok": false, "error": "invalid bearer token" })),
                );
            }
            (
                StatusCode::OK,
                Json(json!({
                    "ok": true,
                    "sandbox_name": "sb-direct-1",
                    "namespace": "buzz-agent-tee8z",
                    "state": "ended"
                })),
            )
        }

        let state = ServerState {
            expected_token: Arc::new(Mutex::new("tok-v1".to_owned())),
            ..Default::default()
        };
        let app = Router::new()
            .route("/v1/jobs/start", post(handle_start))
            .route("/v1/jobs/stop", post(handle_stop))
            .with_state(state.clone());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server_task = tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });

        let tmp = tempfile::tempdir().unwrap();
        let token_file = tmp.path().join("manager.token");
        std::fs::write(&token_file, "tok-v1\n").unwrap();

        let client = HttpDirectSandboxManagerClient::new(
            &format!("http://{addr}"),
            token_file.clone(),
            Duration::from_secs(5),
        )
        .unwrap();

        let channel_id = Uuid::new_v4().to_string();
        let req = DirectJobStartRequest {
            developer: "tee8z".to_owned(),
            agent_pubkey: "a".repeat(64),
            channel_id: channel_id.clone(),
            thread_root: "b".repeat(64),
            relay_url: Some("wss://relay.example.com".to_owned()),
            auth_tag: None,
            owner_pubkey: Some("2".repeat(64)),
            job_events: DirectJobEventsSpec {
                owner: None,
                grant: None,
                scope: DirectJobScope {
                    kitchen: "kitchen-1".to_owned(),
                    run: "run-1".to_owned(),
                    session: "sess-1".to_owned(),
                    attempt: "1".to_owned(),
                    project: "acme-widget".to_owned(),
                },
                repository: Some("acme/widget".to_owned()),
                ingest_url: Some(
                    "http://order-up-server.buzz-paseo.svc.cluster.local:8741/api/v1/job-events"
                        .to_owned(),
                ),
                ingest_token: Some("oue_scoped_token_1".to_owned()),
                allow_open_revision: false,
                revision: None,
                read_only: false,
                review_pr: None,
                isolated: true,
            },
            env: BTreeMap::new(),
            recovery: None,
            checkpoint_source: None,
        };

        let started = client.start_job(&req).await.unwrap();
        assert!(started.ok);
        assert_eq!(started.sandbox_name, "sb-direct-1");
        assert_eq!(started.namespace, "buzz-agent-tee8z");
        assert_eq!(started.pod_uid.as_deref(), Some("uid-123"));

        {
            let starts = state.captured_starts.lock().unwrap();
            assert_eq!(starts.len(), 1);
            assert_eq!(starts[0].0, "Bearer tok-v1");
            let payload = &starts[0].1;
            assert_eq!(payload["developer"], "tee8z");
            assert_eq!(payload["agent_pubkey"], "a".repeat(64));
            assert_eq!(payload["channel_id"], channel_id);
            assert_eq!(payload["thread_root"], "b".repeat(64));
            assert_eq!(payload["job_events"]["scope"]["kitchen"], "kitchen-1");
            assert_eq!(payload["job_events"]["scope"]["run"], "run-1");
            assert_eq!(payload["job_events"]["scope"]["attempt"], "1");
            assert_eq!(payload["job_events"]["repository"], "acme/widget");
            assert_eq!(
                payload["job_events"]["ingest_url"],
                "http://order-up-server.buzz-paseo.svc.cluster.local:8741/api/v1/job-events"
            );
            assert_eq!(payload["job_events"]["ingest_token"], "oue_scoped_token_1");
            assert_eq!(payload["job_events"]["allow_open_revision"], false);
            assert!(payload["job_events"].get("revision").is_none());
            assert_eq!(payload["job_events"]["isolated"], true);
            assert!(payload["job_events"].get("owner").is_none());
            assert!(payload["job_events"].get("grant").is_none());
        }

        // Rotate token file on disk and verify stop_job reloads it per call.
        *state.expected_token.lock().unwrap() = "tok-v2".to_owned();
        std::fs::write(&token_file, "tok-v2\n").unwrap();
        let stopped = client
            .stop_job(&DirectJobStopRequest {
                developer: "tee8z".to_owned(),
                sandbox_name: Some("sb-direct-1".to_owned()),
                agent_pubkey: Some("a".repeat(64)),
                channel_id: Some(channel_id.clone()),
                thread_root: Some("b".repeat(64)),
            })
            .await
            .unwrap();
        assert!(stopped.ok);
        assert_eq!(stopped.state, "ended");
        assert_eq!(state.captured_stops.lock().unwrap()[0].0, "Bearer tok-v2");

        // 401 fails closed as Refused (non-retryable).
        std::fs::write(&token_file, "wrong-token\n").unwrap();
        let err_401 = client.start_job(&req).await.unwrap_err();
        assert!(
            err_401.is_refused(),
            "expected refused on 401, got {err_401}"
        );
        assert_eq!(err_401.status_code(), Some(401));

        // 500 fails closed as Unavailable (retryable).
        std::fs::write(&token_file, "tok-v2\n").unwrap();
        *state.force_status.lock().unwrap() = Some(StatusCode::INTERNAL_SERVER_ERROR);
        let err_500 = client.start_job(&req).await.unwrap_err();
        assert!(
            err_500.is_retryable(),
            "expected unavailable on 500, got {err_500}"
        );
        assert_eq!(err_500.status_code(), Some(500));

        server_task.abort();
    }

    #[tokio::test]
    async fn buzz_bindings_support_lock_free_reads_atomic_persistence_and_retention_cap() {
        let tmp = tempfile::tempdir().unwrap();
        let state_file = tmp.path().join("nested/buzz-bindings.json");
        let channel_id = Uuid::new_v4().to_string();
        let cfg = BuzzConfig {
            cli_path: PathBuf::from(DEFAULT_BUZZ_CLI),
            channel_id: channel_id.clone(),
            notify_channel_id: None,
            state_file: state_file.clone(),
            agents: BTreeMap::new(),
            review_poll_interval_secs: 1,
            timeout_secs: 5,
            job_events: None,
        };
        let runner = Arc::new(StubBuzzRunner::new(Vec::new()));
        let client = BuzzRelayClient::with_max_bindings(runner.clone(), cfg.clone(), 2).unwrap();

        let mk = |sid: Uuid, root: &str| BuzzThreadBinding {
            session_id: sid.to_string(),
            run_id: Uuid::new_v4().to_string(),
            role: "implement".to_owned(),
            provider: "claude".to_owned(),
            agent_pubkey: "a".repeat(64),
            channel_id: channel_id.clone(),
            root_event_id: root.to_owned(),
            resume_event_id: None,
            resume_created_at: None,
        };

        let s1 = Uuid::new_v4();
        let s2 = Uuid::new_v4();
        let s3 = Uuid::new_v4();
        client.save_binding(mk(s1, "root-1")).await.unwrap();
        client.save_binding(mk(s2, "root-2")).await.unwrap();

        // Lock-free read succeeds even while the persistence writer lock is held.
        {
            let _writer_guard = client.bindings.writer.lock().await;
            assert_eq!(client.get_binding(s1).unwrap().root_event_id, "root-1");
            assert_eq!(client.get_binding(s2).unwrap().root_event_id, "root-2");
        }

        // Updating s1 refreshes its recency so inserting s3 evicts s2, not s1.
        client.save_binding(mk(s1, "root-1-updated")).await.unwrap();
        client.save_binding(mk(s3, "root-3")).await.unwrap();

        assert_eq!(
            client.get_binding(s1).unwrap().root_event_id,
            "root-1-updated"
        );
        assert!(client.get_binding(s2).is_none());
        assert_eq!(client.get_binding(s3).unwrap().root_event_id, "root-3");

        // Atomic persistence survived reload from disk with the same bounded map.
        let reloaded = BuzzRelayClient::new(runner, cfg).unwrap();
        assert_eq!(
            reloaded.get_binding(s1).unwrap().root_event_id,
            "root-1-updated"
        );
        assert!(reloaded.get_binding(s2).is_none());
        assert_eq!(reloaded.get_binding(s3).unwrap().root_event_id, "root-3");
    }

    #[tokio::test]
    async fn buzz_bindings_persist_recency_across_restarts_and_survive_cancelled_save() {
        let tmp = tempfile::tempdir().unwrap();
        let state_file = tmp.path().join("buzz-recency.json");
        let channel_id = Uuid::new_v4().to_string();
        let cfg = BuzzConfig {
            cli_path: PathBuf::from(DEFAULT_BUZZ_CLI),
            channel_id: channel_id.clone(),
            notify_channel_id: None,
            state_file: state_file.clone(),
            agents: BTreeMap::new(),
            review_poll_interval_secs: 1,
            timeout_secs: 5,
            job_events: None,
        };
        let runner = Arc::new(StubBuzzRunner::new(Vec::new()));
        let mk = |sid: Uuid, root: &str| BuzzThreadBinding {
            session_id: sid.to_string(),
            run_id: Uuid::new_v4().to_string(),
            role: "implement".to_owned(),
            provider: "claude".to_owned(),
            agent_pubkey: "a".repeat(64),
            channel_id: channel_id.clone(),
            root_event_id: root.to_owned(),
            resume_event_id: None,
            resume_created_at: None,
        };

        // Pick UUIDs whose lexicographical order is opposite their save order.
        let older_high_uuid = Uuid::parse_str("ffffffff-ffff-4fff-8fff-ffffffffffff").unwrap();
        let newer_low_uuid = Uuid::parse_str("00000000-0000-4000-8000-000000000001").unwrap();
        let third_uuid = Uuid::parse_str("88888888-8888-4888-8888-888888888888").unwrap();

        // Seed legacy map-only JSON without `saved_seq` to verify migration fallback.
        let mut legacy = BTreeMap::new();
        legacy.insert(older_high_uuid.to_string(), mk(older_high_uuid, "legacy"));
        std::fs::write(&state_file, serde_json::to_vec(&legacy).unwrap()).unwrap();

        let client = BuzzRelayClient::with_max_bindings(runner.clone(), cfg.clone(), 2).unwrap();
        assert_eq!(
            client.get_binding(older_high_uuid).unwrap().root_event_id,
            "legacy"
        );
        // Save the lexicographically smaller UUID MORE recently than `older_high_uuid`.
        client
            .save_binding(mk(newer_low_uuid, "newer-low"))
            .await
            .unwrap();

        // Restart from disk and insert a third binding: persisted `saved_seq` must
        // evict `older_high_uuid`, NOT `newer_low_uuid`.
        let restarted = BuzzRelayClient::with_max_bindings(runner.clone(), cfg.clone(), 2).unwrap();
        restarted
            .save_binding(mk(third_uuid, "third"))
            .await
            .unwrap();
        assert!(restarted.get_binding(older_high_uuid).is_none());
        assert_eq!(
            restarted.get_binding(newer_low_uuid).unwrap().root_event_id,
            "newer-low"
        );
        assert_eq!(
            restarted.get_binding(third_uuid).unwrap().root_event_id,
            "third"
        );

        // Cancelling a caller mid-save must let the store-owned transaction finish
        // holding the writer lock so a concurrent follow-up save never clobbers it.
        let cancel_client =
            BuzzRelayClient::with_max_bindings(runner.clone(), cfg.clone(), 4).unwrap();
        let s_cancelled = Uuid::new_v4();
        let s_followup = Uuid::new_v4();
        {
            let guard = cancel_client.bindings.writer.lock().await;
            let c1 = cancel_client.clone();
            let cancelled_binding = mk(s_cancelled, "from-cancelled");
            let cancelled_handle = tokio::spawn(async move {
                let _ = c1.save_binding(cancelled_binding).await;
            });
            // Let the inner save task start and queue on `writer`, then cancel the caller.
            tokio::task::yield_now().await;
            cancelled_handle.abort();
            let _ = cancelled_handle.await;
            drop(guard);
        }
        cancel_client
            .save_binding(mk(s_followup, "from-followup"))
            .await
            .unwrap();
        let verified = BuzzRelayClient::with_max_bindings(runner, cfg, 4).unwrap();
        assert_eq!(
            verified.get_binding(s_followup).unwrap().root_event_id,
            "from-followup"
        );
        // Snapshot and disk must match regardless of whether the cancelled caller had
        // spawned its commit task before aborting.
        assert_eq!(
            cancel_client.get_binding(s_cancelled),
            verified.get_binding(s_cancelled)
        );
    }

    #[tokio::test]
    async fn direct_sandbox_manager_bounds_token_file_and_response_body() {
        use axum::http::StatusCode;
        use axum::routing::post;
        use axum::Router;

        let tmp = tempfile::tempdir().unwrap();
        let big_token = tmp.path().join("big.token");
        std::fs::write(&big_token, "a".repeat(MAX_MANAGER_TOKEN_BYTES + 16)).unwrap();
        let err = read_bearer_token_file(&big_token).unwrap_err();
        assert!(err.is_refused(), "expected refused, got {err}");
        assert!(err.to_string().contains("exceeds"), "{err}");

        let ok_token = tmp.path().join("ok.token");
        std::fs::write(&ok_token, "tok-ok\n").unwrap();

        let app = Router::new().route(
            "/v1/jobs/stop",
            post(|| async { (StatusCode::OK, "x".repeat(MAX_MANAGER_RESPONSE_BYTES + 128)) }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server_task = tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });

        let client = HttpDirectSandboxManagerClient::new(
            &format!("http://{addr}"),
            ok_token,
            Duration::from_secs(5),
        )
        .unwrap();
        let err = client
            .stop_job(&DirectJobStopRequest {
                developer: "tee8z".to_owned(),
                sandbox_name: Some("sb-1".to_owned()),
                agent_pubkey: None,
                channel_id: None,
                thread_root: None,
            })
            .await
            .unwrap_err();
        assert!(matches!(err, AdapterError::Malformed { .. }), "{err}");
        assert!(err.to_string().contains("exceeded"), "{err}");

        server_task.abort();
    }

    #[tokio::test]
    async fn read_only_review_job_bind_enforces_exact_sha_isolation_and_no_write_grants() {
        /// Strict mirror of Ghost Kitchen's `buzz_sdk::job_events::issuance::Binding`
        /// (`#[serde(deny_unknown_fields)]`, exact nine top-level fields).
        #[derive(Debug, Deserialize)]
        #[serde(deny_unknown_fields)]
        struct GhostKitchenIssuanceScope {
            kitchen: String,
            run: String,
            session: String,
            attempt: String,
            project: String,
        }

        #[derive(Debug, Deserialize)]
        #[serde(deny_unknown_fields)]
        struct GhostKitchenIssuanceBinding {
            producer: String,
            chat_owner: String,
            relay: String,
            namespace: String,
            channel_id: Uuid,
            thread_root: String,
            repository: String,
            attempt_number: u32,
            scope: GhostKitchenIssuanceScope,
        }

        /// Strict mirror of Ghost Kitchen's `direct_jobs::DirectJobEvents` and
        /// `job_binding::ReviewPrPin` (`#[serde(deny_unknown_fields)]`).
        #[derive(Debug, Deserialize, PartialEq, Eq)]
        #[serde(deny_unknown_fields)]
        struct GhostKitchenReviewPrPin {
            number: u64,
            expected_sha: String,
        }

        #[derive(Debug, Deserialize)]
        #[serde(deny_unknown_fields)]
        struct GhostKitchenDirectJobEvents {
            #[serde(default)]
            owner: Option<String>,
            #[serde(default)]
            grant: Option<Vec<String>>,
            scope: GhostKitchenIssuanceScope,
            #[serde(default)]
            repository: Option<String>,
            #[serde(default)]
            ingest_url: Option<String>,
            #[serde(default)]
            ingest_token: Option<String>,
            #[serde(default)]
            allow_open_revision: Option<bool>,
            #[serde(default)]
            revision: Option<Value>,
            #[serde(default)]
            parent_pr: Option<Value>,
            #[serde(default)]
            read_only: bool,
            #[serde(default)]
            review_pr: Option<GhostKitchenReviewPrPin>,
            #[serde(default)]
            isolated: bool,
        }

        let valid_sha = "a".repeat(40);
        let pin = DirectReviewPrPin::new(306, &valid_sha.to_ascii_uppercase())
            .expect("valid pin normalizes to lowercase");
        assert_eq!(pin.number, 306);
        assert_eq!(pin.expected_sha, valid_sha);
        assert!(pin.is_valid());
        assert!(DirectReviewPrPin::new(0, &valid_sha).is_none());
        assert!(DirectReviewPrPin::new(10_000_000_000, &valid_sha).is_none());
        assert!(DirectReviewPrPin::new(306, "short").is_none());
        assert!(DirectReviewPrPin::new(306, &"z".repeat(40)).is_none());
        assert!(!DirectReviewPrPin {
            number: 10_000_000_000,
            expected_sha: valid_sha.clone(),
        }
        .is_valid());

        let cfg = BuzzJobEventsConfig {
            receiver_cli_path: PathBuf::from("/usr/local/bin/buzz-job-receiver"),
            state_dir: PathBuf::from("/tmp/state"),
            key_file: PathBuf::from("/tmp/key"),
            relay_url: "wss://relay.example.com".to_owned(),
            relay_addr: None,
            manager_pubkey: "1".repeat(64),
            chat_owner_pubkey: "2".repeat(64),
            namespace: "agent-ns-dev".to_owned(),
            lifetime_secs: 7200,
            timeout_secs: 30,
            sandbox_manager_url: None,
            sandbox_manager_token_file: None,
            ingest_url: None,
            developer: None,
            sandbox_checkpoint_recovery: false,
            isolated: true,
        };
        let channel_id = Uuid::new_v4().to_string();
        let thread_root = "b".repeat(64);
        let producer = "3".repeat(64);

        // Positive: `encode_binding` emits ONLY the exact nine fields accepted by
        // Ghost Kitchen's `#[serde(deny_unknown_fields)]` `issuance::Binding`.
        let make_input = |read_only: bool, use_pin: bool| JobBindInput {
            producer: &producer,
            channel_id: &channel_id,
            thread_root: &thread_root,
            repository: "voltagecloud/ghost-kitchen",
            attempt_number: 1,
            kitchen: "kitchen-1",
            run: "faa0d4cd-8071-4a52-9865-16e62101bfa2",
            session: "sess-review-1",
            attempt: "1",
            project: "ghost-kitchen",
            read_only,
            review_pr: use_pin.then_some(&pin),
        };
        let encoded =
            encode_binding(&cfg, &make_input(true, true)).expect("read-only review encodes");
        let parsed: Value = serde_json::from_slice(&encoded).unwrap();
        let keys: std::collections::BTreeSet<&str> = parsed
            .as_object()
            .unwrap()
            .keys()
            .map(String::as_str)
            .collect();
        let expected_keys: std::collections::BTreeSet<&str> = [
            "producer",
            "chat_owner",
            "relay",
            "namespace",
            "channel_id",
            "thread_root",
            "repository",
            "attempt_number",
            "scope",
        ]
        .into_iter()
        .collect();
        assert_eq!(
            keys, expected_keys,
            "encode_binding must stay strictly limited to Ghost Kitchen's nine Binding fields"
        );
        let strict_binding: GhostKitchenIssuanceBinding =
            serde_json::from_slice(&encoded).expect("strict Ghost Kitchen Binding schema");
        assert_eq!(strict_binding.producer, producer);
        assert_eq!(strict_binding.chat_owner, cfg.chat_owner_pubkey);
        assert_eq!(strict_binding.relay, cfg.relay_url);
        assert_eq!(strict_binding.namespace, cfg.namespace);
        assert_eq!(strict_binding.channel_id.to_string(), channel_id);
        assert_eq!(strict_binding.thread_root, thread_root);
        assert_eq!(strict_binding.repository, "voltagecloud/ghost-kitchen");
        assert_eq!(strict_binding.attempt_number, 1);
        assert_eq!(strict_binding.scope.kitchen, "kitchen-1");
        assert_eq!(
            strict_binding.scope.run,
            "faa0d4cd-8071-4a52-9865-16e62101bfa2"
        );
        assert_eq!(strict_binding.scope.session, "sess-review-1");
        assert_eq!(strict_binding.scope.attempt, "1");
        assert_eq!(strict_binding.scope.project, "ghost-kitchen");

        // Negative: `review_pr` without `read_only: true` fails closed.
        assert!(encode_binding(&cfg, &make_input(false, true)).is_err());

        // Negative: relay `bind_job_events` fails closed for unsupported read-only
        // launches (with or without `review_pr`) without invoking `buzz-job-receiver`.
        let relay_runner = StubBuzzRunner::new(Vec::new());
        for unsupported in [
            make_input(true, true),
            make_input(true, false),
            make_input(false, true),
        ] {
            let err = bind_job_events(&relay_runner, &cfg, &unsupported)
                .await
                .unwrap_err();
            assert!(
                matches!(err, AdapterError::Refused { .. }),
                "expected Refused for unsupported relay read-only bind, got: {err}"
            );
        }
        assert!(
            relay_runner.calls.lock().unwrap().is_empty(),
            "rejected relay read-only bind must never spawn buzz-job-receiver"
        );

        let base_req = || DirectJobStartRequest {
            developer: "tee8z".to_owned(),
            agent_pubkey: producer.clone(),
            channel_id: channel_id.clone(),
            thread_root: thread_root.clone(),
            relay_url: Some(cfg.relay_url.clone()),
            auth_tag: None,
            owner_pubkey: Some(cfg.chat_owner_pubkey.clone()),
            job_events: DirectJobEventsSpec {
                owner: None,
                grant: None,
                scope: DirectJobScope {
                    kitchen: "kitchen-1".to_owned(),
                    run: "faa0d4cd-8071-4a52-9865-16e62101bfa2".to_owned(),
                    session: "sess-review-1".to_owned(),
                    attempt: "1".to_owned(),
                    project: "ghost-kitchen".to_owned(),
                },
                repository: Some("voltagecloud/ghost-kitchen".to_owned()),
                ingest_url: Some("http://order-up:8741/api/v1/job-events".to_owned()),
                ingest_token: Some("tok".to_owned()),
                allow_open_revision: false,
                revision: None,
                read_only: true,
                review_pr: Some(pin.clone()),
                isolated: true,
            },
            env: BTreeMap::new(),
            recovery: None,
            checkpoint_source: None,
        };

        // Positive: `sign_direct_job` sends ONLY the 9-field signing payload to
        // `buzz-job-receiver issue` while preserving `read_only`, `isolated`, and
        // `review_pr` on the direct `POST /v1/jobs/start` `job_events` payload.
        let controller_owner = "4".repeat(64);
        let issue_reply = json!({
            "owner": controller_owner,
            "producer": producer,
            "scope": {
                "kitchen": "kitchen-1",
                "run": "faa0d4cd-8071-4a52-9865-16e62101bfa2",
                "session": "sess-review-1",
                "attempt": "1",
                "project": "ghost-kitchen",
            },
            "grant_tag": ["scope", controller_owner, "v=1&kitchen=kitchen-1", "sig-hex"]
        })
        .to_string();
        let sign_runner = StubBuzzRunner::new(vec![issue_reply]);
        let mut signed_req = base_req();
        sign_direct_job(&sign_runner, &cfg, &mut signed_req)
            .await
            .expect("sign_direct_job should succeed for valid read-only review");
        {
            let calls = sign_runner.calls.lock().unwrap();
            assert_eq!(calls.len(), 1);
            assert_eq!(calls[0].0.first().map(String::as_str), Some("issue"));
            let issued_binding: GhostKitchenIssuanceBinding = serde_json::from_str(&calls[0].1)
                .expect("buzz-job-receiver issue stdin must match strict 9-field Binding");
            assert_eq!(issued_binding.repository, "voltagecloud/ghost-kitchen");
            assert_eq!(issued_binding.scope.project, "ghost-kitchen");
        }
        HttpDirectSandboxManagerClient::validate_start_request(&signed_req).unwrap();
        let wire_payload = serde_json::to_value(&signed_req).unwrap();
        let direct_events: GhostKitchenDirectJobEvents =
            serde_json::from_value(wire_payload["job_events"].clone())
                .expect("direct POST /v1/jobs/start job_events must match Ghost Kitchen schema");
        assert!(direct_events.read_only);
        assert!(direct_events.isolated);
        assert_eq!(
            direct_events.review_pr,
            Some(GhostKitchenReviewPrPin {
                number: 306,
                expected_sha: valid_sha.clone(),
            })
        );
        assert_eq!(direct_events.allow_open_revision, Some(false));
        assert!(direct_events.revision.is_none());
        assert!(direct_events.parent_pr.is_none());
        assert_eq!(
            direct_events.owner.as_deref(),
            Some(controller_owner.as_str())
        );
        assert!(direct_events.grant.is_some());
        assert_eq!(
            direct_events.repository.as_deref(),
            Some("voltagecloud/ghost-kitchen")
        );
        assert_eq!(
            direct_events.ingest_url.as_deref(),
            Some("http://order-up:8741/api/v1/job-events")
        );
        assert_eq!(direct_events.ingest_token.as_deref(), Some("tok"));
        assert_eq!(direct_events.scope.session, "sess-review-1");

        // Negative: `sign_direct_job` rejects write grants, missing repository,
        // non-isolated read-only jobs, or `review_pr` without `read_only`.
        let runner = StubBuzzRunner::new(Vec::new());
        let mut ingest_only = base_req();
        let err = HttpDirectSandboxManagerClient::validate_start_request(&ingest_only).unwrap_err();
        assert!(err.to_string().contains("signed job grant"), "{err}");
        ingest_only.job_events.review_pr = None;
        assert!(HttpDirectSandboxManagerClient::validate_start_request(&ingest_only).is_err());
        ingest_only.job_events.read_only = false;
        HttpDirectSandboxManagerClient::validate_start_request(&ingest_only).unwrap();

        let mut bad_open_rev = base_req();
        bad_open_rev.job_events.allow_open_revision = true;
        let mut bad_revision = base_req();
        bad_revision.job_events.revision = Some(DirectPrRevision {
            number: 306,
            branch: "order-up/test".to_owned(),
            head: valid_sha.clone(),
        });
        let mut bad_unisolated = base_req();
        bad_unisolated.job_events.isolated = false;
        let mut bad_no_repo = base_req();
        bad_no_repo.job_events.repository = None;
        let mut bad_pr_without_ro = base_req();
        bad_pr_without_ro.job_events.read_only = false;

        for mut rejected in [
            bad_open_rev,
            bad_revision,
            bad_unisolated,
            bad_no_repo,
            bad_pr_without_ro,
        ] {
            assert!(
                sign_direct_job(&runner, &cfg, &mut rejected).await.is_err(),
                "expected sign_direct_job rejection"
            );
            // Exercise the manager boundary with a grant so rejection
            // depends on the malformed review scope, not a missing signature.
            rejected
                .job_events
                .owner
                .clone_from(&signed_req.job_events.owner);
            rejected
                .job_events
                .grant
                .clone_from(&signed_req.job_events.grant);
            assert!(HttpDirectSandboxManagerClient::validate_start_request(&rejected).is_err());
        }
        assert!(
            runner.calls.lock().unwrap().is_empty(),
            "rejected sign_direct_job requests must never invoke buzz-job-receiver"
        );
    }

    #[tokio::test]
    async fn direct_job_recovery_wire_contract_refusals_and_compatibility() {
        use axum::{routing::post, Json, Router};
        use std::sync::Mutex;

        // 1. Rollout flag defaults to false and fails closed without sandbox_manager_url.
        let legacy_cfg: BuzzJobEventsConfig = serde_json::from_value(json!({
            "sandbox_manager_url": "http://buzz-sandbox-manager:8081",
            "sandbox_manager_token_file": "/run/secrets/token",
            "ingest_url": "http://order-up:8741/api/v1/job-events"
        }))
        .unwrap();
        assert!(!legacy_cfg.sandbox_checkpoint_recovery);
        assert!(legacy_cfg.validate().is_ok());

        let mut invalid_rollout = legacy_cfg.clone();
        invalid_rollout.sandbox_manager_url = None;
        invalid_rollout.sandbox_checkpoint_recovery = true;
        assert!(invalid_rollout.validate().is_err());

        // 2. Wire serialization matches Ghost Kitchen #313 and preserves older deployments.
        assert_eq!(
            serde_json::to_value(DirectJobRecovery::checkpoint()).unwrap(),
            json!({"mode": "checkpoint"})
        );
        assert!(serde_json::from_value::<DirectJobRecovery>(json!({
            "mode": "checkpoint",
            "unknown_field": true
        }))
        .is_err());

        let channel_id = Uuid::new_v4().to_string();
        let thread_root = "c".repeat(64);
        let base_req = DirectJobStartRequest {
            developer: "dev".to_owned(),
            agent_pubkey: "a".repeat(64),
            channel_id: channel_id.clone(),
            thread_root: thread_root.clone(),
            relay_url: Some("wss://relay.example.com".to_owned()),
            auth_tag: None,
            owner_pubkey: Some("2".repeat(64)),
            job_events: DirectJobEventsSpec {
                owner: None,
                grant: None,
                scope: DirectJobScope {
                    kitchen: "kitchen-1".to_owned(),
                    run: "run-rec-1".to_owned(),
                    session: "session-rec-1".to_owned(),
                    attempt: "2".to_owned(),
                    project: "ghost-kitchen".to_owned(),
                },
                repository: Some("voltagecloud/ghost-kitchen".to_owned()),
                ingest_url: Some("http://order-up:8741/api/v1/job-events".to_owned()),
                ingest_token: Some("scoped-token".to_owned()),
                allow_open_revision: false,
                revision: None,
                read_only: false,
                review_pr: None,
                isolated: true,
            },
            env: BTreeMap::new(),
            recovery: None,
            checkpoint_source: None,
        };
        let wire_without = serde_json::to_value(&base_req).unwrap();
        assert!(
            wire_without.get("recovery").is_none(),
            "normal new jobs must omit recovery for older buzz-sandbox-reaper compatibility"
        );
        assert!(
            wire_without.get("checkpoint_source").is_none(),
            "normal new jobs must omit checkpoint_source for older buzz-sandbox-reaper compatibility"
        );

        let valid_source = DirectJobCheckpointSource {
            session: "session-rec-0".to_owned(),
            attempt: "1".to_owned(),
            checkpoint_key: "dev/gen1/11111111-2222-3333-4444-555555555555.tar.gz".to_owned(),
        };
        let mut recover_req = base_req.clone();
        recover_req.recovery = Some(DirectJobRecovery::checkpoint());
        recover_req.checkpoint_source = Some(valid_source.clone());
        let wire_with = serde_json::to_value(&recover_req).unwrap();
        assert_eq!(wire_with["recovery"], json!({"mode": "checkpoint"}));
        assert_eq!(
            wire_with["checkpoint_source"],
            json!({
                "session": "session-rec-0",
                "attempt": "1",
                "checkpoint_key": "dev/gen1/11111111-2222-3333-4444-555555555555.tar.gz"
            })
        );
        assert!(serde_json::from_value::<DirectJobCheckpointSource>(json!({
            "session": "session-rec-0",
            "attempt": "1",
            "checkpoint_key": "dev/gen1/cp.tar.gz",
            "extra": true
        }))
        .is_err());

        // 3. Validation fails closed on missing/invalid proof, read-only reviews, and bad ended_before.
        let mut missing_source = recover_req.clone();
        missing_source.checkpoint_source = None;
        assert!(HttpDirectSandboxManagerClient::validate_start_request(&missing_source).is_err());

        let mut source_without_recovery = base_req.clone();
        source_without_recovery.checkpoint_source = Some(valid_source.clone());
        assert!(
            HttpDirectSandboxManagerClient::validate_start_request(&source_without_recovery)
                .is_err()
        );

        let mut same_session = recover_req.clone();
        same_session.checkpoint_source = Some(DirectJobCheckpointSource {
            session: "session-rec-1".to_owned(),
            ..valid_source.clone()
        });
        assert!(HttpDirectSandboxManagerClient::validate_start_request(&same_session).is_err());

        let mut non_next_attempt = recover_req.clone();
        non_next_attempt.checkpoint_source = Some(DirectJobCheckpointSource {
            attempt: "2".to_owned(),
            ..valid_source.clone()
        });
        assert!(HttpDirectSandboxManagerClient::validate_start_request(&non_next_attempt).is_err());

        let mut bad_key = recover_req.clone();
        bad_key.checkpoint_source = Some(DirectJobCheckpointSource {
            checkpoint_key: "../escape.tar.gz".to_owned(),
            ..valid_source
        });
        assert!(HttpDirectSandboxManagerClient::validate_start_request(&bad_key).is_err());

        let mut bad_ro = recover_req.clone();
        bad_ro.job_events.read_only = true;
        bad_ro.job_events.owner = Some("4".repeat(64));
        bad_ro.job_events.grant = Some(vec!["scope".to_owned(), "4".repeat(64)]);
        assert!(HttpDirectSandboxManagerClient::validate_start_request(&bad_ro).is_err());

        let mut bad_ts = recover_req.clone();
        bad_ts.recovery = Some(DirectJobRecovery {
            mode: DirectJobRecoveryMode::Checkpoint,
            ended_before: Some(0),
            unless_stopped: false,
        });
        assert!(HttpDirectSandboxManagerClient::validate_start_request(&bad_ts).is_err());

        // Hosted prompt marker ordering: keep bind marker line 1 and checkpoint marker line 2 before header.
        let ordinary_prompt = format!(
            "{}\nbody",
            format_job_bind_marker("0123456789abcdef0123456789abcdef")
        );
        assert_eq!(
            with_worker_header(&ordinary_prompt, "[header]"),
            format!(
                "{}\n[header]\nbody",
                format_job_bind_marker("0123456789abcdef0123456789abcdef")
            )
        );
        let retry_prompt = format!(
            "{}\n{}\nbody",
            format_job_bind_marker("0123456789abcdef0123456789abcdef"),
            JOB_CHECKPOINT_MARKER
        );
        assert_eq!(
            with_worker_header(&retry_prompt, "[header]"),
            format!(
                "{}\n{}\n[header]\nbody",
                format_job_bind_marker("0123456789abcdef0123456789abcdef"),
                JOB_CHECKPOINT_MARKER
            )
        );

        // 4. HTTP client sends exact recovery directive and preserves 409 refusal codes.
        let seen = Arc::new(Mutex::new(Vec::<Value>::new()));
        let responses = Arc::new(Mutex::new(std::collections::VecDeque::from([
            (
                axum::http::StatusCode::OK,
                json!({
                    "ok": true,
                    "sandbox_name": "sb-rec-1",
                    "namespace": "agent-ns-dev",
                    "pod_uid": "pod-rec-1"
                }),
            ),
            (
                axum::http::StatusCode::CONFLICT,
                json!({
                    "ok": false,
                    "code": "no_checkpoint",
                    "error": "this session has no verified checkpoint; start fresh instead"
                }),
            ),
            (
                axum::http::StatusCode::CONFLICT,
                json!({
                    "ok": false,
                    "code": "job_binding_conflict",
                    "error": "job journal pin differs from previous sandbox"
                }),
            ),
        ])));
        let seen_c = Arc::clone(&seen);
        let resp_c = Arc::clone(&responses);
        let app = Router::new().route(
            "/v1/jobs/start",
            post(move |Json(body): Json<Value>| {
                let seen_c = Arc::clone(&seen_c);
                let resp_c = Arc::clone(&resp_c);
                async move {
                    seen_c.lock().unwrap().push(body);
                    let (status, payload) = resp_c.lock().unwrap().pop_front().unwrap();
                    (status, Json(payload))
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let tmp = tempfile::tempdir().unwrap();
        let tok_file = tmp.path().join("mgr.tok");
        std::fs::write(&tok_file, "test-bearer-token\n").unwrap();
        let client = HttpDirectSandboxManagerClient::new(
            &format!("http://{addr}"),
            tok_file,
            Duration::from_secs(5),
        )
        .unwrap();

        let ok = client.start_job(&recover_req).await.unwrap();
        assert_eq!(ok.sandbox_name, "sb-rec-1");

        let no_cp = client.start_job(&recover_req).await.unwrap_err();
        assert!(
            matches!(
                no_cp,
                AdapterError::Refused {
                    status: Some(409),
                    ..
                }
            ),
            "expected 409 Refused, got: {no_cp}"
        );
        assert!(no_cp.to_string().contains("no_checkpoint"), "{no_cp}");

        let binding_conflict = client.start_job(&recover_req).await.unwrap_err();
        assert!(
            matches!(
                binding_conflict,
                AdapterError::Refused {
                    status: Some(409),
                    ..
                }
            ),
            "expected 409 Refused, got: {binding_conflict}"
        );
        assert!(
            binding_conflict
                .to_string()
                .contains("job_binding_conflict"),
            "{binding_conflict}"
        );

        let recorded = seen.lock().unwrap();
        assert_eq!(recorded.len(), 3, "client must not auto-retry 409 refusals");
        assert_eq!(recorded[0]["recovery"], json!({"mode": "checkpoint"}));
        assert_eq!(recorded[0]["thread_root"], json!(thread_root));

        server.abort();
    }
}
