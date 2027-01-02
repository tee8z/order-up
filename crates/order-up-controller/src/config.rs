//! Controller configuration, enrolled provider/model policy, and independent
//! coder/reviewer selection.

use std::collections::{BTreeMap, BTreeSet};
use std::io::Read as _;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, SystemTime};

use anyhow::{anyhow, bail, Result};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use order_up_adapters::buzz::{BuzzAgentConfig, BuzzConfig, DEFAULT_BUZZ_CLI};
use order_up_adapters::cluster::{
    KubernetesClusterConfig, DEFAULT_K8S_CA_PATH, DEFAULT_K8S_TOKEN_PATH, DEFAULT_WORKER_POOL,
};
use order_up_adapters::notify::NtfyConfig;
use order_up_core::config::{
    ActionsCheckGate, Limits, ProjectRegistry, RequiredActionsChecks, RuntimeMode, TargetProfile,
};

/// Backend for remote verification. Existing hosted installations poll forge checks.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum RemoteVerifier {
    #[default]
    ForgeCi,
    Sandbox,
}

/// Independently pinned route for the hosted ACP bridge's signed workspace lookup.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PaseoWorkspaceRoute {
    pub directory: String,
    pub channel_id: uuid::Uuid,
}

/// Runtime configuration loaded from `config.json` (`~/.config/paseo-lific-kitchen/config.json`).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ControllerConfig {
    pub state: PathBuf,
    /// Execution substrate (`local` for single-box builders, `remote` for hosted Paseo daemons).
    #[serde(default)]
    pub runtime: RuntimeMode,
    /// Optional Linear backend. Mutually exclusive with Lific credentials.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub linear: Option<order_up_adapters::linear::LinearConfig>,
    /// Optional Lific tracker base URL. When omitted (alongside `key_file`), the controller
    /// uses `NoopTracker` so Land Queue, Test Health, and remote agent flows run without Lific.
    #[serde(default)]
    pub lific_url: Option<String>,
    #[serde(default)]
    pub key_file: Option<PathBuf>,
    pub owner: String,
    #[serde(default = "default_report_project")]
    pub report_project: String,
    #[serde(default)]
    pub default_task_project: Option<String>,
    /// Optional short host display alias (e.g. `"lab"`, `"work"`) surfaced in multi-host Paseo sidebars.
    #[serde(default)]
    pub host_alias: Option<String>,
    /// Optional public web URL for this host's `order up` dashboard (e.g. `"https://order-up.work.example/"`).
    #[serde(default)]
    pub public_url: Option<String>,
    #[serde(default)]
    pub limits: Limits,
    #[serde(default = "default_live_environments")]
    pub live_environments: Vec<String>,
    #[serde(default)]
    pub metrics_path: Option<PathBuf>,
    #[serde(default)]
    pub ntfy: Option<NtfySettings>,
    /// Optional Buzz relay adapter configuration for delegating coding, independent
    /// review, and owner notifications to remote Buzz Sandboxes.
    #[serde(default)]
    pub buzz: Option<BuzzSettings>,
    #[serde(default)]
    pub pr_repair_after: BTreeMap<String, String>,
    #[serde(default)]
    pub repositories: BTreeMap<String, String>,
    #[serde(default)]
    pub projects_file: Option<PathBuf>,
    #[serde(default)]
    pub deployment_sources_file: Option<PathBuf>,
    #[serde(default)]
    pub monitoring_file: Option<PathBuf>,
    #[serde(default)]
    pub agents_policy_file: Option<PathBuf>,
    #[serde(default)]
    pub types_dir: Option<PathBuf>,
    /// Disk pressure threshold. File-based configs default to 10% of the
    /// state volume up to 100 GiB. Explicit zero disables the threshold.
    #[serde(default = "default_min_free_bytes")]
    pub min_free_disk_bytes: u64,
    /// Optional SSH signing key path for candidate commits (when None, git default is used).
    #[serde(default, alias = "commit_signing_key")]
    pub signing_key: Option<PathBuf>,
    /// Optional path to `builder_slot.py` reservation checker (None means released).
    #[serde(default)]
    pub builder_slot_helper: Option<PathBuf>,
    /// Tick interval seconds (default 10s).
    #[serde(default = "default_tick_seconds")]
    pub tick_seconds: u64,
    /// Per-repository Land Queue batch size (1 = strict serial default; any value >= 2
    /// enables small-batch landing with binary bisection on failure; no upper ceiling).
    #[serde(default = "default_land_batch_size")]
    pub land_batch_size: usize,
    /// Re-runs of a failed Land Queue verification when every failing test is known-flaky
    /// (default 1, clamped to 0..=2; 0 disables).
    #[serde(default = "default_land_flaky_retries")]
    pub land_flaky_retries: u32,
    /// Automatic requeues on transient Land Queue execution/infrastructure errors on the
    /// same queued PR head before dequeuing (default 2, clamped to 0..=5; 0 disables).
    #[serde(default = "default_land_exec_error_retries")]
    pub land_exec_error_retries: u32,
    /// Bounded automatic conflict-resolution attempts for controller-owned PRs hitting
    /// a direct textual rebase conflict against the base branch in The Pass
    /// (default 1, clamped to 0..=2; 0 disables).
    #[serde(default = "default_land_conflict_recoveries")]
    pub land_conflict_recoveries: u32,
    /// Coalescing window in seconds (default 0 = off, max 120). When `land_batch_size` > 1
    /// and the queue is shorter than a full batch, hold the batch until the oldest queued
    /// entry is this old so near-simultaneous adds batch together.
    #[serde(default)]
    pub land_coalesce_secs: u64,
    /// Speculative parallel landing lanes per repository, verifying `PR1`, `PR1+PR2`, ...,
    /// `PR1+...+PRN` concurrently (any value >= 2 enables lanes; no upper ceiling). When
    /// omitted, defaults to [`REMOTE_LAND_SPECULATIVE_LANES`] for `runtime = "remote"` and
    /// to 1 (disabled) for single-host builders like `builder`.
    #[serde(default = "default_land_speculative_lanes")]
    pub land_speculative_lanes: usize,
    /// Allow GitHub write operations (PR creation, commit statuses, merges, comments)
    /// when `runtime = "remote"`. Defaults to `false` so hosted Paseo daemons stay
    /// strictly read-only on GitHub while remote Sandboxes perform writes.
    #[serde(default)]
    pub github_write_enabled: bool,
    /// Hosted Land Queue dry-run (default `false`; local behavior is unchanged). When
    /// `true`, the Land Queue's GitHub client is wrapped so every forge write is
    /// suppressed and recorded, and at most one landing is simulated per process. See
    /// `docs/hosted-land-dry-run.md`. This is not merge authority.
    #[serde(default)]
    pub land_dry_run: bool,
    /// When `true` in `runtime = "remote"`, `RemoteCiVerifier` fails if no GitHub CI
    /// checks register for a candidate commit after the initial grace period.
    #[serde(default)]
    pub remote_ci_require_checks: bool,
    /// GitHub Actions checks that must succeed on the exact candidate revision: one
    /// legacy job name for every repository (`"CI Result"`), or job names keyed by
    /// `owner/repository`. A target's `required_actions_checks` overrides this.
    #[serde(default)]
    pub remote_ci_required_actions_check: Option<ActionsCheckGate>,
    #[serde(default)]
    pub remote_verifier: RemoteVerifier,
    /// Dedicated SandboxWarmPool selecting the admitted credential-free verifier template.
    #[serde(default)]
    pub remote_verifier_template: Option<String>,
    /// Allowlisted per-stage `SandboxTemplate` / `SandboxWarmPool` names mapped to their
    /// pinned image/template digest or revision. When populated, `remote_verifier = "sandbox"`
    /// allows per-stage receipt reuse bound to the pinned digest.
    #[serde(default)]
    pub sandbox_templates: BTreeMap<String, String>,
    /// Maximum number of concurrent verifier sandboxes dispatched per DAG wave (default 0 =
    /// unlimited; any positive value is an explicit bound with no upper ceiling).
    #[serde(default = "default_max_concurrent_verifiers")]
    pub max_concurrent_verifiers: usize,
    /// Optional cluster-internal base URL for the HMAC-authenticated Stage A -> Stage B artifact proxy.
    #[serde(default)]
    pub artifact_proxy_url: Option<String>,
    /// Optional path to the HMAC secret key file used to sign single-use artifact proxy URLs.
    #[serde(default)]
    pub artifact_hmac_key_file: Option<PathBuf>,
    /// Optional cluster-internal authenticated Git push URL for `refs/order-up/verify/<sha>` so
    /// verifier pods fetch locally rebased/batched commits without pushing to GitHub.
    #[serde(default)]
    pub mirror_push_url: Option<String>,
    /// When true, publish per-stage commit statuses (`order-up/<stage-id>`) alongside the rollup
    /// verification status (`order-up/verification` or target `status_context`).
    #[serde(default)]
    pub status_per_stage: bool,
    /// Optional path to a `paseo-daemon` Buzz agents JSON file (same array schema as
    /// `BUZZ_PASEO_AGENTS`: id, label, agent and optional legacy channel). When omitted,
    /// remote mode falls back to `BUZZ_PASEO_AGENTS_FILE` or `BUZZ_PASEO_AGENTS` env.
    #[serde(default)]
    pub buzz_agents_file: Option<PathBuf>,
    /// Optional explicit provider -> model-vendor family overrides (e.g. `{"tyr": "anthropic"}`)
    /// used when auto-discovering `BUZZ_PASEO_AGENTS` for cross-model independent review.
    #[serde(default)]
    pub provider_families: BTreeMap<String, String>,
    /// Optional workspace directory passed to remote Paseo Buzz ACP providers (e.g. `~/buzz`).
    #[serde(default)]
    pub remote_paseo_cwd: Option<PathBuf>,
    /// Expected owner workspace for hosted job events, shared by all enrolled providers.
    #[serde(default)]
    pub remote_paseo_workspace: Option<PaseoWorkspaceRoute>,
    /// Optional Kubernetes / remote cluster integration settings (`LAB-109`).
    /// When omitted in `runtime = "remote"`, in-cluster ServiceAccount discovery
    /// (`KUBERNETES_SERVICE_HOST` + `ORDER_UP_K8S_NAMESPACE`) is attempted automatically.
    #[serde(default)]
    pub cluster: Option<ClusterSettings>,
    /// Optional default seed configuration for the AI Builder Watcher (disabled by default;
    /// runtime settings are persisted in `runs.sqlite3` and editable via RPC / Paseo UI).
    #[serde(default)]
    pub builder_watcher: Option<crate::builder_watcher::BuilderWatcherConfig>,
    /// Optional Workstream Expediter configuration (defaults to `mode = "shadow"` with
    /// a retained Paseo `"Order Up Expediter"` thread).
    #[serde(default)]
    pub expediter: Option<order_up_core::expediter::ExpediterConfig>,
    /// Separately opt in to local stall notes. Never grants worker or PR access.
    #[serde(default)]
    pub expediter_stall_inspections: bool,
    /// Optional installed Paseo plugin directory (defaults to `~/repos/paseo-lific-kitchen`)
    /// checked by the periodic Paseo SDK compatibility release watcher.
    #[serde(default)]
    pub plugin_dir: Option<PathBuf>,
    /// Optional npm metadata URL override for the Paseo SDK release watcher (tests/mirrors).
    #[serde(default)]
    pub paseo_npm_url: Option<String>,
    /// Bounded automatic coder recovery policy for transient failures (`LAB-173`).
    #[serde(default)]
    pub recovery_policy: RecoveryPolicy,
    /// Live intra-attempt coder loop/thrash detector and circuit breaker (`LAB-175`).
    #[serde(default)]
    pub loop_guard: crate::loop_guard::LoopGuardPolicy,
    /// Opt-in parallel specialized domain review workers (`LAB-177`).
    #[serde(default)]
    pub review_fanout: crate::review_fanout::ReviewFanoutPolicy,
    /// Automated safe worktree pruning and expired trash GC configuration (`LAB-162`).
    #[serde(default)]
    pub worktree_hygiene: crate::worktree_hygiene::WorktreeHygieneConfig,
    /// Cadence in seconds for the fleet-wide scheduled nightly verification sweep
    /// (default 24h = 86400s; set to 0 to disable automatic background nightly sweeps).
    #[serde(default = "default_nightly_interval_secs")]
    pub nightly_interval_secs: u64,
    /// Enable automatic per-target scheduled skill consolidation ("dreams") sweeps
    /// (default `true`; set to `false` to opt out globally across all targets).
    #[serde(default = "default_true")]
    pub dreams_scheduler_enabled: bool,
    /// Enable background non-blocking sampled post-run quality scorer sweeps (`LAB-114`).
    /// Targets still opt in individually via `[targets.<id>.scorers] enabled = true`;
    /// setting `false` here disables scorer sweeps globally without losing history.
    #[serde(default = "default_true")]
    pub quality_scorers_enabled: bool,
    /// Optional pre-launch NIP-JE job-event binding settings for remote Buzz coding attempts
    /// (disabled by default; fails closed when configured).
    #[serde(default)]
    pub job_events: Option<order_up_adapters::buzz::BuzzJobEventsConfig>,
    /// Policy and optional OS-isolated read-only evaluator configuration for validating
    /// untrusted external GitHub PR feedback before Land Queue merges.
    #[serde(default)]
    pub external_feedback: order_up_core::external_feedback::ExternalFeedbackConfig,
    /// Opt-in owner-authorized workflow draft proposals (strictly disabled by default).
    #[serde(default)]
    pub workflow_proposals: crate::workflow_proposals::WorkflowProposalControllerConfig,
}

/// Policy governing automatic bounded coder recovery on transient failures
/// (e.g. provider cooldown, Voltage sandbox pod loss, or session crash).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RecoveryPolicy {
    /// Maximum automatic recovery retries per run (default: 1; still capped by `limits.max_attempts`).
    #[serde(default = "default_max_auto_recoveries")]
    pub max_auto_recoveries: u8,
    /// Failure triggers eligible for automatic bounded recovery.
    #[serde(default = "default_auto_recover_on")]
    pub auto_recover_on: Vec<String>,
}

fn default_max_auto_recoveries() -> u8 {
    1
}

fn default_auto_recover_on() -> Vec<String> {
    vec![
        "provider_cooldown".to_owned(),
        "sandbox_lost".to_owned(),
        "coder_error".to_owned(),
        "loop_detected".to_owned(),
    ]
}

impl Default for RecoveryPolicy {
    fn default() -> Self {
        Self {
            max_auto_recoveries: default_max_auto_recoveries(),
            auto_recover_on: default_auto_recover_on(),
        }
    }
}

impl RecoveryPolicy {
    pub fn allows_trigger(&self, trigger: &str) -> bool {
        self.max_auto_recoveries > 0
            && self
                .auto_recover_on
                .iter()
                .any(|t| t.eq_ignore_ascii_case(trigger))
    }
}

/// Optional cluster backend configuration in `config.json`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ClusterSettings {
    /// Backend mode: `"kubernetes"` (default) or `"http"`.
    #[serde(default = "default_cluster_mode")]
    pub mode: String,
    /// Target Kubernetes namespace (e.g. `buzz-agent-staging`).
    #[serde(default)]
    pub namespace: Option<String>,
    /// Optional explicit Kubernetes API server URL (defaults to in-cluster env).
    #[serde(default)]
    pub api_server: Option<String>,
    /// Optional path to projected ServiceAccount token.
    #[serde(default)]
    pub token_path: Option<PathBuf>,
    /// Optional path to cluster CA PEM bundle.
    #[serde(default)]
    pub ca_cert_path: Option<PathBuf>,
    /// Warm pool name for worker SandboxClaims (default `agent-worker`).
    #[serde(default = "default_worker_pool_name")]
    pub worker_pool: String,
    /// Optional `buzz-agent-gate` HTTP status URL.
    #[serde(default)]
    pub gate_status_url: Option<String>,
    /// Pre-aggregated HTTP snapshot URL when `mode = "http"`.
    #[serde(default)]
    pub snapshot_url: Option<String>,
    /// Per-request HTTP timeout in seconds (default 15).
    #[serde(default = "default_cluster_timeout_secs")]
    pub timeout_secs: u64,
    /// Deny coding starts when the pre-flight cluster snapshot looks saturated, stale,
    /// or slow to provision (default `false`). When `false` the snapshot verdict is
    /// advisory only: starts proceed so real `Pending` pods drive the Cluster
    /// Autoscaler and Kubernetes API admission (`ResourceQuota`) stays authoritative.
    #[serde(default)]
    pub enforce_preflight_quota: bool,
}

fn default_cluster_mode() -> String {
    "kubernetes".to_owned()
}

fn default_worker_pool_name() -> String {
    DEFAULT_WORKER_POOL.to_owned()
}

fn default_cluster_timeout_secs() -> u64 {
    15
}

impl ClusterSettings {
    pub fn to_k8s_config(&self) -> Option<KubernetesClusterConfig> {
        let non_empty_env = |k: &str| {
            std::env::var(k)
                .ok()
                .map(|s| s.trim().to_owned())
                .filter(|s| !s.is_empty())
        };
        let api_server = self
            .api_server
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(ToOwned::to_owned)
            .or_else(|| non_empty_env("ORDER_UP_K8S_API_URL"))
            .or_else(|| {
                let host = non_empty_env("KUBERNETES_SERVICE_HOST")?;
                let port =
                    non_empty_env("KUBERNETES_SERVICE_PORT").unwrap_or_else(|| "443".to_owned());
                if host.contains(':') && !host.starts_with('[') {
                    Some(format!("https://[{host}]:{port}"))
                } else {
                    Some(format!("https://{host}:{port}"))
                }
            })?;
        let namespace = self
            .namespace
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(ToOwned::to_owned)
            .or_else(|| non_empty_env("ORDER_UP_K8S_NAMESPACE"))
            .or_else(|| {
                std::fs::read_to_string(order_up_adapters::cluster::DEFAULT_K8S_NAMESPACE_PATH)
                    .ok()
                    .map(|s| s.trim().to_owned())
                    .filter(|s| !s.is_empty())
            })?;
        let token_path = self
            .token_path
            .as_deref()
            .map(expand_tilde)
            .or_else(|| non_empty_env("ORDER_UP_K8S_TOKEN_PATH").map(PathBuf::from))
            .or_else(|| {
                let p = PathBuf::from(DEFAULT_K8S_TOKEN_PATH);
                p.exists().then_some(p)
            });
        let ca_cert_path = self
            .ca_cert_path
            .as_deref()
            .map(expand_tilde)
            .or_else(|| non_empty_env("ORDER_UP_K8S_CA_PATH").map(PathBuf::from))
            .or_else(|| {
                let p = PathBuf::from(DEFAULT_K8S_CA_PATH);
                p.exists().then_some(p)
            });
        Some(KubernetesClusterConfig {
            api_server,
            namespace,
            token_path,
            token_override: non_empty_env("ORDER_UP_K8S_TOKEN"),
            ca_cert_path,
            worker_pool: self.worker_pool.clone(),
            gate_status_url: self
                .gate_status_url
                .clone()
                .or_else(|| non_empty_env("ORDER_UP_GATE_URL")),
            timeout: std::time::Duration::from_secs(self.timeout_secs.max(2)),
        })
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NtfySettings {
    pub server: String,
    pub topic: String,
    #[serde(default)]
    pub token_file: Option<PathBuf>,
}

impl NtfySettings {
    pub fn to_ntfy_config(&self) -> NtfyConfig {
        let mut cfg = NtfyConfig::new(&self.server, &self.topic);
        if let Some(ref tf) = self.token_file {
            cfg = cfg.with_token_file(expand_tilde(tf));
        }
        cfg
    }
}

/// Optional Buzz relay settings loaded from `config.json`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BuzzSettings {
    #[serde(default = "default_buzz_cli")]
    pub cli_path: PathBuf,
    pub channel_id: String,
    #[serde(default)]
    pub notify_channel_id: Option<String>,
    #[serde(default)]
    pub state_file: Option<PathBuf>,
    #[serde(default)]
    pub agents: BTreeMap<String, BuzzAgentConfig>,
    #[serde(default = "default_buzz_poll_secs")]
    pub review_poll_interval_secs: u64,
    #[serde(default = "default_buzz_timeout_secs")]
    pub timeout_secs: u64,
}

fn default_buzz_cli() -> PathBuf {
    PathBuf::from(DEFAULT_BUZZ_CLI)
}

fn default_buzz_poll_secs() -> u64 {
    5
}

fn default_buzz_timeout_secs() -> u64 {
    30
}

/// Validate and normalize a 64-hex Nostr public key used to identify a bound
/// Buzz agent across direct (`buzz`) and hosted (`paseo-buzz`) transports.
pub(crate) fn normalize_buzz_pubkey(raw: &str) -> Option<String> {
    let trimmed = raw.trim();
    if trimmed.len() == 64 && trimmed.bytes().all(|b| b.is_ascii_hexdigit()) {
        Some(trimmed.to_ascii_lowercase())
    } else {
        None
    }
}

/// Normalize a model family identifier for case-insensitive persistence and
/// independence comparisons, collapsing equivalent vendor aliases (`z-ai` ->
/// `zai`, `xai` -> `x-ai`, `meta-llama` -> `meta`, etc.) via
/// `order_up_core::autonomy::canonical_model_family`.
pub(crate) fn normalize_family(raw: &str) -> Option<String> {
    order_up_core::autonomy::canonical_model_family(raw)
}

/// Persisted participant identity (coder or reviewer) carrying the validated
/// Buzz agent pubkey binding captured at execution time, so removing or
/// rebinding a Buzz provider between attempts can never let the same underlying
/// pubkey adjudicate its own finding.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct RecordedParticipant {
    pub provider: String,
    pub model: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub family: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bound_agent_id: Option<String>,
}

impl RecordedParticipant {
    pub(crate) fn from_actor(actor: &AgentActor, policy: &AgentPolicy) -> Self {
        Self {
            provider: actor.provider.clone(),
            model: actor.model.clone(),
            family: policy
                .model_family_for(&actor.provider, &actor.model)
                .and_then(|f| normalize_family(&f)),
            bound_agent_id: policy.bound_agent_id(&actor.provider).map(str::to_owned),
        }
    }

    pub(crate) fn as_actor(&self) -> AgentActor {
        AgentActor {
            provider: self.provider.clone(),
            model: self.model.clone(),
        }
    }
}

impl BuzzSettings {
    pub fn to_buzz_config(
        &self,
        state_dir: &Path,
        job_events: Option<&order_up_adapters::buzz::BuzzJobEventsConfig>,
    ) -> BuzzConfig {
        BuzzConfig {
            cli_path: expand_tilde(&self.cli_path),
            channel_id: self.channel_id.clone(),
            notify_channel_id: self.notify_channel_id.clone(),
            state_file: self
                .state_file
                .as_deref()
                .map(expand_tilde)
                .unwrap_or_else(|| state_dir.join("buzz-threads.json")),
            agents: self.agents.clone(),
            review_poll_interval_secs: self.review_poll_interval_secs,
            timeout_secs: self.timeout_secs,
            job_events: job_events.map(crate::job_events::expand_job_events_config),
        }
    }

    pub fn to_agent_policy(&self) -> Option<AgentPolicy> {
        if self.agents.is_empty() {
            return None;
        }
        let mut providers = BTreeMap::new();
        let mut enrolled = Vec::with_capacity(self.agents.len());
        for (name, agent) in &self.agents {
            enrolled.push(name.clone());
            let models = if agent.models.is_empty() {
                vec![name.clone()]
            } else {
                agent.models.clone()
            };
            providers.insert(
                name.clone(),
                ProviderSpec {
                    adapter: Some("buzz".to_owned()),
                    models,
                    review_model: agent.review_model.clone(),
                    family: Some(agent.family.clone()),
                    model_families: BTreeMap::new(),
                    catalog: false,
                    bound_agent_id: normalize_buzz_pubkey(&agent.pubkey),
                    ..Default::default()
                }
                .with_buzz_roles(legacy_buzz_roles(name, "")),
            );
        }
        Some(AgentPolicy {
            floors: Vec::new(),
            pairing: None,
            use_builder_policy: false,
            cooldown_hours: default_cooldown_hours(),
            default_order: enrolled.clone(),
            defaults: None,
            enrolled,
            providers,
            advisor_policy: None,
            recon_policy: None,
            review_fanout: None,
            active_data_tier: None,
        })
    }
}

/// One entry from `example/buzz`'s `BUZZ_PASEO_AGENTS` JSON array
/// (the hosted daemon provider registry).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BuzzPaseoAgentEntry {
    pub id: String,
    pub label: String,
    /// 64-hex Nostr pubkey of the remote Buzz agent.
    #[serde(default)]
    pub agent: String,
    #[serde(default)]
    pub channel: Option<String>,
    /// Optional explicit model vendor family (`anthropic`, `openai`, `google`, ...).
    #[serde(default)]
    pub family: Option<String>,
    /// Optional advertised model IDs (defaults to `["buzz"]` matching `providers.mjs`).
    #[serde(default)]
    pub models: Vec<String>,
    /// When present, only these roles are eligible for automatic or pinned assignments.
    #[serde(default)]
    pub roles: Option<Vec<AgentRole>>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum AgentRole {
    #[serde(alias = "implement")]
    Coder,
    #[serde(alias = "review")]
    Reviewer,
    Advisor,
    Recon,
    #[serde(other)]
    Unknown,
}

/// Older Buzz rosters expose only a display label and a slug (often with a
/// public-key suffix). Match whole tokens so e.g. "satyr" stays unrestricted.
fn legacy_buzz_roles(id: &str, label: &str) -> Option<&'static [AgentRole]> {
    let names = format!("{id} {label}").to_ascii_lowercase();
    let mut tokens = names.split(|c: char| !c.is_ascii_alphanumeric());
    for token in tokens.clone() {
        match token {
            "tyr" | "loki" | "forseti" | "heimdall" | "reviewer" => {
                return Some(&[AgentRole::Reviewer])
            }
            "frigg" | "manager" => return Some(&[]),
            _ => {}
        }
    }
    if tokens.any(|t| matches!(t, "brokkr" | "bifrost" | "coder" | "implementer")) {
        return Some(&[AgentRole::Coder]);
    }
    None
}

/// Infer vendor family for cross-model independent review when not explicitly declared.
pub fn infer_vendor_family(
    provider_id: &str,
    label: &str,
    overrides: &BTreeMap<String, String>,
) -> String {
    if let Some(explicit) = overrides
        .get(provider_id)
        .map(|s| s.trim())
        .filter(|s| !s.is_empty())
    {
        return explicit.to_ascii_lowercase();
    }
    let hay = format!("{} {}", provider_id, label).to_ascii_lowercase();
    if hay.contains("claude")
        || hay.contains("anthropic")
        || hay.contains("sonnet")
        || hay.contains("opus")
    {
        "anthropic".to_owned()
    } else if hay.contains("codex")
        || hay.contains("openai")
        || hay.contains("gpt")
        || hay.contains("chatgpt")
    {
        "openai".to_owned()
    } else if hay.contains("gemini") || hay.contains("google") || hay.contains("antigravity") {
        "google".to_owned()
    } else if hay.contains("grok") || hay.contains("xai") || hay.contains("x-ai") {
        "x-ai".to_owned()
    } else {
        provider_id.to_ascii_lowercase()
    }
}

/// Convert `BUZZ_PASEO_AGENTS` JSON text into an OrderUp [`AgentPolicy`] so
/// `PaseoCliClient` can drive Buzz ACP providers with cross-model independent review
/// without duplicating pubkey configuration.
pub fn parse_buzz_paseo_agents_policy(
    raw_json: &str,
    family_overrides: &BTreeMap<String, String>,
) -> Option<AgentPolicy> {
    let entries: Vec<BuzzPaseoAgentEntry> = serde_json::from_str(raw_json).ok()?;
    if entries.is_empty() {
        return None;
    }
    let mut enrolled = Vec::with_capacity(entries.len());
    let mut providers = BTreeMap::new();
    for entry in entries {
        let id = entry.id.trim().to_owned();
        if id.is_empty() || id == "buzz-threads" {
            continue;
        }
        let family = entry
            .family
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_ascii_lowercase)
            .unwrap_or_else(|| infer_vendor_family(&id, &entry.label, family_overrides));
        let models = if entry.models.is_empty() {
            vec!["buzz".to_owned()]
        } else {
            entry.models
        };
        let roles = entry
            .roles
            .as_deref()
            .or_else(|| legacy_buzz_roles(&id, &entry.label));
        enrolled.push(id.clone());
        providers.insert(
            id,
            ProviderSpec {
                adapter: Some("paseo-buzz".to_owned()),
                models,
                review_model: None,
                family: Some(family),
                model_families: BTreeMap::new(),
                catalog: false,
                bound_agent_id: normalize_buzz_pubkey(&entry.agent),
                ..Default::default()
            }
            .with_buzz_roles(roles),
        );
    }
    if enrolled.is_empty() {
        return None;
    }
    Some(AgentPolicy {
        floors: Vec::new(),
        pairing: None,
        use_builder_policy: false,
        cooldown_hours: default_cooldown_hours(),
        default_order: enrolled.clone(),
        defaults: None,
        enrolled,
        providers,
        advisor_policy: None,
        recon_policy: None,
        review_fanout: None,
        active_data_tier: None,
    })
}

fn default_report_project() -> String {
    "LAB".to_owned()
}

fn default_live_environments() -> Vec<String> {
    vec!["staging".to_owned(), "production".to_owned()]
}

fn default_min_free_bytes() -> u64 {
    100 * 1024 * 1024 * 1024
}

fn disk_reserve(total: u64) -> u64 {
    if total == 0 {
        return default_min_free_bytes();
    }
    (total / 10).clamp(1, default_min_free_bytes())
}

fn default_tick_seconds() -> u64 {
    10
}

fn default_land_batch_size() -> usize {
    1
}

fn default_land_flaky_retries() -> u32 {
    1
}

fn default_land_exec_error_retries() -> u32 {
    order_up_core::land_queue::DEFAULT_EXEC_ERROR_RETRIES
}

fn default_land_conflict_recoveries() -> u32 {
    order_up_core::land_queue::DEFAULT_CONFLICT_RECOVERIES
}

fn default_land_speculative_lanes() -> usize {
    1
}

/// Default speculative landing lanes when `runtime = "remote"` omits `land_speculative_lanes`.
pub const REMOTE_LAND_SPECULATIVE_LANES: usize = 4;

pub const DEFAULT_MAX_CONCURRENT_VERIFIERS: usize = 0;

fn default_max_concurrent_verifiers() -> usize {
    DEFAULT_MAX_CONCURRENT_VERIFIERS
}

fn default_nightly_interval_secs() -> u64 {
    order_up_core::nightly::DEFAULT_NIGHTLY_INTERVAL_SECS
}

impl ControllerConfig {
    /// A Buzz relay or the remote runtime runs coders in hosted sandboxes, never in
    /// local cook sessions.
    pub fn is_remote_runtime(&self) -> bool {
        self.buzz.is_some() || self.runtime == RuntimeMode::Remote
    }

    /// Resolves a local Git checkout path for benchmark runs, preferring explicit
    /// local `repositories` entries and falling back to `worktree_hygiene.checkout_paths`
    /// (by literal target ID or case-insensitive enrolled `owner/repo` alias).
    pub fn benchmark_repository_path(&self, target_id: &str) -> Option<PathBuf> {
        let is_local_path = |p: &Path| {
            let s = p.to_string_lossy();
            !crate::worktree_hygiene::looks_like_remote_url(&s)
        };
        if let Some(raw) = self.repositories.get(target_id) {
            let trimmed = raw.trim();
            if !crate::worktree_hygiene::looks_like_remote_url(trimmed) {
                return Some(PathBuf::from(trimmed));
            }
        }
        if let Some(path) = self
            .worktree_hygiene
            .checkout_paths
            .get(target_id)
            .filter(|p| is_local_path(p))
        {
            return Some(path.clone());
        }
        let registry = self.load_registry();
        if let Some(profile) = registry.targets.get(target_id) {
            if let Some((_, path)) = self
                .worktree_hygiene
                .checkout_paths
                .iter()
                .find(|(k, p)| k.eq_ignore_ascii_case(&profile.repository) && is_local_path(p))
            {
                return Some(path.clone());
            }
        }
        None
    }

    /// Returns true when at least one target has a configured local repository path
    /// available for benchmark execution.
    pub fn has_benchmark_target(&self) -> bool {
        self.repositories
            .values()
            .any(|v| !crate::worktree_hygiene::looks_like_remote_url(v))
            || self.worktree_hygiene.checkout_paths.values().any(|p| {
                let s = p.to_string_lossy();
                !crate::worktree_hygiene::looks_like_remote_url(&s)
            })
    }

    pub(crate) fn source_remote(&self, target_id: &str, profile: &TargetProfile) -> String {
        if profile.uses_git_queue() {
            return profile.git_remote();
        }
        self.repositories
            .get(target_id)
            .cloned()
            .unwrap_or_else(|| profile.git_remote())
    }

    /// Send only the source selector. The sandbox resolves explicit remotes
    /// from its own copy of the trusted registry after checking the digest.
    pub(crate) fn verification_source(
        &self,
        profile: &TargetProfile,
    ) -> Result<serde_json::Map<String, Value>> {
        let mut fields = serde_json::Map::new();
        if self.runtime == RuntimeMode::Remote {
            if profile.uses_git_queue() {
                if !self.sandbox_verification() {
                    bail!(
                        r#"Explicit Git remotes require remote_verifier = "sandbox" for source verification"#
                    );
                }
                fields.insert("enrolled_git_source".into(), Value::Bool(true));
            }
            fields.insert(
                "repository".into(),
                Value::String(profile.repository.clone()),
            );
            if let Some(checks) = self.required_actions_checks(profile) {
                fields.insert(
                    "required_actions_checks".into(),
                    serde_json::to_value(checks)?,
                );
            }
        }
        Ok(fields)
    }

    /// GitHub Actions checks a forge-CI target must pass on its exact candidate revision:
    /// the target's own `required_actions_checks`, else the controller-wide gate for its
    /// repository. Other verifiers run the repository's stages and never consult them.
    pub(crate) fn required_actions_checks(
        &self,
        profile: &TargetProfile,
    ) -> Option<RequiredActionsChecks> {
        if self.runtime != RuntimeMode::Remote || self.remote_verifier != RemoteVerifier::ForgeCi {
            return None;
        }
        profile.required_actions_checks.clone().or_else(|| {
            self.remote_ci_required_actions_check
                .as_ref()
                .and_then(|gate| gate.for_repository(&profile.repository))
        })
    }

    pub(crate) fn sandbox_verification(&self) -> bool {
        self.runtime == RuntimeMode::Remote && self.remote_verifier == RemoteVerifier::Sandbox
    }

    /// Resolve the effective `SandboxTemplate` / `SandboxWarmPool` name for `stage`,
    /// falling back to `remote_verifier_template`.
    pub(crate) fn effective_sandbox_template<'a>(
        &'a self,
        stage: Option<&'a Value>,
    ) -> Option<&'a str> {
        stage
            .and_then(crate::stages::stage_sandbox_template)
            .or(self.remote_verifier_template.as_deref())
    }

    /// Return the pinned digest/revision for `template` when allowlisted in `sandbox_templates`.
    pub(crate) fn pinned_template_digest(&self, template: &str) -> Option<&str> {
        self.sandbox_templates
            .get(template)
            .map(String::as_str)
            .filter(|s| !s.is_empty())
    }

    /// Return `(template_name, pinned_digest)` for `stage` when sandbox verification has a
    /// pinned digest in `sandbox_templates`.
    pub(crate) fn sandbox_stage_template_digest(
        &self,
        stage: Option<&Value>,
    ) -> Option<(String, String)> {
        if !self.sandbox_verification() {
            return None;
        }
        let template = self.effective_sandbox_template(stage)?;
        let digest = self.pinned_template_digest(template)?;
        Some((template.to_owned(), digest.to_owned()))
    }

    /// Whether a cached receipt for a specific `stage` can be reused under the current verifier.
    ///
    /// For `remote_verifier = "sandbox"`, reuse is permitted only when the stage's resolved
    /// template has a pinned digest in `sandbox_templates` (which is bound into `inputs_digest`).
    pub(crate) fn can_reuse_stage_verification(&self, stage: Option<&Value>) -> bool {
        if self.sandbox_verification() {
            self.sandbox_stage_template_digest(stage).is_some()
        } else {
            self.can_reuse_verification()
        }
    }

    /// A tree or stage receipt cannot prove that a named job passed on this
    /// exact revision, or that an unpinned sandbox ran under the current configuration.
    ///
    /// For `remote_verifier = "sandbox"`, receipt reuse is enabled only when
    /// `sandbox_templates` pins template digests (and any configured default
    /// `remote_verifier_template` is pinned).
    pub(crate) fn can_reuse_verification(&self) -> bool {
        if self.sandbox_verification() {
            return !self.sandbox_templates.is_empty()
                && self
                    .remote_verifier_template
                    .as_deref()
                    .is_none_or(|tmpl| self.pinned_template_digest(tmpl).is_some());
        }
        self.remote_ci_required_actions_check.is_none()
            && !self
                .load_registry()
                .targets
                .values()
                .any(|profile| self.required_actions_checks(profile).is_some())
    }

    /// Strictly validate sandbox CI DAG, template allowlist, artifact proxy, and mirror push settings.
    pub fn validate_sandbox_ci_settings(&self) -> Result<()> {
        // `max_concurrent_verifiers` has no ceiling: `0` means unlimited and any positive
        // value is an explicit operator-chosen bound.
        for (tmpl, digest) in &self.sandbox_templates {
            if !crate::stages::is_valid_k8s_dns_label(tmpl) {
                bail!("sandbox_templates key `{tmpl}` must be a valid Kubernetes DNS label");
            }
            if digest.is_empty()
                || digest.len() > 128
                || digest.trim() != digest
                || digest.chars().any(|c| c.is_control() || c.is_whitespace())
            {
                bail!(
                    "sandbox_templates[{tmpl}] pinned digest must be a non-empty token up to 128 chars without whitespace"
                );
            }
        }
        if let Some(ref url) = self.artifact_proxy_url {
            if url.is_empty() || url.len() > 512 || url.chars().any(char::is_control) {
                bail!("artifact_proxy_url must be a valid http(s) URL");
            }
            let parsed = reqwest::Url::parse(url)
                .map_err(|e| anyhow!("invalid artifact_proxy_url `{url}`: {e}"))?;
            if !matches!(parsed.scheme(), "http" | "https")
                || parsed.host_str().is_none()
                || !parsed.username().is_empty()
                || parsed.password().is_some()
                || parsed.query().is_some()
                || parsed.fragment().is_some()
            {
                bail!(
                    "artifact_proxy_url must be a credential-free http(s) base URL without query or fragment"
                );
            }
        }
        if let Some(ref key_file) = self.artifact_hmac_key_file {
            if key_file.as_os_str().is_empty() {
                bail!("artifact_hmac_key_file must be a non-empty path");
            }
            if self.artifact_proxy_url.is_none() {
                bail!("artifact_hmac_key_file requires artifact_proxy_url to be configured");
            }
        }
        if let Some(ref mirror) = self.mirror_push_url {
            if mirror.is_empty()
                || mirror.len() > 512
                || mirror.starts_with('-')
                || mirror.chars().any(|c| c.is_control() || c.is_whitespace())
            {
                bail!(
                    "mirror_push_url must be a non-empty URL or absolute path without whitespace"
                );
            }
            let allowed_scheme = mirror.starts_with("https://")
                || mirror.starts_with("http://")
                || mirror.starts_with("file:///")
                || mirror.starts_with('/');
            let has_embedded_creds = mirror
                .strip_prefix("https://")
                .or_else(|| mirror.strip_prefix("http://"))
                .and_then(|rest| rest.split('/').next())
                .is_some_and(|authority| authority.contains('@'));
            if !allowed_scheme || mirror.contains(['?', '#']) || has_embedded_creds {
                bail!(
                    "mirror_push_url must use https://, http://, file:///, or an absolute path without credentials, query, or fragment"
                );
            }
        }
        Ok(())
    }

    pub(crate) fn verifier_limits(
        &self,
        stages: &[(String, Value)],
    ) -> order_up_adapters::verifier::VerifierLimits {
        let mut limits = order_up_adapters::verifier::VerifierLimits::default();
        if self.sandbox_verification() {
            // One claim covers the phase. Respect every selected stage's deadline.
            let hours = stages
                .iter()
                .map(|(_, stage)| stage["hours"].as_u64().unwrap_or(1))
                .min()
                .unwrap_or(1);
            limits.timeout = std::time::Duration::from_secs(hours * 3600);
        }
        limits
    }

    pub fn from_json_file(path: &Path) -> Result<Self> {
        let raw = std::fs::read_to_string(path)?;
        let mut cfg: Self = serde_json::from_str(&raw)?;
        let supplied: Value = serde_json::from_str(&raw)?;
        if cfg.runtime == RuntimeMode::Remote && supplied.get("land_speculative_lanes").is_none() {
            cfg.land_speculative_lanes = REMOTE_LAND_SPECULATIVE_LANES;
        }
        if let Some(gate) = &cfg.remote_ci_required_actions_check {
            if cfg.runtime != RuntimeMode::Remote || cfg.remote_verifier != RemoteVerifier::ForgeCi
            {
                bail!("remote_ci_required_actions_check requires the remote forge-ci verifier");
            }
            gate.validate()?;
        }
        if let Some(exp) = &cfg.expediter {
            exp.validate()?;
        }
        cfg.state = expand_tilde(&cfg.state);
        if supplied.get("min_free_disk_bytes").is_none() {
            // The state directory may be created later on the first boot.
            if let Some((_, total)) = cfg
                .state
                .ancestors()
                .find_map(crate::builder_watcher::disk_bytes)
            {
                cfg.min_free_disk_bytes = disk_reserve(total);
            }
        }
        if let Some(linear) = &mut cfg.linear {
            linear.key_file = expand_tilde(&linear.key_file);
        }
        if let Some(ref p) = cfg.key_file {
            cfg.key_file = Some(expand_tilde(p));
        }
        if let Some(ref p) = cfg.projects_file {
            cfg.projects_file = Some(expand_tilde(p));
        }
        if let Some(ref p) = cfg.deployment_sources_file {
            cfg.deployment_sources_file = Some(expand_tilde(p));
        }
        if let Some(ref p) = cfg.monitoring_file {
            cfg.monitoring_file = Some(expand_tilde(p));
        }
        if let Some(ref p) = cfg.agents_policy_file {
            cfg.agents_policy_file = Some(expand_tilde(p));
        }
        if let Some(ref p) = cfg.types_dir {
            cfg.types_dir = Some(expand_tilde(p));
        }
        if let Some(ref p) = cfg.signing_key {
            cfg.signing_key = Some(expand_tilde(p));
        }
        if let Some(ref p) = cfg.buzz_agents_file {
            cfg.buzz_agents_file = Some(expand_tilde(p));
        }
        if let Some(ref p) = cfg.remote_paseo_cwd {
            cfg.remote_paseo_cwd = Some(expand_tilde(p));
        }
        if let Some(ref p) = cfg.artifact_hmac_key_file {
            cfg.artifact_hmac_key_file = Some(expand_tilde(p));
        }
        cfg.validate_sandbox_ci_settings()?;
        if let Some(ref p) = cfg.plugin_dir {
            crate::paseo_watch::validate_plugin_dir(p)?;
            let expanded = expand_tilde(p);
            crate::paseo_watch::validate_plugin_dir(&expanded)?;
            cfg.plugin_dir = Some(expanded);
        }
        if let Some(ref mut buzz) = cfg.buzz {
            buzz.cli_path = expand_tilde(&buzz.cli_path);
            if let Some(ref p) = buzz.state_file {
                buzz.state_file = Some(expand_tilde(p));
            }
        }
        cfg.worktree_hygiene.validate_and_expand()?;
        // An invalid registry must stop startup instead of silently unenrolling every target.
        if let Some(path) = cfg.projects_file.as_deref() {
            if path.exists() {
                cfg.try_load_registry()?;
            }
        }
        Ok(cfg)
    }

    /// Attach `--projects` (or `config.json`'s `projects_file`) and discover unset
    /// sibling configuration files (`agents.toml`, `monitoring.toml`,
    /// `deployment-sources.toml`, `types/`, `builder_slot.py`) in the same directory.
    ///
    /// An explicit path passed here always overrides any `projects_file` from
    /// `config.json` so CLI `--projects` stays consistent between `AppState` and
    /// `Controller`.
    pub fn apply_projects_file(&mut self, projects_file: PathBuf) {
        let projects_file = expand_tilde(&projects_file);
        self.projects_file = Some(projects_file);
        let Some(dir) = self.projects_file.as_deref().and_then(Path::parent) else {
            return;
        };
        if self.agents_policy_file.is_none() {
            let candidate = dir.join("agents.toml");
            if candidate.is_file() {
                self.agents_policy_file = Some(candidate);
            }
        }
        if self.monitoring_file.is_none() {
            let candidate = dir.join("monitoring.toml");
            if candidate.is_file() {
                self.monitoring_file = Some(candidate);
            }
        }
        if self.deployment_sources_file.is_none() {
            let candidate = dir.join("deployment-sources.toml");
            if candidate.is_file() {
                self.deployment_sources_file = Some(candidate);
            }
        }
        if self.types_dir.is_none() {
            let candidate = dir.join("types");
            if candidate.is_dir() {
                self.types_dir = Some(candidate);
            }
        }
        if self.builder_slot_helper.is_none() {
            let candidate = dir.join("builder_slot.py");
            if candidate.is_file() {
                self.builder_slot_helper = Some(candidate);
            }
        }
    }

    pub fn load_registry(&self) -> Arc<ProjectRegistry> {
        let Some(ref path) = self.projects_file else {
            return empty_registry();
        };
        match load_registry_inner(path, true) {
            Ok(registry) => registry,
            Err(error) => {
                let message = format!("{error:#}");
                let mut cache = registry_cache()
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                let entry = cache.entry(path.clone()).or_default();
                entry.cached_ok = None;
                // Report each distinct failure once rather than on every tick.
                if entry.last_error.as_deref() != Some(message.as_str()) {
                    tracing::error!(
                        path = %path.display(),
                        error = %message,
                        kept_last_good = entry.last_good.is_some(),
                        "projects.toml is invalid; keeping the last valid registry instead of unenrolling targets"
                    );
                    entry.last_error = Some(message);
                }
                entry.last_good.clone().unwrap_or_else(empty_registry)
            }
        }
    }

    /// Read and strictly validate `projects.toml`, surfacing read and parse errors.
    /// Returns an empty registry only when no `projects_file` is configured.
    pub fn try_load_registry(&self) -> Result<Arc<ProjectRegistry>> {
        let Some(ref path) = self.projects_file else {
            return Ok(empty_registry());
        };
        match load_registry_inner(path, false) {
            Ok(registry) => Ok(registry),
            Err(error) => {
                let mut cache = registry_cache()
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                if let Some(entry) = cache.get_mut(path.as_path()) {
                    entry.cached_ok = None;
                }
                Err(error)
            }
        }
    }

    /// Resolve a target profile's optional out-of-tree stage manifest relative to
    /// the directory holding `projects.toml`.
    pub fn resolve_target_manifest(
        &self,
        profile: &order_up_core::config::TargetProfile,
    ) -> Option<(String, PathBuf)> {
        let rel = profile.manifest.as_deref()?;
        if !order_up_core::config::is_valid_manifest_rel_path(rel) {
            return None;
        }
        let base_dir = self.projects_file.as_deref()?.parent()?;
        Some((rel.to_owned(), base_dir.join(rel)))
    }

    pub fn load_buzz_paseo_agents_policy(&self) -> Option<Arc<AgentPolicy>> {
        let env_path = if self.buzz_agents_file.is_none() {
            std::env::var("BUZZ_PASEO_AGENTS_FILE")
                .ok()
                .map(|s| s.trim().to_owned())
                .filter(|s| !s.is_empty())
                .map(PathBuf::from)
        } else {
            None
        };
        let file_path = self.buzz_agents_file.as_deref().or(env_path.as_deref());
        if let Some(path) = file_path {
            if let Some(policy) = load_buzz_paseo_agents_file_cached(path, &self.provider_families)
            {
                return Some(policy);
            }
        }
        if let Ok(raw) = std::env::var("BUZZ_PASEO_AGENTS") {
            if !raw.trim().is_empty() {
                if let Some(policy) = parse_buzz_paseo_agents_policy(&raw, &self.provider_families)
                {
                    return Some(Arc::new(policy));
                }
            }
        }
        None
    }

    pub fn load_agent_policy(&self) -> Arc<AgentPolicy> {
        if let Some(ref path) = self.agents_policy_file {
            if let Some(policy) = AgentPolicy::load_from_path_cached(path) {
                return policy;
            }
        }
        if let Some(ref buzz) = self.buzz {
            if let Some(policy) = buzz.to_agent_policy() {
                return Arc::new(policy);
            }
        }
        if let Some(policy) = self.load_buzz_paseo_agents_policy() {
            return policy;
        }
        default_agent_policy()
    }

    /// Load the reviewed agent policy scoped to `target_id`'s configured `data_tier`
    /// (defaulting fail-closed to `DataTier::Private` when the target is unknown or
    /// omits `data_tier`).
    pub fn load_agent_policy_for_target(&self, target_id: &str) -> Arc<AgentPolicy> {
        let tier = self
            .load_registry()
            .targets
            .get(target_id)
            .map(|t| t.data_tier)
            .unwrap_or(order_up_core::config::DataTier::Private);
        Arc::new(self.load_agent_policy().for_data_tier(tier))
    }

    /// Load the reviewed agent policy scoped to the highest `data_tier` across all
    /// enrolled targets (for cross-target roles such as expediter and builder watcher).
    pub fn load_agent_policy_for_all_targets(&self) -> Arc<AgentPolicy> {
        let tier = self
            .load_registry()
            .targets
            .values()
            .map(|t| t.data_tier)
            .max()
            .unwrap_or(order_up_core::config::DataTier::Private);
        Arc::new(self.load_agent_policy().for_data_tier(tier))
    }

    /// Resolve effective review fan-out policy: an enabled `config.json`
    /// `review_fanout` takes precedence (inheriting `agents.toml`
    /// `lens_providers` when `config.json` leaves them empty); otherwise falls
    /// back to `[review_fanout]` declared in `agents.toml`.
    pub fn effective_review_fanout(
        &self,
        policy: &AgentPolicy,
    ) -> crate::review_fanout::ReviewFanoutPolicy {
        if self.review_fanout.enabled {
            let mut effective = self.review_fanout.clone();
            if effective.lens_providers.is_empty() {
                if let Some(ref policy_fanout) = policy.review_fanout {
                    effective.lens_providers = policy_fanout.lens_providers.clone();
                }
            }
            return effective;
        }
        policy
            .review_fanout
            .clone()
            .unwrap_or_else(|| self.review_fanout.clone())
    }
}

/// Margin strictly exceeding 1-second POSIX filesystem timestamp granularity so
/// a same-length in-place rewrite within the same timestamp tick (common in
/// fast tests) never serves stale cached bytes.
const FILE_CACHE_SETTLE_WINDOW: Duration = Duration::from_secs(2);

#[derive(Debug, Clone, PartialEq, Eq)]
struct FileStamp {
    len: u64,
    modified: Option<SystemTime>,
    #[cfg(unix)]
    dev: u64,
    #[cfg(unix)]
    ino: u64,
    #[cfg(unix)]
    mtime_sec: i64,
    #[cfg(unix)]
    mtime_nsec: i64,
    #[cfg(unix)]
    ctime_sec: i64,
    #[cfg(unix)]
    ctime_nsec: i64,
}

impl FileStamp {
    fn from_metadata(meta: &std::fs::Metadata) -> Self {
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            Self {
                len: meta.len(),
                modified: meta.modified().ok(),
                dev: meta.dev(),
                ino: meta.ino(),
                mtime_sec: meta.mtime(),
                mtime_nsec: meta.mtime_nsec(),
                ctime_sec: meta.ctime(),
                ctime_nsec: meta.ctime_nsec(),
            }
        }
        #[cfg(not(unix))]
        {
            Self {
                len: meta.len(),
                modified: meta.modified().ok(),
            }
        }
    }

    fn is_settled(&self, now: SystemTime, settle_window: Duration) -> bool {
        let modified_settled = self
            .modified
            .and_then(|ts| now.duration_since(ts).ok())
            .is_some_and(|age| age >= settle_window);
        #[cfg(unix)]
        {
            let ctime = if self.ctime_sec >= 0 && self.ctime_nsec >= 0 {
                std::time::UNIX_EPOCH
                    .checked_add(Duration::new(self.ctime_sec as u64, self.ctime_nsec as u32))
            } else {
                None
            };
            let ctime_settled = ctime
                .and_then(|ts| now.duration_since(ts).ok())
                .is_some_and(|age| age >= settle_window);
            modified_settled && ctime_settled
        }
        #[cfg(not(unix))]
        {
            modified_settled
        }
    }
}

/// Open `path`, bind its content to the exact opened file descriptor's metadata,
/// check whether the file was already settled before reading, and revalidate the
/// path's metadata afterward without holding any mutex.
fn read_file_with_stamp(path: &Path) -> std::io::Result<(String, FileStamp, bool, bool)> {
    let mut file = std::fs::File::open(path)?;
    let open_meta = file.metadata()?;
    let open_stamp = FileStamp::from_metadata(&open_meta);
    let settled = open_stamp.is_settled(SystemTime::now(), FILE_CACHE_SETTLE_WINDOW);
    let mut raw = String::new();
    file.read_to_string(&mut raw)?;
    let stable = std::fs::metadata(path)
        .ok()
        .is_some_and(|after| FileStamp::from_metadata(&after) == open_stamp);
    Ok((raw, open_stamp, settled, stable))
}

fn empty_registry() -> Arc<ProjectRegistry> {
    static EMPTY: OnceLock<Arc<ProjectRegistry>> = OnceLock::new();
    Arc::clone(EMPTY.get_or_init(|| Arc::new(ProjectRegistry::default())))
}

fn default_agent_policy() -> Arc<AgentPolicy> {
    static DEFAULT: OnceLock<Arc<AgentPolicy>> = OnceLock::new();
    Arc::clone(DEFAULT.get_or_init(|| Arc::new(AgentPolicy::default())))
}

#[derive(Default)]
struct CachedRegistryEntry {
    cached_ok: Option<(FileStamp, bool, Arc<ProjectRegistry>)>,
    last_good: Option<Arc<ProjectRegistry>>,
    last_error: Option<String>,
}

fn registry_cache() -> &'static Mutex<BTreeMap<PathBuf, CachedRegistryEntry>> {
    static CACHE: OnceLock<Mutex<BTreeMap<PathBuf, CachedRegistryEntry>>> = OnceLock::new();
    CACHE.get_or_init(|| Mutex::new(BTreeMap::new()))
}

fn load_registry_inner(path: &Path, update_last_good: bool) -> Result<Arc<ProjectRegistry>> {
    if let Ok(meta) = std::fs::metadata(path) {
        let stamp = FileStamp::from_metadata(&meta);
        let mut cache = registry_cache()
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(entry) = cache.get_mut(path) {
            if let Some((ref cached_stamp, true, ref reg)) = entry.cached_ok {
                if *cached_stamp == stamp {
                    let hit = Arc::clone(reg);
                    if update_last_good {
                        if entry
                            .last_good
                            .as_ref()
                            .is_none_or(|prev| !Arc::ptr_eq(prev, &hit))
                        {
                            entry.last_good = Some(Arc::clone(&hit));
                        }
                        entry.last_error = None;
                    }
                    return Ok(hit);
                }
            }
        }
    }

    let (raw, open_stamp, settled, stable) = read_file_with_stamp(path)
        .map_err(|e| anyhow!("cannot read projects.toml {}: {e}", path.display()))?;
    let parsed = ProjectRegistry::from_toml_str(&raw)
        .map_err(|e| anyhow!("invalid projects.toml {}: {e}", path.display()))?;
    let registry = Arc::new(parsed);

    let mut cache = registry_cache()
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let entry = cache.entry(path.to_path_buf()).or_default();
    entry.cached_ok = stable.then(|| (open_stamp, settled, Arc::clone(&registry)));
    if update_last_good {
        entry.last_good = Some(Arc::clone(&registry));
        entry.last_error = None;
    }
    Ok(registry)
}

struct CachedAgentPolicyEntry {
    primary_stamp: FileStamp,
    primary_settled: bool,
    builder_stamp: Option<(FileStamp, bool)>,
    policy: Arc<AgentPolicy>,
}

fn agent_policy_cache() -> &'static Mutex<BTreeMap<PathBuf, CachedAgentPolicyEntry>> {
    static CACHE: OnceLock<Mutex<BTreeMap<PathBuf, CachedAgentPolicyEntry>>> = OnceLock::new();
    CACHE.get_or_init(|| Mutex::new(BTreeMap::new()))
}

struct CachedBuzzAgentsPolicyEntry {
    stamp: FileStamp,
    settled: bool,
    family_overrides: BTreeMap<String, String>,
    policy: Arc<AgentPolicy>,
}

fn buzz_agents_policy_cache() -> &'static Mutex<BTreeMap<PathBuf, CachedBuzzAgentsPolicyEntry>> {
    static CACHE: OnceLock<Mutex<BTreeMap<PathBuf, CachedBuzzAgentsPolicyEntry>>> = OnceLock::new();
    CACHE.get_or_init(|| Mutex::new(BTreeMap::new()))
}

fn load_buzz_paseo_agents_file_cached(
    path: &Path,
    family_overrides: &BTreeMap<String, String>,
) -> Option<Arc<AgentPolicy>> {
    if let Ok(meta) = std::fs::metadata(path) {
        let stamp = FileStamp::from_metadata(&meta);
        let cache = buzz_agents_policy_cache()
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(entry) = cache.get(path) {
            if entry.settled && entry.stamp == stamp && entry.family_overrides == *family_overrides
            {
                return Some(Arc::clone(&entry.policy));
            }
        }
    }

    let Ok((raw, open_stamp, settled, stable)) = read_file_with_stamp(path) else {
        let mut cache = buzz_agents_policy_cache()
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        cache.remove(path);
        return None;
    };
    let Some(parsed) = parse_buzz_paseo_agents_policy(&raw, family_overrides) else {
        let mut cache = buzz_agents_policy_cache()
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        cache.remove(path);
        return None;
    };
    let policy = Arc::new(parsed);
    let mut cache = buzz_agents_policy_cache()
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    if stable {
        cache.insert(
            path.to_path_buf(),
            CachedBuzzAgentsPolicyEntry {
                stamp: open_stamp,
                settled,
                family_overrides: family_overrides.clone(),
                policy: Arc::clone(&policy),
            },
        );
    } else {
        cache.remove(path);
    }
    Some(policy)
}

pub fn expand_tilde(path: &Path) -> PathBuf {
    if let Ok(rest) = path.strip_prefix("~") {
        if let Some(home) = std::env::var_os("HOME") {
            return PathBuf::from(home).join(rest);
        }
    }
    path.to_path_buf()
}

/// Prefix used by Nix-generated isolated order up providers registered in Paseo.
pub const ISOLATED_PREFIX: &str = "kitchen-";

/// Enrolled provider definition from `agents.toml`.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ProviderSpec {
    #[serde(default)]
    pub adapter: Option<String>,
    #[serde(default)]
    pub models: Vec<String>,
    #[serde(default)]
    pub review_model: Option<String>,
    #[serde(default)]
    pub advisor_model: Option<String>,
    #[serde(default)]
    pub recon_model: Option<String>,
    #[serde(default)]
    pub family: Option<String>,
    #[serde(default)]
    pub model_families: BTreeMap<String, String>,
    #[serde(default)]
    pub catalog: bool,
    #[serde(default)]
    pub coder: Option<bool>,
    #[serde(default)]
    pub review: Option<bool>,
    #[serde(default)]
    pub advisor: Option<bool>,
    #[serde(default)]
    pub recon: Option<bool>,
    /// Optional maximum repository data sensitivity tier this provider's
    /// subscription terms are cleared for (`public` < `private` < `confidential`).
    /// Unset preserves existing unrestricted behavior (`confidential`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_data_tier: Option<order_up_core::config::DataTier>,
    /// Bound remote execution identity for provider-routed transports (such as
    /// a direct Buzz agent's Nostr pubkey or a `paseo-buzz` agent ID).
    /// Populated by transport policy builders so tie-breaker selection never
    /// routes an independent adjudication back to the same underlying Buzz
    /// agent under another advertised model name.
    #[serde(skip)]
    pub(crate) bound_agent_id: Option<String>,
}

impl ProviderSpec {
    pub fn effective_max_data_tier(&self) -> order_up_core::config::DataTier {
        self.max_data_tier
            .unwrap_or(order_up_core::config::DataTier::Confidential)
    }

    pub(crate) fn allows(&self, role: AgentRole) -> bool {
        match role {
            AgentRole::Coder => self.coder,
            AgentRole::Reviewer => self.review,
            AgentRole::Advisor => self.advisor.or(self.review),
            AgentRole::Recon => self.recon,
            AgentRole::Unknown => Some(false),
        }
        .unwrap_or(true)
    }

    fn with_buzz_roles(mut self, roles: Option<&[AgentRole]>) -> Self {
        if let Some(roles) = roles {
            self.coder = Some(roles.contains(&AgentRole::Coder));
            self.review = Some(roles.contains(&AgentRole::Reviewer));
            self.advisor = Some(roles.contains(&AgentRole::Advisor));
            self.recon = Some(roles.contains(&AgentRole::Recon));
        }
        self
    }
}

fn is_valid_family_id(value: &str) -> bool {
    let bytes = value.as_bytes();
    !bytes.is_empty()
        && bytes.len() <= 40
        && (bytes[0].is_ascii_lowercase() || bytes[0].is_ascii_digit())
        && bytes[1..]
            .iter()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || *b == b'-')
}

pub fn is_valid_model_id(value: &str) -> bool {
    let bytes = value.as_bytes();
    !bytes.is_empty()
        && bytes.len() <= 100
        && bytes[0].is_ascii_alphanumeric()
        && bytes[1..].iter().all(|b| {
            b.is_ascii_alphanumeric()
                || matches!(*b, b'.' | b'[' | b']' | b'_' | b':' | b'/' | b'-')
        })
}

/// Vendor segment of a 3-part `<route>/<vendor>/<model>` catalog slug, matching `agents.py::slug_vendor`.
pub fn slug_vendor(model: &str) -> Option<&str> {
    let mut parts = model.split('/');
    let route = parts.next()?;
    let vendor = parts.next()?;
    let name = parts.next()?;
    if parts.next().is_some() || route.is_empty() || vendor.is_empty() || name.is_empty() {
        return None;
    }
    is_valid_family_id(vendor).then_some(vendor)
}

/// Canonical model identity without route prefix, context window option, or OpenRouter routing variant.
fn model_identity(model: &str) -> String {
    let tail = model
        .rsplit('/')
        .next()
        .unwrap_or(model)
        .to_ascii_lowercase();
    let without_ctx = match tail.rfind('[') {
        Some(idx) if tail.ends_with(']') => &tail[..idx],
        _ => tail.as_str(),
    };
    for suffix in [
        ":nitro",
        ":free",
        ":floor",
        ":online",
        ":extended",
        ":thinking",
        ":beta",
    ] {
        if let Some(stripped) = without_ctx.strip_suffix(suffix) {
            return stripped.to_owned();
        }
    }
    without_ctx.to_owned()
}

pub const BUILDER_AGENT_POLICY_PATH: &str = "/etc/paseo-kitchen/agents.toml";

fn default_advisor_routing_max_calls() -> u8 {
    3
}

fn default_advisor_routing_checkpoints() -> Vec<crate::benchmark::spec::AdvisorCheckpoint> {
    use crate::benchmark::spec::AdvisorCheckpoint;
    vec![
        AdvisorCheckpoint::PlanLock,
        AdvisorCheckpoint::RepeatedError,
        AdvisorCheckpoint::PreDone,
    ]
}

fn default_true() -> bool {
    true
}

/// Policy controlling opt-in cross-provider advisor routing in live runs (`LAB-124`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AdvisorRoutingPolicy {
    #[serde(default)]
    pub enabled: bool,
    #[serde(default = "default_advisor_routing_max_calls")]
    pub max_calls: u8,
    #[serde(default = "default_advisor_routing_checkpoints")]
    pub checkpoints: Vec<crate::benchmark::spec::AdvisorCheckpoint>,
    #[serde(default = "default_true")]
    pub require_other_family: bool,
    #[serde(default = "default_true")]
    pub retry_diagnosis: bool,
    /// Optional target ID allow-list (empty = all targets when `enabled = true`).
    #[serde(default)]
    pub targets: Vec<String>,
    /// Optional work/task kind allow-list (empty = all kinds when `enabled = true`).
    #[serde(default)]
    pub kinds: Vec<String>,
}

impl Default for AdvisorRoutingPolicy {
    fn default() -> Self {
        Self {
            enabled: false,
            max_calls: default_advisor_routing_max_calls(),
            checkpoints: default_advisor_routing_checkpoints(),
            require_other_family: true,
            retry_diagnosis: true,
            targets: Vec::new(),
            kinds: Vec::new(),
        }
    }
}

impl AdvisorRoutingPolicy {
    pub fn clamped_max_calls(&self) -> u8 {
        self.max_calls
            .clamp(1, crate::benchmark::spec::MAX_ADVISOR_CALLS)
    }

    pub fn allows_checkpoint(&self, cp: crate::benchmark::spec::AdvisorCheckpoint) -> bool {
        self.checkpoints.contains(&cp)
    }

    pub fn applies_to(&self, target_id: &str, task_kind: Option<&str>) -> bool {
        if !self.enabled {
            return false;
        }
        if !self.targets.is_empty() && !self.targets.iter().any(|t| t == target_id) {
            return false;
        }
        if !self.kinds.is_empty() {
            let Some(kind) = task_kind else {
                return false;
            };
            if !self.kinds.iter().any(|k| k == kind) {
                return false;
            }
        }
        true
    }
}

/// Default minimum instruction length (in characters) required to run pre-coding
/// recon on attempt 1 when `run_on_small_first_attempt` is `false`.
pub const DEFAULT_RECON_MIN_INSTRUCTIONS_CHARS: usize = 600;

fn default_recon_min_instructions_chars() -> usize {
    DEFAULT_RECON_MIN_INSTRUCTIONS_CHARS
}

/// Policy controlling opt-in fast read-only pre-coding reconnaissance (`LAB-124`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReconRoutingPolicy {
    #[serde(default)]
    pub enabled: bool,
    /// Optional target ID allow-list (empty = all targets when `enabled = true`).
    #[serde(default)]
    pub targets: Vec<String>,
    /// Optional work/task kind allow-list (empty = all kinds when `enabled = true`).
    #[serde(default)]
    pub kinds: Vec<String>,
    /// Opt-in to running pre-coding recon on straightforward first-attempt runs
    /// whose instructions are shorter than `min_first_attempt_instructions_chars`.
    /// Defaults to `false` so small first-attempt runs skip the extra 15-45s LLM turn
    /// while retries (`attempt > 1`) and larger tasks still get recon.
    #[serde(default)]
    pub run_on_small_first_attempt: bool,
    /// Minimum instruction character count required to run pre-coding recon on
    /// attempt 1 when `run_on_small_first_attempt` is `false`.
    #[serde(default = "default_recon_min_instructions_chars")]
    pub min_first_attempt_instructions_chars: usize,
}

impl Default for ReconRoutingPolicy {
    fn default() -> Self {
        Self {
            enabled: false,
            targets: Vec::new(),
            kinds: Vec::new(),
            run_on_small_first_attempt: false,
            min_first_attempt_instructions_chars: DEFAULT_RECON_MIN_INSTRUCTIONS_CHARS,
        }
    }
}

impl ReconRoutingPolicy {
    pub fn applies_to(&self, target_id: &str, task_kind: Option<&str>) -> bool {
        if !self.enabled {
            return false;
        }
        if !self.targets.is_empty() && !self.targets.iter().any(|t| t == target_id) {
            return false;
        }
        if !self.kinds.is_empty() {
            let Some(kind) = task_kind else {
                return false;
            };
            if !self.kinds.iter().any(|k| k == kind) {
                return false;
            }
        }
        true
    }

    /// Whether pre-coding recon should run for a specific attempt and instruction size.
    ///
    /// Small first-attempt tasks skip recon by default (`run_on_small_first_attempt = false`)
    /// to avoid 15-45s of extra LLM turn overhead on straightforward tasks; retries
    /// (`attempt > 1`) and large/complex tasks still run recon.
    pub fn applies_to_run(
        &self,
        target_id: &str,
        task_kind: Option<&str>,
        attempt: i64,
        instructions: &str,
    ) -> bool {
        if !self.applies_to(target_id, task_kind) {
            return false;
        }
        if self.run_on_small_first_attempt || attempt > 1 {
            return true;
        }
        instructions.trim().chars().count() >= self.min_first_attempt_instructions_chars
    }
}

/// Optional `[defaults]` table in v2 `agents.toml` policies.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct AgentPolicyDefaults {
    #[serde(default)]
    pub coder: Vec<String>,
    #[serde(default)]
    pub advisor: Vec<String>,
    #[serde(default)]
    pub recon: Vec<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "kebab-case")]
pub enum ReviewFallback {
    #[default]
    TwoFreshReviews,
    Mixed,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReviewFloor {
    pub targets: Vec<String>,
    #[serde(default)]
    pub second_opinion: bool,
    #[serde(default)]
    pub below_other_provider: ReviewFallback,
    /// Optional ordered list of preferred review providers for matching targets
    /// (for example `["kitchen-maple"]`). Honors family independence and falls
    /// back cleanly to `prefs.order` when none are enrolled or available.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub preferred_reviewers: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct PairingSettings {
    pub followup_days: u32,
    pub minimum_runs: u32,
}

impl Default for PairingSettings {
    fn default() -> Self {
        Self {
            followup_days: 14,
            minimum_runs: 20,
        }
    }
}

pub(crate) type ReviewAssignment = (AgentActor, ReviewIndependence);

/// Reviewed provider/model enrollment policy.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AgentPolicy {
    #[serde(default)]
    pub floors: Vec<ReviewFloor>,
    #[serde(default)]
    pub pairing: Option<PairingSettings>,
    #[serde(default)]
    pub use_builder_policy: bool,
    #[serde(default = "default_cooldown_hours")]
    pub cooldown_hours: u64,
    #[serde(default)]
    pub default_order: Vec<String>,
    #[serde(default)]
    pub defaults: Option<AgentPolicyDefaults>,
    #[serde(default)]
    pub enrolled: Vec<String>,
    #[serde(default)]
    pub providers: BTreeMap<String, ProviderSpec>,
    #[serde(default)]
    pub advisor_policy: Option<AdvisorRoutingPolicy>,
    #[serde(default)]
    pub recon_policy: Option<ReconRoutingPolicy>,
    #[serde(default)]
    pub review_fanout: Option<crate::review_fanout::ReviewFanoutPolicy>,
    /// Runtime target data sensitivity tier filter applied by `for_data_tier`.
    #[serde(skip)]
    pub(crate) active_data_tier: Option<order_up_core::config::DataTier>,
}

impl AgentPolicy {
    fn merge_builder_policy(local: Self, mut builder: Self) -> Self {
        if !local.floors.is_empty() {
            builder.floors = local.floors;
        }
        if local.pairing.is_some() {
            builder.pairing = local.pairing;
        }
        if !local.enrolled.is_empty() {
            builder.enrolled = local.enrolled;
        }
        if !local.default_order.is_empty() {
            builder.default_order = local.default_order;
        }
        if let Some(local_defs) = local.defaults {
            let merged = builder.defaults.get_or_insert_with(Default::default);
            if !local_defs.coder.is_empty() {
                merged.coder = local_defs.coder;
            }
            if !local_defs.advisor.is_empty() {
                merged.advisor = local_defs.advisor;
            }
            if !local_defs.recon.is_empty() {
                merged.recon = local_defs.recon;
            }
        }
        if local.advisor_policy.is_some() {
            builder.advisor_policy = local.advisor_policy;
        }
        if local.recon_policy.is_some() {
            builder.recon_policy = local.recon_policy;
        }
        if local.review_fanout.is_some() {
            builder.review_fanout = local.review_fanout;
        }
        builder
    }

    fn finalize_loaded(mut self) -> Option<Self> {
        if self.default_order.is_empty() {
            if let Some(ref defaults) = self.defaults {
                if !defaults.coder.is_empty() {
                    self.default_order = defaults.coder.clone();
                }
            }
        }
        if self.providers.is_empty() {
            return None;
        }
        Some(self)
    }

    pub fn load_from_path(path: &Path) -> Option<Self> {
        let raw = std::fs::read_to_string(path).ok()?;
        let mut policy: Self = toml::from_str(&raw).ok()?;
        if policy.use_builder_policy && policy.providers.is_empty() {
            let builder_raw = std::fs::read_to_string(BUILDER_AGENT_POLICY_PATH).ok()?;
            let builder: Self = toml::from_str(&builder_raw).ok()?;
            policy = Self::merge_builder_policy(policy, builder);
        }
        policy.finalize_loaded()
    }

    fn load_from_path_cached(path: &Path) -> Option<Arc<Self>> {
        if let Ok(meta) = std::fs::metadata(path) {
            let stamp = FileStamp::from_metadata(&meta);
            let builder_check = {
                let cache = agent_policy_cache()
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                if let Some(entry) = cache.get(path) {
                    if entry.primary_settled && entry.primary_stamp == stamp {
                        match &entry.builder_stamp {
                            None => return Some(Arc::clone(&entry.policy)),
                            Some((b_stamp, true)) => {
                                Some((b_stamp.clone(), Arc::clone(&entry.policy)))
                            }
                            Some((_, false)) => None,
                        }
                    } else {
                        None
                    }
                } else {
                    None
                }
            };
            if let Some((expected_builder_stamp, candidate)) = builder_check {
                if std::fs::metadata(BUILDER_AGENT_POLICY_PATH)
                    .ok()
                    .is_some_and(|m| FileStamp::from_metadata(&m) == expected_builder_stamp)
                {
                    return Some(candidate);
                }
            }
        }

        let invalidate = || {
            let mut cache = agent_policy_cache()
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            cache.remove(path);
        };

        let Ok((raw, primary_stamp, primary_settled, primary_stable)) = read_file_with_stamp(path)
        else {
            invalidate();
            return None;
        };
        let Ok(mut policy) = toml::from_str::<Self>(&raw) else {
            invalidate();
            return None;
        };
        let mut builder_stamp = None;
        let mut all_stable = primary_stable;
        if policy.use_builder_policy && policy.providers.is_empty() {
            let Ok((builder_raw, b_stamp, b_settled, b_stable)) =
                read_file_with_stamp(Path::new(BUILDER_AGENT_POLICY_PATH))
            else {
                invalidate();
                return None;
            };
            let Ok(builder) = toml::from_str::<Self>(&builder_raw) else {
                invalidate();
                return None;
            };
            policy = Self::merge_builder_policy(policy, builder);
            builder_stamp = Some((b_stamp, b_settled));
            all_stable &= b_stable;
        }
        let Some(finalized) = policy.finalize_loaded() else {
            invalidate();
            return None;
        };
        let arc = Arc::new(finalized);
        let mut cache = agent_policy_cache()
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if all_stable {
            cache.insert(
                path.to_path_buf(),
                CachedAgentPolicyEntry {
                    primary_stamp,
                    primary_settled,
                    builder_stamp,
                    policy: Arc::clone(&arc),
                },
            );
        } else {
            cache.remove(path);
        }
        Some(arc)
    }
}

fn default_cooldown_hours() -> u64 {
    1
}

impl Default for AgentPolicy {
    fn default() -> Self {
        let mut providers = BTreeMap::new();
        providers.insert(
            "codex".to_owned(),
            ProviderSpec {
                adapter: Some("codex".to_owned()),
                models: vec!["gpt-5.4".to_owned()],
                review_model: None,
                family: Some("openai".to_owned()),
                model_families: BTreeMap::new(),
                catalog: false,
                review: Some(true),
                ..Default::default()
            },
        );
        providers.insert(
            "claude".to_owned(),
            ProviderSpec {
                adapter: Some("claude".to_owned()),
                models: vec!["claude-sonnet-4-6".to_owned()],
                review_model: None,
                family: Some("anthropic".to_owned()),
                model_families: BTreeMap::new(),
                catalog: false,
                review: Some(true),
                ..Default::default()
            },
        );
        Self {
            floors: Vec::new(),
            pairing: None,
            use_builder_policy: false,
            cooldown_hours: default_cooldown_hours(),
            default_order: vec!["codex".to_owned(), "claude".to_owned()],
            defaults: None,
            enrolled: vec!["codex".to_owned(), "claude".to_owned()],
            providers,
            advisor_policy: None,
            recon_policy: None,
            review_fanout: None,
            active_data_tier: None,
        }
    }
}

/// Owner-configured provider ordering and pin preferences (`settings.key = 'agents'`).
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct AgentPreferences {
    #[serde(default)]
    pub revision: u64,
    #[serde(default)]
    pub coder: Option<String>,
    #[serde(default)]
    pub reviewer: Option<String>,
    #[serde(default)]
    pub advisor: Option<String>,
    #[serde(default)]
    pub recon: Option<String>,
    #[serde(default)]
    pub order: Vec<String>,
    #[serde(default)]
    pub disabled: Vec<String>,
    #[serde(default)]
    pub models: BTreeMap<String, String>,
    #[serde(default)]
    pub review_models: BTreeMap<String, String>,
    #[serde(flatten)]
    pub extra: BTreeMap<String, Value>,
}

/// Selected coding or review actor.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AgentActor {
    pub provider: String,
    pub model: String,
}

/// Independence tier achieved between coder and reviewer (`agents.py::reviewer`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum ReviewIndependence {
    OtherProvider,
    OtherModel,
    FreshSession,
}

impl ReviewIndependence {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::OtherProvider => "other-provider",
            Self::OtherModel => "other-model",
            Self::FreshSession => "fresh-session",
        }
    }
}

#[derive(Clone, Copy)]
enum ReviewModelMode<'a> {
    Prefs,
    OtherThanAuthor,
    ForceAuthor(&'a AgentActor),
}

impl AgentPolicy {
    /// Return a copy of this policy restricted to providers cleared for `required`
    /// (`spec.effective_max_data_tier().allows(required)`).
    pub fn for_data_tier(&self, required: order_up_core::config::DataTier) -> Self {
        let mut scoped = self.clone();
        scoped.active_data_tier = Some(required);
        scoped
    }

    pub fn allows_data_tier(&self, provider: &str) -> bool {
        let Some(required) = self.active_data_tier else {
            return true;
        };
        let Some(resolved) = self.resolve_provider_key(provider) else {
            return false;
        };
        let Some(spec) = self.providers.get(resolved) else {
            return false;
        };
        spec.effective_max_data_tier().allows(required)
    }

    pub(crate) fn is_enrolled(&self, provider: &str) -> bool {
        if !self.providers.contains_key(provider) || !self.allows_data_tier(provider) {
            return false;
        }
        self.enrolled.is_empty() || self.enrolled.iter().any(|name| name == provider)
    }

    pub fn enrolled_providers(&self) -> BTreeSet<String> {
        if self.enrolled.is_empty() {
            self.providers
                .keys()
                .filter(|name| self.allows_data_tier(name))
                .cloned()
                .collect()
        } else {
            self.enrolled
                .iter()
                .filter(|name| {
                    self.providers.contains_key(name.as_str()) && self.allows_data_tier(name)
                })
                .cloned()
                .collect()
        }
    }

    /// Canonical policy provider order: `default_order` entries first, then any remaining
    /// declared providers in deterministic key order.
    pub fn ordered_providers(&self) -> Vec<String> {
        let mut order = Vec::with_capacity(self.providers.len());
        let mut seen: BTreeSet<&str> = BTreeSet::new();
        for name in &self.default_order {
            if self.providers.contains_key(name.as_str()) && seen.insert(name.as_str()) {
                order.push(name.clone());
            }
        }
        for name in self.providers.keys() {
            if seen.insert(name.as_str()) {
                order.push(name.clone());
            }
        }
        order
    }

    pub(crate) fn resolve_provider_key(&self, name: &str) -> Option<&str> {
        if let Some((key, _)) = self.providers.get_key_value(name) {
            return Some(key.as_str());
        }
        if !name.starts_with(ISOLATED_PREFIX) {
            let isolated = format!("{ISOLATED_PREFIX}{name}");
            if let Some((key, _)) = self.providers.get_key_value(&isolated) {
                return Some(key.as_str());
            }
        } else if let Some(bare) = name.strip_prefix(ISOLATED_PREFIX) {
            if let Some((key, _)) = self.providers.get_key_value(bare) {
                return Some(key.as_str());
            }
        }
        None
    }

    /// Map a stored or client-supplied provider name onto the current policy's provider key,
    /// handling legacy bare names (`claude` -> `kitchen-claude`) and vice versa.
    pub fn resolve_provider_name(&self, name: &str) -> Option<String> {
        self.resolve_provider_key(name).map(str::to_owned)
    }

    /// Validate a model override choice for `provider`: either one of its pinned models, or
    /// any syntactically valid model ID when `catalog = true`.
    pub fn is_valid_model_choice(&self, provider: &str, model: &str) -> bool {
        if !is_valid_model_id(model) {
            return false;
        }
        let Some(spec) = self.providers.get(provider) else {
            return false;
        };
        spec.catalog || spec.models.iter().any(|m| m == model)
    }

    /// Project previously saved choices onto the current reviewed provider policy,
    /// migrating legacy bare names (`claude` -> `kitchen-claude`) and appending newly
    /// enrolled providers (`kitchen-antigravity`, `kitchen-openrouter`, `kitchen-gemini`, ...).
    pub fn effective_preferences(&self, stored: Option<&Value>) -> AgentPreferences {
        let raw: order_up_core::settings::StoredAgentPreferences = stored
            .and_then(|v| order_up_core::settings::StoredAgentPreferences::deserialize(v).ok())
            .unwrap_or_default();
        self.effective_preferences_typed(Some(&raw))
    }

    /// Project typed stored agent preferences onto the current reviewed provider policy.
    pub fn effective_preferences_typed(
        &self,
        stored: Option<&order_up_core::settings::StoredAgentPreferences>,
    ) -> AgentPreferences {
        let default_stored = order_up_core::settings::StoredAgentPreferences::default();
        let raw = stored.unwrap_or(&default_stored);

        let mut order = Vec::with_capacity(self.providers.len());
        let mut seen: BTreeSet<&str> = BTreeSet::new();
        for name in &raw.order {
            if let Some(mapped) = self.resolve_provider_key(name) {
                if seen.insert(mapped) {
                    order.push(mapped.to_owned());
                }
            }
        }
        for name in &self.default_order {
            if let Some((key, _)) = self.providers.get_key_value(name.as_str()) {
                if seen.insert(key.as_str()) {
                    order.push(key.clone());
                }
            }
        }
        for name in self.providers.keys() {
            if seen.insert(name.as_str()) {
                order.push(name.clone());
            }
        }

        let disabled_set: BTreeSet<&str> = raw
            .disabled
            .iter()
            .filter_map(|name| self.resolve_provider_key(name))
            .collect();
        let disabled: Vec<String> = order
            .iter()
            .filter(|name| disabled_set.contains(name.as_str()))
            .cloned()
            .collect();

        let mut models = BTreeMap::new();
        for (name, model) in &raw.models {
            if let Some(mapped) = self.resolve_provider_key(name) {
                if self.is_valid_model_choice(mapped, model) {
                    models.insert(mapped.to_owned(), model.clone());
                }
            }
        }

        let mut review_models = BTreeMap::new();
        for (name, model) in &raw.review_models {
            if let Some(mapped) = self.resolve_provider_key(name) {
                if self.is_valid_model_choice(mapped, model) {
                    review_models.insert(mapped.to_owned(), model.clone());
                }
            }
        }

        let normalize_role = |candidate: Option<&str>| -> Option<String> {
            let mapped = candidate.and_then(|name| self.resolve_provider_key(name))?;
            if self.is_enrolled(mapped) && !disabled_set.contains(mapped) {
                Some(mapped.to_owned())
            } else {
                None
            }
        };

        AgentPreferences {
            revision: raw.revision,
            coder: normalize_role(raw.coder.as_deref()),
            reviewer: normalize_role(raw.reviewer.as_deref()),
            advisor: normalize_role(raw.advisor.as_deref()),
            recon: normalize_role(raw.recon.as_deref()),
            order,
            disabled,
            models,
            review_models,
            extra: raw.extra.clone(),
        }
    }

    pub fn adapter_name<'a>(&'a self, provider: &'a str) -> &'a str {
        self.providers
            .get(provider)
            .and_then(|s| s.adapter.as_deref())
            .unwrap_or_else(|| provider.strip_prefix(ISOLATED_PREFIX).unwrap_or(provider))
    }

    pub fn model_family(&self, provider: &str) -> Option<&str> {
        self.providers
            .get(provider)
            .and_then(|s| s.family.as_deref())
    }

    /// Resolve the vendor model family for a specific `(provider, model)` pair, honoring
    /// fixed-vendor CLIs (`codex`/`claude`), per-model `model_families` overrides (such as
    /// Claude models served through `antigravity`), provider default `family`, and 3-part
    /// `<route>/<vendor>/<model>` catalog slugs.
    pub fn model_family_for(&self, provider: &str, model: &str) -> Option<String> {
        if let Some(spec) = self.providers.get(provider) {
            match self.adapter_name(provider) {
                "codex" => return Some("openai".to_owned()),
                "claude" => return Some("anthropic".to_owned()),
                "grok" => return Some("x-ai".to_owned()),
                _ => {}
            }
            if let Some(fam) = spec.model_families.get(model) {
                return Some(fam.clone());
            }
            if spec.models.iter().any(|m| m == model) {
                return spec.family.clone();
            }
            if spec.catalog {
                if self.adapter_name(provider) == "antigravity" && !model.contains('/') {
                    // Orchestrator IDs can combine models from different vendors.
                    if model
                        .strip_prefix("gemini-")
                        .is_some_and(|version| version.starts_with(|c: char| c.is_ascii_digit()))
                    {
                        return Some("google".to_owned());
                    }
                    if model.starts_with("claude-") {
                        return Some("anthropic".to_owned());
                    }
                    return None;
                }
                return slug_vendor(model).map(ToOwned::to_owned).or_else(|| {
                    model
                        .contains('/')
                        .then(|| order_up_core::autonomy::infer_catalog_leaf_family(model))
                        .flatten()
                        .map(ToOwned::to_owned)
                });
            }
            return None;
        }
        match provider.strip_prefix(ISOLATED_PREFIX).unwrap_or(provider) {
            "codex" => Some("openai".to_owned()),
            "claude" => Some("anthropic".to_owned()),
            "grok" => Some("x-ai".to_owned()),
            _ => None,
        }
    }

    fn same_model_parts(
        &self,
        provider: &str,
        model: &str,
        author: &AgentActor,
        recorded: Option<&str>,
    ) -> bool {
        if model_identity(model) != model_identity(&author.model) {
            return false;
        }
        let actor_fam = self
            .model_family_for(provider, model)
            .and_then(|f| normalize_family(&f));
        let author_fam = match recorded {
            Some(r) => normalize_family(r),
            None => self
                .model_family_for(&author.provider, &author.model)
                .and_then(|f| normalize_family(&f)),
        };
        match (actor_fam.as_deref(), author_fam.as_deref()) {
            (Some(a), Some(b)) => a == b,
            _ => true,
        }
    }

    fn same_model(&self, actor: &AgentActor, author: &AgentActor, recorded: Option<&str>) -> bool {
        self.same_model_parts(&actor.provider, &actor.model, author, recorded)
    }

    /// Return the Paseo mode for a role. An empty string selects a modeless
    /// provider. The Buzz ACP bridge delegates execution to its remote worker.
    ///
    /// Built-in Paseo `antigravity` plugin coders use its synthetic unattended
    /// `full-access` mode (which maps to native `default` + auto-accept).
    /// Isolated `kitchen-*` Antigravity cooks register via `extends = "acp"`
    /// with `options.auto_accept = true` and managed settings, so they expose
    /// only `agy acp`'s native modes (`default`, `accept-edits`, `auto`, `plan`)
    /// and use `"default"` directly.
    pub fn mode_for_role(&self, provider: &str, role: &str) -> Result<&'static str> {
        let required = match role {
            "implement" => AgentRole::Coder,
            "review" | "second-review" | "tie-breaker" => AgentRole::Reviewer,
            "advisor" => AgentRole::Advisor,
            "recon" => AgentRole::Recon,
            _ => bail!("Invalid agent role: {role}"),
        };
        let resolved = self.resolve_provider_key(provider).unwrap_or(provider);
        if let Some(required_tier) = self.active_data_tier {
            if !self.allows_data_tier(resolved) {
                bail!("Provider {provider} is not cleared for target data tier `{required_tier}`");
            }
        }
        if self
            .providers
            .get(resolved)
            .is_some_and(|spec| !spec.allows(required))
        {
            bail!("Provider {provider} is not enabled for role {role}");
        }
        let adapter = self.adapter_name(resolved);
        if required == AgentRole::Coder {
            Ok(match adapter {
                // Grok Build ACP (`grok agent stdio`) exposes `models` and `configOptions`
                // without ACP `modes`; isolated cooks run with `--always-approve`.
                "paseo-buzz" | "grok" => "",
                "claude" => "bypassPermissions",
                "codex" => "workspace-write",
                "opencode" => "build",
                "antigravity" => {
                    if provider.starts_with(ISOLATED_PREFIX) {
                        "default"
                    } else {
                        "full-access"
                    }
                }
                "gemini" => "yolo",
                _ => "workspace-write",
            })
        } else {
            Ok(match adapter {
                "paseo-buzz" | "grok" => "",
                "claude" => "plan",
                "codex" => "read-only",
                "opencode" => "plan",
                "antigravity" => "plan",
                "gemini" => "plan",
                _ => "read-only",
            })
        }
    }

    /// Prefer an idle runner when the chosen coder's own runner is busy. A
    /// claimed Claude runner no longer forces other vendors: other accounts may
    /// be free, so final admission stays with the manager. `_claude_active` is
    /// retained for caller compatibility.
    pub(crate) fn prefer_idle_coder(
        &self,
        actor: AgentActor,
        prefs: &AgentPreferences,
        available: &BTreeSet<String>,
        cooldowns: &BTreeSet<String>,
        busy: &[String],
        _claude_active: bool,
    ) -> AgentActor {
        if prefs.coder.is_some() || !busy.contains(&actor.provider) {
            return actor;
        }
        let eligible = available
            .iter()
            .filter(|p| self.adapter_name(p) == "paseo-buzz")
            .filter(|p| !busy.contains(p))
            .cloned()
            .collect();
        self.select_coder(prefs, &eligible, cooldowns)
            .unwrap_or(actor)
    }

    /// The policy-ordered pool before the hosted runner occupancy preference.
    pub(crate) fn eligible_coders<'a>(
        &'a self,
        prefs: &'a AgentPreferences,
        available: &'a BTreeSet<String>,
        cooldowns: &'a BTreeSet<String>,
    ) -> impl Iterator<Item = AgentActor> + 'a {
        let disabled: BTreeSet<&str> = prefs.disabled.iter().map(String::as_str).collect();
        let candidates = prefs
            .coder
            .as_ref()
            .map_or(prefs.order.as_slice(), std::slice::from_ref);
        candidates.iter().filter_map(move |provider| {
            if !self.is_enrolled(provider)
                || !self.providers[provider].allows(AgentRole::Coder)
                || disabled.contains(provider.as_str())
                || cooldowns.contains(provider)
                || !available.contains(provider)
            {
                return None;
            }
            self.preferred_model(provider, prefs)
                .map(|model| AgentActor {
                    provider: provider.clone(),
                    model,
                })
        })
    }

    /// Select the highest-priority available coder not in cooldown or disabled.
    pub fn select_coder(
        &self,
        prefs: &AgentPreferences,
        available_providers: &BTreeSet<String>,
        cooldowns: &BTreeSet<String>,
    ) -> Result<AgentActor> {
        if let Some(actor) = self
            .eligible_coders(prefs, available_providers, cooldowns)
            .next()
        {
            return Ok(actor);
        }
        if let Some(pin) = &prefs.coder {
            bail!("Pinned coding provider {pin} is unavailable or ineligible for implementation");
        }
        bail!("No eligible coding provider is available for implementation")
    }

    /// Select an independent reviewer preferring `other-provider` (different model
    /// family) > `other-model` > `fresh-session`, honoring an explicit `prefs.reviewer` pin.
    pub fn select_reviewer(
        &self,
        prefs: &AgentPreferences,
        available_providers: &BTreeSet<String>,
        cooldowns: &BTreeSet<String>,
        author: &AgentActor,
        author_family: Option<&str>,
    ) -> Result<(AgentActor, ReviewIndependence)> {
        self.select_reviewer_inner(
            prefs,
            prefs.reviewer.as_deref(),
            ReviewModelMode::Prefs,
            available_providers,
            cooldowns,
            author,
            author_family,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn select_reviewer_inner(
        &self,
        prefs: &AgentPreferences,
        reviewer_pin: Option<&str>,
        model_mode: ReviewModelMode<'_>,
        available_providers: &BTreeSet<String>,
        cooldowns: &BTreeSet<String>,
        author: &AgentActor,
        author_family: Option<&str>,
    ) -> Result<(AgentActor, ReviewIndependence)> {
        let disabled: BTreeSet<&str> = prefs.disabled.iter().map(String::as_str).collect();
        let written_by_norm = match author_family {
            Some(fam) => normalize_family(fam),
            None => self
                .model_family_for(&author.provider, &author.model)
                .and_then(|f| normalize_family(&f)),
        };
        let written_by_for_same_model = match author_family {
            Some(fam) => Some(fam),
            None => written_by_norm.as_deref(),
        };

        let candidate_providers: Vec<&str> = match reviewer_pin {
            Some(pin) => vec![pin],
            None => prefs.order.iter().map(String::as_str).collect(),
        };

        let mut candidates = Vec::new();
        for provider in candidate_providers {
            if !self.is_enrolled(provider)
                || disabled.contains(provider)
                || cooldowns.contains(provider)
                || !available_providers.contains(provider)
            {
                continue;
            }
            if !self.providers[provider].allows(AgentRole::Reviewer) {
                continue;
            }
            let model = match model_mode {
                ReviewModelMode::Prefs => self.preferred_review_model(provider, prefs),
                ReviewModelMode::OtherThanAuthor => {
                    let spec = &self.providers[provider];
                    spec.models
                        .iter()
                        .find(|m| !self.same_model_parts(provider, m, author, author_family))
                        .cloned()
                        .or_else(|| self.preferred_review_model_without_override(provider, prefs))
                }
                ReviewModelMode::ForceAuthor(forced) => {
                    let spec = &self.providers[provider];
                    if provider == forced.provider
                        && (spec.models.contains(&forced.model) || spec.catalog)
                    {
                        Some(forced.model.clone())
                    } else {
                        self.preferred_review_model_without_override(provider, prefs)
                    }
                }
            };
            if let Some(model) = model {
                candidates.push(AgentActor {
                    provider: provider.to_owned(),
                    model,
                });
            }
        }

        if let Some(ref written_fam) = written_by_norm {
            for actor in &candidates {
                if let Some(fam) = self
                    .model_family_for(&actor.provider, &actor.model)
                    .and_then(|f| normalize_family(&f))
                {
                    if fam != *written_fam {
                        return Ok((actor.clone(), ReviewIndependence::OtherProvider));
                    }
                }
            }
        }
        for actor in &candidates {
            if !self.same_model(actor, author, written_by_for_same_model) {
                return Ok((actor.clone(), ReviewIndependence::OtherModel));
            }
        }
        if let Some(first) = candidates.into_iter().next() {
            return Ok((first, ReviewIndependence::FreshSession));
        }
        Err(anyhow!(
            "No reviewed provider is available for independent review"
        ))
    }

    /// Build a copy of `prefs` with `preferred` providers hoisted to the front
    /// of `order` (preserving deduplicated fallback order).
    fn prefs_with_preferred_order(
        prefs: &AgentPreferences,
        preferred: &[String],
    ) -> AgentPreferences {
        let mut order = Vec::with_capacity(preferred.len() + prefs.order.len());
        for provider in preferred.iter().chain(prefs.order.iter()) {
            if !order.contains(provider) {
                order.push(provider.clone());
            }
        }
        let mut next = prefs.clone();
        next.order = order;
        next
    }

    /// Select a domain specialist reviewer from `preferred` providers (for
    /// example `[review_fanout.lens_providers] security = ["kitchen-maple"]`),
    /// preferring an enrolled, review-eligible, available, non-cooldown
    /// provider from a different model family than `author`.
    ///
    /// Cross-family independence outranks both specialist provider preference
    /// and any `specialist_model_override`:
    /// - When `specialist_model_override` is set, it applies on `fallback.provider`
    ///   ahead of default models only if it preserves cross-family independence
    ///   (or when no cross-family candidate or fallback exists).
    /// - If no preferred candidate can supply a family distinct from `author`
    ///   (checking each preferred provider's default review model first, then
    ///   its other declared models), a cross-family `fallback` reviewer is
    ///   preserved instead of downgrading to a same-family or self-reviewing
    ///   specialist.
    #[allow(clippy::too_many_arguments)]
    pub fn select_specialist_reviewer(
        &self,
        preferred: &[String],
        prefs: &AgentPreferences,
        available_providers: &BTreeSet<String>,
        cooldowns: &BTreeSet<String>,
        author: &AgentActor,
        author_family: Option<&str>,
        fallback: &AgentActor,
        specialist_model_override: Option<&str>,
    ) -> AgentActor {
        let disabled: BTreeSet<&str> = prefs.disabled.iter().map(String::as_str).collect();
        let written_by_norm = match author_family {
            Some(fam) => normalize_family(fam),
            None => self
                .model_family_for(&author.provider, &author.model)
                .and_then(|f| normalize_family(&f)),
        };
        let written_by_for_same_model = match author_family {
            Some(fam) => Some(fam),
            None => written_by_norm.as_deref(),
        };
        let model_override = specialist_model_override
            .map(str::trim)
            .filter(|s| !s.is_empty());
        let actor_family = |actor: &AgentActor| -> Option<String> {
            self.model_family_for(&actor.provider, &actor.model)
                .and_then(|f| normalize_family(&f))
        };
        let is_cross_family = |actor: &AgentActor| -> bool {
            written_by_norm.as_ref().is_some_and(|written_fam| {
                actor_family(actor).is_some_and(|fam| fam != *written_fam)
            })
        };
        // Evaluate `specialist_model_override` on `fallback.provider` under the
        // same independence rules so it applies both when `preferred` is empty
        // and when all preferred providers are unavailable/exhausted.
        let effective_fallback = if let Some(m) = model_override {
            let overridden = AgentActor {
                provider: fallback.provider.clone(),
                model: m.to_owned(),
            };
            if is_cross_family(&overridden)
                || (!is_cross_family(fallback)
                    && (!self.same_model(&overridden, author, written_by_for_same_model)
                        || self.same_model(fallback, author, written_by_for_same_model)))
            {
                overridden
            } else {
                fallback.clone()
            }
        } else {
            fallback.clone()
        };

        if preferred.is_empty() {
            return effective_fallback;
        }

        let mut candidates: Vec<AgentActor> = Vec::new();
        let push_unique = |list: &mut Vec<AgentActor>, actor: AgentActor| {
            if !list.contains(&actor) {
                list.push(actor);
            }
        };
        for provider in preferred {
            if !self.is_enrolled(provider)
                || disabled.contains(provider.as_str())
                || cooldowns.contains(provider)
                || !available_providers.contains(provider)
            {
                continue;
            }
            let spec = &self.providers[provider];
            if !spec.allows(AgentRole::Reviewer) {
                continue;
            }
            if provider == &fallback.provider {
                if let Some(m) = model_override {
                    push_unique(
                        &mut candidates,
                        AgentActor {
                            provider: provider.clone(),
                            model: m.to_owned(),
                        },
                    );
                }
            }
            if let Some(model) = self.preferred_review_model(provider, prefs) {
                push_unique(
                    &mut candidates,
                    AgentActor {
                        provider: provider.clone(),
                        model,
                    },
                );
            }
            for model in &spec.models {
                push_unique(
                    &mut candidates,
                    AgentActor {
                        provider: provider.clone(),
                        model: model.clone(),
                    },
                );
            }
        }

        if written_by_norm.is_some() {
            for actor in &candidates {
                if is_cross_family(actor) {
                    return actor.clone();
                }
            }
            // No preferred candidate offers cross-family independence; keep
            // `effective_fallback` whenever it provides a distinct model family.
            if is_cross_family(&effective_fallback) {
                return effective_fallback;
            }
        }
        for actor in &candidates {
            if !self.same_model(actor, author, written_by_for_same_model) {
                return actor.clone();
            }
        }
        if !self.same_model(&effective_fallback, author, written_by_for_same_model) {
            return effective_fallback;
        }
        candidates.into_iter().next().unwrap_or(effective_fallback)
    }

    /// Keep the primary assignment and its pin. When matching target floors
    /// declare `preferred_reviewers` and no explicit `prefs.reviewer` pin is
    /// active, hoist those providers to the front of candidate order while
    /// preserving cross-family independence and fallback. Resolve the first
    /// applicable `second_opinion` floor separately so a preference-only floor
    /// (`second_opinion = false`) never shadows a later matching floor that
    /// requires a second review. A mixed floor pairs the primary with the
    /// author's model when eligible, or another enrolled model if the primary
    /// already uses the author's model.
    pub(crate) fn review_plan(
        &self,
        target: &str,
        prefs: &AgentPreferences,
        available: &BTreeSet<String>,
        cooldowns: &BTreeSet<String>,
        author: &AgentActor,
        family: Option<&str>,
    ) -> Result<(ReviewAssignment, Option<ReviewAssignment>)> {
        let matching_floors: Vec<&ReviewFloor> = self
            .floors
            .iter()
            .filter(|f| f.targets.iter().any(|t| t == target))
            .collect();
        let mut preferred_reviewers: Vec<String> = Vec::new();
        for f in &matching_floors {
            for provider in &f.preferred_reviewers {
                if !preferred_reviewers.iter().any(|p| p == provider) {
                    preferred_reviewers.push(provider.clone());
                }
            }
        }
        let primary_prefs = (prefs.reviewer.is_none() && !preferred_reviewers.is_empty())
            .then(|| Self::prefs_with_preferred_order(prefs, &preferred_reviewers));
        let effective_prefs = primary_prefs.as_ref().unwrap_or(prefs);
        let primary =
            self.select_reviewer(effective_prefs, available, cooldowns, author, family)?;
        let Some(floor) = matching_floors.into_iter().find(|f| f.second_opinion) else {
            return Ok((primary, None));
        };
        if floor.below_other_provider == ReviewFallback::TwoFreshReviews {
            let second = (primary.1 != ReviewIndependence::OtherProvider).then(|| primary.clone());
            return Ok((primary, second));
        }
        let (alt_pin, alt_mode) = if primary.1 == ReviewIndependence::FreshSession {
            // Explicit primary pins still apply. Try other enrolled providers,
            // then another model on the same subscription.
            (None, ReviewModelMode::OtherThanAuthor)
        } else {
            (
                Some(author.provider.as_str()),
                ReviewModelMode::ForceAuthor(author),
            )
        };
        let second = self
            .select_reviewer_inner(
                effective_prefs,
                alt_pin,
                alt_mode,
                available,
                cooldowns,
                author,
                family,
            )
            .ok()
            .filter(|candidate| {
                (candidate.1 == ReviewIndependence::FreshSession)
                    != (primary.1 == ReviewIndependence::FreshSession)
            })
            .unwrap_or_else(|| primary.clone());
        Ok((primary, Some(second)))
    }

    /// Return the validated bound agent identity (64-hex Nostr pubkey) for a
    /// Buzz-routed provider, or `None` for non-Buzz or unverified providers.
    pub(crate) fn bound_agent_id(&self, provider: &str) -> Option<&str> {
        self.providers
            .get(provider)
            .and_then(|spec| spec.bound_agent_id.as_deref())
    }

    /// Returns `true` when `candidate` cannot be guaranteed to execute on an
    /// independent agent distinct from `other`.
    ///
    /// Checks BOTH the persisted historical `other.bound_agent_id` AND the
    /// current policy binding for `other.provider`:
    /// - Same provider name is always excluded for Buzz transports.
    /// - A Buzz candidate without a validated 64-hex pubkey fails closed.
    /// - If `other` carries a persisted historical pubkey matching `candidate`,
    ///   it is excluded even if `other.provider` was removed or rebound.
    /// - If `other.provider` is currently a Buzz provider, it must have a
    ///   validated pubkey distinct from `candidate` (failing closed if missing).
    /// - If `other.provider` is absent from the current policy AND `other` has
    ///   no persisted historical binding, fail closed because historical
    ///   independence from a removed Buzz provider cannot be established.
    fn same_or_unverified_buzz_agent(
        &self,
        candidate: &AgentActor,
        other: &RecordedParticipant,
    ) -> bool {
        let cand_spec = self.providers.get(&candidate.provider);
        let cand_adapter = cand_spec.and_then(|s| s.adapter.as_deref());
        let cand_is_buzz = matches!(cand_adapter, Some("buzz" | "paseo-buzz"));
        if !cand_is_buzz {
            return false;
        }
        if candidate.provider == other.provider {
            return true;
        }
        let Some(cand_bound) = cand_spec.and_then(|s| s.bound_agent_id.as_deref()) else {
            return true;
        };
        if let Some(hist_bound) = other.bound_agent_id.as_deref() {
            let Some(norm_hist) = normalize_buzz_pubkey(hist_bound) else {
                return true;
            };
            if norm_hist == cand_bound {
                return true;
            }
        }
        match self.providers.get(&other.provider) {
            Some(other_spec) => {
                if matches!(other_spec.adapter.as_deref(), Some("buzz" | "paseo-buzz")) {
                    // Require persisted historical binding evidence for every
                    // Buzz participant: if `other` lacks `bound_agent_id`, a
                    // provider rebound from key A to key B could otherwise let
                    // key A adjudicate its own finding under a new provider name.
                    if other.bound_agent_id.is_none() {
                        return true;
                    }
                    let Some(cur_bound) = other_spec.bound_agent_id.as_deref() else {
                        return true;
                    };
                    if cur_bound == cand_bound {
                        return true;
                    }
                }
                false
            }
            // Originating provider was removed from the current policy: allow
            // only if a validated historical binding proved it used a distinct
            // pubkey; otherwise fail closed.
            None => other.bound_agent_id.is_none(),
        }
    }

    /// Select an independent neutral tie-breaker reviewer to adjudicate a
    /// deadlock between `author` (current coder), any `prior_coders` (historical
    /// coders from earlier attempts/originating receipts), and every participating
    /// reviewer in `prior_reviewers` (current primary, optional second-opinion,
    /// specialists, and the original reviewers that raised the disputed finding).
    ///
    /// Preference order (never returning a model or Buzz agent identical to
    /// `author`, any actor in `prior_coders`, or any actor in `prior_reviewers`):
    /// 1. `ThirdPartyFamily`: model family differs from all coders and all prior reviewers.
    /// 2. `OtherModelDifferentFamilyFromCoder`: family differs from all coders; model differs from all prior reviewers.
    /// 3. `OtherModel`: distinct model from all coders and all prior reviewers.
    ///
    /// Returns `None` when no independent candidate is available (caller fails closed).
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn select_tie_breaker(
        &self,
        prefs: &AgentPreferences,
        available_providers: &BTreeSet<String>,
        cooldowns: &BTreeSet<String>,
        author: &RecordedParticipant,
        author_family: Option<&str>,
        prior_coders: &[RecordedParticipant],
        prior_reviewers: &[RecordedParticipant],
    ) -> Option<(
        AgentActor,
        order_up_core::review_disputes::TieBreakerIndependence,
    )> {
        use order_up_core::review_disputes::TieBreakerIndependence;

        let disabled: BTreeSet<&str> = prefs.disabled.iter().map(String::as_str).collect();
        let author_actor = author.as_actor();
        let participant_families = |p: &RecordedParticipant,
                                    override_fam: Option<&str>|
         -> (Option<String>, Option<String>, bool) {
            let current_fam = self
                .model_family_for(&p.provider, &p.model)
                .and_then(|f| normalize_family(&f));
            match override_fam.or(p.family.as_deref()) {
                Some(raw) => {
                    let norm = normalize_family(raw);
                    let explicitly_blank = norm.is_none();
                    (norm, current_fam, explicitly_blank)
                }
                None => (current_fam.clone(), current_fam, false),
            }
        };
        let author_fams = participant_families(author, author_family);
        let prior_coder_actors: Vec<AgentActor> = prior_coders
            .iter()
            .map(RecordedParticipant::as_actor)
            .collect();
        let prior_coder_fams: Vec<(Option<String>, Option<String>, bool)> = prior_coders
            .iter()
            .map(|c| participant_families(c, None))
            .collect();
        let reviewer_actors: Vec<AgentActor> = prior_reviewers
            .iter()
            .map(RecordedParticipant::as_actor)
            .collect();
        let reviewer_fams: Vec<(Option<String>, Option<String>, bool)> = prior_reviewers
            .iter()
            .map(|r| participant_families(r, None))
            .collect();

        let matches_participant =
            |actor: &AgentActor,
             other: &RecordedParticipant,
             other_actor: &AgentActor,
             fams: &(Option<String>, Option<String>, bool)| {
                (actor.provider == other.provider
                    && model_identity(&actor.model) == model_identity(&other.model))
                    || (fams.2 && model_identity(&actor.model) == model_identity(&other.model))
                    || self.same_model(actor, other_actor, fams.0.as_deref())
                    || (fams.1 != fams.0 && self.same_model(actor, other_actor, fams.1.as_deref()))
                    || self.same_or_unverified_buzz_agent(actor, other)
            };

        let mut candidates: Vec<AgentActor> = Vec::new();
        for provider in &prefs.order {
            if !self.is_enrolled(provider)
                || disabled.contains(provider.as_str())
                || cooldowns.contains(provider.as_str())
                || !available_providers.contains(provider.as_str())
            {
                continue;
            }
            let spec = &self.providers[provider];
            if !spec.allows(AgentRole::Reviewer) {
                continue;
            }
            let mut models: Vec<String> = Vec::new();
            if let Some(pref) = self.preferred_review_model(provider, prefs) {
                models.push(pref);
            }
            for model in &spec.models {
                if !models.iter().any(|m| m == model) {
                    models.push(model.clone());
                }
            }
            for model in models {
                let actor = AgentActor {
                    provider: provider.clone(),
                    model,
                };
                if matches_participant(&actor, author, &author_actor, &author_fams)
                    || prior_coders
                        .iter()
                        .zip(prior_coder_actors.iter().zip(&prior_coder_fams))
                        .any(|(coder, (coder_actor, fams))| {
                            matches_participant(&actor, coder, coder_actor, fams)
                        })
                    || prior_reviewers
                        .iter()
                        .zip(reviewer_actors.iter().zip(&reviewer_fams))
                        .any(|(rev, (rev_actor, fams))| {
                            matches_participant(&actor, rev, rev_actor, fams)
                        })
                {
                    continue;
                }
                candidates.push(actor);
            }
        }

        let differs_pair = |fam: &str, pair: &(Option<String>, Option<String>, bool)| {
            !pair.2
                && pair.0.as_deref().is_some_and(|h| h != fam)
                && pair.1.as_deref().is_none_or(|c| c != fam)
        };
        let differs_all_authors = |fam: &str| {
            differs_pair(fam, &author_fams)
                && prior_coder_fams.iter().all(|pair| differs_pair(fam, pair))
        };

        // Tier 1: True third-party model family (differs from all coders AND all prior reviewers).
        for actor in &candidates {
            if let Some(fam) = self
                .model_family_for(&actor.provider, &actor.model)
                .and_then(|f| normalize_family(&f))
            {
                let differs_all_reviewers =
                    reviewer_fams.iter().all(|pair| differs_pair(&fam, pair));
                if differs_all_authors(&fam) && differs_all_reviewers {
                    return Some((actor.clone(), TieBreakerIndependence::ThirdPartyFamily));
                }
            }
        }

        // Tier 2: Different family from all coders, distinct model from prior reviewers.
        for actor in &candidates {
            if self
                .model_family_for(&actor.provider, &actor.model)
                .and_then(|f| normalize_family(&f))
                .as_deref()
                .is_some_and(differs_all_authors)
            {
                return Some((
                    actor.clone(),
                    TieBreakerIndependence::OtherModelDifferentFamilyFromCoder,
                ));
            }
        }

        // Tier 3: Any remaining distinct model (different from all coders and all prior reviewers).
        candidates
            .into_iter()
            .next()
            .map(|actor| (actor, TieBreakerIndependence::OtherModel))
    }

    pub fn preferred_model(&self, provider: &str, prefs: &AgentPreferences) -> Option<String> {
        let spec = self.providers.get(provider)?;
        if let Some(chosen) = prefs.models.get(provider) {
            if spec.models.contains(chosen) || spec.catalog {
                return Some(chosen.clone());
            }
        }
        spec.models.first().cloned()
    }

    fn preferred_review_model_without_override(
        &self,
        provider: &str,
        prefs: &AgentPreferences,
    ) -> Option<String> {
        let spec = self.providers.get(provider)?;
        if let Some(chosen) = prefs.models.get(provider) {
            if spec.models.contains(chosen) || spec.catalog {
                return Some(chosen.clone());
            }
        }
        if let Some(review_model) = spec
            .review_model
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            if spec.models.iter().any(|m| m == review_model) || spec.catalog {
                return Some(review_model.to_owned());
            }
        }
        spec.models.first().cloned()
    }

    pub fn preferred_review_model(
        &self,
        provider: &str,
        prefs: &AgentPreferences,
    ) -> Option<String> {
        let spec = self.providers.get(provider)?;
        if let Some(chosen) = prefs.review_models.get(provider) {
            if spec.models.contains(chosen) || spec.catalog {
                return Some(chosen.clone());
            }
        }
        self.preferred_review_model_without_override(provider, prefs)
    }

    /// Resolve opt-in advisor routing policy for `(target_id, task_kind)`.
    pub fn advisor_policy_for(
        &self,
        target_id: &str,
        task_kind: Option<&str>,
    ) -> Option<AdvisorRoutingPolicy> {
        let policy = self.advisor_policy.as_ref()?;
        policy
            .applies_to(target_id, task_kind)
            .then(|| policy.clone())
    }

    /// Whether optional pre-coding fast reconnaissance is enabled for `(target_id, task_kind)`.
    pub fn recon_enabled_for(&self, target_id: &str, task_kind: Option<&str>) -> bool {
        self.recon_policy
            .as_ref()
            .is_some_and(|p| p.applies_to(target_id, task_kind))
    }

    /// Whether optional pre-coding fast reconnaissance should execute for a specific run
    /// (gating out small first-attempt runs unless `run_on_small_first_attempt` is set).
    pub fn recon_enabled_for_run(
        &self,
        target_id: &str,
        task_kind: Option<&str>,
        attempt: i64,
        instructions: &str,
    ) -> bool {
        self.recon_policy
            .as_ref()
            .is_some_and(|p| p.applies_to_run(target_id, task_kind, attempt, instructions))
    }

    /// Preferred model for the `advisor` role on `provider`:
    /// explicit `advisor_model` > `review_model` > owner model override > first enrolled model.
    pub fn preferred_advisor_model(
        &self,
        provider: &str,
        prefs: &AgentPreferences,
    ) -> Option<String> {
        let spec = self.providers.get(provider)?;
        if let Some(advisor_model) = spec
            .advisor_model
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            if spec.models.iter().any(|m| m == advisor_model) || spec.catalog {
                return Some(advisor_model.to_owned());
            }
        }
        self.preferred_review_model(provider, prefs)
    }

    /// Preferred fast model for the `recon` role on `provider`:
    /// explicit `recon_model` > last enrolled model > first enrolled model.
    pub fn preferred_recon_model(
        &self,
        provider: &str,
        prefs: &AgentPreferences,
    ) -> Option<String> {
        let spec = self.providers.get(provider)?;
        if let Some(recon_model) = spec
            .recon_model
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            if spec.models.iter().any(|m| m == recon_model) || spec.catalog {
                return Some(recon_model.to_owned());
            }
        }
        if let Some(chosen) = prefs.models.get(provider) {
            if spec.models.contains(chosen) || spec.catalog {
                return Some(chosen.clone());
            }
        }
        spec.models.last().or_else(|| spec.models.first()).cloned()
    }

    /// Select an on-call advisor honoring provider cooldowns, `advisor` eligibility,
    /// `defaults.advisor` / `prefs.advisor` ordering, and cross-family independence.
    ///
    /// When `require_other_family` is `true`, fails closed unless both coder and advisor
    /// have resolved model families that strictly differ.
    pub fn select_advisor(
        &self,
        prefs: &AgentPreferences,
        available_providers: &BTreeSet<String>,
        cooldowns: &BTreeSet<String>,
        author: &AgentActor,
        author_family: Option<&str>,
        require_other_family: bool,
    ) -> Result<(AgentActor, ReviewIndependence)> {
        let disabled: BTreeSet<&str> = prefs.disabled.iter().map(String::as_str).collect();
        let written_by_norm = match author_family {
            Some(fam) => normalize_family(fam),
            None => self
                .model_family_for(&author.provider, &author.model)
                .and_then(|f| normalize_family(&f)),
        };
        let written_by_for_same_model = match author_family {
            Some(fam) => Some(fam),
            None => written_by_norm.as_deref(),
        };

        let candidate_providers: Vec<&str> = if let Some(pin) = prefs.advisor.as_deref() {
            vec![pin]
        } else {
            let mut ordered = Vec::new();
            let mut seen: BTreeSet<&str> = BTreeSet::new();
            if let Some(ref defs) = self.defaults {
                for p in &defs.advisor {
                    if let Some(mapped) = self.resolve_provider_key(p) {
                        if seen.insert(mapped) {
                            ordered.push(mapped);
                        }
                    }
                }
            }
            for p in &prefs.order {
                if seen.insert(p.as_str()) {
                    ordered.push(p.as_str());
                }
            }
            ordered
        };

        let mut candidates = Vec::new();
        for provider in candidate_providers {
            if !self.is_enrolled(provider)
                || disabled.contains(provider)
                || cooldowns.contains(provider)
                || !available_providers.contains(provider)
            {
                continue;
            }
            if !self.providers[provider].allows(AgentRole::Advisor) {
                continue;
            }
            if let Some(model) = self.preferred_advisor_model(provider, prefs) {
                candidates.push(AgentActor {
                    provider: provider.to_owned(),
                    model,
                });
            }
        }

        if let Some(ref written_fam) = written_by_norm {
            for actor in &candidates {
                if let Some(fam) = self
                    .model_family_for(&actor.provider, &actor.model)
                    .and_then(|f| normalize_family(&f))
                {
                    if fam != *written_fam {
                        return Ok((actor.clone(), ReviewIndependence::OtherProvider));
                    }
                }
            }
        }
        if require_other_family {
            bail!(
                "No cross-family advisor provider is available (coder={}/{}, family={})",
                author.provider,
                author.model,
                written_by_norm.as_deref().unwrap_or("unknown")
            );
        }
        for actor in &candidates {
            if !self.same_model(actor, author, written_by_for_same_model) {
                return Ok((actor.clone(), ReviewIndependence::OtherModel));
            }
        }
        if let Some(first) = candidates.into_iter().next() {
            return Ok((first, ReviewIndependence::FreshSession));
        }
        Err(anyhow!(
            "No reviewed provider is available for advisor role"
        ))
    }

    /// Select a fast read-only reconnaissance actor honoring `prefs.recon`, `defaults.recon`,
    /// provider cooldowns, and `ProviderSpec.recon` / `recon_model`.
    pub fn select_recon(
        &self,
        prefs: &AgentPreferences,
        available_providers: &BTreeSet<String>,
        cooldowns: &BTreeSet<String>,
    ) -> Result<AgentActor> {
        let disabled: BTreeSet<&str> = prefs.disabled.iter().map(String::as_str).collect();
        let candidate_providers: Vec<&str> = if let Some(pin) = prefs.recon.as_deref() {
            vec![pin]
        } else {
            let mut ordered = Vec::new();
            let mut seen: BTreeSet<&str> = BTreeSet::new();
            if let Some(ref defs) = self.defaults {
                for p in &defs.recon {
                    if let Some(mapped) = self.resolve_provider_key(p) {
                        if seen.insert(mapped) {
                            ordered.push(mapped);
                        }
                    }
                }
            }
            for p in &prefs.order {
                if seen.insert(p.as_str()) {
                    ordered.push(p.as_str());
                }
            }
            ordered
        };

        for provider in candidate_providers {
            if !self.is_enrolled(provider)
                || disabled.contains(provider)
                || cooldowns.contains(provider)
                || !available_providers.contains(provider)
            {
                continue;
            }
            if !self.providers[provider].allows(AgentRole::Recon) {
                continue;
            }
            if let Some(model) = self.preferred_recon_model(provider, prefs) {
                return Ok(AgentActor {
                    provider: provider.to_owned(),
                    model,
                });
            }
        }
        Err(anyhow!("No reviewed provider is available for recon role"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn select_reviewer_prefers_configured_review_model_unless_overridden() {
        let mut providers = BTreeMap::new();
        providers.insert(
            "codex".to_owned(),
            ProviderSpec {
                adapter: Some("codex".to_owned()),
                models: vec!["gpt-6.2-sol".to_owned(), "gpt-6.2-astra".to_owned()],
                review_model: Some("gpt-6.2-astra".to_owned()),
                family: Some("openai".to_owned()),
                model_families: BTreeMap::new(),
                catalog: false,
                review: Some(true),
                ..Default::default()
            },
        );
        providers.insert(
            "claude".to_owned(),
            ProviderSpec {
                adapter: Some("claude".to_owned()),
                models: vec!["claude-opus-5".to_owned(), "claude-sonnet-5".to_owned()],
                review_model: Some("claude-sonnet-5".to_owned()),
                family: Some("anthropic".to_owned()),
                model_families: BTreeMap::new(),
                catalog: false,
                review: Some(true),
                ..Default::default()
            },
        );
        let policy = AgentPolicy {
            floors: Vec::new(),
            pairing: None,
            use_builder_policy: false,
            cooldown_hours: 4,
            default_order: vec!["codex".to_owned(), "claude".to_owned()],
            defaults: None,
            enrolled: vec!["codex".to_owned(), "claude".to_owned()],
            providers,
            advisor_policy: None,
            recon_policy: None,
            review_fanout: None,
            active_data_tier: None,
        };
        let available: BTreeSet<String> =
            ["codex", "claude"].into_iter().map(str::to_owned).collect();
        let cooldowns = BTreeSet::new();
        let prefs = AgentPreferences {
            order: vec!["codex".to_owned(), "claude".to_owned()],
            ..Default::default()
        };

        // Coder uses primary model (gpt-6.2-sol).
        let coder = policy
            .select_coder(&prefs, &available, &cooldowns)
            .expect("coder");
        assert_eq!(coder.provider, "codex");
        assert_eq!(coder.model, "gpt-6.2-sol");

        // Independent reviewer picks claude's configured review_model (claude-sonnet-5).
        let (reviewer, ind) = policy
            .select_reviewer(&prefs, &available, &cooldowns, &coder, Some("openai"))
            .expect("reviewer");
        assert_eq!(ind, ReviewIndependence::OtherProvider);
        assert_eq!(reviewer.provider, "claude");
        assert_eq!(reviewer.model, "claude-sonnet-5");

        // Explicit runtime override in prefs.models still takes precedence.
        let mut pinned = prefs.clone();
        pinned
            .models
            .insert("claude".to_owned(), "claude-opus-5".to_owned());
        let (pinned_rev, _) = policy
            .select_reviewer(&pinned, &available, &cooldowns, &coder, Some("openai"))
            .expect("pinned reviewer");
        assert_eq!(pinned_rev.model, "claude-opus-5");
    }

    #[test]
    fn apply_projects_file_populates_registry_and_siblings() {
        let dir = tempfile::tempdir().expect("tempdir");
        let projects_toml = dir.path().join("projects.toml");
        std::fs::write(
            &projects_toml,
            r#"
version = 2
[targets.demo]
name = "Demo"
project = "DEMO"
repository = "owner/demo"
branch = "main"
status_context = "demo/ci"
deployment = "staging"
"#,
        )
        .unwrap();
        let monitoring_toml = dir.path().join("monitoring.toml");
        std::fs::write(&monitoring_toml, "version = 1\n").unwrap();
        let types_dir = dir.path().join("types");
        std::fs::create_dir(&types_dir).unwrap();

        let cfg_path = dir.path().join("config.json");
        std::fs::write(
            &cfg_path,
            serde_json::json!({
                "state": dir.path().join("state"),
                "lific_url": "http://127.0.0.1:9999",
                "key_file": dir.path().join("key"),
                "owner": "alice",
                "projects_file": dir.path().join("old-projects.toml"),
                "commit_signing_key": dir.path().join("id_ed25519")
            })
            .to_string(),
        )
        .unwrap();

        let mut cfg = ControllerConfig::from_json_file(&cfg_path).expect("config");
        assert_eq!(cfg.signing_key, Some(dir.path().join("id_ed25519")));
        // Explicit CLI --projects overrides any projects_file from config.json.
        cfg.apply_projects_file(projects_toml.clone());
        assert_eq!(cfg.projects_file, Some(projects_toml));
        assert_eq!(cfg.monitoring_file, Some(monitoring_toml));
        assert_eq!(cfg.types_dir, Some(types_dir));
        let reg = cfg.load_registry();
        assert!(reg.targets.contains_key("demo"));
    }

    #[test]
    fn agent_policy_reads_v2_defaults_coder_order() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("agents.toml");
        std::fs::write(
            &path,
            r#"
cooldown_hours = 4
enrolled = ["kitchen-codex", "kitchen-antigravity"]
[defaults]
coder = ["kitchen-codex", "kitchen-antigravity"]
[providers.kitchen-codex]
adapter = "codex"
family = "openai"
models = ["gpt-6.2-sol"]
[providers.kitchen-antigravity]
adapter = "antigravity"
family = "google"
models = ["gemini-4-neon"]
"#,
        )
        .unwrap();
        let policy = AgentPolicy::load_from_path(&path).expect("v2 policy");
        assert_eq!(
            policy.default_order,
            vec!["kitchen-codex".to_owned(), "kitchen-antigravity".to_owned()]
        );
        assert_eq!(policy.enrolled.len(), 2);
    }

    #[test]
    fn effective_preferences_projects_legacy_bare_names_and_appends_new_providers() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("agents.toml");
        std::fs::write(
            &path,
            r#"
version = 2
cooldown_hours = 4
enrolled = ["kitchen-codex", "kitchen-claude", "kitchen-antigravity", "kitchen-openrouter", "kitchen-gemini"]
[defaults]
coder = ["kitchen-codex", "kitchen-claude", "kitchen-antigravity", "kitchen-openrouter", "kitchen-gemini"]
[providers.kitchen-codex]
adapter = "codex"
family = "openai"
models = ["gpt-6.2-sol", "gpt-6.2-astra"]
review_model = "gpt-6.2-astra"
[providers.kitchen-claude]
adapter = "claude"
family = "anthropic"
models = ["claude-opus-5", "claude-sonnet-5"]
review_model = "claude-sonnet-5"
[providers.kitchen-antigravity]
adapter = "antigravity"
family = "google"
models = ["gemini-4-neon", "gemini-4-carbon", "claude-opus-5-5"]
review_model = "gemini-4-carbon"
[providers.kitchen-antigravity.model_families]
claude-opus-5-5 = "anthropic"
[providers.kitchen-openrouter]
adapter = "opencode"
catalog = true
family = "moonshotai"
models = ["openrouter/kimi-k3-fireworks-us"]
review_model = "openrouter/kimi-k3-fireworks-us"
[providers.kitchen-gemini]
adapter = "gemini"
family = "google"
models = ["gemini-2.5-pro"]
review_model = "gemini-2.5-pro"
"#,
        )
        .unwrap();
        let policy = AgentPolicy::load_from_path(&path).expect("v2 policy");
        let stored = serde_json::json!({
            "revision": 6,
            "order": ["claude", "codex", "retired-provider"],
            "disabled": [],
            "coder": "claude",
            "reviewer": null
        });
        let prefs = policy.effective_preferences(Some(&stored));
        assert_eq!(prefs.revision, 6);
        assert_eq!(
            prefs.order,
            vec![
                "kitchen-claude",
                "kitchen-codex",
                "kitchen-antigravity",
                "kitchen-openrouter",
                "kitchen-gemini",
            ]
        );
        assert_eq!(prefs.coder.as_deref(), Some("kitchen-claude"));
        assert_eq!(prefs.reviewer, None);

        // Adapter modes cover isolated ACP Antigravity cooks, built-in Antigravity, and Gemini cleanly.
        assert_eq!(
            policy
                .mode_for_role("kitchen-antigravity", "implement")
                .unwrap(),
            "default"
        );
        assert_eq!(
            policy
                .mode_for_role("kitchen-antigravity", "review")
                .unwrap(),
            "plan"
        );
        assert_eq!(
            policy.mode_for_role("antigravity", "implement").unwrap(),
            "full-access"
        );
        assert_eq!(
            policy.mode_for_role("antigravity", "review").unwrap(),
            "plan"
        );
        assert_eq!(
            policy.mode_for_role("kitchen-gemini", "implement").unwrap(),
            "yolo"
        );
        assert_eq!(
            policy.mode_for_role("kitchen-gemini", "review").unwrap(),
            "plan"
        );

        // Grok Build ACP is modeless (no ACP modes) and resolves to x-ai family.
        let grok_dir = tempfile::tempdir().unwrap();
        let grok_path = grok_dir.path().join("agents.toml");
        std::fs::write(
            &grok_path,
            r#"
version = 2
cooldown_hours = 4
enrolled = ["kitchen-grok"]
[defaults]
coder = ["kitchen-grok"]
[providers.kitchen-grok]
adapter = "grok"
family = "x-ai"
models = ["grok-4.6", "grok-4.5"]
review_model = "grok-4.6"
"#,
        )
        .unwrap();
        let grok_policy = AgentPolicy::load_from_path(&grok_path).expect("grok v2 policy");
        assert_eq!(
            grok_policy
                .mode_for_role("kitchen-grok", "implement")
                .unwrap(),
            ""
        );
        assert_eq!(
            grok_policy.mode_for_role("kitchen-grok", "review").unwrap(),
            ""
        );
        assert_eq!(
            grok_policy
                .model_family_for("kitchen-grok", "grok-4.6")
                .as_deref(),
            Some("x-ai")
        );
        assert_eq!(
            infer_vendor_family("grok", "Grok", &BTreeMap::new()),
            "x-ai"
        );

        // Per-model families distinguish Claude vs Gemini models served through Antigravity.
        assert_eq!(
            policy
                .model_family_for("kitchen-antigravity", "gemini-4-neon")
                .as_deref(),
            Some("google")
        );
        assert_eq!(
            policy
                .model_family_for("kitchen-antigravity", "claude-opus-5-5")
                .as_deref(),
            Some("anthropic")
        );
        assert_eq!(
            policy
                .model_family_for("kitchen-openrouter", "openrouter/google/gemini-pro")
                .as_deref(),
            Some("google")
        );

        // Pinned reviewer is honored by select_reviewer.
        let available: BTreeSet<String> = policy.enrolled.iter().cloned().collect();
        let cooldowns = BTreeSet::new();
        let coder = policy
            .select_coder(&prefs, &available, &cooldowns)
            .expect("coder");
        assert_eq!(coder.provider, "kitchen-claude");
        let mut pinned_rev = prefs.clone();
        pinned_rev.reviewer = Some("kitchen-antigravity".to_owned());
        let (rev, ind) = policy
            .select_reviewer(&pinned_rev, &available, &cooldowns, &coder, None)
            .expect("pinned reviewer");
        assert_eq!(rev.provider, "kitchen-antigravity");
        assert_eq!(rev.model, "gemini-4-carbon");
        assert_eq!(ind, ReviewIndependence::OtherProvider);
    }

    #[test]
    fn occupied_subscription_prefers_an_eligible_alternative_without_overriding_pins() {
        let roster = r#"[{"id":"one","label":"Claude"},{"id":"two","label":"Claude"},{"id":"three","label":"Codex"}]"#;
        let policy = parse_buzz_paseo_agents_policy(roster, &BTreeMap::new()).unwrap();
        let mut prefs = policy.effective_preferences(None);
        let available = policy.enrolled.iter().cloned().collect();
        let cooldowns = BTreeSet::new();
        let chosen = policy.select_coder(&prefs, &available, &cooldowns).unwrap();
        let pick = |p: &AgentPreferences, busy: &[String], active, down: &BTreeSet<String>| {
            policy
                .prefer_idle_coder(chosen.clone(), p, &available, down, busy, active)
                .provider
        };
        assert_eq!(pick(&prefs, &[], false, &cooldowns), "one");
        // A busy runner falls through to the next idle runner in preference order,
        // including another Claude account.
        assert_eq!(pick(&prefs, &["one".into()], false, &cooldowns), "two");
        // An active Claude claim no longer forces a vendor switch.
        assert_eq!(pick(&prefs, &[], true, &cooldowns), "one");
        assert_eq!(pick(&prefs, &["one".into()], true, &cooldowns), "two");
        assert_eq!(
            pick(
                &prefs,
                &["one".into(), "two".into()],
                true,
                &BTreeSet::from(["three".into()])
            ),
            "one"
        );
        assert_eq!(
            pick(&prefs, &["one".into(), "two".into()], false, &cooldowns),
            "three"
        );
        prefs.disabled.push("three".into());
        let down = BTreeSet::from(["one".into()]);
        let eligible: Vec<_> = policy.eligible_coders(&prefs, &available, &down).collect();
        assert_eq!(eligible.len(), 1);
        assert_eq!(eligible[0].provider, "two");
        assert_eq!(
            eligible[0],
            policy.select_coder(&prefs, &available, &down).unwrap()
        );
        assert_eq!(
            pick(&prefs, &["one".into(), "two".into()], true, &cooldowns),
            "one"
        );
        prefs.disabled.clear();
        prefs.coder = Some("one".into());
        assert_eq!(
            policy
                .eligible_coders(&prefs, &available, &cooldowns)
                .collect::<Vec<_>>(),
            vec![chosen.clone()]
        );
        assert_eq!(policy.eligible_coders(&prefs, &available, &down).count(), 0);
        assert_eq!(pick(&prefs, &["one".into()], true, &cooldowns), "one");
    }

    #[test]
    fn buzz_paseo_agents_auto_discovers_cross_model_policy() {
        let raw = serde_json::json!([
            { "id": "tyr", "label": "Tyr (Claude)", "agent": "a".repeat(64), "channel": "00000000-0000-4000-8000-000000000001" },
            { "id": "bifrost", "label": "Bifrost (Codex)", "agent": "b".repeat(64) },
            { "id": "forseti", "label": "Forseti", "agent": "c".repeat(64) },
            { "id": "buzz-threads", "label": "Buzz channels", "agent": "d".repeat(64) }
        ])
        .to_string();
        let mut overrides = BTreeMap::new();
        overrides.insert("forseti".to_owned(), "google".to_owned());

        let policy = parse_buzz_paseo_agents_policy(&raw, &overrides).expect("policy");
        assert_eq!(policy.enrolled, vec!["tyr", "bifrost", "forseti"]);
        assert_eq!(
            policy.model_family_for("tyr", "buzz").as_deref(),
            Some("anthropic")
        );
        assert_eq!(
            policy.model_family_for("bifrost", "buzz").as_deref(),
            Some("openai")
        );
        assert_eq!(
            policy.model_family_for("forseti", "buzz").as_deref(),
            Some("google")
        );

        let avail: BTreeSet<String> = policy.enrolled.iter().cloned().collect();
        let prefs = policy.effective_preferences(None);
        let coder = policy
            .select_coder(&prefs, &avail, &BTreeSet::new())
            .expect("coder");
        assert_eq!(policy.mode_for_role("bifrost", "implement").unwrap(), "");
        for role in ["review", "second-review"] {
            assert_eq!(policy.mode_for_role("tyr", role).unwrap(), "");
        }
        for role in ["implement", "advisor", "recon", "unknown"] {
            assert!(policy.mode_for_role("tyr", role).is_err());
        }
        assert_eq!(coder.provider, "bifrost");
        assert_eq!(coder.model, "buzz");
        let (reviewer, ind) = policy
            .select_reviewer(&prefs, &avail, &BTreeSet::new(), &coder, None)
            .expect("reviewer");
        assert_eq!(reviewer.provider, "tyr");
        assert_eq!(reviewer.model, "buzz");
        assert_eq!(ind, ReviewIndependence::OtherProvider);
    }

    #[test]
    fn hosted_roles_filter_pins_cooldowns_and_idle_fallback() {
        let roster = r#"[
            {"id":"tyr-deadbeef","label":"Quality"},
            {"id":"audit","label":"Quality Reviewer"},
            {"id":"brokkr-1234abcd","label":"Brokkr"},
            {"id":"ops","label":"Operations","roles":["advisor","recon"]},
            {"id":"unassigned","label":"Unassigned","roles":[]},
            {"id":"future","label":"Future","roles":["unknown-role"]},
            {"id":"backup","label":"Backup","roles":["coder"]}
        ]"#;
        let policy = parse_buzz_paseo_agents_policy(roster, &BTreeMap::new()).unwrap();
        let available = policy.enrolled_providers();
        let mut prefs = policy.effective_preferences(None);
        let none = BTreeSet::new();
        let coder = policy.select_coder(&prefs, &available, &none).unwrap();
        assert_eq!(coder.provider, "brokkr-1234abcd");
        let busy = [coder.provider.clone()];
        let backup =
            policy.prefer_idle_coder(coder.clone(), &prefs, &available, &none, &busy, false);
        assert_eq!(backup.provider, "backup");
        let cooldowns = BTreeSet::from([coder.provider.clone(), backup.provider]);
        assert!(policy.select_coder(&prefs, &available, &cooldowns).is_err());
        assert_eq!(
            policy
                .select_recon(&prefs, &available, &none)
                .unwrap()
                .provider,
            "ops"
        );
        let (advisor, _) = policy
            .select_advisor(&prefs, &available, &none, &coder, None, false)
            .unwrap();
        assert_eq!(advisor.provider, "ops");
        prefs.coder = Some("tyr-deadbeef".into());
        assert!(policy.select_coder(&prefs, &available, &none).is_err());
        prefs.reviewer = Some(coder.provider.clone());
        assert!(policy
            .select_reviewer(&prefs, &available, &none, &coder, None)
            .is_err());
    }

    #[test]
    fn explicit_roles_override_legacy_names_without_matching_substrings() {
        let roster = r#"[
            {"id":"tyr","label":"Tyr","roles":["implement"]},
            {"id":"satyr","label":"General"},
            {"id":"custom","label":"Brokkr","roles":["review"]}
        ]"#;
        let policy = parse_buzz_paseo_agents_policy(roster, &BTreeMap::new()).unwrap();
        assert!(policy.mode_for_role("tyr", "implement").is_ok());
        assert!(policy.mode_for_role("tyr", "review").is_err());
        assert!(policy.mode_for_role("satyr", "implement").is_ok());
        assert!(policy.mode_for_role("satyr", "review").is_ok());
        assert!(policy.mode_for_role("custom", "implement").is_err());
        assert!(policy.mode_for_role("custom", "second-review").is_ok());
    }

    #[test]
    fn tiered_advisor_and_recon_selection_enforces_cross_family_and_opt_in_scopes() {
        let raw = r#"
cooldown_hours = 4

[defaults]
coder = ["claude", "codex"]
advisor = ["codex", "claude"]
recon = ["gemini", "claude"]

[advisor_policy]
enabled = true
max_calls = 3
require_other_family = true
retry_diagnosis = true
checkpoints = ["plan_lock", "repeated_error"]
targets = ["order-up"]
kinds = ["implement"]

[recon_policy]
enabled = true
targets = ["order-up"]
kinds = ["implement"]

[providers.claude]
adapter = "claude"
family = "anthropic"
models = ["claude-sonnet-5", "claude-haiku-5"]
advisor_model = "claude-opus-5"
recon_model = "claude-haiku-5"
catalog = true

[providers.codex]
adapter = "codex"
family = "openai"
models = ["gpt-6.2-sol", "gpt-6.2-astra"]
advisor_model = "gpt-6.2-astra"
recon = false

[providers.gemini]
adapter = "gemini"
family = "google"
models = ["gemini-4-carbon", "gemini-4-flash"]
recon_model = "gemini-4-flash"
advisor = false
"#;
        let policy: AgentPolicy = toml::from_str(raw).expect("valid v2 tiered policy");
        assert!(policy
            .advisor_policy_for("order-up", Some("implement"))
            .is_some());
        assert!(policy
            .advisor_policy_for("demo", Some("implement"))
            .is_none());
        assert!(policy
            .advisor_policy_for("order-up", Some("skill-consolidate"))
            .is_none());
        assert!(policy.recon_enabled_for("order-up", Some("implement")));
        assert!(!policy.recon_enabled_for("demo", Some("implement")));
        // Default recon policy skips small first-attempt runs, runs on retries and large tasks.
        assert!(!policy.recon_enabled_for_run(
            "order-up",
            Some("implement"),
            1,
            "Fix typo in README."
        ));
        assert!(policy.recon_enabled_for_run(
            "order-up",
            Some("implement"),
            2,
            "Fix typo in README."
        ));
        let large_instructions = "x".repeat(DEFAULT_RECON_MIN_INSTRUCTIONS_CHARS);
        assert!(policy.recon_enabled_for_run(
            "order-up",
            Some("implement"),
            1,
            &large_instructions
        ));
        let mut opt_in_policy = policy.clone();
        opt_in_policy
            .recon_policy
            .as_mut()
            .unwrap()
            .run_on_small_first_attempt = true;
        assert!(opt_in_policy.recon_enabled_for_run(
            "order-up",
            Some("implement"),
            1,
            "Fix typo in README."
        ));

        let avail: BTreeSet<String> = ["claude", "codex", "gemini"]
            .into_iter()
            .map(str::to_owned)
            .collect();
        let prefs = policy.effective_preferences(None);
        let coder = policy
            .select_coder(&prefs, &avail, &BTreeSet::new())
            .expect("coder");
        assert_eq!(coder.provider, "claude");
        assert_eq!(coder.model, "claude-sonnet-5");

        // Cross-family advisor picks codex's explicit advisor_model.
        let (advisor, ind) = policy
            .select_advisor(
                &prefs,
                &avail,
                &BTreeSet::new(),
                &coder,
                Some("anthropic"),
                true,
            )
            .expect("cross-family advisor");
        assert_eq!(advisor.provider, "codex");
        assert_eq!(advisor.model, "gpt-6.2-astra");
        assert_eq!(ind, ReviewIndependence::OtherProvider);

        // With codex in cooldown and gemini having advisor = false, require_other_family fails closed.
        let mut cooldowns = BTreeSet::new();
        cooldowns.insert("codex".to_owned());
        let err = policy
            .select_advisor(&prefs, &avail, &cooldowns, &coder, Some("anthropic"), true)
            .unwrap_err()
            .to_string();
        assert!(err.contains("No cross-family advisor"), "unexpected: {err}");

        // Recon picks gemini's explicit recon_model (skipping codex where recon = false).
        let recon = policy
            .select_recon(&prefs, &avail, &BTreeSet::new())
            .expect("recon");
        assert_eq!(recon.provider, "gemini");
        assert_eq!(recon.model, "gemini-4-flash");

        assert_eq!(policy.mode_for_role("claude", "advisor").unwrap(), "plan");
        assert!(policy.mode_for_role("codex", "recon").is_err());
        assert!(policy.mode_for_role("gemini", "advisor").is_err());
        assert_eq!(
            policy.mode_for_role(&recon.provider, "recon").unwrap(),
            "plan"
        );
        let mut enabled = policy.clone();
        enabled.providers.get_mut("codex").unwrap().recon = Some(true);
        assert_eq!(
            enabled.mode_for_role("codex", "recon").unwrap(),
            "read-only"
        );

        // Unknown coder family fails closed when require_other_family = true.
        let unknown_coder = AgentActor {
            provider: "unknown-provider".into(),
            model: "mystery-model".into(),
        };
        let err = policy
            .select_advisor(&prefs, &avail, &BTreeSet::new(), &unknown_coder, None, true)
            .unwrap_err()
            .to_string();
        assert!(err.contains("No cross-family advisor"), "unexpected: {err}");
    }

    #[test]
    fn review_models_override_takes_precedence_for_reviews_only() {
        let toml_str = r#"
version = 2
enrolled = ["kitchen-claude", "kitchen-codex"]

[providers.kitchen-claude]
adapter = "claude"
family = "anthropic"
models = ["claude-opus-5", "claude-sonnet-5"]
review_model = "claude-sonnet-5"

[providers.kitchen-codex]
adapter = "codex"
family = "openai"
models = ["gpt-6.2-sol", "gpt-6.3-astra"]
review_model = "gpt-6.3-astra"
"#;
        let policy: AgentPolicy = toml::from_str(toml_str).unwrap();
        let stored = serde_json::json!({
            "models": { "claude": "claude-opus-5" },
            "review_models": { "claude": "claude-sonnet-5", "kitchen-codex": "gpt-6.2-sol" }
        });
        let prefs = policy.effective_preferences(Some(&stored));
        assert_eq!(
            policy.preferred_model("kitchen-claude", &prefs).as_deref(),
            Some("claude-opus-5")
        );
        assert_eq!(
            policy
                .preferred_review_model("kitchen-claude", &prefs)
                .as_deref(),
            Some("claude-sonnet-5")
        );
        assert_eq!(
            policy
                .preferred_review_model("kitchen-codex", &prefs)
                .as_deref(),
            Some("gpt-6.2-sol")
        );
        // Coding model for codex remains its first default.
        assert_eq!(
            policy.preferred_model("kitchen-codex", &prefs).as_deref(),
            Some("gpt-6.2-sol")
        );
    }

    #[test]
    fn named_actions_check_requires_fresh_remote_forge_verification() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("controller.json");
        let read = |runtime, verifier, name: Option<&str>| {
            std::fs::write(
                &path,
                serde_json::json!({
                    "state": dir.path(), "owner": "alice", "runtime": runtime,
                    "remote_verifier": verifier, "remote_ci_required_actions_check": name,
                })
                .to_string(),
            )
            .unwrap();
            ControllerConfig::from_json_file(&path)
        };
        let named = Some("CI Result");
        assert!(read("remote", "forge-ci", None)
            .unwrap()
            .can_reuse_verification());
        assert!(!read("remote", "forge-ci", named)
            .unwrap()
            .can_reuse_verification());
        assert!(!read("remote", "sandbox", None)
            .unwrap()
            .can_reuse_verification());
        assert!(read("remote", "sandbox", named).is_err());
        assert!(read("local", "forge-ci", named).is_err());
        for name in ["", " ", " CI Result", "CI Result ", "CI\nResult"] {
            assert!(read("remote", "forge-ci", Some(name)).is_err());
        }
    }

    #[test]
    fn provider_cooldown_defaults_to_one_hour() {
        assert_eq!(default_cooldown_hours(), 1);
        assert_eq!(AgentPolicy::default().cooldown_hours, 1);
    }

    #[test]
    fn disk_reserve_scales_with_state_volume_and_respects_overrides() {
        const GIB: u64 = 1 << 30;
        assert_eq!(disk_reserve(40 * GIB), 4 * GIB);
        assert_eq!(disk_reserve(2000 * GIB), 100 * GIB);
        assert_eq!(disk_reserve(0), 100 * GIB);
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("config.json");
        let mut config = serde_json::json!({"state": dir.path().join("new"), "owner": "alice"});
        std::fs::write(&file, config.to_string()).unwrap();
        let (_, total) = crate::builder_watcher::disk_bytes(dir.path()).unwrap();
        assert_eq!(
            ControllerConfig::from_json_file(&file)
                .unwrap()
                .min_free_disk_bytes,
            disk_reserve(total)
        );
        for threshold in [0_u64, 1234] {
            config["min_free_disk_bytes"] = threshold.into();
            std::fs::write(&file, config.to_string()).unwrap();
            assert_eq!(
                ControllerConfig::from_json_file(&file)
                    .unwrap()
                    .min_free_disk_bytes,
                threshold
            );
        }
    }

    #[test]
    fn land_speculative_lanes_defaults_by_runtime_and_accepts_large_values() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("controller.json");
        let load = |val: serde_json::Value| {
            std::fs::write(&path, val.to_string()).unwrap();
            ControllerConfig::from_json_file(&path).unwrap()
        };
        let local = load(serde_json::json!({ "state": dir.path(), "owner": "alice" }));
        assert_eq!(local.land_speculative_lanes, 1);
        assert_eq!(local.land_batch_size, 1);
        let remote = load(serde_json::json!({
            "state": dir.path(), "owner": "alice", "runtime": "remote"
        }));
        assert_eq!(remote.land_speculative_lanes, REMOTE_LAND_SPECULATIVE_LANES);
        // Explicit values win in both runtimes and carry no upper ceiling.
        let remote_serial = load(serde_json::json!({
            "state": dir.path(), "owner": "alice", "runtime": "remote",
            "land_speculative_lanes": 1
        }));
        assert_eq!(remote_serial.land_speculative_lanes, 1);
        let wide = load(serde_json::json!({
            "state": dir.path(), "owner": "alice",
            "land_speculative_lanes": 32, "land_batch_size": 12
        }));
        assert_eq!(wide.land_speculative_lanes, 32);
        assert_eq!(wide.land_batch_size, 12);
    }

    #[test]
    fn sandbox_ci_config_validation_and_pinned_template_receipt_reuse() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("controller.json");
        let load = |val: serde_json::Value| {
            std::fs::write(&path, val.to_string()).unwrap();
            ControllerConfig::from_json_file(&path)
        };

        // Defaults: unlimited verifier sandboxes, no per-stage statuses or receipt reuse.
        let default_cfg = load(serde_json::json!({
            "state": dir.path(),
            "owner": "alice",
            "runtime": "remote",
            "remote_verifier": "sandbox",
            "remote_verifier_template": "ci-rust"
        }))
        .unwrap();
        assert_eq!(default_cfg.max_concurrent_verifiers, 0);
        assert!(!default_cfg.status_per_stage);
        assert!(default_cfg.sandbox_templates.is_empty());
        assert!(!default_cfg.can_reuse_verification());
        assert!(!default_cfg.can_reuse_stage_verification(None));

        // Pinned templates enable sandbox receipt reuse and bind stage template digests.
        let pinned_cfg = load(serde_json::json!({
            "state": dir.path(),
            "owner": "alice",
            "runtime": "remote",
            "remote_verifier": "sandbox",
            "remote_verifier_template": "ci-rust",
            "sandbox_templates": {
                "ci-rust": "sha256:1111111111111111",
                "ci-test-services": "sha256:2222222222222222"
            },
            "max_concurrent_verifiers": 8,
            "artifact_proxy_url": "http://artifact-proxy.order-up-ci.svc:8080",
            "artifact_hmac_key_file": "/etc/order-up/artifact.key",
            "mirror_push_url": "https://git-mirror.order-up-ci.svc:8443",
            "status_per_stage": true
        }))
        .unwrap();
        assert!(pinned_cfg.can_reuse_verification());
        assert_eq!(
            pinned_cfg.sandbox_stage_template_digest(None),
            Some(("ci-rust".to_owned(), "sha256:1111111111111111".to_owned()))
        );
        let svc_stage = serde_json::json!({"sandbox_template": "ci-test-services"});
        assert!(pinned_cfg.can_reuse_stage_verification(Some(&svc_stage)));
        assert_eq!(
            pinned_cfg.sandbox_stage_template_digest(Some(&svc_stage)),
            Some((
                "ci-test-services".to_owned(),
                "sha256:2222222222222222".to_owned()
            ))
        );
        let unpinned_stage = serde_json::json!({"sandbox_template": "ci-other"});
        assert!(!pinned_cfg.can_reuse_stage_verification(Some(&unpinned_stage)));

        // Validation: `max_concurrent_verifiers` is uncapped (0 = unlimited, any positive bound).
        for verifiers in [0_usize, 17, 256] {
            let cfg = load(serde_json::json!({
                "state": dir.path(), "owner": "alice", "max_concurrent_verifiers": verifiers
            }))
            .unwrap();
            assert_eq!(cfg.max_concurrent_verifiers, verifiers);
        }

        // Validation rejections.
        assert!(load(serde_json::json!({
            "state": dir.path(), "owner": "alice",
            "sandbox_templates": { "Bad_Name": "sha256:123" }
        }))
        .is_err());
        assert!(load(serde_json::json!({
            "state": dir.path(), "owner": "alice",
            "sandbox_templates": { "ci-rust": "" }
        }))
        .is_err());
        assert!(load(serde_json::json!({
            "state": dir.path(), "owner": "alice",
            "artifact_hmac_key_file": "/tmp/key"
        }))
        .is_err());
        assert!(load(serde_json::json!({
            "state": dir.path(), "owner": "alice",
            "artifact_proxy_url": "https://user:pass@artifact-proxy:8080"
        }))
        .is_err());
        assert!(load(serde_json::json!({
            "state": dir.path(), "owner": "alice",
            "mirror_push_url": "ext::sh -c evil"
        }))
        .is_err());
    }

    #[test]
    fn per_repository_actions_check_map_and_target_override() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("controller.json");
        let projects_path = dir.path().join("projects.toml");
        std::fs::write(
            &projects_path,
            r#"
version = 2

[targets.buzz]
name = "Buzz"
project = "BUZZ"
repository = "voltagecloud/buzz"
branch = "main"
deployment = "Manual."

[targets.frontend]
name = "Frontend"
project = "FE"
repository = "voltagecloud/frontend-turbo"
branch = "main"
deployment = "Manual."

[targets.override-target]
name = "Override"
project = "OVR"
repository = "voltagecloud/backend"
branch = "main"
deployment = "Manual."
required_actions_checks = ["custom-check"]
"#,
        )
        .unwrap();

        std::fs::write(
            &path,
            serde_json::json!({
                "state": dir.path(),
                "owner": "alice",
                "runtime": "remote",
                "remote_verifier": "forge-ci",
                "projects_file": projects_path,
                "remote_ci_required_actions_check": {
                    "voltagecloud/buzz": ["CI Result"],
                    "voltagecloud/backend": ["test"],
                    "voltagecloud/auth-service": ["checks"],
                    "voltagecloud/frontend-turbo": ["test", "build (admin)", "build (web)"]
                }
            })
            .to_string(),
        )
        .unwrap();

        let cfg = ControllerConfig::from_json_file(&path).unwrap();
        assert!(!cfg.can_reuse_verification());
        let reg = cfg.load_registry();
        assert_eq!(
            cfg.required_actions_checks(&reg.targets["buzz"])
                .unwrap()
                .checks,
            ["CI Result"]
        );
        assert_eq!(
            cfg.required_actions_checks(&reg.targets["frontend"])
                .unwrap()
                .checks,
            ["test", "build (admin)", "build (web)"]
        );
        // Target's own required_actions_checks overrides the controller map.
        assert_eq!(
            cfg.required_actions_checks(&reg.targets["override-target"])
                .unwrap()
                .checks,
            ["custom-check"]
        );
        let payload = cfg.verification_source(&reg.targets["frontend"]).unwrap();
        assert_eq!(
            payload["required_actions_checks"],
            serde_json::json!({ "checks": ["test", "build (admin)", "build (web)"] })
        );

        // Invalid check names / empty map / duplicate case-insensitive repo are rejected.
        for bad in [
            serde_json::json!({}),
            serde_json::json!({ "voltagecloud/buzz": [] }),
            serde_json::json!({ "voltagecloud/buzz": [""] }),
            serde_json::json!({ "voltagecloud/buzz": [" CI Result"] }),
            serde_json::json!({ "not-a-repo": ["test"] }),
        ] {
            std::fs::write(
                &path,
                serde_json::json!({
                    "state": dir.path(),
                    "owner": "alice",
                    "runtime": "remote",
                    "remote_verifier": "forge-ci",
                    "remote_ci_required_actions_check": bad
                })
                .to_string(),
            )
            .unwrap();
            assert!(
                ControllerConfig::from_json_file(&path).is_err(),
                "unexpectedly accepted {bad}"
            );
        }
    }

    #[test]
    fn invalid_projects_toml_fails_closed_at_load_and_keeps_last_good_on_reload() {
        let dir = tempfile::tempdir().unwrap();
        let projects_path = dir.path().join("projects.toml");
        let cfg_path = dir.path().join("controller.json");

        // Unknown key in projects.toml fails closed at ControllerConfig::from_json_file.
        std::fs::write(
            &projects_path,
            r#"
version = 2

[targets.demo]
name = "Demo"
project = "DEMO"
repository = "example/demo"
branch = "main"
deployment = "Manual."
unknown_typo_field = true
"#,
        )
        .unwrap();
        std::fs::write(
            &cfg_path,
            serde_json::json!({
                "state": dir.path(),
                "owner": "alice",
                "projects_file": projects_path
            })
            .to_string(),
        )
        .unwrap();
        let err = ControllerConfig::from_json_file(&cfg_path).unwrap_err();
        assert!(
            err.to_string().contains("invalid projects.toml"),
            "unexpected error: {err:#}"
        );

        // Valid projects.toml loads cleanly and populates the last-good cache.
        std::fs::write(
            &projects_path,
            r#"
version = 2

[targets.demo]
name = "Demo"
project = "DEMO"
repository = "example/demo"
branch = "main"
deployment = "Manual."
"#,
        )
        .unwrap();
        let cfg = ControllerConfig::from_json_file(&cfg_path).unwrap();
        let loaded = cfg.load_registry();
        assert!(loaded.targets.contains_key("demo"));

        // Subsequent corruption on disk keeps the last-good registry instead of dropping targets,
        // while try_load_registry() surfaces the parse error explicitly.
        std::fs::write(
            &projects_path,
            r#"
version = 2

[targets.demo]
name = "Demo"
project = "DEMO"
repository = "example/demo"
branch = "main"
deployment = "Manual."
rogue_key = "boom"
"#,
        )
        .unwrap();
        assert!(cfg.try_load_registry().is_err());
        let preserved = cfg.load_registry();
        assert!(
            preserved.targets.contains_key("demo"),
            "load_registry must preserve last-good targets instead of returning empty"
        );
    }

    #[test]
    fn from_json_file_loads_worktree_hygiene_defaults_and_rejects_parent_traversal() {
        let dir = tempfile::tempdir().expect("tempdir");

        // Omitted `worktree_hygiene` uses safe defaults.
        let default_cfg_path = dir.path().join("default.json");
        std::fs::write(
            &default_cfg_path,
            serde_json::json!({
                "state": dir.path().join("state"),
                "owner": "alice"
            })
            .to_string(),
        )
        .unwrap();
        let default_cfg = ControllerConfig::from_json_file(&default_cfg_path).unwrap();
        assert!(default_cfg.worktree_hygiene.enabled);
        assert!(default_cfg.worktree_hygiene.post_merge_prune);
        assert!(default_cfg.worktree_hygiene.periodic_sweep);
        assert!(!default_cfg.worktree_hygiene.delete_branch);
        assert!(default_cfg.worktree_hygiene.use_gh);

        // Parent traversal in `checkout_paths` is rejected.
        let bad_cfg_path = dir.path().join("bad.json");
        std::fs::write(
            &bad_cfg_path,
            serde_json::json!({
                "state": dir.path().join("state"),
                "owner": "alice",
                "worktree_hygiene": {
                    "checkout_paths": {
                        "demo": "/tmp/foo/../bar"
                    }
                }
            })
            .to_string(),
        )
        .unwrap();
        assert!(ControllerConfig::from_json_file(&bad_cfg_path).is_err());

        // Relative paths in `checkout_paths` are also rejected.
        let rel_cfg_path = dir.path().join("rel.json");
        std::fs::write(
            &rel_cfg_path,
            serde_json::json!({
                "state": dir.path().join("state"),
                "owner": "alice",
                "worktree_hygiene": {
                    "checkout_paths": {
                        "demo": "relative/checkout"
                    }
                }
            })
            .to_string(),
        )
        .unwrap();
        assert!(ControllerConfig::from_json_file(&rel_cfg_path).is_err());
    }

    #[test]
    fn file_stamp_settle_window_and_fast_rewrite_visibility() {
        assert!(FILE_CACHE_SETTLE_WINDOW >= Duration::from_secs(2));
        let base = std::time::UNIX_EPOCH + Duration::from_secs(1_700_000_000);
        let stamp = FileStamp {
            len: 64,
            modified: Some(base),
            #[cfg(unix)]
            dev: 1,
            #[cfg(unix)]
            ino: 2,
            #[cfg(unix)]
            mtime_sec: 1_700_000_000,
            #[cfg(unix)]
            mtime_nsec: 0,
            #[cfg(unix)]
            ctime_sec: 1_700_000_000,
            #[cfg(unix)]
            ctime_nsec: 0,
        };
        assert!(!stamp.is_settled(base + Duration::from_millis(500), FILE_CACHE_SETTLE_WINDOW));
        assert!(!stamp.is_settled(base + Duration::from_secs(1), FILE_CACHE_SETTLE_WINDOW));
        assert!(stamp.is_settled(base + Duration::from_secs(2), FILE_CACHE_SETTLE_WINDOW));

        // Rapid same-second rewrites of both projects.toml and agents.toml must be observed immediately.
        let dir = tempfile::tempdir().expect("tempdir");
        let projects_path = dir.path().join("projects.toml");
        let agents_path = dir.path().join("agents.toml");
        std::fs::write(
            &projects_path,
            "version = 2\n[targets.alpha]\nname = \"Alpha\"\nproject = \"ALP\"\nrepository = \"org/alpha\"\nbranch = \"main\"\ndeployment = \"Manual.\"\n",
        )
        .unwrap();
        std::fs::write(
            &agents_path,
            "enrolled = [\"codex\"]\n[providers.codex]\nadapter = \"codex\"\nmodels = [\"gpt-5.4\"]\n",
        )
        .unwrap();
        let mut cfg: ControllerConfig = serde_json::from_value(serde_json::json!({
            "state": dir.path(),
            "owner": "alice",
            "projects_file": projects_path,
            "agents_policy_file": agents_path,
        }))
        .unwrap();
        assert!(cfg.load_registry().targets.contains_key("alpha"));
        assert_eq!(cfg.load_agent_policy().enrolled, vec!["codex"]);

        // Same-length in-place overwrite within milliseconds must still be observed.
        std::fs::write(
            &projects_path,
            "version = 2\n[targets.bravo]\nname = \"Bravo\"\nproject = \"BRV\"\nrepository = \"org/bravo\"\nbranch = \"main\"\ndeployment = \"Manual.\"\n",
        )
        .unwrap();
        std::fs::write(
            &agents_path,
            "enrolled = [\"claud\"]\n[providers.claud]\nadapter = \"claude\"\nmodels = [\"sonnet\"]\n",
        )
        .unwrap();
        assert!(cfg.load_registry().targets.contains_key("bravo"));
        assert_eq!(cfg.load_agent_policy().enrolled, vec!["claud"]);

        // Removing agents_policy_file falls back cleanly to the shared default policy.
        cfg.agents_policy_file = None;
        let def1 = cfg.load_agent_policy();
        let def2 = cfg.load_agent_policy();
        assert!(Arc::ptr_eq(&def1, &def2));
    }
}

#[cfg(test)]
mod review_pairing_tests {
    use super::*;

    #[test]
    fn mixed_pairs_models_and_falls_back_without_an_alternate() {
        let mut policy = AgentPolicy::load_from_path(
            &Path::new(env!("CARGO_MANIFEST_DIR")).join("../../kitchen/agents.toml"),
        )
        .unwrap();
        assert_eq!(
            policy.floors[0].below_other_provider,
            ReviewFallback::TwoFreshReviews
        );
        let prefs = policy.effective_preferences(None);
        let available = policy.enrolled_providers();
        let author = policy
            .select_coder(&prefs, &available, &BTreeSet::new())
            .unwrap();
        let plan = |p: &AgentPolicy, available: &BTreeSet<String>| {
            p.review_plan(
                "keymeld",
                &prefs,
                available,
                &BTreeSet::new(),
                &author,
                None,
            )
            .unwrap()
        };
        assert!(plan(&policy, &available).1.is_none());
        policy.floors[0].below_other_provider = ReviewFallback::Mixed;
        let (first, second) = plan(&policy, &available);
        assert_eq!(first.1, ReviewIndependence::OtherProvider);
        assert_eq!(
            second.unwrap(),
            (author.clone(), ReviewIndependence::FreshSession)
        );
        let only = BTreeSet::from([author.provider.clone()]);
        let (first, second) = plan(&policy, &only);
        assert_eq!(first.1, ReviewIndependence::OtherModel);
        assert_eq!(second.unwrap().0, author);
        // A same-model primary must keep its pin. The second review can
        // still use another model from the same subscription.
        let mut pinned = prefs.clone();
        pinned.reviewer = Some(author.provider.clone());
        pinned
            .review_models
            .insert(author.provider.clone(), author.model.clone());
        let (pinned_first, pinned_second) = policy
            .review_plan("keymeld", &pinned, &only, &BTreeSet::new(), &author, None)
            .unwrap();
        assert_eq!(
            pinned_first,
            (author.clone(), ReviewIndependence::FreshSession)
        );
        assert_eq!(pinned_second, Some(first));
        let provider = policy.providers.get_mut(&author.provider).unwrap();
        provider.models = vec![author.model.clone()];
        provider.review_model = None;
        let (first, second) = plan(&policy, &only);
        assert_eq!(first.1, ReviewIndependence::FreshSession);
        assert_eq!(Some(first), second);
    }

    #[test]
    fn effective_preferences_handles_legacy_null_fields_and_preserves_unknown_extra_fields() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("agents.toml");
        std::fs::write(
            &path,
            r#"
version = 2
enrolled = ["kitchen-codex", "kitchen-claude"]
[defaults]
coder = ["kitchen-codex", "kitchen-claude"]
[providers.kitchen-codex]
adapter = "codex"
family = "openai"
models = ["gpt-6.2-sol"]
[providers.kitchen-claude]
adapter = "claude"
family = "anthropic"
models = ["claude-sonnet-5"]
"#,
        )
        .unwrap();
        let policy = AgentPolicy::load_from_path(&path).expect("policy");

        // Legacy malformed `{"order": null}` falls back to policy defaults without failing.
        let legacy_val = serde_json::json!({
            "revision": 4,
            "order": null,
            "disabled": null,
            "future_ext": {"flag": true}
        });
        let stored: order_up_core::settings::StoredAgentPreferences =
            serde_json::from_value(legacy_val.clone()).expect("resilient decode");
        let mut prefs = policy.effective_preferences_typed(Some(&stored));
        assert_eq!(prefs.revision, 4);
        assert_eq!(
            prefs.order,
            vec!["kitchen-codex".to_owned(), "kitchen-claude".to_owned()]
        );
        assert_eq!(
            prefs.extra.get("future_ext"),
            Some(&serde_json::json!({"flag": true}))
        );

        // Read-modify-write round-trip (as in controller.rs) preserves unknown `extra` fields.
        prefs.order.reverse();
        prefs = policy
            .effective_preferences(Some(&serde_json::to_value(&prefs).unwrap_or(Value::Null)));
        prefs.revision += 1;
        let persisted = serde_json::to_value(&prefs).expect("serialize");
        assert_eq!(persisted["revision"], 5);
        assert_eq!(
            persisted["order"],
            serde_json::json!(["kitchen-claude", "kitchen-codex"])
        );
        assert_eq!(persisted["future_ext"], serde_json::json!({"flag": true}));
    }

    #[test]
    fn benchmark_repository_path_falls_back_to_worktree_hygiene_checkout_paths() {
        let dir = tempfile::tempdir().expect("tempdir");
        let projects_path = dir.path().join("projects.toml");
        std::fs::write(
            &projects_path,
            r#"
version = 2
[targets.trupe]
name = "Trupe"
project = "TRUPE"
repository = "adbatch/trupe"
branch = "main"
deployment = "Staging."

[targets.order-up-public]
name = "Order Up"
project = "OUOSS"
repository = "tee8z/order-up"
branch = "main"
deployment = "Autodeploy."
"#,
        )
        .unwrap();
        let cfg_path = dir.path().join("config.json");
        std::fs::write(
            &cfg_path,
            serde_json::json!({
                "state": dir.path().join("state"),
                "lific_url": "http://127.0.0.1:9999",
                "key_file": dir.path().join("key"),
                "owner": "alice",
                "projects_file": projects_path
            })
            .to_string(),
        )
        .unwrap();
        let mut cfg = ControllerConfig::from_json_file(&cfg_path).expect("config");
        assert!(!cfg.has_benchmark_target());
        assert_eq!(cfg.benchmark_repository_path("trupe"), None);

        // Remote Git URLs (including username-free SCP remotes) do not count as local targets.
        cfg.repositories.insert(
            "trupe".to_owned(),
            "https://github.com/adbatch/trupe.git".to_owned(),
        );
        assert!(!cfg.has_benchmark_target());
        assert_eq!(cfg.benchmark_repository_path("trupe"), None);

        cfg.repositories.insert(
            "trupe".to_owned(),
            "github.com:adbatch/trupe.git".to_owned(),
        );
        assert!(!cfg.has_benchmark_target());
        assert_eq!(cfg.benchmark_repository_path("trupe"), None);

        cfg.repositories
            .insert("trupe".to_owned(), "x:adbatch/trupe.git".to_owned());
        assert!(!cfg.has_benchmark_target());
        assert_eq!(cfg.benchmark_repository_path("trupe"), None);

        cfg.repositories.insert(
            "trupe".to_owned(),
            ".deploy@host:adbatch/trupe.git".to_owned(),
        );
        assert!(!cfg.has_benchmark_target());
        assert_eq!(cfg.benchmark_repository_path("trupe"), None);

        // Independent literal checkout key works even when the registry only lists other targets.
        cfg.worktree_hygiene.checkout_paths.insert(
            "custom-bench".to_owned(),
            PathBuf::from("/tmp/custom-bench"),
        );
        assert!(cfg.has_benchmark_target());
        assert_eq!(
            cfg.benchmark_repository_path("custom-bench"),
            Some(PathBuf::from("/tmp/custom-bench"))
        );

        // Case-insensitive `owner/repo` key as the sole local checkout passes preflight and
        // resolves through the target registry.
        cfg.worktree_hygiene.checkout_paths.clear();
        cfg.worktree_hygiene.checkout_paths.insert(
            "Tee8z/Order-Up".to_owned(),
            PathBuf::from("/tmp/order-up-alias"),
        );
        assert!(cfg.has_benchmark_target());
        assert_eq!(
            cfg.benchmark_repository_path("order-up-public"),
            Some(PathBuf::from("/tmp/order-up-alias"))
        );

        // With a remote URL in `repositories`, fallback still resolves local `checkout_paths`.
        cfg.worktree_hygiene
            .checkout_paths
            .insert("trupe".to_owned(), PathBuf::from("/tmp/trupe-hygiene"));
        assert!(cfg.has_benchmark_target());
        assert_eq!(
            cfg.benchmark_repository_path("trupe"),
            Some(PathBuf::from("/tmp/trupe-hygiene"))
        );

        // Explicit local `repositories` entry takes precedence over `checkout_paths`.
        cfg.repositories
            .insert("trupe".to_owned(), "/tmp/trupe-explicit".to_owned());
        assert_eq!(
            cfg.benchmark_repository_path("trupe"),
            Some(PathBuf::from("/tmp/trupe-explicit"))
        );
    }

    #[test]
    fn select_tie_breaker_prefers_third_party_family_and_fails_closed_when_unavailable() {
        use order_up_core::review_disputes::TieBreakerIndependence;

        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("agents.toml");
        std::fs::write(
            &path,
            r#"
version = 2
enrolled = ["codex", "claude", "gemini"]
[defaults]
coder = ["claude", "codex", "gemini"]
[providers.codex]
adapter = "codex"
family = "openai"
models = ["gpt-5.4", "o3"]
[providers.claude]
adapter = "claude"
family = "anthropic"
models = ["claude-opus-4-6", "claude-sonnet-4-6"]
[providers.gemini]
adapter = "gemini"
family = "google"
models = ["gemini-2.5-pro"]
"#,
        )
        .unwrap();
        let policy = AgentPolicy::load_from_path(&path).expect("policy");
        let prefs = policy.effective_preferences(None);
        let author = RecordedParticipant::from_actor(
            &AgentActor {
                provider: "claude".to_owned(),
                model: "claude-opus-4-6".to_owned(),
            },
            &policy,
        );
        let primary = RecordedParticipant::from_actor(
            &AgentActor {
                provider: "codex".to_owned(),
                model: "gpt-5.4".to_owned(),
            },
            &policy,
        );
        let cooldowns = BTreeSet::new();

        // Tier 1: all 3 providers available -> selects 3rd family (gemini/google).
        let all_avail: BTreeSet<String> = ["claude", "codex", "gemini"]
            .into_iter()
            .map(str::to_owned)
            .collect();
        let (actor, ind) = policy
            .select_tie_breaker(
                &prefs,
                &all_avail,
                &cooldowns,
                &author,
                None,
                &[],
                std::slice::from_ref(&primary),
            )
            .expect("third party tie-breaker");
        assert_eq!(actor.provider, "gemini");
        assert_eq!(ind, TieBreakerIndependence::ThirdPartyFamily);

        // Coder rotation: attempt 1 was coded by `gemini`, then attempt 2 rotated to
        // `claude` while `codex` reviewed; BOTH `claude` and `gemini` must be excluded
        // as authors so `gemini` cannot adjudicate its own unchanged code (picking
        // `codex/o3` as OtherModelDifferentFamilyFromCoder instead).
        let original_coder = RecordedParticipant::from_actor(
            &AgentActor {
                provider: "gemini".to_owned(),
                model: "gemini-2.5-pro".to_owned(),
            },
            &policy,
        );
        let (rot_coder_actor, rot_coder_ind) = policy
            .select_tie_breaker(
                &prefs,
                &all_avail,
                &cooldowns,
                &author,
                None,
                std::slice::from_ref(&original_coder),
                std::slice::from_ref(&primary),
            )
            .expect("must exclude rotated originating coder");
        assert_eq!(rot_coder_actor.provider, "codex");
        assert_eq!(rot_coder_actor.model, "o3");
        assert_eq!(
            rot_coder_ind,
            TieBreakerIndependence::OtherModelDifferentFamilyFromCoder
        );

        // Reviewer rotation: original reviewer (`gemini`) raised the finding, then `codex`
        // reviewed attempt 2; BOTH must be excluded so `gemini` cannot adjudicate its own finding.
        let original_reviewer = RecordedParticipant::from_actor(
            &AgentActor {
                provider: "gemini".to_owned(),
                model: "gemini-2.5-pro".to_owned(),
            },
            &policy,
        );
        let (rotated_actor, rotated_ind) = policy
            .select_tie_breaker(
                &prefs,
                &all_avail,
                &cooldowns,
                &author,
                None,
                &[],
                &[primary.clone(), original_reviewer],
            )
            .expect("must exclude both current and original reviewer");
        assert_eq!(rotated_actor.provider, "codex");
        assert_eq!(rotated_actor.model, "o3");
        assert_eq!(
            rotated_ind,
            TieBreakerIndependence::OtherModelDifferentFamilyFromCoder
        );

        // Tier 2: gemini unavailable -> picks another model on non-coder family (codex/o3).
        let two_avail: BTreeSet<String> =
            ["claude", "codex"].into_iter().map(str::to_owned).collect();
        let (actor, ind) = policy
            .select_tie_breaker(
                &prefs,
                &two_avail,
                &cooldowns,
                &author,
                None,
                &[],
                std::slice::from_ref(&primary),
            )
            .expect("other model non-coder family");
        assert_eq!(actor.provider, "codex");
        assert_eq!(actor.model, "o3");
        assert_eq!(
            ind,
            TieBreakerIndependence::OtherModelDifferentFamilyFromCoder
        );

        // Tier 3: codex in cooldown, gemini unavailable -> picks distinct model (claude-sonnet).
        let codex_cool: BTreeSet<String> = ["codex".to_owned()].into_iter().collect();
        let (actor, ind) = policy
            .select_tie_breaker(
                &prefs,
                &two_avail,
                &codex_cool,
                &author,
                None,
                &[],
                std::slice::from_ref(&primary),
            )
            .expect("other model fallback");
        assert_eq!(actor.provider, "claude");
        assert_eq!(actor.model, "claude-sonnet-4-6");
        assert_eq!(ind, TieBreakerIndependence::OtherModel);

        // Fail-closed: when only author and primary exact models exist (no 3rd distinct model).
        let path_two = dir.path().join("agents-two.toml");
        std::fs::write(
            &path_two,
            r#"
version = 2
enrolled = ["codex", "claude"]
[defaults]
coder = ["claude", "codex"]
[providers.codex]
adapter = "codex"
family = "openai"
models = ["gpt-5.4"]
[providers.claude]
adapter = "claude"
family = "anthropic"
models = ["claude-opus-4-6"]
"#,
        )
        .unwrap();
        let policy_two = AgentPolicy::load_from_path(&path_two).expect("policy_two");
        let prefs_two = policy_two.effective_preferences(None);
        assert!(policy_two
            .select_tie_breaker(
                &prefs_two,
                &two_avail,
                &cooldowns,
                &author,
                None,
                &[],
                std::slice::from_ref(&primary),
            )
            .is_none());
        assert_eq!(
            policy.mode_for_role("gemini", "tie-breaker").unwrap(),
            "plan"
        );
        assert_eq!(
            policy.mode_for_role("codex", "tie-breaker").unwrap(),
            "read-only"
        );
    }

    #[test]
    fn select_tie_breaker_requires_distinct_bound_buzz_agent_and_fails_closed() {
        let mut agents = BTreeMap::new();
        agents.insert(
            "buzz-coder".to_owned(),
            BuzzAgentConfig {
                pubkey: "1".repeat(64),
                family: "openai".to_owned(),
                models: vec!["gpt-5.4".to_owned(), "gpt-5.4-mini".to_owned()],
                review_model: None,
            },
        );
        agents.insert(
            "buzz-reviewer".to_owned(),
            BuzzAgentConfig {
                pubkey: "2".repeat(64),
                family: "anthropic".to_owned(),
                models: vec!["claude-opus-4-6".to_owned(), "claude-sonnet-4-6".to_owned()],
                review_model: None,
            },
        );
        // Alias bound to the EXACT same pubkey as `buzz-reviewer`.
        agents.insert(
            "buzz-reviewer-alias".to_owned(),
            BuzzAgentConfig {
                pubkey: "2".repeat(64),
                family: "google".to_owned(),
                models: vec!["gemini-2.5-pro".to_owned()],
                review_model: None,
            },
        );
        let settings = BuzzSettings {
            cli_path: PathBuf::from("buzz"),
            channel_id: "chan-1".to_owned(),
            notify_channel_id: None,
            state_file: None,
            agents: agents.clone(),
            review_poll_interval_secs: 5,
            timeout_secs: 30,
        };
        let policy = settings.to_agent_policy().expect("buzz policy");
        let prefs = policy.effective_preferences(None);
        let avail: BTreeSet<String> = ["buzz-coder", "buzz-reviewer", "buzz-reviewer-alias"]
            .into_iter()
            .map(String::from)
            .collect();
        let cooldowns = BTreeSet::new();
        let author = RecordedParticipant::from_actor(
            &AgentActor {
                provider: "buzz-coder".to_owned(),
                model: "gpt-5.4".to_owned(),
            },
            &policy,
        );
        let primary = RecordedParticipant::from_actor(
            &AgentActor {
                provider: "buzz-reviewer".to_owned(),
                model: "claude-opus-4-6".to_owned(),
            },
            &policy,
        );

        // Neither `buzz-reviewer` (under second advertised model `claude-sonnet-4-6`),
        // nor `buzz-coder` (under `gpt-5.4-mini`), nor `buzz-reviewer-alias` (same pubkey)
        // may adjudicate the deadlock.
        assert!(
            policy
                .select_tie_breaker(
                    &prefs,
                    &avail,
                    &cooldowns,
                    &author,
                    None,
                    &[],
                    std::slice::from_ref(&primary),
                )
                .is_none(),
            "same Buzz agent or pubkey alias must never be selected as tie-breaker"
        );

        // Adding a genuinely distinct 3rd Buzz pubkey allows tie-breaker selection.
        agents.insert(
            "buzz-third".to_owned(),
            BuzzAgentConfig {
                pubkey: "3".repeat(64),
                family: "google".to_owned(),
                models: vec!["gemini-2.5-pro".to_owned()],
                review_model: None,
            },
        );
        let settings3 = BuzzSettings { agents, ..settings };
        let policy3 = settings3.to_agent_policy().expect("buzz policy 3");
        let prefs3 = policy3.effective_preferences(None);
        let avail3: BTreeSet<String> = [
            "buzz-coder",
            "buzz-reviewer",
            "buzz-reviewer-alias",
            "buzz-third",
        ]
        .into_iter()
        .map(String::from)
        .collect();
        let (tb, indep) = policy3
            .select_tie_breaker(
                &prefs3,
                &avail3,
                &cooldowns,
                &author,
                None,
                &[],
                std::slice::from_ref(&primary),
            )
            .expect("distinct 3rd Buzz pubkey should be selected");
        assert_eq!(tb.provider, "buzz-third");
        assert_eq!(
            indep,
            order_up_core::review_disputes::TieBreakerIndependence::ThirdPartyFamily
        );

        // A direct `adapter = "buzz"` provider without a bound pubkey fails closed.
        let mut unbound_policy = policy3;
        unbound_policy
            .providers
            .get_mut("buzz-third")
            .unwrap()
            .bound_agent_id = None;
        assert!(
            unbound_policy
                .select_tie_breaker(
                    &prefs3,
                    &avail3,
                    &cooldowns,
                    &author,
                    None,
                    &[],
                    std::slice::from_ref(&primary),
                )
                .is_none(),
            "unbound direct Buzz provider must fail closed"
        );

        // Hosted `paseo-buzz` policy must bind `entry.agent` (64-hex pubkey), not
        // provider ID: two hosted provider IDs pointing to the same pubkey must
        // NOT tie-break each other, and missing/invalid pubkeys must fail closed.
        let hosted_alias_json = serde_json::json!([
            {"id": "hosted-coder", "label": "Codex", "agent": "a".repeat(64), "family": "openai", "models": ["gpt-5.4"]},
            {"id": "hosted-rev", "label": "Claude", "agent": "b".repeat(64), "family": "anthropic", "models": ["claude-opus-4-6"]},
            {"id": "hosted-rev-alias", "label": "Gemini", "agent": "B".repeat(64), "family": "google", "models": ["gemini-2.5-pro"]},
            {"id": "hosted-missing-pk", "label": "NoKey", "agent": "", "family": "google", "models": ["gemini-2.5-flash"]}
        ])
        .to_string();
        let hosted_policy =
            parse_buzz_paseo_agents_policy(&hosted_alias_json, &BTreeMap::new()).unwrap();
        let hosted_prefs = hosted_policy.effective_preferences(None);
        let hosted_avail: BTreeSet<String> = [
            "hosted-coder",
            "hosted-rev",
            "hosted-rev-alias",
            "hosted-missing-pk",
        ]
        .into_iter()
        .map(String::from)
        .collect();
        let hosted_author = RecordedParticipant::from_actor(
            &AgentActor {
                provider: "hosted-coder".to_owned(),
                model: "gpt-5.4".to_owned(),
            },
            &hosted_policy,
        );
        let hosted_primary = RecordedParticipant::from_actor(
            &AgentActor {
                provider: "hosted-rev".to_owned(),
                model: "claude-opus-4-6".to_owned(),
            },
            &hosted_policy,
        );
        assert!(
            hosted_policy
                .select_tie_breaker(
                    &hosted_prefs,
                    &hosted_avail,
                    &cooldowns,
                    &hosted_author,
                    None,
                    &[],
                    std::slice::from_ref(&hosted_primary),
                )
                .is_none(),
            "hosted Buzz alias sharing pubkey or missing pubkey must fail closed"
        );

        let hosted_distinct_json = serde_json::json!([
            {"id": "hosted-coder", "label": "Codex", "agent": "a".repeat(64), "family": "openai", "models": ["gpt-5.4"]},
            {"id": "hosted-rev", "label": "Claude", "agent": "b".repeat(64), "family": "anthropic", "models": ["claude-opus-4-6"]},
            {"id": "hosted-third", "label": "Gemini", "agent": "c".repeat(64), "family": "google", "models": ["gemini-2.5-pro"]}
        ])
        .to_string();
        let hosted_policy3 =
            parse_buzz_paseo_agents_policy(&hosted_distinct_json, &BTreeMap::new()).unwrap();
        let hosted_prefs3 = hosted_policy3.effective_preferences(None);
        let hosted_avail3: BTreeSet<String> = ["hosted-coder", "hosted-rev", "hosted-third"]
            .into_iter()
            .map(String::from)
            .collect();
        let (htb, hindep) = hosted_policy3
            .select_tie_breaker(
                &hosted_prefs3,
                &hosted_avail3,
                &cooldowns,
                &hosted_author,
                None,
                &[],
                std::slice::from_ref(&hosted_primary),
            )
            .expect("hosted Buzz provider with distinct 64-hex pubkey should be selected");
        assert_eq!(htb.provider, "hosted-third");
        assert_eq!(
            hindep,
            order_up_core::review_disputes::TieBreakerIndependence::ThirdPartyFamily
        );

        // Historical Buzz binding persisted across provider removal or rebinding:
        // If `hosted-removed` originally ran on pubkey `ccc...` and was later removed
        // (while `hosted-third` now uses pubkey `ccc...` under a new name/model),
        // `hosted-third` MUST be excluded via the persisted historical pubkey.
        let removed_with_same_pk = RecordedParticipant {
            provider: "hosted-removed".to_owned(),
            model: "old-model".to_owned(),
            family: None,
            bound_agent_id: Some("c".repeat(64)),
        };
        assert!(
            hosted_policy3
                .select_tie_breaker(
                    &hosted_prefs3,
                    &hosted_avail3,
                    &cooldowns,
                    &hosted_author,
                    None,
                    &[],
                    &[hosted_primary.clone(), removed_with_same_pk.clone()],
                )
                .is_none(),
            "renamed Buzz provider reusing a removed reviewer's pubkey must be excluded"
        );
        // Same for coder rotation with a rebound/renamed Buzz provider: if attempt 1
        // was coded by a Buzz agent on pubkey `ccc...` and attempt 2 rotated to
        // `hosted-coder` (`aaa...`), `hosted-third` (`ccc...`) MUST be excluded via
        // `prior_coders`.
        assert!(
            hosted_policy3
                .select_tie_breaker(
                    &hosted_prefs3,
                    &hosted_avail3,
                    &cooldowns,
                    &hosted_author,
                    None,
                    std::slice::from_ref(&removed_with_same_pk),
                    std::slice::from_ref(&hosted_primary),
                )
                .is_none(),
            "Buzz tie-breaker sharing a rotated originating coder's historical pubkey must be excluded"
        );
        // Legacy removed provider WITHOUT a persisted historical binding fails closed
        // for Buzz candidates because historical independence cannot be established.
        let removed_legacy_unverified = RecordedParticipant {
            provider: "hosted-removed".to_owned(),
            model: "old-model".to_owned(),
            family: None,
            bound_agent_id: None,
        };
        assert!(
            hosted_policy3
                .select_tie_breaker(
                    &hosted_prefs3,
                    &hosted_avail3,
                    &cooldowns,
                    &hosted_author,
                    None,
                    &[],
                    &[hosted_primary.clone(), removed_legacy_unverified.clone()],
                )
                .is_none(),
            "removed historical provider lacking persisted pubkey binding must fail closed for Buzz tie-breakers"
        );
        // Same for a legacy rotated prior coder lacking persisted historical pubkey.
        assert!(
            hosted_policy3
                .select_tie_breaker(
                    &hosted_prefs3,
                    &hosted_avail3,
                    &cooldowns,
                    &hosted_author,
                    None,
                    std::slice::from_ref(&removed_legacy_unverified),
                    std::slice::from_ref(&hosted_primary),
                )
                .is_none(),
            "legacy prior coder lacking persisted pubkey binding must fail closed for Buzz tie-breakers"
        );
        // Legacy Buzz participant whose provider still exists in the current policy
        // (e.g. rebound from pubkey `ccc...` to `bbb...`) but lacks historical
        // `bound_agent_id` MUST fail closed so `hosted-third` (`ccc...`) cannot
        // adjudicate its own finding.
        let legacy_rebound_reviewer = RecordedParticipant {
            provider: "hosted-rev".to_owned(),
            model: "claude-opus-4-6".to_owned(),
            family: Some("anthropic".to_owned()),
            bound_agent_id: None,
        };
        assert!(
            hosted_policy3
                .select_tie_breaker(
                    &hosted_prefs3,
                    &hosted_avail3,
                    &cooldowns,
                    &hosted_author,
                    None,
                    &[],
                    &[hosted_primary.clone(), legacy_rebound_reviewer],
                )
                .is_none(),
            "legacy Buzz reviewer lacking historical bound_agent_id must fail closed even when provider still exists"
        );
        // Same for a legacy Buzz author lacking persisted coding-time binding.
        let legacy_author = RecordedParticipant {
            provider: "hosted-coder".to_owned(),
            model: "gpt-5.4".to_owned(),
            family: Some("openai".to_owned()),
            bound_agent_id: None,
        };
        assert!(
            hosted_policy3
                .select_tie_breaker(
                    &hosted_prefs3,
                    &hosted_avail3,
                    &cooldowns,
                    &legacy_author,
                    None,
                    &[],
                    std::slice::from_ref(&hosted_primary),
                )
                .is_none(),
            "legacy Buzz coder lacking coding-time bound_agent_id must fail closed"
        );
        // Removed provider WITH a validated distinct historical pubkey (`ddd...`) DOES
        // allow `hosted-third` (`ccc...`) as an independent tie-breaker.
        let removed_with_distinct_pk = RecordedParticipant {
            provider: "hosted-removed".to_owned(),
            model: "old-model".to_owned(),
            family: Some("mistral".to_owned()),
            bound_agent_id: Some("d".repeat(64)),
        };
        let (htb_ok, _) = hosted_policy3
            .select_tie_breaker(
                &hosted_prefs3,
                &hosted_avail3,
                &cooldowns,
                &hosted_author,
                None,
                std::slice::from_ref(&removed_with_distinct_pk),
                &[hosted_primary, removed_with_distinct_pk.clone()],
            )
            .expect("distinct persisted historical pubkey allows independent Buzz tie-breaker");
        assert_eq!(htb_ok.provider, "hosted-third");

        // Historical family preservation when a provider's family changes between
        // attempts: if attempt 1 was coded by `codex` (`gpt-5.4`, historical
        // `family = "openai"`), and before attempt 2 `codex`'s policy family changes
        // to `"reclassified"` while `openai-mirror` offers the same `gpt-5.4` under
        // `"openai"`, `openai-mirror/gpt-5.4` MUST be excluded via the persisted
        // historical `coder_family`.
        let dir = tempfile::tempdir().expect("tempdir");
        let fam_path = dir.path().join("agents-family-drift.toml");
        std::fs::write(
            &fam_path,
            r#"
version = 2
enrolled = ["gemini", "claude", "codex", "openai-mirror"]
[defaults]
coder = ["gemini", "claude", "codex", "openai-mirror"]
[providers.gemini]
adapter = "gemini"
family = "google"
models = ["gemini-2.5-pro"]
[providers.claude]
adapter = "claude"
family = "anthropic"
models = ["claude-opus-4-6"]
[providers.codex]
adapter = "codex"
family = "reclassified"
models = ["gpt-5.4"]
[providers.openai-mirror]
adapter = "codex"
family = "openai"
models = ["gpt-5.4"]
"#,
        )
        .unwrap();
        let fam_policy = AgentPolicy::load_from_path(&fam_path).expect("fam_policy");
        let fam_prefs = fam_policy.effective_preferences(None);
        let fam_avail: BTreeSet<String> = ["gemini", "claude", "codex", "openai-mirror"]
            .into_iter()
            .map(String::from)
            .collect();
        let rotated_author = RecordedParticipant::from_actor(
            &AgentActor {
                provider: "gemini".to_owned(),
                model: "gemini-2.5-pro".to_owned(),
            },
            &fam_policy,
        );
        let fam_reviewer = RecordedParticipant::from_actor(
            &AgentActor {
                provider: "claude".to_owned(),
                model: "claude-opus-4-6".to_owned(),
            },
            &fam_policy,
        );
        let historical_codex = RecordedParticipant {
            provider: "codex".to_owned(),
            model: "gpt-5.4".to_owned(),
            family: Some("openai".to_owned()),
            bound_agent_id: None,
        };
        assert!(
            fam_policy
                .select_tie_breaker(
                    &fam_prefs,
                    &fam_avail,
                    &cooldowns,
                    &rotated_author,
                    None,
                    std::slice::from_ref(&historical_codex),
                    std::slice::from_ref(&fam_reviewer),
                )
                .is_none(),
            "historical coder family must exclude identical model on another provider even after originating provider's family changes"
        );

        // Case-insensitive family comparison (e.g. `OpenAI` vs `openai`): a provider
        // recording `OpenAI` must exclude another provider advertising the same model
        // under `openai` AND prevent a sibling model under `openai` from qualifying as
        // `ThirdPartyFamily` or `OtherModelDifferentFamilyFromCoder`.
        let case_path = dir.path().join("agents-family-case.toml");
        std::fs::write(
            &case_path,
            r#"
version = 2
enrolled = ["gemini", "claude", "oc-upper", "oc-lower"]
[defaults]
coder = ["gemini", "claude", "oc-upper", "oc-lower"]
[providers.gemini]
adapter = "gemini"
family = "google"
models = ["gemini-2.5-pro"]
[providers.claude]
adapter = "claude"
family = "anthropic"
models = ["claude-opus-4-6"]
[providers.oc-upper]
adapter = "opencode"
family = "Reclassified"
models = ["gpt-5.4"]
[providers.oc-lower]
adapter = "opencode"
family = "openai"
models = ["gpt-5.4", "o3"]
"#,
        )
        .unwrap();
        let case_policy = AgentPolicy::load_from_path(&case_path).expect("case_policy");
        let case_prefs = case_policy.effective_preferences(None);
        let case_avail: BTreeSet<String> = ["gemini", "claude", "oc-upper", "oc-lower"]
            .into_iter()
            .map(String::from)
            .collect();
        let historical_upper_coder = RecordedParticipant {
            provider: "oc-upper".to_owned(),
            model: "gpt-5.4".to_owned(),
            family: Some("OpenAI".to_owned()),
            bound_agent_id: None,
        };
        let (case_tb, case_indep) = case_policy
            .select_tie_breaker(
                &case_prefs,
                &case_avail,
                &cooldowns,
                &rotated_author,
                None,
                std::slice::from_ref(&historical_upper_coder),
                std::slice::from_ref(&fam_reviewer),
            )
            .expect("distinct sibling model o3 should fall back to Tier 3 OtherModel");
        assert_eq!(case_tb.provider, "oc-lower");
        assert_eq!(
            case_tb.model, "o3",
            "same model gpt-5.4 under `openai` must be excluded when historical coder recorded `OpenAI`"
        );
        assert_eq!(
            case_indep,
            order_up_core::review_disputes::TieBreakerIndependence::OtherModel,
            "sibling model under `openai` must NOT claim ThirdPartyFamily or OtherModelDifferentFamilyFromCoder against historical `OpenAI`"
        );

        // Untrimmed policy families (e.g. ` OpenAI `) and whitespace-only families
        // (`   `) must normalize identically in `same_model_parts` so neither can
        // evade same-model exclusion via Tier 3.
        let ws_path = dir.path().join("agents-family-whitespace.toml");
        std::fs::write(
            &ws_path,
            r#"
version = 2
enrolled = ["gemini", "claude", "oc-spaced", "oc-blank"]
[defaults]
coder = ["gemini", "claude", "oc-spaced", "oc-blank"]
[providers.gemini]
adapter = "gemini"
family = "google"
models = ["gemini-2.5-pro"]
[providers.claude]
adapter = "claude"
family = "anthropic"
models = ["claude-opus-4-6"]
[providers.oc-spaced]
adapter = "opencode"
family = " OpenAI "
models = ["gpt-5.4"]
[providers.oc-blank]
adapter = "opencode"
family = "   "
models = ["gpt-5.4"]
"#,
        )
        .unwrap();
        let ws_policy = AgentPolicy::load_from_path(&ws_path).expect("ws_policy");
        let ws_prefs = ws_policy.effective_preferences(None);
        let ws_avail: BTreeSet<String> = ["gemini", "claude", "oc-spaced", "oc-blank"]
            .into_iter()
            .map(String::from)
            .collect();
        let normalized_coder = RecordedParticipant {
            provider: "oc-orig".to_owned(),
            model: "gpt-5.4".to_owned(),
            family: Some("openai".to_owned()),
            bound_agent_id: None,
        };
        assert!(
            ws_policy
                .select_tie_breaker(
                    &ws_prefs,
                    &ws_avail,
                    &cooldowns,
                    &rotated_author,
                    None,
                    std::slice::from_ref(&normalized_coder),
                    std::slice::from_ref(&fam_reviewer),
                )
                .is_none(),
            "untrimmed ` OpenAI ` and whitespace-only policy families must not evade same-model exclusion"
        );

        // An explicitly recorded whitespace-only family (`Some("   ")`) must NOT
        // fall through to the current policy family when the provider's family
        // changed after coding — it must fail closed against identically named
        // candidates on other families.
        let blank_recorded_coder = RecordedParticipant {
            provider: "oc-upper".to_owned(),
            model: "gpt-5.4".to_owned(),
            family: Some("   ".to_owned()),
            bound_agent_id: None,
        };
        let (blank_tb, blank_indep) = case_policy
            .select_tie_breaker(
                &case_prefs,
                &case_avail,
                &cooldowns,
                &rotated_author,
                None,
                std::slice::from_ref(&blank_recorded_coder),
                std::slice::from_ref(&fam_reviewer),
            )
            .expect("only distinct model o3 should remain as Tier 3 OtherModel");
        assert_eq!(blank_tb.provider, "oc-lower");
        assert_eq!(
            blank_tb.model, "o3",
            "explicitly blank recorded family must fail closed and exclude gpt-5.4 on another family"
        );
        assert_eq!(
            blank_indep,
            order_up_core::review_disputes::TieBreakerIndependence::OtherModel
        );
        assert!(
            case_policy.same_model(
                &AgentActor {
                    provider: "oc-lower".to_owned(),
                    model: "gpt-5.4".to_owned(),
                },
                &blank_recorded_coder.as_actor(),
                Some("   "),
            ),
            "same_model must fail closed for explicitly blank recorded family instead of falling back to current policy"
        );

        // Ordinary `select_reviewer` must also normalize families and fail closed
        // when given an explicitly blank recorded author family, never awarding
        // `OtherProvider` to an identically named model.
        let single_same_model_avail: BTreeSet<String> =
            ["oc-lower"].into_iter().map(String::from).collect();
        let (rev_actor, rev_indep) = case_policy
            .select_reviewer(
                &case_prefs,
                &single_same_model_avail,
                &cooldowns,
                &blank_recorded_coder.as_actor(),
                Some("   "),
            )
            .expect("select_reviewer with blank recorded author family");
        assert_eq!(rev_actor.provider, "oc-lower");
        assert_eq!(rev_actor.model, "gpt-5.4");
        assert_eq!(
            rev_indep,
            ReviewIndependence::FreshSession,
            "blank recorded author family must not award OtherProvider or OtherModel to identically named gpt-5.4"
        );
        // Same-case-insensitive check on `select_reviewer` with untrimmed `" OpenAI "` vs `"openai"`.
        let (_, rev_indep_case) = case_policy
            .select_reviewer(
                &case_prefs,
                &single_same_model_avail,
                &cooldowns,
                &blank_recorded_coder.as_actor(),
                Some(" OpenAI "),
            )
            .expect("select_reviewer with untrimmed mixed-case author family");
        assert_eq!(
            rev_indep_case,
            ReviewIndependence::FreshSession,
            "untrimmed mixed-case ` OpenAI ` must match `openai` in select_reviewer"
        );
    }

    #[test]
    fn floor_preferred_reviewers_and_security_lens_route_to_maple_with_graceful_fallback() {
        let dir = tempfile::tempdir().unwrap();
        let policy_path = dir.path().join("agents.toml");
        std::fs::write(
            &policy_path,
            r#"
version = 2
cooldown_hours = 4
enrolled = ["kitchen-codex", "kitchen-antigravity", "kitchen-maple"]

[defaults]
coder = ["kitchen-codex", "kitchen-antigravity", "kitchen-maple"]
reviewer = "other-provider"

[[floors]]
targets = ["keymeld", "coordinator"]
second_opinion = true
below_other_provider = "two-fresh-reviews"
preferred_reviewers = ["kitchen-maple"]

[review_fanout]
enabled = true
min_changed_files = 1
lenses = ["security"]
wait_timeout = "8m"

[review_fanout.lens_providers]
security = ["kitchen-maple"]

[providers.kitchen-codex]
adapter = "codex"
family = "openai"
models = ["gpt-6.3-astra"]
review_model = "gpt-6.3-astra"

[providers.kitchen-antigravity]
adapter = "antigravity"
family = "google"
models = ["gemini-4-neon-high"]
review_model = "gemini-4-neon-high"

[providers.kitchen-maple]
adapter = "opencode"
family = "moonshotai"
models = ["maple/kimi-k3-1-pro", "maple/glm-5-3"]
review_model = "maple/kimi-k3-1-pro"

[providers.kitchen-maple.model_families]
"maple/glm-5-3" = "zai"
"#,
        )
        .unwrap();

        let policy = AgentPolicy::load_from_path(&policy_path).expect("load v2 maple policy");
        let prefs = policy.effective_preferences(None);
        let available: BTreeSet<String> = ["kitchen-codex", "kitchen-antigravity", "kitchen-maple"]
            .into_iter()
            .map(str::to_owned)
            .collect();
        let no_cooldowns = BTreeSet::new();
        let astra_author = AgentActor {
            provider: "kitchen-codex".to_owned(),
            model: "gpt-6.3-astra".to_owned(),
        };
        let nano_author = AgentActor {
            provider: "kitchen-antigravity".to_owned(),
            model: "gemini-4-neon-high".to_owned(),
        };

        // 1. Sensitive floor prefers kitchen-maple over other eligible reviewers for Astra & Nano code.
        let ((rev, indep), second) = policy
            .review_plan(
                "keymeld",
                &prefs,
                &available,
                &no_cooldowns,
                &astra_author,
                Some("openai"),
            )
            .expect("review plan for keymeld");
        assert_eq!(rev.provider, "kitchen-maple");
        assert_eq!(rev.model, "maple/kimi-k3-1-pro");
        assert_eq!(indep, ReviewIndependence::OtherProvider);
        assert!(second.is_none());

        let ((rev_nano, indep_nano), _) = policy
            .review_plan(
                "coordinator",
                &prefs,
                &available,
                &no_cooldowns,
                &nano_author,
                Some("google"),
            )
            .expect("review plan for coordinator");
        assert_eq!(rev_nano.provider, "kitchen-maple");
        assert_eq!(indep_nano, ReviewIndependence::OtherProvider);

        // 2. Non-floor targets follow normal coder/reviewer order (not forced to Maple).
        let ((rev_other, _), _) = policy
            .review_plan(
                "trupe",
                &prefs,
                &available,
                &no_cooldowns,
                &astra_author,
                Some("openai"),
            )
            .expect("review plan for trupe");
        assert_eq!(rev_other.provider, "kitchen-antigravity");

        // 3. When Maple itself authored the change, independence still wins over preferred_reviewers.
        let maple_author = AgentActor {
            provider: "kitchen-maple".to_owned(),
            model: "maple/kimi-k3-1-pro".to_owned(),
        };
        let ((rev_self, indep_self), _) = policy
            .review_plan(
                "keymeld",
                &prefs,
                &available,
                &no_cooldowns,
                &maple_author,
                Some("moonshotai"),
            )
            .expect("review plan when maple authored");
        assert_eq!(rev_self.provider, "kitchen-codex");
        assert_eq!(indep_self, ReviewIndependence::OtherProvider);

        // 4. Security specialist routing selects kitchen-maple even on non-floor targets,
        //    and cleanly falls back to the primary reviewer when Maple is unenrolled/on cooldown.
        let cfg_path = dir.path().join("config.json");
        std::fs::write(
            &cfg_path,
            serde_json::json!({"state": dir.path().join("state"), "owner": "alice"}).to_string(),
        )
        .unwrap();
        let cfg = ControllerConfig::from_json_file(&cfg_path).expect("load minimal config");
        let fanout = cfg.effective_review_fanout(&policy);
        assert!(fanout.enabled);
        let sec_preferred = fanout
            .lens_providers
            .get(&crate::review_fanout::ReviewLens::Security)
            .expect("security lens providers");
        let sp = policy.select_specialist_reviewer(
            sec_preferred,
            &prefs,
            &available,
            &no_cooldowns,
            &astra_author,
            Some("openai"),
            &rev_other,
            None,
        );
        assert_eq!(sp.provider, "kitchen-maple");
        assert_eq!(sp.model, "maple/kimi-k3-1-pro");
        assert_eq!(
            policy.mode_for_role(&sp.provider, "review").unwrap(),
            "plan"
        );

        let maple_cooldown: BTreeSet<String> = ["kitchen-maple".to_owned()].into_iter().collect();
        let sp_fallback = policy.select_specialist_reviewer(
            sec_preferred,
            &prefs,
            &available,
            &maple_cooldown,
            &astra_author,
            Some("openai"),
            &rev_other,
            None,
        );
        assert_eq!(sp_fallback, rev_other);

        // 5. Before Maple is enrolled, floor review_plan falls back seamlessly too.
        let mut unenrolled = policy.clone();
        unenrolled.enrolled = vec!["kitchen-codex".to_owned(), "kitchen-antigravity".to_owned()];
        let ((rev_unenrolled, indep_unenrolled), _) = unenrolled
            .review_plan(
                "keymeld",
                &prefs,
                &available,
                &no_cooldowns,
                &astra_author,
                Some("openai"),
            )
            .expect("review plan when maple unenrolled");
        assert_eq!(rev_unenrolled.provider, "kitchen-antigravity");
        assert_eq!(indep_unenrolled, ReviewIndependence::OtherProvider);

        // 6. Overlapping floors: a preference-only floor (`second_opinion = false`)
        //    must NOT shadow a later matching mixed/second-opinion floor for the same target.
        let mut overlapping = policy.clone();
        overlapping.floors = vec![
            ReviewFloor {
                targets: vec!["keymeld".to_owned()],
                second_opinion: false,
                below_other_provider: ReviewFallback::TwoFreshReviews,
                preferred_reviewers: vec!["kitchen-maple".to_owned()],
            },
            ReviewFloor {
                targets: vec!["keymeld".to_owned()],
                second_opinion: true,
                below_other_provider: ReviewFallback::Mixed,
                preferred_reviewers: Vec::new(),
            },
        ];
        let ((ov_primary, ov_indep), ov_second) = overlapping
            .review_plan(
                "keymeld",
                &prefs,
                &available,
                &no_cooldowns,
                &astra_author,
                Some("openai"),
            )
            .expect("review plan for overlapping floors");
        assert_eq!(ov_primary.provider, "kitchen-maple");
        assert_eq!(ov_indep, ReviewIndependence::OtherProvider);
        let (ov_second_actor, ov_second_indep) =
            ov_second.expect("mandatory second review must not be shadowed");
        assert_eq!(ov_second_actor, astra_author);
        assert_eq!(ov_second_indep, ReviewIndependence::FreshSession);

        // 7. Specialist independence: when author is Maple/Kimi (`moonshotai`) and Maple
        //    also exposes a distinct-family model (`maple/glm-5-3`, `zai`), specialist
        //    selection picks the cross-family model on Maple. When Maple only exposes
        //    the author's exact model/family, cross-family independence wins and
        //    `select_specialist_reviewer` keeps the cross-family primary fallback.
        let sp_multi_family = policy.select_specialist_reviewer(
            sec_preferred,
            &prefs,
            &available,
            &no_cooldowns,
            &maple_author,
            Some("moonshotai"),
            &rev_self,
            None,
        );
        assert_eq!(sp_multi_family.provider, "kitchen-maple");
        assert_eq!(sp_multi_family.model, "maple/glm-5-3");

        // 8. `specialist_model` override cannot undo cross-family independence when
        //    primary reviews on Maple/GLM and author is Maple/Kimi (both with and
        //    without `lens_providers`), while a cross-family override IS honored.
        let maple_glm_primary = AgentActor {
            provider: "kitchen-maple".to_owned(),
            model: "maple/glm-5-3".to_owned(),
        };
        let sp_override_blocked = policy.select_specialist_reviewer(
            sec_preferred,
            &prefs,
            &available,
            &no_cooldowns,
            &maple_author,
            Some("moonshotai"),
            &maple_glm_primary,
            Some("maple/kimi-k3-1-pro"),
        );
        assert_eq!(sp_override_blocked, maple_glm_primary);

        let sp_override_blocked_no_pref = policy.select_specialist_reviewer(
            &[],
            &prefs,
            &available,
            &no_cooldowns,
            &maple_author,
            Some("moonshotai"),
            &maple_glm_primary,
            Some("maple/kimi-k3-1-pro"),
        );
        assert_eq!(sp_override_blocked_no_pref, maple_glm_primary);

        let mut policy_with_deepseek = policy.clone();
        policy_with_deepseek
            .providers
            .get_mut("kitchen-maple")
            .unwrap()
            .model_families
            .insert(
                "maple/deepseek-v4-1-flash-1214".to_owned(),
                "deepseek".to_owned(),
            );
        let sp_override_cross_family = policy_with_deepseek.select_specialist_reviewer(
            sec_preferred,
            &prefs,
            &available,
            &no_cooldowns,
            &maple_author,
            Some("moonshotai"),
            &maple_glm_primary,
            Some("maple/deepseek-v4-1-flash-1214"),
        );
        assert_eq!(sp_override_cross_family.provider, "kitchen-maple");
        assert_eq!(
            sp_override_cross_family.model,
            "maple/deepseek-v4-1-flash-1214"
        );

        let mut single_model_maple = policy.clone();
        single_model_maple
            .providers
            .get_mut("kitchen-maple")
            .unwrap()
            .models = vec!["maple/kimi-k3-1-pro".to_owned()];
        let sp_no_self_review = single_model_maple.select_specialist_reviewer(
            sec_preferred,
            &prefs,
            &available,
            &no_cooldowns,
            &maple_author,
            Some("moonshotai"),
            &rev_self,
            None,
        );
        assert_eq!(sp_no_self_review, rev_self);

        // 9. Unpinned two-part catalog models: a ZAI author with a catalog reviewer
        //    pinned via `review_models` to `gateway/kimi-k3-1-pro` and `specialist_model`
        //    set to `gateway/glm-5-3` must keep `gateway/kimi-k3-1-pro` in BOTH the
        //    empty-preference and non-empty-preference branches (leaf inference resolves
        //    `moonshotai` vs `zai` even without `model_families` entries).
        let mut catalog_policy = policy.clone();
        catalog_policy.enrolled.push("kitchen-gateway".to_owned());
        catalog_policy.providers.insert(
            "kitchen-gateway".to_owned(),
            ProviderSpec {
                adapter: Some("opencode".to_owned()),
                family: None,
                model_families: BTreeMap::new(),
                catalog: true,
                models: Vec::new(),
                review_model: None,
                advisor_model: None,
                recon_model: None,
                coder: Some(true),
                review: Some(true),
                advisor: None,
                recon: None,
                max_data_tier: None,
                bound_agent_id: None,
            },
        );
        let mut catalog_available = available.clone();
        catalog_available.insert("kitchen-gateway".to_owned());
        let zai_author = AgentActor {
            provider: "kitchen-openrouter".to_owned(),
            model: "openrouter/z-ai/glm-5-3".to_owned(),
        };
        let gateway_kimi_primary = AgentActor {
            provider: "kitchen-gateway".to_owned(),
            model: "gateway/kimi-k3-1-pro".to_owned(),
        };
        assert_eq!(
            catalog_policy
                .model_family_for("kitchen-gateway", "gateway/kimi-k3-1-pro")
                .as_deref(),
            Some("moonshotai")
        );
        let sp_catalog_empty = catalog_policy.select_specialist_reviewer(
            &[],
            &prefs,
            &catalog_available,
            &no_cooldowns,
            &zai_author,
            Some("z-ai"),
            &gateway_kimi_primary,
            Some("gateway/glm-5-3"),
        );
        assert_eq!(sp_catalog_empty, gateway_kimi_primary);

        let gateway_pref = vec!["kitchen-gateway".to_owned()];
        let sp_catalog_pref = catalog_policy.select_specialist_reviewer(
            &gateway_pref,
            &prefs,
            &catalog_available,
            &no_cooldowns,
            &zai_author,
            Some("z-ai"),
            &gateway_kimi_primary,
            Some("gateway/glm-5-3"),
        );
        assert_eq!(sp_catalog_pref, gateway_kimi_primary);

        // 10. When all preferred lens providers are on cooldown, a valid cross-family
        //     `specialist_model` override on `fallback.provider` still applies.
        let sp_cooldown_override = catalog_policy.select_specialist_reviewer(
            sec_preferred,
            &prefs,
            &catalog_available,
            &maple_cooldown,
            &zai_author,
            Some("z-ai"),
            &gateway_kimi_primary,
            Some("gateway/deepseek-v4-1-flash-1214"),
        );
        assert_eq!(sp_cooldown_override.provider, "kitchen-gateway");
        assert_eq!(
            sp_cooldown_override.model,
            "gateway/deepseek-v4-1-flash-1214"
        );

        // 11. Bare Antigravity orchestrator IDs (unknown vendor composition) fail
        //     closed in `model_family_for` and must NOT displace a known cross-family
        //     fallback reviewer.
        let mut agy_catalog_policy = catalog_policy.clone();
        agy_catalog_policy
            .providers
            .get_mut("kitchen-antigravity")
            .unwrap()
            .catalog = true;
        assert_eq!(
            agy_catalog_policy.model_family_for("kitchen-antigravity", "gemini-pro-orchestrator"),
            None
        );
        let claude_author = AgentActor {
            provider: "kitchen-claude".to_owned(),
            model: "claude-opus-5-5".to_owned(),
        };
        let codex_fallback = AgentActor {
            provider: "kitchen-codex".to_owned(),
            model: "gpt-6.3-astra".to_owned(),
        };
        let mut agy_orch_prefs = prefs.clone();
        agy_orch_prefs.review_models.insert(
            "kitchen-antigravity".to_owned(),
            "gemini-pro-orchestrator".to_owned(),
        );
        agy_catalog_policy
            .providers
            .get_mut("kitchen-antigravity")
            .unwrap()
            .models
            .clear();
        let agy_pref = vec!["kitchen-antigravity".to_owned()];
        let sp_orch_rejected = agy_catalog_policy.select_specialist_reviewer(
            &agy_pref,
            &agy_orch_prefs,
            &catalog_available,
            &no_cooldowns,
            &claude_author,
            Some("anthropic"),
            &codex_fallback,
            None,
        );
        assert_eq!(sp_orch_rejected, codex_fallback);

        // 12. Catalog provider configured solely via `prefs.review_models` (with no
        //     pinned `models` or `review_model`) still contributes a candidate when
        //     preferred over a distinct fallback provider.
        let mut gateway_prefs = prefs.clone();
        gateway_prefs.review_models.insert(
            "kitchen-gateway".to_owned(),
            "gateway/kimi-k3-1-pro".to_owned(),
        );
        let sp_review_models_pref = catalog_policy.select_specialist_reviewer(
            &gateway_pref,
            &gateway_prefs,
            &catalog_available,
            &no_cooldowns,
            &zai_author,
            Some("z-ai"),
            &rev_other,
            None,
        );
        assert_eq!(sp_review_models_pref.provider, "kitchen-gateway");
        assert_eq!(sp_review_models_pref.model, "gateway/kimi-k3-1-pro");
    }

    #[test]
    fn controller_config_expediter_defaults_shadow_and_supports_opt_in_active_and_off() {
        use order_up_core::expediter::ExpediterMode;

        let dir = tempfile::TempDir::new().unwrap();
        let state_dir = dir.path().join("state");

        // 1. Omitted `expediter` never auto-enables Active; effective default is Shadow.
        let default_path = dir.path().join("default.json");
        std::fs::write(
            &default_path,
            serde_json::json!({
                "state": state_dir,
                "runtime": "local",
                "owner": "alice",
                "repositories": {}
            })
            .to_string(),
        )
        .unwrap();
        let default_cfg = ControllerConfig::from_json_file(&default_path).unwrap();
        assert!(default_cfg.expediter.is_none());
        assert!(!default_cfg.expediter_stall_inspections);
        assert_eq!(
            crate::expediter::effective_expediter_config(&default_cfg).mode,
            ExpediterMode::Shadow
        );

        // 2. Explicit opt-in `expediter.mode = "active"` loads and validates cleanly.
        let active_path = dir.path().join("active.json");
        std::fs::write(
            &active_path,
            serde_json::json!({
                "state": state_dir,
                "runtime": "local",
                "owner": "alice",
                "repositories": {},
                "expediter_stall_inspections": true,
                "expediter": {
                    "mode": "active",
                    "sweep_interval_secs": 120,
                    "pr_ci_grace_secs": 300
                }
            })
            .to_string(),
        )
        .unwrap();
        let active_cfg = ControllerConfig::from_json_file(&active_path).unwrap();
        let eff_active = crate::expediter::effective_expediter_config(&active_cfg);
        assert_eq!(eff_active.mode, ExpediterMode::Active);
        assert!(active_cfg.expediter_stall_inspections);
        assert_eq!(eff_active.sweep_interval_secs, 120);
        assert_eq!(eff_active.pr_ci_grace_secs, 300);

        // 3. Explicit kill switch `expediter.mode = "off"` loads cleanly.
        let off_path = dir.path().join("off.json");
        std::fs::write(
            &off_path,
            serde_json::json!({
                "state": state_dir,
                "runtime": "local",
                "owner": "alice",
                "repositories": {},
                "expediter": { "mode": "off" }
            })
            .to_string(),
        )
        .unwrap();
        let off_cfg = ControllerConfig::from_json_file(&off_path).unwrap();
        assert_eq!(
            crate::expediter::effective_expediter_config(&off_cfg).mode,
            ExpediterMode::Off
        );

        // 4. Unknown mode or out-of-range grace fails closed during config load.
        let bad_mode_path = dir.path().join("bad-mode.json");
        std::fs::write(
            &bad_mode_path,
            serde_json::json!({
                "state": state_dir,
                "runtime": "local",
                "owner": "alice",
                "repositories": {},
                "expediter": { "mode": "autonomous" }
            })
            .to_string(),
        )
        .unwrap();
        assert!(ControllerConfig::from_json_file(&bad_mode_path).is_err());

        let bad_grace_path = dir.path().join("bad-grace.json");
        std::fs::write(
            &bad_grace_path,
            serde_json::json!({
                "state": state_dir,
                "runtime": "local",
                "owner": "alice",
                "repositories": {},
                "expediter": { "mode": "active", "pr_ci_grace_secs": 5 }
            })
            .to_string(),
        )
        .unwrap();
        assert!(ControllerConfig::from_json_file(&bad_grace_path).is_err());
    }

    #[test]
    fn data_tier_filters_providers_across_all_roles_and_fails_closed_on_pins() {
        use order_up_core::config::DataTier;

        let raw = r#"
version = 2
enrolled = ["kitchen-grok", "kitchen-codex", "kitchen-maple"]
default_order = ["kitchen-grok", "kitchen-codex", "kitchen-maple"]

[defaults]
coder = ["kitchen-grok", "kitchen-codex", "kitchen-maple"]
advisor = ["kitchen-grok", "kitchen-codex", "kitchen-maple"]
recon = ["kitchen-grok", "kitchen-maple"]

[providers.kitchen-grok]
adapter = "grok"
family = "x-ai"
models = ["grok-4.6"]
review_model = "grok-4.6"
recon_model = "grok-4.6"
max_data_tier = "public"

[providers.kitchen-codex]
adapter = "codex"
family = "openai"
models = ["gpt-6.2-sol"]
review_model = "gpt-6.2-sol"
max_data_tier = "private"

[providers.kitchen-maple]
adapter = "opencode"
family = "deepseek"
models = ["maple/deepseek-v4-1-flash-1214"]
review_model = "maple/deepseek-v4-1-flash-1214"
recon_model = "maple/deepseek-v4-1-flash-1214"
max_data_tier = "confidential"
"#;
        let base: AgentPolicy = toml::from_str(raw).unwrap();
        let avail: BTreeSet<String> = ["kitchen-grok", "kitchen-codex", "kitchen-maple"]
            .into_iter()
            .map(str::to_owned)
            .collect();
        let none = BTreeSet::new();

        // 1. Public target admits public-only Grok first.
        let public_policy = base.for_data_tier(DataTier::Public);
        let public_prefs = public_policy.effective_preferences(None);
        assert_eq!(
            public_policy
                .select_coder(&public_prefs, &avail, &none)
                .unwrap()
                .provider,
            "kitchen-grok"
        );
        assert_eq!(
            public_policy
                .select_recon(&public_prefs, &avail, &none)
                .unwrap()
                .provider,
            "kitchen-grok"
        );

        // 2. Private target blocks Grok across coder, reviewer, advisor, recon, and explicit pins.
        let private_policy = base.for_data_tier(DataTier::Private);
        let private_prefs = private_policy.effective_preferences(None);
        let private_coder = private_policy
            .select_coder(&private_prefs, &avail, &none)
            .unwrap();
        assert_eq!(private_coder.provider, "kitchen-codex");
        let (private_rev, _) = private_policy
            .select_reviewer(
                &private_prefs,
                &avail,
                &none,
                &private_coder,
                Some("openai"),
            )
            .unwrap();
        assert_eq!(private_rev.provider, "kitchen-maple");
        let (private_adv, _) = private_policy
            .select_advisor(
                &private_prefs,
                &avail,
                &none,
                &private_coder,
                Some("openai"),
                true,
            )
            .unwrap();
        assert_eq!(private_adv.provider, "kitchen-maple");
        assert_eq!(
            private_policy
                .select_recon(&private_prefs, &avail, &none)
                .unwrap()
                .provider,
            "kitchen-maple"
        );
        let grok_pin = AgentPreferences {
            coder: Some("kitchen-grok".into()),
            ..private_prefs.clone()
        };
        assert!(private_policy
            .select_coder(&grok_pin, &avail, &none)
            .is_err());

        // 3. Confidential target admits only confidential-cleared providers (Maple).
        let conf_policy = base.for_data_tier(DataTier::Confidential);
        let conf_prefs = conf_policy.effective_preferences(None);
        assert_eq!(
            conf_policy
                .select_coder(&conf_prefs, &avail, &none)
                .unwrap()
                .provider,
            "kitchen-maple"
        );
        let codex_pin = AgentPreferences {
            coder: Some("kitchen-codex".into()),
            ..conf_prefs
        };
        assert!(conf_policy.select_coder(&codex_pin, &avail, &none).is_err());

        // 4. enrolled_providers() and mode_for_role() enforce active_data_tier as defense in depth.
        assert_eq!(
            private_policy.enrolled_providers(),
            ["kitchen-codex", "kitchen-maple"]
                .into_iter()
                .map(str::to_owned)
                .collect()
        );
        assert!(private_policy
            .mode_for_role("kitchen-grok", "review")
            .is_err());
        assert!(public_policy
            .mode_for_role("kitchen-grok", "review")
            .is_ok());
        // 5. Bare provider names resolve cleanly to `kitchen-*` entries in mode_for_role.
        assert!(private_policy.mode_for_role("codex", "implement").is_ok());
        assert!(private_policy.mode_for_role("grok", "implement").is_err());
        assert!(public_policy.mode_for_role("grok", "implement").is_ok());
    }
}
