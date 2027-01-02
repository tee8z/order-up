//! Main order up controller runtime: exclusive `controller.lock` guard, startup
//! recovery, 10-second tick scheduler, background worker supervision, and full
//! RPC command dispatcher for the order up controller.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::fs::{File, OpenOptions, TryLockError};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Weak};
use std::time::{Duration, Instant};

use anyhow::{anyhow, bail, ensure, Context, Result};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use time::OffsetDateTime;
use tokio::sync::{watch, Mutex, Notify};
use tokio_util::sync::CancellationToken;
use tracing::Instrument as _;
use uuid::Uuid;

use order_up_adapters::buzz::{BuzzNotifyClient, BuzzRelayClient};
use order_up_adapters::cluster::{
    classify_cluster_capacity, ClusterCapacityPolicy, ClusterCapacitySource, ClusterSnapshot,
    HttpClusterCapacitySource, KubernetesClusterClient, KubernetesClusterConfig,
    RemoteExecutionBackend, SandboxControl, WorkerTaskHandle, WorkerTaskRequest,
};
use order_up_adapters::command::{CommandRunner, TokioCommandRunner};
use order_up_adapters::git::GitOps;
use order_up_adapters::github::{parse_pr_ref, GhCliClient, GitHub, PullRequestState};
use order_up_adapters::notify::{announce, Notification, NotifyChannel, NtfyClient};
use order_up_adapters::paseo::{
    FindSessionQuery, LaunchWatcherRequest, ObservedSession, Paseo, PaseoCliClient, PaseoConfig,
    ProviderInfo, ProviderModel,
};
use order_up_adapters::paseo_usage::PaseoUsageObservation;
use order_up_adapters::tracker::{CreateIssueRequest, Issue, LificClient, LificConfig, Tracker};
use order_up_adapters::verifier::{KitchenCheckRunner, Verifier};
use order_up_core::capacity::{
    CapacityScope, CapacityVerdict, CapacityView, ReservationLedger, ReserveOutcome, ReserveRequest,
};
use order_up_core::dreams::{
    DreamsSweepState, DEFAULT_DREAMS_INTERVAL_SECS, DREAMS_SWEEP_SETTING_KEY,
    MAX_DREAMS_LESSON_LIMIT,
};
use order_up_core::evals::{EvalKind, EvalRunRecord, EvalRunStatus, RecordEvalRunRequest};
use order_up_core::forge::PrRef;
use order_up_core::land_queue::{stack_parent_for_enqueue, would_create_stack_cycle};
use order_up_core::lessons::{
    friction_upkeep_fingerprint, lint_graduation_clusters, lint_graduation_rule_ref,
    rule_promotions, run_task_kind, skill_consolidate_lesson_ids, test_weeding_issue_uuid,
    test_weeding_retry_run_id, ConsolidationBrief, BOOTSTRAP_VERIFICATION_TASK,
    FRICTION_UPKEEP_TASK, LINT_GRADUATION_TASK, PR_REVIEW_TASK, PR_REVISE_TASK,
    REGRESSION_FIX_TASK, SKILL_CONSOLIDATE_TASK, TEST_WEEDING_TASK,
};
use order_up_core::provider_onboarding::{
    PersistedOnboardingSession, ProviderConnectionSnapshot, ProviderHostMode, ProviderInstanceId,
};
use order_up_core::workstreams::PaseoDecisionChat;
use order_up_core::{format_utc_seconds, OrderUpError};
use order_up_db::{
    AbandonPublicationRequest, EnqueueLandOutcome, EnqueueLandRequest, InsertRunOutcome,
    InsertRunRequest, OrderLookup, OrderUpWriteDb, OrderWriteError, RecordWorkLessonRequest,
    RecoveryOutcome, ACTIVE_STAGES, WAITING_STAGES,
};
use order_up_gate::rollout::RolloutGuard;

use crate::builder_watcher::{
    apply_planned_remediation_to_snapshot, apply_resolved_escalations, build_watcher_prompt,
    collect_diagnostic_snapshot_with_history, compute_alert_signature, decide_ai_wakeup,
    default_gate_history_dir, default_gate_pool_dir, escalation_needs_you_items, evaluate_tripwire,
    file_proposed_issues, format_rfc3339, is_builder_reserved, parse_watcher_verdict,
    read_gate_history_diag, reconcile_escalations_with_tracker, record_escalations,
    select_watcher_actor, validate_remediation, watcher_verdict_schema, BuilderWatcherState,
    GateHistoryDiag, RemediationCheck, WakeupTrigger, WatcherActionRecord, WatcherMode,
    WatcherRunRecord, BUILDER_WATCHER_SETTING_KEY,
};
use crate::config::{AgentRole, ControllerConfig, RemoteVerifier};
use crate::land_queue::{
    order_repositories_fairly, plan_idle_repository_land_work,
    process_land_queue_tick_with_throttle, reconcile_dequeued_entries_now,
    reconcile_dequeued_entries_with_throttle, run_repository_land_work, run_standalone_pr_verify,
    DequeuedReconcileThrottle, InFlightLandFilter, LandQueueDeps, PrVerifyOutcome,
};
use crate::metrics_export::{render_monitoring_snapshot, write_atomic, DEFAULT_METRICS_PATH};
use crate::monitoring::{issue_needs_owner, triage_with_discovery, TriageSchedule};
use crate::outbox::flush_outbox;
use crate::paseo_watch::{
    load_paseo_watch_state, persist_paseo_watch_outcome, watch_paseo_releases, PaseoWatchOutcome,
    DEFAULT_PASEO_NPM_URL, PASEO_WATCH_BACKOFF_SECS,
};
use crate::pipeline::{
    clip_lesson_summary, sandbox_status, CoderPollTrackers, PipelineContext, StepSupervisor,
};
use crate::pr_watch::{watch_abandoned_publication, watch_open_prs_with_locks};
use crate::quota_shadow::{self, Candidate, ShadowBackend};
use crate::rollout_receipts::{collect_rollouts, load_sources, resolve_rollout_commits};
use crate::worktree_hygiene::{
    is_disk_pressure, load_worktree_hygiene_state, run_hygiene_sweep, WorktreeHygieneRuntime,
    WorktreeSweepReport, WorktreeSweepTrigger, DEFAULT_DISK_PRESSURE_COOLDOWN_SECS,
    DISK_CHECK_INTERVAL_SECS, WORKTREE_HYGIENE_BACKOFF_SECS,
};

mod auto_bounds;
pub mod buzz_intake;
pub mod decision_chat;
mod discovery;
mod draft_actions;
mod git_enrollment;
mod publication_status;
pub mod repair_events;
mod reply_delivery;
mod update_branch;
mod verification_report;
pub(crate) use git_enrollment::{
    auto_enroll_open_pr, verify_land_policy, verify_land_policy_for_merge,
};

/// Injectable dependencies for constructing a [`Controller`] (production or test doubles).
pub struct ControllerDeps {
    pub config: Arc<ControllerConfig>,
    pub db: Arc<OrderUpWriteDb>,
    pub tracker: Arc<dyn Tracker>,
    pub github: Arc<dyn GitHub>,
    pub paseo: Arc<dyn Paseo>,
    pub verifier: Arc<dyn Verifier>,
    pub git: GitOps,
    pub runner: Arc<dyn CommandRunner>,
    pub channels: Vec<Arc<dyn NotifyChannel>>,
    pub inputs_dir: Arc<Path>,
    pub enforce_signing: bool,
    pub enforce_secret_scan: bool,
    pub rollout_owner_uid: Option<u32>,
    /// Optional pluggable Kubernetes / remote cluster capacity source (`LAB-109`).
    pub cluster_capacity: Option<Arc<dyn ClusterCapacitySource>>,
    /// Optional pluggable Sandbox lifecycle control hook (`LAB-109`).
    pub sandbox_control: Option<Arc<dyn SandboxControl>>,
    /// Optional pluggable headless worker execution backend (`LAB-109`).
    pub remote_execution: Option<Arc<dyn RemoteExecutionBackend>>,
}

/// Select the Paseo daemon the way the Paseo CLI does: `PASEO_HOST` names an
/// endpoint, otherwise `PASEO_HOME` (or `~/.paseo`) names a local home. Setting both
/// is ambiguous and refused.
fn paseo_daemon_selector(
    host: Option<std::ffi::OsString>,
    home: Option<std::ffi::OsString>,
    user_home: Option<std::ffi::OsString>,
) -> Result<(PathBuf, Option<String>)> {
    let host = host.filter(|v| !v.is_empty());
    let home = home.filter(|v| !v.is_empty()).map(PathBuf::from);
    if host.is_some() && home.is_some() {
        bail!("PASEO_HOST and PASEO_HOME are both set; set only one");
    }
    let host = match host {
        Some(host) => Some(
            host.into_string()
                .map_err(|_| anyhow!("PASEO_HOST must be valid UTF-8"))?,
        ),
        None => None,
    };
    let home = home
        .or_else(|| user_home.map(|h| PathBuf::from(h).join(".paseo")))
        .unwrap_or_else(|| PathBuf::from("/tmp/.paseo"));
    Ok((home, host))
}

impl ControllerDeps {
    /// Construct production controller dependencies from `config.json`.
    pub fn production(config: ControllerConfig, db: Arc<OrderUpWriteDb>) -> Result<Self> {
        let runner: Arc<dyn CommandRunner> = Arc::new(TokioCommandRunner::new());
        let tracker: Arc<dyn Tracker> = if let Some(linear) = &config.linear {
            if config.lific_url.is_some() || config.key_file.is_some() {
                bail!("Choose either Linear or Lific credentials");
            }
            Arc::new(order_up_adapters::linear::LinearClient::new(
                linear.clone(),
            )?)
        } else {
            match (
                config
                    .lific_url
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty()),
                config.key_file.as_deref(),
            ) {
                (Some(url), Some(key_file)) => {
                    Arc::new(LificClient::new(LificConfig::new(url, key_file))?)
                }
                _ => Arc::new(order_up_adapters::tracker::NoopTracker),
            }
        };
        let is_local = config.runtime == order_up_core::config::RuntimeMode::Local;
        let github: Arc<dyn GitHub> = if is_local {
            Arc::new(GhCliClient::new(runner.clone()))
        } else {
            Arc::new(order_up_adapters::github_http::HttpGitHubClient::from_env(
                Some(!config.github_write_enabled),
            )?)
        };
        let mut channels: Vec<Arc<dyn NotifyChannel>> = Vec::new();
        if let Some(ref ntfy) = config.ntfy {
            channels.push(Arc::new(NtfyClient::new(ntfy.to_ntfy_config())?));
        }
        if let Some(ref je) = config.job_events {
            crate::job_events::expand_job_events_config(je).validate()?;
        }
        config.external_feedback.validate()?;
        let paseo: Arc<dyn Paseo> = if let Some(ref buzz) = config.buzz {
            let buzz_cfg = buzz.to_buzz_config(&config.state, config.job_events.as_ref());
            let relay = BuzzRelayClient::new(runner.clone(), buzz_cfg.clone())?;
            channels.push(Arc::new(BuzzNotifyClient::from_buzz_config(
                runner.clone(),
                &buzz_cfg,
            )?));
            Arc::new(relay)
        } else {
            let (paseo_home, paseo_host) = paseo_daemon_selector(
                std::env::var_os("PASEO_HOST"),
                std::env::var_os("PASEO_HOME"),
                std::env::var_os("HOME"),
            )?;
            let mut paseo_cfg = if is_local {
                PaseoConfig::new(paseo_home)
            } else {
                PaseoConfig::hosted(paseo_home)
            };
            if let Some(host) = paseo_host {
                paseo_cfg = paseo_cfg.with_host(host);
            }
            if let Some(ref remote_cwd) = config.remote_paseo_cwd {
                paseo_cfg = paseo_cfg.with_remote_cwd(remote_cwd.clone());
            }
            Arc::new(PaseoCliClient::new(runner.clone(), paseo_cfg))
        };
        let git = if is_local {
            GitOps::new(runner.clone())
        } else {
            // Hosted Paseo daemons configure Git credentials in `~/.gitconfig`
            // (e.g. `paseo-code credential`) and do not install the `gh` CLI.
            GitOps::new(runner.clone()).without_gh_credential_helper()
        };
        let mut cluster_capacity: Option<Arc<dyn ClusterCapacitySource>> = None;
        let mut sandbox_control: Option<Arc<dyn SandboxControl>> = None;
        let mut kubernetes = None;
        if is_local {
            if config.cluster.is_some() {
                bail!("cluster backend is not supported in runtime = \"local\" mode");
            }
        } else if let Some(ref cluster_cfg) = config.cluster {
            let mode = cluster_cfg.mode.trim().to_ascii_lowercase();
            match mode.as_str() {
                "http" => {
                    if let Some(ref url) = cluster_cfg.snapshot_url {
                        cluster_capacity = Some(Arc::new(HttpClusterCapacitySource::new(
                            url.clone(),
                            std::env::var("ORDER_UP_CLUSTER_TOKEN").ok(),
                            Duration::from_secs(cluster_cfg.timeout_secs.max(2)),
                        )?));
                    }
                }
                "kubernetes" | "k8s" => {
                    if let Some(k8s_cfg) = cluster_cfg.to_k8s_config() {
                        let k8s = Arc::new(KubernetesClusterClient::new(k8s_cfg)?);
                        cluster_capacity = Some(k8s.clone());
                        sandbox_control = Some(k8s.clone());
                        kubernetes = Some(k8s);
                    }
                }
                other => {
                    bail!("Unsupported cluster.mode `{other}` (expected `kubernetes` or `http`)")
                }
            }
        } else if let Some(k8s_cfg) = KubernetesClusterConfig::from_env() {
            let k8s = Arc::new(KubernetesClusterClient::new(k8s_cfg)?);
            cluster_capacity = Some(k8s.clone());
            sandbox_control = Some(k8s.clone());
            kubernetes = Some(k8s);
        }
        let remote_execution = kubernetes
            .as_ref()
            .map(|client| client.clone() as Arc<dyn RemoteExecutionBackend>);
        let (verifier, inputs_dir, rollout_owner_uid): (Arc<dyn Verifier>, PathBuf, Option<u32>) =
            match config.runtime {
                order_up_core::config::RuntimeMode::Local => (
                    Arc::new(KitchenCheckRunner::from_system_default()?),
                    PathBuf::from("/var/lib/paseo-kitchen/inputs"),
                    Some(0),
                ),
                order_up_core::config::RuntimeMode::Remote
                    if config.remote_verifier == RemoteVerifier::Sandbox =>
                {
                    let client = kubernetes.ok_or_else(|| {
                        anyhow!("remote_verifier sandbox requires Kubernetes worker claims")
                    })?;
                    let template = config.remote_verifier_template.as_deref().ok_or_else(|| {
                        anyhow!("sandbox verification requires remote_verifier_template")
                    })?;
                    let mut sandbox_verifier =
                        order_up_adapters::verifier::RemoteSandboxVerifier::new(
                            Arc::new(ShadowBackend {
                                namespace: client.namespace().to_owned(),
                                client,
                                db: db.clone(),
                            }),
                            template,
                            Arc::new(crate::sandbox::OwnerJournal(db.clone())),
                        )?;
                    if !config.sandbox_templates.is_empty() {
                        sandbox_verifier = sandbox_verifier
                            .with_allowed_templates(config.sandbox_templates.keys().cloned())?;
                    }
                    (
                        Arc::new(sandbox_verifier),
                        config.state.join("inputs"),
                        None,
                    )
                }
                order_up_core::config::RuntimeMode::Remote => (
                    Arc::new(order_up_adapters::verifier::RemoteCiVerifier::with_github(
                        github.clone(),
                        order_up_adapters::verifier::RemoteCiVerifierConfig {
                            require_checks: config.remote_ci_require_checks,
                            required_actions_check: config.remote_ci_required_actions_check.clone(),
                            ..Default::default()
                        },
                    )),
                    config.state.join("inputs"),
                    None,
                ),
            };
        Ok(Self {
            config: Arc::new(config),
            db,
            tracker,
            github,
            paseo,
            verifier,
            git,
            runner,
            channels,
            inputs_dir: Arc::from(inputs_dir),
            enforce_signing: is_local,
            enforce_secret_scan: is_local,
            rollout_owner_uid,
            cluster_capacity,
            sandbox_control,
            remote_execution,
        })
    }
}

/// Summary of actions performed during one [`Controller::run_tick`] pass.
#[derive(Debug, Clone, Default)]
pub struct TickReport {
    pub outbox_flushed: usize,
    pub rollouts_collected: usize,
    pub prs_settled: usize,
    pub auto_revisions_queued: usize,
    pub expediter_proposals_recorded: usize,
    pub expediter_actions_executed: usize,
    pub expediter_actions_deferred: usize,
    pub expediter_actions_failed: usize,
    pub stations_visited: usize,
    pub offers_created: usize,
    pub land_merged: usize,
    pub land_dequeued: usize,
    pub dispatched_runs: Vec<String>,
}

struct InFlightLandTask {
    target_ids: BTreeSet<String>,
    entry_ids: BTreeSet<i64>,
    handle: tokio::task::JoinHandle<()>,
}

const MAX_CONCURRENT_PR_VERIFIES: usize = 2;

struct InFlightPrVerifyTask {
    job_id: String,
    target_id: String,
    repository: String,
    pr_number: u64,
    branch: String,
    head: String,
    log_path: String,
    started_at: String,
    cancel: CancellationToken,
    handle: tokio::task::JoinHandle<()>,
}

struct TickState {
    supervisor: StepSupervisor,
    station_cursor: String,
    offer_cursor: String,
    next_pr_watch: Option<Instant>,
    pr_watch_observations_tainted: bool,
    next_rollout_read: Option<Instant>,
    next_pending_coder_cleanup: Option<Instant>,
    pending_coder_cleanup_task: Option<(CancellationToken, tokio::task::JoinHandle<()>)>,
    next_pub_watch: Option<Instant>,
    next_metrics: Option<Instant>,
    next_cluster_metrics: Option<Instant>,
    pairing_table: String,
    next_board_refresh: Option<Instant>,
    next_land_queue: Option<Instant>,
    next_land_queue_by_repo: BTreeMap<String, Instant>,
    land_queue_dispatch_seq: u64,
    last_land_queue_dispatched: BTreeMap<String, u64>,
    land_queue_tasks: BTreeMap<String, InFlightLandTask>,
    git_queue_task: Option<tokio::task::JoinHandle<()>>,
    pr_verify_tasks: BTreeMap<(String, u64, String), InFlightPrVerifyTask>,
    cancelled_pr_verify_handles: Vec<tokio::task::JoinHandle<()>>,
    land_dequeued_reconcile_throttle: Option<DequeuedReconcileThrottle>,
    land_dequeued_reconcile_task: Option<tokio::task::JoinHandle<DequeuedReconcileThrottle>>,
    next_builder_watcher: Option<Instant>,
    builder_watcher_task: Option<tokio::task::JoinHandle<()>>,
    next_expediter_sweep: Option<Instant>,
    discovery_cancel: Option<CancellationToken>,
    discovery_task: Option<tokio::task::JoinHandle<()>>,
    next_paseo_watch_unix: Option<i64>,
    paseo_watch_task: Option<tokio::task::JoinHandle<()>>,
    next_worktree_hygiene_unix: Option<i64>,
    last_disk_pressure_spawn_unix: Option<i64>,
    next_worktree_disk_check: Option<Instant>,
    worktree_hygiene_task: Option<(CancellationToken, tokio::task::JoinHandle<()>)>,
    next_nightly_check_unix: Option<i64>,
    nightly_sweep_cancel: Option<CancellationToken>,
    nightly_sweep_task: Option<tokio::task::JoinHandle<()>>,
    eval_run_cancel: Option<CancellationToken>,
    eval_run_tasks: tokio::task::JoinSet<()>,
    next_dreams_check_unix: Option<i64>,
    next_interview_unix: Option<i64>,
    interview_task: Option<tokio::task::JoinHandle<()>>,
    next_needs_you_sweep_unix: Option<i64>,
    needs_you_sweep_task: Option<tokio::task::JoinHandle<()>>,
    needs_you_sweep_cursor: Arc<std::sync::Mutex<Option<String>>>,
    next_quality_scorers_unix: Option<i64>,
    quality_scorers_task: Option<(CancellationToken, tokio::task::JoinHandle<()>)>,
    capacity_ledger: ReservationLedger,
}

/// Lock-free CAS soft-lock guard ensuring single-flight on-demand eval launches
/// without a `Semaphore`. Dropping the guard (on normal completion, early return,
/// cancellation, or panic) atomically releases the slot.
struct EvalRunGuard {
    active: Arc<AtomicBool>,
}

impl EvalRunGuard {
    fn try_acquire(active: &Arc<AtomicBool>) -> Option<Self> {
        active
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .ok()
            .map(|_| Self {
                active: Arc::clone(active),
            })
    }
}

impl Drop for EvalRunGuard {
    fn drop(&mut self) {
        self.active.store(false, Ordering::Release);
    }
}

/// Pure dispatch classification for a waiting run before quota/capacity/lane checks.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DispatchKind {
    Ignored,
    ActiveCoderPoll,
    CoderStart,
    StageStart,
    Verification,
    Lane(&'static str),
    Other,
}

impl DispatchKind {
    fn is_start(self) -> bool {
        matches!(self, Self::CoderStart | Self::StageStart)
    }

    fn is_heavy(self) -> bool {
        matches!(self, Self::StageStart | Self::Verification)
    }

    fn lane(self) -> Option<&'static str> {
        match self {
            Self::StageStart | Self::Verification => Some("verification"),
            Self::Lane(name) => Some(name),
            Self::Ignored | Self::ActiveCoderPoll | Self::CoderStart | Self::Other => None,
        }
    }
}

fn classify_pending_run(
    run: &order_up_core::model::RunRow,
    owned: &HashSet<String>,
) -> DispatchKind {
    if owned.contains(&run.id) || run.stage == "ready" {
        return DispatchKind::Ignored;
    }
    if run.is_cancelled()
        && !matches!(
            run.stage.as_str(),
            "publishing" | "publication_attention" | "publication_retry"
        )
    {
        return DispatchKind::Ignored;
    }
    match run.stage.as_str() {
        "coding" => DispatchKind::ActiveCoderPoll,
        "queued" if run.stage_id.is_empty() => DispatchKind::CoderStart,
        "queued" => DispatchKind::StageStart,
        "verification_queued" => DispatchKind::Verification,
        "review_queued" => DispatchKind::Lane("review"),
        "publish_queued" | "publication_attention" | "publication_retry" | "publishing" => {
            DispatchKind::Lane("publication")
        }
        _ => DispatchKind::Other,
    }
}

/// Result of evaluating one due target during a scheduled dreams (`skill-consolidate`) sweep.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DreamsTargetSweepOutcome {
    pub target_id: String,
    /// One of `"queued"`, `"below_threshold"`, `"already_active"`, or `"error"`.
    pub outcome: String,
    pub run_id: Option<String>,
    pub unconsolidated_lessons: u64,
}

/// Summary of one declarative AST lint graduation triage pass for a target.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct LintGraduationTriageSummary {
    pub target_id: String,
    pub clusters_found: usize,
    pub queued_runs: Vec<String>,
    pub deduped_existing: usize,
    pub cooling_down_failed: usize,
    pub exhausted_failed: usize,
    pub skipped_cap: usize,
    pub skipped_git_queue: bool,
}

/// Summary of one scheduled read-only test-suite weeding audit pass for a target.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TestWeedingTriageSummary {
    pub target_id: String,
    pub findings_found: usize,
    pub baseline_test_count: usize,
    pub queued_runs: Vec<String>,
    pub deduped_existing: usize,
    pub cooling_down_failed: usize,
    pub exhausted_failed: usize,
    pub skipped_cap: usize,
    pub skipped_git_queue: bool,
    pub skipped_no_mirror: bool,
}

/// Cooldown after a terminal lint-graduation failure before retrying the same rule.
const LINT_GRADUATION_FAILURE_COOLDOWN_SECS: i64 = 24 * 60 * 60;
/// Maximum automatic retries per evidence snapshot after terminal failure (3 total attempts).
const MAX_LINT_GRADUATION_RETRIES_PER_EVIDENCE: usize = 2;

fn parse_run_timestamp_unix(raw: &str) -> Option<i64> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return None;
    }
    if let Ok(dt) = OffsetDateTime::parse(trimmed, &time::format_description::well_known::Rfc3339) {
        return Some(dt.unix_timestamp());
    }
    if trimmed.len() == 19 && trimmed.as_bytes().get(10) == Some(&b' ') {
        let normalized = format!("{}T{}Z", &trimmed[..10], &trimmed[11..]);
        return OffsetDateTime::parse(&normalized, &time::format_description::well_known::Rfc3339)
            .ok()
            .map(|dt| dt.unix_timestamp());
    }
    None
}

struct SkillConsolidateQueueRequest<'a> {
    trigger: order_up_db::DreamTrigger,
    area: Option<&'a str>,
    profile: &'a order_up_core::config::TargetProfile,
    target_id: &'a str,
    limit: i64,
    min_lessons: u64,
    dry_run: bool,
    title: Option<String>,
    requested_identifier: Option<&'a str>,
    attach_kind: Option<String>,
}

enum SkillConsolidateQueueOutcome {
    Skipped(order_up_db::DreamSkip),
    BelowThreshold {
        brief: ConsolidationBrief,
    },
    DryRun {
        brief: ConsolidationBrief,
    },
    Suppressed {
        reason: String,
        run_id: String,
        stage: String,
        brief: ConsolidationBrief,
    },
    Queued {
        run_id: String,
        identifier: String,
        order_id: Option<String>,
        brief: ConsolidationBrief,
    },
}

/// Exclusive `flock` guard preventing two controller processes from running on
/// the same state directory.
pub struct ControllerLock {
    file: File,
}

impl ControllerLock {
    pub fn acquire(state_dir: &std::path::Path) -> Result<Self> {
        std::fs::create_dir_all(state_dir)?;
        let path = state_dir.join("controller.lock");
        let file = OpenOptions::new().create(true).append(true).open(&path)?;
        match file.try_lock() {
            Ok(()) => Ok(Self { file }),
            Err(TryLockError::WouldBlock) => bail!("The controller is already running"),
            Err(TryLockError::Error(error)) => {
                Err(error).with_context(|| format!("lock {}", path.display()))
            }
        }
    }
}

impl Drop for ControllerLock {
    fn drop(&mut self) {
        // A concurrent fork can keep the open file description alive until exec.
        // Release the lock as soon as the last guard owner is gone.
        if let Err(error) = self.file.unlock() {
            tracing::warn!(%error, "failed to release controller.lock");
        }
    }
}

const LIVE_PROVIDERS_TTL: Duration = Duration::from_secs(30);
const LIVE_PROVIDERS_MAX_STALE: Duration = Duration::from_secs(120);
const LIVE_USAGE_TTL: Duration = Duration::from_secs(30);
const LIVE_USAGE_MAX_STALE: Duration = Duration::from_secs(600);
const MODEL_CATALOG_TTL: Duration = Duration::from_secs(60);
const MODEL_CATALOG_TIMEOUT: Duration = Duration::from_secs(5);
const VERIFIER_READY_TTL: Duration = Duration::from_secs(120);
const VERIFIER_NOT_READY_TTL: Duration = Duration::from_secs(15);

/// Per-key async serialization backed by a weak map so idle keys self-evict
/// automatically once the last holder or waiter drops its guard.
pub(crate) struct KeyedAsyncLocks<K> {
    active: std::sync::Mutex<BTreeMap<K, Weak<Mutex<()>>>>,
}

impl<K: Ord> Default for KeyedAsyncLocks<K> {
    fn default() -> Self {
        Self {
            active: std::sync::Mutex::new(BTreeMap::new()),
        }
    }
}

impl<K: Ord> KeyedAsyncLocks<K> {
    pub(crate) async fn lock(&self, key: K) -> tokio::sync::OwnedMutexGuard<()> {
        let lock = {
            let mut active = self.active.lock().unwrap_or_else(|e| e.into_inner());
            active.retain(|_, entry| entry.strong_count() != 0);
            if let Some(existing) = active.get(&key).and_then(Weak::upgrade) {
                existing
            } else {
                let fresh = Arc::new(Mutex::new(()));
                active.insert(key, Arc::downgrade(&fresh));
                fresh
            }
        };
        lock.lock_owned().await
    }
}

struct CachedProviders {
    observed_at: Instant,
    providers: Arc<[ProviderInfo]>,
}

struct CachedUsage {
    observed_at: Instant,
    reports: Arc<[PaseoUsageObservation]>,
}

#[derive(Clone, Copy)]
struct CachedVerifierReady {
    observed_at: Instant,
    ready: bool,
}

struct CachedModelCatalog {
    observed_at: Instant,
    models: Option<Arc<[ProviderModel]>>,
}

/// Unified Rust order up controller sharing `OrderUpWriteDb` (`sole-writer`)
/// with `order-up-server`.
#[derive(Clone)]
pub struct Controller {
    fleet: crate::fleet_learning::Cache,
    review_authority: Option<Arc<dyn buzz_intake::hosted::review::ReviewAuthority>>,
    deps: Arc<ControllerDeps>,
    rollout_home: Arc<PathBuf>,
    tick_state: Arc<std::sync::Mutex<TickState>>,
    shutting_down: Arc<AtomicBool>,
    live_providers_cache: Arc<watch::Sender<Option<Arc<CachedProviders>>>>,
    live_usage_cache: Arc<watch::Sender<Option<Arc<CachedUsage>>>>,
    model_catalog_cache: Arc<std::sync::Mutex<BTreeMap<String, CachedModelCatalog>>>,
    verifier_ready_cache: Arc<watch::Sender<Option<CachedVerifierReady>>>,
    publication_status: Arc<Mutex<publication_status::PublicationStatus>>,
    watcher_run_lock: Arc<Mutex<()>>,
    regression_locks: Arc<KeyedAsyncLocks<String>>,
    decision_wait_locks: Arc<KeyedAsyncLocks<(i64, i64)>>,
    eval_run_active: Arc<AtomicBool>,
    draft_edit_locks: Arc<KeyedAsyncLocks<(String, u64)>>,
    coder_poll_trackers: Arc<std::sync::Mutex<CoderPollTrackers>>,
    worktree_hygiene: Arc<WorktreeHygieneRuntime>,
    job_binds: Arc<crate::job_events::PendingJobBindStore>,
    direct_sandbox_manager: Option<Arc<dyn order_up_adapters::buzz::DirectSandboxManagerClient>>,
    /// Present only when `land_dry_run` is enabled; shared across ticks so the
    /// one-simulated-landing budget survives between Land Queue ticks.
    land_dry_run_github: Option<Arc<crate::land_dry_run::DryRunGitHub>>,
    /// Optional injected isolated read-only evaluator for external PR feedback.
    external_feedback_evaluator:
        Option<Arc<dyn crate::land_queue::external_feedback::ExternalFeedbackEvaluator>>,
    /// Optional trusted private job artifact source for workflow proposal patch intake.
    workflow_artifact_source:
        Option<Arc<dyn crate::workflow_proposals::PrivateCandidateArtifactSource>>,
    /// Optional read-only remote base checker for workflow proposal handoff.
    workflow_remote_base_checker: Option<Arc<dyn crate::workflow_proposals::RemoteBaseChecker>>,
    /// Optional independent read-only forge evidence provider for reconciliation.
    workflow_forge_evidence: Option<Arc<dyn crate::workflow_proposals::ReadOnlyForgeEvidence>>,
    /// Event-driven wakeup handle for [`Controller::serve_with_lock`].
    wake: Arc<Notify>,
}

/// Serialize only the blocker code. Keep the private hold reason for guarded launch errors.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub enum EvalBlocker {
    ExecutionHold(#[serde(skip)] String),
    BuilderReserved,
    RemoteBuilderHelper,
    RunInProgress,
    RemoteBundleUnsupported,
    VerifierUnavailable,
}

impl EvalBlocker {
    fn conflict(self) -> order_up_core::OrderUpError {
        let message = match self {
            Self::ExecutionHold(reason) => return order_up_core::OrderUpError::Conflict(format!(
                "Refusing to launch eval while execution is on hold: {reason}"
            )),
            Self::BuilderReserved => "Builder is reserved; refusing to launch eval or benchmark.",
            Self::RemoteBuilderHelper => "Builder is reserved by a local helper configuration. Remove builder_slot_helper in remote mode.",
            Self::RunInProgress => "Another on-demand eval or benchmark run is already in progress.",
            Self::RemoteBundleUnsupported => "Remote verifiers cannot replay local benchmark bundles.",
            Self::VerifierUnavailable => "Verification account is not ready; refusing to launch benchmark.",
        };
        order_up_core::OrderUpError::Conflict(message.to_owned())
    }
}

/// Request payload for `POST /api/v1/evals/run` (`LAB-143`).
#[derive(Debug, Clone, serde::Deserialize)]
pub struct LaunchEvalRequest {
    pub kind: String,
    #[serde(default)]
    pub baseline_provider: Option<String>,
    #[serde(default)]
    pub baseline_model: Option<String>,
    #[serde(default)]
    pub challenger_provider: Option<String>,
    #[serde(default)]
    pub challenger_model: Option<String>,
    #[serde(default)]
    pub case_id: Option<String>,
    #[serde(default)]
    pub challenger_instructions: Option<String>,
    #[serde(default)]
    pub suite_slug: Option<String>,
    /// Configured target ID resolved via `controller.config.repositories` (never an arbitrary filesystem path).
    #[serde(default)]
    pub target_id: Option<String>,
    #[serde(default)]
    pub profile_filter: Vec<String>,
    #[serde(default)]
    pub task_filter: Vec<String>,
    #[serde(default)]
    pub repeats: Option<usize>,
    #[serde(default)]
    pub max_attempts: Option<u8>,
    #[serde(default)]
    pub run_review: Option<bool>,
}

impl Controller {
    fn attempt_ceiling(&self) -> order_up_core::model::AttemptCeiling {
        crate::cook::attempt_ceiling(&self.deps.config, self.deps.paseo.as_ref())
    }

    fn retry_limits(&self) -> order_up_core::config::Limits {
        crate::cook::retry_limits(&self.deps.config, self.deps.paseo.as_ref())
    }

    pub fn owner(&self) -> &str {
        &self.deps.config.owner
    }

    /// Live-verify a cryptographically authenticated Paseo origin against the
    /// daemon: the originating chat must exist, must not be archived, must not
    /// be a background/Order Up worker session, and its workspace (if provided)
    /// must match the live agent's workspace.
    pub async fn verify_live_paseo_origin(
        &self,
        mut origin: crate::paseo_origin::VerifiedPaseoOrigin,
    ) -> std::result::Result<
        crate::paseo_origin::VerifiedPaseoOrigin,
        crate::paseo_origin::OriginError,
    > {
        let agent_uuid = Uuid::parse_str(&origin.conversation_agent_id).map_err(|_| {
            crate::paseo_origin::OriginError::Forbidden(
                "Invalid originating conversation agent ID.".to_owned(),
            )
        })?;
        let detail = self
            .deps
            .paseo
            .inspect_origin_agent(agent_uuid)
            .await
            .map_err(|_| {
                crate::paseo_origin::OriginError::Forbidden(
                    "Originating Paseo conversation is unavailable.".to_owned(),
                )
            })?;
        if detail.id != origin.conversation_agent_id {
            return Err(crate::paseo_origin::OriginError::Forbidden(
                "Originating Paseo conversation identity mismatch.".to_owned(),
            ));
        }
        if detail.archived {
            return Err(crate::paseo_origin::OriginError::Forbidden(
                "Originating Paseo conversation is archived; refusing to bind or revive it."
                    .to_owned(),
            ));
        }
        if detail.background || detail.is_order_up_worker() {
            return Err(crate::paseo_origin::OriginError::Forbidden(
                "Managed background workers cannot bind new runs as an originating chat."
                    .to_owned(),
            ));
        }
        if let (Some(claimed_ws), Some(live_ws)) = (
            origin.workspace_id.as_deref(),
            detail.workspace_id.as_deref(),
        ) {
            if claimed_ws != live_ws {
                return Err(crate::paseo_origin::OriginError::Forbidden(
                    "Originating Paseo workspace context does not match the conversation."
                        .to_owned(),
                ));
            }
        }
        if detail.workspace_id.is_some() {
            origin.workspace_id = detail.workspace_id;
        }
        Ok(origin)
    }

    /// Read-only transcript lookup for one worker session belonging to `run_id`.
    /// Never starts a turn, sends a prompt, or creates/revives a workspace.
    pub async fn read_attempt_transcript(
        &self,
        run_id: &str,
        agent_id: &str,
        tail: usize,
    ) -> Result<Value> {
        let agent_uuid =
            Uuid::parse_str(agent_id.trim()).map_err(|_| anyhow!("Invalid worker agent ID."))?;
        let allowed = self
            .deps
            .db
            .read_handle()
            .worker_session_belongs_to_run(run_id, &agent_uuid.to_string())
            .await?;
        if !allowed {
            bail!("Worker session `{agent_uuid}` does not belong to run `{run_id}`.");
        }
        let logs = self
            .deps
            .paseo
            .agent_logs(agent_uuid, tail.clamp(1, 200))
            .await?;
        let entries: Vec<Value> = logs
            .items
            .iter()
            .filter_map(|item| {
                let kind = item
                    .get("type")
                    .and_then(Value::as_str)
                    .unwrap_or("event");
                let text = item
                    .get("text")
                    .or_else(|| item.get("summary"))
                    .or_else(|| item.get("message"))
                    .or_else(|| item.get("toolName"))
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .trim();
                if text.is_empty() && kind == "event" {
                    return None;
                }
                let clipped: String = text.chars().take(2000).collect();
                Some(json!({
                    "type": kind,
                    "text": clipped,
                    "timestamp": item.get("timestamp").or_else(|| item.get("createdAt")).cloned().unwrap_or(Value::Null),
                }))
            })
            .collect();
        Ok(json!({
            "run_id": run_id,
            "agent_id": agent_uuid.to_string(),
            "read_only": true,
            "entries": entries,
        }))
    }

    /// Bind a standalone server to its auto-deployer. Embedded controllers
    /// without a user service keep isolation under their own state directory.
    pub fn with_rollout_home(mut self, home: &Path) -> Self {
        self.rollout_home = Arc::new(home.to_owned());
        self
    }

    pub fn new(deps: ControllerDeps) -> Self {
        let land_dry_run_github = deps.config.land_dry_run.then(|| {
            Arc::new(crate::land_dry_run::DryRunGitHub::new(
                deps.github.clone(),
                crate::land_dry_run::DryRunOptions::default(),
            ))
        });
        let direct_sandbox_manager = deps.config.job_events.as_ref().and_then(|je| {
            match crate::job_events::build_direct_sandbox_manager_client(je) {
                Ok(client) => client,
                Err(error) => {
                    tracing::warn!(%error, "failed to initialize direct sandbox manager client");
                    None
                }
            }
        });
        let workflow_artifact_source: Option<
            Arc<dyn crate::workflow_proposals::PrivateCandidateArtifactSource>,
        > = if deps.config.workflow_proposals.enabled {
            deps.config
                .workflow_proposals
                .build_private_artifact_source()
                .map(|source| {
                    Arc::new(source)
                        as Arc<dyn crate::workflow_proposals::PrivateCandidateArtifactSource>
                })
        } else {
            None
        };
        let workflow_remote_base_checker: Option<
            Arc<dyn crate::workflow_proposals::RemoteBaseChecker>,
        > = Some(Arc::new(
            crate::workflow_proposals::GitHubRemoteBaseChecker::new(Arc::clone(&deps.github)),
        ));
        let workflow_forge_evidence: Option<
            Arc<dyn crate::workflow_proposals::ReadOnlyForgeEvidence>,
        > = Some(Arc::new(
            crate::workflow_proposals::GitHubReadOnlyForgeEvidence::new(Arc::clone(&deps.github)),
        ));
        Self {
            land_dry_run_github,
            external_feedback_evaluator: None,
            fleet: Default::default(),
            review_authority: None,
            rollout_home: Arc::new(deps.config.state.clone()),
            deps: Arc::new(deps),
            tick_state: Arc::new(std::sync::Mutex::new(TickState {
                supervisor: StepSupervisor::unlimited(),
                station_cursor: String::new(),
                offer_cursor: String::new(),
                next_pr_watch: None,
                pr_watch_observations_tainted: false,
                next_rollout_read: None,
                next_pending_coder_cleanup: None,
                pending_coder_cleanup_task: None,
                next_pub_watch: None,
                next_metrics: None,
                next_cluster_metrics: None,
                pairing_table: String::new(),
                next_board_refresh: None,
                next_land_queue: None,
                next_land_queue_by_repo: BTreeMap::new(),
                land_queue_dispatch_seq: 0,
                last_land_queue_dispatched: BTreeMap::new(),
                land_queue_tasks: BTreeMap::new(),
                git_queue_task: None,
                pr_verify_tasks: BTreeMap::new(),
                cancelled_pr_verify_handles: Vec::new(),
                land_dequeued_reconcile_throttle: Some(DequeuedReconcileThrottle::default()),
                land_dequeued_reconcile_task: None,
                next_builder_watcher: None,
                builder_watcher_task: None,
                next_expediter_sweep: None,
                discovery_cancel: None,
                discovery_task: None,
                next_paseo_watch_unix: None,
                paseo_watch_task: None,
                next_worktree_hygiene_unix: None,
                last_disk_pressure_spawn_unix: None,
                next_worktree_disk_check: None,
                worktree_hygiene_task: None,
                next_nightly_check_unix: None,
                nightly_sweep_cancel: None,
                nightly_sweep_task: None,
                eval_run_cancel: None,
                eval_run_tasks: tokio::task::JoinSet::new(),
                next_dreams_check_unix: None,
                next_interview_unix: None,
                interview_task: None,
                next_needs_you_sweep_unix: None,
                needs_you_sweep_task: None,
                needs_you_sweep_cursor: Arc::default(),
                next_quality_scorers_unix: None,
                quality_scorers_task: None,
                capacity_ledger: ReservationLedger::default(),
            })),
            shutting_down: Arc::new(AtomicBool::new(false)),
            live_providers_cache: Arc::new(watch::channel(None).0),
            live_usage_cache: Arc::new(watch::channel(None).0),
            model_catalog_cache: Arc::new(std::sync::Mutex::new(BTreeMap::new())),
            verifier_ready_cache: Arc::new(watch::channel(None).0),
            publication_status: Default::default(),
            watcher_run_lock: Arc::new(Mutex::new(())),
            regression_locks: Arc::new(KeyedAsyncLocks::default()),
            decision_wait_locks: Arc::new(KeyedAsyncLocks::default()),
            eval_run_active: Arc::new(AtomicBool::new(false)),
            draft_edit_locks: Arc::new(KeyedAsyncLocks::default()),
            coder_poll_trackers: Arc::new(std::sync::Mutex::new(CoderPollTrackers::new())),
            worktree_hygiene: Arc::new(WorktreeHygieneRuntime::new()),
            job_binds: Arc::new(crate::job_events::PendingJobBindStore::new()),
            direct_sandbox_manager,
            workflow_artifact_source,
            workflow_remote_base_checker,
            workflow_forge_evidence,
            wake: Arc::new(Notify::new()),
        }
    }

    fn lock_tick_state(&self) -> std::sync::MutexGuard<'_, TickState> {
        self.tick_state.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn is_shutting_down(&self) -> bool {
        self.shutting_down.load(Ordering::Acquire)
    }

    async fn reclaim_finished_land_reconcile_throttle(&self) {
        let finished = {
            let mut st = self.lock_tick_state();
            if st
                .land_dequeued_reconcile_task
                .as_ref()
                .is_some_and(|h| h.is_finished())
            {
                st.land_dequeued_reconcile_task.take()
            } else {
                None
            }
        };
        if let Some(handle) = finished {
            // Only restore a fresh default throttle when a failed/panicked/aborted
            // background join confirms the previous owned throttle was lost.
            let restored = handle.await.unwrap_or_default();
            self.lock_tick_state().land_dequeued_reconcile_throttle = Some(restored);
        }
    }

    /// Wake the controller loop immediately so newly enqueued runs or stage
    /// transitions dispatch without waiting for the next poll tick.
    pub fn wake(&self) {
        self.wake.notify_one();
    }

    /// Clone the shared wakeup [`Notify`] handle.
    pub fn wake_handle(&self) -> Arc<Notify> {
        Arc::clone(&self.wake)
    }

    async fn provider_cooldowns(
        &self,
        policy: &crate::config::AgentPolicy,
        now_unix: f64,
    ) -> BTreeMap<String, String> {
        let mut provider_cooldowns = BTreeMap::new();
        for provider in policy.enrolled_providers() {
            if let Ok(Some(val)) = self
                .deps
                .db
                .setting_value(&format!("provider_cooldown:{provider}"))
                .await
            {
                let reason = val.get("reason").and_then(Value::as_str);
                let until = val.get("until").and_then(Value::as_f64);
                if matches!(reason, Some("authentication" | "quota"))
                    && until.is_some_and(|u| u > now_unix)
                {
                    provider_cooldowns.insert(provider, reason.unwrap().to_owned());
                }
            }
        }

        provider_cooldowns
    }

    async fn live_paseo_providers(&self, force_refresh: bool) -> (bool, Arc<[ProviderInfo]>) {
        if !force_refresh {
            let cached = (*self.live_providers_cache.borrow())
                .as_ref()
                .map(Arc::clone);
            if let Some(cached) = cached {
                if cached.observed_at.elapsed() < LIVE_PROVIDERS_TTL {
                    return (true, Arc::clone(&cached.providers));
                }
            }
        }
        match self.deps.paseo.providers().await {
            Ok(list) => {
                let providers: Arc<[ProviderInfo]> = Arc::from(list);
                self.live_providers_cache
                    .send_replace(Some(Arc::new(CachedProviders {
                        observed_at: Instant::now(),
                        providers: Arc::clone(&providers),
                    })));
                (true, providers)
            }
            Err(_) => {
                let cached = (*self.live_providers_cache.borrow())
                    .as_ref()
                    .map(Arc::clone);
                if let Some(cached) = cached {
                    if cached.observed_at.elapsed() < LIVE_PROVIDERS_MAX_STALE {
                        return (true, Arc::clone(&cached.providers));
                    }
                }
                (false, Arc::from([]))
            }
        }
    }

    async fn live_paseo_usage(&self, force_refresh: bool) -> (bool, Arc<[PaseoUsageObservation]>) {
        if !force_refresh {
            let cached = (*self.live_usage_cache.borrow()).as_ref().map(Arc::clone);
            if let Some(cached) = cached {
                if cached.observed_at.elapsed() < LIVE_USAGE_TTL {
                    return (false, Arc::clone(&cached.reports));
                }
            }
        }
        match self.deps.paseo.usage_reports().await {
            Ok(list) => {
                let reports: Arc<[PaseoUsageObservation]> = Arc::from(list);
                self.live_usage_cache
                    .send_replace(Some(Arc::new(CachedUsage {
                        observed_at: Instant::now(),
                        reports: Arc::clone(&reports),
                    })));
                (false, reports)
            }
            Err(_) => {
                let cached = (*self.live_usage_cache.borrow()).as_ref().map(Arc::clone);
                if let Some(cached) = cached {
                    if cached.observed_at.elapsed() < LIVE_USAGE_MAX_STALE {
                        return (true, Arc::clone(&cached.reports));
                    }
                }
                (true, Arc::from([]))
            }
        }
    }

    /// Deployment topology governing provider onboarding (`local_builder` vs `ghost_kitchen_remote`).
    pub fn host_mode(&self) -> ProviderHostMode {
        ProviderHostMode::from_runtime(self.deps.config.runtime)
    }

    async fn build_connections_snapshot(
        &self,
        refresh_providers: bool,
        refresh_usage: bool,
    ) -> crate::provider_onboarding::ProviderConnectionsSnapshot {
        let policy = self.deps.config.load_agent_policy();
        let stored_agents = self.deps.db.setting_value("agents").await.ok().flatten();
        let prefs = policy.effective_preferences(stored_agents.as_ref());
        let (paseo_reachable, live_list) = self.live_paseo_providers(refresh_providers).await;
        let (usage_stale, usage_observations) = self.live_paseo_usage(refresh_usage).await;
        let stored_connections = self
            .deps
            .db
            .read_handle()
            .list_provider_connections()
            .await
            .unwrap_or_default();
        let observed_at = format_utc_seconds(self.deps.db.now());
        let host_mode = self.host_mode();
        let connections = crate::provider_onboarding::build_provider_connections(
            host_mode,
            &policy,
            &prefs,
            &live_list,
            paseo_reachable,
            &usage_observations,
            usage_stale,
            &stored_connections,
            &observed_at,
        );
        let usage_reports =
            crate::provider_onboarding::deduplicate_usage_reports(&usage_observations, usage_stale);
        crate::provider_onboarding::ProviderConnectionsSnapshot {
            observed_at,
            host_mode,
            usage_stale,
            connections,
            usage_reports,
        }
    }

    /// Five-dimension provider connection & Paseo usage snapshot (`GET /api/v1/providers/connections`).
    /// Never triggers model inference.
    pub async fn provider_connections_snapshot(
        &self,
        refresh: bool,
    ) -> crate::provider_onboarding::ProviderConnectionsSnapshot {
        self.build_connections_snapshot(refresh, refresh).await
    }

    /// Explicit, targeted coding verification probe (`POST /api/v1/providers/{id}/verify`).
    /// Preserves saved credentials on probe failure.
    pub async fn verify_provider(
        &self,
        provider_id_raw: &str,
        model: Option<String>,
    ) -> std::result::Result<ProviderConnectionSnapshot, OrderUpError> {
        let provider_id = ProviderInstanceId::parse(provider_id_raw).ok_or_else(|| {
            OrderUpError::InvalidInput(format!("Invalid provider_id '{provider_id_raw}'."))
        })?;
        let policy = self.deps.config.load_agent_policy();
        crate::provider_onboarding::run_targeted_verification(
            &self.deps.db,
            self.deps.runner.as_ref(),
            self.host_mode(),
            &policy,
            &provider_id,
            model.as_deref(),
        )
        .await?;
        let snap = self.build_connections_snapshot(false, false).await;
        snap.connections
            .into_iter()
            .find(|c| c.provider_id == provider_id)
            .ok_or_else(|| {
                OrderUpError::NotFound(format!(
                    "Provider '{}' not found after verification.",
                    provider_id.canonical_id()
                ))
            })
    }

    /// Start a bounded, operator-scoped provider onboarding session.
    pub async fn start_provider_onboarding(
        &self,
        operator: &str,
        req: crate::provider_onboarding::StartOnboardingRequest,
    ) -> std::result::Result<PersistedOnboardingSession, OrderUpError> {
        crate::provider_onboarding::start_onboarding_session(
            &self.deps.db,
            self.host_mode(),
            operator,
            req,
        )
        .await
    }

    /// Inspect an onboarding session strictly scoped to its initiating operator.
    pub async fn get_provider_onboarding(
        &self,
        operator: &str,
        session_id: &str,
    ) -> std::result::Result<PersistedOnboardingSession, OrderUpError> {
        crate::provider_onboarding::get_onboarding_session(&self.deps.db, operator, session_id)
            .await
    }

    fn workflow_proposal_coordinator(
        &self,
    ) -> crate::workflow_proposals::WorkflowProposalCoordinator {
        crate::workflow_proposals::WorkflowProposalCoordinator::new(
            self.deps.config.workflow_proposals.clone(),
            (*self.deps.db).clone(),
        )
    }

    /// Attach trusted read-only remote base, private artifact, and forge
    /// reconciliation hooks for workflow proposals.
    pub fn with_workflow_proposal_hooks(
        mut self,
        artifact_source: Option<Arc<dyn crate::workflow_proposals::PrivateCandidateArtifactSource>>,
        remote_base_checker: Option<Arc<dyn crate::workflow_proposals::RemoteBaseChecker>>,
        forge_evidence: Option<Arc<dyn crate::workflow_proposals::ReadOnlyForgeEvidence>>,
    ) -> Self {
        self.workflow_artifact_source = artifact_source;
        self.workflow_remote_base_checker = remote_base_checker;
        self.workflow_forge_evidence = forge_evidence;
        self
    }

    /// Authorize an explicit owner-scoped workflow proposal task for a specific
    /// `(run_id, attempt)` before dispatch. Never inferred from task text or
    /// worker input.
    pub async fn authorize_workflow_proposal_scope(
        &self,
        req: crate::workflow_proposals::AuthorizeWorkflowProposalScopeRequest,
        now: u64,
    ) -> std::result::Result<
        order_up_core::workflow_proposals::WorkflowProposalScope,
        crate::workflow_proposals::WorkflowProposalCoordinatorError,
    > {
        use crate::workflow_proposals::WorkflowProposalCoordinatorError;
        let run = self
            .deps
            .db
            .read_handle()
            .run_by_id(&req.run_id)
            .await
            .map_err(|e| WorkflowProposalCoordinatorError::Storage(e.to_string()))?
            .ok_or_else(|| WorkflowProposalCoordinatorError::Permission {
                proposal_id: None,
                reason: format!("authoritative run `{}` not found", req.run_id),
            })?;
        if run.attempt != i64::from(req.attempt) {
            return Err(WorkflowProposalCoordinatorError::Permission {
                proposal_id: None,
                reason: format!(
                    "scope attempt {} does not match active run attempt {}",
                    req.attempt, run.attempt
                ),
            });
        }
        let registry = self.deps.config.load_registry();
        let target = registry.targets.get(&run.target_id).ok_or_else(|| {
            WorkflowProposalCoordinatorError::Permission {
                proposal_id: None,
                reason: format!("enrolled target `{}` not found", run.target_id),
            }
        })?;
        self.workflow_proposal_coordinator()
            .authorize_scope(
                &run,
                target,
                &req.base,
                req.allowed_paths,
                req.expires_at,
                now,
            )
            .await
    }

    /// Continue a `workflow-proposal` run that stopped in `needs_you` solely
    /// for missing scope authorization on the exact same attempt and pinned
    /// base commit. Succeeds at most once per `(run_id, attempt)`.
    pub async fn continue_workflow_proposal_after_scope(
        &self,
        run_id: &str,
        now: u64,
    ) -> std::result::Result<
        order_up_core::model::RunRow,
        crate::workflow_proposals::WorkflowProposalCoordinatorError,
    > {
        use crate::workflow_proposals::WorkflowProposalCoordinatorError;
        let run = self
            .deps
            .db
            .read_handle()
            .run_by_id(run_id)
            .await
            .map_err(|e| WorkflowProposalCoordinatorError::Storage(e.to_string()))?
            .ok_or_else(|| WorkflowProposalCoordinatorError::Permission {
                proposal_id: None,
                reason: format!("authoritative run `{run_id}` not found"),
            })?;
        if run.is_cancelled() {
            return Err(WorkflowProposalCoordinatorError::Permission {
                proposal_id: None,
                reason: "cannot continue a cancelled workflow proposal run".to_owned(),
            });
        }
        if order_up_core::lessons::run_task_kind(run.task_spec.as_deref()).as_deref()
            != Some(order_up_core::lessons::WORKFLOW_PROPOSAL_TASK)
        {
            return Err(WorkflowProposalCoordinatorError::Permission {
                proposal_id: None,
                reason: "only `workflow-proposal` runs may use scope continuation".to_owned(),
            });
        }
        let registry = self.deps.config.load_registry();
        let target = registry.targets.get(&run.target_id).ok_or_else(|| {
            WorkflowProposalCoordinatorError::Permission {
                proposal_id: None,
                reason: format!("enrolled target `{}` not found", run.target_id),
            }
        })?;
        if !self.deps.config.workflow_proposals.enabled || !target.workflow_proposals.enabled {
            return Err(WorkflowProposalCoordinatorError::Permission {
                proposal_id: None,
                reason: "workflow proposals are disabled on controller or target".to_owned(),
            });
        }
        let base = run
            .base
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| WorkflowProposalCoordinatorError::Permission {
                proposal_id: None,
                reason: "run has no pinned base commit".to_owned(),
            })?
            .to_owned();
        let resumed = self
            .deps
            .db
            .resume_workflow_proposal_after_scope(run.id.clone(), run.attempt, base, now)
            .await
            .map_err(|e| WorkflowProposalCoordinatorError::Storage(e.to_string()))?;
        if !resumed {
            return Err(WorkflowProposalCoordinatorError::Permission {
                proposal_id: None,
                reason: "run is not waiting solely for workflow proposal scope, has an expired/missing scope, or was already continued once on this attempt"
                    .to_owned(),
            });
        }
        self.wake();
        self.deps
            .db
            .read_handle()
            .run_by_id(&run.id)
            .await
            .map_err(|e| WorkflowProposalCoordinatorError::Storage(e.to_string()))?
            .ok_or_else(|| {
                WorkflowProposalCoordinatorError::Storage(
                    "continued run missing on readback".to_owned(),
                )
            })
    }

    /// Register a trusted controller assignment binding a run/attempt, session,
    /// agent, channel, thread, base, branch, and exact approved path scope.
    pub async fn register_workflow_proposal_assignment(
        &self,
        assignment: order_up_core::workflow_proposals::WorkflowProposalAssignment,
    ) -> std::result::Result<(), crate::workflow_proposals::WorkflowProposalCoordinatorError> {
        self.workflow_proposal_coordinator()
            .register_assignment(assignment)
            .await
    }

    /// Submit and independently verify a workflow proposal against authoritative
    /// controller run, active assignment, target, base commit, and managed branch state.
    pub async fn submit_workflow_proposal(
        &self,
        req: crate::workflow_proposals::SubmitWorkflowProposalRequest,
        now: u64,
    ) -> std::result::Result<
        order_up_core::workflow_proposals::WorkflowProposalMetadata,
        crate::workflow_proposals::WorkflowProposalCoordinatorError,
    > {
        use crate::workflow_proposals::{
            AuthoritativeProposalInput, WorkflowProposalCoordinatorError,
        };
        let run = self
            .deps
            .db
            .read_handle()
            .run_by_id(&req.run_id)
            .await
            .map_err(|e| WorkflowProposalCoordinatorError::Storage(e.to_string()))?
            .ok_or_else(|| WorkflowProposalCoordinatorError::Permission {
                proposal_id: None,
                reason: format!("authoritative run `{}` not found", req.run_id),
            })?;
        let registry = self.deps.config.load_registry();
        let target = registry.targets.get(&run.target_id).ok_or_else(|| {
            WorkflowProposalCoordinatorError::Permission {
                proposal_id: None,
                reason: format!("enrolled target `{}` not found", run.target_id),
            }
        })?;
        let current_base = run
            .base
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| WorkflowProposalCoordinatorError::Permission {
                proposal_id: None,
                reason: "authoritative run has no pinned base commit".to_owned(),
            })?;
        let repo_path = self
            .deps
            .config
            .repositories
            .get(&run.target_id)
            .map(PathBuf::from)
            .ok_or_else(|| WorkflowProposalCoordinatorError::Permission {
                proposal_id: None,
                reason: format!(
                    "local verification repository path for target `{}` is not configured",
                    run.target_id
                ),
            })?;

        let expected_status = req
            .expected_status
            .unwrap_or(order_up_core::workflow_proposals::WorkerProposalStatus::Proposed);
        let (retained_patch, review_only_reviews) = match (
            req.artifact_ref.as_deref(),
            req.patch_hex.as_deref(),
        ) {
            (Some(artifact_ref), None) => {
                let source = self.workflow_artifact_source.as_ref().ok_or_else(|| {
                    WorkflowProposalCoordinatorError::Permission {
                        proposal_id: None,
                        reason: "private candidate artifact transport is not configured".to_owned(),
                    }
                })?;
                let attempt_str = run.attempt.to_string();
                let assignment = self
                    .deps
                    .db
                    .read_handle()
                    .get_workflow_proposal_assignment(&run.id, &attempt_str)
                    .await
                    .map_err(|e| WorkflowProposalCoordinatorError::Storage(e.to_string()))?
                    .ok_or_else(|| WorkflowProposalCoordinatorError::Permission {
                        proposal_id: None,
                        reason: "missing trusted workflow proposal assignment for artifact intake"
                            .to_owned(),
                    })?;
                let artifact = source
                    .fetch_private_artifact(&assignment, expected_status, artifact_ref)
                    .await
                    .map_err(|reason| WorkflowProposalCoordinatorError::Permission {
                        proposal_id: None,
                        reason: format!("private candidate artifact intake failed: {reason}"),
                    })?;
                if artifact.paths != req.paths || artifact.candidate_tree != req.candidate_tree {
                    return Err(WorkflowProposalCoordinatorError::Permission {
                            proposal_id: None,
                            reason: "private candidate artifact paths or candidate_tree did not match submission"
                                .to_owned(),
                        });
                }
                let reviews = (artifact.status
                    == order_up_core::workflow_proposals::WorkerProposalStatus::ReviewOnly)
                    .then_some(artifact.reviews);
                (artifact.patch_bytes, reviews)
            }
            (None, Some(patch_hex)) => {
                if expected_status
                    == order_up_core::workflow_proposals::WorkerProposalStatus::ReviewOnly
                {
                    return Err(WorkflowProposalCoordinatorError::Permission {
                            proposal_id: None,
                            reason:
                                "review_only submissions require private artifact_ref from private_review_dir"
                                    .to_owned(),
                        });
                }
                (
                    hex::decode(patch_hex.trim()).map_err(|_| {
                        WorkflowProposalCoordinatorError::Permission {
                            proposal_id: None,
                            reason: "proposal patch_hex is not valid hex".to_owned(),
                        }
                    })?,
                    None,
                )
            }
            _ => {
                return Err(WorkflowProposalCoordinatorError::Permission {
                    proposal_id: None,
                    reason: "supply exactly one of `artifact_ref` or `patch_hex`".to_owned(),
                });
            }
        };

        let coordinator = self.workflow_proposal_coordinator();
        let input = AuthoritativeProposalInput {
            kitchen_id: req.kitchen_id,
            session_id: req.session_id,
            agent_pubkey: req.agent_pubkey,
            channel_id: req.channel_id,
            thread_root: req.thread_root,
            paths: req.paths,
            candidate_tree: req.candidate_tree,
            retained_patch,
            expires_at: req.expires_at,
        };
        let proposal = if let Some(reviews) = review_only_reviews {
            coordinator
                .propose_review_only_for_authoritative_run(
                    self.deps.runner.as_ref(),
                    &repo_path,
                    &run,
                    target,
                    current_base,
                    input,
                    &reviews,
                    now,
                )
                .await?
        } else {
            let proposal = coordinator
                .propose_for_authoritative_run(&run, target, current_base, input, now)
                .await?;
            let _verified = coordinator
                .verify_proposal(
                    self.deps.runner.as_ref(),
                    &repo_path,
                    target,
                    &proposal.proposal_id,
                    now,
                )
                .await?;
            proposal
        };
        coordinator
            .observer()
            .get_proposal(&proposal.proposal_id)
            .await?
            .ok_or_else(|| {
                WorkflowProposalCoordinatorError::Storage(
                    "verified workflow proposal missing on readback".to_owned(),
                )
            })
    }

    /// Read sanitized workflow proposal metadata and audit entries (observer role;
    /// never exposes raw patch bytes).
    pub async fn get_workflow_proposal_detail(
        &self,
        proposal_id: &str,
    ) -> std::result::Result<
        Option<crate::workflow_proposals::WorkflowProposalDetailResponse>,
        crate::workflow_proposals::WorkflowProposalCoordinatorError,
    > {
        let observer = self.workflow_proposal_coordinator().observer();
        let Some(proposal) = observer.get_proposal(proposal_id).await? else {
            return Ok(None);
        };
        let audit = observer.list_audit(proposal_id).await?;
        Ok(Some(
            crate::workflow_proposals::WorkflowProposalDetailResponse { proposal, audit },
        ))
    }

    /// Restricted owner review read path prior to signing `kind: 24212`.
    /// Surfaces exact candidate digests and a bounded diff preview without
    /// granting publication permission.
    pub async fn get_workflow_proposal_owner_review(
        &self,
        proposal_id: &str,
    ) -> std::result::Result<
        Option<crate::workflow_proposals::WorkflowProposalOwnerReviewResponse>,
        crate::workflow_proposals::WorkflowProposalCoordinatorError,
    > {
        let coordinator = self.workflow_proposal_coordinator();
        let observer = coordinator.observer();
        let Some(proposal) = observer.get_proposal(proposal_id).await? else {
            return Ok(None);
        };
        let bundle = coordinator
            .load_restricted_bundle_for_verifier_or_publisher(proposal_id)
            .await?;
        let audit = observer.list_audit(proposal_id).await?;
        let patch_bytes = bundle.retained_patch.len();
        let patch_utf8 = String::from_utf8_lossy(&bundle.retained_patch).into_owned();
        Ok(Some(
            crate::workflow_proposals::WorkflowProposalOwnerReviewResponse {
                patch_sha256: proposal.candidate.patch_sha256.clone(),
                proposal,
                patch_bytes,
                patch_utf8,
                audit,
            },
        ))
    }

    /// Recover a pending workflow proposal delivery once private `ProposalStore`
    /// files arrive after the isolated worker finished, without re-running the coder.
    /// Runs full independent diff and YAML policy verification and surfaces the
    /// proposal for restricted owner review (NO automatic handoff).
    pub async fn ingest_pending_workflow_proposal(
        &self,
        run_id: &str,
        now: u64,
    ) -> std::result::Result<
        order_up_core::workflow_proposals::WorkflowProposalMetadata,
        crate::workflow_proposals::WorkflowProposalCoordinatorError,
    > {
        use crate::workflow_proposals::{
            AuthoritativeProposalInput, PrivateArtifactFetchError, WorkflowProposalCoordinatorError,
        };
        use order_up_core::workflow_proposals::{
            canonical_denied_paths, sha256_hex, WorkerProposalStatus,
        };

        let run = self
            .deps
            .db
            .read_handle()
            .run_by_id(run_id)
            .await
            .map_err(|e| WorkflowProposalCoordinatorError::Storage(e.to_string()))?
            .ok_or_else(|| WorkflowProposalCoordinatorError::Permission {
                proposal_id: None,
                reason: format!("authoritative run `{run_id}` not found"),
            })?;
        if run.is_cancelled() {
            return Err(WorkflowProposalCoordinatorError::Permission {
                proposal_id: None,
                reason: "cannot ingest pending workflow proposal for a cancelled run".to_owned(),
            });
        }
        let attempt_str = run.attempt.to_string();
        let mut pending = self
            .deps
            .db
            .read_handle()
            .get_pending_workflow_proposal_delivery(&run.id, &attempt_str)
            .await
            .map_err(|e| WorkflowProposalCoordinatorError::Storage(e.to_string()))?
            .ok_or_else(|| WorkflowProposalCoordinatorError::Permission {
                proposal_id: None,
                reason: format!(
                    "no pending workflow proposal delivery found for run `{}` attempt {}",
                    run.id, run.attempt
                ),
            })?;
        if pending.status == "ready_for_review" || pending.status == "review_only" {
            if let Some(ref pid) = pending.controller_proposal_id {
                if let Some(meta) = self
                    .workflow_proposal_coordinator()
                    .observer()
                    .get_proposal(pid)
                    .await?
                {
                    return Ok(meta);
                }
            }
        }
        let Some(expected_status) = pending.expected_worker_status() else {
            return Err(WorkflowProposalCoordinatorError::Permission {
                proposal_id: pending.controller_proposal_id.clone(),
                reason: format!(
                    "pending workflow proposal delivery is in state `{}` (expected `awaiting_delivery` or `awaiting_delivery_review_only`)",
                    pending.status
                ),
            });
        };

        let registry = self.deps.config.load_registry();
        let target = registry.targets.get(&run.target_id).ok_or_else(|| {
            WorkflowProposalCoordinatorError::Permission {
                proposal_id: None,
                reason: format!("enrolled target `{}` not found", run.target_id),
            }
        })?;
        let current_base = run
            .base
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| WorkflowProposalCoordinatorError::Permission {
                proposal_id: None,
                reason: "authoritative run has no pinned base commit".to_owned(),
            })?;
        let repo_path = self
            .deps
            .config
            .repositories
            .get(&run.target_id)
            .map(PathBuf::from)
            .ok_or_else(|| WorkflowProposalCoordinatorError::Permission {
                proposal_id: None,
                reason: format!(
                    "local verification repository path for target `{}` is not configured",
                    run.target_id
                ),
            })?;
        let assignment = self
            .deps
            .db
            .read_handle()
            .get_workflow_proposal_assignment(&run.id, &attempt_str)
            .await
            .map_err(|e| WorkflowProposalCoordinatorError::Storage(e.to_string()))?
            .ok_or_else(|| WorkflowProposalCoordinatorError::Permission {
                proposal_id: None,
                reason: "trusted workflow proposal assignment missing for pending delivery"
                    .to_owned(),
            })?;
        let expected_project = order_up_adapters::buzz::sanitize_scope_project(
            Some(run.target_id.as_str()),
            &target.repository,
        );
        if !assignment.active
            || now >= assignment.expires_at
            || (!assignment.project.is_empty() && assignment.project != expected_project)
            || pending.repository != assignment.repository
            || pending.base_ref != assignment.base_ref
            || pending.base != assignment.base
            || pending.base != current_base
            || pending.branch != assignment.branch
        {
            return Err(WorkflowProposalCoordinatorError::Permission {
                proposal_id: None,
                reason:
                    "pending workflow proposal delivery drifted from active assignment or run base"
                        .to_owned(),
            });
        }
        let source = self.workflow_artifact_source.as_ref().ok_or_else(|| {
            WorkflowProposalCoordinatorError::Permission {
                proposal_id: None,
                reason: "controller-private ProposalStore artifact source is disabled".to_owned(),
            }
        })?;
        let expected_denied_paths = if expected_status == WorkerProposalStatus::ReviewOnly {
            let Some(denied) = pending.denied_paths.as_ref().filter(|d| !d.is_empty()) else {
                pending.status = "failed".to_owned();
                pending.last_error = Some(
                    "missing persisted review_only denied_paths binding for delayed recovery"
                        .to_owned(),
                );
                pending.updated_at = now;
                let _ = self
                    .deps
                    .db
                    .upsert_pending_workflow_proposal_delivery(pending)
                    .await;
                return Err(WorkflowProposalCoordinatorError::Permission {
                    proposal_id: None,
                    reason:
                        "missing persisted review_only denied_paths binding for delayed recovery"
                            .to_owned(),
                });
            };
            let mut canonical = denied.clone();
            canonical.sort();
            canonical.dedup();
            Some(canonical)
        } else {
            None
        };
        let artifact = match source
            .fetch_private_artifact(&assignment, expected_status, &pending.gk_proposal_id)
            .await
        {
            Ok(artifact) => artifact,
            Err(PrivateArtifactFetchError::NotAvailable(reason)) => {
                return Err(WorkflowProposalCoordinatorError::Permission {
                    proposal_id: None,
                    reason: format!("private ProposalStore artifact not yet available: {reason}"),
                });
            }
            Err(PrivateArtifactFetchError::Invalid(reason)) => {
                pending.status = "failed".to_owned();
                pending.last_error = Some(reason.clone());
                pending.updated_at = now;
                let _ = self
                    .deps
                    .db
                    .upsert_pending_workflow_proposal_delivery(pending)
                    .await;
                return Err(WorkflowProposalCoordinatorError::Permission {
                    proposal_id: None,
                    reason: format!("private ProposalStore artifact rejected: {reason}"),
                });
            }
        };
        let private_denied = canonical_denied_paths(&artifact.reviews);
        let denied_ok = match expected_status {
            WorkerProposalStatus::Proposed => private_denied.is_empty(),
            WorkerProposalStatus::ReviewOnly => {
                expected_denied_paths.as_deref() == Some(private_denied.as_slice())
            }
        };
        if artifact.status != expected_status
            || artifact.paths != pending.paths
            || artifact.candidate_tree != pending.candidate_tree
            || artifact.patch_sha256 != pending.patch_sha256
            || artifact.patch_bytes.len() as u64 != pending.patch_bytes
            || sha256_hex(&artifact.patch_bytes) != pending.patch_sha256
            || !denied_ok
        {
            pending.status = "failed".to_owned();
            pending.last_error = Some(
                "private ProposalStore status, denied paths, paths, tree, or patch digest did not match worker metadata"
                    .to_owned(),
            );
            pending.updated_at = now;
            let _ = self
                .deps
                .db
                .upsert_pending_workflow_proposal_delivery(pending)
                .await;
            return Err(WorkflowProposalCoordinatorError::Permission {
                proposal_id: None,
                reason:
                    "private ProposalStore status, denied paths, paths, tree, or patch digest did not match worker metadata"
                        .to_owned(),
            });
        }

        let coordinator = self.workflow_proposal_coordinator();
        let input = AuthoritativeProposalInput {
            kitchen_id: assignment.kitchen_id.clone(),
            session_id: assignment.session_id.clone(),
            agent_pubkey: assignment.agent_pubkey.clone(),
            channel_id: assignment.channel_id,
            thread_root: assignment.thread_root.clone(),
            paths: pending.paths.clone(),
            candidate_tree: pending.candidate_tree.clone(),
            retained_patch: artifact.patch_bytes,
            expires_at: assignment.expires_at,
        };

        if expected_status == WorkerProposalStatus::ReviewOnly {
            let proposal = match coordinator
                .propose_review_only_for_authoritative_run(
                    self.deps.runner.as_ref(),
                    &repo_path,
                    &run,
                    target,
                    current_base,
                    input,
                    &artifact.reviews,
                    now,
                )
                .await
            {
                Ok(p) => p,
                Err(err) => {
                    pending.status = "failed".to_owned();
                    pending.last_error = Some(err.to_string());
                    pending.updated_at = now;
                    let _ = self
                        .deps
                        .db
                        .upsert_pending_workflow_proposal_delivery(pending)
                        .await;
                    return Err(err);
                }
            };

            pending.status = "review_only".to_owned();
            pending.controller_proposal_id = Some(proposal.proposal_id.clone());
            pending.last_error = None;
            pending.updated_at = now;
            self.deps
                .db
                .upsert_pending_workflow_proposal_delivery(pending)
                .await
                .map_err(|e| WorkflowProposalCoordinatorError::Storage(e.to_string()))?;

            let _ = self
                .deps
                .db
                .record_run_event(order_up_db::RecordRunEventRequest {
                    run_id: run.id.clone(),
                    stage: "needs_you".to_owned(),
                    summary: format!(
                        "Workflow proposal `{pid}` permanently denied for publication after private delivery (`review_only`, `publication_policy_denied`; ineligible for approval or publication) and retained for restricted owner review only. candidate_tree=`{tree}`, patch_sha256=`{sha}`, paths=`{paths}`. Inspect privately at GET /api/v1/workflow-proposals/{pid}/review.",
                        pid = proposal.proposal_id,
                        tree = proposal.candidate.candidate_tree,
                        sha = proposal.candidate.patch_sha256,
                        paths = proposal.paths.join(", "),
                    ),
                    stamp: None,
                    notice: Some("workflow_proposal_review_only".to_owned()),
                    emit_outbox: true,
                })
                .await;

            return coordinator
                .observer()
                .get_proposal(&proposal.proposal_id)
                .await?
                .ok_or_else(|| {
                    WorkflowProposalCoordinatorError::Storage(
                        "review_only workflow proposal missing on readback".to_owned(),
                    )
                });
        }

        let proposal = coordinator
            .propose_for_authoritative_run(&run, target, current_base, input, now)
            .await?;
        let verify_res = coordinator
            .verify_proposal(
                self.deps.runner.as_ref(),
                &repo_path,
                target,
                &proposal.proposal_id,
                now,
            )
            .await;
        if let Err(err) = verify_res {
            pending.status = "failed".to_owned();
            pending.controller_proposal_id = Some(proposal.proposal_id.clone());
            pending.last_error = Some(err.to_string());
            pending.updated_at = now;
            let _ = self
                .deps
                .db
                .upsert_pending_workflow_proposal_delivery(pending)
                .await;
            return Err(err);
        }

        pending.status = "ready_for_review".to_owned();
        pending.controller_proposal_id = Some(proposal.proposal_id.clone());
        pending.last_error = None;
        pending.updated_at = now;
        self.deps
            .db
            .upsert_pending_workflow_proposal_delivery(pending)
            .await
            .map_err(|e| WorkflowProposalCoordinatorError::Storage(e.to_string()))?;

        let _ = self
            .deps
            .db
            .record_run_event(order_up_db::RecordRunEventRequest {
                run_id: run.id.clone(),
                stage: "needs_you".to_owned(),
                summary: format!(
                    "Workflow proposal `{pid}` verified after private delivery and awaiting signed owner approval (no automatic handoff). candidate_tree=`{tree}`, patch_sha256=`{sha}`, paths=`{paths}`. Inspect restricted review at GET /api/v1/workflow-proposals/{pid}/review, then submit signed kind 24212 approval to POST /api/v1/workflow-proposals/{pid}/approve.",
                    pid = proposal.proposal_id,
                    tree = proposal.candidate.candidate_tree,
                    sha = proposal.candidate.patch_sha256,
                    paths = proposal.paths.join(", "),
                ),
                stamp: None,
                notice: Some("workflow_proposal_awaiting_owner_approval".to_owned()),
                emit_outbox: true,
            })
            .await;

        coordinator
            .observer()
            .get_proposal(&proposal.proposal_id)
            .await?
            .ok_or_else(|| {
                WorkflowProposalCoordinatorError::Storage(
                    "verified workflow proposal missing on readback".to_owned(),
                )
            })
    }

    /// Verify and durably consume a fresh authentic owner-signed `kind: 24212`
    /// v2 approval event for an existing workflow proposal.
    pub async fn approve_workflow_proposal(
        &self,
        proposal_id: &str,
        req: crate::workflow_proposals::ApproveWorkflowProposalRequest,
        now: u64,
    ) -> std::result::Result<
        order_up_core::workflow_proposals::WorkflowProposalMetadata,
        crate::workflow_proposals::WorkflowProposalCoordinatorError,
    > {
        use crate::workflow_proposals::WorkflowProposalCoordinatorError;
        let coordinator = self.workflow_proposal_coordinator();
        let meta = coordinator
            .observer()
            .get_proposal(proposal_id)
            .await?
            .ok_or_else(|| WorkflowProposalCoordinatorError::Permission {
                proposal_id: Some(proposal_id.to_owned()),
                reason: "workflow proposal not found".to_owned(),
            })?;
        let registry = self.deps.config.load_registry();
        let target = registry.targets.get(&meta.target_id).ok_or_else(|| {
            WorkflowProposalCoordinatorError::Permission {
                proposal_id: Some(proposal_id.to_owned()),
                reason: format!("enrolled target `{}` not found", meta.target_id),
            }
        })?;
        let _consumed = coordinator
            .verify_and_consume_owner_approval(target, proposal_id, Some(&req.event), now)
            .await?;
        coordinator
            .observer()
            .get_proposal(proposal_id)
            .await?
            .ok_or_else(|| {
                WorkflowProposalCoordinatorError::Storage(
                    "approved workflow proposal missing on readback".to_owned(),
                )
            })
    }

    /// Recheck complete authoritative binding and hand off an approved workflow
    /// proposal to the separate authenticated trusted publisher peer (never falls
    /// back to worker launchers).
    pub async fn handoff_workflow_proposal(
        &self,
        proposal_id: &str,
        req: crate::workflow_proposals::HandoffWorkflowProposalRequest,
        now: u64,
    ) -> std::result::Result<
        crate::workflow_proposals::PublishedWorkflowDraft,
        crate::workflow_proposals::WorkflowProposalCoordinatorError,
    > {
        use crate::workflow_proposals::WorkflowProposalCoordinatorError;
        let publisher = self
            .deps
            .config
            .workflow_proposals
            .build_http_publisher()
            .map_err(|reason| WorkflowProposalCoordinatorError::Permission {
                proposal_id: Some(proposal_id.to_owned()),
                reason,
            })?;
        let coordinator = self.workflow_proposal_coordinator();
        let record = self
            .deps
            .db
            .read_handle()
            .get_workflow_proposal_metadata(proposal_id)
            .await
            .map_err(|e| WorkflowProposalCoordinatorError::Storage(e.to_string()))?
            .ok_or_else(|| WorkflowProposalCoordinatorError::Permission {
                proposal_id: Some(proposal_id.to_owned()),
                reason: "workflow proposal not found".to_owned(),
            })?;
        let run = self
            .deps
            .db
            .read_handle()
            .run_by_id(&record.scope.run)
            .await
            .map_err(|e| WorkflowProposalCoordinatorError::Storage(e.to_string()))?
            .ok_or_else(|| WorkflowProposalCoordinatorError::Permission {
                proposal_id: Some(proposal_id.to_owned()),
                reason: format!("authoritative run `{}` not found", record.scope.run),
            })?;
        if run.is_cancelled() {
            return Err(WorkflowProposalCoordinatorError::Permission {
                proposal_id: Some(proposal_id.to_owned()),
                reason: "cannot hand off workflow proposal for a cancelled run".to_owned(),
            });
        }
        let remote_base_checker = self.workflow_remote_base_checker.as_ref().ok_or_else(|| {
            WorkflowProposalCoordinatorError::Permission {
                proposal_id: Some(proposal_id.to_owned()),
                reason: "remote base verification authority is unavailable (fail closed)"
                    .to_owned(),
            }
        })?;
        let registry = self.deps.config.load_registry();
        let target = registry.targets.get(&record.target_id).ok_or_else(|| {
            WorkflowProposalCoordinatorError::Permission {
                proposal_id: Some(proposal_id.to_owned()),
                reason: format!("enrolled target `{}` not found", record.target_id),
            }
        })?;
        let repo_path = self
            .deps
            .config
            .repositories
            .get(&record.target_id)
            .map(PathBuf::from)
            .ok_or_else(|| WorkflowProposalCoordinatorError::Permission {
                proposal_id: Some(proposal_id.to_owned()),
                reason: format!(
                    "local verification repository path for target `{}` is not configured",
                    record.target_id
                ),
            })?;
        coordinator
            .handoff_approved_proposal(
                self.deps.runner.as_ref(),
                &repo_path,
                &publisher,
                remote_base_checker.as_ref(),
                &run,
                target,
                proposal_id,
                req.commit_message,
                req.pr_title,
                req.pr_body,
                now,
            )
            .await
    }

    /// Reconcile an ambiguous workflow proposal publication outcome using
    /// independent read-only forge evidence (never trusting caller URL/OID alone).
    pub async fn reconcile_workflow_proposal(
        &self,
        proposal_id: &str,
        req: crate::workflow_proposals::ReconcileWorkflowProposalRequest,
        now: u64,
    ) -> std::result::Result<
        order_up_core::workflow_proposals::WorkflowProposalMetadata,
        crate::workflow_proposals::WorkflowProposalCoordinatorError,
    > {
        let forge = self.workflow_forge_evidence.as_ref().ok_or_else(|| {
            crate::workflow_proposals::WorkflowProposalCoordinatorError::Permission {
                proposal_id: Some(proposal_id.to_owned()),
                reason:
                    "independent read-only forge evidence authority is unavailable (fail closed)"
                        .to_owned(),
            }
        })?;
        self.workflow_proposal_coordinator()
            .reconcile_with_forge_evidence(
                proposal_id,
                forge.as_ref(),
                req.hint_pr_url.as_deref(),
                now,
            )
            .await
    }

    /// Submit onboarding credentials or retry verification on a saved-credential session.
    pub async fn submit_provider_onboarding(
        &self,
        operator: &str,
        session_id: &str,
        req: crate::provider_onboarding::SubmitOnboardingRequest,
    ) -> std::result::Result<PersistedOnboardingSession, OrderUpError> {
        let policy = self.deps.config.load_agent_policy();
        crate::provider_onboarding::submit_onboarding_session(
            &self.deps.db,
            self.deps.runner.as_ref(),
            self.host_mode(),
            &policy,
            operator,
            session_id,
            req,
        )
        .await
    }

    /// Cancel an active onboarding session owned by `operator`.
    pub async fn cancel_provider_onboarding(
        &self,
        operator: &str,
        session_id: &str,
    ) -> std::result::Result<PersistedOnboardingSession, OrderUpError> {
        crate::provider_onboarding::cancel_onboarding_session(&self.deps.db, operator, session_id)
            .await
    }

    async fn live_model_catalog(
        &self,
        provider: &str,
        force_refresh: bool,
    ) -> Option<Arc<[ProviderModel]>> {
        if !force_refresh {
            let cache = self
                .model_catalog_cache
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            if let Some(cached) = cache.get(provider) {
                if cached.observed_at.elapsed() < MODEL_CATALOG_TTL {
                    return cached.models.clone();
                }
            }
        }

        let models: Option<Arc<[ProviderModel]>> = tokio::time::timeout(
            MODEL_CATALOG_TIMEOUT,
            self.deps.paseo.provider_models(provider),
        )
        .await
        .ok()
        .and_then(Result::ok)
        .filter(|models| !models.is_empty())
        .map(Arc::from);
        self.cache_model_catalog(provider, models.clone(), Instant::now());
        models
    }

    fn cache_model_catalog(
        &self,
        provider: &str,
        models: Option<Arc<[ProviderModel]>>,
        now: Instant,
    ) {
        let mut cache = self
            .model_catalog_cache
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        cache.retain(|_, cached| {
            now.saturating_duration_since(cached.observed_at) < MODEL_CATALOG_TTL
        });
        cache.insert(
            provider.to_owned(),
            CachedModelCatalog {
                observed_at: now,
                models,
            },
        );
    }

    async fn stored_model_catalog(&self, provider: &str) -> Vec<ProviderModel> {
        self.deps
            .db
            .setting_value(&format!("provider_catalog:{provider}"))
            .await
            .ok()
            .flatten()
            .and_then(|v| v.as_array().cloned())
            .unwrap_or_default()
            .into_iter()
            .filter_map(|item| {
                if let Some(id) = item.as_str().filter(|s| !s.is_empty()) {
                    return Some(ProviderModel {
                        id: id.to_owned(),
                        label: id.to_owned(),
                    });
                }
                let obj = item.as_object()?;
                let id = obj
                    .get("id")
                    .and_then(Value::as_str)
                    .filter(|s| !s.is_empty())?;
                let label = obj
                    .get("label")
                    .and_then(Value::as_str)
                    .filter(|s| !s.is_empty())
                    .unwrap_or(id);
                Some(ProviderModel {
                    id: id.to_owned(),
                    label: label.to_owned(),
                })
            })
            .collect()
    }

    pub fn tracker(&self) -> Arc<dyn Tracker> {
        self.deps.tracker.clone()
    }

    pub fn config(&self) -> &ControllerConfig {
        &self.deps.config
    }

    /// Live Kubernetes / remote cluster snapshot when a cluster backend is configured.
    pub async fn cluster_snapshot(&self) -> Result<Option<ClusterSnapshot>> {
        let Some(ref cap) = self.deps.cluster_capacity else {
            return Ok(None);
        };
        Ok(Some(cap.snapshot().await?))
    }

    /// Stop/reap a named Sandbox in the developer's Kubernetes namespace.
    pub async fn stop_cluster_sandbox(&self, sandbox_name: &str) -> Result<()> {
        let Some(ref ctrl) = self.deps.sandbox_control else {
            bail!("No Kubernetes sandbox control backend configured on this controller.");
        };
        ctrl.stop_sandbox(sandbox_name).await?;
        Ok(())
    }

    /// Dispatch a headless worker SandboxClaim (`agent-worker` pool).
    pub async fn spawn_cluster_worker(&self, req: &WorkerTaskRequest) -> Result<WorkerTaskHandle> {
        Self::ensure_direct_queue_allowed()?;
        let Some(ref exec) = self.deps.remote_execution else {
            bail!("No Kubernetes remote execution backend configured on this controller.");
        };
        Ok(exec.spawn_worker(req).await?)
    }

    /// Cancel/delete a headless worker SandboxClaim.
    pub async fn cancel_cluster_worker(&self, claim_name: &str) -> Result<()> {
        let Some(ref exec) = self.deps.remote_execution else {
            bail!("No Kubernetes remote execution backend configured on this controller.");
        };
        exec.cancel_worker(claim_name).await?;
        Ok(())
    }

    fn land_queue_deps(&self) -> LandQueueDeps {
        let github: Arc<dyn GitHub> = match &self.land_dry_run_github {
            Some(dry_run) => dry_run.clone(),
            None => self.deps.github.clone(),
        };
        LandQueueDeps {
            config: Arc::clone(&self.deps.config),
            db: self.deps.db.clone(),
            github,
            verifier: self.deps.verifier.clone(),
            git: self.deps.git.clone(),
            runner: self.deps.runner.clone(),
            inputs_dir: Arc::clone(&self.deps.inputs_dir),
            enforce_signing: self.deps.enforce_signing,
            worktree_hygiene: Arc::clone(&self.worktree_hygiene),
            attempt_ceiling: self.attempt_ceiling(),
            external_feedback_evaluator: self.external_feedback_evaluator.clone(),
        }
    }

    fn sweep_ownership(&self) -> order_up_db::needs_you::Ownership {
        let state = Arc::downgrade(&self.tick_state);
        Arc::new(move |id| {
            state.upgrade().is_none_or(|state| {
                state
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .supervisor
                    .owns(id)
            })
        })
    }

    /// Run one needs-you reconciliation sweep immediately. Test entry point.
    #[doc(hidden)]
    pub async fn reconcile_needs_you_now(&self) -> Result<crate::needs_you_reconcile::SweepReport> {
        let owned = self.sweep_ownership();
        crate::needs_you_reconcile::sweep(
            &self.deps.db,
            self.deps.github.as_ref(),
            self.deps.tracker.as_ref(),
            owned,
            crate::needs_you_reconcile::SWEEP_LIMIT,
            Arc::default(),
        )
        .await
    }

    #[doc(hidden)]
    pub async fn reconcile_dequeued_land_queue_now(
        &self,
        cancel: CancellationToken,
    ) -> Result<usize> {
        let reg = self.deps.config.load_registry();
        let land_deps = self.land_queue_deps();
        reconcile_dequeued_entries_now(&land_deps, &reg, cancel).await
    }

    /// Install a trusted, in-process review verifier before starting the scheduler.
    pub fn with_review_authority(
        mut self,
        authority: Arc<dyn buzz_intake::hosted::review::ReviewAuthority>,
    ) -> Self {
        self.review_authority = Some(authority);
        self
    }

    /// Install an isolated read-only external-feedback evaluator before starting the scheduler.
    pub fn with_external_feedback_evaluator(
        mut self,
        evaluator: Arc<dyn crate::land_queue::external_feedback::ExternalFeedbackEvaluator>,
    ) -> Self {
        self.external_feedback_evaluator = Some(evaluator);
        self
    }

    /// Inject a custom [`order_up_adapters::buzz::DirectSandboxManagerClient`]
    /// (for tests or custom direct `POST /v1/jobs/start` transports).
    pub fn with_direct_sandbox_manager(
        mut self,
        client: Arc<dyn order_up_adapters::buzz::DirectSandboxManagerClient>,
    ) -> Self {
        self.direct_sandbox_manager = Some(client);
        self
    }

    pub fn pipeline_context(&self) -> PipelineContext {
        PipelineContext {
            fleet: self.fleet.clone(),
            draft_edit_locks: Arc::clone(&self.draft_edit_locks),
            coder_poll_trackers: Arc::clone(&self.coder_poll_trackers),
            review_authority: self.review_authority.clone(),
            config: Arc::clone(&self.deps.config),
            db: self.deps.db.clone(),
            tracker: self.deps.tracker.clone(),
            github: self.deps.github.clone(),
            paseo: self.deps.paseo.clone(),
            verifier: self.deps.verifier.clone(),
            sandbox_control: self.deps.sandbox_control.clone(),
            git: self.deps.git.clone(),
            runner: self.deps.runner.clone(),
            inputs_dir: Arc::clone(&self.deps.inputs_dir),
            enforce_signing: self.deps.enforce_signing,
            enforce_secret_scan: self.deps.enforce_secret_scan,
            job_binds: Arc::clone(&self.job_binds),
            direct_sandbox_manager: self.direct_sandbox_manager.clone(),
            wake: Arc::clone(&self.wake),
        }
    }

    /// Consume a single-use launch nonce from hosted `buzz acp-bridge` before the
    /// signed mention event is published: start the direct job sandbox on the real
    /// thread root, or execute `buzz-job-receiver bind` in legacy mode.
    pub async fn bind_job_thread(
        &self,
        req: crate::job_events::BindThreadRequest,
    ) -> std::result::Result<(), crate::job_events::JobBindError> {
        let Some(ref cfg) = self.deps.config.job_events else {
            return Err(crate::job_events::JobBindError::NotConfigured);
        };
        let nonce = req.nonce.clone();
        let bound = self
            .job_binds
            .bind_thread(
                self.deps.runner.as_ref(),
                cfg,
                self.direct_sandbox_manager.as_ref(),
                req,
            )
            .await?;
        if let Some(scope) = bound.pending.workflow_proposal {
            let channel_id = Uuid::parse_str(bound.pending.channel_id.trim()).map_err(|_| {
                crate::job_events::JobBindError::Failed(
                    "verified job bind had invalid channel_id UUID".to_owned(),
                )
            })?;
            let assignment = order_up_core::workflow_proposals::WorkflowProposalAssignment {
                run_id: bound.pending.run_id,
                attempt: bound.pending.attempt.to_string(),
                target_id: scope.target_id,
                kitchen_id: bound.pending.kitchen_id,
                session_id: bound.pending.session,
                agent_pubkey: bound.pending.agent_pubkey,
                channel_id,
                thread_root: bound.thread_root,
                project: bound.pending.project,
                repository: scope.repository,
                base_ref: scope.base_ref,
                base: scope.base,
                branch: scope.branch,
                allowed_paths: scope.allowed_paths,
                expires_at: scope.expires_at,
                active: true,
            };
            if let Err(err) = self.register_workflow_proposal_assignment(assignment).await {
                if let (Some(stop), Some(manager)) = (
                    self.job_binds.cancel(&nonce),
                    self.direct_sandbox_manager.as_ref(),
                ) {
                    let _ = tokio::time::timeout(
                        std::time::Duration::from_secs(20),
                        manager.stop_job(&stop),
                    )
                    .await;
                }
                return Err(crate::job_events::JobBindError::Failed(format!(
                    "failed to register workflow proposal assignment on thread bind: {err}"
                )));
            }
        }
        Ok(())
    }

    /// Expose the pending job-bind reservation store for integration tests.
    #[doc(hidden)]
    pub fn job_bind_store(&self) -> Arc<crate::job_events::PendingJobBindStore> {
        Arc::clone(&self.job_binds)
    }

    /// Best-effort checkpoint capture for any unowned `coding` runs whose
    /// coding session deadline has expired, executed immediately before
    /// `settle_stops` transitions them to `needs_you` (`LAB-173`).
    async fn capture_expiring_coder_checkpoints(&self, owned: &HashSet<String>, now_unix: f64) {
        let Ok(coding_runs) = self.deps.db.runs_in_stages(&["coding"]).await else {
            return;
        };
        if coding_runs.is_empty() {
            return;
        }
        let mut ctx: Option<PipelineContext> = None;
        for run in coding_runs {
            if owned.contains(&run.id) || run.is_cancelled() {
                continue;
            }
            let Ok(Some(session)) = self.deps.db.coding_session(&run.id, run.attempt).await else {
                continue;
            };
            if now_unix < session.deadline {
                continue;
            }
            let ctx = ctx.get_or_insert_with(|| self.pipeline_context());
            if let Some(ref aid_raw) = session.agent_id {
                if let Ok(agent_uuid) = Uuid::parse_str(aid_raw) {
                    ctx.ingest_coder_attempt_events(&run, agent_uuid, true)
                        .await;
                }
            }
            let repo = crate::pipeline::run_work_dir(&self.deps.config.state, &run.id, run.attempt);
            ctx.capture_checkpoint_best_effort(
                &run,
                &repo,
                &session.base,
                "coder_timeout",
                Some(&session.session),
                Some(&session.provider),
                Some(&session.model),
                Some("Coding session deadline expired before completion."),
                false,
            )
            .await;
        }
    }

    async fn reconcile_verifier(&self) {
        match tokio::time::timeout(Duration::from_secs(6), self.deps.verifier.reconcile()).await {
            Ok(Ok(())) => {}
            Ok(Err(err)) => tracing::warn!(%err, "verifier receipt reconciliation failed"),
            Err(_) => tracing::warn!("verifier receipt reconciliation will resume next sweep"),
        }
    }

    /// Startup recovery: reconciles interrupted runs
    /// and stops orphaned Paseo agents for runs transitioned to `interrupted`.
    pub async fn startup_recover(&self) -> Result<RecoveryOutcome> {
        self.reconcile_verifier().await;
        let registry = self.deps.config.load_registry();
        let target_profiles: BTreeMap<String, (String, String, String)> = registry
            .targets
            .iter()
            .map(|(k, p)| {
                (
                    k.clone(),
                    (p.repository.clone(), p.branch.clone(), p.digest()),
                )
            })
            .collect();

        let outcome = self
            .deps
            .db
            .recover_interrupted_runs(target_profiles)
            .await?;
        for run_id in &outcome.interrupted_run_ids {
            if let Ok(uuid) = Uuid::parse_str(run_id) {
                let _ = self.deps.paseo.stop_run(uuid).await;
            }
        }
        let _ = self
            .deps
            .db
            .invalidate_interrupted_speculative_lanes(
                "Controller restarted during speculative verification.".to_owned(),
            )
            .await;
        let _ = self
            .deps
            .db
            .fail_in_progress_advisor_rounds(
                "Controller restarted during in-progress advisor consultation.".to_owned(),
            )
            .await;
        let _ = self
            .deps
            .db
            .cancel_in_progress_eval_runs(
                "Controller restarted while eval run was in progress.".to_owned(),
            )
            .await;
        Ok(outcome)
    }

    /// Run the supervised controller loop until `cancel` triggers, then drain all
    /// in-flight worker tasks before returning.
    pub async fn serve(&self, cancel: CancellationToken) -> Result<()> {
        let lock = ControllerLock::acquire(&self.deps.config.state)?;
        self.startup_recover().await?;
        self.serve_with_lock(lock, cancel).await
    }

    /// Run the supervised controller tick loop using an already-acquired
    /// [`ControllerLock`] (after [`Controller::startup_recover`] has completed).
    /// A server sharing the writer can retain a guard through writer and runtime shutdown.
    pub async fn serve_with_lock(
        &self,
        lock: impl Into<Arc<ControllerLock>>,
        cancel: CancellationToken,
    ) -> Result<()> {
        let _lock = lock.into();
        let mut subscriptions = self.fleet.start(
            self.deps.db.clone(),
            self.deps.config.state.clone(),
            cancel.clone(),
        );
        self.shutting_down.store(false, Ordering::Release);
        let pause = Duration::from_secs(self.deps.config.tick_seconds.max(1));
        while !cancel.is_cancelled() {
            if let Err(err) = self.run_tick(cancel.clone(), false).await {
                tracing::warn!("controller tick error: {err:#}");
            }
            tokio::select! {
                _ = cancel.cancelled() => break,
                _ = self.wake.notified() => {}
                _ = tokio::time::sleep(pause) => {}
            }
        }

        // The supervisor joins the individual channel tasks on cancellation.
        if let Some(Err(_)) = subscriptions.join_next().await {
            tracing::warn!("Fleet subscription supervisor exited unexpectedly");
        }
        self.shutdown_background_tasks().await;
        Ok(())
    }

    /// Mark `shutting_down`, cancel all supervised background tasks, and drain
    /// them cleanly before closing sole-writer.
    async fn shutdown_background_tasks(&self) {
        // Mark `shutting_down` first and await `watcher_task` before taking
        // `worktree_hygiene_task` so builder-watcher cannot race a new sweep
        // past drain, then shut down worktree hygiene cooperatively without
        // `abort()` so in-flight `spawn_blocking` operations finish safely and
        // persist partial counters.
        let (
            supervisor,
            land_tasks,
            git_queue_task,
            pr_verify_tasks,
            cancelled_pr_verifies,
            land_reconcile_task,
            watcher_task,
            discovery_cancel,
            discovery_task,
            paseo_watch_task,
            nightly_sweep_cancel,
            nightly_sweep_task,
            eval_run_cancel,
            mut eval_run_tasks,
        ) = {
            let mut st = self.lock_tick_state();
            self.shutting_down.store(true, Ordering::Release);
            if let Some((ref sweep_cancel, _)) = st.worktree_hygiene_task {
                sweep_cancel.cancel();
            }
            if let Some((ref cleanup_cancel, _)) = st.pending_coder_cleanup_task {
                cleanup_cancel.cancel();
            }
            (
                std::mem::take(&mut st.supervisor),
                std::mem::take(&mut st.land_queue_tasks),
                st.git_queue_task.take(),
                std::mem::take(&mut st.pr_verify_tasks),
                std::mem::take(&mut st.cancelled_pr_verify_handles),
                st.land_dequeued_reconcile_task.take(),
                st.builder_watcher_task.take(),
                st.discovery_cancel.take(),
                st.discovery_task.take(),
                st.paseo_watch_task.take(),
                st.nightly_sweep_cancel.take(),
                st.nightly_sweep_task.take(),
                st.eval_run_cancel.take(),
                std::mem::take(&mut st.eval_run_tasks),
            )
        };
        if let Some(tok) = discovery_cancel {
            tok.cancel();
        }
        if let Some(tok) = nightly_sweep_cancel {
            tok.cancel();
        }
        if let Some(tok) = eval_run_cancel {
            tok.cancel();
        }
        if let Some(task) = git_queue_task {
            let _ = task.await;
        }
        supervisor.drain().await;
        for (_repo, task) in land_tasks {
            let _ = task.handle.await;
        }
        for (_key, task) in pr_verify_tasks {
            task.cancel.cancel();
            let _ = task.handle.await;
        }
        for handle in cancelled_pr_verifies {
            let _ = handle.await;
        }
        if let Some(handle) = land_reconcile_task {
            let restored = handle.await.unwrap_or_default();
            self.lock_tick_state().land_dequeued_reconcile_throttle = Some(restored);
        }
        if let Some(handle) = watcher_task {
            let _ = handle.await;
        }
        if let Some(handle) = discovery_task {
            let _ = handle.await;
        }
        if let Some(handle) = paseo_watch_task {
            handle.abort();
            let _ = handle.await;
        }
        let worktree_hygiene_task = self.lock_tick_state().worktree_hygiene_task.take();
        if let Some((sweep_cancel, handle)) = worktree_hygiene_task {
            sweep_cancel.cancel();
            let _ = handle.await;
        }
        let interview = self.lock_tick_state().interview_task.take();
        if let Some(handle) = interview {
            handle.abort();
            let _ = handle.await;
        }
        let needs_you_sweep = self.lock_tick_state().needs_you_sweep_task.take();
        if let Some(handle) = needs_you_sweep {
            handle.abort();
            let _ = handle.await;
        }
        let quality_scorers_task = self.lock_tick_state().quality_scorers_task.take();
        if let Some((scorer_cancel, handle)) = quality_scorers_task {
            scorer_cancel.cancel();
            let _ = handle.await;
        }
        let pending_coder_cleanup_task = self.lock_tick_state().pending_coder_cleanup_task.take();
        if let Some((cleanup_cancel, handle)) = pending_coder_cleanup_task {
            cleanup_cancel.cancel();
            let _ = handle.await;
        }
        self.worktree_hygiene.drain_post_merge().await;
        if let Some(handle) = nightly_sweep_task {
            let _ = handle.await;
        }
        while let Some(res) = eval_run_tasks.join_next().await {
            if let Err(err) = res {
                if !err.is_cancelled() {
                    tracing::error!(error = %err, "order-up: eval run supervisor task panicked during shutdown");
                }
            }
        }
    }

    /// Await any currently spawned background scheduled nightly sweep task cleanly
    /// (used by deterministic integration tests).
    #[doc(hidden)]
    pub async fn drain_nightly_sweep_task(&self) {
        let handle = {
            let mut st = self.lock_tick_state();
            st.nightly_sweep_cancel.take();
            st.nightly_sweep_task.take()
        };
        if let Some(h) = handle {
            let _ = h.await;
        }
    }

    /// Returns the currently cached next scheduled nightly check timestamp (for tests).
    #[doc(hidden)]
    pub async fn next_nightly_check_unix(&self) -> Option<i64> {
        self.lock_tick_state().next_nightly_check_unix
    }

    async fn record_nightly_sweep_failure(&self, summary: &str, interval: i64) {
        let now_secs = self.deps.db.now().unix_timestamp();
        let until = match crate::nightly::persist_nightly_sweep_error(
            &self.deps.db,
            now_secs,
            interval,
            summary,
        )
        .await
        {
            Ok((_, until)) => until,
            Err(persist_err) => {
                tracing::warn!(
                    error = %persist_err,
                    "order-up-controller: failed to persist nightly sweep backoff"
                );
                now_secs.saturating_add(order_up_core::nightly::nightly_error_backoff_secs(
                    1, interval,
                ))
            }
        };
        self.lock_tick_state().next_nightly_check_unix = Some(until);
    }

    /// Execute one fleet-wide scheduled nightly sweep pass directly (useful for
    /// tests and explicit operator verification).
    pub async fn run_nightly_sweep_now(
        &self,
        cancel: CancellationToken,
    ) -> Result<Vec<crate::nightly::NightlyTargetRunOutcome>> {
        let interval = self.deps.config.nightly_interval_secs.max(1) as i64;
        let cfg_for_reg = self.deps.config.clone();
        let registry = match tokio::task::spawn_blocking(move || cfg_for_reg.load_registry()).await
        {
            Ok(reg) => reg,
            Err(err) => {
                let msg = format!("load registry task panicked: {err}");
                if !cancel.is_cancelled() {
                    self.record_nightly_sweep_failure(&msg, interval).await;
                }
                return Err(anyhow!(msg));
            }
        };
        let deps = crate::nightly::NightlyRunnerDeps {
            config: self.deps.config.clone(),
            db: Arc::clone(&self.deps.db),
            verifier: Arc::clone(&self.deps.verifier),
            git: self.deps.git.clone(),
            runner: Arc::clone(&self.deps.runner),
            inputs_dir: self.deps.inputs_dir.clone(),
        };
        let (state, outcomes) =
            match crate::nightly::run_nightly_sweep(&deps, &registry, interval, cancel.clone())
                .await
            {
                Ok(res) => res,
                Err(err) => {
                    if !cancel.is_cancelled() {
                        self.record_nightly_sweep_failure(&err.to_string(), interval)
                            .await;
                    }
                    return Err(err);
                }
            };
        if !cancel.is_cancelled() {
            self.queue_nightly_regression_fixes(&registry, &outcomes)
                .await;
        }
        let deferred = outcomes
            .iter()
            .any(|o| matches!(o, crate::nightly::NightlyTargetRunOutcome::Deferred { .. }));
        let now_secs = self.deps.db.now().unix_timestamp();
        let next_due = if deferred {
            const NIGHTLY_PREEMPT_RETRY_SECS: i64 = 60;
            Some(now_secs.saturating_add(NIGHTLY_PREEMPT_RETRY_SECS.min(interval)))
        } else {
            state.next_due_unix(
                registry.targets.keys().map(String::as_str),
                now_secs,
                interval,
            )
        };
        self.lock_tick_state().next_nightly_check_unix =
            next_due.or_else(|| Some(now_secs.saturating_add(interval)));
        Ok(outcomes)
    }

    /// Queue `regression-fix` runs for new failing tests found by a nightly sweep, for
    /// targets that opted in with `[targets.<id>.nightly] auto_regression_fix = true`.
    ///
    /// Dedupe key is `(target, test, main SHA)`, enforced by a deterministic run id; a test
    /// that already has an open `regression-fix` run is also skipped. Best effort: errors are
    /// logged and never fail the sweep.
    async fn queue_nightly_regression_fixes(
        &self,
        registry: &order_up_core::config::ProjectRegistry,
        outcomes: &[crate::nightly::NightlyTargetRunOutcome],
    ) {
        for outcome in outcomes {
            let crate::nightly::NightlyTargetRunOutcome::Failed {
                target_id,
                head,
                failed_stage,
                failed_tests,
                ..
            } = outcome
            else {
                continue;
            };
            let Some(profile) = registry.targets.get(target_id) else {
                continue;
            };
            if !profile.nightly.auto_regression_fix || failed_tests.is_empty() {
                continue;
            }
            let _guard = self.regression_locks.lock(target_id.clone()).await;
            if let Err(err) = self
                .queue_target_regression_fixes(
                    target_id,
                    profile,
                    head,
                    repair_events::Origin::Nightly(failed_stage),
                    failed_tests,
                )
                .await
            {
                tracing::warn!(
                    target_id = %target_id,
                    error = %err,
                    "order-up nightly runner: auto regression-fix queueing failed"
                );
            }
        }
    }

    async fn queue_target_regression_fixes(
        &self,
        target_id: &str,
        profile: &order_up_core::config::TargetProfile,
        head: &str,
        origin: repair_events::Origin<'_>,
        failed_tests: &[String],
    ) -> Result<u32> {
        use crate::nightly::{decide_auto_fix, exact_test_name, AutoFixDecision, AutoFixFacts};
        use order_up_core::test_health::TestHealthStatus;

        // The task runs by exact path, so a nextest binary prefix must not hide
        // a known flake when a later run reports the path via libtest.
        let health = crate::test_health::health_by_test(&self.deps.db, &profile.repository).await?;
        let flaky: std::collections::BTreeSet<&str> = health
            .iter()
            .filter(|(_, status)| **status == TestHealthStatus::Flaky)
            .filter_map(|(name, _)| exact_test_name(name))
            .collect();
        let open_tests: std::collections::BTreeSet<String> = self
            .deps
            .db
            .runs_in_stages(ACTIVE_STAGES)
            .await?
            .into_iter()
            .filter(|r| r.target_id == target_id)
            .filter_map(|r| order_up_core::lessons::regression_fix_inputs(r.task_spec.as_deref()))
            .map(|i| i.test)
            .collect();

        let cap = origin.cap(profile);
        let mut queued = 0u32;
        for raw in failed_tests {
            let Some(test) = exact_test_name(raw) else {
                tracing::info!(
                    target_id = %target_id,
                    test = %raw,
                    "order-up regression repair: failing test is not an exact Rust test name; not auto-queued"
                );
                continue;
            };
            let run_uuid = Uuid::new_v5(
                &Uuid::NAMESPACE_OID,
                format!("order-up/nightly-regression-fix\0{target_id}\0{test}\0{head}").as_bytes(),
            );
            let already_queued_for_sha = self
                .deps
                .db
                .read_handle()
                .run_by_id(&run_uuid.to_string())
                .await?
                .is_some();
            let decision = decide_auto_fix(AutoFixFacts {
                enabled: true, // The caller checked the source-specific opt-in.
                flaky: flaky.contains(test),
                duplicate: already_queued_for_sha || open_tests.contains(test),
                queued_this_sweep: queued,
                cap,
            });
            match decision {
                AutoFixDecision::Disabled => return Ok(queued),
                AutoFixDecision::SkipFlaky => {
                    tracing::warn!(
                        target_id = %target_id,
                        test = %test,
                        "order-up regression repair: failing test is flaky; regression-fix not queued"
                    );
                }
                AutoFixDecision::SkipDuplicate => {
                    tracing::info!(
                        target_id = %target_id,
                        test = %test,
                        "order-up regression repair: regression-fix already queued or open for test"
                    );
                }
                AutoFixDecision::SkipCap => {
                    tracing::info!(
                        target_id = %target_id,
                        test = %test,
                        cap,
                        "order-up regression repair: per-sweep regression-fix cap reached"
                    );
                    break;
                }
                AutoFixDecision::Queue => {
                    let short_sha: String = head.chars().take(12).collect();
                    let report = origin.report(&profile.branch, &short_sha);
                    let task_spec = parse_regression_fix_task_spec(&json!({
                        "kind": REGRESSION_FIX_TASK,
                        "test": test,
                        "workspace": ".",
                        "report": report,
                    }))?;
                    let title: String = format!("Fix {} regression: {test}", origin.label())
                        .chars()
                        .take(240)
                        .collect();
                    let instructions = format!(
                        "{report} Reproduce the failure in `{test}`, fix the root cause, and keep or add a regression test so it stays green."
                    );
                    let ids = TrackerlessIds {
                        prefix: "NFIX",
                        run: run_uuid,
                        issue: run_uuid,
                    };
                    match self
                        .enqueue_trackerless_run(
                            target_id,
                            title,
                            instructions,
                            None,
                            ids,
                            Some("repair".to_owned()),
                            Some(task_spec),
                            format!("Queued by {} for failing test `{test}`.", origin.label()),
                        )
                        .await
                    {
                        Ok(_) => queued += 1,
                        Err(err)
                            if matches!(
                                err.downcast_ref::<OrderWriteError>(),
                                Some(OrderWriteError::Domain(OrderUpError::Conflict(_)))
                            ) => {}
                        Err(err) => return Err(err),
                    }
                }
            }
        }
        Ok(queued)
    }

    /// Returns the currently cached next scheduled dreams check timestamp (for tests).
    #[doc(hidden)]
    pub async fn next_dreams_check_unix(&self) -> Option<i64> {
        self.lock_tick_state().next_dreams_check_unix
    }

    /// Returns whether direct (non-dedicated-project) intake is allowed in this process.
    pub fn direct_queue_allowed() -> bool {
        Self::ensure_direct_queue_allowed().is_ok()
    }

    /// Returns whether scheduled dreams (`skill-consolidate`) are active on this controller.
    pub fn dreams_scheduler_active(&self) -> bool {
        self.deps.config.dreams_scheduler_enabled && Self::direct_queue_allowed()
    }

    /// Execute one fleet-wide scheduled dreams (`skill-consolidate`) sweep pass directly
    /// (used by tick step `10g` and deterministic integration tests).
    pub async fn run_dreams_sweep_now(&self) -> Result<Vec<DreamsTargetSweepOutcome>> {
        Self::ensure_direct_queue_allowed()?;
        let now_secs = self.deps.db.now().unix_timestamp();

        let hold_active = self.deps.db.read_handle().dreams_held().await?;
        let builder_reserved = if hold_active {
            false
        } else {
            is_builder_reserved(self.deps.config.builder_slot_helper.as_deref()).await
        };
        if hold_active || builder_reserved {
            self.lock_tick_state().next_dreams_check_unix = Some(now_secs.saturating_add(60));
            return Ok(Vec::new());
        }

        let cfg_for_reg = self.deps.config.clone();
        let registry = tokio::task::spawn_blocking(move || cfg_for_reg.try_load_registry())
            .await
            .map_err(|err| anyhow!("load registry task panicked: {err}"))??;

        let stored = self.deps.db.setting_value(DREAMS_SWEEP_SETTING_KEY).await?;
        let mut state = DreamsSweepState::from_setting(stored);
        let needs_prune = state
            .targets
            .keys()
            .any(|tid| !registry.targets.contains_key(tid));

        let due_targets: Vec<(String, order_up_core::config::TargetDreamsConfig)> = registry
            .targets
            .iter()
            .filter(|(tid, profile)| {
                profile.dreams.enabled
                    && state.is_target_due(tid, now_secs, profile.dreams.interval_secs)
            })
            .map(|(tid, profile)| (tid.clone(), profile.dreams.clone()))
            .collect();

        let mut outcomes = Vec::with_capacity(due_targets.len());
        let mut recorded_checks: Vec<(String, String, Option<String>, bool)> =
            Vec::with_capacity(due_targets.len());

        for (target_id, dreams_cfg) in due_targets {
            if let Err(err) = self
                .triage_coder_friction_for_target(
                    &target_id,
                    &registry.targets[&target_id],
                    &dreams_cfg,
                )
                .await
            {
                tracing::warn!(
                    target = %target_id,
                    error = %err,
                    "order-up-controller: nightly coder friction triage failed for target"
                );
            }
            if let Err(err) = self
                .triage_lint_graduation_for_target(
                    &target_id,
                    &registry.targets[&target_id],
                    &dreams_cfg,
                )
                .await
            {
                tracing::warn!(
                    target = %target_id,
                    error = %err,
                    "order-up-controller: scheduled lint graduation triage failed for target"
                );
            }
            if let Err(err) = self
                .triage_test_weeding_for_target(
                    &target_id,
                    &registry.targets[&target_id],
                    &dreams_cfg,
                )
                .await
            {
                tracing::warn!(
                    target = %target_id,
                    error = %err,
                    "order-up-controller: scheduled test-suite weeding audit failed for target"
                );
            }
            match self
                .queue_skill_consolidate_for_target(SkillConsolidateQueueRequest {
                    trigger: order_up_db::DreamTrigger::Scheduled,
                    area: None,
                    profile: &registry.targets[&target_id],
                    target_id: &target_id,
                    limit: dreams_cfg.limit,
                    min_lessons: dreams_cfg.min_unconsolidated_lessons,
                    dry_run: false,
                    title: None,
                    requested_identifier: None,
                    attach_kind: None,
                })
                .await
            {
                Ok(SkillConsolidateQueueOutcome::Queued { run_id, brief, .. }) => {
                    tracing::info!(
                        target = %target_id,
                        run_id = %run_id,
                        unconsolidated = brief.total_unconsolidated,
                        included = brief.included_lessons,
                        "order-up-controller: scheduled dreams queued skill-consolidate run"
                    );
                    recorded_checks.push((
                        target_id.clone(),
                        "queued".to_owned(),
                        Some(run_id.clone()),
                        false,
                    ));
                    outcomes.push(DreamsTargetSweepOutcome {
                        target_id,
                        outcome: "queued".to_owned(),
                        run_id: Some(run_id),
                        unconsolidated_lessons: brief.total_unconsolidated,
                    });
                }
                Ok(SkillConsolidateQueueOutcome::BelowThreshold { brief }) => {
                    recorded_checks.push((
                        target_id.clone(),
                        "below_threshold".to_owned(),
                        None,
                        false,
                    ));
                    outcomes.push(DreamsTargetSweepOutcome {
                        target_id,
                        outcome: "below_threshold".to_owned(),
                        run_id: None,
                        unconsolidated_lessons: brief.total_unconsolidated,
                    });
                }
                Ok(SkillConsolidateQueueOutcome::Suppressed {
                    run_id,
                    brief,
                    reason,
                    ..
                }) => {
                    recorded_checks.push((
                        target_id.clone(),
                        reason.clone(),
                        Some(run_id.clone()),
                        false,
                    ));
                    outcomes.push(DreamsTargetSweepOutcome {
                        target_id,
                        outcome: reason.clone(),
                        run_id: Some(run_id),
                        unconsolidated_lessons: brief.total_unconsolidated,
                    });
                }
                Ok(SkillConsolidateQueueOutcome::Skipped(skip)) => {
                    let outcome = skip.reason().to_owned();
                    recorded_checks.push((target_id.clone(), outcome.clone(), None, false));
                    outcomes.push(DreamsTargetSweepOutcome {
                        target_id,
                        outcome,
                        run_id: None,
                        unconsolidated_lessons: 0,
                    });
                }
                Ok(SkillConsolidateQueueOutcome::DryRun { .. }) => {}
                Err(err) => {
                    tracing::warn!(
                        target = %target_id,
                        error = %err,
                        "order-up-controller: scheduled dreams check failed for target"
                    );
                    recorded_checks.push((target_id.clone(), "error".to_owned(), None, true));
                    outcomes.push(DreamsTargetSweepOutcome {
                        target_id,
                        outcome: "error".to_owned(),
                        run_id: None,
                        unconsolidated_lessons: 0,
                    });
                }
            }
        }

        if needs_prune || !recorded_checks.is_empty() {
            let reg_arc = Arc::clone(&registry);
            let checks_arc = Arc::new(recorded_checks);
            state = crate::retry_idempotent_write(|| {
                let reg_inner = Arc::clone(&reg_arc);
                let checks_inner = Arc::clone(&checks_arc);
                self.deps.db.update_setting_atomic(
                    DREAMS_SWEEP_SETTING_KEY.to_owned(),
                    move |prev| {
                        let mut next_state = DreamsSweepState::from_setting(prev);
                        next_state.prune_targets(&reg_inner);
                        for (tid, outcome, run_id, is_error) in checks_inner.iter() {
                            next_state.record_check(
                                tid,
                                now_secs,
                                outcome,
                                run_id.clone(),
                                *is_error,
                            );
                        }
                        let val = serde_json::to_value(&next_state)
                            .map_err(|e| OrderUpError::InvalidData(e.to_string()))?;
                        Ok((val, next_state))
                    },
                )
            })
            .await?;
        }

        let next_due = state
            .next_due_unix(&registry, now_secs)
            .or_else(|| Some(now_secs.saturating_add(DEFAULT_DREAMS_INTERVAL_SECS as i64)));
        self.lock_tick_state().next_dreams_check_unix = next_due;
        Ok(outcomes)
    }

    /// Execute nightly coder friction triage for a single enrolled target (used by
    /// deterministic tests and on-demand inspection).
    pub async fn run_friction_triage_for_target_now(
        &self,
        target_id: &str,
    ) -> Result<crate::friction_triage::FrictionTriageSummary> {
        Self::ensure_direct_queue_allowed()?;
        let registry = self.deps.config.load_registry();
        let profile = registry
            .targets
            .get(target_id)
            .ok_or_else(|| anyhow!("Target `{target_id}` is not enrolled in projects.toml"))?;
        self.triage_coder_friction_for_target(target_id, profile, &profile.dreams)
            .await
    }

    /// Execute declarative AST lint graduation triage for a single enrolled target
    /// (used by Dreams sweeps, deterministic tests, and on-demand inspection).
    pub async fn run_lint_graduation_for_target_now(
        &self,
        target_id: &str,
    ) -> Result<LintGraduationTriageSummary> {
        Self::ensure_direct_queue_allowed()?;
        let registry = self.deps.config.load_registry();
        let profile = registry
            .targets
            .get(target_id)
            .ok_or_else(|| anyhow!("Target `{target_id}` is not enrolled in projects.toml"))?;
        self.triage_lint_graduation_for_target(target_id, profile, &profile.dreams)
            .await
    }

    /// Execute scheduled read-only test-suite weeding audit for a single enrolled
    /// target (used by Dreams sweeps, deterministic tests, and on-demand inspection).
    pub async fn run_test_weeding_for_target_now(
        &self,
        target_id: &str,
    ) -> Result<TestWeedingTriageSummary> {
        Self::ensure_direct_queue_allowed()?;
        let registry = self.deps.config.load_registry();
        let profile = registry
            .targets
            .get(target_id)
            .ok_or_else(|| anyhow!("Target `{target_id}` is not enrolled in projects.toml"))?;
        self.triage_test_weeding_for_target(target_id, profile, &profile.dreams)
            .await
    }

    /// Run a read-only test-suite weeding audit against the target's frozen base
    /// commit and persisted per-test runtime telemetry, queuing at most one bounded
    /// draft `test-weeding` cleanup PR when findings surface.
    async fn triage_test_weeding_for_target(
        &self,
        target_id: &str,
        profile: &order_up_core::config::TargetProfile,
        dreams_cfg: &order_up_core::config::TargetDreamsConfig,
    ) -> Result<TestWeedingTriageSummary> {
        const MAX_TEST_WEEDING_RETRIES_PER_EVIDENCE: usize = 1;
        const TEST_WEEDING_FAILURE_COOLDOWN_SECS: i64 = 6 * 3600;

        let mut summary = TestWeedingTriageSummary {
            target_id: target_id.to_owned(),
            ..Default::default()
        };
        if profile.uses_git_queue() {
            summary.skipped_git_queue = true;
            return Ok(summary);
        }

        let mirror = order_up_adapters::git::mirror_path(
            &self.deps.config.state,
            target_id,
            &profile.repository,
            &profile.branch,
        );
        let repair = mirror.with_extension("repair");
        if !mirror.is_dir() || repair.exists() {
            summary.skipped_no_mirror = true;
            return Ok(summary);
        }
        let Ok(mirror_guard) = order_up_adapters::git::MirrorLock::try_acquire(
            &mirror,
            order_up_adapters::git::MirrorLockMode::Shared,
        ) else {
            summary.skipped_no_mirror = true;
            return Ok(summary);
        };
        // Re-check under the shared lock so a mirror rebuilt or flagged for repair
        // between the fast check and flock acquisition is never scanned.
        if !mirror.is_dir() || repair.exists() {
            summary.skipped_no_mirror = true;
            return Ok(summary);
        }

        let branch_ref = format!("refs/heads/{}", profile.branch);
        let Ok(base_rev) = self.deps.git.rev_parse(&mirror, &branch_ref).await else {
            summary.skipped_no_mirror = true;
            return Ok(summary);
        };

        let fallback = self.deps.config.resolve_target_manifest(profile);
        let fallback_ref = fallback.as_ref().map(|(l, p)| (l.as_str(), p.as_path()));
        let policy_plan = crate::stages::plan_from_repo_with_fallback(
            self.deps.runner.as_ref(),
            &mirror,
            &base_rev,
            self.deps.config.types_dir.as_deref(),
            fallback_ref,
        )
        .await?;

        let opt_in =
            dreams_cfg.test_weeding || policy_plan.test_weeding.as_ref().is_some_and(|w| w.enabled);
        if !opt_in {
            return Ok(summary);
        }

        let effective_policy = match policy_plan.test_weeding {
            Some(mut p) => {
                p.enabled = true;
                p
            }
            None => order_up_policy::stages::TestWeedingPolicy {
                enabled: true,
                slow_ms: dreams_cfg.test_weeding_slow_ms,
                ..order_up_policy::stages::TestWeedingPolicy::default()
            },
        };

        let now = self.deps.db.now();
        let now_unix = now.unix_timestamp();
        let now_ns = now.unix_timestamp_nanos().clamp(0, i64::MAX as i128) as i64;
        let db_timings = order_up_db::health::repo_test_case_timings(
            self.deps.db.read_handle().readers(),
            &profile.repository,
            now_ns,
            dreams_cfg.test_weeding_cooldown_days,
            250,
        )
        .await
        .unwrap_or_default();
        let telemetry: Vec<order_up_policy::test_weeding::ObservedTestTelemetry> = db_timings
            .into_iter()
            .map(|t| order_up_policy::test_weeding::ObservedTestTelemetry {
                suite: t.suite,
                case_name: t.case_name,
                avg_duration_ms: t.avg_duration_ms,
                max_duration_ms: t.max_duration_ms,
                flaky_count: t.flaky_count,
                run_count: t.run_count,
            })
            .collect();

        let mut report = order_up_policy::test_weeding::scan_test_weeding_in_repo(
            self.deps.runner.as_ref(),
            &mirror,
            &base_rev,
            &telemetry,
            &effective_policy,
        )
        .await?;
        drop(mirror_guard);
        // Use the apples-to-apples per-run suite average from `test_case_results`
        // (matching `run_test_case_duration_ms` on the PR) rather than a top-N case sum.
        report.baseline_duration_ms = order_up_db::health::repo_baseline_test_suite_duration_ms(
            self.deps.db.read_handle().readers(),
            &profile.repository,
            now_ns,
            dreams_cfg.test_weeding_cooldown_days,
        )
        .await
        .ok()
        .flatten();
        summary.findings_found = report.findings.len();
        summary.baseline_test_count = report.baseline_test_count;
        if report.findings.is_empty() {
            return Ok(summary);
        }

        // At most one active test-weeding run per target at a time.
        let active_runs = self.deps.db.runs_in_stages(ACTIVE_STAGES).await?;
        if active_runs.iter().any(|r| {
            r.target_id == target_id
                && run_task_kind(r.task_spec.as_deref()).as_deref() == Some(TEST_WEEDING_TASK)
        }) {
            summary.deduped_existing += 1;
            return Ok(summary);
        }

        // Synthetic issue is scoped per target so `prior_runs` captures both exact-snapshot
        // dedupe and target-level post-close/post-merge cooldown across fingerprint changes.
        let issue_uuid = test_weeding_issue_uuid(target_id);
        let synthetic_issue_id = synthetic_trackerless_issue_id(issue_uuid);
        let prior_runs: Vec<_> = self
            .deps
            .db
            .read_handle()
            .runs_for_issue(synthetic_issue_id)
            .await?
            .into_iter()
            .filter(|r| {
                r.target_id == target_id
                    && run_task_kind(r.task_spec.as_deref()).as_deref() == Some(TEST_WEEDING_TASK)
            })
            .collect();

        if prior_runs
            .iter()
            .any(|r| ACTIVE_STAGES.contains(&r.stage.as_str()))
        {
            summary.deduped_existing += 1;
            return Ok(summary);
        }

        let cooldown_cutoff_unix = now_unix.saturating_sub(
            i64::from(dreams_cfg.test_weeding_cooldown_days.max(1)).saturating_mul(86_400),
        );
        let evidence_run_ids: Vec<(Uuid, String)> = (0..=MAX_TEST_WEEDING_RETRIES_PER_EVIDENCE)
            .map(|attempt| {
                let id =
                    test_weeding_retry_run_id(target_id, &report.audit_fingerprint, attempt as u32);
                (id, id.to_string())
            })
            .collect();
        let prior_ids: BTreeSet<&str> = prior_runs.iter().map(|r| r.id.as_str()).collect();

        // Dedup if (a) this exact audit snapshot was already done/merged/closed, or
        // (b) any weeding PR for this target was closed/done/merged within cooldown_days.
        let blocked_by_completed_or_cooldown = prior_runs.iter().any(|r| {
            matches!(r.stage.as_str(), "done" | "merged" | "closed")
                && (evidence_run_ids.iter().any(|(_, id)| id == &r.id)
                    || parse_run_timestamp_unix(&r.updated)
                        .or_else(|| parse_run_timestamp_unix(&r.created))
                        .is_some_and(|ts| ts >= cooldown_cutoff_unix))
        });
        if blocked_by_completed_or_cooldown {
            summary.deduped_existing += 1;
            return Ok(summary);
        }

        let Some((run_uuid, _)) = evidence_run_ids
            .iter()
            .find(|(_, id_str)| !prior_ids.contains(id_str.as_str()))
            .cloned()
        else {
            summary.exhausted_failed += 1;
            return Ok(summary);
        };

        let latest_failed_unix = prior_runs
            .iter()
            .filter(|r| {
                !ACTIVE_STAGES.contains(&r.stage.as_str())
                    && !matches!(r.stage.as_str(), "done" | "merged" | "closed")
            })
            .filter_map(|r| {
                parse_run_timestamp_unix(&r.updated)
                    .or_else(|| parse_run_timestamp_unix(&r.created))
            })
            .max();
        if let Some(failed_ts) = latest_failed_unix {
            if now_unix.saturating_sub(failed_ts) < TEST_WEEDING_FAILURE_COOLDOWN_SECS {
                summary.cooling_down_failed += 1;
                return Ok(summary);
            }
        }

        let title = format!(
            "Weed brittle/low-signal tests ({} audit finding(s))",
            report.findings.len()
        );
        let instructions = report.render_cleanup_instructions(target_id, &effective_policy);
        let task_spec = serde_json::to_string(&json!({
            "inputs": {
                "kind": TEST_WEEDING_TASK,
                "target_id": target_id,
                "audit_fingerprint": report.audit_fingerprint,
                "baseline_test_count": report.baseline_test_count,
                "baseline_duration_ms": report.baseline_duration_ms,
                "findings_count": report.findings.len(),
                "max_removed_tests_per_pr": effective_policy.max_removed_tests_per_pr,
                "require_mutation_non_regression": effective_policy.require_mutation_non_regression,
                "require_crap_non_regression": effective_policy.require_crap_non_regression,
                "category_counts": report.category_counts,
            }
        }))?;
        let ids = TrackerlessIds {
            prefix: "WEED",
            run: run_uuid,
            issue: issue_uuid,
        };
        match self
            .enqueue_trackerless_run(
                target_id,
                title,
                instructions,
                None,
                ids,
                Some("upkeep".to_owned()),
                Some(task_spec),
                format!(
                    "Queued scheduled test-suite weeding audit draft PR for `{target_id}` ({} finding(s), {} baseline tests).",
                    report.findings.len(),
                    report.baseline_test_count
                ),
            )
            .await
        {
            Ok((outcome, _)) => {
                summary.queued_runs.push(outcome.run_id);
            }
            Err(err)
                if matches!(
                    err.downcast_ref::<OrderWriteError>(),
                    Some(OrderWriteError::Domain(OrderUpError::Conflict(_)))
                ) =>
            {
                summary.deduped_existing += 1;
            }
            Err(err) => return Err(err),
        }

        Ok(summary)
    }

    /// Surface corroborated `deterministic_check_candidate` lesson clusters for
    /// one target into bounded draft `lint-graduation` upkeep runs with
    /// deduplication and age decay.
    async fn triage_lint_graduation_for_target(
        &self,
        target_id: &str,
        profile: &order_up_core::config::TargetProfile,
        dreams_cfg: &order_up_core::config::TargetDreamsConfig,
    ) -> Result<LintGraduationTriageSummary> {
        let mut summary = LintGraduationTriageSummary {
            target_id: target_id.to_owned(),
            ..Default::default()
        };
        if !dreams_cfg.lint_graduation {
            return Ok(summary);
        }
        if profile.uses_git_queue() {
            summary.skipped_git_queue = true;
            return Ok(summary);
        }

        let now = self.deps.db.now();
        let lessons = self
            .deps
            .db
            .read_handle()
            .promotion_lessons(Some(target_id), now)
            .await?;
        let clusters = lint_graduation_clusters(
            &lessons,
            now.unix_timestamp(),
            dreams_cfg.lint_graduation_decay_days,
        );
        summary.clusters_found = clusters.len();
        if clusters.is_empty() {
            return Ok(summary);
        }

        let active_runs = self.deps.db.runs_in_stages(ACTIVE_STAGES).await?;
        let active_rule_refs: BTreeSet<String> = active_runs
            .into_iter()
            .filter(|r| r.target_id == target_id)
            .filter_map(|r| lint_graduation_rule_ref(r.task_spec.as_deref()))
            .collect();

        let cap = dreams_cfg.lint_graduation_max_per_sweep;
        let now_unix = now.unix_timestamp();
        let decay_cutoff_unix = now_unix.saturating_sub(
            i64::from(dreams_cfg.lint_graduation_decay_days.max(1)).saturating_mul(86_400),
        );
        let mut dispatched = 0u32;

        for cluster in &clusters {
            let rule_ref = cluster.rule_ref;
            if active_rule_refs.contains(rule_ref) {
                summary.deduped_existing += 1;
                continue;
            }
            let rule_id = cluster.rule_id();
            let synthetic_issue_id = synthetic_trackerless_issue_id(rule_id);
            let prior_runs: Vec<_> = self
                .deps
                .db
                .read_handle()
                .runs_for_issue(synthetic_issue_id)
                .await?
                .into_iter()
                .filter(|r| {
                    r.target_id == target_id
                        && run_task_kind(r.task_spec.as_deref()).as_deref()
                            == Some(LINT_GRADUATION_TASK)
                })
                .collect();

            let evidence_run_ids: Vec<(Uuid, String)> = (0
                ..=MAX_LINT_GRADUATION_RETRIES_PER_EVIDENCE)
                .map(|attempt| {
                    let id = cluster.retry_run_id(attempt as u32);
                    (id, id.to_string())
                })
                .collect();
            let prior_ids: BTreeSet<&str> = prior_runs.iter().map(|r| r.id.as_str()).collect();

            if prior_runs.iter().any(|r| {
                ACTIVE_STAGES.contains(&r.stage.as_str())
                    || matches!(r.stage.as_str(), "done" | "merged")
            }) {
                summary.deduped_existing += 1;
                continue;
            }

            // Respect an explicit human close on a draft PR for this evidence snapshot or
            // within the active decay window so closed proposals are not re-opened immediately.
            let has_active_closed = prior_runs.iter().any(|r| {
                r.stage == "closed"
                    && (evidence_run_ids.iter().any(|(_, id)| id == &r.id)
                        || parse_run_timestamp_unix(&r.updated)
                            .or_else(|| parse_run_timestamp_unix(&r.created))
                            .is_some_and(|ts| ts >= decay_cutoff_unix))
            });
            if has_active_closed {
                summary.deduped_existing += 1;
                continue;
            }

            let Some((run_uuid, _)) = evidence_run_ids
                .iter()
                .find(|(_, id_str)| !prior_ids.contains(id_str.as_str()))
                .cloned()
            else {
                tracing::warn!(
                    target = %target_id,
                    rule_ref = %rule_ref,
                    prior_attempts = evidence_run_ids.len(),
                    "order-up-controller: lint-graduation retries exhausted for current evidence snapshot"
                );
                summary.exhausted_failed += 1;
                continue;
            };

            let latest_failed_unix = prior_runs
                .iter()
                .filter(|r| {
                    !ACTIVE_STAGES.contains(&r.stage.as_str())
                        && !matches!(r.stage.as_str(), "done" | "merged" | "closed")
                })
                .filter_map(|r| {
                    parse_run_timestamp_unix(&r.updated)
                        .or_else(|| parse_run_timestamp_unix(&r.created))
                })
                .max();
            if let Some(failed_ts) = latest_failed_unix {
                if now_unix.saturating_sub(failed_ts) < LINT_GRADUATION_FAILURE_COOLDOWN_SECS {
                    tracing::info!(
                        target = %target_id,
                        rule_ref = %rule_ref,
                        "order-up-controller: lint-graduation rule in terminal-failure cooldown"
                    );
                    summary.cooling_down_failed += 1;
                    continue;
                }
            }

            if dispatched >= cap {
                summary.skipped_cap += 1;
                continue;
            }

            let lesson_ids: Vec<&str> = cluster.examples.iter().map(|l| l.id.as_str()).collect();
            let title = format!("Graduate recurring lint check (`{rule_ref}`)");
            let instructions = cluster.instructions();
            let task_spec = serde_json::to_string(&json!({
                "inputs": {
                    "kind": LINT_GRADUATION_TASK,
                    "target_id": target_id,
                    "rule_ref": rule_ref,
                    "lesson_ids": lesson_ids,
                    "distinct_runs": cluster.distinct_runs,
                }
            }))?;
            let ids = TrackerlessIds {
                prefix: "LINT",
                run: run_uuid,
                issue: rule_id,
            };
            match self
                .enqueue_trackerless_run(
                    target_id,
                    title,
                    instructions,
                    None,
                    ids,
                    Some("upkeep".to_owned()),
                    Some(task_spec),
                    format!(
                        "Queued declarative lint graduation draft PR for `{target_id}` (`{rule_ref}` across {} runs).",
                        cluster.distinct_runs
                    ),
                )
                .await
            {
                Ok((outcome, _)) => {
                    summary.queued_runs.push(outcome.run_id);
                    dispatched += 1;
                }
                Err(err)
                    if matches!(
                        err.downcast_ref::<OrderWriteError>(),
                        Some(OrderWriteError::Domain(OrderUpError::Conflict(_)))
                    ) =>
                {
                    summary.deduped_existing += 1;
                }
                Err(err) => return Err(err),
            }
        }

        Ok(summary)
    }

    /// Evaluate a failing `post-staging-deploy` observation for `target_id` and,
    /// when opted in (`profile.post_staging_revert.enabled`), open a clean **draft**
    /// revert PR linked to the failing receipt, runtime trace diff, and screenshots.
    pub async fn handle_post_staging_failure(
        &self,
        target_id: &str,
        ctx: crate::post_staging_revert::PostStagingFailureContext,
    ) -> Result<crate::post_staging_revert::PostStagingRevertOutcome> {
        let reg = self.deps.config.load_registry();
        let profile = reg
            .targets
            .get(target_id)
            .ok_or_else(|| anyhow!("unknown target `{target_id}`"))?;
        crate::post_staging_revert::maybe_open_post_staging_draft_revert(
            &self.deps.config,
            &self.deps.db,
            &self.deps.git,
            self.deps.github.as_ref(),
            &self.deps.runner,
            self.deps.enforce_signing,
            target_id,
            profile,
            &ctx,
        )
        .await
    }

    /// Prune expired uncorroborated coder friction complaints and triage corroborated
    /// clusters for one target into either bounded draft `upkeep` runs or deduped
    /// `kitchen-proposed` owner-decision issues (OUOSS-38).
    async fn triage_coder_friction_for_target(
        &self,
        target_id: &str,
        profile: &order_up_core::config::TargetProfile,
        dreams_cfg: &order_up_core::config::TargetDreamsConfig,
    ) -> Result<crate::friction_triage::FrictionTriageSummary> {
        use crate::friction_triage::{
            classify_friction_cluster, friction_issue_source, friction_upkeep_run_uuid,
            render_owner_decision_note, render_owner_issue_description, render_owner_issue_title,
            render_upkeep_instructions, render_upkeep_title, FrictionRoute, FrictionTriageSummary,
        };

        let pruned_expired = self
            .deps
            .db
            .prune_expired_coder_friction(target_id.to_owned(), dreams_cfg.friction_retention_days)
            .await?;
        let mut summary = FrictionTriageSummary {
            target_id: target_id.to_owned(),
            pruned_expired,
            ..Default::default()
        };
        if !dreams_cfg.friction_triage {
            return Ok(summary);
        }

        let (clusters, rows) = self
            .deps
            .db
            .read_handle()
            .coder_friction_report(Some(target_id), true, 500)
            .await?;
        let corroborated: Vec<_> = clusters.into_iter().filter(|c| c.corroborated).collect();
        if corroborated.is_empty() {
            return Ok(summary);
        }

        let active_runs = self.deps.db.runs_in_stages(ACTIVE_STAGES).await?;
        let active_friction_runs: std::collections::BTreeMap<String, String> = active_runs
            .into_iter()
            .filter(|r| r.target_id == target_id)
            .filter_map(|r| {
                friction_upkeep_fingerprint(r.task_spec.as_deref()).map(|fp| (fp, r.id))
            })
            .collect();

        let cap = dreams_cfg.friction_max_per_sweep;
        let mut dispatched = 0u32;
        let mut cached_project_id: Option<Option<i64>> = None;

        for cluster in &corroborated {
            let matching_rows: Vec<&order_up_db::CoderFrictionRow> = rows
                .iter()
                .filter(|r| r.fingerprint == cluster.fingerprint)
                .collect();
            let route = match classify_friction_cluster(cluster) {
                FrictionRoute::DraftUpkeepPr if profile.uses_git_queue() => {
                    FrictionRoute::OwnerIssue {
                        reason: "target uses git-queue without draft PRs; owner review required"
                            .to_owned(),
                    }
                }
                FrictionRoute::DraftUpkeepPr => {
                    let run_uuid = friction_upkeep_run_uuid(target_id, &cluster.fingerprint);
                    let run_uuid_str = run_uuid.to_string();
                    if let Some(existing_id) = active_friction_runs.get(&cluster.fingerprint) {
                        let _ = self
                            .deps
                            .db
                            .mark_coder_friction_consolidated(
                                target_id.to_owned(),
                                cluster.fingerprint.clone(),
                                format!("run:{existing_id}"),
                            )
                            .await?;
                        summary.deduped_existing += 1;
                        continue;
                    }
                    if let Some(prior) = self.deps.db.read_handle().run_by_id(&run_uuid_str).await?
                    {
                        let prior_active_or_succeeded = ACTIVE_STAGES
                            .contains(&prior.stage.as_str())
                            || matches!(prior.stage.as_str(), "done" | "merged");
                        if !prior_active_or_succeeded {
                            FrictionRoute::OwnerIssue {
                                reason: format!(
                                    "previous automated upkeep run `{}` ended in `{}`; owner review required",
                                    prior.id, prior.stage
                                ),
                            }
                        } else {
                            let _ = self
                                .deps
                                .db
                                .mark_coder_friction_consolidated(
                                    target_id.to_owned(),
                                    cluster.fingerprint.clone(),
                                    format!("run:{}", prior.id),
                                )
                                .await?;
                            summary.deduped_existing += 1;
                            continue;
                        }
                    } else {
                        FrictionRoute::DraftUpkeepPr
                    }
                }
                other => other,
            };

            if dispatched >= cap {
                summary.skipped_cap += 1;
                continue;
            }

            match route {
                FrictionRoute::DraftUpkeepPr => {
                    let run_uuid = friction_upkeep_run_uuid(target_id, &cluster.fingerprint);
                    let run_uuid_str = run_uuid.to_string();
                    let title = render_upkeep_title(target_id, cluster);
                    let instructions =
                        render_upkeep_instructions(target_id, cluster, &matching_rows);
                    let task_spec = serde_json::to_string(&json!({
                        "inputs": {
                            "kind": FRICTION_UPKEEP_TASK,
                            "target_id": target_id,
                            "fingerprint": cluster.fingerprint,
                            "friction_kind": cluster.kind,
                            "paths": cluster.paths,
                        }
                    }))?;
                    let ids = TrackerlessIds {
                        prefix: "FRIC",
                        run: run_uuid,
                        issue: run_uuid,
                    };
                    match self
                        .enqueue_trackerless_run(
                            target_id,
                            title,
                            instructions,
                            None,
                            ids,
                            Some("upkeep".to_owned()),
                            Some(task_spec),
                            format!(
                                "Queued nightly friction upkeep draft PR for `{target_id}` (`{}` across {} runs).",
                                cluster.fingerprint, cluster.distinct_runs
                            ),
                        )
                        .await
                    {
                        Ok((outcome, _)) => {
                            let _ = self
                                .deps
                                .db
                                .mark_coder_friction_consolidated(
                                    target_id.to_owned(),
                                    cluster.fingerprint.clone(),
                                    format!("run:{}", outcome.run_id),
                                )
                                .await?;
                            summary.queued_upkeep_runs.push(outcome.run_id);
                            dispatched += 1;
                        }
                        Err(err)
                            if matches!(
                                err.downcast_ref::<OrderWriteError>(),
                                Some(OrderWriteError::Domain(OrderUpError::Conflict(_)))
                            ) =>
                        {
                            let _ = self
                                .deps
                                .db
                                .mark_coder_friction_consolidated(
                                    target_id.to_owned(),
                                    cluster.fingerprint.clone(),
                                    format!("run:{run_uuid_str}"),
                                )
                                .await?;
                            summary.deduped_existing += 1;
                        }
                        Err(err) => return Err(err),
                    }
                }
                FrictionRoute::OwnerIssue { reason } => {
                    let project_id = match cached_project_id {
                        Some(pid) => pid,
                        None => {
                            let resolved = if profile.project.trim().is_empty() {
                                None
                            } else {
                                match self.deps.tracker.projects().await {
                                    Ok(projects) => projects
                                        .into_iter()
                                        .find(|p| p.identifier == profile.project)
                                        .map(|p| p.id),
                                    Err(err) => {
                                        tracing::warn!(
                                            target = %target_id,
                                            error = %err,
                                            "order-up-controller: failed to list tracker projects during friction triage"
                                        );
                                        summary.deferred_errors += 1;
                                        continue;
                                    }
                                }
                            };
                            cached_project_id = Some(resolved);
                            resolved
                        }
                    };
                    let Some(project_id) = project_id else {
                        tracing::warn!(
                            target = %target_id,
                            project = %profile.project,
                            fingerprint = %cluster.fingerprint,
                            "order-up-controller: skipping owner friction issue because target tracker project was not found"
                        );
                        summary.deferred_errors += 1;
                        continue;
                    };

                    let source = friction_issue_source(target_id, &cluster.fingerprint);
                    let marker = format!("<!-- {source} -->");
                    let title = render_owner_issue_title(target_id, cluster);
                    let existing = match self
                        .deps
                        .tracker
                        .created_with(project_id, &source, &title, &marker)
                        .await
                    {
                        Ok(found) => found,
                        Err(err) => {
                            tracing::warn!(
                                target = %target_id,
                                fingerprint = %cluster.fingerprint,
                                error = %err,
                                "order-up-controller: tracker dedup lookup failed for friction cluster; deferring"
                            );
                            summary.deferred_errors += 1;
                            continue;
                        }
                    };
                    let owner = self.deps.config.owner.trim();
                    if let Some(found) = existing.first() {
                        // Lific increments `seq` on both adding and clearing a wait (see
                        // `controller::discovery::resume_decision`). Only recover a missing
                        // initial owner decision wait while `seq <= 1` on backlog so an
                        // owner-cleared wait (`seq >= 2`) is never reopened.
                        if !owner.is_empty()
                            && found.status == "backlog"
                            && found.waits.is_empty()
                            && found.seq.is_none_or(|s| s <= 1)
                        {
                            let note = render_owner_decision_note(target_id, cluster, &reason);
                            if let Err(err) = self
                                .deps
                                .tracker
                                .add_user_wait(found.id, owner, &note)
                                .await
                            {
                                tracing::warn!(
                                    target = %target_id,
                                    issue = %found.identifier,
                                    error = %err,
                                    "order-up-controller: retry of owner decision wait failed; keeping cluster unconsolidated"
                                );
                                summary.deferred_errors += 1;
                                continue;
                            }
                        }
                        let _ = self
                            .deps
                            .db
                            .mark_coder_friction_consolidated(
                                target_id.to_owned(),
                                cluster.fingerprint.clone(),
                                format!("issue:{}", found.identifier),
                            )
                            .await?;
                        summary.deduped_existing += 1;
                        continue;
                    }
                    let description = render_owner_issue_description(
                        target_id,
                        cluster,
                        &matching_rows,
                        &reason,
                        &source,
                    );
                    let issue = match self
                        .deps
                        .tracker
                        .create_issue(&CreateIssueRequest {
                            project_id,
                            title,
                            description,
                            source,
                            labels: vec!["kitchen-proposed".to_owned()],
                        })
                        .await
                    {
                        Ok(created) => created,
                        Err(err) => {
                            tracing::warn!(
                                target = %target_id,
                                fingerprint = %cluster.fingerprint,
                                error = %err,
                                "order-up-controller: failed to create owner friction issue; deferring"
                            );
                            summary.deferred_errors += 1;
                            continue;
                        }
                    };
                    if !owner.is_empty() {
                        let note = render_owner_decision_note(target_id, cluster, &reason);
                        if let Err(err) = self
                            .deps
                            .tracker
                            .add_user_wait(issue.id, owner, &note)
                            .await
                        {
                            tracing::warn!(
                                target = %target_id,
                                issue = %issue.identifier,
                                error = %err,
                                "order-up-controller: failed to attach owner decision wait; leaving cluster unconsolidated for retry"
                            );
                            summary.deferred_errors += 1;
                            dispatched += 1;
                            continue;
                        }
                    }
                    let _ = self
                        .deps
                        .db
                        .mark_coder_friction_consolidated(
                            target_id.to_owned(),
                            cluster.fingerprint.clone(),
                            format!("issue:{}", issue.identifier),
                        )
                        .await?;
                    summary.filed_owner_issues.push(issue.identifier);
                    dispatched += 1;
                }
            }
        }

        if summary.pruned_expired > 0
            || !summary.queued_upkeep_runs.is_empty()
            || !summary.filed_owner_issues.is_empty()
            || summary.deferred_errors > 0
        {
            tracing::info!(
                target = %target_id,
                pruned_expired = summary.pruned_expired,
                queued_upkeep = summary.queued_upkeep_runs.len(),
                filed_issues = summary.filed_owner_issues.len(),
                deduped = summary.deduped_existing,
                skipped_cap = summary.skipped_cap,
                deferred_errors = summary.deferred_errors,
                "order-up-controller: completed nightly coder friction triage for target"
            );
        }
        Ok(summary)
    }

    /// Await all currently spawned background land-queue tasks cleanly (used by deterministic tests).
    #[doc(hidden)]
    pub async fn drain_land_queue_tasks(&self) {
        let (
            land_tasks,
            land_reconcile_task,
            paseo_watch_task,
            worktree_hygiene_task,
            nightly_cancel,
            nightly_task,
        ) = {
            let mut st = self.lock_tick_state();
            (
                std::mem::take(&mut st.land_queue_tasks),
                st.land_dequeued_reconcile_task.take(),
                st.paseo_watch_task.take(),
                st.worktree_hygiene_task.take(),
                st.nightly_sweep_cancel.take(),
                st.nightly_sweep_task.take(),
            )
        };
        if let Some(tok) = nightly_cancel {
            tok.cancel();
        }
        for (_repo, task) in land_tasks {
            let _ = task.handle.await;
        }
        if let Some(handle) = land_reconcile_task {
            let restored = handle.await.unwrap_or_default();
            self.lock_tick_state().land_dequeued_reconcile_throttle = Some(restored);
        }
        if let Some(handle) = paseo_watch_task {
            handle.abort();
            let _ = handle.await;
        }
        if let Some((sweep_cancel, handle)) = worktree_hygiene_task {
            sweep_cancel.cancel();
            let _ = handle.await;
        }
        self.worktree_hygiene.drain_post_merge().await;
        if let Some(handle) = nightly_task {
            let _ = handle.await;
        }
    }

    /// Await all currently spawned background worktree hygiene tasks cleanly without aborting
    /// (used by deterministic tests).
    #[doc(hidden)]
    pub async fn drain_worktree_hygiene_tasks(&self) {
        let sweep_task = self.lock_tick_state().worktree_hygiene_task.take();
        if let Some((_sweep_cancel, handle)) = sweep_task {
            let _ = handle.await;
        }
        self.worktree_hygiene.drain_post_merge().await;
    }

    /// Access the shared worktree hygiene runtime (used by deterministic tests).
    #[doc(hidden)]
    pub fn worktree_hygiene_runtime(&self) -> &Arc<WorktreeHygieneRuntime> {
        &self.worktree_hygiene
    }

    /// Explicitly execute one worktree hygiene sweep (`gc_trash` + safe `prune_worktrees`)
    /// across enrolled local checkouts.
    pub async fn run_worktree_hygiene_sweep(
        &self,
        trigger: WorktreeSweepTrigger,
        cancel: CancellationToken,
    ) -> Result<WorktreeSweepReport> {
        let cfg_for_reg = self.deps.config.clone();
        let reg = tokio::task::spawn_blocking(move || cfg_for_reg.load_registry())
            .await
            .map_err(|err| anyhow!("load registry task panicked: {err}"))?;
        let (report, updated) = run_hygiene_sweep(
            &self.deps.config,
            &reg,
            &self.deps.db,
            &self.worktree_hygiene,
            trigger,
            cancel,
        )
        .await?;
        if let Some(state) = updated {
            let mut st = self.lock_tick_state();
            st.next_worktree_hygiene_unix = Some(state.next_sweep_unix);
            if let Some(last_dp) = state.last_disk_pressure_sweep_unix {
                st.last_disk_pressure_spawn_unix = Some(
                    st.last_disk_pressure_spawn_unix
                        .map_or(last_dp, |cur| cur.max(last_dp)),
                );
            }
        }
        Ok(report)
    }

    /// Await all currently spawned standalone `pr_verify` tasks cleanly (used by deterministic tests).
    #[doc(hidden)]
    pub async fn drain_pr_verify_tasks(&self) {
        let (tasks, cancelled) = {
            let mut st = self.lock_tick_state();
            (
                std::mem::take(&mut st.pr_verify_tasks),
                std::mem::take(&mut st.cancelled_pr_verify_handles),
            )
        };
        for (_key, task) in tasks {
            let _ = task.handle.await;
        }
        for handle in cancelled {
            let _ = handle.await;
        }
    }

    /// Snapshot currently active `order-up-pr verify` background jobs for API inspection.
    pub async fn active_pr_verify_jobs(&self, repo_filter: Option<&str>) -> Vec<Value> {
        let mut st = self.lock_tick_state();
        st.pr_verify_tasks.retain(|_, t| !t.handle.is_finished());
        let repo_f = repo_filter.map(str::trim).filter(|s| !s.is_empty());
        st.pr_verify_tasks
            .values()
            .filter(|t| repo_f.is_none_or(|r| t.repository.eq_ignore_ascii_case(r)))
            .map(|t| {
                json!({
                    "job_id": t.job_id,
                    "target_id": t.target_id,
                    "repository": t.repository,
                    "pr_number": t.pr_number,
                    "branch": t.branch,
                    "head": t.head,
                    "log_path": t.log_path,
                    "result_path": verification_report::path(&self.deps.config.state, &t.job_id),
                    "started_at": t.started_at,
                    "status": "running",
                })
            })
            .collect()
    }

    /// Apply the configured weekday schedule, including opt-in discovery after a new report.
    pub async fn run_scheduled_triage(&self, now: OffsetDateTime, inline_steps: bool) {
        if let Ok(sched_val) = self.deps.db.setting_value("schedule").await {
            let sched: TriageSchedule = sched_val
                .and_then(|v| serde_json::from_value(v).ok())
                .unwrap_or_default();
            let mut health_msg = self.health().await.message;
            health_msg.push_str(&self.lock_tick_state().pairing_table);
            if let Ok(Some((day, discovery))) = triage_with_discovery(
                self.deps.tracker.as_ref(),
                &sched,
                &self.deps.config.report_project,
                &self.deps.config.owner,
                &health_msg,
                self.deps.config.monitoring_file.as_deref(),
                now,
            )
            .await
            {
                if let Err(err) = crate::retry_idempotent_write(|| {
                    let day_copy = day.clone();
                    self.deps
                        .db
                        .update_setting_atomic("schedule".to_owned(), move |current| {
                            let mut updated: TriageSchedule = current
                                .and_then(|v| serde_json::from_value(v).ok())
                                .unwrap_or_default();
                            updated.last = Some(day_copy);
                            let val = serde_json::to_value(updated).map_err(|e| {
                                order_up_core::OrderUpError::InvalidData(e.to_string())
                            })?;
                            Ok((val, ()))
                        })
                })
                .await
                {
                    tracing::warn!(
                        error = %err,
                        "order-up-controller: failed to persist daily triage schedule stamp"
                    );
                }
                self.schedule_discovery(discovery, inline_steps).await;
            }
        }
    }

    /// Execute one deterministic controller tick.
    ///
    /// When `inline_steps == true` (used in deterministic integration tests),
    /// dispatched pipeline steps execute inline and finish before `run_tick` returns;
    /// when `false` (production loop), steps are spawned onto [`StepSupervisor`].
    pub async fn run_tick(
        &self,
        cancel: CancellationToken,
        inline_steps: bool,
    ) -> Result<TickReport> {
        let now = self.deps.db.now();
        let now_unix = now.unix_timestamp() as f64;
        let mono = Instant::now();
        let mut report = TickReport::default();

        // 1. Reap completed workers, checkpoint any expiring coding sessions,
        // and settle owner cancellations / expired coders.
        let owned = {
            let mut st = self.lock_tick_state();
            st.supervisor.reap();
            st.pr_verify_tasks.retain(|_, t| !t.handle.is_finished());
            st.cancelled_pr_verify_handles.retain(|h| !h.is_finished());
            st.supervisor.owned_run_ids()
        };
        self.capture_expiring_coder_checkpoints(&owned, now_unix)
            .await;
        let _ = self.deps.db.settle_stops(owned).await?;

        // 2. Heartbeat.
        self.deps.db.record_heartbeat(now_unix).await?;

        // The controller polls its own dedicated authenticated gateway.
        // No import, viewer RPC or reconnect may promote history to delivery.
        if !cancel.is_cancelled() {
            let _ = self
                .buzz_intake()
                .receive_one(self.deps.runner.as_ref())
                .await;
        }

        // 3. Reconcile pending coder cleanups.
        // Run inline in deterministic tests; in production run as a single-flight
        // background task so slow Paseo queries never stall heartbeats or board refreshes.
        if inline_steps {
            self.reconcile_pending_coders(&cancel).await;
        } else {
            let mut st = self.lock_tick_state();
            if st
                .pending_coder_cleanup_task
                .as_ref()
                .is_some_and(|(_, h)| h.is_finished())
            {
                st.pending_coder_cleanup_task = None;
            }
            if !self.is_shutting_down()
                && st.pending_coder_cleanup_task.is_none()
                && st
                    .next_pending_coder_cleanup
                    .is_none_or(|next| mono >= next)
            {
                st.next_pending_coder_cleanup = Some(mono + Duration::from_secs(15));
                let cleanup_cancel = cancel.child_token();
                let task_cancel = cleanup_cancel.clone();
                let ctrl = self.clone();
                let handle = tokio::spawn(async move {
                    ctrl.reconcile_pending_coders(&task_cancel).await;
                });
                st.pending_coder_cleanup_task = Some((cleanup_cancel, handle));
            }
        }

        // 4. Rollout receipts (every 60s, or always on first tick).
        let should_collect_rollouts = {
            let mut st = self.lock_tick_state();
            let due = st.next_rollout_read.is_none_or(|t| mono >= t);
            if due {
                st.next_rollout_read = Some(mono + Duration::from_secs(60));
            }
            due
        };
        if should_collect_rollouts {
            self.reconcile_verifier().await;
            if let Some(ref path) = self.deps.config.deployment_sources_file {
                let reg = self.deps.config.load_registry();
                if let Ok(sources) = load_sources(path, &reg) {
                    report.rollouts_collected = collect_rollouts(
                        &self.deps.db,
                        &sources,
                        now_unix,
                        self.deps.rollout_owner_uid,
                    )
                    .await;
                    let _ = resolve_rollout_commits(
                        &self.deps.db,
                        self.deps.runner.as_ref(),
                        &sources,
                        now_unix,
                    )
                    .await;
                }
            }
        }

        // 5. Prometheus textfile metrics export (every 30s).
        let should_write_metrics = {
            let mut st = self.lock_tick_state();
            let due = st.next_metrics.is_none_or(|t| mono >= t);
            if due {
                st.next_metrics = Some(mono + Duration::from_secs(30));
            }
            due
        };
        if should_write_metrics {
            let path = self
                .deps
                .config
                .metrics_path
                .clone()
                .unwrap_or_else(|| PathBuf::from(DEFAULT_METRICS_PATH));
            let settings = self
                .deps
                .config
                .load_agent_policy()
                .pairing
                .clone()
                .unwrap_or_default();
            if let Err(err) = self
                .deps
                .db
                .reconcile_review_escapes(settings.followup_days)
                .await
            {
                tracing::warn!(%err, "review signal reconciliation failed");
            }
            match render_monitoring_snapshot(
                &self.deps.db.read_handle(),
                now_unix,
                settings.minimum_runs,
            )
            .await
            {
                Ok((text, table)) => {
                    self.lock_tick_state().pairing_table = table;
                    if let Err(err) = write_atomic(&path, &text) {
                        tracing::warn!(
                            path = %path.display(),
                            error = %err,
                            "order-up-controller: failed to write metrics textfile"
                        );
                    }
                }
                Err(err) => {
                    tracing::warn!(
                        error = %err,
                        "order-up-controller: failed to render metrics snapshot"
                    );
                }
            }
        }

        // 5b. Remote Kubernetes cluster metrics persistence (every 30s).
        if let Some(ref cap) = self.deps.cluster_capacity {
            let should_poll_cluster = {
                let mut st = self.lock_tick_state();
                let due = st.next_cluster_metrics.is_none_or(|t| mono >= t);
                if due {
                    st.next_cluster_metrics = Some(mono + Duration::from_secs(30));
                }
                due
            };
            if should_poll_cluster && !cancel.is_cancelled() {
                match tokio::time::timeout(Duration::from_secs(10), cap.snapshot()).await {
                    Ok(Ok(snap)) => {
                        crate::cluster_metrics::record_snapshot(&self.deps.db, &snap).await;
                    }
                    Ok(Err(error)) => {
                        tracing::warn!(
                            %error,
                            "order-up-controller: periodic cluster snapshot failed"
                        );
                    }
                    Err(_) => {
                        tracing::warn!("order-up-controller: periodic cluster snapshot timed out");
                    }
                }
            }
        }

        // 6. Flush outbox comments to Lific (durable WAL-marked).
        match flush_outbox(&self.deps.db, self.deps.tracker.as_ref(), 8).await {
            Ok(n) => report.outbox_flushed = n,
            Err(err) => {
                tracing::warn!(error = %err, "order-up-controller: outbox flush failed");
            }
        }

        // 6b. Reconcile any persisted pending PR branch updates via read-only GitHub inspection
        // (covers pr_open and stopped draft runs across ticks and restarts).
        if let Err(err) = self.reconcile_pending_branch_updates().await {
            tracing::warn!(
                error = %err,
                "order-up-controller: pending PR branch update reconciliation failed"
            );
        }

        // 7. Open PR watch & abandoned-publication watch.
        let should_watch_prs = {
            let mut st = self.lock_tick_state();
            let due = st.next_pr_watch.is_none_or(|t| mono >= t);
            if due {
                st.next_pr_watch = Some(mono + Duration::from_secs(300));
            }
            due
        };
        if should_watch_prs {
            let reg = self.deps.config.load_registry();
            let (watch_outcome, global_taint_active) = match watch_open_prs_with_locks(
                &self.deps.db,
                self.deps.github.as_ref(),
                self.deps.tracker.as_ref(),
                &reg,
                &self.deps.config.owner,
                now,
                Some(&self.draft_edit_locks),
            )
            .await
            {
                Ok(watch_out) => {
                    let global_taint_active = {
                        let mut st = self.lock_tick_state();
                        if watch_out.observations_fully_refreshed {
                            st.pr_watch_observations_tainted = false;
                        } else if st.pr_watch_observations_tainted || watch_out.durable_taint_active
                        {
                            // Retain in-memory taint and retry promptly when an earlier
                            // observation failure has not yet been genuinely refreshed.
                            st.next_pr_watch = None;
                        }
                        st.pr_watch_observations_tainted
                    };
                    (watch_out, global_taint_active)
                }
                Err(watch_err) => {
                    let global_taint_active = {
                        let mut st = self.lock_tick_state();
                        if watch_err.needs_in_memory_global_taint {
                            st.pr_watch_observations_tainted = true;
                        }
                        st.next_pr_watch = None;
                        st.pr_watch_observations_tainted
                    };
                    tracing::warn!(
                        error = %watch_err.err,
                        needs_in_memory_global_taint = watch_err.needs_in_memory_global_taint,
                        "order-up-controller: open PR watch failed"
                    );
                    (watch_err.outcome, global_taint_active)
                }
            };
            report.prs_settled = watch_outcome.settled;
            if !global_taint_active
                && !watch_outcome.owner_changes.is_empty()
                && Self::direct_queue_allowed()
            {
                match crate::pr_advance::advance_owner_changes(
                    &self.deps.db,
                    self.deps.github.as_ref(),
                    &reg,
                    &watch_outcome.owner_changes,
                    now,
                )
                .await
                {
                    Ok(queued) => report.auto_revisions_queued = queued,
                    Err(err) => {
                        tracing::warn!(
                            error = %err,
                            "order-up-controller: open PR auto-revise pass failed"
                        );
                    }
                }
            }
        }

        let should_watch_pub = {
            let mut st = self.lock_tick_state();
            let due = st.next_pub_watch.is_none_or(|t| mono >= t);
            if due {
                st.next_pub_watch = Some(mono + Duration::from_secs(60));
            }
            due
        };
        if should_watch_pub {
            if let Err(err) =
                watch_abandoned_publication(&self.deps.db, self.deps.github.as_ref(), now_unix)
                    .await
            {
                tracing::warn!(
                    error = %err,
                    "order-up-controller: abandoned publication watch failed"
                );
            }
        }

        // 8. Refresh stored workstreams board & announce newly-entering Needs You items.
        let should_refresh_board = {
            let mut st = self.lock_tick_state();
            let board_mono = Instant::now();
            let due = st.next_board_refresh.is_none_or(|t| board_mono >= t);
            if due {
                st.next_board_refresh = Some(board_mono + Duration::from_secs(60));
            }
            due
        };
        if should_refresh_board {
            let board_now = self.deps.db.now();
            if let Err(err) = self.refresh_workstreams_board(board_now).await {
                tracing::warn!(
                    error = %err,
                    "order-up-controller: workstreams board refresh failed"
                );
            }
        }

        // 9. Offer tick & station tick.
        let (offer_cursor, station_cursor) = {
            let st = self.lock_tick_state();
            (st.offer_cursor.clone(), st.station_cursor.clone())
        };
        match self.deps.db.run_offer_tick(offer_cursor, 25).await {
            Ok(off) => {
                report.offers_created = off.offers_created;
                self.lock_tick_state().offer_cursor = off.next_cursor;
            }
            Err(err) => {
                tracing::warn!(error = %err, "order-up-controller: offer tick failed");
            }
        }
        match self
            .deps
            .db
            .run_station_tick(
                station_cursor,
                25,
                self.deps.config.live_environments.clone(),
            )
            .await
        {
            Ok(st_out) => {
                report.stations_visited = st_out.visited;
                self.lock_tick_state().station_cursor = st_out.next_cursor;
            }
            Err(err) => {
                tracing::warn!(error = %err, "order-up-controller: station tick failed");
            }
        }

        // 10. Weekday daily triage report (best effort).
        self.run_scheduled_triage(now, inline_steps).await;

        self.dispatch_git_queue(cancel.clone(), inline_steps).await;

        // 10b. Per-repository Land Queue:
        // - `inline_steps == true`: process all due repositories inline, concurrently.
        // - `inline_steps == false`: track in-flight handles per canonical lowercase repository,
        //   skip repos already running (per-repository serialization), and schedule every
        //   idle due repository on every tick without waiting for other repos to finish.
        if inline_steps {
            let hold_enabled = self
                .deps
                .db
                .setting_value("execution_hold")
                .await
                .ok()
                .flatten()
                .and_then(|v| v.get("enabled").and_then(Value::as_bool))
                .unwrap_or(false);
            if !hold_enabled && self.verifier_ready().await {
                self.reclaim_finished_land_reconcile_throttle().await;
                struct ThrottleReturnGuard<'a> {
                    controller: &'a Controller,
                    throttle: Option<DequeuedReconcileThrottle>,
                }
                impl Drop for ThrottleReturnGuard<'_> {
                    fn drop(&mut self) {
                        if let Some(throttle) = self.throttle.take() {
                            self.controller
                                .lock_tick_state()
                                .land_dequeued_reconcile_throttle = Some(throttle);
                        }
                    }
                }
                // Treat an empty throttle slot as in-use (owned by another inline
                // or background reconciliation) and skip duplicate reconciliation.
                let inline_throttle = {
                    let mut st = self.lock_tick_state();
                    if st.land_dequeued_reconcile_task.is_some() {
                        None
                    } else {
                        st.land_dequeued_reconcile_throttle.take()
                    }
                };
                let mut throttle_guard = ThrottleReturnGuard {
                    controller: self,
                    throttle: inline_throttle,
                };
                let reg = self.deps.config.load_registry();
                let land_deps = self.land_queue_deps();
                match process_land_queue_tick_with_throttle(
                    &land_deps,
                    &reg,
                    cancel.clone(),
                    throttle_guard.throttle.as_mut(),
                )
                .await
                {
                    Ok(land_out) => {
                        report.land_merged = land_out.merged;
                        report.land_dequeued = land_out.dequeued;
                    }
                    Err(err) => {
                        tracing::warn!(error = %err, "order-up-controller: land queue tick failed");
                    }
                }
            }
        } else {
            self.reclaim_finished_land_reconcile_throttle().await;
            let (in_flight, reconcile_due) = {
                let mut st = self.lock_tick_state();
                st.land_queue_tasks.retain(|_, t| !t.handle.is_finished());
                let mut filter = InFlightLandFilter::default();
                for (repo, task) in &st.land_queue_tasks {
                    filter.repos.insert(repo.clone());
                    filter.targets.extend(task.target_ids.iter().cloned());
                    filter.entries.extend(task.entry_ids.iter().copied());
                }
                let rec_due = st.land_dequeued_reconcile_task.is_none()
                    && st.land_dequeued_reconcile_throttle.is_some()
                    && st.next_land_queue.is_none_or(|t| mono >= t);
                if rec_due {
                    st.next_land_queue = Some(mono + Duration::from_secs(15));
                }
                (filter, rec_due)
            };
            let reg = self.deps.config.load_registry();
            let land_deps = self.land_queue_deps();
            let planned_work =
                match plan_idle_repository_land_work(&land_deps, &reg, &in_flight).await {
                    Ok(items) => items,
                    Err(err) => {
                        tracing::warn!(
                            error = %err,
                            "order-up-controller: land queue planning failed"
                        );
                        Vec::new()
                    }
                };
            let mut due_work = {
                let mut guard = self.lock_tick_state();
                let st = &mut *guard;
                if !st.next_land_queue_by_repo.is_empty()
                    || !st.last_land_queue_dispatched.is_empty()
                {
                    let active_tasks = &st.land_queue_tasks;
                    st.next_land_queue_by_repo.retain(|repo_key, _| {
                        active_tasks.contains_key(repo_key)
                            || reg
                                .targets
                                .values()
                                .any(|p| p.repository.eq_ignore_ascii_case(repo_key))
                    });
                    st.last_land_queue_dispatched.retain(|repo_key, _| {
                        active_tasks.contains_key(repo_key)
                            || reg
                                .targets
                                .values()
                                .any(|p| p.repository.eq_ignore_ascii_case(repo_key))
                    });
                }
                if planned_work.is_empty() {
                    Vec::new()
                } else {
                    planned_work
                        .into_iter()
                        .filter(|w| {
                            st.next_land_queue_by_repo
                                .get(&w.repo_key)
                                .is_none_or(|t| mono >= *t)
                        })
                        .collect()
                }
            };
            if !due_work.is_empty() || reconcile_due {
                let hold_enabled = self
                    .deps
                    .db
                    .setting_value("execution_hold")
                    .await
                    .ok()
                    .flatten()
                    .and_then(|v| v.get("enabled").and_then(Value::as_bool))
                    .unwrap_or(false);
                if !hold_enabled {
                    if reconcile_due {
                        self.reclaim_finished_land_reconcile_throttle().await;
                        let mut st = self.lock_tick_state();
                        if st.land_dequeued_reconcile_task.is_none() {
                            if let Some(mut throttle) = st.land_dequeued_reconcile_throttle.take() {
                                let deps_c = land_deps.clone();
                                let reg_c = Arc::clone(&reg);
                                let rec_cancel = cancel.clone();
                                let handle = tokio::spawn(async move {
                                    let _ = reconcile_dequeued_entries_with_throttle(
                                        &deps_c,
                                        &reg_c,
                                        rec_cancel,
                                        &mut throttle,
                                    )
                                    .await;
                                    throttle
                                });
                                st.land_dequeued_reconcile_task = Some(handle);
                            }
                        }
                    }
                    if !due_work.is_empty() && self.verifier_ready().await {
                        let mut st = self.lock_tick_state();
                        order_repositories_fairly(&mut due_work, &st.last_land_queue_dispatched);
                        st.land_queue_tasks.retain(|_, t| !t.handle.is_finished());
                        for work in due_work {
                            let overlaps_in_flight =
                                st.land_queue_tasks.contains_key(&work.repo_key)
                                    || st.land_queue_tasks.values().any(|t| {
                                        !t.target_ids.is_disjoint(&work.target_ids)
                                            || !t.entry_ids.is_disjoint(&work.entry_ids)
                                    });
                            if overlaps_in_flight {
                                continue;
                            }
                            let due = st
                                .next_land_queue_by_repo
                                .get(&work.repo_key)
                                .is_none_or(|t| mono >= *t);
                            if !due {
                                continue;
                            }
                            st.next_land_queue_by_repo
                                .insert(work.repo_key.clone(), mono + Duration::from_secs(15));
                            st.land_queue_dispatch_seq =
                                st.land_queue_dispatch_seq.saturating_add(1);
                            let seq = st.land_queue_dispatch_seq;
                            st.last_land_queue_dispatched
                                .insert(work.repo_key.clone(), seq);
                            let repo_key = work.repo_key.clone();
                            let target_ids = work.target_ids.clone();
                            let entry_ids = work.entry_ids.clone();
                            let deps_c = land_deps.clone();
                            let reg_c = Arc::clone(&reg);
                            let land_cancel = cancel.clone();
                            let handle = tokio::spawn(async move {
                                let _ =
                                    run_repository_land_work(&deps_c, &reg_c, work, land_cancel)
                                        .await;
                            });
                            st.land_queue_tasks.insert(
                                repo_key,
                                InFlightLandTask {
                                    target_ids,
                                    entry_ids,
                                    handle,
                                },
                            );
                        }
                    }
                }
            }
        }

        // 10c. Optional AI Builder Watcher (disabled by default; cheap 5m tripwire + periodic AI review).
        let watcher_state = self.load_builder_watcher_state().await;
        if watcher_state.config.enabled {
            let should_check_watcher = if inline_steps {
                true
            } else {
                let mut st = self.lock_tick_state();
                if st
                    .builder_watcher_task
                    .as_ref()
                    .is_some_and(|h| h.is_finished())
                {
                    st.builder_watcher_task = None;
                }
                if st.builder_watcher_task.is_some() {
                    false
                } else {
                    let due = st.next_builder_watcher.is_none_or(|t| mono >= t);
                    if due {
                        st.next_builder_watcher = Some(
                            mono + Duration::from_secs(
                                watcher_state.config.tripwire_interval_secs.max(60),
                            ),
                        );
                    }
                    due
                }
            };
            if should_check_watcher {
                if inline_steps {
                    if let Err(err) = self.run_builder_watcher_pass_inner(false, false).await {
                        tracing::warn!(error = %err, "order-up-controller: builder watcher tick failed");
                    }
                } else {
                    let ctrl = self.clone();
                    let handle = tokio::spawn(async move {
                        if let Err(err) = ctrl.run_builder_watcher_pass(false).await {
                            tracing::warn!(error = %err, "order-up-controller: builder watcher task failed");
                        }
                    });
                    self.lock_tick_state().builder_watcher_task = Some(handle);
                }
            }
        }

        // 10c-2. Workstream Expediter (default-on shadow mode: classifies ThreadDriveState,
        // records deduplicated shadow proposals, and maintains the auto-rotating Paseo
        // "Order Up Expediter" thread only when new proposals fire or rotation is due).
        let expediter_cfg = crate::expediter::effective_expediter_config(&self.deps.config);
        if expediter_cfg.mode != order_up_core::expediter::ExpediterMode::Off {
            let should_sweep_expediter = if inline_steps {
                true
            } else {
                let mut st = self.lock_tick_state();
                let due = st.next_expediter_sweep.is_none_or(|t| mono >= t);
                if due {
                    st.next_expediter_sweep =
                        Some(mono + Duration::from_secs(expediter_cfg.sweep_interval_secs.max(60)));
                }
                due
            };
            let pr_watch_tainted = self.lock_tick_state().pr_watch_observations_tainted;
            if pr_watch_tainted {
                tracing::warn!(
                    "order-up-controller: suppressing expediter sweep fail-closed while PR observations are tainted after failed watch_open_prs"
                );
            } else if should_sweep_expediter {
                match crate::expediter::run_expediter_sweep(
                    &self.deps.db,
                    self.deps.paseo.as_ref(),
                    self.deps.github.as_ref(),
                    self,
                    now,
                )
                .await
                {
                    Ok(exp_out) => {
                        report.expediter_proposals_recorded = exp_out.proposals_recorded;
                        report.expediter_actions_executed = exp_out.actions_executed;
                        report.expediter_actions_deferred = exp_out.actions_deferred;
                        report.expediter_actions_failed = exp_out.actions_failed;
                    }
                    Err(err) => {
                        tracing::warn!(
                            error = %err,
                            "order-up-controller: workstream expediter sweep failed"
                        );
                    }
                }
            }
        }

        // 10d. Periodic Paseo SDK release watch (every 6h with persisted backoff;
        // single-flight background task; skipped in inline tests and trackerless setups).
        if !inline_steps
            && self
                .deps
                .config
                .lific_url
                .as_deref()
                .is_some_and(|u| !u.trim().is_empty())
        {
            let now_secs = now.unix_timestamp();
            let maybe_due = {
                let mut st = self.lock_tick_state();
                if st
                    .paseo_watch_task
                    .as_ref()
                    .is_some_and(|h| h.is_finished())
                {
                    st.paseo_watch_task = None;
                }
                st.paseo_watch_task.is_none()
                    && st.next_paseo_watch_unix.is_none_or(|t| now_secs >= t)
            };
            if maybe_due {
                let state = load_paseo_watch_state(&self.deps.db).await;
                let mut st = self.lock_tick_state();
                if st
                    .paseo_watch_task
                    .as_ref()
                    .is_some_and(|h| h.is_finished())
                {
                    st.paseo_watch_task = None;
                }
                if state.is_due(now_secs) {
                    if st.paseo_watch_task.is_none() {
                        // In-memory floor until the background task persists its outcome.
                        st.next_paseo_watch_unix =
                            Some(now_secs.saturating_add(PASEO_WATCH_BACKOFF_SECS[0]));
                        let ctrl = self.clone();
                        let handle = tokio::spawn(async move {
                            ctrl.run_paseo_watch_pass().await;
                        });
                        st.paseo_watch_task = Some(handle);
                    }
                } else {
                    st.next_paseo_watch_unix = Some(state.next_run_unix);
                }
            }
        }

        // 10e. Periodic worktree hygiene sweep (expired trash GC + safe worktree prune;
        // single-flight background task on a persisted 6h schedule or disk-pressure trigger;
        // never runs when `inline_steps == true` unless explicitly invoked).
        if !inline_steps
            && self.deps.config.worktree_hygiene.enabled
            && self.deps.config.worktree_hygiene.periodic_sweep
        {
            let now_secs = now.unix_timestamp();
            let cooldown_secs = DEFAULT_DISK_PRESSURE_COOLDOWN_SECS as i64;
            let interval_secs = self.deps.config.worktree_hygiene.effective_interval_secs() as i64;
            let (periodic_maybe_due, check_disk_now) = {
                let mut st = self.lock_tick_state();
                if st
                    .worktree_hygiene_task
                    .as_ref()
                    .is_some_and(|(_, h)| h.is_finished())
                {
                    st.worktree_hygiene_task = None;
                }
                if self.is_shutting_down() || st.worktree_hygiene_task.is_some() {
                    (false, false)
                } else {
                    let periodic = st.next_worktree_hygiene_unix.is_none_or(|t| {
                        now_secs >= t || t > now_secs.saturating_add(interval_secs)
                    });
                    let dp_cooldown_ok = st
                        .last_disk_pressure_spawn_unix
                        .is_none_or(|prev| now_secs.saturating_sub(prev) >= cooldown_secs);
                    let disk_due = self.deps.config.worktree_hygiene.sweep_on_disk_pressure
                        && self.deps.config.min_free_disk_bytes > 0
                        && dp_cooldown_ok
                        && st.next_worktree_disk_check.is_none_or(|t| mono >= t);
                    if disk_due {
                        st.next_worktree_disk_check =
                            Some(mono + Duration::from_secs(DISK_CHECK_INTERVAL_SECS));
                    }
                    (periodic, disk_due)
                }
            };
            let disk_pressure = if check_disk_now {
                is_disk_pressure(
                    &self.deps.config.state,
                    self.deps.config.min_free_disk_bytes,
                )
            } else {
                false
            };
            if periodic_maybe_due || disk_pressure {
                let state = load_worktree_hygiene_state(&self.deps.db).await;
                let mut st = self.lock_tick_state();
                if st
                    .worktree_hygiene_task
                    .as_ref()
                    .is_some_and(|(_, h)| h.is_finished())
                {
                    st.worktree_hygiene_task = None;
                }
                if !self.is_shutting_down() {
                    if let Some(trigger) = state.due_trigger(
                        now_secs,
                        &self.deps.config.worktree_hygiene,
                        disk_pressure,
                    ) {
                        let in_memory_blocked = match trigger {
                            WorktreeSweepTrigger::DiskPressure => st
                                .last_disk_pressure_spawn_unix
                                .is_some_and(|prev| now_secs.saturating_sub(prev) < cooldown_secs),
                            WorktreeSweepTrigger::Periodic => {
                                st.next_worktree_hygiene_unix.is_some_and(|next| {
                                    next > now_secs
                                        && next <= now_secs.saturating_add(interval_secs)
                                })
                            }
                            WorktreeSweepTrigger::Manual => false,
                        };
                        if st.worktree_hygiene_task.is_none() && !in_memory_blocked {
                            // In-memory floors until the background sweep persists its outcome.
                            st.next_worktree_hygiene_unix =
                                Some(now_secs.saturating_add(WORKTREE_HYGIENE_BACKOFF_SECS[0]));
                            st.last_disk_pressure_spawn_unix = Some(now_secs);
                            let ctrl = self.clone();
                            let sweep_cancel = cancel.child_token();
                            let sweep_cancel_task = sweep_cancel.clone();
                            let handle = tokio::spawn(async move {
                                ctrl.run_worktree_hygiene_pass(trigger, sweep_cancel_task)
                                    .await;
                            });
                            st.worktree_hygiene_task = Some((sweep_cancel, handle));
                        }
                    } else if periodic_maybe_due {
                        st.next_worktree_hygiene_unix = Some(state.next_sweep_unix);
                    }
                }
            }
        }

        // 10f. Fleet-wide scheduled nightly sweep (default 24h cadence per enrolled target;
        // single-flight background task with cooperative cancel/drain; skipped in inline tests,
        // when disabled via `nightly_interval_secs == 0`, or while execution hold / builder slot
        // / verifier readiness gates are closed).
        if !inline_steps && self.deps.config.nightly_interval_secs > 0 {
            let now_secs = now.unix_timestamp();
            let interval_secs = self.deps.config.nightly_interval_secs.min(i64::MAX as u64) as i64;
            let maybe_due = {
                let mut st = self.lock_tick_state();
                if st
                    .nightly_sweep_task
                    .as_ref()
                    .is_some_and(|h| h.is_finished())
                {
                    st.nightly_sweep_task = None;
                    st.nightly_sweep_cancel = None;
                }
                !self.is_shutting_down()
                    && st.nightly_sweep_task.is_none()
                    && st.next_nightly_check_unix.is_none_or(|t| now_secs >= t)
            };
            if maybe_due {
                let hold_active = self
                    .deps
                    .db
                    .setting_value("execution_hold")
                    .await
                    .ok()
                    .flatten()
                    .and_then(|v| v.get("enabled").and_then(Value::as_bool))
                    .unwrap_or(false);
                let builder_reserved = if hold_active {
                    false
                } else {
                    is_builder_reserved(self.deps.config.builder_slot_helper.as_deref()).await
                };
                let verifier_ok = if hold_active || builder_reserved {
                    false
                } else {
                    self.verifier_ready().await
                };
                if hold_active || builder_reserved || !verifier_ok {
                    let mut st = self.lock_tick_state();
                    st.next_nightly_check_unix = Some(now_secs.saturating_add(60));
                } else {
                    let mut state = crate::nightly::load_nightly_sweep_state(&self.deps.db).await;
                    if let Some(backoff_until) =
                        state.sweep_backoff_active_until(now_secs, interval_secs)
                    {
                        let mut st = self.lock_tick_state();
                        st.next_nightly_check_unix = Some(backoff_until);
                    } else {
                        let cfg_for_reg = self.deps.config.clone();
                        match tokio::task::spawn_blocking(move || cfg_for_reg.load_registry()).await
                        {
                            Ok(reg) => {
                                if state
                                    .targets
                                    .keys()
                                    .chain(state.skipped_next_check_unix.keys())
                                    .any(|tid| !reg.targets.contains_key(tid))
                                {
                                    if let Ok(pruned) =
                                        crate::nightly::persist_nightly_prune_targets(
                                            &self.deps.db,
                                            &reg,
                                        )
                                        .await
                                    {
                                        state = pruned;
                                    }
                                }
                                let any_due = reg
                                    .targets
                                    .keys()
                                    .any(|tid| state.is_target_due(tid, now_secs, interval_secs));
                                let mut st = self.lock_tick_state();
                                if st
                                    .nightly_sweep_task
                                    .as_ref()
                                    .is_some_and(|h| h.is_finished())
                                {
                                    st.nightly_sweep_task = None;
                                    st.nightly_sweep_cancel = None;
                                }
                                if !self.is_shutting_down() {
                                    if any_due {
                                        if st.nightly_sweep_task.is_none() {
                                            st.next_nightly_check_unix =
                                                Some(now_secs.saturating_add(60));
                                            let sweep_cancel = cancel.child_token();
                                            let ctrl = self.clone();
                                            let task_cancel = sweep_cancel.clone();
                                            let handle = tokio::spawn(async move {
                                                if let Err(err) =
                                                    ctrl.run_nightly_sweep_now(task_cancel).await
                                                {
                                                    tracing::warn!(
                                                        error = %err,
                                                        "order-up-controller: scheduled nightly sweep failed"
                                                    );
                                                }
                                            });
                                            st.nightly_sweep_cancel = Some(sweep_cancel);
                                            st.nightly_sweep_task = Some(handle);
                                        }
                                    } else {
                                        let next_due = state.next_due_unix(
                                            reg.targets.keys().map(String::as_str),
                                            now_secs,
                                            interval_secs,
                                        );
                                        st.next_nightly_check_unix = next_due.or_else(|| {
                                            Some(now_secs.saturating_add(interval_secs))
                                        });
                                    }
                                }
                            }
                            Err(err) => {
                                let msg = format!("load registry task panicked: {err}");
                                tracing::warn!(
                                    error = %msg,
                                    "order-up-controller: scheduled nightly sweep failed to load registry"
                                );
                                self.record_nightly_sweep_failure(&msg, interval_secs).await;
                            }
                        }
                    }
                }
            }
        }

        // 10g. Fleet-wide scheduled dreams (`skill-consolidate`) sweep (default-on 24h
        // cadence per enrolled target; skipped in inline tests, when disabled via
        // `dreams_scheduler_enabled == false`, on dedicated controllers where direct queuing
        // is disallowed, or while execution hold / builder reservation is active).
        if !inline_steps
            && self.deps.config.dreams_scheduler_enabled
            && Self::ensure_direct_queue_allowed().is_ok()
        {
            let now_secs = now.unix_timestamp();
            let maybe_due = {
                let st = self.lock_tick_state();
                !self.is_shutting_down() && st.next_dreams_check_unix.is_none_or(|t| now_secs >= t)
            };
            if maybe_due {
                if let Err(err) = self.run_dreams_sweep_now().await {
                    tracing::warn!(
                        error = %err,
                        "order-up-controller: scheduled dreams sweep failed"
                    );
                    self.lock_tick_state().next_dreams_check_unix = Some(now_secs.saturating_add(
                        DreamsSweepState::error_backoff_secs(1, DEFAULT_DREAMS_INTERVAL_SECS),
                    ));
                }
            }
        }

        // 10h. Non-blocking sampled post-run quality scorers sweep (`LAB-114`, every 5m;
        // single-flight background task with cooperative cancel/drain; skipped in inline
        // tests or when disabled globally via `quality_scorers_enabled = false`).
        if !inline_steps && self.deps.config.quality_scorers_enabled {
            let now_secs = now.unix_timestamp();
            let maybe_spawn = {
                let mut st = self.lock_tick_state();
                if st
                    .quality_scorers_task
                    .as_ref()
                    .is_some_and(|(_, h)| h.is_finished())
                {
                    st.quality_scorers_task = None;
                }
                if !self.is_shutting_down()
                    && st.quality_scorers_task.is_none()
                    && st.next_quality_scorers_unix.is_none_or(|t| now_secs >= t)
                {
                    st.next_quality_scorers_unix = Some(now_secs.saturating_add(300));
                    let scorer_cancel = cancel.child_token();
                    let scorer_cancel_task = scorer_cancel.clone();
                    let ctrl = self.clone();
                    let handle = tokio::spawn(async move {
                        if let Err(err) =
                            ctrl.run_quality_scorer_sweep_now(scorer_cancel_task).await
                        {
                            tracing::warn!(
                                error = %err,
                                "order-up-controller: post-run quality scorer sweep failed"
                            );
                        }
                    });
                    st.quality_scorers_task = Some((scorer_cancel, handle));
                    true
                } else {
                    false
                }
            };
            let _ = maybe_spawn;
        }

        // A separate single-flight task keeps model availability off the PR path.
        if !inline_steps && std::env::var_os("ORDER_UP_EXIT_AUTHORITY").is_some() {
            let mut st = self.lock_tick_state();
            let at = now.unix_timestamp();
            if !self.is_shutting_down()
                && st.next_interview_unix.is_none_or(|next| at >= next)
                && st
                    .interview_task
                    .as_ref()
                    .is_none_or(|task| task.is_finished())
            {
                st.next_interview_unix = Some(at.saturating_add(60));
                let db = self.deps.db.clone();
                let paseo = self.deps.paseo.clone();
                let config = self.deps.config.clone();
                st.interview_task = Some(tokio::spawn(async move {
                    if crate::exit_interviews::sweep(&db, paseo.as_ref(), config)
                        .await
                        .is_err()
                    {
                        tracing::warn!("exit interview sweep unavailable");
                    }
                }));
            }
        }

        // 10i. Close needs-you runs whose work shipped or was replaced.
        if !inline_steps {
            let mut st = self.lock_tick_state();
            let at = now.unix_timestamp();
            if !self.is_shutting_down()
                && st.next_needs_you_sweep_unix.is_none_or(|next| at >= next)
                && st
                    .needs_you_sweep_task
                    .as_ref()
                    .is_none_or(|task| task.is_finished())
            {
                st.next_needs_you_sweep_unix =
                    Some(at.saturating_add(crate::needs_you_reconcile::SWEEP_INTERVAL_SECS));
                let db = self.deps.db.clone();
                let github = self.deps.github.clone();
                let tracker = self.deps.tracker.clone();
                let owned = self.sweep_ownership();
                let cursor = st.needs_you_sweep_cursor.clone();
                st.needs_you_sweep_task = Some(tokio::spawn(async move {
                    let sweep = crate::needs_you_reconcile::sweep(
                        &db,
                        github.as_ref(),
                        tracker.as_ref(),
                        owned,
                        crate::needs_you_reconcile::SWEEP_LIMIT,
                        cursor,
                    );
                    // A hung lookup must not block every later sweep.
                    let budget = std::time::Duration::from_secs(
                        crate::needs_you_reconcile::SWEEP_TIMEOUT_SECS,
                    );
                    match tokio::time::timeout(budget, sweep)
                        .await
                        .unwrap_or_else(|_| Err(anyhow!("needs_you sweep timed out")))
                    {
                        Ok(report) => {
                            if report.closed > 0 || report.lookup_errors > 0 {
                                tracing::info!(
                                    inspected = report.inspected,
                                    closed = report.closed,
                                    lookup_errors = report.lookup_errors,
                                    "needs_you sweep finished"
                                );
                            }
                        }
                        Err(err) => tracing::warn!(error = %err, "needs_you sweep unavailable"),
                    }
                }));
            }
        }

        // 11. Dispatch waiting runs.
        report.dispatched_runs = self.dispatch_next(now, cancel, inline_steps).await?;
        Ok(report)
    }

    /// Execute one non-blocking post-run quality scorer sweep directly (`LAB-114`).
    pub async fn run_quality_scorer_sweep_now(
        &self,
        cancel: CancellationToken,
    ) -> Result<crate::scorers::QualityScorerSweepReport> {
        if !self.deps.config.quality_scorers_enabled {
            return Ok(crate::scorers::QualityScorerSweepReport::default());
        }
        let cfg_for_reg = self.deps.config.clone();
        let (registry, agent_policy) = tokio::task::spawn_blocking(move || {
            let registry = cfg_for_reg.try_load_registry()?;
            let agent_policy = cfg_for_reg.load_agent_policy();
            Ok::<_, anyhow::Error>((registry, agent_policy))
        })
        .await
        .map_err(|err| anyhow!("load registry task panicked: {err}"))??;
        crate::scorers::run_quality_scorer_sweep_with_policy(
            &self.deps.db,
            self.deps.paseo.as_ref(),
            &registry,
            &self.deps.config.state,
            cancel,
            &agent_policy,
        )
        .await
    }

    async fn run_worktree_hygiene_pass(
        &self,
        trigger: WorktreeSweepTrigger,
        cancel: CancellationToken,
    ) {
        if let Err(err) = self.run_worktree_hygiene_sweep(trigger, cancel).await {
            tracing::warn!(
                trigger = trigger.as_str(),
                error = %err,
                "order-up-controller: worktree hygiene sweep failed"
            );
        }
    }

    async fn maybe_spawn_disk_pressure_worktree_sweep(&self) {
        let cfg = &self.deps.config.worktree_hygiene;
        if !cfg.enabled || !cfg.periodic_sweep || !cfg.sweep_on_disk_pressure {
            return;
        }
        let now_secs = self.deps.db.now().unix_timestamp();
        let cooldown_secs = DEFAULT_DISK_PRESSURE_COOLDOWN_SECS as i64;
        let interval_secs = cfg.effective_interval_secs() as i64;
        {
            let mut st = self.lock_tick_state();
            if st
                .worktree_hygiene_task
                .as_ref()
                .is_some_and(|(_, h)| h.is_finished())
            {
                st.worktree_hygiene_task = None;
            }
            if self.is_shutting_down() || st.worktree_hygiene_task.is_some() {
                return;
            }
            let dp_cooldown = st
                .last_disk_pressure_spawn_unix
                .is_some_and(|prev| now_secs.saturating_sub(prev) < cooldown_secs);
            let periodic_ready = st.next_worktree_hygiene_unix.is_none_or(|next| {
                now_secs >= next || next > now_secs.saturating_add(interval_secs)
            });
            if dp_cooldown && !periodic_ready {
                return;
            }
        }
        let state = load_worktree_hygiene_state(&self.deps.db).await;
        let Some(trigger) = state.due_trigger(now_secs, cfg, true) else {
            return;
        };
        let mut st = self.lock_tick_state();
        if st
            .worktree_hygiene_task
            .as_ref()
            .is_some_and(|(_, h)| h.is_finished())
        {
            st.worktree_hygiene_task = None;
        }
        if self.is_shutting_down() || st.worktree_hygiene_task.is_some() {
            return;
        }
        let in_memory_blocked = match trigger {
            WorktreeSweepTrigger::DiskPressure => st
                .last_disk_pressure_spawn_unix
                .is_some_and(|prev| now_secs.saturating_sub(prev) < cooldown_secs),
            WorktreeSweepTrigger::Periodic => st.next_worktree_hygiene_unix.is_some_and(|next| {
                next > now_secs && next <= now_secs.saturating_add(interval_secs)
            }),
            WorktreeSweepTrigger::Manual => false,
        };
        if in_memory_blocked {
            return;
        }
        st.next_worktree_hygiene_unix =
            Some(now_secs.saturating_add(WORKTREE_HYGIENE_BACKOFF_SECS[0]));
        st.last_disk_pressure_spawn_unix = Some(now_secs);
        let ctrl = self.clone();
        let sweep_cancel = CancellationToken::new();
        let sweep_cancel_task = sweep_cancel.clone();
        let handle = tokio::spawn(async move {
            ctrl.run_worktree_hygiene_pass(trigger, sweep_cancel_task)
                .await;
        });
        st.worktree_hygiene_task = Some((sweep_cancel, handle));
    }

    async fn run_paseo_watch_pass(&self) {
        let plugin_dir = self.deps.config.plugin_dir.clone().or_else(|| {
            std::env::var_os("HOME").map(|h| PathBuf::from(h).join("repos/paseo-lific-kitchen"))
        });
        let result = if let Some(plugin_dir) = plugin_dir {
            let cfg_for_reg = self.deps.config.clone();
            match tokio::task::spawn_blocking(move || cfg_for_reg.load_registry()).await {
                Ok(reg) => {
                    let npm_url = self
                        .deps
                        .config
                        .paseo_npm_url
                        .as_deref()
                        .unwrap_or(DEFAULT_PASEO_NPM_URL);
                    watch_paseo_releases(
                        self.deps.tracker.as_ref(),
                        &reg,
                        &self.deps.config.report_project,
                        &plugin_dir,
                        npm_url,
                    )
                    .await
                }
                Err(err) => Err(anyhow!("load registry task panicked: {err}")),
            }
        } else {
            Ok(PaseoWatchOutcome::Skipped("plugin_dir unavailable"))
        };

        let err_msg = match result {
            Ok(PaseoWatchOutcome::Filed {
                identifier,
                line,
                version,
                tag,
                current_range,
                suggested_range,
            }) => {
                tracing::info!(
                    issue = %identifier,
                    line = %line,
                    version = %version,
                    tag = %tag,
                    current_range = %current_range,
                    suggested_range = %suggested_range,
                    "order-up-controller: filed Paseo SDK compatibility issue"
                );
                if !self.deps.channels.is_empty() {
                    let title = format!("order up · Paseo {line}.x compatibility ({identifier})");
                    let body = format!(
                        "Detected @getpaseo/plugin {version} ({tag}); current plugin range {current_range} needs bump to {suggested_range}."
                    );
                    let _ = announce(
                        &self.deps.channels,
                        &self.deps.config.owner,
                        &Notification::new(title, body),
                        None,
                    )
                    .await;
                }
                None
            }
            Ok(_) => None,
            Err(err) => {
                tracing::warn!(
                    error = %err,
                    "order-up-controller: Paseo SDK release watch failed"
                );
                Some(err.to_string())
            }
        };

        let now_unix = self.deps.db.now().unix_timestamp();
        match persist_paseo_watch_outcome(&self.deps.db, now_unix, err_msg).await {
            Ok(updated) => {
                self.lock_tick_state().next_paseo_watch_unix = Some(updated.next_run_unix);
            }
            Err(err) => {
                tracing::warn!(
                    error = %err,
                    "order-up-controller: failed to persist Paseo watch state"
                );
            }
        }
    }

    async fn reconcile_pending_coders(&self, cancel: &CancellationToken) {
        let Ok(rows) = self.deps.db.pending_coder_cleanups().await else {
            return;
        };
        for entry in rows {
            if cancel.is_cancelled() {
                break;
            }
            if entry.manual != 0 {
                continue;
            }
            let Ok(run_uuid) = Uuid::parse_str(&entry.run_id) else {
                continue;
            };
            let Ok(sess_uuid) = Uuid::parse_str(&entry.session) else {
                continue;
            };
            let ctx = self.pipeline_context();
            let coding_row = match self
                .deps
                .db
                .coding_session(&entry.run_id, entry.attempt)
                .await
            {
                Ok(row) => row,
                Err(_) => continue,
            };
            let cook = match coding_row.as_ref() {
                Some(row) if row.session == entry.session && row.bundle.is_empty() => None,
                _ => match ctx.cook_session(
                    run_uuid,
                    entry.attempt,
                    crate::cook::Role::Implement,
                    sess_uuid,
                ) {
                    Ok(session) => session,
                    Err(err) => {
                        if err
                            .downcast_ref::<crate::cook::InvalidCookAttemptError>()
                            .is_some()
                        {
                            self.reconcile_unlaunched_over_limit_coder(
                                &ctx,
                                &entry,
                                coding_row.as_ref(),
                            )
                            .await;
                        }
                        continue;
                    }
                },
            };
            let cwd = cook.as_ref().map_or_else(
                || ctx.run_work_dir(&entry.run_id, entry.attempt),
                |c| c.path.clone(),
            );
            let mut observed = self
                .deps
                .paseo
                .find_coder(&FindSessionQuery {
                    run_id: run_uuid,
                    session: sess_uuid,
                    role: "implement".to_owned(),
                    provider: entry.provider.clone(),
                    model: entry.model.clone(),
                    expected_cwd: cwd,
                    for_cleanup: true,
                })
                .await
                .ok()
                .flatten();
            if observed.is_none() && cook.is_none() {
                if let Some(ref known_id) = entry.agent_id {
                    if let Ok(agent_uuid) = Uuid::parse_str(known_id) {
                        observed = self
                            .deps
                            .paseo
                            .observe_coder_by_id(agent_uuid)
                            .await
                            .ok()
                            .flatten();
                    }
                }
            }
            let Some(found) = observed else {
                continue;
            };
            match found {
                ObservedSession::Conflict(_) => {
                    let _ = self
                        .deps
                        .db
                        .mark_pending_coder_cleanup_manual(entry.session)
                        .await;
                }
                ObservedSession::Found { id, status, .. } => {
                    if let Some(ref recorded_id) = entry.agent_id {
                        if recorded_id != &id.to_string() {
                            let _ = self
                                .deps
                                .db
                                .mark_pending_coder_cleanup_manual(entry.session)
                                .await;
                            continue;
                        }
                    }
                    if status == order_up_adapters::paseo::REPLY_UNREAD_STATUS {
                        continue;
                    }
                    let is_stopped = status.eq_ignore_ascii_case("idle")
                        || status.eq_ignore_ascii_case("error")
                        || status.eq_ignore_ascii_case("closed");
                    if !is_stopped {
                        let _ = self.deps.paseo.stop_agent(id).await;
                        continue;
                    }
                    let _cleanup = cook.clone().map(crate::cook::Session::cleanup);
                    // Only clean up when the cook checkout still exists on disk:
                    // if loop-recovery or coder-error handling already cleaned
                    // Paseo resources and deleted the checkout before transitioning
                    // to `needs_you`, avoid stopping or archiving the agent twice.
                    // Because `status` is already `idle`, `error`, or `closed`, never
                    // call `stop_agent` again here.
                    if let Some(ref cook_session) = cook {
                        if cook_session.path.exists() {
                            let _ = self.deps.paseo.archive_agent(id).await;
                            crate::cook::cleanup_paseo_resources(
                                self.deps.paseo.as_ref(),
                                &cook_session.path,
                                &[],
                                &[],
                            )
                            .await;
                        }
                    }
                    let _ = self
                        .deps
                        .db
                        .complete_pending_coder_cleanup(entry.session)
                        .await;
                }
            }
        }
    }

    async fn reconcile_unlaunched_over_limit_coder(
        &self,
        ctx: &crate::pipeline::PipelineContext,
        entry: &order_up_db::PendingCoderCleanupRow,
        coding_row: Option<&order_up_db::CodingSessionRow>,
    ) {
        let Some(launcher) = self.deps.paseo.cook_launcher() else {
            return;
        };
        let Some(row) = coding_row else {
            return;
        };
        let Some(candidate) = order_up_db::UnlaunchedCookCandidate::prepare(
            ctx.attempt_ceiling(),
            &launcher.root,
            entry,
            row,
        ) else {
            return;
        };
        let awaiting = match candidate.verify_db_and_absent_checkout(&self.deps.db).await {
            Ok(order_up_db::CheckoutCheckOutcome::ReadyForLookup(next)) => next,
            Ok(order_up_db::CheckoutCheckOutcome::Contradictory(hold)) => {
                self.persist_contradictory_coder_hold(entry, hold, "cook checkout exists")
                    .await;
                return;
            }
            Ok(
                order_up_db::CheckoutCheckOutcome::Ineligible
                | order_up_db::CheckoutCheckOutcome::Uncertain,
            )
            | Err(_) => return,
        };
        let expected_cwd = ctx.run_work_dir(&entry.run_id, entry.attempt);
        let provider = entry.provider.clone();
        let model = entry.model.clone();
        let paseo = Arc::clone(&self.deps.paseo);
        let proof = match awaiting
            .verify_session_and_recheck_checkout(|run_uuid, sess_uuid| async move {
                match paseo
                    .find_coder(&FindSessionQuery {
                        run_id: run_uuid,
                        session: sess_uuid,
                        role: "implement".to_owned(),
                        provider,
                        model,
                        expected_cwd,
                        for_cleanup: true,
                    })
                    .await
                {
                    Ok(None) => order_up_db::CoderLookupObservation::Absent,
                    Ok(Some(_)) => order_up_db::CoderLookupObservation::Contradictory,
                    Err(_) => order_up_db::CoderLookupObservation::Uncertain,
                }
            })
            .await
        {
            order_up_db::SessionCheckOutcome::Verified(proof) => proof,
            order_up_db::SessionCheckOutcome::Contradictory(hold) => {
                self.persist_contradictory_coder_hold(
                    entry,
                    hold,
                    "contradictory session or checkout evidence",
                )
                .await;
                return;
            }
            order_up_db::SessionCheckOutcome::Uncertain => return,
        };
        match self
            .deps
            .db
            .complete_unlaunched_over_limit_coder_cleanup(proof)
            .await
        {
            Ok(order_up_db::UnlaunchedOverLimitCleanupOutcome::Reconciled) => {
                tracing::info!(
                    run_id = %entry.run_id,
                    attempt = entry.attempt,
                    session = %entry.session,
                    "order-up-controller: reconciled unlaunched over-limit local cook cleanup record"
                );
            }
            Ok(order_up_db::UnlaunchedOverLimitCleanupOutcome::Preserved) => {}
            Err(err) => {
                tracing::warn!(
                    run_id = %entry.run_id,
                    attempt = entry.attempt,
                    session = %entry.session,
                    error = %err,
                    "order-up-controller: failed to reconcile unlaunched over-limit cleanup record"
                );
            }
        }
    }

    async fn persist_contradictory_coder_hold(
        &self,
        entry: &order_up_db::PendingCoderCleanupRow,
        hold: order_up_db::ContradictoryCleanupHold,
        reason: &'static str,
    ) {
        match self.deps.db.hold_contradictory_coder_cleanup(hold).await {
            Ok(()) => {
                tracing::warn!(
                    run_id = %entry.run_id,
                    attempt = entry.attempt,
                    session = %entry.session,
                    reason,
                    "order-up-controller: persisted manual hold for over-limit cleanup record"
                );
            }
            Err(err) => {
                tracing::warn!(
                    run_id = %entry.run_id,
                    attempt = entry.attempt,
                    session = %entry.session,
                    reason,
                    error = %err,
                    "order-up-controller: failed to persist manual hold for over-limit cleanup record"
                );
            }
        }
    }

    async fn refresh_workstreams_board(&self, now: OffsetDateTime) -> Result<()> {
        if let Err(err) = self.prune_decision_chats().await {
            tracing::warn!(error = %err, "could not refresh Paseo decision links");
        }
        let previous = self.deps.db.setting_value("order_up_board").await?;
        let runs = self.deps.db.read_handle().all_runs().await?;
        let registry = self.deps.config.load_registry();
        let stops = self.publication_stops(&runs, &registry).await;
        let mut stored = order_up_core::workstreams::build_stored_board(
            &runs,
            &registry,
            &self.deps.config.owner,
            &self.deps.db.retry_budgets(self.retry_limits()).await?,
            &self.deps.config.report_project,
            now,
            &stops,
        );
        // Merge any open Builder Watcher escalations into `needsYou` so Paseo and `ntfy` notify the owner.
        let mut watcher_state = self.load_builder_watcher_state().await;
        if watcher_state
            .open_escalations()
            .any(|e| e.issue_id.is_some())
        {
            let (changed, to_archive) = reconcile_escalations_with_tracker(
                &mut watcher_state,
                self.deps.tracker.as_ref(),
                now,
            )
            .await;
            if changed {
                let dismissed_fps: BTreeSet<String> = watcher_state
                    .active_escalations
                    .iter()
                    .filter(|e| e.dismissed)
                    .map(|e| e.fingerprint.clone())
                    .collect();
                let stamp = format_rfc3339(now);
                let seed = self.deps.config.builder_watcher.clone();
                if let Ok(merged) = self
                    .deps
                    .db
                    .update_setting_atomic(BUILDER_WATCHER_SETTING_KEY.to_owned(), move |prev| {
                        let mut current =
                            BuilderWatcherState::from_setting_or_default(prev, seed.as_ref());
                        for esc in &mut current.active_escalations {
                            if dismissed_fps.contains(&esc.fingerprint) && !esc.dismissed {
                                esc.dismissed = true;
                                esc.dismissed_at = Some(stamp.clone());
                            }
                        }
                        let val = serde_json::to_value(&current)
                            .map_err(|e| order_up_core::OrderUpError::InvalidData(e.to_string()))?;
                        Ok((val, current))
                    })
                    .await
                {
                    watcher_state = merged;
                }
                for aid_str in to_archive {
                    if let Ok(aid) = Uuid::parse_str(&aid_str) {
                        let _ = self.deps.paseo.archive_agent(aid).await;
                    }
                }
            }
        }
        let watcher_items = escalation_needs_you_items(&watcher_state, &self.deps.config.owner);
        if !watcher_items.is_empty() {
            let mut merged = watcher_items;
            merged.extend(stored.needs_you);
            stored.needs_you = merged;
            stored.needs_you_count = stored.needs_you.len();
        }
        let board = serde_json::to_value(&stored)?;
        self.deps
            .db
            .set_setting("order_up_board".to_owned(), board)
            .await?;

        // Push notifications only for items newly entering `needsYou` after initial baseline.
        let prev_pending = previous
            .as_ref()
            .and_then(|v| v.get("pending").and_then(Value::as_bool))
            .unwrap_or(true);
        if !self.deps.channels.is_empty() && !prev_pending {
            fn str_field<'a>(item: &'a Value, key: &str) -> Option<&'a str> {
                item.get(key)
                    .and_then(Value::as_str)
                    .filter(|value| !value.is_empty())
            }
            let item_key = |item: &Value| -> Option<String> {
                let ref_id = str_field(item, "issueRef")
                    .or_else(|| str_field(item, "identifier"))
                    .or_else(|| str_field(item, "runId"))
                    .or_else(|| str_field(item, "run_id"))?;
                let stage = str_field(item, "stage").unwrap_or_default();
                Some(format!("{ref_id}:{stage}"))
            };
            let prev_keys: BTreeSet<String> = previous
                .as_ref()
                .and_then(|v| v.get("needsYou").and_then(Value::as_array))
                .map(|arr| arr.iter().filter_map(item_key).collect())
                .unwrap_or_default();
            for item in &stored.needs_you {
                let Some(key) = item_key(item) else {
                    continue;
                };
                if !prev_keys.contains(&key) {
                    let ref_label = str_field(item, "issueRef")
                        .or_else(|| str_field(item, "identifier"))
                        .or_else(|| str_field(item, "runId"))
                        .unwrap_or("order up");
                    let title = format!(
                        "{}: {}",
                        ref_label,
                        str_field(item, "title").unwrap_or("Needs attention")
                    );
                    let body = str_field(item, "reason")
                        .or_else(|| str_field(item, "summary"))
                        .unwrap_or("An order up run needs your decision.")
                        .to_owned();
                    let _ = announce(
                        &self.deps.channels,
                        &self.deps.config.owner,
                        &Notification::new(title, body),
                        None,
                    )
                    .await;
                }
            }
        }
        Ok(())
    }

    async fn dispatch_next(
        &self,
        now: OffsetDateTime,
        cancel: CancellationToken,
        inline_steps: bool,
    ) -> Result<Vec<String>> {
        let mut dispatched = Vec::new();
        let owned = self.lock_tick_state().supervisor.owned_run_ids();
        let all_waiting = self.deps.db.runs_in_stages(WAITING_STAGES).await?;
        let mut active_coders = Vec::new();
        let mut remaining = Vec::new();
        for run in all_waiting {
            match classify_pending_run(&run, &owned) {
                DispatchKind::Ignored => {}
                DispatchKind::ActiveCoderPoll => active_coders.push(run),
                kind => remaining.push((run, kind)),
            }
        }
        if active_coders.is_empty() && remaining.is_empty() {
            return Ok(dispatched);
        }

        let ctx = self.pipeline_context();

        // Always poll active coding runs even when execution hold is active.
        for run in active_coders {
            dispatched.push(run.id.clone());
            if inline_steps {
                let _ = ctx.step_run(&run, cancel.clone()).await;
            } else {
                self.lock_tick_state()
                    .supervisor
                    .spawn_coder(run, ctx.clone(), cancel.clone());
            }
        }
        if remaining.is_empty() {
            return Ok(dispatched);
        }

        // Check execution_hold.
        let hold = self.deps.db.setting_value("execution_hold").await?;
        if hold
            .as_ref()
            .and_then(|v| v.get("enabled").and_then(Value::as_bool))
            .unwrap_or(false)
        {
            let reason = hold
                .as_ref()
                .and_then(|v| v.get("reason").and_then(Value::as_str))
                .unwrap_or("The builder is reserved.");
            for (run, _) in remaining {
                let _ = self
                    .deps
                    .db
                    .update_waiting_summary(
                        run.id,
                        run.attempt,
                        run.stage,
                        format!("Execution on hold: {reason}"),
                    )
                    .await;
            }
            return Ok(dispatched);
        }

        if !self.verifier_ready().await {
            return Ok(dispatched);
        }

        let daily_cap = self.deps.config.limits.daily_start_cap();
        let utc_day = format!(
            "{:04}-{:02}-{:02}",
            now.year(),
            u8::from(now.month()),
            now.day()
        );
        let now_unix = now.unix_timestamp() as f64;
        let deferrals = self.deps.db.verifier_deferrals().await?;
        let deferrals_by_key: HashMap<(&str, i64), f64> = if deferrals.is_empty() {
            HashMap::new()
        } else {
            deferrals
                .iter()
                .map(|((id, att), &until)| ((id.as_str(), *att), until))
                .collect()
        };
        let coding_cap = self.deps.config.limits.coding_session_cap();
        let enforce_preflight_quota = self
            .deps
            .config
            .cluster
            .as_ref()
            .is_some_and(|c| c.enforce_preflight_quota);

        let mut shadow_queue = Vec::new();
        let mut cached_cluster_snap: Option<std::result::Result<ClusterSnapshot, String>> = None;
        let now_unix_i64 = now.unix_timestamp();
        let cluster_policy = ClusterCapacityPolicy::default();
        for (run, kind) in remaining {
            let is_start = kind.is_start();
            let is_coder_start = kind == DispatchKind::CoderStart;

            if kind.is_heavy()
                && !deferrals_by_key.is_empty()
                && deferrals_by_key
                    .get(&(run.id.as_str(), run.attempt))
                    .is_some_and(|&until| until > now_unix)
            {
                continue;
            }

            let mut cluster_reserved = false;
            if is_coder_start {
                if let Some(cap) = coding_cap {
                    let used = self.deps.db.coding_slots_used().await?;
                    if (used as u64) >= cap {
                        let _ = self
                            .deps
                            .db
                            .update_waiting_summary(
                                run.id,
                                run.attempt,
                                run.stage,
                                "Waiting for a coding session to finish.".to_owned(),
                            )
                            .await;
                        continue;
                    }
                }
                if let Some(ref cap) = self.deps.cluster_capacity {
                    let snap_res = match &cached_cluster_snap {
                        Some(res) => res,
                        None => {
                            let fetched = cap.snapshot().await.map_err(|err| err.to_string());
                            if let Ok(ref snap) = fetched {
                                let observed = snap.observed_claims();
                                self.lock_tick_state()
                                    .capacity_ledger
                                    .reconcile(&observed, now_unix_i64);
                            }
                            cached_cluster_snap = Some(fetched);
                            cached_cluster_snap.as_ref().expect("just populated")
                        }
                    };
                    let view = classify_cluster_capacity(
                        snap_res.as_ref().map_err(String::as_str),
                        &cluster_policy,
                        CapacityScope::Coding,
                        now_unix_i64,
                    );
                    let request = ReserveRequest {
                        idem_key: run.id.clone(),
                        scope: CapacityScope::Coding,
                        shape: cluster_policy.unit_shape,
                        now: now_unix_i64,
                        ttl_secs: 120,
                    };
                    let outcome = self
                        .lock_tick_state()
                        .capacity_ledger
                        .reserve(&view, request.clone());
                    if shadow_queue.len() < quota_shadow::MAX_BATCH {
                        shadow_queue.push(Candidate {
                            request,
                            live_admitted: outcome.is_admitted(),
                            released: false,
                        });
                    }
                    match outcome {
                        ReserveOutcome::Denied(verdict) if enforce_preflight_quota => {
                            let msg = format_cluster_wait_summary(&view, &verdict);
                            let _ = self
                                .deps
                                .db
                                .update_waiting_summary(run.id, run.attempt, run.stage, msg)
                                .await;
                            continue;
                        }
                        ReserveOutcome::Denied(verdict) => {
                            // Advisory pre-flight: start anyway so the real Pending pod
                            // drives the Cluster Autoscaler; Kubernetes API admission
                            // (ResourceQuota) stays authoritative.
                            tracing::debug!(
                                run_id = %run.id,
                                verdict = %verdict.describe(),
                                "order-up: advisory cluster pre-flight denial; dispatching anyway"
                            );
                        }
                        _ => cluster_reserved = true,
                    }
                }
            }

            if let (true, Some(cap)) = (is_start, daily_cap) {
                let starts_today = self.deps.db.daily_starts_count(&utc_day).await?;
                if (starts_today as u64) >= cap {
                    if cluster_reserved {
                        if let Some(ticket) = shadow_queue
                            .last_mut()
                            .filter(|t| t.request.idem_key == run.id)
                        {
                            ticket.released = true;
                        }
                        self.lock_tick_state().capacity_ledger.release(&run.id);
                    }
                    let _ = self
                        .deps
                        .db
                        .update_waiting_summary(
                            run.id,
                            run.attempt,
                            run.stage,
                            "Daily limit reached. Queued for the next UTC day.".to_owned(),
                        )
                        .await;
                    continue;
                }
            }

            let lane = kind.lane();

            if inline_steps {
                dispatched.push(run.id.clone());
                let _ = ctx.step_run(&run, cancel.clone()).await;
            } else if is_coder_start {
                dispatched.push(run.id.clone());
                self.lock_tick_state()
                    .supervisor
                    .spawn_coder(run, ctx.clone(), cancel.clone());
            } else if let Some(l) = lane {
                let run_id = run.id.clone();
                let started = self.lock_tick_state().supervisor.spawn_lane(
                    l,
                    run,
                    ctx.clone(),
                    cancel.clone(),
                );
                if started {
                    dispatched.push(run_id);
                }
            }
        }
        if let Some(Ok(snapshot)) = cached_cluster_snap {
            quota_shadow::compare(&self.deps.db, snapshot, CapacityScope::Coding, shadow_queue)
                .await;
        }
        Ok(dispatched)
    }

    pub async fn verifier_ready(&self) -> bool {
        self.verifier_ready_with_ttls(VERIFIER_READY_TTL, VERIFIER_NOT_READY_TTL)
            .await
    }

    pub async fn verifier_ready_with_ttls(
        &self,
        ready_ttl: Duration,
        not_ready_ttl: Duration,
    ) -> bool {
        let cached = *self.verifier_ready_cache.borrow();
        if let Some(cached) = cached {
            let ttl = if cached.ready {
                ready_ttl
            } else {
                not_ready_ttl
            };
            if cached.observed_at.elapsed() < ttl {
                return cached.ready;
            }
        }
        let ready = matches!(
            self.deps.verifier.probe("kitchen-verifier").await,
            Ok(Some(v)) if v == json!({ "protocol": 2, "stages": true })
        );
        self.verifier_ready_cache
            .send_replace(Some(CachedVerifierReady {
                observed_at: Instant::now(),
                ready,
            }));
        ready
    }

    pub fn expediter_mode(&self) -> order_up_core::expediter::ExpediterMode {
        crate::expediter::effective_expediter_config(&self.deps.config).mode
    }

    pub async fn health(&self) -> HealthStatus {
        let now_unix = self.deps.db.now().unix_timestamp() as f64;
        let hb = self
            .deps
            .db
            .setting_value("heartbeat")
            .await
            .ok()
            .flatten()
            .and_then(|v| v.as_f64());
        let live = hb.is_some_and(|t| now_unix - t < 90.0);
        let ready = self.verifier_ready().await;
        let hold = self
            .deps
            .db
            .setting_value("execution_hold")
            .await
            .ok()
            .flatten();
        let hold_enabled = hold
            .as_ref()
            .and_then(|v| v.get("enabled").and_then(Value::as_bool))
            .unwrap_or(false);
        let hold_reason = hold
            .as_ref()
            .and_then(|v| v.get("reason").and_then(Value::as_str))
            .unwrap_or("The builder is reserved.");
        let message = if live && hold_enabled {
            format!("Execution on hold: {hold_reason}")
        } else if ready && live {
            "order up is ready. Coding and verification have separate queues.".to_owned()
        } else if !ready {
            "Inbox is connected. Verification account activation is pending.".to_owned()
        } else {
            "The order up controller is offline. Queued tasks are retained.".to_owned()
        };
        HealthStatus {
            worker_ready: ready,
            controller_live: live,
            message,
        }
    }

    /// Dispatch a JSON RPC request used by CLI subcommands and integration tests.
    ///
    /// Always dispatches with an empty [`crate::rpc::TrustedRpcOrigin`]: untrusted
    /// JSON bodies can never supply `_paseo_thread` or `_verified_paseo_origin`.
    /// Callers with verified origin metadata must call
    /// [`Controller::handle_rpc_with_origin`] explicitly.
    pub async fn handle_rpc(&self, request: Value) -> Result<Value> {
        let typed = crate::rpc::ControllerRpcRequest::from_value(request)?;
        self.handle_rpc_with_origin(typed, crate::rpc::TrustedRpcOrigin::default())
            .await
    }

    /// Dispatch a strongly-typed controller RPC request with server-verified out-of-band
    /// origin metadata.
    pub async fn handle_rpc_with_origin(
        &self,
        request: crate::rpc::ControllerRpcRequest,
        origin: crate::rpc::TrustedRpcOrigin,
    ) -> Result<Value> {
        use crate::rpc::ControllerRpcRequest;

        let wakes = request.wakes_controller();
        let result = match request {
            ControllerRpcRequest::LificStatus(req) => {
                ensure!(!req.root.is_empty(), "Missing required field `root`");
                ensure!(!req.handoff.is_empty(), "Missing required field `handoff`");
                self.buzz_intake()
                    .lific_status(self.deps.runner.as_ref(), &req.root, &req.handoff)
                    .await
                    .ok_or_else(|| anyhow!("Lific status unavailable"))
            }
            ControllerRpcRequest::Snapshot => self.rpc_snapshot().await,
            ControllerRpcRequest::ShareDigest { server, before } => {
                ensure!(!server.is_empty(), "Missing inbox server");
                // Keep the decision response independent of the size and
                // availability of optional share history.
                let page = self
                    .deps
                    .db
                    .read_handle()
                    .share_digest(self.owner(), &server, before.as_ref())
                    .await?;
                Ok(json!({"digest": {"server_id": server, "items": page.items, "next": page.next}}))
            }
            ControllerRpcRequest::MarkShare { server, request } => {
                ensure!(!server.is_empty(), "Missing inbox server");
                self.deps
                    .db
                    .mark_share(self.owner().to_owned(), server, request)
                    .await?;
                Ok(json!({"message":"Share updated."}))
            }
            ControllerRpcRequest::Detail(req) => self.rpc_detail(&req).await,
            ControllerRpcRequest::Create(req) => self.rpc_create(&req).await,
            ControllerRpcRequest::Reply(req) => self.rpc_reply(&req).await,
            ControllerRpcRequest::Edit(req) => self.rpc_edit_issue(&req).await,
            ControllerRpcRequest::ClearWait(req) => self.rpc_clear_wait(&req).await,
            ControllerRpcRequest::PendingDecisionCalls => {
                Ok(serde_json::to_value(self.pending_decision_calls().await?)?)
            }
            ControllerRpcRequest::LinkDecisionChat(req) => {
                Ok(serde_json::to_value(self.link_decision_chat(*req).await?)?)
            }
            ControllerRpcRequest::ResolveDecisionChat(req) => Ok(serde_json::to_value(
                self.resolve_decision_chat(*req, origin.paseo_thread.as_deref())
                    .await?,
            )?),
            ControllerRpcRequest::Update(req) => self.rpc_update_issue(&req).await,
            ControllerRpcRequest::Queue(req) => self.rpc_queue(&req).await,
            ControllerRpcRequest::EnqueueRun(req) => {
                self.rpc_enqueue_run(&req, origin.verified_paseo_origin)
                    .await
            }
            ControllerRpcRequest::PromoteRule(req) => self.rpc_promote_rule(&req).await,
            ControllerRpcRequest::ConsolidateSkills(req) => self.rpc_consolidate_skills(&req).await,
            ControllerRpcRequest::BootstrapVerification(req) => {
                self.rpc_bootstrap_verification(&req).await
            }
            ControllerRpcRequest::MarkLessonsConsolidated(req) => {
                self.rpc_mark_lessons_consolidated(&req).await
            }
            ControllerRpcRequest::AttachSession(req) => {
                self.rpc_attach_session(&req, origin.verified_paseo_origin)
                    .await
            }
            ControllerRpcRequest::PostRunShare(req) => {
                let lead = origin
                    .verified_paseo_origin
                    .ok_or_else(|| anyhow!("A verified Paseo conversation is required."))?;
                ensure!(lead.owner == self.owner(), "Unexpected share owner.");
                let observer = order_up_db::paseo_threads::ResumeObserver {
                    owner: lead.owner,
                    server_id: lead.server_id,
                    agent_id: lead.conversation_agent_id,
                };
                let share = self
                    .deps
                    .db
                    .change_share(order_up_db::run_shares::Change::Publish(*req, observer))
                    .await?;
                Ok(serde_json::to_value(share)?)
            }
            ControllerRpcRequest::ReplyRunShare(req) => {
                ensure!(
                    req.recipient == self.owner(),
                    "Only the configured owner can answer."
                );
                let share = self
                    .deps
                    .db
                    .change_share(order_up_db::run_shares::Change::Answer(*req))
                    .await?;
                Ok(serde_json::to_value(share)?)
            }
            ControllerRpcRequest::ReplyRunQuestion(req) => {
                self.rpc_reply_run_question(&req, None).await
            }
            ControllerRpcRequest::Cancel(req) => {
                ensure!(!req.run_id.is_empty(), "Missing required field `run_id`");
                self.deps.db.request_cancel(req.run_id.clone()).await?;
                if let Ok(run_uuid) = Uuid::parse_str(&req.run_id) {
                    let _ = self.deps.paseo.stop_run(run_uuid).await;
                }
                Ok(
                    json!({ "message": "Stop requested. The controller will stop the active process." }),
                )
            }
            ControllerRpcRequest::Retry(req) => {
                ensure!(!req.run_id.is_empty(), "Missing required field `run_id`");
                let run = self
                    .deps
                    .db
                    .read_handle()
                    .run_by_id(&req.run_id)
                    .await?
                    .ok_or_else(|| anyhow!("Run not found"))?;
                if run.retained_review_interruption() {
                    anyhow::ensure!(
                        !run.review_pickup_uncertain(),
                        "Review delivery is uncertain. Check the Buzz thread before using resume_pr with the retained head."
                    );
                    let head = run.head.clone().context("Missing retained draft commit")?;
                    let mut result =
                        Box::pin(self.apply_pr_action("resume_pr", run, &head, None)).await?;
                    result["message"] =
                        json!("Rechecking the existing draft without starting a coder.");
                    self.wake();
                    return Ok(result);
                }
                let fingerprint = if run.issue_id <= 0 {
                    run.fingerprint.clone()
                } else {
                    let issue = self.deps.tracker.issue(run.issue_id, None).await?;
                    issue_fingerprint(&issue)
                };
                let registry = self.deps.config.load_registry();
                let profile = registry
                    .targets
                    .get(&run.target_id)
                    .ok_or_else(|| anyhow!("Target not enrolled"))?;
                self.deps
                    .db
                    .queue_retry(
                        run.id.clone(),
                        self.deps.config.limits.max_attempts as i64,
                        self.deps.config.limits.max_setup_failures,
                        self.attempt_ceiling(),
                        profile.digest(),
                        fingerprint,
                    )
                    .await?;
                let prior_summary = clip_lesson_summary(&run.summary, 600);
                let already_captured = prior_summary.starts_with("Quick verification stage ")
                    || prior_summary.starts_with("Verification stage ")
                    || prior_summary.starts_with("The independent review");
                if !prior_summary.is_empty() && !already_captured {
                    if let Err(err) = self
                        .deps
                        .db
                        .record_work_lesson(RecordWorkLessonRequest {
                            id: Some(format!("gate-retry:{}:retry-from-{}", run.id, run.attempt)),
                            target_id: run.target_id.clone(),
                            run_id: Some(run.id.clone()),
                            attempt: Some(run.attempt),
                            issue_ref: (!run.identifier.is_empty()).then(|| run.identifier.clone()),
                            pr_url: run.pr_url.clone(),
                            source_kind: "gate_retry".to_owned(),
                            explicitness: "observed".to_owned(),
                            scope: "repo".to_owned(),
                            rule_ref: None,
                            repeat_violation: false,
                            deterministic_check_candidate: false,
                            summary: format!(
                                "Attempt {} retried after stopping in `{}`: {prior_summary}",
                                run.attempt, run.stage
                            ),
                            area: None,
                            file_path: None,
                            created_at: None,
                        })
                        .await
                    {
                        tracing::warn!(
                            run_id = %run.id,
                            %err,
                            "failed to record gate_retry work lesson on retry"
                        );
                    }
                }
                Ok(json!({ "message": "Retry queued." }))
            }
            ControllerRpcRequest::PublishPr(req) => {
                self.rpc_paseo_pr("publish_pr", &req, None).await
            }
            ControllerRpcRequest::MergePr(req) => self.rpc_paseo_pr("merge_pr", &req, None).await,
            ControllerRpcRequest::ResumePr(req) => {
                self.rpc_paseo_pr("resume_pr", &req, origin.verified_paseo_origin)
                    .await
            }
            ControllerRpcRequest::VerifyPr(req) => {
                self.rpc_paseo_pr("verify_pr", &req, origin.verified_paseo_origin)
                    .await
            }
            ControllerRpcRequest::RetryPrReview(req) => {
                self.rpc_paseo_pr("retry_pr_review", &req, origin.verified_paseo_origin)
                    .await
            }
            ControllerRpcRequest::PrStatus(req) => self.rpc_pr_status(&req.run_id).await,
            ControllerRpcRequest::UpdateBranch(req) => {
                Box::pin(self.rpc_owned_pr(
                    &req,
                    origin.verified_paseo_origin,
                    update_branch::Action::Update,
                ))
                .await
            }
            ControllerRpcRequest::ClosePr(req) => {
                Box::pin(self.rpc_owned_pr(
                    &req,
                    origin.verified_paseo_origin,
                    update_branch::Action::Close {
                        recovery_head: None,
                    },
                ))
                .await
            }
            ControllerRpcRequest::ReconcilePrClose(req) => {
                let (original, closed_head) = req.validate()?;
                Box::pin(self.rpc_owned_pr(
                    &original,
                    origin.verified_paseo_origin,
                    update_branch::Action::Close {
                        recovery_head: Some(&closed_head),
                    },
                ))
                .await
            }
            ControllerRpcRequest::DraftDescription(req) => {
                Box::pin(self.rpc_draft_action(
                    draft_actions::DraftAction::Read(req),
                    origin.verified_paseo_origin,
                ))
                .await
            }
            ControllerRpcRequest::EditDraftDescription(req) => {
                Box::pin(self.rpc_draft_action(
                    draft_actions::DraftAction::Edit(req),
                    origin.verified_paseo_origin,
                ))
                .await
            }
            ControllerRpcRequest::LinkReplacement(req) => {
                Box::pin(self.rpc_draft_action(
                    draft_actions::DraftAction::LinkReplacement(req),
                    origin.verified_paseo_origin,
                ))
                .await
            }
            ControllerRpcRequest::Publish(req) => {
                ensure!(!req.run_id.is_empty(), "Missing required field `run_id`");
                ensure!(!req.head.is_empty(), "Missing required field `head`");
                if let Some(run) = self.deps.db.read_handle().run_by_id(&req.run_id).await? {
                    if self
                        .git_target(&run.target_id)
                        .is_some_and(|p| p.uses_git_queue())
                    {
                        bail!(
                            "This target lands through The Pass. Use the Git queue for this head."
                        );
                    }
                }
                self.buzz_intake()
                    .require_review(&req.run_id, &req.head)
                    .await?;
                let msg = self.deps.db.queue_publish(req.run_id, req.head).await?;
                Ok(json!({ "message": msg }))
            }
            ControllerRpcRequest::Schedule(req) => {
                let enabled = req.enabled.unwrap_or(false);
                let hour =
                    req.hour
                        .filter(|&h| h < 24)
                        .ok_or_else(|| anyhow!("Invalid schedule time"))? as u8;
                let minute =
                    req.minute
                        .filter(|&m| m < 60)
                        .ok_or_else(|| anyhow!("Invalid schedule time"))? as u8;
                let val = self
                    .deps
                    .db
                    .update_setting_atomic("schedule".to_owned(), move |prev| {
                        let mut sched: TriageSchedule = prev
                            .and_then(|v| serde_json::from_value(v).ok())
                            .unwrap_or_default();
                        sched.enabled = enabled;
                        sched.hour = hour;
                        sched.minute = minute;
                        let val = serde_json::to_value(&sched)
                            .map_err(|e| order_up_core::OrderUpError::InvalidData(e.to_string()))?;
                        Ok((val.clone(), val))
                    })
                    .await?;
                Ok(json!({ "schedule": val, "message": "Weekday triage schedule saved." }))
            }
            ControllerRpcRequest::Agents(req) => {
                let policy = self.deps.config.load_agent_policy();
                let policy_for_tx = policy.clone();
                let prefs = self
                    .deps
                    .db
                    .update_setting_atomic("agents".to_owned(), move |prev| {
                        let mut prefs = policy_for_tx.effective_preferences(prev.as_ref());
                        let enrolled = policy_for_tx.enrolled_providers();
                        if let Some(expected_rev) = req.revision {
                            if expected_rev != prefs.revision {
                                return Err(order_up_core::OrderUpError::Conflict(
                                    "Provider settings changed. Refresh before updating them."
                                        .to_owned(),
                                ));
                            }
                        }
                        let validate_pin = |provider: &str, role, purpose: &str| {
                            if !policy_for_tx.providers[provider].allows(role) {
                                return Err(order_up_core::OrderUpError::InvalidInput(
                                    format!("This provider is not enabled for {purpose}"),
                                ));
                            }
                            Ok(())
                        };
                        if let Some(op) = req.operation.as_deref() {
                            let raw_provider = req.provider.as_deref().filter(|s| !s.is_empty());
                            let provider = match raw_provider {
                                Some(raw) => match policy_for_tx.resolve_provider_name(raw) {
                                    Some(resolved) => Some(resolved),
                                    None => {
                                        return Err(order_up_core::OrderUpError::InvalidInput(
                                            "Select a provider from the reviewed policy".to_owned(),
                                        ));
                                    }
                                },
                                None => None,
                            };
                            if let Some(ref p) = provider {
                                if op != "disable" && !enrolled.contains(p) {
                                    return Err(order_up_core::OrderUpError::InvalidInput(
                                        "This provider has no enrolled subscription".to_owned(),
                                    ));
                                }
                            }
                            match op {
                                "enable" => {
                                    let p = provider.ok_or_else(|| {
                                        order_up_core::OrderUpError::InvalidInput(
                                            "Select a provider to enable".to_owned(),
                                        )
                                    })?;
                                    prefs.disabled.retain(|x| x != &p);
                                }
                                "disable" => {
                                    let p = provider.ok_or_else(|| {
                                        order_up_core::OrderUpError::InvalidInput(
                                            "Select a provider to disable".to_owned(),
                                        )
                                    })?;
                                    if !prefs.disabled.contains(&p) {
                                        prefs.disabled.push(p.clone());
                                    }
                                    if prefs.coder.as_deref() == Some(p.as_str()) {
                                        prefs.coder = None;
                                    }
                                    if prefs.reviewer.as_deref() == Some(p.as_str()) {
                                        prefs.reviewer = None;
                                    }
                                    if prefs.advisor.as_deref() == Some(p.as_str()) {
                                        prefs.advisor = None;
                                    }
                                    if prefs.recon.as_deref() == Some(p.as_str()) {
                                        prefs.recon = None;
                                    }
                                }
                                "prefer" => {
                                    let p = provider.ok_or_else(|| {
                                        order_up_core::OrderUpError::InvalidInput(
                                            "Select a provider to prioritize".to_owned(),
                                        )
                                    })?;
                                    prefs.order.retain(|x| x != &p);
                                    prefs.order.insert(0, p);
                                }
                                "coder" => {
                                    if let Some(ref p) = provider {
                                        if prefs.disabled.contains(p) {
                                            return Err(order_up_core::OrderUpError::InvalidInput(
                                                "Enable the provider before assigning it"
                                                    .to_owned(),
                                            ));
                                        }
                                        validate_pin(p, AgentRole::Coder, "implementation")?;
                                    }
                                    prefs.coder = provider;
                                }
                                "reviewer" => {
                                    if let Some(ref p) = provider {
                                        if prefs.disabled.contains(p) {
                                            return Err(order_up_core::OrderUpError::InvalidInput(
                                                "Enable the provider before assigning it"
                                                    .to_owned(),
                                            ));
                                        }
                                        validate_pin(p, AgentRole::Reviewer, "reviews")?;
                                    }
                                    prefs.reviewer = provider;
                                }
                                "advisor" => {
                                    if let Some(ref p) = provider {
                                        if prefs.disabled.contains(p) {
                                            return Err(order_up_core::OrderUpError::InvalidInput(
                                                "Enable the provider before assigning it"
                                                    .to_owned(),
                                            ));
                                        }
                                        validate_pin(p, AgentRole::Advisor, "advisor consultations")?;
                                    }
                                    prefs.advisor = provider;
                                }
                                "recon" => {
                                    if let Some(ref p) = provider {
                                        if prefs.disabled.contains(p) {
                                            return Err(order_up_core::OrderUpError::InvalidInput(
                                                "Enable the provider before assigning it"
                                                    .to_owned(),
                                            ));
                                        }
                                        validate_pin(p, AgentRole::Recon, "recon")?;
                                    }
                                    prefs.recon = provider;
                                }
                                "model" => {
                                    let p = provider.ok_or_else(|| {
                                        order_up_core::OrderUpError::InvalidInput(
                                            "Select a provider to configure its model".to_owned(),
                                        )
                                    })?;
                                    match req.model.as_deref().filter(|s| !s.is_empty()) {
                                        Some(m) => {
                                            if !policy_for_tx.is_valid_model_choice(&p, m) {
                                                return Err(
                                                    order_up_core::OrderUpError::InvalidInput(
                                                        "Select a valid model identifier for this provider".to_owned(),
                                                    ),
                                                );
                                            }
                                            prefs.models.insert(p, m.to_owned());
                                        }
                                        None => {
                                            prefs.models.remove(&p);
                                        }
                                    }
                                }
                                "review_model" => {
                                    let p = provider.ok_or_else(|| {
                                        order_up_core::OrderUpError::InvalidInput(
                                            "Select a provider to configure its review model"
                                                .to_owned(),
                                        )
                                    })?;
                                    match req.model.as_deref().filter(|s| !s.is_empty()) {
                                        Some(m) => {
                                            if !policy_for_tx.is_valid_model_choice(&p, m) {
                                                return Err(
                                                    order_up_core::OrderUpError::InvalidInput(
                                                        "Select a valid model identifier for this provider".to_owned(),
                                                    ),
                                                );
                                            }
                                            prefs.review_models.insert(p, m.to_owned());
                                        }
                                        None => {
                                            prefs.review_models.remove(&p);
                                        }
                                    }
                                }
                                other => {
                                    return Err(order_up_core::OrderUpError::InvalidInput(
                                        format!("Unknown agents operation: {other}"),
                                    ));
                                }
                            }
                            prefs.revision += 1;
                        } else {
                            if let Some(c) = req.coder.as_ref() {
                                prefs.coder = c
                                    .as_deref()
                                    .filter(|s| !s.is_empty())
                                    .and_then(|s| policy_for_tx.resolve_provider_name(s));
                                if let Some(p) = &prefs.coder {
                                    validate_pin(p, AgentRole::Coder, "implementation")?;
                                }
                            }
                            if let Some(r) = req.reviewer.as_ref() {
                                prefs.reviewer = r
                                    .as_deref()
                                    .filter(|s| !s.is_empty())
                                    .and_then(|s| policy_for_tx.resolve_provider_name(s));
                                if let Some(p) = &prefs.reviewer {
                                    validate_pin(p, AgentRole::Reviewer, "reviews")?;
                                }
                            }
                            if let Some(a) = req.advisor.as_ref() {
                                prefs.advisor = a
                                    .as_deref()
                                    .filter(|s| !s.is_empty())
                                    .and_then(|s| policy_for_tx.resolve_provider_name(s));
                                if let Some(p) = &prefs.advisor {
                                    validate_pin(p, AgentRole::Advisor, "advisor consultations")?;
                                }
                            }
                            if let Some(rc) = req.recon.as_ref() {
                                prefs.recon = rc
                                    .as_deref()
                                    .filter(|s| !s.is_empty())
                                    .and_then(|s| policy_for_tx.resolve_provider_name(s));
                                if let Some(p) = &prefs.recon {
                                    validate_pin(p, AgentRole::Recon, "recon")?;
                                }
                            }
                            if let Some(ord) = req.order.as_ref() {
                                prefs.order = ord
                                    .iter()
                                    .filter_map(Value::as_str)
                                    .filter_map(|s| policy_for_tx.resolve_provider_name(s))
                                    .collect();
                            }
                            if let Some(dis) = req.disabled.as_ref() {
                                prefs.disabled = dis
                                    .iter()
                                    .filter_map(Value::as_str)
                                    .filter_map(|s| policy_for_tx.resolve_provider_name(s))
                                    .collect();
                            }
                            prefs = policy_for_tx.effective_preferences(Some(
                                &serde_json::to_value(&prefs).unwrap_or(Value::Null),
                            ));
                            prefs.revision += 1;
                        }
                        let val = serde_json::to_value(&prefs)
                            .map_err(|e| order_up_core::OrderUpError::InvalidData(e.to_string()))?;
                        Ok((val, prefs))
                    })
                    .await?;
                let enriched = self.enriched_agents_json(&policy, &prefs, true).await;
                Ok(
                    json!({ "agents": enriched, "message": "Provider settings saved for subsequent runs." }),
                )
            }
            ControllerRpcRequest::CoderSlots => {
                let rows = self.deps.db.pending_coder_cleanups().await?;
                Ok(serde_json::to_value(rows)?)
            }
            ControllerRpcRequest::ReleaseCoderSlot(req) => {
                ensure!(!req.run_id.is_empty(), "Missing required field `run_id`");
                ensure!(!req.session.is_empty(), "Missing required field `session`");
                self.deps
                    .db
                    .release_coder_slot(req.run_id, req.session)
                    .await?;
                Ok(
                    json!({ "message": "Coding capacity released. Late-session cleanup remains enabled." }),
                )
            }
            ControllerRpcRequest::AbandonPublication(req) => {
                ensure!(!req.run_id.is_empty(), "Missing required field `run_id`");
                ensure!(!req.head.is_empty(), "Missing required field `head`");
                ensure!(!req.reason.is_empty(), "Missing required field `reason`");
                let abandon_req = AbandonPublicationRequest {
                    run_id: req.run_id,
                    head: req.head,
                    reason: req.reason,
                };
                crate::retry_idempotent_write(|| {
                    self.deps
                        .db
                        .abandon_publication_durable(abandon_req.clone())
                })
                .await?;
                Ok(
                    json!({ "message": "Publication slot released. The original branch and exact head remain under observation." }),
                )
            }
            ControllerRpcRequest::OrderStatus(req) => {
                ensure!(
                    !req.order_id.is_empty(),
                    "Missing required field `order_id`"
                );
                let detail = self
                    .deps
                    .db
                    .read_handle()
                    .order_detail(
                        OrderLookup::OrderId(req.order_id),
                        &self.deps.config.live_environments,
                    )
                    .await?;
                Ok(serde_json::to_value(detail)?)
            }
            ControllerRpcRequest::Enqueue(req) => self.rpc_git_enqueue(&req).await,
            ControllerRpcRequest::Dequeue(req) => self.rpc_git_dequeue(&req).await,
            ControllerRpcRequest::QueueStatus => self.git_queue_status().await,
            ControllerRpcRequest::LandQueueAdd(req) => self.rpc_land_queue_add(&req).await,
            ControllerRpcRequest::LandQueueRemove(req) => self.rpc_land_queue_remove(&req).await,
            ControllerRpcRequest::LandQueueStatus(req) => self.rpc_land_queue_status(&req).await,
            ControllerRpcRequest::LandQueueResolveFeedback(req) => {
                self.rpc_land_queue_resolve_feedback(&req).await
            }
            ControllerRpcRequest::PrVerify(req) => self.rpc_pr_verify(&req).await,
            ControllerRpcRequest::BuilderWatcher(req) => self.rpc_builder_watcher(&req).await,
        };
        if result.is_ok() && wakes {
            self.wake();
        }
        result
    }

    async fn enriched_agents_json(
        &self,
        policy: &crate::config::AgentPolicy,
        prefs: &crate::config::AgentPreferences,
        force_refresh: bool,
    ) -> Value {
        self.enriched_agents_json_with_mode(policy, prefs, force_refresh, true)
            .await
    }

    /// Fast cached provider, routing, and model-catalog snapshot for `GET /api/v1/providers` (`LAB-143`).
    ///
    /// When `refresh == false`, serves cached provider state and stored/cached catalogs
    /// without blocking on Lific or fresh Paseo model-catalog subprocesses.
    pub async fn providers_snapshot(&self, refresh: bool) -> Value {
        let policy = self.deps.config.load_agent_policy();
        let stored_agents = self
            .deps
            .db
            .setting_typed(&order_up_core::settings::AGENTS)
            .await;
        let prefs = policy
            .effective_preferences_typed(stored_agents.as_ref().ok().and_then(Option::as_ref));
        let agents = self
            .enriched_agents_json_with_mode(&policy, &prefs, refresh, refresh)
            .await;
        // Reuse the provider list just cached above while refreshing Paseo usage when asked.
        let conn_snap = self.build_connections_snapshot(false, refresh).await;
        let health = self.health().await;
        // The worker policy omits unenrolled providers and marks policy entries
        // as isolated. Neither tells an interactive client that a meter is clear.
        let mut interactive_cooldowns = BTreeMap::new();
        let now = self.deps.db.now().unix_timestamp() as f64;
        if let (ProviderHostMode::LocalBuilder, Ok(stored)) = (conn_snap.host_mode, stored_agents) {
            for provider in ["codex", "claude"] {
                let key = order_up_core::settings::provider_cooldown_key(provider);
                let status = if stored
                    .as_ref()
                    .is_some_and(|s| s.disabled.iter().any(|p| p == provider))
                {
                    "disabled"
                } else {
                    match self.deps.db.setting_typed(&key).await {
                        Ok(Some(cooldown)) if cooldown.is_active_at(now) => "active",
                        Ok(_) => "clear",
                        Err(_) => "unknown",
                    }
                };
                interactive_cooldowns.insert(provider, status);
            }
        }
        json!({
            "observed_at": conn_snap.observed_at,
            "interactive_cooldowns": interactive_cooldowns,
            "read_only": false,
            "host_mode": conn_snap.host_mode,
            "usage_stale": conn_snap.usage_stale,
            "health": {
                "worker_ready": health.worker_ready,
                "controller_live": health.controller_live,
                "message": health.message,
            },
            "agents": agents,
            "connections": conn_snap.connections,
            "usage_reports": conn_snap.usage_reports,
        })
    }

    async fn enriched_agents_json_with_mode(
        &self,
        policy: &crate::config::AgentPolicy,
        prefs: &crate::config::AgentPreferences,
        force_refresh: bool,
        fetch_live_catalogs: bool,
    ) -> Value {
        let now_unix = self.deps.db.now().unix_timestamp() as f64;
        let (paseo_reachable, live_list) = self.live_paseo_providers(force_refresh).await;
        let live_by_name: BTreeMap<&str, &ProviderInfo> =
            live_list.iter().map(|p| (p.provider.as_str(), p)).collect();
        let available_set: BTreeSet<String> = live_list
            .iter()
            .filter(|p| p.is_available())
            .map(|p| p.provider.clone())
            .collect();

        let mut cooldowns = serde_json::Map::new();
        let mut cooldown_set = BTreeSet::new();
        let mut pinned_models = serde_json::Map::new();
        let mut catalog_providers = Vec::new();
        let mut catalog_models = serde_json::Map::new();
        let mut provider_info = serde_json::Map::new();
        let enrolled_set = policy.enrolled_providers();

        let mut live_catalogs: BTreeMap<String, Arc<[ProviderModel]>> = BTreeMap::new();
        if fetch_live_catalogs {
            let mut catalog_requests = tokio::task::JoinSet::new();
            for (provider, spec) in &policy.providers {
                if spec.catalog
                    && enrolled_set.contains(provider)
                    && available_set.contains(provider)
                {
                    let controller = self.clone();
                    let provider = provider.clone();
                    catalog_requests.spawn(async move {
                        let models = controller
                            .live_model_catalog(&provider, force_refresh)
                            .await;
                        (provider, models)
                    });
                }
            }
            while let Some(result) = catalog_requests.join_next().await {
                if let Ok((provider, Some(models))) = result {
                    live_catalogs.insert(provider, models);
                }
            }
        } else {
            let cache = self
                .model_catalog_cache
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            for (provider, spec) in &policy.providers {
                if spec.catalog && enrolled_set.contains(provider) {
                    if let Some(cached) = cache.get(provider) {
                        if cached.observed_at.elapsed() < MODEL_CATALOG_TTL {
                            if let Some(ref models) = cached.models {
                                live_catalogs.insert(provider.clone(), Arc::clone(models));
                            }
                        }
                    }
                }
            }
        }

        for (provider, spec) in &policy.providers {
            pinned_models.insert(provider.clone(), json!(spec.models));
            let mut model_families = spec.model_families.clone();
            if spec.catalog {
                catalog_providers.push(provider.clone());
                if enrolled_set.contains(provider) {
                    let models = match live_catalogs.remove(provider) {
                        Some(models) => models,
                        None => Arc::from(self.stored_model_catalog(provider).await),
                    };
                    if policy.adapter_name(provider) == "antigravity" {
                        let ids = models
                            .iter()
                            .map(|model| &model.id)
                            .chain(prefs.models.get(provider))
                            .chain(prefs.review_models.get(provider));
                        for id in ids {
                            if let Some(family) = policy.model_family_for(provider, id) {
                                model_families.insert(id.clone(), family);
                            }
                        }
                    }
                    catalog_models.insert(provider.clone(), json!(&*models));
                }
            }
            if let Ok(Some(val)) = self
                .deps
                .db
                .setting_value(&format!("provider_cooldown:{provider}"))
                .await
            {
                let reason = val.get("reason").and_then(Value::as_str);
                let until = val.get("until").and_then(Value::as_f64);
                if matches!(reason, Some("authentication" | "quota"))
                    && until.is_some_and(|u| u > now_unix)
                {
                    cooldown_set.insert(provider.clone());
                    cooldowns.insert(
                        provider.clone(),
                        json!({ "reason": reason.unwrap(), "until": until.unwrap() }),
                    );
                }
            }

            let live = live_by_name.get(provider.as_str()).copied();
            let status = if !paseo_reachable {
                "unknown"
            } else if let Some(entry) = live {
                entry.effective_status()
            } else {
                "not_registered"
            };
            let is_avail = live.is_some_and(ProviderInfo::is_available);
            let label = live.and_then(ProviderInfo::label).map(ToOwned::to_owned);
            let error_detail = live.and_then(ProviderInfo::error_detail).map(ToOwned::to_owned).or_else(|| {
                (status == "error").then(|| {
                    "Provider reported status=error in Paseo; inspect `paseo provider ls` or credentials."
                        .to_owned()
                })
            });
            let coding_model = policy.preferred_model(provider, prefs);
            let review_model = policy.preferred_review_model(provider, prefs);
            let advisor_model = policy.preferred_advisor_model(provider, prefs);
            let recon_model = policy.preferred_recon_model(provider, prefs);

            provider_info.insert(
                provider.clone(),
                json!({
                    "label": label,
                    "adapter": policy.adapter_name(provider),
                    "family": spec.family,
                    "model_families": model_families,
                    "coding_model": coding_model,
                    "review_model": review_model,
                    "advisor_model": advisor_model,
                    "recon_model": recon_model,
                    "allow_coder": spec.allows(AgentRole::Coder),
                    "allow_review": spec.allows(AgentRole::Reviewer),
                    "allow_advisor": spec.allows(AgentRole::Advisor),
                    "allow_recon": spec.allows(AgentRole::Recon),
                    "status": status,
                    "available": is_avail,
                    "error_detail": error_detail,
                }),
            );
        }

        let (
            effective_coder,
            effective_coder_error,
            effective_reviewer,
            effective_reviewer_error,
            effective_advisor,
            effective_advisor_error,
            effective_recon,
            effective_recon_error,
        ) = if !paseo_reachable {
            (None, None, None, None, None, None, None, None)
        } else {
            let (recon_val, recon_err) =
                match policy.select_recon(prefs, &available_set, &cooldown_set) {
                    Ok(recon) => {
                        let recon_family = policy.model_family_for(&recon.provider, &recon.model);
                        let recon_label = live_by_name
                            .get(recon.provider.as_str())
                            .and_then(|entry| entry.label())
                            .map(ToOwned::to_owned);
                        (
                            Some(json!({
                                "provider": recon.provider,
                                "model": recon.model,
                                "family": recon_family,
                                "label": recon_label,
                            })),
                            None,
                        )
                    }
                    Err(err) => (None, Some(err.to_string())),
                };

            match policy.select_coder(prefs, &available_set, &cooldown_set) {
                Ok(coder) => {
                    let coder_family = policy.model_family_for(&coder.provider, &coder.model);
                    let coder_label = live_by_name
                        .get(coder.provider.as_str())
                        .and_then(|entry| entry.label())
                        .map(ToOwned::to_owned);
                    let coder_json = json!({
                        "provider": coder.provider,
                        "model": coder.model,
                        "family": coder_family,
                        "label": coder_label,
                    });
                    let (rev_val, rev_err) = match policy.select_reviewer(
                        prefs,
                        &available_set,
                        &cooldown_set,
                        &coder,
                        coder_family.as_deref(),
                    ) {
                        Ok((rev, ind)) => {
                            let rev_family = policy.model_family_for(&rev.provider, &rev.model);
                            let rev_label = live_by_name
                                .get(rev.provider.as_str())
                                .and_then(|entry| entry.label())
                                .map(ToOwned::to_owned);
                            (
                                Some(json!({
                                    "provider": rev.provider,
                                    "model": rev.model,
                                    "family": rev_family,
                                    "label": rev_label,
                                    "independence": ind.as_str(),
                                })),
                                None,
                            )
                        }
                        Err(err) => (None, Some(err.to_string())),
                    };
                    let require_other_family = policy
                        .advisor_policy
                        .as_ref()
                        .map(|p| p.require_other_family)
                        .unwrap_or(true);
                    let (adv_val, adv_err) = match policy.select_advisor(
                        prefs,
                        &available_set,
                        &cooldown_set,
                        &coder,
                        coder_family.as_deref(),
                        require_other_family,
                    ) {
                        Ok((adv, ind)) => {
                            let adv_family = policy.model_family_for(&adv.provider, &adv.model);
                            let adv_label = live_by_name
                                .get(adv.provider.as_str())
                                .and_then(|entry| entry.label())
                                .map(ToOwned::to_owned);
                            (
                                Some(json!({
                                    "provider": adv.provider,
                                    "model": adv.model,
                                    "family": adv_family,
                                    "label": adv_label,
                                    "independence": ind.as_str(),
                                })),
                                None,
                            )
                        }
                        Err(err) => (None, Some(err.to_string())),
                    };
                    (
                        Some(coder_json),
                        None,
                        rev_val,
                        rev_err,
                        adv_val,
                        adv_err,
                        recon_val,
                        recon_err,
                    )
                }
                Err(err) => (
                    None,
                    Some(err.to_string()),
                    None,
                    None,
                    None,
                    None,
                    recon_val,
                    recon_err,
                ),
            }
        };

        let builder_providers: Vec<Value> = live_list
            .iter()
            .filter(|p| {
                p.is_available()
                    || p.effective_status() == "error"
                    || p.provider.starts_with(crate::config::ISOLATED_PREFIX)
                    || policy.providers.contains_key(&p.provider)
            })
            .map(|p| {
                let isolated = p.provider.starts_with(crate::config::ISOLATED_PREFIX)
                    || policy.providers.contains_key(&p.provider);
                let status = p.effective_status();
                let error_detail = p.error_detail().map(ToOwned::to_owned).or_else(|| {
                    (status == "error").then(|| {
                        "Provider reported status=error in Paseo; inspect `paseo provider ls` or credentials."
                            .to_owned()
                    })
                });
                json!({
                    "provider": p.provider,
                    "label": p.label(),
                    "status": status,
                    "available": p.is_available(),
                    "isolated": isolated,
                    "error_detail": error_detail,
                })
            })
            .collect();

        let enrolled: Vec<String> = enrolled_set.into_iter().collect();
        let advisor_policy_json = policy.advisor_policy.as_ref().map(|ap| {
            json!({
                "enabled": ap.enabled,
                "max_calls": ap.max_calls,
                "require_other_family": ap.require_other_family,
                "checkpoints": ap.checkpoints.iter().map(|c| c.as_str()).collect::<Vec<_>>(),
            })
        });
        let recon_policy_json = policy.recon_policy.as_ref().map(|rp| {
            json!({
                "enabled": rp.enabled,
                "run_on_small_first_attempt": rp.run_on_small_first_attempt,
                "min_first_attempt_instructions_chars": rp.min_first_attempt_instructions_chars,
            })
        });
        json!({
            "revision": prefs.revision,
            "order": prefs.order,
            "disabled": prefs.disabled,
            "coder": prefs.coder,
            "reviewer": prefs.reviewer,
            "advisor": prefs.advisor,
            "recon": prefs.recon,
            "enrolled": enrolled,
            "cooldowns": cooldowns,
            "models": prefs.models,
            "review_models": prefs.review_models,
            "catalog_providers": catalog_providers,
            "pinned_models": pinned_models,
            "catalog_models": catalog_models,
            "provider_info": provider_info,
            "effective_coder": effective_coder,
            "effective_coder_error": effective_coder_error,
            "effective_reviewer": effective_reviewer,
            "effective_reviewer_error": effective_reviewer_error,
            "effective_advisor": effective_advisor,
            "effective_advisor_error": effective_advisor_error,
            "advisor_policy": advisor_policy_json,
            "effective_recon": effective_recon,
            "effective_recon_error": effective_recon_error,
            "recon_policy": recon_policy_json,
            "builder_providers": builder_providers,
        })
    }

    /// Advisory only. Launch repeats these checks and must still acquire the permit.
    pub async fn eval_blocker(&self) -> Result<Option<EvalBlocker>, order_up_core::OrderUpError> {
        let hold = self
            .deps
            .db
            .setting_value("execution_hold")
            .await
            .map_err(|e| order_up_core::OrderUpError::Database(e.to_string()))?;
        if let Some(hold) =
            hold.filter(|value| value.get("enabled").and_then(Value::as_bool) == Some(true))
        {
            let reason = hold
                .get("reason")
                .and_then(Value::as_str)
                .unwrap_or("Execution is on hold.");
            return Ok(Some(EvalBlocker::ExecutionHold(reason.to_owned())));
        }
        let config = self.config();
        if config.runtime == order_up_core::config::RuntimeMode::Remote {
            // Fail closed on a misplaced local reservation guard, without spawning it.
            if config.builder_slot_helper.is_some() {
                return Ok(Some(EvalBlocker::RemoteBuilderHelper));
            }
        } else if is_builder_reserved(config.builder_slot_helper.as_deref()).await {
            return Ok(Some(EvalBlocker::BuilderReserved));
        }
        Ok(self
            .eval_run_active
            .load(Ordering::Acquire)
            .then_some(EvalBlocker::RunInProgress))
    }

    /// Bounded grace window given to an in-flight eval/benchmark worker after
    /// controller shutdown cancels its token before aborting it and persisting
    /// a terminal `failed` record. Review eval receives its full teardown budget
    /// (`reviewer_eval::EVAL_TEARDOWN_GRACE`, 45s) plus headroom to finish
    /// archiving Paseo agents/workspaces/projects and returning its terminal record.
    const BENCHMARK_SHUTDOWN_GRACE: Duration = Duration::from_secs(15);
    const REVIEW_EVAL_SHUTDOWN_HEADROOM: Duration = Duration::from_secs(15);

    fn eval_shutdown_grace(kind: EvalKind) -> Duration {
        match kind {
            EvalKind::ReviewEval => {
                crate::reviewer_eval::EVAL_TEARDOWN_GRACE + Self::REVIEW_EVAL_SHUTDOWN_HEADROOM
            }
            EvalKind::Benchmark => Self::BENCHMARK_SHUTDOWN_GRACE,
        }
    }

    /// Spawn a supervised single-flight eval/benchmark task inside `TickState::eval_run_tasks`
    /// with a linked cancellation token so controller shutdown cancels, bounds cleanup grace,
    /// and joins the worker instead of detaching it. Initial row persistence runs under
    /// supervisor ownership so cancelling the caller mid-handoff never strands a `running` row.
    async fn spawn_supervised_eval_run<F, Fut>(
        &self,
        run_id: String,
        label: &'static str,
        initial: RecordEvalRunRequest,
        guard: EvalRunGuard,
        make_worker: F,
    ) -> std::result::Result<EvalRunRecord, order_up_core::OrderUpError>
    where
        F: FnOnce(CancellationToken) -> Fut + Send + 'static,
        Fut: std::future::Future<Output = Result<RecordEvalRunRequest>> + Send + 'static,
    {
        let grace = Self::eval_shutdown_grace(initial.kind);
        self.spawn_supervised_eval_run_with_grace(run_id, label, initial, guard, grace, make_worker)
            .await
    }

    async fn spawn_supervised_eval_run_with_grace<F, Fut>(
        &self,
        run_id: String,
        label: &'static str,
        initial: RecordEvalRunRequest,
        guard: EvalRunGuard,
        shutdown_grace: Duration,
        make_worker: F,
    ) -> std::result::Result<EvalRunRecord, order_up_core::OrderUpError>
    where
        F: FnOnce(CancellationToken) -> Fut + Send + 'static,
        Fut: std::future::Future<Output = Result<RecordEvalRunRequest>> + Send + 'static,
    {
        let (created_tx, created_rx) = tokio::sync::oneshot::channel();
        {
            let mut st = self.lock_tick_state();
            while let Some(res) = st.eval_run_tasks.try_join_next() {
                if let Err(err) = res {
                    if !err.is_cancelled() {
                        tracing::error!(error = %err, "order-up: completed eval task panicked");
                    }
                }
            }
            if self.is_shutting_down() {
                drop(guard);
                return Err(order_up_core::OrderUpError::Conflict(
                    "controller is shutting down".to_owned(),
                ));
            }
            let cancel = CancellationToken::new();
            st.eval_run_cancel = Some(cancel.clone());

            let controller = self.clone();
            st.eval_run_tasks.spawn(async move {
                let _guard = guard;
                let created_row = match controller.deps.db.record_eval_run(initial.clone()).await {
                    Ok(row) => row,
                    Err(err) => {
                        let _ = created_tx
                            .send(Err(order_up_core::OrderUpError::Database(err.to_string())));
                        return;
                    }
                };
                let _ = created_tx.send(Ok(created_row));

                let make_failed = |message: String| {
                    let mut failed = initial.clone();
                    failed.status = EvalRunStatus::Failed;
                    failed.error_message = Some(message);
                    failed.finished_at = Some(format_utc_seconds(controller.deps.db.now()));
                    failed
                };

                let resolve_outcome =
                    |outcome: Option<
                        std::result::Result<Result<RecordEvalRunRequest>, tokio::task::JoinError>,
                    >| match outcome {
                        Some(Ok(Ok(record))) => record,
                        Some(Ok(Err(err))) => make_failed(format!("{err:#}")),
                        Some(Err(join_err)) => make_failed(format!(
                            "{label} worker terminated abnormally: {join_err}"
                        )),
                        None => make_failed(format!("{label} worker exited without result")),
                    };

                let final_record = if cancel.is_cancelled() {
                    make_failed("Controller is shutting down".to_owned())
                } else {
                    let mut worker_set = tokio::task::JoinSet::new();
                    worker_set.spawn(make_worker(cancel.clone()));
                    tokio::select! {
                        res = worker_set.join_next() => resolve_outcome(res),
                        () = cancel.cancelled() => {
                            match tokio::time::timeout(shutdown_grace, worker_set.join_next()).await {
                                Ok(res) => resolve_outcome(res),
                                Err(_elapsed) => {
                                    tracing::warn!(
                                        eval_run_id = %run_id,
                                        grace_ms = shutdown_grace.as_millis() as u64,
                                        "{label} worker did not exit within shutdown grace; aborting"
                                    );
                                    worker_set.abort_all();
                                    let _ = worker_set.join_next().await;
                                    make_failed(format!(
                                        "{label} aborted during controller shutdown"
                                    ))
                                }
                            }
                        }
                    }
                };

                if let Err(err) = crate::retry_idempotent_write(|| {
                    controller.deps.db.record_eval_run(final_record.clone())
                })
                .await
                {
                    tracing::warn!(
                        eval_run_id = %run_id,
                        error = %err,
                        "failed to persist terminal {label} record"
                    );
                }
            });
        }

        created_rx.await.map_err(|_| {
            order_up_core::OrderUpError::Database(format!(
                "{label} supervisor exited before persisting initial row"
            ))
        })?
    }

    pub async fn benchmark_verifier_blocker(&self) -> Option<EvalBlocker> {
        // The replay runner stages a local Git bundle. Neither forge checks nor
        // sandbox claims can fetch those unpublished commits by repository and SHA.
        if self.config().runtime == order_up_core::config::RuntimeMode::Remote {
            return Some(EvalBlocker::RemoteBundleUnsupported);
        }
        (!self.verifier_ready().await).then_some(EvalBlocker::VerifierUnavailable)
    }

    /// Launches an on-demand `review_eval` or `benchmark` run asynchronously with single-flight
    /// admission control, immediately persisting a `running` row in `eval_runs` (`LAB-143`).
    pub async fn launch_eval_run(
        &self,
        req: LaunchEvalRequest,
        benchmark_dirs: &[PathBuf],
    ) -> std::result::Result<EvalRunRecord, order_up_core::OrderUpError> {
        Self::ensure_direct_queue_allowed()
            .map_err(|err| order_up_core::OrderUpError::Forbidden(err.to_string()))?;
        let kind = EvalKind::parse(&req.kind).ok_or_else(|| {
            order_up_core::OrderUpError::InvalidInput(format!(
                "invalid eval kind `{}` (expected `review_eval` or `benchmark`)",
                req.kind
            ))
        })?;

        if let Some(blocker) = self.eval_blocker().await? {
            return Err(blocker.conflict());
        }
        let guard = EvalRunGuard::try_acquire(&self.eval_run_active)
            .ok_or_else(|| EvalBlocker::RunInProgress.conflict())?;
        if self.is_shutting_down() {
            return Err(order_up_core::OrderUpError::Conflict(
                "controller is shutting down".to_owned(),
            ));
        }

        let run_id = Uuid::new_v4().to_string();
        let now_stamp = format_utc_seconds(self.deps.db.now());

        match kind {
            EvalKind::ReviewEval => {
                let baseline_provider = req
                    .baseline_provider
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty() && !s.starts_with('-'))
                    .ok_or_else(|| {
                        order_up_core::OrderUpError::InvalidInput(
                            "baseline_provider is required for review_eval".to_owned(),
                        )
                    })?
                    .to_owned();
                let baseline_model = req
                    .baseline_model
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| crate::config::is_valid_model_id(s))
                    .ok_or_else(|| {
                        order_up_core::OrderUpError::InvalidInput(
                            "valid baseline_model is required for review_eval".to_owned(),
                        )
                    })?
                    .to_owned();
                let challenger_provider = req
                    .challenger_provider
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty() && !s.starts_with('-'))
                    .ok_or_else(|| {
                        order_up_core::OrderUpError::InvalidInput(
                            "challenger_provider is required for review_eval".to_owned(),
                        )
                    })?
                    .to_owned();
                let challenger_model = req
                    .challenger_model
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| crate::config::is_valid_model_id(s))
                    .ok_or_else(|| {
                        order_up_core::OrderUpError::InvalidInput(
                            "valid challenger_model is required for review_eval".to_owned(),
                        )
                    })?
                    .to_owned();
                let repeats = req.repeats.unwrap_or(1);
                if !(1..=10).contains(&repeats) {
                    return Err(order_up_core::OrderUpError::InvalidInput(
                        "repeats must be between 1 and 10".to_owned(),
                    ));
                }
                let case_id = req
                    .case_id
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(ToOwned::to_owned);
                if let Some(ref cid) = case_id {
                    let catalog = crate::reviewer_eval::catalog();
                    if !catalog.cases.iter().any(|c| &c.id == cid) {
                        return Err(order_up_core::OrderUpError::InvalidInput(format!(
                            "unknown review_eval case_id `{cid}`"
                        )));
                    }
                }
                let challenger_instructions = req
                    .challenger_instructions
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(ToOwned::to_owned);
                if challenger_instructions
                    .as_deref()
                    .is_some_and(|s| s.len() > 8_192)
                {
                    return Err(order_up_core::OrderUpError::InvalidInput(
                        "challenger_instructions exceeds 8192 bytes".to_owned(),
                    ));
                }

                let catalog = crate::reviewer_eval::catalog();
                let title = format!(
                    "{baseline_provider}/{baseline_model} vs {challenger_provider}/{challenger_model}"
                );
                let initial = RecordEvalRunRequest {
                    id: Some(run_id.clone()),
                    kind: EvalKind::ReviewEval,
                    suite_slug: catalog.suite_slug,
                    suite_version: Some(catalog.version.to_string()),
                    suite_hash: Some(catalog.suite_hash),
                    title: title.clone(),
                    status: EvalRunStatus::Running,
                    trigger_source: "api".to_owned(),
                    baseline_provider: Some(baseline_provider.clone()),
                    baseline_model: Some(baseline_model.clone()),
                    challenger_provider: Some(challenger_provider.clone()),
                    challenger_model: Some(challenger_model.clone()),
                    target_id: None,
                    repository: None,
                    repeats: repeats as i64,
                    total_trials: 0,
                    passed_trials: 0,
                    failed_trials: 0,
                    error_trials: 0,
                    false_holds: 0,
                    defects_passed: 0,
                    blocker_misses: 0,
                    total_elapsed_ms: 0,
                    total_tokens: 0,
                    summary_json: json!({ "case_filter": case_id }),
                    error_message: None,
                    created_at: Some(now_stamp.clone()),
                    finished_at: None,
                    trials: Vec::new(),
                };
                let params = crate::reviewer_eval::ReviewEvalParams {
                    baseline_provider,
                    baseline_model,
                    challenger_provider,
                    challenger_model,
                    repeats,
                    case_id,
                    challenger_instructions,
                };
                let worker_controller = self.clone();
                let worker_run_id = run_id.clone();
                self.spawn_supervised_eval_run(
                    run_id,
                    "Review eval",
                    initial,
                    guard,
                    move |cancel| async move {
                        crate::reviewer_eval::execute_controller_review_eval(
                            Arc::clone(&worker_controller.deps.paseo),
                            &params,
                            worker_run_id,
                            worker_controller.config(),
                            &cancel,
                        )
                        .await
                        .map(|execution| execution.record)
                    },
                )
                .await
            }
            EvalKind::Benchmark => {
                let slug = req
                    .suite_slug
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .unwrap_or("order-up-core");
                if !crate::benchmark::spec::is_valid_slug(slug) {
                    return Err(order_up_core::OrderUpError::InvalidInput(format!(
                        "invalid benchmark suite_slug `{slug}`"
                    )));
                }
                let policy = self.deps.config.load_agent_policy();
                let suite_path = benchmark_dirs
                    .iter()
                    .find_map(|dir| {
                        let direct = dir.join(slug);
                        if direct.is_dir() {
                            Some(direct)
                        } else if dir.file_name().and_then(|n| n.to_str()) == Some(slug)
                            && dir.is_dir()
                        {
                            Some(dir.clone())
                        } else {
                            None
                        }
                    })
                    .ok_or_else(|| {
                        order_up_core::OrderUpError::NotFound(format!(
                            "benchmark suite `{slug}` not found in configured benchmark directories"
                        ))
                    })?;
                let suite =
                    crate::benchmark::spec::LoadedSuite::load(&suite_path, Some(policy.as_ref()))
                        .map_err(|e| order_up_core::OrderUpError::InvalidInput(format!("{e:#}")))?;

                // Resolve benchmark repository exclusively through controller's configured
                // target registry (never accept arbitrary caller-supplied filesystem paths).
                let target_id = req
                    .target_id
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .or(suite.spec.default_target.as_deref())
                    .ok_or_else(|| {
                        order_up_core::OrderUpError::InvalidInput(
                            "target_id is required when suite has no default_target".to_owned(),
                        )
                    })?
                    .to_owned();
                let policy = self.deps.config.load_agent_policy_for_target(&target_id);
                if let Err(err) = crate::benchmark::runner::validate_suite_data_tier(
                    &suite.spec.defaults,
                    &suite.spec.profiles,
                    &policy,
                    &target_id,
                ) {
                    return Err(order_up_core::OrderUpError::InvalidInput(err.to_string()));
                }
                let configured_repo = self
                    .deps
                    .config
                    .benchmark_repository_path(&target_id)
                    .ok_or_else(|| {
                        order_up_core::OrderUpError::InvalidInput(format!(
                            "target_id `{target_id}` is not configured in controller repositories"
                        ))
                    })?;
                if let Some(blocker) = self.benchmark_verifier_blocker().await {
                    return Err(blocker.conflict());
                }
                let repo_path = std::fs::canonicalize(configured_repo).map_err(|err| {
                    order_up_core::OrderUpError::InvalidInput(format!(
                        "configured repository for target `{target_id}` cannot be resolved: {err}"
                    ))
                })?;
                if !repo_path.is_dir() {
                    return Err(order_up_core::OrderUpError::InvalidInput(format!(
                        "configured repository for target `{target_id}` is not a directory"
                    )));
                }
                let git_check = tokio::process::Command::new("git")
                    .arg("-C")
                    .arg(&repo_path)
                    .args(["rev-parse", "--git-dir"])
                    .output()
                    .await
                    .map_err(|err| {
                        order_up_core::OrderUpError::InvalidInput(format!(
                            "failed to validate Git repository for target `{target_id}`: {err}"
                        ))
                    })?;
                if !git_check.status.success() {
                    return Err(order_up_core::OrderUpError::InvalidInput(format!(
                        "configured repository for target `{target_id}` is not a valid Git repository"
                    )));
                }
                let registry = self.deps.config.load_registry();
                let resolved_repository = registry
                    .targets
                    .get(&target_id)
                    .map(|t| t.repository.clone())
                    .or_else(|| suite.spec.default_repository.clone());
                let repeats = req.repeats.unwrap_or(suite.spec.defaults.repeats);
                if !(1..=5).contains(&repeats) {
                    return Err(order_up_core::OrderUpError::InvalidInput(
                        "benchmark repeats must be between 1 and 5".to_owned(),
                    ));
                }
                if let Some(ma) = req.max_attempts {
                    if !(1..=3).contains(&ma) {
                        return Err(order_up_core::OrderUpError::InvalidInput(
                            "max_attempts must be between 1 and 3".to_owned(),
                        ));
                    }
                }

                let prompts_dir = self
                    .deps
                    .config
                    .projects_file
                    .as_ref()
                    .and_then(|p| p.parent())
                    .map(|dir| dir.join("prompts"))
                    .filter(|p| p.is_dir())
                    .unwrap_or_else(|| PathBuf::from("kitchen/prompts"));
                let opts = crate::benchmark::runner::BenchmarkRunOptions {
                    repo_path,
                    prompts_dir,
                    types_dir: self.deps.config.types_dir.clone(),
                    projects_file: self.deps.config.projects_file.clone(),
                    inputs_dir: Some(self.deps.inputs_dir.to_path_buf()),
                    work_root: None,
                    profile_filter: req.profile_filter,
                    task_filter: req.task_filter,
                    repeats_override: req.repeats,
                    max_attempts_override: req.max_attempts,
                    run_review_override: req.run_review,
                    poll_interval: Duration::from_secs(2),
                    code_intel_db: None,
                };

                let title = format!(
                    "{} ({} profiles × {} tasks)",
                    suite.spec.name,
                    suite.spec.profiles.len(),
                    suite.tasks.len()
                );
                let (suite_version, suite_hash) = crate::benchmark::suite_identity(&suite);
                let initial = RecordEvalRunRequest {
                    id: Some(run_id.clone()),
                    kind: EvalKind::Benchmark,
                    suite_slug: suite.spec.slug.clone(),
                    suite_version: Some(suite_version),
                    suite_hash: Some(suite_hash),
                    title,
                    status: EvalRunStatus::Running,
                    trigger_source: "api".to_owned(),
                    baseline_provider: suite
                        .spec
                        .profiles
                        .first()
                        .map(|p| p.coder.provider.clone()),
                    baseline_model: suite.spec.profiles.first().map(|p| p.coder.model.clone()),
                    challenger_provider: suite
                        .spec
                        .profiles
                        .get(1)
                        .map(|p| p.coder.provider.clone()),
                    challenger_model: suite.spec.profiles.get(1).map(|p| p.coder.model.clone()),
                    target_id: Some(target_id.clone()),
                    repository: resolved_repository.clone(),
                    repeats: repeats as i64,
                    total_trials: 0,
                    passed_trials: 0,
                    failed_trials: 0,
                    error_trials: 0,
                    false_holds: 0,
                    defects_passed: 0,
                    blocker_misses: 0,
                    total_elapsed_ms: 0,
                    total_tokens: 0,
                    summary_json: json!({
                        "suite_name": suite.spec.name,
                    }),
                    error_message: None,
                    created_at: Some(now_stamp.clone()),
                    finished_at: None,
                    trials: Vec::new(),
                };
                let worker_controller = self.clone();
                let worker_run_id = run_id.clone();
                let worker_target_id = target_id.clone();
                let worker_repository = resolved_repository.clone();
                self.spawn_supervised_eval_run(
                    run_id,
                    "Benchmark",
                    initial,
                    guard,
                    move |cancel| async move {
                        crate::benchmark::runner::run_suite(
                            &suite,
                            &opts,
                            &policy,
                            worker_controller.deps.paseo.clone(),
                            worker_controller.deps.verifier.clone(),
                            cancel,
                        )
                        .await
                        .map(|report| {
                            crate::benchmark::report_to_eval_record(
                                &suite,
                                &report,
                                Some(worker_run_id),
                                "api",
                                Some(&worker_target_id),
                                worker_repository.as_deref(),
                            )
                        })
                    },
                )
                .await
            }
        }
    }

    async fn enrich_runs_json(&self, runs: &[order_up_core::model::RunRow]) -> Result<Vec<Value>> {
        if runs.is_empty() {
            return Ok(Vec::new());
        }
        let budgets = self.deps.db.retry_budgets(self.retry_limits()).await?;
        let mut questions = if runs.iter().any(|run| run.stage == "needs_you") {
            order_up_db::paseo_threads::inbox_questions(self.deps.db.readers(), self.owner())
                .await?
        } else {
            HashMap::new()
        };
        let assignments = self
            .deps
            .db
            .run_provider_assignments()
            .await
            .unwrap_or_default();
        let assignments_by_key: HashMap<(&str, i64), _> = if assignments.is_empty() {
            HashMap::new()
        } else {
            assignments
                .iter()
                .map(|((id, att), assign)| ((id.as_str(), *att), assign))
                .collect()
        };
        Ok(runs
            .iter()
            .map(|run| {
                let mut v = serde_json::to_value(run).unwrap_or(Value::Null);
                v["canRetry"] = json!(budgets.can_retry(run));
                v["attemptLabel"] = json!(budgets.label(run));
                v["fixRound"] = json!(budgets.for_run(&run.id).revisions);
                if run.stage == "needs_you" {
                    if let Some(question) = questions.remove(&(run.id.clone(), run.attempt)) {
                        v["inbox_question"] = json!(question);
                    }
                }
                if let (Some(obj), Some(assign)) = (
                    v.as_object_mut(),
                    assignments_by_key
                        .get(&(run.id.as_str(), run.attempt))
                        .copied(),
                ) {
                    if let Some(ref p) = assign.coder_provider {
                        obj.insert("coder_provider".into(), json!(p));
                    }
                    if let Some(ref m) = assign.coder_model {
                        obj.insert("coder_model".into(), json!(m));
                    }
                    if let Some(ref p) = assign.reviewer_provider {
                        obj.insert("reviewer_provider".into(), json!(p));
                    }
                    if let Some(ref m) = assign.reviewer_model {
                        obj.insert("reviewer_model".into(), json!(m));
                    }
                }
                v
            })
            .collect())
    }

    fn enrich_issue_json(
        &self,
        issue: &Issue,
        include_can_clear: bool,
        chats: &[PaseoDecisionChat],
    ) -> Value {
        let calls = self.decision_calls(issue, chats);
        let mut v = serde_json::to_value(issue).unwrap_or(Value::Null);
        if let Some(obj) = v.as_object_mut() {
            obj.insert(
                "needs_owner".into(),
                json!(issue_needs_owner(issue, &self.deps.config.owner)),
            );
            if obj.get("description").is_none_or(Value::is_null) {
                obj.insert("description".into(), json!(""));
            }
            if obj.get("seq").is_none_or(Value::is_null) {
                obj.insert("seq".into(), json!(0));
            }
            if let Some(waits) = obj.get_mut("waits").and_then(Value::as_array_mut) {
                let owner = self.deps.config.owner.as_str();
                for (wait, record) in waits.iter_mut().zip(&issue.waits) {
                    if let Some(w) = wait.as_object_mut() {
                        if w.get("kind").is_none_or(Value::is_null) {
                            w.insert("kind".into(), json!("user"));
                        }
                        if w.get("note").is_none_or(Value::is_null) {
                            w.insert("note".into(), json!(""));
                        }
                        if w.get("state").is_none_or(Value::is_null) {
                            w.insert("state".into(), json!("holding"));
                        }
                        // Tracker extensions are flattened. Only the controller may bind
                        // an owner question to a delivered Paseo conversation.
                        for key in [
                            "paseo_decision",
                            "paseo_decision_closed",
                            "paseo_agent_id",
                            "decision_question",
                        ] {
                            w.remove(key);
                        }
                        let owns = !owner.is_empty() && record.username.as_deref() == Some(owner);
                        w.insert("owner_wait".into(), json!(owns));
                        if let Some((wait_id, _)) = decision_chat::decision_wait(record, owner) {
                            let call = calls.iter().find(|call| call.wait_id == wait_id);
                            if let Some(call) = call {
                                w.insert("decision_question".into(), json!(call.question));
                            }
                            w.insert("paseo_decision".into(), json!(true));
                            w.insert("paseo_decision_closed".into(), json!(call.is_none()));
                            w.insert(
                                "paseo_agent_id".into(),
                                json!(call
                                    .filter(|call| call.delivered)
                                    .and_then(|call| call.agent_id)),
                            );
                            w.insert("note".into(), json!(""));
                        }
                        if include_can_clear {
                            w.insert("can_clear".into(), json!(owns));
                        }
                    }
                }
            }
        }
        v
    }

    async fn rpc_snapshot(&self) -> Result<Value> {
        let projects = self.deps.tracker.projects().await?;
        let issues = self.deps.tracker.issues().await?;
        let all_runs = self.deps.db.read_handle().all_runs().await?;
        let health = self.health().await;
        let stored_sched = self.deps.db.setting_value("schedule").await?;
        let sched_obj: TriageSchedule = stored_sched
            .and_then(|v| serde_json::from_value(v).ok())
            .unwrap_or_default();
        let schedule = serde_json::to_value(sched_obj)?;
        let builder_watcher = serde_json::to_value(self.load_builder_watcher_state().await)?;
        let expediter = if self.expediter_mode() == order_up_core::expediter::ExpediterMode::Off {
            Some(json!({ "disabled": true, "mode": "off" }))
        } else {
            self.deps.db.read_handle().expediter_status_json().await?
        };
        let policy = self.deps.config.load_agent_policy();
        let stored_agents = self.deps.db.setting_value("agents").await?;
        let prefs = policy.effective_preferences(stored_agents.as_ref());
        let enriched_agents = self.enriched_agents_json(&policy, &prefs, false).await;
        let enriched_runs = self.enrich_runs_json(&all_runs).await?;
        let registry = self.deps.config.load_registry();
        let default_project = self
            .deps
            .config
            .default_task_project
            .as_deref()
            .or_else(|| (projects.len() == 1).then(|| projects[0].identifier.as_str()));
        let default_project_id = default_project
            .and_then(|ident| projects.iter().find(|p| p.identifier == ident))
            .map(|p| p.id);

        let projects_json: Vec<Value> = projects
            .iter()
            .map(|p| {
                json!({
                    "id": p.id,
                    "identifier": p.identifier,
                    "name": p.name.as_deref().unwrap_or(&p.identifier),
                })
            })
            .collect();

        let chats = self.deps.db.read_handle().paseo_decision_chats().await?;
        let enriched_issues: Vec<Value> = issues
            .iter()
            .map(|i| self.enrich_issue_json(i, false, &chats))
            .collect();

        let targets: Vec<Value> = registry
            .targets
            .iter()
            .map(|(id, p)| {
                json!({
                    "id": id,
                    "name": p.name,
                    "project": p.project,
                    "repository": p.repository,
                    "branch": p.branch,
                    "status_context": p.status_context,
                    "manifest": p.manifest,
                    "signoff": p.signoff,
                    "merge_method": p.effective_merge_method().as_str(),
                    "post_review_comment": p.post_review_comment,
                    "auto_open_pr": p.auto_open_pr,
                    "deployment": p.deployment,
                    "stages": [],
                })
            })
            .collect();

        Ok(json!({
            "projects": projects_json,
            "inbox": { "default_project_id": default_project_id },
            "issues": enriched_issues,
            "runs": enriched_runs,
            "schedule": schedule,
            "builder_watcher": builder_watcher,
            "expediter": expediter,
            "health": {
                "worker_ready": health.worker_ready,
                "controller_live": health.controller_live,
                "message": health.message,
            },
            "agents": enriched_agents,
            "targets": targets,
        }))
    }

    async fn rpc_detail(&self, request: &crate::rpc::DetailRpcRequest) -> Result<Value> {
        let issue_id = request.issue_id;
        let issue = self.deps.tracker.issue(issue_id, None).await?;
        let comments = self.deps.tracker.comments(issue.id, 50).await?;
        let chats = self.deps.db.read_handle().paseo_decision_chats().await?;
        let enriched_issue = self.enrich_issue_json(&issue, true, &chats);
        let runs = self.deps.db.read_handle().runs_for_issue(issue_id).await?;
        let log = runs
            .first()
            .and_then(|r| {
                read_log_tail(
                    &self
                        .deps
                        .config
                        .state
                        .join("logs")
                        .join(format!("{}.log", r.id)),
                    20_000,
                )
            })
            .unwrap_or_default();
        let enriched_runs = self.enrich_runs_json(&runs).await?;
        Ok(json!({
            "issue": enriched_issue,
            "comments": comments,
            "runs": enriched_runs,
            "log": log,
        }))
    }

    /// Build the order up decision-board snapshot (`GET /api/v1/board`)
    /// matching `plugin/shared/decisions.ts::board`.
    pub async fn board_snapshot(&self) -> Result<Value> {
        let now = self.deps.db.now();
        let now_unix = now.unix_timestamp() as f64;
        let observed = format_utc_seconds(now);
        let overview = self.deps.db.read_handle().runs_overview(now_unix).await?;
        let monitoring = self
            .deps
            .config
            .monitoring_file
            .as_deref()
            .and_then(|p| crate::monitoring::load_monitoring_config(p).ok());
        let dashboards = monitoring
            .as_ref()
            .map(|m| m.dashboards.clone())
            .unwrap_or_default();
        let intake_monitors: Vec<Value> = monitoring
            .as_ref()
            .map(|m| {
                m.monitors
                    .values()
                    .map(|spec| json!({ "name": spec.name, "project": spec.project }))
                    .collect()
            })
            .unwrap_or_default();

        let (issues_res, projects_res) =
            tokio::join!(self.deps.tracker.issues(), self.deps.tracker.projects());
        let (issues, warning) = match issues_res {
            Ok(list) => (list, None),
            Err(err) => (
                Vec::new(),
                Some(format!("Tracker snapshot unavailable: {err}")),
            ),
        };
        let incident_projects: Vec<String> = projects_res
            .map(|ps| ps.into_iter().map(|p| p.identifier).collect())
            .unwrap_or_else(|_| vec![self.deps.config.report_project.clone()]);

        let mut run_by_ident: BTreeMap<&str, _> = BTreeMap::new();
        for run in &overview.runs {
            run_by_ident.entry(run.identifier.as_str()).or_insert(run);
        }

        let mut nodes: Vec<Value> = Vec::new();
        let mut active_keys = Vec::new();
        let mut call_keys = Vec::new();
        let mut all_keys = Vec::new();
        let mut done_count = 0usize;
        let chats = self.deps.db.read_handle().paseo_decision_chats().await?;

        for issue in &issues {
            let run = run_by_ident.get(issue.identifier.as_str()).copied();
            let is_report = crate::monitoring::TRIAGE_TITLES
                .iter()
                .any(|prefix| issue.title.starts_with(prefix));
            let is_incident = issue.labels.iter().any(|l| l == "incident");
            let kind = if is_report {
                Some("report")
            } else if is_incident {
                Some("incident")
            } else {
                None
            };
            let decision_calls = self.decision_calls(issue, &chats);
            let status = if !decision_calls.is_empty() {
                "needs_call"
            } else if let Some(r) = run {
                r.status.as_str()
            } else if issue_needs_owner(issue, &self.deps.config.owner) {
                "needs_call"
            } else {
                match issue.status.as_str() {
                    "done" => "done",
                    "cancelled" => "cancelled",
                    "active" => "active",
                    _ => "planned",
                }
            };
            if status == "done" {
                done_count += 1;
            }
            if status == "active" {
                active_keys.push(issue.identifier.clone());
            } else if status == "needs_call" {
                call_keys.push(issue.identifier.clone());
            }
            all_keys.push(issue.identifier.clone());

            let mut node = json!({
                "key": issue.identifier,
                "label": issue.identifier,
                "title": issue.title,
                "status": status,
                "issueRef": issue.identifier,
                "issueId": issue.id,
                "detail": issue.description.as_deref().unwrap_or_default(),
                "requires": [],
                "children": [],
            });
            if !decision_calls.is_empty() {
                node["decisionCalls"] = json!(decision_calls);
            }
            if let Some(k) = kind {
                node["kind"] = json!(k);
            }
            if let Some(r) = run {
                node["run"] = json!(r.id);
                if let Some(ref pr) = r.pr_url {
                    node["prUrl"] = json!(pr);
                }
                if let Some(ref w) = r.worker {
                    node["worker"] = serde_json::to_value(w)?;
                }
            }
            nodes.push(node);
        }

        let stream_status = if !call_keys.is_empty() {
            "needs_call"
        } else if !active_keys.is_empty() {
            "active"
        } else {
            "planned"
        };
        let total = nodes.len();
        let mut doc = json!({
            "plan": format!("{}-PLAN-1", self.deps.config.report_project),
            "observed": observed,
            "done": done_count,
            "total": total,
            "dashboards": dashboards,
            "intakeMonitors": intake_monitors,
            "incidentProjects": incident_projects,
            "streams": [{
                "key": "order-up",
                "title": "order up workstreams",
                "status": stream_status,
                "keys": all_keys,
                "activeKeys": active_keys,
                "callKeys": call_keys,
            }],
            "nodes": nodes,
        });
        if let Some(warn) = warning {
            doc["warning"] = json!(warn);
            doc["roadmapStale"] = json!(true);
        }
        Ok(doc)
    }

    /// Promote a watch finding into Lific (`POST /api/v1/intake`)
    /// with an atomic receipt file under `<home>/.local/state/order-up/intake/`.
    pub async fn promote_intake(&self, req: Value) -> Result<Value> {
        let reading = req_str(&req, "reading")?;
        let evidence_id = req_str(&req, "evidenceId")?;
        let report = req_str(&req, "report")?;
        let project = req_str(&req, "project")?;
        let title = req_str(&req, "title")?;
        let evidence = req_str(&req, "evidence")?;
        let existing = req.get("existing").and_then(Value::as_str);

        let key = reading
            .strip_prefix("reading:")
            .filter(|h| h.len() == 64 && h.bytes().all(|b| b.is_ascii_hexdigit()))
            .ok_or_else(|| anyhow!("Unknown finding"))?;

        let projects = self.deps.tracker.projects().await?;
        let proj = projects
            .iter()
            .find(|p| p.identifier == project)
            .ok_or_else(|| anyhow!("The monitor project is unavailable"))?;

        let intake_dir = std::env::var_os("HOME")
            .map(|h| PathBuf::from(h).join(".local/state/order-up/intake"))
            .unwrap_or_else(|| self.deps.config.state.join("intake"));
        std::fs::create_dir_all(&intake_dir)?;
        let receipt_path = intake_dir.join(format!("{key}.json"));
        let marker = format!("<!-- order-up-{reading}-{evidence_id} -->");

        let identifier = if let Some(existing_id) = existing {
            let resolved = self.deps.tracker.resolve(existing_id).await?;
            let issue_id = resolved
                .get("id")
                .and_then(Value::as_i64)
                .ok_or_else(|| anyhow!("Incident `{existing_id}` not found"))?;
            let _ = self.deps.tracker.link(existing_id, report).await;
            self.deps
                .tracker
                .comment(issue_id, &format!("{evidence}\n\n{marker}"))
                .await?;
            existing_id.to_owned()
        } else {
            let description = format!(
                "{evidence}\n\nVerify the observation against a fresh reading and record the outcome.\n\n{marker}"
            );
            let created = self
                .deps
                .tracker
                .create_issue(&CreateIssueRequest {
                    project_id: proj.id,
                    title: title.chars().take(200).collect(),
                    description,
                    source: format!("order-up:{reading}"),
                    labels: vec!["incident".to_owned(), "kitchen-proposed".to_owned()],
                })
                .await?;
            let _ = self.deps.tracker.link(&created.identifier, report).await;
            created.identifier
        };

        let receipt = json!({
            "report": report,
            "project": project,
            "evidenceId": evidence_id,
            "existing": existing,
            "issue": identifier,
            "status": "linked",
        });
        let tmp = receipt_path.with_extension("tmp");
        std::fs::write(&tmp, serde_json::to_vec(&receipt)?)?;
        std::fs::rename(&tmp, &receipt_path)?;

        Ok(json!({ "issue": identifier }))
    }

    /// Execute or retry an order split end-to-end (durable `begin_split` -> Lific
    /// issue creation & link -> durable `record_split_issue` -> durable `finish_split`).
    pub async fn execute_split(&self, req: ExecuteSplitRequest) -> Result<String> {
        let ExecuteSplitRequest {
            order_id,
            expected_rev,
            actor,
            reason,
            mode,
        } = req;
        let order_id = order_id.as_str();
        let reason = reason.as_str();
        let detail = self
            .deps
            .db
            .read_handle()
            .order_detail(
                OrderLookup::OrderId(order_id.to_owned()),
                &self.deps.config.live_environments,
            )
            .await?;

        let primary_issue = detail
            .order
            .issues
            .first()
            .ok_or_else(|| anyhow!("Order `{order_id}` has no linked primary issue"))?;
        let parent_identifier = primary_issue.identifier.clone();
        let parent_prefix = parent_identifier
            .rsplit_once('-')
            .map(|(p, _)| p)
            .unwrap_or(&self.deps.config.report_project);
        let projects = self.deps.tracker.projects().await?;
        let project = projects
            .iter()
            .find(|p| p.identifier == parent_prefix)
            .ok_or_else(|| anyhow!("Tracker project `{parent_prefix}` is unavailable"))?;

        let (split_kind, split_title, split_desc, existing_ident) = match mode {
            SplitExecutionMode::Start(StartSplit {
                kind: k,
                title: t,
                description,
            }) => {
                let begin_req = order_up_db::BeginSplitRequest {
                    order_id: order_id.to_owned(),
                    expected_rev,
                    kind: k.clone(),
                    title: t.clone(),
                    description: description.clone(),
                    project_id: project.id,
                    parent_identifier: parent_identifier.clone(),
                    reason: reason.to_owned(),
                    actor: actor.clone(),
                };
                let begin_rcpt =
                    crate::retry_idempotent_write(|| self.deps.db.begin_split(begin_req.clone()))
                        .await?;
                if begin_rcpt.state != sole_writer::durable::State::Succeeded {
                    bail!(
                        "Could not start split: {}",
                        begin_rcpt.error_code.as_deref().unwrap_or("refused")
                    );
                }

                // Re-read receipt to preserve the canonical formatted description and
                // check whether the tracker issue was already created on a prior attempt.
                let receipt = self
                    .deps
                    .db
                    .read_handle()
                    .order_splits(order_id)
                    .await?
                    .into_iter()
                    .find(|r| r.rev == expected_rev);
                let desc = receipt
                    .as_ref()
                    .and_then(|r| r.identity.get("description"))
                    .and_then(Value::as_str)
                    .map(ToOwned::to_owned)
                    .or(description);
                let ident = receipt.and_then(|r| r.identifier);
                (k, t, desc, ident)
            }
            SplitExecutionMode::Retry => {
                // Retry of an existing pending split: do NOT re-submit `begin_split`
                // under the same deterministic operation ID, since the retry request
                // carries a fresh reason/actor and no description, which would conflict
                // with the original `write_operation_receipts` payload hash.
                let stored = detail
                    .splits
                    .iter()
                    .find(|s| s.rev == expected_rev && s.retry)
                    .ok_or_else(|| {
                        anyhow!(
                            "No split of revision {expected_rev} is waiting or refused. Reload the order."
                        )
                    })?;
                let raw_receipt = self
                    .deps
                    .db
                    .read_handle()
                    .order_splits(order_id)
                    .await?
                    .into_iter()
                    .find(|r| r.rev == expected_rev)
                    .ok_or_else(|| {
                        anyhow!("Stored split receipt for revision {expected_rev} not found")
                    })?;
                let k = raw_receipt
                    .identity
                    .get("kind")
                    .and_then(Value::as_str)
                    .map(ToOwned::to_owned)
                    .or_else(|| stored.kind.clone())
                    .ok_or_else(|| anyhow!("Stored split receipt missing kind"))?;
                let t = raw_receipt
                    .identity
                    .get("title")
                    .and_then(Value::as_str)
                    .map(ToOwned::to_owned)
                    .or_else(|| stored.title.clone())
                    .ok_or_else(|| anyhow!("Stored split receipt missing title"))?;
                let desc = raw_receipt
                    .identity
                    .get("description")
                    .and_then(Value::as_str)
                    .map(ToOwned::to_owned);
                let ident = raw_receipt.identifier.or_else(|| stored.issue.clone());
                (k, t, desc, ident)
            }
        };

        let (child_issue_id, child_identifier) = if let Some(ident) = existing_ident {
            let resolved = self.deps.tracker.resolve(&ident).await?;
            let id = resolved
                .get("id")
                .and_then(Value::as_i64)
                .ok_or_else(|| anyhow!("Could not resolve split issue `{ident}`"))?;
            (id, ident)
        } else {
            let source = format!("order-up:split:{order_id}:{expected_rev}");
            let desc =
                split_desc.unwrap_or_else(|| format!("Split from {parent_identifier} ({reason})."));
            let created = self
                .deps
                .tracker
                .create_issue(&CreateIssueRequest {
                    project_id: project.id,
                    title: split_title.chars().take(200).collect(),
                    description: desc,
                    source,
                    labels: Vec::new(),
                })
                .await?;
            let record_issue_req = order_up_db::RecordSplitIssueRequest {
                order_id: order_id.to_owned(),
                expected_rev,
                issue_id: created.id,
                identifier: created.identifier.clone(),
                linked: false,
            };
            let _ = crate::retry_idempotent_write(|| {
                self.deps.db.record_split_issue(record_issue_req.clone())
            })
            .await?;
            (created.id, created.identifier)
        };

        let _ = self
            .deps
            .tracker
            .link(&child_identifier, &parent_identifier)
            .await;
        let record_link_req = order_up_db::RecordSplitIssueRequest {
            order_id: order_id.to_owned(),
            expected_rev,
            issue_id: child_issue_id,
            identifier: child_identifier.clone(),
            linked: true,
        };
        let _ = crate::retry_idempotent_write(|| {
            self.deps.db.record_split_issue(record_link_req.clone())
        })
        .await?;

        let finish_req = order_up_db::FinishSplitRequest {
            order_id: order_id.to_owned(),
            expected_rev,
            issue_id: child_issue_id,
            identifier: child_identifier.clone(),
            actor,
            reason: reason.to_owned(),
            live_environments: self.deps.config.live_environments.clone(),
        };
        let finish_rcpt =
            crate::retry_idempotent_write(|| self.deps.db.finish_split(finish_req.clone())).await?;
        if finish_rcpt.state != sole_writer::durable::State::Succeeded {
            bail!(
                "Could not finish split: {}",
                finish_rcpt.error_code.as_deref().unwrap_or("refused")
            );
        }

        Ok(format!("Split into {child_identifier} ({split_kind})."))
    }

    async fn rpc_create(&self, request: &crate::rpc::CreateIssueRpcRequest) -> Result<Value> {
        let project_ident = request.project.as_str();
        ensure!(
            !project_ident.is_empty(),
            "Missing required field `project`"
        );
        let title = request.title.trim();
        let description = request.description.as_deref().unwrap_or_default();
        if title.is_empty() || title.chars().count() > 200 {
            bail!("Choose a project and enter a task title");
        }
        let projects = self.deps.tracker.projects().await?;
        let project = projects
            .iter()
            .find(|p| p.identifier == project_ident)
            .ok_or_else(|| anyhow!("Choose a project and enter a task title"))?;
        let issue = self
            .deps
            .tracker
            .create_issue(&CreateIssueRequest {
                project_id: project.id,
                title: title.to_owned(),
                description: description.chars().take(20_000).collect(),
                source: "order-up:inbox".to_owned(),
                labels: Vec::new(),
            })
            .await?;
        Ok(json!({
            "issue": self.enrich_issue_json(&issue, false, &[]),
            "message": "Task created in the backlog.",
        }))
    }

    async fn rpc_reply(&self, request: &crate::rpc::ReplyIssueRpcRequest) -> Result<Value> {
        let issue_id = request.issue_id;
        let content = request.content.trim();
        if content.is_empty() || content.chars().count() > 12_000 {
            bail!("Enter a reply of at most 12,000 characters");
        }
        let issue = self.deps.tracker.issue(issue_id, None).await?;
        let context_only = request.context_only == Some(true)
            || issue
                .waits
                .iter()
                .any(|wait| decision_chat::decision_wait(wait, &self.deps.config.owner).is_some());
        let heading = if context_only {
            "Owner context through Paseo"
        } else {
            "Owner response through Paseo"
        };
        self.deps
            .tracker
            .comment(issue.id, &format!("**{heading}**\n\n{content}"))
            .await?;
        if context_only {
            return Ok(json!({ "message": "Context saved." }));
        }
        let summary = clip_lesson_summary(content, 800);
        if !summary.is_empty() {
            self.record_owner_decision_lesson(&issue, None, "instructed", summary)
                .await?;
        }
        Ok(json!({ "message": "Reply saved. Replies do not approve production releases." }))
    }

    async fn rpc_edit_issue(&self, request: &crate::rpc::EditIssueRpcRequest) -> Result<Value> {
        let issue_id = request.issue_id;
        let expected_seq = request.seq;
        let title = request.title.trim();
        let description = request.description.as_deref().unwrap_or_default();
        if title.is_empty() || title.chars().count() > 200 || description.chars().count() > 20_000 {
            bail!("Invalid task title or description");
        }
        let issue = self.deps.tracker.issue(issue_id, None).await?;
        if issue.seq != Some(expected_seq) {
            bail!("This task changed. Refresh it before trying again.");
        }
        let _ = self
            .deps
            .tracker
            .edit_issue(issue.id, expected_seq, title, description)
            .await?;
        Ok(json!({
            "message": "Task updated. Existing runs keep their original acceptance criteria.",
        }))
    }

    async fn rpc_clear_wait(&self, request: &crate::rpc::ClearWaitRpcRequest) -> Result<Value> {
        let issue_id = request.issue_id;
        let wait_id = request.wait_id;
        let _guard = self.decision_wait_locks.lock((issue_id, wait_id)).await;
        let issue = self.deps.tracker.issue(issue_id, None).await?;
        let owner = self.deps.config.owner.as_str();
        let allowed = !owner.is_empty()
            && issue
                .waits
                .iter()
                .any(|w| w.id == Some(wait_id) && w.username.as_deref() == Some(owner));
        if !allowed {
            bail!("Only your own wait can be cleared here");
        }
        let wait_note = issue
            .waits
            .iter()
            .find(|w| w.id == Some(wait_id) && w.username.as_deref() == Some(owner))
            .and_then(|w| w.note.clone());
        let _ = self.deps.tracker.clear_wait(issue.id, wait_id).await?;
        if let Err(err) = self.remove_decision_chat(issue.id, wait_id).await {
            tracing::warn!(error = %err, "could not remove the cleared Paseo decision link");
        }
        let summary = match wait_note
            .as_deref()
            .map(|n| clip_lesson_summary(n, 600))
            .filter(|s| !s.is_empty())
        {
            Some(note) => format!(
                "Owner cleared blocker #{wait_id} on {}: {note}",
                issue.identifier
            ),
            None => format!("Owner cleared blocker #{wait_id} on {}.", issue.identifier),
        };
        if let Err(err) = self
            .record_owner_decision_lesson(
                &issue,
                Some(format!("owner-wait-cleared:{}:{wait_id}", issue.identifier)),
                "stated",
                summary,
            )
            .await
        {
            tracing::warn!(issue = %issue.identifier, %err, "failed to record cleared blocker");
        }
        Ok(json!({ "message": "Your blocker was cleared." }))
    }

    async fn record_owner_decision_lesson(
        &self,
        issue: &Issue,
        id: Option<String>,
        explicitness: &str,
        summary: String,
    ) -> Result<()> {
        let latest_run = self
            .deps
            .db
            .read_handle()
            .runs_for_issue_ref(&issue.identifier)
            .await
            .ok()
            .and_then(|mut runs| runs.pop());
        let (target_id, scope) = if let Some(tid) = latest_run
            .as_ref()
            .map(|r| r.target_id.trim())
            .filter(|t| !t.is_empty())
        {
            (tid.to_owned(), "repo")
        } else {
            let registry = self.deps.config.load_registry();
            let prefix = issue.identifier.split('-').next().unwrap_or_default();
            let mut matches = registry
                .targets
                .iter()
                .filter(|(_, prof)| prof.project.eq_ignore_ascii_case(prefix));
            match (matches.next(), matches.next()) {
                (Some((tid, _)), None) => (tid.clone(), "repo"),
                _ => ("owner".to_owned(), "owner_profile"),
            }
        };
        self.deps
            .db
            .record_work_lesson(RecordWorkLessonRequest {
                id,
                target_id,
                run_id: latest_run.as_ref().map(|r| r.id.clone()),
                attempt: latest_run.as_ref().map(|r| r.attempt),
                issue_ref: Some(issue.identifier.clone()),
                pr_url: latest_run.and_then(|r| r.pr_url),
                source_kind: "owner_decision".to_owned(),
                explicitness: explicitness.to_owned(),
                scope: scope.to_owned(),
                rule_ref: None,
                repeat_violation: false,
                deterministic_check_candidate: false,
                summary,
                area: None,
                file_path: None,
                created_at: None,
            })
            .await?;
        Ok(())
    }

    async fn rpc_update_issue(&self, request: &crate::rpc::UpdateIssueRpcRequest) -> Result<Value> {
        let issue_id = request.issue_id;
        let seq = request.seq;
        let status = request.status.as_str();
        if !matches!(status, "backlog" | "todo" | "done" | "cancelled") {
            bail!("Invalid task status");
        }
        let issue = self.deps.tracker.issue(issue_id, None).await?;
        if issue.seq != Some(seq) {
            bail!("This task changed. Refresh it before trying again.");
        }
        let _ = self
            .deps
            .tracker
            .update_status(issue.id, seq, status)
            .await?;
        Ok(json!({ "message": "Task updated." }))
    }

    fn ensure_direct_queue_allowed() -> Result<()> {
        if std::env::var_os("ORDER_UP_LIFIC_PROJECT_ID").is_some() {
            bail!("Queue through the signed owner reservation on this dedicated controller");
        }
        Ok(())
    }

    async fn rpc_queue(&self, request: &crate::rpc::QueueIssueRpcRequest) -> Result<Value> {
        Self::ensure_direct_queue_allowed()?;
        let issue_id = request
            .issue_id
            .ok_or_else(|| anyhow!("Missing required field `issue_id`"))?;
        let expected_seq = request
            .seq
            .ok_or_else(|| anyhow!("Missing required field `seq`"))?;
        let projects = self.deps.tracker.projects().await?;
        let issue = self.deps.tracker.issue(issue_id, Some(&projects)).await?;
        if issue.seq != Some(expected_seq) {
            bail!("This task changed. Refresh it before trying again.");
        }
        let task_spec = match request.task.as_ref().filter(|v| !v.is_null()) {
            Some(task_val) => Some(parse_regression_fix_task_spec(task_val)?),
            None => None,
        };
        let desc = issue.description.as_deref().unwrap_or_default().trim();
        if desc.len() < 40 {
            bail!("Add the expected behavior and acceptance criteria before queuing this task");
        }
        let project = projects
            .iter()
            .find(|p| p.id == issue.project_id)
            .ok_or_else(|| anyhow!("Project unavailable"))?;
        let registry = self.deps.config.load_registry();
        let choices: BTreeMap<String, _> = registry
            .targets
            .iter()
            .filter(|(_, p)| p.project == project.identifier)
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();
        let requested_target = request.target_id.clone();
        let target_id = match requested_target {
            Some(t) if choices.contains_key(&t) => t,
            None if choices.len() == 1 => choices.keys().next().unwrap().clone(),
            _ => {
                bail!("Choose a repository with a configured verification profile for this project")
            }
        };
        let profile = &choices[&target_id];
        let stage_id = request.stage_id.as_deref().unwrap_or_default().to_owned();
        if !stage_id.is_empty() {
            bail!("Custom stage runs are not enabled on this controller RPC yet.");
        }
        let default_kind = if task_spec.is_some() {
            "repair"
        } else {
            "refit"
        };
        let attach_kind = request
            .kind
            .clone()
            .or_else(|| Some(default_kind.to_owned()));

        // Insert as `claiming` (in ACTIVE_STAGES to block duplicate queues, but NOT in
        // WAITING_STAGES so dispatch_next cannot start work before Lific accepts the claim).
        let outcome = self
            .deps
            .db
            .insert_run_with_repository(
                InsertRunRequest {
                    run_id: None,
                    issue_id: issue.id,
                    identifier: issue.identifier.clone(),
                    title: issue.title.clone(),
                    instructions: issue.description.clone().unwrap_or_default(),
                    fingerprint: issue_fingerprint(&issue),
                    target_id,
                    profile_hash: profile.digest(),
                    stage_id,
                    stage_hash: None,
                    stage_spec: None,
                    task_spec,
                    feedback_parent: None,
                    attach_kind,
                    initial_stage: "claiming".to_owned(),
                    initial_summary: "Claiming task in the tracker before queuing.".to_owned(),
                },
                profile.repository.clone(),
                profile.trusted_forge_authority(),
            )
            .await?;

        if let Err(err) = self
            .deps
            .tracker
            .update_status(issue.id, expected_seq, "active")
            .await
        {
            let _ = self
                .deps
                .db
                .record_run_event(order_up_db::RecordRunEventRequest {
                    run_id: outcome.run_id,
                    stage: "interrupted".to_owned(),
                    summary: "Task claim did not complete. Refresh before retrying.".to_owned(),
                    stamp: None,
                    notice: None,
                    emit_outbox: true,
                })
                .await;
            return Err(err.into());
        }

        self.deps
            .db
            .record_run_event(order_up_db::RecordRunEventRequest {
                run_id: outcome.run_id.clone(),
                stage: "queued".to_owned(),
                summary: "Queued by the owner. Acceptance criteria are frozen for this run."
                    .to_owned(),
                stamp: None,
                notice: None,
                emit_outbox: true,
            })
            .await?;

        Ok(json!({
            "run_id": outcome.run_id,
            "order_id": outcome.order_id,
            "message": "Queued for the order up controller.",
        }))
    }

    /// Shared insertion path for trackerless tasks and maintenance runs.
    #[allow(clippy::too_many_arguments)]
    async fn enqueue_trackerless_run(
        &self,
        target_id: &str,
        title: String,
        instructions: String,
        requested_identifier: Option<&str>,
        ids: TrackerlessIds,
        attach_kind: Option<String>,
        task_spec: Option<String>,
        initial_summary: String,
    ) -> Result<(InsertRunOutcome, String)> {
        let (req, repository, authority) = self.prepare_trackerless_run(
            target_id,
            title,
            instructions,
            requested_identifier,
            ids,
            attach_kind,
            task_spec,
            initial_summary,
        )?;
        let identifier = req.identifier.clone();
        let outcome = self
            .deps
            .db
            .insert_run_with_repository(req, repository, authority)
            .await?;
        Ok((outcome, identifier))
    }

    /// Shared insertion path for trackerless tasks and maintenance runs.
    #[allow(clippy::too_many_arguments)]
    fn prepare_trackerless_run(
        &self,
        target_id: &str,
        title: String,
        instructions: String,
        requested_identifier: Option<&str>,
        ids: TrackerlessIds,
        attach_kind: Option<String>,
        task_spec: Option<String>,
        initial_summary: String,
    ) -> Result<(InsertRunRequest, String, Option<String>)> {
        Self::ensure_direct_queue_allowed()?;
        if title.is_empty() || title.chars().count() > 240 {
            bail!("Title is required and must be at most 240 characters.");
        }
        if instructions.len() < 20 || instructions.len() > 65_536 {
            bail!(
                "Add expected behavior and acceptance criteria (20 to 65536 bytes) before queuing."
            );
        }
        let registry = self.deps.config.load_registry();
        let profile = registry
            .targets
            .get(target_id)
            .ok_or_else(|| anyhow!("Target `{target_id}` is not enrolled in projects.toml"))?;

        let run_id = ids.run.to_string();
        let synthetic_issue_id = synthetic_trackerless_issue_id(ids.issue);
        let identifier = match requested_identifier
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            Some(ident) => {
                validate_trackerless_identifier(ident)?;
                ident.to_owned()
            }
            None => format!("{}-{}", ids.prefix, &run_id[..8]),
        };
        let fingerprint = trackerless_fingerprint(target_id, &title, &instructions);

        Ok((
            InsertRunRequest {
                run_id: Some(run_id),
                issue_id: synthetic_issue_id,
                identifier,
                title,
                instructions,
                fingerprint,
                target_id: target_id.to_owned(),
                profile_hash: profile.digest(),
                stage_id: String::new(),
                stage_hash: None,
                stage_spec: None,
                task_spec,
                feedback_parent: None,
                attach_kind,
                initial_stage: "queued".to_owned(),
                initial_summary,
            },
            profile.repository.clone(),
            profile.trusted_forge_authority(),
        ))
    }

    /// Resolve `(pr_number, pr_url)` for a PR-targeted run from `pr_url` and/or
    /// `pr_number`, requiring the PR to be in the target repository.
    fn requested_pr_ref(
        &self,
        pr_url: Option<&str>,
        pr_number: Option<u64>,
        target_id: &str,
        label: &str,
    ) -> Result<(u64, String)> {
        let registry = self.deps.config.load_registry();
        let profile = registry
            .targets
            .get(target_id)
            .ok_or_else(|| anyhow!("Target `{target_id}` is not enrolled in projects.toml"))?;
        let pr_url_raw = pr_url.map(str::trim).filter(|s| !s.is_empty());
        let pr_number_raw = pr_number;
        if let Some(url) = pr_url_raw {
            let pr = parse_pr_ref(url)
                .map_err(|err| anyhow!("Invalid pr_url for {label} run: {err}"))?;
            validate_pr_repository(&pr, target_id, &profile.repository)?;
            let num = pr.number();
            if let Some(explicit) = pr_number_raw {
                if explicit != num {
                    bail!("pr_number ({explicit}) does not match pr_url (#{num}).");
                }
            }
            Ok((num, url.trim_end_matches('/').to_owned()))
        } else if let Some(num) = pr_number_raw.filter(|&n| n > 0) {
            Ok((
                num,
                format!("https://github.com/{}/pull/{num}", profile.repository),
            ))
        } else {
            bail!("{label} runs require `pr_number` or `pr_url` for the target repository.");
        }
    }

    /// Validate a `kind: "revise"` request against the live PR and build its
    /// `pr-revise` task spec. The pipeline re-checks the PR before coding.
    async fn revise_task_spec(
        &self,
        request: &crate::rpc::EnqueueRunRpcRequest,
        target_id: &str,
    ) -> Result<String> {
        let hint = crate::pr_revise::FRESH_RUN_HINT;
        let (pr_number, pr_url) = self
            .requested_pr_ref(
                request.pr_url.as_deref(),
                request.pr_number,
                target_id,
                "Revise",
            )
            .map_err(|err| anyhow!("{err} {hint}"))?;
        let registry = self.deps.config.load_registry();
        let profile = registry
            .targets
            .get(target_id)
            .ok_or_else(|| anyhow!("Target `{target_id}` is not enrolled in projects.toml"))?;
        let info = self
            .deps
            .github
            .inspect_pr_for_landing(&profile.repository, pr_number)
            .await
            .map_err(|err| anyhow!("Cannot inspect PR #{pr_number} for revision: {err}"))?;
        crate::pr_revise::check_revisable_pr(
            &info,
            &profile.repository,
            &profile.branch,
            pr_number,
        )
        .map_err(|reason| anyhow!("Cannot revise {reason} {hint}"))?;
        let active = self.deps.db.runs_in_stages(ACTIVE_STAGES).await?;
        let prior = crate::pr_revise::prior_completed_draft_run(&active, target_id, &pr_url, &info);
        if let Some(owner) = crate::pr_revise::conflicting_revision_owner(
            &active,
            prior.map(|r| r.id.as_str()),
            target_id,
            &pr_url,
            &info.head_ref_name,
        ) {
            bail!(
                "Run {} (`{}`, stage {}) is already working on PR #{pr_number}. \
                 Wait for it to finish or cancel it before queuing a revision.",
                owner.identifier,
                &owner.id[..owner.id.len().min(8)],
                owner.stage
            );
        }
        let mut inputs = json!({
            "kind": PR_REVISE_TASK,
            "pr_number": pr_number,
            "pr_url": pr_url,
            "head_branch": info.head_ref_name,
            "queued_head": info.head_ref_oid,
        });
        if let Some(prev) = prior {
            inputs["prior_run_id"] = json!(prev.id);
            inputs["prior_stage"] = json!(prev.stage);
            if let Some(ref prev_head) = prev.head {
                inputs["prior_head"] = json!(prev_head);
            }
        }
        Ok(json!({ "inputs": inputs }).to_string())
    }

    /// Direct trackerless intake for PA / orchestrator-submitted runs (`POST /api/v1/runs`
    /// or `action: "enqueue_run"`). Requires no Lific issue; runs enter `queued` directly
    /// with a unique synthetic negative `issue_id`.
    async fn rpc_enqueue_run(
        &self,
        request: &crate::rpc::EnqueueRunRpcRequest,
        verified_origin: Option<crate::paseo_origin::VerifiedPaseoOrigin>,
    ) -> Result<Value> {
        Self::ensure_direct_queue_allowed()?;
        if request.handoff_id_present.is_some() {
            bail!("Buzz handoffs require verified intake");
        }
        let target_id = request.target_id.trim().to_owned();
        let title = request.title.trim().to_owned();
        let instructions = request.instructions.trim().to_owned();
        ensure!(!target_id.is_empty(), "Missing required field `target_id`");
        ensure!(!title.is_empty(), "Missing required field `title`");
        ensure!(
            !instructions.is_empty(),
            "Missing required field `instructions`"
        );
        let requested_identifier = request.identifier.as_deref();
        let requested_kind = request
            .kind
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty());
        let is_review_only = requested_kind.is_some_and(|k| {
            k.eq_ignore_ascii_case("review") || k.eq_ignore_ascii_case(PR_REVIEW_TASK)
        });
        let is_workflow_proposal = requested_kind.is_some_and(|k| {
            k.eq_ignore_ascii_case(order_up_core::lessons::WORKFLOW_PROPOSAL_TASK)
        });
        let has_pr_target = request.pr_number.is_some()
            || request
                .pr_url
                .as_deref()
                .map(str::trim)
                .is_some_and(|s| !s.is_empty());
        let is_explicit_revise = requested_kind.is_some_and(|k| {
            k.eq_ignore_ascii_case("revise")
                || k.eq_ignore_ascii_case(PR_REVISE_TASK)
                || k.eq_ignore_ascii_case("replace")
                || k.eq_ignore_ascii_case("replacement")
        });
        if is_workflow_proposal {
            if has_pr_target {
                bail!("Workflow proposal runs cannot target an existing pull request.");
            }
            if request.task.as_ref().is_some_and(|v| !v.is_null()) {
                bail!("Workflow proposal runs cannot be combined with specialized task payloads.");
            }
        }
        // Single-job replacements that name an existing open `order-up/*` PR
        // (via `kind: "replace"`/`"replacement"` or by passing `pr_number`/`pr_url`
        // without a specialized task) update that PR in place through the full
        // `pr-revise` pipeline (verification, fresh independent review, and
        // repository merge/approval policy).
        let is_revise = is_explicit_revise
            || (!is_review_only
                && !is_workflow_proposal
                && has_pr_target
                && request.task.as_ref().is_none_or(Value::is_null)
                && requested_kind.is_none_or(|k| k.eq_ignore_ascii_case("refit")));
        if let Some(ref origin) = verified_origin {
            if let Some(existing) = self
                .deps
                .db
                .read_handle()
                .paseo_binding_by_submission(
                    &origin.owner,
                    &origin.server_id,
                    &origin.conversation_agent_id,
                    &origin.submission_id,
                )
                .await?
            {
                if let Some(run) = self
                    .deps
                    .db
                    .read_handle()
                    .run_by_id(&existing.run_id)
                    .await?
                {
                    return Ok(json!({
                        "run_id": run.id,
                        "identifier": run.identifier,
                        "target_id": run.target_id,
                        "stage": run.stage,
                        "order_id": run.order_id,
                        "deduplicated": true,
                        "paseo_binding": existing,
                        "message": "Submission already queued for this conversation.",
                    }));
                }
            }
        }
        let task_spec = if is_review_only {
            let (pr_number, pr_url) = self.requested_pr_ref(
                request.pr_url.as_deref(),
                request.pr_number,
                &target_id,
                "Review-only",
            )?;
            Some(
                json!({
                    "inputs": {
                        "kind": PR_REVIEW_TASK,
                        "pr_number": pr_number,
                        "pr_url": pr_url,
                    }
                })
                .to_string(),
            )
        } else if is_workflow_proposal {
            Some(
                json!({
                    "inputs": {
                        "kind": order_up_core::lessons::WORKFLOW_PROPOSAL_TASK,
                    }
                })
                .to_string(),
            )
        } else if is_revise {
            Some(self.revise_task_spec(request, &target_id).await?)
        } else {
            match request.task.as_ref().filter(|v| !v.is_null()) {
                Some(task_val) => Some(parse_regression_fix_task_spec(task_val)?),
                None => None,
            }
        };
        let default_kind = if is_review_only {
            "review"
        } else if task_spec.is_some() && !is_revise {
            "repair"
        } else {
            "refit"
        };
        // A revision is ordinary implementation work on an existing PR, so it
        // joins the default work-order kind rather than an unregistered "revise" kind.
        let attach_kind = requested_kind
            .filter(|_| !is_revise)
            .map(ToOwned::to_owned)
            .or_else(|| Some(default_kind.to_owned()));

        if let Some(origin) = verified_origin {
            if title.is_empty() || title.chars().count() > 240 {
                bail!("Title is required and must be at most 240 characters.");
            }
            if instructions.len() < 20 || instructions.len() > 65_536 {
                bail!(
                    "Add expected behavior and acceptance criteria (20 to 65536 bytes) before queuing."
                );
            }
            let registry = self.deps.config.load_registry();
            let profile = registry
                .targets
                .get(&target_id)
                .ok_or_else(|| anyhow!("Target `{target_id}` is not enrolled in projects.toml"))?;
            let ids = TrackerlessIds::fresh("PA");
            let run_id = ids.run.to_string();
            let synthetic_issue_id = synthetic_trackerless_issue_id(ids.issue);
            let identifier = match requested_identifier
                .map(str::trim)
                .filter(|s| !s.is_empty())
            {
                Some(ident) => {
                    validate_trackerless_identifier(ident)?;
                    ident.to_owned()
                }
                None => format!("{}-{}", ids.prefix, &run_id[..8]),
            };
            let fingerprint = trackerless_fingerprint(&target_id, &title, &instructions);
            let bound = self
                .deps
                .db
                .insert_run_with_paseo_binding_and_repository(
                    InsertRunRequest {
                        run_id: Some(run_id),
                        issue_id: synthetic_issue_id,
                        identifier,
                        title,
                        instructions,
                        fingerprint,
                        target_id: target_id.clone(),
                        profile_hash: profile.digest(),
                        stage_id: String::new(),
                        stage_hash: None,
                        stage_spec: None,
                        task_spec,
                        feedback_parent: None,
                        attach_kind,
                        initial_stage: "queued".to_owned(),
                        initial_summary: "Queued directly by the Paseo assistant.".to_owned(),
                    },
                    order_up_db::CreatePaseoBindingRequest {
                        owner: origin.owner,
                        paseo_server_id: origin.server_id,
                        conversation_agent_id: origin.conversation_agent_id,
                        workspace_id: origin.workspace_id,
                        submission_id: origin.submission_id,
                        mode: "managed".to_owned(),
                    },
                    profile.repository.clone(),
                    profile.trusted_forge_authority(),
                )
                .await?;
            return Ok(json!({
                "run_id": bound.run_id,
                "identifier": bound.identifier,
                "target_id": target_id,
                "stage": bound.stage,
                "order_id": bound.order_id,
                "deduplicated": bound.deduplicated,
                "paseo_binding": bound.binding,
                "message": if bound.deduplicated {
                    "Submission already queued for this conversation."
                } else {
                    "Queued for the order up controller."
                },
            }));
        }

        let (outcome, identifier) = self
            .enqueue_trackerless_run(
                &target_id,
                title,
                instructions,
                requested_identifier,
                TrackerlessIds::fresh("PA"),
                attach_kind,
                task_spec,
                "Queued directly by the Paseo assistant.".to_owned(),
            )
            .await?;

        Ok(json!({
            "run_id": outcome.run_id,
            "identifier": identifier,
            "target_id": target_id,
            "stage": "queued",
            "order_id": outcome.order_id,
            "deduplicated": false,
            "message": "Queued for the order up controller.",
        }))
    }

    /// Rebuild the proposal from stored review findings. A client can select
    /// evidence but cannot supply instructions, a task kind or a policy override.
    async fn rpc_promote_rule(&self, request: &crate::rpc::PromoteRuleRpcRequest) -> Result<Value> {
        Self::ensure_direct_queue_allowed()?;
        let target = request.target_id.trim();
        let id = Uuid::parse_str(request.proposal_id.trim())?;
        let registry = self.deps.config.load_registry();
        if target.is_empty() || !registry.targets.contains_key(target) {
            bail!("Select an enrolled repository for rule promotion.");
        }
        let lessons = self
            .deps
            .db
            .read_handle()
            .promotion_lessons(Some(target), self.deps.db.now())
            .await?;
        let proposal = rule_promotions(&lessons)
            .into_iter()
            .find(|p| p.target_id == target && p.run_id() == id)
            .ok_or_else(|| anyhow!("This proposal is stale or unavailable. Refresh Health."))?;
        let ids = TrackerlessIds {
            prefix: "RULE",
            run: id,
            issue: proposal.rule_id(),
        };
        let task_spec = json!({
            "rule_promotion": {
                "rule_ref": proposal.rule_ref,
                "lesson_ids": proposal.examples.map(|l| &l.id),
            }
        });
        let result = self
            .enqueue_trackerless_run(
                target,
                "Add a regression check for a recurring review finding".to_owned(),
                proposal.instructions(),
                None,
                ids,
                Some("upkeep".to_owned()),
                Some(task_spec.to_string()),
                "Queued a regression check for a recurring review finding.".to_owned(),
            )
            .await;
        match result {
            Ok((outcome, identifier)) => Ok(json!({
                "queued": true, "run_id": outcome.run_id, "identifier": identifier,
                "order_id": outcome.order_id, "stage": "queued",
            })),
            Err(err) => {
                // The run primary key serializes double-clicks and concurrent
                // clients, including retries after a lost response.
                if !matches!(
                    err.downcast_ref::<OrderWriteError>(),
                    Some(OrderWriteError::Domain(OrderUpError::Conflict(_)))
                ) {
                    return Err(err);
                }
                if let Some(run) = self
                    .deps
                    .db
                    .read_handle()
                    .run_by_id(&id.to_string())
                    .await?
                    .filter(|r| r.target_id == target)
                {
                    return Ok(json!({
                        "queued": false, "reason": "already_queued", "run_id": run.id,
                        "identifier": run.identifier, "stage": run.stage,
                    }));
                }
                Err(err)
            }
        }
    }

    /// Shared brief-building, active-stage dedup, and run insertion path for both
    /// on-demand `consolidate_skills` RPC and scheduled dreams sweeps.
    async fn queue_skill_consolidate_for_target(
        &self,
        req: SkillConsolidateQueueRequest<'_>,
    ) -> Result<SkillConsolidateQueueOutcome> {
        let limit = req.limit.clamp(1, MAX_DREAMS_LESSON_LIMIT);
        let min_lessons = req.min_lessons.max(1);

        if let Some(area) = req.area {
            ensure!(
                !area.is_empty()
                    && (req.profile.areas.is_empty() || req.profile.areas.contains_key(area)),
                "Unknown lesson area `{area}` for target `{}`",
                req.target_id
            );
        }
        // Refresh even below the lesson threshold. Search is an accelerator,
        // so a failed refresh must not suppress a consolidation run.
        if !req.dry_run {
            match self
                .deps
                .db
                .rebuild_dream_history(
                    req.target_id,
                    &req.profile.repository,
                    &req.profile.digest(),
                )
                .await
            {
                Ok(count) => {
                    tracing::info!(target_id = req.target_id, count, "refreshed dream history")
                }
                Err(error) => {
                    tracing::warn!(target_id=req.target_id, %error, "dream history refresh failed")
                }
            }
        }

        let brief = self
            .deps
            .db
            .read_handle()
            .area_consolidation_brief_at(Some(req.target_id), req.area, limit, self.deps.db.now())
            .await?;

        if brief.total_unconsolidated < min_lessons || brief.lesson_ids.is_empty() {
            return Ok(SkillConsolidateQueueOutcome::BelowThreshold { brief });
        }

        if req.dry_run {
            return Ok(SkillConsolidateQueueOutcome::DryRun { brief });
        }

        let title = req
            .title
            .unwrap_or_else(|| format!("Consolidate Orderup skills for {}", req.target_id));
        let attach_kind = req.attach_kind.or_else(|| Some("upkeep".to_owned()));
        let repeat_rule_lines: Vec<String> = brief
            .repeat_rules
            .iter()
            .map(|r| format!("`{}` ({} repeat violations)", r.rule_ref, r.count))
            .collect();
        let task_spec = serde_json::to_string(&json!({
            "inputs": {
                "kind": SKILL_CONSOLIDATE_TASK,
                "area": req.area,
                "target_id": req.target_id,
                "lesson_ids": brief.lesson_ids,
                "repeat_rules": repeat_rule_lines,
            }
        }))?;

        let (request, repository, authority) = self.prepare_trackerless_run(
            req.target_id,
            title,
            brief.markdown.clone(),
            req.requested_identifier,
            TrackerlessIds::fresh("SKILLS"),
            attach_kind,
            Some(task_spec),
            format!(
                "Queued skill consolidation for `{}` ({} lesson(s)).",
                req.target_id, brief.included_lessons
            ),
        )?;
        let identifier = request.identifier.clone();
        let outcome = match self
            .deps
            .db
            .insert_dream(
                request,
                order_up_db::DreamPolicy {
                    limit,
                    min_lessons,
                    trigger: req.trigger,
                },
                repository,
                authority,
            )
            .await?
        {
            order_up_db::DreamIntake::Skipped(reason) => {
                return Ok(SkillConsolidateQueueOutcome::Skipped(reason))
            }
            order_up_db::DreamIntake::Queued(outcome) => outcome,
            order_up_db::DreamIntake::Suppressed(batch) => {
                return Ok(SkillConsolidateQueueOutcome::Suppressed {
                    run_id: batch.run_id,
                    stage: batch.stage,
                    reason: batch.reason,
                    brief,
                })
            }
        };

        Ok(SkillConsolidateQueueOutcome::Queued {
            run_id: outcome.run_id,
            identifier,
            order_id: outcome.order_id,
            brief,
        })
    }

    /// Periodic or on-demand skill consolidation maintenance intake (`action: "consolidate_skills"`).
    /// Builds a bounded brief from unconsolidated Orderup `work_lessons` for `target_id`.
    /// Returns a clean no-op when below `min_lessons` or when `dry_run` is true; otherwise
    /// queues a trackerless `skill-consolidate` run whose included `lesson_ids` are stamped
    /// `consolidated_at` once its draft PR merges.
    async fn rpc_consolidate_skills(
        &self,
        request: &crate::rpc::ConsolidateSkillsRpcRequest,
    ) -> Result<Value> {
        Self::ensure_direct_queue_allowed()?;
        let target_id = request.target_id.trim().to_owned();
        ensure!(!target_id.is_empty(), "Missing required field `target_id`");
        let registry = self.deps.config.load_registry();
        if !registry.targets.contains_key(&target_id) {
            bail!("Target `{target_id}` is not enrolled in projects.toml");
        }
        let limit = request
            .limit
            .unwrap_or(100)
            .clamp(1, MAX_DREAMS_LESSON_LIMIT);
        let min_lessons = request.min_lessons.unwrap_or(1).max(1);
        let dry_run = request.dry_run.unwrap_or(false);
        let title = request
            .title
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(ToOwned::to_owned);
        let requested_identifier = request.identifier.as_deref();
        let attach_kind = request
            .kind
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(ToOwned::to_owned);

        match self
            .queue_skill_consolidate_for_target(SkillConsolidateQueueRequest {
                trigger: order_up_db::DreamTrigger::Owner,
                area: request.area.as_deref().map(str::trim),
                profile: &registry.targets[&target_id],
                target_id: &target_id,
                limit,
                min_lessons,
                dry_run,
                title,
                requested_identifier,
                attach_kind,
            })
            .await?
        {
            SkillConsolidateQueueOutcome::Skipped(reason) => Ok(
                json!({"queued":false,"reason":reason.reason(),"message":"Refresh the consolidation brief."}),
            ),
            SkillConsolidateQueueOutcome::BelowThreshold { brief } => Ok(json!({
                "queued": false,
                "dry_run": dry_run,
                "reason": "below_threshold",
                "target_id": target_id,
                "min_lessons": min_lessons,
                "unconsolidated_lessons": brief.total_unconsolidated,
                "included_lessons": brief.included_lessons,
                "lesson_ids": brief.lesson_ids,
                "brief": brief,
                "message": format!(
                    "No skill consolidation queued for `{target_id}` ({} unconsolidated lesson(s) < min_lessons {min_lessons}).",
                    brief.total_unconsolidated
                ),
            })),
            SkillConsolidateQueueOutcome::DryRun { brief } => Ok(json!({
                "queued": false,
                "dry_run": true,
                "target_id": target_id,
                "min_lessons": min_lessons,
                "unconsolidated_lessons": brief.total_unconsolidated,
                "included_lessons": brief.included_lessons,
                "lesson_ids": brief.lesson_ids,
                "brief": brief,
                "message": format!(
                    "Dry run: rendered skill consolidation brief for `{target_id}` ({} lesson(s)).",
                    brief.included_lessons
                ),
            })),
            SkillConsolidateQueueOutcome::Suppressed {
                reason,
                run_id,
                stage,
                brief,
            } => Ok(json!({
                "queued": false,
                "dry_run": false,
                "reason": reason,
                "run_id": run_id,
                "stage": stage,
                "target_id": target_id,
                "unconsolidated_lessons": brief.total_unconsolidated,
                "included_lessons": brief.included_lessons,
                "lesson_ids": brief.lesson_ids,
                "brief": brief,
                "message": format!(
                    "A skill-consolidate run (`{run_id}`) for `{target_id}` is in stage `{stage}` ({reason})."
                ),
            })),
            SkillConsolidateQueueOutcome::Queued {
                run_id,
                identifier,
                order_id,
                brief,
            } => Ok(json!({
                "queued": true,
                "dry_run": false,
                "run_id": run_id,
                "identifier": identifier,
                "target_id": target_id,
                "task_kind": SKILL_CONSOLIDATE_TASK,
                "stage": "queued",
                "order_id": order_id,
                "unconsolidated_lessons": brief.total_unconsolidated,
                "included_lessons": brief.included_lessons,
                "lesson_ids": brief.lesson_ids,
                "brief": brief,
                "message": "Queued skill-consolidate run for the Orderup controller.",
            })),
        }
    }

    /// On-demand repo-local verification bootstrap intake (`action: "bootstrap_verification"`).
    /// Queues a trackerless `bootstrap-verification` run strictly allowlisted to
    /// `.order-up.toml` and `.agents/skills/**`, statically validated before opening
    /// a human-reviewed draft PR (never auto-executed or auto-landed).
    async fn rpc_bootstrap_verification(
        &self,
        request: &crate::rpc::BootstrapVerificationRpcRequest,
    ) -> Result<Value> {
        Self::ensure_direct_queue_allowed()?;
        let target_id = request.target_id.trim().to_owned();
        ensure!(!target_id.is_empty(), "Missing required field `target_id`");
        let registry = self.deps.config.load_registry();
        if !registry.targets.contains_key(&target_id) {
            bail!("Target `{target_id}` is not enrolled in projects.toml");
        }

        let active_runs = self.deps.db.runs_in_stages(ACTIVE_STAGES).await?;
        if let Some(existing) = active_runs.into_iter().find(|r| {
            r.target_id == target_id
                && run_task_kind(r.task_spec.as_deref()).as_deref()
                    == Some(BOOTSTRAP_VERIFICATION_TASK)
        }) {
            return Ok(json!({
                "queued": false,
                "reason": "already_active",
                "run_id": existing.id,
                "stage": existing.stage,
                "target_id": target_id,
                "message": format!(
                    "A bootstrap-verification run (`{}`) is already active for `{target_id}` in stage `{}`.",
                    existing.id, existing.stage
                ),
            }));
        }

        let title = request
            .title
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(ToOwned::to_owned)
            .unwrap_or_else(|| {
                format!("Bootstrap verification manifest and skill for {target_id}")
            });
        let requested_identifier = request.identifier.as_deref();
        let attach_kind = request
            .kind
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(ToOwned::to_owned)
            .or_else(|| Some("upkeep".to_owned()));

        let surface = request
            .surface
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty());
        let focus_features: Vec<String> = request
            .focus_features
            .as_deref()
            .map(|arr| {
                arr.iter()
                    .filter_map(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .take(20)
                    .map(ToOwned::to_owned)
                    .collect()
            })
            .unwrap_or_default();
        let extra = request
            .instructions
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty());

        let mut instructions = format!(
            "Inspect target `{target_id}` and draft `.order-up.toml` plus `.agents/skills/verify-{target_id}/SKILL.md` (with Launch, Doctor, Drive, Evidence, and Cleanup sections)."
        );
        if let Some(s) = surface {
            instructions.push_str(&format!("\n\nPrimary user surface: {s}"));
        }
        if !focus_features.is_empty() {
            instructions.push_str("\n\nInitial feature map targets:");
            for feat in &focus_features {
                instructions.push_str(&format!("\n- {feat}"));
            }
        }
        if let Some(note) = extra {
            instructions.push_str(&format!("\n\nAdditional guidance:\n{note}"));
        }

        let task_spec = serde_json::to_string(&json!({
            "inputs": {
                "kind": BOOTSTRAP_VERIFICATION_TASK,
                "target_id": target_id,
                "focus_features": focus_features,
            }
        }))?;

        let (outcome, identifier) = self
            .enqueue_trackerless_run(
                &target_id,
                title,
                instructions,
                requested_identifier,
                TrackerlessIds::fresh("VERIFY"),
                attach_kind,
                Some(task_spec),
                format!("Queued verification bootstrap for `{target_id}`."),
            )
            .await?;

        Ok(json!({
            "queued": true,
            "run_id": outcome.run_id,
            "identifier": identifier,
            "target_id": target_id,
            "task_kind": BOOTSTRAP_VERIFICATION_TASK,
            "stage": "queued",
            "order_id": outcome.order_id,
            "message": "Queued bootstrap-verification run for the Orderup controller.",
        }))
    }

    /// Explicitly marks Orderup `work_lessons` rows consolidated idempotently
    /// (`action: "mark_lessons_consolidated"`), accepting either `lesson_ids` or a
    /// `skill-consolidate` `run_id`.
    async fn rpc_mark_lessons_consolidated(
        &self,
        request: &crate::rpc::MarkLessonsConsolidatedRpcRequest,
    ) -> Result<Value> {
        let lesson_ids = if let Some(arr) = request.lesson_ids.as_deref() {
            if arr.len() > 500 {
                bail!("lesson_ids may contain at most 500 IDs per request.");
            }
            let mut out = Vec::with_capacity(arr.len());
            for item in arr {
                let s = item
                    .as_str()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .ok_or_else(|| anyhow!("Every lesson_ids entry must be a non-empty string."))?;
                out.push(s.to_owned());
            }
            out
        } else if let Some(run_id) = request
            .run_id
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            let run = self
                .deps
                .db
                .read_handle()
                .run_by_id(run_id)
                .await?
                .ok_or_else(|| anyhow!("Run `{run_id}` not found"))?;
            skill_consolidate_lesson_ids(run.task_spec.as_deref())
        } else {
            bail!("Provide `lesson_ids` or `run_id`.");
        };

        let consolidated_at = match request.consolidated_at.as_ref() {
            None | Some(Value::Null) => None,
            Some(Value::String(raw)) => {
                let trimmed = raw.trim();
                if trimmed.is_empty() {
                    None
                } else {
                    let parsed = OffsetDateTime::parse(
                        trimmed,
                        &time::format_description::well_known::Rfc3339,
                    )
                    .map_err(|_| {
                        anyhow!(
                            "consolidated_at must be a valid RFC3339 timestamp (e.g. 2026-12-12T20:00:00Z)"
                        )
                    })?;
                    Some(format_utc_seconds(parsed))
                }
            }
            Some(_) => bail!("consolidated_at must be an RFC3339 timestamp string"),
        };

        let updated = self
            .deps
            .db
            .mark_work_lessons_consolidated(lesson_ids.clone(), consolidated_at)
            .await?;

        Ok(json!({
            "updated": updated,
            "requested": lesson_ids.len(),
            "lesson_ids": lesson_ids,
            "message": format!("Marked {updated} work lesson(s) consolidated."),
        }))
    }

    /// Adopt an already-running (or finished) Paseo / Buzz sub-agent session kicked off
    /// by the Paseo orchestrator (`POST /api/v1/runs/attach` or `action: "attach_session"`).
    /// OrderUp prepares a clean base checkout, pins the base manifest digest, and enters
    /// `coding` so `step_observe_coder` drives packaging, CI verification, independent
    /// review, and follow-up repair rounds automatically.
    async fn rpc_attach_session(
        &self,
        request: &crate::rpc::AttachSessionRpcRequest,
        verified_origin: Option<crate::paseo_origin::VerifiedPaseoOrigin>,
    ) -> Result<Value> {
        Self::ensure_direct_queue_allowed()?;
        let target_id = request
            .target_id
            .as_deref()
            .ok_or_else(|| anyhow!("Missing required field `target_id`"))?
            .trim()
            .to_owned();
        let title = request
            .title
            .as_deref()
            .ok_or_else(|| anyhow!("Missing required field `title`"))?
            .trim()
            .to_owned();
        let instructions = request
            .instructions
            .as_deref()
            .ok_or_else(|| anyhow!("Missing required field `instructions`"))?
            .trim()
            .to_owned();
        let agent_id_raw = request
            .agent_id
            .as_deref()
            .ok_or_else(|| anyhow!("Missing required field `agent_id`"))?
            .trim();
        let agent_uuid = Uuid::parse_str(agent_id_raw)
            .map_err(|_| anyhow!("agent_id must be a valid Paseo agent UUID"))?;
        let provider = request
            .provider
            .as_deref()
            .ok_or_else(|| anyhow!("Missing required field `provider`"))?
            .trim()
            .to_owned();
        if title.is_empty() || title.chars().count() > 240 || provider.is_empty() {
            bail!("title (<= 240 chars) and provider are required.");
        }
        if instructions.len() < 10 || instructions.len() > 65_536 {
            bail!("instructions must describe the task criteria (10 to 65536 bytes).");
        }
        let registry = self.deps.config.load_registry();
        let profile = registry
            .targets
            .get(&target_id)
            .ok_or_else(|| anyhow!("Target `{target_id}` is not enrolled in projects.toml"))?;

        let run_uuid = Uuid::new_v4();
        let run_id = run_uuid.to_string();
        let session_uuid = Uuid::new_v4();
        let synthetic_issue_id = synthetic_trackerless_issue_id(run_uuid);
        let identifier = match request
            .identifier
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            Some(ident) => {
                validate_trackerless_identifier(ident)?;
                ident.to_owned()
            }
            None => format!("PA-{}", &run_id[..8]),
        };
        let attach_kind = request
            .kind
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(ToOwned::to_owned)
            .or_else(|| Some("refit".to_owned()));
        let model = request
            .model
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(ToOwned::to_owned)
            .unwrap_or_else(|| {
                if self.deps.config.runtime == order_up_core::config::RuntimeMode::Remote {
                    "buzz".to_owned()
                } else {
                    provider.clone()
                }
            });
        let published_branch = match request
            .branch
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            Some(b) => {
                validate_safe_branch(b)?;
                Some(b.to_owned())
            }
            None => None,
        };
        let pr_url = match request
            .pr_url
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            Some(url) => {
                let pr = parse_pr_ref(url)?;
                validate_pr_repository(&pr, &target_id, &profile.repository)?;
                Some(url.to_owned())
            }
            None => None,
        };
        let explicit_base = match request
            .base
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            Some(b) => {
                if b.len() != 40 || !b.bytes().all(|c| matches!(c, b'0'..=b'9' | b'a'..=b'f')) {
                    bail!("base must be a 40-character lowercase hex commit SHA.");
                }
                Some(b.to_owned())
            }
            None => None,
        };

        // Must match `PipelineContext::run_work_dir` (`state/work/<run_id>/<attempt>`).
        let work_dir = self.deps.config.state.join("work").join(&run_id).join("1");
        if work_dir.exists() {
            let _ = std::fs::remove_dir_all(&work_dir);
        }
        let remote_url = self.deps.config.source_remote(&target_id, profile);

        let setup_res: Result<(String, String)> = async {
            self.deps.git.for_target(profile)
                .prepare_checkout(
                    &self.deps.config.state,
                    &target_id,
                    &profile.repository,
                    &profile.branch,
                    &remote_url,
                    &work_dir,
                )
                .await?;
            let head_tip = self.deps.git.rev_parse(&work_dir, "HEAD").await?;
            let base = if let Some(ref explicit) = explicit_base {
                if !self
                    .deps
                    .git
                    .is_ancestor(&work_dir, explicit, &head_tip)
                    .await?
                {
                    bail!(
                        "Explicit base commit `{explicit}` is not an ancestor of `{}` (`{head_tip}`).",
                        profile.branch
                    );
                }
                self.deps.git.checkout_detach(&work_dir, explicit).await?;
                explicit.clone()
            } else {
                head_tip
            };
            let fallback = self.deps.config.resolve_target_manifest(profile);
            let fallback_ref = fallback.as_ref().map(|(l, p)| (l.as_str(), p.as_path()));
            let policy_plan = crate::stages::plan_from_repo_with_fallback(
                self.deps.runner.as_ref(),
                &work_dir,
                &base,
                self.deps.config.types_dir.as_deref(),
                fallback_ref,
            )
            .await?;
            Ok((base, policy_plan.hash))
        }
        .await;

        let (base, stage_hash) = match setup_res {
            Ok(pair) => pair,
            Err(err) => {
                let _ = std::fs::remove_dir_all(self.deps.config.state.join("work").join(&run_id));
                return Err(err);
            }
        };

        let agent_policy = self.deps.config.load_agent_policy();
        let coder_family = agent_policy
            .model_family_for(&provider, &model)
            .or_else(|| {
                Some(crate::config::infer_vendor_family(
                    &provider,
                    &provider,
                    &self.deps.config.provider_families,
                ))
            });

        let fingerprint = trackerless_fingerprint(&target_id, &title, &instructions);
        let run_req = InsertRunRequest {
            run_id: Some(run_id.clone()),
            issue_id: synthetic_issue_id,
            identifier: identifier.clone(),
            title,
            instructions,
            fingerprint,
            target_id: target_id.clone(),
            profile_hash: profile.digest(),
            stage_id: String::new(),
            stage_hash: Some(stage_hash.clone()),
            stage_spec: None,
            task_spec: None,
            feedback_parent: None,
            attach_kind,
            initial_stage: "coding".to_owned(),
            initial_summary: format!(
                "Attached to Paseo session `{agent_uuid}` ({provider}). Watching for completion."
            ),
        };
        let (
            final_run_id,
            final_identifier,
            final_stage,
            final_order_id,
            deduplicated,
            binding_out,
        ) = if let Some(origin) = verified_origin {
            let bound = self
                .deps
                .db
                .insert_run_with_paseo_binding_and_repository(
                    run_req,
                    order_up_db::CreatePaseoBindingRequest {
                        owner: origin.owner,
                        paseo_server_id: origin.server_id,
                        conversation_agent_id: origin.conversation_agent_id,
                        workspace_id: origin.workspace_id,
                        submission_id: origin.submission_id,
                        mode: "attached".to_owned(),
                    },
                    profile.repository.clone(),
                    profile.trusted_forge_authority(),
                )
                .await?;
            if bound.deduplicated {
                let _ = std::fs::remove_dir_all(self.deps.config.state.join("work").join(&run_id));
                return Ok(json!({
                    "run_id": bound.run_id,
                    "identifier": bound.identifier,
                    "target_id": target_id,
                    "stage": bound.stage,
                    "agent_id": agent_uuid.to_string(),
                    "base": base,
                    "order_id": bound.order_id,
                    "deduplicated": true,
                    "paseo_binding": bound.binding,
                    "message": "Attached session already recorded for this submission.",
                }));
            }
            (
                bound.run_id,
                bound.identifier,
                bound.stage,
                bound.order_id,
                false,
                Some(bound.binding),
            )
        } else {
            let outcome = self
                .deps
                .db
                .insert_run_with_repository(
                    run_req,
                    profile.repository.clone(),
                    profile.trusted_forge_authority(),
                )
                .await?;
            (
                outcome.run_id,
                identifier,
                "coding".to_owned(),
                outcome.order_id,
                false,
                None,
            )
        };

        self.deps
            .db
            .update_run_fields(order_up_db::UpdateRunFieldsRequest {
                run_id: final_run_id.clone(),
                base: Some(base.clone()),
                stage_hash: Some(stage_hash),
                agent_id: Some(agent_uuid.to_string()),
                published_branch,
                pr_url,
                ..Default::default()
            })
            .await?;

        let deadline_unix = self.deps.db.now().unix_timestamp() as f64
            + order_up_db::harness::CODING_WINDOW_SECONDS as f64;
        self.deps
            .db
            .record_coding_session(order_up_db::RecordCodingSessionRequest {
                run_id: final_run_id.clone(),
                attempt: 1,
                session: session_uuid.to_string(),
                base: base.clone(),
                bundle: String::new(),
                provider: provider.clone(),
                model: model.clone(),
                preferences_json: "{}".to_owned(),
                deadline_unix,
                agent_id: Some(agent_uuid.to_string()),
                coder_family,
            })
            .await?;
        let _ = self
            .deps
            .db
            .record_worker_session(order_up_db::RecordWorkerSessionRequest {
                run_id: final_run_id.clone(),
                attempt: 1,
                role: "implement".to_owned(),
                session_uuid: session_uuid.to_string(),
                agent_id: Some(agent_uuid.to_string()),
                workspace_id: None,
                provider,
                model,
                status: "running".to_owned(),
                outcome: Some("attached".to_owned()),
            })
            .await;

        Ok(json!({
            "run_id": final_run_id,
            "identifier": final_identifier,
            "target_id": target_id,
            "stage": final_stage,
            "agent_id": agent_uuid.to_string(),
            "base": base,
            "order_id": final_order_id,
            "deduplicated": deduplicated,
            "paseo_binding": binding_out,
            "message": "Attached session to order up.",
        }))
    }

    /// Deliver an owner's answer to a pending worker question tied to `(run_id, attempt, question_id)`.
    /// Re-validates owner, current attempt, and pending state; rejects stale or duplicate answers
    /// without side effects; never enqueues a second task or implies release approval.
    async fn rpc_reply_run_question(
        &self,
        request: &crate::rpc::ReplyRunQuestionRpcRequest,
        decision_issue_id: Option<i64>,
    ) -> Result<Value> {
        let run_id = request.run_id.trim().to_owned();
        let question_id = request.question_id.trim().to_owned();
        ensure!(!run_id.is_empty(), "Missing required field `run_id`");
        ensure!(
            !question_id.is_empty(),
            "Missing required field `question_id`"
        );
        let attempt = request.attempt;
        let answer = request.answer.trim().to_owned();
        if answer.is_empty() || answer.chars().count() > 12_000 {
            bail!("Answer must be between 1 and 12,000 characters.");
        }
        let reply_id = request
            .reply_id
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(ToOwned::to_owned);
        // Never accept an untrusted owner override from a caller; if an explicit
        // owner field is supplied it must match the configured controller owner.
        let owner = match request
            .owner
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            Some(supplied) if supplied != self.deps.config.owner => {
                return Err(order_up_db::OrderWriteError::Domain(
                    order_up_core::OrderUpError::Conflict(
                        "Only the configured run owner can answer this question.".to_owned(),
                    ),
                )
                .into());
            }
            _ => self.deps.config.owner.clone(),
        };

        let outcome = self
            .deps
            .db
            .answer_run_question(order_up_db::AnswerRunQuestionRequest {
                decision_issue_id,
                run_id: run_id.clone(),
                attempt,
                question_id: question_id.clone(),
                owner,
                answer: answer.clone(),
                reply_id,
            })
            .await?;

        let worker_prompt = format!(
            "Owner answer to your question ({}):\n\n{}\n\n\
             Continue the current task using this answer. Do not treat this reply as merge or production release approval.",
            outcome.question.prompt.chars().take(400).collect::<String>(),
            answer
        );
        let delivery = self
            .deliver_owner_answer(reply_delivery::OwnerAnswer {
                run_id: &run_id,
                attempt,
                run_stage: &outcome.run_stage,
                worker_agent_id: outcome.worker_agent_id.as_deref(),
                worker_prompt: &worker_prompt,
            })
            .await;
        Ok(delivery.to_response(&run_id, attempt, &question_id))
    }

    async fn rpc_land_queue_add(
        &self,
        request: &crate::rpc::LandQueueAddRpcRequest,
    ) -> Result<Value> {
        let pr_number = request.pr_number;
        ensure!(pr_number > 0, "Missing positive integer field `pr_number`");
        let registry = self.deps.config.load_registry();
        let (target_id, profile) = if let Some(tid) =
            request.target_id.as_deref().filter(|s| !s.is_empty())
        {
            let p = registry
                .targets
                .get(tid)
                .ok_or_else(|| anyhow!("Target `{tid}` is not enrolled"))?;
            (tid.to_owned(), p.clone())
        } else if let Some(repo) = request.repository.as_deref().filter(|s| !s.is_empty()) {
            registry
                .targets
                .iter()
                .find(|(_, p)| p.repository.eq_ignore_ascii_case(repo))
                .map(|(k, p)| (k.clone(), p.clone()))
                .ok_or_else(|| anyhow!("Repository `{repo}` is not enrolled in projects.toml"))?
        } else {
            bail!("Provide `repository` or `target_id`");
        };

        if profile.uses_git_queue()
            || profile.merge.mode != order_up_core::git_queue::MergeMode::Manual
        {
            bail!("This target requires an exact-head Git queue review. Use enqueue with the reviewed run.");
        }
        let info = self
            .deps
            .github
            .inspect_pr_for_landing(&profile.repository, pr_number)
            .await?;
        if info.state != PullRequestState::Open {
            bail!("PR #{pr_number} is not open ({:?})", info.state);
        }
        if info.is_draft {
            bail!("PR #{pr_number} is a draft; mark it ready for review before queueing");
        }
        let canonical_pr_url =
            format!("https://github.com/{}/pull/{pr_number}", profile.repository);
        if self
            .deps
            .db
            .read_handle()
            .is_workflow_proposal_pr_or_run(None, Some(&canonical_pr_url))
            .await?
        {
            bail!(
                "PR #{pr_number} is an owner-authorized workflow proposal (merge_mode=human_manual) and cannot enter the automated land queue"
            );
        }
        let explicit_after = match request.after_pr.as_ref() {
            None | Some(Value::Null) => None,
            Some(v) => Some(
                v.as_u64()
                    .filter(|&n| n > 0)
                    .ok_or_else(|| anyhow!("`after_pr` must be a positive integer PR number"))?,
            ),
        };
        let detected_parent = if info.base_ref_name != profile.branch && explicit_after.is_none() {
            self.deps
                .github
                .open_pr_for_head_branch(&profile.repository, &info.base_ref_name)
                .await?
        } else {
            None
        };
        let depends_on_pr = stack_parent_for_enqueue(
            &info.base_ref_name,
            &profile.branch,
            explicit_after,
            detected_parent,
            pr_number,
        )
        .map_err(|msg| anyhow!("PR #{pr_number} {msg}"))?;
        if let Some(parent) = depends_on_pr {
            let edges: Vec<(u64, u64)> = self
                .deps
                .db
                .active_land_queue()
                .await?
                .iter()
                .filter(|e| e.repository.eq_ignore_ascii_case(&profile.repository))
                .filter_map(|e| e.depends_on_pr.map(|p| (e.pr_number, p)))
                .collect();
            if would_create_stack_cycle(&edges, pr_number, parent) {
                bail!("PR #{pr_number} depending on #{parent} would create a stack cycle");
            }
        }
        if info.head_ref_name.is_empty() || info.head_ref_oid.is_empty() {
            bail!("PR #{pr_number} is missing head branch or head commit OID");
        }

        let linked_run_id = self
            .deps
            .db
            .read_handle()
            .runs_for_canonical_pr(&profile.repository, pr_number)
            .await?
            .into_iter()
            .next()
            .map(|r| r.id);

        let queued_by = request
            .queued_by
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or(&self.deps.config.owner)
            .to_owned();

        let outcome = self
            .deps
            .db
            .enqueue_land_pr(EnqueueLandRequest {
                repository: profile.repository.clone(),
                target_id,
                pr_number,
                pr_url: info.url,
                branch: info.head_ref_name,
                base_branch: info.base_ref_name,
                queued_head: info.head_ref_oid,
                patch_id: None,
                run_id: linked_run_id,
                queued_by,
                depends_on_pr,
            })
            .await?;

        match outcome {
            EnqueueLandOutcome::Queued(entry) => {
                self.lock_tick_state()
                    .next_land_queue_by_repo
                    .remove(&profile.repository.to_ascii_lowercase());
                Ok(json!({
                    "status": "queued",
                    "entry": entry,
                    "message": match entry.depends_on_pr {
                        Some(parent) => format!(
                            "Queued PR #{} ({}) as a stack child blocked on parent PR #{parent}; it resumes after the parent merges. Do not push more commits while queued.",
                            entry.pr_number, entry.repository
                        ),
                        None => format!(
                            "Queued PR #{} ({}) for landing. Do not push more commits while queued.",
                            entry.pr_number, entry.repository
                        ),
                    },
                }))
            }
            EnqueueLandOutcome::AlreadyQueued(entry) => Ok(json!({
                "status": "already_queued",
                "entry": entry,
                "message": format!(
                    "PR #{} ({}) is already in the land queue ({}).",
                    entry.pr_number,
                    entry.repository,
                    entry.state.as_str()
                ),
            })),
        }
    }

    async fn rpc_land_queue_remove(
        &self,
        request: &crate::rpc::LandQueueRemoveRpcRequest,
    ) -> Result<Value> {
        let pr_number = request.pr_number;
        ensure!(pr_number > 0, "Missing positive integer field `pr_number`");
        let repository = if let Some(repo) = request.repository.as_deref().filter(|s| !s.is_empty())
        {
            repo.to_owned()
        } else if let Some(tid) = request.target_id.as_deref().filter(|s| !s.is_empty()) {
            let registry = self.deps.config.load_registry();
            registry
                .targets
                .get(tid)
                .map(|p| p.repository.clone())
                .ok_or_else(|| anyhow!("Target `{tid}` is not enrolled"))?
        } else {
            bail!("Provide `repository` or `target_id`");
        };
        let reason = request
            .reason
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or("Cancelled by user.")
            .to_owned();
        let entry = self
            .deps
            .db
            .cancel_land_pr(repository.clone(), pr_number, reason)
            .await?;
        if let Some(ref e) = entry {
            crate::land_queue::clear_entry_transient_state(&self.deps.db, e.id).await;
        }
        let cancelled = entry.is_some();
        let message = if cancelled {
            format!("Removed PR #{pr_number} ({repository}) from the land queue.")
        } else {
            format!("PR #{pr_number} ({repository}) is not actively queued for landing.")
        };
        Ok(json!({
            "cancelled": cancelled,
            "entry": entry,
            "message": message,
        }))
    }

    async fn rpc_land_queue_status(
        &self,
        request: &crate::rpc::LandQueueStatusRpcRequest,
    ) -> Result<Value> {
        let repository = request.repository.as_deref().filter(|s| !s.is_empty());
        let pr_number = request.pr_number;
        let branch = request.branch.as_deref().filter(|s| !s.is_empty());
        let active_only = request.active_only.unwrap_or(false);
        let limit = request.limit.unwrap_or(50).clamp(1, 200);
        let entries = self
            .deps
            .db
            .read_handle()
            .list_land_queue(repository, pr_number, branch, active_only, limit)
            .await?;
        let speculative_lanes = self
            .deps
            .db
            .read_handle()
            .list_speculative_lanes(repository, None, active_only, 20)
            .await?;
        Ok(json!({
            "entries": entries,
            "speculative_lanes": speculative_lanes,
        }))
    }

    async fn rpc_land_queue_resolve_feedback(
        &self,
        request: &crate::rpc::LandQueueResolveFeedbackRpcRequest,
    ) -> Result<Value> {
        ensure!(
            request.pr_number > 0,
            "Missing positive integer field `pr_number`"
        );
        let config = Arc::clone(&self.deps.config);
        let registry = tokio::task::spawn_blocking(move || config.try_load_registry())
            .await?
            .map_err(|_| anyhow!("Cannot verify current target enrollment"))?;
        let profile = match (request.target_id.as_deref(), request.repository.as_deref()) {
            (Some(tid), repo) => {
                let target = registry
                    .targets
                    .get(tid)
                    .ok_or_else(|| anyhow!("Target is not enrolled"))?;
                ensure!(
                    repo.is_none_or(|r| target.repository.eq_ignore_ascii_case(r)),
                    "Repository does not match target"
                );
                target
            }
            (None, Some(repo)) => registry
                .targets
                .values()
                .find(|p| p.repository.eq_ignore_ascii_case(repo))
                .ok_or_else(|| anyhow!("Repository is not enrolled in projects.toml"))?,
            (None, None) => bail!("Provide `repository` or `target_id`"),
        };

        // The HTTP RPC surface authenticates a single owner. Never take an
        // adjudicator identity from the request payload.
        let resolved_by = self.deps.config.owner.trim();
        ensure!(!resolved_by.is_empty(), "A configured owner is required");
        let resolution = crate::land_queue::external_feedback::record_trusted_resolution(
            &self.deps.db,
            &profile.repository,
            request.pr_number,
            &request.head_sha,
            &request.snapshot_digest,
            request.decision,
            resolved_by,
            &request.reason,
        )
        .await?;

        Ok(json!({
            "status": "resolved",
            "repository": profile.repository,
            "pr_number": request.pr_number,
            "resolution": resolution,
        }))
    }

    /// `action = "pr_verify"` (`order-up-pr verify`): launch an isolated verifier run for an
    /// open PR head so passing checks mint a trusted `VerificationReceipt` in SQLite that
    /// Land Queue promotes directly without re-running verification.
    async fn rpc_pr_verify(&self, request: &crate::rpc::PrVerifyRpcRequest) -> Result<Value> {
        Self::ensure_direct_queue_allowed()?;
        let pr_number = request.pr_number;
        ensure!(pr_number > 0, "Missing positive integer field `pr_number`");
        let registry = self.deps.config.load_registry();
        let (target_id, profile) = if let Some(tid) =
            request.target_id.as_deref().filter(|s| !s.is_empty())
        {
            let p = registry
                .targets
                .get(tid)
                .ok_or_else(|| anyhow!("Target `{tid}` is not enrolled"))?;
            (tid.to_owned(), p.clone())
        } else if let Some(repo) = request.repository.as_deref().filter(|s| !s.is_empty()) {
            registry
                .targets
                .iter()
                .find(|(_, p)| p.repository.eq_ignore_ascii_case(repo))
                .map(|(k, p)| (k.clone(), p.clone()))
                .ok_or_else(|| anyhow!("Repository `{repo}` is not enrolled in projects.toml"))?
        } else {
            bail!("Provide `repository` or `target_id`");
        };

        // Enforce execution_hold, builder reservation, and verifier readiness (fail-closed)
        // before spawning an isolated verifier job.
        if let Some(hold) = self.deps.db.setting_value("execution_hold").await? {
            if hold
                .get("enabled")
                .and_then(Value::as_bool)
                .unwrap_or(false)
            {
                let reason = hold
                    .get("reason")
                    .and_then(Value::as_str)
                    .unwrap_or("Execution is on hold.");
                bail!("Refusing to verify PR #{pr_number} while execution is on hold: {reason}");
            }
        }
        if is_builder_reserved(self.deps.config.builder_slot_helper.as_deref()).await {
            bail!("Builder is reserved; refusing to start PR verification.");
        }
        if !self.verifier_ready().await {
            bail!("Verification account is not ready; refusing to start PR verification.");
        }

        let info = self
            .deps
            .github
            .inspect_pr_for_landing(&profile.repository, pr_number)
            .await?;
        if info.state != PullRequestState::Open {
            bail!("PR #{pr_number} is not open ({:?})", info.state);
        }
        // Draft PRs targeting the default branch are intentionally allowed so developers and
        // agents can pre-verify a branch and mint a receipt before marking ready and queueing,
        // while stacked/non-default base branches are rejected so receipts stay pinned to the
        // enrolled target branch.
        if info.base_ref_name != profile.branch {
            bail!(
                "PR #{pr_number} targets `{}` rather than enrolled default branch `{}`",
                info.base_ref_name,
                profile.branch
            );
        }
        if info.head_ref_name.is_empty() || info.head_ref_oid.is_empty() {
            bail!("PR #{pr_number} is missing head branch or head commit OID");
        }

        // No filesystem calls under the scheduler mutex. Resolve the result
        // only after deduplication, before superseding an existing check.
        let admission = RolloutGuard::verification(&self.rollout_home);
        let key = (target_id.clone(), pr_number, info.head_ref_oid.clone());
        let mut st = self.lock_tick_state();
        st.pr_verify_tasks.retain(|_, t| !t.handle.is_finished());
        st.cancelled_pr_verify_handles.retain(|h| !h.is_finished());
        if let Some(existing) = st.pr_verify_tasks.get(&key) {
            return Ok(json!({
                "status": "already_running",
                "job_id": existing.job_id,
                "target_id": existing.target_id,
                "repository": existing.repository,
                "pr_number": existing.pr_number,
                "branch": existing.branch,
                "head": existing.head,
                "log_path": existing.log_path,
                "result_path": verification_report::path(&self.deps.config.state, &existing.job_id),
                "message": format!(
                    "Verification already running for {}#{} ({}).",
                    existing.repository,
                    existing.pr_number,
                    &existing.head[..existing.head.len().min(8)]
                ),
            }));
        }
        ensure!(
            !self.is_shutting_down(),
            "Controller is shutting down. Retry verification after restart."
        );
        let guard = admission
            .context("Cannot establish standalone PR verification admission")?
            .context("Controller switchover in progress. Retry verification after rollout.")?;
        // Cancel any superseded in-flight verification on an older head of the same PR.
        let superseded_keys: Vec<(String, u64, String)> = st
            .pr_verify_tasks
            .keys()
            .filter(|(t, p, h)| t == &target_id && *p == pr_number && h != &info.head_ref_oid)
            .cloned()
            .collect();
        for old_key in superseded_keys {
            if let Some(old_task) = st.pr_verify_tasks.remove(&old_key) {
                old_task.cancel.cancel();
                st.cancelled_pr_verify_handles.push(old_task.handle);
            }
        }
        if st.pr_verify_tasks.len() >= MAX_CONCURRENT_PR_VERIFIES {
            bail!(
                "Too many concurrent PR verifications running ({}/{}); wait for an active run to finish.",
                st.pr_verify_tasks.len(),
                MAX_CONCURRENT_PR_VERIFIES
            );
        }

        let job_id = Uuid::new_v4().hyphenated().to_string();
        let log_path = self
            .deps
            .config
            .state
            .join("logs")
            .join(format!("verify-{pr_number}-{}.log", &job_id[..8]));
        let log_path_str = log_path.display().to_string();
        let started_at = format_utc_seconds(self.deps.db.now());
        let cancel = CancellationToken::new();

        let guard = Arc::new(guard);
        let mut deps = self.land_queue_deps();
        // Bind only this job's runner. Detached teardown can outlive reporting.
        if let Some(bound) = deps.verifier.with_rollout_guard(Arc::clone(&guard)) {
            deps.verifier = bound;
        }
        let target_id_c = target_id.clone();
        let profile_c = profile.clone();
        let branch_c = info.head_ref_name.clone();
        let head_c = info.head_ref_oid.clone();
        let log_path_c = log_path.clone();
        let cancel_c = cancel.clone();
        let job_id_c = job_id.clone();
        let handle = tokio::spawn(async move {
            // The live task map drops superseded heads before cleanup completes.
            // The task owns admission until all terminal side effects finish.
            let _guard = guard;
            sandbox_status(
                &deps.config,
                deps.github.as_ref(),
                &profile_c,
                &head_c,
                "pending",
            )
            .await;
            let verify_span = tracing::info_span!(
                "land.pr_verify",
                target_id = %target_id_c,
                pr = pr_number
            );
            let result = run_standalone_pr_verify(
                &deps,
                &target_id_c,
                &profile_c,
                pr_number,
                &branch_c,
                &head_c,
                &log_path_c,
                cancel_c,
            )
            .instrument(verify_span)
            .await;
            let status = match &result {
                Err(err)
                    if matches!(
                        err.downcast_ref(),
                        Some(order_up_adapters::AdapterError::SandboxInfra { .. })
                    ) =>
                {
                    Some("error")
                }
                Ok(PrVerifyOutcome::Failed { .. }) | Err(_) => Some("failure"),
                _ => None,
            };
            if let Some(status) = status {
                sandbox_status(
                    &deps.config,
                    deps.github.as_ref(),
                    &profile_c,
                    &head_c,
                    status,
                )
                .await;
            }
            if let Err(error) =
                verification_report::record(&deps.config.state, &job_id_c, &head_c, &result)
            {
                tracing::warn!(job_id = %job_id_c, %error, "could not record standalone verification outcome");
            }
            match result {
                Ok(PrVerifyOutcome::AlreadyVerified {
                    receipt_id,
                    base_sha,
                    tree_sha,
                }) => {
                    tracing::info!(
                        job_id = %job_id_c,
                        repo = %profile_c.repository,
                        pr = pr_number,
                        receipt_id,
                        base = %&base_sha[..base_sha.len().min(8)],
                        tree = %&tree_sha[..tree_sha.len().min(8)],
                        "order-up pr_verify: reused existing verification receipt"
                    );
                }
                Ok(PrVerifyOutcome::Passed {
                    receipt_id,
                    base_sha,
                    tree_sha,
                    passed_stages,
                }) => {
                    tracing::info!(
                        job_id = %job_id_c,
                        repo = %profile_c.repository,
                        pr = pr_number,
                        receipt_id = ?receipt_id,
                        base = %&base_sha[..base_sha.len().min(8)],
                        tree = %&tree_sha[..tree_sha.len().min(8)],
                        stages = %passed_stages.join(","),
                        "order-up pr_verify: verification passed and receipt recorded"
                    );
                }
                Ok(PrVerifyOutcome::Failed { stage, detail }) => {
                    let excerpt: String = detail.chars().take(240).collect();
                    tracing::warn!(
                        job_id = %job_id_c,
                        repo = %profile_c.repository,
                        pr = pr_number,
                        stage = %stage,
                        log = %log_path_c.display(),
                        detail = %excerpt,
                        "order-up pr_verify: verification failed"
                    );
                }
                Ok(PrVerifyOutcome::Cancelled) => {
                    tracing::info!(
                        job_id = %job_id_c,
                        repo = %profile_c.repository,
                        pr = pr_number,
                        "order-up pr_verify: verification cancelled"
                    );
                }
                Err(err) => {
                    tracing::warn!(
                        job_id = %job_id_c,
                        repo = %profile_c.repository,
                        pr = pr_number,
                        error = %err,
                        "order-up pr_verify: execution error"
                    );
                }
            }
        });

        st.pr_verify_tasks.insert(
            key,
            InFlightPrVerifyTask {
                job_id: job_id.clone(),
                target_id: target_id.clone(),
                repository: profile.repository.clone(),
                pr_number,
                branch: info.head_ref_name.clone(),
                head: info.head_ref_oid.clone(),
                log_path: log_path_str.clone(),
                started_at,
                cancel,
                handle,
            },
        );

        let short_head = &info.head_ref_oid[..info.head_ref_oid.len().min(8)];
        Ok(json!({
            "status": "started",
            "job_id": job_id,
            "target_id": target_id,
            "repository": profile.repository,
            "pr_number": pr_number,
            "branch": info.head_ref_name,
            "head": info.head_ref_oid,
            "log_path": log_path_str,
            "result_path": verification_report::path(&self.deps.config.state, &job_id),
            "message": format!(
                "Verification started for {}#{} ({short_head}); receipt will be recorded on pass. Log: {log_path_str}",
                profile.repository, pr_number
            ),
        }))
    }

    pub async fn load_builder_watcher_state(&self) -> BuilderWatcherState {
        let stored = self
            .deps
            .db
            .setting_value(BUILDER_WATCHER_SETTING_KEY)
            .await
            .ok()
            .flatten();
        BuilderWatcherState::from_setting_or_default(
            stored,
            self.deps.config.builder_watcher.as_ref(),
        )
    }

    async fn update_builder_watcher_atomic<F>(&self, mutate: F) -> Result<BuilderWatcherState>
    where
        F: Fn(&mut BuilderWatcherState) + Send + Sync + 'static,
    {
        let seed = self.deps.config.builder_watcher.clone();
        let mutate = Arc::new(mutate);
        let updated = crate::retry_idempotent_write(|| {
            let seed_inner = seed.clone();
            let mutate_inner = Arc::clone(&mutate);
            self.deps.db.update_setting_atomic(
                BUILDER_WATCHER_SETTING_KEY.to_owned(),
                move |prev| {
                    let mut state =
                        BuilderWatcherState::from_setting_or_default(prev, seed_inner.as_ref());
                    mutate_inner(&mut state);
                    let val = serde_json::to_value(&state)
                        .map_err(|e| order_up_core::OrderUpError::InvalidData(e.to_string()))?;
                    Ok((val, state))
                },
            )
        })
        .await?;
        Ok(updated)
    }

    /// Execute one Builder Watcher tripwire check (and AI analysis pass when triggered or forced).
    pub async fn run_builder_watcher_pass(&self, force: bool) -> Result<BuilderWatcherState> {
        self.run_builder_watcher_pass_inner(force, true).await
    }

    async fn run_builder_watcher_pass_inner(
        &self,
        force: bool,
        allow_hygiene_trigger: bool,
    ) -> Result<BuilderWatcherState> {
        let _run_guard = self.watcher_run_lock.lock().await;
        let now = self.deps.db.now();
        let now_stamp = format_rfc3339(now);
        let state = self.load_builder_watcher_state().await;
        if !force && !state.config.enabled {
            return Ok(state);
        }

        // Respect builder reservation before starting any watcher AI work or remediation.
        if is_builder_reserved(self.deps.config.builder_slot_helper.as_deref()).await {
            let stamp = now_stamp.clone();
            return self
                .update_builder_watcher_atomic(move |cur| {
                    cur.last_tripwire_at = Some(stamp.clone());
                    cur.last_status = Some("skipped_reserved".to_owned());
                    cur.last_summary = Some(
                        "Builder is currently reserved (builder-slot); watcher skipped.".to_owned(),
                    );
                })
                .await;
        }

        let runs = self.deps.db.read_handle().all_runs().await?;
        let pending_slots = self
            .deps
            .db
            .pending_coder_cleanups()
            .await
            .unwrap_or_default();
        let land_entries = self
            .deps
            .db
            .read_handle()
            .list_land_queue(None, None, None, false, 50)
            .await
            .unwrap_or_default();
        let execution_hold = self
            .deps
            .db
            .setting_value("execution_hold")
            .await
            .ok()
            .flatten()
            .and_then(|v| v.get("enabled").and_then(Value::as_bool))
            .unwrap_or(false);
        let policy = self.deps.config.load_agent_policy_for_all_targets();
        let stored_agents = self.deps.db.setting_value("agents").await.ok().flatten();
        let prefs = policy.effective_preferences(stored_agents.as_ref());
        let (_paseo_ok, live_providers) = self.live_paseo_providers(false).await;
        let now_unix = now.unix_timestamp() as f64;
        let provider_cooldowns = self.provider_cooldowns(&policy, now_unix).await;

        let pool_dir = default_gate_pool_dir();
        let history_dir = default_gate_history_dir();
        let gate_history = tokio::task::spawn_blocking(move || {
            read_gate_history_diag(history_dir.as_deref(), now_unix)
        })
        .await
        .unwrap_or_else(|_| GateHistoryDiag {
            window_hours: 4,
            ..Default::default()
        });
        let mut snap = collect_diagnostic_snapshot_with_history(
            now,
            &self.deps.config.state,
            self.deps.config.min_free_disk_bytes,
            execution_hold,
            &runs,
            &pending_slots,
            &land_entries,
            &policy,
            &prefs,
            &live_providers,
            &provider_cooldowns,
            pool_dir.as_deref(),
            gate_history,
        );
        let alerts = evaluate_tripwire(&snap);
        if allow_hygiene_trigger && alerts.iter().any(|a| a.code == "disk_pressure") {
            self.maybe_spawn_disk_pressure_worktree_sweep().await;
        }

        let alert_signature = compute_alert_signature(&snap, &alerts);
        let Some(trigger) =
            decide_ai_wakeup(&state, &alerts, alert_signature.as_deref(), force, now)
        else {
            let stamp = now_stamp.clone();
            let clear_healthy = alerts.is_empty();
            return self
                .update_builder_watcher_atomic(move |cur| {
                    cur.last_tripwire_at = Some(stamp.clone());
                    if clear_healthy {
                        cur.last_status = Some("healthy".to_owned());
                        cur.last_alert_signature = None;
                    }
                    cur.last_error = None;
                    cur.prune_history(now);
                })
                .await;
        };

        let trigger_label = trigger.label();
        let (provider, model, mode, cwd) = match select_watcher_actor(
            &state.config,
            &policy,
            &prefs,
            &live_providers,
            &provider_cooldowns,
        )
        .and_then(|(provider, model, mode)| {
            let cwd = crate::builder_watcher::watcher_cwd(
                &self.deps.config.state,
                &provider,
                std::path::Path::new(crate::advisor::DEFAULT_COOK_WORK_ROOT),
            )?;
            Ok((provider, model, mode, cwd))
        }) {
            Ok(choice) => choice,
            Err(err) => {
                let stamp = now_stamp.clone();
                let trig = trigger_label.clone();
                let err_msg = err.to_string();
                return self
                    .update_builder_watcher_atomic(move |cur| {
                        cur.last_tripwire_at = Some(stamp.clone());
                        cur.last_ai_run_at = Some(stamp.clone());
                        cur.last_trigger = Some(trig.clone());
                        cur.last_status = Some("error".to_owned());
                        cur.last_error = Some(err_msg.clone());
                    })
                    .await;
            }
        };

        let watcher_run_uuid = Uuid::new_v4();
        let watcher_run_id = watcher_run_uuid.to_string();
        std::fs::create_dir_all(&self.deps.config.state)?;
        let schema_path = self
            .deps
            .config
            .state
            .join(format!("builder-watcher-schema-{watcher_run_uuid}.json"));
        std::fs::write(&schema_path, serde_json::to_vec(&watcher_verdict_schema())?)?;

        let prompt = build_watcher_prompt(&snap, &alerts, &trigger, &state, now);
        let session_result = self
            .deps
            .paseo
            .launch_builder_watcher(&LaunchWatcherRequest {
                run_id: watcher_run_uuid,
                provider: provider.clone(),
                model: model.clone(),
                mode,
                cwd,
                prompt,
                title: format!("Builder watcher · {trigger_label}"),
                schema_path: schema_path.clone(),
                wait_timeout: "5m".to_owned(),
                extra_labels: vec![
                    (
                        "order-up.watcher-mode".to_owned(),
                        state.config.mode.as_str().to_owned(),
                    ),
                    ("order-up.watcher-trigger".to_owned(), trigger_label.clone()),
                ],
            })
            .await;
        let _ = std::fs::remove_file(&schema_path);

        let session_result = match session_result {
            Ok(res) => res,
            Err(err) => {
                let stamp = now_stamp.clone();
                let trig = trigger_label.clone();
                let err_msg = format!("Paseo watcher session failed: {err}");
                return self
                    .update_builder_watcher_atomic(move |cur| {
                        cur.last_tripwire_at = Some(stamp.clone());
                        cur.last_ai_run_at = Some(stamp.clone());
                        cur.last_trigger = Some(trig.clone());
                        cur.last_status = Some("error".to_owned());
                        cur.last_error = Some(err_msg.clone());
                    })
                    .await;
            }
        };

        let paseo_agent_id = session_result.agent_id.map(|id| id.to_string());
        let verdict = match parse_watcher_verdict(&session_result.payload) {
            Ok(v) => v,
            Err(err) => {
                if let Some(aid) = session_result.agent_id {
                    let _ = self.deps.paseo.archive_agent(aid).await;
                }
                let stamp = now_stamp.clone();
                let trig = trigger_label.clone();
                let err_msg = err.to_string();
                return self
                    .update_builder_watcher_atomic(move |cur| {
                        cur.last_tripwire_at = Some(stamp.clone());
                        cur.last_ai_run_at = Some(stamp.clone());
                        cur.last_trigger = Some(trig.clone());
                        cur.last_status = Some("error".to_owned());
                        cur.last_error = Some(err_msg.clone());
                    })
                    .await;
            }
        };

        // Re-read latest config, builder reservation, and execution hold after the LLM session
        // so concurrent operator changes (pause, switch to shadow, hold, reservation) take effect immediately.
        let mut working_state = self.load_builder_watcher_state().await;
        let latest_mode = working_state.config.mode;
        let reserved_now =
            is_builder_reserved(self.deps.config.builder_slot_helper.as_deref()).await;
        let hold_now = self
            .deps
            .db
            .setting_value("execution_hold")
            .await
            .ok()
            .flatten()
            .and_then(|v| v.get("enabled").and_then(Value::as_bool))
            .unwrap_or(false);
        snap.execution_hold = hold_now || reserved_now;

        // Tier 0: Validate and either log (shadow) or execute (remediate) bounded actions.
        let mut action_records: Vec<WatcherActionRecord> = Vec::new();
        let mut planned_count = 0usize;
        let mut executed_count = 0usize;
        let mut planned_cooldowns: BTreeSet<String> = BTreeSet::new();
        let mut new_cooldowns: BTreeMap<String, String> = BTreeMap::new();
        let mut new_remediation_stamps: Vec<String> = Vec::new();
        let budgets = self.deps.db.retry_budgets(self.retry_limits()).await?;
        for rem in &verdict.remediations {
            match validate_remediation(
                rem,
                &snap,
                &working_state,
                &runs,
                &budgets,
                planned_count,
                &planned_cooldowns,
                now,
            ) {
                RemediationCheck::Reject(why) => {
                    action_records.push(WatcherActionRecord {
                        action: rem.action.clone(),
                        target: rem.target.clone(),
                        session: rem.session.clone(),
                        reason: rem.reason.clone(),
                        outcome: "rejected".to_owned(),
                        detail: Some(why),
                    });
                }
                RemediationCheck::Allow { cooldown_key } => {
                    planned_count += 1;
                    planned_cooldowns.insert(cooldown_key.clone());
                    apply_planned_remediation_to_snapshot(rem, &mut snap);
                    match latest_mode {
                        WatcherMode::Shadow => {
                            action_records.push(WatcherActionRecord {
                                action: rem.action.clone(),
                                target: rem.target.clone(),
                                session: rem.session.clone(),
                                reason: rem.reason.clone(),
                                outcome: "shadow_would_execute".to_owned(),
                                detail: None,
                            });
                        }
                        WatcherMode::Remediate => {
                            match self.execute_watcher_remediation(rem, &policy).await {
                                Ok(msg) => {
                                    executed_count += 1;
                                    new_cooldowns.insert(cooldown_key, now_stamp.clone());
                                    new_remediation_stamps.push(now_stamp.clone());
                                    action_records.push(WatcherActionRecord {
                                        action: rem.action.clone(),
                                        target: rem.target.clone(),
                                        session: rem.session.clone(),
                                        reason: rem.reason.clone(),
                                        outcome: "executed".to_owned(),
                                        detail: Some(msg),
                                    });
                                }
                                Err(err) => {
                                    action_records.push(WatcherActionRecord {
                                        action: rem.action.clone(),
                                        target: rem.target.clone(),
                                        session: rem.session.clone(),
                                        reason: rem.reason.clone(),
                                        outcome: "failed".to_owned(),
                                        detail: Some(err.to_string()),
                                    });
                                }
                            }
                        }
                    }
                }
            }
        }

        // Tier 1: File deduplicated `kitchen-proposed` systemic bottleneck issues.
        let prev_filed_keys: BTreeSet<String> =
            working_state.filed_fingerprints.keys().cloned().collect();
        let issues_filed = file_proposed_issues(
            self.deps.tracker.as_ref(),
            &self.deps.config.report_project,
            &verdict.proposed_issues,
            &mut working_state,
            now,
        )
        .await;
        let new_filed: Vec<(String, crate::builder_watcher::FiledIssueRecord)> = working_state
            .filed_fingerprints
            .iter()
            .filter(|(k, _)| !prev_filed_keys.contains(*k))
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();

        // Auto-dismiss any open escalations the watcher verified have cleared.
        let (resolved_fps, resolved_agents_to_archive) =
            apply_resolved_escalations(&mut working_state, &verdict.resolved_fingerprints, now);
        let resolved_fp_set: BTreeSet<String> = resolved_fps.iter().cloned().collect();

        // Tier 2: Escalate anything the watcher cannot safely fix to the owner in Paseo.
        let prev_open_fps: BTreeSet<String> = working_state
            .open_escalations()
            .map(|e| e.fingerprint.clone())
            .collect();
        let escalations_raised = record_escalations(
            self.deps.tracker.as_ref(),
            &self.deps.config.report_project,
            &self.deps.config.owner,
            &verdict.escalations,
            &watcher_run_id,
            paseo_agent_id.as_deref(),
            &mut working_state,
            now,
        )
        .await;
        let new_escalations: Vec<crate::builder_watcher::WatcherEscalation> = working_state
            .active_escalations
            .iter()
            .filter(|e| !e.dismissed && !prev_open_fps.contains(&e.fingerprint))
            .cloned()
            .collect();

        // Keep Paseo tidy: archive quiet watcher threads; leave escalation threads visible in Paseo.
        if escalations_raised.is_empty() {
            if let Some(aid) = session_result.agent_id {
                let _ = self.deps.paseo.archive_agent(aid).await;
            }
        }

        let run_status = if !escalations_raised.is_empty() {
            "escalated".to_owned()
        } else if executed_count > 0 {
            "remediated".to_owned()
        } else if !action_records.is_empty() || !issues_filed.is_empty() {
            "shadow_findings".to_owned()
        } else {
            verdict.status.clone()
        };

        let is_audit_run = matches!(
            trigger,
            WakeupTrigger::PeriodicAudit | WakeupTrigger::Manual
        );
        // Keep advisory evidence outside the model prompt and all action paths.
        let mut summary_copy = verdict.summary;
        let throughput = if is_audit_run {
            let db = self.deps.db.read_handle();
            tokio::time::timeout(
                std::time::Duration::from_secs(2),
                crate::builder_watcher::throughput::collect(&db, &runs, now, &working_state),
            )
            .await
            .ok()
            .flatten()
        } else {
            None
        };
        if let Some(report) = &throughput {
            summary_copy.push('\n');
            summary_copy.push_str(report);
        }
        let run_record = WatcherRunRecord {
            run_id: watcher_run_id,
            at: now_stamp.clone(),
            trigger: trigger_label.clone(),
            mode: latest_mode,
            status: run_status.clone(),
            provider: Some(provider),
            model: Some(model),
            summary: summary_copy.clone(),
            tripwire_codes: alerts.into_iter().map(|a| a.code).collect(),
            actions: action_records,
            issues_filed,
            escalations_raised: escalations_raised.clone(),
            paseo_agent_id,
        };
        let resolved_for_merge = resolved_fp_set.clone();
        let sig_for_merge = alert_signature.clone();

        // Atomically merge pass outputs onto the latest DB state so concurrent `configure`
        // or `dismiss_escalation` edits made during the LLM call are preserved.
        let saved = self
            .update_builder_watcher_atomic(move |cur| {
                cur.last_tripwire_at = Some(now_stamp.clone());
                cur.last_ai_run_at = Some(now_stamp.clone());
                if is_audit_run {
                    cur.last_audit_at = Some(now_stamp.clone());
                    if throughput.is_some() {
                        cur.last_throughput_report.clone_from(&throughput);
                    }
                }
                cur.last_trigger = Some(trigger_label.clone());
                cur.last_status = Some(run_status.clone());
                cur.last_summary = Some(summary_copy.clone());
                cur.last_error = None;
                cur.last_alert_signature = sig_for_merge.clone();
                for (k, v) in &new_cooldowns {
                    cur.action_cooldowns.insert(k.clone(), v.clone());
                }
                cur.recent_remediation_timestamps
                    .extend(new_remediation_stamps.iter().cloned());
                for (k, v) in &new_filed {
                    cur.filed_fingerprints.insert(k.clone(), v.clone());
                }
                if !resolved_for_merge.is_empty() {
                    for esc in &mut cur.active_escalations {
                        if !esc.dismissed && resolved_for_merge.contains(&esc.fingerprint) {
                            esc.dismissed = true;
                            esc.dismissed_at = Some(now_stamp.clone());
                        }
                    }
                }
                for esc in &new_escalations {
                    cur.active_escalations
                        .retain(|e| e.fingerprint != esc.fingerprint);
                    cur.active_escalations.insert(0, esc.clone());
                }
                cur.push_run(run_record.clone());
                cur.prune_history(now);
            })
            .await?;

        // Archive Paseo threads for escalations resolved by the watcher, unless another
        // still-open escalation references the same session.
        if !resolved_agents_to_archive.is_empty() {
            let still_open_agents: BTreeSet<&str> = saved
                .open_escalations()
                .filter_map(|e| e.paseo_agent_id.as_deref())
                .collect();
            for aid_str in resolved_agents_to_archive {
                if !still_open_agents.contains(aid_str.as_str()) {
                    if let Ok(aid) = Uuid::parse_str(&aid_str) {
                        let _ = self.deps.paseo.archive_agent(aid).await;
                    }
                }
            }
        }

        // Immediately refresh `order_up_board` when escalations change so Paseo notifies right away.
        if !escalations_raised.is_empty() || !resolved_fps.is_empty() {
            let _ = self.refresh_workstreams_board(now).await;
        }
        Ok(saved)
    }

    async fn execute_watcher_remediation(
        &self,
        rem: &crate::builder_watcher::ProposedRemediation,
        policy: &crate::config::AgentPolicy,
    ) -> Result<String> {
        match rem.action.as_str() {
            "prefer_provider" | "disable_provider" => {
                let op = rem.action.clone();
                let target = rem.target.clone();
                let policy_for_tx = policy.clone();
                self.deps
                    .db
                    .update_setting_atomic("agents".to_owned(), move |prev| {
                        let mut prefs = policy_for_tx.effective_preferences(prev.as_ref());
                        let resolved =
                            policy_for_tx
                                .resolve_provider_name(&target)
                                .ok_or_else(|| {
                                    order_up_core::OrderUpError::InvalidData(format!(
                                        "Unknown provider: {target}"
                                    ))
                                })?;
                        if op == "prefer_provider" {
                            prefs.disabled.retain(|p| p != &resolved);
                            prefs.order.retain(|p| p != &resolved);
                            prefs.order.insert(0, resolved);
                        } else {
                            if !prefs.disabled.contains(&resolved) {
                                prefs.disabled.push(resolved.clone());
                            }
                            if prefs.coder.as_deref() == Some(resolved.as_str()) {
                                prefs.coder = None;
                            }
                            if prefs.reviewer.as_deref() == Some(resolved.as_str()) {
                                prefs.reviewer = None;
                            }
                        }
                        prefs = policy_for_tx.effective_preferences(Some(
                            &serde_json::to_value(&prefs).unwrap_or(Value::Null),
                        ));
                        prefs.revision += 1;
                        let val = serde_json::to_value(&prefs)
                            .map_err(|e| order_up_core::OrderUpError::InvalidData(e.to_string()))?;
                        Ok((val, ()))
                    })
                    .await?;
                Ok(format!("Applied `{}` for `{}`.", rem.action, rem.target))
            }
            "release_coder_slot" => {
                let session = rem
                    .session
                    .as_deref()
                    .filter(|s| !s.is_empty())
                    .ok_or_else(|| anyhow!("Missing session UUID"))?;
                self.deps
                    .db
                    .release_coder_slot(rem.target.clone(), session.to_owned())
                    .await?;
                self.wake();
                Ok(format!(
                    "Released orphaned coder slot `{session}` for run `{}`.",
                    rem.target
                ))
            }
            "retry_run" => {
                let run = self
                    .deps
                    .db
                    .read_handle()
                    .run_by_id(&rem.target)
                    .await?
                    .ok_or_else(|| anyhow!("Run not found"))?;
                let issue = self.deps.tracker.issue(run.issue_id, None).await?;
                let registry = self.deps.config.load_registry();
                let profile = registry
                    .targets
                    .get(&run.target_id)
                    .ok_or_else(|| anyhow!("Target not enrolled"))?;
                self.deps
                    .db
                    .queue_retry(
                        run.id.clone(),
                        self.deps.config.limits.max_attempts as i64,
                        self.deps.config.limits.max_setup_failures,
                        self.attempt_ceiling(),
                        profile.digest(),
                        issue_fingerprint(&issue),
                    )
                    .await?;
                self.wake();
                Ok(format!("Queued bounded retry for run `{}`.", rem.target))
            }
            other => bail!("Unsupported remediation action: {other}"),
        }
    }

    async fn rpc_builder_watcher(
        &self,
        request: &crate::rpc::BuilderWatcherRpcRequest,
    ) -> Result<Value> {
        let operation = request.operation.as_deref().unwrap_or("status");
        match operation {
            "status" => {
                let state = self.load_builder_watcher_state().await;
                Ok(json!({ "builder_watcher": state }))
            }
            "configure" => {
                Self::ensure_direct_queue_allowed()?;
                let seed = self.deps.config.builder_watcher.clone();
                let req_clone = request.clone();
                let updated = self
                    .deps
                    .db
                    .update_setting_atomic(BUILDER_WATCHER_SETTING_KEY.to_owned(), move |prev| {
                        let mut state =
                            BuilderWatcherState::from_setting_or_default(prev, seed.as_ref());
                        if let Some(enabled) = req_clone.enabled {
                            state.config.enabled = enabled;
                        }
                        if let Some(mode_str) = req_clone.mode.as_deref() {
                            state.config.mode = match mode_str {
                                "shadow" => WatcherMode::Shadow,
                                "remediate" => WatcherMode::Remediate,
                                other => {
                                    return Err(order_up_core::OrderUpError::InvalidData(format!(
                                        "Invalid builder watcher mode: {other}"
                                    )));
                                }
                            };
                        }
                        if let Some(v) = req_clone.tripwire_interval_secs {
                            state.config.tripwire_interval_secs = v;
                        }
                        if let Some(v) = req_clone.audit_interval_secs {
                            state.config.audit_interval_secs = v;
                        }
                        if let Some(v) = req_clone.anomaly_cooldown_secs {
                            state.config.anomaly_cooldown_secs = v;
                        }
                        if let Some(v) = req_clone.max_remediations_per_hour {
                            state.config.max_remediations_per_hour = v as usize;
                        }
                        if let Some(v) = req_clone.max_issues_per_day {
                            state.config.max_issues_per_day = v as usize;
                        }
                        if let Some(provider_val) = req_clone.provider.as_ref() {
                            state.config.provider = provider_val
                                .as_deref()
                                .map(str::trim)
                                .filter(|s| !s.is_empty())
                                .map(ToOwned::to_owned);
                        }
                        if let Some(model_val) = req_clone.model.as_ref() {
                            state.config.model = model_val
                                .as_deref()
                                .map(str::trim)
                                .filter(|s| !s.is_empty())
                                .map(ToOwned::to_owned);
                        }
                        state.config = state.config.clamped();
                        let val = serde_json::to_value(&state)
                            .map_err(|e| order_up_core::OrderUpError::InvalidData(e.to_string()))?;
                        Ok((val, state))
                    })
                    .await?;
                // Reset next tripwire timer so enabling takes effect promptly.
                self.lock_tick_state().next_builder_watcher = None;
                let msg = if updated.config.enabled {
                    format!(
                        "Builder watcher enabled ({} mode).",
                        updated.config.mode.as_str()
                    )
                } else {
                    "Builder watcher paused.".to_owned()
                };
                Ok(json!({ "builder_watcher": updated, "message": msg }))
            }
            "run_now" => {
                Self::ensure_direct_queue_allowed()?;
                let sync = request.sync.unwrap_or(false);
                if sync {
                    let state = self.run_builder_watcher_pass(true).await?;
                    return Ok(json!({
                        "builder_watcher": state,
                        "message": "Builder watcher review finished.",
                    }));
                }
                let already_running = {
                    let mut st = self.lock_tick_state();
                    if st
                        .builder_watcher_task
                        .as_ref()
                        .is_some_and(|h| h.is_finished())
                    {
                        st.builder_watcher_task = None;
                    }
                    if st.builder_watcher_task.is_some() {
                        true
                    } else {
                        let ctrl = self.clone();
                        let handle = tokio::spawn(async move {
                            if let Err(err) = ctrl.run_builder_watcher_pass(true).await {
                                tracing::warn!(error = %err, "order-up-controller: manual builder watcher run failed");
                            }
                        });
                        st.builder_watcher_task = Some(handle);
                        false
                    }
                };
                let state = self.load_builder_watcher_state().await;
                let message = if already_running {
                    "Builder watcher review is already running."
                } else {
                    "Builder watcher review started."
                };
                Ok(json!({
                    "builder_watcher": state,
                    "message": message,
                }))
            }
            "dismiss_escalation" => {
                let target = request
                    .fingerprint
                    .as_deref()
                    .or(request.id.as_deref())
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .ok_or_else(|| anyhow!("Missing escalation fingerprint or id"))?
                    .to_owned();
                let seed = self.deps.config.builder_watcher.clone();
                let now_stamp = format_rfc3339(self.deps.db.now());
                let (updated, to_archive) = self
                    .deps
                    .db
                    .update_setting_atomic(BUILDER_WATCHER_SETTING_KEY.to_owned(), move |prev| {
                        let mut state =
                            BuilderWatcherState::from_setting_or_default(prev, seed.as_ref());
                        let mut found = false;
                        let mut dismissed_agents = Vec::new();
                        for esc in &mut state.active_escalations {
                            if esc.fingerprint == target || esc.id == target {
                                esc.dismissed = true;
                                esc.dismissed_at = Some(now_stamp.clone());
                                if let Some(ref aid) = esc.paseo_agent_id {
                                    dismissed_agents.push(aid.clone());
                                }
                                found = true;
                            }
                        }
                        if !found {
                            return Err(order_up_core::OrderUpError::NotFound(format!(
                                "Watcher escalation `{target}` not found"
                            )));
                        }
                        let still_open_agents: BTreeSet<&str> = state
                            .open_escalations()
                            .filter_map(|e| e.paseo_agent_id.as_deref())
                            .collect();
                        dismissed_agents.retain(|a| !still_open_agents.contains(a.as_str()));
                        let val = serde_json::to_value(&state)
                            .map_err(|e| order_up_core::OrderUpError::InvalidData(e.to_string()))?;
                        Ok((val, (state, dismissed_agents)))
                    })
                    .await?;
                // Archive the escalation's Paseo session so it doesn't resurface as a ghost `YOUR CALL` card.
                for aid_str in to_archive {
                    if let Ok(aid) = Uuid::parse_str(&aid_str) {
                        let _ = self.deps.paseo.archive_agent(aid).await;
                    }
                }
                let _ = self.refresh_workstreams_board(self.deps.db.now()).await;
                Ok(json!({
                    "builder_watcher": updated,
                    "message": "Escalation dismissed.",
                }))
            }
            other => bail!("Unknown builder_watcher operation: {other}"),
        }
    }
}

/// Concrete parameters required to initiate a new order split.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StartSplit {
    pub kind: String,
    pub title: String,
    pub description: Option<String>,
}

impl StartSplit {
    pub fn new(
        kind: impl Into<String>,
        title: impl Into<String>,
        description: Option<String>,
    ) -> Result<Self> {
        let kind = kind.into();
        let title = title.into();
        if kind.trim().is_empty() {
            bail!("Split kind must not be empty");
        }
        if title.trim().is_empty() {
            bail!("Split title must not be empty");
        }
        Ok(Self {
            kind,
            title,
            description,
        })
    }
}

/// Whether [`Controller::execute_split`] starts a new split or retries an existing pending one.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SplitExecutionMode {
    Start(StartSplit),
    Retry,
}

impl SplitExecutionMode {
    pub fn is_retry(&self) -> bool {
        matches!(self, Self::Retry)
    }
}

#[derive(Debug, Clone)]
pub struct ExecuteSplitRequest {
    pub order_id: String,
    pub expected_rev: i64,
    pub actor: order_up_core::Actor,
    pub reason: String,
    pub mode: SplitExecutionMode,
}

#[derive(Debug, Clone)]
pub struct HealthStatus {
    pub worker_ready: bool,
    pub controller_live: bool,
    pub message: String,
}

pub fn issue_fingerprint(issue: &Issue) -> String {
    let payload = format!(
        "{}\n{}",
        issue.title.trim(),
        issue.description.as_deref().unwrap_or_default().trim()
    );
    hex::encode(Sha256::digest(payload.as_bytes()))
}

struct TrackerlessIds {
    prefix: &'static str,
    run: Uuid,
    issue: Uuid,
}

impl TrackerlessIds {
    fn fresh(prefix: &'static str) -> Self {
        let run = Uuid::new_v4();
        Self {
            prefix,
            run,
            issue: run,
        }
    }
}

pub(crate) fn synthetic_trackerless_issue_id(run_uuid: Uuid) -> i64 {
    let bytes = run_uuid.as_bytes();
    let raw = u64::from_be_bytes([
        bytes[0], bytes[1], bytes[2], bytes[3], bytes[4], bytes[5], bytes[6], bytes[7],
    ]);
    // Keep within JS Number.MAX_SAFE_INTEGER (53-bit signed safe range) for JSON UI clients.
    let positive = (raw & 0x000f_ffff_ffff_ffff).max(1);
    -(positive as i64)
}

fn validate_trackerless_identifier(ident: &str) -> Result<()> {
    let ok = !ident.is_empty()
        && ident.len() <= 48
        && ident
            .bytes()
            .next()
            .is_some_and(|b| b.is_ascii_alphanumeric())
        && ident
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_');
    if !ok {
        bail!(
            "identifier `{ident}` must start with an alphanumeric character and contain 1-48 ASCII letters, digits, hyphens, or underscores."
        );
    }
    Ok(())
}

fn parse_regression_fix_task_spec(task_val: &Value) -> Result<String> {
    let obj = task_val
        .as_object()
        .ok_or_else(|| anyhow!("Structured task payload must be a JSON object."))?;
    let kind = obj.get("kind").and_then(Value::as_str).unwrap_or_default();
    if kind != REGRESSION_FIX_TASK {
        bail!("Structured maintenance tasks are not enabled on this controller yet.");
    }
    let test = obj
        .get("test")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty() && s.len() <= 256)
        .ok_or_else(|| anyhow!("regression-fix task requires an exact Rust test name (`test`)."))?;
    if !crate::nightly::is_exact_rust_test_name(test) {
        bail!("Invalid exact Rust test name `{test}` for regression-fix task.");
    }
    let workspace = obj
        .get("workspace")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or(".");
    let valid_ws = workspace == "."
        || (workspace.len() <= 200
            && workspace.split('/').all(|part| {
                !part.is_empty()
                    && part != "."
                    && part != ".."
                    && part
                        .bytes()
                        .next()
                        .is_some_and(|b| b.is_ascii_alphanumeric() || b == b'_')
                    && part
                        .bytes()
                        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'.' | b'-'))
            }));
    if !valid_ws {
        bail!("Invalid workspace `{workspace}` for regression-fix task.");
    }
    let mut inputs = serde_json::Map::new();
    inputs.insert("kind".into(), json!(REGRESSION_FIX_TASK));
    inputs.insert("workspace".into(), json!(workspace));
    inputs.insert("test".into(), json!(test));
    if let Some(report) = obj
        .get("report")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        if report.len() > 8192 {
            bail!("regression-fix task report exceeds 8 KiB.");
        }
        inputs.insert("report".into(), json!(report));
    }
    Ok(serde_json::to_string(&json!({ "inputs": inputs }))?)
}

fn validate_pr_repository(pr: &PrRef, target_id: &str, repository: &str) -> Result<()> {
    let repo = pr.repo().path().as_str();
    ensure!(
        repo.eq_ignore_ascii_case(repository),
        "pr_url repository `{repo}` does not match target `{target_id}` repository `{repository}`."
    );
    Ok(())
}

fn validate_safe_branch(branch: &str) -> Result<()> {
    let ok = !branch.is_empty()
        && branch.len() <= 200
        && !branch.starts_with('-')
        && !branch.starts_with('/')
        && !branch.ends_with('/')
        && !branch.contains("..")
        && !branch.contains("//")
        && branch
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'/' | b'-' | b'_' | b'.'));
    if !ok {
        bail!("branch `{branch}` is not a safe Git branch name.");
    }
    Ok(())
}

pub(crate) fn trackerless_fingerprint(target_id: &str, title: &str, instructions: &str) -> String {
    use sha2::{Digest, Sha256};
    let mut hasher = Sha256::new();
    hasher.update(target_id.as_bytes());
    hasher.update(b"\0");
    hasher.update(title.as_bytes());
    hasher.update(b"\0");
    hasher.update(instructions.as_bytes());
    hex::encode(hasher.finalize())
}

fn req_str<'a>(val: &'a Value, key: &str) -> Result<&'a str> {
    val.get(key)
        .and_then(Value::as_str)
        .ok_or_else(|| anyhow!("Missing string field `{key}`"))
}

fn read_log_tail(path: &std::path::Path, max_bytes: usize) -> Option<String> {
    use std::io::{Read, Seek, SeekFrom};
    let mut f = File::open(path).ok()?;
    let len = f.metadata().ok()?.len();
    let start = len.saturating_sub(max_bytes as u64);
    f.seek(SeekFrom::Start(start)).ok()?;
    let mut buf = Vec::new();
    f.read_to_end(&mut buf).ok()?;
    Some(String::from_utf8_lossy(&buf).into_owned())
}

impl Controller {
    /// Return the current advisor routing policy and remaining call budget for `run_id`.
    pub async fn advisor_budget(
        &self,
        run_id: &str,
    ) -> Result<crate::advisor::AdvisorBudgetStatus> {
        let policy = self.deps.config.load_agent_policy();
        crate::advisor::advisor_budget_for_run(&self.deps.db, &policy, run_id).await
    }

    /// Execute a budget-checked, cross-provider advisor consultation for an active run.
    pub async fn consult_advisor(
        &self,
        req: crate::advisor::ConsultAdvisorRequest,
    ) -> Result<crate::advisor::ConsultAdvisorResponse> {
        let run = self
            .deps
            .db
            .read_handle()
            .run_by_id(&req.run_id)
            .await?
            .ok_or_else(|| anyhow!("Unknown run `{}`", req.run_id))?;
        let policy = self
            .deps
            .config
            .load_agent_policy_for_target(&run.target_id);
        let (_, providers) = self.live_paseo_providers(false).await;
        let available: BTreeSet<String> = providers
            .iter()
            .filter(|p| p.is_available())
            .map(|p| p.provider.clone())
            .collect();
        let now_unix = self.deps.db.now().unix_timestamp() as f64;
        let mut cooldowns = BTreeSet::new();
        for provider in policy.providers.keys() {
            let key = format!("provider_cooldown:{provider}");
            if let Ok(Some(val)) = self.deps.db.setting_value(&key).await {
                if val
                    .get("until")
                    .and_then(Value::as_f64)
                    .is_some_and(|u| u > now_unix)
                {
                    cooldowns.insert(provider.clone());
                }
            }
        }
        crate::advisor::ensure_active_run_for_advisor(&run)?;
        let checkout = crate::advisor::resolve_run_checkout_dir(&self.deps.config.state, &run);
        anyhow::ensure!(
            checkout.is_dir() && checkout.join(".git").exists(),
            "Active git checkout for run `{}` (attempt {}) does not exist",
            run.id,
            run.attempt
        );
        let run_uuid = Uuid::parse_str(&run.id).unwrap_or_else(|_| Uuid::new_v4());
        let background_workspace_id = crate::advisor::ensure_run_background_workspace_for_binding(
            &self.deps.db,
            self.deps.paseo.as_ref(),
            self.deps.config.runtime == order_up_core::config::RuntimeMode::Remote,
            crate::advisor::BackgroundWorkspacePolicy::BindingOrRemote,
            &run,
            run_uuid,
            &checkout,
        )
        .await?;
        crate::advisor::consult_advisor_for_run(
            &self.deps.db,
            self.deps.paseo.as_ref(),
            &policy,
            &available,
            &cooldowns,
            &run,
            &checkout,
            &req,
            background_workspace_id.as_deref(),
        )
        .await
    }

    /// Persists an explicit coder milestone checkpoint (via MCP tool `save_checkpoint`)
    /// along with a non-destructive worktree or remote snapshot (`LAB-173`).
    pub async fn save_checkpoint(
        &self,
        req: crate::advisor_mcp::SaveCheckpointRequest,
    ) -> Result<crate::advisor_mcp::SaveCheckpointResponse> {
        let run_id = req.run_id.trim();
        if run_id.is_empty() {
            bail!("save_checkpoint requires non-empty `run_id`");
        }
        let run = self
            .deps
            .db
            .read_handle()
            .run_by_id(run_id)
            .await?
            .ok_or_else(|| anyhow!("Run `{run_id}` not found"))?;
        crate::advisor::ensure_active_run_for_advisor(&run)?;

        let payload_json = serde_json::to_string(&json!({
            "completed_steps": req.completed_steps,
            "verified_checks": req.verified_checks,
            "next_step": req.next_step,
            "blockers": req.blockers,
            "branch": req.branch,
            "head": req.head,
        }))?;
        let event_id = format!("mcp:checkpoint:{}:{}", run.attempt, Uuid::new_v4());
        let _ = self
            .deps
            .db
            .append_attempt_events(
                run.id.clone(),
                run.attempt,
                vec![order_up_db::RecordAttemptEventRequest {
                    ts: None,
                    source: "mcp_checkpoint".to_owned(),
                    kind: "checkpoint".to_owned(),
                    tool_name: Some("save_checkpoint".to_owned()),
                    target: req.next_step.clone(),
                    status: Some("ok".to_owned()),
                    summary: payload_json,
                    digest: req.head.clone(),
                    source_event_id: event_id,
                }],
            )
            .await?;

        let session = self
            .deps
            .db
            .coding_session(&run.id, run.attempt)
            .await
            .ok()
            .flatten();
        let base_sha = session
            .as_ref()
            .map(|s| s.base.as_str())
            .or(run.base.as_deref())
            .unwrap_or_default()
            .to_owned();
        let repo = crate::pipeline::run_work_dir(&self.deps.config.state, &run.id, run.attempt);

        let cp_id = if self.deps.config.buzz.is_some()
            || self.deps.config.runtime == order_up_core::config::RuntimeMode::Remote
        {
            let sandbox = match (
                self.deps.sandbox_control.as_ref(),
                session.as_ref().map(|s| s.session.as_str()),
            ) {
                (Some(sc), Some(sid)) => sc.checkpoint_status(sid).await.ok().flatten(),
                _ => None,
            };
            crate::checkpoints::capture_remote_checkpoint(
                &self.deps.db,
                crate::checkpoints::RemoteCheckpointCaptureParams {
                    run: &run,
                    base_sha: &base_sha,
                    trigger: "mcp",
                    provider: session.as_ref().map(|s| s.provider.as_str()),
                    model: session.as_ref().map(|s| s.model.as_str()),
                    last_error: None,
                    sandbox: sandbox.as_ref(),
                    remote_branch: req.branch.as_deref().or(run.published_branch.as_deref()),
                    head_sha: req.head.as_deref().or(run.head.as_deref()),
                    tree_sha: run.tree.as_deref(),
                },
            )
            .await?
        } else {
            crate::checkpoints::capture_local_worktree_checkpoint(
                self.deps.runner.as_ref(),
                &self.deps.db,
                crate::checkpoints::LocalCheckpointCaptureParams {
                    run: &run,
                    repo: &repo,
                    inputs_dir: &self.deps.inputs_dir,
                    base_sha: &base_sha,
                    trigger: "mcp",
                    provider: session.as_ref().map(|s| s.provider.as_str()),
                    model: session.as_ref().map(|s| s.model.as_str()),
                    last_error: None,
                    skip_if_tree_unchanged: false,
                },
            )
            .await?
        };
        let cp_id = cp_id.ok_or_else(|| {
            anyhow!("Checkpoint storage is unavailable (database requires migration 0013)")
        })?;
        let storage_kind = self
            .deps
            .db
            .latest_run_checkpoint(&run.id, Some(run.attempt))
            .await
            .ok()
            .flatten()
            .map(|c| c.storage_kind)
            .unwrap_or_else(|| "metadata_only".to_owned());

        Ok(crate::advisor_mcp::SaveCheckpointResponse {
            checkpoint_id: cp_id,
            run_id: run.id,
            attempt: run.attempt,
            storage_kind,
            recorded_steps: req.completed_steps.len(),
            recorded_checks: req.verified_checks.len(),
        })
    }
}

#[async_trait::async_trait]
impl crate::advisor_mcp::AdvisorMcpBackend for Controller {
    async fn history(
        &self,
        target: &str,
        request: order_up_db::history::HistoryRequest,
    ) -> Result<Value> {
        // The single-owner transport can access registered targets. Bind reads to
        // the current profile so reusing a target ID cannot expose another repo.
        let registry = self.deps.config.load_registry();
        let profile = registry
            .targets
            .get(target)
            .filter(|p| !p.repository.trim().is_empty())
            .ok_or_else(|| anyhow!("Unknown history target"))?;
        let data = self
            .deps
            .db
            .read_handle()
            .history(target, &profile.repository, &profile.digest(), request)
            .await?;
        Ok(json!({"repository":profile.repository, "history":data}))
    }

    async fn consult_advisor(
        &self,
        req: crate::advisor::ConsultAdvisorRequest,
    ) -> Result<crate::advisor::ConsultAdvisorResponse> {
        Controller::consult_advisor(self, req).await
    }

    async fn advisor_budget(&self, run_id: &str) -> Result<crate::advisor::AdvisorBudgetStatus> {
        Controller::advisor_budget(self, run_id).await
    }

    async fn save_checkpoint(
        &self,
        req: crate::advisor_mcp::SaveCheckpointRequest,
    ) -> Result<crate::advisor_mcp::SaveCheckpointResponse> {
        Controller::save_checkpoint(self, req).await
    }
}

fn format_cluster_wait_summary(view: &CapacityView, verdict: &CapacityVerdict) -> String {
    match verdict {
        CapacityVerdict::QuotaExhausted { .. } => {
            let active = view.usage.running.saturating_add(view.usage.pending);
            let hard = view.limits.concurrent.or(view.limits.pods).unwrap_or(0);
            format!(
                "Waiting for Kubernetes Sandbox quota in {} ({active}/{hard}; {}).",
                view.source,
                verdict.describe()
            )
        }
        _ => format!(
            "Waiting for Kubernetes capacity in {}: {}.",
            view.source,
            verdict.describe()
        ),
    }
}

#[test]
fn last_controller_guard_releases_lock_even_with_an_inherited_descriptor() {
    let state = tempfile::tempdir().unwrap();
    let server = Arc::new(ControllerLock::acquire(state.path()).unwrap());
    let controller = Arc::clone(&server);
    // Like a descriptor inherited at fork, this shares the open file description.
    let inherited = server.file.try_clone().unwrap();

    drop(controller);
    assert!(ControllerLock::acquire(state.path()).is_err());
    drop(server);
    let _next_writer = ControllerLock::acquire(state.path()).unwrap();
    drop(inherited);
    assert!(ControllerLock::acquire(state.path()).is_err());
}

#[cfg(test)]
mod paseo_selector_tests {
    use super::{format_cluster_wait_summary, paseo_daemon_selector, ControllerDeps};
    use crate::config::{ClusterSettings, ControllerConfig};
    use order_up_adapters::cluster::{classify_cluster_capacity, ClusterCapacityPolicy};
    use order_up_core::capacity::{CapacityScope, CapacityVerdict};
    use order_up_core::config::RuntimeMode;
    use std::path::Path;
    use std::sync::Arc;

    #[test]
    fn host_or_home_selects_the_daemon_and_both_are_refused() {
        let (home, host) =
            paseo_daemon_selector(Some("127.0.0.1:6767".into()), None, Some("/u".into())).unwrap();
        assert_eq!(host.as_deref(), Some("127.0.0.1:6767"));
        assert_eq!(home, Path::new("/u/.paseo"));

        let (home, host) =
            paseo_daemon_selector(Some("".into()), Some("/p".into()), Some("/u".into())).unwrap();
        assert_eq!((home.as_path(), host), (Path::new("/p"), None));

        let (home, host) = paseo_daemon_selector(None, None, None).unwrap();
        assert_eq!((home.as_path(), host), (Path::new("/tmp/.paseo"), None));

        assert!(paseo_daemon_selector(Some("h:1".into()), Some("/p".into()), None).is_err());
    }

    #[tokio::test]
    async fn local_runtime_refuses_cluster_backend_configuration() {
        let tmp = tempfile::tempdir().unwrap();
        let (wdb, _writer) =
            order_up_db::OrderUpWriteDb::open(&tmp.path().join("runs.sqlite3"), 16, None)
                .await
                .unwrap();
        let db = Arc::new(wdb);
        let mut cfg: ControllerConfig = serde_json::from_value(serde_json::json!({
            "runtime": "local",
            "state": tmp.path(),
            "owner": "test",
            "cluster": {
                "mode": "kubernetes",
                "namespace": "dev",
                "api_server": "https://127.0.0.1:6443",
                "worker_pool": "agent-worker",
                "timeout_secs": 5
            }
        }))
        .unwrap();
        assert_eq!(cfg.runtime, RuntimeMode::Local);
        let err = match ControllerDeps::production(cfg.clone(), db.clone()) {
            Ok(_) => panic!("local runtime must reject explicit cluster config"),
            Err(err) => err,
        };
        assert!(
            err.to_string().contains("local"),
            "unexpected error: {err:#}"
        );

        // Also reject mode = "http" in local mode.
        cfg.cluster = Some(ClusterSettings {
            mode: "http".to_owned(),
            namespace: None,
            api_server: None,
            token_path: None,
            ca_cert_path: None,
            worker_pool: "agent-worker".to_owned(),
            gate_status_url: None,
            snapshot_url: Some("http://127.0.0.1:9999/snap".to_owned()),
            timeout_secs: 5,
            enforce_preflight_quota: false,
        });
        assert!(ControllerDeps::production(cfg, db).is_err());
    }

    #[test]
    fn cluster_snapshot_error_formats_fail_closed_wait_summary() {
        let policy = ClusterCapacityPolicy::default();
        let view = classify_cluster_capacity(
            Err("Kubernetes API unreachable"),
            &policy,
            CapacityScope::Coding,
            1_800_000_000,
        );
        assert!(matches!(view.verdict, CapacityVerdict::Unknown { .. }));
        let msg = format_cluster_wait_summary(&view, &view.verdict);
        assert!(msg.contains("capacity unknown"), "{msg}");
        assert!(msg.contains("Kubernetes API unreachable"), "{msg}");
    }

    #[test]
    fn split_execution_mode_validates_start_split_and_distinguishes_retry() {
        use super::{SplitExecutionMode, StartSplit};

        let valid = StartSplit::new("repair", "Follow-up fix", Some("details".into())).unwrap();
        assert_eq!(valid.kind, "repair");
        assert_eq!(valid.title, "Follow-up fix");
        assert_eq!(valid.description.as_deref(), Some("details"));

        assert!(StartSplit::new("", "Title", None).is_err());
        assert!(StartSplit::new("   ", "Title", None).is_err());
        assert!(StartSplit::new("repair", "", None).is_err());
        assert!(StartSplit::new("repair", "   ", None).is_err());

        let start_mode = SplitExecutionMode::Start(valid);
        assert!(!start_mode.is_retry());
        assert!(SplitExecutionMode::Retry.is_retry());
    }

    #[test]
    fn eval_run_guard_is_single_flight_and_releases_on_drop() {
        use super::EvalRunGuard;
        use std::sync::{
            atomic::{AtomicBool, Ordering},
            Arc,
        };
        let active = Arc::new(AtomicBool::new(false));
        let guard = EvalRunGuard::try_acquire(&active).expect("first acquire must succeed");
        assert!(active.load(Ordering::Acquire));
        assert!(
            EvalRunGuard::try_acquire(&active).is_none(),
            "second concurrent acquire must be rejected"
        );
        drop(guard);
        assert!(!active.load(Ordering::Acquire));
        assert!(
            EvalRunGuard::try_acquire(&active).is_some(),
            "acquire must succeed again after drop"
        );
    }

    #[test]
    fn classify_pending_run_routes_all_stages_and_respects_ownership_and_cancel() {
        use super::{classify_pending_run, DispatchKind};
        use std::collections::HashSet;
        let mk =
            |id: &str, stage: &str, stage_id: &str, cancel: i64| order_up_core::model::RunRow {
                id: id.to_owned(),
                issue_id: 1,
                identifier: "LAB-1".to_owned(),
                title: "t".to_owned(),
                instructions: "i".to_owned(),
                fingerprint: "fp".to_owned(),
                stage: stage.to_owned(),
                attempt: 1,
                created: "2026-01-01T00:00:00Z".to_owned(),
                updated: "2026-01-01T00:00:00Z".to_owned(),
                head: None,
                tree: None,
                agent_id: None,
                summary: String::new(),
                pr_url: None,
                cancel,
                base: None,
                target_id: "demo".to_owned(),
                profile_hash: String::new(),
                stage_id: stage_id.to_owned(),
                stage_hash: None,
                stage_spec: None,
                task_spec: None,
                feedback_parent: None,
                published_head: None,
                published_branch: None,
                order_id: None,
            };
        let owned: HashSet<String> = ["owned-run".to_owned()].into_iter().collect();

        assert_eq!(
            classify_pending_run(&mk("owned-run", "coding", "", 0), &owned),
            DispatchKind::Ignored
        );
        assert_eq!(
            classify_pending_run(&mk("r1", "ready", "", 0), &owned),
            DispatchKind::Ignored
        );
        assert_eq!(
            classify_pending_run(&mk("r2", "coding", "", 0), &owned),
            DispatchKind::ActiveCoderPoll
        );
        assert_eq!(
            classify_pending_run(&mk("r3", "queued", "", 0), &owned),
            DispatchKind::CoderStart
        );
        let stage_start = classify_pending_run(&mk("r4", "queued", "smoke", 0), &owned);
        assert_eq!(stage_start, DispatchKind::StageStart);
        assert!(stage_start.is_start() && stage_start.is_heavy());
        assert_eq!(stage_start.lane(), Some("verification"));

        let verif = classify_pending_run(&mk("r5", "verification_queued", "", 0), &owned);
        assert_eq!(verif, DispatchKind::Verification);
        assert!(!verif.is_start() && verif.is_heavy());
        assert_eq!(verif.lane(), Some("verification"));

        assert_eq!(
            classify_pending_run(&mk("r6", "review_queued", "", 0), &owned),
            DispatchKind::Lane("review")
        );
        assert_eq!(
            classify_pending_run(&mk("r7", "publish_queued", "", 0), &owned),
            DispatchKind::Lane("publication")
        );
        // Cancelled runs are ignored except publication stages that still close out.
        assert_eq!(
            classify_pending_run(&mk("r8", "queued", "", 1), &owned),
            DispatchKind::Ignored
        );
        assert_eq!(
            classify_pending_run(&mk("r9", "publish_queued", "", 1), &owned),
            DispatchKind::Ignored
        );
        assert_eq!(
            classify_pending_run(&mk("r10", "publishing", "", 1), &owned),
            DispatchKind::Lane("publication")
        );
        assert_eq!(
            classify_pending_run(&mk("r11", "publication_retry", "", 1), &owned),
            DispatchKind::Lane("publication")
        );
    }

    async fn build_eval_lifecycle_test_controller() -> (
        tempfile::TempDir,
        super::Controller,
        order_up_db::OrderUpWriteDb,
        tokio_util::sync::CancellationToken,
        tokio::task::JoinHandle<()>,
    ) {
        use std::sync::Arc;
        let tmp = tempfile::TempDir::new().unwrap();
        let db_path = tmp.path().join("runs.sqlite3");
        let (db, writer) = order_up_db::OrderUpWriteDb::open(&db_path, 8, None)
            .await
            .unwrap();
        let writer_cancel = tokio_util::sync::CancellationToken::new();
        let writer_handle = tokio::spawn({
            let writer_cancel = writer_cancel.clone();
            async move {
                let _ = writer.run(writer_cancel).await;
            }
        });
        let projects_file = tmp.path().join("projects.toml");
        std::fs::write(
            &projects_file,
            "version = 2\n\n[targets.demo]\nname = \"Demo\"\nproject = \"DEMO\"\nrepository = \"example/demo\"\nbranch = \"main\"\ndeployment = \"Test target.\"\n",
        )
        .unwrap();
        let mut cfg: crate::ControllerConfig = serde_json::from_value(serde_json::json!({
            "state": tmp.path().join("state"),
            "runtime": "remote",
            "owner": "tee8z",
            "projects_file": projects_file,
            "remote_paseo_cwd": "/home/paseo/assistant",
        }))
        .unwrap();
        cfg.github_write_enabled = false;
        let deps = super::ControllerDeps::production(cfg, Arc::new(db.clone())).unwrap();
        (
            tmp,
            super::Controller::new(deps),
            db,
            writer_cancel,
            writer_handle,
        )
    }

    fn sample_running_eval_request(run_id: &str) -> super::RecordEvalRunRequest {
        super::RecordEvalRunRequest {
            id: Some(run_id.to_owned()),
            kind: super::EvalKind::Benchmark,
            suite_slug: "order-up-core".to_owned(),
            suite_version: Some("1".to_owned()),
            suite_hash: None,
            title: "Test eval".to_owned(),
            status: super::EvalRunStatus::Running,
            trigger_source: "api".to_owned(),
            baseline_provider: None,
            baseline_model: None,
            challenger_provider: None,
            challenger_model: None,
            target_id: Some("demo".to_owned()),
            repository: Some("example/demo".to_owned()),
            repeats: 1,
            total_trials: 0,
            passed_trials: 0,
            failed_trials: 0,
            error_trials: 0,
            false_holds: 0,
            defects_passed: 0,
            blocker_misses: 0,
            total_elapsed_ms: 0,
            total_tokens: 0,
            summary_json: serde_json::json!({}),
            error_message: None,
            created_at: Some("2026-12-21T00:00:00Z".to_owned()),
            finished_at: None,
            trials: Vec::new(),
        }
    }

    #[tokio::test]
    async fn eval_run_shutdown_aborts_unresponsive_worker_after_grace_and_persists_terminal_row() {
        use std::sync::atomic::Ordering;
        use std::time::Duration;

        let (_tmp, controller, db, writer_cancel, writer_handle) =
            build_eval_lifecycle_test_controller().await;
        let run_id = "eval-unresponsive-shutdown".to_owned();
        let initial = sample_running_eval_request(&run_id);
        let guard = super::EvalRunGuard::try_acquire(&controller.eval_run_active)
            .expect("eval guard must acquire");

        let (started_tx, started_rx) = tokio::sync::oneshot::channel();
        let created = controller
            .spawn_supervised_eval_run_with_grace(
                run_id.clone(),
                "Benchmark",
                initial,
                guard,
                Duration::from_millis(50),
                move |_ignored_cancel| async move {
                    let _ = started_tx.send(());
                    // Intentionally ignore the cancellation token forever.
                    std::future::pending::<anyhow::Result<super::RecordEvalRunRequest>>().await
                },
            )
            .await
            .expect("launch must persist initial row");
        assert_eq!(created.status, super::EvalRunStatus::Running);
        started_rx.await.expect("worker must start");

        // Shutdown must bound cleanup grace, abort the unresponsive worker, persist terminal failure, and return promptly.
        tokio::time::timeout(
            Duration::from_secs(2),
            controller.shutdown_background_tasks(),
        )
        .await
        .expect("shutdown must not hang on unresponsive eval worker");

        assert!(
            !controller.eval_run_active.load(Ordering::Acquire),
            "single-flight CAS flag must be released after aborted shutdown"
        );
        let detail = db
            .read_handle()
            .eval_run_detail(&run_id)
            .await
            .unwrap()
            .expect("eval row must exist");
        assert_eq!(detail.run.status, super::EvalRunStatus::Failed);
        assert!(
            detail
                .run
                .error_message
                .as_deref()
                .unwrap_or("")
                .contains("aborted during controller shutdown"),
            "unexpected error_message: {:?}",
            detail.run.error_message
        );
        assert!(detail.run.finished_at.is_some());

        writer_cancel.cancel();
        let _ = writer_handle.await;
    }

    #[tokio::test]
    async fn eval_run_cancelled_launch_during_handoff_never_strands_running_row() {
        use std::sync::atomic::Ordering;
        use std::time::Duration;

        let (_tmp, controller, db, writer_cancel, writer_handle) =
            build_eval_lifecycle_test_controller().await;

        // Case 1a: Caller drops launch future before its first poll ->
        // no initial row is persisted and the CAS guard is released cleanly.
        {
            let guard = super::EvalRunGuard::try_acquire(&controller.eval_run_active)
                .expect("eval guard must acquire");
            let initial = sample_running_eval_request("eval-cancel-before-poll");
            let launch_fut = Box::pin(controller.spawn_supervised_eval_run_with_grace(
                "eval-cancel-before-poll".to_owned(),
                "Benchmark",
                initial,
                guard,
                Duration::from_millis(50),
                |_| async { unreachable!("worker must never start when launch is cancelled") },
            ));
            drop(launch_fut);
        }
        assert!(
            !controller.eval_run_active.load(Ordering::Acquire),
            "guard must be released when launch is dropped before polling"
        );
        assert!(
            db.read_handle()
                .eval_run_detail("eval-cancel-before-poll")
                .await
                .unwrap()
                .is_none(),
            "no running row may be persisted before supervisor registration"
        );

        // Case 1b: Controller is shutting down when launch runs ->
        // conflict returned immediately, guard released, no row persisted.
        {
            controller.shutting_down.store(true, Ordering::Release);
            let guard = super::EvalRunGuard::try_acquire(&controller.eval_run_active)
                .expect("eval guard must acquire");
            let initial = sample_running_eval_request("eval-cancel-shutting-down");
            let err = controller
                .spawn_supervised_eval_run_with_grace(
                    "eval-cancel-shutting-down".to_owned(),
                    "Benchmark",
                    initial,
                    guard,
                    Duration::from_millis(50),
                    |_| async { unreachable!("worker must never start during shutdown") },
                )
                .await
                .expect_err("launch during shutdown must fail with Conflict");
            assert!(matches!(err, order_up_core::OrderUpError::Conflict(_)));
            controller.shutting_down.store(false, Ordering::Release);
        }
        assert!(
            !controller.eval_run_active.load(Ordering::Acquire),
            "guard must be released when launch fails due to shutdown"
        );
        assert!(
            db.read_handle()
                .eval_run_detail("eval-cancel-shutting-down")
                .await
                .unwrap()
                .is_none(),
            "no running row may be persisted when launch fails due to shutdown"
        );

        // Case 2: Caller drops the launch future immediately after supervisor registration ->
        // the supervisor still owns the persisted row and drives it to a terminal state.
        let run_id = "eval-cancel-after-spawn".to_owned();
        let initial = sample_running_eval_request(&run_id);
        let mut completed = initial.clone();
        completed.status = super::EvalRunStatus::Completed;
        completed.finished_at = Some("2026-12-21T00:01:00Z".to_owned());
        let (worker_started_tx, worker_started_rx) = tokio::sync::oneshot::channel();
        let (allow_finish_tx, allow_finish_rx) = tokio::sync::oneshot::channel();
        let guard = super::EvalRunGuard::try_acquire(&controller.eval_run_active)
            .expect("eval guard must re-acquire");

        {
            use std::future::Future;
            use std::task::{Context, Poll, Waker};

            let mut launch_fut = Box::pin(controller.spawn_supervised_eval_run_with_grace(
                run_id.clone(),
                "Benchmark",
                initial,
                guard,
                Duration::from_millis(50),
                move |_cancel| async move {
                    let _ = worker_started_tx.send(());
                    let _ = allow_finish_rx.await;
                    Ok(completed)
                },
            ));
            // Single poll acquires the uncontended lock, registers the supervisor, and parks on `created_rx`.
            let mut cx = Context::from_waker(Waker::noop());
            assert!(
                matches!(launch_fut.as_mut().poll(&mut cx), Poll::Pending),
                "launch must park awaiting supervisor creation ack"
            );
            drop(launch_fut);
        }
        worker_started_rx
            .await
            .expect("registered supervisor must persist initial row and start worker");
        let _ = allow_finish_tx.send(());

        controller.shutdown_background_tasks().await;
        assert!(!controller.eval_run_active.load(Ordering::Acquire));
        let detail = db
            .read_handle()
            .eval_run_detail(&run_id)
            .await
            .unwrap()
            .expect("eval row must exist");
        assert_eq!(detail.run.status, super::EvalRunStatus::Completed);
        assert!(detail.run.finished_at.is_some());

        writer_cancel.cancel();
        let _ = writer_handle.await;
    }

    #[tokio::test]
    async fn eval_run_shutdown_preserves_review_eval_teardown_grace_for_cooperative_cleanup() {
        use std::sync::atomic::Ordering;
        use std::time::Duration;

        assert!(
            super::Controller::eval_shutdown_grace(super::EvalKind::ReviewEval)
                >= crate::reviewer_eval::EVAL_TEARDOWN_GRACE + Duration::from_secs(15),
            "review_eval shutdown grace must cover full 45s teardown window plus record headroom"
        );

        let (_tmp, controller, db, writer_cancel, writer_handle) =
            build_eval_lifecycle_test_controller().await;
        let run_id = "eval-review-cooperative-cleanup".to_owned();
        let mut initial = sample_running_eval_request(&run_id);
        initial.kind = super::EvalKind::ReviewEval;
        let mut cancelled_record = initial.clone();
        cancelled_record.status = super::EvalRunStatus::Cancelled;
        cancelled_record.summary_json = serde_json::json!({ "cleaned_up": true });
        cancelled_record.finished_at = Some("2026-12-21T00:00:10Z".to_owned());

        let guard = super::EvalRunGuard::try_acquire(&controller.eval_run_active)
            .expect("eval guard must acquire");
        let (started_tx, started_rx) = tokio::sync::oneshot::channel();
        controller
            .spawn_supervised_eval_run(
                run_id.clone(),
                "Review eval",
                initial,
                guard,
                move |cancel| async move {
                    let _ = started_tx.send(());
                    cancel.cancelled().await;
                    // Cooperative teardown exceeds 5s (e.g., archiving Paseo agents/workspaces)
                    // while staying well within review_eval's 45s+ teardown budget.
                    tokio::time::sleep(Duration::from_millis(5200)).await;
                    Ok(cancelled_record)
                },
            )
            .await
            .expect("launch must persist initial row");
        started_rx.await.expect("worker must start");

        controller.shutdown_background_tasks().await;
        assert!(
            !controller.eval_run_active.load(Ordering::Acquire),
            "single-flight CAS flag must be released after cooperative teardown"
        );
        let detail = db
            .read_handle()
            .eval_run_detail(&run_id)
            .await
            .unwrap()
            .expect("eval row must exist");
        assert_eq!(
            detail.run.status,
            super::EvalRunStatus::Cancelled,
            "supervisor must allow cooperative review-eval cleanup past 5s instead of aborting"
        );
        assert_eq!(
            detail.run.summary_json["cleaned_up"],
            serde_json::json!(true)
        );
        assert!(detail.run.error_message.is_none());

        writer_cancel.cancel();
        let _ = writer_handle.await;
    }

    #[tokio::test]
    async fn keyed_async_locks_isolate_distinct_keys_serialize_same_key_and_evict_idle_entries() {
        use std::sync::Arc;
        use std::time::Duration;
        use tokio::sync::Notify;

        let locks = Arc::new(super::KeyedAsyncLocks::<(String, u64)>::default());
        let g1 = locks.lock(("o/r".to_owned(), 1)).await;

        // Distinct key acquires immediately without waiting on ("o/r", 1).
        let g2 = tokio::time::timeout(
            Duration::from_millis(200),
            locks.lock(("o/r".to_owned(), 2)),
        )
        .await
        .expect("distinct key must not block");

        // Same key waits until g1 is released.
        let entered = Arc::new(Notify::new());
        let acquired = Arc::new(Notify::new());
        let locks_c = Arc::clone(&locks);
        let entered_c = Arc::clone(&entered);
        let acquired_c = Arc::clone(&acquired);
        let waiter = tokio::spawn(async move {
            entered_c.notify_one();
            let _g = locks_c.lock(("o/r".to_owned(), 1)).await;
            acquired_c.notify_one();
        });
        entered.notified().await;
        tokio::task::yield_now().await;
        assert!(
            tokio::time::timeout(Duration::from_millis(30), acquired.notified())
                .await
                .is_err(),
            "same key must wait while lock is held"
        );
        drop(g1);
        tokio::time::timeout(Duration::from_secs(1), acquired.notified())
            .await
            .expect("same key must proceed once guard drops");
        waiter.await.unwrap();
        drop(g2);

        // Next lock call prunes idle Weak entries so the map stays bounded.
        let _g3 = locks.lock(("o/r".to_owned(), 3)).await;
        let active_len = locks.active.lock().unwrap().len();
        assert_eq!(active_len, 1, "idle weak entries must self-evict");
    }

    #[tokio::test]
    async fn controller_caches_share_arc_snapshots_and_prune_expired_catalog_entries() {
        use std::sync::Arc;
        use std::time::{Duration, Instant};

        let (_tmp, controller, _db, writer_cancel, writer_handle) =
            build_eval_lifecycle_test_controller().await;

        let seeded: Arc<[super::ProviderInfo]> = Arc::from(
            serde_json::from_value::<Vec<super::ProviderInfo>>(serde_json::json!([
                { "provider": "codex", "available": true }
            ]))
            .unwrap(),
        );
        controller
            .live_providers_cache
            .send_replace(Some(Arc::new(super::CachedProviders {
                observed_at: Instant::now(),
                providers: Arc::clone(&seeded),
            })));

        let (ok1, providers1) = controller.live_paseo_providers(false).await;
        let (ok2, providers2) = controller.live_paseo_providers(false).await;
        assert!(ok1 && ok2);
        assert!(
            Arc::ptr_eq(&seeded, &providers1) && Arc::ptr_eq(&providers1, &providers2),
            "cached live_paseo_providers hit must share Arc<[ProviderInfo]> without Vec clone"
        );

        // Seed verifier readiness cache and verify lock-free watch hit within TTL.
        controller
            .verifier_ready_cache
            .send_replace(Some(super::CachedVerifierReady {
                observed_at: Instant::now(),
                ready: true,
            }));
        assert!(controller.verifier_ready().await);

        // Insert a stale catalog entry and confirm a fresh write prunes it and shares Arc on hit.
        let stale_at = Instant::now();
        controller.model_catalog_cache.lock().unwrap().insert(
            "stale-provider".to_owned(),
            super::CachedModelCatalog {
                observed_at: stale_at,
                models: None,
            },
        );
        let write_now = stale_at + super::MODEL_CATALOG_TTL + Duration::from_secs(5);
        let fresh_models: Arc<[super::ProviderModel]> = Arc::from(vec![super::ProviderModel {
            id: "gpt-5.4".to_owned(),
            label: "GPT-5.4".to_owned(),
        }]);
        controller.cache_model_catalog(
            "fresh-provider",
            Some(Arc::clone(&fresh_models)),
            write_now,
        );
        let hit = controller
            .live_model_catalog("fresh-provider", false)
            .await
            .expect("cached model catalog hit");
        assert!(
            Arc::ptr_eq(&fresh_models, &hit),
            "cached live_model_catalog hit must share Arc<[ProviderModel]> without Vec clone"
        );
        {
            let cache = controller.model_catalog_cache.lock().unwrap();
            assert!(
                !cache.contains_key("stale-provider"),
                "expired model_catalog_cache entries must be pruned on write"
            );
            assert!(cache.contains_key("fresh-provider"));
        }

        writer_cancel.cancel();
        let _ = writer_handle.await;
    }
}
