//! Controller-side pre-launch job-event binding for hosted Paseo Buzz launches.
//!
//! When optional `job_events` is configured alongside hosted `paseo-daemon`
//! (`buzz acp-bridge`), the controller mints a single-use 128-bit correlation
//! nonce before invoking `paseo run --no-wait` and prepends an opaque marker
//! line to the prompt. Before publishing the signed Nostr mention event,
//! `acp-bridge` strips the marker and calls `POST /api/v1/job-events/bind-thread`
//! over loopback with `(nonce, agent, channel_id, thread_root)`.
//!
//! All accounting and scope fields (`kitchen`, `run`, `session`, `attempt`,
//! `repository`, `project`, `namespace`, `chat_owner`, `relay`, `manager`) stay
//! strictly inside the controller's own pending reservation; `paseo-daemon`
//! never receives the job-controller signing key or signed grant tag.
//!
//! With a direct `buzz-sandbox-manager` (`sandbox_manager_url`), the same callback
//! starts the job sandbox through `POST /v1/jobs/start` on the real signed thread
//! root. The bridge publishes the mention only after the start succeeds, so the
//! mention reaches the job sandbox and the manager does not launch a second one.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use anyhow::{bail, Result};
use order_up_adapters::buzz::{
    bind_job_events, sign_direct_job, BuzzJobEventsConfig, DirectJobRecoveryMode,
    DirectJobStartRequest, DirectJobStopRequest, DirectReviewPrPin, DirectSandboxManagerClient,
    HttpDirectSandboxManagerClient, JobBindInput,
};
use order_up_adapters::command::CommandRunner;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::config::{expand_tilde, BuzzPaseoAgentEntry, ControllerConfig};

const MAX_PENDING_BINDS: usize = 64;
const PENDING_BIND_TTL: Duration = Duration::from_secs(90);
/// Longest one bind callback may spend starting a direct sandbox. `buzz acp-bridge`
/// abandons the callback after 240 s, so answer (and clean up) before that.
const DIRECT_START_BUDGET: Duration = Duration::from_secs(210);
/// Longest the best-effort stop after a timed-out direct start may take.
const DIRECT_STOP_BUDGET: Duration = Duration::from_secs(20);
/// How long a started direct sandbox stays recoverable for launch-failure cleanup.
const DIRECT_SLOT_TTL: Duration = Duration::from_secs(15 * 60);

/// Controller-trusted metadata held in memory for one in-flight hosted coder launch.
#[derive(Debug, Clone)]
pub struct PendingJobBind {
    pub agent_pubkey: String,
    pub channel_id: String,
    pub kitchen_id: String,
    pub run_id: String,
    pub attempt: u32,
    pub session: String,
    pub repository: String,
    pub project: String,
    pub read_only: bool,
    pub review_pr: Option<DirectReviewPrPin>,
    /// When set, `bind_thread` must report this exact 64-hex `thread_root`
    /// (used for verified checkpoint recovery on an existing thread).
    pub expected_thread_root: Option<String>,
    direct: Option<DirectStart>,
    registered_at: Instant,
}

/// Direct sandbox-manager start request held until the bridge reports the real
/// thread root. `thread_root` is filled in at bind time.
#[derive(Clone)]
struct DirectStart(Box<DirectJobStartRequest>);

impl std::fmt::Debug for DirectStart {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // The request carries the scoped ingest token; never print it.
        f.debug_struct("DirectStart")
            .field("developer", &self.0.developer)
            .field("agent_pubkey", &self.0.agent_pubkey)
            .field("channel_id", &self.0.channel_id)
            .finish_non_exhaustive()
    }
}

impl PendingJobBind {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        agent_pubkey: String,
        channel_id: String,
        kitchen_id: String,
        run_id: String,
        attempt: u32,
        session: String,
        repository: String,
        project: String,
    ) -> Self {
        Self {
            agent_pubkey,
            channel_id,
            kitchen_id,
            run_id,
            attempt,
            session,
            repository,
            project,
            read_only: false,
            review_pr: None,
            expected_thread_root: None,
            direct: None,
            registered_at: Instant::now(),
        }
    }

    /// Pin this reservation to an exact existing 64-hex `thread_root`
    /// (required for verified checkpoint recovery on the same thread).
    pub fn with_expected_thread_root(mut self, thread_root: String) -> Self {
        self.expected_thread_root = Some(thread_root);
        self
    }

    /// Mark this reservation as an isolated read-only review job (no write grants),
    /// optionally pinned to an exact PR number and 40-hex lowercase commit SHA.
    pub fn with_read_only(mut self, review_pr: Option<DirectReviewPrPin>) -> Self {
        self.read_only = true;
        self.review_pr = review_pr;
        self
    }

    /// Start this launch through the direct sandbox manager once the bridge binds
    /// the real thread root, instead of running `buzz-job-receiver bind`.
    pub fn with_direct_start(mut self, start: DirectJobStartRequest) -> Self {
        self.direct = Some(DirectStart(Box::new(start)));
        self
    }

    /// Whether this reservation starts a direct sandbox-manager job on bind.
    pub fn is_direct(&self) -> bool {
        self.direct.is_some()
    }
}

/// Loopback callback body submitted by `buzz acp-bridge` before publishing a mention.
#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct BindThreadRequest {
    pub nonce: String,
    pub agent: String,
    pub channel_id: String,
    pub thread_root: String,
}

/// Operation discriminator for non-consuming checkpoint thread-root lookup.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize)]
pub enum ResolveCheckpointOp {
    #[serde(rename = "resolve_checkpoint")]
    ResolveCheckpoint,
}

/// Loopback lookup body submitted by `buzz acp-bridge` before signing a
/// checkpoint-recovery reply on an existing thread.
#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ResolveCheckpointRequest {
    pub op: ResolveCheckpointOp,
    pub nonce: String,
    pub agent: String,
    pub channel_id: String,
}

/// Response body returned by `POST /api/v1/job-events/bind-thread` for
/// `op = "resolve_checkpoint"`.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
pub struct ResolveCheckpointResponse {
    pub thread_root: String,
}

/// Strictly typed union accepted by `POST /api/v1/job-events/bind-thread`:
/// either a non-consuming `resolve_checkpoint` lookup or the final consuming bind.
#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(untagged)]
pub enum BindThreadEndpointRequest {
    ResolveCheckpoint(ResolveCheckpointRequest),
    Bind(BindThreadRequest),
}

#[derive(Debug)]
pub enum JobBindError {
    NotConfigured,
    Unauthorized(&'static str),
    CapacityExhausted,
    Failed(String),
}

impl std::fmt::Display for JobBindError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NotConfigured => f.write_str("job_events is not configured on this controller"),
            Self::Unauthorized(reason) => write!(f, "unauthorized job bind callback: {reason}"),
            Self::CapacityExhausted => f.write_str("job binding capacity exhausted"),
            Self::Failed(msg) => write!(f, "job binding failed: {msg}"),
        }
    }
}

impl std::error::Error for JobBindError {}

/// Bounded in-memory store of single-use controller launch reservations.
#[derive(Debug, Default)]
pub struct PendingJobBindStore {
    entries: Mutex<Slots>,
}

#[derive(Debug, Default)]
struct Slots {
    pending: BTreeMap<String, PendingJobBind>,
    /// Direct starts taken by a bind callback, keyed by nonce, so a failed
    /// launch can stop the sandbox bound to the real thread root.
    direct: BTreeMap<String, DirectSlot>,
}

#[derive(Debug)]
struct DirectSlot {
    /// Stop target once the sandbox started; `None` while the start is in flight.
    stop: Option<DirectJobStopRequest>,
    /// The launch failed while the start was in flight; stop it on completion.
    cancelled: bool,
    at: Instant,
}

impl PendingJobBindStore {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn register(&self, bind: PendingJobBind) -> Result<String, JobBindError> {
        self.register_at(bind, Instant::now())
    }

    fn register_at(&self, mut bind: PendingJobBind, now: Instant) -> Result<String, JobBindError> {
        if let Some(ref expected) = bind.expected_thread_root {
            if !is_hex64(expected) {
                return Err(JobBindError::Unauthorized(
                    "invalid expected_thread_root on job bind reservation",
                ));
            }
        }
        if let Some(DirectStart(ref start)) = bind.direct {
            if let Some(ref recovery) = start.recovery {
                if bind.read_only || start.job_events.read_only {
                    return Err(JobBindError::Unauthorized(
                        "read-only review job cannot register checkpoint recovery",
                    ));
                }
                if recovery.mode == DirectJobRecoveryMode::Checkpoint {
                    let Some(ref expected) = bind.expected_thread_root else {
                        return Err(JobBindError::Unauthorized(
                            "checkpoint recovery reservation requires expected_thread_root",
                        ));
                    };
                    if start.thread_root != *expected {
                        return Err(JobBindError::Unauthorized(
                            "checkpoint recovery start thread_root does not match expected_thread_root",
                        ));
                    }
                    let Some(ref source) = start.checkpoint_source else {
                        return Err(JobBindError::Unauthorized(
                            "checkpoint recovery reservation requires verified checkpoint_source",
                        ));
                    };
                    if source.validate(&start.job_events.scope).is_err() {
                        return Err(JobBindError::Unauthorized(
                            "checkpoint recovery reservation has invalid checkpoint_source",
                        ));
                    }
                } else if start.checkpoint_source.is_some() {
                    return Err(JobBindError::Unauthorized(
                        "checkpoint_source requires recovery.mode=checkpoint",
                    ));
                }
            } else if start.checkpoint_source.is_some() {
                return Err(JobBindError::Unauthorized(
                    "checkpoint_source requires recovery.mode=checkpoint",
                ));
            }
        }
        let mut guard = self.lock();
        prune_expired(&mut guard, now);
        if guard.pending.len() >= MAX_PENDING_BINDS {
            return Err(JobBindError::CapacityExhausted);
        }
        bind.registered_at = now;
        let nonce = Uuid::new_v4().simple().to_string();
        guard.pending.insert(nonce.clone(), bind);
        Ok(nonce)
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Slots> {
        self.entries
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// Withdraw a reservation after a failed or cancelled launch. Returns the stop
    /// target of a direct sandbox that a bind callback already started for it.
    /// A start still in flight is stopped by its bind callback when it completes.
    pub fn cancel(&self, nonce: &str) -> Option<DirectJobStopRequest> {
        let mut guard = self.lock();
        guard.pending.remove(nonce);
        let slot = guard.direct.get_mut(nonce)?;
        if slot.stop.is_none() {
            slot.cancelled = true;
            return None;
        }
        guard.direct.remove(nonce).and_then(|slot| slot.stop)
    }

    /// Release tracking state for a healthy launch that has already completed.
    /// Never stops a running sandbox or marks an in-flight start as cancelled.
    pub fn release_completed(&self, nonce: &str) {
        let mut guard = self.lock();
        guard.pending.remove(nonce);
        guard.direct.remove(nonce);
    }

    /// Non-consuming lookup invoked by hosted `buzz acp-bridge` before signing
    /// a checkpoint-recovery reply. Returns the pinned 64-hex `thread_root`
    /// only for a matching, unexpired direct checkpoint reservation without
    /// consuming the nonce or starting any sandbox.
    pub fn resolve_checkpoint(
        &self,
        req: &ResolveCheckpointRequest,
    ) -> Result<String, JobBindError> {
        self.resolve_checkpoint_at(req, Instant::now())
    }

    fn resolve_checkpoint_at(
        &self,
        req: &ResolveCheckpointRequest,
        now: Instant,
    ) -> Result<String, JobBindError> {
        if !is_hex32(&req.nonce) {
            return Err(JobBindError::Unauthorized("invalid bind nonce format"));
        }
        if !is_hex64(&req.agent) {
            return Err(JobBindError::Unauthorized("invalid agent pubkey"));
        }
        let Ok(req_channel) = Uuid::parse_str(req.channel_id.trim()) else {
            return Err(JobBindError::Unauthorized("invalid channel_id UUID"));
        };
        let mut guard = self.lock();
        prune_expired(&mut guard, now);
        let Some(pending) = guard.pending.get(&req.nonce) else {
            return Err(JobBindError::Unauthorized(
                "unknown, expired, or already-used bind nonce",
            ));
        };
        let pending_channel = Uuid::parse_str(pending.channel_id.trim()).ok();
        if pending.agent_pubkey != req.agent || pending_channel != Some(req_channel) {
            return Err(JobBindError::Unauthorized(
                "agent or channel does not match controller launch reservation",
            ));
        }
        let Some(DirectStart(ref start)) = pending.direct else {
            return Err(JobBindError::Unauthorized(
                "reservation is not an authorized direct checkpoint recovery",
            ));
        };
        if pending.read_only
            || start.job_events.read_only
            || !start
                .recovery
                .is_some_and(|r| r.mode == DirectJobRecoveryMode::Checkpoint)
        {
            return Err(JobBindError::Unauthorized(
                "reservation is not an authorized direct checkpoint recovery",
            ));
        }
        let Some(ref source) = start.checkpoint_source else {
            return Err(JobBindError::Unauthorized(
                "reservation is missing verified checkpoint_source",
            ));
        };
        if source.validate(&start.job_events.scope).is_err() {
            return Err(JobBindError::Unauthorized(
                "reservation has invalid checkpoint_source",
            ));
        }
        let Some(ref expected_root) = pending.expected_thread_root else {
            return Err(JobBindError::Unauthorized(
                "reservation is missing pinned checkpoint thread_root",
            ));
        };
        if !is_hex64(expected_root) || start.thread_root != *expected_root {
            return Err(JobBindError::Unauthorized(
                "reservation thread_root does not match direct checkpoint target",
            ));
        }
        Ok(expected_root.clone())
    }

    fn take_verified(
        &self,
        req: &BindThreadRequest,
        now: Instant,
    ) -> Result<PendingJobBind, JobBindError> {
        if !is_hex32(&req.nonce) {
            return Err(JobBindError::Unauthorized("invalid bind nonce format"));
        }
        if !is_hex64(&req.agent) {
            return Err(JobBindError::Unauthorized("invalid agent pubkey"));
        }
        let Ok(req_channel) = Uuid::parse_str(req.channel_id.trim()) else {
            return Err(JobBindError::Unauthorized("invalid channel_id UUID"));
        };
        if !is_hex64(&req.thread_root) {
            return Err(JobBindError::Unauthorized("invalid thread_root event id"));
        }
        let mut guard = self.lock();
        prune_expired(&mut guard, now);
        let Some(pending) = guard.pending.remove(&req.nonce) else {
            return Err(JobBindError::Unauthorized(
                "unknown, expired, or already-used bind nonce",
            ));
        };
        let pending_channel = Uuid::parse_str(pending.channel_id.trim()).ok();
        if pending.agent_pubkey != req.agent || pending_channel != Some(req_channel) {
            return Err(JobBindError::Unauthorized(
                "agent or channel does not match controller launch reservation",
            ));
        }
        if let Some(ref expected_root) = pending.expected_thread_root {
            if req.thread_root != *expected_root {
                return Err(JobBindError::Unauthorized(
                    "thread_root does not match verified checkpoint recovery target",
                ));
            }
        }
        if pending.is_direct() {
            // Track the start under the same lock so a concurrent cancel sees it.
            guard.direct.insert(
                req.nonce.clone(),
                DirectSlot {
                    stop: None,
                    cancelled: false,
                    at: now,
                },
            );
        }
        Ok(pending)
    }

    /// Consume the single-use reservation before the bridge publishes the mention.
    ///
    /// A direct reservation starts the job sandbox through `manager` on the real
    /// signed thread root. Otherwise this runs `buzz-job-receiver bind` with the
    /// controller's own trusted scope and repository metadata.
    pub async fn bind_thread(
        &self,
        runner: &dyn CommandRunner,
        cfg: &BuzzJobEventsConfig,
        manager: Option<&Arc<dyn DirectSandboxManagerClient>>,
        req: BindThreadRequest,
    ) -> Result<(), JobBindError> {
        let mut pending = self.take_verified(&req, Instant::now())?;
        if let Some(DirectStart(start)) = pending.direct.take() {
            let started = start_direct_job(runner, cfg, manager, *start, &req.thread_root).await;
            return self.finish_direct(&req.nonce, manager, started).await;
        }
        let attempt_str = pending.attempt.to_string();
        let expanded = expand_job_events_config(cfg);
        bind_job_events(
            runner,
            &expanded,
            &JobBindInput {
                producer: &pending.agent_pubkey,
                channel_id: &pending.channel_id,
                thread_root: &req.thread_root,
                repository: &pending.repository,
                attempt_number: pending.attempt,
                kitchen: &pending.kitchen_id,
                run: &pending.run_id,
                session: &pending.session,
                attempt: &attempt_str,
                project: &pending.project,
                read_only: pending.read_only,
                review_pr: pending.review_pr.as_ref(),
            },
        )
        .await
        .map_err(|err| JobBindError::Failed(err.to_string()))
    }

    /// Record a started direct sandbox for launch-failure cleanup, or stop it when
    /// the coder launch failed while the start was in flight.
    async fn finish_direct(
        &self,
        nonce: &str,
        manager: Option<&Arc<dyn DirectSandboxManagerClient>>,
        started: Result<DirectJobStopRequest, JobBindError>,
    ) -> Result<(), JobBindError> {
        let stop = match started {
            Ok(stop) => stop,
            Err(err) => {
                self.lock().direct.remove(nonce);
                return Err(err);
            }
        };
        let live = {
            let mut guard = self.lock();
            match guard.direct.get_mut(nonce) {
                Some(slot) if !slot.cancelled => {
                    slot.stop = Some(stop.clone());
                    slot.at = Instant::now();
                    true
                }
                _ => {
                    guard.direct.remove(nonce);
                    false
                }
            }
        };
        if live {
            return Ok(());
        }
        if let Some(manager) = manager {
            let _ = tokio::time::timeout(DIRECT_STOP_BUDGET, manager.stop_job(&stop)).await;
        }
        Err(JobBindError::Failed(
            "coder launch was withdrawn while the direct sandbox started".to_owned(),
        ))
    }
}

/// Start a direct sandbox-manager job on the real signed `thread_root` and return
/// the stop target for the started sandbox.
async fn start_direct_job(
    runner: &dyn CommandRunner,
    cfg: &BuzzJobEventsConfig,
    manager: Option<&Arc<dyn DirectSandboxManagerClient>>,
    mut start: DirectJobStartRequest,
    thread_root: &str,
) -> Result<DirectJobStopRequest, JobBindError> {
    let Some(manager) = manager else {
        return Err(JobBindError::Failed(
            "direct sandbox manager client is unavailable".to_owned(),
        ));
    };
    if start.recovery.is_some() {
        if start.job_events.read_only {
            return Err(JobBindError::Failed(
                "read-only direct job must never request sandbox recovery".to_owned(),
            ));
        }
        if !is_hex64(&start.thread_root) || start.thread_root != thread_root {
            return Err(JobBindError::Failed(
                "direct checkpoint recovery thread_root mismatch".to_owned(),
            ));
        }
    } else {
        start.thread_root = thread_root.to_owned();
    }
    let mut stop = DirectJobStopRequest {
        developer: start.developer.clone(),
        sandbox_name: None,
        agent_pubkey: Some(start.agent_pubkey.clone()),
        channel_id: Some(start.channel_id.clone()),
        thread_root: Some(start.thread_root.clone()),
    };
    let budget = cfg.bind_timeout().min(DIRECT_START_BUDGET);
    let started = tokio::time::timeout(budget, async {
        // Direct HTTP jobs authenticate via the manager bearer token and the
        // scoped ingest token; Nostr grant signing is opt-in only.
        if cfg.signs_direct_jobs() {
            sign_direct_job(runner, &expand_job_events_config(cfg), &mut start)
                .await
                .map_err(|err| format!("sign direct sandbox job scope: {err}"))?;
        }
        manager
            .start_job(&start)
            .await
            .map_err(|err| format!("direct buzz-sandbox-manager start_job failed: {err}"))
    })
    .await;
    match started {
        Ok(Ok(started)) => {
            stop.sandbox_name = Some(started.sandbox_name);
            Ok(stop)
        }
        Ok(Err(msg)) => Err(JobBindError::Failed(msg)),
        Err(_) => {
            // The manager may still create the sandbox; the bridge will not
            // publish the mention, so remove it by its thread identity.
            let _ = tokio::time::timeout(DIRECT_STOP_BUDGET, manager.stop_job(&stop)).await;
            Err(JobBindError::Failed(format!(
                "direct sandbox start exceeded the {}s bind budget",
                budget.as_secs()
            )))
        }
    }
}

/// Expand leading `~` paths in a [`BuzzJobEventsConfig`].
pub fn expand_job_events_config(cfg: &BuzzJobEventsConfig) -> BuzzJobEventsConfig {
    let mut out = cfg.clone();
    out.receiver_cli_path = expand_tilde(&cfg.receiver_cli_path);
    out.state_dir = expand_tilde(&cfg.state_dir);
    out.key_file = expand_tilde(&cfg.key_file);
    out.sandbox_manager_token_file = cfg.sandbox_manager_token_file.as_deref().map(expand_tilde);
    out
}

/// Build an HTTP [`DirectSandboxManagerClient`] if `sandbox_manager_url` is configured.
pub fn build_direct_sandbox_manager_client(
    cfg: &BuzzJobEventsConfig,
) -> Result<Option<Arc<dyn DirectSandboxManagerClient>>> {
    let expanded = expand_job_events_config(cfg);
    if !expanded.uses_direct_sandbox_manager() {
        return Ok(None);
    }
    expanded.validate()?;
    let url = expanded
        .sandbox_manager_url
        .as_deref()
        .ok_or_else(|| anyhow::anyhow!("sandbox_manager_url missing"))?;
    let token_file = expanded
        .sandbox_manager_token_file
        .clone()
        .ok_or_else(|| anyhow::anyhow!("sandbox_manager_token_file missing"))?;
    let client = HttpDirectSandboxManagerClient::new(url, token_file, expanded.bind_timeout())?;
    Ok(Some(Arc::new(client)))
}

/// Resolve `(agent_pubkey, channel_id)` for a hosted `paseo-daemon` provider ID
/// from `buzz_agents_file`, `BUZZ_PASEO_AGENTS_FILE`, or `BUZZ_PASEO_AGENTS`.
pub fn resolve_buzz_paseo_agent(
    config: &ControllerConfig,
    provider: &str,
) -> Result<(String, String)> {
    let raw = load_buzz_paseo_agents_raw(config)?;
    resolve_buzz_paseo_agent_from_json(&raw, provider, workspace_channel(config)?)
}

// Split homes need not share a filesystem or HOME. Match the daemon's configured
// cwd lexically. The bridge independently checks the signed workspace and roster
// on the relay before calling bind_thread with the actual channel.
fn workspace_channel(config: &ControllerConfig) -> Result<Option<Uuid>> {
    use std::path::Component;
    let route = config.remote_paseo_workspace.as_ref();
    let Some(cwd) = config.remote_paseo_cwd.as_deref() else {
        if route.is_some() {
            bail!("remote_paseo_workspace requires remote_paseo_cwd");
        }
        return Ok(None);
    };
    if !cwd.is_absolute() || cwd.components().any(|c| c == Component::ParentDir) {
        bail!("ambiguous remote_paseo_cwd for hosted job events");
    }
    let mut components = cwd
        .components()
        .skip_while(|c| c.as_os_str() != "workspaces");
    let directory = components.nth(1);
    match (directory, route) {
        (None, None) => Ok(None),
        (Some(Component::Normal(name)), Some(pin))
            if name == pin.directory.as_str()
                && !pin.directory.starts_with('@')
                && !pin.channel_id.is_nil() =>
        {
            Ok(Some(pin.channel_id))
        }
        _ => bail!("remote_paseo_cwd must match a pinned private remote_paseo_workspace"),
    }
}

fn load_buzz_paseo_agents_raw(config: &ControllerConfig) -> Result<String> {
    let file_path = config.buzz_agents_file.clone().or_else(|| {
        std::env::var("BUZZ_PASEO_AGENTS_FILE")
            .ok()
            .map(|s| s.trim().to_owned())
            .filter(|s| !s.is_empty())
            .map(std::path::PathBuf::from)
    });
    if let Some(path) = file_path {
        let expanded = expand_tilde(&path);
        return std::fs::read_to_string(&expanded).map_err(|err| {
            anyhow::anyhow!(
                "job_events enabled but cannot read buzz_agents_file {}: {err}",
                expanded.display()
            )
        });
    }
    if let Ok(raw) = std::env::var("BUZZ_PASEO_AGENTS") {
        if !raw.trim().is_empty() {
            return Ok(raw);
        }
    }
    bail!("job_events enabled in hosted mode but buzz_agents_file / BUZZ_PASEO_AGENTS is not configured")
}

fn resolve_buzz_paseo_agent_from_json(
    raw: &str,
    provider: &str,
    workspace: Option<Uuid>,
) -> Result<(String, String)> {
    let entries: Vec<BuzzPaseoAgentEntry> = serde_json::from_str(raw)
        .map_err(|err| anyhow::anyhow!("invalid buzz agents JSON: {err}"))?;
    let mut matches = entries.into_iter().filter(|e| e.id == provider);
    let Some(entry) = matches.next() else {
        bail!("job_events enabled but provider `{provider}` is missing from buzz agents list");
    };
    if matches.next().is_some() {
        bail!("duplicate buzz provider `{provider}`");
    }
    if !is_hex64(&entry.agent) {
        bail!("buzz agent `{provider}` has invalid 64-hex pubkey");
    }
    // A workspace always wins over a legacy provider default, even during migration.
    let channel = workspace
        .or_else(|| {
            Uuid::parse_str(entry.channel.as_deref()?.trim())
                .ok()
                .filter(|id| !id.is_nil())
        })
        .ok_or_else(|| {
            anyhow::anyhow!(
                "job_events enabled but buzz agent `{provider}` has no valid channel UUID"
            )
        })?;
    Ok((entry.agent, channel.to_string()))
}

fn prune_expired(slots: &mut Slots, now: Instant) {
    slots
        .pending
        .retain(|_, v| now.saturating_duration_since(v.registered_at) < PENDING_BIND_TTL);
    slots
        .direct
        .retain(|_, v| now.saturating_duration_since(v.at) < DIRECT_SLOT_TTL);
}

fn is_hex32(value: &str) -> bool {
    value.len() == 32
        && value
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

fn is_hex64(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

#[cfg(test)]
mod tests {
    use super::*;
    use async_trait::async_trait;
    use order_up_adapters::command::{CommandOutput, CommandSpec};
    use order_up_adapters::error::AdapterResult;
    use std::path::PathBuf;

    struct RecordingRunner {
        stdout: String,
        calls: Mutex<Vec<(Vec<String>, String)>>,
    }

    #[async_trait]
    impl CommandRunner for RecordingRunner {
        async fn run(&self, spec: CommandSpec) -> AdapterResult<CommandOutput> {
            let stdin = spec
                .stdin
                .as_deref()
                .map(|b| String::from_utf8_lossy(b).into_owned())
                .unwrap_or_default();
            self.calls.lock().unwrap().push((spec.args, stdin));
            Ok(CommandOutput {
                status_code: Some(0),
                stdout: self.stdout.as_bytes().to_vec(),
                stderr: Vec::new(),
            })
        }

        async fn run_tail(
            &self,
            spec: CommandSpec,
            _tail_bytes: usize,
        ) -> AdapterResult<CommandOutput> {
            self.run(spec).await
        }
    }

    fn sample_cfg() -> BuzzJobEventsConfig {
        BuzzJobEventsConfig {
            receiver_cli_path: PathBuf::from("/usr/local/bin/buzz-job-receiver"),
            state_dir: PathBuf::from("/tmp/issuance"),
            key_file: PathBuf::from("/tmp/controller.key"),
            relay_url: "wss://relay.example.com".to_owned(),
            relay_addr: None,
            manager_pubkey: "1".repeat(64),
            chat_owner_pubkey: "2".repeat(64),
            namespace: "buzz-agent-dev".to_owned(),
            lifetime_secs: 3600,
            isolated: true,
            timeout_secs: 60,
            sandbox_manager_url: None,
            sandbox_manager_token_file: None,
            ingest_url: None,
            developer: None,
            sandbox_checkpoint_recovery: false,
        }
    }

    fn sample_pending(channel_id: &str) -> PendingJobBind {
        PendingJobBind::new(
            "a".repeat(64),
            channel_id.to_owned(),
            Uuid::new_v4().to_string(),
            Uuid::new_v4().to_string(),
            1,
            Uuid::new_v4().to_string(),
            "acme/widget".to_owned(),
            "acme-widget".to_owned(),
        )
    }

    #[tokio::test]
    async fn pending_store_binds_once_and_rejects_replay_and_mismatch() {
        let store = PendingJobBindStore::new();
        let channel = Uuid::new_v4().to_string();
        let pending = sample_pending(&channel);
        let expected_kitchen = pending.kitchen_id.clone();
        let nonce = store.register(pending).unwrap();

        let runner = RecordingRunner {
            stdout: r#"{"ok":true,"slot":"s1"}"#.to_owned(),
            calls: Mutex::new(Vec::new()),
        };
        let root = "e".repeat(64);
        store
            .bind_thread(
                &runner,
                &sample_cfg(),
                None,
                BindThreadRequest {
                    nonce: nonce.clone(),
                    agent: "a".repeat(64),
                    channel_id: channel.clone(),
                    thread_root: root.clone(),
                },
            )
            .await
            .unwrap();

        {
            let calls = runner.calls.lock().unwrap();
            assert_eq!(calls.len(), 1);
            let payload: serde_json::Value = serde_json::from_str(&calls[0].1).unwrap();
            assert_eq!(payload["thread_root"], root);
            assert_eq!(payload["repository"], "acme/widget");
            assert_eq!(payload["scope"]["kitchen"], expected_kitchen);
        }

        // Replay of the same single-use nonce must fail closed.
        let replay = store
            .bind_thread(
                &runner,
                &sample_cfg(),
                None,
                BindThreadRequest {
                    nonce,
                    agent: "a".repeat(64),
                    channel_id: channel.clone(),
                    thread_root: root.clone(),
                },
            )
            .await
            .unwrap_err();
        assert!(matches!(replay, JobBindError::Unauthorized(_)));

        // Wrong agent pubkey burns the nonce and fails closed.
        let nonce2 = store.register(sample_pending(&channel)).unwrap();
        let mismatch = store
            .bind_thread(
                &runner,
                &sample_cfg(),
                None,
                BindThreadRequest {
                    nonce: nonce2.clone(),
                    agent: "b".repeat(64),
                    channel_id: channel.clone(),
                    thread_root: root.clone(),
                },
            )
            .await
            .unwrap_err();
        assert!(matches!(mismatch, JobBindError::Unauthorized(_)));
        let burned = store
            .bind_thread(
                &runner,
                &sample_cfg(),
                None,
                BindThreadRequest {
                    nonce: nonce2,
                    agent: "a".repeat(64),
                    channel_id: channel,
                    thread_root: root,
                },
            )
            .await
            .unwrap_err();
        assert!(matches!(burned, JobBindError::Unauthorized(_)));
    }

    fn direct_cfg() -> BuzzJobEventsConfig {
        BuzzJobEventsConfig {
            state_dir: PathBuf::new(),
            key_file: PathBuf::new(),
            sandbox_manager_url: Some("http://manager:8081".to_owned()),
            sandbox_manager_token_file: Some(PathBuf::from("/run/token")),
            ingest_url: Some("http://order-up:8741/api/v1/job-events".to_owned()),
            ..sample_cfg()
        }
    }

    fn direct_pending(channel_id: &str) -> PendingJobBind {
        let pending = sample_pending(channel_id);
        let start = DirectJobStartRequest {
            developer: "alice".to_owned(),
            agent_pubkey: pending.agent_pubkey.clone(),
            channel_id: channel_id.to_owned(),
            thread_root: String::new(),
            relay_url: None,
            auth_tag: None,
            owner_pubkey: None,
            job_events: order_up_adapters::buzz::DirectJobEventsSpec {
                owner: None,
                grant: None,
                scope: order_up_adapters::buzz::DirectJobScope {
                    kitchen: pending.kitchen_id.clone(),
                    run: pending.run_id.clone(),
                    session: pending.session.clone(),
                    attempt: "1".to_owned(),
                    project: pending.project.clone(),
                },
                repository: Some(pending.repository.clone()),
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
        pending.with_direct_start(start)
    }

    fn bind_req(nonce: &str, channel: &str, root: &str) -> BindThreadRequest {
        BindThreadRequest {
            nonce: nonce.to_owned(),
            agent: "a".repeat(64),
            channel_id: channel.to_owned(),
            thread_root: root.to_owned(),
        }
    }

    #[tokio::test]
    async fn direct_bind_starts_job_on_the_real_thread_root() {
        use order_up_adapters::buzz::MockDirectSandboxManagerClient;
        let store = PendingJobBindStore::new();
        let channel = Uuid::new_v4().to_string();
        let runner = RecordingRunner {
            stdout: String::new(),
            calls: Mutex::new(Vec::new()),
        };
        let mock = Arc::new(MockDirectSandboxManagerClient::new());
        let manager: Arc<dyn DirectSandboxManagerClient> = mock.clone();
        let root = "e".repeat(64);

        let nonce = store.register(direct_pending(&channel)).unwrap();
        store
            .bind_thread(
                &runner,
                &direct_cfg(),
                Some(&manager),
                bind_req(&nonce, &channel, &root),
            )
            .await
            .unwrap();
        assert!(
            runner.calls.lock().unwrap().is_empty(),
            "direct binds must not run buzz-job-receiver"
        );
        let starts = mock.start_calls();
        assert_eq!(starts.len(), 1);
        assert_eq!(starts[0].thread_root, root);
        assert_eq!(starts[0].channel_id, channel);
        assert_eq!(
            starts[0].job_events.ingest_token.as_deref(),
            Some("scoped-token")
        );

        // A failed launch stops the sandbox bound to the real root, once.
        let stop = store.cancel(&nonce).expect("bound direct sandbox");
        assert_eq!(stop.thread_root.as_deref(), Some(root.as_str()));
        assert_eq!(stop.channel_id.as_deref(), Some(channel.as_str()));
        assert_eq!(stop.agent_pubkey, Some("a".repeat(64)));
        assert_eq!(stop.sandbox_name.as_deref(), Some("sandbox-1"));
        assert!(store.cancel(&nonce).is_none());

        // A refused start fails the bind and leaves nothing to stop.
        mock.fail_next_start("manager refused");
        let nonce = store.register(direct_pending(&channel)).unwrap();
        let err = store
            .bind_thread(
                &runner,
                &direct_cfg(),
                Some(&manager),
                bind_req(&nonce, &channel, &root),
            )
            .await
            .unwrap_err();
        assert!(matches!(err, JobBindError::Failed(_)), "{err}");
        assert!(store.cancel(&nonce).is_none());

        // Without a manager client the bind fails closed.
        let nonce = store.register(direct_pending(&channel)).unwrap();
        let err = store
            .bind_thread(
                &runner,
                &direct_cfg(),
                None,
                bind_req(&nonce, &channel, &root),
            )
            .await
            .unwrap_err();
        assert!(matches!(err, JobBindError::Failed(_)), "{err}");
        assert!(mock.stop_calls().is_empty());
    }

    /// Holds `start_job` until released, recording stops.
    #[derive(Default)]
    struct GatedManager {
        entered: tokio::sync::Notify,
        release: tokio::sync::Notify,
        stops: Mutex<Vec<DirectJobStopRequest>>,
    }

    #[async_trait]
    impl DirectSandboxManagerClient for GatedManager {
        async fn start_job(
            &self,
            _req: &DirectJobStartRequest,
        ) -> AdapterResult<order_up_adapters::buzz::DirectJobStartResponse> {
            self.entered.notify_one();
            self.release.notified().await;
            Ok(order_up_adapters::buzz::DirectJobStartResponse {
                ok: true,
                sandbox_name: "sandbox-gated".to_owned(),
                namespace: "buzz-agent-alice".to_owned(),
                pod_uid: None,
            })
        }

        async fn stop_job(
            &self,
            req: &DirectJobStopRequest,
        ) -> AdapterResult<order_up_adapters::buzz::DirectJobStopResponse> {
            self.stops.lock().unwrap().push(req.clone());
            Ok(order_up_adapters::buzz::DirectJobStopResponse {
                ok: true,
                sandbox_name: "sandbox-gated".to_owned(),
                namespace: "buzz-agent-alice".to_owned(),
                state: "ended".to_owned(),
            })
        }
    }

    #[tokio::test]
    async fn direct_bind_stops_the_sandbox_when_the_launch_fails_mid_start() {
        let store = Arc::new(PendingJobBindStore::new());
        let channel = Uuid::new_v4().to_string();
        let gated = Arc::new(GatedManager::default());
        let manager: Arc<dyn DirectSandboxManagerClient> = gated.clone();
        let root = "c".repeat(64);
        let nonce = store.register(direct_pending(&channel)).unwrap();

        let task = {
            let (store, manager) = (Arc::clone(&store), Arc::clone(&manager));
            let req = bind_req(&nonce, &channel, &root);
            tokio::spawn(async move {
                let runner = RecordingRunner {
                    stdout: String::new(),
                    calls: Mutex::new(Vec::new()),
                };
                store
                    .bind_thread(&runner, &direct_cfg(), Some(&manager), req)
                    .await
            })
        };
        gated.entered.notified().await;
        // The coder launch fails while the manager is still starting the sandbox.
        assert!(store.cancel(&nonce).is_none());
        gated.release.notify_one();
        let err = task.await.unwrap().unwrap_err();
        assert!(matches!(err, JobBindError::Failed(_)), "{err}");
        let stops = gated.stops.lock().unwrap().clone();
        assert_eq!(stops.len(), 1);
        assert_eq!(stops[0].thread_root.as_deref(), Some(root.as_str()));
        assert_eq!(stops[0].sandbox_name.as_deref(), Some("sandbox-gated"));
        assert!(store.cancel(&nonce).is_none());
    }

    #[test]
    fn pending_store_expires_old_nonces_and_resolves_agents() {
        let store = PendingJobBindStore::new();
        let channel = Uuid::new_v4().to_string();
        let t0 = Instant::now();
        let nonce = store.register_at(sample_pending(&channel), t0).unwrap();
        let expired = store.take_verified(
            &BindThreadRequest {
                nonce,
                agent: "a".repeat(64),
                channel_id: channel.clone(),
                thread_root: "f".repeat(64),
            },
            t0 + PENDING_BIND_TTL + Duration::from_secs(1),
        );
        assert!(matches!(expired, Err(JobBindError::Unauthorized(_))));

        let agents_json = serde_json::json!([
            {
                "id": "tyr",
                "label": "Tyr",
                "agent": "a".repeat(64),
                "channel": channel,
            }
        ])
        .to_string();
        let (pk, ch) = resolve_buzz_paseo_agent_from_json(&agents_json, "tyr", None).unwrap();
        assert_eq!(pk, "a".repeat(64));
        assert_eq!(ch, channel);
        assert!(resolve_buzz_paseo_agent_from_json(&agents_json, "missing", None).is_err());
    }

    #[test]
    fn workspace_launch_uses_enrolled_key_and_burns_nonce_on_channel_drift() {
        let dir = tempfile::tempdir().unwrap();
        let roster = dir.path().join("agents.json");
        let channel = Uuid::new_v4();
        let other = Uuid::new_v4();
        let mut cfg: ControllerConfig = serde_json::from_value(serde_json::json!({
            "owner":"alice", "state":dir.path(), "buzz_agents_file":roster,
            "remote_paseo_cwd":"/home/paseo/workspaces/dev/src",
            "remote_paseo_workspace":{"directory":"dev","channel_id":channel}
        }))
        .unwrap();
        let mut agent = serde_json::json!({"id":"worker","label":"Worker","agent":"a".repeat(64)});
        let write = |agents: &[&serde_json::Value]| {
            std::fs::write(&roster, serde_json::to_vec(agents).unwrap()).unwrap();
        };
        write(&[&agent]);
        let resolve = |cfg: &ControllerConfig| resolve_buzz_paseo_agent(cfg, "worker");
        let (key, expected) = resolve(&cfg).unwrap();
        assert_eq!(key, "a".repeat(64));
        assert_eq!(expected, channel.to_string());
        let store = PendingJobBindStore::new();
        let equiv_request = BindThreadRequest {
            nonce: store.register(sample_pending(&expected)).unwrap(),
            agent: key.clone(),
            channel_id: format!(" {} ", expected.to_ascii_uppercase()),
            thread_root: "b".repeat(64),
        };
        assert_eq!(
            store
                .take_verified(&equiv_request, Instant::now())
                .unwrap()
                .channel_id,
            expected
        );
        let mut request = BindThreadRequest {
            nonce: store.register(sample_pending(&expected)).unwrap(),
            agent: key,
            channel_id: other.to_string(),
            thread_root: "b".repeat(64),
        };
        assert!(store.take_verified(&request, Instant::now()).is_err());
        request.channel_id = expected;
        assert!(store.take_verified(&request, Instant::now()).is_err());

        write(&[&agent, &agent]);
        assert!(resolve(&cfg).is_err());
        agent["agent"] = "bad".into();
        write(&[&agent]);
        assert!(resolve(&cfg).is_err());
        agent["agent"] = "a".repeat(64).into();
        agent["channel"] = other.to_string().into();
        write(&[&agent]);
        assert_eq!(resolve(&cfg).unwrap().1, channel.to_string());
        for path in [
            "/home/paseo/assistant",
            "/home/paseo/workspaces/dev2",
            "/home/paseo/workspaces/dev/../dev2",
            "workspaces/dev",
            "dev/src",
        ] {
            cfg.remote_paseo_cwd = Some(path.into());
            assert!(resolve(&cfg).is_err(), "{path}");
        }
        cfg.remote_paseo_cwd = None;
        assert!(resolve(&cfg).is_err());
        cfg.remote_paseo_cwd = Some("/home/paseo/workspaces/@shared".into());
        cfg.remote_paseo_workspace.as_mut().unwrap().directory = "@shared".into();
        assert!(resolve(&cfg).is_err());
        cfg.remote_paseo_workspace.as_mut().unwrap().directory = "dev".into();
        cfg.remote_paseo_cwd = Some("/home/paseo/workspaces/dev".into());
        cfg.remote_paseo_workspace.as_mut().unwrap().channel_id = Uuid::nil();
        assert!(resolve(&cfg).is_err());
        cfg.remote_paseo_workspace = None;
        assert!(resolve(&cfg).is_err());
        cfg.remote_paseo_cwd = Some("dev/src".into());
        assert!(resolve(&cfg).is_err());
        cfg.remote_paseo_cwd = Some("/home/paseo/assistant".into());
        assert_eq!(resolve(&cfg).unwrap().1, other.to_string());
        agent.as_object_mut().unwrap().remove("channel");
        write(&[&agent]);
        assert!(resolve(&cfg).is_err());
    }

    #[tokio::test]
    async fn checkpoint_recovery_bind_pins_thread_root_and_rejects_mismatch() {
        use order_up_adapters::buzz::MockDirectSandboxManagerClient;
        let store = PendingJobBindStore::new();
        let channel = Uuid::new_v4().to_string();
        let expected_root = "c".repeat(64);
        let wrong_root = "d".repeat(64);
        let mgr = Arc::new(MockDirectSandboxManagerClient::new());
        let mgr_dyn: Arc<dyn DirectSandboxManagerClient> = mgr.clone();
        let runner = RecordingRunner {
            stdout: String::new(),
            calls: Mutex::new(Vec::new()),
        };
        let cfg = direct_cfg();

        let make_valid_source = || order_up_adapters::buzz::DirectJobCheckpointSource {
            session: "prior-sess-1".to_owned(),
            attempt: "1".to_owned(),
            checkpoint_key: "dev/gen1/11111111-2222-3333-4444-555555555555.tar.gz".to_owned(),
        };

        // 1. Registering recovery without expected_thread_root fails closed.
        let mut missing_pin = direct_pending(&channel);
        {
            let start = &mut missing_pin.direct.as_mut().unwrap().0;
            start.job_events.scope.attempt = "2".to_owned();
            start.recovery = Some(order_up_adapters::buzz::DirectJobRecovery::checkpoint());
            start.checkpoint_source = Some(make_valid_source());
        }
        assert!(matches!(
            store.register(missing_pin),
            Err(JobBindError::Unauthorized(_))
        ));

        // 2. Registering recovery with mismatched start.thread_root fails closed.
        let mut mismatched_start =
            direct_pending(&channel).with_expected_thread_root(expected_root.clone());
        {
            let start = &mut mismatched_start.direct.as_mut().unwrap().0;
            start.job_events.scope.attempt = "2".to_owned();
            start.thread_root = wrong_root.clone();
            start.recovery = Some(order_up_adapters::buzz::DirectJobRecovery::checkpoint());
            start.checkpoint_source = Some(make_valid_source());
        }
        assert!(matches!(
            store.register(mismatched_start),
            Err(JobBindError::Unauthorized(_))
        ));

        // 3. Registering recovery without verified checkpoint_source or with invalid proof fails closed.
        let mut missing_source =
            direct_pending(&channel).with_expected_thread_root(expected_root.clone());
        {
            let start = &mut missing_source.direct.as_mut().unwrap().0;
            start.job_events.scope.attempt = "2".to_owned();
            start.thread_root = expected_root.clone();
            start.recovery = Some(order_up_adapters::buzz::DirectJobRecovery::checkpoint());
        }
        assert!(matches!(
            store.register(missing_source),
            Err(JobBindError::Unauthorized(_))
        ));

        let mut same_session_source =
            direct_pending(&channel).with_expected_thread_root(expected_root.clone());
        {
            let start = &mut same_session_source.direct.as_mut().unwrap().0;
            start.job_events.scope.attempt = "2".to_owned();
            start.thread_root = expected_root.clone();
            start.recovery = Some(order_up_adapters::buzz::DirectJobRecovery::checkpoint());
            start.checkpoint_source = Some(order_up_adapters::buzz::DirectJobCheckpointSource {
                session: start.job_events.scope.session.clone(),
                ..make_valid_source()
            });
        }
        assert!(matches!(
            store.register(same_session_source),
            Err(JobBindError::Unauthorized(_))
        ));

        let mut ro_recovery = direct_pending(&channel)
            .with_read_only(None)
            .with_expected_thread_root(expected_root.clone());
        {
            let start = &mut ro_recovery.direct.as_mut().unwrap().0;
            start.job_events.scope.attempt = "2".to_owned();
            start.thread_root = expected_root.clone();
            start.job_events.read_only = true;
            start.recovery = Some(order_up_adapters::buzz::DirectJobRecovery::checkpoint());
            start.checkpoint_source = Some(make_valid_source());
        }
        assert!(matches!(
            store.register(ro_recovery),
            Err(JobBindError::Unauthorized(_))
        ));

        // 4. Mismatched callback thread_root fails closed, burns nonce, and never starts sandbox.
        let make_valid_recovery = || {
            let mut bind =
                direct_pending(&channel).with_expected_thread_root(expected_root.clone());
            bind.attempt = 2;
            let start = &mut bind.direct.as_mut().unwrap().0;
            start.job_events.scope.attempt = "2".to_owned();
            start.thread_root = expected_root.clone();
            start.recovery = Some(order_up_adapters::buzz::DirectJobRecovery::checkpoint());
            start.checkpoint_source = Some(make_valid_source());
            bind
        };
        let resolve_req = |nonce: &str, agent: &str, ch: &str| ResolveCheckpointRequest {
            op: ResolveCheckpointOp::ResolveCheckpoint,
            nonce: nonce.to_owned(),
            agent: agent.to_owned(),
            channel_id: ch.to_owned(),
        };

        let nonce_bad = store.register(make_valid_recovery()).unwrap();
        let err = store
            .bind_thread(
                &runner,
                &cfg,
                Some(&mgr_dyn),
                bind_req(&nonce_bad, &channel, &wrong_root),
            )
            .await
            .unwrap_err();
        assert!(matches!(err, JobBindError::Unauthorized(_)), "{err}");
        assert!(mgr.start_calls().is_empty());
        // Nonce is single-use even after rejection.
        let burned = store
            .bind_thread(
                &runner,
                &cfg,
                Some(&mgr_dyn),
                bind_req(&nonce_bad, &channel, &expected_root),
            )
            .await
            .unwrap_err();
        assert!(matches!(burned, JobBindError::Unauthorized(_)), "{burned}");

        // 5. Non-consuming resolve_checkpoint lookup succeeds only for matching unexpired
        //    direct checkpoint reservations, without starting anything or consuming the nonce.
        let nonce_ok = store.register(make_valid_recovery()).unwrap();
        // Wrong agent or channel fails closed without consuming the reservation.
        assert!(matches!(
            store.resolve_checkpoint(&resolve_req(&nonce_ok, &"b".repeat(64), &channel)),
            Err(JobBindError::Unauthorized(_))
        ));
        assert!(matches!(
            store.resolve_checkpoint(&resolve_req(
                &nonce_ok,
                &"a".repeat(64),
                &Uuid::new_v4().to_string(),
            )),
            Err(JobBindError::Unauthorized(_))
        ));
        assert_eq!(
            store
                .resolve_checkpoint(&resolve_req(&nonce_ok, &"a".repeat(64), &channel))
                .expect("matching resolve_checkpoint must return pinned thread_root"),
            expected_root
        );
        assert!(
            mgr.start_calls().is_empty(),
            "resolve_checkpoint must not start a sandbox"
        );
        // Repeated lookup before bind still works (non-consuming).
        assert_eq!(
            store
                .resolve_checkpoint(&resolve_req(&nonce_ok, &"a".repeat(64), &channel))
                .unwrap(),
            expected_root
        );

        // Final bind consumes the nonce once and forwards recovery + checkpoint_source.
        store
            .bind_thread(
                &runner,
                &cfg,
                Some(&mgr_dyn),
                bind_req(&nonce_ok, &channel, &expected_root),
            )
            .await
            .expect("matching thread_root must succeed");
        let calls = mgr.start_calls();
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0].thread_root, expected_root);
        assert_eq!(
            calls[0].recovery,
            Some(order_up_adapters::buzz::DirectJobRecovery::checkpoint())
        );
        assert_eq!(calls[0].checkpoint_source, Some(make_valid_source()));

        // Replay of resolve_checkpoint or bind_thread after bind fails closed.
        assert!(matches!(
            store.resolve_checkpoint(&resolve_req(&nonce_ok, &"a".repeat(64), &channel)),
            Err(JobBindError::Unauthorized(_))
        ));
        assert!(matches!(
            store
                .bind_thread(
                    &runner,
                    &cfg,
                    Some(&mgr_dyn),
                    bind_req(&nonce_ok, &channel, &expected_root),
                )
                .await,
            Err(JobBindError::Unauthorized(_))
        ));

        // 6. Ordinary direct jobs, legacy non-direct jobs, cancelled reservations, and expired
        //    reservations all fail closed on resolve_checkpoint.
        let ordinary_nonce = store.register(direct_pending(&channel)).unwrap();
        assert!(matches!(
            store.resolve_checkpoint(&resolve_req(&ordinary_nonce, &"a".repeat(64), &channel)),
            Err(JobBindError::Unauthorized(_))
        ));
        let legacy_nonce = store.register(sample_pending(&channel)).unwrap();
        assert!(matches!(
            store.resolve_checkpoint(&resolve_req(&legacy_nonce, &"a".repeat(64), &channel)),
            Err(JobBindError::Unauthorized(_))
        ));
        let cancelled_nonce = store.register(make_valid_recovery()).unwrap();
        assert!(store.cancel(&cancelled_nonce).is_none());
        assert!(matches!(
            store.resolve_checkpoint(&resolve_req(&cancelled_nonce, &"a".repeat(64), &channel)),
            Err(JobBindError::Unauthorized(_))
        ));
        let t0 = Instant::now();
        let expiring_nonce = store.register_at(make_valid_recovery(), t0).unwrap();
        assert!(matches!(
            store.resolve_checkpoint_at(
                &resolve_req(&expiring_nonce, &"a".repeat(64), &channel),
                t0 + PENDING_BIND_TTL + Duration::from_secs(1),
            ),
            Err(JobBindError::Unauthorized(_))
        ));
    }
}
