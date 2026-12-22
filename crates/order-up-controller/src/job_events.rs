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
    bind_job_events, sign_direct_job, BuzzJobEventsConfig, DirectJobStartRequest,
    DirectJobStopRequest, DirectSandboxManagerClient, HttpDirectSandboxManagerClient, JobBindInput,
};
use order_up_adapters::command::CommandRunner;
use order_up_db::hosted_interviews::{fingerprint, Binding, Operation, Reply, Scope};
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
    direct: Option<DirectStart>,
    interview: Option<InterviewLaunch>,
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

#[derive(Clone)]
struct InterviewLaunch {
    db: Arc<order_up_db::OrderUpWriteDb>,
    round_id: i64,
    target: String,
    forge: String,
}
impl std::fmt::Debug for InterviewLaunch {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("InterviewLaunch")
            .field("round_id", &self.round_id)
            .finish_non_exhaustive()
    }
}
impl InterviewLaunch {
    async fn stage(
        &self,
        cfg: &BuzzJobEventsConfig,
        start: &mut DirectJobStartRequest,
    ) -> Option<String> {
        use order_up_adapters::buzz::interview_https;
        let policy = cfg.exit_interview.as_ref()?;
        let j = &mut start.job_events;
        if !j.isolated
            || cfg.signs_direct_jobs()
            || j.owner.is_some()
            || j.grant.is_some()
            || !interview_https(cfg.sandbox_manager_url.as_deref()?)
            || !interview_https(j.ingest_url.as_deref()?)
            || cfg.ingest_url != j.ingest_url
        {
            return None;
        }
        let s = &j.scope;
        let b = Binding {
            scope: Scope {
                kitchen: s.kitchen.clone(),
                run: s.run.clone(),
                session: s.session.clone(),
                attempt: s.attempt.clone(),
                project: s.project.clone(),
            },
            target: self.target.clone(),
            forge: self.forge.clone(),
            round_id: self.round_id,
            repository: j.repository.clone()?,
            channel_id: start.channel_id.clone(),
            thread_root: start.thread_root.clone(),
            agent_pubkey: start.agent_pubkey.clone(),
            model: policy.model.clone(),
            input_price: policy.input_microusd_per_token,
            output_price: policy.output_microusd_per_token,
        };
        let token = format!("{}{}", Uuid::new_v4().simple(), Uuid::new_v4().simple());
        let hash = fingerprint(&token);
        let staged = tokio::time::timeout(
            Duration::from_millis(500),
            self.db
                .hosted_interview(hash.clone(), Operation::Stage(Box::new(b))),
        )
        .await;
        if !matches!(staged, Ok(Ok(Reply::Accepted))) {
            return None;
        }
        j.exit_interview_token = Some(token);
        Some(hash)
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
            direct: None,
            interview: None,
            registered_at: Instant::now(),
        }
    }

    /// Start this launch through the direct sandbox manager once the bridge binds
    /// the real thread root, instead of running `buzz-job-receiver bind`.
    pub fn with_direct_start(mut self, start: DirectJobStartRequest) -> Self {
        self.direct = Some(DirectStart(Box::new(start)));
        self
    }

    pub(crate) fn reserve_interview(
        &mut self,
        db: Arc<order_up_db::OrderUpWriteDb>,
        round_id: i64,
        target: String,
        forge: String,
    ) {
        self.interview = Some(InterviewLaunch {
            db,
            round_id,
            target,
            forge,
        });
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

    /// Withdraw a reservation after a failed coder launch. Returns the stop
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
        if let Some(DirectStart(mut start)) = pending.direct.take() {
            start.thread_root.clone_from(&req.thread_root);
            start.job_events.exit_interview_token = None;
            let staged = if let Some(launch) = pending.interview {
                launch
                    .stage(cfg, &mut start)
                    .await
                    .map(|hash| (launch, hash))
            } else {
                None
            };
            let mut expiry = None;
            let started = start_direct_job(runner, cfg, manager, *start, &mut expiry).await;
            let result = self.finish_direct(&req.nonce, manager, started).await;
            if let Some((launch, hash)) = staged {
                let op = if result.is_ok() {
                    Operation::Confirm(expiry)
                } else {
                    Operation::Revoke(launch.round_id)
                };
                let _ = tokio::time::timeout(
                    Duration::from_millis(500),
                    launch.db.hosted_interview(hash, op),
                )
                .await;
            }
            return result;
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
    expiry: &mut Option<i64>,
) -> Result<DirectJobStopRequest, JobBindError> {
    let Some(manager) = manager else {
        return Err(JobBindError::Failed(
            "direct sandbox manager client is unavailable".to_owned(),
        ));
    };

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
            *expiry = started.exit_interview_expires_at;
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
            exit_interview: None,
            sandbox_manager_url: None,
            sandbox_manager_token_file: None,
            ingest_url: None,
            developer: None,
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
            exit_interview: None,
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
                exit_interview_token: None,
                ingest_token: Some("scoped-token".to_owned()),
                allow_open_revision: false,
                isolated: true,
            },
            env: BTreeMap::new(),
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
                exit_interview_expires_at: None,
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
}
