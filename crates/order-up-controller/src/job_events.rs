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

use std::collections::BTreeMap;
use std::sync::Mutex;
use std::time::{Duration, Instant};

use anyhow::{bail, Result};
use order_up_adapters::buzz::{bind_job_events, BuzzJobEventsConfig, JobBindInput};
use order_up_adapters::command::CommandRunner;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::config::{expand_tilde, BuzzPaseoAgentEntry, ControllerConfig};

const MAX_PENDING_BINDS: usize = 64;
const PENDING_BIND_TTL: Duration = Duration::from_secs(90);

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
    registered_at: Instant,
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
            registered_at: Instant::now(),
        }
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
    entries: Mutex<BTreeMap<String, PendingJobBind>>,
}

impl PendingJobBindStore {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn register(&self, bind: PendingJobBind) -> Result<String, JobBindError> {
        self.register_at(bind, Instant::now())
    }

    fn register_at(&self, mut bind: PendingJobBind, now: Instant) -> Result<String, JobBindError> {
        let mut guard = self
            .entries
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        prune_expired(&mut guard, now);
        if guard.len() >= MAX_PENDING_BINDS {
            return Err(JobBindError::CapacityExhausted);
        }
        bind.registered_at = now;
        let nonce = Uuid::new_v4().simple().to_string();
        guard.insert(nonce.clone(), bind);
        Ok(nonce)
    }

    pub fn cancel(&self, nonce: &str) {
        let mut guard = self
            .entries
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        guard.remove(nonce);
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
        if Uuid::parse_str(req.channel_id.trim()).is_err() {
            return Err(JobBindError::Unauthorized("invalid channel_id UUID"));
        }
        if !is_hex64(&req.thread_root) {
            return Err(JobBindError::Unauthorized("invalid thread_root event id"));
        }
        let mut guard = self
            .entries
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        prune_expired(&mut guard, now);
        let Some(pending) = guard.remove(&req.nonce) else {
            return Err(JobBindError::Unauthorized(
                "unknown, expired, or already-used bind nonce",
            ));
        };
        if pending.agent_pubkey != req.agent || pending.channel_id != req.channel_id {
            return Err(JobBindError::Unauthorized(
                "agent or channel does not match controller launch reservation",
            ));
        }
        Ok(pending)
    }

    /// Consume the single-use reservation and execute `buzz-job-receiver bind`
    /// with the controller's own trusted scope and repository metadata.
    pub async fn bind_thread(
        &self,
        runner: &dyn CommandRunner,
        cfg: &BuzzJobEventsConfig,
        req: BindThreadRequest,
    ) -> Result<(), JobBindError> {
        let pending = self.take_verified(&req, Instant::now())?;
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
}

/// Expand leading `~` paths in a [`BuzzJobEventsConfig`].
pub fn expand_job_events_config(cfg: &BuzzJobEventsConfig) -> BuzzJobEventsConfig {
    let mut out = cfg.clone();
    out.receiver_cli_path = expand_tilde(&cfg.receiver_cli_path);
    out.state_dir = expand_tilde(&cfg.state_dir);
    out.key_file = expand_tilde(&cfg.key_file);
    out
}

/// Resolve `(agent_pubkey, channel_id)` for a hosted `paseo-daemon` provider ID
/// from `buzz_agents_file`, `BUZZ_PASEO_AGENTS_FILE`, or `BUZZ_PASEO_AGENTS`.
pub fn resolve_buzz_paseo_agent(
    config: &ControllerConfig,
    provider: &str,
) -> Result<(String, String)> {
    let raw = load_buzz_paseo_agents_raw(config)?;
    resolve_buzz_paseo_agent_from_json(&raw, provider)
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

fn resolve_buzz_paseo_agent_from_json(raw: &str, provider: &str) -> Result<(String, String)> {
    let entries: Vec<BuzzPaseoAgentEntry> = serde_json::from_str(raw)
        .map_err(|err| anyhow::anyhow!("invalid buzz agents JSON: {err}"))?;
    let Some(entry) = entries.into_iter().find(|e| e.id == provider) else {
        bail!("job_events enabled but provider `{provider}` is missing from buzz agents list");
    };
    if !is_hex64(&entry.agent) {
        bail!("buzz agent `{provider}` has invalid 64-hex pubkey");
    }
    let Some(channel) = entry
        .channel
        .as_deref()
        .map(str::trim)
        .filter(|s| Uuid::parse_str(s).is_ok())
    else {
        bail!("job_events enabled but buzz agent `{provider}` has no valid channel UUID");
    };
    Ok((entry.agent, channel.to_owned()))
}

fn prune_expired(entries: &mut BTreeMap<String, PendingJobBind>, now: Instant) {
    entries.retain(|_, v| now.saturating_duration_since(v.registered_at) < PENDING_BIND_TTL);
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
        let (pk, ch) = resolve_buzz_paseo_agent_from_json(&agents_json, "tyr").unwrap();
        assert_eq!(pk, "a".repeat(64));
        assert_eq!(ch, channel);
        assert!(resolve_buzz_paseo_agent_from_json(&agents_json, "missing").is_err());
    }
}
