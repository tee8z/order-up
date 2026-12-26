use std::collections::{BTreeMap, BTreeSet};
use std::ffi::OsStr;
use std::fs::{File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use regex::Regex;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use tokio::io::AsyncWriteExt;
use tokio::process::Command;
use tokio_util::sync::CancellationToken;

use crate::error::{AdapterError, AdapterResult};
use crate::github::{CommitChecksReport, GitHub};
use order_up_core::config::{ActionsCheckGate, RequiredActionsChecks};

mod sandbox;
pub use sandbox::{
    hmac_sha256_hex, sign_artifact_get_url, sign_artifact_put_url, verify_artifact_signature,
    ArtifactUrlDescriptor, RemoteSandboxVerifier, SandboxJournal, SandboxPoll, SandboxResult,
    SandboxTask,
};

/// Verifier exit status denoting a clean repository stage failure (as opposed
/// to verifier infrastructure failure).
pub const STAGE_FAILED_EXIT_CODE: i32 = 20;

/// Maximum byte size accepted for the privileged verifier control record.
pub const MAX_CONTROL_RECORD_BYTES: usize = 4096;

/// Maximum retained UTF-8 byte length of the sanitized diagnostic tail.
pub const MAX_DIAGNOSTIC_TAIL_BYTES: usize = 12 * 1024;

/// Maximum retained line count of the sanitized diagnostic tail.
pub const MAX_DIAGNOSTIC_TAIL_LINES: usize = 200;

/// Default sudo wrapper and verifier symlink on NixOS `builder`.
pub const DEFAULT_SUDO_BIN: &str = "/run/wrappers/bin/sudo";
pub const DEFAULT_VERIFIER_LINK: &str = "/run/current-system/sw/bin/order-up-expo";
pub const DEFAULT_SYSTEMD_RUN_BIN: &str = "/run/current-system/sw/bin/systemd-run";
pub const DEFAULT_SYSTEMCTL_BIN: &str = "/run/current-system/sw/bin/systemctl";
pub const DEFAULT_GATE_CLEANUP_BIN: &str = "/run/current-system/sw/bin/lab-gate-cleanup";
pub const VERIFIER_SYSTEMD_SLICE: &str = "app.slice";
/// Floor and fallback memory ceilings for transient verifier units in `app.slice`.
/// The live ceilings scale with host RAM (see [`VerifierMemoryLimits`]); these
/// values apply when `/proc/meminfo` is unreadable or the host is small.
pub const VERIFIER_UNIT_MEMORY_HIGH: &str = "16G";
pub const VERIFIER_UNIT_MEMORY_MAX: &str = "20G";
pub const VERIFIER_UNIT_MEMORY_SWAP_MAX: &str = "4G";
/// RAM (GiB) always left to the OS, Paseo, and host services above a verifier unit.
pub const VERIFIER_HOST_OS_FLOOR_GIB: u64 = 3;
/// `MemoryHigh` as a percentage of the scaled `MemoryMax`.
pub const VERIFIER_MEMORY_HIGH_PERCENT: u64 = 85;

/// `MemoryHigh` / `MemoryMax` (GiB) for a transient verifier unit.
///
/// `MemoryMax` is host `MemTotal` minus [`VERIFIER_HOST_OS_FLOOR_GIB`], and
/// `MemoryHigh` is [`VERIFIER_MEMORY_HIGH_PERCENT`] of that. Both never drop
/// below the 16G / 20G floor, which is also the fallback when RAM is unreadable.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct VerifierMemoryLimits {
    pub high_gib: u64,
    pub max_gib: u64,
}

impl VerifierMemoryLimits {
    /// The 16G / 20G floor and fallback.
    pub const FALLBACK: Self = Self {
        high_gib: 16,
        max_gib: 20,
    };

    /// Scale from host `MemTotal` in KiB (`None` or `0` means unreadable).
    pub fn from_host_total_kib(total_kib: Option<u64>) -> Self {
        let Some(kib) = total_kib.filter(|kib| *kib > 0) else {
            return Self::FALLBACK;
        };
        let max_gib = (kib / (1024 * 1024)).saturating_sub(VERIFIER_HOST_OS_FLOOR_GIB);
        if max_gib <= Self::FALLBACK.max_gib {
            return Self::FALLBACK;
        }
        let high_gib = (max_gib * VERIFIER_MEMORY_HIGH_PERCENT / 100).max(Self::FALLBACK.high_gib);
        Self { high_gib, max_gib }
    }

    /// Scale from `/proc/meminfo` content.
    pub fn from_meminfo(meminfo: &str) -> Self {
        let total_kib = meminfo.lines().find_map(|line| {
            line.strip_prefix("MemTotal:")?
                .split_whitespace()
                .next()?
                .parse::<u64>()
                .ok()
        });
        Self::from_host_total_kib(total_kib)
    }

    /// Read the live host's `/proc/meminfo`.
    pub fn detect() -> Self {
        std::fs::read_to_string("/proc/meminfo")
            .map(|text| Self::from_meminfo(&text))
            .unwrap_or(Self::FALLBACK)
    }

    pub fn memory_high(&self) -> String {
        format!("{}G", self.high_gib)
    }

    pub fn memory_max(&self) -> String {
        format!("{}G", self.max_gib)
    }
}
/// Grace added on top of `VerifierLimits::timeout` for systemd's `RuntimeMaxSec` backstop.
pub const VERIFIER_RUNTIME_BACKSTOP_GRACE_SECS: u64 = 30;
pub const BROWSER_STAGE_NAME: &str = "order-up-ui-acceptance";
/// Synthetic stage key emitted by `order-up-verifier` when `[scope].dead_dependency_items`
/// (or `dead_dependency_items_scheduled`) fails (`LAB-172`).
pub const DEAD_DEPENDENCY_ITEMS_STAGE_NAME: &str = "dead-dependency-items";
/// Synthetic stage key emitted by `order-up-verifier` when named acceptance tests
/// (`[check:test/<exact_test_name>]`) fail or do not match an exact libtest entry.
pub const ACCEPTANCE_TESTS_STAGE_NAME: &str = "acceptance-tests";
/// Maximum unique named acceptance tests executed per verification run.
pub const MAX_ACCEPTANCE_TESTS: usize = 16;
/// Maximum ASCII length of a single exact Rust libtest path in `[check:test/<name>]`.
pub const MAX_ACCEPTANCE_TEST_NAME_LEN: usize = 128;

/// Returns true iff `name` is a bounded exact Rust libtest identifier path
/// (`^[A-Za-z_][A-Za-z0-9_]*(?:::[A-Za-z_][A-Za-z0-9_]*)*$`).
pub fn is_valid_acceptance_test_name(name: &str) -> bool {
    if name.is_empty() || name.len() > MAX_ACCEPTANCE_TEST_NAME_LEN {
        return false;
    }
    name.split("::").all(|segment| {
        let mut bytes = segment.bytes();
        let Some(first) = bytes.next() else {
            return false;
        };
        (first.is_ascii_alphabetic() || first == b'_')
            && bytes.all(|b| b.is_ascii_alphanumeric() || b == b'_')
    })
}

const SYSTEMD_PROBE_TIMEOUT: Duration = Duration::from_secs(2);
const SYSTEMCTL_STOP_TIMEOUT: Duration = Duration::from_secs(8);
const SYSTEMCTL_KILL_TIMEOUT: Duration = Duration::from_secs(5);
const SYSTEMCTL_SHOW_TIMEOUT: Duration = Duration::from_secs(2);
const GATE_CLEANUP_TIMEOUT: Duration = Duration::from_secs(20);

static VERIFIER_UNIT_SEQ: AtomicU64 = AtomicU64::new(1);

/// Resolve the sudoers-matching immutable store path of `order-up-expo`.
pub fn resolve_default_verifier_argv() -> AdapterResult<Vec<String>> {
    SystemLinkCommand::system_default().resolve()
}

/// The trusted system verifier: a fixed sudo identity prefix plus the store
/// path the system link points at when the command is resolved.
#[derive(Debug, Clone, PartialEq, Eq)]
struct SystemLinkCommand {
    prefix: Vec<String>,
    link: PathBuf,
}

impl SystemLinkCommand {
    fn system_default() -> Self {
        Self {
            prefix: vec![
                DEFAULT_SUDO_BIN.to_string(),
                "-k".to_string(),
                "-n".to_string(),
                "-u".to_string(),
                "order-up-expo".to_string(),
            ],
            link: PathBuf::from(DEFAULT_VERIFIER_LINK),
        }
    }

    /// Sudoers names only the current store path, so a NixOS rebuild of the
    /// verifier must take effect without a controller restart (LAB-482). A
    /// missing or broken link fails closed; there is no fallback to an earlier
    /// store path.
    fn resolve(&self) -> AdapterResult<Vec<String>> {
        let resolved = std::fs::canonicalize(&self.link)?;
        let mut argv = self.prefix.clone();
        argv.push(resolved.to_string_lossy().into_owned());
        Ok(argv)
    }
}

/// How [`KitchenCheckRunner`] builds the argv for each probe and run.
#[derive(Debug, Clone, PartialEq, Eq)]
enum VerifierCommand {
    /// Resolved again on every invocation.
    SystemLink(SystemLinkCommand),
    /// Caller-supplied argv, used exactly as given.
    Explicit(Vec<String>),
}

impl VerifierCommand {
    fn argv(&self) -> AdapterResult<Vec<String>> {
        match self {
            Self::SystemLink(command) => command.resolve(),
            Self::Explicit(argv) => Ok(argv.clone()),
        }
    }
}

/// Transient user systemd unit metadata attached to a wrapped verifier invocation.
#[derive(Debug, Clone, PartialEq, Eq)]
struct TransientVerifierUnit {
    unit: String,
    systemctl_bin: String,
    sudo_bin: String,
    gate_cleanup_bin: String,
    cgroup_dir: PathBuf,
}

/// Resolved subprocess invocation for [`KitchenCheckRunner::run`].
#[derive(Debug, Clone, PartialEq, Eq)]
struct VerifierInvocation {
    argv: Vec<String>,
    transient: Option<TransientVerifierUnit>,
}

/// Host systemd environment inputs used to decide whether to wrap `DEFAULT_SUDO_BIN`.
#[derive(Debug, Clone, Copy)]
struct SystemdWrapperEnv<'a> {
    systemd_run_bin: Option<&'a str>,
    systemctl_bin: Option<&'a str>,
    gate_cleanup_bin: Option<&'a str>,
    manager_reachable: bool,
    supervising_service: Option<&'a str>,
    memory: VerifierMemoryLimits,
}

/// Generate a unique transient unit name matching `lab-gate-cleanup`'s required
/// pattern (`^lab-gate-[A-Za-z0-9_-]+\.service$`).
fn next_verifier_unit_name() -> String {
    let seq = VERIFIER_UNIT_SEQ.fetch_add(1, Ordering::Relaxed);
    let pid = std::process::id();
    let nonce = uuid::Uuid::new_v4().simple().to_string();
    format!("lab-gate-verifier-{pid}-{seq}-{}.service", &nonce[..8])
}

fn verifier_unit_cgroup_dir(unit: &str) -> PathBuf {
    // SAFETY: `getuid` is always safe.
    let uid = unsafe { libc::getuid() };
    PathBuf::from(format!(
        "/sys/fs/cgroup/user.slice/user-{uid}.slice/user@{uid}.service/{VERIFIER_SYSTEMD_SLICE}/{unit}"
    ))
}

fn cgroup_events_empty(content: &str) -> Option<bool> {
    for line in content.lines() {
        let mut parts = line.split_whitespace();
        if let (Some("populated"), Some(val), None) = (parts.next(), parts.next(), parts.next()) {
            return Some(val == "0");
        }
    }
    None
}

fn is_cgroup_drained(cgroup_dir: &Path) -> bool {
    match std::fs::read_to_string(cgroup_dir.join("cgroup.events")) {
        Ok(content) => cgroup_events_empty(&content).unwrap_or(false),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => true,
        Err(_) => false,
    }
}

fn has_user_systemd_session(
    xdg_runtime_dir: Option<&OsStr>,
    dbus_session_bus_address: Option<&OsStr>,
) -> bool {
    xdg_runtime_dir.is_some_and(|v| !v.is_empty())
        || dbus_session_bus_address.is_some_and(|v| !v.is_empty())
}

fn is_valid_systemd_unit_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() < 256
        && name
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '@' | '.' | '_' | '-' | ':'))
}

fn is_user_manager_unit(segment: &str) -> bool {
    segment
        .strip_prefix("user@")
        .and_then(|rest| rest.strip_suffix(".service"))
        .is_some_and(|uid| !uid.is_empty() && uid.bytes().all(|b| b.is_ascii_digit()))
}

/// Detect the supervising user `systemd` service unit (for example
/// `order-up-server.service` or `paseo-kitchen.service`) from `/proc/self/cgroup`.
///
/// Only units beneath `user@<uid>.service/` are returned so `BindsTo=` always
/// references a unit managed by the same user `systemd` instance.
fn detect_supervising_service_from_cgroup(content: &str) -> Option<String> {
    for line in content.lines() {
        let Some(cgroup_path) = line.splitn(3, ':').nth(2).map(str::trim) else {
            continue;
        };
        let segments: Vec<&str> = cgroup_path.split('/').filter(|s| !s.is_empty()).collect();
        let Some(user_mgr_idx) = segments.iter().position(|s| is_user_manager_unit(s)) else {
            continue;
        };
        for segment in segments[user_mgr_idx + 1..].iter().rev() {
            if segment.ends_with(".service")
                && segment.len() > ".service".len()
                && is_valid_systemd_unit_name(segment)
            {
                return Some((*segment).to_string());
            }
        }
    }
    None
}

fn is_executable_file(path: &Path) -> bool {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::metadata(path)
            .map(|m| m.is_file() && (m.permissions().mode() & 0o111 != 0))
            .unwrap_or(false)
    }
    #[cfg(not(unix))]
    {
        std::fs::metadata(path)
            .map(|m| m.is_file())
            .unwrap_or(false)
    }
}

fn resolve_binary_in(name: &str, path_env: Option<&OsStr>, fallback: &str) -> Option<String> {
    if let Some(paths) = path_env {
        for dir in std::env::split_paths(paths) {
            if dir.as_os_str().is_empty() {
                continue;
            }
            let candidate = dir.join(name);
            if is_executable_file(&candidate) {
                return Some(candidate.to_string_lossy().into_owned());
            }
        }
    }
    let fallback_path = Path::new(fallback);
    if is_executable_file(fallback_path) {
        return Some(fallback.to_string());
    }
    None
}

async fn run_bounded_output(
    program: &str,
    args: &[&str],
    timeout: Duration,
) -> Result<std::process::Output, String> {
    let mut cmd = Command::new(program);
    cmd.args(args)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    let child = cmd
        .spawn()
        .map_err(|err| format!("spawn `{program}` failed: {err}"))?;
    match tokio::time::timeout(timeout, child.wait_with_output()).await {
        Ok(Ok(output)) => Ok(output),
        Ok(Err(err)) => Err(format!("wait `{program}` failed: {err}")),
        Err(_) => Err(format!(
            "`{program} {}` timed out after {}s",
            args.join(" "),
            timeout.as_secs()
        )),
    }
}

async fn probe_user_systemd_manager(systemctl_bin: &str, timeout: Duration) -> bool {
    match run_bounded_output(
        systemctl_bin,
        &["--user", "show", "--property=Version"],
        timeout,
    )
    .await
    {
        Ok(output) => output.status.success(),
        Err(_) => false,
    }
}

/// Wrap the production `sudo` verifier command in a transient `systemd-run --user`
/// unit under `app.slice` so heavy builds run outside `order-up-server.service`'s
/// tight `MemoryMax` cgroup.
///
/// Requires `systemd-run`, `systemctl`, and `lab-gate-cleanup` to be resolvable
/// and the user systemd manager to be reachable; otherwise falls back to direct
/// execution. Uses `lab-gate-verifier-<id>.service` so `lab-gate-cleanup` can
/// drain cross-UID `order-up-expo` descendants on `ExecStopPost` and teardown.
fn wrap_verifier_argv_with(
    argv: &[String],
    env: SystemdWrapperEnv<'_>,
    timeout: Duration,
    unit_name: impl FnOnce() -> String,
) -> VerifierInvocation {
    let is_default_sudo = argv.first().map(String::as_str) == Some(DEFAULT_SUDO_BIN);
    if !is_default_sudo || !env.manager_reachable {
        return VerifierInvocation {
            argv: argv.to_vec(),
            transient: None,
        };
    }
    let (Some(systemd_run), Some(systemctl), Some(gate_cleanup)) =
        (env.systemd_run_bin, env.systemctl_bin, env.gate_cleanup_bin)
    else {
        return VerifierInvocation {
            argv: argv.to_vec(),
            transient: None,
        };
    };

    let unit = unit_name();
    let runtime_max_secs = timeout
        .as_secs()
        .saturating_add(VERIFIER_RUNTIME_BACKSTOP_GRACE_SECS);
    let mut wrapped = Vec::with_capacity(argv.len() + 31);
    wrapped.push(systemd_run.to_string());
    wrapped.push("--user".to_string());
    wrapped.push("--wait".to_string());
    wrapped.push("--pipe".to_string());
    wrapped.push("--collect".to_string());
    wrapped.push("--quiet".to_string());
    wrapped.push("--expand-environment=no".to_string());
    wrapped.push(format!("--slice={VERIFIER_SYSTEMD_SLICE}"));
    wrapped.push(format!("--unit={unit}"));
    wrapped.push("-p".to_string());
    wrapped.push("MemoryAccounting=yes".to_string());
    wrapped.push("-p".to_string());
    wrapped.push(format!("MemoryHigh={}", env.memory.memory_high()));
    wrapped.push("-p".to_string());
    wrapped.push(format!("MemoryMax={}", env.memory.memory_max()));
    wrapped.push("-p".to_string());
    wrapped.push(format!("MemorySwapMax={VERIFIER_UNIT_MEMORY_SWAP_MAX}"));
    wrapped.push("-p".to_string());
    wrapped.push("KillMode=control-group".to_string());
    wrapped.push("-p".to_string());
    wrapped.push("TimeoutStopSec=15s".to_string());
    wrapped.push("-p".to_string());
    wrapped.push(format!("RuntimeMaxSec={runtime_max_secs}s"));
    if let Some(service) = env.supervising_service {
        wrapped.push("-p".to_string());
        wrapped.push(format!("BindsTo={service}"));
        wrapped.push("-p".to_string());
        wrapped.push(format!("After={service}"));
    }
    wrapped.push("-p".to_string());
    wrapped.push(format!(
        "ExecStopPost=-{DEFAULT_SUDO_BIN} -k -n {gate_cleanup} --unit {unit}"
    ));
    wrapped.push("--".to_string());
    wrapped.extend(argv.iter().cloned());

    let cgroup_dir = verifier_unit_cgroup_dir(&unit);
    VerifierInvocation {
        argv: wrapped,
        transient: Some(TransientVerifierUnit {
            unit,
            systemctl_bin: systemctl.to_string(),
            sudo_bin: DEFAULT_SUDO_BIN.to_string(),
            gate_cleanup_bin: gate_cleanup.to_string(),
            cgroup_dir,
        }),
    }
}

async fn resolve_verifier_run_invocation(argv: &[String], timeout: Duration) -> VerifierInvocation {
    if argv.first().map(String::as_str) != Some(DEFAULT_SUDO_BIN) {
        return VerifierInvocation {
            argv: argv.to_vec(),
            transient: None,
        };
    }
    let has_session = has_user_systemd_session(
        std::env::var_os("XDG_RUNTIME_DIR").as_deref(),
        std::env::var_os("DBUS_SESSION_BUS_ADDRESS").as_deref(),
    );
    if !has_session {
        return VerifierInvocation {
            argv: argv.to_vec(),
            transient: None,
        };
    }
    let path_env = std::env::var_os("PATH");
    let systemd_run =
        resolve_binary_in("systemd-run", path_env.as_deref(), DEFAULT_SYSTEMD_RUN_BIN);
    let systemctl = resolve_binary_in("systemctl", path_env.as_deref(), DEFAULT_SYSTEMCTL_BIN);
    let gate_cleanup = resolve_binary_in(
        "lab-gate-cleanup",
        path_env.as_deref(),
        DEFAULT_GATE_CLEANUP_BIN,
    )
    .map(|p| {
        std::fs::canonicalize(&p)
            .map(|c| c.to_string_lossy().into_owned())
            .unwrap_or(p)
    });
    let (Some(systemd_run_bin), Some(systemctl_bin), Some(gate_cleanup_bin)) =
        (systemd_run, systemctl, gate_cleanup)
    else {
        return VerifierInvocation {
            argv: argv.to_vec(),
            transient: None,
        };
    };
    let manager_reachable = probe_user_systemd_manager(&systemctl_bin, SYSTEMD_PROBE_TIMEOUT).await;
    if !manager_reachable {
        return VerifierInvocation {
            argv: argv.to_vec(),
            transient: None,
        };
    }
    let supervising_service = std::fs::read_to_string("/proc/self/cgroup")
        .ok()
        .and_then(|content| detect_supervising_service_from_cgroup(&content));

    wrap_verifier_argv_with(
        argv,
        SystemdWrapperEnv {
            systemd_run_bin: Some(&systemd_run_bin),
            systemctl_bin: Some(&systemctl_bin),
            gate_cleanup_bin: Some(&gate_cleanup_bin),
            manager_reachable,
            supervising_service: supervising_service.as_deref(),
            memory: VerifierMemoryLimits::detect(),
        },
        timeout,
        next_verifier_unit_name,
    )
}

/// Strongly typed verification phase sent on [`VerifierRequest::phase`] and
/// echoed back in verifier control records ([`RawControlRecord::phase`] and
/// [`VerificationEvidence::phase`]).
///
/// Serializes as kebab-case strings matching the existing JSON wire protocol.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum VerifierPhase {
    Quick,
    #[default]
    Verification,
    RegressionProof,
    BootstrapVerify,
    Scheduled,
    PreRelease,
    PostStagingDeploy,
    PostMergeBatch,
    Extended,
    OnDemand,
    Warm,
    Sandbox,
}

impl VerifierPhase {
    /// Canonical kebab-case wire string for this phase.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Quick => "quick",
            Self::Verification => "verification",
            Self::RegressionProof => "regression-proof",
            Self::BootstrapVerify => "bootstrap-verify",
            Self::Scheduled => "scheduled",
            Self::PreRelease => "pre-release",
            Self::PostStagingDeploy => "post-staging-deploy",
            Self::PostMergeBatch => "post-merge-batch",
            Self::Extended => "extended",
            Self::OnDemand => "on-demand",
            Self::Warm => "warm",
            Self::Sandbox => "sandbox",
        }
    }

    /// Parse a kebab-case wire phase name.
    pub fn parse(raw: &str) -> Option<Self> {
        match raw {
            "quick" => Some(Self::Quick),
            "verification" => Some(Self::Verification),
            "regression-proof" => Some(Self::RegressionProof),
            "bootstrap-verify" => Some(Self::BootstrapVerify),
            "scheduled" => Some(Self::Scheduled),
            "pre-release" => Some(Self::PreRelease),
            "post-staging-deploy" => Some(Self::PostStagingDeploy),
            "post-merge-batch" => Some(Self::PostMergeBatch),
            "extended" => Some(Self::Extended),
            "on-demand" => Some(Self::OnDemand),
            "warm" => Some(Self::Warm),
            "sandbox" => Some(Self::Sandbox),
            _ => None,
        }
    }

    /// Whether this phase is eligible for remote headless sandbox execution.
    pub const fn is_sandbox_eligible(self) -> bool {
        matches!(
            self,
            Self::Quick
                | Self::Verification
                | Self::Scheduled
                | Self::PreRelease
                | Self::RegressionProof
        )
    }
}

impl std::fmt::Display for VerifierPhase {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

impl AsRef<str> for VerifierPhase {
    fn as_ref(&self) -> &str {
        self.as_str()
    }
}

impl std::str::FromStr for VerifierPhase {
    type Err = AdapterError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Self::parse(s)
            .ok_or_else(|| AdapterError::malformed(format!("Unknown verifier phase `{s}`")))
    }
}

/// Expected browser acceptance criteria bounds (`criterion_name -> max_steps`)
/// carried on [`VerifierRequest::browser`].
///
/// Serializes transparently as a JSON object (`{ "<criterion>": <max_steps> }`)
/// to preserve the existing wire format.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct BrowserCheckoutHint {
    criteria_max_steps: BTreeMap<String, i64>,
}

impl BrowserCheckoutHint {
    pub fn new(criteria_max_steps: BTreeMap<String, i64>) -> Self {
        Self { criteria_max_steps }
    }

    pub fn from_criteria<I, K>(iter: I) -> Self
    where
        I: IntoIterator<Item = (K, i64)>,
        K: Into<String>,
    {
        Self {
            criteria_max_steps: iter.into_iter().map(|(k, v)| (k.into(), v)).collect(),
        }
    }

    pub fn criteria(&self) -> &BTreeMap<String, i64> {
        &self.criteria_max_steps
    }

    pub fn len(&self) -> usize {
        self.criteria_max_steps.len()
    }

    pub fn is_empty(&self) -> bool {
        self.criteria_max_steps.is_empty()
    }

    pub fn get(&self, criterion: &str) -> Option<i64> {
        self.criteria_max_steps.get(criterion).copied()
    }

    pub fn into_inner(self) -> BTreeMap<String, i64> {
        self.criteria_max_steps
    }

    /// Validate observed per-criterion failure step counts (`0` = passed,
    /// `1..=max_steps` = failed step) against these expected criteria bounds.
    pub fn validate_observations(
        &self,
        observed: &BTreeMap<String, i64>,
        expect_failure: bool,
    ) -> AdapterResult<BTreeMap<String, i64>> {
        if observed.len() != self.criteria_max_steps.len() {
            return Err(AdapterError::malformed(
                "Invalid browser acceptance evidence",
            ));
        }
        let mut parsed = BTreeMap::new();
        let mut any_nonzero = false;
        for (criterion, &max_steps) in &self.criteria_max_steps {
            let Some(&count) = observed.get(criterion) else {
                return Err(AdapterError::malformed(
                    "Invalid browser acceptance evidence",
                ));
            };
            if count < 0 || count > max_steps {
                return Err(AdapterError::malformed(
                    "Invalid browser acceptance evidence",
                ));
            }
            if count > 0 {
                any_nonzero = true;
            }
            parsed.insert(criterion.clone(), count);
        }
        if any_nonzero != expect_failure {
            return Err(AdapterError::malformed(
                "Invalid browser acceptance evidence",
            ));
        }
        Ok(parsed)
    }
}

impl From<BTreeMap<String, i64>> for BrowserCheckoutHint {
    fn from(criteria_max_steps: BTreeMap<String, i64>) -> Self {
        Self { criteria_max_steps }
    }
}

/// Request envelope serialized to `order-up-expo` over stdin.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct VerifierRequest {
    pub head: String,
    #[serde(default)]
    pub phase: VerifierPhase,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target_id: Option<String>,
    #[serde(default)]
    pub expected_stages: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub part: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub browser: Option<BrowserCheckoutHint>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub attempt: Option<u8>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub round: Option<i32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub generation: Option<i32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub result_format: Option<u8>,
    /// Additional verifier-specific fields (bundle path, target spec, jobs, etc.).
    #[serde(flatten)]
    pub payload: serde_json::Map<String, Value>,
}

/// Resource and wall-clock limits enforced while supervising one verifier run.
#[derive(Debug, Clone, Copy)]
pub struct VerifierLimits {
    pub timeout: Duration,
    pub max_log_bytes: u64,
    pub poll_interval: Duration,
    pub structured_control: bool,
}

impl Default for VerifierLimits {
    fn default() -> Self {
        Self {
            timeout: Duration::from_secs(3600),
            max_log_bytes: 64 * 1024 * 1024,
            poll_interval: Duration::from_millis(250),
            structured_control: true,
        }
    }
}

/// Validated red-to-green regression proof evidence returned by `phase = "regression-proof"`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RegressionProofEvidence {
    pub test: String,
    pub workspace: String,
    pub baseline_outcome: String,
    pub candidate_outcome: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub overlay_paths: Vec<String>,
}

/// Validated static verification-bootstrap evidence returned by `phase = "bootstrap-verify"`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BootstrapVerifyEvidence {
    pub manifest_hash: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub stage_keys: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub browser_criteria: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub skill_paths: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub pillars: Vec<String>,
}

/// Validated evidence returned by a structured verifier execution.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct VerificationEvidence {
    pub head: String,
    pub phase: VerifierPhase,
    pub passed: bool,
    pub failed_stage: Option<String>,
    pub tail: String,
    pub part: Option<i64>,
    pub peak_bytes: Option<i64>,
    pub staging_observed_at: Option<f64>,
    pub browser_error: Option<String>,
    pub browser: Option<BTreeMap<String, i64>>,
    pub browser_checkout: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub skipped_stages: Vec<String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub phase_durations_ms: BTreeMap<String, u64>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub skipped_phases: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub regression_proof: Option<RegressionProofEvidence>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bootstrap_verify: Option<BootstrapVerifyEvidence>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub acceptance_tests: BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub artifact_sha256: Option<String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub timings_ms: BTreeMap<String, u64>,
}

/// Outcome of one verifier execution.
#[derive(Debug, Clone, PartialEq)]
pub enum VerificationOutcome {
    /// Exit code `0`; includes structured evidence when structured mode was enabled.
    Passed(Option<VerificationEvidence>),
    /// Exit code `20` (`STAGE_FAILED`); always carries validated structured evidence.
    StageFailed(VerificationEvidence),
}

/// Decode retained browser-checkout directory identity (`browser.py::checkout_identity`).
pub fn parse_browser_checkout_identity(
    name: &str,
) -> AdapterResult<(u8, Option<i32>, Option<i32>)> {
    static RE: OnceLock<Regex> = OnceLock::new();
    let re = RE.get_or_init(|| {
        Regex::new(r"^([123])(?:-([1-9][0-9]{0,9}))?(?:-verification-([1-9][0-9]{0,9}))?$")
            .expect("valid browser checkout regex")
    });
    let caps = re
        .captures(name)
        .ok_or_else(|| AdapterError::malformed("Invalid browser checkout name"))?;
    let attempt: u8 = caps[1]
        .parse()
        .map_err(|_| AdapterError::malformed("Invalid browser checkout name"))?;
    let round = match caps.get(2) {
        Some(m) => {
            let n: i64 = m
                .as_str()
                .parse()
                .map_err(|_| AdapterError::malformed("Invalid browser checkout round or replay"))?;
            if n > i32::MAX as i64 {
                return Err(AdapterError::malformed(
                    "Invalid browser checkout round or replay",
                ));
            }
            Some(n as i32)
        }
        None => None,
    };
    let generation = match caps.get(3) {
        Some(m) => {
            let n: i64 = m
                .as_str()
                .parse()
                .map_err(|_| AdapterError::malformed("Invalid browser checkout round or replay"))?;
            if !(2..=i32::MAX as i64).contains(&n) {
                return Err(AdapterError::malformed(
                    "Invalid browser checkout round or replay",
                ));
            }
            Some(n as i32)
        }
        None => None,
    };
    Ok((attempt, round, generation))
}

/// Strip ANSI CSI/OSC escape sequences, drop non-printable characters except
/// `\n` and `\t`, keep at most 200 lines, and cap to `<= 12 KiB` of UTF-8.
pub fn strip_ansi_and_bound_tail(raw: &[u8]) -> String {
    static ANSI_RE: OnceLock<Regex> = OnceLock::new();
    let ansi_re = ANSI_RE.get_or_init(|| {
        Regex::new(r"\x1b\[[0-?]*[ -/]*[@-~]|\x1b\][^\x07\x1b]*(?:\x07|\x1b\\)")
            .expect("valid ANSI regex")
    });
    let decoded = String::from_utf8_lossy(raw);
    let stripped = ansi_re.replace_all(&decoded, "");
    let clean: String = stripped
        .chars()
        .filter(|&c| c == '\n' || c == '\t' || !c.is_control())
        .collect();
    let lines: Vec<&str> = clean.lines().collect();
    let start_idx = lines.len().saturating_sub(MAX_DIAGNOSTIC_TAIL_LINES);
    let joined = lines[start_idx..].join("\n");
    if joined.len() <= MAX_DIAGNOSTIC_TAIL_BYTES {
        return joined;
    }
    // Slice from the tail on a valid UTF-8 character boundary.
    let mut byte_start = joined.len() - MAX_DIAGNOSTIC_TAIL_BYTES;
    while !joined.is_char_boundary(byte_start) {
        byte_start += 1;
    }
    joined[byte_start..].to_string()
}

/// Read the verifier's declared diagnostic byte range `[begin, end]` from the
/// run log (`verification_result.py::diagnostic_tail`).
pub fn read_diagnostic_tail(
    log_file: &mut File,
    log_start: u64,
    log_end: u64,
    begin: Option<u64>,
    end: Option<u64>,
) -> AdapterResult<String> {
    read_diagnostic_tail_from(log_file, log_start, log_end, begin, end)
}

fn read_diagnostic_tail_from<R: Read + Seek>(
    log_file: &mut R,
    log_start: u64,
    log_end: u64,
    begin: Option<u64>,
    end: Option<u64>,
) -> AdapterResult<String> {
    match (begin, end) {
        (None, None) => Ok(String::new()),
        (Some(b), Some(e)) => {
            if b < log_start || b > e || e > log_end {
                return Err(AdapterError::malformed(
                    "Invalid diagnostic range in verifier result",
                ));
            }
            let read_from = b.max(e.saturating_sub(MAX_DIAGNOSTIC_TAIL_BYTES as u64));
            let to_read = (e - read_from) as usize;
            log_file.seek(SeekFrom::Start(read_from))?;
            let mut buf = vec![0u8; to_read];
            log_file.read_exact(&mut buf)?;
            Ok(strip_ansi_and_bound_tail(&buf))
        }
        _ => Err(AdapterError::malformed(
            "Invalid diagnostic range in verifier result",
        )),
    }
}

/// A `serde_json::Value` that fails to deserialize when any JSON object repeats a key.
///
/// Privileged verifier records are evidence, so a duplicate field is never a harmless
/// last-write-wins: it is two conflicting claims, and silently keeping one of them
/// would let a failing witness be masked by a second passing entry for the same name.
struct UniqueKeyValue(Value);

impl<'de> Deserialize<'de> for UniqueKeyValue {
    fn deserialize<D: serde::Deserializer<'de>>(de: D) -> Result<Self, D::Error> {
        de.deserialize_any(UniqueKeyValueVisitor)
    }
}

struct UniqueKeyValueVisitor;

impl<'de> serde::de::Visitor<'de> for UniqueKeyValueVisitor {
    type Value = UniqueKeyValue;

    fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("JSON whose objects have unique keys")
    }

    fn visit_bool<E>(self, v: bool) -> Result<Self::Value, E> {
        Ok(UniqueKeyValue(Value::Bool(v)))
    }

    fn visit_i64<E>(self, v: i64) -> Result<Self::Value, E> {
        Ok(UniqueKeyValue(Value::Number(v.into())))
    }

    fn visit_u64<E>(self, v: u64) -> Result<Self::Value, E> {
        Ok(UniqueKeyValue(Value::Number(v.into())))
    }

    fn visit_f64<E: serde::de::Error>(self, v: f64) -> Result<Self::Value, E> {
        serde_json::Number::from_f64(v)
            .map(|n| UniqueKeyValue(Value::Number(n)))
            .ok_or_else(|| E::custom("non-finite JSON number"))
    }

    fn visit_str<E>(self, v: &str) -> Result<Self::Value, E> {
        Ok(UniqueKeyValue(Value::String(v.to_owned())))
    }

    fn visit_string<E>(self, v: String) -> Result<Self::Value, E> {
        Ok(UniqueKeyValue(Value::String(v)))
    }

    fn visit_unit<E>(self) -> Result<Self::Value, E> {
        Ok(UniqueKeyValue(Value::Null))
    }

    fn visit_none<E>(self) -> Result<Self::Value, E> {
        Ok(UniqueKeyValue(Value::Null))
    }

    fn visit_some<D: serde::Deserializer<'de>>(self, de: D) -> Result<Self::Value, D::Error> {
        Deserialize::deserialize(de)
    }

    fn visit_seq<A: serde::de::SeqAccess<'de>>(self, mut acc: A) -> Result<Self::Value, A::Error> {
        let mut items = Vec::new();
        while let Some(UniqueKeyValue(item)) = acc.next_element::<UniqueKeyValue>()? {
            items.push(item);
        }
        Ok(UniqueKeyValue(Value::Array(items)))
    }

    fn visit_map<A: serde::de::MapAccess<'de>>(self, mut acc: A) -> Result<Self::Value, A::Error> {
        let mut map = serde_json::Map::new();
        while let Some((key, UniqueKeyValue(value))) = acc.next_entry::<String, UniqueKeyValue>()? {
            if map.insert(key.clone(), value).is_some() {
                return Err(serde::de::Error::custom(format!(
                    "duplicate object key `{key}`"
                )));
            }
        }
        Ok(UniqueKeyValue(Value::Object(map)))
    }
}

/// Deserialize a field that, when present in JSON, must be a non-null `T`.
///
/// Combined with `#[serde(default)]`, an omitted key deserializes as `None`,
/// whereas an explicit `null` fails instead of silently collapsing to `None`.
fn deserialize_non_null_if_present<'de, D, T>(de: D) -> Result<Option<T>, D::Error>
where
    D: serde::Deserializer<'de>,
    T: Deserialize<'de>,
{
    T::deserialize(de).map(Some)
}

/// Typed browser infrastructure failure kind emitted on `browser_error`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum BrowserErrorKind {
    Timeout,
    Startup,
    Driver,
}

impl BrowserErrorKind {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Timeout => "timeout",
            Self::Startup => "startup",
            Self::Driver => "driver",
        }
    }
}

/// Typed outcome for an individual named acceptance test witness.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum AcceptanceTestOutcome {
    Pass,
    Fail,
}

impl AcceptanceTestOutcome {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Pass => "pass",
            Self::Fail => "fail",
        }
    }
}

/// Unvalidated staging observation nested inside [`RawControlRecord::staging`].
#[derive(Debug, PartialEq, Serialize, Deserialize)]
pub struct RawStagingObservation {
    pub revision: String,
    pub target: String,
    pub observed_at: f64,
}

impl RawStagingObservation {
    fn validate(self, request: &VerifierRequest, exit_code: i32) -> AdapterResult<f64> {
        if exit_code != 0
            || request.phase != VerifierPhase::PostStagingDeploy
            || self.revision != request.head
            || Some(self.target.as_str()) != request.target_id.as_deref()
            || !self.observed_at.is_finite()
            || self.observed_at <= 0.0
        {
            return Err(AdapterError::malformed("Invalid staging observation"));
        }
        Ok(self.observed_at)
    }
}

/// Unvalidated red-to-green regression proof nested inside [`RawControlRecord::regression_proof`].
#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RawRegressionProof {
    pub test: String,
    pub workspace: String,
    pub baseline_outcome: String,
    pub candidate_outcome: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub overlay_paths: Option<Vec<String>>,
}

impl RawRegressionProof {
    fn validate(
        self,
        request: &VerifierRequest,
        exit_code: i32,
    ) -> AdapterResult<RegressionProofEvidence> {
        if self.test.is_empty()
            || self.test.len() > 256
            || self.workspace.is_empty()
            || self.workspace.len() > 256
            || exit_code != 0
            || request.phase != VerifierPhase::RegressionProof
            || self.baseline_outcome != "failed"
            || self.candidate_outcome != "passed"
        {
            return Err(AdapterError::malformed(
                "Invalid regression_proof in verifier result",
            ));
        }
        if let Some(req_test) = request
            .payload
            .get("regression_test")
            .and_then(Value::as_str)
        {
            if req_test != self.test {
                return Err(AdapterError::malformed(
                    "Invalid regression_proof in verifier result",
                ));
            }
        }
        if let Some(req_ws) = request
            .payload
            .get("regression_workspace")
            .and_then(Value::as_str)
        {
            if req_ws != self.workspace {
                return Err(AdapterError::malformed(
                    "Invalid regression_proof in verifier result",
                ));
            }
        }
        let overlay_paths = validate_bounded_strings(
            self.overlay_paths,
            64,
            512,
            "Invalid regression_proof in verifier result",
        )?;
        Ok(RegressionProofEvidence {
            test: self.test,
            workspace: self.workspace,
            baseline_outcome: self.baseline_outcome,
            candidate_outcome: self.candidate_outcome,
            overlay_paths,
        })
    }
}

/// Unvalidated static bootstrap verification nested inside [`RawControlRecord::bootstrap_verify`].
#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RawBootstrapVerify {
    pub manifest_hash: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stage_keys: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub browser_criteria: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub skill_paths: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pillars: Option<Vec<String>>,
}

impl RawBootstrapVerify {
    fn validate(
        self,
        request: &VerifierRequest,
        exit_code: i32,
    ) -> AdapterResult<BootstrapVerifyEvidence> {
        if self.manifest_hash.is_empty()
            || self.manifest_hash.len() > 128
            || exit_code != 0
            || request.phase != VerifierPhase::BootstrapVerify
        {
            return Err(AdapterError::malformed(
                "Invalid bootstrap_verify in verifier result",
            ));
        }
        let err = "Invalid bootstrap_verify in verifier result";
        let stage_keys = validate_bounded_strings(self.stage_keys, 64, 512, err)?;
        let browser_criteria = validate_bounded_strings(self.browser_criteria, 64, 512, err)?;
        let skill_paths = validate_bounded_strings(self.skill_paths, 64, 512, err)?;
        let pillars = validate_bounded_strings(self.pillars, 64, 512, err)?;
        let pillar_set: BTreeSet<&str> = pillars.iter().map(String::as_str).collect();
        let required_pillars: BTreeSet<&str> = ["launch", "doctor", "drive", "evidence", "cleanup"]
            .into_iter()
            .collect();
        if stage_keys.is_empty()
            || skill_paths.is_empty()
            || !required_pillars.is_subset(&pillar_set)
        {
            return Err(AdapterError::malformed(err));
        }
        Ok(BootstrapVerifyEvidence {
            manifest_hash: self.manifest_hash,
            stage_keys,
            browser_criteria,
            skill_paths,
            pillars,
        })
    }
}

struct BrowserInfraFailure {
    kind: BrowserErrorKind,
}

struct BrowserAcceptanceEvidence {
    counts: BTreeMap<String, i64>,
    checkout: Option<String>,
}

/// Mutually exclusive browser evidence states validated from a [`RawControlRecord`].
enum ValidatedBrowserEvidence {
    InfraError(BrowserInfraFailure),
    Acceptance(BrowserAcceptanceEvidence),
    Absent,
}

impl ValidatedBrowserEvidence {
    fn validate(
        browser_error: Option<BrowserErrorKind>,
        browser: Option<BTreeMap<String, i64>>,
        browser_checkout: Option<String>,
        request: &VerifierRequest,
        failed_stage: Option<&str>,
        exit_code: i32,
    ) -> AdapterResult<Self> {
        let mut validated = if let Some(kind) = browser_error {
            if request.browser.is_none()
                || exit_code != STAGE_FAILED_EXIT_CODE
                || failed_stage != Some(BROWSER_STAGE_NAME)
                || browser.is_some()
            {
                return Err(AdapterError::malformed(
                    "Invalid browser infrastructure failure",
                ));
            }
            Self::InfraError(BrowserInfraFailure { kind })
        } else if browser.is_some()
            || (request.browser.is_some()
                && (exit_code == 0 || failed_stage == Some(BROWSER_STAGE_NAME)))
        {
            let expected = request
                .browser
                .as_ref()
                .ok_or_else(|| AdapterError::malformed("Invalid browser acceptance evidence"))?;
            if failed_stage.is_some() && failed_stage != Some(BROWSER_STAGE_NAME) {
                return Err(AdapterError::malformed(
                    "Invalid browser acceptance evidence",
                ));
            }
            let observed = browser
                .as_ref()
                .ok_or_else(|| AdapterError::malformed("Invalid browser acceptance evidence"))?;
            let expected_fail =
                exit_code == STAGE_FAILED_EXIT_CODE && failed_stage == Some(BROWSER_STAGE_NAME);
            let counts = expected.validate_observations(observed, expected_fail)?;
            Self::Acceptance(BrowserAcceptanceEvidence {
                counts,
                checkout: None,
            })
        } else {
            Self::Absent
        };

        if let Some(checkout_name) = browser_checkout {
            let got_identity = parse_browser_checkout_identity(&checkout_name)?;
            let expected_identity = (
                request.attempt.unwrap_or(0),
                request.round,
                request.generation,
            );
            match &mut validated {
                Self::Acceptance(acc) if exit_code == 0 && got_identity == expected_identity => {
                    acc.checkout = Some(checkout_name);
                }
                _ => {
                    return Err(AdapterError::malformed(
                        "The browser checkout differs from the requested attempt, round or replay",
                    ));
                }
            }
        }

        Ok(validated)
    }

    fn into_parts(
        self,
    ) -> (
        Option<String>,
        Option<BTreeMap<String, i64>>,
        Option<String>,
    ) {
        match self {
            Self::InfraError(err) => (Some(err.kind.as_str().to_owned()), None, None),
            Self::Acceptance(acc) => (None, Some(acc.counts), acc.checkout),
            Self::Absent => (None, None, None),
        }
    }
}

/// Private wire schema for [`RawControlRecord`]. Kept private so external callers
/// can never deserialize directly and bypass [`RawControlRecord::parse_unique_json`]'s
/// size bound and recursive duplicate-key checks.
#[derive(Debug, PartialEq, Serialize, Deserialize)]
struct WireControlRecord {
    head: String,
    phase: VerifierPhase,
    passed: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    failed_stage: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    output_start: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    output_end: Option<u64>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_non_null_if_present"
    )]
    part: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    peak_bytes: Option<i64>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_non_null_if_present"
    )]
    staging: Option<RawStagingObservation>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_non_null_if_present"
    )]
    browser_error: Option<BrowserErrorKind>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_non_null_if_present"
    )]
    browser: Option<BTreeMap<String, i64>>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_non_null_if_present"
    )]
    browser_checkout: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    skipped_stages: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    phase_durations_ms: Option<BTreeMap<String, u64>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    skipped_phases: Option<Vec<String>>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_non_null_if_present"
    )]
    regression_proof: Option<RawRegressionProof>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_non_null_if_present"
    )]
    bootstrap_verify: Option<RawBootstrapVerify>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    acceptance_tests: Option<BTreeMap<String, AcceptanceTestOutcome>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    artifact_sha256: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    timings_ms: Option<BTreeMap<String, u64>>,
}

/// Typed, unvalidated verifier control record parsed from bounded unique-key JSON.
///
/// Intentionally has no `Deserialize`, `Clone`, or `Copy` implementation and keeps
/// its inner fields private: callers MUST parse bytes via
/// [`RawControlRecord::parse_unique_json`] (enforcing size bounds and recursive
/// duplicate-key rejection) and linearly consume the record via
/// [`RawControlRecord::into_evidence`] to obtain a validated [`VerificationEvidence`].
#[derive(Debug, PartialEq)]
pub struct RawControlRecord(WireControlRecord);

impl RawControlRecord {
    /// Parse bounded raw control-FD bytes into a typed [`RawControlRecord`],
    /// rejecting duplicate JSON object keys at any depth before deserialization.
    pub fn parse_unique_json(raw: &[u8]) -> AdapterResult<Self> {
        if raw.is_empty() || raw.len() > MAX_CONTROL_RECORD_BYTES {
            return Err(AdapterError::malformed(
                "Missing or oversized verifier result",
            ));
        }
        // `serde_json::Value` keeps only the last of duplicate object keys, so a record
        // could carry `{"a":"fail","a":"pass"}` and present only the passing row to every
        // check below. Parse with a visitor that rejects a repeated key at any depth.
        let parsed: Value = serde_json::from_slice::<UniqueKeyValue>(raw)
            .map_err(|err| AdapterError::malformed(format!("Invalid verifier JSON: {err}")))?
            .0;
        if !parsed.is_object() {
            return Err(AdapterError::malformed(
                "Verifier result does not match the request or exit status",
            ));
        }
        serde_json::from_value::<WireControlRecord>(parsed)
            .map(Self)
            .map_err(|err| {
                AdapterError::malformed(format!("Invalid verifier control record: {err}"))
            })
    }

    /// Consume this unvalidated control record and validate it against `request` and `exit_code`.
    ///
    /// Because `into_evidence` takes `self` by value, [`RawControlRecord`] is neither
    /// `Copy` nor `Clone`, and it does not implement `Deserialize`, callers can neither
    /// bypass [`RawControlRecord::parse_unique_json`] nor reuse a parsed record:
    ///
    /// ```compile_fail
    /// use order_up_adapters::verifier::RawControlRecord;
    /// // Compile error: `RawControlRecord` cannot be deserialized directly.
    /// let _bypass: RawControlRecord = serde_json::from_str("{}").unwrap();
    /// ```
    ///
    /// ```compile_fail
    /// use order_up_adapters::verifier::{RawControlRecord, VerifierPhase, VerifierRequest};
    /// let raw = br#"{"head":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","phase":"verification","passed":true}"#;
    /// let record = RawControlRecord::parse_unique_json(raw).unwrap();
    /// let req = VerifierRequest {
    ///     head: "a".repeat(40),
    ///     phase: VerifierPhase::Verification,
    ///     target_id: None,
    ///     expected_stages: vec![],
    ///     part: None,
    ///     browser: None,
    ///     attempt: Some(1),
    ///     round: None,
    ///     generation: None,
    ///     result_format: None,
    ///     payload: serde_json::Map::new(),
    /// };
    /// let mut log = tempfile::tempfile().unwrap();
    /// let _first = record.into_evidence(&mut log, 0, 0, &req, 0).unwrap();
    /// // Compile error: `record` was already consumed above.
    /// let _second = record.into_evidence(&mut log, 0, 0, &req, 0);
    /// ```
    pub fn into_evidence(
        self,
        log_file: &mut File,
        log_start: u64,
        log_end: u64,
        request: &VerifierRequest,
        exit_code: i32,
    ) -> AdapterResult<VerificationEvidence> {
        self.0
            .into_evidence(log_file, log_start, log_end, request, exit_code)
    }

    pub(crate) fn into_evidence_without_log(
        self,
        request: &VerifierRequest,
        exit_code: i32,
    ) -> AdapterResult<VerificationEvidence> {
        let mut empty = std::io::Cursor::new(&[][..]);
        self.0.into_evidence(&mut empty, 0, 0, request, exit_code)
    }
}

impl WireControlRecord {
    fn into_evidence<R: Read + Seek>(
        self,
        log_file: &mut R,
        log_start: u64,
        log_end: u64,
        request: &VerifierRequest,
        exit_code: i32,
    ) -> AdapterResult<VerificationEvidence> {
        if self.head != request.head
            || self.phase != request.phase
            || self.passed != (exit_code == 0)
            || (exit_code != 0 && exit_code != STAGE_FAILED_EXIT_CODE)
        {
            return Err(AdapterError::malformed(
                "Verifier result does not match the request or exit status",
            ));
        }

        let requested_acceptance_tests = parse_requested_acceptance_tests(request)?;

        if exit_code == 0 {
            if self.failed_stage.is_some() {
                return Err(AdapterError::malformed(
                    "Unexpected stage in verifier result",
                ));
            }
        } else {
            let Some(ref stage) = self.failed_stage else {
                return Err(AdapterError::malformed(
                    "Unexpected stage in verifier result",
                ));
            };
            let stage_unset = request.payload.get("stage").is_none_or(Value::is_null);
            let only_unset = request.payload.get("only").is_none_or(Value::is_null);
            let allowed_dead_dep_stage = stage == DEAD_DEPENDENCY_ITEMS_STAGE_NAME
                && stage_unset
                && ((request.phase == VerifierPhase::Verification
                    && request.part.is_none_or(|p| p == 0))
                    || (request.phase == VerifierPhase::Scheduled
                        && only_unset
                        && request.part.is_none()));
            let allowed_acceptance_tests_stage = stage == ACCEPTANCE_TESTS_STAGE_NAME
                && stage_unset
                && request.phase == VerifierPhase::Verification
                && request.part.is_none()
                && !requested_acceptance_tests.is_empty();
            if !request.expected_stages.contains(stage)
                && !allowed_dead_dep_stage
                && !allowed_acceptance_tests_stage
            {
                return Err(AdapterError::malformed(
                    "Unexpected stage in verifier result",
                ));
            }
        }

        let tail = if exit_code != 0 {
            read_diagnostic_tail_from(
                log_file,
                log_start,
                log_end,
                self.output_start,
                self.output_end,
            )?
        } else {
            String::new()
        };

        let (part, peak_bytes) = if let Some(req_part) = request.part {
            let got_part = self.part.ok_or_else(|| {
                AdapterError::malformed("Verifier result belongs to a different part")
            })?;
            if got_part != req_part {
                return Err(AdapterError::malformed(
                    "Verifier result belongs to a different part",
                ));
            }
            let peak = if exit_code == 0 {
                let p = self.peak_bytes.filter(|&v| v > 0).ok_or_else(|| {
                    AdapterError::malformed("Verifier part has no memory measurement")
                })?;
                Some(p)
            } else {
                None
            };
            (Some(got_part), peak)
        } else if self.part.is_some() {
            return Err(AdapterError::malformed(
                "A partial verifier result cannot pass the complete gate",
            ));
        } else {
            (None, None)
        };

        let staging_observed_at = match self.staging {
            Some(obs) => Some(obs.validate(request, exit_code)?),
            None => None,
        };

        let (browser_error, browser, browser_checkout) = ValidatedBrowserEvidence::validate(
            self.browser_error,
            self.browser,
            self.browser_checkout,
            request,
            self.failed_stage.as_deref(),
            exit_code,
        )?
        .into_parts();

        let skipped_stages = validate_bounded_strings(
            self.skipped_stages,
            32,
            64,
            "Invalid skipped_stages in verifier result",
        )?;

        let phase_durations_ms = match self.phase_durations_ms {
            None => BTreeMap::new(),
            Some(map) if map.len() <= 64 => {
                for k in map.keys() {
                    if k.is_empty() || k.len() > 128 {
                        return Err(AdapterError::malformed(
                            "Invalid phase_durations_ms key in verifier result",
                        ));
                    }
                }
                map
            }
            Some(_) => {
                return Err(AdapterError::malformed(
                    "Invalid phase_durations_ms in verifier result",
                ));
            }
        };

        let skipped_phases = validate_bounded_strings(
            self.skipped_phases,
            64,
            128,
            "Invalid skipped_phases in verifier result",
        )?;

        let regression_proof = match self.regression_proof {
            Some(rp) => Some(rp.validate(request, exit_code)?),
            None if request.phase == VerifierPhase::RegressionProof && exit_code == 0 => {
                return Err(AdapterError::malformed(
                    "Missing regression_proof in verifier result",
                ));
            }
            None => None,
        };

        let bootstrap_verify = match self.bootstrap_verify {
            Some(bv) => Some(bv.validate(request, exit_code)?),
            None if request.phase == VerifierPhase::BootstrapVerify && exit_code == 0 => {
                return Err(AdapterError::malformed(
                    "Missing bootstrap_verify in verifier result",
                ));
            }
            None => None,
        };

        let acceptance_tests: BTreeMap<String, String> = match self.acceptance_tests {
            None => {
                if exit_code == 0 && !requested_acceptance_tests.is_empty() {
                    return Err(AdapterError::malformed(
                        "Missing acceptance_tests in verifier result",
                    ));
                }
                BTreeMap::new()
            }
            Some(map) if map.len() <= MAX_ACCEPTANCE_TESTS => {
                let stage_unset = request.payload.get("stage").is_none_or(Value::is_null);
                let allowed_on_exit = exit_code == 0
                    || self.failed_stage.as_deref() == Some(ACCEPTANCE_TESTS_STAGE_NAME);
                if request.phase != VerifierPhase::Verification
                    || request.part.is_some()
                    || !stage_unset
                    || !allowed_on_exit
                    || requested_acceptance_tests.is_empty()
                {
                    return Err(AdapterError::malformed(
                        "Unexpected acceptance_tests in verifier result",
                    ));
                }
                let requested_set: BTreeSet<&str> = requested_acceptance_tests
                    .iter()
                    .map(String::as_str)
                    .collect();
                let mut out = BTreeMap::new();
                for (k, outcome) in map {
                    if !is_valid_acceptance_test_name(&k) || !requested_set.contains(k.as_str()) {
                        return Err(AdapterError::malformed(
                            "Invalid acceptance_tests in verifier result",
                        ));
                    }
                    if exit_code == 0 && outcome != AcceptanceTestOutcome::Pass {
                        return Err(AdapterError::malformed(
                            "Invalid acceptance_tests in verifier result",
                        ));
                    }
                    out.insert(k, outcome.as_str().to_owned());
                }
                if exit_code == 0
                    && !requested_acceptance_tests
                        .iter()
                        .all(|name| out.get(name).map(String::as_str) == Some("pass"))
                {
                    return Err(AdapterError::malformed(
                        "Incomplete acceptance_tests in verifier result",
                    ));
                }
                out
            }
            Some(_) => {
                return Err(AdapterError::malformed(
                    "Invalid acceptance_tests in verifier result",
                ));
            }
        };

        let artifact_sha256 = match self.artifact_sha256 {
            None => None,
            Some(s)
                if s.len() == 64
                    && s.bytes()
                        .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase()) =>
            {
                Some(s)
            }
            Some(_) => {
                return Err(AdapterError::malformed(
                    "Invalid artifact_sha256 in verifier result",
                ));
            }
        };

        let timings_ms = match self.timings_ms {
            None => BTreeMap::new(),
            Some(map) if map.len() <= 32 => {
                for k in map.keys() {
                    if k.is_empty()
                        || k.len() > 64
                        || !k
                            .bytes()
                            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
                    {
                        return Err(AdapterError::malformed(
                            "Invalid timings_ms key in verifier result",
                        ));
                    }
                }
                map
            }
            Some(_) => {
                return Err(AdapterError::malformed(
                    "Invalid timings_ms in verifier result",
                ));
            }
        };

        Ok(VerificationEvidence {
            head: request.head.clone(),
            phase: request.phase,
            passed: exit_code == 0,
            failed_stage: self.failed_stage,
            tail,
            part,
            peak_bytes,
            staging_observed_at,
            browser_error,
            browser,
            browser_checkout,
            skipped_stages,
            phase_durations_ms,
            skipped_phases,
            regression_proof,
            bootstrap_verify,
            acceptance_tests,
            artifact_sha256,
            timings_ms,
        })
    }
}

fn validate_bounded_strings(
    items: Option<Vec<String>>,
    max_items: usize,
    max_len: usize,
    err_msg: &'static str,
) -> AdapterResult<Vec<String>> {
    match items {
        None => Ok(Vec::new()),
        Some(vec) if vec.len() <= max_items => {
            if vec.iter().any(|s| s.is_empty() || s.len() > max_len) {
                return Err(AdapterError::malformed(err_msg));
            }
            Ok(vec)
        }
        Some(_) => Err(AdapterError::malformed(err_msg)),
    }
}

fn parse_requested_acceptance_tests(request: &VerifierRequest) -> AdapterResult<Vec<String>> {
    match request.payload.get("acceptance_tests") {
        None | Some(Value::Null) => Ok(Vec::new()),
        Some(Value::Array(arr)) if arr.len() <= MAX_ACCEPTANCE_TESTS => {
            let mut seen = BTreeSet::new();
            let mut out = Vec::with_capacity(arr.len());
            for item in arr {
                let s = item
                    .as_str()
                    .filter(|s| is_valid_acceptance_test_name(s))
                    .ok_or_else(|| {
                        AdapterError::malformed("Invalid acceptance_tests in verifier request")
                    })?;
                if !seen.insert(s) {
                    return Err(AdapterError::malformed(
                        "Duplicate acceptance_tests in verifier request",
                    ));
                }
                out.push(s.to_owned());
            }
            Ok(out)
        }
        _ => Err(AdapterError::malformed(
            "Invalid acceptance_tests in verifier request",
        )),
    }
}

/// Validate a bounded verifier control record against the request and exit code
/// (`verification_result.py::read`).
pub fn parse_control_record(
    raw: &[u8],
    log_file: &mut File,
    log_start: u64,
    log_end: u64,
    request: &VerifierRequest,
    exit_code: i32,
) -> AdapterResult<VerificationEvidence> {
    RawControlRecord::parse_unique_json(raw)?
        .into_evidence(log_file, log_start, log_end, request, exit_code)
}

pub(crate) fn parse_control_record_without_log(
    raw: &[u8],
    request: &VerifierRequest,
    exit_code: i32,
) -> AdapterResult<VerificationEvidence> {
    RawControlRecord::parse_unique_json(raw)?.into_evidence_without_log(request, exit_code)
}

/// Async trait abstracting privileged `order-up-expo` execution.
#[async_trait]
pub trait Verifier: Send + Sync {
    /// Reconcile owner receipts after a restart or a failed cleanup.
    async fn reconcile(&self) -> AdapterResult<()> {
        Ok(())
    }

    /// Can this verifier check an unpublished Git bundle by exact commit?
    fn supports_git_candidates(&self) -> bool {
        true
    }

    async fn probe(&self, probe_name: &str) -> AdapterResult<Option<Value>>;

    async fn run(
        &self,
        request: &VerifierRequest,
        log_path: &Path,
        limits: VerifierLimits,
        cancel: CancellationToken,
    ) -> AdapterResult<VerificationOutcome>;
}

/// Production verifier runner invoking `/run/wrappers/bin/sudo -k -n -u order-up-expo <verifier>`
/// (or a custom argv in tests).
#[derive(Debug, Clone)]
pub struct KitchenCheckRunner {
    command: VerifierCommand,
}

impl KitchenCheckRunner {
    /// Uses the system verifier link, resolved again for each probe and run.
    /// Construction still fails when the link does not resolve now.
    pub fn from_system_default() -> AdapterResult<Self> {
        Self::from_system_link(SystemLinkCommand::system_default())
    }

    fn from_system_link(command: SystemLinkCommand) -> AdapterResult<Self> {
        command.resolve()?;
        Ok(Self {
            command: VerifierCommand::SystemLink(command),
        })
    }

    pub fn with_argv(argv: Vec<String>) -> AdapterResult<Self> {
        if argv.is_empty() {
            return Err(AdapterError::refused(None, "Verifier argv cannot be empty"));
        }
        Ok(Self {
            command: VerifierCommand::Explicit(argv),
        })
    }

    /// The argv the next probe or run would use.
    pub fn argv(&self) -> AdapterResult<Vec<String>> {
        self.command.argv()
    }
}

#[async_trait]
impl Verifier for KitchenCheckRunner {
    async fn probe(&self, probe_name: &str) -> AdapterResult<Option<Value>> {
        let argv = self.argv()?;
        let mut cmd = Command::new(&argv[0]);
        cmd.args(&argv[1..])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true)
            .process_group(0);

        let mut child = cmd.spawn()?;
        let pid = child.id();
        if let Some(mut stdin) = child.stdin.take() {
            let payload = serde_json::to_vec(&json!({ "probe": probe_name }))
                .map_err(|err| AdapterError::malformed(format!("probe encode failed: {err}")))?;
            let _ = stdin.write_all(&payload).await;
            let _ = stdin.shutdown().await;
        }

        let output =
            match tokio::time::timeout(Duration::from_secs(10), child.wait_with_output()).await {
                Ok(Ok(out)) => out,
                Ok(Err(err)) => return Err(AdapterError::Io(err)),
                Err(_) => {
                    crate::command::kill_process_group(pid);
                    return Err(AdapterError::Timeout {
                        operation: format!("verifier probe `{probe_name}`"),
                        timeout: Duration::from_secs(10),
                    });
                }
            };

        if !output.status.success() {
            return Ok(None);
        }
        let parsed: Value = serde_json::from_slice(&output.stdout)
            .map_err(|err| AdapterError::malformed(format!("invalid probe JSON: {err}")))?;
        Ok(Some(parsed))
    }

    async fn run(
        &self,
        request: &VerifierRequest,
        log_path: &Path,
        limits: VerifierLimits,
        cancel: CancellationToken,
    ) -> AdapterResult<VerificationOutcome> {
        let argv = self.argv()?;
        if let Some(parent) = log_path.parent() {
            tokio::fs::create_dir_all(parent).await?;
        }
        let mut log_file = OpenOptions::new()
            .create(true)
            .read(true)
            .append(true)
            .open(log_path)?;
        let log_start = log_file.seek(SeekFrom::End(0))?;

        let mut control_file = if limits.structured_control {
            Some(tempfile::tempfile()?)
        } else {
            None
        };

        let request_bytes = if limits.structured_control {
            if request.result_format == Some(1) && !request.payload.contains_key("result_format") {
                serde_json::to_vec(request)
            } else {
                let mut framed = request.clone();
                framed.result_format = Some(1);
                framed.payload.remove("result_format");
                serde_json::to_vec(&framed)
            }
        } else {
            serde_json::to_vec(request)
        }
        .map_err(|err| AdapterError::malformed(format!("encode verifier request: {err}")))?;

        let stdout_stdio = match control_file.as_ref() {
            Some(ctrl) => Stdio::from(ctrl.try_clone()?),
            None => Stdio::from(log_file.try_clone()?),
        };
        let stderr_stdio = Stdio::from(log_file.try_clone()?);

        let invocation = resolve_verifier_run_invocation(&argv, limits.timeout).await;
        let mut cmd = Command::new(&invocation.argv[0]);
        cmd.args(&invocation.argv[1..])
            .stdin(Stdio::piped())
            .stdout(stdout_stdio)
            .stderr(stderr_stdio)
            .kill_on_drop(true)
            .process_group(0);

        let deadline = Instant::now() + limits.timeout;
        let mut child = cmd.spawn()?;
        let pid = child.id();

        if let Some(mut stdin) = child.stdin.take() {
            enum StdinOutcome {
                Done(std::io::Result<()>),
                Cancelled,
                TimedOut,
            }
            let stdin_outcome = tokio::select! {
                biased;
                _ = cancel.cancelled() => StdinOutcome::Cancelled,
                _ = tokio::time::sleep_until(tokio::time::Instant::from_std(deadline)) => StdinOutcome::TimedOut,
                res = async {
                    stdin.write_all(&request_bytes).await?;
                    stdin.shutdown().await
                } => StdinOutcome::Done(res),
            };
            drop(stdin);
            match stdin_outcome {
                StdinOutcome::Done(Ok(())) => {}
                StdinOutcome::Done(Err(err)) if err.kind() == std::io::ErrorKind::BrokenPipe => {}
                StdinOutcome::Done(Err(err)) => {
                    return Err(terminate_or_teardown_err(
                        &mut child,
                        pid,
                        invocation.transient.as_ref(),
                        &argv[0],
                        "failed while writing stdin",
                        AdapterError::Io(err),
                    )
                    .await);
                }
                StdinOutcome::Cancelled => {
                    return Err(terminate_or_teardown_err(
                        &mut child,
                        pid,
                        invocation.transient.as_ref(),
                        &argv[0],
                        "was cancelled during stdin delivery",
                        AdapterError::Cancelled {
                            operation: "verification".into(),
                        },
                    )
                    .await);
                }
                StdinOutcome::TimedOut => {
                    return Err(terminate_or_teardown_err(
                        &mut child,
                        pid,
                        invocation.transient.as_ref(),
                        &argv[0],
                        "timed out during stdin delivery",
                        AdapterError::Timeout {
                            operation: "verification".into(),
                            timeout: limits.timeout,
                        },
                    )
                    .await);
                }
            }
        }

        let status = loop {
            let waited = match tokio::select! {
                biased;
                result = child.wait() => result.map(Some),
                _ = cancel.cancelled() => Ok(None),
                _ = tokio::time::sleep(limits.poll_interval.min(deadline.saturating_duration_since(Instant::now()))) => Ok(None),
            } {
                Ok(w) => w,
                Err(err) => {
                    return Err(terminate_or_teardown_err(
                        &mut child,
                        pid,
                        invocation.transient.as_ref(),
                        &argv[0],
                        "failed while waiting for process exit",
                        AdapterError::Io(err),
                    )
                    .await);
                }
            };
            if let Some(exit) = waited {
                if let Some(ref transient) = invocation.transient {
                    if !ensure_transient_unit_cleaned_up(transient, &exit).await {
                        return Err(AdapterError::CommandFailed {
                            program: argv[0].clone(),
                            code: exit.code(),
                            stderr_tail: format!(
                                "Transient verifier unit `{}` could not be confirmed stopped and drained.",
                                transient.unit
                            ),
                        });
                    }
                }
                let log_now = log_file.seek(SeekFrom::End(0))?;
                if log_now.saturating_sub(log_start) > limits.max_log_bytes {
                    return Err(AdapterError::refused(
                        None,
                        format!(
                            "Verification exceeded its {} MiB log limit",
                            limits.max_log_bytes / (1024 * 1024)
                        ),
                    ));
                }
                break exit;
            }

            let log_now = match log_file.seek(SeekFrom::End(0)) {
                Ok(pos) => pos,
                Err(err) => {
                    return Err(terminate_or_teardown_err(
                        &mut child,
                        pid,
                        invocation.transient.as_ref(),
                        &argv[0],
                        "failed while checking log size",
                        AdapterError::Io(err),
                    )
                    .await);
                }
            };
            if log_now.saturating_sub(log_start) > limits.max_log_bytes {
                return Err(terminate_or_teardown_err(
                    &mut child,
                    pid,
                    invocation.transient.as_ref(),
                    &argv[0],
                    "exceeded its log limit",
                    AdapterError::refused(
                        None,
                        format!(
                            "Verification exceeded its {} MiB log limit",
                            limits.max_log_bytes / (1024 * 1024)
                        ),
                    ),
                )
                .await);
            }

            if cancel.is_cancelled() {
                return Err(terminate_or_teardown_err(
                    &mut child,
                    pid,
                    invocation.transient.as_ref(),
                    &argv[0],
                    "was cancelled",
                    AdapterError::Cancelled {
                        operation: "verification".into(),
                    },
                )
                .await);
            }

            if Instant::now() >= deadline {
                return Err(terminate_or_teardown_err(
                    &mut child,
                    pid,
                    invocation.transient.as_ref(),
                    &argv[0],
                    "timed out",
                    AdapterError::Timeout {
                        operation: "verification".into(),
                        timeout: limits.timeout,
                    },
                )
                .await);
            }
        };

        let log_end = log_file.seek(SeekFrom::End(0))?;
        let exit_code = status.code().unwrap_or(-1);

        if let Some(ref mut ctrl) = control_file {
            if exit_code == 0 || exit_code == STAGE_FAILED_EXIT_CODE {
                ctrl.seek(SeekFrom::Start(0))?;
                let mut raw = Vec::new();
                ctrl.take((MAX_CONTROL_RECORD_BYTES + 1) as u64)
                    .read_to_end(&mut raw)?;
                let evidence = parse_control_record(
                    &raw,
                    &mut log_file,
                    log_start,
                    log_end,
                    request,
                    exit_code,
                )?;
                return if evidence.passed {
                    Ok(VerificationOutcome::Passed(Some(evidence)))
                } else {
                    Ok(VerificationOutcome::StageFailed(evidence))
                };
            }
        }

        if exit_code == 0 {
            Ok(VerificationOutcome::Passed(None))
        } else {
            Err(AdapterError::CommandFailed {
                program: argv[0].clone(),
                code: status.code(),
                stderr_tail: "Verification failed. The latest output is in this task's run log."
                    .to_string(),
            })
        }
    }
}

/// Polling settings for [`RemoteCiVerifier`].
#[derive(Debug, Clone)]
pub struct RemoteCiVerifierConfig {
    /// Initial interval between GitHub check polls before `backoff_after` elapses.
    pub poll_interval: Duration,
    /// Slower poll interval used once elapsed verification wait reaches `backoff_after`.
    /// If lower than `poll_interval`, `poll_interval` is preserved.
    pub backoff_poll_interval: Duration,
    /// Elapsed wait duration after which polling backs off from `poll_interval`
    /// to `backoff_poll_interval`.
    pub backoff_after: Duration,
    /// How long to wait for GitHub Actions / check suites to register after a push
    /// before treating an empty check list as final.
    pub initial_grace_period: Duration,
    /// If `true`, fail verification when no GitHub checks ever register after
    /// `initial_grace_period`. If `false` (default), repos without CI checks pass
    /// with an explicit note.
    pub require_checks: bool,
    /// Controller-wide GitHub Actions checks that must succeed on the exact candidate
    /// revision (one legacy name, or checks per repository). A request payload's
    /// `required_actions_checks` (the enrolled target's own policy) takes precedence.
    pub required_actions_check: Option<ActionsCheckGate>,
    /// Return `StageFailed` as soon as any check concludes with failure rather than
    /// waiting for all sibling checks to finish.
    pub fail_fast: bool,
}

impl RemoteCiVerifierConfig {
    /// Compute the active poll interval for a verification wait that has been
    /// running for `elapsed`.
    pub fn effective_poll_interval(&self, elapsed: Duration) -> Duration {
        let initial = self.poll_interval.max(Duration::from_millis(10));
        if elapsed >= self.backoff_after {
            self.backoff_poll_interval.max(initial)
        } else {
            initial
        }
    }
}

impl Default for RemoteCiVerifierConfig {
    fn default() -> Self {
        Self {
            poll_interval: Duration::from_secs(3),
            backoff_poll_interval: Duration::from_secs(10),
            backoff_after: Duration::from_secs(60),
            initial_grace_period: Duration::from_secs(10),
            require_checks: false,
            required_actions_check: None,
            fail_fast: true,
        }
    }
}

/// Rootless / cloud-runtime verifier for hosted Paseo daemons (`runtime = "remote"`).
///
/// Avoids host-specific `sudo -u order-up-expo` calls. When constructed with a
/// [`GitHub`] client via [`RemoteCiVerifier::with_github`], polls GitHub check runs
/// and commit statuses for the candidate commit SHA and returns real
/// [`VerificationOutcome::Passed`] or [`VerificationOutcome::StageFailed`] evidence
/// (feeding OrderUp's Test Health and automated CI-fix loops).
#[derive(Clone, Default)]
pub struct RemoteCiVerifier {
    github: Option<Arc<dyn GitHub>>,
    config: RemoteCiVerifierConfig,
}

impl std::fmt::Debug for RemoteCiVerifier {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RemoteCiVerifier")
            .field("has_github", &self.github.is_some())
            .field("config", &self.config)
            .finish()
    }
}

impl RemoteCiVerifier {
    /// Construct a no-op remote verifier (for unit tests without a GitHub backend).
    pub fn noop() -> Self {
        Self::default()
    }

    /// Construct a remote CI verifier backed by GitHub check runs & commit statuses.
    pub fn with_github(github: Arc<dyn GitHub>, config: RemoteCiVerifierConfig) -> Self {
        Self {
            github: Some(github),
            config,
        }
    }

    fn append_log(log_path: &Path, line: &str) {
        if let Some(parent) = log_path.parent() {
            let _ = std::fs::create_dir_all(parent);
        }
        if let Ok(mut file) = OpenOptions::new().create(true).append(true).open(log_path) {
            let _ = writeln!(file, "{line}");
        }
    }

    fn evidence_passed(request: &VerifierRequest, tail: String) -> VerificationOutcome {
        VerificationOutcome::Passed(Some(VerificationEvidence {
            head: request.head.clone(),
            phase: request.phase,
            passed: true,
            failed_stage: None,
            tail,
            part: None,
            peak_bytes: None,
            staging_observed_at: None,
            browser_error: None,
            browser: None,
            browser_checkout: None,
            skipped_stages: Vec::new(),
            phase_durations_ms: BTreeMap::new(),
            skipped_phases: Vec::new(),
            regression_proof: None,
            bootstrap_verify: None,
            acceptance_tests: BTreeMap::new(),
            artifact_sha256: None,
            timings_ms: BTreeMap::new(),
        }))
    }

    fn evidence_failed(
        request: &VerifierRequest,
        failed_stage: String,
        tail: String,
    ) -> VerificationOutcome {
        VerificationOutcome::StageFailed(VerificationEvidence {
            head: request.head.clone(),
            phase: request.phase,
            passed: false,
            failed_stage: Some(failed_stage),
            tail,
            part: None,
            peak_bytes: None,
            staging_observed_at: None,
            browser_error: None,
            browser: None,
            browser_checkout: None,
            skipped_stages: Vec::new(),
            phase_durations_ms: BTreeMap::new(),
            skipped_phases: Vec::new(),
            regression_proof: None,
            bootstrap_verify: None,
            acceptance_tests: BTreeMap::new(),
            artifact_sha256: None,
            timings_ms: BTreeMap::new(),
        })
    }

    fn format_failure_tail(repo: &str, head: &str, report: &CommitChecksReport) -> String {
        let mut lines = vec![format!(
            "Remote GitHub CI failed for {repo}@{} ({} failed, {} passed, {} pending):",
            &head[..head.len().min(12)],
            report.failed.len(),
            report.passed.len(),
            report.pending.len(),
        )];
        for f in &report.failed {
            let mut entry = format!("- {} ({})", f.name, f.conclusion);
            if let Some(ref url) = f.details_url {
                entry.push_str(&format!(" {url}"));
            }
            lines.push(entry);
            if let Some(ref summary) = f.summary {
                lines.push(format!("  {summary}"));
            }
        }
        strip_ansi_and_bound_tail(lines.join("\n").as_bytes())
    }
}

#[async_trait]
impl Verifier for RemoteCiVerifier {
    // The branch queue never publishes its candidate before verification.
    // An empty set of forge checks cannot establish that a bundle passed.
    fn supports_git_candidates(&self) -> bool {
        false
    }

    async fn probe(&self, _probe_name: &str) -> AdapterResult<Option<Value>> {
        Ok(Some(json!({ "protocol": 2, "stages": true })))
    }

    async fn run(
        &self,
        request: &VerifierRequest,
        log_path: &Path,
        limits: VerifierLimits,
        cancel: CancellationToken,
    ) -> AdapterResult<VerificationOutcome> {
        // Quick phase passes immediately in remote mode so repository CI is polled once
        // during the primary verification phase.
        if request.phase == VerifierPhase::Quick {
            let note = "Remote runtime: quick phase delegated to full repository CI verification."
                .to_owned();
            Self::append_log(log_path, &note);
            return Ok(Self::evidence_passed(request, note));
        }

        let Some(ref github) = self.github else {
            let note = "Remote runtime: verification delegated to repository CI / remote Sandbox."
                .to_owned();
            Self::append_log(log_path, &note);
            return Ok(Self::evidence_passed(request, note));
        };

        let Some(repository) = request
            .payload
            .get("repository")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
        else {
            return Err(AdapterError::refused(
                None,
                "RemoteCiVerifier requires `repository` in verifier request payload",
            ));
        };

        let required_checks: Option<RequiredActionsChecks> =
            match request.payload.get("required_actions_checks") {
                Some(raw) => Some(serde_json::from_value(raw.clone()).map_err(|e| {
                    AdapterError::refused(
                        None,
                        format!("invalid required_actions_checks in verifier request payload: {e}"),
                    )
                })?),
                None => self
                    .config
                    .required_actions_check
                    .as_ref()
                    .and_then(|gate| gate.for_repository(repository)),
            };

        let started = Instant::now();
        let mut last_status_line = String::new();

        loop {
            let elapsed = started.elapsed();
            if cancel.is_cancelled() {
                return Err(AdapterError::Cancelled {
                    operation: format!("remote CI verification ({repository}@{})", request.head),
                });
            }
            if elapsed >= limits.timeout {
                return Err(AdapterError::Timeout {
                    operation: format!("remote CI verification ({repository}@{})", request.head),
                    timeout: limits.timeout,
                });
            }

            let report = match github.commit_checks(repository, &request.head).await {
                Ok(r) => r,
                Err(err) if err.is_retryable() => {
                    Self::append_log(
                        log_path,
                        &format!("Transient GitHub CI poll error (retrying): {err}"),
                    );
                    let elapsed = started.elapsed();
                    let remaining = limits.timeout.saturating_sub(elapsed);
                    if remaining.is_zero() {
                        return Err(AdapterError::Timeout {
                            operation: format!(
                                "remote CI verification ({repository}@{})",
                                request.head
                            ),
                            timeout: limits.timeout,
                        });
                    }
                    let poll_interval = self.config.effective_poll_interval(elapsed);
                    let backoff = match err {
                        AdapterError::Unavailable {
                            retry_after: Some(ra),
                            ..
                        } => ra.max(poll_interval),
                        _ => poll_interval,
                    }
                    .min(remaining);
                    tokio::select! {
                        _ = cancel.cancelled() => {
                            return Err(AdapterError::Cancelled {
                                operation: format!("remote CI verification ({repository}@{})", request.head),
                            });
                        }
                        _ = tokio::time::sleep(backoff) => continue,
                    }
                }
                Err(err) => return Err(err),
            };

            let status_line = format!(
                "CI status for {repository}@{}: {} passed, {} pending, {} failed",
                &request.head[..request.head.len().min(12)],
                report.passed.len(),
                report.pending.len(),
                report.failed.len(),
            );
            if status_line != last_status_line {
                Self::append_log(log_path, &status_line);
                last_status_line = status_line;
            }

            if !report.failed.is_empty() && (self.config.fail_fast || report.pending.is_empty()) {
                let stage = report.failed[0].name.clone();
                let tail = Self::format_failure_tail(repository, &request.head, &report);
                Self::append_log(log_path, &tail);
                return Ok(Self::evidence_failed(request, stage, tail));
            }

            let gate = required_checks
                .as_ref()
                .map(|checks| report.required_actions_gate(&request.head, checks));
            if let Some(gate) = gate.as_ref().filter(|gate| !gate.failed.is_empty()) {
                if self.config.fail_fast || report.pending.is_empty() {
                    let stage = gate.failed[0].0.clone();
                    let tail = format!(
                        "Required GitHub Actions checks were rejected for {repository}@{}: {}.",
                        request.head,
                        gate.describe_failed()
                    );
                    Self::append_log(log_path, &tail);
                    return Ok(Self::evidence_failed(request, stage, tail));
                }
            }

            if report.pending.is_empty() && report.failed.is_empty() {
                if let Some(gate) = gate {
                    if gate.is_satisfied() {
                        let checks = required_checks
                            .as_ref()
                            .map(|c| c.checks.join(", "))
                            .unwrap_or_default();
                        let tail = format!(
                            "Remote GitHub CI passed for {repository}@{}: required GitHub Actions checks {checks} succeeded on this exact revision ({} checks passed).",
                            request.head,
                            report.passed.len(),
                        );
                        Self::append_log(log_path, &tail);
                        return Ok(Self::evidence_passed(request, tail));
                    }
                    if started.elapsed() >= self.config.initial_grace_period {
                        let tail = format!(
                            "Required GitHub Actions checks did not run for {repository}@{}: {}.",
                            request.head,
                            gate.missing
                                .iter()
                                .chain(&gate.pending)
                                .map(|name| format!("{name:?}"))
                                .collect::<Vec<_>>()
                                .join(", ")
                        );
                        Self::append_log(log_path, &tail);
                        return Ok(Self::evidence_failed(request, "ci-missing".into(), tail));
                    }
                } else if !report.passed.is_empty() {
                    let tail = format!(
                        "Remote GitHub CI passed for {repository}@{} ({} checks: {}).",
                        &request.head[..request.head.len().min(12)],
                        report.passed.len(),
                        report.passed.join(", "),
                    );
                    Self::append_log(log_path, &tail);
                    return Ok(Self::evidence_passed(request, tail));
                } else if started.elapsed() >= self.config.initial_grace_period {
                    if self.config.require_checks {
                        let tail = format!(
                            "No GitHub CI checks reported for {repository}@{} after {:?}.",
                            &request.head[..request.head.len().min(12)],
                            self.config.initial_grace_period,
                        );
                        Self::append_log(log_path, &tail);
                        return Ok(Self::evidence_failed(
                            request,
                            "ci-missing".to_owned(),
                            tail,
                        ));
                    }
                    let tail = format!(
                        "No GitHub CI checks configured for {repository}@{}; passing remote verification.",
                        &request.head[..request.head.len().min(12)],
                    );
                    Self::append_log(log_path, &tail);
                    return Ok(Self::evidence_passed(request, tail));
                }
            }

            let elapsed = started.elapsed();
            let remaining = limits.timeout.saturating_sub(elapsed);
            if remaining.is_zero() {
                return Err(AdapterError::Timeout {
                    operation: format!("remote CI verification ({repository}@{})", request.head),
                    timeout: limits.timeout,
                });
            }
            let sleep_for = self.config.effective_poll_interval(elapsed).min(remaining);
            tokio::select! {
                _ = cancel.cancelled() => {
                    return Err(AdapterError::Cancelled {
                        operation: format!("remote CI verification ({repository}@{})", request.head),
                    });
                }
                _ = tokio::time::sleep(sleep_for) => {}
            }
        }
    }
}

async fn is_transient_unit_inactive_or_unloaded(transient: &TransientVerifierUnit) -> bool {
    let args = [
        "--user",
        "show",
        transient.unit.as_str(),
        "-p",
        "LoadState",
        "-p",
        "ActiveState",
    ];
    let Ok(out) = run_bounded_output(&transient.systemctl_bin, &args, SYSTEMCTL_SHOW_TIMEOUT).await
    else {
        return false;
    };
    if !out.status.success() {
        return false;
    }
    let stdout = String::from_utf8_lossy(&out.stdout);
    let mut load_state: Option<&str> = None;
    let mut active_state: Option<&str> = None;
    for line in stdout.lines() {
        if let Some(val) = line.strip_prefix("LoadState=") {
            load_state = Some(val.trim());
        } else if let Some(val) = line.strip_prefix("ActiveState=") {
            active_state = Some(val.trim());
        }
    }
    matches!(load_state, Some("not-found")) || matches!(active_state, Some("inactive" | "failed"))
}

async fn stop_transient_verifier_unit(transient: &TransientVerifierUnit) -> bool {
    let stop_args = ["--user", "stop", transient.unit.as_str()];
    let (stop_ok, stop_err) = match run_bounded_output(
        &transient.systemctl_bin,
        &stop_args,
        SYSTEMCTL_STOP_TIMEOUT,
    )
    .await
    {
        Ok(out) if out.status.success() => (true, None),
        Ok(out) => (
            false,
            Some(format!(
                "exit {:?}: {}",
                out.status.code(),
                String::from_utf8_lossy(&out.stderr).trim()
            )),
        ),
        Err(err) => (false, Some(err)),
    };

    let (kill_ok, kill_err) = if stop_ok {
        (false, None)
    } else {
        // Escalate to SIGKILL for all processes in the transient unit's cgroup.
        let kill_args = [
            "--user",
            "kill",
            "--kill-who=all",
            "--signal=SIGKILL",
            transient.unit.as_str(),
        ];
        match run_bounded_output(&transient.systemctl_bin, &kill_args, SYSTEMCTL_KILL_TIMEOUT).await
        {
            Ok(out) if out.status.success() => (true, None),
            Ok(out) => (
                false,
                Some(format!(
                    "exit {:?}: {}",
                    out.status.code(),
                    String::from_utf8_lossy(&out.stderr).trim()
                )),
            ),
            Err(err) => (false, Some(err)),
        }
    };

    // Always invoke the privileged gate cleanup helper to drain any cross-UID
    // `order-up-expo` descendants that user `systemd` cannot signal directly.
    let cleanup_args = [
        "-k",
        "-n",
        transient.gate_cleanup_bin.as_str(),
        "--unit",
        transient.unit.as_str(),
    ];
    let (cleanup_ok, cleanup_err) =
        match run_bounded_output(&transient.sudo_bin, &cleanup_args, GATE_CLEANUP_TIMEOUT).await {
            Ok(out) if out.status.success() => (true, None),
            Ok(out) => (
                false,
                Some(format!(
                    "exit {:?}: {}",
                    out.status.code(),
                    String::from_utf8_lossy(&out.stderr).trim()
                )),
            ),
            Err(err) => (false, Some(err)),
        };

    let cgroup_drained = is_cgroup_drained(&transient.cgroup_dir);
    let unit_stopped =
        stop_ok || kill_ok || is_transient_unit_inactive_or_unloaded(transient).await;
    if cgroup_drained && unit_stopped {
        return true;
    }

    eprintln!(
        "warning: failed to drain transient verifier unit `{}` (cgroup_drained={}, unit_stopped={}, stop={}, kill={}, cleanup={})",
        transient.unit,
        cgroup_drained,
        unit_stopped,
        stop_err.as_deref().unwrap_or("ok"),
        if stop_ok {
            "skipped"
        } else {
            kill_err.as_deref().unwrap_or("ok")
        },
        if cleanup_ok {
            "ok"
        } else {
            cleanup_err.as_deref().unwrap_or("failed")
        },
    );
    false
}

/// Verify that a transient verifier unit is stopped and its cgroup drained after
/// the `systemd-run` launcher exits (protecting against an externally killed or
/// disconnected launcher leaving the service running in `app.slice`).
async fn ensure_transient_unit_cleaned_up(
    transient: &TransientVerifierUnit,
    exit: &std::process::ExitStatus,
) -> bool {
    let abnormal_launcher_exit = exit.code().is_none();
    if !abnormal_launcher_exit
        && is_cgroup_drained(&transient.cgroup_dir)
        && is_transient_unit_inactive_or_unloaded(transient).await
    {
        return true;
    }
    stop_transient_verifier_unit(transient).await
}

fn transient_teardown_error(
    program: &str,
    reason: &str,
    transient: Option<&TransientVerifierUnit>,
) -> AdapterError {
    let unit = transient
        .map(|t| t.unit.as_str())
        .unwrap_or("<unknown-transient-unit>");
    AdapterError::CommandFailed {
        program: program.to_string(),
        code: None,
        stderr_tail: format!(
            "Verification {reason} but failed to confirm teardown of transient verifier unit `{unit}`"
        ),
    }
}

async fn terminate_or_teardown_err(
    child: &mut tokio::process::Child,
    pid: Option<u32>,
    transient: Option<&TransientVerifierUnit>,
    program: &str,
    reason: &str,
    normal_err: AdapterError,
) -> AdapterError {
    if terminate_verifier(child, pid, transient).await {
        normal_err
    } else {
        transient_teardown_error(program, reason, transient)
    }
}

/// Terminate and reap the verifier subprocess, and if running in a transient
/// systemd unit, stop and drain its cgroup. Returns `true` when there is no
/// transient unit or teardown is confirmed stopped and drained, and `false`
/// when transient unit cleanup could not be confirmed.
async fn terminate_verifier(
    child: &mut tokio::process::Child,
    pid: Option<u32>,
    transient: Option<&TransientVerifierUnit>,
) -> bool {
    // 1. Terminate and reap the launcher/direct child process FIRST so `systemd-run`
    //    cannot finish submitting the transient unit after cleanup begins.
    if let Some(pid) = pid {
        if let Ok(pgid) = i32::try_from(pid) {
            // SAFETY: child runs in its own process group created via `process_group(0)`.
            unsafe {
                libc::kill(-pgid, libc::SIGTERM);
            }
        }
    }
    match tokio::time::timeout(Duration::from_secs(15), child.wait()).await {
        Ok(_) => {}
        Err(_) => {
            crate::command::kill_process_group(pid);
            let _ = child.kill().await;
            let _ = child.wait().await;
        }
    }

    // 2. Now that the launcher is reaped, stop the transient unit and drain
    //    any cross-UID `order-up-expo` descendants from its cgroup.
    match transient {
        Some(transient) => stop_transient_verifier_unit(transient).await,
        None => true,
    }
}

#[cfg(test)]
mod remote_ci_tests {
    use super::*;
    use crate::github::{
        BranchPrMatch, CheckRunSummary, CiFailureReason, CommitChecksReport, CreateDraftPrRequest,
        FailedCheckDetail, FlakyTestMatch, LandingPrInfo, OpenOrderUpPr, OwnerReviewSummary,
        PrLifecycleReceipt, PrMergeMethod, PullRequestView, RequiredCiReport,
    };
    use std::collections::VecDeque;
    use std::sync::Mutex;
    use time::OffsetDateTime;

    struct ScriptedGitHub {
        responses: Mutex<VecDeque<AdapterResult<CommitChecksReport>>>,
    }

    impl ScriptedGitHub {
        fn new(responses: Vec<AdapterResult<CommitChecksReport>>) -> Self {
            Self {
                responses: Mutex::new(responses.into()),
            }
        }
    }

    #[async_trait]
    impl GitHub for ScriptedGitHub {
        async fn view_pr(&self, _url: &str) -> AdapterResult<PullRequestView> {
            unimplemented!()
        }
        async fn fetch_pr_lifecycle(
            &self,
            _repository: &str,
            _number: u64,
            _observed_at: OffsetDateTime,
        ) -> AdapterResult<PrLifecycleReceipt> {
            unimplemented!()
        }
        async fn find_branch_pr(
            &self,
            _repository: &str,
            _base_ref: &str,
            _branch: &str,
            _head: &str,
        ) -> AdapterResult<Option<BranchPrMatch>> {
            unimplemented!()
        }
        async fn list_open_order_up_prs(
            &self,
            _repository: &str,
        ) -> AdapterResult<Vec<OpenOrderUpPr>> {
            unimplemented!()
        }
        async fn create_draft_pr(&self, _req: &CreateDraftPrRequest) -> AdapterResult<String> {
            unimplemented!()
        }
        async fn set_commit_status(
            &self,
            _repository: &str,
            _head: &str,
            _state: &str,
            _context: &str,
            _description: &str,
        ) -> AdapterResult<()> {
            unimplemented!()
        }
        async fn required_ci_checks(
            &self,
            _repository: &str,
            _number: u64,
            _head: &str,
        ) -> AdapterResult<RequiredCiReport> {
            unimplemented!()
        }
        async fn diagnose_ci_failure(
            &self,
            _repository: &str,
            _head: &str,
            _check: &CheckRunSummary,
        ) -> AdapterResult<Option<CiFailureReason>> {
            unimplemented!()
        }
        async fn owner_reviews(
            &self,
            _repository: &str,
            _number: u64,
            _head: &str,
            _owner: &str,
        ) -> AdapterResult<OwnerReviewSummary> {
            unimplemented!()
        }
        async fn investigate_flaky_rerun(
            &self,
            _repository: &str,
            _head: &str,
            _check: &CheckRunSummary,
        ) -> AdapterResult<Vec<FlakyTestMatch>> {
            unimplemented!()
        }
        async fn inspect_pr_for_landing(
            &self,
            _repository: &str,
            _number: u64,
        ) -> AdapterResult<LandingPrInfo> {
            unimplemented!()
        }
        async fn merge_pr(
            &self,
            _repository: &str,
            _number: u64,
            _expected_head_sha: &str,
            _method: PrMergeMethod,
            _commit_body: Option<&str>,
        ) -> AdapterResult<()> {
            unimplemented!()
        }
        async fn mark_pr_ready(
            &self,
            _repository: &str,
            _number: u64,
            _expected_head_sha: &str,
        ) -> AdapterResult<()> {
            unimplemented!()
        }
        async fn update_pr_body(
            &self,
            _repository: &str,
            _number: u64,
            _body: &str,
        ) -> AdapterResult<()> {
            unimplemented!()
        }
        async fn comment_pr(
            &self,
            _repository: &str,
            _number: u64,
            _body: &str,
        ) -> AdapterResult<()> {
            unimplemented!()
        }
        async fn commit_checks(
            &self,
            _repository: &str,
            _head: &str,
        ) -> AdapterResult<CommitChecksReport> {
            let mut guard = self.responses.lock().unwrap();
            if guard.len() > 1 {
                guard.pop_front().unwrap()
            } else {
                guard
                    .front()
                    .map(|r| match r {
                        Ok(v) => Ok(v.clone()),
                        Err(e) => Err(AdapterError::unavailable(e.to_string())),
                    })
                    .unwrap_or_else(|| Ok(CommitChecksReport::default()))
            }
        }
    }

    fn make_req(phase: VerifierPhase) -> VerifierRequest {
        let mut payload = serde_json::Map::new();
        payload.insert("repository".into(), json!("example/buzz"));
        VerifierRequest {
            head: "a".repeat(40),
            phase,
            target_id: Some("buzz".into()),
            expected_stages: vec!["ci".into()],
            part: None,
            browser: None,
            attempt: Some(1),
            round: None,
            generation: None,
            result_format: None,
            payload,
        }
    }

    async fn verify_named_check(
        reports: Vec<CommitChecksReport>,
        grace: Duration,
    ) -> VerificationOutcome {
        let verifier = RemoteCiVerifier::with_github(
            Arc::new(ScriptedGitHub::new(reports.into_iter().map(Ok).collect())),
            RemoteCiVerifierConfig {
                poll_interval: Duration::from_millis(10),
                initial_grace_period: grace,
                required_actions_check: Some("CI Result".into()),
                ..Default::default()
            },
        );
        let dir = tempfile::tempdir().unwrap();
        verifier
            .run(
                &make_req(VerifierPhase::Verification),
                &dir.path().join("verify.log"),
                VerifierLimits::default(),
                CancellationToken::new(),
            )
            .await
            .unwrap()
    }

    fn successful_run() -> serde_json::Value {
        json!({
            "id": 1, "name": "CI Result", "app": {"id": crate::github::ACTIONS_APP_ID},
            "head_sha": "a".repeat(40), "status": "completed", "conclusion": "success"
        })
    }

    #[tokio::test]
    async fn named_check_requires_latest_actions_success_on_candidate() {
        let legacy = json!({"statuses": [{"context":"CI Result", "state":"success"}]});
        let success = successful_run();
        let mut rerun = success.clone();
        rerun["id"] = json!(2);
        rerun["conclusion"] = json!("skipped");
        let mut cases = vec![json!([]), json!([success, rerun])];
        for (field, value) in [
            ("name", json!("lint")),
            ("name", json!("CI Result ")),
            ("app", json!({"id": 42})),
            ("head_sha", json!("b".repeat(40))),
            ("conclusion", json!("neutral")),
            ("conclusion", json!("skipped")),
        ] {
            let mut run = successful_run();
            run[field] = value;
            cases.push(json!([run]));
        }
        for runs in cases {
            let report =
                crate::github::parse_commit_checks(&json!({"check_runs": runs}), Some(&legacy));
            let out = verify_named_check(vec![report], Duration::ZERO).await;
            let VerificationOutcome::StageFailed(ev) = out else {
                panic!("expected named check failure for {runs}, got {out:?}");
            };
            // Absent Actions runs are missing; Actions runs that ran but did not
            // succeed on this exact revision are rejected under their own name.
            assert!(
                matches!(ev.failed_stage.as_deref(), Some("ci-missing" | "CI Result")),
                "unexpected stage {:?} for {runs}",
                ev.failed_stage
            );
            assert!(ev.tail.contains("CI Result"));
        }
    }

    fn actions_run(id: u64, name: &str, conclusion: Option<&str>) -> serde_json::Value {
        json!({
            "id": id, "name": name, "app": {"id": crate::github::ACTIONS_APP_ID},
            "head_sha": "a".repeat(40),
            "status": if conclusion.is_some() { "completed" } else { "in_progress" },
            "conclusion": conclusion,
        })
    }

    async fn verify_policy(
        repository: &str,
        gate: Option<ActionsCheckGate>,
        target_checks: Option<serde_json::Value>,
        runs: Vec<Vec<serde_json::Value>>,
    ) -> VerificationOutcome {
        let reports = runs
            .into_iter()
            .map(|runs| {
                Ok(crate::github::parse_commit_checks(
                    &json!({ "check_runs": runs }),
                    None,
                ))
            })
            .collect();
        let verifier = RemoteCiVerifier::with_github(
            Arc::new(ScriptedGitHub::new(reports)),
            RemoteCiVerifierConfig {
                poll_interval: Duration::from_millis(5),
                initial_grace_period: Duration::from_millis(40),
                required_actions_check: gate,
                ..Default::default()
            },
        );
        let mut req = make_req(VerifierPhase::Verification);
        req.payload.insert("repository".into(), json!(repository));
        if let Some(checks) = target_checks {
            req.payload.insert("required_actions_checks".into(), checks);
        }
        let dir = tempfile::tempdir().unwrap();
        verifier
            .run(
                &req,
                &dir.path().join("verify.log"),
                VerifierLimits {
                    timeout: Duration::from_secs(5),
                    ..VerifierLimits::default()
                },
                CancellationToken::new(),
            )
            .await
            .unwrap()
    }

    fn voltage_gate() -> ActionsCheckGate {
        serde_json::from_value(json!({
            "voltagecloud/buzz": ["CI Result"],
            "voltagecloud/backend": ["test"],
            "voltagecloud/auth-service": ["checks"],
            "voltagecloud/frontend-turbo": ["test", "build (admin)", "build (web)"],
        }))
        .unwrap()
    }

    fn failed_stage(out: &VerificationOutcome) -> Option<&str> {
        match out {
            VerificationOutcome::StageFailed(ev) => ev.failed_stage.as_deref(),
            _ => None,
        }
    }

    #[tokio::test]
    async fn frontend_turbo_requires_every_configured_check_on_the_exact_revision() {
        let repo = "voltagecloud/frontend-turbo";
        let all = vec![
            actions_run(1, "test", Some("success")),
            actions_run(2, "build (admin)", Some("success")),
            actions_run(3, "build (web)", Some("success")),
        ];
        // One build still running, then all three succeed.
        let mut running = all.clone();
        running[2] = actions_run(3, "build (web)", None);
        let out = verify_policy(repo, Some(voltage_gate()), None, vec![running, all.clone()]).await;
        assert!(
            matches!(&out, VerificationOutcome::Passed(Some(ev)) if ev.tail.contains("build (web)")),
            "{out:?}"
        );

        // A build that never registers keeps the gate closed until it is reported missing.
        let out = verify_policy(repo, Some(voltage_gate()), None, vec![all[..2].to_vec()]).await;
        assert_eq!(failed_stage(&out), Some("ci-missing"), "{out:?}");
        let VerificationOutcome::StageFailed(ev) = out else {
            unreachable!()
        };
        assert!(ev.tail.contains("build (web)"));

        // A failing matrix leg rejects even though the other two succeeded.
        let mut cancelled = all.clone();
        cancelled[1] = actions_run(2, "build (admin)", Some("cancelled"));
        let out = verify_policy(repo, Some(voltage_gate()), None, vec![cancelled]).await;
        assert_eq!(failed_stage(&out), Some("build (admin)"), "{out:?}");
    }

    #[tokio::test]
    async fn ci_only_change_with_no_triggered_workflow_never_passes() {
        // `paths-ignore: ci/**` means no Actions run registers at all.
        for runs in [
            vec![],
            vec![
                json!({"id": 9, "name": "test", "app": {"id": 7}, "head_sha": "a".repeat(40),
                        "status": "completed", "conclusion": "success"}),
            ],
        ] {
            let out = verify_policy(
                "voltagecloud/frontend-turbo",
                Some(voltage_gate()),
                None,
                vec![runs],
            )
            .await;
            assert_eq!(failed_stage(&out), Some("ci-missing"), "{out:?}");
        }
    }

    #[tokio::test]
    async fn backend_test_skipped_after_format_failure_is_rejected() {
        let repo = "voltagecloud/backend";
        let format_failed = vec![
            actions_run(1, "Format", Some("failure")),
            actions_run(2, "Unused Deps", Some("success")),
            actions_run(3, "test", Some("skipped")),
        ];
        let out = verify_policy(
            repo,
            Some(voltage_gate()),
            None,
            vec![format_failed.clone()],
        )
        .await;
        assert_eq!(failed_stage(&out), Some("Format"), "{out:?}");

        // Even an explicit skipped allowance cannot pass when a sibling failed.
        let report =
            crate::github::parse_commit_checks(&json!({"check_runs": format_failed}), None);
        let lenient: RequiredActionsChecks =
            serde_json::from_value(json!({"checks": ["test"], "allow_skipped": ["test"]})).unwrap();
        let gate = report.required_actions_gate(&"a".repeat(40), &lenient);
        assert_eq!(gate.failed[0].0, "test");

        // Without an allowance, a lone skipped `test` is rejected outright.
        let out = verify_policy(
            repo,
            Some(voltage_gate()),
            None,
            vec![vec![actions_run(3, "test", Some("skipped"))]],
        )
        .await;
        assert_eq!(failed_stage(&out), Some("test"), "{out:?}");

        // An explicitly conditional check may be skipped when nothing else failed.
        let out = verify_policy(
            repo,
            None,
            Some(json!({"checks": ["test", "e2e"], "allow_skipped": ["e2e"]})),
            vec![vec![
                actions_run(3, "test", Some("success")),
                actions_run(4, "e2e", Some("skipped")),
            ]],
        )
        .await;
        assert!(matches!(out, VerificationOutcome::Passed(_)), "{out:?}");
    }

    #[tokio::test]
    async fn wrong_revision_and_non_success_conclusions_are_rejected() {
        for (field, value) in [
            ("head_sha", json!("b".repeat(40))),
            ("conclusion", json!("timed_out")),
            ("conclusion", json!("action_required")),
            ("conclusion", json!("startup_failure")),
            ("conclusion", json!("neutral")),
        ] {
            let mut run = actions_run(1, "checks", Some("success"));
            run[field] = value.clone();
            let out = verify_policy(
                "voltagecloud/auth-service",
                Some(voltage_gate()),
                None,
                vec![vec![run]],
            )
            .await;
            assert!(
                matches!(&out, VerificationOutcome::StageFailed(_)),
                "{field}={value} unexpectedly passed: {out:?}"
            );
        }
    }

    #[tokio::test]
    async fn third_party_check_with_the_same_name_cannot_spoof_or_mask_actions() {
        let third_party = |id: u64, conclusion: &str| {
            json!({"id": id, "name": "CI Result", "app": {"id": 99}, "head_sha": "a".repeat(40),
                   "status": "completed", "conclusion": conclusion})
        };
        // A newer third-party success does not supersede the failed Actions run.
        let out = verify_policy(
            "voltagecloud/buzz",
            Some(voltage_gate()),
            None,
            vec![vec![
                actions_run(1, "CI Result", Some("failure")),
                third_party(2, "success"),
            ]],
        )
        .await;
        assert_eq!(failed_stage(&out), Some("CI Result"), "{out:?}");
        // A third-party success alone never satisfies the Actions gate.
        let report = crate::github::parse_commit_checks(
            &json!({"check_runs": [third_party(5, "success")]}),
            None,
        );
        assert!(report.actions_runs.is_empty());
        let out = verify_policy(
            "voltagecloud/buzz",
            Some(voltage_gate()),
            None,
            vec![vec![third_party(5, "success")]],
        )
        .await;
        assert_eq!(failed_stage(&out), Some("ci-missing"), "{out:?}");
    }

    #[tokio::test]
    async fn buzz_ci_result_success_on_the_exact_revision_passes() {
        for gate in [voltage_gate(), ActionsCheckGate::from("CI Result")] {
            let out = verify_policy(
                "voltagecloud/buzz",
                Some(gate),
                None,
                vec![vec![actions_run(1, "CI Result", Some("success"))]],
            )
            .await;
            assert!(
                matches!(&out, VerificationOutcome::Passed(Some(ev)) if ev.tail.contains("CI Result")),
                "{out:?}"
            );
        }
        // The target's own policy overrides the controller-wide gate.
        let out = verify_policy(
            "voltagecloud/buzz",
            Some(voltage_gate()),
            Some(json!(["CI Result", "deploy"])),
            vec![vec![actions_run(1, "CI Result", Some("success"))]],
        )
        .await;
        assert_eq!(failed_stage(&out), Some("ci-missing"), "{out:?}");
    }

    #[tokio::test]
    async fn named_check_waits_for_registration_and_completion() {
        let mut other = successful_run();
        other["name"] = json!("lint");
        let mut pending = successful_run();
        pending["status"] = json!("in_progress");
        pending["conclusion"] = json!(null);
        let reports = [other, pending, successful_run()]
            .into_iter()
            .map(|run| crate::github::parse_commit_checks(&json!({"check_runs": [run]}), None))
            .collect();
        let out = verify_named_check(reports, Duration::from_secs(1)).await;
        assert!(
            matches!(out, VerificationOutcome::Passed(Some(ev)) if ev.tail.contains("CI Result"))
        );
    }

    #[tokio::test]
    async fn remote_ci_verifier_polls_pending_then_passes() {
        let gh = Arc::new(ScriptedGitHub::new(vec![
            Ok(CommitChecksReport {
                actions_runs: Default::default(),
                passed: vec!["fmt".into()],
                pending: vec!["cargo test".into()],
                failed: vec![],
            }),
            Ok(CommitChecksReport {
                actions_runs: Default::default(),
                passed: vec!["fmt".into(), "cargo test".into()],
                pending: vec![],
                failed: vec![],
            }),
        ]));
        let verifier = RemoteCiVerifier::with_github(
            gh,
            RemoteCiVerifierConfig {
                poll_interval: Duration::from_millis(15),
                initial_grace_period: Duration::from_millis(30),
                require_checks: true,
                required_actions_check: None,
                fail_fast: true,
                ..Default::default()
            },
        );
        let dir = tempfile::tempdir().unwrap();
        let log_path = dir.path().join("verify.log");
        let out = verifier
            .run(
                &make_req(VerifierPhase::Verification),
                &log_path,
                VerifierLimits::default(),
                CancellationToken::new(),
            )
            .await
            .unwrap();
        match out {
            VerificationOutcome::Passed(Some(ev)) => {
                assert!(ev.passed);
                assert!(ev.tail.contains("cargo test"));
            }
            other => panic!("expected Passed, got {other:?}"),
        }
        let log = std::fs::read_to_string(&log_path).unwrap();
        assert!(log.contains("1 passed, 1 pending, 0 failed"));
        assert!(log.contains("Remote GitHub CI passed"));
    }

    #[tokio::test]
    async fn remote_ci_verifier_fails_fast_with_diagnostic_tail() {
        let gh = Arc::new(ScriptedGitHub::new(vec![Ok(CommitChecksReport {
            actions_runs: Default::default(),
            passed: vec!["fmt".into()],
            pending: vec!["e2e".into()],
            failed: vec![FailedCheckDetail {
                name: "cargo test".into(),
                conclusion: "failure".into(),
                details_url: Some("https://github.com/example/buzz/actions/runs/1/job/2".into()),
                summary: Some("test auth::rejects_expired FAILED".into()),
            }],
        })]));
        let verifier = RemoteCiVerifier::with_github(
            gh,
            RemoteCiVerifierConfig {
                poll_interval: Duration::from_millis(15),
                initial_grace_period: Duration::from_millis(30),
                require_checks: true,
                required_actions_check: None,
                fail_fast: true,
                ..Default::default()
            },
        );
        let dir = tempfile::tempdir().unwrap();
        let log_path = dir.path().join("verify.log");
        let out = verifier
            .run(
                &make_req(VerifierPhase::Verification),
                &log_path,
                VerifierLimits::default(),
                CancellationToken::new(),
            )
            .await
            .unwrap();
        match out {
            VerificationOutcome::StageFailed(ev) => {
                assert!(!ev.passed);
                assert_eq!(ev.failed_stage.as_deref(), Some("cargo test"));
                assert!(ev.tail.contains("test auth::rejects_expired FAILED"));
            }
            other => panic!("expected StageFailed, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn remote_ci_verifier_respects_require_checks_and_cancellation() {
        let gh_empty = Arc::new(ScriptedGitHub::new(vec![Ok(CommitChecksReport::default())]));
        let dir = tempfile::tempdir().unwrap();

        let permissive = RemoteCiVerifier::with_github(
            gh_empty.clone(),
            RemoteCiVerifierConfig {
                poll_interval: Duration::from_millis(10),
                initial_grace_period: Duration::from_millis(20),
                require_checks: false,
                required_actions_check: None,
                fail_fast: true,
                ..Default::default()
            },
        );
        let out = permissive
            .run(
                &make_req(VerifierPhase::Verification),
                &dir.path().join("perm.log"),
                VerifierLimits::default(),
                CancellationToken::new(),
            )
            .await
            .unwrap();
        assert!(matches!(out, VerificationOutcome::Passed(Some(_))));

        let strict = RemoteCiVerifier::with_github(
            gh_empty,
            RemoteCiVerifierConfig {
                poll_interval: Duration::from_millis(10),
                initial_grace_period: Duration::from_millis(20),
                require_checks: true,
                required_actions_check: None,
                fail_fast: true,
                ..Default::default()
            },
        );
        let out_strict = strict
            .run(
                &make_req(VerifierPhase::Verification),
                &dir.path().join("strict.log"),
                VerifierLimits::default(),
                CancellationToken::new(),
            )
            .await
            .unwrap();
        assert!(matches!(out_strict, VerificationOutcome::StageFailed(_)));

        let gh_pending = Arc::new(ScriptedGitHub::new(vec![Ok(CommitChecksReport {
            actions_runs: Default::default(),
            passed: vec![],
            pending: vec!["build".into()],
            failed: vec![],
        })]));
        let cancel_verifier = RemoteCiVerifier::with_github(
            gh_pending,
            RemoteCiVerifierConfig {
                poll_interval: Duration::from_millis(200),
                initial_grace_period: Duration::from_millis(20),
                require_checks: true,
                required_actions_check: None,
                fail_fast: true,
                ..Default::default()
            },
        );
        let cancel = CancellationToken::new();
        let trigger = cancel.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(30)).await;
            trigger.cancel();
        });
        let err = cancel_verifier
            .run(
                &make_req(VerifierPhase::Verification),
                &dir.path().join("cancel.log"),
                VerifierLimits::default(),
                cancel,
            )
            .await
            .unwrap_err();
        assert!(matches!(err, AdapterError::Cancelled { .. }));
    }

    #[test]
    fn remote_ci_verifier_config_defaults_and_backoff_schedule() {
        let cfg = RemoteCiVerifierConfig::default();
        assert_eq!(cfg.initial_grace_period, Duration::from_secs(10));
        assert_eq!(cfg.poll_interval, Duration::from_secs(3));
        assert_eq!(cfg.backoff_poll_interval, Duration::from_secs(10));
        assert_eq!(cfg.backoff_after, Duration::from_secs(60));
        assert_eq!(
            cfg.effective_poll_interval(Duration::from_secs(0)),
            Duration::from_secs(3)
        );
        assert_eq!(
            cfg.effective_poll_interval(Duration::from_secs(59)),
            Duration::from_secs(3)
        );
        assert_eq!(
            cfg.effective_poll_interval(Duration::from_secs(60)),
            Duration::from_secs(10)
        );
        assert_eq!(
            cfg.effective_poll_interval(Duration::from_secs(180)),
            Duration::from_secs(10)
        );

        // Explicit slower poll_interval override is preserved even after backoff_after.
        let slower = RemoteCiVerifierConfig {
            poll_interval: Duration::from_secs(20),
            ..Default::default()
        };
        assert_eq!(
            slower.effective_poll_interval(Duration::from_secs(0)),
            Duration::from_secs(20)
        );
        assert_eq!(
            slower.effective_poll_interval(Duration::from_secs(120)),
            Duration::from_secs(20)
        );
    }

    #[tokio::test]
    async fn remote_ci_verifier_applies_backoff_poll_interval_after_threshold() {
        let gh = Arc::new(ScriptedGitHub::new(vec![
            Ok(CommitChecksReport {
                actions_runs: Default::default(),
                passed: vec![],
                pending: vec!["ci".into()],
                failed: vec![],
            }),
            Ok(CommitChecksReport {
                actions_runs: Default::default(),
                passed: vec![],
                pending: vec!["ci".into()],
                failed: vec![],
            }),
            Ok(CommitChecksReport {
                actions_runs: Default::default(),
                passed: vec!["ci".into()],
                pending: vec![],
                failed: vec![],
            }),
        ]));
        let verifier = RemoteCiVerifier::with_github(
            gh,
            RemoteCiVerifierConfig {
                poll_interval: Duration::from_millis(15),
                backoff_poll_interval: Duration::from_millis(80),
                backoff_after: Duration::from_millis(10),
                initial_grace_period: Duration::from_millis(10),
                require_checks: true,
                ..Default::default()
            },
        );
        let dir = tempfile::tempdir().unwrap();
        let started = Instant::now();
        let out = verifier
            .run(
                &make_req(VerifierPhase::Verification),
                &dir.path().join("backoff.log"),
                VerifierLimits::default(),
                CancellationToken::new(),
            )
            .await
            .unwrap();
        assert!(matches!(out, VerificationOutcome::Passed(Some(_))));
        // First sleep ~15ms, then elapsed >= 10ms so second sleep backs off to ~80ms.
        assert!(
            started.elapsed() >= Duration::from_millis(80),
            "expected backoff poll interval to apply, elapsed={:?}",
            started.elapsed()
        );
    }

    #[test]
    fn parse_control_record_validates_regression_proof_evidence() {
        let dir = tempfile::tempdir().unwrap();
        let log_path = dir.path().join("run.log");
        std::fs::write(&log_path, b"baseline failed, candidate passed\n").unwrap();
        let mut log_file = File::open(&log_path).unwrap();

        let mut payload = serde_json::Map::new();
        payload.insert("regression_test".into(), json!("midnight_utc_boundary"));
        let req = VerifierRequest {
            head: "a".repeat(40),
            phase: VerifierPhase::RegressionProof,
            target_id: Some("order-up".to_owned()),
            expected_stages: vec!["regression-proof".to_owned()],
            part: None,
            browser: None,
            attempt: Some(1),
            round: None,
            generation: None,
            result_format: None,
            payload,
        };

        let ok_record = json!({
            "head": "a".repeat(40),
            "phase": "regression-proof",
            "passed": true,
            "regression_proof": {
                "test": "midnight_utc_boundary",
                "workspace": ".",
                "baseline_outcome": "failed",
                "candidate_outcome": "passed",
                "overlay_paths": ["tests/orders_test.rs"]
            }
        });
        let ev = parse_control_record(
            ok_record.to_string().as_bytes(),
            &mut log_file,
            0,
            34,
            &req,
            0,
        )
        .unwrap();
        assert_eq!(
            ev.regression_proof,
            Some(RegressionProofEvidence {
                test: "midnight_utc_boundary".to_owned(),
                workspace: ".".to_owned(),
                baseline_outcome: "failed".to_owned(),
                candidate_outcome: "passed".to_owned(),
                overlay_paths: vec!["tests/orders_test.rs".to_owned()],
            })
        );

        // Missing regression_proof on exit 0 must be rejected.
        let missing = json!({
            "head": "a".repeat(40),
            "phase": "regression-proof",
            "passed": true
        });
        assert!(parse_control_record(
            missing.to_string().as_bytes(),
            &mut log_file,
            0,
            34,
            &req,
            0
        )
        .is_err());

        // Mismatched test name must be rejected.
        let wrong_test = json!({
            "head": "a".repeat(40),
            "phase": "regression-proof",
            "passed": true,
            "regression_proof": {
                "test": "other_test",
                "workspace": ".",
                "baseline_outcome": "failed",
                "candidate_outcome": "passed",
                "overlay_paths": []
            }
        });
        assert!(parse_control_record(
            wrong_test.to_string().as_bytes(),
            &mut log_file,
            0,
            34,
            &req,
            0
        )
        .is_err());
    }

    #[test]
    fn parse_control_record_validates_phase_telemetry_parsing_and_bounds() {
        let dir = tempfile::tempdir().unwrap();
        let log_path = dir.path().join("run.log");
        std::fs::write(&log_path, b"ok\n").unwrap();
        let mut log_file = File::open(&log_path).unwrap();

        let req = VerifierRequest {
            head: "b".repeat(40),
            phase: VerifierPhase::Verification,
            target_id: Some("order-up".to_owned()),
            expected_stages: vec!["gate".to_owned()],
            part: None,
            browser: None,
            attempt: Some(1),
            round: None,
            generation: None,
            result_format: None,
            payload: serde_json::Map::new(),
        };

        // 1. Valid `phase_durations_ms` and `skipped_phases` parse cleanly.
        let valid = json!({
            "head": "b".repeat(40),
            "phase": "verification",
            "passed": true,
            "phase_durations_ms": {
                "gate/rust": 1234,
                "gate/lint": 56
            },
            "skipped_phases": ["gate/ui", "gate/nightly-soak"]
        });
        let ev = parse_control_record(valid.to_string().as_bytes(), &mut log_file, 0, 3, &req, 0)
            .expect("valid phase telemetry should parse");
        assert_eq!(
            ev.phase_durations_ms,
            BTreeMap::from([("gate/lint".to_owned(), 56), ("gate/rust".to_owned(), 1234),])
        );
        assert_eq!(ev.skipped_phases, vec!["gate/ui", "gate/nightly-soak"]);

        // 2. >64 entries in `phase_durations_ms` must be rejected.
        let mut too_many_durations = serde_json::Map::new();
        for i in 0..65 {
            too_many_durations.insert(format!("p{i}"), json!(1));
        }
        let over_dur_count = json!({
            "head": "b".repeat(40),
            "phase": "verification",
            "passed": true,
            "phase_durations_ms": too_many_durations
        });
        assert!(parse_control_record(
            over_dur_count.to_string().as_bytes(),
            &mut log_file,
            0,
            3,
            &req,
            0
        )
        .is_err());

        // 3. >128-byte key or empty key or negative value in `phase_durations_ms` must be rejected.
        for bad_dur in [
            json!({ "k".repeat(129): 10 }),
            json!({ "": 10 }),
            json!({ "gate/rust": -1 }),
            json!({ "gate/rust": "fast" }),
        ] {
            let rec = json!({
                "head": "b".repeat(40),
                "phase": "verification",
                "passed": true,
                "phase_durations_ms": bad_dur
            });
            assert!(
                parse_control_record(rec.to_string().as_bytes(), &mut log_file, 0, 3, &req, 0)
                    .is_err(),
                "expected rejection for {rec}"
            );
        }

        // 4. >64 entries in `skipped_phases` must be rejected.
        let too_many_skipped: Vec<String> = (0..65).map(|i| format!("s{i}")).collect();
        let over_skip_count = json!({
            "head": "b".repeat(40),
            "phase": "verification",
            "passed": true,
            "skipped_phases": too_many_skipped
        });
        assert!(parse_control_record(
            over_skip_count.to_string().as_bytes(),
            &mut log_file,
            0,
            3,
            &req,
            0
        )
        .is_err());

        // 5. >128-byte entry or empty entry in `skipped_phases` must be rejected.
        for bad_skip in [json!(["x".repeat(129)]), json!([""]), json!([123])] {
            let rec = json!({
                "head": "b".repeat(40),
                "phase": "verification",
                "passed": true,
                "skipped_phases": bad_skip
            });
            assert!(
                parse_control_record(rec.to_string().as_bytes(), &mut log_file, 0, 3, &req, 0)
                    .is_err(),
                "expected rejection for {rec}"
            );
        }
    }
}

#[cfg(test)]
mod systemd_slice_tests {
    use super::*;
    use std::collections::BTreeSet;
    use std::ffi::OsStr;

    const RESOLVED_CLEANUP_BIN: &str = "/nix/store/abc-lab-gate-cleanup/bin/lab-gate-cleanup";

    fn default_sudo_argv() -> Vec<String> {
        vec![
            DEFAULT_SUDO_BIN.to_string(),
            "-k".to_string(),
            "-n".to_string(),
            "-u".to_string(),
            "order-up-expo".to_string(),
            "/nix/store/abc-order-up-expo/bin/order-up-expo".to_string(),
        ]
    }

    fn ready_env<'a>(supervising_service: Option<&'a str>) -> SystemdWrapperEnv<'a> {
        SystemdWrapperEnv {
            systemd_run_bin: Some(DEFAULT_SYSTEMD_RUN_BIN),
            systemctl_bin: Some(DEFAULT_SYSTEMCTL_BIN),
            gate_cleanup_bin: Some(RESOLVED_CLEANUP_BIN),
            manager_reachable: true,
            supervising_service,
            memory: VerifierMemoryLimits::FALLBACK,
        }
    }

    #[test]
    fn verifier_memory_limits_scale_with_host_ram_above_the_floor() {
        const GIB_KIB: u64 = 1024 * 1024;
        // Unreadable RAM keeps the 16G / 20G fallback.
        assert_eq!(
            VerifierMemoryLimits::from_host_total_kib(None),
            VerifierMemoryLimits::FALLBACK
        );
        assert_eq!(
            VerifierMemoryLimits::from_meminfo("garbage"),
            VerifierMemoryLimits::FALLBACK
        );
        // Small hosts never drop below the floor.
        assert_eq!(
            VerifierMemoryLimits::from_host_total_kib(Some(16 * GIB_KIB)),
            VerifierMemoryLimits::FALLBACK
        );
        // A 31 GiB builder: MemoryMax = 31 - 3 = 28G, MemoryHigh = 85% = 23G.
        let builder = VerifierMemoryLimits::from_meminfo(
            "MemTotal:       32545708 kB\nMemAvailable:   20000000 kB\n",
        );
        assert_eq!(
            builder,
            VerifierMemoryLimits {
                high_gib: 23,
                max_gib: 28
            }
        );
        assert_eq!(builder.memory_high(), "23G");
        assert_eq!(builder.memory_max(), "28G");
        // A 128 GiB host scales well past the old 20G cap.
        let big = VerifierMemoryLimits::from_host_total_kib(Some(128 * GIB_KIB));
        assert_eq!(big.max_gib, 125);
        assert_eq!(big.high_gib, 106);
        assert!(big.high_gib < big.max_gib);
    }

    #[test]
    fn wrapper_applies_scaled_memory_ceilings() {
        let argv = default_sudo_argv();
        let inv = wrap_verifier_argv_with(
            &argv,
            SystemdWrapperEnv {
                memory: VerifierMemoryLimits {
                    high_gib: 23,
                    max_gib: 28,
                },
                ..ready_env(None)
            },
            Duration::from_secs(60),
            || "lab-gate-verifier-scaled.service".to_string(),
        );
        assert!(inv.argv.iter().any(|a| a == "MemoryHigh=23G"));
        assert!(inv.argv.iter().any(|a| a == "MemoryMax=28G"));
        assert!(!inv.argv.iter().any(|a| a == "MemoryMax=20G"));
    }

    #[test]
    fn wraps_default_sudo_argv_with_lifecycle_properties_and_gate_cleanup() {
        let argv = default_sudo_argv();
        let unit = "lab-gate-verifier-42-1-deadbeef.service";
        let inv = wrap_verifier_argv_with(
            &argv,
            ready_env(Some("order-up-server.service")),
            Duration::from_secs(3600),
            || unit.to_string(),
        );
        assert_eq!(
            inv.transient,
            Some(TransientVerifierUnit {
                unit: unit.to_string(),
                systemctl_bin: DEFAULT_SYSTEMCTL_BIN.to_string(),
                sudo_bin: DEFAULT_SUDO_BIN.to_string(),
                gate_cleanup_bin: RESOLVED_CLEANUP_BIN.to_string(),
                cgroup_dir: verifier_unit_cgroup_dir(unit),
            })
        );
        assert_eq!(
            inv.argv,
            vec![
                DEFAULT_SYSTEMD_RUN_BIN,
                "--user",
                "--wait",
                "--pipe",
                "--collect",
                "--quiet",
                "--expand-environment=no",
                "--slice=app.slice",
                "--unit=lab-gate-verifier-42-1-deadbeef.service",
                "-p",
                "MemoryAccounting=yes",
                "-p",
                "MemoryHigh=16G",
                "-p",
                "MemoryMax=20G",
                "-p",
                "MemorySwapMax=4G",
                "-p",
                "KillMode=control-group",
                "-p",
                "TimeoutStopSec=15s",
                "-p",
                "RuntimeMaxSec=3630s",
                "-p",
                "BindsTo=order-up-server.service",
                "-p",
                "After=order-up-server.service",
                "-p",
                &format!(
                    "ExecStopPost=-{DEFAULT_SUDO_BIN} -k -n {RESOLVED_CLEANUP_BIN} --unit {unit}"
                ),
                "--",
                DEFAULT_SUDO_BIN,
                "-k",
                "-n",
                "-u",
                "order-up-expo",
                "/nix/store/abc-order-up-expo/bin/order-up-expo",
            ]
        );

        let unbound =
            wrap_verifier_argv_with(&argv, ready_env(None), Duration::from_secs(120), || {
                "lab-gate-verifier-42-2-cafebabe.service".to_string()
            });
        assert!(unbound.argv.contains(&"RuntimeMaxSec=150s".to_string()));
        assert!(!unbound.argv.iter().any(|a| a.starts_with("BindsTo=")));
        assert!(!unbound.argv.iter().any(|a| a.starts_with("After=")));
        assert!(unbound
            .argv
            .iter()
            .any(|a| a.starts_with("ExecStopPost=-/run/wrappers/bin/sudo -k -n ")));
    }

    #[test]
    fn detect_supervising_service_from_cgroup_parses_user_services_only() {
        assert_eq!(
            detect_supervising_service_from_cgroup(
                "0::/user.slice/user-1000.slice/user@1000.service/app.slice/order-up-server.service\n"
            )
            .as_deref(),
            Some("order-up-server.service")
        );
        assert_eq!(
            detect_supervising_service_from_cgroup(
                "0::/user.slice/user-1000.slice/user@1000.service/app.slice/paseo-kitchen.service/worker\n"
            )
            .as_deref(),
            Some("paseo-kitchen.service")
        );
        // System services and scopes must never be used as user BindsTo targets.
        assert_eq!(
            detect_supervising_service_from_cgroup("0::/system.slice/order-up-server.service\n"),
            None
        );
        assert_eq!(
            detect_supervising_service_from_cgroup(
                "0::/user.slice/user-1000.slice/user@1000.service/init.scope\n"
            ),
            None
        );
        assert_eq!(
            detect_supervising_service_from_cgroup(
                "0::/user.slice/user-1000.slice/session-1.scope\n"
            ),
            None
        );
        assert_eq!(detect_supervising_service_from_cgroup(""), None);
    }

    #[test]
    fn does_not_wrap_non_sudo_verifier_argv() {
        let custom = vec!["sh".to_string(), "/tmp/fake-verifier.sh".to_string()];
        let inv = wrap_verifier_argv_with(
            &custom,
            ready_env(Some("order-up-server.service")),
            Duration::from_secs(600),
            || panic!("unit name generator must not run for custom verifiers"),
        );
        assert_eq!(inv.argv, custom);
        assert_eq!(inv.transient, None);

        let relative_sudo = vec![
            "sudo".to_string(),
            "-n".to_string(),
            "/tmp/verifier".to_string(),
        ];
        let inv_rel = wrap_verifier_argv_with(
            &relative_sudo,
            ready_env(Some("order-up-server.service")),
            Duration::from_secs(600),
            || panic!("unit name generator must not run for non-default sudo path"),
        );
        assert_eq!(inv_rel.argv, relative_sudo);
        assert_eq!(inv_rel.transient, None);
    }

    #[test]
    fn does_not_wrap_when_binaries_missing_or_manager_unreachable() {
        let argv = default_sudo_argv();

        let no_systemd_run = wrap_verifier_argv_with(
            &argv,
            SystemdWrapperEnv {
                systemd_run_bin: None,
                ..ready_env(Some("order-up-server.service"))
            },
            Duration::from_secs(600),
            || panic!("unit name generator must not run without systemd-run"),
        );
        assert_eq!(no_systemd_run.argv, argv);
        assert_eq!(no_systemd_run.transient, None);

        let no_systemctl = wrap_verifier_argv_with(
            &argv,
            SystemdWrapperEnv {
                systemctl_bin: None,
                ..ready_env(Some("order-up-server.service"))
            },
            Duration::from_secs(600),
            || panic!("unit name generator must not run without systemctl"),
        );
        assert_eq!(no_systemctl.argv, argv);
        assert_eq!(no_systemctl.transient, None);

        let no_gate_cleanup = wrap_verifier_argv_with(
            &argv,
            SystemdWrapperEnv {
                gate_cleanup_bin: None,
                ..ready_env(Some("order-up-server.service"))
            },
            Duration::from_secs(600),
            || panic!("unit name generator must not run without lab-gate-cleanup"),
        );
        assert_eq!(no_gate_cleanup.argv, argv);
        assert_eq!(no_gate_cleanup.transient, None);

        let unreachable_manager = wrap_verifier_argv_with(
            &argv,
            SystemdWrapperEnv {
                manager_reachable: false,
                ..ready_env(Some("order-up-server.service"))
            },
            Duration::from_secs(600),
            || panic!("unit name generator must not run when user manager is unreachable"),
        );
        assert_eq!(unreachable_manager.argv, argv);
        assert_eq!(unreachable_manager.transient, None);

        assert!(!has_user_systemd_session(None, None));
        assert!(!has_user_systemd_session(
            Some(OsStr::new("")),
            Some(OsStr::new(""))
        ));
        assert!(has_user_systemd_session(
            Some(OsStr::new("/run/user/1000")),
            None
        ));
        assert!(has_user_systemd_session(
            None,
            Some(OsStr::new("unix:path=/run/user/1000/bus"))
        ));
    }

    #[cfg(unix)]
    fn write_exec_script(dir: &Path, name: &str, body: &str) -> PathBuf {
        let path = dir.join(name);
        // Write & chmod inside a short-lived child process so the multi-threaded
        // test parent never opens a writable fd to this inode (preventing Linux
        // ETXTBSY when a sibling test thread forks concurrently before exec).
        let out = std::process::Command::new("/bin/sh")
            .args([
                "-c",
                "printf '%s' \"$2\" > \"$1\" && chmod 0755 \"$1\"",
                "_",
            ])
            .arg(&path)
            .arg(body)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .output()
            .expect("spawn /bin/sh to write test script");
        assert!(
            out.status.success(),
            "write_exec_script({}) failed: {}",
            path.display(),
            String::from_utf8_lossy(&out.stderr)
        );
        path
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn probe_user_systemd_manager_handles_success_failure_and_timeout() {
        let dir = tempfile::tempdir().unwrap();
        let make_script = |name: &str, body: &str| {
            write_exec_script(dir.path(), name, body)
                .to_string_lossy()
                .into_owned()
        };

        let ok_bin = make_script("systemctl-ok", "#!/bin/sh\necho Version=260.5\nexit 0\n");
        let fail_bin = make_script(
            "systemctl-fail",
            "#!/bin/sh\necho 'Failed to connect to bus' >&2\nexit 1\n",
        );
        let slow_bin = make_script("systemctl-slow", "#!/bin/sh\nsleep 5\nexit 0\n");

        assert!(probe_user_systemd_manager(&ok_bin, Duration::from_secs(2)).await);
        assert!(!probe_user_systemd_manager(&fail_bin, Duration::from_secs(2)).await);
        assert!(!probe_user_systemd_manager(&slow_bin, Duration::from_millis(100)).await);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn stop_transient_verifier_unit_escalates_and_drains_cgroup() {
        let dir = tempfile::tempdir().unwrap();
        let log_path = dir.path().join("calls.log");
        let cgroup_dir = dir.path().join("cgroup-1");
        std::fs::create_dir_all(&cgroup_dir).unwrap();
        std::fs::write(cgroup_dir.join("cgroup.events"), "populated 1\nfrozen 0\n").unwrap();

        let systemctl_path = write_exec_script(
            dir.path(),
            "fake-systemctl",
            &format!(
                r#"#!/bin/sh
echo "systemctl $*" >> "{}"
case "$2" in
  stop) exit 1 ;;
  kill) exit 0 ;;
  *) exit 1 ;;
esac
"#,
                log_path.display()
            ),
        );

        // Fake sudo drains cgroup.events to populated 0.
        let sudo_drain_path = write_exec_script(
            dir.path(),
            "fake-sudo-drain",
            &format!(
                r#"#!/bin/sh
echo "sudo $*" >> "{}"
printf "populated 0\nfrozen 0\n" > "{}/cgroup.events"
exit 0
"#,
                log_path.display(),
                cgroup_dir.display()
            ),
        );

        let transient = TransientVerifierUnit {
            unit: "lab-gate-verifier-test-1.service".to_string(),
            systemctl_bin: systemctl_path.to_string_lossy().into_owned(),
            sudo_bin: sudo_drain_path.to_string_lossy().into_owned(),
            gate_cleanup_bin: RESOLVED_CLEANUP_BIN.to_string(),
            cgroup_dir: cgroup_dir.clone(),
        };
        assert!(stop_transient_verifier_unit(&transient).await);

        let calls = std::fs::read_to_string(&log_path).unwrap();
        let lines: Vec<&str> = calls.lines().collect();
        assert_eq!(
            lines,
            vec![
                "systemctl --user stop lab-gate-verifier-test-1.service",
                "systemctl --user kill --kill-who=all --signal=SIGKILL lab-gate-verifier-test-1.service",
                &format!(
                    "sudo -k -n {RESOLVED_CLEANUP_BIN} --unit lab-gate-verifier-test-1.service"
                ),
            ]
        );

        // If cgroup remains populated even after stop/kill/cleanup, return false.
        let stuck_cgroup = dir.path().join("cgroup-stuck");
        std::fs::create_dir_all(&stuck_cgroup).unwrap();
        std::fs::write(
            stuck_cgroup.join("cgroup.events"),
            "populated 1\nfrozen 0\n",
        )
        .unwrap();
        let sudo_noop = write_exec_script(dir.path(), "fake-sudo-noop", "#!/bin/sh\nexit 0\n");
        let stuck = TransientVerifierUnit {
            unit: "lab-gate-verifier-test-2.service".to_string(),
            systemctl_bin: systemctl_path.to_string_lossy().into_owned(),
            sudo_bin: sudo_noop.to_string_lossy().into_owned(),
            gate_cleanup_bin: RESOLVED_CLEANUP_BIN.to_string(),
            cgroup_dir: stuck_cgroup,
        };
        assert!(!stop_transient_verifier_unit(&stuck).await);

        // If stop and kill fail because the unit already unloaded and cgroup dir is absent, return true.
        let unloaded_systemctl = write_exec_script(
            dir.path(),
            "fake-systemctl-unloaded",
            "#!/bin/sh\ncase \"$2\" in\n  show) printf 'LoadState=not-found\\nActiveState=inactive\\n'; exit 0 ;;\n  *) exit 5 ;;\nesac\n",
        );
        let unloaded = TransientVerifierUnit {
            unit: "lab-gate-verifier-test-3.service".to_string(),
            systemctl_bin: unloaded_systemctl.to_string_lossy().into_owned(),
            sudo_bin: sudo_noop.to_string_lossy().into_owned(),
            gate_cleanup_bin: RESOLVED_CLEANUP_BIN.to_string(),
            cgroup_dir: dir.path().join("cgroup-missing"),
        };
        assert!(stop_transient_verifier_unit(&unloaded).await);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn terminate_verifier_reaps_launcher_before_stopping_transient_unit() {
        let dir = tempfile::tempdir().unwrap();
        let order_log = dir.path().join("order.log");
        let ready_file = dir.path().join("ready");

        // Fake `systemd-run` launcher: traps SIGTERM, writes "launcher-exited" before exiting.
        let launcher_script = write_exec_script(
            dir.path(),
            "fake-launcher",
            &format!(
                r#"#!/bin/sh
trap 'echo launcher-exited >> "{}"; exit 0' TERM
touch "{}"
sleep 30 &
wait $!
"#,
                order_log.display(),
                ready_file.display()
            ),
        );

        let systemctl_script = write_exec_script(
            dir.path(),
            "fake-systemctl",
            &format!(
                "#!/bin/sh\necho \"systemctl-$2\" >> \"{}\"\nexit 0\n",
                order_log.display()
            ),
        );

        let sudo_script = write_exec_script(
            dir.path(),
            "fake-sudo",
            &format!(
                "#!/bin/sh\necho sudo-cleanup >> \"{}\"\nexit 0\n",
                order_log.display()
            ),
        );

        let mut cmd = Command::new("/bin/sh");
        cmd.arg(&launcher_script)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .kill_on_drop(true)
            .process_group(0);
        let mut child = cmd.spawn().unwrap();
        let pid = child.id();

        // Wait until the launcher has installed its SIGTERM trap.
        for _ in 0..100 {
            if ready_file.exists() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(ready_file.exists(), "launcher did not become ready");

        let transient = TransientVerifierUnit {
            unit: "lab-gate-verifier-order-1.service".to_string(),
            systemctl_bin: systemctl_script.to_string_lossy().into_owned(),
            sudo_bin: sudo_script.to_string_lossy().into_owned(),
            gate_cleanup_bin: RESOLVED_CLEANUP_BIN.to_string(),
            cgroup_dir: dir.path().join("cgroup-missing"),
        };

        assert!(terminate_verifier(&mut child, pid, Some(&transient)).await);

        let events: Vec<String> = std::fs::read_to_string(&order_log)
            .unwrap()
            .lines()
            .map(ToString::to_string)
            .collect();
        assert_eq!(
            events,
            vec!["launcher-exited", "systemctl-stop", "sudo-cleanup"]
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn terminate_or_teardown_err_surfaces_command_failed_when_cleanup_fails() {
        let dir = tempfile::tempdir().unwrap();
        let systemctl_ok = write_exec_script(dir.path(), "systemctl-ok", "#!/bin/sh\nexit 0\n");
        let sudo_noop = write_exec_script(dir.path(), "sudo-noop", "#!/bin/sh\nexit 0\n");

        // Populated cgroup causes stop_transient_verifier_unit -> false -> CommandFailed.
        let stuck_cgroup = dir.path().join("cgroup-stuck");
        std::fs::create_dir_all(&stuck_cgroup).unwrap();
        std::fs::write(
            stuck_cgroup.join("cgroup.events"),
            "populated 1\nfrozen 0\n",
        )
        .unwrap();
        let stuck_transient = TransientVerifierUnit {
            unit: "lab-gate-verifier-stuck-1.service".to_string(),
            systemctl_bin: systemctl_ok.to_string_lossy().into_owned(),
            sudo_bin: sudo_noop.to_string_lossy().into_owned(),
            gate_cleanup_bin: RESOLVED_CLEANUP_BIN.to_string(),
            cgroup_dir: stuck_cgroup,
        };

        let mut child1 = Command::new("sh")
            .args(["-c", "sleep 30"])
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .kill_on_drop(true)
            .process_group(0)
            .spawn()
            .unwrap();
        let pid1 = child1.id();
        let err = terminate_or_teardown_err(
            &mut child1,
            pid1,
            Some(&stuck_transient),
            DEFAULT_SUDO_BIN,
            "was cancelled",
            AdapterError::Cancelled {
                operation: "verification".into(),
            },
        )
        .await;
        match err {
            AdapterError::CommandFailed {
                program,
                code,
                stderr_tail,
            } => {
                assert_eq!(program, DEFAULT_SUDO_BIN);
                assert_eq!(code, None);
                assert!(stderr_tail.contains("was cancelled"));
                assert!(stderr_tail.contains("lab-gate-verifier-stuck-1.service"));
            }
            other => panic!("expected CommandFailed on failed teardown, got {other:?}"),
        }

        // Drained cgroup preserves the original Cancelled error.
        let drained_transient = TransientVerifierUnit {
            unit: "lab-gate-verifier-clean-1.service".to_string(),
            systemctl_bin: systemctl_ok.to_string_lossy().into_owned(),
            sudo_bin: sudo_noop.to_string_lossy().into_owned(),
            gate_cleanup_bin: RESOLVED_CLEANUP_BIN.to_string(),
            cgroup_dir: dir.path().join("cgroup-missing"),
        };
        let mut child2 = Command::new("sh")
            .args(["-c", "sleep 30"])
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .kill_on_drop(true)
            .process_group(0)
            .spawn()
            .unwrap();
        let pid2 = child2.id();
        let ok_err = terminate_or_teardown_err(
            &mut child2,
            pid2,
            Some(&drained_transient),
            DEFAULT_SUDO_BIN,
            "was cancelled",
            AdapterError::Cancelled {
                operation: "verification".into(),
            },
        )
        .await;
        assert!(matches!(ok_err, AdapterError::Cancelled { .. }));
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn ensure_transient_unit_cleaned_up_stops_still_active_unit_after_launcher_exit() {
        use std::os::unix::process::ExitStatusExt;

        let dir = tempfile::tempdir().unwrap();
        let calls_log = dir.path().join("calls.log");
        let systemctl_script = write_exec_script(
            dir.path(),
            "fake-systemctl",
            &format!(
                r#"#!/bin/sh
echo "$2" >> "{}"
case "$2" in
  show) printf 'LoadState=loaded\nActiveState=active\n'; exit 0 ;;
  stop) exit 0 ;;
  *) exit 1 ;;
esac
"#,
                calls_log.display()
            ),
        );

        let sudo_script = write_exec_script(
            dir.path(),
            "fake-sudo",
            &format!(
                "#!/bin/sh\necho cleanup >> \"{}\"\nexit 0\n",
                calls_log.display()
            ),
        );

        let transient = TransientVerifierUnit {
            unit: "lab-gate-verifier-active-1.service".to_string(),
            systemctl_bin: systemctl_script.to_string_lossy().into_owned(),
            sudo_bin: sudo_script.to_string_lossy().into_owned(),
            gate_cleanup_bin: RESOLVED_CLEANUP_BIN.to_string(),
            cgroup_dir: dir.path().join("cgroup-missing"),
        };

        // Even on exit code 0, if the unit is still active, stop + cleanup must run.
        let ok_status = std::process::ExitStatus::from_raw(0);
        assert!(ensure_transient_unit_cleaned_up(&transient, &ok_status).await);
        let calls: Vec<String> = std::fs::read_to_string(&calls_log)
            .unwrap()
            .lines()
            .map(ToString::to_string)
            .collect();
        assert_eq!(calls, vec!["show", "stop", "cleanup"]);

        // On signal-terminated launcher (abnormal exit), stop + cleanup run immediately.
        std::fs::write(&calls_log, "").unwrap();
        let sigterm_status = std::process::ExitStatus::from_raw(libc::SIGTERM);
        assert!(ensure_transient_unit_cleaned_up(&transient, &sigterm_status).await);
        let sig_calls: Vec<String> = std::fs::read_to_string(&calls_log)
            .unwrap()
            .lines()
            .map(ToString::to_string)
            .collect();
        assert_eq!(sig_calls, vec!["stop", "cleanup"]);
    }

    #[test]
    fn next_verifier_unit_name_matches_lab_gate_cleanup_pattern() {
        let gate_unit_re = Regex::new(r"^lab-gate-[A-Za-z0-9_-]+\.service$").unwrap();
        let mut seen = BTreeSet::new();
        for _ in 0..32 {
            let name = next_verifier_unit_name();
            assert!(
                name.starts_with("lab-gate-verifier-"),
                "unexpected unit prefix: {name}"
            );
            assert!(
                gate_unit_re.is_match(&name),
                "unit name does not match lab-gate-cleanup regex: {name}"
            );
            assert!(name.len() < 128, "unit name too long: {name}");
            assert!(seen.insert(name), "duplicate verifier unit name generated");
        }
    }

    #[cfg(unix)]
    #[test]
    fn resolve_binary_in_prefers_executable_path_entry_then_fallback() {
        use std::os::unix::fs::PermissionsExt;

        let dir = tempfile::tempdir().unwrap();
        let path_dir = dir.path().join("bin");
        let nonexec_dir = dir.path().join("nonexec");
        let fallback_dir = dir.path().join("fallback");
        std::fs::create_dir_all(&path_dir).unwrap();
        std::fs::create_dir_all(&nonexec_dir).unwrap();
        std::fs::create_dir_all(&fallback_dir).unwrap();

        let nonexec_bin = nonexec_dir.join("systemd-run");
        std::fs::write(&nonexec_bin, b"#!/bin/sh\n").unwrap();
        std::fs::set_permissions(&nonexec_bin, std::fs::Permissions::from_mode(0o644)).unwrap();

        let path_bin = path_dir.join("systemd-run");
        std::fs::write(&path_bin, b"#!/bin/sh\n").unwrap();
        std::fs::set_permissions(&path_bin, std::fs::Permissions::from_mode(0o755)).unwrap();

        let fallback_bin = fallback_dir.join("systemd-run");
        std::fs::write(&fallback_bin, b"#!/bin/sh\n").unwrap();
        std::fs::set_permissions(&fallback_bin, std::fs::Permissions::from_mode(0o755)).unwrap();

        let combined_path = std::env::join_paths([&nonexec_dir, &path_dir]).unwrap();
        assert_eq!(
            resolve_binary_in(
                "systemd-run",
                Some(combined_path.as_os_str()),
                fallback_bin.to_str().unwrap(),
            ),
            Some(path_bin.to_string_lossy().into_owned())
        );

        let only_nonexec = std::env::join_paths([&nonexec_dir]).unwrap();
        assert_eq!(
            resolve_binary_in(
                "systemd-run",
                Some(only_nonexec.as_os_str()),
                fallback_bin.to_str().unwrap(),
            ),
            Some(fallback_bin.to_string_lossy().into_owned())
        );

        let missing_fallback = dir.path().join("does-not-exist");
        assert_eq!(
            resolve_binary_in(
                "systemd-run",
                Some(only_nonexec.as_os_str()),
                missing_fallback.to_str().unwrap(),
            ),
            None
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn stdin_delivery_respects_timeout_and_cancellation() {
        use std::os::unix::fs::PermissionsExt;

        let dir = tempfile::tempdir().unwrap();
        let script = dir.path().join("ignore-stdin.sh");
        std::fs::write(&script, "#!/bin/sh\nsleep 30\n").unwrap();
        std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o755)).unwrap();

        let runner = KitchenCheckRunner::with_argv(vec![
            "sh".to_string(),
            script.to_string_lossy().into_owned(),
        ])
        .unwrap();

        // Payload larger than the 64 KiB Linux pipe buffer so write_all blocks
        // while the child sleeps without reading stdin.
        let mut payload = serde_json::Map::new();
        payload.insert("padding".to_string(), json!("x".repeat(256 * 1024)));
        let req = VerifierRequest {
            head: "a".repeat(40),
            phase: VerifierPhase::Verification,
            target_id: Some("order-up".to_string()),
            expected_stages: vec!["test".to_string()],
            part: None,
            browser: None,
            attempt: Some(1),
            round: None,
            generation: None,
            result_format: None,
            payload,
        };

        let timeout_err = runner
            .run(
                &req,
                &dir.path().join("timeout.log"),
                VerifierLimits {
                    timeout: Duration::from_millis(120),
                    poll_interval: Duration::from_millis(25),
                    ..Default::default()
                },
                CancellationToken::new(),
            )
            .await
            .unwrap_err();
        assert!(
            matches!(timeout_err, AdapterError::Timeout { .. }),
            "expected Timeout during blocked stdin write, got {timeout_err:?}"
        );

        let cancel = CancellationToken::new();
        let trigger = cancel.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(80)).await;
            trigger.cancel();
        });
        let cancel_err = runner
            .run(
                &req,
                &dir.path().join("cancel.log"),
                VerifierLimits {
                    timeout: Duration::from_secs(10),
                    poll_interval: Duration::from_millis(25),
                    ..Default::default()
                },
                cancel,
            )
            .await
            .unwrap_err();
        assert!(
            matches!(cancel_err, AdapterError::Cancelled { .. }),
            "expected Cancelled during blocked stdin write, got {cancel_err:?}"
        );
    }

    #[test]
    fn system_default_keeps_sudo_identity_and_trusted_link() {
        let command = SystemLinkCommand::system_default();
        assert_eq!(
            command.prefix,
            [DEFAULT_SUDO_BIN, "-k", "-n", "-u", "order-up-expo"]
        );
        assert_eq!(command.link, PathBuf::from(DEFAULT_VERIFIER_LINK));
    }

    #[test]
    fn explicit_argv_is_used_verbatim_and_never_resolved() {
        let argv = vec!["/nonexistent/verifier".to_string(), "--flag".to_string()];
        let runner = KitchenCheckRunner::with_argv(argv.clone()).unwrap();
        assert_eq!(runner.argv().unwrap(), argv);
        assert!(KitchenCheckRunner::with_argv(Vec::new()).is_err());
    }

    /// LAB-482: a NixOS rebuild moves the verifier link to a new store path
    /// without restarting the controller. Probe and run must follow the link,
    /// and a broken link must fail closed instead of reusing the old path.
    #[cfg(unix)]
    #[tokio::test]
    async fn system_link_is_resolved_per_invocation_for_probe_and_run() {
        use std::os::unix::fs::{symlink, PermissionsExt};

        let dir = tempfile::tempdir().unwrap();
        let store = |name: &str| {
            let path = dir.path().join(name);
            let body = format!(
                "#!/bin/sh\nrequest=$(cat)\ncase \"$request\" in\n  *'\"probe\"'*) printf '{{\"verifier\":\"{name}\"}}' ;;\n  *) echo \"ran {name}\" >&2; exit 1 ;;\nesac\n"
            );
            std::fs::write(&path, body).unwrap();
            std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755)).unwrap();
            std::fs::canonicalize(path).unwrap()
        };
        let old = store("verifier-old");
        let new = store("verifier-new");
        let link = dir.path().join("order-up-expo");
        // Switch the link atomically, as NixOS activation does.
        let point_link_at = |target: &Path| {
            let staged = dir.path().join("order-up-expo.next");
            symlink(target, &staged).unwrap();
            std::fs::rename(&staged, &link).unwrap();
        };
        point_link_at(&old);

        let runner = KitchenCheckRunner::from_system_link(SystemLinkCommand {
            prefix: vec!["sh".to_string()],
            link: link.clone(),
        })
        .unwrap();
        let req = VerifierRequest {
            head: "a".repeat(40),
            phase: VerifierPhase::Verification,
            target_id: Some("order-up".to_string()),
            expected_stages: vec!["test".to_string()],
            part: None,
            browser: None,
            attempt: Some(1),
            round: None,
            generation: None,
            result_format: None,
            payload: serde_json::Map::new(),
        };
        let limits = || VerifierLimits {
            timeout: Duration::from_secs(10),
            poll_interval: Duration::from_millis(25),
            ..Default::default()
        };
        let run_log = |name: &str| dir.path().join(format!("{name}.log"));

        for (target, name) in [(&old, "verifier-old"), (&new, "verifier-new")] {
            point_link_at(target);
            assert_eq!(
                runner.argv().unwrap(),
                ["sh".to_string(), target.to_string_lossy().into_owned()]
            );
            let probed = runner.probe("version").await.unwrap();
            assert_eq!(probed, Some(json!({ "verifier": name })));
            let log = run_log(name);
            let ran = runner
                .run(&req, &log, limits(), CancellationToken::new())
                .await;
            assert!(
                matches!(
                    &ran,
                    Err(AdapterError::CommandFailed { program, code: Some(1), .. })
                        if program == "sh"
                ),
                "{name} run: {ran:?}"
            );
            let logged = std::fs::read_to_string(&log).unwrap();
            assert!(
                logged.contains(&format!("ran {name}")),
                "{name} log: {logged}"
            );
        }

        // Fail closed: no earlier path is reused and no verifier starts.
        async fn assert_fails_closed(
            runner: &KitchenCheckRunner,
            req: &VerifierRequest,
            limits: VerifierLimits,
            log: &Path,
            case: &str,
        ) {
            assert!(runner.argv().is_err(), "{case}: argv");
            assert!(runner.probe("version").await.is_err(), "{case}: probe");
            let ran = runner.run(req, log, limits, CancellationToken::new()).await;
            assert!(ran.is_err(), "{case}: run {ran:?}");
            assert!(!log.exists(), "{case}: a verifier started");
        }

        // Dangling link: the current target is gone but the old one still exists.
        std::fs::remove_file(&new).unwrap();
        assert!(old.exists());
        assert_fails_closed(&runner, &req, limits(), &run_log("dangling"), "dangling").await;

        // Missing link.
        std::fs::remove_file(&link).unwrap();
        assert_fails_closed(&runner, &req, limits(), &run_log("missing"), "missing").await;
        assert!(KitchenCheckRunner::from_system_link(SystemLinkCommand {
            prefix: vec!["sh".to_string()],
            link,
        })
        .is_err());
    }

    #[test]
    fn parse_control_record_accepts_dead_dependency_items_stage_on_verification_part0_and_scheduled(
    ) {
        let dir = tempfile::tempdir().unwrap();
        let log_path = dir.path().join("verifier.log");
        let log_body = "CHECK dead-dependency-items (diff-scoped, mode=fail)\nDEAD_DEPENDENCY_ITEM orch-domain pub method Store::plan_costs at crates/orch-domain/src/lib.rs:12\n";
        std::fs::write(&log_path, log_body).unwrap();
        let mut log_file = File::open(&log_path).unwrap();
        let head = "a".repeat(40);

        let make_req =
            |phase: VerifierPhase, part: Option<i64>, expected: Vec<&str>| VerifierRequest {
                head: head.clone(),
                phase,
                target_id: Some("demo".to_owned()),
                expected_stages: expected.into_iter().map(str::to_owned).collect(),
                part,
                browser: None,
                attempt: Some(1),
                round: None,
                generation: None,
                result_format: None,
                payload: serde_json::Map::new(),
            };

        let make_record = |phase: VerifierPhase, part: Option<i64>| {
            let mut obj = json!({
                "version": 1,
                "phase": phase,
                "head": head,
                "passed": false,
                "failed_stage": DEAD_DEPENDENCY_ITEMS_STAGE_NAME,
                "output_start": 0,
                "output_end": log_body.len(),
                "phase_durations_ms": { "dead-dependency-items": 14 }
            });
            if let Some(p) = part {
                obj.as_object_mut().unwrap().insert("part".into(), json!(p));
            }
            serde_json::to_vec(&obj).unwrap()
        };

        // 1. Unphased verification failure parses cleanly with diagnostic tail.
        let req_unphased = make_req(VerifierPhase::Verification, None, vec!["gate"]);
        let res = parse_control_record(
            &make_record(VerifierPhase::Verification, None),
            &mut log_file,
            0,
            log_body.len() as u64,
            &req_unphased,
            STAGE_FAILED_EXIT_CODE,
        )
        .expect("unphased verification dead-dep failure must be accepted");
        assert!(!res.passed);
        assert_eq!(
            res.failed_stage.as_deref(),
            Some(DEAD_DEPENDENCY_ITEMS_STAGE_NAME)
        );
        assert!(res.tail.contains("Store::plan_costs"));

        // 2. Phased verification part = 0 failure parses cleanly.
        let req_part0 = make_req(VerifierPhase::Verification, Some(0), vec!["gate"]);
        let res0 = parse_control_record(
            &make_record(VerifierPhase::Verification, Some(0)),
            &mut log_file,
            0,
            log_body.len() as u64,
            &req_part0,
            STAGE_FAILED_EXIT_CODE,
        )
        .expect("part 0 dead-dep failure must be accepted");
        assert_eq!(res0.part, Some(0));
        assert_eq!(
            res0.failed_stage.as_deref(),
            Some(DEAD_DEPENDENCY_ITEMS_STAGE_NAME)
        );

        // 3. Scheduled sweep failure (even with empty expected_stages) parses cleanly.
        let req_sched = make_req(VerifierPhase::Scheduled, None, vec![]);
        let res_sched = parse_control_record(
            &make_record(VerifierPhase::Scheduled, None),
            &mut log_file,
            0,
            log_body.len() as u64,
            &req_sched,
            STAGE_FAILED_EXIT_CODE,
        )
        .expect("scheduled dead-dep failure must be accepted");
        assert_eq!(
            res_sched.failed_stage.as_deref(),
            Some(DEAD_DEPENDENCY_ITEMS_STAGE_NAME)
        );

        // 4. Part >= 1, scheduled with part=Some(0), standalone stage payload, and quick phase
        // MUST still reject synthetic dead-dependency-items stage.
        let req_part1 = make_req(VerifierPhase::Verification, Some(1), vec!["gate"]);
        assert!(matches!(
            parse_control_record(
                &make_record(VerifierPhase::Verification, Some(1)),
                &mut log_file,
                0,
                log_body.len() as u64,
                &req_part1,
                STAGE_FAILED_EXIT_CODE,
            ),
            Err(AdapterError::Malformed { .. })
        ));
        let req_sched_part0 = make_req(VerifierPhase::Scheduled, Some(0), vec![]);
        assert!(matches!(
            parse_control_record(
                &make_record(VerifierPhase::Scheduled, Some(0)),
                &mut log_file,
                0,
                log_body.len() as u64,
                &req_sched_part0,
                STAGE_FAILED_EXIT_CODE,
            ),
            Err(AdapterError::Malformed { .. })
        ));
        let mut req_sched_only = make_req(VerifierPhase::Scheduled, None, vec!["nightly"]);
        req_sched_only
            .payload
            .insert("only".into(), json!("nightly"));
        assert!(matches!(
            parse_control_record(
                &make_record(VerifierPhase::Scheduled, None),
                &mut log_file,
                0,
                log_body.len() as u64,
                &req_sched_only,
                STAGE_FAILED_EXIT_CODE,
            ),
            Err(AdapterError::Malformed { .. })
        ));
        let mut req_standalone_stage =
            make_req(VerifierPhase::Verification, None, vec!["mutation"]);
        req_standalone_stage
            .payload
            .insert("stage".into(), json!("mutation"));
        assert!(matches!(
            parse_control_record(
                &make_record(VerifierPhase::Verification, None),
                &mut log_file,
                0,
                log_body.len() as u64,
                &req_standalone_stage,
                STAGE_FAILED_EXIT_CODE,
            ),
            Err(AdapterError::Malformed { .. })
        ));
        let req_quick = make_req(VerifierPhase::Quick, None, vec!["lint"]);
        assert!(matches!(
            parse_control_record(
                &make_record(VerifierPhase::Quick, None),
                &mut log_file,
                0,
                log_body.len() as u64,
                &req_quick,
                STAGE_FAILED_EXIT_CODE,
            ),
            Err(AdapterError::Malformed { .. })
        ));
    }

    #[test]
    fn parse_control_record_validates_acceptance_tests_evidence() {
        let dir = tempfile::tempdir().unwrap();
        let log_path = dir.path().join("acceptance.log");
        let log_body = b"acceptance test failed\n";
        std::fs::write(&log_path, log_body).unwrap();
        let mut log_file = File::open(&log_path).unwrap();

        let head = "a".repeat(40);
        let mut req = VerifierRequest {
            head: head.clone(),
            phase: VerifierPhase::Verification,
            target_id: None,
            expected_stages: vec!["unit".to_owned()],
            part: None,
            browser: None,
            attempt: Some(1),
            round: None,
            generation: None,
            result_format: None,
            payload: serde_json::Map::new(),
        };
        req.payload.insert(
            "acceptance_tests".into(),
            json!(["math::mul_works", "save_persists"]),
        );

        let pass_rec = json!({
            "head": head,
            "phase": "verification",
            "passed": true,
            "failed_stage": null,
            "acceptance_tests": {
                "math::mul_works": "pass",
                "save_persists": "pass"
            }
        })
        .to_string();
        let ev = parse_control_record(
            pass_rec.as_bytes(),
            &mut log_file,
            0,
            log_body.len() as u64,
            &req,
            0,
        )
        .unwrap();
        assert_eq!(
            ev.acceptance_tests,
            BTreeMap::from([
                ("math::mul_works".to_owned(), "pass".to_owned()),
                ("save_persists".to_owned(), "pass".to_owned()),
            ])
        );

        // Missing or incomplete acceptance_tests on exit 0 must fail closed.
        for bad in [
            json!({
                "head": head,
                "phase": "verification",
                "passed": true,
                "failed_stage": null
            }),
            json!({
                "head": head,
                "phase": "verification",
                "passed": true,
                "failed_stage": null,
                "acceptance_tests": { "math::mul_works": "pass" }
            }),
            json!({
                "head": head,
                "phase": "verification",
                "passed": true,
                "failed_stage": null,
                "acceptance_tests": {
                    "math::mul_works": "pass",
                    "save_persists": "fail"
                }
            }),
            json!({
                "head": head,
                "phase": "verification",
                "passed": true,
                "failed_stage": null,
                "acceptance_tests": {
                    "math::mul_works": "pass",
                    "save_persists": "pass",
                    "unrequested_test": "pass"
                }
            }),
        ] {
            let raw = bad.to_string();
            assert!(
                matches!(
                    parse_control_record(
                        raw.as_bytes(),
                        &mut log_file,
                        0,
                        log_body.len() as u64,
                        &req,
                        0,
                    ),
                    Err(AdapterError::Malformed { .. })
                ),
                "expected rejection for {raw}"
            );
        }

        // Conflicting duplicate evidence must be rejected outright, not collapsed to the
        // last value. Built from raw bytes because `json!` and `serde_json::Value` both
        // drop the earlier entry before `parse_control_record` could ever see it.
        let prefix = r#"{"head":""#.to_owned() + &head + r#"","phase":"verification","#;
        for raw in [
            // A duplicate witness name: "fail" then "pass" for the same test.
            prefix.clone()
                + r#""passed":true,"failed_stage":null,"acceptance_tests":{"math::mul_works":"fail","math::mul_works":"pass","save_persists":"pass"}}"#,
            // A duplicate evidence field.
            prefix.clone()
                + r#""passed":true,"failed_stage":null,"acceptance_tests":{"math::mul_works":"pass","save_persists":"pass"},"acceptance_tests":{"math::mul_works":"pass","save_persists":"pass"}}"#,
            // A duplicate top-level verdict.
            prefix.clone()
                + r#""passed":false,"passed":true,"failed_stage":null,"acceptance_tests":{"math::mul_works":"pass","save_persists":"pass"}}"#,
        ] {
            assert!(
                matches!(
                    parse_control_record(
                        raw.as_bytes(),
                        &mut log_file,
                        0,
                        log_body.len() as u64,
                        &req,
                        0,
                    ),
                    Err(AdapterError::Malformed { .. })
                ),
                "expected duplicate-key rejection for {raw}"
            );
        }

        // Synthetic `acceptance-tests` failure stage is allowed when requested.
        let fail_rec = json!({
            "head": head,
            "phase": "verification",
            "passed": false,
            "failed_stage": ACCEPTANCE_TESTS_STAGE_NAME,
            "output_start": 0,
            "output_end": log_body.len(),
            "acceptance_tests": {
                "math::mul_works": "pass",
                "save_persists": "fail"
            }
        })
        .to_string();
        let failed = parse_control_record(
            fail_rec.as_bytes(),
            &mut log_file,
            0,
            log_body.len() as u64,
            &req,
            STAGE_FAILED_EXIT_CODE,
        )
        .unwrap();
        assert_eq!(
            failed.failed_stage.as_deref(),
            Some(ACCEPTANCE_TESTS_STAGE_NAME)
        );
        assert_eq!(
            failed
                .acceptance_tests
                .get("save_persists")
                .map(String::as_str),
            Some("fail")
        );

        // Unrequested `acceptance-tests` failure stage must be rejected.
        let mut req_none = req.clone();
        req_none.payload.remove("acceptance_tests");
        assert!(matches!(
            parse_control_record(
                fail_rec.as_bytes(),
                &mut log_file,
                0,
                log_body.len() as u64,
                &req_none,
                STAGE_FAILED_EXIT_CODE,
            ),
            Err(AdapterError::Malformed { .. })
        ));

        // Duplicate entries in requested `acceptance_tests` must be rejected.
        let mut req_dup = req.clone();
        req_dup.payload.insert(
            "acceptance_tests".into(),
            json!(["math::mul_works", "math::mul_works"]),
        );
        assert!(matches!(
            parse_control_record(
                pass_rec.as_bytes(),
                &mut log_file,
                0,
                log_body.len() as u64,
                &req_dup,
                0,
            ),
            Err(AdapterError::Malformed { .. })
        ));

        // `acceptance_tests` map on a non-`acceptance-tests` failed_stage must be rejected.
        let fail_unit_with_tests = json!({
            "head": head,
            "phase": "verification",
            "passed": false,
            "failed_stage": "unit",
            "output_start": 0,
            "output_end": log_body.len(),
            "acceptance_tests": { "math::mul_works": "pass" }
        })
        .to_string();
        assert!(matches!(
            parse_control_record(
                fail_unit_with_tests.as_bytes(),
                &mut log_file,
                0,
                log_body.len() as u64,
                &req,
                STAGE_FAILED_EXIT_CODE,
            ),
            Err(AdapterError::Malformed { .. })
        ));
    }

    #[test]
    fn acceptance_test_name_validation_matches_rust_libtest_paths() {
        assert!(is_valid_acceptance_test_name("mul_works"));
        assert!(is_valid_acceptance_test_name("math::tests::mul_works_2"));
        assert!(is_valid_acceptance_test_name("_private::test_a"));
        assert!(!is_valid_acceptance_test_name(""));
        assert!(!is_valid_acceptance_test_name("123bad"));
        assert!(!is_valid_acceptance_test_name("a::"));
        assert!(!is_valid_acceptance_test_name("::a"));
        assert!(!is_valid_acceptance_test_name("a:b"));
        assert!(!is_valid_acceptance_test_name("a-b"));
        assert!(!is_valid_acceptance_test_name("a b"));
        assert!(!is_valid_acceptance_test_name(
            &"a".repeat(MAX_ACCEPTANCE_TEST_NAME_LEN + 1)
        ));
    }

    #[test]
    fn verifier_phase_kebab_case_round_trips_and_rejects_unknown() {
        let cases = [
            (VerifierPhase::Quick, "quick", true),
            (VerifierPhase::Verification, "verification", true),
            (VerifierPhase::RegressionProof, "regression-proof", true),
            (VerifierPhase::BootstrapVerify, "bootstrap-verify", false),
            (VerifierPhase::Scheduled, "scheduled", true),
            (VerifierPhase::PreRelease, "pre-release", true),
            (
                VerifierPhase::PostStagingDeploy,
                "post-staging-deploy",
                false,
            ),
            (VerifierPhase::PostMergeBatch, "post-merge-batch", false),
            (VerifierPhase::Extended, "extended", false),
            (VerifierPhase::OnDemand, "on-demand", false),
            (VerifierPhase::Warm, "warm", false),
            (VerifierPhase::Sandbox, "sandbox", false),
        ];
        assert_eq!(VerifierPhase::default(), VerifierPhase::Verification);
        for (phase, wire, sandbox_ok) in cases {
            assert_eq!(phase.as_str(), wire);
            assert_eq!(phase.to_string(), wire);
            assert_eq!(VerifierPhase::parse(wire), Some(phase));
            assert_eq!(wire.parse::<VerifierPhase>().unwrap(), phase);
            assert_eq!(phase.is_sandbox_eligible(), sandbox_ok);
            let encoded = serde_json::to_string(&phase).unwrap();
            assert_eq!(encoded, format!("\"{wire}\""));
            let decoded: VerifierPhase = serde_json::from_str(&encoded).unwrap();
            assert_eq!(decoded, phase);
        }
        for invalid in ["", "Verification", "regression_proof", "unknown-phase"] {
            assert_eq!(VerifierPhase::parse(invalid), None);
            assert!(invalid.parse::<VerifierPhase>().is_err());
            assert!(serde_json::from_str::<VerifierPhase>(&format!("\"{invalid}\"")).is_err());
        }
    }

    #[test]
    fn browser_checkout_hint_wire_format_and_observation_validation() {
        let hint = BrowserCheckoutHint::from_criteria([("home", 3), ("login", 5)]);
        assert_eq!(hint.len(), 2);
        assert!(!hint.is_empty());
        assert_eq!(hint.get("home"), Some(3));
        assert_eq!(hint.get("missing"), None);

        // Transparent JSON wire object matches legacy `BTreeMap<String, i64>`.
        let encoded = serde_json::to_value(&hint).unwrap();
        assert_eq!(encoded, json!({ "home": 3, "login": 5 }));
        let decoded: BrowserCheckoutHint = serde_json::from_value(encoded).unwrap();
        assert_eq!(decoded, hint);

        // Passing observations (all 0) and failing observations (nonzero within bounds).
        assert_eq!(
            hint.validate_observations(
                &BTreeMap::from([("home".into(), 0), ("login".into(), 0)]),
                false
            )
            .unwrap(),
            BTreeMap::from([("home".into(), 0), ("login".into(), 0)])
        );
        assert_eq!(
            hint.validate_observations(
                &BTreeMap::from([("home".into(), 0), ("login".into(), 4)]),
                true
            )
            .unwrap(),
            BTreeMap::from([("home".into(), 0), ("login".into(), 4)])
        );

        // Reject out-of-bounds, negative, missing/extra keys, and pass/fail mismatches.
        for (obs, expect_fail) in [
            (
                BTreeMap::from([("home".into(), 0), ("login".into(), 6)]),
                true,
            ),
            (
                BTreeMap::from([("home".into(), -1), ("login".into(), 0)]),
                false,
            ),
            (BTreeMap::from([("home".into(), 0)]), false),
            (
                BTreeMap::from([("home".into(), 0), ("login".into(), 0), ("extra".into(), 0)]),
                false,
            ),
            (
                BTreeMap::from([("home".into(), 1), ("login".into(), 0)]),
                false,
            ),
            (
                BTreeMap::from([("home".into(), 0), ("login".into(), 0)]),
                true,
            ),
        ] {
            assert!(
                matches!(
                    hint.validate_observations(&obs, expect_fail),
                    Err(AdapterError::Malformed { .. })
                ),
                "expected rejection for obs={obs:?} expect_fail={expect_fail}"
            );
        }

        // End-to-end control record validation with `BrowserCheckoutHint`, `browser_checkout`,
        // and `browser_error` mutual exclusion.
        let dir = tempfile::tempdir().unwrap();
        let log_path = dir.path().join("browser.log");
        let log_body = b"browser check output\n";
        std::fs::write(&log_path, log_body).unwrap();
        let mut log_file = File::open(&log_path).unwrap();
        let head = "c".repeat(40);
        let req = VerifierRequest {
            head: head.clone(),
            phase: VerifierPhase::Verification,
            target_id: Some("demo".into()),
            expected_stages: vec![BROWSER_STAGE_NAME.into()],
            part: None,
            browser: Some(hint),
            attempt: Some(2),
            round: Some(1),
            generation: Some(3),
            result_format: None,
            payload: serde_json::Map::new(),
        };

        let pass_rec = json!({
            "head": head,
            "phase": "verification",
            "passed": true,
            "failed_stage": null,
            "browser": { "home": 0, "login": 0 },
            "browser_checkout": "2-1-verification-3"
        });
        let ev = parse_control_record(
            pass_rec.to_string().as_bytes(),
            &mut log_file,
            0,
            log_body.len() as u64,
            &req,
            0,
        )
        .unwrap();
        assert_eq!(
            ev.browser,
            Some(BTreeMap::from([("home".into(), 0), ("login".into(), 0)]))
        );
        assert_eq!(ev.browser_checkout.as_deref(), Some("2-1-verification-3"));
        assert_eq!(ev.browser_error, None);

        let err_rec = json!({
            "head": head,
            "phase": "verification",
            "passed": false,
            "failed_stage": BROWSER_STAGE_NAME,
            "output_start": 0,
            "output_end": log_body.len(),
            "browser_error": "timeout"
        });
        let ev_err = parse_control_record(
            err_rec.to_string().as_bytes(),
            &mut log_file,
            0,
            log_body.len() as u64,
            &req,
            STAGE_FAILED_EXIT_CODE,
        )
        .unwrap();
        assert_eq!(ev_err.browser_error.as_deref(), Some("timeout"));
        assert_eq!(ev_err.browser, None);

        // Both `browser` and `browser_error` together must be rejected.
        let both_rec = json!({
            "head": head,
            "phase": "verification",
            "passed": false,
            "failed_stage": BROWSER_STAGE_NAME,
            "browser_error": "driver",
            "browser": { "home": 1, "login": 0 }
        });
        assert!(matches!(
            parse_control_record(
                both_rec.to_string().as_bytes(),
                &mut log_file,
                0,
                log_body.len() as u64,
                &req,
                STAGE_FAILED_EXIT_CODE,
            ),
            Err(AdapterError::Malformed { .. })
        ));
    }

    #[test]
    fn verifier_request_result_format_wire_compatibility() {
        let req = VerifierRequest {
            head: "d".repeat(40),
            phase: VerifierPhase::Quick,
            target_id: Some("demo".into()),
            expected_stages: vec!["fmt".into()],
            part: None,
            browser: None,
            attempt: Some(1),
            round: None,
            generation: None,
            result_format: None,
            payload: serde_json::Map::from_iter([("tier".into(), json!("quick"))]),
        };
        let encoded_default = serde_json::to_value(&req).unwrap();
        assert!(encoded_default.get("result_format").is_none());
        assert_eq!(encoded_default["phase"], json!("quick"));
        assert_eq!(encoded_default["tier"], json!("quick"));

        let mut framed = req.clone();
        framed.result_format = Some(1);
        let encoded_framed = serde_json::to_value(&framed).unwrap();
        assert_eq!(encoded_framed["result_format"], json!(1));
        let round_tripped: VerifierRequest = serde_json::from_value(encoded_framed).unwrap();
        assert_eq!(round_tripped.result_format, Some(1));
        assert_eq!(round_tripped.phase, VerifierPhase::Quick);
        assert!(!round_tripped.payload.contains_key("result_format"));
    }

    #[test]
    fn raw_control_record_round_trips_and_rejects_duplicates_nulls_and_mismatches() {
        let dir = tempfile::tempdir().unwrap();
        let log_path = dir.path().join("control.log");
        let log_body = b"stage output line\n";
        std::fs::write(&log_path, log_body).unwrap();
        let mut log_file = File::open(&log_path).unwrap();

        let head = "e".repeat(40);
        let sha = "f".repeat(64);
        let raw_rec = WireControlRecord {
            head: head.clone(),
            phase: VerifierPhase::Verification,
            passed: true,
            failed_stage: None,
            output_start: None,
            output_end: None,
            part: Some(0),
            peak_bytes: Some(2_097_152),
            staging: None,
            browser_error: None,
            browser: None,
            browser_checkout: None,
            skipped_stages: Some(vec!["wasm".into()]),
            phase_durations_ms: Some(BTreeMap::from([("gate/rust".into(), 420)])),
            skipped_phases: Some(vec!["gate/ui".into()]),
            regression_proof: None,
            bootstrap_verify: None,
            acceptance_tests: None,
            artifact_sha256: Some(sha.clone()),
            timings_ms: Some(BTreeMap::from([("git_checkout_ms".into(), 19)])),
        };
        let wire_bytes = serde_json::to_vec(&raw_rec).unwrap();
        let parsed = RawControlRecord::parse_unique_json(&wire_bytes).unwrap();
        assert_eq!(parsed.0, raw_rec);

        let req = VerifierRequest {
            head: head.clone(),
            phase: VerifierPhase::Verification,
            target_id: Some("demo".into()),
            expected_stages: vec!["gate".into()],
            part: Some(0),
            browser: None,
            attempt: Some(1),
            round: None,
            generation: None,
            result_format: Some(1),
            payload: serde_json::Map::new(),
        };
        let ev = parsed
            .into_evidence(&mut log_file, 0, log_body.len() as u64, &req, 0)
            .unwrap();
        assert!(ev.passed);
        assert_eq!(ev.phase, VerifierPhase::Verification);
        assert_eq!(ev.part, Some(0));
        assert_eq!(ev.peak_bytes, Some(2_097_152));
        assert_eq!(ev.skipped_stages, vec!["wasm"]);
        assert_eq!(ev.phase_durations_ms.get("gate/rust"), Some(&420));
        assert_eq!(ev.skipped_phases, vec!["gate/ui"]);
        assert_eq!(ev.artifact_sha256.as_deref(), Some(sha.as_str()));
        assert_eq!(ev.timings_ms.get("git_checkout_ms"), Some(&19));

        // Duplicate keys at top level or nested inside maps must be rejected.
        for dup in [
            format!(
                r#"{{"head":"{head}","phase":"verification","passed":false,"passed":true,"part":0,"peak_bytes":10}}"#
            ),
            format!(
                r#"{{"head":"{head}","phase":"verification","passed":true,"part":0,"peak_bytes":10,"timings_ms":{{"a":1,"a":2}}}}"#
            ),
            format!(
                r#"{{"head":"{head}","phase":"verification","passed":true,"part":0,"peak_bytes":10,"phase_durations_ms":{{"x":1,"x":2}}}}"#
            ),
            format!(
                r#"{{"head":"{head}","phase":"verification","passed":true,"browser":{{"home":1,"home":0}}}}"#
            ),
        ] {
            assert!(
                matches!(
                    RawControlRecord::parse_unique_json(dup.as_bytes()),
                    Err(AdapterError::Malformed { .. })
                ),
                "expected duplicate-key rejection for {dup}"
            );
        }

        // Explicit `null` for non-nullable presence fields must be rejected.
        for bad_null in [
            format!(r#"{{"head":"{head}","phase":"verification","passed":true,"part":null}}"#),
            format!(r#"{{"head":"{head}","phase":"verification","passed":true,"browser":null}}"#),
            format!(
                r#"{{"head":"{head}","phase":"verification","passed":true,"browser_error":null}}"#
            ),
            format!(r#"{{"head":"{head}","phase":"verification","passed":true,"staging":null}}"#),
        ] {
            assert!(
                matches!(
                    RawControlRecord::parse_unique_json(bad_null.as_bytes()),
                    Err(AdapterError::Malformed { .. })
                ),
                "expected null rejection for {bad_null}"
            );
        }

        // Mismatched phase, head, passed/exit-code, and non-0/20 exit codes must be rejected.
        let req_unphased = VerifierRequest {
            part: None,
            ..req.clone()
        };
        for (rec, exit_code) in [
            (json!({"head": head, "phase": "quick", "passed": true}), 0),
            (
                json!({"head": "0".repeat(40), "phase": "verification", "passed": true}),
                0,
            ),
            (
                json!({"head": head, "phase": "verification", "passed": false, "failed_stage": "gate"}),
                0,
            ),
            (
                json!({"head": head, "phase": "verification", "passed": true}),
                STAGE_FAILED_EXIT_CODE,
            ),
            (
                json!({"head": head, "phase": "verification", "passed": false, "failed_stage": "gate"}),
                1,
            ),
        ] {
            assert!(
                matches!(
                    parse_control_record(
                        rec.to_string().as_bytes(),
                        &mut log_file,
                        0,
                        log_body.len() as u64,
                        &req_unphased,
                        exit_code,
                    ),
                    Err(AdapterError::Malformed { .. })
                ),
                "expected mismatch rejection for rec={rec} exit_code={exit_code}"
            );
        }
    }
}
