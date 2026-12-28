//! Run a gate in the shared builder pool, admitted whenever live host RAM covers its budget.
//!

use std::collections::HashMap;
use std::fs::OpenOptions;
use std::io::{Read, Write};
use std::os::unix::process::{CommandExt, ExitStatusExt};
use std::path::{Component, Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime};

use anyhow::{Context, Result, bail};
use uuid::Uuid;

use crate::builder_slot::{home_dir, reservation};
use crate::cleanup::is_valid_gate_unit;
use crate::history::{
    self, AdmittedEvent, BumpedEvent, CancelledEvent, ErrorEvent, FinishedEvent, GateHistoryEvent,
    GateLifecyclePhase, QueuedEvent, WaitingEvent, unix_timestamp_f64,
};
use crate::nix_telemetry::{
    NixBuildObserver, NixDaemonSampler, NixRunTelemetry, NixTelemetryConfig, command_invokes_nix,
    default_nix_daemon_cgroup,
};
use crate::runtime::{
    BoundedCommand, inside_gate, stop_unit, swap_max_gb_for_command, unit_command, user_systemd_env,
};
use crate::slots::{
    AdmitError, GateAdmission, GateClaim, GatePolicy, GateTicket, OS_FLOOR_GB, POOL_DIR,
    RequestedLane, StageContract, bump_marker, classify, flock_ex_nb, gate_admission, gate_budget,
    gate_request, host_resources, load_policy, monotonic_ns, pool_budget, turn, waiting,
};
use crate::watchdog::{
    HungTestDetector, RedirectedLogFollower, STREAM_STDERR, STREAM_STDOUT, cgroup_diagnostics,
    format_duration, parse_duration_seconds, parse_optional_duration_seconds, user_app_cgroup_dir,
};

/// Exit code returned when a gate hits its wall-clock limit or hung-test watchdog
/// (matches GNU `timeout(1)`).
pub const TIMEOUT_EXIT_CODE: i32 = 124;

/// Exit code returned when the gate's payload unit is OOM-killed by the kernel
/// cgroup limit or `systemd-oomd` (128 + SIGKILL).
pub const OOM_EXIT_CODE: i32 = 137;

/// Details extracted from systemd's user journal when a payload unit is OOM-killed.
#[derive(Debug, Clone, PartialEq, Eq)]
struct OomKillReport {
    peak: Option<String>,
}

/// Parse `journalctl --user -u <unit> -o cat` output for cgroup OOM-kill markers.
fn parse_oom_kill_journal(output: &str) -> Option<OomKillReport> {
    let mut oom = false;
    let mut peak: Option<String> = None;
    for line in output.lines() {
        let lower = line.to_ascii_lowercase();
        if lower.contains("failed with result 'oom-kill'")
            || lower.contains("the kernel oom killer killed")
            || (lower.contains("oomd") && lower.contains("kill"))
        {
            oom = true;
        }
        if let Some(idx) = line.rfind("memory peak") {
            let prefix = line[..idx].trim_end();
            let token = prefix
                .rsplit(|c: char| c.is_whitespace() || c == ',')
                .next()
                .unwrap_or("")
                .trim();
            if !token.is_empty() {
                peak = Some(format!("{token} memory peak"));
            }
        }
    }
    oom.then_some(OomKillReport { peak })
}

/// Query systemd's user journal for whether `unit` terminated due to OOM-kill.
fn detect_unit_oom_kill(unit: &str, env: &HashMap<String, String>) -> Option<OomKillReport> {
    if !is_valid_gate_unit(unit) {
        return None;
    }
    for attempt in 0..3 {
        let Ok(out) = Command::new("journalctl")
            .args(["--user", "-u", unit, "-n", "30", "--no-pager", "-o", "cat"])
            .env_clear()
            .envs(env)
            .output()
        else {
            return None;
        };
        if out.status.success() {
            let text = String::from_utf8_lossy(&out.stdout);
            if let Some(report) = parse_oom_kill_journal(&text) {
                return Some(report);
            }
            if text.contains("Failed with result") || text.contains("Deactivated successfully") {
                return None;
            }
        }
        if attempt < 2 {
            std::thread::sleep(Duration::from_millis(60));
        }
    }
    None
}

/// How long `--queue` waits for `pool.lock` before listing tickets unchecked.
pub const QUEUE_MUTEX_SECONDS: u64 = 2;

static STOPPING: AtomicBool = AtomicBool::new(false);

extern "C" fn handle_stop_signal(_sig: libc::c_int) {
    STOPPING.store(true, Ordering::SeqCst);
}

fn install_signal_handlers() {
    STOPPING.store(false, Ordering::SeqCst);
    // SAFETY: installing an async-signal-safe handler that only sets an AtomicBool.
    unsafe {
        let mut sa: libc::sigaction = std::mem::zeroed();
        sa.sa_sigaction = handle_stop_signal as *const () as usize;
        libc::sigemptyset(&mut sa.sa_mask);
        sa.sa_flags = 0;
        libc::sigaction(libc::SIGTERM, &sa, std::ptr::null_mut());
        libc::sigaction(libc::SIGHUP, &sa, std::ptr::null_mut());
        libc::sigaction(libc::SIGINT, &sa, std::ptr::null_mut());
    }
}

/// Normalize a path resolving symlinks on the deepest existing ancestor (like Python `Path.resolve`).
pub fn resolve_path(path: &Path) -> PathBuf {
    if let Ok(canon) = std::fs::canonicalize(path) {
        return canon;
    }
    let abs = if path.is_absolute() {
        path.to_path_buf()
    } else {
        std::env::current_dir()
            .unwrap_or_else(|_| PathBuf::from("/"))
            .join(path)
    };
    let mut normalized = PathBuf::new();
    for comp in abs.components() {
        match comp {
            Component::CurDir => {}
            Component::ParentDir => {
                normalized.pop();
            }
            other => normalized.push(other.as_os_str()),
        }
    }
    let mut existing = normalized.as_path();
    let mut tail = Vec::new();
    while !existing.exists() {
        if let Some(name) = existing.file_name() {
            tail.push(name.to_os_string());
        } else {
            break;
        }
        match existing.parent() {
            Some(parent) => existing = parent,
            None => break,
        }
    }
    let mut base = std::fs::canonicalize(existing).unwrap_or_else(|_| existing.to_path_buf());
    for part in tail.into_iter().rev() {
        base.push(part);
    }
    base
}

/// Lock the worktree and target directory, including their real filesystem paths.
pub fn isolated_paths(cwd: &Path, env: &HashMap<String, String>) -> (Vec<String>, String) {
    let checkout = Command::new("git")
        .arg("-C")
        .arg(cwd)
        .args(["rev-parse", "--show-toplevel"])
        .output()
        .ok()
        .filter(|o| o.status.success())
        .map(|o| String::from_utf8_lossy(&o.stdout).trim().to_string())
        .filter(|s| !s.is_empty())
        .map(|s| resolve_path(Path::new(&s)))
        .unwrap_or_else(|| resolve_path(cwd));

    let raw_target = env
        .get("CARGO_TARGET_DIR")
        .cloned()
        .unwrap_or_else(|| checkout.join("target").to_string_lossy().into_owned());
    let target_path = if Path::new(&raw_target).is_absolute() {
        resolve_path(Path::new(&raw_target))
    } else {
        resolve_path(&cwd.join(&raw_target))
    };
    let checkout_s = checkout.to_string_lossy().into_owned();
    let target_s = target_path.to_string_lossy().into_owned();
    (vec![checkout_s, target_s.clone()], target_s)
}

pub fn resource_paths(
    cwd: &Path,
    env: &HashMap<String, String>,
    project: &str,
    project_fixtures: bool,
) -> (Vec<String>, String) {
    let (mut locks, target) = isolated_paths(cwd, env);
    if project_fixtures {
        locks.push(format!("@project-fixtures:{project}"));
    }
    (locks, target)
}

fn ensure_released() -> Result<()> {
    if reservation(None)?.enabled {
        bail!("Builder reservation is active");
    }
    Ok(())
}

/// The innermost systemd `.service` or `.scope` unit this process runs in.
pub fn caller_unit(cgroup: &Path) -> Option<String> {
    let text = std::fs::read_to_string(cgroup).ok()?;
    text.trim()
        .split('/')
        .rfind(|part| part.ends_with(".service") || part.ends_with(".scope"))
        .map(str::to_string)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TimeoutKind {
    WallClock,
    HungTest(Vec<String>),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TimeoutReport {
    pub kind: TimeoutKind,
    pub elapsed_secs: u64,
    pub limit_secs: u64,
    pub diagnostics: Vec<String>,
}

#[derive(Debug, Clone)]
pub struct WatchdogConfig {
    pub wall_timeout: Option<Duration>,
    pub hung_test_timeout: Option<Duration>,
    pub payload_unit: Option<String>,
    /// Echo child stdout/stderr through to the parent process (always true in CLI runs;
    /// tests may disable to avoid emitting synthetic slow-test lines to an outer test runner).
    pub forward_output: bool,
}

#[derive(Debug, PartialEq, Eq)]
pub enum RunOutcome {
    Exit(i32),
    Bumped,
    Cancelled,
    TimedOut(TimeoutReport),
}

/// Run a command; if `marker` appears, send SIGTERM (30s grace -> SIGKILL) and return `Bumped`.
pub fn run_bumpable(
    argv: &[String],
    env: &HashMap<String, String>,
    marker: Option<&Path>,
) -> Result<RunOutcome> {
    run_supervised(argv, env, marker, None)
}

/// Run a command with optional bump-marker, wall-clock timeout, and hung-test watchdog.
pub fn run_supervised(
    argv: &[String],
    env: &HashMap<String, String>,
    marker: Option<&Path>,
    watchdog: Option<&WatchdogConfig>,
) -> Result<RunOutcome> {
    let (outcome, _failed_tests) = run_supervised_with_tests(argv, env, marker, watchdog)?;
    Ok(outcome)
}

/// Like [`run_supervised`], also returning bounded failing test names observed on stdout/stderr/logs.
pub fn run_supervised_with_tests(
    argv: &[String],
    env: &HashMap<String, String>,
    marker: Option<&Path>,
    watchdog: Option<&WatchdogConfig>,
) -> Result<(RunOutcome, Vec<String>)> {
    let (outcome, failed_tests, _nix) = supervise(argv, env, marker, watchdog, None, &mut None)?;
    Ok((outcome, failed_tests))
}

fn supervise(
    argv: &[String],
    env: &HashMap<String, String>,
    marker: Option<&Path>,
    watchdog: Option<&WatchdogConfig>,
    nix_cfg: Option<&NixTelemetryConfig>,
    peak: &mut Option<u64>,
) -> Result<(RunOutcome, Vec<String>, NixRunTelemetry)> {
    if argv.is_empty() {
        bail!("Empty gate command");
    }
    let Some(cfg) = watchdog else {
        return Ok((
            run_inherited(argv, env, marker)?,
            Vec::new(),
            NixRunTelemetry::default(),
        ));
    };

    let cgroup_dir = nix_cfg
        .and_then(|n| n.client_cgroup_override.clone())
        .or_else(|| cfg.payload_unit.as_deref().map(user_app_cgroup_dir));
    let mut nix_sampler = nix_cfg.and_then(|n| {
        n.nix_daemon_cgroup
            .clone()
            .map(|dir| NixDaemonSampler::new(dir, n.exclusive))
    });
    // Baseline sample immediately before spawning so resting daemon memory is separated from work.
    if let Some(ref mut sampler) = nix_sampler {
        sampler.sample(cgroup_dir.as_deref());
    }

    let own_pgroup = cfg.payload_unit.is_none();
    let mut cmd = Command::new(&argv[0]);
    cmd.args(&argv[1..])
        .env_clear()
        .envs(env)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    if own_pgroup {
        // Isolate non-systemd children in their own process group so termination cleans
        // up subshells and releases stdout/stderr pipes cleanly.
        // SAFETY: `setpgid(0, 0)` is async-signal-safe.
        unsafe {
            cmd.pre_exec(|| {
                libc::setpgid(0, 0);
                Ok(())
            });
        }
    }
    let mut child = cmd
        .spawn()
        .with_context(|| format!("spawning {}", argv[0]))?;

    let started = Instant::now();
    let started_sys = SystemTime::now();
    let detector = Arc::new(Mutex::new(HungTestDetector::new(started)));
    let nix_observer = Arc::new(Mutex::new(NixBuildObserver::new()));
    let stdout_done = child.stdout.take().map(|pipe| {
        spawn_pipe_forwarder(
            pipe,
            false,
            cfg.forward_output,
            Arc::clone(&detector),
            Arc::clone(&nix_observer),
        )
    });
    let stderr_done = child.stderr.take().map(|pipe| {
        spawn_pipe_forwarder(
            pipe,
            true,
            cfg.forward_output,
            Arc::clone(&detector),
            Arc::clone(&nix_observer),
        )
    });

    let mut log_follower = RedirectedLogFollower::new(started_sys);

    let mut events = crate::events::Events::child(&child);
    if let Some(dir) = marker.and_then(Path::parent) {
        events.watch(dir);
    }
    let mut last_log_poll = started;
    let mut last_hung_check = started;

    let mut sampled = started - Duration::from_secs(1);
    let outcome = loop {
        // The transient cgroup may disappear immediately upon process exit.
        if sampled.elapsed() >= Duration::from_secs(1) {
            sampled = Instant::now();
            if let Some(dir) = &cgroup_dir
                && let Ok(raw) = std::fs::read_to_string(dir.join("memory.peak"))
                && let Ok(value) = raw.trim().parse::<u64>()
                && value > 0
            {
                *peak = Some(peak.unwrap_or_default().max(value));
            }
            if let Some(ref mut sampler) = nix_sampler {
                sampler.sample(cgroup_dir.as_deref());
            }
        }
        if STOPPING.load(Ordering::SeqCst) {
            stop_supervised(
                &mut child,
                cfg.payload_unit.as_deref(),
                own_pgroup,
                Duration::from_secs(5),
            );
            break RunOutcome::Cancelled;
        }
        if let Some(status) = child.try_wait()? {
            let code = status
                .code()
                .unwrap_or_else(|| 128 + status.signal().unwrap_or(1));
            break RunOutcome::Exit(code);
        }
        let now = Instant::now();
        if let Some(marker_path) = marker
            && marker_path.exists()
        {
            let _ = std::fs::remove_file(marker_path);
            stop_supervised(
                &mut child,
                cfg.payload_unit.as_deref(),
                own_pgroup,
                Duration::from_secs(30),
            );
            break RunOutcome::Bumped;
        }
        if let Some(limit) = cfg.wall_timeout
            && now.saturating_duration_since(started) >= limit
        {
            let diagnostics = cgroup_dir
                .as_deref()
                .map(cgroup_diagnostics)
                .unwrap_or_default();
            stop_supervised(
                &mut child,
                cfg.payload_unit.as_deref(),
                own_pgroup,
                Duration::from_secs(5),
            );
            break RunOutcome::TimedOut(TimeoutReport {
                kind: TimeoutKind::WallClock,
                elapsed_secs: now.saturating_duration_since(started).as_secs(),
                limit_secs: limit.as_secs(),
                diagnostics,
            });
        }
        if let Some(grace) = cfg.hung_test_timeout {
            let poll_interval =
                (grace / 4).clamp(Duration::from_millis(250), Duration::from_secs(5));
            if let Some(ref cg) = cgroup_dir
                && now.saturating_duration_since(last_log_poll) >= poll_interval
            {
                last_log_poll = now;
                flush_redirected_logs(cg, &mut log_follower, &detector, now);
            }
            if now.saturating_duration_since(last_hung_check) >= Duration::from_millis(250) {
                last_hung_check = now;
                let mut alert = detector
                    .lock()
                    .ok()
                    .and_then(|det| det.check_hung(now, grace));
                // Final redirected-log flush right before killing so recent log writes are never missed.
                if alert.is_some()
                    && let Some(ref cg) = cgroup_dir
                {
                    let flush_now = Instant::now();
                    last_log_poll = flush_now;
                    flush_redirected_logs(cg, &mut log_follower, &detector, flush_now);
                    alert = detector
                        .lock()
                        .ok()
                        .and_then(|det| det.check_hung(flush_now, grace));
                }
                if let Some(alert) = alert {
                    let diagnostics = cgroup_dir
                        .as_deref()
                        .map(cgroup_diagnostics)
                        .unwrap_or_default();
                    stop_supervised(
                        &mut child,
                        cfg.payload_unit.as_deref(),
                        own_pgroup,
                        Duration::from_secs(5),
                    );
                    break RunOutcome::TimedOut(TimeoutReport {
                        kind: TimeoutKind::HungTest(alert.tests),
                        elapsed_secs: now.saturating_duration_since(started).as_secs(),
                        limit_secs: grace.as_secs(),
                        diagnostics,
                    });
                }
            }
        }
        let mut next = sampled + Duration::from_secs(1);
        if cfg.hung_test_timeout.is_some() {
            next = next.min(last_hung_check + Duration::from_millis(250));
        }
        if let Some(timeout) = cfg.wall_timeout {
            next = next.min(started.checked_add(timeout).unwrap_or(next));
        }
        events.wait(next.saturating_duration_since(Instant::now()));
    };

    // Take a final sample on exit so short (<1s) Nix builds still capture post-run state.
    if let Some(ref mut sampler) = nix_sampler {
        sampler.sample(cgroup_dir.as_deref());
    }

    if let Some((rx, handle)) = stdout_done {
        join_bounded(rx, handle, Duration::from_secs(2));
    }
    if let Some((rx, handle)) = stderr_done {
        join_bounded(rx, handle, Duration::from_secs(2));
    }
    let failed_tests = detector
        .lock()
        .map(|det| det.failed_tests())
        .unwrap_or_default();
    let invoked_nix = nix_cfg.is_some_and(|n| n.command_invokes_nix);
    let build = nix_observer
        .lock()
        .ok()
        .and_then(|mut obs| obs.finish(invoked_nix));
    let daemon = if invoked_nix || build.is_some() {
        nix_sampler.and_then(NixDaemonSampler::finish)
    } else {
        None
    };
    Ok((outcome, failed_tests, NixRunTelemetry { daemon, build }))
}

fn flush_redirected_logs(
    cgroup_dir: &Path,
    log_follower: &mut RedirectedLogFollower,
    detector: &Mutex<HungTestDetector>,
    now: Instant,
) {
    // Perform /proc and regular-file I/O outside the detector mutex.
    let (chunks, evicted) = log_follower.poll_cgroup_chunks(cgroup_dir);
    if chunks.is_empty() && evicted.is_empty() {
        return;
    }
    if let Ok(mut det) = detector.lock() {
        for id in evicted {
            det.evict_stream(id);
        }
        for (id, buf) in chunks {
            det.feed_stream(id, &buf, now);
        }
    }
}

fn join_bounded(
    done_rx: std::sync::mpsc::Receiver<()>,
    handle: std::thread::JoinHandle<()>,
    timeout: Duration,
) {
    if done_rx.recv_timeout(timeout).is_ok() {
        let _ = handle.join();
    }
    // Otherwise detach so a stalled downstream pipe can never block cgroup/lock cleanup.
}

fn run_inherited(
    argv: &[String],
    env: &HashMap<String, String>,
    marker: Option<&Path>,
) -> Result<RunOutcome> {
    let mut child = Command::new(&argv[0])
        .args(&argv[1..])
        .env_clear()
        .envs(env)
        .spawn()
        .with_context(|| format!("spawning {}", argv[0]))?;

    let mut events = crate::events::Events::child(&child);
    if let Some(dir) = marker.and_then(Path::parent) {
        events.watch(dir);
    }
    loop {
        if STOPPING.load(Ordering::SeqCst) {
            terminate_child(&mut child, Duration::from_secs(5), false);
            return Ok(RunOutcome::Cancelled);
        }
        if let Some(status) = child.try_wait()? {
            let code = status
                .code()
                .unwrap_or_else(|| 128 + status.signal().unwrap_or(1));
            return Ok(RunOutcome::Exit(code));
        }
        if let Some(marker_path) = marker
            && marker_path.exists()
        {
            let _ = std::fs::remove_file(marker_path);
            terminate_child(&mut child, Duration::from_secs(30), false);
            return Ok(RunOutcome::Bumped);
        }
        events.wait(Duration::from_secs(1));
    }
}

fn spawn_pipe_forwarder<R: Read + Send + 'static>(
    mut reader: R,
    to_stderr: bool,
    forward_output: bool,
    detector: Arc<Mutex<HungTestDetector>>,
    nix_observer: Arc<Mutex<NixBuildObserver>>,
) -> (std::sync::mpsc::Receiver<()>, std::thread::JoinHandle<()>) {
    let (done_tx, done_rx) = std::sync::mpsc::channel();
    let handle = std::thread::spawn(move || {
        let stream_id = if to_stderr {
            STREAM_STDERR
        } else {
            STREAM_STDOUT
        };
        let mut buf = [0u8; 8192];
        let mut write_open = forward_output;
        loop {
            match reader.read(&mut buf) {
                Ok(0) => break,
                Ok(n) => {
                    let chunk = &buf[..n];
                    if let Ok(mut det) = detector.lock() {
                        det.feed_stream(stream_id, chunk, Instant::now());
                    }
                    if let Ok(mut obs) = nix_observer.lock() {
                        obs.feed_chunk(to_stderr, chunk);
                    }
                    if write_open {
                        let res = if to_stderr {
                            let mut err = std::io::stderr().lock();
                            err.write_all(chunk).and_then(|()| err.flush())
                        } else {
                            let mut out = std::io::stdout().lock();
                            out.write_all(chunk).and_then(|()| out.flush())
                        };
                        if res.is_err() {
                            write_open = false;
                        }
                    }
                }
                Err(err) if err.kind() == std::io::ErrorKind::Interrupted => continue,
                Err(_) => break,
            }
        }
        let _ = done_tx.send(());
    });
    (done_rx, handle)
}

fn stop_supervised(
    child: &mut std::process::Child,
    payload_unit: Option<&str>,
    own_pgroup: bool,
    grace: Duration,
) {
    if let Some(unit) = payload_unit {
        stop_unit(unit);
    }
    terminate_child(child, grace, own_pgroup);
}

fn terminate_child(child: &mut std::process::Child, grace: Duration, own_pgroup: bool) {
    let pid = child.id() as libc::pid_t;
    let target = if own_pgroup { -pid } else { pid };
    // SAFETY: sending SIGTERM to the live child PID or process group we own.
    unsafe {
        libc::kill(target, libc::SIGTERM);
    }
    let events = crate::events::Events::child(child);
    let deadline = Instant::now() + grace;
    while Instant::now() < deadline {
        if let Ok(Some(_)) = child.try_wait() {
            return;
        }
        events.wait(deadline.saturating_duration_since(Instant::now()));
    }
    if own_pgroup {
        // SAFETY: sending SIGKILL to the process group we created via `setpgid(0, 0)`.
        unsafe {
            libc::kill(-pid, libc::SIGKILL);
        }
    }
    let _ = child.kill();
    let _ = child.wait();
}

/// Format the detail second line for `--queue`.
pub fn detail(item: &GateAdmission, reason: Option<&str>) -> Option<String> {
    fn non_empty(val: Option<&str>) -> Option<&str> {
        val.filter(|s| !s.is_empty())
    }
    let mut parts: Vec<String> = Vec::new();
    if let Some(what) =
        non_empty(item.label.as_deref()).or_else(|| non_empty(item.command.as_deref()))
    {
        parts.push(what.to_string());
    }
    if let Some(where_) =
        non_empty(item.branch.as_deref()).or_else(|| non_empty(item.cwd.as_deref()))
    {
        parts.push(where_.to_string());
    }
    if let Some(caller) = non_empty(item.caller.as_deref()) {
        parts.push(caller.to_string());
    }
    if let Some(why) = reason.filter(|s| !s.is_empty()) {
        parts.push(format!("waits: {why}"));
    }
    if parts.is_empty() {
        None
    } else {
        Some(format!("      {}", parts.join("  ")))
    }
}

pub type TicketList = Vec<(PathBuf, GateTicket)>;

/// Live tickets checked under `pool.lock`; fallback to unchecked read if mutex stays busy.
pub fn queued_tickets(directory: &Path, wait_duration: Duration) -> (TicketList, bool) {
    if !directory.exists() {
        return (Vec::new(), true);
    }
    if let Ok(mutex) = OpenOptions::new()
        .create(true)
        .append(true)
        .open(directory.join("pool.lock"))
    {
        let deadline = Instant::now() + wait_duration;
        loop {
            match flock_ex_nb(&mutex) {
                Ok(true) => return (waiting(directory), true),
                Ok(false) => {
                    if Instant::now() >= deadline {
                        break;
                    }
                    std::thread::sleep(Duration::from_millis(50));
                }
                Err(_) => break,
            }
        }
    }

    let mut unchecked = Vec::new();
    if let Ok(entries) = std::fs::read_dir(directory) {
        let mut paths: Vec<PathBuf> = entries
            .filter_map(Result::ok)
            .map(|e| e.path())
            .filter(|p| {
                p.file_name()
                    .and_then(|n| n.to_str())
                    .is_some_and(|n| n.starts_with("wait-") && n.ends_with(".json"))
            })
            .collect();
        paths.sort();
        for path in paths {
            if let Ok(content) = std::fs::read_to_string(&path)
                && let Some(ticket) = GateTicket::from_json_tolerant(&content)
            {
                unchecked.push((path, ticket));
            }
        }
    }
    (unchecked, false)
}

/// Render running claims and waiting tickets in admission order.
pub fn format_queue(home: &Path, policy: &GatePolicy, wait_duration: Duration) -> String {
    let directory = home.join(POOL_DIR);
    let default_priority = policy.default_priority();
    let now = unix_timestamp_f64();
    let mut out = String::new();

    let mut claims: Vec<GateClaim> = Vec::new();
    if let Ok(entries) = std::fs::read_dir(&directory) {
        let mut paths: Vec<PathBuf> = entries
            .filter_map(Result::ok)
            .map(|e| e.path())
            .filter(|p| {
                p.file_name()
                    .and_then(|n| n.to_str())
                    .is_some_and(|n| n.starts_with("claim-") && n.ends_with(".json"))
            })
            .collect();
        paths.sort();
        for path in paths {
            if let Ok(content) = std::fs::read_to_string(&path)
                && let Some(claim) = GateClaim::from_json_tolerant(&content)
            {
                claims.push(claim);
            }
        }
    }

    out.push_str(if claims.is_empty() {
        "running: none\n"
    } else {
        "running:\n"
    });
    for item in &claims {
        let project = item.project.as_deref().unwrap_or("None");
        let cls = item
            .admission
            .class
            .as_deref()
            .unwrap_or(&policy.default_class);
        let priority = item.admission.priority.unwrap_or(default_priority);
        let lane = item
            .admission
            .lane
            .unwrap_or(RequestedLane::Exclusive)
            .as_str();
        let mem = item.admission.mem_gb;
        let jobs = item.admission.jobs;
        let bumpable = if item.admission.bumpable.unwrap_or(false) {
            ", bumpable"
        } else {
            ""
        };
        let running = match item.admitted_at {
            Some(since) => {
                let mut s = format!("  running {:.0} min", (now - since) / 60.0);
                if let Some(limit) = item.admission.timeout_seconds {
                    s.push_str(&format!(" (limit {})", format_duration(limit)));
                }
                s
            }
            None => String::new(),
        };
        out.push_str(&format!(
            "  {project}  class={cls}  priority={priority}  lane={lane}  {mem} GiB, {jobs} jobs{bumpable}{running}\n"
        ));
        if let Some(line) = detail(&item.admission, None) {
            out.push_str(&line);
            out.push('\n');
        }
    }

    let (mut tickets, checked) = queued_tickets(&directory, wait_duration);
    tickets.sort_by_key(|(path, item)| turn(Some(path), item, default_priority));
    out.push_str(if tickets.is_empty() {
        "waiting: none\n"
    } else {
        "waiting:\n"
    });
    if !checked {
        out.push_str(&format!(
            "  (not checked: the pool mutex stayed busy for {QUEUE_MUTEX_SECONDS} s; some tickets may belong to stopped gates)\n"
        ));
    }
    let reasons = if tickets.is_empty() {
        HashMap::new()
    } else {
        history::wait_reasons(home, Some(now))
    };
    for (_path, item) in &tickets {
        let project = item.project.as_deref().unwrap_or("None");
        let cls = item
            .admission
            .class
            .as_deref()
            .unwrap_or(&policy.default_class);
        let priority = item.admission.priority.unwrap_or(default_priority);
        let lane = item
            .admission
            .lane
            .unwrap_or(RequestedLane::Exclusive)
            .as_str();
        let queued_at = item.queued_at.unwrap_or(now);
        let minutes = (now - queued_at) / 60.0;
        out.push_str(&format!(
            "  {project}  class={cls}  priority={priority}  lane={lane}  waiting {minutes:.0} min\n"
        ));
        let owner = item.admission.owner.as_deref();
        let reason = owner.and_then(|o| reasons.get(o)).map(String::as_str);
        if let Some(line) = detail(&item.admission, reason) {
            out.push_str(&line);
            out.push('\n');
        }
    }
    out
}

#[derive(Debug, Default)]
struct GateArgs {
    project: Option<String>,
    memory_gb: Option<i64>,
    jobs: Option<i64>,
    exclusive: bool,
    background: bool,
    isolated: bool,
    project_fixtures: bool,
    unit: Option<String>,
    gate_class: Option<String>,
    label: Option<String>,
    timeout_seconds: Option<u64>,
    hung_test_seconds: Option<Option<u64>>,
    queue: bool,
    worker: bool,
    caller_unit: Option<String>,
    command: Vec<String>,
}

#[derive(Debug)]
enum ParseError {
    Help,
    Usage(String),
}

fn print_gate_help() {
    println!(
        "Usage: lab-gate [--project OWNER/REPO] [--memory-gb N] [--jobs N] [--exclusive] [--background] [--isolated | --project-fixtures] [--timeout DURATION] [--hung-test-timeout DURATION|off] [--unit UNIT] [--class CLASS] [--label LABEL] [--queue] -- COMMAND [ARG...]\n\
         \n\
         Run a gate in the shared builder pool. A gate starts whenever live host RAM\n\
         (MemAvailable, keeping a {OS_FLOOR_GB} GiB OS floor) covers its --memory-gb budget.\n\
         Gates collide only on a shared worktree or target directory; --isolated is implied.\n\
         --exclusive is opt-in and claims the whole host. --background needs --memory-gb.\n\
         Wall-clock and hung-test timeouts default from /etc/order-up/gate-policy.toml (30m ordinary, 90m exclusive, 5m hung-test grace)."
    );
}

fn parse_gate_args(args: &[String]) -> std::result::Result<GateArgs, ParseError> {
    let mut parsed = GateArgs::default();
    let mut i = 0;
    while i < args.len() {
        let arg = &args[i];
        if arg == "--" {
            parsed.command = args[i + 1..].to_vec();
            break;
        }
        if arg == "-h" || arg == "--help" {
            return Err(ParseError::Help);
        }
        if !arg.starts_with('-') {
            parsed.command = args[i..].to_vec();
            break;
        }
        let (flag, inline_val) = match arg.split_once('=') {
            Some((k, v)) => (k, Some(v)),
            None => (arg.as_str(), None),
        };
        let next_val = |idx: &mut usize| -> std::result::Result<String, ParseError> {
            if let Some(v) = inline_val {
                Ok(v.to_string())
            } else {
                *idx += 1;
                args.get(*idx)
                    .cloned()
                    .ok_or_else(|| ParseError::Usage(format!("Option {flag} requires a value")))
            }
        };
        match flag {
            "--project" => parsed.project = Some(next_val(&mut i)?),
            "--memory-gb" => {
                let raw = next_val(&mut i)?;
                let val = raw
                    .parse::<i64>()
                    .map_err(|_| ParseError::Usage(format!("Invalid --memory-gb value: {raw}")))?;
                parsed.memory_gb = Some(val);
            }
            "--jobs" => {
                let raw = next_val(&mut i)?;
                parsed.jobs = Some(
                    raw.parse::<i64>()
                        .map_err(|_| ParseError::Usage(format!("Invalid --jobs value: {raw}")))?,
                );
            }
            "--exclusive" => parsed.exclusive = true,
            "--background" => parsed.background = true,
            "--isolated" => parsed.isolated = true,
            "--project-fixtures" => parsed.project_fixtures = true,
            "--unit" => parsed.unit = Some(next_val(&mut i)?),
            "--class" => parsed.gate_class = Some(next_val(&mut i)?),
            "--label" => parsed.label = Some(next_val(&mut i)?),
            "--timeout" => {
                let raw = next_val(&mut i)?;
                let secs = parse_duration_seconds(&raw)
                    .map_err(|e| ParseError::Usage(format!("Invalid --timeout value: {e}")))?;
                parsed.timeout_seconds = Some(secs);
            }
            "--hung-test-timeout" => {
                let raw = next_val(&mut i)?;
                let secs = parse_optional_duration_seconds(&raw).map_err(|e| {
                    ParseError::Usage(format!("Invalid --hung-test-timeout value: {e}"))
                })?;
                parsed.hung_test_seconds = Some(secs);
            }
            "--queue" => parsed.queue = true,
            "--worker" => parsed.worker = true,
            "--caller-unit" => parsed.caller_unit = Some(next_val(&mut i)?),
            other => {
                return Err(ParseError::Usage(format!("Unrecognized argument: {other}")));
            }
        }
        i += 1;
    }

    if parsed.isolated && parsed.project_fixtures {
        return Err(ParseError::Usage(
            "argument --project-fixtures: not allowed with argument --isolated".to_string(),
        ));
    }
    Ok(parsed)
}

enum GateExit {
    Code(i32),
    UsageError(String),
    Cancelled,
}

fn run_gate_inner(raw_args: &[String]) -> Result<GateExit> {
    let args = match parse_gate_args(raw_args) {
        Ok(a) => a,
        Err(ParseError::Help) => {
            print_gate_help();
            return Ok(GateExit::Code(0));
        }
        Err(ParseError::Usage(msg)) => return Ok(GateExit::UsageError(msg)),
    };

    let home = home_dir()?;
    if args.queue {
        let policy = load_policy(None, false)?;
        print!(
            "{}",
            format_queue(&home, &policy, Duration::from_secs(QUEUE_MUTEX_SECONDS))
        );
        return Ok(GateExit::Code(0));
    }

    let project_trimmed = args
        .project
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty());
    if args.command.is_empty()
        || project_trimmed.is_none()
        || args.jobs.is_some_and(|n| n < 1)
        || args.memory_gb.is_some_and(|m| m < 1)
    {
        return Ok(GateExit::UsageError(
            "Provide a project, command, and positive budgets".to_string(),
        ));
    }
    if let Some(ref unit) = args.unit
        && !is_valid_gate_unit(unit)
    {
        return Ok(GateExit::UsageError(
            "Unit must be lab-gate-NAME.service".to_string(),
        ));
    }
    let project = project_trimmed.unwrap().to_lowercase();
    if args.worker && args.unit.is_none() {
        return Ok(GateExit::UsageError(
            "Worker mode requires its owning systemd unit".to_string(),
        ));
    }
    if args.background && (args.exclusive || args.memory_gb.is_none()) {
        return Ok(GateExit::UsageError(
            "--background requires --memory-gb and cannot be exclusive".to_string(),
        ));
    }
    if !args.worker && inside_gate() {
        return Ok(GateExit::UsageError(
            "Nested gate admission would deadlock; run the command within the existing gate"
                .to_string(),
        ));
    }

    ensure_released()?;
    let (cores, total) = host_resources();
    let (pool_mem, _) = pool_budget(cores, total, OS_FLOOR_GB);
    let memory = args
        .memory_gb
        .map(|m| (m as usize).min(pool_mem))
        .unwrap_or(pool_mem);
    let jobs = args
        .jobs
        .map(|n| (n as usize).min(cores))
        .unwrap_or_else(|| {
            let budget = if args.exclusive {
                pool_mem
            } else {
                args.memory_gb
                    .map_or(crate::slots::DEFAULT_UNMEASURED_MEMORY_GB, |m| m as usize)
            };
            crate::slots::default_jobs(cores, pool_mem, budget)
        });
    let stage = StageContract {
        mem_per_shard_gb: args.memory_gb.map(|m| m as usize),
        jobs_per_shard: Some(jobs),
        ..Default::default()
    };
    // `--exclusive` is opt-in; unmeasured commands share the host by live RAM.
    let requested_lane = RequestedLane::from_cli_flags(args.exclusive, args.background);

    let cwd = std::env::current_dir()?;
    let env_map: HashMap<String, String> = std::env::vars().collect();
    // Always lock only this worktree and target directory so unrelated checkouts
    // never serialize. `CARGO_TARGET_DIR` is exported only on explicit request.
    let (lock_keys, resolved_target) =
        resource_paths(&cwd, &env_map, &project, args.project_fixtures);
    let target = (args.isolated || args.project_fixtures).then_some(resolved_target);

    let mut admission = gate_admission(&stage, requested_lane, Some((cores, total)), &lock_keys)?;

    let caller = args.caller_unit.clone().or_else(|| {
        if args.worker {
            None
        } else {
            caller_unit(Path::new("/proc/self/cgroup"))
        }
    });
    let policy = load_policy(None, false)?;
    let classification = classify(
        &policy,
        &project,
        &args.command,
        caller.as_deref(),
        args.gate_class.as_deref(),
    )?;

    if !args.worker {
        let unit = args
            .unit
            .clone()
            .unwrap_or_else(|| format!("lab-gate-{}.service", Uuid::new_v4().simple()));
        let exe = std::env::current_exe().context("resolving current executable")?;
        let mut worker: Vec<String> = vec![
            exe.to_string_lossy().into_owned(),
            "gate".to_string(),
            "--worker".to_string(),
        ];
        if caller.is_some() && args.caller_unit.is_none() {
            worker.push("--caller-unit".to_string());
            worker.push(caller.clone().unwrap());
        }
        if args.unit.is_none() {
            worker.push("--unit".to_string());
            worker.push(unit.clone());
        }
        worker.extend(raw_args.iter().cloned());

        let bus_env = user_systemd_env(None);
        let launcher = unit_command(
            &worker,
            (1, memory, jobs),
            &unit,
            None,
            true,
            Some(&bus_env),
            None,
            0,
        )?;

        let outcome = run_bumpable(&launcher, &bus_env, None);
        stop_unit(&unit);
        return match outcome? {
            RunOutcome::Exit(code) => Ok(GateExit::Code(code)),
            RunOutcome::Cancelled => Ok(GateExit::Cancelled),
            RunOutcome::Bumped => Ok(GateExit::Code(75)),
            RunOutcome::TimedOut(_) => Ok(GateExit::Code(TIMEOUT_EXIT_CODE)),
        };
    }

    let owner_unit = args.unit.clone().unwrap();
    let about = history::describe(
        &args.command,
        &cwd,
        &env_map,
        caller.as_deref(),
        args.label.as_deref(),
    );

    let lane = admission
        .lane
        .unwrap_or(RequestedLane::Exclusive)
        .as_str()
        .to_string();
    let timeout_secs =
        policy.resolve_runtime_limit_seconds(&classification.class, &lane, args.timeout_seconds);
    let hung_test_secs = match args.hung_test_seconds {
        Some(explicit) => explicit,
        None => policy.hung_test_seconds(),
    };

    classification.apply_to(&mut admission);
    admission.owner = Some(owner_unit.clone());
    admission.timeout_seconds = Some(timeout_secs);
    admission.apply_description(&about);

    crate::forecast::annotate(&home, unix_timestamp_f64(), &project, &mut admission);
    if let Some(advice) = admission.forecast.memory_advice.as_deref() {
        eprintln!("lab-gate: {project}: {advice}");
    }
    let gate_fields = admission.clone();
    let marker = if classification.bumpable {
        Some(bump_marker(&home, &owner_unit))
    } else {
        None
    };
    let order = monotonic_ns();

    let mut during = GateLifecyclePhase::Queued;
    let worker_res: Result<GateExit> = (|| {
        loop {
            if STOPPING.load(Ordering::SeqCst) {
                return Ok(GateExit::Cancelled);
            }
            let request = gate_request(&home, &project, Some(&admission), Some(order))?;
            println!(
                "lab-gate: {project}: queued as {} ({})",
                classification.class,
                request.file_name()
            );
            let _ = std::io::stdout().flush();

            history::record(
                &home,
                &owner_unit,
                GateHistoryEvent::Queued(Box::new(QueuedEvent {
                    ticket: Some(request.file_name()),
                    project: Some(project.clone()),
                    admission: admission.without_owner(),
                })),
            );

            let mut changes = crate::events::Events::default();
            changes.watch(&home.join(POOL_DIR));
            let mut asked = false;
            let mut reason: Option<String> = None;

            loop {
                if STOPPING.load(Ordering::SeqCst) {
                    return Ok(GateExit::Cancelled);
                }
                ensure_released()?;
                let budget = match gate_budget(
                    &home,
                    &stage,
                    &project,
                    requested_lane,
                    None,
                    Some(request.path()),
                    &lock_keys,
                    Some(&gate_fields),
                ) {
                    Ok(guard) => guard,
                    Err(AdmitError::BumpRequested(msg)) => {
                        if !asked {
                            println!("lab-gate: {project}: {msg}");
                            let _ = std::io::stdout().flush();
                            asked = true;
                        }
                        if reason.as_deref() != Some(msg.as_str()) {
                            reason = Some(msg.clone());
                            history::record(
                                &home,
                                &owner_unit,
                                GateHistoryEvent::Waiting(WaitingEvent { reason: msg }),
                            );
                        }
                        changes.wait(Duration::from_secs(1));
                        continue;
                    }
                    Err(AdmitError::Blocked(msg)) => {
                        if reason.as_deref() != Some(msg.as_str()) {
                            reason = Some(msg.clone());
                            history::record(
                                &home,
                                &owner_unit,
                                GateHistoryEvent::Waiting(WaitingEvent { reason: msg }),
                            );
                        }
                        changes.wait(Duration::from_secs(1));
                        continue;
                    }
                    Err(AdmitError::Fatal(err)) => return Err(err),
                };

                ensure_released()?;
                let (_, mem, width_raw) = budget.shape;
                let width = jobs.min(width_raw);
                let mut child_env = env_map.clone();
                child_env.insert("CARGO_BUILD_JOBS".to_string(), width.to_string());
                child_env.insert("RUST_TEST_THREADS".to_string(), width.to_string());
                child_env.insert("NEXTEST_TEST_THREADS".to_string(), width.to_string());
                child_env.insert("HOST_JOBS_MEMORY_GB".to_string(), mem.to_string());
                if let Some(ref tgt) = target {
                    child_env.insert("CARGO_TARGET_DIR".to_string(), tgt.clone());
                }
                let child_env = user_systemd_env(Some(&child_env));

                let swap_max_gb = swap_max_gb_for_command(&lane, &args.command);
                if swap_max_gb > 0 {
                    println!(
                        "lab-gate: {project}: {mem} GiB (+{swap_max_gb} GiB swap), {width} jobs (timeout {})",
                        format_duration(timeout_secs)
                    );
                } else {
                    println!(
                        "lab-gate: {project}: {mem} GiB, {width} jobs (timeout {})",
                        format_duration(timeout_secs)
                    );
                }
                let _ = std::io::stdout().flush();
                history::record(
                    &home,
                    &owner_unit,
                    GateHistoryEvent::Admitted(AdmittedEvent {
                        mem_gb: Some(mem),
                        swap_max_gb: (swap_max_gb > 0).then_some(swap_max_gb),
                        jobs: Some(width),
                        timeout_seconds: Some(timeout_secs),
                    }),
                );

                during = GateLifecyclePhase::Running;
                if let Some(ref marker_path) = marker {
                    let _ = std::fs::remove_file(marker_path);
                }

                let mut peak = None;
                let (outcome, failed_tests, nix_telemetry, payload_unit) = {
                    let bounded = BoundedCommand::new(
                        &args.command,
                        Some((1, memory, width)),
                        Some(&owner_unit),
                        Some(&child_env),
                        Some(timeout_secs.saturating_add(30)),
                        swap_max_gb,
                    )?;
                    let payload_unit = bounded.unit().map(str::to_string);
                    let watchdog = WatchdogConfig {
                        wall_timeout: Some(Duration::from_secs(timeout_secs)),
                        hung_test_timeout: hung_test_secs.map(Duration::from_secs),
                        payload_unit: payload_unit.clone(),
                        forward_output: true,
                    };
                    let nix_cfg = NixTelemetryConfig {
                        nix_daemon_cgroup: default_nix_daemon_cgroup(),
                        client_cgroup_override: None,
                        command_invokes_nix: command_invokes_nix(&args.command),
                        exclusive: admission.lane.unwrap_or(RequestedLane::Exclusive)
                            == RequestedLane::Exclusive,
                    };
                    let (outcome, failed_tests, nix_telemetry) = supervise(
                        bounded.argv(),
                        &child_env,
                        marker.as_deref(),
                        Some(&watchdog),
                        Some(&nix_cfg),
                        &mut peak,
                    )?;
                    (outcome, failed_tests, nix_telemetry, payload_unit)
                };

                match outcome {
                    RunOutcome::Exit(code) => {
                        if code != 0
                            && let Some(ref unit) = payload_unit
                            && let Some(oom) = detect_unit_oom_kill(unit, &child_env)
                        {
                            let summary =
                                format_oom_kill_summary(mem, swap_max_gb, oom.peak.as_deref());
                            eprintln!("lab-gate: {project}: {summary}");
                            let _ = std::io::stderr().flush();
                            history::record(
                                &home,
                                &owner_unit,
                                GateHistoryEvent::Finished(FinishedEvent {
                                    exit: Some(OOM_EXIT_CODE),
                                    memory_peak_bytes: peak,
                                    oom_killed: Some(true),
                                    memory_limit_gb: Some(mem),
                                    oom_reason: Some(summary),
                                    failed_tests,
                                    nix_daemon: nix_telemetry.daemon,
                                    nix_build: nix_telemetry.build,
                                    ..Default::default()
                                }),
                            );
                            return Ok(GateExit::Code(OOM_EXIT_CODE));
                        }
                        history::record(
                            &home,
                            &owner_unit,
                            GateHistoryEvent::Finished(FinishedEvent {
                                exit: Some(code),
                                memory_peak_bytes: peak,
                                failed_tests: if code != 0 { failed_tests } else { Vec::new() },
                                nix_daemon: nix_telemetry.daemon,
                                nix_build: nix_telemetry.build,
                                ..Default::default()
                            }),
                        );
                        return Ok(GateExit::Code(code));
                    }
                    RunOutcome::TimedOut(report) => {
                        let (kind_str, summary, hung_tests) = match &report.kind {
                            TimeoutKind::WallClock => (
                                "wall_clock",
                                format!(
                                    "timed out after {} (limit {}); stopped hung job",
                                    format_duration(report.elapsed_secs),
                                    format_duration(report.limit_secs)
                                ),
                                Vec::new(),
                            ),
                            TimeoutKind::HungTest(tests) => (
                                "hung_test",
                                format!(
                                    "hung test detected after {} with no progress (elapsed {}): {}",
                                    format_duration(report.limit_secs),
                                    format_duration(report.elapsed_secs),
                                    tests.join(", ")
                                ),
                                tests.clone(),
                            ),
                        };
                        eprintln!("lab-gate: {project}: {summary}");
                        if !report.diagnostics.is_empty() {
                            eprintln!("lab-gate: active cgroup processes at stop:");
                            for line in &report.diagnostics {
                                eprintln!("  {line}");
                            }
                        }
                        let _ = std::io::stderr().flush();

                        history::record(
                            &home,
                            &owner_unit,
                            GateHistoryEvent::Finished(FinishedEvent {
                                exit: Some(TIMEOUT_EXIT_CODE),
                                memory_peak_bytes: peak,
                                timed_out: Some(true),
                                timeout_kind: Some(kind_str.to_string()),
                                timeout_reason: Some(summary),
                                elapsed_s: Some(report.elapsed_secs),
                                limit_s: Some(report.limit_secs),
                                hung_tests,
                                failed_tests,
                                nix_daemon: nix_telemetry.daemon,
                                nix_build: nix_telemetry.build,
                                ..Default::default()
                            }),
                        );
                        return Ok(GateExit::Code(TIMEOUT_EXIT_CODE));
                    }
                    RunOutcome::Cancelled => return Ok(GateExit::Cancelled),
                    RunOutcome::Bumped => {
                        history::record(
                            &home,
                            &owner_unit,
                            GateHistoryEvent::Bumped(BumpedEvent {}),
                        );
                        during = GateLifecyclePhase::Queued;
                        drop(budget);
                        break;
                    }
                }
            }
            drop(request);
            println!(
                "lab-gate: {project}: stopped for a higher-priority request; it runs again from the start once capacity frees"
            );
            let _ = std::io::stdout().flush();
        }
    })();

    match worker_res {
        Ok(GateExit::Cancelled) => {
            history::record(
                &home,
                &owner_unit,
                GateHistoryEvent::Cancelled(CancelledEvent {
                    during: Some(during),
                }),
            );
            Ok(GateExit::Cancelled)
        }
        Err(err) => {
            history::record(
                &home,
                &owner_unit,
                GateHistoryEvent::Error(ErrorEvent {
                    during: Some(during),
                    error: Some(err.to_string()),
                }),
            );
            Err(err)
        }
        other => other,
    }
}

/// CLI entry point for `order-up-gate gate` (and `lab-gate`).
pub fn run_cli(args: &[String]) -> i32 {
    install_signal_handlers();
    match run_gate_inner(args) {
        Ok(GateExit::Code(code)) => code,
        Ok(GateExit::Cancelled) => 130,
        Ok(GateExit::UsageError(msg)) => {
            eprintln!("lab-gate: error: {msg}");
            2
        }
        Err(error) => {
            eprintln!("lab-gate: {error}");
            75
        }
    }
}

/// CLI entry point for `order-up-gate validate-policy [PATH]`.
pub fn run_validate_policy_cli(args: &[String]) -> i32 {
    let path = args.first().map(PathBuf::from);
    match load_policy(path.as_deref(), true) {
        Ok(_) => 0,
        Err(error) => {
            eprintln!("order-up-gate validate-policy: {error}");
            1
        }
    }
}

fn format_oom_kill_summary(mem_gb: usize, swap_max_gb: usize, peak: Option<&str>) -> String {
    let peak_suffix = peak.map(|p| format!("; {p}")).unwrap_or_default();
    let swap_desc = if swap_max_gb == 0 {
        "0".to_string()
    } else {
        format!("{swap_max_gb}G")
    };
    format!(
        "OOM-KILLED inside cgroup (MemoryMax={mem_gb} GiB, MemorySwapMax={swap_desc}{peak_suffix}) — raise --memory-gb (admission follows live host RAM, for ordinary and --background gates); reserve --exclusive for VM gates and Nix evals >12 GiB"
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn caller_unit_extracts_innermost_service_or_scope() {
        let tmp = tempfile::tempdir().unwrap();
        let cg = tmp.path().join("cgroup");
        std::fs::write(
            &cg,
            "0::/system.slice/system-release\\x2dbuild.slice/release-build@abc.service\n",
        )
        .unwrap();
        assert_eq!(
            caller_unit(&cg).as_deref(),
            Some("release-build@abc.service")
        );

        std::fs::write(
            &cg,
            "0::/user.slice/user-1000.slice/user@1000.service/app.slice/lab-job-x.service\n",
        )
        .unwrap();
        assert_eq!(caller_unit(&cg).as_deref(), Some("lab-job-x.service"));
        assert_eq!(caller_unit(&tmp.path().join("missing")), None);
    }

    #[test]
    fn queue_view_formats_running_and_waiting_with_details() {
        let tmp = tempfile::tempdir().unwrap();
        let policy = GatePolicy::default_policy();

        let running = GateAdmission {
            owner: Some("lab-gate-run.service".into()),
            label: Some("tests".into()),
            branch: Some("feat/x".into()),
            caller: Some("lab-job-gate.service".into()),
            ..Default::default()
        };

        let wait_info = GateAdmission {
            owner: Some("lab-gate-wait.service".into()),
            command: Some("cargo clippy".into()),
            cwd: Some("/w/checkout".into()),
            caller: Some("lab-job-lint.service".into()),
            ..Default::default()
        };

        history::record(
            tmp.path(),
            "lab-gate-wait.service",
            GateHistoryEvent::Waiting(WaitingEvent {
                reason: "Waiting for 6 GiB of host RAM".into(),
            }),
        );

        let _claim = gate_budget(
            tmp.path(),
            &StageContract::default(),
            "busy",
            RequestedLane::Exclusive,
            Some(crate::slots::HostMemory::fixed(24, 31, 31)),
            None,
            &[],
            Some(&running),
        )
        .unwrap();
        let _w1 = gate_request(tmp.path(), "other", Some(&wait_info), None).unwrap();
        let _w2 = gate_request(tmp.path(), "old", None, None).unwrap();

        let text = format_queue(tmp.path(), &policy, Duration::from_secs(1));
        let lines: Vec<&str> = text.lines().collect();
        assert_eq!(lines[0], "running:");
        assert!(lines[1].starts_with("  busy  class=normal"));
        assert!(lines[1].ends_with("running 0 min"));
        assert_eq!(lines[2], "      tests  feat/x  lab-job-gate.service");
        assert_eq!(lines[3], "waiting:");
        assert_eq!(
            lines[5],
            "      cargo clippy  /w/checkout  lab-job-lint.service  waits: Waiting for 6 GiB of host RAM"
        );
        assert!(
            lines[6].starts_with("  old  class=normal  priority=0  lane=exclusive  waiting 0 min")
        );
        assert_eq!(lines.len(), 7);
    }

    #[test]
    fn queue_view_falls_back_unchecked_when_mutex_is_busy() {
        let tmp = tempfile::tempdir().unwrap();
        let pool = tmp.path().join(POOL_DIR);
        std::fs::create_dir_all(&pool).unwrap();
        let ticket = pool.join("wait-00000000000000000001-dead.json");
        std::fs::write(&ticket, r#"{"project":"stopped","order":1}"#).unwrap();

        let holder = OpenOptions::new()
            .create(true)
            .append(true)
            .open(pool.join("pool.lock"))
            .unwrap();
        crate::slots::flock_ex(&holder).unwrap();

        let text = format_queue(
            tmp.path(),
            &GatePolicy::default_policy(),
            Duration::from_millis(80),
        );
        assert!(text.contains("  stopped  class=normal"));
        assert!(text.contains("not checked: the pool mutex stayed busy"));
        assert!(ticket.exists(), "fallback must never delete tickets");
    }

    #[test]
    fn run_bumpable_stops_when_marker_appears_and_returns_exit_code_otherwise() {
        let tmp = tempfile::tempdir().unwrap();
        let marker = tmp.path().join("bump-lab-gate-x.service.json");
        let env: HashMap<String, String> = std::env::vars().collect();

        let marker_clone = marker.clone();
        let trigger = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(300));
            std::fs::write(&marker_clone, "{}").unwrap();
        });
        let outcome = run_bumpable(&["sleep".into(), "30".into()], &env, Some(&marker)).unwrap();
        trigger.join().unwrap();
        assert_eq!(outcome, RunOutcome::Bumped);
        assert!(!marker.exists());

        let ok = run_bumpable(
            &["sh".into(), "-c".into(), "exit 3".into()],
            &env,
            Some(&marker),
        )
        .unwrap();
        assert_eq!(ok, RunOutcome::Exit(3));

        let unbumpable =
            run_bumpable(&["sh".into(), "-c".into(), "exit 4".into()], &env, None).unwrap();
        assert_eq!(unbumpable, RunOutcome::Exit(4));
    }

    #[test]
    fn parse_gate_args_rejects_mutually_exclusive_flags() {
        let args: Vec<String> = [
            "--project",
            "o/r",
            "--isolated",
            "--project-fixtures",
            "--",
            "true",
        ]
        .iter()
        .map(|s| (*s).to_string())
        .collect();
        assert!(matches!(parse_gate_args(&args), Err(ParseError::Usage(_))));
    }

    #[test]
    fn parse_gate_args_accepts_and_validates_timeout_flags() {
        let ok: Vec<String> = [
            "--project",
            "o/r",
            "--timeout",
            "20m",
            "--hung-test-timeout",
            "off",
            "--",
            "true",
        ]
        .iter()
        .map(|s| (*s).to_string())
        .collect();
        let parsed = parse_gate_args(&ok).unwrap();
        assert_eq!(parsed.timeout_seconds, Some(1200));
        assert_eq!(parsed.hung_test_seconds, Some(None));

        let bad_timeout: Vec<String> = ["--project", "o/r", "--timeout", "0", "--", "true"]
            .iter()
            .map(|s| (*s).to_string())
            .collect();
        assert!(matches!(
            parse_gate_args(&bad_timeout),
            Err(ParseError::Usage(_))
        ));

        let bad_hung: Vec<String> = [
            "--project",
            "o/r",
            "--hung-test-timeout",
            "bogus",
            "--",
            "true",
        ]
        .iter()
        .map(|s| (*s).to_string())
        .collect();
        assert!(matches!(
            parse_gate_args(&bad_hung),
            Err(ParseError::Usage(_))
        ));
    }

    #[test]
    fn run_supervised_enforces_wall_clock_and_hung_test_watchdogs() {
        let env: HashMap<String, String> = std::env::vars().collect();

        // 1. Wall-clock timeout stops a hung process cleanly.
        let wall_cfg = WatchdogConfig {
            wall_timeout: Some(Duration::from_millis(350)),
            hung_test_timeout: None,
            payload_unit: None,
            forward_output: false,
        };
        let wall_out = run_supervised(
            &["sh".into(), "-c".into(), "sleep 30".into()],
            &env,
            None,
            Some(&wall_cfg),
        )
        .unwrap();
        assert!(
            matches!(
                wall_out,
                RunOutcome::TimedOut(TimeoutReport {
                    kind: TimeoutKind::WallClock,
                    ..
                })
            ),
            "expected WallClock timeout, got {wall_out:?}"
        );

        // 2. Hung-test watchdog catches quiet-mode libtest hang well before wall timeout.
        let hung_cfg = WatchdogConfig {
            wall_timeout: Some(Duration::from_secs(30)),
            hung_test_timeout: Some(Duration::from_millis(500)),
            payload_unit: None,
            forward_output: false,
        };
        let hung_out = run_supervised(
            &[
                "sh".into(),
                "-c".into(),
                "printf '...test suite::stuck_case has been running for over 60 seconds\\n'; sleep 30"
                    .into(),
            ],
            &env,
            None,
            Some(&hung_cfg),
        )
        .unwrap();
        match hung_out {
            RunOutcome::TimedOut(TimeoutReport {
                kind: TimeoutKind::HungTest(tests),
                ..
            }) => assert_eq!(tests, vec!["suite::stuck_case"]),
            other => panic!("expected HungTest timeout, got {other:?}"),
        }

        // 3. Slow test that completes before grace expires succeeds cleanly.
        let slow_ok = run_supervised(
            &[
                "sh".into(),
                "-c".into(),
                "printf 'test suite::slow_ok has been running for over 60 seconds\\n'; sleep 0.15; printf 'test suite::slow_ok ... ok\\n'"
                    .into(),
            ],
            &env,
            None,
            Some(&hung_cfg),
        )
        .unwrap();
        assert_eq!(slow_ok, RunOutcome::Exit(0));
    }

    #[test]
    fn queue_view_shows_timeout_limit_when_present_on_claim() {
        let tmp = tempfile::tempdir().unwrap();
        let policy = GatePolicy::default_policy();
        let fields = GateAdmission {
            owner: Some("lab-gate-lim.service".into()),
            timeout_seconds: Some(1800),
            ..Default::default()
        };
        let _claim = gate_budget(
            tmp.path(),
            &StageContract::default(),
            "timed",
            RequestedLane::Exclusive,
            Some(crate::slots::HostMemory::fixed(24, 31, 31)),
            None,
            &[],
            Some(&fields),
        )
        .unwrap();
        let text = format_queue(tmp.path(), &policy, Duration::from_secs(1));
        assert!(text.contains("(limit 30m)"), "queue output: {text}");
    }

    #[test]
    fn parse_oom_kill_journal_detects_kernel_and_oomd_kills_only() {
        let kernel_log = "\
lab-gate-35a8efd8.service: The kernel OOM killer killed some processes in this unit.
lab-gate-35a8efd8.service: Main process exited, code=killed, status=9/KILL
lab-gate-35a8efd8.service: Failed with result 'oom-kill'.
lab-gate-35a8efd8.service: Consumed 1min 55.145s CPU time over 1min 14.907s wall clock time, 12G memory peak.
";
        assert_eq!(
            parse_oom_kill_journal(kernel_log),
            Some(OomKillReport {
                peak: Some("12G memory peak".to_string())
            })
        );

        let oomd_log =
            "lab-gate-abc.service: Killed by systemd-oomd due to high memory pressure.\n";
        assert_eq!(
            parse_oom_kill_journal(oomd_log),
            Some(OomKillReport { peak: None })
        );

        let normal_fail = "\
lab-gate-abc.service: Main process exited, code=exited, status=1/FAILURE
lab-gate-abc.service: Failed with result 'exit-code'.
lab-gate-abc.service: Consumed 3.2s CPU time over 4.1s wall clock time, 512M memory peak.
";
        assert_eq!(parse_oom_kill_journal(normal_fail), None);

        let summary = format_oom_kill_summary(6, 0, Some("6G memory peak"));
        assert!(summary.contains("MemoryMax=6 GiB, MemorySwapMax=0; 6G memory peak"));
        assert!(summary.contains("--background"));
        assert!(summary.contains("reserve --exclusive for VM gates"));
    }

    #[test]
    fn supervise_captures_nix_daemon_and_build_telemetry_while_ignoring_non_nix_runs() {
        let tmp = tempfile::tempdir().unwrap();
        let daemon = tmp.path().join("nix-daemon.service");
        let client = tmp.path().join("lab-gate-test.service");
        std::fs::create_dir_all(&daemon).unwrap();
        std::fs::create_dir_all(&client).unwrap();

        // Huge lifetime daemon peak must never be reported.
        std::fs::write(daemon.join("memory.peak"), "23469121536\n").unwrap();
        std::fs::write(daemon.join("memory.current"), "50000000\n").unwrap();
        std::fs::write(daemon.join("memory.swap.current"), "1000000\n").unwrap();
        std::fs::write(client.join("memory.current"), "200000000\n").unwrap();
        std::fs::write(client.join("memory.peak"), "4500000000\n").unwrap();

        let env: HashMap<String, String> = std::env::vars().collect();
        let cfg = WatchdogConfig {
            wall_timeout: Some(Duration::from_secs(10)),
            hung_test_timeout: None,
            payload_unit: None,
            forward_output: false,
        };
        let nix_cfg = NixTelemetryConfig {
            nix_daemon_cgroup: Some(daemon.clone()),
            client_cgroup_override: Some(client.clone()),
            command_invokes_nix: true,
            exclusive: true,
        };
        let script = format!(
            "printf 'these 2 derivations will be built:\\nbuilding '\\''/nix/store/aaa-driver.drv'\\''...\\n' >&2; \
             printf '6000000000\\n' > '{}/memory.current'; \
             printf '64000000\\n' > '{}/memory.swap.current'; \
             printf '3000000000\\n' > '{}/memory.current'; \
             sleep 1.15; \
             printf 'building '\\''/nix/store/bbb-vm.drv'\\''...\\n' >&2",
            daemon.display(),
            daemon.display(),
            client.display(),
        );
        let mut peak = None;
        let (outcome, _, telemetry) = supervise(
            &["sh".into(), "-c".into(), script],
            &env,
            None,
            Some(&cfg),
            Some(&nix_cfg),
            &mut peak,
        )
        .unwrap();
        assert_eq!(outcome, RunOutcome::Exit(0));
        assert_eq!(peak, Some(4_500_000_000));
        let daemon_tel = telemetry.daemon.expect("nix_daemon telemetry expected");
        assert_eq!(
            daemon_tel.scope,
            crate::nix_telemetry::NixDaemonScope::SharedDaemonExclusiveGate
        );
        assert_eq!(daemon_tel.memory_baseline_bytes, 50_000_000);
        assert_eq!(daemon_tel.memory_peak_bytes, 6_000_000_000);
        assert_eq!(daemon_tel.swap_baseline_bytes, Some(1_000_000));
        assert_eq!(daemon_tel.swap_peak_bytes, Some(64_000_000));
        assert_eq!(daemon_tel.combined_memory_peak_bytes, Some(9_000_000_000));
        assert!(daemon_tel.sample_count >= 2);

        let build_tel = telemetry.build.expect("nix_build telemetry expected");
        assert_eq!(build_tel.derivations_planned, 2);
        assert_eq!(build_tel.derivations_built, 2);
        assert_eq!(build_tel.paths_fetched_planned, 0);
        assert_eq!(build_tel.paths_copied, 0);
        assert_eq!(
            build_tel.cache_status,
            crate::nix_telemetry::NixCacheStatus::Cold
        );

        // Non-Nix run emits neither nix_daemon nor nix_build telemetry.
        let non_nix_cfg = NixTelemetryConfig {
            nix_daemon_cgroup: Some(daemon),
            client_cgroup_override: Some(client),
            command_invokes_nix: false,
            exclusive: false,
        };
        let mut non_nix_peak = None;
        let (outcome2, _, telemetry2) = supervise(
            &["sh".into(), "-c".into(), "printf 'cargo ok\\n'".into()],
            &env,
            None,
            Some(&cfg),
            Some(&non_nix_cfg),
            &mut non_nix_peak,
        )
        .unwrap();
        assert_eq!(outcome2, RunOutcome::Exit(0));
        assert_eq!(telemetry2, NixRunTelemetry::default());
    }
}
