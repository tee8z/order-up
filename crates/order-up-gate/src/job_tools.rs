//! Agent efficiency tools: `lab-job-run`, `lab-job-wait`, and `paseo-handoff`.
//!
//! Ports `nix/lab-job-run.py`, `nix/lab-job-wait.py`, and `nix/paseo-handoff.py`.

use std::collections::{BTreeMap, HashMap};
use std::io::Write;
use std::os::unix::process::ExitStatusExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::OnceLock;
use std::time::{Duration, Instant, SystemTime};

use regex::Regex;
use serde::{Deserialize, Serialize};
use time::{
    OffsetDateTime,
    format_description::{FormatItem, well_known::Rfc3339},
    macros::format_description,
};

use crate::builder_slot::home_dir;

/// Lifecycle state persisted in `~/.local/state/lab-job/<NAME>.json`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LabJobState {
    Running,
    Succeeded,
    Failed,
    Aborted,
    Cancelled,
    Canceled,
}

impl LabJobState {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Running => "running",
            Self::Succeeded => "succeeded",
            Self::Failed => "failed",
            Self::Aborted => "aborted",
            Self::Cancelled => "cancelled",
            Self::Canceled => "canceled",
        }
    }

    pub const fn is_terminal(self) -> bool {
        matches!(
            self,
            Self::Succeeded | Self::Failed | Self::Aborted | Self::Cancelled | Self::Canceled
        )
    }

    pub const fn is_finished_with_exit(self) -> bool {
        matches!(self, Self::Succeeded | Self::Failed)
    }
}

/// Typed status record persisted atomically by `lab-job-run` and read by
/// `lab-job-wait`, `reconcile_and_prune_job_states`, and `paseo-handoff`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct LabJobStatus {
    #[serde(default)]
    pub name: String,
    #[serde(default)]
    pub unit: String,
    pub state: LabJobState,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub exit_code: Option<i32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cwd: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub started_at: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub finished_at: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub duration_s: Option<f64>,
    #[serde(default)]
    pub notify_agent: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub summary: Option<String>,
    /// Unrecognized extension fields preserved verbatim across reconciliation rewrites.
    #[serde(flatten)]
    pub extra: BTreeMap<String, serde_json::Value>,
}

impl LabJobStatus {
    pub fn running(
        name: impl Into<String>,
        unit: impl Into<String>,
        cwd: impl Into<String>,
        started_at: impl Into<String>,
        notify_agent: Option<String>,
    ) -> Self {
        Self {
            name: name.into(),
            unit: unit.into(),
            state: LabJobState::Running,
            exit_code: None,
            cwd: Some(cwd.into()),
            started_at: Some(started_at.into()),
            finished_at: None,
            duration_s: None,
            notify_agent,
            summary: None,
            extra: BTreeMap::new(),
        }
    }

    pub fn finish(
        mut self,
        exit_code: i32,
        finished_at: impl Into<String>,
        duration_s: f64,
        summary: impl Into<String>,
    ) -> Self {
        self.state = if exit_code == 0 {
            LabJobState::Succeeded
        } else {
            LabJobState::Failed
        };
        self.exit_code = Some(exit_code);
        self.finished_at = Some(finished_at.into());
        self.duration_s = Some(duration_s);
        self.summary = Some(summary.into());
        self
    }

    pub fn mark_aborted(&mut self, finished_at: &str) {
        self.state = LabJobState::Aborted;
        self.finished_at = Some(finished_at.to_owned());
        if self.summary.as_deref().is_none_or(|s| s.trim().is_empty()) {
            self.summary = Some("unit no longer active (reconciled)".to_owned());
        }
    }
}

#[derive(Deserialize)]
struct GateHistoryRecord {
    caller: Option<String>,
    owner: Option<String>,
    #[serde(default)]
    at: f64,
}

const TAIL_LINES: usize = 25;
const MAX_SUMMARY_CHARS: usize = 1800;
const NOTIFY_TIMEOUT_S: u64 = 15;
const STALE_RUNNING_GRACE: Duration = Duration::from_secs(60);
const TERMINAL_RETENTION: Duration = Duration::from_secs(14 * 24 * 60 * 60);

fn gate_unit_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| Regex::new(r"\b(lab-gate-[A-Za-z0-9_.-]+(?:\.service)?)\b").unwrap())
}

fn xdg_state_base() -> PathBuf {
    if let Ok(base) = std::env::var("XDG_STATE_HOME")
        && !base.is_empty()
    {
        return PathBuf::from(base);
    }
    home_dir()
        .unwrap_or_else(|_| PathBuf::from("."))
        .join(".local")
        .join("state")
}

fn lab_job_state_dir() -> PathBuf {
    xdg_state_base().join("lab-job")
}

fn write_status_atomic(path: &Path, payload: &LabJobStatus) -> std::io::Result<()> {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let tmp = path.with_extension("tmp");
    let mut text = serde_json::to_string_pretty(payload)
        .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))?;
    text.push('\n');
    std::fs::write(&tmp, text)?;
    std::fs::rename(&tmp, path)?;
    Ok(())
}

fn run_capture_timeout(
    mut cmd: Command,
    timeout: Duration,
) -> std::io::Result<Option<std::process::Output>> {
    cmd.stdout(Stdio::piped()).stderr(Stdio::piped());
    let mut child = cmd.spawn()?;
    let events = crate::events::Events::child(&child);
    let deadline = Instant::now() + timeout;
    loop {
        match child.try_wait()? {
            Some(_) => return Ok(Some(child.wait_with_output()?)),
            None => {
                if Instant::now() >= deadline {
                    let _ = child.kill();
                    let _ = child.wait();
                    return Ok(None);
                }
                events.wait(deadline.saturating_duration_since(Instant::now()));
            }
        }
    }
}

fn journal_tail(unit: &str, since: &str) -> String {
    let mut cmd = Command::new("journalctl");
    cmd.args([
        "--user",
        "-u",
        unit,
        "--since",
        since,
        "-o",
        "cat",
        "--no-pager",
    ]);
    match run_capture_timeout(cmd, Duration::from_secs(5)) {
        Ok(Some(out)) if out.status.success() => String::from_utf8_lossy(&out.stdout).into_owned(),
        _ => String::new(),
    }
}

/// Take the suffix of `s` containing at most `max_chars` Unicode scalar values.
fn tail_chars(s: &str, max_chars: usize) -> &str {
    let total = s.chars().count();
    if total <= max_chars {
        return s;
    }
    let skip = total - max_chars;
    match s.char_indices().nth(skip) {
        Some((byte_idx, _)) => &s[byte_idx..],
        None => "",
    }
}

pub fn compact_tail(text: &str) -> String {
    let lines: Vec<&str> = text
        .lines()
        .map(str::trim_end)
        .filter(|line| {
            !line.trim().is_empty()
                && !line.starts_with("Started [systemd-run]")
                && !line.starts_with("Starting [systemd-run]")
                && !line.contains("\"ws_runtime_metrics\"")
                && !line.contains("\"module\":\"websocket-server\"")
        })
        .collect();
    let start = lines.len().saturating_sub(TAIL_LINES);
    let tail = lines[start..].join("\n");
    if tail.chars().count() > MAX_SUMMARY_CHARS {
        format!(
            "...(truncated)\n{}",
            tail_chars(&tail, MAX_SUMMARY_CHARS - 16)
        )
    } else {
        tail
    }
}

fn find_gate_worker_units(unit: &str, started_ts: f64) -> Vec<String> {
    let base = xdg_state_base().join("lab-build").join("history");
    let Ok(entries) = std::fs::read_dir(&base) else {
        return Vec::new();
    };
    let mut files: Vec<PathBuf> = entries
        .filter_map(Result::ok)
        .map(|e| e.path())
        .filter(|p| p.extension().and_then(|e| e.to_str()) == Some("jsonl"))
        .collect();
    files.sort();
    files.reverse();
    files.truncate(2);

    let caller = format!("{unit}.service");
    let mut owners = Vec::new();
    for hist in files {
        let Ok(content) = std::fs::read_to_string(&hist) else {
            continue;
        };
        let all_lines: Vec<&str> = content.lines().collect();
        let start = all_lines.len().saturating_sub(400);
        for line in &all_lines[start..] {
            if !line.contains(&caller) {
                continue;
            }
            let Ok(rec) = serde_json::from_str::<GateHistoryRecord>(line) else {
                continue;
            };
            if rec.caller.as_deref() == Some(caller.as_str())
                && let Some(owner_str) = rec.owner
                && rec.at >= started_ts - 5.0
            {
                owners.push(owner_str);
            }
        }
    }
    owners
}

fn collect_summary(unit: &str, since: &str, started_ts: f64) -> String {
    let own = journal_tail(unit, since);
    let mut gate_units = find_gate_worker_units(unit, started_ts);
    for caps in gate_unit_re().captures_iter(&own) {
        if let Some(m) = caps.get(1) {
            gate_units.push(m.as_str().to_string());
        }
    }
    if let Some(last_gate) = gate_units.last() {
        let gate_out = journal_tail(last_gate, since);
        if !gate_out.trim().is_empty() {
            return compact_tail(&gate_out);
        }
    }
    compact_tail(&own)
}

fn env_without_paseo_password() -> HashMap<String, String> {
    std::env::vars()
        .filter(|(k, _)| k != "PASEO_PASSWORD")
        .collect()
}

pub fn format_notification_body(unit: &str, exit_code: i32, summary: &str) -> String {
    if exit_code == 0 {
        return format!("[lab-job] {unit} finished (ok)");
    }
    let mut body = format!("[lab-job] {unit} finished (exit={exit_code})");
    if !summary.is_empty() {
        body.push('\n');
        body.push_str(summary);
    }
    body
}

fn notify_paseo(agent_id: &str, unit: &str, exit_code: i32, summary: &str) {
    let paseo_bin = std::env::var("LAB_JOB_PASEO_BIN")
        .ok()
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| "paseo".to_string());
    let paseo_home = std::env::var("PASEO_HOME")
        .ok()
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| {
            home_dir()
                .unwrap_or_else(|_| PathBuf::from("."))
                .join(".paseo")
                .to_string_lossy()
                .into_owned()
        });
    let body = format_notification_body(unit, exit_code, summary);

    let mut cmd = Command::new(&paseo_bin);
    cmd.args([
        "agent",
        "send",
        agent_id,
        "--home",
        &paseo_home,
        "--behavior",
        "queue",
        "--no-wait",
        &body,
    ])
    .env_clear()
    .envs(env_without_paseo_password());

    match run_capture_timeout(cmd, Duration::from_secs(NOTIFY_TIMEOUT_S)) {
        Ok(Some(_)) => {}
        Ok(None) => {
            eprintln!("lab-job-run: notification warning: timed out after {NOTIFY_TIMEOUT_S}s");
        }
        Err(exc) => {
            eprintln!("lab-job-run: notification warning: {exc}");
        }
    }
}

/// CLI entry point for `order-up-gate job-run` (`lab-job-run`).
pub fn run_job_run(args: &[String]) -> i32 {
    if args.len() < 2 {
        eprintln!("Usage: lab-job-run NAME -- COMMAND [ARG...]");
        return 2;
    }
    let name = &args[0];
    let cmd = if args.get(1).map(String::as_str) == Some("--") {
        &args[2..]
    } else {
        &args[1..]
    };
    if cmd.is_empty() {
        eprintln!("lab-job-run: missing command");
        return 2;
    }

    let unit = format!("lab-job-{name}");
    let started_dt = OffsetDateTime::now_utc();
    let started_inst = Instant::now();
    let started_ts =
        started_dt.unix_timestamp() as f64 + (started_dt.nanosecond() as f64 / 1_000_000_000.0);
    static SINCE_FMT: &[FormatItem<'_>] =
        format_description!("[year]-[month]-[day] [hour]:[minute]:[second] UTC");
    let since = started_dt.format(SINCE_FMT).unwrap_or_default();
    let started_iso = started_dt.format(&Rfc3339).unwrap_or_default();
    let cwd = std::env::current_dir()
        .map(|p| p.to_string_lossy().into_owned())
        .unwrap_or_default();
    let notify_agent_opt = std::env::var("LAB_JOB_NOTIFY_AGENT")
        .ok()
        .filter(|s| !s.is_empty());

    let state_dir = lab_job_state_dir();
    let status_path = state_dir.join(format!("{name}.json"));
    let running_status = LabJobStatus::running(
        name.as_str(),
        unit.as_str(),
        cwd,
        started_iso.as_str(),
        notify_agent_opt.clone(),
    );
    let _ = write_status_atomic(&status_path, &running_status);
    reconcile_and_prune_job_states(
        &state_dir,
        Some(name),
        SystemTime::now(),
        &started_iso,
        unit_active,
    );

    let exit_code = match Command::new(&cmd[0]).args(&cmd[1..]).status() {
        Ok(status) => status
            .code()
            .unwrap_or_else(|| 128 + status.signal().unwrap_or(1)),
        Err(exc) if exc.kind() == std::io::ErrorKind::NotFound => {
            eprintln!("lab-job-run: {exc}");
            127
        }
        Err(exc) => {
            eprintln!("lab-job-run: {exc}");
            126
        }
    };

    let finished_dt = OffsetDateTime::now_utc();
    let finished_iso = finished_dt.format(&Rfc3339).unwrap_or_default();
    let duration_s = (started_inst.elapsed().as_secs_f64() * 100.0).round() / 100.0;

    println!("=== lab-job-done unit={unit} exit={exit_code} ===");
    let _ = std::io::stdout().flush();

    let summary = collect_summary(&unit, &since, started_ts);
    let finished_status = running_status.finish(exit_code, finished_iso, duration_s, &summary);
    let _ = write_status_atomic(&status_path, &finished_status);

    if let Some(agent_id) = notify_agent_opt
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        notify_paseo(agent_id, &unit, exit_code, &summary);
    }
    exit_code
}

/// Reconcile orphaned `state: "running"` job files whose systemd unit is no
/// longer active and prune old terminal `*.json` files past `TERMINAL_RETENTION`.
pub fn reconcile_and_prune_job_states<F>(
    state_dir: &Path,
    skip_name: Option<&str>,
    now: SystemTime,
    now_iso: &str,
    mut is_unit_active: F,
) where
    F: FnMut(&str) -> bool,
{
    let Ok(entries) = std::fs::read_dir(state_dir) else {
        return;
    };
    for entry in entries.filter_map(Result::ok) {
        let path = entry.path();
        if path.extension().and_then(|e| e.to_str()) != Some("json") {
            continue;
        }
        let Some(stem) = path.file_stem().and_then(|s| s.to_str()) else {
            continue;
        };
        if skip_name == Some(stem) {
            continue;
        }
        let Ok(meta) = entry.metadata() else {
            continue;
        };
        if !meta.is_file() {
            continue;
        }
        let Ok(mtime) = meta.modified() else {
            continue;
        };
        let age = now.duration_since(mtime).unwrap_or_default();
        let Some(mut payload) = read_job_state(&path) else {
            continue;
        };
        if payload.state == LabJobState::Running {
            if age < STALE_RUNNING_GRACE {
                continue;
            }
            let unit = if payload.unit.is_empty() {
                format!("lab-job-{stem}")
            } else {
                payload.unit.clone()
            };
            if !is_unit_active(&unit) {
                payload.mark_aborted(now_iso);
                let _ = write_status_atomic(&path, &payload);
            }
        } else if payload.state.is_terminal() && age >= TERMINAL_RETENTION {
            let _ = std::fs::remove_file(&path);
        }
    }
}

fn read_job_state(path: &Path) -> Option<LabJobStatus> {
    let content = std::fs::read_to_string(path).ok()?;
    serde_json::from_str(&content).ok()
}

fn unit_active(unit: &str) -> bool {
    let mut env: HashMap<String, String> = std::env::vars().collect();
    if env.get("XDG_RUNTIME_DIR").is_none_or(|s| s.is_empty()) {
        // SAFETY: `getuid` is always safe.
        let uid = unsafe { libc::getuid() };
        env.insert("XDG_RUNTIME_DIR".to_string(), format!("/run/user/{uid}"));
    }
    let mut cmd = Command::new("systemctl");
    cmd.args(["--user", "is-active", unit])
        .env_clear()
        .envs(&env);
    match run_capture_timeout(cmd, Duration::from_secs(5)) {
        Ok(Some(out)) => {
            let status = String::from_utf8_lossy(&out.stdout);
            matches!(status.trim(), "active" | "activating" | "reloading")
        }
        _ => false,
    }
}

/// CLI entry point for `order-up-gate job-wait` (`lab-job-wait`).
pub fn run_job_wait(args: &[String]) -> i32 {
    let mut name: Option<String> = None;
    let mut timeout_s: f64 = 0.0;
    let mut interval_s: f64 = 1.0;

    let mut i = 0;
    while i < args.len() {
        let arg = &args[i];
        if arg == "-h" || arg == "--help" {
            println!("Usage: lab-job-wait NAME [--timeout SECS] [--interval SECS]");
            return 0;
        }
        let (flag, inline) = match arg.split_once('=') {
            Some((k, v)) if arg.starts_with("--") => (k, Some(v)),
            _ => (arg.as_str(), None),
        };
        match flag {
            "--timeout" => {
                let raw = match inline {
                    Some(v) => v.to_string(),
                    None => {
                        i += 1;
                        match args.get(i) {
                            Some(v) => v.clone(),
                            None => {
                                eprintln!("lab-job-wait: --timeout requires a value");
                                return 2;
                            }
                        }
                    }
                };
                match raw.parse::<f64>() {
                    Ok(v) if v.is_finite() => timeout_s = v,
                    _ => {
                        eprintln!("lab-job-wait: invalid --timeout: {raw}");
                        return 2;
                    }
                }
            }
            "--interval" => {
                let raw = match inline {
                    Some(v) => v.to_string(),
                    None => {
                        i += 1;
                        match args.get(i) {
                            Some(v) => v.clone(),
                            None => {
                                eprintln!("lab-job-wait: --interval requires a value");
                                return 2;
                            }
                        }
                    }
                };
                match raw.parse::<f64>() {
                    Ok(v) if v.is_finite() => interval_s = v,
                    _ => {
                        eprintln!("lab-job-wait: invalid --interval: {raw}");
                        return 2;
                    }
                }
            }
            other if other.starts_with('-') => {
                eprintln!("lab-job-wait: unknown argument: {other}");
                return 2;
            }
            positional => {
                if name.is_some() {
                    eprintln!("lab-job-wait: unexpected argument: {positional}");
                    return 2;
                }
                name = Some(positional.to_string());
            }
        }
        i += 1;
    }

    let Some(raw_name) = name else {
        eprintln!("Usage: lab-job-wait NAME [--timeout SECS] [--interval SECS]");
        return 2;
    };
    let clean_name = raw_name.strip_prefix("lab-job-").unwrap_or(&raw_name);
    let unit = format!("lab-job-{clean_name}");
    let path = lab_job_state_dir().join(format!("{clean_name}.json"));
    let deadline = if timeout_s > 0.0 {
        Some(Instant::now() + Duration::from_secs_f64(timeout_s))
    } else {
        None
    };
    let mut changes = crate::events::Events::default();
    changes.watch(&lab_job_state_dir());
    let sleep_step = Duration::from_secs_f64(interval_s.max(0.05));

    loop {
        let state = read_job_state(&path);
        if let Some(ref data) = state
            && data.state.is_finished_with_exit()
            && let Some(rc) = data.exit_code
        {
            if let Ok(pretty) = serde_json::to_string_pretty(data) {
                println!("{pretty}");
            }
            return rc;
        }
        if state.is_none() && !unit_active(&unit) {
            eprintln!("lab-job-wait: no state file or active unit for {unit}");
            return 1;
        }
        if state
            .as_ref()
            .is_some_and(|d| d.state == LabJobState::Running)
            && !unit_active(&unit)
        {
            // Re-read once in case lab-job-run finished writing right as the unit exited.
            changes.wait(Duration::from_millis(200));
            if let Some(data) = read_job_state(&path)
                && let Some(rc) = data.exit_code
            {
                if let Ok(pretty) = serde_json::to_string_pretty(&data) {
                    println!("{pretty}");
                }
                return rc;
            }
            eprintln!("lab-job-wait: {unit} became inactive without recording an exit code");
            return 1;
        }
        if let Some(limit) = deadline
            && Instant::now() >= limit
        {
            eprintln!("lab-job-wait: timed out waiting for {unit}");
            return 124;
        }
        changes.wait(deadline.map_or(sleep_step, |end| {
            sleep_step.min(end.saturating_duration_since(Instant::now()))
        }));
    }
}

fn run_handoff_capture(args: &[&str], cwd: Option<&Path>, timeout: Duration) -> String {
    if args.is_empty() {
        return String::new();
    }
    let mut cmd = Command::new(args[0]);
    cmd.args(&args[1..])
        .env_clear()
        .envs(env_without_paseo_password());
    if let Some(dir) = cwd {
        cmd.current_dir(dir);
    }
    match run_capture_timeout(cmd, timeout) {
        Ok(Some(out)) if out.status.success() => {
            String::from_utf8_lossy(&out.stdout).trim().to_string()
        }
        _ => String::new(),
    }
}

fn recent_jobs(limit: usize) -> Vec<String> {
    let base = lab_job_state_dir();
    let Ok(entries) = std::fs::read_dir(&base) else {
        return Vec::new();
    };
    let mut files: Vec<(SystemTime, PathBuf)> = entries
        .filter_map(Result::ok)
        .map(|e| e.path())
        .filter(|p| p.extension().and_then(|e| e.to_str()) == Some("json"))
        .filter_map(|p| {
            let mtime = std::fs::metadata(&p).ok()?.modified().ok()?;
            Some((mtime, p))
        })
        .collect();
    files.sort_by_key(|b| std::cmp::Reverse(b.0));
    files.truncate(limit);

    let mut lines = Vec::new();
    for (_, path) in files {
        let Some(data) = read_job_state(&path) else {
            continue;
        };
        let unit = if data.unit.is_empty() {
            path.file_stem()
                .map(|s| s.to_string_lossy().into_owned())
                .unwrap_or_default()
        } else {
            data.unit
        };
        let suffix = match data.exit_code {
            Some(rc) => format!(" exit={rc}"),
            None => String::new(),
        };
        lines.push(format!("- {unit}: {}{suffix}", data.state.as_str()));
    }
    lines
}

fn extract_structured_tool_summary(raw_json: &str) -> Vec<String> {
    let Ok(val) = serde_json::from_str::<serde_json::Value>(raw_json) else {
        return Vec::new();
    };
    let Some(items) = val.get("items").and_then(serde_json::Value::as_array) else {
        return Vec::new();
    };
    let mut lines = Vec::new();
    for item in items {
        let kind = item
            .get("type")
            .and_then(serde_json::Value::as_str)
            .unwrap_or_default();
        if kind == "tool_call" {
            let name = item
                .get("name")
                .and_then(serde_json::Value::as_str)
                .unwrap_or("tool");
            let target = [
                item.get("detail"),
                item.get("input"),
                item.get("args"),
                Some(item),
            ]
            .into_iter()
            .flatten()
            .filter_map(serde_json::Value::as_object)
            .find_map(|obj| {
                [
                    "file_path",
                    "path",
                    "Path",
                    "command",
                    "cmd",
                    "CommandLine",
                    "query",
                ]
                .into_iter()
                .find_map(|k| {
                    obj.get(k)
                        .and_then(serde_json::Value::as_str)
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                        .map(|s| s.chars().take(120).collect::<String>())
                })
            });
            let status = item
                .get("status")
                .and_then(serde_json::Value::as_str)
                .unwrap_or("ok");
            let err = item
                .get("error")
                .and_then(serde_json::Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty());
            let mut line = match target {
                Some(t) => format!("- {name}({t}) [{status}]"),
                None => format!("- {name} [{status}]"),
            };
            if let Some(e) = err {
                let clipped: String = e.chars().take(140).collect();
                line.push_str(&format!(": {clipped}"));
            }
            lines.push(line);
        } else if kind == "error"
            && let Some(msg) = item
                .get("message")
                .or_else(|| item.get("text"))
                .and_then(serde_json::Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
        {
            let clipped: String = msg.chars().take(180).collect();
            lines.push(format!("- [error] {clipped}"));
        }
    }
    if lines.len() > 20 {
        lines.split_off(lines.len() - 20)
    } else {
        lines
    }
}

fn read_order_up_run_handoff(db_path: &Path, run_id: &str) -> Option<String> {
    if !db_path.is_file() {
        return None;
    }
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .ok()?;
    let db_path = db_path.to_path_buf();
    let run_id = run_id.to_owned();
    rt.block_on(async move {
        use sqlx::{ConnectOptions as _, Row as _};
        let opts = sqlx::sqlite::SqliteConnectOptions::new()
            .filename(&db_path)
            .read_only(true);
        let mut conn = opts.connect().await.ok()?;
        let mut out = Vec::new();

        let has_cp: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'run_checkpoints')",
        )
        .fetch_one(&mut conn)
        .await
        .unwrap_or(false);
        if has_cp
            && let Ok(Some(row)) = sqlx::query(
                "SELECT id, attempt, trigger, storage_kind, verification_status,
                        changed_paths_json, progress_json, invalidation_reason
                 FROM run_checkpoints
                 WHERE run_id = ?
                 ORDER BY attempt DESC, seq DESC
                 LIMIT 1",
            )
            .bind(&run_id)
            .fetch_optional(&mut conn)
            .await
        {
            let id: String = row.get("id");
            let attempt: i64 = row.get("attempt");
            let trigger: String = row.get("trigger");
            let storage_kind: String = row.get("storage_kind");
            let status: String = row.get("verification_status");
            let paths_raw: String = row.get("changed_paths_json");
            let paths_len = serde_json::from_str::<Vec<String>>(&paths_raw)
                .map(|v| v.len())
                .unwrap_or(0);
            let progress_raw: String = row.get("progress_json");
            let inv: Option<String> = row.get("invalidation_reason");
            let mut line = format!(
                "Latest checkpoint `{}` (attempt {attempt}, trigger={trigger}, storage={storage_kind}, status={status}, files={paths_len})",
                &id[..id.len().min(8)]
            );
            if let Some(reason) = inv {
                line.push_str(&format!(" — {reason}"));
            }
            out.push(line);
            if progress_raw.trim() != "{}" && !progress_raw.trim().is_empty() {
                let clipped: String = progress_raw.chars().take(600).collect();
                out.push(format!("Progress: {clipped}"));
            }
        }

        let has_ev: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'attempt_events')",
        )
        .fetch_one(&mut conn)
        .await
        .unwrap_or(false);
        if has_ev
            && let Ok(mut rows) = sqlx::query(
                "SELECT attempt, seq, source, kind, summary
                 FROM attempt_events
                 WHERE run_id = ?
                 ORDER BY attempt DESC, seq DESC
                 LIMIT 12",
            )
            .bind(&run_id)
            .fetch_all(&mut conn)
            .await
        {
            rows.reverse();
            for row in rows {
                let att: i64 = row.get("attempt");
                let seq: i64 = row.get("seq");
                let src: String = row.get("source");
                let kind: String = row.get("kind");
                let summary: String = row.get("summary");
                let clipped: String = summary.chars().take(180).collect();
                out.push(format!("- [att {att} #{seq} {src}/{kind}] {clipped}"));
            }
        }

        (!out.is_empty()).then(|| out.join("\n"))
    })
}

/// CLI entry point for `order-up-gate paseo-handoff` (`paseo-handoff`).
pub fn run_paseo_handoff(args: &[String]) -> i32 {
    let mut agent_id: Option<String> = None;
    let mut run_id: Option<String> = None;
    let mut db_path: Option<PathBuf> = None;
    let mut tail: usize = 16;
    let mut max_chars: usize = 6000;
    let mut cwd = std::env::current_dir().unwrap_or_else(|_| PathBuf::from("."));

    let usage = "Usage: paseo-handoff [AGENT_ID] [--run-id RUN_ID] [--db PATH] [--tail N] [--max-chars N] [--cwd DIR]";
    let mut i = 0;
    while i < args.len() {
        let arg = &args[i];
        if arg == "-h" || arg == "--help" {
            println!("{usage}");
            return 0;
        }
        let (flag, inline) = match arg.split_once('=') {
            Some((k, v)) if arg.starts_with("--") => (k, Some(v)),
            _ => (arg.as_str(), None),
        };
        let mut take_val = |name: &str| -> Option<String> {
            if let Some(v) = inline {
                Some(v.to_string())
            } else {
                i += 1;
                match args.get(i) {
                    Some(v) => Some(v.clone()),
                    None => {
                        eprintln!("paseo-handoff: {name} requires a value");
                        None
                    }
                }
            }
        };
        match flag {
            "--tail" => {
                let Some(raw) = take_val("--tail") else {
                    return 2;
                };
                match raw.parse::<usize>() {
                    Ok(v) => tail = v,
                    Err(_) => {
                        eprintln!("paseo-handoff: invalid --tail: {raw}");
                        return 2;
                    }
                }
            }
            "--max-chars" => {
                let Some(raw) = take_val("--max-chars") else {
                    return 2;
                };
                match raw.parse::<usize>() {
                    Ok(v) => max_chars = v,
                    Err(_) => {
                        eprintln!("paseo-handoff: invalid --max-chars: {raw}");
                        return 2;
                    }
                }
            }
            "--cwd" => {
                let Some(raw) = take_val("--cwd") else {
                    return 2;
                };
                cwd = PathBuf::from(raw);
            }
            "--run-id" => {
                let Some(raw) = take_val("--run-id") else {
                    return 2;
                };
                run_id = Some(raw);
            }
            "--db" => {
                let Some(raw) = take_val("--db") else {
                    return 2;
                };
                db_path = Some(PathBuf::from(raw));
            }
            other if other.starts_with('-') => {
                eprintln!("paseo-handoff: unknown argument: {other}");
                return 2;
            }
            positional => {
                if agent_id.is_some() {
                    eprintln!("paseo-handoff: unexpected argument: {positional}");
                    return 2;
                }
                agent_id = Some(positional.to_string());
            }
        }
        i += 1;
    }

    if agent_id.is_none() && run_id.is_none() {
        eprintln!("{usage}");
        return 2;
    }

    let paseo_bin = std::env::var("LAB_JOB_PASEO_BIN")
        .ok()
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| "paseo".to_string());
    let paseo_home = std::env::var("PASEO_HOME")
        .ok()
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| {
            home_dir()
                .unwrap_or_else(|_| PathBuf::from("."))
                .join(".paseo")
                .to_string_lossy()
                .into_owned()
        });
    let tail_str = tail.to_string();

    let mut logs = String::new();
    let mut tool_lines = Vec::new();
    if let Some(ref aid) = agent_id {
        let json_tail_str = (tail.saturating_mul(2)).max(24).to_string();
        let raw_json = run_handoff_capture(
            &[
                &paseo_bin,
                "agent",
                "logs",
                "--home",
                &paseo_home,
                "--json",
                "--tail",
                &json_tail_str,
                aid,
            ],
            None,
            Duration::from_secs(10),
        );
        if !raw_json.is_empty() {
            tool_lines = extract_structured_tool_summary(&raw_json);
        }
        logs = run_handoff_capture(
            &[
                &paseo_bin,
                "agent",
                "logs",
                "--home",
                &paseo_home,
                "--filter",
                "text",
                "--tail",
                &tail_str,
                aid,
            ],
            None,
            Duration::from_secs(10),
        );
        if logs.is_empty() && tool_lines.is_empty() && run_id.is_none() {
            eprintln!("paseo-handoff: failed to read logs for agent {aid}");
            return 1;
        }
    }

    let git_status = run_handoff_capture(
        &["git", "status", "-sb"],
        Some(&cwd),
        Duration::from_secs(10),
    );
    let git_diff = run_handoff_capture(
        &["git", "diff", "--stat"],
        Some(&cwd),
        Duration::from_secs(10),
    );
    let jobs = recent_jobs(5);

    let title = match (&agent_id, &run_id) {
        (Some(aid), Some(rid)) => format!("# Handoff from Paseo agent {aid} (run {rid})"),
        (Some(aid), None) => format!("# Handoff from Paseo agent {aid}"),
        (None, Some(rid)) => format!("# Handoff for Order Up run {rid}"),
        (None, None) => unreachable!(),
    };
    let mut sections = vec![title, format!("CWD: {}", cwd.display())];
    if let Some(ref rid) = run_id {
        let resolved_db = db_path
            .or_else(|| {
                std::env::var("ORDER_UP_DB")
                    .ok()
                    .filter(|s| !s.is_empty())
                    .map(PathBuf::from)
            })
            .unwrap_or_else(|| PathBuf::from("/var/lib/paseo-kitchen/runs.sqlite3"));
        if let Some(db_section) = read_order_up_run_handoff(&resolved_db, rid) {
            sections.push(format!("## Order Up checkpoints & ledger\n{db_section}"));
        }
    }
    if !git_status.is_empty() {
        sections.push(format!("## Git status\n{git_status}"));
    }
    if !git_diff.is_empty() {
        sections.push(format!("## Uncommitted diffstat\n{git_diff}"));
    }
    if !jobs.is_empty() {
        sections.push(format!("## Recent lab-jobs\n{}", jobs.join("\n")));
    }
    if !tool_lines.is_empty() {
        sections.push(format!("## Recent tool calls\n{}", tool_lines.join("\n")));
    }

    if logs.is_empty() {
        let out = sections.join("\n\n");
        let clipped: String = out.chars().take(max_chars).collect();
        println!("{clipped}");
        return 0;
    }

    let header = format!("{}\n\n## Recent text turns\n", sections.join("\n\n"));
    let remaining = max_chars.saturating_sub(header.chars().count()).max(500);
    if logs.chars().count() > remaining {
        logs = format!(
            "...(earlier text omitted)\n{}",
            tail_chars(&logs, remaining.saturating_sub(26))
        );
    }
    println!("{header}{logs}");
    0
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn compact_tail_filters_systemd_and_paseo_ws_telemetry_and_bounds_size() {
        let mut lines = vec![
            "Started [systemd-run] /bin/true".to_string(),
            "Starting [systemd-run] /bin/true".to_string(),
            r#"{"level":30,"module":"websocket-server","msg":"ws_runtime_metrics"}"#.to_string(),
            "   ".to_string(),
        ];
        for i in 0..40 {
            lines.push(format!("line-{i:02} {}", "x".repeat(100)));
        }
        let compacted = compact_tail(&lines.join("\n"));
        assert!(!compacted.contains("Started [systemd-run]"));
        assert!(!compacted.contains("ws_runtime_metrics"));
        assert!(compacted.starts_with("...(truncated)\n"));
        assert!(compacted.chars().count() <= MAX_SUMMARY_CHARS);
        assert!(compacted.contains("line-39"));
    }

    #[test]
    fn notification_body_is_single_line_on_success_and_includes_tail_on_failure() {
        let ok = format_notification_body("lab-job-build", 0, "verbose passing output");
        assert_eq!(ok, "[lab-job] lab-job-build finished (ok)");

        let fail = format_notification_body("lab-job-build", 1, "error: test failed");
        assert_eq!(
            fail,
            "[lab-job] lab-job-build finished (exit=1)\nerror: test failed"
        );
    }

    #[test]
    fn reconcile_and_prune_handles_stale_running_and_old_terminal_files() {
        let dir = tempfile::tempdir().unwrap();
        let now = SystemTime::now();
        let write = |name: &str, state: LabJobState, age: Duration| {
            let path = dir.path().join(format!("{name}.json"));
            let status = LabJobStatus {
                name: name.to_string(),
                unit: format!("lab-job-{name}"),
                state,
                exit_code: None,
                cwd: None,
                started_at: Some("2026-12-01T00:00:00Z".to_string()),
                finished_at: None,
                duration_s: None,
                notify_agent: None,
                summary: None,
                extra: BTreeMap::new(),
            };
            write_status_atomic(&path, &status).unwrap();
            let ts = now.checked_sub(age).unwrap();
            let file = std::fs::OpenOptions::new().write(true).open(&path).unwrap();
            file.set_modified(ts).unwrap();
            path
        };

        let stale_dead = write("stale-dead", LabJobState::Running, Duration::from_secs(300));
        let stale_active = write(
            "stale-active",
            LabJobState::Running,
            Duration::from_secs(300),
        );
        let fresh_running = write(
            "fresh-running",
            LabJobState::Running,
            Duration::from_secs(10),
        );
        let skipped = write("current", LabJobState::Running, Duration::from_secs(300));
        let old_done = write(
            "old-done",
            LabJobState::Succeeded,
            TERMINAL_RETENTION + Duration::from_secs(60),
        );
        let recent_done = write(
            "recent-done",
            LabJobState::Failed,
            Duration::from_secs(3600),
        );

        reconcile_and_prune_job_states(
            dir.path(),
            Some("current"),
            now,
            "2026-12-12T00:00:00Z",
            |unit| unit == "lab-job-stale-active",
        );

        let dead = read_job_state(&stale_dead).unwrap();
        assert_eq!(dead.state, LabJobState::Aborted);
        assert_eq!(dead.finished_at.as_deref(), Some("2026-12-12T00:00:00Z"));
        assert!(dead.summary.as_deref().unwrap().contains("reconciled"));

        assert_eq!(
            read_job_state(&stale_active).unwrap().state,
            LabJobState::Running
        );
        assert_eq!(
            read_job_state(&fresh_running).unwrap().state,
            LabJobState::Running
        );
        assert_eq!(
            read_job_state(&skipped).unwrap().state,
            LabJobState::Running
        );
        assert!(!old_done.exists());
        assert!(recent_done.exists());
    }

    #[test]
    fn reconcile_preserves_unrecognized_extension_fields() {
        let dir = tempfile::tempdir().unwrap();
        let now = SystemTime::now();
        let path = dir.path().join("ext-dead.json");
        let raw = serde_json::json!({
            "name": "ext-dead",
            "unit": "lab-job-ext-dead",
            "state": "running",
            "started_at": "2026-12-01T00:00:00Z",
            "owner_pid": 4242,
            "extension_meta": { "trace_id": "abc-123", "retry": 2 }
        });
        std::fs::write(&path, serde_json::to_string_pretty(&raw).unwrap()).unwrap();
        let ts = now.checked_sub(Duration::from_secs(300)).unwrap();
        let file = std::fs::OpenOptions::new().write(true).open(&path).unwrap();
        file.set_modified(ts).unwrap();

        reconcile_and_prune_job_states(dir.path(), None, now, "2026-12-12T00:00:00Z", |_| false);

        let rewritten: serde_json::Value =
            serde_json::from_str(&std::fs::read_to_string(&path).unwrap()).unwrap();
        assert_eq!(rewritten["state"], "aborted");
        assert_eq!(rewritten["finished_at"], "2026-12-12T00:00:00Z");
        assert!(
            rewritten["summary"]
                .as_str()
                .unwrap()
                .contains("reconciled")
        );
        assert_eq!(rewritten["owner_pid"], 4242);
        assert_eq!(
            rewritten["extension_meta"],
            serde_json::json!({ "trace_id": "abc-123", "retry": 2 })
        );
    }

    #[test]
    fn lab_job_status_wire_json_round_trips_and_rejects_unknown_states() {
        let running = LabJobStatus::running(
            "check",
            "lab-job-check",
            "/workspace",
            "2026-12-21T00:00:00Z",
            Some("agent-1".to_string()),
        );
        let running_val = serde_json::to_value(&running).unwrap();
        assert_eq!(running_val["state"], "running");
        assert_eq!(running_val["unit"], "lab-job-check");
        assert_eq!(running_val["notify_agent"], "agent-1");
        assert!(running_val.get("exit_code").is_none());
        assert!(running_val.get("finished_at").is_none());
        assert!(running_val.get("summary").is_none());

        let done = running.finish(0, "2026-12-21T00:01:00Z", 60.0, "all passed");
        let done_val = serde_json::to_value(&done).unwrap();
        assert_eq!(done_val["state"], "succeeded");
        assert_eq!(done_val["exit_code"], 0);
        assert_eq!(done_val["duration_s"], 60.0);
        assert_eq!(done_val["summary"], "all passed");
        let decoded: LabJobStatus = serde_json::from_value(done_val).unwrap();
        assert_eq!(decoded, done);

        let failed = LabJobStatus::running("x", "lab-job-x", "/w", "2026-12-21T00:00:00Z", None)
            .finish(101, "2026-12-21T00:00:05Z", 5.0, "compile error");
        assert_eq!(failed.state, LabJobState::Failed);
        assert_eq!(failed.exit_code, Some(101));
        assert!(failed.state.is_terminal());
        assert!(failed.state.is_finished_with_exit());
        assert!(!LabJobState::Running.is_terminal());
        assert!(!LabJobState::Aborted.is_finished_with_exit());
        assert!(LabJobState::Aborted.is_terminal());

        assert!(
            serde_json::from_str::<LabJobStatus>(
                r#"{"name":"x","unit":"lab-job-x","state":"mystery"}"#
            )
            .is_err()
        );
    }

    #[test]
    fn paseo_handoff_extracts_structured_tool_calls_and_reads_sqlite_checkpoints() {
        let sample_json = serde_json::json!({
            "items": [
                {
                    "type": "tool_call",
                    "name": "edit_file",
                    "status": "completed",
                    "input": { "path": "crates/order-up-db/src/harness.rs" }
                },
                {
                    "type": "tool_call",
                    "name": "bash",
                    "status": "failed",
                    "input": { "command": "cargo test -p order-up-db" },
                    "error": "1 test failed"
                },
                {
                    "type": "error",
                    "message": "rate limit reached"
                }
            ]
        })
        .to_string();
        let lines = extract_structured_tool_summary(&sample_json);
        assert_eq!(lines.len(), 3);
        assert!(lines[0].contains("edit_file(crates/order-up-db/src/harness.rs)"));
        assert!(
            lines[1].contains("cargo test -p order-up-db") && lines[1].contains("1 test failed")
        );
        assert!(lines[2].contains("rate limit reached"));

        // Seed a minimal read-only SQLite file with `run_checkpoints` + `attempt_events`.
        let dir = tempfile::TempDir::new().unwrap();
        let db_path = dir.path().join("runs.sqlite3");
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            use sqlx::ConnectOptions as _;
            let mut conn = sqlx::sqlite::SqliteConnectOptions::new()
                .filename(&db_path)
                .create_if_missing(true)
                .connect()
                .await
                .unwrap();
            sqlx::query(
                "CREATE TABLE run_checkpoints (
                    id TEXT PRIMARY KEY, run_id TEXT, attempt INTEGER, seq INTEGER,
                    trigger TEXT, storage_kind TEXT, verification_status TEXT,
                    changed_paths_json TEXT, progress_json TEXT, invalidation_reason TEXT
                )",
            )
            .execute(&mut conn)
            .await
            .unwrap();
            sqlx::query(
                "CREATE TABLE attempt_events (
                    run_id TEXT, attempt INTEGER, seq INTEGER,
                    source TEXT, kind TEXT, summary TEXT
                )",
            )
            .execute(&mut conn)
            .await
            .unwrap();
            sqlx::query(
                "INSERT INTO run_checkpoints VALUES
                 ('cp-12345678', 'run-9', 1, 1, 'coder_error', 'local_patch', 'valid',
                  '[\"src/lib.rs\"]', '{\"next_step\":\"fix clippy\"}', NULL)",
            )
            .execute(&mut conn)
            .await
            .unwrap();
            sqlx::query(
                "INSERT INTO attempt_events VALUES
                 ('run-9', 1, 1, 'verifier', 'stage_pass', 'Verifier quick stage clippy pass.')",
            )
            .execute(&mut conn)
            .await
            .unwrap();
        });

        let summary = read_order_up_run_handoff(&db_path, "run-9").expect("handoff summary");
        assert!(summary.contains("cp-12345"));
        assert!(summary.contains("storage=local_patch"));
        assert!(summary.contains("status=valid"));
        assert!(summary.contains("fix clippy"));
        assert!(summary.contains("Verifier quick stage clippy pass."));
    }
}
