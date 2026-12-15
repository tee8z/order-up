//! Wall-clock timeout parsing, hung-test detection, redirected log following, and
//! cgroup process diagnostics for `lab-gate`.
//!
//! Designed to stay well inside the gate owner unit's 64 MiB `MemoryMax`.

use std::collections::{HashMap, HashSet};
use std::fs::OpenOptions;
use std::io::{Read, Seek, SeekFrom};
use std::os::unix::fs::OpenOptionsExt;
use std::path::{Path, PathBuf};
use std::sync::OnceLock;
use std::time::{Duration, Instant, SystemTime};

use anyhow::{Result, bail};
use regex::Regex;

use crate::history::hidden_text;

/// Maximum explicit timeout allowed via CLI or policy (24 hours).
pub const MAX_TIMEOUT_SECONDS: u64 = 24 * 60 * 60;
/// Cap on incomplete line buffering inside [`HungTestDetector`].
const MAX_PENDING_BYTES: usize = 4096;
/// Maximum number of distinct flagged tests tracked simultaneously.
const MAX_FLAGGED_TESTS: usize = 128;
/// Maximum number of distinct failing test names recorded per gate run.
const MAX_FAILED_TESTS: usize = 64;
/// Maximum length of a recorded test name.
const MAX_TEST_NAME_LEN: usize = 200;
/// Read buffer chunk size when tailing a redirected log file.
const MAX_LOG_CHUNK_BYTES: usize = 64 * 1024;
/// Maximum bytes drained per redirected log file per poll tick.
const MAX_LOG_TICK_BYTES: usize = 512 * 1024;
/// Maximum number of redirected log files tracked simultaneously.
const MAX_TRACKED_LOG_FILES: usize = 16;
/// Maximum number of cgroup processes included in a timeout diagnostic dump.
const MAX_DIAG_PROCS: usize = 8;
/// Maximum number of non-main threads listed per process in diagnostics.
const MAX_DIAG_THREADS: usize = 6;
/// Upper bound on `/proc/<pid>/task` entries scanned per process.
const MAX_DIAG_THREAD_SCAN: usize = 128;

/// Parse a positive duration string into seconds.
///
/// Accepts plain integers (`"600"`), single-unit forms (`"30s"`, `"20m"`, `"2h"`),
/// and compound forms (`"1h30m"`, `"5m30s"`).
pub fn parse_duration_seconds(raw: &str) -> Result<u64> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        bail!("Duration must not be empty");
    }
    if let Ok(plain) = trimmed.parse::<u64>() {
        return validate_positive_timeout(plain, raw);
    }
    let total = parse_compound_duration(trimmed)?;
    validate_positive_timeout(total, raw)
}

/// Parse an optional duration string where `"0"`, `"0s"`, `"off"`, or `"none"` disables
/// the watchdog (`Ok(None)`), and any positive duration returns `Ok(Some(secs))`.
pub fn parse_optional_duration_seconds(raw: &str) -> Result<Option<u64>> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        bail!("Duration must not be empty");
    }
    if matches!(
        trimmed.to_ascii_lowercase().as_str(),
        "0" | "0s" | "0m" | "0h" | "off" | "none" | "disabled"
    ) {
        return Ok(None);
    }
    parse_duration_seconds(trimmed).map(Some)
}

fn validate_positive_timeout(secs: u64, raw: &str) -> Result<u64> {
    if secs == 0 {
        bail!("Timeout must be at least 1 second (got {raw})");
    }
    if secs > MAX_TIMEOUT_SECONDS {
        bail!("Timeout {raw} exceeds maximum of {MAX_TIMEOUT_SECONDS}s (24h)");
    }
    Ok(secs)
}

fn parse_compound_duration(input: &str) -> Result<u64> {
    let bytes = input.as_bytes();
    let mut i = 0;
    let mut total: u64 = 0;
    let mut saw_part = false;
    while i < bytes.len() {
        let num_start = i;
        while i < bytes.len() && bytes[i].is_ascii_digit() {
            i += 1;
        }
        if i == num_start || i >= bytes.len() {
            bail!("Invalid duration: {input} (use e.g. 600, 20m, 1h30m)");
        }
        let qty: u64 = input[num_start..i]
            .parse()
            .map_err(|_| anyhow::anyhow!("Invalid duration number in: {input}"))?;
        let unit = bytes[i].to_ascii_lowercase();
        i += 1;
        let mult: u64 = match unit {
            b's' => 1,
            b'm' => 60,
            b'h' => 3600,
            _ => bail!("Invalid duration unit in: {input} (supported units: s, m, h)"),
        };
        total = total
            .checked_add(
                qty.checked_mul(mult)
                    .ok_or_else(|| anyhow::anyhow!("Duration overflow: {input}"))?,
            )
            .ok_or_else(|| anyhow::anyhow!("Duration overflow: {input}"))?;
        saw_part = true;
    }
    if !saw_part {
        bail!("Invalid duration: {input}");
    }
    Ok(total)
}

/// Format seconds cleanly for human-readable diagnostics (e.g. `45s`, `5m`, `1h30m`).
pub fn format_duration(secs: u64) -> String {
    if secs < 60 {
        return format!("{secs}s");
    }
    let hours = secs / 3600;
    let mins = (secs % 3600) / 60;
    let rem = secs % 60;
    let mut out = String::new();
    if hours > 0 {
        out.push_str(&format!("{hours}h"));
    }
    if mins > 0 {
        out.push_str(&format!("{mins}m"));
    }
    if rem > 0 {
        out.push_str(&format!("{rem}s"));
    }
    out
}

fn ansi_csi_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| Regex::new(r"\x1b\[[0-9;?]*[A-Za-z]").unwrap())
}

fn libtest_slow_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| {
        Regex::new(
            r"(?:^|[ \t.iF])test[ \t]+([^ \t\r\n]+)[ \t]+has been running for over [0-9]+ seconds",
        )
        .unwrap()
    })
}

fn libtest_finish_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| {
        Regex::new(r"^[ \t]*test[ \t]+([^ \t\r\n]+)[ \t]+\.\.\.[ \t]+(ok|FAILED|ignored)").unwrap()
    })
}

fn libtest_quiet_fail_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| Regex::new(r"^[ \t]*([^ \t\r\n]+)[ \t]+---[ \t]+FAILED[ \t]*$").unwrap())
}

fn nextest_slow_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| {
        Regex::new(r"(?-u:\b)SLOW[ \t]+\[[ \t]*[0-9]+(?:\.[0-9]+)?s\][ \t]+(.+?)[ \t]*$").unwrap()
    })
}

fn nextest_done_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| {
        Regex::new(
            r"(?-u:\b)(PASS|FAIL|LEAK|SKIP|TIMEOUT|ABORT|EXECFAIL)[ \t]+\[[ \t]*[0-9]+(?:\.[0-9]+)?s\][ \t]+(.+?)[ \t]*$",
        )
        .unwrap()
    })
}

fn pytest_fail_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| Regex::new(r"^[ \t]*FAILED[ \t]+([^\s]+::[^\s]+)").unwrap())
}

fn suite_reset_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| {
        Regex::new(
            r"test result:[ \t]+(?:ok|FAILED)\.|Summary[ \t]+\[[ \t]*[0-9]+(?:\.[0-9]+)?s\][ \t]+[0-9]+[ \t]+tests?[ \t]+run:|error:[ \t]+(?:test failed|test run failed|process didn't exit successfully)",
        )
        .unwrap()
    })
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct FlaggedTest {
    name: String,
    flagged_at: Instant,
}

/// Trigger details emitted when [`HungTestDetector`] concludes a test is stuck.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HungTestAlert {
    pub tests: Vec<String>,
    pub silent_for: Duration,
}

/// Stream identifier for [`HungTestDetector::feed_stream`] so stdout, stderr, and
/// redirected log files never interleave partial lines.
pub const STREAM_STDOUT: u64 = 1;
pub const STREAM_STDERR: u64 = 2;
const STREAM_LOG_BASE: u64 = 3;

/// Deterministic hung-test state machine fed by test output streams.
///
/// Watches for Rust `libtest` (`test <name> has been running for over 60 seconds`) and
/// `cargo-nextest` (`SLOW [ ... ] <name>`) warnings. Legitimate slow tests clear their
/// flag upon completing (`test <name> ... ok`, `PASS [...]`, `test result: ...`, or
/// `Summary [...]`). If at least one test remains flagged AND no non-warning output has
/// arrived for `grace`, [`Self::check_hung`] fires with the exact stuck test name(s).
#[derive(Debug)]
pub struct HungTestDetector {
    pending: HashMap<u64, Vec<u8>>,
    flagged: Vec<FlaggedTest>,
    failed: Vec<String>,
    last_progress_at: Instant,
}

impl HungTestDetector {
    pub fn new(started_at: Instant) -> Self {
        Self {
            pending: HashMap::new(),
            flagged: Vec::new(),
            failed: Vec::new(),
            last_progress_at: started_at,
        }
    }

    /// Feed raw bytes on the default stream (`STREAM_STDOUT`).
    pub fn feed(&mut self, bytes: &[u8], now: Instant) {
        self.feed_stream(STREAM_STDOUT, bytes, now);
    }

    /// Feed raw bytes observed on a specific stream (stdout, stderr, or a redirected log file).
    pub fn feed_stream(&mut self, stream_id: u64, bytes: &[u8], now: Instant) {
        if bytes.is_empty() {
            return;
        }
        if !self.pending.contains_key(&stream_id) && self.pending.len() >= MAX_TRACKED_LOG_FILES + 2
        {
            return;
        }
        let mut saw_newline = false;
        let mut completed_lines: Vec<String> = Vec::new();
        let partial_preview = {
            let buf = self.pending.entry(stream_id).or_default();
            for &b in bytes {
                if b == b'\n' || b == b'\r' {
                    saw_newline = true;
                    if !buf.is_empty() {
                        completed_lines.push(String::from_utf8_lossy(buf).into_owned());
                        buf.clear();
                    }
                } else if buf.len() < MAX_PENDING_BYTES {
                    buf.push(b);
                }
            }
            if !saw_newline && bytes.iter().any(|b| !b.is_ascii_whitespace()) {
                Some(String::from_utf8_lossy(buf).into_owned())
            } else {
                None
            }
        };
        for line in completed_lines {
            self.process_line(&line, now);
        }
        // In `cargo test -q`, passing tests emit `.` / `i` without newlines until 87 chars.
        // Treat non-whitespace partial chunks that aren't clearly a slow warning as progress.
        if let Some(preview) = partial_preview {
            let clean = strip_ansi(&preview);
            if !clean.contains("SLOW [")
                && !clean.contains("has been running for over")
                && !libtest_slow_re().is_match(&clean)
                && !nextest_slow_re().is_match(&clean)
            {
                self.last_progress_at = now;
            }
        }
    }

    fn process_line(&mut self, raw_line: &str, now: Instant) {
        let line = strip_ansi(raw_line);
        let trimmed = line.trim();
        if trimmed.is_empty() {
            return;
        }

        if suite_reset_re().is_match(trimmed) {
            self.flagged.clear();
            self.last_progress_at = now;
            return;
        }

        if let Some(caps) = libtest_slow_re().captures(trimmed) {
            if let Some(m) = caps.get(1) {
                self.flag_test(m.as_str(), now);
            }
            return;
        }

        if let Some(caps) = nextest_slow_re().captures(trimmed) {
            if let Some(m) = caps.get(1) {
                self.flag_test(normalize_nextest_target(m.as_str()), now);
            }
            return;
        }

        if let Some(caps) = libtest_finish_re().captures(trimmed)
            && let Some(m) = caps.get(1)
        {
            if caps.get(2).map(|s| s.as_str()) == Some("FAILED") {
                self.record_failed_test(m.as_str());
            }
            self.clear_test(m.as_str());
            self.last_progress_at = now;
            return;
        }

        if let Some(caps) = libtest_quiet_fail_re().captures(trimmed)
            && let Some(m) = caps.get(1)
        {
            self.record_failed_test(m.as_str());
            self.clear_test(m.as_str());
            self.last_progress_at = now;
            return;
        }

        if let Some(caps) = nextest_done_re().captures(trimmed)
            && let Some(status) = caps.get(1)
            && let Some(m) = caps.get(2)
        {
            let name = normalize_nextest_target(m.as_str());
            if matches!(status.as_str(), "FAIL" | "TIMEOUT" | "ABORT" | "EXECFAIL") {
                self.record_failed_test(name);
            }
            self.clear_test(name);
            self.last_progress_at = now;
            return;
        }

        if let Some(caps) = pytest_fail_re().captures(trimmed)
            && let Some(m) = caps.get(1)
        {
            self.record_failed_test(m.as_str());
            self.last_progress_at = now;
            return;
        }

        // Any other non-empty line is forward progress (compiler output, test logs, etc.).
        self.last_progress_at = now;
    }

    fn flag_test(&mut self, name: &str, now: Instant) {
        if self.flagged.iter().any(|f| f.name == name) {
            // Preserve the original warning timestamp so repeated `SLOW [...]` reminders
            // for the same test never reset the hung-test countdown.
            return;
        }
        if self.flagged.len() < MAX_FLAGGED_TESTS {
            self.flagged.push(FlaggedTest {
                name: name.to_string(),
                flagged_at: now,
            });
        }
    }

    fn clear_test(&mut self, name: &str) {
        self.flagged.retain(|f| f.name != name);
    }

    fn record_failed_test(&mut self, raw: &str) {
        let name = raw.trim();
        if name.is_empty()
            || name.len() > MAX_TEST_NAME_LEN
            || self.failed.len() >= MAX_FAILED_TESTS
        {
            return;
        }
        if !self.failed.iter().any(|existing| existing == name) {
            self.failed.push(name.to_owned());
        }
    }

    /// Distinct failing test names observed on monitored streams (bounded to `MAX_FAILED_TESTS`).
    pub fn failed_tests(&self) -> Vec<String> {
        self.failed.clone()
    }

    /// Return an alert if at least one test is flagged and no progress has occurred for `grace`.
    pub fn check_hung(&self, now: Instant, grace: Duration) -> Option<HungTestAlert> {
        let latest_flagged = self.flagged.iter().map(|f| f.flagged_at).max()?;
        let silent_since = self.last_progress_at.max(latest_flagged);
        let silent_for = now.saturating_duration_since(silent_since);
        if silent_for >= grace {
            Some(HungTestAlert {
                tests: self.flagged.iter().map(|f| f.name.clone()).collect(),
                silent_for,
            })
        } else {
            None
        }
    }

    /// Currently flagged slow tests (for tests/diagnostics).
    pub fn flagged_tests(&self) -> Vec<&str> {
        self.flagged.iter().map(|f| f.name.as_str()).collect()
    }

    /// Drop buffered partial-line state for a closed redirected log stream.
    pub fn evict_stream(&mut self, stream_id: u64) {
        self.pending.remove(&stream_id);
    }
}

fn strip_ansi(text: &str) -> std::borrow::Cow<'_, str> {
    if text.contains('\x1b') {
        ansi_csi_re().replace_all(text, "")
    } else {
        std::borrow::Cow::Borrowed(text)
    }
}

/// Strip leading `TRY N ` and `( 1/42) ` prefixes from nextest test labels so `SLOW` and
/// `PASS`/`FAIL`/`ABORT` lines for the same test normalize identically.
fn normalize_nextest_target(raw: &str) -> &str {
    let mut cur = raw.trim();
    loop {
        if let Some(after_try) = cur.strip_prefix("TRY ") {
            let trimmed = after_try.trim_start();
            let digits = trimmed.bytes().take_while(|b| b.is_ascii_digit()).count();
            if digits > 0 && trimmed.as_bytes().get(digits) == Some(&b' ') {
                cur = trimmed[digits..].trim_start();
                continue;
            }
        }
        if let Some(rest) = cur.strip_prefix('(')
            && let Some((counter, after)) = rest.split_once(')')
            && counter.contains('/')
            && counter
                .chars()
                .all(|c| c.is_ascii_digit() || c == '/' || c.is_ascii_whitespace())
        {
            cur = after.trim_start();
            continue;
        }
        break;
    }
    cur.trim()
}

/// Tail regular log files that processes inside a payload cgroup redirected stdout/stderr to
/// (e.g. `exec > /path/to/scratch.log 2>&1`).
#[derive(Debug)]
pub struct RedirectedLogFollower {
    started_at: SystemTime,
    offsets: HashMap<PathBuf, (u64, u64)>,
    next_stream_id: u64,
}

impl RedirectedLogFollower {
    pub fn new(started_at: SystemTime) -> Self {
        Self {
            started_at,
            offsets: HashMap::new(),
            next_stream_id: STREAM_LOG_BASE,
        }
    }

    /// Scan `cgroup_dir/cgroup.procs`, discover regular files on fd 1 or fd 2, evict closed
    /// paths, and read newly appended chunks **without** holding the detector mutex.
    ///
    /// Returns `(chunks, evicted_stream_ids)` to apply to [`HungTestDetector`].
    pub fn poll_cgroup_chunks(&mut self, cgroup_dir: &Path) -> (Vec<(u64, Vec<u8>)>, Vec<u64>) {
        let pids = cgroup_pids(cgroup_dir);
        let mut candidates = HashSet::new();
        for pid in pids {
            for fd in ["1", "2"] {
                let link = PathBuf::from(format!("/proc/{pid}/fd/{fd}"));
                let Ok(target) = std::fs::read_link(&link) else {
                    continue;
                };
                if is_candidate_log_path(&target) {
                    candidates.insert(target);
                }
            }
        }
        let mut evicted = Vec::new();
        self.offsets.retain(|path, (stream_id, _)| {
            if candidates.contains(path) {
                true
            } else {
                evicted.push(*stream_id);
                false
            }
        });
        let mut chunks = Vec::new();
        for path in candidates {
            self.collect_new_chunks(&path, &mut chunks);
        }
        (chunks, evicted)
    }

    /// Convenience wrapper that polls `cgroup_dir` and feeds `detector` directly.
    pub fn poll_cgroup(
        &mut self,
        cgroup_dir: &Path,
        detector: &mut HungTestDetector,
        now: Instant,
    ) {
        let (chunks, evicted) = self.poll_cgroup_chunks(cgroup_dir);
        for id in evicted {
            detector.evict_stream(id);
        }
        for (id, buf) in chunks {
            detector.feed_stream(id, &buf, now);
        }
    }

    /// Read appended bytes from `path` safely (`O_NONBLOCK | O_NOFOLLOW` + regular-file check)
    /// and feed `detector`.
    pub fn read_new_bytes(&mut self, path: &Path, detector: &mut HungTestDetector, now: Instant) {
        let mut chunks = Vec::new();
        self.collect_new_chunks(path, &mut chunks);
        for (id, buf) in chunks {
            detector.feed_stream(id, &buf, now);
        }
    }

    fn collect_new_chunks(&mut self, path: &Path, out: &mut Vec<(u64, Vec<u8>)>) {
        if !self.offsets.contains_key(path) && self.offsets.len() >= MAX_TRACKED_LOG_FILES {
            return;
        }
        // Never block on FIFOs or follow symlinks inside /tmp or user workspaces.
        let Ok(mut file) = OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_NONBLOCK | libc::O_NOFOLLOW)
            .open(path)
        else {
            return;
        };
        let Ok(meta) = file.metadata() else {
            return;
        };
        if !meta.file_type().is_file() {
            return;
        }
        // Ignore pre-existing untouched files that were not written during this run.
        if let Ok(mtime) = meta.modified()
            && mtime + Duration::from_secs(2) < self.started_at
        {
            return;
        }
        let len = meta.len();
        let (stream_id, mut pos) = match self.offsets.get(path).copied() {
            Some((id, off)) if off <= len => (id, off),
            // File was truncated: resume from offset 0 so early output is not missed.
            Some((id, _)) => (id, 0),
            // Newly seen file: assign a dedicated stream id and start near the tail if large.
            None => {
                let id = self.next_stream_id;
                self.next_stream_id += 1;
                (id, len.saturating_sub(MAX_LOG_CHUNK_BYTES as u64))
            }
        };
        if len == pos {
            self.offsets
                .entry(path.to_path_buf())
                .or_insert((stream_id, len));
            return;
        }
        if file.seek(SeekFrom::Start(pos)).is_err() {
            return;
        }
        let mut remaining = ((len - pos) as usize).min(MAX_LOG_TICK_BYTES);
        while remaining > 0 {
            let want = remaining.min(MAX_LOG_CHUNK_BYTES);
            let mut buf = vec![0u8; want];
            match file.read(&mut buf) {
                Ok(0) => break,
                Ok(n) => {
                    buf.truncate(n);
                    pos += n as u64;
                    remaining = remaining.saturating_sub(n);
                    out.push((stream_id, buf));
                }
                Err(err) if err.kind() == std::io::ErrorKind::Interrupted => continue,
                Err(_) => break,
            }
        }
        self.offsets.insert(path.to_path_buf(), (stream_id, pos));
    }
}

fn is_candidate_log_path(target: &Path) -> bool {
    let s = target.to_string_lossy();
    target.is_absolute()
        && !s.starts_with("/dev/")
        && !s.starts_with("/proc/")
        && !s.starts_with("/sys/")
        && !s.ends_with(" (deleted)")
}

/// Path to the user systemd cgroup directory for `unit`.
pub fn user_app_cgroup_dir(unit: &str) -> PathBuf {
    // SAFETY: `getuid` is always safe.
    let uid = unsafe { libc::getuid() };
    PathBuf::from(format!(
        "/sys/fs/cgroup/user.slice/user-{uid}.slice/user@{uid}.service/app.slice/{unit}"
    ))
}

fn cgroup_pids(cgroup_dir: &Path) -> Vec<u32> {
    let Ok(text) = std::fs::read_to_string(cgroup_dir.join("cgroup.procs")) else {
        return Vec::new();
    };
    text.lines()
        .filter_map(|line| line.trim().parse::<u32>().ok())
        .collect()
}

/// Capture a concise, redacted snapshot of active processes and threads in `cgroup_dir`
/// right before stopping a timed-out or hung gate unit.
pub fn cgroup_diagnostics(cgroup_dir: &Path) -> Vec<String> {
    let pids = cgroup_pids(cgroup_dir);
    let mut lines = Vec::new();
    for pid in pids.into_iter().take(MAX_DIAG_PROCS) {
        let comm = std::fs::read_to_string(format!("/proc/{pid}/comm"))
            .map(|s| s.trim().to_string())
            .unwrap_or_else(|_| "?".to_string());
        let wchan = std::fs::read_to_string(format!("/proc/{pid}/wchan"))
            .map(|s| s.trim().to_string())
            .unwrap_or_default();
        let threads = summarize_threads(pid);
        let mut entry = format!("pid={pid} comm={}", hidden_text(&comm));
        if !wchan.is_empty() && wchan != "0" {
            entry.push_str(&format!(" wchan={wchan}"));
        }
        if !threads.is_empty() {
            entry.push_str(&format!(" threads=[{}]", threads.join(", ")));
        }
        lines.push(entry);
    }
    lines
}

fn summarize_threads(pid: u32) -> Vec<String> {
    let task_dir = PathBuf::from(format!("/proc/{pid}/task"));
    let Ok(entries) = std::fs::read_dir(&task_dir) else {
        return Vec::new();
    };
    let mut runnable = Vec::new();
    let mut other = Vec::new();
    for entry in entries.filter_map(Result::ok).take(MAX_DIAG_THREAD_SCAN) {
        let tid_str = entry.file_name();
        let tid = tid_str.to_string_lossy();
        if tid == pid.to_string() {
            continue;
        }
        let comm = std::fs::read_to_string(entry.path().join("comm"))
            .map(|s| s.trim().to_string())
            .unwrap_or_else(|_| "?".to_string());
        let state = std::fs::read_to_string(entry.path().join("stat"))
            .ok()
            .and_then(|s| parse_proc_stat_state(&s))
            .unwrap_or('?');
        let label = format!("{}({state})", hidden_text(&comm));
        if state == 'R' {
            runnable.push(label);
        } else {
            other.push(label);
        }
    }
    runnable.sort();
    other.sort();
    runnable.extend(other);
    runnable.truncate(MAX_DIAG_THREADS);
    runnable
}

/// Extract the single-character process state after the final `)` in `/proc/<pid>/stat`.
fn parse_proc_stat_state(stat: &str) -> Option<char> {
    let after_comm = stat.rsplit_once(')')?.1;
    after_comm.trim_start().chars().next()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_duration_accepts_plain_and_compound_and_rejects_invalid() {
        assert_eq!(parse_duration_seconds("600").unwrap(), 600);
        assert_eq!(parse_duration_seconds("45s").unwrap(), 45);
        assert_eq!(parse_duration_seconds("20m").unwrap(), 1200);
        assert_eq!(parse_duration_seconds("2h").unwrap(), 7200);
        assert_eq!(parse_duration_seconds("1h30m").unwrap(), 5400);
        assert_eq!(parse_duration_seconds("5m30s").unwrap(), 330);
        assert_eq!(parse_duration_seconds(" 10M ").unwrap(), 600);

        assert!(parse_duration_seconds("").is_err());
        assert!(parse_duration_seconds("0").is_err());
        assert!(parse_duration_seconds("0s").is_err());
        assert!(parse_duration_seconds("25h").is_err());
        assert!(parse_duration_seconds("10d").is_err());
        assert!(parse_duration_seconds("abc").is_err());
        assert!(parse_duration_seconds("10m5").is_err());

        assert_eq!(parse_optional_duration_seconds("0").unwrap(), None);
        assert_eq!(parse_optional_duration_seconds("0s").unwrap(), None);
        assert_eq!(parse_optional_duration_seconds("off").unwrap(), None);
        assert_eq!(parse_optional_duration_seconds("none").unwrap(), None);
        assert_eq!(parse_optional_duration_seconds("5m").unwrap(), Some(300));
    }

    #[test]
    fn format_duration_renders_compact_human_strings() {
        assert_eq!(format_duration(45), "45s");
        assert_eq!(format_duration(60), "1m");
        assert_eq!(format_duration(300), "5m");
        assert_eq!(format_duration(330), "5m30s");
        assert_eq!(format_duration(5400), "1h30m");
        assert_eq!(format_duration(3600), "1h");
    }

    #[test]
    fn detector_catches_quiet_mode_libtest_hang_even_with_leading_dots() {
        let t0 = Instant::now();
        let mut det = HungTestDetector::new(t0);
        let grace = Duration::from_secs(300);

        det.feed(
            b"....................................... 87/770\n",
            t0 + Duration::from_secs(10),
        );
        det.feed(
            b"...test domain::mail::feedback::worker::tests::writer_backpressure_retains_received_feedback_until_admission_succeeds has been running for over 60 seconds\n",
            t0 + Duration::from_secs(60),
        );
        assert_eq!(
            det.flagged_tests(),
            vec![
                "domain::mail::feedback::worker::tests::writer_backpressure_retains_received_feedback_until_admission_succeeds"
            ]
        );
        assert!(
            det.check_hung(t0 + Duration::from_secs(359), grace)
                .is_none()
        );
        let alert = det
            .check_hung(t0 + Duration::from_secs(360), grace)
            .unwrap();
        assert_eq!(
            alert.tests,
            vec![
                "domain::mail::feedback::worker::tests::writer_backpressure_retains_received_feedback_until_admission_succeeds"
            ]
        );
        assert_eq!(alert.silent_for, Duration::from_secs(300));
    }

    #[test]
    fn detector_keeps_flag_when_sibling_test_prints_dot_then_goes_silent() {
        let t0 = Instant::now();
        let mut det = HungTestDetector::new(t0);
        let grace = Duration::from_secs(300);

        det.feed(
            b"test stuck_a has been running for over 60 seconds\n",
            t0 + Duration::from_secs(60),
        );
        // Sibling test finishes 10s later in quiet mode (no newline).
        det.feed(b".", t0 + Duration::from_secs(70));
        assert_eq!(det.flagged_tests(), vec!["stuck_a"]);
        // Grace is measured from last progress (t0+70), not lost.
        assert!(
            det.check_hung(t0 + Duration::from_secs(369), grace)
                .is_none()
        );
        let alert = det
            .check_hung(t0 + Duration::from_secs(370), grace)
            .unwrap();
        assert_eq!(alert.tests, vec!["stuck_a"]);
    }

    #[test]
    fn detector_clears_slow_test_that_finishes_normally() {
        let t0 = Instant::now();
        let mut det = HungTestDetector::new(t0);
        let grace = Duration::from_secs(300);

        det.feed(
            b"test slow_integration has been running for over 60 seconds\n",
            t0 + Duration::from_secs(60),
        );
        det.feed(
            b"test slow_integration ... ok\n",
            t0 + Duration::from_secs(110),
        );
        assert!(det.flagged_tests().is_empty());
        assert!(
            det.check_hung(t0 + Duration::from_secs(900), grace)
                .is_none()
        );

        // Quiet mode clears on `test result:`.
        det.feed(
            b"...test slow_quiet has been running for over 60 seconds\n",
            t0 + Duration::from_secs(1000),
        );
        det.feed(
            b"\ntest result: ok. 770 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 95.10s\n",
            t0 + Duration::from_secs(1040),
        );
        assert!(det.flagged_tests().is_empty());
        assert!(
            det.check_hung(t0 + Duration::from_secs(2000), grace)
                .is_none()
        );
    }

    #[test]
    fn detector_handles_nextest_repeated_slow_warnings_with_ansi_without_resetting_timer() {
        let t0 = Instant::now();
        let mut det = HungTestDetector::new(t0);
        let grace = Duration::from_secs(180);

        det.feed(
            b"\x1b[1;33mSLOW\x1b[0m [  60.001s] (1/4) mycrate::bin worker::hung_case\n",
            t0 + Duration::from_secs(60),
        );
        // Repeated nextest reminder at 120s must NOT reset the original flagged_at timestamp.
        det.feed(
            b"\x1b[1;33mSLOW\x1b[0m [ 120.002s] (1/4) mycrate::bin worker::hung_case\n",
            t0 + Duration::from_secs(120),
        );
        let alert = det
            .check_hung(t0 + Duration::from_secs(240), grace)
            .unwrap();
        assert_eq!(alert.tests, vec!["mycrate::bin worker::hung_case"]);

        // Passing clears it.
        det.feed(
            b"\x1b[1;32mPASS\x1b[0m [ 125.000s] (2/4) mycrate::bin worker::hung_case\n",
            t0 + Duration::from_secs(245),
        );
        assert!(det.flagged_tests().is_empty());
    }

    #[test]
    fn redirected_log_follower_reads_appended_bytes_and_detects_hang() {
        let tmp = tempfile::tempdir().unwrap();
        let log = tmp.path().join("test.log");
        let start_sys = SystemTime::now();
        let t0 = Instant::now();
        let mut follower = RedirectedLogFollower::new(start_sys);
        let mut det = HungTestDetector::new(t0);

        std::fs::write(&log, "running 10 tests\n.........\n").unwrap();
        follower.read_new_bytes(&log, &mut det, t0 + Duration::from_secs(5));
        assert!(det.flagged_tests().is_empty());

        let mut f = std::fs::OpenOptions::new().append(true).open(&log).unwrap();
        std::io::Write::write_all(
            &mut f,
            b"test redirected::hung_test has been running for over 60 seconds\n",
        )
        .unwrap();
        drop(f);

        follower.read_new_bytes(&log, &mut det, t0 + Duration::from_secs(60));
        assert_eq!(det.flagged_tests(), vec!["redirected::hung_test"]);
        assert!(
            det.check_hung(t0 + Duration::from_secs(360), Duration::from_secs(300))
                .is_some()
        );
    }

    #[test]
    fn parse_proc_stat_state_handles_parens_in_comm() {
        assert_eq!(
            parse_proc_stat_state("1234 (weird (name)) R 1 2 3"),
            Some('R')
        );
        assert_eq!(
            parse_proc_stat_state("1234 (syncapp_server) S 1 2 3"),
            Some('S')
        );
    }

    #[test]
    fn detector_keeps_stdout_and_stderr_partial_lines_isolated() {
        let t0 = Instant::now();
        let mut det = HungTestDetector::new(t0);
        det.feed_stream(
            STREAM_STDOUT,
            b"...test worker::interleaved ",
            t0 + Duration::from_secs(60),
        );
        det.feed_stream(
            STREAM_STDERR,
            b"warning: unrelated stderr line\n",
            t0 + Duration::from_secs(60),
        );
        det.feed_stream(
            STREAM_STDOUT,
            b"has been running for over 60 seconds\n",
            t0 + Duration::from_secs(60),
        );
        assert_eq!(det.flagged_tests(), vec!["worker::interleaved"]);
        assert!(
            det.check_hung(t0 + Duration::from_secs(360), Duration::from_secs(300))
                .is_some()
        );
    }

    #[test]
    fn follower_skips_fifo_without_blocking_and_drains_large_bursts_without_dropping_lines() {
        let tmp = tempfile::tempdir().unwrap();
        let fifo = tmp.path().join("pipe.fifo");
        let c_path = std::ffi::CString::new(fifo.to_str().unwrap()).unwrap();
        // SAFETY: valid C string path and standard POSIX mode.
        let rc = unsafe { libc::mkfifo(c_path.as_ptr(), 0o600) };
        assert_eq!(rc, 0, "mkfifo failed");

        let start_sys = SystemTime::now();
        let t0 = Instant::now();
        let mut follower = RedirectedLogFollower::new(start_sys);
        let mut det = HungTestDetector::new(t0);
        // Must return immediately without blocking on the readerless FIFO.
        follower.read_new_bytes(&fifo, &mut det, t0 + Duration::from_secs(1));
        assert!(det.flagged_tests().is_empty());

        // Large >64 KiB burst after slow warning must still see `test result: ok.` in the middle.
        let log = tmp.path().join("burst.log");
        std::fs::write(
            &log,
            "test burst::slow has been running for over 60 seconds\n",
        )
        .unwrap();
        follower.read_new_bytes(&log, &mut det, t0 + Duration::from_secs(60));
        assert_eq!(det.flagged_tests(), vec!["burst::slow"]);

        let mut f = OpenOptions::new().append(true).open(&log).unwrap();
        std::io::Write::write_all(&mut f, b"test result: ok. 1 passed; 0 failed;\n").unwrap();
        let pad = vec![b'x'; 90 * 1024];
        std::io::Write::write_all(&mut f, &pad).unwrap();
        std::io::Write::write_all(&mut f, b"\n").unwrap();
        drop(f);

        follower.read_new_bytes(&log, &mut det, t0 + Duration::from_secs(65));
        assert!(det.flagged_tests().is_empty());
    }

    #[test]
    fn nextest_normalizes_padded_counters_try_prefix_and_abort() {
        let t0 = Instant::now();
        let mut det = HungTestDetector::new(t0);
        det.feed(
            b"SLOW [  60.001s] ( 1/42) TRY 2 crate::bin case_one\n",
            t0 + Duration::from_secs(60),
        );
        assert_eq!(det.flagged_tests(), vec!["crate::bin case_one"]);
        det.feed(
            b"ABORT [  72.100s] ( 3/42) TRY 2 crate::bin case_one\n",
            t0 + Duration::from_secs(72),
        );
        assert!(det.flagged_tests().is_empty());
        // `TRY ` without leading digits must not be stripped.
        assert_eq!(normalize_nextest_target("TRY alpha"), "TRY alpha");
        assert_eq!(normalize_nextest_target("TRY 2 alpha"), "alpha");
    }

    #[test]
    fn hung_detector_enforces_stream_cap_eviction_flagged_cap_and_partial_slow_guard() {
        let t0 = Instant::now();
        let mut det = HungTestDetector::new(t0);

        // Fill exactly MAX_TRACKED_LOG_FILES + 2 streams with partial lines; next stream is ignored.
        let max_streams = (MAX_TRACKED_LOG_FILES + 2) as u64;
        for sid in 1..=max_streams {
            det.feed_stream(sid, b"partial", t0);
        }
        let overflow_sid = max_streams + 1;
        det.feed_stream(
            overflow_sid,
            b"test dropped::case has been running for over 60 seconds\n",
            t0,
        );
        assert!(
            det.flagged_tests().is_empty(),
            "stream beyond cap must be ignored"
        );

        // Evicting one stream frees a slot so the previously dropped stream is accepted.
        det.evict_stream(1);
        det.feed_stream(
            overflow_sid,
            b"test accepted::case has been running for over 60 seconds\n",
            t0 + Duration::from_secs(1),
        );
        assert_eq!(det.flagged_tests(), vec!["accepted::case"]);

        // Partial chunk containing a slow warning prefix must NOT count as forward progress.
        let t1 = t0 + Duration::from_secs(10);
        det.feed_stream(overflow_sid, b"SLOW [ 60.0s] partial", t1);
        det.feed_stream(overflow_sid, b" has been running for over 60", t1);
        assert!(
            det.check_hung(t0 + Duration::from_secs(11), Duration::from_secs(10))
                .is_some(),
            "partial slow warning text must not reset hung grace timer"
        );

        // Flagged test list caps cleanly at MAX_FLAGGED_TESTS (128).
        let mut cap_det = HungTestDetector::new(t0);
        for i in 0..=(MAX_FLAGGED_TESTS + 5) {
            let line = format!("test cap::t_{i} has been running for over 60 seconds\n");
            cap_det.feed(line.as_bytes(), t0);
        }
        assert_eq!(cap_det.flagged_tests().len(), MAX_FLAGGED_TESTS);
    }

    #[test]
    fn detector_records_failed_tests_across_libtest_nextest_and_pytest() {
        let t0 = Instant::now();
        let mut det = HungTestDetector::new(t0);
        det.feed(
            b"test alpha::ok_case ... ok\n\
              test alpha::bad_case ... FAILED\n\
              test alpha::bad_case ... FAILED\n\
              beta::quiet_bad --- FAILED\n\
                  PASS [  0.100s] ( 1/4) pkg::bin gamma::ok_nextest\n\
                  FAIL [  1.250s] ( 2/4) pkg::bin gamma::bad_nextest\n\
              FAILED tests/test_billing.py::test_rounding - AssertionError\n",
            t0,
        );
        assert_eq!(
            det.failed_tests(),
            vec![
                "alpha::bad_case",
                "beta::quiet_bad",
                "pkg::bin gamma::bad_nextest",
                "tests/test_billing.py::test_rounding",
            ]
        );
    }
}
