//! Sandboxed Bombadil UI fuzz driver (`order-up-verifier fuzz-driver`).
//!
//! Runs inside `bwrap --unshare-all --cap-drop ALL` launched by `nix/kitchen-fuzz.nix`:
//! starts the application under test on loopback via `ORDER_UP_BROWSER_APP`, waits for
//! `ready_url`, executes `bombadil browser test` with deterministic `BOMBADIL_SEED` and
//! `BOMBADIL_MAX_STEPS` against the read-only base-frozen `/spec/<spec_rel>`, optionally
//! runs `bombadil browser shrink` on violation, and emits a bounded `UiFuzzEvidence` JSON
//! record on stdout.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::os::fd::{FromRawFd, OwnedFd};
use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
use std::path::{Component, Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use anyhow::{anyhow, bail, ensure, Context, Result};
use order_up_adapters::verifier::{UiFuzzEvidence, UiFuzzTraceStep};
use serde::Deserialize;
use serde_json::Value;
use sha2::{Digest, Sha256};
use url::Url;

const READINESS_TIMEOUT: Duration = Duration::from_secs(30);
const READINESS_REQUEST_TIMEOUT: Duration = Duration::from_millis(500);
const READINESS_POLL_INTERVAL: Duration = Duration::from_millis(150);
const MAX_REPRODUCER_STEPS: usize = 64;
const MAX_VIOLATED_PROPERTIES: usize = 32;
const MAX_TRACE_LINE_BYTES: usize = 256 * 1024;
const MAX_VERIFIED_SPEC_FILE_BYTES: u64 = 1024 * 1024;
const MAX_VERIFIED_SPEC_FILES: usize = 32;

#[derive(Debug, Deserialize)]
struct FuzzDriverInput {
    app: AppSpec,
    fuzz: FuzzSpec,
}

#[derive(Debug, Deserialize)]
struct AppSpec {
    start: Vec<String>,
    ready_url: String,
}

#[derive(Debug, Deserialize)]
struct FuzzSpec {
    spec_rel: String,
    spec_label: String,
    spec_sha256: BTreeMap<String, String>,
    seed: u64,
    time_budget_secs: u64,
    max_steps: u64,
    shrink_budget_secs: u64,
    invariants: Vec<String>,
    shadow: bool,
}

/// Copies the base-frozen spec files from the bind-mounted `/spec` directory into
/// a private sandbox-local `tmpfs` directory while verifying every file's SHA-256
/// digest against the verifier-supplied manifest. Because `/tmp` inside `bwrap`
/// is an isolated in-memory `tmpfs` unreachable from host processes and from the
/// nested-`bwrap` app sandbox, this eliminates any same-UID TOCTOU tamper window.
fn stage_verified_spec(
    src_root: &Path,
    dst_root: &Path,
    spec_rel: &str,
    expected_sha256: &BTreeMap<String, String>,
) -> Result<PathBuf> {
    ensure!(
        !expected_sha256.is_empty() && expected_sha256.len() <= MAX_VERIFIED_SPEC_FILES,
        "Invalid base-frozen spec digest manifest"
    );
    ensure!(
        expected_sha256.contains_key(spec_rel),
        "Base-frozen spec entry `{spec_rel}` missing from digest manifest"
    );
    let _ = std::fs::remove_dir_all(dst_root);
    std::fs::create_dir_all(dst_root)?;

    for (rel, expected_hex) in expected_sha256 {
        let rel_path = Path::new(rel);
        ensure!(
            !rel.is_empty()
                && !rel_path.is_absolute()
                && rel_path
                    .components()
                    .all(|c| matches!(c, Component::Normal(_))),
            "Invalid relative spec path `{rel}`"
        );
        let src_path = src_root.join(rel_path);
        let file = std::fs::OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_NOFOLLOW)
            .open(&src_path)
            .with_context(|| format!("open base-frozen spec `{rel}` inside sandbox"))?;
        let meta = file
            .metadata()
            .with_context(|| format!("stat base-frozen spec `{rel}` inside sandbox"))?;
        ensure!(
            meta.file_type().is_file(),
            "base-frozen spec `{rel}` inside sandbox is not a regular file"
        );
        ensure!(
            meta.len() <= MAX_VERIFIED_SPEC_FILE_BYTES,
            "base-frozen spec `{rel}` exceeds maximum size"
        );
        let mut bytes = Vec::new();
        file.take(MAX_VERIFIED_SPEC_FILE_BYTES + 1)
            .read_to_end(&mut bytes)
            .with_context(|| format!("read base-frozen spec `{rel}` inside sandbox"))?;
        ensure!(
            (bytes.len() as u64) <= MAX_VERIFIED_SPEC_FILE_BYTES,
            "base-frozen spec `{rel}` exceeds maximum size"
        );
        let actual_hex = hex::encode(Sha256::digest(&bytes));
        ensure!(
            actual_hex == *expected_hex,
            "Base-frozen spec digest mismatch for `{rel}`"
        );
        let dst_path = dst_root.join(rel_path);
        if let Some(parent) = dst_path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        std::fs::write(&dst_path, &bytes)?;
        std::fs::set_permissions(&dst_path, std::fs::Permissions::from_mode(0o400))?;
    }

    Ok(dst_root.join(spec_rel))
}

struct ManagedChild {
    child: Child,
}

impl ManagedChild {
    fn spawn_app(app_wrapper: &str, port: u16, start_args: &[String]) -> Result<Self> {
        let stderr_dup = dup_stderr()?;
        let path_env = std::env::var_os("PATH").unwrap_or_default();
        let mut cmd = Command::new(app_wrapper);
        cmd.arg(port.to_string())
            .args(start_args)
            .stdin(Stdio::null())
            .stdout(Stdio::from(stderr_dup))
            .stderr(Stdio::inherit())
            .env_clear()
            .env("PATH", path_env);
        let child = cmd
            .spawn()
            .with_context(|| format!("spawn app wrapper {app_wrapper}"))?;
        Ok(Self { child })
    }

    fn has_exited(&mut self) -> Result<bool> {
        Ok(self.child.try_wait()?.is_some())
    }

    fn kill_and_reap(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

impl Drop for ManagedChild {
    fn drop(&mut self) {
        self.kill_and_reap();
    }
}

fn dup_stderr() -> Result<OwnedFd> {
    // SAFETY: fcntl(F_DUPFD_CLOEXEC) duplicates STDERR_FILENO to a new owned descriptor.
    let fd = unsafe { libc::fcntl(libc::STDERR_FILENO, libc::F_DUPFD_CLOEXEC, 3) };
    if fd < 0 {
        return Err(std::io::Error::last_os_error()).context("dup stderr");
    }
    // SAFETY: `fd` is a newly created valid descriptor owned by this process.
    Ok(unsafe { OwnedFd::from_raw_fd(fd) })
}

fn probe_http_ready(addr: SocketAddr, host_header: &str, path: &str) -> bool {
    let Ok(mut stream) = TcpStream::connect_timeout(&addr, READINESS_REQUEST_TIMEOUT) else {
        return false;
    };
    let _ = stream.set_read_timeout(Some(READINESS_REQUEST_TIMEOUT));
    let _ = stream.set_write_timeout(Some(READINESS_REQUEST_TIMEOUT));
    let req = format!("GET {path} HTTP/1.1\r\nHost: {host_header}\r\nConnection: close\r\n\r\n");
    if stream.write_all(req.as_bytes()).is_err() {
        return false;
    }
    let mut buf = [0u8; 256];
    let Ok(n) = stream.read(&mut buf) else {
        return false;
    };
    if n == 0 {
        return false;
    }
    let head = String::from_utf8_lossy(&buf[..n]);
    let Some(status_line) = head.lines().next() else {
        return false;
    };
    let code = status_line
        .split_whitespace()
        .nth(1)
        .and_then(|c| c.parse::<u16>().ok());
    matches!(code, Some(200..=399))
}

fn wait_for_ready(ready_url: &Url, app: &mut ManagedChild) -> Result<()> {
    let port = ready_url
        .port()
        .ok_or_else(|| anyhow!("ready_url missing explicit port"))?;
    let addr: SocketAddr = format!("127.0.0.1:{port}").parse()?;
    let host_header = format!("127.0.0.1:{port}");
    let path = ready_url.path();
    let deadline = Instant::now() + READINESS_TIMEOUT;
    loop {
        if app.has_exited()? {
            bail!("application exited before reaching readiness");
        }
        if probe_http_ready(addr, &host_header, path) {
            return Ok(());
        }
        if Instant::now() >= deadline {
            bail!(
                "application did not reach readiness within {}s",
                READINESS_TIMEOUT.as_secs()
            );
        }
        std::thread::sleep(READINESS_POLL_INTERVAL);
    }
}

fn sanitize_bounded(raw: &str, max_len: usize) -> String {
    let cleaned: String = raw
        .chars()
        .map(|c| if c.is_control() { ' ' } else { c })
        .collect();
    let trimmed = cleaned.trim();
    if trimmed.len() <= max_len {
        return trimmed.to_owned();
    }
    let mut end = max_len;
    while !trimmed.is_char_boundary(end) && end > 0 {
        end -= 1;
    }
    trimmed[..end].to_owned()
}

fn summarize_action(val: &Value) -> String {
    if let Some(s) = val.as_str() {
        return sanitize_bounded(s, 200);
    }
    if let Some(obj) = val.as_object() {
        if obj.len() == 1 {
            let (kind, body) = obj.iter().next().unwrap();
            let detail = match body {
                Value::Null => String::new(),
                Value::String(s) => format!("({s})"),
                Value::Object(m) => {
                    if let Some(name) = m.get("name").and_then(Value::as_str) {
                        format!("({name})")
                    } else if let Some(text) = m.get("text").and_then(Value::as_str) {
                        format!("({text})")
                    } else if let Some(href) = m
                        .get("fingerprint")
                        .and_then(|f| f.get("href"))
                        .and_then(Value::as_str)
                    {
                        format!("(href={href})")
                    } else if let Some(tag) = m
                        .get("fingerprint")
                        .and_then(|f| f.get("tag"))
                        .and_then(Value::as_str)
                    {
                        format!("(<{tag}>)")
                    } else if let Some(url) = m.get("url").and_then(Value::as_str) {
                        format!("({url})")
                    } else {
                        String::new()
                    }
                }
                _ => String::new(),
            };
            return sanitize_bounded(&format!("{kind}{detail}"), 200);
        }
    }
    sanitize_bounded(&val.to_string(), 200)
}

#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct ParsedBombadilTrace {
    pub steps_executed: u64,
    pub violated_properties: Vec<String>,
    pub reproducer: Vec<UiFuzzTraceStep>,
}

struct TraceAccumulator {
    steps_executed: u64,
    seen_props: BTreeSet<String>,
    violated_properties: Vec<String>,
    first_step: Option<UiFuzzTraceStep>,
    tail_steps: VecDeque<UiFuzzTraceStep>,
}

impl TraceAccumulator {
    fn new() -> Self {
        Self {
            steps_executed: 0,
            seen_props: BTreeSet::new(),
            violated_properties: Vec::new(),
            first_step: None,
            tail_steps: VecDeque::with_capacity(MAX_REPRODUCER_STEPS),
        }
    }

    fn ingest_line(&mut self, line_idx: u64, line: &str) {
        let trimmed = line.trim();
        if trimmed.is_empty() {
            return;
        }
        let Ok(row) = serde_json::from_str::<Value>(trimmed) else {
            return;
        };
        let step_num = row.get("index").and_then(Value::as_u64).unwrap_or(line_idx);
        let meta = row.get("metadata").unwrap_or(&row);
        self.steps_executed = self.steps_executed.saturating_add(1);

        let url = meta
            .get("url")
            .and_then(Value::as_str)
            .or_else(|| {
                meta.get("state")
                    .and_then(|s| s.get("url"))
                    .and_then(Value::as_str)
            })
            .map(|u| sanitize_bounded(u, 400))
            .filter(|u| !u.is_empty());

        let action = meta
            .get("action")
            .filter(|a| !a.is_null())
            .map(summarize_action)
            .filter(|a| !a.is_empty())
            .unwrap_or_else(|| {
                if step_num == 0 {
                    "InitialLoad".to_owned()
                } else {
                    "State".to_owned()
                }
            });

        let mut step_violation = None;
        if let Some(violations) = meta.get("violations").and_then(Value::as_array) {
            for v in violations {
                let name = v
                    .get("name")
                    .and_then(Value::as_str)
                    .map(|s| sanitize_bounded(s, 200))
                    .filter(|s| !s.is_empty());
                if let Some(prop) = name {
                    if self.seen_props.len() < MAX_VIOLATED_PROPERTIES
                        && self.seen_props.insert(prop.clone())
                    {
                        self.violated_properties.push(prop.clone());
                    }
                    if step_violation.is_none() {
                        step_violation = Some(prop);
                    }
                }
            }
        }

        let step = UiFuzzTraceStep {
            step: step_num,
            action,
            url,
            violation: step_violation,
        };
        // Retain step 0 plus a sliding tail window so the violating final steps
        // are always preserved even on long traces (> MAX_REPRODUCER_STEPS).
        if self.first_step.is_none() {
            self.first_step = Some(step);
        } else {
            let tail_cap = MAX_REPRODUCER_STEPS.saturating_sub(1);
            if tail_cap > 0 {
                if self.tail_steps.len() >= tail_cap {
                    self.tail_steps.pop_front();
                }
                self.tail_steps.push_back(step);
            }
        }
    }

    fn finish(self) -> ParsedBombadilTrace {
        let mut reproducer =
            Vec::with_capacity(usize::from(self.first_step.is_some()) + self.tail_steps.len());
        if let Some(first) = self.first_step {
            reproducer.push(first);
        }
        reproducer.extend(self.tail_steps);
        ParsedBombadilTrace {
            steps_executed: self.steps_executed,
            violated_properties: self.violated_properties,
            reproducer,
        }
    }
}

/// Reads a single `\n`-terminated line up to `max_bytes`, discarding any excess bytes
/// on oversized lines so streaming never buffers unbounded memory and never truncates
/// subsequent lines. Returns `Ok(None)` at EOF, `Ok(Some(truncated))` otherwise.
fn read_bounded_line<R: BufRead>(
    reader: &mut R,
    buf: &mut Vec<u8>,
    max_bytes: usize,
) -> std::io::Result<Option<bool>> {
    buf.clear();
    let mut read_any = false;
    let mut truncated = false;
    loop {
        let available = reader.fill_buf()?;
        if available.is_empty() {
            return Ok(read_any.then_some(truncated));
        }
        read_any = true;
        let (chunk, done) = match available.iter().position(|&b| b == b'\n') {
            Some(pos) => (&available[..=pos], true),
            None => (available, false),
        };
        let remaining = max_bytes.saturating_sub(buf.len());
        if remaining > 0 {
            let take = remaining.min(chunk.len());
            buf.extend_from_slice(&chunk[..take]);
            if take < chunk.len() {
                truncated = true;
            }
        } else {
            truncated = true;
        }
        let consumed = chunk.len();
        reader.consume(consumed);
        if done {
            return Ok(Some(truncated));
        }
    }
}

fn parse_bombadil_trace_reader<R: BufRead>(mut reader: R) -> Result<ParsedBombadilTrace> {
    let mut acc = TraceAccumulator::new();
    let mut buf = Vec::with_capacity(4096);
    let mut line_idx: u64 = 0;
    while let Some(truncated) = read_bounded_line(&mut reader, &mut buf, MAX_TRACE_LINE_BYTES)? {
        if !truncated {
            let line = String::from_utf8_lossy(&buf);
            acc.ingest_line(line_idx, &line);
        }
        line_idx = line_idx.saturating_add(1);
    }
    Ok(acc.finish())
}

/// Parses bounded NDJSON output from `bombadil trace --json <trace_path>`.
#[cfg(test)]
pub(crate) fn parse_bombadil_trace_jsonl(jsonl: &str) -> ParsedBombadilTrace {
    parse_bombadil_trace_reader(std::io::Cursor::new(jsonl.as_bytes())).unwrap_or_default()
}

fn read_trace_summary(bombadil_bin: &str, trace_path: &Path) -> Result<ParsedBombadilTrace> {
    let mut child = Command::new(bombadil_bin)
        .args(["trace", "--json"])
        .arg(trace_path)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit())
        .spawn()
        .with_context(|| format!("run {bombadil_bin} trace --json"))?;
    let stdout = child
        .stdout
        .take()
        .ok_or_else(|| anyhow!("bombadil trace --json missing piped stdout"))?;
    let parsed = parse_bombadil_trace_reader(BufReader::new(stdout))?;
    let status = child
        .wait()
        .with_context(|| format!("wait for {bombadil_bin} trace --json"))?;
    ensure!(
        status.success(),
        "bombadil trace --json exited with {:?}",
        status.code()
    );
    Ok(parsed)
}

async fn run_driver() -> Result<i32> {
    let mut raw = Vec::new();
    std::io::stdin().read_to_end(&mut raw)?;
    ensure!(
        !raw.is_empty() && raw.len() <= 256 * 1024,
        "Invalid fuzz-driver stdin payload"
    );
    let input: FuzzDriverInput = serde_json::from_slice(&raw)?;
    let ready_url = Url::parse(&input.app.ready_url)?;
    let port = ready_url
        .port()
        .ok_or_else(|| anyhow!("ready_url missing port"))?;
    let origin_url = format!("http://127.0.0.1:{port}/");

    let app_wrapper = std::env::var("ORDER_UP_BROWSER_APP")
        .context("ORDER_UP_BROWSER_APP environment variable not set")?;
    let bombadil_bin = std::env::var("ORDER_UP_BOMBADIL_BIN")
        .context("ORDER_UP_BOMBADIL_BIN environment variable not set")?;
    let chrome_bin = std::env::var("CHROME").context("CHROME environment variable not set")?;

    let spec_path = stage_verified_spec(
        Path::new("/spec"),
        Path::new("/tmp/order-up-spec-verified"),
        &input.fuzz.spec_rel,
        &input.fuzz.spec_sha256,
    )?;

    let mut app = ManagedChild::spawn_app(&app_wrapper, port, &input.app.start)?;
    if let Err(err) = wait_for_ready(&ready_url, &mut app) {
        eprintln!("fuzz-driver readiness failure: {err:#}");
        return Ok(2);
    }

    let raw_trace = Path::new("/tmp/order-up-fuzz.trace");
    let shrunk_trace = Path::new("/tmp/order-up-fuzz-shrunk.trace");
    let _ = std::fs::remove_file(raw_trace);
    let _ = std::fs::remove_file(shrunk_trace);

    let time_limit_arg = format!("{}s", input.fuzz.time_budget_secs);
    let test_status = Command::new(&bombadil_bin)
        .args([
            "browser",
            "test",
            "--headless",
            "--no-sandbox",
            "--no-screenshots",
            "--exit-on-violation",
            "--time-limit",
            &time_limit_arg,
            "--output-path",
            raw_trace.to_str().unwrap(),
            "--output-path-overwrite",
            &origin_url,
            spec_path.to_str().unwrap(),
        ])
        .env("CHROME", &chrome_bin)
        .env("BOMBADIL_SEED", input.fuzz.seed.to_string())
        .env("BOMBADIL_MAX_STEPS", input.fuzz.max_steps.to_string())
        .stdin(Stdio::null())
        .stdout(Stdio::from(dup_stderr()?))
        .stderr(Stdio::inherit())
        .status()
        .with_context(|| format!("launch {bombadil_bin} browser test"))?;

    let code = test_status.code().unwrap_or(1);
    if code != 0 && code != 2 {
        eprintln!("bombadil browser test failed with exit code {code}");
        return Ok(1);
    }

    let raw_summary = if raw_trace.is_file() {
        read_trace_summary(&bombadil_bin, raw_trace).unwrap_or_default()
    } else {
        ParsedBombadilTrace::default()
    };

    let mut evidence = if code == 0 {
        UiFuzzEvidence {
            passed: true,
            shadow: input.fuzz.shadow,
            seed: input.fuzz.seed,
            spec: Some(input.fuzz.spec_label),
            invariants: input.fuzz.invariants,
            steps_executed: raw_summary.steps_executed,
            original_steps: None,
            shrunk_steps: None,
            shrunk: false,
            violated_properties: Vec::new(),
            reproducer: Vec::new(),
        }
    } else {
        let mut chosen_summary = raw_summary;
        let orig_steps = chosen_summary.steps_executed;
        let mut did_shrink = false;

        if input.fuzz.shrink_budget_secs > 0 && raw_trace.is_file() {
            let shrink_limit = format!("{}s", input.fuzz.shrink_budget_secs);
            let mut shrink_cmd = Command::new(&bombadil_bin);
            shrink_cmd
                .args([
                    "browser",
                    "shrink",
                    "--headless",
                    "--no-sandbox",
                    "--trace",
                    raw_trace.to_str().unwrap(),
                    "--output-path",
                    shrunk_trace.to_str().unwrap(),
                    "--output-path-overwrite",
                    "--time-limit",
                    &shrink_limit,
                    "--parallelism",
                    "1",
                    "--calibration-runs",
                    "1",
                    "--confirmation-runs-max",
                    "2",
                ])
                .env("CHROME", &chrome_bin)
                .env("BOMBADIL_SEED", input.fuzz.seed.to_string())
                .stdin(Stdio::null())
                .stdout(Stdio::from(dup_stderr()?))
                .stderr(Stdio::inherit());
            if let Some(first_prop) = chosen_summary.violated_properties.first() {
                shrink_cmd.args(["--property", first_prop]);
            }
            shrink_cmd.args([&origin_url, spec_path.to_str().unwrap()]);

            if let Ok(st) = shrink_cmd.status() {
                if st.success() && shrunk_trace.is_file() {
                    if let Ok(shrunk_summary) = read_trace_summary(&bombadil_bin, shrunk_trace) {
                        if !shrunk_summary.violated_properties.is_empty()
                            || !shrunk_summary.reproducer.is_empty()
                        {
                            did_shrink = true;
                            chosen_summary = shrunk_summary;
                        }
                    }
                }
            }
        }

        if chosen_summary.violated_properties.is_empty() {
            chosen_summary
                .violated_properties
                .push("property_violation".to_owned());
        }
        let shrunk_steps = chosen_summary.steps_executed;
        UiFuzzEvidence {
            passed: false,
            shadow: input.fuzz.shadow,
            seed: input.fuzz.seed,
            spec: Some(input.fuzz.spec_label),
            invariants: input.fuzz.invariants,
            steps_executed: orig_steps,
            original_steps: Some(orig_steps),
            shrunk_steps: Some(shrunk_steps),
            shrunk: did_shrink,
            violated_properties: chosen_summary.violated_properties,
            reproducer: chosen_summary.reproducer,
        }
    };

    // Ensure non-empty properties never slip into a passing record.
    if evidence.passed {
        evidence.violated_properties.clear();
        evidence.reproducer.clear();
    }

    drop(app);
    println!("{}", serde_json::to_string(&evidence)?);
    std::io::stdout().flush()?;
    Ok(0)
}

pub async fn run_cli<I>(_args: I) -> i32
where
    I: Iterator<Item = String>,
{
    match run_driver().await {
        Ok(code) => code,
        Err(err) => {
            eprintln!("fuzz-driver error: {err:#}");
            1
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_bombadil_trace_jsonl_with_actions_and_violations() {
        let jsonl = concat!(
            r#"{"index":0,"metadata":{"timestamp":1000,"url":"http://127.0.0.1:9301/","action":null,"violations":[]},"payload_bytes":null}"#,
            "\n",
            r#"{"index":1,"metadata":{"timestamp":1500,"url":"http://127.0.0.1:9301/","action":{"Click":{"fingerprint":{"tag":"button"}}},"violations":[{"name":"noHttp5xx","violation":{"reason":"status 500"}}]},"payload_bytes":null}"#,
            "\n"
        );
        let parsed = parse_bombadil_trace_jsonl(jsonl);
        assert_eq!(parsed.steps_executed, 2);
        assert_eq!(parsed.violated_properties, vec!["noHttp5xx"]);
        assert_eq!(parsed.reproducer.len(), 2);
        assert_eq!(parsed.reproducer[0].action, "InitialLoad");
        assert_eq!(parsed.reproducer[1].action, "Click(<button>)");
        assert_eq!(parsed.reproducer[1].violation.as_deref(), Some("noHttp5xx"));
    }

    #[test]
    fn parses_long_trace_preserving_initial_step_and_violating_tail() {
        let mut lines = String::new();
        for i in 0..120u64 {
            let line = if i == 0 {
                format!(
                    r#"{{"index":{i},"metadata":{{"url":"http://127.0.0.1:9301/","action":null,"violations":[]}}}}"#
                )
            } else if i == 119 {
                format!(
                    r#"{{"index":{i},"metadata":{{"url":"http://127.0.0.1:9301/boom","action":{{"Click":{{"name":"CrashBtn"}}}},"violations":[{{"name":"noUncaughtExceptions"}}]}}}}"#
                )
            } else {
                format!(
                    r#"{{"index":{i},"metadata":{{"url":"http://127.0.0.1:9301/step/{i}","action":{{"Click":{{"name":"Step{i}"}}}},"violations":[]}}}}"#
                )
            };
            lines.push_str(&line);
            lines.push('\n');
        }
        let parsed = parse_bombadil_trace_jsonl(&lines);
        assert_eq!(parsed.steps_executed, 120);
        assert_eq!(parsed.reproducer.len(), MAX_REPRODUCER_STEPS);
        assert_eq!(parsed.reproducer[0].step, 0);
        assert_eq!(parsed.reproducer[0].action, "InitialLoad");
        let last = parsed.reproducer.last().expect("violating tail step");
        assert_eq!(last.step, 119);
        assert_eq!(last.action, "Click(CrashBtn)");
        assert_eq!(last.violation.as_deref(), Some("noUncaughtExceptions"));
        assert_eq!(parsed.violated_properties, vec!["noUncaughtExceptions"]);
    }

    #[test]
    fn stage_verified_spec_copies_matching_files_and_rejects_tampering() {
        let td = tempfile::tempdir().unwrap();
        let src = td.path().join("src");
        let dst = td.path().join("dst");
        std::fs::create_dir_all(src.join("helpers")).unwrap();
        let spec_bytes = b"export * from \"@antithesishq/bombadil/browser/defaults\";\n";
        let helper_bytes = b"export const ok = true;\n";
        std::fs::write(src.join("spec.ts"), spec_bytes).unwrap();
        std::fs::write(src.join("helpers/util.ts"), helper_bytes).unwrap();

        let mut manifest = BTreeMap::new();
        manifest.insert(
            "spec.ts".to_owned(),
            hex::encode(Sha256::digest(spec_bytes)),
        );
        manifest.insert(
            "helpers/util.ts".to_owned(),
            hex::encode(Sha256::digest(helper_bytes)),
        );

        let staged = stage_verified_spec(&src, &dst, "spec.ts", &manifest).unwrap();
        assert_eq!(std::fs::read(&staged).unwrap(), spec_bytes);
        assert_eq!(
            std::fs::read(dst.join("helpers/util.ts")).unwrap(),
            helper_bytes
        );

        // Tampered file fails closed with digest mismatch.
        std::fs::write(src.join("spec.ts"), b"// tampered\n").unwrap();
        let err = stage_verified_spec(&src, &dst, "spec.ts", &manifest)
            .unwrap_err()
            .to_string();
        assert!(err.contains("digest mismatch"), "err: {err}");

        // Path traversal in manifest fails closed.
        let mut bad_manifest = BTreeMap::new();
        bad_manifest.insert("../escape.ts".to_owned(), "00".repeat(32));
        assert!(stage_verified_spec(&src, &dst, "../escape.ts", &bad_manifest).is_err());
    }
}
