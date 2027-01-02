//! Native Rust Chrome DevTools Protocol (CDP) browser driver (`order-up-verifier browser-driver`).
//!
//! Communicates directly with nixpkgs `chromium` over `--remote-debugging-pipe`
//! (anonymous FD 3/4) with no CDP TCP port exposed in the shared loopback network
//! namespace, Chromium's sandbox enabled inside `bwrap`, bounded frames/queues,
//! single 5-second action deadlines, trusted CDP input, actionability checks,
//! all-target network interception, and Playwright-compatible locators.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::fs::File;
use std::io::{BufRead, BufReader, Read, Write};
use std::os::fd::{AsRawFd, FromRawFd, IntoRawFd, OwnedFd};
use std::os::unix::process::CommandExt;
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use anyhow::{anyhow, bail, ensure, Context, Result};
use serde::de::{self, MapAccess, Visitor};
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::{json, Value};
use tempfile::TempDir;
use tokio::sync::{mpsc, oneshot};
use url::{Origin, Url};

use crate::browser_locator::{LocatorError, NativeSyntaxCheck, ParsedLocator, JS_LOCATOR_ENGINE};

const ACTION_TIMEOUT: Duration = Duration::from_secs(5);
const READINESS_TIMEOUT: Duration = Duration::from_secs(30);
const READINESS_REQUEST_TIMEOUT: Duration = Duration::from_millis(500);
const READINESS_POLL_INTERVAL: Duration = Duration::from_millis(150);
const ACTION_POLL_INTERVAL: Duration = Duration::from_millis(50);
const TEXT_POLL_INTERVAL: Duration = Duration::from_millis(75);
const INSPECT_MAX_CHARS: usize = 1200;
const LIFECYCLE_CALL_TIMEOUT: Duration = Duration::from_secs(10);

const MAX_CDP_FRAME_BYTES: usize = 4 * 1024 * 1024;
const MAX_SESSION_EVENTS: usize = 512;
const MAX_PENDING_CALLS: usize = 256;
const MAX_OUTBOUND_FRAMES: usize = 256;
const MAX_PRIORITY_FRAMES: usize = 256;
const MAX_REVIEW_LINE_BYTES: usize = 16 * 1024;
const MAX_REVIEW_QUEUE: usize = 16;

/// Exit code 2 signals an application startup/readiness error (`UnavailableKind::Startup`).
#[derive(Debug)]
pub struct ReadinessError(pub String);

impl std::fmt::Display for ReadinessError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for ReadinessError {}

/// Fixed bounded category for candidate-step assertion failures written to stderr.
/// Never carries raw selectors, fill values, DOM text, or page exception payloads.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CriterionFailureCategory {
    InvalidLocator,
    InvalidPath,
    UnexpectedOrigin,
    NavigationFailed,
    NavigationTimeout,
    NavigationStatus,
    EvaluationException,
    ActionTimeout,
    ElementNotVisible,
    ElementDisabled,
    ElementNotEditable,
    ElementMoving,
    ElementOffscreen,
    ElementObscured,
    ElementCountMismatch,
    FocusFailed,
    FillValueMismatch,
    TextMismatch,
    InspectFailed,
}

impl CriterionFailureCategory {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::InvalidLocator => "invalid_locator",
            Self::InvalidPath => "invalid_path",
            Self::UnexpectedOrigin => "unexpected_origin",
            Self::NavigationFailed => "navigation_failed",
            Self::NavigationTimeout => "navigation_timeout",
            Self::NavigationStatus => "navigation_status",
            Self::EvaluationException => "evaluation_exception",
            Self::ActionTimeout => "action_timeout",
            Self::ElementNotVisible => "element_not_visible",
            Self::ElementDisabled => "element_disabled",
            Self::ElementNotEditable => "element_not_editable",
            Self::ElementMoving => "element_moving",
            Self::ElementOffscreen => "element_offscreen",
            Self::ElementObscured => "element_obscured",
            Self::ElementCountMismatch => "element_count_mismatch",
            Self::FocusFailed => "focus_failed",
            Self::FillValueMismatch => "fill_value_mismatch",
            Self::TextMismatch => "text_mismatch",
            Self::InspectFailed => "inspect_failed",
        }
    }

    fn from_actionability_reason(reason: &str) -> Self {
        if reason.starts_with("count:") {
            Self::ElementCountMismatch
        } else {
            match reason {
                "not_visible" | "zero_box" | "detached" => Self::ElementNotVisible,
                "disabled" => Self::ElementDisabled,
                "not_editable" => Self::ElementNotEditable,
                "moving" | "target_changed" => Self::ElementMoving,
                "offscreen" => Self::ElementOffscreen,
                "obscured" => Self::ElementObscured,
                _ => Self::ActionTimeout,
            }
        }
    }
}

/// Fixed bounded category for top-level driver / infrastructure errors written to stderr.
/// Never carries raw selectors, fill values, or untrusted error chains.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DriverErrorCategory {
    ReadinessFailed,
    UnsupportedLocator,
    InvalidInput,
    LaunchFailed,
    ContextLifecycleFailed,
    TransportFailed,
    DriverError,
}

impl DriverErrorCategory {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::ReadinessFailed => "readiness_failed",
            Self::UnsupportedLocator => "unsupported_locator",
            Self::InvalidInput => "invalid_input",
            Self::LaunchFailed => "browser_launch_failed",
            Self::ContextLifecycleFailed => "context_lifecycle_failed",
            Self::TransportFailed => "transport_failed",
            Self::DriverError => "driver_error",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DriverError {
    pub category: DriverErrorCategory,
}

impl DriverError {
    pub const fn new(category: DriverErrorCategory) -> Self {
        Self { category }
    }
}

impl std::fmt::Display for DriverError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.category.as_str())
    }
}

impl std::error::Error for DriverError {}

/// Classifies any top-level driver error into a bounded fixed category + exit code without
/// exposing raw error-chain text (such as selector strings, inputs, or exception details).
fn classify_cli_error(err: &anyhow::Error) -> (DriverErrorCategory, i32) {
    if err.downcast_ref::<ReadinessError>().is_some() {
        return (DriverErrorCategory::ReadinessFailed, 2);
    }
    if let Some(driver_err) = err.downcast_ref::<DriverError>() {
        let code = if driver_err.category == DriverErrorCategory::ReadinessFailed {
            2
        } else {
            1
        };
        return (driver_err.category, code);
    }
    (DriverErrorCategory::DriverError, 1)
}

/// Distinguishes expected candidate-app assertion failures from browser/transport infrastructure
/// failures so `check.rs` never misreports a driver fault as a candidate step failure.
#[derive(Debug)]
pub(crate) enum StepError {
    Criterion(CriterionFailureCategory),
    Infra(anyhow::Error),
}

#[derive(Debug, Clone)]
pub enum DriverMode {
    Batch(BatchMode),
    BatchCapture(BatchMode),
    Review(ReviewMode),
}

#[derive(Debug, Clone)]
pub struct BatchMode;

#[derive(Debug, Clone)]
pub struct ReviewMode {
    pub app_json: String,
}

impl DriverMode {
    pub fn parse_args<I>(mut args: I) -> Result<Self>
    where
        I: Iterator<Item = String>,
    {
        match args.next().as_deref() {
            None => Ok(Self::Batch(BatchMode)),
            Some("capture") => {
                if let Some(extra) = args.next() {
                    bail!("unexpected browser-driver argument: {extra}");
                }
                Ok(Self::BatchCapture(BatchMode))
            }
            Some("review") => {
                let app_json = args
                    .next()
                    .ok_or_else(|| anyhow!("browser-driver review requires app JSON argument"))?;
                if let Some(extra) = args.next() {
                    bail!("unexpected browser-driver argument: {extra}");
                }
                Ok(Self::Review(ReviewMode { app_json }))
            }
            Some(other) => bail!("unexpected browser-driver mode: {other}"),
        }
    }

    pub fn load_spec(&self) -> Result<AppSpec> {
        let raw = match self {
            Self::Batch(_) | Self::BatchCapture(_) => {
                let mut buf = String::new();
                std::io::stdin()
                    .take((MAX_CDP_FRAME_BYTES as u64) + 1)
                    .read_to_string(&mut buf)
                    .context("read browser app spec from stdin")?;
                ensure!(
                    buf.len() <= MAX_CDP_FRAME_BYTES,
                    "browser app spec exceeded maximum size"
                );
                buf
            }
            Self::Review(mode) => mode.app_json.clone(),
        };
        let value: Value = serde_json::from_str(&raw).context("parse browser app spec JSON")?;
        crate::browser::validate_app(&value)?;
        serde_json::from_value(value).context("decode typed browser app spec")
    }
}

fn deserialize_url<'de, D>(deserializer: D) -> std::result::Result<Url, D::Error>
where
    D: Deserializer<'de>,
{
    let raw = String::deserialize(deserializer)?;
    Url::parse(&raw).map_err(de::Error::custom)
}

#[derive(Debug, Clone, Deserialize)]
pub struct AppSpec {
    pub start: Vec<String>,
    #[serde(deserialize_with = "deserialize_url")]
    pub ready_url: Url,
    pub criteria: BTreeMap<String, Vec<BrowserStep>>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OpenStep {
    pub path: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FillStep {
    pub selector: String,
    pub value: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClickStep {
    pub selector: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExpectVisibleStep {
    pub selector: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExpectTextStep {
    pub selector: String,
    pub value: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BrowserStep {
    Open(OpenStep),
    Fill(FillStep),
    Click(ClickStep),
    ExpectVisible(ExpectVisibleStep),
    ExpectText(ExpectTextStep),
}

impl<'de> Deserialize<'de> for BrowserStep {
    fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        struct StepVisitor;

        impl<'de> Visitor<'de> for StepVisitor {
            type Value = BrowserStep;

            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("a browser step object with one action key")
            }

            fn visit_map<A>(self, mut map: A) -> std::result::Result<Self::Value, A::Error>
            where
                A: MapAccess<'de>,
            {
                let mut fields: BTreeMap<String, String> = BTreeMap::new();
                while let Some((k, v)) = map.next_entry::<String, String>()? {
                    if fields.insert(k.clone(), v).is_some() {
                        return Err(de::Error::custom(format!("duplicate step key: {k}")));
                    }
                }
                match fields.len() {
                    1 => {
                        if let Some(path) = fields.remove("open") {
                            Ok(BrowserStep::Open(OpenStep { path }))
                        } else if let Some(selector) = fields.remove("click") {
                            Ok(BrowserStep::Click(ClickStep { selector }))
                        } else if let Some(selector) = fields.remove("expect_visible") {
                            Ok(BrowserStep::ExpectVisible(ExpectVisibleStep { selector }))
                        } else {
                            Err(de::Error::custom("unknown single-key browser step"))
                        }
                    }
                    2 => {
                        let Some(value) = fields.remove("value") else {
                            return Err(de::Error::custom("two-key browser step requires `value`"));
                        };
                        if let Some(selector) = fields.remove("fill") {
                            Ok(BrowserStep::Fill(FillStep { selector, value }))
                        } else if let Some(selector) = fields.remove("expect_text") {
                            Ok(BrowserStep::ExpectText(ExpectTextStep { selector, value }))
                        } else {
                            Err(de::Error::custom("unknown two-key browser step"))
                        }
                    }
                    _ => Err(de::Error::custom("invalid browser step shape")),
                }
            }
        }

        deserializer.deserialize_map(StepVisitor)
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(tag = "op", rename_all = "lowercase")]
pub enum ReviewCommand {
    Check(CheckCommand),
    Try(TryCommand),
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CheckCommand {
    pub criterion: String,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TryCommand {
    pub steps: Vec<BrowserStep>,
    pub inspect: Option<String>,
}

/// Validates and parses one interactive review command JSON line BEFORE any browser or page
/// effects can occur, enforcing the canonical `browser::validate_review_command` contract and
/// mapping all malformed, blank, unknown, or out-of-bounds commands to fixed `InvalidInput`.
pub fn parse_and_validate_review_line(
    line: &str,
    declared_criteria: &std::collections::BTreeSet<String>,
) -> std::result::Result<ReviewCommand, DriverError> {
    if line.trim().is_empty() {
        return Err(DriverError::new(DriverErrorCategory::InvalidInput));
    }
    let raw: Value = serde_json::from_str(line)
        .map_err(|_| DriverError::new(DriverErrorCategory::InvalidInput))?;
    crate::browser::validate_review_command(&raw, declared_criteria)
        .map_err(|_| DriverError::new(DriverErrorCategory::InvalidInput))?;
    serde_json::from_str::<ReviewCommand>(line)
        .map_err(|_| DriverError::new(DriverErrorCategory::InvalidInput))
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CriterionOutcome {
    Passed,
    FailedAt(usize),
    Inspected { text: String },
    InspectFailed { step: usize, error: String },
}

impl CriterionOutcome {
    pub fn step_code(&self) -> usize {
        match self {
            Self::Passed | Self::Inspected { .. } => 0,
            Self::FailedAt(step) | Self::InspectFailed { step, .. } => *step,
        }
    }

    pub fn to_review_json(&self) -> Value {
        match self {
            Self::Passed => json!({ "step": 0 }),
            Self::FailedAt(step) => json!({ "step": step }),
            Self::Inspected { text } => json!({ "step": 0, "text": text }),
            Self::InspectFailed { step, error } => json!({ "step": step, "error": error }),
        }
    }
}

/// Escapes a Rust string as a JavaScript string literal, including U+2028/U+2029.
pub fn js_string_literal(input: &str) -> String {
    let encoded = serde_json::to_string(input).expect("string JSON encoding cannot fail");
    encoded
        .replace('\u{2028}', "\\u2028")
        .replace('\u{2029}', "\\u2029")
}

/// Checks whether `candidate` has the exact same origin as `allowed`.
pub fn is_same_origin(candidate: &str, allowed: &Origin) -> bool {
    Url::parse(candidate)
        .map(|u| u.origin() == *allowed)
        .unwrap_or(false)
}

/// Detects Chromium service worker script fetches via their request headers.
pub fn is_service_worker_fetch(headers: Option<&Value>) -> bool {
    let Some(map) = headers.and_then(Value::as_object) else {
        return false;
    };
    map.iter().any(|(k, v)| {
        let key = k.to_ascii_lowercase();
        let val = v.as_str().unwrap_or("").trim().to_ascii_lowercase();
        (key == "service-worker" && val == "script")
            || (key == "sec-fetch-dest" && val == "serviceworker")
    })
}

/// Bounded NUL-delimited frame reader. Returns `Ok(None)` on clean EOF, `Err` on overflow or I/O.
fn read_bounded_nul_frame<R: BufRead>(
    reader: &mut R,
    max_bytes: usize,
    out: &mut Vec<u8>,
) -> Result<bool> {
    out.clear();
    loop {
        let available = reader.fill_buf().context("read CDP pipe")?;
        if available.is_empty() {
            if out.is_empty() {
                return Ok(false);
            }
            return Ok(true);
        }
        if let Some(nul_pos) = available.iter().position(|&b| b == 0) {
            if out.len().saturating_add(nul_pos) > max_bytes {
                bail!("CDP frame exceeded {max_bytes}-byte bound");
            }
            out.extend_from_slice(&available[..nul_pos]);
            reader.consume(nul_pos + 1);
            return Ok(true);
        }
        if out.len().saturating_add(available.len()) > max_bytes {
            bail!("CDP frame exceeded {max_bytes}-byte bound");
        }
        out.extend_from_slice(available);
        let len = available.len();
        reader.consume(len);
    }
}

/// Bounded newline-delimited reader for interactive review commands.
pub(crate) fn read_bounded_line<R: BufRead>(
    reader: &mut R,
    max_bytes: usize,
) -> Result<Option<String>> {
    let mut buf = Vec::with_capacity(256);
    loop {
        let available = reader.fill_buf().context("read review command stdin")?;
        if available.is_empty() {
            if buf.is_empty() {
                return Ok(None);
            }
            break;
        }
        if let Some(nl_pos) = available.iter().position(|&b| b == b'\n') {
            if buf.len().saturating_add(nl_pos) > max_bytes {
                bail!("review command exceeded {max_bytes}-byte bound");
            }
            buf.extend_from_slice(&available[..nl_pos]);
            reader.consume(nl_pos + 1);
            break;
        }
        if buf.len().saturating_add(available.len()) > max_bytes {
            bail!("review command exceeded {max_bytes}-byte bound");
        }
        buf.extend_from_slice(available);
        let len = available.len();
        reader.consume(len);
    }
    if buf.last() == Some(&b'\r') {
        buf.pop();
    }
    let line = String::from_utf8(buf).context("review command is not valid UTF-8")?;
    Ok(Some(line))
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
        return Err(std::io::Error::last_os_error()).context("dup stderr for app stdout");
    }
    // SAFETY: `fd` is a newly created valid descriptor owned by this process.
    Ok(unsafe { OwnedFd::from_raw_fd(fd) })
}

fn create_cloexec_pipe() -> Result<(OwnedFd, OwnedFd)> {
    let mut fds = [0i32; 2];
    // SAFETY: `fds` is a valid 2-element buffer for pipe2.
    let rc = unsafe { libc::pipe2(fds.as_mut_ptr(), libc::O_CLOEXEC) };
    if rc != 0 {
        return Err(std::io::Error::last_os_error()).context("pipe2");
    }
    // SAFETY: both descriptors were freshly created by pipe2.
    Ok(unsafe { (OwnedFd::from_raw_fd(fds[0]), OwnedFd::from_raw_fd(fds[1])) })
}

fn set_nonblocking(fd: &OwnedFd) -> Result<()> {
    // SAFETY: reading and updating file status flags on a valid owned descriptor.
    let flags = unsafe { libc::fcntl(fd.as_raw_fd(), libc::F_GETFL) };
    if flags < 0 {
        return Err(std::io::Error::last_os_error()).context("fcntl(F_GETFL)");
    }
    let rc = unsafe { libc::fcntl(fd.as_raw_fd(), libc::F_SETFL, flags | libc::O_NONBLOCK) };
    if rc < 0 {
        return Err(std::io::Error::last_os_error()).context("fcntl(F_SETFL, O_NONBLOCK)");
    }
    Ok(())
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum FrameWriteError {
    /// Deadline expired before any byte of this frame was written (stream remains synchronized).
    ExpiredBeforeWrite,
    /// Deadline expired after `bytes_written > 0` bytes were written (stream is desynchronized).
    PartialTimeout { bytes_written: usize },
    /// Pipe closed or fatal OS write/poll error.
    IoFatal(String),
}

/// Writes an entire buffer to a non-blocking pipe FD before `deadline`.
/// Checks `deadline` before every write and retry so expired frames never execute on a writable
/// pipe, and distinguishes zero-byte timeouts from desynchronizing partial writes.
fn write_all_nonblocking_until(
    file: &mut File,
    data: &[u8],
    deadline: Instant,
) -> std::result::Result<(), FrameWriteError> {
    let fd = file.as_raw_fd();
    let mut offset = 0usize;
    while offset < data.len() {
        if Instant::now() >= deadline {
            return Err(if offset == 0 {
                FrameWriteError::ExpiredBeforeWrite
            } else {
                FrameWriteError::PartialTimeout {
                    bytes_written: offset,
                }
            });
        }
        match file.write(&data[offset..]) {
            Ok(0) => {
                return Err(FrameWriteError::IoFatal("CDP write pipe closed".to_owned()));
            }
            Ok(n) => offset += n,
            Err(err) if err.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(err) if err.kind() == std::io::ErrorKind::WouldBlock => {
                let remaining = deadline.saturating_duration_since(Instant::now());
                if remaining.is_zero() {
                    return Err(if offset == 0 {
                        FrameWriteError::ExpiredBeforeWrite
                    } else {
                        FrameWriteError::PartialTimeout {
                            bytes_written: offset,
                        }
                    });
                }
                let timeout_ms = remaining.as_millis().min(i32::MAX as u128) as i32;
                let mut pfd = libc::pollfd {
                    fd,
                    events: libc::POLLOUT,
                    revents: 0,
                };
                // SAFETY: `pfd` points to a valid single `pollfd` struct.
                let rc = unsafe { libc::poll(&mut pfd, 1, timeout_ms.max(1)) };
                if rc < 0 {
                    let os_err = std::io::Error::last_os_error();
                    if os_err.kind() == std::io::ErrorKind::Interrupted {
                        continue;
                    }
                    return Err(FrameWriteError::IoFatal(format!(
                        "poll(POLLOUT) on CDP pipe: {os_err}"
                    )));
                }
                if rc == 0 {
                    return Err(if offset == 0 {
                        FrameWriteError::ExpiredBeforeWrite
                    } else {
                        FrameWriteError::PartialTimeout {
                            bytes_written: offset,
                        }
                    });
                }
                if (pfd.revents & (libc::POLLERR | libc::POLLHUP | libc::POLLNVAL)) != 0 {
                    return Err(FrameWriteError::IoFatal("CDP write pipe closed".to_owned()));
                }
            }
            Err(err) => {
                return Err(FrameWriteError::IoFatal(format!("write CDP frame: {err}")));
            }
        }
    }
    Ok(())
}

async fn wait_for_readiness(app: &mut ManagedChild, ready_url: &Url) -> Result<()> {
    let client = reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .timeout(READINESS_REQUEST_TIMEOUT)
        .no_proxy()
        .build()
        .context("build readiness HTTP client")?;
    let deadline = Instant::now() + READINESS_TIMEOUT;
    loop {
        if app.has_exited()? {
            return Err(ReadinessError("App exited before readiness".to_owned()).into());
        }
        match client.get(ready_url.as_str()).send().await {
            Ok(resp) if resp.status().is_success() => return Ok(()),
            _ => {}
        }
        if Instant::now() >= deadline {
            return Err(ReadinessError("App readiness timed out".to_owned()).into());
        }
        tokio::time::sleep(READINESS_POLL_INTERVAL).await;
    }
}

#[derive(Debug, Clone)]
pub(crate) struct CdpEvent {
    pub(crate) method: String,
    pub(crate) params: Value,
}

#[derive(Debug)]
pub(crate) struct PhonePolicy {
    pub(crate) context_id: Option<String>,
    pub(crate) main_target_id: Option<String>,
    pub(crate) popup_target_ids: HashSet<String>,
    pub(crate) foreign_context_target_ids: HashSet<String>,
    pub(crate) destinations: Vec<String>,
    pub(crate) init_script: String,
    pub(crate) worker_init_script: String,
}

#[derive(Debug, Serialize)]
struct CdpRequest<'a> {
    id: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[serde(rename = "sessionId")]
    session_id: Option<&'a str>,
    method: &'a str,
    params: Value,
}

struct OutboundFrame {
    payload: Vec<u8>,
    deadline: Instant,
    priority: bool,
    ack: Option<oneshot::Sender<Result<()>>>,
}

struct CdpState {
    allowed_origin: Origin,
    pending: HashMap<u64, oneshot::Sender<Result<Value>>>,
    session_events: HashMap<String, mpsc::Sender<CdpEvent>>,
    session_overflowed: HashSet<String>,
    transport_fault: Option<String>,
    phone_policy: Option<PhonePolicy>,
}

impl CdpState {
    fn fail_transport(&mut self, reason: String) {
        if self.transport_fault.is_none() {
            self.transport_fault = Some(reason.clone());
        }
        for (_, tx) in self.pending.drain() {
            let _ = tx.send(Err(anyhow!("CDP transport failed: {reason}")));
        }
        self.session_events.clear();
    }
}

/// RAII guard ensuring pending CDP call IDs are always removed on timeout or cancellation.
struct PendingGuard {
    state: Arc<Mutex<CdpState>>,
    id: u64,
    armed: bool,
}

impl PendingGuard {
    fn new(state: Arc<Mutex<CdpState>>, id: u64) -> Self {
        Self {
            state,
            id,
            armed: true,
        }
    }

    fn disarm(&mut self) {
        self.armed = false;
    }
}

impl Drop for PendingGuard {
    fn drop(&mut self) {
        if self.armed {
            let mut guard = self.state.lock().expect("cdp state mutex poisoned");
            guard.pending.remove(&self.id);
        }
    }
}

fn encode_cdp_frame(
    id: u64,
    session_id: Option<&str>,
    method: &str,
    params: Value,
) -> Result<Vec<u8>> {
    let req = CdpRequest {
        id,
        session_id,
        method,
        params,
    };
    let mut payload = serde_json::to_vec(&req).context("encode CDP request")?;
    ensure!(
        payload.len() <= MAX_CDP_FRAME_BYTES,
        "outbound CDP frame exceeded {MAX_CDP_FRAME_BYTES}-byte bound"
    );
    payload.push(0);
    Ok(payload)
}

#[derive(Clone)]
pub(crate) struct CdpHandle {
    next_id: Arc<AtomicU64>,
    state: Arc<Mutex<CdpState>>,
    normal_tx: mpsc::Sender<OutboundFrame>,
}

impl CdpHandle {
    pub(crate) fn set_phone_main_target(&self, context_id: String, target_id: String) {
        let mut guard = self.state.lock().expect("cdp state mutex poisoned");
        if let Some(policy) = guard.phone_policy.as_mut() {
            policy.context_id = Some(context_id);
            policy.main_target_id = Some(target_id);
        }
    }

    pub(crate) fn phone_destinations(&self) -> Vec<String> {
        let guard = self.state.lock().expect("cdp state mutex poisoned");
        guard
            .phone_policy
            .as_ref()
            .map(|p| p.destinations.clone())
            .unwrap_or_default()
    }

    fn transport_fault(&self) -> Option<String> {
        let guard = self.state.lock().expect("cdp state mutex poisoned");
        guard.transport_fault.clone()
    }

    fn register_session(&self, session_id: &str) -> mpsc::Receiver<CdpEvent> {
        let (tx, rx) = mpsc::channel(MAX_SESSION_EVENTS);
        let mut guard = self.state.lock().expect("cdp state mutex poisoned");
        guard.session_events.insert(session_id.to_owned(), tx);
        guard.session_overflowed.remove(session_id);
        rx
    }

    /// Atomically unregisters `session_id` and collects any transport or event-queue overflow
    /// fault observed for that session before clearing its state.
    fn unregister_session_and_take_fault(&self, session_id: &str) -> Option<String> {
        let mut guard = self.state.lock().expect("cdp state mutex poisoned");
        guard.session_events.remove(session_id);
        let overflowed = guard.session_overflowed.remove(session_id);
        if let Some(fault) = guard.transport_fault.as_ref() {
            return Some(fault.clone());
        }
        if overflowed {
            return Some(format!(
                "CDP event queue overflow on session {session_id} (limit {MAX_SESSION_EVENTS})"
            ));
        }
        None
    }

    fn session_fault(&self, session_id: &str) -> Option<String> {
        let guard = self.state.lock().expect("cdp state mutex poisoned");
        if let Some(fault) = guard.transport_fault.as_ref() {
            return Some(fault.clone());
        }
        if guard.session_overflowed.contains(session_id) {
            return Some(format!(
                "CDP event queue overflow on session {session_id} (limit {MAX_SESSION_EVENTS})"
            ));
        }
        None
    }

    pub(crate) async fn call_until(
        &self,
        session_id: Option<&str>,
        method: &str,
        params: Value,
        deadline: tokio::time::Instant,
    ) -> Result<Value> {
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let payload = encode_cdp_frame(id, session_id, method, params)?;
        let (tx, rx) = oneshot::channel();
        {
            let mut guard = self.state.lock().expect("cdp state mutex poisoned");
            if let Some(fault) = guard.transport_fault.as_ref() {
                bail!("CDP transport failed: {fault}");
            }
            if guard.pending.len() >= MAX_PENDING_CALLS {
                bail!("CDP pending call queue overflow (limit {MAX_PENDING_CALLS})");
            }
            guard.pending.insert(id, tx);
        }
        let mut pending_guard = PendingGuard::new(Arc::clone(&self.state), id);

        let now_tokio = tokio::time::Instant::now();
        let remaining = deadline.saturating_duration_since(now_tokio);
        if remaining.is_zero() {
            bail!("CDP call deadline expired before write: {method}");
        }
        let std_deadline = Instant::now() + remaining;
        let (write_ack_tx, write_ack_rx) = oneshot::channel();
        let frame = OutboundFrame {
            payload,
            deadline: std_deadline,
            priority: false,
            ack: Some(write_ack_tx),
        };
        match tokio::time::timeout_at(deadline, self.normal_tx.send(frame)).await {
            Ok(Ok(())) => {}
            Ok(Err(_)) => {
                if let Some(fault) = self.transport_fault() {
                    bail!("CDP transport failed before sending {method}: {fault}");
                }
                bail!("CDP writer closed before sending {method}");
            }
            Err(_) => {
                if let Some(fault) = self.transport_fault() {
                    bail!("CDP transport failed while queueing {method}: {fault}");
                }
                bail!("CDP outbound queue timed out while sending {method}");
            }
        }
        match tokio::time::timeout_at(deadline, write_ack_rx).await {
            Ok(Ok(Ok(()))) => {}
            Ok(Ok(Err(err))) => return Err(err),
            Ok(Err(_)) => {
                if let Some(fault) = self.transport_fault() {
                    bail!("CDP transport failed while writing {method}: {fault}");
                }
                bail!("CDP writer stopped before acknowledging {method}");
            }
            Err(_) => {
                if let Some(fault) = self.transport_fault() {
                    bail!("CDP transport failed while writing {method}: {fault}");
                }
                bail!("CDP pipe write timed out: {method}");
            }
        }

        match tokio::time::timeout_at(deadline, rx).await {
            Ok(Ok(res)) => {
                pending_guard.disarm();
                res
            }
            Ok(Err(_)) => {
                pending_guard.disarm();
                if let Some(fault) = self.transport_fault() {
                    bail!("CDP transport failed while awaiting {method}: {fault}");
                }
                bail!("CDP connection closed while awaiting {method}")
            }
            Err(_) => {
                if let Some(fault) = self.transport_fault() {
                    bail!("CDP transport failed while awaiting {method}: {fault}");
                }
                bail!("CDP call timed out: {method}");
            }
        }
    }
}

/// Direct Chrome DevTools Protocol client over Chromium's `--remote-debugging-pipe` (FD 3/4).
pub(crate) struct CdpBrowser {
    child: Child,
    _profile_dir: TempDir,
    pub(crate) handle: CdpHandle,
    reader_thread: Option<std::thread::JoinHandle<()>>,
    writer_thread: Option<std::thread::JoinHandle<()>>,
}

impl CdpBrowser {
    pub(crate) async fn launch(chromium_bin: &str, allowed_origin: Origin) -> Result<Self> {
        Self::launch_with_phone_policy(chromium_bin, allowed_origin, None).await
    }

    pub(crate) async fn launch_with_phone_policy(
        chromium_bin: &str,
        allowed_origin: Origin,
        phone_policy: Option<PhonePolicy>,
    ) -> Result<Self> {
        let profile_dir = tempfile::Builder::new()
            .prefix("order-up-cdp-")
            .tempdir()
            .context("create chromium user-data-dir")?;
        let (to_browser_r, to_browser_w) = create_cloexec_pipe()?;
        let (from_browser_r, from_browser_w) = create_cloexec_pipe()?;
        // Only the parent write end uses O_NONBLOCK so writes are deadline-bounded via poll(2).
        set_nonblocking(&to_browser_w)?;

        let raw_in = to_browser_r.as_raw_fd();
        let raw_out = from_browser_w.as_raw_fd();

        let mut cmd = Command::new(chromium_bin);
        cmd.args([
            "--headless=new",
            "--remote-debugging-pipe",
            "--disable-gpu",
            "--disable-dev-shm-usage",
            "--no-first-run",
            "--no-default-browser-check",
            "--disable-background-networking",
            "--disable-sync",
            "--disable-extensions",
            "--disable-component-update",
            "--metrics-recording-only",
            "--mute-audio",
            "--window-size=1280,720",
        ]);
        if phone_policy.is_some() {
            if let Origin::Tuple(_, host, port) = &allowed_origin {
                let allowed_host_port = match host {
                    url::Host::Ipv6(v6) => format!("[{v6}]:{port}"),
                    other => format!("{other}:{port}"),
                };
                cmd.arg("--proxy-server=http://127.0.0.1:1").arg(format!(
                    "--proxy-bypass-list=<-loopback>;{allowed_host_port}"
                ));
            }
        }
        cmd.arg(format!("--user-data-dir={}", profile_dir.path().display()))
            .arg("about:blank")
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::inherit());

        // SAFETY: pre_exec runs only async-signal-safe fcntl/dup2 calls to wire FD 3 (read)
        // and FD 4 (write) for `--remote-debugging-pipe` without clobbering either descriptor.
        unsafe {
            cmd.pre_exec(move || {
                let src_in = if raw_in == 3 || raw_in == 4 {
                    let moved = libc::fcntl(raw_in, libc::F_DUPFD_CLOEXEC, 10);
                    if moved < 0 {
                        return Err(std::io::Error::last_os_error());
                    }
                    moved
                } else {
                    raw_in
                };
                let src_out = if raw_out == 3 || raw_out == 4 {
                    let moved = libc::fcntl(raw_out, libc::F_DUPFD_CLOEXEC, 10);
                    if moved < 0 {
                        return Err(std::io::Error::last_os_error());
                    }
                    moved
                } else {
                    raw_out
                };
                if libc::dup2(src_in, 3) < 0 {
                    return Err(std::io::Error::last_os_error());
                }
                if libc::dup2(src_out, 4) < 0 {
                    return Err(std::io::Error::last_os_error());
                }
                Ok(())
            });
        }

        let child = cmd
            .spawn()
            .with_context(|| format!("spawn chromium binary {chromium_bin}"))?;
        drop(to_browser_r);
        drop(from_browser_w);

        // SAFETY: parent owns both remaining pipe endpoints.
        let writer_file = unsafe { File::from_raw_fd(to_browser_w.into_raw_fd()) };
        let reader_file = unsafe { File::from_raw_fd(from_browser_r.into_raw_fd()) };

        let next_id = Arc::new(AtomicU64::new(1));
        let state = Arc::new(Mutex::new(CdpState {
            allowed_origin,
            pending: HashMap::new(),
            session_events: HashMap::new(),
            session_overflowed: HashSet::new(),
            transport_fault: None,
            phone_policy,
        }));

        let (normal_tx, normal_rx) = mpsc::channel(MAX_OUTBOUND_FRAMES);
        let (priority_tx, priority_rx) = mpsc::channel(MAX_PRIORITY_FRAMES);

        let writer_state = Arc::clone(&state);
        let writer_thread = std::thread::Builder::new()
            .name("order-up-cdp-writer".to_owned())
            .spawn(move || {
                cdp_writer_loop(writer_file, priority_rx, normal_rx, writer_state);
            })
            .context("spawn CDP writer thread")?;

        let reader_state = Arc::clone(&state);
        let reader_next_id = Arc::clone(&next_id);
        let reader_thread = std::thread::Builder::new()
            .name("order-up-cdp-reader".to_owned())
            .spawn(move || {
                cdp_reader_loop(reader_file, reader_state, priority_tx, reader_next_id);
            })
            .context("spawn CDP reader thread")?;

        let handle = CdpHandle {
            next_id,
            state,
            normal_tx,
        };

        let mut browser = Self {
            child,
            _profile_dir: profile_dir,
            handle,
            reader_thread: Some(reader_thread),
            writer_thread: Some(writer_thread),
        };

        let deadline = tokio::time::Instant::now() + LIFECYCLE_CALL_TIMEOUT;
        if let Err(err) = async {
            let _ = browser
                .call_until(None, "Browser.getVersion", json!({}), deadline)
                .await?;
            // Browser-level Fetch.enable enforces same-origin + service-worker blocking across
            // every target (pages, iframes/OOPIFs, dedicated/shared workers, popups, and service
            // workers) before any target can execute a network request.
            browser
                .call_until(
                    None,
                    "Fetch.enable",
                    json!({ "patterns": [{ "urlPattern": "*" }] }),
                    deadline,
                )
                .await?;
            // Defense-in-depth: discover any service_worker target so the reader can close it.
            browser
                .call_until(
                    None,
                    "Target.setDiscoverTargets",
                    json!({ "discover": true }),
                    deadline,
                )
                .await?;
            Ok::<(), anyhow::Error>(())
        }
        .await
        {
            browser.terminate_child();
            return Err(err);
        }

        Ok(browser)
    }

    pub(crate) async fn call_until(
        &self,
        session_id: Option<&str>,
        method: &str,
        params: Value,
        deadline: tokio::time::Instant,
    ) -> Result<Value> {
        self.handle
            .call_until(session_id, method, params, deadline)
            .await
    }

    pub(crate) async fn close(mut self) {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
        let _ = self
            .call_until(None, "Browser.close", json!({}), deadline)
            .await;
        self.terminate_child();
    }

    fn terminate_child(&mut self) {
        let deadline = Instant::now() + Duration::from_secs(2);
        loop {
            if matches!(self.child.try_wait(), Ok(Some(_))) {
                break;
            }
            if Instant::now() >= deadline {
                let _ = self.child.kill();
                let _ = self.child.wait();
                break;
            }
            std::thread::sleep(Duration::from_millis(25));
        }
        if let Some(handle) = self.reader_thread.take() {
            let _ = handle.join();
        }
    }
}

impl Drop for CdpBrowser {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
        if let Some(handle) = self.reader_thread.take() {
            let _ = handle.join();
        }
        let _ = self.writer_thread.take();
    }
}

fn cdp_writer_loop(
    mut file: File,
    mut priority_rx: mpsc::Receiver<OutboundFrame>,
    mut normal_rx: mpsc::Receiver<OutboundFrame>,
    state: Arc<Mutex<CdpState>>,
) {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .expect("build writer current-thread runtime");
    rt.block_on(async move {
        loop {
            // Always drain priority interception/auto-attach frames before normal frames so
            // Fetch.continueRequest / Fetch.failRequest can never stall behind queued actions.
            let next = match priority_rx.try_recv() {
                Ok(frame) => Some(frame),
                Err(_) => {
                    tokio::select! {
                        biased;
                        maybe = priority_rx.recv() => maybe,
                        maybe = normal_rx.recv() => maybe,
                    }
                }
            };
            let Some(frame) = next else {
                break;
            };
            if let Some(fault) = {
                let guard = state.lock().expect("cdp state mutex poisoned");
                guard.transport_fault.clone()
            } {
                if let Some(ack) = frame.ack {
                    let _ = ack.send(Err(anyhow!("CDP transport failed: {fault}")));
                }
                break;
            }
            // Reject cancelled normal commands before writing any byte to the pipe.
            if !frame.priority && frame.ack.as_ref().is_some_and(oneshot::Sender::is_closed) {
                continue;
            }
            match write_all_nonblocking_until(&mut file, &frame.payload, frame.deadline) {
                Ok(()) => {
                    if let Some(ack) = frame.ack {
                        let _ = ack.send(Ok(()));
                    }
                }
                Err(FrameWriteError::ExpiredBeforeWrite) if !frame.priority => {
                    // Zero bytes were written, so the NUL-delimited pipe stays synchronized.
                    if let Some(ack) = frame.ack {
                        let _ = ack.send(Err(anyhow!("CDP pipe write timed out before write")));
                    }
                }
                Err(FrameWriteError::ExpiredBeforeWrite) => {
                    // Dropping a priority interception/close frame compromises isolation -> terminal.
                    let msg = "CDP priority frame write timed out".to_owned();
                    {
                        let mut guard = state.lock().expect("cdp state mutex poisoned");
                        guard.fail_transport(msg.clone());
                    }
                    if let Some(ack) = frame.ack {
                        let _ = ack.send(Err(anyhow!(msg)));
                    }
                    break;
                }
                Err(FrameWriteError::PartialTimeout { bytes_written }) => {
                    // Partial frame left on the pipe desynchronizes subsequent frames -> mark
                    // transport terminal BEFORE acknowledging and stop writing forever.
                    let msg =
                        format!("CDP partial frame write timed out after {bytes_written} bytes");
                    {
                        let mut guard = state.lock().expect("cdp state mutex poisoned");
                        guard.fail_transport(msg.clone());
                    }
                    if let Some(ack) = frame.ack {
                        let _ = ack.send(Err(anyhow!(msg)));
                    }
                    break;
                }
                Err(FrameWriteError::IoFatal(msg)) => {
                    {
                        let mut guard = state.lock().expect("cdp state mutex poisoned");
                        guard.fail_transport(msg.clone());
                    }
                    if let Some(ack) = frame.ack {
                        let _ = ack.send(Err(anyhow!(msg)));
                    }
                    break;
                }
            }
        }
    });
}

/// Only buffer the exact CDP events consumed by navigation and target enforcement.
fn is_consumed_session_event(method: &str) -> bool {
    matches!(
        method,
        "Network.requestWillBeSent"
            | "Network.responseReceived"
            | "Network.loadingFailed"
            | "Page.domContentEventFired"
    )
}

fn queue_priority_cdp(
    priority_tx: &mpsc::Sender<OutboundFrame>,
    next_id: &AtomicU64,
    state: &Mutex<CdpState>,
    session_id: Option<&str>,
    method: &str,
    params: Value,
    context_label: &str,
) -> bool {
    let reply_id = next_id.fetch_add(1, Ordering::Relaxed);
    match encode_cdp_frame(reply_id, session_id, method, params) {
        Ok(payload) => {
            let frame = OutboundFrame {
                payload,
                deadline: Instant::now() + ACTION_TIMEOUT,
                priority: true,
                ack: None,
            };
            if priority_tx.try_send(frame).is_err() {
                let mut guard = state.lock().expect("cdp state mutex poisoned");
                guard.fail_transport(format!("CDP priority {context_label} queue overflow"));
                return false;
            }
            true
        }
        Err(err) => {
            let mut guard = state.lock().expect("cdp state mutex poisoned");
            guard.fail_transport(format!("CDP priority {context_label} encode failed: {err}"));
            false
        }
    }
}

fn is_inline_browser_scheme(candidate: &str) -> bool {
    Url::parse(candidate)
        .map(|u| matches!(u.scheme(), "data" | "blob" | "about"))
        .unwrap_or(false)
}

fn is_internal_chromium_scheme(candidate: &str) -> bool {
    Url::parse(candidate)
        .map(|u| matches!(u.scheme(), "chrome" | "chrome-extension" | "devtools"))
        .unwrap_or(false)
}

fn is_favicon_other_request(candidate: &str, resource_type: Option<&str>) -> bool {
    resource_type == Some("Other")
        && Url::parse(candidate)
            .map(|u| u.path() == "/favicon.ico")
            .unwrap_or(false)
}

fn cdp_reader_loop(
    file: File,
    state: Arc<Mutex<CdpState>>,
    priority_tx: mpsc::Sender<OutboundFrame>,
    next_id: Arc<AtomicU64>,
) {
    let mut reader = BufReader::new(file);
    let mut buf = Vec::with_capacity(4096);
    loop {
        match read_bounded_nul_frame(&mut reader, MAX_CDP_FRAME_BYTES, &mut buf) {
            Ok(false) => break,
            Ok(true) => {}
            Err(err) => {
                let mut guard = state.lock().expect("cdp state mutex poisoned");
                guard.fail_transport(err.to_string());
                return;
            }
        }
        if buf.is_empty() {
            continue;
        }
        let Ok(msg) = serde_json::from_slice::<Value>(&buf) else {
            continue;
        };

        // Command response.
        if let Some(id) = msg.get("id").and_then(Value::as_u64) {
            let sender = {
                let mut guard = state.lock().expect("cdp state mutex poisoned");
                guard.pending.remove(&id)
            };
            if let Some(tx) = sender {
                let outcome = if let Some(err) = msg.get("error") {
                    Err(anyhow!("CDP error: {err}"))
                } else {
                    Ok(msg.get("result").cloned().unwrap_or(Value::Null))
                };
                let _ = tx.send(outcome);
            }
            continue;
        }

        let Some(method) = msg.get("method").and_then(Value::as_str) else {
            continue;
        };
        let session_id = msg.get("sessionId").and_then(Value::as_str);
        let params = msg.get("params").cloned().unwrap_or(Value::Null);

        // Enforce browser-wide same-origin + service-worker blocking immediately on the reader
        // thread via the priority writer queue so Fetch.requestPaused can never stall or deadlock.
        if method == "Fetch.requestPaused" {
            if let (Some(request_id), Some(req_url)) = (
                params.get("requestId").and_then(Value::as_str),
                params
                    .get("request")
                    .and_then(|r| r.get("url"))
                    .and_then(Value::as_str),
            ) {
                let sw_fetch =
                    is_service_worker_fetch(params.get("request").and_then(|r| r.get("headers")));
                let resource_type = params.get("resourceType").and_then(Value::as_str);
                let frame_id = params.get("frameId").and_then(Value::as_str);

                enum FetchDecision {
                    Continue,
                    Fail { close_target: Option<String> },
                    FulfillCaptured,
                }

                let decision = {
                    let mut guard = state.lock().expect("cdp state mutex poisoned");
                    let same_origin = is_same_origin(req_url, &guard.allowed_origin);
                    if let Some(policy) = guard.phone_policy.as_mut() {
                        let from_foreign_context = frame_id
                            .is_some_and(|fid| policy.foreign_context_target_ids.contains(fid));
                        if sw_fetch || is_internal_chromium_scheme(req_url) || from_foreign_context
                        {
                            FetchDecision::Fail { close_target: None }
                        } else if same_origin || is_inline_browser_scheme(req_url) {
                            FetchDecision::Continue
                        } else if is_favicon_other_request(req_url, resource_type) {
                            FetchDecision::Fail { close_target: None }
                        } else if resource_type == Some("Document")
                            && frame_id.is_some()
                            && frame_id != policy.main_target_id.as_deref()
                        {
                            // Cross-origin popup or subframe navigation: record once and block
                            // before any request reaches the second origin.
                            policy.destinations.push(req_url.to_owned());
                            let close_target = frame_id
                                .filter(|fid| policy.popup_target_ids.contains(*fid))
                                .map(ToOwned::to_owned);
                            FetchDecision::Fail { close_target }
                        } else {
                            policy.destinations.push(req_url.to_owned());
                            FetchDecision::FulfillCaptured
                        }
                    } else if !sw_fetch && same_origin {
                        FetchDecision::Continue
                    } else {
                        FetchDecision::Fail { close_target: None }
                    }
                };

                let (reply_method, reply_params, close_target) = match decision {
                    FetchDecision::Continue => (
                        "Fetch.continueRequest",
                        json!({ "requestId": request_id }),
                        None,
                    ),
                    FetchDecision::Fail { close_target } => (
                        "Fetch.failRequest",
                        json!({
                            "requestId": request_id,
                            "errorReason": "BlockedByClient",
                        }),
                        close_target,
                    ),
                    FetchDecision::FulfillCaptured => (
                        "Fetch.fulfillRequest",
                        json!({
                            "requestId": request_id,
                            "responseCode": 200,
                            "responseHeaders": [
                                { "name": "content-type", "value": "text/plain" },
                                { "name": "access-control-allow-origin", "value": "*" },
                            ],
                            "body": "RGVzdGluYXRpb24gY2FwdHVyZWQ=",
                        }),
                        None,
                    ),
                };

                if !queue_priority_cdp(
                    &priority_tx,
                    &next_id,
                    &state,
                    session_id,
                    reply_method,
                    reply_params,
                    "interception",
                ) {
                    return;
                }
                if let Some(target_id) = close_target {
                    if !queue_priority_cdp(
                        &priority_tx,
                        &next_id,
                        &state,
                        None,
                        "Target.closeTarget",
                        json!({ "targetId": target_id }),
                        "popup-close",
                    ) {
                        return;
                    }
                }
            }
            continue;
        }

        // In phone-driver mode, auto-attach pauses every new target (popup, iframe, worker)
        // before navigation or JS executes so we install the WebSocket host guard and auth
        // injection before releasing it.
        if method == "Target.attachedToTarget" {
            let child_sid = params.get("sessionId").and_then(Value::as_str);
            let target_info = params.get("targetInfo");
            let target_id = target_info
                .and_then(|t| t.get("targetId"))
                .and_then(Value::as_str);
            let target_type = target_info
                .and_then(|t| t.get("type"))
                .and_then(Value::as_str);
            let target_context_id = target_info
                .and_then(|t| t.get("browserContextId"))
                .and_then(Value::as_str);
            let waiting = params
                .get("waitingForDebugger")
                .and_then(Value::as_bool)
                .unwrap_or(false);

            let phone_scripts = {
                let mut guard = state.lock().expect("cdp state mutex poisoned");
                if let Some(policy) = guard.phone_policy.as_mut() {
                    let is_main =
                        target_id.is_some() && target_id == policy.main_target_id.as_deref();
                    let is_foreign_context = policy.context_id.is_some()
                        && target_context_id != policy.context_id.as_deref();
                    if is_foreign_context {
                        if let Some(tid) = target_id {
                            policy.foreign_context_target_ids.insert(tid.to_owned());
                        }
                    } else if !is_main && target_type == Some("page") {
                        if let Some(tid) = target_id {
                            policy.popup_target_ids.insert(tid.to_owned());
                        }
                    }
                    Some((
                        is_main,
                        policy.init_script.clone(),
                        policy.worker_init_script.clone(),
                    ))
                } else {
                    None
                }
            };

            if let (Some((is_main, init_script, worker_init_script)), Some(child_sid)) =
                (phone_scripts, child_sid)
            {
                if target_type == Some("service_worker") {
                    if let Some(tid) = target_id {
                        if !queue_priority_cdp(
                            &priority_tx,
                            &next_id,
                            &state,
                            None,
                            "Target.closeTarget",
                            json!({ "targetId": tid }),
                            "target-close",
                        ) {
                            return;
                        }
                    }
                    if waiting
                        && !queue_priority_cdp(
                            &priority_tx,
                            &next_id,
                            &state,
                            Some(child_sid),
                            "Runtime.runIfWaitingForDebugger",
                            json!({}),
                            "auto-attach-resume",
                        )
                    {
                        return;
                    }
                } else if !is_main && matches!(target_type, Some("page") | Some("iframe")) {
                    if !queue_priority_cdp(
                        &priority_tx,
                        &next_id,
                        &state,
                        Some(child_sid),
                        "Page.enable",
                        json!({}),
                        "auto-attach-page",
                    ) || !queue_priority_cdp(
                        &priority_tx,
                        &next_id,
                        &state,
                        Some(child_sid),
                        "Page.addScriptToEvaluateOnNewDocument",
                        json!({ "source": init_script }),
                        "auto-attach-init",
                    ) || !queue_priority_cdp(
                        &priority_tx,
                        &next_id,
                        &state,
                        Some(child_sid),
                        "Target.setAutoAttach",
                        json!({
                            "autoAttach": true,
                            "waitForDebuggerOnStart": true,
                            "flatten": true,
                        }),
                        "auto-attach-nested",
                    ) {
                        return;
                    }
                    if waiting
                        && !queue_priority_cdp(
                            &priority_tx,
                            &next_id,
                            &state,
                            Some(child_sid),
                            "Runtime.runIfWaitingForDebugger",
                            json!({}),
                            "auto-attach-resume",
                        )
                    {
                        return;
                    }
                } else if !is_main && matches!(target_type, Some("worker") | Some("shared_worker"))
                {
                    if !queue_priority_cdp(
                        &priority_tx,
                        &next_id,
                        &state,
                        Some(child_sid),
                        "Runtime.evaluate",
                        json!({ "expression": worker_init_script }),
                        "auto-attach-worker-init",
                    ) {
                        return;
                    }
                    if waiting
                        && !queue_priority_cdp(
                            &priority_tx,
                            &next_id,
                            &state,
                            Some(child_sid),
                            "Runtime.runIfWaitingForDebugger",
                            json!({}),
                            "auto-attach-resume",
                        )
                    {
                        return;
                    }
                } else if waiting
                    && !queue_priority_cdp(
                        &priority_tx,
                        &next_id,
                        &state,
                        Some(child_sid),
                        "Runtime.runIfWaitingForDebugger",
                        json!({}),
                        "auto-attach-resume",
                    )
                {
                    return;
                }
            }
            continue;
        }

        // Defense-in-depth: immediately close any service_worker target if discovered.
        if method == "Target.targetCreated" {
            if let Some(target_info) = params.get("targetInfo") {
                if target_info.get("type").and_then(Value::as_str) == Some("service_worker") {
                    if let Some(target_id) = target_info.get("targetId").and_then(Value::as_str) {
                        if !queue_priority_cdp(
                            &priority_tx,
                            &next_id,
                            &state,
                            None,
                            "Target.closeTarget",
                            json!({ "targetId": target_id }),
                            "target-close",
                        ) {
                            return;
                        }
                    }
                }
            }
            continue;
        }

        // Filter BEFORE buffering into per-session bounded queues.
        if !is_consumed_session_event(method) {
            continue;
        }

        if let Some(sid) = session_id {
            // Hold the short state lock across lookup, nonblocking try_send, and Full handling
            // so unregister_session_and_take_fault can never miss an overflow or leave an orphan
            // session_overflowed entry.
            let mut guard = state.lock().expect("cdp state mutex poisoned");
            let overflowed = if let Some(tx) = guard.session_events.get(sid) {
                match tx.try_send(CdpEvent {
                    method: method.to_owned(),
                    params,
                }) {
                    Ok(()) | Err(mpsc::error::TrySendError::Closed(_)) => false,
                    Err(mpsc::error::TrySendError::Full(_)) => true,
                }
            } else {
                false
            };
            if overflowed {
                guard.session_overflowed.insert(sid.to_owned());
                // Drop sender under the same lock to immediately wake any awaiting step with
                // overflow error without blocking or stalling Fetch.requestPaused interception.
                guard.session_events.remove(sid);
            }
        }
    }

    let mut guard = state.lock().expect("cdp state mutex poisoned");
    guard.fail_transport("CDP pipe reached EOF".to_owned());
}

pub(crate) struct CdpPage<'a> {
    pub(crate) handle: &'a CdpHandle,
    pub(crate) context_id: String,
    pub(crate) target_id: String,
    pub(crate) session_id: String,
    pub(crate) origin_url: Url,
    pub(crate) origin: Origin,
    pub(crate) events: mpsc::Receiver<CdpEvent>,
}

impl<'a> CdpPage<'a> {
    pub(crate) async fn open_isolated(handle: &'a CdpHandle, origin_url: &Url) -> Result<Self> {
        let deadline = tokio::time::Instant::now() + LIFECYCLE_CALL_TIMEOUT;
        let origin = origin_url.origin();
        let ctx = handle
            .call_until(
                None,
                "Target.createBrowserContext",
                json!({ "disposeOnDetach": true }),
                deadline,
            )
            .await
            .context("create isolated browser context")?;
        let context_id = ctx
            .get("browserContextId")
            .and_then(Value::as_str)
            .ok_or_else(|| anyhow!("missing browserContextId"))?
            .to_owned();

        let created = handle
            .call_until(
                None,
                "Target.createTarget",
                json!({
                    "url": "about:blank",
                    "browserContextId": context_id,
                }),
                deadline,
            )
            .await;
        let target_id = match created {
            Ok(v) => v
                .get("targetId")
                .and_then(Value::as_str)
                .ok_or_else(|| anyhow!("missing targetId"))?
                .to_owned(),
            Err(err) => {
                let _ = handle
                    .call_until(
                        None,
                        "Target.disposeBrowserContext",
                        json!({ "browserContextId": context_id }),
                        tokio::time::Instant::now() + Duration::from_secs(3),
                    )
                    .await;
                return Err(err).context("create target in isolated context");
            }
        };

        let attached = handle
            .call_until(
                None,
                "Target.attachToTarget",
                json!({ "targetId": target_id, "flatten": true }),
                deadline,
            )
            .await;
        let session_id = match attached {
            Ok(v) => v
                .get("sessionId")
                .and_then(Value::as_str)
                .ok_or_else(|| anyhow!("missing sessionId"))?
                .to_owned(),
            Err(err) => {
                let _ = handle
                    .call_until(
                        None,
                        "Target.disposeBrowserContext",
                        json!({ "browserContextId": context_id }),
                        tokio::time::Instant::now() + Duration::from_secs(3),
                    )
                    .await;
                return Err(err).context("attach to isolated target");
            }
        };

        let events = handle.register_session(&session_id);
        let page = Self {
            handle,
            context_id,
            target_id,
            session_id,
            origin_url: origin_url.clone(),
            origin,
            events,
        };

        let init = async {
            page.call_until("Page.enable", json!({}), deadline).await?;
            page.call_until("Network.enable", json!({}), deadline)
                .await?;
            page.call_until("Runtime.enable", json!({}), deadline)
                .await?;
            Ok::<(), anyhow::Error>(())
        }
        .await;

        if let Err(err) = init {
            let _ = page.dispose().await;
            return Err(err).context("initialize isolated browser page");
        }
        Ok(page)
    }

    pub(crate) async fn call_until(
        &self,
        method: &str,
        params: Value,
        deadline: tokio::time::Instant,
    ) -> Result<Value> {
        self.handle
            .call_until(Some(&self.session_id), method, params, deadline)
            .await
    }

    pub(crate) async fn eval_value_until(
        &self,
        expression: &str,
        await_promise: bool,
        deadline: tokio::time::Instant,
    ) -> std::result::Result<Value, StepError> {
        let res = self
            .call_until(
                "Runtime.evaluate",
                json!({
                    "expression": expression,
                    "returnByValue": true,
                    "awaitPromise": await_promise,
                }),
                deadline,
            )
            .await
            .map_err(|err| classify_cdp_error(self.handle, &self.session_id, err))?;
        if res.get("exceptionDetails").is_some() {
            return Err(StepError::Criterion(
                CriterionFailureCategory::EvaluationException,
            ));
        }
        Ok(res
            .get("result")
            .and_then(|r| r.get("value"))
            .cloned()
            .unwrap_or(Value::Null))
    }

    pub(crate) async fn eval_remote_object_until(
        &self,
        expression: &str,
        await_promise: bool,
        deadline: tokio::time::Instant,
    ) -> std::result::Result<String, StepError> {
        let res = self
            .call_until(
                "Runtime.evaluate",
                json!({
                    "expression": expression,
                    "returnByValue": false,
                    "awaitPromise": await_promise,
                    "objectGroup": "ou-action",
                }),
                deadline,
            )
            .await
            .map_err(|err| classify_cdp_error(self.handle, &self.session_id, err))?;
        if res.get("exceptionDetails").is_some() {
            return Err(StepError::Criterion(
                CriterionFailureCategory::EvaluationException,
            ));
        }
        res.get("result")
            .and_then(|r| r.get("objectId"))
            .and_then(Value::as_str)
            .map(ToOwned::to_owned)
            .ok_or_else(|| {
                StepError::Infra(DriverError::new(DriverErrorCategory::TransportFailed).into())
            })
    }

    pub(crate) async fn call_function_on_value_until(
        &self,
        object_id: &str,
        function_declaration: &str,
        await_promise: bool,
        deadline: tokio::time::Instant,
    ) -> std::result::Result<Value, StepError> {
        let res = self
            .call_until(
                "Runtime.callFunctionOn",
                json!({
                    "objectId": object_id,
                    "functionDeclaration": function_declaration,
                    "returnByValue": true,
                    "awaitPromise": await_promise,
                }),
                deadline,
            )
            .await
            .map_err(|err| classify_cdp_error(self.handle, &self.session_id, err))?;
        if res.get("exceptionDetails").is_some() {
            return Err(StepError::Criterion(
                CriterionFailureCategory::EvaluationException,
            ));
        }
        Ok(res
            .get("result")
            .and_then(|r| r.get("value"))
            .cloned()
            .unwrap_or(Value::Null))
    }

    pub(crate) async fn release_remote_object(
        &self,
        object_id: &str,
        deadline: tokio::time::Instant,
    ) {
        if self.handle.session_fault(&self.session_id).is_some() {
            return;
        }
        let now = tokio::time::Instant::now();
        let release_deadline = deadline.min(now + Duration::from_millis(250));
        if release_deadline > now {
            let _ = self
                .call_until(
                    "Runtime.releaseObject",
                    json!({ "objectId": object_id }),
                    release_deadline,
                )
                .await;
        }
    }

    pub(crate) fn drain_stale_events(&mut self) {
        while self.events.try_recv().is_ok() {}
    }

    /// Atomically collects any session/transport fault at unregister, disposes the isolated
    /// browser context even when overflow occurred, and propagates overflow or disposal failures
    /// as infrastructure errors.
    pub(crate) async fn dispose(self) -> std::result::Result<(), DriverError> {
        let deadline = tokio::time::Instant::now() + LIFECYCLE_CALL_TIMEOUT;
        let session_fault = self
            .handle
            .unregister_session_and_take_fault(&self.session_id);
        let dispose_res = self
            .handle
            .call_until(
                None,
                "Target.disposeBrowserContext",
                json!({ "browserContextId": self.context_id }),
                deadline,
            )
            .await;
        if session_fault.is_some() {
            return Err(DriverError::new(DriverErrorCategory::TransportFailed));
        }
        dispose_res.map_err(|_| DriverError::new(DriverErrorCategory::ContextLifecycleFailed))?;
        Ok(())
    }
}

/// Classifies a CDP call error: if the transport/session faulted or crashed, preserve it as
/// [`StepError::Infra`]; if the step merely hit its 5-second action deadline, treat it as
/// [`StepError::Criterion`].
fn classify_cdp_error(handle: &CdpHandle, session_id: &str, err: anyhow::Error) -> StepError {
    if handle.session_fault(session_id).is_some() {
        return StepError::Infra(DriverError::new(DriverErrorCategory::TransportFailed).into());
    }
    let msg = err.to_string();
    if msg.contains("timed out") || msg.contains("deadline expired") {
        StepError::Criterion(CriterionFailureCategory::ActionTimeout)
    } else {
        StepError::Infra(DriverError::new(DriverErrorCategory::TransportFailed).into())
    }
}

fn parse_locator_for_step(selector: &str) -> std::result::Result<ParsedLocator, StepError> {
    ParsedLocator::parse(selector).map_err(|err| match err {
        LocatorError::Unsupported(_) => {
            StepError::Infra(DriverError::new(DriverErrorCategory::UnsupportedLocator).into())
        }
        LocatorError::Syntax(_) => StepError::Criterion(CriterionFailureCategory::InvalidLocator),
    })
}

impl OpenStep {
    async fn execute(
        &self,
        page: &mut CdpPage<'_>,
        deadline: tokio::time::Instant,
    ) -> std::result::Result<(), StepError> {
        let url = page
            .origin_url
            .join(&self.path)
            .map_err(|_| StepError::Criterion(CriterionFailureCategory::InvalidPath))?;
        if url.origin() != page.origin {
            return Err(StepError::Criterion(
                CriterionFailureCategory::UnexpectedOrigin,
            ));
        }

        page.drain_stale_events();
        let nav = page
            .call_until("Page.navigate", json!({ "url": url.as_str() }), deadline)
            .await
            .map_err(|err| classify_cdp_error(page.handle, &page.session_id, err))?;
        if nav.get("errorText").and_then(Value::as_str).is_some() {
            return Err(StepError::Criterion(
                CriterionFailureCategory::NavigationFailed,
            ));
        }
        let frame_id = nav
            .get("frameId")
            .and_then(Value::as_str)
            .map(ToOwned::to_owned);
        let loader_id = nav
            .get("loaderId")
            .and_then(Value::as_str)
            .map(ToOwned::to_owned);

        let mut doc_status: Option<u64> = None;
        let mut dom_loaded = false;
        let mut doc_request_id: Option<String> = None;

        while !(dom_loaded && doc_status.is_some()) {
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            if remaining.is_zero() {
                return Err(StepError::Criterion(
                    CriterionFailureCategory::NavigationTimeout,
                ));
            }
            let evt = match tokio::time::timeout_at(deadline, page.events.recv()).await {
                Ok(Some(evt)) => evt,
                Ok(None) => {
                    return Err(StepError::Infra(
                        DriverError::new(DriverErrorCategory::TransportFailed).into(),
                    ));
                }
                Err(_) => {
                    if page.handle.session_fault(&page.session_id).is_some() {
                        return Err(StepError::Infra(
                            DriverError::new(DriverErrorCategory::TransportFailed).into(),
                        ));
                    }
                    return Err(StepError::Criterion(
                        CriterionFailureCategory::NavigationTimeout,
                    ));
                }
            };
            match evt.method.as_str() {
                "Network.requestWillBeSent" => {
                    let is_doc = evt.params.get("type").and_then(Value::as_str) == Some("Document");
                    let same_frame = frame_id.as_deref().is_none()
                        || evt.params.get("frameId").and_then(Value::as_str) == frame_id.as_deref();
                    let same_loader = loader_id.as_deref().is_none()
                        || evt.params.get("loaderId").and_then(Value::as_str)
                            == loader_id.as_deref();
                    if is_doc && same_frame && same_loader {
                        doc_request_id = evt
                            .params
                            .get("requestId")
                            .and_then(Value::as_str)
                            .map(ToOwned::to_owned);
                    }
                }
                "Network.responseReceived" => {
                    let is_doc = evt.params.get("type").and_then(Value::as_str) == Some("Document");
                    let same_frame = frame_id.as_deref().is_none()
                        || evt.params.get("frameId").and_then(Value::as_str) == frame_id.as_deref();
                    let same_loader = loader_id.as_deref().is_none()
                        || evt.params.get("loaderId").and_then(Value::as_str)
                            == loader_id.as_deref();
                    if is_doc && same_frame && same_loader {
                        doc_status = evt
                            .params
                            .get("response")
                            .and_then(|r| r.get("status"))
                            .and_then(Value::as_u64);
                    }
                }
                "Network.loadingFailed" => {
                    let is_doc = evt.params.get("type").and_then(Value::as_str) == Some("Document");
                    let same_req = doc_request_id.is_some()
                        && evt.params.get("requestId").and_then(Value::as_str)
                            == doc_request_id.as_deref();
                    if is_doc && (same_req || doc_status.is_none()) {
                        return Err(StepError::Criterion(
                            CriterionFailureCategory::NavigationFailed,
                        ));
                    }
                }
                "Page.domContentEventFired" => {
                    dom_loaded = true;
                }
                _ => {}
            }
        }

        if !matches!(doc_status, Some(200..=299)) {
            return Err(StepError::Criterion(
                CriterionFailureCategory::NavigationStatus,
            ));
        }
        Ok(())
    }
}

impl ExpectVisibleStep {
    async fn execute(
        &self,
        page: &CdpPage<'_>,
        deadline: tokio::time::Instant,
    ) -> std::result::Result<(), StepError> {
        let locator = parse_locator_for_step(&self.selector)?;
        wait_visible_until(page, &locator, deadline).await
    }
}

impl ExpectTextStep {
    async fn execute(
        &self,
        page: &CdpPage<'_>,
        deadline: tokio::time::Instant,
    ) -> std::result::Result<(), StepError> {
        let locator = parse_locator_for_step(&self.selector)?;
        wait_visible_until(page, &locator, deadline).await?;
        let loc_json = locator.to_json_literal();
        let expr = format!(
            r#"(() => {{
  {JS_LOCATOR_ENGINE}
  const els = __ouResolveLocator({loc_json});
  if (els.length !== 1 || !__ouVisible(els[0])) return null;
  return (els[0].innerText ?? '').trim();
}})()"#
        );
        loop {
            if let Value::String(actual) = page.eval_value_until(&expr, false, deadline).await? {
                if actual == self.value {
                    return Ok(());
                }
            }
            sleep_poll_until(
                TEXT_POLL_INTERVAL,
                deadline,
                CriterionFailureCategory::TextMismatch,
            )
            .await?;
        }
    }
}

/// Locates a unique actionable target, checks 2-frame layout stability and hit-testing,
/// dispatches `mouseMoved`, revalidates the exact original target and hit-test at the actual
/// coordinates `(x, y)` under the same `deadline` (blocking hover-revealed overlays from ever
/// receiving a press or fill), and only then dispatches `mousePressed` + `mouseReleased`.
/// Returns the remote object ID holding `{ el, x, y }` so `FillStep` can also verify focus on
/// the exact original target before releasing it.
async fn locate_and_dispatch_trusted_click(
    page: &CdpPage<'_>,
    locator: &ParsedLocator,
    require_editable: bool,
    deadline: tokio::time::Instant,
) -> std::result::Result<String, StepError> {
    let loc_json = locator.to_json_literal();
    let check_editable = if require_editable { "true" } else { "false" };
    let locate_expr = format!(
        r#"(async () => {{
  {JS_LOCATOR_ENGINE}
  const els = __ouResolveLocator({loc_json});
  if (els.length !== 1) return {{ ok: false, reason: 'count:' + els.length }};
  const el = els[0];
  if (!__ouVisible(el)) return {{ ok: false, reason: 'not_visible' }};
  if (__ouGetAriaDisabled(el)) return {{ ok: false, reason: 'disabled' }};
  if ({check_editable} && !__ouIsEditable(el)) return {{ ok: false, reason: 'not_editable' }};
  el.scrollIntoView({{ block: 'center', inline: 'center', behavior: 'instant' }});
  const nextFrame = () => new Promise((resolve) => requestAnimationFrame(() => resolve()));
  await nextFrame();
  const r1 = el.getBoundingClientRect();
  await nextFrame();
  const r2 = el.getBoundingClientRect();
  if (r2.width <= 0 || r2.height <= 0) return {{ ok: false, reason: 'zero_box' }};
  if (
    Math.abs(r1.left - r2.left) > 0.5 ||
    Math.abs(r1.top - r2.top) > 0.5 ||
    Math.abs(r1.width - r2.width) > 0.5 ||
    Math.abs(r1.height - r2.height) > 0.5
  ) {{
    return {{ ok: false, reason: 'moving' }};
  }}
  const x = r2.left + r2.width / 2;
  const y = r2.top + r2.height / 2;
  if (x < 0 || y < 0 || x >= window.innerWidth || y >= window.innerHeight) {{
    return {{ ok: false, reason: 'offscreen' }};
  }}
  const hit = __ouDeepElementFromPoint(x, y);
  if (!hit || !__ouContainsComposed(el, hit)) {{
    return {{ ok: false, reason: 'obscured' }};
  }}
  return {{ ok: true, el, x, y }};
}})()"#
    );
    let read_meta_fn =
        "function() { return { ok: Boolean(this.ok), reason: this.reason ?? null, x: this.x ?? null, y: this.y ?? null }; }";
    let revalidate_after_move_fn = format!(
        r#"function() {{
  {JS_LOCATOR_ENGINE}
  const el = this.el;
  const x = this.x;
  const y = this.y;
  if (!el || !el.isConnected) return {{ ok: false, reason: 'detached' }};
  const els = __ouResolveLocator({loc_json});
  if (els.length !== 1) return {{ ok: false, reason: 'count:' + els.length }};
  if (els[0] !== el) return {{ ok: false, reason: 'target_changed' }};
  if (!__ouVisible(el)) return {{ ok: false, reason: 'not_visible' }};
  if (__ouGetAriaDisabled(el)) return {{ ok: false, reason: 'disabled' }};
  if ({check_editable} && !__ouIsEditable(el)) return {{ ok: false, reason: 'not_editable' }};
  const r = el.getBoundingClientRect();
  if (r.width <= 0 || r.height <= 0) return {{ ok: false, reason: 'zero_box' }};
  if (x < r.left || x > r.right || y < r.top || y > r.bottom) {{
    return {{ ok: false, reason: 'moving' }};
  }}
  if (x < 0 || y < 0 || x >= window.innerWidth || y >= window.innerHeight) {{
    return {{ ok: false, reason: 'offscreen' }};
  }}
  const hit = __ouDeepElementFromPoint(x, y);
  if (!hit || !__ouContainsComposed(el, hit)) {{
    return {{ ok: false, reason: 'obscured' }};
  }}
  return {{ ok: true }};
}}"#
    );

    let preserve_last_category = |err: StepError, last: CriterionFailureCategory| match err {
        StepError::Criterion(CriterionFailureCategory::ActionTimeout) => StepError::Criterion(last),
        other => other,
    };
    let mut last_category = CriterionFailureCategory::ActionTimeout;
    loop {
        let obj_id = page
            .eval_remote_object_until(&locate_expr, true, deadline)
            .await
            .map_err(|err| preserve_last_category(err, last_category))?;
        let meta = match page
            .call_function_on_value_until(&obj_id, read_meta_fn, false, deadline)
            .await
        {
            Ok(v) => v,
            Err(err) => {
                page.release_remote_object(&obj_id, deadline).await;
                return Err(preserve_last_category(err, last_category));
            }
        };
        let mut coords: Option<(f64, f64)> = None;
        if let Value::Object(map) = meta {
            if map.get("ok").and_then(Value::as_bool) == Some(true) {
                if let (Some(x), Some(y)) = (
                    map.get("x").and_then(Value::as_f64),
                    map.get("y").and_then(Value::as_f64),
                ) {
                    coords = Some((x, y));
                }
            } else if let Some(reason) = map.get("reason").and_then(Value::as_str) {
                last_category = CriterionFailureCategory::from_actionability_reason(reason);
            }
        }
        let Some((x, y)) = coords else {
            page.release_remote_object(&obj_id, deadline).await;
            sleep_poll_until(ACTION_POLL_INTERVAL, deadline, last_category).await?;
            continue;
        };

        // Valid actionable coordinates have been confirmed; clear any prior locate failure category
        // so a fresh mouseMoved or post-move recheck timeout is never masked by stale obstruction.
        last_category = CriterionFailureCategory::ActionTimeout;

        // Move the pointer first, then revalidate the original target & hit at (x, y) BEFORE
        // dispatching mousePressed so hover-revealed overlays never receive a press or fill.
        if let Err(err) = page
            .call_until(
                "Input.dispatchMouseEvent",
                json!({ "type": "mouseMoved", "x": x, "y": y }),
                deadline,
            )
            .await
            .map_err(|err| classify_cdp_error(page.handle, &page.session_id, err))
        {
            page.release_remote_object(&obj_id, deadline).await;
            return Err(err);
        }

        let recheck = match page
            .call_function_on_value_until(&obj_id, &revalidate_after_move_fn, false, deadline)
            .await
        {
            Ok(v) => v,
            Err(err) => {
                page.release_remote_object(&obj_id, deadline).await;
                return Err(err);
            }
        };
        let still_ok = recheck
            .as_object()
            .and_then(|m| m.get("ok"))
            .and_then(Value::as_bool)
            == Some(true);
        if !still_ok {
            if let Some(reason) = recheck
                .as_object()
                .and_then(|m| m.get("reason"))
                .and_then(Value::as_str)
            {
                last_category = CriterionFailureCategory::from_actionability_reason(reason);
            }
            page.release_remote_object(&obj_id, deadline).await;
            sleep_poll_until(ACTION_POLL_INTERVAL, deadline, last_category).await?;
            continue;
        }

        let press_res = page
            .call_until(
                "Input.dispatchMouseEvent",
                json!({
                    "type": "mousePressed",
                    "x": x,
                    "y": y,
                    "button": "left",
                    "clickCount": 1,
                }),
                deadline,
            )
            .await
            .map_err(|err| classify_cdp_error(page.handle, &page.session_id, err));
        if let Err(err) = press_res {
            page.release_remote_object(&obj_id, deadline).await;
            return Err(err);
        }
        let release_res = page
            .call_until(
                "Input.dispatchMouseEvent",
                json!({
                    "type": "mouseReleased",
                    "x": x,
                    "y": y,
                    "button": "left",
                    "clickCount": 1,
                }),
                deadline,
            )
            .await
            .map_err(|err| classify_cdp_error(page.handle, &page.session_id, err));
        if let Err(err) = release_res {
            page.release_remote_object(&obj_id, deadline).await;
            return Err(err);
        }
        return Ok(obj_id);
    }
}

impl FillStep {
    async fn execute(
        &self,
        page: &CdpPage<'_>,
        deadline: tokio::time::Instant,
    ) -> std::result::Result<(), StepError> {
        let locator = parse_locator_for_step(&self.selector)?;
        let loc_json = locator.to_json_literal();

        // Focus target with a real trusted mouse click (with post-mouseMoved revalidation).
        // Keep `obj_id` alive through completion so element identity and focus are verified on
        // the exact original DOM node at every editing stage.
        let obj_id = locate_and_dispatch_trusted_click(page, &locator, true, deadline).await?;

        let verify_focus_fn = format!(
            r#"function() {{
  {JS_LOCATOR_ENGINE}
  const el = this.el;
  if (!el || !el.isConnected || !__ouIsEditable(el)) return false;
  const els = __ouResolveLocator({loc_json});
  if (els.length !== 1 || els[0] !== el) return false;
  return __ouOwnsEditingFocus(el);
}}"#
        );

        let verify_final_fn = format!(
            r#"function() {{
  {JS_LOCATOR_ENGINE}
  const el = this.el;
  if (!el || !el.isConnected) return {{ status: 'identity_lost' }};
  const els = __ouResolveLocator({loc_json});
  if (els.length !== 1 || els[0] !== el) return {{ status: 'identity_lost' }};
  if (!__ouOwnsEditingFocus(el)) return {{ status: 'focus_lost' }};
  const actual = el.isContentEditable ? (el.textContent ?? '') : (el.value ?? '');
  return {{ status: 'ok', value: actual }};
}}"#
        );

        let fill_result: std::result::Result<(), StepError> = async {
            // 1. Verify original element still matches uniquely and owns focus after click.
            if page
                .call_function_on_value_until(&obj_id, &verify_focus_fn, false, deadline)
                .await?
                != Value::Bool(true)
            {
                return Err(StepError::Criterion(CriterionFailureCategory::FocusFailed));
            }

            // 2. Select existing content using trusted CDP selectAll.
            page.call_until(
                "Input.dispatchKeyEvent",
                json!({
                    "type": "rawKeyDown",
                    "modifiers": 2,
                    "key": "a",
                    "code": "KeyA",
                    "windowsVirtualKeyCode": 65,
                    "commands": ["selectAll"],
                }),
                deadline,
            )
            .await
            .map_err(|err| classify_cdp_error(page.handle, &page.session_id, err))?;
            page.call_until(
                "Input.dispatchKeyEvent",
                json!({
                    "type": "keyUp",
                    "modifiers": 2,
                    "key": "a",
                    "code": "KeyA",
                    "windowsVirtualKeyCode": 65,
                }),
                deadline,
            )
            .await
            .map_err(|err| classify_cdp_error(page.handle, &page.session_id, err))?;

            // 3. Re-verify original element identity and focus BEFORE replacing/clearing so a
            // focus/keydown handler redirecting focus or swapping the node can never mutate a
            // different field.
            if page
                .call_function_on_value_until(&obj_id, &verify_focus_fn, false, deadline)
                .await?
                != Value::Bool(true)
            {
                return Err(StepError::Criterion(CriterionFailureCategory::FocusFailed));
            }

            // 4. Non-empty replacement replaces the active selection atomically via
            // Input.insertText without a separate destructive Backspace clear; only empty fill
            // dispatches Backspace to clear the selection.
            if self.value.is_empty() {
                page.call_until(
                    "Input.dispatchKeyEvent",
                    json!({
                        "type": "rawKeyDown",
                        "key": "Backspace",
                        "code": "Backspace",
                        "windowsVirtualKeyCode": 8,
                        "commands": ["deleteBackward"],
                    }),
                    deadline,
                )
                .await
                .map_err(|err| classify_cdp_error(page.handle, &page.session_id, err))?;
                page.call_until(
                    "Input.dispatchKeyEvent",
                    json!({
                        "type": "keyUp",
                        "key": "Backspace",
                        "code": "Backspace",
                        "windowsVirtualKeyCode": 8,
                    }),
                    deadline,
                )
                .await
                .map_err(|err| classify_cdp_error(page.handle, &page.session_id, err))?;
            } else {
                page.call_until("Input.insertText", json!({ "text": self.value }), deadline)
                    .await
                    .map_err(|err| classify_cdp_error(page.handle, &page.session_id, err))?;
            }

            // 5. Verify identity, focus, and resulting value directly on the original element.
            let final_val = page
                .call_function_on_value_until(&obj_id, &verify_final_fn, false, deadline)
                .await?;
            match final_val.get("status").and_then(Value::as_str) {
                Some("ok") => match final_val.get("value").and_then(Value::as_str) {
                    Some(actual) if actual == self.value => Ok(()),
                    _ => Err(StepError::Criterion(
                        CriterionFailureCategory::FillValueMismatch,
                    )),
                },
                Some("identity_lost") | Some("focus_lost") => {
                    Err(StepError::Criterion(CriterionFailureCategory::FocusFailed))
                }
                _ => Err(StepError::Criterion(
                    CriterionFailureCategory::FillValueMismatch,
                )),
            }
        }
        .await;

        page.release_remote_object(&obj_id, deadline).await;
        fill_result
    }
}

impl ClickStep {
    async fn execute(
        &self,
        page: &CdpPage<'_>,
        deadline: tokio::time::Instant,
    ) -> std::result::Result<(), StepError> {
        let locator = parse_locator_for_step(&self.selector)?;
        let obj_id = locate_and_dispatch_trusted_click(page, &locator, false, deadline).await?;
        page.release_remote_object(&obj_id, deadline).await;
        Ok(())
    }
}

impl BrowserStep {
    async fn execute(
        &self,
        page: &mut CdpPage<'_>,
        deadline: tokio::time::Instant,
    ) -> std::result::Result<(), StepError> {
        match self {
            Self::Open(step) => step.execute(page, deadline).await,
            Self::Fill(step) => step.execute(page, deadline).await,
            Self::Click(step) => step.execute(page, deadline).await,
            Self::ExpectVisible(step) => step.execute(page, deadline).await,
            Self::ExpectText(step) => step.execute(page, deadline).await,
        }
    }
}

async fn sleep_poll_until(
    interval: Duration,
    deadline: tokio::time::Instant,
    timeout_category: CriterionFailureCategory,
) -> std::result::Result<(), StepError> {
    let now = tokio::time::Instant::now();
    if now >= deadline {
        return Err(StepError::Criterion(timeout_category));
    }
    let remaining = deadline.saturating_duration_since(now);
    tokio::time::sleep(interval.min(remaining)).await;
    if tokio::time::Instant::now() >= deadline {
        return Err(StepError::Criterion(timeout_category));
    }
    Ok(())
}

async fn wait_visible_until(
    page: &CdpPage<'_>,
    locator: &ParsedLocator,
    deadline: tokio::time::Instant,
) -> std::result::Result<(), StepError> {
    let loc_json = locator.to_json_literal();
    let expr = format!(
        r#"(() => {{
  {JS_LOCATOR_ENGINE}
  const els = __ouResolveLocator({loc_json});
  return els.length === 1 && __ouVisible(els[0]);
}})()"#
    );
    loop {
        if page.eval_value_until(&expr, false, deadline).await? == Value::Bool(true) {
            return Ok(());
        }
        sleep_poll_until(
            ACTION_POLL_INTERVAL,
            deadline,
            CriterionFailureCategory::ElementNotVisible,
        )
        .await?;
    }
}

async fn inspect_element_until(
    page: &CdpPage<'_>,
    selector: &str,
    deadline: tokio::time::Instant,
) -> std::result::Result<String, StepError> {
    let locator = parse_locator_for_step(selector)?;
    wait_visible_until(page, &locator, deadline).await?;
    let loc_json = locator.to_json_literal();
    let expr = format!(
        r#"(() => {{
  {JS_LOCATOR_ENGINE}
  const els = __ouResolveLocator({loc_json});
  if (els.length !== 1) return null;
  return els[0].innerText ?? '';
}})()"#
    );
    match page.eval_value_until(&expr, false, deadline).await? {
        Value::String(text) => Ok(text.chars().take(INSPECT_MAX_CHARS).collect()),
        _ => Err(StepError::Criterion(
            CriterionFailureCategory::InspectFailed,
        )),
    }
}

async fn run_criterion(
    browser: &CdpBrowser,
    origin_url: &Url,
    steps: &[BrowserStep],
    inspect: Option<&str>,
) -> Result<CriterionOutcome> {
    let mut stderr = std::io::stderr();
    run_criterion_with_log(browser, origin_url, steps, inspect, &mut stderr).await
}

async fn run_criterion_with_log<W: Write>(
    browser: &CdpBrowser,
    origin_url: &Url,
    steps: &[BrowserStep],
    inspect: Option<&str>,
    stderr: &mut W,
) -> Result<CriterionOutcome> {
    run_criterion_on_handle(&browser.handle, origin_url, steps, inspect, stderr).await
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PreflightFailure {
    Unsupported,
    InvalidStep(usize),
    InvalidInspect(usize),
    Criterion {
        step: usize,
        category: CriterionFailureCategory,
    },
}

fn step_selector(step: &BrowserStep) -> Option<&str> {
    match step {
        BrowserStep::Open(_) => None,
        BrowserStep::Fill(s) => Some(s.selector.as_str()),
        BrowserStep::Click(s) => Some(s.selector.as_str()),
        BrowserStep::ExpectVisible(s) => Some(s.selector.as_str()),
        BrowserStep::ExpectText(s) => Some(s.selector.as_str()),
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
struct IndexedNativeSyntaxCheck {
    step: usize,
    is_inspect: bool,
    #[serde(flatten)]
    check: NativeSyntaxCheck,
}

/// Parses every action selector and optional `inspect` selector BEFORE opening a page or
/// executing any browser actions so trailing invalid or unsupported selectors never cause
/// partial side effects. Checks for `Unsupported` across all selectors first so an unsupported
/// trailing selector is never masked by an earlier syntax error. Returns native browser-engine
/// syntax checks (CSS, XPath, RegExp) to execute on `about:blank` before step 1 runs.
fn preflight_criterion_selectors(
    steps: &[BrowserStep],
    inspect: Option<&str>,
) -> std::result::Result<Vec<IndexedNativeSyntaxCheck>, PreflightFailure> {
    for step in steps {
        if let Some(sel) = step_selector(step) {
            if matches!(ParsedLocator::parse(sel), Err(LocatorError::Unsupported(_))) {
                return Err(PreflightFailure::Unsupported);
            }
        }
    }
    if let Some(sel) = inspect {
        if matches!(ParsedLocator::parse(sel), Err(LocatorError::Unsupported(_))) {
            return Err(PreflightFailure::Unsupported);
        }
    }

    let mut native_checks = Vec::new();
    for (idx, step) in steps.iter().enumerate() {
        if let Some(sel) = step_selector(step) {
            match ParsedLocator::parse(sel) {
                Ok(parsed) => {
                    for check in parsed.collect_native_syntax_checks() {
                        native_checks.push(IndexedNativeSyntaxCheck {
                            step: idx + 1,
                            is_inspect: false,
                            check,
                        });
                    }
                }
                Err(LocatorError::Syntax(_)) => return Err(PreflightFailure::InvalidStep(idx + 1)),
                Err(LocatorError::Unsupported(_)) => return Err(PreflightFailure::Unsupported),
            }
        }
    }
    if let Some(sel) = inspect {
        match ParsedLocator::parse(sel) {
            Ok(parsed) => {
                for check in parsed.collect_native_syntax_checks() {
                    native_checks.push(IndexedNativeSyntaxCheck {
                        step: steps.len() + 1,
                        is_inspect: true,
                        check,
                    });
                }
            }
            Err(LocatorError::Syntax(_)) => {
                return Err(PreflightFailure::InvalidInspect(steps.len() + 1))
            }
            Err(LocatorError::Unsupported(_)) => return Err(PreflightFailure::Unsupported),
        }
    }
    Ok(native_checks)
}

/// Validates native CSS, XPath, and RegExp syntax in Chromium while the isolated page is still
/// on `about:blank` (before any target navigation or action executes).
async fn preflight_native_selectors_on_blank(
    page: &CdpPage<'_>,
    checks: &[IndexedNativeSyntaxCheck],
    deadline: tokio::time::Instant,
) -> std::result::Result<(), std::result::Result<PreflightFailure, anyhow::Error>> {
    if checks.is_empty() {
        return Ok(());
    }
    let checks_json = serde_json::to_string(checks)
        .expect("IndexedNativeSyntaxCheck JSON encoding cannot fail")
        .replace('\u{2028}', "\\u2028")
        .replace('\u{2029}', "\\u2029");
    let expr = format!(
        r#"(() => {{
  const __ouPreflightNativeSelectors = {checks_json};
  for (const item of __ouPreflightNativeSelectors) {{
    try {{
      if (item.kind === 'css') {{
        document.querySelectorAll(item.expr);
      }} else if (item.kind === 'x_path') {{
        const expr = item.scoped && item.expr.startsWith('/') ? '.' + item.expr : item.expr;
        document.evaluate(expr, document, null, XPathResult.ORDERED_NODE_SNAPSHOT_TYPE, null);
      }} else if (item.kind === 'regex') {{
        new RegExp(item.pattern, item.flags);
      }}
    }} catch (_e) {{
      return {{ ok: false, syntax_error: true, is_inspect: item.is_inspect, step: item.step }};
    }}
  }}
  return {{ ok: true }};
}})()"#
    );
    match page.eval_value_until(&expr, false, deadline).await {
        Ok(val) if val.get("ok").and_then(Value::as_bool) == Some(true) => Ok(()),
        Ok(val)
            if val.get("ok").and_then(Value::as_bool) == Some(false)
                && val.get("syntax_error").and_then(Value::as_bool) == Some(true) =>
        {
            let Some(step) = val
                .get("step")
                .and_then(Value::as_u64)
                .and_then(|s| usize::try_from(s).ok())
            else {
                return Err(Err(
                    DriverError::new(DriverErrorCategory::TransportFailed).into()
                ));
            };
            let Some(is_inspect) = val.get("is_inspect").and_then(Value::as_bool) else {
                return Err(Err(
                    DriverError::new(DriverErrorCategory::TransportFailed).into()
                ));
            };
            if !checks
                .iter()
                .any(|c| c.step == step && c.is_inspect == is_inspect)
            {
                return Err(Err(
                    DriverError::new(DriverErrorCategory::TransportFailed).into()
                ));
            }
            if is_inspect {
                Err(Ok(PreflightFailure::InvalidInspect(step)))
            } else {
                Err(Ok(PreflightFailure::InvalidStep(step)))
            }
        }
        Ok(_) => Err(Err(
            DriverError::new(DriverErrorCategory::TransportFailed).into()
        )),
        Err(StepError::Infra(err)) => Err(Err(err)),
        Err(StepError::Criterion(category)) => {
            Err(Ok(PreflightFailure::Criterion { step: 1, category }))
        }
    }
}

/// Preflights all batch criteria for unsupported locators before running any criterion so an
/// unsupported locator in a later criterion cannot allow earlier criteria to cause side effects.
fn preflight_batch_unsupported(criteria: &BTreeMap<String, Vec<BrowserStep>>) -> Result<()> {
    for steps in criteria.values() {
        if matches!(
            preflight_criterion_selectors(steps, None),
            Err(PreflightFailure::Unsupported)
        ) {
            return Err(DriverError::new(DriverErrorCategory::UnsupportedLocator).into());
        }
    }
    Ok(())
}

#[derive(Debug, Clone, Serialize)]
struct BatchCaptureOutput {
    observations: BTreeMap<String, usize>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    visual_artifacts: Vec<order_up_core::visual_qa::BrowserVisualArtifactPayload>,
}

const VISUAL_CAPTURE_TIMEOUT: Duration = Duration::from_secs(5);

async fn capture_page_screenshot(
    page: &CdpPage<'_>,
    criterion: &str,
    step: u32,
    kind: order_up_core::visual_qa::VisualArtifactKind,
    outcome: order_up_core::visual_qa::VisualArtifactOutcome,
) -> Option<order_up_core::visual_qa::BrowserVisualArtifactPayload> {
    if page.handle.session_fault(&page.session_id).is_some() {
        return None;
    }
    for quality in [60u8, 35u8] {
        let deadline = tokio::time::Instant::now() + VISUAL_CAPTURE_TIMEOUT;
        let Ok(shot) = page
            .call_until(
                "Page.captureScreenshot",
                json!({ "format": "jpeg", "quality": quality }),
                deadline,
            )
            .await
        else {
            return None;
        };
        let data = shot.get("data").and_then(Value::as_str)?;
        if let Ok(bytes) = order_up_core::visual_qa::decode_base64_bounded(
            data,
            order_up_core::visual_qa::MAX_VISUAL_ARTIFACT_BYTES,
        ) {
            if let Ok(payload) = order_up_core::visual_qa::build_visual_payload(
                criterion.to_owned(),
                step,
                kind,
                outcome,
                order_up_core::visual_qa::VisualArtifactMime::Jpeg,
                &bytes,
            ) {
                return Some(payload);
            }
        }
    }
    None
}

async fn run_batch_capture_on_handle<W: Write>(
    handle: &CdpHandle,
    origin_url: &Url,
    criteria: &BTreeMap<String, Vec<BrowserStep>>,
    stderr: &mut W,
) -> Result<BatchCaptureOutput> {
    preflight_batch_unsupported(criteria)?;
    let mut observations = BTreeMap::new();
    let mut visual_artifacts: Vec<order_up_core::visual_qa::BrowserVisualArtifactPayload> =
        Vec::new();
    let mut total_bytes: usize = 0;

    for (name, steps) in criteria {
        let remaining_slots = order_up_core::visual_qa::MAX_VISUAL_ARTIFACTS_PER_RUN
            .saturating_sub(visual_artifacts.len());
        let (outcome, mut captured) = run_criterion_on_handle_with_capture(
            handle,
            origin_url,
            name,
            steps,
            None,
            stderr,
            remaining_slots > 0,
        )
        .await?;
        let step_code = outcome.step_code();
        observations.insert(name.clone(), step_code);

        // Keep final/failure frames ahead of intermediate keyframes when enforcing budgets.
        captured.sort_by_key(|item| match item.kind {
            order_up_core::visual_qa::VisualArtifactKind::Failure => 0u8,
            order_up_core::visual_qa::VisualArtifactKind::Final => 1u8,
            order_up_core::visual_qa::VisualArtifactKind::Keyframe => 2u8,
        });
        let mut per_crit = 0usize;
        for item in captured {
            if visual_artifacts.len() >= order_up_core::visual_qa::MAX_VISUAL_ARTIFACTS_PER_RUN
                || per_crit >= order_up_core::visual_qa::MAX_VISUAL_KEYFRAMES_PER_CRITERION
            {
                break;
            }
            let item_bytes = item.byte_len as usize;
            if total_bytes.saturating_add(item_bytes)
                > order_up_core::visual_qa::MAX_VISUAL_TOTAL_BYTES
            {
                continue;
            }
            total_bytes += item_bytes;
            per_crit += 1;
            visual_artifacts.push(item);
        }
    }

    Ok(BatchCaptureOutput {
        observations,
        visual_artifacts,
    })
}

async fn run_batch_on_handle<W: Write>(
    handle: &CdpHandle,
    origin_url: &Url,
    criteria: &BTreeMap<String, Vec<BrowserStep>>,
    stderr: &mut W,
) -> Result<BTreeMap<String, usize>> {
    preflight_batch_unsupported(criteria)?;
    let mut results = BTreeMap::new();
    for (name, steps) in criteria {
        let outcome = run_criterion_on_handle(handle, origin_url, steps, None, stderr).await?;
        results.insert(name.clone(), outcome.step_code());
    }
    Ok(results)
}

fn format_preflight_failure<W: Write>(
    failure: PreflightFailure,
    stderr: &mut W,
) -> Result<CriterionOutcome> {
    match failure {
        PreflightFailure::Unsupported => {
            Err(DriverError::new(DriverErrorCategory::UnsupportedLocator).into())
        }
        PreflightFailure::InvalidStep(step) => {
            let _ = writeln!(
                stderr,
                "Browser step {} failed: {}",
                step,
                CriterionFailureCategory::InvalidLocator.as_str()
            );
            Ok(CriterionOutcome::FailedAt(step))
        }
        PreflightFailure::InvalidInspect(step) => {
            let _ = writeln!(
                stderr,
                "Browser inspect failed at step {}: {}",
                step,
                CriterionFailureCategory::InvalidLocator.as_str()
            );
            Ok(CriterionOutcome::InspectFailed {
                step,
                error: "The requested element could not be inspected".to_owned(),
            })
        }
        PreflightFailure::Criterion { step, category } => {
            let _ = writeln!(
                stderr,
                "Browser step {} failed: {}",
                step,
                category.as_str()
            );
            Ok(CriterionOutcome::FailedAt(step))
        }
    }
}

async fn run_criterion_on_handle<W: Write>(
    handle: &CdpHandle,
    origin_url: &Url,
    steps: &[BrowserStep],
    inspect: Option<&str>,
    stderr: &mut W,
) -> Result<CriterionOutcome> {
    let (outcome, _) =
        run_criterion_on_handle_with_capture(handle, origin_url, "", steps, inspect, stderr, false)
            .await?;
    Ok(outcome)
}

async fn run_criterion_on_handle_with_capture<W: Write>(
    handle: &CdpHandle,
    origin_url: &Url,
    criterion_name: &str,
    steps: &[BrowserStep],
    inspect: Option<&str>,
    stderr: &mut W,
    capture_visual: bool,
) -> Result<(
    CriterionOutcome,
    Vec<order_up_core::visual_qa::BrowserVisualArtifactPayload>,
)> {
    // 1. Rust-side selector preflight BEFORE opening any browser context or causing effects.
    let native_checks = match preflight_criterion_selectors(steps, inspect) {
        Ok(checks) => checks,
        Err(failure) => return Ok((format_preflight_failure(failure, stderr)?, Vec::new())),
    };

    // Infrastructure failures during context setup propagate as `Err` (exit 1 -> UnavailableKind::Driver).
    let mut page = CdpPage::open_isolated(handle, origin_url)
        .await
        .map_err(|_| DriverError::new(DriverErrorCategory::ContextLifecycleFailed))?;

    let mut captured: Vec<order_up_core::visual_qa::BrowserVisualArtifactPayload> = Vec::new();
    let capture_open_keyframe = capture_visual && !criterion_name.is_empty() && steps.len() > 2;

    let exec_result: std::result::Result<CriterionOutcome, anyhow::Error> = async {
        // 2. Native Chromium CSS/XPath/RegExp syntax preflight on `about:blank` BEFORE step 1
        // navigates to the target app or executes any actions.
        let preflight_deadline = tokio::time::Instant::now() + ACTION_TIMEOUT;
        match preflight_native_selectors_on_blank(&page, &native_checks, preflight_deadline).await {
            Ok(()) => {
                if page.handle.session_fault(&page.session_id).is_some() {
                    return Err(DriverError::new(DriverErrorCategory::TransportFailed).into());
                }
            }
            Err(Ok(failure)) => return format_preflight_failure(failure, stderr),
            Err(Err(err)) => return Err(err),
        }

        for (idx, step) in steps.iter().enumerate() {
            let deadline = tokio::time::Instant::now() + ACTION_TIMEOUT;
            match step.execute(&mut page, deadline).await {
                Ok(()) => {
                    if page.handle.session_fault(&page.session_id).is_some() {
                        return Err(DriverError::new(DriverErrorCategory::TransportFailed).into());
                    }
                    if capture_open_keyframe && idx == 0 {
                        if let Some(shot) = capture_page_screenshot(
                            &page,
                            criterion_name,
                            1,
                            order_up_core::visual_qa::VisualArtifactKind::Keyframe,
                            order_up_core::visual_qa::VisualArtifactOutcome::Pass,
                        )
                        .await
                        {
                            captured.push(shot);
                        }
                    }
                }
                Err(StepError::Criterion(category)) => {
                    let _ = writeln!(
                        stderr,
                        "Browser step {} failed: {}",
                        idx + 1,
                        category.as_str()
                    );
                    if capture_visual && !criterion_name.is_empty() {
                        for item in &mut captured {
                            item.outcome = order_up_core::visual_qa::VisualArtifactOutcome::Fail;
                        }
                        if let Some(shot) = capture_page_screenshot(
                            &page,
                            criterion_name,
                            (idx + 1) as u32,
                            order_up_core::visual_qa::VisualArtifactKind::Failure,
                            order_up_core::visual_qa::VisualArtifactOutcome::Fail,
                        )
                        .await
                        {
                            captured.push(shot);
                        }
                    }
                    return Ok(CriterionOutcome::FailedAt(idx + 1));
                }
                Err(StepError::Infra(err)) => return Err(err),
            }
        }
        if let Some(selector) = inspect {
            let deadline = tokio::time::Instant::now() + ACTION_TIMEOUT;
            match inspect_element_until(&page, selector, deadline).await {
                Ok(text) => Ok(CriterionOutcome::Inspected { text }),
                Err(StepError::Criterion(category)) => {
                    let _ = writeln!(
                        stderr,
                        "Browser inspect failed at step {}: {}",
                        steps.len() + 1,
                        category.as_str()
                    );
                    Ok(CriterionOutcome::InspectFailed {
                        step: steps.len() + 1,
                        error: "The requested element could not be inspected".to_owned(),
                    })
                }
                Err(StepError::Infra(err)) => Err(err),
            }
        } else {
            if capture_visual && !criterion_name.is_empty() {
                if let Some(shot) = capture_page_screenshot(
                    &page,
                    criterion_name,
                    steps.len() as u32,
                    order_up_core::visual_qa::VisualArtifactKind::Final,
                    order_up_core::visual_qa::VisualArtifactOutcome::Pass,
                )
                .await
                {
                    captured.push(shot);
                }
            }
            Ok(CriterionOutcome::Passed)
        }
    }
    .await;

    // Context disposal runs unconditionally (even after session overflow) and atomically
    // surfaces any session overflow or disposal failure as an infrastructure error.
    let dispose_result = page.dispose().await.map_err(anyhow::Error::new);
    match (exec_result, dispose_result) {
        (Err(exec_err), _) => Err(exec_err),
        (Ok(_), Err(dispose_err)) => Err(dispose_err),
        (Ok(outcome), Ok(())) => Ok((outcome, captured)),
    }
}

fn origin_url_from_ready(ready_url: &Url) -> Result<Url> {
    let origin = ready_url.origin().ascii_serialization();
    Url::parse(&origin).context("parse origin URL from ready_url")
}

/// Entrypoint for `order-up-verifier browser-driver [review <app_json>]`.
/// Returns exit code `0` on success, `2` on app startup/readiness failure, `1` on driver failure.
pub async fn run_cli<I>(args: I) -> i32
where
    I: Iterator<Item = String>,
{
    let mut stderr = std::io::stderr();
    match run_inner(args).await {
        Ok(()) => 0,
        Err(err) => log_cli_error(&err, &mut stderr),
    }
}

fn log_cli_error<W: Write>(err: &anyhow::Error, stderr: &mut W) -> i32 {
    let (category, code) = classify_cli_error(err);
    let _ = writeln!(stderr, "Browser evaluation failed: {}", category.as_str());
    code
}

async fn run_inner<I>(args: I) -> Result<()>
where
    I: Iterator<Item = String>,
{
    let mode = DriverMode::parse_args(args)?;
    let spec = mode.load_spec()?;
    let port = spec
        .ready_url
        .port()
        .ok_or_else(|| anyhow!("ready_url must include an explicit port"))?;
    let origin_url = origin_url_from_ready(&spec.ready_url)?;

    let app_wrapper = std::env::var("ORDER_UP_BROWSER_APP")
        .context("ORDER_UP_BROWSER_APP environment variable not set")?;
    let chromium_bin = std::env::var("ORDER_UP_CHROMIUM_BIN")
        .context("ORDER_UP_CHROMIUM_BIN environment variable not set")?;
    ensure!(
        PathBuf::from(&chromium_bin).is_file(),
        "ORDER_UP_CHROMIUM_BIN does not point to a file: {chromium_bin}"
    );

    let mut app = ManagedChild::spawn_app(&app_wrapper, port, &spec.start)?;
    wait_for_readiness(&mut app, &spec.ready_url).await?;

    let browser = CdpBrowser::launch(&chromium_bin, origin_url.origin()).await?;

    let result = match mode {
        DriverMode::Review(_) => {
            let mut stdout = std::io::stdout().lock();
            writeln!(
                stdout,
                "{}",
                json!({
                    "ready": true,
                    "origin": spec.ready_url.origin().ascii_serialization(),
                })
            )?;
            stdout.flush()?;
            drop(stdout);

            let (line_tx, mut line_rx) = mpsc::channel(MAX_REVIEW_QUEUE);
            std::thread::Builder::new()
                .name("order-up-browser-stdin".to_owned())
                .spawn(move || {
                    let stdin = std::io::stdin();
                    let mut reader = BufReader::new(stdin.lock());
                    loop {
                        match read_bounded_line(&mut reader, MAX_REVIEW_LINE_BYTES) {
                            Ok(Some(line)) => {
                                if line_tx.blocking_send(Ok(line)).is_err() {
                                    break;
                                }
                            }
                            Ok(None) => break,
                            Err(err) => {
                                let _ = line_tx.blocking_send(Err(err));
                                break;
                            }
                        }
                    }
                })
                .context("spawn review stdin reader thread")?;

            let declared_criteria: std::collections::BTreeSet<String> =
                spec.criteria.keys().cloned().collect();
            while let Some(line_res) = line_rx.recv().await {
                let line = line_res.context("read review browser command")?;
                let reply = match parse_and_validate_review_line(&line, &declared_criteria) {
                    Err(err) => json!({ "error": err.category.as_str() }),
                    Ok(ReviewCommand::Check(check)) => {
                        let Some(steps) = spec.criteria.get(&check.criterion) else {
                            return Err(anyhow::Error::new(DriverError::new(
                                DriverErrorCategory::InvalidInput,
                            )));
                        };
                        match run_criterion(&browser, &origin_url, steps, None).await {
                            Ok(outcome) => outcome.to_review_json(),
                            Err(err)
                                if err.downcast_ref::<DriverError>().is_some_and(|e| {
                                    e.category == DriverErrorCategory::UnsupportedLocator
                                }) =>
                            {
                                json!({ "error": DriverErrorCategory::UnsupportedLocator.as_str() })
                            }
                            Err(err) => return Err(err),
                        }
                    }
                    Ok(ReviewCommand::Try(try_cmd)) => match run_criterion(
                        &browser,
                        &origin_url,
                        &try_cmd.steps,
                        try_cmd.inspect.as_deref(),
                    )
                    .await
                    {
                        Ok(outcome) => outcome.to_review_json(),
                        Err(err)
                            if err.downcast_ref::<DriverError>().is_some_and(|e| {
                                e.category == DriverErrorCategory::UnsupportedLocator
                            }) =>
                        {
                            json!({ "error": DriverErrorCategory::UnsupportedLocator.as_str() })
                        }
                        Err(err) => return Err(err),
                    },
                };
                let mut stdout = std::io::stdout().lock();
                writeln!(stdout, "{reply}")?;
                stdout.flush()?;
            }
            Ok(())
        }
        DriverMode::Batch(_) => {
            let mut stderr = std::io::stderr();
            let results =
                run_batch_on_handle(&browser.handle, &origin_url, &spec.criteria, &mut stderr)
                    .await?;
            let mut stdout = std::io::stdout().lock();
            serde_json::to_writer(&mut stdout, &results)?;
            stdout.flush()?;
            Ok(())
        }
        DriverMode::BatchCapture(_) => {
            let mut stderr = std::io::stderr();
            let results = run_batch_capture_on_handle(
                &browser.handle,
                &origin_url,
                &spec.criteria,
                &mut stderr,
            )
            .await?;
            let mut stdout = std::io::stdout().lock();
            serde_json::to_writer(&mut stdout, &results)?;
            stdout.flush()?;
            Ok(())
        }
    };

    browser.close().await;
    app.kill_and_reap();
    result
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Cursor;

    fn require_chromium_bin() -> String {
        let bin = std::env::var("ORDER_UP_CHROMIUM_BIN").expect(
            "ORDER_UP_CHROMIUM_BIN must be set to run Chromium-backed browser_driver tests",
        );
        assert!(
            PathBuf::from(&bin).is_file(),
            "ORDER_UP_CHROMIUM_BIN does not point to an executable file: {bin}"
        );
        bin
    }

    #[test]
    fn parses_all_browser_step_variants_and_rejects_malformed() {
        let steps: Vec<BrowserStep> = serde_json::from_value(json!([
            { "open": "/" },
            { "fill": "#name", "value": "OrderUp" },
            { "click": "button" },
            { "expect_visible": "#name" },
            { "expect_text": "#result", "value": "Saved OrderUp" }
        ]))
        .unwrap();
        assert_eq!(
            steps,
            vec![
                BrowserStep::Open(OpenStep { path: "/".into() }),
                BrowserStep::Fill(FillStep {
                    selector: "#name".into(),
                    value: "OrderUp".into(),
                }),
                BrowserStep::Click(ClickStep {
                    selector: "button".into(),
                }),
                BrowserStep::ExpectVisible(ExpectVisibleStep {
                    selector: "#name".into(),
                }),
                BrowserStep::ExpectText(ExpectTextStep {
                    selector: "#result".into(),
                    value: "Saved OrderUp".into(),
                }),
            ]
        );
        assert!(serde_json::from_value::<BrowserStep>(json!({ "unknown": "x" })).is_err());
        assert!(serde_json::from_value::<BrowserStep>(json!({ "fill": "#x" })).is_err());
        assert!(
            serde_json::from_value::<BrowserStep>(json!({ "open": "/", "click": "a" })).is_err()
        );
    }

    #[test]
    fn js_string_literal_escapes_quotes_and_line_separators() {
        let lit = js_string_literal("a\"b\\c\n\u{2028}\u{2029}</script>");
        assert_eq!(lit, "\"a\\\"b\\\\c\\n\\u2028\\u2029</script>\"");
    }

    #[test]
    fn same_origin_and_service_worker_header_checks() {
        let allowed = Url::parse("http://127.0.0.1:9301/ready").unwrap().origin();
        assert!(is_same_origin("http://127.0.0.1:9301/", &allowed));
        assert!(is_same_origin("http://127.0.0.1:9301/save?x=1", &allowed));
        assert!(!is_same_origin("http://127.0.0.1:9412/", &allowed));
        assert!(!is_same_origin("http://localhost:9301/", &allowed));
        assert!(!is_same_origin("https://127.0.0.1:9301/", &allowed));
        assert!(!is_same_origin("https://example.com/", &allowed));
        assert!(!is_same_origin("not a url", &allowed));

        assert!(is_service_worker_fetch(Some(&json!({
            "Service-Worker": "script"
        }))));
        assert!(is_service_worker_fetch(Some(&json!({
            "sec-fetch-dest": "serviceworker"
        }))));
        assert!(!is_service_worker_fetch(Some(&json!({
            "sec-fetch-dest": "script"
        }))));
    }

    #[test]
    fn review_command_and_outcome_wire_formats_match_contract() {
        let check: ReviewCommand =
            serde_json::from_str(r#"{"op":"check","criterion":"page"}"#).unwrap();
        assert!(matches!(check, ReviewCommand::Check(c) if c.criterion == "page"));

        let try_cmd: ReviewCommand =
            serde_json::from_str(r##"{"op":"try","steps":[{"open":"/"}],"inspect":"#result"}"##)
                .unwrap();
        assert!(matches!(
            try_cmd,
            ReviewCommand::Try(t) if t.steps.len() == 1 && t.inspect.as_deref() == Some("#result")
        ));

        assert_eq!(
            CriterionOutcome::Passed.to_review_json(),
            json!({"step": 0})
        );
        assert_eq!(
            CriterionOutcome::FailedAt(4).to_review_json(),
            json!({"step": 4})
        );
        assert_eq!(
            CriterionOutcome::Inspected {
                text: "Waiting".into()
            }
            .to_review_json(),
            json!({"step": 0, "text": "Waiting"})
        );
        assert_eq!(
            CriterionOutcome::InspectFailed {
                step: 2,
                error: "The requested element could not be inspected".into()
            }
            .to_review_json(),
            json!({"step": 2, "error": "The requested element could not be inspected"})
        );
    }

    #[test]
    fn driver_mode_parses_batch_and_review_args() {
        assert!(matches!(
            DriverMode::parse_args(std::iter::empty()).unwrap(),
            DriverMode::Batch(_)
        ));
        let review =
            DriverMode::parse_args(["review".to_owned(), "{}".to_owned()].into_iter()).unwrap();
        assert!(matches!(review, DriverMode::Review(r) if r.app_json == "{}"));
        assert!(DriverMode::parse_args(["review".to_owned()].into_iter()).is_err());
        assert!(DriverMode::parse_args(["bogus".to_owned()].into_iter()).is_err());
    }

    #[test]
    fn bounded_nul_frame_and_review_line_readers_enforce_caps() {
        let mut cursor = Cursor::new(b"abc\0defg\0".as_slice());
        let mut out = Vec::new();
        assert!(read_bounded_nul_frame(&mut cursor, 4, &mut out).unwrap());
        assert_eq!(out, b"abc");
        assert!(read_bounded_nul_frame(&mut cursor, 4, &mut out).unwrap());
        assert_eq!(out, b"defg");
        assert!(!read_bounded_nul_frame(&mut cursor, 4, &mut out).unwrap());

        let mut oversized = Cursor::new(b"12345\0".as_slice());
        let err = read_bounded_nul_frame(&mut oversized, 4, &mut out).unwrap_err();
        assert!(err.to_string().contains("exceeded"));

        let mut lines = Cursor::new(b"hello\r\nworld\n".as_slice());
        assert_eq!(
            read_bounded_line(&mut lines, 8).unwrap().as_deref(),
            Some("hello")
        );
        assert_eq!(
            read_bounded_line(&mut lines, 8).unwrap().as_deref(),
            Some("world")
        );
        assert_eq!(read_bounded_line(&mut lines, 8).unwrap(), None);

        let mut long_line = Cursor::new(b"123456789\n".as_slice());
        assert!(read_bounded_line(&mut long_line, 8).is_err());
    }

    #[test]
    fn pending_guard_removes_cancelled_request_on_drop() {
        let state = Arc::new(Mutex::new(CdpState {
            allowed_origin: Url::parse("http://127.0.0.1:9301").unwrap().origin(),
            pending: HashMap::new(),
            session_events: HashMap::new(),
            session_overflowed: HashSet::new(),
            transport_fault: None,
            phone_policy: None,
        }));
        let (tx, _rx) = oneshot::channel();
        state.lock().unwrap().pending.insert(42, tx);
        {
            let _guard = PendingGuard::new(Arc::clone(&state), 42);
            assert!(state.lock().unwrap().pending.contains_key(&42));
        }
        assert!(!state.lock().unwrap().pending.contains_key(&42));
    }

    #[test]
    fn reader_filters_noise_and_marks_overflow_without_stalling_interception() {
        let (read_fd, write_fd) = create_cloexec_pipe().unwrap();
        // SAFETY: test owns both pipe ends.
        let mut writer = unsafe { File::from_raw_fd(write_fd.into_raw_fd()) };
        let reader_file = unsafe { File::from_raw_fd(read_fd.into_raw_fd()) };

        let origin = Url::parse("http://127.0.0.1:9301").unwrap().origin();
        let state = Arc::new(Mutex::new(CdpState {
            allowed_origin: origin,
            pending: HashMap::new(),
            session_events: HashMap::new(),
            session_overflowed: HashSet::new(),
            transport_fault: None,
            phone_policy: None,
        }));
        let (ev_tx, _ev_rx) = mpsc::channel(2);
        {
            let mut g = state.lock().unwrap();
            g.session_events.insert("s1".to_owned(), ev_tx);
        }

        let (prio_tx, mut prio_rx) = mpsc::channel(16);
        let next_id = Arc::new(AtomicU64::new(1));
        let st = Arc::clone(&state);
        let reader_handle = std::thread::spawn(move || {
            cdp_reader_loop(reader_file, st, prio_tx, next_id);
        });

        // 1. Flood ignored events: must NOT fill the 2-slot session queue.
        for _ in 0..10 {
            let msg = json!({"method": "Network.dataReceived", "sessionId": "s1", "params": {}});
            writer
                .write_all(serde_json::to_string(&msg).unwrap().as_bytes())
                .unwrap();
            writer.write_all(b"\0").unwrap();
        }
        // 2. Overflow the 2-slot session queue with 3 consumed events.
        for _ in 0..3 {
            let msg =
                json!({"method": "Page.domContentEventFired", "sessionId": "s1", "params": {}});
            writer
                .write_all(serde_json::to_string(&msg).unwrap().as_bytes())
                .unwrap();
            writer.write_all(b"\0").unwrap();
        }
        // 3. Follow immediately with Fetch.requestPaused: interception must STILL respond.
        let fetch_msg = json!({
            "method": "Fetch.requestPaused",
            "sessionId": "s1",
            "params": {
                "requestId": "req-1",
                "request": { "url": "http://127.0.0.1:9412/secret", "headers": {} }
            }
        });
        writer
            .write_all(serde_json::to_string(&fetch_msg).unwrap().as_bytes())
            .unwrap();
        writer.write_all(b"\0").unwrap();
        drop(writer);
        reader_handle.join().unwrap();

        assert!(state.lock().unwrap().session_overflowed.contains("s1"));
        let reply = prio_rx
            .try_recv()
            .expect("Fetch.failRequest reply must be queued");
        let reply_str = String::from_utf8_lossy(&reply.payload);
        assert!(reply_str.contains("Fetch.failRequest"), "{reply_str}");
        assert!(reply_str.contains("BlockedByClient"), "{reply_str}");
    }

    /// Helper creating a real OS-pipe-backed `CdpHandle` paired with mock browser pipe ends so
    /// writer/reader/page lifecycles can be tested deterministically without launching Chromium.
    struct MockPipeCdp {
        handle: CdpHandle,
        browser_read: File,
        browser_write: File,
        reader_thread: Option<std::thread::JoinHandle<()>>,
        writer_thread: Option<std::thread::JoinHandle<()>>,
    }

    impl MockPipeCdp {
        fn new(origin: Origin) -> Self {
            let (to_browser_r, to_browser_w) = create_cloexec_pipe().unwrap();
            let (from_browser_r, from_browser_w) = create_cloexec_pipe().unwrap();
            set_nonblocking(&to_browser_w).unwrap();
            // SAFETY: test owns all four pipe endpoints.
            let writer_file = unsafe { File::from_raw_fd(to_browser_w.into_raw_fd()) };
            let reader_file = unsafe { File::from_raw_fd(from_browser_r.into_raw_fd()) };
            let browser_read = unsafe { File::from_raw_fd(to_browser_r.into_raw_fd()) };
            let browser_write = unsafe { File::from_raw_fd(from_browser_w.into_raw_fd()) };

            let next_id = Arc::new(AtomicU64::new(1));
            let state = Arc::new(Mutex::new(CdpState {
                allowed_origin: origin,
                pending: HashMap::new(),
                session_events: HashMap::new(),
                session_overflowed: HashSet::new(),
                transport_fault: None,
                phone_policy: None,
            }));
            let (normal_tx, normal_rx) = mpsc::channel(MAX_OUTBOUND_FRAMES);
            let (priority_tx, priority_rx) = mpsc::channel(MAX_PRIORITY_FRAMES);

            let ws = Arc::clone(&state);
            let writer_thread = std::thread::spawn(move || {
                cdp_writer_loop(writer_file, priority_rx, normal_rx, ws);
            });
            let rs = Arc::clone(&state);
            let rn = Arc::clone(&next_id);
            let reader_thread = std::thread::spawn(move || {
                cdp_reader_loop(reader_file, rs, priority_tx, rn);
            });

            Self {
                handle: CdpHandle {
                    next_id,
                    state,
                    normal_tx,
                },
                browser_read,
                browser_write,
                reader_thread: Some(reader_thread),
                writer_thread: Some(writer_thread),
            }
        }
    }

    /// Drains a non-blocking pipe read end to EOF after its writer thread has exited.
    /// Tolerates transient `WouldBlock` caused by a concurrent test thread mid-`fork()` before
    /// `exec()` briefly holding a duplicate of the `O_CLOEXEC` write fd, while bounding the wait
    /// so a real leaked write fd still fails loudly instead of hanging.
    fn read_closed_nonblocking_pipe_to_end(file: &mut File) -> Vec<u8> {
        let deadline = Instant::now() + Duration::from_secs(2);
        let mut out = Vec::new();
        let mut buf = [0u8; 4096];
        loop {
            match file.read(&mut buf) {
                Ok(0) => return out,
                Ok(n) => out.extend_from_slice(&buf[..n]),
                Err(err) if err.kind() == std::io::ErrorKind::Interrupted => continue,
                Err(err) if err.kind() == std::io::ErrorKind::WouldBlock => {
                    let remaining = deadline.saturating_duration_since(Instant::now());
                    assert!(
                        !remaining.is_zero(),
                        "timed out waiting for closed pipe EOF (leaked write fd?)"
                    );
                    let mut pfd = libc::pollfd {
                        fd: file.as_raw_fd(),
                        events: libc::POLLIN,
                        revents: 0,
                    };
                    let timeout_ms = remaining.as_millis().clamp(1, i32::MAX as u128) as i32;
                    // SAFETY: `pfd` points to a single valid pollfd for an owned pipe fd.
                    let rc = unsafe { libc::poll(&mut pfd, 1, timeout_ms) };
                    if rc < 0 {
                        let os_err = std::io::Error::last_os_error();
                        if os_err.kind() == std::io::ErrorKind::Interrupted {
                            continue;
                        }
                        panic!("poll on closed pipe failed: {os_err}");
                    }
                }
                Err(err) => panic!("read on closed pipe failed: {err}"),
            }
        }
    }

    #[tokio::test]
    async fn writer_rejects_expired_and_cancelled_frames_with_zero_bytes_written() {
        // 1. Direct write_all_nonblocking_until on an immediately writable pipe with an expired
        // deadline must return ExpiredBeforeWrite and write ZERO bytes.
        let (read_fd, write_fd) = create_cloexec_pipe().unwrap();
        set_nonblocking(&read_fd).unwrap();
        set_nonblocking(&write_fd).unwrap();
        // SAFETY: test owns both pipe ends.
        let mut reader = unsafe { File::from_raw_fd(read_fd.into_raw_fd()) };
        let mut writer = unsafe { File::from_raw_fd(write_fd.into_raw_fd()) };

        let expired = Instant::now() - Duration::from_secs(1);
        assert_eq!(
            write_all_nonblocking_until(&mut writer, b"{\"id\":1}\0", expired),
            Err(FrameWriteError::ExpiredBeforeWrite)
        );
        let mut peek = [0u8; 64];
        assert_eq!(
            reader.read(&mut peek).unwrap_err().kind(),
            std::io::ErrorKind::WouldBlock,
            "expired frame must write zero bytes to writable pipe"
        );

        // 2. Through cdp_writer_loop: expired normal frame & cancelled normal frame both write
        // zero bytes without poisoning the transport; a following valid frame writes cleanly.
        let origin = Url::parse("http://127.0.0.1:9301").unwrap().origin();
        let state = Arc::new(Mutex::new(CdpState {
            allowed_origin: origin.clone(),
            pending: HashMap::new(),
            session_events: HashMap::new(),
            session_overflowed: HashSet::new(),
            transport_fault: None,
            phone_policy: None,
        }));
        let (normal_tx, normal_rx) = mpsc::channel(16);
        let (priority_tx, priority_rx) = mpsc::channel(16);
        let ws = Arc::clone(&state);
        let writer_thread = std::thread::spawn(move || {
            cdp_writer_loop(writer, priority_rx, normal_rx, ws);
        });

        let (ack_tx1, ack_rx1) = oneshot::channel();
        normal_tx
            .send(OutboundFrame {
                payload: b"{\"id\":1,\"method\":\"Expired\"}\0".to_vec(),
                deadline: Instant::now() - Duration::from_secs(1),
                priority: false,
                ack: Some(ack_tx1),
            })
            .await
            .unwrap();
        assert!(ack_rx1.await.unwrap().is_err());
        assert!(state.lock().unwrap().transport_fault.is_none());

        // Cancelled normal frame (caller dropped ack receiver before write).
        let (ack_tx2, ack_rx2) = oneshot::channel();
        drop(ack_rx2);
        normal_tx
            .send(OutboundFrame {
                payload: b"{\"id\":2,\"method\":\"Cancelled\"}\0".to_vec(),
                deadline: Instant::now() + Duration::from_secs(5),
                priority: false,
                ack: Some(ack_tx2),
            })
            .await
            .unwrap();

        // Valid frame must be the ONLY bytes written to the pipe.
        let valid_payload = b"{\"id\":3,\"method\":\"Valid\"}\0".to_vec();
        let (ack_tx3, ack_rx3) = oneshot::channel();
        normal_tx
            .send(OutboundFrame {
                payload: valid_payload.clone(),
                deadline: Instant::now() + Duration::from_secs(5),
                priority: false,
                ack: Some(ack_tx3),
            })
            .await
            .unwrap();
        ack_rx3.await.unwrap().unwrap();
        drop(normal_tx);
        drop(priority_tx);
        writer_thread.join().unwrap();

        let received = read_closed_nonblocking_pipe_to_end(&mut reader);
        assert_eq!(received, valid_payload);

        // 3. Expired PRIORITY frame (e.g. Fetch interception) writes zero bytes AND fails
        // transport terminally so interception can never silently drop.
        let (p_read_fd, p_write_fd) = create_cloexec_pipe().unwrap();
        set_nonblocking(&p_read_fd).unwrap();
        set_nonblocking(&p_write_fd).unwrap();
        // SAFETY: test owns both pipe ends.
        let mut p_reader = unsafe { File::from_raw_fd(p_read_fd.into_raw_fd()) };
        let p_writer = unsafe { File::from_raw_fd(p_write_fd.into_raw_fd()) };
        let p_state = Arc::new(Mutex::new(CdpState {
            allowed_origin: origin,
            pending: HashMap::new(),
            session_events: HashMap::new(),
            session_overflowed: HashSet::new(),
            transport_fault: None,
            phone_policy: None,
        }));
        let (_pn_tx, pn_rx) = mpsc::channel(4);
        let (pp_tx, pp_rx) = mpsc::channel(4);
        let pws = Arc::clone(&p_state);
        let p_writer_thread = std::thread::spawn(move || {
            cdp_writer_loop(p_writer, pp_rx, pn_rx, pws);
        });
        pp_tx
            .send(OutboundFrame {
                payload: b"{\"id\":4,\"method\":\"Fetch.failRequest\"}\0".to_vec(),
                deadline: Instant::now() - Duration::from_secs(1),
                priority: true,
                ack: None,
            })
            .await
            .unwrap();
        p_writer_thread.join().unwrap();
        assert!(
            p_state.lock().unwrap().transport_fault.is_some(),
            "expired priority interception frame must fail transport terminally"
        );
        let p_received = read_closed_nonblocking_pipe_to_end(&mut p_reader);
        assert!(p_received.is_empty());
    }

    #[tokio::test]
    async fn writer_partial_frame_timeout_marks_terminal_before_ack_and_blocks_subsequent_commands()
    {
        let (read_fd, write_fd) = create_cloexec_pipe().unwrap();
        set_nonblocking(&read_fd).unwrap();
        set_nonblocking(&write_fd).unwrap();
        // Query the exact Linux pipe capacity so frame 1 is guaranteed to write a partial prefix
        // and block on the remainder.
        // SAFETY: `write_fd` is a valid pipe file descriptor.
        let pipe_cap = unsafe { libc::fcntl(write_fd.as_raw_fd(), libc::F_GETPIPE_SZ) };
        let pipe_cap = usize::try_from(pipe_cap).unwrap_or(65_536).max(4096);
        // SAFETY: test owns both pipe ends.
        let mut reader = unsafe { File::from_raw_fd(read_fd.into_raw_fd()) };
        let writer = unsafe { File::from_raw_fd(write_fd.into_raw_fd()) };

        let origin = Url::parse("http://127.0.0.1:9301").unwrap().origin();
        let state = Arc::new(Mutex::new(CdpState {
            allowed_origin: origin,
            pending: HashMap::new(),
            session_events: HashMap::new(),
            session_overflowed: HashSet::new(),
            transport_fault: None,
            phone_policy: None,
        }));
        let (normal_tx, normal_rx) = mpsc::channel(16);
        let (_priority_tx, priority_rx) = mpsc::channel(16);
        let ws = Arc::clone(&state);
        let writer_thread = std::thread::spawn(move || {
            cdp_writer_loop(writer, priority_rx, normal_rx, ws);
        });
        let handle = CdpHandle {
            next_id: Arc::new(AtomicU64::new(10)),
            state: Arc::clone(&state),
            normal_tx: normal_tx.clone(),
        };

        // Synchronize with a barrier frame so the writer thread's runtime is already awake and
        // polling before we send the oversize frame (eliminates thread-startup scheduling race).
        let barrier = b"{\"id\":0,\"method\":\"Warmup\"}\0".to_vec();
        let (ack_tx0, ack_rx0) = oneshot::channel();
        normal_tx
            .send(OutboundFrame {
                payload: barrier.clone(),
                deadline: Instant::now() + Duration::from_secs(5),
                priority: false,
                ack: Some(ack_tx0),
            })
            .await
            .unwrap();
        ack_rx0.await.unwrap().unwrap();
        let mut warmup_buf = vec![0u8; barrier.len()];
        reader.read_exact(&mut warmup_buf).unwrap();
        assert_eq!(warmup_buf, barrier);

        // Give the already-awake writer plenty of headroom (300ms) to write the first `pipe_cap`
        // bytes immediately and then block in poll(POLLOUT) until the deadline expires.
        let mut oversize_frame = vec![b'A'; pipe_cap + 16_384];
        oversize_frame.push(0);
        let (ack_tx1, ack_rx1) = oneshot::channel();
        normal_tx
            .send(OutboundFrame {
                payload: oversize_frame.clone(),
                deadline: Instant::now() + Duration::from_millis(300),
                priority: false,
                ack: Some(ack_tx1),
            })
            .await
            .unwrap();

        // Wait via poll(POLLIN) until the kernel pipe actually holds partial bytes from frame 1,
        // proving offset > 0 occurred before the deadline.
        let mut pfd = libc::pollfd {
            fd: reader.as_raw_fd(),
            events: libc::POLLIN,
            revents: 0,
        };
        // SAFETY: `pfd` points to a valid single `pollfd` struct.
        let rc = unsafe { libc::poll(&mut pfd, 1, 5_000) };
        assert!(
            rc > 0 && (pfd.revents & libc::POLLIN) != 0,
            "expected partial write bytes in pipe before timeout (rc={rc}, revents={})",
            pfd.revents
        );

        // Queue a second normal command immediately behind the partially written frame.
        let trailing_marker = b"{\"id\":2,\"method\":\"TrailingAfterPartial\"}\0".to_vec();
        let (ack_tx2, ack_rx2) = oneshot::channel();
        normal_tx
            .send(OutboundFrame {
                payload: trailing_marker,
                deadline: Instant::now() + Duration::from_secs(5),
                priority: false,
                ack: Some(ack_tx2),
            })
            .await
            .unwrap();

        // 1. Frame 1 ack fails with partial-frame error AND transport_fault is ALREADY set before
        // ack is delivered.
        let ack1 = ack_rx1.await.expect("writer must deliver ack1");
        let ack1_err = ack1.expect_err("partial frame write must fail");
        assert!(
            ack1_err.to_string().contains("partial frame"),
            "expected partial-frame timeout (not expired-before-write), got: {ack1_err}"
        );
        let fault_at_ack = state.lock().unwrap().transport_fault.clone();
        assert!(
            fault_at_ack
                .as_deref()
                .is_some_and(|m| m.contains("partial frame")),
            "transport_fault must be marked terminal BEFORE acknowledging partial write: {fault_at_ack:?}"
        );

        // 2. Queued frame 2 is never acknowledged Ok, and writer terminates.
        assert!(
            !matches!(ack_rx2.await, Ok(Ok(()))),
            "queued frame after partial write must not succeed"
        );
        writer_thread.join().unwrap();

        // 3. Even after draining the pipe to restore writability, zero bytes of frame 2 were
        // written and subsequent CdpHandle calls fail immediately as transport faults.
        let drained = read_closed_nonblocking_pipe_to_end(&mut reader);
        assert!(
            !drained.is_empty() && drained.len() < oversize_frame.len(),
            "expected partial prefix written (got {} of {})",
            drained.len(),
            oversize_frame.len()
        );
        assert!(
            !String::from_utf8_lossy(&drained).contains("TrailingAfterPartial"),
            "subsequent queued frame must never be written after partial frame desync"
        );

        let err = handle
            .call_until(
                None,
                "Browser.getVersion",
                json!({}),
                tokio::time::Instant::now() + Duration::from_secs(2),
            )
            .await
            .unwrap_err();
        assert!(
            err.to_string().contains("CDP transport failed"),
            "subsequent command must fail with transport fault, got: {err}"
        );
    }

    async fn run_expect_text_mock_scenario(
        ctx_id: &'static str,
        sess_id: &'static str,
        trigger_overflow_on_final_eval: bool,
    ) -> (
        Result<CriterionOutcome>,
        Vec<u8>,
        Vec<String>,
        bool,
        Duration,
    ) {
        let origin_url = Url::parse("http://127.0.0.1:9301").unwrap();
        let mut mock = MockPipeCdp::new(origin_url.origin());
        let disposed_contexts = Arc::new(Mutex::new(Vec::<String>::new()));
        let disposed_ref = Arc::clone(&disposed_contexts);
        let browser_read = mock.browser_read;
        let mut browser_write = mock.browser_write;

        let server = std::thread::spawn(move || {
            let mut reader = BufReader::new(browser_read);
            let mut buf = Vec::new();
            let send_json = |w: &mut File, val: Value| {
                let bytes = serde_json::to_vec(&val).unwrap();
                w.write_all(&bytes).unwrap();
                w.write_all(b"\0").unwrap();
                w.flush().unwrap();
            };
            while read_bounded_nul_frame(&mut reader, MAX_CDP_FRAME_BYTES, &mut buf).unwrap() {
                let req: Value = serde_json::from_slice(&buf).unwrap();
                let id = req["id"].as_u64().unwrap();
                let method = req["method"].as_str().unwrap();
                match method {
                    "Target.createBrowserContext" => {
                        send_json(
                            &mut browser_write,
                            json!({ "id": id, "result": { "browserContextId": ctx_id } }),
                        );
                    }
                    "Target.createTarget" => {
                        send_json(
                            &mut browser_write,
                            json!({ "id": id, "result": { "targetId": "tgt-1" } }),
                        );
                    }
                    "Target.attachToTarget" => {
                        send_json(
                            &mut browser_write,
                            json!({ "id": id, "result": { "sessionId": sess_id } }),
                        );
                    }
                    "Page.enable" | "Network.enable" | "Runtime.enable" => {
                        send_json(&mut browser_write, json!({ "id": id, "result": {} }));
                    }
                    "Runtime.evaluate" => {
                        let expr = req["params"]["expression"].as_str().unwrap_or("");
                        if expr.contains("__ouPreflightNativeSelectors") {
                            send_json(
                                &mut browser_write,
                                json!({ "id": id, "result": { "result": { "value": { "ok": true } } } }),
                            );
                        } else if expr.contains("return (els[0].innerText ?? '').trim();") {
                            // Final ExpectText evaluation returns exact string `"ready"`.
                            if trigger_overflow_on_final_eval {
                                for i in 0..(MAX_SESSION_EVENTS + 5) {
                                    send_json(
                                        &mut browser_write,
                                        json!({
                                            "method": "Network.requestWillBeSent",
                                            "sessionId": sess_id,
                                            "params": { "requestId": format!("r-{i}") }
                                        }),
                                    );
                                }
                            }
                            send_json(
                                &mut browser_write,
                                json!({ "id": id, "result": { "result": { "value": "ready" } } }),
                            );
                        } else if expr.contains("return els.length === 1 && __ouVisible(els[0]);") {
                            // Preceding wait_visible_until returns boolean `true`.
                            send_json(
                                &mut browser_write,
                                json!({ "id": id, "result": { "result": { "value": true } } }),
                            );
                        } else {
                            panic!("unexpected Runtime.evaluate expression in overflow mock");
                        }
                    }
                    "Target.disposeBrowserContext" => {
                        let cid = req["params"]["browserContextId"]
                            .as_str()
                            .unwrap()
                            .to_owned();
                        disposed_ref.lock().unwrap().push(cid);
                        send_json(&mut browser_write, json!({ "id": id, "result": {} }));
                        break;
                    }
                    other => panic!("unexpected CDP method in overflow mock: {other}"),
                }
            }
        });

        let started = Instant::now();
        let mut stderr = Vec::new();
        let res = run_criterion_on_handle(
            &mock.handle,
            &origin_url,
            &[BrowserStep::ExpectText(ExpectTextStep {
                selector: "#status".into(),
                value: "ready".into(),
            })],
            None,
            &mut stderr,
        )
        .await;
        let elapsed = started.elapsed();

        let overflow_empty = mock
            .handle
            .state
            .lock()
            .unwrap()
            .session_overflowed
            .is_empty();
        let disposed = disposed_contexts.lock().unwrap().clone();

        server.join().unwrap();
        drop(mock.handle);
        if let Some(t) = mock.writer_thread.take() {
            let _ = t.join();
        }
        if let Some(t) = mock.reader_thread.take() {
            let _ = t.join();
        }

        (res, stderr, disposed, overflow_empty, elapsed)
    }

    #[tokio::test]
    async fn session_overflow_followed_by_successful_steps_returns_infra_and_disposes_context() {
        // 1. Control case (no overflow): exact same ExpectText("ready") step passes immediately
        // with typed `true` (visibility) -> `"ready"` (innerText), zero timeout, context disposed once.
        let (clean_res, clean_stderr, clean_disposed, clean_empty, clean_elapsed) =
            run_expect_text_mock_scenario("ctx-clean-1", "sess-clean-1", false).await;
        assert_eq!(clean_res.unwrap(), CriterionOutcome::Passed);
        assert!(clean_stderr.is_empty());
        assert_eq!(clean_disposed, vec!["ctx-clean-1".to_owned()]);
        assert!(clean_empty);
        assert!(
            clean_elapsed < Duration::from_secs(2),
            "control ExpectText must pass immediately without polling timeout (took {clean_elapsed:?})"
        );

        // 2. Overflow case: identical passing ExpectText("ready") step where overflow occurs during
        // the final text eval MUST still return TransportFailed (no criterion timeout/stderr),
        // dispose the context exactly once, and leave no orphan marker.
        let (ovf_res, ovf_stderr, ovf_disposed, ovf_empty, ovf_elapsed) =
            run_expect_text_mock_scenario("ctx-overflow-1", "sess-overflow-1", true).await;
        let err = ovf_res
            .expect_err("session overflow followed by successful steps MUST return infra error");
        let driver_err = err
            .downcast_ref::<DriverError>()
            .expect("overflow must return typed DriverError");
        assert_eq!(driver_err.category, DriverErrorCategory::TransportFailed);
        assert!(
            ovf_stderr.is_empty(),
            "step succeeded without criterion failure/timeout; unexpected stderr: {}",
            String::from_utf8_lossy(&ovf_stderr)
        );
        assert!(
            ovf_elapsed < Duration::from_secs(2),
            "overflow case must not hit 5s criterion timeout (took {ovf_elapsed:?})"
        );
        assert_eq!(
            ovf_disposed,
            vec!["ctx-overflow-1".to_owned()],
            "browser context must be disposed exactly once even after session overflow"
        );
        assert!(
            ovf_empty,
            "session_overflowed must be atomically collected and cleared on unregister"
        );
    }

    #[tokio::test]
    async fn reader_overflow_and_unregister_race_leaves_no_orphan_and_disposes_once() {
        let origin = Url::parse("http://127.0.0.1:9301").unwrap().origin();

        // 1. Late Full-bound events arriving AFTER unregister must never insert an orphan marker.
        {
            let (read_fd, write_fd) = create_cloexec_pipe().unwrap();
            // SAFETY: test owns both pipe ends.
            let mut writer = unsafe { File::from_raw_fd(write_fd.into_raw_fd()) };
            let reader_file = unsafe { File::from_raw_fd(read_fd.into_raw_fd()) };

            let state = Arc::new(Mutex::new(CdpState {
                allowed_origin: origin.clone(),
                pending: HashMap::new(),
                session_events: HashMap::new(),
                session_overflowed: HashSet::new(),
                transport_fault: None,
                phone_policy: None,
            }));
            let (normal_tx, _normal_rx) = mpsc::channel(4);
            let handle = CdpHandle {
                next_id: Arc::new(AtomicU64::new(1)),
                state: Arc::clone(&state),
                normal_tx,
            };
            let _ev_rx = handle.register_session("sess-late");
            // Unregister BEFORE events hit the reader.
            assert!(handle
                .unregister_session_and_take_fault("sess-late")
                .is_none());

            let (prio_tx, _prio_rx) = mpsc::channel(4);
            let next_id = Arc::new(AtomicU64::new(1));
            let rs = Arc::clone(&state);
            let reader_thread = std::thread::spawn(move || {
                cdp_reader_loop(reader_file, rs, prio_tx, next_id);
            });
            for i in 0..(MAX_SESSION_EVENTS + 8) {
                let msg = json!({
                    "method": "Network.requestWillBeSent",
                    "sessionId": "sess-late",
                    "params": { "requestId": format!("late-{i}") }
                });
                writer
                    .write_all(serde_json::to_string(&msg).unwrap().as_bytes())
                    .unwrap();
                writer.write_all(b"\0").unwrap();
            }
            drop(writer);
            reader_thread.join().unwrap();
            assert!(
                state.lock().unwrap().session_overflowed.is_empty(),
                "late events after unregister must never leave an orphan session_overflowed marker"
            );
        }

        // 2. Concurrent overflow flood vs unregister across 24 iterations: under the single short
        // mutex critical section, no iteration can ever leave an orphan session_overflowed entry.
        for iter in 0..24 {
            let sid = format!("sess-race-{iter}");
            let (read_fd, write_fd) = create_cloexec_pipe().unwrap();
            // SAFETY: test owns both pipe ends.
            let mut writer = unsafe { File::from_raw_fd(write_fd.into_raw_fd()) };
            let reader_file = unsafe { File::from_raw_fd(read_fd.into_raw_fd()) };

            let state = Arc::new(Mutex::new(CdpState {
                allowed_origin: origin.clone(),
                pending: HashMap::new(),
                session_events: HashMap::new(),
                session_overflowed: HashSet::new(),
                transport_fault: None,
                phone_policy: None,
            }));
            // Use a tiny 1-slot queue so Full happens immediately on the 2nd event.
            let (ev_tx, _ev_rx) = mpsc::channel(1);
            state
                .lock()
                .unwrap()
                .session_events
                .insert(sid.clone(), ev_tx);

            let (normal_tx, _normal_rx) = mpsc::channel(4);
            let handle = CdpHandle {
                next_id: Arc::new(AtomicU64::new(1)),
                state: Arc::clone(&state),
                normal_tx,
            };
            let (prio_tx, _prio_rx) = mpsc::channel(4);
            let next_id = Arc::new(AtomicU64::new(1));
            let rs = Arc::clone(&state);
            let reader_thread = std::thread::spawn(move || {
                cdp_reader_loop(reader_file, rs, prio_tx, next_id);
            });

            let sid_writer = sid.clone();
            let flood_thread = std::thread::spawn(move || {
                for i in 0..64 {
                    let msg = json!({
                        "method": "Page.domContentEventFired",
                        "sessionId": sid_writer,
                        "params": { "seq": i }
                    });
                    let _ = writer.write_all(serde_json::to_string(&msg).unwrap().as_bytes());
                    let _ = writer.write_all(b"\0");
                }
            });

            // Race unregister against the active reader flood.
            std::thread::yield_now();
            let _fault = handle.unregister_session_and_take_fault(&sid);

            flood_thread.join().unwrap();
            reader_thread.join().unwrap();
            assert!(
                !state.lock().unwrap().session_overflowed.contains(&sid),
                "iteration {iter}: concurrent Full + unregister left orphan marker for {sid}"
            );
        }
    }

    async fn run_hover_overlay_step_in_fresh_fixture(step: BrowserStep) -> Vec<String> {
        let origin_url = Url::parse("http://127.0.0.1:9301").unwrap();
        let mut mock = MockPipeCdp::new(origin_url.origin());
        let recorded_events = Arc::new(Mutex::new(Vec::<String>::new()));
        let events_ref = Arc::clone(&recorded_events);
        let browser_read = mock.browser_read;
        let mut browser_write = mock.browser_write;

        let server = std::thread::spawn(move || {
            let mut reader = BufReader::new(browser_read);
            let mut buf = Vec::new();
            let mut hover_revealed = false;
            let send_json = |w: &mut File, val: Value| {
                let bytes = serde_json::to_vec(&val).unwrap();
                w.write_all(&bytes).unwrap();
                w.write_all(b"\0").unwrap();
                w.flush().unwrap();
            };
            while read_bounded_nul_frame(&mut reader, MAX_CDP_FRAME_BYTES, &mut buf).unwrap() {
                let req: Value = serde_json::from_slice(&buf).unwrap();
                let id = req["id"].as_u64().unwrap();
                let method = req["method"].as_str().unwrap();
                match method {
                    "Target.createBrowserContext" => {
                        send_json(
                            &mut browser_write,
                            json!({ "id": id, "result": { "browserContextId": "ctx-hover" } }),
                        );
                    }
                    "Target.createTarget" => {
                        send_json(
                            &mut browser_write,
                            json!({ "id": id, "result": { "targetId": "tgt-hover" } }),
                        );
                    }
                    "Target.attachToTarget" => {
                        send_json(
                            &mut browser_write,
                            json!({ "id": id, "result": { "sessionId": "sess-hover" } }),
                        );
                    }
                    "Page.enable"
                    | "Network.enable"
                    | "Runtime.enable"
                    | "Runtime.releaseObject" => {
                        send_json(&mut browser_write, json!({ "id": id, "result": {} }));
                    }
                    "Runtime.evaluate" => {
                        send_json(
                            &mut browser_write,
                            json!({ "id": id, "result": { "result": { "objectId": "obj-target" } } }),
                        );
                    }
                    "Runtime.callFunctionOn" => {
                        let decl = req["params"]["functionDeclaration"].as_str().unwrap_or("");
                        if decl.contains("this.reason") {
                            if !hover_revealed {
                                events_ref.lock().unwrap().push("locate:ok".to_owned());
                                send_json(
                                    &mut browser_write,
                                    json!({
                                        "id": id,
                                        "result": { "result": { "value": { "ok": true, "reason": null, "x": 42.0, "y": 84.0 } } }
                                    }),
                                );
                            } else {
                                send_json(
                                    &mut browser_write,
                                    json!({
                                        "id": id,
                                        "result": { "result": { "value": { "ok": false, "reason": "obscured", "x": null, "y": null } } }
                                    }),
                                );
                            }
                        } else {
                            // Post-mouseMoved revalidation detects the hover-revealed overlay!
                            events_ref
                                .lock()
                                .unwrap()
                                .push("revalidate:obscured".to_owned());
                            send_json(
                                &mut browser_write,
                                json!({
                                    "id": id,
                                    "result": { "result": { "value": { "ok": false, "reason": "obscured" } } }
                                }),
                            );
                        }
                    }
                    "Input.dispatchMouseEvent" => {
                        let kind = req["params"]["type"].as_str().unwrap().to_owned();
                        if kind == "mouseMoved" {
                            hover_revealed = true;
                        }
                        events_ref.lock().unwrap().push(format!("mouse:{kind}"));
                        send_json(&mut browser_write, json!({ "id": id, "result": {} }));
                    }
                    "Input.dispatchKeyEvent" | "Input.insertText" => {
                        events_ref.lock().unwrap().push(method.to_owned());
                        send_json(&mut browser_write, json!({ "id": id, "result": {} }));
                    }
                    "Target.disposeBrowserContext" => {
                        send_json(&mut browser_write, json!({ "id": id, "result": {} }));
                        break;
                    }
                    other => panic!("unexpected CDP method in hover mock: {other}"),
                }
            }
        });

        let mut page = CdpPage::open_isolated(&mock.handle, &origin_url)
            .await
            .unwrap();
        let err = step
            .execute(
                &mut page,
                tokio::time::Instant::now() + Duration::from_millis(200),
            )
            .await
            .expect_err("step behind hover overlay must fail");
        assert!(
            matches!(
                err,
                StepError::Criterion(CriterionFailureCategory::ElementObscured)
            ),
            "expected ElementObscured, got {err:?}"
        );

        page.dispose().await.unwrap();
        server.join().unwrap();
        drop(mock.handle);
        if let Some(t) = mock.writer_thread.take() {
            let _ = t.join();
        }
        if let Some(t) = mock.reader_thread.take() {
            let _ = t.join();
        }

        let out = recorded_events.lock().unwrap().clone();
        out
    }

    #[tokio::test]
    async fn hover_overlay_after_mouse_moved_receives_no_press_or_fill_deterministic() {
        // Click and Fill each run in a completely independent fresh fixture starting with
        // hover_revealed = false, proving BOTH perform initial locate -> mouseMoved ->
        // post-move revalidation and emit ZERO press/release/key/insertText events.
        for (label, step) in [
            (
                "click",
                BrowserStep::Click(ClickStep {
                    selector: "#btn".into(),
                }),
            ),
            (
                "fill",
                BrowserStep::Fill(FillStep {
                    selector: "#inp".into(),
                    value: "never-typed".into(),
                }),
            ),
        ] {
            let events = run_hover_overlay_step_in_fresh_fixture(step).await;
            let move_pos = events
                .iter()
                .position(|ev| ev == "mouse:mouseMoved")
                .unwrap_or_else(|| panic!("{label}: expected mouseMoved in {events:?}"));
            let reval_pos = events
                .iter()
                .position(|ev| ev == "revalidate:obscured")
                .unwrap_or_else(|| {
                    panic!("{label}: expected post-move revalidation in {events:?}")
                });
            assert!(
                move_pos < reval_pos,
                "{label}: revalidation must run after mouseMoved: {events:?}"
            );
            assert!(
                !events.iter().any(|ev| ev == "mouse:mousePressed"
                    || ev == "mouse:mouseReleased"
                    || ev == "Input.dispatchKeyEvent"
                    || ev == "Input.insertText"),
                "{label}: hover overlay must NEVER receive press, release, key, or insertText: {events:?}"
            );
        }
    }

    #[derive(Clone, Copy)]
    enum LocateTimeoutScenario {
        PersistentObstructionThenLocateTimeout,
        RecoveredObstructionThenMoveTimeout,
        RecoveredObstructionThenRecheckTimeout,
        NoPriorEvidenceLocateTimeout,
        PersistentObstructionThenTransportInfra,
        FreshPostMoveObstructionThenLocateTimeout,
    }

    async fn run_locate_timeout_scenario(
        scenario: LocateTimeoutScenario,
    ) -> (StepError, Vec<String>) {
        let origin_url = Url::parse("http://127.0.0.1:9301").unwrap();
        let mut mock = MockPipeCdp::new(origin_url.origin());
        let recorded = Arc::new(Mutex::new(Vec::<String>::new()));
        let rec_ref = Arc::clone(&recorded);
        let browser_read = mock.browser_read;
        let mut browser_write = mock.browser_write;

        let server = std::thread::spawn(move || {
            let mut reader = BufReader::new(browser_read);
            let mut buf = Vec::new();
            let mut locate_calls = 0usize;
            let send_json = |w: &mut File, val: Value| {
                let bytes = serde_json::to_vec(&val).unwrap();
                w.write_all(&bytes).unwrap();
                w.write_all(b"\0").unwrap();
                w.flush().unwrap();
            };
            while read_bounded_nul_frame(&mut reader, MAX_CDP_FRAME_BYTES, &mut buf).unwrap() {
                let req: Value = serde_json::from_slice(&buf).unwrap();
                let id = req["id"].as_u64().unwrap();
                let method = req["method"].as_str().unwrap();
                match method {
                    "Target.createBrowserContext" => {
                        send_json(
                            &mut browser_write,
                            json!({ "id": id, "result": { "browserContextId": "ctx-cat" } }),
                        );
                    }
                    "Target.createTarget" => {
                        send_json(
                            &mut browser_write,
                            json!({ "id": id, "result": { "targetId": "tgt-cat" } }),
                        );
                    }
                    "Target.attachToTarget" => {
                        send_json(
                            &mut browser_write,
                            json!({ "id": id, "result": { "sessionId": "sess-cat" } }),
                        );
                    }
                    "Page.enable"
                    | "Network.enable"
                    | "Runtime.enable"
                    | "Runtime.releaseObject" => {
                        send_json(&mut browser_write, json!({ "id": id, "result": {} }));
                    }
                    "Runtime.evaluate" => {
                        locate_calls += 1;
                        rec_ref
                            .lock()
                            .unwrap()
                            .push(format!("locate:{locate_calls}"));
                        match (scenario, locate_calls) {
                            (LocateTimeoutScenario::NoPriorEvidenceLocateTimeout, 1)
                            | (LocateTimeoutScenario::PersistentObstructionThenLocateTimeout, 2)
                            | (
                                LocateTimeoutScenario::FreshPostMoveObstructionThenLocateTimeout,
                                2,
                            ) => {
                                // Withhold reply until the action deadline expires.
                                rec_ref
                                    .lock()
                                    .unwrap()
                                    .push(format!("withheld:locate:{locate_calls}"));
                            }
                            (LocateTimeoutScenario::PersistentObstructionThenTransportInfra, 2) => {
                                // Simulate browser crash / pipe EOF mid-locate.
                                rec_ref
                                    .lock()
                                    .unwrap()
                                    .push(format!("injected:eof:locate:{locate_calls}"));
                                break;
                            }
                            _ => {
                                send_json(
                                    &mut browser_write,
                                    json!({ "id": id, "result": { "result": { "objectId": format!("obj-{locate_calls}") } } }),
                                );
                            }
                        }
                    }
                    "Runtime.callFunctionOn" => {
                        let decl = req["params"]["functionDeclaration"].as_str().unwrap_or("");
                        if decl.contains("this.reason") {
                            let val = match (scenario, locate_calls) {
                                (
                                    LocateTimeoutScenario::PersistentObstructionThenLocateTimeout
                                    | LocateTimeoutScenario::RecoveredObstructionThenMoveTimeout
                                    | LocateTimeoutScenario::RecoveredObstructionThenRecheckTimeout
                                    | LocateTimeoutScenario::PersistentObstructionThenTransportInfra,
                                    1,
                                ) => {
                                    json!({ "ok": false, "reason": "obscured", "x": null, "y": null })
                                }
                                _ => json!({ "ok": true, "reason": null, "x": 42.0, "y": 84.0 }),
                            };
                            send_json(
                                &mut browser_write,
                                json!({ "id": id, "result": { "result": { "value": val } } }),
                            );
                        } else {
                            rec_ref.lock().unwrap().push("recheck".to_owned());
                            match scenario {
                                LocateTimeoutScenario::RecoveredObstructionThenRecheckTimeout => {
                                    // Withhold recheck reply until action deadline expires.
                                    rec_ref
                                        .lock()
                                        .unwrap()
                                        .push("withheld:recheck".to_owned());
                                }
                                LocateTimeoutScenario::FreshPostMoveObstructionThenLocateTimeout => {
                                    send_json(
                                        &mut browser_write,
                                        json!({
                                            "id": id,
                                            "result": { "result": { "value": { "ok": false, "reason": "obscured" } } }
                                        }),
                                    );
                                }
                                _ => {
                                    send_json(
                                        &mut browser_write,
                                        json!({
                                            "id": id,
                                            "result": { "result": { "value": { "ok": true } } }
                                        }),
                                    );
                                }
                            }
                        }
                    }
                    "Input.dispatchMouseEvent" => {
                        let kind = req["params"]["type"].as_str().unwrap().to_owned();
                        rec_ref.lock().unwrap().push(format!("mouse:{kind}"));
                        if matches!(
                            scenario,
                            LocateTimeoutScenario::RecoveredObstructionThenMoveTimeout
                        ) && kind == "mouseMoved"
                        {
                            // Withhold mouseMoved reply until action deadline expires.
                            rec_ref
                                .lock()
                                .unwrap()
                                .push("withheld:mouseMoved".to_owned());
                        } else {
                            send_json(&mut browser_write, json!({ "id": id, "result": {} }));
                        }
                    }
                    "Target.disposeBrowserContext" => {
                        send_json(&mut browser_write, json!({ "id": id, "result": {} }));
                        break;
                    }
                    other => panic!("unexpected CDP method in locate timeout mock: {other}"),
                }
            }
            drop(browser_write);
        });

        let page = CdpPage::open_isolated(&mock.handle, &origin_url)
            .await
            .unwrap();
        // Allow ample scheduling headroom (> 50ms ACTION_POLL_INTERVAL) so each scenario reliably
        // reaches its intended mock stall/EOF phase without changing production timing.
        let err = ClickStep {
            selector: "#btn".into(),
        }
        .execute(
            &page,
            tokio::time::Instant::now() + Duration::from_millis(450),
        )
        .await
        .expect_err("timeout/infra scenario must fail");

        let _ = page.dispose().await;
        drop(mock.handle);
        server.join().unwrap();
        if let Some(t) = mock.writer_thread.take() {
            let _ = t.join();
        }
        if let Some(t) = mock.reader_thread.take() {
            let _ = t.join();
        }
        let events = recorded.lock().unwrap().clone();
        (err, events)
    }

    #[tokio::test]
    async fn locate_timeout_preserves_persistent_obstruction_but_resets_before_move_and_recheck() {
        let assert_no_press_or_release = |label: &str, events: &[String]| {
            assert!(
                !events
                    .iter()
                    .any(|e| e == "mouse:mousePressed" || e == "mouse:mouseReleased"),
                "{label}: unexpected mousePressed/mouseReleased: {events:?}"
            );
        };

        // 1. Persistent obstruction followed by incomplete locate:2 timeout -> ElementObscured.
        let (err, events) = run_locate_timeout_scenario(
            LocateTimeoutScenario::PersistentObstructionThenLocateTimeout,
        )
        .await;
        assert!(
            matches!(err, StepError::Criterion(CriterionFailureCategory::ElementObscured)),
            "persistent obstruction + locate timeout must preserve ElementObscured, got {err:?} ({events:?})"
        );
        assert!(events.iter().any(|e| e == "locate:2"), "{events:?}");
        assert!(
            events.iter().any(|e| e == "withheld:locate:2"),
            "{events:?}"
        );
        assert_no_press_or_release("case 1", &events);

        // 2. Recovered obstruction (valid coordinates) followed by mouseMoved timeout -> ActionTimeout.
        let (err, events) =
            run_locate_timeout_scenario(LocateTimeoutScenario::RecoveredObstructionThenMoveTimeout)
                .await;
        assert!(
            matches!(err, StepError::Criterion(CriterionFailureCategory::ActionTimeout)),
            "recovered obstruction + mouseMoved timeout must NOT be masked as ElementObscured, got {err:?} ({events:?})"
        );
        assert!(events.iter().any(|e| e == "locate:2"), "{events:?}");
        assert!(events.iter().any(|e| e == "mouse:mouseMoved"), "{events:?}");
        assert!(
            events.iter().any(|e| e == "withheld:mouseMoved"),
            "{events:?}"
        );
        assert_no_press_or_release("case 2", &events);

        // 3. Recovered obstruction (valid coordinates) followed by recheck timeout -> ActionTimeout.
        let (err, events) = run_locate_timeout_scenario(
            LocateTimeoutScenario::RecoveredObstructionThenRecheckTimeout,
        )
        .await;
        assert!(
            matches!(err, StepError::Criterion(CriterionFailureCategory::ActionTimeout)),
            "recovered obstruction + recheck timeout must NOT be masked as ElementObscured, got {err:?} ({events:?})"
        );
        assert!(events.iter().any(|e| e == "locate:2"), "{events:?}");
        assert!(events.iter().any(|e| e == "mouse:mouseMoved"), "{events:?}");
        assert!(events.iter().any(|e| e == "recheck"), "{events:?}");
        assert!(events.iter().any(|e| e == "withheld:recheck"), "{events:?}");
        assert_no_press_or_release("case 3", &events);

        // 4. Control: no prior evidence + locate:1 timeout -> ActionTimeout.
        let (err, events) =
            run_locate_timeout_scenario(LocateTimeoutScenario::NoPriorEvidenceLocateTimeout).await;
        assert!(
            matches!(err, StepError::Criterion(CriterionFailureCategory::ActionTimeout)),
            "no prior evidence + locate timeout must return ActionTimeout, got {err:?} ({events:?})"
        );
        assert!(events.iter().any(|e| e == "locate:1"), "{events:?}");
        assert!(
            events.iter().any(|e| e == "withheld:locate:1"),
            "{events:?}"
        );
        assert!(!events.iter().any(|e| e == "locate:2"), "{events:?}");
        assert_no_press_or_release("case 4", &events);

        // 5. Control: persistent obstruction + transport EOF at locate:2 -> TransportFailed infra.
        let (err, events) = run_locate_timeout_scenario(
            LocateTimeoutScenario::PersistentObstructionThenTransportInfra,
        )
        .await;
        match &err {
            StepError::Infra(infra_err) => {
                let driver_err = infra_err
                    .downcast_ref::<DriverError>()
                    .expect("EOF infra error must downcast to DriverError");
                assert_eq!(driver_err.category, DriverErrorCategory::TransportFailed);
            }
            other => panic!(
                "transport EOF after obstruction must return DriverError(TransportFailed), got {other:?} ({events:?})"
            ),
        }
        assert!(events.iter().any(|e| e == "locate:2"), "{events:?}");
        assert!(
            events.iter().any(|e| e == "injected:eof:locate:2"),
            "{events:?}"
        );
        assert_no_press_or_release("case 5", &events);

        // 6. Fresh explicit post-move revalidation failure -> subsequent locate:2 timeout preserves ElementObscured.
        let (err, events) = run_locate_timeout_scenario(
            LocateTimeoutScenario::FreshPostMoveObstructionThenLocateTimeout,
        )
        .await;
        assert!(
            matches!(err, StepError::Criterion(CriterionFailureCategory::ElementObscured)),
            "fresh explicit post-move obstruction + locate timeout must preserve ElementObscured, got {err:?} ({events:?})"
        );
        assert!(events.iter().any(|e| e == "locate:1"), "{events:?}");
        assert!(events.iter().any(|e| e == "mouse:mouseMoved"), "{events:?}");
        assert!(events.iter().any(|e| e == "recheck"), "{events:?}");
        assert!(events.iter().any(|e| e == "locate:2"), "{events:?}");
        assert!(
            events.iter().any(|e| e == "withheld:locate:2"),
            "{events:?}"
        );
        assert_no_press_or_release("case 6", &events);
    }

    async fn spawn_test_server(
        routes: HashMap<String, (&'static str, &'static str, &'static str)>,
    ) -> (Url, tokio::task::JoinHandle<()>) {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let routes = Arc::new(routes);
        let handle = tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = listener.accept().await else {
                    break;
                };
                let routes = Arc::clone(&routes);
                tokio::spawn(async move {
                    let mut buf = [0u8; 4096];
                    let n = sock.read(&mut buf).await.unwrap_or(0);
                    let req = String::from_utf8_lossy(&buf[..n]);
                    let path = req
                        .lines()
                        .next()
                        .and_then(|l| l.split_whitespace().nth(1))
                        .unwrap_or("/");
                    let (status, ctype, body) = routes.get(path).copied().unwrap_or((
                        "404 Not Found",
                        "text/plain",
                        "not found",
                    ));
                    let resp = format!(
                        "HTTP/1.1 {status}\r\nContent-Type: {ctype}\r\nAccess-Control-Allow-Origin: *\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                        body.len()
                    );
                    let _ = sock.write_all(resp.as_bytes()).await;
                });
            }
        });
        (Url::parse(&format!("http://{addr}")).unwrap(), handle)
    }

    #[tokio::test]
    #[ignore = "requires Chromium (run with -- --ignored and ORDER_UP_CHROMIUM_BIN)"]
    async fn live_cdp_trusted_input_actionability_isolation_and_locators() {
        let chromium_bin = require_chromium_bin();

        // Two distinct REACHABLE loopback servers so interception is distinguished from
        // unreachable destinations.
        let mut other_routes = HashMap::new();
        other_routes.insert(
            "/secret".to_owned(),
            ("200 OK", "text/plain", "OTHER_ORIGIN_DATA"),
        );
        let (other_origin, other_srv) = spawn_test_server(other_routes).await;

        let main_html = Box::leak(
            format!(
                r#"<!doctype html><html><body>
                  <input id="prefilled" value="old" />
                  <input id="limited" maxlength="4" />
                  <input id="ro" readonly value="locked" />
                  <input id="cb" type="checkbox" />
                  <textarea id="notes"></textarea>
                  <div id="ce" contenteditable="true" style="min-height:20px;border:1px solid #000"></div>
                  <button id="submit" data-testid="save-btn">Save Record</button>
                  <p id="trusted">no</p>
                  <p id="out">Waiting</p>
                  <div id="plain">Plain</div>

                  <div id="shadow-host"></div>
                  <script>
                    const host = document.getElementById('shadow-host');
                    const sr = host.attachShadow({{ mode: 'open' }});
                    sr.innerHTML = '<button id="shadow-btn">Shadow Go</button><span id="shadow-out">Idle</span>';
                    sr.getElementById('shadow-btn').addEventListener('click', (e) => {{
                      sr.getElementById('shadow-out').textContent = e.isTrusted ? 'Shadow Clicked' : 'Untrusted';
                    }});

                    const trustedIds = new Set();
                    let untrustedInputs = 0;
                    for (const id of ['prefilled', 'notes', 'ce']) {{
                      document.getElementById(id).addEventListener('input', (e) => {{
                        if (e.isTrusted) trustedIds.add(id); else untrustedInputs++;
                        document.getElementById('trusted').textContent =
                          'trusted:' + trustedIds.size + '|untrusted:' + untrustedInputs;
                      }});
                    }}
                    document.getElementById('submit').addEventListener('click', (e) => {{
                      document.getElementById('out').textContent =
                        (e.isTrusted ? 'OK:' : 'BAD:') +
                        document.getElementById('prefilled').value + '|' +
                        document.getElementById('notes').value + '|' +
                        document.getElementById('ce').textContent;
                    }});
                  </script>

                  <!-- Covered button & permanently moving button -->
                  <div style="position:relative;width:120px;height:40px">
                    <button id="covered-btn" style="width:120px;height:40px" onclick="document.getElementById('covered-out').textContent='HIT'">Covered</button>
                    <div id="overlay" style="position:absolute;inset:0;background:rgba(0,0,0,0.5)"></div>
                  </div>
                  <p id="covered-out">NONE</p>

                  <button id="moving-btn" style="position:fixed;top:10px;left:10px">Moving</button>
                  <script>
                    let pos = 10;
                    function move() {{
                      pos = (pos + 20) % 200;
                      document.getElementById('moving-btn').style.left = pos + 'px';
                      requestAnimationFrame(move);
                    }}
                    requestAnimationFrame(move);
                  </script>

                  <!-- Same-origin vs separate-origin fetches from page, iframe, worker, and SW -->
                  <p id="same-fetch">PENDING</p>
                  <p id="cross-fetch">PENDING</p>
                  <p id="worker-cross">PENDING</p>
                  <p id="iframe-cross">PENDING</p>
                  <p id="sw-result">PENDING</p>
                  <iframe src="/child"></iframe>
                  <script>
                    fetch('/ping').then(r => r.text()).then(t => {{
                      document.getElementById('same-fetch').textContent = 'SAME:' + t;
                    }});
                    fetch('{other}secret').then(
                      () => {{ document.getElementById('cross-fetch').textContent = 'ALLOWED'; }},
                      () => {{ document.getElementById('cross-fetch').textContent = 'BLOCKED'; }}
                    );
                    const w = new Worker('/worker.js');
                    w.onmessage = (e) => {{ document.getElementById('worker-cross').textContent = e.data; }};
                    window.addEventListener('message', (e) => {{
                      if (typeof e.data === 'string' && e.data.startsWith('IFRAME:')) {{
                        document.getElementById('iframe-cross').textContent = e.data;
                      }}
                    }});
                    if ('serviceWorker' in navigator) {{
                      navigator.serviceWorker.register('/sw.js').then(
                        () => {{ document.getElementById('sw-result').textContent = 'REGISTERED'; }},
                        () => {{ document.getElementById('sw-result').textContent = 'SW_BLOCKED'; }}
                      );
                    }} else {{
                      document.getElementById('sw-result').textContent = 'SW_BLOCKED';
                    }}
                  </script>

                  <!-- Context isolation check -->
                  <p id="storage-val"></p>
                  <button id="set-storage" onclick="localStorage.setItem('k','dirty');document.cookie='c=dirty';document.getElementById('storage-val').textContent='SET'">Set Storage</button>
                  <script>
                    document.getElementById('storage-val').textContent =
                      'LS:' + (localStorage.getItem('k') || 'empty') + '|CK:' + (document.cookie || 'empty');
                  </script>
                </body></html>"#,
                other = other_origin
            )
            .into_boxed_str(),
        );

        let worker_js = Box::leak(
            format!(
                "fetch('{other}secret').then(() => postMessage('WORKER:ALLOWED'), () => postMessage('WORKER:BLOCKED'));",
                other = other_origin
            )
            .into_boxed_str(),
        );
        let child_html = Box::leak(
            format!(
                "<!doctype html><html><body><script>fetch('{other}secret').then(() => parent.postMessage('IFRAME:ALLOWED','*'), () => parent.postMessage('IFRAME:BLOCKED','*'));</script></body></html>",
                other = other_origin
            )
            .into_boxed_str(),
        );

        let mut routes = HashMap::new();
        routes.insert("/".to_owned(), ("200 OK", "text/html", &*main_html));
        routes.insert("/ping".to_owned(), ("200 OK", "text/plain", "PONG"));
        routes.insert(
            "/worker.js".to_owned(),
            ("200 OK", "text/javascript", &*worker_js),
        );
        routes.insert("/child".to_owned(), ("200 OK", "text/html", &*child_html));
        routes.insert(
            "/sw.js".to_owned(),
            (
                "200 OK",
                "text/javascript",
                "self.addEventListener('fetch', () => {});",
            ),
        );
        let (origin_url, main_srv) = spawn_test_server(routes).await;

        let browser = CdpBrowser::launch(&chromium_bin, origin_url.origin())
            .await
            .unwrap();

        // 1. Trusted input across <input>, <textarea>, contenteditable + Playwright locators
        //    (role=, data-testid=, open shadow root, >> chain, text=, xpath=).
        let trusted_steps = vec![
            BrowserStep::Open(OpenStep { path: "/".into() }),
            BrowserStep::Fill(FillStep {
                selector: "#prefilled".into(),
                value: "OrderUp".into(),
            }),
            BrowserStep::Fill(FillStep {
                selector: "//textarea[@id='notes']".into(),
                value: "Line1".into(),
            }),
            BrowserStep::Fill(FillStep {
                selector: "#ce".into(),
                value: "Rich".into(),
            }),
            BrowserStep::Click(ClickStep {
                selector: r#"role=button[name="Save Record"]"#.into(),
            }),
            BrowserStep::ExpectText(ExpectTextStep {
                selector: "#out".into(),
                value: "OK:OrderUp|Line1|Rich".into(),
            }),
            BrowserStep::ExpectText(ExpectTextStep {
                selector: "#trusted".into(),
                value: "trusted:3|untrusted:0".into(),
            }),
            // Shadow DOM piercing click + text verification
            BrowserStep::Click(ClickStep {
                selector: "#shadow-host >> button:has-text(\"Shadow Go\")".into(),
            }),
            BrowserStep::ExpectText(ExpectTextStep {
                selector: "#shadow-host #shadow-out".into(),
                value: "Shadow Clicked".into(),
            }),
            // Reachable same-origin allowed; reachable separate-origin blocked across page, iframe, worker, and SW!
            BrowserStep::ExpectText(ExpectTextStep {
                selector: "#same-fetch".into(),
                value: "SAME:PONG".into(),
            }),
            BrowserStep::ExpectText(ExpectTextStep {
                selector: "#cross-fetch".into(),
                value: "BLOCKED".into(),
            }),
            BrowserStep::ExpectText(ExpectTextStep {
                selector: "#worker-cross".into(),
                value: "WORKER:BLOCKED".into(),
            }),
            BrowserStep::ExpectText(ExpectTextStep {
                selector: "#iframe-cross".into(),
                value: "IFRAME:BLOCKED".into(),
            }),
            BrowserStep::ExpectText(ExpectTextStep {
                selector: "#sw-result".into(),
                value: "SW_BLOCKED".into(),
            }),
        ];
        assert_eq!(
            run_criterion(&browser, &origin_url, &trusted_steps, None)
                .await
                .unwrap(),
            CriterionOutcome::Passed
        );

        // 2. Non-editable and maxlength-truncated fill must fail within single 5s deadline.
        for bad_step in [
            BrowserStep::Fill(FillStep {
                selector: "#ro".into(),
                value: "nope".into(),
            }),
            BrowserStep::Fill(FillStep {
                selector: "#cb".into(),
                value: "nope".into(),
            }),
            BrowserStep::Fill(FillStep {
                selector: "#plain".into(),
                value: "nope".into(),
            }),
            BrowserStep::Fill(FillStep {
                selector: "#limited".into(),
                value: "too-long".into(),
            }),
        ] {
            let t0 = Instant::now();
            let outcome = run_criterion(
                &browser,
                &origin_url,
                &[BrowserStep::Open(OpenStep { path: "/".into() }), bad_step],
                None,
            )
            .await
            .unwrap();
            assert_eq!(outcome, CriterionOutcome::FailedAt(2));
            assert!(
                t0.elapsed() < Duration::from_secs(8),
                "action exceeded single 5s deadline: {:?}",
                t0.elapsed()
            );
        }

        // 3. Covered button and continuously moving button must fail click within 5s deadline.
        for blocked_sel in ["#covered-btn", "#moving-btn"] {
            let t0 = Instant::now();
            let outcome = run_criterion(
                &browser,
                &origin_url,
                &[
                    BrowserStep::Open(OpenStep { path: "/".into() }),
                    BrowserStep::Click(ClickStep {
                        selector: blocked_sel.into(),
                    }),
                ],
                None,
            )
            .await
            .unwrap();
            assert_eq!(outcome, CriterionOutcome::FailedAt(2));
            assert!(
                t0.elapsed() < Duration::from_secs(8),
                "click on {blocked_sel} exceeded 5s deadline: {:?}",
                t0.elapsed()
            );
        }

        // 4. Context isolation: criterion 1 mutates localStorage & cookies; criterion 2 sees clean state.
        assert_eq!(
            run_criterion(
                &browser,
                &origin_url,
                &[
                    BrowserStep::Open(OpenStep { path: "/".into() }),
                    BrowserStep::Click(ClickStep {
                        selector: "#set-storage".into(),
                    }),
                    BrowserStep::ExpectText(ExpectTextStep {
                        selector: "#storage-val".into(),
                        value: "SET".into(),
                    }),
                ],
                None,
            )
            .await
            .unwrap(),
            CriterionOutcome::Passed
        );
        assert_eq!(
            run_criterion(
                &browser,
                &origin_url,
                &[
                    BrowserStep::Open(OpenStep { path: "/".into() }),
                    BrowserStep::ExpectText(ExpectTextStep {
                        selector: "#storage-val".into(),
                        value: "LS:empty|CK:empty".into(),
                    }),
                ],
                None,
            )
            .await
            .unwrap(),
            CriterionOutcome::Passed
        );

        // 5. Unsupported Playwright locator fails explicitly as infrastructure/driver error,
        //    never silently downgrading to plain CSS or blaming the candidate app.
        let unsupported = run_criterion(
            &browser,
            &origin_url,
            &[
                BrowserStep::Open(OpenStep { path: "/".into() }),
                BrowserStep::Click(ClickStep {
                    selector: "button:right-of(#prefilled)".into(),
                }),
            ],
            None,
        )
        .await;
        assert!(
            unsupported.is_err(),
            "unsupported locator must surface as driver error, not silent CSS fallback"
        );

        // 6. Inspect with data-testid= works and returns text.
        let inspected = run_criterion(
            &browser,
            &origin_url,
            &[BrowserStep::Open(OpenStep { path: "/".into() })],
            Some("data-testid=save-btn"),
        )
        .await
        .unwrap();
        assert_eq!(
            inspected,
            CriterionOutcome::Inspected {
                text: "Save Record".into()
            }
        );

        browser.close().await;
        main_srv.abort();
        other_srv.abort();
    }

    #[tokio::test]
    #[ignore = "requires Chromium (run with -- --ignored and ORDER_UP_CHROMIUM_BIN)"]
    async fn live_cdp_browser_crash_returns_infra_error_not_step_failure() {
        let chromium_bin = require_chromium_bin();
        let mut routes = HashMap::new();
        routes.insert(
            "/".to_owned(),
            (
                "200 OK",
                "text/html",
                "<html><body><p id='x'>Hi</p></body></html>",
            ),
        );
        let (origin_url, srv) = spawn_test_server(routes).await;

        let mut browser = CdpBrowser::launch(&chromium_bin, origin_url.origin())
            .await
            .unwrap();
        // Force-kill Chromium to simulate an infrastructure crash before running a criterion.
        let _ = browser.child.kill();
        let _ = browser.child.wait();

        let res = run_criterion(
            &browser,
            &origin_url,
            &[BrowserStep::Open(OpenStep { path: "/".into() })],
            None,
        )
        .await;
        assert!(
            res.is_err(),
            "browser crash/context setup failure must return Err (UnavailableKind::Driver), not FailedAt(1)"
        );
        srv.abort();
    }

    #[test]
    fn cli_error_logging_emits_only_fixed_categories_and_never_leaks_sentinels() {
        let mut buf = Vec::new();
        let readiness = anyhow::Error::new(ReadinessError("SECRET_READINESS_111".to_owned()));
        assert_eq!(log_cli_error(&readiness, &mut buf), 2);
        let out = String::from_utf8(buf).unwrap();
        assert_eq!(out.trim(), "Browser evaluation failed: readiness_failed");
        assert!(!out.contains("SECRET_READINESS_111"));

        let mut buf = Vec::new();
        let unsupported = match parse_locator_for_step("react=SECRET_SELECTOR_222") {
            Err(StepError::Infra(err)) => err,
            other => panic!("expected unsupported locator infra error, got {other:?}"),
        };
        assert_eq!(log_cli_error(&unsupported, &mut buf), 1);
        let out = String::from_utf8(buf).unwrap();
        assert_eq!(out.trim(), "Browser evaluation failed: unsupported_locator");
        assert!(!out.contains("SECRET_SELECTOR_222"));

        let mut buf = Vec::new();
        let chain = anyhow!("raw selector SECRET_CHAIN_333 failed");
        assert_eq!(log_cli_error(&chain, &mut buf), 1);
        let out = String::from_utf8(buf).unwrap();
        assert_eq!(out.trim(), "Browser evaluation failed: driver_error");
        assert!(!out.contains("SECRET_CHAIN_333"));
    }

    #[tokio::test]
    #[ignore = "requires Chromium (run with -- --ignored and ORDER_UP_CHROMIUM_BIN)"]
    async fn live_cdp_stderr_redacts_sentinels_across_failure_modes() {
        let chromium_bin = require_chromium_bin();
        let html = r#"<!doctype html><html><body>
          <input id="short" maxlength="10" />
          <p id="ok-inspect">Authorized Visible Text</p>
          <p id="boom">safe</p>
          <script>
            const shortEl = document.getElementById('short');
            shortEl.addEventListener('input', () => {
              shortEl.value = 'ACTUAL_SECRET_882';
            });
            Object.defineProperty(document.getElementById('boom'), 'innerText', {
              get() { throw new Error('SECRET_JS_EXC_444'); }
            });
          </script>
        </body></html>"#;

        let mut routes = HashMap::new();
        routes.insert("/".to_owned(), ("200 OK", "text/html", html));
        let (origin_url, srv) = spawn_test_server(routes).await;
        let browser = CdpBrowser::launch(&chromium_bin, origin_url.origin())
            .await
            .unwrap();

        // 1. Fill mismatch: neither expected nor actual fill sentinel appears on stderr.
        let mut stderr = Vec::new();
        let fill_res = run_criterion_with_log(
            &browser,
            &origin_url,
            &[
                BrowserStep::Open(OpenStep { path: "/".into() }),
                BrowserStep::Fill(FillStep {
                    selector: "#short".into(),
                    value: "EXPECTED_SECRET_991".into(),
                }),
            ],
            None,
            &mut stderr,
        )
        .await
        .unwrap();
        assert_eq!(fill_res, CriterionOutcome::FailedAt(2));
        let fill_err = String::from_utf8(stderr).unwrap();
        assert_eq!(
            fill_err.trim(),
            "Browser step 2 failed: fill_value_mismatch"
        );
        assert!(!fill_err.contains("EXPECTED_SECRET_991"));
        assert!(!fill_err.contains("ACTUAL_SECRET_882"));

        // 2. Invalid locator: raw selector sentinel never appears on stderr.
        let mut stderr = Vec::new();
        let inv_res = run_criterion_with_log(
            &browser,
            &origin_url,
            &[
                BrowserStep::Open(OpenStep { path: "/".into() }),
                BrowserStep::Click(ClickStep {
                    selector: "role=button[name=SECRET_LOC_773".into(),
                }),
            ],
            None,
            &mut stderr,
        )
        .await
        .unwrap();
        assert_eq!(inv_res, CriterionOutcome::FailedAt(2));
        let inv_err = String::from_utf8(stderr).unwrap();
        assert_eq!(inv_err.trim(), "Browser step 2 failed: invalid_locator");
        assert!(!inv_err.contains("SECRET_LOC_773"));

        // 3. Unsupported locator: CLI stderr emits fixed category without selector sentinel.
        let mut stderr = Vec::new();
        let unsup = run_criterion_with_log(
            &browser,
            &origin_url,
            &[
                BrowserStep::Open(OpenStep { path: "/".into() }),
                BrowserStep::Click(ClickStep {
                    selector: "react=SECRET_UNSUP_664".into(),
                }),
            ],
            None,
            &mut stderr,
        )
        .await
        .unwrap_err();
        let mut cli_stderr = Vec::new();
        assert_eq!(log_cli_error(&unsup, &mut cli_stderr), 1);
        let cli_out = String::from_utf8(cli_stderr).unwrap();
        assert_eq!(
            cli_out.trim(),
            "Browser evaluation failed: unsupported_locator"
        );
        assert!(!cli_out.contains("SECRET_UNSUP_664"));

        // 4. Inspect failure: raw selector sentinel never appears on stderr or JSON error.
        let mut stderr = Vec::new();
        let insp_fail = run_criterion_with_log(
            &browser,
            &origin_url,
            &[BrowserStep::Open(OpenStep { path: "/".into() })],
            Some("role=button[name=SECRET_INSPECT_555"),
            &mut stderr,
        )
        .await
        .unwrap();
        assert_eq!(
            insp_fail,
            CriterionOutcome::InspectFailed {
                step: 2,
                error: "The requested element could not be inspected".to_owned(),
            }
        );
        let insp_err = String::from_utf8(stderr).unwrap();
        assert_eq!(
            insp_err.trim(),
            "Browser inspect failed at step 2: invalid_locator"
        );
        assert!(!insp_err.contains("SECRET_INSPECT_555"));

        // 5. JS evaluation exception: page exception sentinel never appears on stderr.
        let mut stderr = Vec::new();
        let js_exc = run_criterion_with_log(
            &browser,
            &origin_url,
            &[
                BrowserStep::Open(OpenStep { path: "/".into() }),
                BrowserStep::ExpectText(ExpectTextStep {
                    selector: "#boom".into(),
                    value: "safe".into(),
                }),
            ],
            None,
            &mut stderr,
        )
        .await
        .unwrap();
        assert_eq!(js_exc, CriterionOutcome::FailedAt(2));
        let js_err = String::from_utf8(stderr).unwrap();
        assert_eq!(js_err.trim(), "Browser step 2 failed: evaluation_exception");
        assert!(!js_err.contains("SECRET_JS_EXC_444"));

        // 6. Authorized inspect success is preserved intact.
        let mut stderr = Vec::new();
        let insp_ok = run_criterion_with_log(
            &browser,
            &origin_url,
            &[BrowserStep::Open(OpenStep { path: "/".into() })],
            Some("#ok-inspect"),
            &mut stderr,
        )
        .await
        .unwrap();
        assert_eq!(
            insp_ok,
            CriterionOutcome::Inspected {
                text: "Authorized Visible Text".into()
            }
        );
        assert!(stderr.is_empty());

        browser.close().await;
        srv.abort();
    }

    #[tokio::test]
    #[ignore = "requires Chromium (run with -- --ignored and ORDER_UP_CHROMIUM_BIN)"]
    async fn live_cdp_session_overflow_and_hover_overlay_regressions() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let chromium_bin = require_chromium_bin();
        let hover_hits = Arc::new(Mutex::new(Vec::<String>::new()));
        let hits_for_srv = Arc::clone(&hover_hits);

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let origin_url = Url::parse(&format!("http://{addr}")).unwrap();

        let hover_html: &'static str = r#"<!doctype html><html><head><style>
          .wrap { position: relative; width: 220px; height: 60px; margin: 20px; }
          #hover-click-btn, #hover-fill-input { width: 200px; height: 44px; }
          #hover-click-overlay {
            display: none; position: absolute; inset: 0; z-index: 20;
            background: rgba(255,0,0,0.4);
          }
          #hover-click-wrap:hover #hover-click-overlay { display: block; }
          #hover-fill-overlay {
            display: none; position: absolute; inset: 0; z-index: 20;
            width: 220px; height: 60px;
          }
        </style></head><body>
          <div id="hover-click-wrap" class="wrap">
            <button id="hover-click-btn">Click Under Hover</button>
            <button id="hover-click-overlay">Hover Click Overlay</button>
          </div>
          <div id="hover-fill-wrap" class="wrap">
            <input id="hover-fill-input" value="orig" />
            <input id="hover-fill-overlay" value="overlay-orig" />
          </div>
          <script>
            function report(tag) {
              fetch('/hit?tag=' + encodeURIComponent(tag));
            }
            for (const id of ['hover-click-btn', 'hover-click-overlay']) {
              const el = document.getElementById(id);
              el.addEventListener('mousedown', () => report(id + ':mousedown'));
              el.addEventListener('click', () => report(id + ':click'));
            }
            const fillInp = document.getElementById('hover-fill-input');
            const fillOvl = document.getElementById('hover-fill-overlay');
            fillInp.addEventListener('mouseenter', () => { fillOvl.style.display = 'block'; });
            fillInp.addEventListener('mousemove', () => { fillOvl.style.display = 'block'; });
            for (const [id, el] of [['hover-fill-input', fillInp], ['hover-fill-overlay', fillOvl]]) {
              el.addEventListener('mousedown', () => report(id + ':mousedown'));
              el.addEventListener('focus', () => report(id + ':focus'));
              el.addEventListener('input', () => report(id + ':input'));
            }
          </script>
        </body></html>"#;

        let overflow_html: &'static str = r#"<!doctype html><html><body>
          <div id="overflow-done">pending</div>
          <script>
            (async () => {
              const batch = [];
              for (let i = 0; i < 600; i++) {
                batch.push(fetch('/ping?i=' + i).catch(() => {}));
                if (batch.length >= 32) {
                  await Promise.all(batch.splice(0, batch.length));
                }
              }
              await Promise.all(batch);
              document.getElementById('overflow-done').textContent = 'ready';
            })();
          </script>
        </body></html>"#;

        let ok_html: &'static str =
            r#"<!doctype html><html><body><p id="ok">still-healthy</p></body></html>"#;

        let srv = tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = listener.accept().await else {
                    break;
                };
                let hits = Arc::clone(&hits_for_srv);
                tokio::spawn(async move {
                    let mut buf = [0u8; 4096];
                    let n = sock.read(&mut buf).await.unwrap_or(0);
                    let req = String::from_utf8_lossy(&buf[..n]);
                    let path = req
                        .lines()
                        .next()
                        .and_then(|l| l.split_whitespace().nth(1))
                        .unwrap_or("/");
                    let (status, ctype, body) = if path == "/hover" {
                        ("200 OK", "text/html", hover_html)
                    } else if path == "/overflow" {
                        ("200 OK", "text/html", overflow_html)
                    } else if path == "/ok" {
                        ("200 OK", "text/html", ok_html)
                    } else if let Some(tag) = path.strip_prefix("/hit?tag=") {
                        hits.lock().unwrap().push(tag.to_owned());
                        ("200 OK", "text/plain", "ok")
                    } else if path.starts_with("/ping") {
                        ("200 OK", "text/plain", "pong")
                    } else {
                        ("404 Not Found", "text/plain", "not found")
                    };
                    let resp = format!(
                        "HTTP/1.1 {status}\r\nContent-Type: {ctype}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                        body.len()
                    );
                    let _ = sock.write_all(resp.as_bytes()).await;
                });
            }
        });

        let browser = CdpBrowser::launch(&chromium_bin, origin_url.origin())
            .await
            .expect("launch chromium");

        // 1. CSS :hover overlay on click receives ZERO mousedown/click events.
        let mut stderr = Vec::new();
        let click_outcome = run_criterion_with_log(
            &browser,
            &origin_url,
            &[
                BrowserStep::Open(OpenStep {
                    path: "/hover".into(),
                }),
                BrowserStep::Click(ClickStep {
                    selector: "#hover-click-btn".into(),
                }),
            ],
            None,
            &mut stderr,
        )
        .await
        .unwrap();
        assert_eq!(click_outcome, CriterionOutcome::FailedAt(2));
        let click_err = String::from_utf8(stderr).unwrap();
        assert_eq!(click_err.trim(), "Browser step 2 failed: element_obscured");
        assert!(
            hover_hits.lock().unwrap().is_empty(),
            "CSS :hover overlay or obscured button received press/click: {:?}",
            hover_hits.lock().unwrap()
        );

        // 2. JS mouseenter editable overlay on fill receives ZERO mousedown/focus/input events.
        let mut stderr = Vec::new();
        let fill_outcome = run_criterion_with_log(
            &browser,
            &origin_url,
            &[
                BrowserStep::Open(OpenStep {
                    path: "/hover".into(),
                }),
                BrowserStep::Fill(FillStep {
                    selector: "#hover-fill-input".into(),
                    value: "SECRET_HOVER_FILL_999".into(),
                }),
            ],
            None,
            &mut stderr,
        )
        .await
        .unwrap();
        assert_eq!(fill_outcome, CriterionOutcome::FailedAt(2));
        let fill_err = String::from_utf8(stderr).unwrap();
        assert_eq!(fill_err.trim(), "Browser step 2 failed: element_obscured");
        assert!(!fill_err.contains("SECRET_HOVER_FILL_999"));
        assert!(
            hover_hits.lock().unwrap().is_empty(),
            "JS hover overlay or obscured input received press/focus/input: {:?}",
            hover_hits.lock().unwrap()
        );

        // 3. Session overflow (>512 Network events) followed by an otherwise passing ExpectText
        // step MUST return DriverError(TransportFailed), still dispose the context, and leave the
        // browser healthy for subsequent criteria.
        let mut stderr = Vec::new();
        let overflow_err = run_criterion_with_log(
            &browser,
            &origin_url,
            &[
                BrowserStep::Open(OpenStep {
                    path: "/overflow".into(),
                }),
                BrowserStep::ExpectText(ExpectTextStep {
                    selector: "#overflow-done".into(),
                    value: "ready".into(),
                }),
            ],
            None,
            &mut stderr,
        )
        .await
        .expect_err("live session overflow must return infra error even when steps pass");
        let driver_err = overflow_err
            .downcast_ref::<DriverError>()
            .expect("live overflow must return DriverError");
        assert_eq!(driver_err.category, DriverErrorCategory::TransportFailed);

        // Follow-up clean criterion on the same CdpBrowser succeeds (context disposed cleanly).
        let mut stderr = Vec::new();
        let healthy = run_criterion_with_log(
            &browser,
            &origin_url,
            &[
                BrowserStep::Open(OpenStep { path: "/ok".into() }),
                BrowserStep::ExpectText(ExpectTextStep {
                    selector: "#ok".into(),
                    value: "still-healthy".into(),
                }),
            ],
            None,
            &mut stderr,
        )
        .await
        .unwrap();
        assert_eq!(healthy, CriterionOutcome::Passed);

        browser.close().await;
        srv.abort();
    }

    #[test]
    fn parse_and_validate_review_line_enforces_contract_before_effects() {
        let declared: std::collections::BTreeSet<String> =
            ["page".to_owned(), "save".to_owned()].into_iter().collect();

        // Positive controls: declared checks, 1-step try, 12-step try, with and without valid inspect.
        assert!(matches!(
            parse_and_validate_review_line(r#"{"op":"check","criterion":"page"}"#, &declared),
            Ok(ReviewCommand::Check(c)) if c.criterion == "page"
        ));
        assert!(matches!(
            parse_and_validate_review_line(
                r#"{"op":"try","steps":[{"open":"/"}]}"#,
                &declared
            ),
            Ok(ReviewCommand::Try(t)) if t.steps.len() == 1 && t.inspect.is_none()
        ));
        let mut twelve_steps = vec![json!({"open": "/"})];
        for i in 0..11 {
            twelve_steps.push(json!({"click": format!("#btn-{i}")}));
        }
        let max_inspect = "a".repeat(300);
        let twelve_try = json!({
            "op": "try",
            "steps": twelve_steps,
            "inspect": max_inspect,
        });
        assert!(matches!(
            parse_and_validate_review_line(&twelve_try.to_string(), &declared),
            Ok(ReviewCommand::Try(t)) if t.steps.len() == 12 && t.inspect.as_deref() == Some(max_inspect.as_str())
        ));

        // Negative interactive review corpus: every invalid form maps deterministically to InvalidInput
        // with zero raw payload or sentinel disclosure.
        let mut thirteen_steps = vec![json!({"open": "/"})];
        for i in 0..12 {
            thirteen_steps.push(json!({"click": format!("#btn-{i}")}));
        }
        let over_inspect = format!("SENTINEL_INSPECT_{}", "x".repeat(300));
        let over_step = format!("#SENTINEL_STEP_{}", "y".repeat(500));
        let invalid_lines = vec![
            "".to_owned(),
            "   \t ".to_owned(),
            "{malformed SENTINEL_JSON".to_owned(),
            "[]".to_owned(),
            "123".to_owned(),
            "null".to_owned(),
            r#"{"op":"eval","code":"SENTINEL_OP"}"#.to_owned(),
            r#"{"op":"try","steps":[]}"#.to_owned(),
            r##"{"op":"try","steps":[{"click":"#SENTINEL_NO_OPEN"}]}"##.to_owned(),
            json!({"op": "try", "steps": thirteen_steps}).to_string(),
            r#"{"op":"check","criterion":"page","extra":"SENTINEL_EXTRA_CHK"}"#.to_owned(),
            r#"{"op":"try","steps":[{"open":"/"}],"extra":"SENTINEL_EXTRA_TRY"}"#.to_owned(),
            r#"{"op":"check","criterion":"SENTINEL_UNK_CRIT"}"#.to_owned(),
            r#"{"op":"check","criterion":"SENTINEL_UNK_STEPS","steps":[{"open":"/"}]}"#.to_owned(),
            r#"{"op":"try","steps":[{"open":"//evil.test/SENTINEL_PATH"}]}"#.to_owned(),
            r#"{"op":"try","steps":[{"open":"http://127.0.0.1:9301/SENTINEL_ABS"}]}"#.to_owned(),
            r#"{"op":"try","steps":[{"open":"/a#SENTINEL_HASH"}]}"#.to_owned(),
            r#"{"op":"try","steps":[{"open":"/a\\SENTINEL_BS"}]}"#.to_owned(),
            r##"{"op":"try","steps":[{"open":"/"},{"fill":"#inp"}]}"##.to_owned(),
            r#"{"op":"try","steps":[{"open":"/"},{"click":"   "}]}"#.to_owned(),
            r##"{"op":"try","steps":[{"open":"/"},{"click":"#a","extra":"SENTINEL_STEP_KEY"}]}"##
                .to_owned(),
            r#"{"op":"try","steps":[{"open":"/"},{"click":123}]}"#.to_owned(),
            json!({"op": "try", "steps": [{"open": "/"}, {"click": over_step}]}).to_string(),
            r#"{"op":"try","steps":[{"open":"/"}],"inspect":null}"#.to_owned(),
            r#"{"op":"try","steps":[{"open":"/"}],"inspect":""}"#.to_owned(),
            r#"{"op":"try","steps":[{"open":"/"}],"inspect":"   "}"#.to_owned(),
            r#"{"op":"try","steps":[{"open":"/"}],"inspect":42}"#.to_owned(),
            json!({"op": "try", "steps": [{"open": "/"}], "inspect": over_inspect}).to_string(),
        ];
        for raw in invalid_lines {
            let err = parse_and_validate_review_line(&raw, &declared)
                .expect_err(&format!("expected InvalidInput for {raw:?}"));
            assert_eq!(
                err.category,
                DriverErrorCategory::InvalidInput,
                "input={raw:?}"
            );
            assert_eq!(err.to_string(), "invalid_input");
            assert!(!err.to_string().contains("SENTINEL_"));
        }
    }

    #[test]
    fn preflight_selectors_rejects_trailing_actions_and_inspect_before_effects() {
        // Valid open + click + trailing unsupported action -> Unsupported before step 1.
        let trail_unsup = vec![
            BrowserStep::Open(OpenStep {
                path: "/?track=1".into(),
            }),
            BrowserStep::Click(ClickStep {
                selector: "#btn-real".into(),
            }),
            BrowserStep::Click(ClickStep {
                selector: "react=Widget".into(),
            }),
        ];
        assert_eq!(
            preflight_criterion_selectors(&trail_unsup, None),
            Err(PreflightFailure::Unsupported)
        );

        // Valid open + click + unsupported inspect "react=Widget" -> Unsupported before step 1.
        let valid_prefix = vec![
            BrowserStep::Open(OpenStep {
                path: "/?track=1".into(),
            }),
            BrowserStep::Click(ClickStep {
                selector: "#btn-real".into(),
            }),
        ];
        assert_eq!(
            preflight_criterion_selectors(&valid_prefix, Some("react=Widget")),
            Err(PreflightFailure::Unsupported)
        );

        // Trailing syntax-invalid action -> InvalidStep(3) before step 1.
        let trail_syntax = vec![
            BrowserStep::Open(OpenStep {
                path: "/?track=1".into(),
            }),
            BrowserStep::Click(ClickStep {
                selector: "#btn-real".into(),
            }),
            BrowserStep::Click(ClickStep {
                selector: "button:has-text(\"unterminated".into(),
            }),
        ];
        assert_eq!(
            preflight_criterion_selectors(&trail_syntax, None),
            Err(PreflightFailure::InvalidStep(3))
        );

        // Syntax-invalid inspect -> InvalidInspect(3) before step 1.
        assert_eq!(
            preflight_criterion_selectors(&valid_prefix, Some("button:has-text(\"unterminated")),
            Err(PreflightFailure::InvalidInspect(3))
        );

        // Unsupported trailing inspect takes precedence over earlier syntax error.
        assert_eq!(
            preflight_criterion_selectors(&trail_syntax, Some("react=Widget")),
            Err(PreflightFailure::Unsupported)
        );

        // Batch preflight rejects before running criterion 1 if criterion 2 has unsupported selector.
        let mut batch = BTreeMap::new();
        batch.insert("aaa-first".to_owned(), valid_prefix);
        batch.insert("zzz-second".to_owned(), trail_unsup);
        let batch_err = preflight_batch_unsupported(&batch)
            .expect_err("batch preflight must fail on unsupported trailing criterion");
        assert_eq!(
            batch_err
                .downcast_ref::<DriverError>()
                .expect("DriverError")
                .category,
            DriverErrorCategory::UnsupportedLocator
        );
    }

    #[tokio::test]
    #[ignore = "requires live headless chromium"]
    async fn live_cdp_fill_identity_focus_preflight_and_opacity_visibility_regressions() {
        let chromium_bin =
            std::env::var("ORDER_UP_CHROMIUM_BIN").unwrap_or_else(|_| "chromium".to_owned());

        let page_html = r#"<!doctype html><html><body>
  <p id="hit-log">none</p>
  <button id="hit-btn" onclick="recordHit('hit-btn')">Hit</button>

  <!-- 1a. Focus redirection on focus event -->
  <input id="redir-focus" value="orig-focus" onfocus="document.getElementById('decoy-focus').focus()">
  <input id="decoy-focus" value="keep-focus">

  <!-- 1b. Focus redirection during selectAll keydown -->
  <input id="redir-key" value="orig-key" onkeydown="document.getElementById('decoy-key').focus()">
  <input id="decoy-key" value="keep-key">

  <!-- 1c. Identical-selector DOM replacement before typing (during selectAll keydown) -->
  <div id="swap-pre-wrap">
    <input id="swap-pre-orig" class="swap-pre" value="orig-pre" onkeydown="swapPre()">
  </div>

  <!-- 1d. Identical-selector DOM replacement during input (swapped node carries target value) -->
  <div id="swap-post-wrap">
    <input id="swap-post-orig" class="swap-post" value="orig-post" oninput="swapPost()">
  </div>

  <!-- 1e. Non-destructive non-empty replacement -->
  <input id="nonempty" value="initial" oninput="logInput(this.value)">
  <p id="input-log"></p>

  <!-- 1f. Nested independent input inside contenteditable redirected & selected on Ctrl+A keyup -->
  <div id="ce-redir" contenteditable="true" style="display:flex;align-items:center;width:300px;height:40px" onkeyup="if ((event.key || '').toLowerCase() === 'a') { const n = document.getElementById('nested-decoy'); n.focus(); n.select(); }"><span style="flex:1">Original Host</span><input id="nested-decoy" style="width:40px" value="keep-nested"></div>
  <div id="ce-ok" contenteditable="true">hello-ce</div>

  <!-- 3. opacity:0 visibility semantics with competing buttons -->
  <button id="op-zero" class="op-btn" style="opacity:0" onclick="recordHit('op-zero')">Transparent First</button>
  <button id="op-one" class="op-btn" onclick="recordHit('op-one')">Opaque Second</button>

  <script>
    const inputEvents = [];
    function logInput(v) {
      inputEvents.push(v === '' ? '<EMPTY>' : v);
      document.getElementById('input-log').textContent = inputEvents.join('|');
    }
    function recordHit(label) {
      document.getElementById('hit-log').textContent = label;
      const xhr = new XMLHttpRequest();
      xhr.open('GET', '/hit?l=' + encodeURIComponent(label), false);
      xhr.send();
    }
    function swapPre() {
      const wrap = document.getElementById('swap-pre-wrap');
      if (document.getElementById('swap-pre-orig')) {
        const rep = document.createElement('input');
        rep.id = 'swap-pre-new';
        rep.className = 'swap-pre';
        rep.value = 'keep-swap';
        wrap.innerHTML = '';
        wrap.appendChild(rep);
        rep.focus();
      }
    }
    function swapPost() {
      const wrap = document.getElementById('swap-post-wrap');
      if (document.getElementById('swap-post-orig')) {
        const rep = document.createElement('input');
        rep.id = 'swap-post-new';
        rep.className = 'swap-post';
        rep.value = 'target-val';
        wrap.innerHTML = '';
        wrap.appendChild(rep);
        rep.focus();
      }
    }
  </script>
</body></html>"#;

        let hits: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
        let hits_srv = Arc::clone(&hits);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let html_str = page_html.to_owned();
        let srv = tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = listener.accept().await else {
                    break;
                };
                let html_str = html_str.clone();
                let hits_srv = Arc::clone(&hits_srv);
                tokio::spawn(async move {
                    let mut req_buf = [0u8; 4096];
                    let n = tokio::io::AsyncReadExt::read(&mut sock, &mut req_buf)
                        .await
                        .unwrap_or(0);
                    let req = String::from_utf8_lossy(&req_buf[..n]);
                    let path = req
                        .lines()
                        .next()
                        .and_then(|l| l.split_whitespace().nth(1))
                        .unwrap_or("/");
                    let (ctype, body) = if let Some(lbl) = path.strip_prefix("/hit?l=") {
                        hits_srv.lock().unwrap().push(lbl.to_owned());
                        ("text/plain", "ok".to_owned())
                    } else {
                        ("text/html; charset=utf-8", html_str)
                    };
                    let resp = format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: {ctype}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                        body.len()
                    );
                    let _ = tokio::io::AsyncWriteExt::write_all(&mut sock, resp.as_bytes()).await;
                });
            }
        });

        let origin_url = Url::parse(&format!("http://{addr}")).unwrap();
        let browser = CdpBrowser::launch(&chromium_bin, origin_url.origin())
            .await
            .unwrap();

        // 2. Calibrate positive action counter (including valid regex locator) first:
        // valid open + click("#hit-btn") and open + click("text=/Hit/i") each record 1 hit.
        {
            let mut cal_stderr = Vec::new();
            let cal_out = run_criterion_with_log(
                &browser,
                &origin_url,
                &[
                    BrowserStep::Open(OpenStep { path: "/".into() }),
                    BrowserStep::Click(ClickStep {
                        selector: "#hit-btn".into(),
                    }),
                ],
                Some("#hit-log"),
                &mut cal_stderr,
            )
            .await
            .unwrap();
            assert_eq!(
                cal_out,
                CriterionOutcome::Inspected {
                    text: "hit-btn".into()
                }
            );
            assert_eq!(*hits.lock().unwrap(), vec!["hit-btn".to_owned()]);
            hits.lock().unwrap().clear();

            let mut regex_cal_stderr = Vec::new();
            let regex_cal_out = run_criterion_with_log(
                &browser,
                &origin_url,
                &[
                    BrowserStep::Open(OpenStep { path: "/".into() }),
                    BrowserStep::Click(ClickStep {
                        selector: "text=/Hit/i".into(),
                    }),
                ],
                Some("#hit-log"),
                &mut regex_cal_stderr,
            )
            .await
            .unwrap();
            assert_eq!(
                regex_cal_out,
                CriterionOutcome::Inspected {
                    text: "hit-btn".into()
                }
            );
            assert_eq!(*hits.lock().unwrap(), vec!["hit-btn".to_owned()]);
            hits.lock().unwrap().clear();
        }

        // 2a-2h. Preflight rejects trailing unsupported/syntax AND native malformed CSS/XPath
        // actions and inspect BEFORE any step runs -> ZERO server hits recorded!
        for (label, steps, inspect, expect_unsup, expect_step) in [
            (
                "trailing-unsupported-action",
                vec![
                    BrowserStep::Open(OpenStep { path: "/".into() }),
                    BrowserStep::Click(ClickStep {
                        selector: "#hit-btn".into(),
                    }),
                    BrowserStep::Click(ClickStep {
                        selector: "react=SENTINEL_TRAIL_UNSUP".into(),
                    }),
                ],
                None,
                true,
                0,
            ),
            (
                "unsupported-inspect",
                vec![
                    BrowserStep::Open(OpenStep { path: "/".into() }),
                    BrowserStep::Click(ClickStep {
                        selector: "#hit-btn".into(),
                    }),
                ],
                Some("react=Widget"),
                true,
                0,
            ),
            (
                "trailing-syntax-action",
                vec![
                    BrowserStep::Open(OpenStep { path: "/".into() }),
                    BrowserStep::Click(ClickStep {
                        selector: "#hit-btn".into(),
                    }),
                    BrowserStep::Click(ClickStep {
                        selector: "button:has-text(\"SENTINEL_SYNTAX".into(),
                    }),
                ],
                None,
                false,
                3,
            ),
            (
                "syntax-inspect",
                vec![
                    BrowserStep::Open(OpenStep { path: "/".into() }),
                    BrowserStep::Click(ClickStep {
                        selector: "#hit-btn".into(),
                    }),
                ],
                Some("button:has-text(\"SENTINEL_INSP"),
                false,
                3,
            ),
            (
                "trailing-native-css-action",
                vec![
                    BrowserStep::Open(OpenStep { path: "/".into() }),
                    BrowserStep::Click(ClickStep {
                        selector: "#hit-btn".into(),
                    }),
                    BrowserStep::Click(ClickStep {
                        selector: "button..SENTINEL_BAD_CSS".into(),
                    }),
                ],
                None,
                false,
                3,
            ),
            (
                "native-css-inspect",
                vec![
                    BrowserStep::Open(OpenStep { path: "/".into() }),
                    BrowserStep::Click(ClickStep {
                        selector: "#hit-btn".into(),
                    }),
                ],
                Some("button..bad"),
                false,
                3,
            ),
            (
                "trailing-native-xpath-action",
                vec![
                    BrowserStep::Open(OpenStep { path: "/".into() }),
                    BrowserStep::Click(ClickStep {
                        selector: "#hit-btn".into(),
                    }),
                    BrowserStep::Click(ClickStep {
                        selector: "xpath=//button[@id=SENTINEL_BAD_XP".into(),
                    }),
                ],
                None,
                false,
                3,
            ),
            (
                "native-xpath-inspect",
                vec![
                    BrowserStep::Open(OpenStep { path: "/".into() }),
                    BrowserStep::Click(ClickStep {
                        selector: "#hit-btn".into(),
                    }),
                ],
                Some("xpath=//button[@id="),
                false,
                3,
            ),
            (
                "trailing-native-regex-action",
                vec![
                    BrowserStep::Open(OpenStep { path: "/".into() }),
                    BrowserStep::Click(ClickStep {
                        selector: "#hit-btn".into(),
                    }),
                    BrowserStep::Click(ClickStep {
                        selector: "text=/a/ii".into(),
                    }),
                ],
                None,
                false,
                3,
            ),
            (
                "native-regex-inspect",
                vec![
                    BrowserStep::Open(OpenStep { path: "/".into() }),
                    BrowserStep::Click(ClickStep {
                        selector: "#hit-btn".into(),
                    }),
                ],
                Some("text=/a/ii"),
                false,
                3,
            ),
        ] {
            let mut stderr = Vec::new();
            let res =
                run_criterion_with_log(&browser, &origin_url, &steps, inspect, &mut stderr).await;
            let err_str = String::from_utf8(stderr).unwrap();
            assert!(!err_str.contains("SENTINEL_"), "{label}: leaked sentinel");
            if expect_unsup {
                let err = res.expect_err(label);
                assert_eq!(
                    err.downcast_ref::<DriverError>()
                        .expect("DriverError")
                        .category,
                    DriverErrorCategory::UnsupportedLocator,
                    "{label}"
                );
            } else if inspect.is_some() {
                assert!(
                    matches!(res.unwrap(), CriterionOutcome::InspectFailed { step, .. } if step == expect_step),
                    "{label}"
                );
                assert_eq!(
                    err_str.trim(),
                    format!("Browser inspect failed at step {expect_step}: invalid_locator"),
                    "{label}"
                );
            } else {
                assert_eq!(
                    res.unwrap(),
                    CriterionOutcome::FailedAt(expect_step),
                    "{label}"
                );
                assert_eq!(
                    err_str.trim(),
                    format!("Browser step {expect_step} failed: invalid_locator"),
                    "{label}"
                );
            }
            assert!(
                hits.lock().unwrap().is_empty(),
                "{label}: preflight must prevent earlier click from firing! hits={:?}",
                hits.lock().unwrap()
            );
        }

        // 2i. Multi-criterion batch preflight via `run_batch_on_handle`: trailing unsupported
        // second criterion MUST prevent first criterion from clicking (0 hits), followed by
        // calibrated single-criterion batch proving the first criterion records 1 hit!
        {
            let valid_first = vec![
                BrowserStep::Open(OpenStep { path: "/".into() }),
                BrowserStep::Click(ClickStep {
                    selector: "#hit-btn".into(),
                }),
                BrowserStep::ExpectText(ExpectTextStep {
                    selector: "#hit-log".into(),
                    value: "hit-btn".into(),
                }),
            ];
            let mut batch_unsup = BTreeMap::new();
            batch_unsup.insert("aaa-valid-first".to_owned(), valid_first.clone());
            batch_unsup.insert(
                "zzz-trailing-unsup".to_owned(),
                vec![
                    BrowserStep::Open(OpenStep { path: "/".into() }),
                    BrowserStep::Click(ClickStep {
                        selector: "react=Widget".into(),
                    }),
                ],
            );
            let mut batch_stderr = Vec::new();
            let batch_err = run_batch_on_handle(
                &browser.handle,
                &origin_url,
                &batch_unsup,
                &mut batch_stderr,
            )
            .await
            .expect_err("trailing unsupported criterion must fail whole batch");
            assert_eq!(
                batch_err
                    .downcast_ref::<DriverError>()
                    .expect("DriverError")
                    .category,
                DriverErrorCategory::UnsupportedLocator
            );
            assert!(
                hits.lock().unwrap().is_empty(),
                "trailing unsupported batch criterion must block earlier criteria from running! hits={:?}",
                hits.lock().unwrap()
            );

            // Calibrated control: running ONLY `aaa-valid-first` through `run_batch_on_handle`
            // records 1 hit.
            let mut batch_ok = BTreeMap::new();
            batch_ok.insert("aaa-valid-first".to_owned(), valid_first);
            let mut ok_stderr = Vec::new();
            let ok_map =
                run_batch_on_handle(&browser.handle, &origin_url, &batch_ok, &mut ok_stderr)
                    .await
                    .unwrap();
            assert_eq!(ok_map.get("aaa-valid-first"), Some(&0));
            assert_eq!(*hits.lock().unwrap(), vec!["hit-btn".to_owned()]);
            hits.lock().unwrap().clear();
        }

        // 1a-1d. Focus redirection and identical-selector DOM replacement MUST fail with
        // focus_failed AND leave the wrong/swapped field completely unchanged.
        let mut page = CdpPage::open_isolated(&browser.handle, &origin_url)
            .await
            .unwrap();
        let deadline = tokio::time::Instant::now() + ACTION_TIMEOUT;
        OpenStep { path: "/".into() }
            .execute(&mut page, deadline)
            .await
            .unwrap();

        // 1a: onfocus redirect
        let err_a = FillStep {
            selector: "#redir-focus".into(),
            value: "BAD_FOCUS".into(),
        }
        .execute(&page, tokio::time::Instant::now() + ACTION_TIMEOUT)
        .await
        .expect_err("onfocus redirection must fail");
        assert!(matches!(
            err_a,
            StepError::Criterion(CriterionFailureCategory::FocusFailed)
        ));
        assert_eq!(
            page.eval_value_until(
                "document.getElementById('decoy-focus').value",
                false,
                tokio::time::Instant::now() + ACTION_TIMEOUT
            )
            .await
            .unwrap(),
            Value::String("keep-focus".into())
        );

        // 1b: onkeydown redirect on selectAll
        let err_b = FillStep {
            selector: "#redir-key".into(),
            value: "BAD_KEY".into(),
        }
        .execute(&page, tokio::time::Instant::now() + ACTION_TIMEOUT)
        .await
        .expect_err("onkeydown redirection must fail before typing");
        assert!(matches!(
            err_b,
            StepError::Criterion(CriterionFailureCategory::FocusFailed)
        ));
        assert_eq!(
            page.eval_value_until(
                "document.getElementById('decoy-key').value",
                false,
                tokio::time::Instant::now() + ACTION_TIMEOUT
            )
            .await
            .unwrap(),
            Value::String("keep-key".into())
        );

        // 1c: identical-selector replacement before typing
        let err_c = FillStep {
            selector: ".swap-pre".into(),
            value: "BAD_SWAP_PRE".into(),
        }
        .execute(&page, tokio::time::Instant::now() + ACTION_TIMEOUT)
        .await
        .expect_err("identical-selector replacement before typing must fail");
        assert!(matches!(
            err_c,
            StepError::Criterion(CriterionFailureCategory::FocusFailed)
        ));
        assert_eq!(
            page.eval_value_until(
                "document.getElementById('swap-pre-new').value",
                false,
                tokio::time::Instant::now() + ACTION_TIMEOUT
            )
            .await
            .unwrap(),
            Value::String("keep-swap".into())
        );

        // 1d: identical-selector replacement during input (even when new node has matching value)
        let err_d = FillStep {
            selector: ".swap-post".into(),
            value: "target-val".into(),
        }
        .execute(&page, tokio::time::Instant::now() + ACTION_TIMEOUT)
        .await
        .expect_err("identical-selector replacement during input must fail");
        assert!(matches!(
            err_d,
            StepError::Criterion(CriterionFailureCategory::FocusFailed)
        ));

        // 1e: non-destructive non-empty replacement never fires an intermediate empty input event
        FillStep {
            selector: "#nonempty".into(),
            value: "updated".into(),
        }
        .execute(&page, tokio::time::Instant::now() + ACTION_TIMEOUT)
        .await
        .unwrap();
        assert_eq!(
            page.eval_value_until(
                "document.getElementById('input-log').textContent",
                false,
                tokio::time::Instant::now() + ACTION_TIMEOUT
            )
            .await
            .unwrap(),
            Value::String("updated".into()),
            "non-empty fill must replace selection atomically without a destructive empty clear"
        );
        // Empty fill still clears cleanly.
        FillStep {
            selector: "#nonempty".into(),
            value: "".into(),
        }
        .execute(&page, tokio::time::Instant::now() + ACTION_TIMEOUT)
        .await
        .unwrap();
        assert_eq!(
            page.eval_value_until(
                "document.getElementById('nonempty').value",
                false,
                tokio::time::Instant::now() + ACTION_TIMEOUT
            )
            .await
            .unwrap(),
            Value::String("".into())
        );

        // 1f: nested independent input focused & selected on Ctrl+A keyup inside contenteditable
        // MUST fail with FocusFailed and leave nested decoy completely unchanged; valid
        // contenteditable editing host control succeeds.
        let err_f = FillStep {
            selector: "#ce-redir".into(),
            value: "BAD_NESTED".into(),
        }
        .execute(&page, tokio::time::Instant::now() + ACTION_TIMEOUT)
        .await
        .expect_err("nested independent input redirect inside contenteditable must fail");
        assert!(matches!(
            err_f,
            StepError::Criterion(CriterionFailureCategory::FocusFailed)
        ));
        assert_eq!(
            page.eval_value_until(
                "document.getElementById('nested-decoy').value",
                false,
                tokio::time::Instant::now() + ACTION_TIMEOUT
            )
            .await
            .unwrap(),
            Value::String("keep-nested".into())
        );
        FillStep {
            selector: "#ce-ok".into(),
            value: "world-ce".into(),
        }
        .execute(&page, tokio::time::Instant::now() + ACTION_TIMEOUT)
        .await
        .unwrap();
        assert_eq!(
            page.eval_value_until(
                "document.getElementById('ce-ok').textContent",
                false,
                tokio::time::Instant::now() + ACTION_TIMEOUT
            )
            .await
            .unwrap(),
            Value::String("world-ce".into())
        );

        // 3. opacity:0 visibility semantics: transparent first button wins `:visible >> nth=0`!
        ClickStep {
            selector: "button.op-btn:visible >> nth=0".into(),
        }
        .execute(&page, tokio::time::Instant::now() + ACTION_TIMEOUT)
        .await
        .unwrap();
        assert_eq!(
            page.eval_value_until(
                "document.getElementById('hit-log').textContent",
                false,
                tokio::time::Instant::now() + ACTION_TIMEOUT
            )
            .await
            .unwrap(),
            Value::String("op-zero".into())
        );

        page.dispose().await.unwrap();
        browser.close().await;
        srv.abort();
    }

    #[tokio::test]
    async fn preflight_native_withheld_exception_and_malformed_replies_never_report_invalid_locator(
    ) {
        #[derive(Clone, Copy)]
        enum MockReply {
            Withhold,
            JsException,
            MalformedNull,
            MalformedNoSyntaxFlag,
            ConfirmedSyntax { step: u64, is_inspect: bool },
        }

        async fn run_case(
            checks: Vec<IndexedNativeSyntaxCheck>,
            mode: MockReply,
        ) -> std::result::Result<(), std::result::Result<PreflightFailure, anyhow::Error>> {
            let origin_url = Url::parse("http://127.0.0.1:9301").unwrap();
            let mut mock = MockPipeCdp::new(origin_url.origin());
            let browser_read = mock.browser_read;
            let mut browser_write = mock.browser_write;
            let server = std::thread::spawn(move || {
                let mut reader = BufReader::new(browser_read);
                let mut buf = Vec::new();
                let send_json = |w: &mut File, val: Value| {
                    let bytes = serde_json::to_vec(&val).unwrap();
                    let _ = w.write_all(&bytes);
                    let _ = w.write_all(b"\0");
                    let _ = w.flush();
                };
                while let Ok(true) =
                    read_bounded_nul_frame(&mut reader, MAX_CDP_FRAME_BYTES, &mut buf)
                {
                    let req: Value = serde_json::from_slice(&buf).unwrap();
                    let id = req["id"].as_u64().unwrap();
                    let method = req["method"].as_str().unwrap();
                    match method {
                        "Target.createBrowserContext" => send_json(
                            &mut browser_write,
                            json!({ "id": id, "result": { "browserContextId": "ctx-pf" } }),
                        ),
                        "Target.createTarget" => send_json(
                            &mut browser_write,
                            json!({ "id": id, "result": { "targetId": "tgt-pf" } }),
                        ),
                        "Target.attachToTarget" => send_json(
                            &mut browser_write,
                            json!({ "id": id, "result": { "sessionId": "sess-pf" } }),
                        ),
                        "Page.enable" | "Network.enable" | "Runtime.enable" => {
                            send_json(&mut browser_write, json!({ "id": id, "result": {} }));
                        }
                        "Runtime.evaluate" => match mode {
                            MockReply::Withhold => {
                                // Intentionally withhold reply until client deadline expires.
                            }
                            MockReply::JsException => send_json(
                                &mut browser_write,
                                json!({
                                    "id": id,
                                    "result": {
                                        "exceptionDetails": { "text": "Uncaught ReferenceError" }
                                    }
                                }),
                            ),
                            MockReply::MalformedNull => send_json(
                                &mut browser_write,
                                json!({ "id": id, "result": { "result": { "value": null } } }),
                            ),
                            MockReply::MalformedNoSyntaxFlag => send_json(
                                &mut browser_write,
                                json!({
                                    "id": id,
                                    "result": { "result": { "value": { "ok": false, "step": 2, "is_inspect": false } } }
                                }),
                            ),
                            MockReply::ConfirmedSyntax { step, is_inspect } => send_json(
                                &mut browser_write,
                                json!({
                                    "id": id,
                                    "result": {
                                        "result": {
                                            "value": {
                                                "ok": false,
                                                "syntax_error": true,
                                                "step": step,
                                                "is_inspect": is_inspect
                                            }
                                        }
                                    }
                                }),
                            ),
                        },
                        "Target.disposeBrowserContext" => {
                            send_json(&mut browser_write, json!({ "id": id, "result": {} }));
                            break;
                        }
                        _ => break,
                    }
                }
            });

            let page = CdpPage::open_isolated(&mock.handle, &origin_url)
                .await
                .unwrap();
            let deadline = tokio::time::Instant::now() + Duration::from_millis(180);
            let res = preflight_native_selectors_on_blank(&page, &checks, deadline).await;
            let _ = page.dispose().await;
            drop(mock.handle);
            server.join().unwrap();
            if let Some(t) = mock.writer_thread.take() {
                let _ = t.join();
            }
            if let Some(t) = mock.reader_thread.take() {
                let _ = t.join();
            }
            res
        }

        let action_only = || {
            vec![IndexedNativeSyntaxCheck {
                step: 3,
                is_inspect: false,
                check: NativeSyntaxCheck::Css {
                    expr: "button".to_owned(),
                },
            }]
        };
        let inspect_only = || {
            vec![IndexedNativeSyntaxCheck {
                step: 4,
                is_inspect: true,
                check: NativeSyntaxCheck::Css {
                    expr: "#out".to_owned(),
                },
            }]
        };
        let action_and_inspect = || {
            vec![
                IndexedNativeSyntaxCheck {
                    step: 3,
                    is_inspect: false,
                    check: NativeSyntaxCheck::Css {
                        expr: "button".to_owned(),
                    },
                },
                IndexedNativeSyntaxCheck {
                    step: 4,
                    is_inspect: true,
                    check: NativeSyntaxCheck::Css {
                        expr: "#out".to_owned(),
                    },
                },
            ]
        };

        // 1. Withheld reply -> ActionTimeout, NEVER InvalidLocator.
        assert_eq!(
            run_case(action_only(), MockReply::Withhold)
                .await
                .unwrap_err()
                .unwrap(),
            PreflightFailure::Criterion {
                step: 1,
                category: CriterionFailureCategory::ActionTimeout,
            }
        );
        // 2. Uncaught eval exception -> EvaluationException, NEVER InvalidLocator.
        assert_eq!(
            run_case(action_only(), MockReply::JsException)
                .await
                .unwrap_err()
                .unwrap(),
            PreflightFailure::Criterion {
                step: 1,
                category: CriterionFailureCategory::EvaluationException,
            }
        );
        // 3. Unexpected/malformed reply shapes, wrong-kind replies, and out-of-range/unsubmitted
        // steps -> DriverError(TransportFailed), NEVER InvalidLocator.
        for (checks, bad) in [
            (action_only(), MockReply::MalformedNull),
            (action_only(), MockReply::MalformedNoSyntaxFlag),
            // Wrong-kind negative: action-only check cannot report inspection failure.
            (
                action_only(),
                MockReply::ConfirmedSyntax {
                    step: 3,
                    is_inspect: true,
                },
            ),
            // Wrong-kind negative: inspect-only check cannot report action failure.
            (
                inspect_only(),
                MockReply::ConfirmedSyntax {
                    step: 4,
                    is_inspect: false,
                },
            ),
            // Out-of-range / unsubmitted step negatives.
            (
                action_and_inspect(),
                MockReply::ConfirmedSyntax {
                    step: 0,
                    is_inspect: false,
                },
            ),
            (
                action_and_inspect(),
                MockReply::ConfirmedSyntax {
                    step: 99,
                    is_inspect: false,
                },
            ),
            (
                action_and_inspect(),
                MockReply::ConfirmedSyntax {
                    step: u64::MAX,
                    is_inspect: true,
                },
            ),
        ] {
            let err = run_case(checks, bad).await.unwrap_err().unwrap_err();
            assert_eq!(
                err.downcast_ref::<DriverError>()
                    .expect("DriverError")
                    .category,
                DriverErrorCategory::TransportFailed
            );
        }
        // 4. Only exact membership of returned (step, is_inspect) in submitted checks maps to
        // InvalidStep / InvalidInspect.
        assert_eq!(
            run_case(
                action_and_inspect(),
                MockReply::ConfirmedSyntax {
                    step: 3,
                    is_inspect: false,
                },
            )
            .await
            .unwrap_err()
            .unwrap(),
            PreflightFailure::InvalidStep(3)
        );
        assert_eq!(
            run_case(
                action_and_inspect(),
                MockReply::ConfirmedSyntax {
                    step: 4,
                    is_inspect: true,
                },
            )
            .await
            .unwrap_err()
            .unwrap(),
            PreflightFailure::InvalidInspect(4)
        );
    }
}
