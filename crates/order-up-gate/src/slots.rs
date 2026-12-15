//! Capacity model: resource-aware sizing, admission policy, and budget-based builder claims.
//!

use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::fs::{File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::os::unix::io::AsRawFd;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result, anyhow, bail};
use serde_json::{Map, Value, json};
use uuid::Uuid;

use crate::history::unix_timestamp_f64;
use crate::watchdog::MAX_TIMEOUT_SECONDS;

/// Default wall-clock cap for `ordinary` lane gates (30 minutes).
pub const DEFAULT_ORDINARY_TIMEOUT_SECONDS: u64 = 30 * 60;
/// Default wall-clock cap for `background` lane gates (30 minutes).
pub const DEFAULT_BACKGROUND_TIMEOUT_SECONDS: u64 = 30 * 60;
/// Default wall-clock cap for `exclusive` lane gates (90 minutes).
pub const DEFAULT_EXCLUSIVE_TIMEOUT_SECONDS: u64 = 90 * 60;
/// Default grace period after a libtest/nextest slow-test warning with no further test
/// progress before `lab-gate` terminates the hung test (5 minutes).
pub const DEFAULT_HUNG_TEST_SECONDS: u64 = 5 * 60;

/// Memory held back from the capacity arithmetic (GiB).
pub const RESERVE_GB: usize = 4;
/// One derived heavy slot's memory budget (GiB).
pub const SLOT_UNIT_GB: usize = 12;
/// One derived heavy slot's CPU width.
pub const SLOT_UNIT_CORES: usize = 8;
/// Cap from the sizing formula.
pub const MAX_SHARDS: usize = 16;

/// Legacy all-or-nothing lock set held shared by pool jobs and exclusively by legacy tools.
pub const LEGACY_LOCKS: [&str; 6] = [
    ".local/state/lab-build/lock",
    "sample-gate/lock",
    "sample-dev/gate.lock",
    "sample-gate/light.lock",
    "sample-dev/cargo.lock",
    "sample-dev/batch.lock",
];

/// Budget ledger directory relative to `$HOME`.
pub const POOL_DIR: &str = ".local/state/lab-build/pool";

/// Default host admission policy path.
pub const POLICY_PATH: &str = "/etc/order-up/gate-policy.toml";

/// Reserve 13 GiB for the OS, Paseo, active agents, and host services.
pub const SHARED_RESERVE_GB: usize = 13;
pub const SHARED_MAX_GB: usize = 18;
pub const SHARED_MAX_JOBS: usize = 18;
pub const MAX_GATES: usize = 3;
pub const SMALL_MEMORY_GB: usize = 4;
pub const SMALL_JOBS: usize = 4;
/// Keep at least 1 GiB for a small check.
pub const BACKGROUND_MEMORY_GB: usize = SHARED_MAX_GB - 1;
pub const BACKGROUND_JOBS: usize = SHARED_MAX_JOBS - SMALL_JOBS;

/// Linux `CLOCK_MONOTONIC` nanoseconds — matches Python's `time.monotonic_ns()`.
pub fn monotonic_ns() -> u64 {
    let mut ts = libc::timespec {
        tv_sec: 0,
        tv_nsec: 0,
    };
    // SAFETY: `clock_gettime` writes to the valid `ts` pointer.
    let rc = unsafe { libc::clock_gettime(libc::CLOCK_MONOTONIC, &mut ts) };
    if rc == 0 && ts.tv_sec >= 0 && ts.tv_nsec >= 0 {
        (ts.tv_sec as u64)
            .saturating_mul(1_000_000_000)
            .saturating_add(ts.tv_nsec as u64)
    } else {
        0
    }
}

/// Acquire a blocking exclusive `flock`, retrying on `EINTR`.
pub fn flock_ex(file: &File) -> std::io::Result<()> {
    let fd = file.as_raw_fd();
    loop {
        // SAFETY: `fd` is an open file descriptor owned by `file`.
        let rc = unsafe { libc::flock(fd, libc::LOCK_EX) };
        if rc == 0 {
            return Ok(());
        }
        let err = std::io::Error::last_os_error();
        if err.kind() != std::io::ErrorKind::Interrupted {
            return Err(err);
        }
    }
}

/// Try to acquire a non-blocking exclusive `flock`. Returns `Ok(true)` if acquired,
/// `Ok(false)` if held by another process (`EWOULDBLOCK` / `EAGAIN`).
pub fn flock_ex_nb(file: &File) -> std::io::Result<bool> {
    flock_nb(file, libc::LOCK_EX)
}

/// Try to acquire a non-blocking shared `flock`.
pub fn flock_sh_nb(file: &File) -> std::io::Result<bool> {
    flock_nb(file, libc::LOCK_SH)
}

fn flock_nb(file: &File, mode: libc::c_int) -> std::io::Result<bool> {
    let fd = file.as_raw_fd();
    loop {
        // SAFETY: `fd` is an open file descriptor owned by `file`.
        let rc = unsafe { libc::flock(fd, mode | libc::LOCK_NB) };
        if rc == 0 {
            return Ok(true);
        }
        let err = std::io::Error::last_os_error();
        if err.kind() == std::io::ErrorKind::Interrupted {
            continue;
        }
        if err.kind() == std::io::ErrorKind::WouldBlock {
            return Ok(false);
        }
        return Err(err);
    }
}

/// Release a `flock`.
pub fn flock_un(file: &File) -> std::io::Result<()> {
    let fd = file.as_raw_fd();
    // SAFETY: `fd` is an open file descriptor owned by `file`.
    let rc = unsafe { libc::flock(fd, libc::LOCK_UN) };
    if rc == 0 {
        Ok(())
    } else {
        Err(std::io::Error::last_os_error())
    }
}

/// Python `fnmatch.fnmatchcase` glob matcher (`*`, `?`, `[seq]`, `[!seq]`).
pub fn fnmatchcase(text: &str, pattern: &str) -> bool {
    let t: Vec<char> = text.chars().collect();
    let p: Vec<char> = pattern.chars().collect();
    let mut memo: Vec<Vec<Option<bool>>> = vec![vec![None; p.len() + 1]; t.len() + 1];
    fnmatch_inner(&t, &p, 0, 0, &mut memo)
}

fn fnmatch_inner(
    t: &[char],
    p: &[char],
    ti: usize,
    pi: usize,
    memo: &mut [Vec<Option<bool>>],
) -> bool {
    if let Some(cached) = memo[ti][pi] {
        return cached;
    }
    let result = if pi == p.len() {
        ti == t.len()
    } else {
        match p[pi] {
            '*' => {
                let mut next_pi = pi + 1;
                while next_pi < p.len() && p[next_pi] == '*' {
                    next_pi += 1;
                }
                fnmatch_inner(t, p, ti, next_pi, memo)
                    || (ti < t.len() && fnmatch_inner(t, p, ti + 1, pi, memo))
            }
            '?' => ti < t.len() && fnmatch_inner(t, p, ti + 1, pi + 1, memo),
            '[' => {
                if let Some((end_idx, negate, spec)) = parse_bracket_class(p, pi) {
                    if ti < t.len() {
                        let matched = char_in_class(t[ti], spec);
                        let ok = if negate { !matched } else { matched };
                        ok && fnmatch_inner(t, p, ti + 1, end_idx + 1, memo)
                    } else {
                        false
                    }
                } else {
                    // Unclosed '[' matches a literal '[' in Python fnmatch.
                    ti < t.len() && t[ti] == '[' && fnmatch_inner(t, p, ti + 1, pi + 1, memo)
                }
            }
            ch => ti < t.len() && t[ti] == ch && fnmatch_inner(t, p, ti + 1, pi + 1, memo),
        }
    };
    memo[ti][pi] = Some(result);
    result
}

fn parse_bracket_class(p: &[char], start: usize) -> Option<(usize, bool, &[char])> {
    let mut j = start + 1;
    let negate = if j < p.len() && p[j] == '!' {
        j += 1;
        true
    } else {
        false
    };
    let spec_start = j;
    if j < p.len() && p[j] == ']' {
        j += 1;
    }
    while j < p.len() && p[j] != ']' {
        j += 1;
    }
    if j < p.len() {
        Some((j, negate, &p[spec_start..j]))
    } else {
        None
    }
}

fn char_in_class(c: char, spec: &[char]) -> bool {
    let mut i = 0;
    while i < spec.len() {
        if i + 2 < spec.len() && spec[i + 1] == '-' {
            let lo = spec[i];
            let hi = spec[i + 2];
            if lo <= c && c <= hi {
                return true;
            }
            i += 3;
        } else {
            if spec[i] == c {
                return true;
            }
            i += 1;
        }
    }
    false
}

/// Wall-clock and hung-test watchdog defaults from `/etc/order-up/gate-policy.toml`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TimeoutPolicy {
    pub ordinary_seconds: u64,
    pub background_seconds: u64,
    pub exclusive_seconds: u64,
    /// Grace seconds after a slow-test warning with no progress; `0` disables the watchdog.
    pub hung_test_seconds: u64,
}

impl Default for TimeoutPolicy {
    fn default() -> Self {
        Self {
            ordinary_seconds: DEFAULT_ORDINARY_TIMEOUT_SECONDS,
            background_seconds: DEFAULT_BACKGROUND_TIMEOUT_SECONDS,
            exclusive_seconds: DEFAULT_EXCLUSIVE_TIMEOUT_SECONDS,
            hung_test_seconds: DEFAULT_HUNG_TEST_SECONDS,
        }
    }
}

/// One admission class from `/etc/order-up/gate-policy.toml`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GateClass {
    pub priority: i64,
    pub bumpable: bool,
    pub bumps: Vec<String>,
    pub units: Vec<String>,
    pub max_runtime_seconds: Option<u64>,
}

/// One `[[match]]` rule from `/etc/order-up/gate-policy.toml`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MatchRule {
    pub class: String,
    pub project: Option<String>,
    pub command: Option<String>,
    pub unit: Option<String>,
}

mod backfill;
pub use backfill::Backfill;

/// Validated gate admission policy.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GatePolicy {
    pub default_class: String,
    pub classes: BTreeMap<String, GateClass>,
    pub rules: Vec<MatchRule>,
    pub timeouts: TimeoutPolicy,
    pub backfill: Backfill,
}

impl GatePolicy {
    pub fn default_policy() -> Self {
        let mut classes = BTreeMap::new();
        classes.insert(
            "normal".to_string(),
            GateClass {
                priority: 0,
                bumpable: false,
                bumps: Vec::new(),
                units: Vec::new(),
                max_runtime_seconds: None,
            },
        );
        Self {
            default_class: "normal".to_string(),
            classes,
            rules: Vec::new(),
            timeouts: TimeoutPolicy::default(),
            backfill: Backfill::default(),
        }
    }

    pub fn default_priority(&self) -> i64 {
        self.classes
            .get(&self.default_class)
            .map_or(0, |c| c.priority)
    }

    /// Resolve the default wall-clock runtime cap for `(class, lane)`.
    /// Class `max_runtime_seconds` takes precedence over the lane default.
    pub fn runtime_limit_seconds(&self, class: &str, lane: &str) -> u64 {
        if let Some(limit) = self.classes.get(class).and_then(|c| c.max_runtime_seconds) {
            return limit;
        }
        match lane {
            "ordinary" => self.timeouts.ordinary_seconds,
            "background" => self.timeouts.background_seconds,
            _ => self.timeouts.exclusive_seconds,
        }
    }

    /// Resolve effective runtime limit with an optional CLI `--timeout` override.
    /// If the matched class declares `max_runtime_seconds`, it acts as an upper ceiling.
    pub fn resolve_runtime_limit_seconds(
        &self,
        class: &str,
        lane: &str,
        requested: Option<u64>,
    ) -> u64 {
        let class_cap = self.classes.get(class).and_then(|c| c.max_runtime_seconds);
        match (requested, class_cap) {
            (Some(req), Some(cap)) => req.min(cap),
            (Some(req), None) => req,
            (None, _) => self.runtime_limit_seconds(class, lane),
        }
    }

    /// Resolve the hung-test grace period (`None` when disabled with `0`).
    pub fn hung_test_seconds(&self) -> Option<u64> {
        (self.timeouts.hung_test_seconds > 0).then_some(self.timeouts.hung_test_seconds)
    }
}

/// Classified admission attributes attached to tickets and claims.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Classification {
    pub class: String,
    pub priority: i64,
    pub bumpable: bool,
    pub bumps: Vec<String>,
}

impl Classification {
    pub fn to_json_map(&self) -> Map<String, Value> {
        let mut map = Map::new();
        map.insert("class".to_string(), Value::String(self.class.clone()));
        map.insert("priority".to_string(), json!(self.priority));
        map.insert("bumpable".to_string(), Value::Bool(self.bumpable));
        map.insert("bumps".to_string(), json!(self.bumps));
        map
    }
}

/// Validate a parsed TOML gate policy and fill in defaults.
pub fn validate_policy(raw: &toml::Value) -> Result<GatePolicy> {
    let Some(root) = raw.as_table() else {
        bail!("The gate policy needs at least one [classes.NAME] table");
    };
    let Some(raw_classes) = root.get("classes").and_then(toml::Value::as_table) else {
        bail!("The gate policy needs at least one [classes.NAME] table");
    };
    if raw_classes.is_empty() {
        bail!("The gate policy needs at least one [classes.NAME] table");
    }

    let mut classes = BTreeMap::new();
    for (name, val) in raw_classes {
        let Some(entry) = val.as_table() else {
            bail!("Gate class {name} needs an integer priority");
        };
        let Some(priority) = entry.get("priority").and_then(toml::Value::as_integer) else {
            bail!("Gate class {name} needs an integer priority");
        };
        let mut unknown: Vec<&str> = entry
            .keys()
            .map(String::as_str)
            .filter(|k| {
                !matches!(
                    *k,
                    "priority" | "bumpable" | "bumps" | "units" | "max_runtime_seconds"
                )
            })
            .collect();
        unknown.sort_unstable();
        if !unknown.is_empty() {
            bail!("Gate class {name} has unknown keys: {}", unknown.join(", "));
        }
        let max_runtime_seconds = match entry.get("max_runtime_seconds") {
            None => None,
            Some(v) => Some(parse_timeout_setting(
                v,
                &format!("Gate class {name} max_runtime_seconds"),
                false,
            )?),
        };
        let bumpable = match entry.get("bumpable") {
            None => false,
            Some(toml::Value::Boolean(b)) => *b,
            Some(_) => {
                bail!(
                    "Gate class {name}: bumpable is a boolean; bumps and units are lists of names"
                )
            }
        };
        let bumps = parse_string_list(entry.get("bumps"), false).ok_or_else(|| {
            anyhow!("Gate class {name}: bumpable is a boolean; bumps and units are lists of names")
        })?;
        let units = parse_string_list(entry.get("units"), true).ok_or_else(|| {
            anyhow!("Gate class {name}: bumpable is a boolean; bumps and units are lists of names")
        })?;
        classes.insert(
            name.clone(),
            GateClass {
                priority,
                bumpable,
                bumps,
                units,
                max_runtime_seconds,
            },
        );
    }

    for (name, entry) in &classes {
        for target in &entry.bumps {
            let Some(target_cls) = classes.get(target) else {
                bail!("Gate class {name} bumps unknown class {target}");
            };
            if !target_cls.bumpable {
                bail!("Gate class {name} bumps {target}, which is not bumpable");
            }
            if target_cls.priority >= entry.priority {
                bail!("Gate class {name} may only bump classes of lower priority");
            }
        }
    }

    let default_class = match root.get("default_class") {
        None => "normal".to_string(),
        Some(toml::Value::String(s)) => s.clone(),
        Some(_) => bail!("default_class must name a class open to every caller"),
    };
    let Some(default_entry) = classes.get(&default_class) else {
        bail!("default_class must name a class open to every caller");
    };
    if !default_entry.units.is_empty() {
        bail!("default_class must name a class open to every caller");
    }

    let mut rules = Vec::new();
    if let Some(raw_match) = root.get("match") {
        let Some(arr) = raw_match.as_array() else {
            bail!("match must be a list of [[match]] tables");
        };
        for item in arr {
            let Some(table) = item.as_table() else {
                bail!(
                    "Each [[match]] names a known class and at least one of project, command, unit"
                );
            };
            let class_name = table
                .get("class")
                .and_then(toml::Value::as_str)
                .filter(|c| classes.contains_key(*c));
            let Some(class_name) = class_name else {
                bail!(
                    "Each [[match]] names a known class and at least one of project, command, unit"
                );
            };
            let mut has_matcher = false;
            for (k, v) in table {
                if !matches!(k.as_str(), "class" | "project" | "command" | "unit") || !v.is_str() {
                    bail!(
                        "Each [[match]] names a known class and at least one of project, command, unit"
                    );
                }
                if k != "class" {
                    has_matcher = true;
                }
            }
            if !has_matcher {
                bail!(
                    "Each [[match]] names a known class and at least one of project, command, unit"
                );
            }
            rules.push(MatchRule {
                class: class_name.to_string(),
                project: table
                    .get("project")
                    .and_then(toml::Value::as_str)
                    .map(str::to_string),
                command: table
                    .get("command")
                    .and_then(toml::Value::as_str)
                    .map(str::to_string),
                unit: table
                    .get("unit")
                    .and_then(toml::Value::as_str)
                    .map(str::to_string),
            });
        }
    }

    let timeouts = parse_timeout_policy(root.get("timeouts"))?;

    Ok(GatePolicy {
        default_class,
        classes,
        rules,
        timeouts,
        backfill: root
            .get("backfill")
            .cloned()
            .map(toml::Value::try_into)
            .transpose()?
            .unwrap_or_default(),
    })
}

fn parse_timeout_setting(val: &toml::Value, label: &str, allow_zero: bool) -> Result<u64> {
    let Some(raw) = val.as_integer() else {
        bail!("{label} must be an integer number of seconds");
    };
    let min = if allow_zero { 0 } else { 1 };
    if raw < min || raw as u64 > MAX_TIMEOUT_SECONDS {
        bail!("{label} must be between {min} and {MAX_TIMEOUT_SECONDS} seconds (got {raw})");
    }
    Ok(raw as u64)
}

fn parse_timeout_policy(raw: Option<&toml::Value>) -> Result<TimeoutPolicy> {
    let mut policy = TimeoutPolicy::default();
    let Some(val) = raw else {
        return Ok(policy);
    };
    let Some(table) = val.as_table() else {
        bail!("[timeouts] must be a TOML table");
    };
    let mut unknown: Vec<&str> = table
        .keys()
        .map(String::as_str)
        .filter(|k| {
            !matches!(
                *k,
                "ordinary_seconds"
                    | "background_seconds"
                    | "exclusive_seconds"
                    | "hung_test_seconds"
            )
        })
        .collect();
    unknown.sort_unstable();
    if !unknown.is_empty() {
        bail!("[timeouts] has unknown keys: {}", unknown.join(", "));
    }
    if let Some(v) = table.get("ordinary_seconds") {
        policy.ordinary_seconds = parse_timeout_setting(v, "[timeouts].ordinary_seconds", false)?;
    }
    if let Some(v) = table.get("background_seconds") {
        policy.background_seconds =
            parse_timeout_setting(v, "[timeouts].background_seconds", false)?;
    }
    if let Some(v) = table.get("exclusive_seconds") {
        policy.exclusive_seconds = parse_timeout_setting(v, "[timeouts].exclusive_seconds", false)?;
    }
    if let Some(v) = table.get("hung_test_seconds") {
        policy.hung_test_seconds = parse_timeout_setting(v, "[timeouts].hung_test_seconds", true)?;
    }
    Ok(policy)
}

fn parse_string_list(val: Option<&toml::Value>, require_non_empty: bool) -> Option<Vec<String>> {
    match val {
        None => Some(Vec::new()),
        Some(toml::Value::Array(items)) => {
            let mut out = Vec::with_capacity(items.len());
            for item in items {
                let s = item.as_str()?;
                if require_non_empty && s.is_empty() {
                    return None;
                }
                out.push(s.to_string());
            }
            Some(out)
        }
        Some(_) => None,
    }
}

/// Read the host's gate policy (`path`, else `$ORDER_UP_GATE_POLICY`, else `POLICY_PATH`).
pub fn load_policy(path: Option<&Path>, strict: bool) -> Result<GatePolicy> {
    let resolved = match path {
        Some(p) => p.to_path_buf(),
        None => match std::env::var("ORDER_UP_GATE_POLICY")
            .ok()
            .filter(|v| !v.is_empty())
        {
            Some(env_path) => PathBuf::from(env_path),
            None => PathBuf::from(POLICY_PATH),
        },
    };
    let text = match std::fs::read_to_string(&resolved) {
        Ok(content) => content,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
            if strict {
                return Err(err).with_context(|| format!("reading {}", resolved.display()));
            }
            return Ok(GatePolicy::default_policy());
        }
        Err(err) => {
            if strict {
                bail!("{}: {err}", resolved.display());
            }
            eprintln!(
                "lab-gate: ignoring the gate policy in {}: {err}",
                resolved.display()
            );
            return Ok(GatePolicy::default_policy());
        }
    };
    let parsed: Result<GatePolicy> = toml::from_str::<toml::Value>(&text)
        .map_err(|e| anyhow!("{e}"))
        .and_then(|val| validate_policy(&val));
    match parsed {
        Ok(policy) => Ok(policy),
        Err(error) => {
            if strict {
                bail!("{}: {error}", resolved.display());
            }
            eprintln!(
                "lab-gate: ignoring the gate policy in {}: {error}",
                resolved.display()
            );
            Ok(GatePolicy::default_policy())
        }
    }
}

/// Choose a request's class: requested flag, else first matching rule, else default.
pub fn classify(
    policy: &GatePolicy,
    project: &str,
    command: &[String],
    unit: Option<&str>,
    requested: Option<&str>,
) -> Result<Classification> {
    let allowed = |name: &str| -> bool {
        let units = &policy.classes[name].units;
        units.is_empty()
            || unit.is_some_and(|u| units.iter().any(|pattern| fnmatchcase(u, pattern)))
    };

    let name = if let Some(req) = requested {
        if !policy.classes.contains_key(req) {
            bail!("Unknown gate class {req}");
        }
        if !allowed(req) {
            bail!("Gate class {req} is limited to other systemd units");
        }
        req.to_string()
    } else {
        let joined_command = command.join(" ");
        let matched = policy.rules.iter().find(|rule| {
            let proj_ok = rule
                .project
                .as_deref()
                .is_none_or(|pat| fnmatchcase(project, pat));
            let cmd_ok = rule
                .command
                .as_deref()
                .is_none_or(|pat| fnmatchcase(&joined_command, pat));
            let unit_ok = rule
                .unit
                .as_deref()
                .is_none_or(|pat| unit.is_some_and(|u| fnmatchcase(u, pat)));
            proj_ok && cmd_ok && unit_ok && allowed(&rule.class)
        });
        matched
            .map(|r| r.class.clone())
            .unwrap_or_else(|| policy.default_class.clone())
    };

    let entry = &policy.classes[&name];
    Ok(Classification {
        class: name,
        priority: entry.priority,
        bumpable: entry.bumpable,
        bumps: entry.bumps.clone(),
    })
}

/// Path to the bump marker file asking `owner` to yield its claim.
pub fn bump_marker(home: &Path, owner: &str) -> PathBuf {
    home.join(POOL_DIR).join(format!("bump-{owner}.json"))
}

/// Outcome of an admission attempt.
#[derive(Debug)]
pub enum AdmitError {
    /// Capacity, conflict, or queue turn blocked admission (`BlockingIOError`).
    Blocked(String),
    Shadow(Option<u64>),
    /// Bumpable running work was asked to yield (`BumpRequested`).
    BumpRequested(String),
    /// Unrecoverable error (`RuntimeError` / `ValueError` / `OSError`).
    Fatal(anyhow::Error),
}

impl std::fmt::Display for AdmitError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Blocked(msg) | Self::BumpRequested(msg) => f.write_str(msg),
            Self::Shadow(_) => f.write_str("Shadow backfill candidate"),
            Self::Fatal(err) => write!(f, "{err}"),
        }
    }
}

impl std::error::Error for AdmitError {}

/// One ordered, flock-owned wait ticket held across admission retries.
pub struct GateRequestGuard {
    path: PathBuf,
    _file: File,
}

impl GateRequestGuard {
    pub fn path(&self) -> &Path {
        &self.path
    }

    pub fn file_name(&self) -> String {
        self.path
            .file_name()
            .map(|n| n.to_string_lossy().into_owned())
            .unwrap_or_default()
    }
}

impl Drop for GateRequestGuard {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.path);
        let _ = std::fs::remove_file(self.path.with_extension("passed"));
    }
}

/// Register a flocked wait ticket under `pool.lock`.
pub fn gate_request(
    home: &Path,
    project: &str,
    admission: Option<&Map<String, Value>>,
    order: Option<u64>,
) -> Result<GateRequestGuard> {
    let directory = home.join(POOL_DIR);
    std::fs::create_dir_all(&directory)?;
    let mutex = OpenOptions::new()
        .create(true)
        .append(true)
        .open(directory.join("pool.lock"))?;
    flock_ex(&mutex)?;

    let now = monotonic_ns();
    let ticket_path = directory.join(format!("wait-{now:020}-{}.json", Uuid::new_v4().simple()));
    let mut handle = OpenOptions::new()
        .create_new(true)
        .read(true)
        .write(true)
        .open(&ticket_path)?;
    if !flock_ex_nb(&handle)? {
        let _ = std::fs::remove_file(&ticket_path);
        bail!("Could not lock newly created wait ticket");
    }

    let mut payload = admission.cloned().unwrap_or_default();
    payload.insert("project".to_string(), Value::String(project.to_string()));
    payload.insert("queued_at".to_string(), json!(unix_timestamp_f64()));
    payload.insert("order".to_string(), json!(order.unwrap_or(now)));

    let write_res = (|| -> Result<()> {
        let text = serde_json::to_string(&Value::Object(payload))?;
        handle.write_all(text.as_bytes())?;
        handle.flush()?;
        Ok(())
    })();
    if let Err(err) = write_res {
        let _ = std::fs::remove_file(&ticket_path);
        return Err(err);
    }

    drop(mutex);
    Ok(GateRequestGuard {
        path: ticket_path,
        _file: handle,
    })
}

fn str_field<'a>(obj: &'a Map<String, Value>, key: &str) -> Option<&'a str> {
    obj.get(key).and_then(Value::as_str)
}

fn usize_field(obj: &Map<String, Value>, key: &str) -> usize {
    obj.get(key)
        .and_then(|v| {
            v.as_u64()
                .or_else(|| v.as_i64().filter(|&n| n >= 0).map(|n| n as u64))
        })
        .unwrap_or(0) as usize
}

fn locks_set(obj: &Map<String, Value>) -> HashSet<&str> {
    obj.get("locks")
        .and_then(Value::as_array)
        .map(|arr| arr.iter().filter_map(Value::as_str).collect())
        .unwrap_or_default()
}

/// Old callers retain repository exclusion; isolated callers lock their files.
pub fn conflicts(left: &Map<String, Value>, right: &Map<String, Value>) -> bool {
    let left_locks = locks_set(left);
    let right_locks = locks_set(right);
    if let (Some(lp), Some(rp)) = (str_field(left, "project"), str_field(right, "project"))
        && lp == rp
        && (left_locks.is_empty() || right_locks.is_empty())
    {
        return true;
    }
    !left_locks.is_disjoint(&right_locks)
}

pub fn small_request(request: &Map<String, Value>) -> bool {
    let mem = usize_field(request, "mem_gb");
    let jobs = usize_field(request, "jobs");
    str_field(request, "lane") == Some("ordinary")
        && mem > 0
        && mem <= SMALL_MEMORY_GB
        && jobs > 0
        && jobs <= SMALL_JOBS
}

pub fn fits_shared(request: &Map<String, Value>, active: &[Map<String, Value>]) -> bool {
    let lane = str_field(request, "lane").unwrap_or("exclusive");
    if lane == "exclusive" || active.len() >= MAX_GATES {
        return false;
    }
    let has_background = active
        .iter()
        .any(|item| str_field(item, "lane") == Some("background"));
    if lane == "background" && has_background {
        return false;
    }
    if lane == "ordinary" && has_background && !small_request(request) {
        return false;
    }
    let active_mem: usize = active.iter().map(|i| usize_field(i, "mem_gb")).sum();
    let active_jobs: usize = active.iter().map(|i| usize_field(i, "jobs")).sum();
    active_mem + usize_field(request, "mem_gb") <= SHARED_MAX_GB
        && active_jobs + usize_field(request, "jobs") <= SHARED_MAX_JOBS
}

fn sorted_matching_files(directory: &Path, prefix: &str, suffix: &str) -> Vec<PathBuf> {
    let Ok(entries) = std::fs::read_dir(directory) else {
        return Vec::new();
    };
    let mut paths: Vec<PathBuf> = entries
        .filter_map(Result::ok)
        .map(|e| e.path())
        .filter(|p| {
            p.file_name()
                .and_then(|n| n.to_str())
                .is_some_and(|name| name.starts_with(prefix) && name.ends_with(suffix))
        })
        .collect();
    paths.sort();
    paths
}

/// Live wait tickets as `(path, ticket)`; tickets whose waiter died are removed.
pub fn waiting(directory: &Path) -> Vec<(PathBuf, Map<String, Value>)> {
    let mut tickets = Vec::new();
    for path in sorted_matching_files(directory, "wait-", ".json") {
        let mut probe = match OpenOptions::new().read(true).write(true).open(&path) {
            Ok(f) => f,
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => continue,
            Err(_) => continue,
        };
        match flock_ex_nb(&probe) {
            Ok(false) => {
                let mut content = String::new();
                if probe.read_to_string(&mut content).is_ok()
                    && let Ok(Value::Object(map)) = serde_json::from_str::<Value>(&content)
                {
                    tickets.push((path, map));
                }
            }
            Ok(true) => {
                let _ = std::fs::remove_file(&path);
                let _ = std::fs::remove_file(path.with_extension("passed"));
            }
            Err(_) => {}
        }
    }
    tickets
}

/// Queue position: higher priority first (`-priority`), then original arrival order.
pub fn turn(
    path: Option<&Path>,
    ticket: &Map<String, Value>,
    default_priority: i64,
) -> (i64, u128) {
    let priority = ticket
        .get("priority")
        .and_then(Value::as_i64)
        .unwrap_or(default_priority);
    let order = ticket
        .get("order")
        .and_then(|v| v.as_u64().map(u128::from))
        .unwrap_or_else(|| {
            path.and_then(|p| p.file_name()?.to_str())
                .and_then(|name| name.split('-').nth(1))
                .and_then(|s| s.parse::<u128>().ok())
                .unwrap_or(u128::MAX)
        });
    (priority.saturating_neg(), order)
}

/// Priority order, FIFO within a priority, with a reserved small-job lane beside one
/// bounded background job.
pub fn check_turn(
    directory: &Path,
    request: Option<&Path>,
    active: &[Map<String, Value>],
    current: &Map<String, Value>,
    default_priority: i64,
) -> std::result::Result<(), AdmitError> {
    let background_active = active
        .iter()
        .any(|item| str_field(item, "lane") == Some("background"));
    let mut passed_background = false;
    let tickets = waiting(directory);
    let mine = match request {
        None => turn(None, current, default_priority),
        Some(req_path) => {
            let own = tickets.iter().find(|(p, _)| p == req_path);
            let Some((_, own_ticket)) = own else {
                return Err(AdmitError::Fatal(anyhow!(
                    "Gate request is no longer registered"
                )));
            };
            turn(Some(req_path), own_ticket, default_priority)
        }
    };

    type AheadEntry<'a> = ((i64, u128), String, &'a Map<String, Value>);
    let mut ahead: Vec<AheadEntry<'_>> = tickets
        .iter()
        .filter(|(p, _)| request != Some(p.as_path()))
        .map(|(p, t)| {
            let name = p
                .file_name()
                .map(|n| n.to_string_lossy().into_owned())
                .unwrap_or_default();
            (turn(Some(p), t, default_priority), name, t)
        })
        .collect();
    ahead.sort_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.cmp(&b.1)));

    for (position, _, queued) in ahead {
        if position >= mine {
            break;
        }
        if active.iter().any(|item| conflicts(queued, item)) {
            if !conflicts(current, queued) || (small_request(current) && background_active) {
                continue;
            }
            return Err(AdmitError::Blocked(
                "An older request is waiting for these shared build resources".to_string(),
            ));
        }
        if small_request(current) {
            if str_field(queued, "lane") == Some("background") {
                if !background_active && conflicts(current, queued) {
                    return Err(AdmitError::Blocked(
                        "The older background request needs these build resources".to_string(),
                    ));
                }
                if !background_active && active.len() + 1 < MAX_GATES {
                    let mut with_current = active.to_vec();
                    with_current.push(current.clone());
                    if !fits_shared(queued, &with_current) {
                        return Err(AdmitError::Blocked(
                            "The older background request needs the remaining capacity".to_string(),
                        ));
                    }
                }
                passed_background = true;
                continue;
            }
            if background_active && !fits_shared(queued, active) {
                continue;
            }
        }
        return Err(AdmitError::Blocked(
            "An older gate request is waiting for capacity".to_string(),
        ));
    }
    if passed_background && active.len() + 1 >= MAX_GATES && !background_active {
        return Err(AdmitError::Blocked(
            "One slot is reserved for the older background request".to_string(),
        ));
    }
    Ok(())
}

/// Parse host `(cores, mem_total_gb)` from `/proc/meminfo` and `/proc/cpuinfo` content.
pub fn host_resources_from_proc(meminfo: &str, cpuinfo: &str) -> (usize, usize) {
    let mut mem_kb: u64 = 0;
    for line in meminfo.lines() {
        if line.starts_with("MemTotal:") {
            if let Some(val) = line.split_whitespace().nth(1).and_then(|s| s.parse().ok()) {
                mem_kb = val;
            }
            break;
        }
    }
    let cores = cpuinfo
        .lines()
        .filter(|line| line.starts_with("processor"))
        .count();
    (cores.max(1), (mem_kb / (1024 * 1024)) as usize)
}

/// Return this worker's host shape as `(cores, mem_total_gb)`.
///
/// Queries the host's online CPU count rather than `std::thread::available_parallelism()`,
/// because the `--worker` systemd unit runs under a per-gate `CPUQuota` that would
/// otherwise clamp `available_parallelism()` to a single job's width.
pub fn host_resources() -> (usize, usize) {
    // SAFETY: `sysconf(_SC_NPROCESSORS_ONLN)` has no pointer arguments and is thread-safe.
    let sysconf_cores = unsafe { libc::sysconf(libc::_SC_NPROCESSORS_ONLN) };
    let meminfo = std::fs::read_to_string("/proc/meminfo").unwrap_or_default();
    let cpuinfo = if sysconf_cores > 0 {
        String::new()
    } else {
        std::fs::read_to_string("/proc/cpuinfo").unwrap_or_default()
    };
    let (proc_cores, mem_gb) = host_resources_from_proc(&meminfo, &cpuinfo);
    let parsed_proc_cores = cpuinfo
        .lines()
        .filter(|line| line.starts_with("processor"))
        .count();
    let cores = if sysconf_cores > 0 {
        sysconf_cores as usize
    } else if parsed_proc_cores > 0 {
        proc_cores
    } else {
        std::thread::available_parallelism()
            .map(std::num::NonZeroUsize::get)
            .unwrap_or(1)
    };
    (cores.max(1), mem_gb)
}

/// The worker's claimable pool: `(usable_mem_gb, jobs)`.
pub fn pool_budget(cores: usize, mem_total_gb: usize, reserve_gb: usize) -> (usize, usize) {
    (mem_total_gb.saturating_sub(reserve_gb).max(1), cores.max(1))
}

/// Derived view: how many uniform heavy lanes the pool holds.
pub fn slots_total(cores: usize, mem_total_gb: usize, reserve_gb: usize) -> usize {
    let by_memory = mem_total_gb.saturating_sub(reserve_gb) / SLOT_UNIT_GB;
    let by_cores = cores / SLOT_UNIT_CORES;
    by_memory.min(by_cores).max(1)
}

/// Stage resource contract passed to sizing and admission.
#[derive(Debug, Clone, Default)]
pub struct StageContract {
    pub mem_per_shard_gb: Option<usize>,
    pub jobs_per_shard: Option<usize>,
    pub shardable: bool,
    pub shard_blocked_by: bool,
    pub exclusive: bool,
}

/// Shape a run's budget request from the free pool: `(n_shards, mem_gb, jobs)`.
pub fn shape_request(
    stage: &StageContract,
    free_mem: usize,
    free_jobs: usize,
    pool_mem: usize,
    pool_jobs: usize,
) -> std::result::Result<(usize, usize, usize), AdmitError> {
    let Some(mem_per_shard) = stage.mem_per_shard_gb else {
        if (free_mem, free_jobs) != (pool_mem, pool_jobs) {
            return Err(AdmitError::Blocked(
                "A run without a contract needs the whole pool".to_string(),
            ));
        }
        return Ok((1, pool_mem, pool_jobs));
    };
    let jobs_each = stage
        .jobs_per_shard
        .unwrap_or(SLOT_UNIT_CORES)
        .min(pool_jobs);
    if stage.shardable && !stage.shard_blocked_by {
        let fit = (free_jobs / jobs_each.max(1)).min(free_mem / mem_per_shard.max(1));
        if fit >= 1 {
            let shards = fit.min(MAX_SHARDS);
            return Ok((shards, shards * mem_per_shard, shards * jobs_each));
        }
    } else if mem_per_shard <= free_mem && jobs_each <= free_jobs {
        return Ok((1, mem_per_shard, jobs_each));
    }
    if (free_mem, free_jobs) == (pool_mem, pool_jobs) {
        return Ok((1, pool_mem, pool_jobs));
    }
    Err(AdmitError::Blocked(
        "The capacity pool cannot fit this run now".to_string(),
    ))
}

/// RAII guard holding all legacy lock files (shared or exclusive).
pub struct LegacyLocksGuard {
    handles: Vec<File>,
}

impl Drop for LegacyLocksGuard {
    fn drop(&mut self) {
        while let Some(handle) = self.handles.pop() {
            // Explicitly unlock before closing so a sibling thread's concurrent
            // fork-before-exec cannot briefly keep the flock alive on a dup'd fd.
            let _ = flock_un(&handle);
            drop(handle);
        }
    }
}

/// Acquire all legacy lock files non-blocking; release everything if any fails.
pub fn acquire_legacy_locks(
    home: &Path,
    shared: bool,
) -> std::result::Result<LegacyLocksGuard, AdmitError> {
    let mut guard = LegacyLocksGuard {
        handles: Vec::with_capacity(LEGACY_LOCKS.len()),
    };
    for rel in LEGACY_LOCKS {
        let target = home.join(rel);
        if let Some(parent) = target.parent()
            && let Err(err) = std::fs::create_dir_all(parent)
        {
            return Err(AdmitError::Fatal(err.into()));
        }
        let handle = match OpenOptions::new().create(true).append(true).open(&target) {
            Ok(f) => f,
            Err(err) => return Err(AdmitError::Fatal(err.into())),
        };
        let acquired = if shared {
            flock_sh_nb(&handle)
        } else {
            flock_ex_nb(&handle)
        };
        match acquired {
            Ok(true) => guard.handles.push(handle),
            Ok(false) => {
                return Err(AdmitError::Blocked(format!(
                    "Legacy build lock is held: {}",
                    target.display()
                )));
            }
            Err(err) => return Err(AdmitError::Fatal(err.into())),
        }
    }
    Ok(guard)
}

/// RAII guard for an active budget claim in the shared pool ledger.
pub struct GateBudgetGuard {
    claim_path: PathBuf,
    _claim_file: File,
    _legacy: LegacyLocksGuard,
    pub shape: (usize, usize, usize),
    pub backfilled: bool,
    pub window_secs: Option<u64>,
}

impl Drop for GateBudgetGuard {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.claim_path);
        let _ = flock_un(&self._claim_file);
    }
}

/// Describe a resource request for both wait tickets and active claims.
pub fn gate_admission(
    stage: &StageContract,
    ordinary: bool,
    background: bool,
    resources: Option<(usize, usize)>,
    lock_keys: &[String],
) -> Result<Map<String, Value>> {
    let (cores, total) = resources.unwrap_or_else(host_resources);
    let memory = stage.mem_per_shard_gb;
    let jobs = stage.jobs_per_shard.unwrap_or(SLOT_UNIT_CORES);
    if let Some(m) = memory
        && m < 1
    {
        bail!("Gate memory must be a positive integer in GiB");
    }
    if jobs < 1 {
        bail!("Gate jobs must be a positive integer");
    }
    let shared_avail = total.saturating_sub(SHARED_RESERVE_GB);
    let shared = SHARED_MAX_GB.min(shared_avail);
    let lane = if background {
        let Some(mem) = memory else {
            bail!(
                "Background work requires a measured budget of at most {BACKGROUND_MEMORY_GB} GiB and {BACKGROUND_JOBS} jobs on a shared-capable host"
            );
        };
        if stage.exclusive
            || stage.shardable
            || mem > BACKGROUND_MEMORY_GB
            || jobs > BACKGROUND_JOBS
            || shared < SHARED_MAX_GB
            || cores < SHARED_MAX_JOBS
        {
            bail!(
                "Background work requires a measured budget of at most {BACKGROUND_MEMORY_GB} GiB and {BACKGROUND_JOBS} jobs on a shared-capable host"
            );
        }
        "background"
    } else if ordinary
        && !stage.shardable
        && !stage.exclusive
        && let Some(mem) = memory
        && mem <= shared
    {
        "ordinary"
    } else {
        "exclusive"
    };

    let (mem, cpu) = if lane == "exclusive" {
        pool_budget(cores, total, RESERVE_GB)
    } else {
        (memory.unwrap(), jobs.min(cores).min(SHARED_MAX_JOBS))
    };

    let sorted_locks: BTreeSet<&String> = lock_keys.iter().collect();
    let locks_vec: Vec<Value> = sorted_locks
        .into_iter()
        .map(|s| Value::String(s.clone()))
        .collect();

    let mut map = Map::new();
    map.insert("lane".to_string(), Value::String(lane.to_string()));
    map.insert("mem_gb".to_string(), json!(mem));
    map.insert("jobs".to_string(), json!(cpu));
    map.insert("locks".to_string(), Value::Array(locks_vec));
    Ok(map)
}

#[allow(clippy::too_many_arguments)]
pub fn claim_stage_budget(
    home: &Path,
    stage: &StageContract,
    cores: usize,
    mem_total_gb: usize,
    reserve_gb: usize,
    project: Option<&str>,
    request: Option<&Path>,
    max_claims: Option<usize>,
    admission: Option<&Map<String, Value>>,
) -> std::result::Result<GateBudgetGuard, AdmitError> {
    let (pool_mem, pool_jobs) = pool_budget(cores, mem_total_gb, reserve_gb);
    let directory = home.join(POOL_DIR);
    std::fs::create_dir_all(&directory).map_err(|e| AdmitError::Fatal(e.into()))?;
    let mutex = OpenOptions::new()
        .create(true)
        .append(true)
        .open(directory.join("pool.lock"))
        .map_err(|e| AdmitError::Fatal(e.into()))?;
    flock_ex(&mutex).map_err(|e| AdmitError::Fatal(e.into()))?;

    let mut active: Vec<Map<String, Value>> = Vec::new();
    for path in sorted_matching_files(&directory, "claim-", ".json") {
        let mut probe = match OpenOptions::new().read(true).write(true).open(&path) {
            Ok(f) => f,
            Err(_) => continue,
        };
        match flock_ex_nb(&probe) {
            Ok(false) => {
                if probe.seek(SeekFrom::Start(0)).is_ok() {
                    let mut content = String::new();
                    if probe.read_to_string(&mut content).is_ok()
                        && let Ok(Value::Object(map)) = serde_json::from_str::<Value>(&content)
                    {
                        active.push(map);
                    }
                }
            }
            Ok(true) => {
                let _ = std::fs::remove_file(&path);
            }
            Err(_) => {}
        }
    }

    let owners: HashSet<&str> = active
        .iter()
        .filter_map(|item| str_field(item, "owner"))
        .collect();
    for marker in sorted_matching_files(&directory, "bump-", ".json") {
        if let Some(name) = marker.file_name().and_then(|n| n.to_str()) {
            let owner = name
                .strip_prefix("bump-")
                .and_then(|s| s.strip_suffix(".json"))
                .unwrap_or("");
            if !owners.contains(owner) {
                let _ = std::fs::remove_file(&marker);
            }
        }
    }

    let mut current = admission.cloned().unwrap_or_default();
    if let Some(proj) = project {
        current.insert("project".to_string(), Value::String(proj.to_string()));
    } else {
        current.insert("project".to_string(), Value::Null);
    }

    let policy = load_policy(None, false).map_err(AdmitError::Fatal)?;
    let default_priority = policy.default_priority();

    let admit = |running: &[Map<String, Value>]| {
        if running.iter().any(|item| conflicts(&current, item)) {
            return Err(AdmitError::Blocked(
                "This repository or build directory already has a running gate".to_string(),
            ));
        }
        let has_background = running
            .iter()
            .any(|item| str_field(item, "lane") == Some("background"));
        if str_field(&current, "lane") == Some("background") && has_background {
            return Err(AdmitError::Blocked(
                "The background lane is occupied".to_string(),
            ));
        }
        if str_field(&current, "lane") == Some("ordinary")
            && has_background
            && !small_request(&current)
        {
            return Err(AdmitError::Blocked(
                "Only small checks share the reserved lane with background work".to_string(),
            ));
        }
        let plan = match check_turn(&directory, request, running, &current, default_priority) {
            Ok(()) => None,
            Err(err @ AdmitError::Blocked(_))
                if running.len() == active.len()
                    && small_request(&current)
                    && pool_mem == SHARED_MAX_GB
                    && pool_jobs == SHARED_MAX_JOBS
                    && max_claims == Some(MAX_GATES)
                    && policy.backfill != Backfill::Off =>
            {
                let Some(path) = request else { return Err(err) };
                Some(
                    backfill::plan(
                        &policy,
                        &waiting(&directory),
                        path,
                        running,
                        &current,
                        unix_timestamp_f64(),
                    )
                    .ok_or(err)?,
                )
            }
            Err(err) => return Err(err),
        };
        if let Some(max) = max_claims
            && running.len() >= max
        {
            let msg = if max == 2 {
                "Both gate slots are occupied".to_string()
            } else {
                format!("All {max} gate slots are occupied")
            };
            return Err(AdmitError::Blocked(msg));
        }
        let used_mem: usize = running.iter().map(|i| usize_field(i, "mem_gb")).sum();
        let used_jobs: usize = running.iter().map(|i| usize_field(i, "jobs")).sum();
        shape_request(
            stage,
            pool_mem.saturating_sub(used_mem),
            pool_jobs.saturating_sub(used_jobs),
            pool_mem,
            pool_jobs,
        )
        .map(|shape| (shape, plan))
    };

    let ((shards, mem_gb, jobs), plan) = match admit(&active) {
        Ok(shape) => shape,
        Err(AdmitError::Blocked(blocked_msg)) => {
            let current_bumps: HashSet<&str> = current
                .get("bumps")
                .and_then(Value::as_array)
                .map(|arr| arr.iter().filter_map(Value::as_str).collect())
                .unwrap_or_default();
            let victim_indices: Vec<usize> = active
                .iter()
                .enumerate()
                .filter_map(|(idx, item)| {
                    let owner = str_field(item, "owner").filter(|s| !s.is_empty())?;
                    let _ = owner;
                    let bumpable = item
                        .get("bumpable")
                        .and_then(Value::as_bool)
                        .unwrap_or(false);
                    let cls = str_field(item, "class")?;
                    if bumpable && current_bumps.contains(cls) {
                        Some(idx)
                    } else {
                        None
                    }
                })
                .collect();
            if victim_indices.is_empty() {
                return Err(AdmitError::Blocked(blocked_msg));
            }
            let remaining: Vec<Map<String, Value>> = active
                .iter()
                .enumerate()
                .filter(|(idx, _)| !victim_indices.contains(idx))
                .map(|(_, item)| item.clone())
                .collect();
            if admit(&remaining).is_err() {
                return Err(AdmitError::Blocked(blocked_msg));
            }
            let current_class = str_field(&current, "class");
            for &idx in &victim_indices {
                if let Some(owner) = str_field(&active[idx], "owner") {
                    let marker = bump_marker(home, owner);
                    if !marker.exists() {
                        let body = json!({
                            "by": current_class,
                            "project": project,
                            "at": unix_timestamp_f64(),
                        });
                        let _ = std::fs::write(&marker, body.to_string());
                    }
                }
            }
            let cls_label = current_class.unwrap_or("higher-priority");
            return Err(AdmitError::BumpRequested(format!(
                "Asked {} bumpable gate(s) to yield to this {cls_label} request",
                victim_indices.len()
            )));
        }
        Err(other) => return Err(other),
    };

    let legacy = acquire_legacy_locks(home, true)?;

    if let Some(p) = &plan {
        if policy.backfill == Backfill::Shadow {
            return Err(AdmitError::Shadow(p.window));
        }
        p.commit().map_err(|e| AdmitError::Fatal(e.into()))?;
    }
    let claim_path = directory.join(format!(
        "claim-{}-{}.json",
        std::process::id(),
        Uuid::new_v4().simple()
    ));
    let mut claim_file = OpenOptions::new()
        .create_new(true)
        .read(true)
        .write(true)
        .open(&claim_path)
        .map_err(|e| AdmitError::Fatal(e.into()))?;
    if !flock_ex_nb(&claim_file).map_err(|e| AdmitError::Fatal(e.into()))? {
        let _ = std::fs::remove_file(&claim_path);
        return Err(AdmitError::Fatal(anyhow!(
            "Could not lock newly created claim file"
        )));
    }
    let mut claim_payload = current;
    claim_payload.insert("mem_gb".to_string(), json!(mem_gb));
    claim_payload.insert("jobs".to_string(), json!(jobs));
    claim_payload.insert("admitted_at".to_string(), json!(unix_timestamp_f64()));
    let write_res = (|| -> Result<()> {
        let text = serde_json::to_string(&Value::Object(claim_payload))?;
        claim_file.write_all(text.as_bytes())?;
        claim_file.flush()?;
        Ok(())
    })();
    if let Err(err) = write_res {
        let _ = std::fs::remove_file(&claim_path);
        return Err(AdmitError::Fatal(err));
    }

    if let Some(req_path) = request {
        let _ = std::fs::remove_file(req_path);
    }
    let _ = flock_un(&mutex);

    Ok(GateBudgetGuard {
        claim_path,
        _claim_file: claim_file,
        _legacy: legacy,
        shape: (shards, mem_gb, jobs),
        backfilled: plan.is_some(),
        window_secs: plan.and_then(|p| p.window),
    })
}

/// Acquire a gate budget from the shared pool (or exclusively across the whole host).
#[allow(clippy::too_many_arguments)]
pub fn gate_budget(
    home: &Path,
    stage: &StageContract,
    project: &str,
    ordinary: bool,
    resources: Option<(usize, usize)>,
    request: Option<&Path>,
    background: bool,
    lock_keys: &[String],
    gate: Option<&Map<String, Value>>,
) -> std::result::Result<GateBudgetGuard, AdmitError> {
    let (cores, total) = resources.unwrap_or_else(host_resources);
    let mut admission =
        gate_admission(stage, ordinary, background, Some((cores, total)), lock_keys)
            .map_err(AdmitError::Fatal)?;
    if let Some(extra) = gate {
        for (k, v) in extra {
            admission.insert(k.clone(), v.clone());
        }
    }
    let shared = SHARED_MAX_GB.min(total.saturating_sub(SHARED_RESERVE_GB));
    if str_field(&admission, "lane") != Some("exclusive") {
        claim_stage_budget(
            home,
            stage,
            SHARED_MAX_JOBS.min(cores),
            total,
            total.saturating_sub(shared),
            Some(project),
            request,
            Some(MAX_GATES),
            Some(&admission),
        )
    } else {
        // Account for the whole host even if the command's measured shape is smaller.
        let mut guard = claim_stage_budget(
            home,
            &StageContract::default(),
            cores,
            total,
            RESERVE_GB,
            Some(project),
            request,
            None,
            Some(&admission),
        )?;
        let (_, mem, cpu) = guard.shape;
        guard.shape = shape_request(stage, mem, cpu, mem, cpu)?;
        Ok(guard)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn legacy_build_lock_blocks_admission_until_released() {
        let home = tempfile::tempdir().unwrap();
        // Use the path the legacy tool opens, independently of the gate's list.
        let path = home.path().join("sample-dev/cargo.lock");
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        let legacy = File::create(&path).unwrap();
        assert!(flock_ex_nb(&legacy).unwrap());
        for shared in [true, false] {
            assert!(matches!(
                acquire_legacy_locks(home.path(), shared),
                Err(AdmitError::Blocked(reason)) if reason.contains("sample-dev/cargo.lock")
            ));
        }
        flock_un(&legacy).unwrap();
        drop(legacy);
        let _guard = acquire_legacy_locks(home.path(), false).unwrap();
    }

    const SAMPLE_POLICY: &str = r#"
default_class = "normal"

[classes.release]
priority = 100
bumps = ["campaign"]
units = ["release-build@*.service"]

[classes.normal]
priority = 50

[classes.campaign]
priority = 40
bumpable = true

[[match]]
unit = "release-build@*.service"
class = "release"

[[match]]
command = "*/campaign/*"
class = "campaign"
"#;

    fn parse_policy(text: &str) -> Result<GatePolicy> {
        let val: toml::Value = toml::from_str(text)?;
        validate_policy(&val)
    }

    fn gate_fields(policy: &GatePolicy, name: &str, owner: Option<&str>) -> Map<String, Value> {
        let entry = &policy.classes[name];
        let mut map = Map::new();
        map.insert("class".into(), Value::String(name.into()));
        map.insert("priority".into(), json!(entry.priority));
        map.insert("bumpable".into(), Value::Bool(entry.bumpable));
        map.insert("bumps".into(), json!(entry.bumps));
        map.insert(
            "owner".into(),
            owner
                .map(|o| Value::String(o.into()))
                .unwrap_or(Value::Null),
        );
        map
    }

    #[test]
    fn fnmatchcase_matches_wildcards_and_character_classes() {
        assert!(fnmatchcase(
            "release-build@0f7bec8b.service",
            "release-build@*.service"
        ));
        assert!(fnmatchcase("bash /state/campaign/chunk.sh", "*/campaign/*"));
        assert!(!fnmatchcase("paseo.service", "release-build@*.service"));
        assert!(fnmatchcase("a1", "a[0-9]"));
        assert!(!fnmatchcase("ax", "a[0-9]"));
        assert!(fnmatchcase("ax", "a[!0-9]"));
        assert!(fnmatchcase("a[x", "a[x"));
    }

    #[test]
    fn policy_validation_rejects_broken_configs() {
        let broken = [
            "[classes.normal]\n",
            "[classes.normal]\npriority = 1\nurgent = true\n",
            "[classes.normal]\npriority = 1\nbumps = ['other']\n",
            "[classes.normal]\npriority = 9\nbumps = ['low']\n[classes.low]\npriority = 1\n",
            "[classes.normal]\npriority = 1\nbumps = ['peer']\n[classes.peer]\npriority = 1\nbumpable = true\n",
            "[classes.normal]\npriority = 1\nunits = ['a.service']\n",
            "[classes.normal]\npriority = 1\n[[match]]\nclass = 'normal'\n",
            "[classes.normal]\npriority = 1\n[[match]]\nclass = 'other'\nproject = '*'\n",
        ];
        for raw in broken {
            assert!(parse_policy(raw).is_err(), "expected failure for:\n{raw}");
        }
        assert!(parse_policy(SAMPLE_POLICY).is_ok());
    }

    #[test]
    fn classify_respects_flag_rules_and_unit_restrictions() {
        let policy = parse_policy(SAMPLE_POLICY).unwrap();
        let cmd = |s: &[&str]| s.iter().map(|x| (*x).to_string()).collect::<Vec<_>>();
        assert_eq!(
            classify(
                &policy,
                "demo",
                &cmd(&["nix", "build"]),
                Some("release-build@0f7bec8b.service"),
                None
            )
            .unwrap()
            .class,
            "release"
        );
        assert_eq!(
            classify(
                &policy,
                "demo",
                &cmd(&["bash", "/state/campaign/chunk.sh"]),
                Some("job.service"),
                None
            )
            .unwrap()
            .class,
            "campaign"
        );
        assert_eq!(
            classify(
                &policy,
                "demo",
                &cmd(&["cargo", "test"]),
                Some("paseo.service"),
                None
            )
            .unwrap()
            .class,
            "normal"
        );
        assert!(
            classify(
                &policy,
                "demo",
                &cmd(&["cargo", "test"]),
                Some("paseo.service"),
                Some("release")
            )
            .unwrap_err()
            .to_string()
            .contains("limited")
        );
        assert!(
            classify(
                &policy,
                "demo",
                &cmd(&["cargo", "test"]),
                None,
                Some("urgent")
            )
            .unwrap_err()
            .to_string()
            .contains("Unknown")
        );
    }

    #[test]
    fn priority_order_and_bumping_and_small_lane_admission() {
        let tmp = tempfile::tempdir().unwrap();
        let policy_path = tmp.path().join("gate-policy.toml");
        std::fs::write(&policy_path, SAMPLE_POLICY).unwrap();
        let policy = load_policy(Some(&policy_path), true).unwrap();

        // 1. Three ordinary projects overlap, fourth waits.
        let small = StageContract {
            mem_per_shard_gb: Some(4),
            jobs_per_shard: Some(4),
            ..Default::default()
        };
        let g1 = gate_budget(
            tmp.path(),
            &small,
            "alpha",
            true,
            Some((24, 31)),
            None,
            false,
            &[],
            Some(&gate_fields(&policy, "normal", Some("lab-gate-1.service"))),
        )
        .unwrap();
        let g2 = gate_budget(
            tmp.path(),
            &small,
            "beta",
            true,
            Some((24, 31)),
            None,
            false,
            &[],
            Some(&gate_fields(&policy, "normal", Some("lab-gate-2.service"))),
        )
        .unwrap();
        let g3 = gate_budget(
            tmp.path(),
            &small,
            "gamma",
            true,
            Some((24, 31)),
            None,
            false,
            &[],
            Some(&gate_fields(&policy, "normal", Some("lab-gate-3.service"))),
        )
        .unwrap();
        assert!(matches!(
            gate_budget(
                tmp.path(),
                &small,
                "delta",
                true,
                Some((24, 31)),
                None,
                false,
                &[],
                Some(&gate_fields(&policy, "normal", Some("lab-gate-4.service"))),
            ),
            Err(AdmitError::Blocked(_))
        ));
        drop(g1);
        drop(g2);
        drop(g3);

        // 2. Release bumps running bumpable campaign, writes bump marker, and cleans it up.
        let campaign = gate_budget(
            tmp.path(),
            &StageContract::default(),
            "campaign",
            false,
            Some((24, 31)),
            None,
            false,
            &[],
            Some(&gate_fields(
                &policy,
                "campaign",
                Some("lab-gate-campaign.service"),
            )),
        )
        .unwrap();
        let rel_fields = gate_fields(&policy, "release", Some("lab-gate-release.service"));
        let rel_ticket = gate_request(tmp.path(), "release", Some(&rel_fields), None).unwrap();
        let bumped = gate_budget(
            tmp.path(),
            &StageContract::default(),
            "release",
            false,
            Some((24, 31)),
            Some(rel_ticket.path()),
            false,
            &[],
            Some(&rel_fields),
        );
        assert!(matches!(bumped, Err(AdmitError::BumpRequested(_))));
        let marker = bump_marker(tmp.path(), "lab-gate-campaign.service");
        assert!(marker.exists());
        drop(campaign);

        let _rel = gate_budget(
            tmp.path(),
            &StageContract::default(),
            "release",
            false,
            Some((24, 31)),
            Some(rel_ticket.path()),
            false,
            &[],
            Some(&rel_fields),
        )
        .unwrap();
        assert!(!marker.exists());
    }

    #[test]
    fn background_and_small_isolated_share_one_repository() {
        let tmp = tempfile::tempdir().unwrap();
        let bg_stage = StageContract {
            mem_per_shard_gb: Some(6),
            jobs_per_shard: Some(8),
            ..Default::default()
        };
        let sm_stage = StageContract {
            mem_per_shard_gb: Some(4),
            jobs_per_shard: Some(4),
            ..Default::default()
        };
        let bg = gate_budget(
            tmp.path(),
            &bg_stage,
            "same/repo",
            true,
            Some((24, 31)),
            None,
            true,
            &["/wt/a".into(), "/wt/a/target".into()],
            None,
        )
        .unwrap();
        let sm = gate_budget(
            tmp.path(),
            &sm_stage,
            "same/repo",
            true,
            Some((24, 31)),
            None,
            false,
            &["/wt/b".into(), "/wt/b/target".into()],
            None,
        )
        .unwrap();
        assert_eq!(bg.shape, (1, 6, 8));
        assert_eq!(sm.shape, (1, 4, 4));
    }

    #[test]
    fn policy_timeouts_parse_validate_and_resolve_precedence() {
        let policy = parse_policy(
            r#"
default_class = "normal"

[timeouts]
ordinary_seconds = 1200
background_seconds = 900
exclusive_seconds = 3600
hung_test_seconds = 240

[classes.normal]
priority = 50

[classes.release]
priority = 100
max_runtime_seconds = 1500
units = ["demo-mainline-build.service"]
"#,
        )
        .unwrap();
        assert_eq!(policy.runtime_limit_seconds("normal", "ordinary"), 1200);
        assert_eq!(policy.runtime_limit_seconds("normal", "background"), 900);
        assert_eq!(policy.runtime_limit_seconds("normal", "exclusive"), 3600);
        // Class max_runtime_seconds takes precedence over lane default and clamps CLI overrides.
        assert_eq!(policy.runtime_limit_seconds("release", "exclusive"), 1500);
        assert_eq!(
            policy.resolve_runtime_limit_seconds("release", "exclusive", Some(7200)),
            1500
        );
        assert_eq!(
            policy.resolve_runtime_limit_seconds("release", "exclusive", Some(600)),
            600
        );
        assert_eq!(
            policy.resolve_runtime_limit_seconds("normal", "ordinary", Some(2400)),
            2400
        );
        assert_eq!(policy.hung_test_seconds(), Some(240));

        // Disabling hung_test_seconds with 0 is allowed.
        let disabled = parse_policy(
            r#"
[timeouts]
hung_test_seconds = 0
[classes.normal]
priority = 50
"#,
        )
        .unwrap();
        assert_eq!(disabled.hung_test_seconds(), None);
        assert_eq!(
            disabled.runtime_limit_seconds("normal", "ordinary"),
            DEFAULT_ORDINARY_TIMEOUT_SECONDS
        );

        // Unknown key in [timeouts] or zero wall timeout is rejected.
        assert!(parse_policy("[timeouts]\nbogus = 10\n[classes.normal]\npriority = 1\n").is_err());
        assert!(
            parse_policy("[timeouts]\nordinary_seconds = 0\n[classes.normal]\npriority = 1\n")
                .is_err()
        );
        assert!(parse_policy("[classes.normal]\npriority = 1\nmax_runtime_seconds = 0\n").is_err());
    }

    #[test]
    fn host_resources_from_proc_parses_cpus_and_memory() {
        let meminfo = "MemTotal:       32545708 kB\nMemFree:        10000000 kB\n";
        let cpuinfo = "processor\t: 0\nmodel name\t: test\n\nprocessor\t: 1\n\nprocessor\t: 2\n";
        assert_eq!(host_resources_from_proc(meminfo, cpuinfo), (3, 31));
        assert_eq!(host_resources_from_proc("", ""), (1, 0));

        let (cores, _) = host_resources();
        // SAFETY: `sysconf(_SC_NPROCESSORS_ONLN)` is thread-safe with no pointer arguments.
        let onln = unsafe { libc::sysconf(libc::_SC_NPROCESSORS_ONLN) };
        if onln > 0 {
            assert_eq!(cores, onln as usize);
        }
    }

    #[test]
    fn three_six_gib_six_job_gates_share_31_gib_24_core_host() {
        let tmp = tempfile::tempdir().unwrap();
        let medium = StageContract {
            mem_per_shard_gb: Some(6),
            jobs_per_shard: Some(6),
            ..Default::default()
        };
        let g1 = gate_budget(
            tmp.path(),
            &medium,
            "proj/a",
            true,
            Some((24, 31)),
            None,
            false,
            &["/wt/a".into()],
            None,
        )
        .unwrap();
        let g2 = gate_budget(
            tmp.path(),
            &medium,
            "proj/b",
            true,
            Some((24, 31)),
            None,
            false,
            &["/wt/b".into()],
            None,
        )
        .unwrap();
        let g3 = gate_budget(
            tmp.path(),
            &medium,
            "proj/c",
            true,
            Some((24, 31)),
            None,
            false,
            &["/wt/c".into()],
            None,
        )
        .unwrap();
        assert_eq!(g1.shape, (1, 6, 6));
        assert_eq!(g2.shape, (1, 6, 6));
        assert_eq!(g3.shape, (1, 6, 6));
        assert!(matches!(
            gate_budget(
                tmp.path(),
                &StageContract {
                    mem_per_shard_gb: Some(2),
                    jobs_per_shard: Some(2),
                    ..Default::default()
                },
                "proj/d",
                true,
                Some((24, 31)),
                None,
                false,
                &["/wt/d".into()],
                None,
            ),
            Err(AdmitError::Blocked(_))
        ));
    }

    #[test]
    fn small_check_passes_queued_background_while_reserving_capacity() {
        let tmp = tempfile::tempdir().unwrap();
        let bg_stage = StageContract {
            mem_per_shard_gb: Some(12),
            jobs_per_shard: Some(10),
            ..Default::default()
        };
        let sm_stage = StageContract {
            mem_per_shard_gb: Some(4),
            jobs_per_shard: Some(4),
            ..Default::default()
        };
        let bg_adm = gate_admission(&bg_stage, true, true, Some((24, 31)), &[]).unwrap();
        let _bg_ticket = gate_request(tmp.path(), "bg/repo", Some(&bg_adm), Some(1)).unwrap();

        // First small check fits beside the queued 12 GiB / 10 job background request (4+12=16 <= 18).
        let sm1_adm =
            gate_admission(&sm_stage, true, false, Some((24, 31)), &["/a".into()]).unwrap();
        let sm1_ticket = gate_request(tmp.path(), "sm/a", Some(&sm1_adm), Some(2)).unwrap();
        let _sm1 = gate_budget(
            tmp.path(),
            &sm_stage,
            "sm/a",
            true,
            Some((24, 31)),
            Some(sm1_ticket.path()),
            false,
            &["/a".into()],
            None,
        )
        .unwrap();

        // Second small check would leave only 10 GiB (18 - 8) so the 12 GiB background request would not fit.
        let sm2_adm =
            gate_admission(&sm_stage, true, false, Some((24, 31)), &["/b".into()]).unwrap();
        let sm2_ticket = gate_request(tmp.path(), "sm/b", Some(&sm2_adm), Some(3)).unwrap();
        let err = gate_budget(
            tmp.path(),
            &sm_stage,
            "sm/b",
            true,
            Some((24, 31)),
            Some(sm2_ticket.path()),
            false,
            &["/b".into()],
            None,
        );
        assert!(matches!(err, Err(AdmitError::Blocked(msg)) if msg.contains("remaining capacity")));
    }
}
