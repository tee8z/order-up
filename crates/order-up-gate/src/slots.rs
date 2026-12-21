//! Capacity model: live host-memory admission, worktree collision locks, and budget claims.
//!
//! A gate is admitted whenever live host RAM covers its memory budget. The
//! admittable headroom is the smaller of `MemAvailable` and the claim ledger's
//! unreserved RAM, both after keeping [`OS_FLOOR_GB`] for the OS and host
//! services. Gates collide only when they share a worktree, target directory,
//! or fixture lock; `--exclusive` is the only way to claim the whole host.

use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::fs::{File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::os::unix::io::AsRawFd;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result, anyhow, bail};
use serde::{Deserialize, Serialize};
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

/// RAM always left to the OS, Paseo, agents, and host services (GiB).
pub const OS_FLOOR_GB: usize = 3;
/// Memory reservation for a non-exclusive gate without `--memory-gb` (GiB).
/// The payload cgroup may still grow to the host pool; live `MemAvailable`
/// keeps later admissions honest about what it actually uses.
pub const DEFAULT_UNMEASURED_MEMORY_GB: usize = 8;
/// One derived heavy slot's memory budget (GiB).
pub const SLOT_UNIT_GB: usize = 12;
/// One derived heavy slot's CPU width.
pub const SLOT_UNIT_CORES: usize = 8;
/// Cap from the sizing formula.
pub const MAX_SHARDS: usize = 16;

/// Budget ledger directory relative to `$HOME`.
pub const POOL_DIR: &str = ".local/state/lab-build/pool";

/// Default host admission policy path.
pub const POLICY_PATH: &str = "/etc/order-up/gate-policy.toml";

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
    /// Bumpable running work was asked to yield (`BumpRequested`).
    BumpRequested(String),
    /// Unrecoverable error (`RuntimeError` / `ValueError` / `OSError`).
    Fatal(anyhow::Error),
}

impl std::fmt::Display for AdmitError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Blocked(msg) | Self::BumpRequested(msg) => f.write_str(msg),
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

/// Gates collide only when they share a worktree, target directory, or fixture lock.
/// Unrelated checkouts of the same project run side by side.
pub fn conflicts(left: &Map<String, Value>, right: &Map<String, Value>) -> bool {
    !locks_set(left).is_disjoint(&locks_set(right))
}

/// Sum of `mem_gb` reserved by `claims`.
pub fn reserved_gb(claims: &[Map<String, Value>]) -> usize {
    claims.iter().map(|item| usize_field(item, "mem_gb")).sum()
}

/// Live host shape: CPU count, `MemTotal`, and `MemAvailable` (GiB).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HostMemory {
    pub cores: usize,
    pub total_gb: usize,
    pub available_gb: usize,
}

impl HostMemory {
    /// A fixed snapshot (tests and callers with their own measurements).
    pub fn fixed(cores: usize, total_gb: usize, available_gb: usize) -> Self {
        Self {
            cores: cores.max(1),
            total_gb,
            available_gb: available_gb.min(total_gb),
        }
    }

    /// Parse `/proc/meminfo`. Without `MemAvailable`, live usage is unknown and
    /// only the claim ledger (total RAM minus the OS floor) limits admission.
    pub fn from_proc(meminfo: &str, cores: usize) -> Self {
        let field_kb = |name: &str| {
            meminfo.lines().find_map(|line| {
                line.strip_prefix(name)?
                    .strip_prefix(':')?
                    .split_whitespace()
                    .next()?
                    .parse::<u64>()
                    .ok()
            })
        };
        let gib = |kb: u64| (kb / (1024 * 1024)) as usize;
        let total_gb = field_kb("MemTotal").map_or_else(sysinfo_total_gb, gib);
        let available_gb = field_kb("MemAvailable").map_or(total_gb, gib);
        Self::fixed(cores, total_gb, available_gb)
    }

    /// Read the live host (`/proc/meminfo` and the online CPU count).
    pub fn read() -> Self {
        let meminfo = std::fs::read_to_string("/proc/meminfo").unwrap_or_default();
        Self::from_proc(&meminfo, online_cores())
    }

    /// RAM the ledger may ever reserve: total minus the OS floor.
    pub fn pool_gb(&self) -> usize {
        self.total_gb.saturating_sub(OS_FLOOR_GB).max(1)
    }

    /// RAM a new gate may claim now beside `active` claims.
    ///
    /// With no running gates only the ledger applies, so a gate always makes
    /// progress even when non-gate processes hold memory. Otherwise the smaller
    /// of live `MemAvailable` (plus `released_gb` from claims asked to yield)
    /// and the unreserved ledger, both after the OS floor.
    pub fn admittable_gb(&self, active: &[Map<String, Value>], released_gb: usize) -> usize {
        let ledger = self.pool_gb().saturating_sub(reserved_gb(active));
        if active.is_empty() {
            return ledger;
        }
        let live = self
            .available_gb
            .saturating_add(released_gb)
            .saturating_sub(OS_FLOOR_GB);
        live.min(ledger)
    }
}

fn sysinfo_total_gb() -> usize {
    // SAFETY: `sysinfo` writes into the valid zeroed struct.
    let mut info: libc::sysinfo = unsafe { std::mem::zeroed() };
    // SAFETY: `info` is a valid, writable `sysinfo` struct.
    if unsafe { libc::sysinfo(&mut info) } != 0 {
        return 0;
    }
    let bytes = (info.totalram as u128).saturating_mul(u128::from(info.mem_unit.max(1)));
    usize::try_from(bytes / (1024 * 1024 * 1024)).unwrap_or(usize::MAX)
}

fn online_cores() -> usize {
    // SAFETY: `sysconf(_SC_NPROCESSORS_ONLN)` has no pointer arguments and is thread-safe.
    let sysconf_cores = unsafe { libc::sysconf(libc::_SC_NPROCESSORS_ONLN) };
    if sysconf_cores > 0 {
        return sysconf_cores as usize;
    }
    let cpuinfo = std::fs::read_to_string("/proc/cpuinfo").unwrap_or_default();
    let parsed = cpuinfo
        .lines()
        .filter(|line| line.starts_with("processor"))
        .count();
    if parsed > 0 {
        parsed
    } else {
        std::thread::available_parallelism()
            .map(std::num::NonZeroUsize::get)
            .unwrap_or(1)
    }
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

/// RAM left for a new gate after honoring older, higher-priority requests.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TurnBudget {
    /// RAM that may start now (live headroom minus older requests that fit now).
    pub live_gb: usize,
    /// Ledger RAM still promised to nobody (pool minus running and older requests).
    pub promise_gb: usize,
}

/// Priority order, FIFO within a priority, with RAM-aware backfill.
///
/// An older request that fits now goes first. A younger request may pass an
/// older one that does not fit only while the ledger still holds the older
/// request's budget, so large gates are never starved by a stream of small ones.
/// Older requests that collide on this gate's worktree always go first.
pub fn check_turn(
    directory: &Path,
    request: Option<&Path>,
    active: &[Map<String, Value>],
    current: &Map<String, Value>,
    default_priority: i64,
    budget: TurnBudget,
) -> std::result::Result<(), AdmitError> {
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

    let TurnBudget {
        mut live_gb,
        mut promise_gb,
    } = budget;
    for (position, _, queued) in ahead {
        if position >= mine {
            break;
        }
        let collides_with_me = conflicts(current, queued);
        let exclusive = str_field(queued, "lane") == Some("exclusive");
        if !exclusive && active.iter().any(|item| conflicts(queued, item)) {
            // It waits on a running gate's worktree, not on RAM.
            if collides_with_me {
                return Err(AdmitError::Blocked(
                    "An older request is waiting for these build resources".to_string(),
                ));
            }
            continue;
        }
        if collides_with_me {
            return Err(AdmitError::Blocked(
                "An older request for this worktree goes first".to_string(),
            ));
        }
        let queued_gb = usize_field(queued, "mem_gb");
        promise_gb = promise_gb.saturating_sub(queued_gb);
        if queued_gb <= live_gb {
            live_gb -= queued_gb;
        }
    }
    let wanted = usize_field(current, "mem_gb");
    if wanted > live_gb {
        return Err(AdmitError::Blocked(format!(
            "Waiting for {wanted} GiB of host RAM"
        )));
    }
    if wanted > promise_gb {
        return Err(AdmitError::Blocked(
            "An older gate request is waiting for capacity".to_string(),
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
    let host = HostMemory::read();
    (host.cores, host.total_gb)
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

/// Give an unconfigured job the same share of CPUs as its share of usable RAM.
pub(crate) fn default_jobs(cores: usize, pool: usize, budget: usize) -> usize {
    (cores.saturating_mul(budget.min(pool)) / pool.max(1)).max(1)
}

#[test]
fn job_width_tracks_memory_share() {
    assert_eq!(default_jobs(16, 32, 8), 4);
    assert_eq!(default_jobs(32, 32, 8), 8);
    assert_eq!(default_jobs(2, 64, 1), 1);
    assert_eq!(default_jobs(6, 8, 16), 6);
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
        .unwrap_or_else(|| default_jobs(pool_jobs, pool_mem, mem_per_shard))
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

/// RAII guard for an active budget claim in the shared pool ledger.
pub struct GateBudgetGuard {
    claim_path: PathBuf,
    _claim_file: File,
    pub shape: (usize, usize, usize),
}

impl Drop for GateBudgetGuard {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.claim_path);
        let _ = flock_un(&self._claim_file);
    }
}

/// Requested admission lane for a `lab-gate` invocation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RequestedLane {
    Exclusive,
    Ordinary,
    Background,
}

impl RequestedLane {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Exclusive => "exclusive",
            Self::Ordinary => "ordinary",
            Self::Background => "background",
        }
    }

    pub fn parse(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "exclusive" => Some(Self::Exclusive),
            "ordinary" => Some(Self::Ordinary),
            "background" => Some(Self::Background),
            _ => None,
        }
    }

    /// Derive the requested lane from CLI `--exclusive` and `--background` flags.
    pub fn from_cli_flags(exclusive: bool, background: bool) -> Self {
        if background {
            Self::Background
        } else if exclusive {
            Self::Exclusive
        } else {
            Self::Ordinary
        }
    }
}

impl std::fmt::Display for RequestedLane {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Describe a resource request for both wait tickets and active claims.
///
/// Lanes: `Background` needs a measured `--memory-gb` and cannot be exclusive/shardable;
/// `Exclusive` (or a shardable/exclusive stage) claims the whole host pool; `Ordinary`
/// shares the host by live RAM whether measured or unmeasured.
/// Budgets never exceed the host pool (`MemTotal` minus [`OS_FLOOR_GB`]).
pub fn gate_admission(
    stage: &StageContract,
    requested_lane: RequestedLane,
    resources: Option<(usize, usize)>,
    lock_keys: &[String],
) -> Result<Map<String, Value>> {
    let (cores, total) = resources.unwrap_or_else(host_resources);
    let memory = stage.mem_per_shard_gb;

    if let Some(m) = memory
        && m < 1
    {
        bail!("Gate memory must be a positive integer in GiB");
    }
    if stage.jobs_per_shard == Some(0) {
        bail!("Gate jobs must be a positive integer");
    }
    let cores = cores.max(1);
    let (pool, _) = pool_budget(cores, total, OS_FLOOR_GB);
    let lane = match requested_lane {
        RequestedLane::Background => {
            if memory.is_none() || stage.exclusive || stage.shardable {
                bail!(
                    "Background work requires a measured --memory-gb budget and cannot be exclusive"
                );
            }
            RequestedLane::Background
        }
        RequestedLane::Ordinary if !stage.shardable && !stage.exclusive => RequestedLane::Ordinary,
        RequestedLane::Ordinary | RequestedLane::Exclusive => RequestedLane::Exclusive,
    };

    let (mem, cpu) = if lane == RequestedLane::Exclusive {
        (pool, cores)
    } else {
        let mem = memory.unwrap_or(DEFAULT_UNMEASURED_MEMORY_GB).min(pool);
        let jobs = stage
            .jobs_per_shard
            .unwrap_or_else(|| default_jobs(cores, pool, mem));
        (mem, jobs.min(cores))
    };

    let sorted_locks: BTreeSet<&String> = lock_keys.iter().collect();
    let locks_vec: Vec<Value> = sorted_locks
        .into_iter()
        .map(|s| Value::String(s.clone()))
        .collect();

    let mut map = Map::new();
    map.insert("lane".to_string(), Value::String(lane.as_str().to_string()));
    map.insert("mem_gb".to_string(), json!(mem));
    map.insert("jobs".to_string(), json!(cpu));
    map.insert("pool_gb".to_string(), json!(pool));
    map.insert("locks".to_string(), Value::Array(locks_vec));
    Ok(map)
}

fn active_claims(directory: &Path) -> Vec<Map<String, Value>> {
    let mut active = Vec::new();
    for path in sorted_matching_files(directory, "claim-", ".json") {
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
    active
}

/// Decide whether `current` may start beside `running` claims on `host`.
///
/// `released_gb` is RAM that bumped claims will hand back (counted as live).
/// Returns the granted `(shards, mem_gb, jobs)` shape.
#[allow(clippy::too_many_arguments)]
fn admit_now(
    directory: &Path,
    request: Option<&Path>,
    host: &HostMemory,
    running: &[Map<String, Value>],
    current: &Map<String, Value>,
    released_gb: usize,
    default_priority: i64,
) -> std::result::Result<(usize, usize, usize), AdmitError> {
    if running.iter().any(|item| conflicts(current, item)) {
        return Err(AdmitError::Blocked(
            "This worktree or build directory already has a running gate".to_string(),
        ));
    }
    let exclusive = str_field(current, "lane") == Some("exclusive");
    if running
        .iter()
        .any(|item| str_field(item, "lane") == Some("exclusive"))
    {
        return Err(AdmitError::Blocked(
            "An exclusive gate holds the host".to_string(),
        ));
    }
    if exclusive && !running.is_empty() {
        return Err(AdmitError::Blocked(
            "An exclusive gate waits for running gates to finish".to_string(),
        ));
    }
    let budget = TurnBudget {
        live_gb: host.admittable_gb(running, released_gb),
        promise_gb: host.pool_gb().saturating_sub(reserved_gb(running)),
    };
    check_turn(
        directory,
        request,
        running,
        current,
        default_priority,
        budget,
    )?;
    if exclusive {
        return Ok((1, host.pool_gb(), host.cores));
    }
    let mem = usize_field(current, "mem_gb").max(1);
    let jobs = usize_field(current, "jobs").clamp(1, host.cores);
    Ok((1, mem, jobs))
}

/// Claim `admission`'s budget in the pool ledger when live host RAM allows.
pub fn claim_stage_budget(
    home: &Path,
    host: &HostMemory,
    project: Option<&str>,
    request: Option<&Path>,
    admission: Option<&Map<String, Value>>,
) -> std::result::Result<GateBudgetGuard, AdmitError> {
    let directory = home.join(POOL_DIR);
    std::fs::create_dir_all(&directory).map_err(|e| AdmitError::Fatal(e.into()))?;
    let mutex = OpenOptions::new()
        .create(true)
        .append(true)
        .open(directory.join("pool.lock"))
        .map_err(|e| AdmitError::Fatal(e.into()))?;
    flock_ex(&mutex).map_err(|e| AdmitError::Fatal(e.into()))?;

    let active = active_claims(&directory);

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

    let admit = |running: &[Map<String, Value>], released_gb: usize| {
        admit_now(
            &directory,
            request,
            host,
            running,
            &current,
            released_gb,
            default_priority,
        )
    };

    let (shards, mem_gb, jobs) = match admit(&active, 0) {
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
                    str_field(item, "owner").filter(|s| !s.is_empty())?;
                    let bumpable = item
                        .get("bumpable")
                        .and_then(Value::as_bool)
                        .unwrap_or(false);
                    let cls = str_field(item, "class")?;
                    (bumpable && current_bumps.contains(cls)).then_some(idx)
                })
                .collect();
            if victim_indices.is_empty() {
                return Err(AdmitError::Blocked(blocked_msg));
            }
            let mut remaining = Vec::new();
            let mut released = Vec::new();
            for (idx, item) in active.iter().enumerate() {
                if victim_indices.contains(&idx) {
                    released.push(item.clone());
                } else {
                    remaining.push(item.clone());
                }
            }
            if admit(&remaining, reserved_gb(&released)).is_err() {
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
        shape: (shards, mem_gb, jobs),
    })
}

/// Acquire a gate budget when live host RAM covers it (or the whole host with `--exclusive`).
///
/// `resources` injects a host snapshot; `None` reads `/proc/meminfo` live.
#[allow(clippy::too_many_arguments)]
pub fn gate_budget(
    home: &Path,
    stage: &StageContract,
    project: &str,
    requested_lane: RequestedLane,
    resources: Option<HostMemory>,
    request: Option<&Path>,
    lock_keys: &[String],
    gate: Option<&Map<String, Value>>,
) -> std::result::Result<GateBudgetGuard, AdmitError> {
    let host = resources.unwrap_or_else(HostMemory::read);
    let mut admission = gate_admission(
        stage,
        requested_lane,
        Some((host.cores, host.total_gb)),
        lock_keys,
    )
    .map_err(AdmitError::Fatal)?;
    if let Some(extra) = gate {
        for (k, v) in extra {
            if !matches!(k.as_str(), "lane" | "mem_gb" | "jobs" | "pool_gb" | "locks") {
                admission.insert(k.clone(), v.clone());
            }
        }
    }
    let exclusive = str_field(&admission, "lane") == Some("exclusive");
    let mut guard = claim_stage_budget(home, &host, Some(project), request, Some(&admission))?;
    if exclusive {
        // Account for the whole host even if the command's measured shape is smaller.
        let (_, mem, cpu) = guard.shape;
        guard.shape = shape_request(stage, mem, cpu, mem, cpu)?;
    }
    Ok(guard)
}

#[cfg(test)]
mod tests {
    use super::*;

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

    fn host(available_gb: usize) -> HostMemory {
        HostMemory::fixed(24, 31, available_gb)
    }

    fn measured(mem: usize, jobs: usize) -> StageContract {
        StageContract {
            mem_per_shard_gb: Some(mem),
            jobs_per_shard: Some(jobs),
            ..Default::default()
        }
    }

    fn locks(worktree: &str) -> Vec<String> {
        vec![worktree.to_string(), format!("{worktree}/target")]
    }

    fn ordinary_gate(
        home: &Path,
        stage: &StageContract,
        project: &str,
        available_gb: usize,
        lock_keys: &[String],
        request: Option<&Path>,
    ) -> std::result::Result<GateBudgetGuard, AdmitError> {
        gate_budget(
            home,
            stage,
            project,
            RequestedLane::Ordinary,
            Some(host(available_gb)),
            request,
            lock_keys,
            None,
        )
    }

    #[test]
    fn requested_lane_parses_formats_and_round_trips_json() {
        for (raw, expected) in [
            ("exclusive", RequestedLane::Exclusive),
            ("ordinary", RequestedLane::Ordinary),
            ("background", RequestedLane::Background),
        ] {
            assert_eq!(RequestedLane::parse(raw), Some(expected));
            assert_eq!(RequestedLane::parse(&raw.to_uppercase()), Some(expected));
            assert_eq!(expected.as_str(), raw);
            assert_eq!(expected.to_string(), raw);
            let encoded = serde_json::to_string(&expected).unwrap();
            assert_eq!(encoded, format!("\"{raw}\""));
            assert_eq!(
                serde_json::from_str::<RequestedLane>(&encoded).unwrap(),
                expected
            );
        }
        assert_eq!(RequestedLane::parse(""), None);
        assert_eq!(RequestedLane::parse("priority"), None);
        assert!(serde_json::from_str::<RequestedLane>("\"priority\"").is_err());

        assert_eq!(
            RequestedLane::from_cli_flags(false, false),
            RequestedLane::Ordinary
        );
        assert_eq!(
            RequestedLane::from_cli_flags(true, false),
            RequestedLane::Exclusive
        );
        assert_eq!(
            RequestedLane::from_cli_flags(false, true),
            RequestedLane::Background
        );
        assert_eq!(
            RequestedLane::from_cli_flags(true, true),
            RequestedLane::Background
        );
    }

    #[test]
    fn priority_bumping_and_more_than_three_small_gates() {
        let tmp = tempfile::tempdir().unwrap();
        let policy_path = tmp.path().join("gate-policy.toml");
        std::fs::write(&policy_path, SAMPLE_POLICY).unwrap();
        let policy = load_policy(Some(&policy_path), true).unwrap();

        // 1. Five 4 GiB gates share a 31 GiB host (20 of 28 admittable GiB).
        let small = measured(4, 4);
        let mut running = Vec::new();
        for (i, name) in ["alpha", "beta", "gamma", "delta", "epsilon"]
            .into_iter()
            .enumerate()
        {
            running.push(
                gate_budget(
                    tmp.path(),
                    &small,
                    name,
                    RequestedLane::Ordinary,
                    Some(host(31)),
                    None,
                    &locks(&format!("/wt/{name}")),
                    Some(&gate_fields(
                        &policy,
                        "normal",
                        Some(&format!("lab-gate-{i}.service")),
                    )),
                )
                .unwrap(),
            );
        }
        // The ledger still has 8 GiB, but live MemAvailable leaves only 3 GiB.
        assert!(matches!(
            ordinary_gate(tmp.path(), &small, "zeta", 6, &locks("/wt/zeta"), None),
            Err(AdmitError::Blocked(msg)) if msg.contains("host RAM")
        ));
        running.clear();

        // 2. Release bumps running bumpable campaign, writes bump marker, and cleans it up.
        let campaign = gate_budget(
            tmp.path(),
            &StageContract::default(),
            "campaign",
            RequestedLane::Exclusive,
            Some(host(31)),
            None,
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
            RequestedLane::Exclusive,
            Some(host(31)),
            Some(rel_ticket.path()),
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
            RequestedLane::Exclusive,
            Some(host(31)),
            Some(rel_ticket.path()),
            &[],
            Some(&rel_fields),
        )
        .unwrap();
        assert!(!marker.exists());
    }

    #[test]
    fn background_gates_share_the_host_beside_ordinary_checks() {
        let tmp = tempfile::tempdir().unwrap();
        let bg = |project: &str, worktree: &str| {
            gate_budget(
                tmp.path(),
                &measured(6, 8),
                project,
                RequestedLane::Background,
                Some(host(31)),
                None,
                &locks(worktree),
                None,
            )
        };
        let bg1 = bg("same/repo", "/wt/a").unwrap();
        // A second background gate no longer waits for a single background slot.
        let bg2 = bg("same/repo", "/wt/c").unwrap();
        let sm = ordinary_gate(
            tmp.path(),
            &measured(10, 12),
            "same/repo",
            31,
            &locks("/wt/b"),
            None,
        )
        .unwrap();
        assert_eq!(bg1.shape, (1, 6, 8));
        assert_eq!(bg2.shape, (1, 6, 8));
        assert_eq!(sm.shape, (1, 10, 12));
        // Background still needs a measured budget and cannot be exclusive.
        assert!(
            gate_admission(
                &StageContract::default(),
                RequestedLane::Background,
                Some((24, 31)),
                &[]
            )
            .is_err()
        );
        assert!(
            gate_admission(
                &measured(4, 4),
                RequestedLane::Background,
                Some((24, 31)),
                &[]
            )
            .is_ok()
        );
    }

    #[test]
    fn ram_driven_admission_admits_four_gates_and_denies_when_ram_is_short() {
        let tmp = tempfile::tempdir().unwrap();
        let medium = measured(6, 6);
        let gates: Vec<_> = ["a", "b", "c", "d"]
            .into_iter()
            .map(|name| {
                ordinary_gate(
                    tmp.path(),
                    &medium,
                    &format!("proj/{name}"),
                    31,
                    &locks(&format!("/wt/{name}")),
                    None,
                )
                .unwrap()
            })
            .collect();
        assert!(gates.iter().all(|g| g.shape == (1, 6, 6)));
        // 24 of 28 admittable GiB are reserved: a fifth 6 GiB gate waits.
        assert!(matches!(
            ordinary_gate(tmp.path(), &medium, "proj/e", 31, &locks("/wt/e"), None),
            Err(AdmitError::Blocked(msg)) if msg.contains("6 GiB of host RAM")
        ));
        let mut gates = gates;
        gates.pop();
        // The ledger has 10 GiB free, but live MemAvailable (8 - 3 floor) has 5.
        assert!(matches!(
            ordinary_gate(tmp.path(), &medium, "proj/e", 8, &locks("/wt/e"), None),
            Err(AdmitError::Blocked(_))
        ));
        let fifth = ordinary_gate(tmp.path(), &medium, "proj/e", 31, &locks("/wt/e"), None);
        assert_eq!(fifth.unwrap().shape, (1, 6, 6));
    }

    #[test]
    fn idle_host_always_admits_on_the_ledger_alone() {
        let tmp = tempfile::tempdir().unwrap();
        // Non-gate processes hold nearly all RAM; with no running gate the
        // request still starts so it cannot wait forever.
        let g = ordinary_gate(tmp.path(), &measured(6, 4), "proj/a", 2, &[], None).unwrap();
        assert_eq!(g.shape, (1, 6, 4));
        assert!(matches!(
            ordinary_gate(tmp.path(), &measured(1, 1), "proj/b", 2, &[], None),
            Err(AdmitError::Blocked(_))
        ));
    }

    #[test]
    fn non_colliding_worktrees_never_serialize_but_shared_paths_do() {
        let tmp = tempfile::tempdir().unwrap();
        let stage = measured(4, 4);
        let a = ordinary_gate(tmp.path(), &stage, "same/repo", 31, &locks("/wt/a"), None);
        let b = ordinary_gate(tmp.path(), &stage, "same/repo", 31, &locks("/wt/b"), None);
        assert!(a.is_ok() && b.is_ok());
        // Sharing a target directory with a running gate collides.
        let shared_target = vec!["/wt/c".to_string(), "/wt/a/target".to_string()];
        assert!(matches!(
            ordinary_gate(tmp.path(), &stage, "other/repo", 31, &shared_target, None),
            Err(AdmitError::Blocked(msg)) if msg.contains("worktree or build directory")
        ));
        // Same project without lock keys no longer takes a repository-wide lock.
        let c = ordinary_gate(tmp.path(), &stage, "same/repo", 31, &[], None);
        let d = ordinary_gate(tmp.path(), &stage, "same/repo", 31, &[], None);
        assert!(c.is_ok() && d.is_ok());
    }

    #[test]
    fn younger_gate_keeps_the_ledger_promise_to_an_older_waiting_request() {
        let tmp = tempfile::tempdir().unwrap();
        let _running = ordinary_gate(
            tmp.path(),
            &measured(10, 4),
            "run",
            31,
            &locks("/wt/run"),
            None,
        )
        .unwrap();
        let older = gate_admission(
            &measured(16, 4),
            RequestedLane::Ordinary,
            Some((24, 31)),
            &locks("/wt/old"),
        )
        .unwrap();
        let _older_ticket = gate_request(tmp.path(), "old", Some(&older), Some(1)).unwrap();
        let younger = |mem: usize, worktree: &str, order: u64, available: usize| {
            let lock_keys = locks(worktree);
            let adm = gate_admission(
                &measured(mem, 2),
                RequestedLane::Ordinary,
                Some((24, 31)),
                &lock_keys,
            )
            .unwrap();
            let ticket = gate_request(tmp.path(), worktree, Some(&adm), Some(order)).unwrap();
            let res = ordinary_gate(
                tmp.path(),
                &measured(mem, 2),
                worktree,
                available,
                &lock_keys,
                Some(ticket.path()),
            );
            (res, ticket)
        };

        // Live 17 GiB: the older 16 GiB request fits now and goes first.
        let (res, ticket) = younger(4, "/wt/y1", 2, 20);
        assert!(matches!(res, Err(AdmitError::Blocked(msg)) if msg.contains("host RAM")));
        drop(ticket);

        // Live 11 GiB: the older request cannot start, but the ledger keeps its
        // 16 GiB (28 - 10 - 16 = 2 GiB left), so a 4 GiB gate may not pass it...
        let (res, ticket) = younger(4, "/wt/y2", 3, 14);
        assert!(matches!(res, Err(AdmitError::Blocked(msg)) if msg.contains("older gate request")));
        drop(ticket);
        // ...while a 2 GiB gate backfills safely.
        let (res, _ticket) = younger(2, "/wt/y3", 4, 14);
        assert_eq!(res.unwrap().shape, (1, 2, 2));
    }

    #[test]
    fn exclusive_is_opt_in_and_unmeasured_commands_share_the_host() {
        let unmeasured = gate_admission(
            &StageContract::default(),
            RequestedLane::Ordinary,
            Some((24, 31)),
            &[],
        )
        .unwrap();
        assert_eq!(unmeasured["lane"], "ordinary");
        assert_eq!(unmeasured["mem_gb"], DEFAULT_UNMEASURED_MEMORY_GB);
        let exclusive = gate_admission(
            &StageContract::default(),
            RequestedLane::Exclusive,
            Some((24, 31)),
            &[],
        )
        .unwrap();
        assert_eq!(exclusive["lane"], "exclusive");
        assert_eq!(exclusive["mem_gb"], 28);
        assert_eq!(exclusive["jobs"], 24);
        // Oversized measured budgets clamp to the host pool instead of upgrading.
        let big = gate_admission(
            &measured(64, 64),
            RequestedLane::Ordinary,
            Some((24, 31)),
            &[],
        )
        .unwrap();
        assert_eq!(big["lane"], "ordinary");
        assert_eq!(
            (big["mem_gb"].as_u64(), big["jobs"].as_u64()),
            (Some(28), Some(24))
        );

        let tmp = tempfile::tempdir().unwrap();
        let exclusive_gate = |available| {
            gate_budget(
                tmp.path(),
                &StageContract::default(),
                "vm",
                RequestedLane::Exclusive,
                Some(host(available)),
                None,
                &locks("/wt/vm"),
                None,
            )
        };
        let ordinary = ordinary_gate(
            tmp.path(),
            &StageContract::default(),
            "proj",
            31,
            &locks("/wt/p"),
            None,
        )
        .unwrap();
        assert_eq!(ordinary.shape, (1, DEFAULT_UNMEASURED_MEMORY_GB, 6));
        assert!(matches!(
            exclusive_gate(31),
            Err(AdmitError::Blocked(msg)) if msg.contains("running gates to finish")
        ));
        drop(ordinary);
        let held = exclusive_gate(31).unwrap();
        assert_eq!(held.shape, (1, 28, 24));
        assert!(matches!(
            ordinary_gate(tmp.path(), &measured(1, 1), "proj", 31, &locks("/wt/p"), None),
            Err(AdmitError::Blocked(msg)) if msg.contains("exclusive gate holds the host")
        ));
    }

    #[test]
    fn host_memory_reads_mem_available_and_falls_back_to_total() {
        let live = HostMemory::from_proc(
            "MemTotal:       32545708 kB\nMemFree:  1000 kB\nMemAvailable:   20971520 kB\n",
            24,
        );
        assert_eq!(live, HostMemory::fixed(24, 31, 20));
        assert_eq!(live.pool_gb(), 28);
        let claim = json!({"mem_gb": 6}).as_object().unwrap().clone();
        // min(20 - 3 live, 28 - 6 ledger)
        assert_eq!(live.admittable_gb(std::slice::from_ref(&claim), 0), 17);
        // Bumped claims hand their RAM back to the live side.
        assert_eq!(live.admittable_gb(std::slice::from_ref(&claim), 6), 22);
        assert_eq!(live.admittable_gb(&[], 0), 28);

        // Without MemAvailable only the ledger (total minus the OS floor) applies.
        let no_available = HostMemory::from_proc("MemTotal:       32545708 kB\n", 24);
        assert_eq!(no_available.available_gb, 31);
        assert_eq!(
            no_available.admittable_gb(std::slice::from_ref(&claim), 0),
            22
        );

        // The live reader returns a usable shape on this host.
        let read = HostMemory::read();
        assert!(read.cores >= 1);
        assert!(read.available_gb <= read.total_gb);
    }
}
