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
use serde_json::{Map, Value};
use uuid::Uuid;

use crate::history::{JobDescription, unix_timestamp_f64};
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
    /// Apply this policy classification onto a typed [`GateAdmission`].
    pub fn apply_to(&self, admission: &mut GateAdmission) {
        admission.class = Some(self.class.clone());
        admission.priority = Some(self.priority);
        admission.bumpable = Some(self.bumpable);
        admission.bumps = Some(self.bumps.clone());
    }

    /// Build a [`GateAdmission`] carrying only this classification's policy fields.
    pub fn to_admission(&self) -> GateAdmission {
        let mut admission = GateAdmission::default();
        self.apply_to(&mut admission);
        admission
    }
}

/// Optional runtime and OOM forecast annotations attached to an admission request.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct GateForecast {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub memory_advice: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub early_secs: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub typical_secs: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub late_secs: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub runtime_samples: Option<usize>,
}

/// Typed admission contract shared by wait tickets, active claims, and queued history events.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct GateAdmission {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lane: Option<RequestedLane>,
    #[serde(default)]
    pub mem_gb: usize,
    #[serde(default)]
    pub jobs: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pool_gb: Option<usize>,
    #[serde(default)]
    pub locks: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub class: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub priority: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bumpable: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub yield_to_ordinary: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bumps: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timeout_seconds: Option<u64>,
    #[serde(default)]
    pub label: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub command: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cwd: Option<String>,
    #[serde(default)]
    pub branch: Option<String>,
    #[serde(default)]
    pub caller: Option<String>,
    #[serde(default)]
    pub paseo_agent: Option<String>,
    #[serde(default)]
    pub paseo_workspace: Option<String>,
    #[serde(flatten)]
    pub forecast: GateForecast,
    /// Unknown forward-compatible extension fields preserved across round-trips.
    #[serde(flatten)]
    pub extra: BTreeMap<String, Value>,
}

const KNOWN_ADMISSION_KEYS: &[&str] = &[
    "lane",
    "mem_gb",
    "jobs",
    "pool_gb",
    "locks",
    "class",
    "priority",
    "bumpable",
    "yield_to_ordinary",
    "bumps",
    "owner",
    "timeout_seconds",
    "label",
    "command",
    "cwd",
    "branch",
    "caller",
    "paseo_agent",
    "paseo_workspace",
    "memory_advice",
    "early_secs",
    "typical_secs",
    "late_secs",
    "runtime_samples",
    "project",
    "queued_at",
    "order",
    "admitted_at",
    "event",
    "at",
    "ticket",
];

fn opt_str_field(map: &Map<String, Value>, key: &str) -> Option<String> {
    map.get(key).and_then(Value::as_str).map(str::to_string)
}

fn opt_usize_field(map: &Map<String, Value>, key: &str) -> Option<usize> {
    map.get(key)
        .and_then(|v| {
            v.as_u64()
                .or_else(|| v.as_i64().filter(|&n| n >= 0).map(|n| n as u64))
        })
        .and_then(|n| usize::try_from(n).ok())
}

fn opt_u64_field(map: &Map<String, Value>, key: &str) -> Option<u64> {
    map.get(key).and_then(|v| {
        v.as_u64()
            .or_else(|| v.as_i64().filter(|&n| n >= 0).map(|n| n as u64))
    })
}

fn opt_string_vec_field(map: &Map<String, Value>, key: &str) -> Option<Vec<String>> {
    map.get(key).and_then(Value::as_array).map(|arr| {
        arr.iter()
            .filter_map(Value::as_str)
            .map(str::to_string)
            .collect()
    })
}

impl GateAdmission {
    /// Decode every field independently from a JSON object so a malformed display or
    /// ancillary field (e.g. numeric `label`) never drops a live claim, ticket, or
    /// history record. An unrecognized non-null `lane` fails closed as `Exclusive`.
    pub fn from_object(map: &Map<String, Value>) -> Self {
        let mut malformed_reservation = false;
        let lane = match map.get("lane") {
            None => None,
            Some(Value::String(s)) => match RequestedLane::parse(s) {
                Some(parsed) => Some(parsed),
                None => {
                    malformed_reservation = true;
                    Some(RequestedLane::Exclusive)
                }
            },
            Some(_) => {
                malformed_reservation = true;
                Some(RequestedLane::Exclusive)
            }
        };
        let mem_gb = match map.get("mem_gb") {
            None => 0,
            Some(_) => match opt_usize_field(map, "mem_gb") {
                Some(v) => v,
                None => {
                    malformed_reservation = true;
                    0
                }
            },
        };
        let jobs = match map.get("jobs") {
            None => 0,
            Some(_) => match opt_usize_field(map, "jobs") {
                Some(v) => v,
                None => {
                    malformed_reservation = true;
                    0
                }
            },
        };
        let locks = match map.get("locks") {
            None => Vec::new(),
            Some(Value::Array(arr)) => {
                let mut out = Vec::with_capacity(arr.len());
                for item in arr {
                    if let Some(s) = item.as_str() {
                        out.push(s.to_string());
                    } else {
                        malformed_reservation = true;
                    }
                }
                out
            }
            Some(_) => {
                malformed_reservation = true;
                Vec::new()
            }
        };
        let lane = if malformed_reservation {
            Some(RequestedLane::Exclusive)
        } else {
            lane
        };
        let extra = map
            .iter()
            .filter(|(k, _)| !KNOWN_ADMISSION_KEYS.contains(&k.as_str()))
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();
        Self {
            lane,
            mem_gb,
            jobs,
            pool_gb: opt_usize_field(map, "pool_gb"),
            locks,
            class: opt_str_field(map, "class"),
            priority: map.get("priority").and_then(Value::as_i64),
            bumpable: map.get("bumpable").and_then(Value::as_bool),
            yield_to_ordinary: map.get("yield_to_ordinary").and_then(Value::as_bool),
            bumps: opt_string_vec_field(map, "bumps"),
            owner: opt_str_field(map, "owner"),
            timeout_seconds: opt_u64_field(map, "timeout_seconds"),
            label: opt_str_field(map, "label"),
            command: opt_str_field(map, "command"),
            cwd: opt_str_field(map, "cwd"),
            branch: opt_str_field(map, "branch"),
            caller: opt_str_field(map, "caller"),
            paseo_agent: opt_str_field(map, "paseo_agent"),
            paseo_workspace: opt_str_field(map, "paseo_workspace"),
            forecast: GateForecast {
                memory_advice: opt_str_field(map, "memory_advice"),
                early_secs: opt_u64_field(map, "early_secs"),
                typical_secs: opt_u64_field(map, "typical_secs"),
                late_secs: opt_u64_field(map, "late_secs"),
                runtime_samples: opt_usize_field(map, "runtime_samples"),
            },
            extra,
        }
    }

    pub fn apply_description(&mut self, desc: &JobDescription) {
        self.label = desc.label.clone();
        self.command = Some(desc.command.clone());
        self.cwd = Some(desc.cwd.clone());
        self.branch = desc.branch.clone();
        self.caller = desc.caller.clone();
        self.paseo_agent = desc.paseo_agent.clone();
        self.paseo_workspace = desc.paseo_workspace.clone();
    }

    /// Merge non-resource metadata (policy, owner, description, forecast, extras) from `other`
    /// without overriding `lane`, `mem_gb`, `jobs`, `pool_gb`, or `locks`.
    pub fn merge_metadata_from(&mut self, other: &Self) {
        if other.class.is_some() {
            self.class = other.class.clone();
        }
        if other.priority.is_some() {
            self.priority = other.priority;
        }
        if other.bumpable.is_some() {
            self.bumpable = other.bumpable;
        }
        if other.yield_to_ordinary.is_some() {
            self.yield_to_ordinary = other.yield_to_ordinary;
        }
        if other.bumps.is_some() {
            self.bumps = other.bumps.clone();
        }
        if other.owner.is_some() {
            self.owner = other.owner.clone();
        }
        if other.timeout_seconds.is_some() {
            self.timeout_seconds = other.timeout_seconds;
        }
        if other.label.is_some() {
            self.label = other.label.clone();
        }
        if other.command.is_some() {
            self.command = other.command.clone();
        }
        if other.cwd.is_some() {
            self.cwd = other.cwd.clone();
        }
        if other.branch.is_some() {
            self.branch = other.branch.clone();
        }
        if other.caller.is_some() {
            self.caller = other.caller.clone();
        }
        if other.paseo_agent.is_some() {
            self.paseo_agent = other.paseo_agent.clone();
        }
        if other.paseo_workspace.is_some() {
            self.paseo_workspace = other.paseo_workspace.clone();
        }
        if other.forecast.memory_advice.is_some() {
            self.forecast.memory_advice = other.forecast.memory_advice.clone();
        }
        if other.forecast.early_secs.is_some() {
            self.forecast.early_secs = other.forecast.early_secs;
        }
        if other.forecast.typical_secs.is_some() {
            self.forecast.typical_secs = other.forecast.typical_secs;
        }
        if other.forecast.late_secs.is_some() {
            self.forecast.late_secs = other.forecast.late_secs;
        }
        if other.forecast.runtime_samples.is_some() {
            self.forecast.runtime_samples = other.forecast.runtime_samples;
        }
        for (k, v) in &other.extra {
            if !matches!(k.as_str(), "lane" | "mem_gb" | "jobs" | "pool_gb" | "locks") {
                self.extra.insert(k.clone(), v.clone());
            }
        }
    }

    /// Return a copy with `owner` cleared (used when serializing a `queued` history event
    /// whose envelope already carries top-level `owner`).
    pub fn without_owner(&self) -> Self {
        let mut copy = self.clone();
        copy.owner = None;
        copy
    }

    pub fn is_exclusive(&self) -> bool {
        self.lane == Some(RequestedLane::Exclusive)
    }

    pub fn locks_set(&self) -> HashSet<&str> {
        self.locks.iter().map(String::as_str).collect()
    }

    /// Whether two admissions share the same forecast signature (`command`, `lane`, `mem_gb`,
    /// `jobs`, `class`) with all required fields present.
    pub fn matches_forecast_signature(&self, other: &Self) -> bool {
        self.command.is_some()
            && self.lane.is_some()
            && self.class.is_some()
            && self.command == other.command
            && self.lane == other.lane
            && self.mem_gb == other.mem_gb
            && self.jobs == other.jobs
            && self.class == other.class
    }
}

impl AsRef<GateAdmission> for GateAdmission {
    fn as_ref(&self) -> &GateAdmission {
        self
    }
}

/// Flocked wait ticket stored at `pool/wait-<order>-<uuid>.json`.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct GateTicket {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub project: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub queued_at: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub order: Option<u64>,
    #[serde(flatten)]
    pub admission: GateAdmission,
}

impl GateTicket {
    pub fn from_json_str(raw: &str) -> Result<Self> {
        serde_json::from_str(raw).context("failed to parse gate wait ticket")
    }

    /// Field-independent decoder for live locked wait tickets so malformed ancillary
    /// metadata never drops a queued waiter.
    pub fn from_json_tolerant(raw: &str) -> Option<Self> {
        let Value::Object(map) = serde_json::from_str::<Value>(raw).ok()? else {
            return None;
        };
        Some(Self {
            project: opt_str_field(&map, "project"),
            queued_at: map.get("queued_at").and_then(Value::as_f64),
            order: opt_u64_field(&map, "order"),
            admission: GateAdmission::from_object(&map),
        })
    }

    /// Conservative fail-closed ticket for a still-locked `wait-*.json` whose body
    /// is corrupt or unreadable.
    pub fn unreadable_exclusive() -> Self {
        Self {
            admission: GateAdmission {
                lane: Some(RequestedLane::Exclusive),
                ..Default::default()
            },
            ..Default::default()
        }
    }
}

impl AsRef<GateAdmission> for GateTicket {
    fn as_ref(&self) -> &GateAdmission {
        &self.admission
    }
}

/// Flocked active budget claim stored at `pool/claim-<pid>-<uuid>.json`.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct GateClaim {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub project: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub admitted_at: Option<f64>,
    #[serde(flatten)]
    pub admission: GateAdmission,
}

impl GateClaim {
    pub fn from_json_str(raw: &str) -> Result<Self> {
        serde_json::from_str(raw).context("failed to parse gate budget claim")
    }

    /// Field-independent decoder for live locked claims so malformed ancillary
    /// metadata never drops an active reservation.
    pub fn from_json_tolerant(raw: &str) -> Option<Self> {
        let Value::Object(map) = serde_json::from_str::<Value>(raw).ok()? else {
            return None;
        };
        Some(Self {
            project: opt_str_field(&map, "project"),
            admitted_at: map.get("admitted_at").and_then(Value::as_f64),
            admission: GateAdmission::from_object(&map),
        })
    }

    /// Conservative fail-closed claim for a still-locked `claim-*.json` whose body
    /// is corrupt or unreadable.
    pub fn unreadable_exclusive() -> Self {
        Self {
            admission: GateAdmission {
                lane: Some(RequestedLane::Exclusive),
                ..Default::default()
            },
            ..Default::default()
        }
    }
}

impl AsRef<GateAdmission> for GateClaim {
    fn as_ref(&self) -> &GateAdmission {
        &self.admission
    }
}

/// Preemption marker written at `pool/bump-<owner>.json`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct BumpMarker {
    pub by: Option<String>,
    pub project: Option<String>,
    pub at: f64,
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
    admission: Option<&GateAdmission>,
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

    let payload = GateTicket {
        project: Some(project.to_string()),
        queued_at: Some(unix_timestamp_f64()),
        order: Some(order.unwrap_or(now)),
        admission: admission.cloned().unwrap_or_default(),
    };

    let write_res = (|| -> Result<()> {
        let text = serde_json::to_string(&payload)?;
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

/// Gates collide only when they share a worktree, target directory, or fixture lock.
/// Unrelated checkouts of the same project run side by side.
pub fn conflicts(left: &impl AsRef<GateAdmission>, right: &impl AsRef<GateAdmission>) -> bool {
    !left
        .as_ref()
        .locks_set()
        .is_disjoint(&right.as_ref().locks_set())
}

/// Sum of `mem_gb` reserved by `claims`.
pub fn reserved_gb(claims: &[GateClaim]) -> usize {
    claims.iter().map(|item| item.admission.mem_gb).sum()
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
    pub fn admittable_gb(&self, active: &[GateClaim], released_gb: usize) -> usize {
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
pub fn waiting(directory: &Path) -> Vec<(PathBuf, GateTicket)> {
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
                let ticket = if probe.read_to_string(&mut content).is_ok() {
                    GateTicket::from_json_tolerant(&content)
                        .unwrap_or_else(GateTicket::unreadable_exclusive)
                } else {
                    GateTicket::unreadable_exclusive()
                };
                tickets.push((path, ticket));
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
pub fn turn(path: Option<&Path>, ticket: &GateTicket, default_priority: i64) -> (i64, u128) {
    let priority = ticket.admission.priority.unwrap_or(default_priority);
    let order = ticket.order.map(u128::from).unwrap_or_else(|| {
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
    active: &[GateClaim],
    current: &GateAdmission,
    default_priority: i64,
    budget: TurnBudget,
) -> std::result::Result<(), AdmitError> {
    let tickets = waiting(directory);
    let mine = match request {
        None => (
            current
                .priority
                .unwrap_or(default_priority)
                .saturating_neg(),
            u128::MAX,
        ),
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

    type AheadEntry<'a> = ((i64, u128), String, &'a GateTicket);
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
    let mut before_exclusive = None;
    for (position, _, queued) in ahead {
        if position >= mine {
            break;
        }
        let collides_with_me = conflicts(&current, &queued);
        let exclusive = queued.admission.is_exclusive();
        if !exclusive && active.iter().any(|item| conflicts(&queued, &item)) {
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
        if exclusive {
            // An older exclusive (or unreadable/malformed fail-closed) ticket claims
            // the entire pool and cannot be backfilled around by younger requests.
            // Keep the first reservation's prior headroom for diagnostics only.
            before_exclusive.get_or_insert((live_gb, promise_gb));
            promise_gb = 0;
            live_gb = 0;
            continue;
        }
        let queued_gb = queued.admission.mem_gb;
        promise_gb = promise_gb.saturating_sub(queued_gb);
        if queued_gb <= live_gb {
            live_gb -= queued_gb;
        }
    }
    let wanted = current.mem_gb;
    if wanted > live_gb || wanted > promise_gb {
        let (live, promised) = before_exclusive.unwrap_or((live_gb, promise_gb));
        let reason = if wanted > live {
            format!("Waiting for {wanted} GiB of host RAM")
        } else if wanted > promised {
            "An older gate request is waiting for capacity".to_string()
        } else {
            "An exclusive gate is queued ahead of this request".to_string()
        };
        return Err(AdmitError::Blocked(reason));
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
) -> Result<GateAdmission> {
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
    let locks: Vec<String> = sorted_locks.into_iter().cloned().collect();

    Ok(GateAdmission {
        lane: Some(lane),
        mem_gb: mem,
        jobs: cpu,
        pool_gb: Some(pool),
        locks,
        ..Default::default()
    })
}

fn active_claims(directory: &Path) -> Vec<GateClaim> {
    let mut active = Vec::new();
    for path in sorted_matching_files(directory, "claim-", ".json") {
        let mut probe = match OpenOptions::new().read(true).write(true).open(&path) {
            Ok(f) => f,
            Err(_) => continue,
        };
        match flock_ex_nb(&probe) {
            Ok(false) => {
                let mut content = String::new();
                let claim = if probe.seek(SeekFrom::Start(0)).is_ok()
                    && probe.read_to_string(&mut content).is_ok()
                {
                    GateClaim::from_json_tolerant(&content)
                        .unwrap_or_else(GateClaim::unreadable_exclusive)
                } else {
                    GateClaim::unreadable_exclusive()
                };
                active.push(claim);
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
    running: &[GateClaim],
    current: &GateAdmission,
    released_gb: usize,
    default_priority: i64,
) -> std::result::Result<(usize, usize, usize), AdmitError> {
    if running.iter().any(|item| conflicts(&current, &item)) {
        return Err(AdmitError::Blocked(
            "This worktree or build directory already has a running gate".to_string(),
        ));
    }
    let exclusive = current.is_exclusive();
    if running.iter().any(|item| item.admission.is_exclusive()) {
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
    let mem = current.mem_gb.max(1);
    let jobs = current.jobs.clamp(1, host.cores);
    Ok((1, mem, jobs))
}

struct TempMarkerGuard {
    path: Option<PathBuf>,
}

impl TempMarkerGuard {
    fn new(path: PathBuf) -> Self {
        Self { path: Some(path) }
    }

    fn disarm(&mut self) {
        self.path = None;
    }
}

impl Drop for TempMarkerGuard {
    fn drop(&mut self) {
        if let Some(path) = self.path.take() {
            let _ = std::fs::remove_file(path);
        }
    }
}

fn publish_bump_marker_at<W, R>(
    tmp_marker: &Path,
    marker: &Path,
    body: &BumpMarker,
    write_fn: W,
    rename_fn: R,
) -> Result<()>
where
    W: FnOnce(&mut File, &[u8]) -> std::io::Result<()>,
    R: FnOnce(&Path, &Path) -> std::io::Result<()>,
{
    match std::fs::symlink_metadata(marker) {
        Ok(meta) if meta.file_type().is_file() => return Ok(()),
        Ok(_) => {
            bail!(
                "Cannot publish lab-gate bump marker {}: path is not a regular file",
                marker.display()
            );
        }
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
        Err(err) => {
            return Err(err)
                .with_context(|| format!("inspecting lab-gate bump marker {}", marker.display()));
        }
    }

    let encoded = serde_json::to_string(body).context("encoding lab-gate bump marker")?;
    let mut file = OpenOptions::new()
        .create_new(true)
        .write(true)
        .open(tmp_marker)
        .with_context(|| {
            format!(
                "creating lab-gate bump marker temp file {}",
                tmp_marker.display()
            )
        })?;
    // Arm cleanup guard only after `create_new` succeeds so an AlreadyExists collision
    // never unlinks a pre-existing file this call did not create.
    let mut guard = TempMarkerGuard::new(tmp_marker.to_path_buf());
    write_fn(&mut file, encoded.as_bytes()).with_context(|| {
        format!(
            "writing lab-gate bump marker temp file {}",
            tmp_marker.display()
        )
    })?;
    drop(file);
    rename_fn(tmp_marker, marker)
        .with_context(|| format!("publishing lab-gate bump marker {}", marker.display()))?;
    guard.disarm();
    Ok(())
}

fn write_and_flush_temp_file(file: &mut File, bytes: &[u8]) -> std::io::Result<()> {
    file.write_all(bytes)?;
    file.flush()
}

fn publish_bump_marker(directory: &Path, marker: &Path, body: &BumpMarker) -> Result<()> {
    let tmp_marker = directory.join(format!(
        ".bump-{}-{}.tmp",
        std::process::id(),
        Uuid::new_v4().simple()
    ));
    publish_bump_marker_at(
        &tmp_marker,
        marker,
        body,
        write_and_flush_temp_file,
        |tmp, dst| std::fs::rename(tmp, dst),
    )
}

/// Claim `admission`'s budget in the pool ledger when live host RAM allows.
pub fn claim_stage_budget(
    home: &Path,
    host: &HostMemory,
    project: Option<&str>,
    request: Option<&Path>,
    admission: Option<&GateAdmission>,
) -> std::result::Result<GateBudgetGuard, AdmitError> {
    claim_stage_budget_with_publisher(home, host, project, request, admission, publish_bump_marker)
}

fn claim_stage_budget_with_publisher<P>(
    home: &Path,
    host: &HostMemory,
    project: Option<&str>,
    request: Option<&Path>,
    admission: Option<&GateAdmission>,
    mut publisher: P,
) -> std::result::Result<GateBudgetGuard, AdmitError>
where
    P: FnMut(&Path, &Path, &BumpMarker) -> Result<()>,
{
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
        .filter_map(|item| item.admission.owner.as_deref())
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

    let current = admission.cloned().unwrap_or_default();

    let policy = load_policy(None, false).map_err(AdmitError::Fatal)?;
    let default_priority = policy.default_priority();

    let admit = |running: &[GateClaim], released_gb: usize| {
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
                .bumps
                .as_deref()
                .map(|arr| arr.iter().map(String::as_str).collect())
                .unwrap_or_default();
            let current_is_background = current.lane == Some(RequestedLane::Background);
            let current_priority = current.priority.unwrap_or(default_priority);
            let victim_indices: Vec<usize> = active
                .iter()
                .enumerate()
                .filter_map(|(idx, item)| {
                    item.admission.owner.as_deref().filter(|s| !s.is_empty())?;
                    if !item.admission.bumpable.unwrap_or(false) {
                        return None;
                    }
                    let class_match = item
                        .admission
                        .class
                        .as_deref()
                        .is_some_and(|cls| current_bumps.contains(cls));
                    let scheduled_verifier_yield = !current_is_background
                        && item.admission.lane == Some(RequestedLane::Background)
                        && item.admission.yield_to_ordinary.unwrap_or(false)
                        && current_priority > item.admission.priority.unwrap_or(default_priority);
                    (class_match || scheduled_verifier_yield).then_some(idx)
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
            let current_class = current.class.as_deref();
            for &idx in &victim_indices {
                if let Some(owner) = active[idx].admission.owner.as_deref() {
                    let marker = bump_marker(home, owner);
                    let body = BumpMarker {
                        by: current_class.map(str::to_string),
                        project: project.map(str::to_string),
                        at: unix_timestamp_f64(),
                    };
                    publisher(&directory, &marker, &body).map_err(AdmitError::Fatal)?;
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
    let mut granted_admission = current;
    granted_admission.mem_gb = mem_gb;
    granted_admission.jobs = jobs;
    let claim_payload = GateClaim {
        project: project.map(str::to_string),
        admitted_at: Some(unix_timestamp_f64()),
        admission: granted_admission,
    };
    let write_res = (|| -> Result<()> {
        let text = serde_json::to_string(&claim_payload)?;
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
    gate: Option<&GateAdmission>,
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
        admission.merge_metadata_from(extra);
    }
    let exclusive = admission.is_exclusive();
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

    fn gate_fields(policy: &GatePolicy, name: &str, owner: Option<&str>) -> GateAdmission {
        let entry = &policy.classes[name];
        GateAdmission {
            class: Some(name.into()),
            priority: Some(entry.priority),
            bumpable: Some(entry.bumpable),
            bumps: Some(entry.bumps.clone()),
            owner: owner.map(str::to_string),
            ..Default::default()
        }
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
    fn background_bumpable_claim_yields_to_higher_priority_normal_and_deploy() {
        let tmp = tempfile::tempdir().unwrap();
        let policy_path = tmp.path().join("gate-policy.toml");
        std::fs::write(&policy_path, SAMPLE_POLICY).unwrap();
        let policy = load_policy(Some(&policy_path), true).unwrap();

        let mut scheduled_fields = gate_fields(
            &policy,
            "campaign",
            Some("lab-gate-verifier-scheduled.service"),
        );
        scheduled_fields.priority = Some(20);
        scheduled_fields.bumpable = Some(true);
        scheduled_fields.yield_to_ordinary = Some(true);
        scheduled_fields.bumps = Some(Vec::new());

        let scheduled = gate_budget(
            tmp.path(),
            &measured(8, 6),
            "example/oracle",
            RequestedLane::Background,
            Some(host(31)),
            None,
            &[],
            Some(&scheduled_fields),
        )
        .unwrap();

        // Another equal-priority background claim does not bump the running sweep.
        let mut peer_bg = scheduled_fields.clone();
        peer_bg.owner = Some("lab-gate-verifier-scheduled-peer.service".to_string());
        let peer_res = gate_budget(
            tmp.path(),
            &measured(8, 6),
            "example/order-up",
            RequestedLane::Background,
            Some(HostMemory::fixed(24, 31, 10)),
            None,
            &[],
            Some(&peer_bg),
        );
        assert!(matches!(peer_res, Err(AdmitError::Blocked(_))));
        let marker = bump_marker(tmp.path(), "lab-gate-verifier-scheduled.service");
        assert!(!marker.exists());

        // An unrelated background campaign (yield_to_ordinary = None) runs alongside the
        // scheduled verifier. A RAM-constrained normal PR check (bumps = []) must bump ONLY
        // the scheduled verifier and leave the unrelated campaign untouched.
        let mut campaign_fields = gate_fields(
            &policy,
            "campaign",
            Some("lab-gate-mutants-campaign.service"),
        );
        campaign_fields.priority = Some(20);
        campaign_fields.bumpable = Some(true);
        campaign_fields.yield_to_ordinary = None;
        campaign_fields.bumps = Some(Vec::new());
        let campaign = gate_budget(
            tmp.path(),
            &measured(8, 6),
            "example/campaign",
            RequestedLane::Background,
            Some(host(31)),
            None,
            &[],
            Some(&campaign_fields),
        )
        .unwrap();

        let normal_fields = gate_fields(&policy, "normal", Some("lab-gate-normal.service"));
        let normal_ticket =
            gate_request(tmp.path(), "example/order-up", Some(&normal_fields), None).unwrap();
        // 10 GiB available - 3 GiB floor = 7 GiB live headroom (< 8 GiB needed),
        // releasing scheduled's 8 GiB makes 15 GiB live and 28 - 8 = 20 GiB ledger.
        let normal_res = gate_budget(
            tmp.path(),
            &measured(8, 6),
            "example/order-up",
            RequestedLane::Ordinary,
            Some(HostMemory::fixed(24, 31, 10)),
            Some(normal_ticket.path()),
            &[],
            Some(&normal_fields),
        );
        assert!(matches!(normal_res, Err(AdmitError::BumpRequested(_))));
        let campaign_marker = bump_marker(tmp.path(), "lab-gate-mutants-campaign.service");
        assert!(marker.exists(), "scheduled verifier must be bumped");
        assert!(
            !campaign_marker.exists(),
            "unrelated background campaign must NOT be implicitly bumped by normal"
        );

        drop(scheduled);
        let _normal = gate_budget(
            tmp.path(),
            &measured(8, 6),
            "example/order-up",
            RequestedLane::Ordinary,
            Some(HostMemory::fixed(24, 31, 18)),
            Some(normal_ticket.path()),
            &[],
            Some(&normal_fields),
        )
        .unwrap();
        assert!(!marker.exists());
        drop(_normal);

        // With ONLY the unrelated background campaign running, a blocked normal request
        // (bumps = []) stays Blocked rather than bumping the campaign.
        let normal_blocked = gate_budget(
            tmp.path(),
            &measured(8, 6),
            "example/order-up",
            RequestedLane::Ordinary,
            Some(HostMemory::fixed(24, 31, 10)),
            None,
            &[],
            Some(&normal_fields),
        );
        assert!(
            matches!(normal_blocked, Err(AdmitError::Blocked(_))),
            "normal must not implicitly bump an unrelated background campaign"
        );
        assert!(!campaign_marker.exists());

        // Explicit policy `bumps = ["campaign"]` (e.g. release) still bumps the campaign.
        let rel_fields = gate_fields(&policy, "release", Some("lab-gate-release.service"));
        let rel_res = gate_budget(
            tmp.path(),
            &StageContract::default(),
            "example/campaign",
            RequestedLane::Exclusive,
            Some(host(31)),
            None,
            &[],
            Some(&rel_fields),
        );
        assert!(matches!(rel_res, Err(AdmitError::BumpRequested(_))));
        assert!(campaign_marker.exists());
        drop(campaign);
    }

    #[test]
    fn bump_marker_publication_failures_return_fatal_and_clean_temp_files() {
        let tmp = tempfile::tempdir().unwrap();
        let policy_path = tmp.path().join("gate-policy.toml");
        std::fs::write(&policy_path, SAMPLE_POLICY).unwrap();
        let policy = load_policy(Some(&policy_path), true).unwrap();

        let owner = "lab-gate-verifier-scheduled-pub.service";
        let mut scheduled_fields = gate_fields(&policy, "campaign", Some(owner));
        scheduled_fields.priority = Some(20);
        scheduled_fields.bumpable = Some(true);
        scheduled_fields.yield_to_ordinary = Some(true);
        scheduled_fields.bumps = Some(Vec::new());

        let scheduled = gate_budget(
            tmp.path(),
            &measured(8, 6),
            "example/oracle",
            RequestedLane::Background,
            Some(host(31)),
            None,
            &[],
            Some(&scheduled_fields),
        )
        .unwrap();

        let pool_dir = tmp.path().join(POOL_DIR);
        let marker = bump_marker(tmp.path(), owner);
        let leaked_temps = || -> Vec<PathBuf> {
            std::fs::read_dir(&pool_dir)
                .unwrap()
                .filter_map(Result::ok)
                .map(|e| e.path())
                .filter(|p| {
                    p.file_name()
                        .and_then(|n| n.to_str())
                        .is_some_and(|n| n.starts_with(".bump-") && n.ends_with(".tmp"))
                })
                .collect()
        };

        let mut normal_adm = gate_admission(
            &measured(8, 6),
            RequestedLane::Ordinary,
            Some((24, 31)),
            &[],
        )
        .unwrap();
        normal_adm.merge_metadata_from(&gate_fields(
            &policy,
            "normal",
            Some("lab-gate-normal-pub.service"),
        ));
        let tight = HostMemory::fixed(24, 31, 10);

        // 1. `create_new` collision with a pre-existing sentinel file -> AdmitError::Fatal,
        //    sentinel bytes stay intact (never unlinked), and no bump marker is published.
        let colliding_tmp = pool_dir.join(".bump-collision-sentinel.tmp");
        let sentinel_bytes = b"pre-existing-temp-sentinel-do-not-unlink";
        std::fs::write(&colliding_tmp, sentinel_bytes).unwrap();
        let collision_fail = claim_stage_budget_with_publisher(
            tmp.path(),
            &tight,
            Some("example/order-up"),
            None,
            Some(&normal_adm),
            |_dir, dst, body| {
                publish_bump_marker_at(
                    &colliding_tmp,
                    dst,
                    body,
                    write_and_flush_temp_file,
                    |src, dst| std::fs::rename(src, dst),
                )
            },
        );
        assert!(
            matches!(collision_fail, Err(AdmitError::Fatal(_))),
            "create_new collision must propagate as AdmitError::Fatal, got: {:?}",
            collision_fail.err()
        );
        assert!(
            !marker.exists(),
            "create_new collision must not publish bump marker"
        );
        assert_eq!(
            std::fs::read(&colliding_tmp).unwrap(),
            sentinel_bytes,
            "create_new collision must leave pre-existing sentinel untouched"
        );
        std::fs::remove_file(&colliding_tmp).unwrap();

        // 2. Partial write failure -> AdmitError::Fatal, no bump marker, no leaked temp file.
        let write_fail = claim_stage_budget_with_publisher(
            tmp.path(),
            &tight,
            Some("example/order-up"),
            None,
            Some(&normal_adm),
            |dir, dst, body| {
                let tmp_path = dir.join(".bump-write-fail.tmp");
                publish_bump_marker_at(
                    &tmp_path,
                    dst,
                    body,
                    |file, bytes| {
                        file.write_all(&bytes[..bytes.len().min(8)])?;
                        file.flush()?;
                        Err(std::io::Error::new(
                            std::io::ErrorKind::WriteZero,
                            "simulated partial write failure",
                        ))
                    },
                    |src, dst| std::fs::rename(src, dst),
                )
            },
        );
        assert!(
            matches!(write_fail, Err(AdmitError::Fatal(_))),
            "partial write failure must propagate as AdmitError::Fatal, got: {:?}",
            write_fail.err()
        );
        assert!(
            !marker.exists(),
            "failed write must not publish bump marker"
        );
        assert!(
            leaked_temps().is_empty(),
            "partial temp file must be cleaned up: {:?}",
            leaked_temps()
        );

        // 3. Rename failure after writing temp file -> AdmitError::Fatal, no bump marker, no leaked temp.
        let rename_fail = claim_stage_budget_with_publisher(
            tmp.path(),
            &tight,
            Some("example/order-up"),
            None,
            Some(&normal_adm),
            |dir, dst, body| {
                let tmp_path = dir.join(".bump-rename-fail.tmp");
                publish_bump_marker_at(
                    &tmp_path,
                    dst,
                    body,
                    write_and_flush_temp_file,
                    |_src, _dst| {
                        Err(std::io::Error::new(
                            std::io::ErrorKind::PermissionDenied,
                            "simulated rename failure",
                        ))
                    },
                )
            },
        );
        assert!(
            matches!(rename_fail, Err(AdmitError::Fatal(_))),
            "rename failure must propagate as AdmitError::Fatal, got: {:?}",
            rename_fail.err()
        );
        assert!(
            !marker.exists(),
            "failed rename must not publish bump marker"
        );
        assert!(
            leaked_temps().is_empty(),
            "temp file must be cleaned up on rename failure: {:?}",
            leaked_temps()
        );

        // 4. Non-regular path occupying marker -> AdmitError::Fatal without leaking temps.
        std::fs::create_dir(&marker).unwrap();
        let non_reg = claim_stage_budget(
            tmp.path(),
            &tight,
            Some("example/order-up"),
            None,
            Some(&normal_adm),
        );
        assert!(
            matches!(non_reg, Err(AdmitError::Fatal(_))),
            "non-regular marker path must propagate as AdmitError::Fatal, got: {:?}",
            non_reg.err()
        );
        assert!(leaked_temps().is_empty());
        std::fs::remove_dir(&marker).unwrap();

        // 5. Success control publishes valid JSON marker with no leaked temp files.
        let ok_bump = claim_stage_budget(
            tmp.path(),
            &tight,
            Some("example/order-up"),
            None,
            Some(&normal_adm),
        );
        assert!(matches!(ok_bump, Err(AdmitError::BumpRequested(_))));
        assert!(marker.is_file());
        let parsed: BumpMarker =
            serde_json::from_str(&std::fs::read_to_string(&marker).unwrap()).unwrap();
        assert_eq!(parsed.by.as_deref(), Some("normal"));
        assert_eq!(parsed.project.as_deref(), Some("example/order-up"));
        assert!(leaked_temps().is_empty());

        // 6. Existing valid marker is preserved intact on repeated bump request.
        let sentinel = r#"{"by":"deploy","project":"sentinel/keep","at":1.0}"#;
        std::fs::write(&marker, sentinel).unwrap();
        let preserve_bump = claim_stage_budget(
            tmp.path(),
            &tight,
            Some("example/order-up"),
            None,
            Some(&normal_adm),
        );
        assert!(matches!(preserve_bump, Err(AdmitError::BumpRequested(_))));
        assert_eq!(std::fs::read_to_string(&marker).unwrap(), sentinel);
        assert!(leaked_temps().is_empty());

        drop(scheduled);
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
    fn queued_exclusive_then_running_exclusive_have_distinct_wait_history() {
        use crate::history::{self, GateHistoryEvent, WaitingEvent};

        let tmp = tempfile::tempdir().unwrap();
        let pool = tmp.path().join(POOL_DIR);
        let vm = gate_admission(
            &StageContract::default(),
            RequestedLane::Exclusive,
            Some((24, 31)),
            &[],
        )
        .unwrap();
        let ticket = gate_request(tmp.path(), "vm", Some(&vm), Some(1)).unwrap();
        let ordinary = |mem| {
            gate_admission(
                &measured(mem, 2),
                RequestedLane::Ordinary,
                Some((24, 31)),
                &[],
            )
            .unwrap()
        };
        let check = ordinary(6);
        let mine = gate_request(tmp.path(), "check", Some(&check), Some(2)).unwrap();
        let admit = |available, running: &[GateClaim]| {
            admit_now(
                &pool,
                Some(mine.path()),
                &host(available),
                running,
                &check,
                0,
                50,
            )
        };
        let record_wait = |result, expected: &str| {
            let Err(AdmitError::Blocked(reason)) = result else {
                panic!("expected a blocked gate: {result:?}");
            };
            assert_eq!(reason, expected);
            history::record(
                tmp.path(),
                "check",
                GateHistoryEvent::Waiting(WaitingEvent { reason }),
            );
            assert_eq!(history::wait_reasons(tmp.path(), None)["check"], expected);
        };

        let running = [GateClaim {
            admission: ordinary(8),
            ..Default::default()
        }];
        // The 28 GiB pool has 20 GiB unclaimed, but the live budget still matters.
        record_wait(admit(8, &running), "Waiting for 6 GiB of host RAM");
        record_wait(
            admit(24, &running),
            "An exclusive gate is queued ahead of this request",
        );
        drop(ticket);
        let active = [GateClaim {
            admission: vm,
            ..Default::default()
        }];
        record_wait(admit(24, &active), "An exclusive gate holds the host");
        assert_eq!(admit(24, &[]).unwrap(), (1, 6, 2));
    }

    #[test]
    fn queued_exclusive_respects_priority_earlier_promises_and_worktree_conflicts() {
        let tmp = tempfile::tempdir().unwrap();
        let pool = tmp.path().join(POOL_DIR);
        let mut check = GateAdmission {
            mem_gb: 6,
            locks: locks("/wt/check"),
            ..Default::default()
        };
        let turn = |current: &GateAdmission| {
            check_turn(
                &pool,
                None,
                &[],
                current,
                50,
                TurnBudget {
                    live_gb: 10,
                    promise_gb: 20,
                },
            )
        };
        let vm = GateAdmission {
            lane: Some(RequestedLane::Exclusive),
            ..Default::default()
        };
        let first = gate_request(tmp.path(), "vm", Some(&vm), Some(2)).unwrap();
        let second = gate_request(tmp.path(), "vm2", Some(&vm), Some(3)).unwrap();
        check.priority = Some(100);
        assert!(turn(&check).is_ok());
        check.priority = None;
        assert!(
            matches!(turn(&check), Err(AdmitError::Blocked(msg)) if msg == "An exclusive gate is queued ahead of this request")
        );

        // A prior ordinary request cannot start yet but already needs the ledger.
        let large = GateAdmission {
            mem_gb: 16,
            ..Default::default()
        };
        let promise = gate_request(tmp.path(), "large", Some(&large), Some(1)).unwrap();
        assert!(
            matches!(turn(&check), Err(AdmitError::Blocked(msg)) if msg == "An older gate request is waiting for capacity")
        );
        drop(promise);
        let same = gate_request(tmp.path(), "same", Some(&check), Some(4)).unwrap();
        assert!(
            matches!(turn(&check), Err(AdmitError::Blocked(msg)) if msg == "An older request for this worktree goes first")
        );
        drop(same);
        drop((first, second));
        assert!(turn(&check).is_ok());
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
        assert_eq!(unmeasured.lane, Some(RequestedLane::Ordinary));
        assert_eq!(unmeasured.mem_gb, DEFAULT_UNMEASURED_MEMORY_GB);
        let exclusive = gate_admission(
            &StageContract::default(),
            RequestedLane::Exclusive,
            Some((24, 31)),
            &[],
        )
        .unwrap();
        assert_eq!(exclusive.lane, Some(RequestedLane::Exclusive));
        assert_eq!(exclusive.mem_gb, 28);
        assert_eq!(exclusive.jobs, 24);
        // Oversized measured budgets clamp to the host pool instead of upgrading.
        let big = gate_admission(
            &measured(64, 64),
            RequestedLane::Ordinary,
            Some((24, 31)),
            &[],
        )
        .unwrap();
        assert_eq!(big.lane, Some(RequestedLane::Ordinary));
        assert_eq!((big.mem_gb, big.jobs), (28, 24));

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
        let claim = GateClaim::from_json_str(r#"{"mem_gb": 6}"#).unwrap();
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

    #[test]
    fn ticket_and_claim_round_trip_preserves_extensions_and_rejects_malformed_shapes() {
        let raw_ticket = r#"{
            "project": "tee8z/order-up",
            "queued_at": 1700000100.5,
            "order": 42,
            "lane": "ordinary",
            "mem_gb": 8,
            "jobs": 4,
            "pool_gb": 28,
            "locks": ["/wt/a"],
            "class": "normal",
            "priority": 50,
            "bumpable": false,
            "bumps": [],
            "owner": "lab-gate-1.service",
            "order_up_run": "run-99"
        }"#;
        let ticket = GateTicket::from_json_str(raw_ticket).unwrap();
        assert_eq!(ticket.project.as_deref(), Some("tee8z/order-up"));
        assert_eq!(ticket.order, Some(42));
        assert_eq!(ticket.admission.lane, Some(RequestedLane::Ordinary));
        assert_eq!(ticket.admission.mem_gb, 8);
        assert_eq!(ticket.admission.extra["order_up_run"], "run-99");
        let reencoded = serde_json::to_string(&ticket).unwrap();
        let reparsed = GateTicket::from_json_str(&reencoded).unwrap();
        assert_eq!(reparsed, ticket);

        let raw_claim = r#"{
            "project": "tee8z/order-up",
            "admitted_at": 1700000200.25,
            "lane": "background",
            "mem_gb": 6,
            "jobs": 6,
            "locks": ["/wt/b"],
            "future_flag": true
        }"#;
        let claim = GateClaim::from_json_str(raw_claim).unwrap();
        assert_eq!(claim.admission.lane, Some(RequestedLane::Background));
        assert_eq!(claim.admission.extra["future_flag"], true);
        let reparsed_claim =
            GateClaim::from_json_str(&serde_json::to_string(&claim).unwrap()).unwrap();
        assert_eq!(reparsed_claim, claim);

        // Reject non-objects and invalid lanes.
        assert!(GateTicket::from_json_str("[1, 2, 3]").is_err());
        assert!(GateClaim::from_json_str("\"not-an-object\"").is_err());
        assert!(GateTicket::from_json_str(r#"{"lane": "turbo"}"#).is_err());
        assert!(GateClaim::from_json_str(r#"{"lane": "turbo"}"#).is_err());

        // Legacy wire format preserves explicit null keys for unset job metadata.
        let bare = GateAdmission::default();
        let bare_val = serde_json::to_value(&bare).unwrap();
        let bare_obj = bare_val.as_object().unwrap();
        for key in [
            "label",
            "branch",
            "caller",
            "paseo_agent",
            "paseo_workspace",
        ] {
            assert_eq!(
                bare_obj.get(key),
                Some(&Value::Null),
                "expected explicit null key `{key}`"
            );
        }
    }

    #[test]
    fn locked_claims_and_tickets_tolerate_malformed_ancillary_fields_and_fail_closed_on_corrupt_body()
     {
        let tmp = tempfile::tempdir().unwrap();
        let pool = tmp.path().join(POOL_DIR);
        std::fs::create_dir_all(&pool).unwrap();

        // 1. Live locked claim with numeric `label` still reserves its 24 GiB + lock.
        let claim_path = pool.join("claim-1-malformed-label.json");
        let mut claim_file = OpenOptions::new()
            .create_new(true)
            .read(true)
            .write(true)
            .open(&claim_path)
            .unwrap();
        assert!(flock_ex_nb(&claim_file).unwrap());
        claim_file
            .write_all(
                br#"{"project":"p","lane":"ordinary","mem_gb":24,"jobs":8,"locks":["/wt/a"],"label":12345}"#,
            )
            .unwrap();
        claim_file.flush().unwrap();

        assert!(matches!(
            ordinary_gate(tmp.path(), &measured(6, 4), "other", 31, &locks("/wt/b"), None),
            Err(AdmitError::Blocked(msg)) if msg.contains("6 GiB of host RAM")
        ));
        drop(claim_file);
        let _ = std::fs::remove_file(&claim_path);

        // 2. Live locked claim with completely corrupt JSON fails closed as exclusive.
        let corrupt_claim_path = pool.join("claim-2-corrupt.json");
        let mut corrupt_file = OpenOptions::new()
            .create_new(true)
            .read(true)
            .write(true)
            .open(&corrupt_claim_path)
            .unwrap();
        assert!(flock_ex_nb(&corrupt_file).unwrap());
        corrupt_file.write_all(b"{corrupt-json").unwrap();
        corrupt_file.flush().unwrap();

        assert!(matches!(
            ordinary_gate(tmp.path(), &measured(2, 2), "other", 31, &locks("/wt/c"), None),
            Err(AdmitError::Blocked(msg)) if msg.contains("exclusive gate holds the host")
        ));
        drop(corrupt_file);
        let _ = std::fs::remove_file(&corrupt_claim_path);

        // 3. Live locked ticket with numeric `label` is still visible in `waiting()`.
        let wait_path = pool.join("wait-00000000000000000001-malformed.json");
        let mut wait_file = OpenOptions::new()
            .create_new(true)
            .read(true)
            .write(true)
            .open(&wait_path)
            .unwrap();
        assert!(flock_ex_nb(&wait_file).unwrap());
        wait_file
            .write_all(
                br#"{"project":"old","order":1,"lane":"ordinary","mem_gb":16,"jobs":4,"label":99}"#,
            )
            .unwrap();
        wait_file.flush().unwrap();

        let queued = waiting(&pool);
        assert_eq!(queued.len(), 1);
        assert_eq!(queued[0].1.admission.mem_gb, 16);
        assert_eq!(queued[0].1.admission.label, None);
        drop(wait_file);
        let _ = std::fs::remove_file(&wait_path);

        // 4. Live locked claim with malformed reservation-critical `mem_gb` or `locks`
        //    fails closed as exclusive rather than reserving 0 GiB / empty locks.
        for (name, body) in [
            (
                "claim-3-bad-mem.json",
                br#"{"project":"p","lane":"ordinary","mem_gb":"eight","jobs":4,"locks":["/wt/a"]}"#
                    .as_slice(),
            ),
            (
                "claim-4-bad-locks.json",
                br#"{"project":"p","lane":"ordinary","mem_gb":4,"jobs":4,"locks":"/wt/a"}"#
                    .as_slice(),
            ),
            (
                "claim-5-null-mem-locks.json",
                br#"{"project":"p","lane":"ordinary","mem_gb":null,"jobs":4,"locks":null}"#
                    .as_slice(),
            ),
            (
                "claim-6-null-lane-jobs.json",
                br#"{"project":"p","lane":null,"mem_gb":4,"jobs":null,"locks":[]}"#.as_slice(),
            ),
        ] {
            let p = pool.join(name);
            let mut f = OpenOptions::new()
                .create_new(true)
                .read(true)
                .write(true)
                .open(&p)
                .unwrap();
            assert!(flock_ex_nb(&f).unwrap());
            f.write_all(body).unwrap();
            f.flush().unwrap();
            assert!(matches!(
                ordinary_gate(tmp.path(), &measured(2, 2), "other", 31, &locks("/wt/d"), None),
                Err(AdmitError::Blocked(msg)) if msg.contains("exclusive gate holds the host")
            ));
            drop(f);
            let _ = std::fs::remove_file(&p);
        }

        // 5. Unreadable older locked ticket blocks younger ordinary jobs instead of
        //    subtracting 0 GiB and allowing backfill.
        let corrupt_wait_path = pool.join("wait-00000000000000000001-corrupt.json");
        let mut corrupt_wait = OpenOptions::new()
            .create_new(true)
            .read(true)
            .write(true)
            .open(&corrupt_wait_path)
            .unwrap();
        assert!(flock_ex_nb(&corrupt_wait).unwrap());
        let younger_adm = gate_admission(
            &measured(2, 2),
            RequestedLane::Ordinary,
            Some((24, 31)),
            &locks("/wt/young"),
        )
        .unwrap();
        let younger_ticket =
            gate_request(tmp.path(), "young", Some(&younger_adm), Some(2)).unwrap();
        // Both unreadable JSON and invalid reservation fields fail closed.
        for body in [
            "{corrupt-ticket",
            r#"{"order":1,"lane":"ordinary","mem_gb":"invalid"}"#,
        ] {
            corrupt_wait.rewind().unwrap();
            corrupt_wait.set_len(0).unwrap();
            corrupt_wait.write_all(body.as_bytes()).unwrap();
            corrupt_wait.flush().unwrap();
            assert!(matches!(
                ordinary_gate(
                    tmp.path(),
                    &measured(2, 2),
                    "young",
                    31,
                    &locks("/wt/young"),
                    Some(younger_ticket.path()),
                ),
                Err(AdmitError::Blocked(msg)) if msg == "An exclusive gate is queued ahead of this request"
            ));
        }
    }
}
