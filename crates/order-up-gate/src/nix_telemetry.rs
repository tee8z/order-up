//! Per-run `nix-daemon.service` cgroup sampling and Nix build/cache-hit observation for `lab-gate`.
//!
//! Reads live `memory.current` and `memory.swap.current` at 1s resolution (never
//! `nix-daemon.service`'s lifetime `memory.peak`) and parses Nix's own build/fetch
//! summary lines from the already-piped stdout/stderr streams with bounded memory.

use std::collections::HashSet;
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

/// Default systemd cgroup v2 directory for the shared multi-user Nix daemon.
pub const DEFAULT_NIX_DAEMON_CGROUP: &str = "/sys/fs/cgroup/system.slice/nix-daemon.service";

/// Cap on buffered incomplete bytes per stream inside [`NixBuildObserver`].
const MAX_PENDING_BYTES: usize = 4096;
/// Cap on unique store paths retained for deduplication (keeps memory well under 64 MiB).
const MAX_TRACKED_PATHS: usize = 2048;

/// Attribution scope for `nix-daemon.service` cgroup samples.
///
/// `nix-daemon.service` is a shared host-wide system service: even during exclusive
/// `lab-gate` admission, samples measure the shared daemon cgroup rather than isolating
/// this single client from ungated host Nix invocations.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum NixDaemonScope {
    /// Shared host `nix-daemon.service` sampled while this gate held exclusive admission
    /// (no concurrent `lab-gate` jobs; ungated host Nix clients are not excluded).
    SharedDaemonExclusiveGate,
    /// Shared host `nix-daemon.service` sampled under non-exclusive admission
    /// (concurrent `lab-gate` jobs and ungated host Nix clients may share the daemon).
    #[default]
    SharedDaemonConcurrentGate,
}

/// Per-run `nix-daemon.service` cgroup v2 memory and swap telemetry sampled during a gate run.
///
/// Always derived from in-window `memory.current` / `memory.swap.current` samples, never
/// from the shared daemon unit's lifetime `memory.peak` or `memory.swap.peak`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct NixDaemonTelemetry {
    pub scope: NixDaemonScope,
    pub memory_baseline_bytes: u64,
    pub memory_peak_bytes: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub swap_baseline_bytes: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub swap_peak_bytes: Option<u64>,
    /// Maximum simultaneous `client_cgroup/memory.current + nix-daemon/memory.current`
    /// observed on the same 1s sample tick (shared daemon scope).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub combined_memory_peak_bytes: Option<u64>,
    pub sample_count: u64,
}

/// Observed Nix execution classification from stdout/stderr during a gated run.
///
/// Only reports `Cold` or `Substituted` on positive observed execution lines
/// (`building '...'` / `copying path '...'`). Silent success (`nix eval`,
/// `nix flake check --no-build`, `--quiet`, redirected output) and plan-only
/// aborts without observed execution remain `Unknown`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum NixCacheStatus {
    Cold,
    Substituted,
    Unknown,
}

/// Derivation-build and binary-cache substitution counts observed from Nix output.
///
/// Planned counts (`*_planned`) are kept distinct from observed execution counts
/// (`derivations_built`, `paths_copied`) so aborted plans are never confused with
/// completed builds or fetches. Distinct path deduplication is bounded at
/// [`MAX_TRACKED_PATHS`] per category; if exceeded, `path_tracking_truncated` is
/// set to `true` and additional unseen paths are counted approximately.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NixBuildTelemetry {
    pub derivations_planned: u64,
    pub derivations_built: u64,
    pub paths_fetched_planned: u64,
    pub paths_copied: u64,
    pub cache_status: NixCacheStatus,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub path_tracking_truncated: bool,
}

/// Combined Nix telemetry captured for one supervised gate run.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct NixRunTelemetry {
    pub daemon: Option<Box<NixDaemonTelemetry>>,
    pub build: Option<Box<NixBuildTelemetry>>,
}

/// Configuration for per-run Nix telemetry inside `supervise`.
#[derive(Debug, Clone)]
pub struct NixTelemetryConfig {
    pub nix_daemon_cgroup: Option<PathBuf>,
    pub client_cgroup_override: Option<PathBuf>,
    pub command_invokes_nix: bool,
    pub exclusive: bool,
}

/// Return the default `nix-daemon.service` cgroup v2 directory path.
///
/// Always returns the configured path without pre-checking existence so socket-activated
/// `nix-daemon.service` instances that start mid-run are still sampled once their cgroup
/// appears. If the cgroup never appears during the run, `NixDaemonSampler::finish` returns `None`.
pub fn default_nix_daemon_cgroup() -> Option<PathBuf> {
    Some(PathBuf::from(DEFAULT_NIX_DAEMON_CGROUP))
}

/// Parse a `NixDaemonTelemetry` field tolerantly from a JSON history object.
pub fn parse_nix_daemon_tolerant(map: &Map<String, Value>) -> Option<Box<NixDaemonTelemetry>> {
    map.get("nix_daemon")
        .and_then(|value| serde_json::from_value::<NixDaemonTelemetry>(value.clone()).ok())
        .map(Box::new)
}

/// Parse a `NixBuildTelemetry` field tolerantly from a JSON history object.
pub fn parse_nix_build_tolerant(map: &Map<String, Value>) -> Option<Box<NixBuildTelemetry>> {
    map.get("nix_build")
        .and_then(|value| serde_json::from_value::<NixBuildTelemetry>(value.clone()).ok())
        .map(Box::new)
}

const NIX_SUBCOMMANDS: &[&str] = &[
    "build",
    "copy",
    "derivation",
    "develop",
    "eval",
    "flake",
    "hash",
    "key",
    "log",
    "nar",
    "path-info",
    "profile",
    "realise",
    "registry",
    "run",
    "search",
    "shell",
    "store",
];

const NIX_LEGACY_TOOLS: &[&str] = &[
    "nix-build",
    "nix-copy-closure",
    "nix-env",
    "nix-instantiate",
    "nix-shell",
    "nix-store",
    "nixos-rebuild",
];

const WRAPPER_TOOLS: &[&str] = &["env", "nice", "nohup", "sudo", "time", "timeout"];

fn token_basename(token: &str) -> &str {
    Path::new(token)
        .file_name()
        .and_then(|s| s.to_str())
        .unwrap_or(token)
}

fn is_env_assignment(token: &str) -> bool {
    let Some((name, _)) = token.split_once('=') else {
        return false;
    };
    !name.is_empty()
        && name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
        && !name.as_bytes()[0].is_ascii_digit()
}

fn has_nix_subcommand(rest: &[String]) -> bool {
    for token in rest {
        if token == "--" {
            return false;
        }
        if NIX_SUBCOMMANDS.contains(&token.as_str()) {
            return true;
        }
    }
    false
}

/// True when `argv` invokes a Nix CLI directly or behind a common wrapper
/// (including `python3 scripts/gate_phase.py --worker ... -- nix build ...`),
/// while avoiding false positives on arguments such as `cargo test -p nix`.
pub fn command_invokes_nix(argv: &[String]) -> bool {
    let mut expect_command = true;
    let mut i = 0;
    while i < argv.len() {
        let token = argv[i].as_str();
        if token == "--" {
            expect_command = true;
            i += 1;
            continue;
        }
        if expect_command {
            if is_env_assignment(token) {
                i += 1;
                continue;
            }
            let base = token_basename(token);
            if NIX_LEGACY_TOOLS.contains(&base) {
                return true;
            }
            if base == "nix" && has_nix_subcommand(&argv[i + 1..]) {
                return true;
            }
            if WRAPPER_TOOLS.contains(&base) {
                i += 1;
                while i < argv.len() && argv[i].starts_with('-') && argv[i] != "--" {
                    let flag = argv[i].as_str();
                    i += 1;
                    // Flags that consume a separate argument token.
                    if matches!(
                        (base, flag),
                        ("env", "-u" | "-C" | "-S")
                            | ("nice", "-n")
                            | (
                                "sudo",
                                "-u" | "-g" | "-C" | "-D" | "-h" | "-p" | "-r" | "-t"
                            )
                            | ("timeout", "-k" | "-s")
                    ) && i < argv.len()
                    {
                        i += 1;
                    }
                }
                // `timeout` takes one positional duration token before the wrapped command.
                if base == "timeout" && i < argv.len() && argv[i] != "--" {
                    i += 1;
                }
                continue;
            }
            expect_command = false;
        }
        i += 1;
    }
    false
}

fn read_u64_file(path: &Path) -> Option<u64> {
    std::fs::read_to_string(path).ok()?.trim().parse().ok()
}

/// Samples `nix-daemon.service` `memory.current` and `memory.swap.current` during a gate run.
#[derive(Debug)]
pub struct NixDaemonSampler {
    cgroup_dir: PathBuf,
    exclusive: bool,
    memory_baseline_bytes: Option<u64>,
    memory_peak_bytes: u64,
    swap_baseline_bytes: Option<u64>,
    swap_peak_bytes: Option<u64>,
    combined_memory_peak_bytes: Option<u64>,
    sample_count: u64,
}

impl NixDaemonSampler {
    pub fn new(cgroup_dir: PathBuf, exclusive: bool) -> Self {
        Self {
            cgroup_dir,
            exclusive,
            memory_baseline_bytes: None,
            memory_peak_bytes: 0,
            swap_baseline_bytes: None,
            swap_peak_bytes: None,
            combined_memory_peak_bytes: None,
            sample_count: 0,
        }
    }

    /// Record one instantaneous sample of `nix-daemon.service` (and optional client cgroup).
    ///
    /// Explicitly reads `memory.current` and `memory.swap.current` — never `memory.peak`.
    pub fn sample(&mut self, client_cgroup: Option<&Path>) {
        let Some(daemon_mem) = read_u64_file(&self.cgroup_dir.join("memory.current")) else {
            return;
        };
        if self.memory_baseline_bytes.is_none() {
            self.memory_baseline_bytes = Some(daemon_mem);
        }
        self.memory_peak_bytes = self.memory_peak_bytes.max(daemon_mem);

        if let Some(daemon_swap) = read_u64_file(&self.cgroup_dir.join("memory.swap.current")) {
            if self.swap_baseline_bytes.is_none() {
                self.swap_baseline_bytes = Some(daemon_swap);
            }
            self.swap_peak_bytes = Some(self.swap_peak_bytes.unwrap_or(0).max(daemon_swap));
        }

        if let Some(client_dir) = client_cgroup
            && let Some(client_mem) = read_u64_file(&client_dir.join("memory.current"))
        {
            let combined = client_mem.saturating_add(daemon_mem);
            self.combined_memory_peak_bytes =
                Some(self.combined_memory_peak_bytes.unwrap_or(0).max(combined));
        }
        self.sample_count = self.sample_count.saturating_add(1);
    }

    pub fn finish(self) -> Option<Box<NixDaemonTelemetry>> {
        let baseline = self.memory_baseline_bytes?;
        if self.sample_count == 0 {
            return None;
        }
        let scope = if self.exclusive {
            NixDaemonScope::SharedDaemonExclusiveGate
        } else {
            NixDaemonScope::SharedDaemonConcurrentGate
        };
        Some(Box::new(NixDaemonTelemetry {
            scope,
            memory_baseline_bytes: baseline,
            memory_peak_bytes: self.memory_peak_bytes,
            swap_baseline_bytes: self.swap_baseline_bytes,
            swap_peak_bytes: self.swap_peak_bytes,
            combined_memory_peak_bytes: self.combined_memory_peak_bytes,
            sample_count: self.sample_count,
        }))
    }
}

/// Bounded streaming parser for Nix build and binary-cache substitution lines.
#[derive(Debug, Default)]
pub struct NixBuildObserver {
    pending_stdout: Vec<u8>,
    pending_stderr: Vec<u8>,
    derivations_planned: u64,
    derivations_built: u64,
    paths_fetched_planned: u64,
    paths_copied: u64,
    seen_drvs: HashSet<String>,
    seen_copied: HashSet<String>,
    path_tracking_truncated: bool,
}

impl NixBuildObserver {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn feed_chunk(&mut self, is_stderr: bool, chunk: &[u8]) {
        let mut lines = Vec::new();
        {
            let pending = if is_stderr {
                &mut self.pending_stderr
            } else {
                &mut self.pending_stdout
            };
            for &byte in chunk {
                if byte == b'\n' || byte == b'\r' {
                    if !pending.is_empty() {
                        lines.push(String::from_utf8_lossy(pending).into_owned());
                        pending.clear();
                    }
                } else if pending.len() < MAX_PENDING_BYTES {
                    pending.push(byte);
                }
            }
        }
        for line in lines {
            self.observe_line(&line);
        }
    }

    pub fn flush(&mut self) {
        let stdout_tail = (!self.pending_stdout.is_empty())
            .then(|| String::from_utf8_lossy(&self.pending_stdout).into_owned());
        self.pending_stdout.clear();
        let stderr_tail = (!self.pending_stderr.is_empty())
            .then(|| String::from_utf8_lossy(&self.pending_stderr).into_owned());
        self.pending_stderr.clear();
        if let Some(line) = stdout_tail {
            self.observe_line(&line);
        }
        if let Some(line) = stderr_tail {
            self.observe_line(&line);
        }
    }

    fn observe_line(&mut self, raw: &str) {
        let cleaned = strip_ansi(raw);
        let line = cleaned.trim();
        if line.is_empty() {
            return;
        }
        if line == "this derivation will be built:" {
            self.derivations_planned = self.derivations_planned.saturating_add(1);
            return;
        }
        if let Some(n) = parse_these_count(line, "derivations will be built:") {
            self.derivations_planned = self.derivations_planned.saturating_add(n);
            return;
        }
        if line.starts_with("this path will be fetched") {
            self.paths_fetched_planned = self.paths_fetched_planned.saturating_add(1);
            return;
        }
        if let Some(n) = parse_these_prefix_count(line, "paths will be fetched") {
            self.paths_fetched_planned = self.paths_fetched_planned.saturating_add(n);
            return;
        }
        if let Some(drv) = extract_quoted_store_path(line, "building '") {
            if self.seen_drvs.contains(drv) {
                return;
            }
            if self.seen_drvs.len() < MAX_TRACKED_PATHS {
                self.seen_drvs.insert(drv.to_string());
            } else {
                self.path_tracking_truncated = true;
            }
            self.derivations_built = self.derivations_built.saturating_add(1);
            return;
        }
        if let Some(path) = extract_inbound_copy_store_path(line) {
            if self.seen_copied.contains(path) {
                return;
            }
            if self.seen_copied.len() < MAX_TRACKED_PATHS {
                self.seen_copied.insert(path.to_string());
            } else {
                self.path_tracking_truncated = true;
            }
            self.paths_copied = self.paths_copied.saturating_add(1);
        }
    }

    pub fn saw_nix_activity(&self) -> bool {
        self.derivations_planned > 0
            || self.derivations_built > 0
            || self.paths_fetched_planned > 0
            || self.paths_copied > 0
    }

    pub fn finish(&mut self, command_invokes_nix: bool) -> Option<Box<NixBuildTelemetry>> {
        self.flush();
        if !command_invokes_nix && !self.saw_nix_activity() {
            return None;
        }
        let cache_status = if self.derivations_built > 0 {
            NixCacheStatus::Cold
        } else if self.paths_copied > 0 {
            NixCacheStatus::Substituted
        } else {
            // Silent success (`nix eval`, `--no-build`, `--quiet`, redirected output) and
            // plan-only aborts lack positive build/cache execution evidence.
            NixCacheStatus::Unknown
        };
        Some(Box::new(NixBuildTelemetry {
            derivations_planned: self.derivations_planned,
            derivations_built: self.derivations_built,
            paths_fetched_planned: self.paths_fetched_planned,
            paths_copied: self.paths_copied,
            cache_status,
            path_tracking_truncated: self.path_tracking_truncated,
        }))
    }
}

fn parse_these_count(line: &str, exact_suffix: &str) -> Option<u64> {
    let rest = line.strip_prefix("these ")?;
    let count_str = rest.strip_suffix(exact_suffix)?.trim();
    count_str.parse::<u64>().ok()
}

fn parse_these_prefix_count(line: &str, marker: &str) -> Option<u64> {
    let rest = line.strip_prefix("these ")?;
    let (count_str, after) = rest.split_once(' ')?;
    after
        .starts_with(marker)
        .then(|| count_str.parse::<u64>().ok())?
}

fn extract_quoted_store_path<'a>(line: &'a str, prefix: &str) -> Option<&'a str> {
    let rest = line.strip_prefix(prefix)?;
    let (path, _) = rest.split_once('\'')?;
    path.starts_with("/nix/store/").then_some(path)
}

/// Extract the store path from an inbound substitution line:
/// `copying path '/nix/store/...' from '<non-empty-source>'...`.
///
/// Rejects outbound copies (`copying path '/nix/store/...' to '...'`) and incomplete lines.
fn extract_inbound_copy_store_path(line: &str) -> Option<&str> {
    let rest = line.strip_prefix("copying path '")?;
    let (path, after_path) = rest.split_once('\'')?;
    if !path.starts_with("/nix/store/") {
        return None;
    }
    let after_from = after_path.strip_prefix(" from '")?;
    let (source, _) = after_from.split_once('\'')?;
    (!source.is_empty()).then_some(path)
}

fn strip_ansi(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    let mut chars = input.chars().peekable();
    while let Some(ch) = chars.next() {
        if ch == '\x1b' && chars.peek() == Some(&'[') {
            let _ = chars.next();
            for next in chars.by_ref() {
                if ('@'..='~').contains(&next) {
                    break;
                }
            }
        } else {
            out.push(ch);
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn vec_strings(items: &[&str]) -> Vec<String> {
        items.iter().map(|s| (*s).to_string()).collect()
    }

    #[test]
    fn command_invokes_nix_detects_direct_and_wrapped_calls_without_false_positives() {
        assert!(command_invokes_nix(&vec_strings(&[
            "nix",
            "build",
            "-L",
            "--no-link",
            ".#checks.x86_64-linux.edge.driver"
        ])));
        assert!(command_invokes_nix(&vec_strings(&[
            "/nix/store/abc-python3/bin/python3",
            "scripts/gate_phase.py",
            "--worker",
            "/tmp/usage.json",
            "--",
            "nix",
            "build",
            "-L",
            "--no-link",
            "--max-jobs",
            "1",
            "--cores",
            "4",
            ".#checks.x86_64-linux.deployment.driver",
        ])));
        assert!(command_invokes_nix(&vec_strings(&[
            "env",
            "FOO=1",
            "nix",
            "flake",
            "check",
            "--no-build"
        ])));
        assert!(command_invokes_nix(&vec_strings(&[
            "time",
            "-p",
            "nixos-rebuild",
            "build"
        ])));
        assert!(command_invokes_nix(&vec_strings(&[
            "timeout", "600", "env", "-C", "/tmp", "FOO=1", "nix", "build", ".#foo"
        ])));

        // Negative controls: Cargo crates or arguments named "nix" must not match.
        assert!(!command_invokes_nix(&vec_strings(&[
            "cargo", "test", "-p", "nix", "--locked"
        ])));
        assert!(!command_invokes_nix(&vec_strings(&[
            "cargo",
            "clippy",
            "--workspace",
            "--all-targets"
        ])));
        assert!(!command_invokes_nix(&vec_strings(&[
            "git",
            "commit",
            "-m",
            "nix build"
        ])));
    }

    #[test]
    fn daemon_sampler_reads_current_not_lifetime_peak_and_tracks_combined_peak() {
        let tmp = tempfile::tempdir().unwrap();
        let daemon = tmp.path().join("nix-daemon.service");
        let client = tmp.path().join("lab-gate-1.service");
        std::fs::create_dir_all(&daemon).unwrap();
        std::fs::create_dir_all(&client).unwrap();

        // Huge lifetime memory.peak must NEVER leak into per-run telemetry.
        std::fs::write(daemon.join("memory.peak"), "23469121536\n").unwrap();
        std::fs::write(daemon.join("memory.swap.peak"), "2471301120\n").unwrap();

        // Baseline: daemon idle at 50 MiB, client at 100 MiB.
        std::fs::write(daemon.join("memory.current"), "52428800\n").unwrap();
        std::fs::write(daemon.join("memory.swap.current"), "4194304\n").unwrap();
        std::fs::write(client.join("memory.current"), "104857600\n").unwrap();

        let mut sampler = NixDaemonSampler::new(daemon.clone(), true);
        sampler.sample(Some(&client));

        // Sample 2: client peaks at 4.5 GiB while daemon is 1 GiB -> combined = 5.5 GiB.
        std::fs::write(client.join("memory.current"), "4831838208\n").unwrap();
        std::fs::write(daemon.join("memory.current"), "1073741824\n").unwrap();
        std::fs::write(daemon.join("memory.swap.current"), "104857600\n").unwrap();
        sampler.sample(Some(&client));

        // Sample 3: client drops to 500 MiB while daemon peaks at 7 GiB -> combined = 7.5 GiB.
        std::fs::write(client.join("memory.current"), "524288000\n").unwrap();
        std::fs::write(daemon.join("memory.current"), "7516192768\n").unwrap();
        std::fs::write(daemon.join("memory.swap.current"), "536870912\n").unwrap();
        sampler.sample(Some(&client));

        let result = sampler.finish().unwrap();
        assert_eq!(result.scope, NixDaemonScope::SharedDaemonExclusiveGate);
        assert_eq!(result.memory_baseline_bytes, 52_428_800);
        assert_eq!(result.memory_peak_bytes, 7_516_192_768);
        assert_eq!(result.swap_baseline_bytes, Some(4_194_304));
        assert_eq!(result.swap_peak_bytes, Some(536_870_912));
        // Combined peak is 7.5 GiB (simultaneous), NOT sum of separate peaks (4.5 + 7 = 11.5 GiB).
        assert_eq!(
            result.combined_memory_peak_bytes,
            Some(524_288_000 + 7_516_192_768)
        );
        assert_eq!(result.sample_count, 3);

        // Concurrent gate labels shared daemon scope explicitly.
        let mut concurrent = NixDaemonSampler::new(daemon, false);
        concurrent.sample(Some(&client));
        assert_eq!(
            concurrent.finish().unwrap().scope,
            NixDaemonScope::SharedDaemonConcurrentGate
        );
    }

    #[test]
    fn build_observer_distinguishes_observed_activity_from_plans_and_silent_runs() {
        // Cold build with ANSI escapes, chunk boundary split, and prefixed build logs.
        let mut cold = NixBuildObserver::new();
        cold.feed_chunk(
            true,
            b"\x1b[32mthese 12 derivations will be built:\x1b[0m\n  /nix/store/aaa-foo.drv\n",
        );
        cold.feed_chunk(
            true,
            b"these 3 paths will be fetched (12.4 MiB download, 45.0 MiB unpacked):\n",
        );
        cold.feed_chunk(
            true,
            b"copying path '/nix/store/111-dep' from 'https://cache.nixos.org'...\n",
        );
        cold.feed_chunk(true, b"building '/nix/store/aaa-f");
        cold.feed_chunk(true, b"oo.drv'...\nbuilding '/nix/store/bbb-bar.drv'...\n");
        // Build log line from inside a derivation with `drv> ` prefix must not double-count.
        cold.feed_chunk(true, b"foo> building '/nix/store/ccc-fake.drv'...\n");
        // Duplicate building line for the same drv must deduplicate.
        cold.feed_chunk(true, b"building '/nix/store/aaa-foo.drv'...\n");

        let cold_tel = cold.finish(true).unwrap();
        assert_eq!(
            *cold_tel,
            NixBuildTelemetry {
                derivations_planned: 12,
                derivations_built: 2,
                paths_fetched_planned: 3,
                paths_copied: 1,
                cache_status: NixCacheStatus::Cold,
                path_tracking_truncated: false,
            }
        );

        // Substituted-only build (binary cache copy observed, zero local derivation builds).
        let mut sub = NixBuildObserver::new();
        sub.feed_chunk(
            true,
            b"this path will be fetched (2.1 MiB download, 8.0 MiB unpacked):\n",
        );
        sub.feed_chunk(
            true,
            b"copying path '/nix/store/222-pkg' from 'https://cache.example.invalid/lab'...\n",
        );
        let sub_tel = sub.finish(true).unwrap();
        assert_eq!(sub_tel.cache_status, NixCacheStatus::Substituted);
        assert_eq!(sub_tel.paths_fetched_planned, 1);
        assert_eq!(sub_tel.paths_copied, 1);
        assert!(!sub_tel.path_tracking_truncated);

        // Outbound `nix copy --to` and incomplete copy lines must NOT count as Substituted.
        let mut outbound = NixBuildObserver::new();
        outbound.feed_chunk(
            true,
            b"copying path '/nix/store/333-pkg' to 'ssh://cache.example.invalid'...\n\
              copying path '/nix/store/444-pkg'...\n\
              copying path '/nix/store/555-pkg' from ''...\n\
              copying path '/nix/store/666-pkg' from 'unterminated\n",
        );
        assert_eq!(
            *outbound.finish(true).unwrap(),
            NixBuildTelemetry {
                derivations_planned: 0,
                derivations_built: 0,
                paths_fetched_planned: 0,
                paths_copied: 0,
                cache_status: NixCacheStatus::Unknown,
                path_tracking_truncated: false,
            }
        );

        // Silent successful nix eval / --no-build / redirected nix build must stay Unknown
        // rather than fabricating positive Cached evidence.
        let mut silent = NixBuildObserver::new();
        assert_eq!(
            *silent.finish(true).unwrap(),
            NixBuildTelemetry {
                derivations_planned: 0,
                derivations_built: 0,
                paths_fetched_planned: 0,
                paths_copied: 0,
                cache_status: NixCacheStatus::Unknown,
                path_tracking_truncated: false,
            }
        );

        // Plan-only aborted build (planned derivations printed, aborted before any `building`).
        let mut aborted_build = NixBuildObserver::new();
        aborted_build.feed_chunk(true, b"these 7 derivations will be built:\n");
        assert_eq!(
            *aborted_build.finish(true).unwrap(),
            NixBuildTelemetry {
                derivations_planned: 7,
                derivations_built: 0,
                paths_fetched_planned: 0,
                paths_copied: 0,
                cache_status: NixCacheStatus::Unknown,
                path_tracking_truncated: false,
            }
        );

        // Plan-only aborted fetch (planned paths printed, aborted before any `copying path`).
        let mut aborted_fetch = NixBuildObserver::new();
        aborted_fetch.feed_chunk(
            true,
            b"these 4 paths will be fetched (1.0 MiB download, 2.0 MiB unpacked):\n",
        );
        assert_eq!(
            *aborted_fetch.finish(true).unwrap(),
            NixBuildTelemetry {
                derivations_planned: 0,
                derivations_built: 0,
                paths_fetched_planned: 4,
                paths_copied: 0,
                cache_status: NixCacheStatus::Unknown,
                path_tracking_truncated: false,
            }
        );

        // Non-Nix command with no Nix output -> None.
        let mut cargo = NixBuildObserver::new();
        cargo.feed_chunk(false, b"   Compiling order-up-gate v0.1.0\n");
        assert_eq!(cargo.finish(false), None);
    }

    #[test]
    fn build_observer_signals_path_tracking_truncation_past_cap() {
        let mut obs = NixBuildObserver::new();
        for i in 0..MAX_TRACKED_PATHS {
            let line = format!("building '/nix/store/{i:032}-pkg.drv'...\n");
            obs.feed_chunk(true, line.as_bytes());
        }
        // Duplicate of an already-tracked path at the cap does not trigger truncation.
        obs.feed_chunk(
            true,
            b"building '/nix/store/00000000000000000000000000000000-pkg.drv'...\n",
        );
        assert!(!obs.path_tracking_truncated);
        assert_eq!(obs.derivations_built, MAX_TRACKED_PATHS as u64);

        // First unseen path past the cap sets path_tracking_truncated and counts approximately.
        obs.feed_chunk(true, b"building '/nix/store/overflow-one.drv'...\n");
        obs.feed_chunk(true, b"building '/nix/store/overflow-one.drv'...\n");
        let tel = obs.finish(true).unwrap();
        assert!(tel.path_tracking_truncated);
        assert_eq!(tel.derivations_built, MAX_TRACKED_PATHS as u64 + 2);
        assert_eq!(tel.cache_status, NixCacheStatus::Cold);
    }

    #[test]
    fn daemon_sampler_recovers_when_socket_activated_cgroup_appears_mid_run() {
        let tmp = tempfile::tempdir().unwrap();
        let daemon = tmp.path().join("nix-daemon.service");
        let client = tmp.path().join("lab-gate-1.service");
        std::fs::create_dir_all(&client).unwrap();
        std::fs::write(client.join("memory.current"), "100000000\n").unwrap();

        // Pre-spawn sample: socket-activated nix-daemon cgroup does not exist yet.
        let mut sampler = NixDaemonSampler::new(daemon.clone(), true);
        sampler.sample(Some(&client));
        assert_eq!(sampler.sample_count, 0);

        // Mid-run: nix-daemon starts and creates its cgroup.
        std::fs::create_dir_all(&daemon).unwrap();
        std::fs::write(daemon.join("memory.current"), "40000000\n").unwrap();
        std::fs::write(daemon.join("memory.swap.current"), "0\n").unwrap();
        sampler.sample(Some(&client));

        // Peak during build.
        std::fs::write(daemon.join("memory.current"), "2500000000\n").unwrap();
        std::fs::write(daemon.join("memory.swap.current"), "16000000\n").unwrap();
        sampler.sample(Some(&client));

        let tel = sampler.finish().unwrap();
        assert_eq!(tel.scope, NixDaemonScope::SharedDaemonExclusiveGate);
        assert_eq!(tel.memory_baseline_bytes, 40_000_000);
        assert_eq!(tel.memory_peak_bytes, 2_500_000_000);
        assert_eq!(tel.swap_baseline_bytes, Some(0));
        assert_eq!(tel.swap_peak_bytes, Some(16_000_000));
        assert_eq!(tel.combined_memory_peak_bytes, Some(2_600_000_000));
        assert_eq!(tel.sample_count, 2);

        // Never-started cgroup yields None cleanly.
        let mut absent = NixDaemonSampler::new(tmp.path().join("never-started"), false);
        absent.sample(Some(&client));
        assert_eq!(absent.finish(), None);
        assert_eq!(
            default_nix_daemon_cgroup(),
            Some(PathBuf::from(DEFAULT_NIX_DAEMON_CGROUP))
        );
    }
}
