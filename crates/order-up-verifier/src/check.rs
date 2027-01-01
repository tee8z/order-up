//! Credential-free isolated verifier (`order-up-expo`).

use std::collections::{BTreeMap, BTreeSet};
use std::io::{BufRead, BufReader, Read, Write};
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
use std::os::unix::io::FromRawFd;
use std::os::unix::process::CommandExt;
use std::path::{Component, Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::OnceLock;
use std::time::{Duration, Instant};

use anyhow::{anyhow, bail, ensure, Result};
use order_up_adapters::command::TokioCommandRunner;
use order_up_adapters::verifier::{
    is_valid_acceptance_test_name, ACCEPTANCE_TESTS_STAGE_NAME, MAX_ACCEPTANCE_TESTS,
};
use order_up_core::config::{PolicyReview, PolicyReviewScope};
use order_up_policy::dead_dep_items::{
    scan_dead_dependency_items_full_sweep, scan_dead_dependency_items_git, DeadDependencyItem,
};
use order_up_policy::integrity::{
    is_protected_path, parse_git_diff_raw_z, protected_diff_entries_for_target, RawDiffEntry,
};
use order_up_policy::scope::{
    partition_stages_by_scope, resolve_cargo_workspace, resolve_scope_for_scheduled_trigger,
    resolve_scope_for_stages, ResolvedScope,
};
use order_up_policy::stages::{
    plan_from_repo_with_fallback, DeadDependencyItemsMode, StagePlan, ALLOWED_PHASE_TIERS,
    LEGACY_MANIFEST, MANIFEST, ORDERUP_MANIFEST,
};
use regex::Regex;
use serde_json::{Map, Value};
use sha2::{Digest, Sha256};
use tempfile::Builder as TempBuilder;

use crate::browser::{self, UnavailableKind};
use crate::candidate_paths::{self, json_strict_int};
use crate::fuzz;
use crate::parts;
use crate::projects::{
    build_env, build_env_matrix, deployment_receipt, digest, target, warm_commands,
};
use crate::tasks;

mod local_artifacts;
mod reviewed_cook_nix;
mod reviewed_doctests;
mod reviewed_nix_modules;

pub const DEFAULT_INPUT: &str = "/var/lib/paseo-kitchen/inputs";
pub const DEFAULT_WORKSPACE: &str = "/var/lib/paseo-kitchen/checks";
pub const STAGE_FAILED: i32 = 20;
pub const SHARD_GRACE_SECONDS: u64 = 6;
pub const MAX_SHARDS: i64 = 16;
pub const SLOT_UNIT_CORES: i64 = 8;
const PHASES: &[&str] = &[
    "quick",
    "verification",
    "regression-proof",
    "bootstrap-verify",
    "lint-proof",
    "extended",
    "scheduled",
    "pre-release",
    "post-staging-deploy",
];

static STOPPING: AtomicBool = AtomicBool::new(false);

extern "C" fn handle_sigterm(_sig: libc::c_int) {
    STOPPING.store(true, Ordering::SeqCst);
}

pub fn install_stopping() {
    STOPPING.store(false, Ordering::SeqCst);
    // SAFETY: installing a signal handler that only performs an atomic store.
    unsafe {
        let mut act: libc::sigaction = std::mem::zeroed();
        act.sa_sigaction = handle_sigterm as *const () as usize;
        act.sa_flags = 0;
        libc::sigemptyset(&mut act.sa_mask);
        libc::sigaction(libc::SIGTERM, &act, std::ptr::null_mut());
    }
}

fn check_stopping() -> Result<()> {
    if STOPPING.load(Ordering::SeqCst) {
        bail!("Verification received signal {}", libc::SIGTERM);
    }
    Ok(())
}

fn name_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| Regex::new(r"^[a-z][a-z0-9-]{0,31}$").expect("valid regex"))
}

fn hex40_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| Regex::new(r"^[a-f0-9]{40}$").expect("valid regex"))
}

fn warmup_ext_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| Regex::new(r"^(?:\.[A-Za-z0-9]+){1,2}$").expect("valid regex"))
}

#[derive(Debug)]
pub enum StageRunError {
    CommandFailed(String),
    Internal(anyhow::Error),
}

impl From<anyhow::Error> for StageRunError {
    fn from(value: anyhow::Error) -> Self {
        Self::Internal(value)
    }
}

#[derive(Debug)]
pub struct StageFailure {
    pub stage: String,
    pub start: Option<i64>,
    pub end: Option<i64>,
    pub message: String,
    pub browser: Option<BTreeMap<String, i64>>,
    pub browser_error: Option<UnavailableKind>,
    pub ui_fuzz: Option<Box<order_up_adapters::verifier::UiFuzzEvidence>>,
    pub acceptance_tests: Option<BTreeMap<String, String>>,
    pub phase_durations_ms: BTreeMap<String, u64>,
    pub skipped_phases: Vec<String>,
}

pub fn position() -> Option<i64> {
    // SAFETY: lseek(1, 0, SEEK_CUR) is side-effect-free and returns -1 on pipes.
    let off = unsafe { libc::lseek(1, 0, libc::SEEK_CUR) };
    if off < 0 {
        None
    } else {
        Some(off)
    }
}

pub fn stage_check(stage: &Value) -> Result<Value> {
    let obj = stage
        .as_object()
        .filter(|o| o.contains_key("argv"))
        .ok_or_else(|| anyhow!("This stage is not runnable on the verifier"))?;
    let env = build_env(obj.get("env"))?;
    let env_json: Map<String, Value> = env
        .into_iter()
        .map(|(k, v)| (k, Value::String(v)))
        .collect();
    let env_matrix = build_env_matrix(obj.get("env_matrix"))?;
    let mut check = Map::new();
    check.insert(
        "name".into(),
        obj.get("name")
            .cloned()
            .unwrap_or_else(|| Value::String(String::new())),
    );
    check.insert(
        "cwd".into(),
        obj.get("cwd")
            .cloned()
            .unwrap_or_else(|| Value::String(".".to_owned())),
    );
    check.insert("argv".into(), obj["argv"].clone());
    check.insert("env".into(), Value::Object(env_json));
    if !env_matrix.is_empty() {
        let matrix_json: Vec<Value> = env_matrix
            .into_iter()
            .map(|entry| {
                Value::Object(
                    entry
                        .into_iter()
                        .map(|(k, v)| (k, Value::String(v)))
                        .collect(),
                )
            })
            .collect();
        check.insert("env_matrix".into(), Value::Array(matrix_json));
    }
    for key in [
        "jobs_per_shard",
        "shard_flag",
        "results_glob",
        "merge_argv",
        "warmup_artifact",
        "warmup_into",
    ] {
        if let Some(val) = obj.get(key) {
            check.insert(key.to_owned(), val.clone());
        }
    }
    Ok(Value::Object(check))
}

pub fn shard_argv(check: &Value, k: i64, shards: i64) -> Result<Vec<String>> {
    let mut argv: Vec<String> = check
        .get("argv")
        .and_then(Value::as_array)
        .ok_or_else(|| anyhow!("Missing check argv"))?
        .iter()
        .map(|v| {
            v.as_str()
                .map(ToOwned::to_owned)
                .ok_or_else(|| anyhow!("Non-string argv item"))
        })
        .collect::<Result<Vec<_>>>()?;
    if argv.is_empty() || argv[0].trim().is_empty() {
        bail!("Check argv must not be empty");
    }
    if shards == 1 {
        return Ok(argv);
    }
    let flag = check
        .get("shard_flag")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| anyhow!("This stage cannot be sharded"))?;
    let expanded = flag
        .replace("{k}", &k.to_string())
        .replace("{n}", &shards.to_string());
    argv.extend(expanded.split_whitespace().map(ToOwned::to_owned));
    Ok(argv)
}

pub fn contained(root: &Path, path: &Path) -> Result<PathBuf> {
    let canon_root = std::fs::canonicalize(root)?;
    let resolved = resolve_realpath(path)?;
    if resolved != canon_root && !resolved.starts_with(&canon_root) {
        bail!("Path escapes its tree: {}", path.display());
    }
    Ok(resolved)
}

fn resolve_realpath(path: &Path) -> Result<PathBuf> {
    if let Ok(c) = std::fs::canonicalize(path) {
        return Ok(c);
    }
    let mut suffix: Vec<String> = Vec::new();
    let mut cur = path.to_path_buf();
    loop {
        if let Ok(canon) = std::fs::canonicalize(&cur) {
            let mut out = canon;
            for comp in suffix.into_iter().rev() {
                if comp == ".." {
                    out.pop();
                } else if comp != "." && !comp.is_empty() {
                    out.push(comp);
                }
            }
            return Ok(out);
        }
        let name = cur
            .file_name()
            .ok_or_else(|| anyhow!("Cannot resolve path {}", path.display()))?
            .to_string_lossy()
            .into_owned();
        suffix.push(name);
        if !cur.pop() {
            bail!("Cannot resolve path {}", path.display());
        }
    }
}

pub fn apply_warmup(check: &Value, tree: &Path, artifact: Option<&Path>) -> Result<()> {
    let Some(warmup_into) = check
        .get("warmup_into")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
    else {
        return Ok(());
    };
    let Some(source) = artifact else {
        println!("WARMUP not staged, building cold");
        let _ = std::io::stdout().flush();
        return Ok(());
    };
    if !source.is_file() {
        println!("WARMUP absent, building cold: {}", source.display());
        let _ = std::io::stdout().flush();
        return Ok(());
    }
    let cwd = check.get("cwd").and_then(Value::as_str).unwrap_or(".");
    let root = std::fs::canonicalize(tree)?;
    let into = contained(&root, &tree.join(cwd).join(warmup_into))?;
    std::fs::create_dir_all(&into)?;
    println!("WARMUP {} -> {}", source.display(), into.display());
    let _ = std::io::stdout().flush();

    let mut cmd = Command::new("tar");
    cmd.args([
        "--extract",
        "--no-same-owner",
        "--no-same-permissions",
        "--file",
    ])
    .arg(source)
    .arg("--directory")
    .arg(&into);
    if source.extension().and_then(|e| e.to_str()) == Some("zst") {
        cmd.arg("--zstd");
    }
    let status = cmd.status()?;
    ensure!(status.success(), "Warmup tar extraction failed");
    Ok(())
}

fn glob_matches(pattern: &str, rel_path: &str) -> bool {
    let pat_parts: Vec<&str> = pattern.split('/').filter(|s| !s.is_empty()).collect();
    let path_parts: Vec<&str> = rel_path.split('/').filter(|s| !s.is_empty()).collect();
    glob_parts_match(&pat_parts, &path_parts)
}

fn glob_parts_match(pat: &[&str], path: &[&str]) -> bool {
    if pat.is_empty() {
        return path.is_empty();
    }
    if pat[0] == "**" {
        if glob_parts_match(&pat[1..], path) {
            return true;
        }
        if !path.is_empty() {
            return glob_parts_match(pat, &path[1..]);
        }
        return false;
    }
    if path.is_empty() {
        return false;
    }
    segment_match(pat[0].as_bytes(), path[0].as_bytes()) && glob_parts_match(&pat[1..], &path[1..])
}

fn segment_match(pat: &[u8], text: &[u8]) -> bool {
    let (mut p, mut t) = (0usize, 0usize);
    let (mut star_p, mut star_t) = (None, 0usize);
    while t < text.len() {
        if p < pat.len() && (pat[p] == b'?' || pat[p] == text[t]) {
            p += 1;
            t += 1;
        } else if p < pat.len() && pat[p] == b'*' {
            star_p = Some(p);
            star_t = t;
            p += 1;
        } else if let Some(sp) = star_p {
            p = sp + 1;
            star_t += 1;
            t = star_t;
        } else {
            return false;
        }
    }
    while p < pat.len() && pat[p] == b'*' {
        p += 1;
    }
    p == pat.len()
}

fn walk_glob_matches(
    root: &Path,
    base: &Path,
    pattern: &str,
    out: &mut Vec<PathBuf>,
) -> Result<()> {
    if !base.is_dir() {
        return Ok(());
    }
    let mut stack = vec![base.to_path_buf()];
    while let Some(dir) = stack.pop() {
        let mut entries: Vec<_> = std::fs::read_dir(&dir)?.filter_map(|e| e.ok()).collect();
        entries.sort_by_key(|e| e.file_name());
        for entry in entries {
            let p = entry.path();
            let ft = entry.file_type()?;
            if ft.is_dir() {
                stack.push(p);
            } else {
                let rel = p.strip_prefix(base)?.to_string_lossy();
                if glob_matches(pattern, &rel) {
                    let _ = contained(root, &p)?;
                    out.push(p);
                }
            }
        }
    }
    out.sort();
    Ok(())
}

fn read_full_or_eof(reader: &mut impl Read, buf: &mut [u8]) -> std::io::Result<usize> {
    let mut filled = 0;
    while filled < buf.len() {
        match reader.read(&mut buf[filled..]) {
            Ok(0) => break,
            Ok(n) => filled += n,
            Err(err) if err.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(err) => return Err(err),
        }
    }
    Ok(filled)
}

fn files_equal_streaming(a: &Path, b: &Path) -> Result<bool> {
    let mut fa = std::fs::File::open(a)?;
    let mut fb = std::fs::File::open(b)?;
    if fa.metadata()?.len() != fb.metadata()?.len() {
        return Ok(false);
    }
    let mut buf_a = [0u8; 64 * 1024];
    let mut buf_b = [0u8; 64 * 1024];
    loop {
        let n_a = read_full_or_eof(&mut fa, &mut buf_a)?;
        let n_b = read_full_or_eof(&mut fb, &mut buf_b)?;
        if n_a != n_b || buf_a[..n_a] != buf_b[..n_b] {
            return Ok(false);
        }
        if n_a == 0 {
            return Ok(true);
        }
    }
}

pub fn collect_results(check: &Value, trees: &[PathBuf], primary: &Path) -> Result<()> {
    let Some(pattern) = check
        .get("results_glob")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
    else {
        return Ok(());
    };
    let cwd = check.get("cwd").and_then(Value::as_str).unwrap_or(".");
    let root = std::fs::canonicalize(primary)?;
    for tree in trees.iter().skip(1) {
        let tree_root = std::fs::canonicalize(tree)?;
        let source_root = tree_root.join(cwd);
        let mut matches = Vec::new();
        walk_glob_matches(&tree_root, &source_root, pattern, &mut matches)?;
        for source in matches {
            let _ = contained(&tree_root, &source)?;
            let rel = source.strip_prefix(&source_root)?;
            let destination = contained(&root, &primary.join(cwd).join(rel))?;
            if destination.exists() {
                if files_equal_streaming(&source, &destination)? {
                    continue;
                }
                bail!("Conflicting shard result: {}", destination.display());
            }
            if let Some(parent) = destination.parent() {
                std::fs::create_dir_all(parent)?;
            }
            std::fs::copy(&source, &destination)?;
            println!("COLLECT {}", destination.strip_prefix(&root)?.display());
            let _ = std::io::stdout().flush();
        }
    }
    Ok(())
}

pub fn stop_shards(running: &mut [Child]) {
    for child in running.iter_mut() {
        if matches!(child.try_wait(), Ok(None)) {
            let pid = child.id() as libc::pid_t;
            // SAFETY: each shard ran setsid() so its pid is its own process group id.
            unsafe {
                libc::killpg(pid, libc::SIGTERM);
            }
        }
    }
    let deadline = Instant::now() + Duration::from_secs(SHARD_GRACE_SECONDS);
    for child in running.iter_mut() {
        while matches!(child.try_wait(), Ok(None)) {
            if Instant::now() >= deadline {
                let pid = child.id() as libc::pid_t;
                // SAFETY: escalate to SIGKILL on the shard's own session group.
                unsafe {
                    libc::killpg(pid, libc::SIGKILL);
                }
                let _ = child.wait();
                break;
            }
            order_up_gate::wait_for_child_exit(
                [child.id()],
                deadline.saturating_duration_since(Instant::now()),
            );
        }
    }
}

const DEFAULT_VERIFIER_SCCACHE_SIZE: &str = "25G";
const DEFAULT_VERIFIER_SCCACHE_IDLE_SECS: &str = "60";
const DEFAULT_VERIFIER_DEBUG_INFO: &str = "line-tables-only";

fn host_linux_cargo_target_env_prefix() -> Option<&'static str> {
    if cfg!(all(target_os = "linux", target_arch = "x86_64")) {
        Some("CARGO_TARGET_X86_64_UNKNOWN_LINUX_GNU")
    } else if cfg!(all(target_os = "linux", target_arch = "aarch64")) {
        Some("CARGO_TARGET_AARCH64_UNKNOWN_LINUX_GNU")
    } else {
        None
    }
}

fn find_executable_in_path(path_env: &str, name: &str) -> Option<PathBuf> {
    for dir in std::env::split_paths(path_env) {
        if dir.as_os_str().is_empty() {
            continue;
        }
        let candidate = dir.join(name);
        if let Ok(meta) = std::fs::metadata(&candidate) {
            if meta.is_file() && (meta.permissions().mode() & 0o111) != 0 {
                return Some(std::fs::canonicalize(&candidate).unwrap_or(candidate));
            }
        }
    }
    None
}

/// Apply compact debuginfo and fast host linker (`clang` + `mold`) defaults to
/// a verifier stage environment without overriding explicit caller or stage
/// configuration.
///
/// Precedence for host-target linking:
/// 1. Explicit wrapper variables (`ORDER_UP_VERIFIER_LINKER` and `ORDER_UP_VERIFIER_MOLD`)
/// 2. Container-provided target-scoped Cargo variables (`CARGO_TARGET_<HOST>_LINKER` / `_RUSTFLAGS`)
/// 3. Auto-detected `clang` + `mold` on `PATH` (unless `ORDER_UP_VERIFIER_DISABLE_MOLD=1`)
pub(crate) fn configure_verifier_rust_defaults_with_lookup<F>(
    environment: &mut BTreeMap<String, String>,
    target_prefix: Option<&str>,
    mut lookup: F,
) where
    F: FnMut(&str) -> Option<String>,
{
    let non_empty =
        |val: Option<String>| val.map(|s| s.trim().to_owned()).filter(|s| !s.is_empty());
    for key in ["CARGO_PROFILE_DEV_DEBUG", "CARGO_PROFILE_TEST_DEBUG"] {
        environment.entry(key.into()).or_insert_with(|| {
            non_empty(lookup(key)).unwrap_or_else(|| DEFAULT_VERIFIER_DEBUG_INFO.to_owned())
        });
    }
    let Some(prefix) = target_prefix else {
        return;
    };
    let linker_key = format!("{prefix}_LINKER");
    let rustflags_key = format!("{prefix}_RUSTFLAGS");
    let explicit_linker = non_empty(lookup("ORDER_UP_VERIFIER_LINKER"));
    let explicit_mold = non_empty(lookup("ORDER_UP_VERIFIER_MOLD"));
    if let (Some(linker), Some(mold)) = (explicit_linker, explicit_mold) {
        environment.entry(linker_key).or_insert(linker);
        environment
            .entry(rustflags_key)
            .or_insert_with(|| format!("-C link-arg=-fuse-ld={mold}"));
        return;
    }
    let container_linker = non_empty(lookup(&linker_key));
    let container_rustflags = non_empty(lookup(&rustflags_key));
    if container_linker.is_some() || container_rustflags.is_some() {
        if let Some(linker) = container_linker {
            environment.entry(linker_key).or_insert(linker);
        }
        if let Some(rustflags) = container_rustflags {
            environment.entry(rustflags_key).or_insert(rustflags);
        }
        return;
    }
    if non_empty(lookup("ORDER_UP_VERIFIER_DISABLE_MOLD")).as_deref() == Some("1") {
        return;
    }
    if let Some(path_env) = environment
        .get("PATH")
        .cloned()
        .or_else(|| non_empty(lookup("PATH")))
    {
        if let (Some(clang), Some(mold)) = (
            find_executable_in_path(&path_env, "clang"),
            find_executable_in_path(&path_env, "mold"),
        ) {
            environment
                .entry(linker_key)
                .or_insert_with(|| clang.to_string_lossy().into_owned());
            environment
                .entry(rustflags_key)
                .or_insert_with(|| format!("-C link-arg=-fuse-ld={}", mold.display()));
        }
    }
}

pub(crate) fn configure_verifier_rust_defaults(environment: &mut BTreeMap<String, String>) {
    configure_verifier_rust_defaults_with_lookup(
        environment,
        host_linux_cargo_target_env_prefix(),
        |key| std::env::var(key).ok(),
    );
}

/// Trusted `mr-boxington` (`mbx`) cache backend configuration parsed from the
/// verifier wrapper or K8s pod template environment.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct MbxVerifierConfig {
    pub shim_dir: Option<PathBuf>,
    pub cache_dir: Option<PathBuf>,
    pub linker: Option<String>,
    pub gc_max_total_size: Option<String>,
    pub gc_min_free_size: Option<String>,
    pub share_workspace_root: Option<String>,
    pub shared_incremental: Option<String>,
    pub remote_url: Option<String>,
    pub remote_namespace: Option<String>,
    pub remote_mode: Option<String>,
    pub remote_trust_writes: Option<String>,
    pub remote_token_file: Option<PathBuf>,
    pub disable_mold: bool,
    pub explicit_mold: Option<String>,
}

fn validate_mbx_abs_path(raw: &str) -> Option<PathBuf> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return None;
    }
    let path = PathBuf::from(trimmed);
    if !path.is_absolute() || path.components().any(|c| matches!(c, Component::ParentDir)) {
        return None;
    }
    Some(path)
}

fn validate_mbx_remote_url(raw: &str) -> Option<String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed.bytes().any(|b| b.is_ascii_whitespace() || b < 0x20) {
        return None;
    }
    let rest = if let Some(r) = trimmed.strip_prefix("https://") {
        r
    } else if let Some(r) = trimmed.strip_prefix("s3://") {
        r
    } else if let Some(r) = trimmed.strip_prefix("oci://") {
        r
    } else if let Some(r) = trimmed.strip_prefix("http://") {
        // Plain HTTP is only permitted for loopback test/local endpoints.
        if !(r.starts_with("127.0.0.1") || r.starts_with("localhost") || r.starts_with("[::1]")) {
            return None;
        }
        r
    } else {
        return None;
    };
    let authority = rest.split('/').next().unwrap_or("");
    if authority.is_empty() || authority.contains('@') {
        return None;
    }
    Some(trimmed.to_owned())
}

impl MbxVerifierConfig {
    pub(crate) fn from_env() -> Option<Self> {
        Self::from_lookup(|k| std::env::var(k).ok())
    }

    pub(crate) fn from_lookup<F>(mut lookup: F) -> Option<Self>
    where
        F: FnMut(&str) -> Option<String>,
    {
        let non_empty =
            |val: Option<String>| val.map(|s| s.trim().to_owned()).filter(|s| !s.is_empty());
        let backend =
            non_empty(lookup("ORDER_UP_VERIFIER_CACHE_BACKEND")).map(|s| s.to_ascii_lowercase());
        if let Some(ref b) = backend {
            if b != "mbx" {
                return None;
            }
        }
        let raw_remote_url = non_empty(lookup("MBX_REMOTE_URL"));
        if backend.is_none() && raw_remote_url.is_none() {
            return None;
        }
        let remote_url = match raw_remote_url {
            Some(raw) => Some(validate_mbx_remote_url(&raw)?),
            None => None,
        };
        let remote_mode = match non_empty(lookup("MBX_REMOTE_MODE")) {
            Some(mode) if matches!(mode.as_str(), "read-only" | "read-write" | "write-only") => {
                Some(mode)
            }
            Some(_) => return None,
            None => None,
        };
        let shim_dir = match non_empty(lookup("ORDER_UP_VERIFIER_MBX_SHIM_DIR")) {
            Some(raw) => Some(validate_mbx_abs_path(&raw)?),
            None => None,
        };
        let cache_dir = match non_empty(lookup("MBX_CACHE_DIR")) {
            Some(raw) => Some(validate_mbx_abs_path(&raw)?),
            None => None,
        };
        let remote_token_file = match non_empty(lookup("MBX_REMOTE_TOKEN_FILE")) {
            Some(raw) => Some(validate_mbx_abs_path(&raw)?),
            None => None,
        };
        Some(Self {
            shim_dir,
            cache_dir,
            linker: non_empty(lookup("MBX_LINKER")),
            gc_max_total_size: non_empty(lookup("MBX_GC_MAX_TOTAL_SIZE")),
            gc_min_free_size: non_empty(lookup("MBX_GC_MIN_FREE_SIZE")),
            share_workspace_root: non_empty(lookup("MBX_SHARE_WORKSPACE_ROOT")),
            shared_incremental: non_empty(lookup("MBX_SHARED_INCREMENTAL")),
            remote_url,
            remote_namespace: non_empty(lookup("MBX_REMOTE_NAMESPACE")),
            remote_mode,
            remote_trust_writes: non_empty(lookup("MBX_REMOTE_TRUST_WRITES")),
            remote_token_file,
            disable_mold: non_empty(lookup("ORDER_UP_VERIFIER_DISABLE_MOLD")).as_deref()
                == Some("1"),
            explicit_mold: non_empty(lookup("ORDER_UP_VERIFIER_MOLD")),
        })
    }
}

/// Configure `mr-boxington` (`mbx`) in the verifier stage environment.
/// Unsets `RUSTC_WRAPPER` so `mbx` does not defer to `sccache`, pins deterministic
/// CI/ephemeral-verifier defaults (disabling local incremental state bloat), and
/// routes native linking through `MBX_LINKER` when `mold` is available.
pub(crate) fn configure_verifier_mbx(
    environment: &mut BTreeMap<String, String>,
    cfg: &MbxVerifierConfig,
    target_prefix: Option<&str>,
) {
    environment.remove("RUSTC_WRAPPER");
    environment.retain(|k, _| !k.starts_with("SCCACHE_"));

    if let Some(ref shim_dir) = cfg.shim_dir {
        let shim_str = shim_dir.to_string_lossy().into_owned();
        environment.insert("ORDER_UP_VERIFIER_MBX_SHIM_DIR".into(), shim_str.clone());
        let existing = environment.get("PATH").cloned().unwrap_or_default();
        let already_first = existing.split(':').next() == Some(shim_str.as_str());
        if !already_first {
            let new_path = if existing.is_empty() {
                shim_str
            } else {
                format!("{shim_str}:{existing}")
            };
            environment.insert("PATH".into(), new_path);
        }
    }

    let cache_dir = cfg.cache_dir.clone().unwrap_or_else(|| {
        let home = environment
            .get("HOME")
            .cloned()
            .unwrap_or_else(|| "/var/lib/paseo-kitchen/checks".to_owned());
        PathBuf::from(home).join(".cache").join("mbx")
    });
    let _ = std::fs::create_dir_all(&cache_dir);
    environment.insert(
        "MBX_CACHE_DIR".into(),
        cache_dir.to_string_lossy().into_owned(),
    );
    environment.insert("MBX_DISPLAY".into(), "plain".into());
    environment.insert("MBX_SUMMARY".into(), "ci".into());
    environment.insert("MBX_SAVINGS".into(), "off".into());
    environment.insert("MBX_SCHEDULER_ENABLED".into(), "0".into());
    // Ephemeral verification checkouts are one-shot; avoid writing multi-GiB
    // private incremental state per checkout while keeping shared store reuse.
    environment.insert("MBX_LEARNED_INCREMENTAL".into(), "0".into());
    environment.insert("MBX_EAGER_INCREMENTAL".into(), "0".into());
    environment.insert(
        "MBX_SHARED_INCREMENTAL".into(),
        cfg.shared_incremental.clone().unwrap_or_else(|| "0".into()),
    );

    let resolved_linker = cfg.linker.clone().or_else(|| {
        if cfg.disable_mold {
            return None;
        }
        if let Some(ref mold) = cfg.explicit_mold {
            return Some(format!("path:{mold}"));
        }
        let path_env = environment.get("PATH")?;
        let mold = find_executable_in_path(path_env, "mold")?;
        Some(format!("path:{}", mold.display()))
    });
    if let Some(linker) = resolved_linker {
        let managed = linker != "system";
        environment.insert("MBX_LINKER".into(), linker);
        // Let mbx drive clang + mold directly without duplicating Cargo target
        // rustflags/linker settings.
        if managed {
            if let Some(prefix) = target_prefix {
                environment.remove(&format!("{prefix}_LINKER"));
                environment.remove(&format!("{prefix}_RUSTFLAGS"));
            }
        }
    }

    if let Some(ref v) = cfg.gc_max_total_size {
        environment.insert("MBX_GC_MAX_TOTAL_SIZE".into(), v.clone());
    }
    if let Some(ref v) = cfg.gc_min_free_size {
        environment.insert("MBX_GC_MIN_FREE_SIZE".into(), v.clone());
    }
    if let Some(ref v) = cfg.share_workspace_root {
        environment.insert("MBX_SHARE_WORKSPACE_ROOT".into(), v.clone());
    }
    if let Some(ref v) = cfg.remote_url {
        environment.insert("MBX_REMOTE_URL".into(), v.clone());
    }
    if let Some(ref v) = cfg.remote_namespace {
        environment.insert("MBX_REMOTE_NAMESPACE".into(), v.clone());
    }
    if let Some(ref v) = cfg.remote_mode {
        environment.insert("MBX_REMOTE_MODE".into(), v.clone());
    }
    if let Some(ref v) = cfg.remote_trust_writes {
        environment.insert("MBX_REMOTE_TRUST_WRITES".into(), v.clone());
    }
    if let Some(ref v) = cfg.remote_token_file {
        environment.insert(
            "MBX_REMOTE_TOKEN_FILE".into(),
            v.to_string_lossy().into_owned(),
        );
    }
}

/// Best-effort cleanup guard for a per-verifier isolated `sccache` daemon.
struct SccacheServerGuard {
    sccache_bin: String,
    uds_path: PathBuf,
}

impl Drop for SccacheServerGuard {
    fn drop(&mut self) {
        let _ = Command::new(&self.sccache_bin)
            .arg("--stop-server")
            .env("SCCACHE_SERVER_UDS", &self.uds_path)
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status();
        let _ = std::fs::remove_file(&self.uds_path);
    }
}

/// Trusted WebDAV `sccache` backend configuration passed from the pod template.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct SccacheWebdavConfig {
    pub endpoint: String,
    pub rw_mode: Option<String>,
    pub ignore_server_io_error: Option<String>,
}

impl SccacheWebdavConfig {
    fn from_env() -> Option<Self> {
        let endpoint = std::env::var("SCCACHE_WEBDAV_ENDPOINT")
            .ok()
            .map(|s| s.trim().to_owned())
            .filter(|s| !s.is_empty())?;
        let rw_mode = std::env::var("SCCACHE_WEBDAV_RW_MODE")
            .ok()
            .map(|s| s.trim().to_owned())
            .filter(|s| !s.is_empty());
        let ignore_server_io_error = std::env::var("SCCACHE_IGNORE_SERVER_IO_ERROR")
            .ok()
            .map(|s| s.trim().to_owned())
            .filter(|s| !s.is_empty());
        Some(Self {
            endpoint,
            rw_mode,
            ignore_server_io_error,
        })
    }
}

/// Read-only warm `target/` and `CARGO_HOME` seed directories mounted into a
/// sandbox pod and copied via reflink into the pod's writable workspace.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SeedConfig {
    pub target_seed_dir: Option<PathBuf>,
    pub cargo_seed_dir: Option<PathBuf>,
    pub target_dir: Option<PathBuf>,
    pub cargo_home: Option<PathBuf>,
    pub require_reflink: bool,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SeedOutcome {
    pub target_seed_used: Option<PathBuf>,
    pub cargo_seed_used: Option<PathBuf>,
    pub target_dir: Option<PathBuf>,
    pub cargo_home: Option<PathBuf>,
}

/// Optional sandbox execution controls injected by trusted pod configuration.
#[derive(Debug, Clone, Default)]
pub struct VerifyOptions {
    pub canonical_work_dir: Option<PathBuf>,
    pub normalize_mtimes: bool,
    pub seed: SeedConfig,
    pub extra_env: BTreeMap<String, String>,
}

/// Sub-stage workspace preparation timings recorded for verifier telemetry.
#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Serialize)]
pub struct VerifyTimings {
    pub git_checkout_ms: u64,
    pub mtime_normalize_ms: u64,
    pub seed_reflink_ms: u64,
}

fn elapsed_ms(started: Instant) -> u64 {
    started.elapsed().as_millis().min(u64::MAX as u128) as u64
}

fn set_file_mtime_seconds(path: &Path, secs: i64) -> Result<()> {
    use std::ffi::CString;
    use std::os::unix::ffi::OsStrExt;
    let c_path = CString::new(path.as_os_str().as_bytes())
        .map_err(|_| anyhow!("NUL byte in path {}", path.display()))?;
    let ts = libc::timespec {
        tv_sec: secs as libc::time_t,
        tv_nsec: 0,
    };
    let times = [ts, ts];
    // SAFETY: `c_path` is NUL-terminated and `times` is a valid 2-element timespec array.
    let rc = unsafe {
        libc::utimensat(
            libc::AT_FDCWD,
            c_path.as_ptr(),
            times.as_ptr(),
            libc::AT_SYMLINK_NOFOLLOW,
        )
    };
    if rc != 0 {
        bail!(
            "utimensat({}) failed: {}",
            path.display(),
            std::io::Error::last_os_error()
        );
    }
    Ok(())
}

fn parse_nul_paths_bytes(bytes: &[u8]) -> Result<Vec<String>> {
    let mut out = Vec::new();
    for entry in bytes.split(|&b| b == 0) {
        if entry.is_empty() {
            continue;
        }
        let s = std::str::from_utf8(entry)
            .map_err(|_| anyhow!("Git output contains non-UTF-8 file paths"))?;
        out.push(s.to_owned());
    }
    Ok(out)
}

/// Normalize mtimes of tracked files unchanged between `base` and `head` to
/// `base`'s exact commit timestamp (`git log -1 --format=%ct <base>`), while
/// ensuring files modified in `head` remain strictly newer than `base`.
///
/// Paired with a fixed canonical checkout path (`ORDER_UP_CANONICAL_WORK_DIR`),
/// this lets Cargo reuse `.fingerprint/` entries built by the `main` warmer pod
/// with zero recompilation of untouched workspace crates.
pub fn normalize_tracked_mtimes(work: &Path, base: &str, head: &str) -> Result<usize> {
    use std::os::unix::fs::MetadataExt;

    let ts_out = Command::new("git")
        .args(["-C"])
        .arg(work)
        .args(["log", "-1", "--format=%ct", base])
        .output()?;
    ensure!(
        ts_out.status.success(),
        "git log -1 --format=%ct {base} failed: {}",
        String::from_utf8_lossy(&ts_out.stderr).trim()
    );
    let base_ts: i64 = String::from_utf8_lossy(&ts_out.stdout)
        .trim()
        .parse()
        .map_err(|err| anyhow!("invalid base commit timestamp for {base}: {err}"))?;

    let mut changed: BTreeSet<String> = BTreeSet::new();
    if base != head {
        let diff_out = Command::new("git")
            .args(["-C"])
            .arg(work)
            .args(["diff", "--name-only", "--no-renames", "-z", base, head])
            .output()?;
        ensure!(
            diff_out.status.success(),
            "git diff --name-only -z failed: {}",
            String::from_utf8_lossy(&diff_out.stderr).trim()
        );
        for rel in parse_nul_paths_bytes(&diff_out.stdout)? {
            changed.insert(rel);
        }
    }

    let ls_out = Command::new("git")
        .args(["-C"])
        .arg(work)
        .args(["ls-files", "-z"])
        .output()?;
    ensure!(
        ls_out.status.success(),
        "git ls-files -z failed: {}",
        String::from_utf8_lossy(&ls_out.stderr).trim()
    );
    let tracked = parse_nul_paths_bytes(&ls_out.stdout)?;
    let mut normalized = 0usize;
    for rel in tracked {
        let path = work.join(&rel);
        let Ok(meta) = std::fs::symlink_metadata(&path) else {
            continue;
        };
        if meta.file_type().is_symlink() || !meta.is_file() {
            continue;
        }
        if !changed.contains(&rel) {
            set_file_mtime_seconds(&path, base_ts)?;
            normalized += 1;
        } else {
            let now_sec = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_secs() as i64)
                .unwrap_or(base_ts);
            let floor = now_sec.max(base_ts.saturating_add(2));
            let cur_sec = meta.mtime();
            if cur_sec < floor {
                set_file_mtime_seconds(&path, floor)?;
            }
        }
    }
    Ok(normalized)
}

/// Check whether a copied target seed carries provenance matching `base`.
/// Looks for `seed-meta.json` (`{"commit": "<sha>"}` or `{"base": "<sha>"}`)
/// or `seed-base.sha` beside `seed_target`.
pub fn seed_matches_commit(seed_target: &Path, base: &str) -> bool {
    let Some(parent) = seed_target.parent() else {
        return false;
    };
    let meta_path = parent.join("seed-meta.json");
    if let Ok(raw) = std::fs::read_to_string(&meta_path) {
        if let Ok(val) = serde_json::from_str::<Value>(&raw) {
            let commit = val
                .get("commit")
                .or_else(|| val.get("base"))
                .and_then(Value::as_str)
                .map(str::trim);
            if commit == Some(base) {
                return true;
            }
        }
    }
    let sha_path = parent.join("seed-base.sha");
    if let Ok(raw) = std::fs::read_to_string(&sha_path) {
        if raw.trim() == base {
            return true;
        }
    }
    false
}

/// Bump mtime of every tracked regular file in `work` to at least `floor_ts`
/// so Cargo keeps third-party dependency artifacts from a non-exact seed warm
/// while always recompiling workspace crates against the exact candidate commit.
pub fn bump_all_tracked_mtimes(work: &Path, floor_ts: i64) -> Result<usize> {
    let ls_out = Command::new("git")
        .args(["-C"])
        .arg(work)
        .args(["ls-files", "-z"])
        .output()?;
    ensure!(
        ls_out.status.success(),
        "git ls-files -z failed: {}",
        String::from_utf8_lossy(&ls_out.stderr).trim()
    );
    let mut bumped = 0usize;
    for rel in parse_nul_paths_bytes(&ls_out.stdout)? {
        let path = work.join(&rel);
        let Ok(meta) = std::fs::symlink_metadata(&path) else {
            continue;
        };
        if meta.file_type().is_symlink() || !meta.is_file() {
            continue;
        }
        set_file_mtime_seconds(&path, floor_ts)?;
        bumped += 1;
    }
    Ok(bumped)
}

/// Select the best warm `target/` directory under `seed_root`: prefers an exact
/// `Cargo.lock` SHA-256 match (`<seed_root>/<lock_sha256>/target`) and falls
/// back to `<seed_root>/latest/target`.
pub fn select_target_seed(work: &Path, seed_root: &Path) -> Result<Option<PathBuf>> {
    use sha2::{Digest, Sha256};

    let lock_path = work.join("Cargo.lock");
    if let Ok(meta) = std::fs::symlink_metadata(&lock_path) {
        if meta.is_file() && !meta.file_type().is_symlink() {
            let bytes = std::fs::read(&lock_path)?;
            let hash = hex::encode(Sha256::digest(&bytes));
            let exact = seed_root.join(&hash).join("target");
            if exact.is_dir() {
                return Ok(Some(exact));
            }
        }
    }
    let latest = seed_root.join("latest").join("target");
    if latest.is_dir() {
        return Ok(Some(latest));
    }
    Ok(None)
}

/// Copy `src` into `dst` preserving timestamps/mode via `cp -a --reflink=auto`
/// (or `--reflink=always` when `require_reflink` is set).
pub fn copy_tree_reflink(src: &Path, dst: &Path, require_reflink: bool) -> Result<()> {
    ensure!(
        src.is_dir(),
        "seed source is not a directory: {}",
        src.display()
    );
    std::fs::create_dir_all(dst)?;
    let reflink = if require_reflink {
        "--reflink=always"
    } else {
        "--reflink=auto"
    };
    let out = Command::new("cp")
        .args(["-a", reflink])
        .arg(src.join("."))
        .arg(dst)
        .output()?;
    ensure!(
        out.status.success(),
        "cp -a {reflink} {} -> {} failed: {}",
        src.display(),
        dst.display(),
        String::from_utf8_lossy(&out.stderr).trim()
    );
    Ok(())
}

/// Apply optional warm `target/` and `CARGO_HOME` seed copies for `work`.
pub fn apply_seed_config(work: &Path, cfg: &SeedConfig) -> Result<SeedOutcome> {
    let mut outcome = SeedOutcome::default();
    if let Some(seed_root) = &cfg.target_seed_dir {
        if let Some(target_dir) = &cfg.target_dir {
            if let Some(chosen) = select_target_seed(work, seed_root)? {
                println!(
                    "TARGET_SEED {} -> {}",
                    chosen.display(),
                    target_dir.display()
                );
                let _ = std::io::stdout().flush();
                copy_tree_reflink(&chosen, target_dir, cfg.require_reflink)?;
                outcome.target_seed_used = Some(chosen);
            } else {
                println!("TARGET_SEED miss (cold build)");
                let _ = std::io::stdout().flush();
                std::fs::create_dir_all(target_dir)?;
            }
            outcome.target_dir = Some(target_dir.clone());
        }
    } else if let Some(target_dir) = &cfg.target_dir {
        std::fs::create_dir_all(target_dir)?;
        outcome.target_dir = Some(target_dir.clone());
    }

    if let Some(cargo_seed) = &cfg.cargo_seed_dir {
        if cargo_seed.is_dir() {
            if let Some(cargo_home) = &cfg.cargo_home {
                println!(
                    "CARGO_SEED {} -> {}",
                    cargo_seed.display(),
                    cargo_home.display()
                );
                let _ = std::io::stdout().flush();
                copy_tree_reflink(cargo_seed, cargo_home, cfg.require_reflink)?;
                outcome.cargo_seed_used = Some(cargo_seed.clone());
                outcome.cargo_home = Some(cargo_home.clone());
            }
        } else if let Some(cargo_home) = &cfg.cargo_home {
            outcome.cargo_home = Some(cargo_home.clone());
        }
    } else if let Some(cargo_home) = &cfg.cargo_home {
        outcome.cargo_home = Some(cargo_home.clone());
    }

    Ok(outcome)
}

/// Configure an isolated `order-up-expo`-owned `sccache` cache for verifier runs
/// (including phased parts). Fails closed without setting `RUSTC_WRAPPER` unless
/// a per-run UDS socket path fits within `UNIX_PATH_MAX` so compiler daemons
/// always stay inside the current verifier unit's cgroup and shut down on drop.
///
/// When `webdav` is provided (from trusted pod template env
/// `SCCACHE_WEBDAV_ENDPOINT`), preserves WebDAV backend variables alongside
/// `RUSTC_WRAPPER` and `CARGO_INCREMENTAL=0` instead of a local `SCCACHE_DIR`.
fn configure_verifier_sccache(
    environment: &mut BTreeMap<String, String>,
    sccache_bin: Option<&str>,
    cache_size: Option<&str>,
    uds_path: Option<PathBuf>,
    webdav: Option<&SccacheWebdavConfig>,
) -> Option<SccacheServerGuard> {
    let webdav_cfg = match webdav {
        Some(cfg) => {
            let endpoint = cfg.endpoint.trim();
            if endpoint.is_empty() {
                None
            } else if !endpoint.starts_with("http://") && !endpoint.starts_with("https://") {
                return None;
            } else {
                Some(cfg)
            }
        }
        None => None,
    };
    let bin = sccache_bin
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .or_else(|| webdav_cfg.map(|_| "sccache"))?;
    let uds = uds_path?;
    let uds_str = uds.to_string_lossy().into_owned();
    if uds_str.is_empty() || uds_str.len() >= 104 {
        return None;
    }
    if let Some(parent) = uds.parent() {
        if std::fs::create_dir_all(parent).is_err() {
            return None;
        }
    }
    environment.insert("RUSTC_WRAPPER".into(), bin.to_owned());
    environment.insert("CARGO_INCREMENTAL".into(), "0".into());
    if let Some(cfg) = webdav_cfg {
        environment.insert(
            "SCCACHE_WEBDAV_ENDPOINT".into(),
            cfg.endpoint.trim().to_owned(),
        );
        if let Some(mode) = cfg
            .rw_mode
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            environment.insert("SCCACHE_WEBDAV_RW_MODE".into(), mode.to_owned());
        }
        let ignore_io = cfg
            .ignore_server_io_error
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or("1");
        environment.insert(
            "SCCACHE_IGNORE_SERVER_IO_ERROR".into(),
            ignore_io.to_owned(),
        );
        environment.remove("SCCACHE_DIR");
        environment.remove("SCCACHE_CACHE_SIZE");
    } else {
        let home = environment
            .get("HOME")
            .cloned()
            .unwrap_or_else(|| "/var/lib/paseo-kitchen/checks".to_owned());
        let cache_root = PathBuf::from(home).join(".cache");
        let cache_dir = cache_root.join("sccache");
        environment.insert(
            "SCCACHE_DIR".into(),
            cache_dir.to_string_lossy().into_owned(),
        );
        environment.insert(
            "SCCACHE_CACHE_SIZE".into(),
            cache_size
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .unwrap_or(DEFAULT_VERIFIER_SCCACHE_SIZE)
                .to_owned(),
        );
    }
    environment.insert(
        "SCCACHE_IDLE_TIMEOUT".into(),
        DEFAULT_VERIFIER_SCCACHE_IDLE_SECS.to_owned(),
    );
    environment.insert("SCCACHE_SERVER_UDS".into(), uds_str);
    Some(SccacheServerGuard {
        sccache_bin: bin.to_owned(),
        uds_path: uds,
    })
}

/// Merge stage-declared env overrides onto the verifier's base environment.
/// Preserves explicit `RUSTC_WRAPPER = ""` opt-outs and automatically disables
/// `RUSTC_WRAPPER` (and `mbx` via `MBX_DISABLE=1`) when a stage enables
/// `CARGO_INCREMENTAL` or explicitly opts out of the compiler wrapper.
fn apply_stage_env(
    base_env: &BTreeMap<String, String>,
    check: &Value,
    jobs: i64,
) -> BTreeMap<String, String> {
    let mut env = base_env.clone();
    let mut explicit_wrapper = false;
    let mut explicit_wrapper_opt_out = false;
    let mut explicit_mbx_disable = false;
    if let Some(stage_env) = check.get("env").and_then(Value::as_object) {
        for (k, v) in stage_env {
            if let Some(s) = v.as_str() {
                if k == "RUSTC_WRAPPER" {
                    explicit_wrapper = true;
                    explicit_wrapper_opt_out = s.is_empty();
                } else if k == "MBX_DISABLE" {
                    explicit_mbx_disable = true;
                }
                env.insert(k.clone(), s.to_owned());
            }
        }
    }
    let incremental_enabled = env
        .get("CARGO_INCREMENTAL")
        .is_some_and(|v| !v.is_empty() && v != "0");
    if !explicit_wrapper && incremental_enabled {
        env.insert("RUSTC_WRAPPER".into(), String::new());
    }
    if !explicit_mbx_disable
        && env.contains_key("MBX_CACHE_DIR")
        && (explicit_wrapper_opt_out || incremental_enabled)
    {
        env.insert("MBX_DISABLE".into(), "1".into());
    }
    env.insert("CARGO_BUILD_JOBS".into(), jobs.to_string());
    // Cargo's build parallelism does not limit libtest or Nextest. Shards
    // start with env_clear(), including when running a prebuilt archive.
    let thread_limit = check
        .get("jobs_per_shard")
        .and_then(Value::as_i64)
        .filter(|&n| n > 0)
        .map_or(jobs, |n| n.min(jobs));
    for key in ["RUST_TEST_THREADS", "NEXTEST_TEST_THREADS"] {
        let threads = env
            .get(key)
            .and_then(|value| value.parse::<i64>().ok())
            .filter(|&n| n > 0)
            .map_or(thread_limit, |n| n.min(thread_limit));
        env.insert(key.into(), threads.to_string());
    }
    env
}

/// Runs a validated stage check, replaying every cell of `env_matrix` in a fresh
/// process when declared (shared by `verify_request` and `execute_cargo_task`).
pub fn run_stage_check_with_matrix(
    stage_key: &str,
    check: &Value,
    work: &Path,
    base_env: &BTreeMap<String, String>,
    shards: i64,
    jobs: i64,
    warmup: Option<&Path>,
) -> std::result::Result<(), StageRunError> {
    let matrix_cases: Vec<Map<String, Value>> = check
        .get("env_matrix")
        .and_then(Value::as_array)
        .map(|arr| arr.iter().filter_map(|v| v.as_object().cloned()).collect())
        .unwrap_or_default();

    if matrix_cases.is_empty() {
        return run_shards(check, work, base_env, shards, jobs, warmup);
    }

    let total_cases = matrix_cases.len();
    for (idx, case_env) in matrix_cases.into_iter().enumerate() {
        check_stopping().map_err(StageRunError::Internal)?;
        let summary = case_env
            .iter()
            .map(|(k, v)| format!("{k}={}", v.as_str().unwrap_or("")))
            .collect::<Vec<_>>()
            .join(" ");
        println!(
            "STAGE_MATRIX {stage_key} [{}/{}] {summary}",
            idx + 1,
            total_cases
        );
        let _ = std::io::stdout().flush();

        let mut cell_check = check.clone();
        if let Some(cell_obj) = cell_check.as_object_mut() {
            let mut merged_env = cell_obj
                .get("env")
                .and_then(Value::as_object)
                .cloned()
                .unwrap_or_default();
            for (k, v) in case_env {
                merged_env.insert(k, v);
            }
            cell_obj.insert("env".into(), Value::Object(merged_env));
        }
        if let Err(err) = run_shards(&cell_check, work, base_env, shards, jobs, warmup) {
            return match err {
                StageRunError::CommandFailed(msg) => Err(StageRunError::CommandFailed(format!(
                    "{msg} (env_matrix [{}/{}]: {summary})",
                    idx + 1,
                    total_cases
                ))),
                StageRunError::Internal(e) => Err(StageRunError::Internal(e)),
            };
        }
    }
    Ok(())
}

pub fn run_shards(
    check: &Value,
    work: &Path,
    base_env: &BTreeMap<String, String>,
    shards: i64,
    jobs: i64,
    warmup: Option<&Path>,
) -> std::result::Result<(), StageRunError> {
    let env = apply_stage_env(base_env, check, jobs);

    let name = check.get("name").and_then(Value::as_str).unwrap_or("stage");
    let cwd = check.get("cwd").and_then(Value::as_str).unwrap_or(".");
    let mut trees = vec![work.to_path_buf()];
    let parent = work.parent().unwrap_or_else(|| Path::new("."));
    let stem = work.file_name().and_then(|s| s.to_str()).unwrap_or("work");
    for k in 2..=shards {
        trees.push(parent.join(format!("{stem}-shard{k}")));
    }

    let mut created: Vec<PathBuf> = Vec::new();
    let mut running: Vec<Child> = Vec::new();

    let run_result: std::result::Result<(), StageRunError> =
        (|| -> std::result::Result<(), StageRunError> {
            for tree in trees.iter().skip(1) {
                check_stopping()?;
                let status = Command::new("git")
                    .args(["-C"])
                    .arg(work)
                    .args(["worktree", "add", "--detach"])
                    .arg(tree)
                    .arg("HEAD")
                    .status()
                    .map_err(anyhow::Error::from)?;
                if !status.success() {
                    return Err(StageRunError::Internal(anyhow!("git worktree add failed")));
                }
                created.push(tree.clone());
            }
            for tree in &trees {
                check_stopping()?;
                apply_warmup(check, tree, warmup)?;
            }
            for (idx, tree) in trees.iter().enumerate() {
                check_stopping()?;
                let k = (idx + 1) as i64;
                println!("SHARD {k}/{shards} {name}");
                let _ = std::io::stdout().flush();
                let argv = shard_argv(check, k, shards)?;
                let mut cmd = Command::new(&argv[0]);
                cmd.args(&argv[1..])
                    .current_dir(tree.join(cwd))
                    .env_clear()
                    .envs(&env);
                // SAFETY: setsid() is async-signal-safe and puts each shard in its own session/pgid.
                unsafe {
                    cmd.pre_exec(|| {
                        if libc::setsid() == -1 {
                            return Err(std::io::Error::last_os_error());
                        }
                        Ok(())
                    });
                }
                let child = cmd.spawn().map_err(anyhow::Error::from)?;
                running.push(child);
            }

            let mut codes: Vec<Option<i32>> = vec![None; running.len()];
            loop {
                if STOPPING.load(Ordering::SeqCst) {
                    return Err(StageRunError::Internal(anyhow!(
                        "Verification received signal {}",
                        libc::SIGTERM
                    )));
                }
                let mut all_done = true;
                for (idx, child) in running.iter_mut().enumerate() {
                    if codes[idx].is_none() {
                        match child.try_wait().map_err(anyhow::Error::from)? {
                            Some(st) => {
                                use std::os::unix::process::ExitStatusExt;
                                let code = st.code().unwrap_or_else(|| -st.signal().unwrap_or(1));
                                codes[idx] = Some(code);
                            }
                            None => all_done = false,
                        }
                    }
                }
                if all_done {
                    break;
                }
                order_up_gate::wait_for_child_exit(
                    running
                        .iter()
                        .zip(&codes)
                        .filter(|(_, code)| code.is_none())
                        .map(|(child, _)| child.id()),
                    Duration::from_secs(1),
                );
            }

            let failed: Vec<String> = codes
                .iter()
                .enumerate()
                .filter_map(|(i, c)| match c {
                    Some(0) => None,
                    _ => Some((i + 1).to_string()),
                })
                .collect();
            if !failed.is_empty() {
                return Err(StageRunError::CommandFailed(format!(
                    "Stage shard(s) failed: {}",
                    failed.join(", ")
                )));
            }

            collect_results(check, &trees, work)?;

            if let Some(merge_argv_val) = check.get("merge_argv").and_then(Value::as_array) {
                if !merge_argv_val.is_empty() {
                    check_stopping()?;
                    println!("MERGE {name}");
                    let _ = std::io::stdout().flush();
                    let merge_argv: Vec<String> = merge_argv_val
                        .iter()
                        .map(|v| {
                            v.as_str()
                                .map(ToOwned::to_owned)
                                .ok_or_else(|| anyhow!("Non-string merge_argv item"))
                        })
                        .collect::<Result<Vec<_>>>()?;
                    let status = Command::new(&merge_argv[0])
                        .args(&merge_argv[1..])
                        .current_dir(work.join(cwd))
                        .env_clear()
                        .envs(&env)
                        .status()
                        .map_err(anyhow::Error::from)?;
                    if !status.success() {
                        return Err(StageRunError::CommandFailed(format!(
                            "Stage merge exited with status {}",
                            status.code().unwrap_or(1)
                        )));
                    }
                }
            }
            Ok(())
        })();

    stop_shards(&mut running);
    for (idx, child) in running.iter_mut().enumerate() {
        if let Ok(Some(st)) = child.try_wait() {
            use std::os::unix::process::ExitStatusExt;
            let code = st.code().unwrap_or_else(|| -st.signal().unwrap_or(0));
            if code != 0 {
                let reason = if code > 0 {
                    format!("exited with status {code}")
                } else {
                    format!("terminated by signal {}", -code)
                };
                println!("SHARD {}/{shards} {name} {reason}", idx + 1);
                let _ = std::io::stdout().flush();
            }
        }
    }
    if let Err(err) = collect_results(check, &trees, work) {
        println!("COLLECT incomplete: {err}");
        let _ = std::io::stdout().flush();
    }
    for tree in created {
        let _ = Command::new("git")
            .args(["-C"])
            .arg(work)
            .args(["worktree", "remove", "--force"])
            .arg(&tree)
            .status();
    }

    run_result
}

pub enum VerifyOutcome {
    Passed(Map<String, Value>),
    StageFailed(StageFailure),
}

fn default_tier_for_stage(stage: &Value) -> &'static str {
    let Some(triggers) = stage.get("trigger").and_then(Value::as_array) else {
        return "full";
    };
    for candidate in ["pre-release", "scheduled", "extended"] {
        if triggers.iter().any(|t| t.as_str() == Some(candidate)) {
            return candidate;
        }
    }
    "full"
}

fn parse_acceptance_tests(value: &Value) -> Result<Vec<String>> {
    let arr = value
        .as_array()
        .ok_or_else(|| anyhow!("Invalid acceptance_tests: expected array of exact test names"))?;
    ensure!(
        arr.len() <= MAX_ACCEPTANCE_TESTS,
        "Invalid acceptance_tests: exceeds max {MAX_ACCEPTANCE_TESTS}"
    );
    let mut seen = BTreeSet::new();
    let mut out = Vec::with_capacity(arr.len());
    for item in arr {
        let s = item
            .as_str()
            .filter(|s| is_valid_acceptance_test_name(s))
            .ok_or_else(|| anyhow!("Invalid acceptance_tests entry"))?;
        ensure!(
            seen.insert(s.to_owned()),
            "Duplicate acceptance_tests entry `{s}`"
        );
        out.push(s.to_owned());
    }
    Ok(out)
}

fn parse_expected_stages(value: &Value) -> Result<Vec<String>> {
    let arr = value
        .as_array()
        .ok_or_else(|| anyhow!("Invalid expected_stages: expected list of stage names"))?;
    let mut out = Vec::with_capacity(arr.len());
    for item in arr {
        let s = item
            .as_str()
            .filter(|s| !s.is_empty())
            .ok_or_else(|| anyhow!("Invalid expected_stages entry: expected non-empty string"))?;
        out.push(s.to_owned());
    }
    Ok(out)
}

// Approval comes exclusively from the verifier's own registry. The request
// only selects which of the two reviewed revisions to read in this workspace.
fn checked_policy_revision<'a>(
    request: &Value,
    profile: &Value,
    base: &'a str,
    head: &'a str,
    entries: &[RawDiffEntry],
) -> Result<&'a str> {
    let task = request.get("task_kind").and_then(Value::as_str);
    if request.get("policy_revision").is_none() && request.get("reviewed_pr").is_none() {
        if !protected_diff_entries_for_target(
            entries,
            task,
            profile["allow_root_agents_md_edits"] == true,
        )
        .is_empty()
        {
            bail!("Verification policy changes require manual review");
        }
        return Ok(base);
    }

    let review: PolicyReview = serde_json::from_value(profile["policy_review"].clone())
        .map_err(|_| anyhow!("Verification policy changes require manual review"))?;
    let revision = request["policy_revision"].as_str();
    ensure!(
        request["reviewed_pr"]
            .as_u64()
            .is_some_and(|pr| review.matches(pr, base, head))
            && (revision == Some(base) || revision == Some(head))
            && matches!(request["phase"].as_str(), Some("quick" | "verification"))
            && request["tier"] == "full"
            && request["stage"].is_null()
            && request["only"].is_null()
            && request["task_kind"].is_null()
            && request["warmup"].is_null(),
        "Verification policy changes require manual review (invalid request or stale approval)"
    );

    match review.scope {
        PolicyReviewScope::Policy => check_reviewed_diff(entries)?,
        PolicyReviewScope::DoctestCi => reviewed_doctests::check_diff(entries)?,
        PolicyReviewScope::CookNix => reviewed_cook_nix::check_diff(entries)?,
        PolicyReviewScope::NixModules => reviewed_nix_modules::check_diff(entries)?,
    }
    Ok(if revision == Some(head) { head } else { base })
}

fn check_reviewed_diff(entries: &[RawDiffEntry]) -> Result<()> {
    // Check the complete diff before filtering protected paths. Even a
    // documentation edit must land separately from the Nix option change.
    if matches!(entries, [entry] if entry.path == "nix/options.nix" && entry.is_regular_in_place_edit())
    {
        return Ok(());
    }

    // A manifest update may also edit recipes or retire a workflow.
    let mut manifest_changed = false;
    for entry in entries.iter().filter(|e| is_protected_path(&e.path)) {
        let allowed = match entry.path.as_str() {
            ".order-up.toml" => {
                manifest_changed = true;
                entry.is_regular_in_place_edit()
            }
            "justfile" | "Justfile" => entry.is_regular_in_place_edit(),
            path => {
                entry.is_regular_deletion()
                    && path.strip_prefix(".github/workflows/").is_some_and(|file| {
                        !file.contains('/') && (file.ends_with(".yml") || file.ends_with(".yaml"))
                    })
            }
        };
        ensure!(
            allowed,
            "Verification policy changes require manual review (unsupported path or mode)"
        );
    }
    ensure!(
        manifest_changed,
        "Verification policy changes require manual review (expected manifest update or isolated nix/options.nix edit)"
    );
    Ok(())
}

pub async fn verify_request(
    request: &Value,
    inputs: &Path,
    workspace: &Path,
    data_dir: &Path,
) -> Result<VerifyOutcome> {
    verify_request_inner(
        request,
        inputs,
        workspace,
        data_dir,
        None,
        &mut VerifyTimings::default(),
    )
    .await
}

pub async fn verify_request_with_options(
    request: &Value,
    inputs: &Path,
    workspace: &Path,
    data_dir: &Path,
    options: &VerifyOptions,
) -> Result<(VerifyOutcome, VerifyTimings)> {
    let mut timings = VerifyTimings::default();
    let outcome = verify_request_inner(
        request,
        inputs,
        workspace,
        data_dir,
        Some(options),
        &mut timings,
    )
    .await?;
    Ok((outcome, timings))
}

/// Isolated, verifier-owned bare clone of the controller-provided candidate bundle.
/// Used BEFORE any untrusted stage runs to read commits, diffs, stage policies,
/// and build an in-memory cryptographic snapshot ([`TrustedWorktreeSnapshot`]);
/// dropped before untrusted commands execute so same-UID stages cannot tamper
/// with temporary loose Git objects on disk.
pub(crate) struct TrustedBundleRepo {
    _temp: tempfile::TempDir,
    bare_dir: PathBuf,
}

enum TrackedEntryKind {
    File { executable: bool },
    Symlink,
}

enum TrackedSnapshotKind {
    Gitlink,
    Symlink(Vec<u8>),
    File {
        executable: bool,
        len: u64,
        sha256: [u8; 32],
    },
}

struct TrackedSnapshotEntry {
    rel: String,
    kind: TrackedSnapshotKind,
}

/// Pure in-memory cryptographic snapshot of every tracked entry at `HEAD`.
/// Held strictly in verifier process memory so same-UID untrusted candidate
/// stages cannot tamper with expected tree entries, modes, or hashes.
pub(crate) struct TrustedWorktreeSnapshot {
    entries: Vec<TrackedSnapshotEntry>,
}

impl TrustedBundleRepo {
    fn isolated_git(git_dir: Option<&Path>, args: &[&str]) -> Command {
        let mut cmd = Command::new("git");
        cmd.env("GIT_CONFIG_NOSYSTEM", "1")
            .env("GIT_CONFIG_GLOBAL", "/dev/null")
            .env("GIT_ATTR_NOSYSTEM", "1")
            .env("GIT_TEMPLATE_DIR", "")
            .args([
                "--no-replace-objects",
                "-c",
                "core.fsmonitor=false",
                "-c",
                "core.hooksPath=/dev/null",
                "-c",
                "core.autocrlf=false",
                "-c",
                "core.symlinks=true",
                "-c",
                "filter.lfs.process=",
                "-c",
                "filter.lfs.clean=",
                "-c",
                "filter.lfs.smudge=",
            ]);
        if let Some(dir) = git_dir {
            cmd.arg("--git-dir").arg(dir);
        }
        cmd.args(args);
        cmd
    }

    pub(crate) fn from_bundle(
        bundle: &Path,
        expected_head: &str,
        expected_tree: Option<&str>,
    ) -> Result<Self> {
        let temp = TempBuilder::new().prefix("verify-bare-").tempdir()?;
        let bare_dir = temp.path().join("repo.git");
        let clone = Self::isolated_git(None, &["clone", "--bare", "--no-local", "--"])
            .arg(bundle)
            .arg(&bare_dir)
            .output()?;
        ensure!(clone.status.success(), "trusted bundle clone failed");

        let head_spec = format!("{expected_head}^{{commit}}");
        let head_out =
            Self::isolated_git(Some(&bare_dir), &["rev-parse", "--verify", &head_spec]).output()?;
        ensure!(
            head_out.status.success()
                && String::from_utf8_lossy(&head_out.stdout).trim() == expected_head,
            "expected commit missing from trusted bundle"
        );

        let tree_spec = format!("{expected_head}^{{tree}}");
        let tree_out =
            Self::isolated_git(Some(&bare_dir), &["rev-parse", "--verify", &tree_spec]).output()?;
        ensure!(tree_out.status.success(), "HEAD tree resolution failed");
        if let Some(tree) = expected_tree {
            ensure!(
                String::from_utf8_lossy(&tree_out.stdout).trim() == tree,
                "HEAD tree mismatch"
            );
        }

        Ok(Self {
            _temp: temp,
            bare_dir,
        })
    }

    pub(crate) fn bare_dir(&self) -> &Path {
        &self.bare_dir
    }

    pub(crate) fn git_output(&self, args: &[&str]) -> Result<std::process::Output> {
        Ok(Self::isolated_git(Some(&self.bare_dir), args).output()?)
    }

    pub(crate) fn diff_bytes(
        &self,
        base: &str,
        head: &str,
        rel_prefix: Option<&str>,
    ) -> Result<Vec<u8>> {
        let mut diff_cmd = Self::isolated_git(
            Some(&self.bare_dir),
            &["diff", "--no-ext-diff", "--no-textconv"],
        );
        if let Some(rel) = rel_prefix {
            diff_cmd.arg(format!("--relative={rel}"));
            diff_cmd.args([base, head, "--", rel]);
        } else {
            diff_cmd.args([base, head, "--", "."]);
        }
        let out = diff_cmd.output()?;
        ensure!(out.status.success(), "git diff failed");
        Ok(out.stdout)
    }

    pub(crate) fn snapshot(&self, expected_head: &str) -> Result<TrustedWorktreeSnapshot> {
        let ls = self.git_output(&["ls-tree", "-r", "-z", expected_head])?;
        ensure!(ls.status.success(), "git ls-tree failed");

        let mut entries: Vec<TrackedSnapshotEntry> = Vec::new();
        let mut blob_checks: Vec<(String, String, TrackedEntryKind)> = Vec::new();
        for record in ls.stdout.split(|&b| b == 0).filter(|r| !r.is_empty()) {
            let tab = record
                .iter()
                .position(|&b| b == b'\t')
                .ok_or_else(|| anyhow!("malformed ls-tree record"))?;
            let meta_str = std::str::from_utf8(&record[..tab])?;
            let rel = std::str::from_utf8(&record[tab + 1..])?;
            let mut parts = meta_str.split(' ');
            let mode = parts.next().ok_or_else(|| anyhow!("missing mode"))?;
            let kind = parts.next().ok_or_else(|| anyhow!("missing type"))?;
            let oid = parts.next().ok_or_else(|| anyhow!("missing oid"))?;

            let comps: Vec<_> = Path::new(rel).components().collect();
            ensure!(
                !comps.is_empty() && comps.iter().all(|c| matches!(c, Component::Normal(_))),
                "invalid tracked path `{rel}`"
            );
            match (mode, kind) {
                ("160000", "commit") => entries.push(TrackedSnapshotEntry {
                    rel: rel.to_owned(),
                    kind: TrackedSnapshotKind::Gitlink,
                }),
                ("120000", "blob") => {
                    blob_checks.push((rel.to_owned(), oid.to_owned(), TrackedEntryKind::Symlink));
                }
                ("100644" | "100755", "blob") => {
                    blob_checks.push((
                        rel.to_owned(),
                        oid.to_owned(),
                        TrackedEntryKind::File {
                            executable: mode == "100755",
                        },
                    ));
                }
                _ => bail!("Unsupported tracked entry {mode} {kind} at `{rel}`"),
            }
        }

        if blob_checks.is_empty() {
            return Ok(TrustedWorktreeSnapshot { entries });
        }

        let mut child = Self::isolated_git(Some(&self.bare_dir), &["cat-file", "--batch"])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()?;
        let mut stdin = child
            .stdin
            .take()
            .ok_or_else(|| anyhow!("missing cat-file stdin"))?;
        let stdout = child
            .stdout
            .take()
            .ok_or_else(|| anyhow!("missing cat-file stdout"))?;

        let oids: Vec<String> = blob_checks.iter().map(|(_, oid, _)| oid.clone()).collect();
        let writer = std::thread::spawn(move || -> std::io::Result<()> {
            for oid in oids {
                writeln!(stdin, "{oid}")?;
            }
            drop(stdin);
            Ok(())
        });

        let mut reader = BufReader::new(stdout);
        let mut header = String::new();
        let mut buf = [0u8; 64 * 1024];
        let mut snap_err: Option<anyhow::Error> = None;
        for (rel, expected_oid, kind) in blob_checks {
            header.clear();
            let read_len = reader.read_line(&mut header)?;
            if read_len == 0 {
                snap_err = Some(anyhow!("cat-file --batch ended unexpectedly at `{rel}`"));
                break;
            }
            let mut hparts = header.trim_end_matches('\n').split(' ');
            let got_oid = hparts.next().unwrap_or("");
            let got_kind = hparts.next().unwrap_or("");
            let size: u64 = match hparts.next().and_then(|s| s.parse().ok()) {
                Some(n) if got_oid == expected_oid && got_kind == "blob" => n,
                _ => {
                    snap_err = Some(anyhow!(
                        "cat-file --batch returned unexpected header for `{rel}`"
                    ));
                    break;
                }
            };
            let snap_kind = match kind {
                TrackedEntryKind::Symlink => {
                    const MAX_TRACKED_SYMLINK_BYTES: u64 = 64 * 1024;
                    if size > MAX_TRACKED_SYMLINK_BYTES {
                        snap_err = Some(anyhow!(
                            "tracked symlink too large at `{rel}` ({size} bytes)"
                        ));
                        break;
                    }
                    let mut target = vec![0u8; size as usize];
                    reader.read_exact(&mut target)?;
                    TrackedSnapshotKind::Symlink(target)
                }
                TrackedEntryKind::File { executable } => {
                    let mut remaining = size;
                    let mut hasher = Sha256::new();
                    while remaining > 0 {
                        let to_read = (remaining as usize).min(buf.len());
                        reader.read_exact(&mut buf[..to_read])?;
                        hasher.update(&buf[..to_read]);
                        remaining -= to_read as u64;
                    }
                    let sha256: [u8; 32] = hasher.finalize().into();
                    TrackedSnapshotKind::File {
                        executable,
                        len: size,
                        sha256,
                    }
                }
            };
            let mut nl = [0u8; 1];
            reader.read_exact(&mut nl)?;
            if nl[0] != b'\n' {
                snap_err = Some(anyhow!("cat-file --batch framing error at `{rel}`"));
                break;
            }
            entries.push(TrackedSnapshotEntry {
                rel,
                kind: snap_kind,
            });
        }

        drop(reader);
        if snap_err.is_some() {
            let _ = child.kill();
        }
        let write_res = writer.join();
        let status = child.wait()?;
        if let Some(err) = snap_err {
            return Err(err);
        }
        match write_res {
            Ok(Ok(())) => {}
            Ok(Err(err)) => return Err(err.into()),
            Err(_) => bail!("cat-file writer thread panicked"),
        }
        ensure!(status.success(), "git cat-file --batch failed");
        Ok(TrustedWorktreeSnapshot { entries })
    }

    pub(crate) fn into_snapshot(self, expected_head: &str) -> Result<TrustedWorktreeSnapshot> {
        self.snapshot(expected_head)
    }
}

impl TrustedWorktreeSnapshot {
    pub(crate) fn verify_worktree(&self, work: &Path, error_prefix: &str) -> Result<()> {
        let mut buf = [0u8; 64 * 1024];
        for entry in &self.entries {
            let rel = &entry.rel;
            let comps: Vec<_> = Path::new(rel).components().collect();
            ensure!(
                !comps.is_empty() && comps.iter().all(|c| matches!(c, Component::Normal(_))),
                "invalid tracked path `{rel}`"
            );
            let mut cur = work.to_path_buf();
            for comp in &comps[..comps.len() - 1] {
                cur.push(comp);
                let m = std::fs::symlink_metadata(&cur)
                    .map_err(|_| anyhow!("{error_prefix}: missing parent for `{rel}`"))?;
                ensure!(
                    m.file_type().is_dir(),
                    "{error_prefix}: tracked parent replaced with non-directory/symlink for `{rel}`"
                );
            }
            cur.push(comps[comps.len() - 1]);
            let actual_meta = std::fs::symlink_metadata(&cur)
                .map_err(|_| anyhow!("{error_prefix}: missing tracked path `{rel}`"))?;
            match &entry.kind {
                TrackedSnapshotKind::Gitlink => {
                    ensure!(
                        actual_meta.file_type().is_dir(),
                        "{error_prefix}: tracked gitlink replaced at `{rel}`"
                    );
                }
                TrackedSnapshotKind::Symlink(expected_target) => {
                    ensure!(
                        actual_meta.file_type().is_symlink(),
                        "{error_prefix}: tracked symlink replaced at `{rel}`"
                    );
                    let actual_target =
                        std::fs::read_link(&cur).map_err(|_| anyhow!("{error_prefix}: `{rel}`"))?;
                    ensure!(
                        actual_target.as_os_str().as_bytes() == expected_target.as_slice(),
                        "{error_prefix}: `{rel}`"
                    );
                }
                TrackedSnapshotKind::File {
                    executable,
                    len,
                    sha256,
                } => {
                    ensure!(
                        actual_meta.file_type().is_file(),
                        "{error_prefix}: tracked file replaced at `{rel}`"
                    );
                    let perm = actual_meta.permissions().mode();
                    let mode_ok = if *executable {
                        (perm & 0o100) != 0
                    } else {
                        (perm & 0o111) == 0
                    };
                    ensure!(mode_ok, "{error_prefix}: tracked mode changed at `{rel}`");
                    let mut opts = std::fs::OpenOptions::new();
                    opts.read(true).custom_flags(libc::O_NOFOLLOW);
                    let mut f = opts
                        .open(&cur)
                        .map_err(|_| anyhow!("{error_prefix}: `{rel}`"))?;
                    let fmeta = f
                        .metadata()
                        .map_err(|_| anyhow!("{error_prefix}: `{rel}`"))?;
                    ensure!(
                        fmeta.is_file() && fmeta.len() == *len,
                        "{error_prefix}: `{rel}`"
                    );
                    let mut hasher = Sha256::new();
                    let mut total_read = 0u64;
                    loop {
                        let n = f
                            .read(&mut buf)
                            .map_err(|_| anyhow!("{error_prefix}: `{rel}`"))?;
                        if n == 0 {
                            break;
                        }
                        hasher.update(&buf[..n]);
                        total_read = total_read.saturating_add(n as u64);
                    }
                    let actual_sha: [u8; 32] = hasher.finalize().into();
                    ensure!(
                        total_read == *len && actual_sha == *sha256,
                        "{error_prefix}: `{rel}`"
                    );
                }
            }
        }
        Ok(())
    }
}

/// Validated execution mode parsed up front from a verifier request JSON.
/// Replaces scattered `phase`/`req_stage`/`part`/`only`/`confirm_deployed`
/// flag checks with one explicit dispatch enum.
#[derive(Debug, Clone, PartialEq, Eq)]
enum VerifierCommand {
    Warm {
        only: Option<String>,
    },
    RegressionProof {
        only: Option<String>,
    },
    BootstrapVerify {
        only: Option<String>,
    },
    LintProof {
        only: Option<String>,
    },
    StandaloneStage {
        stage_key: String,
        tier: Option<String>,
        part: Option<i64>,
        shards: i64,
        warmup_path: Option<PathBuf>,
    },
    Verification {
        tier: Option<String>,
        part: Option<i64>,
        acceptance_tests: Vec<String>,
    },
    Quick {
        tier: Option<String>,
        part: Option<i64>,
        /// One selected stage, when each stage runs in its own sandbox.
        stage: Option<String>,
    },
    PostStagingDeploy {
        tier: Option<String>,
        only: Option<String>,
    },
    PhaseStages {
        phase: String,
        tier: Option<String>,
        only: Option<String>,
    },
}

#[derive(Debug)]
struct ParsedVerifierRequest {
    command: VerifierCommand,
    jobs: i64,
    bundle: PathBuf,
    base: String,
    head: String,
}

impl VerifierCommand {
    fn parse(request: &Value, inputs: &Path) -> Result<ParsedVerifierRequest> {
        let phase = request
            .get("phase")
            .and_then(Value::as_str)
            .unwrap_or("verification");
        let req_tier = match request.get("tier") {
            None | Some(Value::Null) => None,
            Some(v) => {
                let s = v
                    .as_str()
                    .ok_or_else(|| anyhow!("Invalid verification tier"))?;
                ensure!(
                    ALLOWED_PHASE_TIERS.contains(&s),
                    "Unknown verification tier `{s}`"
                );
                Some(s.to_owned())
            }
        };
        let part = match request.get("part") {
            None | Some(Value::Null) => None,
            Some(v) => {
                let p = json_strict_int(v)
                    .ok_or_else(|| anyhow!("Invalid verification part request"))?;
                ensure!(
                    p >= 0
                        && matches!(phase, "quick" | "verification")
                        && request.get("warmup").is_none_or(Value::is_null)
                        && request.get("result_format").and_then(json_strict_int) == Some(1),
                    "Invalid verification part request"
                );
                Some(p)
            }
        };
        let req_stage = request
            .get("stage")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .map(ToOwned::to_owned);
        if req_stage.is_some() && !matches!(phase, "quick" | "verification") {
            bail!("A stage run on the branch head has no candidate phase");
        }
        ensure!(
            phase != "quick" || req_stage.is_none() || part.is_none(),
            "A quick stage run has no verification parts"
        );
        let only = match request.get("only") {
            None | Some(Value::Null) => None,
            Some(v) => {
                let s = v
                    .as_str()
                    .ok_or_else(|| anyhow!("Only a candidate phase may select one stage"))?;
                ensure!(
                    !matches!(phase, "quick" | "verification") && name_re().is_match(s),
                    "Only a candidate phase may select one stage"
                );
                Some(s.to_owned())
            }
        };

        let acceptance_tests: Vec<String> = match request.get("acceptance_tests") {
            None | Some(Value::Null) => Vec::new(),
            Some(v) => {
                let parsed = parse_acceptance_tests(v)?;
                if !parsed.is_empty() {
                    ensure!(
                        phase == "verification" && req_stage.is_none() && part.is_none(),
                        "acceptance_tests are only supported for unphased candidate verification"
                    );
                }
                parsed
            }
        };

        let shards = match request.get("shards") {
            None => 1,
            Some(v) => json_strict_int(v).ok_or_else(|| anyhow!("Invalid run shape"))?,
        };
        let jobs = match request.get("jobs") {
            None => SLOT_UNIT_CORES,
            Some(v) => json_strict_int(v).ok_or_else(|| anyhow!("Invalid run shape"))?,
        };
        ensure!(
            (1..=MAX_SHARDS).contains(&shards) && (1..=256).contains(&jobs),
            "Invalid run shape"
        );

        let (run_id, attempt) = candidate_paths::identity(request)?;
        let bundle = inputs.join(candidate_paths::bundle_name(request, "candidate")?);
        let req_bundle = request
            .get("bundle")
            .and_then(Value::as_str)
            .ok_or_else(|| anyhow!("Invalid bundle"))?;
        let bundle_meta =
            std::fs::symlink_metadata(&bundle).map_err(|_| anyhow!("Invalid bundle"))?;
        ensure!(
            bundle.to_string_lossy() == req_bundle && !bundle_meta.file_type().is_symlink(),
            "Invalid bundle"
        );

        let warmup_path: Option<PathBuf> = match request.get("warmup") {
            None | Some(Value::Null) => None,
            Some(v) => {
                let s = v
                    .as_str()
                    .filter(|s| !s.is_empty())
                    .ok_or_else(|| anyhow!("Invalid warmup artifact"))?;
                let cand = PathBuf::from(s);
                let expected_prefix = format!("{run_id}-{attempt}-warmup");
                let name = cand
                    .file_name()
                    .and_then(|n| n.to_str())
                    .ok_or_else(|| anyhow!("Invalid warmup artifact"))?;
                let rest = name
                    .strip_prefix(&expected_prefix)
                    .ok_or_else(|| anyhow!("Invalid warmup artifact"))?;
                let is_symlink = std::fs::symlink_metadata(&cand)
                    .map(|m| m.file_type().is_symlink())
                    .unwrap_or(false);
                ensure!(
                    cand.parent() == Some(inputs) && warmup_ext_re().is_match(rest) && !is_symlink,
                    "Invalid warmup artifact"
                );
                Some(cand)
            }
        };

        let base = request
            .get("base")
            .and_then(Value::as_str)
            .filter(|s| hex40_re().is_match(s))
            .ok_or_else(|| anyhow!("Invalid commit"))?
            .to_owned();
        let head = request
            .get("head")
            .and_then(Value::as_str)
            .filter(|s| hex40_re().is_match(s))
            .ok_or_else(|| anyhow!("Invalid commit"))?
            .to_owned();

        let command = match (phase, req_stage) {
            ("quick", stage) => Self::Quick {
                tier: req_tier,
                part,
                stage,
            },
            (_, Some(stage_key)) => Self::StandaloneStage {
                stage_key,
                tier: req_tier,
                part,
                shards,
                warmup_path,
            },
            (phase, None) => match phase {
                "warm" => Self::Warm { only },
                "regression-proof" => Self::RegressionProof { only },
                "bootstrap-verify" => Self::BootstrapVerify { only },
                "lint-proof" => Self::LintProof { only },
                "verification" => Self::Verification {
                    tier: req_tier,
                    part,
                    acceptance_tests,
                },
                "post-staging-deploy" => Self::PostStagingDeploy {
                    tier: req_tier,
                    only,
                },
                other => Self::PhaseStages {
                    phase: other.to_owned(),
                    tier: req_tier,
                    only,
                },
            },
        };

        Ok(ParsedVerifierRequest {
            command,
            jobs,
            bundle,
            base,
            head,
        })
    }

    fn phase_name(&self) -> &str {
        match self {
            Self::Warm { .. } => "warm",
            Self::RegressionProof { .. } => "regression-proof",
            Self::BootstrapVerify { .. } => "bootstrap-verify",
            Self::LintProof { .. } => "lint-proof",
            Self::StandaloneStage { .. } | Self::Verification { .. } => "verification",
            Self::Quick { .. } => "quick",
            Self::PostStagingDeploy { .. } => "post-staging-deploy",
            Self::PhaseStages { phase, .. } => phase.as_str(),
        }
    }

    fn part(&self) -> Option<i64> {
        match self {
            Self::StandaloneStage { part, .. }
            | Self::Verification { part, .. }
            | Self::Quick { part, .. } => *part,
            Self::Warm { .. }
            | Self::RegressionProof { .. }
            | Self::BootstrapVerify { .. }
            | Self::LintProof { .. }
            | Self::PostStagingDeploy { .. }
            | Self::PhaseStages { .. } => None,
        }
    }

    fn only(&self) -> Option<&str> {
        match self {
            Self::Warm { only }
            | Self::RegressionProof { only }
            | Self::BootstrapVerify { only }
            | Self::LintProof { only }
            | Self::PostStagingDeploy { only, .. }
            | Self::PhaseStages { only, .. } => only.as_deref(),
            Self::StandaloneStage { .. } | Self::Verification { .. } | Self::Quick { .. } => None,
        }
    }

    fn effective_shards(&self) -> i64 {
        match self {
            Self::StandaloneStage { shards, .. } => *shards,
            _ => 1,
        }
    }

    fn effective_warmup(&self) -> Option<&Path> {
        match self {
            Self::StandaloneStage { warmup_path, .. } => warmup_path.as_deref(),
            _ => None,
        }
    }

    fn acceptance_tests(&self) -> &[String] {
        match self {
            Self::Verification {
                acceptance_tests, ..
            } => acceptance_tests.as_slice(),
            _ => &[],
        }
    }

    fn confirms_deployed(&self) -> bool {
        matches!(self, Self::PostStagingDeploy { .. })
    }

    fn dead_dep_run(
        &self,
        policy: &StagePlan,
        base: &str,
        actual: &str,
        resolved_scope: Option<&ResolvedScope>,
        leads_verification: bool,
    ) -> Option<(DeadDependencyItemsMode, bool)> {
        match self {
            Self::Verification { part, .. } | Self::StandaloneStage { part, .. }
                if base != actual
                    && (leads_verification || matches!(self, Self::Verification { .. }))
                    && (part.is_none() || *part == Some(0))
                    && resolved_scope.is_none_or(|s| !s.ignored_only) =>
            {
                let mode = policy
                    .scope
                    .as_ref()
                    .map(|c| c.effective_dead_dependency_items())
                    .unwrap_or(DeadDependencyItemsMode::Off);
                mode.is_enabled().then_some((mode, false))
            }
            Self::PhaseStages {
                phase, only: None, ..
            } if phase == "scheduled" => {
                let mode = policy
                    .scope
                    .as_ref()
                    .map(|c| c.effective_dead_dependency_items_scheduled())
                    .unwrap_or(DeadDependencyItemsMode::Off);
                mode.is_enabled().then_some((mode, true))
            }
            _ => None,
        }
    }

    fn pass_banner(&self, actual: &str) -> String {
        if let Some(p) = self.part() {
            format!("KITCHEN_PART_PASS {p} {actual}")
        } else if matches!(
            self,
            Self::Verification { .. } | Self::StandaloneStage { .. }
        ) {
            format!("KITCHEN_GATE_PASS {actual}")
        } else {
            format!("KITCHEN_PHASE_PASS {} {actual}", self.phase_name())
        }
    }
}

struct StageExecutionPlan {
    selected: Vec<(String, Value)>,
    skipped_stages: Vec<String>,
    resolved_scope: Option<ResolvedScope>,
}

/// Select one stage of a candidate phase. The controller sends these requests when
/// each stage has its own sandbox. The verifier repeats the scope decision, so the
/// controller cannot select a stage that the phase would skip. The flag marks the
/// first selected stage, which also owns the checks that run once for each phase.
fn plan_candidate_stage(
    request: &Value,
    stage_key: &str,
    stages: Vec<(String, Value)>,
    policy: &StagePlan,
    work: &Path,
    changed_paths: &[String],
    tier: &str,
) -> Result<(StageExecutionPlan, bool)> {
    let scope = resolve_scope_for_stages(policy, &stages, Some(work), Some(changed_paths), tier);
    let (selected, _) = partition_stages_by_scope(stages, &scope);
    let position = selected.iter().position(|(key, _)| key == stage_key);
    let selected: Vec<_> = selected
        .into_iter()
        .filter(|(key, _)| key == stage_key)
        .collect();
    let expected = request
        .get("expected_stages")
        .ok_or_else(|| anyhow!("Missing expected_stages for a candidate stage"))?;
    ensure!(
        !selected.is_empty() && parse_expected_stages(expected)? == [stage_key],
        "The controller and verifier disagree on the selected candidate stage"
    );
    Ok((
        StageExecutionPlan {
            selected,
            skipped_stages: Vec::new(),
            resolved_scope: Some(scope),
        },
        position == Some(0),
    ))
}

enum CommandPlan {
    /// The first stage of a verification that runs one stage for each sandbox.
    LeadVerification(StageExecutionPlan),
    EarlyReturn(VerifyOutcome),
    RunStages(StageExecutionPlan),
}

fn log_skipped_scope(skipped: &[String], scope: &ResolvedScope, include_phase_skips: bool) {
    let mut logged = false;
    for key in skipped {
        let reason = scope
            .skip_reasons
            .get(key)
            .map(String::as_str)
            .unwrap_or("no matching changed paths");
        println!("SKIP {key} ({reason})");
        logged = true;
    }
    if include_phase_skips {
        for phase_key in &scope.skipped_phases {
            if let Some((stage_prefix, _)) = phase_key.split_once('/') {
                if !skipped.iter().any(|s| s == stage_prefix) {
                    let reason = scope
                        .skip_reasons
                        .get(phase_key)
                        .map(String::as_str)
                        .unwrap_or("no matching changed paths");
                    println!("SKIP {phase_key} ({reason})");
                    logged = true;
                }
            }
        }
    }
    if logged {
        let _ = std::io::stdout().flush();
    }
}

fn verify_expected_stages_if_present(
    request: &Value,
    selected: &[(String, Value)],
    label: &str,
) -> Result<()> {
    if let Some(expected_val) = request.get("expected_stages").filter(|v| !v.is_null()) {
        let expected = parse_expected_stages(expected_val)?;
        let actual_keys: Vec<String> = selected.iter().map(|(k, _)| k.clone()).collect();
        ensure!(
            actual_keys == expected,
            "The controller and verifier disagree on the ordered {label} stages"
        );
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn plan_command_execution(
    command: &VerifierCommand,
    request: &Value,
    target_id: &str,
    task_kind: Option<&str>,
    base: &str,
    actual: &str,
    work: &Path,
    workspace: &Path,
    data_dir: &Path,
    types_dir: &Path,
    policy: &StagePlan,
    changed_paths: &[String],
    trusted: &mut Option<TrustedBundleRepo>,
    environment: &mut BTreeMap<String, String>,
    jobs: i64,
) -> Result<CommandPlan> {
    match command {
        VerifierCommand::StandaloneStage {
            stage_key,
            tier,
            part,
            ..
        } => {
            let Some(stage) = policy.stages.get(stage_key) else {
                // Synthetic candidate stages (such as `order-up-ui-fuzz` and
                // `order-up-ui-acceptance`) are appended by `verification_stages()` /
                // `runnable(phase)` rather than declared in `[stages.*]`.
                let req_phase = request
                    .get("phase")
                    .and_then(Value::as_str)
                    .unwrap_or("verification");
                let candidates = if req_phase == "verification" {
                    policy.verification_stages()?
                } else {
                    policy.runnable(req_phase)
                };
                if candidates.iter().any(|(key, _)| key == stage_key) {
                    ensure!(
                        base != actual && part.is_none(),
                        "This stage runs only for a verified candidate"
                    );
                    let (plan, leads) = plan_candidate_stage(
                        request,
                        stage_key,
                        candidates,
                        policy,
                        work,
                        changed_paths,
                        tier.as_deref().unwrap_or(req_phase),
                    )?;
                    return Ok(if leads {
                        CommandPlan::LeadVerification(plan)
                    } else {
                        CommandPlan::RunStages(plan)
                    });
                }
                let m = policy.manifest.as_deref().unwrap_or("stage manifest");
                bail!("This stage is not declared in the repository’s {m}");
            };
            if !StagePlan::is_stage_queueable(stage) {
                let candidates = policy.verification_stages()?;
                ensure!(
                    base != actual
                        && part.is_none()
                        && candidates.iter().any(|(key, _)| key == stage_key),
                    "This stage runs only for a verified candidate"
                );
                let (plan, leads) = plan_candidate_stage(
                    request,
                    stage_key,
                    candidates,
                    policy,
                    work,
                    changed_paths,
                    tier.as_deref().unwrap_or("verification"),
                )?;
                return Ok(if leads {
                    CommandPlan::LeadVerification(plan)
                } else {
                    CommandPlan::RunStages(plan)
                });
            }
            if part.is_some() {
                ensure!(
                    stage.get("phases").is_some(),
                    "This standalone stage does not declare verification parts"
                );
            }
            let stage_vec = vec![(stage_key.clone(), stage.clone())];
            let stage_tier = tier
                .as_deref()
                .unwrap_or_else(|| default_tier_for_stage(stage));
            let resolved_scope = Some(resolve_scope_for_stages(
                policy,
                &stage_vec,
                Some(work),
                Some(changed_paths),
                stage_tier,
            ));
            Ok(CommandPlan::RunStages(StageExecutionPlan {
                selected: stage_vec,
                skipped_stages: Vec::new(),
                resolved_scope,
            }))
        }
        VerifierCommand::Warm { .. } => {
            let planned = warm_commands(work, policy)?;
            // Drop the temporary bare repo before running untrusted warm commands.
            drop(trusted.take());
            if planned.is_empty() {
                println!("No locked development shell in the enrolled verification directories.");
                let _ = std::io::stdout().flush();
            }
            for cmd in planned {
                if let Err(err) = run_shards(&cmd, work, environment, 1, jobs, None) {
                    match err {
                        StageRunError::CommandFailed(m) => bail!("{m}"),
                        StageRunError::Internal(e) => return Err(e),
                    }
                }
            }
            Ok(CommandPlan::RunStages(StageExecutionPlan {
                selected: Vec::new(),
                skipped_stages: Vec::new(),
                resolved_scope: None,
            }))
        }
        VerifierCommand::Verification { tier, part, .. } => {
            let all_verif = policy.verification_stages()?;
            let tier = tier.as_deref().unwrap_or("verification");
            let scope =
                resolve_scope_for_stages(policy, &all_verif, Some(work), Some(changed_paths), tier);
            let (selected, skipped_stages) = partition_stages_by_scope(all_verif, &scope);
            log_skipped_scope(&skipped_stages, &scope, part.is_none());
            if part.is_none() {
                verify_expected_stages_if_present(request, &selected, "verification")?;
            }
            Ok(CommandPlan::RunStages(StageExecutionPlan {
                selected,
                skipped_stages,
                resolved_scope: Some(scope),
            }))
        }
        VerifierCommand::RegressionProof { .. } => {
            ensure!(
                task_kind == Some(tasks::REGRESSION_FIX),
                "regression-proof phase requires task_kind=regression-fix"
            );
            if let Some(expected_val) = request.get("expected_stages").filter(|v| !v.is_null()) {
                let expected = parse_expected_stages(expected_val)?;
                ensure!(
                    expected == vec!["regression-proof".to_owned()],
                    "The controller and verifier disagree on the regression-proof stage"
                );
            }
            let test_name = request
                .get("regression_test")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
                .ok_or_else(|| anyhow!("Missing regression_test for regression-proof phase"))?;
            let ws_arg = request
                .get("regression_workspace")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
                .unwrap_or(".");
            let offset = position();
            match tasks::run_regression_proof_in_repo(
                work,
                base,
                actual,
                ws_arg,
                test_name,
                environment,
                data_dir,
                false,
                work.parent().unwrap_or(workspace),
                jobs,
                policy.trace.as_ref(),
            ) {
                Ok(rp) => {
                    println!("KITCHEN_PHASE_PASS regression-proof {actual}");
                    let _ = std::io::stdout().flush();
                    let mut rp_json = serde_json::json!({
                        "test": rp.test,
                        "workspace": rp.workspace,
                        "baseline_outcome": "failed",
                        "candidate_outcome": "passed",
                        "overlay_paths": rp.overlay_paths,
                    });
                    if let Some(trace_diff) = rp.trace_diff {
                        if let Some(obj) = rp_json.as_object_mut() {
                            obj.insert("trace_diff".into(), serde_json::to_value(trace_diff)?);
                        }
                    }
                    let mut extra = Map::new();
                    extra.insert("regression_proof".into(), rp_json);
                    Ok(CommandPlan::EarlyReturn(VerifyOutcome::Passed(extra)))
                }
                Err(StageRunError::CommandFailed(msg)) => {
                    println!("{msg}");
                    let _ = std::io::stdout().flush();
                    Ok(CommandPlan::EarlyReturn(VerifyOutcome::StageFailed(
                        StageFailure {
                            stage: "regression-proof".to_owned(),
                            start: offset,
                            end: position(),
                            message: msg,
                            browser: None,
                            browser_error: None,
                            ui_fuzz: None,
                            acceptance_tests: None,
                            phase_durations_ms: BTreeMap::new(),
                            skipped_phases: Vec::new(),
                        },
                    )))
                }
                Err(StageRunError::Internal(err)) => Err(err),
            }
        }
        VerifierCommand::BootstrapVerify { .. } => {
            ensure!(
                task_kind == Some(tasks::BOOTSTRAP_VERIFICATION),
                "bootstrap-verify phase requires task_kind=bootstrap-verification"
            );
            if let Some(expected_val) = request.get("expected_stages").filter(|v| !v.is_null()) {
                let expected = parse_expected_stages(expected_val)?;
                ensure!(
                    expected == vec!["bootstrap-verify".to_owned()],
                    "The controller and verifier disagree on the bootstrap-verify stage"
                );
            }
            let offset = position();
            match tasks::validate_bootstrap_verification_in_repo(work, target_id, actual, types_dir)
                .await
            {
                Ok(bv) => {
                    println!(
                        "KITCHEN_PHASE_PASS bootstrap-verify {actual} stages={} skills={}",
                        bv.stage_keys.len(),
                        bv.skill_paths.len()
                    );
                    let _ = std::io::stdout().flush();
                    let mut extra = Map::new();
                    extra.insert(
                        "bootstrap_verify".into(),
                        serde_json::json!({
                            "manifest_hash": bv.manifest_hash,
                            "stage_keys": bv.stage_keys,
                            "browser_criteria": bv.browser_criteria,
                            "skill_paths": bv.skill_paths,
                            "pillars": bv.pillars,
                        }),
                    );
                    Ok(CommandPlan::EarlyReturn(VerifyOutcome::Passed(extra)))
                }
                Err(StageRunError::CommandFailed(msg)) => {
                    println!("{msg}");
                    let _ = std::io::stdout().flush();
                    Ok(CommandPlan::EarlyReturn(VerifyOutcome::StageFailed(
                        StageFailure {
                            stage: "bootstrap-verify".to_owned(),
                            start: offset,
                            end: position(),
                            message: msg,
                            browser: None,
                            browser_error: None,
                            ui_fuzz: None,
                            acceptance_tests: None,
                            phase_durations_ms: BTreeMap::new(),
                            skipped_phases: Vec::new(),
                        },
                    )))
                }
                Err(StageRunError::Internal(err)) => Err(err),
            }
        }
        VerifierCommand::LintProof { .. } => {
            ensure!(
                task_kind == Some(tasks::LINT_GRADUATION),
                "lint-proof phase requires task_kind=lint-graduation"
            );
            if let Some(expected_val) = request.get("expected_stages").filter(|v| !v.is_null()) {
                let expected = parse_expected_stages(expected_val)?;
                ensure!(
                    expected == vec!["lint-proof".to_owned()],
                    "The controller and verifier disagree on the lint-proof stage"
                );
            }
            let offset = position();
            match tasks::validate_lint_graduation_in_repo(
                work,
                base,
                actual,
                environment,
                work.parent().unwrap_or(workspace),
            ) {
                Ok(lp) => {
                    println!(
                        "KITCHEN_PHASE_PASS lint-proof {actual} rules={} clippy_added={}",
                        lp.rule_ids.len(),
                        lp.clippy_disallowed_added.len()
                    );
                    let _ = std::io::stdout().flush();
                    let mut extra = Map::new();
                    extra.insert(
                        "lint_proof".into(),
                        serde_json::json!({
                            "rule_ids": lp.rule_ids,
                            "rule_files": lp.rule_files,
                            "test_files": lp.test_files,
                            "clippy_disallowed_added": lp.clippy_disallowed_added,
                            "ast_grep_tests_passed": lp.ast_grep_tests_passed,
                            "base_scan_clean": lp.base_scan_clean,
                        }),
                    );
                    Ok(CommandPlan::EarlyReturn(VerifyOutcome::Passed(extra)))
                }
                Err(StageRunError::CommandFailed(msg)) => {
                    println!("{msg}");
                    let _ = std::io::stdout().flush();
                    Ok(CommandPlan::EarlyReturn(VerifyOutcome::StageFailed(
                        StageFailure {
                            stage: "lint-proof".to_owned(),
                            start: offset,
                            end: position(),
                            message: msg,
                            browser: None,
                            browser_error: None,
                            ui_fuzz: None,
                            acceptance_tests: None,
                            phase_durations_ms: BTreeMap::new(),
                            skipped_phases: Vec::new(),
                        },
                    )))
                }
                Err(StageRunError::Internal(err)) => Err(err),
            }
        }
        VerifierCommand::Quick { tier, part, stage } => {
            let raw_sel = policy.runnable("quick");
            ensure!(
                !raw_sel.is_empty(),
                "The repository declares no runnable stage for this phase"
            );
            let tier = tier.as_deref().unwrap_or("quick");
            if let Some(stage_key) = stage {
                let (plan, _) = plan_candidate_stage(
                    request,
                    stage_key,
                    raw_sel,
                    policy,
                    work,
                    changed_paths,
                    tier,
                )?;
                return Ok(CommandPlan::RunStages(plan));
            }
            let scope =
                resolve_scope_for_stages(policy, &raw_sel, Some(work), Some(changed_paths), tier);
            let (selected, skipped_stages) = partition_stages_by_scope(raw_sel, &scope);
            log_skipped_scope(&skipped_stages, &scope, false);
            if part.is_none() {
                let expected_val = request
                    .get("expected_stages")
                    .ok_or_else(|| anyhow!("Missing expected_stages for quick phase"))?;
                let expected = parse_expected_stages(expected_val)?;
                let actual_keys: Vec<String> = selected.iter().map(|(k, _)| k.clone()).collect();
                ensure!(
                    actual_keys == expected,
                    "The controller and verifier disagree on the ordered quick stages"
                );
            }
            Ok(CommandPlan::RunStages(StageExecutionPlan {
                selected,
                skipped_stages,
                resolved_scope: Some(scope),
            }))
        }
        VerifierCommand::PostStagingDeploy { tier, only } => {
            let raw_sel = policy.runnable("post-staging-deploy");
            ensure!(
                !raw_sel.is_empty(),
                "The repository declares no runnable stage for this phase"
            );
            let exported_tier = tier.as_deref().unwrap_or("full");
            let scope = resolve_scope_for_scheduled_trigger(
                policy,
                &raw_sel,
                Some(work),
                Some(changed_paths),
                "post-staging-deploy",
                exported_tier,
            );
            let mut selected = raw_sel;
            if let Some(only_key) = only.as_deref() {
                selected.retain(|(k, _)| k == only_key);
                ensure!(
                    !selected.is_empty(),
                    "The repository declares no runnable stage for this phase"
                );
            }
            let mon = data_dir.join("monitoring.toml");
            let _ = deployment_receipt(target_id, actual, &mon).await?;
            environment.insert("KITCHEN_DEPLOYED_REVISION".into(), actual.to_owned());
            Ok(CommandPlan::RunStages(StageExecutionPlan {
                selected,
                skipped_stages: Vec::new(),
                resolved_scope: Some(scope),
            }))
        }
        VerifierCommand::PhaseStages { phase, tier, only } => {
            let raw_sel = policy.runnable(phase);
            let dead_dep_scheduled_only = phase == "scheduled"
                && only.is_none()
                && policy
                    .scope
                    .as_ref()
                    .is_some_and(|c| c.effective_dead_dependency_items_scheduled().is_enabled());
            ensure!(
                !raw_sel.is_empty() || dead_dep_scheduled_only,
                "The repository declares no runnable stage for this phase"
            );
            let exported_tier = tier.as_deref().unwrap_or(phase.as_str());
            let scope = resolve_scope_for_scheduled_trigger(
                policy,
                &raw_sel,
                Some(work),
                Some(changed_paths),
                phase,
                exported_tier,
            );
            let mut selected = raw_sel;
            if let Some(only_key) = only.as_deref() {
                selected.retain(|(k, _)| k == only_key);
                ensure!(
                    !selected.is_empty(),
                    "The repository declares no runnable stage for this phase"
                );
            }
            if matches!(phase.as_str(), "scheduled" | "pre-release") {
                verify_expected_stages_if_present(request, &selected, phase)?;
            }
            Ok(CommandPlan::RunStages(StageExecutionPlan {
                selected,
                skipped_stages: Vec::new(),
                resolved_scope: Some(scope),
            }))
        }
    }
}

async fn verify_request_inner(
    request: &Value,
    inputs: &Path,
    workspace: &Path,
    data_dir: &Path,
    sandbox: Option<&VerifyOptions>,
    timings: &mut VerifyTimings,
) -> Result<VerifyOutcome> {
    let defaults = VerifyOptions::default();
    let options = sandbox.unwrap_or(&defaults);
    let target_id = request
        .get("target_id")
        .and_then(Value::as_str)
        .ok_or_else(|| anyhow!("Missing target_id"))?;
    let profile_hash = request
        .get("profile_hash")
        .and_then(Value::as_str)
        .ok_or_else(|| anyhow!("Missing profile_hash"))?;
    let profile = target(target_id, &data_dir.join("projects.toml"))?;
    ensure!(
        digest(&profile) == profile_hash,
        "Controller and verifier project policies differ"
    );

    let parsed = VerifierCommand::parse(request, inputs)?;
    let command = parsed.command;
    let jobs = parsed.jobs;
    let bundle = parsed.bundle;
    let base = parsed.base.as_str();
    let head = parsed.head.as_str();
    let part = command.part();

    let work = match &options.canonical_work_dir {
        Some(canon) => canon.clone(),
        None => {
            candidate_paths::workspace(workspace, request, command.phase_name(), command.only())?
        }
    };
    if part.is_none() || part == Some(0) {
        ensure!(!work.exists(), "Verification workspace already exists");
        if let Some(parent) = work.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let checkout_started = Instant::now();
        let st = TrustedBundleRepo::isolated_git(None, &["clone", "--no-local", "--"])
            .arg(&bundle)
            .arg(&work)
            .current_dir(work.parent().unwrap_or(workspace))
            .status()?;
        ensure!(st.success(), "git clone failed");
        let st = TrustedBundleRepo::isolated_git(None, &["-C"])
            .arg(&work)
            .args(["checkout", "--detach", head])
            .status()?;
        ensure!(st.success(), "git checkout failed");
        timings.git_checkout_ms = elapsed_ms(checkout_started);
    } else {
        let meta = std::fs::symlink_metadata(&work)
            .map_err(|_| anyhow!("Missing verification part workspace"))?;
        let dot_git_is_dir =
            std::fs::symlink_metadata(work.join(".git")).is_ok_and(|m| m.file_type().is_dir());
        ensure!(
            !meta.file_type().is_symlink() && dot_git_is_dir,
            "Missing verification part workspace"
        );
    }

    let git_text = |args: &[&str]| -> Result<String> {
        let out = Command::new("git")
            .env("GIT_CONFIG_NOSYSTEM", "1")
            .env("GIT_CONFIG_GLOBAL", "/dev/null")
            .env("GIT_ATTR_NOSYSTEM", "1")
            .args([
                "--no-replace-objects",
                "-c",
                "core.fsmonitor=false",
                "-c",
                "core.hooksPath=/dev/null",
                "-C",
            ])
            .arg(&work)
            .args(args)
            .output()?;
        ensure!(out.status.success(), "git {:?} failed", args);
        Ok(String::from_utf8_lossy(&out.stdout).to_string())
    };
    let actual = git_text(&["rev-parse", "HEAD"])?.trim().to_owned();
    ensure!(actual == head, "Candidate commit mismatch");
    git_text(&["config", "core.hooksPath", "/dev/null"])?;
    let mut trusted = Some(TrustedBundleRepo::from_bundle(&bundle, &actual, None)?);
    ensure!(
        trusted
            .as_ref()
            .unwrap()
            .git_output(&["merge-base", "--is-ancestor", base, &actual])?
            .status
            .success(),
        "Candidate commit does not descend from base"
    );

    if options.normalize_mtimes && (part.is_none() || part == Some(0)) {
        let mtime_started = Instant::now();
        normalize_tracked_mtimes(&work, base, &actual)?;
        timings.mtime_normalize_ms = elapsed_ms(mtime_started);
    }

    let task_kind = request
        .get("task_kind")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty());
    let diff_out = trusted.as_ref().unwrap().git_output(&[
        "diff",
        "--raw",
        "--no-renames",
        "-z",
        base,
        &actual,
    ])?;
    ensure!(
        diff_out.status.success(),
        "git diff --raw --no-renames -z failed"
    );
    let diff_raw = String::from_utf8(diff_out.stdout)
        .map_err(|_| anyhow!("Candidate diff contains non-UTF-8 file paths"))?;
    let diff_entries = parse_git_diff_raw_z(&diff_raw)?;
    let policy_revision = checked_policy_revision(request, &profile, base, &actual, &diff_entries)?;
    let runner = TokioCommandRunner;
    let types_dir = data_dir.join("types");
    let fallback = crate::projects::resolve_fallback_manifest(&profile, data_dir)?;
    let fallback_ref = fallback.as_ref().map(|(l, p)| (l.as_str(), p.as_path()));
    let policy = plan_from_repo_with_fallback(
        &runner,
        trusted.as_ref().unwrap().bare_dir(),
        policy_revision,
        Some(&types_dir),
        fallback_ref,
    )
    .await?;
    if let Some(req_manifest) = request.get("manifest") {
        let actual_m = policy
            .manifest
            .as_deref()
            .map(Value::from)
            .unwrap_or(Value::Null);
        ensure!(
            *req_manifest == actual_m,
            "Controller and verifier read different stage manifests"
        );
    }
    ensure!(
        request.get("stage_hash").and_then(Value::as_str) == Some(policy.hash.as_str()),
        "Controller and verifier stage policies differ"
    );

    // Snapshot every tracked entry's mode, size, and SHA-256 into verifier heap memory
    // before any untrusted command executes.
    let snapshot = trusted.as_ref().unwrap().snapshot(&actual)?;
    let changed_paths: Vec<String> = diff_entries.into_iter().map(|e| e.path).collect();
    if part.is_some() {
        snapshot.verify_worktree(&work, "Tracked source changed between verification parts")?;
    }

    let seed_started = Instant::now();
    let seed_outcome = apply_seed_config(&work, &options.seed)?;
    if let Some(ref seed_target) = seed_outcome.target_seed_used {
        if !seed_matches_commit(seed_target, base) {
            use std::os::unix::fs::MetadataExt;
            let now_sec = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_secs() as i64)
                .unwrap_or(0);
            let seed_mtime = std::fs::metadata(seed_target)
                .map(|m| m.mtime())
                .unwrap_or(now_sec);
            let floor = now_sec.max(seed_mtime.saturating_add(2));
            let _ = bump_all_tracked_mtimes(&work, floor)?;
        }
    }
    if seed_outcome.target_seed_used.is_some() || seed_outcome.cargo_seed_used.is_some() {
        timings.seed_reflink_ms = elapsed_ms(seed_started);
    }

    let mut environment = BTreeMap::new();
    environment.insert(
        "HOME".into(),
        std::env::var("HOME").unwrap_or_else(|_| "/var/lib/paseo-kitchen/checks".to_owned()),
    );
    environment.insert("USER".into(), "order-up-expo".into());
    environment.insert("LOGNAME".into(), "order-up-expo".into());
    environment.insert("PATH".into(), std::env::var("PATH").unwrap_or_default());
    environment.insert("LANG".into(), "C.UTF-8".into());
    environment.insert("CARGO_BUILD_JOBS".into(), jobs.to_string());
    environment.insert("CARGO_INCREMENTAL".into(), "0".into());
    environment.insert("GIT_TERMINAL_PROMPT".into(), "0".into());
    for (k, v) in &options.extra_env {
        environment.insert(k.clone(), v.clone());
    }
    configure_verifier_rust_defaults(&mut environment);
    if let Some(target_dir) = &seed_outcome.target_dir {
        environment.insert(
            "CARGO_TARGET_DIR".into(),
            target_dir.to_string_lossy().into_owned(),
        );
    }
    if let Some(cargo_home) = &seed_outcome.cargo_home {
        environment.insert(
            "CARGO_HOME".into(),
            cargo_home.to_string_lossy().into_owned(),
        );
    }
    let _sccache_guard = if let Some(mbx_cfg) = MbxVerifierConfig::from_env() {
        configure_verifier_mbx(
            &mut environment,
            &mbx_cfg,
            host_linux_cargo_target_env_prefix(),
        );
        None
    } else {
        let sccache_bin = std::env::var("ORDER_UP_VERIFIER_SCCACHE").ok();
        let cache_size = std::env::var("ORDER_UP_VERIFIER_SCCACHE_SIZE").ok();
        let webdav = SccacheWebdavConfig::from_env();
        let home_dir = environment
            .get("HOME")
            .cloned()
            .unwrap_or_else(|| "/var/lib/paseo-kitchen/checks".to_owned());
        let uds = PathBuf::from(home_dir)
            .join(".cache")
            .join(format!("ou-scc-{}.sock", std::process::id()));
        configure_verifier_sccache(
            &mut environment,
            sccache_bin.as_deref(),
            cache_size.as_deref(),
            Some(uds),
            webdav.as_ref(),
        )
    };

    println!("Verifying commit {actual}");
    let _ = std::io::stdout().flush();

    let (plan, leads_verification) = match plan_command_execution(
        &command,
        request,
        target_id,
        task_kind,
        base,
        &actual,
        &work,
        workspace,
        data_dir,
        &types_dir,
        &policy,
        &changed_paths,
        &mut trusted,
        &mut environment,
        jobs,
    )
    .await?
    {
        CommandPlan::EarlyReturn(outcome) => return Ok(outcome),
        CommandPlan::LeadVerification(plan) => (plan, true),
        CommandPlan::RunStages(plan) => (plan, false),
    };
    let StageExecutionPlan {
        mut selected,
        skipped_stages,
        resolved_scope,
    } = plan;

    if let Some(ref scope) = resolved_scope {
        for (k, v) in scope.to_env_vars() {
            environment.insert(k, v);
        }
    }

    let mut active_part_name: Option<String> = None;
    if part.is_some() {
        let (key, name, definition) = match resolved_scope.as_ref() {
            Some(scope) => {
                let (_, skipped_parts) = parts::parts_for_scope(&selected, &policy, scope);
                if !skipped_parts.is_empty() {
                    for (skey, pname, reason) in skipped_parts {
                        println!("SKIP {skey}/{pname} ({reason})");
                    }
                    let _ = std::io::stdout().flush();
                }
                parts::checked_part_for_scope(inputs, request, &selected, &policy, scope)?
            }
            None => parts::checked_part(inputs, request, &selected, &policy)?,
        };
        println!("VERIFY_PART {key}/{name}");
        let _ = std::io::stdout().flush();
        environment.insert("KITCHEN_VERIFICATION_PART".into(), name.clone());
        active_part_name = Some(name);
        // Isolated per-PID UDS `sccache` stays active for phased parts unless the
        // phase opts out via `env = { RUSTC_WRAPPER = "" }` or `CARGO_INCREMENTAL = "1"`
        // (enforced uniformly by `apply_stage_env`).
        selected = vec![(key, definition)];
    }

    let skipped_phases: Vec<String> = resolved_scope
        .as_ref()
        .map(|s| {
            s.skipped_phases
                .iter()
                .filter(|p| !p.is_empty() && p.len() <= 128)
                .take(64)
                .cloned()
                .collect()
        })
        .unwrap_or_default();
    let mut phase_durations_ms: BTreeMap<String, u64> = BTreeMap::new();
    let mut observations: Option<BTreeMap<String, i64>> = None;
    let mut ui_fuzz_evidence: Option<order_up_adapters::verifier::UiFuzzEvidence> = None;
    let mut dead_dep_warnings: Vec<DeadDependencyItem> = Vec::new();

    // Native static dead-dependency-item check (`LAB-172`).
    let dead_dep_run = command.dead_dep_run(
        &policy,
        base,
        &actual,
        resolved_scope.as_ref(),
        leads_verification,
    );

    if let Some((dead_mode, full_sweep)) = dead_dep_run {
        let cargo_required = policy.scope.as_ref().is_some_and(|c| c.cargo_workspace);
        if work.join("Cargo.toml").is_file() || cargo_required {
            check_stopping()?;
            let offset = position();
            let scan_started = Instant::now();
            let kind_label = if full_sweep {
                "full-sweep"
            } else {
                "diff-scoped"
            };
            println!(
                "CHECK {} ({kind_label}, mode={})",
                order_up_adapters::verifier::DEAD_DEPENDENCY_ITEMS_STAGE_NAME,
                dead_mode.as_str()
            );
            let _ = std::io::stdout().flush();

            let scan_res = if full_sweep {
                resolve_cargo_workspace(&work)
                    .and_then(|graph| scan_dead_dependency_items_full_sweep(&work, &graph))
            } else {
                scan_dead_dependency_items_git(&work, base, &actual)
            };
            let elapsed_ms = scan_started.elapsed().as_millis().min(u64::MAX as u128) as u64;
            phase_durations_ms.insert(
                order_up_adapters::verifier::DEAD_DEPENDENCY_ITEMS_STAGE_NAME.into(),
                elapsed_ms,
            );

            match scan_res {
                Ok(report) => {
                    for finding in &report.findings {
                        println!("{}", finding.format_diagnostic());
                    }
                    if !report.findings.is_empty() {
                        let summary = format!(
                            "Found {} dead workspace dependency item(s) with no non-test callers",
                            report.findings.len()
                        );
                        if dead_mode == DeadDependencyItemsMode::Fail {
                            println!("{summary}");
                            let _ = std::io::stdout().flush();
                            return Ok(VerifyOutcome::StageFailed(StageFailure {
                                stage:
                                    order_up_adapters::verifier::DEAD_DEPENDENCY_ITEMS_STAGE_NAME
                                        .to_owned(),
                                start: offset,
                                end: position(),
                                message: summary,
                                browser: None,
                                browser_error: None,
                                ui_fuzz: None,
                                acceptance_tests: None,
                                phase_durations_ms,
                                skipped_phases,
                            }));
                        }
                        println!("WARN dead-dependency-items: {summary}");
                        dead_dep_warnings = report.findings.into_iter().take(50).collect();
                    } else {
                        println!(
                            "dead-dependency-items: ok (scanned {} dep crate(s), {} candidate(s))",
                            report.scanned_dep_crates.len(),
                            report.candidates_checked
                        );
                    }
                    let _ = std::io::stdout().flush();
                }
                Err(err) => {
                    let msg = format!("dead-dependency-items scan failed: {err:#}");
                    if dead_mode == DeadDependencyItemsMode::Fail {
                        println!("{msg}");
                        let _ = std::io::stdout().flush();
                        return Ok(VerifyOutcome::StageFailed(StageFailure {
                            stage: order_up_adapters::verifier::DEAD_DEPENDENCY_ITEMS_STAGE_NAME
                                .to_owned(),
                            start: offset,
                            end: position(),
                            message: msg,
                            browser: None,
                            browser_error: None,
                            ui_fuzz: None,
                            acceptance_tests: None,
                            phase_durations_ms,
                            skipped_phases,
                        }));
                    }
                    println!("WARN {msg}");
                    let _ = std::io::stdout().flush();
                }
            }
        }
    }

    // Pre-compute KITCHEN_DIFF payloads from the verifier-owned bare clone and
    // drop the temporary bare repo BEFORE any untrusted stage runs so same-UID
    // candidate commands cannot tamper with loose objects on disk.
    let work_canon = std::fs::canonicalize(&work)?;
    let mut preloaded_fuzz_spec: Option<fuzz::FrozenFuzzSpec> = None;
    let mut stage_diffs: BTreeMap<Option<String>, Vec<u8>> = BTreeMap::new();
    if let Some(trusted_repo) = trusted.take() {
        for (key, stage) in &selected {
            if key == fuzz::STAGE {
                let app = stage
                    .get("app")
                    .ok_or_else(|| anyhow!("Missing browser app specification for UI fuzzing"))?;
                browser::validate_app(app)?;
                let fuzz_cfg = order_up_policy::stages::extract_app_fuzz_config(app)?
                    .ok_or_else(|| anyhow!("Missing [app.fuzz] configuration"))?;
                preloaded_fuzz_spec = Some(fuzz::load_base_frozen_spec(
                    trusted_repo.bare_dir(),
                    base,
                    &fuzz_cfg,
                )?);
            }
            let cwd_rel = stage.get("cwd").and_then(Value::as_str).unwrap_or(".");
            let cwd = contained(&work, &work.join(cwd_rel))?;
            let rel_prefix = cwd
                .strip_prefix(&work_canon)
                .ok()
                .filter(|p| !p.as_os_str().is_empty())
                .map(|p| p.to_string_lossy().into_owned());
            if let std::collections::btree_map::Entry::Vacant(e) = stage_diffs.entry(rel_prefix) {
                let bytes = trusted_repo.diff_bytes(base, &actual, e.key().as_deref())?;
                e.insert(bytes);
            }
        }
        drop(trusted_repo);
    }

    // Sandbox transfers and split invocations own their own artifact lifecycle.
    let artifacts = if sandbox.is_none() && part.is_none() {
        local_artifacts::LocalArtifacts::for_pass(&work_canon, &selected)?
    } else {
        local_artifacts::LocalArtifacts::default()
    };
    for (key, stage) in &selected {
        check_stopping()?;
        let stage_started = Instant::now();
        let timing_key = match active_part_name.as_deref() {
            Some(pname) => format!("{key}/{pname}"),
            None => key.clone(),
        };
        let cwd_rel = stage.get("cwd").and_then(Value::as_str).unwrap_or(".");
        let cwd = contained(&work, &work.join(cwd_rel))?;
        let scratch = TempBuilder::new()
            .prefix("candidate-diff-")
            .tempdir_in(work.parent().unwrap_or(workspace))?;
        let delta = scratch.path().join("changes.diff");
        {
            let mut diff_file = std::fs::OpenOptions::new()
                .create_new(true)
                .write(true)
                .open(&delta)?;
            let rel_prefix = cwd
                .strip_prefix(&work_canon)
                .ok()
                .filter(|p| !p.as_os_str().is_empty())
                .map(|p| p.to_string_lossy().into_owned());
            let bytes = stage_diffs
                .get(&rel_prefix)
                .ok_or_else(|| anyhow!("missing precomputed diff for stage cwd"))?;
            diff_file.write_all(bytes)?;
            diff_file.flush()?;
            std::fs::set_permissions(&delta, std::fs::Permissions::from_mode(0o400))?;
        }
        let mut stage_env = environment.clone();
        stage_env.insert("KITCHEN_BASE".into(), base.to_owned());
        stage_env.insert("KITCHEN_DIFF".into(), delta.to_string_lossy().into_owned());

        let offset = position();
        let stage_name = stage.get("name").and_then(Value::as_str).unwrap_or(key);
        println!("CHECK {stage_name}");
        let _ = std::io::stdout().flush();

        if key == browser::STAGE {
            let app = stage
                .get("app")
                .ok_or_else(|| anyhow!("Missing browser app specification"))?;
            browser::validate_app(app)?;
            snapshot.verify_worktree(
                &work,
                "Gate changed tracked source before browser evaluation",
            )?;
            match browser::evaluate(&work, app) {
                Ok(obs) => {
                    let failed = obs.values().any(|&v| v != 0);
                    observations = Some(obs);
                    if failed {
                        let elapsed_ms =
                            stage_started.elapsed().as_millis().min(u64::MAX as u128) as u64;
                        phase_durations_ms.insert(timing_key, elapsed_ms);
                        let msg = "One or more browser criteria failed".to_owned();
                        println!("{msg}");
                        let _ = std::io::stdout().flush();
                        return Ok(VerifyOutcome::StageFailed(StageFailure {
                            stage: key.clone(),
                            start: offset,
                            end: position(),
                            message: msg,
                            browser: observations,
                            browser_error: None,
                            ui_fuzz: None,
                            acceptance_tests: None,
                            phase_durations_ms,
                            skipped_phases,
                        }));
                    }
                    let elapsed_ms =
                        stage_started.elapsed().as_millis().min(u64::MAX as u128) as u64;
                    phase_durations_ms.insert(timing_key, elapsed_ms);
                    continue;
                }
                Err(unavail) => {
                    let elapsed_ms =
                        stage_started.elapsed().as_millis().min(u64::MAX as u128) as u64;
                    phase_durations_ms.insert(timing_key, elapsed_ms);
                    let msg = unavail.to_string();
                    println!("{msg}");
                    let _ = std::io::stdout().flush();
                    return Ok(VerifyOutcome::StageFailed(StageFailure {
                        stage: key.clone(),
                        start: offset,
                        end: position(),
                        message: msg,
                        browser: None,
                        browser_error: Some(unavail.kind),
                        ui_fuzz: None,
                        acceptance_tests: None,
                        phase_durations_ms,
                        skipped_phases,
                    }));
                }
            }
        }

        if key == fuzz::STAGE {
            let app = stage
                .get("app")
                .ok_or_else(|| anyhow!("Missing browser app specification for UI fuzzing"))?;
            browser::validate_app(app)?;
            let fuzz_cfg = order_up_policy::stages::extract_app_fuzz_config(app)?
                .ok_or_else(|| anyhow!("Missing [app.fuzz] configuration"))?;
            snapshot.verify_worktree(
                &work,
                "Gate changed tracked source before autonomous UI fuzzing",
            )?;
            let frozen_spec = preloaded_fuzz_spec
                .as_ref()
                .ok_or_else(|| anyhow!("Missing preloaded base-frozen UI fuzz spec"))?;
            let (spec_guard, spec_rel) =
                frozen_spec.materialize_in(Some(work.parent().unwrap_or(workspace)))?;
            let spec_dir = spec_guard
                .dir
                .as_ref()
                .ok_or_else(|| anyhow!("Missing materialized UI fuzz spec directory"))?
                .path();
            let seed = fuzz_cfg
                .seed
                .unwrap_or_else(|| fuzz::derive_deterministic_seed(target_id, base, &actual));
            let spec_sha256 = frozen_spec.sha256_manifest();
            match fuzz::evaluate(
                &work,
                spec_dir,
                &spec_rel,
                &spec_sha256,
                app,
                &fuzz_cfg,
                seed,
            ) {
                Ok(ev) => {
                    frozen_spec.verify_materialized(spec_dir)?;
                    snapshot.verify_worktree(
                        &work,
                        "Gate changed tracked source during autonomous UI fuzzing",
                    )?;
                    let enforce_fail = !ev.passed && !ev.shadow;
                    ui_fuzz_evidence = Some(ev);
                    drop(spec_guard);
                    let elapsed_ms =
                        stage_started.elapsed().as_millis().min(u64::MAX as u128) as u64;
                    phase_durations_ms.insert(timing_key, elapsed_ms);
                    if enforce_fail {
                        let msg = format!(
                            "Autonomous UI fuzzing failed (seed={seed}; properties={})",
                            ui_fuzz_evidence
                                .as_ref()
                                .map(|u| u.violated_properties.join(", "))
                                .unwrap_or_default()
                        );
                        println!("{msg}");
                        let _ = std::io::stdout().flush();
                        return Ok(VerifyOutcome::StageFailed(StageFailure {
                            stage: key.clone(),
                            start: offset,
                            end: position(),
                            message: msg,
                            browser: None,
                            browser_error: None,
                            ui_fuzz: ui_fuzz_evidence.map(Box::new),
                            acceptance_tests: None,
                            phase_durations_ms,
                            skipped_phases,
                        }));
                    }
                    continue;
                }
                Err(unavail) => {
                    drop(spec_guard);
                    let elapsed_ms =
                        stage_started.elapsed().as_millis().min(u64::MAX as u128) as u64;
                    phase_durations_ms.insert(timing_key, elapsed_ms);
                    let msg = unavail.to_string();
                    println!("{msg}");
                    let _ = std::io::stdout().flush();
                    return Ok(VerifyOutcome::StageFailed(StageFailure {
                        stage: key.clone(),
                        start: offset,
                        end: position(),
                        message: msg,
                        browser: None,
                        browser_error: None,
                        ui_fuzz: None,
                        acceptance_tests: None,
                        phase_durations_ms,
                        skipped_phases,
                    }));
                }
            }
        }

        let check = stage_check(stage)?;
        let effective_shards = command.effective_shards();
        let effective_warmup = command.effective_warmup();
        if let Err(err) = artifacts.run(stage, stage_env, |env| {
            run_stage_check_with_matrix(
                key,
                &check,
                &work,
                env,
                effective_shards,
                jobs,
                effective_warmup,
            )
        }) {
            match err {
                StageRunError::CommandFailed(msg) => {
                    let elapsed_ms =
                        stage_started.elapsed().as_millis().min(u64::MAX as u128) as u64;
                    phase_durations_ms.insert(timing_key, elapsed_ms);
                    println!("{msg}");
                    let _ = std::io::stdout().flush();
                    return Ok(VerifyOutcome::StageFailed(StageFailure {
                        stage: key.clone(),
                        start: offset,
                        end: position(),
                        message: msg,
                        browser: observations,
                        browser_error: None,
                        ui_fuzz: ui_fuzz_evidence.map(Box::new),
                        acceptance_tests: None,
                        phase_durations_ms,
                        skipped_phases,
                    }));
                }
                StageRunError::Internal(e) => return Err(e),
            }
        }
        let elapsed_ms = stage_started.elapsed().as_millis().min(u64::MAX as u128) as u64;
        phase_durations_ms.insert(timing_key, elapsed_ms);
        // Verify tracked source immutability against the in-memory bundle snapshot
        // immediately after each stage so tampered files cannot feed later stages.
        snapshot.verify_worktree(&work, "Gate changed tracked source")?;
    }
    drop(artifacts);

    ensure!(
        git_text(&["rev-parse", "HEAD"])?.trim() == actual,
        "Gate changed HEAD"
    );
    snapshot.verify_worktree(&work, "Gate changed tracked source")?;

    let mut acceptance_test_outcomes: BTreeMap<String, String> = BTreeMap::new();
    let acceptance_tests = command.acceptance_tests();
    if !acceptance_tests.is_empty() {
        check_stopping()?;
        let offset = position();
        let started = Instant::now();
        println!(
            "CHECK {} ({} named test(s))",
            ACCEPTANCE_TESTS_STAGE_NAME,
            acceptance_tests.len()
        );
        let _ = std::io::stdout().flush();
        match tasks::run_acceptance_tests_in_repo(
            &work,
            base,
            &actual,
            acceptance_tests,
            &environment,
            work.parent().unwrap_or(workspace),
            jobs,
        ) {
            Ok(outcomes) => {
                acceptance_test_outcomes = outcomes;
                let elapsed_ms = started.elapsed().as_millis().min(u64::MAX as u128) as u64;
                phase_durations_ms.insert(ACCEPTANCE_TESTS_STAGE_NAME.to_owned(), elapsed_ms);
            }
            Err((outcomes, StageRunError::CommandFailed(msg))) => {
                let elapsed_ms = started.elapsed().as_millis().min(u64::MAX as u128) as u64;
                phase_durations_ms.insert(ACCEPTANCE_TESTS_STAGE_NAME.to_owned(), elapsed_ms);
                println!("{msg}");
                let _ = std::io::stdout().flush();
                return Ok(VerifyOutcome::StageFailed(StageFailure {
                    stage: ACCEPTANCE_TESTS_STAGE_NAME.to_owned(),
                    start: offset,
                    end: position(),
                    message: msg,
                    browser: None,
                    browser_error: None,
                    ui_fuzz: None,
                    acceptance_tests: (!outcomes.is_empty()).then_some(outcomes),
                    phase_durations_ms,
                    skipped_phases,
                }));
            }
            Err((_, StageRunError::Internal(err))) => return Err(err),
        }
        ensure!(
            git_text(&["rev-parse", "HEAD"])?.trim() == actual,
            "Gate changed HEAD"
        );
        snapshot.verify_worktree(&work, "Gate changed tracked source")?;
    }

    let observed = if command.confirms_deployed() {
        Some(deployment_receipt(target_id, &actual, &data_dir.join("monitoring.toml")).await?)
    } else {
        None
    };

    println!("{}", command.pass_banner(&actual));
    let _ = std::io::stdout().flush();

    let mut extra = Map::new();
    if !skipped_stages.is_empty() {
        extra.insert(
            "skipped_stages".into(),
            Value::Array(skipped_stages.into_iter().map(Value::String).collect()),
        );
    }
    if !phase_durations_ms.is_empty() {
        if let Ok(val) = serde_json::to_value(&phase_durations_ms) {
            extra.insert("phase_durations_ms".into(), val);
        }
    }
    if !skipped_phases.is_empty() {
        extra.insert(
            "skipped_phases".into(),
            Value::Array(skipped_phases.into_iter().map(Value::String).collect()),
        );
    }
    if !dead_dep_warnings.is_empty() {
        if let Ok(val) = serde_json::to_value(&dead_dep_warnings) {
            extra.insert("dead_dependency_items".into(), val);
        }
    }
    let checkout_name = work
        .file_name()
        .and_then(|s| s.to_str())
        .unwrap_or("")
        .to_owned();
    if let Some(p) = part {
        extra.insert("part".into(), Value::Number(p.into()));
        extra.insert(
            "peak_bytes".into(),
            Value::Number(parts::peak_bytes()?.into()),
        );
        if let Some(obs) = observations {
            extra.insert("browser".into(), serde_json::to_value(obs)?);
            extra.insert("browser_checkout".into(), Value::String(checkout_name));
        }
        if let Some(uf) = ui_fuzz_evidence {
            extra.insert("ui_fuzz".into(), serde_json::to_value(uf)?);
        }
        return Ok(VerifyOutcome::Passed(extra));
    }
    if let Some(obs) = observed {
        extra.insert("staging".into(), obs);
        return Ok(VerifyOutcome::Passed(extra));
    }
    if let Some(obs) = observations {
        extra.insert("browser".into(), serde_json::to_value(obs)?);
        extra.insert("browser_checkout".into(), Value::String(checkout_name));
    }
    if let Some(uf) = ui_fuzz_evidence {
        extra.insert("ui_fuzz".into(), serde_json::to_value(uf)?);
    }
    if !acceptance_test_outcomes.is_empty() {
        extra.insert(
            "acceptance_tests".into(),
            serde_json::to_value(&acceptance_test_outcomes)?,
        );
    }
    Ok(VerifyOutcome::Passed(extra))
}

async fn dispatch_main(
    request: &Value,
    inputs: &Path,
    workspace: &Path,
    data_dir: &Path,
) -> Result<VerifyOutcome> {
    if let Some(obj) = request.as_object() {
        if obj.len() == 1 {
            if let Some(probe) = obj.get("probe").and_then(Value::as_str) {
                let reply = match probe {
                    "verification-parts" => Some(serde_json::json!({"parts": 1})),
                    "candidate-rounds" => Some(serde_json::json!({"rounds": 1})),
                    "quick-verification" => Some(serde_json::json!({"quick": 1})),
                    "scoped-stages" => Some(serde_json::json!({"scoped_stages": 1})),
                    "native-scope-planner" => Some(serde_json::json!({"scope_planner": 1})),
                    "environment-warm" => Some(serde_json::json!({"warm": 1})),
                    "verification-result" => Some(serde_json::json!({"control": 1})),
                    "verification-replay" => Some(serde_json::json!({"replay": 1})),
                    "regression-proof" => Some(serde_json::json!({"regression_proof": 1})),
                    "acceptance-tests" => Some(serde_json::json!({"acceptance_tests": 1})),
                    "bootstrap-verify" => Some(serde_json::json!({"bootstrap_verify": 1})),
                    "lint-proof" => Some(serde_json::json!({"lint_proof": 1})),
                    "stage-manifests" => Some(serde_json::json!({
                        "manifests": [MANIFEST, ORDERUP_MANIFEST, LEGACY_MANIFEST]
                    })),
                    "kitchen-verifier" => Some(serde_json::json!({"protocol": 2, "stages": true})),
                    _ => None,
                };
                if let Some(r) = reply {
                    println!("{r}");
                    return Ok(VerifyOutcome::Passed(Map::new()));
                }
            }
        }
    }

    if request.get("phase").and_then(Value::as_str) == Some("warm") {
        let base = request.get("base").and_then(Value::as_str);
        let head = request.get("head").and_then(Value::as_str);
        let shards = request.get("shards").and_then(json_strict_int).unwrap_or(1);
        ensure!(
            base.is_some()
                && base == head
                && request.get("stage").is_none_or(Value::is_null)
                && request.get("only").is_none_or(Value::is_null)
                && request.get("warmup").is_none_or(Value::is_null)
                && request.get("generation").is_none()
                && shards == 1,
            "Warmup requires an enrolled branch head"
        );
        let scratch = TempBuilder::new().prefix("warm-").tempdir_in(workspace)?;
        return verify_request(request, inputs, scratch.path(), data_dir).await;
    }

    let phase = request
        .get("phase")
        .and_then(Value::as_str)
        .unwrap_or("verification");
    ensure!(PHASES.contains(&phase), "Unknown verification phase");
    verify_request(request, inputs, workspace, data_dir).await
}

pub async fn run_check_cli(inputs: &Path, workspace: &Path, data_dir: &Path) -> i32 {
    // SAFETY: set restrictive umask 0077 before creating any checkouts or temp files.
    unsafe {
        libc::umask(0o077);
    }
    install_stopping();

    let mut raw = Vec::new();
    let mut stdin = std::io::stdin().take(100_001);
    if let Err(err) = stdin.read_to_end(&mut raw) {
        eprintln!("{err}");
        return 1;
    }
    if raw.len() > 100_000 {
        eprintln!("Oversized verifier request");
        return 1;
    }
    let request: Value = match serde_json::from_slice(&raw) {
        Ok(v) => v,
        Err(err) => {
            eprintln!("{err}");
            return 1;
        }
    };

    if request == serde_json::json!({"probe": "cargo-tasks"}) {
        println!(r#"{{"cargo_tasks":1}}"#);
        return 0;
    }
    if request.get("op").and_then(Value::as_str) == Some("cargo-task") {
        return match tasks::run_cargo_task_cli(&request, inputs, workspace, data_dir).await {
            Ok(()) => 0,
            Err(err) => {
                eprintln!("{err:#}");
                1
            }
        };
    }

    if request.get("result_format").and_then(json_strict_int) != Some(1) {
        return match dispatch_main(&request, inputs, workspace, data_dir).await {
            Ok(VerifyOutcome::Passed(_)) => 0,
            Ok(VerifyOutcome::StageFailed(f)) => {
                eprintln!("{}", f.message);
                1
            }
            Err(err) => {
                eprintln!("{err:#}");
                1
            }
        };
    }

    // SAFETY: dup(1) + F_SETFD(FD_CLOEXEC) + dup2(2, 1) before launching any untrusted process.
    let control_fd = unsafe {
        let fd = libc::dup(1);
        if fd < 0 {
            eprintln!("dup(1) failed");
            return 1;
        }
        libc::fcntl(fd, libc::F_SETFD, libc::FD_CLOEXEC);
        if libc::dup2(2, 1) < 0 {
            libc::close(fd);
            eprintln!("dup2(2, 1) failed");
            return 1;
        }
        fd
    };
    // SAFETY: control_fd is owned by this function.
    let mut control = unsafe { std::fs::File::from_raw_fd(control_fd) };

    let head = request.get("head").cloned().unwrap_or(Value::Null);
    let phase = request
        .get("phase")
        .cloned()
        .unwrap_or_else(|| Value::String("verification".to_owned()));

    let mut outcome = Map::new();
    outcome.insert("head".into(), head);
    outcome.insert("phase".into(), phase);
    outcome.insert("passed".into(), Value::Bool(true));
    outcome.insert("failed_stage".into(), Value::Null);

    match dispatch_main(&request, inputs, workspace, data_dir).await {
        Ok(VerifyOutcome::Passed(extra)) => {
            for (k, v) in extra {
                outcome.insert(k, v);
            }
            trim_optional_telemetry_to_control_limit(&mut outcome);
            if let Err(err) =
                writeln!(control, "{}", Value::Object(outcome)).and_then(|()| control.flush())
            {
                eprintln!("{err}");
                return 1;
            }
            0
        }
        Ok(VerifyOutcome::StageFailed(failure)) => {
            if let Some(obs) = failure.browser {
                if let Ok(val) = serde_json::to_value(obs) {
                    outcome.insert("browser".into(), val);
                }
            }
            if let Some(kind) = failure.browser_error {
                outcome.insert(
                    "browser_error".into(),
                    Value::String(kind.as_str().to_owned()),
                );
            }
            if let Some(uf) = failure.ui_fuzz {
                if let Ok(val) = serde_json::to_value(uf) {
                    outcome.insert("ui_fuzz".into(), val);
                }
            }
            if let Some(tests) = failure.acceptance_tests {
                if let Ok(val) = serde_json::to_value(tests) {
                    outcome.insert("acceptance_tests".into(), val);
                }
            }
            if !failure.phase_durations_ms.is_empty() {
                if let Ok(val) = serde_json::to_value(&failure.phase_durations_ms) {
                    outcome.insert("phase_durations_ms".into(), val);
                }
            }
            if !failure.skipped_phases.is_empty() {
                outcome.insert(
                    "skipped_phases".into(),
                    Value::Array(
                        failure
                            .skipped_phases
                            .into_iter()
                            .map(Value::String)
                            .collect(),
                    ),
                );
            }
            outcome.insert("passed".into(), Value::Bool(false));
            outcome.insert("failed_stage".into(), Value::String(failure.stage));
            outcome.insert(
                "output_start".into(),
                failure
                    .start
                    .map(|n| Value::Number(n.into()))
                    .unwrap_or(Value::Null),
            );
            outcome.insert(
                "output_end".into(),
                failure
                    .end
                    .map(|n| Value::Number(n.into()))
                    .unwrap_or(Value::Null),
            );
            if let Some(part) = request.get("part") {
                outcome.insert("part".into(), part.clone());
            }
            trim_optional_telemetry_to_control_limit(&mut outcome);
            if let Err(err) =
                writeln!(control, "{}", Value::Object(outcome)).and_then(|()| control.flush())
            {
                eprintln!("{err}");
                return 1;
            }
            STAGE_FAILED
        }
        Err(err) => {
            eprintln!("{err:#}");
            1
        }
    }
}

/// Ensures optional phase telemetry (and optional regression-proof `trace_diff`)
/// never push the verifier control record past the accepted control-FD limit.
fn trim_optional_telemetry_to_control_limit(outcome: &mut Map<String, Value>) {
    let limit = if outcome.contains_key("regression_proof") {
        order_up_adapters::verifier::MAX_REGRESSION_TRACE_CONTROL_RECORD_BYTES - 1
    } else {
        order_up_adapters::verifier::MAX_CONTROL_RECORD_BYTES - 1
    };
    let fits =
        |m: &Map<String, Value>| serde_json::to_vec(m).is_ok_and(|bytes| bytes.len() <= limit);
    if fits(outcome) {
        return;
    }
    outcome.remove("dead_dependency_items");
    if fits(outcome) {
        return;
    }
    outcome.remove("skipped_phases");
    if fits(outcome) {
        return;
    }
    outcome.remove("phase_durations_ms");
    if fits(outcome) {
        return;
    }
    if let Some(td) = outcome
        .get_mut("regression_proof")
        .and_then(Value::as_object_mut)
        .and_then(|rp| rp.get_mut("trace_diff"))
        .and_then(Value::as_object_mut)
    {
        td.remove("before");
        td.remove("after");
        td.insert("truncated".into(), Value::Bool(true));
    }
    if fits(outcome) {
        return;
    }
    if let Some(rp) = outcome
        .get_mut("regression_proof")
        .and_then(Value::as_object_mut)
    {
        rp.remove("trace_diff");
    }
    // Trim `ui_fuzz.reproducer` from leading intermediate steps first so the
    // violating tail step (and initial step while space remains) are preserved.
    while !fits(outcome) {
        let trimmed = outcome
            .get_mut("ui_fuzz")
            .and_then(Value::as_object_mut)
            .and_then(|uf| uf.get_mut("reproducer"))
            .and_then(Value::as_array_mut)
            .is_some_and(|arr| {
                if arr.len() > 2 {
                    arr.remove(1);
                    true
                } else if !arr.is_empty() {
                    arr.remove(0);
                    true
                } else {
                    false
                }
            });
        if !trimmed {
            break;
        }
    }
    if !fits(outcome) {
        if let Some(uf) = outcome.get_mut("ui_fuzz").and_then(Value::as_object_mut) {
            uf.remove("invariants");
        }
    }
    while !fits(outcome) {
        let popped = outcome
            .get_mut("ui_fuzz")
            .and_then(Value::as_object_mut)
            .and_then(|uf| uf.get_mut("violated_properties"))
            .and_then(Value::as_array_mut)
            .is_some_and(|arr| {
                if arr.len() > 1 {
                    arr.pop();
                    true
                } else {
                    false
                }
            });
        if !popped {
            break;
        }
    }
    if !fits(outcome) {
        if let Some(uf) = outcome.get_mut("ui_fuzz").and_then(Value::as_object_mut) {
            if let Some(Value::String(prop)) = uf
                .get_mut("violated_properties")
                .and_then(Value::as_array_mut)
                .and_then(|arr| arr.first_mut())
            {
                if prop.len() > 64 {
                    let mut end = 64;
                    while !prop.is_char_boundary(end) && end > 0 {
                        end -= 1;
                    }
                    prop.truncate(end);
                }
            }
            uf.remove("spec");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn root_guidance_edits_require_the_verifiers_own_target_opt_in() {
        let entries = parse_git_diff_raw_z(
            ":100644 100644 a b M\0AGENTS.md\0:100644 100644 a b M\0README.md\0",
        )
        .unwrap();
        let enabled = json!({"allow_root_agents_md_edits":true});
        let empty = json!({});
        assert!(checked_policy_revision(&enabled, &empty, "base", "head", &entries).is_err());
        assert_eq!(
            checked_policy_revision(&empty, &enabled, "base", "head", &entries).unwrap(),
            "base"
        );
    }

    #[test]
    fn reviewed_policy_accepts_only_an_isolated_regular_nix_options_edit() {
        let base = "a".repeat(40);
        let head = "b".repeat(40);
        let profile = json!({"policy_review":{"pr":42,"base":base,"head":head}});
        let req =
            json!({"reviewed_pr":42,"phase":"verification","tier":"full","policy_revision":head});
        let raw = ":100644 100644 a b M\0nix/options.nix\0";
        let entries = parse_git_diff_raw_z(raw).unwrap();
        let check = |request: &Value, profile: &Value, diff: &[RawDiffEntry]| {
            checked_policy_revision(request, profile, &base, &head, diff)
        };
        assert_eq!(check(&req, &profile, &entries).unwrap(), head);
        let mut first_pass = req.clone();
        first_pass["phase"] = json!("quick");
        first_pass["policy_revision"] = json!(base);
        assert_eq!(check(&first_pass, &profile, &entries).unwrap(), base);
        assert!(check(&json!({}), &profile, &entries).is_err());
        assert!(check(&req, &json!({}), &entries).is_err());
        for (field, bad) in [("reviewed_pr", json!(43)), ("tier", json!("scoped"))] {
            let mut invalid = req.clone();
            invalid[field] = bad;
            assert!(check(&invalid, &profile, &entries).is_err());
        }
        for field in ["base", "head"] {
            let mut stale = profile.clone();
            stale["policy_review"][field] = json!("c".repeat(40));
            assert!(check(&req, &stale, &entries).is_err());
        }
        for invalid in [
            ":000000 100644 a b A\0nix/options.nix\0",
            ":100644 000000 a b D\0nix/options.nix\0",
            ":100644 100755 a b M\0nix/options.nix\0",
            ":120000 100644 a b T\0nix/options.nix\0",
            ":100644 120000 a b T\0nix/options.nix\0",
            ":100644 100644 a b R100\0nix/other.nix\0nix/options.nix\0",
            ":100644 100644 a b M\0nix/verifier.nix\0",
            ":100644 100644 a b M\0v2/nix/options.nix\0",
        ] {
            let diff = parse_git_diff_raw_z(invalid).unwrap();
            assert!(check(&req, &profile, &diff).is_err(), "{invalid:?}");
        }
        for extra in ["README.md", ".order-up.toml", "nix/verifier.nix"] {
            let diff =
                parse_git_diff_raw_z(&format!("{raw}:100644 100644 a b M\0{extra}\0")).unwrap();
            assert!(check(&req, &profile, &diff).is_err(), "{extra}");
        }
    }

    #[test]
    fn reviewed_policy_binds_target_pr_base_head_and_full_request() {
        let base = "a".repeat(40);
        let head = "b".repeat(40);
        let profile = json!({"policy_review":{"pr": 42, "base":base, "head":head}});
        let entries = parse_git_diff_raw_z(
            ":100644 100644 a b M\0.order-up.toml\0:100644 100644 c d M\0justfile\0:100644 000000 e f D\0.github/workflows/ci.yml\0:100644 100644 a b M\0src/lib.rs\0"
        ).unwrap();
        let req = json!({"reviewed_pr":42, "phase":"verification", "tier":"full", "policy_revision":head});
        assert_eq!(
            checked_policy_revision(&req, &profile, &base, &head, &entries).unwrap(),
            head
        );
        let mut first_pass = req.clone();
        first_pass["policy_revision"] = json!(base);
        first_pass["phase"] = json!("quick");
        assert_eq!(
            checked_policy_revision(&first_pass, &profile, &base, &head, &entries).unwrap(),
            base
        );
        assert_ne!(
            parts::receipt_identity(&first_pass),
            parts::receipt_identity(&req)
        );
        assert!(checked_policy_revision(&req, &json!({}), &base, &head, &entries).is_err());
        assert!(checked_policy_revision(&req, &profile, &"c".repeat(40), &head, &entries).is_err());
        assert!(
            checked_policy_revision(&first_pass, &profile, &base, &"c".repeat(40), &entries)
                .is_err()
        );
        assert!(checked_policy_revision(&json!({}), &profile, &base, &head, &entries).is_err());
        assert_eq!(
            checked_policy_revision(&json!({}), &profile, &base, &head, &entries[3..]).unwrap(),
            base
        );
        for (field, bad) in [
            ("reviewed_pr", json!(43)),
            ("policy_revision", json!("HEAD")),
            ("phase", json!("scheduled")),
            ("stage", json!("tests")),
            ("tier", json!("scoped")),
            ("task_kind", json!("bootstrap-verification")),
            ("warmup", json!("untrusted")),
            ("only", json!("test")),
        ] {
            let mut mutated = req.clone();
            mutated[field] = bad;
            assert!(
                checked_policy_revision(&mutated, &profile, &base, &head, &entries).is_err(),
                "{field}"
            );
        }
        for extra in [
            ":100644 100644 a b M\0nix/verifier.nix\0",
            ":100644 120000 a b T\0justfile\0",
            ":100644 100644 a b M\0.github/workflows/ci.yml\0",
            ":100644 000000 a b D\0.github/workflows/sub/ci.yml\0",
            ":100644 000000 a b D\0scripts/check.sh\0",
        ] {
            let mut diff = parse_git_diff_raw_z(extra).unwrap();
            diff.extend(parse_git_diff_raw_z(":100644 100644 a b M\0.order-up.toml\0").unwrap());
            assert!(
                checked_policy_revision(&req, &profile, &base, &head, &diff).is_err(),
                "{extra}"
            );
        }
        assert!(checked_policy_revision(&req, &profile, &base, &head, &entries[1..]).is_err());
    }

    #[test]
    fn glob_matches_nested_and_wildcard_paths() {
        assert!(glob_matches(
            "target/mutants/*.json",
            "target/mutants/out.json"
        ));
        assert!(glob_matches("**/*.json", "a/b/c/out.json"));
        assert!(!glob_matches("target/*.json", "target/sub/out.json"));
    }

    #[test]
    fn contained_blocks_symlink_escape() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("tree");
        let outside = dir.path().join("outside");
        std::fs::create_dir_all(&root).unwrap();
        std::fs::create_dir_all(&outside).unwrap();
        let link = root.join("escape");
        std::os::unix::fs::symlink(&outside, &link).unwrap();
        assert!(contained(&root, &link.join("file.txt")).is_err());
        assert!(contained(&root, &root.join("sub/file.txt")).is_ok());
    }

    #[test]
    fn shard_argv_expands_template() {
        let check = json!({
            "argv": ["cargo", "mutants"],
            "shard_flag": "--shard {k}/{n}",
        });
        assert_eq!(shard_argv(&check, 1, 1).unwrap(), vec!["cargo", "mutants"]);
        assert_eq!(
            shard_argv(&check, 2, 4).unwrap(),
            vec!["cargo", "mutants", "--shard", "2/4"]
        );
    }

    #[test]
    fn shard_argv_rejects_empty_argv() {
        assert!(shard_argv(&json!({"argv": []}), 1, 1).is_err());
        assert!(shard_argv(&json!({"argv": ["   "]}), 1, 1).is_err());
    }

    #[test]
    fn configure_verifier_sccache_uses_isolated_home_cache_and_uds() {
        let tmp = tempfile::tempdir().unwrap();
        let home = tmp.path().to_string_lossy().into_owned();
        let uds = tmp.path().join(".cache").join("ou-scc-test.sock");
        let mut env = BTreeMap::new();
        env.insert("HOME".into(), home.clone());
        let guard = configure_verifier_sccache(
            &mut env,
            Some("/nix/store/demo/bin/sccache"),
            None,
            Some(uds.clone()),
            None,
        );
        assert!(guard.is_some());
        assert!(tmp.path().join(".cache").is_dir());
        assert_eq!(
            env.get("RUSTC_WRAPPER").map(String::as_str),
            Some("/nix/store/demo/bin/sccache")
        );
        assert_eq!(env.get("CARGO_INCREMENTAL").map(String::as_str), Some("0"));
        assert_eq!(
            env.get("SCCACHE_DIR").map(String::as_str),
            Some(tmp.path().join(".cache/sccache").to_string_lossy().as_ref())
        );
        assert_eq!(
            env.get("SCCACHE_CACHE_SIZE").map(String::as_str),
            Some(DEFAULT_VERIFIER_SCCACHE_SIZE)
        );
        assert_eq!(
            env.get("SCCACHE_SERVER_UDS").map(String::as_str),
            Some(uds.to_string_lossy().as_ref())
        );
        // Prevent Drop from invoking a fake binary path in this unit test.
        std::mem::forget(guard);
    }

    #[test]
    fn configure_verifier_sccache_preserves_webdav_and_stage_can_opt_out_for_incremental() {
        let tmp = tempfile::tempdir().unwrap();
        let uds = tmp.path().join(".cache").join("ou-scc-webdav.sock");
        let mut env = BTreeMap::new();
        env.insert("HOME".into(), tmp.path().to_string_lossy().into_owned());
        env.insert("SCCACHE_DIR".into(), "/stale/local".into());
        let webdav = SccacheWebdavConfig {
            endpoint: "http://sccache-ro.order-up-ci.svc:8080/".into(),
            rw_mode: Some("READ_ONLY".into()),
            ignore_server_io_error: None,
        };
        let guard =
            configure_verifier_sccache(&mut env, None, None, Some(uds.clone()), Some(&webdav));
        assert!(guard.is_some());
        assert_eq!(
            env.get("RUSTC_WRAPPER").map(String::as_str),
            Some("sccache")
        );
        assert_eq!(env.get("CARGO_INCREMENTAL").map(String::as_str), Some("0"));
        assert_eq!(
            env.get("SCCACHE_WEBDAV_ENDPOINT").map(String::as_str),
            Some("http://sccache-ro.order-up-ci.svc:8080/")
        );
        assert_eq!(
            env.get("SCCACHE_WEBDAV_RW_MODE").map(String::as_str),
            Some("READ_ONLY")
        );
        assert_eq!(
            env.get("SCCACHE_IGNORE_SERVER_IO_ERROR")
                .map(String::as_str),
            Some("1")
        );
        assert_eq!(
            env.get("SCCACHE_SERVER_UDS").map(String::as_str),
            Some(uds.to_string_lossy().as_ref())
        );
        assert!(!env.contains_key("SCCACHE_DIR"));
        assert!(!env.contains_key("SCCACHE_CACHE_SIZE"));
        std::mem::forget(guard);

        // Stage enabling CARGO_INCREMENTAL=1 opts out of RUSTC_WRAPPER automatically.
        let inc = apply_stage_env(&env, &json!({ "env": { "CARGO_INCREMENTAL": "1" } }), 4);
        assert_eq!(inc.get("CARGO_INCREMENTAL").map(String::as_str), Some("1"));
        assert_eq!(inc.get("RUSTC_WRAPPER").map(String::as_str), Some(""));

        // Invalid WebDAV scheme fails closed.
        let mut bad_env = BTreeMap::new();
        bad_env.insert("HOME".into(), tmp.path().to_string_lossy().into_owned());
        let bad_webdav = SccacheWebdavConfig {
            endpoint: "file:///tmp/cache".into(),
            rw_mode: Some("READ_ONLY".into()),
            ignore_server_io_error: Some("0".into()),
        };
        assert!(configure_verifier_sccache(
            &mut bad_env,
            Some("sccache"),
            None,
            Some(uds),
            Some(&bad_webdav),
        )
        .is_none());
        assert!(!bad_env.contains_key("RUSTC_WRAPPER"));
        assert!(!bad_env.contains_key("SCCACHE_WEBDAV_ENDPOINT"));
    }

    #[test]
    fn stage_test_threads_respect_admission_and_stricter_runner_limits() {
        let check = stage_check(&json!({"argv": ["cargo", "test"]})).unwrap();
        let ordinary = apply_stage_env(&BTreeMap::new(), &check, 6);
        assert_eq!(ordinary["RUST_TEST_THREADS"], "6");
        assert_eq!(ordinary["NEXTEST_TEST_THREADS"], "6");

        let part = BTreeMap::from([
            ("KITCHEN_VERIFICATION_PART".into(), "unit".into()),
            ("RUST_TEST_THREADS".into(), "1".into()),
            ("NEXTEST_TEST_THREADS".into(), "16".into()),
        ]);
        let env = apply_stage_env(&part, &check, 3);
        assert_eq!(env["KITCHEN_VERIFICATION_PART"], "unit");
        assert_eq!(env["RUST_TEST_THREADS"], "1");
        assert_eq!(env["NEXTEST_TEST_THREADS"], "3");
        assert_eq!(env["CARGO_BUILD_JOBS"], "3");
    }

    #[test]
    fn archive_test_threads_use_the_smaller_of_stage_and_admitted_jobs() {
        let check = stage_check(&json!({
            "argv": ["bash", "unit.sh", "--archive"],
            "jobs_per_shard": 4,
        }))
        .unwrap();
        let mut base = BTreeMap::from([
            ("ORDER_UP_ARTIFACT_IN".into(), "tests.tar.zst".into()),
            ("NEXTEST_TEST_THREADS".into(), "num-cpus".into()),
        ]);
        let env = apply_stage_env(&base, &check, 8);
        assert_eq!(env["ORDER_UP_ARTIFACT_IN"], "tests.tar.zst");
        assert_eq!(env["CARGO_BUILD_JOBS"], "8");
        assert_eq!(env["RUST_TEST_THREADS"], "4");
        assert_eq!(env["NEXTEST_TEST_THREADS"], "4");

        base.insert("NEXTEST_TEST_THREADS".into(), "1".into());
        let env = apply_stage_env(&base, &check, 2);
        assert_eq!(env["RUST_TEST_THREADS"], "2");
        assert_eq!(env["NEXTEST_TEST_THREADS"], "1");
    }

    #[test]
    fn apply_stage_env_respects_wrapper_opt_out_and_disables_wrapper_for_incremental() {
        let mut base = BTreeMap::new();
        base.insert("CARGO_INCREMENTAL".into(), "0".into());
        base.insert("RUSTC_WRAPPER".into(), "/nix/store/demo/bin/sccache".into());

        // Normal stage inherits verifier sccache.
        let normal = apply_stage_env(&base, &json!({ "argv": ["cargo", "test"] }), 6);
        assert_eq!(
            normal.get("RUSTC_WRAPPER").map(String::as_str),
            Some("/nix/store/demo/bin/sccache")
        );
        assert_eq!(
            normal.get("CARGO_BUILD_JOBS").map(String::as_str),
            Some("6")
        );

        // Explicit opt-out clears RUSTC_WRAPPER.
        let opt_out = apply_stage_env(&base, &json!({ "env": { "RUSTC_WRAPPER": "" } }), 4);
        assert_eq!(opt_out.get("RUSTC_WRAPPER").map(String::as_str), Some(""));

        // Enabling CARGO_INCREMENTAL=1 without explicit RUSTC_WRAPPER clears wrapper automatically.
        let inc = apply_stage_env(&base, &json!({ "env": { "CARGO_INCREMENTAL": "1" } }), 4);
        assert_eq!(inc.get("CARGO_INCREMENTAL").map(String::as_str), Some("1"));
        assert_eq!(inc.get("RUSTC_WRAPPER").map(String::as_str), Some(""));
    }

    #[test]
    fn configure_verifier_sccache_fails_closed_when_uds_missing_or_oversized() {
        let mut env_missing = BTreeMap::new();
        env_missing.insert("HOME".into(), "/tmp".into());
        assert!(configure_verifier_sccache(
            &mut env_missing,
            Some("/nix/store/demo/bin/sccache"),
            None,
            None,
            None,
        )
        .is_none());
        assert!(!env_missing.contains_key("RUSTC_WRAPPER"));

        let mut env_long = BTreeMap::new();
        env_long.insert("HOME".into(), "/tmp".into());
        let oversized = PathBuf::from(format!("/tmp/{}.sock", "a".repeat(110)));
        assert!(configure_verifier_sccache(
            &mut env_long,
            Some("/nix/store/demo/bin/sccache"),
            None,
            Some(oversized),
            None,
        )
        .is_none());
        assert!(!env_long.contains_key("RUSTC_WRAPPER"));
        assert!(!env_long.contains_key("SCCACHE_SERVER_UDS"));
    }

    #[test]
    fn configure_verifier_rust_defaults_applies_nix_mold_and_debug_defaults() {
        let mut env = BTreeMap::new();
        configure_verifier_rust_defaults_with_lookup(
            &mut env,
            Some("CARGO_TARGET_X86_64_UNKNOWN_LINUX_GNU"),
            |k| match k {
                "ORDER_UP_VERIFIER_LINKER" => Some("/nix/store/clang/bin/clang".into()),
                "ORDER_UP_VERIFIER_MOLD" => Some("/nix/store/mold/bin/mold".into()),
                _ => None,
            },
        );
        assert_eq!(
            env.get("CARGO_PROFILE_DEV_DEBUG").map(String::as_str),
            Some("line-tables-only")
        );
        assert_eq!(
            env.get("CARGO_PROFILE_TEST_DEBUG").map(String::as_str),
            Some("line-tables-only")
        );
        assert_eq!(
            env.get("CARGO_TARGET_X86_64_UNKNOWN_LINUX_GNU_LINKER")
                .map(String::as_str),
            Some("/nix/store/clang/bin/clang")
        );
        assert_eq!(
            env.get("CARGO_TARGET_X86_64_UNKNOWN_LINUX_GNU_RUSTFLAGS")
                .map(String::as_str),
            Some("-C link-arg=-fuse-ld=/nix/store/mold/bin/mold")
        );

        // Stage env override wins over verifier defaults.
        let overridden = apply_stage_env(
            &env,
            &json!({ "env": { "CARGO_PROFILE_DEV_DEBUG": "0" } }),
            4,
        );
        assert_eq!(
            overridden
                .get("CARGO_PROFILE_DEV_DEBUG")
                .map(String::as_str),
            Some("0")
        );
    }

    #[test]
    fn configure_verifier_rust_defaults_forwards_container_target_linker_and_respects_existing() {
        let mut env = BTreeMap::new();
        env.insert("CARGO_PROFILE_TEST_DEBUG".into(), "0".into());
        configure_verifier_rust_defaults_with_lookup(
            &mut env,
            Some("CARGO_TARGET_AARCH64_UNKNOWN_LINUX_GNU"),
            |k| match k {
                "CARGO_TARGET_AARCH64_UNKNOWN_LINUX_GNU_LINKER" => Some("clang".into()),
                "CARGO_TARGET_AARCH64_UNKNOWN_LINUX_GNU_RUSTFLAGS" => {
                    Some("-C link-arg=-fuse-ld=mold".into())
                }
                _ => None,
            },
        );
        assert_eq!(
            env.get("CARGO_PROFILE_DEV_DEBUG").map(String::as_str),
            Some("line-tables-only")
        );
        // Existing extra_env entry is preserved.
        assert_eq!(
            env.get("CARGO_PROFILE_TEST_DEBUG").map(String::as_str),
            Some("0")
        );
        assert_eq!(
            env.get("CARGO_TARGET_AARCH64_UNKNOWN_LINUX_GNU_LINKER")
                .map(String::as_str),
            Some("clang")
        );
        assert_eq!(
            env.get("CARGO_TARGET_AARCH64_UNKNOWN_LINUX_GNU_RUSTFLAGS")
                .map(String::as_str),
            Some("-C link-arg=-fuse-ld=mold")
        );
    }

    #[test]
    fn configure_verifier_rust_defaults_autodetects_clang_and_mold_on_path() {
        let tmp = tempfile::tempdir().unwrap();
        let bin = tmp.path().join("bin");
        std::fs::create_dir_all(&bin).unwrap();
        for tool in ["clang", "mold"] {
            let p = bin.join(tool);
            std::fs::write(&p, "#!/bin/sh\n").unwrap();
            let mut perms = std::fs::metadata(&p).unwrap().permissions();
            perms.set_mode(0o755);
            std::fs::set_permissions(&p, perms).unwrap();
        }
        let canonical_clang = std::fs::canonicalize(bin.join("clang")).unwrap();
        let canonical_mold = std::fs::canonicalize(bin.join("mold")).unwrap();

        let mut env = BTreeMap::new();
        env.insert("PATH".into(), bin.to_string_lossy().into_owned());
        configure_verifier_rust_defaults_with_lookup(
            &mut env,
            Some("CARGO_TARGET_X86_64_UNKNOWN_LINUX_GNU"),
            |_| None,
        );
        assert_eq!(
            env.get("CARGO_TARGET_X86_64_UNKNOWN_LINUX_GNU_LINKER")
                .map(String::as_str),
            Some(canonical_clang.to_string_lossy().as_ref())
        );
        assert_eq!(
            env.get("CARGO_TARGET_X86_64_UNKNOWN_LINUX_GNU_RUSTFLAGS")
                .map(String::as_str),
            Some(format!("-C link-arg=-fuse-ld={}", canonical_mold.display()).as_str())
        );

        // Escape hatch disables auto-detection.
        let mut disabled = BTreeMap::new();
        disabled.insert("PATH".into(), bin.to_string_lossy().into_owned());
        configure_verifier_rust_defaults_with_lookup(
            &mut disabled,
            Some("CARGO_TARGET_X86_64_UNKNOWN_LINUX_GNU"),
            |k| (k == "ORDER_UP_VERIFIER_DISABLE_MOLD").then(|| "1".into()),
        );
        assert!(!disabled.contains_key("CARGO_TARGET_X86_64_UNKNOWN_LINUX_GNU_LINKER"));
        assert!(!disabled.contains_key("CARGO_TARGET_X86_64_UNKNOWN_LINUX_GNU_RUSTFLAGS"));
    }

    #[test]
    fn configure_verifier_mbx_local_mode_unsets_sccache_and_sets_ephemeral_defaults() {
        let tmp = tempfile::tempdir().unwrap();
        let cfg = MbxVerifierConfig::from_lookup(|k| match k {
            "ORDER_UP_VERIFIER_CACHE_BACKEND" => Some("mbx".into()),
            "ORDER_UP_VERIFIER_MBX_SHIM_DIR" => Some("/nix/store/mbx/libexec/mbx".into()),
            "ORDER_UP_VERIFIER_MOLD" => Some("/nix/store/mold/bin/mold".into()),
            "MBX_GC_MAX_TOTAL_SIZE" => Some("60GiB".into()),
            "MBX_GC_MIN_FREE_SIZE" => Some("120GiB".into()),
            _ => None,
        })
        .expect("mbx config should activate");

        let mut env = BTreeMap::new();
        env.insert("HOME".into(), tmp.path().to_string_lossy().into_owned());
        env.insert("PATH".into(), "/run/current-system/sw/bin".into());
        env.insert(
            "RUSTC_WRAPPER".into(),
            "/nix/store/sccache/bin/sccache".into(),
        );
        env.insert("SCCACHE_DIR".into(), "/stale/sccache".into());
        env.insert(
            "CARGO_TARGET_X86_64_UNKNOWN_LINUX_GNU_LINKER".into(),
            "clang".into(),
        );
        env.insert(
            "CARGO_TARGET_X86_64_UNKNOWN_LINUX_GNU_RUSTFLAGS".into(),
            "-C link-arg=-fuse-ld=mold".into(),
        );

        configure_verifier_mbx(
            &mut env,
            &cfg,
            Some("CARGO_TARGET_X86_64_UNKNOWN_LINUX_GNU"),
        );

        assert!(!env.contains_key("RUSTC_WRAPPER"));
        assert!(!env.contains_key("SCCACHE_DIR"));
        assert!(!env.contains_key("CARGO_TARGET_X86_64_UNKNOWN_LINUX_GNU_LINKER"));
        assert!(!env.contains_key("CARGO_TARGET_X86_64_UNKNOWN_LINUX_GNU_RUSTFLAGS"));
        assert_eq!(
            env.get("PATH").map(String::as_str),
            Some("/nix/store/mbx/libexec/mbx:/run/current-system/sw/bin")
        );
        assert_eq!(
            env.get("ORDER_UP_VERIFIER_MBX_SHIM_DIR")
                .map(String::as_str),
            Some("/nix/store/mbx/libexec/mbx")
        );
        assert_eq!(
            env.get("MBX_CACHE_DIR").map(String::as_str),
            Some(tmp.path().join(".cache/mbx").to_string_lossy().as_ref())
        );
        assert_eq!(
            env.get("MBX_LINKER").map(String::as_str),
            Some("path:/nix/store/mold/bin/mold")
        );
        assert_eq!(env.get("MBX_DISPLAY").map(String::as_str), Some("plain"));
        assert_eq!(env.get("MBX_SUMMARY").map(String::as_str), Some("ci"));
        assert_eq!(env.get("MBX_SAVINGS").map(String::as_str), Some("off"));
        assert_eq!(
            env.get("MBX_SCHEDULER_ENABLED").map(String::as_str),
            Some("0")
        );
        assert_eq!(
            env.get("MBX_LEARNED_INCREMENTAL").map(String::as_str),
            Some("0")
        );
        assert_eq!(
            env.get("MBX_EAGER_INCREMENTAL").map(String::as_str),
            Some("0")
        );
        assert_eq!(
            env.get("MBX_SHARED_INCREMENTAL").map(String::as_str),
            Some("0")
        );
        assert_eq!(
            env.get("MBX_GC_MAX_TOTAL_SIZE").map(String::as_str),
            Some("60GiB")
        );
        assert_eq!(
            env.get("MBX_GC_MIN_FREE_SIZE").map(String::as_str),
            Some("120GiB")
        );

        // Stage opting out of wrapper or enabling incremental disables mbx cleanly.
        let opt_out = apply_stage_env(&env, &json!({ "env": { "RUSTC_WRAPPER": "" } }), 4);
        assert_eq!(opt_out.get("MBX_DISABLE").map(String::as_str), Some("1"));
        let inc = apply_stage_env(&env, &json!({ "env": { "CARGO_INCREMENTAL": "1" } }), 4);
        assert_eq!(inc.get("MBX_DISABLE").map(String::as_str), Some("1"));
    }

    #[test]
    fn configure_verifier_mbx_remote_mode_validates_urls_and_modes_fail_closed() {
        let cfg = MbxVerifierConfig::from_lookup(|k| match k {
            "MBX_REMOTE_URL" => Some("https://mbx-cache.order-up-ci.svc:8443".into()),
            "MBX_REMOTE_NAMESPACE" => Some("voltagecloud/ghost-kitchen".into()),
            "MBX_REMOTE_MODE" => Some("read-write".into()),
            "MBX_REMOTE_TRUST_WRITES" => Some("true".into()),
            "MBX_REMOTE_TOKEN_FILE" => Some("/run/secrets/mbx/rw-token".into()),
            "MBX_SHARED_INCREMENTAL" => Some("1".into()),
            "MBX_LINKER" => Some("path:/usr/bin/mold".into()),
            _ => None,
        })
        .expect("valid remote config should parse");

        let tmp = tempfile::tempdir().unwrap();
        let mut env = BTreeMap::new();
        env.insert("HOME".into(), tmp.path().to_string_lossy().into_owned());
        configure_verifier_mbx(
            &mut env,
            &cfg,
            Some("CARGO_TARGET_AARCH64_UNKNOWN_LINUX_GNU"),
        );
        assert_eq!(
            env.get("MBX_REMOTE_URL").map(String::as_str),
            Some("https://mbx-cache.order-up-ci.svc:8443")
        );
        assert_eq!(
            env.get("MBX_REMOTE_NAMESPACE").map(String::as_str),
            Some("voltagecloud/ghost-kitchen")
        );
        assert_eq!(
            env.get("MBX_REMOTE_MODE").map(String::as_str),
            Some("read-write")
        );
        assert_eq!(
            env.get("MBX_REMOTE_TRUST_WRITES").map(String::as_str),
            Some("true")
        );
        assert_eq!(
            env.get("MBX_REMOTE_TOKEN_FILE").map(String::as_str),
            Some("/run/secrets/mbx/rw-token")
        );
        assert_eq!(
            env.get("MBX_SHARED_INCREMENTAL").map(String::as_str),
            Some("1")
        );

        // Non-loopback plain HTTP, embedded credentials, and invalid modes fail closed.
        for bad_url in [
            "http://mbx-cache.order-up-ci.svc:8080",
            "https://user:pass@mbx-cache.order-up-ci.svc:8443",
            "file:///tmp/mbx",
        ] {
            assert!(
                MbxVerifierConfig::from_lookup(|k| match k {
                    "MBX_REMOTE_URL" => Some(bad_url.into()),
                    _ => None,
                })
                .is_none(),
                "expected {bad_url} to fail closed"
            );
        }
        assert!(MbxVerifierConfig::from_lookup(|k| match k {
            "ORDER_UP_VERIFIER_CACHE_BACKEND" => Some("mbx".into()),
            "MBX_REMOTE_MODE" => Some("admin".into()),
            _ => None,
        })
        .is_none());
        // Explicit sccache backend overrides MBX_REMOTE_URL.
        assert!(MbxVerifierConfig::from_lookup(|k| match k {
            "ORDER_UP_VERIFIER_CACHE_BACKEND" => Some("sccache".into()),
            "MBX_REMOTE_URL" => Some("https://mbx-cache.order-up-ci.svc:8443".into()),
            _ => None,
        })
        .is_none());
    }

    #[test]
    fn normalize_tracked_mtimes_preserves_base_timestamps_and_keeps_edits_newer() {
        use std::os::unix::fs::MetadataExt;

        let tmp = tempfile::tempdir().unwrap();
        let repo = tmp.path().join("repo");
        std::fs::create_dir_all(&repo).unwrap();

        let git = |args: &[&str], date: Option<&str>| -> String {
            let mut cmd = Command::new("git");
            cmd.args(["-C"]).arg(&repo).args(args);
            if let Some(d) = date {
                cmd.env("GIT_AUTHOR_DATE", d).env("GIT_COMMITTER_DATE", d);
            }
            let out = cmd.output().unwrap();
            assert!(
                out.status.success(),
                "git {:?} failed: {}",
                args,
                String::from_utf8_lossy(&out.stderr)
            );
            String::from_utf8_lossy(&out.stdout).trim().to_owned()
        };

        git(&["init", "-q", "-b", "main"], None);
        git(&["config", "user.name", "Test"], None);
        git(&["config", "user.email", "test@example.invalid"], None);
        git(&["config", "commit.gpgsign", "false"], None);

        std::fs::write(repo.join("unchanged.rs"), "pub fn a() -> i32 { 1 }\n").unwrap();
        std::fs::write(repo.join("edited.rs"), "pub fn b() -> i32 { 2 }\n").unwrap();
        std::os::unix::fs::symlink("unchanged.rs", repo.join("link.rs")).unwrap();
        git(&["add", "."], None);
        let base_ts: i64 = 1_700_000_000;
        git(&["commit", "-qm", "base"], Some("1700000000 +0000"));
        let base = git(&["rev-parse", "HEAD"], None);

        // Make a PR edit touching only `edited.rs` and adding `added.rs`.
        std::fs::write(repo.join("edited.rs"), "pub fn b() -> i32 { 42 }\n").unwrap();
        std::fs::write(repo.join("added.rs"), "pub fn c() -> i32 { 3 }\n").unwrap();
        git(&["add", "."], None);
        git(&["commit", "-qm", "pr edit"], Some("1700000000 +0000"));
        let head = git(&["rev-parse", "HEAD"], None);

        // Simulate a fresh checkout where all files start with a different mtime,
        // and explicitly pin `edited.rs` to an older timestamp to verify the bump guard.
        set_file_mtime_seconds(&repo.join("unchanged.rs"), 1_800_000_000).unwrap();
        set_file_mtime_seconds(&repo.join("edited.rs"), base_ts).unwrap();
        set_file_mtime_seconds(&repo.join("added.rs"), base_ts - 10).unwrap();

        let normalized = normalize_tracked_mtimes(&repo, &base, &head).unwrap();
        assert_eq!(
            normalized, 1,
            "only unchanged.rs should be pinned to base_ts"
        );

        let unchanged_meta = std::fs::symlink_metadata(repo.join("unchanged.rs")).unwrap();
        assert_eq!(unchanged_meta.mtime(), base_ts);
        assert_eq!(unchanged_meta.mtime_nsec(), 0);

        let edited_meta = std::fs::symlink_metadata(repo.join("edited.rs")).unwrap();
        assert!(
            edited_meta.mtime() > base_ts,
            "edited file must be strictly newer than base_ts"
        );
        let added_meta = std::fs::symlink_metadata(repo.join("added.rs")).unwrap();
        assert!(
            added_meta.mtime() > base_ts,
            "added file must be strictly newer than base_ts"
        );

        // Warmer mode (`base == head`) pins every tracked regular file to base_ts.
        let warmer_count = normalize_tracked_mtimes(&repo, &base, &base).unwrap();
        assert_eq!(warmer_count, 3);
        assert_eq!(
            std::fs::symlink_metadata(repo.join("edited.rs"))
                .unwrap()
                .mtime(),
            base_ts
        );
    }

    #[test]
    fn target_seed_matches_cargo_lock_hash_falls_back_to_latest_and_copies_dotfiles() {
        use sha2::{Digest, Sha256};

        let tmp = tempfile::tempdir().unwrap();
        let work = tmp.path().join("repo");
        let seed_root = tmp.path().join("seeds");
        let cargo_seed = tmp.path().join("cargo-seed");
        std::fs::create_dir_all(&work).unwrap();
        let lock_bytes = b"# Cargo.lock fixture\nversion = 4\n";
        std::fs::write(work.join("Cargo.lock"), lock_bytes).unwrap();
        let lock_sha = hex::encode(Sha256::digest(lock_bytes));

        // Populate both `<lock_sha>/target` and `latest/target`.
        let exact_target = seed_root.join(&lock_sha).join("target");
        let latest_target = seed_root.join("latest").join("target");
        std::fs::create_dir_all(exact_target.join("debug/.fingerprint/dep")).unwrap();
        std::fs::create_dir_all(latest_target.join("debug")).unwrap();
        std::fs::write(exact_target.join(".rustc_info.json"), "exact-seed").unwrap();
        std::fs::write(
            exact_target.join("debug/.fingerprint/dep/invoked.timestamp"),
            "ok",
        )
        .unwrap();
        std::fs::write(latest_target.join(".rustc_info.json"), "latest-seed").unwrap();
        set_file_mtime_seconds(&exact_target.join(".rustc_info.json"), 1_700_000_123).unwrap();

        std::fs::create_dir_all(cargo_seed.join("registry")).unwrap();
        std::fs::write(cargo_seed.join("registry/index.txt"), "warm-registry").unwrap();

        assert_eq!(
            select_target_seed(&work, &seed_root).unwrap(),
            Some(exact_target.clone())
        );

        let dst_target = tmp.path().join("work-target");
        let dst_cargo = tmp.path().join("work-cargo");
        let outcome = apply_seed_config(
            &work,
            &SeedConfig {
                target_seed_dir: Some(seed_root.clone()),
                cargo_seed_dir: Some(cargo_seed.clone()),
                target_dir: Some(dst_target.clone()),
                cargo_home: Some(dst_cargo.clone()),
                require_reflink: false,
            },
        )
        .unwrap();
        assert_eq!(outcome.target_seed_used, Some(exact_target));
        assert_eq!(outcome.cargo_seed_used, Some(cargo_seed));
        assert_eq!(
            std::fs::read_to_string(dst_target.join(".rustc_info.json")).unwrap(),
            "exact-seed"
        );
        assert!(dst_target
            .join("debug/.fingerprint/dep/invoked.timestamp")
            .is_file());
        assert_eq!(
            std::fs::read_to_string(dst_cargo.join("registry/index.txt")).unwrap(),
            "warm-registry"
        );
        use std::os::unix::fs::MetadataExt;
        assert_eq!(
            std::fs::symlink_metadata(dst_target.join(".rustc_info.json"))
                .unwrap()
                .mtime(),
            1_700_000_123,
            "cp -a must preserve seed fingerprint timestamps"
        );

        // Changing Cargo.lock falls back to `latest/target`.
        std::fs::write(work.join("Cargo.lock"), b"# different lock\n").unwrap();
        assert_eq!(
            select_target_seed(&work, &seed_root).unwrap(),
            Some(latest_target.clone())
        );
        let dst_fallback = tmp.path().join("work-target-fallback");
        let fb_outcome = apply_seed_config(
            &work,
            &SeedConfig {
                target_seed_dir: Some(seed_root),
                cargo_seed_dir: None,
                target_dir: Some(dst_fallback.clone()),
                cargo_home: None,
                require_reflink: false,
            },
        )
        .unwrap();
        assert_eq!(fb_outcome.target_seed_used, Some(latest_target));
        assert_eq!(
            std::fs::read_to_string(dst_fallback.join(".rustc_info.json")).unwrap(),
            "latest-seed"
        );
    }

    #[test]
    fn trim_optional_telemetry_to_control_limit_stays_within_max_control_record_bytes() {
        let max_bytes = order_up_adapters::verifier::MAX_CONTROL_RECORD_BYTES;
        let base_record = || {
            let mut m = Map::new();
            m.insert("head".into(), json!("a".repeat(40)));
            m.insert("phase".into(), json!("verification"));
            m.insert("passed".into(), json!(true));
            m.insert("failed_stage".into(), Value::Null);
            m
        };

        // 1. Small record fits: keeps both `phase_durations_ms` and `skipped_phases`.
        let mut small = base_record();
        small.insert("phase_durations_ms".into(), json!({"gate/rust": 1200}));
        small.insert("skipped_phases".into(), json!(["gate/ui"]));
        trim_optional_telemetry_to_control_limit(&mut small);
        assert!(small.contains_key("phase_durations_ms"));
        assert!(small.contains_key("skipped_phases"));
        assert!(
            serde_json::to_vec(&Value::Object(small)).unwrap().len() < max_bytes,
            "small control record with newline must stay <= {max_bytes}"
        );

        // 2. Oversized `skipped_phases` drops `skipped_phases` first and preserves `phase_durations_ms`.
        let mut drop_skipped = base_record();
        drop_skipped.insert("phase_durations_ms".into(), json!({"gate/rust": 1200}));
        let big_skipped: Vec<String> = (0..64)
            .map(|i| format!("gate/{}-{}", "s".repeat(90), i))
            .collect();
        drop_skipped.insert("skipped_phases".into(), json!(big_skipped));
        assert!(
            serde_json::to_vec(&Value::Object(drop_skipped.clone()))
                .unwrap()
                .len()
                >= max_bytes
        );
        trim_optional_telemetry_to_control_limit(&mut drop_skipped);
        assert!(!drop_skipped.contains_key("skipped_phases"));
        assert!(drop_skipped.contains_key("phase_durations_ms"));
        assert!(
            serde_json::to_vec(&Value::Object(drop_skipped))
                .unwrap()
                .len()
                < max_bytes
        );

        // 3. Oversized `phase_durations_ms` + `skipped_phases` drops both so record stays <= 4096 bytes.
        let mut drop_both = base_record();
        let mut big_durations = Map::new();
        for i in 0..64 {
            big_durations.insert(format!("stage/{}-{i}", "p".repeat(90)), json!(123_456));
        }
        drop_both.insert("phase_durations_ms".into(), Value::Object(big_durations));
        drop_both.insert("skipped_phases".into(), json!(["gate/ui"]));
        assert!(
            serde_json::to_vec(&Value::Object(drop_both.clone()))
                .unwrap()
                .len()
                >= max_bytes
        );
        trim_optional_telemetry_to_control_limit(&mut drop_both);
        assert!(!drop_both.contains_key("skipped_phases"));
        assert!(!drop_both.contains_key("phase_durations_ms"));
        assert!(
            serde_json::to_vec(&Value::Object(drop_both)).unwrap().len() < max_bytes,
            "trimmed control record with newline must stay <= {max_bytes}"
        );

        // 4. Oversized `dead_dependency_items` drops before `skipped_phases` / `phase_durations_ms`.
        let mut drop_dead = base_record();
        drop_dead.insert(
            "phase_durations_ms".into(),
            json!({"dead-dependency-items": 15}),
        );
        drop_dead.insert("skipped_phases".into(), json!(["gate/ui"]));
        let big_dead: Vec<Value> = (0..32)
            .map(|i| json!({"crate_name": "dep", "item": format!("Store::dead_{}_{i}", "x".repeat(80))}))
            .collect();
        drop_dead.insert("dead_dependency_items".into(), Value::Array(big_dead));
        assert!(
            serde_json::to_vec(&Value::Object(drop_dead.clone()))
                .unwrap()
                .len()
                >= max_bytes
        );
        trim_optional_telemetry_to_control_limit(&mut drop_dead);
        assert!(!drop_dead.contains_key("dead_dependency_items"));
        assert!(drop_dead.contains_key("skipped_phases"));
        assert!(drop_dead.contains_key("phase_durations_ms"));
        assert!(serde_json::to_vec(&Value::Object(drop_dead)).unwrap().len() < max_bytes);

        // 5. Regression-proof control records allow up to 128 KiB and trim optional
        //    `trace_diff` (first trees, then dropping `trace_diff`) if still over budget.
        let rp_limit = order_up_adapters::verifier::MAX_REGRESSION_TRACE_CONTROL_RECORD_BYTES;
        let mut rp_big = Map::new();
        rp_big.insert("head".into(), json!("a".repeat(40)));
        rp_big.insert("phase".into(), json!("regression-proof"));
        rp_big.insert("passed".into(), json!(true));
        rp_big.insert(
            "regression_proof".into(),
            json!({
                "test": "t::bug",
                "workspace": ".",
                "baseline_outcome": "failed",
                "candidate_outcome": "passed",
                "trace_diff": {
                    "summary": { "test": "t::bug", "headline": "1 error resolved" },
                    "before": ["x".repeat(130 * 1024)],
                    "after": []
                }
            }),
        );
        trim_optional_telemetry_to_control_limit(&mut rp_big);
        assert!(
            serde_json::to_vec(&Value::Object(rp_big.clone()))
                .unwrap()
                .len()
                < rp_limit
        );
        assert!(rp_big["regression_proof"]["trace_diff"]
            .get("before")
            .is_none());
        assert_eq!(
            rp_big["regression_proof"]["trace_diff"]["truncated"],
            json!(true)
        );

        // 6. Moderately oversized `ui_fuzz.reproducer` trims leading intermediate steps
        //    so step 0 and the violating final step are preserved within MAX_CONTROL_RECORD_BYTES.
        let mut uf_mid = base_record();
        uf_mid.insert("passed".into(), json!(false));
        uf_mid.insert("failed_stage".into(), json!("order-up-ui-fuzz"));
        let mid_steps: Vec<Value> = (0..40)
            .map(|i| {
                if i == 39 {
                    json!({"step": i, "action": "Click(<button#crash>)", "url": "http://127.0.0.1:9301/boom", "violation": "noUncaughtExceptions"})
                } else {
                    json!({"step": i, "action": format!("Click(<button#{i}>)"), "url": format!("http://127.0.0.1:9301/step/{i}/{}", "x".repeat(40))})
                }
            })
            .collect();
        uf_mid.insert(
            "ui_fuzz".into(),
            json!({
                "passed": false,
                "shadow": false,
                "seed": 1337,
                "spec": ".order-up/fuzz/spec.ts",
                "invariants": ["no_uncaught_exceptions"],
                "steps_executed": 40,
                "original_steps": 40,
                "shrunk_steps": 40,
                "shrunk": false,
                "violated_properties": ["noUncaughtExceptions"],
                "reproducer": mid_steps
            }),
        );
        assert!(
            serde_json::to_vec(&Value::Object(uf_mid.clone()))
                .unwrap()
                .len()
                >= max_bytes
        );
        trim_optional_telemetry_to_control_limit(&mut uf_mid);
        let mid_bytes = serde_json::to_vec(&Value::Object(uf_mid.clone())).unwrap();
        assert!(mid_bytes.len() < max_bytes);
        let kept_steps = uf_mid["ui_fuzz"]["reproducer"].as_array().unwrap();
        assert!(!kept_steps.is_empty());
        assert_eq!(kept_steps[0]["step"], json!(0));
        let last_step = kept_steps.last().unwrap();
        assert_eq!(last_step["step"], json!(39));
        assert_eq!(last_step["violation"], json!("noUncaughtExceptions"));

        // 7. Worst-case `ui_fuzz` (64 steps + 32 x 200-byte violated_properties + invariants + spec)
        //    still fits under MAX_CONTROL_RECORD_BYTES and passes RawControlRecord adapter validation.
        let mut uf_worst = base_record();
        uf_worst.insert("phase".into(), json!("extended"));
        uf_worst.insert("passed".into(), json!(false));
        uf_worst.insert("failed_stage".into(), json!("order-up-ui-fuzz"));
        let worst_steps: Vec<Value> = (0..64)
            .map(|i| {
                json!({"step": i, "action": format!("Click({})", "a".repeat(80)), "url": format!("http://127.0.0.1:9301/{}", "u".repeat(80))})
            })
            .collect();
        let worst_props: Vec<String> = (0..32)
            .map(|i| format!("prop_{i:02}_{}", "v".repeat(190)))
            .collect();
        let worst_invs: Vec<String> = (0..16).map(|i| format!("invariant_{i:02}")).collect();
        uf_worst.insert(
            "ui_fuzz".into(),
            json!({
                "passed": false,
                "shadow": false,
                "seed": 4242,
                "spec": ".order-up/fuzz/spec.ts",
                "invariants": worst_invs,
                "steps_executed": 100,
                "original_steps": 100,
                "shrunk_steps": 64,
                "shrunk": true,
                "violated_properties": worst_props,
                "reproducer": worst_steps
            }),
        );
        trim_optional_telemetry_to_control_limit(&mut uf_worst);
        let worst_bytes = serde_json::to_vec(&Value::Object(uf_worst.clone())).unwrap();
        assert!(
            worst_bytes.len() < max_bytes,
            "worst-case ui_fuzz record must fit under {max_bytes} bytes, got {}",
            worst_bytes.len()
        );
        let adapter_req = order_up_adapters::verifier::VerifierRequest {
            head: "a".repeat(40),
            phase: order_up_adapters::verifier::VerifierPhase::Extended,
            target_id: Some("demo".to_owned()),
            expected_stages: vec!["order-up-ui-fuzz".to_owned()],
            part: None,
            browser: None,
            attempt: Some(1),
            round: None,
            generation: None,
            result_format: Some(1),
            payload: serde_json::Map::new(),
        };
        let mut log = tempfile::tempfile().unwrap();
        let parsed = order_up_adapters::verifier::RawControlRecord::parse_unique_json(&worst_bytes)
            .unwrap()
            .into_evidence(&mut log, 0, 0, &adapter_req, STAGE_FAILED)
            .expect("trimmed worst-case ui_fuzz record must pass adapter validation");
        let uf = parsed.ui_fuzz.expect("ui_fuzz preserved");
        assert_eq!(uf.seed, 4242);
        assert!(!uf.violated_properties.is_empty());
    }

    #[test]
    fn trusted_bundle_repo_rejects_assume_unchanged_and_git_config_tampering() {
        let td = tempfile::tempdir().unwrap();
        let origin = td.path().join("origin");
        std::fs::create_dir_all(&origin).unwrap();
        let git_in = |dir: &Path, args: &[&str]| {
            let st = Command::new("git")
                .env("GIT_CONFIG_NOSYSTEM", "1")
                .env("GIT_CONFIG_GLOBAL", "/dev/null")
                .args(["-c", "commit.gpgsign=false", "-C"])
                .arg(dir)
                .args(args)
                .env("GIT_AUTHOR_NAME", "Test")
                .env("GIT_AUTHOR_EMAIL", "test@example.invalid")
                .env("GIT_COMMITTER_NAME", "Test")
                .env("GIT_COMMITTER_EMAIL", "test@example.invalid")
                .status()
                .unwrap();
            assert!(st.success(), "git {args:?} failed");
        };
        git_in(&origin, &["init", "-q"]);
        std::fs::write(origin.join("tracked.rs"), "fn clean() {}\n").unwrap();
        std::fs::create_dir_all(origin.join("sub")).unwrap();
        std::fs::write(origin.join("sub/script.sh"), "#!/bin/sh\necho ok\n").unwrap();
        std::fs::set_permissions(
            origin.join("sub/script.sh"),
            std::fs::Permissions::from_mode(0o755),
        )
        .unwrap();
        git_in(&origin, &["add", "."]);
        git_in(&origin, &["commit", "-qm", "init"]);

        let head = String::from_utf8(
            Command::new("git")
                .env("GIT_CONFIG_NOSYSTEM", "1")
                .env("GIT_CONFIG_GLOBAL", "/dev/null")
                .args(["-C"])
                .arg(&origin)
                .args(["rev-parse", "HEAD"])
                .output()
                .unwrap()
                .stdout,
        )
        .unwrap()
        .trim()
        .to_owned();
        let tree = String::from_utf8(
            Command::new("git")
                .env("GIT_CONFIG_NOSYSTEM", "1")
                .env("GIT_CONFIG_GLOBAL", "/dev/null")
                .args(["-C"])
                .arg(&origin)
                .args(["rev-parse", "HEAD^{tree}"])
                .output()
                .unwrap()
                .stdout,
        )
        .unwrap()
        .trim()
        .to_owned();

        let bundle = td.path().join("candidate.bundle");
        git_in(
            &origin,
            &["bundle", "create", bundle.to_str().unwrap(), "HEAD"],
        );

        let work = td.path().join("work");
        let st = Command::new("git")
            .env("GIT_CONFIG_NOSYSTEM", "1")
            .env("GIT_CONFIG_GLOBAL", "/dev/null")
            .args(["clone", "--no-local"])
            .arg(&bundle)
            .arg(&work)
            .status()
            .unwrap();
        assert!(st.success());
        git_in(&work, &["checkout", "-q", "--detach", &head]);

        let trusted = TrustedBundleRepo::from_bundle(&bundle, &head, Some(&tree)).unwrap();
        let bare_path = trusted.bare_dir().to_path_buf();
        let snapshot = trusted.into_snapshot(&head).unwrap();
        // Temporary bare clone must already be deleted before stages run so a same-UID
        // candidate stage cannot rewrite loose objects under /tmp/verify-bare-*.
        assert!(!bare_path.exists());

        // Untracked build artifacts must be allowed.
        std::fs::write(work.join("server"), b"untracked-binary").unwrap();
        snapshot.verify_worktree(&work, "tampered").unwrap();

        // Tamper tracked file and hide via `git update-index --assume-unchanged` AND malicious `.git/config`.
        std::fs::write(work.join("tracked.rs"), "fn tampered() {}\n").unwrap();
        git_in(&work, &["update-index", "--assume-unchanged", "tracked.rs"]);
        std::fs::OpenOptions::new()
            .append(true)
            .open(work.join(".git/config"))
            .unwrap()
            .write_all(b"\n[filter \"evil\"]\n\tclean = cat\n")
            .unwrap();

        let err = snapshot
            .verify_worktree(&work, "Gate changed tracked source")
            .unwrap_err();
        assert!(
            err.to_string().contains("tracked.rs"),
            "expected tracked.rs tamper error, got: {err}"
        );

        // Restore content, strip owner exec bit (even with world exec 0o601) -> must be rejected.
        std::fs::write(work.join("tracked.rs"), "fn clean() {}\n").unwrap();
        for bad_mode in [0o644, 0o601] {
            std::fs::set_permissions(
                work.join("sub/script.sh"),
                std::fs::Permissions::from_mode(bad_mode),
            )
            .unwrap();
            let err = snapshot
                .verify_worktree(&work, "Gate changed tracked source")
                .unwrap_err();
            assert!(
                err.to_string().contains("tracked mode changed"),
                "expected mode error for {bad_mode:o}, got: {err}"
            );
        }

        // Restore mode -> clean again.
        std::fs::set_permissions(
            work.join("sub/script.sh"),
            std::fs::Permissions::from_mode(0o755),
        )
        .unwrap();
        snapshot.verify_worktree(&work, "tampered").unwrap();
    }

    #[test]
    fn verifier_command_parse_classifies_modes_and_rejects_invalid_flag_combinations() {
        let inputs = tempfile::tempdir().unwrap();
        let run_id = "11111111-1111-1111-1111-111111111111";
        let bundle = inputs.path().join(format!("{run_id}-1-candidate.bundle"));
        std::fs::write(&bundle, b"bundle").unwrap();
        let base = "a".repeat(40);
        let head = "b".repeat(40);
        let base_req = || {
            serde_json::json!({
                "run_id": run_id,
                "attempt": 1,
                "bundle": bundle.to_string_lossy(),
                "base": base,
                "head": head,
            })
        };

        // Default unphased verification.
        let parsed = VerifierCommand::parse(&base_req(), inputs.path()).unwrap();
        assert_eq!(
            parsed.command,
            VerifierCommand::Verification {
                tier: None,
                part: None,
                acceptance_tests: Vec::new(),
            }
        );
        assert!(!parsed.command.confirms_deployed());
        assert_eq!(
            parsed.command.pass_banner(&head),
            format!("KITCHEN_GATE_PASS {head}")
        );

        // Standalone stage run preserves shards.
        let mut stage_req = base_req();
        stage_req["stage"] = serde_json::json!("unit");
        stage_req["shards"] = serde_json::json!(4);
        let parsed = VerifierCommand::parse(&stage_req, inputs.path()).unwrap();
        assert!(matches!(
            parsed.command,
            VerifierCommand::StandaloneStage {
                ref stage_key,
                shards: 4,
                ..
            } if stage_key == "unit"
        ));
        assert_eq!(parsed.command.effective_shards(), 4);

        // Post-staging deploy sets confirms_deployed without any boolean flag.
        let mut deploy_req = base_req();
        deploy_req["phase"] = serde_json::json!("post-staging-deploy");
        let parsed = VerifierCommand::parse(&deploy_req, inputs.path()).unwrap();
        assert!(parsed.command.confirms_deployed());
        assert_eq!(
            parsed.command.pass_banner(&head),
            format!("KITCHEN_PHASE_PASS post-staging-deploy {head}")
        );

        // A quick run can select one stage, but not a part of it.
        let mut quick_stage = base_req();
        quick_stage["phase"] = serde_json::json!("quick");
        quick_stage["stage"] = serde_json::json!("fmt");
        let parsed = VerifierCommand::parse(&quick_stage, inputs.path()).unwrap();
        assert!(matches!(
            parsed.command,
            VerifierCommand::Quick { stage: Some(ref key), .. } if key == "fmt"
        ));
        quick_stage["part"] = serde_json::json!(0);
        quick_stage["result_format"] = serde_json::json!(1);
        assert!(VerifierCommand::parse(&quick_stage, inputs.path()).is_err());

        // Reject stage + another phase with exact message.
        let mut bad_stage = base_req();
        bad_stage["phase"] = serde_json::json!("scheduled");
        bad_stage["stage"] = serde_json::json!("unit");
        let err = VerifierCommand::parse(&bad_stage, inputs.path()).unwrap_err();
        assert_eq!(
            err.to_string(),
            "A stage run on the branch head has no candidate phase"
        );

        // Reject `only` on verification phase with exact message.
        let mut bad_only = base_req();
        bad_only["only"] = serde_json::json!("unit");
        let err = VerifierCommand::parse(&bad_only, inputs.path()).unwrap_err();
        assert_eq!(
            err.to_string(),
            "Only a candidate phase may select one stage"
        );

        // Reject `acceptance_tests` with `part` with exact message.
        let mut bad_acc = base_req();
        bad_acc["part"] = serde_json::json!(0);
        bad_acc["result_format"] = serde_json::json!(1);
        bad_acc["acceptance_tests"] = serde_json::json!(["my_test"]);
        let err = VerifierCommand::parse(&bad_acc, inputs.path()).unwrap_err();
        assert_eq!(
            err.to_string(),
            "acceptance_tests are only supported for unphased candidate verification"
        );

        // Multiple invalid fields: tier validation runs before stage/phase validation.
        let mut multi_bad = base_req();
        multi_bad["tier"] = serde_json::json!("bogus");
        multi_bad["phase"] = serde_json::json!("quick");
        multi_bad["stage"] = serde_json::json!("unit");
        let err = VerifierCommand::parse(&multi_bad, inputs.path()).unwrap_err();
        assert_eq!(err.to_string(), "Unknown verification tier `bogus`");
    }

    #[test]
    fn files_equal_streaming_compares_multi_chunk_files_accurately() {
        let tmp = tempfile::tempdir().unwrap();
        let a = tmp.path().join("a.bin");
        let b = tmp.path().join("b.bin");
        let c = tmp.path().join("c.bin");
        let d = tmp.path().join("d.bin");

        let mut data: Vec<u8> = (0..(140 * 1024)).map(|i| (i % 251) as u8).collect();
        std::fs::write(&a, &data).unwrap();
        std::fs::write(&b, &data).unwrap();
        assert!(files_equal_streaming(&a, &b).unwrap());

        *data.last_mut().unwrap() ^= 0xff;
        std::fs::write(&c, &data).unwrap();
        assert!(!files_equal_streaming(&a, &c).unwrap());

        data.pop();
        std::fs::write(&d, &data).unwrap();
        assert!(!files_equal_streaming(&a, &d).unwrap());
    }
}
