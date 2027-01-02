//! Maintenance and bounded storage inventory for verifier-owned clones.
//! The verifier holds a shared flock on the workspace root for the lifetime of
//! checks and browser reviews.

use std::collections::HashSet;
use std::fs::{self, File, TryLockError};
use std::io::Read;
use std::os::unix::fs::{MetadataExt, OpenOptionsExt};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::{Duration, SystemTime};

use anyhow::{bail, ensure, Result};
use regex::Regex;
use serde::Serialize;
use uuid::Uuid;

use order_up_verifier::check::DEFAULT_WORKSPACE;

const CARGO_TAG: &[u8] = b"Signature: 8a477f597d28d172789f06886806bc55\n# This file is a cache directory tag created by cargo.";
const CACHES: [&str; 5] = ["deps", "build", "incremental", ".fingerprint", "examples"];
const AUX_TARGET_DIRS: [&str; 4] = ["fuzz", "mutants", "llvm-cov-target", "nextest"];
const CARGO_LOCKS: [&str; 3] = [".cargo-lock", ".cargo-build-lock", ".cargo-artifact-lock"];
const MAX_WALK_DEPTH: u8 = 64;
const DEFAULT_MAX_INVENTORY_ENTRIES: usize = 10_000_000;

#[derive(Default, Serialize)]
struct Report {
    apply: bool,
    busy: bool,
    checkouts: usize,
    measured_profiles: usize,
    estimated_cache_bytes: u64,
    eligible_profiles: usize,
    estimated_eligible_bytes: u64,
    removed_profiles: usize,
    estimated_removed_bytes: u64,
    eligible_retirements: usize,
    estimated_retire_bytes: u64,
    removed_retirements: usize,
    estimated_retired_bytes: u64,
    errors: usize,
}

#[derive(Default, Serialize)]
struct StorageInventoryReport {
    hours: u64,
    busy: bool,
    partial: bool,
    truncated: bool,
    run_dirs: usize,
    checkouts: usize,
    unrecognized_entries: usize,
    files_scanned: usize,
    checkout_files_bytes: u64,
    git_objects_bytes: u64,
    retained_cargo_bytes: u64,
    prunable_cargo_bytes: u64,
    remaining_bytes: u64,
    total_bytes: u64,
    errors: usize,
}

pub(super) fn run(mut args: impl Iterator<Item = String>) -> Result<()> {
    let hours: u64 = args.next().unwrap_or_default().parse()?;
    ensure!((1..=8760).contains(&hours), "expected 1 to 8760 hours");
    let mut apply = false;
    let mut retire_hours: Option<u64> = None;
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--apply" => {
                ensure!(!apply, "duplicate --apply flag");
                apply = true;
            }
            "--retire-hours" => {
                ensure!(retire_hours.is_none(), "duplicate --retire-hours flag");
                let raw = args.next().unwrap_or_default();
                let parsed: u64 = raw.parse()?;
                ensure!(
                    (1..=8760).contains(&parsed),
                    "expected --retire-hours in 1..=8760"
                );
                retire_hours = Some(parsed);
            }
            _ => bail!("expected HOURS [--apply] [--retire-hours HOURS]"),
        }
    }
    if let Some(retire) = retire_hours {
        ensure!(
            retire >= hours,
            "--retire-hours ({retire}) must be >= cache retention hours ({hours})"
        );
    }
    let now = SystemTime::now();
    let cutoff = now - Duration::from_secs(hours * 3600);
    let retire_cutoff = retire_hours.map(|h| now - Duration::from_secs(h * 3600));
    let report = sweep_with_retirement(Path::new(DEFAULT_WORKSPACE), cutoff, retire_cutoff, apply)?;
    println!("{}", serde_json::to_string(&report)?);
    ensure!(
        report.errors == 0,
        "one or more cache inspections or removals failed"
    );
    Ok(())
}

pub(super) fn run_inventory(mut args: impl Iterator<Item = String>) -> Result<()> {
    let hours: u64 = match args.next() {
        Some(raw) => raw.parse()?,
        None => 24,
    };
    ensure!((1..=8760).contains(&hours), "expected 1 to 8760 hours");
    ensure!(args.next().is_none(), "expected [HOURS]");
    let cutoff = SystemTime::now() - Duration::from_secs(hours * 3600);
    let report = inventory_storage(
        Path::new(DEFAULT_WORKSPACE),
        hours,
        cutoff,
        DEFAULT_MAX_INVENTORY_ENTRIES,
    )?;
    println!("{}", serde_json::to_string(&report)?);
    ensure!(
        report.errors == 0,
        "one or more workspace inventory inspections failed"
    );
    Ok(())
}

fn directory(path: &Path) -> bool {
    path.symlink_metadata().is_ok_and(|m| m.is_dir())
}

fn git_marker(path: &Path) -> bool {
    path.symlink_metadata()
        .is_ok_and(|m| m.is_dir() || m.is_file())
}

fn checkout_regex() -> Result<Regex> {
    Ok(Regex::new(
        r"^[1-3](-[1-9][0-9]{0,9})?(-(verification|quick|scheduled|extended|pre-release|post-staging-deploy|regression-proof|bootstrap-verify|lint-proof)(-[a-zA-Z0-9_-]+)?)?(-shard[1-9][0-9]*)?$",
    )?)
}

fn open_workspace(root: &Path) -> std::io::Result<File> {
    File::options()
        .read(true)
        .custom_flags(libc::O_DIRECTORY | libc::O_NOFOLLOW)
        .open(root)
}

// Explicitly unlock flock(2) open file descriptions on drop so a concurrent
// fork/exec in another thread (e.g., spawning `git`) cannot briefly retain
// an inherited FD lock after the guard drops.
pub(super) struct LockGuard(File);

impl Drop for LockGuard {
    fn drop(&mut self) {
        let _ = self.0.unlock();
    }
}

struct LockGuards(Vec<File>);

impl Drop for LockGuards {
    fn drop(&mut self) {
        for file in &self.0 {
            let _ = file.unlock();
        }
    }
}

// Only the managed root is eligible for collection. Custom workspaces may
// not exist yet, but an alias of the managed root still needs protection.
pub(super) fn protect_session(workspace: &Path) -> Result<Option<LockGuard>> {
    protect_session_at(workspace, Path::new(DEFAULT_WORKSPACE))
}

fn protect_session_at(workspace: &Path, managed: &Path) -> Result<Option<LockGuard>> {
    if workspace != managed && workspace.canonicalize().as_deref().ok() != Some(managed) {
        return Ok(None);
    }
    let lock = open_workspace(managed)?;
    lock.lock_shared()?;
    Ok(Some(LockGuard(lock)))
}

#[cfg(test)]
fn sweep(root: &Path, cutoff: SystemTime, apply: bool) -> Result<Report> {
    sweep_with_retirement(root, cutoff, None, apply)
}

fn sweep_with_retirement(
    root: &Path,
    cutoff: SystemTime,
    retire_cutoff: Option<SystemTime>,
    apply: bool,
) -> Result<Report> {
    let mut report = Report {
        apply,
        ..Report::default()
    };
    let lock = open_workspace(root)?;
    let root_dev = root.symlink_metadata()?.dev();
    let checkout = checkout_regex()?;
    for run in fs::read_dir(root)? {
        let run = run?;
        let name = run.file_name();
        let name = name.to_string_lossy();
        if !run.file_type()?.is_dir()
            || !Uuid::parse_str(&name).is_ok_and(|id| id.to_string() == name)
        {
            continue;
        }
        let mut retired_any = false;
        for entry in fs::read_dir(run.path())? {
            let entry = entry?;
            if !entry.file_type()?.is_dir()
                || !checkout.is_match(&entry.file_name().to_string_lossy())
            {
                continue;
            }
            // Give a waiting check priority between checkouts. Never wait for
            // a running check, including when the work is in another clone.
            match lock.try_lock() {
                Ok(()) => {}
                Err(TryLockError::WouldBlock) => {
                    report.busy = true;
                    return Ok(report);
                }
                Err(TryLockError::Error(e)) => return Err(e.into()),
            }
            // Recheck after acquiring the lock. A check may have replaced a
            // directory between enumeration and admission.
            if !directory(&run.path()) || !directory(&entry.path()) {
                lock.unlock()?;
                continue;
            }
            report.checkouts += 1;
            let res = inspect_checkout(&entry.path(), root_dev, cutoff, retire_cutoff, &mut report);
            match res {
                Ok(retired) => retired_any |= retired,
                Err(_) => report.errors += 1,
            }
            lock.unlock()?;
        }
        if apply && retired_any {
            match lock.try_lock() {
                Ok(()) => {
                    if directory(&run.path())
                        && fs::read_dir(run.path())
                            .map(|mut it| it.next().is_none())
                            .unwrap_or(false)
                    {
                        let _ = fs::remove_dir(run.path());
                    }
                    lock.unlock()?;
                }
                Err(TryLockError::WouldBlock) => {
                    report.busy = true;
                    return Ok(report);
                }
                Err(TryLockError::Error(e)) => return Err(e.into()),
            }
        }
    }
    if apply {
        run_mbx_gc_if_configured(root);
    }
    Ok(report)
}

fn run_mbx_gc_if_configured(root: &Path) {
    let Ok(mbx_bin) = std::env::var("ORDER_UP_VERIFIER_MBX") else {
        return;
    };
    let mbx_bin = mbx_bin.trim();
    if mbx_bin.is_empty() {
        return;
    }
    let cache_dir = std::env::var("MBX_CACHE_DIR")
        .ok()
        .map(|s| s.trim().to_owned())
        .filter(|s| !s.is_empty())
        .map(PathBuf::from)
        .unwrap_or_else(|| root.join(".cache").join("mbx"));
    if !cache_dir.is_dir() {
        return;
    }
    let _ = Command::new(mbx_bin)
        .arg("gc")
        .env("MBX_CACHE_DIR", &cache_dir)
        .env("MBX_DISPLAY", "plain")
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status();
}

fn inspect_checkout(
    work: &Path,
    root_dev: u64,
    cutoff: SystemTime,
    retire_cutoff: Option<SystemTime>,
    report: &mut Report,
) -> Result<bool> {
    if !git_marker(&work.join(".git")) {
        return Ok(false);
    }
    if let Some(retire_at) = retire_cutoff {
        if let Some((retire_bytes, _locks)) = try_measure_retirement(work, root_dev, retire_at)? {
            report.eligible_retirements += 1;
            report.estimated_retire_bytes += retire_bytes;
            if report.apply {
                fs::remove_dir_all(work)?;
                report.removed_retirements += 1;
                report.estimated_retired_bytes += retire_bytes;
                return Ok(true);
            }
            // In dry-run mode, still report Cargo profile caches below so
            // existing cache-gc metrics remain consistent with prior runs.
        }
    }
    inspect_target(work, root_dev, cutoff, report)?;
    Ok(false)
}

fn is_cargo_cachedir_tag(tag: &Path, root_dev: u64) -> Result<bool> {
    if !tag
        .symlink_metadata()
        .is_ok_and(|m| m.is_file() && m.dev() == root_dev)
    {
        return Ok(false);
    }
    let mut prefix = Vec::new();
    File::open(tag)?
        .take(CARGO_TAG.len() as u64)
        .read_to_end(&mut prefix)?;
    Ok(prefix == CARGO_TAG)
}

// Cargo omits `target/CACHEDIR.TAG` when a script pre-creates a subdirectory
// under `target/` (e.g. `target/fuzz/logs`) before Cargo's first invocation.
// Accept an untagged `target/` only when `CACHEDIR.TAG` is absent (never when a
// foreign non-Cargo tag exists) and Cargo's own markers prove ownership.
fn has_cargo_target_provenance(target: &Path, root_dev: u64) -> Result<bool> {
    let tag = target.join("CACHEDIR.TAG");
    match tag.symlink_metadata() {
        Ok(_) => return is_cargo_cachedir_tag(&tag, root_dev),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
        Err(e) => return Err(e.into()),
    }
    // Top-level Cargo build ran in `target/` alongside standard/triple profiles.
    let rustc_info = target.join(".rustc_info.json");
    if rustc_info
        .symlink_metadata()
        .is_ok_and(|m| m.is_file() && m.dev() == root_dev)
        && !collect_standard_profiles(target, root_dev)?.is_empty()
    {
        return Ok(true);
    }
    // Auxiliary-only Cargo run (e.g. `target/fuzz/check` or `target/fuzz/build`),
    // where Cargo wrote `CACHEDIR.TAG` inside the auxiliary directory.
    for aux_name in AUX_TARGET_DIRS {
        let aux_dir = target.join(aux_name);
        if !aux_dir
            .symlink_metadata()
            .is_ok_and(|m| m.is_dir() && m.dev() == root_dev)
        {
            continue;
        }
        if is_cargo_cachedir_tag(&aux_dir.join("CACHEDIR.TAG"), root_dev)? {
            return Ok(true);
        }
        for entry in fs::read_dir(&aux_dir)? {
            let entry = entry?;
            let path = entry.path();
            if path
                .symlink_metadata()
                .is_ok_and(|m| m.is_dir() && m.dev() == root_dev)
                && is_cargo_cachedir_tag(&path.join("CACHEDIR.TAG"), root_dev)?
            {
                return Ok(true);
            }
        }
    }
    Ok(false)
}

fn has_valid_cargo_target(work: &Path, target: &Path, root_dev: u64) -> Result<bool> {
    if !target
        .symlink_metadata()
        .is_ok_and(|m| m.is_dir() && m.dev() == root_dev)
    {
        return Ok(false);
    }
    if !has_cargo_target_provenance(target, root_dev)? {
        return Ok(false);
    }
    // Protect tracked files even if a stage has changed the index.
    for query in [
        ["ls-tree", "--name-only", "HEAD", "--", "target"],
        ["ls-files", "--cached", "--full-name", "--", "target"],
    ] {
        let tracked = Command::new("git")
            .current_dir(work)
            .args(["--no-optional-locks", "-c", "core.fsmonitor=false"])
            .args(query)
            .env("GIT_NO_LAZY_FETCH", "1")
            .stderr(Stdio::null())
            .output()?;
        ensure!(tracked.status.success(), "cannot inspect tracked files");
        if !tracked.stdout.is_empty() {
            return Ok(false);
        }
    }
    Ok(true)
}

fn collect_standard_profiles(target: &Path, root_dev: u64) -> Result<Vec<PathBuf>> {
    let mut profiles = Vec::new();
    for profile in ["debug", "release"] {
        let dir = target.join(profile);
        if dir
            .symlink_metadata()
            .is_ok_and(|m| m.is_dir() && m.dev() == root_dev)
            && directory(&dir.join(".fingerprint"))
        {
            profiles.push(dir);
        }
    }
    // Also discover cross/triple target profiles like target/x86_64-unknown-linux-gnu/{debug,release}
    // or target/wasm32-unknown-unknown/{debug,release}.
    for entry in fs::read_dir(target)? {
        let entry = entry?;
        let name = entry.file_name();
        let name = name.to_string_lossy();
        if matches!(name.as_ref(), "debug" | "release" | "tmp" | "doc")
            || AUX_TARGET_DIRS.contains(&name.as_ref())
            || name.starts_with('.')
        {
            continue;
        }
        let path = entry.path();
        if !path
            .symlink_metadata()
            .is_ok_and(|m| m.is_dir() && m.dev() == root_dev)
        {
            continue;
        }
        for profile in ["debug", "release"] {
            let dir = path.join(profile);
            if dir
                .symlink_metadata()
                .is_ok_and(|m| m.is_dir() && m.dev() == root_dev)
                && directory(&dir.join(".fingerprint"))
            {
                profiles.push(dir);
            }
        }
    }
    Ok(profiles)
}

fn inspect_target(
    work: &Path,
    root_dev: u64,
    cutoff: SystemTime,
    report: &mut Report,
) -> Result<()> {
    let target = work.join("target");
    if !has_valid_cargo_target(work, &target, root_dev)? {
        return Ok(());
    }
    for dir in collect_standard_profiles(&target, root_dev)? {
        let Some(_locks) = profile_locks(&dir)? else {
            continue;
        };
        let usage = measure_profile(&dir, cutoff)?;
        report.measured_profiles += 1;
        report.estimated_cache_bytes += usage.bytes;
        if !usage.eligible {
            continue;
        }
        report.eligible_profiles += 1;
        report.estimated_eligible_bytes += usage.bytes;
        if report.apply {
            for name in CACHES {
                let path = dir.join(name);
                if directory(&path) {
                    fs::remove_dir_all(path)?;
                }
            }
            report.removed_profiles += 1;
            report.estimated_removed_bytes += usage.bytes;
        }
    }
    for aux_name in AUX_TARGET_DIRS {
        let aux_dir = target.join(aux_name);
        if !aux_dir
            .symlink_metadata()
            .is_ok_and(|m| m.is_dir() && m.dev() == root_dev)
        {
            continue;
        }
        let Some(_locks) = acquire_all_cargo_locks(&aux_dir, root_dev)? else {
            continue;
        };
        let mut usage = CacheUsage {
            bytes: 0,
            eligible: true,
        };
        measure_directory(&aux_dir, root_dev, cutoff, 0, &mut usage)?;
        report.measured_profiles += 1;
        report.estimated_cache_bytes += usage.bytes;
        if !usage.eligible {
            continue;
        }
        report.eligible_profiles += 1;
        report.estimated_eligible_bytes += usage.bytes;
        if report.apply {
            fs::remove_dir_all(&aux_dir)?;
            report.removed_profiles += 1;
            report.estimated_removed_bytes += usage.bytes;
        }
    }
    Ok(())
}

// Acquire non-blocking exclusive locks on every Cargo lock file found under
// `root` (bounded depth, same device, no symlinks). Returns Ok(None) if any
// lock is held by an active build.
fn acquire_all_cargo_locks(root: &Path, root_dev: u64) -> Result<Option<LockGuards>> {
    let mut guards = LockGuards(Vec::new());
    let mut stack = vec![(root.to_path_buf(), 0u8)];
    while let Some((dir, depth)) = stack.pop() {
        if depth > 6 {
            continue;
        }
        let Ok(meta) = dir.symlink_metadata() else {
            continue;
        };
        if !meta.is_dir() || meta.dev() != root_dev {
            continue;
        }
        for lock_name in CARGO_LOCKS {
            let path = dir.join(lock_name);
            let file = match File::options()
                .read(true)
                .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
                .open(&path)
            {
                Ok(file) => file,
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
                Err(_) => return Ok(None),
            };
            if !file.metadata()?.is_file() {
                return Ok(None);
            }
            match file.try_lock() {
                Ok(()) => guards.0.push(file),
                Err(TryLockError::WouldBlock) => return Ok(None),
                Err(TryLockError::Error(e)) => return Err(e.into()),
            }
        }
        if let Ok(entries) = fs::read_dir(&dir) {
            for entry in entries.flatten() {
                if entry.file_type().is_ok_and(|t| t.is_dir()) {
                    stack.push((entry.path(), depth + 1));
                }
            }
        }
    }
    Ok(Some(guards))
}

fn try_measure_retirement(
    work: &Path,
    root_dev: u64,
    retire_cutoff: SystemTime,
) -> Result<Option<(u64, LockGuards)>> {
    let meta = work.symlink_metadata()?;
    if !meta.is_dir() || meta.dev() != root_dev {
        return Ok(None);
    }
    let Some(locks) = acquire_all_cargo_locks(work, root_dev)? else {
        return Ok(None);
    };
    let mut seen_inodes: HashSet<(u64, u64)> = HashSet::new();
    let mut bytes = 0u64;
    let eligible = walk_retirement(
        work,
        root_dev,
        retire_cutoff,
        0,
        &mut seen_inodes,
        &mut bytes,
    )?;
    if !eligible || (seen_inodes.is_empty() && meta.modified()? >= retire_cutoff) {
        return Ok(None);
    }
    Ok(Some((bytes, locks)))
}

// Walks a checkout to verify every file and symlink (without following
// symlinks) is older than `retire_cutoff` and stays on `root_dev`. Directory
// mtimes are intentionally ignored because an earlier 24h cache prune updates
// `target/<profile>`'s directory mtime when unlinking `deps/`.
fn walk_retirement(
    dir: &Path,
    root_dev: u64,
    retire_cutoff: SystemTime,
    depth: u8,
    seen_inodes: &mut HashSet<(u64, u64)>,
    bytes: &mut u64,
) -> Result<bool> {
    if depth > MAX_WALK_DEPTH {
        return Ok(false);
    }
    let meta = dir.symlink_metadata()?;
    if !meta.is_dir() || meta.dev() != root_dev {
        return Ok(false);
    }
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        let path = entry.path();
        let m = path.symlink_metadata()?;
        if m.dev() != root_dev {
            return Ok(false);
        }
        if m.is_dir() {
            if !walk_retirement(
                &path,
                root_dev,
                retire_cutoff,
                depth + 1,
                seen_inodes,
                bytes,
            )? {
                return Ok(false);
            }
        } else if m.is_file() || m.file_type().is_symlink() {
            if m.modified()? >= retire_cutoff {
                return Ok(false);
            }
            // Symlinks inside a git working tree are unlinked safely without
            // dereferencing by `fs::remove_dir_all`.
            if seen_inodes.insert((m.dev(), m.ino())) {
                *bytes += m.blocks() * 512;
            }
        } else {
            return Ok(false);
        }
    }
    Ok(true)
}

// Cargo versions using separate build and artifact locks can leave the
// original lock idle. Hold all existing locks through measurement and removal.
fn profile_locks(dir: &Path) -> Result<Option<LockGuards>> {
    let mut guards = LockGuards(Vec::new());
    for name in CARGO_LOCKS {
        let file = match File::options()
            .read(true)
            .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
            .open(dir.join(name))
        {
            Ok(file) => file,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                if name == ".cargo-lock" {
                    return Ok(None);
                }
                continue;
            }
            Err(e) => return Err(e.into()),
        };
        if !file.metadata()?.is_file() {
            return Ok(None);
        }
        match file.try_lock() {
            Ok(()) => guards.0.push(file),
            Err(TryLockError::WouldBlock) => return Ok(None),
            Err(TryLockError::Error(e)) => return Err(e.into()),
        }
    }
    Ok(Some(guards))
}

struct CacheUsage {
    bytes: u64,
    eligible: bool,
}

fn measure_profile(profile: &Path, cutoff: SystemTime) -> Result<CacheUsage> {
    let meta = profile.symlink_metadata()?;
    let mut usage = CacheUsage {
        bytes: 0,
        eligible: meta.modified()? < cutoff,
    };
    for name in CACHES {
        let path = profile.join(name);
        match path.symlink_metadata() {
            Ok(m) if m.is_dir() => measure_directory(&path, meta.dev(), cutoff, 0, &mut usage)?,
            Ok(_) => usage.eligible = false,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => return Err(e.into()),
        }
    }
    Ok(usage)
}

// Walk depth first so even a wide deps directory costs one open iterator.
// Continue counting recent caches, but disqualify the whole profile if any
// member is recent, linked to another tree, or cannot be safely traversed.
fn measure_directory(
    dir: &Path,
    device: u64,
    cutoff: SystemTime,
    depth: u8,
    usage: &mut CacheUsage,
) -> Result<()> {
    let meta = dir.symlink_metadata()?;
    if depth > MAX_WALK_DEPTH || !meta.is_dir() || meta.dev() != device {
        usage.eligible = false;
        return Ok(());
    }
    usage.eligible &= meta.modified()? < cutoff;
    for child in fs::read_dir(dir)? {
        let child = child?;
        let m = child.metadata()?;
        if m.is_dir() {
            measure_directory(&child.path(), device, cutoff, depth + 1, usage)?;
        } else if m.is_file() && m.dev() == device {
            usage.eligible &= m.modified()? < cutoff;
            // A second link may retain the data after deletion.
            if m.nlink() == 1 {
                usage.bytes += m.blocks() * 512;
            }
        } else {
            usage.eligible = false;
        }
    }
    Ok(())
}

#[derive(Clone, Copy)]
enum Bucket {
    CheckoutFiles,
    GitObjects,
    RetainedCargo,
    PrunableCargo,
    Remaining,
}

struct InventoryState {
    root_dev: u64,
    max_entries: usize,
    seen_inodes: HashSet<(u64, u64)>,
    report: StorageInventoryReport,
}

impl InventoryState {
    fn add_bytes(&mut self, bucket: Bucket, bytes: u64) {
        match bucket {
            Bucket::CheckoutFiles => self.report.checkout_files_bytes += bytes,
            Bucket::GitObjects => self.report.git_objects_bytes += bytes,
            Bucket::RetainedCargo => self.report.retained_cargo_bytes += bytes,
            Bucket::PrunableCargo => self.report.prunable_cargo_bytes += bytes,
            Bucket::Remaining => self.report.remaining_bytes += bytes,
        }
        self.report.total_bytes += bytes;
    }

    fn walk_tree(&mut self, path: &Path, bucket: Bucket, depth: u8) {
        if self.report.truncated {
            return;
        }
        if depth > MAX_WALK_DEPTH {
            self.report.partial = true;
            return;
        }
        let meta = match path.symlink_metadata() {
            Ok(m) => m,
            Err(_) => {
                self.report.partial = true;
                return;
            }
        };
        if meta.dev() != self.root_dev {
            self.report.partial = true;
            return;
        }
        if self.report.files_scanned >= self.max_entries {
            self.report.partial = true;
            self.report.truncated = true;
            return;
        }
        self.report.files_scanned += 1;
        if meta.file_type().is_symlink() {
            return;
        }
        if meta.is_file() {
            if self.seen_inodes.insert((meta.dev(), meta.ino())) {
                self.add_bytes(bucket, meta.blocks() * 512);
            }
            return;
        }
        if !meta.is_dir() {
            return;
        }
        let entries = match fs::read_dir(path) {
            Ok(it) => it,
            Err(_) => {
                self.report.partial = true;
                return;
            }
        };
        for entry in entries {
            if self.report.truncated {
                return;
            }
            match entry {
                Ok(e) => self.walk_tree(&e.path(), bucket, depth + 1),
                Err(_) => self.report.partial = true,
            }
        }
    }
}

fn inventory_storage(
    root: &Path,
    hours: u64,
    cutoff: SystemTime,
    max_entries: usize,
) -> Result<StorageInventoryReport> {
    let lock = open_workspace(root)?;
    let root_dev = root.symlink_metadata()?.dev();
    let checkout_re = checkout_regex()?;
    let mut state = InventoryState {
        root_dev,
        max_entries,
        seen_inodes: HashSet::new(),
        report: StorageInventoryReport {
            hours,
            ..StorageInventoryReport::default()
        },
    };

    for entry in fs::read_dir(root)? {
        if state.report.truncated {
            break;
        }
        let entry = entry?;
        let path = entry.path();
        let name = entry.file_name();
        let name_str = name.to_string_lossy();

        match lock.try_lock() {
            Ok(()) => {}
            Err(TryLockError::WouldBlock) => {
                state.report.busy = true;
                state.report.partial = true;
                return Ok(state.report);
            }
            Err(TryLockError::Error(e)) => return Err(e.into()),
        }

        let is_run_dir = path
            .symlink_metadata()
            .is_ok_and(|m| m.is_dir() && m.dev() == root_dev)
            && Uuid::parse_str(&name_str).is_ok_and(|id| id.to_string() == name_str);

        if is_run_dir {
            state.report.run_dirs += 1;
            inventory_run_dir(&path, &checkout_re, cutoff, &mut state);
        } else {
            state.report.unrecognized_entries += 1;
            state.walk_tree(&path, Bucket::Remaining, 0);
        }

        lock.unlock()?;
    }
    Ok(state.report)
}

fn inventory_run_dir(
    run_dir: &Path,
    checkout_re: &Regex,
    cutoff: SystemTime,
    state: &mut InventoryState,
) {
    let entries = match fs::read_dir(run_dir) {
        Ok(it) => it,
        Err(_) => {
            state.report.partial = true;
            return;
        }
    };
    for entry in entries {
        if state.report.truncated {
            return;
        }
        let Ok(entry) = entry else {
            state.report.partial = true;
            continue;
        };
        let path = entry.path();
        let name = entry.file_name();
        let is_checkout = path
            .symlink_metadata()
            .is_ok_and(|m| m.is_dir() && m.dev() == state.root_dev)
            && checkout_re.is_match(&name.to_string_lossy());
        if is_checkout {
            state.report.checkouts += 1;
            inventory_checkout(&path, cutoff, state);
        } else {
            state.report.unrecognized_entries += 1;
            state.walk_tree(&path, Bucket::Remaining, 1);
        }
    }
}

fn inventory_checkout(work: &Path, cutoff: SystemTime, state: &mut InventoryState) {
    let entries = match fs::read_dir(work) {
        Ok(it) => it,
        Err(_) => {
            state.report.partial = true;
            return;
        }
    };
    let mut target_dir: Option<PathBuf> = None;
    // Walk non-target entries first so any hardlink shared between the working
    // tree and `target/` is credited to the retained tree rather than prunable
    // Cargo caches.
    for entry in entries {
        if state.report.truncated {
            return;
        }
        let Ok(entry) = entry else {
            state.report.partial = true;
            continue;
        };
        let path = entry.path();
        let name = entry.file_name();
        if name == ".git" {
            state.walk_tree(&path, Bucket::GitObjects, 2);
        } else if name == "target" && directory(&path) {
            target_dir = Some(path);
        } else {
            state.walk_tree(&path, Bucket::CheckoutFiles, 2);
        }
    }
    if let Some(target) = target_dir {
        inventory_cargo_target(work, &target, cutoff, state);
    }
}

fn inventory_cargo_target(
    work: &Path,
    target: &Path,
    cutoff: SystemTime,
    state: &mut InventoryState,
) {
    let valid_cargo = git_marker(&work.join(".git"))
        && has_valid_cargo_target(work, target, state.root_dev).unwrap_or(false);
    if !valid_cargo {
        state.walk_tree(target, Bucket::CheckoutFiles, 2);
        return;
    }

    let standard_profiles: HashSet<PathBuf> = collect_standard_profiles(target, state.root_dev)
        .unwrap_or_default()
        .into_iter()
        .collect();

    // First walk retained files inside target (e.g. top-level binaries in
    // target/debug/*, CACHEDIR.TAG, locks) BEFORE prunable subdirectories so
    // files hardlinked between `target/debug/binary` and `target/debug/deps/*`
    // are attributed to `retained_cargo_bytes`.
    let mut prunable_roots: Vec<PathBuf> = Vec::new();
    let entries = match fs::read_dir(target) {
        Ok(it) => it,
        Err(_) => {
            state.report.partial = true;
            return;
        }
    };
    for entry in entries {
        if state.report.truncated {
            return;
        }
        let Ok(entry) = entry else {
            state.report.partial = true;
            continue;
        };
        let path = entry.path();
        let name = entry.file_name();
        let name_str = name.to_string_lossy();
        if AUX_TARGET_DIRS.contains(&name_str.as_ref()) && directory(&path) {
            let mut usage = CacheUsage {
                bytes: 0,
                eligible: true,
            };
            let eligible = acquire_all_cargo_locks(&path, state.root_dev)
                .ok()
                .flatten()
                .is_some()
                && measure_directory(&path, state.root_dev, cutoff, 0, &mut usage).is_ok()
                && usage.eligible;
            if eligible {
                prunable_roots.push(path);
            } else {
                state.walk_tree(&path, Bucket::RetainedCargo, 3);
            }
        } else if standard_profiles.contains(&path) {
            inventory_standard_profile(&path, cutoff, state, &mut prunable_roots);
        } else if directory(&path) {
            // Possibly a target-triple directory containing debug/release profiles.
            let mut has_triple_profile = false;
            for sub in ["debug", "release"] {
                if standard_profiles.contains(&path.join(sub)) {
                    has_triple_profile = true;
                }
            }
            if has_triple_profile {
                if let Ok(sub_entries) = fs::read_dir(&path) {
                    for sub_entry in sub_entries.flatten() {
                        let sub_path = sub_entry.path();
                        if standard_profiles.contains(&sub_path) {
                            inventory_standard_profile(
                                &sub_path,
                                cutoff,
                                state,
                                &mut prunable_roots,
                            );
                        } else {
                            state.walk_tree(&sub_path, Bucket::RetainedCargo, 4);
                        }
                    }
                } else {
                    state.report.partial = true;
                }
            } else {
                state.walk_tree(&path, Bucket::RetainedCargo, 3);
            }
        } else {
            state.walk_tree(&path, Bucket::RetainedCargo, 3);
        }
    }

    for prunable in prunable_roots {
        state.walk_tree(&prunable, Bucket::PrunableCargo, 4);
    }
}

fn inventory_standard_profile(
    profile_dir: &Path,
    cutoff: SystemTime,
    state: &mut InventoryState,
    prunable_roots: &mut Vec<PathBuf>,
) {
    let eligible = profile_locks(profile_dir).ok().flatten().is_some()
        && measure_profile(profile_dir, cutoff)
            .map(|u| u.eligible)
            .unwrap_or(false);
    let Ok(entries) = fs::read_dir(profile_dir) else {
        state.report.partial = true;
        return;
    };
    for entry in entries {
        if state.report.truncated {
            return;
        }
        let Ok(entry) = entry else {
            state.report.partial = true;
            continue;
        };
        let path = entry.path();
        let name = entry.file_name();
        let name_str = name.to_string_lossy();
        if eligible && CACHES.contains(&name_str.as_ref()) && directory(&path) {
            prunable_roots.push(path);
        } else {
            state.walk_tree(&path, Bucket::RetainedCargo, 4);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;
    use std::os::unix::fs::symlink;
    use std::path::PathBuf;
    use tempfile::TempDir;

    fn git(work: &Path, args: &[&str]) {
        assert!(Command::new("git")
            .current_dir(work)
            .args(args)
            .status()
            .unwrap()
            .success());
    }

    // Import a synthetic HEAD independently of local commit hooks and identity.
    fn seed_head(work: &Path, file: &str, branch: &str) {
        let mut import = Command::new("git")
            .current_dir(work)
            .args(["fast-import", "--quiet"])
            .stdin(Stdio::piped())
            .spawn()
            .unwrap();
        writeln!(import.stdin.take().unwrap(),
            "commit refs/heads/{branch}\ncommitter Fixture <test@example.org> 1234567890 +0000\ndata 4\ntest\nM 100644 inline {file}\ndata 4\ndata\n").unwrap();
        assert!(import.wait().unwrap().success());
        git(
            work,
            &["symbolic-ref", "HEAD", &format!("refs/heads/{branch}")],
        );
    }

    fn fixture() -> (TempDir, PathBuf) {
        let root = tempfile::tempdir().unwrap();
        let work = root
            .path()
            .join(Uuid::nil().to_string())
            .join("1-2-verification-3");
        let profile = work.join("target/debug");
        fs::create_dir_all(profile.join(".fingerprint")).unwrap();
        fs::create_dir_all(profile.join("deps")).unwrap();
        fs::write(work.join("target/CACHEDIR.TAG"), CARGO_TAG).unwrap();
        fs::write(profile.join(".cargo-lock"), "").unwrap();
        fs::write(profile.join("deps/artifact"), "compiler output").unwrap();
        fs::write(profile.join("binary"), "retained").unwrap();
        fs::write(work.join("report"), "evidence").unwrap();
        git(&work, &["init", "-q"]);
        seed_head(&work, "report", "initial");
        (root, work)
    }

    fn expired() -> SystemTime {
        SystemTime::now() + Duration::from_secs(60)
    }

    #[test]
    fn inventory_then_apply_only_removes_old_cache_directories() {
        let (root, work) = fixture();
        let artifact = work.join("target/debug/deps/artifact");
        let before = sweep(root.path(), expired(), false).unwrap();
        assert_eq!(before.errors, 0);
        let bytes = artifact.metadata().unwrap().blocks() * 512;
        assert_eq!(before.measured_profiles, 1);
        assert_eq!(before.estimated_cache_bytes, bytes);
        assert_eq!(before.estimated_eligible_bytes, bytes);
        assert_eq!(before.estimated_removed_bytes, 0);
        assert_eq!(before.eligible_profiles, 1);
        assert_eq!(before.removed_profiles, 0);
        assert!(artifact.exists());
        let applied = sweep(root.path(), expired(), true).unwrap();
        assert_eq!(applied.removed_profiles, 1);
        assert_eq!(applied.estimated_removed_bytes, bytes);
        assert!(!artifact.exists());
        for path in [
            "report",
            ".git",
            "target/CACHEDIR.TAG",
            "target/debug/binary",
            "target/debug/.cargo-lock",
        ] {
            assert!(work.join(path).exists());
        }
        assert_eq!(
            sweep(root.path(), expired(), true)
                .unwrap()
                .removed_profiles,
            0
        );
    }

    #[test]
    fn missing_managed_root_fails_closed_but_custom_workspaces_can_be_created() {
        let root = TempDir::new().unwrap();
        let managed = root.path().join("managed");
        assert!(protect_session_at(&managed, &managed).is_err());
        assert!(protect_session_at(&root.path().join("other"), &managed)
            .unwrap()
            .is_none());
    }

    #[test]
    fn workspace_locks_exclude_collection_until_the_last_reader_exits() {
        let root = TempDir::new().unwrap();
        let managed = root.path().canonicalize().unwrap();
        let alias = root.path().join("alias");
        symlink(&managed, &alias).unwrap();
        let first = protect_session_at(&managed, &managed).unwrap().unwrap();
        let second = protect_session_at(&alias, &managed).unwrap().unwrap();
        let collector = open_workspace(root.path()).unwrap();
        drop(first);
        assert!(matches!(
            collector.try_lock(),
            Err(TryLockError::WouldBlock)
        ));
        drop(second);
        // A parallel fixture spawning Git can briefly inherit the readers'
        // descriptors between fork and exec. A leaked lock must still fail.
        let deadline = std::time::Instant::now() + Duration::from_secs(1);
        loop {
            match collector.try_lock() {
                Ok(()) => break,
                Err(TryLockError::WouldBlock) if std::time::Instant::now() < deadline => {
                    std::thread::sleep(Duration::from_millis(1));
                }
                Err(err) => panic!("workspace still locked after both readers exited: {err}"),
            }
        }
    }

    #[test]
    fn busy_verifier_and_cargo_locks_protect_expired_caches() {
        let (root, work) = fixture();
        let guard = protect_session_at(root.path(), root.path())
            .unwrap()
            .unwrap();
        assert!(sweep(root.path(), expired(), true).unwrap().busy);
        drop(guard);
        let cargo = File::open(work.join("target/debug/.cargo-lock")).unwrap();
        cargo.lock().unwrap();
        assert_eq!(
            sweep(root.path(), expired(), true)
                .unwrap()
                .eligible_profiles,
            0
        );
        assert!(work.join("target/debug/deps/artifact").exists());
    }

    #[test]
    fn either_split_cargo_lock_protects_the_entire_profile() {
        let (root, work) = fixture();
        let dir = work.join("target/debug");
        for name in [".cargo-build-lock", ".cargo-artifact-lock"] {
            let guard = File::create(dir.join(name)).unwrap();
            guard.lock().unwrap();
            let result = sweep(root.path(), expired(), true).unwrap();
            assert_eq!(result.errors, 0);
            assert_eq!(result.measured_profiles, 0);
            assert!(dir.join("deps/artifact").exists());
            guard.unlock().unwrap();
        }
        let result = sweep(root.path(), expired(), true).unwrap();
        assert_eq!(result.removed_profiles, 1);
        assert!(dir.join(".cargo-build-lock").exists());
        assert!(dir.join(".cargo-artifact-lock").exists());
    }

    #[test]
    fn protects_recent_files_and_unrecognized_tags() {
        let (root, work) = fixture();
        let dir = work.join("target/debug");
        for path in [&dir, &dir.join("deps"), &dir.join(".fingerprint")] {
            File::open(path)
                .unwrap()
                .set_modified(SystemTime::UNIX_EPOCH)
                .unwrap();
        }
        let recent = sweep(
            root.path(),
            SystemTime::now() - Duration::from_secs(60),
            true,
        )
        .unwrap();
        assert_eq!(recent.measured_profiles, 1);
        assert_eq!(
            recent.estimated_cache_bytes,
            dir.join("deps/artifact").metadata().unwrap().blocks() * 512
        );
        assert_eq!(recent.estimated_eligible_bytes, 0);
        assert_eq!(recent.eligible_profiles, 0);
        fs::write(work.join("target/CACHEDIR.TAG"), "unknown").unwrap();
        assert_eq!(
            sweep(root.path(), expired(), true)
                .unwrap()
                .removed_profiles,
            0
        );
        assert!(dir.join("deps/artifact").exists());
    }

    #[test]
    fn excludes_shared_bytes_and_preserves_the_other_link() {
        let (root, work) = fixture();
        let retained = work.join("retained");
        fs::hard_link(work.join("target/debug/deps/artifact"), &retained).unwrap();
        let result = sweep(root.path(), expired(), true).unwrap();
        assert_eq!(result.removed_profiles, 1);
        assert_eq!(result.estimated_removed_bytes, 0);
        assert_eq!(fs::read_to_string(retained).unwrap(), "compiler output");
    }

    #[test]
    fn preserves_tracked_files_even_if_removed_from_index() {
        let (root, work) = fixture();
        git(&work, &["add", "-f", "target/debug/deps/artifact"]);
        assert_eq!(
            sweep(root.path(), expired(), true)
                .unwrap()
                .eligible_profiles,
            0
        );
        git(
            &work,
            &["rm", "--cached", "-q", "target/debug/deps/artifact"],
        );
        seed_head(&work, "target/debug/deps/artifact", "tracked");
        assert_eq!(
            sweep(root.path(), expired(), true)
                .unwrap()
                .removed_profiles,
            0
        );
        assert!(work.join("target/debug/deps/artifact").exists());
    }

    #[test]
    fn rejects_symlinks_and_unknown_checkout_names() {
        let (root, work) = fixture();
        let profile = work.join("target/debug");
        symlink(work.join("report"), profile.join("deps/link")).unwrap();
        assert_eq!(
            sweep(root.path(), expired(), true)
                .unwrap()
                .removed_profiles,
            0
        );
        fs::remove_file(profile.join("deps/link")).unwrap();
        let other = work.with_file_name("scratch");
        fs::rename(&work, &other).unwrap();
        symlink(&other, &work).unwrap();
        let result = sweep(root.path(), expired(), true).unwrap();
        assert_eq!(result.checkouts, 0);
        assert!(other.join("target/debug/deps/artifact").exists());
    }

    #[test]
    fn prunes_examples_fuzz_triple_and_aux_target_dirs() {
        let (root, work) = fixture();
        // examples/ under target/debug
        fs::create_dir_all(work.join("target/debug/examples")).unwrap();
        fs::write(work.join("target/debug/examples/demo"), "example bin").unwrap();
        // target/fuzz/build/... (coordinator fuzz.sh layout)
        let fuzz_release = work.join("target/fuzz/build/x86_64-unknown-linux-gnu/release");
        fs::create_dir_all(&fuzz_release).unwrap();
        fs::write(fuzz_release.join(".cargo-lock"), "").unwrap();
        fs::write(fuzz_release.join("fuzz_target"), "fuzzer binary").unwrap();
        // target/mutants and target/llvm-cov-target
        fs::create_dir_all(work.join("target/mutants")).unwrap();
        fs::write(work.join("target/mutants/run.rlib"), "mutant").unwrap();
        fs::create_dir_all(work.join("target/llvm-cov-target")).unwrap();
        fs::write(work.join("target/llvm-cov-target/cov.profraw"), "profraw").unwrap();
        // cross/triple target profile
        let triple = work.join("target/wasm32-unknown-unknown/release");
        fs::create_dir_all(triple.join(".fingerprint")).unwrap();
        fs::create_dir_all(triple.join("deps")).unwrap();
        fs::write(triple.join(".cargo-lock"), "").unwrap();
        fs::write(triple.join("deps/app.wasm"), "wasm artifact").unwrap();

        // Active fuzz Cargo lock protects target/fuzz while letting other profiles prune.
        let fuzz_lock = File::open(fuzz_release.join(".cargo-lock")).unwrap();
        fuzz_lock.lock().unwrap();
        let partial = sweep(root.path(), expired(), true).unwrap();
        assert_eq!(partial.errors, 0);
        assert!(work.join("target/fuzz").exists());
        assert!(!work.join("target/debug/examples").exists());
        assert!(!work.join("target/mutants").exists());
        assert!(!work.join("target/llvm-cov-target").exists());
        assert!(!triple.join("deps/app.wasm").exists());
        fuzz_lock.unlock().unwrap();
        drop(fuzz_lock);

        let second = sweep(root.path(), expired(), true).unwrap();
        assert_eq!(second.errors, 0);
        assert_eq!(second.removed_profiles, 1);
        assert!(!work.join("target/fuzz").exists());
    }

    #[test]
    fn retires_idle_checkouts_and_cleans_empty_run_dirs() {
        let (root, work) = fixture();
        // A killed verifier cannot drop its per-pass archive directory.
        let orphan = work.join(".order-up-artifact-aborted/archive.tar.zst");
        fs::create_dir(orphan.parent().unwrap()).unwrap();
        fs::write(&orphan, b"partial archive").unwrap();
        // Include an in-tree symlink to verify retirement unlinks it without following.
        let outside = tempfile::NamedTempFile::new().unwrap();
        symlink(outside.path(), work.join("in-tree-link")).unwrap();

        // Dry run reports eligibility without deleting.
        let dry = sweep_with_retirement(root.path(), expired(), Some(expired()), false).unwrap();
        assert_eq!(dry.errors, 0);
        assert_eq!(dry.eligible_retirements, 1);
        assert_eq!(dry.removed_retirements, 0);
        assert!(dry.estimated_retire_bytes > 0);
        assert!(work.exists());
        assert!(orphan.exists());

        // Active Cargo lock protects the checkout from retirement.
        let cargo = File::open(work.join("target/debug/.cargo-lock")).unwrap();
        cargo.lock().unwrap();
        let locked = sweep_with_retirement(root.path(), expired(), Some(expired()), true).unwrap();
        assert_eq!(locked.removed_retirements, 0);
        assert!(work.exists());
        cargo.unlock().unwrap();
        drop(cargo);

        // Once unlocked, checkout and its now-empty UUID parent are removed,
        // even if an earlier cache prune bumped a subdirectory's mtime.
        // The symlink target outside the tree stays untouched.
        let applied = sweep_with_retirement(root.path(), expired(), Some(expired()), true).unwrap();
        assert_eq!(applied.errors, 0);
        assert_eq!(applied.removed_retirements, 1);
        assert!(applied.estimated_retired_bytes > 0);
        assert!(!orphan.exists());
        assert!(!work.exists());
        assert!(!work.parent().unwrap().exists());
        assert!(outside.path().exists());
    }

    #[test]
    fn retirement_ignores_directory_mtime_bumped_by_prior_cache_prune() {
        let (root, work) = fixture();
        // Backdate every file in the checkout so it is older than `now - 60s`.
        let old = SystemTime::now() - Duration::from_secs(7200);
        fn backdate(dir: &Path, ts: SystemTime) {
            for entry in fs::read_dir(dir).unwrap() {
                let entry = entry.unwrap();
                let path = entry.path();
                if entry.file_type().unwrap().is_dir() {
                    backdate(&path, ts);
                } else if entry.file_type().unwrap().is_file() {
                    File::open(&path).unwrap().set_modified(ts).unwrap();
                }
            }
            let _ = File::open(dir).and_then(|f| f.set_modified(ts));
        }
        backdate(&work, old);

        // Removing target/debug/deps bumps target/debug's directory mtime to now.
        let cutoff = SystemTime::now() - Duration::from_secs(60);
        let pruned = sweep(root.path(), cutoff, true).unwrap();
        assert_eq!(pruned.removed_profiles, 1);
        assert!(
            work.join("target/debug")
                .symlink_metadata()
                .unwrap()
                .modified()
                .unwrap()
                >= cutoff
        );

        // Retirement still sees every file is older than cutoff and retires cleanly.
        let retired = sweep_with_retirement(root.path(), cutoff, Some(cutoff), true).unwrap();
        assert_eq!(retired.errors, 0);
        assert_eq!(retired.removed_retirements, 1);
        assert!(!work.exists());
    }

    #[test]
    fn storage_inventory_categorizes_deduplicates_and_stays_read_only() {
        let (root, work) = fixture();
        // Remaining content (e.g. verifier home .cache/sccache)
        fs::create_dir_all(root.path().join(".cache/sccache")).unwrap();
        fs::write(root.path().join(".cache/sccache/obj"), "cached object").unwrap();
        // Hardlink a binary between retained target/debug/binary and prunable deps/
        let linked_dep = work.join("target/debug/deps/linked-bin");
        fs::hard_link(work.join("target/debug/binary"), &linked_dep).unwrap();
        // Symlink to outside file must never be followed or counted.
        let outside = tempfile::NamedTempFile::new().unwrap();
        fs::write(outside.path(), vec![b'x'; 65536]).unwrap();
        symlink(outside.path(), work.join("external-link")).unwrap();

        let report =
            inventory_storage(root.path(), 24, expired(), DEFAULT_MAX_INVENTORY_ENTRIES).unwrap();
        assert_eq!(report.errors, 0);
        assert!(!report.busy);
        assert!(!report.partial);
        assert!(!report.truncated);
        assert_eq!(report.run_dirs, 1);
        assert_eq!(report.checkouts, 1);
        assert_eq!(report.unrecognized_entries, 1); // .cache
        assert!(report.checkout_files_bytes > 0);
        assert!(report.git_objects_bytes > 0);
        assert!(report.retained_cargo_bytes > 0);
        assert!(report.prunable_cargo_bytes > 0);
        assert!(report.remaining_bytes > 0);
        assert_eq!(
            report.total_bytes,
            report.checkout_files_bytes
                + report.git_objects_bytes
                + report.retained_cargo_bytes
                + report.prunable_cargo_bytes
                + report.remaining_bytes
        );
        // Only the unique artifact in deps/ should be in prunable_cargo_bytes;
        // the hardlinked binary is credited to retained_cargo_bytes once.
        let unique_dep_bytes = work
            .join("target/debug/deps/artifact")
            .metadata()
            .unwrap()
            .blocks()
            * 512;
        assert_eq!(report.prunable_cargo_bytes, unique_dep_bytes);
        // Outside 64 KiB file must not have been counted via symlink.
        assert!(report.checkout_files_bytes < 65536);
        // Serialized JSON must never leak private paths or UUIDs.
        let serialized = serde_json::to_string(&report).unwrap();
        assert!(!serialized.contains(&Uuid::nil().to_string()));
        assert!(!serialized.contains("1-2-verification-3"));
        // Read-only: all files remain untouched.
        assert!(work.join("target/debug/deps/artifact").exists());

        // Busy workspace lock reports busy + partial cleanly.
        let guard = protect_session_at(root.path(), root.path())
            .unwrap()
            .unwrap();
        let busy =
            inventory_storage(root.path(), 24, expired(), DEFAULT_MAX_INVENTORY_ENTRIES).unwrap();
        assert!(busy.busy);
        assert!(busy.partial);
        drop(guard);

        // Entry cap marks partial + truncated cleanly.
        let capped = inventory_storage(root.path(), 24, expired(), 3).unwrap();
        assert!(capped.partial);
        assert!(capped.truncated);
    }

    #[test]
    fn prunes_and_inventories_untagged_cargo_target_with_rustc_info() {
        let (root, work) = fixture();
        // Simulate a script pre-creating target/fuzz/logs before Cargo runs:
        // target/CACHEDIR.TAG is missing, while Cargo wrote target/.rustc_info.json
        // and target/fuzz/check/CACHEDIR.TAG.
        fs::remove_file(work.join("target/CACHEDIR.TAG")).unwrap();
        fs::write(work.join("target/.rustc_info.json"), "{}").unwrap();
        let fuzz_check = work.join("target/fuzz/check");
        fs::create_dir_all(&fuzz_check).unwrap();
        fs::write(fuzz_check.join("CACHEDIR.TAG"), CARGO_TAG).unwrap();
        fs::write(fuzz_check.join("artifact.rlib"), vec![b'f'; 8192]).unwrap();
        fs::write(work.join("target/debug/deps/artifact"), vec![b'a'; 16384]).unwrap();

        let inv =
            inventory_storage(root.path(), 24, expired(), DEFAULT_MAX_INVENTORY_ENTRIES).unwrap();
        assert_eq!(inv.errors, 0);
        assert!(inv.prunable_cargo_bytes >= 24576);
        assert!(inv.checkout_files_bytes < 8192);

        let pruned = sweep(root.path(), expired(), true).unwrap();
        assert_eq!(pruned.errors, 0);
        assert_eq!(pruned.removed_profiles, 2);
        assert!(!work.join("target/debug/deps").exists());
        assert!(!work.join("target/fuzz").exists());
    }

    #[test]
    fn prunes_untagged_aux_only_target_and_rejects_unmarked_or_foreign_targets() {
        let (root, work) = fixture();
        fs::remove_dir_all(work.join("target")).unwrap();

        // Auxiliary-only Cargo target (e.g. standalone fuzz-check without target/debug).
        let fuzz_check = work.join("target/fuzz/check");
        fs::create_dir_all(&fuzz_check).unwrap();
        fs::write(fuzz_check.join("CACHEDIR.TAG"), CARGO_TAG).unwrap();
        fs::write(fuzz_check.join("artifact.rlib"), vec![b'z'; 8192]).unwrap();
        let aux_pruned = sweep(root.path(), expired(), true).unwrap();
        assert_eq!(aux_pruned.errors, 0);
        assert_eq!(aux_pruned.removed_profiles, 1);
        assert!(!work.join("target/fuzz").exists());

        // Plain untagged target/ without Cargo markers must remain untouched.
        fs::create_dir_all(work.join("target/debug/deps")).unwrap();
        fs::create_dir_all(work.join("target/debug/.fingerprint")).unwrap();
        fs::write(work.join("target/debug/.cargo-lock"), "").unwrap();
        fs::write(work.join("target/debug/deps/keep"), "non-cargo").unwrap();
        let unmarked = sweep(root.path(), expired(), true).unwrap();
        assert_eq!(unmarked.removed_profiles, 0);
        assert!(work.join("target/debug/deps/keep").exists());

        // Foreign CACHEDIR.TAG must still be rejected even when .rustc_info.json exists.
        fs::write(work.join("target/.rustc_info.json"), "{}").unwrap();
        fs::write(work.join("target/CACHEDIR.TAG"), "unknown").unwrap();
        let foreign = sweep(root.path(), expired(), true).unwrap();
        assert_eq!(foreign.removed_profiles, 0);
        assert!(work.join("target/debug/deps/keep").exists());
    }
}
