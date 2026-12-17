//! Maintenance for verifier-owned clones. The verifier holds a shared
//! flock on the workspace root for the lifetime of checks and browser reviews.

use std::fs::{self, File, TryLockError};
use std::io::Read;
use std::os::unix::fs::{MetadataExt, OpenOptionsExt};
use std::path::Path;
use std::process::{Command, Stdio};
use std::time::{Duration, SystemTime};

use anyhow::{ensure, Result};
use regex::Regex;
use serde::Serialize;
use uuid::Uuid;

use order_up_verifier::check::DEFAULT_WORKSPACE;

const CARGO_TAG: &[u8] = b"Signature: 8a477f597d28d172789f06886806bc55\n# This file is a cache directory tag created by cargo.";
const CACHES: [&str; 4] = ["deps", "build", "incremental", ".fingerprint"];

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
    errors: usize,
}

pub(super) fn run(mut args: impl Iterator<Item = String>) -> Result<()> {
    let hours: u64 = args.next().unwrap_or_default().parse()?;
    ensure!((1..=8760).contains(&hours), "expected 1 to 8760 hours");
    let flag = args.next();
    ensure!(
        flag.as_deref().is_none_or(|s| s == "--apply") && args.next().is_none(),
        "expected HOURS [--apply]"
    );
    let cutoff = SystemTime::now() - Duration::from_secs(hours * 3600);
    let report = sweep(Path::new(DEFAULT_WORKSPACE), cutoff, flag.is_some())?;
    println!("{}", serde_json::to_string(&report)?);
    ensure!(
        report.errors == 0,
        "one or more cache inspections or removals failed"
    );
    Ok(())
}

fn directory(path: &Path) -> bool {
    path.symlink_metadata().is_ok_and(|m| m.is_dir())
}

fn open_workspace(root: &Path) -> std::io::Result<File> {
    File::options()
        .read(true)
        .custom_flags(libc::O_DIRECTORY | libc::O_NOFOLLOW)
        .open(root)
}

// Only the managed root is eligible for collection. Custom workspaces may
// not exist yet, but an alias of the managed root still needs protection.
pub(super) fn protect_session(workspace: &Path) -> Result<Option<File>> {
    protect_session_at(workspace, Path::new(DEFAULT_WORKSPACE))
}

fn protect_session_at(workspace: &Path, managed: &Path) -> Result<Option<File>> {
    if workspace != managed && workspace.canonicalize().as_deref().ok() != Some(managed) {
        return Ok(None);
    }
    let lock = open_workspace(managed)?;
    lock.lock_shared()?;
    Ok(Some(lock))
}

fn sweep(root: &Path, cutoff: SystemTime, apply: bool) -> Result<Report> {
    let mut report = Report {
        apply,
        ..Report::default()
    };
    let lock = open_workspace(root)?;
    let checkout = Regex::new(
        r"^[1-3](-[1-9][0-9]{0,9})?(-(verification|quick|scheduled|extended|pre-release|post-staging-deploy|regression-proof|bootstrap-verify)(-[a-zA-Z0-9_-]+)?)?$",
    )?;
    for run in fs::read_dir(root)? {
        let run = run?;
        let name = run.file_name();
        let name = name.to_string_lossy();
        if !run.file_type()?.is_dir()
            || !Uuid::parse_str(&name).is_ok_and(|id| id.to_string() == name)
        {
            continue;
        }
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
            if inspect(&entry.path(), cutoff, &mut report).is_err() {
                report.errors += 1;
            }
            lock.unlock()?;
        }
    }
    Ok(report)
}

fn inspect(work: &Path, cutoff: SystemTime, report: &mut Report) -> Result<()> {
    let target = work.join("target");
    if !directory(&work.join(".git")) || !directory(&target) {
        return Ok(());
    }
    let tag = target.join("CACHEDIR.TAG");
    if !tag.symlink_metadata().is_ok_and(|m| m.is_file()) {
        return Ok(());
    }
    let mut prefix = Vec::new();
    File::open(tag)?
        .take(CARGO_TAG.len() as u64)
        .read_to_end(&mut prefix)?;
    if prefix != CARGO_TAG {
        return Ok(());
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
            return Ok(());
        }
    }
    for profile in ["debug", "release"] {
        let dir = target.join(profile);
        if !directory(&dir) || !directory(&dir.join(".fingerprint")) {
            continue;
        }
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
    Ok(())
}

// Cargo versions using separate build and artifact locks can leave the
// original lock idle. Hold all existing locks through measurement and removal.
fn profile_locks(dir: &Path) -> Result<Option<Vec<File>>> {
    let mut guards = Vec::new();
    for name in [".cargo-lock", ".cargo-build-lock", ".cargo-artifact-lock"] {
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
            Ok(()) => guards.push(file),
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
    if depth > 64 || !meta.is_dir() || meta.dev() != device {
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
}
