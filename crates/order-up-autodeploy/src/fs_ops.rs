//! Safe filesystem operations for order up user-space auto-deployment.
//!
//! All state mutations use atomic write-and-rename, validate canonical `/nix/store`
//! package paths (rejecting symlinks outside `/nix/store` and paths containing
//! embedded control characters), and preserve `node_modules` and `.git` inside
//! the Paseo plugin directory.

use std::collections::{BTreeMap, HashSet};
use std::ffi::{CStr, CString, OsStr, OsString};
use std::fs::{self, OpenOptions};
use std::io::{Read, Write};
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd};
use std::os::unix::ffi::{OsStrExt, OsStringExt};
use std::os::unix::fs::{OpenOptionsExt, PermissionsExt, symlink};
use std::path::{Path, PathBuf};

use anyhow::{Context, Result, bail};
use serde::{Deserialize, Serialize};

pub const KEEP_GC_ROOTS: usize = 3;
pub const PLUGIN_PRESERVE_TOP: &[&str] = &["node_modules", ".git"];
pub const PLUGIN_MANIFEST_FILE: &str = ".order-up-autodeploy-manifest.json";

/// Pure string validator for canonical `/nix/store/<32-nixbase32>-<name>` paths without
/// control characters.
pub(crate) fn is_valid_store_path_str(raw: &str) -> bool {
    if raw.bytes().any(|b| b < 0x20 || b == 0x7f) {
        return false;
    }
    let Some(rest) = raw.strip_prefix("/nix/store/") else {
        return false;
    };
    let Some(entry) = rest.split('/').next() else {
        return false;
    };
    if entry.len() < 34 {
        return false;
    }
    let (hash, tail) = entry.split_at(32);
    if !tail.starts_with('-') || tail.len() < 2 {
        return false;
    }
    hash.bytes()
        .all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'd' | b'f'..=b'n' | b'p'..=b's' | b'v'..=b'z'))
}

/// Validate a canonical `/nix/store/<32-nixbase32>-<name>` path without control characters.
pub fn validate_store_path(path: &Path) -> Option<PathBuf> {
    let resolved = fs::canonicalize(path).ok()?;
    let raw = resolved.to_str()?;
    is_valid_store_path_str(raw).then_some(resolved)
}

/// Check that `candidate` resolves to a regular executable file inside `root` (and when
/// `require_store` is true, that the resolved binary is also a valid `/nix/store` path).
fn validate_binary_in_root(
    resolved_root: &Path,
    bin_names: &[&str],
    require_store: bool,
) -> Option<PathBuf> {
    if !resolved_root.is_dir() {
        return None;
    }
    for bin_name in bin_names {
        let candidate = resolved_root.join("bin").join(bin_name);
        let Ok(resolved_bin) = fs::canonicalize(&candidate) else {
            continue;
        };
        if require_store && validate_store_path(&resolved_bin).is_none() {
            continue;
        }
        let Ok(meta) = fs::metadata(&resolved_bin) else {
            continue;
        };
        if meta.is_file() && (meta.permissions().mode() & 0o111) != 0 {
            return Some(resolved_root.to_path_buf());
        }
    }
    None
}

/// Validate that `package_root` resolves to a `/nix/store` directory containing at least one
/// executable binary from `bin_names` under `bin/`.
pub fn validate_binary_package(package_root: &Path, bin_names: &[&str]) -> Option<PathBuf> {
    let resolved_root = validate_store_path(package_root)?;
    validate_binary_in_root(&resolved_root, bin_names, true)
}

/// Write JSON atomically with mode 0600 (creating parent directories as needed).
pub fn atomic_write_json<T: Serialize>(path: &Path, value: &T) -> Result<()> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)
            .with_context(|| format!("create directory {}", parent.display()))?;
    }
    let bytes = serde_json::to_vec_pretty(value).context("serialize json")?;
    let parent = path
        .parent()
        .context("target path has no parent directory")?;
    let mut tmp = tempfile::Builder::new()
        .prefix(".tmp-")
        .tempfile_in(parent)
        .with_context(|| format!("create tempfile in {}", parent.display()))?;
    tmp.write_all(&bytes)?;
    tmp.write_all(b"\n")?;
    tmp.as_file().sync_all()?;
    let mut perms = tmp.as_file().metadata()?.permissions();
    perms.set_mode(0o600);
    tmp.as_file().set_permissions(perms)?;
    tmp.persist(path)
        .map_err(|e| e.error)
        .with_context(|| format!("persist {}", path.display()))?;
    Ok(())
}

/// Atomically create or replace symlink `link_path -> target`.
pub fn atomic_symlink(target: &Path, link_path: &Path) -> Result<()> {
    let parent = link_path
        .parent()
        .context("symlink path has no parent directory")?;
    fs::create_dir_all(parent)?;
    let tmp_name = format!(
        ".tmp-link-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0)
    );
    let tmp_path = parent.join(tmp_name);
    let _ = fs::remove_file(&tmp_path);
    symlink(target, &tmp_path)
        .with_context(|| format!("symlink {} -> {}", tmp_path.display(), target.display()))?;
    if let Err(err) = fs::rename(&tmp_path, link_path) {
        let _ = fs::remove_file(&tmp_path);
        return Err(err).with_context(|| format!("replace symlink {}", link_path.display()));
    }
    Ok(())
}

/// Remove a file, symlink, or directory tree cleanly (ignoring NotFound).
pub fn remove_tree(path: &Path) -> Result<()> {
    match fs::symlink_metadata(path) {
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(err) => Err(err).with_context(|| format!("stat {}", path.display())),
        Ok(meta) => {
            if meta.file_type().is_dir() {
                fs::remove_dir_all(path).with_context(|| format!("remove dir {}", path.display()))
            } else {
                fs::remove_file(path).with_context(|| format!("remove file {}", path.display()))
            }
        }
    }
}

/// Prefix for private transaction directories created inside `target_plugin`
/// during [`sync_plugin_dir`]. Ignored by tree enumeration and backups, and
/// recovered automatically on the next sync or backup if a previous process
/// crashed mid-swap.
const SYNC_TX_PREFIX: &str = ".order-up-plugin-tx-";
const SYNC_CLEANUP_PREFIX: &str = ".order-up-plugin-cleanup-";
const SYNC_TX_MANIFEST: &str = "tx.json";
const SYNC_TX_VERSION: u32 = 1;

type DirIdentity = (libc::dev_t, libc::ino_t);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum EntryDir {
    Live,
    Old,
    Stage,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
enum SyncTxPhase {
    Staging,
    Swapping,
    Committed,
    RolledBack,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct SyncTxJournal {
    version: u32,
    phase: SyncTxPhase,
    old_entries: Vec<String>,
    new_entries: Vec<String>,
    #[serde(default)]
    widened_old_modes: BTreeMap<String, u32>,
}

fn is_sync_tx_entry(name: &OsStr) -> bool {
    name.to_str().is_some_and(|s| s.starts_with(SYNC_TX_PREFIX))
}

fn is_preserved_tx_namespace(name: &OsStr) -> bool {
    name.to_str()
        .is_some_and(|s| s.starts_with(SYNC_TX_PREFIX) || s.starts_with(SYNC_CLEANUP_PREFIX))
}

fn validate_tx_entry_name(name: &str) -> Result<()> {
    if name.is_empty()
        || name == "."
        || name == ".."
        || name.contains('/')
        || name.contains('\0')
        || name.starts_with(SYNC_TX_PREFIX)
        || name.starts_with(SYNC_CLEANUP_PREFIX)
        || name == PLUGIN_MANIFEST_FILE
        || PLUGIN_PRESERVE_TOP.contains(&name)
    {
        bail!("invalid plugin transaction entry name: {name:?}");
    }
    Ok(())
}

fn os_name_to_tx_string(name: &OsStr) -> Result<String> {
    let s = name
        .to_str()
        .ok_or_else(|| anyhow::anyhow!("non-UTF-8 plugin entry name: {name:?}"))?;
    validate_tx_entry_name(s)?;
    Ok(s.to_owned())
}

fn cstr_name(name: &OsStr) -> std::io::Result<CString> {
    CString::new(name.as_bytes()).map_err(|_| {
        std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "directory entry contains embedded NUL",
        )
    })
}

fn open_dir_nofollow(path: &Path) -> Result<OwnedFd> {
    let file = OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_DIRECTORY | libc::O_NOFOLLOW | libc::O_CLOEXEC)
        .open(path)
        .with_context(|| {
            format!(
                "open directory without following symlinks: {}",
                path.display()
            )
        })?;
    Ok(OwnedFd::from(file))
}

fn openat_dir_nofollow(dirfd: RawFd, name: &OsStr) -> std::io::Result<OwnedFd> {
    let cname = cstr_name(name)?;
    // SAFETY: `dirfd` is an open directory fd and `cname` is a valid NUL-terminated string.
    let fd = unsafe {
        libc::openat(
            dirfd,
            cname.as_ptr(),
            libc::O_RDONLY | libc::O_DIRECTORY | libc::O_NOFOLLOW | libc::O_CLOEXEC,
        )
    };
    if fd < 0 {
        return Err(std::io::Error::last_os_error());
    }
    // SAFETY: `fd` is a freshly opened valid descriptor owned by us.
    Ok(unsafe { OwnedFd::from_raw_fd(fd) })
}

fn openat_file_nofollow(dirfd: RawFd, name: &OsStr) -> std::io::Result<fs::File> {
    let cname = cstr_name(name)?;
    // SAFETY: `dirfd` is an open directory fd and `cname` is a valid NUL-terminated string.
    // `O_NONBLOCK` ensures opening a FIFO never blocks before the regular-file check runs.
    let fd = unsafe {
        libc::openat(
            dirfd,
            cname.as_ptr(),
            libc::O_RDONLY | libc::O_NOFOLLOW | libc::O_NONBLOCK | libc::O_CLOEXEC,
        )
    };
    if fd < 0 {
        return Err(std::io::Error::last_os_error());
    }
    // SAFETY: `fd` is a freshly opened valid descriptor owned by us.
    Ok(unsafe { fs::File::from_raw_fd(fd) })
}

fn dir_mode_fd(dirfd: RawFd) -> std::io::Result<libc::mode_t> {
    // SAFETY: `libc::stat` is plain-old-data and filled by `fstat`.
    let mut st: libc::stat = unsafe { std::mem::zeroed() };
    // SAFETY: `dirfd` is an open directory descriptor.
    if unsafe { libc::fstat(dirfd, &mut st) } != 0 {
        return Err(std::io::Error::last_os_error());
    }
    Ok(st.st_mode & 0o7777)
}

fn fchmod_fd(fd: RawFd, mode: libc::mode_t) -> std::io::Result<()> {
    // SAFETY: `fd` is an open verified descriptor.
    if unsafe { libc::fchmod(fd, mode) } != 0 {
        return Err(std::io::Error::last_os_error());
    }
    Ok(())
}

fn ensure_dir_owner_writable_fd(dirfd: RawFd) -> std::io::Result<Option<libc::mode_t>> {
    let mode = dir_mode_fd(dirfd)?;
    if (mode & 0o700) != 0o700 {
        fchmod_fd(dirfd, mode | 0o700)?;
        return Ok(Some(mode));
    }
    Ok(None)
}

fn restore_widened_dir_mode<C>(
    target_fd: RawFd,
    name: &str,
    orig_mode: u32,
    chmod_fn: &mut C,
) -> std::result::Result<(), String>
where
    C: FnMut(RawFd, libc::mode_t) -> std::io::Result<()>,
{
    let restored_fd = openat_dir_nofollow(target_fd, OsStr::new(name))
        .map_err(|err| format!("reopen {name} to restore mode {orig_mode:#o}: {err}"))?;
    let current_mode = dir_mode_fd(restored_fd.as_raw_fd())
        .map_err(|err| format!("stat {name} to verify mode {orig_mode:#o}: {err}"))?;
    if current_mode == orig_mode {
        return Ok(());
    }
    chmod_fn(restored_fd.as_raw_fd(), orig_mode)
        .map_err(|err| format!("restore mode {orig_mode:#o} on {name}: {err}"))
}

fn atomic_write_json_at<T: Serialize>(
    dirfd: RawFd,
    filename: &OsStr,
    value: &T,
    display_path: &Path,
) -> Result<()> {
    let bytes = serde_json::to_vec_pretty(value).context("serialize json")?;
    let tmp_name = OsString::from(format!(".tmp-tx-{}.json", std::process::id()));
    let tmp_c = cstr_name(&tmp_name)?;
    // Remove any stale temp file from a prior crash before creating exclusively.
    let _ = unlinkat_entry(dirfd, &tmp_name, 0);
    // SAFETY: `dirfd` is an open directory fd and `tmp_c` is NUL-terminated.
    let fd = unsafe {
        libc::openat(
            dirfd,
            tmp_c.as_ptr(),
            libc::O_WRONLY | libc::O_CREAT | libc::O_EXCL | libc::O_NOFOLLOW | libc::O_CLOEXEC,
            0o600,
        )
    };
    if fd < 0 {
        return Err(std::io::Error::last_os_error())
            .with_context(|| format!("create temp manifest next to {}", display_path.display()));
    }
    // SAFETY: `fd` is a freshly created valid descriptor owned by us.
    let mut file = unsafe { fs::File::from_raw_fd(fd) };
    let write_res = (|| -> std::io::Result<()> {
        file.write_all(&bytes)?;
        file.write_all(b"\n")?;
        file.sync_all()?;
        Ok(())
    })();
    if let Err(err) = write_res {
        drop(file);
        let _ = unlinkat_entry(dirfd, &tmp_name, 0);
        return Err(err).with_context(|| format!("write {}", display_path.display()));
    }
    drop(file);
    if let Err(err) = renameat_entry(dirfd, &tmp_name, dirfd, filename) {
        let _ = unlinkat_entry(dirfd, &tmp_name, 0);
        return Err(err).with_context(|| format!("persist {}", display_path.display()));
    }
    Ok(())
}

fn fstatat_nofollow(dirfd: RawFd, name: &OsStr) -> std::io::Result<libc::stat> {
    let cname = cstr_name(name)?;
    // SAFETY: `libc::stat` is plain-old-data and immediately filled by `fstatat`.
    let mut st: libc::stat = unsafe { std::mem::zeroed() };
    // SAFETY: `dirfd` is an open directory fd and `cname`/`st` are valid pointers.
    let rc = unsafe { libc::fstatat(dirfd, cname.as_ptr(), &mut st, libc::AT_SYMLINK_NOFOLLOW) };
    if rc != 0 {
        return Err(std::io::Error::last_os_error());
    }
    Ok(st)
}

fn fstatat_exists(dirfd: RawFd, name: &OsStr) -> std::io::Result<bool> {
    match fstatat_nofollow(dirfd, name) {
        Ok(_) => Ok(true),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(false),
        Err(err) => Err(err),
    }
}

fn dir_identity(fd: RawFd) -> std::io::Result<DirIdentity> {
    // SAFETY: `libc::stat` is plain-old-data and immediately filled by `fstat`.
    let mut st: libc::stat = unsafe { std::mem::zeroed() };
    // SAFETY: `fd` is an open descriptor and `st` is a valid mutable pointer.
    let rc = unsafe { libc::fstat(fd, &mut st) };
    if rc != 0 {
        return Err(std::io::Error::last_os_error());
    }
    Ok((st.st_dev, st.st_ino))
}

fn renameat_entry(
    old_dirfd: RawFd,
    old_name: &OsStr,
    new_dirfd: RawFd,
    new_name: &OsStr,
) -> std::io::Result<()> {
    let old_c = cstr_name(old_name)?;
    let new_c = cstr_name(new_name)?;
    // SAFETY: both dirfds are open directory descriptors and both names are NUL-terminated.
    let rc = unsafe { libc::renameat(old_dirfd, old_c.as_ptr(), new_dirfd, new_c.as_ptr()) };
    if rc != 0 {
        return Err(std::io::Error::last_os_error());
    }
    Ok(())
}

fn unlinkat_entry(dirfd: RawFd, name: &OsStr, flags: libc::c_int) -> std::io::Result<()> {
    let cname = cstr_name(name)?;
    // SAFETY: `dirfd` is an open directory fd and `cname` is NUL-terminated.
    let rc = unsafe { libc::unlinkat(dirfd, cname.as_ptr(), flags) };
    if rc != 0 {
        return Err(std::io::Error::last_os_error());
    }
    Ok(())
}

struct DirStreamGuard(*mut libc::DIR);

impl Drop for DirStreamGuard {
    fn drop(&mut self) {
        if !self.0.is_null() {
            // SAFETY: `self.0` was returned by `fdopendir` and is closed exactly once.
            unsafe {
                libc::closedir(self.0);
            }
        }
    }
}

fn read_dir_names_fd(dirfd: RawFd) -> std::io::Result<Vec<OsString>> {
    // Open an independent descriptor for "." anchored to `dirfd` so `fdopendir`
    // always scans from offset 0 without affecting `dirfd`.
    let dot = CString::new(".").expect("static dot");
    // SAFETY: `dirfd` is an open directory fd and `dot` is a valid C string.
    let scan_fd = unsafe {
        libc::openat(
            dirfd,
            dot.as_ptr(),
            libc::O_RDONLY | libc::O_DIRECTORY | libc::O_CLOEXEC,
        )
    };
    if scan_fd < 0 {
        return Err(std::io::Error::last_os_error());
    }
    // SAFETY: `scan_fd` is an owned open directory descriptor; on success `fdopendir` takes ownership.
    let dir_ptr = unsafe { libc::fdopendir(scan_fd) };
    if dir_ptr.is_null() {
        let err = std::io::Error::last_os_error();
        // SAFETY: `fdopendir` failed so we still own `scan_fd`.
        unsafe {
            libc::close(scan_fd);
        }
        return Err(err);
    }
    let guard = DirStreamGuard(dir_ptr);
    let mut names = Vec::new();
    loop {
        // SAFETY: reset errno before `readdir` to distinguish EOF from error.
        unsafe {
            *libc::__errno_location() = 0;
        }
        // SAFETY: `guard.0` is an active DIR stream.
        let ent = unsafe { libc::readdir(guard.0) };
        if ent.is_null() {
            // SAFETY: read thread-local errno set by `readdir` if an error occurred.
            let errno = unsafe { *libc::__errno_location() };
            if errno != 0 {
                return Err(std::io::Error::from_raw_os_error(errno));
            }
            break;
        }
        // SAFETY: `d_name` is a NUL-terminated byte array within the `dirent` struct.
        let bytes = unsafe { CStr::from_ptr((*ent).d_name.as_ptr()) }.to_bytes();
        if bytes == b"." || bytes == b".." {
            continue;
        }
        names.push(OsString::from_vec(bytes.to_vec()));
    }
    names.sort();
    Ok(names)
}

fn remove_dir_contents_except_fd(dirfd: RawFd, keep_name: Option<&OsStr>) -> Result<()> {
    ensure_dir_owner_writable_fd(dirfd).context("make verified directory owner-writable")?;
    for name in read_dir_names_fd(dirfd).context("list directory contents for fd cleanup")? {
        if keep_name.is_some_and(|keep| keep == name.as_os_str()) {
            continue;
        }
        let st = match fstatat_nofollow(dirfd, &name) {
            Ok(s) => s,
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => continue,
            Err(err) => {
                return Err(err).with_context(|| format!("stat child {name:?} during fd cleanup"));
            }
        };
        if (st.st_mode & libc::S_IFMT) == libc::S_IFDIR {
            let child_fd = match openat_dir_nofollow(dirfd, &name) {
                Ok(fd) => fd,
                Err(err) if err.kind() == std::io::ErrorKind::NotFound => continue,
                Err(err) => {
                    return Err(err)
                        .with_context(|| format!("open child dir {name:?} during fd cleanup"));
                }
            };
            remove_dir_contents_except_fd(child_fd.as_raw_fd(), None)?;
            drop(child_fd);
            match unlinkat_entry(dirfd, &name, libc::AT_REMOVEDIR) {
                Ok(()) => {}
                Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
                Err(err) => {
                    return Err(err)
                        .with_context(|| format!("rmdir child {name:?} during fd cleanup"));
                }
            }
        } else {
            match unlinkat_entry(dirfd, &name, 0) {
                Ok(()) => {}
                Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
                Err(err) => {
                    return Err(err)
                        .with_context(|| format!("unlink child {name:?} during fd cleanup"));
                }
            }
        }
    }
    Ok(())
}

/// Remove a verified transaction directory using descriptor-anchored `*at`
/// operations after verifying `(st_dev, st_ino)`. Deletes all children before
/// unlinking `tx.json` so an interrupted cleanup keeps its manifest and remains
/// restartable on the next pass without deleting unrecognized directories.
fn retire_and_remove_verified_tx(
    target_fd: RawFd,
    tx_name: &OsStr,
    expected_id: DirIdentity,
    display_path: &Path,
) -> Result<()> {
    let tx_fd = openat_dir_nofollow(target_fd, tx_name).with_context(|| {
        format!(
            "open directory without following symlinks: {}",
            display_path.display()
        )
    })?;
    if dir_identity(tx_fd.as_raw_fd())? != expected_id {
        bail!(
            "plugin transaction directory identity changed before removal: {}",
            display_path.display()
        );
    }

    // Remove every child (including read-only owner-owned subtrees) BEFORE
    // unlinking `tx.json` so a crash mid-cleanup still leaves a recognizable
    // manifest for restartable recovery.
    remove_dir_contents_except_fd(tx_fd.as_raw_fd(), Some(OsStr::new(SYNC_TX_MANIFEST)))?;
    match unlinkat_entry(tx_fd.as_raw_fd(), OsStr::new(SYNC_TX_MANIFEST), 0) {
        Ok(()) => {}
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
        Err(err) => {
            return Err(err).with_context(|| {
                format!(
                    "unlink plugin transaction manifest in {}",
                    display_path.display()
                )
            });
        }
    }
    drop(tx_fd);

    let final_st = fstatat_nofollow(target_fd, tx_name).with_context(|| {
        format!(
            "verify plugin transaction dir before rmdir: {}",
            display_path.display()
        )
    })?;
    if (final_st.st_dev, final_st.st_ino) != expected_id {
        bail!(
            "plugin transaction directory identity changed before rmdir: {}",
            display_path.display()
        );
    }
    unlinkat_entry(target_fd, tx_name, libc::AT_REMOVEDIR)
        .with_context(|| format!("remove plugin transaction dir {}", display_path.display()))?;
    Ok(())
}

fn read_tx_journal_at(tx_fd: RawFd, tx_display: &Path) -> Result<Option<SyncTxJournal>> {
    let manifest_display = tx_display.join(SYNC_TX_MANIFEST);
    let mut file = match openat_file_nofollow(tx_fd, OsStr::new(SYNC_TX_MANIFEST)) {
        Ok(f) => f,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(err) => {
            return Err(err).with_context(|| {
                format!(
                    "open plugin transaction manifest without following symlinks: {}",
                    manifest_display.display()
                )
            });
        }
    };
    let meta = file.metadata()?;
    if !meta.is_file() {
        bail!(
            "plugin transaction manifest is not a regular file: {}",
            manifest_display.display()
        );
    }
    let mut raw = String::new();
    file.read_to_string(&mut raw)
        .with_context(|| format!("read {}", manifest_display.display()))?;
    let journal: SyncTxJournal = serde_json::from_str(&raw)
        .with_context(|| format!("parse {}", manifest_display.display()))?;
    if journal.version != SYNC_TX_VERSION {
        bail!(
            "unsupported plugin transaction version {} in {}",
            journal.version,
            manifest_display.display()
        );
    }
    for name in journal
        .old_entries
        .iter()
        .chain(journal.new_entries.iter())
        .chain(journal.widened_old_modes.keys())
    {
        validate_tx_entry_name(name)?;
    }
    for (name, &mode) in &journal.widened_old_modes {
        if mode > 0o7777 {
            bail!(
                "invalid mode {mode:#o} for {name:?} in {}",
                manifest_display.display()
            );
        }
    }
    Ok(Some(journal))
}

/// Copy a directory tree without following symlinks, skipping top-level entries in `skip_top`.
pub fn copy_tree_no_symlinks(src: &Path, dst: &Path, skip_top: &[&str]) -> Result<()> {
    let skip: HashSet<&str> = skip_top.iter().copied().collect();
    copy_dir_recursive(src, dst, &skip, true, false)
}

fn copy_dir_recursive(
    src: &Path,
    dst: &Path,
    skip_top: &HashSet<&str>,
    is_top: bool,
    skip_sync_tx: bool,
) -> Result<()> {
    fs::create_dir_all(dst).with_context(|| format!("create dir {}", dst.display()))?;
    for entry in fs::read_dir(src).with_context(|| format!("read dir {}", src.display()))? {
        let entry = entry?;
        let name = entry.file_name();
        if is_top
            && (name.to_str().is_some_and(|s| skip_top.contains(s))
                || (skip_sync_tx && is_preserved_tx_namespace(&name)))
        {
            continue;
        }
        let src_path = entry.path();
        let dst_path = dst.join(&name);
        let meta = fs::symlink_metadata(&src_path)?;
        if meta.file_type().is_symlink() {
            bail!(
                "refusing symlink inside managed tree: {}",
                src_path.display()
            );
        }
        if meta.file_type().is_dir() {
            copy_dir_recursive(&src_path, &dst_path, skip_top, false, false)?;
        } else if meta.file_type().is_file() {
            fs::copy(&src_path, &dst_path).with_context(|| {
                format!("copy {} -> {}", src_path.display(), dst_path.display())
            })?;
            let mut perms = fs::metadata(&dst_path)?.permissions();
            let src_mode = meta.permissions().mode();
            perms.set_mode(src_mode & 0o777);
            fs::set_permissions(&dst_path, perms)?;
        }
    }
    Ok(())
}

/// Recover any interrupted `.order-up-plugin-tx-*` transactions left inside
/// `target_plugin` after a crash or incomplete rollback.
///
/// Validates transaction identity (`tx.json`) and directory layout without
/// following symlinks, leaves unrecognized prefix-matching directories
/// untouched, refuses symlinks at transaction directory components, and
/// restores one complete generation (including removing newly introduced
/// entries from a partial install).
pub fn recover_interrupted_plugin_sync(target_plugin: &Path) -> Result<()> {
    recover_interrupted_syncs_with_hooks(
        target_plugin,
        &mut |_, from_fd, from_name, _, to_fd, to_name| {
            renameat_entry(from_fd, OsStr::new(from_name), to_fd, OsStr::new(to_name))
        },
        &mut |_, dirfd, name| fstatat_exists(dirfd, OsStr::new(name)),
        &mut fchmod_fd,
    )
}

fn recover_interrupted_syncs_with_hooks<R, S, C>(
    target_plugin: &Path,
    rename_fn: &mut R,
    stat_fn: &mut S,
    chmod_fn: &mut C,
) -> Result<()>
where
    R: FnMut(EntryDir, RawFd, &str, EntryDir, RawFd, &str) -> std::io::Result<()>,
    S: FnMut(EntryDir, RawFd, &str) -> std::io::Result<bool>,
    C: FnMut(RawFd, libc::mode_t) -> std::io::Result<()>,
{
    match fs::symlink_metadata(target_plugin) {
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(err) => {
            return Err(err).with_context(|| format!("stat {}", target_plugin.display()));
        }
        Ok(meta) if !meta.file_type().is_dir() => return Ok(()),
        Ok(_) => {}
    }

    let target_fd = open_dir_nofollow(target_plugin)?;
    let tx_names: Vec<OsString> = read_dir_names_fd(target_fd.as_raw_fd())
        .with_context(|| format!("read dir {}", target_plugin.display()))?
        .into_iter()
        .filter(|name| is_sync_tx_entry(name))
        .collect();

    for tx_name in tx_names {
        let tx_display = target_plugin.join(&tx_name);
        let st = match fstatat_nofollow(target_fd.as_raw_fd(), &tx_name) {
            Ok(s) => s,
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => continue,
            Err(err) => {
                return Err(err).with_context(|| format!("stat {}", tx_display.display()));
            }
        };
        let file_type = st.st_mode & libc::S_IFMT;
        if file_type == libc::S_IFLNK {
            bail!(
                "refusing symlink at plugin transaction path: {}",
                tx_display.display()
            );
        }
        if file_type != libc::S_IFDIR {
            continue;
        }

        let tx_fd = openat_dir_nofollow(target_fd.as_raw_fd(), &tx_name).with_context(|| {
            format!(
                "open directory without following symlinks: {}",
                tx_display.display()
            )
        })?;
        let tx_id = dir_identity(tx_fd.as_raw_fd())?;

        let Some(journal) = read_tx_journal_at(tx_fd.as_raw_fd(), &tx_display)? else {
            // Unrecognized prefix-matching directory with no transaction manifest:
            // leave untouched rather than deleting user/external data.
            continue;
        };

        match journal.phase {
            SyncTxPhase::Staging | SyncTxPhase::Committed | SyncTxPhase::RolledBack => {
                // Do not require `old/` or `stage/` for non-swapping phases so
                // interrupted cleanup remains restartable even if one child was
                // already removed before `tx.json`.
                drop(tx_fd);
                retire_and_remove_verified_tx(target_fd.as_raw_fd(), &tx_name, tx_id, &tx_display)?;
            }
            SyncTxPhase::Swapping => {
                let old_display = tx_display.join("old");
                let stage_display = tx_display.join("stage");
                let old_fd = openat_dir_nofollow(tx_fd.as_raw_fd(), OsStr::new("old"))
                    .with_context(|| {
                        format!(
                            "open directory without following symlinks: {}",
                            old_display.display()
                        )
                    })?;
                let stage_fd = openat_dir_nofollow(tx_fd.as_raw_fd(), OsStr::new("stage"))
                    .with_context(|| {
                        format!(
                            "open directory without following symlinks: {}",
                            stage_display.display()
                        )
                    })?;

                let old_set: HashSet<&str> =
                    journal.old_entries.iter().map(String::as_str).collect();
                let mut restore_errors: Vec<String> = Vec::new();
                let mut failed_undo: HashSet<&str> = HashSet::new();

                // Step A: move back any newly installed entries so a partial
                // install never leaves a mixed generation or deletes `old/<name>`.
                for name in journal.new_entries.iter().rev() {
                    let live_exists = match stat_fn(EntryDir::Live, target_fd.as_raw_fd(), name) {
                        Ok(exists) => exists,
                        Err(err) => {
                            failed_undo.insert(name.as_str());
                            restore_errors.push(format!("stat live {name}: {err}"));
                            continue;
                        }
                    };
                    if !live_exists {
                        continue;
                    }
                    let is_installed_new = if old_set.contains(name.as_str()) {
                        match stat_fn(EntryDir::Old, old_fd.as_raw_fd(), name) {
                            Ok(exists) => exists,
                            Err(err) => {
                                failed_undo.insert(name.as_str());
                                restore_errors.push(format!("stat old {name}: {err}"));
                                continue;
                            }
                        }
                    } else {
                        match stat_fn(EntryDir::Stage, stage_fd.as_raw_fd(), name) {
                            Ok(exists) => !exists,
                            Err(err) => {
                                failed_undo.insert(name.as_str());
                                restore_errors.push(format!("stat stage {name}: {err}"));
                                continue;
                            }
                        }
                    };
                    if is_installed_new
                        && let Err(err) = rename_fn(
                            EntryDir::Live,
                            target_fd.as_raw_fd(),
                            name,
                            EntryDir::Stage,
                            stage_fd.as_raw_fd(),
                            name,
                        )
                    {
                        failed_undo.insert(name.as_str());
                        restore_errors.push(format!("undo install {name}: {err}"));
                    }
                }

                let mut failed_restore: HashSet<&str> = HashSet::new();

                // Step B: restore every displaced original entry from `old/`.
                for name in journal.old_entries.iter().rev() {
                    let old_exists = match stat_fn(EntryDir::Old, old_fd.as_raw_fd(), name) {
                        Ok(exists) => exists,
                        Err(err) => {
                            failed_restore.insert(name.as_str());
                            restore_errors.push(format!("stat old {name}: {err}"));
                            continue;
                        }
                    };
                    if !old_exists {
                        continue;
                    }
                    if failed_undo.contains(name.as_str()) {
                        failed_restore.insert(name.as_str());
                        restore_errors.push(format!(
                            "restore {name} skipped because installed replacement could not be removed"
                        ));
                        continue;
                    }
                    let live_exists = match stat_fn(EntryDir::Live, target_fd.as_raw_fd(), name) {
                        Ok(exists) => exists,
                        Err(err) => {
                            failed_restore.insert(name.as_str());
                            restore_errors.push(format!("stat live {name}: {err}"));
                            continue;
                        }
                    };
                    if live_exists {
                        failed_restore.insert(name.as_str());
                        restore_errors.push(format!(
                            "restore {name} blocked because unexpected live entry still exists"
                        ));
                        continue;
                    }
                    if let Err(err) = rename_fn(
                        EntryDir::Old,
                        old_fd.as_raw_fd(),
                        name,
                        EntryDir::Live,
                        target_fd.as_raw_fd(),
                        name,
                    ) {
                        failed_restore.insert(name.as_str());
                        restore_errors.push(format!("restore {name}: {err}"));
                    }
                }

                // Step C: restore original permissions for any directory whose
                // mode was widened prior to moving it into `old/`.
                for (name, &orig_mode) in &journal.widened_old_modes {
                    if failed_undo.contains(name.as_str()) || failed_restore.contains(name.as_str())
                    {
                        continue;
                    }
                    if let Err(mode_err) =
                        restore_widened_dir_mode(target_fd.as_raw_fd(), name, orig_mode, chmod_fn)
                    {
                        restore_errors.push(mode_err);
                    }
                }

                if !restore_errors.is_empty() {
                    bail!(
                        "failed to recover interrupted plugin sync (backup retained at {}): {}",
                        tx_display.display(),
                        restore_errors.join("; ")
                    );
                }
                // Transition manifest to `RolledBack` through the open `tx_fd` BEFORE
                // deleting children so a crash mid-cleanup never re-runs `Swapping`.
                let mut finished_journal = journal;
                finished_journal.phase = SyncTxPhase::RolledBack;
                atomic_write_json_at(
                    tx_fd.as_raw_fd(),
                    OsStr::new(SYNC_TX_MANIFEST),
                    &finished_journal,
                    &tx_display.join(SYNC_TX_MANIFEST),
                )?;
                drop(old_fd);
                drop(stage_fd);
                drop(tx_fd);
                retire_and_remove_verified_tx(target_fd.as_raw_fd(), &tx_name, tx_id, &tx_display)?;
            }
        }
    }
    Ok(())
}

/// Synchronize `source_plugin` into `target_plugin`, replacing all top-level entries
/// except `node_modules` and `.git` (which are preserved untouched).
///
/// Stages the complete replacement tree into a private journaled transaction
/// directory inside `target_plugin` (guaranteed same mount and requires no
/// write access to `target_plugin`'s parent) so any symlink or copy error fails
/// before live entries are modified. Top-level entries are then swapped via
/// same-filesystem renames with rollback on failure.
///
/// Visibility window: because Paseo registers `target_plugin` as a directory
/// path with preserved `node_modules`/`.git` rather than a generation symlink,
/// live entries are briefly absent between moving old entries to backup and
/// installing staged entries before `paseo plugin reload` runs. If the process
/// exits mid-swap, the persisted `tx.json` journal allows the next
/// `backup_plugin_dir` or `sync_plugin_dir` call to restore the complete
/// previous generation automatically.
pub fn sync_plugin_dir(source_plugin: &Path, target_plugin: &Path) -> Result<()> {
    sync_plugin_dir_with_hooks(
        source_plugin,
        target_plugin,
        |_, from_fd, from_name, _, to_fd, to_name| {
            renameat_entry(from_fd, OsStr::new(from_name), to_fd, OsStr::new(to_name))
        },
        atomic_write_json,
        fchmod_fd,
    )
}

fn sync_plugin_dir_with_hooks<R, W, C>(
    source_plugin: &Path,
    target_plugin: &Path,
    mut rename_fn: R,
    mut write_journal_fn: W,
    mut chmod_fn: C,
) -> Result<()>
where
    R: FnMut(EntryDir, RawFd, &str, EntryDir, RawFd, &str) -> std::io::Result<()>,
    W: FnMut(&Path, &SyncTxJournal) -> Result<()>,
    C: FnMut(RawFd, libc::mode_t) -> std::io::Result<()>,
{
    if !source_plugin.is_dir() {
        bail!(
            "source plugin directory missing: {}",
            source_plugin.display()
        );
    }
    if !target_plugin.is_dir() {
        fs::create_dir_all(target_plugin)
            .with_context(|| format!("create plugin dir {}", target_plugin.display()))?;
    }

    // Recover any interrupted transaction from an earlier crashed swap before
    // staging or enumerating live entries.
    recover_interrupted_syncs_with_hooks(
        target_plugin,
        &mut rename_fn,
        &mut |_, dirfd, name| fstatat_exists(dirfd, OsStr::new(name)),
        &mut chmod_fn,
    )?;

    let target_fd = open_dir_nofollow(target_plugin)?;

    // Phase 1: copy and validate the entire source tree into a private
    // transaction directory inside `target_plugin` before touching any live
    // entry. Keeping it inside `target_plugin` avoids parent write permissions
    // and guarantees same-mount renames even if `target_plugin` is a mount point.
    let tx = tempfile::Builder::new()
        .prefix(SYNC_TX_PREFIX)
        .tempdir_in(target_plugin)
        .with_context(|| {
            format!(
                "create plugin transaction dir in {}",
                target_plugin.display()
            )
        })?;
    let tx_name = tx
        .path()
        .file_name()
        .context("transaction dir has no file name")?
        .to_os_string();
    let tx_display = tx.path().to_path_buf();
    let staging = tx.path().join("stage");
    let backup = tx.path().join("old");
    fs::create_dir(&staging)
        .with_context(|| format!("create plugin staging dir {}", staging.display()))?;
    fs::create_dir(&backup)
        .with_context(|| format!("create plugin backup dir {}", backup.display()))?;

    let tx_fd = openat_dir_nofollow(target_fd.as_raw_fd(), &tx_name)?;
    let tx_id = dir_identity(tx_fd.as_raw_fd())?;
    let stage_fd = openat_dir_nofollow(tx_fd.as_raw_fd(), OsStr::new("stage"))?;
    let old_fd = openat_dir_nofollow(tx_fd.as_raw_fd(), OsStr::new("old"))?;

    let manifest_path = tx.path().join(SYNC_TX_MANIFEST);
    write_journal_fn(
        &manifest_path,
        &SyncTxJournal {
            version: SYNC_TX_VERSION,
            phase: SyncTxPhase::Staging,
            old_entries: Vec::new(),
            new_entries: Vec::new(),
            widened_old_modes: BTreeMap::new(),
        },
    )?;

    copy_tree_no_symlinks(source_plugin, &staging, PLUGIN_PRESERVE_TOP)?;
    // Never overwrite the manifest managed separately inside `target_plugin`.
    let staged_manifest = staging.join(PLUGIN_MANIFEST_FILE);
    if fs::symlink_metadata(&staged_manifest).is_ok() {
        remove_tree(&staged_manifest)?;
    }

    let skip: HashSet<&str> = PLUGIN_PRESERVE_TOP.iter().copied().collect();
    let mut staged_entries: Vec<String> = Vec::new();
    for entry in fs::read_dir(&staging)? {
        let fname = entry?.file_name();
        staged_entries.push(os_name_to_tx_string(&fname)?);
    }
    staged_entries.sort();

    let mut existing_replaceable: Vec<String> = Vec::new();
    for fname in read_dir_names_fd(target_fd.as_raw_fd())? {
        if is_preserved_tx_namespace(&fname) {
            continue;
        }
        if let Some(name) = fname.to_str()
            && (skip.contains(name) || name == PLUGIN_MANIFEST_FILE)
        {
            continue;
        }
        existing_replaceable.push(os_name_to_tx_string(&fname)?);
    }
    existing_replaceable.sort();

    // Persist the swapping journal BEFORE modifying any entry in `target_plugin`
    // so crash recovery can restore the complete previous generation.
    let mut swapping_journal = SyncTxJournal {
        version: SYNC_TX_VERSION,
        phase: SyncTxPhase::Swapping,
        old_entries: existing_replaceable.clone(),
        new_entries: staged_entries.clone(),
        widened_old_modes: BTreeMap::new(),
    };
    write_journal_fn(&manifest_path, &swapping_journal)?;

    // Phase 2: move replaceable entries into `<tx>/old`, move staged entries
    // into place, and persist `Committed` — all inside the rollback-protected
    // section so a failure at any step (including persisting `Committed`)
    // either restores the complete previous generation or retains `<tx>`.
    let mut moved_old: Vec<String> = Vec::new();
    let mut moved_new: Vec<String> = Vec::new();

    let swap_result: Result<()> = (|| {
        for name in &existing_replaceable {
            let mut res = rename_fn(
                EntryDir::Live,
                target_fd.as_raw_fd(),
                name,
                EntryDir::Old,
                old_fd.as_raw_fd(),
                name,
            );
            // Moving a read-only (e.g. `0555`) directory into a different parent
            // requires write permission on the directory itself to update `..`.
            // Journal the original mode BEFORE widening so crash recovery and
            // inline rollback both restore the exact mode.
            if let Err(ref err) = res
                && err.kind() == std::io::ErrorKind::PermissionDenied
                && let Ok(dir_fd) = openat_dir_nofollow(target_fd.as_raw_fd(), OsStr::new(name))
                && let Ok(orig_mode) = dir_mode_fd(dir_fd.as_raw_fd())
                && (orig_mode & 0o700) != 0o700
            {
                swapping_journal
                    .widened_old_modes
                    .insert(name.clone(), orig_mode);
                write_journal_fn(&manifest_path, &swapping_journal).with_context(|| {
                    format!(
                        "journal original mode {orig_mode:#o} for {} before widening",
                        target_plugin.join(name).display()
                    )
                })?;
                chmod_fn(dir_fd.as_raw_fd(), orig_mode | 0o700).with_context(|| {
                    format!(
                        "widen permissions on {} to stage replacement",
                        target_plugin.join(name).display()
                    )
                })?;
                res = rename_fn(
                    EntryDir::Live,
                    target_fd.as_raw_fd(),
                    name,
                    EntryDir::Old,
                    old_fd.as_raw_fd(),
                    name,
                );
            }
            res.with_context(|| {
                format!(
                    "stage previous plugin entry {} for replacement",
                    target_plugin.join(name).display()
                )
            })?;
            moved_old.push(name.clone());
        }
        for name in &staged_entries {
            rename_fn(
                EntryDir::Stage,
                stage_fd.as_raw_fd(),
                name,
                EntryDir::Live,
                target_fd.as_raw_fd(),
                name,
            )
            .with_context(|| {
                format!(
                    "install staged plugin entry {}",
                    target_plugin.join(name).display()
                )
            })?;
            moved_new.push(name.clone());
        }
        let mut committed_journal = swapping_journal.clone();
        committed_journal.phase = SyncTxPhase::Committed;
        write_journal_fn(&manifest_path, &committed_journal)
            .context("persist committed plugin sync journal")?;
        Ok(())
    })();

    if let Err(err) = swap_result {
        let mut rollback_failures: Vec<String> = Vec::new();
        let mut failed_undo: HashSet<String> = HashSet::new();
        let mut failed_restore: HashSet<String> = HashSet::new();
        for name in moved_new.iter().rev() {
            if let Err(undo_err) = rename_fn(
                EntryDir::Live,
                target_fd.as_raw_fd(),
                name,
                EntryDir::Stage,
                stage_fd.as_raw_fd(),
                name,
            ) {
                failed_undo.insert(name.clone());
                rollback_failures.push(format!("undo install {name}: {undo_err}"));
            }
        }
        for name in moved_old.iter().rev() {
            if failed_undo.contains(name) {
                failed_restore.insert(name.clone());
                rollback_failures.push(format!(
                    "restore {name} skipped because installed replacement could not be removed"
                ));
                continue;
            }
            if let Err(restore_err) = rename_fn(
                EntryDir::Old,
                old_fd.as_raw_fd(),
                name,
                EntryDir::Live,
                target_fd.as_raw_fd(),
                name,
            ) {
                failed_restore.insert(name.clone());
                rollback_failures.push(format!("restore {name}: {restore_err}"));
            }
        }
        for (name, &orig_mode) in &swapping_journal.widened_old_modes {
            if failed_undo.contains(name) || failed_restore.contains(name) {
                continue;
            }
            if let Err(mode_err) =
                restore_widened_dir_mode(target_fd.as_raw_fd(), name, orig_mode, &mut chmod_fn)
            {
                rollback_failures.push(mode_err);
            }
        }
        if !rollback_failures.is_empty() {
            let retained = tx.keep();
            bail!(
                "{err}; rollback incomplete (backup retained at {}): {}",
                retained.display(),
                rollback_failures.join("; ")
            );
        }
        // Persist terminal `RolledBack` phase BEFORE removing children so a crash
        // mid-cleanup (e.g. after deleting `old/`) remains cleanly restartable.
        let mut rolled_back_journal = swapping_journal;
        rolled_back_journal.phase = SyncTxPhase::RolledBack;
        if let Err(phase_err) = write_journal_fn(&manifest_path, &rolled_back_journal) {
            let retained = tx.keep();
            bail!(
                "{err}; rollback succeeded but persisting rolled_back journal failed (tx retained at {}): {phase_err:#}",
                retained.display()
            );
        }
        drop(old_fd);
        drop(stage_fd);
        drop(tx_fd);
        let _ = tx.keep();
        if let Err(cleanup_err) =
            retire_and_remove_verified_tx(target_fd.as_raw_fd(), &tx_name, tx_id, &tx_display)
        {
            bail!("{err}; rollback succeeded but transaction cleanup failed: {cleanup_err:#}");
        }
        return Err(err);
    }

    drop(old_fd);
    drop(stage_fd);
    drop(tx_fd);
    let _ = tx.keep();
    retire_and_remove_verified_tx(target_fd.as_raw_fd(), &tx_name, tx_id, &tx_display)?;
    Ok(())
}

/// Snapshot `target_plugin` (excluding `node_modules`, `.git`, and sync transaction dirs) into `backup_dir`.
///
/// Recovers any interrupted plugin sync transaction BEFORE snapshotting so a
/// post-deploy rollback never restores an empty or partial live tree.
pub fn backup_plugin_dir(target_plugin: &Path, backup_dir: &Path) -> Result<()> {
    remove_tree(backup_dir)?;
    if !target_plugin.is_dir() {
        return Ok(());
    }
    recover_interrupted_plugin_sync(target_plugin)?;
    let skip: HashSet<&str> = PLUGIN_PRESERVE_TOP.iter().copied().collect();
    copy_dir_recursive(target_plugin, backup_dir, &skip, true, true)
}

/// Restore `target_plugin` from `backup_dir` (preserving `node_modules` and `.git`).
pub fn restore_plugin_from_backup(backup_dir: &Path, target_plugin: &Path) -> Result<()> {
    if !backup_dir.is_dir() {
        return Ok(());
    }
    sync_plugin_dir(backup_dir, target_plugin)
}

/// Prune old GC root symlinks in `roots_dir` matching `prefix`, keeping any link
/// whose resolved target is in `keep_targets`, plus the newest `keep_count` entries.
pub fn prune_gc_roots(
    roots_dir: &Path,
    prefix: &str,
    keep_targets: &[PathBuf],
    keep_count: usize,
) -> Result<()> {
    if !roots_dir.is_dir() {
        return Ok(());
    }
    let kept: HashSet<PathBuf> = keep_targets
        .iter()
        .filter_map(|p| fs::canonicalize(p).ok())
        .collect();

    let mut entries: Vec<(std::time::SystemTime, PathBuf)> = Vec::new();
    for entry in fs::read_dir(roots_dir)? {
        let entry = entry?;
        let fname = entry.file_name();
        let Some(name) = fname.to_str() else {
            continue;
        };
        if !name.starts_with(prefix) {
            continue;
        }
        let path = entry.path();
        let mtime = fs::symlink_metadata(&path)
            .and_then(|m| m.modified())
            .unwrap_or(std::time::SystemTime::UNIX_EPOCH);
        entries.push((mtime, path));
    }
    entries.sort_by_key(|b| std::cmp::Reverse(b.0));

    for (idx, (_, path)) in entries.into_iter().enumerate() {
        if idx < keep_count {
            continue;
        }
        if let Ok(resolved) = fs::canonicalize(&path)
            && kept.contains(&resolved)
        {
            continue;
        }
        let _ = fs::remove_file(&path);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rejects_non_store_and_control_char_paths() {
        let tmp = tempfile::tempdir().unwrap();
        let fake = tmp.path().join("bin");
        fs::create_dir_all(&fake).unwrap();
        let exe = fake.join("order-up-server");
        fs::write(&exe, "#!/bin/sh\n").unwrap();
        fs::set_permissions(&exe, fs::Permissions::from_mode(0o755)).unwrap();

        assert!(validate_store_path(tmp.path()).is_none());
        assert!(validate_binary_package(tmp.path(), &["order-up-server"]).is_none());
    }

    #[test]
    fn sync_plugin_preserves_node_modules_and_git() {
        let tmp = tempfile::tempdir().unwrap();
        let src = tmp.path().join("src");
        let dst = tmp.path().join("dst");
        fs::create_dir_all(dst.join("node_modules/pkg")).unwrap();
        fs::write(dst.join("node_modules/pkg/index.js"), "keep").unwrap();
        fs::create_dir_all(dst.join(".git")).unwrap();
        fs::write(dst.join(".git/HEAD"), "ref: refs/heads/main").unwrap();
        fs::write(dst.join("stale.ts"), "old").unwrap();

        fs::create_dir_all(&src).unwrap();
        fs::write(src.join("index.client.tsx"), "v2").unwrap();
        fs::write(src.join("paseo-plugin.json"), r#"{"id":"lific-inbox"}"#).unwrap();

        sync_plugin_dir(&src, &dst).unwrap();

        assert_eq!(
            fs::read_to_string(dst.join("index.client.tsx")).unwrap(),
            "v2"
        );
        assert_eq!(
            fs::read_to_string(dst.join("node_modules/pkg/index.js")).unwrap(),
            "keep"
        );
        assert_eq!(
            fs::read_to_string(dst.join(".git/HEAD")).unwrap(),
            "ref: refs/heads/main"
        );
        assert!(!dst.join("stale.ts").exists());
        let mode = fs::metadata(dst.join("index.client.tsx"))
            .unwrap()
            .permissions()
            .mode()
            & 0o777;
        assert_ne!(mode, 0o777, "sync_plugin_dir must mask mode, not OR 0o777");
    }

    #[test]
    fn sync_plugin_dir_leaves_target_untouched_when_source_has_symlink() {
        let tmp = tempfile::tempdir().unwrap();
        let src = tmp.path().join("src");
        let dst = tmp.path().join("dst");
        fs::create_dir_all(&dst).unwrap();
        fs::write(dst.join("existing.ts"), "good-v1").unwrap();
        fs::write(dst.join(PLUGIN_MANIFEST_FILE), r#"{"sha":"abc"}"#).unwrap();

        fs::create_dir_all(src.join("nested")).unwrap();
        fs::write(src.join("good.ts"), "v2").unwrap();
        symlink("/etc/passwd", src.join("nested/evil")).unwrap();

        let err = sync_plugin_dir(&src, &dst).expect_err("symlink in source must fail sync");
        assert!(err.to_string().contains("symlink"), "{err:#}");
        // Existing files in `dst` must remain completely intact (not half-deleted).
        assert_eq!(
            fs::read_to_string(dst.join("existing.ts")).unwrap(),
            "good-v1"
        );
        assert_eq!(
            fs::read_to_string(dst.join(PLUGIN_MANIFEST_FILE)).unwrap(),
            r#"{"sha":"abc"}"#
        );
        assert!(!dst.join("good.ts").exists());
    }

    #[test]
    fn sync_plugin_dir_works_under_readonly_parent_dir() {
        let tmp = tempfile::tempdir().unwrap();
        let src = tmp.path().join("src");
        let ro_parent = tmp.path().join("readonly-parent");
        let dst = ro_parent.join("plugin");
        fs::create_dir_all(&src).unwrap();
        fs::create_dir_all(&dst).unwrap();

        fs::write(src.join("index.ts"), "v2").unwrap();
        fs::write(dst.join("index.ts"), "v1").unwrap();
        fs::write(dst.join(PLUGIN_MANIFEST_FILE), r#"{"sha":"keep"}"#).unwrap();

        // Make parent read-only (0o555) while `dst` remains writable.
        fs::set_permissions(&ro_parent, fs::Permissions::from_mode(0o555)).unwrap();
        let sync_res = sync_plugin_dir(&src, &dst);
        // Always restore parent permissions so TempDir cleanup succeeds.
        fs::set_permissions(&ro_parent, fs::Permissions::from_mode(0o755)).unwrap();

        sync_res.expect("sync must succeed when target is writable under a read-only parent");
        assert_eq!(fs::read_to_string(dst.join("index.ts")).unwrap(), "v2");
        assert_eq!(
            fs::read_to_string(dst.join(PLUGIN_MANIFEST_FILE)).unwrap(),
            r#"{"sha":"keep"}"#
        );
        let leftover_tx = fs::read_dir(&dst)
            .unwrap()
            .filter_map(|e| e.ok())
            .any(|e| is_sync_tx_entry(&e.file_name()));
        assert!(
            !leftover_tx,
            "transaction dir must be cleaned up on success"
        );
    }

    #[test]
    fn sync_plugin_dir_rolls_back_on_install_failure_and_retains_backup_on_restore_failure() {
        let tmp = tempfile::tempdir().unwrap();
        let src = tmp.path().join("src");
        let dst = tmp.path().join("dst");
        fs::create_dir_all(&src).unwrap();
        fs::create_dir_all(&dst).unwrap();

        fs::write(src.join("a.ts"), "new-a").unwrap();
        fs::write(src.join("b.ts"), "new-b").unwrap();
        fs::write(dst.join("a.ts"), "old-a").unwrap();
        fs::write(dst.join("b.ts"), "old-b").unwrap();

        // 1. Install failure on `b.ts` -> full rollback restores old-a and old-b cleanly.
        let err = sync_plugin_dir_with_hooks(
            &src,
            &dst,
            |from_dir, from_fd, from_name, _, to_fd, to_name| {
                if from_name == "b.ts" && from_dir == EntryDir::Stage {
                    return Err(std::io::Error::other("injected install failure"));
                }
                renameat_entry(from_fd, OsStr::new(from_name), to_fd, OsStr::new(to_name))
            },
            atomic_write_json,
            fchmod_fd,
        )
        .expect_err("install failure must error");
        assert!(
            err.to_string().contains("install staged plugin entry"),
            "{err:#}"
        );
        assert_eq!(fs::read_to_string(dst.join("a.ts")).unwrap(), "old-a");
        assert_eq!(fs::read_to_string(dst.join("b.ts")).unwrap(), "old-b");
        let leftover_tx = fs::read_dir(&dst)
            .unwrap()
            .filter_map(|e| e.ok())
            .any(|e| is_sync_tx_entry(&e.file_name()));
        assert!(!leftover_tx, "clean rollback must remove transaction dir");

        // 2. Install failure on `b.ts` AND rollback failure restoring `b.ts` ->
        // must retain `<tx>/old/b.ts` on disk and report the retained path & entry.
        let err = sync_plugin_dir_with_hooks(
            &src,
            &dst,
            |from_dir, from_fd, from_name, _, to_fd, to_name| {
                if from_name == "b.ts" && from_dir == EntryDir::Stage {
                    return Err(std::io::Error::other("injected install failure"));
                }
                if from_name == "b.ts" && from_dir == EntryDir::Old {
                    return Err(std::io::Error::other("injected restore failure"));
                }
                renameat_entry(from_fd, OsStr::new(from_name), to_fd, OsStr::new(to_name))
            },
            atomic_write_json,
            fchmod_fd,
        )
        .expect_err("incomplete rollback must error");
        let msg = format!("{err:#}");
        assert!(msg.contains("rollback incomplete"), "{msg}");
        assert!(msg.contains(SYNC_TX_PREFIX), "{msg}");
        assert!(msg.contains("restore b.ts"), "{msg}");
        // `a.ts` was restored; `b.ts` is preserved inside the retained tx backup dir.
        assert_eq!(fs::read_to_string(dst.join("a.ts")).unwrap(), "old-a");
        let retained_tx: Vec<PathBuf> = fs::read_dir(&dst)
            .unwrap()
            .filter_map(|e| e.ok())
            .filter(|e| is_sync_tx_entry(&e.file_name()))
            .map(|e| e.path())
            .collect();
        assert_eq!(retained_tx.len(), 1);
        assert_eq!(
            fs::read_to_string(retained_tx[0].join("old").join("b.ts")).unwrap(),
            "old-b"
        );

        // 3. Recovery on next sync: even if the next source fails Phase 1 validation
        // (symlink), startup recovery restores missing `b.ts` from the retained tx dir
        // and cleans up the stale transaction dir first.
        let bad_src = tmp.path().join("bad-src");
        fs::create_dir_all(&bad_src).unwrap();
        symlink(tmp.path().join("outside"), bad_src.join("evil-link")).unwrap();
        let err = sync_plugin_dir(&bad_src, &dst).expect_err("symlink source must fail");
        assert!(err.to_string().contains("symlink"), "{err:#}");
        assert_eq!(fs::read_to_string(dst.join("a.ts")).unwrap(), "old-a");
        assert_eq!(fs::read_to_string(dst.join("b.ts")).unwrap(), "old-b");
        let leftover_tx = fs::read_dir(&dst)
            .unwrap()
            .filter_map(|e| e.ok())
            .any(|e| is_sync_tx_entry(&e.file_name()));
        assert!(
            !leftover_tx,
            "interrupted tx dir must be recovered and cleaned up"
        );
    }

    #[test]
    fn recovery_restores_complete_generation_after_partial_install_and_through_deploy_rollback() {
        let tmp = tempfile::tempdir().unwrap();
        let dst = tmp.path().join("plugin");
        let backup_snapshot = tmp.path().join("staging-backup");
        let src_v3 = tmp.path().join("src-v3");
        fs::create_dir_all(&dst).unwrap();
        fs::create_dir_all(&src_v3).unwrap();

        // Simulate a process crash midway through Phase 2 of v1 -> v2:
        // - Old v1 had `a.ts` ("v1-a") and `b.ts` ("v1-b"), both moved to `<tx>/old/`.
        // - New v2 had `a.ts` ("v2-a"), `b.ts` ("v2-b"), and newly introduced `c.ts` ("v2-c").
        // - Process crashed AFTER installing `a.ts` ("v2-a") and `c.ts` ("v2-c"),
        //   BEFORE installing `b.ts` ("v2-b" still in `<tx>/stage/`).
        let tx = dst.join(format!("{SYNC_TX_PREFIX}crashed"));
        fs::create_dir_all(tx.join("old")).unwrap();
        fs::create_dir_all(tx.join("stage")).unwrap();
        fs::write(tx.join("old/a.ts"), "v1-a").unwrap();
        fs::write(tx.join("old/b.ts"), "v1-b").unwrap();
        fs::write(tx.join("stage/b.ts"), "v2-b").unwrap();
        fs::write(dst.join("a.ts"), "v2-a").unwrap();
        fs::write(dst.join("c.ts"), "v2-c").unwrap();
        atomic_write_json(
            &tx.join(SYNC_TX_MANIFEST),
            &SyncTxJournal {
                version: SYNC_TX_VERSION,
                phase: SyncTxPhase::Swapping,
                old_entries: vec!["a.ts".into(), "b.ts".into()],
                new_entries: vec!["a.ts".into(), "b.ts".into(), "c.ts".into()],
                widened_old_modes: BTreeMap::new(),
            },
        )
        .unwrap();

        // Simulate `apply_release`: snapshot_backup -> backup_plugin_dir MUST recover
        // the complete v1 generation BEFORE copying the backup snapshot.
        backup_plugin_dir(&dst, &backup_snapshot).unwrap();
        assert_eq!(fs::read_to_string(dst.join("a.ts")).unwrap(), "v1-a");
        assert_eq!(fs::read_to_string(dst.join("b.ts")).unwrap(), "v1-b");
        assert!(
            !dst.join("c.ts").exists(),
            "newly introduced entry from interrupted swap must be removed"
        );
        assert!(!tx.exists(), "recovered transaction dir must be cleaned up");

        // Now apply v3, then simulate a post-deploy health-check failure triggering rollback.
        fs::write(src_v3.join("a.ts"), "v3-a").unwrap();
        fs::write(src_v3.join("d.ts"), "v3-d").unwrap();
        sync_plugin_dir(&src_v3, &dst).unwrap();
        assert_eq!(fs::read_to_string(dst.join("a.ts")).unwrap(), "v3-a");
        assert!(dst.join("d.ts").exists());

        restore_plugin_from_backup(&backup_snapshot, &dst).unwrap();
        assert_eq!(fs::read_to_string(dst.join("a.ts")).unwrap(), "v1-a");
        assert_eq!(fs::read_to_string(dst.join("b.ts")).unwrap(), "v1-b");
        assert!(!dst.join("c.ts").exists());
        assert!(!dst.join("d.ts").exists());
    }

    #[test]
    fn recovery_rejects_symlinks_at_both_tx_components_and_leaves_unrelated_dir_untouched() {
        let tmp = tempfile::tempdir().unwrap();
        let outside = tmp.path().join("outside");
        fs::create_dir_all(outside.join("old")).unwrap();
        fs::create_dir_all(outside.join("stage")).unwrap();
        fs::write(outside.join("old/secret.txt"), "do-not-move").unwrap();
        atomic_write_json(
            &outside.join(SYNC_TX_MANIFEST),
            &SyncTxJournal {
                version: SYNC_TX_VERSION,
                phase: SyncTxPhase::Swapping,
                old_entries: vec!["secret.txt".into()],
                new_entries: vec![],
                widened_old_modes: BTreeMap::new(),
            },
        )
        .unwrap();

        // 1. Unrelated prefix-matching directory with no `tx.json`: left untouched, sync succeeds.
        let dst_unrelated = tmp.path().join("dst-unrelated");
        let src = tmp.path().join("src");
        fs::create_dir_all(&src).unwrap();
        fs::write(src.join("index.ts"), "v1").unwrap();
        let unrelated = dst_unrelated.join(format!("{SYNC_TX_PREFIX}user-dir"));
        fs::create_dir_all(&unrelated).unwrap();
        fs::write(unrelated.join("keep.txt"), "precious").unwrap();
        sync_plugin_dir(&src, &dst_unrelated).unwrap();
        assert_eq!(
            fs::read_to_string(unrelated.join("keep.txt")).unwrap(),
            "precious",
            "unrelated prefix-matching dir without tx.json must not be deleted"
        );
        assert_eq!(
            fs::read_to_string(dst_unrelated.join("index.ts")).unwrap(),
            "v1"
        );

        // 2. Symlink at `<tx>` component: refused without following or deleting symlink/target.
        let dst_sym_tx = tmp.path().join("dst-sym-tx");
        fs::create_dir_all(&dst_sym_tx).unwrap();
        let sym_tx = dst_sym_tx.join(format!("{SYNC_TX_PREFIX}evil"));
        symlink(&outside, &sym_tx).unwrap();
        let err = recover_interrupted_plugin_sync(&dst_sym_tx)
            .expect_err("symlink at transaction dir must be refused");
        assert!(err.to_string().contains("symlink"), "{err:#}");
        assert!(sym_tx.is_symlink(), "symlink itself must remain untouched");
        assert!(
            outside.join("old/secret.txt").is_file(),
            "external target must not be touched"
        );
        assert!(!dst_sym_tx.join("secret.txt").exists());

        // 3. Symlink at `<tx>/old` component inside a journaled tx: refused without following.
        let dst_sym_old = tmp.path().join("dst-sym-old");
        let tx_real = dst_sym_old.join(format!("{SYNC_TX_PREFIX}real"));
        fs::create_dir_all(tx_real.join("stage")).unwrap();
        symlink(outside.join("old"), tx_real.join("old")).unwrap();
        atomic_write_json(
            &tx_real.join(SYNC_TX_MANIFEST),
            &SyncTxJournal {
                version: SYNC_TX_VERSION,
                phase: SyncTxPhase::Swapping,
                old_entries: vec!["secret.txt".into()],
                new_entries: vec![],
                widened_old_modes: BTreeMap::new(),
            },
        )
        .unwrap();
        let err = recover_interrupted_plugin_sync(&dst_sym_old)
            .expect_err("symlink at <tx>/old must be refused");
        assert!(
            err.to_string()
                .contains("open directory without following symlinks"),
            "{err:#}"
        );
        assert!(tx_real.join("old").is_symlink());
        assert!(
            outside.join("old/secret.txt").is_file(),
            "external file must not be moved into plugin dir"
        );
        assert!(!dst_sym_old.join("secret.txt").exists());
    }

    #[test]
    fn commit_journal_write_failure_rolls_back_or_retains_tx() {
        let tmp = tempfile::tempdir().unwrap();
        let src = tmp.path().join("src");
        let dst = tmp.path().join("dst");
        fs::create_dir_all(&src).unwrap();
        fs::create_dir_all(&dst).unwrap();
        fs::write(src.join("a.ts"), "v2-a").unwrap();
        fs::write(src.join("c.ts"), "v2-c").unwrap();
        fs::write(dst.join("a.ts"), "v1-a").unwrap();
        fs::write(dst.join("b.ts"), "v1-b").unwrap();

        // 1. Committed journal write fails after final rename -> rollback restores complete v1.
        let err = sync_plugin_dir_with_hooks(
            &src,
            &dst,
            |_, from_fd, from_name, _, to_fd, to_name| {
                renameat_entry(from_fd, OsStr::new(from_name), to_fd, OsStr::new(to_name))
            },
            |path, journal| {
                if journal.phase == SyncTxPhase::Committed {
                    bail!("injected committed journal write failure");
                }
                atomic_write_json(path, journal)
            },
            fchmod_fd,
        )
        .expect_err("committed journal write failure must fail sync");
        assert!(
            format!("{err:#}").contains("persist committed plugin sync journal"),
            "{err:#}"
        );
        assert_eq!(fs::read_to_string(dst.join("a.ts")).unwrap(), "v1-a");
        assert_eq!(fs::read_to_string(dst.join("b.ts")).unwrap(), "v1-b");
        assert!(
            !dst.join("c.ts").exists(),
            "newly introduced v2 file must be rolled back"
        );

        // 2. Committed journal write fails AND rollback also fails -> tx is retained and recoverable.
        let err = sync_plugin_dir_with_hooks(
            &src,
            &dst,
            |from_dir, from_fd, from_name, _, to_fd, to_name| {
                if from_dir == EntryDir::Old && from_name == "b.ts" {
                    return Err(std::io::Error::other("injected restore failure"));
                }
                renameat_entry(from_fd, OsStr::new(from_name), to_fd, OsStr::new(to_name))
            },
            |path, journal| {
                if journal.phase == SyncTxPhase::Committed {
                    bail!("injected committed journal write failure");
                }
                atomic_write_json(path, journal)
            },
            fchmod_fd,
        )
        .expect_err("incomplete rollback after commit write failure must error");
        assert!(
            format!("{err:#}").contains("rollback incomplete"),
            "{err:#}"
        );
        recover_interrupted_plugin_sync(&dst).unwrap();
        assert_eq!(fs::read_to_string(dst.join("a.ts")).unwrap(), "v1-a");
        assert_eq!(fs::read_to_string(dst.join("b.ts")).unwrap(), "v1-b");
        assert!(!dst.join("c.ts").exists());
    }

    #[test]
    fn recovery_cleans_committed_tx_with_missing_child_and_retains_on_stat_io_error() {
        let tmp = tempfile::tempdir().unwrap();
        let dst = tmp.path().join("plugin");
        fs::create_dir_all(&dst).unwrap();
        fs::write(dst.join("live.ts"), "v2").unwrap();

        // 1. Committed tx whose `old/` child was already removed before a crash cleans up cleanly,
        // while an unrelated nonempty `.order-up-plugin-cleanup-*` directory is left untouched.
        let committed_tx = dst.join(format!("{SYNC_TX_PREFIX}committed-partial"));
        fs::create_dir_all(committed_tx.join("stage")).unwrap();
        fs::write(committed_tx.join("stage/leftover.ts"), "old-stage").unwrap();
        atomic_write_json(
            &committed_tx.join(SYNC_TX_MANIFEST),
            &SyncTxJournal {
                version: SYNC_TX_VERSION,
                phase: SyncTxPhase::Committed,
                old_entries: vec!["live.ts".into()],
                new_entries: vec!["live.ts".into()],
                widened_old_modes: BTreeMap::new(),
            },
        )
        .unwrap();
        let unrelated_cleanup = dst.join(".order-up-plugin-cleanup-user-data");
        fs::create_dir_all(&unrelated_cleanup).unwrap();
        fs::write(unrelated_cleanup.join("keep.txt"), "precious-user-file").unwrap();

        recover_interrupted_plugin_sync(&dst)
            .expect("committed tx with missing child must clean up");
        assert!(!committed_tx.exists());
        assert_eq!(
            fs::read_to_string(unrelated_cleanup.join("keep.txt")).unwrap(),
            "precious-user-file",
            "unrelated nonempty cleanup-prefixed directory must never be deleted by recovery"
        );
        // Also run a full `sync_plugin_dir` and verify the unrelated cleanup-prefixed dir survives,
        // while a source directory colliding with the cleanup prefix is rejected.
        let src_ok = tmp.path().join("src-preserve-cleanup");
        fs::create_dir_all(&src_ok).unwrap();
        fs::write(src_ok.join("live.ts"), "v3").unwrap();
        sync_plugin_dir(&src_ok, &dst).expect("sync must preserve unrelated cleanup-prefixed dir");
        assert_eq!(
            fs::read_to_string(unrelated_cleanup.join("keep.txt")).unwrap(),
            "precious-user-file",
            "unrelated nonempty cleanup-prefixed directory must survive full sync"
        );
        assert_eq!(fs::read_to_string(dst.join("live.ts")).unwrap(), "v3");

        let src_collision = tmp.path().join("src-cleanup-collision");
        fs::create_dir_all(src_collision.join(".order-up-plugin-cleanup-collide")).unwrap();
        assert!(
            sync_plugin_dir(&src_collision, &dst).is_err(),
            "source colliding with cleanup prefix must be rejected"
        );

        // 2. Non-NotFound stat error inspecting `old/<name>` must NOT treat entry as absent or delete tx.
        let dst_err = tmp.path().join("plugin-ioerr");
        let tx_err = dst_err.join(format!("{SYNC_TX_PREFIX}swapping-ioerr"));
        fs::create_dir_all(tx_err.join("old")).unwrap();
        fs::create_dir_all(tx_err.join("stage")).unwrap();
        fs::write(tx_err.join("old/a.ts"), "v1-precious").unwrap();
        atomic_write_json(
            &tx_err.join(SYNC_TX_MANIFEST),
            &SyncTxJournal {
                version: SYNC_TX_VERSION,
                phase: SyncTxPhase::Swapping,
                old_entries: vec!["a.ts".into()],
                new_entries: vec!["a.ts".into()],
                widened_old_modes: BTreeMap::new(),
            },
        )
        .unwrap();

        let err = recover_interrupted_syncs_with_hooks(
            &dst_err,
            &mut |_, from_fd, from_name, _, to_fd, to_name| {
                renameat_entry(from_fd, OsStr::new(from_name), to_fd, OsStr::new(to_name))
            },
            &mut |dir, dirfd, name| {
                if dir == EntryDir::Old && name == "a.ts" {
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::PermissionDenied,
                        "injected EACCES on old/a.ts",
                    ));
                }
                fstatat_exists(dirfd, OsStr::new(name))
            },
            &mut fchmod_fd,
        )
        .expect_err("non-NotFound stat error must fail recovery and retain tx");
        assert!(format!("{err:#}").contains("stat old a.ts"), "{err:#}");
        assert_eq!(
            fs::read_to_string(tx_err.join("old/a.ts")).unwrap(),
            "v1-precious",
            "transaction backup must be retained when stat fails with non-NotFound error"
        );
    }

    #[test]
    fn sync_replaces_readonly_0555_subtree_and_recovery_rejects_fifo_manifest_without_blocking() {
        let tmp = tempfile::tempdir().unwrap();

        // 1. Replace both a writable-top dir containing a nonempty `0555` child AND a
        // top-level `0555` subtree (with nested `0555` dir and `0444` file), then run
        // `backup_plugin_dir` to ensure post-commit cleanup and subsequent backups succeed.
        let dst = tmp.path().join("plugin-ro");
        let writable_top_ro_child = dst.join("writable-parent/readonly-child");
        fs::create_dir_all(&writable_top_ro_child).unwrap();
        let child_file = writable_top_ro_child.join("locked.txt");
        fs::write(&child_file, "v1-child").unwrap();
        fs::set_permissions(&child_file, fs::Permissions::from_mode(0o444)).unwrap();
        fs::set_permissions(&writable_top_ro_child, fs::Permissions::from_mode(0o555)).unwrap();

        let ro_sub = dst.join("readonly-sub/nested");
        fs::create_dir_all(&ro_sub).unwrap();
        let ro_file = ro_sub.join("immutable.txt");
        fs::write(&ro_file, "v1-ro").unwrap();
        fs::set_permissions(&ro_file, fs::Permissions::from_mode(0o444)).unwrap();
        fs::set_permissions(&ro_sub, fs::Permissions::from_mode(0o555)).unwrap();
        fs::set_permissions(dst.join("readonly-sub"), fs::Permissions::from_mode(0o555)).unwrap();

        let src = tmp.path().join("src-v2");
        fs::create_dir_all(&src).unwrap();
        fs::write(src.join("index.ts"), "v2").unwrap();

        sync_plugin_dir(&src, &dst)
            .expect("sync must cleanly retire nonempty 0555 subtrees from old plugin");
        assert!(!dst.join("writable-parent").exists());
        assert!(!dst.join("readonly-sub").exists());
        assert_eq!(fs::read_to_string(dst.join("index.ts")).unwrap(), "v2");
        assert!(
            !fs::read_dir(&dst)
                .unwrap()
                .filter_map(|e| e.ok())
                .any(|e| is_sync_tx_entry(&e.file_name())),
            "retired transaction dir must be completely removed"
        );

        let backup = tmp.path().join("post-ro-backup");
        backup_plugin_dir(&dst, &backup)
            .expect("subsequent backup after 0555 replacement must succeed");
        assert_eq!(fs::read_to_string(backup.join("index.ts")).unwrap(), "v2");

        // 2. A FIFO at `<tx>/tx.json` must fail promptly (O_NONBLOCK) and leave the directory intact.
        let dst_fifo = tmp.path().join("plugin-fifo");
        let tx_fifo = dst_fifo.join(format!("{SYNC_TX_PREFIX}fifo"));
        fs::create_dir_all(&tx_fifo).unwrap();
        fs::write(tx_fifo.join("keep.txt"), "intact").unwrap();
        let fifo_path = tx_fifo.join(SYNC_TX_MANIFEST);
        let fifo_c = CString::new(fifo_path.as_os_str().as_bytes()).unwrap();
        // SAFETY: `fifo_c` is a valid NUL-terminated path in our temp directory.
        let rc = unsafe { libc::mkfifo(fifo_c.as_ptr(), 0o600) };
        assert_eq!(rc, 0, "mkfifo failed: {}", std::io::Error::last_os_error());

        let err = recover_interrupted_plugin_sync(&dst_fifo)
            .expect_err("FIFO transaction manifest must be rejected promptly");
        assert!(
            format!("{err:#}").contains("not a regular file"),
            "unexpected FIFO error: {err:#}"
        );
        assert!(fifo_path.exists(), "FIFO manifest must remain intact");
        assert_eq!(
            fs::read_to_string(tx_fifo.join("keep.txt")).unwrap(),
            "intact",
            "directory containing FIFO manifest must remain intact"
        );

        // 3. Inline rollback persists `RolledBack` BEFORE deleting children (so an interruption
        // after removing `old/` remains cleanly recoverable) AND restores a widened `0555`
        // directory's mode on both inline rollback and crash recovery.
        let dst_rb = tmp.path().join("plugin-rb-mode");
        let ro_dir = dst_rb.join("ro-dir");
        fs::create_dir_all(&ro_dir).unwrap();
        fs::write(ro_dir.join("v1.txt"), "v1-ro").unwrap();
        fs::set_permissions(&ro_dir, fs::Permissions::from_mode(0o555)).unwrap();

        let src_rb = tmp.path().join("src-rb-fail");
        fs::create_dir_all(&src_rb).unwrap();
        fs::write(src_rb.join("a.ts"), "v2-a").unwrap();
        fs::write(src_rb.join("b.ts"), "v2-b").unwrap();

        let mut saw_rolled_back_manifest = false;
        let err = sync_plugin_dir_with_hooks(
            &src_rb,
            &dst_rb,
            |from_dir, from_fd, from_name, _, to_fd, to_name| {
                if from_dir == EntryDir::Stage && from_name == "b.ts" {
                    return Err(std::io::Error::other("injected install failure"));
                }
                renameat_entry(from_fd, OsStr::new(from_name), to_fd, OsStr::new(to_name))
            },
            |path, journal| {
                if journal.phase == SyncTxPhase::RolledBack {
                    saw_rolled_back_manifest = true;
                    // Verify `old/` still exists when `RolledBack` is persisted, then fail
                    // after persisting `RolledBack` and removing `old/` to simulate a crash
                    // mid-cleanup on the inline rollback path!
                    atomic_write_json(path, journal)?;
                    let tx_parent = path.parent().unwrap();
                    assert!(tx_parent.join("old").is_dir());
                    fs::remove_dir_all(tx_parent.join("old")).unwrap();
                    bail!("simulated crash mid-cleanup after removing old/");
                }
                atomic_write_json(path, journal)
            },
            fchmod_fd,
        )
        .expect_err("simulated crash after inline rollback must error");
        assert!(
            saw_rolled_back_manifest,
            "inline rollback must persist RolledBack phase"
        );
        assert!(format!("{err:#}").contains("persisting rolled_back journal failed"));
        assert_eq!(fs::read_to_string(ro_dir.join("v1.txt")).unwrap(), "v1-ro");
        assert_eq!(
            fs::metadata(&ro_dir).unwrap().permissions().mode() & 0o777,
            0o555,
            "inline rollback must restore original 0555 directory mode"
        );
        // Recovery and backup must now cleanly remove the interrupted RolledBack tx (even without `old/`).
        let rb_backup = tmp.path().join("rb-post-crash-backup");
        backup_plugin_dir(&dst_rb, &rb_backup)
            .expect("backup must recover RolledBack tx whose old/ was already deleted");
        assert!(
            !fs::read_dir(&dst_rb)
                .unwrap()
                .filter_map(|e| e.ok())
                .any(|e| is_sync_tx_entry(&e.file_name()))
        );

        // 4. Crash recovery after `fchmod` widened `0555 -> 0755` (before rename completed)
        // restores the journaled `0555` mode as well as contents.
        let dst_crash = tmp.path().join("plugin-crash-mode");
        let crash_ro = dst_crash.join("ro-crash");
        fs::create_dir_all(&crash_ro).unwrap();
        fs::write(crash_ro.join("v1.txt"), "still-live").unwrap();
        // Simulate process exiting right after `fchmod` widened `0555` to `0755`.
        fs::set_permissions(&crash_ro, fs::Permissions::from_mode(0o755)).unwrap();
        let crash_tx = dst_crash.join(format!("{SYNC_TX_PREFIX}crash-mode"));
        fs::create_dir_all(crash_tx.join("old")).unwrap();
        fs::create_dir_all(crash_tx.join("stage")).unwrap();
        let mut widened = BTreeMap::new();
        widened.insert("ro-crash".to_owned(), 0o555);
        atomic_write_json(
            &crash_tx.join(SYNC_TX_MANIFEST),
            &SyncTxJournal {
                version: SYNC_TX_VERSION,
                phase: SyncTxPhase::Swapping,
                old_entries: vec!["ro-crash".into()],
                new_entries: vec!["new.ts".into()],
                widened_old_modes: widened,
            },
        )
        .unwrap();
        recover_interrupted_plugin_sync(&dst_crash)
            .expect("crash recovery must restore journaled 0555 mode");
        assert_eq!(
            fs::read_to_string(crash_ro.join("v1.txt")).unwrap(),
            "still-live"
        );
        assert_eq!(
            fs::metadata(&crash_ro).unwrap().permissions().mode() & 0o777,
            0o555,
            "crash recovery must restore widened directory mode back to 0555"
        );
        // Restore writable mode so TempDir cleanup can remove `ro_dir` and `crash_ro`.
        fs::set_permissions(&ro_dir, fs::Permissions::from_mode(0o755)).unwrap();
        fs::set_permissions(&crash_ro, fs::Permissions::from_mode(0o755)).unwrap();

        // 5. Failed widening (e.g., `0555` directory owned by another user -> EPERM on fchmod)
        // must NOT repeat `fchmod` during inline rollback or crash recovery when the directory
        // still has its journaled `0555` mode, and subsequent backups must succeed cleanly.
        let dst_other = tmp.path().join("plugin-other-owner");
        let ro_other = dst_other.join("ro-other");
        fs::create_dir_all(&ro_other).unwrap();
        fs::write(ro_other.join("keep.txt"), "intact").unwrap();
        fs::set_permissions(&ro_other, fs::Permissions::from_mode(0o555)).unwrap();
        let src_other = tmp.path().join("src-other");
        fs::create_dir_all(&src_other).unwrap();
        fs::write(src_other.join("index.ts"), "v2").unwrap();

        let mut chmod_calls = 0usize;
        let err = sync_plugin_dir_with_hooks(
            &src_other,
            &dst_other,
            |_, from_fd, from_name, _, to_fd, to_name| {
                renameat_entry(from_fd, OsStr::new(from_name), to_fd, OsStr::new(to_name))
            },
            atomic_write_json,
            |_fd, _mode| {
                chmod_calls += 1;
                Err(std::io::Error::from_raw_os_error(libc::EPERM))
            },
        )
        .expect_err("failed widening must fail sync");
        assert!(format!("{err:#}").contains("widen permissions"), "{err:#}");
        assert_eq!(
            chmod_calls, 1,
            "inline rollback must skip fchmod when directory already has its journaled 0555 mode"
        );
        assert!(
            !fs::read_dir(&dst_other)
                .unwrap()
                .filter_map(|e| e.ok())
                .any(|e| is_sync_tx_entry(&e.file_name())),
            "transaction must clean up cleanly after failed widening rollback"
        );
        assert_eq!(
            fs::read_to_string(ro_other.join("keep.txt")).unwrap(),
            "intact"
        );
        assert_eq!(
            fs::metadata(&ro_other).unwrap().permissions().mode() & 0o777,
            0o555
        );

        // Also simulate a crash right after journaling `0555` before widening succeeded:
        // restart recovery must see `current_mode == 0o555`, skip `fchmod`, and allow backup.
        let tx_other = dst_other.join(format!("{SYNC_TX_PREFIX}other-owner-crash"));
        fs::create_dir_all(tx_other.join("old")).unwrap();
        fs::create_dir_all(tx_other.join("stage")).unwrap();
        let mut widened_other = BTreeMap::new();
        widened_other.insert("ro-other".to_owned(), 0o555);
        atomic_write_json(
            &tx_other.join(SYNC_TX_MANIFEST),
            &SyncTxJournal {
                version: SYNC_TX_VERSION,
                phase: SyncTxPhase::Swapping,
                old_entries: vec!["ro-other".into()],
                new_entries: vec!["index.ts".into()],
                widened_old_modes: widened_other,
            },
        )
        .unwrap();
        recover_interrupted_syncs_with_hooks(
            &dst_other,
            &mut |_, from_fd, from_name, _, to_fd, to_name| {
                renameat_entry(from_fd, OsStr::new(from_name), to_fd, OsStr::new(to_name))
            },
            &mut |_, dirfd, name| fstatat_exists(dirfd, OsStr::new(name)),
            &mut |_fd, _mode| Err(std::io::Error::from_raw_os_error(libc::EPERM)),
        )
        .expect("recovery must skip fchmod when directory already has its journaled mode");
        assert!(!tx_other.exists());

        let other_backup = tmp.path().join("other-owner-backup");
        backup_plugin_dir(&dst_other, &other_backup)
            .expect("subsequent backup must succeed after failed widening");
        assert_eq!(
            fs::read_to_string(other_backup.join("ro-other/keep.txt")).unwrap(),
            "intact"
        );
        fs::set_permissions(&ro_other, fs::Permissions::from_mode(0o755)).unwrap();
    }

    #[test]
    fn store_path_str_validates_nixbase32_length_and_control_chars() {
        let valid_hash = "0123456789abcdfghijklmnpqrsvwxyz";
        assert_eq!(valid_hash.len(), 32);
        // Exact minimum entry length 34: 32 hash + '-' + 1 char name.
        assert!(is_valid_store_path_str(&format!(
            "/nix/store/{valid_hash}-a"
        )));
        assert!(is_valid_store_path_str(&format!(
            "/nix/store/{valid_hash}-order-up-server-0.1.0/bin/order-up-server"
        )));
        // Printable space (0x20) and '~' (0x7e) allowed; control chars (< 0x20, 0x7f) rejected.
        assert!(is_valid_store_path_str(&format!(
            "/nix/store/{valid_hash}-pkg/a ~b"
        )));
        assert!(!is_valid_store_path_str(&format!(
            "/nix/store/{valid_hash}-pkg\n/nix/store/{valid_hash}-ok"
        )));
        assert!(!is_valid_store_path_str(&format!(
            "/nix/store/{valid_hash}-pkg\x1f"
        )));
        assert!(!is_valid_store_path_str(&format!(
            "/nix/store/{valid_hash}-pkg\x7f"
        )));
        // Length 33 ("-" with empty name) and missing hyphen rejected.
        assert!(!is_valid_store_path_str(&format!(
            "/nix/store/{valid_hash}-"
        )));
        assert!(!is_valid_store_path_str(&format!(
            "/nix/store/{valid_hash}_pkg"
        )));
        // Invalid nixbase32 characters (e, o, t, u) rejected.
        assert!(!is_valid_store_path_str(
            "/nix/store/eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee-pkg"
        ));
        assert!(!is_valid_store_path_str("/tmp/not-store"));
    }

    #[test]
    fn validate_binary_in_root_requires_regular_executable_file() {
        let tmp = tempfile::tempdir().unwrap();
        let pkg = tmp.path().join("pkg");
        let bin_dir = pkg.join("bin");
        fs::create_dir_all(&bin_dir).unwrap();

        // Not a directory -> None.
        let plain_file = tmp.path().join("plain");
        fs::write(&plain_file, "x").unwrap();
        assert!(validate_binary_in_root(&plain_file, &["order-up-server"], false).is_none());

        // Non-executable regular file (0o644) -> None.
        let exe = bin_dir.join("order-up-server");
        fs::write(&exe, "#!/bin/sh\n").unwrap();
        fs::set_permissions(&exe, fs::Permissions::from_mode(0o644)).unwrap();
        assert!(validate_binary_in_root(&pkg, &["order-up-server"], false).is_none());

        // Directory with 0o755 named like a binary -> None (not a regular file).
        let fake_dir = bin_dir.join("dir-bin");
        fs::create_dir_all(&fake_dir).unwrap();
        fs::set_permissions(&fake_dir, fs::Permissions::from_mode(0o755)).unwrap();
        assert!(validate_binary_in_root(&pkg, &["dir-bin"], false).is_none());

        // Executable regular file (0o755 and 0o100) -> Some(pkg).
        fs::set_permissions(&exe, fs::Permissions::from_mode(0o755)).unwrap();
        assert_eq!(
            validate_binary_in_root(&pkg, &["order-up-server"], false),
            Some(fs::canonicalize(&pkg).unwrap())
        );

        // If running on NixOS with a real /nix/store package containing bin/sh, test full store path!
        if let Ok(sh_real) = fs::canonicalize("/bin/sh")
            && sh_real.starts_with("/nix/store/")
            && let Some(store_pkg) = sh_real.parent().and_then(Path::parent)
        {
            assert!(validate_store_path(store_pkg).is_some());
            assert_eq!(
                validate_binary_package(store_pkg, &["sh"]),
                Some(store_pkg.to_path_buf())
            );
        }
    }

    #[test]
    fn atomic_symlink_and_copy_permissions_and_prune_gc_roots() {
        let tmp = tempfile::tempdir().unwrap();
        let t1 = tmp.path().join("t1");
        let t2 = tmp.path().join("t2");
        let t3 = tmp.path().join("t3");
        let t4 = tmp.path().join("t4");
        for t in [&t1, &t2, &t3, &t4] {
            fs::write(t, "x").unwrap();
        }

        // atomic_symlink creates and atomically swaps symlink targets.
        let link = tmp.path().join("links/current");
        atomic_symlink(&t1, &link).unwrap();
        assert_eq!(fs::read_link(&link).unwrap(), t1);
        atomic_symlink(&t2, &link).unwrap();
        assert_eq!(fs::read_link(&link).unwrap(), t2);

        // remove_tree ignores NotFound but surfaces non-NotFound errors (e.g. ENOTDIR).
        remove_tree(&tmp.path().join("does-not-exist")).unwrap();
        assert!(remove_tree(&t1.join("impossible-child")).is_err());

        // copy_tree_no_symlinks preserves 0o644 file permissions (does not OR 0o777).
        let src_tree = tmp.path().join("tree-src");
        let dst_tree = tmp.path().join("tree-dst");
        fs::create_dir_all(&src_tree).unwrap();
        let f = src_tree.join("data.txt");
        fs::write(&f, "hello").unwrap();
        fs::set_permissions(&f, fs::Permissions::from_mode(0o644)).unwrap();
        copy_tree_no_symlinks(&src_tree, &dst_tree, &[]).unwrap();
        let copied_mode = fs::metadata(dst_tree.join("data.txt"))
            .unwrap()
            .permissions()
            .mode()
            & 0o777;
        assert_eq!(copied_mode, 0o644);

        // prune_gc_roots handles missing directory cleanly.
        prune_gc_roots(&tmp.path().join("missing-roots"), "server-", &[], 2).unwrap();

        // prune_gc_roots keeps newest `keep_count` matching prefix, keeps pinned targets,
        // and leaves unrelated prefixes untouched.
        let roots = tmp.path().join("roots");
        fs::create_dir_all(&roots).unwrap();
        let keep_pinned = roots.join("server-01-pinned");
        let old_drop = roots.join("server-02-drop");
        let mid_keep = roots.join("server-03-keep");
        let new_keep = roots.join("server-04-keep");
        let other_prefix = roots.join("board-01-other");
        for (idx, (p, target)) in [
            (&keep_pinned, &t1),
            (&old_drop, &t2),
            (&mid_keep, &t3),
            (&new_keep, &t4),
            (&other_prefix, &t4),
        ]
        .into_iter()
        .enumerate()
        {
            symlink(target, p).unwrap();
            // Sleep slightly to guarantee distinct mtime ordering on filesystems with coarse ticks.
            if idx < 4 {
                std::thread::sleep(std::time::Duration::from_millis(15));
            }
        }

        prune_gc_roots(&roots, "server-", std::slice::from_ref(&t1), 2).unwrap();
        assert!(keep_pinned.is_symlink(), "pinned target must survive");
        assert!(!old_drop.exists(), "oldest unpinned root must be pruned");
        assert!(mid_keep.is_symlink(), "2nd newest must survive");
        assert!(new_keep.is_symlink(), "newest must survive");
        assert!(other_prefix.is_symlink(), "unrelated prefix must survive");
    }
}
