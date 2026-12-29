//! Consistent SQLite queue snapshot backup (`VACUUM INTO` + `PRAGMA integrity_check`).

use std::ffi::CString;
use std::os::fd::{AsFd, AsRawFd, BorrowedFd, FromRawFd, OwnedFd};
use std::os::unix::ffi::OsStrExt;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use anyhow::{bail, ensure, Context, Result};
use sole_writer::{ReadOnlyDatabase, DEFAULT_LOCK_WAIT};
use sqlx::sqlite::SqliteConnectOptions;
use sqlx::{ConnectOptions, Connection, Executor, Row};

fn fstat_fd(fd: BorrowedFd<'_>) -> Result<libc::stat> {
    let mut st: libc::stat = unsafe { std::mem::zeroed() };
    // SAFETY: `fd` is a valid open descriptor and `st` is valid writable storage.
    if unsafe { libc::fstat(fd.as_raw_fd(), &mut st) } != 0 {
        return Err(std::io::Error::last_os_error().into());
    }
    Ok(st)
}

fn ensure_trusted_dir(dir_fd: BorrowedFd<'_>, path: &Path, euid: libc::uid_t) -> Result<()> {
    let st = fstat_fd(dir_fd).with_context(|| format!("stat directory {}", path.display()))?;
    let mode = st.st_mode;
    let sticky = (mode & libc::S_ISVTX) != 0;
    let owner_trusted = st.st_uid == euid || st.st_uid == 0;
    let writable_by_others_without_sticky = (mode & 0o022) != 0 && !sticky;
    if !owner_trusted || writable_by_others_without_sticky {
        bail!(
            "refusing to stage backup under untrusted destination directory {} (uid={}, mode={:o})",
            path.display(),
            st.st_uid,
            mode & 0o7777
        );
    }
    Ok(())
}

fn walk_verified_trusted_dir(
    mut current_fd: OwnedFd,
    mut traversed: PathBuf,
    relative: &Path,
    display_dir: &Path,
    euid: libc::uid_t,
) -> Result<OwnedFd> {
    for component in relative.components() {
        match component {
            std::path::Component::RootDir | std::path::Component::CurDir => continue,
            std::path::Component::ParentDir => {
                bail!(
                    "backup destination directory must not contain '..': {}",
                    display_dir.display()
                );
            }
            std::path::Component::Normal(part) => {
                traversed.push(part);
                let c_part = CString::new(part.as_bytes()).with_context(|| {
                    format!("path component contains NUL byte: {}", traversed.display())
                })?;
                let next_fd =
                    open_or_mkdir_trusted_child(current_fd.as_fd(), &c_part, &traversed, euid)?;
                current_fd = next_fd;
            }
            other => bail!(
                "unsupported path component {other:?} in backup destination {}",
                display_dir.display()
            ),
        }
    }
    Ok(current_fd)
}

/// Walk `dir` component-by-component from `/` with `O_NOFOLLOW` (without calling
/// `canonicalize`), verifying that every existing ancestor is owned by `euid` or
/// `root` and is not group/world-writable without the sticky bit. Missing tail
/// directories are created via `mkdirat(..., 0o700)` only after their parent
/// descriptor has already passed trust verification, and symlinks are rejected
/// at every component.
fn open_or_create_verified_trusted_dir(dir: &Path) -> Result<OwnedFd> {
    let target_dir = if dir.is_absolute() {
        dir.to_path_buf()
    } else {
        std::env::current_dir()
            .context("resolving current working directory for relative backup path")?
            .join(dir)
    };
    // SAFETY: `geteuid` has no preconditions and never fails.
    let euid = unsafe { libc::geteuid() };

    // SAFETY: static CStr "/" is valid for `open`.
    let root_raw = unsafe {
        libc::open(
            c"/".as_ptr(),
            libc::O_RDONLY | libc::O_DIRECTORY | libc::O_CLOEXEC,
        )
    };
    if root_raw < 0 {
        return Err(std::io::Error::last_os_error()).context("opening root directory /");
    }
    // SAFETY: `root_raw` is a freshly opened owned file descriptor.
    let current_fd = unsafe { OwnedFd::from_raw_fd(root_raw) };
    let traversed = PathBuf::from("/");
    ensure_trusted_dir(current_fd.as_fd(), &traversed, euid)?;
    walk_verified_trusted_dir(current_fd, traversed, &target_dir, dir, euid)
}

#[cfg(test)]
fn open_or_create_verified_trusted_dir_from_anchor(anchor: &Path, dir: &Path) -> Result<OwnedFd> {
    let target_dir = if dir.is_absolute() {
        dir.to_path_buf()
    } else {
        std::env::current_dir()
            .context("resolving current working directory for relative backup path")?
            .join(dir)
    };
    let relative = target_dir.strip_prefix(anchor).with_context(|| {
        format!(
            "test anchor {} is not a prefix of backup destination {}",
            anchor.display(),
            target_dir.display()
        )
    })?;
    // SAFETY: `geteuid` has no preconditions and never fails.
    let euid = unsafe { libc::geteuid() };
    let c_anchor = CString::new(anchor.as_os_str().as_bytes())
        .with_context(|| format!("test anchor contains NUL byte: {}", anchor.display()))?;
    // SAFETY: `c_anchor` is a valid NUL-terminated path for `open`.
    let anchor_raw = unsafe {
        libc::open(
            c_anchor.as_ptr(),
            libc::O_RDONLY | libc::O_DIRECTORY | libc::O_NOFOLLOW | libc::O_CLOEXEC,
        )
    };
    if anchor_raw < 0 {
        return Err(std::io::Error::last_os_error())
            .with_context(|| format!("opening test anchor directory {}", anchor.display()));
    }
    // SAFETY: `anchor_raw` is a freshly opened owned file descriptor.
    let anchor_fd = unsafe { OwnedFd::from_raw_fd(anchor_raw) };
    ensure_trusted_dir(anchor_fd.as_fd(), anchor, euid)?;
    walk_verified_trusted_dir(anchor_fd, anchor.to_path_buf(), relative, dir, euid)
}

fn open_or_mkdir_trusted_child(
    parent_fd: BorrowedFd<'_>,
    c_part: &CString,
    traversed: &Path,
    euid: libc::uid_t,
) -> Result<OwnedFd> {
    for _ in 0..2 {
        // SAFETY: `parent_fd` is a verified open dir fd and `c_part` is a valid CString.
        let next_raw = unsafe {
            libc::openat(
                parent_fd.as_raw_fd(),
                c_part.as_ptr(),
                libc::O_RDONLY | libc::O_DIRECTORY | libc::O_NOFOLLOW | libc::O_CLOEXEC,
            )
        };
        if next_raw >= 0 {
            // SAFETY: `next_raw` is a freshly opened owned file descriptor.
            let next_fd = unsafe { OwnedFd::from_raw_fd(next_raw) };
            ensure_trusted_dir(next_fd.as_fd(), traversed, euid)?;
            return Ok(next_fd);
        }

        let err = std::io::Error::last_os_error();
        if matches!(err.raw_os_error(), Some(libc::ELOOP | libc::ENOTDIR)) {
            let mut st: libc::stat = unsafe { std::mem::zeroed() };
            // SAFETY: `parent_fd` is a verified open dir fd, `c_part` is a valid CString, and `st` is writable.
            let is_symlink = unsafe {
                libc::fstatat(
                    parent_fd.as_raw_fd(),
                    c_part.as_ptr(),
                    &mut st,
                    libc::AT_SYMLINK_NOFOLLOW,
                )
            } == 0
                && (st.st_mode & libc::S_IFMT) == libc::S_IFLNK;
            if err.raw_os_error() == Some(libc::ELOOP) || is_symlink {
                bail!(
                    "refusing to follow symlink in backup destination path: {}",
                    traversed.display()
                );
            }
        }
        if err.raw_os_error() != Some(libc::ENOENT) {
            return Err(err)
                .with_context(|| format!("opening backup directory {}", traversed.display()));
        }

        // `parent_fd` has already passed `ensure_trusted_dir`, so creating the
        // missing child directory via `mkdirat` cannot cross an untrusted dir
        // or symlink.
        // SAFETY: `parent_fd` is a verified open dir fd and `c_part` is a valid CString.
        if unsafe { libc::mkdirat(parent_fd.as_raw_fd(), c_part.as_ptr(), 0o700) } != 0 {
            let mk_err = std::io::Error::last_os_error();
            if mk_err.raw_os_error() == Some(libc::EEXIST) {
                continue;
            }
            return Err(mk_err).with_context(|| {
                format!("creating private backup directory {}", traversed.display())
            });
        }

        // SAFETY: `parent_fd` is a verified open dir fd and `c_part` is a valid CString.
        let created_raw = unsafe {
            libc::openat(
                parent_fd.as_raw_fd(),
                c_part.as_ptr(),
                libc::O_RDONLY | libc::O_DIRECTORY | libc::O_NOFOLLOW | libc::O_CLOEXEC,
            )
        };
        if created_raw < 0 {
            return Err(std::io::Error::last_os_error()).with_context(|| {
                format!(
                    "opening newly created backup directory {}",
                    traversed.display()
                )
            });
        }
        // SAFETY: `created_raw` is a freshly opened owned file descriptor.
        let created_fd = unsafe { OwnedFd::from_raw_fd(created_raw) };
        let st = fstat_fd(created_fd.as_fd()).with_context(|| {
            format!(
                "stat newly created backup directory {}",
                traversed.display()
            )
        })?;
        if st.st_uid == euid && (st.st_mode & 0o7777) != 0o700 && (st.st_mode & 0o777) == 0o700 {
            // Clear any inherited setgid bit directly on the verified directory fd.
            // SAFETY: `created_fd` is a verified private directory descriptor we just created.
            if unsafe { libc::fchmod(created_fd.as_raw_fd(), 0o700) } != 0 {
                return Err(std::io::Error::last_os_error()).with_context(|| {
                    format!(
                        "clearing special bits on newly created backup directory {}",
                        traversed.display()
                    )
                });
            }
        }
        ensure_trusted_dir(created_fd.as_fd(), traversed, euid)?;
        return Ok(created_fd);
    }
    bail!(
        "concurrent race while opening backup directory {}",
        traversed.display()
    )
}

fn create_anchored_staging_dir(dest_parent_fd: BorrowedFd<'_>) -> Result<(CString, OwnedFd)> {
    // SAFETY: `geteuid` has no preconditions and never fails.
    let euid = unsafe { libc::geteuid() };
    for _ in 0..8 {
        let name = format!(".order-up-backup-{}", uuid::Uuid::new_v4().simple());
        let c_name = CString::new(name).expect("UUID staging name contains no NUL byte");
        // SAFETY: `dest_parent_fd` is a valid owned dir fd and `c_name` is a valid CString.
        if unsafe { libc::mkdirat(dest_parent_fd.as_raw_fd(), c_name.as_ptr(), 0o700) } != 0 {
            let err = std::io::Error::last_os_error();
            if err.raw_os_error() == Some(libc::EEXIST) {
                continue;
            }
            return Err(err).context("creating private backup staging directory via mkdirat");
        }
        // SAFETY: `dest_parent_fd` is a valid owned dir fd and `c_name` is a valid CString.
        let raw_fd = unsafe {
            libc::openat(
                dest_parent_fd.as_raw_fd(),
                c_name.as_ptr(),
                libc::O_RDONLY | libc::O_DIRECTORY | libc::O_NOFOLLOW | libc::O_CLOEXEC,
            )
        };
        if raw_fd < 0 {
            let open_err = std::io::Error::last_os_error();
            // SAFETY: best-effort cleanup of the just-created directory on open failure.
            let _ = unsafe {
                libc::unlinkat(
                    dest_parent_fd.as_raw_fd(),
                    c_name.as_ptr(),
                    libc::AT_REMOVEDIR,
                )
            };
            return Err(open_err).context("opening private backup staging directory via openat");
        }
        // SAFETY: `raw_fd` is a freshly opened owned file descriptor.
        let staging_dir_fd = unsafe { OwnedFd::from_raw_fd(raw_fd) };
        let st =
            fstat_fd(staging_dir_fd.as_fd()).context("stat private backup staging directory")?;
        if st.st_uid != euid || (st.st_mode & 0o777) != 0o700 {
            // SAFETY: best-effort cleanup on unexpected staging ownership/mode.
            let _ = unsafe {
                libc::unlinkat(
                    dest_parent_fd.as_raw_fd(),
                    c_name.as_ptr(),
                    libc::AT_REMOVEDIR,
                )
            };
            bail!("private backup staging directory has unexpected ownership or mode");
        }
        // Clear any inherited setgid bit directly on the verified directory fd.
        if (st.st_mode & 0o7777) != 0o700 {
            // SAFETY: `staging_dir_fd` is a verified private directory descriptor.
            if unsafe { libc::fchmod(staging_dir_fd.as_raw_fd(), 0o700) } != 0 {
                let chmod_err = std::io::Error::last_os_error();
                let _ = unsafe {
                    libc::unlinkat(
                        dest_parent_fd.as_raw_fd(),
                        c_name.as_ptr(),
                        libc::AT_REMOVEDIR,
                    )
                };
                return Err(chmod_err).context("clearing special bits on backup staging directory");
            }
        }
        return Ok((c_name, staging_dir_fd));
    }
    bail!("exhausted retries creating unique backup staging directory")
}

fn cleanup_anchored_staging(
    dest_parent_fd: BorrowedFd<'_>,
    staging_dir_fd: BorrowedFd<'_>,
    staging_name: &CString,
) -> Result<()> {
    for artifact in [
        c"snapshot.sqlite3",
        c"snapshot.sqlite3-wal",
        c"snapshot.sqlite3-shm",
        c"snapshot.sqlite3-journal",
    ] {
        // SAFETY: `staging_dir_fd` is a valid owned dir fd and `artifact` is a static CStr.
        if unsafe { libc::unlinkat(staging_dir_fd.as_raw_fd(), artifact.as_ptr(), 0) } != 0 {
            let err = std::io::Error::last_os_error();
            if err.raw_os_error() != Some(libc::ENOENT) {
                return Err(err).context("removing staged backup snapshot artifact");
            }
        }
    }
    // SAFETY: `dest_parent_fd` is a valid owned dir fd and `staging_name` is a valid CString.
    if unsafe {
        libc::unlinkat(
            dest_parent_fd.as_raw_fd(),
            staging_name.as_ptr(),
            libc::AT_REMOVEDIR,
        )
    } != 0
    {
        return Err(std::io::Error::last_os_error())
            .context("removing private backup staging directory via unlinkat");
    }
    Ok(())
}

/// Owning guard for an anchored private backup staging directory.
///
/// Held via `Arc` by the snapshot future and by the blocking finalization task
/// so cancellation never removes the staging directory out from under an
/// in-flight blocking task; when the last handle drops without [`Self::close_async`]
/// having completed cleanup, `Drop` removes any staged artifacts and the private
/// staging directory through the held descriptors.
struct AnchoredStaging {
    dest_parent_fd: OwnedFd,
    staging_dir_fd: OwnedFd,
    staging_name: CString,
    cleaned: AtomicBool,
}

impl AnchoredStaging {
    fn staged_fd_path(&self) -> PathBuf {
        PathBuf::from(format!(
            "/proc/self/fd/{}/snapshot.sqlite3",
            self.staging_dir_fd.as_raw_fd()
        ))
    }

    async fn close_async(self: Arc<Self>) -> Result<()> {
        tokio::task::spawn_blocking(move || {
            if self.cleaned.swap(true, Ordering::AcqRel) {
                return Ok(());
            }
            cleanup_anchored_staging(
                self.dest_parent_fd.as_fd(),
                self.staging_dir_fd.as_fd(),
                &self.staging_name,
            )
        })
        .await
        .context("backup cleanup task panicked")
        .and_then(|res| res)
    }
}

impl Drop for AnchoredStaging {
    fn drop(&mut self) {
        if !self.cleaned.swap(true, Ordering::AcqRel) {
            let _ = cleanup_anchored_staging(
                self.dest_parent_fd.as_fd(),
                self.staging_dir_fd.as_fd(),
                &self.staging_name,
            );
        }
    }
}

struct CancelOnDrop {
    cancelled: Arc<AtomicBool>,
    armed: bool,
}

impl Drop for CancelOnDrop {
    fn drop(&mut self) {
        if self.armed {
            self.cancelled.store(true, Ordering::Release);
        }
    }
}

#[derive(Default)]
struct SnapshotHooks {
    after_open: Option<Box<dyn FnOnce() + Send>>,
    before_vacuum: Option<Box<dyn FnOnce() + Send>>,
    on_exit: Option<Box<dyn FnOnce() + Send>>,
    #[cfg(test)]
    trusted_anchor: Option<PathBuf>,
}

/// Takes an atomic, integrity-checked, mode-0600 snapshot of `source` into `destination`.
///
/// Trust invariant: walking `destination`'s parent from `/` with `O_NOFOLLOW`
/// must encounter no symlinks or `..` components, and every ancestor directory
/// must be owned by the current effective user or `root` and not be group- or
/// world-writable without the sticky bit. Missing parent components are created
/// via `mkdirat(..., 0o700)` only after their parent descriptor passes trust
/// verification. Staging creation (`mkdirat`/`openat`), SQLite write and
/// verification (`/proc/self/fd/<staging_fd>/snapshot.sqlite3`), finalization
/// (`openat(O_NOFOLLOW)` + `fchmod(0o600)` + `renameat`), and cleanup
/// (`unlinkat`) execute inside a dedicated worker task that owns the staging
/// descriptors until SQLx's SQLite worker completes, so dropping the caller's
/// future never closes or reuses the staging descriptor under an in-flight
/// `VACUUM INTO` and never leaves staging artifacts behind.
pub async fn snapshot(source: &Path, destination: &Path) -> Result<()> {
    snapshot_with_hooks(source, destination, SnapshotHooks::default()).await
}

async fn snapshot_with_hooks(
    source: &Path,
    destination: &Path,
    hooks: SnapshotHooks,
) -> Result<()> {
    let cancelled = Arc::new(AtomicBool::new(false));
    let mut cancel_guard = CancelOnDrop {
        cancelled: Arc::clone(&cancelled),
        armed: true,
    };
    let worker = tokio::spawn(run_snapshot_worker(
        source.to_path_buf(),
        destination.to_path_buf(),
        cancelled,
        hooks,
    ));
    let res = worker.await.context("backup snapshot task panicked")?;
    cancel_guard.armed = false;
    res
}

async fn run_snapshot_worker(
    source_path: PathBuf,
    dest_path: PathBuf,
    cancelled: Arc<AtomicBool>,
    mut hooks: SnapshotHooks,
) -> Result<()> {
    let on_exit = hooks.on_exit.take();
    struct ExitNotify(Option<Box<dyn FnOnce() + Send>>);
    impl Drop for ExitNotify {
        fn drop(&mut self) {
            if let Some(f) = self.0.take() {
                f();
            }
        }
    }
    let _exit_notify = ExitNotify(on_exit);

    let after_open = hooks.after_open.take();
    #[cfg(test)]
    let trusted_anchor = hooks.trusted_anchor.take();
    let source_for_stage = source_path.clone();
    let (dest_file_name, staging) = tokio::task::spawn_blocking(move || -> Result<_> {
        ensure!(
            source_for_stage.is_file(),
            "order up queue database is missing"
        );
        let dest_name = dest_path
            .file_name()
            .context("backup destination must include a file name")?;
        let dest_file_name = CString::new(dest_name.as_bytes())
            .context("backup destination file name contains NUL byte")?;

        let staging_parent: PathBuf = match dest_path.parent() {
            Some(p) if !p.as_os_str().is_empty() => p.to_path_buf(),
            _ => PathBuf::from("."),
        };
        #[cfg(test)]
        let dest_parent_fd = match trusted_anchor {
            Some(ref anchor) => {
                open_or_create_verified_trusted_dir_from_anchor(anchor, &staging_parent)?
            }
            None => open_or_create_verified_trusted_dir(&staging_parent)?,
        };
        #[cfg(not(test))]
        let dest_parent_fd = open_or_create_verified_trusted_dir(&staging_parent)?;
        if let Some(f) = after_open {
            f();
        }

        let (staging_name, staging_dir_fd) = create_anchored_staging_dir(dest_parent_fd.as_fd())?;
        let staging = Arc::new(AnchoredStaging {
            dest_parent_fd,
            staging_dir_fd,
            staging_name,
            cleaned: AtomicBool::new(false),
        });
        Ok((dest_file_name, staging))
    })
    .await
    .context("backup staging task panicked")??;

    let staged_fd_path = staging.staged_fd_path();

    let res = async {
        if cancelled.load(Ordering::Acquire) {
            return Ok(());
        }

        // SQLite forbids `PRAGMA query_only = ON` on the source handle of `VACUUM INTO`,
        // so open the source `read_only(true)` with `trusted_schema = OFF` and `DEFAULT_LOCK_WAIT`.
        let mut orig = SqliteConnectOptions::new()
            .filename(&source_path)
            .read_only(true)
            .busy_timeout(DEFAULT_LOCK_WAIT)
            .connect()
            .await?;
        orig.execute("PRAGMA trusted_schema = OFF").await?;
        if let Some(f) = hooks.before_vacuum.take() {
            f();
        }
        let vacuum_res = sqlx::query("VACUUM INTO ?")
            .bind(staged_fd_path.to_string_lossy().as_ref())
            .execute(&mut orig)
            .await;
        // Always await `orig.close()` before exiting or dropping `staging` so
        // SQLx's SQLite worker thread has completely finished with `staged_fd_path`.
        let close_res = orig.close().await;
        vacuum_res?;
        close_res?;

        if cancelled.load(Ordering::Acquire) {
            return Ok(());
        }

        // Verify the snapshot through `sole_writer::ReadOnlyDatabase` (`read_only(true)` +
        // `PRAGMA query_only = ON`) with `PRAGMA trusted_schema = OFF`.
        let copy = ReadOnlyDatabase::open(&staged_fd_path, 1).await?;
        let check_res: std::result::Result<String, sqlx::Error> = async {
            let mut conn = copy.readers().acquire().await?;
            sqlx::query("PRAGMA trusted_schema = OFF")
                .execute(&mut *conn)
                .await?;
            let row = sqlx::query("PRAGMA integrity_check")
                .fetch_one(&mut *conn)
                .await?;
            Ok(row.get(0))
        }
        .await;
        copy.close().await;
        let check = check_res?;
        ensure!(
            check == "ok",
            "Queue snapshot failed SQLite integrity check"
        );

        if cancelled.load(Ordering::Acquire) {
            return Ok(());
        }

        let finalize_staging = Arc::clone(&staging);
        let finalize_cancelled = Arc::clone(&cancelled);
        tokio::task::spawn_blocking(move || -> Result<()> {
            let staged_name = c"snapshot.sqlite3";
            // SAFETY: `finalize_staging.staging_dir_fd` is a verified owned directory fd and `staged_name` is static CStr.
            let raw_file_fd = unsafe {
                libc::openat(
                    finalize_staging.staging_dir_fd.as_raw_fd(),
                    staged_name.as_ptr(),
                    libc::O_RDONLY | libc::O_NOFOLLOW | libc::O_CLOEXEC,
                )
            };
            if raw_file_fd < 0 {
                return Err(std::io::Error::last_os_error())
                    .context("opening staged backup snapshot via verified directory fd");
            }
            // SAFETY: `raw_file_fd` is a freshly opened owned file descriptor.
            let file_fd = unsafe { OwnedFd::from_raw_fd(raw_file_fd) };
            let st = fstat_fd(file_fd.as_fd()).context("stat staged backup snapshot")?;
            ensure!(
                (st.st_mode & libc::S_IFMT) == libc::S_IFREG,
                "staged backup snapshot is not a regular file"
            );
            // SAFETY: `file_fd` is a verified regular-file descriptor.
            if unsafe { libc::fchmod(file_fd.as_raw_fd(), 0o600) } != 0 {
                return Err(std::io::Error::last_os_error())
                    .context("setting mode 0600 on staged backup snapshot fd");
            }
            drop(file_fd);

            if finalize_cancelled.load(Ordering::Acquire) {
                return Ok(());
            }

            // SAFETY: both directory fds and C strings are valid for the duration of `renameat`.
            if unsafe {
                libc::renameat(
                    finalize_staging.staging_dir_fd.as_raw_fd(),
                    staged_name.as_ptr(),
                    finalize_staging.dest_parent_fd.as_raw_fd(),
                    dest_file_name.as_ptr(),
                )
            } != 0
            {
                return Err(std::io::Error::last_os_error())
                    .context("atomically publishing backup snapshot via renameat");
            }
            Ok(())
        })
        .await
        .context("backup finalize task panicked")??;
        Ok(())
    }
    .await;

    // Clean up the staging directory through the verified descriptors on a blocking
    // thread after all SQLite workers have finished, reporting both errors if
    // snapshot creation and cleanup both fail while keeping the snapshot error
    // as the primary cause.
    let cleanup_res = staging.close_async().await;
    match (res, cleanup_res) {
        (Err(err), Err(cleanup_err)) => Err(err.context(format!(
            "backup staging cleanup also failed: {cleanup_err:#}"
        ))),
        (Err(err), Ok(())) => Err(err),
        (Ok(()), Err(cleanup_err)) => Err(cleanup_err),
        (Ok(()), Ok(())) => Ok(()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use sqlx::sqlite::SqliteConnectOptions;
    use std::os::unix::fs::PermissionsExt;

    fn private_tempdir() -> tempfile::TempDir {
        tempfile::Builder::new()
            .permissions(std::fs::Permissions::from_mode(0o700))
            .tempdir()
            .unwrap()
    }

    // Exercise the full production walk unless the environment supplies an
    // untrusted ancestor (e.g. an unmapped root or a non-sticky shared TMPDIR).
    // The anchor itself and everything below it still undergo verification.
    fn test_hooks_for_tempdir(tempdir: &Path) -> SnapshotHooks {
        // SAFETY: `geteuid` has no preconditions and never fails.
        let euid = unsafe { libc::geteuid() };
        let needs_anchor = tempdir.ancestors().skip(1).any(|ancestor| {
            use std::os::unix::fs::MetadataExt;
            let meta = std::fs::metadata(ancestor).unwrap();
            let shared = meta.mode() & 0o022 != 0 && meta.mode() & libc::S_ISVTX == 0;
            (meta.uid() != euid && meta.uid() != 0) || shared
        });
        SnapshotHooks {
            trusted_anchor: needs_anchor.then(|| tempdir.to_path_buf()),
            ..Default::default()
        }
    }

    #[test]
    fn shared_ancestor_above_private_parent_requires_anchor() {
        let shared = private_tempdir();
        // Use 0o0777 (world/group-writable, non-sticky) without setgid (0o2000),
        // which fails with EPERM inside user-namespace Nix build sandboxes.
        std::fs::set_permissions(shared.path(), std::fs::Permissions::from_mode(0o0777)).unwrap();
        let mut builder = tempfile::Builder::new();
        builder.permissions(std::fs::Permissions::from_mode(0o700));
        let parent = builder.tempdir_in(shared.path()).unwrap();
        let dir = builder.tempdir_in(parent.path()).unwrap();
        assert_eq!(
            test_hooks_for_tempdir(dir.path()).trusted_anchor.as_deref(),
            Some(dir.path())
        );
    }

    async fn snapshot_in_test_dir(tempdir: &Path, src: &Path, dst: &Path) -> Result<()> {
        let hooks = test_hooks_for_tempdir(tempdir);
        if hooks.trusted_anchor.is_none() {
            snapshot(src, dst).await
        } else {
            snapshot_with_hooks(src, dst, hooks).await
        }
    }

    #[tokio::test]
    async fn snapshot_produces_valid_mode_600_sqlite_copy() {
        // Use a private 0700 test root so this test also runs cleanly under a
        // permissive umask (0002) while verifying that `snapshot` itself creates
        // missing nested parents with mode 0700 and the published copy with 0600.
        let dir = private_tempdir();
        let src = dir.path().join("runs.sqlite3");
        let nested_parent = dir.path().join("backups/nested");
        let dst = nested_parent.join("runs.sqlite3");

        let mut conn = SqliteConnectOptions::new()
            .filename(&src)
            .create_if_missing(true)
            .connect()
            .await
            .unwrap();
        conn.execute("CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT); INSERT INTO items VALUES (1, 'orderup');")
            .await
            .unwrap();
        conn.close().await.unwrap();

        snapshot_in_test_dir(dir.path(), &src, &dst).await.unwrap();
        assert_eq!(
            std::fs::metadata(dir.path().join("backups"))
                .unwrap()
                .permissions()
                .mode()
                & 0o777,
            0o700
        );
        assert_eq!(
            std::fs::metadata(&nested_parent)
                .unwrap()
                .permissions()
                .mode()
                & 0o777,
            0o700
        );
        let mode = std::fs::metadata(&dst).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o600);

        let mut copy = SqliteConnectOptions::new()
            .filename(&dst)
            .read_only(true)
            .connect()
            .await
            .unwrap();
        let name: String = sqlx::query_scalar("SELECT name FROM items WHERE id = 1")
            .fetch_one(&mut copy)
            .await
            .unwrap();
        assert_eq!(name, "orderup");
    }

    #[tokio::test]
    async fn concurrent_snapshots_do_not_collide_or_leave_staging_dirs() {
        let dir = private_tempdir();
        let src = dir.path().join("runs.sqlite3");
        let backups = dir.path().join("backups");
        let dst = backups.join("runs.sqlite3");

        let mut conn = SqliteConnectOptions::new()
            .filename(&src)
            .create_if_missing(true)
            .connect()
            .await
            .unwrap();
        conn.execute("CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT); INSERT INTO items VALUES (1, 'concurrent');")
            .await
            .unwrap();
        conn.close().await.unwrap();

        let (a, b) = tokio::join!(
            snapshot_in_test_dir(dir.path(), &src, &dst),
            snapshot_in_test_dir(dir.path(), &src, &dst)
        );
        a.unwrap();
        b.unwrap();

        assert_eq!(
            std::fs::metadata(&backups).unwrap().permissions().mode() & 0o777,
            0o700
        );
        let mode = std::fs::metadata(&dst).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o600);
        let entries: Vec<_> = std::fs::read_dir(&backups)
            .unwrap()
            .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
            .collect();
        assert_eq!(entries, vec!["runs.sqlite3".to_owned()]);

        let mut copy = SqliteConnectOptions::new()
            .filename(&dst)
            .read_only(true)
            .connect()
            .await
            .unwrap();
        let name: String = sqlx::query_scalar("SELECT name FROM items WHERE id = 1")
            .fetch_one(&mut copy)
            .await
            .unwrap();
        assert_eq!(name, "concurrent");
    }

    #[test]
    fn snapshot_enforces_0700_parents_and_0600_file_under_permissive_umask() {
        let exe = std::env::current_exe().unwrap();
        let output = std::process::Command::new("sh")
            .args([
                "-c",
                "umask 0002 && exec \"$1\" --exact backup::tests::snapshot_produces_valid_mode_600_sqlite_copy",
                "_",
            ])
            .arg(&exe)
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "subprocess under umask 0002 failed:\nstdout: {}\nstderr: {}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr),
        );
    }

    #[tokio::test]
    async fn snapshot_rejects_untrusted_group_writable_parent_without_sticky_bit() {
        let dir = private_tempdir();
        let src = dir.path().join("runs.sqlite3");
        let shared_parent = dir.path().join("shared");
        std::fs::create_dir(&shared_parent).unwrap();
        std::fs::set_permissions(&shared_parent, std::fs::Permissions::from_mode(0o770)).unwrap();

        let mut conn = SqliteConnectOptions::new()
            .filename(&src)
            .create_if_missing(true)
            .connect()
            .await
            .unwrap();
        conn.execute("CREATE TABLE items (id INTEGER PRIMARY KEY);")
            .await
            .unwrap();
        conn.close().await.unwrap();

        let err = snapshot_in_test_dir(dir.path(), &src, &shared_parent.join("runs.sqlite3"))
            .await
            .expect_err("group-writable non-sticky parent must be rejected");
        assert!(
            err.to_string().contains(&format!(
                "untrusted destination directory {} (uid=",
                shared_parent.display()
            )),
            "unexpected error: {err:#}"
        );
    }

    #[tokio::test]
    async fn snapshot_rejects_untrusted_group_writable_ancestor_without_sticky_bit() {
        use std::os::unix::fs::DirBuilderExt;

        let dir = private_tempdir();
        let src = dir.path().join("runs.sqlite3");
        let untrusted_ancestor = dir.path().join("shared-ancestor");
        let private_child = untrusted_ancestor.join("private-backups");
        std::fs::create_dir(&untrusted_ancestor).unwrap();
        std::fs::set_permissions(&untrusted_ancestor, std::fs::Permissions::from_mode(0o770))
            .unwrap();
        std::fs::DirBuilder::new()
            .mode(0o700)
            .create(&private_child)
            .unwrap();

        let mut conn = SqliteConnectOptions::new()
            .filename(&src)
            .create_if_missing(true)
            .connect()
            .await
            .unwrap();
        conn.execute("CREATE TABLE items (id INTEGER PRIMARY KEY);")
            .await
            .unwrap();
        conn.close().await.unwrap();

        let err = snapshot_in_test_dir(dir.path(), &src, &private_child.join("runs.sqlite3"))
            .await
            .expect_err("group-writable non-sticky ancestor must be rejected");
        assert!(
            err.to_string().contains(&format!(
                "untrusted destination directory {} (uid=",
                untrusted_ancestor.display()
            )),
            "unexpected error: {err:#}"
        );
    }

    #[tokio::test]
    async fn snapshot_stays_anchored_to_original_dir_when_ancestor_renamed() {
        use std::os::unix::fs::DirBuilderExt;

        let dir = private_tempdir();
        let src = dir.path().join("runs.sqlite3");
        let ancestor = dir.path().join("ancestor");
        let moved_ancestor = dir.path().join("moved-ancestor");
        let orig_backups = ancestor.join("backups");
        let moved_backups = moved_ancestor.join("backups");
        std::fs::DirBuilder::new()
            .recursive(true)
            .mode(0o700)
            .create(&orig_backups)
            .unwrap();

        let mut conn = SqliteConnectOptions::new()
            .filename(&src)
            .create_if_missing(true)
            .connect()
            .await
            .unwrap();
        conn.execute("CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT); INSERT INTO items VALUES (1, 'anchored');")
            .await
            .unwrap();
        conn.close().await.unwrap();

        let ancestor_hook = ancestor.clone();
        let moved_hook = moved_ancestor.clone();
        let decoy_backups = orig_backups.clone();
        snapshot_with_hooks(
            &src,
            &orig_backups.join("runs.sqlite3"),
            SnapshotHooks {
                after_open: Some(Box::new(move || {
                    std::fs::rename(&ancestor_hook, &moved_hook).unwrap();
                    std::fs::DirBuilder::new()
                        .recursive(true)
                        .mode(0o700)
                        .create(&decoy_backups)
                        .unwrap();
                })),
                ..test_hooks_for_tempdir(dir.path())
            },
        )
        .await
        .unwrap();

        // Snapshot and cleanup must stay inside the original (now moved) directory.
        let moved_dst = moved_backups.join("runs.sqlite3");
        assert_eq!(
            std::fs::metadata(&moved_dst).unwrap().permissions().mode() & 0o777,
            0o600
        );
        let moved_entries: Vec<_> = std::fs::read_dir(&moved_backups)
            .unwrap()
            .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
            .collect();
        assert_eq!(moved_entries, vec!["runs.sqlite3".to_owned()]);

        // The decoy directory placed at the original path must remain completely untouched.
        assert_eq!(std::fs::read_dir(&orig_backups).unwrap().count(), 0);

        let mut copy = SqliteConnectOptions::new()
            .filename(&moved_dst)
            .read_only(true)
            .connect()
            .await
            .unwrap();
        let name: String = sqlx::query_scalar("SELECT name FROM items WHERE id = 1")
            .fetch_one(&mut copy)
            .await
            .unwrap();
        assert_eq!(name, "anchored");
    }

    #[tokio::test]
    async fn snapshot_rejects_symlinked_destination_and_leaves_target_untouched() {
        use std::os::unix::fs::DirBuilderExt;

        let dir = private_tempdir();
        let src = dir.path().join("runs.sqlite3");
        let real_target = dir.path().join("trusted-target");
        std::fs::DirBuilder::new()
            .mode(0o700)
            .create(&real_target)
            .unwrap();
        let sentinel = real_target.join("runs.sqlite3");
        std::fs::write(&sentinel, b"do-not-overwrite").unwrap();

        let symlink_parent = dir.path().join("redirected-parent");
        std::os::unix::fs::symlink(&real_target, &symlink_parent).unwrap();

        let mut conn = SqliteConnectOptions::new()
            .filename(&src)
            .create_if_missing(true)
            .connect()
            .await
            .unwrap();
        conn.execute("CREATE TABLE items (id INTEGER PRIMARY KEY);")
            .await
            .unwrap();
        conn.close().await.unwrap();

        // Direct symlinked parent must be rejected without touching the sentinel file.
        let err = snapshot_in_test_dir(dir.path(), &src, &symlink_parent.join("runs.sqlite3"))
            .await
            .expect_err("symlinked destination parent must be rejected");
        assert!(
            err.to_string().contains("symlink"),
            "unexpected error: {err:#}"
        );
        assert_eq!(std::fs::read(&sentinel).unwrap(), b"do-not-overwrite");

        // Intermediate symlinked ancestor with missing tail must be rejected without creating dirs.
        let err = snapshot_in_test_dir(
            dir.path(),
            &src,
            &symlink_parent.join("nested/runs.sqlite3"),
        )
        .await
        .expect_err("symlinked destination ancestor must be rejected");
        assert!(
            err.to_string().contains("symlink"),
            "unexpected error: {err:#}"
        );
        assert!(
            !real_target.join("nested").exists(),
            "missing child directory must never be created through a symlink"
        );
        assert_eq!(std::fs::read(&sentinel).unwrap(), b"do-not-overwrite");
    }

    #[tokio::test]
    async fn snapshot_cancellation_keeps_staging_alive_during_inflight_vacuum_and_cleans_up() {
        use std::os::unix::fs::DirBuilderExt;

        let dir = private_tempdir();
        let src = dir.path().join("runs.sqlite3");
        let backups = dir.path().join("backups");
        std::fs::DirBuilder::new()
            .mode(0o700)
            .create(&backups)
            .unwrap();

        let mut locker = SqliteConnectOptions::new()
            .filename(&src)
            .create_if_missing(true)
            .connect()
            .await
            .unwrap();
        locker
            .execute("PRAGMA journal_mode = DELETE")
            .await
            .unwrap();
        locker
            .execute("CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT); INSERT INTO items VALUES (1, 'locked');")
            .await
            .unwrap();
        // Hold an EXCLUSIVE lock on `src` so `VACUUM INTO` genuinely blocks on
        // SQLx's SQLite worker thread until we release the lock.
        locker.execute("BEGIN EXCLUSIVE").await.unwrap();

        let (vacuum_tx, vacuum_rx) = tokio::sync::oneshot::channel::<()>();
        let (done_tx, mut done_rx) = tokio::sync::oneshot::channel::<()>();
        let dst = backups.join("runs.sqlite3");

        {
            let mut fut = Box::pin(snapshot_with_hooks(
                &src,
                &dst,
                SnapshotHooks {
                    before_vacuum: Some(Box::new(move || {
                        let _ = vacuum_tx.send(());
                    })),
                    on_exit: Some(Box::new(move || {
                        let _ = done_tx.send(());
                    })),
                    ..test_hooks_for_tempdir(dir.path())
                },
            ));
            // Wait until the worker is right at `VACUUM INTO`, then give SQLx's
            // SQLite worker thread time to submit and block on the EXCLUSIVE lock.
            tokio::select! {
                res = &mut fut => panic!("snapshot unexpectedly completed while src held EXCLUSIVE lock: {res:?}"),
                _ = vacuum_rx => {}
            }
            tokio::select! {
                res = &mut fut => panic!("snapshot unexpectedly completed while src held EXCLUSIVE lock: {res:?}"),
                _ = tokio::time::sleep(std::time::Duration::from_millis(50)) => {}
            }
            // Drop `fut` while `VACUUM INTO` is still blocked in SQLite.
        }

        // The worker must still be running and keeping the staging directory + fd
        // alive until SQLx's SQLite worker returns from `VACUUM INTO`.
        assert!(
            done_rx.try_recv().is_err(),
            "snapshot worker must not exit while VACUUM INTO is still blocked"
        );
        let entries_while_blocked: Vec<_> = std::fs::read_dir(&backups)
            .unwrap()
            .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
            .collect();
        assert_eq!(
            entries_while_blocked.len(),
            1,
            "staging directory must stay alive while SQLite worker holds its path: {entries_while_blocked:?}"
        );
        assert!(
            entries_while_blocked[0].starts_with(".order-up-backup-"),
            "unexpected entry while blocked: {entries_while_blocked:?}"
        );

        // Release the lock so `VACUUM INTO` finishes cleanly on SQLx's worker thread;
        // the cancelled worker must skip publishing and clean up staging.
        locker.execute("ROLLBACK").await.unwrap();
        locker.close().await.unwrap();

        tokio::time::timeout(std::time::Duration::from_secs(5), done_rx)
            .await
            .expect("worker should finish once SQLite lock releases")
            .expect("worker exit notifier should fire");

        assert!(
            !dst.exists(),
            "cancelled snapshot must not publish destination file"
        );
        assert_eq!(
            std::fs::read_dir(&backups).unwrap().count(),
            0,
            "cancelled snapshot must leave zero staging entries after SQLite worker exits"
        );
    }

    #[test]
    fn anchored_helper_rejects_untrusted_anchor_and_paths_outside_anchor() {
        let dir = private_tempdir();
        let outside = private_tempdir();

        let err = open_or_create_verified_trusted_dir_from_anchor(dir.path(), outside.path())
            .expect_err("destination outside anchor must be rejected");
        assert!(err.to_string().contains("not a prefix"), "{err:#}");

        let shared_anchor = dir.path().join("shared-anchor");
        std::fs::create_dir(&shared_anchor).unwrap();
        std::fs::set_permissions(&shared_anchor, std::fs::Permissions::from_mode(0o770)).unwrap();
        let err = open_or_create_verified_trusted_dir_from_anchor(
            &shared_anchor,
            &shared_anchor.join("child"),
        )
        .expect_err("group-writable non-sticky anchor must be rejected");
        assert!(
            err.to_string().contains("untrusted destination directory"),
            "{err:#}"
        );
    }
}
