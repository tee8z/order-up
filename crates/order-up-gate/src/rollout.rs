//! Cross-process admission for standalone PR checks and controller restarts.
//!
//! Each check opens its own file description. Never unlink or truncate the
//! lock file. A new controller must see the same inode during health checks.

use std::fs::{File, OpenOptions, TryLockError};
use std::io;
use std::os::unix::fs::OpenOptionsExt;
use std::path::Path;

#[derive(Debug)]
#[must_use = "hold through verifier cleanup or through switchover and recovery"]
pub struct RolloutGuard(File);

impl RolloutGuard {
    /// Shared by independent checks, including superseded tasks still unwinding.
    pub fn verification(home: &Path) -> io::Result<Option<Self>> {
        Self::acquire(home, File::try_lock_shared)
    }

    /// Exclusive only for the final idle check and live change, never the build.
    pub fn switchover(home: &Path) -> io::Result<Option<Self>> {
        Self::acquire(home, File::try_lock)
    }

    fn acquire(
        home: &Path,
        lock: fn(&File) -> Result<(), TryLockError>,
    ) -> io::Result<Option<Self>> {
        // The deployer and local server share the service user's home, even
        // with separate controller --config, --db or deployer --state-dir.
        let state = home.join(".local/state/order-up-autodeploy");
        std::fs::create_dir_all(&state)?;
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .mode(0o600)
            .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
            .open(state.join("pr-verification.lock"))?;
        if !file.metadata()?.is_file() {
            return Err(io::Error::other("invalid PR verification lock"));
        }
        match lock(&file) {
            Ok(()) => Ok(Some(Self(file))),
            Err(TryLockError::WouldBlock) => Ok(None),
            Err(TryLockError::Error(err)) => Err(err),
        }
    }
}

impl Drop for RolloutGuard {
    fn drop(&mut self) {
        // A concurrent fork can retain the file description until exec.
        let _ = self.0.unlock();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rollout_waits_for_last_verifier_including_cancelled_cleanup() {
        let dir = tempfile::tempdir().unwrap();
        let state = dir.path();
        let old = RolloutGuard::verification(state).unwrap().unwrap();
        let replacement = RolloutGuard::verification(state).unwrap().unwrap();
        drop(replacement);
        assert!(RolloutGuard::switchover(state).unwrap().is_none());
        drop(old);
        let switch = RolloutGuard::switchover(state).unwrap().unwrap();
        assert!(RolloutGuard::verification(state).unwrap().is_none());
        assert!(RolloutGuard::switchover(state).unwrap().is_none());
        drop(switch);
        assert!(RolloutGuard::verification(state).unwrap().is_some());
    }

    #[test]
    fn rollout_unavailable_lock_is_never_idle() {
        let dir = tempfile::tempdir().unwrap();
        let state = dir.path();
        std::fs::create_dir_all(
            state.join(".local/state/order-up-autodeploy/pr-verification.lock"),
        )
        .unwrap();
        assert!(RolloutGuard::switchover(state).is_err());
        assert!(RolloutGuard::verification(state).is_err());
    }
}
