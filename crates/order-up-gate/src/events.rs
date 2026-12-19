//! Arm before inspecting state. Notifications are hints, never proof of exit,
//! successful publication, or available capacity.
use std::{path::Path, process::Child, time::Duration};

#[cfg(target_os = "linux")]
use rustix::{
    event::{PollFd, PollFlags, poll},
    fd::OwnedFd,
    fs::inotify::{self, CreateFlags, WatchFlags},
    process::{Pid, PidfdFlags, pidfd_open},
};

#[derive(Default)]
pub(crate) struct Events {
    #[cfg(target_os = "linux")]
    process: Vec<OwnedFd>,
    #[cfg(target_os = "linux")]
    changes: Option<OwnedFd>,
}

impl Events {
    pub(crate) fn child(child: &Child) -> Self {
        Self::processes([child.id()])
    }

    pub(crate) fn processes(pids: impl IntoIterator<Item = u32>) -> Self {
        #[cfg(target_os = "linux")]
        {
            let process = pids
                .into_iter()
                .map(|pid| pidfd_open(Pid::from_raw(pid as i32)?, PidfdFlags::empty()).ok())
                .collect::<Option<Vec<_>>>()
                .unwrap_or_default();
            Self {
                process,
                changes: None,
            }
        }
        #[cfg(not(target_os = "linux"))]
        {
            let _ = pids;
            Self::default()
        }
    }

    pub(crate) fn watch(&mut self, path: &Path) {
        #[cfg(target_os = "linux")]
        {
            let Ok(fd) = inotify::init(CreateFlags::CLOEXEC | CreateFlags::NONBLOCK) else {
                return;
            };
            let flags = if path.is_dir() {
                WatchFlags::DELETE
                    | WatchFlags::MOVED_TO
                    | WatchFlags::MOVED_FROM
                    | WatchFlags::CREATE
            } else {
                WatchFlags::MODIFY | WatchFlags::DELETE_SELF
            };
            if inotify::add_watch(&fd, path, flags).is_ok() {
                self.changes = Some(fd);
            }
        }
        #[cfg(not(target_os = "linux"))]
        let _ = path;
    }

    /// Bound the wait by the next watchdog or reconciliation deadline.
    pub(crate) fn wait(&self, limit: Duration) {
        #[cfg(target_os = "linux")]
        {
            let mut fds: Vec<_> = self
                .process
                .iter()
                .chain(&self.changes)
                .map(|fd| PollFd::new(fd, PollFlags::IN))
                .collect();
            if !fds.is_empty()
                && let Ok(timeout) = limit.try_into()
            {
                match poll(&mut fds, Some(&timeout)) {
                    Ok(0) | Err(rustix::io::Errno::INTR) => return,
                    Ok(_) => {
                        if let Some(fd) = &self.changes {
                            let _ = rustix::io::read(fd, &mut [0_u8; 4096]);
                        }
                        return;
                    }
                    Err(_) => {}
                }
            }
        }
        std::thread::sleep(limit.min(Duration::from_millis(100)));
    }
}

/// Wait until a child exits or the caller needs to recheck its deadline.
/// The owner still reaps the child and verifies the exit status.
pub fn wait_for_child_exit(pids: impl IntoIterator<Item = u32>, limit: Duration) {
    Events::processes(pids).wait(limit);
}

#[cfg(all(test, target_os = "linux"))]
mod tests {
    use super::*;
    use std::time::Instant;

    #[test]
    fn publication_between_inspection_and_wait_is_buffered() {
        let dir = tempfile::tempdir().unwrap();
        let mut events = Events::default();
        events.watch(dir.path());
        assert!(events.changes.is_some());
        std::fs::write(dir.path().join("job.json"), b"{}").unwrap();
        let start = Instant::now();
        events.wait(Duration::from_secs(5));
        assert!(start.elapsed() < Duration::from_secs(2));
    }
}
