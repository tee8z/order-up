//! Project registries can be updated in place, renamed over, or projected by
//! Kubernetes. Arm synchronously so the caller can read the file without a gap.
use std::{future::Future, path::Path};

#[cfg(target_os = "linux")]
pub fn arm(path: &Path) -> impl Future<Output = ()> + '_ {
    use rustix::fs::inotify::{self, CreateFlags, Reader, WatchFlags};
    use std::{mem::MaybeUninit, os::unix::ffi::OsStrExt};
    use tokio::io::unix::AsyncFd;

    let parent = path
        .parent()
        .filter(|dir| !dir.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    let name = path.file_name().map(OsStrExt::as_bytes);
    let watcher = inotify::init(CreateFlags::CLOEXEC | CreateFlags::NONBLOCK)
        .ok()
        .and_then(|fd| {
            let flags = WatchFlags::CLOSE_WRITE
                | WatchFlags::MOVED_TO
                | WatchFlags::CREATE
                | WatchFlags::DELETE
                | WatchFlags::MOVE_SELF
                | WatchFlags::DELETE_SELF;
            inotify::add_watch(&fd, parent, flags).ok()?;
            // SAFETY: The nonblocking inotify OwnedFd moves into AsyncFd.
            // We only borrow it to read events and never replace or close it.
            unsafe { AsyncFd::register_with_interest(fd, tokio::io::Interest::READABLE) }.ok()
        });
    async move {
        let Some(watcher) = watcher else {
            return std::future::pending().await;
        };
        let result = watcher
            .async_io(tokio::io::Interest::READABLE, |fd| {
                let mut buf = [MaybeUninit::uninit(); 4096];
                let mut reader = Reader::new(fd, &mut buf);
                loop {
                    let event = reader.next()?;
                    let file = event.file_name().map(|f| f.to_bytes());
                    if file.is_none() || file == name || file == Some(b"..data") {
                        return Ok(());
                    }
                }
            })
            .await;
        if result.is_err() {
            std::future::pending::<()>().await;
        }
    }
}

#[cfg(not(target_os = "linux"))]
pub fn arm(_: &Path) -> impl Future<Output = ()> {
    std::future::pending()
}

#[cfg(all(test, target_os = "linux"))]
#[tokio::test]
async fn publication_before_wait_wakes_registry_reader() {
    use std::{fs, time::Duration};
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("projects.toml");
    let changes = arm(&path);
    let tmp = dir.path().join("new");
    fs::write(&tmp, "new").unwrap();
    fs::rename(tmp, &path).unwrap();
    tokio::time::timeout(Duration::from_secs(2), changes)
        .await
        .unwrap();
}
