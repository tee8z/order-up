//! Sandboxed coding-account launcher (`order-up-cook-launch`).
//! Ports `nix/order-up-cook-run.py` to pure Rust with descriptor-pinned directory traversal
//! (`O_PATH | O_DIRECTORY | O_NOFOLLOW`), `memfd_create` virtual files, `RLIMIT_AS` enforcement
//! for patch collection, and Bubblewrap (`bwrap`) execution.

use std::collections::BTreeMap;
use std::ffi::CString;
use std::io::{self, Read};
use std::net::{Ipv4Addr, Shutdown, SocketAddr, TcpStream};
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::PermissionsExt;
use std::os::unix::io::{AsRawFd, FromRawFd, OwnedFd};
use std::os::unix::net::{UnixListener, UnixStream};
use std::os::unix::process::{CommandExt, ExitStatusExt};
use std::path::{Path, PathBuf};
use std::process::{Child, Command};
use std::sync::atomic::{AtomicI32, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use anyhow::{anyhow, bail, ensure, Context, Result};
use regex::Regex;
use serde::Deserialize;
use tempfile::TempDir;
use url::Url;
use uuid::Uuid;

pub const DEFAULT_HOME: &str = "/var/lib/order-up-cook/home";
pub const DEFAULT_WORK: &str = "/var/lib/order-up-cook/work";

const DIR_FLAGS: libc::c_int = libc::O_PATH | libc::O_DIRECTORY | libc::O_NOFOLLOW;
const SANDBOX_PROXY_DIR: &str = "/run/order-up-proxy";
const SANDBOX_PROXY_SOCKET: &str = "/run/order-up-proxy/proxy.sock";
const MAX_PROXY_CONNS: usize = 128;
const PROXY_THREAD_STACK_BYTES: usize = 128 * 1024;
const UPSTREAM_CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
const PROXY_IO_IDLE_TIMEOUT: Duration = Duration::from_secs(900);
const BRIDGE_SHUTDOWN_GRACE: Duration = Duration::from_secs(2);

static SUPERVISED_CHILD_PID: AtomicI32 = AtomicI32::new(0);

extern "C" fn forward_signal_to_child(sig: libc::c_int) {
    let pid = SUPERVISED_CHILD_PID.load(Ordering::Acquire);
    if pid > 0 {
        // SAFETY: `kill(2)` is async-signal-safe per POSIX.
        unsafe {
            libc::kill(pid, sig);
        }
    }
}

/// Shared host network namespace configuration for `opencode` (protected by host `nftables`
/// and Landlock; required so host Paseo can reach `opencode serve`'s ephemeral loopback port).
#[derive(Debug, Clone, PartialEq, Eq)]
struct SharedHostNetConfig {
    proxy_url: String,
}

impl SharedHostNetConfig {
    fn proxy_url(&self) -> &str {
        &self.proxy_url
    }
}

/// Isolated private network namespace configuration (`--unshare-all`, no `--share-net`).
/// Host launcher bridges a per-session Unix socket (mounted read-only) to the upstream loopback
/// Squid proxy, and `order-up-cook-ipc` scopes Landlock/FDs before in-sandbox `socat` exposes an
/// unprivileged loopback port and `exec`s the provider binary.
#[derive(Debug, Clone, PartialEq, Eq)]
struct PrivateNetProxyConfig {
    upstream_addr: SocketAddr,
    sandbox_port: u16,
    sandbox_proxy_url: String,
}

impl PrivateNetProxyConfig {
    fn parse(raw: &str) -> Result<Self> {
        let parsed = Url::parse(raw).with_context(|| format!("invalid proxy URL: {raw}"))?;
        ensure!(
            parsed.scheme() == "http",
            "unsupported proxy URL scheme: {}",
            parsed.scheme()
        );
        let host = parsed
            .host_str()
            .ok_or_else(|| anyhow!("proxy URL missing host: {raw}"))?;
        ensure!(
            matches!(host, "127.0.0.1" | "localhost"),
            "proxy URL must target IPv4 loopback: {raw}"
        );
        let upstream_port = parsed
            .port()
            .ok_or_else(|| anyhow!("proxy URL missing explicit port: {raw}"))?;
        ensure!(upstream_port > 0, "proxy URL port must be non-zero");
        let sandbox_port = sandbox_proxy_port(upstream_port);
        Ok(Self {
            upstream_addr: SocketAddr::from((Ipv4Addr::LOCALHOST, upstream_port)),
            sandbox_port,
            sandbox_proxy_url: format!("http://127.0.0.1:{sandbox_port}"),
        })
    }

    fn bind_bridge(&self) -> Result<PreparedProxyBridge> {
        PreparedProxyBridge::bind(self.upstream_addr)
    }

    fn sandbox_proxy_url(&self) -> &str {
        &self.sandbox_proxy_url
    }

    fn bootstrap_script(&self, socket_path: &str) -> String {
        private_net_bootstrap_script(self.sandbox_port, socket_path)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum NetworkMode {
    /// No network access (`--unshare-all`, no proxy); used for patch collection.
    Offline,
    /// Shared host network namespace (`--share-net`) for `opencode`.
    SharedHostNet(SharedHostNetConfig),
    /// Private network namespace (`--unshare-all`) with Unix-socket Squid proxy bridge.
    PrivateNetProxy(PrivateNetProxyConfig),
}

impl NetworkMode {
    fn for_adapter(adapter: &str, proxy: &str) -> Result<Self> {
        if adapter == "opencode" {
            Ok(Self::SharedHostNet(SharedHostNetConfig {
                proxy_url: proxy.to_owned(),
            }))
        } else {
            Ok(Self::PrivateNetProxy(PrivateNetProxyConfig::parse(proxy)?))
        }
    }
}

fn sandbox_proxy_port(upstream_port: u16) -> u16 {
    if upstream_port < 1024 {
        upstream_port + 10_000
    } else {
        upstream_port
    }
}

fn private_net_bootstrap_script(sandbox_port: u16, socket_path: &str) -> String {
    // Check `/proc/net/tcp` for our unprivileged loopback listener (state 0A = LISTEN)
    // without touching Squid. `max-children` matches `MAX_PROXY_CONNS` so a sandbox
    // process cannot fork-bomb `socat` past the host permit ceiling.
    format!(
        "socat TCP-LISTEN:{sandbox_port},bind=127.0.0.1,reuseaddr,fork,max-children={MAX_PROXY_CONNS} UNIX-CONNECT:{socket_path} </dev/null >/dev/null 2>&1 &\n\
         socat_pid=$!\n\
         ready=0\n\
         for ((i = 0; i < 200; i++)); do\n\
           case \"$(< /proc/net/tcp)\" in\n\
             *\":{sandbox_port:04X} 00000000:0000 0A \"*) ready=1; break ;;\n\
           esac\n\
           kill -0 \"$socat_pid\" 2>/dev/null || break\n\
           sleep 0.01\n\
         done\n\
         if [ \"$ready\" -ne 1 ]; then\n\
           echo \"order-up-cook: sandbox proxy bridge failed to start\" >&2\n\
           exit 1\n\
         fi\n\
         exec \"$@\""
    )
}

fn build_private_net_proxy_mount_args(proxy_dir_fd: libc::c_int) -> Vec<String> {
    // Mount `/run/order-up-proxy` read-only: on Linux `connect(2)` to a Unix domain socket
    // succeeds on a read-only mount while preventing writes/unlinks against host `/tmp`.
    vec![
        "--dir".into(),
        "/run".into(),
        "--ro-bind-fd".into(),
        proxy_dir_fd.to_string(),
        SANDBOX_PROXY_DIR.into(),
    ]
}

fn append_sandbox_exec_args(
    args: &mut Vec<String>,
    ipc_scope: &str,
    network_mode: &NetworkMode,
    binary: &str,
    arguments: &[String],
) {
    // Run `order-up-cook-ipc` BEFORE the private-net bootstrap so `socat` and its children
    // inherit `close_range(3, ~0, 0)`, `PR_SET_NO_NEW_PRIVS`, and Landlock scoping.
    args.push(ipc_scope.to_owned());
    if let NetworkMode::PrivateNetProxy(net) = network_mode {
        args.extend([
            "/bin/bash".into(),
            "-c".into(),
            net.bootstrap_script(SANDBOX_PROXY_SOCKET),
            "_".into(),
        ]);
    }
    args.push(binary.to_owned());
    args.extend(arguments.iter().cloned());
}

struct ConnPermit {
    active: Arc<AtomicUsize>,
}

impl ConnPermit {
    fn try_acquire(active: &Arc<AtomicUsize>) -> Option<Self> {
        let mut current = active.load(Ordering::Relaxed);
        loop {
            if current >= MAX_PROXY_CONNS {
                return None;
            }
            match active.compare_exchange_weak(
                current,
                current + 1,
                Ordering::AcqRel,
                Ordering::Relaxed,
            ) {
                Ok(_) => {
                    return Some(Self {
                        active: Arc::clone(active),
                    });
                }
                Err(next) => current = next,
            }
        }
    }
}

impl Drop for ConnPermit {
    fn drop(&mut self) {
        self.active.fetch_sub(1, Ordering::AcqRel);
    }
}

fn proxy_unix_to_tcp(mut unix_stream: UnixStream, upstream_addr: SocketAddr, _permit: ConnPermit) {
    let Ok(mut tcp_stream) = TcpStream::connect_timeout(&upstream_addr, UPSTREAM_CONNECT_TIMEOUT)
    else {
        return;
    };
    let _ = tcp_stream.set_nodelay(true);
    let _ = unix_stream.set_read_timeout(Some(PROXY_IO_IDLE_TIMEOUT));
    let _ = unix_stream.set_write_timeout(Some(PROXY_IO_IDLE_TIMEOUT));
    let _ = tcp_stream.set_read_timeout(Some(PROXY_IO_IDLE_TIMEOUT));
    let _ = tcp_stream.set_write_timeout(Some(PROXY_IO_IDLE_TIMEOUT));
    let (Ok(mut unix_reader), Ok(mut tcp_writer)) =
        (unix_stream.try_clone(), tcp_stream.try_clone())
    else {
        return;
    };
    let Ok(upload) = thread::Builder::new()
        .name("order-up-proxy-upload".into())
        .stack_size(PROXY_THREAD_STACK_BYTES)
        .spawn(move || {
            let _ = io::copy(&mut unix_reader, &mut tcp_writer);
            let _ = tcp_writer.shutdown(Shutdown::Write);
        })
    else {
        let _ = unix_stream.shutdown(Shutdown::Both);
        let _ = tcp_stream.shutdown(Shutdown::Both);
        return;
    };
    let _ = io::copy(&mut tcp_stream, &mut unix_stream);
    let _ = unix_stream.shutdown(Shutdown::Write);
    let _ = upload.join();
}

trait AcceptSource: Send + 'static {
    fn poll_fd(&self) -> libc::c_int;
    fn accept_next(&mut self) -> io::Result<UnixStream>;
}

impl AcceptSource for UnixListener {
    fn poll_fd(&self) -> libc::c_int {
        self.as_raw_fd()
    }

    fn accept_next(&mut self) -> io::Result<UnixStream> {
        self.accept().map(|(stream, _)| stream)
    }
}

fn is_transient_accept_error(err: &io::Error) -> bool {
    matches!(
        err.kind(),
        io::ErrorKind::Interrupted
            | io::ErrorKind::ConnectionAborted
            | io::ErrorKind::ConnectionReset
    )
}

fn create_cloexec_pipe() -> Result<(OwnedFd, OwnedFd)> {
    let mut fds = [-1 as libc::c_int; 2];
    // SAFETY: `pipe2` initializes both entries of `fds` with O_CLOEXEC | O_NONBLOCK.
    if unsafe { libc::pipe2(fds.as_mut_ptr(), libc::O_CLOEXEC | libc::O_NONBLOCK) } != 0 {
        return Err(io::Error::last_os_error()).context("create cloexec pipe");
    }
    // SAFETY: `pipe2` succeeded and returned two freshly owned file descriptors.
    let read_fd = unsafe { OwnedFd::from_raw_fd(fds[0]) };
    let write_fd = unsafe { OwnedFd::from_raw_fd(fds[1]) };
    Ok((read_fd, write_fd))
}

fn open_pidfd(pid: u32) -> Result<OwnedFd> {
    // SAFETY: `SYS_pidfd_open` returns a new O_CLOEXEC file descriptor for `pid` or -1 on error.
    let raw = unsafe { libc::syscall(libc::SYS_pidfd_open, pid as libc::pid_t, 0 as libc::c_uint) }
        as libc::c_int;
    if raw < 0 {
        return Err(io::Error::last_os_error()).with_context(|| format!("pidfd_open({pid})"));
    }
    // SAFETY: `raw` is a newly created owned pidfd descriptor.
    Ok(unsafe { OwnedFd::from_raw_fd(raw) })
}

fn signal_pipe_byte(fd: &OwnedFd) {
    let byte: u8 = 1;
    // SAFETY: writing one byte to a valid nonblocking pipe write end.
    unsafe {
        let _ = libc::write(fd.as_raw_fd(), (&byte as *const u8).cast(), 1);
    }
}

fn record_terminal_bridge_error(err_slot: &Mutex<Option<String>>, err_w: &OwnedFd, msg: String) {
    if let Ok(mut guard) = err_slot.lock() {
        if guard.is_none() {
            *guard = Some(msg);
        }
    }
    signal_pipe_byte(err_w);
}

fn start_bridge_with_source<S: AcceptSource>(
    dir: TempDir,
    mut source: S,
    upstream_addr: SocketAddr,
) -> Result<RunningProxyBridge> {
    let (stop_r, stop_w) = create_cloexec_pipe().context("create proxy bridge stop pipe")?;
    let (err_r, err_w) = create_cloexec_pipe().context("create proxy bridge error pipe")?;
    let err_slot: Arc<Mutex<Option<String>>> = Arc::new(Mutex::new(None));
    let thread_err_slot = Arc::clone(&err_slot);
    let active_conns = Arc::new(AtomicUsize::new(0));
    let accept_thread = thread::Builder::new()
        .name("order-up-proxy-bridge".into())
        .spawn(move || {
            // Own both `stop_r` and `err_w` inside this thread so every exit path closes them.
            let stop_r = stop_r;
            let err_w = err_w;
            let mut poll_fds = [
                libc::pollfd {
                    fd: source.poll_fd(),
                    events: libc::POLLIN,
                    revents: 0,
                },
                libc::pollfd {
                    fd: stop_r.as_raw_fd(),
                    events: libc::POLLIN,
                    revents: 0,
                },
            ];
            loop {
                // SAFETY: `poll_fds` points to two valid open file descriptors.
                let rc = unsafe { libc::poll(poll_fds.as_mut_ptr(), 2, -1) };
                if rc < 0 {
                    let err = io::Error::last_os_error();
                    if err.kind() == io::ErrorKind::Interrupted {
                        continue;
                    }
                    record_terminal_bridge_error(
                        &thread_err_slot,
                        &err_w,
                        format!("proxy listener poll failed: {err}"),
                    );
                    break;
                }
                if (poll_fds[1].revents & (libc::POLLIN | libc::POLLHUP | libc::POLLERR)) != 0 {
                    break;
                }
                if (poll_fds[0].revents & (libc::POLLERR | libc::POLLHUP | libc::POLLNVAL)) != 0
                    && (poll_fds[0].revents & libc::POLLIN) == 0
                {
                    record_terminal_bridge_error(
                        &thread_err_slot,
                        &err_w,
                        format!(
                            "proxy listener poll error (revents={:#x})",
                            poll_fds[0].revents
                        ),
                    );
                    break;
                }
                if (poll_fds[0].revents & libc::POLLIN) != 0 {
                    loop {
                        match source.accept_next() {
                            Ok(stream) => {
                                let _ = stream.set_nonblocking(false);
                                if let Some(permit) = ConnPermit::try_acquire(&active_conns) {
                                    let _ = thread::Builder::new()
                                        .name("order-up-proxy-conn".into())
                                        .stack_size(PROXY_THREAD_STACK_BYTES)
                                        .spawn(move || {
                                            proxy_unix_to_tcp(stream, upstream_addr, permit);
                                        });
                                }
                            }
                            Err(err) if err.kind() == io::ErrorKind::WouldBlock => break,
                            Err(err) if is_transient_accept_error(&err) => continue,
                            Err(err) => {
                                record_terminal_bridge_error(
                                    &thread_err_slot,
                                    &err_w,
                                    format!("proxy listener accept failed: {err}"),
                                );
                                return;
                            }
                        }
                    }
                }
            }
        })
        .context("spawn proxy bridge accept thread")?;

    Ok(RunningProxyBridge {
        _dir: dir,
        stop_w: Some(stop_w),
        err_r,
        err_slot,
        accept_thread: Some(accept_thread),
    })
}

/// Host-side Unix listener bound before `fork()` so the launcher remains single-threaded
/// across `spawn()` while the kernel already accepts connections on the bound socket.
struct PreparedProxyBridge {
    dir: TempDir,
    listener: UnixListener,
    upstream_addr: SocketAddr,
}

impl PreparedProxyBridge {
    fn bind(upstream_addr: SocketAddr) -> Result<Self> {
        let dir = tempfile::Builder::new()
            .prefix("ou-proxy-")
            .tempdir()
            .context("create proxy bridge temp dir")?;
        std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(0o700))
            .context("chmod proxy bridge temp dir")?;
        let sock_path = dir.path().join("proxy.sock");
        // Tighten umask around `bind(2)` so `proxy.sock` is never momentarily group-accessible
        // before `set_permissions(0o600)`.
        // SAFETY: `umask` is process-local and single-threaded here before `fork()`.
        let prev_umask = unsafe { libc::umask(0o077) };
        let bind_res = UnixListener::bind(&sock_path);
        // SAFETY: restore prior process umask unconditionally.
        unsafe {
            libc::umask(prev_umask);
        }
        let listener = bind_res.context("bind sandbox proxy bridge Unix socket")?;
        std::fs::set_permissions(&sock_path, std::fs::Permissions::from_mode(0o600))
            .context("chmod sandbox proxy bridge Unix socket")?;
        listener
            .set_nonblocking(true)
            .context("set proxy bridge listener nonblocking")?;
        Ok(Self {
            dir,
            listener,
            upstream_addr,
        })
    }

    fn dir_path(&self) -> &Path {
        self.dir.path()
    }

    fn start(self) -> Result<RunningProxyBridge> {
        start_bridge_with_source(self.dir, self.listener, self.upstream_addr)
    }
}

struct RunningProxyBridge {
    _dir: TempDir,
    stop_w: Option<OwnedFd>,
    err_r: OwnedFd,
    err_slot: Arc<Mutex<Option<String>>>,
    accept_thread: Option<JoinHandle<()>>,
}

impl RunningProxyBridge {
    fn err_fd(&self) -> libc::c_int {
        self.err_r.as_raw_fd()
    }

    fn take_error(&self) -> Option<String> {
        self.err_slot.lock().ok().and_then(|mut guard| guard.take())
    }

    fn stop(&mut self) {
        if let Some(fd) = self.stop_w.take() {
            signal_pipe_byte(&fd);
            drop(fd);
        }
        if let Some(handle) = self.accept_thread.take() {
            let _ = handle.join();
        }
    }
}

impl Drop for RunningProxyBridge {
    fn drop(&mut self) {
        self.stop();
    }
}

#[derive(Debug, PartialEq, Eq)]
struct ChildExitStatus {
    code: i32,
}

impl ChildExitStatus {
    fn terminate_process(self) -> ! {
        std::process::exit(self.code);
    }
}

#[derive(Debug, PartialEq, Eq)]
struct ChildSignalStatus {
    signal: i32,
}

impl ChildSignalStatus {
    fn terminate_process(self) -> ! {
        // SAFETY: propagate the child's terminating signal with default disposition.
        unsafe {
            libc::signal(self.signal, libc::SIG_DFL);
            libc::raise(self.signal);
        }
        std::process::exit(128 + self.signal);
    }
}

#[derive(Debug, PartialEq, Eq)]
struct BridgeFailure {
    detail: String,
}

impl BridgeFailure {
    fn terminate_process(self) -> ! {
        eprintln!(
            "order-up-cook: sandbox proxy bridge failed: {}",
            self.detail
        );
        std::process::exit(1);
    }
}

#[derive(Debug, PartialEq, Eq)]
enum SupervisedExit {
    Exited(ChildExitStatus),
    Signaled(ChildSignalStatus),
    BridgeFailed(BridgeFailure),
}

impl SupervisedExit {
    fn terminate_process(self) -> ! {
        match self {
            Self::Exited(exit) => exit.terminate_process(),
            Self::Signaled(sig) => sig.terminate_process(),
            Self::BridgeFailed(failure) => failure.terminate_process(),
        }
    }
}

fn abort_supervised_child(child: &mut Child, running_bridge: &mut RunningProxyBridge) {
    SUPERVISED_CHILD_PID.store(0, Ordering::Release);
    install_signal_forwarders(libc::SIG_DFL);
    let _ = child.kill();
    let _ = child.wait();
    running_bridge.stop();
}

fn wait_pidfd_bounded(pidfd: &OwnedFd, grace: Duration) -> bool {
    let deadline = Instant::now() + grace;
    loop {
        let now = Instant::now();
        if now >= deadline {
            return false;
        }
        let remaining = deadline.saturating_duration_since(now);
        let remaining_ms = remaining
            .as_millis()
            .saturating_add(u128::from(
                !remaining.subsec_nanos().is_multiple_of(1_000_000),
            ))
            .max(1)
            .min(i32::MAX as u128) as libc::c_int;
        let mut pfd = libc::pollfd {
            fd: pidfd.as_raw_fd(),
            events: libc::POLLIN,
            revents: 0,
        };
        // SAFETY: `pfd` references an owned valid pidfd.
        let rc = unsafe { libc::poll(&mut pfd, 1, remaining_ms) };
        if rc > 0 {
            return true;
        }
        if rc == 0 {
            return false;
        }
        if io::Error::last_os_error().kind() != io::ErrorKind::Interrupted {
            return false;
        }
    }
}

fn supervise_child_with_bridge(
    child: &mut Child,
    running_bridge: RunningProxyBridge,
    shutdown_grace: Duration,
) -> Result<SupervisedExit> {
    let pidfd = open_pidfd(child.id());
    supervise_child_with_pidfd(child, running_bridge, pidfd, shutdown_grace)
}

fn supervise_child_with_pidfd(
    child: &mut Child,
    mut running_bridge: RunningProxyBridge,
    pidfd: Result<OwnedFd>,
    shutdown_grace: Duration,
) -> Result<SupervisedExit> {
    let pidfd = match pidfd {
        Ok(fd) => fd,
        Err(err) => {
            abort_supervised_child(child, &mut running_bridge);
            drop(running_bridge);
            return Err(err);
        }
    };
    let mut poll_fds = [
        libc::pollfd {
            fd: pidfd.as_raw_fd(),
            events: libc::POLLIN,
            revents: 0,
        },
        libc::pollfd {
            fd: running_bridge.err_fd(),
            events: libc::POLLIN,
            revents: 0,
        },
    ];
    let bridge_failed = loop {
        poll_fds[0].revents = 0;
        poll_fds[1].revents = 0;
        // SAFETY: both descriptors are valid owned descriptors (`pidfd` and `err_r`).
        let rc = unsafe { libc::poll(poll_fds.as_mut_ptr(), 2, -1) };
        if rc < 0 {
            let err = io::Error::last_os_error();
            if err.kind() == io::ErrorKind::Interrupted {
                continue;
            }
            abort_supervised_child(child, &mut running_bridge);
            drop(running_bridge);
            return Err(err).context("poll supervised child and proxy bridge");
        }
        if (poll_fds[0].revents & (libc::POLLIN | libc::POLLHUP | libc::POLLERR)) != 0 {
            break None;
        }
        if (poll_fds[1].revents & (libc::POLLIN | libc::POLLHUP | libc::POLLERR)) != 0 {
            let msg = running_bridge
                .take_error()
                .unwrap_or_else(|| "proxy bridge exited unexpectedly".to_owned());
            break Some(msg);
        }
    };

    if let Some(detail) = bridge_failed {
        SUPERVISED_CHILD_PID.store(0, Ordering::Release);
        install_signal_forwarders(libc::SIG_DFL);
        // Bounded graceful shutdown of the live child, escalating to SIGKILL if needed.
        // SAFETY: sending SIGTERM to the still-unreaped direct child PID.
        unsafe {
            libc::kill(child.id() as libc::pid_t, libc::SIGTERM);
        }
        if !wait_pidfd_bounded(&pidfd, shutdown_grace) {
            let _ = child.kill();
        }
        let _ = child.wait();
        running_bridge.stop();
        drop(running_bridge);
        return Ok(SupervisedExit::BridgeFailed(BridgeFailure { detail }));
    }

    // Clear `SUPERVISED_CHILD_PID` and restore `SIG_DFL` *before* reaping the child so a
    // late signal cannot target a freshly recycled PID after `wait()` completes (`pidfd`
    // POLLIN already guarantees the child has exited).
    SUPERVISED_CHILD_PID.store(0, Ordering::Release);
    install_signal_forwarders(libc::SIG_DFL);
    let status = child.wait().context("wait for bwrap child")?;
    running_bridge.stop();
    drop(running_bridge);

    if let Some(code) = status.code() {
        Ok(SupervisedExit::Exited(ChildExitStatus { code }))
    } else if let Some(signal) = status.signal() {
        Ok(SupervisedExit::Signaled(ChildSignalStatus { signal }))
    } else {
        Ok(SupervisedExit::Exited(ChildExitStatus { code: 1 }))
    }
}

struct KeptFdGuard(Vec<libc::c_int>);

impl KeptFdGuard {
    fn new() -> Self {
        Self(Vec::new())
    }

    fn as_mut_vec(&mut self) -> &mut Vec<libc::c_int> {
        &mut self.0
    }

    fn as_slice(&self) -> &[libc::c_int] {
        &self.0
    }

    fn close_all(&mut self) {
        close_kept_fds(&self.0);
        self.0.clear();
    }
}

impl Drop for KeptFdGuard {
    fn drop(&mut self) {
        self.close_all();
    }
}

fn close_kept_fds(kept_fds: &[libc::c_int]) {
    for &fd in kept_fds {
        // SAFETY: each fd in `kept_fds` is uniquely owned by this launcher.
        unsafe { libc::close(fd) };
    }
}

fn install_signal_forwarders(handler: libc::sighandler_t) {
    for sig in [libc::SIGTERM, libc::SIGINT, libc::SIGHUP] {
        // SAFETY: zero-initialized `sigaction` with valid signal number and handler.
        let mut sa: libc::sigaction = unsafe { std::mem::zeroed() };
        sa.sa_sigaction = handler;
        sa.sa_flags = libc::SA_RESTART;
        // SAFETY: `sigemptyset` and `sigaction` on standard termination signals.
        unsafe {
            libc::sigemptyset(&mut sa.sa_mask);
            libc::sigaction(sig, &sa, std::ptr::null_mut());
        }
    }
}

fn run_supervised_bwrap(
    bwrap: &str,
    args: &[String],
    env: &BTreeMap<String, String>,
    kept_fds: &[libc::c_int],
    prepared_bridge: PreparedProxyBridge,
) -> Result<()> {
    // Block termination signals across `spawn()` so a signal cannot arrive before
    // `SUPERVISED_CHILD_PID` is published. The child restores `orig_mask` in `pre_exec`.
    // SAFETY: `sigset_t` initialization and `sigprocmask`.
    let orig_mask = unsafe {
        let mut block_set: libc::sigset_t = std::mem::zeroed();
        let mut orig: libc::sigset_t = std::mem::zeroed();
        libc::sigemptyset(&mut block_set);
        libc::sigaddset(&mut block_set, libc::SIGTERM);
        libc::sigaddset(&mut block_set, libc::SIGINT);
        libc::sigaddset(&mut block_set, libc::SIGHUP);
        if libc::sigprocmask(libc::SIG_BLOCK, &block_set, &mut orig) != 0 {
            close_kept_fds(kept_fds);
            return Err(io::Error::last_os_error()).context("block signals before bwrap spawn");
        }
        orig
    };

    let mut cmd = Command::new(bwrap);
    cmd.args(args).env_clear().envs(env);
    // SAFETY: `sigprocmask` is async-signal-safe and restores the caller's signal mask in the child.
    unsafe {
        cmd.pre_exec(move || {
            if libc::sigprocmask(libc::SIG_SETMASK, &orig_mask, std::ptr::null_mut()) != 0 {
                return Err(io::Error::last_os_error());
            }
            Ok(())
        });
    }

    let mut child = match cmd.spawn() {
        Ok(child) => child,
        Err(err) => {
            close_kept_fds(kept_fds);
            // SAFETY: restore original signal mask on spawn failure.
            unsafe {
                libc::sigprocmask(libc::SIG_SETMASK, &orig_mask, std::ptr::null_mut());
            }
            return Err(anyhow!("spawn {bwrap} failed: {err}"));
        }
    };

    // Child inherited all `kept_fds`; close parent copies immediately.
    close_kept_fds(kept_fds);

    SUPERVISED_CHILD_PID.store(child.id() as libc::pid_t, Ordering::Release);
    install_signal_forwarders(forward_signal_to_child as *const () as libc::sighandler_t);
    // SAFETY: unblock termination signals now that `SUPERVISED_CHILD_PID` and handlers are installed.
    unsafe {
        libc::sigprocmask(libc::SIG_SETMASK, &orig_mask, std::ptr::null_mut());
    }

    let running_bridge = match prepared_bridge.start() {
        Ok(bridge) => bridge,
        Err(err) => {
            SUPERVISED_CHILD_PID.store(0, Ordering::Release);
            install_signal_forwarders(libc::SIG_DFL);
            let _ = child.kill();
            let _ = child.wait();
            return Err(err);
        }
    };

    let outcome = supervise_child_with_bridge(&mut child, running_bridge, BRIDGE_SHUTDOWN_GRACE)?;
    outcome.terminate_process()
}

fn opencode_pw_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| Regex::new(r"^[A-Za-z0-9_-]{16,128}$").expect("valid regex"))
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LauncherConfig {
    pub operator: String,
    pub collect: String,
    pub collect_closure: String,
    pub providers_manifest: String,
    pub ipc_scope: String,
    pub bwrap: String,
    pub bash: String,
    pub env_bin: String,
    pub ca_bundle: String,
    pub tool_path: String,
    pub proxy: String,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ProviderSpec {
    pub adapter: String,
    pub binary: String,
    pub closure: String,
    pub managed_config: String,
    pub state_dir: String,
    pub credential_file: Option<String>,
}

struct PasswdInfo {
    uid: libc::uid_t,
    gid: libc::gid_t,
}

fn lookup_passwd(username: &str) -> Result<PasswdInfo> {
    let c_name = CString::new(username).context("invalid username")?;
    // SAFETY: single-threaded process before exec; getpwnam returns static struct pointer or null.
    let ptr = unsafe { libc::getpwnam(c_name.as_ptr()) };
    if ptr.is_null() {
        bail!("Unknown system account: {username}");
    }
    // SAFETY: ptr is non-null from getpwnam.
    let pw = unsafe { &*ptr };
    Ok(PasswdInfo {
        uid: pw.pw_uid,
        gid: pw.pw_gid,
    })
}

fn set_inheritable(fd: libc::c_int) -> Result<()> {
    // SAFETY: clears FD_CLOEXEC so bwrap inherits the descriptor across execve.
    let rc = unsafe { libc::fcntl(fd, libc::F_SETFD, 0) };
    ensure!(rc != -1, "fcntl(F_SETFD, 0) failed");
    Ok(())
}

/// Opens a directory component relative to `parent` (or absolute when `parent` is None)
/// with `O_PATH | O_DIRECTORY | O_NOFOLLOW` and checks ownership and write permission bits.
pub fn owned_directory(
    parent: Option<libc::c_int>,
    name: &Path,
    owner: libc::uid_t,
    writable: bool,
) -> Result<libc::c_int> {
    let c_name = CString::new(name.as_os_str().as_bytes())?;
    let dir_fd = parent.unwrap_or(libc::AT_FDCWD);
    // SAFETY: openat with O_PATH | O_DIRECTORY | O_NOFOLLOW never follows symlinks.
    let fd = unsafe { libc::openat(dir_fd, c_name.as_ptr(), DIR_FLAGS) };
    if fd < 0 {
        return Err(std::io::Error::last_os_error().into());
    }
    // SAFETY: libc::stat is a plain C struct; zero-initialization before fstat is valid.
    let mut info: libc::stat = unsafe { std::mem::zeroed() };
    // SAFETY: fstat on the valid open descriptor.
    if unsafe { libc::fstat(fd, &mut info) } != 0 {
        let err = std::io::Error::last_os_error();
        // SAFETY: fd is an owned open descriptor being released on error.
        unsafe { libc::close(fd) };
        return Err(err.into());
    }
    let mask = if writable { 0o002 } else { 0o022 };
    if info.st_uid != owner || (info.st_mode & mask) != 0 {
        // SAFETY: fd is an owned open descriptor being released on validation failure.
        unsafe { libc::close(fd) };
        bail!("Invalid ownership or permissions on the session checkout");
    }
    Ok(fd)
}

fn browser_channel(
    metadata_fd: libc::c_int,
    path: &Path,
    owner: libc::uid_t,
    kept_fds: &mut Vec<libc::c_int>,
) -> Result<Vec<String>> {
    match owned_directory(
        Some(metadata_fd),
        Path::new("order-up-browser"),
        owner,
        false,
    ) {
        Ok(channel) => {
            set_inheritable(channel)?;
            kept_fds.push(channel);
            Ok(vec![
                "--ro-bind-fd".to_owned(),
                channel.to_string(),
                path.join(".git")
                    .join("order-up-browser")
                    .to_string_lossy()
                    .into_owned(),
            ])
        }
        Err(err) => {
            if let Some(io_err) = err.downcast_ref::<std::io::Error>() {
                if io_err.kind() == std::io::ErrorKind::NotFound {
                    return Ok(Vec::new());
                }
            }
            Err(err)
        }
    }
}

/// Validates session checkout hierarchy under `work_root` and builds descriptor-pinned bwrap mount args.
pub fn workspace_mounts(
    work_root: &Path,
    path: &Path,
    owner: libc::uid_t,
    collect: bool,
    kept_fds: &mut Vec<libc::c_int>,
) -> Result<Vec<String>> {
    let relative = path
        .strip_prefix(work_root)
        .map_err(|_| anyhow!("Expected a kitchen session checkout"))?;
    let parts: Vec<&str> = relative
        .components()
        .map(|c| c.as_os_str().to_str())
        .collect::<Option<Vec<_>>>()
        .ok_or_else(|| anyhow!("Invalid kitchen session checkout"))?;
    ensure!(parts.len() == 4, "Expected a kitchen session checkout");
    let (run, attempt, role, session) = (parts[0], parts[1], parts[2], parts[3]);
    let run_uuid = Uuid::parse_str(run)
        .map(|u| u.hyphenated().to_string())
        .unwrap_or_default();
    let sess_uuid = Uuid::parse_str(session)
        .map(|u| u.hyphenated().to_string())
        .unwrap_or_default();
    ensure!(
        path == work_root.join(relative)
            && run_uuid == run
            && sess_uuid == session
            && matches!(attempt, "1" | "2" | "3")
            && matches!(role, "implement" | "review" | "second-review"),
        "Invalid kitchen session checkout"
    );
    if collect {
        ensure!(
            role == "implement",
            "Patch collection requires an implementation checkout"
        );
    }

    let c_work = CString::new(work_root.as_os_str().as_bytes())?;
    // SAFETY: open work root with O_PATH | O_DIRECTORY | O_NOFOLLOW.
    let mut fd = unsafe { libc::open(c_work.as_ptr(), DIR_FLAGS) };
    if fd < 0 {
        return Err(std::io::Error::last_os_error().into());
    }
    for (index, name) in parts.iter().enumerate() {
        let child = match owned_directory(Some(fd), Path::new(name), owner, index == 3) {
            Ok(c) => c,
            Err(err) => {
                // SAFETY: fd is an owned directory descriptor being closed on error.
                unsafe { libc::close(fd) };
                return Err(err);
            }
        };
        // SAFETY: fd is replaced by child and no longer referenced.
        unsafe { libc::close(fd) };
        fd = child;
    }
    let metadata = match owned_directory(Some(fd), Path::new(".git"), owner, false) {
        Ok(m) => m,
        Err(err) => {
            // SAFETY: fd is an owned directory descriptor being closed on error.
            unsafe { libc::close(fd) };
            return Err(err);
        }
    };
    set_inheritable(fd)?;
    set_inheritable(metadata)?;
    kept_fds.push(fd);
    kept_fds.push(metadata);

    let path_str = path.to_string_lossy().into_owned();
    let git_str = path.join(".git").to_string_lossy().into_owned();

    if collect {
        // Patch collection reads the finished implement checkout only.
        return Ok(vec![
            "--ro-bind-fd".to_owned(),
            fd.to_string(),
            path_str,
            "--ro-bind-fd".to_owned(),
            metadata.to_string(),
            git_str,
        ]);
    }

    // Implement sessions write the candidate directly. Review sessions get a
    // throwaway tmpfs overlay over the checkout: the coder's own workspace
    // sandbox needs a writable root (it creates protected mountpoints such as
    // `.agents` inside it), but nothing a reviewer writes reaches the host
    // checkout that the controller later gates and lands.
    let mut mounts = if role == "implement" {
        vec!["--bind-fd".to_owned(), fd.to_string(), path_str]
    } else {
        vec![
            "--overlay-src".to_owned(),
            format!("/proc/self/fd/{fd}"),
            "--tmp-overlay".to_owned(),
            path_str,
        ]
    };
    mounts.extend([
        "--overlay-src".to_owned(),
        format!("/proc/self/fd/{metadata}"),
        "--tmp-overlay".to_owned(),
        git_str,
    ]);
    if role != "implement" {
        mounts.extend(browser_channel(metadata, path, owner, kept_fds)?);
    }
    Ok(mounts)
}

fn ro_bind_text(
    name: &str,
    content: &str,
    dest: &str,
    kept_fds: &mut Vec<libc::c_int>,
) -> Result<Vec<String>> {
    let c_name = CString::new(name)?;
    // SAFETY: memfd_create(name, 0) creates an anonymous inheritable in-memory file.
    let fd = unsafe { libc::syscall(libc::SYS_memfd_create, c_name.as_ptr(), 0 as libc::c_uint) }
        as libc::c_int;
    if fd < 0 {
        return Err(std::io::Error::last_os_error().into());
    }
    let bytes = content.as_bytes();
    let mut written = 0usize;
    while written < bytes.len() {
        // SAFETY: writing to freshly created memfd.
        let n = unsafe { libc::write(fd, bytes[written..].as_ptr().cast(), bytes.len() - written) };
        if n < 0 {
            let err = std::io::Error::last_os_error();
            // SAFETY: fd is an owned memfd being closed on write error.
            unsafe { libc::close(fd) };
            return Err(err.into());
        }
        written += n as usize;
    }
    // SAFETY: rewind memfd to start so bwrap reads from byte 0.
    if unsafe { libc::lseek(fd, 0, libc::SEEK_SET) } < 0 {
        let err = std::io::Error::last_os_error();
        // SAFETY: fd is an owned memfd being closed on lseek error.
        unsafe { libc::close(fd) };
        return Err(err.into());
    }
    set_inheritable(fd)?;
    kept_fds.push(fd);
    Ok(vec![
        "--ro-bind-data".to_owned(),
        fd.to_string(),
        dest.to_owned(),
    ])
}

fn account_file(name: &str, content: &str, kept_fds: &mut Vec<libc::c_int>) -> Result<Vec<String>> {
    ro_bind_text(name, content, &format!("/etc/{name}"), kept_fds)
}

fn secret_file(home: &Path, filename: &str, label: &str) -> Result<Option<String>> {
    if filename.is_empty() || filename.contains('/') || matches!(filename, "." | "..") {
        bail!("Invalid {label} credential filename");
    }
    let full = home.join(filename);
    let c_path = CString::new(full.as_os_str().as_bytes())?;
    // SAFETY: open credential file with O_RDONLY | O_NOFOLLOW | O_NONBLOCK.
    let fd = unsafe {
        libc::open(
            c_path.as_ptr(),
            libc::O_RDONLY | libc::O_NOFOLLOW | libc::O_NONBLOCK,
        )
    };
    if fd < 0 {
        let err = std::io::Error::last_os_error();
        if err.kind() == std::io::ErrorKind::NotFound {
            return Ok(None);
        }
        return Err(err.into());
    }
    // SAFETY: fd is an owned open descriptor.
    let mut file = unsafe { std::fs::File::from_raw_fd(fd) };
    // SAFETY: libc::stat is a plain C struct; zero-initialization before fstat is valid.
    let mut info: libc::stat = unsafe { std::mem::zeroed() };
    // SAFETY: fstat on open descriptor.
    if unsafe { libc::fstat(fd, &mut info) } != 0 {
        return Err(std::io::Error::last_os_error().into());
    }
    // SAFETY: getuid() is always safe and side-effect free.
    let my_uid = unsafe { libc::getuid() };
    let is_reg = (info.st_mode & libc::S_IFMT) == libc::S_IFREG;
    if !is_reg || info.st_uid != my_uid || (info.st_mode & 0o077) != 0 {
        bail!("Use a private, coder-owned {label} credential file");
    }
    let mut data = Vec::new();
    file.by_ref().take(16_385).read_to_end(&mut data)?;
    ensure!(data.len() <= 16_384, "Invalid {label} credential file");
    while matches!(data.last(), Some(b'\r' | b'\n')) {
        data.pop();
    }
    ensure!(
        !data.is_empty() && data.iter().all(|&b| (33..=126).contains(&b)),
        "Invalid {label} credential file"
    );
    Ok(Some(String::from_utf8(data)?))
}

pub fn run_coder_launch(
    cfg: &LauncherConfig,
    provider: &str,
    workspace: &str,
    arguments: &[String],
) -> Result<()> {
    let home = Path::new(DEFAULT_HOME);
    let work = Path::new(DEFAULT_WORK);
    let account = lookup_passwd("order-up-cook")?;
    let collect = provider == "patch";

    // SAFETY: reading process uid/euid.
    let (uid, euid) = unsafe { (libc::getuid(), libc::geteuid()) };
    ensure!(
        account.uid == uid && euid == account.uid,
        "Expected a fixed provider under the order-up-cook account"
    );
    if collect {
        ensure!(
            !workspace.is_empty() && arguments.is_empty(),
            "Patch collection takes a session checkout"
        );
    }

    let providers: BTreeMap<String, ProviderSpec> = if collect {
        BTreeMap::new()
    } else {
        let raw = std::fs::read_to_string(&cfg.providers_manifest)
            .with_context(|| format!("read providers manifest {}", cfg.providers_manifest))?;
        serde_json::from_str(&raw)?
    };
    let spec = if collect {
        None
    } else {
        Some(
            providers
                .get(provider)
                .ok_or_else(|| anyhow!("Unknown provider: {provider}"))?,
        )
    };
    let (binary, closure) = match spec {
        None => (cfg.collect.as_str(), cfg.collect_closure.as_str()),
        Some(s) => (s.binary.as_str(), s.closure.as_str()),
    };

    // SAFETY: set group-friendly umask 0007 and chdir("/") before assembling sandbox args.
    unsafe {
        libc::umask(0o007);
    }
    std::env::set_current_dir("/")?;

    let mut kept_fds = KeptFdGuard::new();
    let mut args: Vec<String> = vec![
        "--unshare-all".into(),
        "--new-session".into(),
        "--die-with-parent".into(),
        "--cap-drop".into(),
        "ALL".into(),
        "--proc".into(),
        "/proc".into(),
        "--dev".into(),
        "/dev".into(),
    ];

    if collect {
        args.extend(["--size".into(), (64 * 1024 * 1024).to_string()]);
        // SAFETY: libc::rlimit is a plain C struct; zero-initialization before getrlimit is valid.
        let mut rlim: libc::rlimit = unsafe { std::mem::zeroed() };
        // SAFETY: read current RLIMIT_AS and cap to 512 MiB.
        if unsafe { libc::getrlimit(libc::RLIMIT_AS, &mut rlim) } == 0 {
            let cap: libc::rlim_t = 512 * 1024 * 1024;
            let mut target = cap;
            if rlim.rlim_cur != libc::RLIM_INFINITY {
                target = target.min(rlim.rlim_cur);
            }
            if rlim.rlim_max != libc::RLIM_INFINITY {
                target = target.min(rlim.rlim_max);
            }
            let next = libc::rlimit {
                rlim_cur: target,
                rlim_max: target,
            };
            // SAFETY: next is a valid initialized rlimit with rlim_cur <= rlim_max.
            if unsafe { libc::setrlimit(libc::RLIMIT_AS, &next) } != 0 {
                return Err(std::io::Error::last_os_error().into());
            }
        }
    }

    args.extend([
        "--tmpfs".into(),
        "/tmp".into(),
        "--dir".into(),
        "/etc".into(),
        "--dir".into(),
        "/bin".into(),
        "--dir".into(),
        "/usr/bin".into(),
        "--dir".into(),
        "/nix/store".into(),
    ]);

    let closure_text = std::fs::read_to_string(closure)?;
    for pkg in closure_text.lines() {
        if !pkg.is_empty() {
            args.extend(["--ro-bind".into(), pkg.to_owned(), pkg.to_owned()]);
        }
    }

    args.extend([
        "--symlink".into(),
        cfg.bash.clone(),
        "/bin/sh".into(),
        "--symlink".into(),
        cfg.bash.clone(),
        "/bin/bash".into(),
        "--symlink".into(),
        cfg.env_bin.clone(),
        "/usr/bin/env".into(),
        "--ro-bind".into(),
        cfg.ca_bundle.clone(),
        "/etc/ssl/certs/ca-certificates.crt".into(),
    ]);

    args.extend(account_file(
        "passwd",
        &format!(
            "order-up-cook:x:{}:{}:Line Cook:{}:/bin/bash\n",
            account.uid,
            account.gid,
            home.display()
        ),
        kept_fds.as_mut_vec(),
    )?);
    args.extend(account_file(
        "group",
        &format!("order-up-cook:x:{}:\n", account.gid),
        kept_fds.as_mut_vec(),
    )?);
    args.extend(["--tmpfs".into(), home.to_string_lossy().into_owned()]);

    let mut env: BTreeMap<String, String> = BTreeMap::new();
    env.insert("HOME".into(), home.to_string_lossy().into_owned());
    env.insert("USER".into(), "order-up-cook".into());
    env.insert("LOGNAME".into(), "order-up-cook".into());
    env.insert("PATH".into(), cfg.tool_path.clone());
    env.insert("SHELL".into(), "/bin/bash".into());
    env.insert("LANG".into(), "C.UTF-8".into());
    env.insert("TERM".into(), "dumb".into());
    env.insert("SSL_CERT_FILE".into(), cfg.ca_bundle.clone());
    env.insert("NODE_EXTRA_CA_CERTS".into(), cfg.ca_bundle.clone());
    env.insert("GIT_TERMINAL_PROMPT".into(), "0".into());

    let mut prepared_bridge: Option<PreparedProxyBridge> = None;
    let network_mode = match spec {
        None => NetworkMode::Offline,
        Some(spec) => NetworkMode::for_adapter(&spec.adapter, &cfg.proxy)?,
    };

    if let Some(spec) = spec {
        // Only open and mark `state_fd` inheritable when the adapter will actually
        // consume it via `--bind-fd`. Leaving an unconsumed inheritable FD open
        // would leak a host directory descriptor past bwrap into the sandbox.
        let state_host = home.join(&spec.state_dir);
        let uses_persistent_state = !(spec.adapter == "grok" && spec.credential_file.is_some());
        let state_fd = if uses_persistent_state {
            let fd = owned_directory(None, &state_host, account.uid, false)?;
            set_inheritable(fd)?;
            kept_fds.as_mut_vec().push(fd);
            Some(fd)
        } else {
            None
        };

        match &network_mode {
            NetworkMode::Offline => unreachable!("provider spec never uses Offline mode"),
            NetworkMode::SharedHostNet(net) => {
                args.push("--share-net".into());
                env.insert("HTTPS_PROXY".into(), net.proxy_url().to_owned());
                env.insert("HTTP_PROXY".into(), net.proxy_url().to_owned());
            }
            NetworkMode::PrivateNetProxy(net) => {
                let bridge = net.bind_bridge()?;
                let proxy_dir_fd = owned_directory(None, bridge.dir_path(), account.uid, false)?;
                set_inheritable(proxy_dir_fd)?;
                kept_fds.as_mut_vec().push(proxy_dir_fd);
                args.extend(build_private_net_proxy_mount_args(proxy_dir_fd));
                env.insert("HTTPS_PROXY".into(), net.sandbox_proxy_url().to_owned());
                env.insert("HTTP_PROXY".into(), net.sandbox_proxy_url().to_owned());
                prepared_bridge = Some(bridge);
            }
        }

        match spec.adapter.as_str() {
            "codex" => {
                args.extend([
                    "--bind-fd".into(),
                    state_fd.expect("persistent state_fd required").to_string(),
                    state_host.to_string_lossy().into_owned(),
                    "--ro-bind".into(),
                    spec.managed_config.clone(),
                    "/etc/codex/config.toml".into(),
                ]);
                env.insert(
                    "CODEX_HOME".into(),
                    state_host.to_string_lossy().into_owned(),
                );
            }
            "claude" => {
                args.extend([
                    "--bind-fd".into(),
                    state_fd.expect("persistent state_fd required").to_string(),
                    state_host.to_string_lossy().into_owned(),
                    "--ro-bind".into(),
                    spec.managed_config.clone(),
                    "/etc/claude-code/managed-settings.json".into(),
                ]);
                env.insert(
                    "CLAUDE_CONFIG_DIR".into(),
                    state_host.to_string_lossy().into_owned(),
                );
                env.insert(
                    "CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC".into(),
                    "1".into(),
                );
                env.insert("ENABLE_CLAUDEAI_MCP_SERVERS".into(), "false".into());
                if let Some(ref cred) = spec.credential_file {
                    if let Some(token) = secret_file(home, cred, "Claude")? {
                        env.insert("CLAUDE_CODE_OAUTH_TOKEN".into(), token);
                    }
                }
            }
            "antigravity" => {
                let settings_host = state_host.join("settings.json");
                match std::fs::symlink_metadata(&settings_host) {
                    Ok(meta) => {
                        ensure!(
                            meta.file_type().is_file(),
                            "Refusing non-regular settings.json in Antigravity state directory"
                        );
                    }
                    Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
                    Err(err) => return Err(err.into()),
                }
                let state_guest = home.join(".gemini").join("antigravity-cli");
                args.extend([
                    "--dir".into(),
                    home.join(".gemini").to_string_lossy().into_owned(),
                    "--bind-fd".into(),
                    state_fd.expect("persistent state_fd required").to_string(),
                    state_guest.to_string_lossy().into_owned(),
                    "--ro-bind".into(),
                    spec.managed_config.clone(),
                    state_guest
                        .join("settings.json")
                        .to_string_lossy()
                        .into_owned(),
                ]);
                env.insert("AGY_CLI_FORCE_FILE_TOKEN_STORAGE".into(), "1".into());
                env.insert("SSH_CONNECTION".into(), "127.0.0.1 0 127.0.0.1 0".into());
            }
            "opencode" => {
                let state_guest = home.join(".local").join("share").join("opencode");
                args.extend([
                    "--dir".into(),
                    home.join(".config").to_string_lossy().into_owned(),
                    "--dir".into(),
                    home.join(".local").to_string_lossy().into_owned(),
                    "--dir".into(),
                    home.join(".local/share").to_string_lossy().into_owned(),
                    "--dir".into(),
                    home.join(".local/state").to_string_lossy().into_owned(),
                    "--dir".into(),
                    home.join(".cache").to_string_lossy().into_owned(),
                    "--bind-fd".into(),
                    state_fd.expect("persistent state_fd required").to_string(),
                    state_guest.to_string_lossy().into_owned(),
                    "--ro-bind".into(),
                    spec.managed_config.clone(),
                    "/etc/opencode/config.json".into(),
                ]);
                env.insert("OPENCODE_CONFIG".into(), "/etc/opencode/config.json".into());
                env.insert("OPENCODE_DISABLE_MODELS_FETCH".into(), "true".into());
                env.insert("NO_PROXY".into(), "127.0.0.1,localhost".into());
                env.insert(
                    "XDG_CONFIG_HOME".into(),
                    home.join(".config").to_string_lossy().into_owned(),
                );
                env.insert(
                    "XDG_DATA_HOME".into(),
                    home.join(".local/share").to_string_lossy().into_owned(),
                );
                env.insert(
                    "XDG_STATE_HOME".into(),
                    home.join(".local/state").to_string_lossy().into_owned(),
                );
                env.insert(
                    "XDG_CACHE_HOME".into(),
                    home.join(".cache").to_string_lossy().into_owned(),
                );
                if let Ok(pw) = std::env::var("OPENCODE_PASSWORD") {
                    if !pw.is_empty() {
                        ensure!(
                            opencode_pw_re().is_match(&pw),
                            "Invalid OPENCODE_PASSWORD format"
                        );
                        env.insert("OPENCODE_PASSWORD".into(), pw);
                    } else if arguments.first().map(String::as_str) == Some("serve") {
                        bail!("OpenCode serve requires OPENCODE_PASSWORD");
                    }
                } else if arguments.first().map(String::as_str) == Some("serve") {
                    bail!("OpenCode serve requires OPENCODE_PASSWORD");
                }
                if let Some(ref cred) = spec.credential_file {
                    if let Some(key) = secret_file(home, cred, provider)? {
                        args.extend(ro_bind_text(
                            "opencode-api-key",
                            &key,
                            "/etc/opencode-api-key",
                            kept_fds.as_mut_vec(),
                        )?);
                    } else if arguments.first().map(String::as_str) != Some("--version") {
                        bail!(
                            "No API key stored for {provider}; run order-up-cook-login {provider}"
                        );
                    }
                }
            }
            "gemini" => {
                let state_guest = home.join(".gemini");
                args.extend([
                    "--bind-fd".into(),
                    state_fd.expect("persistent state_fd required").to_string(),
                    state_guest.to_string_lossy().into_owned(),
                    "--ro-bind".into(),
                    spec.managed_config.clone(),
                    "/etc/gemini-cli/system-settings.json".into(),
                ]);
                env.insert(
                    "GEMINI_CLI_SYSTEM_SETTINGS_PATH".into(),
                    "/etc/gemini-cli/system-settings.json".into(),
                );
                env.insert("NO_BROWSER".into(), "1".into());
                if let Some(ref cred) = spec.credential_file {
                    if let Some(key) = secret_file(home, cred, provider)? {
                        env.insert("GEMINI_API_KEY".into(), key);
                    }
                }
            }
            "grok" => {
                // Mount Grok policy at both `/etc/grok/requirements.toml` (tamper-resistant
                // admin pin overriding user/repo config.toml) and `/etc/grok/managed_config.toml`.
                args.extend([
                    "--ro-bind".into(),
                    spec.managed_config.clone(),
                    "/etc/grok/requirements.toml".into(),
                    "--ro-bind".into(),
                    spec.managed_config.clone(),
                    "/etc/grok/managed_config.toml".into(),
                ]);
                env.insert("DISABLE_TELEMETRY".into(), "1".into());
                env.insert("DISABLE_ERROR_REPORTING".into(), "1".into());
                env.insert("GROK_TELEMETRY_ENABLED".into(), "false".into());
                env.insert("GROK_TELEMETRY_TRACE_UPLOAD".into(), "false".into());
                env.insert("GROK_TELEMETRY_MIXPANEL_ENABLED".into(), "false".into());
                env.insert("GROK_DISABLE_EXPERIMENTS".into(), "1".into());
                if let Some(ref cred) = spec.credential_file {
                    // API-key mode: use an ephemeral GROK_HOME inside the sandbox so a stale
                    // persistent `~/.grok/auth.json` can never silently take precedence over
                    // `XAI_API_KEY`.
                    args.extend(["--dir".into(), "/tmp/grok-home".into()]);
                    env.insert("GROK_HOME".into(), "/tmp/grok-home".into());
                    if let Some(key) = secret_file(home, cred, provider)? {
                        env.insert("XAI_API_KEY".into(), key);
                    }
                } else {
                    let state_guest = home.join(".grok");
                    args.extend([
                        "--bind-fd".into(),
                        state_fd.expect("persistent state_fd required").to_string(),
                        state_guest.to_string_lossy().into_owned(),
                    ]);
                    env.insert(
                        "GROK_HOME".into(),
                        state_guest.to_string_lossy().into_owned(),
                    );
                }
            }
            other => bail!("Unknown provider adapter: {other}"),
        }
    }

    let chdir_path = if !workspace.is_empty() {
        let path = PathBuf::from(workspace);
        let op = lookup_passwd(&cfg.operator)?;
        args.extend(workspace_mounts(
            work,
            &path,
            op.uid,
            collect,
            kept_fds.as_mut_vec(),
        )?);
        args.extend(account_file(
            "gitconfig",
            &format!("[safe]\n\tdirectory = {}\n", path.display()),
            kept_fds.as_mut_vec(),
        )?);
        env.insert("GIT_CONFIG_SYSTEM".into(), "/etc/gitconfig".into());
        path
    } else {
        PathBuf::from("/tmp")
    };

    args.extend([
        "--chdir".into(),
        chdir_path.to_string_lossy().into_owned(),
        "--remount-ro".into(),
        "/".into(),
        "--".into(),
    ]);
    append_sandbox_exec_args(&mut args, &cfg.ipc_scope, &network_mode, binary, arguments);

    if let Some(bridge) = prepared_bridge {
        let res = run_supervised_bwrap(&cfg.bwrap, &args, &env, kept_fds.as_slice(), bridge);
        // `run_supervised_bwrap` closes all descriptors in `kept_fds` on every path.
        kept_fds.as_mut_vec().clear();
        return res;
    }

    // Keep all inherited descriptors open across exec; `KeptFdGuard::drop` closes them
    // automatically if `execve` fails.
    let err = Command::new(&cfg.bwrap)
        .args(&args)
        .env_clear()
        .envs(&env)
        .exec();

    Err(anyhow!("exec {} failed: {err}", cfg.bwrap))
}

const MAX_REFUSAL_LOG_CHARS: usize = 512;

/// Sanitize a launcher refusal message for single-line syslog output by collapsing
/// ASCII control characters (including newlines and NULs) and bounding length.
pub fn sanitize_refusal_message(raw: &str) -> String {
    let mut out = String::new();
    let mut prev_space = false;
    let mut chars = 0usize;
    for ch in raw.chars() {
        let mapped = if ch.is_control() { ' ' } else { ch };
        if mapped.is_whitespace() {
            if !out.is_empty() && !prev_space {
                if chars >= MAX_REFUSAL_LOG_CHARS {
                    break;
                }
                out.push(' ');
                chars += 1;
                prev_space = true;
            }
        } else {
            if chars >= MAX_REFUSAL_LOG_CHARS {
                break;
            }
            out.push(mapped);
            chars += 1;
            prev_space = false;
        }
    }
    let trimmed = out.trim_end().to_owned();
    if trimmed.is_empty() {
        "unknown launch refusal".to_owned()
    } else {
        trimmed
    }
}

/// Record a non-secret Line Cook launch refusal in syslog (`order-up-cook-launch`)
/// so callers that drain helper stderr (such as Paseo's OpenCode v2 runtime) still
/// leave an actionable diagnostic in `journalctl`.
pub fn log_launch_refusal(message: &str) {
    let clean = sanitize_refusal_message(message);
    let Ok(c_msg) = CString::new(clean) else {
        return;
    };
    // SAFETY: static NUL-terminated ident and format strings; `c_msg` is a valid CString
    // passed as `%s` (never as a format string), and `closelog` balances `openlog`.
    unsafe {
        libc::openlog(
            c"order-up-cook-launch".as_ptr(),
            libc::LOG_PID,
            libc::LOG_USER,
        );
        libc::syslog(
            libc::LOG_ERR,
            c"Line Cook launch refused: %s".as_ptr(),
            c_msg.as_ptr(),
        );
        libc::closelog();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::PermissionsExt;

    #[test]
    fn sanitize_refusal_message_collapses_controls_and_bounds_length() {
        assert_eq!(
            sanitize_refusal_message(
                "No API key stored for openrouter;\n\trun order-up-cook-login openrouter\0"
            ),
            "No API key stored for openrouter; run order-up-cook-login openrouter"
        );
        assert_eq!(
            sanitize_refusal_message("  \n\t\0  "),
            "unknown launch refusal"
        );
        let long = "a".repeat(800);
        assert_eq!(
            sanitize_refusal_message(&long).chars().count(),
            MAX_REFUSAL_LOG_CHARS
        );
    }

    #[test]
    fn workspace_mounts_binds_browser_channel_past_git_overlay() {
        let dir = tempfile::tempdir().unwrap();
        let work = dir.path().join("work");
        let rid = Uuid::new_v4().hyphenated().to_string();
        let sess = Uuid::new_v4().hyphenated().to_string();
        let checkout = work.join(&rid).join("1").join("review").join(&sess);
        let git_dir = checkout.join(".git");
        let channel = git_dir.join("order-up-browser");
        std::fs::create_dir_all(&channel).unwrap();

        let mut p = work.clone();
        std::fs::set_permissions(&p, std::fs::Permissions::from_mode(0o750)).unwrap();
        for comp in [&rid, "1", "review", &sess, ".git"] {
            p = p.join(comp);
            std::fs::set_permissions(&p, std::fs::Permissions::from_mode(0o750)).unwrap();
        }
        std::fs::set_permissions(&channel, std::fs::Permissions::from_mode(0o750)).unwrap();

        let uid = unsafe { libc::getuid() };
        let mut fds = Vec::new();
        let mounts = workspace_mounts(&work, &checkout, uid, false, &mut fds).unwrap();
        // The review checkout is a throwaway overlay, never a host bind.
        assert_eq!(mounts[0], "--overlay-src");
        assert_eq!(mounts[1], format!("/proc/self/fd/{}", fds[0]));
        assert_eq!(mounts[2], "--tmp-overlay");
        assert_eq!(mounts[3], checkout.to_string_lossy());
        assert!(!mounts.iter().any(|a| a == "--bind-fd"));
        let overlay_pos = mounts.iter().rposition(|a| a == "--tmp-overlay").unwrap();
        assert_eq!(mounts[overlay_pos + 1], git_dir.to_string_lossy());
        let chan_pos = mounts
            .iter()
            .position(|a| a == &channel.to_string_lossy().into_owned())
            .unwrap();
        assert!(chan_pos > overlay_pos);
        assert_eq!(mounts[chan_pos - 2], "--ro-bind-fd");

        for fd in fds {
            unsafe { libc::close(fd) };
        }
    }

    #[test]
    fn workspace_mounts_binds_implement_checkout_writable() {
        let dir = tempfile::tempdir().unwrap();
        let work = dir.path().join("work");
        let rid = Uuid::new_v4().hyphenated().to_string();
        let sess = Uuid::new_v4().hyphenated().to_string();
        let checkout = work.join(&rid).join("1").join("implement").join(&sess);
        let git_dir = checkout.join(".git");
        std::fs::create_dir_all(&git_dir).unwrap();

        let mut p = work.clone();
        std::fs::set_permissions(&p, std::fs::Permissions::from_mode(0o750)).unwrap();
        for comp in [&rid, "1", "implement", &sess, ".git"] {
            p = p.join(comp);
            std::fs::set_permissions(&p, std::fs::Permissions::from_mode(0o750)).unwrap();
        }

        let uid = unsafe { libc::getuid() };
        let mut fds = Vec::new();
        let mounts = workspace_mounts(&work, &checkout, uid, false, &mut fds).unwrap();
        assert_eq!(mounts[0], "--bind-fd");
        assert_eq!(mounts[2], checkout.to_string_lossy());
        assert_eq!(
            mounts.iter().filter(|a| *a == "--tmp-overlay").count(),
            1,
            "only .git is overlaid for implement sessions"
        );
        let overlay_pos = mounts.iter().position(|a| a == "--tmp-overlay").unwrap();
        assert_eq!(mounts[overlay_pos + 1], git_dir.to_string_lossy());
        assert!(!mounts.iter().any(|a| a.ends_with("order-up-browser")));

        for fd in fds {
            unsafe { libc::close(fd) };
        }
    }

    #[test]
    fn network_mode_uses_private_netns_for_non_opencode_adapters() {
        for adapter in ["codex", "claude", "antigravity", "gemini", "grok"] {
            assert_eq!(
                NetworkMode::for_adapter(adapter, "http://127.0.0.1:841").unwrap(),
                NetworkMode::PrivateNetProxy(PrivateNetProxyConfig {
                    upstream_addr: SocketAddr::from((Ipv4Addr::LOCALHOST, 841)),
                    sandbox_port: 10_841,
                    sandbox_proxy_url: "http://127.0.0.1:10841".into(),
                }),
                "adapter {adapter} should use private netns proxy bridge"
            );
        }
        assert_eq!(
            NetworkMode::for_adapter("opencode", "http://127.0.0.1:841").unwrap(),
            NetworkMode::SharedHostNet(SharedHostNetConfig {
                proxy_url: "http://127.0.0.1:841".into(),
            })
        );
    }

    #[test]
    fn parse_loopback_proxy_url_validates_and_maps_ports() {
        assert_eq!(
            PrivateNetProxyConfig::parse("http://127.0.0.1:841").unwrap(),
            PrivateNetProxyConfig {
                upstream_addr: SocketAddr::from((Ipv4Addr::LOCALHOST, 841)),
                sandbox_port: 10_841,
                sandbox_proxy_url: "http://127.0.0.1:10841".into(),
            }
        );
        assert_eq!(
            PrivateNetProxyConfig::parse("http://localhost:3128").unwrap(),
            PrivateNetProxyConfig {
                upstream_addr: SocketAddr::from((Ipv4Addr::LOCALHOST, 3128)),
                sandbox_port: 3128,
                sandbox_proxy_url: "http://127.0.0.1:3128".into(),
            }
        );
        assert!(PrivateNetProxyConfig::parse("https://127.0.0.1:841").is_err());
        assert!(PrivateNetProxyConfig::parse("http://192.0.2.1:841").is_err());
        assert!(PrivateNetProxyConfig::parse("http://127.0.0.1").is_err());
    }

    #[test]
    fn private_net_bootstrap_script_uses_hex_port_and_execs_target() {
        let script = private_net_bootstrap_script(10_841, SANDBOX_PROXY_SOCKET);
        assert!(script.contains("TCP-LISTEN:10841,bind=127.0.0.1,reuseaddr,fork,max-children=128"));
        assert!(script.contains("UNIX-CONNECT:/run/order-up-proxy/proxy.sock"));
        assert!(script.contains(":2A59 00000000:0000 0A "));
        assert!(script.ends_with("exec \"$@\""));
    }

    #[test]
    fn private_net_proxy_mounts_read_only_and_scopes_ipc_before_bootstrap() {
        let upstream_addr = SocketAddr::from((Ipv4Addr::LOCALHOST, 841));
        let prepared = PreparedProxyBridge::bind(upstream_addr).unwrap();
        // SAFETY: `getuid` is side-effect free.
        let uid = unsafe { libc::getuid() };
        // Non-writable ownership check must succeed on the 0700 proxy dir.
        let fd = owned_directory(None, prepared.dir_path(), uid, false).unwrap();
        let mounts = build_private_net_proxy_mount_args(fd);
        // SAFETY: `fd` was returned by `owned_directory` above.
        unsafe {
            libc::close(fd);
        }
        assert!(
            mounts.iter().any(|arg| arg == "--ro-bind-fd"),
            "proxy dir must be mounted read-only: {mounts:?}"
        );
        assert!(
            !mounts.iter().any(|arg| arg == "--bind-fd"),
            "proxy dir must never be mounted read-write: {mounts:?}"
        );
        assert_eq!(mounts.last().map(String::as_str), Some(SANDBOX_PROXY_DIR));

        let net = NetworkMode::for_adapter("codex", "http://127.0.0.1:841").unwrap();
        let mut private_args = Vec::new();
        append_sandbox_exec_args(
            &mut private_args,
            "/nix/store/fake-order-up-cook-ipc",
            &net,
            "/nix/store/fake-codex",
            &["--version".into()],
        );
        assert_eq!(private_args[0], "/nix/store/fake-order-up-cook-ipc");
        assert_eq!(private_args[1], "/bin/bash");
        assert_eq!(private_args[2], "-c");
        assert!(private_args[3].contains("max-children=128"));
        assert_eq!(private_args[4], "_");
        assert_eq!(private_args[5], "/nix/store/fake-codex");
        assert_eq!(private_args[6], "--version");

        let shared = NetworkMode::for_adapter("opencode", "http://127.0.0.1:841").unwrap();
        let mut shared_args = Vec::new();
        append_sandbox_exec_args(
            &mut shared_args,
            "/nix/store/fake-order-up-cook-ipc",
            &shared,
            "/nix/store/fake-opencode",
            &["serve".into()],
        );
        assert_eq!(
            shared_args,
            vec![
                "/nix/store/fake-order-up-cook-ipc",
                "/nix/store/fake-opencode",
                "serve"
            ]
        );
    }

    #[test]
    fn host_proxy_bridge_forwards_bidirectional_traffic_and_cleans_up() {
        use std::io::Write;
        use std::net::TcpListener;

        let upstream = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
        let upstream_addr = upstream.local_addr().unwrap();
        let server = thread::spawn(move || {
            let (mut conn, _) = upstream.accept().unwrap();
            let mut buf = [0u8; 64];
            let n = conn.read(&mut buf).unwrap();
            conn.write_all(b"ECHO:").unwrap();
            conn.write_all(&buf[..n]).unwrap();
        });

        let prepared = PreparedProxyBridge::bind(upstream_addr).unwrap();
        let sock_dir = prepared.dir_path().to_path_buf();
        let sock_path = sock_dir.join("proxy.sock");
        assert_eq!(
            std::fs::metadata(&sock_dir).unwrap().permissions().mode() & 0o777,
            0o700
        );
        assert_eq!(
            std::fs::metadata(&sock_path).unwrap().permissions().mode() & 0o777,
            0o600
        );

        let mut running = prepared.start().unwrap();
        let mut client = UnixStream::connect(&sock_path).unwrap();
        client.write_all(b"PING").unwrap();
        client.shutdown(Shutdown::Write).unwrap();
        let mut reply = String::new();
        client.read_to_string(&mut reply).unwrap();
        assert_eq!(reply, "ECHO:PING");
        server.join().unwrap();

        running.stop();
        drop(running);
        assert!(
            !sock_dir.exists(),
            "temp socket dir should be deleted on drop"
        );
    }

    struct FaultInjectingAccept {
        inner: UnixListener,
        scripted: std::collections::VecDeque<io::Error>,
    }

    impl AcceptSource for FaultInjectingAccept {
        fn poll_fd(&self) -> libc::c_int {
            self.inner.as_raw_fd()
        }

        fn accept_next(&mut self) -> io::Result<UnixStream> {
            if let Some(err) = self.scripted.pop_front() {
                return Err(err);
            }
            self.inner.accept().map(|(stream, _)| stream)
        }
    }

    fn fd_identity(fd: libc::c_int) -> Option<(u64, u64)> {
        // SAFETY: zero-initialized `libc::stat` filled by `fstat`.
        let mut info: libc::stat = unsafe { std::mem::zeroed() };
        // SAFETY: probing `fstat` on a descriptor number; `EBADF` returns -1 safely.
        if unsafe { libc::fstat(fd, &mut info) } != 0 {
            return None;
        }
        Some((info.st_dev as u64, info.st_ino as u64))
    }

    fn snapshot_pipe_inodes() -> std::collections::BTreeSet<(u64, u64)> {
        let mut set = std::collections::BTreeSet::new();
        for entry in std::fs::read_dir("/proc/self/fd").unwrap().flatten() {
            if let Ok(fd) = entry.file_name().to_string_lossy().parse::<libc::c_int>() {
                if let Ok(target) = std::fs::read_link(entry.path()) {
                    if target.to_string_lossy().starts_with("pipe:[") {
                        if let Some(id) = fd_identity(fd) {
                            set.insert(id);
                        }
                    }
                }
            }
        }
        set
    }

    fn wait_pid_absent(pid: libc::pid_t, timeout: Duration) -> bool {
        let deadline = Instant::now() + timeout;
        while Instant::now() < deadline {
            // SAFETY: signal 0 probes process existence without delivering a signal.
            let rc = unsafe { libc::kill(pid, 0) };
            if rc != 0 && io::Error::last_os_error().raw_os_error() == Some(libc::ESRCH) {
                return true;
            }
            thread::sleep(Duration::from_millis(10));
        }
        false
    }

    #[test]
    fn host_proxy_bridge_retries_transient_accept_error_and_closes_fds() {
        use std::collections::VecDeque;
        use std::io::Write;
        use std::net::TcpListener;

        let upstream = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
        let upstream_addr = upstream.local_addr().unwrap();
        let server = thread::spawn(move || {
            let (mut conn, _) = upstream.accept().unwrap();
            let mut buf = [0u8; 64];
            let n = conn.read(&mut buf).unwrap();
            conn.write_all(b"ECHO:").unwrap();
            conn.write_all(&buf[..n]).unwrap();
        });

        let prepared = PreparedProxyBridge::bind(upstream_addr).unwrap();
        let sock_dir = prepared.dir_path().to_path_buf();
        let sock_path = sock_dir.join("proxy.sock");

        let source = FaultInjectingAccept {
            inner: prepared.listener,
            scripted: VecDeque::from([
                io::Error::new(io::ErrorKind::Interrupted, "simulated EINTR"),
                io::Error::new(io::ErrorKind::ConnectionAborted, "simulated ECONNABORTED"),
            ]),
        };
        let mut running = start_bridge_with_source(prepared.dir, source, upstream_addr).unwrap();
        let stop_w_id = fd_identity(running.stop_w.as_ref().unwrap().as_raw_fd()).unwrap();
        let err_r_id = fd_identity(running.err_fd()).unwrap();

        let mut client = UnixStream::connect(&sock_path).unwrap();
        client.write_all(b"RETRY_OK").unwrap();
        client.shutdown(Shutdown::Write).unwrap();
        let mut reply = String::new();
        client.read_to_string(&mut reply).unwrap();
        drop(client);
        assert_eq!(reply, "ECHO:RETRY_OK");
        server.join().unwrap();

        assert!(running.take_error().is_none());
        running.stop();
        drop(running);
        assert!(!sock_dir.exists(), "socket dir removed after bridge stop");
        let remaining_pipes = snapshot_pipe_inodes();
        assert!(
            !remaining_pipes.contains(&stop_w_id),
            "stop pipe inode {stop_w_id:?} remained open after bridge drop"
        );
        assert!(
            !remaining_pipes.contains(&err_r_id),
            "error pipe inode {err_r_id:?} remained open after bridge drop"
        );
    }

    #[test]
    fn supervisor_shuts_down_live_child_on_terminal_bridge_error_without_leaking_fds() {
        use std::collections::VecDeque;

        let upstream_addr = SocketAddr::from((Ipv4Addr::LOCALHOST, 9));
        let prepared = PreparedProxyBridge::bind(upstream_addr).unwrap();
        let sock_dir = prepared.dir_path().to_path_buf();
        let sock_path = sock_dir.join("proxy.sock");

        let source = FaultInjectingAccept {
            inner: prepared.listener,
            scripted: VecDeque::from([io::Error::from_raw_os_error(libc::EBADF)]),
        };
        let running = start_bridge_with_source(prepared.dir, source, upstream_addr).unwrap();
        let stop_w_id = fd_identity(running.stop_w.as_ref().unwrap().as_raw_fd()).unwrap();
        let err_r_id = fd_identity(running.err_fd()).unwrap();

        let mut child = Command::new("/bin/sh")
            .args(["-c", "exec sleep 30"])
            .spawn()
            .unwrap();
        let child_pid = child.id() as libc::pid_t;

        // Trigger the listener wake so `accept_next` returns the scripted terminal error
        // while the child subprocess is still alive.
        let trigger = thread::spawn(move || {
            thread::sleep(Duration::from_millis(40));
            let _ = UnixStream::connect(&sock_path);
        });

        let started = Instant::now();
        let outcome =
            supervise_child_with_bridge(&mut child, running, Duration::from_millis(300)).unwrap();
        let elapsed = started.elapsed();
        trigger.join().unwrap();

        match outcome {
            SupervisedExit::BridgeFailed(failure) => {
                assert!(
                    failure.detail.contains("accept failed"),
                    "unexpected bridge failure message: {}",
                    failure.detail
                );
            }
            other => panic!("expected BridgeFailed, got {other:?}"),
        }
        assert!(
            elapsed < Duration::from_secs(5),
            "bounded shutdown took too long: {elapsed:?}"
        );
        assert!(
            wait_pid_absent(child_pid, Duration::from_secs(2)),
            "child pid {child_pid} should be terminated and reaped"
        );
        assert!(
            !sock_dir.exists(),
            "socket dir should be removed on terminal bridge error"
        );
        let remaining_pipes = snapshot_pipe_inodes();
        assert!(
            !remaining_pipes.contains(&stop_w_id),
            "stop pipe inode {stop_w_id:?} remained open after terminal bridge error"
        );
        assert!(
            !remaining_pipes.contains(&err_r_id),
            "error pipe inode {err_r_id:?} remained open after terminal bridge error"
        );
    }

    #[test]
    fn supervisor_escalates_to_sigkill_when_child_ignores_sigterm_on_terminal_bridge_error() {
        use std::collections::VecDeque;

        let upstream_addr = SocketAddr::from((Ipv4Addr::LOCALHOST, 9));
        let prepared = PreparedProxyBridge::bind(upstream_addr).unwrap();
        let sock_dir = prepared.dir_path().to_path_buf();
        let sock_path = sock_dir.join("proxy.sock");

        let source = FaultInjectingAccept {
            inner: prepared.listener,
            scripted: VecDeque::from([io::Error::from_raw_os_error(libc::EBADF)]),
        };
        let running = start_bridge_with_source(prepared.dir, source, upstream_addr).unwrap();
        let stop_w_id = fd_identity(running.stop_w.as_ref().unwrap().as_raw_fd()).unwrap();
        let err_r_id = fd_identity(running.err_fd()).unwrap();

        let scratch = tempfile::tempdir().unwrap();
        let ready = scratch.path().join("term-ignored");
        let ready_str = ready.to_string_lossy().into_owned();
        let script = format!(
            "trap '' TERM; printf ready > '{ready_str}.tmp' && mv '{ready_str}.tmp' '{ready_str}'; while :; do sleep 1; done"
        );
        let mut child = Command::new("/bin/sh")
            .args(["-c", &script])
            .spawn()
            .unwrap();
        let child_pid = child.id() as libc::pid_t;

        // Wait until the child confirms `trap '' TERM` is active before injecting the failure.
        let deadline = Instant::now() + Duration::from_secs(5);
        while !ready.exists() && Instant::now() < deadline {
            thread::sleep(Duration::from_millis(10));
        }
        assert!(ready.exists(), "child did not confirm SIGTERM trap");

        let trigger = thread::spawn(move || {
            let _ = UnixStream::connect(&sock_path);
        });

        let grace = Duration::from_millis(200);
        let started = Instant::now();
        let outcome = supervise_child_with_bridge(&mut child, running, grace).unwrap();
        let elapsed = started.elapsed();
        trigger.join().unwrap();

        match outcome {
            SupervisedExit::BridgeFailed(failure) => {
                assert!(
                    failure.detail.contains("accept failed"),
                    "unexpected bridge failure message: {}",
                    failure.detail
                );
            }
            other => panic!("expected BridgeFailed, got {other:?}"),
        }
        assert!(
            elapsed >= Duration::from_millis(150),
            "expected SIGTERM grace wait (~{grace:?}) before SIGKILL escalation, elapsed={elapsed:?}"
        );
        assert!(
            elapsed < Duration::from_secs(5),
            "SIGKILL escalation took too long: {elapsed:?}"
        );
        assert!(
            wait_pid_absent(child_pid, Duration::from_secs(2)),
            "SIGTERM-ignoring child pid {child_pid} should be killed and reaped"
        );
        assert!(
            !sock_dir.exists(),
            "socket dir should be removed after SIGKILL escalation"
        );
        let remaining_pipes = snapshot_pipe_inodes();
        assert!(
            !remaining_pipes.contains(&stop_w_id),
            "stop pipe inode {stop_w_id:?} remained open after SIGKILL escalation"
        );
        assert!(
            !remaining_pipes.contains(&err_r_id),
            "error pipe inode {err_r_id:?} remained open after SIGKILL escalation"
        );
    }

    #[test]
    fn supervisor_aborts_child_and_cleans_up_when_pidfd_open_fails() {
        let upstream_addr = SocketAddr::from((Ipv4Addr::LOCALHOST, 9));
        let prepared = PreparedProxyBridge::bind(upstream_addr).unwrap();
        let sock_dir = prepared.dir_path().to_path_buf();
        let running = prepared.start().unwrap();
        let stop_w_id = fd_identity(running.stop_w.as_ref().unwrap().as_raw_fd()).unwrap();
        let err_r_id = fd_identity(running.err_fd()).unwrap();

        let mut child = Command::new("/bin/sh")
            .args(["-c", "exec sleep 30"])
            .spawn()
            .unwrap();
        let child_pid = child.id() as libc::pid_t;
        SUPERVISED_CHILD_PID.store(child_pid, Ordering::Release);

        let err = supervise_child_with_pidfd(
            &mut child,
            running,
            Err(anyhow!("simulated pidfd_open EMFILE")),
            Duration::from_millis(200),
        )
        .unwrap_err();
        assert!(err.to_string().contains("simulated pidfd_open EMFILE"));
        assert_eq!(SUPERVISED_CHILD_PID.load(Ordering::Acquire), 0);
        assert!(
            wait_pid_absent(child_pid, Duration::from_secs(2)),
            "child pid {child_pid} should be killed and reaped on pidfd_open error"
        );
        assert!(
            !sock_dir.exists(),
            "socket dir should be removed on pidfd_open error"
        );
        let remaining_pipes = snapshot_pipe_inodes();
        assert!(!remaining_pipes.contains(&stop_w_id));
        assert!(!remaining_pipes.contains(&err_r_id));
    }

    const HARNESS_ENV_MODE: &str = "ORDER_UP_TEST_SUPERVISOR_MODE";
    const HARNESS_ENV_READY: &str = "ORDER_UP_TEST_SUPERVISOR_READY";

    /// Helper invoked as a disposable subprocess by the supervisor signal/exit tests below.
    /// No-ops immediately during normal test runs when `ORDER_UP_TEST_SUPERVISOR_MODE` is unset.
    #[test]
    fn supervisor_subprocess_harness() {
        let Ok(mode) = std::env::var(HARNESS_ENV_MODE) else {
            return;
        };
        let ready_file = std::env::var(HARNESS_ENV_READY).expect("ready file path");
        // Ensure standard termination signals start at SIG_DFL regardless of test runner env.
        for sig in [libc::SIGTERM, libc::SIGINT, libc::SIGHUP] {
            // SAFETY: setting default signal disposition in isolated test subprocess.
            unsafe {
                libc::signal(sig, libc::SIG_DFL);
            }
        }
        let prepared = PreparedProxyBridge::bind(SocketAddr::from((Ipv4Addr::LOCALHOST, 9)))
            .expect("bind test proxy bridge");
        let sock_dir = prepared.dir_path().to_string_lossy().into_owned();
        let script = match mode.as_str() {
            "exit-42" => format!(
                "printf '%s\\n%s\\n' \"$$\" '{sock_dir}' > '{ready_file}.tmp' && mv '{ready_file}.tmp' '{ready_file}'; exit 42"
            ),
            "sleep" => format!(
                "printf '%s\\n%s\\n' \"$$\" '{sock_dir}' > '{ready_file}.tmp' && mv '{ready_file}.tmp' '{ready_file}'; exec sleep 30"
            ),
            other => panic!("unknown supervisor harness mode: {other}"),
        };
        let mut env = BTreeMap::new();
        if let Ok(path) = std::env::var("PATH") {
            env.insert("PATH".into(), path);
        }
        let args = vec!["-c".to_owned(), script];
        run_supervised_bwrap("/bin/sh", &args, &env, &[], prepared).unwrap();
    }

    fn spawn_supervisor_harness(mode: &str, ready_file: &Path) -> Child {
        let exe = std::env::current_exe().unwrap();
        Command::new(exe)
            .args([
                "--exact",
                "coder_launch::tests::supervisor_subprocess_harness",
                "--nocapture",
            ])
            .env(HARNESS_ENV_MODE, mode)
            .env(HARNESS_ENV_READY, ready_file)
            .spawn()
            .unwrap()
    }

    fn wait_harness_ready(ready_file: &Path) -> (libc::pid_t, PathBuf) {
        let deadline = Instant::now() + Duration::from_secs(10);
        while Instant::now() < deadline {
            if let Ok(text) = std::fs::read_to_string(ready_file) {
                let mut lines = text.lines();
                if let (Some(pid_str), Some(dir_str)) = (lines.next(), lines.next()) {
                    if let Ok(pid) = pid_str.trim().parse::<libc::pid_t>() {
                        if !dir_str.is_empty() {
                            return (pid, PathBuf::from(dir_str));
                        }
                    }
                }
            }
            thread::sleep(Duration::from_millis(10));
        }
        panic!(
            "timed out waiting for harness ready file {}",
            ready_file.display()
        );
    }

    #[test]
    fn supervisor_preserves_nonzero_exit_and_cleans_socket_dir() {
        let scratch = tempfile::tempdir().unwrap();
        let ready = scratch.path().join("ready");
        let mut sup = spawn_supervisor_harness("exit-42", &ready);
        let status = sup.wait().unwrap();
        let (inner_pid, sock_dir) = wait_harness_ready(&ready);
        assert_eq!(status.code(), Some(42), "supervisor status: {status:?}");
        assert!(
            wait_pid_absent(inner_pid, Duration::from_secs(2)),
            "inner child {inner_pid} should be gone"
        );
        assert!(
            !sock_dir.exists(),
            "socket dir {} should be removed on nonzero exit",
            sock_dir.display()
        );
    }

    #[test]
    fn supervisor_forwards_term_int_hup_and_cleans_socket_dir() {
        for sig in [libc::SIGTERM, libc::SIGINT, libc::SIGHUP] {
            let scratch = tempfile::tempdir().unwrap();
            let ready = scratch.path().join(format!("ready-{sig}"));
            let mut sup = spawn_supervisor_harness("sleep", &ready);
            let (inner_pid, sock_dir) = wait_harness_ready(&ready);
            assert!(sock_dir.is_dir(), "socket dir should exist while running");

            // SAFETY: delivering test termination signal to our spawned supervisor subprocess.
            let rc = unsafe { libc::kill(sup.id() as libc::pid_t, sig) };
            assert_eq!(rc, 0, "kill({sig}) failed: {}", io::Error::last_os_error());

            let status = sup.wait().unwrap();
            assert_eq!(
                status.signal(),
                Some(sig),
                "supervisor should propagate terminating signal {sig}, got {status:?}"
            );
            assert!(
                wait_pid_absent(inner_pid, Duration::from_secs(2)),
                "inner child {inner_pid} should exit after forwarded signal {sig}"
            );
            assert!(
                !sock_dir.exists(),
                "socket dir {} should be removed after signal {sig}",
                sock_dir.display()
            );
        }
    }

    #[test]
    fn supervisor_sigkill_keeps_forced_kill_expectations_separate() {
        let scratch = tempfile::tempdir().unwrap();
        let ready = scratch.path().join("ready-kill");
        let mut sup = spawn_supervisor_harness("sleep", &ready);
        let (inner_pid, sock_dir) = wait_harness_ready(&ready);

        // Forced SIGKILL bypasses Drop and signal handlers (in production `bwrap --die-with-parent`
        // terminates the sandbox on supervisor SIGKILL; `/tmp` is tmpfs).
        let _ = sup.kill();
        let status = sup.wait().unwrap();
        assert_eq!(status.signal(), Some(libc::SIGKILL));

        // Clean up the test harness's unmanaged child and temp dir explicitly.
        // SAFETY: terminating our own disposable sleep child after supervisor SIGKILL.
        unsafe {
            libc::kill(inner_pid, libc::SIGKILL);
        }
        let _ = wait_pid_absent(inner_pid, Duration::from_secs(2));
        let _ = std::fs::remove_dir_all(&sock_dir);
    }
}
