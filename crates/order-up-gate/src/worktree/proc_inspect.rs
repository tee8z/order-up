//! Linux `/proc` process and listening TCP/UDP port inspection per worktree,
//! plus safe teardown execution and graceful process termination.

use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::fs;
use std::io::Read;
use std::net::{Ipv4Addr, Ipv6Addr};
#[cfg(unix)]
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::{Arc, Mutex, mpsc};
use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail};
use serde::{Deserialize, Serialize};

const TEARDOWN_TIMEOUT: Duration = Duration::from_secs(30);
const TEARDOWN_STDERR_TAIL_BYTES: usize = 4096;
const SIGTERM_GRACE: Duration = Duration::from_secs(3);
const SIGKILL_GRACE: Duration = Duration::from_secs(1);

/// A listening TCP or bound UDP port owned by a worktree process.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct PortBinding {
    pub proto: String,
    pub local_addr: String,
    pub port: u16,
}

/// A live OS process associated with a worktree (via `cwd` or open file descriptors).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorktreeProcess {
    pub pid: u32,
    pub ppid: u32,
    #[serde(default)]
    pub starttime: u64,
    pub comm: String,
    pub cmdline: String,
    pub match_kind: String,
    pub is_caller_ancestor: bool,
    pub ports: Vec<PortBinding>,
}

/// Outcome of running a worktree's teardown hook and/or stopping processes.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct StopReport {
    pub teardown_ran: bool,
    pub teardown_exit_code: Option<i32>,
    pub signaled_pids: Vec<u32>,
    pub force_killed_pids: Vec<u32>,
    pub remaining_pids: Vec<u32>,
    #[serde(default)]
    pub external_fd_pids: Vec<u32>,
}

/// Returns `true` if `candidate` is equal to `root` or strictly inside `root`.
pub fn path_is_within(candidate: &Path, root: &Path) -> bool {
    candidate == root || candidate.starts_with(root)
}

fn longest_matching_worktree<'a>(
    candidate: &Path,
    worktree_paths: &'a [PathBuf],
) -> Option<&'a PathBuf> {
    worktree_paths
        .iter()
        .filter(|wt| path_is_within(candidate, wt))
        .max_by_key(|wt| wt.as_os_str().len())
}

/// Inspect all processes on Linux and map them to the matching worktree root(s).
pub fn inspect_worktree_processes(
    worktree_paths: &[PathBuf],
) -> BTreeMap<PathBuf, Vec<WorktreeProcess>> {
    let mut out: BTreeMap<PathBuf, Vec<WorktreeProcess>> = worktree_paths
        .iter()
        .map(|p| (p.clone(), Vec::new()))
        .collect();

    #[cfg(not(target_os = "linux"))]
    {
        return out;
    }

    #[cfg(target_os = "linux")]
    {
        if worktree_paths.is_empty() {
            return out;
        }
        let self_pid = std::process::id();
        let ancestors = caller_ancestors(self_pid);
        let mut sockets: Option<HashMap<u64, PortBinding>> = None;
        let mut socket_inodes: Vec<u64> = Vec::new();

        let Ok(proc_entries) = fs::read_dir("/proc") else {
            return out;
        };

        for entry in proc_entries.flatten() {
            let file_name = entry.file_name();
            let Some(pid) = file_name.to_str().and_then(|s| s.parse::<u32>().ok()) else {
                continue;
            };
            if pid == self_pid || pid <= 1 {
                continue;
            }
            let proc_dir = entry.path();

            // Match cwd and non-socket fd paths before reading stat/cmdline or resolving sockets.
            let cwd = fs::read_link(proc_dir.join("cwd"))
                .ok()
                .map(strip_deleted_suffix);

            let mut matched_roots: BTreeMap<PathBuf, &'static str> = BTreeMap::new();
            if let Some(ref cwd_path) = cwd
                && let Some(wt) = longest_matching_worktree(cwd_path, worktree_paths)
            {
                matched_roots.insert(wt.clone(), "cwd");
            }

            socket_inodes.clear();
            if let Ok(fds) = fs::read_dir(proc_dir.join("fd")) {
                for fd_entry in fds.flatten() {
                    let Ok(target) = fs::read_link(fd_entry.path()) else {
                        continue;
                    };
                    if let Some(target_str) = target.to_str()
                        && let Some(inode) = parse_socket_inode(target_str)
                    {
                        socket_inodes.push(inode);
                        continue;
                    }
                    let clean_target = strip_deleted_suffix(target);
                    if let Some(wt) = longest_matching_worktree(&clean_target, worktree_paths)
                        && !matched_roots.contains_key(wt)
                    {
                        matched_roots.insert(wt.clone(), "open_fd");
                    }
                }
            }

            if matched_roots.is_empty() {
                continue;
            }

            let cmdline = read_proc_cmdline(&proc_dir);
            if cmdline.is_empty() {
                // Skip kernel threads.
                continue;
            }
            let Some(stat) = read_proc_stat(&proc_dir) else {
                continue;
            };

            let mut pid_ports: BTreeSet<PortBinding> = BTreeSet::new();
            if !socket_inodes.is_empty() {
                let table = sockets.get_or_insert_with(read_listening_sockets);
                for &inode in &socket_inodes {
                    if let Some(binding) = table.get(&inode) {
                        pid_ports.insert(binding.clone());
                    }
                }
            }

            let is_caller_ancestor = ancestors.contains(&pid);
            let ports: Vec<PortBinding> = pid_ports.into_iter().collect();

            for (wt, kind) in matched_roots {
                if let Some(list) = out.get_mut(&wt) {
                    list.push(WorktreeProcess {
                        pid,
                        ppid: stat.ppid,
                        starttime: stat.starttime,
                        comm: stat.comm.clone(),
                        cmdline: cmdline.clone(),
                        match_kind: kind.to_owned(),
                        is_caller_ancestor,
                        ports: ports.clone(),
                    });
                }
            }
        }

        for list in out.values_mut() {
            list.sort_by_key(|p| p.pid);
        }

        out
    }
}

/// Run a configured `[worktree].teardown` hook inside `worktree_path` without
/// sending SIGTERM/SIGKILL to any worktree processes.
pub fn run_teardown_hook(
    worktree_path: &Path,
    teardown: &[String],
    env_vars: &[(String, String)],
    force: bool,
) -> Result<Option<i32>> {
    let Some((prog, args)) = teardown.split_first() else {
        return Ok(None);
    };
    let (code, stderr_tail) =
        run_teardown_with_timeout(worktree_path, prog, args, env_vars, TEARDOWN_TIMEOUT)?;
    if code != 0 && !force {
        if stderr_tail.is_empty() {
            bail!(
                "teardown command `{}` exited with status {code} (pass --force to ignore)",
                teardown.join(" ")
            );
        }
        bail!(
            "teardown command `{}` exited with status {code} (pass --force to ignore): {stderr_tail}",
            teardown.join(" ")
        );
    }
    Ok(Some(code))
}

/// Gracefully stop processes whose `cwd` is inside `worktree_path`.
///
/// Processes whose `cwd` is outside `worktree_path` (matched solely via `open_fd`)
/// are never signaled; their PIDs are returned in `remaining_pids` and
/// `external_fd_pids` so the caller can safely skip the worktree.
pub fn terminate_worktree_processes(
    worktree_path: &Path,
    all_worktree_paths: &[PathBuf],
    force: bool,
) -> Result<StopReport> {
    let scope_paths: Vec<PathBuf> = if all_worktree_paths.is_empty() {
        vec![worktree_path.to_path_buf()]
    } else if all_worktree_paths.iter().any(|p| p == worktree_path) {
        all_worktree_paths.to_vec()
    } else {
        let mut combined = all_worktree_paths.to_vec();
        combined.push(worktree_path.to_path_buf());
        combined
    };

    let mut report = StopReport::default();

    let initial = inspect_worktree_processes(&scope_paths)
        .remove(worktree_path)
        .unwrap_or_default();
    if initial.is_empty() {
        return Ok(report);
    }

    if let Some(anc) = initial.iter().find(|p| p.is_caller_ancestor) {
        bail!(
            "refusing to stop caller ancestor process {} ({}) inside {}",
            anc.pid,
            anc.comm,
            worktree_path.display()
        );
    }

    let killable: Vec<&WorktreeProcess> =
        initial.iter().filter(|p| p.match_kind == "cwd").collect();
    let external_only: Vec<u32> = initial
        .iter()
        .filter(|p| p.match_kind != "cwd")
        .map(|p| p.pid)
        .collect();

    if killable.is_empty() {
        report.remaining_pids = external_only.clone();
        report.external_fd_pids = external_only;
        return Ok(report);
    }

    for proc_info in &killable {
        if send_signal_verified(proc_info.pid, proc_info.starttime, libc::SIGTERM) {
            report.signaled_pids.push(proc_info.pid);
        }
    }

    let mut survivors = wait_until_exited(worktree_path, &scope_paths, SIGTERM_GRACE);
    if !survivors.is_empty() && force {
        if let Some(anc) = survivors.iter().find(|p| p.is_caller_ancestor) {
            bail!(
                "refusing to force-kill caller ancestor process {} ({}) inside {}",
                anc.pid,
                anc.comm,
                worktree_path.display()
            );
        }
        let mut sent_sigkill = false;
        for proc_info in &survivors {
            if proc_info.match_kind != "cwd" {
                continue;
            }
            if send_signal_verified(proc_info.pid, proc_info.starttime, libc::SIGKILL) {
                report.force_killed_pids.push(proc_info.pid);
                sent_sigkill = true;
            }
        }
        if sent_sigkill {
            survivors = wait_until_exited(worktree_path, &scope_paths, SIGKILL_GRACE);
        }
    }

    report.external_fd_pids = survivors
        .iter()
        .filter(|p| p.match_kind != "cwd")
        .map(|p| p.pid)
        .collect();
    report.remaining_pids = survivors.iter().map(|p| p.pid).collect();
    Ok(report)
}

/// Run an optional teardown hook, then gracefully stop remaining `cwd` processes in `worktree_path`.
pub fn stop_worktree_processes(
    worktree_path: &Path,
    teardown: Option<&[String]>,
    env_vars: &[(String, String)],
    force: bool,
) -> Result<StopReport> {
    let mut teardown_ran = false;
    let mut teardown_exit_code = None;
    if let Some(argv) = teardown
        && let Some(code) = run_teardown_hook(worktree_path, argv, env_vars, force)?
    {
        teardown_ran = true;
        teardown_exit_code = Some(code);
    }

    let mut report =
        terminate_worktree_processes(worktree_path, &[worktree_path.to_path_buf()], force)?;
    report.teardown_ran = teardown_ran;
    report.teardown_exit_code = teardown_exit_code;
    Ok(report)
}

fn spawn_stderr_drainer(
    mut stderr: std::process::ChildStderr,
) -> (Arc<Mutex<VecDeque<u8>>>, mpsc::Receiver<()>) {
    let tail = Arc::new(Mutex::new(VecDeque::with_capacity(
        TEARDOWN_STDERR_TAIL_BYTES,
    )));
    let tail_clone = Arc::clone(&tail);
    let (done_tx, done_rx) = mpsc::sync_channel(1);
    std::thread::spawn(move || {
        let mut buf = [0u8; 4096];
        loop {
            match stderr.read(&mut buf) {
                Ok(0) | Err(_) => break,
                Ok(n) => {
                    if let Ok(mut guard) = tail_clone.lock() {
                        for &b in &buf[..n] {
                            if guard.len() >= TEARDOWN_STDERR_TAIL_BYTES {
                                guard.pop_front();
                            }
                            guard.push_back(b);
                        }
                    }
                }
            }
        }
        let _ = done_tx.try_send(());
    });
    (tail, done_rx)
}

fn collect_stderr_tail(tail: &Arc<Mutex<VecDeque<u8>>>, done_rx: mpsc::Receiver<()>) -> String {
    // Wait briefly for the reader thread to finish draining EOF without blocking
    // indefinitely if an unrelated grandchild inherited the pipe.
    let _ = done_rx.recv_timeout(Duration::from_millis(200));
    let bytes: Vec<u8> = tail
        .lock()
        .map(|g| g.iter().copied().collect())
        .unwrap_or_default();
    String::from_utf8_lossy(&bytes).trim().to_owned()
}

fn kill_process_group(pgid: u32, sig: libc::c_int) {
    if pgid <= 1 || pgid == std::process::id() {
        return;
    }
    #[cfg(unix)]
    {
        // SAFETY: `pgid` was isolated in its own process group via `process_group(0)`
        // and validated to be > 1 and distinct from our own PID.
        let _ = unsafe { libc::killpg(pgid as libc::pid_t, sig) };
    }
}

fn is_sensitive_env_key(key: &str) -> bool {
    let upper = key.to_ascii_uppercase();
    upper.contains("PASSWORD")
        || upper.contains("SECRET")
        || upper.contains("TOKEN")
        || upper.contains("API_KEY")
        || matches!(
            upper.as_str(),
            "SSH_AUTH_SOCK"
                | "SSH_AGENT_PID"
                | "AWS_ACCESS_KEY_ID"
                | "AWS_SECRET_ACCESS_KEY"
                | "AWS_SESSION_TOKEN"
        )
}

fn run_teardown_with_timeout(
    worktree_path: &Path,
    prog: &str,
    args: &[String],
    env_vars: &[(String, String)],
    timeout: Duration,
) -> Result<(i32, String)> {
    let filtered_env: Vec<(String, String)> = std::env::vars()
        .filter(|(k, _)| !is_sensitive_env_key(k))
        .collect();
    let mut cmd = Command::new(prog);
    cmd.args(args)
        .current_dir(worktree_path)
        .env_clear()
        .envs(filtered_env)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::piped());
    #[cfg(unix)]
    cmd.process_group(0);
    for (k, v) in env_vars {
        cmd.env(k, v);
    }
    let mut child = cmd
        .spawn()
        .with_context(|| format!("spawn teardown `{prog}` in {}", worktree_path.display()))?;
    let pgid = child.id();
    let events = crate::events::Events::child(&child);
    let drainer = child.stderr.take().map(spawn_stderr_drainer);

    let deadline = Instant::now() + timeout;
    loop {
        if let Some(status) = child.try_wait()? {
            let tail = drainer
                .map(|(t, rx)| collect_stderr_tail(&t, rx))
                .unwrap_or_default();
            return Ok((status.code().unwrap_or(1), tail));
        }
        if Instant::now() >= deadline {
            kill_process_group(pgid, libc::SIGTERM);
            let kill_deadline = Instant::now() + Duration::from_millis(200);
            let mut exited = false;
            while Instant::now() < kill_deadline {
                if child.try_wait()?.is_some() {
                    exited = true;
                    break;
                }
                events.wait(kill_deadline.saturating_duration_since(Instant::now()));
            }
            // Always SIGKILL the entire process group on timeout so any grandchildren
            // (even if the group leader already exited on SIGTERM) are terminated too.
            kill_process_group(pgid, libc::SIGKILL);
            if !exited {
                let _ = child.kill();
                let _ = child.wait();
            }
            let tail = drainer
                .map(|(t, rx)| collect_stderr_tail(&t, rx))
                .unwrap_or_default();
            if tail.is_empty() {
                bail!(
                    "teardown command `{prog}` timed out after {:.1}s",
                    timeout.as_secs_f64()
                );
            }
            bail!(
                "teardown command `{prog}` timed out after {:.1}s: {tail}",
                timeout.as_secs_f64()
            );
        }
        events.wait(deadline.saturating_duration_since(Instant::now()));
    }
}

fn send_signal_verified(pid: u32, expected_starttime: u64, sig: libc::c_int) -> bool {
    if pid <= 1 || pid == std::process::id() || expected_starttime == 0 {
        return false;
    }
    #[cfg(target_os = "linux")]
    {
        let proc_dir = PathBuf::from(format!("/proc/{pid}"));
        let Some(current) = read_proc_stat(&proc_dir) else {
            return false;
        };
        if current.starttime != expected_starttime {
            return false;
        }
    }
    // SAFETY: `kill(pid, sig)` with validated positive PID whose `/proc/<pid>/stat`
    // starttime was just verified against the inspected snapshot.
    let rc = unsafe { libc::kill(pid as libc::pid_t, sig) };
    rc == 0
}

fn wait_until_exited(
    worktree_path: &Path,
    all_worktree_paths: &[PathBuf],
    grace: Duration,
) -> Vec<WorktreeProcess> {
    let deadline = Instant::now() + grace;
    loop {
        let live = inspect_worktree_processes(all_worktree_paths)
            .remove(worktree_path)
            .unwrap_or_default();
        if live.is_empty() || Instant::now() >= deadline {
            return live;
        }
        crate::wait_for_child_exit(
            live.iter().map(|p| p.pid),
            deadline
                .saturating_duration_since(Instant::now())
                .min(Duration::from_secs(1)),
        );
    }
}

fn strip_deleted_suffix(path: PathBuf) -> PathBuf {
    if let Some(s) = path.to_str()
        && let Some(stripped) = s.strip_suffix(" (deleted)")
    {
        return PathBuf::from(stripped);
    }
    path
}

fn caller_ancestors(start_pid: u32) -> BTreeSet<u32> {
    let mut out = BTreeSet::new();
    let mut current = start_pid;
    for _ in 0..64 {
        out.insert(current);
        let proc_dir = PathBuf::from(format!("/proc/{current}"));
        let Some(stat) = read_proc_stat(&proc_dir) else {
            break;
        };
        if stat.ppid <= 1 || out.contains(&stat.ppid) {
            break;
        }
        current = stat.ppid;
    }
    out
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct ProcStat {
    comm: String,
    ppid: u32,
    starttime: u64,
}

fn read_proc_stat(proc_dir: &Path) -> Option<ProcStat> {
    let raw = fs::read_to_string(proc_dir.join("stat")).ok()?;
    parse_proc_stat(&raw)
}

fn parse_proc_stat(raw: &str) -> Option<ProcStat> {
    let open = raw.find('(')?;
    let close = raw.rfind(')')?;
    if close <= open {
        return None;
    }
    let comm = raw[open + 1..close].to_owned();
    let rest = raw[close + 1..].trim_start();
    let mut fields = rest.split_whitespace();
    let _state = fields.next()?; // field 3 (index 0 after ')')
    let ppid = fields.next()?.parse::<u32>().ok()?; // field 4 (index 1 after ')')
    // Field 22 (`starttime`) is index 19 after ')'; 2 fields consumed so `nth(17)`.
    let starttime = fields.nth(17)?.parse::<u64>().ok()?;
    Some(ProcStat {
        comm,
        ppid,
        starttime,
    })
}

fn read_proc_cmdline(proc_dir: &Path) -> String {
    let Ok(bytes) = fs::read(proc_dir.join("cmdline")) else {
        return String::new();
    };
    if bytes.is_empty() {
        return String::new();
    }
    let parts: Vec<String> = bytes
        .split(|&b| b == 0)
        .filter(|slice| !slice.is_empty())
        .map(|slice| String::from_utf8_lossy(slice).into_owned())
        .collect();
    parts.join(" ")
}

fn parse_socket_inode(link_target: &str) -> Option<u64> {
    let inner = link_target.strip_prefix("socket:[")?.strip_suffix(']')?;
    inner.parse::<u64>().ok()
}

fn read_listening_sockets() -> HashMap<u64, PortBinding> {
    let mut map = HashMap::new();
    for (path, proto, is_v6, is_tcp) in [
        ("/proc/net/tcp", "tcp", false, true),
        ("/proc/net/tcp6", "tcp6", true, true),
        ("/proc/net/udp", "udp", false, false),
        ("/proc/net/udp6", "udp6", true, false),
    ] {
        if let Ok(content) = fs::read_to_string(path) {
            parse_proc_net_table(&content, proto, is_v6, is_tcp, &mut map);
        }
    }
    map
}

fn parse_proc_net_table(
    content: &str,
    proto: &str,
    is_v6: bool,
    is_tcp: bool,
    out: &mut HashMap<u64, PortBinding>,
) {
    for line in content.lines().skip(1) {
        let fields: Vec<&str> = line.split_whitespace().collect();
        if fields.len() < 10 {
            continue;
        }
        let state = fields[3];
        // TCP LISTEN = 0A; bound UDP socket = 07.
        let is_listening = if is_tcp {
            state.eq_ignore_ascii_case("0A")
        } else {
            state.eq_ignore_ascii_case("07")
        };
        if !is_listening {
            continue;
        }
        let Ok(inode) = fields[9].parse::<u64>() else {
            continue;
        };
        if inode == 0 {
            continue;
        }
        let Some((addr, port)) = parse_hex_addr_port(fields[1], is_v6) else {
            continue;
        };
        if port == 0 {
            continue;
        }
        out.insert(
            inode,
            PortBinding {
                proto: proto.to_owned(),
                local_addr: addr,
                port,
            },
        );
    }
}

fn parse_hex_addr_port(spec: &str, is_v6: bool) -> Option<(String, u16)> {
    let (addr_hex, port_hex) = spec.split_once(':')?;
    let port = u16::from_str_radix(port_hex, 16).ok()?;
    // Linux `/proc/net/{tcp,tcp6,udp,udp6}` formats each 32-bit address word in
    // native host byte order directly from the kernel struct bytes.
    if !is_v6 {
        if addr_hex.len() != 8 {
            return None;
        }
        let raw = u32::from_str_radix(addr_hex, 16).ok()?;
        let ip = Ipv4Addr::from(raw.to_ne_bytes());
        Some((ip.to_string(), port))
    } else {
        if addr_hex.len() != 32 {
            return None;
        }
        let mut bytes = [0u8; 16];
        for chunk in 0..4 {
            let word = u32::from_str_radix(&addr_hex[chunk * 8..(chunk + 1) * 8], 16).ok()?;
            let ne = word.to_ne_bytes();
            bytes[chunk * 4..chunk * 4 + 4].copy_from_slice(&ne);
        }
        Some((Ipv6Addr::from(bytes).to_string(), port))
    }
}

#[cfg(all(test, target_os = "linux"))]
#[path = "../../../test-support/process_state.rs"]
mod process_state;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_proc_stat_with_spaces_parens_and_starttime() {
        let line = "12345 (node (vite)) S 9876 12345 9876 0 -1 4194304 10 0 0 0 1 2 0 0 20 0 4 0 987654321 1000 50";
        let stat = parse_proc_stat(line).unwrap();
        assert_eq!(stat.comm, "node (vite)");
        assert_eq!(stat.ppid, 9876);
        assert_eq!(stat.starttime, 987654321);
    }

    #[test]
    fn parses_proc_net_tcp_and_tcp6_listening_sockets() {
        let tcp = "\
  sl  local_address rem_address   st tx_queue rx_queue tr tm->when retrnsmt   uid  timeout inode
   0: 0100007F:1435 00000000:0000 0A 00000000:00000000 00:00000000 00000000  1000        0 54321
   1: 0100007F:9999 0100007F:1435 01 00000000:00000000 00:00000000 00000000  1000        0 99999
";
        let mut map = HashMap::new();
        parse_proc_net_table(tcp, "tcp", false, true, &mut map);
        assert_eq!(map.len(), 1);
        let b = &map[&54321];
        assert_eq!(b.proto, "tcp");
        assert_eq!(b.local_addr, "127.0.0.1");
        assert_eq!(b.port, 0x1435);

        let tcp6 = "\
  sl  local_address                         remote_address                        st tx_queue rx_queue tr tm->when retrnsmt   uid  timeout inode
   0: 00000000000000000000000001000000:1F90 00000000000000000000000000000000:0000 0A 00000000:00000000 00:00000000 00000000  1000        0 77777
";
        parse_proc_net_table(tcp6, "tcp6", true, true, &mut map);
        let b6 = &map[&77777];
        assert_eq!(b6.proto, "tcp6");
        assert_eq!(b6.local_addr, "::1");
        assert_eq!(b6.port, 8080);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn detects_child_process_and_stops_it_cleanly() {
        let td = tempfile::tempdir().unwrap();
        let wt = fs::canonicalize(td.path()).unwrap();
        let mut child = Command::new("sleep")
            .arg("30")
            .current_dir(&wt)
            .spawn()
            .expect("spawn sleep");
        let child_pid = child.id();

        let procs = inspect_worktree_processes(std::slice::from_ref(&wt))
            .remove(&wt)
            .unwrap_or_default();
        assert!(
            procs
                .iter()
                .any(|p| p.pid == child_pid && p.match_kind == "cwd" && p.starttime > 0),
            "expected to detect sleep pid {child_pid} with starttime in {procs:?}"
        );

        let marker = wt.join("teardown.ran");
        let teardown = vec![
            "sh".to_owned(),
            "-c".to_owned(),
            format!(
                "printf '%s' \"$ORDER_UP_WORKTREE_ID\" > {}",
                marker.display()
            ),
        ];
        let env = vec![("ORDER_UP_WORKTREE_ID".to_owned(), "deadbeef".to_owned())];
        let report = stop_worktree_processes(&wt, Some(&teardown), &env, false).unwrap();
        let _ = child.wait();
        assert!(report.teardown_ran);
        assert_eq!(report.teardown_exit_code, Some(0));
        assert!(report.signaled_pids.contains(&child_pid));
        assert!(report.remaining_pids.is_empty());
        assert_eq!(fs::read_to_string(marker).unwrap(), "deadbeef");
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn longest_prefix_match_assigns_nested_worktree_process_only_to_child() {
        let td = tempfile::tempdir().unwrap();
        let parent = fs::canonicalize(td.path()).unwrap();
        let child_wt = parent.join(".worktrees/nested");
        fs::create_dir_all(&child_wt).unwrap();
        let child_wt = fs::canonicalize(&child_wt).unwrap();

        let mut proc_child = Command::new("sleep")
            .arg("30")
            .current_dir(&child_wt)
            .spawn()
            .expect("spawn sleep");
        let pid = proc_child.id();

        let map = inspect_worktree_processes(&[parent.clone(), child_wt.clone()]);
        let _ = proc_child.kill();
        let _ = proc_child.wait();

        assert!(
            map[&child_wt]
                .iter()
                .any(|p| p.pid == pid && p.match_kind == "cwd"),
            "expected pid {pid} in child worktree: {:?}",
            map[&child_wt]
        );
        assert!(
            !map[&parent].iter().any(|p| p.pid == pid),
            "nested child process {pid} must not be attributed to parent worktree: {:?}",
            map[&parent]
        );
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn does_not_kill_external_open_fd_process() {
        let td = tempfile::tempdir().unwrap();
        let outside = td.path().join("outside");
        let wt = td.path().join("wt");
        fs::create_dir_all(&outside).unwrap();
        fs::create_dir_all(&wt).unwrap();
        let outside = fs::canonicalize(&outside).unwrap();
        let wt = fs::canonicalize(&wt).unwrap();
        let target_file = wt.join("held.txt");
        fs::write(&target_file, "open").unwrap();

        let mut ext = Command::new("sh")
            .args([
                "-c",
                &format!("exec 3< '{}'; sleep 30", target_file.display()),
            ])
            .current_dir(&outside)
            .spawn()
            .expect("spawn external fd holder");
        let ext_pid = ext.id();

        let deadline = Instant::now() + Duration::from_secs(2);
        let mut detected = false;
        while Instant::now() < deadline {
            let procs = inspect_worktree_processes(std::slice::from_ref(&wt))
                .remove(&wt)
                .unwrap_or_default();
            if procs
                .iter()
                .any(|p| p.pid == ext_pid && p.match_kind == "open_fd")
            {
                detected = true;
                break;
            }
            std::thread::sleep(Duration::from_millis(25));
        }
        assert!(detected, "expected external pid {ext_pid} as open_fd");

        let report = stop_worktree_processes(&wt, None, &[], true).unwrap();
        assert!(
            report.signaled_pids.is_empty(),
            "must not SIGTERM open_fd process: {report:?}"
        );
        assert!(
            report.force_killed_pids.is_empty(),
            "must not SIGKILL open_fd process: {report:?}"
        );
        assert!(report.external_fd_pids.contains(&ext_pid));
        assert!(report.remaining_pids.contains(&ext_pid));
        assert!(
            ext.try_wait().unwrap().is_none(),
            "external open_fd process should still be alive"
        );

        let _ = ext.kill();
        let _ = ext.wait();
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn teardown_drains_over_64kib_stderr_without_deadlock_and_reports_tail() {
        let td = tempfile::tempdir().unwrap();
        let wt = fs::canonicalize(td.path()).unwrap();

        let ok_args = vec![
            "-c".to_owned(),
            "yes 0123456789abcdef0123456789abcdef | head -n 4500 >&2; echo END_OK >&2".to_owned(),
        ];
        let (code, tail) =
            run_teardown_with_timeout(&wt, "sh", &ok_args, &[], Duration::from_secs(5)).unwrap();
        assert_eq!(code, 0);
        assert!(tail.contains("END_OK"), "stderr tail was: {tail}");

        let fail_argv = vec![
            "sh".to_owned(),
            "-c".to_owned(),
            "yes 0123456789abcdef0123456789abcdef | head -n 4500 >&2; echo BOOM_TAIL >&2; exit 7"
                .to_owned(),
        ];
        let err = run_teardown_hook(&wt, &fail_argv, &[], false).unwrap_err();
        let msg = err.to_string();
        assert!(
            msg.contains("status 7") && msg.contains("BOOM_TAIL"),
            "unexpected teardown error: {msg}"
        );
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn teardown_timeout_kills_process_group_including_grandchildren() {
        let td = tempfile::tempdir().unwrap();
        let wt = fs::canonicalize(td.path()).unwrap();
        let pid_file = wt.join("grandchild.pid");

        let args = vec![
            "-c".to_owned(),
            format!(
                "sleep 30 & echo $! > '{}'; echo STUCK_ERR >&2; wait",
                pid_file.display()
            ),
        ];
        let err = run_teardown_with_timeout(&wt, "sh", &args, &[], Duration::from_millis(400))
            .unwrap_err();
        assert!(
            err.to_string().contains("timed out"),
            "expected timeout error, got: {err}"
        );

        let gc_pid: u32 = fs::read_to_string(&pid_file)
            .expect("grandchild pid file written")
            .trim()
            .parse()
            .expect("valid pid");
        let deadline = Instant::now() + Duration::from_secs(2);
        while Instant::now() < deadline {
            if !Path::new(&format!("/proc/{gc_pid}")).try_exists().unwrap() {
                return;
            }
            #[cfg(target_os = "linux")]
            if process_state::is_zombie(gc_pid) {
                return;
            }
            std::thread::sleep(Duration::from_millis(25));
        }
        panic!("grandchild pid {gc_pid} survived teardown process-group killpg");
    }

    #[test]
    fn sensitive_env_filter_scrubs_secrets_and_preserves_safe_vars() {
        assert!(is_sensitive_env_key("ORDER_UP_API_TOKEN"));
        assert!(is_sensitive_env_key("GITHUB_TOKEN"));
        assert!(is_sensitive_env_key("AWS_SECRET_ACCESS_KEY"));
        assert!(is_sensitive_env_key("DB_PASSWORD"));
        assert!(is_sensitive_env_key("OPENAI_API_KEY"));
        assert!(is_sensitive_env_key("SSH_AUTH_SOCK"));
        assert!(!is_sensitive_env_key("PATH"));
        assert!(!is_sensitive_env_key("HOME"));
        assert!(!is_sensitive_env_key("ORDER_UP_WORKTREE_ID"));
    }
}
