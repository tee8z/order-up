//! Systemd boundaries for gate commands; cleanup completes before capacity is released.
//!

use std::collections::HashMap;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::Duration;

use anyhow::{Result, bail};
use serde_json::json;
use uuid::Uuid;

use crate::cleanup::cgroup_events_empty;

const EXCLUDED_ENV_KEYS: &[&str] = &[
    "INVOCATION_ID",
    "JOURNAL_STREAM",
    "NOTIFY_SOCKET",
    "LISTEN_PID",
    "LISTEN_FDS",
    "MANAGERPID",
    "SYSTEMD_EXEC_PID",
    "CARGO_BUILD_JOBS",
    "RUST_TEST_THREADS",
    "NEXTEST_TEST_THREADS",
    "HOST_JOBS_MEMORY_GB",
    "LAB_GATE_ACTIVE",
];

/// Ensure `systemd --user` calls find the user bus even in stripped agent shells.
pub fn user_systemd_env(environment: Option<&HashMap<String, String>>) -> HashMap<String, String> {
    let mut env: HashMap<String, String> = match environment {
        Some(map) => map.clone(),
        None => std::env::vars().collect(),
    };
    // SAFETY: `getuid` is always safe.
    let uid = unsafe { libc::getuid() };
    let mut runtime_dir = env
        .get("XDG_RUNTIME_DIR")
        .cloned()
        .filter(|s| !s.is_empty());
    if runtime_dir.is_none() {
        let candidate = PathBuf::from(format!("/run/user/{uid}"));
        if candidate.is_dir() {
            let s = candidate.to_string_lossy().into_owned();
            env.insert("XDG_RUNTIME_DIR".to_string(), s.clone());
            runtime_dir = Some(s);
        }
    }
    let has_bus = env
        .get("DBUS_SESSION_BUS_ADDRESS")
        .is_some_and(|s| !s.is_empty());
    if !has_bus && let Some(dir) = runtime_dir {
        let bus = Path::new(&dir).join("bus");
        if bus.exists() {
            env.insert(
                "DBUS_SESSION_BUS_ADDRESS".to_string(),
                format!("unix:path={}", bus.display()),
            );
        }
    }
    env
}

/// True when the current process is already running inside a `lab-gate` boundary.
pub fn inside_gate() -> bool {
    if std::env::var("LAB_GATE_ACTIVE")
        .ok()
        .is_some_and(|v| !v.is_empty())
    {
        return true;
    }
    inside_gate_from_cgroup(Path::new("/proc/self/cgroup"))
}

pub fn inside_gate_from_cgroup(cgroup_path: &Path) -> bool {
    let Ok(content) = std::fs::read_to_string(cgroup_path) else {
        return false;
    };
    content
        .replace('\n', "/")
        .split('/')
        .any(|part| part.starts_with("lab-gate-") && part.ends_with(".service"))
}

/// Find an executable on `$PATH` (like Python `shutil.which`).
pub fn which(binary: &str) -> Option<PathBuf> {
    let path_var = std::env::var_os("PATH")?;
    for dir in std::env::split_paths(&path_var) {
        let candidate = dir.join(binary);
        if candidate.is_file() {
            use std::os::unix::fs::PermissionsExt;
            if let Ok(meta) = std::fs::metadata(&candidate)
                && (meta.permissions().mode() & 0o111) != 0
            {
                return Some(candidate);
            }
        }
    }
    None
}

/// Small zram swap cushion (GiB) granted to non-exclusive Nix evaluations so
/// brief evaluator memory spikes spill into zram instead of immediately OOM-killing
/// at `MemoryMax`. Bounded so even 3 concurrent ordinary gates stay well inside zram.
pub const NIX_EVAL_SWAP_MAX_GB: usize = 4;

const NIX_BINARIES: &[&str] = &[
    "nix",
    "nix-build",
    "nix-instantiate",
    "nix-shell",
    "nix-eval-jobs",
    "nixos-rebuild",
];

const SHELL_BINARIES: &[&str] = &["sh", "bash", "dash", "zsh", "fish"];

const COMMAND_WRAPPERS: &[&str] = &[
    "env", "exec", "command", "builtin", "time", "nice", "ionice", "timeout", "nohup", "sudo",
];

fn basename(token: &str) -> &str {
    let trimmed = token.trim_matches(|c| c == '\'' || c == '"');
    Path::new(trimmed)
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or(trimmed)
}

fn is_env_assignment(token: &str) -> bool {
    let Some((name, _)) = token.split_once('=') else {
        return false;
    };
    let mut chars = name.chars();
    let Some(first) = chars.next() else {
        return false;
    };
    (first.is_ascii_alphabetic() || first == '_')
        && chars.all(|c| c.is_ascii_alphanumeric() || c == '_')
}

fn is_nix_binary(token: &str) -> bool {
    NIX_BINARIES.contains(&basename(token))
}

fn is_shell_binary(token: &str) -> bool {
    SHELL_BINARIES.contains(&basename(token))
}

/// True when a shell script string contains a command invoking a Nix binary.
fn script_runs_nix(script: &str) -> bool {
    // Split on shell command boundaries; inspect each simple command's head token
    // after skipping leading env assignments and trivial wrappers.
    for segment in script.split(['\n', ';', '|', '&', '(', ')', '`']) {
        let trimmed = segment.trim();
        if trimmed.is_empty() || trimmed.starts_with('#') {
            continue;
        }
        let mut iter = trimmed.split_whitespace().peekable();
        while let Some(tok) = iter.next() {
            if is_env_assignment(tok) {
                continue;
            }
            let base = basename(tok);
            if COMMAND_WRAPPERS.contains(&base) {
                // Skip option flags attached to the wrapper (e.g. `env -i`, `nice -n 10`).
                while let Some(&next) = iter.peek() {
                    if next == "--" {
                        iter.next();
                        break;
                    }
                    if next.starts_with('-') || is_env_assignment(next) {
                        iter.next();
                        // Skip a numeric/short argument for flags like `nice -n 10` or `timeout 60`.
                        if matches!(base, "nice" | "ionice" | "timeout")
                            && matches!(next, "-n" | "-c" | "-k" | "-s")
                        {
                            iter.next();
                        }
                    } else if base == "timeout"
                        && next.chars().next().is_some_and(|c| c.is_ascii_digit())
                    {
                        iter.next();
                    } else {
                        break;
                    }
                }
                continue;
            }
            if is_nix_binary(tok) {
                return true;
            }
            break;
        }
    }
    false
}

/// True when `command` invokes Nix directly or via a shell/wrapper command.
pub fn command_runs_nix(command: &[String]) -> bool {
    let mut i = 0;
    while i < command.len() {
        let tok = command[i].as_str();
        if is_env_assignment(tok) {
            i += 1;
            continue;
        }
        let base = basename(tok);
        if is_nix_binary(tok) {
            return true;
        }
        if COMMAND_WRAPPERS.contains(&base) {
            i += 1;
            while i < command.len() {
                let next = command[i].as_str();
                if next == "--" {
                    i += 1;
                    break;
                }
                if next.starts_with('-') || is_env_assignment(next) {
                    i += 1;
                    if matches!(base, "nice" | "ionice" | "timeout" | "env")
                        && matches!(next, "-n" | "-c" | "-k" | "-s" | "-u" | "-C")
                        && i < command.len()
                    {
                        i += 1;
                    }
                } else if base == "timeout"
                    && next.chars().next().is_some_and(|c| c.is_ascii_digit())
                {
                    i += 1;
                } else {
                    break;
                }
            }
            continue;
        }
        if is_shell_binary(tok) {
            // Look for `-c` (including combined flags like `-lc`, `-ec`, `-euoc`),
            // skipping option arguments such as `-o pipefail` / `-euo pipefail`.
            let mut j = i + 1;
            while j < command.len() {
                let arg = command[j].as_str();
                if arg == "--" {
                    break;
                }
                if arg.starts_with('-') && !arg.starts_with("--") && arg[1..].contains('c') {
                    if let Some(script) = command.get(j + 1) {
                        return script_runs_nix(script);
                    }
                    break;
                }
                if (arg.starts_with('-') || arg.starts_with('+'))
                    && !arg.starts_with("--")
                    && arg.ends_with('o')
                {
                    j += 2;
                    continue;
                }
                if !arg.starts_with('-') && !arg.starts_with('+') {
                    break;
                }
                j += 1;
            }
            return false;
        }
        // Wrapper scripts (e.g. `python3 gate_phase.py ... -- nix develop ...`) pass
        // the real command after `--`. Skip `cargo` so `cargo test -- nix` is not matched.
        if base != "cargo"
            && let Some(sep) = command[i + 1..].iter().position(|a| a == "--")
        {
            let after = &command[i + 1 + sep + 1..];
            if !after.is_empty() {
                return command_runs_nix(after);
            }
        }
        break;
    }
    false
}

/// Compute `MemorySwapMax` (in GiB) for a worker unit in `lane`.
/// Non-exclusive Nix evaluations receive a small zram swap cushion so brief evaluator
/// peaks spill into swap instead of hard-killing; exclusive gates and non-Nix commands
/// keep `MemorySwapMax=0`.
pub fn swap_max_gb_for_command(lane: &str, command: &[String]) -> usize {
    if lane != "exclusive" && command_runs_nix(command) {
        NIX_EVAL_SWAP_MAX_GB
    } else {
        0
    }
}

/// Build the `systemd-run --user` command wrapping `command` inside `unit`.
#[allow(clippy::too_many_arguments)]
pub fn unit_command(
    command: &[String],
    shape: (usize, usize, usize),
    unit: &str,
    bind: Option<&str>,
    owner: bool,
    environment: Option<&HashMap<String, String>>,
    runtime_max_secs: Option<u64>,
    swap_max_gb: usize,
) -> Result<Vec<String>> {
    let (_, memory, jobs) = shape;
    let swap_limit = if owner || swap_max_gb == 0 {
        "MemorySwapMax=0".into()
    } else {
        format!("MemorySwapMax={swap_max_gb}G")
    };
    // With MemorySwapMax=0, a MemoryHigh below MemoryMax livelocks whenever anonymous
    // RSS sits between them: the kernel cannot swap anon pages, evicts all file cache,
    // and throttles every allocation without ever hitting MemoryMax to OOM-kill.
    // Non-exclusive Nix evaluations instead use MemoryMax + a small MemorySwapMax zram
    // cushion paired with ManagedOOMMemoryPressure=kill.
    let mut argv: Vec<String> = vec![
        "systemd-run".into(),
        "--user".into(),
        "--wait".into(),
        "--pipe".into(),
        "--collect".into(),
        "--quiet".into(),
        "--same-dir".into(),
        "--expand-environment=no".into(),
        "--service-type=exec".into(),
        format!("--unit={unit}"),
        "-p".into(),
        if owner {
            "MemoryMax=64M".into()
        } else {
            format!("MemoryMax={memory}G")
        },
        "-p".into(),
        swap_limit,
        "-p".into(),
        "OOMPolicy=kill".into(),
        "-p".into(),
        format!("CPUQuota={}%", jobs * 100),
        "-p".into(),
        "CPUWeight=20".into(),
        "-p".into(),
        "IOWeight=20".into(),
        "-p".into(),
        "KillMode=control-group".into(),
        "-p".into(),
        "TimeoutStopSec=15s".into(),
    ];

    let env_lookup = |key: &str| -> Option<String> {
        match environment {
            Some(map) => map.get(key).cloned(),
            None => std::env::var(key).ok(),
        }
        .filter(|s| !s.is_empty())
    };
    let sccache_uds = if !owner
        && env_lookup("SCCACHE_SERVER_UDS").is_none()
        && env_lookup("SCCACHE_SERVER_PORT").is_none()
    {
        env_lookup("XDG_RUNTIME_DIR").and_then(|runtime_dir| {
            let stripped = unit.strip_suffix(".service").unwrap_or(unit);
            if stripped.is_empty() {
                return None;
            }
            let make_socket = |dir: &str| {
                Path::new(&runtime_dir)
                    .join(dir)
                    .join("sccache.sock")
                    .to_string_lossy()
                    .into_owned()
            };
            let direct_socket = make_socket(stripped);
            if direct_socket.len() < 104 {
                return Some((stripped.to_string(), direct_socket));
            }
            // Fall back to a deterministic short directory name so long unit names
            // never exceed UNIX_PATH_MAX or silently drop sccache isolation.
            let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
            for byte in unit.as_bytes() {
                hash ^= u64::from(*byte);
                hash = hash.wrapping_mul(0x0100_0000_01b3);
            }
            let short_dir = format!("lg-{hash:016x}");
            let short_socket = make_socket(&short_dir);
            (short_socket.len() < 104).then_some((short_dir, short_socket))
        })
    } else {
        None
    };

    if !owner {
        // Break page-cache thrashing near MemoryMax via systemd-oomd rather than stalling.
        argv.push("-p".into());
        argv.push("ManagedOOMMemoryPressure=kill".into());
        if let Some(secs) = runtime_max_secs.filter(|&s| s > 0) {
            // Kernel/systemd wall-clock backstop in case the supervisor is delayed.
            argv.push("-p".into());
            argv.push(format!("RuntimeMaxSec={secs}s"));
        }
        if let Some((ref dir_name, _)) = sccache_uds {
            // Isolate each gate's sccache server inside its own cgroup so concurrent
            // gates never share a daemon across memory limits or kill each other on exit.
            argv.push("-p".into());
            argv.push(format!("RuntimeDirectory={dir_name}"));
        }
    }
    if let Some(bind_unit) = bind {
        argv.push("-p".into());
        argv.push(format!("BindsTo={bind_unit}"));
        argv.push("-p".into());
        argv.push(format!("After={bind_unit}"));
    }
    if matches!(
        bind,
        Some("paseo-kitchen.service" | "order-up-server.service")
    ) {
        let Some(helper) = which("lab-gate-cleanup") else {
            bail!("Activate the restricted gate cleanup helper before kitchen verification");
        };
        let resolved = std::fs::canonicalize(&helper).unwrap_or(helper);
        argv.push("-p".into());
        argv.push(format!(
            "ExecStopPost=-/run/wrappers/bin/sudo -k -n {} --unit {}",
            resolved.display(),
            unit
        ));
    }

    // Values travel over D-Bus, not in process arguments.
    let force_no_incremental = !owner && env_lookup("RUSTC_WRAPPER").is_some();
    let mut keys: Vec<String> = match environment {
        Some(map) => map.keys().cloned().collect(),
        None => std::env::vars().map(|(k, _)| k).collect(),
    };
    keys.sort();
    for key in keys {
        if EXCLUDED_ENV_KEYS.contains(&key.as_str())
            || (force_no_incremental && key == "CARGO_INCREMENTAL")
        {
            continue;
        }
        argv.push(format!("--setenv={key}"));
    }
    argv.push(format!("--setenv=CARGO_BUILD_JOBS={jobs}"));
    argv.push(format!("--setenv=RUST_TEST_THREADS={jobs}"));
    argv.push(format!("--setenv=NEXTEST_TEST_THREADS={jobs}"));
    argv.push(format!("--setenv=HOST_JOBS_MEMORY_GB={memory}"));
    if !owner {
        argv.push("--setenv=LAB_GATE_ACTIVE=1".into());
        if force_no_incremental {
            // sccache prohibits CARGO_INCREMENTAL=1 and skips caching Cargo's default
            // incremental dev/test builds; force CARGO_INCREMENTAL=0 under a wrapper.
            argv.push("--setenv=CARGO_INCREMENTAL=0".into());
        }
        if let Some((_, ref socket)) = sccache_uds {
            argv.push(format!("--setenv=SCCACHE_SERVER_UDS={socket}"));
        }
    }
    argv.push("--".into());
    argv.extend(command.iter().cloned());
    Ok(argv)
}

/// Stop `unit` and verify its cgroup v2 `populated` flag drops to `0` before returning.
pub fn stop_unit(unit: &str) {
    // SAFETY: `getuid` is always safe.
    let uid = unsafe { libc::getuid() };
    let group = PathBuf::from(format!(
        "/sys/fs/cgroup/user.slice/user-{uid}.slice/user@{uid}.service/app.slice/{unit}"
    ));
    let mut bus_missing = 0u32;
    let mut events = crate::events::Events::default();
    events.watch(&group.join("cgroup.events"));

    loop {
        let env = user_systemd_env(None);
        let stopped = Command::new("systemctl")
            .args(["--user", "stop", unit])
            .env_clear()
            .envs(&env)
            .output();
        let state = Command::new("systemctl")
            .args(["--user", "show", unit, "-p", "LoadState", "--value"])
            .env_clear()
            .envs(&env)
            .output();

        let stopped_ok = stopped.as_ref().is_ok_and(|o| o.status.success());
        let not_found = state.as_ref().is_ok_and(|o| {
            o.status.success() && String::from_utf8_lossy(&o.stdout).trim() == "not-found"
        });

        if stopped_ok || not_found {
            bus_missing = 0;
            let populated = match std::fs::read_to_string(group.join("cgroup.events")) {
                Ok(content) => !cgroup_events_empty(&content).unwrap_or(false),
                Err(err) if err.kind() == std::io::ErrorKind::NotFound => false,
                Err(_) => true,
            };
            if !populated {
                return;
            }
            // User systemd cannot signal another UID's detached verifier children.
            // The installed root helper can drain only this operator's gate units.
            if let Some(helper) = which("lab-gate-cleanup") {
                let resolved = std::fs::canonicalize(&helper).unwrap_or(helper);
                if let Ok(mut child) = Command::new("/run/wrappers/bin/sudo")
                    .args(["-k", "-n"])
                    .arg(&resolved)
                    .stdin(Stdio::piped())
                    .stdout(Stdio::null())
                    .stderr(Stdio::null())
                    .spawn()
                {
                    if let Some(mut stdin) = child.stdin.take() {
                        let _ = stdin.write_all(json!({ "unit": unit }).to_string().as_bytes());
                    }
                    let _ = child.wait();
                }
            }
        } else {
            // If the user bus is genuinely absent and no cgroup exists for this unit
            // (for example, systemd-run failed before starting it), do not hang forever.
            let bus_present = env
                .get("XDG_RUNTIME_DIR")
                .is_some_and(|dir| Path::new(dir).join("bus").exists());
            if !bus_present && !group.exists() {
                bus_missing += 1;
                if bus_missing >= 5 {
                    return;
                }
            } else {
                bus_missing = 0;
            }
        }
        events.wait(Duration::from_secs(1));
    }
}

/// RAII wrapper around a bounded systemd transient unit. Calling `Drop` stops the
/// unit and waits until its cgroup drains.
pub struct BoundedCommand {
    unit: Option<String>,
    argv: Vec<String>,
}

impl BoundedCommand {
    pub fn new(
        command: &[String],
        shape: Option<(usize, usize, usize)>,
        bind: Option<&str>,
        environment: Option<&HashMap<String, String>>,
        runtime_max_secs: Option<u64>,
        swap_max_gb: usize,
    ) -> Result<Self> {
        let Some(shape) = shape else {
            return Ok(Self {
                unit: None,
                argv: command.to_vec(),
            });
        };
        let unit = format!("lab-gate-{}.service", Uuid::new_v4().simple());
        let argv = unit_command(
            command,
            shape,
            &unit,
            bind,
            false,
            environment,
            runtime_max_secs,
            swap_max_gb,
        )?;
        Ok(Self {
            unit: Some(unit),
            argv,
        })
    }

    pub fn argv(&self) -> &[String] {
        &self.argv
    }

    pub fn unit(&self) -> Option<&str> {
        self.unit.as_deref()
    }
}

impl Drop for BoundedCommand {
    fn drop(&mut self) {
        if let Some(unit) = self.unit.as_deref() {
            stop_unit(unit);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn inside_gate_detects_lab_gate_cgroup_unit() {
        let tmp = tempfile::tempdir().unwrap();
        let cg = tmp.path().join("cgroup");
        std::fs::write(
            &cg,
            "0::/user.slice/user-1000.slice/user@1000.service/app.slice/lab-gate-abc123.service\n",
        )
        .unwrap();
        assert!(inside_gate_from_cgroup(&cg));

        std::fs::write(
            &cg,
            "0::/user.slice/user-1000.slice/user@1000.service/app.slice/lab-job-abc.service\n",
        )
        .unwrap();
        assert!(!inside_gate_from_cgroup(&cg));
    }

    #[test]
    fn unit_command_sets_limits_and_filters_systemd_internal_env() {
        let mut env = HashMap::new();
        env.insert("PATH".to_string(), "/usr/bin".to_string());
        env.insert("INVOCATION_ID".to_string(), "drop-me".to_string());
        env.insert("CARGO_BUILD_JOBS".to_string(), "99".to_string());

        let worker = unit_command(
            &["cargo".into(), "test".into()],
            (1, 4, 3),
            "lab-gate-u1.service",
            Some("lab-gate-owner.service"),
            false,
            Some(&env),
            Some(1830),
            0,
        )
        .unwrap();

        assert!(worker.contains(&"MemoryMax=4G".to_string()));
        assert!(worker.contains(&"MemorySwapMax=0".to_string()));
        assert!(worker.contains(&"CPUQuota=300%".to_string()));
        assert!(worker.contains(&"ManagedOOMMemoryPressure=kill".to_string()));
        assert!(worker.contains(&"RuntimeMaxSec=1830s".to_string()));
        assert!(worker.contains(&"BindsTo=lab-gate-owner.service".to_string()));
        assert!(worker.contains(&"--setenv=PATH".to_string()));
        assert!(!worker.contains(&"--setenv=INVOCATION_ID".to_string()));
        assert!(worker.contains(&"--setenv=CARGO_BUILD_JOBS=3".to_string()));
        assert!(worker.contains(&"--setenv=HOST_JOBS_MEMORY_GB=4".to_string()));
        assert!(worker.contains(&"--setenv=LAB_GATE_ACTIVE=1".to_string()));

        let owner = unit_command(
            &["order-up-gate".into()],
            (1, 4, 3),
            "lab-gate-owner.service",
            None,
            true,
            Some(&env),
            Some(1830),
            NIX_EVAL_SWAP_MAX_GB,
        )
        .unwrap();
        assert!(owner.contains(&"MemoryMax=64M".to_string()));
        assert!(owner.contains(&"MemorySwapMax=0".to_string()));
        assert!(!owner.contains(&"ManagedOOMMemoryPressure=kill".to_string()));
        assert!(!owner.contains(&"RuntimeMaxSec=1830s".to_string()));
        assert!(!owner.contains(&"--setenv=LAB_GATE_ACTIVE=1".to_string()));
    }

    #[test]
    fn unit_command_isolates_sccache_socket_per_worker_unit() {
        let mut env = HashMap::new();
        env.insert("PATH".to_string(), "/usr/bin".to_string());
        env.insert("XDG_RUNTIME_DIR".to_string(), "/run/user/1000".to_string());

        let worker = unit_command(
            &["cargo".into(), "test".into()],
            (1, 6, 6),
            "lab-gate-u2.service",
            Some("lab-gate-owner.service"),
            false,
            Some(&env),
            None,
            0,
        )
        .unwrap();
        assert!(worker.contains(&"RuntimeDirectory=lab-gate-u2".to_string()));
        assert!(worker.contains(
            &"--setenv=SCCACHE_SERVER_UDS=/run/user/1000/lab-gate-u2/sccache.sock".to_string()
        ));

        let owner = unit_command(
            &["order-up-gate".into()],
            (1, 6, 6),
            "lab-gate-owner.service",
            None,
            true,
            Some(&env),
            None,
            0,
        )
        .unwrap();
        assert!(!owner.iter().any(|a| a.starts_with("RuntimeDirectory=")));
        assert!(!owner.iter().any(|a| a.contains("SCCACHE_SERVER_UDS=")));

        let mut custom = env.clone();
        custom.insert(
            "SCCACHE_SERVER_UDS".to_string(),
            "/tmp/custom.sock".to_string(),
        );
        let preserved = unit_command(
            &["cargo".into(), "test".into()],
            (1, 6, 6),
            "lab-gate-u3.service",
            None,
            false,
            Some(&custom),
            None,
            0,
        )
        .unwrap();
        assert!(!preserved.iter().any(|a| a.starts_with("RuntimeDirectory=")));
        assert!(preserved.contains(&"--setenv=SCCACHE_SERVER_UDS".to_string()));
        assert!(
            !preserved
                .iter()
                .any(|a| a.starts_with("--setenv=SCCACHE_SERVER_UDS="))
        );

        let long_unit = format!("lab-gate-{}.service", "a".repeat(90));
        let hashed = unit_command(
            &["cargo".into(), "test".into()],
            (1, 6, 6),
            &long_unit,
            None,
            false,
            Some(&env),
            None,
            0,
        )
        .unwrap();
        let uds_arg = hashed
            .iter()
            .find(|a| a.starts_with("--setenv=SCCACHE_SERVER_UDS="))
            .expect("long unit names still isolate sccache via hashed runtime dir");
        assert!(
            uds_arg
                .strip_prefix("--setenv=SCCACHE_SERVER_UDS=")
                .unwrap()
                .len()
                < 104
        );
        assert!(hashed.iter().any(|a| a.starts_with("RuntimeDirectory=lg-")));
    }

    #[test]
    fn unit_command_disables_cargo_incremental_when_rustc_wrapper_is_set() {
        let mut wrapped = HashMap::new();
        wrapped.insert("RUSTC_WRAPPER".to_string(), "/usr/bin/sccache".to_string());
        wrapped.insert("CARGO_INCREMENTAL".to_string(), "1".to_string());

        let worker = unit_command(
            &["cargo".into(), "test".into()],
            (1, 6, 4),
            "lab-gate-inc1.service",
            None,
            false,
            Some(&wrapped),
            None,
            0,
        )
        .unwrap();
        assert!(worker.contains(&"--setenv=CARGO_INCREMENTAL=0".to_string()));
        assert!(!worker.contains(&"--setenv=CARGO_INCREMENTAL".to_string()));

        let owner = unit_command(
            &["order-up-gate".into()],
            (1, 6, 4),
            "lab-gate-inc1-owner.service",
            None,
            true,
            Some(&wrapped),
            None,
            0,
        )
        .unwrap();
        assert!(!owner.contains(&"--setenv=CARGO_INCREMENTAL=0".to_string()));

        let mut unwrapped = HashMap::new();
        unwrapped.insert("CARGO_INCREMENTAL".to_string(), "1".to_string());
        let plain = unit_command(
            &["cargo".into(), "test".into()],
            (1, 6, 4),
            "lab-gate-inc2.service",
            None,
            false,
            Some(&unwrapped),
            None,
            0,
        )
        .unwrap();
        assert!(plain.contains(&"--setenv=CARGO_INCREMENTAL".to_string()));
        assert!(!plain.contains(&"--setenv=CARGO_INCREMENTAL=0".to_string()));
    }

    #[test]
    fn command_runs_nix_detects_direct_and_shell_invocations() {
        let cmd = |parts: &[&str]| parts.iter().map(|s| s.to_string()).collect::<Vec<_>>();

        assert!(command_runs_nix(&cmd(&["nix", "flake", "check"])));
        assert!(command_runs_nix(&cmd(&[
            "/nix/store/abc-nix-2.34/bin/nix",
            "build",
            ".#checks.x86_64-linux.home-lab-policy",
        ])));
        assert!(command_runs_nix(&cmd(&[
            "env",
            "NIX_CONFIG=experimental-features = flakes",
            "nix-build",
            "default.nix",
        ])));
        assert!(command_runs_nix(&cmd(&[
            "/run/current-system/sw/bin/bash",
            "-lc",
            "\nset -euo pipefail\ncd /tmp/repo\nnix flake check --no-update-lock-file --offline path:.\n",
        ])));
        assert!(command_runs_nix(&cmd(&[
            "sh",
            "-c",
            "cd /repo && FOO=1 nix eval .#foo",
        ])));
        assert!(command_runs_nix(&cmd(&[
            "/run/current-system/sw/bin/bash",
            "-euo",
            "pipefail",
            "-c",
            "\n  nix flake update order-up\n  nix build --no-link .#checks.x86_64-linux.home-lab-policy\n",
        ])));
        assert!(command_runs_nix(&cmd(&[
            "python3",
            "scripts/gate_phase.py",
            "--worker",
            "usage.json",
            "--",
            "nix",
            "develop",
            "-c",
            "cargo",
            "test",
        ])));

        assert!(!command_runs_nix(&cmd(&["cargo", "test", "--", "nix"])));
        assert!(!command_runs_nix(&cmd(&[
            "cargo", "test", "--", "nix_eval"
        ])));
        assert!(!command_runs_nix(&cmd(&[
            "bash",
            "-lc",
            "cd /repo && cargo test -- nix_something && echo phoenix",
        ])));
        assert!(!command_runs_nix(&cmd(&["pytest", "tests/test_nix.py"])));
    }

    #[test]
    fn swap_cushion_applies_only_to_non_exclusive_nix_evals() {
        let nix_cmd = vec!["nix".to_string(), "flake".to_string(), "check".to_string()];
        let cargo_cmd = vec!["cargo".to_string(), "test".to_string()];

        assert_eq!(
            swap_max_gb_for_command("ordinary", &nix_cmd),
            NIX_EVAL_SWAP_MAX_GB
        );
        assert_eq!(
            swap_max_gb_for_command("background", &nix_cmd),
            NIX_EVAL_SWAP_MAX_GB
        );
        assert_eq!(swap_max_gb_for_command("exclusive", &nix_cmd), 0);
        assert_eq!(swap_max_gb_for_command("ordinary", &cargo_cmd), 0);

        let worker = unit_command(
            &nix_cmd,
            (1, 6, 4),
            "lab-gate-nix1.service",
            Some("lab-gate-owner.service"),
            false,
            Some(&HashMap::new()),
            None,
            swap_max_gb_for_command("ordinary", &nix_cmd),
        )
        .unwrap();
        assert!(worker.contains(&"MemoryMax=6G".to_string()));
        assert!(worker.contains(&format!("MemorySwapMax={NIX_EVAL_SWAP_MAX_GB}G")));
        assert!(worker.contains(&"ManagedOOMMemoryPressure=kill".to_string()));
    }
}
