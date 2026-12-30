//! PTY-supervised `opencode` login probe (`nix/order-up-cook-login.sh`).
//!
//! Runs `order-up-cook-<provider> serve --hostname 127.0.0.1 --port 0` under a
//! pseudo-terminal from `/tmp` (with `PWD=/tmp` and `PASEO_AGENT_CWD` cleared)
//! so sending Ctrl-C (`0x03`) / closing the master relays SIGINT cleanly
//! through setuid `sudo` without `kill(2)` `EPERM`, reads the bound
//! `http://127.0.0.1:<port>` URL, runs `<client_bin> --server <url> run -m <model> <prompt>`
//! from `/tmp` with `PWD=/tmp`, and tears the helper server down cleanly.

use std::ffi::CStr;
use std::io::Write;
use std::os::unix::io::{FromRawFd, OwnedFd};
use std::os::unix::process::{CommandExt, ExitStatusExt};
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

use anyhow::{bail, Context, Result};
use regex::Regex;
use uuid::Uuid;

/// Working directory guaranteed to exist inside the `order-up-cook` sandbox.
/// Both `current_dir` and `PWD` must be pinned to this path because OpenCode
/// inspects inherited `PWD` when choosing its server-side directory.
const SANDBOX_PROBE_DIR: &str = "/tmp";

#[derive(Debug)]
struct ProbeOutput {
    exit_code: i32,
    stdout: Vec<u8>,
    stderr: Vec<u8>,
}

fn open_pty_pair() -> Result<(OwnedFd, OwnedFd)> {
    // SAFETY: standard POSIX pseudo-terminal allocation via `/dev/ptmx`.
    unsafe {
        let master = libc::posix_openpt(libc::O_RDWR | libc::O_NOCTTY | libc::O_CLOEXEC);
        if master < 0 {
            return Err(std::io::Error::last_os_error()).context("posix_openpt");
        }
        let master_fd = OwnedFd::from_raw_fd(master);
        if libc::grantpt(master) != 0 {
            return Err(std::io::Error::last_os_error()).context("grantpt");
        }
        if libc::unlockpt(master) != 0 {
            return Err(std::io::Error::last_os_error()).context("unlockpt");
        }
        let name_ptr = libc::ptsname(master);
        if name_ptr.is_null() {
            return Err(std::io::Error::last_os_error()).context("ptsname");
        }
        let slave = libc::open(name_ptr, libc::O_RDWR | libc::O_NOCTTY);
        if slave < 0 {
            let name = CStr::from_ptr(name_ptr).to_string_lossy();
            return Err(std::io::Error::last_os_error())
                .with_context(|| format!("opening PTY slave {name}"));
        }
        let slave_fd = OwnedFd::from_raw_fd(slave);
        Ok((master_fd, slave_fd))
    }
}

pub fn run_opencode_probe(provider: &str, client_bin: &str, model: &str, prompt: &str) -> i32 {
    let server_bin = format!("order-up-cook-{provider}");
    match run_probe_with_server_bin(&server_bin, client_bin, model, prompt) {
        Ok(output) => {
            if !output.stderr.is_empty() {
                let _ = std::io::stderr().write_all(&output.stderr);
            }
            if !output.stdout.is_empty() {
                let _ = std::io::stdout().write_all(&output.stdout);
            }
            output.exit_code
        }
        Err(err) => {
            eprintln!("opencode-probe: {err:#}");
            1
        }
    }
}

fn prepare_server_command(server_bin: &str, password: &str) -> Command {
    let mut cmd = Command::new(server_bin);
    cmd.args(["serve", "--hostname", "127.0.0.1", "--port", "0"])
        .current_dir(SANDBOX_PROBE_DIR)
        .env("PWD", SANDBOX_PROBE_DIR)
        .env_remove("PASEO_AGENT_CWD")
        .env("OPENCODE_PASSWORD", password);
    cmd
}

fn prepare_client_command(
    client_bin: &str,
    url: &str,
    model: &str,
    prompt: &str,
    password: &str,
) -> Command {
    let mut cmd = Command::new(client_bin);
    cmd.args(["--server", url, "run", "-m", model, prompt])
        .current_dir(SANDBOX_PROBE_DIR)
        .env("PWD", SANDBOX_PROBE_DIR)
        .env_remove("PASEO_AGENT_CWD")
        .env("OPENCODE_PASSWORD", password);
    cmd
}

fn run_probe_with_server_bin(
    server_bin: &str,
    client_bin: &str,
    model: &str,
    prompt: &str,
) -> Result<ProbeOutput> {
    use std::os::unix::io::AsRawFd;

    let pw = format!("{}{}", Uuid::new_v4().simple(), Uuid::new_v4().simple());
    let (master_fd, slave_fd) = open_pty_pair()?;

    let slave_raw = slave_fd.as_raw_fd();
    let slave_in = slave_fd.try_clone().context("dup PTY slave stdin")?;
    let slave_out = slave_fd.try_clone().context("dup PTY slave stdout")?;
    let slave_err = slave_fd;

    let mut srv_cmd = prepare_server_command(server_bin, &pw);
    srv_cmd
        .stdin(Stdio::from(slave_in))
        .stdout(Stdio::from(slave_out))
        .stderr(Stdio::from(slave_err));

    // SAFETY: `pre_exec` runs async-signal-safe `setsid` and `ioctl(TIOCSCTTY)` in the child.
    unsafe {
        srv_cmd.pre_exec(move || {
            if libc::setsid() < 0 {
                return Err(std::io::Error::last_os_error());
            }
            if libc::ioctl(slave_raw, libc::TIOCSCTTY as _, 0) < 0 {
                return Err(std::io::Error::last_os_error());
            }
            Ok(())
        });
    }

    let mut srv = srv_cmd
        .spawn()
        .with_context(|| format!("spawning {server_bin} serve"))?;

    let master_raw = master_fd.as_raw_fd();
    static URL_RE: std::sync::OnceLock<Regex> = std::sync::OnceLock::new();
    let url_re = URL_RE.get_or_init(|| {
        Regex::new(r"http://127\.0\.0\.1:(\d+)").expect("valid loopback URL regex")
    });
    let mut buf: Vec<u8> = Vec::new();
    let mut bound_url: Option<String> = None;
    let deadline = Instant::now() + Duration::from_secs(20);

    let outcome = (|| -> Result<ProbeOutput> {
        while Instant::now() < deadline {
            let mut pfd = libc::pollfd {
                fd: master_raw,
                events: libc::POLLIN,
                revents: 0,
            };
            // SAFETY: polling valid open `master_raw` fd.
            let ready = unsafe { libc::poll(&mut pfd, 1, 200) };
            if ready > 0 && (pfd.revents & (libc::POLLIN | libc::POLLHUP)) != 0 {
                let mut chunk = [0u8; 4096];
                // SAFETY: reading into stack buffer from valid `master_raw` fd.
                let n = unsafe { libc::read(master_raw, chunk.as_mut_ptr().cast(), chunk.len()) };
                if n <= 0 {
                    break;
                }
                buf.extend_from_slice(&chunk[..n as usize]);
                let text = String::from_utf8_lossy(&buf);
                if let Some(m) = url_re.find(&text) {
                    bound_url = Some(m.as_str().to_string());
                    break;
                }
            }
            if srv.try_wait()?.is_some() {
                break;
            }
        }

        let Some(url) = bound_url else {
            let tail = String::from_utf8_lossy(&buf);
            let start = tail.len().saturating_sub(1000);
            return Ok(ProbeOutput {
                exit_code: 1,
                stdout: Vec::new(),
                stderr: tail.as_bytes()[start..].to_vec(),
            });
        };

        let mut client = prepare_client_command(client_bin, &url, model, prompt, &pw)
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .with_context(|| format!("spawning {client_bin}"))?;

        let client_deadline = Instant::now() + Duration::from_secs(180);
        let status = loop {
            if let Some(st) = client.try_wait()? {
                break st;
            }
            if Instant::now() >= client_deadline {
                let _ = client.kill();
                let _ = client.wait();
                bail!("{client_bin} timed out after 180s");
            }
            order_up_gate::wait_for_child_exit(
                [client.id()],
                client_deadline.saturating_duration_since(Instant::now()),
            );
        };
        let output = client.wait_with_output()?;
        Ok(ProbeOutput {
            exit_code: status
                .code()
                .unwrap_or_else(|| 128 + status.signal().unwrap_or(1)),
            stdout: output.stdout,
            stderr: output.stderr,
        })
    })();

    // Send Ctrl-C over the PTY and close master so the helper server stops cleanly.
    // SAFETY: writing one ETX byte to valid `master_raw`.
    unsafe {
        let etx: u8 = 0x03;
        let _ = libc::write(master_raw, (&etx as *const u8).cast(), 1);
    }
    drop(master_fd);

    let stop_deadline = Instant::now() + Duration::from_secs(5);
    while Instant::now() < stop_deadline {
        if srv.try_wait().ok().flatten().is_some() {
            break;
        }
        order_up_gate::wait_for_child_exit(
            [srv.id()],
            stop_deadline.saturating_duration_since(Instant::now()),
        );
    }
    let _ = srv.try_wait();

    outcome
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;
    use std::os::unix::fs::PermissionsExt;

    fn write_executable(path: &std::path::Path, script: &str) {
        fs::write(path, script).expect("write fixture script");
        let mut perms = fs::metadata(path).expect("stat fixture").permissions();
        perms.set_mode(0o755);
        fs::set_permissions(path, perms).expect("chmod fixture");
    }

    fn redact_password_lines(text: &str) -> String {
        text.lines()
            .map(|line| {
                if line.starts_with("pw=") {
                    "pw=[REDACTED]"
                } else {
                    line
                }
            })
            .collect::<Vec<_>>()
            .join("\n")
    }

    #[test]
    fn prepared_commands_pin_pwd_and_remove_paseo_agent_cwd_before_shell_startup() {
        let srv = prepare_server_command("/bin/opencode", "fixture-password");
        assert_eq!(
            srv.get_current_dir(),
            Some(std::path::Path::new(SANDBOX_PROBE_DIR))
        );
        let srv_envs: Vec<(&std::ffi::OsStr, Option<&std::ffi::OsStr>)> = srv.get_envs().collect();
        assert!(
            srv_envs.contains(&(
                std::ffi::OsStr::new("PWD"),
                Some(std::ffi::OsStr::new(SANDBOX_PROBE_DIR)),
            )),
            "server command must explicitly set PWD=/tmp before shell normalization"
        );
        assert!(
            srv_envs.contains(&(std::ffi::OsStr::new("PASEO_AGENT_CWD"), None)),
            "server command must explicitly remove inherited PASEO_AGENT_CWD"
        );

        let cli = prepare_client_command(
            "/bin/opencode",
            "http://127.0.0.1:41234",
            "maple/kimi-k2-5",
            "Reply with OK",
            "fixture-password",
        );
        assert_eq!(
            cli.get_current_dir(),
            Some(std::path::Path::new(SANDBOX_PROBE_DIR))
        );
        let cli_envs: Vec<(&std::ffi::OsStr, Option<&std::ffi::OsStr>)> = cli.get_envs().collect();
        assert!(
            cli_envs.contains(&(
                std::ffi::OsStr::new("PWD"),
                Some(std::ffi::OsStr::new(SANDBOX_PROBE_DIR)),
            )),
            "client command must explicitly set PWD=/tmp before shell normalization"
        );
        assert!(
            cli_envs.contains(&(std::ffi::OsStr::new("PASEO_AGENT_CWD"), None)),
            "client command must explicitly remove inherited PASEO_AGENT_CWD"
        );
    }

    #[test]
    fn probe_pins_sandbox_cwd_and_pwd_for_server_and_client() {
        let dir = tempfile::tempdir().expect("tempdir");
        let server_record = dir.path().join("server.record");
        let client_record = dir.path().join("client.record");
        let server_bin = dir.path().join("fake-server");
        let client_bin = dir.path().join("fake-client");

        write_executable(
            &server_bin,
            &format!(
                r#"#!/bin/sh
set -eu
trap 'exit 0' INT TERM
{{
  printf 'real_pwd=%s\n' "$(pwd -P)"
  printf 'env_pwd=%s\n' "${{PWD:-}}"
  printf 'paseo_cwd=%s\n' "${{PASEO_AGENT_CWD:-<unset>}}"
  printf 'pw=%s\n' "${{OPENCODE_PASSWORD:-}}"
  printf 'args=%s\n' "$*"
}} > "{}"
printf 'opencode server listening on http://127.0.0.1:41234\n'
while IFS= read -r _; do :; done
"#,
                server_record.display()
            ),
        );

        write_executable(
            &client_bin,
            &format!(
                r#"#!/bin/sh
set -eu
{{
  printf 'real_pwd=%s\n' "$(pwd -P)"
  printf 'env_pwd=%s\n' "${{PWD:-}}"
  printf 'paseo_cwd=%s\n' "${{PASEO_AGENT_CWD:-<unset>}}"
  printf 'pw=%s\n' "${{OPENCODE_PASSWORD:-}}"
  printf 'args=%s\n' "$*"
}} > "{}"
printf 'OK\n'
"#,
                client_record.display()
            ),
        );

        let caller_dir = std::env::current_dir().expect("caller cwd");
        let out = run_probe_with_server_bin(
            server_bin.to_str().expect("server utf8"),
            client_bin.to_str().expect("client utf8"),
            "maple/kimi-k2-5",
            "Reply with OK",
        )
        .expect("probe run");

        assert_eq!(
            out.exit_code,
            0,
            "stderr: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        assert_eq!(String::from_utf8_lossy(&out.stdout).trim(), "OK");
        assert_eq!(
            std::env::current_dir().expect("caller cwd after"),
            caller_dir,
            "probe must not mutate caller cwd"
        );

        let expected_tmp = fs::canonicalize(SANDBOX_PROBE_DIR)
            .expect("canonical /tmp")
            .display()
            .to_string();
        let srv_text = fs::read_to_string(&server_record).expect("read server record");
        let cli_text = fs::read_to_string(&client_record).expect("read client record");

        let srv_safe = redact_password_lines(&srv_text);
        let cli_safe = redact_password_lines(&cli_text);

        assert!(
            srv_text.contains(&format!("real_pwd={expected_tmp}\n")),
            "{srv_safe}"
        );
        assert!(srv_text.contains("env_pwd=/tmp\n"), "{srv_safe}");
        assert!(srv_text.contains("paseo_cwd=<unset>\n"), "{srv_safe}");
        assert!(
            srv_text.contains("args=serve --hostname 127.0.0.1 --port 0\n"),
            "{srv_safe}"
        );

        assert!(
            cli_text.contains(&format!("real_pwd={expected_tmp}\n")),
            "{cli_safe}"
        );
        assert!(cli_text.contains("env_pwd=/tmp\n"), "{cli_safe}");
        assert!(cli_text.contains("paseo_cwd=<unset>\n"), "{cli_safe}");
        assert!(
            cli_text.contains(
                "args=--server http://127.0.0.1:41234 run -m maple/kimi-k2-5 Reply with OK\n"
            ),
            "{cli_safe}"
        );

        let srv_pw = srv_text
            .lines()
            .find_map(|l| l.strip_prefix("pw="))
            .expect("server password");
        let cli_pw = cli_text
            .lines()
            .find_map(|l| l.strip_prefix("pw="))
            .expect("client password");
        assert!(!srv_pw.is_empty());
        assert!(
            srv_pw == cli_pw,
            "server and client must share the generated per-probe password"
        );
    }

    #[test]
    fn probe_reports_failure_when_server_exits_without_url() {
        let dir = tempfile::tempdir().expect("tempdir");
        let server_bin = dir.path().join("failing-server");
        let client_bin = dir.path().join("unused-client");

        write_executable(
            &server_bin,
            "#!/bin/sh\necho 'server failed to bind' >&2\nexit 1\n",
        );
        write_executable(&client_bin, "#!/bin/sh\nexit 99\n");

        let out = run_probe_with_server_bin(
            server_bin.to_str().expect("server utf8"),
            client_bin.to_str().expect("client utf8"),
            "fixture/model",
            "Reply with OK",
        )
        .expect("probe should return structured failure");

        assert_eq!(out.exit_code, 1);
        assert!(
            String::from_utf8_lossy(&out.stderr).contains("server failed to bind"),
            "stderr: {}",
            String::from_utf8_lossy(&out.stderr)
        );
    }
}
