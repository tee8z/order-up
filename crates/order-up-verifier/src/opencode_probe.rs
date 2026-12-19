//! PTY-supervised `opencode` login probe (`nix/order-up-cook-login.sh`).
//!
//! Runs `order-up-cook-<provider> serve --hostname 127.0.0.1 --port 0` under a
//! pseudo-terminal so sending Ctrl-C (`0x03`) / closing the master relays SIGINT
//! cleanly through setuid `sudo` without `kill(2)` `EPERM`, reads the bound
//! `http://127.0.0.1:<port>` URL, runs `<client_bin> --server <url> run -m <model> <prompt>`
//! from `/tmp`, and tears the helper server down cleanly.

use std::ffi::CStr;
use std::io::Write;
use std::os::unix::io::{FromRawFd, OwnedFd};
use std::os::unix::process::{CommandExt, ExitStatusExt};
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

use anyhow::{bail, Context, Result};
use regex::Regex;
use uuid::Uuid;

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
    match run_inner(provider, client_bin, model, prompt) {
        Ok(code) => code,
        Err(err) => {
            eprintln!("opencode-probe: {err:#}");
            1
        }
    }
}

fn run_inner(provider: &str, client_bin: &str, model: &str, prompt: &str) -> Result<i32> {
    use std::os::unix::io::AsRawFd;

    let pw = format!("{}{}", Uuid::new_v4().simple(), Uuid::new_v4().simple());
    let (master_fd, slave_fd) = open_pty_pair()?;

    let slave_raw = slave_fd.as_raw_fd();
    let slave_in = slave_fd.try_clone().context("dup PTY slave stdin")?;
    let slave_out = slave_fd.try_clone().context("dup PTY slave stdout")?;
    let slave_err = slave_fd;

    let mut srv_cmd = Command::new(format!("order-up-cook-{provider}"));
    srv_cmd
        .args(["serve", "--hostname", "127.0.0.1", "--port", "0"])
        .env_remove("PASEO_AGENT_CWD")
        .env("OPENCODE_PASSWORD", &pw)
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
        .with_context(|| format!("spawning order-up-cook-{provider} serve"))?;

    let master_raw = master_fd.as_raw_fd();
    static URL_RE: std::sync::OnceLock<Regex> = std::sync::OnceLock::new();
    let url_re = URL_RE.get_or_init(|| {
        Regex::new(r"http://127\.0\.0\.1:(\d+)").expect("valid loopback URL regex")
    });
    let mut buf: Vec<u8> = Vec::new();
    let mut bound_url: Option<String> = None;
    let deadline = Instant::now() + Duration::from_secs(20);

    let outcome = (|| -> Result<i32> {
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
            let _ = std::io::stderr().write_all(&tail.as_bytes()[start..]);
            return Ok(1);
        };

        let mut client = Command::new(client_bin)
            .args(["--server", &url, "run", "-m", model, prompt])
            .current_dir("/tmp")
            .env("OPENCODE_PASSWORD", &pw)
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
        if !output.stderr.is_empty() {
            let _ = std::io::stderr().write_all(&output.stderr);
        }
        if !output.stdout.is_empty() {
            let _ = std::io::stdout().write_all(&output.stdout);
        }
        Ok(status
            .code()
            .unwrap_or_else(|| 128 + status.signal().unwrap_or(1)))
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
