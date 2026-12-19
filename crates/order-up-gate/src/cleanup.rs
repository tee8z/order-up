//! Drain one operator-owned gate cgroup, including its isolated verifier account.
//!

use std::ffi::CString;
use std::io::Read;
use std::path::PathBuf;
use std::sync::OnceLock;
use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail};
use regex::Regex;
use serde_json::{Value, json};

/// Validate a `lab-gate-NAME.service` unit name.
pub fn is_valid_gate_unit(unit: &str) -> bool {
    static RE: OnceLock<Regex> = OnceLock::new();
    let re = RE.get_or_init(|| Regex::new(r"^lab-gate-[A-Za-z0-9_-]+\.service$").unwrap());
    re.is_match(unit)
}

/// Resolve the operator's UID and fixed cgroup v2 directory for `unit`.
pub fn group_path(operator: &str, unit: &str) -> Result<(u32, PathBuf)> {
    if !is_valid_gate_unit(unit) {
        bail!("Invalid gate unit");
    }
    let cname = CString::new(operator).context("Invalid operator name")?;
    // SAFETY: `getpwnam` accepts a NUL-terminated string and returns a static pointer or null.
    let pw = unsafe { libc::getpwnam(cname.as_ptr()) };
    if pw.is_null() {
        bail!("Unknown operator: {operator}");
    }
    let uid = unsafe { (*pw).pw_uid };
    let path = PathBuf::from(format!(
        "/sys/fs/cgroup/user.slice/user-{uid}.slice/user@{uid}.service/app.slice/{unit}"
    ));
    Ok((uid, path))
}

/// Parse `cgroup.events` content and return whether `populated` is `"0"`.
pub fn cgroup_events_empty(content: &str) -> Result<bool> {
    for line in content.lines() {
        let mut parts = line.split_whitespace();
        if let (Some(key), Some(val), None) = (parts.next(), parts.next(), parts.next())
            && key == "populated"
        {
            return Ok(val == "0");
        }
    }
    bail!("cgroup.events missing populated field")
}

/// Execute a gate cleanup probe or cgroup drain request for `operator`.
pub fn run_cleanup(operator: &str, request: &Value) -> Result<Value> {
    if request == &json!({ "probe": "gate-cleanup" }) {
        return Ok(json!({ "cleanup": 1 }));
    }
    let Some(obj) = request.as_object() else {
        bail!("Provide exactly one gate unit");
    };
    if obj.len() != 1 || !obj.contains_key("unit") {
        bail!("Provide exactly one gate unit");
    }
    let Some(unit) = obj.get("unit").and_then(Value::as_str) else {
        bail!("Invalid gate unit");
    };
    let (uid, group) = group_path(operator, unit)?;
    // SAFETY: `geteuid` is always safe.
    let euid = unsafe { libc::geteuid() };
    let sudo_uid = std::env::var("SUDO_UID").ok();
    if euid != 0 || sudo_uid.as_deref() != Some(&uid.to_string()) {
        bail!("Only the configured operator may drain a gate");
    }
    drain_cgroup(&group, Duration::from_secs(15))
}

fn drain_cgroup(group: &std::path::Path, timeout: Duration) -> Result<Value> {
    // cgroupfs cannot contain user-created symlinks. The fixed prefix excludes
    // system services, other users, and the operator's controller and coding units.
    let deadline = Instant::now() + timeout;
    let mut events = crate::events::Events::default();
    events.watch(&group.join("cgroup.events"));
    loop {
        match std::fs::read_to_string(group.join("cgroup.events")) {
            Ok(content) => {
                if cgroup_events_empty(&content)? {
                    return Ok(json!({ "empty": true }));
                }
                match std::fs::write(group.join("cgroup.kill"), "1\n") {
                    Ok(()) => {}
                    Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                        return Ok(json!({ "empty": true }));
                    }
                    Err(err) => return Err(err).context("writing cgroup.kill"),
                }
            }
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                return Ok(json!({ "empty": true }));
            }
            Err(err) => return Err(err).context("reading cgroup.events"),
        }
        if Instant::now() >= deadline {
            bail!("Gate cgroup has not drained");
        }
        events.wait(deadline.saturating_duration_since(Instant::now()));
    }
}

/// CLI entry point for `order-up-gate gate-cleanup <operator> [--unit <unit>]`.
pub fn run_cli(args: &[String]) -> i32 {
    let parsed = match args {
        [operator, flag, unit] if flag == "--unit" => {
            Ok((operator.as_str(), json!({ "unit": unit })))
        }
        [operator] => {
            let mut buf = Vec::new();
            let res = std::io::stdin()
                .take(4096)
                .read_to_end(&mut buf)
                .context("reading stdin")
                .and_then(|_| {
                    serde_json::from_slice::<Value>(&buf).context("parsing cleanup JSON request")
                });
            res.map(|req| (operator.as_str(), req))
        }
        _ => Err(anyhow::anyhow!(
            "The operator is fixed by the installed launcher"
        )),
    };

    match parsed.and_then(|(operator, req)| run_cleanup(operator, &req)) {
        Ok(output) => {
            println!("{output}");
            0
        }
        Err(error) => {
            eprintln!("{error}");
            1
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn probe_succeeds_without_root() {
        let res = run_cleanup("root", &json!({ "probe": "gate-cleanup" })).unwrap();
        assert_eq!(res, json!({ "cleanup": 1 }));
    }

    #[test]
    fn invalid_units_and_shapes_are_rejected() {
        assert!(is_valid_gate_unit("lab-gate-abc_123-def.service"));
        assert!(!is_valid_gate_unit("paseo-kitchen.service"));
        assert!(!is_valid_gate_unit("../lab-gate-x.service"));
        assert!(!is_valid_gate_unit("lab-gate-.service"));

        assert!(run_cleanup("root", &json!({})).is_err());
        assert!(run_cleanup("root", &json!({ "unit": "lab-gate-a.service", "extra": 1 })).is_err());
        assert!(run_cleanup("root", &json!({ "unit": "paseo.service" })).is_err());
    }

    #[test]
    fn drain_cgroup_returns_empty_when_populated_zero_or_missing() {
        let tmp = tempfile::tempdir().unwrap();
        assert_eq!(
            drain_cgroup(&tmp.path().join("missing"), Duration::from_millis(50)).unwrap(),
            json!({ "empty": true })
        );
        std::fs::write(tmp.path().join("cgroup.events"), "populated 0\nfrozen 0\n").unwrap();
        assert_eq!(
            drain_cgroup(tmp.path(), Duration::from_millis(50)).unwrap(),
            json!({ "empty": true })
        );
    }

    #[test]
    fn non_root_caller_cannot_drain_gate() {
        if unsafe { libc::geteuid() } != 0 {
            let err = run_cleanup("root", &json!({ "unit": "lab-gate-test.service" })).unwrap_err();
            assert!(err.to_string().contains("Only the configured operator"));
        }
    }
}
