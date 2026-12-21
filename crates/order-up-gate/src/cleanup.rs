//! Drain one operator-owned gate cgroup, including its isolated verifier account.
//!

use std::ffi::CString;
use std::io::Read;
use std::path::PathBuf;
use std::sync::OnceLock;
use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail};
use regex::Regex;
use serde::{Deserialize, Serialize};

/// Probe request asking whether `lab-gate-cleanup` is installed and reachable.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CleanupProbeRequest {
    pub probe: String,
}

impl CleanupProbeRequest {
    pub const EXPECTED_PROBE: &'static str = "gate-cleanup";

    pub fn gate_cleanup() -> Self {
        Self {
            probe: Self::EXPECTED_PROBE.to_string(),
        }
    }

    pub fn validate(&self) -> Result<()> {
        if self.probe != Self::EXPECTED_PROBE {
            bail!("Provide exactly one gate unit");
        }
        Ok(())
    }
}

/// Drain request targeting a single `lab-gate-*.service` unit.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DrainUnitRequest {
    pub unit: String,
}

impl DrainUnitRequest {
    pub fn new(unit: impl Into<String>) -> Self {
        Self { unit: unit.into() }
    }

    pub fn resolve_group(&self, operator: &str) -> Result<(u32, PathBuf)> {
        group_path(operator, &self.unit)
    }
}

/// Typed wire request accepted by `order-up-gate gate-cleanup`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(untagged)]
pub enum CleanupRequest {
    Probe(CleanupProbeRequest),
    DrainUnit(DrainUnitRequest),
}

impl<'de> Deserialize<'de> for CleanupRequest {
    fn deserialize<D: serde::Deserializer<'de>>(
        deserializer: D,
    ) -> std::result::Result<Self, D::Error> {
        struct CleanupRequestVisitor;

        impl<'de> serde::de::Visitor<'de> for CleanupRequestVisitor {
            type Value = CleanupRequest;

            fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                formatter.write_str("a JSON object with exactly one `probe` or `unit` field")
            }

            fn visit_map<A: serde::de::MapAccess<'de>>(
                self,
                mut map: A,
            ) -> std::result::Result<Self::Value, A::Error> {
                let mut probe: Option<String> = None;
                let mut unit: Option<String> = None;
                while let Some(key) = map.next_key::<String>()? {
                    match key.as_str() {
                        "probe" => {
                            if probe.is_some() {
                                return Err(serde::de::Error::duplicate_field("probe"));
                            }
                            probe = Some(map.next_value()?);
                        }
                        "unit" => {
                            if unit.is_some() {
                                return Err(serde::de::Error::duplicate_field("unit"));
                            }
                            unit = Some(map.next_value()?);
                        }
                        other => {
                            return Err(serde::de::Error::unknown_field(other, &["probe", "unit"]));
                        }
                    }
                }
                match (probe, unit) {
                    (Some(probe), None) => Ok(CleanupRequest::Probe(CleanupProbeRequest { probe })),
                    (None, Some(unit)) => Ok(CleanupRequest::DrainUnit(DrainUnitRequest { unit })),
                    (Some(_), Some(_)) | (None, None) => {
                        Err(serde::de::Error::custom("Provide exactly one gate unit"))
                    }
                }
            }
        }

        deserializer.deserialize_map(CleanupRequestVisitor)
    }
}

impl CleanupRequest {
    /// Parse a bounded JSON cleanup request, rejecting non-objects, unknown fields,
    /// or malformed shapes.
    pub fn parse_json(raw: &[u8]) -> Result<Self> {
        serde_json::from_slice(raw).context("parsing cleanup JSON request")
    }
}

/// Wire response to a `{"probe":"gate-cleanup"}` request (`{"cleanup":1}`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CleanupProbeResponse {
    pub cleanup: u8,
}

/// Wire response to a unit drain request (`{"empty":true}`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DrainUnitResponse {
    pub empty: bool,
}

/// Typed wire response emitted by [`run_cleanup`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum CleanupResponse {
    Probe(CleanupProbeResponse),
    Drained(DrainUnitResponse),
}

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
pub fn run_cleanup(operator: &str, request: &CleanupRequest) -> Result<CleanupResponse> {
    match request {
        CleanupRequest::Probe(probe) => {
            probe.validate()?;
            Ok(CleanupResponse::Probe(CleanupProbeResponse { cleanup: 1 }))
        }
        CleanupRequest::DrainUnit(drain) => {
            let (uid, group) = drain.resolve_group(operator)?;
            // SAFETY: `geteuid` is always safe.
            let euid = unsafe { libc::geteuid() };
            let sudo_uid = std::env::var("SUDO_UID").ok();
            if euid != 0 || sudo_uid.as_deref() != Some(&uid.to_string()) {
                bail!("Only the configured operator may drain a gate");
            }
            drain_cgroup(&group, Duration::from_secs(15)).map(CleanupResponse::Drained)
        }
    }
}

fn drain_cgroup(group: &std::path::Path, timeout: Duration) -> Result<DrainUnitResponse> {
    // cgroupfs cannot contain user-created symlinks. The fixed prefix excludes
    // system services, other users, and the operator's controller and coding units.
    let deadline = Instant::now() + timeout;
    let mut events = crate::events::Events::default();
    events.watch(&group.join("cgroup.events"));
    loop {
        match std::fs::read_to_string(group.join("cgroup.events")) {
            Ok(content) => {
                if cgroup_events_empty(&content)? {
                    return Ok(DrainUnitResponse { empty: true });
                }
                match std::fs::write(group.join("cgroup.kill"), "1\n") {
                    Ok(()) => {}
                    Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                        return Ok(DrainUnitResponse { empty: true });
                    }
                    Err(err) => return Err(err).context("writing cgroup.kill"),
                }
            }
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                return Ok(DrainUnitResponse { empty: true });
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
        [operator, flag, unit] if flag == "--unit" => Ok((
            operator.as_str(),
            CleanupRequest::DrainUnit(DrainUnitRequest::new(unit)),
        )),
        [operator] => {
            let mut buf = Vec::new();
            let res = std::io::stdin()
                .take(4096)
                .read_to_end(&mut buf)
                .context("reading stdin")
                .and_then(|_| CleanupRequest::parse_json(&buf));
            res.map(|req| (operator.as_str(), req))
        }
        _ => Err(anyhow::anyhow!(
            "The operator is fixed by the installed launcher"
        )),
    };

    match parsed
        .and_then(|(operator, req)| run_cleanup(operator, &req))
        .and_then(|output| {
            serde_json::to_string(&output).context("serializing cleanup JSON response")
        }) {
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
    use serde_json::json;

    #[test]
    fn probe_succeeds_without_root_and_preserves_wire_json() {
        let req = CleanupRequest::parse_json(br#"{"probe":"gate-cleanup"}"#).unwrap();
        assert_eq!(
            req,
            CleanupRequest::Probe(CleanupProbeRequest::gate_cleanup())
        );
        let res = run_cleanup("root", &req).unwrap();
        assert_eq!(
            res,
            CleanupResponse::Probe(CleanupProbeResponse { cleanup: 1 })
        );
        assert_eq!(serde_json::to_value(res).unwrap(), json!({ "cleanup": 1 }));
    }

    #[test]
    fn invalid_units_and_shapes_are_rejected() {
        assert!(is_valid_gate_unit("lab-gate-abc_123-def.service"));
        assert!(!is_valid_gate_unit("paseo-kitchen.service"));
        assert!(!is_valid_gate_unit("../lab-gate-x.service"));
        assert!(!is_valid_gate_unit("lab-gate-.service"));

        for bad in [
            br#"{}"#.as_slice(),
            br#"{"unit":"lab-gate-a.service","extra":1}"#,
            br#"{"probe":"gate-cleanup","extra":1}"#,
            br#"{"probe":"gate-cleanup","unit":"lab-gate-a.service"}"#,
            br#"{"unit":"lab-gate-a.service","unit":"lab-gate-b.service"}"#,
            br#"{"probe":"other","probe":"gate-cleanup"}"#,
            br#"{"unit":123}"#,
            br#"[]"#,
            br#"["gate-cleanup"]"#,
            br#"["lab-gate-a.service"]"#,
        ] {
            assert!(
                CleanupRequest::parse_json(bad).is_err(),
                "expected parse rejection for {}",
                String::from_utf8_lossy(bad)
            );
        }

        let wrong_probe = CleanupRequest::parse_json(br#"{"probe":"other"}"#).unwrap();
        assert!(run_cleanup("root", &wrong_probe).is_err());

        let bad_unit = CleanupRequest::parse_json(br#"{"unit":"paseo.service"}"#).unwrap();
        assert!(run_cleanup("root", &bad_unit).is_err());
    }

    #[test]
    fn drain_cgroup_returns_empty_when_populated_zero_or_missing() {
        let tmp = tempfile::tempdir().unwrap();
        let missing = drain_cgroup(&tmp.path().join("missing"), Duration::from_millis(50)).unwrap();
        assert_eq!(missing, DrainUnitResponse { empty: true });
        assert_eq!(
            serde_json::to_value(CleanupResponse::Drained(missing)).unwrap(),
            json!({ "empty": true })
        );
        std::fs::write(tmp.path().join("cgroup.events"), "populated 0\nfrozen 0\n").unwrap();
        assert_eq!(
            drain_cgroup(tmp.path(), Duration::from_millis(50)).unwrap(),
            DrainUnitResponse { empty: true }
        );
    }

    #[test]
    fn non_root_caller_cannot_drain_gate() {
        if unsafe { libc::geteuid() } != 0 {
            let req = CleanupRequest::DrainUnit(DrainUnitRequest::new("lab-gate-test.service"));
            let err = run_cleanup("root", &req).unwrap_err();
            assert!(err.to_string().contains("Only the configured operator"));
        }
    }
}
