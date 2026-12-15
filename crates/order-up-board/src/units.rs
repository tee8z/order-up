//! Live gate state from user systemd and the cgroup tree. Read only.
//!
//! Each gate has an owner unit (`lab-gate-NAME.service`, the record's `owner`) and a bound
//! unit that runs the command. The owner's `BoundBy` property names the bound unit.

use std::collections::HashMap;
use std::path::PathBuf;
use std::time::Duration;

#[derive(Debug, Clone, Default, PartialEq)]
pub struct UnitInfo {
    pub active: bool,
    pub bound_by: Vec<String>,
}

pub enum Units {
    /// Ask `systemctl --user` and read `memory.current` under the user manager's app slice.
    Systemd { cgroup_root: PathBuf },
    /// Container / remote daemon mode with no local systemd user manager or cgroup tree.
    Remote,
    /// Fixed answers, for tests.
    Fixed {
        states: HashMap<String, UnitInfo>,
        memory: HashMap<String, u64>,
    },
}

/// Only names that lab-gate gives its units reach `systemctl` or the cgroup tree.
pub fn gate_unit(name: &str) -> bool {
    name.strip_prefix("lab-gate-")
        .and_then(|rest| rest.strip_suffix(".service"))
        .is_some_and(|core| {
            !core.is_empty()
                && core
                    .chars()
                    .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-')
        })
}

impl Units {
    /// The state of each named gate unit. A unit missing from the answer is unknown, for
    /// example when systemd does not answer within three seconds.
    pub async fn states(&self, units: &[String]) -> HashMap<String, UnitInfo> {
        match self {
            Units::Remote => HashMap::new(),
            Units::Fixed { states, .. } => units
                .iter()
                .filter_map(|unit| states.get(unit).map(|state| (unit.clone(), state.clone())))
                .collect(),
            Units::Systemd { .. } => {
                let mut names: Vec<&str> = units
                    .iter()
                    .map(String::as_str)
                    .filter(|unit| gate_unit(unit))
                    .collect();
                names.sort_unstable();
                names.dedup();
                if names.is_empty() {
                    return HashMap::new();
                }
                let mut command = tokio::process::Command::new("systemctl");
                command
                    .args(["--user", "show", "--property=Id,ActiveState,BoundBy", "--"])
                    .args(names)
                    .kill_on_drop(true);
                match tokio::time::timeout(Duration::from_secs(3), command.output()).await {
                    Ok(Ok(output)) if output.status.success() => {
                        parse_show(&String::from_utf8_lossy(&output.stdout))
                    }
                    _ => HashMap::new(),
                }
            }
        }
    }

    /// The unit's current memory use in bytes, if its cgroup exists.
    pub fn memory_bytes(&self, unit: &str) -> Option<u64> {
        match self {
            Units::Remote => None,
            Units::Fixed { memory, .. } => memory.get(unit).copied(),
            Units::Systemd { cgroup_root } => {
                if !gate_unit(unit) {
                    return None;
                }
                std::fs::read_to_string(cgroup_root.join(unit).join("memory.current"))
                    .ok()?
                    .trim()
                    .parse()
                    .ok()
            }
        }
    }

    /// Sibling `paseo.slice/paseo-agents.slice` cgroup directory where coding agents run,
    /// derived from the user manager's `app.slice` cgroup root.
    pub fn agents_cgroup(&self) -> Option<PathBuf> {
        match self {
            Units::Remote | Units::Fixed { .. } => None,
            Units::Systemd { cgroup_root } => Some(
                cgroup_root
                    .parent()?
                    .join("paseo.slice")
                    .join("paseo-agents.slice"),
            ),
        }
    }
}

/// Parse `systemctl show` output: one block of `Key=value` lines per unit, blank-line separated.
pub fn parse_show(text: &str) -> HashMap<String, UnitInfo> {
    let mut found = HashMap::new();
    for block in text.split("\n\n") {
        let mut id = None;
        let mut info = UnitInfo::default();
        for line in block.lines() {
            match line.split_once('=') {
                Some(("Id", value)) => id = Some(value.to_string()),
                Some(("ActiveState", value)) => {
                    info.active = matches!(
                        value,
                        "active" | "activating" | "reloading" | "deactivating"
                    )
                }
                Some(("BoundBy", value)) => {
                    info.bound_by = value.split_whitespace().map(str::to_string).collect()
                }
                _ => {}
            }
        }
        if let Some(id) = id {
            found.insert(id, info);
        }
    }
    found
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_lab_gate_unit_names_are_queried() {
        assert!(gate_unit(
            "lab-gate-19e68a10ea324781bdcf9b5b0a91c2ff.service"
        ));
        assert!(gate_unit("lab-gate-my_unit-2.service"));
        for name in [
            "lab-gate-.service",
            "paseo.service",
            "lab-gate-x.service; rm",
            "--all",
            "lab-gate-a/b.service",
        ] {
            assert!(!gate_unit(name), "{name}");
        }
    }

    #[test]
    fn show_output_maps_each_unit_to_its_state_and_bound_units() {
        let text = "Id=lab-gate-a.service\nActiveState=active\nBoundBy=lab-gate-b.service lab-gate-c.service\n\n\
                    BoundBy=\nActiveState=inactive\nId=lab-gate-d.service\n";
        let found = parse_show(text);
        assert_eq!(
            found["lab-gate-a.service"],
            UnitInfo {
                active: true,
                bound_by: vec!["lab-gate-b.service".into(), "lab-gate-c.service".into()]
            }
        );
        assert_eq!(found["lab-gate-d.service"], UnitInfo::default());
    }

    #[test]
    fn memory_is_read_from_the_unit_cgroup_and_bad_names_are_refused() {
        let root = tempfile::tempdir().unwrap();
        let unit = root.path().join("lab-gate-a.service");
        std::fs::create_dir_all(&unit).unwrap();
        std::fs::write(unit.join("memory.current"), "2147483648\n").unwrap();
        let units = Units::Systemd {
            cgroup_root: root.path().to_path_buf(),
        };
        assert_eq!(
            units.memory_bytes("lab-gate-a.service"),
            Some(2_147_483_648)
        );
        assert_eq!(units.memory_bytes("lab-gate-missing.service"), None);
        assert_eq!(units.memory_bytes("../lab-gate-a.service"), None);
    }
}
