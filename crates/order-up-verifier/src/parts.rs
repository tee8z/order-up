//! Ordered verifier parts with controller-owned receipts between bounded workers.
//! Ports `factory/verification_parts.py`.

use std::fs::OpenOptions;
use std::io::Write;
use std::os::unix::fs::{MetadataExt, PermissionsExt};
use std::path::{Path, PathBuf};

use anyhow::{anyhow, ensure, Result};
use order_up_controller::scope::ResolvedScope;
use order_up_controller::stages::StagePlan;
use serde_json::{Map, Value};
use tempfile::Builder as TempBuilder;

use crate::candidate_paths::{bundle_name, json_strict_int};

pub const VERSION: i64 = 1;
pub const GIB: u64 = 1024 * 1024 * 1024;

const IDENTITY_KEYS: &[&str] = &[
    "run_id",
    "attempt",
    "round",
    "generation",
    "base",
    "head",
    "phase",
    "tier",
    "target_id",
    "profile_hash",
    "stage_hash",
    "bundle",
    "stage",
];

/// Flattens selected stages into ordered `(stage_key, phase_name, phase_definition)` parts,
/// preserving TOML declaration order from `policy.phase_order`.
pub fn parts(selected: &[(String, Value)], policy: &StagePlan) -> Vec<(String, String, Value)> {
    let mut result = Vec::new();
    for (key, stage) in selected {
        if let Some(phases) = stage.get("phases").and_then(Value::as_object) {
            let ordered_names: Vec<&String> = match policy.phase_order.get(key) {
                Some(order) if order.len() == phases.len() => order.iter().collect(),
                _ => phases.keys().collect(),
            };
            for name in ordered_names {
                if let Some(def) = phases.get(name) {
                    result.push((key.clone(), name.clone(), def.clone()));
                }
            }
        } else {
            result.push((key.clone(), "whole".to_owned(), stage.clone()));
        }
    }
    result
}

/// Selected parts and skipped phases `(stage_key, phase_name, reason)` after applying `scope`.
pub type ScopedParts = (Vec<(String, String, Value)>, Vec<(String, String, String)>);

/// Flattens selected stages into scope-filtered ordered parts, skipping phases excluded by
/// per-phase `paths`, `always_on`, or `only_tiers` before part indexing or `lab-gate` admission.
pub fn parts_for_scope(
    selected: &[(String, Value)],
    policy: &StagePlan,
    scope: &ResolvedScope,
) -> ScopedParts {
    let mut active = Vec::new();
    let mut skipped = Vec::new();
    for (key, stage) in selected {
        if let Some(phases) = stage.get("phases").and_then(Value::as_object) {
            let ordered_names: Vec<&String> = match policy.phase_order.get(key) {
                Some(order) if order.len() == phases.len() => order.iter().collect(),
                _ => phases.keys().collect(),
            };
            for name in ordered_names {
                if let Some(def) = phases.get(name) {
                    if scope.is_phase_selected(key, name) {
                        active.push((key.clone(), name.clone(), def.clone()));
                    } else {
                        let reason = scope
                            .phase_skip_reason(key, name)
                            .unwrap_or("skipped by scope")
                            .to_owned();
                        skipped.push((key.clone(), name.clone(), reason));
                    }
                }
            }
        } else if scope.selected_stages.iter().any(|s| s == key) {
            active.push((key.clone(), "whole".to_owned(), stage.clone()));
        } else {
            let reason = scope
                .skip_reasons
                .get(key)
                .map(String::as_str)
                .unwrap_or("skipped by scope")
                .to_owned();
            skipped.push((key.clone(), "whole".to_owned(), reason));
        }
    }
    (active, skipped)
}

pub fn receipt_identity(request: &Value) -> Value {
    let mut map = Map::new();
    if let Some(obj) = request.as_object() {
        for key in IDENTITY_KEYS {
            if let Some(val) = obj.get(*key) {
                map.insert((*key).to_owned(), val.clone());
            }
        }
    }
    Value::Object(map)
}

pub fn receipt_path(inputs: &Path, request: &Value) -> Result<PathBuf> {
    let bundle = bundle_name(request, "candidate")?;
    let stem = bundle
        .strip_suffix(".bundle")
        .ok_or_else(|| anyhow!("Unexpected bundle filename"))?;
    let phase = request
        .get("phase")
        .and_then(Value::as_str)
        .unwrap_or("verification");
    let generation = request
        .get("generation")
        .and_then(json_strict_int)
        .unwrap_or(1);
    Ok(inputs.join(format!("{stem}-{phase}-{generation}-parts.json")))
}

pub fn receipt_value(request: &Value, completed: &[Vec<String>]) -> Value {
    serde_json::json!({
        "version": VERSION,
        "identity": receipt_identity(request),
        "completed": completed,
    })
}

pub fn save_receipt(inputs: &Path, request: &Value, completed: &[Vec<String>]) -> Result<PathBuf> {
    let path = receipt_path(inputs, request)?;
    let prefix = format!(
        "{}.",
        path.file_name().and_then(|s| s.to_str()).unwrap_or("parts")
    );
    let mut tmp = TempBuilder::new().prefix(&prefix).tempfile_in(inputs)?;
    let data = serde_json::to_vec(&receipt_value(request, completed))?;
    tmp.write_all(&data)?;
    tmp.write_all(b"\n")?;
    tmp.flush()?;
    std::fs::set_permissions(tmp.path(), std::fs::Permissions::from_mode(0o640))?;
    tmp.persist(&path).map_err(|e| e.error)?;
    Ok(path)
}

/// Validates the controller-owned part receipt and returns `(stage_key, phase_name, phase_def)`.
pub fn checked_part(
    inputs: &Path,
    request: &Value,
    selected: &[(String, Value)],
    policy: &StagePlan,
) -> Result<(String, String, Value)> {
    let planned = parts(selected, policy);
    validate_and_pick_part(inputs, request, &planned)
}

/// Validates the controller-owned part receipt against scope-filtered active phases.
pub fn checked_part_for_scope(
    inputs: &Path,
    request: &Value,
    selected: &[(String, Value)],
    policy: &StagePlan,
    scope: &ResolvedScope,
) -> Result<(String, String, Value)> {
    let (planned, _skipped) = parts_for_scope(selected, policy, scope);
    validate_and_pick_part(inputs, request, &planned)
}

fn validate_and_pick_part(
    inputs: &Path,
    request: &Value,
    planned: &[(String, String, Value)],
) -> Result<(String, String, Value)> {
    let index = request
        .get("part")
        .and_then(json_strict_int)
        .ok_or_else(|| anyhow!("Invalid verification part"))?;
    ensure!(
        index >= 0 && (index as usize) < planned.len(),
        "Invalid verification part"
    );
    let index = index as usize;
    let path = receipt_path(inputs, request)?;
    let meta =
        std::fs::symlink_metadata(&path).map_err(|_| anyhow!("Invalid controller part receipt"))?;
    let inputs_uid = std::fs::metadata(inputs)?.uid();
    ensure!(
        meta.file_type().is_file()
            && (meta.mode() & 0o022) == 0
            && meta.uid() == inputs_uid
            && meta.len() <= 65_536,
        "Invalid controller part receipt"
    );
    let raw = std::fs::read_to_string(&path)?;
    let stored: Value = serde_json::from_str(&raw)?;
    let completed: Vec<Vec<String>> = planned[..index]
        .iter()
        .map(|(k, n, _)| vec![k.clone(), n.clone()])
        .collect();
    let expected = receipt_value(request, &completed);
    ensure!(
        stored == expected,
        "The controller has not completed the preceding verification parts"
    );

    let (key, name, definition) = planned[index].clone();
    let expected_stages = request.get("expected_stages").and_then(Value::as_array);
    ensure!(
        expected_stages.is_some_and(|arr| arr.len() == 1 && arr[0].as_str() == Some(key.as_str())),
        "Verification part belongs to a different stage"
    );
    Ok((key, name, definition))
}

/// Reads this cgroup v2 unit's `memory.peak` in bytes.
pub fn peak_bytes() -> Result<u64> {
    let raw = std::fs::read_to_string("/proc/self/cgroup")?;
    let group = raw
        .split_once("0::")
        .and_then(|(_, rest)| rest.lines().next())
        .ok_or_else(|| anyhow!("Missing cgroup v2 entry in /proc/self/cgroup"))?;
    let peak_path = Path::new("/sys/fs/cgroup")
        .join(group.trim_start_matches('/'))
        .join("memory.peak");
    let peak_raw = std::fs::read_to_string(&peak_path)?;
    let peak: u64 = peak_raw.trim().parse()?;
    Ok(peak)
}

/// Records the maximum observed peak memory bytes atomically under an advisory lock.
pub fn record_peak(path: &Path, mut peak: u64) -> Result<u64> {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let lock_path = path.with_extension("lock");
    let lock_file = OpenOptions::new()
        .create(true)
        .append(true)
        .open(&lock_path)?;
    use std::os::unix::io::AsRawFd;
    // SAFETY: advisory flock on an open file descriptor owned by this function.
    let rc = unsafe { libc::flock(lock_file.as_raw_fd(), libc::LOCK_EX) };
    ensure!(rc == 0, "flock failed on measurement lock");
    if let Ok(raw) = std::fs::read_to_string(path) {
        if let Ok(old) = serde_json::from_str::<Value>(&raw) {
            if old.get("version").and_then(Value::as_i64) == Some(VERSION) {
                if let Some(old_peak) = old.get("peak_bytes").and_then(Value::as_u64) {
                    peak = peak.max(old_peak);
                }
            }
        }
    }
    let parent = path.parent().unwrap_or_else(|| Path::new("."));
    let mut tmp = TempBuilder::new()
        .prefix("measurement-")
        .tempfile_in(parent)?;
    let body = serde_json::json!({ "version": VERSION, "peak_bytes": peak });
    writeln!(tmp, "{body}")?;
    tmp.flush()?;
    tmp.persist(path).map_err(|e| e.error)?;
    Ok(peak)
}
