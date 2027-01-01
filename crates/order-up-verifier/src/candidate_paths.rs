//! Input and workspace identities shared by the controller and isolated workers.

use std::path::{Path, PathBuf};

use anyhow::{anyhow, ensure, Result};
use serde_json::Value;
use uuid::Uuid;

pub fn json_strict_int(val: &Value) -> Option<i64> {
    if val.is_boolean() {
        return None;
    }
    val.as_i64()
}

pub fn identity(request: &Value) -> Result<(String, i64)> {
    let raw_run = request
        .get("run_id")
        .and_then(Value::as_str)
        .ok_or_else(|| anyhow!("Missing run_id"))?;
    let parsed = Uuid::parse_str(raw_run).map_err(|_| anyhow!("Invalid run_id UUID"))?;
    let run = parsed.hyphenated().to_string();
    let attempt = request
        .get("attempt")
        .and_then(json_strict_int)
        .ok_or_else(|| anyhow!("Invalid attempt"))?;
    ensure!(
        (1..=order_up_core::model::LOCAL_COOK_MAX_ATTEMPT).contains(&attempt),
        "Invalid attempt"
    );
    Ok((run, attempt))
}

pub fn round_number(request: &Value) -> Result<Option<i64>> {
    let Some(val) = request.get("round").filter(|v| !v.is_null()) else {
        return Ok(None);
    };
    let n = json_strict_int(val).ok_or_else(|| anyhow!("Invalid candidate round"))?;
    ensure!((1..=2_147_483_647).contains(&n), "Invalid candidate round");
    Ok(Some(n))
}

pub fn bundle_name(request: &Value, kind: &str) -> Result<String> {
    ensure!(matches!(kind, "base" | "candidate"), "Invalid bundle kind");
    let (run, attempt) = identity(request)?;
    let number = round_number(request)?;
    if number.is_some() && kind == "base" {
        anyhow::bail!("Coding base input is shared across candidate rounds");
    }
    let tag = match number {
        Some(n) => format!("-r{n}"),
        None => String::new(),
    };
    Ok(format!("{run}-{attempt}{tag}-{kind}.bundle"))
}

pub fn workspace(root: &Path, request: &Value, phase: &str, only: Option<&str>) -> Result<PathBuf> {
    let (run, attempt) = identity(request)?;
    let number = round_number(request)?;
    let stem = match number {
        Some(n) => format!("{attempt}-{n}"),
        None => attempt.to_string(),
    };
    let mut suffix = if phase == "verification" {
        String::new()
    } else {
        match only {
            Some(o) if !o.is_empty() => format!("-{phase}-{o}"),
            _ => format!("-{phase}"),
        }
    };
    if let Some(gen_val) = request.get("generation").filter(|v| !v.is_null()) {
        let generation = json_strict_int(gen_val)
            .ok_or_else(|| anyhow!("Invalid verification execution generation"))?;
        ensure!(
            matches!(
                phase,
                "quick" | "verification" | "regression-proof" | "bootstrap-verify" | "lint-proof"
            ) && (2..=2_147_483_647).contains(&generation),
            "Invalid verification execution generation"
        );
        suffix = format!("-{phase}-{generation}");
    }
    Ok(root.join(run).join(format!("{stem}{suffix}")))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn bundle_and_workspace_match_python_contract() {
        let rid = "00000000-0000-4000-8000-000000000011";
        let req = json!({ "run_id": rid, "attempt": 2 });
        assert_eq!(
            bundle_name(&req, "candidate").unwrap(),
            format!("{rid}-2-candidate.bundle")
        );
        assert_eq!(
            workspace(Path::new("/checks"), &req, "verification", None).unwrap(),
            PathBuf::from(format!("/checks/{rid}/2"))
        );

        let req_round = json!({ "run_id": rid, "attempt": 1, "round": 3, "generation": 4 });
        assert_eq!(
            bundle_name(&req_round, "candidate").unwrap(),
            format!("{rid}-1-r3-candidate.bundle")
        );
        assert!(bundle_name(&req_round, "base").is_err());
        assert_eq!(
            workspace(Path::new("/checks"), &req_round, "verification", None).unwrap(),
            PathBuf::from(format!("/checks/{rid}/1-3-verification-4"))
        );

        let req_ext = json!({ "run_id": rid, "attempt": 1 });
        assert_eq!(
            workspace(Path::new("/checks"), &req_ext, "extended", Some("fuzz")).unwrap(),
            PathBuf::from(format!("/checks/{rid}/1-extended-fuzz"))
        );
        assert_eq!(
            workspace(Path::new("/checks"), &req_ext, "extended", Some("")).unwrap(),
            PathBuf::from(format!("/checks/{rid}/1-extended"))
        );
    }

    #[test]
    fn rejects_invalid_attempts_rounds_and_generations() {
        let rid = "00000000-0000-4000-8000-000000000011";
        assert!(identity(&json!({ "run_id": rid, "attempt": 0 })).is_err());
        assert!(identity(&json!({ "run_id": rid, "attempt": 4 })).is_err());
        assert!(identity(&json!({ "run_id": rid, "attempt": true })).is_err());
        assert!(round_number(&json!({ "round": 0 })).is_err());
        assert!(round_number(&json!({ "round": true })).is_err());
        assert!(workspace(
            Path::new("/checks"),
            &json!({ "run_id": rid, "attempt": 1, "generation": 1 }),
            "verification",
            None
        )
        .is_err());
        assert!(workspace(
            Path::new("/checks"),
            &json!({ "run_id": rid, "attempt": 1, "generation": 2 }),
            "extended",
            None
        )
        .is_err());
    }
}
