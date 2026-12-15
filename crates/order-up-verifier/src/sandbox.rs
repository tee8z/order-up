//! Entry point for the deployment's credential-free verifier template.
use crate::candidate_paths;
use crate::check::{self, VerifyOutcome, STAGE_FAILED};
use crate::projects::{digest, target};
use anyhow::{ensure, Context, Result};
use order_up_adapters::verifier::{SandboxTask, MAX_CONTROL_RECORD_BYTES};
use serde_json::{json, Value};
use std::io::Write;
use std::path::Path;
use std::process::Command;

/// Fetch by object ID into a fresh repository and pass a locally generated
/// bundle through the same ancestry, protected-path and base-policy checks
/// as the one-host verifier. No controller filesystem paths cross the boundary.
pub async fn run(data_dir: &Path, result_path: &Path) -> Result<i32> {
    let raw = std::env::var("ORDER_UP_VERIFY").context("missing ORDER_UP_VERIFY")?;
    let task: SandboxTask = serde_json::from_str(&raw)?;
    let verified = SandboxTask::new(&task.request)?;
    ensure!(
        task.repository_url == verified.repository_url,
        "sandbox repository mismatch"
    );
    let mut request = serde_json::to_value(&verified.request)?;
    let profile = target(
        request["target_id"].as_str().unwrap_or_default(),
        &data_dir.join("projects.toml"),
    )?;
    ensure!(
        profile["repository"] == request["repository"],
        "sandbox target repository mismatch"
    );
    ensure!(
        request["profile_hash"] == digest(&profile),
        "sandbox target profile changed"
    );
    let repository = match (
        profile["merge"]["remote"].as_str(),
        verified.repository_url.as_deref(),
    ) {
        (Some(enrolled), None) => enrolled,
        (None, Some(forge)) => forge,
        _ => anyhow::bail!("sandbox source does not match target enrollment"),
    };

    let scratch = tempfile::tempdir()?;
    let inputs = scratch.path();
    let bundle = inputs.join(candidate_paths::bundle_name(&request, "candidate")?);
    let git = |args: &[&str]| -> Result<()> {
        let status = Command::new("git")
            .current_dir(inputs)
            .env("GIT_TERMINAL_PROMPT", "0")
            .env("GIT_ASKPASS", "")
            // Allow anonymous HTTPS and read-only file mirrors. Git applies
            // trusted insteadOf mappings before enforcing the transport policy.
            .args([
                "-c",
                "credential.helper=",
                "-c",
                "core.hooksPath=/dev/null",
                "-c",
                "protocol.allow=never",
                "-c",
                "protocol.https.allow=always",
                "-c",
                "protocol.file.allow=always",
            ])
            .args(args)
            .status()?;
        ensure!(status.success(), "sandbox git {} failed", args[0]);
        Ok(())
    };
    git(&["init", "--bare", "--quiet"])?;
    git(&[
        "fetch",
        "--no-tags",
        "--no-recurse-submodules",
        "--",
        repository,
        &format!("{}:refs/heads/candidate", task.request.head),
        &format!(
            "{}:refs/heads/base",
            task.request.payload["base"].as_str().unwrap_or_default()
        ),
    ])?;
    git(&[
        "bundle",
        "create",
        bundle.to_str().context("invalid bundle path")?,
        "refs/heads/candidate",
    ])?;
    request["bundle"] = json!(bundle);
    request["result_format"] = json!(1);
    // Open before executing untrusted commands. The container exit code and
    // termination message must agree, and stdout is never parsed as evidence.
    let mut result = std::fs::File::create(result_path)?;
    let outcome = check::verify_request(&request, inputs, &inputs.join("work"), data_dir).await?;
    let (code, mut control) = match outcome {
        VerifyOutcome::Passed(extra) => (0, Value::Object(extra)),
        VerifyOutcome::StageFailed(failure) => {
            eprintln!("{}", failure.message);
            (STAGE_FAILED, json!({"failed_stage":failure.stage}))
        }
    };
    control["head"] = request["head"].clone();
    control["phase"] = request["phase"].clone();
    control["passed"] = json!(code == 0);
    let mut receipt = task.receipt(control);
    if receipt.to_string().len() > MAX_CONTROL_RECORD_BYTES {
        if let Some(obj) = receipt["control"].as_object_mut() {
            obj.remove("phase_durations_ms");
            obj.remove("skipped_phases");
        }
    }
    let bytes = serde_json::to_vec(&receipt)?;
    ensure!(
        bytes.len() <= MAX_CONTROL_RECORD_BYTES,
        "oversized sandbox receipt"
    );
    result.set_len(0)?;
    result.write_all(&bytes)?;
    Ok(code)
}
