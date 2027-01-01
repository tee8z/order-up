//! Local diagnostic for a standalone job, including cancellation before its
//! verifier opens the log. Only database receipts can authorize promotion.

use super::PrVerifyOutcome;
use anyhow::Result;
use serde::Serialize;
use std::path::{Path, PathBuf};

pub(super) fn path(state: &Path, job_id: &str) -> PathBuf {
    state
        .join("logs")
        .join(format!("verify-{job_id}.result.json"))
}

#[derive(Serialize)]
#[serde(rename_all = "snake_case")]
enum Outcome {
    Reused,
    Passed,
    Failed,
    Cancelled,
    Error,
}

#[derive(Serialize)]
struct Report<'a> {
    job_id: &'a str,
    head: &'a str,
    outcome: Outcome,
    receipt_id: Option<i64>,
}

pub(super) fn record(
    state: &Path,
    job_id: &str,
    head: &str,
    result: &Result<PrVerifyOutcome>,
) -> Result<()> {
    let (outcome, receipt_id) = match result {
        Ok(PrVerifyOutcome::AlreadyVerified { receipt_id, .. }) => {
            (Outcome::Reused, Some(*receipt_id))
        }
        Ok(PrVerifyOutcome::Passed { receipt_id, .. }) => (Outcome::Passed, *receipt_id),
        Ok(PrVerifyOutcome::Failed { .. }) => (Outcome::Failed, None),
        Ok(PrVerifyOutcome::Cancelled) => (Outcome::Cancelled, None),
        Err(_) => (Outcome::Error, None),
    };
    let logs = state.join("logs");
    std::fs::create_dir_all(&logs)?;
    let mut tmp = tempfile::NamedTempFile::new_in(logs)?;
    serde_json::to_writer(
        tmp.as_file_mut(),
        &Report {
            job_id,
            head,
            outcome,
            receipt_id,
        },
    )?;
    tmp.persist_noclobber(path(state, job_id))?;
    Ok(())
}
