//! REST commit evidence is all-or-error. No consumer (including a named gate)
//! should have to remember to inspect a separate completeness flag.
use std::collections::BTreeMap;
use std::future::Future;

use percent_encoding::{utf8_percent_encode, AsciiSet, NON_ALPHANUMERIC};
use serde::Deserialize;
use serde_json::Value;

use super::{is_valid_commit_sha, project_commit_checks, CommitChecksReport};
use crate::error::{AdapterError, AdapterResult};

fn invalid() -> AdapterError {
    AdapterError::malformed("Incomplete or contradictory GitHub commit checks")
}

#[derive(Deserialize)]
struct CheckPage {
    total_count: usize,
    check_runs: Vec<Value>,
}

#[derive(Deserialize)]
struct StatusPage {
    total_count: usize,
    sha: String,
    state: String,
    statuses: Vec<Value>,
}

// Serde also accepts positional arrays for structs. REST requires objects.
fn decode<T: serde::de::DeserializeOwned>(page: Value) -> AdapterResult<T> {
    if !page.is_object() {
        return Err(invalid());
    }
    serde_json::from_value(page).map_err(|_| invalid())
}

fn check_runs(pages: Vec<Value>, sha: &str) -> AdapterResult<Vec<Value>> {
    let mut by_id = BTreeMap::new();
    let mut total = None;
    for page in pages {
        let CheckPage {
            total_count,
            check_runs,
        } = decode(page)?;
        if total.replace(total_count).is_some_and(|n| n != total_count) {
            return Err(invalid());
        }
        for run in check_runs {
            let id = run["id"]
                .as_u64()
                .filter(|id| *id > 0)
                .ok_or_else(invalid)?;
            if !run["head_sha"]
                .as_str()
                .is_some_and(|head| head.eq_ignore_ascii_case(sha))
                || run["name"].as_str().is_none_or(|s| s.trim().is_empty())
                || (run.get("app").is_some() && run["app"]["id"].as_u64().is_none_or(|id| id == 0))
            {
                return Err(invalid());
            }
            // Validate the original REST spelling before any rerun can hide a bad row.
            match (run["status"].as_str(), run["conclusion"].as_str()) {
                (
                    Some("completed"),
                    Some(
                        "action_required" | "cancelled" | "failure" | "neutral" | "skipped"
                        | "stale" | "startup_failure" | "success" | "timed_out",
                    ),
                ) => {}
                (Some("queued" | "in_progress" | "waiting" | "requested" | "pending"), _)
                    if run["conclusion"].is_null() => {}
                _ => return Err(invalid()),
            }
            if by_id.get(&id).is_some_and(|previous| previous != &run) {
                return Err(invalid());
            }
            by_id.insert(id, run);
        }
    }
    if total != Some(by_id.len()) {
        return Err(invalid());
    }
    Ok(by_id.into_values().collect())
}

fn combined_status(pages: Vec<Value>, head: &str) -> AdapterResult<(String, Vec<Value>)> {
    let mut metadata = None;
    let mut contexts = BTreeMap::new();
    let mut pending = false;
    let mut failed = false;
    for page in pages {
        let StatusPage {
            total_count,
            sha,
            state,
            statuses,
        } = decode(page)?;
        if !is_valid_commit_sha(&sha)
            || (is_valid_commit_sha(head) && !head.eq_ignore_ascii_case(&sha))
        {
            return Err(invalid());
        }
        let current = (sha.to_ascii_lowercase(), total_count, state);
        if metadata
            .as_ref()
            .is_some_and(|previous| previous != &current)
        {
            return Err(invalid());
        }
        metadata = Some(current);
        for status in statuses {
            let context = status["context"]
                .as_str()
                .filter(|c| !c.trim().is_empty())
                .ok_or_else(invalid)?;
            match status["state"].as_str() {
                Some("success") => {}
                Some("pending") => pending = true,
                Some("failure" | "error") => failed = true,
                _ => return Err(invalid()),
            }
            let context = context.to_ascii_lowercase();
            if contexts
                .get(&context)
                .is_some_and(|previous| previous != &status)
            {
                return Err(invalid());
            }
            contexts.insert(context, status);
        }
    }
    let (sha, total, state) = metadata.ok_or_else(invalid)?;
    // A failed or errored context dominates pending. No contexts means pending.
    let expected = if failed {
        "failure"
    } else if pending || contexts.is_empty() {
        "pending"
    } else {
        "success"
    };
    if contexts.len() != total || state != expected {
        return Err(invalid());
    }
    Ok((sha, contexts.into_values().collect()))
}

pub(crate) async fn read_commit_checks<F, Fut>(
    repository: &str,
    head: &str,
    pages: F,
) -> AdapterResult<CommitChecksReport>
where
    F: Fn(String) -> Fut,
    Fut: Future<Output = AdapterResult<Vec<Value>>>,
{
    // The caller supplies a raw ref, even when it looks percent-encoded.
    // Leave pagination links alone: those are already URLs from GitHub.
    const REF_COMPONENT: &AsciiSet = &NON_ALPHANUMERIC
        .remove(b'-')
        .remove(b'.')
        .remove(b'_')
        .remove(b'~');
    if matches!(head, "" | "." | "..") {
        return Err(invalid());
    }
    let encoded = utf8_percent_encode(head, REF_COMPONENT).to_string();
    let runs_path = |rev: &str| format!("repos/{repository}/commits/{rev}/check-runs?per_page=100");
    let first = pages(runs_path(&encoded)).await?;
    let statuses = pages(format!(
        "repos/{repository}/commits/{encoded}/status?per_page=100"
    ))
    .await?;
    let (sha, statuses) = combined_status(statuses, head)?;
    let mut runs = check_runs(first, &sha)?;
    // An empty check-runs response has no SHA. A branch may have moved between reads.
    if runs.is_empty() && !is_valid_commit_sha(head) {
        runs = check_runs(pages(runs_path(&sha)).await?, &sha)?;
    }
    Ok(project_commit_checks(&runs, &statuses))
}
