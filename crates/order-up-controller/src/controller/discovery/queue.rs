//! Fill unused discovery slots with verified Land Queue changes. A queue entry
//! is a search lead only and never supplies reviewer or coder information.

use std::collections::BTreeSet;
use std::path::Path;

use anyhow::Result;
use order_up_adapters::git::VerifiedPrTree;
use order_up_core::config::TargetProfile;
use order_up_core::forge::PrRef;
use order_up_core::land_queue::{LandQueueEntry, LandQueueState, VerificationReceipt};
use order_up_db::OrderUpReadDb;
use time::{format_description::well_known::Rfc3339, OffsetDateTime};

use super::{safe_path, Integrations, RecentMerges, MAX_PRS};

pub(super) async fn candidates(
    reader: &OrderUpReadDb,
    target: &str,
    profile: &TargetProfile,
    scope: &Integrations,
    runs: &RecentMerges<'_>,
    now: OffsetDateTime,
) -> Result<Vec<VerifiedPrTree>> {
    if runs.len() >= MAX_PRS {
        return Ok(Vec::new());
    }
    let repo = Some(profile.repository.as_str());
    let entries = reader.list_land_queue(repo, None, None, false, 200).await?;
    let receipts = reader
        .list_verification_receipts(repo, None, None, 200)
        .await?;
    let mut seen: BTreeSet<_> = runs.keys().copied().collect();
    let mut result = Vec::new();
    // Entries are newest first within the inactive group. A retried PR can
    // have several earlier rows reconciled to merged after a failed attempt.
    for entry in entries {
        if entry.target_id != target
            || entry.base_branch != profile.branch
            || !entry.repository.eq_ignore_ascii_case(&profile.repository)
            || !seen.insert(entry.pr_number)
        {
            continue;
        }
        if let Some(candidate) = verified_tree(&entry, &receipts, scope, now) {
            result.push(candidate);
            if runs.len() + result.len() == MAX_PRS {
                break;
            }
        }
    }
    Ok(result)
}

fn verified_tree(
    entry: &LandQueueEntry,
    receipts: &[VerificationReceipt],
    scope: &Integrations,
    now: OffsetDateTime,
) -> Option<VerifiedPrTree> {
    let pr = PrRef::parse_github_pr(&entry.pr_url)?;
    let repo = pr.repo().path().as_str();
    let number = pr.number();
    let head = entry.rebased_head.as_deref()?;
    let updated = OffsetDateTime::parse(&entry.updated_at, &Rfc3339).ok()?;
    let since = now - time::Duration::days(7);
    if entry.state != LandQueueState::Merged
        || entry.failure_card.is_some()
        || !entry.failing_checks.is_empty()
        || !repo.eq_ignore_ascii_case(&entry.repository)
        || number != entry.pr_number
        || head.len() != 40
        || !head.bytes().all(|b| b.is_ascii_hexdigit())
        || !(since..=now).contains(&updated)
    {
        return None;
    }
    let receipt = receipts.iter().find(|r| {
        r.target_id == entry.target_id
            && r.repository.eq_ignore_ascii_case(repo)
            && r.pr_number == Some(number)
            && r.commit_sha == head
            && !r.passed_stages.is_empty()
            && OffsetDateTime::parse(&r.verified_at, &Rfc3339)
                .is_ok_and(|at| (since..=updated).contains(&at))
            && r.changed_paths.iter().any(|path| {
                safe_path(path) && scope.values().any(|root| Path::new(path).starts_with(root))
            })
    })?;
    Some(VerifiedPrTree {
        number,
        base: receipt.base_sha.clone(),
        tree: receipt.tree_sha.clone(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn discovery_requires_recent_matching_queue_evidence() {
        let now = time::macros::datetime!(2026-06-22 12:00 UTC);
        let scope = Integrations::from([("client".into(), "src/client".into())]);
        let mut entry: LandQueueEntry = serde_json::from_value(json!({
            "id":1,"repository":"example/demo","target_id":"demo","pr_number":17,
            "pr_url":"https://github.com/Example/Demo/pull/17/","branch":"fix","base_branch":"main",
            "queued_head":"a".repeat(40),"rebased_head":"b".repeat(40),"state":"merged",
            "reason":"","failing_checks":[],"queued_by":"tester",
            "queued_at":"2026-06-15T10:00:00Z","updated_at":"2026-06-16T10:00:00Z"
        }))
        .unwrap();
        let receipt = json!({
            "id":2,"target_id":"demo","repository":"example/demo","pr_number":17,
            "base_sha":"c".repeat(40),"commit_sha":"b".repeat(40),"tree_sha":"d".repeat(40),
            "policy_hash":"policy","profile_hash":"profile","tier":"pr","source":"pr_verify",
            "changed_paths":["src/client/api.rs"],"passed_stages":["test"],
            "verified_at":"2026-06-15T12:00:00Z"
        });
        let eligible = |entry: &LandQueueEntry, value| {
            verified_tree(
                entry,
                &[serde_json::from_value(value).unwrap()],
                &scope,
                now,
            )
            .is_some()
        };
        assert!(eligible(&entry, receipt.clone()));
        let mut candidate = entry.clone();
        candidate.pr_url = "https://github.com/example/demo/pull/17".into();
        assert!(eligible(&candidate, receipt.clone()));
        for url in [
            "http://github.com/example/demo/pull/17",
            "https://other.example/example/demo/pull/17",
            "https://github.com/example/demo/pulls/17",
            "https://github.com/example/demo/-/merge_requests/17",
            "https://github.com/example/demo/pull/17?tab=files",
            "https://github.com/example/demo/pull/17//",
            "https://github.com/example/demo/pull/017",
            "https://github.com/example/other/pull/17",
        ] {
            candidate.pr_url = url.into();
            assert!(!eligible(&candidate, receipt.clone()), "{url}");
        }
        // Even matching entry and receipt fields cannot legitimize a dot segment.
        candidate.repository = "example/..".into();
        candidate.pr_url = "https://github.com/example/../pull/17".into();
        let mut dotted = receipt.clone();
        dotted["repository"] = json!("example/..");
        assert!(!eligible(&candidate, dotted));

        for (field, value) in [
            ("repository", json!("example/other")),
            ("pr_number", json!(18)),
            ("passed_stages", json!([])),
            ("changed_paths", json!(["src/client/../other.rs"])),
            ("verified_at", json!("2026-06-15T11:59:59Z")),
            ("verified_at", json!("2026-06-16T10:00:01Z")),
        ] {
            let mut bad = receipt.clone();
            bad[field] = value;
            assert!(!eligible(&entry, bad), "{field}");
        }
        entry.updated_at = "2026-06-23T10:00:00Z".into();
        assert!(!eligible(&entry, receipt.clone()));
        entry.updated_at = "2026-06-16T10:00:00Z".into();
        entry.pr_url = "https://github.com/example/demo/pull/18".into();
        assert!(!eligible(&entry, receipt));
    }
}
