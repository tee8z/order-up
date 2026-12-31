//! A worker may have opened the draft before verification. The regular PR
//! watcher follows pr_open runs, so a ready run can outlive its PR.
use super::Controller;
use order_up_adapters::github::{PullRequestState, PullRequestView};
use order_up_core::{config::ProjectRegistry, forge::PrRef, model::RunRow};
use std::collections::{BTreeMap, BTreeSet};
use std::time::{Duration, Instant};

#[derive(Default)]
pub(super) struct PublicationStatus {
    observations: BTreeMap<PrRef, (Instant, Option<PullRequestView>)>,
}

impl Controller {
    pub(super) async fn publication_stops(
        &self,
        runs: &[RunRow],
        registry: &ProjectRegistry,
    ) -> BTreeMap<String, &'static str> {
        let mut stops = BTreeMap::new();
        let mut linked = Vec::new();
        for run in order_up_core::workstreams::current_runs(runs)
            .into_iter()
            .filter(|r| r.stage == "ready" && !r.is_cancelled())
        {
            let Some(profile) = registry.targets.get(&run.target_id) else {
                stops.insert(run.id.clone(), "Target is no longer enrolled.");
                continue;
            };
            if run.profile_hash != profile.digest() {
                stops.insert(
                    run.id.clone(),
                    "Verification policy changed. Review the run before publishing.",
                );
                continue;
            }
            if profile.uses_git_queue() {
                // Git-only targets route any required approval through The Pass.
                stops.insert(run.id.clone(), "Follow landing in The Pass.");
                continue;
            }
            let Some(url) = run.pr_url.as_deref() else {
                continue;
            };
            if let Some(pr) = PrRef::parse_github_pr(url).filter(|pr| {
                pr.repo()
                    .path()
                    .as_str()
                    .eq_ignore_ascii_case(&profile.repository)
            }) {
                linked.push((run, pr));
            } else {
                stops.insert(run.id.clone(), "Cannot confirm the target pull request.");
            }
        }

        // Share observations across runs and board refreshes. Bound the time
        // spent on GitHub per refresh and give unobserved PRs priority.
        let mut cache = self.publication_status.lock().await;
        let active: BTreeSet<_> = linked.iter().map(|(_, pr)| pr.clone()).collect();
        cache.observations.retain(|pr, _| active.contains(pr));
        let mut due: Vec<_> = active.into_iter().filter(|pr| {
            !matches!(cache.observations.get(pr), Some((at, Some(view)))
                if view.state == PullRequestState::Merged || at.elapsed() < Duration::from_secs(300))
        }).collect();
        due.sort_by_key(|pr| cache.observations.get(pr).map(|(at, _)| *at));
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        for pr in due {
            let result =
                tokio::time::timeout_at(deadline, self.deps.github.view_pr(&pr.canonical_url()))
                    .await;
            let timed_out = result.is_err();
            cache
                .observations
                .insert(pr, (Instant::now(), result.ok().and_then(Result::ok)));
            if timed_out {
                break;
            }
        }
        for (run, pr) in linked {
            let view = cache
                .observations
                .get(&pr)
                .and_then(|(_, view)| view.as_ref());
            if let Some(reason) = publication_stop(run, view) {
                stops.insert(run.id.clone(), reason);
            }
        }
        stops
    }
}

fn publication_stop(run: &RunRow, view: Option<&PullRequestView>) -> Option<&'static str> {
    let Some(view) = view else {
        return Some("Pull request status unavailable. Check the PR before publishing.");
    };
    match view.state {
        PullRequestState::Merged => Some("The pull request has already merged."),
        PullRequestState::Closed => Some("The pull request is closed."),
        PullRequestState::Open if run.head.as_ref() == Some(&view.head_ref_oid) => None,
        // A revision may still need to be pushed on top of its original head.
        PullRequestState::Open => {
            let revision = order_up_core::lessons::pr_revise_inputs(run.task_spec.as_deref());
            let base = revision
                .as_ref()
                .and_then(|r| r.expected_head.as_ref())
                .or(run.base.as_ref());
            if revision.is_some() && base == Some(&view.head_ref_oid) {
                None
            } else {
                Some("The pull request has moved to a different commit.")
            }
        }
    }
}
