//! Read-only delivery evidence across authorized replicas. Resolve identities
//! before clipping to dates so a later copy cannot move a PR into a new month.
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use order_up_core::delivery::canonical_pr_url;
use order_up_core::digest::{is_active_stage, is_needs_you_stage};
use serde::{Deserialize, Serialize};
use time::{format_description::well_known::Rfc3339, Duration, OffsetDateTime, UtcOffset};

use crate::auth::CallerIdentity;
use crate::replica::{LiveReplicaSlice, SanitizedRollout, SanitizedRun};

#[derive(Clone, Copy, Debug, Serialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
enum Kind {
    Merged,
    Completed,
    Deployed,
    Attention,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Query {
    from: String,
    until: String,
    kind: Option<String>,
    pub repo: Option<String>,
    project: Option<String>,
    team: Option<String>,
    offset: Option<u32>,
    limit: Option<u32>,
}

pub(crate) struct Selection {
    query: Query,
    from: OffsetDateTime,
    until: OffsetDateTime,
    kind: Option<Kind>,
}

fn parse(raw: &str) -> Option<OffsetDateTime> {
    OffsetDateTime::parse(raw.trim(), &Rfc3339)
        .ok()?
        .checked_to_offset(UtcOffset::UTC)
}

impl Query {
    pub fn selection(self) -> Option<Selection> {
        let from = parse(&self.from)?;
        let until = parse(&self.until)?;
        // Calendar ranges can cross a change of UTC offset.
        if until <= from
            || until - from > Duration::hours(366 * 24 + 1)
            || !(1..=100).contains(&self.limit.unwrap_or(50))
            || [&self.repo, &self.project, &self.team]
                .into_iter()
                .flatten()
                .any(|s| s.trim().is_empty() || s.len() > 512)
        {
            return None;
        }
        let kind = match self.kind.as_deref().unwrap_or("all") {
            "all" => None,
            "merged" => Some(Kind::Merged),
            "completed" => Some(Kind::Completed),
            "deployed" => Some(Kind::Deployed),
            "attention" => Some(Kind::Attention),
            _ => return None,
        };
        Some(Selection {
            query: self,
            from,
            until,
            kind,
        })
    }
}

#[derive(Default, Serialize)]
struct Counts {
    merged: usize,
    deployed: usize,
    completed: usize,
    attention: usize,
}

#[derive(Serialize)]
pub(crate) struct Report {
    from: String,
    until: String,
    observed_at: String,
    partial: bool,
    counts: Counts,
    total: usize,
    items: Vec<Item>,
    repositories: BTreeSet<String>,
    teams: BTreeSet<String>,
    projects: BTreeSet<String>,
}

#[derive(Serialize)]
struct Item {
    kind: Kind,
    at: String,
    repository: String,
    source: String,
    team: Option<String>,
    target_id: Option<String>,
    run_id: Option<String>,
    identifier: Option<String>,
    title: Option<String>,
    pr_url: Option<String>,
    environment: Option<String>,
    revision: Option<String>,
    stage: Option<String>,
    reason: Option<&'static str>,
}

#[derive(PartialEq, Eq, PartialOrd, Ord)]
enum Identity<'a> {
    Pr(String),
    Deployment(String, &'a str, &'a str, &'a str),
    Done(&'a str, &'a str),
    Attention(&'a str, &'a str),
}

struct Event<'a> {
    at: OffsetDateTime,
    repo: &'a str,
    source: &'a str,
    team: Option<&'a str>,
    target: Option<&'a str>,
    run: Option<&'a SanitizedRun>,
    reason: Option<&'static str>,
    pr_url: Option<String>,
}

impl Identity<'_> {
    fn kind(&self) -> Kind {
        match self {
            Self::Pr(_) => Kind::Merged,
            Self::Deployment(..) => Kind::Deployed,
            Self::Done(..) => Kind::Completed,
            Self::Attention(..) => Kind::Attention,
        }
    }

    fn item(&self, e: Event<'_>) -> Item {
        let (environment, revision) = match self {
            Self::Deployment(_, _, env, sha) => (Some(env.to_string()), Some(sha.to_string())),
            _ => (None, None),
        };
        let stage = match self {
            Self::Pr(_) => Some("merged"),
            Self::Done(..) => Some("done"),
            Self::Attention(..) => e.run.map(|r| r.stage.as_str()),
            Self::Deployment(..) => None,
        };
        Item {
            kind: self.kind(),
            at: e.at.format(&Rfc3339).expect("UTC event time"),
            repository: e.repo.to_ascii_lowercase(),
            source: e.source.into(),
            team: e.team.map(str::to_owned),
            target_id: e.target.map(str::to_owned),
            run_id: e.run.map(|r| r.id.clone()),
            identifier: e.run.map(|r| r.identifier.clone()),
            title: e.run.map(|r| r.title.clone()),
            pr_url: e.pr_url,
            environment,
            revision,
            stage: stage.map(str::to_owned),
            reason: e.reason,
        }
    }
}

fn deployment_time(row: &SanitizedRollout) -> Option<OffsetDateTime> {
    let start = row.started?;
    let end = row.finished?;
    if !(start > 0.0 && start <= end && end <= row.observed + 5.0 && row.observed.is_finite())
        || row.revision.len() != 40
        || !row
            .revision
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        || row.environment.is_empty()
        || !row
            .environment
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
    {
        return None;
    }
    OffsetDateTime::from_unix_timestamp_nanos((end * 1e9) as i128).ok()
}

fn attention(run: &SanitizedRun, now: OffsetDateTime) -> Option<&'static str> {
    if run.cancel != 0 {
        return None;
    }
    match run.stage.as_str() {
        "failed" => Some("failed"),
        stage if is_needs_you_stage(stage) => Some("decision"),
        stage if is_active_stage(stage) && now - parse(&run.created)? >= Duration::days(1) => {
            Some("aging")
        }
        _ => None,
    }
}

fn unique_target<'a>(source: &'a LiveReplicaSlice, repo: &str) -> Option<&'a str> {
    let mut targets = source
        .target_repositories
        .iter()
        .filter(|(_, r)| r.eq_ignore_ascii_case(repo));
    let (target, _) = targets.next()?;
    targets.next().is_none().then_some(target)
}

fn collect<'a>(
    data: &'a LiveReplicaSlice,
    team: Option<&'a str>,
    caller: &CallerIdentity,
    now: OffsetDateTime,
    mut emit: impl FnMut(Identity<'a>, Event<'a>),
) {
    let source = data.dev_id.as_str();
    let event =
        |repo: &'a str, target: Option<&'a str>, at, run: Option<&'a SanitizedRun>, pr_url| Event {
            at,
            repo,
            source,
            team,
            target,
            run,
            reason: None,
            pr_url,
        };
    let mut runs = BTreeMap::new();
    for run in &data.runs {
        let Some(repo) = run.repository.as_deref().filter(|r| caller.allows_repo(r)) else {
            continue;
        };
        runs.insert(run.id.as_str(), (repo, run));
        if let Some(reason) = attention(run, now) {
            let Some(at) = parse(&run.updated) else {
                continue;
            };
            let mut e = event(
                repo,
                Some(&run.target_id),
                at,
                Some(run),
                run.pr_url.as_deref().and_then(canonical_pr_url),
            );
            e.reason = Some(reason);
            emit(Identity::Attention(source, &run.id), e);
        }
    }
    for row in &data.transitions {
        if !matches!(row.stage.as_str(), "merged" | "done") {
            continue;
        }
        let Some(&(repo, run)) = runs.get(row.run_id.as_str()) else {
            continue;
        };
        let Some(at) = parse(&row.stamp) else {
            continue;
        };
        // Never attach a new attempt's PR to an older transition.
        let current = if run.attempt == row.attempt {
            run.pr_url.as_deref()
        } else {
            None
        };
        let url = row.pr_url.as_deref().or(current).and_then(canonical_pr_url);
        let key = if row.stage == "done" {
            Identity::Done(source, &run.id)
        } else if let Some(url) = &url {
            Identity::Pr(url.clone())
        } else {
            continue;
        };
        emit(key, event(repo, Some(&run.target_id), at, Some(run), url));
    }
    for row in &data.land_queue {
        if row.state != "merged" || !caller.allows_repo(&row.repository) {
            continue;
        }
        let Some(at) = parse(&row.updated_at) else {
            continue;
        };
        let url = format!(
            "https://github.com/{}/pull/{}",
            row.repository.to_ascii_lowercase(),
            row.pr_number
        );
        if !row.pr_url.is_empty() && canonical_pr_url(&row.pr_url).as_ref() != Some(&url) {
            continue;
        }
        let run = row
            .run_id
            .as_deref()
            .and_then(|id| runs.get(id))
            .map(|(_, r)| *r)
            .filter(|r| r.target_id == row.target_id);
        emit(
            Identity::Pr(url.clone()),
            event(&row.repository, Some(&row.target_id), at, run, Some(url)),
        );
    }
    for row in &data.imported_merges {
        if !caller.allows_repo(&row.repository) {
            continue;
        }
        let Some(at) = parse(&row.merged_at) else {
            continue;
        };
        emit(
            Identity::Pr(row.url.clone()),
            event(
                &row.repository,
                unique_target(data, &row.repository),
                at,
                None,
                Some(row.url.clone()),
            ),
        );
    }
    for row in &data.rollouts {
        if !caller.allows_repo(&row.repository)
            || !data
                .target_repositories
                .get(&row.target)
                .is_some_and(|r| r.eq_ignore_ascii_case(&row.repository))
        {
            continue;
        }
        let Some(at) = deployment_time(row) else {
            continue;
        };
        emit(
            Identity::Deployment(
                row.repository.to_ascii_lowercase(),
                &row.target,
                &row.environment,
                &row.revision,
            ),
            event(&row.repository, Some(&row.target), at, None, None),
        );
    }
}

impl Selection {
    pub fn report(
        self,
        caller: CallerIdentity,
        sources: Vec<(Arc<LiveReplicaSlice>, Option<String>)>,
        now: OffsetDateTime,
        partial: bool,
    ) -> Report {
        let q = self.query;
        let mut report = Report {
            from: q.from,
            until: q.until,
            observed_at: now.format(&Rfc3339).expect("UTC clock"),
            partial,
            counts: Counts::default(),
            total: 0,
            items: Vec::new(),
            repositories: BTreeSet::new(),
            teams: BTreeSet::new(),
            projects: BTreeSet::new(),
        };
        let mut evidence = BTreeMap::new();
        // Source order is deterministic even when multiple replicas agree.
        for (data, team) in &sources {
            collect(data, team.as_deref(), &caller, now, |key, event| {
                if event.at > now {
                    return;
                }
                report.repositories.insert(event.repo.to_ascii_lowercase());
                if let Some(team) = event.team {
                    report.teams.insert(team.into());
                }
                if let Some(target) = event.target {
                    report.projects.insert(target.into());
                }
                if q.repo
                    .as_ref()
                    .is_some_and(|repo| !repo.eq_ignore_ascii_case(event.repo))
                    || q.team.as_deref().is_some_and(|t| Some(t) != event.team)
                    || q.project
                        .as_deref()
                        .is_some_and(|p| Some(p) != event.target)
                {
                    return;
                }
                let rank = |e: &Event<'_>| (e.at, e.run.is_none());
                if evidence
                    .get(&key)
                    .is_none_or(|old| rank(&event) < rank(old))
                {
                    evidence.insert(key, event);
                }
            });
        }
        let mut selected = Vec::new();
        for (id, event) in evidence {
            let kind = id.kind();
            if kind != Kind::Attention && !(self.from..self.until).contains(&event.at) {
                continue;
            }
            match kind {
                Kind::Merged => report.counts.merged += 1,
                Kind::Deployed => report.counts.deployed += 1,
                Kind::Completed => report.counts.completed += 1,
                Kind::Attention => report.counts.attention += 1,
            }
            if self.kind.map_or(kind != Kind::Attention, |k| k == kind) {
                selected.push((id, event));
            }
        }
        // Stable sort keeps identity as the tie-breaker across page requests.
        selected.sort_by_key(|(_, e)| std::cmp::Reverse(e.at));
        report.total = selected.len();
        report.items = selected
            .into_iter()
            .skip(q.offset.unwrap_or(0) as usize)
            .take(q.limit.unwrap_or(50) as usize)
            .map(|(key, e)| key.item(e))
            .collect();
        report
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn attention_tracks_current_status_and_exact_age() {
        let now = parse("2026-12-12T12:00:00Z").unwrap();
        let mut run = SanitizedRun {
            id: "r".into(),
            target_id: "a".into(),
            repository: Some("org/a".into()),
            title: "Task".into(),
            identifier: "A-1".into(),
            stage: "queued".into(),
            attempt: 1,
            created: "2026-12-11T12:00:01Z".into(),
            updated: "2026-12-12T11:00:00Z".into(),
            pr_url: None,
            cancel: 0,
            order_id: None,
        };
        assert_eq!(attention(&run, now), None);
        assert_eq!(attention(&run, now + Duration::seconds(1)), Some("aging"));
        run.stage = "ready".into();
        assert_eq!(attention(&run, now), Some("decision"));
        run.stage = "failed".into();
        assert_eq!(attention(&run, now), Some("failed"));
        run.cancel = 1;
        assert_eq!(attention(&run, now), None);
    }

    #[test]
    fn deployments_require_a_revision_and_complete_plausible_timing() {
        let mut receipt = SanitizedRollout {
            source: "monitor".into(),
            app: "api".into(),
            target: "alpha".into(),
            repository: "org/alpha".into(),
            branch: "main".into(),
            environment: "prod".into(),
            revision: "c".repeat(40),
            started: Some(10.0),
            finished: Some(11.5),
            duration: Some(1.5),
            observed: 12.0,
        };
        assert_eq!(
            deployment_time(&receipt).unwrap().unix_timestamp_nanos(),
            11_500_000_000
        );
        for end in [None, Some(f64::NAN), Some(9.0), Some(18.0)] {
            receipt.finished = end;
            assert_eq!(deployment_time(&receipt), None);
        }
        receipt.finished = Some(11.5);
        receipt.revision = "latest".into();
        assert_eq!(deployment_time(&receipt), None);
    }
}
