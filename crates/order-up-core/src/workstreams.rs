//! Pure workstream track and history projections.

use std::collections::{BTreeMap, BTreeSet, HashMap};

use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use time::OffsetDateTime;

use crate::config::ProjectRegistry;
use crate::format_utc_seconds;
use crate::kinds::type_of_stage;
use crate::model::{RunRow, RunTransitionRow};
use crate::needs_you::is_pr_review_run;

pub const STAGES: &[&str] = &[
    "shaping",
    "coding",
    "verifying",
    "review",
    "pr",
    "merged",
    "live",
];

pub const STALLED: &[&str] = &["needs_you", "failed", "interrupted"];
pub const HISTORY: &[&str] = &["cancelled", "closed"];
pub const OWNER_WAIT: &[&str] = &["ready", "publication_attention"];
pub const RECENT_DAYS: i64 = 7;

pub fn track_of_type(station_type: &str) -> Option<&'static str> {
    match station_type {
        "software.queue" => Some("shaping"),
        "software.build" => Some("coding"),
        "software.verify" => Some("verifying"),
        "software.review" | "software.decision" => Some("review"),
        "software.publish" => Some("pr"),
        "software.merge" => Some("merged"),
        "software.deploy" => Some("live"),
        _ => None,
    }
}

pub fn track_of_run_stage(stage: &str) -> Option<&'static str> {
    type_of_stage(stage).and_then(track_of_type)
}

fn stage_index(stage: &str) -> usize {
    STAGES.iter().position(|s| *s == stage).unwrap_or(0)
}

/// Exact port of `workstreams.py::stage_of`.
pub fn stage_of(stage: &str, deployed: bool, reached: &[String]) -> &'static str {
    if deployed {
        return "live";
    }
    if let Some(here) = track_of_run_stage(stage) {
        return here;
    }
    reached
        .iter()
        .filter_map(|s| track_of_run_stage(s))
        .max_by_key(|s| stage_index(s))
        .unwrap_or("shaping")
}

// Both pass and changes requested finish a standalone review with "done".
// Only a merge event can move that review's track past review.
fn run_track(run: &RunRow, outcome: &str, reached: &[String]) -> &'static str {
    if outcome == "done"
        && is_pr_review_run(run.task_spec.as_deref())
        && !reached.iter().any(|stage| stage == "merged")
    {
        return "review";
    }
    stage_of(outcome, false, reached)
}

/// Exact port of `workstreams.py::waiting_on_owner`.
pub fn waiting_on_owner(stage: &str) -> bool {
    STALLED.contains(&stage) || OWNER_WAIT.contains(&stage)
}

/// Check runs, feedback and standalone PR reviews do not own the implementation.
pub fn is_implementation(run: &RunRow) -> bool {
    run.stage_id.is_empty()
        && run.feedback_parent.as_deref().is_none_or(str::is_empty)
        && !is_pr_review_run(run.task_spec.as_deref())
}

/// Exact port of `workstreams.py::lane`.
pub fn lane(run: &RunRow) -> (&str, &str, &str) {
    (
        run.identifier.as_str(),
        run.stage_id.as_str(),
        run.feedback_parent.as_deref().unwrap_or(""),
    )
}

/// Exact port of `workstreams.py::placing`.
pub fn placing(run: &RunRow) -> (&str, i64) {
    (run.created.as_str(), run.attempt)
}

/// Keep the latest run in each lane, separating standalone PR reviews from implementation.
pub fn current_runs(runs: &[RunRow]) -> Vec<&RunRow> {
    current_runs_iter(runs)
}

pub(crate) fn current_runs_iter<'a>(runs: impl IntoIterator<Item = &'a RunRow>) -> Vec<&'a RunRow> {
    let mut order = Vec::new();
    let mut newest: HashMap<_, &'a RunRow> = HashMap::new();
    let mut loose = Vec::new();
    for run in runs {
        if run.identifier.is_empty() {
            loose.push(run);
            continue;
        }
        // A review can share all three lane fields with its implementation.
        let key = (lane(run), is_pr_review_run(run.task_spec.as_deref()));
        match newest.get(&key) {
            None => {
                order.push(key);
                newest.insert(key, run);
            }
            Some(seen) => {
                if placing(run) >= placing(seen) {
                    newest.insert(key, run);
                }
            }
        }
    }
    let mut out: Vec<&'a RunRow> = order.into_iter().map(|k| newest[&k]).collect();
    out.extend(loose);
    out
}

pub fn truncate_chars(s: &str, max_chars: usize) -> String {
    s.chars().take(max_chars).collect()
}

/// One recorded transition step (`workstreams.py::history`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TransitionStep {
    pub stage: String,
    pub at: Option<String>,
}

/// One attempt entry in `workstreams.py::history`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkstreamAttempt {
    #[serde(rename = "runId")]
    pub run_id: String,
    pub attempt: i64,
    pub current: bool,
    pub stage: String,
    pub outcome: String,
    pub summary: String,
    pub head: Option<String>,
    pub pr: Option<String>,
    pub started: Option<String>,
    pub updated: Option<String>,
    pub steps: Vec<TransitionStep>,
    #[serde(rename = "agentIds")]
    pub agent_ids: Vec<String>,
}

/// Complete store-only history of one workstream (`workstreams.py::history`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkstreamHistory {
    #[serde(rename = "issueRef")]
    pub issue_ref: String,
    pub attempts: Vec<WorkstreamAttempt>,
    pub live: Vec<String>,
    pub prs: Vec<String>,
    #[serde(rename = "runIds")]
    pub run_ids: Vec<String>,
    pub observed: String,
}

/// Best-known open decision threads registered by the local Paseo plugin.
pub const PASEO_DECISION_CHATS: &str = "paseo_decision_chats";

/// Stable identity shared by a tracker decision and its mirrored Call.
pub fn decision_text_hash(text: &str) -> String {
    use sha2::{Digest, Sha256};
    format!("{:x}", Sha256::digest(text.as_bytes()))
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PaseoDecisionChat {
    pub issue_id: i64,
    pub issue_ref: String,
    pub wait_id: i64,
    pub request_hash: String,
    pub agent_id: uuid::Uuid,
    #[serde(default)]
    pub delivered: bool,
}

/// Mutually exclusive sections for unresolved controller attention.
#[derive(Debug, Default, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct AttentionCounts {
    pub now: usize,
    pub stopped: usize,
    pub waiting: usize,
    pub maintenance: usize,
    pub earlier: usize,
    pub unresolved: usize,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct AttentionInput {
    run_id: Option<String>,
    raw_attempt: Option<i64>,
    stage: Option<String>,
    action: Option<String>,
    moved_at: Option<String>,
    #[serde(default)]
    maintenance: bool,
}

#[derive(Clone, Copy, Serialize)]
#[serde(rename_all = "lowercase")]
enum Section {
    Now,
    Stopped,
    Waiting,
    Maintenance,
    Earlier,
}

impl AttentionInput {
    fn pending_question(&self, questions: &BTreeSet<(String, i64)>) -> bool {
        let Some(id) = &self.run_id else { return false };
        match self.raw_attempt {
            Some(attempt) => questions.contains(&(id.clone(), attempt)),
            None => questions.iter().any(|(run, _)| run == id),
        }
    }

    fn section(&self, now: OffsetDateTime) -> Section {
        let stage = self.stage.as_deref().unwrap_or_default();
        if matches!(self.action.as_deref(), Some("publish" | "decide"))
            || stage == "publication_attention"
        {
            return Section::Now;
        }
        if matches!(
            stage,
            "queued" | "verification_queued" | "review_queued" | "publish_queued"
        ) {
            return Section::Waiting;
        }
        if self.maintenance {
            return Section::Maintenance;
        }
        let moved = self.moved_at.as_deref().and_then(|s| {
            OffsetDateTime::parse(s, &time::format_description::well_known::Rfc3339).ok()
        });
        if moved.is_some_and(|at| now - at >= time::Duration::hours(72)) {
            Section::Earlier
        } else {
            Section::Stopped
        }
    }
}

/// Stored workstreams board from `settings['order_up_board']`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct StoredBoard {
    pub projects: Vec<Value>,
    pub unfiled: Vec<Value>,
    #[serde(rename = "needsYou")]
    pub needs_you: Vec<Value>,
    #[serde(rename = "needsYouCount")]
    pub needs_you_count: usize,
    pub observed: Option<String>,
    pub pending: bool,
}

impl StoredBoard {
    /// Only the board builder verifies linked drafts and the current target policy.
    /// Keep the raw attempt here so a previous attempt cannot authorize a new brief.
    pub fn publishable_attempts(&self) -> BTreeSet<(String, i64)> {
        self.needs_you
            .iter()
            .filter_map(|value| {
                let row = serde_json::from_value::<AttentionInput>(value.clone()).ok()?;
                if row.action.as_deref() != Some("publish") || row.stage.as_deref() != Some("ready")
                {
                    return None;
                }
                Some((row.run_id?, row.raw_attempt?))
            })
            .collect()
    }

    pub fn focus(
        &mut self,
        now: OffsetDateTime,
        questions: &BTreeSet<(String, i64)>,
    ) -> AttentionCounts {
        let mut counts = AttentionCounts::default();
        for item in &mut self.needs_you {
            let section = match serde_json::from_value::<AttentionInput>(item.clone()) {
                Ok(row) if row.pending_question(questions) => {
                    item["action"] = json!("decide");
                    Section::Now
                }
                Ok(row) => row.section(now),
                Err(_) => Section::Stopped,
            };
            if let Some(fields) = item.as_object_mut() {
                fields.insert("section".into(), json!(section));
            }
            counts.unresolved += 1;
            match section {
                Section::Stopped => counts.stopped += 1,
                Section::Waiting => counts.waiting += 1,
                Section::Maintenance => counts.maintenance += 1,
                Section::Earlier => counts.earlier += 1,
                Section::Now => counts.now += 1,
            }
        }
        counts
    }

    pub fn from_setting(saved: Option<Value>) -> Self {
        if let Some(Value::Object(mut map)) = saved {
            if map.contains_key("projects") {
                map.insert("pending".to_owned(), Value::Bool(false));
                if let Ok(board) = serde_json::from_value(Value::Object(map)) {
                    return board;
                }
            }
        }
        Self {
            projects: Vec::new(),
            unfiled: Vec::new(),
            needs_you: Vec::new(),
            needs_you_count: 0,
            observed: None,
            pending: true,
        }
    }
}

/// Exact port of `workstreams.py::history`.
pub fn build_workstream_history(
    issue_ref: &str,
    runs: &[RunRow],
    transitions: &[RunTransitionRow],
    shipped_environments: &[String],
    threads: &HashMap<(String, i64), Vec<String>>,
    now: OffsetDateTime,
) -> Option<WorkstreamHistory> {
    if runs.is_empty() {
        return None;
    }
    let mut recorded: HashMap<(&str, i64), Vec<TransitionStep>> = HashMap::new();
    for tr in transitions {
        recorded
            .entry((tr.run_id.as_str(), tr.attempt))
            .or_default()
            .push(TransitionStep {
                stage: tr.stage.clone(),
                at: tr.stamp.clone(),
            });
    }

    let mut attempts = Vec::new();
    for run in runs {
        let mut attempt_nums: BTreeSet<i64> = recorded
            .keys()
            .filter(|(rid, _)| *rid == run.id.as_str())
            .map(|(_, att)| *att)
            .collect();
        if attempt_nums.is_empty() {
            attempt_nums.insert(run.effective_attempt());
        }
        for attempt in attempt_nums {
            let steps = recorded
                .get(&(run.id.as_str(), attempt))
                .cloned()
                .unwrap_or_default();
            let current = attempt == run.effective_attempt();
            let outcome = steps
                .last()
                .map(|s| s.stage.clone())
                .unwrap_or_else(|| run.stage.clone());
            let reached: Vec<String> = steps.iter().map(|s| s.stage.clone()).collect();
            let stage = run_track(run, &outcome, &reached).to_owned();
            let summary = if current {
                truncate_chars(&run.summary, 600)
            } else {
                String::new()
            };
            let started = steps
                .first()
                .map(|s| s.at.clone())
                .unwrap_or_else(|| Some(run.created.clone()));
            let updated = steps
                .last()
                .map(|s| s.at.clone())
                .unwrap_or_else(|| Some(run.updated.clone()));
            let agent_ids = threads
                .get(&(run.id.clone(), attempt))
                .cloned()
                .unwrap_or_default();
            attempts.push(WorkstreamAttempt {
                run_id: run.id.clone(),
                attempt,
                current,
                stage,
                outcome,
                summary,
                head: if current { run.head.clone() } else { None },
                pr: run.pr_url.clone(),
                started,
                updated,
                steps,
                agent_ids,
            });
        }
    }

    let mut live: Vec<String> = shipped_environments
        .iter()
        .cloned()
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect();
    live.sort();

    let prs: Vec<String> = runs
        .iter()
        .filter_map(|r| r.pr_url.as_ref().filter(|p| !p.is_empty()).cloned())
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect();

    let run_ids = runs.iter().map(|r| r.id.clone()).collect();

    Some(WorkstreamHistory {
        issue_ref: issue_ref.to_owned(),
        attempts,
        live,
        prs,
        run_ids,
        observed: format_utc_seconds(now),
    })
}

fn project_label_from_target(name: &str, fallback_key: &str) -> String {
    let head = name.split(" · ").next().unwrap_or(name).trim();
    if head.is_empty() {
        fallback_key.to_owned()
    } else {
        head.to_owned()
    }
}

fn attention_action(run: &RunRow, budgets: &crate::model::RetryBudgets) -> &'static str {
    match run.stage.as_str() {
        "ready" => "publish",
        // Match the Retry RPC and run card: a retained review resumes its
        // attempt, uncertain pickup needs inspection, otherwise budgets decide.
        "needs_you" | "failed" | "interrupted" => match run.retained_review_resume() {
            Some(true) => "retry",
            Some(false) => "open",
            None if budgets.allows(run) => "retry",
            None => "queue",
        },
        _ => "open",
    }
}

/// Builds the controller's stored `order_up_board` document from recorded runs and the
/// enrolled project registry, matching `plugin/shared/workstreams.ts::orderUpBoardDocument`
/// and [`StoredBoard`].
/// Keep obsolete or unconfirmed proposals inspectable without inviting publication.
pub fn build_stored_board(
    runs: &[RunRow],
    registry: &ProjectRegistry,
    owner: &str,
    budgets: &crate::model::RetryBudgets,
    report_project: &str,
    now: OffsetDateTime,
    stops: &BTreeMap<String, &str>,
) -> StoredBoard {
    struct ProjectBucket {
        key: String,
        label: String,
        repositories: Vec<String>,
        workstreams: Vec<Value>,
        needs_you_count: usize,
    }

    let mut buckets: BTreeMap<String, ProjectBucket> = BTreeMap::new();
    for target in registry.targets.values() {
        let entry = buckets
            .entry(target.project.clone())
            .or_insert_with(|| ProjectBucket {
                key: target.project.clone(),
                label: project_label_from_target(&target.name, &target.project),
                repositories: Vec::new(),
                workstreams: Vec::new(),
                needs_you_count: 0,
            });
        if !entry.repositories.contains(&target.repository) {
            entry.repositories.push(target.repository.clone());
        }
    }
    if !report_project.is_empty() && !buckets.contains_key(report_project) {
        let label = if report_project == "LAB" {
            "Home lab".to_owned()
        } else {
            report_project.to_owned()
        };
        buckets.insert(
            report_project.to_owned(),
            ProjectBucket {
                key: report_project.to_owned(),
                label,
                repositories: Vec::new(),
                workstreams: Vec::new(),
                needs_you_count: 0,
            },
        );
    }

    let current = current_runs(runs);
    let mut active_runs: Vec<&RunRow> = current
        .into_iter()
        .filter(|run| !HISTORY.contains(&run.stage.as_str()))
        .collect();
    active_runs.sort_by(|a, b| b.updated.cmp(&a.updated).then_with(|| a.id.cmp(&b.id)));

    // Group sibling check/follow-up runs under their issue's implementation lane.
    let mut lane_runs_by_issue: HashMap<&str, Vec<String>> = HashMap::new();
    let mut impl_by_issue: HashMap<&str, &RunRow> = HashMap::new();
    let mut standalone_runs: Vec<&RunRow> = Vec::new();
    for &run in &active_runs {
        if run.identifier.is_empty() {
            standalone_runs.push(run);
        } else if is_implementation(run) {
            impl_by_issue.entry(run.identifier.as_str()).or_insert(run);
        } else {
            lane_runs_by_issue
                .entry(run.identifier.as_str())
                .or_default()
                .push(run.id.clone());
        }
    }
    // Issues that only have non-implementation runs (e.g., check-only runs) still surface.
    let mut primary_runs: Vec<&RunRow> = Vec::new();
    let mut seen_issues: BTreeSet<&str> = BTreeSet::new();
    for &run in &active_runs {
        if run.identifier.is_empty() {
            continue;
        }
        if !seen_issues.insert(run.identifier.as_str()) {
            continue;
        }
        if let Some(&imp) = impl_by_issue.get(run.identifier.as_str()) {
            primary_runs.push(imp);
        } else {
            primary_runs.push(run);
        }
    }
    primary_runs.extend(standalone_runs);

    let project_key_of =
        |run: &RunRow, buckets: &BTreeMap<String, ProjectBucket>| -> Option<String> {
            if let Some(target) = registry.targets.get(&run.target_id) {
                return Some(target.project.clone());
            }
            run.identifier
                .split_once('-')
                .map(|(prefix, _)| prefix)
                .filter(|prefix| buckets.contains_key(*prefix))
                .map(str::to_owned)
        };

    let mut unfiled: Vec<Value> = Vec::new();
    let mut needs_you: Vec<Value> = Vec::new();

    for &run in &primary_runs {
        let stage = run_track(run, &run.stage, &[]);
        let idx = stage_index(stage);
        let run_needs_you = !run.is_cancelled() && waiting_on_owner(&run.stage);
        let issue_ref = (!run.identifier.is_empty()).then_some(run.identifier.as_str());
        let issue_id = (run.issue_id > 0).then_some(run.issue_id);
        let prs: Vec<&str> = run
            .pr_url
            .as_deref()
            .filter(|url| !url.is_empty())
            .into_iter()
            .collect();
        let lane_runs: Vec<String> = issue_ref
            .and_then(|ref_id| lane_runs_by_issue.get(ref_id))
            .map(|ids| {
                ids.iter()
                    .filter(|id| id.as_str() != run.id.as_str())
                    .cloned()
                    .collect()
            })
            .unwrap_or_default();
        let status = if run.stage == "done" || run.stage == "merged" {
            "done"
        } else {
            "active"
        };
        let row = json!({
            "issueRef": issue_ref,
            "issueId": issue_id,
            "title": if run.title.is_empty() { run.identifier.as_str() } else { run.title.as_str() },
            "status": status,
            "stage": stage,
            "track": {
                "stage": stage,
                "index": idx,
                "stages": STAGES,
            },
            "needsYou": run_needs_you,
            "runId": run.id,
            "attempt": run.effective_attempt(),
            "revision": decision_text_hash(&format!("{:?}", (&run.stage,run.attempt,&run.head,&run.summary))),
            "deployedTo": Value::Null,
            "movedAt": (!run.updated.is_empty()).then_some(run.updated.as_str()),
            "prs": prs,
            "tracked": issue_ref.is_some(),
            "laneRuns": lane_runs,
        });
        if let Some(bucket) = project_key_of(run, &buckets).and_then(|key| buckets.get_mut(&key)) {
            bucket.workstreams.push(row);
        } else {
            unfiled.push(row);
        }
    }

    // Build attention entries for every active run waiting on the owner (including check/follow-up runs).
    for &run in &active_runs {
        if run.is_cancelled() || !waiting_on_owner(&run.stage) {
            continue;
        }
        let attempt = budgets.displayed_attempt(run);
        let issue_ref = (!run.identifier.is_empty()).then_some(run.identifier.as_str());
        let issue_id = (run.issue_id > 0).then_some(run.issue_id);
        let title = if !run.title.is_empty() {
            run.title.as_str()
        } else if !run.identifier.is_empty() {
            run.identifier.as_str()
        } else {
            run.id.as_str()
        };
        let reason = if !run.summary.is_empty() {
            truncate_chars(&run.summary, 400)
        } else {
            run.stage.clone()
        };
        let action = attention_action(run, budgets);
        let (action, reason) = if let Some(reason) = stops.get(&run.id) {
            ("open", reason.to_string())
        } else if action == "retry" && !registry.targets.contains_key(&run.target_id) {
            (
                "open",
                format!("Target {} is no longer enrolled. {reason}", run.target_id),
            )
        } else {
            (action, reason)
        };
        if let Some(bucket) = project_key_of(run, &buckets).and_then(|key| buckets.get_mut(&key)) {
            bucket.needs_you_count += 1;
        }
        needs_you.push(json!({
            "key": format!("run:{}", run.id),
            "issueRef": issue_ref,
            "issueId": issue_id,
            "title": title,
            "reason": reason,
            "owner": owner,
            "action": action,
            "runId": run.id,
            "attempt": attempt,
            "rawAttempt": run.attempt,
            "maintenance": crate::lessons::run_task_kind(run.task_spec.as_deref()).as_deref() == Some(crate::lessons::SKILL_CONSOLIDATE_TASK),
            "attempts": budgets.limits.max_attempts,
            "stage": run.stage,
            "movedAt": (!run.updated.is_empty()).then_some(run.updated.as_str()),
        }));
    }

    let projects: Vec<Value> = buckets
        .into_values()
        .map(|bucket| {
            json!({
                "key": bucket.key,
                "label": bucket.label,
                "repositories": bucket.repositories,
                "workstreams": bucket.workstreams,
                "needsYouCount": bucket.needs_you_count,
            })
        })
        .collect();

    StoredBoard {
        projects,
        unfiled,
        needs_you_count: needs_you.len(),
        needs_you,
        observed: Some(format_utc_seconds(now)),
        pending: false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::TargetProfile;
    use time::macros::datetime;

    fn sample_run(id: &str, identifier: &str, target: &str, stage: &str) -> RunRow {
        RunRow {
            id: id.to_owned(),
            issue_id: 8,
            identifier: identifier.to_owned(),
            title: "Document preflight".to_owned(),
            instructions: String::new(),
            fingerprint: String::new(),
            stage: stage.to_owned(),
            attempt: 1,
            created: "2026-12-04T18:00:00+00:00".to_owned(),
            updated: "2026-12-04T18:09:57+00:00".to_owned(),
            head: None,
            tree: None,
            agent_id: None,
            summary: "Verification stage gate failed.".to_owned(),
            pr_url: None,
            cancel: 0,
            base: None,
            target_id: target.to_owned(),
            profile_hash: String::new(),
            stage_id: String::new(),
            stage_hash: None,
            stage_spec: None,
            task_spec: None,
            feedback_parent: None,
            published_head: None,
            published_branch: None,
            order_id: None,
        }
    }

    fn review_run() -> RunRow {
        let mut run = sample_run("review", "DEMO-1", "demo", "done");
        run.pr_url = Some("https://github.com/example/demo/pull/7".to_owned());
        run.task_spec = Some(json!({
            "inputs": {"kind": crate::lessons::PR_REVIEW_TASK, "pr_number": 7, "pr_url": run.pr_url}
        }).to_string());
        run
    }

    fn demo_board(runs: &[RunRow]) -> StoredBoard {
        build_stored_board(
            runs,
            &ProjectRegistry::default(),
            "operator",
            &Default::default(),
            "DEMO",
            datetime!(2026-12-04 19:00 UTC),
            &Default::default(),
        )
    }

    #[test]
    fn completed_pr_review_stays_on_review_track_for_both_verdicts() {
        for verdict in ["pass", "changes"] {
            let mut review = review_run();
            review.summary = format!("Independent review of PR #7: **{verdict}**");
            let board = demo_board(&[review]);
            let row = &board.projects[0]["workstreams"][0];
            assert_eq!(row["status"], "done");
            assert_eq!(row["stage"], "review");
            assert_eq!(
                row["track"],
                json!({"stage": "review", "index": 3, "stages": STAGES})
            );
            assert_eq!(row["prs"][0], "https://github.com/example/demo/pull/7");
            assert_eq!(row["needsYou"], false);
            assert!(board.needs_you.is_empty());
        }
    }

    #[test]
    fn newer_review_cannot_hide_the_implementation_or_its_merge() {
        let mut review = review_run();
        review.created = "2026-12-04T18:05:00+00:00".to_owned();
        review.updated = "2026-12-04T18:15:00+00:00".to_owned();
        for (stage, track, status) in [
            ("coding", "coding", "active"),
            ("pr_open", "pr", "active"),
            ("merged", "merged", "done"),
            ("done", "merged", "done"),
        ] {
            let implementation = sample_run("implementation", "DEMO-1", "demo", stage);
            let mut runs = [review.clone(), implementation];
            for _ in 0..2 {
                let board = demo_board(&runs);
                let rows = board.projects[0]["workstreams"].as_array().unwrap();
                assert_eq!(rows.len(), 1);
                assert_eq!(rows[0]["runId"], "implementation");
                assert_eq!(rows[0]["status"], status);
                assert_eq!(rows[0]["stage"], track);
                assert_eq!(rows[0]["track"]["stage"], track);
                assert_eq!(rows[0]["laneRuns"], json!(["review"]));
                runs.reverse();
            }
        }
    }

    #[test]
    fn review_awaiting_input_stays_in_attention_alongside_the_implementation() {
        let mut review = review_run();
        review.stage = "needs_you".to_owned();
        let implementation = sample_run("implementation", "DEMO-1", "demo", "coding");
        let board = demo_board(&[review, implementation]);
        assert_eq!(
            board.projects[0]["workstreams"][0]["runId"],
            "implementation"
        );
        assert_eq!(board.needs_you_count, 1);
        assert_eq!(board.needs_you[0]["runId"], "review");
    }

    #[test]
    fn review_history_preserves_outcome_and_separate_merge_evidence() {
        let mut review = review_run();
        review.attempt = 2;
        let transitions =
            [(1, "reviewing"), (1, "done"), (2, "merged"), (2, "done")].map(|(attempt, stage)| {
                RunTransitionRow {
                    run_id: review.id.clone(),
                    attempt,
                    stage: stage.to_owned(),
                    stamp: None,
                }
            });
        let history = build_workstream_history(
            "DEMO-1",
            &[review],
            &transitions,
            &["staging".to_owned()],
            &HashMap::new(),
            datetime!(2026-12-04 19:00 UTC),
        )
        .unwrap();
        assert_eq!(history.attempts.len(), 2);
        assert_eq!(history.attempts[0].stage, "review");
        assert_eq!(history.attempts[0].outcome, "done");
        assert_eq!(history.attempts[1].stage, "merged");
        assert_eq!(history.live, ["staging"]);
    }

    #[test]
    fn attention_uses_setup_budget_independently_of_attempt_limit() {
        let mut run = sample_run("r", "issue", "demo", "failed");
        run.agent_id = None;
        run.head = None;
        run.stage_id.clear();
        let mut budgets = crate::model::RetryBudgets::default();
        budgets.limits.max_attempts = 1;
        assert_eq!(attention_action(&run, &budgets), "retry");
        budgets.limits.max_attempts = 5;
        run.attempt = 3;
        budgets.counts.entry(run.id.clone()).or_default().setup = 2;
        assert_eq!(attention_action(&run, &budgets), "queue");
        run.agent_id = Some("worker".into());
        budgets.limits.max_attempts = 2;
        assert_eq!(attention_action(&run, &budgets), "retry");
    }

    #[test]
    fn attention_matches_retry_rpc_for_retained_reviews() {
        use crate::model::{AttemptCeiling, RetryBudgets, REVIEW_INTERRUPTED};

        // Raw 3 after two revisions with a retained head: no new coder fits the
        // cook, but Retry resumes the review at the same attempt.
        let mut run = sample_run("r", "issue", "demo", "needs_you");
        run.agent_id = Some("worker".into());
        run.head = Some("a".repeat(40));
        run.tree = Some("b".repeat(40));
        run.base = Some("c".repeat(40));
        run.pr_url = Some("https://example.invalid/pull/7".into());
        run.summary = "Invalid structured review: missing verdict".into();
        run.attempt = 3;
        let mut budgets = RetryBudgets::default();
        budgets.counts.entry(run.id.clone()).or_default().revisions = 2;
        for ceiling in [AttemptCeiling::LocalCook, AttemptCeiling::Unbounded] {
            budgets.limits.attempt_ceiling = ceiling;
            assert_eq!(run.retained_review_resume(), Some(true));
            assert!(
                !budgets.can_retry(&run),
                "no new coder from a retained review"
            );
            assert_eq!(attention_action(&run, &budgets), "retry", "{ceiling:?}");
        }

        // Raw 2 with spare budget but uncertain pickup: inspect, never retry.
        run.attempt = 2;
        budgets.counts.entry(run.id.clone()).or_default().revisions = 1;
        for summary in [
            format!("{REVIEW_INTERRUPTED}worker pickup unconfirmed."),
            "Invalid structured review: unknown field `agentId`".to_owned(),
        ] {
            run.summary = summary;
            for ceiling in [AttemptCeiling::LocalCook, AttemptCeiling::Unbounded] {
                budgets.limits.attempt_ceiling = ceiling;
                assert!(budgets.allows(&run), "budget alone would allow");
                assert_eq!(run.retained_review_resume(), Some(false));
                assert_eq!(attention_action(&run, &budgets), "open", "{}", run.summary);
            }
        }

        // Without a retained PR the budget and ceiling decide as before.
        run.pr_url = None;
        assert_eq!(run.retained_review_resume(), None);
        assert_eq!(attention_action(&run, &budgets), "retry");
        run.attempt = 3;
        budgets.limits.attempt_ceiling = AttemptCeiling::LocalCook;
        assert_eq!(attention_action(&run, &budgets), "queue");
    }

    #[test]
    fn local_cook_ceiling_bounds_raw_attempts_after_uncounted_rounds() {
        use crate::model::{AttemptCeiling, RetryBudgets, LOCAL_COOK_MAX_ATTEMPT};

        assert_eq!(AttemptCeiling::default(), AttemptCeiling::Unbounded);
        assert_eq!(
            AttemptCeiling::for_local_cook(false),
            AttemptCeiling::Unbounded
        );
        assert_eq!(
            AttemptCeiling::for_local_cook(true),
            AttemptCeiling::LocalCook
        );
        assert_eq!(
            AttemptCeiling::LocalCook.cap(),
            Some(LOCAL_COOK_MAX_ATTEMPT)
        );
        for attempt in 0..LOCAL_COOK_MAX_ATTEMPT {
            assert!(AttemptCeiling::LocalCook.admits_next(attempt), "{attempt}");
            assert_eq!(AttemptCeiling::LocalCook.refusal(attempt), None);
        }
        for attempt in [LOCAL_COOK_MAX_ATTEMPT, LOCAL_COOK_MAX_ATTEMPT + 1] {
            assert!(!AttemptCeiling::LocalCook.admits_next(attempt));
            let refusal = AttemptCeiling::LocalCook.refusal(attempt).unwrap();
            assert!(refusal.contains("limited to 3 attempts"), "{refusal}");
            assert!(refusal.contains(&format!("attempt {attempt}")), "{refusal}");
            assert!(AttemptCeiling::Unbounded.admits_next(attempt));
            assert_eq!(AttemptCeiling::Unbounded.refusal(attempt), None);
        }

        // Two review revisions leave one counted attempt, so the budget alone
        // would offer a fourth raw attempt that no cook session can start.
        let mut run = sample_run("r", "issue", "demo", "needs_you");
        run.agent_id = Some("worker".into());
        run.head = Some("a".repeat(40));
        run.attempt = 3;
        let mut budgets = RetryBudgets::default();
        budgets.counts.entry(run.id.clone()).or_default().revisions = 2;
        assert!(budgets.can_retry(&run), "remote runtimes keep the budget");
        assert_eq!(attention_action(&run, &budgets), "retry");
        budgets.limits.attempt_ceiling = AttemptCeiling::LocalCook;
        assert!(!budgets.can_retry(&run));
        assert_eq!(attention_action(&run, &budgets), "queue");
        assert_eq!(budgets.label(&run), "fix round 2/3");
        run.attempt = 2;
        assert!(budgets.can_retry(&run), "attempt 3 still fits the cook");

        // Setup failures spend a raw attempt too.
        let mut setup = sample_run("s", "issue", "demo", "failed");
        setup.attempt = 3;
        let mut budgets = RetryBudgets::default();
        budgets.limits.max_setup_failures = 10;
        budgets.counts.entry(setup.id.clone()).or_default().setup = 2;
        assert!(budgets.can_retry(&setup));
        budgets.limits.attempt_ceiling = AttemptCeiling::LocalCook;
        assert!(!budgets.can_retry(&setup));

        // The ceiling is runtime state: config never sets or exposes it.
        let limits: crate::config::Limits =
            serde_json::from_str(r#"{"attempt_ceiling":"local_cook"}"#).unwrap();
        assert_eq!(limits.attempt_ceiling, AttemptCeiling::Unbounded);
        let encoded = serde_json::to_value(crate::config::Limits {
            attempt_ceiling: AttemptCeiling::LocalCook,
            ..Default::default()
        })
        .unwrap();
        assert!(encoded.get("attempt_ceiling").is_none(), "{encoded}");
    }

    #[test]
    fn build_stored_board_round_trips_through_from_setting_without_pending() {
        let mut registry = ProjectRegistry::default();
        registry.targets.insert(
            "demo".to_owned(),
            TargetProfile {
                name: "Demo".to_owned(),
                project: "DEMO".to_owned(),
                repository: "example/demo".to_owned(),
                branch: "main".to_owned(),
                status_context: Some("local-gate".to_owned()),
                deployment: "staging".to_owned(),
                manifest: None,
                signoff: false,
                merge_method: None,
                merge: Default::default(),
                post_review_comment: false,
                allow_root_agents_md_edits: false,
                auto_open_pr: true,
                policy_review: None,
                required_actions_checks: None,
                dreams: Default::default(),
                areas: Default::default(),
                nightly: Default::default(),
                pr_advance: Default::default(),
                scorers: Default::default(),
                workflow_proposals: Default::default(),
                post_staging_revert: Default::default(),
                data_tier: Default::default(),
            },
        );
        registry.targets.insert(
            "coordinator".to_owned(),
            TargetProfile {
                name: "Demo Suite · Coordinator".to_owned(),
                project: "FCAST".to_owned(),
                repository: "example/coordinator".to_owned(),
                branch: "master".to_owned(),
                status_context: Some("kitchen/verification".to_owned()),
                deployment: "apps".to_owned(),
                manifest: None,
                signoff: false,
                merge_method: None,
                merge: Default::default(),
                post_review_comment: false,
                allow_root_agents_md_edits: false,
                auto_open_pr: true,
                policy_review: None,
                required_actions_checks: None,
                dreams: Default::default(),
                areas: Default::default(),
                nightly: Default::default(),
                pr_advance: Default::default(),
                scorers: Default::default(),
                workflow_proposals: Default::default(),
                post_staging_revert: Default::default(),
                data_tier: Default::default(),
            },
        );

        let runs = vec![
            sample_run("run-demo", "DEMO-1", "demo", "needs_you"),
            sample_run("run-cancelled", "FCAST-1", "coordinator", "cancelled"),
        ];
        let now = datetime!(2026-12-10 15:00:00 UTC);
        let built = build_stored_board(
            &runs,
            &registry,
            "operator",
            &Default::default(),
            "LAB",
            now,
            &Default::default(),
        );
        assert!(!built.pending);
        assert_eq!(built.needs_you_count, 1);
        assert_eq!(built.needs_you.len(), 1);
        assert_eq!(built.needs_you[0]["issueRef"], "DEMO-1");
        assert_eq!(built.needs_you[0]["action"], "retry");
        assert_eq!(built.needs_you[0]["owner"], "operator");

        let retired = build_stored_board(
            &runs,
            &ProjectRegistry::default(),
            "operator",
            &Default::default(),
            "LAB",
            now,
            &Default::default(),
        );
        assert_eq!(retired.needs_you[0]["action"], "open");
        assert!(retired.needs_you[0]["reason"]
            .as_str()
            .unwrap()
            .contains("no longer enrolled"));

        let serialized = serde_json::to_value(&built).unwrap();
        let reloaded = StoredBoard::from_setting(Some(serialized));
        assert!(!reloaded.pending);
        assert_eq!(reloaded.needs_you_count, 1);
        assert_eq!(reloaded.projects.len(), 3);
        let demo = reloaded
            .projects
            .iter()
            .find(|p| p["key"] == "DEMO")
            .expect("DEMO project bucket");
        assert_eq!(demo["label"], "Demo");
        assert_eq!(demo["needsYouCount"], 1);
        assert_eq!(demo["workstreams"].as_array().unwrap().len(), 1);
        let fcast = reloaded
            .projects
            .iter()
            .find(|p| p["key"] == "FCAST")
            .expect("FCAST project bucket");
        assert_eq!(fcast["label"], "Demo Suite");
        assert!(fcast["workstreams"].as_array().unwrap().is_empty());
    }

    const FOCUS_FIXTURE: &str = include_str!("../tests/fixtures/focus.generated.json");

    #[test]
    fn generated_focus_fixture_matches_plugin() {
        use sha2::{Digest, Sha256};

        // The Nix workspace check receives crates but no plugin. Pin the same
        // bytes in both suites so each isolated build can detect one-sided edits.
        let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
        let packaged = std::env::var_os("NIX_BUILD_TOP").is_some()
            && std::env::var("pname").is_ok_and(|name| name == "order-up-rust-check")
            && !root.join("flake.nix").try_exists().unwrap()
            && !root.join("plugin").try_exists().unwrap();
        if !packaged {
            let canonical = std::fs::read(root.join("plugin/tests/fixtures/focus.json"))
                .expect("full checkout requires the canonical Focus fixture");
            assert_eq!(FOCUS_FIXTURE.as_bytes(), canonical.as_slice());
        }
        assert_eq!(
            hex::encode(Sha256::digest(FOCUS_FIXTURE.as_bytes())),
            "8e4ba5cba0acb2b0b44cce514b75c369e97a67a54762d45cc7e139b70d9b6f60"
        );
    }

    #[test]
    fn section_counts_match_plugin_filters() {
        let fixture: Value = serde_json::from_str(FOCUS_FIXTURE).unwrap();
        let now =
            OffsetDateTime::from_unix_timestamp(fixture["nowMs"].as_i64().unwrap() / 1000).unwrap();
        let mut board = StoredBoard::from_setting(None);
        board.needs_you = fixture["items"].as_array().unwrap().clone();
        for item in &mut board.needs_you {
            item.as_object_mut().unwrap().remove("section");
        }
        board.needs_you[3]["action"] = json!("retry");
        let counts = board.focus(
            now,
            &BTreeSet::from([("four".to_string(), 2), ("one".to_string(), 2)]),
        );
        assert_eq!(json!(counts), fixture["counts"]);
        for (item, expected) in board
            .needs_you
            .iter()
            .zip(fixture["items"].as_array().unwrap())
        {
            assert_eq!(item["section"], expected["section"]);
        }
        assert_eq!(board.needs_you[3]["action"], "decide");
    }
}
