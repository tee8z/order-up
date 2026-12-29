//! Derive batch identity from durable task inputs, including pre-upgrade rows.
use std::collections::{BTreeMap, BTreeSet};

use order_up_core::{
    evals::DreamBatch, format_utc_seconds, lessons::SKILL_CONSOLIDATE_TASK, OrderUpError, Result,
};
use sqlx::SqliteConnection;
use time::{format_description::well_known::Rfc3339, Duration, OffsetDateTime};

pub enum DreamTrigger {
    Scheduled,
    Owner,
}

pub struct DreamPolicy {
    pub trigger: DreamTrigger,
    pub limit: i64,
    pub min_lessons: u64,
}

pub enum DreamIntake {
    Queued(crate::InsertRunOutcome),
    Suppressed(DreamBatch),
    Skipped(DreamSkip),
}

#[derive(Debug, PartialEq, Eq)]
pub enum DreamSkip {
    ExecutionHold,
    InputsChanged,
}
impl DreamSkip {
    pub fn reason(&self) -> &'static str {
        match self {
            Self::ExecutionHold => "execution_hold",
            Self::InputsChanged => "inputs_changed",
        }
    }
}

pub(crate) enum Admission {
    Queue,
    Suppress(DreamBatch),
    Skip(DreamSkip),
}

pub(crate) async fn held(conn: &mut SqliteConnection) -> Result<bool> {
    use order_up_core::settings::{ExecutionHoldSetting, EXECUTION_HOLD};
    let raw = crate::store::OrderUpReadStore
        .setting_raw(conn, EXECUTION_HOLD.as_str())
        .await?;
    Ok(raw.is_some_and(|text| !matches!(serde_json::from_str::<ExecutionHoldSetting>(&text),Ok(hold) if !hold.enabled)))
}

#[derive(serde::Deserialize)]
struct Task {
    inputs: Inputs,
}

#[derive(serde::Deserialize)]
struct Inputs {
    kind: String,
    area: Option<String>,
    lesson_ids: BTreeSet<String>,
}

// Kind is fixed by the parser. Target comes from the run, never the payload.
#[derive(PartialEq, Eq, PartialOrd, Ord)]
struct Key {
    target: String,
    area: Option<String>,
    ids: BTreeSet<String>,
}
impl Key {
    fn parse(target: &str, spec: &str) -> Option<Self> {
        let Task { inputs } = serde_json::from_str(spec).ok()?;
        (inputs.kind == SKILL_CONSOLIDATE_TASK && !inputs.lesson_ids.is_empty()).then(|| Self {
            target: target.into(),
            area: inputs.area,
            ids: inputs.lesson_ids,
        })
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Draft {
    Open,
    Unconfirmed,
    Closed,
    Merged,
    None,
}

#[derive(Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Stop {
    #[serde(rename = "owner_stop")]
    Owner,
    Interrupted,
    ReplyUnreadable,
    WorkerLookupFailed,
    CodingSessionError,
    PublicationUnavailable,
    InvalidResult,
    MissingResult,
    RejectedHandoff,
    WorkerReportedError,
}

impl Stop {
    pub(crate) fn from_notice(value: Option<&str>) -> Option<Self> {
        match value? {
            "worker_missing_result" => Some(Self::MissingResult),
            name => serde_json::from_value(serde_json::Value::String(name.into())).ok(),
        }
    }

    fn legacy(summary: &str) -> Option<Self> {
        // Only a controller-generated session error can authorize a retry.
        if summary.starts_with(
            "Coding session ended with an error. Category: coding_session_error. Attempt history: ",
        ) {
            return Some(Self::CodingSessionError);
        }
        [
            "publication_unavailable",
            "invalid_result",
            "missing_result",
            "rejected_handoff",
            "reply_unreadable",
            "worker_lookup_failed",
            "worker_reported_error",
        ]
        .into_iter()
        .find(|c| summary.contains(&format!("Category: {c}.")))
        .and_then(|name| Self::from_notice(Some(name)))
    }
}

struct Attempt {
    sequence: i64,
    id: String,
    stage: String,
    updated: String,
    draft: Draft,
    question: bool,
    stop: Option<Stop>,
    publishing: bool,
}
impl Attempt {
    fn merged(&self) -> bool {
        self.stage == "merged" || self.draft == Draft::Merged
    }
    fn draft(&self) -> bool {
        self.draft == Draft::Open
    }
    fn active(&self) -> bool {
        self.question
            || self.publishing
            || (crate::ACTIVE_STAGES.contains(&self.stage.as_str())
                && !(self.stage == "pr_open"
                    && matches!(self.draft, Draft::Closed | Draft::Merged)))
    }
    fn category(&self) -> Option<&'static str> {
        match self.stop? {
            Stop::Owner | Stop::Interrupted | Stop::CodingSessionError => None,
            Stop::ReplyUnreadable => Some("reply_unreadable"),
            Stop::WorkerLookupFailed => Some("worker_lookup_failed"),
            Stop::PublicationUnavailable => Some("publication_unavailable"),
            Stop::InvalidResult => Some("invalid_result"),
            Stop::MissingResult => Some("missing_result"),
            Stop::RejectedHandoff => Some("rejected_handoff"),
            Stop::WorkerReportedError => Some("worker_reported_error"),
        }
    }
    fn transient(&self) -> bool {
        (self.stage == "interrupted" && self.stop == Some(Stop::Interrupted))
            || (matches!(self.stage.as_str(), "needs_you" | "failed")
                && self.stop == Some(Stop::CodingSessionError))
    }
}

async fn history(
    conn: &mut SqliteConnection,
    target: Option<&str>,
) -> Result<BTreeMap<Key, Vec<Attempt>>> {
    let mut groups = BTreeMap::<Key, Vec<Attempt>>::new();
    // Insertion order survives wall clock corrections. No age or row cutoff.
    // Read-only snapshots can predate both journals. The writer always uses
    // current tables, so a missing journal cannot authorize new work.
    let legacy = target.is_none()
        && (!crate::scorers::has_table(conn, "publication_claims").await?
            || !crate::scorers::has_table(conn, "order_up_delivery_prs").await?);
    let sql = if legacy {
        "SELECT rowid,target_id,task_spec,id,stage,updated,pr_url,summary,0,NULL,NULL,0 FROM runs
         WHERE task_spec LIKE '%skill-consolidate%' ORDER BY rowid DESC"
    } else {
        "SELECT r.rowid,r.target_id,r.task_spec,r.id,r.stage,r.updated,r.pr_url,r.summary,
         EXISTS(SELECT 1 FROM publication_claims p WHERE p.run_id=r.id),
         (SELECT CASE WHEN d.merged_at IS NOT NULL THEN 'merged'
                      WHEN d.closed_at IS NOT NULL THEN 'closed' ELSE 'open' END
          FROM order_up_delivery_prs d WHERE d.issue_ref=r.identifier AND d.url=r.pr_url
          ORDER BY d.observed_at DESC LIMIT 1),
         (SELECT value FROM settings WHERE key='dream_stop:'||r.id||':'||r.attempt),
         r.stage='needs_you' AND EXISTS(SELECT 1 FROM run_questions q
           WHERE q.run_id=r.id AND q.attempt=r.attempt AND q.status IN ('pending','answered'))
         FROM runs r WHERE r.task_spec LIKE '%skill-consolidate%' AND (? IS NULL OR r.target_id = ?)
         ORDER BY r.rowid DESC"
    };
    type Row = (
        i64,
        String,
        String,
        String,
        String,
        String,
        Option<String>,
        String,
        bool,
        Option<String>,
        Option<String>,
        bool,
    );
    let query = sqlx::query_as::<_, Row>(sql);
    let rows = if legacy {
        query
    } else {
        query.bind(target).bind(target)
    }
    .fetch_all(conn)
    .await
    .map_err(|e| OrderUpError::Database(e.to_string()))?;
    for (
        sequence,
        target,
        spec,
        id,
        stage,
        updated,
        pr,
        summary,
        publishing,
        observed,
        stored,
        question,
    ) in rows
    {
        if let Some(key) = Key::parse(&target, &spec) {
            let draft = match (stage.as_str(), observed.as_deref()) {
                ("merged", _) | (_, Some("merged")) => Draft::Merged,
                ("closed", _) | (_, Some("closed")) => Draft::Closed,
                ("cancelled", Some("open")) => Draft::Unconfirmed,
                ("pr_open", _) | (_, Some("open")) => Draft::Open,
                (_, _) if pr.is_some_and(|p| !p.trim().is_empty()) => Draft::Unconfirmed,
                _ => Draft::None,
            };
            groups.entry(key).or_default().push(Attempt {
                id,
                updated,
                draft,
                sequence,
                question,
                stop: if question {
                    Some(Stop::Owner)
                } else if matches!(stage.as_str(), "needs_you" | "failed" | "interrupted") {
                    stored.map_or_else(
                        || Stop::legacy(&summary),
                        |raw| serde_json::from_str(&raw).ok(),
                    )
                } else {
                    None
                },
                stage,
                publishing,
            });
        }
    }
    Ok(groups)
}

fn decision(key: &Key, runs: &[Attempt], now: OffsetDateTime) -> DreamBatch {
    let mut next = None;
    let latest = &runs[0];
    let (prior, reason) = if let Some(r) = runs.iter().find(|r| r.draft()) {
        (r, "open_draft")
    } else if let Some(r) = runs.iter().find(|r| r.active()) {
        (r, "already_active")
    } else if let Some(r) = runs.iter().find(|r| r.merged()) {
        (r, "merged")
    } else if publication_block(latest) {
        (latest, "publication_unavailable")
    } else if latest.stage == "cancelled" && latest.draft == Draft::Unconfirmed {
        (latest, "cancelled_with_pr")
    } else if latest.draft == Draft::Unconfirmed {
        (latest, "draft_unconfirmed")
    } else if let Some(r) = runs
        .iter()
        .find(|r| r.category().is_some() || (r.stage == "needs_you" && !r.transient()))
    {
        (r, r.category().unwrap_or("needs_you"))
    } else if !latest.transient() {
        (latest, "stopped")
    } else if runs.len() >= 3 {
        (latest, "retry_budget_exhausted")
    } else if let Ok(stamp) = OffsetDateTime::parse(&latest.updated, &Rfc3339) {
        let due = stamp.saturating_add(Duration::days(if runs.len() == 1 { 1 } else { 2 }));
        next = Some(format_utc_seconds(due));
        (latest, if now >= due { "eligible" } else { "backoff" })
    } else {
        (latest, "unknown_failure_time")
    };
    DreamBatch {
        blocks_target: false,
        target_id: key.target.clone(),
        area: key.area.clone(),
        run_ids: runs.iter().map(|r| r.id.clone()).collect(),
        run_id: prior.id.clone(),
        stage: prior.stage.clone(),
        reason: reason.into(),
        next_eligible: next,
    }
}

// Use creation order rather than timestamps. Owner Retry replaces the current
// attempt in place, while explicit Consolidate creates a new run.
fn publication_block(attempt: &Attempt) -> bool {
    matches!(
        attempt.stage.as_str(),
        "failed" | "needs_you" | "interrupted"
    ) && attempt.category() == Some("publication_unavailable")
}

pub(crate) async fn summaries(
    conn: &mut SqliteConnection,
    now: OffsetDateTime,
) -> Result<Vec<DreamBatch>> {
    let groups = history(conn, None).await?;
    let mut latest = BTreeMap::new();
    for (key, runs) in &groups {
        let seq = latest.entry(&key.target).or_insert(runs[0].sequence);
        *seq = (*seq).max(runs[0].sequence);
    }
    let mut paused = BTreeSet::new();
    let mut batches = Vec::new();
    for (key, runs) in &groups {
        let mut batch = decision(key, runs, now);
        let newest = latest[&key.target] == runs[0].sequence;
        batch.blocks_target = newest && publication_block(&runs[0]);
        if batch.blocks_target
            || runs.iter().any(|r| r.active() || r.draft())
            || (newest && runs[0].draft == Draft::Unconfirmed && runs[0].stage != "cancelled")
        {
            paused.insert(&key.target);
        }
        if batch.reason == "merged" {
            let pending: bool = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM work_lessons WHERE target_id=? AND consolidated_at IS NULL AND id IN (SELECT value FROM json_each(?)))")
                .bind(&key.target).bind(serde_json::json!(key.ids).to_string())
                .fetch_one(&mut *conn).await.map_err(|e| OrderUpError::Database(e.to_string()))?;
            if pending {
                batch.reason = "merged_pending_lessons".into();
            }
        }
        batches.push(batch);
    }
    for batch in &mut batches {
        if paused.contains(&batch.target_id)
            && matches!(batch.reason.as_str(), "eligible" | "backoff")
        {
            batch.reason = "target_paused".into();
            batch.next_eligible = None;
        }
    }
    Ok(batches)
}

pub(crate) async fn guard(
    conn: &mut SqliteConnection,
    req: &mut crate::InsertRunRequest,
    policy: DreamPolicy,
    now: OffsetDateTime,
) -> Result<Admission> {
    let DreamPolicy {
        trigger,
        limit,
        min_lessons: min,
    } = policy;
    let manual = matches!(trigger, DreamTrigger::Owner);
    if !manual && held(conn).await? {
        return Ok(Admission::Skip(DreamSkip::ExecutionHold));
    }
    let key = Key::parse(&req.target_id, req.task_spec.as_deref().unwrap_or_default())
        .ok_or_else(|| OrderUpError::InvalidInput("Invalid consolidation inputs".into()))?;
    let groups = history(conn, Some(&req.target_id)).await?;
    // Preserve target-wide exclusion while a worker or a draft owns the edits.
    for (k, v) in &groups {
        if v.iter().any(|r| r.active() || r.draft()) {
            return Ok(Admission::Suppress(decision(k, v, now)));
        }
    }
    // A URL on a stopped legacy run is evidence to inspect, not proof of
    // an open PR. Never automatically supersede it. Keep the owner link.
    if let Some((k, v)) = groups.iter().max_by_key(|(_, v)| v[0].sequence) {
        let last = &v[0];
        if publication_block(last) {
            if !manual {
                return Ok(Admission::Suppress(decision(k, v, now)));
            }
            if k != &key {
                req.initial_summary.push_str(&format!(
                    " Previous publication failure: /runs/{}.",
                    last.id
                ));
            }
        }
        if last.draft == Draft::Unconfirmed {
            if !manual && last.stage != "cancelled" {
                return Ok(Admission::Suppress(decision(k, v, now)));
            }
            req.initial_summary
                .push_str(&format!(" Check the unresolved PR on /runs/{}.", last.id));
        }
    }
    if let Some(runs) = groups.get(&key) {
        let batch = decision(&key, runs, now);
        if !manual && batch.reason != "eligible" {
            return Ok(Admission::Suppress(batch));
        }
        req.initial_summary
            .push_str(&format!(" Previous run: /runs/{}", batch.run_id));
    }
    // Delivery or lesson edits can commit between the initial read and this write.
    let current = crate::store::OrderUpReadStore
        .consolidation_brief_at(conn, Some(&key.target), limit, now, key.area.as_deref())
        .await?;
    if current.total_unconsolidated < min
        || current.lesson_ids.into_iter().collect::<BTreeSet<_>>() != key.ids
    {
        return Ok(Admission::Skip(DreamSkip::InputsChanged));
    }
    Ok(Admission::Queue)
}

pub(crate) async fn check_retry(
    conn: &mut SqliteConnection,
    run: &order_up_core::model::RunRow,
) -> Result<()> {
    let Some(key) = Key::parse(&run.target_id, run.task_spec.as_deref().unwrap_or_default()) else {
        return Ok(());
    };
    let groups = history(conn, Some(&key.target)).await?;
    if let Some(other) = groups
        .values()
        .flatten()
        .find(|r| r.id != run.id && (r.active() || r.draft()))
    {
        let action = if other.question {
            "Use Cancel on that waiting run to release the target, then try again."
        } else {
            "Resolve that run before retrying."
        };
        return Err(OrderUpError::Conflict(format!(
            "Consolidation already active on /runs/{}. {action}",
            other.id
        )));
    }
    if run.is_cancelled()
        || groups
            .get(&key)
            .is_some_and(|runs| runs.iter().any(|r| r.id == run.id && r.merged()))
    {
        return Err(OrderUpError::Conflict(
            "This consolidation was cancelled or merged.".into(),
        ));
    }
    // A replaced head can merge without delivering anything. Check the frozen
    // inputs, including partial delivery by a different batch, before resuming.
    let pending: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM work_lessons WHERE target_id=? AND consolidated_at IS NULL
         AND id IN (SELECT value FROM json_each(?))",
    )
    .bind(&key.target)
    .bind(serde_json::json!(key.ids).to_string())
    .fetch_one(conn)
    .await
    .map_err(|e| OrderUpError::Database(e.to_string()))?;
    if pending != key.ids.len() as i64 {
        return Err(OrderUpError::Conflict(
            "Some consolidation lessons are no longer pending. Use Consolidate to refresh the batch.".into(),
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn only_session_errors_retry_after_a_coder_stop() {
        let key = Key {
            target: "demo".into(),
            area: None,
            ids: BTreeSet::from(["lesson".into()]),
        };
        let now = time::macros::datetime!(2026-12-15 00:00 UTC);
        let attempt = |summary: &str| Attempt {
            sequence: 1,
            id: "prior".into(),
            stage: "needs_you".into(),
            updated: "2026-12-10T00:00:00Z".into(),
            draft: Draft::None,
            question: false,
            stop: Stop::legacy(summary),
            publishing: false,
        };
        let session = "Coding session ended with an error. Category: coding_session_error. Attempt history: /runs/demo";
        assert_eq!(decision(&key, &[attempt(session)], now).reason, "eligible");
        for summary in [
            "Owner question",
            "Verification failed",
            "Invalid structured review: unknown field",
            "Category: coding_session_error.",
            "Unknown",
        ] {
            assert_eq!(decision(&key, &[attempt(summary)], now).reason, "needs_you");
        }
        for category in [
            "missing_result",
            "invalid_result",
            "rejected_handoff",
            "reply_unreadable",
            "worker_lookup_failed",
            "worker_reported_error",
        ] {
            let prior = attempt(&format!("Stopped. Category: {category}."));
            assert_eq!(
                decision(&key, &[attempt(session), prior], now).reason,
                category
            );
        }
    }

    #[test]
    fn batch_identity_uses_target_kind_area_and_set() {
        let a = r#"{"inputs":{"kind":"skill-consolidate","lesson_ids":["a","b"]}}"#;
        let b = r#"{"inputs":{"kind":"skill-consolidate","lesson_ids":["b","a","b"]}}"#;
        let key = Key::parse("demo", a).unwrap();
        assert!(Some(&key) == Key::parse("demo", b).as_ref());
        assert!(Some(&key) != Key::parse("other", a).as_ref());
        assert!(
            Some(&key)
                != Key::parse("demo", &a.replace("\"kind\"", "\"area\":\"docs\",\"kind\""))
                    .as_ref()
        );
        assert!(Key::parse("demo", &a.replace("skill-consolidate", "other")).is_none());
    }
}
