//! Loopback delivery-times & forecast endpoint (`POST /api/v1/delivery`),
//! replacing `factory/delivery_times.py` with direct `OrderUpReadDb::delivery_ledger`
//! + `ForecastReadDb` computation matching `plugin/shared/delivery.ts`.

use std::collections::{BTreeMap, BTreeSet};

use axum::extract::State;
use axum::http::{header, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::Json;
use order_up_core::delivery::canonical_pr_url;
use serde::Deserialize;
use serde_json::{json, Value};
use time::format_description::well_known::Rfc3339;
use time::OffsetDateTime;

use crate::actor::Actor;
use crate::state::AppState;

#[derive(Debug, Deserialize)]
pub struct DeliveryRequest {
    pub kind: String,
    #[serde(rename = "issueId")]
    pub issue_id: Option<i64>,
    #[serde(default)]
    pub items: Vec<DeliveryItemInput>,
    #[serde(default)]
    pub status: Option<String>,
    #[serde(rename = "asOf")]
    pub as_of: Option<f64>,
    #[serde(default)]
    pub stale: bool,
}

#[derive(Debug, Deserialize)]
pub struct DeliveryItemInput {
    #[serde(rename = "ref")]
    pub issue_ref: String,
    #[serde(default)]
    pub id: Option<i64>,
    #[serde(default)]
    pub links: Vec<String>,
    #[serde(default)]
    pub url: Option<String>,
    #[serde(default)]
    pub pull: Option<Value>,
}

fn parse_stamp(raw: &str) -> Option<f64> {
    OffsetDateTime::parse(raw, &Rfc3339)
        .ok()
        .map(|dt| dt.unix_timestamp() as f64)
}

fn phase_of(stage: &str) -> &'static str {
    match stage {
        "queued" | "preparing" => "Queue",
        "coding" | "packaging" => "Coding",
        "verification_queued" | "checking" => "Verification",
        "review_queued" | "reviewing" => "Review",
        "ready"
        | "publish_queued"
        | "publishing"
        | "publication_retry"
        | "publication_attention" => "Publish",
        "pr_open" => "PR review",
        _ => "Other",
    }
}

/// `POST /api/v1/delivery` — computes delivery timeline, phase breakdown, PRs, rollouts, and forecasts.
pub async fn delivery_times(
    _actor: Actor,
    State(state): State<AppState>,
    Json(req): Json<DeliveryRequest>,
) -> Response {
    let now_unix = req
        .as_of
        .unwrap_or_else(|| state.now().unix_timestamp() as f64);

    let mut issue_refs: BTreeSet<String> = BTreeSet::new();
    let mut extra_pr_urls: BTreeSet<String> = BTreeSet::new();
    let mut warnings: Vec<String> = Vec::new();
    if req.stale {
        warnings.push(
            "Tracker roadmap snapshot is stale; timings reflect the last observed state."
                .to_owned(),
        );
    }

    if req.kind == "inbox" {
        if let Some(issue_id) = req.issue_id {
            match state.db.all_runs().await {
                Ok(all) => {
                    for run in all.into_iter().filter(|r| r.issue_id == issue_id) {
                        issue_refs.insert(run.identifier);
                        if let Some(pr) = run.pr_url.as_deref().and_then(canonical_pr_url) {
                            extra_pr_urls.insert(pr);
                        }
                    }
                }
                Err(err) => {
                    state.metrics.inc_errors();
                    return (
                        StatusCode::INTERNAL_SERVER_ERROR,
                        [(header::CACHE_CONTROL, "no-store")],
                        Json(json!({ "error": err.to_string() })),
                    )
                        .into_response();
                }
            }
        }
    } else {
        for item in &req.items {
            if !item.issue_ref.is_empty() {
                issue_refs.insert(item.issue_ref.clone());
            }
            for link in &item.links {
                if let Some(u) = canonical_pr_url(link) {
                    extra_pr_urls.insert(u);
                }
            }
            if let Some(u) = item.url.as_deref().and_then(canonical_pr_url) {
                extra_pr_urls.insert(u);
            }
        }
    }

    let refs_vec: Vec<String> = issue_refs.iter().cloned().collect();
    let urls_vec: Vec<String> = extra_pr_urls.iter().cloned().collect();
    let ledger = match state.db.delivery_ledger(&refs_vec, &urls_vec).await {
        Ok(l) => l,
        Err(err) => {
            state.metrics.inc_errors();
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                [(header::CACHE_CONTROL, "no-store")],
                Json(json!({ "error": err.to_string() })),
            )
                .into_response();
        }
    };

    // Group transitions & deployments by (run_id, attempt).
    let mut trans_by_key: BTreeMap<(String, i64), Vec<(String, f64)>> = BTreeMap::new();
    for tr in &ledger.run_transitions {
        if let Some(ts) = tr.stamp.as_deref().and_then(parse_stamp) {
            trans_by_key
                .entry((tr.run_id.clone(), tr.attempt))
                .or_default()
                .push((tr.stage.clone(), ts));
        }
    }
    for list in trans_by_key.values_mut() {
        list.sort_by(|a, b| a.1.total_cmp(&b.1));
    }

    let mut deploys_by_key: BTreeMap<(String, i64), Vec<Value>> = BTreeMap::new();
    for dep in &ledger.delivery_deployments {
        if dep.environment == "staging" {
            deploys_by_key
                .entry((dep.run_id.clone(), dep.attempt))
                .or_default()
                .push(json!({
                    "environment": "staging",
                    "revision": dep.revision,
                    "target": dep.target,
                    "observed": dep.observed_at,
                }));
        }
    }

    let mut phase_totals: BTreeMap<&'static str, f64> = BTreeMap::new();
    let mut attempts: Vec<Value> = Vec::new();
    let mut min_start: Option<f64> = None;
    let mut max_latest: Option<f64> = None;
    let mut all_terminal = !ledger.runs.is_empty();
    let mut max_end: Option<f64> = None;

    for run in &ledger.runs {
        let attempt = run.effective_attempt();
        let created = parse_stamp(&run.created);
        let updated = parse_stamp(&run.updated);
        let is_done = matches!(
            run.stage.as_str(),
            "done" | "merged" | "closed" | "cancelled" | "failed" | "interrupted"
        );
        if !is_done {
            all_terminal = false;
        }
        let transitions = trans_by_key
            .get(&(run.id.clone(), attempt))
            .cloned()
            .unwrap_or_default();

        let mut intervals = Vec::new();
        for i in 0..transitions.len() {
            let (ref st, t0) = transitions[i];
            let t1 = if i + 1 < transitions.len() {
                transitions[i + 1].1
            } else if is_done {
                updated.unwrap_or(t0)
            } else {
                now_unix
            };
            if t1 >= t0 {
                let ph = phase_of(st);
                *phase_totals.entry(ph).or_default() += t1 - t0;
                intervals.push(json!({
                    "phase": ph,
                    "stage": st,
                    "start": t0,
                    "end": t1,
                }));
            }
        }

        let start = transitions.first().map(|(_, t)| *t).or(created);
        let end = if is_done {
            updated.or_else(|| transitions.last().map(|(_, t)| *t))
        } else {
            None
        };
        let latest = updated.or(end).or(start);

        if let Some(s) = start {
            min_start = Some(min_start.map_or(s, |m| m.min(s)));
        }
        if let Some(l) = latest {
            max_latest = Some(max_latest.map_or(l, |m| m.max(l)));
        }
        if let Some(e) = end {
            max_end = Some(max_end.map_or(e, |m| m.max(e)));
        }

        attempts.push(json!({
            "ref": run.identifier,
            "run": run.id,
            "attempt": attempt,
            "state": run.stage,
            "start": start,
            "end": end,
            "latest": latest,
            "intervals": intervals,
            "deployments": deploys_by_key.remove(&(run.id.clone(), attempt)).unwrap_or_default(),
        }));
    }

    let mut pulls: Vec<Value> = Vec::new();
    let mut seen_pulls: BTreeSet<String> = BTreeSet::new();
    for pr in &ledger.imports {
        let key = canonical_pr_url(&pr.url).unwrap_or_else(|| pr.url.clone());
        if !seen_pulls.insert(key.clone()) {
            continue;
        }
        let opened = parse_stamp(&pr.opened_at);
        let merged = pr.merged_at.as_deref().and_then(parse_stamp);
        let closed = pr.closed_at.as_deref().and_then(parse_stamp);
        let observed = parse_stamp(&pr.observed_at);
        let pr_state = if merged.is_some() {
            "merged"
        } else if closed.is_some() {
            "closed"
        } else {
            "open"
        };
        let end = merged.or(closed);
        pulls.push(json!({
            "url": key,
            "state": pr_state,
            "start": opened,
            "end": end,
            "through": end.or(observed),
            "issues": [pr.issue_ref],
        }));
    }

    let rollouts: Vec<Value> = ledger
        .rollouts
        .iter()
        .map(|r| {
            json!({
                "environment": r.environment,
                "app": r.app,
                "revision": r.revision,
                "repository": r.repository,
                "source": r.source,
                "observed": r.observed,
                "started": r.started,
                "completed": r.completed,
                "seconds": r.seconds,
                "links": r.links,
                "attempts": r.attempts,
            })
        })
        .collect();

    let phases: Vec<Value> = phase_totals
        .into_iter()
        .map(|(name, seconds)| json!({ "name": name, "seconds": seconds }))
        .collect();
    let work_seconds: f64 = phases
        .iter()
        .filter_map(|p| p.get("seconds").and_then(Value::as_f64))
        .sum();

    let derived_state = req.status.unwrap_or_else(|| {
        if ledger.runs.is_empty() {
            "unknown".to_owned()
        } else if all_terminal {
            "done".to_owned()
        } else {
            "active".to_owned()
        }
    });
    let final_end = if all_terminal { max_end } else { None };
    let through = final_end.or(max_latest).or(Some(now_unix));
    let elapsed = min_start.and_then(|s| through.map(|t| (t - s).max(0.0)));

    let doc = json!({
        "state": derived_state,
        "start": min_start,
        "end": final_end,
        "latest": max_latest,
        "through": through,
        "elapsed": elapsed,
        "workStart": min_start,
        "workSeconds": (!attempts.is_empty()).then_some(work_seconds),
        "phases": phases,
        "attempts": attempts,
        "pulls": pulls,
        "rollouts": rollouts,
        "holds": [],
        "items": refs_vec,
        "warnings": warnings,
    });

    (
        StatusCode::OK,
        [
            (header::CACHE_CONTROL, "no-store"),
            (header::X_CONTENT_TYPE_OPTIONS, "nosniff"),
        ],
        Json(doc),
    )
        .into_response()
}
