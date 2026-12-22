//! Pure station-status derivation.

use std::collections::{BTreeMap, HashMap, HashSet};

use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use uuid::Uuid;

use crate::actor::{permits, CONTROLLER_ACTOR};
use crate::format_epoch_seconds;
use crate::kinds::{is_core_type, is_stageful_type, station_type, type_of_stage, RouteEntry};
use crate::model::{
    DeliveryEventRow, EvidenceRow, ObservedDeployment, OrderIssue, OrderRecord, OrderState, RunRow,
    VerifierVerdict,
};

pub const FINISHED_STAGES: &[&str] = &["merged", "done"];
pub const HISTORY_STAGES: &[&str] = &["cancelled", "closed"];
pub const STALLED_STAGES: &[&str] = &["needs_you", "failed", "interrupted"];
pub const AFTER_REVIEW_STAGES: &[&str] = &[
    "ready",
    "publish_queued",
    "publishing",
    "publication_retry",
    "publication_attention",
    "pr_open",
    "merged",
    "closed",
];
pub const PASSED_REASON: &str = "passed without evidence";

/// UUIDv5 namespace matching `stations.py::NAMESPACE` for deterministic soft-rule IDs.
pub const SOFT_RULE_NAMESPACE: Uuid = Uuid::from_u128(0xb3fedbaa_3d8f_492f_8de2_4e5cc6ecb8da);

pub fn is_finished_stage(stage: &str) -> bool {
    FINISHED_STAGES.contains(&stage)
}

pub fn is_stopped_stage(stage: &str) -> bool {
    STALLED_STAGES.contains(&stage) || HISTORY_STAGES.contains(&stage)
}

/// Pre-loaded evidence for one run attempt (`stations.py::Facts`).
#[derive(Debug, Clone)]
pub struct RunFacts {
    pub run: RunRow,
    pub events: Vec<DeliveryEventRow>,
    pub reached: HashSet<String>,
    pub passes: HashSet<String>,
    pub published: bool,
    pub verdict: Option<VerifierVerdict>,
    pub deployed: Option<String>,
}

/// Raw rows used to build [`RunFacts`].
pub struct RunFactsInput<'a> {
    pub run: RunRow,
    pub events: Vec<DeliveryEventRow>,
    pub transition_stages: Vec<String>,
    pub passes: HashSet<String>,
    pub published: bool,
    pub verdict: Option<VerifierVerdict>,
    pub deployments: &'a [ObservedDeployment],
    pub live_environments: &'a [String],
}

impl RunFacts {
    /// Builds `RunFacts` from raw database rows for `(run.id, run.attempt)`.
    pub fn from_rows(input: RunFactsInput<'_>) -> Self {
        let RunFactsInput {
            run,
            events,
            transition_stages,
            passes,
            published,
            verdict,
            deployments,
            live_environments,
        } = input;
        let mut reached = HashSet::new();
        for ev in &events {
            reached.insert(ev.stage.clone());
        }
        reached.insert(run.stage.clone());
        for st in transition_stages {
            reached.insert(st);
        }

        let mut min_time: Option<f64> = None;
        for dep in deployments {
            if let Some(at) = dep.observed_at {
                let env_ok = live_environments.is_empty()
                    || live_environments.iter().any(|e| e == &dep.environment);
                if env_ok && at.is_finite() {
                    min_time = Some(match min_time {
                        Some(cur) if cur <= at => cur,
                        _ => at,
                    });
                }
            }
        }
        let deployed = min_time.and_then(format_epoch_seconds);

        Self {
            run,
            events,
            reached,
            passes,
            published,
            verdict,
            deployed,
        }
    }

    /// Whether the pipeline left the evidence a station of `station_type_id` finishes with.
    pub fn done(&self, station_type_id: &str) -> bool {
        match station_type_id {
            "software.queue" => self.reached.contains("preparing"),
            "software.build" => {
                self.run.head.as_deref().is_some_and(|h| !h.is_empty())
                    && self.reached.contains("verification_queued")
            }
            "software.verify" => self.passes.contains("full"),
            "software.review" => {
                self.passes.contains("review")
                    && AFTER_REVIEW_STAGES
                        .iter()
                        .any(|s| self.reached.contains(*s))
            }
            "software.decision" => self.reached.contains("publish_queued"),
            "software.publish" => self.published || self.reached.contains("pr_open"),
            "software.merge" => {
                self.reached.contains("merged") || is_finished_stage(&self.run.stage)
            }
            "software.deploy" => self.deployed.is_some(),
            _ => false,
        }
    }

    /// Returns `(station_type_id, at_work, placed)` matching `stations.py::Facts.placement`.
    pub fn placement(&self) -> (&'static str, bool, bool) {
        let stage = self.run.stage.as_str();
        if let Some(kind) = type_of_stage(stage) {
            let at_work = station_type(kind).is_some_and(|info| info.is_at_stage(stage));
            return (kind, at_work, true);
        }
        if let Some(ref verdict) = self.verdict {
            if !verdict.passed {
                return ("software.verify", true, true);
            }
        }
        for event in self.events.iter().rev() {
            if let Some(kind) = type_of_stage(&event.stage) {
                let at_work = station_type(kind).is_some_and(|info| info.is_at_stage(&event.stage));
                return (kind, at_work, true);
            }
        }
        ("software.queue", false, false)
    }
}

/// All inputs required to derive an order's station statuses purely in memory.
#[derive(Debug, Clone)]
pub struct OrderDerivationInput {
    pub order: OrderRecord,
    pub route: Vec<RouteEntry>,
    pub evidence: Vec<EvidenceRow>,
    /// Implementation runs for this order, oldest first.
    pub runs: Vec<RunRow>,
    /// Facts for the newest run (if `runs` is non-empty).
    pub latest_facts: Option<RunFacts>,
    /// All `delivery_events` across all `runs` of this order.
    pub all_run_events: Vec<DeliveryEventRow>,
}

/// Station lifecycle status on an order route.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StationStatus {
    Pending,
    Active,
    Stopped,
    Done,
    Skipped,
}

impl StationStatus {
    pub fn is_settled(&self) -> bool {
        matches!(self, Self::Done | Self::Skipped)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MissingInputs {
    pub needs: Vec<String>,
    pub expects: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StationVisit {
    pub key: String,
    pub run: String,
    pub attempt: i64,
    pub entered: String,
    pub exited: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StationEvidenceItem {
    pub entry: String,
    pub actor: String,
    pub reason: String,
    pub at: String,
    pub payload: Value,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DerivedStation {
    pub key: String,
    pub name: String,
    #[serde(rename = "type")]
    pub kind: String,
    pub decider: String,
    pub origin: String,
    pub status: StationStatus,
    pub waiting: bool,
    pub reason: Option<String>,
    pub derived: bool,
    pub amendment: Option<String>,
    pub reached: bool,
    pub missing: MissingInputs,
    pub visits: Vec<StationVisit>,
    pub entered: Option<String>,
    pub exited: Option<String>,
    pub evidence: Vec<StationEvidenceItem>,
    #[serde(rename = "failedCheck", skip_serializing_if = "Option::is_none")]
    pub failed_check: Option<Option<String>>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OrderHeader {
    pub id: String,
    pub kind: String,
    #[serde(rename = "kindVersion")]
    pub kind_version: i64,
    pub state: OrderState,
    pub title: String,
    #[serde(rename = "routeRev")]
    pub route_rev: i64,
    pub issues: Vec<OrderIssue>,
    pub target: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OrderRunRef {
    pub id: String,
    pub attempt: i64,
    pub stage: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OrderStatus {
    pub order: OrderHeader,
    pub run: Option<OrderRunRef>,
    pub stations: Vec<DerivedStation>,
    pub current: Option<String>,
    pub complete: bool,
}

/// Amendment skips of one route entry that count now (`stations.py::skips`).
pub fn active_skips<'a>(
    entry: &RouteEntry,
    rows: &'a [EvidenceRow],
    stopped_run: Option<&RunRow>,
) -> Vec<&'a EvidenceRow> {
    let found: Vec<&EvidenceRow> = rows
        .iter()
        .filter(|row| row.entry == "skipped" && row.actor != CONTROLLER_ACTOR)
        .collect();
    if !is_stageful_type(&entry.station.kind) {
        return found;
    }
    let Some(run) = stopped_run else {
        return Vec::new();
    };
    found
        .into_iter()
        .filter(|row| {
            row.payload.get("run").and_then(Value::as_str) == Some(run.id.as_str())
                && row.payload.get("attempt").and_then(Value::as_i64) == Some(run.attempt)
        })
        .collect()
}

/// Outputs produced by earlier implementation runs of an order (`stations.py::held`).
pub fn held_outputs(earlier_facts: &[RunFacts], routes: &[RouteEntry]) -> HashSet<String> {
    held_outputs_iter(earlier_facts, routes)
}

pub(crate) fn held_outputs_iter<'a>(
    earlier_facts: &[RunFacts],
    routes: impl IntoIterator<Item = &'a RouteEntry>,
) -> HashSet<String> {
    let mut produced = HashSet::new();
    for entry in routes {
        if is_core_type(&entry.station.kind) {
            continue;
        }
        if earlier_facts
            .iter()
            .any(|facts| facts.done(&entry.station.kind))
        {
            for out in &entry.station.produces {
                if !produced.contains(out.as_str()) {
                    produced.insert(out.clone());
                }
            }
        }
    }
    produced
}

fn compute_visits<'a>(
    runs: &[RunRow],
    all_events: &[DeliveryEventRow],
    key_of: &HashMap<&str, &'a str>,
) -> HashMap<&'a str, Vec<StationVisit>> {
    let mut visits: HashMap<&'a str, Vec<StationVisit>> = HashMap::new();
    if runs.is_empty() {
        return visits;
    }
    let run_order: HashMap<&str, usize> = runs
        .iter()
        .enumerate()
        .map(|(idx, r)| (r.id.as_str(), idx))
        .collect();
    let mut rows: Vec<&DeliveryEventRow> = all_events
        .iter()
        .filter(|e| run_order.contains_key(e.run_id.as_str()))
        .collect();
    rows.sort_by_key(|e| (run_order[e.run_id.as_str()], e.attempt, e.id));

    let mut current: Option<(&'a str, usize)> = None;
    let mut group: Option<(&str, i64)> = None;
    for row in rows {
        let row_group = (row.run_id.as_str(), row.attempt);
        if group != Some(row_group) {
            group = Some(row_group);
            current = None;
        }
        let key = type_of_stage(&row.stage).and_then(|t| key_of.get(t).copied());
        if let Some((cur_key, idx)) = current {
            if key != Some(cur_key) {
                if let Some(list) = visits.get_mut(cur_key) {
                    list[idx].exited = Some(row.stamp.clone());
                }
                current = None;
            }
        }
        if let Some(k) = key {
            if current.is_none() {
                let list = visits.entry(k).or_default();
                let idx = list.len();
                list.push(StationVisit {
                    key: k.to_owned(),
                    run: row.run_id.clone(),
                    attempt: row.attempt,
                    entered: row.stamp.clone(),
                    exited: None,
                });
                current = Some((k, idx));
            }
        }
        if let Some((cur_key, idx)) = current {
            if is_finished_stage(&row.stage) {
                if let Some(list) = visits.get_mut(cur_key) {
                    list[idx].exited = Some(row.stamp.clone());
                }
            }
        }
    }
    visits
}

/// Exact port of `stations.py::derive`.
pub fn derive_order_status(input: &OrderDerivationInput) -> OrderStatus {
    let order = &input.order;
    let route = &input.route;
    let mut evidence_by_key: HashMap<&str, Vec<&EvidenceRow>> = HashMap::new();
    for row in &input.evidence {
        evidence_by_key
            .entry(row.station_key.as_str())
            .or_default()
            .push(row);
    }

    let run = input.runs.last();
    let facts = input.latest_facts.as_ref();
    let stopped_run = run.is_some_and(|r| is_stopped_stage(&r.stage));

    let mut key_of: HashMap<&str, &str> = HashMap::new();
    for entry in route {
        key_of
            .entry(entry.station.kind.as_str())
            .or_insert(entry.key.as_str());
    }

    let explicit: Vec<Vec<&EvidenceRow>> = route
        .iter()
        .map(|entry| {
            let raw = evidence_by_key
                .get(entry.key.as_str())
                .map(Vec::as_slice)
                .unwrap_or(&[]);
            let found: Vec<&EvidenceRow> = raw
                .iter()
                .copied()
                .filter(|row| row.entry == "skipped" && row.actor != CONTROLLER_ACTOR)
                .collect();
            if !is_stageful_type(&entry.station.kind) {
                found
            } else if let Some(sr) = run.filter(|_| stopped_run) {
                found
                    .into_iter()
                    .filter(|row| {
                        row.payload.get("run").and_then(Value::as_str) == Some(sr.id.as_str())
                            && row.payload.get("attempt").and_then(Value::as_i64)
                                == Some(sr.attempt)
                    })
                    .collect()
            } else {
                Vec::new()
            }
        })
        .collect();

    let mut place: Option<usize> = None;
    let mut at_work = false;
    let mut placed = false;
    if let Some(f) = facts {
        let (kind, aw, pl) = f.placement();
        at_work = aw;
        placed = pl;
        place = route.iter().position(|entry| entry.station.kind == kind);
        if let Some(idx) = place {
            if !explicit[idx].is_empty() {
                place = None;
                at_work = false;
            }
        }
    }

    let mut done = Vec::with_capacity(route.len());
    let mut produced: Vec<Vec<&EvidenceRow>> = Vec::with_capacity(route.len());
    for entry in route {
        let station = &entry.station;
        let rows: Vec<&EvidenceRow> = evidence_by_key
            .get(entry.key.as_str())
            .map(|list| {
                list.iter()
                    .copied()
                    .filter(|row| row.entry == "produced" && permits(&station.decider, &row.actor))
                    .collect()
            })
            .unwrap_or_default();
        let is_done = if is_core_type(&station.kind) {
            !rows.is_empty()
        } else {
            facts.is_some_and(|f| f.done(&station.kind))
        };
        done.push(is_done);
        produced.push(rows);
    }

    let unfinished = run.is_some_and(|r| !is_finished_stage(&r.stage));
    let ahead: Vec<bool> = (0..route.len())
        .map(|i| unfinished && place.is_some_and(|p| i > p))
        .collect();

    let mut frontier: Option<usize> = None;
    for i in 0..route.len() {
        if done[i] && !ahead[i] {
            frontier = Some(frontier.map_or(i, |cur| cur.max(i)));
        }
    }
    if let Some(p) = place {
        if at_work {
            frontier = Some(frontier.map_or(p, |cur| cur.max(p)));
        }
    }

    let mut stations = Vec::with_capacity(route.len());
    for (i, entry) in route.iter().enumerate() {
        let station = &entry.station;
        let mut status = StationStatus::Pending;
        let mut waiting = false;
        let mut reason = None;
        let mut derived = false;
        let mut amendment = None;

        if !explicit[i].is_empty() && !done[i] {
            let last = explicit[i].last().unwrap();
            status = StationStatus::Skipped;
            reason = Some(last.reason.clone());
            amendment = last
                .payload
                .get("amendment")
                .and_then(Value::as_str)
                .map(ToOwned::to_owned);
        } else if ahead[i] {
            // stays Pending
        } else if Some(i) == place && run.is_some_and(|r| !is_finished_stage(&r.stage)) {
            let r = run.unwrap();
            let stopped = is_stopped_stage(&r.stage);
            status = if stopped {
                StationStatus::Stopped
            } else {
                StationStatus::Active
            };
            waiting = !stopped && !at_work;
            if stopped {
                let mut msg = r.stage.replace('_', " ");
                if !placed {
                    msg.push_str("; where the run stopped is not recorded");
                }
                reason = Some(msg);
            }
        } else if done[i] {
            status = StationStatus::Done;
        } else if frontier.is_some_and(|f| i < f) {
            status = StationStatus::Skipped;
            reason = Some(PASSED_REASON.to_owned());
            derived = true;
        }

        stations.push(DerivedStation {
            key: entry.key.clone(),
            name: station.name.clone(),
            kind: station.kind.clone(),
            decider: station.decider.clone(),
            origin: entry.origin.clone(),
            status,
            waiting,
            reason,
            derived,
            amendment,
            reached: false,
            missing: MissingInputs {
                needs: Vec::new(),
                expects: Vec::new(),
            },
            visits: Vec::new(),
            entered: None,
            exited: None,
            evidence: Vec::new(),
            failed_check: None,
        });
    }

    // Activate stageless stations whose predecessors are all done or skipped.
    for i in 0..stations.len() {
        let should_activate = stations[i].status == StationStatus::Pending
            && !ahead[i]
            && !is_stageful_type(&stations[i].kind)
            && stations[..i]
                .iter()
                .all(|earlier| earlier.status.is_settled());
        if should_activate {
            stations[i].status = StationStatus::Active;
        }
    }

    let mut visits = compute_visits(&input.runs, &input.all_run_events, &key_of);
    let mut available: HashSet<&str> = order.inputs.iter().map(String::as_str).collect();
    let mut previous_exit = order.created.clone();

    for (i, entry) in route.iter().enumerate() {
        let station = &entry.station;
        let item = &mut stations[i];
        item.reached = matches!(item.status, StationStatus::Done | StationStatus::Stopped)
            || (item.status == StationStatus::Active && !item.waiting);
        item.missing = if item.reached {
            MissingInputs {
                needs: station
                    .needs
                    .iter()
                    .filter(|n| !available.contains(n.as_str()))
                    .cloned()
                    .collect(),
                expects: station
                    .expects
                    .iter()
                    .filter(|e| !available.contains(e.as_str()))
                    .cloned()
                    .collect(),
            }
        } else {
            MissingInputs {
                needs: Vec::new(),
                expects: Vec::new(),
            }
        };
        let mine = visits.remove(entry.key.as_str()).unwrap_or_default();
        if let Some(latest) = mine.last() {
            item.entered = Some(latest.entered.clone());
            item.exited = latest.exited.clone();
        } else {
            item.entered = if item.status != StationStatus::Pending {
                Some(previous_exit.clone())
            } else {
                None
            };
            item.exited = if let Some(first_prod) = produced[i].first() {
                Some(first_prod.at.clone())
            } else if station.kind == "software.deploy" {
                facts.and_then(|f| f.deployed.clone())
            } else {
                None
            };
        }
        item.visits = mine;

        if item.status == StationStatus::Done {
            for out in &station.produces {
                available.insert(out.as_str());
            }
        }
        if item.status.is_settled() {
            if let Some(ref ex) = item.exited {
                previous_exit = ex.clone();
            }
        }

        item.evidence = evidence_by_key
            .get(entry.key.as_str())
            .map(|rows| {
                rows.iter()
                    .map(|row| StationEvidenceItem {
                        entry: row.entry.clone(),
                        actor: row.actor.clone(),
                        reason: row.reason.clone(),
                        at: row.at.clone(),
                        payload: row.payload.clone(),
                    })
                    .collect()
            })
            .unwrap_or_default();

        if station.kind == "software.verify" {
            if let Some(verdict) = facts.and_then(|f| f.verdict.as_ref()) {
                if !verdict.passed {
                    item.failed_check = Some(verdict.failed_stage.clone());
                }
            }
        }
    }

    let complete = !stations.is_empty() && stations.iter().all(|s| s.status.is_settled());
    let current = stations
        .iter()
        .find(|s| matches!(s.status, StationStatus::Active | StationStatus::Stopped))
        .map(|s| s.key.clone());

    OrderStatus {
        order: OrderHeader {
            id: order.id.clone(),
            kind: order.kind.clone(),
            kind_version: order.kind_version,
            state: order.state,
            title: order.title.clone(),
            route_rev: order.route_rev,
            issues: order.issues.clone(),
            target: order.target_id.clone(),
        },
        run: run.map(|r| OrderRunRef {
            id: r.id.clone(),
            attempt: r.attempt,
            stage: r.stage.clone(),
        }),
        stations,
        current,
        complete,
    }
}

/// One deterministic soft-rule row produced by `stations.py::soft_rows`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SoftRow {
    pub id: String,
    pub station_key: String,
    pub entry: String,
    pub payload: Value,
    pub reason: String,
}

fn soft_row_id(order_id: &str, key: &str, entry: &str, scope: &str) -> String {
    let name = format!("{order_id}/{key}/{entry}/{scope}");
    Uuid::new_v5(&SOFT_RULE_NAMESPACE, name.as_bytes()).to_string()
}

fn passed_to(status: &OrderStatus, skipped_key: &str) -> Option<String> {
    let pos = status.stations.iter().position(|s| s.key == skipped_key)?;
    status.stations[pos + 1..]
        .iter()
        .rev()
        .find(|s| s.reached || s.status == StationStatus::Done)
        .map(|s| s.key.clone())
}

/// Exact port of `stations.py::soft_rows`.
pub fn soft_rows(order_id: &str, status: &OrderStatus) -> Vec<SoftRow> {
    let mut rows = Vec::new();
    for item in &status.stations {
        if item.derived {
            let executor = !is_core_type(&item.kind) && status.run.is_some();
            let scope = if executor {
                let r = status.run.as_ref().unwrap();
                format!("{}:{}", r.id, r.attempt)
            } else {
                String::new()
            };
            let mut map = BTreeMap::new();
            if let Some(ref r) = status.run {
                map.insert("run", json!(r.id));
                map.insert("attempt", json!(r.attempt));
            }
            map.insert("passedTo", json!(passed_to(status, &item.key)));
            rows.push(SoftRow {
                id: soft_row_id(order_id, &item.key, "skipped", &scope),
                station_key: item.key.clone(),
                entry: "skipped".to_owned(),
                payload: serde_json::to_value(map).unwrap(),
                reason: PASSED_REASON.to_owned(),
            });
        }
        if !item.missing.needs.is_empty() || !item.missing.expects.is_empty() {
            let mut names = item.missing.needs.clone();
            for name in &item.missing.expects {
                if !names.contains(name) {
                    names.push(name.clone());
                }
            }
            let mut map = serde_json::Map::new();
            map.insert("needs".to_owned(), json!(item.missing.needs));
            map.insert("expects".to_owned(), json!(item.missing.expects));
            if let Some(ref r) = status.run {
                map.insert("run".to_owned(), json!(r.id));
                map.insert("attempt".to_owned(), json!(r.attempt));
            }
            rows.push(SoftRow {
                id: soft_row_id(order_id, &item.key, "missing-expected", ""),
                station_key: item.key.clone(),
                entry: "missing-expected".to_owned(),
                payload: Value::Object(map),
                reason: format!("Reached without {}", names.join(", ")),
            });
        }
    }
    rows
}
