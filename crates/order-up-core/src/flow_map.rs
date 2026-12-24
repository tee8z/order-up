//! Pure flow-map value-stream projection.

use std::collections::{BTreeMap, HashMap, HashSet};

use serde::de::{MapAccess, Visitor};
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::Value;
use time::{Duration, OffsetDateTime};

use crate::actor::CONTROLLER_ACTOR;
use crate::config::{ProjectRegistry, TargetProfile};
use crate::format_epoch_seconds;
use crate::format_utc_seconds;
use crate::kinds::{owns_stages_lenient, station_type, KindDefinition};
use crate::model::{AmendmentRow, OrderState, RunRow, VerifierVerdict};
use crate::offers::DescribedOffer;
use crate::stations::{OrderStatus, StationStatus};
use crate::workstreams::{
    self, current_runs_iter, is_implementation, truncate_chars, TransitionStep,
};

pub const REFIT: &[(&str, &str, &str)] = &[
    ("queued", "Queued", "software.queue"),
    ("coding", "Coding", "software.build"),
    ("verification", "Verification", "software.verify"),
    ("review", "Review", "software.review"),
    ("decision", "Your call", "software.decision"),
    ("pr", "Pull request", "software.publish"),
    ("merged", "Merged", "software.merge"),
];

pub const DECISION_STAGES: &[&str] = &["ready", "publication_attention"];
pub const FINISHED_STAGES: &[&str] = &["merged", "done"];
pub const ROUTE_CHANGE_ACTIONS: &[&str] =
    &["add", "skip", "reorder", "change_kind", "accept_version"];
pub const BRANCH_TRIGGERS: &[&str] = &["on-demand", "post-merge-batch", "scheduled", "pre-release"];
pub const NO_ORDER_LABEL: &str = "No work order";
pub const DEFAULT_ROUTE: &str = "refit";

fn refit_type_of(station_key: &str) -> Option<&'static str> {
    REFIT
        .iter()
        .find(|(k, _, _)| *k == station_key)
        .map(|(_, _, t)| *t)
}

fn refit_station_of_stage(stage: &str) -> Option<&'static str> {
    for (key, _, kind) in REFIT {
        if let Some(info) = station_type(kind) {
            if info.owns_stage(stage) {
                return Some(*key);
            }
        }
    }
    None
}

fn is_waiting_stage(stage: &str) -> bool {
    for (_, _, kind) in REFIT {
        if let Some(info) = station_type(kind) {
            if info.waiting.contains(&stage) {
                return true;
            }
        }
    }
    false
}

fn type_trigger(station_type_id: &str) -> Option<&'static str> {
    match station_type_id {
        "software.build" => Some("quick"),
        "software.verify" => Some("verification"),
        "software.deploy" => Some("post-staging-deploy"),
        _ => None,
    }
}

/// Exact port of `flow_map.py::state_of`.
pub fn state_of(run: &RunRow) -> &'static str {
    let stage = run.stage.as_str();
    if workstreams::HISTORY.contains(&stage) {
        return if stage == "cancelled" {
            "cancelled"
        } else {
            "closed"
        };
    }
    if run.cancel != 0
        && !workstreams::STALLED.contains(&stage)
        && !FINISHED_STAGES.contains(&stage)
    {
        return "stopping";
    }
    if workstreams::STALLED.contains(&stage) {
        return "stopped";
    }
    if DECISION_STAGES.contains(&stage) {
        return "decision";
    }
    if is_waiting_stage(stage) {
        return "waiting";
    }
    if FINISHED_STAGES.contains(&stage) {
        return "done";
    }
    "moving"
}

/// One stage declaration parsed from `settings['stage_catalog:<target>']` preserving JSON key order.
#[derive(Debug, Clone)]
pub struct CatalogStage {
    pub id: String,
    pub name: Option<String>,
    pub has_argv: bool,
    pub triggers: Vec<String>,
}

/// Parsed stage manifest plan from `settings['stage_catalog:<target>']`.
#[derive(Debug, Clone, Default)]
pub struct StagePlan {
    pub stages: Vec<CatalogStage>,
    pub has_app: bool,
}

#[derive(Debug, Clone)]
pub struct TargetCatalog {
    pub plan: Option<StagePlan>,
    pub error: Option<String>,
    pub read: Option<String>,
}

/// Preserves exact declaration order of keys in `plan.stages` without needing extra crates.
struct OrderedStages(Vec<CatalogStage>);

impl<'de> Deserialize<'de> for OrderedStages {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct StagesVisitor;
        impl<'de> Visitor<'de> for StagesVisitor {
            type Value = OrderedStages;
            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("a map of stage definitions")
            }
            fn visit_map<M: MapAccess<'de>>(self, mut access: M) -> Result<Self::Value, M::Error> {
                let mut stages = Vec::new();
                while let Some((id, val)) = access.next_entry::<String, Value>()? {
                    let obj = val.as_object();
                    let name = obj.and_then(|m| m.get("name")).and_then(|v| match v {
                        Value::Null => None,
                        Value::String(s) if !s.is_empty() => Some(s.clone()),
                        Value::String(_) => None,
                        other => Some(other.to_string()),
                    });
                    let has_argv = obj.is_some_and(|m| m.contains_key("argv"));
                    let triggers = obj
                        .and_then(|m| m.get("trigger"))
                        .and_then(Value::as_array)
                        .map(|arr| {
                            arr.iter()
                                .filter_map(Value::as_str)
                                .map(ToOwned::to_owned)
                                .collect()
                        })
                        .unwrap_or_default();
                    stages.push(CatalogStage {
                        id,
                        name,
                        has_argv,
                        triggers,
                    });
                }
                Ok(OrderedStages(stages))
            }
        }
        deserializer.deserialize_map(StagesVisitor)
    }
}

#[derive(Deserialize)]
struct RawStagePlan {
    #[serde(default)]
    stages: Option<OrderedStages>,
    #[serde(default)]
    app: Option<Value>,
}

#[derive(Deserialize)]
struct RawCatalogSetting {
    #[serde(default)]
    plan: Option<RawStagePlan>,
    #[serde(default)]
    fetched: Option<f64>,
    #[serde(default)]
    error: Option<String>,
}

impl TargetCatalog {
    pub fn from_raw_json(raw: Option<&str>) -> Self {
        let parsed: Option<RawCatalogSetting> = raw.and_then(|s| serde_json::from_str(s).ok());
        if let Some(cat) = parsed {
            if let Some(plan) = cat.plan {
                let has_app = match plan.app {
                    None | Some(Value::Null) | Some(Value::Bool(false)) => false,
                    Some(Value::String(ref s)) if s.is_empty() => false,
                    Some(Value::Array(ref a)) if a.is_empty() => false,
                    Some(Value::Object(ref m)) if m.is_empty() => false,
                    _ => true,
                };
                return Self {
                    plan: Some(StagePlan {
                        stages: plan.stages.map(|o| o.0).unwrap_or_default(),
                        has_app,
                    }),
                    error: None,
                    read: cat.fetched.and_then(format_epoch_seconds),
                };
            }
            if let Some(err) = cat.error.filter(|e| !e.is_empty()) {
                return Self {
                    plan: None,
                    error: Some(err),
                    read: None,
                };
            }
        }
        Self {
            plan: None,
            error: Some(
                "order up has not read this repository’s stage manifest (.order-up.toml, .orderup.toml, or .kitchen.toml) yet."
                    .to_owned(),
            ),
            read: None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CheckDescriptor {
    pub id: String,
    pub name: String,
    pub runnable: bool,
    pub triggers: Vec<String>,
}

pub fn checks(plan: Option<&StagePlan>, trigger: &str) -> Vec<CheckDescriptor> {
    let Some(plan) = plan else {
        return Vec::new();
    };
    plan.stages
        .iter()
        .filter(|st| st.triggers.iter().any(|t| t == trigger))
        .map(|st| CheckDescriptor {
            id: st.id.clone(),
            name: st.name.clone().unwrap_or_else(|| st.id.clone()),
            runnable: st.has_argv,
            triggers: st.triggers.clone(),
        })
        .collect()
}

pub fn type_checks(station_type_id: &str, plan: Option<&StagePlan>) -> Vec<CheckDescriptor> {
    let mut found = match type_trigger(station_type_id) {
        Some(trigger) => checks(plan, trigger),
        None => Vec::new(),
    };
    if station_type_id == "software.verify" && plan.is_some_and(|p| p.has_app) {
        found.push(CheckDescriptor {
            id: "order-up-ui-acceptance".to_owned(),
            name: "Browser acceptance".to_owned(),
            runnable: true,
            triggers: vec!["verification".to_owned()],
        });
    }
    found
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SkippedMark {
    pub key: String,
    pub name: String,
    pub reason: String,
    pub actor: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OfferMark {
    pub kind: String,
    #[serde(rename = "fromVersion")]
    pub from_version: i64,
    #[serde(rename = "toVersion")]
    pub to_version: i64,
    pub summary: Option<String>,
    pub blocked: Option<String>,
    #[serde(rename = "noChange")]
    pub no_change: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OrderMarks {
    pub kind: Option<String>,
    pub version: Option<i64>,
    pub status: Option<OrderStatus>,
    pub amended: usize,
    pub skipped: Vec<SkippedMark>,
    pub offer: Option<OfferMark>,
    pub unknown: Option<String>,
}

impl OrderMarks {
    pub fn from_derived(
        status: OrderStatus,
        amendments: &[AmendmentRow],
        offer: Option<&DescribedOffer>,
    ) -> Self {
        let mut skipped = Vec::new();
        for item in &status.stations {
            if item.status != StationStatus::Skipped {
                continue;
            }
            let actor = if item.derived {
                Some(CONTROLLER_ACTOR.to_owned())
            } else {
                item.evidence
                    .iter()
                    .rev()
                    .find(|row| row.entry == "skipped")
                    .map(|row| row.actor.clone())
            };
            skipped.push(SkippedMark {
                key: item.key.clone(),
                name: item.name.clone(),
                reason: item.reason.clone().unwrap_or_default(),
                actor,
            });
        }
        let shown_offer = offer.map(|o| OfferMark {
            kind: o.kind.clone(),
            from_version: o.from_version,
            to_version: o.to_version,
            summary: o.summary.clone(),
            blocked: o.blocked.clone(),
            no_change: o.changes.as_ref().is_some_and(|c| c.is_no_change()),
        });
        let amended = amendments
            .iter()
            .filter(|row| {
                row.to_rev.is_some() && ROUTE_CHANGE_ACTIONS.contains(&row.action.as_str())
            })
            .count();
        Self {
            kind: Some(status.order.kind.clone()),
            version: Some(status.order.kind_version),
            status: Some(status),
            amended,
            skipped,
            offer: shown_offer,
            unknown: None,
        }
    }

    pub fn unknown_fault(kind: Option<String>, version: Option<i64>, error: String) -> Self {
        Self {
            kind,
            version,
            status: None,
            amended: 0,
            skipped: Vec::new(),
            offer: None,
            unknown: Some(truncate_chars(&error, 200)),
        }
    }
}

pub fn waits_on_owner(marks: Option<&OrderMarks>) -> bool {
    let Some(status) = marks.and_then(|m| m.status.as_ref()) else {
        return false;
    };
    if status.order.state != OrderState::Open {
        return false;
    }
    let Some(ref current) = status.current else {
        return false;
    };
    let Some(at) = status.stations.iter().find(|s| &s.key == current) else {
        return false;
    };
    at.status == StationStatus::Active && at.decider == "owner" && !owns_stages_lenient(&at.kind)
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FollowUpInfo {
    #[serde(rename = "runId")]
    pub run_id: String,
    pub stage: String,
    pub state: String,
    pub updated: String,
    pub summary: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OffRouteStation {
    pub key: String,
    pub name: String,
    pub origin: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FlowTicket {
    #[serde(rename = "runId")]
    pub run_id: String,
    #[serde(rename = "issueRef")]
    pub issue_ref: Option<String>,
    #[serde(rename = "issueId")]
    pub issue_id: i64,
    pub title: String,
    pub stage: String,
    pub state: String,
    pub waiting: bool,
    pub attempt: i64,
    pub attempts: u64,
    #[serde(rename = "canRetry", default)]
    pub can_retry: bool,
    #[serde(default, rename = "fixRound")]
    pub fix_round: i64,
    pub since: Option<String>,
    pub started: String,
    pub updated: String,
    pub summary: String,
    #[serde(rename = "failedCheck")]
    pub failed_check: Option<String>,
    pub placed: bool,
    pub pr: Option<String>,
    #[serde(rename = "followUp")]
    pub follow_up: Option<FollowUpInfo>,
    pub kind: Option<String>,
    #[serde(rename = "kindVersion")]
    pub kind_version: Option<i64>,
    pub amended: usize,
    pub skipped: Vec<SkippedMark>,
    pub offer: Option<OfferMark>,
    #[serde(rename = "orderUnknown")]
    pub order_unknown: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub environments: Option<Vec<String>>,
    #[serde(rename = "offRoute", skip_serializing_if = "Option::is_none")]
    pub off_route: Option<OffRouteStation>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExtendedTicket {
    #[serde(flatten)]
    pub ticket: FlowTicket,
    pub passed: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FlowStation {
    pub id: String,
    pub label: String,
    #[serde(rename = "type")]
    pub kind: String,
    pub checks: Vec<CheckDescriptor>,
    pub tickets: Vec<FlowTicket>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RouteStation {
    pub id: String,
    pub label: String,
    #[serde(rename = "type")]
    pub kind: String,
    pub decider: String,
    pub checks: Vec<CheckDescriptor>,
    pub tickets: Vec<FlowTicket>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct KindRoute {
    pub kind: Option<String>,
    pub name: String,
    pub version: Option<i64>,
    pub stations: Vec<RouteStation>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExtendedSection {
    pub checks: Vec<CheckDescriptor>,
    pub tickets: Vec<ExtendedTicket>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DeployedSection {
    pub checks: Vec<CheckDescriptor>,
    pub tickets: Vec<FlowTicket>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LineCheckLast {
    #[serde(rename = "runId")]
    pub run_id: String,
    pub stage: String,
    pub state: String,
    pub updated: String,
    pub summary: String,
    #[serde(rename = "failedCheck")]
    pub failed_check: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LineCheck {
    pub id: String,
    pub name: String,
    pub triggers: Vec<String>,
    pub runnable: bool,
    pub last: Option<LineCheckLast>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TargetFlowMap {
    pub id: String,
    pub name: String,
    pub project: String,
    pub repository: String,
    pub branch: String,
    #[serde(rename = "checksError")]
    pub checks_error: Option<String>,
    #[serde(rename = "checksRead")]
    pub checks_read: Option<String>,
    pub stations: Vec<FlowStation>,
    pub routes: Vec<KindRoute>,
    pub extended: ExtendedSection,
    pub deployed: DeployedSection,
    pub line: Vec<LineCheck>,
    #[serde(rename = "stoppedByOwner")]
    pub stopped_by_owner: usize,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CheckingRun {
    #[serde(rename = "runId")]
    pub run_id: String,
    #[serde(rename = "issueRef")]
    pub issue_ref: String,
    pub target: String,
    #[serde(rename = "stageId")]
    pub stage_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CodingCapacity {
    pub running: u64,
    pub cleanup: u64,
    pub limit: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BuilderCapacity {
    pub checking: Vec<CheckingRun>,
    pub waiting: u64,
    pub limit: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PrCapacity {
    pub open: u64,
    pub limit: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StartsCapacity {
    pub today: u64,
    pub limit: u64,
    pub day: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SharedCapacity {
    pub coding: CodingCapacity,
    pub builder: BuilderCapacity,
    pub prs: PrCapacity,
    pub starts: StartsCapacity,
    pub hold: Option<String>,
}

/// Complete flow map matching `flow_map.py::flow`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FlowMap {
    pub targets: Vec<TargetFlowMap>,
    pub shared: SharedCapacity,
    pub observed: String,
}

/// Latest event recorded for `(run_id, attempt)` from `delivery_events`.
#[derive(Debug, Clone)]
pub struct LatestEvent {
    pub stage: String,
    pub at: String,
}

/// All raw store data needed to build a [`FlowMap`] purely in memory.
pub struct FlowMapInput {
    pub targets: ProjectRegistry,
    pub budgets: crate::model::RetryBudgets,
    pub now: OffsetDateTime,
    pub recent_days: i64,
    pub runs: Vec<RunRow>,
    pub steps_by_run: HashMap<String, Vec<TransitionStep>>,
    pub verdicts: HashMap<(String, i64), VerifierVerdict>,
    pub extended_verdicts: HashMap<(String, i64), VerifierVerdict>,
    pub deployments_by_pr: HashMap<String, Vec<String>>,
    pub latest_events: HashMap<(String, i64), LatestEvent>,
    pub open_order_ids: HashSet<String>,
    pub order_marks: HashMap<String, Option<OrderMarks>>,
    pub newest_kinds: HashMap<String, KindDefinition>,
    pub catalogs: HashMap<String, TargetCatalog>,
    pub shared: SharedCapacity,
}

struct FlowIndexes<'a> {
    verdicts: HashMap<(&'a str, i64), &'a VerifierVerdict>,
    extended_verdicts: HashMap<(&'a str, i64), &'a VerifierVerdict>,
    latest_events: HashMap<(&'a str, i64), &'a LatestEvent>,
    follow: HashMap<&'a str, &'a RunRow>,
    cutoff: &'a str,
}

fn placement(
    run: &RunRow,
    steps: &[TransitionStep],
    verdicts: &HashMap<(&str, i64), &VerifierVerdict>,
) -> (&'static str, Option<String>, bool) {
    let mut failed = None;
    if let Some(&verdict) = verdicts.get(&(run.id.as_str(), run.effective_attempt())) {
        if !verdict.passed && verdict.phase == "verification" {
            failed = verdict.failed_stage.clone();
        }
    }
    if let Some(station) = refit_station_of_stage(&run.stage) {
        return (station, failed, true);
    }
    if failed.is_some() {
        return ("verification", failed, true);
    }
    if let Some(last_stage) = steps
        .iter()
        .rev()
        .find_map(|s| refit_station_of_stage(&s.stage))
    {
        return (last_stage, failed, true);
    }
    ("queued", failed, false)
}

fn build_ticket(
    run: &RunRow,
    steps: &[TransitionStep],
    verdicts: &HashMap<(&str, i64), &VerifierVerdict>,
    budgets: &crate::model::RetryBudgets,
    entered: &HashMap<(&str, i64), &LatestEvent>,
    follow: Option<&RunRow>,
    order: Option<&OrderMarks>,
) -> (&'static str, FlowTicket) {
    let (station, failed, known) = placement(run, steps, verdicts);
    let event = entered
        .get(&(run.id.as_str(), run.effective_attempt()))
        .copied();
    let last = steps.last();
    let since = if let Some(ev) = event.filter(|e| e.stage == run.stage) {
        Some(ev.at.clone())
    } else if let Some(st) = last.filter(|s| s.at.is_some() && s.stage == run.stage) {
        st.at.clone()
    } else {
        Some(run.updated.clone())
    };
    let issue_ref = (!run.identifier.is_empty()).then(|| run.identifier.clone());
    let title = if !run.title.is_empty() {
        run.title.clone()
    } else if !run.identifier.is_empty() {
        run.identifier.clone()
    } else {
        run.id.clone()
    };
    let ticket = FlowTicket {
        run_id: run.id.clone(),
        issue_ref,
        issue_id: run.issue_id,
        title,
        stage: run.stage.clone(),
        state: state_of(run).to_owned(),
        waiting: is_waiting_stage(&run.stage),
        attempt: budgets.displayed_attempt(run),
        attempts: budgets.limits.max_attempts,
        can_retry: budgets.can_retry(run),
        fix_round: budgets.for_run(&run.id).revisions,
        since,
        started: run.created.clone(),
        updated: run.updated.clone(),
        summary: truncate_chars(&run.summary, 300),
        failed_check: failed,
        placed: known,
        pr: run.pr_url.clone(),
        follow_up: follow.map(|f| FollowUpInfo {
            run_id: f.id.clone(),
            stage: f.stage.clone(),
            state: state_of(f).to_owned(),
            updated: f.updated.clone(),
            summary: truncate_chars(&f.summary, 300),
        }),
        kind: order.and_then(|o| o.kind.clone()),
        kind_version: order.and_then(|o| o.version),
        amended: order.map_or(0, |o| o.amended),
        skipped: order.map(|o| o.skipped.clone()).unwrap_or_default(),
        offer: order.and_then(|o| o.offer.clone()),
        order_unknown: order.and_then(|o| o.unknown.clone()),
        environments: None,
        off_route: None,
    };
    (station, ticket)
}

fn empty_route(
    kind: Option<&str>,
    definition: Option<&KindDefinition>,
    plan: Option<&StagePlan>,
) -> KindRoute {
    let stations: Vec<RouteStation> = if let Some(def) = definition {
        def.stations
            .iter()
            .map(|st| RouteStation {
                id: st.id.clone(),
                label: st.name.clone(),
                kind: st.kind.clone(),
                decider: st.decider.clone(),
                checks: type_checks(&st.kind, plan),
                tickets: Vec::new(),
            })
            .collect()
    } else {
        REFIT
            .iter()
            .map(|(key, label, st_type)| RouteStation {
                id: (*key).to_owned(),
                label: (*label).to_owned(),
                kind: (*st_type).to_owned(),
                decider: "controller".to_owned(),
                checks: type_checks(st_type, plan),
                tickets: Vec::new(),
            })
            .collect()
    };
    let name = if let Some(def) = definition {
        def.name.clone()
    } else if kind.is_some() {
        "Refit".to_owned()
    } else {
        NO_ORDER_LABEL.to_owned()
    };
    KindRoute {
        kind: kind.map(ToOwned::to_owned),
        name,
        version: definition.map(|d| d.version),
        stations,
    }
}

fn match_station(route: &[RouteStation], item: &crate::stations::DerivedStation) -> Option<usize> {
    if let Some(idx) = route
        .iter()
        .position(|st| st.id == item.key && st.kind == item.kind)
    {
        return Some(idx);
    }
    if owns_stages_lenient(&item.kind) {
        return route.iter().position(|st| st.kind == item.kind);
    }
    None
}

fn route_place<'a>(
    route: &[RouteStation],
    marks: Option<&'a OrderMarks>,
    legacy: &str,
) -> (
    usize,
    Option<&'a crate::stations::DerivedStation>,
    Option<OffRouteStation>,
) {
    let status = marks.and_then(|m| m.status.as_ref());
    let items: &[crate::stations::DerivedStation] =
        status.map(|s| s.stations.as_slice()).unwrap_or(&[]);
    let key = status.and_then(|s| {
        s.current.as_deref().or_else(|| {
            if s.complete {
                items.last().map(|it| it.key.as_str())
            } else {
                None
            }
        })
    });
    let legacy_type = refit_type_of(legacy).unwrap_or("software.queue");
    let by_stage = route
        .iter()
        .position(|st| st.kind == legacy_type)
        .unwrap_or(0);
    let Some(key) = key else {
        return (by_stage, None, None);
    };
    let Some(index) = items.iter().position(|it| it.key == key) else {
        return (by_stage, None, None);
    };
    let at = &items[index];
    for item in items[..=index].iter().rev() {
        if let Some(found) = match_station(route, item) {
            let off = if item.key == at.key {
                None
            } else {
                Some(OffRouteStation {
                    key: at.key.clone(),
                    name: at.name.clone(),
                    origin: at.origin.clone(),
                })
            };
            return (found, Some(at), off);
        }
    }
    (
        by_stage,
        Some(at),
        Some(OffRouteStation {
            key: at.key.clone(),
            name: at.name.clone(),
            origin: at.origin.clone(),
        }),
    )
}

fn route_ticket(mut row: FlowTicket, at: Option<&crate::stations::DerivedStation>) -> FlowTicket {
    let Some(at) = at else {
        return row;
    };
    if at.status != StationStatus::Active || row.state != "done" || owns_stages_lenient(&at.kind) {
        return row;
    }
    let owner = at.decider == "owner";
    row.state = if owner { "decision" } else { "waiting" }.to_owned();
    row.waiting = !owner;
    if let Some(ref entered) = at.entered {
        row.since = Some(entered.clone());
    }
    row
}

fn routes_for(
    plan: Option<&StagePlan>,
    placed: Vec<(&'static str, FlowTicket, Option<&OrderMarks>)>,
    deployed_run_ids: &HashSet<&str>,
    names: &HashMap<String, KindDefinition>,
) -> Vec<KindRoute> {
    let mut built: BTreeMap<Option<&str>, KindRoute> = BTreeMap::new();
    for (legacy, row, marks) in placed {
        let name: Option<&str> = marks
            .and_then(|m| m.kind.as_deref())
            .filter(|&k| names.contains_key(k));
        let route = built
            .entry(name)
            .or_insert_with(|| empty_route(name, name.and_then(|k| names.get(k)), plan));
        let has_deploy = route.stations.iter().any(|s| s.kind == "software.deploy");
        if deployed_run_ids.contains(row.run_id.as_str()) && !has_deploy {
            continue;
        }
        let (index, at, off) = route_place(&route.stations, marks, legacy);
        let mut shown = route_ticket(row, at);
        if off.is_some() {
            shown.off_route = off;
        }
        route.stations[index].tickets.push(shown);
    }
    if built.is_empty() {
        built.insert(
            Some(DEFAULT_ROUTE),
            empty_route(Some(DEFAULT_ROUTE), names.get(DEFAULT_ROUTE), plan),
        );
    }
    let mut out: Vec<KindRoute> = built.into_values().collect();
    for route in &mut out {
        for station in &mut route.stations {
            station.tickets.sort_by(|a, b| {
                a.since
                    .as_deref()
                    .unwrap_or("")
                    .cmp(b.since.as_deref().unwrap_or(""))
            });
        }
    }
    out.sort_by(|a, b| (a.kind.is_none(), &a.name).cmp(&(b.kind.is_none(), &b.name)));
    out
}

fn build_target_map(
    key: &str,
    profile: &TargetProfile,
    input: &FlowMapInput,
    mine: &[&RunRow],
    current: &[&RunRow],
    idx: &FlowIndexes<'_>,
) -> TargetFlowMap {
    let default_cat;
    let cat = match input.catalogs.get(key) {
        Some(c) => c,
        None => {
            default_cat = TargetCatalog::from_raw_json(None);
            &default_cat
        }
    };
    let plan = cat.plan.as_ref();

    let mut stations: Vec<FlowStation> = REFIT
        .iter()
        .map(|(st_key, label, st_type)| FlowStation {
            id: (*st_key).to_owned(),
            label: (*label).to_owned(),
            kind: (*st_type).to_owned(),
            checks: type_checks(st_type, plan),
            tickets: Vec::new(),
        })
        .collect();
    let station_idx: HashMap<&str, usize> = REFIT
        .iter()
        .enumerate()
        .map(|(idx, (k, _, _))| (*k, idx))
        .collect();

    let mut deployed = Vec::new();
    let mut deployed_ids: HashSet<&str> = HashSet::new();
    let mut side = Vec::new();
    let mut stopped_by_owner = 0usize;
    let mut placed: Vec<(&'static str, FlowTicket, Option<&OrderMarks>)> = Vec::new();

    for &run in current {
        if workstreams::HISTORY.contains(&run.stage.as_str()) {
            if run.stage == "cancelled" && run.updated.as_str() >= idx.cutoff {
                stopped_by_owner += 1;
            }
            continue;
        }
        let marks: Option<&OrderMarks> = run
            .order_id
            .as_deref()
            .and_then(|oid| input.order_marks.get(oid))
            .and_then(Option::as_ref);
        let awaits = run
            .order_id
            .as_deref()
            .is_some_and(|oid| input.open_order_ids.contains(oid))
            && waits_on_owner(marks);

        if FINISHED_STAGES.contains(&run.stage.as_str())
            && run.updated.as_str() < idx.cutoff
            && !awaits
        {
            continue;
        }

        let steps = input
            .steps_by_run
            .get(&run.id)
            .map(Vec::as_slice)
            .unwrap_or(&[]);
        let (station, mut row) = build_ticket(
            run,
            steps,
            &idx.verdicts,
            &input.budgets,
            &idx.latest_events,
            idx.follow.get(run.id.as_str()).copied(),
            marks,
        );
        let envs = run
            .pr_url
            .as_deref()
            .and_then(|u| input.deployments_by_pr.get(u))
            .cloned()
            .unwrap_or_default();
        if !envs.is_empty() && station == "merged" {
            row.environments = Some(envs);
            deployed_ids.insert(run.id.as_str());
            deployed.push(row.clone());
        } else {
            stations[station_idx[station]].tickets.push(row.clone());
        }
        if let Some(&ext) = idx
            .extended_verdicts
            .get(&(run.id.as_str(), run.effective_attempt()))
        {
            let mut ext_ticket = row.clone();
            ext_ticket.failed_check = ext.failed_stage.clone();
            side.push(ExtendedTicket {
                ticket: ext_ticket,
                passed: ext.passed,
            });
        }
        placed.push((station, row, marks));
    }

    for st in &mut stations {
        st.tickets.sort_by(|a, b| {
            a.since
                .as_deref()
                .unwrap_or("")
                .cmp(b.since.as_deref().unwrap_or(""))
        });
    }

    let mut line = Vec::new();
    if let Some(plan) = plan {
        for stage in &plan.stages {
            let triggers: Vec<String> = stage
                .triggers
                .iter()
                .filter(|t| BRANCH_TRIGGERS.contains(&t.as_str()))
                .cloned()
                .collect();
            if triggers.is_empty() {
                continue;
            }
            let last = mine
                .iter()
                .copied()
                .filter(|r| r.stage_id == stage.id)
                .max_by(|a, b| a.created.cmp(&b.created));
            line.push(LineCheck {
                id: stage.id.clone(),
                name: stage.name.clone().unwrap_or_else(|| stage.id.clone()),
                triggers,
                runnable: stage.has_argv,
                last: last.map(|r| LineCheckLast {
                    run_id: r.id.clone(),
                    stage: r.stage.clone(),
                    state: state_of(r).to_owned(),
                    updated: r.updated.clone(),
                    summary: truncate_chars(&r.summary, 300),
                    failed_check: idx
                        .verdicts
                        .get(&(r.id.as_str(), r.effective_attempt()))
                        .and_then(|v| v.failed_stage.clone()),
                }),
            });
        }
    }

    TargetFlowMap {
        id: key.to_owned(),
        name: if profile.name.is_empty() {
            key.to_owned()
        } else {
            profile.name.clone()
        },
        project: profile.project.clone(),
        repository: profile.repository.clone(),
        branch: profile.branch.clone(),
        checks_error: cat.error.clone(),
        checks_read: cat.read.clone(),
        stations,
        routes: routes_for(plan, placed, &deployed_ids, &input.newest_kinds),
        extended: ExtendedSection {
            checks: checks(plan, "extended"),
            tickets: side,
        },
        deployed: DeployedSection {
            checks: checks(plan, "post-staging-deploy"),
            tickets: deployed,
        },
        line,
        stopped_by_owner,
    }
}

/// Exact port of `flow_map.py::flow`.
pub fn build_flow_map(input: FlowMapInput) -> FlowMap {
    let cutoff = format_utc_seconds(input.now - Duration::days(input.recent_days));
    let current = current_runs_iter(input.runs.iter().filter(|r| is_implementation(r)));

    let mut runs_by_target: HashMap<&str, Vec<&RunRow>> = HashMap::new();
    for r in &input.runs {
        runs_by_target
            .entry(r.target_id.as_str())
            .or_default()
            .push(r);
    }
    let mut current_by_target: HashMap<&str, Vec<&RunRow>> = HashMap::new();
    for &r in &current {
        current_by_target
            .entry(r.target_id.as_str())
            .or_default()
            .push(r);
    }

    let mut follow_runs: Vec<&RunRow> = input
        .runs
        .iter()
        .filter(|r| r.feedback_parent.as_deref().is_some_and(|p| !p.is_empty()))
        .collect();
    follow_runs.sort_by(|a, b| a.created.cmp(&b.created));
    let mut follow: HashMap<&str, &RunRow> = HashMap::new();
    for r in follow_runs {
        if let Some(ref parent) = r.feedback_parent {
            follow.insert(parent.as_str(), r);
        }
    }

    let indexes = FlowIndexes {
        verdicts: input
            .verdicts
            .iter()
            .map(|((id, att), v)| ((id.as_str(), *att), v))
            .collect(),
        extended_verdicts: input
            .extended_verdicts
            .iter()
            .map(|((id, att), v)| ((id.as_str(), *att), v))
            .collect(),
        latest_events: input
            .latest_events
            .iter()
            .map(|((id, att), v)| ((id.as_str(), *att), v))
            .collect(),
        follow,
        cutoff: &cutoff,
    };

    let targets: Vec<TargetFlowMap> = input
        .targets
        .targets
        .iter()
        .map(|(key, profile)| {
            let mine = runs_by_target
                .get(key.as_str())
                .map(Vec::as_slice)
                .unwrap_or(&[]);
            let current_for_target = current_by_target
                .get(key.as_str())
                .map(Vec::as_slice)
                .unwrap_or(&[]);
            build_target_map(key, profile, &input, mine, current_for_target, &indexes)
        })
        .collect();

    FlowMap {
        targets,
        shared: input.shared,
        observed: format_utc_seconds(input.now),
    }
}
