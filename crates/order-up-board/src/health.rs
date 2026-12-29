//! Kitchen-wide throughput, bottleneck, wait-cause, and stuck-agent health diagnostics.
//!
//! Pure read-only aggregation over `lab-gate`'s append-only JSONL history, the active
//! pool ledger, and Paseo's local agent metadata.

use crate::board::{
    agent_needs_human_call, clip, gate_title, is_live_agent, is_thrashing_streak,
    paseo_app_deep_link, paseo_thread_url, GENERIC_OLDER_WAIT, MAX_GATES, SUBSTANTIAL_FAIL_SECONDS,
};
use crate::source::{Event, Ledger, PaseoAgent};
use serde::Serialize;
use std::borrow::Cow;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::Path;

mod scheduling;
pub use scheduling::{QueueGroup, Scheduling, StartEstimate};

pub const DEFAULT_WINDOW_HOURS: u32 = 48;
pub const TIMELINE_HOURS: u32 = 2;
const MAX_WAIT_CAUSES: usize = 8;
const MAX_TIMELINE_SPANS: usize = 80;
const MAX_AGENT_ROWS: usize = 20;
const MAX_MODEL_ROWS: usize = 12;
const MAX_PROJECT_ROWS: usize = 16;
const MAX_AGENT_OUTCOMES: usize = 10;
const LONG_TURN_MINUTES: f64 = 25.0;
const TITLE_LIMIT: usize = 80;

/// Normalize requested window hours into one of the three supported buckets: 24h, 48h, or 7d (168h).
pub fn normalize_window_hours(raw: Option<u32>) -> u32 {
    match raw {
        Some(h) if h <= 24 => 24,
        Some(h) if h <= 48 => 48,
        Some(_) => 168,
        None => DEFAULT_WINDOW_HOURS,
    }
}

/// How many UTC day files to read to safely cover `window_hours` across UTC day boundaries.
pub fn history_days_for_window(window_hours: u32) -> usize {
    match normalize_window_hours(Some(window_hours)) {
        24 => 2,
        48 => 3,
        _ => 8,
    }
}

#[derive(Debug, Clone, Serialize, PartialEq)]
pub struct WaitCauseStat {
    pub cause: String,
    pub admissions: usize,
    pub events: usize,
    pub total_wait_minutes: f64,
    pub p90_wait_minutes: Option<f64>,
    pub share_pct: f64,
}

#[derive(Debug, Clone, Serialize, PartialEq)]
pub struct TimelineSpan {
    pub project: String,
    pub title: String,
    pub lane: String,
    /// Visual row index (`0` for exclusive, `0..MAX_GATES` for shared slots).
    pub slot: usize,
    pub queued_offset_min: f64,
    pub admitted_offset_min: Option<f64>,
    pub end_offset_min: f64,
    /// `"ok"`, `"fail"`, `"hung"`, `"cancelled"`, `"running"`, or `"queued"`.
    pub outcome: String,
    pub agent_id: Option<String>,
}

#[derive(Debug, Clone, Serialize, PartialEq)]
pub struct AgentHealthRow {
    pub agent_id: String,
    pub title: String,
    pub project: Option<String>,
    pub model: Option<String>,
    pub provider: Option<String>,
    pub status: String,
    pub requires_attention: bool,
    pub attention_reason: Option<String>,
    pub gates: usize,
    pub passed: usize,
    pub failed: usize,
    pub hung: usize,
    pub cancelled: usize,
    pub fail_streak: usize,
    pub stuck_reason: Option<String>,
    pub total_wait_minutes: f64,
    pub total_run_minutes: f64,
    /// Up to 10 most recent gate outcomes oldest -> newest (`"ok"`, `"fail"`, `"hung"`, `"cancelled"`).
    pub recent_outcomes: Vec<String>,
    pub last_gate_title: Option<String>,
    pub last_activity_minutes: Option<f64>,
    pub paseo_url: Option<String>,
    pub paseo_app_url: Option<String>,
}

#[derive(Debug, Clone, Serialize, PartialEq)]
pub struct ModelHealthRow {
    pub model: String,
    pub provider: Option<String>,
    pub agents: usize,
    pub gates: usize,
    pub passed: usize,
    pub failed: usize,
    pub hung: usize,
    pub pass_rate_pct: Option<f64>,
    pub avg_fails_per_agent: f64,
    pub total_run_minutes: f64,
    pub total_wait_minutes: f64,
}

#[derive(Debug, Clone, Serialize, PartialEq)]
pub struct ProjectHealthRow {
    pub project: String,
    pub gates: usize,
    pub passed: usize,
    pub failed: usize,
    pub pass_rate_pct: Option<f64>,
    pub exclusive_gates: usize,
    pub wait_p50_minutes: Option<f64>,
    pub wait_p90_minutes: Option<f64>,
    pub run_p50_minutes: Option<f64>,
    pub run_p90_minutes: Option<f64>,
    pub total_wait_minutes: f64,
    pub total_run_minutes: f64,
    pub top_slow_job: Option<String>,
    pub unmeasured_offender: bool,
}

#[derive(Debug, Clone, Serialize, PartialEq)]
pub struct HealthReport {
    pub scheduling: Scheduling,
    pub window_hours: u32,
    pub now: f64,
    pub total_gates: usize,
    pub passed_gates: usize,
    pub failed_gates: usize,
    pub hung_gates: usize,
    pub cancelled_gates: usize,
    pub pass_rate_pct: Option<f64>,
    pub refire_rate_pct: Option<f64>,
    pub exclusive_gates: usize,
    pub shared_gates: usize,
    pub background_gates: usize,
    pub exclusive_pct: Option<f64>,
    pub total_wait_minutes: f64,
    pub total_run_minutes: f64,
    pub flow_efficiency_pct: Option<f64>,
    pub wait_p50_minutes: Option<f64>,
    pub wait_p90_minutes: Option<f64>,
    pub wait_max_minutes: Option<f64>,
    pub run_p50_minutes: Option<f64>,
    pub run_p90_minutes: Option<f64>,
    pub run_max_minutes: Option<f64>,
    pub stuck_agent_count: usize,
    pub timeline_hours: u32,
    pub timeline: Vec<TimelineSpan>,
    pub wait_causes: Vec<WaitCauseStat>,
    pub agents: Vec<AgentHealthRow>,
    pub models: Vec<ModelHealthRow>,
    pub projects: Vec<ProjectHealthRow>,
}

struct Admission<'a> {
    owner: &'a str,
    queued: &'a Event,
    admitted_at: Option<f64>,
    end: Option<&'a Event>,
    wait_reasons: Vec<&'a str>,
    transitions: Vec<&'a Event>,
    shadow: Option<&'a Event>,
    backfill: Option<&'a Event>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Outcome {
    Ok,
    Fail,
    Hung,
    Cancelled,
}

impl Outcome {
    fn as_str(self) -> &'static str {
        match self {
            Outcome::Ok => "ok",
            Outcome::Fail => "fail",
            Outcome::Hung => "hung",
            Outcome::Cancelled => "cancelled",
        }
    }

    fn is_failure(self) -> bool {
        matches!(self, Outcome::Fail | Outcome::Hung)
    }
}

fn round1(value: f64) -> f64 {
    if !value.is_finite() {
        return 0.0;
    }
    (value * 10.0).round() / 10.0
}

fn pct1(num: f64, den: f64) -> Option<f64> {
    if !num.is_finite() || !den.is_finite() || den <= 0.0 {
        return None;
    }
    Some(round1((num / den) * 100.0))
}

fn prepare_percentiles(values: &mut Vec<f64>) {
    values.retain(|v| v.is_finite() && *v >= 0.0);
    values.sort_by(f64::total_cmp);
}

fn percentile_sorted(sorted: &[f64], p: f64) -> Option<f64> {
    if sorted.is_empty() {
        return None;
    }
    if (p - 0.5).abs() < 1e-9 && sorted.len() % 2 == 0 {
        let mid = sorted.len() / 2;
        return Some(round1((sorted[mid - 1] + sorted[mid]) / 2.0));
    }
    let idx = ((sorted.len() as f64 - 1.0) * p.clamp(0.0, 1.0)).round() as usize;
    Some(round1(sorted[idx.min(sorted.len() - 1)]))
}

fn contains_ascii_ci(haystack: &str, needle: &str) -> bool {
    let n = needle.as_bytes();
    if n.is_empty() {
        return true;
    }
    haystack
        .as_bytes()
        .windows(n.len())
        .any(|w| w.eq_ignore_ascii_case(n))
}

fn classify_outcome(end: &Event) -> Outcome {
    match (end.event.as_str(), end.exit) {
        ("finished", Some(0)) => Outcome::Ok,
        ("finished", Some(124)) => Outcome::Hung,
        ("cancelled", _) => Outcome::Cancelled,
        _ => Outcome::Fail,
    }
}

fn normalize_lane(raw: Option<&str>) -> &'static str {
    match raw {
        Some("ordinary") => "ordinary",
        Some("background") => "background",
        _ => "exclusive",
    }
}

fn classify_wait_reason(raw: &str) -> Cow<'static, str> {
    if contains_ascii_ci(raw, "without a contract")
        || contains_ascii_ci(raw, "whole pool")
        || contains_ascii_ci(raw, "whole-builder")
        || contains_ascii_ci(raw, "whole builder")
    {
        Cow::Borrowed("Whole-builder drain (no budget contract)")
    } else if contains_ascii_ci(raw, "repository or build directory") {
        Cow::Borrowed("Same-repo / build dir lock")
    } else if contains_ascii_ci(raw, "capacity pool cannot fit")
        || contains_ascii_ci(raw, "shared build resources")
    {
        Cow::Borrowed("Capacity pool full (RAM / jobs)")
    } else if contains_ascii_ci(raw, "gate slots are occupied") {
        Cow::Borrowed("All shared gate slots occupied")
    } else if contains_ascii_ci(raw, "reserved lane") || contains_ascii_ci(raw, "background") {
        Cow::Borrowed("Reserved lane / background contention")
    } else if raw == GENERIC_OLDER_WAIT || contains_ascii_ci(raw, "older gate request") {
        Cow::Borrowed("Behind older gate in FIFO queue")
    } else {
        Cow::Owned(clip(raw.trim(), 56))
    }
}

fn primary_wait_reason<'a>(reasons: &[&'a str]) -> Option<&'a str> {
    if reasons.is_empty() {
        return None;
    }
    reasons
        .iter()
        .copied()
        .find(|r| *r != GENERIC_OLDER_WAIT && !contains_ascii_ci(r, "older gate request"))
        .or_else(|| reasons.first().copied())
}

fn last_dir_part(path: &str) -> Option<String> {
    Path::new(path)
        .file_name()
        .and_then(|n| n.to_str())
        .filter(|s| !s.is_empty())
        .map(str::to_string)
}

fn parse_admissions<'a>(events: &'a [Event]) -> Vec<Admission<'a>> {
    let mut admissions: Vec<Admission<'a>> = Vec::new();
    let mut open_index: HashMap<&str, usize> = HashMap::new();
    for event in events {
        let Some(owner) = event.owner.as_deref() else {
            continue;
        };
        match event.event.as_str() {
            "queued" => {
                let is_open = open_index
                    .get(owner)
                    .is_some_and(|&idx| admissions[idx].end.is_none());
                if !is_open {
                    open_index.insert(owner, admissions.len());
                    admissions.push(Admission {
                        owner,
                        queued: event,
                        admitted_at: None,
                        end: None,
                        wait_reasons: Vec::new(),
                        transitions: Vec::new(),
                        shadow: None,
                        backfill: None,
                    });
                }
            }
            "waiting" => {
                if let (Some(&idx), Some(reason)) = (open_index.get(owner), event.reason.as_deref())
                {
                    if admissions[idx].end.is_none() {
                        admissions[idx].wait_reasons.push(reason);
                        admissions[idx].transitions.push(event);
                    }
                }
            }
            "backfill_shadow" => {
                if let Some(&idx) = open_index.get(owner) {
                    admissions[idx].shadow.get_or_insert(event);
                }
            }
            "admitted" => {
                if let Some(&idx) = open_index.get(owner) {
                    if admissions[idx].end.is_none() {
                        admissions[idx].admitted_at = Some(event.at);
                        if event.backfilled {
                            admissions[idx].backfill = Some(event);
                        }
                    }
                }
            }
            "finished" | "error" | "cancelled" => {
                if let Some(&idx) = open_index.get(owner) {
                    if admissions[idx].end.is_none() {
                        admissions[idx].end = Some(event);
                    }
                }
            }
            _ => {}
        }
    }
    admissions
}

fn admission_wait_minutes(admission: &Admission<'_>, end_at: f64) -> f64 {
    let wait_end = admission.admitted_at.unwrap_or(end_at);
    ((wait_end - admission.queued.at) / 60.0).max(0.0)
}

fn admission_run_minutes(admission: &Admission<'_>, end_at: f64) -> Option<f64> {
    admission
        .admitted_at
        .map(|adm| ((end_at - adm) / 60.0).max(0.0))
}

fn admission_title(admission: &Admission<'_>) -> String {
    gate_title(
        admission.queued.label.as_deref(),
        admission.queued.command.as_deref(),
        admission.queued.caller.as_deref(),
        None,
    )
}

/// A gate observation retains absolute times. Only the compact Health chart
/// converts to rounded offsets. Slot assignment happens before repo filtering.
pub struct GateObservation<'a> {
    pub queued: &'a Event,
    pub end: Option<&'a Event>,
    pub admitted_at: Option<f64>,
    pub end_at: f64,
    pub outcome: &'static str,
    pub lane: &'static str,
    pub slot: usize,
    pub wait_reason: Option<&'a str>,
}

pub fn gate_history<'a>(
    events: &'a [Event],
    ledger: &Ledger,
    start: f64,
    now: f64,
) -> Vec<GateObservation<'a>> {
    gate_observations(&parse_admissions(events), ledger, start, now, usize::MAX)
}

fn gate_observations<'a>(
    admissions: &[Admission<'a>],
    ledger: &Ledger,
    start: f64,
    now: f64,
    limit: usize,
) -> Vec<GateObservation<'a>> {
    let live_running: HashSet<&str> = ledger
        .claims
        .iter()
        .filter_map(|e| e.record.owner.as_deref())
        .collect();
    let live_waiting: HashSet<&str> = ledger
        .tickets
        .iter()
        .filter_map(|e| e.record.owner.as_deref())
        .collect();

    let mut raw = Vec::new();
    for adm in admissions {
        let (end_at, outcome) = match adm.end {
            Some(end) => (end.at, classify_outcome(end).as_str()),
            None if live_running.contains(adm.owner) => (now, "running"),
            None if live_waiting.contains(adm.owner) => (now, "queued"),
            None => continue,
        };
        if end_at < start || adm.queued.at > now + 60.0 {
            continue;
        }
        raw.push((adm, end_at, outcome));
    }
    raw.sort_by(|a, b| a.0.queued.at.total_cmp(&b.0.queued.at));
    let skip = raw.len().saturating_sub(limit);
    let mut slot_free_at = [f64::NEG_INFINITY; MAX_GATES];
    let mut spans = Vec::with_capacity(raw.len() - skip);
    for (admission, end_at, outcome) in raw.into_iter().skip(skip) {
        let lane = normalize_lane(admission.queued.lane.as_deref());
        let slot = if lane == "exclusive" {
            0
        } else {
            let run_start = admission.admitted_at.unwrap_or(admission.queued.at);
            let mut chosen = 0;
            let mut best_free = slot_free_at[0];
            for (i, &free_at) in slot_free_at.iter().enumerate() {
                if free_at <= run_start {
                    chosen = i;
                    break;
                }
                if free_at < best_free {
                    best_free = free_at;
                    chosen = i;
                }
            }
            if admission.admitted_at.is_some() {
                slot_free_at[chosen] = end_at;
            }
            chosen
        };
        spans.push(GateObservation {
            queued: admission.queued,
            end: admission.end,
            admitted_at: admission.admitted_at,
            end_at,
            outcome,
            lane,
            slot,
            wait_reason: primary_wait_reason(&admission.wait_reasons),
        });
    }
    spans
}

fn build_timeline(admissions: &[Admission<'_>], ledger: &Ledger, now: f64) -> Vec<TimelineSpan> {
    let window_secs = f64::from(TIMELINE_HOURS) * 3600.0;
    let start = now - window_secs;
    let raw = gate_observations(admissions, ledger, start, now, MAX_TIMELINE_SPANS);
    let mut spans = Vec::with_capacity(raw.len());
    let to_offset =
        |ts: f64| round1(((ts - start) / 60.0).clamp(0.0, f64::from(TIMELINE_HOURS) * 60.0));

    for item in raw {
        let queued_offset = to_offset(item.queued.at);
        let admitted_offset = item.admitted_at.map(to_offset);
        let end_offset = to_offset(item.end_at).max(queued_offset);
        spans.push(TimelineSpan {
            project: item
                .queued
                .project
                .clone()
                .unwrap_or_else(|| "unknown project".to_owned()),
            title: gate_title(
                item.queued.label.as_deref(),
                item.queued.command.as_deref(),
                item.queued.caller.as_deref(),
                None,
            ),
            lane: item.lane.to_string(),
            slot: item.slot,
            queued_offset_min: queued_offset,
            admitted_offset_min: admitted_offset,
            end_offset_min: end_offset,
            outcome: item.outcome.to_string(),
            agent_id: item.queued.paseo_agent.clone(),
        });
    }
    spans
}

/// Build the complete kitchen health diagnostics report for `window_hours` (24, 48, or 168).
pub fn build(
    events: &[Event],
    ledger: &Ledger,
    agents: &[PaseoAgent],
    now: f64,
    window_hours: u32,
    paseo_url: Option<&str>,
    server_id: Option<&str>,
) -> HealthReport {
    let window_hours = normalize_window_hours(Some(window_hours));
    let window_start = now - f64::from(window_hours) * 3600.0;
    let admissions = parse_admissions(events);

    let agent_map: HashMap<&str, &PaseoAgent> = agents.iter().map(|a| (a.id.as_str(), a)).collect();
    let live_gate_agents: HashSet<&str> = ledger
        .claims
        .iter()
        .chain(&ledger.tickets)
        .filter_map(|e| e.record.paseo_agent.as_deref())
        .collect();

    let mut total_gates = 0usize;
    let mut passed_gates = 0usize;
    let mut failed_gates = 0usize;
    let mut hung_gates = 0usize;
    let mut cancelled_gates = 0usize;
    let mut exclusive_gates = 0usize;
    let mut shared_gates = 0usize;
    let mut background_gates = 0usize;
    let mut total_wait_minutes = 0.0_f64;
    let mut total_run_minutes = 0.0_f64;
    let mut all_waits: Vec<f64> = Vec::new();
    let mut all_runs: Vec<f64> = Vec::new();

    struct WaitCauseAcc {
        admissions: usize,
        events: usize,
        total_wait_minutes: f64,
        waits: Vec<f64>,
    }
    let mut wait_cause_map: BTreeMap<Cow<'static, str>, WaitCauseAcc> = BTreeMap::new();

    struct AgentOutcome {
        end_at: f64,
        outcome: Outcome,
        run_secs: Option<f64>,
    }

    struct AgentAcc {
        gates: usize,
        passed: usize,
        failed: usize,
        hung: usize,
        cancelled: usize,
        total_wait: f64,
        total_run: f64,
        outcomes: Vec<AgentOutcome>,
        last_gate_title: Option<String>,
        last_project: Option<String>,
        last_end_at: f64,
    }
    let mut agent_acc_map: HashMap<&str, AgentAcc> = HashMap::new();

    struct ModelAcc<'a> {
        provider: Option<&'a str>,
        agent_ids: HashSet<&'a str>,
        gates: usize,
        passed: usize,
        failed: usize,
        hung: usize,
        total_run: f64,
        total_wait: f64,
    }
    let mut model_acc_map: BTreeMap<&str, ModelAcc<'_>> = BTreeMap::new();

    struct ProjectAcc {
        gates: usize,
        passed: usize,
        failed: usize,
        exclusive_gates: usize,
        waits: Vec<f64>,
        runs: Vec<f64>,
        total_wait: f64,
        total_run: f64,
        slowest_job: Option<(f64, String)>,
    }
    let mut project_acc_map: BTreeMap<&str, ProjectAcc> = BTreeMap::new();

    for adm in &admissions {
        let Some(end) = adm.end else {
            continue;
        };
        if end.at < window_start || end.at > now + 60.0 {
            continue;
        }
        total_gates += 1;
        let outcome = classify_outcome(end);
        match outcome {
            Outcome::Ok => passed_gates += 1,
            Outcome::Fail => failed_gates += 1,
            Outcome::Hung => {
                failed_gates += 1;
                hung_gates += 1;
            }
            Outcome::Cancelled => cancelled_gates += 1,
        }
        let lane = normalize_lane(adm.queued.lane.as_deref());
        match lane {
            "ordinary" => shared_gates += 1,
            "background" => background_gates += 1,
            _ => exclusive_gates += 1,
        }

        let wait_min = admission_wait_minutes(adm, end.at);
        let run_min = admission_run_minutes(adm, end.at);
        total_wait_minutes += wait_min;
        all_waits.push(wait_min);
        if let Some(run) = run_min {
            total_run_minutes += run;
            all_runs.push(run);
        }

        // Attribute waiting time to primary cause.
        if let Some(reason) = primary_wait_reason(&adm.wait_reasons) {
            let bucket = classify_wait_reason(reason);
            let acc = wait_cause_map.entry(bucket).or_insert(WaitCauseAcc {
                admissions: 0,
                events: 0,
                total_wait_minutes: 0.0,
                waits: Vec::new(),
            });
            acc.admissions += 1;
            acc.events += adm.wait_reasons.len();
            acc.total_wait_minutes += wait_min;
            acc.waits.push(wait_min);
        }

        let project = adm.queued.project.as_deref().unwrap_or("unknown project");
        let title = admission_title(adm);

        // Project rollup.
        let p_acc = project_acc_map.entry(project).or_insert(ProjectAcc {
            gates: 0,
            passed: 0,
            failed: 0,
            exclusive_gates: 0,
            waits: Vec::new(),
            runs: Vec::new(),
            total_wait: 0.0,
            total_run: 0.0,
            slowest_job: None,
        });
        p_acc.gates += 1;
        if outcome == Outcome::Ok {
            p_acc.passed += 1;
        } else if outcome.is_failure() {
            p_acc.failed += 1;
        }
        if lane == "exclusive" {
            p_acc.exclusive_gates += 1;
        }
        p_acc.waits.push(wait_min);
        p_acc.total_wait += wait_min;
        if let Some(run) = run_min {
            p_acc.runs.push(run);
            p_acc.total_run += run;
            if p_acc
                .slowest_job
                .as_ref()
                .is_none_or(|(best, _)| run > *best)
            {
                p_acc.slowest_job = Some((run, title.clone()));
            }
        }

        // Agent + Model rollups.
        if let Some(agent_id) = adm.queued.paseo_agent.as_deref() {
            let a_acc = agent_acc_map.entry(agent_id).or_insert(AgentAcc {
                gates: 0,
                passed: 0,
                failed: 0,
                hung: 0,
                cancelled: 0,
                total_wait: 0.0,
                total_run: 0.0,
                outcomes: Vec::new(),
                last_gate_title: None,
                last_project: None,
                last_end_at: f64::NEG_INFINITY,
            });
            a_acc.gates += 1;
            match outcome {
                Outcome::Ok => a_acc.passed += 1,
                Outcome::Fail => a_acc.failed += 1,
                Outcome::Hung => {
                    a_acc.failed += 1;
                    a_acc.hung += 1;
                }
                Outcome::Cancelled => a_acc.cancelled += 1,
            }
            a_acc.total_wait += wait_min;
            a_acc.total_run += run_min.unwrap_or(0.0);
            a_acc.outcomes.push(AgentOutcome {
                end_at: end.at,
                outcome,
                run_secs: run_min.map(|m| m * 60.0),
            });
            if end.at >= a_acc.last_end_at {
                a_acc.last_end_at = end.at;
                a_acc.last_gate_title = Some(title);
                a_acc.last_project = Some(project.to_string());
            }

            let meta = agent_map.get(agent_id).copied();
            let model_name = meta
                .and_then(|m| m.model.as_deref().or(m.provider.as_deref()))
                .unwrap_or("unattributed");
            let m_acc = model_acc_map.entry(model_name).or_insert(ModelAcc {
                provider: meta.and_then(|m| m.provider.as_deref()),
                agent_ids: HashSet::new(),
                gates: 0,
                passed: 0,
                failed: 0,
                hung: 0,
                total_run: 0.0,
                total_wait: 0.0,
            });
            m_acc.agent_ids.insert(agent_id);
            m_acc.gates += 1;
            if outcome == Outcome::Ok {
                m_acc.passed += 1;
            } else if outcome.is_failure() {
                m_acc.failed += 1;
                if outcome == Outcome::Hung {
                    m_acc.hung += 1;
                }
            }
            m_acc.total_run += run_min.unwrap_or(0.0);
            m_acc.total_wait += wait_min;
        }
    }

    // Also include live active / errored / attention Paseo agents that haven't ended a gate yet.
    for agent in agents {
        if !is_live_agent(agent) {
            continue;
        }
        let on_live_gate = live_gate_agents.contains(agent.id.as_str());
        let active_floor = agent.status == "running"
            || agent.status == "error"
            || agent_needs_human_call(agent, on_live_gate)
            || on_live_gate;
        if active_floor && !agent_acc_map.contains_key(agent.id.as_str()) {
            agent_acc_map.insert(
                agent.id.as_str(),
                AgentAcc {
                    gates: 0,
                    passed: 0,
                    failed: 0,
                    hung: 0,
                    cancelled: 0,
                    total_wait: 0.0,
                    total_run: 0.0,
                    outcomes: Vec::new(),
                    last_gate_title: None,
                    last_project: agent
                        .order_up_project
                        .clone()
                        .or_else(|| agent.cwd.as_deref().and_then(last_dir_part)),
                    last_end_at: f64::NEG_INFINITY,
                },
            );
        }
    }

    // Finalize wait causes.
    let attributed_wait_total: f64 = wait_cause_map
        .values()
        .map(|acc| acc.total_wait_minutes)
        .sum();
    let mut wait_causes: Vec<WaitCauseStat> = wait_cause_map
        .into_iter()
        .map(|(cause, mut acc)| {
            prepare_percentiles(&mut acc.waits);
            WaitCauseStat {
                cause: cause.into_owned(),
                admissions: acc.admissions,
                events: acc.events,
                total_wait_minutes: round1(acc.total_wait_minutes),
                p90_wait_minutes: percentile_sorted(&acc.waits, 0.9),
                share_pct: pct1(acc.total_wait_minutes, attributed_wait_total).unwrap_or(0.0),
            }
        })
        .collect();
    wait_causes.sort_by(|a, b| {
        b.total_wait_minutes
            .total_cmp(&a.total_wait_minutes)
            .then_with(|| b.admissions.cmp(&a.admissions))
            .then_with(|| a.cause.cmp(&b.cause))
    });
    wait_causes.truncate(MAX_WAIT_CAUSES);

    // Finalize agent rows with witness stuck-agent classification.
    let mut agent_rows: Vec<(u64, AgentHealthRow)> = Vec::new();
    for (agent_id, mut acc) in agent_acc_map {
        acc.outcomes.sort_by(|a, b| a.end_at.total_cmp(&b.end_at));
        let meta = agent_map.get(agent_id).copied();
        let on_live_gate = live_gate_agents.contains(agent_id);
        let status = meta
            .map(|m| {
                if m.archived {
                    "archived".to_string()
                } else {
                    m.status.clone()
                }
            })
            .unwrap_or_else(|| "ended".to_string());
        let is_live = meta.is_some_and(is_live_agent);
        let requires_attention = meta.is_some_and(|m| agent_needs_human_call(m, on_live_gate));
        let attention_reason = requires_attention
            .then(|| meta.and_then(|m| m.attention_reason.clone()))
            .flatten();
        let last_activity_minutes = meta
            .and_then(|m| m.last_activity_at.or(m.created_at))
            .map(|ts| round1(((now - ts) / 60.0).max(0.0)));
        let mut fail_streak = 0usize;
        let mut substantial_fails = 0usize;
        let mut trailing_hung = 0usize;
        for entry in acc.outcomes.iter().rev() {
            match entry.outcome {
                Outcome::Ok => break,
                Outcome::Cancelled => continue,
                Outcome::Fail | Outcome::Hung => {
                    fail_streak += 1;
                    let is_substantial = entry.outcome == Outcome::Hung
                        || entry
                            .run_secs
                            .is_none_or(|secs| secs >= SUBSTANTIAL_FAIL_SECONDS);
                    if is_substantial {
                        substantial_fails += 1;
                    }
                    if entry.outcome == Outcome::Hung {
                        trailing_hung += 1;
                    }
                }
            }
        }
        let total_substantial_failed = acc
            .outcomes
            .iter()
            .filter(|entry| {
                entry.outcome == Outcome::Hung
                    || (entry.outcome.is_failure()
                        && entry
                            .run_secs
                            .is_none_or(|secs| secs >= SUBSTANTIAL_FAIL_SECONDS))
            })
            .count();
        let is_thrashing = is_thrashing_streak(fail_streak, substantial_fails);

        let stuck_reason = if !is_live {
            None
        } else if status == "error" {
            Some("Agent stopped with error".to_string())
        } else if is_thrashing {
            Some(format!("Thrashing: {fail_streak} gate fails in a row"))
        } else if trailing_hung > 0 {
            Some(format!("Hung gate timeout ({trailing_hung}× exit 124)"))
        } else if is_thrashing_streak(acc.failed, total_substantial_failed)
            && acc.passed < acc.failed
            && (fail_streak > 0 || status == "running")
        {
            Some(format!(
                "High rework ({} fails / {} gates)",
                acc.failed, acc.gates
            ))
        } else if status == "running"
            && !on_live_gate
            && last_activity_minutes.is_some_and(|m| m >= LONG_TURN_MINUTES)
        {
            Some(format!(
                "Long coding turn ({}m)",
                last_activity_minutes.unwrap_or(0.0).round() as u64
            ))
        } else if requires_attention
            && !(status == "idle"
                && attention_reason
                    .as_deref()
                    .map(str::trim)
                    .is_some_and(|r| r.eq_ignore_ascii_case("finished")))
        {
            Some(
                attention_reason
                    .as_deref()
                    .map(str::trim)
                    .filter(|r| !r.is_empty() && !r.eq_ignore_ascii_case("finished"))
                    .map(|r| format!("Waiting: {}", clip(r, 40)))
                    .unwrap_or_else(|| "Waiting on you".to_string()),
            )
        } else {
            None
        };

        let friction: u64 = (if is_live && stuck_reason.is_some() {
            100_000
        } else if is_live {
            10_000
        } else {
            0
        }) + (if is_live && status == "error" {
            10_000
        } else {
            0
        }) + (if is_thrashing {
            5_000 + (fail_streak as u64) * 500
        } else {
            0
        }) + (trailing_hung as u64) * 4_000
            + (if stuck_reason.is_some() { 2_000 } else { 0 })
            + (acc.failed as u64) * 200
            + (acc.total_wait.round().max(0.0) as u64) * 10
            + (acc.gates as u64);

        let title = meta
            .and_then(|m| m.order_up_title.clone().or_else(|| m.title.clone()))
            .or_else(|| acc.last_gate_title.clone())
            .map(|t| clip(&t, TITLE_LIMIT))
            .unwrap_or_else(|| {
                let short: String = agent_id.chars().take(8).collect();
                format!("agent {short}")
            });

        let project = acc
            .last_project
            .or_else(|| meta.and_then(|m| m.order_up_project.clone()))
            .or_else(|| meta.and_then(|m| m.cwd.as_deref().and_then(last_dir_part)));

        let tail_start = acc.outcomes.len().saturating_sub(MAX_AGENT_OUTCOMES);
        let recent_outcomes: Vec<String> = acc.outcomes[tail_start..]
            .iter()
            .map(|o| o.outcome.as_str().to_string())
            .collect();

        let paseo_url_val = paseo_thread_url(paseo_url, server_id, agent_id);
        let paseo_app_url_val = paseo_app_deep_link(server_id, agent_id);

        agent_rows.push((
            friction,
            AgentHealthRow {
                agent_id: agent_id.to_string(),
                title,
                project,
                model: meta.and_then(|m| m.model.clone()),
                provider: meta.and_then(|m| m.provider.clone()),
                status,
                requires_attention,
                attention_reason,
                gates: acc.gates,
                passed: acc.passed,
                failed: acc.failed,
                hung: acc.hung,
                cancelled: acc.cancelled,
                fail_streak,
                stuck_reason,
                total_wait_minutes: round1(acc.total_wait),
                total_run_minutes: round1(acc.total_run),
                recent_outcomes,
                last_gate_title: acc.last_gate_title,
                last_activity_minutes,
                paseo_url: paseo_url_val,
                paseo_app_url: paseo_app_url_val,
            },
        ));
    }

    let stuck_agent_count = agent_rows
        .iter()
        .filter(|(_, row)| row.stuck_reason.is_some())
        .count();
    agent_rows.sort_by(|(fa, a), (fb, b)| {
        fb.cmp(fa)
            .then_with(|| b.failed.cmp(&a.failed))
            .then_with(|| b.total_wait_minutes.total_cmp(&a.total_wait_minutes))
            .then_with(|| a.agent_id.cmp(&b.agent_id))
    });
    let agents_out: Vec<AgentHealthRow> = agent_rows
        .into_iter()
        .take(MAX_AGENT_ROWS)
        .map(|(_, row)| row)
        .collect();

    // Finalize model comparison rows.
    let mut models: Vec<ModelHealthRow> = model_acc_map
        .into_iter()
        .map(|(model, acc)| {
            let agent_count = acc.agent_ids.len();
            let decided = acc.passed + acc.failed;
            ModelHealthRow {
                model: model.to_string(),
                provider: acc.provider.map(str::to_string),
                agents: agent_count,
                gates: acc.gates,
                passed: acc.passed,
                failed: acc.failed,
                hung: acc.hung,
                pass_rate_pct: pct1(acc.passed as f64, decided as f64),
                avg_fails_per_agent: if agent_count > 0 {
                    round1(acc.failed as f64 / agent_count as f64)
                } else {
                    0.0
                },
                total_run_minutes: round1(acc.total_run),
                total_wait_minutes: round1(acc.total_wait),
            }
        })
        .collect();
    models.sort_by(|a, b| {
        b.gates
            .cmp(&a.gates)
            .then_with(|| b.failed.cmp(&a.failed))
            .then_with(|| a.model.cmp(&b.model))
    });
    models.truncate(MAX_MODEL_ROWS);

    // Finalize project rows.
    let mut projects: Vec<ProjectHealthRow> = project_acc_map
        .into_iter()
        .map(|(project, mut acc)| {
            let decided = acc.passed + acc.failed;
            let unmeasured_offender =
                acc.exclusive_gates >= 3 && acc.exclusive_gates * 2 >= acc.gates;
            prepare_percentiles(&mut acc.waits);
            prepare_percentiles(&mut acc.runs);
            ProjectHealthRow {
                project: project.to_string(),
                gates: acc.gates,
                passed: acc.passed,
                failed: acc.failed,
                pass_rate_pct: pct1(acc.passed as f64, decided as f64),
                exclusive_gates: acc.exclusive_gates,
                wait_p50_minutes: percentile_sorted(&acc.waits, 0.5),
                wait_p90_minutes: percentile_sorted(&acc.waits, 0.9),
                run_p50_minutes: percentile_sorted(&acc.runs, 0.5),
                run_p90_minutes: percentile_sorted(&acc.runs, 0.9),
                total_wait_minutes: round1(acc.total_wait),
                total_run_minutes: round1(acc.total_run),
                top_slow_job: acc.slowest_job.map(|(_, title)| title),
                unmeasured_offender,
            }
        })
        .collect();
    projects.sort_by(|a, b| {
        (b.total_wait_minutes + b.total_run_minutes)
            .total_cmp(&(a.total_wait_minutes + a.total_run_minutes))
            .then_with(|| b.gates.cmp(&a.gates))
            .then_with(|| a.project.cmp(&b.project))
    });
    projects.truncate(MAX_PROJECT_ROWS);

    let decided_gates = passed_gates + failed_gates;
    let timeline = build_timeline(&admissions, ledger, now);
    prepare_percentiles(&mut all_waits);
    prepare_percentiles(&mut all_runs);

    HealthReport {
        scheduling: scheduling::report(&admissions, ledger, now, window_start),
        window_hours,
        now,
        total_gates,
        passed_gates,
        failed_gates,
        hung_gates,
        cancelled_gates,
        pass_rate_pct: pct1(passed_gates as f64, decided_gates as f64),
        refire_rate_pct: pct1(failed_gates as f64, decided_gates as f64),
        exclusive_gates,
        shared_gates,
        background_gates,
        exclusive_pct: pct1(exclusive_gates as f64, total_gates as f64),
        total_wait_minutes: round1(total_wait_minutes),
        total_run_minutes: round1(total_run_minutes),
        flow_efficiency_pct: pct1(total_run_minutes, total_run_minutes + total_wait_minutes),
        wait_p50_minutes: percentile_sorted(&all_waits, 0.5),
        wait_p90_minutes: percentile_sorted(&all_waits, 0.9),
        wait_max_minutes: all_waits.last().copied().map(round1),
        run_p50_minutes: percentile_sorted(&all_runs, 0.5),
        run_p90_minutes: percentile_sorted(&all_runs, 0.9),
        run_max_minutes: all_runs.last().copied().map(round1),
        stuck_agent_count,
        timeline_hours: TIMELINE_HOURS,
        timeline,
        wait_causes,
        agents: agents_out,
        models,
        projects,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::source::{Entry, Record};

    const NOW: f64 = 1_796_700_000.0;

    struct GateSpec<'a> {
        owner: &'a str,
        project: &'a str,
        lane: &'a str,
        agent: Option<&'a str>,
        queued_ago_min: f64,
        wait_min: f64,
        run_min: f64,
        exit: Option<i64>,
        reasons: &'a [&'a str],
    }

    fn gate_events(spec: GateSpec<'_>) -> Vec<Event> {
        let q = NOW - spec.queued_ago_min * 60.0;
        let adm = q + spec.wait_min * 60.0;
        let end = adm + spec.run_min * 60.0;
        let mut out = vec![Event {
            event: "queued".into(),
            at: q,
            owner: Some(spec.owner.into()),
            project: Some(spec.project.into()),
            lane: Some(spec.lane.into()),
            label: Some(format!("job-{}", spec.owner)),
            paseo_agent: spec.agent.map(str::to_string),
            ..Event::default()
        }];
        for (i, reason) in spec.reasons.iter().enumerate() {
            out.push(Event {
                event: "waiting".into(),
                at: q + (i as f64) + 1.0,
                owner: Some(spec.owner.into()),
                reason: Some((*reason).into()),
                ..Event::default()
            });
        }
        out.push(Event {
            event: "admitted".into(),
            at: adm,
            owner: Some(spec.owner.into()),
            ..Event::default()
        });
        out.push(Event {
            event: "finished".into(),
            at: end,
            owner: Some(spec.owner.into()),
            exit: spec.exit,
            ..Event::default()
        });
        out
    }

    #[test]
    fn empty_history_produces_zero_report_cleanly() {
        let report = build(&[], &Ledger::default(), &[], NOW, 24, None, None);
        assert_eq!(report.window_hours, 24);
        assert_eq!(report.total_gates, 0);
        assert_eq!(report.pass_rate_pct, None);
        assert_eq!(report.flow_efficiency_pct, None);
        assert!(report.wait_causes.is_empty());
        assert!(report.agents.is_empty());
        assert!(report.models.is_empty());
        assert!(report.projects.is_empty());
        assert!(report.timeline.is_empty());
    }

    #[test]
    fn aggregates_flow_efficiency_wait_causes_thrashing_agents_models_and_offenders() {
        let mut events = Vec::new();
        // Thrashing agent-1: 3 consecutive failures on coordinator (exclusive without contract!).
        for i in 0..3 {
            let owner = format!("g-fail-{i}");
            events.extend(gate_events(GateSpec {
                owner: &owner,
                project: "example/coordinator",
                lane: "exclusive",
                agent: Some("agent-1"),
                queued_ago_min: 60.0 - (i as f64) * 15.0,
                wait_min: 6.0,
                run_min: 2.0,
                exit: Some(101),
                reasons: &[
                    GENERIC_OLDER_WAIT,
                    "A run without a contract needs the whole pool",
                ],
            }));
        }
        // Healthy pass followed by a later unrecovered hung gate on agent-2.
        events.extend(gate_events(GateSpec {
            owner: "g-ok-1",
            project: "example/demo",
            lane: "ordinary",
            agent: Some("agent-2"),
            queued_ago_min: 300.0,
            wait_min: 2.0,
            run_min: 4.0,
            exit: Some(0),
            reasons: &["This repository or build directory already has a running gate"],
        }));
        // Unrecovered hung gate inside 2h timeline and 24h window.
        events.extend(gate_events(GateSpec {
            owner: "g-hung-1",
            project: "example/demo",
            lane: "ordinary",
            agent: Some("agent-2"),
            queued_ago_min: 30.0,
            wait_min: 0.0,
            run_min: 5.0,
            exit: Some(124),
            reasons: &[],
        }));

        let agents = vec![
            PaseoAgent {
                id: "agent-1".into(),
                title: Some("Fix coordinator verify".into()),
                provider: Some("antigravity".into()),
                model: Some("gemini-4-neon".into()),
                status: "running".into(),
                last_activity_at: Some(NOW - 120.0),
                ..PaseoAgent::default()
            },
            PaseoAgent {
                id: "agent-2".into(),
                title: Some("Demo polish".into()),
                provider: Some("claude".into()),
                model: Some("claude-sonnet".into()),
                status: "idle".into(),
                last_activity_at: Some(NOW - 600.0),
                ..PaseoAgent::default()
            },
        ];

        let ledger = Ledger {
            claims: vec![Entry {
                file: "claim-live.json".into(),
                record: Record {
                    owner: Some("live-claim".into()),
                    ..Record::default()
                },
            }],
            tickets: vec![],
            unreadable: vec![],
        };

        let report = build(
            &events,
            &ledger,
            &agents,
            NOW,
            24,
            Some("https://paseo.example.test"),
            Some("srv_1"),
        );

        assert_eq!(report.total_gates, 5);
        assert_eq!(report.passed_gates, 1);
        assert_eq!(report.failed_gates, 4);
        assert_eq!(report.hung_gates, 1);
        assert_eq!(report.exclusive_gates, 3);
        assert_eq!(report.shared_gates, 2);
        assert_eq!(report.exclusive_pct, Some(60.0));
        // Total wait = 6*3 + 2 + 0 = 20m; Total run = 2*3 + 4 + 5 = 15m; efficiency = 15/35 = 42.9%
        assert_eq!(report.total_wait_minutes, 20.0);
        assert_eq!(report.total_run_minutes, 15.0);
        assert_eq!(report.flow_efficiency_pct, Some(42.9));

        // Specific wait cause beats generic older-gate message.
        assert_eq!(
            report.wait_causes[0].cause,
            "Whole-builder drain (no budget contract)"
        );
        assert_eq!(report.wait_causes[0].admissions, 3);
        assert_eq!(report.wait_causes[0].total_wait_minutes, 18.0);
        assert_eq!(report.wait_causes[1].cause, "Same-repo / build dir lock");

        // agent-1 flagged as thrashing (3 fails in a row), agent-2 flagged for hung exit 124.
        assert_eq!(report.stuck_agent_count, 2);
        assert_eq!(report.agents[0].agent_id, "agent-1");
        assert_eq!(report.agents[0].fail_streak, 3);
        assert!(report.agents[0]
            .stuck_reason
            .as_deref()
            .unwrap()
            .contains("Thrashing: 3 gate fails in a row"));
        assert_eq!(
            report.agents[0].paseo_app_url.as_deref(),
            Some("paseo://h/srv_1/agent/agent-1")
        );

        // Model rollup separates gemini-4-neon vs claude-sonnet.
        assert_eq!(report.models.len(), 2);
        assert_eq!(report.models[0].model, "gemini-4-neon");
        assert_eq!(report.models[0].pass_rate_pct, Some(0.0));
        assert_eq!(report.models[1].model, "claude-sonnet");
        assert_eq!(report.models[1].hung, 1);

        // coordinator flagged as unmeasured_offender (3/3 exclusive).
        let coord = report
            .projects
            .iter()
            .find(|p| p.project == "example/coordinator")
            .unwrap();
        assert!(coord.unmeasured_offender);

        // 2h timeline includes the 4 recent admissions and excludes the 5h-ago passing gate.
        assert_eq!(report.timeline.len(), 4);
    }

    #[test]
    fn recovered_hung_and_short_compile_loops_do_not_false_alarm() {
        let mut events = Vec::new();
        // Agent A: hit exit 124 (hung) earlier, then passed its latest gate -> recovered, not stuck.
        events.extend(gate_events(GateSpec {
            owner: "rec-hung",
            project: "example/order-up",
            lane: "ordinary",
            agent: Some("agent-recovered-hung"),
            queued_ago_min: 40.0,
            wait_min: 0.0,
            run_min: 5.0,
            exit: Some(124),
            reasons: &[],
        }));
        events.extend(gate_events(GateSpec {
            owner: "rec-ok",
            project: "example/order-up",
            lane: "ordinary",
            agent: Some("agent-recovered-hung"),
            queued_ago_min: 10.0,
            wait_min: 0.0,
            run_min: 2.0,
            exit: Some(0),
            reasons: &[],
        }));

        // Agent B: 3 fast (<15s) incremental compile fails -> not thrashing yet.
        for i in 0..3 {
            let owner = format!("fast-compile-{i}");
            events.extend(gate_events(GateSpec {
                owner: &owner,
                project: "example/coordinator",
                lane: "ordinary",
                agent: Some("agent-fast-compile"),
                queued_ago_min: 15.0 - (i as f64) * 2.0,
                wait_min: 0.0,
                run_min: 0.05, // 3s
                exit: Some(101),
                reasons: &[],
            }));
        }

        // Agent C: 5 fast (<15s) fails in a row -> still caught as thrashing at 5.
        for i in 0..5 {
            let owner = format!("fast-loop-{i}");
            events.extend(gate_events(GateSpec {
                owner: &owner,
                project: "example/coordinator",
                lane: "ordinary",
                agent: Some("agent-fast-loop"),
                queued_ago_min: 20.0 - (i as f64) * 2.0,
                wait_min: 0.0,
                run_min: 0.05, // 3s
                exit: Some(101),
                reasons: &[],
            }));
        }

        let agents = vec![
            PaseoAgent {
                id: "agent-recovered-hung".into(),
                title: Some("Recovered from hung test".into()),
                status: "idle".into(),
                last_activity_at: Some(NOW - 300.0),
                ..PaseoAgent::default()
            },
            PaseoAgent {
                id: "agent-fast-compile".into(),
                title: Some("Normal compile loop".into()),
                status: "idle".into(),
                last_activity_at: Some(NOW - 60.0),
                ..PaseoAgent::default()
            },
            PaseoAgent {
                id: "agent-fast-loop".into(),
                title: Some("Stuck fast loop".into()),
                status: "running".into(),
                last_activity_at: Some(NOW - 30.0),
                ..PaseoAgent::default()
            },
        ];

        let report = build(&events, &Ledger::default(), &agents, NOW, 24, None, None);

        let recovered = report
            .agents
            .iter()
            .find(|a| a.agent_id == "agent-recovered-hung")
            .unwrap();
        assert_eq!(recovered.hung, 1);
        assert_eq!(recovered.fail_streak, 0);
        assert_eq!(recovered.stuck_reason, None);

        let fast_compile = report
            .agents
            .iter()
            .find(|a| a.agent_id == "agent-fast-compile")
            .unwrap();
        assert_eq!(fast_compile.fail_streak, 3);
        assert_eq!(fast_compile.stuck_reason, None);

        let fast_loop = report
            .agents
            .iter()
            .find(|a| a.agent_id == "agent-fast-loop")
            .unwrap();
        assert_eq!(fast_loop.fail_streak, 5);
        assert_eq!(
            fast_loop.stuck_reason.as_deref(),
            Some("Thrashing: 5 gate fails in a row")
        );
    }

    #[test]
    fn normalize_window_hours_clamps_to_supported_buckets() {
        assert_eq!(normalize_window_hours(None), 48);
        assert_eq!(normalize_window_hours(Some(1)), 24);
        assert_eq!(normalize_window_hours(Some(24)), 24);
        assert_eq!(normalize_window_hours(Some(48)), 48);
        assert_eq!(normalize_window_hours(Some(168)), 168);
        assert_eq!(normalize_window_hours(Some(9999)), 168);
    }

    #[test]
    fn witness_detects_long_coding_turn_high_rework_utf8_id_and_suppresses_parked_finished() {
        let mut events = Vec::new();
        // High rework agent (3 fails, 1 pass at the end -> streak=0, but failed >= 3 && passed < failed).
        for (i, exit) in [(0, 1), (1, 1), (2, 1), (3, 0)] {
            let owner = format!("rw-{i}");
            events.extend(gate_events(GateSpec {
                owner: &owner,
                project: "acme/app",
                lane: "ordinary",
                agent: Some("agent-rework"),
                queued_ago_min: 40.0 - (i as f64) * 5.0,
                wait_min: 0.5,
                run_min: 1.0,
                exit: Some(exit),
                reasons: &[],
            }));
        }
        // Archived agent with heavy historical failures must NOT inflate stuck_agent_count.
        for i in 0..5 {
            let owner = format!("arch-{i}");
            events.extend(gate_events(GateSpec {
                owner: &owner,
                project: "acme/app",
                lane: "ordinary",
                agent: Some("agent-archived"),
                queued_ago_min: 120.0 - (i as f64) * 5.0,
                wait_min: 1.0,
                run_min: 1.0,
                exit: Some(1),
                reasons: &[],
            }));
        }

        let agents = vec![
            // Live active rework agent (referenced by rw-* gates above).
            PaseoAgent {
                id: "agent-rework".into(),
                title: Some("Active rework thread".into()),
                status: "running".into(),
                last_activity_at: Some(NOW - 60.0),
                ..PaseoAgent::default()
            },
            // Archived thread with 5 past failures -> historical only, never flagged as stuck.
            PaseoAgent {
                id: "agent-archived".into(),
                title: Some("Old completed thread".into()),
                status: "idle".into(),
                archived: true,
                last_activity_at: Some(NOW - 7200.0),
                ..PaseoAgent::default()
            },
            // Ended and closed threads also never inflate stuck_agent_count.
            PaseoAgent {
                id: "agent-ended".into(),
                title: Some("Ended thread".into()),
                status: "ended".into(),
                requires_attention: true,
                last_activity_at: Some(NOW - 3600.0),
                ..PaseoAgent::default()
            },
            PaseoAgent {
                id: "agent-closed".into(),
                title: Some("Closed thread".into()),
                status: "closed".into(),
                requires_attention: true,
                last_activity_at: Some(NOW - 3600.0),
                ..PaseoAgent::default()
            },
            // Long coding turn (35m) with no active gate -> flagged.
            PaseoAgent {
                id: "agent-long".into(),
                title: Some("Deep refactor".into()),
                status: "running".into(),
                last_activity_at: Some(NOW - 35.0 * 60.0),
                ..PaseoAgent::default()
            },
            // Idle finished agent parked on a live gate -> suppressed (not stuck).
            PaseoAgent {
                id: "agent-parked".into(),
                title: Some("Waiting on gate".into()),
                status: "idle".into(),
                requires_attention: true,
                attention_reason: Some(" finished ".into()),
                last_activity_at: Some(NOW - 10.0 * 60.0),
                ..PaseoAgent::default()
            },
            // Multi-byte UTF-8 agent ID without title + whitespace attention_reason -> no panic & clean fallback.
            PaseoAgent {
                id: "éééééééééé".into(),
                title: None,
                status: "idle".into(),
                requires_attention: true,
                attention_reason: Some("   ".into()),
                ..PaseoAgent::default()
            },
        ];
        let ledger = Ledger {
            claims: vec![Entry {
                file: "claim-parked.json".into(),
                record: Record {
                    owner: Some("live-parked".into()),
                    paseo_agent: Some("agent-parked".into()),
                    ..Record::default()
                },
            }],
            tickets: vec![],
            unreadable: vec![],
        };

        let report = build(&events, &ledger, &agents, NOW, 24, None, None);
        let long = report
            .agents
            .iter()
            .find(|a| a.agent_id == "agent-long")
            .unwrap();
        assert_eq!(long.stuck_reason.as_deref(), Some("Long coding turn (35m)"));

        let rework = report
            .agents
            .iter()
            .find(|a| a.agent_id == "agent-rework")
            .unwrap();
        assert_eq!(rework.fail_streak, 0);
        assert_eq!(
            rework.stuck_reason.as_deref(),
            Some("High rework (3 fails / 4 gates)")
        );

        let parked = report
            .agents
            .iter()
            .find(|a| a.agent_id == "agent-parked")
            .unwrap();
        assert!(!parked.requires_attention);
        assert_eq!(parked.stuck_reason, None);

        let utf8 = report
            .agents
            .iter()
            .find(|a| a.agent_id == "éééééééééé")
            .unwrap();
        assert_eq!(utf8.title, "agent éééééééé");
        assert_eq!(utf8.stuck_reason.as_deref(), Some("Waiting on you"));

        let archived = report
            .agents
            .iter()
            .find(|a| a.agent_id == "agent-archived")
            .unwrap();
        assert_eq!(archived.status, "archived");
        assert_eq!(archived.stuck_reason, None);
        // Only the 3 live stuck agents count (long, rework, utf8); archived & parked are excluded.
        assert_eq!(report.stuck_agent_count, 3);
        // Live stuck agents rank strictly ahead of archived historical threads.
        let archived_idx = report
            .agents
            .iter()
            .position(|a| a.agent_id == "agent-archived")
            .unwrap();
        let long_idx = report
            .agents
            .iter()
            .position(|a| a.agent_id == "agent-long")
            .unwrap();
        assert!(long_idx < archived_idx);
    }

    #[test]
    fn idle_finished_agent_without_active_gate_does_not_inflate_stuck_count() {
        let agents = vec![
            PaseoAgent {
                id: "agent-finished-chat".into(),
                title: Some("Completed chat".into()),
                status: "idle".into(),
                requires_attention: true,
                attention_reason: Some(" finished ".into()),
                last_activity_at: Some(NOW - 300.0),
                ..PaseoAgent::default()
            },
            PaseoAgent {
                id: "agent-permission".into(),
                title: Some("Needs approval".into()),
                status: "idle".into(),
                requires_attention: true,
                attention_reason: Some("permission".into()),
                last_activity_at: Some(NOW - 300.0),
                ..PaseoAgent::default()
            },
        ];
        let report = build(&[], &Ledger::default(), &agents, NOW, 24, None, None);
        let finished = report
            .agents
            .iter()
            .find(|a| a.agent_id == "agent-finished-chat")
            .unwrap();
        assert_eq!(finished.stuck_reason, None);
        let perm = report
            .agents
            .iter()
            .find(|a| a.agent_id == "agent-permission")
            .unwrap();
        assert_eq!(perm.stuck_reason.as_deref(), Some("Waiting: permission"));
        assert_eq!(report.stuck_agent_count, 1);
    }

    #[test]
    fn closed_and_ended_agents_without_gates_are_excluded_from_health_rows() {
        let agents = vec![
            PaseoAgent {
                id: "closed-stale".into(),
                title: Some("Closed chat".into()),
                status: "closed".into(),
                requires_attention: true,
                attention_reason: Some("finished".into()),
                ..PaseoAgent::default()
            },
            PaseoAgent {
                id: "ended-stale".into(),
                title: Some("Ended chat".into()),
                status: "ended".into(),
                requires_attention: true,
                attention_reason: Some("error".into()),
                ..PaseoAgent::default()
            },
            PaseoAgent {
                id: "live-running".into(),
                title: Some("Active chat".into()),
                status: "running".into(),
                ..PaseoAgent::default()
            },
        ];
        let report = build(&[], &Ledger::default(), &agents, NOW, 24, None, None);
        assert_eq!(report.agents.len(), 1);
        assert_eq!(report.agents[0].agent_id, "live-running");
        assert!(!report.agents[0].requires_attention);
    }

    #[test]
    fn finished_run_workers_with_and_without_historical_gates_never_trigger_attention_or_stuck() {
        let events = vec![
            Event {
                event: "queued".into(),
                at: NOW - 1200.0,
                owner: Some("gate-hist-1".into()),
                project: Some("tee8z/order-up".into()),
                paseo_agent: Some("worker-with-history".into()),
                ..Event::default()
            },
            Event {
                event: "admitted".into(),
                at: NOW - 1190.0,
                owner: Some("gate-hist-1".into()),
                ..Event::default()
            },
            Event {
                event: "finished".into(),
                at: NOW - 1000.0,
                owner: Some("gate-hist-1".into()),
                exit: Some(0),
                ..Event::default()
            },
        ];
        let agents = vec![
            PaseoAgent {
                id: "worker-no-gate-run".into(),
                title: Some("Run worker done".into()),
                status: "idle".into(),
                requires_attention: true,
                attention_reason: Some("finished".into()),
                kitchen_run: Some("run-1".into()),
                ..PaseoAgent::default()
            },
            PaseoAgent {
                id: "worker-no-gate-role-blank".into(),
                title: Some("Role worker done".into()),
                status: "idle".into(),
                requires_attention: true,
                attention_reason: Some("   ".into()),
                order_up_role: Some("review".into()),
                ..PaseoAgent::default()
            },
            PaseoAgent {
                id: "worker-with-history".into(),
                title: Some("Historical gate worker done".into()),
                status: "idle".into(),
                requires_attention: true,
                attention_reason: None,
                kitchen_run: Some("run-2".into()),
                ..PaseoAgent::default()
            },
            PaseoAgent {
                id: "worker-permission".into(),
                title: Some("Worker waiting on permission".into()),
                status: "idle".into(),
                requires_attention: true,
                attention_reason: Some("permission".into()),
                kitchen_run: Some("run-3".into()),
                ..PaseoAgent::default()
            },
        ];
        let report = build(&events, &Ledger::default(), &agents, NOW, 24, None, None);
        assert!(report.agents.iter().all(
            |a| a.agent_id != "worker-no-gate-run" && a.agent_id != "worker-no-gate-role-blank"
        ));
        let hist = report
            .agents
            .iter()
            .find(|a| a.agent_id == "worker-with-history")
            .expect("historical gate worker remains in gate history");
        assert!(!hist.requires_attention);
        assert_eq!(hist.attention_reason, None);
        assert_eq!(hist.stuck_reason, None);
        let perm = report
            .agents
            .iter()
            .find(|a| a.agent_id == "worker-permission")
            .expect("permission-blocked run worker stays surfaced");
        assert!(perm.requires_attention);
        assert_eq!(perm.stuck_reason.as_deref(), Some("Waiting: permission"));
        assert_eq!(report.stuck_agent_count, 1);
    }
}
