//! The board: builder as one box, its lanes, and the queue behind them.
//!
//! This module only arranges what the ledger and the history say. It does not decide
//! admission; the waiter records its own reason, and the queue order is `slots.turn`.

use crate::source::{
    is_safe_path_segment, paseo_base_url, Entry, Event, Host, Ledger, PaseoAgent, Record,
    ServiceMemory,
};
use crate::units::UnitInfo;
use order_up_core::capacity::{CapacityVerdict, CapacityView};
use serde::Serialize;
use serde_json::Value;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::Path;

/// Shared-lane limits from `order-up-gate::slots` (`SHARED_MAX_GB`, `SHARED_MAX_JOBS`,
/// `MAX_GATES`, `SHARED_RESERVE_GB`). The board shows them; admission enforces them.
pub const SHARED_MAX_GB: u64 = 18;
pub const SHARED_MAX_JOBS: u64 = 18;
pub const MAX_GATES: usize = 3;
pub const SHARED_RESERVE_GB: u64 = 13;
pub const GENERIC_OLDER_WAIT: &str = "An older gate request is waiting for capacity";
/// Two admissions by one caller are phases of one piece of work when the next one queues
/// less than this long after the previous one ends.
const PHASE_GAP_SECONDS: f64 = 15.0 * 60.0;
const RECENT_LIMIT: usize = 8;
const PHASE_LIMIT: usize = 12;
const TITLE_LIMIT: usize = 80;

#[derive(Debug, Clone, Copy, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum PhaseState {
    Done,
    Failed,
    Stopped,
    Running,
    Waiting,
}

/// Andon signal for a unit of work or station, matching order up's `flow-view.ts` vocabulary.
/// Priority order: Stopped > Decision > Moving > Waiting > Idle.
#[derive(Debug, Clone, Copy, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum SignalState {
    Stopped,
    Decision,
    Moving,
    Waiting,
    Idle,
}

impl SignalState {
    pub fn rank(self) -> u8 {
        match self {
            SignalState::Stopped => 0,
            SignalState::Decision => 1,
            SignalState::Moving => 2,
            SignalState::Waiting => 3,
            SignalState::Idle => 4,
        }
    }
}

#[derive(Debug, Clone, Serialize, PartialEq)]
pub struct Phase {
    pub title: String,
    pub state: PhaseState,
    /// Minutes spent waiting in the gate queue before admission, when known.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub queued_minutes: Option<f64>,
    /// Minutes spent running after admission (or elapsed if currently running).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ran_minutes: Option<f64>,
}

/// One Paseo agent working on a unit of work.
#[derive(Debug, Clone, Serialize, PartialEq)]
pub struct WorkAgent {
    pub id: String,
    pub provider: Option<String>,
    pub model: Option<String>,
    pub role: Option<String>,
    pub status: String,
    pub requires_attention: bool,
    pub attention_reason: Option<String>,
    pub kitchen_run: Option<String>,
    pub activity_minutes: Option<f64>,
    pub paseo_url: Option<String>,
    pub paseo_app_url: Option<String>,
}

/// One unit of work (Kanban card) moving across the builder's stations:
/// `coding` (bench) -> `queued` (FIFO gate queue) -> `verifying` (gate pool).
#[derive(Debug, Clone, Serialize, PartialEq)]
pub struct WorkUnit {
    pub key: String,
    pub issue_ref: Option<String>,
    pub project: Option<String>,
    pub title: String,
    pub place: Option<String>,
    pub station: String,
    pub signal: SignalState,
    pub attention_reason: Option<String>,
    pub kitchen_run: Option<String>,
    pub minutes: Option<f64>,
    pub agents: Vec<WorkAgent>,
    pub gate_lane: Option<String>,
    pub queue_position: Option<usize>,
    pub wait_reason: Option<String>,
    pub phases: Vec<Phase>,
    pub paseo_url: Option<String>,
    pub paseo_app_url: Option<String>,
}

/// Live state for a running gate claim.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct RunningGateItem {
    /// Minutes since admission.
    pub minutes: Option<f64>,
    /// Minutes waited in queue before admission.
    pub queued_minutes: Option<f64>,
    /// Live memory use of the owner and its bound units.
    pub memory_gb: Option<f64>,
}

/// Queue state for a waiting gate ticket.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct WaitingGateItem {
    /// Minutes since it queued (also serialized as `queued_minutes`).
    pub minutes: Option<f64>,
    /// The waiter's latest recorded reason.
    pub reason: Option<String>,
    /// 1-based FIFO admission queue position.
    pub queue_position: Option<usize>,
    /// Concise, non-contradictory explanation ready for web and Paseo displays.
    pub display_reason: Option<String>,
}

/// Lifecycle state for one gate [`Item`], separating running-only and waiting-only fields.
///
/// Serializes flat into the parent [`Item`] JSON object with the exact 7 legacy keys
/// (`minutes`, `queued_minutes`, `memory_gb`, `reason`, `queue_position`,
/// `display_reason`, `was_running`) for full board UI/SSE wire compatibility.
#[derive(Debug, Clone, PartialEq)]
pub enum GateItemState {
    Running(RunningGateItem),
    Waiting(WaitingGateItem),
}

impl GateItemState {
    pub fn is_running(&self) -> bool {
        matches!(self, Self::Running(_))
    }

    pub fn minutes(&self) -> Option<f64> {
        match self {
            Self::Running(r) => r.minutes,
            Self::Waiting(w) => w.minutes,
        }
    }

    pub fn queued_minutes(&self) -> Option<f64> {
        match self {
            Self::Running(r) => r.queued_minutes,
            Self::Waiting(w) => w.minutes,
        }
    }

    pub fn memory_gb(&self) -> Option<f64> {
        match self {
            Self::Running(r) => r.memory_gb,
            Self::Waiting(_) => None,
        }
    }

    pub fn reason(&self) -> Option<&str> {
        match self {
            Self::Running(_) => None,
            Self::Waiting(w) => w.reason.as_deref(),
        }
    }

    pub fn queue_position(&self) -> Option<usize> {
        match self {
            Self::Running(_) => None,
            Self::Waiting(w) => w.queue_position,
        }
    }

    pub fn display_reason(&self) -> Option<&str> {
        match self {
            Self::Running(_) => None,
            Self::Waiting(w) => w.display_reason.as_deref(),
        }
    }

    pub fn as_running_mut(&mut self) -> Option<&mut RunningGateItem> {
        match self {
            Self::Running(r) => Some(r),
            Self::Waiting(_) => None,
        }
    }

    pub fn as_waiting_mut(&mut self) -> Option<&mut WaitingGateItem> {
        match self {
            Self::Running(_) => None,
            Self::Waiting(w) => Some(w),
        }
    }
}

impl Serialize for GateItemState {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        use serde::ser::SerializeStruct;
        let mut s = serializer.serialize_struct("GateItemState", 7)?;
        match self {
            Self::Running(r) => {
                s.serialize_field("minutes", &r.minutes)?;
                s.serialize_field("queued_minutes", &r.queued_minutes)?;
                s.serialize_field("memory_gb", &r.memory_gb)?;
                s.serialize_field("reason", &None::<&str>)?;
                s.serialize_field("queue_position", &None::<usize>)?;
                s.serialize_field("display_reason", &None::<&str>)?;
                s.serialize_field("was_running", &true)?;
            }
            Self::Waiting(w) => {
                s.serialize_field("minutes", &w.minutes)?;
                s.serialize_field("queued_minutes", &w.minutes)?;
                s.serialize_field("memory_gb", &None::<f64>)?;
                s.serialize_field("reason", &w.reason)?;
                s.serialize_field("queue_position", &w.queue_position)?;
                s.serialize_field("display_reason", &w.display_reason)?;
                s.serialize_field("was_running", &false)?;
            }
        }
        s.end()
    }
}

/// One gate, running or waiting.
#[derive(Debug, Clone, Serialize, PartialEq)]
pub struct Item {
    pub project: String,
    /// `exclusive`, `ordinary` or `background`. A record without a lane is exclusive, as in `slots.py`.
    pub lane: String,
    pub class: Option<String>,
    pub priority: i64,
    pub budget_gb: Option<f64>,
    pub jobs: Option<u64>,
    pub title: String,
    pub command: Option<String>,
    /// The branch, else the last part of the working directory.
    pub place: Option<String>,
    pub caller: Option<String>,
    pub agent: Option<String>,
    pub agent_title: Option<String>,
    pub agent_provider: Option<String>,
    pub agent_model: Option<String>,
    pub issue_ref: Option<String>,
    pub paseo_url: Option<String>,
    pub paseo_app_url: Option<String>,
    pub signal: SignalState,
    pub attention_reason: Option<String>,
    pub run: Option<String>,
    pub owner: Option<String>,
    #[serde(flatten)]
    pub state: GateItemState,
    /// The owner unit is no longer active; lab-gate removes the record at the next admission.
    pub stale: bool,
    /// The caller's admissions in this piece of work, when it has more than one.
    pub phases: Vec<Phase>,
}

impl Item {
    pub fn is_running(&self) -> bool {
        self.state.is_running()
    }

    pub fn minutes(&self) -> Option<f64> {
        self.state.minutes()
    }

    pub fn queued_minutes(&self) -> Option<f64> {
        self.state.queued_minutes()
    }

    pub fn memory_gb(&self) -> Option<f64> {
        self.state.memory_gb()
    }

    pub fn reason(&self) -> Option<&str> {
        self.state.reason()
    }

    pub fn queue_position(&self) -> Option<usize> {
        self.state.queue_position()
    }

    pub fn display_reason(&self) -> Option<&str> {
        self.state.display_reason()
    }
}

#[derive(Debug, Clone, Serialize, PartialEq)]
pub struct Finished {
    pub project: String,
    pub title: String,
    pub outcome: String,
    pub ok: bool,
    pub queued_minutes: Option<f64>,
    pub ran_minutes: Option<f64>,
    pub ago_minutes: f64,
    pub lane: Option<String>,
    pub run: Option<String>,
    pub paseo_agent: Option<String>,
    pub paseo_url: Option<String>,
    pub paseo_app_url: Option<String>,
}

#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
pub struct RepeatFailure {
    pub project: String,
    pub count: usize,
}

/// Live agent-level witness alert (thrashing repeat gate failures, hung exit-124 gate,
/// or a long silent coding turn without submitting a gate), streamed over SSE so
/// operators catch silent loops directly on Now and Builder.
#[derive(Debug, Clone, Serialize, PartialEq)]
pub struct WitnessAlert {
    /// `"thrashing"`, `"hung"`, or `"long_turn"`.
    pub kind: String,
    pub agent_id: String,
    pub title: String,
    pub project: Option<String>,
    pub model: Option<String>,
    pub fail_streak: usize,
    pub minutes: Option<f64>,
    pub summary: String,
    pub paseo_url: Option<String>,
    pub paseo_app_url: Option<String>,
}

#[derive(Debug, Clone, Serialize, PartialEq)]
#[serde(tag = "mode", rename_all = "snake_case")]
pub enum Layout {
    /// One gate holds the whole builder.
    Exclusive { items: Vec<Item> },
    /// Measured gates share a bounded part of the builder, in slots.
    Shared {
        slots: Vec<Option<Item>>,
        used_gb: f64,
        used_jobs: u64,
        limit_gb: u64,
        limit_jobs: u64,
    },
}

impl Layout {
    fn is_empty(&self) -> bool {
        matches!(self, Self::Shared { slots, .. } if slots.is_empty())
    }
}

#[derive(Debug, Clone, Serialize, PartialEq)]
pub struct Board {
    pub now: f64,
    pub cores: u64,
    pub mem_total_gb: u64,
    pub pool_gb: u64,
    pub pool_jobs: u64,
    pub running_count: usize,
    pub waiting_count: usize,
    pub coding_count: usize,
    pub attention_count: usize,
    pub error_count: usize,
    pub coding_signal: SignalState,
    pub gate_signal: SignalState,
    pub gate_full: bool,
    pub gate_blocked: bool,
    pub next_wait_summary: Option<String>,
    pub queue_oldest_minutes: Option<f64>,
    pub recent_median_wait_minutes: Option<f64>,
    pub recent_median_run_minutes: Option<f64>,
    pub paseo_url: Option<String>,
    pub paseo_server_id: Option<String>,
    pub paseo_memory_gb: Option<f64>,
    pub paseo_memory_max_gb: Option<f64>,
    pub agents_memory_gb: Option<f64>,
    pub agents_memory_max_gb: Option<f64>,
    pub coding: Vec<WorkUnit>,
    pub work_units: Vec<WorkUnit>,
    #[serde(skip_serializing_if = "Layout::is_empty")]
    pub layout: Layout,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub remote: Option<order_up_core::builder::RemoteBuilder>,
    pub waiting: Vec<Item>,
    /// Records whose owner unit has stopped. `slots.py` treats them as gone and removes them
    /// at the next admission, so they neither run nor wait.
    pub stale: Vec<Item>,
    pub recent: Vec<Finished>,
    pub repeat_failures: Vec<RepeatFailure>,
    pub witness_alerts: Vec<WitnessAlert>,
    pub unreadable: usize,
    /// Shared capacity view when supplied by a remote backend (e.g. Kubernetes).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub capacity: Option<CapacityView>,
}

/// What the live systems say about the gates and agents on the builder.
#[derive(Debug, Clone, Default)]
pub struct Live {
    pub states: HashMap<String, UnitInfo>,
    /// GiB in use per owner unit, for running gates.
    pub memory_gb: HashMap<String, f64>,
    /// Non-internal Paseo agents read from `~/.paseo/agents`.
    pub agents: Vec<PaseoAgent>,
    /// Optional Paseo web base URL (e.g. `https://paseo.example.test`) for deep links.
    pub paseo_url: Option<String>,
    /// Paseo host ID from `~/.paseo/server-id` for deep links.
    pub paseo_server_id: Option<String>,
    /// Live memory use of `paseo.service`.
    pub paseo_memory: Option<ServiceMemory>,
    /// Live memory use of `paseo-agents.slice` (where coding agent shells run).
    pub agents_memory: Option<ServiceMemory>,
    /// Optional shared capacity view from a remote backend; overrides host sizing when present.
    pub capacity: Option<CapacityView>,
}

pub fn paseo_thread_url(
    base: Option<&str>,
    server_id: Option<&str>,
    agent_id: &str,
) -> Option<String> {
    let base = paseo_base_url(base?)?;
    let server_id = server_id?;
    if !is_safe_path_segment(server_id, 64) || !is_safe_path_segment(agent_id, 128) {
        return None;
    }
    Some(format!("{base}/h/{server_id}/agent/{agent_id}"))
}

/// Native Paseo desktop/mobile app deep link (`paseo://h/<server-id>/agent/<agent-id>`),
/// matching `@getpaseo/protocol`'s `buildAgentDeepLink`.
pub fn paseo_app_deep_link(server_id: Option<&str>, agent_id: &str) -> Option<String> {
    let server_id = server_id?;
    if !is_safe_path_segment(server_id, 64) || !is_safe_path_segment(agent_id, 128) {
        return None;
    }
    Some(format!("paseo://h/{server_id}/agent/{agent_id}"))
}

pub fn build(
    ledger: &Ledger,
    events: &[Event],
    live: &Live,
    host: Host,
    default_priority: i64,
    now: f64,
) -> Board {
    let history = History::new(events, ledger);
    let agent_map: HashMap<&str, &PaseoAgent> = live
        .agents
        .iter()
        .map(|agent| (agent.id.as_str(), agent))
        .collect();
    let base_url = live.paseo_url.as_deref();
    let server_id = live.paseo_server_id.as_deref();

    let decorate = |entry: &Entry, running: bool| {
        let mut item = item(&entry.record, default_priority, now, running);
        if let Some(owner) = &entry.record.owner {
            item.stale = live.states.get(owner).is_some_and(|state| !state.active);
            match &mut item.state {
                GateItemState::Running(run_state) => {
                    run_state.memory_gb = live.memory_gb.get(owner).copied();
                    if run_state.queued_minutes.is_none() {
                        run_state.queued_minutes =
                            history.queued_minutes_for_owner(owner, entry.record.admitted_at);
                    }
                }
                GateItemState::Waiting(wait_state) => {
                    wait_state.reason = history
                        .reasons
                        .get(owner.as_str())
                        .map(|reason| reason.to_string());
                }
            }
            item.phases = history.phases(owner, &entry.record, now);
        }
        if let Some(agent_id) = item.agent.as_deref() {
            item.paseo_url = paseo_thread_url(base_url, server_id, agent_id);
            item.paseo_app_url = paseo_app_deep_link(server_id, agent_id);
            if let Some(agent) = agent_map.get(agent_id) {
                item.agent_title = agent
                    .order_up_title
                    .clone()
                    .or_else(|| agent.title.clone())
                    .map(|text| clip(&text, TITLE_LIMIT));
                item.agent_provider = agent.provider.clone();
                item.agent_model = agent.model.clone().or_else(|| agent.provider.clone());
                item.issue_ref = agent.workstream.clone();
            }
        }
        item
    };
    let mut stale = Vec::new();

    let mut claims: Vec<&Entry> = ledger.claims.iter().collect();
    claims.sort_by(|a, b| {
        a.record
            .admitted_at
            .unwrap_or(f64::MAX)
            .total_cmp(&b.record.admitted_at.unwrap_or(f64::MAX))
    });
    let (mut running, stopped): (Vec<Item>, Vec<Item>) = claims
        .iter()
        .map(|entry| decorate(entry, true))
        .partition(|item| !item.stale);
    stale.extend(stopped);

    let mut tickets: Vec<&Entry> = ledger.tickets.iter().collect();
    tickets.sort_by(|a, b| {
        b.record
            .priority
            .unwrap_or(default_priority)
            .cmp(&a.record.priority.unwrap_or(default_priority))
            .then_with(|| a.order().cmp(&b.order()))
            .then_with(|| a.file.as_str().cmp(b.file.as_str()))
    });
    let (mut waiting, stopped): (Vec<Item>, Vec<Item>) = tickets
        .iter()
        .map(|entry| decorate(entry, false))
        .partition(|item| !item.stale);
    stale.extend(stopped);

    let work_units = build_work_units(&running, &waiting, live, &history, now);
    // Propagate unit-level Andon signals (including multi-agent workstreams) back to the
    // rendered gate items so attention/error states remain visible in Verification and Queue.
    let unit_by_agent: HashMap<&str, &WorkUnit> = work_units
        .iter()
        .flat_map(|unit| {
            unit.agents
                .iter()
                .map(move |agent| (agent.id.as_str(), unit))
        })
        .collect();
    for item in running.iter_mut().chain(waiting.iter_mut()) {
        if let Some(unit) = item
            .agent
            .as_deref()
            .and_then(|id| unit_by_agent.get(id))
            .copied()
        {
            item.signal = unit.signal;
            item.attention_reason = unit.attention_reason.clone();
            if item.paseo_url.is_none() {
                item.paseo_url = unit.paseo_url.clone();
            }
            if item.paseo_app_url.is_none() {
                item.paseo_app_url = unit.paseo_app_url.clone();
            }
        }
    }

    let gate_agent_ids: HashSet<&str> = running
        .iter()
        .chain(waiting.iter())
        .filter_map(|item| item.agent.as_deref())
        .collect();
    let mut coding: Vec<WorkUnit> = work_units
        .iter()
        .filter(|unit| unit.station == "coding")
        .cloned()
        .collect();
    // Dual-station visibility: if a workstream has a gate running/waiting AND a separate
    // active/attention/error agent not driving that gate, keep that companion agent visible
    // on the Kitchen Brigade too.
    for unit in &work_units {
        if unit.station == "coding" || unit.agents.len() <= 1 {
            continue;
        }
        let companions: Vec<WorkAgent> = unit
            .agents
            .iter()
            .filter(|agent| {
                !gate_agent_ids.contains(agent.id.as_str())
                    && (agent.status == "running"
                        || agent.status == "error"
                        || agent.requires_attention)
            })
            .cloned()
            .collect();
        if companions.is_empty() {
            continue;
        }
        let signal = if companions.iter().any(|a| a.status == "error") {
            SignalState::Stopped
        } else if companions.iter().any(|a| a.requires_attention) {
            SignalState::Decision
        } else {
            SignalState::Moving
        };
        let attention_reason = companions
            .iter()
            .filter(|a| a.requires_attention)
            .find_map(|a| a.attention_reason.clone());
        let first = companions.first();
        coding.push(WorkUnit {
            key: format!("{}:bench", unit.key),
            issue_ref: unit.issue_ref.clone(),
            project: unit.project.clone(),
            title: unit.title.clone(),
            place: unit.place.clone(),
            station: "coding".to_string(),
            signal,
            attention_reason,
            kitchen_run: first
                .and_then(|a| a.kitchen_run.clone())
                .or_else(|| unit.kitchen_run.clone()),
            minutes: first.and_then(|a| a.activity_minutes).or(unit.minutes),
            paseo_url: first.and_then(|a| a.paseo_url.clone()),
            paseo_app_url: first.and_then(|a| a.paseo_app_url.clone()),
            agents: companions,
            gate_lane: None,
            queue_position: None,
            wait_reason: None,
            phases: Vec::new(),
        });
    }
    coding.sort_by(|a, b| {
        a.signal
            .rank()
            .cmp(&b.signal.rank())
            .then_with(|| {
                a.minutes
                    .unwrap_or(f64::MAX)
                    .total_cmp(&b.minutes.unwrap_or(f64::MAX))
            })
            .then_with(|| a.key.cmp(&b.key))
    });
    let coding_signal = station_signal(coding.iter().map(|unit| unit.signal));
    let attention_count = work_units
        .iter()
        .filter(|unit| unit.signal == SignalState::Decision)
        .count();
    let error_count = work_units
        .iter()
        .filter(|unit| unit.signal == SignalState::Stopped)
        .count();
    let queue_oldest_minutes = waiting
        .iter()
        .filter_map(|item| item.minutes())
        .reduce(f64::max);
    let witness_alerts =
        compute_witness_alerts(&history, live, &gate_agent_ids, now, base_url, server_id);

    let (
        cores,
        mem_total_gb,
        pool_gb,
        pool_jobs,
        running_count,
        waiting_count,
        layout,
        gate_full,
        gate_blocked,
        next_wait_summary,
        capacity,
    ) = if let Some(cap) = &live.capacity {
        let effective_verdict = cap.effective_verdict(now as i64);
        let cores = cap.limits.cpu_millis.map(|m| m.div_ceil(1000)).unwrap_or(0);
        let mem_total_gb = cap.limits.mem_mib.map(|m| m.div_ceil(1024)).unwrap_or(0);
        let pool_gb = mem_total_gb;
        let pool_jobs = u64::from(cap.limits.concurrent.or(cap.limits.pods).unwrap_or(0));
        let used_gb = cap.usage.mem_mib as f64 / 1024.0;
        let used_jobs = u64::from(
            cap.usage
                .running
                .saturating_add(cap.usage.pending)
                .saturating_add(cap.usage.reserved),
        );
        let running_count = cap.usage.running as usize;
        let waiting_count = cap.usage.pending as usize;
        let admissible = effective_verdict == CapacityVerdict::Available;
        let gate_full = !admissible;
        let gate_blocked = !admissible;
        let next_wait_summary = (!admissible).then(|| effective_verdict.describe());
        let slot_count = (pool_jobs as usize).min(MAX_GATES);
        let mut slots: Vec<Option<Item>> = running.into_iter().map(Some).collect();
        while slots.len() < slot_count {
            slots.push(None);
        }
        let layout = Layout::Shared {
            slots,
            used_gb,
            used_jobs,
            limit_gb: pool_gb,
            limit_jobs: pool_jobs,
        };
        let resolved = CapacityView {
            verdict: effective_verdict,
            ..cap.clone()
        };
        (
            cores,
            mem_total_gb,
            pool_gb,
            pool_jobs,
            running_count,
            waiting_count,
            layout,
            gate_full,
            gate_blocked,
            next_wait_summary,
            Some(resolved),
        )
    } else {
        let (pool_gb, pool_jobs) = host.pool();
        let running_count = running.len();
        let (layout, gate_full, gate_blocked, next_wait_summary) =
            build_layout(running, &waiting, host);
        (
            host.cores,
            host.mem_total_gb,
            pool_gb,
            pool_jobs,
            running_count,
            waiting.len(),
            layout,
            gate_full,
            gate_blocked,
            next_wait_summary,
            None,
        )
    };
    annotate_waiting_queue(&mut waiting, gate_blocked, next_wait_summary.as_deref());
    let gate_signal = if running_count > 0 {
        let verifying_signal = station_signal(
            work_units
                .iter()
                .filter(|unit| unit.station == "verifying")
                .map(|unit| unit.signal),
        );
        if verifying_signal == SignalState::Idle {
            SignalState::Moving
        } else {
            verifying_signal
        }
    } else {
        SignalState::Idle
    };
    let recent = history.recent(now, base_url, server_id);
    let recent_median_wait_minutes =
        median_minutes(recent.iter().filter_map(|item| item.queued_minutes));
    let recent_median_run_minutes =
        median_minutes(recent.iter().filter_map(|item| item.ran_minutes));
    let repeat_failures = compute_repeat_failures(&recent);
    Board {
        now,
        cores,
        mem_total_gb,
        pool_gb,
        pool_jobs,
        running_count,
        waiting_count,
        coding_count: coding.len(),
        attention_count,
        error_count,
        coding_signal,
        gate_signal,
        gate_full,
        gate_blocked,
        next_wait_summary,
        queue_oldest_minutes,
        recent_median_wait_minutes,
        recent_median_run_minutes,
        paseo_url: live.paseo_url.as_deref().and_then(paseo_base_url),
        paseo_server_id: live
            .paseo_server_id
            .as_deref()
            .filter(|id| is_safe_path_segment(id, 64))
            .map(str::to_string),
        paseo_memory_gb: live.paseo_memory.map(|mem| mem.used_gb),
        paseo_memory_max_gb: live.paseo_memory.and_then(|mem| mem.max_gb),
        agents_memory_gb: live.agents_memory.map(|mem| mem.used_gb),
        agents_memory_max_gb: live.agents_memory.and_then(|mem| mem.max_gb),
        coding,
        work_units,
        layout,
        waiting,
        stale,
        recent,
        repeat_failures,
        witness_alerts,
        unreadable: ledger.unreadable.len(),
        remote: None,
        capacity,
    }
}

fn is_generic_head_wait_reason(reason: &str) -> bool {
    let lower = reason.to_ascii_lowercase();
    reason == GENERIC_OLDER_WAIT
        || reason == "The capacity pool cannot fit this run now"
        || lower.contains("gate slot")
        || lower.contains("shared slot")
}

fn annotate_waiting_queue(
    waiting: &mut [Item],
    gate_blocked: bool,
    next_wait_summary: Option<&str>,
) {
    let head_is_exclusive = waiting.first().is_some_and(|item| item.lane == "exclusive");
    for (index, item) in waiting.iter_mut().enumerate() {
        let Some(wait) = item.state.as_waiting_mut() else {
            continue;
        };
        wait.queue_position = Some(index + 1);
        wait.display_reason = if index == 0 {
            if gate_blocked {
                match (wait.reason.as_deref(), next_wait_summary) {
                    (Some(reason), Some(summary)) if !is_generic_head_wait_reason(reason) => {
                        if reason.eq_ignore_ascii_case(summary) {
                            Some(summary.to_string())
                        } else {
                            Some(reason.to_string())
                        }
                    }
                    (_, Some(summary)) => Some(summary.to_string()),
                    (Some(reason), None) => Some(reason.to_string()),
                    (None, None) => None,
                }
            } else {
                wait.reason.clone()
            }
        } else {
            match wait.reason.as_deref() {
                Some(reason) if reason != GENERIC_OLDER_WAIT => Some(reason.to_string()),
                _ if head_is_exclusive => Some("Behind #1 (whole-builder gate)".to_string()),
                _ => Some("Behind #1 in admission order".to_string()),
            }
        };
    }
}

fn median_minutes(values: impl Iterator<Item = f64>) -> Option<f64> {
    let mut vals: Vec<f64> = values.filter(|v| v.is_finite() && *v >= 0.0).collect();
    if vals.is_empty() {
        return None;
    }
    vals.sort_by(f64::total_cmp);
    let mid = vals.len() / 2;
    let raw = if vals.len() % 2 == 1 {
        vals[mid]
    } else {
        (vals[mid - 1] + vals[mid]) / 2.0
    };
    Some((raw * 10.0).round() / 10.0)
}

fn compute_repeat_failures(recent: &[Finished]) -> Vec<RepeatFailure> {
    let mut counts: BTreeMap<&str, usize> = BTreeMap::new();
    for item in recent {
        if !item.ok {
            *counts.entry(item.project.as_str()).or_insert(0) += 1;
        }
    }
    let mut out: Vec<RepeatFailure> = counts
        .into_iter()
        .filter(|(_, count)| *count >= 2)
        .map(|(project, count)| RepeatFailure {
            project: project.to_string(),
            count,
        })
        .collect();
    out.sort_by(|a, b| {
        b.count
            .cmp(&a.count)
            .then_with(|| a.project.cmp(&b.project))
    });
    out
}

/// Minimum runtime (seconds) for a failed gate to count as a substantial failure
/// rather than a quick incremental compile/lint edit cycle (e.g. 1-3s `cargo clippy`).
pub(crate) const SUBSTANTIAL_FAIL_SECONDS: f64 = 15.0;
/// Consecutive substantial gate failures (`>= 15s` runtime, hung, or error) that flag thrashing.
pub(crate) const THRASH_SUBSTANTIAL_STREAK: usize = 3;
/// Consecutive gate failures (even if short `< 15s` compile iterations) that still flag thrashing.
pub(crate) const THRASH_FAST_STREAK: usize = 5;

/// Returns true when a trailing failure streak represents real thrashing rather than a brief
/// 3-4 step incremental compile/lint fix loop.
pub(crate) fn is_thrashing_streak(fail_streak: usize, substantial_fails: usize) -> bool {
    substantial_fails >= THRASH_SUBSTANTIAL_STREAK || fail_streak >= THRASH_FAST_STREAK
}

/// Detect live, non-archived Paseo agents that are silently thrashing (`>=3` substantial
/// consecutive gate failures or `>=5` consecutive failures including quick `<15s` compile loops
/// in the last 12h), hit an unrecovered hung gate timeout (`exit 124` in the last 2h),
/// or have been coding silently for `>=25m` with no active gate.
fn compute_witness_alerts(
    history: &History<'_>,
    live: &Live,
    gate_agent_ids: &HashSet<&str>,
    now: f64,
    base_url: Option<&str>,
    server_id: Option<&str>,
) -> Vec<WitnessAlert> {
    const THRASH_WINDOW_SECS: f64 = 12.0 * 3600.0;
    const HUNG_WINDOW_SECS: f64 = 2.0 * 3600.0;
    const LONG_TURN_MINUTES: f64 = 25.0;
    const MAX_WITNESS_ALERTS: usize = 8;

    let mut ended_by_agent: HashMap<&str, Vec<(&Admission<'_>, &Event)>> = HashMap::new();
    for admission in &history.admissions {
        let (Some(agent_id), Some(end)) = (admission.queued.paseo_agent.as_deref(), admission.end)
        else {
            continue;
        };
        if now - end.at <= THRASH_WINDOW_SECS && end.at <= now + 60.0 {
            ended_by_agent
                .entry(agent_id)
                .or_default()
                .push((admission, end));
        }
    }

    for rows in ended_by_agent.values_mut() {
        rows.sort_by(|(_, a), (_, b)| a.at.total_cmp(&b.at));
    }

    let mut alerts: Vec<(u8, WitnessAlert)> = Vec::new();
    for agent in &live.agents {
        if agent.archived || matches!(agent.status.as_str(), "archived" | "ended" | "closed") {
            continue;
        }
        let history_rows = ended_by_agent.get(agent.id.as_str());
        let mut fail_streak = 0usize;
        let mut substantial_fails = 0usize;
        let mut latest_hung_ago: Option<f64> = None;
        let mut latest_project: Option<String> = None;
        if let Some(rows) = history_rows {
            if let Some((last_adm, _)) = rows.last() {
                latest_project = last_adm.queued.project.clone();
            }
            for (adm, end) in rows.iter().rev() {
                let is_fail = matches!(
                    (end.event.as_str(), end.exit),
                    ("finished", Some(c)) if c != 0
                ) || end.event == "error";
                if is_fail {
                    fail_streak += 1;
                    let run_secs = adm.admitted_at.map(|at| (end.at - at).max(0.0));
                    let is_substantial = end.event == "error"
                        || end.exit == Some(124)
                        || run_secs.is_none_or(|secs| secs >= SUBSTANTIAL_FAIL_SECONDS);
                    if is_substantial {
                        substantial_fails += 1;
                    }
                    if latest_hung_ago.is_none()
                        && end.event == "finished"
                        && end.exit == Some(124)
                        && now - end.at <= HUNG_WINDOW_SECS
                    {
                        latest_hung_ago = Some(((now - end.at) / 60.0).max(0.0));
                    }
                } else if end.event == "finished" && end.exit == Some(0) {
                    break;
                }
            }
        }

        let activity_minutes = agent
            .last_activity_at
            .or(agent.created_at)
            .map(|ts| ((now - ts) / 60.0).max(0.0));
        let on_gate = gate_agent_ids.contains(agent.id.as_str());
        let is_long_turn = agent.status == "running"
            && !on_gate
            && activity_minutes.is_some_and(|m| m >= LONG_TURN_MINUTES);

        let (rank, kind, minutes, summary) = if is_thrashing_streak(fail_streak, substantial_fails)
        {
            (
                0u8,
                "thrashing",
                activity_minutes,
                format!("Thrashing: {fail_streak} gate fails in a row"),
            )
        } else if let Some(ago) = latest_hung_ago {
            (
                1u8,
                "hung",
                Some(ago),
                "Hung gate timeout (exit 124)".to_string(),
            )
        } else if is_long_turn {
            let mins = activity_minutes.unwrap_or(0.0);
            (
                2u8,
                "long_turn",
                Some(mins),
                format!("Long coding turn ({}m without a gate)", mins.floor() as u64),
            )
        } else {
            continue;
        };

        let title = agent
            .order_up_title
            .as_deref()
            .filter(|t| !t.trim().is_empty())
            .or_else(|| agent.title.as_deref().filter(|t| !t.trim().is_empty()))
            .map(|t| clip(t.trim(), TITLE_LIMIT))
            .unwrap_or_else(|| {
                let short: String = agent.id.chars().take(8).collect();
                format!("agent {short}")
            });
        let project = agent
            .order_up_project
            .as_deref()
            .filter(|p| !p.trim().is_empty())
            .map(|p| p.trim().to_string())
            .or_else(|| {
                latest_project
                    .as_deref()
                    .filter(|p| !p.trim().is_empty())
                    .map(|p| p.trim().to_string())
            })
            .or_else(|| agent.cwd.as_deref().and_then(last_part));

        alerts.push((
            rank,
            WitnessAlert {
                kind: kind.to_string(),
                agent_id: agent.id.clone(),
                title,
                project,
                model: agent.model.clone().or_else(|| agent.provider.clone()),
                fail_streak,
                minutes,
                summary,
                paseo_url: paseo_thread_url(base_url, server_id, &agent.id),
                paseo_app_url: paseo_app_deep_link(server_id, &agent.id),
            },
        ));
    }

    alerts.sort_by(|(ra, a), (rb, b)| {
        ra.cmp(rb)
            .then_with(|| b.fail_streak.cmp(&a.fail_streak))
            .then_with(|| {
                b.minutes
                    .unwrap_or(0.0)
                    .total_cmp(&a.minutes.unwrap_or(0.0))
            })
            .then_with(|| a.agent_id.cmp(&b.agent_id))
    });
    alerts
        .into_iter()
        .take(MAX_WITNESS_ALERTS)
        .map(|(_, alert)| alert)
        .collect()
}

fn build_layout(
    running: Vec<Item>,
    waiting: &[Item],
    host: Host,
) -> (Layout, bool, bool, Option<String>) {
    if running.iter().any(|item| item.lane == "exclusive") {
        let blocked = !waiting.is_empty();
        let summary = blocked.then(|| "Active whole-builder gate must finish first".to_string());
        return (Layout::Exclusive { items: running }, true, blocked, summary);
    }
    let running_count = running.len();
    // Fold from +0.0 (Iterator::sum::<f64> starts at -0.0 when empty).
    let used_gb = running
        .iter()
        .filter_map(|item| item.budget_gb)
        .fold(0.0_f64, |total, gb| total + gb);
    let used_jobs = running
        .iter()
        .filter_map(|item| item.jobs)
        .fold(0, u64::saturating_add);
    let limit_gb = SHARED_MAX_GB.min(host.mem_total_gb.saturating_sub(SHARED_RESERVE_GB));
    let limit_jobs = SHARED_MAX_JOBS.min(host.cores);
    let rem_gb = (limit_gb as f64 - used_gb).max(0.0);
    let rem_jobs = limit_jobs.saturating_sub(used_jobs);
    let (blocked, summary) = shared_head_block(running_count, rem_gb, rem_jobs, waiting.first());
    let full = running_count >= MAX_GATES
        || used_gb >= limit_gb as f64
        || used_jobs >= limit_jobs
        || blocked;
    let mut slots: Vec<Option<Item>> = running.into_iter().map(Some).collect();
    while slots.len() < MAX_GATES {
        slots.push(None);
    }
    (
        Layout::Shared {
            slots,
            used_gb,
            used_jobs,
            limit_gb,
            limit_jobs,
        },
        full,
        blocked,
        summary,
    )
}

fn shared_head_block(
    running_count: usize,
    rem_gb: f64,
    rem_jobs: u64,
    head: Option<&Item>,
) -> (bool, Option<String>) {
    if running_count == 0 {
        return (false, None);
    }
    let Some(head) = head else {
        return (false, None);
    };
    if running_count >= MAX_GATES {
        let msg = format!(
            "All {MAX_GATES} shared slots occupied — #1 ({}) waits for next free slot",
            head.project
        );
        return (true, Some(msg));
    }
    if head.lane == "exclusive" {
        let msg = format!("Draining for #1 ({}) — needs whole builder", head.project);
        return (true, Some(msg));
    }
    let need_gb = head.budget_gb.unwrap_or(0.0);
    let need_jobs = head.jobs.unwrap_or(0);
    if need_gb <= rem_gb + 1e-6 && need_jobs <= rem_jobs {
        return (false, None);
    }
    let need_parts = format_budget_parts(head.budget_gb, head.jobs);
    let msg = if need_parts.is_empty() {
        format!(
            "{} GiB, {rem_jobs} jobs left — #1 ({}) cannot fit yet",
            fmt_gb(rem_gb),
            head.project
        )
    } else {
        format!(
            "{} GiB, {rem_jobs} jobs left — #1 ({}) needs {need_parts}",
            fmt_gb(rem_gb),
            head.project
        )
    };
    (true, Some(msg))
}

fn fmt_gb(value: f64) -> String {
    let value = if value.abs() < 0.05 { 0.0 } else { value };
    let text = format!("{value:.1}");
    text.strip_suffix(".0").map(str::to_string).unwrap_or(text)
}

fn format_budget_parts(budget_gb: Option<f64>, jobs: Option<u64>) -> String {
    match (budget_gb, jobs) {
        (Some(gb), Some(j)) => format!(
            "{} GiB, {j} {}",
            fmt_gb(gb),
            if j == 1 { "job" } else { "jobs" }
        ),
        (Some(gb), None) => format!("{} GiB", fmt_gb(gb)),
        (None, Some(j)) => format!("{j} {}", if j == 1 { "job" } else { "jobs" }),
        (None, None) => String::new(),
    }
}

/// True when an agent genuinely requires a human decision.
///
/// Agents that launch `lab-job -- lab-gate` intentionally end their turn so Paseo marks them
/// `idle` with `requiresAttention=true, attentionReason="finished"` while waiting for completion.
/// That is normal parked-on-gate behavior, not a human call — only explicit non-finished attention
/// reasons (e.g. permission prompts or questions) or idle finished agents with NO active/queued gate
/// should raise the `! Your call` Andon lamp.
pub(crate) fn is_live_agent(agent: &PaseoAgent) -> bool {
    !agent.archived && !matches!(agent.status.as_str(), "archived" | "ended" | "closed")
}

fn is_finished_reason(reason: Option<&str>) -> bool {
    reason
        .map(str::trim)
        .is_none_or(|reason| reason.is_empty() || reason.eq_ignore_ascii_case("finished"))
}

/// Whether a live Paseo agent genuinely needs a human call right now.
///
/// Closed, ended, and archived threads never need a call even if Paseo retains their last
/// `requires_attention` flag. Likewise, agents parked on a live gate or Order Up run workers
/// that merely finished their turn (`idle` + `finished`) are owned by the gate or run card,
/// not raised as `! Your call` on the Builder floor.
pub(crate) fn agent_needs_human_call(agent: &PaseoAgent, on_gate: bool) -> bool {
    if !is_live_agent(agent) || !agent.requires_attention {
        return false;
    }
    let is_idle_finished =
        agent.status == "idle" && is_finished_reason(agent.attention_reason.as_deref());
    if is_idle_finished && (on_gate || agent.kitchen_run.is_some() || agent.order_up_role.is_some())
    {
        return false;
    }
    true
}

fn station_signal(signals: impl Iterator<Item = SignalState>) -> SignalState {
    signals
        .min_by_key(|signal| signal.rank())
        .unwrap_or(SignalState::Idle)
}

fn build_work_units(
    running: &[Item],
    waiting: &[Item],
    live: &Live,
    history: &History<'_>,
    now: f64,
) -> Vec<WorkUnit> {
    let base_url = live.paseo_url.as_deref();
    let server_id = live.paseo_server_id.as_deref();

    let live_gate_agents: HashSet<&str> = running
        .iter()
        .chain(waiting.iter())
        .filter_map(|item| item.agent.as_deref())
        .collect();

    // Active agents on the floor: live agents that are running, errored, genuinely waiting on
    // a human, or attached to a live gate. Closed/ended/archived threads are excluded even when
    // Paseo preserves their trailing `requires_attention` flag.
    let floor_agents: Vec<&PaseoAgent> = live
        .agents
        .iter()
        .filter(|agent| {
            let on_gate = live_gate_agents.contains(agent.id.as_str());
            is_live_agent(agent)
                && (agent.status == "running"
                    || agent.status == "error"
                    || agent_needs_human_call(agent, on_gate)
                    || on_gate)
        })
        .collect();

    #[derive(Copy, Clone, Eq, PartialEq, Hash)]
    enum GroupKey<'a> {
        Workstream(&'a str),
        Agent(&'a str),
    }

    impl GroupKey<'_> {
        fn into_string(self) -> String {
            match self {
                Self::Workstream(issue) => format!("workstream:{issue}"),
                Self::Agent(id) => format!("agent:{id}"),
            }
        }
    }

    let mut groups: HashMap<GroupKey<'_>, Vec<&PaseoAgent>> = HashMap::new();
    let mut agent_to_key: HashMap<&str, GroupKey<'_>> = HashMap::new();
    for agent in floor_agents {
        let key = match agent.workstream.as_deref() {
            Some(issue) => GroupKey::Workstream(issue),
            None => GroupKey::Agent(agent.id.as_str()),
        };
        agent_to_key.insert(agent.id.as_str(), key);
        groups.entry(key).or_default().push(agent);
    }

    let mut running_by_key: HashMap<GroupKey<'_>, &Item> = HashMap::new();
    let mut waiting_by_key: HashMap<GroupKey<'_>, (usize, &Item)> = HashMap::new();
    let mut standalone_running: Vec<&Item> = Vec::new();
    let mut standalone_waiting: Vec<(usize, &Item)> = Vec::new();

    for item in running {
        let key = item
            .agent
            .as_deref()
            .and_then(|id| agent_to_key.get(id))
            .copied();
        match key {
            Some(key) => {
                running_by_key.entry(key).or_insert(item);
            }
            None => standalone_running.push(item),
        }
    }
    for (index, item) in waiting.iter().enumerate() {
        let key = item
            .agent
            .as_deref()
            .and_then(|id| agent_to_key.get(id))
            .copied();
        match key {
            Some(key) => {
                waiting_by_key.entry(key).or_insert((index + 1, item));
            }
            None => standalone_waiting.push((index + 1, item)),
        }
    }

    let mut units = Vec::new();
    for (key, mut agents) in groups {
        let run_gate = running_by_key.get(&key).copied();
        let wait_gate = waiting_by_key.get(&key).copied();
        let on_gate = run_gate.is_some() || wait_gate.is_some();

        agents.sort_by(|a, b| {
            let rank = |agent: &PaseoAgent| -> u8 {
                if agent.status == "error" {
                    0
                } else if agent_needs_human_call(agent, on_gate) {
                    1
                } else if agent.status == "running" {
                    2
                } else {
                    3
                }
            };
            rank(a).cmp(&rank(b)).then_with(|| {
                b.last_activity_at
                    .unwrap_or(0.0)
                    .total_cmp(&a.last_activity_at.unwrap_or(0.0))
            })
        });
        let recent_gate = agents
            .iter()
            .find_map(|agent| history.latest_for_agent(&agent.id));

        let station = if run_gate.is_some() {
            "verifying"
        } else if wait_gate.is_some() {
            "queued"
        } else {
            "coding"
        };

        let attention_reason = agents
            .iter()
            .filter(|agent| agent_needs_human_call(agent, on_gate))
            .find_map(|agent| agent.attention_reason.clone());
        let has_error = agents.iter().any(|agent| agent.status == "error");
        let has_attention = agents
            .iter()
            .any(|agent| agent_needs_human_call(agent, on_gate));
        let has_running = agents.iter().any(|agent| agent.status == "running");
        let signal = if has_error {
            SignalState::Stopped
        } else if has_attention {
            SignalState::Decision
        } else if station == "verifying" || has_running {
            SignalState::Moving
        } else if station == "queued" {
            SignalState::Waiting
        } else {
            SignalState::Idle
        };

        let known_project =
            |gate: &Item| (gate.project != "unknown project").then(|| gate.project.clone());
        let issue_ref = agents.iter().find_map(|agent| agent.workstream.clone());
        let project = agents
            .iter()
            .find_map(|agent| agent.order_up_project.clone())
            .or_else(|| run_gate.and_then(known_project))
            .or_else(|| wait_gate.and_then(|(_, gate)| known_project(gate)))
            .or_else(|| recent_gate.and_then(|admission| admission.queued.project.clone()));
        let place = run_gate
            .and_then(|gate| gate.place.clone())
            .or_else(|| wait_gate.and_then(|(_, gate)| gate.place.clone()))
            .or_else(|| {
                recent_gate.and_then(|admission| {
                    admission
                        .queued
                        .branch
                        .clone()
                        .or_else(|| admission.queued.cwd.as_deref().and_then(last_part))
                })
            })
            .or_else(|| {
                agents
                    .iter()
                    .find_map(|agent| agent.cwd.as_deref().and_then(last_part))
            });
        let unit_title = agents
            .iter()
            .find_map(|agent| agent.order_up_title.clone())
            .or_else(|| agents.iter().find_map(|agent| agent.title.clone()))
            .or_else(|| run_gate.map(|gate| gate.title.clone()))
            .or_else(|| wait_gate.map(|(_, gate)| gate.title.clone()))
            .map(|value| clip(&value, TITLE_LIMIT))
            .unwrap_or_else(|| "Untitled work".to_string());

        let work_agents: Vec<WorkAgent> = agents
            .iter()
            .map(|agent| {
                let needs_call = agent_needs_human_call(agent, on_gate);
                WorkAgent {
                    id: agent.id.clone(),
                    provider: agent.provider.clone(),
                    model: agent.model.clone(),
                    role: agent.order_up_role.clone(),
                    status: agent.status.clone(),
                    requires_attention: needs_call,
                    attention_reason: needs_call.then(|| agent.attention_reason.clone()).flatten(),
                    kitchen_run: agent.kitchen_run.clone(),
                    activity_minutes: agent
                        .last_activity_at
                        .or(agent.created_at)
                        .map(|at| ((now - at) / 60.0).max(0.0)),
                    paseo_url: paseo_thread_url(base_url, server_id, &agent.id),
                    paseo_app_url: paseo_app_deep_link(server_id, &agent.id),
                }
            })
            .collect();

        let minutes = run_gate
            .and_then(|gate| gate.minutes())
            .or_else(|| wait_gate.and_then(|(_, gate)| gate.minutes()))
            .or_else(|| work_agents.iter().find_map(|agent| agent.activity_minutes));
        let phases = run_gate
            .map(|gate| gate.phases.clone())
            .or_else(|| wait_gate.map(|(_, gate)| gate.phases.clone()))
            .unwrap_or_default();
        let paseo_url = work_agents
            .first()
            .and_then(|agent| agent.paseo_url.clone());
        let paseo_app_url = work_agents
            .first()
            .and_then(|agent| agent.paseo_app_url.clone());
        let kitchen_run = run_gate
            .and_then(|gate| gate.run.clone())
            .or_else(|| wait_gate.and_then(|(_, gate)| gate.run.clone()))
            .or_else(|| {
                work_agents
                    .iter()
                    .find_map(|agent| agent.kitchen_run.clone())
            });

        units.push(WorkUnit {
            key: key.into_string(),
            issue_ref,
            project,
            title: unit_title,
            place,
            station: station.to_string(),
            signal,
            attention_reason,
            kitchen_run,
            minutes,
            agents: work_agents,
            gate_lane: run_gate
                .map(|gate| gate.lane.clone())
                .or_else(|| wait_gate.map(|(_, gate)| gate.lane.clone())),
            queue_position: wait_gate.map(|(pos, _)| pos),
            wait_reason: wait_gate.and_then(|(_, gate)| gate.reason().map(str::to_string)),
            phases,
            paseo_url,
            paseo_app_url,
        });
    }

    for gate in standalone_running {
        units.push(WorkUnit {
            key: format!("gate:{}", gate.owner.as_deref().unwrap_or(&gate.title)),
            issue_ref: gate.issue_ref.clone(),
            project: Some(gate.project.clone()),
            title: gate.title.clone(),
            place: gate.place.clone(),
            station: "verifying".to_string(),
            signal: SignalState::Moving,
            attention_reason: None,
            kitchen_run: gate.run.clone(),
            minutes: gate.minutes(),
            agents: Vec::new(),
            gate_lane: Some(gate.lane.clone()),
            queue_position: None,
            wait_reason: None,
            phases: gate.phases.clone(),
            paseo_url: gate.paseo_url.clone(),
            paseo_app_url: gate.paseo_app_url.clone(),
        });
    }
    for (pos, gate) in standalone_waiting {
        units.push(WorkUnit {
            key: format!("gate:{}", gate.owner.as_deref().unwrap_or(&gate.title)),
            issue_ref: gate.issue_ref.clone(),
            project: Some(gate.project.clone()),
            title: gate.title.clone(),
            place: gate.place.clone(),
            station: "queued".to_string(),
            signal: SignalState::Waiting,
            attention_reason: None,
            kitchen_run: gate.run.clone(),
            minutes: gate.minutes(),
            agents: Vec::new(),
            gate_lane: Some(gate.lane.clone()),
            queue_position: Some(pos),
            wait_reason: gate.reason().map(str::to_string),
            phases: gate.phases.clone(),
            paseo_url: gate.paseo_url.clone(),
            paseo_app_url: gate.paseo_app_url.clone(),
        });
    }

    units.sort_by(|a, b| {
        let station_rank = |station: &str| match station {
            "verifying" => 0,
            "queued" => 1,
            "coding" => 2,
            _ => 3,
        };
        a.signal
            .rank()
            .cmp(&b.signal.rank())
            .then_with(|| station_rank(&a.station).cmp(&station_rank(&b.station)))
            .then_with(|| {
                a.minutes
                    .unwrap_or(f64::MAX)
                    .total_cmp(&b.minutes.unwrap_or(f64::MAX))
            })
            .then_with(|| a.key.cmp(&b.key))
    });
    units
}

fn item(record: &Record, default_priority: i64, now: f64, running: bool) -> Item {
    let state = if running {
        let minutes = record
            .admitted_at
            .map(|since| ((now - since) / 60.0).max(0.0));
        let queued_minutes = match (record.queued_at, record.admitted_at) {
            (Some(q), Some(a)) => Some(((a - q) / 60.0).max(0.0)),
            _ => None,
        };
        GateItemState::Running(RunningGateItem {
            minutes,
            queued_minutes,
            memory_gb: None,
        })
    } else {
        let minutes = record
            .queued_at
            .map(|since| ((now - since) / 60.0).max(0.0));
        GateItemState::Waiting(WaitingGateItem {
            minutes,
            reason: None,
            queue_position: None,
            display_reason: None,
        })
    };
    let resolved_title = gate_title(
        record.label.as_deref(),
        record.command.as_deref(),
        record.caller.as_deref(),
        record.order_up_run.as_ref(),
    );
    let raw_command = record.command.clone().filter(|raw| {
        let trimmed = raw.trim();
        !trimmed.is_empty()
            && trimmed != resolved_title
            && unwrap_phase_command(trimmed) != resolved_title
    });
    Item {
        project: record
            .project
            .clone()
            .unwrap_or_else(|| "unknown project".to_string()),
        lane: record
            .lane
            .clone()
            .unwrap_or_else(|| "exclusive".to_string()),
        class: record.class.clone(),
        priority: record.priority.unwrap_or(default_priority),
        budget_gb: record.mem_gb,
        jobs: record.jobs,
        title: resolved_title,
        command: raw_command,
        place: record
            .branch
            .clone()
            .or_else(|| record.cwd.as_deref().and_then(last_part)),
        caller: record.caller.clone(),
        agent: record.paseo_agent.clone(),
        agent_title: None,
        agent_provider: None,
        agent_model: None,
        issue_ref: None,
        paseo_url: None,
        paseo_app_url: None,
        signal: if running {
            SignalState::Moving
        } else {
            SignalState::Waiting
        },
        attention_reason: None,
        run: record.order_up_run.as_ref().map(text),
        owner: record.owner.clone(),
        state,
        stale: false,
        phases: Vec::new(),
    }
}

/// The label, else the command (stripped of gate_phase wrapper boilerplate), else the order up run.
#[cfg(test)]
fn title(label: Option<&str>, command: Option<&str>, run: Option<&Value>) -> String {
    gate_title(label, command, None, run)
}

/// Derives a crisp, scannable job title for a gate item or recent history row.
///
/// 1. Explicit `label` always wins.
/// 2. When `command` is an inline shell wrapper (`bash -c '...'`) or a raw `/nix/store/<hash>-...`
///    executable, prefer a job-specific systemd `caller` name (e.g. `lab-job-foo.service` -> `foo`,
///    `lab-nixos-deploy-build@<sha>.service` -> `nixos-deploy-build @<short>`), else summarize the
///    shell steps or strip Nix store hashes.
/// 3. Direct commands have `gate_phase.py` wrappers and embedded `/nix/store/<hash>-` prefixes
///    stripped cleanly.
/// 4. Falls back to `order up run <id>` or `"no description recorded"`.
pub(crate) fn gate_title(
    label: Option<&str>,
    command: Option<&str>,
    caller: Option<&str>,
    run: Option<&Value>,
) -> String {
    if let Some(label) = label.map(str::trim).filter(|label| !label.is_empty()) {
        return clip(label, TITLE_LIMIT);
    }
    if let Some(command) = command.map(str::trim).filter(|command| !command.is_empty()) {
        let unwrapped = unwrap_phase_command(command);
        if is_shell_wrapper(unwrapped) || starts_with_nix_store_path(unwrapped) {
            if let Some(job_name) = caller.and_then(human_caller_job) {
                return clip(&job_name, TITLE_LIMIT);
            }
            if let Some(summary) = summarize_wrapped_command(unwrapped) {
                return clip(&summary, TITLE_LIMIT);
            }
        }
        let cleaned = strip_nix_store_hashes(unwrapped);
        if let Some(human) = humanize_direct_command(&cleaned) {
            return clip(&human, TITLE_LIMIT);
        }
        return clip(&cleaned, TITLE_LIMIT);
    }
    if let Some(job_name) = caller.and_then(human_caller_job) {
        return clip(&job_name, TITLE_LIMIT);
    }
    match run {
        Some(run) => format!("order up run {}", text(run)),
        None => "no description recorded".to_string(),
    }
}

/// Extracts a human job name from job-specific caller units while ignoring generic shells/daemons.
pub(crate) fn human_caller_job(caller: &str) -> Option<String> {
    let trimmed = caller.trim();
    if trimmed.is_empty() {
        return None;
    }
    let stem = trimmed.strip_suffix(".service").unwrap_or(trimmed);
    if matches!(
        stem,
        "paseo" | "order-up-server" | "order-up-board" | "sshd" | "systemd" | "bash" | "sh"
    ) {
        return None;
    }
    if let Some(name) = stem.strip_prefix("lab-job-").filter(|n| !n.is_empty()) {
        return Some(name.to_string());
    }
    if let Some((base, instance)) = stem.split_once('@') {
        let clean_base = base.strip_prefix("lab-").unwrap_or(base);
        if !clean_base.is_empty() && !instance.is_empty() {
            let short_inst: String =
                if instance.len() > 12 && instance.bytes().all(|b| b.is_ascii_hexdigit()) {
                    instance.chars().take(7).collect()
                } else {
                    instance.to_string()
                };
            return Some(format!("{clean_base} @{short_inst}"));
        }
    }
    None
}

fn is_shell_wrapper(command: &str) -> bool {
    let mut parts = command.split_whitespace();
    let Some(first) = parts.next() else {
        return false;
    };
    let bin = first.rsplit('/').next().unwrap_or(first);
    if !matches!(bin, "bash" | "sh" | "zsh") {
        return false;
    }
    let mut expect_opt_arg = false;
    for token in parts.take(8) {
        if expect_opt_arg {
            expect_opt_arg = false;
            continue;
        }
        if token == "-c"
            || token == "-lc"
            || (token.starts_with('-')
                && !token.starts_with("--")
                && token.len() > 1
                && token.as_bytes()[1..].contains(&b'c'))
        {
            return true;
        }
        if token.starts_with('-') && !token.starts_with("--") {
            // `-o pipefail`, `-euo pipefail`, `-O extglob` consume the following token as option value.
            if token.ends_with('o') || token.ends_with('O') {
                expect_opt_arg = true;
            }
            continue;
        }
        if token.starts_with("--") {
            continue;
        }
        return false;
    }
    false
}

fn starts_with_nix_store_path(command: &str) -> bool {
    let trimmed = command.trim_start_matches(['\'', '"']);
    trimmed.starts_with("/nix/store/")
}

/// Replaces `/nix/store/<32-char-hash>-<name>` (and optional surrounding single quotes) with `<name>`.
fn strip_nix_store_hashes(input: &str) -> String {
    const PREFIX: &str = "/nix/store/";
    let mut out = String::with_capacity(input.len());
    let mut rest = input;
    while let Some(pos) = rest.find(PREFIX) {
        let (before, quoted) = match rest[..pos].strip_suffix('\'') {
            Some(stripped) => (stripped, true),
            None => (&rest[..pos], false),
        };
        out.push_str(before);
        let after_prefix = &rest[pos + PREFIX.len()..];
        let hash_ok = after_prefix.len() > 33
            && after_prefix.as_bytes()[32] == b'-'
            && after_prefix.as_bytes()[..32]
                .iter()
                .all(|b| b.is_ascii_alphanumeric());
        if hash_ok {
            let after_hash = &after_prefix[33..];
            if quoted {
                if let Some(end_quote) = after_hash.find('\'') {
                    out.push_str(&after_hash[..end_quote]);
                    rest = &after_hash[end_quote + 1..];
                    continue;
                }
                out.push('\'');
            }
            rest = after_hash;
        } else {
            if quoted {
                out.push('\'');
            }
            out.push_str(PREFIX);
            rest = after_prefix;
        }
    }
    out.push_str(rest);
    out
}

/// Extracts recognizable build/check steps from inline shell wrapper scripts when no job name exists.
fn summarize_wrapped_command(command: &str) -> Option<String> {
    if starts_with_nix_store_path(command) {
        let stripped = strip_nix_store_hashes(command);
        let first = stripped.split_whitespace().next().unwrap_or(&stripped);
        let clean = first.strip_suffix("-gated").unwrap_or(first);
        if !clean.is_empty() {
            return Some(clean.to_string());
        }
    }
    let mut steps: Vec<&str> = Vec::new();
    for (needle, label) in [
        ("nix flake", "nix flake"),
        ("nix build", "nix build"),
        ("cargo fmt", "cargo fmt"),
        ("cargo clippy", "cargo clippy"),
        ("cargo nextest", "cargo nextest"),
        ("cargo test", "cargo test"),
        ("cargo check", "cargo check"),
        ("cargo mutants", "cargo mutants"),
        ("just ", "just"),
    ] {
        if command.contains(needle) && !steps.contains(&label) {
            steps.push(label);
        }
    }
    if !steps.is_empty() {
        return Some(steps.join(" · "));
    }
    None
}

/// Strips `.../gate_phase.py --worker <usage.json> -- ` wrapper prefixes so phase pills
/// display the actual command (`nix build ...`, `cargo test ...`) instead of identical paths.
fn unwrap_phase_command(command: &str) -> &str {
    if !command.contains("gate_phase.py") {
        return command;
    }
    command
        .split_once(" -- ")
        .map(|(_, inner)| inner.trim())
        .filter(|trimmed| !trimmed.is_empty())
        .unwrap_or(command)
}

/// Condenses verbose direct commands (`nix develop -c ...`, `bash /abs/path/scripts/x.sh --phase y`,
/// `nix build -L --no-link ... '.#checks.x86_64-linux.foo'`) into scannable titles while preserving
/// the full raw command in progressive disclosure (`<details>`).
fn humanize_direct_command(command: &str) -> Option<String> {
    let mut s = command.trim();
    // Unwrap `nix develop [flake] [--no-update-lock-file] -c|--command <inner>`
    if let Some((_, inner)) = s.strip_prefix("nix develop").and_then(|rest| {
        rest.split_once(" -c ")
            .or_else(|| rest.split_once(" --command "))
    }) {
        s = inner.trim();
    }
    // Unwrap `bash /abs/path/to/private-tmpfs.sh -- env ... bash /path/to/script.sh ...`
    if let Some((_, after_tmpfs)) = s.split_once("private-tmpfs.sh -- ") {
        s = after_tmpfs.trim();
        if let Some(rest) = s.strip_prefix("env ") {
            let mut rest = rest.trim_start();
            while let Some((tok, tail)) = rest.split_once(char::is_whitespace) {
                if tok.contains('=') {
                    rest = tail.trim_start();
                } else {
                    break;
                }
            }
            s = rest;
        }
    }
    // Condense `bash /long/path/scripts/foo.sh ... [--phase <name>]`
    let tokens: Vec<&str> = s.split_whitespace().collect();
    if let Some(&first) = tokens.first() {
        let bin = first.rsplit('/').next().unwrap_or(first);
        if matches!(bin, "bash" | "sh" | "python3") {
            if let Some(script) = tokens.get(1).copied().filter(|t| !t.starts_with('-')) {
                let base = script
                    .trim_matches(['\'', '"'])
                    .rsplit('/')
                    .next()
                    .unwrap_or(script);
                if let Some(&phase) = tokens
                    .iter()
                    .position(|t| *t == "--phase")
                    .and_then(|pos| tokens.get(pos + 1))
                {
                    return Some(format!("{base} · {phase}"));
                }
                if let Some(arg) = tokens
                    .get(2)
                    .copied()
                    .filter(|t| !t.starts_with('-') && t.len() <= 24)
                {
                    return Some(format!("{base} {arg}"));
                }
                return Some(base.to_string());
            }
        }
        // Condense `cargo <subcommand> -p ... -p ...` when overly verbose
        if bin == "cargo" {
            if let Some(&sub) = tokens.get(1) {
                if s.len() > 42 {
                    return Some(format!("cargo {sub}"));
                }
                return Some(s.to_string());
            }
        }
        // Condense `nix build ... '.#checks.x86_64-linux.<name>'` -> `nix build .#<name>`
        if bin == "nix" && tokens.get(1) == Some(&"build") {
            if let Some(attr) = tokens.iter().rev().find(|t| t.contains('#')) {
                let clean_attr = attr.trim_matches(['\'', '"']);
                let leaf = clean_attr.rsplit('.').next().unwrap_or(clean_attr);
                if !leaf.is_empty() && s.len() > 44 {
                    return Some(format!("nix build .#{leaf}"));
                }
            }
        }
        if bin == "nix" && tokens.get(1) == Some(&"flake") && tokens.get(2) == Some(&"check") {
            return Some("nix flake check".to_string());
        }
    }
    if s != command.trim() && !s.is_empty() {
        return Some(s.to_string());
    }
    None
}

pub(crate) fn clip(value: &str, limit: usize) -> String {
    if value.chars().count() <= limit {
        return value.to_string();
    }
    let max_prefix = limit.saturating_sub(1);
    let raw: String = value.chars().take(max_prefix).collect();
    let trimmed = if max_prefix >= 12 {
        let min_break = max_prefix * 3 / 5;
        let break_idx = raw
            .char_indices()
            .enumerate()
            .filter(|(char_i, (_, ch))| *char_i >= min_break && ch.is_whitespace())
            .map(|(_, (byte_i, _))| byte_i)
            .last();
        match break_idx {
            Some(byte_i) => raw[..byte_i]
                .trim_end_matches(|c: char| {
                    c.is_whitespace() || matches!(c, '\'' | '"' | ',' | ';' | ':' | '(' | '[' | '-')
                })
                .to_string(),
            None => raw,
        }
    } else {
        raw
    };
    let mut clipped = if trimmed.is_empty() {
        value.chars().take(max_prefix).collect()
    } else {
        trimmed
    };
    clipped.push('…');
    clipped
}

fn text(value: &Value) -> String {
    match value {
        Value::String(text) => text.clone(),
        other => other.to_string(),
    }
}

fn last_part(path: &str) -> Option<String> {
    Path::new(path)
        .file_name()
        .and_then(|name| name.to_str())
        .map(str::to_string)
}

/// One admission as the history tells it.
struct Admission<'a> {
    owner: &'a str,
    queued: &'a Event,
    admitted_at: Option<f64>,
    end: Option<&'a Event>,
}

struct History<'a> {
    reasons: HashMap<&'a str, &'a str>,
    admissions: Vec<Admission<'a>>,
    latest_by_owner: HashMap<&'a str, usize>,
    latest_by_agent: HashMap<&'a str, usize>,
    running: HashSet<&'a str>,
    waiting: HashSet<&'a str>,
}

impl<'a> History<'a> {
    fn new(events: &'a [Event], ledger: &'a Ledger) -> History<'a> {
        let mut reasons = HashMap::new();
        let mut admissions: Vec<Admission<'a>> = Vec::new();
        let mut index: HashMap<&'a str, usize> = HashMap::new();
        let mut latest_by_agent: HashMap<&'a str, usize> = HashMap::new();
        for event in events {
            let Some(owner) = event.owner.as_deref() else {
                continue;
            };
            match event.event.as_str() {
                "queued" => {
                    // A bumped gate queues again under the same owner; that is the same admission.
                    // An owner name used again after its admission ended starts a new one.
                    let open = index
                        .get(owner)
                        .is_some_and(|&at| admissions[at].end.is_none());
                    if !open {
                        let idx = admissions.len();
                        index.insert(owner, idx);
                        if let Some(agent_id) = event.paseo_agent.as_deref() {
                            latest_by_agent.insert(agent_id, idx);
                        }
                        admissions.push(Admission {
                            owner,
                            queued: event,
                            admitted_at: None,
                            end: None,
                        });
                    }
                }
                "waiting" => {
                    if let Some(reason) = event.reason.as_deref() {
                        reasons.insert(owner, reason);
                    }
                }
                "admitted" => {
                    if let Some(&at) = index.get(owner) {
                        admissions[at].admitted_at = Some(event.at);
                    }
                }
                "finished" | "error" | "cancelled" => {
                    if let Some(&at) = index.get(owner) {
                        admissions[at].end = Some(event);
                    }
                }
                _ => {}
            }
        }
        let owners = |entries: &'a [Entry]| -> HashSet<&'a str> {
            entries
                .iter()
                .filter_map(|entry| entry.record.owner.as_deref())
                .collect()
        };
        History {
            reasons,
            admissions,
            latest_by_owner: index,
            latest_by_agent,
            running: owners(ledger.claims.as_slice()),
            waiting: owners(ledger.tickets.as_slice()),
        }
    }

    fn state(&self, admission: &Admission) -> PhaseState {
        match admission.end {
            Some(end) if end.event == "finished" && end.exit == Some(0) => PhaseState::Done,
            Some(end) if end.event == "cancelled" => PhaseState::Stopped,
            Some(_) => PhaseState::Failed,
            None if self.running.contains(admission.owner) => PhaseState::Running,
            None if self.waiting.contains(admission.owner) => PhaseState::Waiting,
            None => PhaseState::Stopped,
        }
    }

    fn queued_minutes_for_owner(
        &self,
        owner: &str,
        record_admitted_at: Option<f64>,
    ) -> Option<f64> {
        let admission = self
            .latest_by_owner
            .get(owner)
            .map(|&idx| &self.admissions[idx])
            .filter(|admission| admission.end.is_none())?;
        let admitted_at = record_admitted_at.or(admission.admitted_at)?;
        Some(((admitted_at - admission.queued.at) / 60.0).max(0.0))
    }

    /// The phases of this owner's piece of work, when it has more than one.
    ///
    /// One piece of work is one caller unit in one directory for one Paseo agent: every agent
    /// shell shares the caller `paseo.service`. Phases run one after another, so an admission
    /// joins the next one only if it ended and the next one queued soon after.
    fn phases(&self, owner: &str, record: &Record, now: f64) -> Vec<Phase> {
        let Some(caller) = record.caller.as_deref() else {
            return Vec::new();
        };
        let mine: Vec<&Admission> = self
            .admissions
            .iter()
            .filter(|admission| {
                admission.queued.caller.as_deref() == Some(caller)
                    && admission.queued.cwd == record.cwd
                    && admission.queued.paseo_agent == record.paseo_agent
            })
            .collect();
        let Some(position) = mine.iter().rposition(|admission| admission.owner == owner) else {
            return Vec::new();
        };
        let joined = |earlier: &Admission, later: &Admission| {
            earlier.end.is_some_and(|end| {
                let gap = later.queued.at - end.at;
                gap > -1.0 && gap < PHASE_GAP_SECONDS
            })
        };
        let mut first = position;
        while first > 0 && joined(mine[first - 1], mine[first]) {
            first -= 1;
        }
        let mut last = position;
        while last + 1 < mine.len() && joined(mine[last], mine[last + 1]) {
            last += 1;
        }
        if first == last {
            return Vec::new();
        }
        first = first.max((last + 1).saturating_sub(PHASE_LIMIT));
        mine[first..=last]
            .iter()
            .map(|admission| {
                let state = self.state(admission);
                let queued_minutes = if let Some(adm) = admission.admitted_at {
                    Some(((adm - admission.queued.at) / 60.0).max(0.0))
                } else if let Some(end) = admission.end {
                    Some(((end.at - admission.queued.at) / 60.0).max(0.0))
                } else if state == PhaseState::Waiting {
                    Some(((now - admission.queued.at) / 60.0).max(0.0))
                } else {
                    None
                };
                let ran_minutes = match (admission.admitted_at, admission.end) {
                    (Some(adm), Some(end)) => Some(((end.at - adm) / 60.0).max(0.0)),
                    (Some(adm), None) if state == PhaseState::Running => {
                        Some(((now - adm) / 60.0).max(0.0))
                    }
                    _ => None,
                };
                Phase {
                    title: gate_title(
                        admission.queued.label.as_deref(),
                        admission.queued.command.as_deref(),
                        admission.queued.caller.as_deref(),
                        None,
                    ),
                    state,
                    queued_minutes,
                    ran_minutes,
                }
            })
            .collect()
    }

    /// The latest admission recorded in history for a Paseo agent, if any.
    fn latest_for_agent(&self, agent_id: &str) -> Option<&Admission<'a>> {
        self.latest_by_agent
            .get(agent_id)
            .map(|&idx| &self.admissions[idx])
    }

    /// The latest ended admissions, newest first.
    fn recent(&self, now: f64, base_url: Option<&str>, server_id: Option<&str>) -> Vec<Finished> {
        let mut ended: Vec<(&Admission, &Event)> = self
            .admissions
            .iter()
            .filter_map(|admission| admission.end.map(|end| (admission, end)))
            .collect();
        ended.sort_by(|a, b| b.1.at.total_cmp(&a.1.at));
        ended
            .into_iter()
            .take(RECENT_LIMIT)
            .map(|(admission, end)| {
                let (outcome, ok) = match (end.event.as_str(), end.exit) {
                    ("finished", Some(0)) => ("exit 0".to_string(), true),
                    ("finished", Some(code)) if code < 0 => {
                        (format!("stopped by signal {}", code.unsigned_abs()), false)
                    }
                    ("finished", Some(code)) => (format!("exit {code}"), false),
                    ("cancelled", _) => (
                        format!(
                            "cancelled while {}",
                            end.during.as_deref().unwrap_or("queued")
                        ),
                        false,
                    ),
                    _ => (
                        format!("error: {}", end.error.as_deref().unwrap_or("unknown")),
                        false,
                    ),
                };
                let paseo_agent = admission.queued.paseo_agent.clone();
                let paseo_url = paseo_agent
                    .as_deref()
                    .and_then(|id| paseo_thread_url(base_url, server_id, id));
                let paseo_app_url = paseo_agent
                    .as_deref()
                    .and_then(|id| paseo_app_deep_link(server_id, id));
                Finished {
                    project: admission
                        .queued
                        .project
                        .clone()
                        .unwrap_or_else(|| "unknown project".to_string()),
                    title: gate_title(
                        admission.queued.label.as_deref(),
                        admission.queued.command.as_deref(),
                        admission.queued.caller.as_deref(),
                        None,
                    ),
                    outcome,
                    ok,
                    queued_minutes: admission
                        .admitted_at
                        .map(|start| ((start - admission.queued.at) / 60.0).max(0.0))
                        .or_else(|| Some(((end.at - admission.queued.at) / 60.0).max(0.0))),
                    ran_minutes: admission
                        .admitted_at
                        .map(|start| ((end.at - start) / 60.0).max(0.0)),
                    ago_minutes: ((now - end.at) / 60.0).max(0.0),
                    lane: admission.queued.lane.clone(),
                    run: admission.queued.order_up_run.clone(),
                    paseo_agent,
                    paseo_url,
                    paseo_app_url,
                }
            })
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const HOST: Host = Host {
        cores: 24,
        mem_total_gb: 31,
    };
    const NOW: f64 = 10_000.0;

    fn entry(file: &str, record: Record) -> Entry {
        Entry {
            file: file.to_string(),
            record,
        }
    }

    fn event(kind: &str, at: f64, owner: &str) -> Event {
        Event {
            event: kind.to_string(),
            at,
            owner: Some(owner.to_string()),
            ..Event::default()
        }
    }

    fn queued(at: f64, owner: &str, caller: &str, label: &str) -> Event {
        Event {
            caller: Some(caller.into()),
            label: Some(label.into()),
            project: Some("example/demo".into()),
            ..event("queued", at, owner)
        }
    }

    fn ended(at: f64, owner: &str, exit: i64) -> Event {
        Event {
            exit: Some(exit),
            ..event("finished", at, owner)
        }
    }

    fn running(owner: &str, lane: &str, mem: f64, jobs: u64, admitted_at: f64) -> Record {
        Record {
            project: Some("example/demo".into()),
            lane: Some(lane.into()),
            mem_gb: Some(mem),
            jobs: Some(jobs),
            owner: Some(owner.into()),
            admitted_at: Some(admitted_at),
            ..Record::default()
        }
    }

    #[test]
    fn an_exclusive_gate_fills_the_whole_builder() {
        let ledger = Ledger {
            claims: vec![entry(
                "claim-1.json",
                Record {
                    label: Some("tests".into()),
                    ..running("lab-gate-a.service", "exclusive", 27.0, 24, NOW - 600.0)
                },
            )],
            ..Ledger::default()
        };
        let live = Live {
            memory_gb: HashMap::from([("lab-gate-a.service".to_string(), 21.5)]),
            ..Live::default()
        };

        let board = build(&ledger, &[], &live, HOST, 50, NOW);

        let Layout::Exclusive { items } = &board.layout else {
            panic!("{:?}", board.layout)
        };
        assert_eq!(items.len(), 1);
        assert_eq!(items[0].title, "tests");
        assert_eq!(items[0].minutes(), Some(10.0));
        assert_eq!(items[0].memory_gb(), Some(21.5));
        assert_eq!(
            (board.pool_gb, board.pool_jobs, board.running_count),
            (27, 24, 1)
        );
    }

    #[test]
    fn shared_gates_take_slots_and_the_rest_are_free() {
        let ledger = Ledger {
            claims: vec![entry(
                "claim-1.json",
                running("lab-gate-a.service", "ordinary", 4.0, 2, NOW),
            )],
            ..Ledger::default()
        };
        let board = build(&ledger, &[], &Live::default(), HOST, 50, NOW);
        let Layout::Shared {
            slots,
            used_gb,
            used_jobs,
            limit_gb,
            limit_jobs,
        } = &board.layout
        else {
            panic!("{:?}", board.layout)
        };
        assert_eq!(slots.len(), MAX_GATES);
        assert!(slots[0].is_some() && slots[1].is_none() && slots[2].is_none());
        assert_eq!(
            (*used_gb, *used_jobs, *limit_gb, *limit_jobs),
            (4.0, 2, 18, 18)
        );
    }

    #[test]
    fn an_empty_builder_shows_free_slots_and_no_queue() {
        let board = build(&Ledger::default(), &[], &Live::default(), HOST, 0, NOW);
        assert!(
            matches!(&board.layout, Layout::Shared { slots, .. } if slots.iter().all(Option::is_none))
        );
        assert_eq!((board.running_count, board.waiting_count), (0, 0));
    }

    #[test]
    fn the_queue_is_in_priority_then_arrival_order() {
        let ticket = |file: &str, priority: Option<i64>, order: u64| {
            entry(
                file,
                Record {
                    priority,
                    order: Some(Value::from(order)),
                    project: Some(file.into()),
                    ..Record::default()
                },
            )
        };
        let ledger = Ledger {
            tickets: vec![
                ticket("old-normal", Some(50), 1),
                ticket("new-release", Some(100), 9),
                ticket("controller", None, 2),
                ticket("newer-normal", Some(50), 5),
            ],
            ..Ledger::default()
        };
        let board = build(&ledger, &[], &Live::default(), HOST, 50, NOW);
        let order: Vec<&str> = board
            .waiting
            .iter()
            .map(|item| item.project.as_str())
            .collect();
        assert_eq!(
            order,
            vec!["new-release", "old-normal", "controller", "newer-normal"]
        );
    }

    #[test]
    fn a_waiter_shows_its_latest_reason_and_a_dead_one_is_stale() {
        let ledger = Ledger {
            tickets: vec![
                entry(
                    "wait-1",
                    Record {
                        owner: Some("lab-gate-w.service".into()),
                        queued_at: Some(NOW - 120.0),
                        ..Record::default()
                    },
                ),
                entry(
                    "wait-2",
                    Record {
                        owner: Some("lab-gate-dead.service".into()),
                        ..Record::default()
                    },
                ),
            ],
            ..Ledger::default()
        };
        let events = vec![
            Event {
                reason: Some("Both gate slots are occupied".into()),
                ..event("waiting", 1.0, "lab-gate-w.service")
            },
            Event {
                reason: Some("An older gate request is waiting for capacity".into()),
                ..event("waiting", 2.0, "lab-gate-w.service")
            },
        ];
        let live = Live {
            states: HashMap::from([
                (
                    "lab-gate-w.service".to_string(),
                    UnitInfo {
                        active: true,
                        bound_by: vec![],
                    },
                ),
                ("lab-gate-dead.service".to_string(), UnitInfo::default()),
            ]),
            ..Live::default()
        };
        let board = build(&ledger, &events, &live, HOST, 0, NOW);
        assert_eq!(
            board.waiting[0].reason(),
            Some("An older gate request is waiting for capacity")
        );
        assert_eq!(board.waiting[0].minutes(), Some(2.0));
        assert!(!board.waiting[0].stale);
        // A dead waiter no longer waits: it is listed apart and not counted.
        assert_eq!((board.waiting.len(), board.waiting_count), (1, 1));
        assert!(board.stale[0].stale);
        assert_eq!(board.stale[0].title, "no description recorded");
    }

    #[test]
    fn a_phased_gate_shows_its_done_and_running_phases_but_not_old_work() {
        let job = "lab-job-gate.service";
        let events = vec![
            queued(100.0, "lab-gate-old.service", job, "earlier run"),
            ended(200.0, "lab-gate-old.service", 1),
            queued(5_000.0, "lab-gate-fmt.service", job, "format"),
            event("admitted", 5_010.0, "lab-gate-fmt.service"),
            ended(5_070.0, "lab-gate-fmt.service", 0),
            queued(5_080.0, "lab-gate-lint.service", job, "clippy"),
            ended(5_900.0, "lab-gate-lint.service", 0),
            queued(5_910.0, "lab-gate-tests.service", job, "tests"),
            event("admitted", 6_000.0, "lab-gate-tests.service"),
        ];
        let ledger = Ledger {
            claims: vec![entry(
                "claim-1",
                Record {
                    caller: Some(job.into()),
                    label: Some("tests".into()),
                    ..running("lab-gate-tests.service", "exclusive", 27.0, 24, 6_000.0)
                },
            )],
            ..Ledger::default()
        };
        let board = build(&ledger, &events, &Live::default(), HOST, 0, NOW);
        let Layout::Exclusive { items } = &board.layout else {
            panic!()
        };
        let phases: Vec<(&str, PhaseState)> = items[0]
            .phases
            .iter()
            .map(|p| (p.title.as_str(), p.state))
            .collect();
        assert_eq!(
            phases,
            vec![
                ("format", PhaseState::Done),
                ("clippy", PhaseState::Done),
                ("tests", PhaseState::Running)
            ]
        );
    }

    #[test]
    fn a_stale_claim_neither_runs_nor_chooses_the_layout() {
        let ledger = Ledger {
            claims: vec![entry(
                "claim-1",
                running("lab-gate-dead.service", "exclusive", 27.0, 24, NOW - 60.0),
            )],
            ..Ledger::default()
        };
        let live = Live {
            states: HashMap::from([("lab-gate-dead.service".to_string(), UnitInfo::default())]),
            ..Live::default()
        };
        let board = build(&ledger, &[], &live, HOST, 0, NOW);
        assert_eq!(board.running_count, 0);
        assert!(
            matches!(&board.layout, Layout::Shared { slots, .. } if slots.iter().all(Option::is_none))
        );
        assert_eq!(board.stale.len(), 1);
    }

    #[test]
    fn agents_sharing_a_caller_unit_do_not_join_each_others_phases() {
        // Every agent shell runs in paseo.service; only caller, directory and agent together name the work.
        let shell = "paseo.service";
        let at = |owner: &str, at: f64, cwd: &str, agent: &str, label: &str| Event {
            cwd: Some(cwd.into()),
            paseo_agent: Some(agent.into()),
            ..queued(at, owner, shell, label)
        };
        let events = vec![
            at(
                "lab-gate-a1.service",
                1_000.0,
                "/w/order-up",
                "agent-a",
                "check",
            ),
            ended(1_100.0, "lab-gate-a1.service", 0),
            at(
                "lab-gate-b1.service",
                1_050.0,
                "/w/demo",
                "agent-b",
                "clippy",
            ),
            at(
                "lab-gate-b2.service",
                1_060.0,
                "/w/demo",
                "agent-b",
                "tests",
            ),
            at(
                "lab-gate-a2.service",
                1_120.0,
                "/w/order-up",
                "agent-a",
                "suite",
            ),
        ];
        let ticket = |owner: &str, cwd: &str, agent: &str| Record {
            owner: Some(owner.into()),
            caller: Some(shell.into()),
            cwd: Some(cwd.into()),
            paseo_agent: Some(agent.into()),
            ..Record::default()
        };
        let ledger = Ledger {
            tickets: vec![
                entry(
                    "wait-1",
                    ticket("lab-gate-b2.service", "/w/demo", "agent-b"),
                ),
                entry(
                    "wait-2",
                    ticket("lab-gate-a2.service", "/w/order-up", "agent-a"),
                ),
            ],
            ..Ledger::default()
        };
        let board = build(&ledger, &events, &Live::default(), HOST, 0, NOW);
        // b1 never ended, so b2 is concurrent work, not its next phase.
        assert!(board.waiting[0].phases.is_empty());
        let phases: Vec<(&str, PhaseState)> = board.waiting[1]
            .phases
            .iter()
            .map(|p| (p.title.as_str(), p.state))
            .collect();
        assert_eq!(
            phases,
            vec![("check", PhaseState::Done), ("suite", PhaseState::Waiting)]
        );
    }

    #[test]
    fn a_reused_owner_name_starts_a_new_admission() {
        let events = vec![
            queued(
                1_000.0,
                "lab-gate-fixed.service",
                "lab-job-x.service",
                "first run",
            ),
            ended(1_100.0, "lab-gate-fixed.service", 1),
            queued(
                5_000.0,
                "lab-gate-fixed.service",
                "lab-job-x.service",
                "second run",
            ),
            event("admitted", 5_010.0, "lab-gate-fixed.service"),
        ];
        let ledger = Ledger {
            claims: vec![entry(
                "claim-1",
                running("lab-gate-fixed.service", "ordinary", 2.0, 2, 5_010.0),
            )],
            ..Ledger::default()
        };
        let board = build(&ledger, &events, &Live::default(), HOST, 0, NOW);
        assert_eq!(board.recent.len(), 1, "only the first run ended");
        assert_eq!(board.recent[0].title, "first run");
        // The second run's admission belongs to the second run, not to the first one.
        assert_eq!(board.recent[0].ran_minutes, None);
    }

    #[test]
    fn extreme_recorded_numbers_neither_panic_nor_reorder_the_queue() {
        let ticket = |file: &str, priority: i64, order: u64| {
            entry(
                file,
                Record {
                    project: Some(file.into()),
                    priority: Some(priority),
                    order: Some(Value::from(order)),
                    ..Record::default()
                },
            )
        };
        let ledger = Ledger {
            claims: vec![
                entry(
                    "claim-1",
                    running("lab-gate-a.service", "ordinary", 1.0, u64::MAX, NOW),
                ),
                entry(
                    "claim-2",
                    running("lab-gate-b.service", "ordinary", 1.0, u64::MAX, NOW),
                ),
            ],
            tickets: vec![ticket("lowest", i64::MIN, 1), ticket("normal", 50, 2)],
            ..Ledger::default()
        };
        let events = vec![
            queued(1.0, "lab-gate-z.service", "c", "killed"),
            ended(2.0, "lab-gate-z.service", i64::MIN),
        ];
        let board = build(&ledger, &events, &Live::default(), HOST, 0, NOW);
        let order: Vec<&str> = board
            .waiting
            .iter()
            .map(|item| item.project.as_str())
            .collect();
        assert_eq!(order, vec!["normal", "lowest"]);
        assert!(matches!(
            board.layout,
            Layout::Shared {
                used_jobs: u64::MAX,
                ..
            }
        ));
        assert_eq!(
            board.recent[0].outcome,
            "stopped by signal 9223372036854775808"
        );
    }

    #[test]
    fn a_single_admission_has_no_phase_trail() {
        let events = vec![queued(
            NOW - 60.0,
            "lab-gate-a.service",
            "lab-job-x.service",
            "check",
        )];
        let ledger = Ledger {
            tickets: vec![entry(
                "wait-1",
                Record {
                    caller: Some("lab-job-x.service".into()),
                    owner: Some("lab-gate-a.service".into()),
                    ..Record::default()
                },
            )],
            ..Ledger::default()
        };
        assert!(
            build(&ledger, &events, &Live::default(), HOST, 0, NOW).waiting[0]
                .phases
                .is_empty()
        );
    }

    #[test]
    fn recent_work_is_newest_first_with_outcome_and_run_time() {
        let events = vec![
            queued(1_000.0, "lab-gate-a.service", "c", "format"),
            event("admitted", 1_060.0, "lab-gate-a.service"),
            ended(1_180.0, "lab-gate-a.service", 0),
            queued(2_000.0, "lab-gate-b.service", "c", "tests"),
            ended(2_100.0, "lab-gate-b.service", -9),
            queued(3_000.0, "lab-gate-c.service", "d", "lint"),
            Event {
                during: Some("queued".into()),
                ..event("cancelled", 3_100.0, "lab-gate-c.service")
            },
            queued(4_000.0, "lab-gate-d.service", "d", "vms"),
            Event {
                error: Some("Builder reservation is active".into()),
                ..event("error", 4_100.0, "lab-gate-d.service")
            },
        ];
        let board = build(&Ledger::default(), &events, &Live::default(), HOST, 0, NOW);
        let summary: Vec<(&str, &str, bool)> = board
            .recent
            .iter()
            .map(|f| (f.title.as_str(), f.outcome.as_str(), f.ok))
            .collect();
        assert_eq!(
            summary,
            vec![
                ("vms", "error: Builder reservation is active", false),
                ("lint", "cancelled while queued", false),
                ("tests", "stopped by signal 9", false),
                ("format", "exit 0", true),
            ]
        );
        assert_eq!(board.recent[3].ran_minutes, Some(2.0));
        assert_eq!(board.recent[3].ago_minutes, (NOW - 1_180.0) / 60.0);
    }

    #[test]
    fn titles_prefer_the_label_then_the_command_then_the_run() {
        assert_eq!(title(Some("tests"), Some("cargo test"), None), "tests");
        assert_eq!(title(None, Some("cargo test"), None), "cargo test");
        assert_eq!(
            title(Some(""), None, Some(&Value::from("run-7"))),
            "order up run run-7"
        );
        assert_eq!(
            title(
                None,
                Some("/run/current-system/sw/bin/python3 /repo/scripts/gate_phase.py --worker /tmp/u.json -- cargo test --locked"),
                None,
            ),
            "cargo test --locked"
        );
        assert_eq!(
            title(None, Some("x".repeat(200).as_str()), None)
                .chars()
                .count(),
            TITLE_LIMIT
        );
        let record = Record {
            label: Some("tests".into()),
            command: Some("cargo nextest run".into()),
            cwd: Some("/home/u/repos/demo-rf3".into()),
            ..Record::default()
        };
        let shown = item(&record, 0, NOW, false);
        assert_eq!(shown.command.as_deref(), Some("cargo nextest run"));
        assert_eq!(shown.place.as_deref(), Some("demo-rf3"));
        assert_eq!(
            item(
                &Record {
                    command: Some("cargo test".into()),
                    ..Record::default()
                },
                0,
                NOW,
                false
            )
            .command,
            None
        );
    }

    #[test]
    fn empty_shared_layout_uses_positive_zero_gb() {
        let board = build(&Ledger::default(), &[], &Live::default(), HOST, 0, NOW);
        let Layout::Shared { used_gb, .. } = board.layout else {
            panic!("expected shared layout");
        };
        assert_eq!(used_gb, 0.0);
        assert!(!used_gb.is_sign_negative(), "must not be -0.0");
        assert!(!board.gate_full);
        assert_eq!(board.coding_signal, SignalState::Idle);
        assert_eq!(board.gate_signal, SignalState::Idle);
    }

    #[test]
    fn work_units_separate_coding_queued_and_verifying_without_duplication_and_build_paseo_links() {
        let ledger = Ledger {
            claims: vec![entry(
                "claim-1-a.json",
                Record {
                    project: Some("example/demo".into()),
                    lane: Some("ordinary".into()),
                    mem_gb: Some(2.0),
                    jobs: Some(2),
                    owner: Some("lab-gate-a.service".into()),
                    label: Some("clippy".into()),
                    branch: Some("feat/tiktok-shop".into()),
                    paseo_agent: Some("agent-verifying".into()),
                    admitted_at: Some(NOW - 120.0),
                    ..Record::default()
                },
            )],
            tickets: vec![entry(
                "wait-0001-b.json",
                Record {
                    project: Some("example/order-up".into()),
                    lane: Some("ordinary".into()),
                    mem_gb: Some(2.0),
                    jobs: Some(2),
                    owner: Some("lab-gate-b.service".into()),
                    label: Some("tests".into()),
                    paseo_agent: Some("agent-queued".into()),
                    queued_at: Some(NOW - 180.0),
                    ..Record::default()
                },
            )],
            unreadable: vec![],
        };
        let events = vec![Event {
            event: "queued".into(),
            at: NOW - 600.0,
            owner: Some("lab-gate-prev.service".into()),
            project: Some("example/demo".into()),
            branch: Some("fix/suspended-tiktok".into()),
            paseo_agent: Some("agent-coding".into()),
            ..Event::default()
        }];
        let live = Live {
            agents: vec![
                PaseoAgent {
                    id: "agent-verifying".into(),
                    title: Some("TikTok Shop OAuth".into()),
                    provider: Some("antigravity".into()),
                    model: Some("gemini-4-neon".into()),
                    status: "running".into(),
                    last_activity_at: Some(NOW - 30.0),
                    ..PaseoAgent::default()
                },
                PaseoAgent {
                    id: "agent-queued".into(),
                    title: Some("order up plugin".into()),
                    provider: Some("claude".into()),
                    model: Some("claude-opus-5-5".into()),
                    status: "running".into(),
                    last_activity_at: Some(NOW - 60.0),
                    ..PaseoAgent::default()
                },
                PaseoAgent {
                    id: "agent-coding".into(),
                    title: Some("Fix suspended workspace lock".into()),
                    provider: Some("antigravity".into()),
                    model: Some("gemini-4-neon".into()),
                    cwd: Some("/home/operator/repos/investigation".into()),
                    status: "running".into(),
                    last_activity_at: Some(NOW - 90.0),
                    ..PaseoAgent::default()
                },
                PaseoAgent {
                    id: "agent-needs-you".into(),
                    title: Some("Approve approach".into()),
                    provider: Some("claude".into()),
                    model: Some("claude-opus-5-5".into()),
                    status: "idle".into(),
                    requires_attention: true,
                    attention_reason: Some("Waiting for your call".into()),
                    workstream: Some("LAB-84".into()),
                    order_up_project: Some("example/order-up".into()),
                    order_up_title: Some("Work units on board".into()),
                    last_activity_at: Some(NOW - 240.0),
                    ..PaseoAgent::default()
                },
                PaseoAgent {
                    id: "agent-error".into(),
                    title: Some("Mutation campaign".into()),
                    provider: Some("codex".into()),
                    model: Some("gpt-6.2-sol".into()),
                    status: "error".into(),
                    last_activity_at: Some(NOW - 300.0),
                    ..PaseoAgent::default()
                },
                PaseoAgent {
                    id: "agent-archived".into(),
                    title: Some("Old session".into()),
                    status: "running".into(),
                    archived: true,
                    ..PaseoAgent::default()
                },
            ],
            paseo_url: Some("https://paseo.example.test".into()),
            paseo_server_id: Some("srv_DemoBuilder1".into()),
            paseo_memory: Some(ServiceMemory {
                used_gb: 6.5,
                max_gb: Some(10.0),
            }),
            ..Live::default()
        };

        let board = build(&ledger, &events, &live, HOST, 50, NOW);
        // 3 on coding bench (error, needs_you, coding); verifying & queued moved to their stations.
        assert_eq!(board.coding_count, 3);
        assert_eq!(board.work_units.len(), 5);
        assert_eq!(board.attention_count, 1);
        assert_eq!(board.error_count, 1);
        // Highest priority Andon on the coding bench is Stopped (error).
        assert_eq!(board.coding_signal, SignalState::Stopped);
        assert_eq!(board.gate_signal, SignalState::Moving);
        assert_eq!(board.queue_oldest_minutes, Some(3.0));
        assert_eq!(board.paseo_memory_gb, Some(6.5));
        assert_eq!(board.paseo_memory_max_gb, Some(10.0));

        // Kitchen Brigade sorts Stopped -> Decision -> Moving.
        assert_eq!(board.coding[0].signal, SignalState::Stopped);
        assert_eq!(board.coding[1].signal, SignalState::Decision);
        assert_eq!(board.coding[1].issue_ref.as_deref(), Some("LAB-84"));
        assert_eq!(board.coding[1].title, "Work units on board");
        assert_eq!(board.coding[2].signal, SignalState::Moving);
        // Enriched from recent gate history even though agent cwd is ~/repos/investigation.
        assert_eq!(board.coding[2].project.as_deref(), Some("example/demo"));
        assert_eq!(
            board.coding[2].place.as_deref(),
            Some("fix/suspended-tiktok")
        );
        assert_eq!(
            board.coding[2].paseo_url.as_deref(),
            Some("https://paseo.example.test/h/srv_DemoBuilder1/agent/agent-coding")
        );

        // Running gate item carries its agent's title, model, and Paseo link.
        let Layout::Shared { slots, .. } = &board.layout else {
            panic!("expected shared layout");
        };
        let running = slots[0].as_ref().unwrap();
        assert_eq!(running.agent_title.as_deref(), Some("TikTok Shop OAuth"));
        assert_eq!(running.agent_provider.as_deref(), Some("antigravity"));
        assert_eq!(running.agent_model.as_deref(), Some("gemini-4-neon"));
        assert_eq!(
            running.paseo_url.as_deref(),
            Some("https://paseo.example.test/h/srv_DemoBuilder1/agent/agent-verifying")
        );
        // Waiting gate item also carries its Paseo link.
        assert_eq!(
            board.waiting[0].paseo_url.as_deref(),
            Some("https://paseo.example.test/h/srv_DemoBuilder1/agent/agent-queued")
        );
        // Dot segments and invalid base URLs are rejected by paseo_thread_url.
        assert_eq!(
            paseo_thread_url(
                Some("https://paseo.example.test"),
                Some("srv_DemoBuilder1"),
                ".."
            ),
            None
        );
        assert_eq!(
            paseo_thread_url(
                Some("https://paseo.example.test"),
                Some(".."),
                "agent-coding"
            ),
            None
        );
        assert_eq!(
            paseo_thread_url(
                Some("https:///evil.example"),
                Some("srv_DemoBuilder1"),
                "agent-coding"
            ),
            None
        );
        assert_eq!(
            paseo_app_deep_link(Some("srv_test123"), "agent-coding").as_deref(),
            Some("paseo://h/srv_test123/agent/agent-coding")
        );
        assert_eq!(paseo_app_deep_link(Some(".."), "agent-coding"), None);
    }

    #[test]
    fn gate_parked_finished_agents_do_not_raise_false_human_call_signals() {
        let ledger = Ledger {
            claims: vec![entry(
                "claim-1-a.json",
                Record {
                    project: Some("acme/app".into()),
                    lane: Some("ordinary".into()),
                    mem_gb: Some(14.0),
                    jobs: Some(14),
                    owner: Some("lab-gate-a.service".into()),
                    caller: Some("lab-job-app-check.service".into()),
                    command: Some("bash -euo pipefail -c 'cd /repo && cargo test'".into()),
                    paseo_agent: Some("agent-verifying".into()),
                    admitted_at: Some(NOW - 300.0),
                    ..Record::default()
                },
            )],
            tickets: vec![
                entry(
                    "wait-0001-b.json",
                    Record {
                        project: Some("acme/worker".into()),
                        lane: Some("ordinary".into()),
                        mem_gb: Some(6.0),
                        jobs: Some(6),
                        owner: Some("lab-gate-b.service".into()),
                        caller: Some("lab-job-worker-2.service".into()),
                        command: Some("bash -lc 'set -euo pipefail; cargo clippy'".into()),
                        paseo_agent: Some("agent-queued-finished".into()),
                        queued_at: Some(NOW - 1020.0),
                        ..Record::default()
                    },
                ),
                entry(
                    "wait-0002-c.json",
                    Record {
                        project: Some("acme/service".into()),
                        lane: Some("ordinary".into()),
                        mem_gb: Some(4.0),
                        jobs: Some(4),
                        owner: Some("lab-gate-c.service".into()),
                        caller: Some("lab-job-service-1.service".into()),
                        paseo_agent: Some("agent-queued-permission".into()),
                        queued_at: Some(NOW - 600.0),
                        ..Record::default()
                    },
                ),
            ],
            unreadable: vec![],
        };
        let live = Live {
            agents: vec![
                PaseoAgent {
                    id: "agent-verifying".into(),
                    status: "idle".into(),
                    requires_attention: true,
                    attention_reason: Some("finished".into()),
                    ..PaseoAgent::default()
                },
                PaseoAgent {
                    id: "agent-queued-finished".into(),
                    status: "idle".into(),
                    requires_attention: true,
                    attention_reason: Some("finished".into()),
                    ..PaseoAgent::default()
                },
                PaseoAgent {
                    id: "agent-queued-permission".into(),
                    status: "idle".into(),
                    requires_attention: true,
                    attention_reason: Some("permission".into()),
                    ..PaseoAgent::default()
                },
                PaseoAgent {
                    id: "agent-coding-done".into(),
                    title: Some("Ready for human review".into()),
                    status: "idle".into(),
                    requires_attention: true,
                    attention_reason: Some("finished".into()),
                    ..PaseoAgent::default()
                },
            ],
            agents_memory: Some(ServiceMemory {
                used_gb: 3.9,
                max_gb: Some(10.0),
            }),
            ..Live::default()
        };
        let board = build(&ledger, &[], &live, HOST, 50, NOW);
        // Only the coding-bench finished agent and the permission-blocked queued agent count.
        assert_eq!(board.attention_count, 2);
        assert_eq!(board.coding[0].signal, SignalState::Decision);
        assert_eq!(board.waiting[0].signal, SignalState::Waiting);
        assert_eq!(board.waiting[0].attention_reason, None);
        assert_eq!(board.waiting[1].signal, SignalState::Decision);
        assert_eq!(
            board.waiting[1].attention_reason.as_deref(),
            Some("permission")
        );
        // Slots 2-3 are capacity-blocked because 14/18 GiB + 14/18 jobs leaves 4 GiB, 4 jobs < 6 GiB, 6 jobs.
        assert!(board.gate_blocked);
        assert!(board.gate_full);
        assert!(
            board
                .next_wait_summary
                .as_deref()
                .is_some_and(|s| s.contains("4 GiB, 4 jobs left") && s.contains("6 GiB, 6 jobs")),
            "{:?}",
            board.next_wait_summary
        );
        // Clean job names extracted from lab-job-* callers while preserving raw commands.
        let Layout::Shared { slots, .. } = &board.layout else {
            panic!("expected shared layout");
        };
        assert_eq!(slots[0].as_ref().unwrap().title, "app-check");
        assert!(slots[0].as_ref().unwrap().command.is_some());
        assert_eq!(board.waiting[0].title, "worker-2");
        assert_eq!(board.agents_memory_gb, Some(3.9));
        assert_eq!(board.agents_memory_max_gb, Some(10.0));
    }

    #[test]
    fn gate_title_strips_nix_hashes_extracts_deploy_sha_and_summarizes_shell_wrappers() {
        assert_eq!(
            gate_title(
                None,
                Some("/nix/store/fmhx9b2xb278xdh0nnz696qvkzwrxwxh-lab-nixos-deploy-build-gated /run/x"),
                Some("lab-nixos-deploy-build@cd6eb8f32bd8bf4494bc2333f082af3aa6f28141.service"),
                None,
            ),
            "nixos-deploy-build @cd6eb8f"
        );
        assert_eq!(
            gate_title(
                None,
                Some("nix build --no-link '/nix/store/b6nigk3gzm6dya6rvc1jw6yl8g4jxm5f-nixos-system-host'"),
                None,
                None,
            ),
            "nix build --no-link nixos-system-host"
        );
        assert_eq!(
            gate_title(
                None,
                Some("bash -euo pipefail -c 'cd /repo && cargo fmt --check && cargo clippy && cargo test'"),
                Some("paseo.service"),
                None,
            ),
            "cargo fmt · cargo clippy · cargo test"
        );
        assert_eq!(
            gate_title(
                None,
                Some("nix develop -c bash /home/user/repo/scripts/crap.sh --checkout /home/user/repo --phase tests"),
                None,
                None,
            ),
            "crap.sh · tests"
        );
        assert_eq!(
            gate_title(
                None,
                Some("nix develop -c cargo fmt -p device -p orch-auth -p orch-billing -p orch-core -- --check"),
                None,
                None,
            ),
            "cargo fmt"
        );
        assert_eq!(
            gate_title(
                None,
                Some("nix build -L --no-link --max-jobs 1 --cores 4 '.#checks.x86_64-linux.deployment-smoke'"),
                None,
                None,
            ),
            "nix build .#deployment-smoke"
        );
        // Word-boundary clipping avoids mid-word chopping like "exma…" or "it'…".
        assert_eq!(
            clip(
                "mind working through switching to sole-writer using the example",
                60
            ),
            "mind working through switching to sole-writer using the…"
        );
    }

    #[test]
    fn preserves_gate_agent_link_projects_companion_bench_agent_and_enriches_recent_and_queue() {
        let ledger = Ledger {
            claims: vec![entry(
                "claim-1-a.json",
                Record {
                    project: Some("acme/app".into()),
                    lane: Some("ordinary".into()),
                    mem_gb: Some(14.0),
                    jobs: Some(14),
                    owner: Some("lab-gate-a.service".into()),
                    caller: Some("lab-job-app-gate.service".into()),
                    paseo_agent: Some("agent-gate".into()),
                    admitted_at: Some(NOW - 120.0),
                    ..Record::default()
                },
            )],
            tickets: vec![
                entry(
                    "wait-0001-b.json",
                    Record {
                        project: Some("acme/worker".into()),
                        lane: Some("exclusive".into()),
                        owner: Some("lab-gate-b.service".into()),
                        caller: Some("lab-job-worker-1.service".into()),
                        queued_at: Some(NOW - 300.0),
                        ..Record::default()
                    },
                ),
                entry(
                    "wait-0002-c.json",
                    Record {
                        project: Some("acme/service".into()),
                        lane: Some("ordinary".into()),
                        mem_gb: Some(4.0),
                        jobs: Some(4),
                        owner: Some("lab-gate-c.service".into()),
                        caller: Some("lab-job-service-1.service".into()),
                        queued_at: Some(NOW - 180.0),
                        ..Record::default()
                    },
                ),
            ],
            unreadable: vec![],
        };
        let events = vec![
            Event {
                event: "waiting".into(),
                at: NOW - 290.0,
                owner: Some("lab-gate-b.service".into()),
                reason: Some("Both gate slots are occupied".into()),
                ..Event::default()
            },
            Event {
                event: "waiting".into(),
                at: NOW - 170.0,
                owner: Some("lab-gate-c.service".into()),
                reason: Some(GENERIC_OLDER_WAIT.into()),
                ..Event::default()
            },
            Event {
                event: "queued".into(),
                at: NOW - 900.0,
                owner: Some("lab-gate-prev1.service".into()),
                project: Some("acme/app".into()),
                label: Some("check-1".into()),
                lane: Some("ordinary".into()),
                paseo_agent: Some("agent-gate".into()),
                ..Event::default()
            },
            Event {
                event: "finished".into(),
                at: NOW - 800.0,
                owner: Some("lab-gate-prev1.service".into()),
                exit: Some(1),
                ..Event::default()
            },
            Event {
                event: "queued".into(),
                at: NOW - 700.0,
                owner: Some("lab-gate-prev2.service".into()),
                project: Some("acme/app".into()),
                label: Some("check-2".into()),
                lane: Some("exclusive".into()),
                paseo_agent: Some("agent-gate".into()),
                ..Event::default()
            },
            Event {
                event: "finished".into(),
                at: NOW - 600.0,
                owner: Some("lab-gate-prev2.service".into()),
                exit: Some(101),
                ..Event::default()
            },
        ];
        let live = Live {
            agents: vec![
                PaseoAgent {
                    id: "agent-gate".into(),
                    workstream: Some("ACME-9".into()),
                    status: "idle".into(),
                    ..PaseoAgent::default()
                },
                PaseoAgent {
                    id: "agent-companion".into(),
                    workstream: Some("ACME-9".into()),
                    status: "running".into(),
                    requires_attention: true,
                    attention_reason: Some("permission".into()),
                    kitchen_run: Some("run-42".into()),
                    ..PaseoAgent::default()
                },
            ],
            paseo_url: Some("https://paseo.example.test".into()),
            paseo_server_id: Some("srv_test123".into()),
            ..Live::default()
        };

        let board = build(&ledger, &events, &live, HOST, 50, NOW);
        // Gate slot must keep its own agent link (agent-gate), not agent-companion!
        let Layout::Shared { slots, .. } = &board.layout else {
            panic!("expected shared layout");
        };
        assert_eq!(
            slots[0].as_ref().unwrap().paseo_app_url.as_deref(),
            Some("paseo://h/srv_test123/agent/agent-gate")
        );
        // Companion active/attention agent is projected onto Kitchen Brigade too.
        assert_eq!(board.coding_count, 1);
        assert_eq!(board.coding[0].agents[0].id, "agent-companion");
        assert_eq!(board.coding[0].kitchen_run.as_deref(), Some("run-42"));
        // Queue positions & clean non-contradictory display_reason.
        assert_eq!(board.waiting[0].queue_position(), Some(1));
        assert_eq!(
            board.waiting[0].display_reason(),
            Some("Draining for #1 (acme/worker) — needs whole builder")
        );
        assert_eq!(board.waiting[1].queue_position(), Some(2));
        assert_eq!(
            board.waiting[1].display_reason(),
            Some("Behind #1 (whole-builder gate)")
        );
        // Repeat failures & enriched recent gates.
        assert_eq!(
            board.repeat_failures,
            vec![RepeatFailure {
                project: "acme/app".into(),
                count: 2
            }]
        );
        assert_eq!(
            board.recent[0].paseo_app_url.as_deref(),
            Some("paseo://h/srv_test123/agent/agent-gate")
        );
        assert_eq!(board.recent[0].lane.as_deref(), Some("exclusive"));
        assert_eq!(board.paseo_server_id.as_deref(), Some("srv_test123"));
    }

    #[test]
    fn step_timings_flow_through_items_phases_and_recent_medians() {
        let ledger = Ledger {
            claims: vec![entry(
                "claim-phase2.json",
                Record {
                    project: Some("acme/app".into()),
                    lane: Some("ordinary".into()),
                    mem_gb: Some(4.0),
                    jobs: Some(4),
                    owner: Some("lab-gate-p2.service".into()),
                    caller: Some("lab-job-run.service".into()),
                    cwd: Some("/work/app".into()),
                    label: Some("tests".into()),
                    admitted_at: Some(NOW - 180.0),
                    // Intentionally omit queued_at to verify History fallback.
                    queued_at: None,
                    ..Record::default()
                },
            )],
            tickets: vec![],
            unreadable: vec![],
        };
        let events = vec![
            Event {
                event: "queued".into(),
                at: NOW - 600.0,
                owner: Some("lab-gate-p1.service".into()),
                project: Some("acme/app".into()),
                caller: Some("lab-job-run.service".into()),
                cwd: Some("/work/app".into()),
                label: Some("format".into()),
                ..Event::default()
            },
            Event {
                event: "admitted".into(),
                at: NOW - 540.0,
                owner: Some("lab-gate-p1.service".into()),
                ..Event::default()
            },
            Event {
                event: "finished".into(),
                at: NOW - 420.0,
                owner: Some("lab-gate-p1.service".into()),
                exit: Some(0),
                ..Event::default()
            },
            Event {
                event: "queued".into(),
                at: NOW - 300.0,
                owner: Some("lab-gate-p2.service".into()),
                project: Some("acme/app".into()),
                caller: Some("lab-job-run.service".into()),
                cwd: Some("/work/app".into()),
                label: Some("tests".into()),
                ..Event::default()
            },
            Event {
                event: "admitted".into(),
                at: NOW - 180.0,
                owner: Some("lab-gate-p2.service".into()),
                ..Event::default()
            },
        ];

        let board = build(&ledger, &events, &Live::default(), HOST, 50, NOW);
        let Layout::Shared { slots, .. } = &board.layout else {
            panic!("expected shared layout");
        };
        let running = slots[0].as_ref().expect("slot 0 occupied");
        assert_eq!(running.minutes(), Some(3.0));
        assert_eq!(running.queued_minutes(), Some(2.0));
        assert_eq!(running.phases.len(), 2);
        assert_eq!(running.phases[0].title, "format");
        assert_eq!(running.phases[0].queued_minutes, Some(1.0));
        assert_eq!(running.phases[0].ran_minutes, Some(2.0));
        assert_eq!(running.phases[1].title, "tests");
        assert_eq!(running.phases[1].queued_minutes, Some(2.0));
        assert_eq!(running.phases[1].ran_minutes, Some(3.0));
        assert_eq!(board.recent.len(), 1);
        assert_eq!(board.recent[0].queued_minutes, Some(1.0));
        assert_eq!(board.recent[0].ran_minutes, Some(2.0));
        assert_eq!(board.recent_median_wait_minutes, Some(1.0));
        assert_eq!(board.recent_median_run_minutes, Some(2.0));

        // median_minutes handles even counts and ignores NaN / negative values.
        assert_eq!(
            median_minutes([f64::NAN, -5.0, 1.0, 2.0, 4.0, 10.0].into_iter()),
            Some(3.0)
        );
        assert_eq!(median_minutes([f64::INFINITY, -1.0].into_iter()), None);
    }

    #[test]
    fn queued_minutes_for_owner_ignores_previously_ended_admission_and_cancelled_tracks_wait() {
        let ledger = Ledger {
            claims: vec![entry(
                "claim-reused.json",
                Record {
                    project: Some("acme/app".into()),
                    lane: Some("ordinary".into()),
                    mem_gb: Some(4.0),
                    jobs: Some(4),
                    owner: Some("lab-gate-reused.service".into()),
                    admitted_at: Some(NOW - 60.0),
                    queued_at: None,
                    ..Record::default()
                },
            )],
            tickets: vec![entry(
                "wait-1-next.json",
                Record {
                    project: Some("acme/app".into()),
                    lane: Some("ordinary".into()),
                    owner: Some("lab-gate-w1.service".into()),
                    caller: Some("lab-job-c.service".into()),
                    cwd: Some("/work/app".into()),
                    label: Some("next".into()),
                    queued_at: Some(NOW - 120.0),
                    ..Record::default()
                },
            )],
            unreadable: vec![],
        };
        let events = vec![
            // Older ended admission sharing the same owner name must not bleed into the new claim.
            Event {
                event: "queued".into(),
                at: NOW - 3600.0,
                owner: Some("lab-gate-reused.service".into()),
                project: Some("acme/app".into()),
                label: Some("old-run".into()),
                ..Event::default()
            },
            Event {
                event: "cancelled".into(),
                at: NOW - 3480.0,
                owner: Some("lab-gate-reused.service".into()),
                during: Some("queued".into()),
                ..Event::default()
            },
            // Two-phase workstream whose second phase is currently waiting.
            Event {
                event: "queued".into(),
                at: NOW - 240.0,
                owner: Some("lab-gate-w0.service".into()),
                project: Some("acme/app".into()),
                caller: Some("lab-job-c.service".into()),
                cwd: Some("/work/app".into()),
                label: Some("fmt".into()),
                ..Event::default()
            },
            Event {
                event: "admitted".into(),
                at: NOW - 240.0,
                owner: Some("lab-gate-w0.service".into()),
                ..Event::default()
            },
            Event {
                event: "finished".into(),
                at: NOW - 180.0,
                owner: Some("lab-gate-w0.service".into()),
                exit: Some(0),
                ..Event::default()
            },
            Event {
                event: "queued".into(),
                at: NOW - 120.0,
                owner: Some("lab-gate-w1.service".into()),
                project: Some("acme/app".into()),
                caller: Some("lab-job-c.service".into()),
                cwd: Some("/work/app".into()),
                label: Some("next".into()),
                ..Event::default()
            },
        ];

        let board = build(&ledger, &events, &Live::default(), HOST, 50, NOW);
        let Layout::Shared { slots, .. } = &board.layout else {
            panic!("expected shared layout");
        };
        assert_eq!(slots[0].as_ref().unwrap().queued_minutes(), None);
        assert_eq!(board.waiting[0].phases.len(), 2);
        assert_eq!(board.waiting[0].phases[1].state, PhaseState::Waiting);
        assert_eq!(board.waiting[0].phases[1].queued_minutes, Some(2.0));
        assert_eq!(board.waiting[0].phases[1].ran_minutes, None);
        // Cancelled-while-queued admission still records its queue wait duration.
        let cancelled = board
            .recent
            .iter()
            .find(|r| r.title == "old-run")
            .expect("cancelled admission in recent");
        assert_eq!(cancelled.queued_minutes, Some(2.0));
        assert_eq!(cancelled.ran_minutes, None);
    }

    #[test]
    fn witness_alerts_surface_live_thrashing_hung_and_long_turns_and_ignore_archived() {
        let mut events = Vec::new();
        for i in 0..3 {
            let owner = format!("thrash-{i}");
            events.push(Event {
                event: "queued".into(),
                at: NOW - 600.0 + (i as f64) * 120.0,
                owner: Some(owner.clone()),
                project: Some("example/coordinator".into()),
                paseo_agent: Some("a-thrash".into()),
                ..Event::default()
            });
            events.push(Event {
                event: "finished".into(),
                at: NOW - 540.0 + (i as f64) * 120.0,
                owner: Some(owner),
                exit: Some(101),
                ..Event::default()
            });
        }
        // Archived thrasher must not alert.
        for i in 0..4 {
            let owner = format!("arch-{i}");
            events.push(Event {
                event: "queued".into(),
                at: NOW - 900.0 + (i as f64) * 60.0,
                owner: Some(owner.clone()),
                project: Some("acme/old".into()),
                paseo_agent: Some("a-archived".into()),
                ..Event::default()
            });
            events.push(Event {
                event: "finished".into(),
                at: NOW - 870.0 + (i as f64) * 60.0,
                owner: Some(owner),
                exit: Some(1),
                ..Event::default()
            });
        }
        // Live hung agent (exit 124).
        events.push(Event {
            event: "queued".into(),
            at: NOW - 300.0,
            owner: Some("hung-1".into()),
            project: Some("example/demo".into()),
            paseo_agent: Some("a-hung".into()),
            ..Event::default()
        });
        events.push(Event {
            event: "finished".into(),
            at: NOW - 200.0,
            owner: Some("hung-1".into()),
            exit: Some(124),
            ..Event::default()
        });

        let live = Live {
            agents: vec![
                PaseoAgent {
                    id: "a-thrash".into(),
                    title: Some("Looping verify".into()),
                    model: Some("gemini-4-neon".into()),
                    status: "running".into(),
                    last_activity_at: Some(NOW - 120.0),
                    ..PaseoAgent::default()
                },
                PaseoAgent {
                    id: "a-archived".into(),
                    title: Some("Archived thrash".into()),
                    status: "idle".into(),
                    archived: true,
                    last_activity_at: Some(NOW - 300.0),
                    ..PaseoAgent::default()
                },
                PaseoAgent {
                    id: "a-hung".into(),
                    title: Some("Hung test".into()),
                    status: "idle".into(),
                    last_activity_at: Some(NOW - 200.0),
                    ..PaseoAgent::default()
                },
                PaseoAgent {
                    id: "a-long".into(),
                    title: Some("Silent deep edit".into()),
                    cwd: Some("/home/operator/Projects/orderup".into()),
                    status: "running".into(),
                    last_activity_at: Some(NOW - 30.0 * 60.0),
                    ..PaseoAgent::default()
                },
            ],
            ..Live::default()
        };

        let board = build(&Ledger::default(), &events, &live, HOST, 50, NOW);
        assert_eq!(board.witness_alerts.len(), 3);
        assert_eq!(board.witness_alerts[0].kind, "thrashing");
        assert_eq!(board.witness_alerts[0].agent_id, "a-thrash");
        assert_eq!(board.witness_alerts[0].fail_streak, 3);
        assert_eq!(board.witness_alerts[1].kind, "hung");
        assert_eq!(board.witness_alerts[1].agent_id, "a-hung");
        assert_eq!(board.witness_alerts[2].kind, "long_turn");
        assert_eq!(board.witness_alerts[2].agent_id, "a-long");
        assert_eq!(
            board.witness_alerts[2].summary,
            "Long coding turn (30m without a gate)"
        );

        // Additional edge cases:
        // - long_turn is suppressed when the agent is already on an active gate
        // - a later exit 0 gate resets fail_streak (even if queued earlier, sorted by end.at)
        // - whitespace-only titles fall back to "agent <short>"
        // - ended/closed agents are ignored and MAX_WITNESS_ALERTS caps at 8
        let mut edge_events = vec![
            Event {
                event: "queued".into(),
                at: NOW - 400.0,
                owner: Some("reset-1".into()),
                project: Some("acme/app".into()),
                paseo_agent: Some("a-reset".into()),
                ..Event::default()
            },
            Event {
                event: "finished".into(),
                at: NOW - 350.0,
                owner: Some("reset-1".into()),
                exit: Some(1),
                ..Event::default()
            },
            Event {
                event: "queued".into(),
                at: NOW - 300.0,
                owner: Some("reset-2".into()),
                project: Some("acme/app".into()),
                paseo_agent: Some("a-reset".into()),
                ..Event::default()
            },
            Event {
                event: "finished".into(),
                at: NOW - 250.0,
                owner: Some("reset-2".into()),
                exit: Some(1),
                ..Event::default()
            },
            Event {
                event: "queued".into(),
                at: NOW - 500.0, // queued earlier, finished LAST -> resets streak!
                owner: Some("reset-ok".into()),
                project: Some("acme/app".into()),
                paseo_agent: Some("a-reset".into()),
                ..Event::default()
            },
            Event {
                event: "finished".into(),
                at: NOW - 100.0,
                owner: Some("reset-ok".into()),
                exit: Some(0),
                ..Event::default()
            },
        ];
        // Add 10 long-running live agents (plus 1 on an active gate, 1 ended, 1 blank-title).
        let mut edge_agents = vec![
            PaseoAgent {
                id: "a-reset".into(),
                title: Some("Recovered".into()),
                status: "idle".into(),
                last_activity_at: Some(NOW - 60.0),
                ..PaseoAgent::default()
            },
            PaseoAgent {
                id: "a-on-gate".into(),
                title: Some("Busy on gate".into()),
                status: "running".into(),
                last_activity_at: Some(NOW - 45.0 * 60.0),
                ..PaseoAgent::default()
            },
            PaseoAgent {
                id: "a-ended".into(),
                title: Some("Ended thread".into()),
                status: "ended".into(),
                last_activity_at: Some(NOW - 45.0 * 60.0),
                ..PaseoAgent::default()
            },
            PaseoAgent {
                id: "blankid12345".into(),
                title: Some("   ".into()),
                status: "running".into(),
                last_activity_at: Some(NOW - 90.0 * 60.0),
                ..PaseoAgent::default()
            },
        ];
        for i in 0..9 {
            edge_agents.push(PaseoAgent {
                id: format!("long-{i}"),
                title: Some(format!("Long worker {i}")),
                status: "running".into(),
                last_activity_at: Some(NOW - (30.0 + i as f64) * 60.0),
                ..PaseoAgent::default()
            });
        }
        // Make ended agent have 3 fails to prove ended status is excluded.
        for i in 0..3 {
            let owner = format!("end-{i}");
            edge_events.push(Event {
                event: "queued".into(),
                at: NOW - 300.0 + (i as f64) * 30.0,
                owner: Some(owner.clone()),
                project: Some("acme/app".into()),
                paseo_agent: Some("a-ended".into()),
                ..Event::default()
            });
            edge_events.push(Event {
                event: "finished".into(),
                at: NOW - 290.0 + (i as f64) * 30.0,
                owner: Some(owner),
                exit: Some(1),
                ..Event::default()
            });
        }
        let edge_ledger = Ledger {
            claims: vec![Entry {
                file: "claim-on-gate.json".into(),
                record: Record {
                    owner: Some("gate-active".into()),
                    project: Some("acme/app".into()),
                    lane: Some("ordinary".into()),
                    paseo_agent: Some("a-on-gate".into()),
                    admitted_at: Some(NOW - 60.0),
                    ..Record::default()
                },
            }],
            tickets: vec![],
            unreadable: vec![],
        };
        let edge_live = Live {
            agents: edge_agents,
            ..Live::default()
        };
        let edge_board = build(&edge_ledger, &edge_events, &edge_live, HOST, 50, NOW);
        assert_eq!(edge_board.witness_alerts.len(), 8);
        assert!(!edge_board
            .witness_alerts
            .iter()
            .any(|a| a.agent_id == "a-on-gate"
                || a.agent_id == "a-reset"
                || a.agent_id == "a-ended"));
        assert_eq!(edge_board.witness_alerts[0].agent_id, "blankid12345");
        assert_eq!(edge_board.witness_alerts[0].title, "agent blankid1");
    }

    #[test]
    fn witness_alerts_ignore_short_compile_loops_until_five_consecutive_fails() {
        let mut events = Vec::new();
        // 4 fast (<15s) compile failures -> no thrashing witness alert yet.
        for i in 0..4 {
            let owner = format!("fast-4-{i}");
            let t = NOW - 300.0 + (i as f64) * 30.0;
            events.push(Event {
                event: "queued".into(),
                at: t,
                owner: Some(owner.clone()),
                project: Some("example/coordinator".into()),
                paseo_agent: Some("a-fast-4".into()),
                ..Event::default()
            });
            events.push(Event {
                event: "admitted".into(),
                at: t + 1.0,
                owner: Some(owner.clone()),
                ..Event::default()
            });
            events.push(Event {
                event: "finished".into(),
                at: t + 3.0, // 2s run
                owner: Some(owner),
                exit: Some(101),
                ..Event::default()
            });
        }
        // 5 fast (<15s) failures -> triggers thrashing alert.
        for i in 0..5 {
            let owner = format!("fast-5-{i}");
            let t = NOW - 300.0 + (i as f64) * 30.0;
            events.push(Event {
                event: "queued".into(),
                at: t,
                owner: Some(owner.clone()),
                project: Some("example/coordinator".into()),
                paseo_agent: Some("a-fast-5".into()),
                ..Event::default()
            });
            events.push(Event {
                event: "admitted".into(),
                at: t + 1.0,
                owner: Some(owner.clone()),
                ..Event::default()
            });
            events.push(Event {
                event: "finished".into(),
                at: t + 3.0, // 2s run
                owner: Some(owner),
                exit: Some(101),
                ..Event::default()
            });
        }

        let live = Live {
            agents: vec![
                PaseoAgent {
                    id: "a-fast-4".into(),
                    title: Some("Incremental compile fixes".into()),
                    status: "running".into(),
                    last_activity_at: Some(NOW - 30.0),
                    ..PaseoAgent::default()
                },
                PaseoAgent {
                    id: "a-fast-5".into(),
                    title: Some("Stuck fast loop".into()),
                    status: "running".into(),
                    last_activity_at: Some(NOW - 30.0),
                    ..PaseoAgent::default()
                },
            ],
            ..Live::default()
        };
        let board = build(&Ledger::default(), &events, &live, HOST, 50, NOW);
        assert_eq!(board.witness_alerts.len(), 1);
        assert_eq!(board.witness_alerts[0].agent_id, "a-fast-5");
        assert_eq!(board.witness_alerts[0].kind, "thrashing");
        assert_eq!(board.witness_alerts[0].fail_streak, 5);
    }

    #[test]
    fn remote_capacity_view_drives_board_limits_usage_and_verdict_consistently() {
        use order_up_core::capacity::{
            CapacityBackend, CapacityLimits, CapacityScope, CapacityUsage, CapacityVerdict,
            CapacityView,
        };

        let mut view = CapacityView {
            backend: CapacityBackend::KubernetesClaims,
            source: "buzz-agent-staging".into(),
            scope: CapacityScope::Verification,
            observed_at: NOW as i64 - 10,
            limits: CapacityLimits {
                concurrent: Some(4),
                cpu_millis: Some(16_000),
                mem_mib: Some(64 * 1024),
                pods: Some(8),
            },
            usage: CapacityUsage {
                running: 2,
                pending: 1,
                reserved: 0,
                cpu_millis: 4_000,
                mem_mib: 16 * 1024,
                pods: 3,
            },
            verdict: CapacityVerdict::Available,
            fresh_after_secs: 120,
        };

        let decoy_host = Host {
            cores: 99,
            mem_total_gb: 512,
        };
        let live = Live {
            capacity: Some(view.clone()),
            ..Live::default()
        };
        let board = build(&Ledger::default(), &[], &live, decoy_host, 50, NOW);
        assert_eq!(board.cores, 16);
        assert_eq!(board.mem_total_gb, 64);
        assert_eq!(board.pool_gb, 64);
        assert_eq!(board.pool_jobs, 4);
        assert_eq!(board.running_count, 2);
        assert_eq!(board.waiting_count, 1);
        assert!(!board.gate_full);
        assert!(!board.gate_blocked);
        assert_eq!(board.next_wait_summary, None);
        let cap = board.capacity.as_ref().expect("capacity view attached");
        assert_eq!(cap.observed_at, NOW as i64 - 10);
        assert_eq!(cap.verdict, CapacityVerdict::Available);

        // Changing the effective limit once in CapacityView updates the board immediately.
        view.limits.concurrent = Some(6);
        view.limits.mem_mib = Some(96 * 1024);
        view.verdict = CapacityVerdict::QuotaExhausted {
            quota: "worker-pods".into(),
            dim: "sandboxclaims".into(),
        };
        let updated = build(
            &Ledger::default(),
            &[],
            &Live {
                capacity: Some(view.clone()),
                ..Live::default()
            },
            decoy_host,
            50,
            NOW,
        );
        assert_eq!(updated.pool_jobs, 6);
        assert_eq!(updated.pool_gb, 96);
        assert!(updated.gate_full);
        assert!(updated.gate_blocked);
        assert!(updated
            .next_wait_summary
            .as_deref()
            .is_some_and(|s| s.contains("worker-pods")));

        // A stale CapacityView fails closed on the board too.
        view.verdict = CapacityVerdict::Available;
        view.observed_at = NOW as i64 - 300;
        let stale = build(
            &Ledger::default(),
            &[],
            &Live {
                capacity: Some(view),
                ..Live::default()
            },
            decoy_host,
            50,
            NOW,
        );
        assert!(stale.gate_full);
        assert!(matches!(
            stale.capacity.as_ref().unwrap().verdict,
            CapacityVerdict::Stale { .. }
        ));
    }

    #[test]
    fn gate_item_state_preserves_flat_board_ui_json_wire_format() {
        let ledger = Ledger {
            claims: vec![entry(
                "claim-1.json",
                Record {
                    queued_at: Some(NOW - 300.0),
                    ..running("lab-gate-run.service", "ordinary", 8.0, 4, NOW - 180.0)
                },
            )],
            tickets: vec![entry(
                "ticket-1.json",
                Record {
                    project: Some("example/demo".into()),
                    lane: Some("exclusive".into()),
                    priority: Some(50),
                    owner: Some("lab-gate-wait.service".into()),
                    queued_at: Some(NOW - 120.0),
                    ..Record::default()
                },
            )],
            ..Ledger::default()
        };
        let events = vec![Event {
            reason: Some(GENERIC_OLDER_WAIT.into()),
            ..event("waiting", NOW - 60.0, "lab-gate-wait.service")
        }];
        let live = Live {
            memory_gb: HashMap::from([("lab-gate-run.service".to_string(), 4.5)]),
            ..Live::default()
        };
        let board = build(&ledger, &events, &live, HOST, 50, NOW);
        let wire = serde_json::to_value(&board).unwrap();

        let running_json = &wire["layout"]["slots"][0];
        assert_eq!(running_json["was_running"], true);
        assert_eq!(running_json["minutes"], 3.0);
        assert_eq!(running_json["queued_minutes"], 2.0);
        assert_eq!(running_json["memory_gb"], 4.5);
        assert_eq!(running_json["reason"], Value::Null);
        assert_eq!(running_json["queue_position"], Value::Null);
        assert_eq!(running_json["display_reason"], Value::Null);
        assert!(running_json.get("state").is_none());

        let waiting_json = &wire["waiting"][0];
        assert_eq!(waiting_json["was_running"], false);
        assert_eq!(waiting_json["minutes"], 2.0);
        assert_eq!(waiting_json["queued_minutes"], 2.0);
        assert_eq!(waiting_json["memory_gb"], Value::Null);
        assert_eq!(waiting_json["reason"], GENERIC_OLDER_WAIT);
        assert_eq!(waiting_json["queue_position"], 1);
        assert!(waiting_json["display_reason"].is_string());
        assert!(waiting_json.get("state").is_none());
    }

    #[test]
    fn closed_ended_and_finished_run_workers_never_inflate_attention_or_coding() {
        let live = Live {
            agents: vec![
                PaseoAgent {
                    id: "closed-finished".into(),
                    title: Some("Old closed chat".into()),
                    status: "closed".into(),
                    requires_attention: true,
                    attention_reason: Some("finished".into()),
                    last_activity_at: Some(NOW - 86_400.0),
                    ..PaseoAgent::default()
                },
                PaseoAgent {
                    id: "closed-error".into(),
                    title: Some("Old closed errored chat".into()),
                    status: "closed".into(),
                    requires_attention: true,
                    attention_reason: Some("error".into()),
                    last_activity_at: Some(NOW - 172_800.0),
                    ..PaseoAgent::default()
                },
                PaseoAgent {
                    id: "ended-finished".into(),
                    title: Some("Ended chat".into()),
                    status: "ended".into(),
                    requires_attention: true,
                    attention_reason: Some("finished".into()),
                    ..PaseoAgent::default()
                },
                PaseoAgent {
                    id: "worker-run-only-finished".into(),
                    title: Some("Order Up coder done (run only)".into()),
                    status: "idle".into(),
                    requires_attention: true,
                    attention_reason: Some("finished".into()),
                    kitchen_run: Some("run-99".into()),
                    order_up_role: None,
                    ..PaseoAgent::default()
                },
                PaseoAgent {
                    id: "worker-role-only-blank".into(),
                    title: Some("Order Up reviewer done (role only)".into()),
                    status: "idle".into(),
                    requires_attention: true,
                    attention_reason: Some("   ".into()),
                    kitchen_run: None,
                    order_up_role: Some("review".into()),
                    ..PaseoAgent::default()
                },
                PaseoAgent {
                    id: "worker-live-error".into(),
                    title: Some("Order Up worker crashed".into()),
                    status: "error".into(),
                    requires_attention: true,
                    attention_reason: Some("error".into()),
                    kitchen_run: Some("run-101".into()),
                    order_up_role: Some("implement".into()),
                    ..PaseoAgent::default()
                },
                PaseoAgent {
                    id: "worker-permission".into(),
                    title: Some("Order Up worker needs permission".into()),
                    status: "idle".into(),
                    requires_attention: true,
                    attention_reason: Some("permission".into()),
                    kitchen_run: Some("run-100".into()),
                    order_up_role: Some("implement".into()),
                    ..PaseoAgent::default()
                },
                PaseoAgent {
                    id: "live-running".into(),
                    title: Some("Active chat".into()),
                    status: "running".into(),
                    ..PaseoAgent::default()
                },
            ],
            ..Live::default()
        };
        let board = build(&Ledger::default(), &[], &live, HOST, 50, NOW);
        // Only the live error worker, permission-blocked worker, and running chat stay on the floor.
        assert_eq!(board.coding_count, 3);
        assert_eq!(board.attention_count, 1);
        assert_eq!(board.error_count, 1);
        assert_eq!(board.coding[0].signal, SignalState::Stopped);
        assert_eq!(board.coding[1].signal, SignalState::Decision);
        assert_eq!(board.coding[2].signal, SignalState::Moving);
        let ids: Vec<&str> = board
            .coding
            .iter()
            .flat_map(|unit| unit.agents.iter().map(|a| a.id.as_str()))
            .collect();
        assert_eq!(
            ids,
            vec!["worker-live-error", "worker-permission", "live-running"]
        );
    }
}
