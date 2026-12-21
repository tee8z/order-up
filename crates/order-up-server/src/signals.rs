//! Aggregated read-only operational signals across runs, flow offers, builder gate, and forecasts.

use order_up_board::board::{Board, SignalState};
use order_up_core::delivery::{ForecastAssessmentRow, OrderRunSummary};
use order_up_core::flow_map::{FlowMap, OfferMark};
use order_up_core::nightly::NightlySweepState;
use serde::Serialize;

use crate::state::AppState;

/// One red scheduled nightly verification failure surfaced in Signals.
#[derive(Debug, Clone, Serialize)]
pub struct NightlySignalItem {
    pub target: String,
    pub repository: String,
    pub branch: String,
    pub status: String,
    #[serde(rename = "failedStage", skip_serializing_if = "Option::is_none")]
    pub failed_stage: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub head: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub summary: Option<String>,
    #[serde(rename = "lastRunAt")]
    pub last_run_at: String,
    #[serde(rename = "consecutiveFailures")]
    pub consecutive_failures: u32,
}

/// One surfaced version offer waiting on owner review.
#[derive(Debug, Clone, Serialize)]
pub struct OpenOfferSignal {
    pub target: String,
    #[serde(rename = "runId")]
    pub run_id: String,
    #[serde(rename = "issueRef")]
    pub issue_ref: Option<String>,
    pub title: String,
    pub offer: OfferMark,
}

/// One live builder or coding-agent Andon signal surfaced alongside controller runs.
#[derive(Debug, Clone, Serialize)]
pub struct BuilderSignalItem {
    pub severity: SignalState,
    pub station: String,
    pub project: Option<String>,
    #[serde(rename = "issueRef")]
    pub issue_ref: Option<String>,
    pub title: String,
    pub reason: Option<String>,
    #[serde(rename = "ageMinutes")]
    pub age_minutes: Option<f64>,
    #[serde(rename = "paseoUrl")]
    pub paseo_url: Option<String>,
    #[serde(rename = "paseoAppUrl")]
    pub paseo_app_url: Option<String>,
}

/// Complete read-only operational signals view (`/signals` and `/api/v1/signals`).
#[derive(Debug, Clone, Serialize)]
pub struct SignalsSnapshot {
    pub observed: String,
    pub hold: Option<String>,
    #[serde(rename = "needsCallRuns")]
    pub needs_call_runs: Vec<OrderRunSummary>,
    #[serde(rename = "openOffers")]
    pub open_offers: Vec<OpenOfferSignal>,
    #[serde(rename = "builderSignals")]
    pub builder_signals: Vec<BuilderSignalItem>,
    #[serde(rename = "nightlySignals")]
    pub nightly_signals: Vec<NightlySignalItem>,
    #[serde(rename = "builderErrors")]
    pub builder_errors: usize,
    #[serde(rename = "builderAttention")]
    pub builder_attention: usize,
    #[serde(rename = "builderGateFull")]
    pub builder_gate_full: bool,
    #[serde(rename = "builderGateBlocked")]
    pub builder_gate_blocked: bool,
    #[serde(rename = "builderRunning")]
    pub builder_running: usize,
    #[serde(rename = "builderWaiting")]
    pub builder_waiting: usize,
    #[serde(rename = "builderStaleCount")]
    pub builder_stale_count: usize,
    #[serde(rename = "builderGateSignal")]
    pub builder_gate_signal: SignalState,
    #[serde(rename = "paseoMemoryGb")]
    pub paseo_memory_gb: Option<f64>,
    #[serde(rename = "paseoMemoryMaxGb")]
    pub paseo_memory_max_gb: Option<f64>,
    #[serde(rename = "agentsMemoryGb")]
    pub agents_memory_gb: Option<f64>,
    #[serde(rename = "agentsMemoryMaxGb")]
    pub agents_memory_max_gb: Option<f64>,
    #[serde(rename = "forecastAssessments")]
    pub forecast_assessments: Vec<ForecastAssessmentRow>,
    #[serde(rename = "totalSignals")]
    pub total_signals: usize,
}

pub(crate) fn signal_state_label(sig: SignalState) -> &'static str {
    match sig {
        SignalState::Stopped => "stopped",
        SignalState::Decision => "decision",
        SignalState::Moving => "moving",
        SignalState::Waiting => "waiting",
        SignalState::Idle => "idle",
    }
}

pub fn build_signals(
    observed: String,
    runs: Vec<OrderRunSummary>,
    flow: &FlowMap,
    board: &Board,
    assessments: Vec<ForecastAssessmentRow>,
    nightly: &NightlySweepState,
) -> SignalsSnapshot {
    let needs_call_runs: Vec<OrderRunSummary> = runs
        .into_iter()
        .filter(|r| r.status == "needs_call")
        .collect();

    let mut open_offers = Vec::new();
    for target in &flow.targets {
        for station in &target.stations {
            for ticket in &station.tickets {
                if let Some(offer) = &ticket.offer {
                    open_offers.push(OpenOfferSignal {
                        target: target.name.clone(),
                        run_id: ticket.run_id.clone(),
                        issue_ref: ticket.issue_ref.clone(),
                        title: ticket.title.clone(),
                        offer: offer.clone(),
                    });
                }
            }
        }
    }

    let mut builder_signals = Vec::new();
    for unit in &board.work_units {
        if matches!(unit.signal, SignalState::Stopped | SignalState::Decision) {
            builder_signals.push(BuilderSignalItem {
                severity: unit.signal,
                station: unit.station.clone(),
                project: unit.project.clone().or_else(|| unit.place.clone()),
                issue_ref: unit.issue_ref.clone(),
                title: unit.title.clone(),
                reason: unit.attention_reason.clone(),
                age_minutes: unit.minutes,
                paseo_url: unit.paseo_url.clone(),
                paseo_app_url: unit.paseo_app_url.clone(),
            });
        }
    }
    for stale in &board.stale {
        builder_signals.push(BuilderSignalItem {
            severity: SignalState::Stopped,
            station: "stale gate".to_owned(),
            project: Some(stale.project.clone()),
            issue_ref: stale.issue_ref.clone(),
            title: stale.title.clone(),
            reason: Some("Gate unit stopped; clears at next admission".to_owned()),
            age_minutes: stale.minutes(),
            paseo_url: stale.paseo_url.clone(),
            paseo_app_url: stale.paseo_app_url.clone(),
        });
    }

    let nightly_signals: Vec<NightlySignalItem> = nightly
        .failing_targets()
        .into_iter()
        .map(|entry| NightlySignalItem {
            target: entry.target_id.clone(),
            repository: entry.repository.clone(),
            branch: entry.branch.clone(),
            status: entry.status.as_str().to_owned(),
            failed_stage: entry.failed_stage.clone(),
            head: entry.head.clone(),
            summary: entry.summary.clone(),
            last_run_at: entry.last_run_at.clone(),
            consecutive_failures: entry.consecutive_failures,
        })
        .collect();

    let hold_signal = usize::from(flow.shared.hold.is_some());
    let total_signals = needs_call_runs.len()
        + open_offers.len()
        + builder_signals.len()
        + nightly_signals.len()
        + hold_signal;

    SignalsSnapshot {
        observed,
        hold: flow.shared.hold.clone(),
        needs_call_runs,
        open_offers,
        builder_signals,
        nightly_signals,
        builder_errors: board.error_count,
        builder_attention: board.attention_count,
        builder_gate_full: board.gate_full,
        builder_gate_blocked: board.gate_blocked,
        builder_running: board.running_count,
        builder_waiting: board.waiting_count,
        builder_stale_count: board.stale.len(),
        builder_gate_signal: board.gate_signal,
        paseo_memory_gb: board.paseo_memory_gb,
        paseo_memory_max_gb: board.paseo_memory_max_gb,
        agents_memory_gb: board.agents_memory_gb,
        agents_memory_max_gb: board.agents_memory_max_gb,
        forecast_assessments: assessments,
        total_signals,
    }
}

pub async fn collect_signals(state: &AppState) -> order_up_core::Result<SignalsSnapshot> {
    let now = state.now();
    let now_unix = now.unix_timestamp() as f64;
    let registry = state.load_registry();
    let (overview_res, flow_res, board, assessments, nightly_res) = tokio::join!(
        state.db.runs_overview(now_unix),
        state
            .db
            .flow_map(&registry, &state.limits, now, 7, &state.live_environments),
        state.order_up_board(),
        async {
            match &state.forecasts {
                Some(fdb) => fdb.assessments().await.unwrap_or_default(),
                None => Vec::new(),
            }
        },
        state.db.nightly_sweep_state(),
    );
    let overview = overview_res?;
    let flow = flow_res?;
    let nightly = nightly_res.unwrap_or_default();
    Ok(build_signals(
        flow.observed.clone(),
        overview.runs,
        &flow,
        &board,
        assessments,
        &nightly,
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn signals_serialize_signal_state_enum_directly() {
        let item = BuilderSignalItem {
            severity: SignalState::Decision,
            station: "gate".to_owned(),
            project: Some("org/repo".to_owned()),
            issue_ref: Some("LAB-1".to_owned()),
            title: "Waiting".to_owned(),
            reason: None,
            age_minutes: Some(5.0),
            paseo_url: None,
            paseo_app_url: None,
        };
        let encoded = serde_json::to_value(&item).unwrap();
        assert_eq!(encoded["severity"], "decision");

        let snap = SignalsSnapshot {
            observed: "2026-12-21T12:00:00Z".to_owned(),
            hold: None,
            needs_call_runs: Vec::new(),
            open_offers: Vec::new(),
            builder_signals: vec![item],
            nightly_signals: Vec::new(),
            builder_errors: 0,
            builder_attention: 1,
            builder_gate_full: false,
            builder_gate_blocked: false,
            builder_running: 1,
            builder_waiting: 0,
            builder_stale_count: 0,
            builder_gate_signal: SignalState::Moving,
            paseo_memory_gb: None,
            paseo_memory_max_gb: None,
            agents_memory_gb: None,
            agents_memory_max_gb: None,
            forecast_assessments: Vec::new(),
            total_signals: 1,
        };
        let encoded_snap = serde_json::to_value(&snap).unwrap();
        assert_eq!(encoded_snap["builderGateSignal"], "moving");
        assert_eq!(encoded_snap["builderSignals"][0]["severity"], "decision");
    }
}
