//! HTML for the builder Andon board. Every URL is relative, so the page works below a path
//! prefix when the page URL ends in `/`. Strict CSP compliant: zero inline styles or scripts.

use crate::board::{
    human_caller_job, Board, Finished, Item, Layout, Phase, PhaseState, RepeatFailure, SignalState,
    WitnessAlert, WorkUnit, GENERIC_OLDER_WAIT,
};
use crate::source::is_safe_path_segment;
use maud::{html, Markup, DOCTYPE};

pub const HTMX_URL: &str = "assets/htmx-4.0.0.min.js";
pub const LIVE_SSE_URL: &str = "assets/live-sse.js";
pub const CSS_URL: &str = "assets/board.css";
/// The fragment the page polls as a fallback when SSE is unavailable.
pub const BOARD_URL: &str = "board";
/// The relative SSE stream URL (`/events` standalone, `/builder/events` embedded).
pub const EVENTS_URL: &str = "events";
/// htmx 4.0.0 settings, as in Demo (`web/assets.rs`): no injected styles, errors never
/// replace the board, and nothing touches browser history.
pub const HTMX_CONFIG: &str =
    r#"{"includeIndicatorCSS":false,"noSwap":[204,304,"4xx","5xx"],"history":false}"#;
const REFRESH: &str = "every 5s";

pub fn page(board: &Board) -> Markup {
    html! {
        (DOCTYPE)
        html lang="en" {
            head {
                meta charset="utf-8";
                meta name="viewport" content="width=device-width, initial-scale=1";
                meta name="htmx-config" content=(HTMX_CONFIG);
                title { "Builder · order up" }
                link rel="stylesheet" href=(CSS_URL);
                script src=(HTMX_URL) defer {}
                script src=(LIVE_SSE_URL) defer {}
            }
            body class="board-standalone" {
                main { (fragment(board)) }
            }
        }
    }
}

/// The part the page replaces on each refresh (standalone `order-up-board`).
pub fn fragment(board: &Board) -> Markup {
    fragment_with_options(board, false)
}

/// Embedded fragment served inside `order-up-server` at `/builder/` with clickable `/runs/{id}` links.
pub fn fragment_embedded(board: &Board) -> Markup {
    fragment_with_options(board, true)
}

fn activity_label(activity: order_up_core::builder::Activity) -> &'static str {
    use order_up_core::builder::Activity;
    match activity {
        Activity::Idle => "idle",
        Activity::Observed => "observing",
        Activity::Managed => "managed",
    }
}

fn fragment_with_options(board: &Board, link_runs: bool) -> Markup {
    if let Some(remote) = &board.remote {
        return html! {
            section id="board" hx-get=(BOARD_URL) hx-trigger=(REFRESH) hx-swap="outerHTML" data-sse-url=(EVENTS_URL) {
                h1 { "Builder" }
                p class="cap-note" { "Workers · " (format!("{:?}", remote.coverage)) " · Capacity · " (format!("{:?}", remote.capacity.coverage)) }
                @if remote.observed_ms.is_some() || remote.observed > 0 {
                    p class="queue-meta" { (remote.running) " running · " (remote.provisioning) " provisioning · " (remote.queued) " queued"
                        " · " (remote.observed) " observed · " (activity_label(remote.activity)) }
                    @for group in remote.workers.chunk_by(|a,b| a.origin == b.origin && a.node_name == b.node_name && (a.state=="queued") == (b.state=="queued")) {
                        @let first = &group[0];
                        @let observed = first.origin == order_up_core::builder::Origin::Observed;
                        div class="remote-group" {
                            h2 { (if observed { "Observed CI" } else if first.state == "queued" { "Ticket Rail" } else { first.node_name.as_deref().unwrap_or("Unscheduled / Pending") })
                                " · " (first.node_total) " total"
                                @if !observed { " · " (first.node_degraded) " degraded" } }
                            @for row in group {
                                div class="remote-row" { (row.pod.as_deref().unwrap_or(&row.repo)) " · " (row.role) " · " (row.state)
                                    @if row.stale { " · stale" }
                                    @if let Some(reason) = &row.reason { " · " (reason) }
                                }
                            }
                        }
                    }
                    @if remote.omitted > 0 { p class="note" { (remote.omitted) " omitted" } }
                }
                @if !board.recent.is_empty() {
                    div class="remote-group" {
                        h2 { "Plated" }
                        @for row in &board.recent { div class="remote-row" { (row.project) " · " (row.title) " · " (row.outcome) } }
                    }
                }
            }
        };
    }
    let recent_passed = board.recent.iter().filter(|f| f.ok).count();
    let recent_failed = board.recent.len().saturating_sub(recent_passed);
    let repeat_failures = &board.repeat_failures;
    let exclusive_waiting = board
        .waiting
        .iter()
        .filter(|item| item.lane == "exclusive")
        .count();
    let has_severe_witness = board
        .witness_alerts
        .iter()
        .any(|w| w.kind == "thrashing" || w.kind == "hung");
    let has_plant_alert = board.error_count > 0
        || !board.stale.is_empty()
        || board.attention_count > 0
        || board.gate_blocked
        || has_severe_witness;
    let urgent_units: Vec<&WorkUnit> = board
        .work_units
        .iter()
        .filter(|u| matches!(u.signal, SignalState::Stopped | SignalState::Decision))
        .collect();

    html! {
        section id="board" hx-get=(BOARD_URL) hx-trigger=(REFRESH) hx-swap="outerHTML" data-sse-url=(EVENTS_URL) {
            header class="board-head" {
                div class="head-row" {
                    div class="head-title" {
                        h1 { "Builder" }
                        span class="pass-floor-tag" { "Expedite floor" }
                        div class="andon-lamps" role="status" aria-label="Builder status" {
                            @if board.error_count > 0 {
                                a class="signal stopped" href="#andon-calls" {
                                    "■ " (board.error_count) " stopped"
                                }
                            }
                            @if !board.stale.is_empty() {
                                a class="signal stopped" href="#stale-gates" {
                                    "■ " (board.stale.len()) " stale"
                                }
                            }
                            @if board.attention_count > 0 {
                                a class="signal decision" href="#andon-calls" {
                                    "! " (attention_label(board.attention_count))
                                }
                            }
                            @if board.gate_blocked {
                                a class="signal decision" href="#gate-queue" {
                                    "▽ Rail held"
                                    @if let Some(oldest) = board.queue_oldest_minutes {
                                        " · " (coarse_age(oldest))
                                    }
                                }
                            }
                            @if !board.witness_alerts.is_empty() {
                                a class=(if has_severe_witness { "signal stopped" } else { "signal decision" }) href="#witness-calls" {
                                    @if has_severe_witness {
                                        "■ " (board.witness_alerts.len()) " witness"
                                    } @else {
                                        "! " (board.witness_alerts.len()) " witness"
                                    }
                                }
                            }
                            @if !has_plant_alert {
                                @if board.running_count > 0 || board.coding_count > 0 {
                                    span class="signal moving" { "▶ Firing" }
                                } @else {
                                    span class="signal idle" { "· Idle" }
                                }
                            }
                            @if recent_failed > 0 && (!repeat_failures.is_empty() || recent_failed >= 2) {
                                a class="signal stopped subtle" href="#recent-ended" {
                                    "✗ " (recent_failed) " recent failed"
                                }
                            }
                        }
                    }
                    p class="head-clock" {
                        "updated " (clock(board.now)) " UTC · "
                        span class="sse-status" { "5s poll" }
                    }
                }
                (pipeline_graph(board, recent_passed, recent_failed, repeat_failures, exclusive_waiting))
                @if !urgent_units.is_empty() {
                    (urgent_pull_strip(&urgent_units))
                }
                @if !board.witness_alerts.is_empty() {
                    (witness_pull_strip(&board.witness_alerts, link_runs))
                }
            }

            div class="builder" {
                (work_flow_matrix(board, link_runs))
                (coding_bench(board))
                (waiting_lane(board, exclusive_waiting, link_runs))
                (gate_pool(board, link_runs))
            }

            @if !board.stale.is_empty() {
                div class="section-head" id="stale-gates" {
                    h2 { "Stopped, not yet cleared" }
                    p class="queue-meta" { (board.stale.len()) " stale" }
                }
                ul class="queue-list stale-list" {
                    @for item in &board.stale {
                        li class="queue-item stale-item" { (work(item, item.is_running(), link_runs)) }
                    }
                }
            }

            div class="section-head" id="recent-ended" {
                div class="section-head-left" {
                    span class="station-step" aria-hidden="true" { "04" }
                    h2 {
                        span class="brigade-tag" { "Plated" }
                        " · Recently ended"
                    }
                    @if board.recent.is_empty() {
                        span class="free-inline" { "No finished gates today." }
                    }
                }
                @if !board.recent.is_empty() {
                    div class="recent-summary" {
                        @if recent_passed > 0 {
                            span class="signal ok" { "✓ " (recent_passed) " passed" }
                        }
                        @if recent_failed > 0 {
                            span class="signal stopped" { "✗ " (recent_failed) " failed" }
                        }
                        @for rf in repeat_failures {
                            span class="signal stopped" { "■ " (rf.project) " ×" (rf.count) }
                        }
                    }
                }
            }
            @if !board.recent.is_empty() {
                div class="recent-panel" {
                    ul class="recent-list" {
                        @for finished in &board.recent { (ended(finished, link_runs)) }
                    }
                }
            }

            @if board.unreadable > 0 {
                p class="note" { (board.unreadable) " ledger file(s) could not be read." }
            }
        }
    }
}

fn urgent_pull_strip(units: &[&WorkUnit]) -> Markup {
    html! {
        div class="andon-pull-strip" id="andon-calls" role="region" aria-label="Needs attention now" {
            @for unit in units {
                div class=(format!("pull-row {}", signal_class(unit.signal))) {
                    div class="pull-main" {
                        (signal_badge(unit.signal))
                        @if let Some(issue) = &unit.issue_ref {
                            span class="issue" { (issue) }
                        }
                        @if let Some(project) = unit.project.as_deref() {
                            strong { (project) }
                        }
                        span class="pull-title" { (unit.title) }
                        span class="pull-sep" aria-hidden="true" { "—" }
                        span class="pull-reason" {
                            @if let Some(reason) = &unit.attention_reason {
                                (human_attention_reason(reason))
                            } @else if unit.signal == SignalState::Stopped {
                                "Agent stopped with error"
                            } @else {
                                "Needs your input in Paseo"
                            }
                        }
                    }
                    div class="pull-actions" {
                        (paseo_links(unit.paseo_app_url.as_deref(), unit.paseo_url.as_deref()))
                    }
                }
            }
        }
    }
}

fn witness_pull_strip(alerts: &[WitnessAlert], link_runs: bool) -> Markup {
    html! {
        div class="andon-pull-strip" id="witness-calls" role="region" aria-label="Witness alerts" {
            @for alert in alerts {
                @let severe = alert.kind == "thrashing" || alert.kind == "hung";
                @let label = match alert.kind.as_str() {
                    "thrashing" => "WITNESS · THRASHING",
                    "hung" => "WITNESS · HUNG",
                    _ => "WITNESS · LONG TURN",
                };
                div class=(if severe { "pull-row stopped" } else { "pull-row decision" }) {
                    div class="pull-main" {
                        span class=(if severe { "signal stopped" } else { "signal decision" }) {
                            (if severe { "■ " } else { "! " }) (label)
                        }
                        @if let Some(project) = alert.project.as_deref() {
                            strong { (project) }
                        }
                        span class="pull-title" { (alert.title) }
                        span class="pull-sep" aria-hidden="true" { "—" }
                        span class="pull-reason" { (alert.summary) }
                    }
                    div class="pull-actions" {
                        @if link_runs {
                            a class="paseo-web" href="../health" { "Health" }
                        }
                        (paseo_links(alert.paseo_app_url.as_deref(), alert.paseo_url.as_deref()))
                    }
                }
            }
        }
    }
}

fn waiting_lane(board: &Board, exclusive_waiting: usize, link_runs: bool) -> Markup {
    html! {
        div class=(if board.waiting.is_empty() { "station queue-lane queue-idle" } else { "station queue-lane" }) id="gate-queue" {
            div class="station-head" {
                div class="station-left" {
                    span class="station-step" aria-hidden="true" { "02" }
                    h2 class="station-name" {
                        span class="brigade-tag" { "Ticket rail" }
                        " · Waiting, in admission order"
                    }
                    @if board.waiting.is_empty() {
                        span class="free-inline" { "Nothing waits." }
                    }
                }
                @if board.waiting_count > 0 {
                    div class="station-meta" {
                        span class="queue-meta" {
                            (board.waiting_count) " waiting"
                            @if let Some(oldest) = board.queue_oldest_minutes {
                                " · oldest " (coarse_age(oldest))
                            }
                            @if exclusive_waiting > 0 {
                                " · " (exclusive_waiting) " whole-builder"
                            }
                        }
                    }
                }
            }
            @if !board.waiting.is_empty() {
                ol class="queue-list" {
                    @for (index, item) in board.waiting.iter().enumerate() {
                        (waiting_row(board, index, item, link_runs))
                    }
                }
            }
        }
    }
}

#[derive(Clone, Copy)]
enum EdgeState {
    Idle,
    Flowing,
    Active,
    Blocked,
    Ok,
    Bad,
}

impl EdgeState {
    fn class_name(self) -> &'static str {
        match self {
            Self::Idle => "idle",
            Self::Flowing => "flowing",
            Self::Active => "active",
            Self::Blocked => "blocked",
            Self::Ok => "ok",
            Self::Bad => "bad",
        }
    }
}

#[derive(Clone, Copy)]
enum BurnerState {
    Firing,
    Holding,
    Cold,
}

impl BurnerState {
    fn class_name(self) -> &'static str {
        match self {
            Self::Firing => "firing",
            Self::Holding => "holding",
            Self::Cold => "cold",
        }
    }
}

/// Precision concentric SVG induction burner ring for each gate lane (strict CSP safe).
fn burner_svg(state: BurnerState) -> Markup {
    html! {
        svg class=(format!("burner-svg {}", state.class_name())) viewBox="0 0 28 28" width="26" height="26" aria-hidden="true" role="presentation" {
            circle class="burner-bezel" cx="14" cy="14" r="12.2" {}
            circle class="burner-ring outer" cx="14" cy="14" r="9.4" {}
            circle class="burner-ring mid" cx="14" cy="14" r="6.2" {}
            circle class="burner-core" cx="14" cy="14" r="2.7" {}
            line class="burner-tick" x1="14" y1="1.2" x2="14" y2="3.6" {}
            line class="burner-tick" x1="14" y1="24.4" x2="14" y2="26.8" {}
            line class="burner-tick" x1="1.2" y1="14" x2="3.6" y2="14" {}
            line class="burner-tick" x1="24.4" y1="14" x2="26.8" y2="14" {}
        }
    }
}

/// Compact 14×14 induction coil ring rendered inside Node 03 ("The Range") pills.
fn mini_burner_svg(state: BurnerState) -> Markup {
    html! {
        svg class=(format!("mini-burner {}", state.class_name())) viewBox="0 0 16 16" width="14" height="14" aria-hidden="true" role="presentation" {
            circle class="burner-ring outer" cx="8" cy="8" r="6.2" {}
            circle class="burner-ring mid" cx="8" cy="8" r="3.6" {}
            circle class="burner-core" cx="8" cy="8" r="1.4" {}
        }
    }
}

/// Double-bridge induction coil SVG for Whole-builder exclusive reservations.
fn bridge_burner_svg() -> Markup {
    html! {
        svg class="burner-svg bridge" viewBox="0 0 54 28" width="52" height="26" aria-hidden="true" role="presentation" {
            rect class="bridge-capsule" x="2" y="2.5" width="50" height="23" rx="11.5" {}
            line class="bridge-link" x1="23.5" y1="14" x2="30.5" y2="14" {}
            circle class="burner-ring outer" cx="14.5" cy="14" r="8.2" {}
            circle class="burner-ring mid" cx="14.5" cy="14" r="4.8" {}
            circle class="burner-core" cx="14.5" cy="14" r="2.1" {}
            circle class="burner-ring outer" cx="39.5" cy="14" r="8.2" {}
            circle class="burner-ring mid" cx="39.5" cy="14" r="4.8" {}
            circle class="burner-core" cx="39.5" cy="14" r="2.1" {}
        }
    }
}

fn flow_edge_svg(state: EdgeState, label: Option<&str>) -> Markup {
    let blocked = matches!(state, EdgeState::Blocked);
    html! {
        div class=(format!("flow-edge {}", state.class_name())) aria-hidden="true" {
            svg viewBox="0 0 44 28" role="presentation" {
                @if blocked {
                    line class="edge-track" x1="2" y1="14" x2="15" y2="14" {}
                    line class="edge-track" x1="29" y1="14" x2="36" y2="14" {}
                    polygon class="edge-valve" points="22,6 30,14 22,22 14,14" {}
                    line class="edge-valve-bar" x1="22" y1="10" x2="22" y2="18" {}
                    polygon class="edge-arrow" points="35,10 43,14 35,18" {}
                } @else {
                    line class="edge-track" x1="2" y1="14" x2="36" y2="14" {}
                    polygon class="edge-arrow" points="35,10 43,14 35,18" {}
                }
            }
            @if let Some(text) = label {
                span class="edge-caption" { (text) }
            }
        }
    }
}

/// Zone 1 live directed pipeline graph: Coding -> Queue -> Gate Lanes -> Recent Outcomes.
fn pipeline_graph(
    board: &Board,
    recent_passed: usize,
    recent_failed: usize,
    repeat_failures: &[RepeatFailure],
    exclusive_waiting: usize,
) -> Markup {
    let is_exclusive = matches!(&board.layout, Layout::Exclusive { .. });
    let coding_tone = if board.error_count > 0 {
        "stopped"
    } else if board.attention_count > 0 {
        "decision"
    } else if board.coding_count > 0 {
        "moving"
    } else {
        "idle"
    };
    let gate_tone = if board.gate_signal == SignalState::Stopped {
        "stopped"
    } else if is_exclusive {
        "exclusive"
    } else if board.gate_blocked || board.gate_full {
        "decision"
    } else if board.running_count > 0 {
        "moving"
    } else {
        "idle"
    };
    let queue_tone = if board.gate_blocked || board.queue_oldest_minutes.is_some_and(|m| m >= 10.0)
    {
        "decision"
    } else if board.waiting_count > 0 {
        "waiting"
    } else {
        "idle"
    };
    let recent_tone = if !repeat_failures.is_empty() || recent_failed >= 2 {
        "stopped"
    } else if recent_failed > 0 {
        "decision"
    } else if recent_passed > 0 {
        "ok"
    } else {
        "idle"
    };

    let edge_coding_queue = if board.coding_count > 0 || board.waiting_count > 0 {
        EdgeState::Flowing
    } else if board.running_count > 0 {
        EdgeState::Active
    } else {
        EdgeState::Idle
    };
    let edge_queue_gate = if board.gate_blocked {
        EdgeState::Blocked
    } else if board.waiting_count > 0 {
        EdgeState::Flowing
    } else if board.running_count > 0 {
        EdgeState::Active
    } else {
        EdgeState::Idle
    };
    let edge_gate_recent = if !repeat_failures.is_empty() || recent_failed >= 2 {
        EdgeState::Bad
    } else if board.running_count > 0 {
        EdgeState::Flowing
    } else if recent_passed > 0 {
        EdgeState::Ok
    } else {
        EdgeState::Idle
    };

    let (bench_mem_label, bench_mem_used, bench_mem_max) = match (
        board.agents_memory_gb,
        board.agents_memory_max_gb,
        board.paseo_memory_gb,
        board.paseo_memory_max_gb,
    ) {
        (Some(used), max, _, _) => (Some("agents"), Some(used), max),
        (None, _, Some(used), max) => (Some("paseo"), Some(used), max),
        _ => (None, None, None),
    };

    html! {
        div class="ticket-rail-frame" {
            div class="ticket-rail-bar" aria-hidden="true" {
                span class="rail-stamp" { "EXPEDITE PASS" }
                span class="rail-track" {}
                span class="rail-legend" { "01 PREP → 02 TICKET RAIL → 03 THE RANGE → 04 PLATED · ↩ FAIL RE-PREPS" }
            }
            div class="flow-graph-scroll" {
                nav class="pipeline-graph" aria-label="Builder work flow pipeline" {
                    a class=(format!("graph-node {coding_tone}")) href="#coding-bench" {
                        div class="graph-node-top" {
                            span class="graph-step" { "01" }
                            span class="andon-label" {
                                span class="brigade-tag" { "Prep" }
                                " · Kitchen Brigade"
                            }
                        }
                        div class="graph-val-row" {
                            span class="andon-val" {
                                @if board.coding_count == 0 {
                                    "Idle"
                                } @else {
                                    (board.coding_count) " active"
                                }
                            }
                            @if !board.coding.is_empty() {
                                div class="graph-pips" aria-hidden="true" {
                                    @for unit in board.coding.iter().take(6) {
                                        span class=(format!("graph-pip {}", signal_class(unit.signal))) title=(unit.title) {}
                                    }
                                    @if board.coding.len() > 6 {
                                        span class="graph-pip-more" { "+" (board.coding.len() - 6) }
                                    }
                                }
                            }
                        }
                        span class="andon-sub" {
                            @if board.error_count > 0 {
                                "■ " (board.error_count) " error"
                            } @else if board.attention_count > 0 {
                                "! " (attention_label(board.attention_count))
                            } @else if board.coding_count > 0 {
                                "all moving"
                            } @else {
                                "no active agents"
                            }
                            @if let (Some(lbl), Some(used)) = (bench_mem_label, bench_mem_used) {
                                " · " (lbl) " " (gb(used))
                                @if let Some(max) = bench_mem_max { "/" (gb(max)) }
                                " GiB"
                            }
                        }
                    }

                    (flow_edge_svg(edge_coding_queue, None))

                    a class=(format!("graph-node {queue_tone}")) href="#gate-queue" {
                        div class="graph-node-top" {
                            span class="graph-step" { "02" }
                            span class="andon-label" {
                                span class="brigade-tag" { "Ticket rail" }
                                " · Gate queue"
                            }
                        }
                        span class="andon-val" {
                            @if board.waiting_count == 0 {
                                "Clear"
                            } @else {
                                (board.waiting_count) " waiting"
                            }
                        }
                        @if !board.waiting.is_empty() {
                            div class="graph-queue-chips" aria-hidden="true" {
                                @for (idx, item) in board.waiting.iter().take(4).enumerate() {
                                    @let cls = if idx == 0 && board.gate_blocked {
                                        "q-chip blocked"
                                    } else if item.lane == "exclusive" {
                                        "q-chip exclusive"
                                    } else {
                                        "q-chip"
                                    };
                                    span class=(cls) { "#" (idx + 1) }
                                }
                                @if board.waiting.len() > 4 {
                                    span class="graph-pip-more" { "+" (board.waiting.len() - 4) }
                                }
                            }
                        }
                        span class="andon-sub" {
                            @if board.waiting_count == 0 {
                                "ready to admit"
                            } @else {
                                @if let Some(oldest) = board.queue_oldest_minutes {
                                    "oldest " (coarse_age(oldest))
                                } @else {
                                    "queued"
                                }
                                @if exclusive_waiting > 0 {
                                    " · " (exclusive_waiting) " whole-builder"
                                }
                            }
                        }
                    }

                    (flow_edge_svg(
                        edge_queue_gate,
                        if board.gate_blocked { Some("held #1") } else { None }
                    ))

                    a class=(format!("graph-node {gate_tone}")) href="#gate-pool" {
                        div class="graph-node-top" {
                            span class="graph-step" { "03" }
                            span class="andon-label" {
                                span class="brigade-tag" { "The Range" }
                                " · Gate lanes"
                            }
                        }
                        @match &board.layout {
                            Layout::Exclusive { items } => {
                                span class="andon-val exclusive" { "Whole builder" }
                                div class="graph-slots" aria-hidden="true" {
                                    span class="slot-pip exclusive" {
                                        "Bridged · 100% range"
                                        @if let Some(mins) = items.first().and_then(|i| i.minutes()) {
                                            " · " (coarse_age(mins))
                                        }
                                    }
                                }
                                span class="andon-sub" {
                                    @if let Some(used) = items.first().and_then(|i| i.memory_gb()) {
                                        (gb(used)) " live / " (board.pool_gb) " GiB"
                                    } @else {
                                        (board.pool_gb) " GiB"
                                    }
                                    " · " (board.pool_jobs) " jobs"
                                }
                            }
                            Layout::Shared { slots, used_gb, used_jobs, limit_gb, limit_jobs } => {
                                span class="andon-val" {
                                    @if board.running_count == 0 {
                                        "Open"
                                    } @else {
                                        (board.running_count) " / " (slots.len()) " burners"
                                    }
                                }
                                div class="graph-slots" aria-hidden="true" {
                                    @for (idx, slot) in slots.iter().enumerate() {
                                        @match slot {
                                            Some(item) => {
                                                span class="slot-pip occupied" title=(format!("Slot {}: {}", idx + 1, item.project)) {
                                                    (mini_burner_svg(BurnerState::Firing))
                                                    "S" (idx + 1)
                                                    @if let Some(mins) = item.minutes() {
                                                        " " (coarse_age(mins))
                                                    }
                                                }
                                            }
                                            None if board.gate_blocked => {
                                                span class="slot-pip blocked" title=(format!("Slot {}: held for #1", idx + 1)) {
                                                    (mini_burner_svg(BurnerState::Holding))
                                                    "S" (idx + 1)
                                                }
                                            }
                                            None => {
                                                span class="slot-pip open" title=(format!("Slot {}: open", idx + 1)) {
                                                    (mini_burner_svg(BurnerState::Cold))
                                                    "S" (idx + 1)
                                                }
                                            }
                                        }
                                    }
                                }
                                span class="andon-sub" {
                                    (gb(*used_gb)) "/" (limit_gb) " GiB · " (used_jobs) "/" (limit_jobs) " jobs"
                                    @if board.gate_blocked { " · held" }
                                }
                            }
                        }
                    }

                    (flow_edge_svg(edge_gate_recent, None))

                    a class=(format!("graph-node {recent_tone}")) href="#recent-ended" {
                        div class="graph-node-top" {
                            span class="graph-step" { "04" }
                            span class="andon-label" {
                                span class="brigade-tag" { "Plated" }
                                " · Recent gates"
                            }
                        }
                        span class="andon-val" {
                            @if board.recent.is_empty() {
                                "No history"
                            } @else {
                                span class="val-ok" { (recent_passed) " ✓" }
                                span class="val-sep" { " · " }
                                span class=(if recent_failed > 0 { "val-bad" } else { "val-muted" }) {
                                    (recent_failed) " ✗"
                                }
                            }
                        }
                        @if !board.recent.is_empty() {
                            div class="spark-strip" aria-hidden="true" {
                                @for finished in board.recent.iter().rev() {
                                    span class=(if finished.ok { "spark-tick ok" } else { "spark-tick bad" }) title=(format!("{}: {} ({})", finished.project, finished.title, finished.outcome)) {}
                                }
                            }
                        }
                        span class="andon-sub" {
                            @if let Some(rf) = repeat_failures.first() {
                                "■ " (rf.project) " ×" (rf.count) " failed"
                            } @else if let Some(fail) = board.recent.iter().find(|f| !f.ok) {
                                "✗ " (short_repo(&fail.project)) " " (coarse_age(fail.ago_minutes)) " ago"
                            } @else if board.recent.is_empty() {
                                "no finished gates today"
                            } @else {
                                "last " (board.recent.len()) " passed"
                            }
                            @let has_run_med = board.recent_median_run_minutes.is_some();
                            @let wait_med = board.recent_median_wait_minutes.filter(|w| *w >= 0.25);
                            @if has_run_med || wait_med.is_some() {
                                " · med "
                                @if let Some(run_med) = board.recent_median_run_minutes {
                                    (coarse_age(run_med)) " run"
                                }
                                @if let Some(w) = wait_med {
                                    @if has_run_med { " / " }
                                    (coarse_age(w)) " wait"
                                }
                            }
                        }
                    }
                }
            }
            @let refire_hot = recent_failed > 0 || !repeat_failures.is_empty();
            div class=(if refire_hot { "pipeline-return-loop hot" } else { "pipeline-return-loop" }) aria-label="Gate failure return loop to Coding" {
                svg class="return-loop-svg" viewBox="0 0 84 18" width="84" height="18" aria-hidden="true" role="presentation" {
                    path class="return-path" d="M 80 3 L 80 11 Q 80 14 76 14 L 11 14 Q 7 14 7 10 L 7 6" {}
                    polygon class="return-head" points="3,8 7,2 11,8" {}
                }
                span class="return-stamp" { "↩ REFIRE LOOP" }
                span class="return-note" {
                    @if refire_hot {
                        (recent_failed) " failed gate" @if recent_failed != 1 { "s" } " · returns to 01 PREP · Coding"
                    } @else {
                        "Failed gate or review sends ticket back to 01 PREP · Coding"
                    }
                }
            }
        }
    }
}

struct FlowThreadRow<'a> {
    issue_ref: Option<&'a str>,
    project: Option<&'a str>,
    place: Option<&'a str>,
    title: &'a str,
    signal: SignalState,
    in_coding: bool,
    coding_minutes: Option<f64>,
    queue_pos: Option<usize>,
    queue_minutes: Option<f64>,
    gate_label: Option<String>,
    gate_minutes: Option<f64>,
    exclusive: bool,
    phases: &'a [Phase],
    run: Option<&'a str>,
    anchor: &'static str,
    refired_outcome: Option<String>,
}

fn find_recent_gate_failure(
    board: &Board,
    agent_id: Option<&str>,
    run: Option<&str>,
    project: Option<&str>,
    phases: &[Phase],
) -> Option<String> {
    let latest_finished_phase = phases.iter().rev().find(|p| {
        matches!(
            p.state,
            PhaseState::Done | PhaseState::Failed | PhaseState::Stopped
        )
    });
    if let Some(failed) = latest_finished_phase.filter(|p| p.state == PhaseState::Failed) {
        return Some(format!("{} failed", failed.title));
    }
    let by_agent = agent_id.and_then(|a| {
        board
            .recent
            .iter()
            .find(|f| f.paseo_agent.as_deref() == Some(a))
    });
    let by_run = by_agent
        .or_else(|| run.and_then(|r| board.recent.iter().find(|f| f.run.as_deref() == Some(r))));
    let latest = by_run.or_else(|| {
        project.and_then(|p| {
            board.recent.iter().find(|f| {
                f.project == p
                    && (agent_id.is_none()
                        || f.paseo_agent.is_none()
                        || f.paseo_agent.as_deref() == agent_id)
                    && (run.is_none() || f.run.is_none() || f.run.as_deref() == run)
            })
        })
    });
    match latest {
        Some(f) if !f.ok => Some(if f.outcome.is_empty() {
            "gate failed".to_string()
        } else {
            f.outcome.clone()
        }),
        _ => None,
    }
}

fn collect_flow_threads<'a>(board: &'a Board) -> Vec<FlowThreadRow<'a>> {
    let mut rows: Vec<FlowThreadRow<'a>> = Vec::new();
    let coding_projects: std::collections::HashSet<&str> = board
        .coding
        .iter()
        .filter_map(|u| u.project.as_deref())
        .collect();
    let coding_issues: std::collections::HashSet<&str> = board
        .coding
        .iter()
        .filter_map(|u| u.issue_ref.as_deref())
        .collect();
    let coding_minutes_for =
        |agent: Option<&str>, issue: Option<&str>, project: &str| -> Option<f64> {
            if let Some(id) = agent {
                if let Some(m) = board
                    .coding
                    .iter()
                    .find(|u| u.agents.iter().any(|a| a.id == id))
                    .and_then(|u| u.minutes)
                {
                    return Some(m);
                }
            }
            if let Some(ref_str) = issue {
                return board
                    .coding
                    .iter()
                    .find(|u| u.issue_ref.as_deref() == Some(ref_str))
                    .and_then(|u| u.minutes);
            }
            board
                .coding
                .iter()
                .find(|u| u.project.as_deref() == Some(project))
                .and_then(|u| u.minutes)
        };

    // 1. Running gates (furthest right along the flow)
    match &board.layout {
        Layout::Exclusive { items } => {
            for item in items {
                let also_coding = item
                    .issue_ref
                    .as_deref()
                    .is_some_and(|i| coding_issues.contains(i))
                    || (item.issue_ref.is_none()
                        && coding_projects.contains(item.project.as_str()));
                let refired_outcome = find_recent_gate_failure(
                    board,
                    item.agent.as_deref(),
                    item.run.as_deref(),
                    Some(item.project.as_str()),
                    &item.phases,
                );
                rows.push(FlowThreadRow {
                    issue_ref: item.issue_ref.as_deref(),
                    project: Some(item.project.as_str()),
                    place: item.place.as_deref(),
                    title: &item.title,
                    signal: item.signal,
                    in_coding: also_coding,
                    coding_minutes: coding_minutes_for(
                        item.agent.as_deref(),
                        item.issue_ref.as_deref(),
                        &item.project,
                    ),
                    queue_pos: None,
                    queue_minutes: item.queued_minutes(),
                    gate_label: Some("Whole builder".to_string()),
                    gate_minutes: item.minutes(),
                    exclusive: true,
                    phases: &item.phases,
                    run: item.run.as_deref(),
                    anchor: "#gate-pool",
                    refired_outcome,
                });
            }
        }
        Layout::Shared { slots, .. } => {
            for (idx, slot) in slots.iter().enumerate() {
                if let Some(item) = slot {
                    let also_coding = item
                        .issue_ref
                        .as_deref()
                        .is_some_and(|i| coding_issues.contains(i))
                        || (item.issue_ref.is_none()
                            && coding_projects.contains(item.project.as_str()));
                    let refired_outcome = find_recent_gate_failure(
                        board,
                        item.agent.as_deref(),
                        item.run.as_deref(),
                        Some(item.project.as_str()),
                        &item.phases,
                    );
                    rows.push(FlowThreadRow {
                        issue_ref: item.issue_ref.as_deref(),
                        project: Some(item.project.as_str()),
                        place: item.place.as_deref(),
                        title: &item.title,
                        signal: item.signal,
                        in_coding: also_coding,
                        coding_minutes: coding_minutes_for(
                            item.agent.as_deref(),
                            item.issue_ref.as_deref(),
                            &item.project,
                        ),
                        queue_pos: None,
                        queue_minutes: item.queued_minutes(),
                        gate_label: Some(format!("Slot {}", idx + 1)),
                        gate_minutes: item.minutes(),
                        exclusive: false,
                        phases: &item.phases,
                        run: item.run.as_deref(),
                        anchor: "#gate-pool",
                        refired_outcome,
                    });
                }
            }
        }
    }

    // 2. Waiting gates in queue order
    for (idx, item) in board.waiting.iter().enumerate() {
        let also_coding = item
            .issue_ref
            .as_deref()
            .is_some_and(|i| coding_issues.contains(i))
            || (item.issue_ref.is_none() && coding_projects.contains(item.project.as_str()));
        let refired_outcome = find_recent_gate_failure(
            board,
            item.agent.as_deref(),
            item.run.as_deref(),
            Some(item.project.as_str()),
            &item.phases,
        );
        rows.push(FlowThreadRow {
            issue_ref: item.issue_ref.as_deref(),
            project: Some(item.project.as_str()),
            place: item.place.as_deref(),
            title: &item.title,
            signal: item.signal,
            in_coding: also_coding,
            coding_minutes: coding_minutes_for(
                item.agent.as_deref(),
                item.issue_ref.as_deref(),
                &item.project,
            ),
            queue_pos: Some(idx + 1),
            queue_minutes: item.queued_minutes().or_else(|| item.minutes()),
            gate_label: None,
            gate_minutes: None,
            exclusive: item.lane == "exclusive",
            phases: &item.phases,
            run: item.run.as_deref(),
            anchor: "#gate-queue",
            refired_outcome,
        });
    }

    // 3. Kitchen Brigade units that aren't already represented by a running/waiting gate with the same issue/project
    for unit in &board.coding {
        let already_shown = rows.iter().any(|r| {
            (unit.issue_ref.is_some() && r.issue_ref == unit.issue_ref.as_deref())
                || (unit.issue_ref.is_none()
                    && unit.project.is_some()
                    && r.project == unit.project.as_deref())
        });
        if already_shown {
            continue;
        }
        let refired_outcome = find_recent_gate_failure(
            board,
            unit.agents.first().map(|a| a.id.as_str()),
            unit.kitchen_run.as_deref(),
            unit.project.as_deref(),
            &unit.phases,
        );
        rows.push(FlowThreadRow {
            issue_ref: unit.issue_ref.as_deref(),
            project: unit.project.as_deref(),
            place: unit.place.as_deref(),
            title: &unit.title,
            signal: unit.signal,
            in_coding: true,
            coding_minutes: unit.minutes,
            queue_pos: None,
            queue_minutes: None,
            gate_label: None,
            gate_minutes: None,
            exclusive: false,
            phases: &unit.phases,
            run: unit.kitchen_run.as_deref(),
            anchor: "#coding-bench",
            refired_outcome,
        });
    }

    rows
}

fn mini_edge_svg(active: bool, blocked: bool) -> Markup {
    let cls = if blocked {
        "mini-edge blocked"
    } else if active {
        "mini-edge active"
    } else {
        "mini-edge idle"
    };
    html! {
        svg class=(cls) viewBox="0 0 26 12" aria-hidden="true" role="presentation" {
            line class="mini-line" x1="1" y1="6" x2="20" y2="6" {}
            polygon class="mini-head" points="19,3 25,6 19,9" {}
        }
    }
}

/// Live swimlane journey map tracing every active work item across Coding -> Queue -> Gate.
fn work_flow_matrix(board: &Board, link_runs: bool) -> Markup {
    let rows = collect_flow_threads(board);
    if rows.is_empty() {
        return html! {};
    }
    let any_phases = rows.iter().any(|r| !r.phases.is_empty());
    let track_cls = if any_phases {
        "thread-track has-phases"
    } else {
        "thread-track"
    };
    html! {
        div class="station flow-matrix" aria-label="Active work in motion" {
            div class="station-head" {
                div class="station-left" {
                    h2 class="station-name" {
                        span class="brigade-tag" { "Active tickets" }
                        " · Work in motion"
                    }
                    span class="free-inline" { (rows.len()) @if rows.len() == 1 { " active thread" } @else { " active threads" } }
                }
                div class="station-meta" {
                    span class="flow-legend" {
                        span class="legend-dot moving" aria-hidden="true" {} " firing · "
                        span class="legend-dot decision" aria-hidden="true" {} " holding · "
                        span class="legend-dot exclusive" aria-hidden="true" {} " whole range · ↩ fail → Coding"
                    }
                }
            }
            ul class="thread-list" {
                @for row in &rows {
                    @let in_gate = row.gate_label.is_some();
                    @let in_queue = row.queue_pos.is_some();
                    @let coding_returned = row.in_coding && row.refired_outcome.is_some() && !in_gate && !in_queue;
                    @let coding_cls = if coding_returned {
                        "stage-pill active decision".to_string()
                    } else if row.in_coding {
                        format!("stage-pill active {}", signal_class(row.signal))
                    } else {
                        "stage-pill passed".to_string()
                    };
                    @let queue_cls = if in_queue {
                        if row.queue_pos == Some(1) && board.gate_blocked {
                            "stage-pill blocked".to_string()
                        } else if row.exclusive {
                            "stage-pill exclusive".to_string()
                        } else {
                            "stage-pill queued".to_string()
                        }
                    } else if in_gate {
                        "stage-pill passed".to_string()
                    } else {
                        "stage-pill upcoming".to_string()
                    };
                    @let gate_cls = if in_gate {
                        if row.exclusive {
                            "stage-pill active exclusive".to_string()
                        } else {
                            "stage-pill active moving".to_string()
                        }
                    } else if in_queue && row.queue_pos == Some(1) && board.gate_blocked {
                        "stage-pill blocked-next".to_string()
                    } else {
                        "stage-pill upcoming".to_string()
                    };
                    li class=(if coding_returned { "thread-row refired" } else { "thread-row" }) {
                        div class="thread-id" {
                            a class="thread-link" href=(row.anchor) {
                                @if let Some(issue) = row.issue_ref {
                                    span class="issue" { (issue) }
                                }
                                @if let Some(proj) = row.project {
                                    strong class="thread-proj" { (short_repo(proj)) }
                                } @else if let Some(place) = row.place {
                                    strong class="thread-proj" { (place) }
                                }
                                span class="thread-title" { (row.title) }
                            }
                            @if let Some(ref outcome) = row.refired_outcome {
                                span class="chip-refire" title="Failed gate sent ticket back to coding" {
                                    @if coding_returned {
                                        "↩ refired · " (outcome)
                                    } @else {
                                        "↩ retrying · " (outcome)
                                    }
                                }
                            }
                            @if let Some(run_id) = row.run {
                                @if link_runs && is_safe_path_segment(run_id, 128) {
                                    a class="run-link" href=(format!("/runs/{run_id}")) { "run " (short(run_id)) " →" }
                                }
                            }
                        }
                        div class=(track_cls) {
                            span class=(coding_cls) {
                                @if coding_returned {
                                    "↩ Coding"
                                    @if let Some(m) = row.coding_minutes { " " (coarse_age(m)) }
                                } @else if row.in_coding {
                                    (signal_symbol(row.signal)) " Coding"
                                    @if let Some(m) = row.coding_minutes { " " (coarse_age(m)) }
                                } @else {
                                    "✓ Coding"
                                }
                            }
                            (mini_edge_svg(in_queue || in_gate, false))
                            span class=(queue_cls) {
                                @if let Some(pos) = row.queue_pos {
                                    "▽ #" (pos)
                                    @if row.exclusive { " whole" }
                                    @if let Some(m) = row.queue_minutes { " " (coarse_age(m)) }
                                } @else if in_gate {
                                    "✓ Queue"
                                    @if let Some(m) = row.queue_minutes.filter(|m| *m >= 0.25) {
                                        " " (coarse_age(m))
                                    }
                                } @else {
                                    "· Queue"
                                }
                            }
                            (mini_edge_svg(in_gate, in_queue && row.queue_pos == Some(1) && board.gate_blocked))
                            span class=(gate_cls) {
                                @if let Some(ref gate) = row.gate_label {
                                    "▶ " (gate)
                                    @if let Some(m) = row.gate_minutes { " " (coarse_age(m)) }
                                } @else {
                                    "· Gate"
                                }
                            }
                            span class=(if row.refired_outcome.is_some() { "return-pip hot" } else { "return-pip" }) title="Failed gate returns ticket to Coding" { "↩" }
                            @if !row.phases.is_empty() {
                                span class="thread-phases" aria-label="Phases" {
                                    @for phase in row.phases {
                                        @let phase_time = phase.ran_minutes.or(phase.queued_minutes);
                                        @let tip = match phase_time {
                                            Some(m) => format!("{}: {} ({})", phase.title, state_words(phase.state), coarse_age(m)),
                                            None => format!("{}: {}", phase.title, state_words(phase.state)),
                                        };
                                        span class=(format!("phase-dot {}", state_class(phase.state))) role="img" title=(tip) aria-label=(tip) {}
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }
    }
}

fn coding_bench(board: &Board) -> Markup {
    let agents_warn = mem_warn(board.agents_memory_gb, board.agents_memory_max_gb);
    let paseo_warn = mem_warn(board.paseo_memory_gb, board.paseo_memory_max_gb);
    let compact_idle = board.coding.is_empty();

    html! {
        div class=(if compact_idle { "station bench bench-idle" } else { "station bench" }) id="coding-bench" {
            div class="station-head" {
                div class="station-left" {
                    span class="station-step" aria-hidden="true" { "01" }
                    h2 class="station-name" {
                        span class="brigade-tag" { "Prep" }
                        " · Kitchen Brigade"
                    }
                    (signal_badge(board.coding_signal))
                    @if compact_idle {
                        span class="free-inline" { "No agents active" }
                    }
                }
                div class="station-meta" {
                    @if let Some(used) = board.agents_memory_gb {
                        span class=(if agents_warn { "service-mem warn" } else { "service-mem" }) title="paseo-agents.slice memory ceiling" {
                            "agents "
                            @if let Some(max) = board.agents_memory_max_gb {
                                (gauge_meter(used, max))
                                " " (gb(used)) " of " (gb(max)) " GiB"
                            } @else {
                                (gb(used)) " GiB"
                            }
                        }
                    }
                    @if let Some(used) = board.paseo_memory_gb {
                        span class=(if paseo_warn { "service-mem warn" } else { "service-mem" }) title="paseo.service daemon memory" {
                            "paseo.service "
                            @if let Some(max) = board.paseo_memory_max_gb {
                                @if board.agents_memory_gb.is_none() {
                                    (gauge_meter(used, max))
                                    " "
                                }
                                (gb(used)) " of " (gb(max)) " GiB"
                            } @else {
                                (gb(used)) " GiB"
                            }
                        }
                    }
                }
            }
            @if !compact_idle {
                @let cards_cls = if matches!(board.coding.len(), 2 | 4) {
                    "cards cols-2"
                } else {
                    "cards"
                };
                div class=(cards_cls) {
                    @for unit in &board.coding { (work_card(unit)) }
                }
            }
        }
    }
}

fn work_card(unit: &WorkUnit) -> Markup {
    let header_anchor = unit.project.as_deref().or(unit.place.as_deref());
    let show_branch = unit
        .place
        .as_deref()
        .filter(|place| is_informative_place(place, unit.project.as_deref()))
        .filter(|place| Some(*place) != header_anchor);
    let primary_agent = unit.agents.first();

    html! {
        article class=(format!("card {}", signal_class(unit.signal))) {
            div class="card-head" {
                div class="card-head-left" {
                    (signal_badge(unit.signal))
                    @if let Some(issue) = &unit.issue_ref {
                        span class="issue" { (issue) }
                    }
                    @if let Some(anchor) = header_anchor {
                        strong class="card-repo" { (anchor) }
                    }
                }
                div class="card-head-right" {
                    @if let Some(minutes) = unit.minutes {
                        span class="age-chip" title="Last activity" { (coarse_age(minutes)) }
                    }
                    (paseo_links(unit.paseo_app_url.as_deref(), unit.paseo_url.as_deref()))
                }
            }
            p class="card-title" { (unit.title) }
            @if let Some(reason) = &unit.attention_reason {
                p class="callout warn" { "! " (human_attention_reason(reason)) }
            } @else if unit.signal == SignalState::Decision {
                p class="callout warn" { "! Needs your input in Paseo" }
            }
            @if show_branch.is_some() || primary_agent.is_some() {
                p class="card-meta" {
                    @if let Some(branch) = show_branch {
                        span class=(place_chip_class(branch)) { (branch) }
                    }
                    @for agent in &unit.agents {
                        @let provider_label = format_provider_model(agent.provider.as_deref(), agent.model.as_deref());
                        @if let Some(href) = agent.paseo_url.as_deref() {
                            a class="agent-chip agent-chip-link" href=(href) data-paseo-app=[agent.paseo_app_url.as_deref()] target="_blank" rel="noopener noreferrer" title="Open this agent in Paseo app (falls back to web/PWA)" {
                                @if let Some(label) = provider_label.as_deref() {
                                    (label) " · "
                                }
                                @if let Some(role) = &agent.role { (role) " · " }
                                "agent " (short(&agent.id)) " ↗"
                            }
                        } @else if let Some(href) = agent.paseo_app_url.as_deref() {
                            a class="agent-chip agent-chip-link" href=(href) title="Open this agent in native Paseo app" {
                                @if let Some(label) = provider_label.as_deref() {
                                    (label) " · "
                                }
                                @if let Some(role) = &agent.role { (role) " · " }
                                "agent " (short(&agent.id)) " ↗"
                            }
                        } @else {
                            span class="agent-chip" {
                                @if let Some(label) = provider_label.as_deref() {
                                    (label) " · "
                                }
                                @if let Some(role) = &agent.role { (role) " · " }
                                "agent " (short(&agent.id))
                            }
                        }
                    }
                }
            }
            @if !unit.phases.is_empty() { (phases(&unit.phases)) }
        }
    }
}

fn run_badge(run: &str, link_runs: bool) -> Markup {
    if link_runs && is_safe_path_segment(run, 128) {
        html! {
            a class="run-link" href=(format!("/runs/{run}")) { "run " (run) " →" }
        }
    } else {
        html! { span { "run " (run) } }
    }
}

fn gate_pool(board: &Board, link_runs: bool) -> Markup {
    html! {
        div class="station gate-pool" id="gate-pool" {
            div class="station-head" {
                div class="station-left" {
                    span class="station-step" aria-hidden="true" { "03" }
                    h2 class="station-name" {
                        span class="brigade-tag" { "The Range" }
                        @match &board.layout {
                            Layout::Exclusive { .. } => { " · Expeditor · Whole builder lane" }
                            Layout::Shared { .. } => { " · Expeditor · Shared lanes" }
                        }
                    }
                    (signal_badge(board.gate_signal))
                    @match &board.layout {
                        Layout::Exclusive { .. } => {}
                        Layout::Shared { .. } if board.gate_blocked => {
                            span class="pull full" { "blocked for #1" }
                        }
                        Layout::Shared { .. } if board.gate_full => {
                            span class="pull full" { "full" }
                        }
                        _ => {}
                    }
                }
                div class="station-meta" {
                    @match &board.layout {
                        Layout::Exclusive { .. } => {
                            span class="cap-note" {
                                "Whole-builder pool " (board.pool_gb) " GiB, " (board.pool_jobs) " jobs ("
                                (board.mem_total_gb) " GiB host)"
                            }
                        }
                        Layout::Shared { limit_gb, limit_jobs, .. } => {
                            span class="cap-note" {
                                "Shared cap " (limit_gb) " GiB · " (limit_jobs) " jobs · Whole-builder cap "
                                (board.pool_gb) " GiB · " (board.pool_jobs) " jobs"
                            }
                        }
                    }
                }
            }
            (layout(board, link_runs))
        }
    }
}

fn layout(board: &Board, link_runs: bool) -> Markup {
    html! {
        @match &board.layout {
            Layout::Exclusive { items } => {
                div class="lane whole" {
                    div class="lane-head" {
                        div class="lane-head-left" {
                            (bridge_burner_svg())
                            div {
                                p class="lane-name" { "Whole builder" }
                                span class="lane-sub" { "Bridged induction range · exclusive reservation" }
                            }
                        }
                        span class="lane-tag exclusive" { "100% range" }
                    }
                    @for item in items { (work(item, true, link_runs)) }
                }
            }
            Layout::Shared { slots, used_gb, used_jobs, limit_gb, limit_jobs } => {
                @let rem_gb = (*limit_gb as f64 - *used_gb).max(0.0);
                @let rem_jobs = limit_jobs.saturating_sub(*used_jobs);
                div class="pool-gauges" {
                    div class="gauge-row" {
                        span class="gauge-label" { "Reserved RAM" }
                        (gauge_meter(*used_gb, *limit_gb as f64))
                        span class="gauge-val" {
                            (gb(*used_gb)) " of " (limit_gb) " GiB"
                            span class="gauge-rem" { " (" (gb(rem_gb)) " free)" }
                        }
                    }
                    div class="gauge-row" {
                        span class="gauge-label" { "Reserved jobs" }
                        (gauge_meter(*used_jobs as f64, *limit_jobs as f64))
                        span class="gauge-val" {
                            (used_jobs) " of " (limit_jobs) " jobs"
                            span class="gauge-rem" { " (" (rem_jobs) " free)" }
                        }
                    }
                }
                @if board.gate_blocked {
                    p class="lane-block-banner" {
                        "▽ "
                        @if let Some(summary) = &board.next_wait_summary {
                            (summary)
                        } @else {
                            (gb(rem_gb)) " GiB, " (rem_jobs) " jobs left — waiting on head of queue"
                        }
                    }
                }
                div class="lanes-grid" {
                    @for (index, slot) in slots.iter().enumerate() {
                        @match slot {
                            Some(item) => {
                                div class="lane occupied" {
                                    div class="lane-head" {
                                        div class="lane-head-left" {
                                            (burner_svg(BurnerState::Firing))
                                            p class="lane-name" { "Slot " (index + 1) }
                                        }
                                        div class="lane-head-right" {
                                            @if let Some(minutes) = item.minutes() {
                                                span class="age-chip running" { "firing " (duration(minutes)) }
                                            }
                                            (paseo_links(item.paseo_app_url.as_deref(), item.paseo_url.as_deref()))
                                        }
                                    }
                                    (work_slot(item, link_runs))
                                }
                            }
                            None => {
                                @if board.gate_blocked {
                                    div class="lane blocked" {
                                        div class="lane-head" {
                                            div class="lane-head-left" {
                                                (burner_svg(BurnerState::Holding))
                                                p class="lane-name" { "Slot " (index + 1) }
                                            }
                                            span class="lane-tag blocked" { "Blocked" }
                                        }
                                        p class="slot-note warn" {
                                            "Held for #1 · " (gb(rem_gb)) " GiB, " (rem_jobs)
                                            @if rem_jobs == 1 { " job" } @else { " jobs" }
                                            " free"
                                        }
                                    }
                                } @else {
                                    div class="lane open" {
                                        div class="lane-head" {
                                            div class="lane-head-left" {
                                                (burner_svg(BurnerState::Cold))
                                                p class="lane-name" { "Slot " (index + 1) }
                                            }
                                            span class="lane-tag open" { "Free" }
                                        }
                                        p class="slot-note" {
                                            "Ready · " (gb(rem_gb)) " GiB, " (rem_jobs)
                                            @if rem_jobs == 1 { " job" } @else { " jobs" }
                                            " available"
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }
    }
}

fn format_provider_model(provider: Option<&str>, model: Option<&str>) -> Option<String> {
    let raw_prov = provider.map(str::trim).filter(|s| !s.is_empty());
    let bare_prov = raw_prov.map(|p| p.strip_prefix("kitchen-").unwrap_or(p));
    let prov_label = bare_prov.map(|p| match p.to_ascii_lowercase().as_str() {
        "antigravity" => "Antigravity".to_owned(),
        "claude" => "Claude".to_owned(),
        "codex" => "Codex".to_owned(),
        "openrouter" => "OpenRouter".to_owned(),
        "opencode" => "OpenCode".to_owned(),
        "gemini" => "Gemini".to_owned(),
        "grok" => "Grok".to_owned(),
        "maple" => "Maple".to_owned(),
        _ => p.to_owned(),
    });
    let raw_model = model.map(str::trim).filter(|s| !s.is_empty());
    match (raw_prov, prov_label, bare_prov, raw_model) {
        (Some(raw), Some(label), Some(bare), Some(m)) => {
            if m.eq_ignore_ascii_case(raw)
                || m.eq_ignore_ascii_case(bare)
                || m.eq_ignore_ascii_case(&label)
            {
                Some(label)
            } else {
                let prefix = format!("{bare}/");
                let cleaned = if m.len() > prefix.len()
                    && m.is_char_boundary(prefix.len())
                    && m[..prefix.len()].eq_ignore_ascii_case(&prefix)
                {
                    &m[prefix.len()..]
                } else {
                    m
                };
                Some(format!("{label} · {cleaned}"))
            }
        }
        (_, Some(label), _, None) => Some(label),
        (_, None, _, Some(m)) => Some(m.to_owned()),
        _ => None,
    }
}

/// Running gate card inside a Shared slot (header already shows Slot N, elapsed time, and Paseo link).
fn work_slot(item: &Item, link_runs: bool) -> Markup {
    let show_place = item
        .place
        .as_deref()
        .filter(|place| is_informative_place(place, Some(&item.project)));
    let show_class = item
        .class
        .as_deref()
        .filter(|c| !c.eq_ignore_ascii_case("normal"));
    let provider_label =
        format_provider_model(item.agent_provider.as_deref(), item.agent_model.as_deref());
    let has_details = item.command.is_some()
        || show_caller(item).is_some()
        || item.agent_provider.is_some()
        || item.agent_model.is_some()
        || item.agent.is_some()
        || item.agent_title.as_deref().is_some_and(|t| t != item.title);

    html! {
        article class="work work-slot" {
            p class="what" {
                @if matches!(item.signal, SignalState::Stopped | SignalState::Decision) {
                    (signal_badge(item.signal)) " "
                }
                @if let Some(issue) = &item.issue_ref {
                    span class="issue" { (issue) } " "
                }
                strong { (item.project) } " "
                span class="title" { (item.title) }
            }
            @if let Some(attention) = &item.attention_reason {
                p class="callout warn" { "! " (human_attention_reason(attention)) }
            } @else if item.signal == SignalState::Decision {
                p class="callout warn" { "! Needs your input in Paseo" }
            }
            @if show_place.is_some() || show_class.is_some() || provider_label.is_some() || item.run.is_some() {
                p class="where" {
                    @if let Some(place) = show_place { span class="branch-chip" { (place) } }
                    @if let Some(label) = provider_label.as_deref() { span class="agent-chip" { (label) } }
                    @if let Some(class) = show_class { span class="badge" { (class) } }
                    @if let Some(run) = &item.run { (run_badge(run, link_runs)) }
                }
            }
            p class="numbers" {
                @if let Some(budget) = item.budget_gb {
                    @if let Some(used) = item.memory_gb() {
                        span class="mem-reading" {
                            (gauge_meter(used, budget))
                            " " strong { (gb(used)) " live" }
                            " / " (gb(budget)) " GiB reserved"
                        }
                    } @else {
                        span { (gb(budget)) " GiB reserved" }
                    }
                }
                @if let Some(jobs) = item.jobs {
                    span class="jobs-reading" { (jobs) @if jobs == 1 { " job" } @else { " jobs" } }
                }
            }
            @if !item.phases.is_empty() { (phases(&item.phases)) }
            @if has_details { (item_details(item, link_runs)) }
        }
    }
}

/// Full gate card used in Whole-builder exclusive lane and stale records.
fn work(item: &Item, running: bool, link_runs: bool) -> Markup {
    let show_place = item
        .place
        .as_deref()
        .filter(|place| is_informative_place(place, Some(&item.project)));
    let show_class = item
        .class
        .as_deref()
        .filter(|c| !c.eq_ignore_ascii_case("normal"));
    let extra_caller = show_caller(item);
    let provider_label =
        format_provider_model(item.agent_provider.as_deref(), item.agent_model.as_deref());
    let has_details = item.command.is_some()
        || extra_caller.is_some()
        || item.agent_provider.is_some()
        || item.agent_model.is_some()
        || item.agent.is_some()
        || item.agent_title.as_deref().is_some_and(|t| t != item.title);

    html! {
        article class=(if item.stale { "work stale" } else { "work" }) {
            div class="work-head" {
                p class="what" {
                    @if matches!(item.signal, SignalState::Stopped | SignalState::Decision) {
                        (signal_badge(item.signal)) " "
                    }
                    @if let Some(issue) = &item.issue_ref {
                        span class="issue" { (issue) } " "
                    }
                    strong { (item.project) } " "
                    span class="title" { (item.title) }
                }
                div class="work-head-right" {
                    @if let Some(minutes) = item.minutes() {
                        @if item.stale {
                            span class="age-chip bad" {
                                "stale · "
                                @if running { "running " } @else { "queued " }
                                (duration(minutes))
                            }
                        } @else {
                            span class="age-chip running" {
                                @if running { "running " } @else { "waiting " } (duration(minutes))
                            }
                        }
                    }
                    (paseo_links(item.paseo_app_url.as_deref(), item.paseo_url.as_deref()))
                }
            }
            @if let Some(attention) = &item.attention_reason {
                p class="callout warn" { "! " (human_attention_reason(attention)) }
            } @else if item.signal == SignalState::Decision {
                p class="callout warn" { "! Needs your input in Paseo" }
            }
            @if !running || show_place.is_some() || show_class.is_some() || provider_label.is_some() || item.run.is_some() {
                p class="where" {
                    @if !running { span class="badge" { (lane_words(&item.lane)) } }
                    @if let Some(place) = show_place {
                        span class=(place_chip_class(place)) { (place) }
                    }
                    @if let Some(label) = provider_label.as_deref() {
                        span class="agent-chip" { (label) }
                    }
                    @if let Some(class) = show_class { span class="badge" { (class) } }
                    @if let Some(run) = &item.run { (run_badge(run, link_runs)) }
                }
            }
            p class="numbers" {
                @if let (Some(budget), true) = (item.budget_gb, running || item.lane != "exclusive") {
                    @if let Some(used) = item.memory_gb() {
                        span class="mem-reading" {
                            (gauge_meter(used, budget))
                            " " (gb(used)) " of " (gb(budget)) " GiB"
                        }
                    } @else {
                        span { (gb(budget)) " GiB" }
                    }
                }
                @if let (Some(jobs), true) = (item.jobs, running || item.lane != "exclusive") {
                    span { (jobs) @if jobs == 1 { " job" } @else { " jobs" } }
                }
            }
            @if !item.phases.is_empty() { (phases(&item.phases)) }
            @if let Some(reason) = item.reason() { p class="reason" { "Waits for: " (reason) } }
            @if item.stale {
                p class="callout bad" { "Its gate unit has stopped. lab-gate removes this record at the next admission." }
            }
            @if has_details { (item_details(item, link_runs)) }
        }
    }
}

/// Compact 2-line Kanban row for a gate waiting in FIFO admission order.
fn waiting_row(board: &Board, index: usize, item: &Item, link_runs: bool) -> Markup {
    let is_head = index == 0;
    let is_exclusive = item.lane == "exclusive";
    let show_place = item
        .place
        .as_deref()
        .filter(|place| is_informative_place(place, Some(&item.project)));
    let show_class = item
        .class
        .as_deref()
        .filter(|c| !c.eq_ignore_ascii_case("normal"));

    // Prefer precomputed display_reason from board.rs; fall back cleanly for synthetic fixtures.
    let shown_reason: Option<String> = item.display_reason().map(str::to_string).or_else(|| {
        if is_head {
            if let (true, Some(summary)) = (board.gate_blocked, board.next_wait_summary.as_deref())
            {
                match item.reason() {
                    Some(r)
                        if r != GENERIC_OLDER_WAIT
                            && r != "The capacity pool cannot fit this run now"
                            && !r.to_ascii_lowercase().contains("gate slot")
                            && !r.to_ascii_lowercase().contains("shared slot") =>
                    {
                        Some(r.to_string())
                    }
                    _ => Some(summary.to_string()),
                }
            } else {
                item.reason().map(str::to_string)
            }
        } else {
            item.reason()
                .filter(|r| *r != GENERIC_OLDER_WAIT)
                .map(str::to_string)
        }
    });
    let show_priority = item.priority != 50;

    let wait_urgency = match item.minutes() {
        Some(m) if m >= 30.0 => "age-chip bad",
        Some(m) if m >= 10.0 => "age-chip warn",
        _ => "age-chip",
    };

    let row_class = match (is_head && board.gate_blocked, is_exclusive) {
        (true, true) => "queue-item queue-head queue-exclusive",
        (true, false) => "queue-item queue-head",
        (false, true) => "queue-item queue-exclusive",
        (false, false) => "queue-item",
    };

    let provider_label =
        format_provider_model(item.agent_provider.as_deref(), item.agent_model.as_deref());
    let has_details = item.command.is_some()
        || show_caller(item).is_some()
        || item.agent_provider.is_some()
        || item.agent_model.is_some()
        || item.agent.is_some()
        || item.agent_title.as_deref().is_some_and(|t| t != item.title);

    html! {
        li class=(row_class) {
            div class="q-top" {
                div class="q-main" {
                    span class=(if is_head { "q-rank head" } else { "q-rank" }) {
                        "#" (index + 1)
                    }
                    span class=(if is_exclusive { "lane-pill exclusive" } else { "lane-pill" }) {
                        (lane_words(&item.lane))
                    }
                    @if let Some(class) = show_class {
                        span class="badge" { (class) }
                    }
                    @if show_priority {
                        span class="badge" title="Queue admission priority" { "prio " (item.priority) }
                    }
                    @if matches!(item.signal, SignalState::Stopped | SignalState::Decision) {
                        (signal_badge(item.signal))
                    }
                    @if let Some(issue) = &item.issue_ref {
                        span class="issue" { (issue) }
                    }
                    strong class="q-project" { (item.project) }
                    span class="q-title" { (item.title) }
                    @if let Some(place) = show_place {
                        span class=(place_chip_class(place)) { (place) }
                    }
                    @if let Some(label) = provider_label.as_deref() {
                        span class="agent-chip" { (label) }
                    }
                }
                div class="q-right" {
                    @if is_exclusive {
                        span class="q-budget exclusive" title="Drains shared slots before starting" {
                            "drains pool"
                        }
                    } @else {
                        @if item.budget_gb.is_some() || item.jobs.is_some() {
                            span class="q-budget" {
                                @if let Some(budget) = item.budget_gb {
                                    (gb(budget)) " GiB"
                                }
                                @if item.budget_gb.is_some() && item.jobs.is_some() {
                                    " · "
                                }
                                @if let Some(jobs) = item.jobs {
                                    span { (jobs) @if jobs == 1 { " job" } @else { " jobs" } }
                                }
                            }
                        }
                    }
                    @if let Some(minutes) = item.minutes() {
                        span class=(wait_urgency) { "waiting " (duration(minutes)) }
                    }
                    (paseo_links(item.paseo_app_url.as_deref(), item.paseo_url.as_deref()))
                }
            }
            @if item.attention_reason.is_some() || shown_reason.is_some() || !item.phases.is_empty() || has_details {
                div class=(if item.attention_reason.is_none() && shown_reason.is_none() && item.phases.is_empty() { "q-sub details-only" } else { "q-sub" }) {
                    @if let Some(attention) = &item.attention_reason {
                        p class="callout warn" { "! " (human_attention_reason(attention)) }
                    }
                    @if let Some(reason) = &shown_reason {
                        p class="reason" { "Waits for: " (reason) }
                    }
                    @if !item.phases.is_empty() { (phases(&item.phases)) }
                    @if has_details { (item_details(item, link_runs)) }
                }
            }
        }
    }
}

fn item_details(item: &Item, link_runs: bool) -> Markup {
    html! {
        details class="meta-disclosure" {
            summary { "Details" }
            div class="meta-disclosure-body" {
                @if let Some(agent_title) = &item.agent_title {
                    @if agent_title != &item.title {
                        p class="agent-context" { "Session: " (agent_title) }
                    }
                }
                p class="where" {
                    @if let Some(caller) = &item.caller { span { "unit " (caller) } }
                    @if let Some(label) = format_provider_model(item.agent_provider.as_deref(), item.agent_model.as_deref()) { span { (label) } }
                    @if let Some(agent) = &item.agent { span { "agent " (short(agent)) } }
                    @if let Some(run) = &item.run { (run_badge(run, link_runs)) }
                }
                @if let Some(command) = &item.command {
                    p class="command" { code { (command) } }
                }
            }
        }
    }
}

/// Primary Paseo link that attempts the native Paseo app (`data-paseo-app="paseo://..."`) and
/// automatically falls back to the HTTPS web/PWA URL, with a quiet direct `web` pill beside it.
fn paseo_links(app_url: Option<&str>, web_url: Option<&str>) -> Markup {
    html! {
        @match (web_url, app_url) {
            (Some(web), Some(app)) => {
                span class="paseo-links" {
                    a class="paseo-link" href=(web) data-paseo-app=(app) target="_blank" rel="noopener noreferrer" title="Open thread in Paseo app (falls back to web/PWA)" { "Paseo ↗" }
                    a class="paseo-web" href=(web) target="_blank" rel="noopener noreferrer" title="Open directly in Paseo web/PWA" { "web" }
                }
            }
            (Some(web), None) => {
                a class="paseo-link" href=(web) target="_blank" rel="noopener noreferrer" title="Open thread in Paseo" { "Paseo ↗" }
            }
            (None, Some(app)) => {
                a class="paseo-link" href=(app) title="Open in native Paseo app" { "Paseo ↗" }
            }
            (None, None) => {}
        }
    }
}

fn gauge_meter(used: f64, max: f64) -> Markup {
    let safe_max = max.max(0.01);
    let low = safe_max * 0.7;
    let high = safe_max * 0.9;
    html! {
        meter class="gauge" min="0" max=(safe_max) low=(low) high=(high) optimum="0" value=(used.max(0.0)) {}
    }
}

fn mem_warn(used: Option<f64>, max: Option<f64>) -> bool {
    matches!((used, max), (Some(u), Some(m)) if m > 0.0 && u / m >= 0.8)
}

/// Suppresses `place` when it merely duplicates the repo basename (ignoring `-`/`_`) or owner username.
fn is_informative_place(place: &str, project: Option<&str>) -> bool {
    let trimmed = place.trim();
    if trimmed.is_empty() {
        return false;
    }
    let norm = |s: &str| -> String {
        s.chars()
            .filter(|c| !matches!(c, '-' | '_'))
            .flat_map(char::to_lowercase)
            .collect()
    };
    let place_norm = norm(trimmed);
    if let Some(proj) = project {
        if let Some((owner, repo)) = proj.split_once('/') {
            if place_norm == norm(repo) || place_norm == norm(owner) {
                return false;
            }
        } else if place_norm == norm(proj) {
            return false;
        }
    }
    true
}

/// Renders git branch names (containing `/`) as distinct branch chips and plain workspace dirs quietly.
fn place_chip_class(place: &str) -> &'static str {
    if place.contains('/') {
        "branch-chip"
    } else {
        "dir-chip"
    }
}

/// Returns `caller` only when the item's `title` was NOT already derived from `caller`.
fn show_caller(item: &Item) -> Option<&str> {
    let caller = item.caller.as_deref()?;
    if human_caller_job(caller).as_deref() == Some(item.title.as_str()) {
        return None;
    }
    Some(caller)
}

fn attention_label(count: usize) -> String {
    if count == 1 {
        "1 needs attention".to_string()
    } else {
        format!("{count} need attention")
    }
}

fn human_attention_reason(reason: &str) -> &str {
    let trimmed = reason.trim();
    if trimmed.eq_ignore_ascii_case("finished") {
        "Ready for your review"
    } else if trimmed.eq_ignore_ascii_case("permission") {
        "Waiting for permission"
    } else {
        trimmed
    }
}

fn short_repo(project: &str) -> &str {
    project.rsplit('/').next().unwrap_or(project)
}

fn signal_badge(signal: SignalState) -> Markup {
    html! {
        span class=(format!("signal {}", signal_class(signal))) {
            (signal_symbol(signal)) " " (signal_words(signal))
        }
    }
}

fn signal_class(signal: SignalState) -> &'static str {
    match signal {
        SignalState::Stopped => "stopped",
        SignalState::Decision => "decision",
        SignalState::Moving => "moving",
        SignalState::Waiting => "waiting",
        SignalState::Idle => "idle",
    }
}

fn signal_symbol(signal: SignalState) -> &'static str {
    match signal {
        SignalState::Stopped => "■",
        SignalState::Decision => "!",
        SignalState::Moving => "▶",
        SignalState::Waiting => "▽",
        SignalState::Idle => "·",
    }
}

fn signal_words(signal: SignalState) -> &'static str {
    match signal {
        SignalState::Stopped => "Stopped",
        SignalState::Decision => "Your call",
        SignalState::Moving => "Moving",
        SignalState::Waiting => "Waiting",
        SignalState::Idle => "Idle",
    }
}

fn phases(phases: &[Phase]) -> Markup {
    html! {
        ol class="phases" aria-label="Phases" {
            @for phase in phases {
                li class=(format!("phase {}", state_class(phase.state))) {
                    (phase.title) " " span class="state" {
                        (state_words(phase.state))
                        @if let Some(ran) = phase.ran_minutes {
                            " " (coarse_age(ran))
                        } @else if let Some(q) = phase.queued_minutes.filter(|q| *q >= 0.25) {
                            " " (coarse_age(q))
                        }
                    }
                }
            }
        }
    }
}

fn ended(finished: &Finished, link_runs: bool) -> Markup {
    let show_lane = finished.lane.as_deref().filter(|lane| *lane != "ordinary");
    html! {
        li class=(if finished.ok { "recent-row ok" } else { "recent-row bad" }) {
            span class=(if finished.ok { "outcome-pill ok" } else { "outcome-pill bad" }) {
                @if finished.ok { "✓ " } @else { "✗ " }
                (finished.outcome)
            }
            span class="recent-what" {
                @if let Some(lane) = show_lane {
                    span class=(if lane == "exclusive" { "lane-pill exclusive" } else { "lane-pill" }) {
                        (lane_words(lane))
                    }
                    " "
                }
                strong { (finished.project) } " "
                span class="recent-title" { (finished.title) }
                @if let Some(run) = &finished.run {
                    " " (run_badge(run, link_runs))
                }
            }
            span class="recent-time" {
                @if let Some(q) = finished.queued_minutes.filter(|q| *q >= 0.25) {
                    "waited " (duration(q)) " · "
                }
                @if let Some(ran) = finished.ran_minutes { "ran " (duration(ran)) " · " }
                (duration(finished.ago_minutes)) " ago"
                @if finished.paseo_app_url.is_some() || finished.paseo_url.is_some() {
                    " "
                    (paseo_links(finished.paseo_app_url.as_deref(), finished.paseo_url.as_deref()))
                }
            }
        }
    }
}

fn lane_words(lane: &str) -> &'static str {
    match lane {
        "ordinary" => "shared slot",
        "background" => "background slot",
        _ => "whole builder",
    }
}

fn state_class(state: PhaseState) -> &'static str {
    match state {
        PhaseState::Done => "done",
        PhaseState::Failed => "failed",
        PhaseState::Stopped => "stopped",
        PhaseState::Running => "running",
        PhaseState::Waiting => "waiting",
    }
}

fn state_words(state: PhaseState) -> &'static str {
    match state {
        PhaseState::Done => "done",
        PhaseState::Failed => "failed",
        PhaseState::Stopped => "stopped",
        PhaseState::Running => "running",
        PhaseState::Waiting => "queued",
    }
}

/// GiB with one decimal, without a trailing `.0` or `-0`.
pub fn gb(value: f64) -> String {
    let value = if value.abs() < 0.05 { 0.0 } else { value };
    let text = format!("{value:.1}");
    text.strip_suffix(".0").map(str::to_string).unwrap_or(text)
}

pub fn duration(minutes: f64) -> String {
    let whole = minutes.max(0.0).floor() as u64;
    match whole {
        0 => "under 1 min".to_string(),
        1..=59 => format!("{whole} min"),
        _ => format!("{} h {} min", whole / 60, whole % 60),
    }
}

/// Coarse age matching order up's `flow-view.ts` (`<1m`, `4m`, `2h`, `3d`).
pub fn coarse_age(minutes: f64) -> String {
    let whole = minutes.max(0.0).floor() as u64;
    match whole {
        0 => "<1m".to_string(),
        1..=59 => format!("{whole}m"),
        60..=2_879 => format!("{}h", whole / 60),
        _ => format!("{}d", whole / 1_440),
    }
}

/// `HH:MM:SS` of a Unix time, in UTC.
pub fn clock(unix: f64) -> String {
    let seconds = unix.max(0.0).floor() as u64 % 86_400;
    format!(
        "{:02}:{:02}:{:02}",
        seconds / 3_600,
        seconds / 60 % 60,
        seconds % 60
    )
}

fn short(id: &str) -> String {
    id.chars().take(8).collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::board::{GateItemState, RunningGateItem, WaitingGateItem, WorkAgent};

    fn item(title: &str) -> Item {
        Item {
            project: "example/demo".into(),
            lane: "exclusive".into(),
            class: Some("normal".into()),
            priority: 50,
            budget_gb: Some(27.0),
            jobs: Some(24),
            title: title.into(),
            command: Some("bash scripts/local-gate.sh --phased".into()),
            place: Some("feat/board".into()),
            caller: Some("lab-job-gate.service".into()),
            agent: Some("0123456789abcdef".into()),
            agent_title: None,
            agent_provider: None,
            agent_model: None,
            issue_ref: None,
            paseo_url: None,
            paseo_app_url: None,
            signal: SignalState::Moving,
            attention_reason: None,
            run: None,
            owner: Some("lab-gate-a.service".into()),
            state: GateItemState::Running(RunningGateItem {
                minutes: Some(65.4),
                queued_minutes: Some(1.5),
                memory_gb: Some(21.3),
            }),
            stale: false,
            phases: vec![
                Phase {
                    title: "format".into(),
                    state: PhaseState::Done,
                    queued_minutes: Some(0.1),
                    ran_minutes: Some(0.5),
                },
                Phase {
                    title: "tests".into(),
                    state: PhaseState::Running,
                    queued_minutes: Some(1.0),
                    ran_minutes: Some(4.0),
                },
            ],
        }
    }

    fn board(layout: Layout, waiting: Vec<Item>) -> Board {
        let queue_oldest_minutes = waiting
            .iter()
            .filter_map(|item| item.minutes())
            .reduce(f64::max);
        Board {
            now: 1_796_688_000.0 + 3_723.0,
            cores: 24,
            mem_total_gb: 31,
            pool_gb: 27,
            pool_jobs: 24,
            running_count: 1,
            waiting_count: waiting.len(),
            coding_count: 0,
            attention_count: 0,
            error_count: 0,
            coding_signal: SignalState::Idle,
            gate_signal: SignalState::Moving,
            gate_full: matches!(&layout, Layout::Exclusive { .. }),
            gate_blocked: false,
            next_wait_summary: None,
            queue_oldest_minutes,
            recent_median_wait_minutes: Some(1.0),
            recent_median_run_minutes: Some(3.0),
            paseo_url: None,
            paseo_server_id: None,
            paseo_memory_gb: None,
            paseo_memory_max_gb: None,
            agents_memory_gb: None,
            agents_memory_max_gb: None,
            coding: vec![],
            work_units: vec![],
            layout,
            waiting,
            stale: vec![],
            recent: vec![Finished {
                project: "example/order-up".into(),
                title: "suite".into(),
                outcome: "exit 0".into(),
                ok: true,
                queued_minutes: Some(1.0),
                ran_minutes: Some(3.0),
                ago_minutes: 12.0,
                lane: None,
                run: None,
                paseo_agent: None,
                paseo_url: None,
                paseo_app_url: None,
            }],
            repeat_failures: vec![],
            witness_alerts: vec![],
            unreadable: 0,
            capacity: None,
            remote: None,
        }
    }

    #[test]
    fn the_page_loads_htmx_and_polls_the_fragment_with_relative_urls() {
        let html = page(&board(
            Layout::Exclusive {
                items: vec![item("tests")],
            },
            vec![],
        ))
        .into_string();
        assert!(
            html.contains(r#"<script src="assets/htmx-4.0.0.min.js" defer></script>"#),
            "{html}"
        );
        assert!(html.contains(r#"href="assets/board.css""#));
        assert!(
            html.contains(r#"<meta name="htmx-config" content="{&quot;includeIndicatorCSS&quot;:false,&quot;noSwap&quot;:[204,304,&quot;4xx&quot;,&quot;5xx&quot;],&quot;history&quot;:false}">"#),
            "{html}"
        );
        assert!(html.contains(r#"hx-get="board" hx-trigger="every 5s" hx-swap="outerHTML""#));
        assert!(!html.contains("style="), "the CSP allows no inline styles");
        assert!(
            !html.contains("<script>"),
            "the CSP allows no inline scripts"
        );
    }

    #[test]
    fn a_running_gate_shows_where_it_is_and_what_it_uses() {
        let html = fragment(&board(
            Layout::Exclusive {
                items: vec![item("tests")],
            },
            vec![],
        ))
        .into_string();
        for text in [
            "Whole builder",
            "Bridged · 100% range · 1h",
            "✓ Queue 1m",
            "▶ Whole builder 1h",
            "med 3m run / 1m wait",
            "example/demo",
            "feat/board",
            "lab-job-gate.service",
            "agent 01234567",
            "running 1 h 5 min",
            "21.3 of 27 GiB",
            "24 jobs",
            r#"<li class="phase done">format <span class="state">done &lt;1m</span></li>"#,
            r#"<li class="phase running">tests <span class="state">running 4m</span></li>"#,
            "updated 01:02:03 UTC",
            "Nothing waits.",
            "exit 0",
            "waited 1 min · ran 3 min · 12 min ago",
        ] {
            assert!(html.contains(text), "missing {text:?} in {html}");
        }
        assert!(
            !html.contains(">normal<"),
            "default normal priority class stays silent"
        );
    }

    #[test]
    fn coding_bench_renders_work_unit_cards_andon_signals_memory_and_paseo_app_links() {
        let mut shown = board(
            Layout::Shared {
                slots: vec![None, None],
                used_gb: 0.0,
                used_jobs: 0,
                limit_gb: 8,
                limit_jobs: 12,
            },
            vec![],
        );
        shown.running_count = 0;
        shown.gate_signal = SignalState::Idle;
        shown.coding_count = 1;
        shown.attention_count = 1;
        shown.coding_signal = SignalState::Decision;
        shown.paseo_memory_gb = Some(6.5);
        shown.paseo_memory_max_gb = Some(10.0);
        shown.agents_memory_gb = Some(3.9);
        shown.agents_memory_max_gb = Some(10.0);
        shown.coding = vec![WorkUnit {
            key: "workstream:LAB-84".into(),
            issue_ref: Some("LAB-84".into()),
            project: Some("example/order-up".into()),
            title: "Work units on board".into(),
            place: Some("feat/board-work-units".into()),
            station: "coding".into(),
            signal: SignalState::Decision,
            attention_reason: Some("Confirm layout".into()),
            kitchen_run: None,
            minutes: Some(4.0),
            agents: vec![WorkAgent {
                id: "2390c5b3-cd6b-4af2-8bb0-5c376370f602".into(),
                provider: Some("antigravity".into()),
                model: Some("gemini-4-neon".into()),
                role: Some("implement".into()),
                status: "running".into(),
                requires_attention: true,
                attention_reason: Some("Confirm layout".into()),
                kitchen_run: None,
                activity_minutes: Some(4.0),
                paseo_url: Some(
                    "https://paseo.example.test/h/srv_1/agent/2390c5b3-cd6b-4af2-8bb0-5c376370f602"
                        .into(),
                ),
                paseo_app_url: Some(
                    "paseo://h/srv_1/agent/2390c5b3-cd6b-4af2-8bb0-5c376370f602".into(),
                ),
            }],
            gate_lane: None,
            queue_position: None,
            wait_reason: None,
            phases: vec![],
            paseo_url: Some(
                "https://paseo.example.test/h/srv_1/agent/2390c5b3-cd6b-4af2-8bb0-5c376370f602"
                    .into(),
            ),
            paseo_app_url: Some(
                "paseo://h/srv_1/agent/2390c5b3-cd6b-4af2-8bb0-5c376370f602".into(),
            ),
        }];
        let html = fragment(&shown).into_string();
        for text in [
            "Kitchen Brigade",
            "! Your call",
            "! 1 needs attention",
            "agents ",
            "3.9 of 10 GiB",
            "paseo.service ",
            "6.5 of 10 GiB",
            "LAB-84",
            "Work units on board",
            "gemini-4-neon",
            "agent 2390c5b3",
            "! Confirm layout",
            r#"data-paseo-app="paseo://h/srv_1/agent/2390c5b3-cd6b-4af2-8bb0-5c376370f602""#,
            r#"href="https://paseo.example.test/h/srv_1/agent/2390c5b3-cd6b-4af2-8bb0-5c376370f602""#,
            "Paseo ↗",
            "0 of 8 GiB",
            "0 of 12 jobs",
        ] {
            assert!(html.contains(text), "missing {text:?} in {html}");
        }
        assert!(!html.contains("-0 of 8 GiB"));
    }

    #[test]
    fn waiting_gates_suppress_boilerplate_and_show_truthful_blocked_slot() {
        let mut waiter = item("clippy");
        waiter.state = GateItemState::Waiting(WaitingGateItem {
            minutes: Some(53.0),
            reason: Some("Both gate slots are occupied".into()),
            queue_position: None,
            display_reason: None,
        });
        waiter.phases.clear();
        let mut shared = waiter.clone();
        shared.lane = "ordinary".into();
        shared.budget_gb = Some(4.0);
        shared.jobs = Some(2);
        shared.state.as_waiting_mut().unwrap().reason = Some(GENERIC_OLDER_WAIT.into());
        let mut single = shared.clone();
        single.jobs = Some(1);
        let layout = Layout::Shared {
            slots: vec![Some(item("app-check")), None],
            used_gb: 6.0,
            used_jobs: 8,
            limit_gb: 10,
            limit_jobs: 12,
        };
        let mut stopped = item("old gate");
        stopped.stale = true;
        stopped.state = GateItemState::Waiting(WaitingGateItem {
            minutes: Some(65.4),
            ..WaitingGateItem::default()
        });
        let mut shown = board(layout, vec![waiter, shared, single]);
        shown.gate_blocked = true;
        shown.gate_full = true;
        shown.next_wait_summary =
            Some("4 GiB, 4 jobs left — #1 (example/demo) needs whole builder".into());
        shown.stale = vec![stopped];
        let html = fragment(&shown).into_string();
        for text in [
            "6 of 10 GiB",
            "8 of 12 jobs",
            "3 waiting · oldest 53m",
            "Slot 2",
            "Blocked",
            "Held for #1",
            "4 GiB, 4 jobs left — #1 (example/demo) needs whole builder",
            "whole builder",
            "shared slot",
            "waiting 53 min",
            "Waits for: 4 GiB, 4 jobs left — #1 (example/demo) needs whole builder",
            r#"class="work stale""#,
            "stale · queued 1 h 5 min",
            "Stopped, not yet cleared",
            "lab-gate removes this record at the next admission",
            "4 GiB",
            "<span>2 jobs</span>",
            "<span>1 job</span>",
        ] {
            assert!(html.contains(text), "missing {text:?} in {html}");
        }
        assert!(
            !html.contains("Both gate slots are occupied ("),
            "avoid contradictory slot-count parenthetical: {html}"
        );
        assert!(
            !html.contains(GENERIC_OLDER_WAIT),
            "repetitive older-gate boilerplate suppressed on #2+"
        );
        let queue_html = html
            .split(r#"<ol class="queue-list">"#)
            .nth(1)
            .and_then(|rest| rest.split("</ol>").next())
            .expect("queue list rendered");
        assert!(
            !queue_html.contains("27 GiB"),
            "a waiting exclusive gate shows drains pool, not raw exclusive budget: {queue_html}"
        );
    }

    #[test]
    fn recent_repeat_failures_surface_jidoka_callout() {
        let mut shown = board(
            Layout::Shared {
                slots: vec![None, None],
                used_gb: 0.0,
                used_jobs: 0,
                limit_gb: 10,
                limit_jobs: 12,
            },
            vec![],
        );
        shown.running_count = 0;
        shown.recent = vec![
            Finished {
                project: "acme/coordinator".into(),
                title: "slice-a-5".into(),
                outcome: "exit 1".into(),
                ok: false,
                queued_minutes: Some(2.0),
                ran_minutes: Some(5.0),
                ago_minutes: 8.0,
                lane: Some("ordinary".into()),
                run: None,
                paseo_agent: None,
                paseo_url: None,
                paseo_app_url: None,
            },
            Finished {
                project: "acme/coordinator".into(),
                title: "slice-a-4".into(),
                outcome: "exit 101".into(),
                ok: false,
                queued_minutes: Some(0.5),
                ran_minutes: Some(1.0),
                ago_minutes: 18.0,
                lane: Some("exclusive".into()),
                run: None,
                paseo_agent: None,
                paseo_url: None,
                paseo_app_url: None,
            },
        ];
        shown.repeat_failures = vec![RepeatFailure {
            project: "acme/coordinator".into(),
            count: 2,
        }];
        let html = fragment(&shown).into_string();
        assert!(html.contains("acme/coordinator ×2"), "{html}");
        assert!(html.contains("2 recent failed"), "{html}");
        assert!(html.contains("slice-a-5"), "{html}");
    }

    #[test]
    fn recorded_text_is_escaped() {
        let html = fragment(&board(
            Layout::Exclusive {
                items: vec![item("<script>alert(1)</script>")],
            },
            vec![],
        ))
        .into_string();
        assert!(!html.contains("<script>alert"));
        assert!(html.contains("&lt;script&gt;alert(1)&lt;/script&gt;"));
    }

    #[test]
    fn pipeline_graph_and_embedded_run_links_honor_strict_csp() {
        let mut active_item = item("cargo test");
        active_item.lane = "ordinary".into();
        active_item.run = Some("run-abc-123".into());
        active_item.budget_gb = Some(6.0);
        active_item.jobs = Some(6);
        active_item.state.as_running_mut().unwrap().memory_gb = Some(3.2);

        let mut waiter = item("vm-gate");
        waiter.lane = "exclusive".into();
        waiter.run = Some("run-excl-99".into());
        waiter.state = GateItemState::Waiting(WaitingGateItem {
            minutes: Some(8.0),
            ..WaitingGateItem::default()
        });

        let mut shown = board(
            Layout::Shared {
                slots: vec![Some(active_item), None, None],
                used_gb: 6.0,
                used_jobs: 6,
                limit_gb: 18,
                limit_jobs: 18,
            },
            vec![waiter],
        );
        shown.gate_blocked = true;
        shown.next_wait_summary = Some("12 GiB, 12 jobs left — #1 needs whole builder".into());

        let html = fragment_embedded(&shown).into_string();
        assert!(!html.contains("style="), "strict CSP forbids inline styles");
        assert!(
            !html.contains("<script>"),
            "strict CSP forbids inline scripts"
        );
        for expected in [
            r#"class="ticket-rail-frame""#,
            r#"class="ticket-rail-bar""#,
            r#"class="pipeline-graph""#,
            r#"class="flow-edge blocked""#,
            r#"class="edge-valve""#,
            "held #1",
            r#"class="slot-pip occupied""#,
            r#"class="slot-pip blocked""#,
            r#"class="burner-svg firing""#,
            r#"class="burner-svg holding""#,
            r#"class="mini-burner firing""#,
            r#"class="spark-strip""#,
            "Prep",
            "Ticket rail",
            "The Range",
            "Plated",
            "Work in motion",
            r#"href="/runs/run-abc-123""#,
            r#"href="/runs/run-excl-99""#,
        ] {
            assert!(html.contains(expected), "missing {expected:?} in {html}");
        }

        // Exclusive layout renders the double-bridge induction coil without inline styles.
        let excl_html = fragment_embedded(&board(
            Layout::Exclusive {
                items: vec![item("nix flake check")],
            },
            vec![],
        ))
        .into_string();
        assert!(!excl_html.contains("style="));
        assert!(excl_html.contains(r#"class="burner-svg bridge""#));
        assert!(excl_html.contains("Bridged · 100% range"));

        // Unsafe run IDs must never become links.
        let mut unsafe_board = shown.clone();
        if let Layout::Shared { ref mut slots, .. } = unsafe_board.layout {
            if let Some(Some(it)) = slots.first_mut() {
                it.run = Some("../escape".into());
            }
        }
        let unsafe_html = fragment_embedded(&unsafe_board).into_string();
        assert!(!unsafe_html.contains("/runs/../escape"));

        // Refire loop renders cleanly and highlights when a recent gate failed for a coding unit.
        assert!(html.contains(r#"class="pipeline-return-loop""#));
        assert!(html.contains("↩ REFIRE LOOP"));
        let mut refired_board = shown.clone();
        refired_board.coding.push(WorkUnit {
            key: "workstream:LAB-55".into(),
            issue_ref: Some("LAB-55".into()),
            project: Some("example/order-up".into()),
            title: "Fix flaky route".into(),
            place: Some("feat/fix".into()),
            station: "coding".into(),
            signal: SignalState::Moving,
            attention_reason: None,
            kitchen_run: None,
            minutes: Some(3.0),
            agents: vec![],
            gate_lane: None,
            queue_position: None,
            wait_reason: None,
            phases: vec![],
            paseo_url: None,
            paseo_app_url: None,
        });
        refired_board.recent.insert(
            0,
            Finished {
                project: "example/order-up".into(),
                title: "cargo test".into(),
                outcome: "exit 1".into(),
                ok: false,
                queued_minutes: Some(0.5),
                ran_minutes: Some(2.0),
                ago_minutes: 1.0,
                lane: Some("ordinary".into()),
                run: None,
                paseo_agent: None,
                paseo_url: None,
                paseo_app_url: None,
            },
        );
        let refired_html = fragment_embedded(&refired_board).into_string();
        assert!(refired_html.contains(r#"class="pipeline-return-loop hot""#));
        assert!(refired_html.contains("↩ refired · exit 1"));
        assert!(refired_html.contains("↩ Coding"));

        // Witness alerts render strict-CSP safe without inline styles and link to ../health when embedded.
        let mut witness_board = shown.clone();
        witness_board.witness_alerts.push(WitnessAlert {
            kind: "thrashing".into(),
            agent_id: "ag-thrash".into(),
            title: "Retry loop".into(),
            project: Some("example/order-up".into()),
            model: Some("sonnet".into()),
            fail_streak: 4,
            minutes: Some(1.0),
            summary: "4 gate fails in a row".into(),
            paseo_url: Some("https://paseo.example/t/ag-thrash".into()),
            paseo_app_url: None,
        });
        let witness_html = fragment_embedded(&witness_board).into_string();
        assert!(!witness_html.contains("style="));
        assert!(witness_html.contains(r#"id="witness-calls""#));
        assert!(witness_html.contains("WITNESS · THRASHING"));
        assert!(witness_html.contains("4 gate fails in a row"));
        assert!(witness_html.contains(r#"href="../health""#));
    }

    #[test]
    fn numbers_read_naturally() {
        assert_eq!(gb(-0.0), "0");
        assert_eq!(gb(-0.01), "0");
        assert_eq!(gb(27.0), "27");
        assert_eq!(gb(21.3), "21.3");
        assert_eq!(gb(4.0), "4");
        assert_eq!(duration(0.4), "under 1 min");
        assert_eq!(duration(59.9), "59 min");
        assert_eq!(duration(125.0), "2 h 5 min");
        assert_eq!(coarse_age(0.2), "<1m");
        assert_eq!(coarse_age(4.9), "4m");
        assert_eq!(coarse_age(125.0), "2h");
        assert_eq!(coarse_age(3_000.0), "2d");
        assert_eq!(clock(1_796_688_000.0 + 3_723.0), "01:02:03");
    }
}
