//! Value-stream Flow map views (`/flow`, `/flow/{kind}`, and polled `/fragments/flow`).

use std::borrow::Cow;
use std::collections::{BTreeMap, HashMap};

use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::Response;
use maud::{html, Markup};
use order_up_core::flow_map::{FlowMap, FlowStation, FlowTicket, TargetFlowMap};
use order_up_core::model::OrderState;
use order_up_webkit::components::{
    empty_state, format_observed_clock, pr_link, ref_badge, relative_age, short_id, signal_chip,
    stage_badge, stat_strip, StatItem, Tone,
};
use order_up_webkit::NavItem;
use serde::Deserialize;
use time::OffsetDateTime;

use crate::actor::Actor;
use crate::pages::{
    encode_segment, guarded_html, render_error, render_fragment_with_topbar, render_view,
};
use crate::state::AppState;

#[derive(Debug, Deserialize, Default)]
pub struct FlowPageQuery {
    pub target: Option<String>,
    pub kind: Option<String>,
}

/// `GET /flow` — full Flow map (all kinds).
pub async fn page(
    _actor: Actor,
    State(state): State<AppState>,
    Query(query): Query<FlowPageQuery>,
    headers: HeaderMap,
) -> Response {
    render_flow(
        &state,
        &headers,
        query.target.as_deref(),
        query.kind.as_deref(),
    )
    .await
}

/// `GET /flow/{kind}` — Flow map filtered to one work-order kind.
pub async fn page_by_kind(
    _actor: Actor,
    State(state): State<AppState>,
    Path(kind): Path<String>,
    Query(query): Query<FlowPageQuery>,
    headers: HeaderMap,
) -> Response {
    render_flow(&state, &headers, query.target.as_deref(), Some(&kind)).await
}

pub(crate) async fn build_flow_markup(
    state: &AppState,
    selected_target: Option<&str>,
    selected_kind: Option<&str>,
) -> order_up_core::Result<Markup> {
    let now = state.now();
    let registry = state.load_registry();
    let now_unix = now.unix_timestamp() as f64;
    let (map_res, orders_res, overview_res, autonomy_res) = tokio::join!(
        state
            .db
            .flow_map(&registry, &state.limits, now, 7, &state.live_environments),
        state.db.list_orders(Some(OrderState::Open)),
        state.db.runs_overview(now_unix),
        crate::api::compute_verified_autonomy_report(state, 30, selected_target),
    );
    let map = map_res?;
    let open_orders = orders_res.unwrap_or_default();
    let runs = overview_res.map(|o| o.runs).unwrap_or_default();
    let autonomy = autonomy_res.ok();
    let open_by_target = count_open_orders_by_target(&open_orders, &runs, selected_kind);
    let order_by_issue: HashMap<&str, &str> = open_orders
        .iter()
        .flat_map(|o| {
            o.issues
                .iter()
                .map(move |i| (i.identifier.as_str(), o.id.as_str()))
        })
        .collect();
    Ok(render_flow_fragment(
        super::git_queue::panel(state, selected_target).await,
        &map,
        &open_by_target,
        &order_by_issue,
        autonomy.as_ref(),
        now,
        selected_target,
        selected_kind,
    ))
}

/// `GET /fragments/flow` — polled htmx fragment for the active target + kind filter.
pub async fn fragment(
    _actor: Actor,
    State(state): State<AppState>,
    Query(query): Query<FlowPageQuery>,
) -> Response {
    match build_flow_markup(&state, query.target.as_deref(), query.kind.as_deref()).await {
        Ok(markup) => render_fragment_with_topbar(&state, NavItem::Flow, markup).await,
        Err(err) => {
            state.metrics.inc_errors();
            guarded_html(
                StatusCode::INTERNAL_SERVER_ERROR,
                order_up_webkit::components::error_panel(
                    500,
                    "Flow refresh failed",
                    &err.to_string(),
                ),
            )
        }
    }
}

async fn render_flow(
    state: &AppState,
    headers: &HeaderMap,
    selected_target: Option<&str>,
    selected_kind: Option<&str>,
) -> Response {
    let now = state.now();
    let now_unix = now.unix_timestamp() as f64;
    let registry = state.load_registry();
    let (map_res, orders_res, overview_res, autonomy_res) = tokio::join!(
        state
            .db
            .flow_map(&registry, &state.limits, now, 7, &state.live_environments),
        state.db.list_orders(Some(OrderState::Open)),
        state.db.runs_overview(now_unix),
        crate::api::compute_verified_autonomy_report(state, 30, selected_target),
    );
    let map = match map_res {
        Ok(m) => m,
        Err(err) => {
            state.metrics.inc_errors();
            return render_error(
                state,
                headers,
                StatusCode::INTERNAL_SERVER_ERROR,
                "Flow map unavailable",
                &err.to_string(),
            )
            .await;
        }
    };
    let open_orders = orders_res.unwrap_or_default();
    let runs = overview_res.map(|o| o.runs).unwrap_or_default();
    let autonomy = autonomy_res.ok();
    let open_by_target = count_open_orders_by_target(&open_orders, &runs, selected_kind);
    let order_by_issue: HashMap<&str, &str> = open_orders
        .iter()
        .flat_map(|o| {
            o.issues
                .iter()
                .map(move |i| (i.identifier.as_str(), o.id.as_str()))
        })
        .collect();
    let title = match selected_kind {
        Some(k) if !k.is_empty() => format!("Flow · {k}"),
        _ => "Flow map".to_owned(),
    };
    let frag = render_flow_fragment(
        super::git_queue::panel(state, selected_target).await,
        &map,
        &open_by_target,
        &order_by_issue,
        autonomy.as_ref(),
        now,
        selected_target,
        selected_kind,
    );
    render_view(state, headers, &title, Some(NavItem::Flow), &[], frag).await
}

fn count_open_orders_by_target(
    orders: &[order_up_core::model::OrderSummary],
    runs: &[order_up_core::delivery::OrderRunSummary],
    kind_filter: Option<&str>,
) -> HashMap<String, usize> {
    let run_by_issue: HashMap<&str, &order_up_core::delivery::OrderRunSummary> = runs
        .iter()
        .filter(|r| !r.identifier.is_empty())
        .map(|r| (r.identifier.as_str(), r))
        .collect();
    let mut counts = HashMap::new();
    for order in orders {
        if kind_filter.is_some_and(|kind| order.kind != kind) {
            continue;
        }
        let is_cancelled = !order.issues.is_empty()
            && order.issues.iter().all(|i| {
                run_by_issue
                    .get(i.identifier.as_str())
                    .is_some_and(|r| r.stage == "cancelled")
            });
        if !is_cancelled {
            *counts.entry(order.target_id.clone()).or_insert(0) += 1;
        }
    }
    counts
}

fn format_usage(count: u64, limit: u64) -> String {
    if limit >= order_up_core::config::Limits::UNLIMITED {
        count.to_string()
    } else {
        format!("{count} / {limit}")
    }
}

#[allow(clippy::too_many_arguments)]
fn render_flow_fragment(
    git_queue: Markup,
    map: &FlowMap,
    open_by_target: &HashMap<String, usize>,
    order_by_issue: &HashMap<&str, &str>,
    autonomy: Option<&order_up_core::autonomy::VerifiedAutonomyReport>,
    now: OffsetDateTime,
    selected_target: Option<&str>,
    selected_kind: Option<&str>,
) -> Markup {
    let kind_filter = selected_kind.filter(|s| !s.is_empty());
    let chosen_target: Option<&TargetFlowMap> = match selected_target.filter(|s| !s.is_empty()) {
        Some(id) => map
            .targets
            .iter()
            .find(|t| t.id == id || t.name == id)
            .or_else(|| map.targets.first()),
        None => map
            .targets
            .iter()
            .find(|t| t.stations.iter().any(|s| !s.tickets.is_empty()))
            .or_else(|| map.targets.first()),
    };

    // Collect every kind present on the chosen target for kind chips.
    let mut kinds: BTreeMap<String, String> = BTreeMap::new();
    if let Some(target) = chosen_target {
        for route in &target.routes {
            if let Some(ref k) = route.kind {
                kinds.entry(k.clone()).or_insert_with(|| route.name.clone());
            }
        }
    }

    let poll_url = match (chosen_target.map(|t| t.id.as_str()), kind_filter) {
        (Some(tid), Some(k)) => format!(
            "/fragments/flow?target={}&kind={}",
            encode_segment(tid),
            encode_segment(k)
        ),
        (Some(tid), None) => format!("/fragments/flow?target={}", encode_segment(tid)),
        (None, Some(k)) => format!("/fragments/flow?kind={}", encode_segment(k)),
        (None, None) => "/fragments/flow".to_owned(),
    };

    let shared = &map.shared;
    let capacity_stats = [
        StatItem {
            label: "Line Cook slots",
            value: format!("{} / {}", shared.coding.running, shared.coding.limit).into(),
            sub: Some(if shared.coding.cleanup > 0 {
                Cow::Owned(format!("managed slots · {} cleanup", shared.coding.cleanup))
            } else {
                Cow::Borrowed("managed coding slots")
            }),
            class: if shared.coding.running >= shared.coding.limit {
                "warn"
            } else {
                ""
            },
        },
        StatItem {
            label: "Expeditor slots",
            value: format!(
                "{} / {}",
                shared.builder.checking.len(),
                shared.builder.limit
            )
            .into(),
            sub: Some(format!("{} queued for verification", shared.builder.waiting).into()),
            class: if shared.builder.waiting > 0 {
                "warn"
            } else {
                ""
            },
        },
        StatItem {
            label: "Open PRs",
            value: format_usage(shared.prs.open, shared.prs.limit).into(),
            sub: Some(Cow::Borrowed("Order Up pull requests")),
            class: if shared.prs.open >= shared.prs.limit {
                "warn"
            } else {
                ""
            },
        },
        StatItem {
            label: "Starts today",
            value: format_usage(shared.starts.today, shared.starts.limit).into(),
            sub: Some(Cow::Borrowed(&shared.starts.day)),
            class: if shared.starts.today >= shared.starts.limit {
                "warn"
            } else {
                ""
            },
        },
        super::orders::autonomy_stat_item(autonomy),
    ];

    let sse_url = poll_url.replacen("/fragments/flow", "/events/flow", 1);

    html! {
        section id="flow-view" hx-get=(poll_url) hx-trigger="every 15s" hx-swap="outerHTML" data-sse-url=(sse_url) {
            div class="page-head" {
                div {
                    div class="meta-row" {
                        h1 { "Flow map" }
                        span class="pass-tag" { "Kitchen pass" }
                    }
                    p class="subtitle" {
                        "Value stream · Observed " (format_observed_clock(&map.observed)) " · "
                        span class="sse-status" { "15s poll" }
                    }
                }
                div class="meta-row" {
                    a href="/calls" { "Needs your call →" }
                    a href="/builder/" { "Builder floor →" }
                }
            }

            @if let Some(hold) = &shared.hold {
                div class="banner" {
                    strong { "Queue held: " }
                    span { (hold) }
                }
            }

            h2 class="section-title" { "Kitchen Brigade" }
            (stat_strip(&capacity_stats))
            (git_queue)

            @if map.targets.is_empty() {
                (empty_state("No enrolled repositories", "Configure projects.toml to inspect repository value-stream stations."))
            } @else {
                // Repository selector tabs
                nav class="tabs" aria-label="Repositories" {
                    @for t in &map.targets {
                        @let active = chosen_target.is_some_and(|c| c.id == t.id);
                        @let href = match kind_filter {
                            Some(k) => format!("/flow/{}?target={}", encode_segment(k), encode_segment(&t.id)),
                            None => format!("/flow?target={}", encode_segment(&t.id)),
                        };
                        @let ticket_count: usize = match kind_filter {
                            Some(k) => t
                                .routes
                                .iter()
                                .filter(|r| r.kind.as_deref() == Some(k))
                                .flat_map(|r| &r.stations)
                                .map(|s| s.tickets.len())
                                .sum(),
                            None => t.stations.iter().map(|s| s.tickets.len()).sum(),
                        };
                        @let open_orders = open_by_target.get(&t.id).copied().unwrap_or(0);
                        @let unconfigured = is_unconfigured_target(t);
                        a class=(if active { "tab active" } else { "tab" }) aria-current=[active.then_some("page")] href=(href) {
                            (t.name)
                            @if ticket_count > 0 {
                                span class="nav-pill accent" title="Active or stopped runs on route" { (ticket_count) }
                            } @else if open_orders > 0 {
                                span class="nav-pill" title="Open orders without active run" { (open_orders) " open" }
                            } @else if unconfigured {
                                span class="nav-pill" title="No .order-up.toml stage manifest read" { "no config" }
                            }
                        }
                    }
                }

                @if let Some(target) = chosen_target {
                    // Kind filter chips when kinds are in use
                    @if !kinds.is_empty() || kind_filter.is_some() {
                        nav class="tabs" aria-label="Work kinds" {
                            @let all_href = format!("/flow?target={}", encode_segment(&target.id));
                            a class=(if kind_filter.is_none() { "tab active" } else { "tab" }) aria-current=[kind_filter.is_none().then_some("page")] href=(all_href) {
                                "All kinds"
                            }
                            @for (k, name) in &kinds {
                                @let k_href = format!("/flow/{}?target={}", encode_segment(k), encode_segment(&target.id));
                                @let k_active = kind_filter == Some(k.as_str());
                                a class=(if k_active { "tab active" } else { "tab" }) aria-current=[k_active.then_some("page")] href=(k_href) {
                                    (name) " " span class="muted mono small" { "(" (k) ")" }
                                }
                            }
                        }
                    }

                    (render_target_flow(target, order_by_issue, now, kind_filter))
                }
            }
        }
    }
}

fn station_tone(tickets: &[FlowTicket]) -> &'static str {
    if tickets.is_empty() {
        return "empty";
    }
    if tickets
        .iter()
        .any(|t| Tone::from_state(&t.state) == Tone::Stopped)
    {
        return "stopped";
    }
    if tickets
        .iter()
        .any(|t| Tone::from_state(&t.state) == Tone::Decision)
    {
        return "decision";
    }
    if tickets
        .iter()
        .any(|t| Tone::from_state(&t.state) == Tone::Moving)
    {
        return "moving";
    }
    if tickets.iter().any(|t| t.waiting) {
        return "waiting";
    }
    "done"
}

fn render_rail_arrow(active: bool, warn: bool) -> Markup {
    let cls = if warn {
        "flow-rail-edge warn"
    } else if active {
        "flow-rail-edge active"
    } else {
        "flow-rail-edge"
    };
    html! {
        span class=(cls) aria-hidden="true" {
            svg viewBox="0 0 24 16" role="presentation" {
                line class="edge-line" x1="1" y1="8" x2="17" y2="8" {}
                polygon class="edge-head" points="16,4 23,8 16,12" {}
            }
        }
    }
}

fn is_unconfigured_target(target: &TargetFlowMap) -> bool {
    let has_checks = target.stations.iter().any(|s| !s.checks.is_empty())
        || !target.extended.checks.is_empty()
        || !target.deployed.checks.is_empty()
        || !target.line.is_empty();
    target.checks_read.is_none() && !has_checks && target.checks_error.is_some()
}

fn rework_source_reason(id: &str, kind: &str) -> Option<&'static str> {
    match kind {
        "software.verify" => Some("failed gate"),
        "software.review" => Some("changes requested"),
        "software.decision" => Some("sent back"),
        _ => match id {
            "verification" => Some("failed gate"),
            "review" => Some("changes requested"),
            "decision" => Some("sent back"),
            _ => None,
        },
    }
}

fn is_build_station(id: &str, kind: &str) -> bool {
    kind == "software.build" || id == "coding"
}

fn render_station_rail<'a, I>(stations: I) -> Markup
where
    I: IntoIterator<Item = (&'a str, &'a str, &'a str, &'a [FlowTicket])>,
{
    let items: Vec<(&str, &str, &str, &[FlowTicket])> = stations.into_iter().collect();
    if items.is_empty() {
        return html! {};
    }
    let build_idx = items
        .iter()
        .position(|(id, _, kind, _)| is_build_station(id, kind));
    let mut rework_sources: Vec<&str> = Vec::new();
    let mut refired_count = 0usize;
    let mut at_risk_count = 0usize;
    for (idx, (id, label, kind, tickets)) in items.iter().enumerate() {
        let is_source =
            build_idx.is_some_and(|b| idx > b) && rework_source_reason(id, kind).is_some();
        if is_source {
            rework_sources.push(label);
        }
        for ticket in *tickets {
            if ticket.off_route.is_some() {
                continue;
            }
            let active = !matches!(ticket.state.as_str(), "done" | "cancelled" | "closed");
            if active
                && ((ticket.fix_round > 0 || ticket.attempt > 1) || ticket.follow_up.is_some())
            {
                refired_count += 1;
            }
            if is_source && matches!(ticket.state.as_str(), "stopped" | "decision") {
                at_risk_count += 1;
            }
        }
    }
    let has_loop = build_idx.is_some() && !rework_sources.is_empty();
    let target_label = build_idx.map(|i| items[i].1).unwrap_or("Coding");
    let loop_hot = refired_count > 0 || at_risk_count > 0;

    html! {
        div class="flow-rail-wrap" {
            nav class="flow-rail" aria-label="Station flow graph" {
                @for (idx, (id, label, _kind, tickets)) in items.iter().enumerate() {
                    @let tone = station_tone(tickets);
                    @let waiting = tickets.iter().filter(|t| t.waiting).count();
                    @if idx > 0 {
                        @let prev = items[idx - 1].3;
                        @let edge_active = !prev.is_empty() || !tickets.is_empty();
                        @let edge_warn = prev.iter().any(|t| t.waiting || Tone::from_state(&t.state) == Tone::Decision);
                        (render_rail_arrow(edge_active, edge_warn))
                    }
                    @if tickets.is_empty() {
                        span class=(format!("flow-rail-node {tone}")) {
                            span class="flow-rail-label" { (format!("{:02}", idx + 1)) " · " (label) }
                            span class="flow-rail-count" { "0" }
                        }
                    } @else {
                        a class=(format!("flow-rail-node {tone}")) href=(format!("#station-{id}")) {
                            span class="flow-rail-label" { (format!("{:02}", idx + 1)) " · " (label) }
                            span class="flow-rail-count" {
                                (tickets.len())
                                @if waiting > 0 {
                                    " " span class="muted small" { "(▽ " (waiting) ")" }
                                }
                            }
                        }
                    }
                }
            }
            @if has_loop {
                div class=(if loop_hot { "flow-return-loop hot" } else { "flow-return-loop" }) aria-label="Send-back refire loop to Coding" {
                    svg class="return-loop-svg" viewBox="0 0 84 18" width="84" height="18" aria-hidden="true" role="presentation" {
                        path class="return-path" d="M 80 3 L 80 11 Q 80 14 76 14 L 11 14 Q 7 14 7 10 L 7 6" {}
                        polygon class="return-head" points="3,8 7,2 11,8" {}
                    }
                    span class="return-tag" { "↩ Refire loop" }
                    span class="return-copy" {
                        @if loop_hot {
                            @if refired_count > 0 {
                                (refired_count) " refired"
                                @if at_risk_count > 0 { " · " }
                            }
                            @if at_risk_count > 0 {
                                (at_risk_count) " at gate/review"
                            }
                            " · returns to " (target_label)
                        } @else {
                            (rework_sources.join(", ")) " can send work back to " (target_label)
                        }
                    }
                }
            }
        }
    }
}

fn render_adhoc_panel(target: &TargetFlowMap) -> Markup {
    html! {
        div class="panel adhoc-panel" {
            div class="meta-row" {
                span class="pass-tag" { "Ad-hoc · no .order-up.toml" }
                strong { (target.name) }
            }
            div class="adhoc-track" aria-label="Ad-hoc flow path" {
                span class="adhoc-step" { "Coding (Paseo)" }
                span class="muted" aria-hidden="true" { "→" }
                span class="adhoc-step" { "Gate (lab-gate)" }
                span class="muted" aria-hidden="true" { "→" }
                span class="adhoc-step" { "Manual PR" }
                span class="return-tag" { "↩ fail returns to Coding" }
            }
            p class="muted small" {
                "order up only runs the automated Refit route for repositories that commit a "
                code { ".order-up.toml" }
                " stage manifest. Until one is added, work runs directly through Paseo and lab-gate."
            }
        }
    }
}

fn render_target_flow(
    target: &TargetFlowMap,
    order_by_issue: &HashMap<&str, &str>,
    now: OffsetDateTime,
    kind_filter: Option<&str>,
) -> Markup {
    let unconfigured = is_unconfigured_target(target);
    let any_active_tickets = target.stations.iter().any(|s| !s.tickets.is_empty())
        || target
            .routes
            .iter()
            .any(|r| r.stations.iter().any(|s| !s.tickets.is_empty()));

    let route_body = html! {
        @if let Some(kind) = kind_filter {
            @let matching: Vec<_> = target
                .routes
                .iter()
                .filter(|r| r.kind.as_deref() == Some(kind))
                .collect();
            @if matching.is_empty() {
                (empty_state(
                    &format!("No active '{kind}' orders on {}", target.name),
                    "Switch to 'All kinds' or another repository to view active work.",
                ))
            } @else {
                @for route in matching {
                    h2 class="section-title" {
                        (route.name)
                        @if let Some(v) = route.version { " · v" (v) }
                    }
                    (render_station_rail(
                        route.stations.iter().map(|s| (s.id.as_str(), s.label.as_str(), s.kind.as_str(), s.tickets.as_slice()))
                    ))
                    @let populated: Vec<(usize, &_)> = route
                        .stations
                        .iter()
                        .enumerate()
                        .filter(|(_, s)| !s.tickets.is_empty())
                        .collect();
                    @if populated.is_empty() {
                        p class="quiet-empty" { "All stations clear for this route." }
                    } @else {
                        div class="flow-pipeline" {
                            @for (idx, st) in populated {
                                (render_station_col(
                                    idx + 1,
                                    StationCol {
                                        id: &st.id,
                                        label: &st.label,
                                        kind: &st.kind,
                                        checks: &st.checks,
                                        tickets: &st.tickets,
                                    },
                                    order_by_issue,
                                    now,
                                ))
                            }
                        }
                    }
                }
            }
        } @else {
            (render_station_rail(
                target.stations.iter().map(|s| (s.id.as_str(), s.label.as_str(), s.kind.as_str(), s.tickets.as_slice()))
            ))
            @let populated: Vec<(usize, &FlowStation)> = target
                .stations
                .iter()
                .enumerate()
                .filter(|(_, s)| !s.tickets.is_empty())
                .collect();
            @if populated.is_empty() {
                p class="quiet-empty" { "All stations clear for " (target.name) "." }
            } @else {
                div class="flow-pipeline" {
                    @for (idx, station) in populated {
                        (render_station_col(
                            idx + 1,
                            StationCol {
                                id: &station.id,
                                label: &station.label,
                                kind: &station.kind,
                                checks: &station.checks,
                                tickets: &station.tickets,
                            },
                            order_by_issue,
                            now,
                        ))
                    }
                }
            }
        }
    };

    html! {
        div class="panel" {
            div class="row-between" {
                div {
                    strong { (target.name) } " "
                    span class="muted mono small" { (target.repository) " · " (target.branch) }
                }
                @if let Some(read) = &target.checks_read {
                    span class="muted small" { "Stage manifest read " (relative_age(read, now)) }
                } @else {
                    span class="muted small" { "No .order-up.toml read" }
                }
            }
            @if let Some(err) = &target.checks_error {
                p class="muted small" { (err) }
            }
        }

        @if unconfigured && !any_active_tickets {
            (render_adhoc_panel(target))
            details class="adhoc-preview" {
                summary { "Preview default Refit route (inactive without .order-up.toml)" }
                (route_body)
            }
        } @else {
            @if unconfigured {
                (render_adhoc_panel(target))
            }
            (route_body)
        }

        @if !target.extended.tickets.is_empty() || !target.extended.checks.is_empty() {
            @if !target.extended.tickets.is_empty() {
                h2 class="section-title" { "Extended checks (" (target.extended.tickets.len()) ")" }
                div class="grid-cards" {
                    @for ext in &target.extended.tickets {
                        div {
                            (render_flow_ticket(&ext.ticket, order_by_issue, now))
                        }
                    }
                }
            }
        }

        @if !target.deployed.tickets.is_empty() {
            h2 class="section-title" { "Deployed (" (target.deployed.tickets.len()) ")" }
            div class="grid-cards" {
                @for ticket in &target.deployed.tickets {
                    (render_flow_ticket(ticket, order_by_issue, now))
                }
            }
        }

        @if !target.line.is_empty() {
            h2 class="section-title" { "Branch-head checks (" (target.branch) ")" }
            div class="table-wrap" {
                table class="data" {
                    thead {
                        tr {
                            th { "Check" }
                            th class="col-secondary" { "Triggers" }
                            th { "Latest state" }
                            th class="col-secondary" { "Updated" }
                        }
                    }
                    tbody {
                        @for check in &target.line {
                            tr {
                                td { strong { (check.name) } " " span class="mono muted small" { (check.id) } }
                                td class="small muted col-secondary" { (check.triggers.join(", ")) }
                                td class="nowrap" {
                                    @if let Some(last) = &check.last {
                                        a href=(format!("/runs/{}", encode_segment(&last.run_id))) {
                                            (signal_chip(Tone::from_state(&last.state), &last.stage))
                                        }
                                    } @else {
                                        span class="muted small" { "Never run" }
                                    }
                                }
                                td class="small muted nowrap col-secondary" {
                                    @if let Some(last) = &check.last {
                                        (relative_age(&last.updated, now))
                                    } @else { "—" }
                                }
                            }
                        }
                    }
                }
            }
        }
    }
}

struct StationCol<'a> {
    id: &'a str,
    label: &'a str,
    kind: &'a str,
    checks: &'a [order_up_core::flow_map::CheckDescriptor],
    tickets: &'a [FlowTicket],
}

fn render_station_col(
    step: usize,
    station: StationCol<'_>,
    order_by_issue: &HashMap<&str, &str>,
    now: OffsetDateTime,
) -> Markup {
    let empty = station.tickets.is_empty();
    let waiting = station.tickets.iter().filter(|t| t.waiting).count();
    let return_reason = rework_source_reason(station.id, station.kind);
    html! {
        div class=(if empty { "flow-col empty" } else { "flow-col" }) id=(format!("station-{}", station.id)) {
            div class="flow-col-head" {
                div class="meta-row" {
                    span class="flow-col-step" { (format!("{step:02}")) }
                    span class="flow-col-title" { (station.label) }
                }
                div class="meta-row" {
                    @if waiting > 0 {
                        span class="chip waiting" { "▽ " (waiting) " waiting" }
                    }
                    span class="muted small tabular" { (station.tickets.len()) }
                }
            }
            @if let Some(reason) = return_reason {
                p class="muted small flow-col-return" { "↩ " (reason) " → back to Coding" }
            }
            @if !empty {
                @if !station.checks.is_empty() {
                    div class="meta-row" {
                        @for chk in station.checks {
                            span class="ref-badge small" { (chk.name) }
                        }
                    }
                }
                @for ticket in station.tickets {
                    (render_flow_ticket(ticket, order_by_issue, now))
                }
            }
        }
    }
}

fn render_flow_ticket(
    ticket: &FlowTicket,
    order_by_issue: &HashMap<&str, &str>,
    now: OffsetDateTime,
) -> Markup {
    let tone = Tone::from_state(&ticket.stage);
    let order_id = ticket
        .issue_ref
        .as_deref()
        .and_then(|issue| order_by_issue.get(issue).copied());
    let needs_call = matches!(
        ticket.stage.as_str(),
        "ready" | "needs_you" | "failed" | "interrupted" | "publication_attention"
    );
    html! {
        article class=(format!("flow-ticket {}", tone.css_class())) {
            div class="row-between" {
                div class="meta-row" {
                    @if let Some(ref issue) = ticket.issue_ref {
                        @if let Some(oid) = order_id {
                            a href=(format!("/orders/{}", encode_segment(oid))) { (ref_badge(issue)) }
                        } @else {
                            a href=(format!("/workstreams/{}", encode_segment(issue))) { (ref_badge(issue)) }
                        }
                    }
                    (stage_badge(&ticket.stage))
                    @if needs_call && ticket.stage != "needs_you" {
                        (signal_chip(Tone::Decision, "your call"))
                    }
                }
                span class="muted small tabular" { (relative_age(&ticket.updated, now)) }
            }
            div {
                a href=(format!("/runs/{}", encode_segment(&ticket.run_id))) {
                    strong { (ticket.title) }
                }
            }
            div class="meta-row" {
                @if let Some(kind) = &ticket.kind {
                    span class="mono small" {
                        (kind)
                        @if let Some(v) = ticket.kind_version { " v" (v) }
                    }
                }
                @if (ticket.fix_round > 0 || ticket.attempt > 1) && !matches!(ticket.state.as_str(), "done" | "cancelled" | "closed") {
                    span class="chip decision" title="Sent back to coding on a prior attempt" {
                        "↩ refired · " @if ticket.fix_round>0 { "fix round " (ticket.fix_round) "/" (order_up_core::model::MAX_REVIEW_FIX_ROUNDS) } @else {"attempt " (ticket.attempt) "/" (ticket.attempts)}
                    }
                }
                @if ticket.amended > 0 {
                    span class="chip waiting" { (ticket.amended) " amended" }
                }
                @if !ticket.skipped.is_empty() {
                    span class="chip decision" { (ticket.skipped.len()) " skipped" }
                }
                @if ticket.offer.is_some() {
                    span class="chip decision" { "newer version offered" }
                }
                @if let Some(ref failed) = ticket.failed_check {
                    span class="chip stopped" { "failed: " (failed) }
                }
                @if let Some(ref off) = ticket.off_route {
                    span class="chip decision" { "off-route: " (off.name) }
                }
                @if let Some(ref unknown) = ticket.order_unknown {
                    span class="chip stopped" title=(unknown) { "order unknown" }
                }
            }
            @if let Some(ref follow) = ticket.follow_up {
                div class="meta-row small" {
                    a href=(format!("/runs/{}", encode_segment(&follow.run_id))) {
                        "↳ PR follow-up: " (follow.stage)
                    }
                }
            }
            @if !ticket.summary.is_empty() {
                p class="muted small wrap" { (short_id(&ticket.summary, 140)) }
            }
            div class="meta-row small" {
                a href=(format!("/runs/{}", encode_segment(&ticket.run_id))) { "Inspect run →" }
                @if let Some(oid) = order_id {
                    a href=(format!("/orders/{}", encode_segment(oid))) { "Order →" }
                }
                @if let Some(url) = &ticket.pr {
                    (pr_link(url))
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use order_up_core::flow_map::{DeployedSection, ExtendedSection, FlowStation, FlowTicket};

    #[test]
    fn usage_renders_only_configured_limits() {
        assert_eq!(format_usage(7, u64::MAX), "7");
        assert_eq!(format_usage(7, 9_007_199_254_740_991), "7");
        assert_eq!(format_usage(2, 3), "2 / 3");
    }

    fn sample_ticket(state: &str, attempt: i64) -> FlowTicket {
        FlowTicket {
            run_id: "run-1".into(),
            issue_id: 1,
            issue_ref: Some("LAB-1".into()),
            title: "Fix loop".into(),
            stage: "coding".into(),
            state: state.into(),
            waiting: false,
            attempt,
            attempts: 3,
            can_retry: attempt < 3,
            fix_round: 0,
            since: Some("2026-12-10T10:00:00Z".into()),
            started: "2026-12-10T09:00:00Z".into(),
            updated: "2026-12-10T10:00:00Z".into(),
            pr: None,
            failed_check: None,
            placed: true,
            summary: String::new(),
            follow_up: None,
            kind: Some("refit".into()),
            kind_version: Some(1),
            amended: 0,
            skipped: vec![],
            offer: None,
            off_route: None,
            order_unknown: None,
            environments: None,
        }
    }

    #[test]
    fn flow_rail_renders_refire_loop_and_ticket_badge() {
        let mut fix = sample_ticket("moving", 1);
        fix.fix_round = 3;
        let stations = [
            FlowStation {
                id: "coding".into(),
                label: "Coding".into(),
                kind: "software.build".into(),
                checks: vec![],
                tickets: vec![sample_ticket("moving", 2), fix],
            },
            FlowStation {
                id: "verification".into(),
                label: "Verification".into(),
                kind: "software.verify".into(),
                checks: vec![],
                tickets: vec![],
            },
            FlowStation {
                id: "review".into(),
                label: "Review".into(),
                kind: "software.review".into(),
                checks: vec![],
                tickets: vec![],
            },
        ];
        let rail = render_station_rail(stations.iter().map(|s| {
            (
                s.id.as_str(),
                s.label.as_str(),
                s.kind.as_str(),
                s.tickets.as_slice(),
            )
        }))
        .into_string();
        assert!(rail.contains(r#"class="flow-return-loop hot""#));
        assert!(rail.contains("2 refired"));
        assert!(rail.contains("returns to Coding"));
        assert!(rail.contains(r##"href="#station-coding""##));
        assert!(!rail.contains(r##"href="#station-verification""##));

        let ticket_html = render_flow_ticket(
            &stations[0].tickets[0],
            &HashMap::new(),
            OffsetDateTime::UNIX_EPOCH,
        )
        .into_string();
        assert!(ticket_html.contains("↩ refired · attempt 2/3"));
        let html = render_flow_ticket(
            &stations[0].tickets[1],
            &HashMap::new(),
            OffsetDateTime::UNIX_EPOCH,
        )
        .into_string();
        assert!(html.contains("↩ refired · fix round 3/3"));
    }

    #[test]
    fn unconfigured_target_shows_adhoc_panel_and_collapsed_preview() {
        let target = TargetFlowMap {
            id: "homelab".into(),
            name: "Home lab".into(),
            project: "LAB".into(),
            repository: "example/nixos-config".into(),
            branch: "master".into(),
            checks_error: Some(
                "order up has not read this repository’s stage manifest (.order-up.toml) yet."
                    .into(),
            ),
            checks_read: None,
            stations: vec![],
            routes: vec![],
            extended: ExtendedSection {
                checks: vec![],
                tickets: vec![],
            },
            deployed: DeployedSection {
                checks: vec![],
                tickets: vec![],
            },
            line: vec![],
            stopped_by_owner: 0,
        };
        assert!(is_unconfigured_target(&target));
        let rendered =
            render_target_flow(&target, &HashMap::new(), OffsetDateTime::UNIX_EPOCH, None)
                .into_string();
        assert!(rendered.contains("Ad-hoc · no .order-up.toml"));
        assert!(rendered.contains("Preview default Refit route"));
    }
}
