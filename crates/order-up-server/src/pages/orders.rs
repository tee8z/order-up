//! Orders home board (`/` and polled `/fragments/orders`).

use std::borrow::Cow;
use std::collections::HashMap;

use axum::extract::State;
use axum::http::{HeaderMap, StatusCode};
use axum::response::Response;
use maud::{html, Markup};
use order_up_board::board::Board;
use order_up_core::delivery::{OrderRunSummary, OrderRunsOverview};
use order_up_core::model::{OrderState, OrderSummary};
use order_up_webkit::components::{
    format_utc_clock, paseo_agent_link, pr_link, ref_badge, relative_age, short_id, signal_chip,
    stage_badge, stat_strip, StatItem, Tone,
};
use order_up_webkit::NavItem;
use time::OffsetDateTime;

use crate::actor::Actor;
use crate::pages::{
    encode_segment, guarded_html, render_error, render_fragment_with_topbar, render_view,
};
use crate::state::AppState;

pub(crate) fn autonomy_stat_item(
    autonomy: Option<&order_up_core::autonomy::VerifiedAutonomyReport>,
) -> StatItem<'static> {
    let Some(report) = autonomy else {
        return StatItem {
            label: "Verified autonomy (30d)",
            value: Cow::Borrowed("—"),
            sub: Some(Cow::Borrowed("no terminal runs yet")),
            class: "",
        };
    };
    let m = &report.overall;
    let value = m
        .verified_autonomy_score
        .map(|s| Cow::Owned(format!("{:.0}%", s * 100.0)))
        .unwrap_or(Cow::Borrowed("—"));
    let mut sub = if m.verified_merged_runs > 0 {
        let fpy = m
            .first_pass_yield
            .map(|v| format!("{:.0}%", v * 100.0))
            .unwrap_or_else(|| "—".to_owned());
        let unassisted = m
            .unassisted_rate
            .map(|v| format!("{:.0}%", v * 100.0))
            .unwrap_or_else(|| "—".to_owned());
        let loc_eff = m
            .verified_loc_per_sandbox_minute
            .map(|v| format!(" · {v:.1} LOC/sb-min"))
            .unwrap_or_default();
        format!(
            "{}/{} verified · yield {fpy} · unassisted {unassisted}{loc_eff}",
            m.verified_merged_runs, m.terminal_runs
        )
    } else if m.terminal_runs > 0 {
        format!("0/{} verified merged", m.terminal_runs)
    } else {
        "no terminal runs in 30d".to_owned()
    };
    if let Some(cost) = m.reported_cost_per_merged_pr_usd {
        sub.push_str(&format!(
            " · ${cost:.4} per merged PR ({} PRs, {}/{} runs reported spend)",
            m.merged_prs, m.runs_with_reported_cost, m.terminal_runs
        ));
    }
    let class = match m.verified_autonomy_score {
        Some(s) if s >= 0.70 => "ok",
        Some(s) if s >= 0.40 => "warn",
        Some(_) => "bad",
        None => "",
    };
    StatItem {
        label: "Verified autonomy (30d)",
        value,
        sub: Some(Cow::Owned(sub)),
        class,
    }
}

/// `GET /` — orders overview page (or partial fragment if `HX-Request: true`).
pub async fn page(_actor: Actor, State(state): State<AppState>, headers: HeaderMap) -> Response {
    match build_fragment(&state).await {
        Ok(fragment) => {
            render_view(
                &state,
                &headers,
                "Orders",
                Some(NavItem::Orders),
                &[],
                fragment,
            )
            .await
        }
        Err(err) => {
            state.metrics.inc_errors();
            render_error(
                &state,
                &headers,
                StatusCode::INTERNAL_SERVER_ERROR,
                "order up unavailable",
                &err.to_string(),
            )
            .await
        }
    }
}

/// `GET /fragments/orders` — htmx polled fragment replacing `#orders-board`.
pub async fn fragment(_actor: Actor, State(state): State<AppState>) -> Response {
    match build_fragment(&state).await {
        Ok(markup) => render_fragment_with_topbar(&state, NavItem::Orders, markup).await,
        Err(err) => {
            state.metrics.inc_errors();
            guarded_html(
                StatusCode::INTERNAL_SERVER_ERROR,
                order_up_webkit::components::error_panel(
                    500,
                    "order up refresh failed",
                    &err.to_string(),
                ),
            )
        }
    }
}

pub(crate) async fn build_fragment(state: &AppState) -> order_up_core::Result<Markup> {
    let now = state.now();
    let now_unix = now.unix_timestamp() as f64;
    let (overview_res, orders_res, board, autonomy_res) = tokio::join!(
        state.db.runs_overview(now_unix),
        state.db.list_orders(Some(OrderState::Open)),
        state.order_up_board(),
        crate::api::compute_verified_autonomy_report(state, 30, None),
    );
    let overview = overview_res?;
    let open_orders = orders_res?;
    let autonomy = autonomy_res.ok();
    let server_id = state.paseo_server_id();
    Ok(render_orders_board(
        super::git_queue::panel(state, None).await,
        &overview,
        &open_orders,
        &board,
        autonomy.as_ref(),
        now,
        state.paseo_url.as_deref(),
        server_id.as_deref(),
    ))
}

#[allow(clippy::too_many_arguments)]
fn render_orders_board(
    git_queue: Markup,
    overview: &OrderRunsOverview,
    open_orders: &[OrderSummary],
    board: &Board,
    autonomy: Option<&order_up_core::autonomy::VerifiedAutonomyReport>,
    now: OffsetDateTime,
    paseo_url: Option<&str>,
    server_id: Option<&str>,
) -> Markup {
    let needs_call: Vec<&OrderRunSummary> = overview
        .runs
        .iter()
        .filter(|r| r.status == "needs_call")
        .collect();
    let active: Vec<&OrderRunSummary> = overview
        .runs
        .iter()
        .filter(|r| r.status == "active")
        .collect();
    let awaiting: Vec<_> = overview
        .runs
        .iter()
        .filter(|r| r.status == "pr_open")
        .collect();
    let mut recent: Vec<&OrderRunSummary> = overview
        .runs
        .iter()
        .filter(|r| !matches!(r.status.as_str(), "needs_call" | "active" | "pr_open"))
        .collect();
    recent.sort_by(|a, b| b.updated.cmp(&a.updated));
    recent.truncate(12);

    let run_by_issue: HashMap<&str, &OrderRunSummary> = overview
        .runs
        .iter()
        .filter(|r| !r.identifier.is_empty())
        .map(|r| (r.identifier.as_str(), r))
        .collect();

    let order_by_issue: HashMap<&str, &OrderSummary> = open_orders
        .iter()
        .flat_map(|o| o.issues.iter().map(move |i| (i.identifier.as_str(), o)))
        .collect();

    let active_open_orders: Vec<&OrderSummary> = open_orders
        .iter()
        .filter(|order| {
            if order.issues.is_empty() {
                return true;
            }
            order.issues.iter().any(|issue| {
                run_by_issue
                    .get(issue.identifier.as_str())
                    .is_none_or(|r| r.stage != "cancelled")
            })
        })
        .collect();

    let any_stopped_call = needs_call
        .iter()
        .any(|r| Tone::from_state(&r.stage) == Tone::Stopped);
    let recent_all_cancelled = !recent.is_empty() && recent.iter().all(|r| r.stage == "cancelled");

    let unknown = board
        .remote
        .as_ref()
        .is_some_and(|remote| remote.coverage != order_up_core::builder::Coverage::Fresh);
    let builder_value = if unknown {
        Cow::Borrowed("Unknown")
    } else if board.waiting_count > 0 {
        Cow::Owned(format!("{}+{}", board.running_count, board.waiting_count))
    } else if board.running_count > 0 {
        Cow::Owned(format!("{} running", board.running_count))
    } else if board.coding_count > 0 {
        Cow::Owned(format!("{} coding", board.coding_count))
    } else {
        Cow::Borrowed("Open")
    };

    let stats = [
        StatItem {
            label: "Needs your call",
            value: needs_call.len().to_string().into(),
            sub: Some(if any_stopped_call {
                Cow::Borrowed("stopped or failed run")
            } else {
                Cow::Borrowed("ready or paused runs")
            }),
            class: if any_stopped_call {
                "bad"
            } else if !needs_call.is_empty() {
                "warn"
            } else {
                "ok"
            },
        },
        StatItem {
            label: "Active order runs",
            value: active.len().to_string().into(),
            sub: Some(Cow::Borrowed("controller-managed runs")),
            class: "",
        },
        StatItem {
            label: "Open work orders",
            value: active_open_orders.len().to_string().into(),
            sub: Some(Cow::Borrowed("non-cancelled orders")),
            class: "",
        },
        StatItem {
            label: "Builder floor",
            value: builder_value,
            sub: Some(
                if unknown {
                    "Waiting for a fresh worker observation".to_owned()
                } else if !board.stale.is_empty() {
                    format!(
                        "{} verifying · {} queued · {} stale",
                        board.running_count,
                        board.waiting_count,
                        board.stale.len()
                    )
                } else {
                    format!(
                        "{} verifying · {} queued · {} coding",
                        board.running_count, board.waiting_count, board.coding_count
                    )
                }
                .into(),
            ),
            class: if board.error_count > 0 || !board.stale.is_empty() {
                "bad"
            } else if board.gate_blocked || board.gate_full {
                "warn"
            } else if board.running_count > 0 {
                "ok"
            } else {
                ""
            },
        },
        autonomy_stat_item(autonomy),
    ];

    html! {
        section id="orders-board" hx-get="/fragments/orders" hx-trigger="every 10s" hx-swap="outerHTML" data-sse-url="/events/orders" {
            div class="page-head" {
                div {
                    div class="meta-row" {
                        h1 { "order up" }
                        span class="pass-tag" { "Expedite board" }
                    }
                    p class="subtitle" {
                        "Updated " (format_utc_clock(now)) " · "
                        span class="sse-status" { "10s poll" }
                    }
                }
                div class="meta-row" {
                    a href="/flow" { "Flow map →" }
                    a href="/builder/" { "Builder floor →" }
                }
            }

            (stat_strip(&stats))
            (git_queue)

            h2 class="section-title" { "At the pass · Needs your call (" (needs_call.len()) ")" }
            @if needs_call.is_empty() {
                div class="quiet-empty" { "Pass is clear — no runs are stopped, failed, or paused for decision." }
            } @else {
                div class=(if needs_call.len() == 1 { "grid-cards single" } else { "grid-cards" }) {
                    @for run in &needs_call {
                        @let order_id = order_by_issue.get(run.identifier.as_str()).map(|o| o.id.as_str());
                        (run_card(run, order_id, true, now, paseo_url, server_id))
                    }
                }
            }

            h2 class="section-title" { "Firing · Active order runs (" (active.len()) ")" }
            @if active.is_empty() {
                div class="quiet-empty" {
                    "No controller-managed runs active. "
                    @if board.coding_count > 0 || board.running_count > 0 || board.waiting_count > 0 {
                        a href="/builder/" {
                            "See " (board.coding_count) " coding & " (board.running_count) " verifying on Builder floor →"
                        }
                    }
                }
            } @else {
                div class=(if active.len() == 1 { "grid-cards single" } else { "grid-cards" }) {
                    @for run in &active {
                        @let order_id = order_by_issue.get(run.identifier.as_str()).map(|o| o.id.as_str());
                        (run_card(run, order_id, false, now, paseo_url, server_id))
                    }
                }
            }

            @if !awaiting.is_empty() {
                details {
                    summary { "Runs awaiting PR review (" (awaiting.len()) ")" }
                    @for run in &awaiting {
                        @let order_id = order_by_issue.get(run.identifier.as_str()).map(|o| o.id.as_str());
                        (run_card(run, order_id, false, now, paseo_url, server_id))
                    }
                }
            }
            div class="section-bar" {
                h2 class="section-title" { "Open work orders (" (active_open_orders.len()) ")" }
                a class="small" href="/flow" { "Inspect routes in Flow →" }
            }
            @if active_open_orders.is_empty() {
                div class="quiet-empty" { "No open work orders recorded." }
            } @else {
                div class="table-wrap" {
                    table class="data" {
                        thead {
                            tr {
                                th { "Order / Ticket" }
                                th { "Title" }
                                th class="col-status-desktop" { "Status" }
                                th class="col-secondary" { "Kind" }
                                th class="col-secondary" { "Target" }
                                th class="col-secondary" { "Updated" }
                            }
                        }
                        tbody {
                            @for order in &active_open_orders {
                                @let primary_issue = order.issues.first().map(|i| i.identifier.as_str());
                                @let linked_run = primary_issue.and_then(|id| run_by_issue.get(id).copied());
                                tr {
                                    td class="nowrap" {
                                        a href=(format!("/orders/{}", encode_segment(&order.id))) {
                                            @if let Some(issue) = primary_issue {
                                                (ref_badge(issue))
                                            } @else {
                                                span class="mono" { (short_id(&order.id, 8)) }
                                            }
                                        }
                                    }
                                    td {
                                        a href=(format!("/orders/{}", encode_segment(&order.id))) {
                                            strong { (order.title) }
                                        }
                                        div class="mobile-meta" {
                                            @if let Some(run) = linked_run {
                                                (stage_badge(&run.stage))
                                            } @else {
                                                (signal_chip(Tone::Waiting, "no run"))
                                            }
                                            span class="mono" { (order.target_id) }
                                            span { (relative_age(&order.updated, now)) }
                                        }
                                    }
                                    td class="nowrap col-status-desktop" {
                                        @if let Some(run) = linked_run {
                                            a href=(format!("/runs/{}", encode_segment(&run.id))) {
                                                (stage_badge(&run.stage))
                                            }
                                        } @else {
                                            (signal_chip(Tone::Waiting, "no run"))
                                        }
                                    }
                                    td class="nowrap col-secondary" {
                                        span class="mono small muted" { (order.kind) " v" (order.kind_version) " · r" (order.route_rev) }
                                    }
                                    td class="mono small nowrap col-secondary" { (order.target_id) }
                                    td class="muted small nowrap col-secondary tabular" { (relative_age(&order.updated, now)) }
                                }
                            }
                        }
                    }
                }
            }

            @if !recent.is_empty() {
                h2 class="section-title" {
                    @if recent_all_cancelled { "Recently cancelled" } @else { "Recently closed" }
                }
                div class="table-wrap" {
                    table class="data" {
                        thead {
                            tr {
                                th { "Order / Ticket" }
                                th { "Title" }
                                th class="col-status-desktop" { "Outcome" }
                                th class="col-secondary" { "PR" }
                                th class="col-secondary" { "Updated" }
                            }
                        }
                        tbody {
                            @for run in &recent {
                                tr {
                                    td class="nowrap" {
                                        a href=(format!("/runs/{}", encode_segment(&run.id))) {
                                            @if run.identifier.is_empty() {
                                                (ref_badge(&short_id(&run.id, 8)))
                                            } @else {
                                                (ref_badge(&run.identifier))
                                            }
                                        }
                                    }
                                    td {
                                        a href=(format!("/runs/{}", encode_segment(&run.id))) {
                                            (run.title)
                                        }
                                        div class="mobile-meta" {
                                            (stage_badge(&run.stage))
                                            span { (relative_age(&run.updated, now)) }
                                        }
                                    }
                                    td class="nowrap col-status-desktop" { (stage_badge(&run.stage)) }
                                    td class="small nowrap col-secondary" {
                                        @if let Some(url) = &run.pr_url {
                                            (pr_link(url))
                                        } @else {
                                            span class="muted" { "—" }
                                        }
                                    }
                                    td class="muted small nowrap col-secondary tabular" { (relative_age(&run.updated, now)) }
                                }
                            }
                        }
                    }
                }
            }
        }
    }
}

fn run_card(
    run: &OrderRunSummary,
    order_id: Option<&str>,
    is_call: bool,
    now: OffsetDateTime,
    paseo_url: Option<&str>,
    server_id: Option<&str>,
) -> Markup {
    let tone = Tone::from_state(&run.stage);
    html! {
        article class=(format!("item-card {}", tone.css_class())) {
            div class="row-between" {
                div class="meta-row" {
                    @if !run.identifier.is_empty() {
                        a href=(format!("/workstreams/{}", encode_segment(&run.identifier))) {
                            (ref_badge(&run.identifier))
                        }
                    }
                    (stage_badge(&run.stage))
                }
                span class="muted small tabular" { "run " (relative_age(&run.updated, now)) }
            }
            div {
                a href=(format!("/runs/{}", encode_segment(&run.id))) {
                    strong { (run.title) }
                }
            }
            @if !run.summary.is_empty() {
                p class="muted small wrap" { (run.summary) }
            }
            div class="meta-row small" {
                a href=(format!("/runs/{}", encode_segment(&run.id))) { "Inspect run & log →" }
                @if let Some(oid) = order_id {
                    a href=(format!("/orders/{}", encode_segment(oid))) { "Inspect order →" }
                }
                @if is_call {
                    a href="/calls" { "Answer in Calls →" }
                }
                @if let Some(url) = &run.pr_url {
                    (pr_link(url))
                }
                @if let Some(worker) = &run.worker {
                    span class="chip moving" {
                        (worker.role) " · " (short_id(&worker.agent_id, 8))
                    }
                    @if let Some(link) = paseo_agent_link(paseo_url, server_id, &worker.agent_id, "Open in Paseo") {
                        (link)
                    }
                }
            }
        }
    }
}
