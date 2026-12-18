//! Workstreams board (`/workstreams`) and issue workstream history (`/workstreams/{issue_ref}`).

use std::collections::{BTreeMap, HashMap};

use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::Response;
use maud::{html, Markup};
use order_up_core::delivery::OrderRunSummary;
use order_up_core::model::{OrderState, OrderSummary};
use order_up_core::workstreams::{PaseoDecisionChat, StoredBoard, WorkstreamHistory};
use order_up_webkit::components::{
    breadcrumbs, empty_state, format_observed_clock, paseo_agent_link, pr_link, ref_badge,
    relative_age, short_id, signal_chip, stage_badge, Tone,
};
use order_up_webkit::NavItem;
use serde::Deserialize;
use serde_json::Value;
use time::OffsetDateTime;

use crate::actor::Actor;
use crate::pages::{
    encode_segment, guarded_html, render_error, render_fragment_with_topbar, render_view,
};
use crate::state::AppState;

#[derive(Debug, Deserialize, Default)]
pub struct WorkstreamsQuery {
    pub view: Option<String>,
}

fn normalize_view(raw: Option<&str>) -> &'static str {
    match raw {
        Some("all") => "all",
        Some("closed") => "closed",
        _ => "active",
    }
}

/// `GET /workstreams` — renders the controller-built workstreams board (`settings['order_up_board']`).
pub async fn page(
    _actor: Actor,
    State(state): State<AppState>,
    Query(query): Query<WorkstreamsQuery>,
    headers: HeaderMap,
) -> Response {
    let view = normalize_view(query.view.as_deref());
    match build_workstreams_markup(&state, view).await {
        Ok(markup) => {
            render_view(
                &state,
                &headers,
                "Workstreams",
                Some(NavItem::Workstreams),
                &[],
                markup,
            )
            .await
        }
        Err(err) => {
            state.metrics.inc_errors();
            render_error(
                &state,
                &headers,
                StatusCode::INTERNAL_SERVER_ERROR,
                "Workstreams unavailable",
                &err,
            )
            .await
        }
    }
}

/// `GET /fragments/workstreams` — htmx polled fragment replacing `#workstreams-board`.
pub async fn fragment(
    _actor: Actor,
    State(state): State<AppState>,
    Query(query): Query<WorkstreamsQuery>,
) -> Response {
    let view = normalize_view(query.view.as_deref());
    match build_workstreams_markup(&state, view).await {
        Ok(markup) => render_fragment_with_topbar(&state, NavItem::Workstreams, markup).await,
        Err(err) => {
            state.metrics.inc_errors();
            guarded_html(
                StatusCode::INTERNAL_SERVER_ERROR,
                order_up_webkit::components::error_panel(500, "Workstreams refresh failed", &err),
            )
        }
    }
}

pub(crate) async fn build_workstreams_markup(
    state: &AppState,
    view: &str,
) -> Result<Markup, String> {
    let now = state.now();
    let now_unix = now.unix_timestamp() as f64;
    let (board_res, orders_res, overview_res, chats_res) = tokio::join!(
        state.db.stored_workstreams_board(),
        state.db.list_orders(Some(OrderState::Open)),
        state.db.runs_overview(now_unix),
        state.db.paseo_decision_chats(),
    );
    let board = board_res.map_err(|e| e.to_string())?;
    let open_orders = orders_res.unwrap_or_default();
    let runs = overview_res.map(|o| o.runs).unwrap_or_default();
    let chats = chats_res.unwrap_or_default();
    let server_id = state.paseo_server_id();
    let call_links =
        render_decision_links(&chats, state.paseo_url.as_deref(), server_id.as_deref());
    Ok(render_board(
        &board,
        &open_orders,
        &runs,
        call_links,
        view,
        now,
    ))
}

/// `GET /workstreams/{issue_ref}` — store-only attempt, transition, and deployment history for one issue.
pub async fn history_page(
    _actor: Actor,
    State(state): State<AppState>,
    Path(issue_ref): Path<String>,
    headers: HeaderMap,
) -> Response {
    let now = state.now();
    let (history_res, orders_res) = tokio::join!(
        state.db.workstream_history(&issue_ref, now),
        state.db.list_orders(Some(OrderState::Open)),
    );
    let history = match history_res {
        Ok(Some(h)) => h,
        Ok(None) => {
            return render_error(
                &state,
                &headers,
                StatusCode::NOT_FOUND,
                "Workstream not found",
                &format!("No runs recorded for issue '{issue_ref}'."),
            )
            .await;
        }
        Err(err) => {
            state.metrics.inc_errors();
            return render_error(
                &state,
                &headers,
                StatusCode::INTERNAL_SERVER_ERROR,
                "Workstream history failed",
                &err.to_string(),
            )
            .await;
        }
    };
    let open_order_id = orders_res
        .unwrap_or_default()
        .into_iter()
        .find(|o| o.issues.iter().any(|i| i.identifier == history.issue_ref))
        .map(|o| o.id);
    let title = format!("Workstream {}", history.issue_ref);
    let markup = render_history(&history, open_order_id.as_deref(), now);
    render_view(
        &state,
        &headers,
        &title,
        Some(NavItem::Workstreams),
        &[],
        markup,
    )
    .await
}

fn render_decision_links(
    chats: &[PaseoDecisionChat],
    paseo_url: Option<&str>,
    server_id: Option<&str>,
) -> Markup {
    let links = chats
        .iter()
        .filter(|chat| chat.delivered)
        .filter_map(|chat| {
            let label = format!("{} · Reply in Paseo", chat.issue_ref);
            paseo_agent_link(paseo_url, server_id, &chat.agent_id.to_string(), &label)
        })
        .collect::<Vec<_>>();
    html! {
        @if !links.is_empty() {
            div class="banner" {
                strong { "Needs your call" }
                div class="waiting-list" {
                    @for link in links {
                        (link)
                    }
                }
            }
        }
    }
}

fn render_board(
    board: &StoredBoard,
    open_orders: &[OrderSummary],
    runs: &[OrderRunSummary],
    call_links: Markup,
    view: &str,
    now: OffsetDateTime,
) -> Markup {
    let mut non_empty_projects: Vec<(String, Vec<&Value>)> = Vec::new();
    let mut empty_project_names: Vec<String> = Vec::new();
    for project in &board.projects {
        let name = project_label(project);
        let streams = matching_streams(project, view);
        if streams.is_empty() && view != "all" {
            empty_project_names.push(name);
        } else {
            non_empty_projects.push((name, streams));
        }
    }
    let unfiled: Vec<&Value> = board
        .unfiled
        .iter()
        .filter(|item| matches_view(item, view))
        .collect();

    let use_store_fallback =
        board.pending || (board.projects.is_empty() && board.unfiled.is_empty());

    let (active_count, closed_count, all_count) = if use_store_fallback {
        let active = open_orders.len();
        let closed = runs
            .iter()
            .filter(|r| matches!(r.stage.as_str(), "done" | "merged" | "closed" | "cancelled"))
            .count();
        (active, closed, active + closed)
    } else {
        let mut active = 0usize;
        let mut closed = 0usize;
        let all_items = board
            .projects
            .iter()
            .flat_map(|p| project_streams_iter(p))
            .chain(board.unfiled.iter());
        for item in all_items {
            if matches_view(item, "closed") {
                closed += 1;
            } else {
                active += 1;
            }
        }
        (active, closed, active + closed)
    };
    let poll_url = format!("/fragments/workstreams?view={view}");
    let sse_url = format!("/events/workstreams?view={view}");

    html! {
        section id="workstreams-board" hx-get=(poll_url) hx-trigger="every 10s" hx-swap="outerHTML" data-sse-url=(sse_url) {
        div class="page-head" {
            div {
                h1 { "Workstreams" }
                p class="subtitle" {
                    @if let Some(obs) = &board.observed {
                        "Observed " (relative_age(obs, now)) " · " (format_observed_clock(obs)) " · "
                        span class="sse-status" { "10s poll" }
                    } @else if use_store_fallback && (!open_orders.is_empty() || !runs.is_empty()) {
                        "Live store projection · controller roadmap snapshot pending · "
                        span class="sse-status" { "10s poll" }
                    } @else {
                        "Waiting for controller to publish workstreams snapshot · "
                        span class="sse-status" { "10s poll" }
                    }
                }
            }
        }

        nav class="tabs" aria-label="Workstream filter" {
            a class=(if view == "active" { "tab active" } else { "tab" }) aria-current=[(view == "active").then_some("page")] href="/workstreams?view=active" {
                "Active"
                span class="nav-pill" { (active_count) }
            }
            a class=(if view == "all" { "tab active" } else { "tab" }) aria-current=[(view == "all").then_some("page")] href="/workstreams?view=all" {
                "All"
                span class="nav-pill" { (all_count) }
            }
            a class=(if view == "closed" { "tab active" } else { "tab" }) aria-current=[(view == "closed").then_some("page")] href="/workstreams?view=closed" {
                "Closed"
                span class="nav-pill" { (closed_count) }
            }
        }

        (call_links)
        @if board.needs_you_count > 0 {
            div class="banner" {
                strong {
                    (board.needs_you_count)
                    @if board.needs_you_count == 1 { " item waiting on you" } @else { " items waiting on you" }
                }
                @if !board.needs_you.is_empty() {
                    div class="waiting-list" {
                        @for item in &board.needs_you {
                            @let issue = json_str(item, &["issueRef", "identifier", "id"]);
                            @let title = json_str(item, &["title", "summary"]);
                            @if let Some(ref id) = issue {
                                a class="waiting-item" href=(format!("/workstreams/{}", encode_segment(id))) title=(title.as_deref().unwrap_or(id)) {
                                    (ref_badge(id))
                                    @if let Some(t) = title.as_deref().filter(|s| !s.is_empty()) {
                                        span class="waiting-item-title" { (t) }
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }

        @if use_store_fallback {
            (render_store_fallback(open_orders, runs, view, now))
        } @else {
            @if non_empty_projects.is_empty() && unfiled.is_empty() {
                (empty_state("No streams in this view", "Switch tabs to inspect all or closed workstreams."))
            } @else {
                @for (name, streams) in &non_empty_projects {
                    h2 class="section-title" { (name) " (" (streams.len()) ")" }
                    @if streams.is_empty() {
                        p class="muted small" { "No streams recorded." }
                    } @else {
                        div class=(if streams.len() == 1 { "grid-cards single" } else { "grid-cards" }) {
                            @for item in streams {
                                (render_stream_card(item, now))
                            }
                        }
                    }
                }
                @if !unfiled.is_empty() {
                    h2 class="section-title" { "Unfiled streams (" (unfiled.len()) ")" }
                    div class=(if unfiled.len() == 1 { "grid-cards single" } else { "grid-cards" }) {
                        @for item in &unfiled {
                            (render_stream_card(item, now))
                        }
                    }
                }
            }
            @if !empty_project_names.is_empty() {
                p class="muted small" {
                    "No " (view) " streams in: " (empty_project_names.join(", ")) "."
                }
            }
        }
        }
    }
}

fn render_store_fallback(
    open_orders: &[OrderSummary],
    runs: &[OrderRunSummary],
    view: &str,
    now: OffsetDateTime,
) -> Markup {
    let run_by_issue: HashMap<&str, &OrderRunSummary> = runs
        .iter()
        .filter(|r| !r.identifier.is_empty())
        .map(|r| (r.identifier.as_str(), r))
        .collect();
    let mut by_target: BTreeMap<&str, Vec<&OrderSummary>> = BTreeMap::new();
    if view != "closed" {
        for order in open_orders {
            by_target
                .entry(order.target_id.as_str())
                .or_default()
                .push(order);
        }
    }
    let closed_runs: Vec<&OrderRunSummary> = if view != "active" {
        runs.iter()
            .filter(|r| matches!(r.stage.as_str(), "done" | "merged" | "closed" | "cancelled"))
            .collect()
    } else {
        Vec::new()
    };

    html! {
        @if by_target.is_empty() && closed_runs.is_empty() {
            (empty_state(
                "No workstreams in this view",
                "Switch tabs or inspect Flow to view enrolled repositories."
            ))
        } @else {
            @for (target, orders) in &by_target {
                h2 class="section-title" { (target) " (" (orders.len()) ")" }
                div class=(if orders.len() == 1 { "grid-cards single" } else { "grid-cards" }) {
                    @for order in orders {
                        @let issue = order.issues.first().map(|i| i.identifier.as_str());
                        @let linked = issue.and_then(|id| run_by_issue.get(id).copied());
                        @let tone = linked
                            .map(|r| Tone::from_state(&r.stage))
                            .unwrap_or(Tone::Waiting);
                        article class=(format!("item-card {}", tone.css_class())) {
                            div class="row-between" {
                                div class="meta-row" {
                                    @if let (Some(id), Some(_)) = (issue, linked) {
                                        a href=(format!("/workstreams/{}", encode_segment(id))) { (ref_badge(id)) }
                                    } @else if let Some(id) = issue {
                                        a href=(format!("/orders/{}", encode_segment(&order.id))) { (ref_badge(id)) }
                                    } @else {
                                        a href=(format!("/orders/{}", encode_segment(&order.id))) {
                                            (ref_badge(&short_id(&order.id, 8)))
                                        }
                                    }
                                    @if let Some(r) = linked {
                                        (stage_badge(&r.stage))
                                    } @else {
                                        (signal_chip(Tone::Waiting, "open order"))
                                    }
                                    span class="mono muted small" { (order.kind) " v" (order.kind_version) }
                                }
                                span class="muted small tabular" { (relative_age(&order.updated, now)) }
                            }
                            div {
                                a href=(format!("/orders/{}", encode_segment(&order.id))) {
                                    strong { (order.title) }
                                }
                            }
                            @if let Some(r) = linked {
                                @if !r.summary.is_empty() {
                                    p class="muted small wrap" { (short_id(&r.summary, 160)) }
                                }
                                div class="meta-row small" {
                                    a href=(format!("/runs/{}", encode_segment(&r.id))) { "Inspect run & log →" }
                                    a href=(format!("/orders/{}", encode_segment(&order.id))) { "Order →" }
                                }
                            }
                        }
                    }
                }
            }
            @if !closed_runs.is_empty() {
                h2 class="section-title" { "Closed & cancelled runs (" (closed_runs.len()) ")" }
                div class="grid-cards" {
                    @for r in &closed_runs {
                        @let tone = Tone::from_state(&r.stage);
                        article class=(format!("item-card {}", tone.css_class())) {
                            div class="row-between" {
                                div class="meta-row" {
                                    @if !r.identifier.is_empty() {
                                        a href=(format!("/workstreams/{}", encode_segment(&r.identifier))) {
                                            (ref_badge(&r.identifier))
                                        }
                                    }
                                    (stage_badge(&r.stage))
                                }
                                span class="muted small tabular" { (relative_age(&r.updated, now)) }
                            }
                            div {
                                a href=(format!("/runs/{}", encode_segment(&r.id))) {
                                    strong { (r.title) }
                                }
                            }
                        }
                    }
                }
            }
        }
    }
}

fn project_label(project: &Value) -> String {
    json_str(project, &["label", "title", "name", "project", "key", "id"])
        .unwrap_or_else(|| "Project".to_owned())
}

fn matching_streams<'a>(project: &'a Value, view: &str) -> Vec<&'a Value> {
    project
        .get("streams")
        .or_else(|| project.get("items"))
        .or_else(|| project.get("workstreams"))
        .and_then(Value::as_array)
        .map(|arr| arr.iter().filter(|item| matches_view(item, view)).collect())
        .unwrap_or_default()
}

fn render_stream_card(item: &Value, now: OffsetDateTime) -> Markup {
    let issue = json_str(item, &["issueRef", "identifier", "id"]);
    let title = json_str(item, &["title", "name"]).unwrap_or_else(|| "Untitled stream".to_owned());
    let needs_you = item
        .get("needsYou")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let raw_status =
        json_str(item, &["status", "state", "stage"]).unwrap_or_else(|| "shaping".to_owned());
    let status = if needs_you && raw_status.eq_ignore_ascii_case("active") {
        "needs_you".to_owned()
    } else {
        raw_status
    };
    let track_stage = json_str(item, &["stage"]).filter(|s| !s.eq_ignore_ascii_case(&status));
    let summary = json_str(item, &["summary", "note", "reason"]);
    let run_id = json_str(item, &["runId", "run_id"]);
    let updated = json_str(item, &["movedAt", "updated", "updatedAt"]);
    let tone = Tone::from_state(&status);

    html! {
        article class=(format!("item-card {}", tone.css_class())) {
            div class="row-between" {
                div class="meta-row" {
                    @if let Some(ref id) = issue {
                        a href=(format!("/workstreams/{}", encode_segment(id))) {
                            (ref_badge(id))
                        }
                    }
                    (stage_badge(&status))
                    @if let Some(ref st) = track_stage {
                        span class="muted small" { "track: " (st) }
                    }
                }
                @if let Some(ref ts) = updated {
                    span class="muted small tabular" { (relative_age(ts, now)) }
                }
            }
            div {
                @if let Some(ref id) = issue {
                    a href=(format!("/workstreams/{}", encode_segment(id))) {
                        strong { (title) }
                    }
                } @else {
                    strong { (title) }
                }
            }
            @if let Some(text) = summary {
                @if !text.is_empty() {
                    p class="muted small wrap" { (short_id(&text, 220)) }
                }
            }
            @if run_id.is_some() || issue.is_some() {
                div class="meta-row small" {
                    @if let Some(ref rid) = run_id {
                        a href=(format!("/runs/{}", encode_segment(rid))) { "Inspect run & log →" }
                    }
                    @if let Some(ref id) = issue {
                        a href=(format!("/workstreams/{}", encode_segment(id))) { "History →" }
                    }
                }
            }
        }
    }
}

fn project_streams_iter(project: &Value) -> Vec<&Value> {
    project
        .get("workstreams")
        .or_else(|| project.get("streams"))
        .or_else(|| project.get("items"))
        .and_then(Value::as_array)
        .map(|arr| arr.iter().collect())
        .unwrap_or_default()
}

fn matches_view(item: &Value, view: &str) -> bool {
    if view == "all" {
        return true;
    }
    let status = json_str(item, &["status", "state", "stage"])
        .unwrap_or_default()
        .to_ascii_lowercase();
    let is_closed = matches!(
        status.as_str(),
        "done" | "merged" | "closed" | "cancelled" | "live"
    );
    if view == "closed" {
        is_closed
    } else {
        !is_closed
    }
}

fn json_str(val: &Value, keys: &[&str]) -> Option<String> {
    for key in keys {
        if let Some(s) = val.get(*key).and_then(Value::as_str) {
            if !s.is_empty() {
                return Some(s.to_owned());
            }
        }
    }
    None
}

fn render_history(
    history: &WorkstreamHistory,
    open_order_id: Option<&str>,
    now: OffsetDateTime,
) -> Markup {
    html! {
        (breadcrumbs(&[("Workstreams", Some("/workstreams")), (&history.issue_ref, None)]))
        div class="page-head" {
            div {
                div class="meta-row" {
                    (ref_badge(&history.issue_ref))
                    @for env in &history.live {
                        (signal_chip(Tone::Done, &format!("live: {env}")))
                    }
                }
                h1 { "Workstream " (history.issue_ref) }
                p class="subtitle" {
                    (history.attempts.len())
                    @if history.attempts.len() == 1 { " recorded attempt" } @else { " recorded attempts" }
                    " · observed " (format_observed_clock(&history.observed))
                }
            }
            @if let Some(oid) = open_order_id {
                div class="meta-row" {
                    a href=(format!("/orders/{}", encode_segment(oid))) { "Inspect open order →" }
                }
            }
        }

        @if !history.prs.is_empty() {
            div class="panel" {
                strong { "Pull requests: " }
                div class="meta-row" {
                    @for url in &history.prs {
                        (pr_link(url))
                    }
                }
            }
        }

        h2 class="section-title" { "Attempts & transitions" }
        div class="station-list" {
            @for attempt in &history.attempts {
                @let tone = Tone::from_state(&attempt.outcome);
                div class=(format!("item-card {}", tone.css_class())) {
                    div class="row-between" {
                        div class="meta-row" {
                            a href=(format!("/runs/{}", encode_segment(&attempt.run_id))) {
                                (ref_badge(&format!("{} #{}", short_id(&attempt.run_id, 10), attempt.attempt)))
                            }
                            (stage_badge(&attempt.stage))
                            (signal_chip(tone, &attempt.outcome))
                            @if attempt.current {
                                span class="chip moving" { "current" }
                            }
                        }
                        span class="muted small" {
                            @if let Some(u) = &attempt.updated {
                                (relative_age(u, now))
                            } @else { "—" }
                        }
                    }
                    @if !attempt.summary.is_empty() {
                        p class="small muted wrap" { (attempt.summary) }
                    }
                    @if !attempt.steps.is_empty() {
                        div class="meta-row small" {
                            @for step in &attempt.steps {
                                span class="ref-badge" {
                                    (step.stage)
                                    @if let Some(at) = &step.at {
                                        " · " (relative_age(at, now))
                                    }
                                }
                            }
                        }
                    }
                    div class="meta-row small" {
                        @if let Some(pr) = &attempt.pr { (pr_link(pr)) }
                        @if let Some(head) = &attempt.head {
                            span class="mono muted" { "head " (short_id(head, 10)) }
                        }
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn stream_card_promotes_needs_you_active_status_and_reads_moved_at() {
        let now = OffsetDateTime::from_unix_timestamp(1_776_000_000).unwrap();
        let waiting = json!({
            "issueRef": "DEMO-1",
            "title": "Blocked verification",
            "status": "active",
            "stage": "shaping",
            "needsYou": true,
            "runId": "run-123",
            "movedAt": "2026-04-12T10:00:00Z",
        });
        let html = render_stream_card(&waiting, now).into_string();
        assert!(html.contains("needs your call"), "{html}");
        assert!(html.contains("track: shaping"), "{html}");
        assert!(html.contains("item-card stopped"), "{html}");
        assert!(html.contains("/runs/run%2D123"), "{html}");
        assert!(html.contains("3h ago"), "{html}");
        assert!(html.contains("History →"), "{html}");

        let moving = json!({
            "issueRef": "DEMO-2",
            "title": "Steady progress",
            "status": "active",
            "stage": "building",
            "needsYou": false,
        });
        let html_moving = render_stream_card(&moving, now).into_string();
        assert!(html_moving.contains("active"), "{html_moving}");
        assert!(!html_moving.contains("needs your call"), "{html_moving}");
    }
}
