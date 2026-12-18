//! "Needs your call" (`/calls`) queue with structured Maud + htmx decision controls.
//!
//! Controls render cleanly in disabled read-only mode while `--read-only` is active
//! (Phase 1/2), and submit directly through `sole-writer` once `--read-write` is enabled.

use axum::extract::State;
use axum::http::{HeaderMap, StatusCode};
use axum::response::Response;
use maud::{html, Markup};
use order_up_core::model::{OrderState, RunRow};
use order_up_core::order_desk::OrderDetail;
use order_up_db::OrderLookup;
use order_up_webkit::components::{
    paseo_agent_link, ref_badge, relative_age, short_id, stage_badge, Tone,
};
use order_up_webkit::NavItem;
use time::OffsetDateTime;

use crate::actor::Actor;
use crate::pages::order::{
    render_offer_controls, render_split_abandon_control, render_station_record_form,
};
use crate::pages::{
    encode_segment, guarded_html_mode, render_error, render_fragment_with_topbar, render_view,
};
use crate::state::AppState;

/// `GET /calls` — all open orders awaiting an owner call (decisions, offers, waiting splits, stalled runs).
pub async fn page(_actor: Actor, State(state): State<AppState>, headers: HeaderMap) -> Response {
    let now = state.now();
    match build_calls_markup_with_notice(&state, now, None).await {
        Ok(markup) => {
            render_view(&state, &headers, "Calls", Some(NavItem::Calls), &[], markup).await
        }
        Err(err) => {
            state.metrics.inc_errors();
            render_error(
                &state,
                &headers,
                StatusCode::INTERNAL_SERVER_ERROR,
                "Calls queue failed",
                &err,
            )
            .await
        }
    }
}

/// `GET /fragments/calls` — htmx fragment refresh for `/calls`.
pub async fn fragment(_actor: Actor, State(state): State<AppState>) -> Response {
    let now = state.now();
    let read_only = state.is_read_only();
    match build_calls_markup_with_notice(&state, now, None).await {
        Ok(markup) => render_fragment_with_topbar(&state, NavItem::Calls, markup).await,
        Err(err) => {
            state.metrics.inc_errors();
            guarded_html_mode(
                StatusCode::INTERNAL_SERVER_ERROR,
                order_up_webkit::components::error_panel(500, "Calls queue failed", &err),
                read_only,
            )
        }
    }
}

struct ActionableCall {
    detail: OrderDetail,
    log_tail: Option<String>,
    run_row: Option<RunRow>,
}

pub(crate) async fn build_calls_markup_with_notice(
    state: &AppState,
    now: OffsetDateTime,
    notice: Option<&str>,
) -> Result<Markup, String> {
    let open = state
        .db
        .list_orders(Some(OrderState::Open))
        .await
        .map_err(|e| e.to_string())?;
    let mut actionable: Vec<ActionableCall> = Vec::new();
    for summary in open {
        let Ok(detail) = state
            .db
            .order_detail(
                OrderLookup::OrderId(summary.id.clone()),
                &state.live_environments,
            )
            .await
        else {
            continue;
        };
        let has_station_call = detail
            .stations
            .iter()
            .any(|s| s.record.as_ref().is_some_and(|r| r.allowed));
        let has_offer = detail.offer.is_some();
        let has_open_split = detail.splits.iter().any(|s| s.abandon);
        let run_needs_call = detail.run.as_ref().is_some_and(|r| {
            matches!(
                r.stage.as_str(),
                "ready" | "needs_you" | "failed" | "interrupted" | "publication_attention"
            )
        });
        if has_station_call || has_offer || has_open_split || run_needs_call {
            let (log_tail, run_row) = match &detail.run {
                Some(run) => {
                    let tail = state.read_run_log_tail(&run.id, 12);
                    let row = state
                        .db
                        .run_detail(&run.id, &state.live_environments)
                        .await
                        .ok()
                        .flatten()
                        .map(|rd| rd.run);
                    (tail, row)
                }
                None => (None, None),
            };
            actionable.push(ActionableCall {
                detail,
                log_tail,
                run_row,
            });
        }
    }

    let read_only = state.is_read_only();
    let has_inline_controls = actionable.iter().any(|call| {
        call.detail.offer.is_some()
            || call
                .detail
                .stations
                .iter()
                .any(|s| s.record.as_ref().is_some_and(|r| r.allowed))
            || call.detail.splits.iter().any(|s| s.abandon)
    });
    let git_calls = super::git_queue::calls(state).await;
    let all_land_entries: Vec<order_up_core::land_queue::LandQueueEntry> = state
        .db
        .list_land_queue(None, None, None, false, 32)
        .await
        .unwrap_or_default();
    let land_entries = select_visible_land_queue_entries(&all_land_entries, now, 12);
    let spec_lanes_by_entry: std::collections::HashMap<
        i64,
        order_up_core::land_queue::SpeculativeLaneRecord,
    > = state
        .db
        .list_speculative_lanes(None, None, true, 32)
        .await
        .unwrap_or_default()
        .into_iter()
        .fold(std::collections::HashMap::new(), |mut acc, lane| {
            acc.entry(lane.entry_id).or_insert(lane);
            acc
        });
    let server_id = state.paseo_server_id();
    let paseo_url = state.paseo_url.as_deref();
    Ok(html! {
        div id="calls-board" data-sse-url="/events/calls" {
            div class="page-head" {
                div {
                    div class="meta-row" {
                        h1 { "Needs your call" }
                        span class="pass-tag" { "At the pass" }
                        span class=(if actionable.is_empty() { "chip ok" } else { "chip stopped" }) {
                            (actionable.len()) " open"
                        }
                        span class="sse-status" { "live" }
                    }
                    p class="muted small" {
                        "At the pass — open work orders awaiting a station decision, version offer answer, split resolution, or failure review."
                    }
                }
                button class="btn small" type="button" hx-get="/fragments/calls" hx-target="#calls-board" hx-swap="outerHTML" {
                    "Refresh"
                }
            }
            div id="write-feedback" role="status" aria-live="polite" {}
            @if let Some(msg) = notice {
                div class="banner info" {
                    strong { "Recorded: " } (msg)
                }
            }

            @if read_only {
                div class="banner" {
                    strong { "Read-only mode: " }
                    @if has_inline_controls {
                        "decision controls are preview-only and disabled until order up runs with --read-write."
                    } @else {
                        "operator write actions require order up --read-write."
                    }
                }
            }

            (git_calls)
            @if actionable.is_empty() && git_calls.0.is_empty() && land_entries.is_empty() {
                div class="quiet-empty" {
                    "Pass is clear — station decisions, route version offers, and paused orders will appear here."
                }
            } @else {
                div class="station-list" {
                    @for call in &actionable {
                        (render_call_card(call, read_only, now, paseo_url, server_id.as_deref()))
                    }
                }
            }

            @if !land_entries.is_empty() {
                section class="section" {
                    div class="meta-row" {
                        h2 { "The Pass" }
                        span class="chip" { (land_entries.len()) }
                    }
                    div class="station-list" {
                        @for entry in &land_entries {
                            article class="item-card" {
                                div class="row-between" {
                                    div class="meta-row" {
                                        span class=(if entry.state.is_active() { "chip" } else { "chip stopped" }) {
                                            (entry.state.as_str())
                                        }
                                        @if let Some(lane) = spec_lanes_by_entry.get(&entry.id) {
                                            span class="chip" {
                                                "lane #" (lane.lane_index) " " (lane.state.as_str())
                                            }
                                        }
                                        @if entry.pr_url.starts_with("https://") || entry.pr_url.starts_with("http://") {
                                            a class="mono" href=(entry.pr_url) target="_blank" rel="noopener noreferrer" {
                                                (entry.repository) "#" (entry.pr_number)
                                            }
                                        } @else {
                                            span class="mono" { (entry.repository) "#" (entry.pr_number) }
                                        }
                                        span class="mono muted small" { (entry.branch) " -> " (entry.base_branch) }
                                        @if let Some(parent) = entry.depends_on_pr {
                                            span class="chip" { "after #" (parent) }
                                        }
                                    }
                                    span class="muted small tabular" { (relative_age(&entry.updated_at, now)) }
                                }
                                @if !entry.reason.is_empty() {
                                    p class="muted small" { (entry.reason) }
                                }
                                @if !entry.failing_checks.is_empty() {
                                    p class="muted small mono" {
                                        "Failing checks: " (entry.failing_checks.join(", "))
                                    }
                                }
                                @if let Some(card) = &entry.failure_card {
                                    div class="muted small mono" {
                                        @for line in card.render_lines() {
                                            div { (line) }
                                        }
                                        @if !card.tail.is_empty() {
                                            details {
                                                summary { "Log tail" }
                                                pre class="log-tail" { (card.tail) }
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
    })
}

fn render_call_card(
    call: &ActionableCall,
    read_only: bool,
    now: OffsetDateTime,
    paseo_url: Option<&str>,
    server_id: Option<&str>,
) -> Markup {
    let detail = &call.detail;
    let order = &detail.order;
    let order_href = format!("/orders/{}", encode_segment(&order.id));
    let primary_issue = order.issues.first().map(|i| i.identifier.as_str());
    let tone = detail
        .run
        .as_ref()
        .map(|r| Tone::from_state(&r.stage))
        .unwrap_or(Tone::Decision);
    let stopped_station = detail
        .stations
        .iter()
        .find(|s| s.derived.status == order_up_core::stations::StationStatus::Stopped);

    html! {
        article class=(format!("item-card {}", tone.css_class())) id=(format!("call-order-{}", order.id)) {
            div class="row-between" {
                div {
                    div class="meta-row" {
                        @if let Some(issue) = primary_issue {
                            a href=(order_href) { (ref_badge(issue)) }
                        }
                        @if let Some(run) = &detail.run {
                            (stage_badge(&run.stage))
                        }
                        span class="mono muted small" { (order.target) " · " (order.kind_name) " v" (order.kind_version) }
                        a class="mono muted small" href=(order_href) title=(order.id) { "order " (short_id(&order.id, 8)) }
                    }
                    h2 class="order-title" {
                        a href=(order_href) { (order.title) }
                    }
                }
                span class="muted small tabular" {
                    @if let Some(run_row) = &call.run_row {
                        "run " (relative_age(&run_row.updated, now))
                    } @else {
                        "order " (relative_age(&order.updated, now))
                    }
                }
            }

            @if let Some(st) = stopped_station {
                div class="banner bad" {
                    strong { "Stopped at " (st.derived.name) }
                    @if let Some(run_row) = call.run_row.as_ref().filter(|r| !r.summary.is_empty()) {
                        " — " (run_row.summary)
                    } @else if let Some(reason) = &st.derived.reason {
                        " — " (reason)
                    }
                }
            } @else if let Some(run_row) = call.run_row.as_ref().filter(|r| !r.summary.is_empty()) {
                p class="muted small wrap" { (run_row.summary) }
            }

            @if let Some(tail) = &call.log_tail {
                div class="log-panel" {
                    div class="log-panel-head" {
                        span { "Recent run log tail" }
                        @if let Some(run) = &detail.run {
                            a href=(format!("/runs/{}", encode_segment(&run.id))) { "Full run & log →" }
                        }
                    }
                    pre class="log-tail" { (tail) }
                }
            }

            @if let Some(offer) = &detail.offer {
                (render_offer_controls(&order.id, order.route_rev, offer, read_only, "#calls-board"))
            }

            @for st in &detail.stations {
                @if st.record.as_ref().is_some_and(|r| r.allowed) {
                    div class="station-row pending" {
                        div class="row-between" {
                            div class="meta-row" {
                                strong { (st.derived.name) }
                            }
                            span class="muted small" { "decider: " (st.derived.decider) }
                        }
                        (render_station_record_form(&order.id, order.route_rev, st, read_only, "#calls-board"))
                    }
                }
            }

            @for sp in &detail.splits {
                @if sp.abandon {
                    div class="banner" {
                        strong { "Pending split (" (sp.status) "): " }
                        (sp.title.as_deref().unwrap_or("split"))
                        (render_split_abandon_control(&order.id, order.route_rev, read_only, "#calls-board"))
                    }
                }
            }

            div class="meta-row small" {
                @if let Some(run) = &detail.run {
                    a href=(format!("/runs/{}", encode_segment(&run.id))) {
                        "Inspect run & log (attempt #" (run.attempt) ") →"
                    }
                }
                a href=(order_href) { "Inspect order →" }
                @if let Some(agent_id) = call.run_row.as_ref().and_then(|r| r.agent_id.as_deref()).filter(|s| !s.is_empty()) {
                    @if let Some(link) = paseo_agent_link(paseo_url, server_id, agent_id, "Open in Paseo") {
                        (link)
                    }
                }
            }
        }
    }
}

const DEQUEUED_VISIBLE_MAX_AGE_SECS: i64 = 4 * 3600;

fn select_visible_land_queue_entries(
    entries: &[order_up_core::land_queue::LandQueueEntry],
    now: OffsetDateTime,
    limit: usize,
) -> Vec<order_up_core::land_queue::LandQueueEntry> {
    use order_up_core::land_queue::LandQueueState;
    use std::collections::HashMap;
    use time::format_description::well_known::Rfc3339;

    let mut latest_id_by_pr: HashMap<(String, u64), i64> = HashMap::new();
    for e in entries {
        let key = (e.repository.to_ascii_lowercase(), e.pr_number);
        latest_id_by_pr
            .entry(key)
            .and_modify(|id| {
                if e.id > *id {
                    *id = e.id;
                }
            })
            .or_insert(e.id);
    }

    entries
        .iter()
        .filter(|e| {
            if e.state.is_active() {
                return true;
            }
            if e.state != LandQueueState::Dequeued {
                return false;
            }
            let key = (e.repository.to_ascii_lowercase(), e.pr_number);
            if latest_id_by_pr.get(&key).copied() != Some(e.id) {
                return false;
            }
            match OffsetDateTime::parse(&e.updated_at, &Rfc3339) {
                Ok(updated) => (now - updated).whole_seconds() <= DEQUEUED_VISIBLE_MAX_AGE_SECS,
                Err(_) => true,
            }
        })
        .take(limit)
        .cloned()
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use order_up_core::land_queue::{LandQueueEntry, LandQueueState};
    use time::format_description::well_known::Rfc3339;

    fn sample_entry(id: i64, pr: u64, state: LandQueueState, updated_at: &str) -> LandQueueEntry {
        LandQueueEntry {
            id,
            repository: "example/coordinator".into(),
            target_id: "coordinator".into(),
            pr_number: pr,
            pr_url: format!("https://github.com/example/coordinator/pull/{pr}"),
            branch: format!("fix/pr-{pr}"),
            base_branch: "master".into(),
            queued_head: "aaaa".into(),
            rebased_head: None,
            patch_id: None,
            run_id: None,
            state,
            reason: "reason".into(),
            failing_checks: vec![],
            failure_card: None,
            batch_id: None,
            queued_by: "operator".into(),
            queued_at: updated_at.into(),
            updated_at: updated_at.into(),
            depends_on_pr: None,
            stack_base: None,
        }
    }

    #[test]
    fn visible_land_queue_omits_stale_and_superseded_dequeued_entries() {
        let now = OffsetDateTime::parse("2026-12-12T15:00:00Z", &Rfc3339).unwrap();
        let entries = vec![
            sample_entry(1, 425, LandQueueState::Dequeued, "2026-12-12T10:16:00Z"), // >4h stale
            sample_entry(2, 426, LandQueueState::Dequeued, "2026-12-12T14:00:00Z"), // superseded by #3
            sample_entry(3, 426, LandQueueState::Merged, "2026-12-12T14:20:00Z"),
            sample_entry(4, 427, LandQueueState::Dequeued, "2026-12-12T14:30:00Z"), // recent
            sample_entry(5, 428, LandQueueState::Verifying, "2026-12-12T14:55:00Z"), // active
        ];
        let visible = select_visible_land_queue_entries(&entries, now, 12);
        let ids: Vec<i64> = visible.iter().map(|e| e.id).collect();
        assert_eq!(ids, vec![4, 5]);
    }
}
