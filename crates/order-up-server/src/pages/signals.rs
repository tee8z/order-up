//! Operational signals view (`/signals` and polled `/fragments/signals`).

use std::borrow::Cow;

use axum::extract::State;
use axum::http::{HeaderMap, StatusCode};
use axum::response::Response;
use maud::{html, Markup};
use order_up_board::render::coarse_age;
use order_up_webkit::components::{
    format_observed_clock, pr_link, ref_badge, relative_age, short_id, signal_chip, stage_badge,
    stat_strip, StatItem, Tone,
};
use order_up_webkit::NavItem;
use time::OffsetDateTime;

use crate::actor::Actor;
use crate::pages::{
    encode_segment, guarded_html, render_error, render_forecast_scores,
    render_fragment_with_topbar, render_view,
};
use crate::signals::{collect_signals, SignalsSnapshot};
use crate::state::AppState;

/// `GET /signals` — unified Andon & operational health board.
pub async fn page(_actor: Actor, State(state): State<AppState>, headers: HeaderMap) -> Response {
    match collect_signals(&state).await {
        Ok(snap) => {
            let markup = render_signals_fragment(&snap, state.now());
            render_view(
                &state,
                &headers,
                "Signals",
                Some(NavItem::Signals),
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
                "Signals unavailable",
                &err.to_string(),
            )
            .await
        }
    }
}

pub(crate) async fn build_signals_markup(state: &AppState) -> order_up_core::Result<Markup> {
    let snap = collect_signals(state).await?;
    Ok(render_signals_fragment(&snap, state.now()))
}

/// `GET /fragments/signals` — htmx polled fragment replacing `#signals-view`.
pub async fn fragment(_actor: Actor, State(state): State<AppState>) -> Response {
    match build_signals_markup(&state).await {
        Ok(markup) => render_fragment_with_topbar(&state, NavItem::Signals, markup).await,
        Err(err) => {
            state.metrics.inc_errors();
            guarded_html(
                StatusCode::INTERNAL_SERVER_ERROR,
                order_up_webkit::components::error_panel(
                    500,
                    "Signals refresh failed",
                    &err.to_string(),
                ),
            )
        }
    }
}

fn render_signals_fragment(snap: &SignalsSnapshot, now: OffsetDateTime) -> Markup {
    let has_stopped_runs = snap
        .needs_call_runs
        .iter()
        .any(|r| Tone::from_state(&r.stage) == Tone::Stopped);
    let mut stats = vec![
        StatItem {
            label: "Active signals",
            value: snap.total_signals.to_string().into(),
            sub: Some(Cow::Borrowed("items listed below")),
            class: if has_stopped_runs
                || snap.builder_errors > 0
                || !snap.nightly_signals.is_empty()
            {
                "bad"
            } else if snap.total_signals > 0 {
                "warn"
            } else {
                "ok"
            },
        },
        StatItem {
            label: "Order runs needing call",
            value: snap.needs_call_runs.len().to_string().into(),
            sub: Some(Cow::Borrowed("stopped, failed, or ready")),
            class: if has_stopped_runs {
                "bad"
            } else if !snap.needs_call_runs.is_empty() {
                "warn"
            } else {
                ""
            },
        },
        StatItem {
            label: "Builder & agent alerts",
            value: snap.builder_signals.len().to_string().into(),
            sub: Some(
                format!(
                    "{} errors · {} · {} stale",
                    snap.builder_errors,
                    if snap.builder_attention == 1 {
                        "1 needs attention".to_owned()
                    } else {
                        format!("{} need attention", snap.builder_attention)
                    },
                    snap.builder_stale_count
                )
                .into(),
            ),
            class: if snap.builder_errors > 0 || snap.builder_stale_count > 0 {
                "bad"
            } else if snap.builder_attention > 0 {
                "warn"
            } else {
                "ok"
            },
        },
        StatItem {
            label: "Builder gate pool",
            value: if snap.builder_gate_blocked {
                Cow::Owned(format!(
                    "Blocked ({}+{})",
                    snap.builder_running, snap.builder_waiting
                ))
            } else if snap.builder_running > 0 {
                Cow::Owned(format!(
                    "{} running · {} queued",
                    snap.builder_running, snap.builder_waiting
                ))
            } else {
                Cow::Borrowed("Open")
            },
            sub: Some(
                format!(
                    "gate: {}",
                    crate::signals::signal_state_label(snap.builder_gate_signal)
                )
                .into(),
            ),
            class: if snap.builder_gate_blocked || snap.builder_gate_full {
                "warn"
            } else if snap.builder_running > 0 {
                ""
            } else {
                "ok"
            },
        },
    ];
    if !snap.open_offers.is_empty() {
        stats.push(StatItem {
            label: "Route upgrades",
            value: snap.open_offers.len().to_string().into(),
            sub: Some(Cow::Borrowed("pending version offers")),
            class: "warn",
        });
    }

    html! {
        section id="signals-view" hx-get="/fragments/signals" hx-trigger="every 10s" hx-swap="outerHTML" data-sse-url="/events/signals" {
            div class="page-head" {
                div {
                    h1 { "Signals & health" }
                    p class="subtitle" {
                        "Observed " (format_observed_clock(&snap.observed)) " · "
                        span class="sse-status" { "10s poll" }
                    }
                }
                div class="meta-row" {
                    a href="/builder/" { "Builder board →" }
                    a href="/calls" { "Needs your call →" }
                }
            }

            (stat_strip(&stats))

            @if let Some(hold) = &snap.hold {
                div class="banner bad" {
                    strong { "Head Chef paused the queue: " }
                    span { (hold) }
                }
            }

            @if !snap.nightly_signals.is_empty() {
                h2 class="section-title" { "Nightly scheduled checks failing (" (snap.nightly_signals.len()) ")" }
                div class=(if snap.nightly_signals.len() == 1 { "grid-cards single" } else { "grid-cards" }) {
                    @for sig in &snap.nightly_signals {
                        article class="item-card bad" {
                            div class="row-between" {
                                div class="meta-row" {
                                    (signal_chip(Tone::Stopped, &sig.status))
                                    strong class="small" { (sig.target) }
                                    span class="chip waiting" { (sig.repository) "@" (sig.branch) }
                                    @if let Some(ref stage) = sig.failed_stage {
                                        span class="chip bad" { (stage) }
                                    }
                                }
                                span class="muted small tabular" {
                                    (sig.consecutive_failures) " consecutive · " (relative_age(&sig.last_run_at, now))
                                }
                            }
                            @if let Some(ref summary) = sig.summary {
                                p class="muted small wrap" { (short_id(summary, 220)) }
                            }
                            @if let Some(ref head) = sig.head {
                                div class="meta-row small" {
                                    span class="muted tabular" { "commit " (short_id(head, 12)) }
                                }
                            }
                        }
                    }
                }
            }

            h2 class="section-title" { "Order runs waiting on your call (" (snap.needs_call_runs.len()) ")" }
            @if snap.needs_call_runs.is_empty() {
                div class="quiet-empty" { "All clear — no order runs are stopped, failed, or waiting for review." }
            } @else {
                div class=(if snap.needs_call_runs.len() == 1 { "grid-cards single" } else { "grid-cards" }) {
                    @for run in &snap.needs_call_runs {
                        @let tone = Tone::from_state(&run.stage);
                        article class=(format!("item-card {}", tone.css_class())) {
                            div class="row-between" {
                                div class="meta-row" {
                                    @if !run.identifier.is_empty() {
                                        (ref_badge(&run.identifier))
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
                                p class="muted small wrap" { (short_id(&run.summary, 220)) }
                            }
                            div class="meta-row small" {
                                a href=(format!("/runs/{}", encode_segment(&run.id))) { "Inspect run & log →" }
                                a href="/calls" { "Answer in Calls →" }
                                @if let Some(url) = &run.pr_url {
                                    (pr_link(url))
                                }
                            }
                        }
                    }
                }
            }

            h2 class="section-title" { "Builder & coding-agent signals (" (snap.builder_signals.len()) ")" }
            @if snap.builder_signals.is_empty() {
                div class="quiet-empty" { "All clear — no stopped agents, human calls, or stale builder gates." }
            } @else {
                div class=(if snap.builder_signals.len() == 1 { "grid-cards single" } else { "grid-cards" }) {
                    @for sig in &snap.builder_signals {
                        @let severity_label = crate::signals::signal_state_label(sig.severity);
                        @let tone = Tone::from_state(severity_label);
                        article class=(format!("item-card {}", tone.css_class())) {
                            div class="row-between" {
                                div class="meta-row" {
                                    (signal_chip(tone, if sig.severity == order_up_board::board::SignalState::Decision { "your call" } else { severity_label }))
                                    span class="chip waiting" { (sig.station) }
                                    @if let Some(ref issue) = sig.issue_ref {
                                        (ref_badge(issue))
                                    }
                                    @if let Some(ref proj) = sig.project {
                                        strong class="small" { (proj) }
                                    }
                                }
                                @if let Some(mins) = sig.age_minutes {
                                    span class="muted small tabular" { (coarse_age(mins)) " ago" }
                                }
                            }
                            div { strong { (sig.title) } }
                            @if let Some(ref reason) = sig.reason {
                                p class="muted small wrap" {
                                    "! "
                                    @if reason.trim().eq_ignore_ascii_case("finished") {
                                        "Ready for your review"
                                    } @else {
                                        (reason)
                                    }
                                }
                            }
                            div class="meta-row small" {
                                @match (&sig.paseo_app_url, &sig.paseo_url) {
                                    (Some(app), Some(web)) => {
                                        span class="paseo-links" {
                                            a class="paseo-app-link" href=(app) title="Open directly in Paseo app" { "Open in Paseo ↗" }
                                            a class="paseo-web-link" href=(web) target="_blank" rel="noopener noreferrer" title="Open in Paseo web" { "web" }
                                        }
                                    }
                                    (Some(app), None) => {
                                        a class="paseo-app-link" href=(app) { "Open in Paseo ↗" }
                                    }
                                    (None, Some(web)) => {
                                        a href=(web) target="_blank" rel="noopener noreferrer" { "Open in Paseo ↗" }
                                    }
                                    (None, None) => {}
                                }
                                a href="/builder/" { "Inspect on builder →" }
                            }
                        }
                    }
                }
            }

            @if !snap.open_offers.is_empty() {
                h2 class="section-title" { "Open route version offers (" (snap.open_offers.len()) ")" }
                div class="table-wrap" {
                    table class="data" {
                        thead {
                            tr {
                                th { "Repository" }
                                th { "Ticket" }
                                th { "Upgrade" }
                                th { "Summary" }
                            }
                        }
                        tbody {
                            @for item in &snap.open_offers {
                                tr {
                                    td class="small" { (item.target) }
                                    td {
                                        a href=(format!("/runs/{}", encode_segment(&item.run_id))) {
                                            @if let Some(ref issue) = item.issue_ref {
                                                (ref_badge(issue)) " "
                                            }
                                            (item.title)
                                        }
                                    }
                                    td {
                                        (signal_chip(
                                            Tone::Decision,
                                            &format!("{} v{}→v{}", item.offer.kind, item.offer.from_version, item.offer.to_version),
                                        ))
                                    }
                                    td class="small muted wrap" {
                                        @if let Some(summary) = &item.offer.summary {
                                            (summary)
                                        }
                                        @if let Some(blocked) = &item.offer.blocked {
                                            " · blocked: " (blocked)
                                        }
                                        " · "
                                        a href="/calls" { "Answer in Calls →" }
                                    }
                                }
                            }
                        }
                    }
                }
            }

            h2 class="section-title" { "Builder & Paseo runtime" }
            div class="panel" {
                div class="meta-row" {
                    @let gate_label = crate::signals::signal_state_label(snap.builder_gate_signal);
                    (signal_chip(Tone::from_state(gate_label), &format!("gate: {gate_label}")))
                    @if snap.builder_gate_blocked {
                        (signal_chip(Tone::Decision, "queue blocked"))
                    } @else if snap.builder_gate_full {
                        (signal_chip(Tone::Decision, "gate full"))
                    }
                    @if snap.builder_stale_count > 0 {
                        (signal_chip(
                            Tone::Stopped,
                            &if snap.builder_stale_count == 1 {
                                "1 stale ticket".to_owned()
                            } else {
                                format!("{} stale tickets", snap.builder_stale_count)
                            },
                        ))
                    }
                    @if let Some(used) = snap.agents_memory_gb {
                        span class="small muted tabular" {
                            "agents slice: " (format!("{used:.1}"))
                            @if let Some(max) = snap.agents_memory_max_gb {
                                " / " (format!("{max:.0}"))
                            }
                            " GiB"
                        }
                    }
                    @if let Some(used) = snap.paseo_memory_gb {
                        span class="small muted tabular" {
                            "paseo.service: "
                            (format!("{used:.2}")) " GiB"
                            @if let Some(max) = snap.paseo_memory_max_gb {
                                " / " (format!("{max:.2}")) " GiB"
                            }
                        }
                    }
                    a class="small" href="/builder/" { "Inspect full builder board →" }
                }
            }

            @if !snap.forecast_assessments.is_empty() {
                h2 class="section-title" { "Delivery forecast assessments (" (snap.forecast_assessments.len()) ")" }
                div class="table-wrap" {
                    table class="data" {
                        thead {
                            tr {
                                th { "Endpoint" }
                                th { "Cohort" }
                                th { "Scores" }
                            }
                        }
                        tbody {
                            @for row in &snap.forecast_assessments {
                                tr {
                                    td class="mono small" { (row.endpoint) }
                                    td class="mono small" { (row.cohort) }
                                    td { (render_forecast_scores(&row.scores)) }
                                }
                            }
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
    use crate::signals::NightlySignalItem;

    #[test]
    fn render_signals_fragment_renders_nightly_card_and_escapes_xss_payloads() {
        let snap = SignalsSnapshot {
            observed: "2026-12-14T12:00:00+00:00".to_owned(),
            hold: None,
            needs_call_runs: Vec::new(),
            open_offers: Vec::new(),
            builder_signals: Vec::new(),
            nightly_signals: vec![NightlySignalItem {
                target: "demo<script>alert(1)</script>".to_owned(),
                repository: "org/repo\"onmouseover=\"x".to_owned(),
                branch: "main<img src=x onerror=alert(2)>".to_owned(),
                status: "failed".to_owned(),
                failed_stage: Some("flake<script>evil()</script>".to_owned()),
                head: Some("abcdef0123456789".to_owned()),
                summary: Some("boom <script>alert('xss')</script> & panic".to_owned()),
                last_run_at: "2026-12-14T11:55:00+00:00".to_owned(),
                consecutive_failures: 3,
            }],
            builder_errors: 0,
            builder_attention: 0,
            builder_gate_full: false,
            builder_gate_blocked: false,
            builder_running: 0,
            builder_waiting: 0,
            builder_stale_count: 0,
            builder_gate_signal: order_up_board::board::SignalState::Idle,
            paseo_memory_gb: None,
            paseo_memory_max_gb: None,
            agents_memory_gb: None,
            agents_memory_max_gb: None,
            forecast_assessments: Vec::new(),
            total_signals: 1,
        };
        let now = OffsetDateTime::from_unix_timestamp(1_797_249_600).unwrap();
        let html = render_signals_fragment(&snap, now).into_string();

        assert!(
            html.contains("Nightly scheduled checks failing (1)"),
            "expected nightly failing section header"
        );
        assert!(
            !html.contains("<script>"),
            "raw <script> tag must never appear unescaped in HTML:\n{html}"
        );
        assert!(
            !html.contains("<img src=x"),
            "raw <img> tag must never appear unescaped in HTML:\n{html}"
        );
        assert!(
            html.contains("&lt;script&gt;alert(1)&lt;/script&gt;"),
            "expected HTML-escaped target payload:\n{html}"
        );
        assert!(
            html.contains("&lt;script&gt;evil()&lt;/script&gt;"),
            "expected HTML-escaped failed_stage payload:\n{html}"
        );
        assert!(
            html.contains("&lt;script&gt;alert(&#39;xss&#39;)&lt;/script&gt;")
                || html.contains("&lt;script&gt;alert('xss')&lt;/script&gt;"),
            "expected HTML-escaped summary payload:\n{html}"
        );
        assert!(
            html.contains("0 errors · 0 need attention · 0 stale"),
            "expected unified plural attention summary:\n{html}"
        );
    }

    #[test]
    fn render_signals_fragment_formats_singular_and_plural_attention_counts() {
        let mut snap = SignalsSnapshot {
            observed: "2026-12-14T12:00:00+00:00".to_owned(),
            hold: None,
            needs_call_runs: Vec::new(),
            open_offers: Vec::new(),
            builder_signals: Vec::new(),
            nightly_signals: Vec::new(),
            builder_errors: 0,
            builder_attention: 1,
            builder_gate_full: false,
            builder_gate_blocked: false,
            builder_running: 0,
            builder_waiting: 0,
            builder_stale_count: 0,
            builder_gate_signal: order_up_board::board::SignalState::Idle,
            paseo_memory_gb: None,
            paseo_memory_max_gb: None,
            agents_memory_gb: None,
            agents_memory_max_gb: None,
            forecast_assessments: Vec::new(),
            total_signals: 1,
        };
        let now = OffsetDateTime::from_unix_timestamp(1_797_249_600).unwrap();
        let singular = render_signals_fragment(&snap, now).into_string();
        assert!(singular.contains("0 errors · 1 needs attention · 0 stale"));

        snap.builder_attention = 2;
        let plural = render_signals_fragment(&snap, now).into_string();
        assert!(plural.contains("0 errors · 2 need attention · 0 stale"));
    }
}
