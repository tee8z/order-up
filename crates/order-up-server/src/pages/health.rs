//! Kitchen health, bottleneck, wait-cause, and stuck-agent diagnostics (`/health` and `/builder/api/health.json`).

use std::borrow::Cow;
use std::collections::BTreeMap;

use axum::extract::{Query, State};
use axum::http::{header, HeaderMap, StatusCode};
use axum::response::{IntoResponse, Redirect, Response};
use axum::{Form, Json};
use maud::{html, Markup};
use order_up_board::health::{HealthReport, TimelineSpan};
use order_up_board::web::HealthQuery;
use order_up_core::evals::{AdvisorPerformanceSummary, ScheduleSnapshotResponse};
use order_up_core::land_queue::{LandQueueEntry, LandQueueState};
use order_up_core::lessons::{rule_promotions, ConsolidationBrief, WorkLesson, WorkLessonSummary};
use order_up_webkit::components::{pr_link, ref_badge, signal_chip, stat_strip, StatItem, Tone};
use order_up_webkit::NavItem;
use serde::Deserialize;
use serde_json::Value;

use crate::actor::Actor;
use crate::health_view::HealthView;
use crate::pages::{encode_segment, render_error, render_view};
use crate::state::AppState;

#[derive(Debug, Deserialize)]
pub struct ConsolidateForm {
    pub target_id: String,
}

#[derive(Debug, Deserialize)]
pub struct PromoteRuleForm {
    target_id: String,
    proposal_id: String,
}

fn fmt_mins(minutes: f64) -> String {
    if !minutes.is_finite() || minutes < 0.0 {
        return "—".to_string();
    }
    if minutes < 1.0 {
        return "<1m".to_string();
    }
    if minutes < 60.0 {
        return format!("{:.0}m", minutes);
    }
    let hours = minutes / 60.0;
    if hours < 10.0 {
        format!("{hours:.1}h")
    } else {
        format!("{hours:.0}h")
    }
}

fn fmt_opt_mins(minutes: Option<f64>) -> String {
    minutes.map(fmt_mins).unwrap_or_else(|| "—".to_string())
}

fn fmt_pct(pct: Option<f64>) -> String {
    pct.map(|v| format!("{v:.0}%"))
        .unwrap_or_else(|| "—".to_string())
}

fn render_gantt(report: &HealthReport) -> Markup {
    let rows = ["Whole", "S1", "S2", "S3"];
    let row_h = 8.0_f64;
    let label_w = 16.0_f64;
    let track_w = 100.0_f64;
    let total_min = f64::from(report.timeline_hours) * 60.0;
    let total_h = (rows.len() as f64) * row_h + 6.0;

    let x_for =
        |offset_min: f64| label_w + (offset_min.clamp(0.0, total_min) / total_min) * track_w;
    let row_index = |span: &TimelineSpan| -> usize {
        if span.lane == "exclusive" {
            0
        } else {
            (span.slot + 1).min(rows.len() - 1)
        }
    };

    html! {
        svg class="health-gantt" viewBox=(format!("0 0 {} {}", label_w + track_w + 2.0, total_h)) role="img" aria-label=(format!("Last {} hours builder gate timeline across whole-builder and shared slots", report.timeline_hours)) {
            @for (idx, label) in rows.iter().enumerate() {
                @let y = (idx as f64) * row_h + 1.0;
                line class="gantt-grid" x1=(label_w) y1=(format!("{:.1}", y + row_h - 1.0)) x2=(label_w + track_w) y2=(format!("{:.1}", y + row_h - 1.0)) {}
                text class="gantt-label" x="1" y=(format!("{:.1}", y + 5.2)) { (label) }
            }
            @for tick in [0.0_f64, 30.0, 60.0, 90.0, 120.0] {
                @let x = x_for(tick);
                @let ago = (total_min - tick).round() as u32;
                @let anchor = if ago == 0 { "end" } else if tick <= 0.0 { "start" } else { "middle" };
                line class="gantt-grid" x1=(format!("{x:.1}")) y1="0" x2=(format!("{x:.1}")) y2=(format!("{:.1}", (rows.len() as f64) * row_h)) {}
                text class="gantt-label" x=(format!("{x:.1}")) y=(format!("{:.1}", total_h - 0.8)) text-anchor=(anchor) {
                    @if ago == 0 { "now" } @else { "-" (ago) "m" }
                }
            }
            @for span in &report.timeline {
                @let r = row_index(span);
                @let y = (r as f64) * row_h + 2.2;
                @let qx = x_for(span.queued_offset_min);
                @let ex = x_for(span.end_offset_min);
                @let tip = format!("{} · {} ({})", span.project, span.title, span.outcome);
                @if let Some(adm_off) = span.admitted_offset_min {
                    @let ax = x_for(adm_off);
                    @if ax > qx + 0.2 {
                        rect class="gantt-wait" x=(format!("{qx:.2}")) y=(format!("{:.2}", y + 1.5)) width=(format!("{:.2}", (ax - qx).max(0.6))) height="2.0" rx="0.6" {
                            title { (tip) " · waited" }
                        }
                    }
                    @let run_cls = if span.lane == "exclusive" {
                        "gantt-run-exclusive"
                    } else if span.outcome == "ok" {
                        "gantt-run-ok"
                    } else if span.outcome == "fail" || span.outcome == "hung" {
                        "gantt-run-fail"
                    } else {
                        "gantt-run-active"
                    };
                    rect class=(run_cls) x=(format!("{ax:.2}")) y=(format!("{y:.2}")) width=(format!("{:.2}", (ex - ax).max(0.8))) height="4.8" rx="0.9" {
                        title { (tip) }
                    }
                } @else {
                    rect class="gantt-wait" x=(format!("{qx:.2}")) y=(format!("{:.2}", y + 1.2)) width=(format!("{:.2}", (ex - qx).max(0.8))) height="2.6" rx="0.6" {
                        title { (tip) }
                    }
                }
            }
        }
    }
}

fn render_scheduling(report: &HealthReport) -> Markup {
    let s = &report.scheduling;
    html! {
        section class="panel section" {
            h2 { "Gate scheduling" }
            @if !s.starts.is_empty() {
                p { (s.free_slots) " shared slots free · " (format!("{:.1}",s.free_gib)) " GiB and " (s.free_jobs) " jobs unclaimed" }
                details open {
                    summary { "Estimated starts in priority order" }
                    ol {
                        @for item in &s.starts {
                            li { (item.project) " · " (item.class) " · "
                                @if let Some(at)=item.start_at { "in " (fmt_mins((at-report.now)/60.)) }
                                @else { "unknown" }
                            }
                        }
                    }
                    p class="subtitle" { "Estimates use median runtimes and shared capacity. Locks and new arrivals can change the order." }
                }
            } @else { p { "No gates waiting" } }
            p {
                (format!("{:.1}",s.head_wait_minutes)) " gate-minutes behind older capacity requests · "
                (s.shadow_candidates) " shadow candidates · " (s.backfilled) " admitted early"
            }
            @if s.predictions>0 {
                p { "Median absolute runtime error " (fmt_opt_mins(s.median_error_minutes))
                    " · " (s.within_p90) " of " (s.predictions) " finished within their p90 estimate" }
            }
            @if s.timed_completed>0 {
                p { (s.within_window) " of " (s.timed_completed) " timed candidates ran within the predicted opening." }
            }
            @if !s.groups.is_empty() {
                div class="table-wrap" {
                    table class="data" {
                        thead { tr {
                            th { "Project" } th { "Class" } th { "Finished" }
                            th { "Wait p50" } th { "Wait p95" } th { "Requested / peak GiB" }
                        } }
                        tbody {
                            @for g in &s.groups {
                                tr {
                                    td { (g.project) } td { (g.class) } td { (g.gates) }
                                    td { (fmt_opt_mins(g.wait_p50)) } td { (fmt_opt_mins(g.wait_p95)) }
                                    td {
                                        @if let (Some(req),Some(peak))=(g.mean_request_gib,g.mean_peak_gib) {
                                            (format!("{req:.2} / {peak:.2} ({} samples)",g.peak_samples))
                                        } @else { "—" }
                                        @if let Some(advice)=&g.advice { div { (advice) } }
                                    }
                                }
                            }
                        }
                    }
                }
                p class="subtitle" { "Memory averages include only runs with a recorded cgroup peak." }
            }
        }
    }
}

fn fmt_ms(ms: Option<i64>) -> String {
    match ms {
        None => "—".to_string(),
        Some(v) if v < 1000 => format!("{v}ms"),
        Some(v) if v < 60_000 => format!("{:.1}s", v as f64 / 1000.0),
        Some(v) => fmt_mins(v as f64 / 60_000.0),
    }
}

/// Persisted attempt metrics from SQLite, with explicit per-source status.
fn render_persisted(view: &HealthView) -> Markup {
    html! {
        section class="panel section" {
            h2 { "Pipeline health from persisted events" }
            p class="subtitle" {
                "Sources: "
                @for (idx, source) in view.sources.iter().enumerate() {
                    @if idx > 0 { " · " }
                    (source.name) " " (source.status)
                    @if let Some(rows) = source.rows { " (" (rows) ")" }
                    @if let Some(detail) = source.detail {
                        @if source.status != crate::health_view::CoverageStatus::NotApplicable { " · " (detail) }
                    }
                }
            }
            @match &view.persisted {
                None => { p class="quiet-empty" { "Persisted health is unavailable." } }
                Some(ph) => {
                    p {
                        (ph.attempts) " attempts · " (ph.unique_deliveries) " unique deliveries · "
                        (ph.retries) " retries · " (ph.landed_deliveries) " landed · "
                        (ph.infra_lost_attempts) " infra-lost (excluded from quality) · "
                        (ph.lost_workers) " lost workers · "
                        (ph.tests.flaky) " flaky tests"
                    }
                    p {
                        @match &ph.utilization {
                            Some(u) => { "Utilization " (format!("{:.1}%", u.utilization_pct)) " of " (u.slots_total) " observed slots" }
                            None => { "Utilization unknown: " (ph.utilization_unavailable.unwrap_or("no capacity")) }
                        }
                    }
                    @let ci = &ph.observed_ci;
                    @if ci.jobs > 0 {
                        p {
                            "Observed CI (watched, not dispatched): "
                            (ci.jobs) " jobs · " (ci.passed) " passed · " (ci.failed) " failed · "
                            (ci.other) " other · " (ci.queued) " queued · " (ci.running) " running · "
                            (ci.stale) " not completing · queue p50 " (fmt_ms(ci.queue_p50_ms))
                            " · run p50 " (fmt_ms(ci.run_p50_ms))
                            @if ci.truncated { " · truncated" }
                        }
                    }
                    @if !ph.failure_categories.is_empty() {
                        h3 { "Failed intervals by category" }
                        ul {
                            @for failure in &ph.failure_categories {
                                li {
                                    (failure.category) " · " (failure.count)
                                    @if failure.infra { " (infrastructure)" }
                                }
                            }
                        }
                    }
                    @if !ph.tests.flaky_cases.is_empty() {
                        h3 { "Flaky tests" }
                        ul {
                            @for case in &ph.tests.flaky_cases {
                                li { (case.repo) " · " (case.suite) " · " (case.case_name) " · " (case.attempts) " attempts" }
                            }
                        }
                    }
                    div class="table-wrap" {
                        table class="data" {
                            thead { tr { th { "Phase" } th { "Samples" } th { "p50" } th { "p90" } th { "p95" } th { "Max" } } }
                            tbody {
                                @for row in &ph.latency {
                                    tr {
                                        td { (row.phase) } td { (row.samples) }
                                        td { (fmt_ms(row.p50_ms)) } td { (fmt_ms(row.p90_ms)) }
                                        td { (fmt_ms(row.p95_ms)) } td { (fmt_ms(row.max_ms)) }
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

/// Renders the `/health` page body.
pub fn render_health(report: &HealthReport) -> Markup {
    let eff_cls = match report.flow_efficiency_pct {
        Some(v) if v < 40.0 => "warn",
        Some(v) if v >= 65.0 => "ok",
        _ => "",
    };
    let stuck_cls = if report.stuck_agent_count > 0 {
        "warn"
    } else {
        "ok"
    };
    let stats = [
        StatItem {
            label: "Gates & pass rate",
            value: format!("{} · {}", report.total_gates, fmt_pct(report.pass_rate_pct)).into(),
            sub: Some(
                format!(
                    "{} ✓ · {} ✗ · {} cancelled",
                    report.passed_gates, report.failed_gates, report.cancelled_gates
                )
                .into(),
            ),
            class: "",
        },
        StatItem {
            label: "Flow efficiency",
            value: fmt_pct(report.flow_efficiency_pct).into(),
            sub: Some(
                format!(
                    "{} run / {} wait",
                    fmt_mins(report.total_run_minutes),
                    fmt_mins(report.total_wait_minutes)
                )
                .into(),
            ),
            class: eff_cls,
        },
        StatItem {
            label: "Whole-builder share",
            value: fmt_pct(report.exclusive_pct).into(),
            sub: Some(
                format!(
                    "{} whole · {} shared · {} hung",
                    report.exclusive_gates, report.shared_gates, report.hung_gates
                )
                .into(),
            ),
            class: if report.exclusive_pct.is_some_and(|p| p >= 30.0) {
                "warn"
            } else {
                ""
            },
        },
        StatItem {
            label: "Stuck / thrashing agents",
            value: report.stuck_agent_count.to_string().into(),
            sub: Some(
                format!(
                    "wait p90 {} · run p90 {}",
                    fmt_opt_mins(report.wait_p90_minutes),
                    fmt_opt_mins(report.run_p90_minutes)
                )
                .into(),
            ),
            class: stuck_cls,
        },
    ];

    html! {
        div class="page-head" {
            div {
                h1 { "Kitchen health & bottlenecks" }
                p class="subtitle" {
                    "Last " (report.window_hours) "h of builder gate history correlated with Paseo agents."
                }
            }
        }
        nav class="tabs health-window" aria-label="Health window" {
            @for (hours, label) in [(24u32, "24h"), (48u32, "48h"), (168u32, "7d")] {
                @let active = report.window_hours == hours;
                a class=(if active { "tab active" } else { "tab" }) aria-current=[active.then_some("page")] href=(format!("/health?hours={hours}")) {
                    (label)
                }
            }
        }

        (stat_strip(&stats))
        (render_scheduling(report))

        section class="panel section" {
            h2 { "Last " (report.timeline_hours) "h builder swimlane" }
            p class="subtitle" { "Amber bars show queue wait; green/red/violet bars show gate execution (violet = whole builder)." }
            @if report.timeline.is_empty() {
                p class="quiet-empty" { "No gate activity in the last " (report.timeline_hours) " hours." }
            } @else {
                (render_gantt(report))
            }
        }

        section class="panel section" {
            h2 { "Where queue wait time goes" }
            @if report.wait_causes.is_empty() {
                p class="quiet-empty" { "No waiting causes recorded in this window." }
            } @else {
                div class="table-wrap" {
                table class="data" {
                    thead {
                        tr {
                            th { "Wait cause" }
                            th { "Gates" }
                            th { "Total wait" }
                            th { "p90 wait" }
                            th { "Share" }
                        }
                    }
                    tbody {
                        @for row in &report.wait_causes {
                            tr {
                                td { (row.cause) }
                                td class="tabular" { (row.admissions) }
                                td class="tabular" { (fmt_mins(row.total_wait_minutes)) }
                                td class="tabular" { (fmt_opt_mins(row.p90_wait_minutes)) }
                                td class="tabular" {
                                    meter class="health-meter" min="0" max="100" value=(format!("{:.1}", row.share_pct)) {}
                                    " " (format!("{:.0}%", row.share_pct))
                                }
                            }
                        }
                    }
                }
                }
            }
        }

        section class="panel section" {
            h2 { "Stuck & high-friction agents" }
            @if report.agents.is_empty() {
                p class="quiet-empty" { "No agent-attributed gate runs in this window." }
            } @else {
                div class="table-wrap" {
                table class="data" {
                    thead {
                        tr {
                            th { "Agent" }
                            th { "Signal" }
                            th { "Recent gates" }
                            th { "Wait / Run" }
                            th { "Thread" }
                        }
                    }
                    tbody {
                        @for agent in &report.agents {
                            tr {
                                td {
                                    strong { (agent.title) }
                                    br;
                                    span class="readonly-hint" {
                                        @if let Some(proj) = &agent.project { (proj) " · " }
                                        @match (&agent.provider, &agent.model) {
                                            (Some(prov), Some(model)) if !model.eq_ignore_ascii_case(prov) => { (prov) " · " (model) }
                                            (_, Some(model)) => { (model) }
                                            (Some(prov), None) => { (prov) }
                                            (None, None) => { (agent.status) }
                                        }
                                    }
                                }
                                td {
                                    @if let Some(reason) = &agent.stuck_reason {
                                        (signal_chip(if agent.status == "error" || agent.fail_streak >= 3 { Tone::Stopped } else { Tone::Decision }, reason))
                                    } @else {
                                        (signal_chip(Tone::Done, "Nominal"))
                                    }
                                }
                                td class="tabular" {
                                    span class="outcome-spark" aria-hidden="true" {
                                        @for out in &agent.recent_outcomes {
                                            span class=(format!("outcome-pip {out}")) title=(out) {}
                                        }
                                    }
                                    " " (agent.passed) "✓/" (agent.failed) "✗"
                                }
                                td class="tabular" {
                                    (fmt_mins(agent.total_wait_minutes)) " / " (fmt_mins(agent.total_run_minutes))
                                }
                                td {
                                    @if let Some(url) = &agent.paseo_url {
                                        a href=(url) target="_blank" rel="noopener noreferrer" { "Chat ↗" }
                                    } @else {
                                        "—"
                                    }
                                }
                            }
                        }
                    }
                }
                }
            }
        }

        section class="panel section" {
            h2 { "Models & providers" }
            @if report.models.is_empty() {
                p class="quiet-empty" { "No model-attributed runs in this window." }
            } @else {
                div class="table-wrap" {
                table class="data" {
                    thead {
                        tr {
                            th { "Model" }
                            th { "Agents" }
                            th { "Gates" }
                            th { "Pass rate" }
                            th { "Fails / agent" }
                            th { "Run / Wait" }
                        }
                    }
                    tbody {
                        @for m in &report.models {
                            tr {
                                td { strong { (m.model) } }
                                td { (m.agents) }
                                td { (m.gates) }
                                td { (fmt_pct(m.pass_rate_pct)) }
                                td { (format!("{:.1}", m.avg_fails_per_agent)) }
                                td { (fmt_mins(m.total_run_minutes)) " / " (fmt_mins(m.total_wait_minutes)) }
                            }
                        }
                    }
                }
                }
            }
        }

        section class="panel section" {
            h2 { "Projects & unmeasured whole-builder offenders" }
            @if report.projects.is_empty() {
                p class="quiet-empty" { "No project gates recorded in this window." }
            } @else {
                div class="table-wrap" {
                table class="data" {
                    thead {
                        tr {
                            th { "Project" }
                            th { "Gates · Pass" }
                            th { "Wait p50 / p90" }
                            th { "Run p50 / p90" }
                            th { "Total time" }
                            th { "Contract" }
                        }
                    }
                    tbody {
                        @for p in &report.projects {
                            tr {
                                td {
                                    strong { (p.project) }
                                    @if let Some(job) = &p.top_slow_job {
                                        br;
                                        span class="readonly-hint" { "slowest: " (job) }
                                    }
                                }
                                td { (p.gates) " · " (fmt_pct(p.pass_rate_pct)) }
                                td { (fmt_opt_mins(p.wait_p50_minutes)) " / " (fmt_opt_mins(p.wait_p90_minutes)) }
                                td { (fmt_opt_mins(p.run_p50_minutes)) " / " (fmt_opt_mins(p.run_p90_minutes)) }
                                td { (fmt_mins(p.total_wait_minutes + p.total_run_minutes)) }
                                td {
                                    @if p.unmeasured_offender {
                                        (signal_chip(Tone::Decision, &format!("{} whole · needs contract", p.exclusive_gates)))
                                    } @else if p.exclusive_gates > 0 {
                                        span class="readonly-hint" { (p.exclusive_gates) " whole" }
                                    } @else {
                                        (signal_chip(Tone::Done, "shared"))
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

#[allow(clippy::too_many_arguments)]
fn render_self_correction_and_schedule(
    promotion_lessons: &[WorkLesson],
    lessons_report: Option<&(WorkLessonSummary, Vec<WorkLesson>)>,
    brief: Option<&ConsolidationBrief>,
    advisor: Option<&AdvisorPerformanceSummary>,
    land_entries: Option<&[LandQueueEntry]>,
    schedule: Option<&ScheduleSnapshotResponse>,
    unavailable_notes: &[String],
    can_queue: bool,
) -> Markup {
    let lessons_summary = lessons_report.map(|(s, _)| s);
    let lessons: &[WorkLesson] = lessons_report.map(|(_, l)| l.as_slice()).unwrap_or(&[]);

    let repeat_rate_pct = lessons_summary.map(|s| {
        if s.review_findings > 0 {
            s.review_repeat_rate * 100.0
        } else {
            s.repeat_rate * 100.0
        }
    });

    // Per-target repeated rules breakdown.
    let mut repeat_by_target: BTreeMap<(&str, &str), u64> = BTreeMap::new();
    for lesson in lessons {
        if lesson.repeat_violation {
            if let Some(rule) = lesson.rule_ref.as_deref().filter(|r| !r.trim().is_empty()) {
                *repeat_by_target
                    .entry((lesson.target_id.as_str(), rule))
                    .or_insert(0) += 1;
            }
        }
    }
    let mut repeat_target_rows: Vec<(&str, &str, u64)> = repeat_by_target
        .into_iter()
        .map(|((t, r), c)| (t, r, c))
        .collect();
    repeat_target_rows.sort_by(|a, b| b.2.cmp(&a.2).then_with(|| a.0.cmp(b.0)));

    // Keep historical totals visible to readers. Action counts must match the eligible brief.
    let target_summary = if can_queue {
        brief.map(|b| &b.summary)
    } else {
        lessons_summary
    };
    let mut unconsolidated_targets: Vec<(&str, u64)> = target_summary
        .map(|s| {
            s.unconsolidated_by_target
                .iter()
                .map(|(t, &c)| (t.as_str(), c))
                .collect()
        })
        .unwrap_or_default();
    unconsolidated_targets.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(b.0)));

    // Recovery at The Pass summary (auto-retries + failure-card breakdown).
    let lq_summary = land_entries.map(|entries| {
        let mut merged = 0u64;
        let mut dequeued = 0u64;
        let mut total_retries = 0u64;
        let mut by_kind: BTreeMap<String, u64> = BTreeMap::new();
        for entry in entries {
            match entry.state {
                LandQueueState::Merged => merged += 1,
                LandQueueState::Dequeued => dequeued += 1,
                _ => {}
            }
            if let Some(card) = &entry.failure_card {
                total_retries += u64::from(card.retries);
                *by_kind.entry(format!("{:?}", card.kind)).or_insert(0) += 1;
            }
        }
        (merged, dequeued, total_retries, by_kind)
    });

    let stats = [
        StatItem {
            label: "Repeat-violation rate",
            value: match (lessons_summary, repeat_rate_pct) {
                (Some(s), Some(pct)) if s.total_lessons > 0 => Cow::Owned(format!("{pct:.0}%")),
                (Some(_), _) => Cow::Borrowed("—"),
                (None, _) => Cow::Borrowed("Unavailable"),
            },
            sub: lessons_summary.map(|s| {
                Cow::Owned(format!(
                    "{} repeat / {} total lessons",
                    s.repeat_violations, s.total_lessons
                ))
            }),
            class: match (lessons_summary, repeat_rate_pct) {
                (Some(_), Some(pct)) if pct >= 25.0 => "bad",
                (Some(_), Some(pct)) if pct >= 10.0 => "warn",
                (Some(s), _) if s.total_lessons > 0 => "ok",
                _ => "",
            },
        },
        StatItem {
            label: "Unconsolidated lessons",
            value: brief
                .map(|b| Cow::Owned(b.total_unconsolidated.to_string()))
                .or_else(|| {
                    lessons_summary.map(|s| Cow::Owned(s.unconsolidated_lessons.to_string()))
                })
                .unwrap_or(Cow::Borrowed("Unavailable")),
            sub: schedule
                .and_then(|s| s.skill_consolidate.latest_run_stage.as_ref())
                .map(|stage| Cow::Owned(format!("last skill-consolidate: {stage}")))
                .or_else(|| brief.map(|b| Cow::Owned(format!("{} in brief", b.included_lessons)))),
            class: if brief
                .map(|b| b.total_unconsolidated)
                .or_else(|| lessons_summary.map(|s| s.unconsolidated_lessons))
                .unwrap_or(0)
                >= 5
            {
                "warn"
            } else {
                ""
            },
        },
        StatItem {
            label: "Deterministic check candidates",
            value: lessons_summary
                .map(|s| Cow::Owned(s.deterministic_check_candidates.to_string()))
                .unwrap_or(Cow::Borrowed("Unavailable")),
            sub: brief
                .map(|b| {
                    Cow::Owned(format!(
                        "{} unconsolidated · {} owner rules",
                        b.deterministic_candidate_count, b.owner_profile_count
                    ))
                })
                .or(Some(Cow::Borrowed(
                    "Rules promotable into lint/gate checks",
                ))),
            class: "",
        },
        StatItem {
            label: "Advisor rescue rate",
            value: advisor
                .map(|a| Cow::Owned(fmt_pct(a.rescue_rate_pct)))
                .unwrap_or(Cow::Borrowed("Unavailable")),
            sub: advisor.map(|a| {
                Cow::Owned(format!(
                    "{}/{} consulted runs · {} calls",
                    a.rescued_runs, a.consulted_runs, a.total_rounds
                ))
            }),
            class: if advisor.is_some_and(|a| a.rescued_runs > 0) {
                "ok"
            } else {
                ""
            },
        },
    ];

    html! {
        section class="panel section" {
            div class="row-between" {
                h2 { "Self-correction & learning" }
                a href="/evals" { "View Evals & Model Scorecards →" }
            }
            p class="subtitle" {
                "Work lessons, repeat-violation hotspots by target, consolidation brief, deterministic-check candidates, cross-provider advisor rescues, and automatic recovery at The Pass."
            }

            @if !unavailable_notes.is_empty() {
                div class="banner" {
                    strong { "Some telemetry could not be read: " }
                    (unavailable_notes.join(" · "))
                }
            }

            (stat_strip(&stats))

            div class="grid-cards" {
                article class="item-card" {
                    strong { "Top repeated rules by target" }
                    @if !repeat_target_rows.is_empty() {
                        div class="table-wrap" {
                            table class="data" {
                                thead {
                                    tr {
                                        th { "Target" }
                                        th { "Rule ref" }
                                        th { "Repeats" }
                                    }
                                }
                                tbody {
                                    @for (target, rule, count) in repeat_target_rows.iter().take(10) {
                                        tr {
                                            td { (ref_badge(target)) }
                                            td class="mono" { (rule) }
                                            td { (signal_chip(Tone::Decision, &format!("×{count}"))) }
                                        }
                                    }
                                }
                            }
                        }
                    } @else if let Some(s) = lessons_summary {
                        @if s.top_repeated_rules.is_empty() {
                            p class="quiet-empty" { "No repeated rule violations recorded yet." }
                        } @else {
                            div class="table-wrap" {
                                table class="data" {
                                    thead {
                                        tr {
                                            th { "Rule ref" }
                                            th { "Repeats" }
                                        }
                                    }
                                    tbody {
                                        @for rule in s.top_repeated_rules.iter().take(10) {
                                            tr {
                                                td class="mono" { (rule.rule_ref) }
                                                td { (signal_chip(Tone::Decision, &format!("×{}", rule.count))) }
                                            }
                                        }
                                    }
                                }
                            }
                        }
                    } @else {
                        p class="quiet-empty" { "Lessons telemetry unavailable." }
                    }
                }

                article class="item-card" {
                    strong { "Advisor checkpoints & automatic recovery at The Pass" }
                    @if let Some(adv) = advisor {
                        @if adv.by_checkpoint.is_empty() {
                            p class="quiet-empty" { "No cross-provider advisor consultations in the last 14 days." }
                        } @else {
                            div class="table-wrap" {
                                table class="data" {
                                    thead {
                                        tr {
                                            th { "Checkpoint" }
                                            th { "Succeeded / Total" }
                                        }
                                    }
                                    tbody {
                                        @for cp in &adv.by_checkpoint {
                                            tr {
                                                td class="mono" { (cp.checkpoint) }
                                                td { (cp.succeeded) " / " (cp.total) }
                                            }
                                        }
                                    }
                                }
                            }
                        }
                    } @else {
                        p class="quiet-empty" { "Advisor telemetry unavailable." }
                    }

                    @if let Some((merged, dequeued, total_retries, by_kind)) = &lq_summary {
                        div class="small" {
                            strong { "Recovery at The Pass: " }
                            (merged) " merged · " (dequeued) " dequeued · " (total_retries) " auto-retries"
                        }
                        @if !by_kind.is_empty() {
                            div class="meta-row small" {
                                @for (kind, count) in by_kind {
                                    (signal_chip(Tone::Decision, &format!("{kind} ×{count}")))
                                }
                            }
                        }
                    }

                    @if let Some(sched) = schedule {
                        @for batch in &sched.skill_consolidate.batches {
                            @if batch.reason == "merged_pending_lessons" {
                                div class="small" {
                                    (batch.target_id) " · Lessons remain pending after "
                                    a href=(format!("/runs/{}",encode_segment(&batch.run_id))) { "this merge" }
                                    ". Automatic replay is blocked. Check the merged changes, then choose Consolidate if needed."
                                }
                            }
                            @if batch.blocks_target {
                                div class="small" {
                                    (batch.target_id) " · publication_unavailable · All scheduled batches paused. Restore publishing access, then retry "
                                    a href=(format!("/runs/{}",encode_segment(&batch.run_id))) { "this run" }
                                    " or choose Consolidate."
                                }
                            }
                            @if matches!(batch.reason.as_str(),"draft_unconfirmed"|"cancelled_with_pr") {
                                div class="small" {
                                    (batch.target_id) " · Check the PR on "
                                    a href=(format!("/runs/{}",encode_segment(&batch.run_id))) { "the prior run" }
                                    " before choosing Consolidate. Its status is unconfirmed."
                                }
                            }
                            details class="small" {
                                summary {
                                    (batch.target_id) " · " (batch.area.as_deref().unwrap_or("all areas"))
                                    " · " (batch.reason) " · " (batch.run_ids.len()) " runs"
                                    " · Next eligible " (batch.next_eligible.as_deref().unwrap_or("—"))
                                }
                                @for id in &batch.run_ids {
                                    a href=(format!("/runs/{}", encode_segment(id))) { "Run " (id) }
                                    " "
                                }
                            }
                        }
                        @if let Some(pr) = &sched.skill_consolidate.latest_run_pr_url {
                            div class="small" {
                                "Latest skill-consolidate PR: " (pr_link(pr))
                            }
                        }
                    }

                    @if !unconsolidated_targets.is_empty() {
                        div class="meta-row" {
                            @for (target, count) in &unconsolidated_targets {
                                @if can_queue {
                                    form method="post" action="/health/consolidate" {
                                        input type="hidden" name="target_id" value=(target);
                                        button class="btn primary" type="submit" {
                                            "Consolidate " (target) " (" (count) ")"
                                        }
                                    }
                                } @else {
                                    (signal_chip(Tone::Decision, &format!("{target}: {count} unconsolidated")))
                                }
                            }
                        }
                    }
                }
            }

            (render_rule_promotions(promotion_lessons, can_queue))

            @if let Some(b) = brief {
                @if !b.markdown.is_empty() {
                    details class="small" {
                        summary { "Preview skill-consolidation brief (" (b.included_lessons) "/" (b.total_unconsolidated) " unconsolidated lessons)" }
                        pre class="log-tail" { (b.markdown) }
                    }
                }
            }

            @if !lessons.is_empty() {
                details class="small" {
                    summary { "Inspect recent work lessons (" (lessons.len()) ")" }
                    div class="table-wrap" {
                        table class="data" {
                            thead {
                                tr {
                                    th { "Target" }
                                    th { "Source & Flags" }
                                    th { "Rule / Path" }
                                    th { "Summary" }
                                }
                            }
                            tbody {
                                @for l in lessons.iter().take(25) {
                                    tr {
                                        td { (ref_badge(&l.target_id)) }
                                        td {
                                            (signal_chip(Tone::Moving, l.source_kind.as_str()))
                                            @if l.repeat_violation { " " (signal_chip(Tone::Stopped, "repeat")) }
                                            @if l.deterministic_check_candidate { " " (signal_chip(Tone::Decision, "deterministic")) }
                                            @if l.consolidated_at.is_some() { " " (signal_chip(Tone::Done, "consolidated")) }
                                        }
                                        td class="mono small" {
                                            (l.rule_ref.as_deref().unwrap_or("—"))
                                            @if let Some(fp) = &l.file_path {
                                                br;
                                                span class="muted" { (fp) }
                                            }
                                        }
                                        td { (l.summary) }
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }

        @if let Some(sched) = schedule {
            @let triage_enabled = sched.schedule.get("enabled").and_then(Value::as_bool).unwrap_or(false);
            @let triage_hour = sched.schedule.get("hour").and_then(Value::as_u64).unwrap_or(9);
            @let triage_min = sched.schedule.get("minute").and_then(Value::as_u64).unwrap_or(0);
            @let triage_last = sched.schedule.get("last").and_then(Value::as_str);
            @let bw_cfg = sched.builder_watcher.get("config");
            @let bw_enabled = bw_cfg.and_then(|c| c.get("enabled")).and_then(Value::as_bool).unwrap_or(false);
            @let bw_mode = bw_cfg.and_then(|c| c.get("mode")).and_then(Value::as_str).unwrap_or("shadow");
            @let bw_summary = sched.builder_watcher.get("last_summary").and_then(Value::as_str);
            @let bw_error = sched.builder_watcher.get("last_error").and_then(Value::as_str);
            @let bw_escalations = sched.builder_watcher
                .get("active_escalations")
                .and_then(Value::as_array)
                .map(|arr| {
                    arr.iter()
                        .filter(|e| !e.get("dismissed").and_then(Value::as_bool).unwrap_or(false))
                        .count()
                })
                .unwrap_or(0);

            section class="panel section" {
                div class="row-between" {
                    h2 { "Automation & schedule" }
                    @if sched.controller_live {
                        (signal_chip(Tone::Done, "Head Chef live"))
                    } @else {
                        (signal_chip(Tone::Idle, "Read-only / offline"))
                    }
                }
                div class="grid-cards" {
                    article class=(if triage_enabled { "item-card done" } else { "item-card idle" }) {
                        div class="row-between" {
                            strong { "Weekday triage" }
                            (signal_chip(
                                if triage_enabled { Tone::Done } else { Tone::Idle },
                                &format!("{} · {:02}:{:02} ET", if triage_enabled { "On" } else { "Paused" }, triage_hour, triage_min)
                            ))
                        }
                        p class="muted small" {
                            "Posts a daily decision list in Paseo with zero agent calls."
                            @if let Some(last) = triage_last { " Last run: " (last) "." }
                        }
                    }

                    article class=(if bw_escalations > 0 { "item-card stopped" } else if bw_enabled { "item-card moving" } else { "item-card idle" }) {
                        div class="row-between" {
                            strong { "Builder watcher" }
                            (signal_chip(
                                if bw_escalations > 0 {
                                    Tone::Stopped
                                } else if bw_enabled {
                                    Tone::Done
                                } else {
                                    Tone::Idle
                                },
                                if bw_enabled { bw_mode } else { "Off" }
                            ))
                        }
                        @if let Some(sum) = bw_summary {
                            p class="small" { (sum) }
                        }
                        @if let Some(err) = bw_error {
                            p class="small" { (signal_chip(Tone::Stopped, err)) }
                        }
                        @if bw_escalations > 0 {
                            p class="small" { (signal_chip(Tone::Stopped, &format!("{bw_escalations} active escalation(s)"))) }
                        }
                    }

                    @let exp_raw = sched.expediter.as_ref();
                    @let exp_configured_off = exp_raw
                        .and_then(|v| v.get("disabled"))
                        .and_then(Value::as_bool)
                        .unwrap_or(false);
                    @let exp_awaiting_active = exp_raw
                        .and_then(|v| v.get("awaiting_mode"))
                        .and_then(Value::as_str)
                        == Some("active");
                    @let exp_corrupt_msg = exp_raw.and_then(|v| {
                        let is_corrupt = v.get("corrupt").and_then(Value::as_bool) == Some(true)
                            || (!exp_configured_off
                                && !exp_awaiting_active
                                && order_up_core::expediter::ExpediterState::try_parse(
                                    Some(v),
                                    None,
                                )
                                .is_err());
                        is_corrupt
                            .then_some(order_up_core::expediter::CORRUPT_EXPEDITER_LEDGER_MESSAGE)
                    });
                    @let exp_state = if exp_configured_off || exp_awaiting_active || exp_corrupt_msg.is_some() {
                        None
                    } else {
                        exp_raw.and_then(|v| {
                            order_up_core::expediter::ExpediterState::try_parse(Some(v), None).ok()
                        })
                    };
                    @let exp_mode = if exp_configured_off {
                        "off"
                    } else if exp_corrupt_msg.is_some() {
                        "corrupt"
                    } else if exp_awaiting_active {
                        "active"
                    } else {
                        exp_state
                            .as_ref()
                            .map(|s| s.config.mode.as_str())
                            .unwrap_or("shadow")
                    };
                    @let exp_needs_owner = exp_state
                        .as_ref()
                        .map(|s| s.drive_counts.needs_owner)
                        .unwrap_or(0);
                    @let exp_proposals = exp_state
                        .as_ref()
                        .map(|s| s.recent_proposals.len())
                        .unwrap_or(0);
                    article class=(if exp_corrupt_msg.is_some() || exp_needs_owner > 0 { "item-card stopped" } else if exp_mode != "off" { "item-card moving" } else { "item-card idle" }) {
                        div class="row-between" {
                            strong { "Order Up Expediter" }
                            (signal_chip(
                                if exp_corrupt_msg.is_some() || exp_needs_owner > 0 {
                                    Tone::Stopped
                                } else if exp_mode == "off" {
                                    Tone::Idle
                                } else {
                                    Tone::Done
                                },
                                if exp_corrupt_msg.is_some() { "corrupt ledger" } else { exp_mode }
                            ))
                        }
                        p class="muted small" {
                            "Keeps active work moving · Status & follow-ups only — start new work in a workspace thread."
                        }
                        @if let Some(ref err_msg) = exp_corrupt_msg {
                            p class="small" { (signal_chip(Tone::Stopped, "Fail-closed: unreadable ledger")) " " (err_msg) }
                        } @else if exp_configured_off {
                            p class="muted small" { "Disabled by controller configuration (`expediter.mode = \"off\"`)." }
                        } @else if let Some(ref exp) = exp_state {
                            @if let Some(ref sum) = exp.last_summary {
                                p class="small" { (sum) }
                            }
                            @if let Some(ref th) = exp.thread {
                                @let short_agent: String = th.agent_id.chars().take(8).collect();
                                p class="muted small" {
                                    "Paseo thread: "
                                    code { (short_agent) }
                                    " · " (th.turn_count) "/" (exp.config.thread_max_turns) " turns"
                                    @if th.rotations > 0 { " · auto-rotated " (th.rotations) "×" }
                                }
                            }
                            @if exp.config.mode == order_up_core::expediter::ExpediterMode::Active {
                                @if !exp.recent_actions.is_empty() {
                                    ul class="small" {
                                        @for act in exp.recent_actions.iter().take(3) {
                                            li {
                                                strong { (act.identifier) }
                                                " [" (act.action.as_str()) " · " (act.outcome.as_str()) "] — " (act.detail)
                                            }
                                        }
                                    }
                                }
                            } @else if exp.config.mode == order_up_core::expediter::ExpediterMode::Shadow && exp_proposals > 0 {
                                ul class="small" {
                                    @for prop in exp.recent_proposals.iter().take(3) {
                                        @let prop_detail = order_up_core::expediter::render_expediter_proposal_detail(exp, prop, true);
                                        li {
                                            strong { (prop.identifier) }
                                            " [" (prop.action.as_str()) "] — " (prop_detail)
                                        }
                                    }
                                }
                            }
                        } @else if exp_awaiting_active {
                            p class="muted small" { "Awaiting first active sweep." }
                        } @else {
                            p class="muted small" { "Awaiting first shadow sweep." }
                        }
                    }
                }
            }
        }
    }
}

fn render_rule_promotions(lessons: &[WorkLesson], can_queue: bool) -> Markup {
    let proposals = rule_promotions(lessons);
    html! {
        @if !proposals.is_empty() {
            h3 { "Proposed regression checks" }
            p class="small" {
                "Reviewers flagged the same rule in two separate runs. Compare the examples before requesting a check."
            }
            @for proposal in proposals {
                details class="small" {
                    summary { (proposal.target_id) " · " (proposal.rule_ref) }
                    ul {
                        @for example in proposal.examples {
                            li {
                                @if let Some(id) = &example.run_id {
                                    a href=(format!("/runs/{}", encode_segment(id))) { "Run " (id) }
                                }
                                @if let Some(path) = &example.file_path { " · " code { (path) } }
                                " — " (example.summary)
                            }
                        }
                    }
                    @if can_queue {
                        form method="post" action="/health/promote-rule" {
                            input type="hidden" name="target_id" value=(proposal.target_id);
                            input type="hidden" name="proposal_id" value=(proposal.run_id());
                            button class="btn primary" type="submit" { "Queue or open upkeep run" }
                        }
                    }
                }
            }
        }
    }
}

pub async fn promote_rule_form(
    _actor: Actor,
    State(state): State<AppState>,
    headers: HeaderMap,
    Form(form): Form<PromoteRuleForm>,
) -> Response {
    queue_maintenance(state, headers, &form.target_id, Some(&form.proposal_id)).await
}

/// `POST /health/consolidate` — CSRF-guarded HTML form handler to queue `skill-consolidate` for one target.
pub async fn consolidate_form(
    _actor: Actor,
    State(state): State<AppState>,
    headers: HeaderMap,
    Form(form): Form<ConsolidateForm>,
) -> Response {
    queue_maintenance(state, headers, &form.target_id, None).await
}

async fn queue_maintenance(
    state: AppState,
    headers: HeaderMap,
    target_id: &str,
    proposal_id: Option<&str>,
) -> Response {
    let Some(ref controller) = state.controller else {
        return render_error(
            &state,
            &headers,
            StatusCode::SERVICE_UNAVAILABLE,
            "Head Chef unavailable",
            "The Head Chef is not attached to this order-up-server instance.",
        )
        .await;
    };
    if !controller.health().await.controller_live {
        return render_error(
            &state,
            &headers,
            StatusCode::SERVICE_UNAVAILABLE,
            "Head Chef offline",
            "The controller heartbeat is stale. Wait for the controller to reconnect.",
        )
        .await;
    }
    let target = target_id.trim();
    if target.is_empty() || target.len() > 64 {
        return render_error(
            &state,
            &headers,
            StatusCode::BAD_REQUEST,
            "Invalid target",
            "target_id must be 1..=64 characters.",
        )
        .await;
    }
    state.metrics.inc_writes();
    let request = match proposal_id {
        Some(id) => order_up_controller::rpc::ControllerRpcRequest::PromoteRule(
            order_up_controller::rpc::PromoteRuleRpcRequest {
                target_id: target.to_owned(),
                proposal_id: id.to_string(),
            },
        ),
        None => order_up_controller::rpc::ControllerRpcRequest::ConsolidateSkills(Box::new(
            order_up_controller::rpc::ConsolidateSkillsRpcRequest {
                area: None,
                target_id: target.to_owned(),
                limit: None,
                min_lessons: None,
                dry_run: None,
                title: None,
                identifier: None,
                kind: None,
            },
        )),
    };
    match controller
        .handle_rpc_with_origin(
            request,
            order_up_controller::rpc::TrustedRpcOrigin::default(),
        )
        .await
    {
        Ok(result) => {
            if let (Some(_), Some(run_id)) = (proposal_id, result["run_id"].as_str()) {
                return Redirect::to(&format!("/runs/{}", encode_segment(run_id))).into_response();
            }
            Redirect::to("/health").into_response()
        }
        Err(err) => {
            render_error(
                &state,
                &headers,
                StatusCode::BAD_REQUEST,
                "Could not queue maintenance",
                &err.to_string(),
            )
            .await
        }
    }
}

/// `GET /health` — SSR HTML view inside the unified order up shell.
pub async fn page(
    _actor: Actor,
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(query): Query<HealthQuery>,
) -> Response {
    let now = state.now();
    let (view, lessons_res, promotion_res, brief_res, schedule_res, perf_res, land_res) = tokio::join!(
        state.health_view(query.hours),
        state.db.lessons_report(None, false, 500),
        state.db.promotion_lessons(None, now),
        state.db.consolidation_brief_at(None, 200, now),
        state.db.schedule_snapshot_fast(now),
        state.db.model_performance_from_db(14, now),
        state.db.list_land_queue(None, None, None, false, 50),
    );
    let mut unavailable_notes = Vec::new();
    if let Err(err) = &promotion_res {
        unavailable_notes.push(format!("promotion lessons ({err})"));
    }
    let lessons_report = match lessons_res {
        Ok(v) => Some(v),
        Err(err) => {
            unavailable_notes.push(format!("lessons ({err})"));
            None
        }
    };
    let brief = match brief_res {
        Ok(v) => Some(v),
        Err(err) => {
            unavailable_notes.push(format!("consolidation brief ({err})"));
            None
        }
    };
    let mut schedule = match schedule_res {
        Ok(v) => Some(v),
        Err(err) => {
            unavailable_notes.push(format!("schedule ({err})"));
            None
        }
    };
    let mut can_queue = false;
    if let Some(ref controller) = state.controller {
        let health = controller.health().await;
        can_queue = !state.is_read_only() && health.controller_live;
        if let Some(ref mut snap) = schedule {
            snap.read_only = state.is_read_only();
            snap.controller_live = health.controller_live;
            snap.worker_ready = Some(health.worker_ready);
            snap.health_message = health.message;
            if controller.expediter_mode() == order_up_core::expediter::ExpediterMode::Off {
                snap.expediter = Some(serde_json::json!({ "disabled": true, "mode": "off" }));
            } else if controller.expediter_mode() == order_up_core::expediter::ExpediterMode::Active
                && snap.expediter.is_none()
            {
                snap.expediter = Some(serde_json::json!({ "awaiting_mode": "active" }));
            }
        }
    }
    let advisor = match perf_res {
        Ok(p) => Some(p.advisor_summary),
        Err(err) => {
            unavailable_notes.push(format!("advisor telemetry ({err})"));
            None
        }
    };
    let land_entries = match land_res {
        Ok(entries) => Some(entries),
        Err(err) => {
            unavailable_notes.push(format!("land queue ({err})"));
            None
        }
    };

    let body = html! {
        @if view.is_remote() {
            div class="page-head" {
                div {
                    h1 { "Kitchen health & bottlenecks" }
                    p class="subtitle" { "Remote kitchen: last " (view.report.window_hours) "h of persisted attempt events." }
                }
            }
            nav class="tabs health-window" aria-label="Health window" {
                @for (hours, label) in [(24u32, "24h"), (48u32, "48h"), (168u32, "7d")] {
                    @let active = view.report.window_hours == hours;
                    a class=(if active { "tab active" } else { "tab" }) aria-current=[active.then_some("page")] href=(format!("/health?hours={hours}")) { (label) }
                }
            }
            (render_persisted(&view))
        } @else {
            (render_health(&view.report))
            (render_persisted(&view))
        }
        (crate::timeline::panel(state.fleet.is_some()))
        (render_self_correction_and_schedule(
            promotion_res.as_deref().unwrap_or_default(),
            lessons_report.as_ref(),
            brief.as_ref(),
            advisor.as_ref(),
            land_entries.as_deref(),
            schedule.as_ref(),
            &unavailable_notes,
            can_queue,
        ))
    };
    render_view(&state, &headers, "Health", Some(NavItem::Health), &[], body).await
}

/// `GET /builder/api/health.json` — JSON health report: the gate report plus
/// `mode`, per-source `sources` status and the persisted SQLite report.
pub async fn json(
    _actor: Actor,
    State(state): State<AppState>,
    Query(query): Query<HealthQuery>,
) -> Response {
    let view = state.health_view(query.hours).await;
    (
        StatusCode::OK,
        [
            (header::CACHE_CONTROL, "no-store"),
            (header::X_CONTENT_TYPE_OPTIONS, "nosniff"),
        ],
        Json(view),
    )
        .into_response()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn scheduling_shows_capacity_and_escapes_queued_projects() {
        let mut report =
            order_up_board::health::build(&[], &Default::default(), &[], 100., 24, None, None);
        assert!(render_scheduling(&report)
            .into_string()
            .contains("No gates waiting"));
        report
            .scheduling
            .starts
            .push(order_up_board::health::StartEstimate {
                project: "<repo>".into(),
                class: "normal".into(),
                start_at: None,
            });
        let page = render_scheduling(&report).into_string();
        assert!(page.contains("3 shared slots free"));
        assert!(page.contains("&lt;repo&gt;"));
        assert!(page.contains("unknown"));
    }

    #[test]
    fn rule_promotion_form_posts_only_target_and_evidence_id() {
        let finding = |run: &str| WorkLesson {
            id: format!("finding-{run}"),
            target_id: "demo".into(),
            run_id: Some(run.into()),
            attempt: Some(1),
            issue_ref: None,
            pr_url: None,
            source_kind: order_up_core::lessons::LessonSourceKind::ReviewFinding,
            explicitness: order_up_core::lessons::LessonExplicitness::Observed,
            scope: order_up_core::lessons::LessonScope::Repo,
            rule_ref: Some("avoid-unwrap".into()),
            repeat_violation: true,
            deterministic_check_candidate: true,
            summary: "Handle <missing> input".into(),
            area: None,
            file_path: None,
            created_at: "2026-12-12T12:00:00Z".into(),
            consolidated_at: None,
        };
        let lessons = [finding("b"), finding("a")];
        let id = rule_promotions(&lessons)[0].run_id();
        let html = render_rule_promotions(&lessons, true).into_string();
        assert!(html.contains("Handle &lt;missing&gt; input"));
        let (_, form) = html.split_once(r#"action="/health/promote-rule""#).unwrap();
        assert_eq!(form.matches("<input ").count(), 2);
        assert!(form.contains(r#"name="target_id" value="demo""#));
        assert!(form.contains(&format!(r#"name="proposal_id" value="{id}""#)));
        assert!(!form.contains("avoid-unwrap"));
        assert!(!form.contains("missing"));
    }

    #[test]
    fn expediter_card_renders_drive_counts_thread_and_escapes_proposals() {
        use order_up_core::evals::{ScheduleSnapshotResponse, SkillConsolidateSummary};
        use order_up_core::expediter::{
            DriveStateCounts, ExpediterActionKind, ExpediterConfig, ExpediterProposal,
            ExpediterState, ExpediterThreadState, ThreadDriveState,
        };

        let exp = ExpediterState {
            config: ExpediterConfig::default(),
            sweep_seq: 1,
            last_sweep_at: Some(1_800_000_000),
            last_summary: Some("2 driving · 1 waiting · 1 needs owner · 0 parked".to_owned()),
            drive_counts: DriveStateCounts {
                driving: 2,
                waiting_external: 1,
                needs_owner: 1,
                done: 5,
                parked: 0,
            },
            tracked_runs: Vec::new(),
            recent_proposals: vec![ExpediterProposal {
                fingerprint: "fp1".to_owned(),
                run_id: "r1".to_owned(),
                identifier: "DEMO-42".to_owned(),
                target_id: "demo".to_owned(),
                pr_url: None,
                drive_state: ThreadDriveState::WaitingExternal,
                action: ExpediterActionKind::EnqueueReviseForCi,
                reason: "Failing <script> check".to_owned(),
                proposed_at: 1_800_000_000,
                owner_brief: None,
            }],
            recent_actions: Vec::new(),
            pending_active_proposals: Vec::new(),
            cooldowns: std::collections::BTreeMap::new(),
            thread: Some(ExpediterThreadState {
                agent_id: "12345678-1234-1234-1234-1234567890ab".to_owned(),
                created_at: 1_799_990_000,
                turn_count: 7,
                last_posted_at: 1_800_000_000,
                rotations: 2,
                last_rotated_at: Some(1_799_990_000),
            }),
        };
        let sched = ScheduleSnapshotResponse {
            observed_at: "2026-12-29T15:00:00Z".to_owned(),
            read_only: true,
            controller_live: true,
            worker_ready: Some(true),
            health_message: "ok".to_owned(),
            schedule: serde_json::json!({"enabled": false, "hour": 9, "minute": 0, "last": null}),
            builder_watcher: serde_json::json!({}),
            skill_consolidate: SkillConsolidateSummary::default(),
            expediter: Some(serde_json::to_value(&exp).unwrap()),
        };
        let rendered = render_self_correction_and_schedule(
            &[],
            None,
            None,
            None,
            None,
            Some(&sched),
            &[],
            false,
        )
        .into_string();
        assert!(rendered.contains("Order Up Expediter"));
        assert!(rendered.contains("Keeps active work moving"));
        assert!(rendered.contains("7/40 turns"));
        assert!(rendered.contains("auto-rotated 2×"));
        assert!(rendered.contains("DEMO-42"));
        assert!(rendered.contains("Failing &lt;script&gt; check"));
        assert!(!rendered.contains("<script>"));

        // Standalone JWT / AWS credentials embedded in a legacy stored proposal must
        // be scrubbed before rendering on Health.
        let mut cred_exp = exp.clone();
        cred_exp.recent_proposals[0].reason =
            "CI failed on eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiIxMjM0NTY3ODkwIn0.sig1234567890 and AKIAIOSFODNN7EXAMPLE"
                .to_owned();
        let mut cred_sched = sched.clone();
        cred_sched.expediter = Some(serde_json::to_value(&cred_exp).unwrap());
        let cred_html = render_self_correction_and_schedule(
            &[],
            None,
            None,
            None,
            None,
            Some(&cred_sched),
            &[],
            false,
        )
        .into_string();
        assert!(!cred_html.contains("eyJhbGciOiJIUzI1NiJ9"));
        assert!(!cred_html.contains("AKIAIOSFODNN7EXAMPLE"));
        assert!(cred_html.contains("[REDACTED]"));

        // Corrupt ledger must render a fixed sanitized message and never leak raw
        // parser diagnostics or sensitive keys/values from malformed stored JSON.
        let mut corrupt_sched = sched.clone();
        corrupt_sched.expediter = Some(serde_json::json!({
            "corrupt": true,
            "error": "duplicate JSON object key `ghp_sensitive_secret_999`"
        }));
        let corrupt_html = render_self_correction_and_schedule(
            &[],
            None,
            None,
            None,
            None,
            Some(&corrupt_sched),
            &[],
            false,
        )
        .into_string();
        assert!(corrupt_html.contains("corrupt ledger"));
        assert!(corrupt_html.contains(order_up_core::expediter::CORRUPT_EXPEDITER_LEDGER_MESSAGE));
        assert!(!corrupt_html.contains("ghp_sensitive_secret_999"));

        let mut raw_bad_sched = sched.clone();
        raw_bad_sched.expediter =
            Some(serde_json::json!({ "unexpected_secret_key_888": "ghp_raw_secret_777" }));
        let raw_bad_html = render_self_correction_and_schedule(
            &[],
            None,
            None,
            None,
            None,
            Some(&raw_bad_sched),
            &[],
            false,
        )
        .into_string();
        assert!(raw_bad_html.contains("corrupt ledger"));
        assert!(raw_bad_html.contains(order_up_core::expediter::CORRUPT_EXPEDITER_LEDGER_MESSAGE));
        assert!(!raw_bad_html.contains("unexpected_secret_key_888"));
        assert!(!raw_bad_html.contains("ghp_raw_secret_777"));

        // Disabled controller mode must render `off` even if older shadow state existed.
        let mut off_sched = sched.clone();
        off_sched.expediter = Some(serde_json::json!({ "disabled": true, "mode": "off" }));
        let off_html = render_self_correction_and_schedule(
            &[],
            None,
            None,
            None,
            None,
            Some(&off_sched),
            &[],
            false,
        )
        .into_string();
        assert!(off_html.contains("Disabled by controller configuration"));

        // Health recent_proposals must neutralize legacy pre-structured `EmitActionBrief`
        // reply advice, demote historical pending-question proposals (never showing
        // `owner reply eligible`), and accurately render unknown write outcomes &
        // independent review findings.
        use order_up_core::expediter::{
            ActionablePendingQuestion, OwnerBriefEvidence, OwnerBriefKind, PendingQuestionEvidence,
        };
        let mut brief_exp = exp.clone();
        brief_exp.recent_proposals = vec![
            ExpediterProposal {
                fingerprint: "fp-hist-q".to_owned(),
                run_id: "r-hist-q".to_owned(),
                identifier: "SYN-Q".to_owned(),
                target_id: "demo".to_owned(),
                pr_url: None,
                drive_state: ThreadDriveState::NeedsOwner,
                action: ExpediterActionKind::EmitActionBrief,
                reason: "stale owner reply eligible".to_owned(),
                proposed_at: 1_800_000_000,
                owner_brief: Some(OwnerBriefEvidence {
                    attempt: 2,
                    assigned_worker: Some("worker-hist-2".to_owned()),
                    tracked_head: None,
                    question_evidence: PendingQuestionEvidence::Actionable(
                        ActionablePendingQuestion {
                            attempt: 2,
                            question_id: "q-hist-1".to_owned(),
                            worker_agent_id: "worker-hist-2".to_owned(),
                            prompt_excerpt: Some("Continue with migration?".to_owned()),
                        },
                    ),
                    kind: OwnerBriefKind::PendingWorkerQuestion(ActionablePendingQuestion {
                        attempt: 2,
                        question_id: "q-hist-1".to_owned(),
                        worker_agent_id: "worker-hist-2".to_owned(),
                        prompt_excerpt: Some("Continue with migration?".to_owned()),
                    }),
                }),
            },
            ExpediterProposal {
                fingerprint: "fp-leg-reply".to_owned(),
                run_id: "r-leg-reply".to_owned(),
                identifier: "SYN-LEG".to_owned(),
                target_id: "demo".to_owned(),
                pr_url: None,
                drive_state: ThreadDriveState::NeedsOwner,
                action: ExpediterActionKind::EmitActionBrief,
                reason: "stage needs_you requires owner decision or reply".to_owned(),
                proposed_at: 1_800_000_000,
                owner_brief: None,
            },
            ExpediterProposal {
                fingerprint: "fp-unk".to_owned(),
                run_id: "r-unk".to_owned(),
                identifier: "SYN-UNK".to_owned(),
                target_id: "demo".to_owned(),
                pr_url: None,
                drive_state: ThreadDriveState::NeedsOwner,
                action: ExpediterActionKind::EmitActionBrief,
                reason: "unknown write outcome".to_owned(),
                proposed_at: 1_800_000_000,
                owner_brief: Some(OwnerBriefEvidence {
                    attempt: 1,
                    assigned_worker: None,
                    tracked_head: None,
                    question_evidence: PendingQuestionEvidence::None,
                    kind: OwnerBriefKind::UnknownWriteOutcome {
                        detail: Some("write outcome unknown".to_owned()),
                    },
                }),
            },
        ];
        let mut brief_sched = sched.clone();
        brief_sched.expediter =
            Some(serde_json::to_value(brief_exp.to_status_projection()).unwrap());
        let brief_html = render_self_correction_and_schedule(
            &[],
            None,
            None,
            None,
            None,
            Some(&brief_sched),
            &[],
            false,
        )
        .into_string();
        assert!(brief_html.contains("historical proposal"));
        assert!(brief_html.contains("pending question q-hist-1"));
        assert!(brief_html.contains("recorded in prior sweep"));
        assert!(brief_html.contains("historical legacy owner-attention record"));
        assert!(brief_html.contains("prior unknown write outcome preserved for reconciliation"));
        assert!(!brief_html.contains("owner reply eligible"));
        assert!(!brief_html.contains("owner decision required"));
        assert!(!brief_html.contains("requires owner decision or reply"));

        // Independent review finding with unavailable question evidence AND superseded
        // PR owner-decision proposal must both render explicitly historical on Health
        // without live reply or owner-decision directives.
        let pr_head = "c".repeat(40);
        brief_exp.recent_proposals = vec![
            ExpediterProposal {
                fingerprint: "fp-rev".to_owned(),
                run_id: "r-rev".to_owned(),
                identifier: "SYN-REV".to_owned(),
                target_id: "demo".to_owned(),
                pr_url: None,
                drive_state: ThreadDriveState::NeedsOwner,
                action: ExpediterActionKind::EmitActionBrief,
                reason: "review finding".to_owned(),
                proposed_at: 1_800_000_000,
                owner_brief: Some(OwnerBriefEvidence {
                    attempt: 3,
                    assigned_worker: Some("worker-rev-3".to_owned()),
                    tracked_head: None,
                    question_evidence: PendingQuestionEvidence::Unavailable,
                    kind: OwnerBriefKind::IndependentReviewFinding {
                        verdict: Some("changes".to_owned()),
                        summary: Some("[major] src/lib.rs:42 — missing error path".to_owned()),
                    },
                }),
            },
            ExpediterProposal {
                fingerprint: "fp-pr-dec".to_owned(),
                run_id: "r-pr-dec".to_owned(),
                identifier: "SYN-PR".to_owned(),
                target_id: "demo".to_owned(),
                pr_url: Some("https://github.com/example/demo/pull/42".to_owned()),
                drive_state: ThreadDriveState::NeedsOwner,
                action: ExpediterActionKind::EmitActionBrief,
                reason: "SYN-PR owner brief (10m): owner decision required".to_owned(),
                proposed_at: 1_800_000_000,
                owner_brief: Some(OwnerBriefEvidence {
                    attempt: 1,
                    assigned_worker: None,
                    tracked_head: Some(pr_head),
                    question_evidence: PendingQuestionEvidence::None,
                    kind: OwnerBriefKind::OwnerDecision {
                        summary: Some(
                            "owner requested changes and automatic revision is disabled for this target"
                                .to_owned(),
                        ),
                    },
                }),
            },
        ];
        let mut rev_sched = sched;
        let rev_proj_val = serde_json::to_value(brief_exp.to_status_projection()).unwrap();
        let rev_proj_str = rev_proj_val.to_string();
        assert!(!rev_proj_str.contains("owner reply eligible"));
        assert!(!rev_proj_str.contains("owner decision required"));
        assert!(rev_proj_str.contains("prior owner-decision notice"));
        rev_sched.expediter = Some(rev_proj_val);
        let rev_html = render_self_correction_and_schedule(
            &[],
            None,
            None,
            None,
            None,
            Some(&rev_sched),
            &[],
            false,
        )
        .into_string();
        assert!(rev_html.contains("question evidence unavailable"));
        assert!(rev_html.contains("prior independent review finding (changes)"));
        assert!(rev_html.contains("prior owner-decision notice"));
        assert!(rev_html.contains("cccccccccccc"));
        assert!(!rev_html.contains("owner reply eligible"));
        assert!(!rev_html.contains("owner decision required"));

        // Even when given raw unprojected durable `ExpediterState` JSON directly,
        // Health still renders `OwnerDecision` explicitly historical without live wording.
        rev_sched.expediter = Some(serde_json::to_value(&brief_exp).unwrap());
        let raw_rev_html = render_self_correction_and_schedule(
            &[],
            None,
            None,
            None,
            None,
            Some(&rev_sched),
            &[],
            false,
        )
        .into_string();
        assert!(raw_rev_html.contains("historical proposal"));
        assert!(raw_rev_html.contains("prior owner-decision notice"));
        assert!(!raw_rev_html.contains("owner reply eligible"));
        assert!(!raw_rev_html.contains("owner decision required"));
    }
}
