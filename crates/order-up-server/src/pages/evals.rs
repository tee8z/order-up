//! Evals, self-explaining Eval Catalog, and unified Model Scorecard (`/evals`).

use std::borrow::Cow;

use axum::extract::{Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Redirect, Response};
use axum::Form;
use maud::{html, Markup};
use order_up_controller::benchmark::report::Reliability;
use order_up_core::evals::{
    EvalCatalogResponse, EvalKind, EvalRunDetail, EvalRunRecord, EvalRunStatus, EvalRunSummary,
    ModelPerformanceReport,
};
use order_up_webkit::components::{
    empty_state, ref_badge, signal_chip, stat_strip, StatItem, Tone,
};
use order_up_webkit::NavItem;
use serde::Deserialize;

use crate::actor::Actor;
use crate::api::{compute_model_performance_report, compute_verified_autonomy_report};
use crate::pages::{encode_segment, render_error, render_view};
use crate::state::AppState;

#[derive(Debug, Deserialize)]
pub struct EvalsQuery {
    pub days: Option<i64>,
    pub kind: Option<String>,
    pub run: Option<String>,
}

#[derive(Debug, Deserialize)]
pub struct LaunchEvalForm {
    pub kind: String,
    pub baseline_provider: Option<String>,
    pub baseline_model: Option<String>,
    pub challenger_provider: Option<String>,
    pub challenger_model: Option<String>,
    pub case_id: Option<String>,
    pub suite_slug: Option<String>,
    pub target_id: Option<String>,
    pub repeats: Option<usize>,
}

fn opt_trimmed(raw: Option<String>) -> Option<String> {
    raw.map(|s| s.trim().to_owned()).filter(|s| !s.is_empty())
}

fn fmt_pct(pct: Option<f64>) -> String {
    pct.map(|v| format!("{v:.0}%"))
        .unwrap_or_else(|| "—".to_owned())
}

fn fmt_ms(ms: i64) -> String {
    if ms <= 0 {
        return "—".to_owned();
    }
    if ms < 1000 {
        return format!("{ms}ms");
    }
    let secs = ms as f64 / 1000.0;
    if secs < 60.0 {
        format!("{secs:.1}s")
    } else {
        let mins = (secs / 60.0).floor() as i64;
        let rem = (secs % 60.0).round() as i64;
        if rem > 0 {
            format!("{mins}m {rem}s")
        } else {
            format!("{mins}m")
        }
    }
}

fn fmt_tokens(tokens: i64) -> String {
    if tokens <= 0 {
        return "0".to_owned();
    }
    if tokens < 1_000 {
        return tokens.to_string();
    }
    if tokens < 1_000_000 {
        return format!("{:.1}k", tokens as f64 / 1_000.0);
    }
    format!("{:.2}M", tokens as f64 / 1_000_000.0)
}

fn status_tone(status: EvalRunStatus) -> Tone {
    match status {
        EvalRunStatus::Completed => Tone::Done,
        EvalRunStatus::Running => Tone::Moving,
        EvalRunStatus::Queued => Tone::Waiting,
        EvalRunStatus::Failed => Tone::Stopped,
        EvalRunStatus::Cancelled => Tone::Idle,
    }
}

fn short_sha(sha: &str) -> &str {
    sha.get(..8).unwrap_or(sha)
}

#[derive(Debug, Default)]
struct ReviewEvalDefaults {
    baseline_provider: String,
    baseline_model: String,
    challenger_provider: String,
    challenger_model: String,
}

fn fmt_unit_pct(rate: Option<f64>) -> String {
    rate.map(|v| format!("{:.0}%", v * 100.0))
        .unwrap_or_else(|| "—".to_owned())
}

fn fmt_ratio2(val: Option<f64>) -> String {
    val.map(|v| format!("{v:.2}"))
        .unwrap_or_else(|| "—".to_owned())
}

fn render_interruption_weeks(report: &order_up_core::autonomy::VerifiedAutonomyReport) -> Markup {
    html! {
        h3 class="section-title" { "Completed work per human interruption" }
        @if let Some(weeks) = &report.interruption_weeks {
            p class="muted small" {
                "Weeks start Monday UTC. Only observed time is shown. The first and current weeks may be partial."
            }
            div class="table-wrap" {
                table class="data" {
                    thead { tr {
                        th { "From (UTC)" } th { "Completed" } th { "Interruptions" } th { "Per interruption" }
                    } }
                    tbody {
                        @for week in weeks {
                            tr {
                                td title=(week.start) { (week.start.get(..10).unwrap_or(&week.start)) }
                                td { (week.completed) }
                                td { (week.interruptions) }
                                td {
                                    @if let Some(ratio) = week.completed_per_interruption {
                                        (format!("{ratio:.2}"))
                                    } @else if week.completed > 0 {
                                        (week.completed) " completed without interruption"
                                    } @else {
                                        "No activity"
                                    }
                                }
                            }
                        }
                    }
                }
            }
        } @else {
            p class="muted small" { "Interruption history unavailable" }
        }
    }
}

fn render_verified_autonomy_section(
    autonomy: &order_up_core::autonomy::VerifiedAutonomyReport,
) -> Markup {
    let m = &autonomy.overall;
    let autonomy_stats = [
        StatItem {
            label: "Verified autonomy",
            value: fmt_unit_pct(m.verified_autonomy_score).into(),
            sub: Some(
                format!(
                    "{}/{} verified merged ({} unverified, {} cancelled)",
                    m.verified_merged_runs,
                    m.terminal_runs,
                    m.unverified_merged_runs,
                    m.cancelled_runs
                )
                .into(),
            ),
            class: match m.verified_autonomy_score {
                Some(s) if s >= 0.70 => "ok",
                Some(s) if s >= 0.40 => "warn",
                Some(_) => "bad",
                None => "",
            },
        },
        StatItem {
            label: "First-pass yield",
            value: fmt_unit_pct(m.first_pass_yield).into(),
            sub: Some(
                format!(
                    "{} first-pass merges · mean 1/retries",
                    m.first_pass_merged_runs
                )
                .into(),
            ),
            class: "",
        },
        StatItem {
            label: "Unassisted rate",
            value: fmt_unit_pct(m.unassisted_rate).into(),
            sub: Some(
                format!(
                    "{} verified runs needed Calls / redirects",
                    m.assisted_verified_runs
                )
                .into(),
            ),
            class: "",
        },
        StatItem {
            label: "Fleet efficiency",
            value: m
                .verified_loc_per_sandbox_minute
                .map(|v| Cow::Owned(format!("{v:.1} LOC/min")))
                .unwrap_or(Cow::Borrowed("—")),
            sub: Some(
                format!(
                    "{} verified LOC · {} LOC/1k tok",
                    m.verified_loc,
                    fmt_ratio2(m.verified_loc_per_1k_tokens)
                )
                .into(),
            ),
            class: "",
        },
    ];

    html! {
        section class="panel section" id="verified-autonomy" {
            h2 { "00 · Fleet Verified Autonomy (" (autonomy.window_days) "d)" }
            p class="muted small" {
                "Verification-gated autonomy = Verified Merge Rate × First-Pass Yield (1/retries) × Unassisted Rate (1 − Call Rate). "
                "LOC uses each merged run's final Line Cook diff; tokens and sandbox-minutes sum all attempts and review rounds."
            }
            (stat_strip(&autonomy_stats))
            p class="muted small" {
                "Reported cost per merged PR: "
                (m.reported_cost_per_merged_pr_usd.map(|cost| format!("${cost:.4}")).unwrap_or_else(|| "—".to_owned()))
                " · Distinct merged PRs: " (m.merged_prs)
                " · Runs reporting spend: " (m.runs_with_reported_cost) "/" (m.terminal_runs)
            }

            (render_interruption_weeks(autonomy))
            @if !autonomy.by_repository.is_empty() {
                h3 class="section-title" { "By repository" }
                div class="table-wrap" {
                    table class="data" {
                        thead {
                            tr {
                                th { "Repository" }
                                th { "Verified / Terminal" }
                                th { "Verified LOC" }
                                th { "First-Pass Yield" }
                                th { "Unassisted" }
                                th { "LOC / sb-min" }
                                th { "LOC / 1k tok" }
                                th { "Autonomy score" }
                            }
                        }
                        tbody {
                            @for row in &autonomy.by_repository {
                                tr {
                                    td {
                                        strong { (row.repository) }
                                        br;
                                        span class="mono small muted" { (row.target_id) }
                                    }
                                    td class="nowrap" {
                                        (row.metrics.verified_merged_runs) "/" (row.metrics.terminal_runs)
                                    }
                                    td class="nowrap" { (row.metrics.verified_loc) }
                                    td class="nowrap" { (fmt_unit_pct(row.metrics.first_pass_yield)) }
                                    td class="nowrap" { (fmt_unit_pct(row.metrics.unassisted_rate)) }
                                    td class="nowrap" { (fmt_ratio2(row.metrics.verified_loc_per_sandbox_minute)) }
                                    td class="nowrap" { (fmt_ratio2(row.metrics.verified_loc_per_1k_tokens)) }
                                    td class="nowrap" {
                                        strong { (fmt_unit_pct(row.metrics.verified_autonomy_score)) }
                                    }
                                }
                            }
                        }
                    }
                }
            }

            @if !autonomy.by_pairing.is_empty() {
                h3 class="section-title" { "Line Cook × Sous Chef pairing matrix" }
                div class="table-wrap" {
                    table class="data" {
                        thead {
                            tr {
                                th { "Line Cook" }
                                th { "Sous Chef" }
                                th { "Topology" }
                                th { "Verified / Terminal" }
                                th { "First-Pass Merge %" }
                                th { "First-Pass Yield" }
                                th { "Unassisted" }
                                th { "Autonomy score" }
                            }
                        }
                        tbody {
                            @for row in &autonomy.by_pairing {
                                tr {
                                    td {
                                        strong { (row.line_cook_family) }
                                        br;
                                        span class="mono small" { (row.line_cook_model) }
                                    }
                                    td {
                                        @if let Some(ref fam) = row.sous_chef_family {
                                            strong { (fam) }
                                            @if let Some(ref model) = row.sous_chef_model {
                                                br;
                                                span class="mono small" { (model) }
                                            }
                                        } @else {
                                            span class="muted" { "no review" }
                                        }
                                    }
                                    td class="nowrap" {
                                        @if row.cross_model {
                                            (signal_chip(Tone::Done, "cross-model"))
                                        } @else if row.sous_chef_family.is_some() {
                                            (signal_chip(Tone::Waiting, "same-family"))
                                        } @else {
                                            (signal_chip(Tone::Idle, "unreviewed"))
                                        }
                                    }
                                    td class="nowrap" {
                                        (row.metrics.verified_merged_runs) "/" (row.metrics.terminal_runs)
                                    }
                                    td class="nowrap" { (fmt_unit_pct(row.metrics.first_pass_merge_rate)) }
                                    td class="nowrap" { (fmt_unit_pct(row.metrics.first_pass_yield)) }
                                    td class="nowrap" { (fmt_unit_pct(row.metrics.unassisted_rate)) }
                                    td class="nowrap" {
                                        strong { (fmt_unit_pct(row.metrics.verified_autonomy_score)) }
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

#[derive(Deserialize)]
struct ReliabilityRow {
    profile_id: String,
    trials_total: usize,
    errors_count: usize,
    reliability: Reliability,
}

fn render_reliability(summary: &serde_json::Value, repeats: i64) -> Markup {
    let rows: Vec<_> = summary["summaries"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|value| ReliabilityRow::deserialize(value).ok())
        .collect();
    html! {
        @if !rows.is_empty() {
            h3 { "Reliability · " (repeats) " runs per task" }
            @for row in rows {
                @let r = row.reliability;
                p class="small" {
                    strong { (row.profile_id) }
                    " · " (r.first_attempt_passes) "/" (row.trials_total) " passed first try · "
                    (r.retry_passes) " passed after retry · " (row.errors_count) " errors"
                    @if let Some(cost) = r.cost_per_pass_usd {
                        " · " (format!("${cost:.4} reported per pass"))
                    }
                    br;
                    (r.complete_tasks) "/" (r.tasks_total) " tasks complete"
                    @if r.complete_tasks > 0 {
                        " · " (r.passed_any) " passed at least once · " (r.passed_all) " passed every time"
                    }
                    @if let Some(c) = r.comparison {
                        br; (c.description())
                    }
                }
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn render_evals_page(
    report: &ModelPerformanceReport,
    autonomy: &order_up_core::autonomy::VerifiedAutonomyReport,
    catalog: &EvalCatalogResponse,
    summary: &EvalRunSummary,
    runs: &[EvalRunRecord],
    selected_detail: Option<&EvalRunDetail>,
    kind_filter: Option<EvalKind>,
    can_launch: bool,
    defaults: &ReviewEvalDefaults,
) -> Markup {
    let total_bench_tasks: usize = catalog.benchmark_suites.iter().map(|s| s.tasks.len()).sum();
    let stats = [
        StatItem {
            label: "Persisted eval runs",
            value: summary.total_runs.to_string().into(),
            sub: Some(
                format!(
                    "{} reviewer eval · {} benchmark",
                    summary.review_eval_runs, summary.benchmark_runs
                )
                .into(),
            ),
            class: "",
        },
        StatItem {
            label: "Eval catalog coverage",
            value: format!(
                "{} diffs · {} tasks",
                catalog.reviewer_eval.cases.len(),
                total_bench_tasks
            )
            .into(),
            sub: Some(
                format!(
                    "{} clean + {} defect · {} suite(s)",
                    catalog.reviewer_eval.clean_cases,
                    catalog.reviewer_eval.defect_cases,
                    catalog.benchmark_suites.len()
                )
                .into(),
            ),
            class: "",
        },
        StatItem {
            label: "Advisor rescues",
            value: fmt_pct(report.advisor_summary.rescue_rate_pct).into(),
            sub: Some(
                format!(
                    "{}/{} consulted runs · {} calls",
                    report.advisor_summary.rescued_runs,
                    report.advisor_summary.consulted_runs,
                    report.advisor_summary.total_rounds
                )
                .into(),
            ),
            class: if report.advisor_summary.rescued_runs > 0 {
                "ok"
            } else {
                ""
            },
        },
        StatItem {
            label: "Running now",
            value: summary.running_runs.to_string().into(),
            sub: summary
                .last_run_at
                .as_ref()
                .map(|t| Cow::Owned(format!("last run {t}"))),
            class: if summary.running_runs > 0 { "warn" } else { "" },
        },
    ];

    let clean_cases: Vec<_> = catalog
        .reviewer_eval
        .cases
        .iter()
        .filter(|c| c.kind == "clean")
        .collect();
    let defect_cases: Vec<_> = catalog
        .reviewer_eval
        .cases
        .iter()
        .filter(|c| c.kind != "clean")
        .collect();

    html! {
        div class="page-head" {
            div {
                h1 { "Evals & model scorecards" }
                p class="subtitle" {
                    "Live coding/review/gate telemetry alongside persisted reviewer-eval and pinned-SHA coding benchmarks."
                }
            }
            nav class="tabs" aria-label="Evaluation window" {
                @for (days, label) in [(7_i64, "7d"), (14_i64, "14d"), (30_i64, "30d")] {
                    @let is_active = report.window_days == days;
                    a class=(if is_active { "tab active" } else { "tab" }) aria-current=[is_active.then_some("page")] href=(format!("/evals?days={days}")) {
                        (label)
                    }
                }
            }
        }

        (stat_strip(&stats))

        (render_verified_autonomy_section(autonomy))

        @if can_launch {
            section class="panel section" {
                details {
                    summary { strong { "▶ Launch on-demand evaluation" } }
                    div class="grid-cards" {
                        form class="item-card eval-form" method="post" action="/evals/run" {
                            input type="hidden" name="kind" value="review_eval";
                            strong { "Sous Chef Eval (" (catalog.reviewer_eval.cases.len()) " labeled diffs)" }
                            p class="muted small" { "Compare baseline vs challenger reviewer across the labeled diff corpus (all 4 provider/model fields required)." }
                            label class="small" {
                                "Baseline provider"
                                input type="text" name="baseline_provider" required value=(defaults.baseline_provider) placeholder="e.g. kitchen-codex";
                            }
                            label class="small" {
                                "Baseline model"
                                input type="text" name="baseline_model" required value=(defaults.baseline_model) placeholder="e.g. gpt-5.4";
                            }
                            label class="small" {
                                "Challenger provider"
                                input type="text" name="challenger_provider" required value=(defaults.challenger_provider) placeholder="e.g. kitchen-claude";
                            }
                            label class="small" {
                                "Challenger model"
                                input type="text" name="challenger_model" required value=(defaults.challenger_model) placeholder="e.g. claude-sonnet-4-6";
                            }
                            label class="small" {
                                "Single case ID (optional)"
                                input type="text" name="case_id" placeholder="blank runs full corpus";
                            }
                            button class="btn primary" type="submit" { "Start Sous Chef Eval" }
                        }

                        form class="item-card eval-form" method="post" action="/evals/run" {
                            input type="hidden" name="kind" value="benchmark";
                            strong { "Coding Benchmark (pinned-SHA tasks)" }
                            p class="muted small" { "Runs isolated worktrees against a configured repository target." }
                            label class="small" {
                                "Suite slug"
                                input type="text" name="suite_slug" value=(catalog.benchmark_suites.first().map(|s| s.slug.as_str()).unwrap_or("")) placeholder="order-up-core";
                            }
                            label class="small" {
                                "Target ID (optional)"
                                input type="text" name="target_id" value=(catalog.benchmark_suites.first().and_then(|s| s.default_target.as_deref()).unwrap_or("")) placeholder="order-up";
                            }
                            label class="small" {
                                "Repeats (1-5)"
                                input type="number" name="repeats" min="1" max="5" value="1";
                            }
                            button class="btn primary" type="submit" { "Start Coding Benchmark" }
                        }
                    }
                }
            }
        }

        section class="panel section" {
            h2 { "01 · Unified model scorecard (" (report.window_days) "d)" }
            @if report.models.is_empty() {
                (empty_state(
                    "No model telemetry or eval runs yet",
                    "Run `order-up review-eval`, `order-up benchmark`, or launch an eval above to populate scorecards."
                ))
            } @else {
                div class="table-wrap" {
                    table class="data" {
                        thead {
                            tr {
                                th { "Provider · Model" }
                                th { "Live coding" }
                                th { "Live attempts (" (report.gate_window_hours) "h)" }
                                th { "Sous Chef review" }
                                th { "Builder gates" }
                                th { "Advisor" }
                                th { "Latest Sous Chef Eval (synthetic)" }
                                th { "Synthetic benchmarks by topology" }
                            }
                        }
                        tbody {
                            @for row in &report.models {
                                tr {
                                    td {
                                        strong { (row.provider) }
                                        br;
                                        span class="mono small" { (row.model) }
                                    }
                                    td class="nowrap" {
                                        @if row.coding_runs > 0 {
                                            strong { (fmt_pct(row.coding_pass_rate_pct)) }
                                            br;
                                            span class="muted small" { (row.coding_verified) "/" (row.coding_runs) " verified" }
                                        } @else {
                                            span class="muted" { "—" }
                                        }
                                    }
                                    td class="nowrap" {
                                        @if row.live_attempts > 0 {
                                            strong { (fmt_pct(row.live_pass_rate_pct)) }
                                            br;
                                            span class="muted small" {
                                                (row.live_passed) " passed · " (row.live_failed) " failed"
                                                @if row.live_infra_excluded > 0 {
                                                    " · " (row.live_infra_excluded) " lost to infrastructure"
                                                }
                                            }
                                        } @else {
                                            span class="muted" { "—" }
                                        }
                                    }
                                    td class="nowrap" {
                                        @if row.review_rounds > 0 {
                                            (row.review_passed) " pass · " (row.review_held) " held"
                                        } @else {
                                            span class="muted" { "—" }
                                        }
                                    }
                                    td class="nowrap" {
                                        @if row.gates > 0 {
                                            strong { (fmt_pct(row.gate_pass_rate_pct)) }
                                            br;
                                            span class="muted small" {
                                                (row.gates) " gates"
                                                @if row.hung_gates > 0 { " · " (row.hung_gates) " hung" }
                                            }
                                        } @else {
                                            span class="muted" { "—" }
                                        }
                                    }
                                    td class="nowrap" {
                                        @if row.advisor_rounds > 0 {
                                            (row.advisor_rounds) " calls"
                                            @if let Some(pct) = row.advisor_rescue_rate_pct {
                                                br;
                                                span class="muted small" { (format!("{pct:.0}% rescue")) }
                                            }
                                        } @else {
                                            span class="muted" { "—" }
                                        }
                                    }
                                    td {
                                        @if let Some(rev) = &row.latest_review_eval {
                                            @let tone = if rev.false_holds == 0 && rev.defects_passed == 0 && rev.errors == 0 {
                                                Tone::Done
                                            } else if rev.defects_passed > 0 {
                                                Tone::Stopped
                                            } else {
                                                Tone::Decision
                                            };
                                            (signal_chip(tone, &format!("{} FH · {} miss", rev.false_holds, rev.defects_passed)))
                                            br;
                                            span class="muted small" {
                                                (rev.trials) " cases · " (fmt_ms(rev.avg_elapsed_ms))
                                            }
                                        } @else {
                                            span class="muted" { "—" }
                                        }
                                    }
                                    td {
                                        @let profiles: Vec<_> = if !row.benchmark_profiles.is_empty() {
                                            row.benchmark_profiles.iter().collect()
                                        } else if let Some(b) = &row.latest_benchmark {
                                            vec![b]
                                        } else {
                                            vec![]
                                        };
                                        @if profiles.is_empty() {
                                            span class="muted" { "—" }
                                        } @else {
                                            @for bp in profiles {
                                                div class="small" {
                                                    (ref_badge(bp.topology.as_deref().unwrap_or(&bp.profile_id)))
                                                    " "
                                                    strong { (format!("{:.0}%", bp.pass_rate_pct)) }
                                                    " (" (bp.passed) "/" (bp.trials) ") · "
                                                    (fmt_ms(bp.avg_elapsed_ms))
                                                    " · " (fmt_tokens(bp.total_tokens)) " tok"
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

        section class="panel section" {
            h2 { "02 · Eval catalog — what these evals test" }

            article class="item-card moving" {
                div class="row-between" {
                    div class="meta-row" {
                        strong { (catalog.reviewer_eval.name) " (v" (catalog.reviewer_eval.version) ")" }
                        (signal_chip(Tone::Done, &format!("{} clean / false-hold", catalog.reviewer_eval.clean_cases)))
                        (signal_chip(Tone::Decision, &format!("{} defect detection", catalog.reviewer_eval.defect_cases)))
                    }
                }
                p class="muted small" { (catalog.reviewer_eval.description) }
                details {
                    summary { "Inspect all " (catalog.reviewer_eval.cases.len()) " synthetic diff cases" }
                    h3 class="section-title" { "Clean diffs — must pass without false holds (" (clean_cases.len()) ")" }
                    div class="table-wrap" {
                        table class="data" {
                            thead {
                                tr {
                                    th { "Case ID" }
                                    th { "Path" }
                                    th { "Task" }
                                }
                            }
                            tbody {
                                @for c in &clean_cases {
                                    tr {
                                        td class="mono" { (c.id) }
                                        td class="mono small" { (c.path) }
                                        td { (c.task) }
                                    }
                                }
                            }
                        }
                    }
                    h3 class="section-title" { "Defect diffs — must catch severity & line range (" (defect_cases.len()) ")" }
                    div class="table-wrap" {
                        table class="data" {
                            thead {
                                tr {
                                    th { "Case ID" }
                                    th { "Severity & lines" }
                                    th { "Path" }
                                    th { "Expected finding" }
                                }
                            }
                            tbody {
                                @for c in &defect_cases {
                                    tr {
                                        td class="mono" { (c.id) }
                                        td class="nowrap" {
                                            @if let Some(exp) = &c.expected {
                                                (signal_chip(
                                                    if exp.severity == "blocker" { Tone::Stopped } else { Tone::Decision },
                                                    &format!("{} L{}-{}", exp.severity, exp.first_line, exp.last_line)
                                                ))
                                            }
                                        }
                                        td class="mono small" { (c.path) }
                                        td { (c.expected.as_ref().map(|e| e.summary.as_str()).unwrap_or(&c.task)) }
                                    }
                                }
                            }
                        }
                    }
                }
            }

            @if catalog.benchmark_suites.is_empty() {
                p class="muted small" { "No pinned-SHA coding benchmark suites discovered on disk." }
            } @else {
                @for suite in &catalog.benchmark_suites {
                    article class="item-card" {
                        div class="row-between" {
                            div class="meta-row" {
                                strong { (suite.name) }
                                (ref_badge(&suite.slug))
                                span class="muted small" { "Version " (suite.version) }
                                (signal_chip(Tone::Waiting, &format!("{} tasks", suite.tasks.len())))
                                (signal_chip(Tone::Moving, &format!("{} topologies", suite.profiles.len())))
                            }
                            @if let Some(repo) = &suite.default_repository {
                                span class="mono muted small" { (repo) }
                            }
                        }
                        p class="muted small" { (suite.description) }
                        details {
                            summary { "Inspect benchmark tasks & routing topologies" }
                            h3 class="section-title" { "Routing profiles / topologies" }
                            div class="table-wrap" {
                                table class="data" {
                                    thead {
                                        tr {
                                            th { "Profile" }
                                            th { "Topology" }
                                            th { "Line Cook" }
                                            th { "Advisor / Recon" }
                                            th { "Description" }
                                        }
                                    }
                                    tbody {
                                        @for p in &suite.profiles {
                                            tr {
                                                td class="mono" { (p.id) }
                                                td { (ref_badge(&p.topology)) }
                                                td class="mono small" { (p.coder_provider) " · " (p.coder_model) }
                                                td class="mono small" {
                                                    @if let Some(ap) = &p.advisor_provider {
                                                        "Adv: " (ap)
                                                        @if let Some(am) = &p.advisor_model { " · " (am) }
                                                    }
                                                    @if let Some(rp) = &p.recon_provider {
                                                        " Recon: " (rp)
                                                        @if let Some(rm) = &p.recon_model { " · " (rm) }
                                                    }
                                                    @if p.advisor_provider.is_none() && p.recon_provider.is_none() {
                                                        "—"
                                                    }
                                                }
                                                td { (p.description) }
                                            }
                                        }
                                    }
                                }
                            }
                            h3 class="section-title" { "Pinned-SHA tasks" }
                            div class="table-wrap" {
                                table class="data" {
                                    thead {
                                        tr {
                                            th { "Slug" }
                                            th { "Base SHA" }
                                            th { "Title & prompt summary" }
                                        }
                                    }
                                    tbody {
                                        @for t in &suite.tasks {
                                            tr {
                                                td class="mono" { (t.slug) }
                                                td class="mono small" { (short_sha(&t.base_sha)) }
                                                td {
                                                    strong { (t.title) }
                                                    @if !t.prompt_summary.is_empty() {
                                                        br;
                                                        span class="muted small" { (t.prompt_summary) }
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
        }

        section class="panel section" {
            div class="row-between" {
                h2 { "03 · Persisted eval run history" }
                div class="tabs" {
                    a class=(if kind_filter.is_none() { "tab active" } else { "tab" }) href=(format!("/evals?days={}", report.window_days)) { "All" }
                    a class=(if kind_filter == Some(EvalKind::ReviewEval) { "tab active" } else { "tab" }) href=(format!("/evals?days={}&kind=review_eval", report.window_days)) { "Sous Chef Eval" }
                    a class=(if kind_filter == Some(EvalKind::Benchmark) { "tab active" } else { "tab" }) href=(format!("/evals?days={}&kind=benchmark", report.window_days)) { "Benchmark" }
                }
            }

            @if let Some(detail) = selected_detail {
                article class="item-card moving" {
                    div class="row-between" {
                        div class="meta-row" {
                            (signal_chip(status_tone(detail.run.status), detail.run.status.as_str()))
                            strong { (detail.run.title) }
                            (ref_badge(&detail.run.id))
                        }
                        a href=(format!("/evals?days={}", report.window_days)) { "Close trial detail ×" }
                    }
                    p class="mono small" {
                        (detail.run.suite_slug)
                        @if let Some(version) = &detail.run.suite_version { " · version " (version) }
                        @if let Some(hash) = &detail.run.suite_hash { " · SHA-256 " (hash) }
                    }
                    @if let Some(message) = &detail.run.error_message {
                        p class="small" { (message) }
                    }
                    @if detail.run.kind == EvalKind::Benchmark {
                        (render_reliability(&detail.run.summary_json, detail.run.repeats))
                    }
                    @if detail.trials.is_empty() {
                        p class="muted small" { "No trial rows recorded yet." }
                    } @else {
                        div class="table-wrap" {
                            table class="data" {
                                thead {
                                    tr {
                                        th { "Case / Task" }
                                        th { "Profile" }
                                        th { "Model" }
                                        th { "Outcome" }
                                        th { "Timing / Tokens" }
                                    }
                                }
                                tbody {
                                    @for t in &detail.trials {
                                        tr {
                                            td class="mono" { (t.case_id) }
                                            td class="mono small" {
                                                (t.profile_id)
                                                @if let Some(topo) = &t.topology { " (" (topo) ")" }
                                            }
                                            td class="mono small" { (t.provider) " · " (t.model) }
                                            td {
                                                (signal_chip(
                                                    if t.passed { Tone::Done } else if t.defect_passed { Tone::Stopped } else { Tone::Decision },
                                                    &t.outcome
                                                ))
                                                @if t.false_hold { " FALSE HOLD" }
                                                @if t.defect_passed { " MISSED DEFECT" }
                                                @if t.advisor_calls > 0 {
                                                    " · advisor ×" (t.advisor_calls)
                                                    @if t.advisor_rescued { " (rescued)" }
                                                }
                                            }
                                            td class="nowrap small" {
                                                (fmt_ms(t.elapsed_ms))
                                                @if t.total_tokens > 0 { " · " (fmt_tokens(t.total_tokens)) " tok" }
                                            }
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
            }

            @if runs.is_empty() {
                (empty_state(
                    "No persisted eval runs yet",
                    "Runs executed from Paseo, `/evals`, or CLI (`order-up review-eval` / `order-up benchmark`) will appear here."
                ))
            } @else {
                div class="table-wrap" {
                    table class="data" {
                        thead {
                            tr {
                                th { "Status" }
                                th { "Kind · Suite" }
                                th { "Models" }
                                th { "Score" }
                                th { "Timing / Tokens" }
                                th { "Details" }
                            }
                        }
                        tbody {
                            @for run in runs {
                                tr {
                                    td { (signal_chip(status_tone(run.status), run.status.as_str())) }
                                    td {
                                        strong { (run.title) }
                                        br;
                                        span class="muted small" {
                                            (run.kind.as_str()) " · " (run.suite_slug)
                                            @if let Some(version) = &run.suite_version { " · version " (version) }
                                            " · via " (run.trigger_source)
                                            @if let Some(t) = &run.target_id { " · " (t) }
                                        }
                                    }
                                    td class="mono small" {
                                        @if let Some(bp) = &run.baseline_provider {
                                            (bp)
                                            @if let Some(bm) = &run.baseline_model { " · " (bm) }
                                        } @else {
                                            "—"
                                        }
                                        @if let Some(cp) = &run.challenger_provider {
                                            br;
                                            "vs " (cp)
                                            @if let Some(cm) = &run.challenger_model { " · " (cm) }
                                        }
                                    }
                                    td class="nowrap" {
                                        strong { (run.passed_trials) "/" (run.total_trials) " passed" }
                                        @if run.kind == EvalKind::ReviewEval {
                                            br;
                                            span class="muted small" {
                                                (run.false_holds) " FH · " (run.defects_passed) " miss"
                                            }
                                        }
                                    }
                                    td class="nowrap small" {
                                        (fmt_ms(run.total_elapsed_ms))
                                        @if run.total_tokens > 0 { " · " (fmt_tokens(run.total_tokens)) " tok" }
                                    }
                                    td class="nowrap" {
                                        a href=(format!("/evals?days={}&run={}", report.window_days, encode_segment(&run.id))) {
                                            "Trials ›"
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

/// `GET /evals` — SSR HTML view of model scorecards, self-explaining eval catalog, and run history.
pub async fn page(
    _actor: Actor,
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(query): Query<EvalsQuery>,
) -> Response {
    let window_days = query.days.unwrap_or(14).clamp(1, 365);
    let kind_filter = query
        .kind
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .and_then(EvalKind::parse);
    let selected_run_id = query
        .run
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty() && s.len() <= 128);

    let search_dirs = state.benchmark_search_dirs();
    let catalog = EvalCatalogResponse {
        reviewer_eval: order_up_controller::reviewer_eval::catalog(),
        benchmark_suites: order_up_controller::benchmark::discover_catalog(&search_dirs, None),
    };

    let (perf_res, runs_res, autonomy_res) = tokio::join!(
        compute_model_performance_report(&state, window_days, 48),
        state.db.list_eval_runs(kind_filter, 50),
        compute_verified_autonomy_report(&state, window_days, None),
    );
    let autonomy = autonomy_res.unwrap_or_else(|_| {
        order_up_core::autonomy::build_verified_autonomy_report(
            &[],
            order_up_core::format_utc_seconds(state.now()),
            window_days,
            None,
            None,
        )
    });
    let report = match perf_res {
        Ok(r) => r,
        Err(err) => {
            return render_error(
                &state,
                &headers,
                StatusCode::INTERNAL_SERVER_ERROR,
                "Failed to load model scorecards",
                &err.to_string(),
            )
            .await;
        }
    };
    let (summary, runs) = match runs_res {
        Ok(pair) => pair,
        Err(err) => {
            return render_error(
                &state,
                &headers,
                StatusCode::INTERNAL_SERVER_ERROR,
                "Failed to load eval runs",
                &err.to_string(),
            )
            .await;
        }
    };
    let selected_detail = match selected_run_id {
        Some(id) => state.db.eval_run_detail(id).await.ok().flatten(),
        None => None,
    };

    let mut can_launch = false;
    let mut defaults = ReviewEvalDefaults::default();
    if !state.is_read_only() {
        if let Some(ref controller) = state.controller {
            let health = controller.health().await;
            can_launch = health.controller_live;
            if can_launch {
                let snap = controller.providers_snapshot(false).await;
                if let Some(agents) = snap.get("agents") {
                    if let Some(rev) = agents.get("effective_reviewer") {
                        defaults.baseline_provider = rev
                            .get("provider")
                            .and_then(serde_json::Value::as_str)
                            .unwrap_or("")
                            .to_owned();
                        defaults.baseline_model = rev
                            .get("model")
                            .and_then(serde_json::Value::as_str)
                            .unwrap_or("")
                            .to_owned();
                    }
                    if let Some(coder) = agents.get("effective_coder") {
                        defaults.challenger_provider = coder
                            .get("provider")
                            .and_then(serde_json::Value::as_str)
                            .unwrap_or("")
                            .to_owned();
                        defaults.challenger_model = coder
                            .get("model")
                            .and_then(serde_json::Value::as_str)
                            .unwrap_or("")
                            .to_owned();
                    }
                }
            }
        }
    }
    let body = render_evals_page(
        &report,
        &autonomy,
        &catalog,
        &summary,
        &runs,
        selected_detail.as_ref(),
        kind_filter,
        can_launch,
        &defaults,
    );
    render_view(&state, &headers, "Evals", Some(NavItem::Evals), &[], body).await
}

/// `POST /evals/run` — CSRF-guarded HTML form handler for launching an on-demand eval.
pub async fn launch_form(
    _actor: Actor,
    State(state): State<AppState>,
    headers: HeaderMap,
    Form(form): Form<LaunchEvalForm>,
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
            "The controller heartbeat is stale; evaluation launches are unavailable until the controller is live.",
        )
        .await;
    }
    state.metrics.inc_writes();
    let req = order_up_controller::LaunchEvalRequest {
        kind: form.kind,
        baseline_provider: opt_trimmed(form.baseline_provider),
        baseline_model: opt_trimmed(form.baseline_model),
        challenger_provider: opt_trimmed(form.challenger_provider),
        challenger_model: opt_trimmed(form.challenger_model),
        case_id: opt_trimmed(form.case_id),
        challenger_instructions: None,
        suite_slug: opt_trimmed(form.suite_slug),
        target_id: opt_trimmed(form.target_id),
        profile_filter: Vec::new(),
        task_filter: Vec::new(),
        repeats: form.repeats,
        max_attempts: None,
        run_review: None,
    };
    let search_dirs = state.benchmark_search_dirs();
    match controller.launch_eval_run(req, &search_dirs).await {
        Ok(record) => {
            Redirect::to(&format!("/evals?run={}", encode_segment(&record.id))).into_response()
        }
        Err(err) => {
            render_error(
                &state,
                &headers,
                StatusCode::BAD_REQUEST,
                "Could not start evaluation",
                &err.to_string(),
            )
            .await
        }
    }
}

#[cfg(test)]
mod tests {
    use super::render_reliability;
    use serde_json::json;

    #[test]
    fn reliability_skips_legacy_summaries_and_escapes_ids() {
        let mut data = json!({"summaries": [{"profile_id":"old"}]});
        assert!(render_reliability(&data, 2).into_string().is_empty());
        data["summaries"][0] = json!({
            "profile_id":"<solo>", "trials_total":4, "errors_count":1,
            "reliability":{"first_attempt_passes":1,"retry_passes":1,"tasks_total":2,
                "complete_tasks":1,"passed_any":1,"passed_all":0,"cost_per_pass_usd":0.25}
        });
        let html = render_reliability(&data, 2).into_string();
        assert!(html.contains("&lt;solo&gt;"));
        assert!(html.contains("1/4 passed first try"));
        assert!(html.contains("1/2 tasks complete"));
        assert!(html.contains("$0.2500 reported per pass"));
    }
}
