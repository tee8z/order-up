//! Health readiness (`/ready`) and Prometheus exposition (`/metrics`) handlers.

use std::sync::atomic::Ordering;

use axum::extract::State;
use axum::http::{header, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::Json;
use order_up_core::model::OrderState;
use serde::Serialize;

use crate::actor::Actor;
use crate::state::AppState;

#[derive(Debug, Serialize)]
pub struct ReadyResponse {
    pub ready: bool,
    pub mode: &'static str,
    pub db: &'static str,
    pub forecasts: &'static str,
}

/// Probes the dedicated 1-connection `sole_writer` health pool and readiness flag so
/// saturated read traffic never blocks probes, while shutdown drain or writer failure
/// immediately reports `503 Service Unavailable`.
pub async fn ready(_actor: Actor, State(state): State<AppState>) -> Response {
    let db_ok = state.db.is_ready().await;
    let mode = if state.controller.is_some() {
        "controller"
    } else if state.writer.is_some() {
        "read-write"
    } else {
        "read-only"
    };
    let forecasts_status = match &state.forecasts {
        None => "absent",
        Some(fdb) => {
            if fdb.is_ready().await {
                "ok"
            } else {
                "degraded"
            }
        }
    };
    let payload = ReadyResponse {
        ready: db_ok,
        mode,
        db: if db_ok { "ok" } else { "error" },
        forecasts: forecasts_status,
    };
    let status = if db_ok {
        StatusCode::OK
    } else {
        StatusCode::SERVICE_UNAVAILABLE
    };
    (status, [(header::CACHE_CONTROL, "no-store")], Json(payload)).into_response()
}

/// Prometheus text exposition (`0.0.4`) summarizing server counters, `sole-writer` kernel
/// telemetry, DB readiness, runs, and builder gate.
pub async fn metrics(_actor: Actor, State(state): State<AppState>) -> Response {
    let now_unix = state.now().unix_timestamp() as f64;
    let target_repos = crate::api::target_repository_map(&state);
    let now = state.now();
    let (
        db_ok,
        overview,
        open_orders,
        board,
        lessons_summary,
        usage_summary,
        worktree_hygiene,
        nightly_state,
        phase_summary,
        loop_guard_summary,
        autonomy_report,
        job_obs_totals,
    ) = tokio::join!(
        state.db.is_ready(),
        state.db.runs_overview(now_unix),
        state.db.list_orders(Some(OrderState::Open)),
        state.order_up_board(),
        state.db.summarize_work_lessons(None, false),
        state.db.summarize_session_usage(None),
        state
            .db
            .setting_json(order_up_controller::worktree_hygiene::WORKTREE_HYGIENE_SETTING_KEY),
        state.db.nightly_sweep_state(),
        state.db.summarize_phase_telemetry(None),
        state.db.summarize_loop_guard_events(),
        state.db.verified_autonomy(&target_repos, 30, None, now),
        order_up_db::controller_events::summarize_job_observation_totals(state.db.readers()),
    );
    let (active_runs, needs_call_runs, closed_runs) = match overview {
        Ok(o) => (o.active_count, o.needs_call_count, o.closed_count),
        Err(_) => (0, 0, 0),
    };
    let open_orders_count = open_orders.map_or(0, |o| o.len());
    let lessons_summary = lessons_summary.unwrap_or_default();
    let usage_summary = usage_summary.unwrap_or_default();
    let worktree_hygiene_state =
        order_up_controller::worktree_hygiene::WorktreeHygieneState::from_setting(
            worktree_hygiene.ok().flatten(),
        );
    // Uses `order_up_worktree_*` prefix (distinct from `kitchen_worktree_*` in kitchen.prom)
    // so PromQL `sum(...)` never double-counts across scrape jobs.
    let worktree_metrics =
        order_up_controller::worktree_hygiene::format_prometheus_metrics(&worktree_hygiene_state);
    let nightly_state = nightly_state.unwrap_or_default();
    let phase_summary = phase_summary.unwrap_or_default();
    let loop_guard_summary = loop_guard_summary.unwrap_or_default();
    let nightly_targets_total = nightly_state.targets.len();
    let nightly_targets_failing = nightly_state.failing_targets().len();
    let nightly_failures_total: u64 = nightly_state
        .targets
        .values()
        .map(|t| t.total_failures)
        .sum();
    let review_repeat_rate = if lessons_summary.review_findings > 0 {
        lessons_summary.review_repeat_rate
    } else {
        lessons_summary.repeat_rate
    };

    let reqs = state.metrics.requests_total.load(Ordering::Relaxed);
    let host_rej = state.metrics.rejected_host_total.load(Ordering::Relaxed);
    let method_rej = state.metrics.rejected_method_total.load(Ordering::Relaxed);
    let csrf_rej = state.metrics.rejected_csrf_total.load(Ordering::Relaxed);
    let writes = state.metrics.writes_total.load(Ordering::Relaxed);
    let errs = state.metrics.errors_total.load(Ordering::Relaxed);

    let writer_active = state.metrics.writer_active.load(Ordering::Relaxed).max(0);
    let writer_admitted = state.metrics.writer_admitted_total.load(Ordering::Relaxed);
    let writer_committed = state.metrics.writer_committed_total.load(Ordering::Relaxed);
    let writer_rolled_back = state
        .metrics
        .writer_rolled_back_total
        .load(Ordering::Relaxed);
    let writer_failed = state.metrics.writer_failed_total.load(Ordering::Relaxed);
    let writer_rejected = state.metrics.writer_rejected_total.load(Ordering::Relaxed);
    let writer_reply_lost = state
        .metrics
        .writer_reply_lost_total
        .load(Ordering::Relaxed);
    let writer_duration_secs = (state
        .metrics
        .writer_duration_nanos_total
        .load(Ordering::Relaxed) as f64)
        / 1e9;
    let writer_duration_count = state.metrics.writer_duration_count.load(Ordering::Relaxed);

    let body = format!(
        "# HELP order_up_server_up Whether order-up-server is running.\n\
         # TYPE order_up_server_up gauge\n\
         order_up_server_up 1\n\
         # HELP order_up_db_ready Whether the runs.sqlite3 health probe succeeded.\n\
         # TYPE order_up_db_ready gauge\n\
         order_up_db_ready {}\n\
         # HELP order_up_server_requests_total Total HTTP requests handled.\n\
         # TYPE order_up_server_requests_total counter\n\
         order_up_server_requests_total {reqs}\n\
         # HELP order_up_server_rejected_host_total Requests rejected with 421 Misdirected Request.\n\
         # TYPE order_up_server_rejected_host_total counter\n\
         order_up_server_rejected_host_total {host_rej}\n\
         # HELP order_up_server_rejected_method_total Requests rejected with 405 Method Not Allowed.\n\
         # TYPE order_up_server_rejected_method_total counter\n\
         order_up_server_rejected_method_total {method_rej}\n\
         # HELP order_up_server_rejected_csrf_total Mutating requests rejected by CSRF or local-API write guard (403).\n\
         # TYPE order_up_server_rejected_csrf_total counter\n\
         order_up_server_rejected_csrf_total {csrf_rej}\n\
         # HELP order_up_server_writes_total Total write operations dispatched to sole-writer via HTTP handlers.\n\
         # TYPE order_up_server_writes_total counter\n\
         order_up_server_writes_total {writes}\n\
         # HELP order_up_server_errors_total Internal handler errors.\n\
         # TYPE order_up_server_errors_total counter\n\
         order_up_server_errors_total {errs}\n\
         # HELP order_up_writer_active Writes currently queued or executing on the sole writer.\n\
         # TYPE order_up_writer_active gauge\n\
         order_up_writer_active {writer_active}\n\
         # HELP order_up_writer_admitted_total Total writes admitted to the sole-writer queue.\n\
         # TYPE order_up_writer_admitted_total counter\n\
         order_up_writer_admitted_total {writer_admitted}\n\
         # HELP order_up_writer_outcomes_total Sole-writer queue and transaction outcomes.\n\
         # TYPE order_up_writer_outcomes_total counter\n\
         order_up_writer_outcomes_total{{outcome=\"committed\"}} {writer_committed}\n\
         order_up_writer_outcomes_total{{outcome=\"rolled_back\"}} {writer_rolled_back}\n\
         order_up_writer_outcomes_total{{outcome=\"failed\"}} {writer_failed}\n\
         order_up_writer_outcomes_total{{outcome=\"rejected\"}} {writer_rejected}\n\
         order_up_writer_outcomes_total{{outcome=\"reply_lost\"}} {writer_reply_lost}\n\
         # HELP order_up_writer_duration_seconds End-to-end sole-writer admission-to-completion latency.\n\
         # TYPE order_up_writer_duration_seconds summary\n\
         order_up_writer_duration_seconds_sum {writer_duration_secs:.6}\n\
         order_up_writer_duration_seconds_count {writer_duration_count}\n\
         # HELP order_up_runs_active Latest runs currently active.\n\
         # TYPE order_up_runs_active gauge\n\
         order_up_runs_active {active_runs}\n\
         # HELP order_up_runs_needs_call Latest runs waiting on owner decision or stopped.\n\
         # TYPE order_up_runs_needs_call gauge\n\
         order_up_runs_needs_call {needs_call_runs}\n\
         # HELP order_up_runs_closed Latest runs in terminal closed/merged/done states.\n\
         # TYPE order_up_runs_closed gauge\n\
         order_up_runs_closed {closed_runs}\n\
         # HELP order_up_orders_open Work orders currently in open state.\n\
         # TYPE order_up_orders_open gauge\n\
         order_up_orders_open {open_orders_count}\n\
         # HELP order_up_builder_coding Active Paseo coding units on builder.\n\
         # TYPE order_up_builder_coding gauge\n\
         order_up_builder_coding {}\n\
         # HELP order_up_builder_running Active gate claims running on builder.\n\
         # TYPE order_up_builder_running gauge\n\
         order_up_builder_running {}\n\
         # HELP order_up_builder_waiting Queued gate tickets waiting on builder.\n\
         # TYPE order_up_builder_waiting gauge\n\
         order_up_builder_waiting {}\n\
         # HELP order_up_work_lessons_total Total structured Orderup work lessons recorded.\n\
         # TYPE order_up_work_lessons_total counter\n\
         order_up_work_lessons_total {}\n\
         # HELP order_up_review_repeat_violations_total Total work lessons tagged as repeat violations.\n\
         # TYPE order_up_review_repeat_violations_total counter\n\
         order_up_review_repeat_violations_total {}\n\
         # HELP order_up_review_repeat_violation_rate Fraction of review findings (or lessons) tagged as repeat violations.\n\
         # TYPE order_up_review_repeat_violation_rate gauge\n\
         order_up_review_repeat_violation_rate {:.4}\n\
         # HELP order_up_deterministic_check_candidates_total Total work lessons flagged as deterministic check candidates.\n\
         # TYPE order_up_deterministic_check_candidates_total counter\n\
         order_up_deterministic_check_candidates_total {}\n\
         # HELP order_up_session_tokens_total Total agent session tokens recorded across coder and reviewer runs.\n\
         # TYPE order_up_session_tokens_total counter\n\
         order_up_session_tokens_total{{kind=\"input\"}} {}\n\
         order_up_session_tokens_total{{kind=\"output\"}} {}\n\
         order_up_session_tokens_total{{kind=\"cached\"}} {}\n\
         order_up_session_tokens_total{{kind=\"cache_write\"}} {}\n\
         # HELP order_up_session_cost_usd_total Total recorded USD cost across agent sessions.\n\
         # TYPE order_up_session_cost_usd_total counter\n\
         order_up_session_cost_usd_total {:.6}\n\
         # HELP order_up_efficiency_suggestions_total Total advisory token-efficiency and agent-setup suggestions recorded.\n\
         # TYPE order_up_efficiency_suggestions_total counter\n\
         order_up_efficiency_suggestions_total {}\n\
         {worktree_metrics}\
         # HELP order_up_nightly_targets_total Enrolled targets with recorded scheduled nightly runs.\n\
         # TYPE order_up_nightly_targets_total gauge\n\
         order_up_nightly_targets_total {nightly_targets_total}\n\
         # HELP order_up_nightly_targets_failing Enrolled targets whose latest scheduled nightly run failed or errored.\n\
         # TYPE order_up_nightly_targets_failing gauge\n\
         order_up_nightly_targets_failing {nightly_targets_failing}\n\
         # HELP order_up_nightly_failures_total Cumulative failed or errored scheduled nightly runs across targets.\n\
         # TYPE order_up_nightly_failures_total counter\n\
         order_up_nightly_failures_total {nightly_failures_total}\n\
         # HELP order_up_verification_phases_recorded_total Total verification phase telemetry entries recorded.\n\
         # TYPE order_up_verification_phases_recorded_total counter\n\
         order_up_verification_phases_recorded_total {}\n\
         # HELP order_up_verification_phases_skipped_total Total verification phases skipped by scope planning.\n\
         # TYPE order_up_verification_phases_skipped_total counter\n\
         order_up_verification_phases_skipped_total {}\n\
         # HELP order_up_coder_loops_detected_total Total intra-attempt coder loop detections recorded by loop_guard.\n\
         # TYPE order_up_coder_loops_detected_total counter\n\
         order_up_coder_loops_detected_total {}\n\
         # HELP order_up_coder_loops_broken_total Total live coding sessions terminated by loop_guard in recover mode.\n\
         # TYPE order_up_coder_loops_broken_total counter\n\
         order_up_coder_loops_broken_total {}\n\
         # HELP order_up_coder_loops_observed_total Total live coding loops recorded by loop_guard in observe mode.\n\
         # TYPE order_up_coder_loops_observed_total counter\n\
         order_up_coder_loops_observed_total {}\n",
        u8::from(db_ok),
        board.coding_count,
        board.running_count,
        board.waiting_count,
        lessons_summary.total_lessons,
        lessons_summary.repeat_violations,
        review_repeat_rate,
        lessons_summary.deterministic_check_candidates,
        usage_summary.input_tokens,
        usage_summary.output_tokens,
        usage_summary.cached_tokens,
        usage_summary.cache_write_tokens,
        usage_summary.cost_usd,
        usage_summary.efficiency_suggestions,
        phase_summary.recorded_phases,
        phase_summary.skipped_phases,
        loop_guard_summary.detected_total,
        loop_guard_summary.broken_total,
        loop_guard_summary.observed_total,
    );
    let mut body = body;
    if let Some(ref remote) = board.remote {
        append_remote_cluster_metrics(&mut body, remote);
    }
    if let Ok(ref totals) = job_obs_totals {
        append_worker_job_observation_metrics(&mut body, totals);
    }
    if let Ok(ref report) = autonomy_report {
        append_autonomy_metrics(&mut body, report);
    }
    append_nightly_target_metrics(&mut body, &nightly_state);
    if let Some(status) = state.metrics.replication.snapshot(now_unix as i64) {
        body.push_str(&crate::replication::prometheus(&status));
    }

    (
        [
            (
                header::CONTENT_TYPE,
                "text/plain; version=0.0.4; charset=utf-8",
            ),
            (header::CACHE_CONTROL, "no-store"),
            (header::X_CONTENT_TYPE_OPTIONS, "nosniff"),
        ],
        body,
    )
        .into_response()
}

fn escape_prom_label(value: &str) -> String {
    value
        .replace('\\', "\\\\")
        .replace('\n', "\\n")
        .replace('"', "\\\"")
}

fn append_remote_cluster_metrics(
    body: &mut String,
    remote: &order_up_core::builder::RemoteBuilder,
) {
    use order_up_core::builder::Coverage;
    let cap = &remote.capacity;
    let cap_fresh = u8::from(cap.coverage == Coverage::Fresh);
    let workers_fresh = u8::from(remote.coverage == Coverage::Fresh);
    body.push_str(&format!(
        "# HELP order_up_cluster_capacity_fresh Whether persisted Kubernetes cluster capacity metrics are fresh (1) or stale/missing (0).\n\
         # TYPE order_up_cluster_capacity_fresh gauge\n\
         order_up_cluster_capacity_fresh {cap_fresh}\n\
         # HELP order_up_cluster_workers_fresh Whether persisted remote worker observations are fresh (1) or stale/missing (0).\n\
         # TYPE order_up_cluster_workers_fresh gauge\n\
         order_up_cluster_workers_fresh {workers_fresh}\n\
         # HELP order_up_cluster_workers_provisioning Remote cluster workers currently provisioning or starting.\n\
         # TYPE order_up_cluster_workers_provisioning gauge\n\
         order_up_cluster_workers_provisioning {}\n\
         # HELP order_up_cluster_workers_degraded Remote cluster workers currently degraded, stale, or waiting.\n\
         # TYPE order_up_cluster_workers_degraded gauge\n\
         order_up_cluster_workers_degraded {}\n\
         # HELP order_up_cluster_observed_jobs Observed external CI jobs tracked for this kitchen.\n\
         # TYPE order_up_cluster_observed_jobs gauge\n\
         order_up_cluster_observed_jobs {}\n",
        remote.provisioning, remote.degraded, remote.observed,
    ));
    if let Some(v) = cap.slots_used {
        body.push_str(&format!(
            "# HELP order_up_cluster_slots_used Namespace pod/sandbox slots currently used.\n\
             # TYPE order_up_cluster_slots_used gauge\n\
             order_up_cluster_slots_used {v}\n"
        ));
    }
    if let Some(v) = cap.slots_total {
        body.push_str(&format!(
            "# HELP order_up_cluster_slots_total Namespace pod/sandbox slot quota.\n\
             # TYPE order_up_cluster_slots_total gauge\n\
             order_up_cluster_slots_total {v}\n"
        ));
    }
    if let Some(v) = cap.used_cpu_millis {
        body.push_str(&format!(
            "# HELP order_up_cluster_cpu_used_millicores Namespace CPU usage in millicores (live pod metrics when available, else quota requests).\n\
             # TYPE order_up_cluster_cpu_used_millicores gauge\n\
             order_up_cluster_cpu_used_millicores {v}\n"
        ));
    }
    if let Some(v) = cap.quota_cpu_millis {
        body.push_str(&format!(
            "# HELP order_up_cluster_cpu_quota_millicores Namespace CPU request quota in millicores.\n\
             # TYPE order_up_cluster_cpu_quota_millicores gauge\n\
             order_up_cluster_cpu_quota_millicores {v}\n"
        ));
    }
    if let Some(v) = cap.used_mem_mib {
        body.push_str(&format!(
            "# HELP order_up_cluster_memory_used_mib Namespace memory usage in MiB (live pod metrics when available, else quota requests).\n\
             # TYPE order_up_cluster_memory_used_mib gauge\n\
             order_up_cluster_memory_used_mib {v}\n"
        ));
    }
    if let Some(v) = cap.quota_mem_mib {
        body.push_str(&format!(
            "# HELP order_up_cluster_memory_quota_mib Namespace memory request quota in MiB.\n\
             # TYPE order_up_cluster_memory_quota_mib gauge\n\
             order_up_cluster_memory_quota_mib {v}\n"
        ));
    }
}

fn append_worker_job_observation_metrics(
    body: &mut String,
    totals: &order_up_db::controller_events::JobObservationTotals,
) {
    body.push_str(&format!(
        "# HELP order_up_worker_job_observations_total Untrusted agent-reported worker job observations recorded by kind.\n\
         # TYPE order_up_worker_job_observations_total counter\n\
         order_up_worker_job_observations_total{{kind=\"heavy_gate_admission\"}} {}\n\
         order_up_worker_job_observations_total{{kind=\"runner_result\"}} {}\n\
         order_up_worker_job_observations_total{{kind=\"work_split\"}} {}\n\
         # HELP order_up_worker_heavy_gate_admissions_total Worker heavy-gate admission observations by outcome.\n\
         # TYPE order_up_worker_heavy_gate_admissions_total counter\n\
         order_up_worker_heavy_gate_admissions_total{{outcome=\"admitted\"}} {}\n\
         order_up_worker_heavy_gate_admissions_total{{outcome=\"timed_out\"}} {}\n\
         order_up_worker_heavy_gate_admissions_total{{outcome=\"denied\"}} {}\n\
         # HELP order_up_worker_heavy_gate_wait_ms_total Total worker heavy-gate queue wait time in milliseconds.\n\
         # TYPE order_up_worker_heavy_gate_wait_ms_total counter\n\
         order_up_worker_heavy_gate_wait_ms_total {}\n\
         # HELP order_up_worker_work_split_ms_total Total worker time split across observed, managed, and idle buckets in milliseconds (distinct from runner durations).\n\
         # TYPE order_up_worker_work_split_ms_total counter\n\
         order_up_worker_work_split_ms_total{{bucket=\"observed\"}} {}\n\
         order_up_worker_work_split_ms_total{{bucket=\"managed\"}} {}\n\
         order_up_worker_work_split_ms_total{{bucket=\"idle\"}} {}\n",
        totals.heavy_gate_total(),
        totals.runner_results_total,
        totals.work_split_samples,
        totals.heavy_gate_admitted,
        totals.heavy_gate_timed_out,
        totals.heavy_gate_denied,
        totals.heavy_gate_wait_ms,
        totals.work_split_observed_ms,
        totals.work_split_managed_ms,
        totals.work_split_idle_ms,
    ));
    if !totals.runners.is_empty() {
        body.push_str(
            "# HELP order_up_worker_runner_results_total Untrusted worker runner results by runner and outcome.\n\
             # TYPE order_up_worker_runner_results_total counter\n",
        );
        for row in &totals.runners {
            let runner = escape_prom_label(&row.runner);
            let outcome = escape_prom_label(&row.outcome);
            body.push_str(&format!(
                "order_up_worker_runner_results_total{{runner=\"{runner}\",outcome=\"{outcome}\"}} {}\n",
                row.count
            ));
        }
        body.push_str(
            "# HELP order_up_worker_runner_duration_ms_total Untrusted worker runner execution duration in milliseconds by runner and outcome.\n\
             # TYPE order_up_worker_runner_duration_ms_total counter\n",
        );
        for row in &totals.runners {
            let runner = escape_prom_label(&row.runner);
            let outcome = escape_prom_label(&row.outcome);
            body.push_str(&format!(
                "order_up_worker_runner_duration_ms_total{{runner=\"{runner}\",outcome=\"{outcome}\"}} {}\n",
                row.duration_ms
            ));
        }
    }
}

fn append_autonomy_metrics(
    body: &mut String,
    report: &order_up_core::autonomy::VerifiedAutonomyReport,
) {
    let m = &report.overall;
    body.push_str(&format!(
        "# HELP order_up_autonomy_verified_merged_runs Verified merged runs in the rolling 30d window.\n\
         # TYPE order_up_autonomy_verified_merged_runs gauge\n\
         order_up_autonomy_verified_merged_runs {}\n\
         # HELP order_up_autonomy_verified_loc_total Verified changed LOC (insertions + deletions, final attempt) in the rolling 30d window.\n\
         # TYPE order_up_autonomy_verified_loc_total gauge\n\
         order_up_autonomy_verified_loc_total {}\n",
        m.verified_merged_runs, m.verified_loc,
    ));
    body.push_str(&format!(
        "# HELP order_up_autonomy_merged_prs Distinct PRs with explicit merge evidence over 30d.\n\
         # TYPE order_up_autonomy_merged_prs gauge\n\
         order_up_autonomy_merged_prs {}\n\
         # HELP order_up_autonomy_runs_with_reported_cost Non-cancelled terminal runs reporting positive spend over 30d.\n\
         # TYPE order_up_autonomy_runs_with_reported_cost gauge\n\
         order_up_autonomy_runs_with_reported_cost {}\n",
        m.merged_prs, m.runs_with_reported_cost,
    ));
    if let Some(cost) = m.reported_cost_per_merged_pr_usd {
        body.push_str(&format!(
            "# HELP order_up_autonomy_reported_cost_per_merged_pr_usd Reported session spend per distinct merged PR over 30d.\n\
             # TYPE order_up_autonomy_reported_cost_per_merged_pr_usd gauge\n\
             order_up_autonomy_reported_cost_per_merged_pr_usd {cost:.4}\n"
        ));
    }
    if let Some(week) = report.interruption_weeks.as_ref().and_then(|w| w.first()) {
        body.push_str(&format!(
            "# HELP order_up_verified_tasks_week_to_date Distinct verified tasks since Monday UTC or start of tracking.\n\
             # TYPE order_up_verified_tasks_week_to_date gauge\n\
             order_up_verified_tasks_week_to_date {}\n\
             # HELP order_up_human_interruptions_week_to_date Distinct owner requests since Monday UTC or start of tracking.\n\
             # TYPE order_up_human_interruptions_week_to_date gauge\n\
             order_up_human_interruptions_week_to_date {}\n",
            week.completed, week.interruptions
        ));
        if let Some(ratio) = week.completed_per_interruption {
            body.push_str(&format!(
                "# HELP order_up_completed_per_interruption_week_to_date Verified tasks per human interruption this UTC week.\n\
                 # TYPE order_up_completed_per_interruption_week_to_date gauge\n\
                 order_up_completed_per_interruption_week_to_date {ratio:.4}\n"
            ));
        }
    }
    if let Some(score) = m.verified_autonomy_score {
        body.push_str(&format!(
            "# HELP order_up_autonomy_score Composite Verified Autonomy score (verified_merge_rate * first_pass_yield * unassisted_rate) over 30d.\n\
             # TYPE order_up_autonomy_score gauge\n\
             order_up_autonomy_score {score:.4}\n"
        ));
    }
    if let Some(fpy) = m.first_pass_yield {
        body.push_str(&format!(
            "# HELP order_up_autonomy_first_pass_yield Mean 1/retry_count across verified merged runs over 30d.\n\
             # TYPE order_up_autonomy_first_pass_yield gauge\n\
             order_up_autonomy_first_pass_yield {fpy:.4}\n"
        ));
    }
    if let Some(ur) = m.unassisted_rate {
        body.push_str(&format!(
            "# HELP order_up_autonomy_unassisted_rate Fraction of verified merged runs landing without human Calls or manual redirects over 30d.\n\
             # TYPE order_up_autonomy_unassisted_rate gauge\n\
             order_up_autonomy_unassisted_rate {ur:.4}\n"
        ));
    }
    if let Some(loc_min) = m.verified_loc_per_sandbox_minute {
        body.push_str(&format!(
            "# HELP order_up_autonomy_verified_loc_per_sandbox_minute Verified changed LOC per sandbox-minute over 30d.\n\
             # TYPE order_up_autonomy_verified_loc_per_sandbox_minute gauge\n\
             order_up_autonomy_verified_loc_per_sandbox_minute {loc_min:.2}\n"
        ));
    }
    if let Some(loc_tok) = m.verified_loc_per_1k_tokens {
        body.push_str(&format!(
            "# HELP order_up_autonomy_verified_loc_per_1k_tokens Verified changed LOC per 1,000 tokens over 30d.\n\
             # TYPE order_up_autonomy_verified_loc_per_1k_tokens gauge\n\
             order_up_autonomy_verified_loc_per_1k_tokens {loc_tok:.2}\n"
        ));
    }

    let scored_targets: Vec<_> = report
        .by_repository
        .iter()
        .filter(|r| r.metrics.verified_autonomy_score.is_some())
        .collect();
    if !scored_targets.is_empty() {
        body.push_str(
            "# HELP order_up_autonomy_target_score Composite Verified Autonomy score per target over 30d.\n\
             # TYPE order_up_autonomy_target_score gauge\n",
        );
        for row in &scored_targets {
            let label = escape_prom_label(&row.target_id);
            if let Some(score) = row.metrics.verified_autonomy_score {
                body.push_str(&format!(
                    "order_up_autonomy_target_score{{target=\"{label}\"}} {score:.4}\n"
                ));
            }
        }
        let with_fpy: Vec<_> = scored_targets
            .iter()
            .filter(|r| r.metrics.first_pass_yield.is_some())
            .collect();
        if !with_fpy.is_empty() {
            body.push_str(
                "# HELP order_up_autonomy_target_first_pass_yield First-pass yield per target over 30d.\n\
                 # TYPE order_up_autonomy_target_first_pass_yield gauge\n",
            );
            for row in &with_fpy {
                let label = escape_prom_label(&row.target_id);
                if let Some(fpy) = row.metrics.first_pass_yield {
                    body.push_str(&format!(
                        "order_up_autonomy_target_first_pass_yield{{target=\"{label}\"}} {fpy:.4}\n"
                    ));
                }
            }
        }
        let with_ur: Vec<_> = scored_targets
            .iter()
            .filter(|r| r.metrics.unassisted_rate.is_some())
            .collect();
        if !with_ur.is_empty() {
            body.push_str(
                "# HELP order_up_autonomy_target_unassisted_rate Unassisted rate per target over 30d.\n\
                 # TYPE order_up_autonomy_target_unassisted_rate gauge\n",
            );
            for row in &with_ur {
                let label = escape_prom_label(&row.target_id);
                if let Some(ur) = row.metrics.unassisted_rate {
                    body.push_str(&format!(
                        "order_up_autonomy_target_unassisted_rate{{target=\"{label}\"}} {ur:.4}\n"
                    ));
                }
            }
        }
    }
}

fn append_nightly_target_metrics(
    body: &mut String,
    nightly_state: &order_up_core::nightly::NightlySweepState,
) {
    if nightly_state.targets.is_empty() {
        return;
    }
    body.push_str(
        "# HELP order_up_nightly_last_status Latest scheduled nightly check status per target (1 = passed, 0 = failed/error).\n\
         # TYPE order_up_nightly_last_status gauge\n",
    );
    for (target_id, entry) in &nightly_state.targets {
        let escaped = escape_prom_label(target_id);
        body.push_str(&format!(
            "order_up_nightly_last_status{{target=\"{escaped}\"}} {}\n",
            u8::from(entry.status.is_healthy())
        ));
    }
    body.push_str(
        "# HELP order_up_nightly_last_run_timestamp_seconds Unix timestamp of latest scheduled nightly check per target.\n\
         # TYPE order_up_nightly_last_run_timestamp_seconds gauge\n",
    );
    for (target_id, entry) in &nightly_state.targets {
        let escaped = escape_prom_label(target_id);
        body.push_str(&format!(
            "order_up_nightly_last_run_timestamp_seconds{{target=\"{escaped}\"}} {}\n",
            entry.last_run_unix
        ));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use order_up_core::nightly::{NightlyStatus, NightlySweepState, NightlyTargetRunUpdate};

    #[test]
    fn append_nightly_target_metrics_renders_status_timestamps_and_escapes_labels() {
        let mut st = NightlySweepState::default();
        st.record_run(NightlyTargetRunUpdate {
            target_id: "healthy-app".into(),
            repository: "example/healthy".into(),
            branch: "main".into(),
            status: NightlyStatus::Passed,
            head: Some("a".repeat(40)),
            stages: vec!["flake-check".into()],
            failed_stage: None,
            summary: None,
            duration_ms: Some(1_000),
            log_path: None,
            now_unix: 1_765_550_000,
            now_iso: "2026-12-12T10:00:00+00:00".into(),
            interval_secs: 86_400,
        });
        st.record_run(NightlyTargetRunUpdate {
            target_id: "bad\"line\n\\target".into(),
            repository: "example/bad".into(),
            branch: "main".into(),
            status: NightlyStatus::Error,
            head: None,
            stages: Vec::new(),
            failed_stage: None,
            summary: Some("timeout".into()),
            duration_ms: Some(500),
            log_path: None,
            now_unix: 1_765_550_123,
            now_iso: "2026-12-12T10:02:03+00:00".into(),
            interval_secs: 86_400,
        });

        let mut out = String::new();
        append_nightly_target_metrics(&mut out, &st);
        assert!(
            out.contains("order_up_nightly_last_status{target=\"healthy-app\"} 1\n"),
            "{out}"
        );
        assert!(
            out.contains("order_up_nightly_last_status{target=\"bad\\\"line\\n\\\\target\"} 0\n"),
            "{out}"
        );
        assert!(
            out.contains(
                "order_up_nightly_last_run_timestamp_seconds{target=\"healthy-app\"} 1765550000\n"
            ),
            "{out}"
        );
        assert!(
            out.contains(
                "order_up_nightly_last_run_timestamp_seconds{target=\"bad\\\"line\\n\\\\target\"} 1765550123\n"
            ),
            "{out}"
        );
    }

    #[test]
    fn append_worker_job_observation_metrics_renders_totals_and_escapes_runner_labels() {
        let totals = order_up_db::controller_events::JobObservationTotals {
            heavy_gate_admitted: 3,
            heavy_gate_timed_out: 1,
            heavy_gate_denied: 0,
            heavy_gate_wait_ms: 420,
            work_split_samples: 2,
            work_split_observed_ms: 100,
            work_split_managed_ms: 900,
            work_split_idle_ms: 50,
            runner_results_total: 3,
            runners: vec![
                order_up_db::controller_events::RunnerOutcomeTotal {
                    runner: "heavy".into(),
                    outcome: "failed".into(),
                    count: 2,
                    duration_ms: 900,
                },
                order_up_db::controller_events::RunnerOutcomeTotal {
                    runner: "bad\"line\n\\runner".into(),
                    outcome: "passed".into(),
                    count: 1,
                    duration_ms: 50,
                },
            ],
        };
        let mut out = String::new();
        append_worker_job_observation_metrics(&mut out, &totals);
        assert!(
            out.contains(
                "order_up_worker_job_observations_total{kind=\"heavy_gate_admission\"} 4\n"
            ),
            "{out}"
        );
        assert!(
            out.contains("order_up_worker_heavy_gate_wait_ms_total 420\n"),
            "{out}"
        );
        assert!(
            out.contains("order_up_worker_work_split_ms_total{bucket=\"managed\"} 900\n"),
            "{out}"
        );
        assert!(
            out.contains(
                "order_up_worker_runner_results_total{runner=\"heavy\",outcome=\"failed\"} 2\n"
            ),
            "{out}"
        );
        assert!(
            out.contains(
                "order_up_worker_runner_duration_ms_total{runner=\"heavy\",outcome=\"failed\"} 900\n"
            ),
            "{out}"
        );
        assert!(
            out.contains(
                "order_up_worker_runner_results_total{runner=\"bad\\\"line\\n\\\\runner\",outcome=\"passed\"} 1\n"
            ),
            "{out}"
        );
    }
}
