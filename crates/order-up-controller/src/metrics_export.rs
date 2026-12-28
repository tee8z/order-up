//! Prometheus textfile exporter.
//!
//! Renders bounded operational metrics from `runs.sqlite3`'s read-only pool and
//! atomically replaces `kitchen.prom` (mode `0644`) so node_exporter never sees
//! a partial file.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write as _;
use std::fs::{File, OpenOptions};
use std::io::{Read, Write};
use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
use std::os::unix::io::AsRawFd;
use std::path::{Path, PathBuf};

use anyhow::Result;
use order_up_db::OrderUpReadDb;
use serde_json::Value;
use time::format_description::well_known::Rfc3339;
use time::OffsetDateTime;

pub const DEFAULT_METRICS_PATH: &str = "/var/lib/prometheus-node-exporter/kitchen/kitchen.prom";

const OUTCOMES: &[&str] = &[
    "done",
    "pr_open",
    "merged",
    "closed",
    "needs_you",
    "failed",
    "cancelled",
    "interrupted",
];
const QUEUES: &[&str] = &[
    "queued",
    "verification_queued",
    "review_queued",
    "publish_queued",
];
const SPANS: &[(&str, &str, &str)] = &[
    ("queued", "ready", "queue_to_ready"),
    ("ready", "pr_open", "ready_to_pr"),
    ("pr_open", "merged", "pr_to_merge"),
];

fn write_escaped_label(out: &mut String, value: &str) {
    if !value.contains(['\\', '\n', '"']) {
        out.push_str(value);
        return;
    }
    for ch in value.chars() {
        match ch {
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '"' => out.push_str("\\\""),
            other => out.push(other),
        }
    }
}

fn write_metric_header(out: &mut String, name: &str, help: &str, metric_type: &str) {
    let _ = writeln!(out, "# HELP {name} {help}");
    let _ = writeln!(out, "# TYPE {name} {metric_type}");
}

fn write_sample(
    out: &mut String,
    name: &str,
    labels: &[&str],
    values: &[&str],
    val: impl std::fmt::Display,
) {
    out.push_str(name);
    if !labels.is_empty() {
        out.push('{');
        for (idx, (label, value)) in labels.iter().zip(values.iter()).enumerate() {
            if idx > 0 {
                out.push(',');
            }
            out.push_str(label);
            out.push_str("=\"");
            write_escaped_label(out, value);
            out.push('"');
        }
        out.push('}');
    }
    let _ = writeln!(out, " {val}");
}

/// Build the complete Prometheus textfile snapshot from a single consistent read-only
/// snapshot of `runs.sqlite3` via [`OrderUpReadDb::metrics_snapshot_data`].
pub async fn render_snapshot(read_db: &OrderUpReadDb, heartbeat_unix: f64) -> Result<String> {
    Ok(render_monitoring_snapshot(read_db, heartbeat_unix, 20)
        .await?
        .0)
}

pub(crate) async fn render_monitoring_snapshot(
    read_db: &OrderUpReadDb,
    heartbeat_unix: f64,
    minimum_runs: u32,
) -> Result<(String, String)> {
    let snap = read_db.metrics_snapshot_data().await?;

    let mut providers: BTreeMap<&str, BTreeSet<&str>> = BTreeMap::new();
    for (provider, model) in &snap.assignment_models {
        providers
            .entry(provider.as_str())
            .or_default()
            .insert(model.as_str());
    }

    let mut targets: BTreeMap<&str, (&str, &'static str)> = BTreeMap::new();
    let mut reached: BTreeSet<(&str, &str)> = BTreeSet::new();
    let mut open_prs: BTreeMap<&str, u64> = BTreeMap::new();
    let mut queue: BTreeMap<&str, u64> = QUEUES.iter().map(|&s| (s, 0)).collect();

    for row in &snap.runs {
        let kind = if row.stage_id.is_empty() {
            "implement"
        } else {
            "stage"
        };
        let target_id = row.target_id.as_str();
        let stage = row.stage.as_str();
        targets.insert(row.id.as_str(), (target_id, kind));
        reached.insert((row.id.as_str(), stage));
        if stage == "pr_open" {
            *open_prs.entry(target_id).or_default() += 1;
        }
        if QUEUES.contains(&stage) && row.cancel == 0 {
            *queue.entry(stage).or_default() += 1;
        }
    }

    let mut times: BTreeMap<(&str, i64), BTreeMap<&str, OffsetDateTime>> = BTreeMap::new();
    for row in &snap.transitions {
        reached.insert((row.run_id.as_str(), row.stage.as_str()));
        if let Some(ref raw) = row.stamp {
            if let Ok(ts) = OffsetDateTime::parse(raw, &Rfc3339) {
                times
                    .entry((row.run_id.as_str(), row.attempt))
                    .or_default()
                    .insert(row.stage.as_str(), ts);
            }
        }
    }

    let mut github_created: BTreeMap<(&str, i64), OffsetDateTime> = BTreeMap::new();
    for row in &snap.published_pr_times {
        if let Ok(ts) = OffsetDateTime::parse(&row.created_at, &Rfc3339) {
            github_created.insert((row.run_id.as_str(), row.attempt), ts);
        }
    }

    let mut outcomes: BTreeMap<(&str, &'static str, &str), u64> = BTreeMap::new();
    for &(run_id, stage) in &reached {
        if OUTCOMES.contains(&stage) {
            if let Some(&(target, kind)) = targets.get(run_id) {
                *outcomes.entry((target, kind, stage)).or_default() += 1;
            }
        }
    }

    let mut durations: BTreeMap<(&str, &'static str), (f64, u64)> = BTreeMap::new();
    for (&(run_id, attempt), stamps) in &times {
        let Some(&(target, _)) = targets.get(run_id) else {
            continue;
        };
        for &(start, finish, span) in SPANS {
            let since = if span == "pr_to_merge" {
                github_created
                    .get(&(run_id, attempt))
                    .or_else(|| stamps.get(start))
            } else {
                stamps.get(start)
            };
            if let (Some(s), Some(f)) = (since, stamps.get(finish)) {
                let secs = (*f - *s).as_seconds_f64();
                if secs >= 0.0 {
                    let entry = durations.entry((target, span)).or_default();
                    entry.0 += secs;
                    entry.1 += 1;
                }
            }
        }
    }

    let mut pairing = crate::pairing::Pairings::default();
    let mut round_counts: BTreeMap<(&str, &str), u64> = BTreeMap::new();
    let mut verdicts: BTreeMap<(&str, &str, &str), u64> = BTreeMap::new();
    let mut first_pass: BTreeMap<&str, u64> = BTreeMap::new();
    let mut coders: BTreeMap<(&str, &str, &str), u64> = BTreeMap::new();
    let mut reviewers: BTreeMap<crate::pairing::PairingKey<'_>, u64> = BTreeMap::new();
    let mut explicit_attempts: BTreeSet<(&str, i64)> = BTreeSet::new();
    let mut legacy_authors: BTreeMap<(&str, i64), (&str, &str, &str)> = BTreeMap::new();

    for row in &snap.rounds {
        let run_id = row.run_id.as_str();
        let Some(&(target, _)) = targets.get(run_id) else {
            continue;
        };
        let attempt = row.attempt;
        let round = row.round;
        let kind = row.kind.as_str();
        let outcome = row.outcome.as_deref();
        let rev_provider = row.reviewer_provider.as_deref();

        if kind != "coder_assignment" && kind != "provider_failure" {
            *round_counts.entry((target, kind)).or_default() += 1;
        }
        if kind == "full" && attempt == 1 && round == 1 && outcome == Some("pass") {
            *first_pass.entry(target).or_default() += 1;
        }
        if kind == "review" {
            if let (Some(rp), Some(oc)) = (rev_provider, outcome) {
                if matches!(oc, "pass" | "changes" | "escalate") {
                    *verdicts.entry((target, rp, oc)).or_default() += 1;
                }
            }
        }
        if !matches!(kind, "coder_assignment" | "review" | "provider_failure") {
            continue;
        }
        let parsed_detail = row
            .detail
            .as_deref()
            .and_then(|d| serde_json::from_str::<Value>(d).ok());
        if kind == "review" {
            pairing.observe_parsed(row, parsed_detail.as_ref(), target, &providers);
        }
        let Some(record) = parsed_detail
            .as_ref()
            .filter(|v| v.get("assignment_version").and_then(Value::as_i64) == Some(1))
        else {
            continue;
        };
        let Some((cp, cm)) = model_labels(record.get("coder"), &providers) else {
            continue;
        };
        let role_raw = record
            .get("role")
            .and_then(Value::as_str)
            .unwrap_or_default();
        if kind == "coder_assignment" && role_raw == "implement" {
            *coders.entry((target, cp, cm)).or_default() += 1;
            explicit_attempts.insert((run_id, attempt));
        } else if matches!(kind, "review" | "provider_failure") {
            let role: &'static str = match role_raw {
                "review" => "review",
                "second-review" => "second-review",
                _ => continue,
            };
            let independence: &'static str = match record
                .get("independence")
                .and_then(Value::as_str)
                .unwrap_or_default()
            {
                "other-provider" => "other-provider",
                "other-model" => "other-model",
                "fresh-session" => "fresh-session",
                _ => continue,
            };
            if let Some((rp, rm)) = model_labels(record.get("reviewer"), &providers) {
                *reviewers
                    .entry((target, cp, cm, rp, rm, role, independence))
                    .or_default() += 1;
                legacy_authors.insert((run_id, attempt), (target, cp, cm));
            }
        }
    }
    for (attempt_key, author_labels) in legacy_authors {
        if !explicit_attempts.contains(&attempt_key) {
            *coders.entry(author_labels).or_default() += 1;
        }
    }

    let hold_enabled: bool = snap.execution_hold.as_ref().is_some_and(|h| h.enabled);

    let mut out = String::with_capacity(8192);

    write_metric_header(
        &mut out,
        "kitchen_runs_total",
        "Runs that reached each outcome.",
        "counter",
    );
    for (&(target, kind, outcome), &val) in &outcomes {
        write_sample(
            &mut out,
            "kitchen_runs_total",
            &["target", "kind", "outcome"],
            &[target, kind, outcome],
            val,
        );
    }

    write_metric_header(
        &mut out,
        "kitchen_verification_first_pass_total",
        "Runs passing their first full verification.",
        "counter",
    );
    for (&target, &val) in &first_pass {
        write_sample(
            &mut out,
            "kitchen_verification_first_pass_total",
            &["target"],
            &[target],
            val,
        );
    }

    write_metric_header(
        &mut out,
        "kitchen_rounds_total",
        "Recorded rounds.",
        "counter",
    );
    for (&(target, kind), &val) in &round_counts {
        write_sample(
            &mut out,
            "kitchen_rounds_total",
            &["target", "kind"],
            &[target, kind],
            val,
        );
    }

    write_metric_header(
        &mut out,
        "kitchen_review_verdicts_total",
        "Completed reviews by provider and verdict.",
        "counter",
    );
    for (&(target, rp, oc), &val) in &verdicts {
        write_sample(
            &mut out,
            "kitchen_review_verdicts_total",
            &["target", "reviewer_provider", "verdict"],
            &[target, rp, oc],
            val,
        );
    }

    write_metric_header(
        &mut out,
        "kitchen_coding_assignments_total",
        "Coding assignments by selected provider and model.",
        "counter",
    );
    for (&(target, cp, cm), &val) in &coders {
        write_sample(
            &mut out,
            "kitchen_coding_assignments_total",
            &["target", "coder_provider", "coder_model"],
            &[target, cp, cm],
            val,
        );
    }

    for (&labels, &count) in &pairing.secondary {
        *reviewers.entry(labels).or_default() += count;
    }
    for (name, help, label, data) in [
        (
            "kitchen_review_pairing_verdicts_total",
            "Independent review decisions by pairing.",
            "verdict",
            &pairing.verdicts,
        ),
        (
            "kitchen_review_findings_total",
            "Review findings by pairing and severity.",
            "severity",
            &pairing.findings,
        ),
        (
            "kitchen_review_overlap_total",
            "Second opinion overlap by location.",
            "match",
            &pairing.overlap,
        ),
        (
            "kitchen_review_escapes_total",
            "Distinct published runs with each escape signal.",
            "signal",
            &pairing.escapes,
        ),
        (
            "factory_review_escapes_total",
            "Alias of kitchen_review_escapes_total.",
            "signal",
            &pairing.escapes,
        ),
    ] {
        write_metric_header(&mut out, name, help, "counter");
        let label_names = [
            "target",
            "coder_provider",
            "coder_model",
            "reviewer_provider",
            "reviewer_model",
            "role",
            "independence",
            label,
        ];
        for (&(t, cp, cm, rp, rm, role, ind, extra), &val) in data {
            write_sample(
                &mut out,
                name,
                &label_names,
                &[t, cp, cm, rp, rm, role, ind, extra],
                val,
            );
        }
    }

    write_metric_header(
        &mut out,
        "kitchen_review_assignments_total",
        "Review assignments by coder, reviewer and independence level.",
        "counter",
    );
    for (&(t, cp, cm, rp, rm, role, ind), &val) in &reviewers {
        write_sample(
            &mut out,
            "kitchen_review_assignments_total",
            &[
                "target",
                "coder_provider",
                "coder_model",
                "reviewer_provider",
                "reviewer_model",
                "role",
                "independence",
            ],
            &[t, cp, cm, rp, rm, role, ind],
            val,
        );
    }

    write_metric_header(
        &mut out,
        "kitchen_prs_open",
        "Runs awaiting PR disposition.",
        "gauge",
    );
    for (&target, &val) in &open_prs {
        write_sample(&mut out, "kitchen_prs_open", &["target"], &[target], val);
    }

    write_metric_header(
        &mut out,
        "kitchen_queue_depth",
        "Pending runs by queue.",
        "gauge",
    );
    for (&stage, &val) in &queue {
        write_sample(&mut out, "kitchen_queue_depth", &["stage"], &[stage], val);
    }

    write_metric_header(
        &mut out,
        "kitchen_hold_enabled",
        "Whether dispatch is on hold.",
        "gauge",
    );
    let _ = writeln!(out, "kitchen_hold_enabled {}", usize::from(hold_enabled));

    write_metric_header(
        &mut out,
        "kitchen_controller_heartbeat_timestamp_seconds",
        "Unix time of the latest controller heartbeat.",
        "gauge",
    );
    let _ = writeln!(
        out,
        "kitchen_controller_heartbeat_timestamp_seconds {heartbeat_unix}"
    );

    write_metric_header(
        &mut out,
        "kitchen_cycle_seconds",
        "Elapsed time between recorded stages of an attempt.",
        "summary",
    );
    for (&(target, span), &(sum, _)) in &durations {
        write_sample(
            &mut out,
            "kitchen_cycle_seconds_sum",
            &["target", "span"],
            &[target, span],
            format_args!("{sum:.3}"),
        );
    }
    for (&(target, span), &(_, count)) in &durations {
        write_sample(
            &mut out,
            "kitchen_cycle_seconds_count",
            &["target", "span"],
            &[target, span],
            count,
        );
    }

    // Median start-to-first-quick per target.
    let mut quick_durations: BTreeMap<&str, Vec<f64>> = BTreeMap::new();
    for (target, secs) in &snap.first_quick_seconds {
        quick_durations
            .entry(target.as_str())
            .or_default()
            .push((secs * 1000.0).round() / 1000.0);
    }
    write_metric_header(
        &mut out,
        "kitchen_start_to_first_quick_seconds",
        "Median time from preparation to the first completed quick phase per attempt.",
        "gauge",
    );
    for (target, mut vals) in quick_durations {
        vals.sort_by(|a, b| a.total_cmp(b));
        let mid = vals.len() / 2;
        let med = if vals.len() % 2 == 1 {
            vals[mid]
        } else {
            (vals[mid - 1] + vals[mid]) / 2.0
        };
        write_sample(
            &mut out,
            "kitchen_start_to_first_quick_seconds",
            &["target"],
            &[target],
            format_args!("{med:.3}"),
        );
    }

    // Paseo release gauges from stored setting.
    let paseo_state = snap.paseo_release.as_ref();
    let running = paseo_state.map_or("unknown", |p| p.running_or_unknown());
    let verified = paseo_state.map_or("0.17.4", |p| p.verified_or_default());
    let verified_match = paseo_state.is_some_and(|p| p.verified_match);
    let refused_clients = paseo_state.map_or(0, |p| p.refused_clients.len());

    write_metric_header(
        &mut out,
        "kitchen_paseo_version_info",
        "Running Paseo release and the release order up was verified against.",
        "gauge",
    );
    write_sample(
        &mut out,
        "kitchen_paseo_version_info",
        &["running", "verified"],
        &[running, verified],
        1,
    );
    write_metric_header(
        &mut out,
        "kitchen_paseo_verified",
        "Whether the running Paseo matches the verified release.",
        "gauge",
    );
    let _ = writeln!(
        out,
        "kitchen_paseo_verified {}",
        usize::from(verified_match)
    );
    write_metric_header(
        &mut out,
        "kitchen_paseo_clients_refused",
        "Connected apps the inbox plugin range excludes, which are shown no screens.",
        "gauge",
    );
    let _ = writeln!(out, "kitchen_paseo_clients_refused {refused_clients}");

    // Work-lesson and repeat-violation metrics (LAB-119).
    let mut lessons_by_target_kind: BTreeMap<(&str, &str), u64> = BTreeMap::new();
    let mut repeat_violations_by_target: BTreeMap<&str, u64> = BTreeMap::new();
    let mut review_findings_by_target: BTreeMap<&str, u64> = BTreeMap::new();
    let mut review_repeats_by_target: BTreeMap<&str, u64> = BTreeMap::new();
    let mut total_by_target: BTreeMap<&str, u64> = BTreeMap::new();
    let mut deterministic_by_target: BTreeMap<&str, u64> = BTreeMap::new();

    for row in &snap.work_lessons {
        let target_id = row.target_id.as_str();
        let source_kind = row.source_kind.as_str();
        *lessons_by_target_kind
            .entry((target_id, source_kind))
            .or_default() += row.total;
        *total_by_target.entry(target_id).or_default() += row.total;
        *repeat_violations_by_target.entry(target_id).or_default() += row.repeat_violations;
        *deterministic_by_target.entry(target_id).or_default() +=
            row.deterministic_check_candidates;
        if source_kind == "review_finding" {
            *review_findings_by_target.entry(target_id).or_default() += row.total;
            *review_repeats_by_target.entry(target_id).or_default() += row.repeat_violations;
        }
    }

    write_metric_header(
        &mut out,
        "kitchen_work_lessons_total",
        "Structured Orderup work lessons recorded by target and source kind.",
        "counter",
    );
    for (&(target, source_kind), &val) in &lessons_by_target_kind {
        write_sample(
            &mut out,
            "kitchen_work_lessons_total",
            &["target", "source_kind"],
            &[target, source_kind],
            val,
        );
    }

    write_metric_header(
        &mut out,
        "kitchen_review_repeat_violations_total",
        "Recorded work lessons tagged as repeat violations by target.",
        "counter",
    );
    for (&target, &val) in &repeat_violations_by_target {
        write_sample(
            &mut out,
            "kitchen_review_repeat_violations_total",
            &["target"],
            &[target],
            val,
        );
    }

    write_metric_header(
        &mut out,
        "kitchen_review_repeat_violation_rate",
        "Fraction of review findings (or recorded lessons) tagged as repeat violations by target.",
        "gauge",
    );
    for (&target, &total) in &total_by_target {
        let review_findings = review_findings_by_target.get(target).copied().unwrap_or(0);
        let rate = if review_findings > 0 {
            let review_repeats = review_repeats_by_target.get(target).copied().unwrap_or(0);
            review_repeats as f64 / review_findings as f64
        } else if total > 0 {
            let repeats = repeat_violations_by_target
                .get(target)
                .copied()
                .unwrap_or(0);
            repeats as f64 / total as f64
        } else {
            0.0
        };
        write_sample(
            &mut out,
            "kitchen_review_repeat_violation_rate",
            &["target"],
            &[target],
            format_args!("{rate:.4}"),
        );
    }

    write_metric_header(
        &mut out,
        "kitchen_deterministic_check_candidates_total",
        "Work lessons flagged as candidates for deterministic verification checks by target.",
        "counter",
    );
    for (&target, &val) in &deterministic_by_target {
        write_sample(
            &mut out,
            "kitchen_deterministic_check_candidates_total",
            &["target"],
            &[target],
            val,
        );
    }

    // Per-session token usage, cost, and advisory efficiency metrics (LAB-126).
    let mut session_tokens: BTreeMap<(&str, &str, &str, &'static str), u64> = BTreeMap::new();
    let mut session_cost_usd: BTreeMap<(&str, &str, &str), f64> = BTreeMap::new();
    let mut efficiency_suggestions_by_target: BTreeMap<&str, u64> = BTreeMap::new();
    for row in &snap.session_usage {
        let target_id = row.target_id.as_str();
        let role = row.role.as_str();
        let provider = row.provider.as_str();
        for (kind, val) in [
            ("input", row.input_tokens),
            ("output", row.output_tokens),
            ("cached", row.cached_tokens),
            ("cache_write", row.cache_write_tokens),
        ] {
            if val > 0 {
                *session_tokens
                    .entry((target_id, role, provider, kind))
                    .or_default() += val;
            }
        }
        if row.cost_usd.is_finite() && row.cost_usd > 0.0 {
            *session_cost_usd
                .entry((target_id, role, provider))
                .or_default() += row.cost_usd;
        }
        if row.efficiency_suggestions > 0 {
            *efficiency_suggestions_by_target
                .entry(target_id)
                .or_default() += row.efficiency_suggestions;
        }
    }
    write_metric_header(
        &mut out,
        "kitchen_session_tokens_total",
        "Recorded agent session tokens by target, role, provider, and token kind.",
        "counter",
    );
    for (&(target, role, provider, kind), &val) in &session_tokens {
        write_sample(
            &mut out,
            "kitchen_session_tokens_total",
            &["target", "role", "provider", "kind"],
            &[target, role, provider, kind],
            val,
        );
    }

    write_metric_header(
        &mut out,
        "kitchen_session_cost_usd_total",
        "Recorded agent session USD cost by target, role, and provider.",
        "counter",
    );
    for (&(target, role, provider), &val) in &session_cost_usd {
        write_sample(
            &mut out,
            "kitchen_session_cost_usd_total",
            &["target", "role", "provider"],
            &[target, role, provider],
            format_args!("{val:.6}"),
        );
    }

    let mut eff_ratings_map: BTreeMap<(&str, &str), u64> = BTreeMap::new();
    for row in &snap.efficiency_ratings {
        *eff_ratings_map
            .entry((row.target_id.as_str(), row.rating.as_str()))
            .or_default() += row.count;
    }
    write_metric_header(
        &mut out,
        "kitchen_efficiency_reviews_total",
        "Independent reviews by target and advisory token-efficiency rating.",
        "counter",
    );
    for (&(target, rating), &val) in &eff_ratings_map {
        write_sample(
            &mut out,
            "kitchen_efficiency_reviews_total",
            &["target", "rating"],
            &[target, rating],
            val,
        );
    }

    write_metric_header(
        &mut out,
        "kitchen_efficiency_suggestions_total",
        "Advisory token-efficiency and agent-setup suggestions emitted by reviewers by target.",
        "counter",
    );
    for (&target, &val) in &efficiency_suggestions_by_target {
        write_sample(
            &mut out,
            "kitchen_efficiency_suggestions_total",
            &["target"],
            &[target],
            val,
        );
    }

    // Fleet-wide scheduled nightly runner metrics (LAB-167).
    let nightly_state = order_up_core::nightly::NightlySweepState::from_setting(snap.nightly_sweep);
    write_metric_header(
        &mut out,
        "kitchen_nightly_last_status",
        "Latest scheduled nightly check status per target (1 = passed, 0 = failed/error).",
        "gauge",
    );
    for (target_id, entry) in &nightly_state.targets {
        write_sample(
            &mut out,
            "kitchen_nightly_last_status",
            &["target"],
            &[target_id.as_str()],
            u64::from(entry.status.is_healthy()),
        );
    }
    write_metric_header(
        &mut out,
        "kitchen_nightly_last_run_timestamp_seconds",
        "Unix timestamp of the latest scheduled nightly check per target.",
        "gauge",
    );
    for (target_id, entry) in &nightly_state.targets {
        write_sample(
            &mut out,
            "kitchen_nightly_last_run_timestamp_seconds",
            &["target"],
            &[target_id.as_str()],
            entry.last_run_unix,
        );
    }
    write_metric_header(
        &mut out,
        "kitchen_nightly_failures_total",
        "Cumulative failed or errored scheduled nightly runs per target.",
        "counter",
    );
    for (target_id, entry) in &nightly_state.targets {
        write_sample(
            &mut out,
            "kitchen_nightly_failures_total",
            &["target"],
            &[target_id.as_str()],
            entry.total_failures,
        );
    }
    write_metric_header(
        &mut out,
        "kitchen_nightly_consecutive_failures",
        "Consecutive failing scheduled nightly runs per target.",
        "gauge",
    );
    for (target_id, entry) in &nightly_state.targets {
        write_sample(
            &mut out,
            "kitchen_nightly_consecutive_failures",
            &["target"],
            &[target_id.as_str()],
            u64::from(entry.consecutive_failures),
        );
    }

    // Per-phase verification duration & skipped-phase telemetry (LAB-167).
    let mut phase_dur: BTreeMap<(&str, &str, &str), (f64, u64)> = BTreeMap::new();
    let mut phase_skipped: BTreeMap<(&str, &str, &str), u64> = BTreeMap::new();
    for row in &snap.phase_telemetry {
        let key = (
            row.target_id.as_str(),
            row.stage_key.as_str(),
            row.phase_name.as_str(),
        );
        if row.executed_count > 0 {
            let secs = (row.duration_ms_sum as f64) / 1000.0;
            phase_dur.insert(key, (secs, row.executed_count));
        }
        if row.skipped_count > 0 {
            phase_skipped.insert(key, row.skipped_count);
        }
    }
    write_metric_header(
        &mut out,
        "kitchen_verification_phase_duration_seconds",
        "Elapsed duration of executed verification phases by target, stage, and phase.",
        "summary",
    );
    for (&(target, stage, phase), &(secs, _)) in &phase_dur {
        write_sample(
            &mut out,
            "kitchen_verification_phase_duration_seconds_sum",
            &["target", "stage", "phase"],
            &[target, stage, phase],
            format_args!("{secs:.3}"),
        );
    }
    for (&(target, stage, phase), &(_, count)) in &phase_dur {
        write_sample(
            &mut out,
            "kitchen_verification_phase_duration_seconds_count",
            &["target", "stage", "phase"],
            &[target, stage, phase],
            count,
        );
    }
    write_metric_header(
        &mut out,
        "kitchen_verification_phases_skipped_total",
        "Verification phases skipped by scope planning per target, stage, and phase.",
        "counter",
    );
    for (&(target, stage, phase), &val) in &phase_skipped {
        write_sample(
            &mut out,
            "kitchen_verification_phases_skipped_total",
            &["target", "stage", "phase"],
            &[target, stage, phase],
            val,
        );
    }

    let pool_dir = gate_pool_dir();
    write_gate_pool_metrics(&mut out, pool_dir.as_deref(), heartbeat_unix);

    let wt_state =
        crate::worktree_hygiene::WorktreeHygieneState::from_setting(snap.worktree_hygiene);
    let mut wt_lines = Vec::with_capacity(18);
    crate::worktree_hygiene::append_prometheus_metrics_with_prefix(
        &mut wt_lines,
        "kitchen_worktree",
        &wt_state,
    );
    for line in wt_lines {
        out.push_str(&line);
        out.push('\n');
    }

    write_metric_header(
        &mut out,
        "kitchen_risk_gate_assessments_total",
        "Merge risk gate assessments by target, mode, status, effective risk tier, and eligibility.",
        "counter",
    );
    for row in &snap.risk_gate_assessments {
        write_sample(
            &mut out,
            "kitchen_risk_gate_assessments_total",
            &["target", "mode", "status", "risk_tier", "eligible"],
            &[
                row.target_id.as_str(),
                row.mode.as_str(),
                row.status.as_str(),
                row.risk_tier.as_str(),
                if row.eligible { "true" } else { "false" },
            ],
            row.count,
        );
    }

    write_metric_header(
        &mut out,
        "kitchen_merge_outcomes_total",
        "Merged pull requests stratified by target, merge path (auto vs human), and risk-gate tier.",
        "counter",
    );
    for row in &snap.merge_outcome_calibration {
        write_sample(
            &mut out,
            "kitchen_merge_outcomes_total",
            &["target", "merge_path", "risk_tier"],
            &[
                row.target_id.as_str(),
                row.merge_path.as_str(),
                row.risk_tier.as_str(),
            ],
            row.merged_count,
        );
    }

    write_metric_header(
        &mut out,
        "kitchen_merge_reverts_total",
        "Reverted merged pull requests stratified by target, merge path (auto vs human), and risk-gate tier.",
        "counter",
    );
    for row in &snap.merge_outcome_calibration {
        write_sample(
            &mut out,
            "kitchen_merge_reverts_total",
            &["target", "merge_path", "risk_tier"],
            &[
                row.target_id.as_str(),
                row.merge_path.as_str(),
                row.risk_tier.as_str(),
            ],
            row.reverted_count,
        );
    }

    Ok((out, pairing.table(minimum_runs)))
}

const GATE_LANES: &[&str] = &["background", "exclusive", "ordinary"];

fn gate_pool_dir() -> Option<PathBuf> {
    if let Ok(explicit) = std::env::var("ORDER_UP_GATE_POOL_DIR") {
        if !explicit.is_empty() {
            return Some(PathBuf::from(explicit));
        }
    }
    let home = std::env::var_os("HOME")?;
    if home.is_empty() {
        return None;
    }
    Some(PathBuf::from(home).join(".local/state/lab-build/pool"))
}

/// Returns `true` when another process holds an exclusive `flock` on `file` (live gate/waiter).
/// Strictly read-only: if a non-blocking shared lock succeeds, it unlocks immediately and returns `false`.
fn is_exclusively_locked(file: &File) -> bool {
    let fd = file.as_raw_fd();
    loop {
        // SAFETY: `fd` is owned by the open `file`.
        let rc = unsafe { libc::flock(fd, libc::LOCK_SH | libc::LOCK_NB) };
        if rc == 0 {
            // SAFETY: releasing the shared lock we just acquired.
            unsafe {
                libc::flock(fd, libc::LOCK_UN);
            }
            return false;
        }
        let err = std::io::Error::last_os_error();
        if err.kind() == std::io::ErrorKind::Interrupted {
            continue;
        }
        return err.kind() == std::io::ErrorKind::WouldBlock;
    }
}

fn write_gate_pool_metrics(out: &mut String, pool_dir: Option<&Path>, now_unix: f64) {
    let mut running_count: BTreeMap<&str, u64> = GATE_LANES.iter().map(|&l| (l, 0)).collect();
    let mut oldest_running: BTreeMap<&str, f64> = GATE_LANES.iter().map(|&l| (l, 0.0)).collect();
    let mut waiting_count: u64 = 0;
    let mut oldest_waiting: f64 = 0.0;

    if let Some(dir) = pool_dir {
        if let Ok(entries) = std::fs::read_dir(dir) {
            for entry in entries.filter_map(Result::ok) {
                let path = entry.path();
                let Some(name) = path.file_name().and_then(|n| n.to_str()) else {
                    continue;
                };
                let is_claim = name.starts_with("claim-") && name.ends_with(".json");
                let is_wait = name.starts_with("wait-") && name.ends_with(".json");
                if !is_claim && !is_wait {
                    continue;
                }
                let Ok(file) = OpenOptions::new()
                    .read(true)
                    .custom_flags(libc::O_NONBLOCK | libc::O_NOFOLLOW)
                    .open(&path)
                else {
                    continue;
                };
                if !file
                    .metadata()
                    .map(|m| m.file_type().is_file())
                    .unwrap_or(false)
                {
                    continue;
                }
                if !is_exclusively_locked(&file) {
                    continue;
                }
                let mut body = String::new();
                if file.take(64 * 1024).read_to_string(&mut body).is_err() {
                    continue;
                }
                let Ok(Value::Object(map)) = serde_json::from_str::<Value>(&body) else {
                    continue;
                };
                if is_claim {
                    let lane = match map.get("lane").and_then(Value::as_str) {
                        Some("ordinary") => "ordinary",
                        Some("background") => "background",
                        _ => "exclusive",
                    };
                    *running_count.entry(lane).or_default() += 1;
                    if let Some(since) = map.get("admitted_at").and_then(Value::as_f64) {
                        let age = (now_unix - since).max(0.0);
                        let slot = oldest_running.entry(lane).or_default();
                        if age > *slot {
                            *slot = age;
                        }
                    }
                } else {
                    waiting_count += 1;
                    if let Some(since) = map.get("queued_at").and_then(Value::as_f64) {
                        let age = (now_unix - since).max(0.0);
                        if age > oldest_waiting {
                            oldest_waiting = age;
                        }
                    }
                }
            }
        }
    }

    write_metric_header(
        out,
        "lab_gate_running_count",
        "Active running lab-gate claims by lane.",
        "gauge",
    );
    for (&lane, &count) in &running_count {
        let _ = writeln!(out, "lab_gate_running_count{{lane=\"{lane}\"}} {count}");
    }

    write_metric_header(
        out,
        "lab_gate_oldest_running_seconds",
        "Age in seconds of the oldest active lab-gate claim by lane.",
        "gauge",
    );
    for (&lane, &age) in &oldest_running {
        let _ = writeln!(
            out,
            "lab_gate_oldest_running_seconds{{lane=\"{lane}\"}} {age:.1}"
        );
    }

    write_metric_header(
        out,
        "lab_gate_waiting_count",
        "Live waiting tickets in the lab-gate queue.",
        "gauge",
    );
    let _ = writeln!(out, "lab_gate_waiting_count {waiting_count}");

    write_metric_header(
        out,
        "lab_gate_oldest_waiting_seconds",
        "Age in seconds of the oldest waiting lab-gate ticket.",
        "gauge",
    );
    let _ = writeln!(out, "lab_gate_oldest_waiting_seconds {oldest_waiting:.1}");
}

/// Append read-only `lab-gate` pool metrics for Prometheus alerting on stuck gates or queue backlogs.
pub fn append_gate_pool_metrics(lines: &mut Vec<String>, pool_dir: Option<&Path>, now_unix: f64) {
    let mut buf = String::with_capacity(512);
    write_gate_pool_metrics(&mut buf, pool_dir, now_unix);
    lines.extend(buf.lines().map(str::to_owned));
}

pub(crate) fn model_labels<'a>(
    actor: Option<&Value>,
    providers: &BTreeMap<&'a str, BTreeSet<&'a str>>,
) -> Option<(&'a str, &'a str)> {
    let obj = actor?.as_object()?;
    let provider = obj.get("provider")?.as_str()?;
    let model = obj.get("model")?.as_str()?;
    match providers.get_key_value(provider) {
        None => Some(("other", "other")),
        Some((&prov_key, models)) => {
            Some((prov_key, models.get(model).copied().unwrap_or("other")))
        }
    }
}

/// Atomically write the Prometheus textfile with mode `0644`.
pub fn write_atomic(path: &Path, content: &str) -> Result<()> {
    let parent = path
        .parent()
        .ok_or_else(|| anyhow::anyhow!("metrics path must have a parent directory"))?;
    std::fs::create_dir_all(parent)?;
    let mut temp = tempfile::NamedTempFile::new_in(parent)?;
    temp.write_all(content.as_bytes())?;
    temp.flush()?;
    std::fs::set_permissions(temp.path(), std::fs::Permissions::from_mode(0o644))?;
    temp.persist(path)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn lock_ex(file: &File) {
        // SAFETY: `file` owns a valid open fd.
        let rc = unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) };
        assert_eq!(rc, 0, "expected exclusive flock in test");
    }

    fn unlock(file: &File) {
        // Explicit LOCK_UN releases the lock even if a sibling test thread is
        // between fork() and execve() with an inherited CLOEXEC fd duplicate.
        // SAFETY: `file` owns a valid open fd.
        let rc = unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_UN) };
        assert_eq!(rc, 0, "expected flock unlock in test");
    }

    #[test]
    fn gate_pool_metrics_report_live_claims_and_ignore_stale_unlocked_files() {
        let tmp = tempfile::tempdir().unwrap();
        let pool = tmp.path();

        // Live ordinary claim (running 120s).
        let live_claim_path = pool.join("claim-1-live.json");
        std::fs::write(
            &live_claim_path,
            r#"{"lane":"ordinary","admitted_at":1880.0}"#,
        )
        .unwrap();
        let live_claim = OpenOptions::new()
            .read(true)
            .open(&live_claim_path)
            .unwrap();
        lock_ex(&live_claim);

        // Stale unlocked exclusive claim (must be ignored).
        std::fs::write(
            pool.join("claim-2-stale.json"),
            r#"{"lane":"exclusive","admitted_at":100.0}"#,
        )
        .unwrap();

        // Live wait ticket (waiting 450s) and stale wait ticket.
        let live_wait_path = pool.join("wait-1-live.json");
        std::fs::write(&live_wait_path, r#"{"queued_at":1550.0}"#).unwrap();
        let live_wait = OpenOptions::new().read(true).open(&live_wait_path).unwrap();
        lock_ex(&live_wait);
        std::fs::write(pool.join("wait-2-stale.json"), r#"{"queued_at":10.0}"#).unwrap();

        let mut lines = Vec::new();
        append_gate_pool_metrics(&mut lines, Some(pool), 2000.0);
        let text = lines.join("\n");

        assert!(
            text.contains("lab_gate_running_count{lane=\"ordinary\"} 1"),
            "{text}"
        );
        assert!(
            text.contains("lab_gate_running_count{lane=\"exclusive\"} 0"),
            "{text}"
        );
        assert!(
            text.contains("lab_gate_running_count{lane=\"background\"} 0"),
            "{text}"
        );
        assert!(
            text.contains("lab_gate_oldest_running_seconds{lane=\"ordinary\"} 120.0"),
            "{text}"
        );
        assert!(
            text.contains("lab_gate_oldest_running_seconds{lane=\"exclusive\"} 0.0"),
            "{text}"
        );
        assert!(text.contains("lab_gate_waiting_count 1"), "{text}");
        assert!(
            text.contains("lab_gate_oldest_waiting_seconds 450.0"),
            "{text}"
        );

        unlock(&live_claim);
        unlock(&live_wait);
        drop(live_claim);
        drop(live_wait);

        // Once locks release, all gauges drop to 0 without deleting files.
        let mut after = Vec::new();
        append_gate_pool_metrics(&mut after, Some(pool), 2000.0);
        let after_text = after.join("\n");
        assert!(
            after_text.contains("lab_gate_running_count{lane=\"ordinary\"} 0"),
            "{after_text}"
        );
        assert!(
            after_text.contains("lab_gate_waiting_count 0"),
            "{after_text}"
        );
        assert!(
            live_claim_path.exists(),
            "metrics export must stay read-only"
        );
    }

    #[tokio::test]
    async fn render_snapshot_exports_work_lesson_and_repeat_violation_metrics() {
        let tmp = tempfile::tempdir().unwrap();
        let db_path = tmp.path().join("runs.sqlite3");
        let (wdb, writer) = order_up_db::OrderUpWriteDb::open(&db_path, 16, None)
            .await
            .unwrap();
        wdb.record_work_lessons(vec![
            order_up_db::RecordWorkLessonRequest {
                id: Some("l1".to_owned()),
                target_id: "order-up".to_owned(),
                run_id: Some("r1".to_owned()),
                attempt: Some(1),
                issue_ref: Some("LAB-119".to_owned()),
                pr_url: None,
                source_kind: "review_finding".to_owned(),
                explicitness: "observed".to_owned(),
                scope: "area".to_owned(),
                rule_ref: Some("AGENTS.md#gate-hygiene".to_owned()),
                repeat_violation: true,
                deterministic_check_candidate: true,
                summary: "[major] Repeat violation".to_owned(),
                area: None,
                file_path: Some("crates/order-up-controller/src/pipeline.rs".to_owned()),
                created_at: None,
            },
            order_up_db::RecordWorkLessonRequest {
                id: Some("l2".to_owned()),
                target_id: "order-up".to_owned(),
                run_id: Some("r1".to_owned()),
                attempt: Some(1),
                issue_ref: Some("LAB-119".to_owned()),
                pr_url: None,
                source_kind: "review_finding".to_owned(),
                explicitness: "observed".to_owned(),
                scope: "repo".to_owned(),
                rule_ref: None,
                repeat_violation: false,
                deterministic_check_candidate: false,
                summary: "[minor] Non-repeat finding".to_owned(),
                area: None,
                file_path: None,
                created_at: None,
            },
            order_up_db::RecordWorkLessonRequest {
                id: Some("l3".to_owned()),
                target_id: "order-up".to_owned(),
                run_id: Some("r1".to_owned()),
                attempt: Some(1),
                issue_ref: Some("LAB-119".to_owned()),
                pr_url: None,
                source_kind: "gate_retry".to_owned(),
                explicitness: "observed".to_owned(),
                scope: "repo".to_owned(),
                rule_ref: None,
                repeat_violation: false,
                deterministic_check_candidate: true,
                summary: "Gate retry".to_owned(),
                area: None,
                file_path: None,
                created_at: None,
            },
        ])
        .await
        .unwrap();

        let text = render_snapshot(&wdb.read_handle(), 1_700_000_000.0)
            .await
            .unwrap();
        assert!(
            text.contains(
                "kitchen_work_lessons_total{target=\"order-up\",source_kind=\"review_finding\"} 2"
            ),
            "{text}"
        );
        assert!(
            text.contains(
                "kitchen_work_lessons_total{target=\"order-up\",source_kind=\"gate_retry\"} 1"
            ),
            "{text}"
        );
        assert!(
            text.contains("kitchen_review_repeat_violations_total{target=\"order-up\"} 1"),
            "{text}"
        );
        assert!(
            text.contains("kitchen_review_repeat_violation_rate{target=\"order-up\"} 0.5000"),
            "{text}"
        );
        assert!(
            text.contains("kitchen_deterministic_check_candidates_total{target=\"order-up\"} 2"),
            "{text}"
        );

        wdb.record_session_usage(order_up_db::RecordSessionUsageRequest {
            id: Some("r1:1:implement:s1".to_owned()),
            target_id: "order-up".to_owned(),
            run_id: "r1".to_owned(),
            attempt: 1,
            role: "implement".to_owned(),
            provider: "codex".to_owned(),
            model: "gpt-6.2-sol".to_owned(),
            input_tokens: 50_000,
            output_tokens: 2_000,
            cached_tokens: 40_000,
            cache_write_tokens: 0,
            total_tokens: 92_000,
            cost_usd: 0.25,
            duration_secs: Some(90),
            tool_calls: 15,
            tool_errors: 1,
            repeated_file_reads: 2,
            files_changed: 3,
            insertions: 60,
            deletions: 10,
            efficiency_rating: None,
            efficiency_suggestions: 0,
            created_at: None,
        })
        .await
        .unwrap();
        wdb.record_session_usage(order_up_db::RecordSessionUsageRequest {
            id: Some("r1:1:review:s2".to_owned()),
            target_id: "order-up".to_owned(),
            run_id: "r1".to_owned(),
            attempt: 1,
            role: "review".to_owned(),
            provider: "claude".to_owned(),
            model: "claude-opus-5".to_owned(),
            input_tokens: 18_000,
            output_tokens: 900,
            cached_tokens: 8_000,
            cache_write_tokens: 2_000,
            total_tokens: 28_900,
            cost_usd: 0.125,
            duration_secs: Some(30),
            tool_calls: 4,
            tool_errors: 0,
            repeated_file_reads: 0,
            files_changed: 3,
            insertions: 60,
            deletions: 10,
            efficiency_rating: Some("wasteful".to_owned()),
            efficiency_suggestions: 2,
            created_at: None,
        })
        .await
        .unwrap();

        let text_with_usage = render_snapshot(&wdb.read_handle(), 1_700_000_000.0)
            .await
            .unwrap();
        assert!(
            text_with_usage.contains(
                "kitchen_session_tokens_total{target=\"order-up\",role=\"implement\",provider=\"codex\",kind=\"input\"} 50000"
            ),
            "{text_with_usage}"
        );
        assert!(
            text_with_usage.contains(
                "kitchen_session_cost_usd_total{target=\"order-up\",role=\"implement\",provider=\"codex\"} 0.250000"
            ),
            "{text_with_usage}"
        );
        assert!(
            text_with_usage.contains(
                "kitchen_efficiency_reviews_total{target=\"order-up\",rating=\"wasteful\"} 1"
            ),
            "{text_with_usage}"
        );
        assert!(
            text_with_usage.contains("kitchen_efficiency_suggestions_total{target=\"order-up\"} 2"),
            "{text_with_usage}"
        );

        let shutdown = tokio_util::sync::CancellationToken::new();
        shutdown.cancel();
        writer.run(shutdown).await.unwrap();
    }

    #[tokio::test]
    async fn render_snapshot_exports_worktree_hygiene_metrics() {
        let tmp = tempfile::tempdir().unwrap();
        let db_path = tmp.path().join("runs.sqlite3");
        let (wdb, writer) = order_up_db::OrderUpWriteDb::open(&db_path, 16, None)
            .await
            .unwrap();

        let empty_text = render_snapshot(&wdb.read_handle(), 1_700_000_000.0)
            .await
            .unwrap();
        assert!(
            empty_text.contains("kitchen_worktree_pruned_total 0"),
            "{empty_text}"
        );
        assert!(
            empty_text.contains("kitchen_worktree_trash_reclaimed_bytes_total 0"),
            "{empty_text}"
        );
        assert!(
            empty_text.contains("kitchen_worktree_gc_purged_total 0"),
            "{empty_text}"
        );
        assert!(
            empty_text.contains("kitchen_worktree_hygiene_errors_total 0"),
            "{empty_text}"
        );
        assert!(
            !empty_text.contains("order_up_worktree_"),
            "kitchen.prom must use kitchen_worktree_* prefix to avoid cross-job double counting: {empty_text}"
        );

        let state = crate::worktree_hygiene::WorktreeHygieneState {
            next_sweep_unix: 1_700_021_600,
            last_sweep_unix: Some(1_700_000_000),
            last_disk_pressure_sweep_unix: None,
            fail_count: 0,
            last_error: None,
            pruned_total: 7,
            trash_reclaimed_bytes_total: 65_536,
            gc_purged_total: 4,
            errors_total: 1,
        };
        wdb.set_setting(
            crate::worktree_hygiene::WORKTREE_HYGIENE_SETTING_KEY.to_owned(),
            serde_json::to_value(&state).unwrap(),
        )
        .await
        .unwrap();

        let populated = render_snapshot(&wdb.read_handle(), 1_700_000_000.0)
            .await
            .unwrap();
        assert!(
            populated.contains("kitchen_worktree_pruned_total 7"),
            "{populated}"
        );
        assert!(
            populated.contains("kitchen_worktree_trash_reclaimed_bytes_total 65536"),
            "{populated}"
        );
        assert!(
            populated.contains("kitchen_worktree_gc_purged_total 4"),
            "{populated}"
        );
        assert!(
            populated.contains("kitchen_worktree_hygiene_errors_total 1"),
            "{populated}"
        );
        assert!(
            populated.contains("kitchen_worktree_last_sweep_timestamp_seconds 1700000000"),
            "{populated}"
        );
        assert!(!populated.contains("order_up_worktree_"), "{populated}");

        let shutdown = tokio_util::sync::CancellationToken::new();
        shutdown.cancel();
        writer.run(shutdown).await.unwrap();
    }

    #[tokio::test]
    async fn render_snapshot_exports_nightly_and_verification_phase_telemetry_metrics() {
        let tmp = tempfile::tempdir().unwrap();
        let db_path = tmp.path().join("nightly_phase.sqlite3");
        let (wdb, writer) = order_up_db::OrderUpWriteDb::open(&db_path, 32, None)
            .await
            .unwrap();
        let shutdown = tokio_util::sync::CancellationToken::new();
        let shutdown_bg = shutdown.clone();
        let writer_handle = tokio::spawn(async move {
            let _ = writer.run(shutdown_bg).await;
        });

        let mut nightly = order_up_core::nightly::NightlySweepState::default();
        nightly.record_run(order_up_core::nightly::NightlyTargetRunUpdate {
            target_id: "ok-repo".into(),
            repository: "example/ok".into(),
            branch: "main".into(),
            status: order_up_core::nightly::NightlyStatus::Passed,
            head: Some("a".repeat(40)),
            stages: vec!["flake-check".into()],
            failed_stage: None,
            summary: None,
            duration_ms: Some(12_000),
            log_path: None,
            now_unix: 1_765_550_000,
            now_iso: "2026-12-12T10:00:00+00:00".into(),
            interval_secs: 86_400,
        });
        nightly.record_run(order_up_core::nightly::NightlyTargetRunUpdate {
            target_id: "red-repo".into(),
            repository: "example/red".into(),
            branch: "main".into(),
            status: order_up_core::nightly::NightlyStatus::Failed,
            head: Some("b".repeat(40)),
            stages: vec!["flake-check".into()],
            failed_stage: Some("flake-check".into()),
            summary: Some("vm failed".into()),
            duration_ms: Some(30_000),
            log_path: None,
            now_unix: 1_765_550_100,
            now_iso: "2026-12-12T10:01:40+00:00".into(),
            interval_secs: 86_400,
        });
        nightly.record_run(order_up_core::nightly::NightlyTargetRunUpdate {
            target_id: "red-repo".into(),
            repository: "example/red".into(),
            branch: "main".into(),
            status: order_up_core::nightly::NightlyStatus::Error,
            head: None,
            stages: Vec::new(),
            failed_stage: None,
            summary: Some("timeout".into()),
            duration_ms: Some(5_000),
            log_path: None,
            now_unix: 1_765_550_400,
            now_iso: "2026-12-12T10:06:40+00:00".into(),
            interval_secs: 86_400,
        });
        let nightly_val = serde_json::to_value(&nightly).unwrap();
        wdb.update_setting_atomic(
            order_up_core::nightly::NIGHTLY_SWEEP_SETTING_KEY.to_owned(),
            move |_| Ok((nightly_val.clone(), ())),
        )
        .await
        .unwrap();

        wdb.record_phase_telemetry(vec![
            order_up_db::RecordPhaseTelemetryRequest {
                target_id: "ok-repo".into(),
                repository: "example/ok".into(),
                source: order_up_core::land_queue::PhaseTelemetrySource::LandQueue,
                tier: "scoped".into(),
                stage_key: "gate".into(),
                phase_name: "rust".into(),
                outcome: order_up_core::land_queue::PhaseTelemetryOutcome::Passed,
                duration_ms: 2_500,
                skip_reason: None,
                run_id: Some("r-1".into()),
                pr_number: Some(9),
                head_sha: None,
            },
            order_up_db::RecordPhaseTelemetryRequest {
                target_id: "ok-repo".into(),
                repository: "example/ok".into(),
                source: order_up_core::land_queue::PhaseTelemetrySource::LandQueue,
                tier: "scoped".into(),
                stage_key: "gate".into(),
                phase_name: "ui".into(),
                outcome: order_up_core::land_queue::PhaseTelemetryOutcome::Skipped,
                duration_ms: 0,
                skip_reason: Some("no matching changed paths".into()),
                run_id: Some("r-1".into()),
                pr_number: Some(9),
                head_sha: None,
            },
        ])
        .await
        .unwrap();

        let text = render_snapshot(&wdb.read_handle(), 1_765_550_500.0)
            .await
            .unwrap();
        assert!(
            text.contains("kitchen_nightly_last_status{target=\"ok-repo\"} 1"),
            "{text}"
        );
        assert!(
            text.contains("kitchen_nightly_last_status{target=\"red-repo\"} 0"),
            "{text}"
        );
        assert!(
            text.contains(
                "kitchen_nightly_last_run_timestamp_seconds{target=\"ok-repo\"} 1765550000"
            ),
            "{text}"
        );
        assert!(
            text.contains("kitchen_nightly_failures_total{target=\"red-repo\"} 2"),
            "{text}"
        );
        assert!(
            text.contains("kitchen_nightly_consecutive_failures{target=\"red-repo\"} 2"),
            "{text}"
        );
        assert!(
            text.contains(
                "kitchen_verification_phase_duration_seconds_sum{target=\"ok-repo\",stage=\"gate\",phase=\"rust\"} 2.500"
            ),
            "{text}"
        );
        assert!(
            text.contains(
                "kitchen_verification_phase_duration_seconds_count{target=\"ok-repo\",stage=\"gate\",phase=\"rust\"} 1"
            ),
            "{text}"
        );
        assert!(
            text.contains(
                "kitchen_verification_phases_skipped_total{target=\"ok-repo\",stage=\"gate\",phase=\"ui\"} 1"
            ),
            "{text}"
        );

        shutdown.cancel();
        let _ = writer_handle.await;
    }
}
