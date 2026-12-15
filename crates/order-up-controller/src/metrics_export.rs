//! Prometheus textfile exporter.
//!
//! Renders bounded operational metrics from `runs.sqlite3`'s read-only pool and
//! atomically replaces `kitchen.prom` (mode `0644`) so node_exporter never sees
//! a partial file.

use std::collections::{BTreeMap, BTreeSet};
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

fn escape_label(value: &str) -> String {
    value
        .replace('\\', "\\\\")
        .replace('\n', "\\n")
        .replace('"', "\\\"")
}

fn format_samples(
    lines: &mut Vec<String>,
    name: &str,
    labels: &[&str],
    values: &BTreeMap<Vec<String>, String>,
) {
    for (key, val) in values {
        if labels.is_empty() {
            lines.push(format!("{name} {val}"));
        } else {
            let pairs: Vec<String> = labels
                .iter()
                .zip(key.iter())
                .map(|(l, v)| format!("{l}=\"{}\"", escape_label(v)))
                .collect();
            lines.push(format!("{name}{{{}}} {val}", pairs.join(",")));
        }
    }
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
    let mut pairing = crate::pairing::Pairings::default();

    let mut providers: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
    for (provider, model) in snap.assignment_models {
        providers.entry(provider).or_default().insert(model);
    }

    let mut targets: BTreeMap<String, (String, &'static str)> = BTreeMap::new();
    let mut reached: BTreeSet<(String, String)> = BTreeSet::new();
    let mut open_prs: BTreeMap<String, u64> = BTreeMap::new();
    let mut queue: BTreeMap<String, u64> = QUEUES.iter().map(|s| ((*s).to_owned(), 0)).collect();

    for row in snap.runs {
        let kind = if row.stage_id.is_empty() {
            "implement"
        } else {
            "stage"
        };
        targets.insert(row.id.clone(), (row.target_id.clone(), kind));
        reached.insert((row.id, row.stage.clone()));
        if row.stage == "pr_open" {
            *open_prs.entry(row.target_id).or_default() += 1;
        }
        if QUEUES.contains(&row.stage.as_str()) && row.cancel == 0 {
            *queue.entry(row.stage).or_default() += 1;
        }
    }

    let mut times: BTreeMap<(String, i64), BTreeMap<String, OffsetDateTime>> = BTreeMap::new();
    for row in snap.transitions {
        reached.insert((row.run_id.clone(), row.stage.clone()));
        if let Some(raw) = row.stamp {
            if let Ok(ts) = OffsetDateTime::parse(&raw, &Rfc3339) {
                times
                    .entry((row.run_id, row.attempt))
                    .or_default()
                    .insert(row.stage, ts);
            }
        }
    }

    let mut github_created: BTreeMap<(String, i64), OffsetDateTime> = BTreeMap::new();
    for row in snap.published_pr_times {
        if let Ok(ts) = OffsetDateTime::parse(&row.created_at, &Rfc3339) {
            github_created.insert((row.run_id, row.attempt), ts);
        }
    }

    let mut outcomes: BTreeMap<Vec<String>, u64> = BTreeMap::new();
    for (run_id, stage) in &reached {
        if OUTCOMES.contains(&stage.as_str()) {
            if let Some((target, kind)) = targets.get(run_id) {
                *outcomes
                    .entry(vec![target.clone(), (*kind).to_owned(), stage.clone()])
                    .or_default() += 1;
            }
        }
    }

    let mut duration_sum: BTreeMap<Vec<String>, f64> = BTreeMap::new();
    let mut duration_count: BTreeMap<Vec<String>, u64> = BTreeMap::new();
    for ((run_id, attempt), stamps) in &times {
        let Some((target, _)) = targets.get(run_id) else {
            continue;
        };
        for &(start, finish, span) in SPANS {
            let since = if span == "pr_to_merge" {
                github_created
                    .get(&(run_id.clone(), *attempt))
                    .or_else(|| stamps.get(start))
            } else {
                stamps.get(start)
            };
            if let (Some(s), Some(f)) = (since, stamps.get(finish)) {
                let secs = (*f - *s).as_seconds_f64();
                if secs >= 0.0 {
                    let key = vec![target.clone(), span.to_owned()];
                    *duration_sum.entry(key.clone()).or_default() += secs;
                    *duration_count.entry(key).or_default() += 1;
                }
            }
        }
    }

    let mut round_counts: BTreeMap<Vec<String>, u64> = BTreeMap::new();
    let mut verdicts: BTreeMap<Vec<String>, u64> = BTreeMap::new();
    let mut first_pass: BTreeMap<Vec<String>, u64> = BTreeMap::new();
    let mut coders: BTreeMap<Vec<String>, u64> = BTreeMap::new();
    let mut reviewers: BTreeMap<Vec<String>, u64> = BTreeMap::new();
    let mut explicit_attempts: BTreeSet<(String, i64)> = BTreeSet::new();
    let mut legacy_authors: BTreeMap<(String, i64), Vec<String>> = BTreeMap::new();

    for row in snap.rounds {
        if let Some((target, _)) = targets.get(&row.run_id) {
            pairing.observe(&row, target, &providers);
        }
        let run_id = row.run_id;
        let Some((target, _)) = targets.get(&run_id) else {
            continue;
        };
        let attempt = row.attempt;
        let round = row.round;
        let kind = row.kind;
        let outcome = row.outcome;
        let rev_provider = row.reviewer_provider;
        let detail = row.detail;

        if kind != "coder_assignment" && kind != "provider_failure" {
            *round_counts
                .entry(vec![target.clone(), kind.clone()])
                .or_default() += 1;
        }
        if kind == "full" && attempt == 1 && round == 1 && outcome.as_deref() == Some("pass") {
            *first_pass.entry(vec![target.clone()]).or_default() += 1;
        }
        if kind == "review" {
            if let (Some(rp), Some(oc)) = (&rev_provider, &outcome) {
                if matches!(oc.as_str(), "pass" | "changes" | "escalate") {
                    *verdicts
                        .entry(vec![target.clone(), rp.clone(), oc.clone()])
                        .or_default() += 1;
                }
            }
        }
        if !matches!(
            kind.as_str(),
            "coder_assignment" | "review" | "provider_failure"
        ) {
            continue;
        }
        let Some(record) = detail
            .as_deref()
            .and_then(|d| serde_json::from_str::<Value>(d).ok())
            .filter(|v| v.get("assignment_version").and_then(Value::as_i64) == Some(1))
        else {
            continue;
        };
        let Some((cp, cm)) = model_labels(record.get("coder"), &providers) else {
            continue;
        };
        let role = record
            .get("role")
            .and_then(Value::as_str)
            .unwrap_or_default();
        if kind == "coder_assignment" && role == "implement" {
            *coders.entry(vec![target.clone(), cp, cm]).or_default() += 1;
            explicit_attempts.insert((run_id, attempt));
        } else if matches!(kind.as_str(), "review" | "provider_failure")
            && matches!(role, "review" | "second-review")
        {
            let independence = record
                .get("independence")
                .and_then(Value::as_str)
                .unwrap_or_default();
            if let Some((rp, rm)) = model_labels(record.get("reviewer"), &providers) {
                if matches!(
                    independence,
                    "other-provider" | "other-model" | "fresh-session"
                ) {
                    *reviewers
                        .entry(vec![
                            target.clone(),
                            cp.clone(),
                            cm.clone(),
                            rp,
                            rm,
                            role.to_owned(),
                            independence.to_owned(),
                        ])
                        .or_default() += 1;
                    legacy_authors.insert((run_id, attempt), vec![target.clone(), cp, cm]);
                }
            }
        }
    }
    for (attempt_key, author_labels) in legacy_authors {
        if !explicit_attempts.contains(&attempt_key) {
            *coders.entry(author_labels).or_default() += 1;
        }
    }

    let hold_enabled: bool = snap
        .execution_hold
        .as_ref()
        .and_then(|v| v.get("enabled").and_then(Value::as_bool))
        .unwrap_or(false);

    let mut lines = Vec::new();
    let emit_u64 = |lines: &mut Vec<String>,
                    name: &str,
                    help: &str,
                    metric_type: &str,
                    labels: &[&str],
                    map: &BTreeMap<Vec<String>, u64>| {
        lines.push(format!("# HELP {name} {help}"));
        lines.push(format!("# TYPE {name} {metric_type}"));
        let formatted: BTreeMap<Vec<String>, String> = map
            .iter()
            .map(|(k, v)| (k.clone(), v.to_string()))
            .collect();
        format_samples(lines, name, labels, &formatted);
    };

    emit_u64(
        &mut lines,
        "kitchen_runs_total",
        "Runs that reached each outcome.",
        "counter",
        &["target", "kind", "outcome"],
        &outcomes,
    );
    emit_u64(
        &mut lines,
        "kitchen_verification_first_pass_total",
        "Runs passing their first full verification.",
        "counter",
        &["target"],
        &first_pass,
    );
    emit_u64(
        &mut lines,
        "kitchen_rounds_total",
        "Recorded rounds.",
        "counter",
        &["target", "kind"],
        &round_counts,
    );
    emit_u64(
        &mut lines,
        "kitchen_review_verdicts_total",
        "Completed reviews by provider and verdict.",
        "counter",
        &["target", "reviewer_provider", "verdict"],
        &verdicts,
    );
    emit_u64(
        &mut lines,
        "kitchen_coding_assignments_total",
        "Coding assignments by selected provider and model.",
        "counter",
        &["target", "coder_provider", "coder_model"],
        &coders,
    );
    for (labels, count) in &pairing.secondary {
        *reviewers.entry(labels.clone()).or_default() += count;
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
        emit_u64(
            &mut lines,
            name,
            help,
            "counter",
            &[
                "target",
                "coder_provider",
                "coder_model",
                "reviewer_provider",
                "reviewer_model",
                "role",
                "independence",
                label,
            ],
            data,
        );
    }
    emit_u64(
        &mut lines,
        "kitchen_review_assignments_total",
        "Review assignments by coder, reviewer and independence level.",
        "counter",
        &[
            "target",
            "coder_provider",
            "coder_model",
            "reviewer_provider",
            "reviewer_model",
            "role",
            "independence",
        ],
        &reviewers,
    );

    let open_prs_map: BTreeMap<Vec<String>, u64> =
        open_prs.into_iter().map(|(k, v)| (vec![k], v)).collect();
    emit_u64(
        &mut lines,
        "kitchen_prs_open",
        "Runs awaiting PR disposition.",
        "gauge",
        &["target"],
        &open_prs_map,
    );

    let queue_map: BTreeMap<Vec<String>, u64> =
        queue.into_iter().map(|(k, v)| (vec![k], v)).collect();
    emit_u64(
        &mut lines,
        "kitchen_queue_depth",
        "Pending runs by queue.",
        "gauge",
        &["stage"],
        &queue_map,
    );

    lines.push("# HELP kitchen_hold_enabled Whether dispatch is on hold.".to_owned());
    lines.push("# TYPE kitchen_hold_enabled gauge".to_owned());
    lines.push(format!(
        "kitchen_hold_enabled {}",
        usize::from(hold_enabled)
    ));

    lines.push(
        "# HELP kitchen_controller_heartbeat_timestamp_seconds Unix time of the latest controller heartbeat."
            .to_owned(),
    );
    lines.push("# TYPE kitchen_controller_heartbeat_timestamp_seconds gauge".to_owned());
    lines.push(format!(
        "kitchen_controller_heartbeat_timestamp_seconds {heartbeat_unix}"
    ));

    lines.push(
        "# HELP kitchen_cycle_seconds Elapsed time between recorded stages of an attempt."
            .to_owned(),
    );
    lines.push("# TYPE kitchen_cycle_seconds summary".to_owned());
    let sum_fmt: BTreeMap<Vec<String>, String> = duration_sum
        .into_iter()
        .map(|(k, v)| (k, format!("{v:.3}")))
        .collect();
    format_samples(
        &mut lines,
        "kitchen_cycle_seconds_sum",
        &["target", "span"],
        &sum_fmt,
    );
    let cnt_fmt: BTreeMap<Vec<String>, String> = duration_count
        .into_iter()
        .map(|(k, v)| (k, v.to_string()))
        .collect();
    format_samples(
        &mut lines,
        "kitchen_cycle_seconds_count",
        &["target", "span"],
        &cnt_fmt,
    );

    // Median start-to-first-quick per target.
    let mut quick_durations: BTreeMap<String, Vec<f64>> = BTreeMap::new();
    for (target, secs) in snap.first_quick_seconds {
        quick_durations
            .entry(target)
            .or_default()
            .push((secs * 1000.0).round() / 1000.0);
    }
    lines.push(
        "# HELP kitchen_start_to_first_quick_seconds Median time from preparation to the first completed quick phase per attempt."
            .to_owned(),
    );
    lines.push("# TYPE kitchen_start_to_first_quick_seconds gauge".to_owned());
    let mut medians = BTreeMap::new();
    for (target, mut vals) in quick_durations {
        vals.sort_by(|a, b| a.total_cmp(b));
        let mid = vals.len() / 2;
        let med = if vals.len() % 2 == 1 {
            vals[mid]
        } else {
            (vals[mid - 1] + vals[mid]) / 2.0
        };
        medians.insert(vec![target], format!("{med:.3}"));
    }
    format_samples(
        &mut lines,
        "kitchen_start_to_first_quick_seconds",
        &["target"],
        &medians,
    );

    // Paseo release gauges from stored setting.
    let paseo_state = snap.paseo_release;
    let running = paseo_state
        .as_ref()
        .and_then(|v| v.get("running").and_then(Value::as_str))
        .unwrap_or("unknown");
    let verified = paseo_state
        .as_ref()
        .and_then(|v| v.get("verified").and_then(Value::as_str))
        .unwrap_or("0.17.4");
    let verified_match = paseo_state
        .as_ref()
        .and_then(|v| v.get("verified_match").and_then(Value::as_bool))
        .unwrap_or(false);
    let refused_clients = paseo_state
        .as_ref()
        .and_then(|v| v.get("refused_clients").and_then(Value::as_array))
        .map_or(0, Vec::len);

    lines.push(
        "# HELP kitchen_paseo_version_info Running Paseo release and the release order up was verified against."
            .to_owned(),
    );
    lines.push("# TYPE kitchen_paseo_version_info gauge".to_owned());
    lines.push(format!(
        "kitchen_paseo_version_info{{running=\"{}\",verified=\"{}\"}} 1",
        escape_label(running),
        escape_label(verified)
    ));
    lines.push(
        "# HELP kitchen_paseo_verified Whether the running Paseo matches the verified release."
            .to_owned(),
    );
    lines.push("# TYPE kitchen_paseo_verified gauge".to_owned());
    lines.push(format!(
        "kitchen_paseo_verified {}",
        usize::from(verified_match)
    ));
    lines.push(
        "# HELP kitchen_paseo_clients_refused Connected apps the inbox plugin range excludes, which are shown no screens."
            .to_owned(),
    );
    lines.push("# TYPE kitchen_paseo_clients_refused gauge".to_owned());
    lines.push(format!("kitchen_paseo_clients_refused {refused_clients}"));

    // Work-lesson and repeat-violation metrics (LAB-119).
    let mut lessons_by_target_kind: BTreeMap<Vec<String>, u64> = BTreeMap::new();
    let mut repeat_violations_by_target: BTreeMap<String, u64> = BTreeMap::new();
    let mut review_findings_by_target: BTreeMap<String, u64> = BTreeMap::new();
    let mut review_repeats_by_target: BTreeMap<String, u64> = BTreeMap::new();
    let mut total_by_target: BTreeMap<String, u64> = BTreeMap::new();
    let mut deterministic_by_target: BTreeMap<String, u64> = BTreeMap::new();

    for row in &snap.work_lessons {
        *lessons_by_target_kind
            .entry(vec![row.target_id.clone(), row.source_kind.clone()])
            .or_default() += row.total;
        *total_by_target.entry(row.target_id.clone()).or_default() += row.total;
        *repeat_violations_by_target
            .entry(row.target_id.clone())
            .or_default() += row.repeat_violations;
        *deterministic_by_target
            .entry(row.target_id.clone())
            .or_default() += row.deterministic_check_candidates;
        if row.source_kind == "review_finding" {
            *review_findings_by_target
                .entry(row.target_id.clone())
                .or_default() += row.total;
            *review_repeats_by_target
                .entry(row.target_id.clone())
                .or_default() += row.repeat_violations;
        }
    }

    emit_u64(
        &mut lines,
        "kitchen_work_lessons_total",
        "Structured Orderup work lessons recorded by target and source kind.",
        "counter",
        &["target", "source_kind"],
        &lessons_by_target_kind,
    );

    let repeat_map: BTreeMap<Vec<String>, u64> = repeat_violations_by_target
        .iter()
        .map(|(k, v)| (vec![k.clone()], *v))
        .collect();
    emit_u64(
        &mut lines,
        "kitchen_review_repeat_violations_total",
        "Recorded work lessons tagged as repeat violations by target.",
        "counter",
        &["target"],
        &repeat_map,
    );

    lines.push(
        "# HELP kitchen_review_repeat_violation_rate Fraction of review findings (or recorded lessons) tagged as repeat violations by target."
            .to_owned(),
    );
    lines.push("# TYPE kitchen_review_repeat_violation_rate gauge".to_owned());
    let mut rate_map: BTreeMap<Vec<String>, String> = BTreeMap::new();
    for (target, total) in &total_by_target {
        let review_findings = review_findings_by_target.get(target).copied().unwrap_or(0);
        let rate = if review_findings > 0 {
            let review_repeats = review_repeats_by_target.get(target).copied().unwrap_or(0);
            review_repeats as f64 / review_findings as f64
        } else if *total > 0 {
            let repeats = repeat_violations_by_target
                .get(target)
                .copied()
                .unwrap_or(0);
            repeats as f64 / *total as f64
        } else {
            0.0
        };
        rate_map.insert(vec![target.clone()], format!("{rate:.4}"));
    }
    format_samples(
        &mut lines,
        "kitchen_review_repeat_violation_rate",
        &["target"],
        &rate_map,
    );

    let det_map: BTreeMap<Vec<String>, u64> = deterministic_by_target
        .into_iter()
        .map(|(k, v)| (vec![k], v))
        .collect();
    emit_u64(
        &mut lines,
        "kitchen_deterministic_check_candidates_total",
        "Work lessons flagged as candidates for deterministic verification checks by target.",
        "counter",
        &["target"],
        &det_map,
    );

    // Per-session token usage, cost, and advisory efficiency metrics (LAB-126).
    let mut session_tokens: BTreeMap<Vec<String>, u64> = BTreeMap::new();
    let mut session_cost_usd: BTreeMap<Vec<String>, f64> = BTreeMap::new();
    let mut efficiency_suggestions_by_target: BTreeMap<String, u64> = BTreeMap::new();
    for row in &snap.session_usage {
        for (kind, val) in [
            ("input", row.input_tokens),
            ("output", row.output_tokens),
            ("cached", row.cached_tokens),
            ("cache_write", row.cache_write_tokens),
        ] {
            if val > 0 {
                *session_tokens
                    .entry(vec![
                        row.target_id.clone(),
                        row.role.clone(),
                        row.provider.clone(),
                        kind.to_owned(),
                    ])
                    .or_default() += val;
            }
        }
        if row.cost_usd.is_finite() && row.cost_usd > 0.0 {
            *session_cost_usd
                .entry(vec![
                    row.target_id.clone(),
                    row.role.clone(),
                    row.provider.clone(),
                ])
                .or_default() += row.cost_usd;
        }
        if row.efficiency_suggestions > 0 {
            *efficiency_suggestions_by_target
                .entry(row.target_id.clone())
                .or_default() += row.efficiency_suggestions;
        }
    }
    emit_u64(
        &mut lines,
        "kitchen_session_tokens_total",
        "Recorded agent session tokens by target, role, provider, and token kind.",
        "counter",
        &["target", "role", "provider", "kind"],
        &session_tokens,
    );
    lines.push(
        "# HELP kitchen_session_cost_usd_total Recorded agent session USD cost by target, role, and provider."
            .to_owned(),
    );
    lines.push("# TYPE kitchen_session_cost_usd_total counter".to_owned());
    let cost_samples: BTreeMap<Vec<String>, String> = session_cost_usd
        .into_iter()
        .map(|(k, v)| (k, format!("{v:.6}")))
        .collect();
    format_samples(
        &mut lines,
        "kitchen_session_cost_usd_total",
        &["target", "role", "provider"],
        &cost_samples,
    );

    let mut eff_ratings_map: BTreeMap<Vec<String>, u64> = BTreeMap::new();
    for row in &snap.efficiency_ratings {
        *eff_ratings_map
            .entry(vec![row.target_id.clone(), row.rating.clone()])
            .or_default() += row.count;
    }
    emit_u64(
        &mut lines,
        "kitchen_efficiency_reviews_total",
        "Independent reviews by target and advisory token-efficiency rating.",
        "counter",
        &["target", "rating"],
        &eff_ratings_map,
    );
    let eff_sug_map: BTreeMap<Vec<String>, u64> = efficiency_suggestions_by_target
        .into_iter()
        .map(|(k, v)| (vec![k], v))
        .collect();
    emit_u64(
        &mut lines,
        "kitchen_efficiency_suggestions_total",
        "Advisory token-efficiency and agent-setup suggestions emitted by reviewers by target.",
        "counter",
        &["target"],
        &eff_sug_map,
    );

    // Fleet-wide scheduled nightly runner metrics (LAB-167).
    let nightly_state = order_up_core::nightly::NightlySweepState::from_setting(snap.nightly_sweep);
    let mut nightly_last_status: BTreeMap<Vec<String>, u64> = BTreeMap::new();
    let mut nightly_last_run: BTreeMap<Vec<String>, String> = BTreeMap::new();
    let mut nightly_failures_total: BTreeMap<Vec<String>, u64> = BTreeMap::new();
    let mut nightly_consecutive_failures: BTreeMap<Vec<String>, u64> = BTreeMap::new();
    for (target_id, entry) in &nightly_state.targets {
        let key = vec![target_id.clone()];
        nightly_last_status.insert(key.clone(), u64::from(entry.status.is_healthy()));
        nightly_last_run.insert(key.clone(), entry.last_run_unix.to_string());
        nightly_failures_total.insert(key.clone(), entry.total_failures);
        nightly_consecutive_failures.insert(key, u64::from(entry.consecutive_failures));
    }
    emit_u64(
        &mut lines,
        "kitchen_nightly_last_status",
        "Latest scheduled nightly check status per target (1 = passed, 0 = failed/error).",
        "gauge",
        &["target"],
        &nightly_last_status,
    );
    lines.push(
        "# HELP kitchen_nightly_last_run_timestamp_seconds Unix timestamp of the latest scheduled nightly check per target."
            .to_owned(),
    );
    lines.push("# TYPE kitchen_nightly_last_run_timestamp_seconds gauge".to_owned());
    format_samples(
        &mut lines,
        "kitchen_nightly_last_run_timestamp_seconds",
        &["target"],
        &nightly_last_run,
    );
    emit_u64(
        &mut lines,
        "kitchen_nightly_failures_total",
        "Cumulative failed or errored scheduled nightly runs per target.",
        "counter",
        &["target"],
        &nightly_failures_total,
    );
    emit_u64(
        &mut lines,
        "kitchen_nightly_consecutive_failures",
        "Consecutive failing scheduled nightly runs per target.",
        "gauge",
        &["target"],
        &nightly_consecutive_failures,
    );

    // Per-phase verification duration & skipped-phase telemetry (LAB-167).
    let mut phase_dur_sum: BTreeMap<Vec<String>, String> = BTreeMap::new();
    let mut phase_dur_count: BTreeMap<Vec<String>, String> = BTreeMap::new();
    let mut phase_skipped: BTreeMap<Vec<String>, u64> = BTreeMap::new();
    for row in &snap.phase_telemetry {
        let key = vec![
            row.target_id.clone(),
            row.stage_key.clone(),
            row.phase_name.clone(),
        ];
        if row.executed_count > 0 {
            let secs = (row.duration_ms_sum as f64) / 1000.0;
            phase_dur_sum.insert(key.clone(), format!("{secs:.3}"));
            phase_dur_count.insert(key.clone(), row.executed_count.to_string());
        }
        if row.skipped_count > 0 {
            phase_skipped.insert(key, row.skipped_count);
        }
    }
    lines.push(
        "# HELP kitchen_verification_phase_duration_seconds Elapsed duration of executed verification phases by target, stage, and phase."
            .to_owned(),
    );
    lines.push("# TYPE kitchen_verification_phase_duration_seconds summary".to_owned());
    format_samples(
        &mut lines,
        "kitchen_verification_phase_duration_seconds_sum",
        &["target", "stage", "phase"],
        &phase_dur_sum,
    );
    format_samples(
        &mut lines,
        "kitchen_verification_phase_duration_seconds_count",
        &["target", "stage", "phase"],
        &phase_dur_count,
    );
    emit_u64(
        &mut lines,
        "kitchen_verification_phases_skipped_total",
        "Verification phases skipped by scope planning per target, stage, and phase.",
        "counter",
        &["target", "stage", "phase"],
        &phase_skipped,
    );

    let pool_dir = gate_pool_dir();
    append_gate_pool_metrics(&mut lines, pool_dir.as_deref(), heartbeat_unix);

    let wt_state =
        crate::worktree_hygiene::WorktreeHygieneState::from_setting(snap.worktree_hygiene);
    crate::worktree_hygiene::append_prometheus_metrics_with_prefix(
        &mut lines,
        "kitchen_worktree",
        &wt_state,
    );

    Ok((lines.join("\n") + "\n", pairing.table(minimum_runs)))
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

/// Append read-only `lab-gate` pool metrics for Prometheus alerting on stuck gates or queue backlogs.
pub fn append_gate_pool_metrics(lines: &mut Vec<String>, pool_dir: Option<&Path>, now_unix: f64) {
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

    lines.push("# HELP lab_gate_running_count Active running lab-gate claims by lane.".to_owned());
    lines.push("# TYPE lab_gate_running_count gauge".to_owned());
    for (lane, count) in &running_count {
        lines.push(format!("lab_gate_running_count{{lane=\"{lane}\"}} {count}"));
    }

    lines.push(
        "# HELP lab_gate_oldest_running_seconds Age in seconds of the oldest active lab-gate claim by lane."
            .to_owned(),
    );
    lines.push("# TYPE lab_gate_oldest_running_seconds gauge".to_owned());
    for (lane, age) in &oldest_running {
        lines.push(format!(
            "lab_gate_oldest_running_seconds{{lane=\"{lane}\"}} {age:.1}"
        ));
    }

    lines.push(
        "# HELP lab_gate_waiting_count Live waiting tickets in the lab-gate queue.".to_owned(),
    );
    lines.push("# TYPE lab_gate_waiting_count gauge".to_owned());
    lines.push(format!("lab_gate_waiting_count {waiting_count}"));

    lines.push(
        "# HELP lab_gate_oldest_waiting_seconds Age in seconds of the oldest waiting lab-gate ticket."
            .to_owned(),
    );
    lines.push("# TYPE lab_gate_oldest_waiting_seconds gauge".to_owned());
    lines.push(format!(
        "lab_gate_oldest_waiting_seconds {oldest_waiting:.1}"
    ));
}

pub(crate) fn model_labels(
    actor: Option<&Value>,
    providers: &BTreeMap<String, BTreeSet<String>>,
) -> Option<(String, String)> {
    let obj = actor?.as_object()?;
    let provider = obj.get("provider")?.as_str()?;
    let model = obj.get("model")?.as_str()?;
    match providers.get(provider) {
        None => Some(("other".to_owned(), "other".to_owned())),
        Some(models) => Some((
            provider.to_owned(),
            if models.contains(model) {
                model.to_owned()
            } else {
                "other".to_owned()
            },
        )),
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
