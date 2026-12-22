//! Pinned-SHA benchmark harness for comparing models, providers, prompts, and
//! cross-provider routing topologies (`LAB-113`).

pub mod in_loop;
pub mod report;
pub mod runner;
pub mod spec;
pub mod yaml;

pub use in_loop::run_eval_cli;

use std::collections::{BTreeMap, BTreeSet};
use std::ffi::OsString;
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{anyhow, bail, ensure, Context, Result};
use order_up_adapters::command::TokioCommandRunner;
use order_up_adapters::paseo::{PaseoCliClient, PaseoConfig};
use order_up_adapters::verifier::KitchenCheckRunner;
use order_up_core::evals::{
    BenchmarkProfileCatalogEntry, BenchmarkSuiteCatalogEntry, BenchmarkTaskCatalogEntry, EvalKind,
    EvalRunStatus, RecordEvalRunRequest, RecordEvalTrialRequest,
};
use order_up_core::format_utc_seconds;
use serde_json::json;
use time::OffsetDateTime;
use tokio_util::sync::CancellationToken;

use crate::config::AgentPolicy;
use report::{BenchmarkReport, TokenUsage, TrialStatus};
use runner::{
    build_plan, run_suite, verify_suite_commits, verify_suite_stage_manifests, BenchmarkRunOptions,
};
use spec::LoadedSuite;

const DEFAULT_SUITE_PATH: &str = "benchmarks/order-up-core";
const DEFAULT_AGENTS_CONFIG: &str = "kitchen/agents.toml";
const DEFAULT_PROMPTS_DIR: &str = "kitchen/prompts";
const DEFAULT_TYPES_DIR: &str = "kitchen/types";
const DEFAULT_PROJECTS_FILE: &str = "kitchen/projects.toml";
const DEFAULT_VERIFIER_INPUTS_DIR: &str = "/var/lib/paseo-kitchen/inputs";
const DEFAULT_CODER_WORK_ROOT: &str = "/var/lib/order-up-cook/work";

const USAGE: &str = "\
Usage:
  order-up benchmark list [SUITE_PATH | --suite PATH] [--agents-config FILE] [--json]
  order-up benchmark validate [SUITE_PATH | --suite PATH] [--repo DIR] [--agents-config FILE] [--prompts-dir DIR] [--types-dir DIR] [--projects-file FILE]
  order-up benchmark run [SUITE_PATH | --suite PATH] --repo DIR [OPTIONS]

Options for `run`:
  --suite PATH            Suite directory or suite.{yaml,toml} path (same as positional SUITE_PATH)
  --repo DIR              Local Git repository or mirror containing pinned starting_refs
  --agents-config FILE    Path to agents.toml policy (default: kitchen/agents.toml)
  --prompts-dir DIR       Directory containing prompt templates (default: kitchen/prompts)
  --types-dir DIR         Directory containing project types (default: kitchen/types if present)
  --projects-file FILE    Path to projects.toml registry (default: kitchen/projects.toml if present)
  --inputs-dir DIR        Directory for staged verifier candidate bundles (default: /var/lib/paseo-kitchen/inputs if present)
  --work-root DIR         Root for order-up-cook session checkouts (default: /var/lib/order-up-cook/work if present)
  --profile ID            Filter to one routing profile (repeatable)
  --task SLUG             Filter to one task slug (repeatable)
  --repeats N             Override suite repeats per (task, profile)
  --max-attempts N        Override max coding attempts per trial (1..=3)
  --skip-review           Skip independent structured review
  --dry-run               Validate suite, pinned SHAs, stage manifests, and prompts and print execution plan
  --out FILE              Write full JSON report to FILE
  --json                  Emit JSON report (or plan for --dry-run) to stdout
  --db PATH               Persist completed benchmark run to SQLite state DB (default: $ORDER_UP_DB)
  --no-save               Do not persist benchmark run to SQLite
  --paseo-bin PATH        Override Paseo CLI binary path
  --verifier-bin PATH     Override verifier command binary path";

fn clip_summary(raw: &str, max_chars: usize) -> String {
    let collapsed = raw.split_whitespace().collect::<Vec<_>>().join(" ");
    if collapsed.chars().count() <= max_chars {
        collapsed
    } else {
        let mut out: String = collapsed
            .chars()
            .take(max_chars.saturating_sub(1))
            .collect();
        out.push('…');
        out
    }
}

/// Discovers pinned-SHA benchmark suites across `search_dirs` and returns
/// self-explaining catalog metadata for `GET /api/v1/evals/catalog`.
pub fn discover_catalog(
    search_dirs: &[PathBuf],
    policy: Option<&Arc<AgentPolicy>>,
) -> Vec<BenchmarkSuiteCatalogEntry> {
    let mut candidate_dirs: Vec<PathBuf> = Vec::new();
    for root in search_dirs {
        if !root.is_dir() {
            continue;
        }
        if root.join("suite.yaml").is_file()
            || root.join("suite.yml").is_file()
            || root.join("suite.toml").is_file()
        {
            candidate_dirs.push(root.clone());
            continue;
        }
        if let Ok(entries) = std::fs::read_dir(root) {
            let mut subdirs: Vec<PathBuf> = entries
                .flatten()
                .map(|e| e.path())
                .filter(|p| p.is_dir())
                .collect();
            subdirs.sort();
            for sub in subdirs {
                if sub.join("suite.yaml").is_file()
                    || sub.join("suite.yml").is_file()
                    || sub.join("suite.toml").is_file()
                {
                    candidate_dirs.push(sub);
                }
            }
        }
    }

    let mut seen_slugs = BTreeSet::new();
    let mut out = Vec::new();
    let policy_ref = policy.map(std::ops::Deref::deref);
    for dir in candidate_dirs {
        let Ok(loaded) = LoadedSuite::load(&dir, policy_ref) else {
            continue;
        };
        if !seen_slugs.insert(loaded.spec.slug.clone()) {
            continue;
        }
        let (_, suite_hash) = suite_identity(&loaded);
        let tasks = loaded
            .tasks
            .iter()
            .map(|t| BenchmarkTaskCatalogEntry {
                slug: t.slug.clone(),
                title: t.title.clone(),
                base_sha: t.primary_base_sha().unwrap_or_default().to_owned(),
                prompt_summary: clip_summary(&t.instructions, 240),
                tags: t.tags.clone(),
                difficulty: t.difficulty.map(|d| d.as_str().to_owned()),
                areas: t.areas.clone(),
                kind: t.kind.clone(),
            })
            .collect();
        let profiles = loaded
            .spec
            .profiles
            .iter()
            .map(|p| BenchmarkProfileCatalogEntry {
                id: p.id.clone(),
                description: p.description.clone().unwrap_or_default(),
                topology: p.topology_label().to_owned(),
                coder_provider: p.coder.provider.clone(),
                coder_model: p.coder.model.clone(),
                advisor_provider: p.advisor.as_ref().map(|a| a.provider.clone()),
                advisor_model: p.advisor.as_ref().map(|a| a.model.clone()),
                recon_provider: p.recon.as_ref().map(|r| r.provider.clone()),
                recon_model: p.recon.as_ref().map(|r| r.model.clone()),
                prompt_version: p.prompt_version.clone(),
                review_mode: Some(p.review_mode.as_str().to_owned()),
            })
            .collect();
        out.push(BenchmarkSuiteCatalogEntry {
            slug: loaded.spec.slug,
            name: loaded.spec.name,
            description: loaded.spec.description,
            version: loaded.spec.version,
            suite_hash,
            default_target: loaded.spec.default_target,
            default_repository: loaded.spec.default_repository,
            tasks,
            profiles,
        });
    }
    out
}

/// Schema version and SHA-256 of a suite manifest plus its task manifests,
/// recorded with every run so history shows exactly which suite ran.
pub(crate) fn suite_identity(suite: &LoadedSuite) -> (String, String) {
    use sha2::{Digest, Sha256};
    let canonical = serde_json::to_vec(&(&suite.spec, &suite.tasks))
        .expect("validated suite manifests serialize to JSON");
    (
        suite.spec.version.to_string(),
        hex::encode(Sha256::digest(&canonical)),
    )
}

fn trial_status_str(status: TrialStatus) -> &'static str {
    match status {
        TrialStatus::Passed => "passed",
        TrialStatus::VerifiedReviewHeld => "verified_review_held",
        TrialStatus::VerifiedJudgeFailed => "verified_judge_failed",
        TrialStatus::FailedVerification => "failed_verification",
        TrialStatus::NeedsOwner => "needs_owner",
        TrialStatus::NoChanges => "no_changes",
        TrialStatus::IntegrityViolation => "integrity_violation",
        TrialStatus::Error => "error",
    }
}

/// Converts a completed [`BenchmarkReport`] into a normalized SQLite persistence record.
pub fn report_to_eval_record(
    suite: &LoadedSuite,
    report: &BenchmarkReport,
    run_id: Option<String>,
    trigger_source: &str,
    target_id_override: Option<&str>,
    repository_override: Option<&str>,
) -> RecordEvalRunRequest {
    let stamp = format_utc_seconds(OffsetDateTime::now_utc());
    let profile_map: BTreeMap<&str, (&str, &str)> = suite
        .spec
        .profiles
        .iter()
        .map(|p| {
            (
                p.id.as_str(),
                (p.coder.provider.as_str(), p.coder.model.as_str()),
            )
        })
        .collect();

    let mut total_elapsed_ms: i64 = 0;
    let mut total_tokens: i64 = 0;
    let mut passed_trials: i64 = 0;
    let mut error_trials: i64 = 0;
    let mut failed_trials: i64 = 0;
    let mut trial_records = Vec::with_capacity(report.trials.len());

    for trial in &report.trials {
        let (provider, model) = profile_map
            .get(trial.profile.as_str())
            .copied()
            .unwrap_or(("unknown", "unknown"));
        let mut usage = TokenUsage::default();
        for att in &trial.attempts {
            if let Some(ref tok) = att.coder_tokens {
                usage.add_assign(tok);
            }
        }
        if let Some(ref recon) = trial.recon {
            if let Some(ref tok) = recon.tokens {
                usage.add_assign(tok);
            }
        }
        for adv in &trial.advisor_calls {
            if let Some(ref tok) = adv.tokens {
                usage.add_assign(tok);
            }
        }
        if let Some(ref rev) = trial.review {
            if let Some(ref tok) = rev.tokens {
                usage.add_assign(tok);
            }
        }
        if let Some(ref judge) = trial.judge {
            if let Some(ref tok) = judge.tokens {
                usage.add_assign(tok);
            }
        }
        let trial_tokens = usage.normalized_total().min(i64::MAX as u64) as i64;
        let elapsed_ms = trial.total_elapsed_ms.min(i64::MAX as u128) as i64;
        total_elapsed_ms = total_elapsed_ms.saturating_add(elapsed_ms);
        total_tokens = total_tokens.saturating_add(trial_tokens);

        let passed = trial.status.is_overall_pass();
        if passed {
            passed_trials += 1;
        } else if matches!(trial.status, TrialStatus::Error) {
            error_trials += 1;
        } else {
            failed_trials += 1;
        }

        trial_records.push(RecordEvalTrialRequest {
            id: None,
            case_id: trial.task.clone(),
            profile_id: trial.profile.clone(),
            provider: provider.to_owned(),
            model: model.to_owned(),
            topology: Some(trial.topology.clone()),
            repeat_index: trial.repeat as i64,
            outcome: trial_status_str(trial.status).to_owned(),
            passed,
            false_hold: false,
            defect_passed: false,
            expected_location_missed: None,
            elapsed_ms,
            input_tokens: usage.input_tokens.min(i64::MAX as u64) as i64,
            output_tokens: usage.output_tokens.min(i64::MAX as u64) as i64,
            total_tokens: trial_tokens,
            advisor_calls: trial.advisor_calls.len() as i64,
            advisor_rescued: trial.advisor_unstuck_retry,
            detail_json: json!({
                "base_sha": trial.base_sha,
                "review_mode": trial.review_mode,
                "attempts": trial.attempts.len(),
                "verified": trial.status.is_verified(),
                "cost_usd": usage.cost_usd,
                "recon": trial.recon.as_ref().map(|r| json!({
                    "provider": r.provider,
                    "model": r.model,
                    "succeeded": r.succeeded,
                })),
                "advisors": trial.advisor_calls.iter().map(|a| json!({
                    "provider": a.provider,
                    "model": a.model,
                    "attempt": a.attempt,
                    "succeeded": a.succeeded,
                })).collect::<Vec<_>>(),
                "review": trial.review.as_ref().map(|r| json!({
                    "provider": r.provider,
                    "model": r.model,
                    "independence": r.independence,
                    "decision": r.decision,
                    "verdict": r.verdict,
                    "findings_count": r.findings_count,
                })),
                "judge": trial.judge.as_ref().map(|j| json!({
                    "provider": j.provider,
                    "model": j.model,
                    "correctness_score": j.correctness_score,
                    "summary": j.summary,
                    "criteria_count": j.criteria.len(),
                })),
                "error": trial.error,
                "cleanup_errors": trial.cleanup_errors,
            }),
            created_at: Some(stamp.clone()),
        });
    }

    let status = if error_trials > 0 && passed_trials == 0 && failed_trials == 0 {
        EvalRunStatus::Failed
    } else {
        EvalRunStatus::Completed
    };
    let summary_json = json!({
        "report_version": report.report_version,
        "suite_name": report.suite_name,
        "verifier_phase": report.verifier_phase,
        "run_review": report.run_review,
        "max_attempts": report.max_attempts,
        "summaries": report.summaries,
    });
    let title = format!(
        "{} ({} profiles × {} tasks)",
        report.suite_name,
        report.summaries.len(),
        suite.tasks.len()
    );
    let (suite_version, suite_hash) = suite_identity(suite);
    RecordEvalRunRequest {
        id: run_id,
        kind: EvalKind::Benchmark,
        suite_slug: report.suite_slug.clone(),
        suite_version: Some(suite_version),
        suite_hash: Some(suite_hash),
        title,
        status,
        trigger_source: trigger_source.to_owned(),
        baseline_provider: report.summaries.first().map(|s| s.coder.provider.clone()),
        baseline_model: report.summaries.first().map(|s| s.coder.model.clone()),
        challenger_provider: report.summaries.get(1).map(|s| s.coder.provider.clone()),
        challenger_model: report.summaries.get(1).map(|s| s.coder.model.clone()),
        target_id: target_id_override
            .map(ToOwned::to_owned)
            .or_else(|| suite.spec.default_target.clone()),
        repository: repository_override
            .map(ToOwned::to_owned)
            .or_else(|| suite.spec.default_repository.clone()),
        repeats: report.repeats as i64,
        total_trials: trial_records.len() as i64,
        passed_trials,
        failed_trials,
        error_trials,
        false_holds: 0,
        defects_passed: 0,
        blocker_misses: 0,
        total_elapsed_ms,
        total_tokens,
        summary_json,
        error_message: None,
        created_at: Some(stamp.clone()),
        finished_at: Some(stamp),
        trials: trial_records,
    }
}

/// Entrypoint for `order-up benchmark <list|validate|run>`.
pub async fn run_cli(args: Vec<OsString>) -> Result<()> {
    let mut iter = args.into_iter().map(|s| s.to_string_lossy().into_owned());
    let Some(subcommand) = iter.next() else {
        bail!("{USAGE}");
    };
    let rest: Vec<String> = iter.collect();
    match subcommand.as_str() {
        "-h" | "--help" | "help" => {
            println!("{USAGE}");
            Ok(())
        }
        "list" => run_list_cli(rest),
        "validate" => run_validate_cli(rest).await,
        "run" => run_execute_cli(rest).await,
        other => bail!("unknown benchmark subcommand `{other}`\n\n{USAGE}"),
    }
}

fn set_suite_arg(slot: &mut Option<PathBuf>, value: String) -> Result<()> {
    ensure!(
        slot.is_none(),
        "suite path specified more than once (`{value}`)"
    );
    *slot = Some(PathBuf::from(value));
    Ok(())
}

fn default_if_exists(path: &str) -> Option<PathBuf> {
    let p = Path::new(path);
    p.exists().then(|| p.to_path_buf())
}

fn load_agent_policy(path: Option<&Path>) -> Result<AgentPolicy> {
    if let Some(p) = path {
        return AgentPolicy::load_from_path(p)
            .ok_or_else(|| anyhow!("Failed to load agents policy from {}", p.display()));
    }
    let default = Path::new(DEFAULT_AGENTS_CONFIG);
    if default.is_file() {
        if let Some(policy) = AgentPolicy::load_from_path(default) {
            return Ok(policy);
        }
    }
    Ok(AgentPolicy::default())
}

fn run_list_cli(args: Vec<String>) -> Result<()> {
    let mut suite_path: Option<PathBuf> = None;
    let mut agents_config: Option<PathBuf> = None;
    let mut emit_json = false;

    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--suite" => {
                i += 1;
                let val = args
                    .get(i)
                    .ok_or_else(|| anyhow!("--suite requires a path"))?
                    .clone();
                set_suite_arg(&mut suite_path, val)?;
            }
            "--agents-config" => {
                i += 1;
                agents_config =
                    Some(PathBuf::from(args.get(i).ok_or_else(|| {
                        anyhow!("--agents-config requires a file path")
                    })?));
            }
            "--json" => emit_json = true,
            "-h" | "--help" => {
                println!("{USAGE}");
                return Ok(());
            }
            other if !other.starts_with('-') => {
                set_suite_arg(&mut suite_path, other.to_owned())?;
            }
            other => bail!("unexpected argument `{other}`\n\n{USAGE}"),
        }
        i += 1;
    }

    let suite_path = suite_path.unwrap_or_else(|| PathBuf::from(DEFAULT_SUITE_PATH));
    let policy = load_agent_policy(agents_config.as_deref())?;
    let suite = LoadedSuite::load(&suite_path, Some(&policy))?;

    if emit_json {
        let payload = json!({
            "suite": suite.spec.slug,
            "name": suite.spec.name,
            "tasks": suite.tasks.iter().map(|t| json!({
                "slug": t.slug,
                "title": t.title,
                "base_sha": t.primary_base_sha().unwrap_or(""),
                "tags": t.tags,
                "difficulty": t.difficulty.map(|d| d.as_str()),
                "areas": t.areas,
                "kind": t.kind,
                "source_pr": t.source_pr,
                "rubric_criteria": t.effective_rubric().len(),
            })).collect::<Vec<_>>(),
            "profiles": suite.spec.profiles.iter().map(|p| json!({
                "id": p.id,
                "topology": p.topology_label(),
                "review_mode": p.review_mode.as_str(),
                "coder": format!("{}/{}", p.coder.provider, p.coder.model),
                "advisor": p.advisor.as_ref().map(|a| format!("{}/{}", a.provider, a.model)),
                "recon": p.recon.as_ref().map(|r| format!("{}/{}", r.provider, r.model)),
                "prompt_version": p.prompt_version,
            })).collect::<Vec<_>>(),
        });
        println!("{}", serde_json::to_string_pretty(&payload)?);
        return Ok(());
    }

    println!("Suite: {} ({})", suite.spec.name, suite.spec.slug);
    println!("Tasks ({}):", suite.tasks.len());
    for task in &suite.tasks {
        let sha = task.primary_base_sha()?;
        println!("  - {} [{}] {}", task.slug, &sha[..12], task.title);
    }
    println!("Profiles ({}):", suite.spec.profiles.len());
    for profile in &suite.spec.profiles {
        let advisor_note = profile
            .advisor
            .as_ref()
            .map(|a| format!(", advisor={}/{}", a.provider, a.model))
            .unwrap_or_default();
        let recon_note = profile
            .recon
            .as_ref()
            .map(|r| format!(", recon={}/{}", r.provider, r.model))
            .unwrap_or_default();
        println!(
            "  - {} ({}) coder={}/{}, prompt={}{}{}",
            profile.id,
            profile.topology_label(),
            profile.coder.provider,
            profile.coder.model,
            profile.prompt_version,
            advisor_note,
            recon_note
        );
    }
    Ok(())
}

async fn run_validate_cli(args: Vec<String>) -> Result<()> {
    let mut suite_path: Option<PathBuf> = None;
    let mut repo_path: Option<PathBuf> = None;
    let mut agents_config: Option<PathBuf> = None;
    let mut prompts_dir = PathBuf::from(DEFAULT_PROMPTS_DIR);
    let mut types_dir = default_if_exists(DEFAULT_TYPES_DIR);
    let mut projects_file = default_if_exists(DEFAULT_PROJECTS_FILE);

    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--suite" => {
                i += 1;
                let val = args
                    .get(i)
                    .ok_or_else(|| anyhow!("--suite requires a path"))?
                    .clone();
                set_suite_arg(&mut suite_path, val)?;
            }
            "--repo" => {
                i += 1;
                repo_path = Some(PathBuf::from(
                    args.get(i)
                        .ok_or_else(|| anyhow!("--repo requires a directory"))?,
                ));
            }
            "--agents-config" => {
                i += 1;
                agents_config =
                    Some(PathBuf::from(args.get(i).ok_or_else(|| {
                        anyhow!("--agents-config requires a file path")
                    })?));
            }
            "--prompts-dir" => {
                i += 1;
                prompts_dir = PathBuf::from(
                    args.get(i)
                        .ok_or_else(|| anyhow!("--prompts-dir requires a directory"))?,
                );
            }
            "--types-dir" => {
                i += 1;
                types_dir =
                    Some(PathBuf::from(args.get(i).ok_or_else(|| {
                        anyhow!("--types-dir requires a directory")
                    })?));
            }
            "--projects-file" => {
                i += 1;
                projects_file =
                    Some(PathBuf::from(args.get(i).ok_or_else(|| {
                        anyhow!("--projects-file requires a file path")
                    })?));
            }
            "-h" | "--help" => {
                println!("{USAGE}");
                return Ok(());
            }
            other if !other.starts_with('-') => {
                set_suite_arg(&mut suite_path, other.to_owned())?;
            }
            other => bail!("unexpected argument `{other}`\n\n{USAGE}"),
        }
        i += 1;
    }

    let suite_path = suite_path.unwrap_or_else(|| PathBuf::from(DEFAULT_SUITE_PATH));
    let policy = load_agent_policy(agents_config.as_deref())?;
    let suite = LoadedSuite::load(&suite_path, Some(&policy))?;
    for profile in &suite.spec.profiles {
        let _ = spec::load_prompt_template(&prompts_dir, &profile.prompt_version)?;
    }
    if let Some(ref repo) = repo_path {
        verify_suite_commits(&suite.tasks, repo)?;
        verify_suite_stage_manifests(&suite, repo, types_dir.as_deref(), projects_file.as_deref())
            .await?;
    }

    println!(
        "OK: suite `{}` ({} tasks, {} profiles){}",
        suite.spec.slug,
        suite.tasks.len(),
        suite.spec.profiles.len(),
        repo_path
            .as_ref()
            .map(|r| format!(
                "; all pinned starting_refs and stage manifests verified in {}",
                r.display()
            ))
            .unwrap_or_default()
    );
    Ok(())
}

async fn run_execute_cli(args: Vec<String>) -> Result<()> {
    let mut suite_path: Option<PathBuf> = None;
    let mut repo_path: Option<PathBuf> = None;
    let mut agents_config: Option<PathBuf> = None;
    let mut prompts_dir = PathBuf::from(DEFAULT_PROMPTS_DIR);
    let mut types_dir = default_if_exists(DEFAULT_TYPES_DIR);
    let mut projects_file = default_if_exists(DEFAULT_PROJECTS_FILE);
    let mut inputs_dir = default_if_exists(DEFAULT_VERIFIER_INPUTS_DIR);
    let mut work_root = default_if_exists(DEFAULT_CODER_WORK_ROOT);
    let mut profile_filter: Vec<String> = Vec::new();
    let mut task_filter: Vec<String> = Vec::new();
    let mut repeats_override: Option<usize> = None;
    let mut max_attempts_override: Option<u8> = None;
    let mut run_review_override: Option<bool> = None;
    let mut dry_run = false;
    let mut out_file: Option<PathBuf> = None;
    let mut emit_json = false;
    let mut explicit_db: Option<PathBuf> = None;
    let mut no_save = false;
    let mut paseo_bin: Option<PathBuf> = None;
    let mut verifier_bin: Option<String> = None;

    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--suite" => {
                i += 1;
                let val = args
                    .get(i)
                    .ok_or_else(|| anyhow!("--suite requires a path"))?
                    .clone();
                set_suite_arg(&mut suite_path, val)?;
            }
            "--repo" => {
                i += 1;
                repo_path = Some(PathBuf::from(
                    args.get(i)
                        .ok_or_else(|| anyhow!("--repo requires a directory"))?,
                ));
            }
            "--agents-config" => {
                i += 1;
                agents_config =
                    Some(PathBuf::from(args.get(i).ok_or_else(|| {
                        anyhow!("--agents-config requires a file path")
                    })?));
            }
            "--prompts-dir" => {
                i += 1;
                prompts_dir = PathBuf::from(
                    args.get(i)
                        .ok_or_else(|| anyhow!("--prompts-dir requires a directory"))?,
                );
            }
            "--types-dir" => {
                i += 1;
                types_dir =
                    Some(PathBuf::from(args.get(i).ok_or_else(|| {
                        anyhow!("--types-dir requires a directory")
                    })?));
            }
            "--projects-file" => {
                i += 1;
                projects_file =
                    Some(PathBuf::from(args.get(i).ok_or_else(|| {
                        anyhow!("--projects-file requires a file path")
                    })?));
            }
            "--inputs-dir" => {
                i += 1;
                inputs_dir =
                    Some(PathBuf::from(args.get(i).ok_or_else(|| {
                        anyhow!("--inputs-dir requires a directory")
                    })?));
            }
            "--work-root" => {
                i += 1;
                work_root =
                    Some(PathBuf::from(args.get(i).ok_or_else(|| {
                        anyhow!("--work-root requires a directory")
                    })?));
            }
            "--profile" => {
                i += 1;
                profile_filter.push(
                    args.get(i)
                        .ok_or_else(|| anyhow!("--profile requires a profile id"))?
                        .clone(),
                );
            }
            "--task" => {
                i += 1;
                task_filter.push(
                    args.get(i)
                        .ok_or_else(|| anyhow!("--task requires a task slug"))?
                        .clone(),
                );
            }
            "--repeats" => {
                i += 1;
                let raw = args
                    .get(i)
                    .ok_or_else(|| anyhow!("--repeats requires a positive integer"))?;
                repeats_override = Some(raw.parse().context("Invalid --repeats value")?);
            }
            "--max-attempts" => {
                i += 1;
                let raw = args
                    .get(i)
                    .ok_or_else(|| anyhow!("--max-attempts requires a positive integer"))?;
                max_attempts_override = Some(raw.parse().context("Invalid --max-attempts value")?);
            }
            "--skip-review" => run_review_override = Some(false),
            "--dry-run" => dry_run = true,
            "--json" => emit_json = true,
            "--out" => {
                i += 1;
                out_file = Some(PathBuf::from(
                    args.get(i)
                        .ok_or_else(|| anyhow!("--out requires a file path"))?,
                ));
            }
            "--db" => {
                i += 1;
                explicit_db = Some(PathBuf::from(
                    args.get(i)
                        .ok_or_else(|| anyhow!("--db requires a SQLite path"))?,
                ));
            }
            "--no-save" => no_save = true,
            "--paseo-bin" => {
                i += 1;
                paseo_bin = Some(PathBuf::from(
                    args.get(i)
                        .ok_or_else(|| anyhow!("--paseo-bin requires a path"))?,
                ));
            }
            "--verifier-bin" => {
                i += 1;
                verifier_bin = Some(
                    args.get(i)
                        .ok_or_else(|| anyhow!("--verifier-bin requires a path"))?
                        .clone(),
                );
            }
            "-h" | "--help" => {
                println!("{USAGE}");
                return Ok(());
            }
            other if !other.starts_with('-') => {
                set_suite_arg(&mut suite_path, other.to_owned())?;
            }
            other => bail!("unexpected argument `{other}`\n\n{USAGE}"),
        }
        i += 1;
    }

    let suite_path = suite_path.unwrap_or_else(|| PathBuf::from(DEFAULT_SUITE_PATH));
    let repo_path = repo_path.ok_or_else(|| anyhow!("--repo DIR is required\n\n{USAGE}"))?;
    ensure!(
        repo_path.exists(),
        "repository path does not exist: {}",
        repo_path.display()
    );

    let policy = load_agent_policy(agents_config.as_deref())?;
    let suite = LoadedSuite::load(&suite_path, Some(&policy))?;
    let opts = BenchmarkRunOptions {
        repo_path,
        prompts_dir,
        types_dir,
        projects_file,
        inputs_dir,
        work_root,
        profile_filter,
        task_filter,
        repeats_override,
        max_attempts_override,
        run_review_override,
        poll_interval: Duration::from_secs(2),
        code_intel_db: None,
    };

    if dry_run {
        let (plan, _, _) = build_plan(&suite, &opts, true)?;
        verify_suite_stage_manifests(
            &suite,
            &opts.repo_path,
            opts.types_dir.as_deref(),
            opts.projects_file.as_deref(),
        )
        .await?;
        let json_out = serde_json::to_string_pretty(&plan)?;
        if let Some(ref out_path) = out_file {
            std::fs::write(out_path, format!("{json_out}\n"))
                .with_context(|| format!("Writing dry-run plan to {}", out_path.display()))?;
        }
        if emit_json {
            println!("{json_out}");
        } else {
            println!(
                "Dry-run plan for `{}` ({} trials, verifier_phase=`{}`, review={}, max_attempts={}):",
                plan.suite_slug,
                plan.entries.len(),
                plan.verifier_phase,
                plan.run_review,
                plan.max_attempts
            );
            for entry in &plan.entries {
                println!(
                    "  - task={} [{}] profile={} ({}) coder={} prompt={} repeat={}",
                    entry.task,
                    &entry.base_sha[..12],
                    entry.profile,
                    entry.topology,
                    entry.coder,
                    entry.prompt_version,
                    entry.repeat
                );
            }
        }
        return Ok(());
    }

    let home_dir = std::env::var_os("HOME")
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from("/tmp"));
    let mut paseo_cfg = PaseoConfig::new(home_dir);
    if let Some(bin) = paseo_bin {
        paseo_cfg = paseo_cfg.with_cli_path(bin);
    }
    let paseo = Arc::new(PaseoCliClient::new(Arc::new(TokioCommandRunner), paseo_cfg));

    let verifier = match verifier_bin {
        Some(bin) => Arc::new(KitchenCheckRunner::with_argv(vec![bin])?),
        None => Arc::new(KitchenCheckRunner::from_system_default()?),
    };

    let report = run_suite(
        &suite,
        &opts,
        &policy,
        paseo,
        verifier,
        CancellationToken::new(),
    )
    .await?;

    if !no_save {
        let record = report_to_eval_record(&suite, &report, None, "cli", None, None);
        if let Some(ref db_path) = explicit_db {
            order_up_db::persist_eval_run_to_sqlite_path(db_path, &record)
                .await
                .with_context(|| format!("Persisting benchmark run to {}", db_path.display()))?;
        } else if let Some(env_db) = std::env::var_os("ORDER_UP_DB").filter(|v| !v.is_empty()) {
            let db_path = PathBuf::from(env_db);
            if let Err(err) = order_up_db::persist_eval_run_to_sqlite_path(&db_path, &record).await
            {
                eprintln!(
                    "order-up benchmark: warning: failed to auto-persist run to {}: {err:#}",
                    db_path.display()
                );
            }
        }
    }

    let json_out = serde_json::to_string_pretty(&report)?;
    if let Some(ref out_path) = out_file {
        std::fs::write(out_path, format!("{json_out}\n"))
            .with_context(|| format!("Writing benchmark report to {}", out_path.display()))?;
    }
    if emit_json {
        let mut stdout = io::stdout().lock();
        writeln!(stdout, "{json_out}")?;
    } else {
        print!("{}", report.render_markdown());
    }
    Ok(())
}
