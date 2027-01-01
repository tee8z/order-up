//! order up isolated verifier, browser review target, sandboxed coder launcher,
//! SQLite snapshot backup, and Linode monitoring snapshot CLI.

mod cache_gc;

use std::collections::BTreeSet;
use std::io::Write;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::process::{Command, ExitCode};

use anyhow::{anyhow, bail, ensure, Result};
use order_up_adapters::command::TokioCommandRunner;
use order_up_policy::dead_dep_items::{
    scan_dead_dependency_items_full_sweep, scan_dead_dependency_items_git,
    scan_dead_dependency_items_working_tree, DeadDepScanReport,
};
use order_up_policy::scope::{resolve_cargo_workspace, resolve_pr_plan};
use order_up_policy::stages::{
    choose_manifest, parse_manifest, plan_from_repo_with_fallback, CrapScope,
    DeadDependencyItemsMode, ALLOWED_DEAD_DEPENDENCY_MODES, ALLOWED_PHASE_TIERS, LEGACY_MANIFEST,
    MANIFEST, ORDERUP_MANIFEST,
};
use order_up_verifier::backup;
use order_up_verifier::browser;
use order_up_verifier::browser_driver;
use order_up_verifier::check::{self, DEFAULT_INPUT, DEFAULT_WORKSPACE};
use order_up_verifier::coder_launch::{self, LauncherConfig};
use order_up_verifier::fuzz_driver;
use order_up_verifier::linode_monitor;
use order_up_verifier::opencode_probe;
use order_up_verifier::phone_driver;
use order_up_verifier::projects;
use order_up_verifier::tasks;

const USAGE: &str = "usage:
  order-up-verifier sandbox [RESULT_PATH]
  order-up-verifier cache-gc HOURS [--apply] [--retire-hours HOURS]
  order-up-verifier storage-inventory [HOURS]
  order-up-verifier check [--data-dir DIR] [--inputs DIR] [--workspace DIR]
  order-up-verifier browser-target [--data-dir DIR] [--inputs DIR] [--workspace DIR]
  order-up-verifier browser-driver [review <APP_JSON>]
  order-up-verifier fuzz-driver
  order-up-verifier phone-driver <ORIGIN_URL> <TOKEN_FILE>
  order-up-verifier plan [--data-dir DIR] [--types-dir DIR] [--repo DIR] [--target ID] [--rev REV] [--base REF] [--tier TIER] [--json]
  order-up-verifier dead-deps [--data-dir DIR] [--types-dir DIR] [--repo DIR] [--base REF] [--rev REV] [--mode fail|warn|off] [--full-sweep] [--json]
  order-up-verifier repeat-test [--data-dir DIR] <TEST>
  order-up-verifier regression-proof [--data-dir DIR] --expect <fail|pass> <TEST>
  order-up-verifier acceptance-test <TEST>
  order-up-verifier coder-launch --config FILE [--collect FILE] <PROVIDER> [WORKSPACE] [ARGS...]
  order-up-verifier opencode-probe <PROVIDER> <CLIENT_BIN> <MODEL> <PROMPT>
  order-up-verifier backup <SOURCE> <DESTINATION>
  order-up-verifier linode-snapshot
  order-up-verifier linode-serve [--listen ADDR] [--allow-host HOST]";

fn main() -> ExitCode {
    let mut args = std::env::args().skip(1);
    let Some(cmd) = args.next() else {
        eprintln!("{USAGE}");
        return ExitCode::from(2);
    };

    // Run `coder-launch` on a genuinely single-threaded process before any Tokio worker
    // threads exist so `sigprocmask` applies process-wide and `fork()` stays single-threaded.
    if cmd == "coder-launch" {
        return match run_coder_launch_cli(args) {
            Ok(()) => ExitCode::SUCCESS,
            Err(e) => {
                let msg = format!("{e:#}");
                coder_launch::log_launch_refusal(&msg);
                eprintln!("Line Cook launch refused: {msg}");
                ExitCode::from(1)
            }
        };
    }

    let rt = match tokio::runtime::Runtime::new() {
        Ok(rt) => rt,
        Err(e) => {
            eprintln!("order-up-verifier: failed to start async runtime: {e:#}");
            return ExitCode::FAILURE;
        }
    };
    rt.block_on(async_main(cmd, args))
}

async fn async_main(cmd: String, mut args: impl Iterator<Item = String>) -> ExitCode {
    match cmd.as_str() {
        "-h" | "--help" => {
            println!("{USAGE}");
            ExitCode::SUCCESS
        }
        "sandbox" => {
            let result_path = args
                .next()
                .unwrap_or_else(|| "/dev/termination-log".to_owned());
            match order_up_verifier::sandbox::run(&default_data_dir(), Path::new(&result_path))
                .await
            {
                Ok(code) => ExitCode::from(code as u8),
                Err(error) => {
                    eprintln!("sandbox verification failed: {error:#}");
                    ExitCode::FAILURE
                }
            }
        }
        "cache-gc" => match cache_gc::run(args) {
            Ok(()) => ExitCode::SUCCESS,
            Err(e) => {
                eprintln!("order-up-verifier cache-gc: {e:#}");
                ExitCode::FAILURE
            }
        },
        "storage-inventory" => match cache_gc::run_inventory(args) {
            Ok(()) => ExitCode::SUCCESS,
            Err(e) => {
                eprintln!("order-up-verifier storage-inventory: {e:#}");
                ExitCode::FAILURE
            }
        },
        "check" | "browser-target" => {
            let (data_dir, inputs, workspace) = match parse_verifier_flags(args) {
                Ok(v) => v,
                Err(e) => {
                    eprintln!("order-up-verifier: {e:#}");
                    return ExitCode::from(2);
                }
            };
            let _session = match cache_gc::protect_session(&workspace) {
                Ok(guard) => guard,
                Err(e) => {
                    eprintln!("order-up-verifier: cannot lock workspace: {e:#}");
                    return ExitCode::FAILURE;
                }
            };
            if cmd == "check" {
                let code = check::run_check_cli(&inputs, &workspace, &data_dir).await;
                return ExitCode::from(code as u8);
            }
            match browser::run_browser_target(&inputs, &workspace, &data_dir).await {
                Ok(status) => ExitCode::from(status.code().unwrap_or(1) as u8),
                Err(e) => {
                    eprintln!("{e:#}");
                    ExitCode::from(1)
                }
            }
        }
        "browser-driver" => ExitCode::from(browser_driver::run_cli(args).await as u8),
        "fuzz-driver" => ExitCode::from(fuzz_driver::run_cli(args).await as u8),
        "phone-driver" => ExitCode::from(phone_driver::run_cli(args).await as u8),
        "plan" => run_plan_cli(args).await,
        "dead-deps" => run_dead_deps_cli(args).await,
        "repeat-test" => {
            let mut data_dir = default_data_dir();
            let mut test_name = None;
            while let Some(arg) = args.next() {
                match arg.as_str() {
                    "--data-dir" => {
                        let Some(val) = args.next() else {
                            eprintln!("--data-dir needs a value");
                            return ExitCode::from(2);
                        };
                        data_dir = PathBuf::from(val);
                    }
                    other if test_name.is_none() => test_name = Some(other.to_owned()),
                    other => {
                        eprintln!("unexpected argument {other}");
                        return ExitCode::from(2);
                    }
                }
            }
            let Some(test_name) = test_name else {
                eprintln!("repeat-test requires a test name");
                return ExitCode::from(2);
            };
            match tasks::repeat_test(&test_name, &data_dir) {
                Ok(()) => ExitCode::SUCCESS,
                Err(e) => {
                    eprintln!("{e:#}");
                    ExitCode::from(1)
                }
            }
        }
        "regression-proof" => {
            let mut data_dir = default_data_dir();
            let mut expect: Option<tasks::RegressionExpect> = None;
            let mut test_name = None;
            while let Some(arg) = args.next() {
                match arg.as_str() {
                    "--data-dir" => {
                        let Some(val) = args.next() else {
                            eprintln!("--data-dir needs a value");
                            return ExitCode::from(2);
                        };
                        data_dir = PathBuf::from(val);
                    }
                    "--expect" => {
                        let Some(val) = args.next() else {
                            eprintln!("--expect needs a value (fail or pass)");
                            return ExitCode::from(2);
                        };
                        expect = match val.as_str() {
                            "fail" => Some(tasks::RegressionExpect::Fail),
                            "pass" => Some(tasks::RegressionExpect::Pass),
                            other => {
                                eprintln!(
                                    "invalid --expect value `{other}` (expected fail or pass)"
                                );
                                return ExitCode::from(2);
                            }
                        };
                    }
                    other if test_name.is_none() => test_name = Some(other.to_owned()),
                    other => {
                        eprintln!("unexpected argument {other}");
                        return ExitCode::from(2);
                    }
                }
            }
            let Some(expect) = expect else {
                eprintln!("regression-proof requires --expect <fail|pass>");
                return ExitCode::from(2);
            };
            let Some(test_name) = test_name else {
                eprintln!("regression-proof requires a test name");
                return ExitCode::from(2);
            };
            match tasks::regression_proof_test(&test_name, expect, &data_dir) {
                Ok(()) => ExitCode::SUCCESS,
                Err(e) => {
                    eprintln!("{e:#}");
                    ExitCode::from(1)
                }
            }
        }
        "acceptance-test" => {
            let Some(test_name) = args.next() else {
                eprintln!("acceptance-test requires a test name");
                return ExitCode::from(2);
            };
            if let Some(other) = args.next() {
                eprintln!("unexpected argument {other}");
                return ExitCode::from(2);
            }
            match tasks::acceptance_test(&test_name) {
                Ok(()) => ExitCode::SUCCESS,
                Err(e) => {
                    eprintln!("{e:#}");
                    ExitCode::from(1)
                }
            }
        }
        "opencode-probe" => {
            let (Some(provider), Some(client_bin), Some(model), Some(prompt)) =
                (args.next(), args.next(), args.next(), args.next())
            else {
                eprintln!(
                    "usage: order-up-verifier opencode-probe <PROVIDER> <CLIENT_BIN> <MODEL> <PROMPT>"
                );
                return ExitCode::from(2);
            };
            let code = opencode_probe::run_opencode_probe(&provider, &client_bin, &model, &prompt);
            ExitCode::from(code as u8)
        }
        "backup" => {
            let (Some(src), Some(dst)) = (args.next(), args.next()) else {
                eprintln!("usage: order-up-verifier backup <SOURCE> <DESTINATION>");
                return ExitCode::from(2);
            };
            match backup::snapshot(std::path::Path::new(&src), std::path::Path::new(&dst)).await {
                Ok(()) => ExitCode::SUCCESS,
                Err(e) => {
                    eprintln!("order-up-verifier backup: {e:#}");
                    ExitCode::from(1)
                }
            }
        }
        "linode-snapshot" => match linode_monitor::collect_snapshot().await {
            Ok(bytes) => {
                let mut out = std::io::stdout().lock();
                if let Err(e) = out.write_all(&bytes).and_then(|()| out.write_all(b"\n")) {
                    eprintln!("{e}");
                    return ExitCode::from(1);
                }
                ExitCode::SUCCESS
            }
            Err(e) => {
                eprintln!("{e:#}");
                ExitCode::from(1)
            }
        },
        "linode-serve" => {
            let mut listen = "127.0.0.1:9914".to_owned();
            let mut allowed_hosts = Vec::new();
            while let Some(arg) = args.next() {
                match arg.as_str() {
                    "--listen" => {
                        let Some(val) = args.next() else {
                            eprintln!("--listen needs a value");
                            return ExitCode::from(2);
                        };
                        listen = val;
                    }
                    "--allow-host" => {
                        let Some(val) = args.next() else {
                            eprintln!("--allow-host needs a value");
                            return ExitCode::from(2);
                        };
                        let trimmed = val.trim();
                        if trimmed.is_empty()
                            || trimmed.chars().any(|c| c.is_control() || c.is_whitespace())
                            || trimmed.contains('/')
                            || trimmed.contains(':')
                        {
                            eprintln!("--allow-host {val}: invalid host name");
                            return ExitCode::from(2);
                        }
                        allowed_hosts.push(trimmed.to_owned());
                    }
                    other => {
                        eprintln!("unknown argument {other}");
                        return ExitCode::from(2);
                    }
                }
            }
            let addr: SocketAddr = match listen.parse() {
                Ok(a) => a,
                Err(e) => {
                    eprintln!("--listen {listen}: {e}");
                    return ExitCode::from(2);
                }
            };
            if !addr.ip().is_loopback() {
                eprintln!("--listen {listen}: linode-serve must bind a loopback address");
                return ExitCode::from(2);
            }
            match linode_monitor::serve_snapshot(addr, allowed_hosts).await {
                Ok(()) => ExitCode::SUCCESS,
                Err(e) => {
                    eprintln!("{e:#}");
                    ExitCode::from(1)
                }
            }
        }
        other => {
            eprintln!("unknown subcommand {other}\n{USAGE}");
            ExitCode::from(2)
        }
    }
}

fn default_data_dir() -> PathBuf {
    std::env::var_os("ORDER_UP_DATA_DIR")
        .or_else(|| std::env::var_os("ORDERUP_DATA_DIR"))
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from("."))
}

fn parse_verifier_flags(
    mut args: impl Iterator<Item = String>,
) -> Result<(PathBuf, PathBuf, PathBuf)> {
    let mut data_dir = default_data_dir();
    let mut inputs = PathBuf::from(DEFAULT_INPUT);
    let mut workspace = PathBuf::from(DEFAULT_WORKSPACE);
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--data-dir" => {
                data_dir = PathBuf::from(
                    args.next()
                        .ok_or_else(|| anyhow!("--data-dir needs a value"))?,
                );
            }
            "--inputs" => {
                inputs = PathBuf::from(
                    args.next()
                        .ok_or_else(|| anyhow!("--inputs needs a value"))?,
                );
            }
            "--workspace" => {
                workspace = PathBuf::from(
                    args.next()
                        .ok_or_else(|| anyhow!("--workspace needs a value"))?,
                );
            }
            other => bail!("unknown argument {other}"),
        }
    }
    Ok((data_dir, inputs, workspace))
}

fn run_coder_launch_cli(mut args: impl Iterator<Item = String>) -> Result<()> {
    let mut config_path: Option<PathBuf> = None;
    let mut collect_override: Option<String> = None;
    let mut positional = Vec::new();
    let mut in_positional = false;

    while let Some(arg) = args.next() {
        if !in_positional {
            match arg.as_str() {
                "--config" => {
                    config_path = Some(PathBuf::from(
                        args.next()
                            .ok_or_else(|| anyhow!("--config needs a value"))?,
                    ));
                    continue;
                }
                "--collect" => {
                    collect_override = Some(
                        args.next()
                            .ok_or_else(|| anyhow!("--collect needs a value"))?,
                    );
                    continue;
                }
                "--" => {
                    in_positional = true;
                    continue;
                }
                _ => {
                    in_positional = true;
                }
            }
        }
        positional.push(arg);
    }

    let cfg_path = config_path.ok_or_else(|| anyhow!("--config FILE is required"))?;
    let raw = std::fs::read_to_string(&cfg_path)?;
    let mut cfg: LauncherConfig = serde_json::from_str(&raw)?;
    if let Some(collect) = collect_override {
        cfg.collect = collect;
    }

    let provider = positional
        .first()
        .ok_or_else(|| anyhow!("Missing provider argument"))?;
    let workspace = positional.get(1).map(String::as_str).unwrap_or("");
    let rest = if positional.len() > 2 {
        &positional[2..]
    } else {
        &[]
    };
    coder_launch::run_coder_launch(&cfg, provider, workspace, rest)
}

fn git_stdout_in(repo: &Path, args: &[&str]) -> Result<Vec<u8>> {
    let out = Command::new("git")
        .args([
            "-c",
            "core.hooksPath=/dev/null",
            "-c",
            "core.fsmonitor=false",
            "-C",
        ])
        .arg(repo)
        .args(args)
        .output()?;
    ensure!(
        out.status.success(),
        "git {:?} failed: {}",
        args,
        String::from_utf8_lossy(&out.stderr).trim()
    );
    Ok(out.stdout)
}

fn git_text_in(repo: &Path, args: &[&str]) -> Result<String> {
    let bytes = git_stdout_in(repo, args)?;
    Ok(String::from_utf8_lossy(&bytes).trim().to_owned())
}

fn parse_nul_paths(bytes: &[u8]) -> Result<Vec<String>> {
    let mut out = Vec::new();
    for entry in bytes.split(|&b| b == 0) {
        if entry.is_empty() {
            continue;
        }
        let s = std::str::from_utf8(entry)
            .map_err(|_| anyhow!("Git diff contains non-UTF-8 file paths"))?;
        out.push(s.to_owned());
    }
    Ok(out)
}

fn collect_changed_paths(
    repo_root: &Path,
    base_sha: &str,
    head_sha: &str,
    explicit_rev: bool,
) -> Option<Vec<String>> {
    let mut combined = BTreeSet::new();
    let diff_bytes = if explicit_rev {
        git_stdout_in(
            repo_root,
            &[
                "diff",
                "--name-only",
                "--no-renames",
                "-z",
                base_sha,
                head_sha,
            ],
        )
        .ok()?
    } else {
        git_stdout_in(
            repo_root,
            &["diff", "--name-only", "--no-renames", "-z", base_sha],
        )
        .ok()?
    };
    let diff_paths = parse_nul_paths(&diff_bytes).ok()?;
    combined.extend(diff_paths);
    if !explicit_rev {
        if let Ok(untracked_bytes) = git_stdout_in(
            repo_root,
            &["ls-files", "--others", "--exclude-standard", "-z"],
        ) {
            if let Ok(untracked) = parse_nul_paths(&untracked_bytes) {
                combined.extend(untracked);
            }
        }
    }
    Some(combined.into_iter().collect())
}

fn read_working_tree_manifest(
    repo_root: &Path,
    base_sha: &str,
    types_opt: Option<&Path>,
) -> Result<Option<order_up_policy::stages::StagePlan>> {
    let mut present = BTreeSet::new();
    for name in [MANIFEST, ORDERUP_MANIFEST, LEGACY_MANIFEST] {
        if repo_root.join(name).is_file() {
            present.insert(name);
        }
    }
    let (chosen, ignored) = choose_manifest(&present);
    let Some(name) = chosen else {
        return Ok(None);
    };
    let raw = std::fs::read_to_string(repo_root.join(name))?;
    let plan = parse_manifest(
        Some(&raw),
        Some(base_sha.to_owned()),
        Some(name),
        ignored,
        types_opt,
    )?;
    Ok(Some(plan))
}

fn short_sha(sha: &str) -> &str {
    &sha[..sha.len().min(8)]
}

fn join_or_none(items: &[String]) -> String {
    if items.is_empty() {
        "none".to_owned()
    } else {
        items.join(", ")
    }
}

async fn run_plan_cli(mut args: impl Iterator<Item = String>) -> ExitCode {
    let mut data_dir = default_data_dir();
    let mut types_dir_arg: Option<PathBuf> = None;
    let mut repo: Option<PathBuf> = None;
    let mut target_id: Option<String> = None;
    let mut rev: Option<String> = None;
    let mut base_ref: Option<String> = None;
    let mut tier_arg: Option<String> = None;
    let mut json_out = false;

    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--data-dir" => match args.next() {
                Some(v) => data_dir = PathBuf::from(v),
                None => {
                    eprintln!("order-up-verifier plan: --data-dir needs a value");
                    return ExitCode::from(2);
                }
            },
            "--types-dir" => match args.next() {
                Some(v) => types_dir_arg = Some(PathBuf::from(v)),
                None => {
                    eprintln!("order-up-verifier plan: --types-dir needs a value");
                    return ExitCode::from(2);
                }
            },
            "--repo" => match args.next() {
                Some(v) => repo = Some(PathBuf::from(v)),
                None => {
                    eprintln!("order-up-verifier plan: --repo needs a value");
                    return ExitCode::from(2);
                }
            },
            "--target" => match args.next() {
                Some(v) => target_id = Some(v),
                None => {
                    eprintln!("order-up-verifier plan: --target needs a value");
                    return ExitCode::from(2);
                }
            },
            "--rev" => match args.next() {
                Some(v) if !v.is_empty() && !v.starts_with('-') => rev = Some(v),
                Some(v) => {
                    eprintln!(
                        "order-up-verifier plan: invalid --rev `{v}` (must be non-empty and must not start with '-')"
                    );
                    return ExitCode::from(2);
                }
                None => {
                    eprintln!("order-up-verifier plan: --rev needs a value");
                    return ExitCode::from(2);
                }
            },
            "--base" => match args.next() {
                Some(v) if !v.is_empty() && !v.starts_with('-') => base_ref = Some(v),
                Some(v) => {
                    eprintln!(
                        "order-up-verifier plan: invalid --base `{v}` (must be non-empty and must not start with '-')"
                    );
                    return ExitCode::from(2);
                }
                None => {
                    eprintln!("order-up-verifier plan: --base needs a value");
                    return ExitCode::from(2);
                }
            },
            "--tier" => match args.next() {
                Some(v) => {
                    if !ALLOWED_PHASE_TIERS.contains(&v.as_str()) {
                        eprintln!(
                            "order-up-verifier plan: invalid --tier `{v}` (expected one of: {})",
                            ALLOWED_PHASE_TIERS.join(", ")
                        );
                        return ExitCode::from(2);
                    }
                    tier_arg = Some(v);
                }
                None => {
                    eprintln!("order-up-verifier plan: --tier needs a value");
                    return ExitCode::from(2);
                }
            },
            "--json" => json_out = true,
            "-h" | "--help" => {
                println!("{USAGE}");
                return ExitCode::SUCCESS;
            }
            other => {
                eprintln!("order-up-verifier plan: unknown argument {other}");
                return ExitCode::from(2);
            }
        }
    }

    match run_plan_inner(
        data_dir,
        types_dir_arg,
        repo,
        target_id,
        rev,
        base_ref,
        tier_arg,
        json_out,
    )
    .await
    {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("order-up-verifier plan: {e:#}");
            ExitCode::from(1)
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn run_plan_inner(
    data_dir: PathBuf,
    types_dir_arg: Option<PathBuf>,
    repo: Option<PathBuf>,
    target_id: Option<String>,
    rev: Option<String>,
    base_ref: Option<String>,
    tier_arg: Option<String>,
    json_out: bool,
) -> Result<()> {
    let scope_mode = target_id.is_none() || base_ref.is_some() || tier_arg.is_some();

    if !scope_mode {
        // Legacy contract used by `tests/order-up-parts-vm.nix` and controller tooling.
        let repo = repo.ok_or_else(|| anyhow!("--repo is required"))?;
        let target_id = target_id.ok_or_else(|| anyhow!("--target is required"))?;
        let rev_str = rev.as_deref().unwrap_or("HEAD");
        let profile = projects::target(&target_id, &data_dir.join("projects.toml"))?;
        let profile_hash = projects::digest(&profile);
        let runner = TokioCommandRunner;
        let types_dir = types_dir_arg.unwrap_or_else(|| data_dir.join("types"));
        let types_opt = types_dir.is_dir().then_some(types_dir.as_path());
        let fallback = projects::resolve_fallback_manifest(&profile, &data_dir)?;
        let fallback_ref = fallback.as_ref().map(|(l, p)| (l.as_str(), p.as_path()));
        let policy =
            plan_from_repo_with_fallback(&runner, &repo, rev_str, types_opt, fallback_ref).await?;
        let verification: Vec<String> = policy
            .verification_stages()
            .unwrap_or_default()
            .into_iter()
            .map(|(k, _)| k)
            .collect();
        let out = serde_json::json!({
            "profile_hash": profile_hash,
            "stage_hash": policy.hash,
            "verification_stages": verification,
        });
        println!("{out}");
        return Ok(());
    }

    let raw_repo = repo.unwrap_or_else(|| PathBuf::from("."));
    let repo_root = git_text_in(&raw_repo, &["rev-parse", "--show-toplevel"])
        .map(PathBuf::from)
        .unwrap_or(raw_repo);

    let types_dir_resolved: Option<PathBuf> = types_dir_arg
        .filter(|p| p.is_dir())
        .or_else(|| {
            std::env::var_os("ORDER_UP_TYPES_DIR")
                .map(PathBuf::from)
                .filter(|p| p.is_dir())
        })
        .or_else(|| {
            let p = data_dir.join("types");
            p.is_dir().then_some(p)
        })
        .or_else(|| {
            let p = repo_root.join("kitchen/types");
            p.is_dir().then_some(p)
        });
    let types_opt = types_dir_resolved.as_deref();

    let explicit_rev = rev.is_some();
    let rev_spec = rev.as_deref().unwrap_or("HEAD");
    ensure!(
        !rev_spec.is_empty() && !rev_spec.starts_with('-'),
        "invalid --rev `{rev_spec}`"
    );
    let head_sha = git_text_in(
        &repo_root,
        &[
            "rev-parse",
            "--verify",
            "--end-of-options",
            &format!("{rev_spec}^{{commit}}"),
        ],
    )?;

    let (resolved_base_ref, base_sha) = match base_ref {
        Some(ref r) => {
            ensure!(!r.is_empty() && !r.starts_with('-'), "invalid --base `{r}`");
            let sha = git_text_in(&repo_root, &["merge-base", r, &head_sha])
                .or_else(|_| {
                    git_text_in(
                        &repo_root,
                        &[
                            "rev-parse",
                            "--verify",
                            "--end-of-options",
                            &format!("{r}^{{commit}}"),
                        ],
                    )
                })
                .map_err(|_| anyhow!("Could not resolve --base ref `{r}`"))?;
            (r.clone(), sha)
        }
        None => {
            let mut found: Option<(String, String)> = None;
            for cand in ["origin/main", "origin/master", "main", "master"] {
                if git_text_in(
                    &repo_root,
                    &[
                        "rev-parse",
                        "--verify",
                        "--end-of-options",
                        &format!("{cand}^{{commit}}"),
                    ],
                )
                .is_ok()
                {
                    let sha = git_text_in(&repo_root, &["merge-base", cand, &head_sha]).or_else(
                        |_| {
                            git_text_in(
                                &repo_root,
                                &[
                                    "rev-parse",
                                    "--verify",
                                    "--end-of-options",
                                    &format!("{cand}^{{commit}}"),
                                ],
                            )
                        },
                    )?;
                    found = Some((cand.to_owned(), sha));
                    break;
                }
            }
            found.ok_or_else(|| {
                anyhow!(
                    "Could not auto-detect base ref (tried origin/main, origin/master, main, master); pass --base REF"
                )
            })?
        }
    };

    let runner = TokioCommandRunner;
    let mut profile_hash: Option<String> = None;
    let policy = if let Some(ref tid) = target_id {
        let profile = projects::target(tid, &data_dir.join("projects.toml"))?;
        profile_hash = Some(projects::digest(&profile));
        let fallback = projects::resolve_fallback_manifest(&profile, &data_dir)?;
        let fallback_ref = fallback.as_ref().map(|(l, p)| (l.as_str(), p.as_path()));
        plan_from_repo_with_fallback(&runner, &repo_root, &base_sha, types_opt, fallback_ref)
            .await?
    } else if !explicit_rev {
        match read_working_tree_manifest(&repo_root, &base_sha, types_opt)? {
            Some(wt_plan) => wt_plan,
            None => {
                plan_from_repo_with_fallback(&runner, &repo_root, &base_sha, types_opt, None)
                    .await?
            }
        }
    } else {
        let at_head =
            plan_from_repo_with_fallback(&runner, &repo_root, &head_sha, types_opt, None).await?;
        if at_head.manifest.is_some() {
            at_head
        } else {
            plan_from_repo_with_fallback(&runner, &repo_root, &base_sha, types_opt, None).await?
        }
    };

    let changed_paths = collect_changed_paths(&repo_root, &base_sha, &head_sha, explicit_rev);
    let requested_tier = tier_arg.as_deref().unwrap_or("verification");
    let plan = resolve_pr_plan(
        &policy,
        Some(&repo_root),
        changed_paths.as_deref(),
        requested_tier,
    );

    if json_out {
        let mut out = serde_json::to_value(&plan)?;
        if let Some(obj) = out.as_object_mut() {
            obj.insert(
                "base_ref".into(),
                serde_json::Value::String(resolved_base_ref),
            );
            obj.insert("base_sha".into(), serde_json::Value::String(base_sha));
            obj.insert("head_sha".into(), serde_json::Value::String(head_sha));
            obj.insert(
                "manifest".into(),
                policy
                    .manifest
                    .as_deref()
                    .map_or(serde_json::Value::Null, |m| {
                        serde_json::Value::String(m.to_owned())
                    }),
            );
            obj.insert("stage_hash".into(), serde_json::Value::String(policy.hash));
            if let Some(ph) = profile_hash {
                obj.insert("profile_hash".into(), serde_json::Value::String(ph));
            }
        }
        println!("{out}");
        return Ok(());
    }

    println!(
        "scope plan: tier={} escalated={} ignored_only={} (base={}@{} head={})",
        plan.tier,
        plan.escalated,
        plan.ignored_only,
        resolved_base_ref,
        short_sha(&base_sha),
        short_sha(&head_sha),
    );
    if let Some(ref reason) = plan.escalation_reason {
        println!("escalation: {reason}");
    }
    println!(
        "manifest: {} ({})",
        policy.manifest.as_deref().unwrap_or("none"),
        short_sha(&policy.hash)
    );
    println!(
        "changed files ({}): {}",
        plan.changed_files.len(),
        join_or_none(&plan.changed_files)
    );
    println!("direct packages: {}", join_or_none(&plan.direct_packages));
    println!("rdep packages: {}", join_or_none(&plan.rdep_packages));
    println!(
        "affected packages: {}",
        join_or_none(&plan.affected_packages)
    );
    println!("virtual scopes: {}", join_or_none(&plan.virtual_scopes));
    println!(
        "nextest filter: {}",
        plan.nextest_filter.as_deref().unwrap_or("none")
    );
    println!(
        "crap scope: {}",
        plan.crap_scope.map_or("none", CrapScope::as_str)
    );
    if let Some(ref mode) = plan.dead_dependency_items {
        println!("dead dependency items: {mode}");
    }
    if let Some(ref sched_mode) = plan.dead_dependency_items_scheduled {
        println!("dead dependency items (scheduled): {sched_mode}");
    }
    println!("selected stages: {}", join_or_none(&plan.selected_stages));
    let skipped_stage_items: Vec<String> = plan
        .skipped_stages
        .iter()
        .map(|s| match plan.skip_reasons.get(s) {
            Some(r) => format!("{s} ({r})"),
            None => s.clone(),
        })
        .collect();
    println!("skipped stages: {}", join_or_none(&skipped_stage_items));
    println!("selected phases: {}", join_or_none(&plan.selected_phases));
    let skipped_phase_items: Vec<String> = plan
        .skipped_phases
        .iter()
        .map(|p| match plan.skip_reasons.get(p) {
            Some(r) => format!("{p} ({r})"),
            None => p.clone(),
        })
        .collect();
    println!("skipped phases: {}", join_or_none(&skipped_phase_items));
    Ok(())
}

async fn run_dead_deps_cli(mut args: impl Iterator<Item = String>) -> ExitCode {
    let mut data_dir = default_data_dir();
    let mut types_dir_arg: Option<PathBuf> = None;
    let mut repo: Option<PathBuf> = None;
    let mut base_ref: Option<String> = None;
    let mut rev: Option<String> = None;
    let mut mode_arg: Option<DeadDependencyItemsMode> = None;
    let mut full_sweep = false;
    let mut json_out = false;

    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--data-dir" => match args.next() {
                Some(v) => data_dir = PathBuf::from(v),
                None => {
                    eprintln!("order-up-verifier dead-deps: --data-dir needs a value");
                    return ExitCode::from(2);
                }
            },
            "--types-dir" => match args.next() {
                Some(v) => types_dir_arg = Some(PathBuf::from(v)),
                None => {
                    eprintln!("order-up-verifier dead-deps: --types-dir needs a value");
                    return ExitCode::from(2);
                }
            },
            "--repo" => match args.next() {
                Some(v) => repo = Some(PathBuf::from(v)),
                None => {
                    eprintln!("order-up-verifier dead-deps: --repo needs a value");
                    return ExitCode::from(2);
                }
            },
            "--base" => match args.next() {
                Some(v) if !v.is_empty() && !v.starts_with('-') => base_ref = Some(v),
                Some(v) => {
                    eprintln!(
                        "order-up-verifier dead-deps: invalid --base `{v}` (must be non-empty and must not start with '-')"
                    );
                    return ExitCode::from(2);
                }
                None => {
                    eprintln!("order-up-verifier dead-deps: --base needs a value");
                    return ExitCode::from(2);
                }
            },
            "--rev" => match args.next() {
                Some(v) if !v.is_empty() && !v.starts_with('-') => rev = Some(v),
                Some(v) => {
                    eprintln!(
                        "order-up-verifier dead-deps: invalid --rev `{v}` (must be non-empty and must not start with '-')"
                    );
                    return ExitCode::from(2);
                }
                None => {
                    eprintln!("order-up-verifier dead-deps: --rev needs a value");
                    return ExitCode::from(2);
                }
            },
            "--mode" => match args.next() {
                Some(v) => match DeadDependencyItemsMode::parse(&v) {
                    Some(m) => mode_arg = Some(m),
                    None => {
                        eprintln!(
                            "order-up-verifier dead-deps: invalid --mode `{v}` (allowed: {})",
                            ALLOWED_DEAD_DEPENDENCY_MODES.join(", ")
                        );
                        return ExitCode::from(2);
                    }
                },
                None => {
                    eprintln!("order-up-verifier dead-deps: --mode needs a value");
                    return ExitCode::from(2);
                }
            },
            "--full-sweep" => full_sweep = true,
            "--json" => json_out = true,
            "-h" | "--help" => {
                println!("{USAGE}");
                return ExitCode::SUCCESS;
            }
            other => {
                eprintln!("order-up-verifier dead-deps: unknown argument {other}");
                return ExitCode::from(2);
            }
        }
    }

    match run_dead_deps_inner(
        data_dir,
        types_dir_arg,
        repo,
        base_ref,
        rev,
        mode_arg,
        full_sweep,
        json_out,
    )
    .await
    {
        Ok(true) => ExitCode::SUCCESS,
        Ok(false) => ExitCode::from(1),
        Err(e) => {
            eprintln!("order-up-verifier dead-deps: {e:#}");
            ExitCode::from(1)
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn run_dead_deps_inner(
    data_dir: PathBuf,
    types_dir_arg: Option<PathBuf>,
    repo: Option<PathBuf>,
    base_ref: Option<String>,
    rev: Option<String>,
    mode_arg: Option<DeadDependencyItemsMode>,
    full_sweep: bool,
    json_out: bool,
) -> Result<bool> {
    let raw_repo = repo.unwrap_or_else(|| PathBuf::from("."));
    let repo_root = git_text_in(&raw_repo, &["rev-parse", "--show-toplevel"])
        .map(PathBuf::from)
        .unwrap_or(raw_repo);

    let types_dir_resolved: Option<PathBuf> = types_dir_arg
        .filter(|p| p.is_dir())
        .or_else(|| {
            std::env::var_os("ORDER_UP_TYPES_DIR")
                .map(PathBuf::from)
                .filter(|p| p.is_dir())
        })
        .or_else(|| {
            let p = data_dir.join("types");
            p.is_dir().then_some(p)
        })
        .or_else(|| {
            let p = repo_root.join("kitchen/types");
            p.is_dir().then_some(p)
        });
    let types_opt = types_dir_resolved.as_deref();

    let head_sha = git_text_in(&repo_root, &["rev-parse", "--verify", "HEAD^{commit}"]).ok();
    let manifest_mode = if let Some(ref h) = head_sha {
        read_working_tree_manifest(&repo_root, h, types_opt)
            .ok()
            .flatten()
            .and_then(|p| p.scope)
            .and_then(|s| {
                if full_sweep {
                    s.dead_dependency_items_scheduled
                } else {
                    s.dead_dependency_items
                }
            })
    } else {
        None
    };

    // Explicit CLI invocation defaults to `warn` when neither `--mode` nor manifest specifies a mode.
    let mode = mode_arg.unwrap_or(match manifest_mode {
        Some(DeadDependencyItemsMode::Fail) => DeadDependencyItemsMode::Fail,
        Some(DeadDependencyItemsMode::Warn) | Some(DeadDependencyItemsMode::Off) | None => {
            DeadDependencyItemsMode::Warn
        }
    });

    if mode == DeadDependencyItemsMode::Off {
        let report = DeadDepScanReport::empty(full_sweep);
        if json_out {
            let out = serde_json::json!({
                "mode": mode.as_str(),
                "passed": true,
                "full_sweep": report.full_sweep,
                "changed_crates": report.changed_crates,
                "scanned_dep_crates": report.scanned_dep_crates,
                "candidates_checked": report.candidates_checked,
                "findings": report.findings,
            });
            println!("{out}");
        } else {
            println!("dead-dependency-items: off");
        }
        return Ok(true);
    }

    let (resolved_base, report) = if full_sweep {
        let graph = resolve_cargo_workspace(&repo_root)?;
        let report = scan_dead_dependency_items_full_sweep(&repo_root, &graph)?;
        (None, report)
    } else {
        let checked_out_head = head_sha
            .as_deref()
            .ok_or_else(|| anyhow!("Could not resolve HEAD in {}", repo_root.display()))?;
        let explicit_rev = if let Some(ref r) = rev {
            let resolved_rev = git_text_in(
                &repo_root,
                &[
                    "rev-parse",
                    "--verify",
                    "--end-of-options",
                    &format!("{r}^{{commit}}"),
                ],
            )?;
            ensure!(
                resolved_rev == checked_out_head,
                "--rev `{r}` ({}) does not match checked-out HEAD ({}); check out that revision first",
                short_sha(&resolved_rev),
                short_sha(checked_out_head)
            );
            Some(resolved_rev)
        } else {
            None
        };

        let (base_label, base_sha) = match base_ref {
            Some(ref r) => {
                let sha = git_text_in(&repo_root, &["merge-base", r, checked_out_head])
                    .or_else(|_| {
                        git_text_in(
                            &repo_root,
                            &[
                                "rev-parse",
                                "--verify",
                                "--end-of-options",
                                &format!("{r}^{{commit}}"),
                            ],
                        )
                    })
                    .map_err(|_| anyhow!("Could not resolve --base ref `{r}`"))?;
                (r.clone(), sha)
            }
            None => {
                let mut found: Option<(String, String)> = None;
                for cand in ["origin/main", "origin/master", "main", "master"] {
                    if git_text_in(
                        &repo_root,
                        &[
                            "rev-parse",
                            "--verify",
                            "--end-of-options",
                            &format!("{cand}^{{commit}}"),
                        ],
                    )
                    .is_ok()
                    {
                        let sha = git_text_in(&repo_root, &["merge-base", cand, checked_out_head])
                            .or_else(|_| {
                                git_text_in(
                                    &repo_root,
                                    &[
                                        "rev-parse",
                                        "--verify",
                                        "--end-of-options",
                                        &format!("{cand}^{{commit}}"),
                                    ],
                                )
                            })?;
                        found = Some((cand.to_owned(), sha));
                        break;
                    }
                }
                found.ok_or_else(|| {
                    anyhow!(
                        "Could not auto-detect base ref (tried origin/main, origin/master, main, master); pass --base REF"
                    )
                })?
            }
        };

        let report = match explicit_rev {
            Some(ref rev_sha) => scan_dead_dependency_items_git(&repo_root, &base_sha, rev_sha)?,
            None => scan_dead_dependency_items_working_tree(&repo_root, &base_sha)?,
        };
        (Some((base_label, base_sha)), report)
    };

    let passed = report.passes(mode);

    if json_out {
        let mut out = serde_json::json!({
            "mode": mode.as_str(),
            "passed": passed,
            "full_sweep": report.full_sweep,
            "changed_crates": report.changed_crates,
            "scanned_dep_crates": report.scanned_dep_crates,
            "candidates_checked": report.candidates_checked,
            "findings": report.findings,
        });
        if let (Some(obj), Some((ref label, ref sha))) = (out.as_object_mut(), &resolved_base) {
            obj.insert("base_ref".into(), serde_json::Value::String(label.clone()));
            obj.insert("base_sha".into(), serde_json::Value::String(sha.clone()));
        }
        println!("{out}");
    } else {
        if let Some((ref label, ref sha)) = resolved_base {
            println!(
                "dead-dependency-items: mode={} base={}@{} changed_crates={} scanned_deps={} candidates={} findings={}",
                mode.as_str(),
                label,
                short_sha(sha),
                join_or_none(&report.changed_crates),
                join_or_none(&report.scanned_dep_crates),
                report.candidates_checked,
                report.findings.len(),
            );
        } else {
            println!(
                "dead-dependency-items: mode={} full-sweep scanned_deps={} candidates={} findings={}",
                mode.as_str(),
                join_or_none(&report.scanned_dep_crates),
                report.candidates_checked,
                report.findings.len(),
            );
        }
        for finding in &report.findings {
            println!("  {}", finding.format_diagnostic());
        }
    }

    Ok(passed)
}
