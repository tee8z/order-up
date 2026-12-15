//! CLI entrypoint for `order-up-autodeploy`.

use std::path::PathBuf;
use std::process::ExitCode;

use anyhow::{Context, Result, bail};
use order_up_autodeploy::{AutoDeployer, Options, Outcome};

enum Subcommand {
    Run,
    Deploy { sha: String, force: bool },
    Rollback { force: bool },
    Retry,
    Status { json: bool },
}

fn parse_args() -> Result<(Options, Subcommand)> {
    let home = std::env::var_os("HOME")
        .map(PathBuf::from)
        .context("HOME environment variable not set")?;
    let mut opts = Options::with_defaults(home);

    let raw: Vec<String> = std::env::args().skip(1).collect();
    let mut i = 0;
    let mut subcommand: Option<String> = None;
    let mut positional: Vec<String> = Vec::new();
    let mut force = false;
    let mut json = false;

    while i < raw.len() {
        let arg = &raw[i];
        let (flag, inline_val) = match arg.split_once('=') {
            Some((k, v)) if k.starts_with("--") => (k, Some(v.to_string())),
            _ => (arg.as_str(), None),
        };
        let next_val = |idx: &mut usize, inline: Option<String>| -> Result<String> {
            if let Some(v) = inline {
                return Ok(v);
            }
            *idx += 1;
            raw.get(*idx)
                .cloned()
                .with_context(|| format!("missing value for {flag}"))
        };

        match flag {
            "--repo" => opts.repo = next_val(&mut i, inline_val)?,
            "--branch" => opts.branch = next_val(&mut i, inline_val)?,
            "--state-dir" => opts.state_dir = PathBuf::from(next_val(&mut i, inline_val)?),
            "--plugin-dir" => {
                let v = next_val(&mut i, inline_val)?;
                opts.plugin_dir = if v.is_empty() {
                    None
                } else {
                    Some(PathBuf::from(v))
                };
            }
            "--host-revision-file" => {
                opts.host_revision_file = PathBuf::from(next_val(&mut i, inline_val)?);
            }
            "--nix-bin" => opts.nix_bin = next_val(&mut i, inline_val)?,
            "--lab-gate-bin" => opts.lab_gate_bin = next_val(&mut i, inline_val)?,
            "--paseo-bin" => opts.paseo_bin = next_val(&mut i, inline_val)?,
            "--server-enabled" => opts.server_enabled = true,
            "--no-server-enabled" => opts.server_enabled = false,
            "--server-port" => opts.server_port = next_val(&mut i, inline_val)?.parse()?,
            "--server-unit" => opts.server_unit = next_val(&mut i, inline_val)?,
            "--server-build-cmd" => opts.server_build_cmd.push(next_val(&mut i, inline_val)?),
            "--board-enabled" => opts.board_enabled = true,
            "--no-board-enabled" => opts.board_enabled = false,
            "--board-port" => opts.board_port = next_val(&mut i, inline_val)?.parse()?,
            "--board-unit" => opts.board_unit = next_val(&mut i, inline_val)?,
            "--board-build-cmd" => opts.board_build_cmd.push(next_val(&mut i, inline_val)?),
            "--skip-slot-check" => opts.skip_slot_check = true,
            "--skip-controller" => opts.skip_controller = true,
            "--no-gate" => opts.no_gate = true,
            "--build-timeout" => {
                opts.build_timeout_secs = next_val(&mut i, inline_val)?.parse()?;
            }
            "--health-timeout" => {
                opts.health_timeout_secs = next_val(&mut i, inline_val)?.parse()?;
            }
            "--force" => force = true,
            "--json" => json = true,
            "-h" | "--help" => {
                println!(
                    "Usage: order-up-autodeploy [OPTIONS] <run|deploy <sha>|rollback|retry|status>"
                );
                std::process::exit(0);
            }
            other if other.starts_with('-') => bail!("unknown option: {other}"),
            other => {
                if subcommand.is_none() {
                    subcommand = Some(other.to_string());
                } else {
                    positional.push(other.to_string());
                }
            }
        }
        i += 1;
    }

    let cmd = match subcommand.as_deref() {
        Some("run") | None => Subcommand::Run,
        Some("deploy") => {
            let sha = positional
                .into_iter()
                .next()
                .context("deploy requires a 40-hex commit SHA")?;
            Subcommand::Deploy { sha, force }
        }
        Some("rollback") => Subcommand::Rollback { force },
        Some("retry") => Subcommand::Retry,
        Some("status") => Subcommand::Status { json },
        Some(other) => bail!("unknown subcommand: {other}"),
    };
    Ok((opts, cmd))
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> ExitCode {
    let (opts, cmd) = match parse_args() {
        Ok(v) => v,
        Err(err) => {
            eprintln!("order-up-autodeploy: {err:#}");
            return ExitCode::from(2);
        }
    };
    let mut deployer = match AutoDeployer::new(opts) {
        Ok(d) => d,
        Err(err) => {
            eprintln!("order-up-autodeploy: {err:#}");
            return ExitCode::from(1);
        }
    };

    let result = match cmd {
        Subcommand::Run => deployer.run_pass().await.map(|o| {
            println!("{}", o.as_str());
            o != Outcome::Failed
        }),
        Subcommand::Deploy { sha, force } => deployer.deploy_commit(&sha, force).await.map(|o| {
            println!("{}", o.as_str());
            o != Outcome::Failed
        }),
        Subcommand::Rollback { force } => deployer.rollback(force).await.map(|()| true),
        Subcommand::Retry => deployer.retry().await.map(|o| {
            println!("{}", o.as_str());
            o != Outcome::Failed
        }),
        Subcommand::Status { json } => deployer.format_status(json).map(|txt| {
            print!("{txt}");
            true
        }),
    };

    match result {
        Ok(true) => ExitCode::SUCCESS,
        Ok(false) => ExitCode::from(1),
        Err(err) => {
            eprintln!("order-up-autodeploy: {err:#}");
            ExitCode::from(1)
        }
    }
}
