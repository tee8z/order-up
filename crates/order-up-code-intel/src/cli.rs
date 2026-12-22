//! CLI entrypoint for `order-up code-intel <build|status|query|serve>`.

use std::ffi::OsString;
use std::io;
use std::path::{Path, PathBuf};
use std::process::Command;

use anyhow::{bail, Context, Result};

use crate::model::{EdgeKind, IndexScope, ScopeFilter};
use crate::scip::{decode_index, DEFAULT_MAX_SCIP_INPUT_BYTES};
use crate::store::{
    hash_file_sha256, BuildMetadata, CodeIntelStore, FileFreshnessChecker, FsFreshnessChecker,
    IndexBuilder, NoopFreshnessChecker, DEFAULT_LIMIT,
};

const USAGE: &str = "usage:
  order-up code-intel build --scip PATH --output PATH [--repo-root DIR] [--scope workspace|dep|contract] [--git-sha SHA] [--lockfile PATH]
  order-up code-intel status --db PATH [--deps-db PATH] [--repo-root DIR] [--json]
  order-up code-intel query --db PATH [--deps-db PATH] [--repo-root DIR] <search|symbol|refs|impls|api> <value> [action flags...]
  order-up code-intel serve --db PATH [--deps-db PATH] [--repo-root DIR]";

pub async fn run_cli(args: Vec<OsString>) -> Result<()> {
    let strings: Vec<String> = args
        .into_iter()
        .map(|s| s.to_string_lossy().into_owned())
        .collect();

    let Some(sub) = strings.first().map(String::as_str) else {
        println!("{USAGE}");
        return Ok(());
    };

    match sub {
        "--help" | "-h" | "help" => {
            println!("{USAGE}");
            Ok(())
        }
        "build" => run_build(&strings[1..]).await,
        "status" => run_status(&strings[1..]).await,
        "query" => run_query(&strings[1..]).await,
        "serve" => run_serve(&strings[1..]).await,
        other => bail!("unknown code-intel subcommand '{other}'\n{USAGE}"),
    }
}

async fn run_build(args: &[String]) -> Result<()> {
    let mut scip_path: Option<PathBuf> = None;
    let mut output_path: Option<PathBuf> = None;
    let mut repo_root: Option<PathBuf> = None;
    let mut scope = IndexScope::Workspace;
    let mut git_sha: Option<String> = None;
    let mut lockfile: Option<PathBuf> = None;

    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--scip" => {
                scip_path = Some(PathBuf::from(next_arg(args, &mut i, "--scip")?));
            }
            "--output" => {
                output_path = Some(PathBuf::from(next_arg(args, &mut i, "--output")?));
            }
            "--repo-root" => {
                repo_root = Some(PathBuf::from(next_arg(args, &mut i, "--repo-root")?));
            }
            "--scope" => {
                let raw = next_arg(args, &mut i, "--scope")?;
                scope = IndexScope::parse(&raw).ok_or_else(|| {
                    anyhow::anyhow!("invalid --scope '{raw}' (expected workspace|dep|contract)")
                })?;
            }
            "--git-sha" => {
                git_sha = Some(next_arg(args, &mut i, "--git-sha")?);
            }
            "--lockfile" => {
                lockfile = Some(PathBuf::from(next_arg(args, &mut i, "--lockfile")?));
            }
            "--help" | "-h" => {
                println!("{USAGE}");
                return Ok(());
            }
            other => bail!("unknown build flag '{other}'\n{USAGE}"),
        }
        i += 1;
    }

    let scip_path = scip_path.ok_or_else(|| anyhow::anyhow!("missing required --scip PATH"))?;
    let output_path =
        output_path.ok_or_else(|| anyhow::anyhow!("missing required --output PATH"))?;

    let resolved_git_sha = match git_sha {
        Some(sha) => sha,
        None => repo_root
            .as_deref()
            .and_then(detect_git_head)
            .unwrap_or_default(),
    };
    let lockfile_sha = match lockfile {
        Some(path) => {
            hash_file_sha256(&path).with_context(|| format!("hash lockfile {}", path.display()))?
        }
        None => String::new(),
    };

    let bytes = read_capped_file(&scip_path, DEFAULT_MAX_SCIP_INPUT_BYTES)
        .with_context(|| format!("read SCIP file {}", scip_path.display()))?;
    let decoded = decode_index(&bytes)
        .with_context(|| format!("decode SCIP protobuf {}", scip_path.display()))?;

    let builder = IndexBuilder::create_for(
        &output_path,
        BuildMetadata {
            scope,
            git_sha: resolved_git_sha,
            lockfile_sha,
            repo_root,
        },
    )
    .await?;
    let published = builder
        .ingest_scip(&decoded)
        .await?
        .finalize(&output_path)
        .await?;

    println!(
        "{}",
        serde_json::json!({
            "path": published.path,
            "files": published.files_count,
            "symbols": published.symbols_count,
            "edges": published.edges_count,
        })
    );
    Ok(())
}

async fn run_status(args: &[String]) -> Result<()> {
    let mut db: Option<PathBuf> = None;
    let mut deps_db: Option<PathBuf> = None;
    let mut repo_root: Option<PathBuf> = None;
    let mut json_out = false;

    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--db" => db = Some(PathBuf::from(next_arg(args, &mut i, "--db")?)),
            "--deps-db" => deps_db = Some(PathBuf::from(next_arg(args, &mut i, "--deps-db")?)),
            "--repo-root" => {
                repo_root = Some(PathBuf::from(next_arg(args, &mut i, "--repo-root")?))
            }
            "--json" => json_out = true,
            "--help" | "-h" => {
                println!("{USAGE}");
                return Ok(());
            }
            other => bail!("unknown status flag '{other}'\n{USAGE}"),
        }
        i += 1;
    }

    let db = db.ok_or_else(|| anyhow::anyhow!("missing required --db PATH"))?;
    let store = CodeIntelStore::open(&db, deps_db.as_deref(), make_checker(repo_root)).await?;
    let report = store.status().await?;
    if json_out {
        println!("{}", serde_json::to_string_pretty(&report)?);
    } else {
        for m in &report.databases {
            println!(
                "{}: scope={} git={} lock={} files={} symbols={} edges={}",
                m.db_role,
                m.scope,
                if m.git_sha.is_empty() {
                    "-"
                } else {
                    &m.git_sha
                },
                if m.lockfile_sha.is_empty() {
                    "-"
                } else {
                    &m.lockfile_sha
                },
                m.files_count,
                m.symbols_count,
                m.edges_count
            );
        }
        if report.repo_root_checked {
            println!("stale_files={}", report.stale_files_count);
            for path in &report.stale_files_sample {
                println!("  stale: {path}");
            }
        }
    }
    Ok(())
}

async fn run_serve(args: &[String]) -> Result<()> {
    let mut db: Option<PathBuf> = None;
    let mut deps_db: Option<PathBuf> = None;
    let mut repo_root: Option<PathBuf> = None;

    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--db" => db = Some(PathBuf::from(next_arg(args, &mut i, "--db")?)),
            "--deps-db" => deps_db = Some(PathBuf::from(next_arg(args, &mut i, "--deps-db")?)),
            "--repo-root" => {
                repo_root = Some(PathBuf::from(next_arg(args, &mut i, "--repo-root")?))
            }
            "--help" | "-h" => {
                println!("{USAGE}");
                return Ok(());
            }
            other => bail!("unknown serve flag '{other}'\n{USAGE}"),
        }
        i += 1;
    }

    let db = db.ok_or_else(|| anyhow::anyhow!("missing required --db PATH"))?;
    let store = CodeIntelStore::open(&db, deps_db.as_deref(), make_checker(repo_root)).await?;
    let stdin = io::stdin();
    let stdout = io::stdout();
    crate::mcp::serve_stdio_io(&store, stdin.lock(), stdout.lock()).await
}

async fn run_query(args: &[String]) -> Result<()> {
    let mut db: Option<PathBuf> = None;
    let mut deps_db: Option<PathBuf> = None;
    let mut repo_root: Option<PathBuf> = None;
    let mut scope: Option<ScopeFilter> = None;
    let mut package: Option<String> = None;
    let mut module: Option<String> = None;
    let mut limit: Option<usize> = None;
    let mut offset: Option<usize> = None;
    let mut positional: Vec<String> = Vec::new();
    let mut after_double_dash = false;

    let mut i = 0;
    while i < args.len() {
        let arg = args[i].as_str();
        if after_double_dash {
            positional.push(arg.to_owned());
            i += 1;
            continue;
        }
        match arg {
            "--" => after_double_dash = true,
            "--db" => db = Some(PathBuf::from(next_arg(args, &mut i, "--db")?)),
            "--deps-db" => deps_db = Some(PathBuf::from(next_arg(args, &mut i, "--deps-db")?)),
            "--repo-root" => {
                repo_root = Some(PathBuf::from(next_arg(args, &mut i, "--repo-root")?))
            }
            "--scope" => {
                let raw = next_arg(args, &mut i, "--scope")?;
                scope = Some(
                    ScopeFilter::parse(&raw)
                        .ok_or_else(|| anyhow::anyhow!("invalid --scope '{raw}'"))?,
                );
            }
            "--package" => package = Some(next_arg(args, &mut i, "--package")?),
            "--module" => module = Some(next_arg(args, &mut i, "--module")?),
            "--limit" => limit = Some(next_arg(args, &mut i, "--limit")?.parse()?),
            "--offset" => offset = Some(next_arg(args, &mut i, "--offset")?.parse()?),
            "--help" | "-h" => {
                println!("{USAGE}");
                return Ok(());
            }
            other if other.starts_with('-') => {
                bail!("unknown query flag '{other}'\n{USAGE}");
            }
            other => positional.push(other.to_owned()),
        }
        i += 1;
    }

    if positional.len() != 2 {
        bail!(
            "query requires exactly <search|symbol|refs|impls|api> <value> (got {} positional args)\n{USAGE}",
            positional.len()
        );
    }

    let action = positional[0].as_str();
    let target = positional[1].as_str();

    // Reject action-specific flags that do not apply to the selected query action.
    match action {
        "search" => {
            if module.is_some() {
                bail!("--module is only valid with 'query api'");
            }
        }
        "symbol" => {
            if scope.is_some()
                || package.is_some()
                || module.is_some()
                || limit.is_some()
                || offset.is_some()
            {
                bail!("'query symbol' does not accept --scope, --package, --module, --limit, or --offset");
            }
        }
        "refs" | "impls" => {
            if scope.is_some() || package.is_some() || module.is_some() {
                bail!("'query {action}' does not accept --scope, --package, or --module");
            }
        }
        "api" => {
            if scope.is_some() || package.is_some() {
                bail!("'query api' takes package as positional argument and does not accept --scope or --package");
            }
        }
        other => bail!("unknown query action '{other}' (expected search|symbol|refs|impls|api)"),
    }

    let db = db.ok_or_else(|| anyhow::anyhow!("missing required --db PATH"))?;
    let store = CodeIntelStore::open(&db, deps_db.as_deref(), make_checker(repo_root)).await?;
    let resolved_limit = limit.unwrap_or(DEFAULT_LIMIT);
    let resolved_offset = offset.unwrap_or(0);

    let output = match action {
        "search" => serde_json::to_string_pretty(
            &store
                .search_symbols(
                    target,
                    scope.unwrap_or_default(),
                    package.as_deref(),
                    resolved_limit,
                    resolved_offset,
                )
                .await?,
        )?,
        "symbol" => serde_json::to_string_pretty(&store.get_symbol(target).await?)?,
        "refs" => serde_json::to_string_pretty(
            &store
                .find_edges(target, EdgeKind::Reference, resolved_limit, resolved_offset)
                .await?,
        )?,
        "impls" => serde_json::to_string_pretty(
            &store
                .find_edges(
                    target,
                    EdgeKind::Implements,
                    resolved_limit,
                    resolved_offset,
                )
                .await?,
        )?,
        "api" => serde_json::to_string_pretty(
            &store
                .list_package_api(target, module.as_deref(), resolved_limit, resolved_offset)
                .await?,
        )?,
        _ => unreachable!(),
    };
    println!("{output}");
    Ok(())
}

fn make_checker(repo_root: Option<PathBuf>) -> Box<dyn FileFreshnessChecker> {
    match repo_root {
        Some(root) => Box::new(FsFreshnessChecker::new(root)),
        None => Box::new(NoopFreshnessChecker),
    }
}

fn next_arg(args: &[String], index: &mut usize, flag: &str) -> Result<String> {
    *index += 1;
    args.get(*index)
        .cloned()
        .ok_or_else(|| anyhow::anyhow!("missing value for {flag}"))
}

fn detect_git_head(repo_root: &Path) -> Option<String> {
    let out = Command::new("git")
        .arg("-C")
        .arg(repo_root)
        .args(["rev-parse", "HEAD"])
        .output()
        .ok()?;
    if !out.status.success() {
        return None;
    }
    let sha = String::from_utf8(out.stdout).ok()?.trim().to_owned();
    (!sha.is_empty()).then_some(sha)
}

/// Open `path` once and read at most `max_bytes + 1` bytes from that handle.
fn read_capped_file(path: &Path, max_bytes: u64) -> Result<Vec<u8>> {
    use std::io::Read;
    let file = std::fs::File::open(path)?;
    let mut bytes = Vec::new();
    file.take(max_bytes.saturating_add(1))
        .read_to_end(&mut bytes)?;
    if (bytes.len() as u64) > max_bytes {
        bail!(
            "SCIP input {} exceeded {} byte budget",
            path.display(),
            max_bytes
        );
    }
    Ok(bytes)
}
