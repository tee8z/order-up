//! CLI entrypoint for `order-up code-intel <build|status|query|serve>`.

use std::ffi::OsString;
use std::io;
use std::path::{Path, PathBuf};
use std::process::Command;

use anyhow::{bail, Context, Result};

use crate::cache::{resolve_cache_entry, CacheEcosystem};
use crate::extractors::{
    contracts::{extract_openapi_or_schema, extract_proto},
    go_doc::extract_go_doc,
    python::extract_griffe_json,
    read_capped_bytes, read_capped_utf8,
    rustdoc::extract_rustdoc_json,
    typescript::extract_ts_dts_path,
    ExtractFormat, DEFAULT_MAX_EXTRACT_INPUT_BYTES,
};
use crate::model::{EdgeKind, IndexScope, ScopeFilter};
use crate::scip::{decode_index, DEFAULT_MAX_SCIP_INPUT_BYTES};
use crate::store::{
    hash_file_sha256, BuildMetadata, CodeIntelStore, FileFreshnessChecker, FsFreshnessChecker,
    IndexBuilder, NoopFreshnessChecker, DEFAULT_LIMIT,
};

const USAGE: &str = "usage:
  order-up code-intel build --scip PATH --output PATH [--repo-root DIR] [--scope workspace|dep|contract] [--git-sha SHA] [--lockfile PATH]
  order-up code-intel extract --format <rustdoc|ts-dts|griffe|go-doc|openapi|proto> --input PATH [--input PATH ...] --output PATH [--scope dep|contract|workspace] [--package NAME] [--version VER] [--lockfile PATH] [--git-sha SHA]
  order-up code-intel cache-path --cache-dir DIR --ecosystem <cargo|npm|python|gomod|contract> --lockfile PATH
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
        "extract" => run_extract(&strings[1..]).await,
        "cache-path" => run_cache_path(&strings[1..]),
        "status" => run_status(&strings[1..]).await,
        "query" => run_query(&strings[1..]).await,
        "serve" => run_serve(&strings[1..]).await,
        other => bail!("unknown code-intel subcommand '{other}'\n{USAGE}"),
    }
}

async fn run_extract(args: &[String]) -> Result<()> {
    let mut format: Option<ExtractFormat> = None;
    let mut inputs: Vec<PathBuf> = Vec::new();
    let mut output_path: Option<PathBuf> = None;
    let mut scope: Option<IndexScope> = None;
    let mut package: Option<String> = None;
    let mut version: Option<String> = None;
    let mut git_sha: Option<String> = None;
    let mut lockfile: Option<PathBuf> = None;

    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--format" => {
                let raw = next_arg(args, &mut i, "--format")?;
                format = Some(ExtractFormat::parse(&raw).ok_or_else(|| {
                    anyhow::anyhow!(
                        "invalid --format '{raw}' (expected rustdoc|ts-dts|griffe|go-doc|openapi|proto)"
                    )
                })?);
            }
            "--input" => inputs.push(PathBuf::from(next_arg(args, &mut i, "--input")?)),
            "--output" => output_path = Some(PathBuf::from(next_arg(args, &mut i, "--output")?)),
            "--scope" => {
                let raw = next_arg(args, &mut i, "--scope")?;
                scope = Some(IndexScope::parse(&raw).ok_or_else(|| {
                    anyhow::anyhow!("invalid --scope '{raw}' (expected workspace|dep|contract)")
                })?);
            }
            "--package" => package = Some(next_arg(args, &mut i, "--package")?),
            "--version" => version = Some(next_arg(args, &mut i, "--version")?),
            "--git-sha" => git_sha = Some(next_arg(args, &mut i, "--git-sha")?),
            "--lockfile" => lockfile = Some(PathBuf::from(next_arg(args, &mut i, "--lockfile")?)),
            "--help" | "-h" => {
                println!("{USAGE}");
                return Ok(());
            }
            other => bail!("unknown extract flag '{other}'\n{USAGE}"),
        }
        i += 1;
    }

    let format = format.ok_or_else(|| anyhow::anyhow!("missing required --format"))?;
    if inputs.is_empty() {
        bail!("missing required --input PATH");
    }
    let output_path =
        output_path.ok_or_else(|| anyhow::anyhow!("missing required --output PATH"))?;
    let resolved_scope = scope.unwrap_or_else(|| format.default_scope());
    let lockfile_sha = match lockfile {
        Some(path) => {
            hash_file_sha256(&path).with_context(|| format!("hash lockfile {}", path.display()))?
        }
        None => String::new(),
    };

    let input_labels = derive_distinct_input_paths(&inputs)?;

    let mut builder = IndexBuilder::create_for(
        &output_path,
        BuildMetadata {
            scope: resolved_scope,
            git_sha: git_sha.unwrap_or_default(),
            lockfile_sha,
            repo_root: None,
        },
    )
    .await?;

    let mut truncated_packages = 0usize;
    for (input, rel_display) in inputs.iter().zip(input_labels.iter()) {
        let batch = match format {
            ExtractFormat::RustdocJson => {
                let bytes = read_capped_bytes(input, DEFAULT_MAX_EXTRACT_INPUT_BYTES)?;
                extract_rustdoc_json(
                    &bytes,
                    resolved_scope,
                    package.as_deref(),
                    version.as_deref(),
                )?
            }
            ExtractFormat::TsDts => extract_ts_dts_path(
                input,
                resolved_scope,
                package.as_deref(),
                version.as_deref(),
            )?,
            ExtractFormat::GriffeJson => {
                let bytes = read_capped_bytes(input, DEFAULT_MAX_EXTRACT_INPUT_BYTES)?;
                extract_griffe_json(
                    &bytes,
                    resolved_scope,
                    package.as_deref(),
                    version.as_deref(),
                )?
            }
            ExtractFormat::GoDoc => {
                let text = read_capped_utf8(input, DEFAULT_MAX_EXTRACT_INPUT_BYTES)?;
                extract_go_doc(
                    &text,
                    resolved_scope,
                    package.as_deref(),
                    version.as_deref(),
                )?
            }
            ExtractFormat::OpenApi => {
                let bytes = read_capped_bytes(input, DEFAULT_MAX_EXTRACT_INPUT_BYTES)?;
                extract_openapi_or_schema(
                    &bytes,
                    rel_display,
                    resolved_scope,
                    package.as_deref(),
                    version.as_deref(),
                )?
            }
            ExtractFormat::Proto => {
                let text = read_capped_utf8(input, DEFAULT_MAX_EXTRACT_INPUT_BYTES)?;
                extract_proto(
                    &text,
                    rel_display,
                    resolved_scope,
                    package.as_deref(),
                    version.as_deref(),
                )?
            }
        };
        truncated_packages = truncated_packages.saturating_add(batch.truncated_packages);
        builder = builder.ingest_records(&batch).await?;
    }

    let published = builder.finalize(&output_path).await?;
    println!(
        "{}",
        serde_json::json!({
            "path": published.path,
            "format": format.tool_name(),
            "scope": resolved_scope.as_str(),
            "files": published.files_count,
            "symbols": published.symbols_count,
            "edges": published.edges_count,
            "truncated_packages": truncated_packages,
        })
    );
    Ok(())
}

/// Derive stable, distinct relative display paths for CLI `--input` arguments so
/// repeated files sharing a basename (`a/service.proto`, `b/service.proto`) never
/// alias the same `files.rel_path` row. Resolves existing paths (applying `..` and
/// symlinks) before checking duplicate identity and computing their common ancestor.
fn derive_distinct_input_paths(inputs: &[PathBuf]) -> Result<Vec<String>> {
    use std::collections::BTreeSet;
    use std::path::Component;

    let cwd = std::env::current_dir().context("resolve current working directory")?;
    let mut resolved: Vec<PathBuf> = Vec::with_capacity(inputs.len());
    for p in inputs {
        let canonical = std::fs::canonicalize(p).unwrap_or_else(|_| {
            let abs = if p.is_absolute() {
                p.clone()
            } else {
                cwd.join(p)
            };
            normalize_lexical_path(&abs)
        });
        resolved.push(canonical);
    }

    // Reject duplicate resolved identities before computing display labels.
    let mut seen_resolved = BTreeSet::new();
    for path in &resolved {
        if !seen_resolved.insert(path.clone()) {
            bail!(
                "duplicate --input path resolving to '{}'; pass distinct files",
                path.display()
            );
        }
    }

    let mut labels = Vec::with_capacity(inputs.len());
    if resolved.len() == 1 {
        let label = resolved[0]
            .file_name()
            .and_then(|s| s.to_str())
            .filter(|s| !s.is_empty())
            .ok_or_else(|| anyhow::anyhow!("invalid --input path: {}", inputs[0].display()))?;
        labels.push(label.to_owned());
    } else {
        let segs_list: Vec<Vec<String>> = resolved
            .iter()
            .map(|p| {
                p.components()
                    .filter_map(|c| match c {
                        Component::Normal(s) => Some(s.to_string_lossy().into_owned()),
                        _ => None,
                    })
                    .collect()
            })
            .collect();

        let min_parent_len = segs_list
            .iter()
            .map(|segs| segs.len().saturating_sub(1))
            .min()
            .unwrap_or(0);
        let mut common_len = 0usize;
        while common_len < min_parent_len
            && segs_list
                .iter()
                .all(|segs| segs[common_len] == segs_list[0][common_len])
        {
            common_len += 1;
        }
        for segs in &segs_list {
            let rel = segs[common_len..].join("/");
            if rel.is_empty() {
                bail!("invalid empty --input path");
            }
            labels.push(rel);
        }
    }

    let mut seen_labels = BTreeSet::new();
    for label in &labels {
        if !seen_labels.insert(label.as_str()) {
            bail!("ambiguous or duplicate --input path '{label}'; pass distinct file paths");
        }
    }
    Ok(labels)
}

fn normalize_lexical_path(path: &Path) -> PathBuf {
    use std::path::Component;

    let mut out = PathBuf::new();
    for comp in path.components() {
        match comp {
            Component::Prefix(p) => out.push(p.as_os_str()),
            Component::RootDir => out.push(comp.as_os_str()),
            Component::CurDir => {}
            Component::ParentDir => {
                out.pop();
            }
            Component::Normal(seg) => out.push(seg),
        }
    }
    out
}

fn run_cache_path(args: &[String]) -> Result<()> {
    let mut cache_dir: Option<PathBuf> = None;
    let mut ecosystem: Option<CacheEcosystem> = None;
    let mut lockfile: Option<PathBuf> = None;

    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--cache-dir" => {
                cache_dir = Some(PathBuf::from(next_arg(args, &mut i, "--cache-dir")?))
            }
            "--ecosystem" => {
                let raw = next_arg(args, &mut i, "--ecosystem")?;
                ecosystem = Some(CacheEcosystem::parse(&raw).ok_or_else(|| {
                    anyhow::anyhow!(
                        "invalid --ecosystem '{raw}' (expected cargo|npm|python|gomod|contract)"
                    )
                })?);
            }
            "--lockfile" => lockfile = Some(PathBuf::from(next_arg(args, &mut i, "--lockfile")?)),
            "--help" | "-h" => {
                println!("{USAGE}");
                return Ok(());
            }
            other => bail!("unknown cache-path flag '{other}'\n{USAGE}"),
        }
        i += 1;
    }

    let cache_dir = cache_dir.ok_or_else(|| anyhow::anyhow!("missing required --cache-dir DIR"))?;
    let ecosystem = ecosystem.ok_or_else(|| anyhow::anyhow!("missing required --ecosystem"))?;
    let lockfile = lockfile.ok_or_else(|| anyhow::anyhow!("missing required --lockfile PATH"))?;

    let entry = resolve_cache_entry(&cache_dir, ecosystem, &lockfile)?;
    println!("{}", serde_json::to_string_pretty(&entry)?);
    Ok(())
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

    let bytes = read_capped_bytes(&scip_path, DEFAULT_MAX_SCIP_INPUT_BYTES)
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
