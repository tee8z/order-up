//! CLI entrypoint for `order-up check <detect|parse|run>`.

use std::collections::BTreeSet;
use std::ffi::OsString;
use std::io::{self, Read};
use std::path::{Path, PathBuf};

use anyhow::{bail, Context, Result};

use crate::model::{
    finalize_report, normalize_diag_path, CodeDiagnostic, Ecosystem, Severity, Stage, StageTarget,
    TestFailure, DEFAULT_MAX_ITEMS, DEFAULT_MAX_PARSE_RETAINED_BYTES, DEFAULT_MAX_REPORT_BYTES,
    DEFAULT_MAX_SUBPROCESS_BYTES, DEFAULT_TIMEOUT_SECS, MAX_ITEMS_LIMIT, MIN_REPORT_BYTES,
};
use crate::parsers::{parse_by_format_into, ParseFormat, ParsedBucket};
use crate::runner::{detect_ecosystems, run_staged_check, CheckRunConfig, LiveCommandRunner};

const USAGE: &str = "usage:
  order-up check detect [--repo-root DIR] [--json]
  order-up check parse --format <cargo|cargo-test|tsc|vitest|pyright|pytest|go-vet|go-test> [--input PATH|-] [--repo-root DIR] [--stage check|compile|test] [--edited-file PATH ...] [--max-items N] [--max-bytes N] [--text]
  order-up check run [--repo-root DIR] [--ecosystem rust|ts|python|go] [--stage check|compile|test|all] [--edited-file PATH ...] [--package PKG] [--test-filter FILTER] [--timeout SECS] [--continue-on-error] [--max-items N] [--max-bytes N] [--text]";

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
        "detect" => run_detect(&strings[1..]),
        "parse" => run_parse(&strings[1..]),
        "run" => run_execute(&strings[1..]).await,
        other => bail!("unknown check subcommand '{other}'\n{USAGE}"),
    }
}

fn run_detect(args: &[String]) -> Result<()> {
    let mut repo_root: Option<PathBuf> = None;
    let mut json_out = false;

    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--repo-root" => {
                repo_root = Some(PathBuf::from(next_arg(args, &mut i, "--repo-root")?));
            }
            "--json" => json_out = true,
            "--help" | "-h" => {
                println!("{USAGE}");
                return Ok(());
            }
            other => bail!("unknown detect flag '{other}'\n{USAGE}"),
        }
        i += 1;
    }

    let root = match repo_root {
        Some(r) => r,
        None => std::env::current_dir().context("resolve current directory")?,
    };
    let ecosystems = detect_ecosystems(&root);
    if json_out {
        println!(
            "{}",
            serde_json::to_string_pretty(&serde_json::json!({
                "repo_root": root,
                "ecosystems": ecosystems,
            }))?
        );
    } else if ecosystems.is_empty() {
        println!("none");
    } else {
        let names: Vec<&str> = ecosystems.iter().map(|e| e.as_str()).collect();
        println!("{}", names.join(","));
    }
    Ok(())
}

fn run_parse(args: &[String]) -> Result<()> {
    let mut format: Option<ParseFormat> = None;
    let mut input_path: Option<String> = None;
    let mut repo_root: Option<PathBuf> = None;
    let mut stage: Option<Stage> = None;
    let mut edited_files: Vec<String> = Vec::new();
    let mut max_items = DEFAULT_MAX_ITEMS;
    let mut max_bytes = DEFAULT_MAX_REPORT_BYTES;
    let mut text_out = false;

    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--format" => {
                let raw = next_arg(args, &mut i, "--format")?;
                format = Some(ParseFormat::parse(&raw).ok_or_else(|| {
                    anyhow::anyhow!(
                        "invalid --format '{raw}' (expected cargo|cargo-test|tsc|vitest|pyright|pytest|go-vet|go-test)"
                    )
                })?);
            }
            "--input" => input_path = Some(next_arg(args, &mut i, "--input")?),
            "--repo-root" => {
                repo_root = Some(PathBuf::from(next_arg(args, &mut i, "--repo-root")?));
            }
            "--stage" => {
                let raw = next_arg(args, &mut i, "--stage")?;
                stage = Some(Stage::parse_stage(&raw).ok_or_else(|| {
                    anyhow::anyhow!("invalid --stage '{raw}' (expected check|compile|test)")
                })?);
            }
            "--edited-file" => edited_files.push(next_arg(args, &mut i, "--edited-file")?),
            "--max-items" => {
                max_items = parse_bounded_usize(
                    &next_arg(args, &mut i, "--max-items")?,
                    "--max-items",
                    1,
                    MAX_ITEMS_LIMIT,
                )?;
            }
            "--max-bytes" => {
                max_bytes = parse_bounded_usize(
                    &next_arg(args, &mut i, "--max-bytes")?,
                    "--max-bytes",
                    MIN_REPORT_BYTES,
                    1024 * 1024,
                )?;
            }
            "--text" => text_out = true,
            "--help" | "-h" => {
                println!("{USAGE}");
                return Ok(());
            }
            other => bail!("unknown parse flag '{other}'\n{USAGE}"),
        }
        i += 1;
    }

    let format = format.ok_or_else(|| anyhow::anyhow!("missing required --format"))?;
    let resolved_stage = stage.unwrap_or_else(|| format.default_stage());

    let (raw_text, raw_truncated) = match input_path.as_deref() {
        None | Some("-") => read_capped_reader(io::stdin().lock(), DEFAULT_MAX_SUBPROCESS_BYTES)?,
        Some(path) => read_capped_regular_file(Path::new(path), DEFAULT_MAX_SUBPROCESS_BYTES)?,
    };

    let edited_set: BTreeSet<String> = edited_files
        .iter()
        .map(|f| normalize_diag_path(f, repo_root.as_deref()))
        .collect();
    let mut bucket = ParsedBucket::with_budget_and_edited_files(
        DEFAULT_MAX_PARSE_RETAINED_BYTES,
        edited_set.clone(),
    );
    parse_by_format_into(
        format,
        &raw_text,
        repo_root.as_deref(),
        resolved_stage,
        &mut bucket,
    );
    // Fail closed for ALL formats whenever input was truncated at the byte cap and no
    // error/failure was recovered in the retained prefix (the first error may have been cut off).
    if raw_truncated && !bucket.has_any_errors() {
        match format {
            ParseFormat::CargoTest
            | ParseFormat::VitestJson
            | ParseFormat::Pytest
            | ParseFormat::GoTestJson => {
                bucket.push_failure(TestFailure {
                    suite: format!("<{}>", format.ecosystem().as_str()),
                    test: "<truncated-input>".to_owned(),
                    file: None,
                    line: None,
                    message:
                        "input was truncated at the byte cap before any failure was recovered; report is incomplete"
                            .to_owned(),
                });
            }
            ParseFormat::CargoJson
            | ParseFormat::Tsc
            | ParseFormat::PyrightJson
            | ParseFormat::GoVet => {
                bucket.push_diagnostic(CodeDiagnostic {
                    file: format!("<{}>", format.ecosystem().as_str()),
                    line: None,
                    col: None,
                    end_line: None,
                    end_col: None,
                    severity: Severity::Error,
                    code: Some("truncated-input".to_owned()),
                    message:
                        "input was truncated at the byte cap before any error was recovered; report is incomplete"
                            .to_owned(),
                    suggested_fix: None,
                    in_edited_files: false,
                    stage: resolved_stage,
                });
            }
        }
    }
    let has_errors = bucket.has_any_errors();
    let dropped_diags = bucket.dropped_diagnostics;
    let dropped_fails = bucket.dropped_test_failures;
    let test_failures = std::mem::take(&mut bucket.test_failures);
    let diagnostics = bucket.into_diagnostics();
    let report = finalize_report(
        format.ecosystem(),
        !has_errors,
        has_errors.then_some(resolved_stage),
        Vec::new(),
        diagnostics,
        test_failures,
        dropped_diags,
        dropped_fails,
        &edited_set,
        raw_truncated,
        max_items,
        max_bytes,
    );

    if text_out {
        print!("{}", report.render_compact_text_bounded(max_bytes));
    } else {
        print!("{}", report.to_json_line()?);
    }
    Ok(())
}

async fn run_execute(args: &[String]) -> Result<()> {
    let mut repo_root: Option<PathBuf> = None;
    let mut ecosystem: Option<Ecosystem> = None;
    let mut target = StageTarget::All;
    let mut edited_files: Vec<String> = Vec::new();
    let mut package: Option<String> = None;
    let mut test_filter: Option<String> = None;
    let mut timeout_secs = DEFAULT_TIMEOUT_SECS;
    let mut continue_on_error = false;
    let mut max_items = DEFAULT_MAX_ITEMS;
    let mut max_bytes = DEFAULT_MAX_REPORT_BYTES;
    let mut text_out = false;

    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--repo-root" => {
                repo_root = Some(PathBuf::from(next_arg(args, &mut i, "--repo-root")?));
            }
            "--ecosystem" => {
                let raw = next_arg(args, &mut i, "--ecosystem")?;
                ecosystem = Some(Ecosystem::parse(&raw).ok_or_else(|| {
                    anyhow::anyhow!("invalid --ecosystem '{raw}' (expected rust|ts|python|go)")
                })?);
            }
            "--stage" => {
                let raw = next_arg(args, &mut i, "--stage")?;
                target = StageTarget::parse(&raw).ok_or_else(|| {
                    anyhow::anyhow!("invalid --stage '{raw}' (expected check|compile|test|all)")
                })?;
            }
            "--edited-file" => edited_files.push(next_arg(args, &mut i, "--edited-file")?),
            "--package" => package = Some(next_arg(args, &mut i, "--package")?),
            "--test-filter" => test_filter = Some(next_arg(args, &mut i, "--test-filter")?),
            "--timeout" => {
                let raw = next_arg(args, &mut i, "--timeout")?;
                let parsed: u64 = raw
                    .parse()
                    .with_context(|| format!("invalid --timeout '{raw}'"))?;
                if parsed == 0 || parsed > 3600 {
                    bail!("--timeout must be between 1 and 3600 seconds");
                }
                timeout_secs = parsed;
            }
            "--continue-on-error" => continue_on_error = true,
            "--max-items" => {
                max_items = parse_bounded_usize(
                    &next_arg(args, &mut i, "--max-items")?,
                    "--max-items",
                    1,
                    MAX_ITEMS_LIMIT,
                )?;
            }
            "--max-bytes" => {
                max_bytes = parse_bounded_usize(
                    &next_arg(args, &mut i, "--max-bytes")?,
                    "--max-bytes",
                    MIN_REPORT_BYTES,
                    1024 * 1024,
                )?;
            }
            "--text" => text_out = true,
            "--help" | "-h" => {
                println!("{USAGE}");
                return Ok(());
            }
            other => bail!("unknown run flag '{other}'\n{USAGE}"),
        }
        i += 1;
    }

    let root = match repo_root {
        Some(r) => r,
        None => std::env::current_dir().context("resolve current directory")?,
    };
    let mut cfg = CheckRunConfig::for_repo(root);
    cfg.ecosystem = ecosystem;
    cfg.target = target;
    cfg.edited_files = edited_files;
    cfg.package = package;
    cfg.test_filter = test_filter;
    cfg.timeout_secs = timeout_secs;
    cfg.continue_on_error = continue_on_error;
    cfg.max_items = max_items;
    cfg.max_bytes = max_bytes;

    let report = run_staged_check(&cfg, &LiveCommandRunner).await?;
    if text_out {
        print!("{}", report.render_compact_text_bounded(max_bytes));
    } else {
        print!("{}", report.to_json_line()?);
    }
    Ok(())
}

fn next_arg(args: &[String], index: &mut usize, flag: &str) -> Result<String> {
    *index += 1;
    args.get(*index)
        .cloned()
        .ok_or_else(|| anyhow::anyhow!("missing value for {flag}"))
}

fn parse_bounded_usize(raw: &str, flag: &str, min: usize, max: usize) -> Result<usize> {
    let val: usize = raw
        .parse()
        .with_context(|| format!("invalid {flag} '{raw}'"))?;
    if val < min || val > max {
        bail!("{flag} must be between {min} and {max} (got {val})");
    }
    Ok(val)
}

/// Open a regular file nonblocking on Unix (rejecting FIFOs/devices/dirs immediately)
/// and read at most `max_bytes` UTF-8 bytes.
fn read_capped_regular_file(path: &Path, max_bytes: usize) -> Result<(String, bool)> {
    #[cfg(unix)]
    let file = {
        use rustix::fs::{open, Mode, OFlags};

        let fd = open(
            path,
            OFlags::RDONLY | OFlags::NONBLOCK | OFlags::CLOEXEC,
            Mode::empty(),
        )
        .map_err(|e| std::io::Error::from_raw_os_error(e.raw_os_error()))
        .with_context(|| format!("open input {}", path.display()))?;
        let file = std::fs::File::from(fd);
        let meta = file.metadata()?;
        if !meta.is_file() {
            bail!("input {} is not a regular file", path.display());
        }
        file
    };
    #[cfg(not(unix))]
    let file = {
        let file =
            std::fs::File::open(path).with_context(|| format!("open input {}", path.display()))?;
        let meta = file.metadata()?;
        if !meta.is_file() {
            bail!("input {} is not a regular file", path.display());
        }
        file
    };
    read_capped_reader(file, max_bytes)
}

fn read_capped_reader<R: Read>(mut reader: R, max_bytes: usize) -> Result<(String, bool)> {
    let mut kept = Vec::new();
    let mut buf = [0u8; 16 * 1024];
    let mut truncated = false;
    loop {
        let n = reader.read(&mut buf)?;
        if n == 0 {
            break;
        }
        if kept.len() < max_bytes {
            let room = max_bytes - kept.len();
            let take = n.min(room);
            kept.extend_from_slice(&buf[..take]);
            if take < n {
                truncated = true;
                break;
            }
        } else {
            truncated = true;
            break;
        }
    }
    Ok((String::from_utf8_lossy(&kept).into_owned(), truncated))
}

#[cfg(test)]
mod tests {
    use super::*;

    struct PanicOnSecondRead {
        reads: usize,
    }

    impl Read for PanicOnSecondRead {
        fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
            self.reads += 1;
            if self.reads > 1 {
                panic!("read_capped_reader must not read again after crossing max_bytes");
            }
            let payload = b"0123456789abcdef";
            let n = payload.len().min(buf.len());
            buf[..n].copy_from_slice(&payload[..n]);
            Ok(n)
        }
    }

    #[test]
    fn read_capped_reader_breaks_immediately_when_partial_chunk_crosses_cap() {
        let reader = PanicOnSecondRead { reads: 0 };
        let (text, truncated) = read_capped_reader(reader, 10).unwrap();
        assert_eq!(text, "0123456789");
        assert!(truncated);
    }
}
