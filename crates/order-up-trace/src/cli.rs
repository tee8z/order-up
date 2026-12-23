//! CLI entrypoint for `order-up trace <show|diff>`.

use std::ffi::OsString;
use std::io::Write;
use std::path::PathBuf;

use anyhow::{bail, Context, Result};

use crate::diff::{diff_traces, DiffOptions};
use crate::model::read_traces;
use crate::render::{render_diff, render_tree};

const USAGE: &str = "usage:
  order-up trace show FILE [--root N] [--errors] [--limit N] [--json]
  order-up trace diff BEFORE AFTER [--max N] [--min-delta-ms N] [--json]

Capture a trace by running a binary that installs the layer with
ORDER_UP_TRACE_FILE=path.jsonl (optional: ORDER_UP_TRACE_SLOW_MS,
ORDER_UP_TRACE_PLAIN_FIELDS=field,message).";

const DEFAULT_SHOW_LIMIT: usize = 20;
const DEFAULT_MAX_CHANGES: usize = 40;

pub fn run_cli(args: Vec<OsString>) -> Result<()> {
    let args: Vec<String> = args
        .into_iter()
        .map(|arg| arg.to_string_lossy().into_owned())
        .collect();
    let stdout = std::io::stdout();
    run_with_output(&args, &mut stdout.lock())
}

/// Run a `trace` subcommand, writing its report to `out`.
pub fn run_with_output(args: &[String], out: &mut impl Write) -> Result<()> {
    match args.first().map(String::as_str) {
        None | Some("--help" | "-h" | "help") => writeln!(out, "{USAGE}")?,
        Some("show") => run_show(&args[1..], out)?,
        Some("diff") => run_diff(&args[1..], out)?,
        Some(other) => bail!("unknown trace subcommand '{other}'\n{USAGE}"),
    }
    Ok(())
}

fn run_show(args: &[String], out: &mut impl Write) -> Result<()> {
    let mut parser = Args::new(args);
    let mut file = None;
    let (mut root, mut errors_only, mut limit, mut json) = (None, false, DEFAULT_SHOW_LIMIT, false);
    while let Some(arg) = parser.next() {
        match arg {
            "--root" => root = Some(parser.number("--root")?),
            "--errors" => errors_only = true,
            "--limit" => limit = parser.number("--limit")?,
            "--json" => json = true,
            "--help" | "-h" => {
                writeln!(out, "{USAGE}")?;
                return Ok(());
            }
            flag if flag.starts_with('-') => bail!("unknown flag '{flag}'\n{USAGE}"),
            path if file.is_none() => file = Some(PathBuf::from(path)),
            extra => bail!("unexpected argument '{extra}'\n{USAGE}"),
        }
    }
    let file = file.with_context(|| format!("missing trace FILE\n{USAGE}"))?;
    let records = read_traces(&file)?;

    let selected: Vec<(usize, _)> = match root {
        Some(_) if errors_only => bail!("--root and --errors cannot be combined"),
        Some(0) => bail!("--root is 1-based"),
        Some(n) => {
            let record = records
                .get(n - 1)
                .with_context(|| format!("--root {n}: file has {} trace(s)", records.len()))?;
            vec![(n, record)]
        }
        None => records
            .iter()
            .enumerate()
            .map(|(index, record)| (index + 1, record))
            .filter(|(_, record)| !errors_only || record.root.has_error())
            .collect(),
    };

    if json {
        for (_, record) in selected.iter().take(limit) {
            writeln!(out, "{}", serde_json::to_string(record)?)?;
        }
        return Ok(());
    }
    writeln!(
        out,
        "{} trace(s) in {}, showing {}",
        records.len(),
        file.display(),
        selected.len().min(limit)
    )?;
    for (number, record) in selected.iter().take(limit) {
        write!(out, "#{number} {}", render_tree(&record.root))?;
    }
    if selected.len() > limit {
        writeln!(
            out,
            "... {} more (use --limit or --root N)",
            selected.len() - limit
        )?;
    }
    Ok(())
}

fn run_diff(args: &[String], out: &mut impl Write) -> Result<()> {
    let mut parser = Args::new(args);
    let mut files = Vec::new();
    let mut options = DiffOptions::default();
    let (mut max_changes, mut json) = (DEFAULT_MAX_CHANGES, false);
    while let Some(arg) = parser.next() {
        match arg {
            "--max" => max_changes = parser.number("--max")?,
            "--min-delta-ms" => {
                let millis: u64 = parser.number("--min-delta-ms")?;
                options.min_delta_us = millis.saturating_mul(1_000);
            }
            "--json" => json = true,
            "--help" | "-h" => {
                writeln!(out, "{USAGE}")?;
                return Ok(());
            }
            flag if flag.starts_with('-') => bail!("unknown flag '{flag}'\n{USAGE}"),
            path => files.push(PathBuf::from(path)),
        }
    }
    let [before, after] = files.as_slice() else {
        bail!("diff needs exactly BEFORE and AFTER files\n{USAGE}");
    };
    let diff = diff_traces(&read_traces(before)?, &read_traces(after)?, options);
    if json {
        writeln!(out, "{}", serde_json::to_string(&diff)?)?;
    } else {
        write!(out, "{}", render_diff(&diff, max_changes))?;
    }
    Ok(())
}

struct Args<'a> {
    args: &'a [String],
    index: usize,
}

impl<'a> Args<'a> {
    fn new(args: &'a [String]) -> Self {
        Self { args, index: 0 }
    }

    fn next(&mut self) -> Option<&'a str> {
        let arg = self.args.get(self.index)?;
        self.index += 1;
        Some(arg)
    }

    fn number<T: std::str::FromStr>(&mut self, flag: &str) -> Result<T> {
        let value = self
            .next()
            .with_context(|| format!("{flag} needs a value"))?;
        value
            .parse()
            .map_err(|_| anyhow::anyhow!("{flag} must be a whole number, got '{value}'"))
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::path::Path;

    use super::*;
    use crate::model::{Child, FoldedGroup, Mark, MarkLevel, SpanNode, TraceRecord};

    fn root(name: &str, error: bool, calls: u64) -> TraceRecord {
        TraceRecord::new(SpanNode {
            name: name.into(),
            target: "t".into(),
            at: None,
            dur_us: 100,
            fields: BTreeMap::new(),
            marks: error
                .then(|| Mark {
                    level: MarkLevel::Error,
                    at: "src/a.rs:1".into(),
                    target: "t".into(),
                    message: None,
                })
                .into_iter()
                .collect(),
            children: vec![Child::Folded(FoldedGroup {
                name: "q".into(),
                target: "t".into(),
                count: calls,
                total_us: calls * 10,
                max_us: 10,
                errors: 0,
            })],
        })
    }

    fn write_trace(dir: &Path, name: &str, records: &[TraceRecord]) -> String {
        let path = dir.join(name);
        let body: String = records
            .iter()
            .map(|r| serde_json::to_string(r).unwrap() + "\n")
            .collect();
        std::fs::write(&path, body).unwrap();
        path.display().to_string()
    }

    fn run(args: &[&str]) -> Result<String> {
        let args: Vec<String> = args.iter().map(|s| (*s).to_owned()).collect();
        let mut out = Vec::new();
        run_with_output(&args, &mut out)?;
        Ok(String::from_utf8(out).unwrap())
    }

    #[test]
    fn show_filters_selects_and_limits() {
        let dir = tempfile::tempdir().unwrap();
        let file = write_trace(
            dir.path(),
            "t.jsonl",
            &[root("a", false, 1), root("b", true, 2), root("c", false, 3)],
        );

        let errors = run(&["show", &file, "--errors"]).unwrap();
        assert!(
            errors.contains("showing 1") && errors.contains("#2 b 100us"),
            "{errors}"
        );
        assert!(!errors.contains("#1 a"), "{errors}");

        let limited = run(&["show", &file, "--limit", "1"]).unwrap();
        assert!(
            limited.contains("#1 a") && limited.contains("... 2 more"),
            "{limited}"
        );

        let json = run(&["show", &file, "--root", "3", "--json"]).unwrap();
        assert_eq!(json.lines().count(), 1);
        assert!(json.contains(r#""name":"c""#), "{json}");

        assert!(run(&["show", &file, "--root", "2", "--errors"]).is_err());
        assert!(run(&["show", "--help"])
            .unwrap()
            .contains("order-up trace show"));
        assert!(run(&["diff", "-h"])
            .unwrap()
            .contains("order-up trace diff"));
        assert!(run(&["show", &file, "--root", "0"]).is_err());
        assert!(run(&["show", &file, "--root", "9"]).is_err());
        assert!(run(&["show"]).is_err());
        assert!(run(&["show", &file, "--bogus"]).is_err());
    }

    #[test]
    fn diff_reports_text_and_json() {
        let dir = tempfile::tempdir().unwrap();
        let before = write_trace(dir.path(), "before.jsonl", &[root("a", true, 2)]);
        let after = write_trace(dir.path(), "after.jsonl", &[root("a", false, 5)]);

        let text = run(&["diff", &before, &after]).unwrap();
        assert!(text.contains("- error  a: 1 -> 0"), "{text}");
        assert!(text.contains("~ calls  a > q: 2 -> 5"), "{text}");

        let json = run(&["diff", &before, &after, "--json", "--min-delta-ms", "0"]).unwrap();
        let value: serde_json::Value = serde_json::from_str(&json).unwrap();
        assert_eq!(value["changes"][0]["kind"], "errors");

        assert!(run(&["diff", &before]).is_err());
        assert!(run(&["diff", &before, &after, "--max", "x"]).is_err());
    }

    #[test]
    fn help_and_unknown_subcommands() {
        assert!(run(&[]).unwrap().contains("order-up trace show"));
        assert!(run(&["--help"]).unwrap().contains("order-up trace diff"));
        assert!(run(&["nope"]).is_err());
    }
}
