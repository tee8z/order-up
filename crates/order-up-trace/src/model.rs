//! Trace file format: one [`TraceRecord`] per JSON line.

use std::collections::BTreeMap;
use std::io::BufRead;
use std::path::Path;

use anyhow::{bail, Context, Result};
use serde::{Deserialize, Serialize};

/// Trace file format version written by this crate.
pub const FORMAT_VERSION: u32 = 1;

/// One closed root span and its folded subtree.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TraceRecord {
    pub v: u32,
    pub root: SpanNode,
}

impl TraceRecord {
    pub fn new(root: SpanNode) -> Self {
        Self {
            v: FORMAT_VERSION,
            root,
        }
    }
}

/// A span kept in full.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SpanNode {
    pub name: String,
    pub target: String,
    /// `file:line` of the span callsite, when known.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub at: Option<String>,
    /// Wall time from creation to close, in microseconds.
    pub dur_us: u64,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub fields: BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub marks: Vec<Mark>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub children: Vec<Child>,
}

impl SpanNode {
    /// Count of `ERROR` marks recorded directly on this span.
    pub fn error_count(&self) -> u64 {
        self.marks
            .iter()
            .filter(|mark| mark.level == MarkLevel::Error)
            .count() as u64
    }

    /// True when this span or any kept descendant holds an `ERROR` mark.
    pub fn has_error(&self) -> bool {
        self.error_count() > 0
            || self.children.iter().any(|child| match child {
                Child::Span(span) => span.has_error(),
                Child::Folded(group) => group.errors > 0,
            })
    }
}

/// A child slot: either a span kept in full or a counted group of quiet spans.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Child {
    Span(SpanNode),
    Folded(FoldedGroup),
}

impl Child {
    pub fn name(&self) -> &str {
        match self {
            Self::Span(span) => &span.name,
            Self::Folded(group) => &group.name,
        }
    }

    /// Number of calls this slot stands for.
    pub fn calls(&self) -> u64 {
        match self {
            Self::Span(_) => 1,
            Self::Folded(group) => group.count,
        }
    }

    pub fn total_us(&self) -> u64 {
        match self {
            Self::Span(span) => span.dur_us,
            Self::Folded(group) => group.total_us,
        }
    }
}

/// Quiet sibling spans that share a target and name.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FoldedGroup {
    pub name: String,
    pub target: String,
    pub count: u64,
    pub total_us: u64,
    pub max_us: u64,
    /// Folded spans that had an `ERROR` mark in their subtree.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub errors: u64,
}

fn is_zero(value: &u64) -> bool {
    *value == 0
}

/// An `ERROR` or `WARN` event seen inside a span.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Mark {
    pub level: MarkLevel,
    /// `file:line` of the event callsite.
    pub at: String,
    pub target: String,
    /// Event message, only when `message` is on the plain-text allowlist.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MarkLevel {
    Error,
    Warn,
}

impl MarkLevel {
    pub fn label(self) -> &'static str {
        match self {
            Self::Error => "ERROR",
            Self::Warn => "WARN",
        }
    }
}

/// Read a JSONL trace file. Blank lines are skipped.
pub fn read_traces(path: &Path) -> Result<Vec<TraceRecord>> {
    let file =
        std::fs::File::open(path).with_context(|| format!("open trace {}", path.display()))?;
    parse_traces(std::io::BufReader::new(file))
        .with_context(|| format!("read trace {}", path.display()))
}

/// Parse JSONL trace records from a reader.
pub fn parse_traces(reader: impl BufRead) -> Result<Vec<TraceRecord>> {
    let mut records = Vec::new();
    for (index, line) in reader.lines().enumerate() {
        let line = line?;
        if line.trim().is_empty() {
            continue;
        }
        let record: TraceRecord = serde_json::from_str(&line)
            .with_context(|| format!("line {}: invalid trace record", index + 1))?;
        if record.v != FORMAT_VERSION {
            bail!(
                "line {}: unsupported trace format version {} (expected {FORMAT_VERSION})",
                index + 1,
                record.v
            );
        }
        records.push(record);
    }
    Ok(records)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn leaf(name: &str) -> SpanNode {
        SpanNode {
            name: name.into(),
            target: "t".into(),
            at: None,
            dur_us: 10,
            fields: BTreeMap::new(),
            marks: Vec::new(),
            children: Vec::new(),
        }
    }

    #[test]
    fn record_round_trips_through_jsonl() {
        let mut root = leaf("root");
        root.children.push(Child::Folded(FoldedGroup {
            name: "q".into(),
            target: "t".into(),
            count: 3,
            total_us: 30,
            max_us: 12,
            errors: 0,
        }));
        let mut inner = leaf("inner");
        inner.marks.push(Mark {
            level: MarkLevel::Error,
            at: "src/a.rs:1".into(),
            target: "t".into(),
            message: None,
        });
        root.children.push(Child::Span(inner));
        let line = serde_json::to_string(&TraceRecord::new(root.clone())).unwrap();
        assert!(line.contains(r#""kind":"folded""#), "{line}");
        let parsed = parse_traces(format!("{line}\n\n").as_bytes()).unwrap();
        assert_eq!(parsed, vec![TraceRecord::new(root)]);
        assert!(parsed[0].root.has_error());
        assert_eq!(parsed[0].root.error_count(), 0);
    }

    #[test]
    fn rejects_unknown_version_and_bad_lines() {
        let bad_version = r#"{"v":9,"root":{"name":"r","target":"t","dur_us":1}}"#;
        let error = parse_traces(bad_version.as_bytes()).unwrap_err();
        assert!(format!("{error:#}").contains("version 9"), "{error:#}");

        let error = parse_traces("not json\n".as_bytes()).unwrap_err();
        assert!(format!("{error:#}").contains("line 1"), "{error:#}");
    }

    #[test]
    fn child_accessors_cover_both_variants() {
        let span = Child::Span(leaf("a"));
        let folded = Child::Folded(FoldedGroup {
            name: "b".into(),
            target: "t".into(),
            count: 4,
            total_us: 40,
            max_us: 20,
            errors: 0,
        });
        assert_eq!((span.name(), span.calls(), span.total_us()), ("a", 1, 10));
        assert_eq!(
            (folded.name(), folded.calls(), folded.total_us()),
            ("b", 4, 40)
        );
    }
}
