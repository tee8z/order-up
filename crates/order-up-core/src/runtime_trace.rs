//! Typed runtime span-tree and before/after trace-diff evidence models.
//!
//! Mirrors the `spanshot` v1 JSON wire contract without pulling `tracing`
//! runtime dependencies into `order-up-core`, so verifier, adapter, database,
//! controller, server, and Paseo plugin share one validated schema.

use std::cmp::Ordering;
use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

/// Hard byte cap on serialized [`RuntimeTraceDiffEvidence`] payloads persisted
/// in SQLite rounds and returned across the verifier boundary.
const MAX_TRACE_DIFF_JSON_BYTES: usize = 96 * 1024;
/// Maximum root spans retained per side (`before` / `after`) inside persisted evidence.
const MAX_TRACE_ROOTS_PER_SIDE: usize = 16;
/// Maximum diff changes retained inside persisted evidence.
const MAX_TRACE_CHANGES: usize = 48;
/// Maximum change lines included in [`RuntimeTraceSummary::top_changes`].
const MAX_SUMMARY_TOP_CHANGES: usize = 6;
/// Expected `spanshot` trace record format version.
const RUNTIME_TRACE_FORMAT_VERSION: u32 = 1;
/// Maximum tree nesting depth permitted in validated evidence.
const MAX_TRACE_DEPTH: usize = 24;
/// Maximum total nodes (spans + folded groups) per side in validated evidence.
const MAX_TRACE_NODES_PER_SIDE: usize = 1024;
/// Maximum field entries permitted on one span.
const MAX_FIELDS_PER_SPAN: usize = 16;
/// Maximum warn/error marks permitted on one span.
const MAX_MARKS_PER_SPAN: usize = 16;
/// Maximum UTF-8 bytes for one span name, target, or callsite identifier.
const MAX_IDENT_BYTES: usize = 128;
/// Maximum UTF-8 bytes for one joined path string in diff or divergence entries.
const MAX_PATH_BYTES: usize = 512;
/// Maximum UTF-8 bytes for one divergence side description (`before` / `after`).
const MAX_DIVERGENCE_LABEL_BYTES: usize = 160;
/// Maximum UTF-8 bytes for one formatted summary change line.
const MAX_SUMMARY_LINE_BYTES: usize = 256;
/// Maximum UTF-8 bytes for [`RuntimeTraceSummary::headline`].
const MAX_HEADLINE_BYTES: usize = 512;
/// Maximum error sites recorded per error change side (`new_sites` / `gone_sites`).
const MAX_ERROR_SITES_PER_CHANGE: usize = 16;
/// JavaScript `Number.MAX_SAFE_INTEGER` (`2^53 - 1`), enforced across wire integers
/// so Zod integer validation never fails on `u64` payloads.
pub const MAX_SAFE_WIRE_INT: u64 = (1_u64 << 53) - 1;

/// Returns `true` when `value` matches `spanshot`'s shape-only field grammar
/// (`i64`, `u64`, `f64`, `bool`, `dbg`, `error`, `redacted`, or `str(<digits>)`).
fn is_valid_shape_value(value: &str) -> bool {
    if matches!(
        value,
        "i64" | "u64" | "f64" | "bool" | "dbg" | "error" | "redacted"
    ) {
        return true;
    }
    value
        .strip_prefix("str(")
        .and_then(|rest| rest.strip_suffix(')'))
        .is_some_and(|digits| {
            !digits.is_empty() && digits.len() <= 10 && digits.bytes().all(|b| b.is_ascii_digit())
        })
}

/// Normalizes an untrusted field value to shape-only form. Any value outside
/// `spanshot`'s shape grammar is replaced with `"redacted"`.
pub fn sanitize_shape_value(value: &str) -> String {
    if is_valid_shape_value(value) {
        value.to_owned()
    } else {
        "redacted".to_owned()
    }
}

fn is_safe_ident(value: &str, max_bytes: usize) -> bool {
    !value.is_empty()
        && value.len() <= max_bytes
        && value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'.' | b':' | b'/' | b'-'))
}

fn is_safe_callsite(value: &str, max_bytes: usize) -> bool {
    !value.is_empty()
        && value.len() <= max_bytes
        && !value.starts_with('@')
        && value.bytes().all(|b| {
            b.is_ascii_alphanumeric() || matches!(b, b'_' | b'.' | b':' | b'/' | b'-' | b'@')
        })
}

/// Sanitizes an untrusted span name, target, or field key to safe ASCII
/// identifier characters (`[A-Za-z0-9_.:/-]`), capped to `MAX_IDENT_BYTES`.
pub fn sanitize_trace_ident(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len().min(MAX_IDENT_BYTES));
    for ch in raw.chars() {
        let mapped = if ch.is_ascii_alphanumeric() || matches!(ch, '_' | '.' | ':' | '/' | '-') {
            ch
        } else {
            '_'
        };
        if out.len() >= MAX_IDENT_BYTES {
            break;
        }
        out.push(mapped);
    }
    if out.is_empty() {
        "unnamed".to_owned()
    } else {
        out
    }
}

/// Sanitizes an untrusted callsite (`file:line` or `panic@file:line`) to safe
/// single-line characters (`[A-Za-z0-9_.:/@-]`, never starting with `@`),
/// capped to `MAX_IDENT_BYTES`.
pub fn sanitize_trace_callsite(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len().min(MAX_IDENT_BYTES));
    for ch in raw.chars() {
        let mapped =
            if ch.is_ascii_alphanumeric() || matches!(ch, '_' | '.' | ':' | '/' | '-' | '@') {
                ch
            } else {
                '_'
            };
        if out.is_empty() && mapped == '@' {
            out.push('_');
        } else {
            out.push(mapped);
        }
        if out.len() >= MAX_IDENT_BYTES {
            break;
        }
    }
    if out.is_empty() {
        "unknown".to_owned()
    } else {
        out
    }
}

fn truncate_utf8(raw: &str, max_bytes: usize) -> String {
    if raw.len() <= max_bytes {
        return raw.to_owned();
    }
    let mut end = max_bytes;
    while end > 0 && !raw.is_char_boundary(end) {
        end -= 1;
    }
    raw[..end].to_owned()
}

/// One closed root span and its folded subtree (`spanshot` v1 JSONL format).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RuntimeTraceRecord {
    pub v: u32,
    pub root: RuntimeSpanNode,
}

/// A span kept in full.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RuntimeSpanNode {
    pub name: String,
    pub target: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub at: Option<String>,
    pub dur_us: u64,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub fields: BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub marks: Vec<RuntimeMark>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub children: Vec<RuntimeSpanChild>,
}

/// A child slot: either a span kept in full or a counted group of quiet spans.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum RuntimeSpanChild {
    Span(RuntimeSpanNode),
    Folded(RuntimeFoldedGroup),
}

/// Quiet sibling spans sharing a name and target.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RuntimeFoldedGroup {
    pub name: String,
    pub target: String,
    pub count: u64,
    pub total_us: u64,
    pub max_us: u64,
    #[serde(default, skip_serializing_if = "is_zero_u64")]
    pub errors: u64,
}

fn is_zero_u64(v: &u64) -> bool {
    *v == 0
}

fn is_false(v: &bool) -> bool {
    !*v
}

/// An `ERROR` or `WARN` event recorded inside a span.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RuntimeMark {
    pub level: RuntimeMarkLevel,
    pub at: String,
    pub target: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,
}

/// Severity of a [`RuntimeMark`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RuntimeMarkLevel {
    Error,
    Warn,
}

/// First point where matching root span trees stop matching.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RuntimeTraceDivergence {
    pub path: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub before: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub after: Option<String>,
}

/// One typed difference reported by `spanshot::diff::diff_traces`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum RuntimeTraceChange {
    Errors(RuntimeErrorChange),
    Added(RuntimePathChange),
    Removed(RuntimePathChange),
    Calls(RuntimeCountChange),
    Duration(RuntimeDurationChange),
}

impl RuntimeTraceChange {
    /// One compact text line matching `spanshot`'s diff output.
    fn line(&self) -> String {
        match self {
            Self::Errors(c) => c.line(),
            Self::Added(c) => format!("+ path   {} (×{})", c.path, c.calls),
            Self::Removed(c) => format!("- path   {} (×{})", c.path, c.calls),
            Self::Calls(c) => format!("~ calls  {}: {} -> {}", c.path, c.before, c.after),
            Self::Duration(c) => c.line(),
        }
    }
}

/// Error count / site delta on a span path.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RuntimeErrorChange {
    pub path: String,
    pub before: u64,
    pub after: u64,
    #[serde(default)]
    pub new_sites: Vec<String>,
    #[serde(default)]
    pub gone_sites: Vec<String>,
}

impl RuntimeErrorChange {
    fn line(&self) -> String {
        let sign = match self.after.cmp(&self.before) {
            Ordering::Greater => '+',
            Ordering::Equal => '~',
            Ordering::Less => '-',
        };
        let mut line = format!(
            "{sign} error  {}: {} -> {}",
            self.path, self.before, self.after
        );
        if !self.new_sites.is_empty() {
            line.push_str(&format!(" new at {}", self.new_sites.join(", ")));
        }
        if !self.gone_sites.is_empty() {
            line.push_str(&format!(" gone from {}", self.gone_sites.join(", ")));
        }
        line
    }
}

/// Added or removed call path.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RuntimePathChange {
    pub path: String,
    pub calls: u64,
}

/// Call count delta on a shared path.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RuntimeCountChange {
    pub path: String,
    pub before: u64,
    pub after: u64,
}

/// Mean per-call duration delta on a shared path.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RuntimeDurationChange {
    pub path: String,
    pub before_mean_us: u64,
    pub after_mean_us: u64,
}

impl RuntimeDurationChange {
    fn line(&self) -> String {
        let word = match self.after_mean_us.cmp(&self.before_mean_us) {
            Ordering::Greater => "slower",
            Ordering::Equal => "unchanged",
            Ordering::Less => "faster",
        };
        format!(
            "~ {word} {}: {} -> {} per call",
            self.path,
            fmt_us(self.before_mean_us),
            fmt_us(self.after_mean_us)
        )
    }
}

fn fmt_us(us: u64) -> String {
    #[allow(clippy::cast_precision_loss)]
    match us {
        0..=999 => format!("{us}us"),
        1_000..=999_999 => format!("{:.1}ms", us as f64 / 1_000.0),
        _ => format!("{:.2}s", us as f64 / 1_000_000.0),
    }
}

/// Structured trace diff mirroring `spanshot::diff::TraceDiff`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct RuntimeTraceDiff {
    pub before_traces: usize,
    pub after_traces: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub first_divergence: Option<RuntimeTraceDivergence>,
    #[serde(default)]
    pub changes: Vec<RuntimeTraceChange>,
    #[serde(default)]
    pub hidden_by_folding: usize,
}

/// Compact summary carried on live run snapshots, PR evidence, and review context.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct RuntimeTraceSummary {
    pub test: String,
    pub before_traces: usize,
    pub after_traces: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub first_divergence: Option<RuntimeTraceDivergence>,
    #[serde(default)]
    pub resolved_errors: u64,
    #[serde(default)]
    pub new_errors: u64,
    #[serde(default)]
    pub moved_errors: u64,
    #[serde(default)]
    pub change_count: usize,
    #[serde(default)]
    pub hidden_by_folding: usize,
    pub headline: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub top_changes: Vec<String>,
}

/// Bounded before/after runtime trace diff artifact attached to regression proofs.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RuntimeTraceDiffEvidence {
    pub summary: RuntimeTraceSummary,
    pub diff: RuntimeTraceDiff,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub before: Vec<RuntimeTraceRecord>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub after: Vec<RuntimeTraceRecord>,
    #[serde(default, skip_serializing_if = "is_false")]
    pub truncated: bool,
}

impl RuntimeTraceDiffEvidence {
    /// Builds a strictly bounded, validated evidence artifact from sanitized
    /// `before`/`after` records and `diff`.
    ///
    /// Caps roots, changes, summary strings, and total serialized bytes, and
    /// verifies [`Self::validate`] before returning `Some`. Returns `None` if
    /// the input fails invariants or cannot fit within the byte budget.
    pub fn build_bounded(
        test: &str,
        mut before: Vec<RuntimeTraceRecord>,
        mut after: Vec<RuntimeTraceRecord>,
        mut diff: RuntimeTraceDiff,
    ) -> Option<Self> {
        let bounded_test = truncate_utf8(test.trim(), 256);
        if bounded_test.is_empty() {
            return None;
        }
        let mut truncated = false;

        if let Some(div) = &mut diff.first_divergence {
            if div.path.len() > MAX_PATH_BYTES {
                div.path = truncate_utf8(&div.path, MAX_PATH_BYTES);
                truncated = true;
            }
            if let Some(b) = &mut div.before {
                if b.len() > MAX_DIVERGENCE_LABEL_BYTES {
                    *b = truncate_utf8(b, MAX_DIVERGENCE_LABEL_BYTES);
                    truncated = true;
                }
            }
            if let Some(a) = &mut div.after {
                if a.len() > MAX_DIVERGENCE_LABEL_BYTES {
                    *a = truncate_utf8(a, MAX_DIVERGENCE_LABEL_BYTES);
                    truncated = true;
                }
            }
        }
        for change in &mut diff.changes {
            match change {
                RuntimeTraceChange::Errors(e) => {
                    if e.path.len() > MAX_PATH_BYTES {
                        e.path = truncate_utf8(&e.path, MAX_PATH_BYTES);
                        truncated = true;
                    }
                    if e.new_sites.len() > MAX_ERROR_SITES_PER_CHANGE {
                        e.new_sites.truncate(MAX_ERROR_SITES_PER_CHANGE);
                        truncated = true;
                    }
                    if e.gone_sites.len() > MAX_ERROR_SITES_PER_CHANGE {
                        e.gone_sites.truncate(MAX_ERROR_SITES_PER_CHANGE);
                        truncated = true;
                    }
                }
                RuntimeTraceChange::Added(p) | RuntimeTraceChange::Removed(p) => {
                    if p.path.len() > MAX_PATH_BYTES {
                        p.path = truncate_utf8(&p.path, MAX_PATH_BYTES);
                        truncated = true;
                    }
                }
                RuntimeTraceChange::Calls(c) => {
                    if c.path.len() > MAX_PATH_BYTES {
                        c.path = truncate_utf8(&c.path, MAX_PATH_BYTES);
                        truncated = true;
                    }
                }
                RuntimeTraceChange::Duration(d) => {
                    if d.path.len() > MAX_PATH_BYTES {
                        d.path = truncate_utf8(&d.path, MAX_PATH_BYTES);
                        truncated = true;
                    }
                }
            }
        }

        let summary = summarize_diff(&bounded_test, &diff);

        if diff.changes.len() > MAX_TRACE_CHANGES {
            diff.changes.truncate(MAX_TRACE_CHANGES);
            truncated = true;
        }
        if before.len() > MAX_TRACE_ROOTS_PER_SIDE {
            before.truncate(MAX_TRACE_ROOTS_PER_SIDE);
            truncated = true;
        }
        if after.len() > MAX_TRACE_ROOTS_PER_SIDE {
            after.truncate(MAX_TRACE_ROOTS_PER_SIDE);
            truncated = true;
        }

        let mut evidence = Self {
            summary,
            diff,
            before,
            after,
            truncated,
        };

        // Shrink trees, then diff changes, then summary top_changes, then divergence
        // details until the complete JSON artifact fits under MAX_TRACE_DIFF_JSON_BYTES.
        while serialized_len(&evidence) > MAX_TRACE_DIFF_JSON_BYTES {
            evidence.truncated = true;
            if evidence.before.len() > evidence.after.len() && !evidence.before.is_empty() {
                evidence.before.pop();
            } else if !evidence.after.is_empty() {
                evidence.after.pop();
            } else if !evidence.before.is_empty() {
                evidence.before.pop();
            } else if !evidence.diff.changes.is_empty() {
                evidence.diff.changes.pop();
            } else if !evidence.summary.top_changes.is_empty() {
                evidence.summary.top_changes.pop();
            } else if evidence.diff.first_divergence.is_some()
                || evidence.summary.first_divergence.is_some()
            {
                evidence.diff.first_divergence = None;
                evidence.summary.first_divergence = None;
                evidence.summary.headline = format!(
                    "{} before / {} after trace(s), {} change(s)",
                    evidence.summary.before_traces,
                    evidence.summary.after_traces,
                    evidence.summary.change_count
                );
            } else {
                break;
            }
        }

        evidence.validate().ok().map(|()| evidence)
    }

    /// Validates bounds, shape-only redaction, safe numeric ranges, and wire
    /// invariants at the untrusted verifier boundary.
    pub fn validate(&self) -> Result<(), &'static str> {
        if self.summary.test.is_empty() || self.summary.test.len() > 256 {
            return Err("runtime trace summary test name is invalid");
        }
        if self.summary.headline.len() > MAX_HEADLINE_BYTES {
            return Err("runtime trace summary headline exceeds limit");
        }
        if self.summary.top_changes.len() > MAX_SUMMARY_TOP_CHANGES {
            return Err("runtime trace summary top_changes exceeds limit");
        }
        for line in &self.summary.top_changes {
            if line.len() > MAX_SUMMARY_LINE_BYTES || line.contains('\n') || line.contains('\r') {
                return Err("runtime trace summary change line is invalid");
            }
        }
        let usize_fits = |v: usize| u64::try_from(v).is_ok_and(|n| n <= MAX_SAFE_WIRE_INT);
        if self.summary.resolved_errors > MAX_SAFE_WIRE_INT
            || self.summary.new_errors > MAX_SAFE_WIRE_INT
            || self.summary.moved_errors > MAX_SAFE_WIRE_INT
            || !usize_fits(self.summary.before_traces)
            || !usize_fits(self.summary.after_traces)
            || !usize_fits(self.summary.change_count)
            || !usize_fits(self.summary.hidden_by_folding)
            || !usize_fits(self.diff.before_traces)
            || !usize_fits(self.diff.after_traces)
            || !usize_fits(self.diff.hidden_by_folding)
        {
            return Err("runtime trace counter exceeds safe wire integer range");
        }
        if let Some(div) = &self.summary.first_divergence {
            validate_divergence(div)?;
        }
        if let Some(div) = &self.diff.first_divergence {
            validate_divergence(div)?;
        }
        if self.diff.changes.len() > MAX_TRACE_CHANGES {
            return Err("runtime trace diff changes exceeds limit");
        }
        for change in &self.diff.changes {
            validate_change(change)?;
        }
        if self.before.len() > MAX_TRACE_ROOTS_PER_SIDE
            || self.after.len() > MAX_TRACE_ROOTS_PER_SIDE
        {
            return Err("runtime trace record count exceeds limit");
        }
        validate_record_side(&self.before)?;
        validate_record_side(&self.after)?;
        if serialized_len(self) > MAX_TRACE_DIFF_JSON_BYTES {
            return Err("runtime trace evidence exceeds byte limit");
        }
        Ok(())
    }
}

fn validate_divergence(div: &RuntimeTraceDivergence) -> Result<(), &'static str> {
    if div.path.len() > MAX_PATH_BYTES || div.path.contains('\n') || div.path.contains('\r') {
        return Err("runtime trace divergence path is invalid");
    }
    for label in [div.before.as_deref(), div.after.as_deref()]
        .into_iter()
        .flatten()
    {
        if label.len() > MAX_DIVERGENCE_LABEL_BYTES || label.contains('\n') || label.contains('\r')
        {
            return Err("runtime trace divergence label is invalid");
        }
    }
    Ok(())
}

fn validate_change(change: &RuntimeTraceChange) -> Result<(), &'static str> {
    match change {
        RuntimeTraceChange::Errors(e) => {
            if e.path.is_empty()
                || e.path.len() > MAX_PATH_BYTES
                || e.path.contains('\n')
                || e.path.contains('\r')
            {
                return Err("runtime trace error change path is invalid");
            }
            if e.before > MAX_SAFE_WIRE_INT || e.after > MAX_SAFE_WIRE_INT {
                return Err("runtime trace error change count exceeds safe integer range");
            }
            if e.new_sites.len() > MAX_ERROR_SITES_PER_CHANGE
                || e.gone_sites.len() > MAX_ERROR_SITES_PER_CHANGE
            {
                return Err("runtime trace error change site list exceeds limit");
            }
            for site in e.new_sites.iter().chain(e.gone_sites.iter()) {
                if !is_safe_callsite(site, MAX_IDENT_BYTES) {
                    return Err("runtime trace error site is invalid");
                }
            }
        }
        RuntimeTraceChange::Added(p) | RuntimeTraceChange::Removed(p) => {
            if p.path.is_empty()
                || p.path.len() > MAX_PATH_BYTES
                || p.path.contains('\n')
                || p.path.contains('\r')
            {
                return Err("runtime trace path change is invalid");
            }
            if p.calls > MAX_SAFE_WIRE_INT {
                return Err("runtime trace path call count exceeds safe integer range");
            }
        }
        RuntimeTraceChange::Calls(c) => {
            if c.path.is_empty()
                || c.path.len() > MAX_PATH_BYTES
                || c.path.contains('\n')
                || c.path.contains('\r')
            {
                return Err("runtime trace call change path is invalid");
            }
            if c.before > MAX_SAFE_WIRE_INT || c.after > MAX_SAFE_WIRE_INT {
                return Err("runtime trace call count exceeds safe integer range");
            }
        }
        RuntimeTraceChange::Duration(d) => {
            if d.path.is_empty()
                || d.path.len() > MAX_PATH_BYTES
                || d.path.contains('\n')
                || d.path.contains('\r')
            {
                return Err("runtime trace duration change path is invalid");
            }
            if d.before_mean_us > MAX_SAFE_WIRE_INT || d.after_mean_us > MAX_SAFE_WIRE_INT {
                return Err("runtime trace duration exceeds safe integer range");
            }
        }
    }
    Ok(())
}

fn validate_record_side(records: &[RuntimeTraceRecord]) -> Result<(), &'static str> {
    let mut node_count = 0usize;
    for rec in records {
        if rec.v != RUNTIME_TRACE_FORMAT_VERSION {
            return Err("unsupported runtime trace record format version");
        }
        validate_span_node(&rec.root, 0, &mut node_count)?;
    }
    Ok(())
}

fn validate_span_node(
    node: &RuntimeSpanNode,
    depth: usize,
    node_count: &mut usize,
) -> Result<(), &'static str> {
    if depth > MAX_TRACE_DEPTH {
        return Err("runtime trace span nesting exceeds depth limit");
    }
    *node_count += 1;
    if *node_count > MAX_TRACE_NODES_PER_SIDE {
        return Err("runtime trace node count exceeds limit");
    }
    if !is_safe_ident(&node.name, MAX_IDENT_BYTES) || !is_safe_ident(&node.target, MAX_IDENT_BYTES)
    {
        return Err("runtime trace span identifier is invalid");
    }
    if let Some(at) = &node.at {
        if !is_safe_callsite(at, MAX_IDENT_BYTES) {
            return Err("runtime trace span callsite is invalid");
        }
    }
    if node.dur_us > MAX_SAFE_WIRE_INT {
        return Err("runtime trace span duration exceeds safe integer range");
    }
    if node.fields.len() > MAX_FIELDS_PER_SPAN {
        return Err("runtime trace span fields exceed limit");
    }
    for (k, v) in &node.fields {
        if !is_safe_ident(k, 64) || !is_valid_shape_value(v) {
            return Err("runtime trace span field violates shape-only policy");
        }
    }
    if node.marks.len() > MAX_MARKS_PER_SPAN {
        return Err("runtime trace span marks exceed limit");
    }
    for mark in &node.marks {
        if mark.message.is_some() {
            return Err("runtime trace mark message must be omitted");
        }
        if !is_safe_callsite(&mark.at, MAX_IDENT_BYTES)
            || !is_safe_ident(&mark.target, MAX_IDENT_BYTES)
        {
            return Err("runtime trace mark metadata is invalid");
        }
    }
    for child in &node.children {
        match child {
            RuntimeSpanChild::Span(span) => validate_span_node(span, depth + 1, node_count)?,
            RuntimeSpanChild::Folded(group) => {
                *node_count += 1;
                if *node_count > MAX_TRACE_NODES_PER_SIDE {
                    return Err("runtime trace node count exceeds limit");
                }
                if !is_safe_ident(&group.name, MAX_IDENT_BYTES)
                    || !is_safe_ident(&group.target, MAX_IDENT_BYTES)
                {
                    return Err("runtime trace folded group identifier is invalid");
                }
                if group.count > MAX_SAFE_WIRE_INT
                    || group.total_us > MAX_SAFE_WIRE_INT
                    || group.max_us > MAX_SAFE_WIRE_INT
                    || group.errors > MAX_SAFE_WIRE_INT
                {
                    return Err("runtime trace folded group metric exceeds safe integer range");
                }
            }
        }
    }
    Ok(())
}

fn serialized_len(evidence: &RuntimeTraceDiffEvidence) -> usize {
    serde_json::to_vec(evidence)
        .map(|b| b.len())
        .unwrap_or(usize::MAX)
}

fn summarize_diff(test: &str, diff: &RuntimeTraceDiff) -> RuntimeTraceSummary {
    let mut resolved_errors: u64 = 0;
    let mut new_errors: u64 = 0;
    let mut moved_errors: u64 = 0;
    for change in &diff.changes {
        if let RuntimeTraceChange::Errors(err) = change {
            match err.after.cmp(&err.before) {
                Ordering::Less => {
                    resolved_errors = resolved_errors.saturating_add(err.before - err.after);
                }
                Ordering::Greater => {
                    new_errors = new_errors.saturating_add(err.after - err.before);
                }
                Ordering::Equal => {
                    moved_errors = moved_errors.saturating_add(1);
                }
            }
        }
    }

    let mut parts: Vec<String> = Vec::new();
    if resolved_errors > 0 {
        parts.push(format!(
            "{resolved_errors} error{} resolved",
            if resolved_errors == 1 { "" } else { "s" }
        ));
    }
    if new_errors > 0 {
        parts.push(format!(
            "{new_errors} new error{}",
            if new_errors == 1 { "" } else { "s" }
        ));
    }
    if moved_errors > 0 {
        parts.push(format!("{moved_errors} moved error site"));
    }
    if let Some(div) = &diff.first_divergence {
        let at = if div.path.is_empty() {
            "(roots)"
        } else {
            &div.path
        };
        parts.push(format!("first divergence under {at}"));
    }
    if parts.is_empty() {
        if diff.changes.is_empty() {
            parts.push(format!(
                "{} before / {} after trace(s), no diff",
                diff.before_traces, diff.after_traces
            ));
        } else {
            parts.push(format!("{} runtime change(s)", diff.changes.len()));
        }
    }

    let headline = truncate_utf8(&parts.join(" · "), MAX_HEADLINE_BYTES);
    let top_changes = diff
        .changes
        .iter()
        .take(MAX_SUMMARY_TOP_CHANGES)
        .map(|c| truncate_utf8(&c.line(), MAX_SUMMARY_LINE_BYTES))
        .collect();

    RuntimeTraceSummary {
        test: test.to_owned(),
        before_traces: diff.before_traces,
        after_traces: diff.after_traces,
        first_divergence: diff.first_divergence.clone(),
        resolved_errors,
        new_errors,
        moved_errors,
        change_count: diff.changes.len(),
        hidden_by_folding: diff.hidden_by_folding,
        headline,
        top_changes,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_record(name: &str, errored: bool) -> RuntimeTraceRecord {
        RuntimeTraceRecord {
            v: RUNTIME_TRACE_FORMAT_VERSION,
            root: RuntimeSpanNode {
                name: name.to_owned(),
                target: "order_up".to_owned(),
                at: Some("crates/a.rs:10".to_owned()),
                dur_us: 1200,
                fields: BTreeMap::from([("entry_id".to_owned(), "u64".to_owned())]),
                marks: errored
                    .then(|| RuntimeMark {
                        level: RuntimeMarkLevel::Error,
                        at: "crates/a.rs:14".to_owned(),
                        target: "order_up".to_owned(),
                        message: None,
                    })
                    .into_iter()
                    .collect(),
                children: Vec::new(),
            },
        }
    }

    #[test]
    fn build_bounded_summarizes_resolved_error_and_validates() {
        let diff = RuntimeTraceDiff {
            before_traces: 1,
            after_traces: 1,
            first_divergence: Some(RuntimeTraceDivergence {
                path: "land.verify".to_owned(),
                before: Some("verifier.phase (error)".to_owned()),
                after: Some("verifier.phase ×1".to_owned()),
            }),
            changes: vec![RuntimeTraceChange::Errors(RuntimeErrorChange {
                path: "land.verify > verifier.phase".to_owned(),
                before: 1,
                after: 0,
                new_sites: vec![],
                gone_sites: vec!["crates/a.rs:14".to_owned()],
            })],
            hidden_by_folding: 0,
        };
        let ev = RuntimeTraceDiffEvidence::build_bounded(
            "land_queue::fixes_bug",
            vec![sample_record("land.verify", true)],
            vec![sample_record("land.verify", false)],
            diff,
        )
        .expect("valid bounded trace evidence");
        assert_eq!(ev.validate(), Ok(()));
        assert_eq!(ev.summary.resolved_errors, 1);
        assert_eq!(ev.summary.new_errors, 0);
        assert!(ev.summary.headline.contains("1 error resolved"));
        assert!(ev
            .summary
            .headline
            .contains("first divergence under land.verify"));
        assert_eq!(
            ev.summary.top_changes[0],
            "- error  land.verify > verifier.phase: 1 -> 0 gone from crates/a.rs:14"
        );
    }

    #[test]
    fn build_bounded_truncates_oversized_trees_and_long_headlines_within_cap() {
        let leaf = RuntimeSpanNode {
            name: "n".repeat(96),
            target: "t".repeat(96),
            at: Some("crates/order-up-controller/src/pipeline.rs:42".to_owned()),
            dur_us: 10,
            fields: BTreeMap::from([("id".to_owned(), "u64".to_owned())]),
            marks: Vec::new(),
            children: Vec::new(),
        };
        let parent = RuntimeSpanNode {
            name: "root_span".to_owned(),
            target: "order_up".to_owned(),
            at: None,
            dur_us: 1000,
            fields: BTreeMap::new(),
            marks: Vec::new(),
            children: (0..40)
                .map(|_| RuntimeSpanChild::Span(leaf.clone()))
                .collect(),
        };
        let rec = RuntimeTraceRecord {
            v: RUNTIME_TRACE_FORMAT_VERSION,
            root: parent,
        };
        let before = vec![rec.clone(); 25];
        let after = vec![rec; 25];
        let diff = RuntimeTraceDiff {
            before_traces: 25,
            after_traces: 25,
            first_divergence: Some(RuntimeTraceDivergence {
                path: "p".repeat(1200),
                before: Some("b".repeat(400)),
                after: Some("a".repeat(400)),
            }),
            changes: Vec::new(),
            hidden_by_folding: 0,
        };
        let ev = RuntimeTraceDiffEvidence::build_bounded("big_test", before, after, diff)
            .expect("oversized input should shrink into valid evidence");
        assert!(ev.truncated);
        assert!(ev.summary.headline.len() <= MAX_HEADLINE_BYTES);
        assert_eq!(ev.validate(), Ok(()));
    }

    #[test]
    fn validate_rejects_plaintext_fields_and_mark_messages() {
        let mut rec = sample_record("land.verify", true);
        rec.root
            .fields
            .insert("token".to_owned(), "AKIA_SECRET_KEY".to_owned());
        let bad_field = RuntimeTraceDiffEvidence::build_bounded(
            "secret_test",
            vec![rec],
            Vec::new(),
            RuntimeTraceDiff::default(),
        );
        assert!(
            bad_field.is_none(),
            "plaintext field values must be rejected"
        );

        let mut rec_msg = sample_record("land.verify", true);
        rec_msg.root.marks[0].message = Some("secret panic payload".to_owned());
        let bad_msg = RuntimeTraceDiffEvidence::build_bounded(
            "secret_msg_test",
            vec![rec_msg],
            Vec::new(),
            RuntimeTraceDiff::default(),
        );
        assert!(bad_msg.is_none(), "mark messages must be rejected");
    }
}
