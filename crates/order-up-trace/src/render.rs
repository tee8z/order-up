//! Compact text rendering for agents.

use std::fmt::Write as _;

use crate::diff::TraceDiff;
use crate::model::{Child, SpanNode};

/// Format microseconds as `850us`, `12.3ms`, or `4.20s`.
pub fn fmt_us(us: u64) -> String {
    #[allow(clippy::cast_precision_loss)]
    match us {
        0..=999 => format!("{us}us"),
        1_000..=999_999 => format!("{:.1}ms", us as f64 / 1_000.0),
        _ => format!("{:.2}s", us as f64 / 1_000_000.0),
    }
}

/// Render one span tree as indented lines.
pub fn render_tree(root: &SpanNode) -> String {
    let mut out = String::new();
    render_span(root, 0, &mut out);
    out
}

fn render_span(span: &SpanNode, depth: usize, out: &mut String) {
    let indent = "  ".repeat(depth);
    let _ = write!(out, "{indent}{} {}", span.name, fmt_us(span.dur_us));
    for (key, value) in &span.fields {
        let _ = write!(out, " {key}={}", value.escape_debug());
    }
    if let Some(at) = &span.at {
        let _ = write!(out, " @{at}");
    }
    out.push('\n');
    for mark in &span.marks {
        let _ = write!(
            out,
            "{indent}  ! {} {} ({})",
            mark.level.label(),
            mark.at,
            mark.target
        );
        if let Some(message) = &mark.message {
            let _ = write!(out, ": {}", message.escape_debug());
        }
        out.push('\n');
    }
    for child in &span.children {
        match child {
            Child::Span(child) => render_span(child, depth + 1, out),
            Child::Folded(group) => {
                let _ = write!(
                    out,
                    "{indent}  {} ×{} total {} max {}",
                    group.name,
                    group.count,
                    fmt_us(group.total_us),
                    fmt_us(group.max_us)
                );
                if group.errors > 0 {
                    let _ = write!(out, " ! {} with ERROR", group.errors);
                }
                out.push('\n');
            }
        }
    }
}

/// Render a diff, keeping at most `max_changes` change lines.
pub fn render_diff(diff: &TraceDiff, max_changes: usize) -> String {
    let mut out = format!(
        "before: {} trace(s), after: {} trace(s)\n",
        diff.before_traces, diff.after_traces
    );
    if diff.is_empty() {
        out.push_str("no differences\n");
    }
    if let Some(div) = &diff.first_divergence {
        let side = |value: &Option<String>| value.clone().unwrap_or_else(|| "(nothing)".into());
        let at = if div.path.is_empty() {
            "(roots)"
        } else {
            &div.path
        };
        let _ = writeln!(
            out,
            "first divergence under {at}: before {}, after {}",
            side(&div.before),
            side(&div.after)
        );
    }
    for change in diff.changes.iter().take(max_changes) {
        out.push_str(&change.line());
        out.push('\n');
    }
    if diff.changes.len() > max_changes {
        let _ = writeln!(
            out,
            "... {} more change(s)",
            diff.changes.len() - max_changes
        );
    }
    if diff.hidden_by_folding > 0 {
        let _ = writeln!(
            out,
            "({} path(s) hidden: folded in one run; lower ORDER_UP_TRACE_SLOW_MS to expand)",
            diff.hidden_by_folding
        );
    }
    out
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use super::*;
    use crate::diff::{diff_traces, DiffOptions};
    use crate::model::{FoldedGroup, Mark, MarkLevel, TraceRecord};

    #[test]
    fn durations_use_readable_units() {
        assert_eq!(fmt_us(850), "850us");
        assert_eq!(fmt_us(12_345), "12.3ms");
        assert_eq!(fmt_us(4_200_000), "4.20s");
    }

    fn sample() -> SpanNode {
        SpanNode {
            name: "handle".into(),
            target: "t".into(),
            at: Some("src/h.rs:3".into()),
            dur_us: 12_300,
            fields: BTreeMap::from([("id".into(), "str(8)".into())]),
            marks: Vec::new(),
            children: vec![
                Child::Folded(FoldedGroup {
                    name: "db_query".into(),
                    target: "t".into(),
                    count: 14,
                    total_us: 3_100,
                    max_us: 400,
                    errors: 0,
                }),
                Child::Span(SpanNode {
                    name: "render".into(),
                    target: "t".into(),
                    at: None,
                    dur_us: 8_000,
                    fields: BTreeMap::new(),
                    marks: vec![Mark {
                        level: MarkLevel::Error,
                        at: "src/r.rs:42".into(),
                        target: "app::render".into(),
                        message: Some("boom".into()),
                    }],
                    children: Vec::new(),
                }),
            ],
        }
    }

    #[test]
    fn tree_renders_folds_marks_and_fields() {
        assert_eq!(
            render_tree(&sample()),
            "handle 12.3ms id=str(8) @src/h.rs:3\n\
             \x20 db_query ×14 total 3.1ms max 400us\n\
             \x20 render 8.0ms\n\
             \x20   ! ERROR src/r.rs:42 (app::render): boom\n"
        );
    }

    #[test]
    fn plain_values_are_escaped_and_folded_errors_shown() {
        let mut root = sample();
        root.fields.insert("note".into(), "a\n#2 fake".into());
        if let Child::Folded(group) = &mut root.children[0] {
            group.errors = 3;
        }
        let text = render_tree(&root);
        assert!(text.contains(r"note=a\n#2 fake"), "{text}");
        assert!(
            text.contains("db_query ×14 total 3.1ms max 400us ! 3 with ERROR"),
            "{text}"
        );
        assert_eq!(text.lines().count(), 4, "{text}");
    }

    #[test]
    fn diff_render_truncates_and_reports_no_differences() {
        let trace = vec![TraceRecord::new(sample())];
        let same = diff_traces(&trace, &trace, DiffOptions::default());
        assert_eq!(
            render_diff(&same, 10),
            "before: 1 trace(s), after: 1 trace(s)\nno differences\n"
        );

        let changed = diff_traces(&trace, &[], DiffOptions::default());
        let text = render_diff(&changed, 0);
        assert!(
            text.contains("first divergence under (roots): before handle, after (nothing)"),
            "{text}"
        );
        assert!(text.contains("... 1 more change(s)"), "{text}");
    }
}
