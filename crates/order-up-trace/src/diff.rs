//! Compare traces captured before and after a change.

use std::collections::{BTreeMap, BTreeSet};

use serde::Serialize;

use crate::model::{Child, MarkLevel, SpanNode, TraceRecord};
use crate::render::fmt_us;

/// Separator between span names in a call path.
pub const PATH_SEP: &str = " > ";

/// Thresholds for reporting duration changes.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct DiffOptions {
    /// Minimum per-call change, in microseconds.
    pub min_delta_us: u64,
    /// Minimum ratio between the slower and faster per-call mean.
    pub min_ratio: f64,
}

impl Default for DiffOptions {
    fn default() -> Self {
        Self {
            min_delta_us: 1_000,
            min_ratio: 1.5,
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
struct PathStats {
    calls: u64,
    errors: u64,
    total_us: u64,
    error_sites: BTreeSet<String>,
    /// Some calls on this path were folded, so its subtree is not recorded.
    folded: bool,
}

impl PathStats {
    fn mean_us(&self) -> u64 {
        self.total_us.checked_div(self.calls).unwrap_or(0)
    }
}

type Profile = BTreeMap<String, PathStats>;

fn join(prefix: &str, name: &str) -> String {
    if prefix.is_empty() {
        name.to_owned()
    } else {
        format!("{prefix}{PATH_SEP}{name}")
    }
}

fn profile(records: &[TraceRecord]) -> Profile {
    let mut profile = Profile::new();
    for record in records {
        walk(&record.root, "", &mut profile);
    }
    profile
}

fn walk(node: &SpanNode, prefix: &str, profile: &mut Profile) {
    let path = join(prefix, &node.name);
    let stats = profile.entry(path.clone()).or_default();
    stats.calls = stats.calls.saturating_add(1);
    stats.total_us = stats.total_us.saturating_add(node.dur_us);
    for mark in node.marks.iter().filter(|m| m.level == MarkLevel::Error) {
        stats.errors += 1;
        stats.error_sites.insert(mark.at.clone());
    }
    for child in &node.children {
        match child {
            Child::Span(span) => walk(span, &path, profile),
            Child::Folded(group) => {
                let stats = profile.entry(join(&path, &group.name)).or_default();
                stats.calls = stats.calls.saturating_add(group.count);
                stats.errors = stats.errors.saturating_add(group.errors);
                stats.total_us = stats.total_us.saturating_add(group.total_us);
                stats.folded = true;
            }
        }
    }
}

/// Result of [`diff_traces`].
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct TraceDiff {
    pub before_traces: usize,
    pub after_traces: usize,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub first_divergence: Option<Divergence>,
    pub changes: Vec<Change>,
    /// Paths present on one side only because the other side folded them.
    pub hidden_by_folding: usize,
}

impl TraceDiff {
    pub fn is_empty(&self) -> bool {
        self.first_divergence.is_none() && self.changes.is_empty()
    }
}

/// First point where matching root trees differ.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Divergence {
    pub path: String,
    pub before: Option<String>,
    pub after: Option<String>,
}

/// One reported difference. Variants are ordered by importance.
#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Change {
    Errors(ErrorChange),
    Added(PathChange),
    Removed(PathChange),
    Calls(CountChange),
    Duration(DurationChange),
}

impl Change {
    pub fn path(&self) -> &str {
        match self {
            Self::Errors(change) => &change.path,
            Self::Added(change) | Self::Removed(change) => &change.path,
            Self::Calls(change) => &change.path,
            Self::Duration(change) => &change.path,
        }
    }

    /// One compact text line for agents.
    pub fn line(&self) -> String {
        match self {
            Self::Errors(change) => change.line(),
            Self::Added(change) => format!("+ path   {} (×{})", change.path, change.calls),
            Self::Removed(change) => format!("- path   {} (×{})", change.path, change.calls),
            Self::Calls(change) => change.line(),
            Self::Duration(change) => change.line(),
        }
    }

    fn rank(&self) -> u8 {
        match self {
            Self::Errors(change) if change.after >= change.before => 0,
            Self::Errors(_) => 1,
            Self::Added(_) => 2,
            Self::Removed(_) => 3,
            Self::Calls(_) => 4,
            Self::Duration(_) => 5,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ErrorChange {
    pub path: String,
    pub before: u64,
    pub after: u64,
    pub new_sites: Vec<String>,
    pub gone_sites: Vec<String>,
}

impl ErrorChange {
    fn line(&self) -> String {
        let sign = match self.after.cmp(&self.before) {
            std::cmp::Ordering::Greater => '+',
            std::cmp::Ordering::Equal => '~',
            std::cmp::Ordering::Less => '-',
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

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct PathChange {
    pub path: String,
    pub calls: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct CountChange {
    pub path: String,
    pub before: u64,
    pub after: u64,
}

impl CountChange {
    fn line(&self) -> String {
        format!("~ calls  {}: {} -> {}", self.path, self.before, self.after)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct DurationChange {
    pub path: String,
    pub before_mean_us: u64,
    pub after_mean_us: u64,
}

impl DurationChange {
    fn line(&self) -> String {
        let word = if self.after_mean_us > self.before_mean_us {
            "slower"
        } else {
            "faster"
        };
        format!(
            "~ {word} {}: {} -> {} per call",
            self.path,
            fmt_us(self.before_mean_us),
            fmt_us(self.after_mean_us)
        )
    }
}

/// Compare two trace sets.
pub fn diff_traces(
    before: &[TraceRecord],
    after: &[TraceRecord],
    options: DiffOptions,
) -> TraceDiff {
    let before_profile = profile(before);
    let after_profile = profile(after);
    let mut changes = Vec::new();
    let mut hidden_by_folding = 0;

    for (path, old) in &before_profile {
        match after_profile.get(path) {
            Some(new) => compare_path(path, old, new, options, &mut changes),
            None => match one_sided(path, &after_profile) {
                OneSided::Report => changes.push(Change::Removed(PathChange {
                    path: path.clone(),
                    calls: old.calls,
                })),
                OneSided::HiddenByFolding => hidden_by_folding += 1,
                OneSided::UnderChangedParent => {}
            },
        }
    }
    for (path, new) in &after_profile {
        if before_profile.contains_key(path) {
            continue;
        }
        match one_sided(path, &before_profile) {
            OneSided::Report => changes.push(Change::Added(PathChange {
                path: path.clone(),
                calls: new.calls,
            })),
            OneSided::HiddenByFolding => hidden_by_folding += 1,
            OneSided::UnderChangedParent => {}
        }
    }
    changes.sort_by(|a, b| a.rank().cmp(&b.rank()).then_with(|| a.path().cmp(b.path())));

    TraceDiff {
        before_traces: before.len(),
        after_traces: after.len(),
        first_divergence: first_divergence(before, after),
        changes,
        hidden_by_folding,
    }
}

fn compare_path(
    path: &str,
    old: &PathStats,
    new: &PathStats,
    options: DiffOptions,
    changes: &mut Vec<Change>,
) {
    if old.errors != new.errors || old.error_sites != new.error_sites {
        changes.push(Change::Errors(ErrorChange {
            path: path.to_owned(),
            before: old.errors,
            after: new.errors,
            new_sites: new
                .error_sites
                .difference(&old.error_sites)
                .cloned()
                .collect(),
            gone_sites: old
                .error_sites
                .difference(&new.error_sites)
                .cloned()
                .collect(),
        }));
    }
    if old.calls != new.calls {
        changes.push(Change::Calls(CountChange {
            path: path.to_owned(),
            before: old.calls,
            after: new.calls,
        }));
    }
    let (before_mean, after_mean) = (old.mean_us(), new.mean_us());
    let (low, high) = (before_mean.min(after_mean), before_mean.max(after_mean));
    let delta_ok = high > low && high - low >= options.min_delta_us;
    #[allow(clippy::cast_precision_loss)]
    let ratio_ok = low == 0 || high as f64 / low as f64 >= options.min_ratio;
    if delta_ok && ratio_ok {
        changes.push(Change::Duration(DurationChange {
            path: path.to_owned(),
            before_mean_us: before_mean,
            after_mean_us: after_mean,
        }));
    }
}

enum OneSided {
    Report,
    /// An ancestor is folded on the other side, so its subtree is unknown.
    HiddenByFolding,
    /// The parent is itself one-sided; only the topmost path is reported.
    UnderChangedParent,
}

fn one_sided(path: &str, other: &Profile) -> OneSided {
    let mut ancestor = path;
    let mut is_parent = true;
    while let Some(split) = ancestor.rfind(PATH_SEP) {
        ancestor = &ancestor[..split];
        match other.get(ancestor) {
            Some(stats) if stats.folded => return OneSided::HiddenByFolding,
            Some(_) => {}
            None if is_parent => return OneSided::UnderChangedParent,
            None => {}
        }
        is_parent = false;
    }
    OneSided::Report
}

/// Walk the first root that both sides share, in `before` order.
fn first_divergence(before: &[TraceRecord], after: &[TraceRecord]) -> Option<Divergence> {
    let pair = before.iter().find_map(|old| {
        after
            .iter()
            .find(|new| new.root.name == old.root.name)
            .map(|new| (&old.root, &new.root))
    });
    match pair {
        Some((old, new)) => diverge_children(old, new, &old.name),
        None => match (before.first(), after.first()) {
            (None, None) => None,
            (old, new) => Some(Divergence {
                path: String::new(),
                before: old.map(|r| r.root.name.clone()),
                after: new.map(|r| r.root.name.clone()),
            }),
        },
    }
}

fn describe(child: &Child) -> String {
    match child {
        Child::Span(span) if span.has_error() => format!("{} (error)", span.name),
        Child::Span(span) => span.name.clone(),
        Child::Folded(group) => format!("{} ×{}", group.name, group.count),
    }
}

/// Slots match on name, call count, and whether an error sits beneath them.
/// A slot that is kept in one run and folded in the other still matches when
/// neither holds an error, because that difference is only timing.
fn slot_key(child: &Child) -> (&str, u64, bool) {
    let has_error = match child {
        Child::Span(span) => span.has_error(),
        Child::Folded(group) => group.errors > 0,
    };
    (child.name(), child.calls(), has_error)
}

fn diverge_children(old: &SpanNode, new: &SpanNode, path: &str) -> Option<Divergence> {
    if old.error_count() != new.error_count() {
        return Some(Divergence {
            path: path.to_owned(),
            before: Some(format!("{} error(s)", old.error_count())),
            after: Some(format!("{} error(s)", new.error_count())),
        });
    }
    let len = old.children.len().max(new.children.len());
    for index in 0..len {
        let (a, b) = (old.children.get(index), new.children.get(index));
        let same_slot = matches!((a, b), (Some(a), Some(b)) if slot_key(a) == slot_key(b));
        if !same_slot {
            return Some(Divergence {
                path: path.to_owned(),
                before: a.map(describe),
                after: b.map(describe),
            });
        }
        if let (Some(Child::Span(a)), Some(Child::Span(b))) = (a, b) {
            if let Some(found) = diverge_children(a, b, &join(path, &a.name)) {
                return Some(found);
            }
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::{FoldedGroup, Mark};

    fn node(name: &str, dur_us: u64, children: Vec<Child>) -> SpanNode {
        SpanNode {
            name: name.into(),
            target: "t".into(),
            at: None,
            dur_us,
            fields: BTreeMap::new(),
            marks: Vec::new(),
            children,
        }
    }

    fn errored(mut span: SpanNode, at: &str) -> SpanNode {
        span.marks.push(Mark {
            level: MarkLevel::Error,
            at: at.into(),
            target: "t".into(),
            message: None,
        });
        span
    }

    fn folded(name: &str, count: u64, total_us: u64) -> Child {
        Child::Folded(FoldedGroup {
            name: name.into(),
            target: "t".into(),
            count,
            total_us,
            max_us: total_us,
            errors: 0,
        })
    }

    fn rec(root: SpanNode) -> TraceRecord {
        TraceRecord::new(root)
    }

    #[test]
    fn identical_traces_have_no_differences() {
        let trace = vec![rec(node("r", 10, vec![folded("q", 2, 4)]))];
        let diff = diff_traces(&trace, &trace, DiffOptions::default());
        assert!(diff.is_empty(), "{diff:?}");
        assert_eq!(diff.hidden_by_folding, 0);
    }

    #[test]
    fn fixed_error_reports_resolution_and_divergence() {
        let before = vec![rec(node(
            "r",
            10,
            vec![Child::Span(errored(
                node("save", 9_000, vec![]),
                "src/s.rs:4",
            ))],
        ))];
        let after = vec![rec(node("r", 10, vec![folded("save", 1, 50)]))];
        let diff = diff_traces(&before, &after, DiffOptions::default());

        let lines: Vec<String> = diff.changes.iter().map(Change::line).collect();
        assert_eq!(lines[0], "- error  r > save: 1 -> 0 gone from src/s.rs:4");
        assert!(
            lines.iter().any(|l| l.starts_with("~ faster r > save")),
            "{lines:?}"
        );
        assert_eq!(
            diff.first_divergence,
            Some(Divergence {
                path: "r".into(),
                before: Some("save (error)".into()),
                after: Some("save ×1".into()),
            })
        );
    }

    #[test]
    fn new_errors_sort_first_and_name_their_site() {
        let before = vec![rec(node(
            "r",
            10,
            vec![Child::Span(node("a", 6_000, vec![]))],
        ))];
        let after = vec![rec(errored(
            node("r", 10, vec![Child::Span(node("a", 6_000, vec![]))]),
            "src/r.rs:9",
        ))];
        let diff = diff_traces(&before, &after, DiffOptions::default());
        assert_eq!(
            diff.changes[0].line(),
            "+ error  r: 0 -> 1 new at src/r.rs:9"
        );
        assert_eq!(
            diff.first_divergence.unwrap().after.as_deref(),
            Some("1 error(s)")
        );
    }

    #[test]
    fn added_and_removed_report_only_topmost_paths() {
        let before = vec![rec(node(
            "r",
            1,
            vec![Child::Span(node(
                "old",
                6_000,
                vec![Child::Span(node("deep", 6_000, vec![]))],
            ))],
        ))];
        let after = vec![rec(node(
            "r",
            1,
            vec![Child::Span(node("new", 6_000, vec![folded("deep", 2, 2)]))],
        ))];
        let diff = diff_traces(&before, &after, DiffOptions::default());
        let lines: Vec<String> = diff.changes.iter().map(Change::line).collect();
        assert_eq!(lines, ["+ path   r > new (×1)", "- path   r > old (×1)"]);
    }

    #[test]
    fn paths_unfolded_on_one_side_are_hidden_not_added() {
        let before = vec![rec(node("r", 1, vec![folded("q", 1, 100)]))];
        let after = vec![rec(node(
            "r",
            1,
            vec![Child::Span(node(
                "q",
                100,
                vec![Child::Span(node("conn", 9_000, vec![]))],
            ))],
        ))];
        let diff = diff_traces(&before, &after, DiffOptions::default());
        assert_eq!(diff.hidden_by_folding, 1);
        assert!(
            diff.changes.iter().all(|c| !matches!(c, Change::Added(_))),
            "{:?}",
            diff.changes
        );
    }

    #[test]
    fn call_counts_and_duration_thresholds() {
        let before = vec![rec(node("r", 1_000, vec![folded("q", 3, 3_000)]))];
        let after = vec![rec(node("r", 1_400, vec![folded("q", 4, 40_000)]))];
        let diff = diff_traces(&before, &after, DiffOptions::default());
        let lines: Vec<String> = diff.changes.iter().map(Change::line).collect();
        assert_eq!(
            lines,
            [
                "~ calls  r > q: 3 -> 4",
                "~ slower r > q: 1.0ms -> 10.0ms per call",
            ]
        );
        assert_eq!(
            diff.first_divergence.unwrap(),
            Divergence {
                path: "r".into(),
                before: Some("q ×3".into()),
                after: Some("q ×4".into()),
            }
        );
    }

    #[test]
    fn moved_error_site_is_neutral_and_sorts_first() {
        let before = vec![rec(errored(node("r", 10, vec![]), "src/a.rs:1"))];
        let after = vec![rec(errored(node("r", 10, vec![]), "src/a.rs:7"))];
        let diff = diff_traces(&before, &after, DiffOptions::default());
        assert_eq!(
            diff.changes[0].line(),
            "~ error  r: 1 -> 1 new at src/a.rs:7 gone from src/a.rs:1"
        );
    }

    #[test]
    fn zero_min_delta_does_not_report_unchanged_durations() {
        let trace = vec![rec(node("r", 0, vec![folded("q", 2, 0)]))];
        let options = DiffOptions {
            min_delta_us: 0,
            ..DiffOptions::default()
        };
        assert!(diff_traces(&trace, &trace, options).is_empty());
    }

    #[test]
    fn errors_inside_folded_groups_are_counted() {
        let before = vec![rec(node("r", 1, vec![folded("q", 3, 3)]))];
        let group = FoldedGroup {
            name: "q".into(),
            target: "t".into(),
            count: 3,
            total_us: 3,
            max_us: 1,
            errors: 2,
        };
        let after = vec![rec(node("r", 1, vec![Child::Folded(group)]))];
        let diff = diff_traces(&before, &after, DiffOptions::default());
        assert_eq!(diff.changes[0].line(), "+ error  r > q: 0 -> 2");
        assert_eq!(
            diff.first_divergence.unwrap().after.as_deref(),
            Some("q ×3")
        );
    }

    #[test]
    fn disjoint_roots_diverge_at_top_level() {
        let before = vec![rec(node("a", 1, vec![]))];
        let after = vec![rec(node("b", 1, vec![]))];
        let diff = diff_traces(&before, &after, DiffOptions::default());
        assert_eq!(
            diff.first_divergence,
            Some(Divergence {
                path: String::new(),
                before: Some("a".into()),
                after: Some("b".into()),
            })
        );
        assert_eq!(
            diff_traces(&[], &[], DiffOptions::default()).first_divergence,
            None
        );
    }
}
