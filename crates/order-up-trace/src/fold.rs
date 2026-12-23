//! Incremental folding: each closed child is absorbed into its parent at once.

use std::collections::{BTreeMap, HashMap};
use std::time::Duration;

use crate::model::{Child, FoldedGroup, Mark, SpanNode};

/// Folding policy shared by the layer and tests.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FoldPolicy {
    /// Spans at least this slow stay in full.
    pub slow: Duration,
    /// Maximum kept spans per parent; later ones fold even when notable.
    pub max_kept_children: usize,
}

impl Default for FoldPolicy {
    fn default() -> Self {
        Self {
            slow: Duration::from_millis(5),
            max_kept_children: 32,
        }
    }
}

impl FoldPolicy {
    /// A span is notable when it is slow, carries a mark, or kept a child.
    pub fn is_notable(&self, span: &SpanNode) -> bool {
        u128::from(span.dur_us) >= self.slow.as_micros()
            || !span.marks.is_empty()
            || span
                .children
                .iter()
                .any(|child| matches!(child, Child::Span(_)))
    }
}

/// Accumulates one open span's fields, marks, and already-folded children.
#[derive(Debug, Default)]
pub struct NodeBuilder {
    pub fields: BTreeMap<String, String>,
    pub marks: Vec<Mark>,
    children: Vec<Child>,
    kept: usize,
    groups: HashMap<(String, String), usize>,
}

impl NodeBuilder {
    /// Absorb a closed child: keep it in full or add it to its folded group.
    ///
    /// Spans with an error beneath them may use twice the kept-children cap,
    /// so errors survive a parent crowded with merely slow children. Errored
    /// spans folded beyond that still count in [`FoldedGroup::errors`].
    pub fn absorb(&mut self, child: SpanNode, policy: &FoldPolicy) {
        let has_error = child.has_error();
        let cap = if has_error {
            policy.max_kept_children.saturating_mul(2)
        } else {
            policy.max_kept_children
        };
        if self.kept < cap && policy.is_notable(&child) {
            self.kept += 1;
            self.children.push(Child::Span(child));
            return;
        }
        let key = (child.target.clone(), child.name.clone());
        match self.groups.get(&key) {
            Some(&index) => {
                if let Child::Folded(group) = &mut self.children[index] {
                    group.count = group.count.saturating_add(1);
                    group.errors = group.errors.saturating_add(u64::from(has_error));
                    group.total_us = group.total_us.saturating_add(child.dur_us);
                    group.max_us = group.max_us.max(child.dur_us);
                }
            }
            None => {
                self.groups.insert(key, self.children.len());
                self.children.push(Child::Folded(FoldedGroup {
                    name: child.name,
                    target: child.target,
                    count: 1,
                    total_us: child.dur_us,
                    max_us: child.dur_us,
                    errors: u64::from(has_error),
                }));
            }
        }
    }

    pub fn finish(
        self,
        name: String,
        target: String,
        at: Option<String>,
        dur: Duration,
    ) -> SpanNode {
        SpanNode {
            name,
            target,
            at,
            dur_us: u64::try_from(dur.as_micros()).unwrap_or(u64::MAX),
            fields: self.fields,
            marks: self.marks,
            children: self.children,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::MarkLevel;

    fn span(name: &str, dur_us: u64) -> SpanNode {
        NodeBuilder::default().finish(name.into(), "t".into(), None, Duration::from_micros(dur_us))
    }

    fn policy() -> FoldPolicy {
        FoldPolicy {
            slow: Duration::from_millis(5),
            max_kept_children: 2,
        }
    }

    #[test]
    fn quiet_siblings_fold_into_one_counted_group_in_first_seen_order() {
        let mut builder = NodeBuilder::default();
        for (name, dur) in [("q", 100), ("other", 7), ("q", 300), ("q", 200)] {
            builder.absorb(span(name, dur), &policy());
        }
        let node = builder.finish("root".into(), "t".into(), None, Duration::from_millis(1));
        assert_eq!(
            node.children,
            vec![
                Child::Folded(FoldedGroup {
                    name: "q".into(),
                    target: "t".into(),
                    count: 3,
                    total_us: 600,
                    max_us: 300,
                    errors: 0,
                }),
                Child::Folded(FoldedGroup {
                    name: "other".into(),
                    target: "t".into(),
                    count: 1,
                    total_us: 7,
                    max_us: 7,
                    errors: 0,
                }),
            ]
        );
    }

    #[test]
    fn slow_marked_and_parent_of_kept_spans_stay_in_full() {
        let p = policy();
        assert!(p.is_notable(&span("slow", 5_000)));
        assert!(!p.is_notable(&span("fast", 4_999)));

        let mut marked = span("marked", 1);
        marked.marks.push(Mark {
            level: MarkLevel::Warn,
            at: "a.rs:1".into(),
            target: "t".into(),
            message: None,
        });
        assert!(p.is_notable(&marked));

        let mut parent = NodeBuilder::default();
        parent.absorb(span("slow", 6_000), &p);
        let parent = parent.finish("p".into(), "t".into(), None, Duration::from_micros(1));
        assert!(p.is_notable(&parent));

        let mut only_folded = NodeBuilder::default();
        only_folded.absorb(span("fast", 1), &p);
        let only_folded = only_folded.finish("p".into(), "t".into(), None, Duration::ZERO);
        assert!(!p.is_notable(&only_folded));
    }

    #[test]
    fn kept_children_are_capped_and_overflow_folds() {
        let mut builder = NodeBuilder::default();
        for _ in 0..4 {
            builder.absorb(span("slow", 9_000), &policy());
        }
        let node = builder.finish("root".into(), "t".into(), None, Duration::ZERO);
        assert_eq!(node.children.len(), 3);
        assert!(matches!(node.children[0], Child::Span(_)));
        assert!(matches!(node.children[1], Child::Span(_)));
        assert_eq!(node.children[2].calls(), 2);
    }

    fn errored(name: &str) -> SpanNode {
        let mut span = span(name, 1);
        span.marks.push(Mark {
            level: MarkLevel::Error,
            at: "e.rs:1".into(),
            target: "t".into(),
            message: None,
        });
        span
    }

    #[test]
    fn errored_spans_survive_a_full_cap_then_fold_with_an_error_count() {
        let mut builder = NodeBuilder::default();
        for _ in 0..2 {
            builder.absorb(span("slow", 9_000), &policy());
        }
        for _ in 0..4 {
            builder.absorb(errored("bad"), &policy());
        }
        let node = builder.finish("root".into(), "t".into(), None, Duration::ZERO);
        let kept_errors = node
            .children
            .iter()
            .filter(|c| matches!(c, Child::Span(s) if s.name == "bad"))
            .count();
        assert_eq!(kept_errors, 2);
        let Some(Child::Folded(group)) = node.children.last() else {
            panic!("overflow must fold: {:?}", node.children);
        };
        assert_eq!((group.count, group.errors), (2, 2));
        assert!(node.has_error());
    }
}
