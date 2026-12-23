//! Descriptive successful-run evidence only. Never part of the action prompt.
use super::{parse_rfc3339, BuilderWatcherState, RunRow};
use order_up_db::{throughput::AuditTransition, OrderUpReadDb};
use std::collections::{BTreeMap, BTreeSet};
use time::{Duration, OffsetDateTime};

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Delay {
    Queue,
    Setup,
    Revision,
}

impl Delay {
    fn label(self) -> &'static str {
        match self {
            Self::Queue => "queue wait",
            Self::Setup => "repeat setup",
            Self::Revision => "review revision coding",
        }
    }
    fn recommendation(self) -> &'static str {
        match self {
            Self::Queue => "Compare admission waits at matched load",
            Self::Setup => "Check which preparation steps can be reused",
            Self::Revision => "Check whether recurring review findings can move to preflight",
        }
    }
}

struct Span {
    attempt: i64,
    phase: String,
    start: i64,
    end: i64,
    delay: Option<Delay>,
}

struct Sample<'a> {
    work: &'a str,
    cohort: (&'a str, &'a str, &'a str, i64),
    spans: Vec<Span>,
    coding: Vec<(i64, i64)>,
}

fn replay<'a>(run: &'a RunRow, rows: &[AuditTransition]) -> Option<Sample<'a>> {
    if rows.iter().any(|r| {
        matches!(
            r.stage.as_str(),
            "needs_you" | "publication_attention" | "interrupted"
        )
    }) {
        return None;
    }
    let mut sample = Sample {
        work: &run.identifier,
        cohort: (
            &run.target_id,
            &run.profile_hash,
            &run.stage_id,
            run.attempt,
        ),
        spans: vec![],
        coding: vec![],
    };
    let mut prepared = false;
    for pair in rows.windows(2) {
        let (a, b) = (&pair[0], &pair[1]);
        let repeated = prepared;
        prepared |= a.stage == "preparing";
        if a.attempt != b.attempt {
            continue;
        }
        let Some(stamp) = a.stamp.as_deref() else {
            continue;
        };
        let start = parse_rfc3339(stamp)?.unix_timestamp();
        let end = parse_rfc3339(b.stamp.as_deref()?)?.unix_timestamp();
        if end < start {
            return None;
        }
        let delay = match (a.stage.as_str(), b.stage.as_str()) {
            ("queued", "preparing")
            | ("verification_queued", "checking")
            | ("review_queued", "reviewing")
            | ("publish_queued", "publishing") => Some(Delay::Queue),
            ("preparing", "coding" | "verification_queued") if repeated => Some(Delay::Setup),
            ("coding", "packaging") => {
                sample.coding.push((start, end));
                a.revision.then_some(Delay::Revision)
            }
            ("preparing", "coding" | "verification_queued") => None,
            _ => continue,
        };
        sample.spans.push(Span {
            attempt: a.attempt,
            phase: a.stage.clone(),
            start,
            end,
            delay,
        });
    }
    (!sample.spans.is_empty()).then_some(sample)
}

#[derive(Default)]
struct Evidence {
    seconds: i64,
    runs: BTreeSet<usize>,
}

// Sweep wall time once. Simultaneous waits for the same cause count once.
// Exclude ambiguous seconds shared between different causes from the ranking.
fn rank(samples: &[Sample<'_>]) -> Vec<(Delay, Evidence)> {
    let mut edges = BTreeMap::<_, Vec<_>>::new();
    for (id, s) in samples.iter().enumerate() {
        for span in &s.spans {
            if let Some(d) = span.delay.filter(|_| span.end > span.start) {
                edges.entry(span.start).or_default().push((d, id, true));
                edges.entry(span.end).or_default().push((d, id, false));
            }
        }
    }
    let mut totals = BTreeMap::<Delay, Evidence>::new();
    let mut active = BTreeMap::<Delay, BTreeSet<usize>>::new();
    let mut previous = 0;
    for (at, changes) in edges {
        if active.len() == 1 {
            let (cause, ids) = active.first_key_value().unwrap();
            let evidence = totals.entry(*cause).or_default();
            evidence.seconds += at - previous;
            evidence.runs.extend(ids);
        }
        for (cause, id, enter) in changes {
            let ids = active.entry(cause).or_default();
            if enter {
                ids.insert(id);
            } else {
                ids.remove(&id);
                if ids.is_empty() {
                    active.remove(&cause);
                }
            }
        }
        previous = at;
    }
    let mut ranked: Vec<_> = totals
        .into_iter()
        .filter(|(_, e)| e.runs.len() >= 2)
        .collect();
    ranked.sort_by_key(|(_, e)| std::cmp::Reverse(e.seconds));
    ranked
}

// Compare disjoint older/newer halves, pairing each run at most once.
// Coding overlap is observed load, never a configured slot limit.
fn compare(samples: &[Sample<'_>], cause: Delay) -> String {
    let mut changes = BTreeMap::<i64, i64>::new();
    for &(a, b) in samples.iter().flat_map(|s| &s.coding) {
        *changes.entry(a).or_default() += 1;
        *changes.entry(b).or_default() -= 1;
    }
    let mut count = 0;
    for change in changes.values_mut() {
        count += *change;
        *change = count;
    }
    let metric = |s: &Sample<'_>| {
        let seconds = s
            .spans
            .iter()
            .filter(|p| p.delay == Some(cause))
            .map(|p| p.end - p.start)
            .sum::<i64>();
        let overlap = s
            .coding
            .iter()
            .flat_map(|&(start, end)| changes.range(start..end).map(|(_, v)| *v))
            .max();
        (seconds, overlap)
    };
    let measured = |s: &&Sample<'_>| {
        !s.cohort.0.is_empty()
            && !s.cohort.1.is_empty()
            && s.spans.iter().any(|p| p.delay == Some(cause))
    };
    // An initial queued transition may lack a stamp. Do not interpret
    // fewer measured phases on a later run as a reduction in elapsed time.
    let phases = |s: &Sample<'_>| {
        s.spans
            .iter()
            .map(|p| (p.attempt, p.phase.clone()))
            .collect::<Vec<_>>()
    };
    let (after, before) = samples.split_at(samples.len() / 2);
    let mut older = BTreeMap::new();
    for s in before.iter().rev().filter(measured) {
        older
            .entry((s.cohort, phases(s)))
            .or_insert_with(Vec::new)
            .push(metric(s));
    }
    let mut pairs = Vec::new();
    for s in after.iter().filter(measured) {
        if let Some(old) = older.get_mut(&(s.cohort, phases(s))).and_then(Vec::pop) {
            pairs.push((old, metric(s)));
        }
    }
    let n = pairs.len();
    let mut result = format!("{n} matched pair{}", if n == 1 { "" } else { "s" });
    if n >= 2 {
        let before = pairs.iter().map(|((v, _), _)| v).sum::<i64>() / n as i64;
        let after = pairs.iter().map(|(_, (v, _))| v).sum::<i64>() / n as i64;
        result.push_str(&format!(", mean {before}s before → {after}s after"));
        for (trend, option) in [
            (std::cmp::Ordering::Less, "lower"),
            (std::cmp::Ordering::Greater, "higher"),
            (std::cmp::Ordering::Equal, "unchanged"),
        ] {
            if pairs.iter().all(|&((old, a), (new, b))| {
                new < old && a.zip(b).is_some_and(|(a, b)| b.cmp(&a) == trend)
            }) {
                return format!("{result}, shorter with {option} observed coding concurrency (association only)");
            }
        }
    }
    format!("{result}, inconclusive for reducing or increasing concurrency, keep current limits")
}

fn report(samples: &[Sample<'_>], total: usize, state: &BuilderWatcherState) -> Option<String> {
    let ranking = rank(samples);
    let (top, e) = ranking.first()?;
    let causes = ranking
        .iter()
        .map(|(d, e)| format!("{} {}s ({} runs)", d.label(), e.seconds, e.runs.len()))
        .collect::<Vec<_>>()
        .join(", ");
    let work = e
        .runs
        .iter()
        .take(3)
        .map(|&i| super::clip_str(samples[i].work, 48))
        .collect::<Vec<_>>()
        .join(", ");
    let keyword = match top {
        Delay::Queue => "queue",
        Delay::Setup => "setup",
        Delay::Revision => "review",
    };
    let possible = state
        .filed_fingerprints
        .iter()
        .filter(|(fp, _)| fp.split('-').any(|word| word == keyword))
        .take(3)
        .map(|(_, issue)| super::clip_str(&issue.identifier, 48))
        .collect::<Vec<_>>();
    let prior = if possible.is_empty() {
        String::new()
    } else {
        format!(" Possible related proposals {}.", possible.join(", "))
    };
    let coverage = samples.len();
    let comparison = compare(samples, *top);
    let recommendation = top.recommendation();
    let text = format!(
        "Successful runs (7d, {coverage}/{total} sampled runs with timing evidence). \
         Ranked wall time excluding mixed overlaps, {causes}. Potential savings unknown. \
         {comparison}. Affected work {work}.{prior} {recommendation} using authorized \
         trace and interview evidence before opening a proposal."
    );
    (state.last_throughput_report.as_ref() != Some(&text)).then_some(text)
}

pub(crate) async fn collect(
    db: &OrderUpReadDb,
    runs: &[RunRow],
    now: OffsetDateTime,
    state: &BuilderWatcherState,
) -> Option<String> {
    let mut recent = Vec::new();
    for run in runs {
        if run.is_cancelled() || !matches!(run.stage.as_str(), "done" | "merged") {
            continue;
        }
        let Some(at) = parse_rfc3339(&run.updated) else {
            continue;
        };
        if (now - Duration::days(7)..=now).contains(&at) {
            recent.push((at, run));
        }
    }
    recent.sort_by_key(|(at, r)| std::cmp::Reverse((*at, &r.id)));
    recent.truncate(64);
    let mut samples = Vec::new();
    for (_, run) in &recent {
        let rows = db.audit_transitions(&run.id, &run.updated).await.ok()?;
        if let Some(sample) = replay(run, &rows) {
            samples.push(sample);
        }
    }
    report(&samples, recent.len(), state)
}

#[cfg(test)]
mod tests {
    use super::super::tests::sample_run;
    use super::*;

    fn step(attempt: i64, stage: &str, second: u8) -> AuditTransition {
        AuditTransition {
            attempt,
            stage: stage.into(),
            stamp: Some(format!("2026-12-20T00:00:{second:02}Z")),
            revision: attempt == 2,
        }
    }

    #[test]
    fn successful_replays_exclude_owner_time_and_count_parallel_waits_once() {
        let run = sample_run("one", "merged", 2);
        let mut rows = vec![
            step(1, "queued", 0),
            step(1, "preparing", 10),
            step(1, "coding", 12),
            step(1, "packaging", 15),
            step(1, "reviewing", 16),
            step(2, "queued", 20),
            step(2, "preparing", 23),
            step(2, "coding", 25),
            step(2, "packaging", 32),
        ];
        let first = replay(&run, &rows).unwrap();
        assert!(report(&[first], 1, &BuilderWatcherState::default()).is_none());
        let samples = [replay(&run, &rows).unwrap(), replay(&run, &rows).unwrap()];
        let ranking = rank(&samples);
        assert_eq!(
            ranking
                .iter()
                .map(|(d, e)| (*d, e.seconds))
                .collect::<Vec<_>>(),
            [(Delay::Queue, 13), (Delay::Revision, 7), (Delay::Setup, 2)]
        );
        let mut state = BuilderWatcherState::default();
        state.filed_fingerprints.insert(
            "gate-queue-delay".into(),
            super::super::FiledIssueRecord {
                identifier: "TEST-13".into(),
                issue_id: None,
                filed_at: String::new(),
            },
        );
        let text = report(&samples, 3, &state).unwrap();
        assert!(text.contains("2/3"));
        assert!(text.contains("Possible related proposals TEST-13"));
        state.last_throughput_report = Some(text);
        assert!(report(&samples, 3, &state).is_none());
        rows.push(step(2, "needs_you", 33));
        assert!(replay(&run, &rows).is_none());
    }

    fn fixture(start: i64, wait: i64, coding: i64) -> Sample<'static> {
        Sample {
            work: "TEST-1",
            cohort: ("target", "profile", "stage", 1),
            spans: vec![Span {
                attempt: 1,
                phase: "queued".into(),
                start,
                end: start + wait,
                delay: Some(Delay::Queue),
            }],
            coding: vec![(coding, coding + 2)],
        }
    }

    #[test]
    fn matched_comparison_requires_consistent_measurements() {
        let mut samples = [
            fixture(100, 5, 120),
            fixture(80, 5, 120),
            fixture(40, 10, 55),
            fixture(10, 10, 25),
        ];
        let text = compare(&samples, Delay::Queue);
        assert!(text.contains("10s before → 5s after"));
        assert!(text.contains("higher observed"));
        samples[0].cohort.1 = "other";
        assert!(compare(&samples, Delay::Queue).contains("1 matched pair, inconclusive"));
        samples[0].cohort.1 = "profile";
        samples[0].spans[0].end = 112;
        assert!(compare(&samples, Delay::Queue).contains("inconclusive"));
    }

    #[test]
    fn missing_initial_wait_does_not_look_like_an_improvement() {
        let mut run = sample_run("one", "merged", 1);
        run.profile_hash = "same".into();
        let mut rows = vec![
            step(1, "queued", 0),
            step(1, "preparing", 10),
            step(1, "coding", 12),
            step(1, "packaging", 15),
            step(1, "verification_queued", 17),
            step(1, "checking", 20),
        ];
        let older = [replay(&run, &rows).unwrap(), replay(&run, &rows).unwrap()];
        rows[0].stamp = None;
        let mut samples = vec![replay(&run, &rows).unwrap(), replay(&run, &rows).unwrap()];
        samples.extend(older);
        assert!(compare(&samples, Delay::Queue).contains("0 matched pairs, inconclusive"));
    }

    #[test]
    fn mixed_overlap_is_unassigned() {
        let mut samples = [fixture(0, 10, 15), fixture(5, 10, 20), fixture(7, 5, 22)];
        samples[2].spans[0].delay = Some(Delay::Setup);
        assert_eq!(rank(&samples)[0].1.seconds, 10);
    }
}
