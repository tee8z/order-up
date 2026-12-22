//! Queue estimates and recorded scheduling outcomes for the Health page.
use super::{
    percentile_sorted, prepare_percentiles, round1, Admission, GENERIC_OLDER_WAIT, MAX_GATES,
};
use crate::board::{SHARED_MAX_GB, SHARED_MAX_JOBS};
use crate::source::{Ledger, Record};
use serde::Serialize;
use std::collections::BTreeMap;

#[derive(Debug, Default, Clone, Serialize, PartialEq)]
pub struct Scheduling {
    pub free_slots: usize,
    pub free_gib: f64,
    pub free_jobs: u64,
    pub starts: Vec<StartEstimate>,
    pub groups: Vec<QueueGroup>,
    pub head_wait_minutes: f64,
    pub shadow_candidates: usize,
    pub backfilled: usize,
    pub timed_completed: usize,
    pub within_window: usize,
    pub predictions: usize,
    pub within_p90: usize,
    pub median_error_minutes: Option<f64>,
}
#[derive(Debug, Clone, Serialize, PartialEq)]
pub struct StartEstimate {
    pub project: String,
    pub class: String,
    pub start_at: Option<f64>,
}
#[derive(Debug, Clone, Serialize, PartialEq)]
pub struct QueueGroup {
    pub project: String,
    pub class: String,
    pub gates: usize,
    pub wait_p50: Option<f64>,
    pub wait_p95: Option<f64>,
    pub mean_request_gib: Option<f64>,
    pub mean_peak_gib: Option<f64>,
    pub peak_samples: usize,
    pub advice: Option<String>,
}

#[derive(Default)]
struct Group {
    waits: Vec<f64>,
    peaks: Vec<(f64, f64)>,
    advice: Option<String>,
}

fn capacity(running: &[(&Record, Option<f64>)]) -> (usize, f64, u64) {
    let (mut mem, mut jobs) = (SHARED_MAX_GB as f64, SHARED_MAX_JOBS);
    for (r, _) in running {
        if r.lane.as_deref() == Some("exclusive") {
            return (0, 0., 0);
        }
        mem -= r.mem_gb.unwrap_or(mem).max(0.);
        jobs = jobs.saturating_sub(r.jobs.unwrap_or(jobs));
    }
    (MAX_GATES.saturating_sub(running.len()), mem.max(0.), jobs)
}

// Approximate FIFO starts using median durations. Never invent an end time
// for an unfamiliar job or one that already exceeded its forecast.
fn estimates(out: &mut Scheduling, ledger: &Ledger, now: f64) {
    let mut active: Vec<_> = ledger
        .claims
        .iter()
        .map(|c| {
            let r = &c.record;
            let end = r
                .admitted_at
                .zip(r.typical_secs)
                .map(|(s, d)| s + d as f64)
                .filter(|t| *t > now);
            (r, end)
        })
        .collect();
    (out.free_slots, out.free_gib, out.free_jobs) = capacity(&active);
    let mut tickets: Vec<_> = ledger.tickets.iter().collect();
    tickets.sort_by_key(|t| (std::cmp::Reverse(t.record.priority), t.order()));
    let mut at = Some(now);
    for entry in tickets.into_iter().take(32) {
        let t = &entry.record;
        while at.is_some() && !active.is_empty() {
            let (slots, mem, jobs) = capacity(&active);
            if slots > 0
                && t.lane.as_deref() == Some("ordinary")
                && t.mem_gb.is_some_and(|n| n <= mem)
                && t.jobs.is_some_and(|n| n <= jobs)
                && active
                    .iter()
                    .all(|(r, _)| r.project != t.project && r.lane.as_deref() == Some("ordinary"))
            {
                break;
            }
            at = active
                .iter()
                .filter_map(|(_, end)| *end)
                .min_by(f64::total_cmp);
            active.retain(|(_, end)| *end != at);
        }
        out.starts.push(StartEstimate {
            project: t.project.clone().unwrap_or_default(),
            class: t.class.clone().unwrap_or_default(),
            start_at: at,
        });
        active.push((t, at.zip(t.typical_secs).map(|(s, d)| s + d as f64)));
    }
}

fn head_wait(a: &Admission<'_>, from: f64, until: f64) -> f64 {
    let end = a
        .admitted_at
        .or_else(|| a.end.map(|e| e.at))
        .unwrap_or(until)
        .min(until);
    let mut last = end;
    let mut total = 0.;
    for e in a.transitions.iter().rev() {
        let start = e.at.max(from).min(last);
        if e.reason.as_deref() == Some(GENERIC_OLDER_WAIT) {
            total += last - start
        }
        last = start;
    }
    total / 60.
}

pub(super) fn report(
    admissions: &[Admission<'_>],
    ledger: &Ledger,
    now: f64,
    from: f64,
) -> Scheduling {
    let mut out = Scheduling::default();
    estimates(&mut out, ledger, now);
    let mut groups = BTreeMap::<_, Group>::new();
    let mut errors = Vec::new();
    for a in admissions {
        if a.end.is_none()
            && !ledger
                .tickets
                .iter()
                .chain(&ledger.claims)
                .any(|t| t.record.owner.as_deref() == Some(a.owner))
        {
            continue;
        }
        out.head_wait_minutes += head_wait(a, from, now);
        out.shadow_candidates += usize::from(a.shadow.is_some_and(|e| e.at >= from));
        out.backfilled += usize::from(a.backfill.is_some_and(|e| e.at >= from));
        let q = a.queued;
        let g = groups
            .entry((
                q.project.as_deref().unwrap_or("unknown"),
                q.class.as_deref().unwrap_or("unknown"),
            ))
            .or_default();
        if q.at >= from && q.memory_advice.is_some() {
            g.advice = q.memory_advice.clone()
        }
        let (Some(start), Some(end)) = (a.admitted_at, a.end) else {
            continue;
        };
        if end.at < from || end.at > now || end.at < start || end.event != "finished" {
            continue;
        }
        g.waits.push((start - q.at).max(0.) / 60.);
        if let (Some(mem), Some(peak)) = (q.mem_gb, end.memory_peak_bytes) {
            g.peaks.push((mem, peak as f64 / 1073741824.));
        }
        let run = end.at - start;
        if let Some(window) = a.backfill.or(a.shadow).and_then(|e| e.window_secs) {
            out.timed_completed += 1;
            out.within_window += usize::from(run <= window as f64);
        }
        if let (Some(expected), Some(late)) = (q.typical_secs, q.late_secs) {
            errors.push((run - expected as f64).abs() / 60.);
            out.predictions += 1;
            out.within_p90 += usize::from(run <= late as f64);
        }
    }
    prepare_percentiles(&mut errors);
    out.median_error_minutes = percentile_sorted(&errors, 0.5);
    out.head_wait_minutes = round1(out.head_wait_minutes);
    for ((project, class), mut g) in groups {
        let n = g.peaks.len();
        if g.waits.is_empty() && g.advice.is_none() {
            continue;
        }
        let gates = g.waits.len();
        prepare_percentiles(&mut g.waits);
        out.groups.push(QueueGroup {
            project: project.into(),
            class: class.into(),
            gates,
            wait_p50: percentile_sorted(&g.waits, 0.5),
            wait_p95: percentile_sorted(&g.waits, 0.95),
            mean_request_gib: (n > 0).then(|| g.peaks.iter().map(|v| v.0).sum::<f64>() / n as f64),
            mean_peak_gib: (n > 0).then(|| g.peaks.iter().map(|v| v.1).sum::<f64>() / n as f64),
            peak_samples: n,
            advice: g.advice,
        });
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::source::{Entry, Event};
    use serde_json::json;

    #[test]
    fn counts_only_time_blocked_by_older_capacity_and_compares_measured_runs() {
        let events=[
            json!({"event":"queued","at":10,"owner":"one","project":"app","class":"normal","mem_gb":4,"typical_secs":60,"late_secs":90}),
            json!({"event":"waiting","at":20,"owner":"one","reason":GENERIC_OLDER_WAIT}),
            json!({"event":"backfill_shadow","at":50,"owner":"one","window_secs":130}),
            json!({"event":"waiting","at":80,"owner":"one","reason":"lock"}),
            json!({"event":"admitted","at":130,"owner":"one"}),
            json!({"event":"finished","at":250,"owner":"one","memory_peak_bytes":2147483648u64}),
            json!({"event":"queued","at":260,"owner":"two","project":"app","class":"normal"}),
            json!({"event":"admitted","at":320,"owner":"two","backfilled":true}),
            json!({"event":"finished","at":330,"owner":"two"}),
        ].iter().filter_map(Event::from_value).collect::<Vec<_>>();
        let admissions = super::super::parse_admissions(&events);
        let s = report(&admissions, &Ledger::default(), 400., 0.);
        assert_eq!(s.head_wait_minutes, 1.);
        assert_eq!(
            (
                s.shadow_candidates,
                s.backfilled,
                s.timed_completed,
                s.within_window
            ),
            (1, 1, 1, 1)
        );
        assert_eq!(
            (s.predictions, s.within_p90, s.median_error_minutes),
            (1, 0, Some(1.))
        );
        let g = &s.groups[0];
        assert_eq!((g.wait_p50, g.wait_p95), (Some(1.5), Some(2.)));
        assert_eq!(
            (g.peak_samples, g.mean_request_gib, g.mean_peak_gib),
            (1, Some(4.), Some(2.))
        );
        assert_eq!(
            report(&admissions, &Ledger::default(), 400., 50.).head_wait_minutes,
            0.5
        );
    }

    #[test]
    fn priority_queue_uses_observed_duration_and_unknown_when_overdue() {
        let entry = |r| Entry {
            file: String::new(),
            record: Record::from_value(&r).unwrap(),
        };
        let ledger = Ledger {
            claims: vec![entry(
                json!({"admitted_at":100,"typical_secs":90,"mem_gb":8,"jobs":8,"lane":"ordinary"}),
            )],
            tickets: vec![
                entry(json!({"project":"later","priority":10})),
                entry(json!({"project":"first","priority":50,"lane":"exclusive"})),
            ],
            ..Ledger::default()
        };
        let s = report(&[], &ledger, 140., 0.);
        assert_eq!((s.free_slots, s.free_jobs, s.free_gib), (2, 10, 10.));
        assert_eq!(s.starts[0].project, "first");
        assert_eq!(s.starts[0].start_at, Some(190.));
        assert_eq!(s.starts[1].start_at, None);
        assert_eq!(report(&[], &ledger, 200., 0.).starts[0].start_at, None);
    }
}
