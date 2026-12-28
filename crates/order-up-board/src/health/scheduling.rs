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
    had_oom: bool,
    sizing_note: Option<&'static str>,
}

// History stores a display command. Recognize visible Nix clients even inside
// wrappers, without treating a store path to an unrelated binary as a client.
fn mentions_nix_client(command: &str) -> bool {
    command
        .split([';', '|', '&', '(', ')', '`', '\n'])
        .any(|part| {
            let mut cargo = false;
            let mut words = part
                .split_ascii_whitespace()
                .map(|s| s.trim_matches(['\'', '"']))
                .peekable();
            while let Some(word) = words.next() {
                match word.rsplit('/').next() {
                    Some("cargo") if !word.contains('=') => cargo = true,
                    Some("time") => cargo = false,
                    Some("nix" | "nix-build" | "nix-shell" | "nix-store") => return true,
                    // Cargo can select crates named time or nix. In
                    // `time -p nix build`, -p precedes the executable.
                    _ if cargo
                        && matches!(word, "-p" | "--package")
                        && matches!(words.peek().copied(), Some("nix" | "time")) =>
                    {
                        words.next();
                    }
                    _ => {}
                }
            }
            false
        })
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
        if a.end
            .is_some_and(|e| e.at >= from && e.at <= now && e.oom_killed)
        {
            g.had_oom = true;
        }
        let (Some(start), Some(end)) = (a.admitted_at, a.end) else {
            continue;
        };
        if end.at < from || end.at > now || end.at < start || end.event != "finished" {
            continue;
        }
        g.waits.push((start - q.at).max(0.) / 60.);
        // Advice covers the whole project/class, which can mix lanes and
        // commands. A gate's cgroup peak omits builds run by a separate daemon.
        if q.command.as_deref().is_some_and(mentions_nix_client) {
            g.sizing_note = Some(
                "Gate peaks exclude separate Nix daemon workers. Check worker memory before resizing.",
            );
        } else if q.lane.as_deref() == Some("exclusive") {
            g.sizing_note.get_or_insert(
                "Exclusive gates reserve the full pool. Their peaks cannot size shared runs.",
            );
        }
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
        let mean_request_gib = (n > 0).then(|| g.peaks.iter().map(|v| v.0).sum::<f64>() / n as f64);
        let mean_peak_gib = (n > 0).then(|| g.peaks.iter().map(|v| v.1).sum::<f64>() / n as f64);
        let advice = g.advice.or_else(|| {
            if g.had_oom {
                return None;
            }
            if let Some(note) = g.sizing_note {
                return Some(note.to_owned());
            }
            if n < 5 {
                return None;
            }
            let mean_req = mean_request_gib?;
            let mean_peak = mean_peak_gib?;
            let max_peak = g.peaks.iter().map(|v| v.1).fold(0.0_f64, f64::max);
            let suggested_gib = (max_peak * 1.35).ceil().max(2.0);
            if mean_req >= 6.0 && suggested_gib + 1.0 <= mean_req && mean_peak <= mean_req * 0.55 {
                Some(format!(
                    "Over-requested: {mean_req:.1} GiB avg vs {mean_peak:.1} GiB avg peak (max {max_peak:.1} GiB across {n} gates). Consider ~{suggested_gib:.0} GiB."
                ))
            } else {
                None
            }
        });
        out.groups.push(QueueGroup {
            project: project.into(),
            class: class.into(),
            gates,
            wait_p50: percentile_sorted(&g.waits, 0.5),
            wait_p95: percentile_sorted(&g.waits, 0.95),
            mean_request_gib,
            mean_peak_gib,
            peak_samples: n,
            advice,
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

    #[test]
    fn mixed_groups_keep_gate_peak_statistics_without_unsafe_sizing_advice() {
        let cases = [
            (
                "exclusive",
                "python gate_phase.py --worker usage.json -- nix build '.#checks.vm.driver'",
                "Nix daemon",
            ),
            (
                "ordinary",
                "'/run/current-system/sw/bin/nix-build' default.nix",
                "Nix daemon",
            ),
            (
                "ordinary",
                "bash -c 'nix develop -c cargo test'",
                "Nix daemon",
            ),
            ("ordinary", "time -p nix build .#server", "Nix daemon"),
            (
                "ordinary",
                "env CARGO_HOME=/tmp/cargo xargs -p nix build",
                "Nix daemon",
            ),
            ("ordinary", "cargo test -p time -p nix", "Consider ~6 GiB"),
            (
                "ordinary",
                "env CARGO_HOME=/tmp/cargo time -p nix build .#server",
                "Nix daemon",
            ),
            (
                "ordinary",
                "cargo run -- /usr/bin/time -p nix build .#server",
                "Nix daemon",
            ),
            ("ordinary", "out=$(nix build .#server)", "Nix daemon"),
            ("exclusive", "run-vm", "Exclusive gates"),
            (
                "ordinary",
                "/nix/store/hash/bin/cargo test -p nix --package nix-utils",
                "Consider ~6 GiB",
            ),
        ];
        for (lane, command, expected) in cases {
            // Keep five measured samples, omitting either the special
            // command's peak or one of the ordinary Cargo peaks.
            for missing in [1, 5] {
                let mut events = Vec::new();
                for i in 0..6 {
                    let owner = format!("build-{i}");
                    let t = 100 * i;
                    let peak = (i != missing).then_some(4_u64 << 30);
                    let (lane, command) = if i == 1 {
                        (lane, command)
                    } else {
                        ("ordinary", "cargo test")
                    };
                    let rows = [
                        json!({"event":"queued","at":t,"owner":owner,"project":"app","class":"normal","mem_gb":16,"lane":lane,"command":command}),
                        json!({"event":"admitted","at":t+5,"owner":owner}),
                        json!({"event":"finished","at":t+30,"owner":owner,"memory_peak_bytes":peak}),
                    ];
                    events.extend(rows.iter().filter_map(Event::from_value));
                }
                let admissions = super::super::parse_admissions(&events);
                let s = report(&admissions, &Ledger::default(), 600., 0.);
                let [group] = s.groups.as_slice() else {
                    panic!("expected one group for {command}");
                };
                assert_eq!((group.gates, group.peak_samples), (6, 5));
                assert_eq!(group.mean_request_gib, Some(16.));
                assert_eq!(group.mean_peak_gib, Some(4.));
                let advice = group.advice.as_deref().unwrap();
                assert!(advice.contains(expected), "{command}: {advice}");
                assert_eq!(
                    advice.contains("Consider ~"),
                    expected.starts_with("Consider")
                );
            }
        }
    }

    #[test]
    fn nix_scope_note_respects_window_and_oom_precedence() {
        let rows = [
            json!({"event":"queued","at":1,"owner":"old","project":"app","command":"nix build"}),
            json!({"event":"admitted","at":2,"owner":"old"}),
            json!({"event":"finished","at":3,"owner":"old"}),
            json!({"event":"queued","at":10,"owner":"new","project":"app","lane":"exclusive"}),
            json!({"event":"admitted","at":11,"owner":"new"}),
            json!({"event":"finished","at":12,"owner":"new"}),
        ];
        let mut events = rows
            .iter()
            .filter_map(Event::from_value)
            .collect::<Vec<_>>();
        let advice = |events: &[Event], from| {
            let admissions = super::super::parse_admissions(events);
            report(&admissions, &Ledger::default(), 20., from).groups[0]
                .advice
                .clone()
        };
        assert!(advice(&events, 0.).unwrap().contains("Nix daemon"));
        assert!(advice(&events, 5.).unwrap().contains("Exclusive gates"));
        events[5].oom_killed = true;
        assert_eq!(advice(&events, 0.), None);
        events[3].memory_advice = Some("Previous OOM at 16 GiB.".into());
        assert_eq!(
            advice(&events, 0.).as_deref(),
            Some("Previous OOM at 16 GiB.")
        );
    }

    #[test]
    fn emits_safe_ram_right_sizing_advice_for_over_requested_groups_without_oom() {
        let gib = 1073741824_u64;
        let mut raw = Vec::new();
        // 5 gates for "overreq" requesting 16 GiB while peaking at 4-5 GiB -> advice ~7 GiB.
        for i in 0..5 {
            let t = 100 + i * 100;
            let owner = format!("over-{i}");
            let peak = if i == 4 { 5 * gib } else { 4 * gib };
            raw.push(json!({"event":"queued","at":t,"owner":owner,"project":"overreq","class":"normal","mem_gb":16}));
            raw.push(json!({"event":"admitted","at":t + 10,"owner":owner}));
            raw.push(
                json!({"event":"finished","at":t + 60,"owner":owner,"memory_peak_bytes":peak}),
            );
        }
        // 5 gates for "boundary" requesting 6 GiB while peaking at 3 GiB -> safe 5 GiB advice.
        for i in 0..5 {
            let t = 100 + i * 100;
            let owner = format!("bound-{i}");
            raw.push(json!({"event":"queued","at":t,"owner":owner,"project":"boundary","class":"normal","mem_gb":6}));
            raw.push(json!({"event":"admitted","at":t + 10,"owner":owner}));
            raw.push(
                json!({"event":"finished","at":t + 60,"owner":owner,"memory_peak_bytes":3 * gib}),
            );
        }
        // 5 gates for "spiky" requesting 12 GiB with one 10 GiB spike -> max*1.35=14 -> no shrink advice.
        for i in 0..5 {
            let t = 100 + i * 100;
            let owner = format!("spike-{i}");
            let peak = if i == 4 { 10 * gib } else { 3 * gib };
            raw.push(json!({"event":"queued","at":t,"owner":owner,"project":"spiky","class":"normal","mem_gb":12}));
            raw.push(json!({"event":"admitted","at":t + 10,"owner":owner}));
            raw.push(
                json!({"event":"finished","at":t + 60,"owner":owner,"memory_peak_bytes":peak}),
            );
        }
        // 5 low-peak completions followed by an OOM completion without peak or queued advice ->
        // shrink advice must be suppressed.
        for i in 0..5 {
            let t = 100 + i * 100;
            let owner = format!("oomfin-{i}");
            raw.push(json!({"event":"queued","at":t,"owner":owner,"project":"oomfin","class":"normal","mem_gb":16}));
            raw.push(json!({"event":"admitted","at":t + 10,"owner":owner}));
            raw.push(
                json!({"event":"finished","at":t + 60,"owner":owner,"memory_peak_bytes":4 * gib}),
            );
        }
        raw.push(json!({"event":"queued","at":700,"owner":"oomfin-5","project":"oomfin","class":"normal","mem_gb":16}));
        raw.push(json!({"event":"admitted","at":710,"owner":"oomfin-5"}));
        raw.push(
            json!({"event":"finished","at":760,"owner":"oomfin-5","exit":137,"oom_killed":true}),
        );
        // 5 gates for "oomed" with explicit OOM advice -> OOM advice preserved.
        for i in 0..5 {
            let t = 100 + i * 100;
            let owner = format!("oom-{i}");
            let mut q = json!({"event":"queued","at":t,"owner":owner,"project":"oomed","class":"normal","mem_gb":16});
            if i == 4 {
                q["memory_advice"] = json!("Previous OOM at 16 GiB.");
            }
            raw.push(q);
            raw.push(json!({"event":"admitted","at":t + 10,"owner":owner}));
            raw.push(
                json!({"event":"finished","at":t + 60,"owner":owner,"memory_peak_bytes":4 * gib}),
            );
        }
        let events: Vec<_> = raw.iter().filter_map(Event::from_value).collect();
        let admissions = super::super::parse_admissions(&events);
        let s = report(&admissions, &Ledger::default(), 2000., 0.);

        let overreq = s.groups.iter().find(|g| g.project == "overreq").unwrap();
        let advice = overreq
            .advice
            .as_deref()
            .expect("expected over-request advice");
        assert!(advice.contains("Over-requested:"), "{advice}");
        assert!(advice.contains("Consider ~7 GiB."), "{advice}");

        let boundary = s.groups.iter().find(|g| g.project == "boundary").unwrap();
        let bound_advice = boundary
            .advice
            .as_deref()
            .expect("expected 1 GiB savings advice at 6 GiB / 3 GiB boundary");
        assert!(bound_advice.contains("Consider ~5 GiB."), "{bound_advice}");

        let spiky = s.groups.iter().find(|g| g.project == "spiky").unwrap();
        assert_eq!(spiky.advice, None);

        let oomfin = s.groups.iter().find(|g| g.project == "oomfin").unwrap();
        assert_eq!(oomfin.advice, None);

        let oomed = s.groups.iter().find(|g| g.project == "oomed").unwrap();
        assert_eq!(oomed.advice.as_deref(), Some("Previous OOM at 16 GiB."));
    }
}
