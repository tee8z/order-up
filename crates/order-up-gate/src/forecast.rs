//! Train once per request, outside the admission mutex. Only matching redacted
//! commands contribute. Never use the prediction to change a resource limit.
use crate::history::{GateHistoryEvent, GateHistoryRecord, HISTORY_DIR, format_utc_day};
use crate::slots::{GateAdmission, RequestedLane};
use std::{
    collections::HashMap, fs::OpenOptions, io::Read, os::unix::fs::OpenOptionsExt, path::Path,
};

pub(crate) fn annotate(home: &Path, now: f64, project: &str, admission: &mut GateAdmission) {
    let mut samples = Samples::default();
    for back in (0..7).rev() {
        let Some(day) = format_utc_day(now - f64::from(back) * 86400.) else {
            continue;
        };
        let path = home.join(HISTORY_DIR).join(format!("{day}.jsonl"));
        let Ok(file) = OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
            .open(path)
        else {
            continue;
        };
        if !file.metadata().is_ok_and(|m| m.is_file()) {
            continue;
        }
        let mut bytes = Vec::new();
        if file.take(4 * 1024 * 1024).read_to_end(&mut bytes).is_err() {
            continue;
        }
        for line in bytes.split(|b| *b == b'\n') {
            if let Some(record) = GateHistoryRecord::from_json_slice_tolerant(line) {
                samples.observe(&record, project, admission);
            }
        }
    }
    samples.apply(admission);
}

#[derive(Default)]
struct Samples {
    open: HashMap<String, Option<f64>>,
    durations: Vec<u64>,
    oom: bool,
}

impl Samples {
    fn observe(&mut self, record: &GateHistoryRecord, project: &str, admission: &GateAdmission) {
        let (Some(owner), Some(at)) = (record.owner.as_deref(), record.at) else {
            return;
        };
        match &record.event {
            GateHistoryEvent::Queued(queued) => {
                self.open.remove(owner);
                if queued.project.as_deref() == Some(project)
                    && admission
                        .command
                        .as_deref()
                        .is_some_and(|v| !v.is_empty() && !v.ends_with('…'))
                    && queued.admission.matches_forecast_signature(admission)
                {
                    self.open.insert(owner.to_owned(), None);
                }
            }
            GateHistoryEvent::Admitted(_) => {
                if let Some(start) = self.open.get_mut(owner) {
                    *start = Some(at);
                }
            }
            GateHistoryEvent::Finished(finished) => {
                if let Some(Some(start)) = self.open.remove(owner) {
                    if finished.oom_killed == Some(true) {
                        self.oom = true;
                    }
                    // Do not learn fast failures as safe execution times.
                    if finished.exit != Some(0) || at <= start {
                        self.durations.clear();
                    } else {
                        self.durations.push((at - start).ceil() as u64);
                    }
                }
            }
            GateHistoryEvent::Error(_)
            | GateHistoryEvent::Cancelled(_)
            | GateHistoryEvent::Bumped(_) => {
                self.open.remove(owner);
            }
            GateHistoryEvent::Waiting(_) => {}
        }
    }

    fn apply(mut self, admission: &mut GateAdmission) {
        if self.oom {
            let mem = admission.mem_gb as u64;
            let jobs = admission.jobs as u64;
            // Shared lanes may grow up to the host pool recorded at admission.
            let limit = match admission.lane {
                Some(RequestedLane::Ordinary | RequestedLane::Background) => {
                    admission.pool_gb.map_or(u64::MAX, |p| p as u64)
                }
                _ => mem,
            };
            let advice = if mem < limit {
                format!(
                    "Previous OOM at {mem} GiB. Consider {} GiB and {} jobs.",
                    (mem + mem.div_ceil(4)).min(limit),
                    jobs.div_ceil(2).max(1)
                )
            } else {
                format!("Previous OOM at {mem} GiB. Reduce parallelism or split the workload.")
            };
            admission.forecast.memory_advice = Some(advice);
        }
        let len = self.durations.len();
        if len < 5 {
            return;
        }
        let sample = &mut self.durations[len.saturating_sub(30)..];
        sample.sort_unstable();
        let percentile = |percent: usize| sample[(sample.len() * percent).div_ceil(100) - 1];
        admission.forecast.early_secs = Some(percentile(10));
        admission.forecast.typical_secs = Some(percentile(50));
        admission.forecast.late_secs = Some(percentile(90));
        admission.forecast.runtime_samples = Some(sample.len());
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::history::{AdmittedEvent, FinishedEvent, QueuedEvent};

    #[test]
    fn only_matching_consecutive_successes_predict_and_oom_advice_never_resizes() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join(HISTORY_DIR);
        std::fs::create_dir_all(&path).unwrap();
        let day = path.join("1970-01-01.jsonl");
        let base = GateAdmission {
            class: Some("normal".into()),
            lane: Some(RequestedLane::Ordinary),
            command: Some("check".into()),
            mem_gb: 8,
            jobs: 4,
            ..Default::default()
        };
        let mut lines = String::from("malformed\n");
        for i in 1..=6u64 {
            let records = [
                GateHistoryRecord {
                    at: Some((i * 100) as f64),
                    owner: Some("worker".into()),
                    event: GateHistoryEvent::Queued(Box::new(QueuedEvent {
                        ticket: None,
                        project: Some(if i == 1 { "other" } else { "repo" }.into()),
                        admission: base.clone(),
                    })),
                },
                GateHistoryRecord {
                    at: Some((i * 100 + 10) as f64),
                    owner: Some("worker".into()),
                    event: GateHistoryEvent::Admitted(AdmittedEvent::default()),
                },
                GateHistoryRecord {
                    at: Some((i * 100 + 10 + i) as f64),
                    owner: Some("worker".into()),
                    event: GateHistoryEvent::Finished(FinishedEvent {
                        exit: Some(0),
                        ..Default::default()
                    }),
                },
            ];
            for rec in records {
                lines.push_str(&serde_json::to_string(&rec).unwrap());
                lines.push('\n');
            }
        }
        let predict = |data: &str| {
            std::fs::write(&day, data).unwrap();
            let mut adm = base.clone();
            annotate(dir.path(), 900., "repo", &mut adm);
            adm
        };
        let result = predict(&lines);
        assert_eq!(result.forecast.early_secs, Some(2));
        assert_eq!(result.forecast.typical_secs, Some(4));
        assert_eq!(result.forecast.late_secs, Some(6));
        assert_eq!(result.forecast.runtime_samples, Some(5));

        let oom_records = [
            GateHistoryRecord {
                at: Some(700.0),
                owner: Some("worker".into()),
                event: GateHistoryEvent::Queued(Box::new(QueuedEvent {
                    ticket: None,
                    project: Some("repo".into()),
                    admission: base.clone(),
                })),
            },
            GateHistoryRecord {
                at: Some(710.0),
                owner: Some("worker".into()),
                event: GateHistoryEvent::Admitted(AdmittedEvent::default()),
            },
            GateHistoryRecord {
                at: Some(750.0),
                owner: Some("worker".into()),
                event: GateHistoryEvent::Finished(FinishedEvent {
                    exit: Some(137),
                    oom_killed: Some(true),
                    ..Default::default()
                }),
            },
        ];
        for rec in oom_records {
            lines.push_str(&serde_json::to_string(&rec).unwrap());
            lines.push('\n');
        }
        let failed = predict(&lines);
        assert_eq!(failed.forecast.late_secs, None);
        assert!(
            failed
                .forecast
                .memory_advice
                .as_deref()
                .unwrap()
                .contains("10 GiB")
        );
        assert_eq!(failed.mem_gb, 8);
    }

    #[test]
    fn finished_event_with_null_failed_tests_still_updates_forecast_and_oom_advice() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join(HISTORY_DIR);
        std::fs::create_dir_all(&path).unwrap();
        let day = path.join("1970-01-01.jsonl");
        let base = GateAdmission {
            class: Some("normal".into()),
            lane: Some(RequestedLane::Ordinary),
            command: Some("check".into()),
            mem_gb: 8,
            jobs: 4,
            ..Default::default()
        };
        let mut lines = String::new();
        for i in 1..=5u64 {
            lines.push_str(&format!(
                "{}\n{}\n{}\n",
                serde_json::to_string(&GateHistoryRecord {
                    at: Some((i * 100) as f64),
                    owner: Some("worker".into()),
                    event: GateHistoryEvent::Queued(Box::new(QueuedEvent {
                        ticket: None,
                        project: Some("repo".into()),
                        admission: base.clone(),
                    })),
                })
                .unwrap(),
                serde_json::to_string(&GateHistoryRecord {
                    at: Some((i * 100 + 10) as f64),
                    owner: Some("worker".into()),
                    event: GateHistoryEvent::Admitted(AdmittedEvent::default()),
                })
                .unwrap(),
                serde_json::to_string(&GateHistoryRecord {
                    at: Some((i * 100 + 20) as f64),
                    owner: Some("worker".into()),
                    event: GateHistoryEvent::Finished(FinishedEvent {
                        exit: Some(0),
                        ..Default::default()
                    }),
                })
                .unwrap(),
            ));
        }
        // Append a failed OOM run with `failed_tests: null` and malformed `hung_tests: 123`.
        lines.push_str(&format!(
            "{}\n{}\n{}\n",
            serde_json::to_string(&GateHistoryRecord {
                at: Some(600.0),
                owner: Some("worker".into()),
                event: GateHistoryEvent::Queued(Box::new(QueuedEvent {
                    ticket: None,
                    project: Some("repo".into()),
                    admission: base.clone(),
                })),
            })
            .unwrap(),
            r#"{"event":"admitted","owner":"worker","at":610}"#,
            r#"{"event":"finished","owner":"worker","at":650,"exit":137,"oom_killed":true,"failed_tests":null,"hung_tests":123}"#,
        ));
        std::fs::write(&day, lines).unwrap();
        let mut adm = base.clone();
        annotate(dir.path(), 900., "repo", &mut adm);
        // The OOM failure must reset durations AND emit OOM advice.
        assert_eq!(adm.forecast.typical_secs, None);
        assert!(
            adm.forecast
                .memory_advice
                .as_deref()
                .unwrap()
                .contains("10 GiB")
        );
    }
}
