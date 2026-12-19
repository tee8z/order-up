//! Train once per request, outside the admission mutex. Only matching redacted
//! commands contribute. Never use the prediction to change a resource limit.
use crate::history::{HISTORY_DIR, format_utc_day};
use serde_json::{Map, Value, json};
use std::{
    collections::HashMap, fs::OpenOptions, io::Read, os::unix::fs::OpenOptionsExt, path::Path,
};

type Fields = Map<String, Value>;

pub(crate) fn annotate(home: &Path, now: f64, project: &str, fields: &mut Fields) {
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
            if let Ok(e) = serde_json::from_slice::<Fields>(line) {
                samples.observe(&e, project, fields);
            }
        }
    }
    samples.apply(fields);
}

#[derive(Default)]
struct Samples {
    open: HashMap<String, Option<f64>>,
    durations: Vec<u64>,
    oom: bool,
}

impl Samples {
    fn observe(&mut self, e: &Fields, project: &str, fields: &Fields) {
        let (Some(owner), Some(at)) = (
            e.get("owner").and_then(Value::as_str),
            e.get("at").and_then(Value::as_f64),
        ) else {
            return;
        };
        match e.get("event").and_then(Value::as_str) {
            Some("queued") => {
                self.open.remove(owner);
                if e.get("project").and_then(Value::as_str) == Some(project)
                    && fields
                        .get("command")
                        .and_then(Value::as_str)
                        .is_some_and(|v| !v.is_empty() && !v.ends_with('…'))
                    && ["command", "lane", "mem_gb", "jobs", "class"]
                        .iter()
                        .all(|k| e.contains_key(*k) && e.get(*k) == fields.get(*k))
                {
                    self.open.insert(owner.to_owned(), None);
                }
            }
            Some("admitted") => {
                if let Some(start) = self.open.get_mut(owner) {
                    *start = Some(at)
                }
            }
            Some("finished") => {
                if let Some(Some(start)) = self.open.remove(owner) {
                    if e.get("oom_killed") == Some(&Value::Bool(true)) {
                        self.oom = true
                    }
                    // Do not learn fast failures as safe execution times.
                    if e.get("exit").and_then(Value::as_i64) != Some(0) || at <= start {
                        self.durations.clear();
                    } else {
                        self.durations.push((at - start).ceil() as u64);
                    }
                }
            }
            Some("error" | "cancelled" | "bumped") => {
                self.open.remove(owner);
            }
            _ => {}
        }
    }
    fn apply(mut self, fields: &mut Fields) {
        if self.oom {
            let mem = fields
                .get("mem_gb")
                .and_then(Value::as_u64)
                .unwrap_or_default();
            let jobs = fields
                .get("jobs")
                .and_then(Value::as_u64)
                .unwrap_or_default();
            // Shared lanes may grow up to the host pool recorded at admission.
            let limit = match fields.get("lane").and_then(Value::as_str) {
                Some("ordinary" | "background") => fields
                    .get("pool_gb")
                    .and_then(Value::as_u64)
                    .unwrap_or(u64::MAX),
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
            fields.insert("memory_advice".into(), json!(advice));
        }
        let len = self.durations.len();
        if len < 5 {
            return;
        }
        let sample = &mut self.durations[len.saturating_sub(30)..];
        sample.sort_unstable();
        for (key, percent) in [("early_secs", 10), ("typical_secs", 50), ("late_secs", 90)] {
            let index = (sample.len() * percent).div_ceil(100) - 1;
            fields.insert(key.into(), json!(sample[index]));
        }
        fields.insert("runtime_samples".into(), json!(sample.len()));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_matching_consecutive_successes_predict_and_oom_advice_never_resizes() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join(HISTORY_DIR);
        std::fs::create_dir_all(&path).unwrap();
        let day = path.join("1970-01-01.jsonl");
        let fields =
            json!({"class":"normal","lane":"ordinary","command":"check","mem_gb":8,"jobs":4});
        let mut lines = String::from("malformed\n");
        for i in 1..=6 {
            let mut q = fields.clone();
            q["project"] = json!(if i == 1 { "other" } else { "repo" });
            q["event"] = json!("queued");
            q["at"] = json!(i * 100);
            q["owner"] = json!("worker");
            for line in [
                q,
                json!({"event":"admitted","owner":"worker","at":i*100+10}),
                json!({"event":"finished","owner":"worker","at":i*100+10+i,"exit":0}),
            ] {
                lines.push_str(&format!("{line}\n"));
            }
        }
        let predict = |data: &str| {
            std::fs::write(&day, data).unwrap();
            let mut f = fields.as_object().unwrap().clone();
            annotate(dir.path(), 900., "repo", &mut f);
            f
        };
        let result = predict(&lines);
        assert_eq!(result["early_secs"], 2);
        assert_eq!(result["typical_secs"], 4);
        assert_eq!(result["late_secs"], 6);
        let mut fail = fields.clone();
        fail["project"] = json!("repo");
        fail["event"] = json!("queued");
        fail["at"] = json!(700);
        fail["owner"] = json!("worker");
        lines.push_str(&format!("{fail}\n"));
        for event in [
            json!({"event":"admitted","owner":"worker","at":710}),
            json!({"event":"finished","owner":"worker","at":750,"exit":137,"oom_killed":true}),
        ] {
            lines.push_str(&format!("{event}\n"));
        }
        let failed = predict(&lines);
        assert!(!failed.contains_key("late_secs"));
        assert!(failed["memory_advice"].as_str().unwrap().contains("10 GiB"));
        assert_eq!(failed["mem_gb"], 8);
    }
}
