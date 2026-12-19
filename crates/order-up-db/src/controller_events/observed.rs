//! Controller-produced `observer = 'gate'` events for GitHub Actions jobs the
//! controller already polls (LAB-255).
//!
//! The controller only *watches* these jobs, so every interval carries
//! [`OBSERVED_PROVIDER`]; Builder and Health use that marker to tell observed CI
//! from managed work (claims and workers this kitchen dispatched). Events reuse
//! the shared decode, allowlist, redaction and projection path, and each one has
//! a deterministic `source_event_id`, so re-polling the same job is idempotent.
//!
//! Nothing here reads or writes `verification_receipts` or `land_queue`.

use serde::Serialize;
use serde_json::{json, Value};
use sqlx::SqliteConnection;

use super::{db_err, decode_event, sha256_hex, AuthorizedBatch, ControllerEvent, SCHEMA_VERSION};

/// `execution_intervals.provider` marking CI the kitchen only observes.
pub const OBSERVED_PROVIDER: &str = "github-actions";

/// Heartbeats are bucketed so a long-running job keeps its interval fresh
/// (inside the 5 minute Builder staleness window) without a row per poll.
const HEARTBEAT_BUCKET_NS: i64 = 120_000_000_000;

/// One Actions job (check run) as the controller saw it on one poll.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ObservedGateJob {
    pub check_run_id: u64,
    pub workflow_run_id: Option<u64>,
    pub run_attempt: Option<u64>,
    /// Check/job name; this is the gate identity.
    pub name: String,
    /// GitHub check status (`queued`, `in_progress`, `completed`, ...).
    pub status: String,
    pub conclusion: Option<String>,
    pub started_at_ns: Option<i64>,
    pub completed_at_ns: Option<i64>,
    /// The job satisfies a named required Actions gate in the repo policy.
    pub required: bool,
}

/// Everything one poll observed for one candidate commit.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ObservedGateBatch {
    pub repo: String,
    pub pr_number: Option<u64>,
    pub head_sha: String,
    pub jobs: Vec<ObservedGateJob>,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize)]
pub struct ObservedAck {
    pub jobs: usize,
    pub recorded: usize,
    /// Events that were already stored by an earlier poll.
    pub already_recorded: usize,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Phase {
    Queued,
    Active,
    Completed,
}

impl ObservedGateJob {
    fn phase(&self) -> Phase {
        match self.status.as_str() {
            "completed" => Phase::Completed,
            "in_progress" => Phase::Active,
            _ => Phase::Queued,
        }
    }

    fn base(&self, repo: &str) -> String {
        format!(
            "gh-job\n{repo}\n{}\n{}\n{}",
            self.workflow_run_id.unwrap_or(0),
            self.run_attempt.unwrap_or(0),
            self.check_run_id
        )
    }
}

fn digest(base: &str) -> String {
    sha256_hex(base.as_bytes())[..40].to_owned()
}

/// Interval id of the job itself (`verify`); the queue wait is `{id}-q`.
pub fn observed_interval_id(repo: &str, job: &ObservedGateJob) -> String {
    format!("gh-{}", digest(&job.base(repo)))
}

fn failure_category(conclusion: &str) -> Option<&'static str> {
    match conclusion {
        "success" | "neutral" | "skipped" => None,
        "cancelled" => Some("cancelled"),
        "timed_out" => Some("timed_out"),
        _ => Some("ci_failed"),
    }
}

struct Planned {
    kind: &'static str,
    suffix: String,
    queue: bool,
    time_ns: i64,
    payload: Value,
}

fn plan(job: &ObservedGateJob, now_ns: i64) -> Vec<Planned> {
    let clamp = |t: i64| t.clamp(1, now_ns.max(1));
    let started = job.started_at_ns.map(clamp);
    let completed = job.completed_at_ns.map(clamp);
    let role = if job.required {
        "required-gate"
    } else {
        "gate"
    };
    let common = |status: &str| {
        let mut p = json!({
            "runtime": "remote",
            "provider": OBSERVED_PROVIDER,
            "role": role,
            "stage": job.name,
            "status": status,
        });
        if let Some(conclusion) = job.conclusion.as_deref().filter(|_| status != "queued") {
            p["end_reason"] = json!(conclusion);
        }
        p
    };
    let bucket = now_ns / HEARTBEAT_BUCKET_NS;
    let mut out = Vec::new();
    match job.phase() {
        Phase::Queued => {
            let mut p = common("queued");
            p["interval_kind"] = json!("queue");
            p["queue_reason"] = json!("github-actions");
            out.push(Planned {
                kind: "start",
                suffix: "q-start".into(),
                queue: true,
                time_ns: started.unwrap_or_else(|| clamp(now_ns)),
                payload: p.clone(),
            });
            out.push(Planned {
                kind: "heartbeat",
                suffix: format!("q-hb-{bucket}"),
                queue: true,
                time_ns: clamp(now_ns),
                payload: p,
            });
        }
        Phase::Active | Phase::Completed => {
            let began = started.or(completed).unwrap_or_else(|| clamp(now_ns));
            let mut q = common("queued");
            q["interval_kind"] = json!("queue");
            out.push(Planned {
                kind: "end",
                suffix: "q-end".into(),
                queue: true,
                time_ns: began,
                payload: q,
            });
            out.push(Planned {
                kind: "start",
                suffix: "start".into(),
                queue: false,
                time_ns: began,
                payload: common("active"),
            });
            if job.phase() == Phase::Active {
                out.push(Planned {
                    kind: "heartbeat",
                    suffix: format!("hb-{bucket}"),
                    queue: false,
                    time_ns: clamp(now_ns),
                    payload: common("active"),
                });
            } else {
                let conclusion = job.conclusion.as_deref().unwrap_or("unknown");
                let mut p = common("active");
                p["end_reason"] = json!(conclusion);
                if let Some(cat) = failure_category(conclusion) {
                    p["failure_category"] = json!(cat);
                }
                out.push(Planned {
                    kind: "end",
                    suffix: "end".into(),
                    queue: false,
                    time_ns: completed.unwrap_or_else(|| clamp(now_ns)).max(began),
                    payload: p,
                });
            }
        }
    }
    out
}

async fn stored(
    conn: &mut SqliteConnection,
    kitchen_id: &str,
    repo: &str,
    run_id: Option<&str>,
    source_event_id: &str,
) -> sqlx::Result<bool> {
    sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM controller_events
         WHERE kitchen_id = ? AND repo = ? AND COALESCE(run_id, '') = COALESCE(?, '')
           AND observer = 'gate' AND source_event_id = ?)",
    )
    .bind(kitchen_id)
    .bind(repo)
    .bind(run_id)
    .bind(source_event_id)
    .fetch_one(conn)
    .await
}

/// Append the events for every job in `batch` that an earlier poll has not
/// already stored, and project them. Safe to call on every poll.
pub(crate) async fn record(
    conn: &mut SqliteConnection,
    batch: &ObservedGateBatch,
    now_ns: i64,
) -> Result<ObservedAck, order_up_core::OrderUpError> {
    let mut ack = ObservedAck {
        jobs: batch.jobs.len(),
        ..Default::default()
    };
    // Databases that predate kitchen identity record nothing.
    let kitchen_id: Option<String> =
        sqlx::query_scalar("SELECT kitchen_id FROM kitchen_identity WHERE id = 1")
            .fetch_optional(&mut *conn)
            .await
            .ok()
            .flatten();
    let Some(kitchen_id) = kitchen_id else {
        return Ok(ack);
    };
    let mut events: Vec<ControllerEvent> = Vec::new();
    for job in &batch.jobs {
        let base = job.base(&batch.repo);
        let id = digest(&base);
        let job_interval = format!("gh-{id}");
        let queue_interval = format!("gh-{id}-q");
        let run_id_str = job.workflow_run_id.map(|r| r.to_string());
        let queue_started = stored(
            conn,
            &kitchen_id,
            &batch.repo,
            run_id_str.as_deref(),
            &format!("gh1-{id}-q-start"),
        )
        .await
        .map_err(db_err)?;
        for step in plan(job, now_ns) {
            // A queue wait only exists if an earlier poll saw the job queued.
            if step.queue && step.suffix == "q-end" && !queue_started {
                continue;
            }
            let source_event_id = format!("gh1-{id}-{}", step.suffix);
            if stored(
                conn,
                &kitchen_id,
                &batch.repo,
                run_id_str.as_deref(),
                &source_event_id,
            )
            .await
            .map_err(db_err)?
            {
                ack.already_recorded += 1;
                continue;
            }
            let raw = json!({
                "schema_version": SCHEMA_VERSION,
                "observer": "gate",
                "kind": step.kind,
                "source_event_id": source_event_id,
                "interval_id": if step.queue { &queue_interval } else { &job_interval },
                "parent_interval_id": step.queue.then_some(&job_interval),
                "kitchen_id": kitchen_id,
                "repo": batch.repo,
                "run_id": job.workflow_run_id.map(|r| r.to_string()),
                "attempt": job.run_attempt,
                "candidate_sha": batch.head_sha,
                "pr_number": batch.pr_number,
                "gate": job.name,
                "source_time_ns": step.time_ns,
                "payload": step.payload,
            });
            // A job whose fields fail validation is skipped, never fatal.
            if let Ok(event) = decode_event(raw) {
                events.push(event);
            }
        }
    }
    let result = AuthorizedBatch::collected(kitchen_id, events)?
        .ingest(conn, now_ns)
        .await?;
    ack.recorded = result.accepted;
    Ok(ack)
}
