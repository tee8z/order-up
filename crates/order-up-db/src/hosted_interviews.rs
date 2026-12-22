//! Direct-only interview capabilities. All state transitions run on the sole writer.
use crate::exit_interviews::{self, Authority, Category, Impact};
use order_up_core::{OrderUpError, Result};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use sqlx::{Row, SqliteConnection};
use uuid::Uuid;

const INPUT: u64 = 4096;
const OUTPUT: u64 = 256;
const BUDGET: u64 = 50000;

pub fn fingerprint(token: &str) -> String {
    format!("{:x}", Sha256::digest(token.as_bytes()))
}

#[derive(Serialize, Deserialize, Clone, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Scope {
    pub kitchen: String,
    pub run: String,
    pub attempt: String,
    pub session: String,
    pub project: String,
}

#[derive(Serialize, Deserialize)]
pub struct Binding {
    pub scope: Scope,
    pub channel_id: String,
    pub thread_root: String,
    pub agent_pubkey: String,
    pub target: String,
    pub repository: String,
    pub forge: String,
    pub round_id: i64,
    pub model: String,
    pub input_price: u64,
    pub output_price: u64,
}

impl Binding {
    fn priced(&self) -> bool {
        self.input_price > 0
            && self.output_price > 0
            && !self.model.is_empty()
            && self.model.len() <= 128
            && self
                .model
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"._-".contains(&b))
            && INPUT
                .checked_mul(self.input_price)
                .and_then(|i| i.checked_add(OUTPUT.checked_mul(self.output_price)?))
                .is_some_and(|n| n <= BUDGET)
    }
}

impl Binding {
    async fn permitted(&self, conn: &mut SqliteConnection, a: &Authority) -> Result<bool> {
        // Recheck at staging, activation, claim/check and submission. The
        // writer may run in a different process from the launch controller.
        Ok(
            std::env::var_os(exit_interviews::LOCAL_LAUNCHER_ENV).is_none()
                && a.permits(&self.target, &self.scope.run)
                && self.forge == a.forge_authority
                && self.repository == a.repository
                && self.assigned(conn).await?,
        )
    }

    async fn assigned(&self, conn: &mut SqliteConnection) -> Result<bool> {
        let Ok(attempt) = self.scope.attempt.parse::<i64>() else {
            return Ok(false);
        };
        if attempt < 1 || attempt.to_string() != self.scope.attempt || !self.priced() {
            return Ok(false);
        }
        // A PR may appear or change after launch. Never accept its fallback
        // identity in place of a missing or different creation-time binding.
        let provenance: Option<(String, String, Option<String>)> = sqlx::query_as(
            "SELECT p.repository,p.forge_authority,r.pr_url FROM runs r
             JOIN run_provenance p ON p.run_id=r.id AND p.target_id=r.target_id
             WHERE r.id=? AND r.target_id=?",
        )
        .bind(&self.scope.run)
        .bind(&self.target)
        .fetch_optional(&mut *conn)
        .await
        .map_err(db)?;
        let Some((repository, forge, url)) = provenance else {
            return Ok(false);
        };
        if repository != self.repository
            || forge != self.forge
            || !exit_interviews::consistent(&repository, &forge, url.as_deref())
        {
            return Ok(false);
        }
        let assignment = crate::controller_events::job_usage::verified_assignment(
            conn,
            &self.scope.run,
            attempt,
            &self.scope.session,
            &self.repository,
            &self.scope.project,
            Some(self.round_id),
        )
        .await?;
        Ok(assignment
            .is_some_and(|(target, _, model)| target == self.target && model == self.model))
    }
}

/// Called inside the already authorized trace snapshot. Expiry bounds the
/// submission, while committed evidence remains readable until withdrawn.
pub(crate) async fn verified_evidence(
    conn: &mut SqliteConnection,
    target: &str,
    run: &str,
    attempt: i64,
    id: &str,
) -> Result<bool> {
    if id.len()!=64 || !sqlx::query_scalar::<_,bool>("SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='view' AND name='hosted_current')")
       .fetch_one(&mut *conn).await.map_err(db)? {return Ok(false)}
    let row: Option<(String, String)> = sqlx::query_as(
        "SELECT h.binding,h.final_turn FROM hosted_current h JOIN exit_interviews e
        ON e.run_id=h.run_id AND e.attempt=h.attempt AND e.session_uuid=h.session
        WHERE h.run_id=? AND h.attempt=? AND e.target_id=? AND h.checked=1
          AND h.result_hash IS NOT NULL AND h.outcome='complete'
          AND json_extract(h.grant_json,'$.turn_ref')=h.final_turn
          AND h.durable AND e.status='complete'",
    )
    .bind(run)
    .bind(attempt)
    .bind(target)
    .fetch_optional(&mut *conn)
    .await
    .map_err(db)?;
    let Some((binding, turn)) = row else {
        return Ok(false);
    };
    let Ok(b) = serde_json::from_str::<Binding>(&binding) else {
        return Ok(false);
    };
    Ok(b.target == target
        && b.scope.run == run
        && b.scope.attempt == attempt.to_string()
        && crate::trace::turn_digest(run, attempt, &turn) == id
        && b.assigned(conn).await?)
}

/// Pre-filter only. The writer checks all authority again before acting.
pub async fn known(pool: &sqlx::SqlitePool, key: &str, now: i64) -> bool {
    sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM hosted_interviews WHERE token_hash=? AND expires>?)",
    )
    .bind(key)
    .bind(now)
    .fetch_one(pool)
    .await
    .unwrap_or(false)
}

pub enum Operation {
    Stop,
    Shutdown,
    Stage(Box<Binding>),
    Confirm(Option<i64>),
    Revoke(i64),
    Ask(Question),
    Submit(Submission),
    Sweep,
}
#[derive(Debug)]
pub enum Reply {
    Skip,
    Pending,
    Accepted,
    Granted(Value),
    Denied,
}

fn db(e: sqlx::Error) -> OrderUpError {
    OrderUpError::Database(e.to_string())
}

pub(crate) async fn apply(
    conn: &mut SqliteConnection,
    key: &str,
    op: Operation,
    now: i64,
) -> Result<Reply> {
    if matches!(op, Operation::Stop | Operation::Shutdown) {
        sqlx::query("UPDATE hosted_interviews SET token_hash=NULL WHERE session=? OR ?")
            .bind(key)
            .bind(matches!(op, Operation::Shutdown))
            .execute(conn)
            .await
            .map_err(db)?;
        return Ok(Reply::Accepted);
    }
    let authority = Authority::current().await;
    // LAB-367: fence all contributing runs here after external work and return
    // Fenced<Reply> through COMMIT. No guard may span a manager or model call.
    execute(conn, key, op, now, authority.as_ref()).await
}

async fn execute(
    conn: &mut SqliteConnection,
    key: &str,
    op: Operation,
    now: i64,
    authority: Option<&Authority>,
) -> Result<Reply> {
    if let Operation::Revoke(round) = op {
        sqlx::query("DELETE FROM hosted_interviews WHERE round_id=?")
            .bind(round)
            .execute(conn)
            .await
            .map_err(db)?;
        return Ok(Reply::Accepted);
    }
    if let Some(a) = authority.filter(|a| !a.withdrawn_runs.is_empty()) {
        // Consent follows immutable provenance, even if the current PR conflicts.
        exit_interviews::forget(conn, a).await?;
        sqlx::query(
            "DELETE FROM hosted_interviews WHERE json_extract(binding,'$.target')=?
             AND json_extract(binding,'$.repository')=?
             AND json_extract(binding,'$.forge')=?
             AND run_id IN (SELECT value FROM json_each(?))",
        )
        .bind(&a.target_id)
        .bind(&a.repository)
        .bind(&a.forge_authority)
        .bind(json!(&a.withdrawn_runs).to_string())
        .execute(&mut *conn)
        .await
        .map_err(db)?;
    }
    if let Operation::Stage(b) = op {
        let Some(a) = authority else {
            return Ok(Reply::Skip);
        };
        if !b.permitted(conn, a).await? {
            return Ok(Reply::Skip);
        }
        let inserted = sqlx::query(
            "INSERT OR IGNORE INTO hosted_interviews
      (run_id,attempt,round_id,session,token_hash,binding,deadline)
      SELECT run_id,attempt,?,?,?, ?,min(CAST(deadline AS INTEGER),?)
      FROM coding_sessions WHERE run_id=? AND attempt=? AND session=? AND deadline>?
        AND NOT EXISTS(SELECT 1 FROM exit_interviews e WHERE e.run_id=coding_sessions.run_id)",
        )
        .bind(b.round_id)
        .bind(&b.scope.session)
        .bind(key)
        .bind(json!(b).to_string())
        .bind(now + 14400)
        .bind(&b.scope.run)
        .bind(&b.scope.attempt)
        .bind(&b.scope.session)
        .bind(now)
        .execute(&mut *conn)
        .await
        .map_err(db)?;
        if inserted.rows_affected() == 0 {
            return Ok(Reply::Skip);
        }
        let valid: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM hosted_current WHERE token_hash=? AND
              ((stage='preparing' AND status='starting' AND agent_id IS NULL)
              OR (stage='coding' AND status='running' AND agent_id IS NOT NULL)))",
        )
        .bind(key)
        .fetch_one(&mut *conn)
        .await
        .map_err(db)?;
        if valid {
            return Ok(Reply::Accepted);
        }
        return revoke(conn, key).await;
    }
    if matches!(op, Operation::Sweep) {
        sqlx::query("DELETE FROM hosted_interviews WHERE result_hash IS NULL AND coalesce(expires,deadline)<=?")
     .bind(now).execute(conn).await.map_err(db)?;
        return Ok(Reply::Skip);
    }
    let Some(row) = sqlx::query(
        "SELECT * FROM hosted_current h WHERE token_hash=? AND deadline>? AND current_deadline>?",
    )
    .bind(key)
    .bind(now)
    .bind(now)
    .fetch_optional(&mut *conn)
    .await
    .map_err(db)?
    else {
        return Ok(Reply::Denied);
    };
    let b: Binding = serde_json::from_str(row.get("binding"))
        .map_err(|_| OrderUpError::InvalidData("invalid hosted binding".into()))?;
    // LAB-367 integration point: require withdrawals::permits(conn, &b.target, &b.scope.run) here and at staging.
    let Some(a) = authority else {
        return revoke(conn, key).await;
    };
    if !b.permitted(conn, a).await? {
        return revoke(conn, key).await;
    };
    if let Operation::Confirm(expiry) = op {
        let Some(end) = expiry.filter(|t| *t > now && *t <= now + 14400) else {
            return revoke(conn, key).await;
        };
        sqlx::query("UPDATE hosted_interviews SET expires=min(deadline,?) WHERE token_hash=? AND expires IS NULL")
    .bind(end).bind(key).execute(conn).await.map_err(db)?;
        return Ok(Reply::Accepted);
    }
    let Some(end) = row.get::<Option<i64>, _>("expires").filter(|t| *t > now) else {
        return Ok(Reply::Denied);
    };
    let stage = row.get::<&str, _>("stage");
    if !matches!(stage, "done" | "merged" | "closed" | "failed") {
        return Ok(if matches!(&op,Operation::Ask(q) if q.claim(&b)) {
            Reply::Pending
        } else {
            Reply::Denied
        });
    }
    if row
        .get::<Option<&str>, _>("agent_id")
        .is_none_or(str::is_empty)
        || !matches!(row.get::<&str, _>("status"), "done" | "failed")
        || !row.get::<bool, _>("durable")
    {
        return Ok(Reply::Skip);
    }
    // Stable per-run bucket, including when the attempt changes.
    let priority =
        stage == "failed" || row.get::<i64, _>("attempt") > 1 || row.get::<bool, _>("tool_errors");
    if Sha256::digest(b.scope.run.as_bytes())[0] >= if priority { 128 } else { 26 } {
        return Ok(Reply::Skip);
    }
    let turn = row.get::<&str, _>("final_turn");
    let grant = row
        .get::<Option<&str>, _>("grant_json")
        .and_then(|s| serde_json::from_str::<Value>(s).ok());
    let stored = row.get::<Option<&str>, _>("result_hash");
    match op {
        Operation::Ask(q) if stored.is_none() && q.matches(&b, turn) => {
            if let Some(g) = grant {
                if !live(&g, turn, now) || q.action != "check" || !q.id_matches(&g) {
                    return Ok(Reply::Skip);
                }
                sqlx::query("UPDATE hosted_interviews SET checked=1 WHERE token_hash=?")
                    .bind(key)
                    .execute(conn)
                    .await
                    .map_err(db)?;
                return Ok(Reply::Granted(g));
            }
            if !q.claim(&b) {
                return Ok(Reply::Denied);
            }
            let expires = end
                .min(now + 50)
                .min(a.valid_until_unix)
                .min(row.get::<f64, _>("current_deadline") as i64);
            // The same run PK excludes a concurrent local fork and retries.
            let claim=sqlx::query("INSERT INTO exit_interviews
                (run_id,target_id,attempt,role,session_uuid,schema_version,evidence_id,status,grant_expires_at)
                VALUES(?,?,?,'implement',?,1,?,'pending',?) ON CONFLICT(run_id) DO NOTHING")
                .bind(&b.scope.run).bind(&b.target).bind(row.get::<i64,_>("attempt")).bind(&b.scope.session)
                .bind(&q.evidence_id).bind(expires).execute(&mut *conn).await.map_err(db)?;
            if claim.rows_affected() != 1 {
                return Ok(Reply::Skip);
            }
            let g = q.grant(&b, expires);
            sqlx::query("UPDATE hosted_interviews SET grant_json=? WHERE token_hash=? AND grant_json IS NULL")
        .bind(g.to_string()).bind(key).execute(conn).await.map_err(db)?;
            Ok(Reply::Granted(g))
        }
        Operation::Submit(s)
            if row.get::<bool, _>("checked")
                && grant
                    .as_ref()
                    .is_some_and(|g| live(g, turn, now) && s.valid(&b, g)) =>
        {
            let report = fingerprint(&json!(s.result).to_string());
            if let Some(previous) = stored {
                return Ok(if previous == report {
                    Reply::Accepted
                } else {
                    Reply::Denied
                });
            }
            if !s.result.persist(conn).await? {
                return Ok(Reply::Denied);
            }
            sqlx::query("UPDATE hosted_interviews SET result_hash=?,outcome=? WHERE token_hash=? AND result_hash IS NULL")
                .bind(report).bind(&s.result.outcome).bind(key).execute(conn).await.map_err(db)?;
            Ok(Reply::Accepted)
        }
        _ => Ok(Reply::Denied),
    }
}

async fn revoke(conn: &mut SqliteConnection, key: &str) -> Result<Reply> {
    // Transient denial burns the credential but cannot erase committed proof.
    sqlx::query("UPDATE hosted_interviews SET token_hash=NULL WHERE token_hash=? AND result_hash IS NOT NULL")
        .bind(key).execute(&mut *conn).await.map_err(db)?;
    sqlx::query("DELETE FROM hosted_interviews WHERE token_hash=? AND result_hash IS NULL")
        .bind(key)
        .execute(conn)
        .await
        .map_err(db)?;
    Ok(Reply::Skip)
}

fn live(g: &Value, turn: &str, now: i64) -> bool {
    g["turn_ref"] == turn && g["expires_at"].as_i64().is_some_and(|t| t > now)
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Question {
    action: String,
    scope: Scope,
    channel_id: String,
    thread_root: String,
    role: String,
    turn_ref: String,
    evidence_id: String,
    request_id: Value,
}

impl Question {
    fn claim(&self, b: &Binding) -> bool {
        self.action == "claim" && self.request_id.is_null() && self.matches(b, &self.turn_ref)
    }
    fn matches(&self, b: &Binding, turn: &str) -> bool {
        self.role == "implement"
            && self.scope == b.scope
            && self.channel_id == b.channel_id
            && self.thread_root == b.thread_root
            && self.turn_ref == turn
            && Uuid::parse_str(turn)
                .is_ok_and(|u| u.get_version_num() == 4 && u.to_string() == turn)
            && self.evidence_id
                == fingerprint(&format!(
                    "buzz-turn-v1:{}:{}:implement:{turn}",
                    b.scope.run, b.scope.attempt
                ))
    }
    fn id_matches(&self, g: &Value) -> bool {
        self.request_id == g["request_id"]
    }
    fn grant(&self, b: &Binding, end: i64) -> Value {
        let mut g = json!(self);
        g["action"] = json!("granted");
        g["request_id"] = json!(Uuid::new_v4());
        g["expires_at"] = json!(end);
        g["model"] = json!(b.model);
        g["max_input_tokens"] = json!(INPUT);
        g["max_output_tokens"] = json!(OUTPUT);
        g["max_cost_microusd"] = json!(BUDGET);
        g["input_microusd_per_token"] = json!(b.input_price);
        g["output_microusd_per_token"] = json!(b.output_price);
        g
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Submission {
    scope: Scope,
    channel_id: String,
    thread_root: String,
    result: Report,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Report {
    kind: String,
    schema_version: u8,
    request_id: String,
    trace_id: String,
    attempt: String,
    role: String,
    turn_ref: String,
    evidence_id: String,
    outcome: String,
    friction: Vec<Note>,
    usage: Option<Usage>,
}
#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Usage {
    input_tokens: Option<u64>,
    output_tokens: Option<u64>,
    cost_microusd: Option<u64>,
}
#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Note {
    category: Category,
    summary: String,
    suggested_fix: String,
    impact: Impact,
}

impl Note {
    fn valid(&self) -> bool {
        self.category.phrases() == (self.summary.as_str(), self.suggested_fix.as_str())
    }
}

impl Report {
    async fn persist(&self, conn: &mut SqliteConnection) -> Result<bool> {
        let (status, notes) = match self.outcome.as_str() {
            "complete" => {
                let answer = exit_interviews::Answer {
                    friction: self
                        .friction
                        .iter()
                        .map(|n| exit_interviews::Note {
                            category: n.category,
                            impact: n.impact,
                        })
                        .collect(),
                };
                ("complete", Some(json!(answer).to_string()))
            }
            "withdrawn" => ("withdrawn", None),
            "timeout" => ("timeout", None),
            "invalid" | "budget_exceeded" => ("invalid", None),
            "denied" => ("skipped", None),
            _ => ("unavailable", None),
        };
        let u = self.usage.as_ref();
        // Hosted results require a live, pending receipt. Only local forks
        // can settle outstanding usage after withdrawal.
        let done = sqlx::query(
            "UPDATE exit_interviews SET status=?,notes=?,input_tokens=?,output_tokens=?,cost_usd=?
             WHERE evidence_id=? AND status='pending' AND awaiting_usage=0",
        )
        .bind(status)
        .bind(notes)
        .bind(u.and_then(|u| u.input_tokens).map(|v| v as u32))
        .bind(u.and_then(|u| u.output_tokens).map(|v| v as u32))
        .bind(
            u.and_then(|u| u.cost_microusd)
                .map(|v| v as f64 / 1_000_000.0),
        )
        .bind(&self.evidence_id)
        .execute(conn)
        .await
        .map_err(db)?;
        Ok(done.rows_affected() == 1)
    }
}

impl Submission {
    fn valid(&self, b: &Binding, g: &Value) -> bool {
        let r = &self.result;
        self.scope == b.scope
            && self.channel_id == b.channel_id
            && self.thread_root == b.thread_root
            && r.kind == "exit_interview"
            && r.schema_version == 1
            && r.trace_id == b.scope.run
            && r.attempt == b.scope.attempt
            && r.role == "implement"
            && g["request_id"] == r.request_id
            && g["turn_ref"] == r.turn_ref
            && g["evidence_id"] == r.evidence_id
            && (r.outcome == "complete"
                || (r.friction.is_empty()
                    && matches!(
                        r.outcome.as_str(),
                        "unsupported"
                            | "unavailable"
                            | "timeout"
                            | "denied"
                            | "withdrawn"
                            | "invalid"
                            | "budget_exceeded"
                    )))
            && r.friction.len() <= 4
            && r.friction.iter().enumerate().all(|(i, n)| {
                n.valid()
                    && !r.friction[..i]
                        .iter()
                        .any(|other| other.category == n.category)
            })
            && r.usage.as_ref().is_none_or(|u| {
                u.input_tokens.unwrap_or_default() <= INPUT
                    && u.output_tokens.unwrap_or_default() <= OUTPUT
                    && u.cost_microusd.unwrap_or_default() <= BUDGET
            })
    }
}
