//! Advisory, run-scoped friction. Only category and impact codes are stored.
//! The authority lives outside the restorable runs database.
use order_up_core::scorers::resolve_run_scoped_identity;
use order_up_core::{OrderUpError, Result};
use serde::{Deserialize, Serialize};
use sqlx::{SqliteConnection, SqlitePool};
use std::path::Path;
use tokio_stream::StreamExt;
use uuid::Uuid;

/// Presence reserves interview dispatch for the local launcher, even when
/// its path is invalid. Never fall back to hosted dispatch on misconfiguration.
pub const LOCAL_LAUNCHER_ENV: &str = "ORDER_UP_EXIT_LAUNCHER";

// Serde's derived struct visitors also accept positional arrays. Forward only
// maps, retaining the original entries so duplicate keys still fail.
macro_rules! object_only {
    ($ty:ident) => {
        impl<'de> Deserialize<'de> for $ty {
            fn deserialize<D: serde::Deserializer<'de>>(
                d: D,
            ) -> std::result::Result<Self, D::Error> {
                struct Object;
                impl<'de> serde::de::Visitor<'de> for Object {
                    type Value = $ty;
                    fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                        f.write_str("an object")
                    }
                    fn visit_map<M: serde::de::MapAccess<'de>>(
                        self,
                        map: M,
                    ) -> std::result::Result<$ty, M::Error> {
                        $ty::deserialize(serde::de::value::MapAccessDeserializer::new(map))
                    }
                }
                d.deserialize_map(Object)
            }
        }
    };
}
object_only!(Authority);
object_only!(Answer);
object_only!(Note);

#[derive(Clone, Deserialize)]
#[serde(remote = "Self", deny_unknown_fields)]
pub struct Authority {
    pub repository: String,
    pub forge_authority: String,
    pub target_id: String,
    pub(crate) valid_until_unix: i64,
    pub withdrawn_runs: Vec<String>,
}

#[cfg(test)]
tokio::task_local! {
    static TEST_AUTHORITY_PATH: std::path::PathBuf;
}

impl Authority {
    pub async fn current() -> Option<Self> {
        #[cfg(test)]
        let path = TEST_AUTHORITY_PATH.try_with(Clone::clone).ok()?;
        #[cfg(not(test))]
        let path = std::env::var_os("ORDER_UP_EXIT_AUTHORITY")?;
        tokio::time::timeout(
            std::time::Duration::from_millis(250),
            Self::read(Path::new(&path)),
        )
        .await
        .ok()
        .flatten()
    }

    async fn read(path: &Path) -> Option<Self> {
        if !path.is_absolute() {
            return None;
        }
        let meta = tokio::fs::symlink_metadata(path).await.ok()?;
        if !meta.is_file() || meta.len() > 262144 {
            return None;
        }
        let bytes = tokio::fs::read(path).await.ok()?;
        if bytes.len() > 262144 {
            return None;
        }
        let authority: Self = serde_json::from_slice(&bytes).ok()?;
        let now = time::OffsetDateTime::now_utc().unix_timestamp();
        (!authority.target_id.trim().is_empty()
            && !authority.repository.trim().is_empty()
            && !authority.forge_authority.trim().is_empty()
            && authority.valid_until_unix > now
            && authority.valid_until_unix <= now + 86400)
            .then_some(authority)
    }

    pub fn permits(&self, target: &str, run: &str) -> bool {
        self.target_id == target
            && !run.is_empty()
            && self.valid_until_unix > time::OffsetDateTime::now_utc().unix_timestamp()
            && !self.withdrawn_runs.iter().any(|id| id == run)
    }
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case", try_from = "String")]
pub enum Category {
    Setup,
    ToolError,
    UnclearTask,
    Verification,
    Review,
    Waiting,
}
impl TryFrom<String> for Category {
    type Error = &'static str;
    fn try_from(value: String) -> std::result::Result<Self, Self::Error> {
        match value.as_str() {
            "setup" => Ok(Self::Setup),
            "tool_error" => Ok(Self::ToolError),
            "unclear_task" => Ok(Self::UnclearTask),
            "verification" => Ok(Self::Verification),
            "review" => Ok(Self::Review),
            "waiting" => Ok(Self::Waiting),
            _ => Err("invalid interview code"),
        }
    }
}

impl Category {
    /// Fixed v1 dictionary shared with hosted interviews. Only these phrases
    /// can reach the trace, even if an older database contains free text.
    pub(crate) fn phrases(self) -> (&'static str, &'static str) {
        match self {
            Self::Setup => (
                "setup required extra work",
                "prepare the workspace before starting",
            ),
            Self::ToolError => (
                "a tool call failed",
                "check tool availability before starting",
            ),
            Self::UnclearTask => (
                "task details needed clarification",
                "specify the expected result",
            ),
            Self::Verification => (
                "verification encountered a problem",
                "check test requirements before starting",
            ),
            Self::Review => (
                "review required extra work",
                "clarify review requirements before starting",
            ),
            Self::Waiting => (
                "progress stalled while waiting",
                "check dependencies before starting",
            ),
        }
    }
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case", try_from = "String")]
pub enum Impact {
    Low,
    Medium,
    High,
}
impl TryFrom<String> for Impact {
    type Error = &'static str;
    fn try_from(value: String) -> std::result::Result<Self, Self::Error> {
        match value.as_str() {
            "low" => Ok(Self::Low),
            "medium" => Ok(Self::Medium),
            "high" => Ok(Self::High),
            _ => Err("invalid interview code"),
        }
    }
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(remote = "Self", deny_unknown_fields)]
pub struct Note {
    pub category: Category,
    pub impact: Impact,
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(remote = "Self", deny_unknown_fields)]
pub struct Answer {
    pub friction: Vec<Note>,
}

impl Answer {
    pub fn valid(&self) -> bool {
        self.friction.len() <= 4
            && self.friction.iter().enumerate().all(|(i, item)| {
                !self.friction[..i]
                    .iter()
                    .any(|other| other.category == item.category)
            })
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct FrictionItem {
    pub trace_id: String,
    pub attempt: i64,
    pub role: String,
    pub evidence_id: String,
    pub schema_version: i64,
    pub category: Category,
    pub summary: &'static str,
    pub suggested_fix: &'static str,
    pub impact: Impact,
}

fn db_err(e: sqlx::Error) -> OrderUpError {
    OrderUpError::Database(e.to_string())
}

/// Caller authorizes the trace first. Read the external denylist last, even
/// when SQLite is serving an older snapshot. Never return raw worker text.
pub async fn trace_friction_sql(
    conn: &mut SqliteConnection,
    target_id: &str,
    run_id: &str,
    attempt: i64,
    role: &str,
) -> Result<Vec<FrictionItem>> {
    if role != "implement" || attempt < 1 {
        return Ok(Vec::new());
    }
    let row = stored(conn, target_id, run_id, attempt).await?;
    if row.is_none() {
        return Ok(Vec::new());
    }
    // LAB-367: require withdrawals::permits(conn, target_id, run_id) here,
    // in addition to the interview authority and after trace authorization.
    Ok(project(
        row,
        Authority::current().await.as_ref(),
        target_id,
        run_id,
    ))
}

type Stored = (i64, String, String, String, String, Option<String>);
async fn stored(
    conn: &mut SqliteConnection,
    target: &str,
    run: &str,
    attempt: i64,
) -> Result<Option<Stored>> {
    let exists: bool = sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='exit_interviews')",
    )
    .fetch_one(&mut *conn)
    .await
    .map_err(db_err)?;
    if !exists {
        return Ok(None);
    }
    let row: Option<Stored> = sqlx::query_as(
        "SELECT e.attempt,e.evidence_id,e.notes,p.repository,p.forge_authority,r.pr_url FROM exit_interviews e
        JOIN run_provenance p ON p.run_id=e.run_id AND p.target_id=e.target_id
        JOIN runs r ON r.id=e.run_id AND r.target_id=e.target_id
        WHERE e.run_id=? AND e.target_id=? AND e.attempt=? AND e.status='complete'
        AND e.schema_version=1 AND e.role='implement' AND length(e.notes)<=512 LIMIT 1",
    )
    .bind(run)
    .bind(target)
    .bind(attempt)
    .fetch_optional(&mut *conn)
    .await
    .map_err(db_err)?;
    let row = row.filter(|(_, _, _, repo, forge, url)| consistent(repo, forge, url.as_deref()));
    if let Some((_, id, ..)) = &row {
        if !local_evidence(id)
            && !crate::hosted_interviews::verified_evidence(conn, target, run, attempt, id).await?
        {
            return Ok(None);
        }
    }
    Ok(row)
}

fn local_evidence(id: &str) -> bool {
    Uuid::parse_str(id).is_ok_and(|u| u.get_version_num() == 4 && u.to_string() == id)
}

fn project(
    row: Option<Stored>,
    authority: Option<&Authority>,
    target: &str,
    run: &str,
) -> Vec<FrictionItem> {
    let Some((attempt, evidence_id, notes, repo, forge, _)) = row else {
        return vec![];
    };
    if !authority.is_some_and(|a| {
        a.permits(target, run) && a.repository == repo && a.forge_authority == forge
    }) {
        return vec![];
    }
    let Ok(answer) = serde_json::from_str::<Answer>(&notes) else {
        return vec![];
    };
    if !answer.valid() {
        return vec![];
    }
    answer
        .friction
        .into_iter()
        .map(|note| FrictionItem {
            trace_id: run.to_owned(),
            attempt,
            role: "implement".into(),
            evidence_id: evidence_id.clone(),
            schema_version: 1,
            category: note.category,
            summary: note.category.phrases().0,
            suggested_fix: note.category.phrases().1,
            impact: note.impact,
        })
        .collect()
}

#[derive(Debug, Clone, sqlx::FromRow)]
pub struct Candidate {
    pub repository: String,
    pub forge_authority: String,
    pub target_id: String,
    pub run_id: String,
    pub attempt: i64,
    pub session_uuid: String,
    pub agent_id: String,
    pub priority: bool,
}

pub(crate) fn consistent(repo: &str, forge: &str, url: Option<&str>) -> bool {
    let provenance = (repo.to_owned(), forge.to_owned());
    !forge.trim().is_empty()
        && resolve_run_scoped_identity(Some(&provenance), url)
            .is_some_and(|(r, f)| r.eq_ignore_ascii_case(repo) && f.eq_ignore_ascii_case(forge))
}

pub async fn candidate(
    pool: &SqlitePool,
    authority: &Authority,
    since: &str,
) -> Result<Option<Candidate>> {
    use sqlx::{FromRow, Row};
    // Check the primary URL before choosing the first candidate. A newer
    // ambiguous run must not starve an older authorized run.
    let mut rows = sqlx::query(
        "SELECT r.pr_url,p.repository,p.forge_authority,r.target_id,r.id AS run_id,r.attempt,s.session_uuid,s.agent_id,
        (r.attempt>1 OR r.stage='failed' OR EXISTS(
          SELECT 1 FROM session_usage u WHERE u.run_id=r.id AND u.target_id=r.target_id
          AND u.tool_errors>0)) AS priority
        FROM runs r JOIN run_provenance p ON p.run_id=r.id AND p.target_id=r.target_id
        JOIN run_worker_sessions s ON s.run_id=r.id AND s.attempt=r.attempt
        WHERE r.target_id=? AND p.repository=? AND p.forge_authority=? AND r.updated>=? AND r.stage IN ('done','merged','failed','closed')
        AND r.cancel=0 AND s.role='implement' AND s.provider='claude' AND s.agent_id IS NOT NULL AND s.status IN ('done','failed')
        AND NOT EXISTS(SELECT 1 FROM exit_interviews e WHERE e.run_id=r.id)
        ORDER BY r.updated DESC,r.id,s.finished DESC,s.session_uuid",
    )
    .bind(&authority.target_id)
    .bind(&authority.repository)
    .bind(&authority.forge_authority)
    .bind(since)
    .fetch(pool);
    while let Some(row) = rows.try_next().await.map_err(db_err)? {
        let c = Candidate::from_row(&row).map_err(db_err)?;
        let url: Option<String> = row.try_get("pr_url").map_err(db_err)?;
        if authority.permits(&c.target_id, &c.run_id)
            && consistent(&c.repository, &c.forge_authority, url.as_deref())
        {
            return Ok(Some(c));
        }
    }
    Ok(None)
}

pub(crate) async fn claim(
    conn: &mut SqliteConnection,
    c: &Candidate,
    sampled: bool,
) -> Result<Option<String>> {
    let url: Option<Option<String>> =
        sqlx::query_scalar("SELECT pr_url FROM runs WHERE id=? AND target_id=?")
            .bind(&c.run_id)
            .bind(&c.target_id)
            .fetch_optional(&mut *conn)
            .await
            .map_err(db_err)?;
    if !consistent(&c.repository, &c.forge_authority, url.flatten().as_deref()) {
        return Ok(None);
    }
    let evidence = Uuid::new_v4().to_string();
    let result = sqlx::query("INSERT INTO exit_interviews
        (run_id,target_id,attempt,role,session_uuid,schema_version,evidence_id,status,grant_expires_at)
        SELECT r.id,r.target_id,s.attempt,s.role,s.session_uuid,1,?,?,unixepoch()+60
        FROM runs r JOIN run_provenance p ON p.run_id=r.id AND p.target_id=r.target_id
        JOIN run_worker_sessions s ON s.run_id=r.id AND s.attempt=r.attempt
        WHERE r.id=? AND r.target_id=? AND r.attempt=? AND r.stage IN ('done','merged','failed','closed')
        AND r.cancel=0 AND p.repository=? AND p.forge_authority=? AND s.provider='claude' AND s.role='implement' AND s.session_uuid=? AND s.agent_id=? AND s.status IN ('done','failed')
        ON CONFLICT(run_id) DO NOTHING")
        .bind(&evidence).bind(if sampled {"pending"} else {"skipped"}).bind(&c.run_id).bind(&c.target_id)
        .bind(c.attempt).bind(&c.repository).bind(&c.forge_authority).bind(&c.session_uuid).bind(&c.agent_id).execute(conn).await.map_err(db_err)?;
    Ok((sampled && result.rows_affected() == 1).then_some(evidence))
}

#[derive(Debug)]
pub enum Outcome {
    Complete(Answer),
    Invalid,
    Timeout,
    Unavailable,
    Skipped,
    Withdrawn,
}

#[derive(Debug)]
pub struct Report {
    pub outcome: Outcome,
    pub tokens: Option<(u32, u32)>,
    pub cost_usd: Option<f64>,
}

pub async fn dispatch_expiry(
    conn: &mut SqliteConnection,
    evidence: &str,
    c: &Candidate,
) -> Result<Option<i64>> {
    if !local_evidence(evidence) {
        return Ok(None);
    }
    let row: Option<(i64, Option<String>)> = sqlx::query_as(
        "SELECT e.grant_expires_at,r.pr_url FROM exit_interviews e
         JOIN runs r ON r.id=e.run_id AND r.target_id=e.target_id AND r.attempt=e.attempt
         JOIN run_provenance p ON p.run_id=r.id AND p.target_id=r.target_id
         JOIN run_worker_sessions s ON s.run_id=e.run_id AND s.attempt=e.attempt AND s.role=e.role
           AND s.session_uuid=e.session_uuid
         WHERE e.evidence_id=? AND e.status='pending' AND e.grant_expires_at>unixepoch()
           AND r.id=? AND r.target_id=? AND r.attempt=? AND p.repository=? AND p.forge_authority=?
           AND s.session_uuid=? AND s.agent_id=? AND s.provider='claude' AND s.role='implement'
           AND r.cancel=0 AND r.stage IN ('done','merged','failed','closed')
           AND s.status IN ('done','failed')",
    )
    .bind(evidence)
    .bind(&c.run_id)
    .bind(&c.target_id)
    .bind(c.attempt)
    .bind(&c.repository)
    .bind(&c.forge_authority)
    .bind(&c.session_uuid)
    .bind(&c.agent_id)
    .fetch_optional(conn)
    .await
    .map_err(db_err)?;
    Ok(row
        .filter(|(_, url)| consistent(&c.repository, &c.forge_authority, url.as_deref()))
        .map(|(expiry, _)| expiry))
}

/// Called inside the local sole-writer transaction, after any queue delay.
pub(crate) async fn finish(
    conn: &mut SqliteConnection,
    evidence: &str,
    c: &Candidate,
    mut report: Report,
) -> Result<()> {
    if !Authority::current().await.is_some_and(|a| {
        a.repository == c.repository
            && a.forge_authority == c.forge_authority
            && a.permits(&c.target_id, &c.run_id)
    }) {
        report.outcome = Outcome::Withdrawn;
    }
    finish_local_report(conn, evidence, c, report).await
}

async fn finish_local_report(
    conn: &mut SqliteConnection,
    evidence: &str,
    c: &Candidate,
    report: Report,
) -> Result<()> {
    if !local_evidence(evidence) {
        return Err(OrderUpError::InvalidData(
            "invalid local interview id".into(),
        ));
    }
    // LAB-367: acquire withdrawals::fence here before publication, holding
    // the guard through sole-writer commit. Suppress notes on denial.
    let current = dispatch_expiry(conn, evidence, c).await?.is_some();
    let (status, notes) = match report.outcome {
        Outcome::Complete(_) if !current => ("skipped", None),
        Outcome::Complete(answer) if answer.valid() => (
            "complete",
            Some(
                serde_json::to_string(&answer)
                    .map_err(|_| OrderUpError::InvalidData("invalid exit answer".into()))?,
            ),
        ),
        Outcome::Complete(_) | Outcome::Invalid => ("invalid", None),
        Outcome::Timeout => ("timeout", None),
        Outcome::Unavailable => ("unavailable", None),
        Outcome::Skipped => ("skipped", None),
        Outcome::Withdrawn => ("withdrawn", None),
    };
    // Consume the completion once even when all of its usage fields are null.
    let done = sqlx::query(
        "UPDATE exit_interviews SET
         status=CASE WHEN status='withdrawn' THEN status ELSE ? END,
         notes=CASE WHEN status='withdrawn' THEN NULL ELSE ? END,
         input_tokens=?,output_tokens=?,cost_usd=?,awaiting_usage=0
         WHERE evidence_id=? AND (status='pending' OR awaiting_usage=1)",
    )
    .bind(status)
    .bind(notes)
    .bind(report.tokens.map(|t| t.0))
    .bind(report.tokens.map(|t| t.1))
    .bind(report.cost_usd)
    .bind(evidence)
    .execute(conn)
    .await
    .map_err(db_err)?;
    if done.rows_affected() != 1 {
        return Err(OrderUpError::InvalidData(
            "no outstanding exit interview".into(),
        ));
    }
    Ok(())
}

pub(crate) async fn forget(conn: &mut SqliteConnection, authority: &Authority) -> Result<()> {
    let ids = serde_json::to_string(&authority.withdrawn_runs)
        .map_err(|_| OrderUpError::InvalidData("withdrawal list".into()))?;
    sqlx::query(
        "UPDATE exit_interviews SET awaiting_usage=(status='pending' AND length(evidence_id)=36),status='withdrawn',notes=NULL
        WHERE target_id=? AND run_id IN (SELECT value FROM json_each(?)) AND status!='withdrawn'
        AND EXISTS (SELECT 1 FROM run_provenance p WHERE p.run_id=exit_interviews.run_id
        AND p.target_id=exit_interviews.target_id AND p.repository=? AND p.forge_authority=?)",
    )
    .bind(&authority.target_id)
    .bind(ids)
    .bind(&authority.repository)
    .bind(&authority.forge_authority)
    .execute(conn)
    .await
    .map_err(db_err)?;
    Ok(())
}

impl Serialize for Answer {
    fn serialize<S: serde::Serializer>(&self, s: S) -> std::result::Result<S::Ok, S::Error> {
        Self::serialize(self, s)
    }
}

impl Serialize for Note {
    fn serialize<S: serde::Serializer>(&self, s: S) -> std::result::Result<S::Ok, S::Error> {
        Self::serialize(self, s)
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    use sqlx::sqlite::SqlitePoolOptions;

    fn authority(target: &str) -> Authority {
        Authority {
            repository: "acme/app".into(),
            forge_authority: "github.com".into(),
            target_id: target.into(),
            valid_until_unix: time::OffsetDateTime::now_utc().unix_timestamp() + 120,
            withdrawn_runs: vec![],
        }
    }
    fn withdrawn() -> Authority {
        Authority {
            withdrawn_runs: vec!["r".into()],
            ..authority("alpha")
        }
    }

    async fn fixture() -> SqlitePool {
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect("sqlite::memory:")
            .await
            .unwrap();
        crate::MIGRATOR.run(&pool).await.unwrap();
        sqlx::query("INSERT INTO runs (id,target_id,issue_id,identifier,title,instructions,fingerprint,stage,created,updated)
            VALUES ('r','alpha',1,'A','title','','','done','2026','2026')")
            .execute(&pool).await.unwrap();
        sqlx::query(
            "INSERT INTO run_provenance VALUES ('r','alpha','acme/app','github.com','2026')",
        )
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query("INSERT INTO run_worker_sessions (run_id,attempt,role,session_uuid,agent_id,status,started,finished,provider)
            VALUES ('r',1,'implement','session','agent','done','2026','2026','claude')")
            .execute(&pool).await.unwrap();
        pool
    }

    fn report() -> Report {
        Report {
            outcome: Outcome::Complete(Answer {
                friction: vec![Note {
                    category: Category::ToolError,
                    impact: Impact::High,
                }],
            }),
            tokens: Some((120, 20)),
            cost_usd: Some(0.12),
        }
    }

    #[tokio::test]
    async fn terminal_only_and_claim_rechecks_session() {
        let pool = fixture().await;
        let c = candidate(&pool, &authority("alpha"), "2025")
            .await
            .unwrap()
            .unwrap();
        assert!(!c.priority);
        assert!(candidate(&pool, &authority("beta"), "2025")
            .await
            .unwrap()
            .is_none());
        for stage in ["needs_you", "interrupted", "coding", "pr_open", "cancelled"] {
            sqlx::query("UPDATE runs SET stage=?")
                .bind(stage)
                .execute(&pool)
                .await
                .unwrap();
            assert!(candidate(&pool, &authority("alpha"), "2025")
                .await
                .unwrap()
                .is_none());
            assert!(claim(&mut pool.acquire().await.unwrap(), &c, true)
                .await
                .unwrap()
                .is_none());
        }
        sqlx::query("UPDATE runs SET stage='failed'")
            .execute(&pool)
            .await
            .unwrap();
        assert!(
            candidate(&pool, &authority("alpha"), "2025")
                .await
                .unwrap()
                .unwrap()
                .priority
        );
        sqlx::query("UPDATE run_worker_sessions SET status='needs_input'")
            .execute(&pool)
            .await
            .unwrap();
        assert!(candidate(&pool, &authority("alpha"), "2025")
            .await
            .unwrap()
            .is_none());
        assert!(claim(&mut pool.acquire().await.unwrap(), &c, true)
            .await
            .unwrap()
            .is_none());
    }

    #[tokio::test]
    async fn one_claim_per_run_scoped_projection_and_separate_usage() {
        let pool = fixture().await;
        let c = candidate(&pool, &authority("alpha"), "2025")
            .await
            .unwrap()
            .unwrap();
        let mut conn = pool.acquire().await.unwrap();
        let id = claim(&mut conn, &c, true).await.unwrap().unwrap();
        assert!(claim(&mut conn, &c, true).await.unwrap().is_none());
        finish_local_report(&mut conn, &id, &c, report())
            .await
            .unwrap();
        let usage:(i64,i64,f64,i64)=sqlx::query_as("SELECT input_tokens,output_tokens,cost_usd,(SELECT count(*) FROM session_usage) FROM exit_interviews").fetch_one(&mut *conn).await.unwrap();
        assert_eq!(usage, (120, 20, 0.12, 0));
        let row = stored(&mut conn, "alpha", "r", 1).await.unwrap();
        assert!(stored(&mut conn, "beta", "r", 1).await.unwrap().is_none());
        assert!(project(row.clone(), None, "alpha", "r").is_empty());
        let mut auth = Authority {
            repository: "acme/app".into(),
            forge_authority: "github.com".into(),
            target_id: "alpha".into(),
            valid_until_unix: time::OffsetDateTime::now_utc().unix_timestamp() + 60,
            withdrawn_runs: vec![],
        };
        let items = project(row.clone(), Some(&auth), "alpha", "r");
        assert_eq!(items.len(), 1);
        assert_eq!(items[0].trace_id, "r");
        assert_eq!(items[0].evidence_id, id);
        assert_eq!(items[0].category, Category::ToolError);
        assert_eq!(items[0].summary, "a tool call failed");
        assert_eq!(
            items[0].suggested_fix,
            "check tool availability before starting"
        );
        assert_eq!(
            row.as_ref().unwrap().2,
            r#"{"friction":[{"category":"tool_error","impact":"high"}]}"#
        );
        assert!(!serde_json::to_string(&items).unwrap().contains("session"));
        auth.repository = "other/repo".into();
        assert!(project(row.clone(), Some(&auth), "alpha", "r").is_empty());
        auth.repository = "acme/app".into();
        auth.withdrawn_runs.push("r".into());
        assert!(project(row.clone(), Some(&auth), "alpha", "r").is_empty());
        forget(
            &mut conn,
            &Authority {
                target_id: "beta".into(),
                ..auth.clone()
            },
        )
        .await
        .unwrap();
        assert!(stored(&mut conn, "alpha", "r", 1).await.unwrap().is_some());
        forget(&mut conn, &auth).await.unwrap();
        assert!(finish_local_report(&mut conn, &id, &c, report())
            .await
            .is_err());
        assert!(stored(&mut conn, "alpha", "r", 1).await.unwrap().is_none());
        assert!(project(row, Some(&auth), "alpha", "r").is_empty());
    }

    #[tokio::test]
    async fn only_unused_interview_schema_can_be_reversed() {
        let pool = fixture().await;
        let c = candidate(&pool, &authority("alpha"), "2025")
            .await
            .unwrap()
            .unwrap();
        let mut conn = pool.acquire().await.unwrap();
        let version = crate::MIGRATOR
            .iter()
            .find(|m| m.description == "compatible exit interviews")
            .unwrap()
            .version;
        crate::MIGRATOR.undo(&mut *conn, version - 1).await.unwrap();
        assert!(stored(&mut conn, "alpha", "r", 1).await.unwrap().is_none());
        assert!(trace_friction_sql(&mut conn, "alpha", "r", 1, "implement")
            .await
            .unwrap()
            .is_empty());
        crate::MIGRATOR.run(&mut *conn).await.unwrap();
        let id = claim(&mut conn, &c, true).await.unwrap().unwrap();
        for stage in ["pending", "complete", "withdrawn"] {
            match stage {
                "complete" => finish_local_report(&mut conn, &id, &c, report())
                    .await
                    .unwrap(),
                "withdrawn" => forget(&mut conn, &withdrawn()).await.unwrap(),
                _ => {}
            }
            assert!(crate::MIGRATOR.undo(&mut *conn, version - 1).await.is_err());
            crate::MIGRATOR.run(&mut *conn).await.unwrap();
            assert!(claim(&mut conn, &c, true).await.unwrap().is_none());
            let status: String = sqlx::query_scalar("SELECT status FROM exit_interviews")
                .fetch_one(&mut *conn)
                .await
                .unwrap();
            assert_eq!(status, stage);
        }
    }

    #[tokio::test]
    async fn authority_rechecked_for_stale_snapshot_and_unknown_state() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("authority.json");
        let pool = fixture().await;
        let c = candidate(&pool, &authority("alpha"), "2025")
            .await
            .unwrap()
            .unwrap();
        let mut conn = pool.acquire().await.unwrap();
        let id = claim(&mut conn, &c, true).await.unwrap().unwrap();
        finish_local_report(&mut conn, &id, &c, report())
            .await
            .unwrap();
        let snapshot = stored(&mut conn, "alpha", "r", 1).await.unwrap();
        let now = time::OffsetDateTime::now_utc().unix_timestamp();
        let publish = |expiry: i64, withdrawn: Vec<&str>| {
            let data = serde_json::json!({"repository":"acme/app","forge_authority":"github.com",
                "target_id":"alpha","valid_until_unix":expiry,"withdrawn_runs":withdrawn});
            std::fs::write(&path, data.to_string()).unwrap();
        };
        let recall = |authority: Option<Authority>| {
            project(snapshot.clone(), authority.as_ref(), "alpha", "r")
        };
        assert!(recall(Authority::read(&path).await).is_empty());
        publish(now + 120, vec!["other"]);
        assert_eq!(recall(Authority::read(&path).await).len(), 1);
        publish(now + 120, vec!["r"]);
        assert!(recall(Authority::read(&path).await).is_empty());
        publish(now - 1, vec![]);
        assert!(recall(Authority::read(&path).await).is_empty());
        std::fs::write(&path, "{}").unwrap();
        assert!(recall(Authority::read(&path).await).is_empty());
    }

    #[tokio::test]
    async fn tool_errors_raise_priority_and_skips_survive_retries() {
        let pool = fixture().await;
        sqlx::query(
            "INSERT INTO session_usage
            (id,target_id,run_id,attempt,role,provider,model,tool_errors,created_at)
            VALUES ('usage','alpha','r',1,'implement','claude','test',1,'2026')",
        )
        .execute(&pool)
        .await
        .unwrap();
        let c = candidate(&pool, &authority("alpha"), "2025")
            .await
            .unwrap()
            .unwrap();
        assert!(c.priority);
        assert!(claim(&mut pool.acquire().await.unwrap(), &c, false)
            .await
            .unwrap()
            .is_none());
        sqlx::query("UPDATE runs SET attempt=2")
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query("UPDATE run_worker_sessions SET attempt=2")
            .execute(&pool)
            .await
            .unwrap();
        assert!(candidate(&pool, &authority("alpha"), "2025")
            .await
            .unwrap()
            .is_none());
        let status: String = sqlx::query_scalar("SELECT status FROM exit_interviews")
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(status, "skipped");
    }

    #[tokio::test]
    async fn expired_grant_discards_notes_but_preserves_spend() {
        let pool = fixture().await;
        let c = candidate(&pool, &authority("alpha"), "2025")
            .await
            .unwrap()
            .unwrap();
        let mut conn = pool.acquire().await.unwrap();
        let id = claim(&mut conn, &c, true).await.unwrap().unwrap();
        sqlx::query("UPDATE exit_interviews SET grant_expires_at=unixepoch()")
            .execute(&mut *conn)
            .await
            .unwrap();
        finish_local_report(&mut conn, &id, &c, report())
            .await
            .unwrap();
        let row: (String, Option<String>, f64) =
            sqlx::query_as("SELECT status,notes,cost_usd FROM exit_interviews")
                .fetch_one(&mut *conn)
                .await
                .unwrap();
        assert_eq!(row, ("skipped".into(), None, 0.12));
    }

    #[tokio::test]
    async fn trace_requires_authorized_grade_attempt_role_and_closed_codes() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("authority.json");
        let auth = serde_json::json!({"repository":"acme/app","forge_authority":"github.com",
            "target_id":"alpha","valid_until_unix":time::OffsetDateTime::now_utc().unix_timestamp()+120,
            "withdrawn_runs":[]});
        std::fs::write(&path, auth.to_string()).unwrap();
        let pool = fixture().await;
        let c = candidate(&pool, &authority("alpha"), "2025")
            .await
            .unwrap()
            .unwrap();
        let mut conn = pool.acquire().await.unwrap();
        let id = claim(&mut conn, &c, true).await.unwrap().unwrap();
        finish_local_report(&mut conn, &id, &c, report())
            .await
            .unwrap();
        sqlx::raw_sql("UPDATE runs SET attempt=2;
            INSERT INTO post_run_quality_scores (
                id,target_id,repository,forge_authority,run_id,attempt,role,source_event,
                scorer_id,scorer_version,status,passing_score,passed,evidence_state,run_stage,created_at)
            VALUES ('grade','alpha','acme/app','github.com','r',1,'implement',
                'terminal:done','efficiency','v1','scored',0.7,1,'partial','done','2026-12-17T12:00:00Z');")
            .execute(&mut *conn).await.unwrap();
        let scope = crate::trace::TraceScope {
            target_id: "alpha",
            repository: "acme/app",
            forge_authority: "github.com",
            run_id: "r",
            score_id: "grade",
        };
        let read = async |conn: &mut SqliteConnection| {
            let trace = TEST_AUTHORITY_PATH
                .scope(path.clone(), crate::trace::read_trace_sql(conn, &scope))
                .await
                .unwrap()
                .unwrap();
            serde_json::to_value(trace).unwrap()["friction"].clone()
        };
        let visible = read(&mut conn).await;
        assert_eq!(visible[0]["summary"], "a tool call failed");
        assert_eq!(visible[0]["evidence_id"], id);
        let empty = serde_json::json!([]);
        for (attempt, role) in [(2, "implement"), (1, "review"), (1, "advisor")] {
            sqlx::query("UPDATE post_run_quality_scores SET attempt=?, role=?")
                .bind(attempt)
                .bind(role)
                .execute(&mut *conn)
                .await
                .unwrap();
            assert_eq!(read(&mut conn).await, empty);
        }
        sqlx::query("UPDATE post_run_quality_scores SET attempt=1, role='implement'")
            .execute(&mut *conn)
            .await
            .unwrap();
        let mut revoked = auth.clone();
        revoked["withdrawn_runs"] = serde_json::json!(["r"]);
        std::fs::write(&path, revoked.to_string()).unwrap();
        assert_eq!(read(&mut conn).await, empty);
        std::fs::write(&path, auth.to_string()).unwrap();
        sqlx::query("UPDATE exit_interviews SET notes=?")
            .bind(r#"{"friction":[{"category":"tool_error","impact":"low","summary":"alice met bob"}]}"#)
            .execute(&mut *conn).await.unwrap();
        assert_eq!(read(&mut conn).await, empty);
    }

    #[tokio::test]
    async fn withdrawal_wins_over_queued_work() {
        for withdraw_first in [true, false] {
            for known in [true, false] {
                let pool = fixture().await;
                let c = candidate(&pool, &authority("alpha"), "2025")
                    .await
                    .unwrap()
                    .unwrap();
                let mut conn = pool.acquire().await.unwrap();
                let id = claim(&mut conn, &c, true).await.unwrap().unwrap();
                let mut first = report();
                if !known {
                    first.tokens = None;
                    first.cost_usd = None;
                }
                if withdraw_first {
                    forget(&mut conn, &withdrawn()).await.unwrap();
                    forget(&mut conn, &withdrawn()).await.unwrap();
                }
                finish_local_report(&mut conn, &id, &c, first)
                    .await
                    .unwrap();
                forget(&mut conn, &withdrawn()).await.unwrap();
                assert!(finish_local_report(&mut conn, &id, &c, report())
                    .await
                    .is_err());
                let mut conflict = report();
                conflict.tokens = Some((1, 2));
                conflict.cost_usd = Some(0.0);
                assert!(finish_local_report(&mut conn, &id, &c, conflict)
                    .await
                    .is_err());
                let usage: (Option<i64>, Option<i64>, Option<f64>) = sqlx::query_as(
                    "SELECT input_tokens,output_tokens,cost_usd FROM exit_interviews
                    WHERE status='withdrawn' AND notes IS NULL AND awaiting_usage=0
                    AND NOT EXISTS (SELECT 1 FROM session_usage)",
                )
                .fetch_one(&mut *conn)
                .await
                .unwrap();
                assert_eq!(
                    usage,
                    (
                        known.then_some(120),
                        known.then_some(20),
                        known.then_some(0.12)
                    )
                );
                assert!(stored(&mut conn, "alpha", "r", 1).await.unwrap().is_none());
            }
        }
    }

    #[tokio::test]
    async fn queued_finish_rechecks_current_authority_without_losing_usage() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("authority.json");
        for change in ["expired", "withdrawn", "remapped", "missing", "valid"] {
            let pool = fixture().await;
            let c = candidate(&pool, &authority("alpha"), "2025")
                .await
                .unwrap()
                .unwrap();
            let mut conn = pool.acquire().await.unwrap();
            let id = claim(&mut conn, &c, true).await.unwrap().unwrap();
            let mut a = serde_json::json!({"target_id":"alpha","repository":"acme/app","forge_authority":"github.com",
                "valid_until_unix":time::OffsetDateTime::now_utc().unix_timestamp()+60,"withdrawn_runs":[]});
            std::fs::write(&path, a.to_string()).unwrap();
            assert!(Authority::read(&path).await.unwrap().permits("alpha", "r"));
            let queued = finish(&mut conn, &id, &c, report());
            match change {
                "expired" => a["valid_until_unix"] = 0.into(),
                "withdrawn" => a["withdrawn_runs"] = serde_json::json!(["r"]),
                "remapped" => a["forge_authority"] = "other.example".into(),
                _ => {}
            }
            if change == "missing" {
                std::fs::remove_file(&path).unwrap();
            } else {
                std::fs::write(&path, a.to_string()).unwrap();
            }
            TEST_AUTHORITY_PATH
                .scope(path.clone(), queued)
                .await
                .unwrap();
            let row:(String,bool,i64,i64,f64)=sqlx::query_as("SELECT status,notes IS NOT NULL,input_tokens,output_tokens,cost_usd FROM exit_interviews")
                .fetch_one(&mut *conn).await.unwrap();
            let valid = change == "valid";
            let status = if valid { "complete" } else { "withdrawn" };
            assert_eq!(row, (status.into(), valid, 120, 20, 0.12));
        }
    }

    #[test]
    fn objects_only_and_no_duplicate_keys() {
        for bad in [
            r#"[[]]"#,
            r#"{"friction":[{"category":{"setup":null},"impact":"low"}]}"#,
            r#"{"friction":[{"category":"setup","impact":{"low":null}}]}"#,
            r#"{"friction":[["setup","low"]]}"#,
            r#"{"friction":[],"friction":[]}"#,
            r#"{"friction":[{"category":"setup","category":"setup","impact":"low"}]}"#,
        ] {
            assert!(serde_json::from_str::<Answer>(bad).is_err());
        }
        let now = time::OffsetDateTime::now_utc().unix_timestamp() + 60;
        let data = serde_json::json!(["acme/app", "github.com", "alpha", now, []]);
        assert!(serde_json::from_value::<Authority>(data).is_err());
        assert!(serde_json::from_str::<Authority>(r#"{"target_id":"x","target_id":"x","repository":"x","forge_authority":"f","valid_until_unix":123,"withdrawn_runs":[]}"#).is_err());
    }

    #[tokio::test]
    async fn conflicting_url_blocks_recall_but_does_not_block_revocation() {
        let pool = fixture().await;
        let c = candidate(&pool, &authority("alpha"), "2025")
            .await
            .unwrap()
            .unwrap();
        let mut conn = pool.acquire().await.unwrap();
        let id = claim(&mut conn, &c, true).await.unwrap().unwrap();
        finish_local_report(&mut conn, &id, &c, report())
            .await
            .unwrap();
        sqlx::query("UPDATE runs SET pr_url='https://github.com/other/repo/pull/7'")
            .execute(&mut *conn)
            .await
            .unwrap();
        assert!(stored(&mut conn, "alpha", "r", 1).await.unwrap().is_none());
        forget(&mut conn, &withdrawn()).await.unwrap();
        let row: (String, Option<String>) =
            sqlx::query_as("SELECT status,notes FROM exit_interviews")
                .fetch_one(&mut *conn)
                .await
                .unwrap();
        assert_eq!(row, ("withdrawn".into(), None));
    }

    #[tokio::test]
    async fn scoped_selection_skips_newer_conflicts_without_receipts() {
        let pool = fixture().await;
        let a = authority("alpha");
        let c = candidate(&pool, &a, "2025").await.unwrap().unwrap();
        assert!(candidate(&pool, &withdrawn(), "2025")
            .await
            .unwrap()
            .is_none());
        for url in [
            "https://github.com/other/repo/pull/7",
            "https://other.example/acme/app/pull/7",
            "bad",
        ] {
            sqlx::query("UPDATE runs SET pr_url=?")
                .bind(url)
                .execute(&pool)
                .await
                .unwrap();
            assert!(candidate(&pool, &a, "2025").await.unwrap().is_none());
            assert!(claim(&mut pool.acquire().await.unwrap(), &c, false)
                .await
                .unwrap()
                .is_none());
        }
        sqlx::query("INSERT INTO runs (id,target_id,issue_id,identifier,title,instructions,fingerprint,stage,created,updated)
            VALUES ('older','alpha',2,'B','title','','other','done','2025','2025')").execute(&pool).await.unwrap();
        sqlx::query(
            "INSERT INTO run_provenance VALUES ('older','alpha','acme/app','github.com','2025')",
        )
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query("INSERT INTO run_worker_sessions (run_id,attempt,role,session_uuid,agent_id,status,started,finished,provider)
            VALUES ('older',1,'implement','second','agent2','done','2025','2025','claude')").execute(&pool).await.unwrap();
        assert_eq!(
            candidate(&pool, &a, "2025").await.unwrap().unwrap().run_id,
            "older"
        );
        let count: i64 = sqlx::query_scalar("SELECT count(*) FROM exit_interviews")
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(count, 0);
    }

    #[tokio::test]
    async fn remap_cannot_select_or_forget_and_queued_changes_suppress_publication() {
        for change in [
            "UPDATE runs SET pr_url='https://github.com/other/repo/pull/7'",
            "UPDATE run_provenance SET forge_authority='other.example'",
            "UPDATE run_worker_sessions SET agent_id='other'",
        ] {
            let pool = fixture().await;
            let a = authority("alpha");
            let remaps = [
                Authority {
                    repository: "other/repo".into(),
                    ..a.clone()
                },
                Authority {
                    forge_authority: "other.example".into(),
                    ..a.clone()
                },
            ];
            for b in &remaps {
                assert!(candidate(&pool, b, "2025").await.unwrap().is_none());
            }
            let c = candidate(&pool, &a, "2025").await.unwrap().unwrap();
            let mut conn = pool.acquire().await.unwrap();
            let id = claim(&mut conn, &c, true).await.unwrap().unwrap();
            for mut b in remaps {
                b.withdrawn_runs.push("r".into());
                forget(&mut conn, &b).await.unwrap();
                assert!(dispatch_expiry(&mut conn, &id, &c).await.unwrap().is_some());
            }
            sqlx::query(change).execute(&mut *conn).await.unwrap();
            assert!(dispatch_expiry(&mut conn, &id, &c).await.unwrap().is_none());
            finish_local_report(&mut conn, &id, &c, report())
                .await
                .unwrap();
            let row: (String, Option<String>, f64) =
                sqlx::query_as("SELECT status,notes,cost_usd FROM exit_interviews")
                    .fetch_one(&mut *conn)
                    .await
                    .unwrap();
            assert_eq!(row, ("skipped".into(), None, 0.12));
        }
    }
}
