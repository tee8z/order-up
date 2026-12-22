//! Read-only history from the same immutable, kitchen-validated replica as the
//! live digest. No observer payload, workspace path or infrastructure name is
//! returned. Local identities cannot join rows from another developer or repo.
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use order_up_core::digest::FleetReplicaHealth;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use sqlx::{Row, SqliteConnection};
use tokio_stream::StreamExt;

use crate::auth::CallerIdentity;
use crate::config::{is_valid_repo, SourceBinding};
use crate::replica::{col_expr, table_columns, LiveReplicaSlice};

const NS_PER_MS: i64 = 1_000_000;
const STALE_MS: i64 = 300_000;
const PAGE: usize = 100;
// A busy or unauthorized repository must never displace another repo's rows.
const MAX_PER_REPO: usize = 50_000;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Query {
    from_ms: i64,
    to_ms: i64,
    #[serde(default)]
    offset: u32,
    pub repo: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
pub(crate) struct Span {
    id: String,
    parent_id: Option<String>,
    developer: String,
    repo: String,
    start_ms: i64,
    end_ms: Option<i64>,
    observed_ms: i64,
    stale: bool,
    kind: String,
    runtime: String,
    feature: Option<String>,
    workstream_id: Option<String>,
    contribution_id: Option<String>,
    run_id: Option<String>,
    attempt: Option<i64>,
    worker: Option<String>,
    claim_name: Option<String>,
    slot: Option<String>,
    agent: Option<String>,
    provider: Option<String>,
    model: Option<String>,
    end_reason: Option<String>,
    failure_category: Option<String>,
}

#[derive(Debug, Clone, Default)]
pub(crate) struct History {
    spans: Vec<Span>,
    truncated: bool,
}

#[derive(Serialize, Debug, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Status {
    Missing,
    Unavailable,
    Partial,
    #[serde(untagged)]
    Replica(FleetReplicaHealth),
}

#[derive(Serialize)]
pub(crate) struct Source {
    pub name: String,
    pub status: Status,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub lag_ms: Option<i64>,
}

#[derive(Default)]
pub(crate) struct Snapshots {
    pub extracts: Vec<Arc<LiveReplicaSlice>>,
    pub sources: Vec<Source>,
}

#[derive(Serialize)]
pub(crate) struct Report {
    spans: Vec<Span>,
    next_offset: Option<usize>,
    now_ms: i64,
    sources: Vec<Source>,
    fleet: bool,
}

fn outcome(value: Option<String>) -> Option<String> {
    value.filter(|v| {
        matches!(
            v.as_str(),
            "passed"
                | "failed"
                | "success"
                | "succeeded"
                | "completed"
                | "merged"
                | "landed"
                | "cancelled"
                | "canceled"
                | "deferred"
                | "superseded"
                | "aborted"
                | "infra_loss"
                | "stage_failed"
                | "worker_lost"
                | "sandbox_lost"
                | "evicted"
                | "preempted"
                | "lease_expired"
                | "timeout"
                | "timed_out"
                | "error"
                | "rejected"
                | "changes_requested"
        )
    })
}

fn opaque(dev: &str, repo: &str, field: &str, raw: &str) -> String {
    let mut hash = Sha256::new();
    for value in [dev, repo, field, raw] {
        hash.update((value.len() as u64).to_be_bytes());
        hash.update(value.as_bytes());
    }
    format!("{dev}:{}", hex::encode(&hash.finalize()[..16]))
}

pub(crate) async fn extract(
    conn: &mut SqliteConnection,
    source: &SourceBinding,
    runs: &BTreeMap<String, String>,
) -> anyhow::Result<BTreeMap<String, History>> {
    extract_bounded(conn, source, runs, MAX_PER_REPO).await
}

async fn extract_bounded(
    conn: &mut SqliteConnection,
    source: &SourceBinding,
    runs: &BTreeMap<String, String>,
    limit: usize,
) -> anyhow::Result<BTreeMap<String, History>> {
    let mut by_repo = BTreeMap::new();
    let columns = table_columns(conn, "execution_intervals").await?;
    if ![
        "interval_id",
        "kitchen_id",
        "repo",
        "kind",
        "runtime",
        "started_at_ns",
        "finished_at_ns",
        "last_observed_at_ns",
    ]
    .iter()
    .all(|name| columns.contains(*name))
    {
        return Ok(by_repo);
    }
    // Only static projection names are interpolated. Bind the operator's
    // identity and repository directly, ignoring replica aliases and settings.
    let optional = [
        "parent_interval_id",
        "feature",
        "workstream_id",
        "contribution_id",
        "run_id",
        "attempt",
        "worker",
        "claim_name",
        "slot",
        "agent",
        "provider",
        "model",
        "end_reason",
        "failure_category",
    ]
    .map(|name| col_expr(&columns, name, "NULL"))
    .join(", ");
    let sql = format!(
        "SELECT interval_id, kind, runtime, started_at_ns, finished_at_ns, last_observed_at_ns, {optional}
           FROM execution_intervals
          WHERE kitchen_id COLLATE BINARY = ?1 AND repo COLLATE NOCASE = ?2
            AND length(interval_id) BETWEEN 1 AND 512 AND started_at_ns >= 0
            AND last_observed_at_ns >= started_at_ns
            AND (finished_at_ns IS NULL OR finished_at_ns >= started_at_ns)
          ORDER BY started_at_ns DESC, interval_id COLLATE BINARY"
    );
    let repos: BTreeSet<_> = source
        .target_repositories
        .values()
        .map(|r| r.to_ascii_lowercase())
        .collect();
    let dev = &source.dev_id;
    for repo in repos {
        let mut rows = sqlx::query(sqlx::AssertSqlSafe(sql.as_str()))
            .bind(&source.kitchen_id)
            .bind(&repo)
            .fetch(&mut *conn);
        let mut history = History::default();
        let spans = &mut history.spans;
        while let Some(row) = rows.next().await {
            let row = row?;
            let run: Option<String> = row.try_get("run_id")?;
            if run
                .as_ref()
                .is_some_and(|id| runs.get(id).is_none_or(|r| !r.eq_ignore_ascii_case(&repo)))
            {
                continue;
            }
            let kind: String = row.try_get("kind")?;
            let runtime: String = row.try_get("runtime")?;
            if !matches!(
                kind.as_str(),
                "queue"
                    | "admit"
                    | "provision"
                    | "setup"
                    | "run"
                    | "cleanup"
                    | "review"
                    | "verify"
                    | "land"
                    | "coding"
            ) || !matches!(runtime.as_str(), "local" | "remote")
            {
                continue;
            }
            // Only a further eligible row proves that the projection is partial.
            if spans.len() == limit {
                history.truncated = true;
                break;
            }
            let key = |name: &str| -> sqlx::Result<Option<String>> {
                let field = if name == "parent_interval_id" {
                    "interval_id"
                } else {
                    name
                };
                Ok(row
                    .try_get::<Option<&str>, _>(name)?
                    .filter(|s| !s.is_empty())
                    .map(|s| opaque(dev, &repo, field, s)))
            };
            spans.push(Span {
                id: opaque(dev, &repo, "interval_id", row.try_get("interval_id")?),
                parent_id: key("parent_interval_id")?,
                developer: dev.clone(),
                repo: repo.clone(),
                start_ms: row.try_get::<i64, _>("started_at_ns")? / NS_PER_MS,
                end_ms: row
                    .try_get::<Option<i64>, _>("finished_at_ns")?
                    .map(|v| v / NS_PER_MS),
                observed_ms: row.try_get::<i64, _>("last_observed_at_ns")? / NS_PER_MS,
                stale: false,
                kind,
                runtime,
                feature: key("feature")?,
                workstream_id: key("workstream_id")?,
                contribution_id: key("contribution_id")?,
                run_id: key("run_id")?,
                attempt: row.try_get("attempt")?,
                worker: key("worker")?,
                claim_name: key("claim_name")?,
                slot: key("slot")?,
                agent: key("agent")?,
                provider: key("provider")?,
                model: key("model")?,
                end_reason: outcome(row.try_get("end_reason")?),
                failure_category: outcome(row.try_get("failure_category")?),
            });
        }
        let ids: BTreeSet<_> = spans.iter().map(|s| s.id.clone()).collect();
        for span in spans {
            span.parent_id = span.parent_id.take().filter(|id| ids.contains(id));
        }
        by_repo.insert(repo, history);
    }
    Ok(by_repo)
}

impl Span {
    fn stale_at(&self, now: i64) -> bool {
        self.end_ms.is_none() && !(now - STALE_MS..=now).contains(&self.observed_ms)
    }

    fn overlaps(&self, q: &Query, now: i64) -> bool {
        let end = self.end_ms.unwrap_or_else(|| {
            if self.stale_at(now) {
                self.observed_ms.min(now)
            } else {
                now
            }
        });
        self.start_ms <= q.to_ms.min(now) && end >= q.from_ms
    }
}

impl Query {
    pub fn valid(&self) -> bool {
        self.from_ms >= 0
            && self.to_ms >= self.from_ms
            && self.to_ms - self.from_ms <= 31 * 86_400_000
            && self.to_ms.checked_mul(NS_PER_MS).is_some()
            && self
                .repo
                .as_deref()
                .is_none_or(|r| r.len() <= 512 && is_valid_repo(r))
    }

    pub fn accepts(&self, caller: &CallerIdentity, repo: &str) -> bool {
        caller.allows_repo(repo)
            && self
                .repo
                .as_deref()
                .is_none_or(|query| query.eq_ignore_ascii_case(repo))
    }

    pub fn status(
        &self,
        caller: &CallerIdentity,
        history: &BTreeMap<String, History>,
        health: FleetReplicaHealth,
    ) -> Status {
        // A supported schema has an entry even for a repository with no rows.
        if health != FleetReplicaHealth::Healthy {
            Status::Replica(health)
        } else if history.is_empty() {
            Status::Unavailable
        } else if history
            .iter()
            .any(|(repo, h)| h.truncated && self.accepts(caller, repo))
        {
            Status::Partial
        } else {
            Status::Replica(health)
        }
    }

    pub fn report(self, caller: CallerIdentity, data: Snapshots, now_ms: i64) -> Report {
        let mut rows: Vec<&Span> = Vec::new();
        for extract in &data.extracts {
            for (repo, history) in &extract.timeline {
                if self.accepts(&caller, repo) {
                    rows.extend(history.spans.iter().filter(|s| s.overlaps(&self, now_ms)));
                }
            }
        }
        rows.sort_unstable_by(|a, b| a.start_ms.cmp(&b.start_ms).then_with(|| a.id.cmp(&b.id)));
        let offset = self.offset as usize;
        let next = offset.saturating_add(PAGE);
        let next_offset = (rows.len() > next).then_some(next);
        let spans = rows
            .into_iter()
            .skip(offset)
            .take(PAGE)
            .map(|s| {
                let mut span = s.clone();
                span.stale = span.stale_at(now_ms);
                span
            })
            .collect();
        Report {
            spans,
            next_offset,
            now_ms,
            sources: data.sources,
            fleet: true,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use sqlx::Connection;

    #[tokio::test]
    async fn only_an_extra_eligible_interval_in_the_selected_repo_marks_history_partial() {
        let mut conn = SqliteConnection::connect("sqlite::memory:").await.unwrap();
        sqlx::raw_sql(
            "CREATE TABLE execution_intervals (
                interval_id TEXT, kitchen_id TEXT, repo TEXT, run_id TEXT, kind TEXT, runtime TEXT,
                started_at_ns INTEGER, finished_at_ns INTEGER, last_observed_at_ns INTEGER
             );
             INSERT INTO execution_intervals VALUES
                ('new','k','org/a',NULL,'run','remote',2000000,NULL,2000000),
                ('old','k','org/a',NULL,'run','remote',1000000,NULL,1000000),
                ('one','k','org/b',NULL,'run','remote',2000000,NULL,2000000),
                ('bad','k','org/b','unknown','run','remote',1000000,NULL,1000000);",
        )
        .execute(&mut conn)
        .await
        .unwrap();
        let source = SourceBinding {
            dev_id: "alice".into(),
            prefix: "alice".into(),
            kitchen_id: "k".into(),
            target_repositories: BTreeMap::from([
                ("a".into(), "org/a".into()),
                ("b".into(), "org/b".into()),
            ]),
        };
        let history = extract_bounded(&mut conn, &source, &BTreeMap::new(), 1)
            .await
            .unwrap();
        let caller = CallerIdentity {
            subject: "reader".into(),
            allowed_repos: source.target_repositories.into_values().collect(),
            allowed_developers: BTreeSet::from([source.dev_id]),
            metrics: false,
        };
        let mut query = Query {
            from_ms: 0,
            to_ms: 10,
            offset: 0,
            repo: None,
        };
        assert_eq!(history["org/a"].spans.len(), 1);
        assert_eq!(history["org/a"].spans[0].start_ms, 2);
        let healthy = FleetReplicaHealth::Healthy;
        assert_eq!(query.status(&caller, &history, healthy), Status::Partial);
        query.repo = Some("org/b".into());
        assert_eq!(
            query.status(&caller, &history, healthy),
            Status::Replica(healthy)
        );
    }
}
