//! PR evidence has no agent attempt or sequence. Select only the metadata
//! needed to cite it, never command lines, changed paths, log tails or notes.
use anyhow::Result;
use serde::Serialize;
use sqlx::{Row, SqliteConnection};

use super::Citation;

#[derive(Serialize)]
pub(super) struct Verification {
    #[serde(flatten)]
    pub(super) citation: Citation,
    target_id: String,
    repository: String,
    pr_number: i64,
    source: String,
    ts: String,
    revision: Option<String>,
    pub(super) outcome: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    queue_state: Option<String>,
    stages: Vec<String>,
    pub(super) summary: String,
}

fn stage_name(s: &str) -> bool {
    !s.is_empty()
        && s.len() <= 64
        && s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"_-./".contains(&b))
        && order_up_core::land_queue::scrub_secrets(s) == s
}

fn revision(s: String) -> Option<String> {
    (matches!(s.len(), 40 | 64) && s.bytes().all(|b| b.is_ascii_hexdigit())).then_some(s)
}

impl Verification {
    fn describe(&mut self) {
        let sha = self.revision.as_deref().unwrap_or_default();
        self.summary = format!(
            "{} PR #{} {} {} {} {} {}",
            self.repository,
            self.pr_number,
            self.source,
            self.outcome,
            self.stages.join(" "),
            sha.get(..8).unwrap_or_default(),
            sha
        );
    }
}

/// A missing citation and a citation outside the current scope are indistinguishable.
pub(super) async fn load(
    conn: &mut SqliteConnection,
    target: &str,
    repo: &str,
    digest: &str,
    citation: Option<&Citation>,
) -> Result<Vec<Verification>> {
    page(conn, target, repo, digest, citation, (i64::MAX, i64::MAX)).await
}

// Each stream has its own descending cursor. A zero cursor exhausts that stream.
pub(super) async fn page(
    conn: &mut SqliteConnection,
    target: &str,
    repo: &str,
    digest: &str,
    citation: Option<&Citation>,
    through: (i64, i64),
) -> Result<Vec<Verification>> {
    let mut evidence = Vec::new();
    let mut receipt = None;
    let mut failure = None;
    match citation {
        Some(Citation::Receipt { receipt_id }) => receipt = Some(*receipt_id),
        Some(Citation::Failure { queue_id }) => failure = Some(*queue_id),
        Some(Citation::Event { .. } | Citation::Lesson { .. }) => return Ok(evidence),
        None => {}
    }
    if failure.is_none() && through.0 > 0 {
        let rows = sqlx::query(
            "SELECT id, pr_number, source, verified_at, commit_sha,
                    substr(passed_stages_json,1,4096) AS stages,
                    CASE WHEN json_valid(scope_json) THEN
                       json_type(scope_json,'$.carry_from_receipt_id') IS NOT NULL
                    ELSE NULL END AS carried
               FROM verification_receipts
              WHERE repository=? COLLATE NOCASE AND target_id=? AND profile_hash=?
                AND source IN ('pr_verify','land_queue','speculative_lane','batch')
                AND pr_number>0 AND (? IS NULL OR id=?)
              AND id<=? ORDER BY id DESC LIMIT 256",
        )
        .bind(repo)
        .bind(target)
        .bind(digest)
        .bind(receipt)
        .bind(receipt)
        .bind(through.0)
        .fetch_all(&mut *conn)
        .await?;
        for row in rows {
            let stages = serde_json::from_str::<Vec<String>>(row.try_get("stages")?)
                .unwrap_or_default()
                .into_iter()
                .filter(|s| stage_name(s))
                .take(24)
                .collect();
            let outcome = match row.try_get::<Option<bool>, _>("carried")? {
                Some(true) => "reused",
                Some(false) => "passed",
                None => "verified",
            };
            evidence.push(Verification {
                citation: Citation::Receipt {
                    receipt_id: row.try_get("id")?,
                },
                target_id: target.into(),
                repository: repo.into(),
                pr_number: row.try_get("pr_number")?,
                source: row.try_get("source")?,
                ts: row.try_get("verified_at")?,
                revision: revision(row.try_get("commit_sha")?),
                outcome,
                queue_state: None,
                stages,
                summary: String::new(),
            });
        }
    }
    if receipt.is_none() && through.1 > 0 {
        // Queue failures predate profile digests. Require both the target and
        // repository, and only include genuine verification/check failures.
        // Reconciliation can replace rebased_head with the eventual merge head.
        // Only the failure card can identify the failed revision after that.
        let rows = sqlx::query(
            "SELECT id, pr_number, updated_at, state,
                    CAST(coalesce(failure_card->>'head',
                         CASE WHEN state='dequeued' THEN coalesce(rebased_head,queued_head) END)
                         AS TEXT) AS revision,
                    CAST(failure_card->>'stage' AS TEXT) AS stage
               FROM land_queue
              WHERE repository=? COLLATE NOCASE AND target_id=? AND pr_number>0
                AND state IN ('dequeued','merged','cancelled') AND (? IS NULL OR id=?)
                AND CASE WHEN json_valid(failure_card) THEN
                    failure_card->>'kind' IN ('verification_failed','checks_failed') ELSE 0 END
              AND id<=? ORDER BY id DESC LIMIT 128",
        )
        .bind(repo)
        .bind(target)
        .bind(failure)
        .bind(failure)
        .bind(through.1)
        .fetch_all(conn)
        .await?;
        for row in rows {
            let stage: Option<String> = row.try_get("stage")?;
            evidence.push(Verification {
                citation: Citation::Failure {
                    queue_id: row.try_get("id")?,
                },
                target_id: target.into(),
                repository: repo.into(),
                pr_number: row.try_get("pr_number")?,
                source: "land_queue".into(),
                ts: row.try_get("updated_at")?,
                revision: row
                    .try_get::<Option<String>, _>("revision")?
                    .and_then(revision),
                outcome: "failed",
                queue_state: Some(row.try_get("state")?),
                stages: stage.filter(|s| stage_name(s)).into_iter().collect(),
                summary: String::new(),
            });
        }
    }
    for item in &mut evidence {
        item.describe();
    }
    evidence.sort_by(|a, b| b.ts.cmp(&a.ts));
    Ok(evidence)
}
