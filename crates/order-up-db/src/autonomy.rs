//! Read-only SQLite aggregation for Fleet-Adapted Verified Autonomy metrics.
//!
//! Computes [`VerifiedAutonomyReport`] in a single read-only snapshot over
//! `runs.sqlite3` without requiring any new schema migrations. All optional tables
//! (`session_usage`, `execution_intervals`, `verification_receipts`,
//! `buzz_build_reviews`, `land_queue`, `order_amendments`, `pr_owner_feedback`,
//! `delivery_events`) are checked via `sqlite_master` so older databases degrade
//! cleanly.

mod interruptions;

use std::borrow::Cow;
use std::collections::BTreeMap;
use std::fmt;

use order_up_core::autonomy::{
    build_verified_autonomy_report, RunAutonomyInput, VerifiedAutonomyReport,
};
use order_up_core::forge::PrRef;
use order_up_core::{format_utc_seconds, OrderUpError, Result};
use serde::de::{self, Deserializer, IgnoredAny, MapAccess, SeqAccess, Visitor};
use serde::Deserialize;
use sqlx::{Row, SqliteConnection};
use time::OffsetDateTime;

#[derive(Default)]
pub(crate) struct ActorDetail<'de> {
    pub(crate) provider: Option<Cow<'de, str>>,
    pub(crate) model: Option<Cow<'de, str>>,
}

#[derive(Default)]
pub(crate) struct RoundDetailActors<'de> {
    pub(crate) coder: Option<ActorDetail<'de>>,
    pub(crate) reviewer: Option<ActorDetail<'de>>,
    pub(crate) advisor: Option<ActorDetail<'de>>,
    pub(crate) recon: Option<ActorDetail<'de>>,
    pub(crate) checkpoint: Option<Cow<'de, str>>,
}

struct OptStr<'de>(Option<Cow<'de, str>>);

impl<'de> Deserialize<'de> for OptStr<'de> {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> std::result::Result<Self, D::Error> {
        struct OptStrVisitor;
        impl<'de> Visitor<'de> for OptStrVisitor {
            type Value = OptStr<'de>;
            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("any json value")
            }
            fn visit_borrowed_str<E: de::Error>(
                self,
                v: &'de str,
            ) -> std::result::Result<Self::Value, E> {
                Ok(OptStr(Some(Cow::Borrowed(v))))
            }
            fn visit_str<E: de::Error>(self, v: &str) -> std::result::Result<Self::Value, E> {
                Ok(OptStr(Some(Cow::Owned(v.to_owned()))))
            }
            fn visit_string<E: de::Error>(self, v: String) -> std::result::Result<Self::Value, E> {
                Ok(OptStr(Some(Cow::Owned(v))))
            }
            fn visit_bool<E: de::Error>(self, _: bool) -> std::result::Result<Self::Value, E> {
                Ok(OptStr(None))
            }
            fn visit_i64<E: de::Error>(self, _: i64) -> std::result::Result<Self::Value, E> {
                Ok(OptStr(None))
            }
            fn visit_u64<E: de::Error>(self, _: u64) -> std::result::Result<Self::Value, E> {
                Ok(OptStr(None))
            }
            fn visit_f64<E: de::Error>(self, _: f64) -> std::result::Result<Self::Value, E> {
                Ok(OptStr(None))
            }
            fn visit_unit<E: de::Error>(self) -> std::result::Result<Self::Value, E> {
                Ok(OptStr(None))
            }
            fn visit_none<E: de::Error>(self) -> std::result::Result<Self::Value, E> {
                Ok(OptStr(None))
            }
            fn visit_seq<A: SeqAccess<'de>>(
                self,
                mut seq: A,
            ) -> std::result::Result<Self::Value, A::Error> {
                while seq.next_element::<IgnoredAny>()?.is_some() {}
                Ok(OptStr(None))
            }
            fn visit_map<A: MapAccess<'de>>(
                self,
                mut map: A,
            ) -> std::result::Result<Self::Value, A::Error> {
                while map.next_entry::<IgnoredAny, IgnoredAny>()?.is_some() {}
                Ok(OptStr(None))
            }
        }
        deserializer.deserialize_any(OptStrVisitor)
    }
}

struct OptActor<'de>(Option<ActorDetail<'de>>);

impl<'de> Deserialize<'de> for OptActor<'de> {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> std::result::Result<Self, D::Error> {
        struct OptActorVisitor;
        impl<'de> Visitor<'de> for OptActorVisitor {
            type Value = OptActor<'de>;
            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("any json value")
            }
            fn visit_map<A: MapAccess<'de>>(
                self,
                mut map: A,
            ) -> std::result::Result<Self::Value, A::Error> {
                let mut actor = ActorDetail::default();
                while let Some(key) = map.next_key::<Cow<'de, str>>()? {
                    match key.as_ref() {
                        "provider" => actor.provider = map.next_value::<OptStr<'de>>()?.0,
                        "model" => actor.model = map.next_value::<OptStr<'de>>()?.0,
                        _ => {
                            let _ = map.next_value::<IgnoredAny>()?;
                        }
                    }
                }
                Ok(OptActor(Some(actor)))
            }
            fn visit_bool<E: de::Error>(self, _: bool) -> std::result::Result<Self::Value, E> {
                Ok(OptActor(None))
            }
            fn visit_i64<E: de::Error>(self, _: i64) -> std::result::Result<Self::Value, E> {
                Ok(OptActor(None))
            }
            fn visit_u64<E: de::Error>(self, _: u64) -> std::result::Result<Self::Value, E> {
                Ok(OptActor(None))
            }
            fn visit_f64<E: de::Error>(self, _: f64) -> std::result::Result<Self::Value, E> {
                Ok(OptActor(None))
            }
            fn visit_str<E: de::Error>(self, _: &str) -> std::result::Result<Self::Value, E> {
                Ok(OptActor(None))
            }
            fn visit_unit<E: de::Error>(self) -> std::result::Result<Self::Value, E> {
                Ok(OptActor(None))
            }
            fn visit_none<E: de::Error>(self) -> std::result::Result<Self::Value, E> {
                Ok(OptActor(None))
            }
            fn visit_seq<A: SeqAccess<'de>>(
                self,
                mut seq: A,
            ) -> std::result::Result<Self::Value, A::Error> {
                while seq.next_element::<IgnoredAny>()?.is_some() {}
                Ok(OptActor(None))
            }
        }
        deserializer.deserialize_any(OptActorVisitor)
    }
}

impl<'de> Deserialize<'de> for RoundDetailActors<'de> {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> std::result::Result<Self, D::Error> {
        struct RoundDetailVisitor;
        impl<'de> Visitor<'de> for RoundDetailVisitor {
            type Value = RoundDetailActors<'de>;
            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("round detail json object")
            }
            fn visit_map<A: MapAccess<'de>>(
                self,
                mut map: A,
            ) -> std::result::Result<Self::Value, A::Error> {
                let mut out = RoundDetailActors::default();
                while let Some(key) = map.next_key::<Cow<'de, str>>()? {
                    match key.as_ref() {
                        "coder" => out.coder = map.next_value::<OptActor<'de>>()?.0,
                        "reviewer" => out.reviewer = map.next_value::<OptActor<'de>>()?.0,
                        "advisor" => out.advisor = map.next_value::<OptActor<'de>>()?.0,
                        "recon" => out.recon = map.next_value::<OptActor<'de>>()?.0,
                        "checkpoint" => out.checkpoint = map.next_value::<OptStr<'de>>()?.0,
                        _ => {
                            let _ = map.next_value::<IgnoredAny>()?;
                        }
                    }
                }
                Ok(out)
            }
            fn visit_bool<E: de::Error>(self, _: bool) -> std::result::Result<Self::Value, E> {
                Ok(RoundDetailActors::default())
            }
            fn visit_i64<E: de::Error>(self, _: i64) -> std::result::Result<Self::Value, E> {
                Ok(RoundDetailActors::default())
            }
            fn visit_u64<E: de::Error>(self, _: u64) -> std::result::Result<Self::Value, E> {
                Ok(RoundDetailActors::default())
            }
            fn visit_f64<E: de::Error>(self, _: f64) -> std::result::Result<Self::Value, E> {
                Ok(RoundDetailActors::default())
            }
            fn visit_str<E: de::Error>(self, _: &str) -> std::result::Result<Self::Value, E> {
                Ok(RoundDetailActors::default())
            }
            fn visit_unit<E: de::Error>(self) -> std::result::Result<Self::Value, E> {
                Ok(RoundDetailActors::default())
            }
            fn visit_none<E: de::Error>(self) -> std::result::Result<Self::Value, E> {
                Ok(RoundDetailActors::default())
            }
            fn visit_seq<A: SeqAccess<'de>>(
                self,
                mut seq: A,
            ) -> std::result::Result<Self::Value, A::Error> {
                while seq.next_element::<IgnoredAny>()?.is_some() {}
                Ok(RoundDetailActors::default())
            }
        }
        deserializer.deserialize_any(RoundDetailVisitor)
    }
}

/// Zero-DOM streaming parser for `rounds.detail` preserving `serde_json::Value`'s
/// last-key-wins semantics on duplicate JSON keys without allocating unknown fields.
pub(crate) fn parse_round_detail_actors(raw: &str) -> RoundDetailActors<'_> {
    serde_json::from_str(raw).unwrap_or_default()
}

fn db_err(err: sqlx::Error) -> OrderUpError {
    OrderUpError::Database(err.to_string())
}

async fn has_table(conn: &mut SqliteConnection, name: &str) -> Result<bool> {
    let exists: i64 = sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?)",
    )
    .bind(name)
    .fetch_one(conn)
    .await
    .map_err(db_err)?;
    Ok(exists != 0)
}

async fn has_column(conn: &mut SqliteConnection, table: &str, column: &str) -> Result<bool> {
    let rows = sqlx::query("SELECT name FROM pragma_table_info(?)")
        .bind(table)
        .fetch_all(conn)
        .await
        .map_err(db_err)?;
    for row in rows {
        let name: String = row.try_get("name").map_err(db_err)?;
        if name == column {
            return Ok(true);
        }
    }
    Ok(false)
}

fn actor_pair(provider: Option<&str>, model: Option<&str>) -> Option<(String, String)> {
    let provider = provider.map(str::trim).filter(|s| !s.is_empty())?;
    let model = model.map(str::trim).filter(|s| !s.is_empty())?;
    Some((provider.to_owned(), model.to_owned()))
}

/// Coalesces overlapping `[start_ns, end_ns]` intervals so concurrent child spans
/// (for example a coding interval containing nested verifier sub-spans) are never
/// double-counted in sandbox-minute totals.
fn merged_interval_seconds(mut spans: Vec<(i64, i64)>) -> f64 {
    spans.retain(|(s, e)| *s > 0 && *e > *s);
    if spans.is_empty() {
        return 0.0;
    }
    spans.sort_unstable();
    let mut total_ns: i128 = 0;
    let (mut cur_s, mut cur_e) = spans[0];
    for (s, e) in spans.into_iter().skip(1) {
        if s <= cur_e {
            if e > cur_e {
                cur_e = e;
            }
        } else {
            total_ns += i128::from(cur_e - cur_s);
            cur_s = s;
            cur_e = e;
        }
    }
    total_ns += i128::from(cur_e - cur_s);
    (total_ns as f64) / 1_000_000_000.0
}

#[derive(Default)]
struct RunAccum {
    target_id: String,
    resolved_repository: Option<String>,
    resolved_forge_authority: Option<String>,
    stage: String,
    attempt: i64,
    merged: bool,
    merged_pr_urls: Vec<String>,
    passed_expeditor: bool,
    failed_expeditor_rounds: u64,
    review_recorded: bool,
    passed_sous_chef: bool,
    revision_review_rounds: u64,
    assisted: bool,
    line_cook_provider: Option<String>,
    line_cook_model: Option<String>,
    line_cook_family: Option<String>,
    sous_chef_provider: Option<String>,
    sous_chef_model: Option<String>,
    sous_chef_family: Option<String>,
    /// Final `implement` attempt's diff stats (`(attempt, created_at, id)` used to pick latest).
    latest_impl_key: Option<(i64, String, String)>,
    files_changed: Option<u64>,
    insertions: Option<u64>,
    deletions: Option<u64>,
    total_tokens: u64,
    total_cost_usd: f64,
    session_duration_secs: f64,
    intervals_ns: Vec<(i64, i64)>,
}

impl RunAccum {
    /// Returns `true` iff `url` agrees with BOTH an established repository AND a verified
    /// non-empty forge authority on this run.
    fn pr_url_matches_verified_forge_identity(&self, url: &str) -> bool {
        let Some(ref expected_repo) = self.resolved_repository else {
            return false;
        };
        let expected_repo = expected_repo.trim();
        let Some(ref expected_auth) = self.resolved_forge_authority else {
            return false;
        };
        let expected_auth = expected_auth.trim();
        if expected_repo.is_empty() || expected_auth.is_empty() {
            return false;
        }
        let Some(pr) = PrRef::parse(url) else {
            return false;
        };
        let repo = pr.repo();
        repo.authority()
            .as_str()
            .eq_ignore_ascii_case(expected_auth)
            && repo.path().as_str().eq_ignore_ascii_case(expected_repo)
    }

    /// Legacy fallback ONLY for already-merged/done pre-0031 runs that lack `run_provenance`
    /// and a primary `runs.pr_url`: allows retaining the historical GitHub PR URL for the
    /// mapped repository without ever changing merge status (`merged` must already be `true`).
    fn pr_url_matches_legacy_github_repo(&self, url: &str) -> bool {
        let Some(ref expected_repo) = self.resolved_repository else {
            return false;
        };
        let expected_repo = expected_repo.trim();
        if expected_repo.is_empty() {
            return false;
        }
        let Some(pr) = PrRef::parse(url) else {
            return false;
        };
        let repo = pr.repo();
        repo.authority().is_github_dotcom()
            && repo.path().as_str().eq_ignore_ascii_case(expected_repo)
    }

    /// Appends merge-evidence PR/MR URL only when it agrees with this run's verified
    /// `(repository, forge_authority)` identity (preventing secondary `delivery_events`
    /// or `land_queue` rows from smuggling a same-slug URL from another forge).
    fn push_merged_pr_url(&mut self, raw: Option<String>) {
        let Some(url) = raw.map(|s| s.trim().to_owned()).filter(|s| !s.is_empty()) else {
            return;
        };
        if self.pr_url_matches_verified_forge_identity(&url) {
            self.merged_pr_urls.push(url);
        }
    }

    /// Validates URL-bearing secondary merge evidence (`delivery_events` or `land_queue`)
    /// against this run's verified `(repository, forge_authority)` identity BEFORE updating
    /// either `merged` or `merged_pr_urls`.
    ///
    /// - URL-bearing evidence can only change merge status (`merged = true`) when BOTH
    ///   repository and forge authority are verified and match the URL.
    /// - An already-merged/done legacy pre-0031 run without forge provenance may still
    ///   retain a matching legacy `github.com` PR URL for distinct-PR counting.
    fn record_secondary_merge_evidence(&mut self, raw: Option<String>) {
        let Some(url) = raw.map(|s| s.trim().to_owned()).filter(|s| !s.is_empty()) else {
            self.merged = true;
            return;
        };
        if self.pr_url_matches_verified_forge_identity(&url) {
            self.merged = true;
            self.merged_pr_urls.push(url);
        } else if matches!(self.stage.as_str(), "merged" | "done")
            && self.resolved_forge_authority.is_none()
            && self.pr_url_matches_legacy_github_repo(&url)
        {
            self.merged_pr_urls.push(url);
        }
    }
}

/// Computes the Verified Autonomy report for terminal runs updated within `window_days`.
pub async fn verified_autonomy_from_db(
    conn: &mut SqliteConnection,
    target_repos: &BTreeMap<String, String>,
    window_days: i64,
    target_filter: Option<&str>,
    now: OffsetDateTime,
) -> Result<VerifiedAutonomyReport> {
    verified_autonomy_from_db_filtered(conn, target_repos, window_days, target_filter, None, now)
        .await
}

/// Computes the Verified Autonomy report for terminal runs updated within `window_days`,
/// applying fail-closed `allowed_repos` grants before accumulating totals, breakdowns,
/// and quality scores.
pub async fn verified_autonomy_from_db_filtered(
    conn: &mut SqliteConnection,
    target_repos: &BTreeMap<String, String>,
    window_days: i64,
    target_filter: Option<&str>,
    allowed_repos: Option<&std::collections::BTreeSet<String>>,
    now: OffsetDateTime,
) -> Result<VerifiedAutonomyReport> {
    verified_autonomy_from_db_scoped(
        conn,
        target_repos,
        window_days,
        target_filter,
        allowed_repos,
        None,
        now,
    )
    .await
}

/// Computes the Verified Autonomy report with forge-qualified quality-score grants
/// (`allowed_score_identities`), preventing scores persisted under a previous forge
/// from leaking under a same-slug remapped target.
pub async fn verified_autonomy_from_db_scoped(
    conn: &mut SqliteConnection,
    target_repos: &BTreeMap<String, String>,
    window_days: i64,
    target_filter: Option<&str>,
    allowed_repos: Option<&std::collections::BTreeSet<String>>,
    allowed_score_identities: Option<&std::collections::BTreeSet<(String, String)>>,
    now: OffsetDateTime,
) -> Result<VerifiedAutonomyReport> {
    let days = window_days.clamp(1, 365);
    let cutoff = format_utc_seconds(now - time::Duration::days(days));
    let observed_at = format_utc_seconds(now);
    let target_filter_clean = target_filter
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToOwned::to_owned);
    let mapped_repo = target_filter_clean
        .as_deref()
        .and_then(|t| target_repos.get(t).cloned());
    if let Some(granted) = allowed_score_identities {
        if granted.is_empty() {
            return Ok(build_verified_autonomy_report(
                &[],
                observed_at,
                days,
                target_filter_clean,
                None,
            ));
        }
        // Do NOT early-return when `target_filter_clean` is absent from the *current*
        // target map: after a same-slug forge reassignment (e.g. GitHub -> GitLab), an
        // explicit historical grant (`repos=github.com/acme/beta&target=beta`) must still
        // inspect and authorize matching historical runs and scores individually.
    } else if target_filter_clean.is_some()
        && !order_up_core::digest::repo_allowed(mapped_repo.as_deref(), allowed_repos)
    {
        return Ok(build_verified_autonomy_report(
            &[],
            observed_at,
            days,
            target_filter_clean,
            None,
        ));
    }
    let repository_filter = mapped_repo;

    if !has_table(conn, "runs").await? {
        let mut report = build_verified_autonomy_report(
            &[],
            observed_at,
            days,
            target_filter_clean.clone(),
            repository_filter,
        );
        report.quality_scores = crate::scorers::quality_score_summary_scoped_sql(
            conn,
            Some(&cutoff),
            target_filter_clean.as_deref(),
            allowed_repos,
            allowed_score_identities,
        )
        .await?;
        return Ok(report);
    }

    // Owner decisions can exist without a run and have no repository ACL.
    // Include them only in the unfiltered local report, even on a quiet week.
    let interruption_weeks = if target_filter_clean.is_none()
        && allowed_repos.is_none()
        && allowed_score_identities.is_none()
        && has_table(conn, "interruption_coverage").await?
    {
        interruptions::weeks(conn, days, now).await?
    } else {
        None
    };

    let has_order_id = has_column(conn, "runs", "order_id").await?;
    let has_task_spec = has_column(conn, "runs", "task_spec").await?;
    let join_provenance = has_table(conn, "run_provenance").await?;
    let mut qb = sqlx::QueryBuilder::<sqlx::Sqlite>::new(
        "SELECT r.id, r.target_id, r.stage, r.attempt, r.pr_url, ",
    );
    if has_order_id {
        qb.push("r.order_id, ");
    } else {
        qb.push("NULL AS order_id, ");
    }
    if join_provenance {
        qb.push(
            "rp.repository AS prov_repository, rp.forge_authority AS prov_forge_authority \
             FROM runs r \
             LEFT JOIN run_provenance rp ON rp.run_id = r.id ",
        );
    } else {
        qb.push("NULL AS prov_repository, NULL AS prov_forge_authority FROM runs r ");
    }
    qb.push("WHERE r.updated >= ");
    qb.push_bind(&cutoff);
    qb.push(" AND r.stage IN ('merged', 'done', 'closed', 'failed', 'interrupted', 'cancelled')");
    if let Some(target) = target_filter_clean.as_deref() {
        qb.push(" AND r.target_id = ");
        qb.push_bind(target);
    }
    // Read-only `pr-review` runs never author or merge code (they finish in `stage = 'done'`
    // with no Line Cook), so exclude them from Verified Autonomy just like `interruptions.sql`.
    if has_task_spec {
        qb.push(
            " AND coalesce(CASE WHEN json_valid(r.task_spec) THEN json_extract(r.task_spec, '$.inputs.kind') END, '') <> 'pr-review'",
        );
    }
    qb.push(" ORDER BY r.updated DESC");
    let run_rows = qb.build().fetch_all(&mut *conn).await.map_err(db_err)?;

    let mut runs_by_id: BTreeMap<String, RunAccum> = BTreeMap::new();
    let mut order_to_runs: BTreeMap<String, Vec<String>> = BTreeMap::new();
    for row in run_rows {
        let id: String = row.try_get("id").map_err(db_err)?;
        let target_id: String = row.try_get("target_id").map_err(db_err)?;
        let pr_url: Option<String> = row.try_get("pr_url").map_err(db_err)?;
        let prov_pair = if join_provenance {
            let prov_repo: Option<String> = row.try_get("prov_repository").map_err(db_err)?;
            let prov_auth: Option<String> = row.try_get("prov_forge_authority").map_err(db_err)?;
            prov_repo.and_then(|r| {
                let clean = r.trim().to_ascii_lowercase();
                (!clean.is_empty()).then(|| {
                    (
                        clean,
                        prov_auth.unwrap_or_default().trim().to_ascii_lowercase(),
                    )
                })
            })
        } else {
            None
        };
        let (resolved_repository, resolved_forge_authority) =
            if let Some(granted) = allowed_score_identities {
                let Some((repo_lc, auth_lc)) = order_up_core::scorers::resolve_run_scoped_identity(
                    prov_pair.as_ref(),
                    pr_url.as_deref(),
                ) else {
                    continue;
                };
                if !granted.contains(&(repo_lc.clone(), auth_lc.clone())) {
                    continue;
                }
                (Some(repo_lc), Some(auth_lc))
            } else {
                let repo = target_repos.get(&target_id).map(String::as_str);
                if !order_up_core::digest::repo_allowed(repo, allowed_repos) {
                    continue;
                }
                if let Some((repo_lc, auth_lc)) = prov_pair {
                    (Some(repo_lc), Some(auth_lc))
                } else if let Some(pr) = pr_url.as_deref().and_then(PrRef::parse).filter(|pr| {
                    repo.is_none_or(|r| pr.repo().path().as_str().eq_ignore_ascii_case(r))
                }) {
                    let parsed = pr.repo();
                    (
                        Some(parsed.path().as_str().to_owned()),
                        Some(parsed.authority().as_str().to_owned()),
                    )
                } else {
                    let mapped_repo = repo
                        .map(|r| r.trim().to_ascii_lowercase())
                        .filter(|r| !r.is_empty());
                    (mapped_repo, None)
                }
            };
        let stage: String = row.try_get("stage").map_err(db_err)?;
        let attempt: i64 = row.try_get("attempt").map_err(db_err)?;
        let order_id: Option<String> = row.try_get("order_id").map_err(db_err)?;
        let merged = matches!(stage.as_str(), "merged" | "done");
        if let Some(oid) = order_id.as_deref().filter(|s| !s.is_empty()) {
            order_to_runs
                .entry(oid.to_owned())
                .or_default()
                .push(id.clone());
        }
        let mut acc = RunAccum {
            target_id,
            resolved_repository,
            resolved_forge_authority,
            stage: stage.clone(),
            attempt: attempt.max(1),
            merged,
            ..Default::default()
        };
        if stage == "merged" {
            acc.push_merged_pr_url(pr_url);
        }
        runs_by_id.insert(id, acc);
    }

    if runs_by_id.is_empty() {
        let mut report = build_verified_autonomy_report(
            &[],
            observed_at,
            days,
            target_filter_clean.clone(),
            repository_filter,
        );
        report.interruption_weeks = interruption_weeks;
        report.quality_scores = crate::scorers::quality_score_summary_scoped_sql(
            conn,
            Some(&cutoff),
            target_filter_clean.as_deref(),
            allowed_repos,
            allowed_score_identities,
        )
        .await?;
        return Ok(report);
    }

    // 1. Historical stage transitions (`run_transitions` + `delivery_events`):
    //    detect merged transitions and any historical human Call stages.
    if has_table(conn, "run_transitions").await? {
        let rows = sqlx::query(
            "SELECT rt.run_id, rt.stage
             FROM run_transitions rt
             INNER JOIN runs r ON r.id = rt.run_id
             WHERE r.updated >= ?
               AND (? IS NULL OR r.target_id = ?)",
        )
        .bind(&cutoff)
        .bind(target_filter_clean.as_deref())
        .bind(target_filter_clean.as_deref())
        .fetch_all(&mut *conn)
        .await
        .map_err(db_err)?;
        for row in rows {
            let run_id: String = row.try_get("run_id").map_err(db_err)?;
            let stage: String = row.try_get("stage").map_err(db_err)?;
            if let Some(acc) = runs_by_id.get_mut(&run_id) {
                if stage == "merged" {
                    acc.merged = true;
                }
                if matches!(
                    stage.as_str(),
                    "needs_you" | "ready" | "publication_attention"
                ) {
                    acc.assisted = true;
                }
            }
        }
    }

    if has_table(conn, "delivery_events").await? {
        let rows = sqlx::query(
            "SELECT de.run_id, de.stage, de.pr_url
             FROM delivery_events de
             INNER JOIN runs r ON r.id = de.run_id
             WHERE r.updated >= ?
               AND (? IS NULL OR r.target_id = ?)",
        )
        .bind(&cutoff)
        .bind(target_filter_clean.as_deref())
        .bind(target_filter_clean.as_deref())
        .fetch_all(&mut *conn)
        .await
        .map_err(db_err)?;
        for row in rows {
            let run_id: String = row.try_get("run_id").map_err(db_err)?;
            let stage: String = row.try_get("stage").map_err(db_err)?;
            if let Some(acc) = runs_by_id.get_mut(&run_id) {
                if stage == "merged" {
                    acc.record_secondary_merge_evidence(
                        row.try_get::<Option<String>, _>("pr_url").map_err(db_err)?,
                    );
                }
                if matches!(
                    stage.as_str(),
                    "needs_you" | "ready" | "publication_attention"
                ) {
                    acc.assisted = true;
                }
            }
        }
    }

    // 2. Land queue merged evidence (when a PR merged via The Pass).
    if has_table(conn, "land_queue").await? {
        let rows = sqlx::query(
            "SELECT lq.run_id, lq.pr_url
             FROM land_queue lq
             INNER JOIN runs r ON r.id = lq.run_id
             WHERE lq.state = 'merged'
               AND r.updated >= ?
               AND (? IS NULL OR r.target_id = ?)",
        )
        .bind(&cutoff)
        .bind(target_filter_clean.as_deref())
        .bind(target_filter_clean.as_deref())
        .fetch_all(&mut *conn)
        .await
        .map_err(db_err)?;
        for row in rows {
            if let Ok(Some(run_id)) = row.try_get::<Option<String>, _>("run_id") {
                if let Some(acc) = runs_by_id.get_mut(&run_id) {
                    acc.record_secondary_merge_evidence(
                        row.try_get::<Option<String>, _>("pr_url").map_err(db_err)?,
                    );
                }
            }
        }
    }

    // 3. Human route amendments (`order_amendments`) & owner PR feedback (`pr_owner_feedback`).
    if has_table(conn, "order_amendments").await? && !order_to_runs.is_empty() {
        let rows = sqlx::query(
            "SELECT DISTINCT oa.order_id
             FROM order_amendments oa
             INNER JOIN runs r ON r.order_id = oa.order_id
             WHERE oa.action IN ('add', 'skip', 'reorder', 'change_kind', 'split', 'abandon_split')
               AND r.updated >= ?
               AND (? IS NULL OR r.target_id = ?)",
        )
        .bind(&cutoff)
        .bind(target_filter_clean.as_deref())
        .bind(target_filter_clean.as_deref())
        .fetch_all(&mut *conn)
        .await
        .map_err(db_err)?;
        for row in rows {
            let order_id: &str = row.try_get("order_id").map_err(db_err)?;
            if let Some(rids) = order_to_runs.get(order_id) {
                for rid in rids {
                    if let Some(acc) = runs_by_id.get_mut(rid) {
                        acc.assisted = true;
                    }
                }
            }
        }
    }

    if has_table(conn, "pr_owner_feedback").await? {
        let rows = sqlx::query(
            "SELECT DISTINCT f.run_id
             FROM pr_owner_feedback f
             INNER JOIN runs r ON r.id = f.run_id
             WHERE r.updated >= ?
               AND (? IS NULL OR r.target_id = ?)",
        )
        .bind(&cutoff)
        .bind(target_filter_clean.as_deref())
        .bind(target_filter_clean.as_deref())
        .fetch_all(&mut *conn)
        .await
        .map_err(db_err)?;
        for row in rows {
            let run_id: String = row.try_get("run_id").map_err(db_err)?;
            if let Some(acc) = runs_by_id.get_mut(&run_id) {
                acc.assisted = true;
            }
        }
    }

    // 4. Coding sessions -> Line Cook identity.
    if has_table(conn, "coding_sessions").await? {
        let has_family = has_column(conn, "coding_sessions", "coder_family").await?;
        let sql = if has_family {
            "SELECT cs.run_id, cs.provider, cs.model, cs.coder_family AS coder_family
             FROM coding_sessions cs
             INNER JOIN runs r ON r.id = cs.run_id
             WHERE r.updated >= ?
               AND (? IS NULL OR r.target_id = ?)
             ORDER BY cs.attempt ASC"
        } else {
            "SELECT cs.run_id, cs.provider, cs.model, NULL AS coder_family
             FROM coding_sessions cs
             INNER JOIN runs r ON r.id = cs.run_id
             WHERE r.updated >= ?
               AND (? IS NULL OR r.target_id = ?)
             ORDER BY cs.attempt ASC"
        };
        let rows = sqlx::query(sql)
            .bind(&cutoff)
            .bind(target_filter_clean.as_deref())
            .bind(target_filter_clean.as_deref())
            .fetch_all(&mut *conn)
            .await
            .map_err(db_err)?;
        for row in rows {
            let run_id: String = row.try_get("run_id").map_err(db_err)?;
            let provider: String = row.try_get("provider").map_err(db_err)?;
            let model: String = row.try_get("model").map_err(db_err)?;
            let family: Option<String> = row.try_get("coder_family").map_err(db_err)?;
            if let Some(acc) = runs_by_id.get_mut(&run_id) {
                if !provider.trim().is_empty() && !model.trim().is_empty() {
                    acc.line_cook_provider = Some(provider);
                    acc.line_cook_model = Some(model);
                    if family.as_deref().is_some_and(|s| !s.trim().is_empty()) {
                        acc.line_cook_family = family;
                    }
                }
            }
        }
    }

    // 5. Rounds -> Expeditor pass/fail, Sous Chef approve/revision, actor pairings.
    if has_table(conn, "rounds").await? {
        // Skip `rd.detail` blobs for `full`/`quick` verifier rounds in SQL while
        // streaming actor fields in Rust to preserve Serde last-key-wins semantics.
        let rows = sqlx::query(
            "SELECT rd.run_id, rd.kind, rd.outcome, rd.reviewer_provider,
                    CASE WHEN rd.kind IN ('coder_assignment', 'review', 'second_review')
                         THEN rd.detail END AS detail
             FROM rounds rd
             INNER JOIN runs r ON r.id = rd.run_id
             WHERE r.updated >= ?
               AND (? IS NULL OR r.target_id = ?)
               AND rd.kind IN ('full', 'quick', 'coder_assignment', 'review', 'second_review')
             ORDER BY rd.id ASC",
        )
        .bind(&cutoff)
        .bind(target_filter_clean.as_deref())
        .bind(target_filter_clean.as_deref())
        .fetch_all(&mut *conn)
        .await
        .map_err(db_err)?;
        for row in rows {
            let run_id: &str = row.try_get("run_id").map_err(db_err)?;
            let Some(acc) = runs_by_id.get_mut(run_id) else {
                continue;
            };
            let kind: &str = row.try_get("kind").map_err(db_err)?;
            let outcome: Option<&str> = row.try_get("outcome").map_err(db_err)?;
            match kind {
                "full" => match outcome {
                    Some("pass" | "passed") => acc.passed_expeditor = true,
                    Some("fail" | "failed" | "error") => {
                        acc.failed_expeditor_rounds = acc.failed_expeditor_rounds.saturating_add(1);
                    }
                    _ => {}
                },
                "quick" => {
                    if matches!(outcome, Some("fail" | "failed")) {
                        acc.failed_expeditor_rounds = acc.failed_expeditor_rounds.saturating_add(1);
                    }
                }
                "coder_assignment" => {
                    let detail = row
                        .try_get::<Option<&str>, _>("detail")
                        .map_err(db_err)?
                        .map(parse_round_detail_actors)
                        .unwrap_or_default();
                    let coder_provider = detail.coder.as_ref().and_then(|c| c.provider.as_deref());
                    let coder_model = detail.coder.as_ref().and_then(|c| c.model.as_deref());
                    if let Some((p, m)) = actor_pair(coder_provider, coder_model) {
                        acc.line_cook_provider = Some(p);
                        acc.line_cook_model = Some(m);
                    }
                }
                "review" | "second_review" => {
                    acc.review_recorded = true;
                    let detail = row
                        .try_get::<Option<&str>, _>("detail")
                        .map_err(db_err)?
                        .map(parse_round_detail_actors)
                        .unwrap_or_default();
                    let coder_provider = detail.coder.as_ref().and_then(|c| c.provider.as_deref());
                    let coder_model = detail.coder.as_ref().and_then(|c| c.model.as_deref());
                    if let Some((p, m)) = actor_pair(coder_provider, coder_model) {
                        acc.line_cook_provider.get_or_insert(p);
                        acc.line_cook_model.get_or_insert(m);
                    }
                    let rev_provider = detail.reviewer.as_ref().and_then(|r| r.provider.as_deref());
                    let rev_model = detail.reviewer.as_ref().and_then(|r| r.model.as_deref());
                    if let Some((p, m)) = actor_pair(rev_provider, rev_model) {
                        acc.sous_chef_provider = Some(p);
                        acc.sous_chef_model = Some(m);
                    } else {
                        let rev_col: Option<&str> =
                            row.try_get("reviewer_provider").map_err(db_err)?;
                        if let Some(p) = rev_col.map(str::trim).filter(|s| !s.is_empty()) {
                            acc.sous_chef_provider.get_or_insert_with(|| p.to_owned());
                        }
                    }
                    match outcome {
                        Some("pass" | "passed" | "approve" | "approved") => {
                            acc.passed_sous_chef = true;
                        }
                        Some(
                            "changes" | "revise" | "escalate" | "hold" | "needs_owner"
                            | "needs_you" | "reject" | "rejected",
                        ) => {
                            acc.revision_review_rounds =
                                acc.revision_review_rounds.saturating_add(1);
                            if matches!(outcome, Some("escalate" | "needs_owner" | "needs_you")) {
                                acc.assisted = true;
                            }
                        }
                        _ => {}
                    }
                }
                _ => {}
            }
        }
    }

    // 6. Durable verification receipts (`verification_receipts`) & Buzz reviews (`buzz_build_reviews`).
    if has_table(conn, "verification_receipts").await? {
        let rows = sqlx::query(
            "SELECT DISTINCT vr.run_id
             FROM verification_receipts vr
             INNER JOIN runs r ON r.id = vr.run_id
             WHERE vr.run_id IS NOT NULL
               AND r.updated >= ?
               AND (? IS NULL OR r.target_id = ?)",
        )
        .bind(&cutoff)
        .bind(target_filter_clean.as_deref())
        .bind(target_filter_clean.as_deref())
        .fetch_all(&mut *conn)
        .await
        .map_err(db_err)?;
        for row in rows {
            if let Ok(Some(run_id)) = row.try_get::<Option<String>, _>("run_id") {
                if let Some(acc) = runs_by_id.get_mut(&run_id) {
                    acc.passed_expeditor = true;
                }
            }
        }
    }

    if has_table(conn, "buzz_build_reviews").await? {
        let rows = sqlx::query(
            "SELECT br.run_id, br.approved, br.reviewer
             FROM buzz_build_reviews br
             INNER JOIN runs r ON r.id = br.run_id
             WHERE r.updated >= ?
               AND (? IS NULL OR r.target_id = ?)",
        )
        .bind(&cutoff)
        .bind(target_filter_clean.as_deref())
        .bind(target_filter_clean.as_deref())
        .fetch_all(&mut *conn)
        .await
        .map_err(db_err)?;
        for row in rows {
            let run_id: String = row.try_get("run_id").map_err(db_err)?;
            let approved: i64 = row.try_get("approved").map_err(db_err)?;
            if let Some(acc) = runs_by_id.get_mut(&run_id) {
                acc.review_recorded = true;
                if approved == 1 {
                    acc.passed_sous_chef = true;
                } else {
                    acc.revision_review_rounds = acc.revision_review_rounds.saturating_add(1);
                }
            }
        }
    }

    // 7. Session usage -> final `implement` LOC + total tokens, cost, and local duration across all roles.
    if has_table(conn, "session_usage").await? {
        let rows = sqlx::query(
            "SELECT su.id, su.run_id, su.attempt, su.role, su.provider, su.model,
                    su.total_tokens, CAST(su.cost_usd AS REAL) AS cost_usd,
                    CAST(su.duration_secs AS REAL) AS duration_secs,
                    su.files_changed, su.insertions, su.deletions, su.created_at
             FROM session_usage su
             INNER JOIN runs r ON r.id = su.run_id
             WHERE r.updated >= ?
               AND (? IS NULL OR r.target_id = ?)
             ORDER BY su.attempt ASC, su.created_at ASC, su.id ASC",
        )
        .bind(&cutoff)
        .bind(target_filter_clean.as_deref())
        .bind(target_filter_clean.as_deref())
        .fetch_all(&mut *conn)
        .await
        .map_err(db_err)?;
        for row in rows {
            let id: String = row.try_get("id").map_err(db_err)?;
            let run_id: String = row.try_get("run_id").map_err(db_err)?;
            let attempt: i64 = row.try_get("attempt").map_err(db_err)?;
            let role: String = row.try_get("role").map_err(db_err)?;
            let provider: String = row.try_get("provider").map_err(db_err)?;
            let model: String = row.try_get("model").map_err(db_err)?;
            let total_tokens = row
                .try_get::<i64, _>("total_tokens")
                .map_err(db_err)?
                .max(0) as u64;
            let cost_usd: f64 = row.try_get("cost_usd").map_err(db_err)?;
            let duration_secs: f64 = row.try_get("duration_secs").map_err(db_err)?;
            let files_changed = row
                .try_get::<i64, _>("files_changed")
                .map_err(db_err)?
                .max(0) as u64;
            let insertions = row.try_get::<i64, _>("insertions").map_err(db_err)?.max(0) as u64;
            let deletions = row.try_get::<i64, _>("deletions").map_err(db_err)?.max(0) as u64;
            let created_at: String = row.try_get("created_at").map_err(db_err)?;

            let Some(acc) = runs_by_id.get_mut(&run_id) else {
                continue;
            };
            acc.total_tokens = acc.total_tokens.saturating_add(total_tokens);
            if cost_usd.is_finite() && cost_usd > 0.0 {
                acc.total_cost_usd += cost_usd;
            }
            if duration_secs.is_finite() && duration_secs > 0.0 {
                acc.session_duration_secs += duration_secs;
            }

            if role == "implement" {
                if !provider.trim().is_empty() && !model.trim().is_empty() {
                    acc.line_cook_provider.get_or_insert(provider);
                    acc.line_cook_model.get_or_insert(model);
                }
                let key = (attempt, created_at, id);
                let replace = acc
                    .latest_impl_key
                    .as_ref()
                    .is_none_or(|existing| key >= *existing);
                if replace {
                    acc.latest_impl_key = Some(key);
                    acc.files_changed = Some(files_changed);
                    acc.insertions = Some(insertions);
                    acc.deletions = Some(deletions);
                }
            } else if matches!(role.as_str(), "review" | "second-review" | "tie-breaker")
                && !provider.trim().is_empty()
                && !model.trim().is_empty()
            {
                acc.sous_chef_provider.get_or_insert(provider);
                acc.sous_chef_model.get_or_insert(model);
            }
        }
    }

    // 8. Sandbox / execution duration from `execution_intervals` (including K8s `k8s-sb-*`
    //    and verifier/coder spans when linked by `run_id`), with fallback to `session_usage`.
    if has_table(conn, "execution_intervals").await? {
        let rows = sqlx::query(
            "SELECT ei.run_id, ei.started_at_ns, ei.finished_at_ns, ei.last_observed_at_ns
             FROM execution_intervals ei
             INNER JOIN runs r ON r.id = ei.run_id
             WHERE ei.run_id IS NOT NULL
               AND ei.kind IN ('coding', 'verify', 'review', 'run', 'setup', 'provision')
               AND r.updated >= ?
               AND (? IS NULL OR r.target_id = ?)",
        )
        .bind(&cutoff)
        .bind(target_filter_clean.as_deref())
        .bind(target_filter_clean.as_deref())
        .fetch_all(&mut *conn)
        .await
        .map_err(db_err)?;
        for row in rows {
            let Ok(Some(run_id)) = row.try_get::<Option<String>, _>("run_id") else {
                continue;
            };
            let started: i64 = row.try_get("started_at_ns").map_err(db_err)?;
            let finished: Option<i64> = row.try_get("finished_at_ns").map_err(db_err)?;
            let last_obs: i64 = row.try_get("last_observed_at_ns").map_err(db_err)?;
            let end = finished.unwrap_or(last_obs);
            if started > 0 && end > started {
                if let Some(acc) = runs_by_id.get_mut(&run_id) {
                    acc.intervals_ns.push((started, end));
                }
            }
        }
    }

    // 9. Build final `RunAutonomyInput` list and delegate to pure `order-up-core` builder.
    let mut inputs: Vec<RunAutonomyInput> = Vec::with_capacity(runs_by_id.len());
    for acc in runs_by_id.into_values() {
        let repository = acc
            .resolved_repository
            .or_else(|| target_repos.get(&acc.target_id).cloned())
            .unwrap_or_else(|| acc.target_id.clone());
        let retry_count = (acc.attempt.max(1) as u64).max(
            1u64.saturating_add(acc.failed_expeditor_rounds)
                .saturating_add(acc.revision_review_rounds),
        );
        let interval_secs = merged_interval_seconds(acc.intervals_ns);
        let sandbox_minutes = if interval_secs > 0.0 {
            Some(interval_secs / 60.0)
        } else if acc.session_duration_secs > 0.0 {
            Some(acc.session_duration_secs / 60.0)
        } else {
            None
        };

        inputs.push(RunAutonomyInput {
            target_id: acc.target_id,
            repository,
            forge_authority: acc.resolved_forge_authority,
            stage: acc.stage,
            merged: acc.merged,
            merged_pr_urls: acc.merged_pr_urls,
            passed_expeditor: acc.passed_expeditor,
            review_recorded: acc.review_recorded,
            passed_sous_chef: acc.passed_sous_chef,
            retry_count,
            assisted: acc.assisted,
            files_changed: acc.files_changed,
            insertions: acc.insertions,
            deletions: acc.deletions,
            total_tokens: acc.total_tokens,
            total_cost_usd: acc.total_cost_usd,
            sandbox_minutes,
            line_cook_provider: acc.line_cook_provider,
            line_cook_model: acc.line_cook_model,
            line_cook_family: acc.line_cook_family,
            sous_chef_provider: acc.sous_chef_provider,
            sous_chef_model: acc.sous_chef_model,
            sous_chef_family: acc.sous_chef_family,
        });
    }

    let mut report = build_verified_autonomy_report(
        &inputs,
        observed_at,
        days,
        target_filter_clean.clone(),
        repository_filter,
    );
    report.interruption_weeks = interruption_weeks;
    report.quality_scores = crate::scorers::quality_score_summary_scoped_sql(
        conn,
        Some(&cutoff),
        target_filter_clean.as_deref(),
        allowed_repos,
        allowed_score_identities,
    )
    .await?;
    Ok(report)
}

#[cfg(test)]
mod tests {
    use super::*;
    use sqlx::Connection;

    async fn setup_db() -> sqlx::SqliteConnection {
        let mut conn = sqlx::SqliteConnection::connect("sqlite::memory:")
            .await
            .expect("open in-memory sqlite");
        crate::MIGRATOR
            .run(&mut conn)
            .await
            .expect("run migrations");
        conn
    }

    #[test]
    fn secondary_evidence_preserves_spelling_and_distinguishes_local_from_legacy() {
        let url = "http://GitHub.COM/Org/Alpha/pulls/7?view=diff#note";
        for (stage, authority, merged, urls) in [
            ("failed", Some(" GITHUB.com "), true, vec![url]),
            ("failed", Some("github.com:8443"), false, vec![]),
            ("failed", None, false, vec![]),
            ("done", Some(""), true, vec![]),
            ("done", None, true, vec![url]),
        ] {
            let mut run = RunAccum {
                stage: stage.into(),
                merged: stage == "done",
                resolved_repository: Some(" org/ALPHA ".into()),
                resolved_forge_authority: authority.map(str::to_owned),
                ..Default::default()
            };
            run.record_secondary_merge_evidence(Some(format!(" {url} ")));
            assert_eq!(run.merged, merged, "{stage} {authority:?}");
            assert_eq!(run.merged_pr_urls, urls, "{stage} {authority:?}");
        }
    }

    #[tokio::test]
    async fn autonomy_requires_merge_evidence_for_done_runs_and_retains_historical_pr_identity() {
        let mut conn = setup_db().await;
        let now = OffsetDateTime::from_unix_timestamp(1_797_500_000).unwrap();
        let stamp = format_utc_seconds(now);
        let repos = BTreeMap::from([("alpha".to_owned(), "org/alpha".to_owned())]);
        sqlx::query(
            "INSERT INTO runs (id, issue_id, identifier, title, instructions, fingerprint, stage, attempt, created, updated, target_id, pr_url)
             VALUES ('r', 1, 'A-1', 'Fix', '', 'fp', 'done', 1, ?, ?, 'alpha', 'https://github.com/org/alpha/pull/7')",
        )
        .bind(&stamp).bind(&stamp).execute(&mut conn).await.unwrap();
        let report = verified_autonomy_from_db(&mut conn, &repos, 30, None, now)
            .await
            .unwrap();
        assert_eq!(report.overall.merged_prs, 0);

        sqlx::query("UPDATE runs SET stage = 'merged' WHERE id = 'r'")
            .execute(&mut conn)
            .await
            .unwrap();
        // Without provenance the primary URL may supply an unmapped identity,
        // but it cannot override a different mapped repository.
        let unmapped = verified_autonomy_from_db(&mut conn, &BTreeMap::new(), 30, None, now)
            .await
            .unwrap();
        assert_eq!(unmapped.overall.merged_prs, 1);
        let other = BTreeMap::from([("alpha".to_owned(), "org/other".to_owned())]);
        let mismatched = verified_autonomy_from_db(&mut conn, &other, 30, None, now)
            .await
            .unwrap();
        assert_eq!(mismatched.overall.terminal_runs, 1);
        assert_eq!(mismatched.overall.merged_prs, 0);

        sqlx::query("UPDATE runs SET stage = 'done', pr_url = NULL WHERE id = 'r'")
            .execute(&mut conn)
            .await
            .unwrap();
        let report = verified_autonomy_from_db(&mut conn, &repos, 30, None, now)
            .await
            .unwrap();
        assert_eq!(report.overall.merged_prs, 1);
        assert_eq!(report.overall.reported_cost_per_merged_pr_usd, None);
    }

    #[tokio::test]
    async fn unscoped_legacy_run_rejects_unrelated_secondary_pr_merge_evidence() {
        let now = OffsetDateTime::from_unix_timestamp(1_797_500_000).unwrap();
        let stamp = format_utc_seconds(now - time::Duration::hours(1));

        // Exercise `delivery_events` and `land_queue` independently, for both a different
        // repository slug AND a same-slug (`org/alpha`) URL from another forge.
        for (source, url, lq_repo) in [
            (
                "delivery_events_diff_repo",
                "https://github.com/other/repo/pull/99",
                "other/repo",
            ),
            (
                "delivery_events_same_slug_other_forge",
                "https://gitlab.example.com/org/alpha/-/merge_requests/99",
                "org/alpha",
            ),
            (
                "land_queue_diff_repo",
                "https://github.com/other/repo/pull/100",
                "other/repo",
            ),
            (
                "land_queue_same_slug_other_forge",
                "https://gitlab.example.com/org/alpha/-/merge_requests/100",
                "org/alpha",
            ),
        ] {
            let mut conn = setup_db().await;
            // Failed, verification-passing legacy run with NO run_provenance and NO primary pr_url.
            sqlx::query(
                "INSERT INTO runs (id, issue_id, identifier, title, instructions, fingerprint, stage, attempt, created, updated, target_id, pr_url)
                 VALUES ('r_legacy', 21, 'LEG-21', 'Legacy failed', '', 'fp-leg', 'failed', 1, ?, ?, 'alpha', NULL)",
            )
            .bind(&stamp)
            .bind(&stamp)
            .execute(&mut conn)
            .await
            .unwrap();
            sqlx::query(
                "INSERT INTO rounds (run_id, attempt, round, kind, outcome)
                 VALUES ('r_legacy', 1, 1, 'full', 'pass'), ('r_legacy', 1, 2, 'review', 'pass')",
            )
            .execute(&mut conn)
            .await
            .unwrap();

            if source.starts_with("delivery_events") {
                sqlx::query(
                    "INSERT INTO delivery_events (run_id, attempt, stage, stamp, pr_url)
                     VALUES ('r_legacy', 1, 'merged', ?, ?)",
                )
                .bind(&stamp)
                .bind(url)
                .execute(&mut conn)
                .await
                .unwrap();
            } else {
                sqlx::query(
                    "INSERT INTO land_queue (
                        repository, target_id, pr_number, pr_url, branch, base_branch, queued_head,
                        run_id, state, queued_at, updated_at
                     ) VALUES (
                        ?, 'alpha', 100, ?, 'b', 'main',
                        'deadbeef', 'r_legacy', 'merged', ?, ?
                     )",
                )
                .bind(lq_repo)
                .bind(url)
                .bind(&stamp)
                .bind(&stamp)
                .execute(&mut conn)
                .await
                .unwrap();
            }

            // Both when target maps to `org/alpha` and when target is unmapped, URL-bearing
            // secondary evidence without verified repository+forge provenance must NEVER mark
            // the legacy run merged or contribute to `merged_prs`.
            for repos in [
                BTreeMap::from([("alpha".to_owned(), "org/alpha".to_owned())]),
                BTreeMap::new(),
            ] {
                let report = verified_autonomy_from_db(&mut conn, &repos, 30, None, now)
                    .await
                    .unwrap();
                assert_eq!(report.overall.terminal_runs, 1, "case={source}");
                assert_eq!(
                    report.overall.verified_merged_runs, 0,
                    "unverified secondary PR URL must not mark legacy run merged (case={source})"
                );
                assert_eq!(report.overall.merged_prs, 0, "case={source}");
            }
        }

        // Order-independence: for a legacy run without forge provenance, combining a
        // URL-less merge event and a same-slug GitHub URL event in EITHER order must:
        // - contribute `merged_prs == 0` when the run's original stage is `failed`;
        // - retain `merged_prs == 1` when the run's original stage is `merged`.
        let repos = BTreeMap::from([("alpha".to_owned(), "org/alpha".to_owned())]);
        for (stage, expected_merged_prs) in [("failed", 0_u64), ("merged", 1_u64)] {
            for url_first in [false, true] {
                let mut conn = setup_db().await;
                sqlx::query(
                    "INSERT INTO runs (id, issue_id, identifier, title, instructions, fingerprint, stage, attempt, created, updated, target_id, pr_url)
                     VALUES ('r_ord', 22, 'ORD-22', 'Order check', '', 'fp-ord', ?, 1, ?, ?, 'alpha', NULL)",
                )
                .bind(stage)
                .bind(&stamp)
                .bind(&stamp)
                .execute(&mut conn)
                .await
                .unwrap();
                let events: [Option<&str>; 2] = if url_first {
                    [Some("https://github.com/org/alpha/pull/55"), None]
                } else {
                    [None, Some("https://github.com/org/alpha/pull/55")]
                };
                for ev_url in events {
                    sqlx::query(
                        "INSERT INTO delivery_events (run_id, attempt, stage, stamp, pr_url)
                         VALUES ('r_ord', 1, 'merged', ?, ?)",
                    )
                    .bind(&stamp)
                    .bind(ev_url)
                    .execute(&mut conn)
                    .await
                    .unwrap();
                }
                let report = verified_autonomy_from_db(&mut conn, &repos, 30, None, now)
                    .await
                    .unwrap();
                assert_eq!(
                    report.overall.merged_prs, expected_merged_prs,
                    "stage={stage} url_first={url_first}"
                );
            }
        }
    }

    #[tokio::test]
    async fn autonomy_deduplicates_loc_on_retries_detects_historical_calls_and_tracks_cross_model()
    {
        let mut conn = setup_db().await;
        let now = OffsetDateTime::from_unix_timestamp(1_797_500_000).unwrap();
        let stamp = format_utc_seconds(now - time::Duration::hours(2));

        // Run 1: First-pass, unassisted, cross-model (Claude Line Cook + Codex Sous Chef), merged.
        sqlx::query(
            "INSERT INTO runs (id, issue_id, identifier, title, instructions, fingerprint, stage, attempt, created, updated, target_id)
             VALUES ('r1', 1, 'LAB-1', 'Clean fix', '', 'fp1', 'merged', 1, ?, ?, 'order-up')",
        )
        .bind(&stamp)
        .bind(&stamp)
        .execute(&mut conn)
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO coding_sessions (run_id, attempt, session, base, bundle, provider, model, preferences, deadline, coder_family)
             VALUES ('r1', 1, 's1', 'abc', '', 'kitchen-claude', 'claude-opus-5-5', '{}', 0, 'anthropic')",
        )
        .execute(&mut conn)
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO rounds (run_id, attempt, round, kind, outcome, reviewer_provider, detail)
             VALUES ('r1', 1, 1, 'full', 'pass', NULL, NULL),
                    ('r1', 1, 1, 'review', 'pass', 'kitchen-codex', '{\"reviewer\":{\"provider\":\"kitchen-codex\",\"model\":\"gpt-5.3-codex\"}}')",
        )
        .execute(&mut conn)
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO session_usage (id, target_id, run_id, attempt, role, provider, model, total_tokens, cost_usd, duration_secs, files_changed, insertions, deletions, created_at)
             VALUES ('u1', 'order-up', 'r1', 1, 'implement', 'kitchen-claude', 'claude-opus-5-5', 40000, 0.40, 120.0, 2, 70, 30, ?),
                    ('u2', 'order-up', 'r1', 1, 'review', 'kitchen-codex', 'gpt-5.3-codex', 10000, 0.10, 60.0, 0, 0, 0, ?)",
        )
        .bind(&stamp)
        .bind(&stamp)
        .execute(&mut conn)
        .await
        .unwrap();
        // Overlapping execution intervals (100s coding + nested 30s verify = 100s merged, NOT 130s).
        sqlx::query(
            "INSERT INTO execution_intervals (interval_id, kitchen_id, repo, run_id, attempt, kind, runtime, started_at_ns, finished_at_ns, last_observed_at_ns, status_rank)
             VALUES ('iv1', 'k1', 'tee8z/order-up', 'r1', 1, 'coding', 'remote', 1000000000000, 1100000000000, 1100000000000, 20),
                    ('iv2', 'k1', 'tee8z/order-up', 'r1', 1, 'verify', 'remote', 1020000000000, 1050000000000, 1050000000000, 20)",
        )
        .execute(&mut conn)
        .await
        .unwrap();

        // Run 2: Retried (attempt 2), hit `needs_you` historically before merging, cumulative diff on attempt 2.
        sqlx::query(
            "INSERT INTO runs (id, issue_id, identifier, title, instructions, fingerprint, stage, attempt, created, updated, target_id)
             VALUES ('r2', 2, 'LAB-2', 'Retried fix', '', 'fp2', 'merged', 2, ?, ?, 'order-up')",
        )
        .bind(&stamp)
        .bind(&stamp)
        .execute(&mut conn)
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO run_transitions (run_id, attempt, stage, stamp) VALUES ('r2', 1, 'needs_you', ?)",
        )
        .bind(&stamp)
        .execute(&mut conn)
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO coding_sessions (run_id, attempt, session, base, bundle, provider, model, preferences, deadline, coder_family)
             VALUES ('r2', 1, 's2a', 'abc', '', 'kitchen-claude', 'claude-opus-5-5', '{}', 0, 'anthropic'),
                    ('r2', 2, 's2b', 'abc', '', 'kitchen-claude', 'claude-opus-5-5', '{}', 0, 'anthropic')",
        )
        .execute(&mut conn)
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO rounds (run_id, attempt, round, kind, outcome, reviewer_provider, detail)
             VALUES ('r2', 1, 1, 'full', 'fail', NULL, NULL),
                    ('r2', 2, 1, 'full', 'pass', NULL, NULL),
                    ('r2', 2, 1, 'review', 'pass', 'kitchen-codex', '{\"reviewer\":{\"provider\":\"kitchen-codex\",\"model\":\"gpt-5.3-codex\"}}')",
        )
        .execute(&mut conn)
        .await
        .unwrap();
        // Attempt 1 wrote 50 LOC, attempt 2 cumulative diff is 60 LOC -> must record 60 LOC (NOT 110!),
        // while summing tokens (30k + 20k = 50k).
        sqlx::query(
            "INSERT INTO session_usage (id, target_id, run_id, attempt, role, provider, model, total_tokens, cost_usd, duration_secs, files_changed, insertions, deletions, created_at)
             VALUES ('u3', 'order-up', 'r2', 1, 'implement', 'kitchen-claude', 'claude-opus-5-5', 30000, 0.30, 120.0, 2, 40, 10, ?),
                    ('u4', 'order-up', 'r2', 2, 'implement', 'kitchen-claude', 'claude-opus-5-5', 20000, 0.20, 180.0, 3, 45, 15, ?)",
        )
        .bind(&stamp)
        .bind(&stamp)
        .execute(&mut conn)
        .await
        .unwrap();

        // Multiple runs and historical delivery records can refer to one PR.
        sqlx::query("UPDATE runs SET pr_url = 'https://github.com/tee8z/order-up/pull/7' WHERE id IN ('r1','r2')")
            .execute(&mut conn).await.unwrap();

        sqlx::query("UPDATE delivery_events SET pr_url = 'https://github.com/tee8z/order-up/pull/7' WHERE run_id = 'r1' AND stage = 'merged'")
            .execute(&mut conn).await.unwrap();

        let mut repos = BTreeMap::new();
        repos.insert("order-up".to_owned(), "tee8z/order-up".to_owned());

        let report = verified_autonomy_from_db(&mut conn, &repos, 30, None, now)
            .await
            .expect("compute autonomy report");

        let m = &report.overall;
        assert_eq!(m.terminal_runs, 2);
        assert_eq!(m.verified_merged_runs, 2);
        assert_eq!(m.merged_prs, 1);
        assert_eq!(m.runs_with_reported_cost, 2);
        assert_eq!(m.reported_cost_per_merged_pr_usd, Some(1.0));
        assert_eq!(m.first_pass_merged_runs, 1);
        assert_eq!(m.assisted_verified_runs, 1);
        // Verified LOC: r1 (70+30=100) + r2 final attempt (45+15=60) = 160 (NOT 210!)
        assert_eq!(m.verified_loc, 160);
        // Total tokens: r1 (40k+10k) + r2 (30k+20k) = 100k
        assert_eq!(m.total_tokens, 100_000);
        assert_eq!(m.verified_loc_per_1k_tokens, Some(1.6));
        // Sandbox time: r1 merged interval (100s = 1.6667m) + r2 fallback session_usage (300s = 5.0m) = 6.67m
        assert!((m.total_sandbox_minutes - 6.67).abs() < 0.02);
        assert_eq!(m.first_pass_yield, Some(0.75));
        assert_eq!(m.unassisted_rate, Some(0.5));
        assert_eq!(m.verified_autonomy_score, Some(0.375));

        assert_eq!(report.by_repository.len(), 1);
        assert_eq!(report.by_repository[0].repository, "tee8z/order-up");
        assert_eq!(report.by_pairing.len(), 1);
        assert!(report.by_pairing[0].cross_model);
    }

    #[tokio::test]
    async fn order_amendments_and_pr_owner_feedback_mark_runs_assisted() {
        let mut conn = setup_db().await;
        let now = OffsetDateTime::from_unix_timestamp(1_797_500_000).unwrap();
        let stamp = format_utc_seconds(now - time::Duration::hours(1));

        sqlx::query(
            "INSERT INTO runs (id, issue_id, identifier, title, instructions, fingerprint, stage, attempt, created, updated, target_id, order_id)
             VALUES ('r_amend', 10, 'LAB-10', 'Amended', '', 'fpa', 'merged', 1, ?, ?, 'order-up', 'ord-1'),
                    ('r_fb', 11, 'LAB-11', 'Owner PR FB', '', 'fpb', 'merged', 1, ?, ?, 'order-up', NULL)",
        )
        .bind(&stamp)
        .bind(&stamp)
        .bind(&stamp)
        .bind(&stamp)
        .execute(&mut conn)
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO rounds (run_id, attempt, round, kind, outcome)
             VALUES ('r_amend', 1, 1, 'full', 'pass'),
                    ('r_fb', 1, 1, 'full', 'pass')",
        )
        .execute(&mut conn)
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO order_amendments (id, order_id, action, from_rev, to_rev, actor, reason, at)
             VALUES ('am1', 'ord-1', 'reorder', 1, 2, 'tee8z', 'prioritize', ?)",
        )
        .bind(&stamp)
        .execute(&mut conn)
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO pr_owner_feedback (run_id, attempt, head, pr_url, owner, observed, reviews)
             VALUES ('r_fb', 1, 'deadbeef', 'https://github.com/tee8z/order-up/pull/1', 'tee8z', ?, '[]')",
        )
        .bind(&stamp)
        .execute(&mut conn)
        .await
        .unwrap();

        let report = verified_autonomy_from_db(&mut conn, &BTreeMap::new(), 30, None, now)
            .await
            .unwrap();
        assert_eq!(report.overall.verified_merged_runs, 2);
        assert_eq!(report.overall.assisted_verified_runs, 2);
        assert_eq!(report.overall.unassisted_rate, Some(0.0));
        assert_eq!(report.overall.verified_autonomy_score, Some(0.0));
    }

    #[tokio::test]
    async fn excludes_read_only_pr_review_runs_from_autonomy_totals() {
        let mut conn = setup_db().await;
        let now = OffsetDateTime::from_unix_timestamp(1_797_500_000).unwrap();
        let stamp = format_utc_seconds(now - time::Duration::hours(1));
        let repos = BTreeMap::from([("order-up".to_owned(), "tee8z/order-up".to_owned())]);

        let review_spec = r#"{"inputs":{"kind":"pr-review","pr_number":303,"pr_url":"https://github.com/tee8z/order-up/pull/303"}}"#;
        sqlx::query(
            "INSERT INTO runs (id, issue_id, identifier, title, instructions, fingerprint, stage, attempt, created, updated, target_id, pr_url, task_spec)
             VALUES ('r_code', 1, 'OU-1', 'Feature', '', 'fp-code', 'merged', 1, ?, ?, 'order-up', 'https://github.com/tee8z/order-up/pull/10', NULL),
                    ('r_rev_done', 0, 'PA-1', 'Review PR #303', '', 'fp-r1', 'done', 1, ?, ?, 'order-up', 'https://github.com/tee8z/order-up/pull/303', ?),
                    ('r_rev_cancel', 0, 'PA-2', 'Review PR #303', '', 'fp-r2', 'cancelled', 1, ?, ?, 'order-up', 'https://github.com/tee8z/order-up/pull/303', ?)",
        )
        .bind(&stamp)
        .bind(&stamp)
        .bind(&stamp)
        .bind(&stamp)
        .bind(review_spec)
        .bind(&stamp)
        .bind(&stamp)
        .bind(review_spec)
        .execute(&mut conn)
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO coding_sessions (run_id, attempt, session, base, bundle, provider, model, preferences, deadline, coder_family)
             VALUES ('r_code', 1, 's1', 'abc', '', 'kitchen-antigravity', 'gemini-4-neon-high', '{}', 0, 'google')",
        )
        .execute(&mut conn)
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO rounds (run_id, attempt, round, kind, outcome, reviewer_provider, detail)
             VALUES ('r_code', 1, 1, 'full', 'pass', NULL, NULL),
                    ('r_code', 1, 1, 'review', 'pass', 'kitchen-codex', '{\"reviewer\":{\"provider\":\"kitchen-codex\",\"model\":\"gpt-6.3-astra\"}}'),
                    ('r_rev_done', 1, 1, 'review', 'pass', 'kitchen-codex', '{\"reviewer\":{\"provider\":\"kitchen-codex\",\"model\":\"gpt-6.3-astra\"}}')",
        )
        .execute(&mut conn)
        .await
        .unwrap();

        let report = verified_autonomy_from_db(&mut conn, &repos, 30, None, now)
            .await
            .expect("compute autonomy report");

        assert_eq!(report.overall.terminal_runs, 1);
        assert_eq!(report.overall.verified_merged_runs, 1);
        assert_eq!(report.overall.unverified_merged_runs, 0);
        assert_eq!(report.overall.cancelled_runs, 0);
        assert_eq!(report.overall.verified_autonomy_score, Some(1.0));
        assert_eq!(report.by_pairing.len(), 1);
        assert_eq!(
            report.by_pairing[0].line_cook_provider,
            "kitchen-antigravity"
        );
    }

    #[test]
    fn round_detail_actors_preserves_last_key_wins_on_duplicate_json_keys() {
        let raw = r#"{"coder":{"provider":"old","provider":"new","model":"m1","model":"m2"},"reviewer":{"provider":"p1","model":"r1"},"reviewer":{"provider":"p2","model":"r2"},"checkpoint":"first","checkpoint":"second","ignored":{"deep":[1,2,3]}}"#;
        let parsed = parse_round_detail_actors(raw);
        let coder = parsed.coder.expect("coder");
        assert_eq!(coder.provider.as_deref(), Some("new"));
        assert_eq!(coder.model.as_deref(), Some("m2"));
        let reviewer = parsed.reviewer.expect("reviewer");
        assert_eq!(reviewer.provider.as_deref(), Some("p2"));
        assert_eq!(reviewer.model.as_deref(), Some("r2"));
        assert_eq!(parsed.checkpoint.as_deref(), Some("second"));
    }
}
