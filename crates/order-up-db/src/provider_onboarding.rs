//! Pure SQLite persistence for non-secret provider connection states and
//! operator-bound onboarding sessions (`0045_compatible_provider_onboarding`).
//!
//! No credentials, API keys, OAuth tokens, or raw authorization URLs are ever
//! written to these tables.

use std::collections::{BTreeMap, BTreeSet};

use order_up_core::provider_onboarding::{
    AuthState, CredentialOwner, EnrollmentState, InstallState, PersistedOnboardingSession,
    PersistedVerifyingSession, ProviderInstanceId, UsageState, VerificationFailure,
    VerificationFailureCategory, VerificationState,
};
use order_up_core::{format_utc_seconds, OrderUpError, Result};
use sqlx::{Row, SqliteConnection};
use time::format_description::well_known::Rfc3339;
use time::OffsetDateTime;

/// Persisted five-dimension connection record for one provider instance.
#[derive(Debug, Clone, PartialEq)]
pub struct StoredProviderConnection {
    pub provider_id: ProviderInstanceId,
    pub owner: CredentialOwner,
    pub install: InstallState,
    pub auth: AuthState,
    pub verification: VerificationState,
    pub usage: UsageState,
    pub enrollment: EnrollmentState,
    pub updated_at: String,
    pub revision: i64,
}

/// Outcome of attempting to start a new onboarding session.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CreateOnboardingSessionOutcome {
    Created,
    AlreadyActive { existing_session_id: String },
}

/// Result of operator-scoped lookup for an onboarding session.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OnboardingSessionLookup {
    Found(Box<PersistedOnboardingSession>),
    NotFound,
    OperatorMismatch,
}

/// Active executing runs blocking an unforced provider disconnect.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DisconnectBlocked {
    pub executing_count: usize,
}

/// Committed atomic disconnect details returned by the SQLite writer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DisconnectCommitted {
    pub executing_runs_in_flight: usize,
    pub dispatch_disabled: bool,
}

/// Outcome of atomically coordinating provider disconnect inside the SQLite writer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DisconnectDbOutcome {
    BlockedByActiveRuns(DisconnectBlocked),
    Disconnected(DisconnectCommitted),
}

fn db_err(err: sqlx::Error) -> OrderUpError {
    OrderUpError::Database(err.to_string())
}

fn json_err(context: &str, err: serde_json::Error) -> OrderUpError {
    OrderUpError::InvalidData(format!("{context}: {err}"))
}

fn decode_connection_row(row: &sqlx::sqlite::SqliteRow) -> Result<StoredProviderConnection> {
    let raw_id: String = row.try_get("provider_id").map_err(db_err)?;
    let raw_owner: String = row.try_get("owner").map_err(db_err)?;
    let provider_id = ProviderInstanceId::parse(&raw_id)
        .ok_or_else(|| OrderUpError::InvalidData(format!("invalid provider_id: {raw_id}")))?;
    let owner = CredentialOwner::parse(&raw_owner)
        .ok_or_else(|| OrderUpError::InvalidData(format!("invalid owner: {raw_owner}")))?;
    let install_json: String = row.try_get("install_json").map_err(db_err)?;
    let auth_json: String = row.try_get("auth_json").map_err(db_err)?;
    let verification_json: String = row.try_get("verification_json").map_err(db_err)?;
    let usage_json: String = row.try_get("usage_json").map_err(db_err)?;
    let enrollment_json: String = row.try_get("enrollment_json").map_err(db_err)?;
    let updated_at: String = row.try_get("updated_at").map_err(db_err)?;
    let revision: i64 = row.try_get("revision").map_err(db_err)?;

    Ok(StoredProviderConnection {
        provider_id,
        owner,
        install: serde_json::from_str(&install_json)
            .map_err(|e| json_err("provider_connections.install_json", e))?,
        auth: serde_json::from_str(&auth_json)
            .map_err(|e| json_err("provider_connections.auth_json", e))?,
        verification: serde_json::from_str(&verification_json)
            .map_err(|e| json_err("provider_connections.verification_json", e))?,
        usage: serde_json::from_str(&usage_json)
            .map_err(|e| json_err("provider_connections.usage_json", e))?,
        enrollment: serde_json::from_str(&enrollment_json)
            .map_err(|e| json_err("provider_connections.enrollment_json", e))?,
        updated_at,
        revision,
    })
}

pub async fn list_provider_connections(
    conn: &mut SqliteConnection,
) -> Result<Vec<StoredProviderConnection>> {
    let rows = sqlx::query(
        "SELECT provider_id, owner, install_json, auth_json, verification_json, \
         usage_json, enrollment_json, updated_at, revision \
         FROM provider_connections ORDER BY provider_id ASC",
    )
    .fetch_all(&mut *conn)
    .await
    .map_err(db_err)?;

    let mut out = Vec::with_capacity(rows.len());
    for row in &rows {
        out.push(decode_connection_row(row)?);
    }
    Ok(out)
}

pub async fn get_provider_connection(
    conn: &mut SqliteConnection,
    provider_id: &ProviderInstanceId,
) -> Result<Option<StoredProviderConnection>> {
    let row = sqlx::query(
        "SELECT provider_id, owner, install_json, auth_json, verification_json, \
         usage_json, enrollment_json, updated_at, revision \
         FROM provider_connections WHERE provider_id = ?",
    )
    .bind(provider_id.canonical_id())
    .fetch_optional(&mut *conn)
    .await
    .map_err(db_err)?;
    row.as_ref().map(decode_connection_row).transpose()
}

pub async fn upsert_provider_connection(
    conn: &mut SqliteConnection,
    record: &StoredProviderConnection,
) -> Result<i64> {
    let install_json =
        serde_json::to_string(&record.install).map_err(|e| json_err("encode install_json", e))?;
    let auth_json =
        serde_json::to_string(&record.auth).map_err(|e| json_err("encode auth_json", e))?;
    let verification_json = serde_json::to_string(&record.verification)
        .map_err(|e| json_err("encode verification_json", e))?;
    let usage_json =
        serde_json::to_string(&record.usage).map_err(|e| json_err("encode usage_json", e))?;
    let enrollment_json = serde_json::to_string(&record.enrollment)
        .map_err(|e| json_err("encode enrollment_json", e))?;

    let revision: i64 = sqlx::query_scalar(
        "INSERT INTO provider_connections \
         (provider_id, owner, install_json, auth_json, verification_json, usage_json, enrollment_json, updated_at, revision) \
         VALUES (?, ?, ?, ?, ?, ?, ?, ?, 1) \
         ON CONFLICT(provider_id) DO UPDATE SET \
           owner = excluded.owner, \
           install_json = excluded.install_json, \
           auth_json = excluded.auth_json, \
           verification_json = excluded.verification_json, \
           usage_json = excluded.usage_json, \
           enrollment_json = excluded.enrollment_json, \
           updated_at = excluded.updated_at, \
           revision = provider_connections.revision + 1 \
         RETURNING revision",
    )
    .bind(record.provider_id.canonical_id())
    .bind(record.owner.as_str())
    .bind(install_json)
    .bind(auth_json)
    .bind(verification_json)
    .bind(usage_json)
    .bind(enrollment_json)
    .bind(&record.updated_at)
    .fetch_one(&mut *conn)
    .await
    .map_err(db_err)?;
    Ok(revision)
}

/// Inserts or updates a `provider_connections` row ONLY when the stored row's
/// monotonic `revision` matches `expected_revision` (or is absent when `None`).
/// Returns `Ok(Some(new_revision))` on success, or `Ok(None)` on CAS conflict.
pub async fn upsert_provider_connection_if_revision(
    conn: &mut SqliteConnection,
    expected_revision: Option<i64>,
    record: &StoredProviderConnection,
) -> Result<Option<i64>> {
    let install_json =
        serde_json::to_string(&record.install).map_err(|e| json_err("encode install_json", e))?;
    let auth_json =
        serde_json::to_string(&record.auth).map_err(|e| json_err("encode auth_json", e))?;
    let verification_json = serde_json::to_string(&record.verification)
        .map_err(|e| json_err("encode verification_json", e))?;
    let usage_json =
        serde_json::to_string(&record.usage).map_err(|e| json_err("encode usage_json", e))?;
    let enrollment_json = serde_json::to_string(&record.enrollment)
        .map_err(|e| json_err("encode enrollment_json", e))?;

    match expected_revision {
        None => {
            let res = sqlx::query(
                "INSERT OR IGNORE INTO provider_connections \
                 (provider_id, owner, install_json, auth_json, verification_json, usage_json, enrollment_json, updated_at, revision) \
                 VALUES (?, ?, ?, ?, ?, ?, ?, ?, 1)",
            )
            .bind(record.provider_id.canonical_id())
            .bind(record.owner.as_str())
            .bind(install_json)
            .bind(auth_json)
            .bind(verification_json)
            .bind(usage_json)
            .bind(enrollment_json)
            .bind(&record.updated_at)
            .execute(&mut *conn)
            .await
            .map_err(db_err)?;
            Ok((res.rows_affected() == 1).then_some(1))
        }
        Some(expected_rev) => {
            let next_rev = expected_rev.saturating_add(1);
            let res = sqlx::query(
                "UPDATE provider_connections \
                 SET owner = ?, install_json = ?, auth_json = ?, verification_json = ?, \
                     usage_json = ?, enrollment_json = ?, updated_at = ?, revision = ? \
                 WHERE provider_id = ? AND revision = ?",
            )
            .bind(record.owner.as_str())
            .bind(install_json)
            .bind(auth_json)
            .bind(verification_json)
            .bind(usage_json)
            .bind(enrollment_json)
            .bind(&record.updated_at)
            .bind(next_rev)
            .bind(record.provider_id.canonical_id())
            .bind(expected_rev)
            .execute(&mut *conn)
            .await
            .map_err(db_err)?;
            Ok((res.rows_affected() == 1).then_some(next_rev))
        }
    }
}

fn format_unix_seconds_iso(now_unix: i64) -> String {
    OffsetDateTime::from_unix_timestamp(now_unix)
        .map(format_utc_seconds)
        .unwrap_or_else(|_| "1970-01-01T00:00:00Z".to_owned())
}

async fn has_active_unexpired_verifying_session_for_revision(
    conn: &mut SqliteConnection,
    provider_id: &str,
    running_revision: i64,
    now_unix: i64,
) -> Result<bool> {
    let found: Option<i64> = sqlx::query_scalar(
        "SELECT 1 FROM provider_onboarding_sessions \
         WHERE provider_id = ? \
           AND state = 'verifying' \
           AND expires_at > ? \
           AND json_extract(payload_json, '$.running_connection_revision') = ? \
         LIMIT 1",
    )
    .bind(provider_id)
    .bind(now_unix)
    .bind(running_revision)
    .fetch_optional(&mut *conn)
    .await
    .map_err(db_err)?;
    Ok(found.is_some())
}

async fn clear_orphaned_running_connection(
    conn: &mut SqliteConnection,
    mut record: StoredProviderConnection,
    expected_revision: i64,
    now_unix: i64,
    category: VerificationFailureCategory,
    message: &str,
) -> Result<bool> {
    if record.revision != expected_revision
        || !matches!(record.verification, VerificationState::Running { .. })
    {
        return Ok(false);
    }
    let failed_at = format_unix_seconds_iso(now_unix);
    record.verification = VerificationState::Failed(VerificationFailure {
        failed_at: failed_at.clone(),
        credential_saved: matches!(record.auth, AuthState::Connected { .. }),
        category,
        message: message.to_owned(),
    });
    record.updated_at = failed_at;
    Ok(
        upsert_provider_connection_if_revision(conn, Some(expected_revision), &record)
            .await?
            .is_some(),
    )
}

/// Marks any expired active sessions for `(provider_id, owner)` as `expired`
/// inside the caller's write transaction before checking uniqueness, and clears
/// any matching orphaned `Running` verification state on `provider_connections`
/// ONLY when its monotonic `revision` matches the expired verifying session's
/// bound `running_connection_revision` (never clobbering a newer explicit probe).
async fn expire_stale_active_sessions(
    conn: &mut SqliteConnection,
    provider_id: &str,
    owner: &str,
    now_unix: i64,
) -> Result<()> {
    let rows = sqlx::query(
        "SELECT session_id, state, payload_json FROM provider_onboarding_sessions \
         WHERE provider_id = ? AND owner = ? \
           AND state IN ('starting', 'awaiting_user', 'verifying') \
           AND expires_at <= ?",
    )
    .bind(provider_id)
    .bind(owner)
    .bind(now_unix)
    .fetch_all(&mut *conn)
    .await
    .map_err(db_err)?;

    let mut expired_verifying_revisions: BTreeSet<i64> = BTreeSet::new();
    for row in rows {
        let session_id: String = row.try_get("session_id").map_err(db_err)?;
        let prev_state: String = row.try_get("state").map_err(db_err)?;
        let payload_json: String = row.try_get("payload_json").map_err(db_err)?;
        let parsed: PersistedOnboardingSession = serde_json::from_str(&payload_json)
            .map_err(|e| json_err("provider_onboarding_sessions.payload_json", e))?;
        if prev_state == "verifying" {
            if let PersistedOnboardingSession::Verifying(PersistedVerifyingSession {
                running_connection_revision: Some(bound_rev),
                ..
            }) = &parsed
            {
                expired_verifying_revisions.insert(*bound_rev);
            }
        }
        let mut meta = parsed.meta().clone();
        meta.updated_at = now_unix.max(meta.updated_at);
        let expired = PersistedOnboardingSession::Expired { meta };
        let next_json =
            serde_json::to_string(&expired).map_err(|e| json_err("encode expired session", e))?;
        sqlx::query(
            "UPDATE provider_onboarding_sessions \
             SET state = 'expired', payload_json = ?, updated_at = ? \
             WHERE session_id = ?",
        )
        .bind(next_json)
        .bind(now_unix.max(expired.meta().updated_at))
        .bind(&session_id)
        .execute(&mut *conn)
        .await
        .map_err(db_err)?;
    }

    if !expired_verifying_revisions.is_empty() {
        if let Some(parsed_id) = ProviderInstanceId::parse(provider_id) {
            if let Some(existing) = get_provider_connection(conn, &parsed_id).await? {
                if expired_verifying_revisions.contains(&existing.revision)
                    && !has_active_unexpired_verifying_session_for_revision(
                        conn,
                        provider_id,
                        existing.revision,
                        now_unix,
                    )
                    .await?
                {
                    let orig_rev = existing.revision;
                    let _ = clear_orphaned_running_connection(
                        conn,
                        existing,
                        orig_rev,
                        now_unix,
                        VerificationFailureCategory::Other,
                        "Verification session expired before completing. Retry verification.",
                    )
                    .await?;
                }
            }
        }
    }
    Ok(())
}

/// Atomically expires stale active onboarding sessions and recovers any
/// orphaned `VerificationState::Running` rows on `provider_connections` whose
/// originating verifying session (bound by exact `running_connection_revision`)
/// expired OR whose `started_at` exceeded `stale_after_secs` without an active
/// unexpired `verifying` session owning that exact revision.
///
/// Every connection update is revision-guarded via
/// [`upsert_provider_connection_if_revision`] so a newer explicit probe,
/// disconnect, or rotation at a newer revision is never overwritten. Returns
/// the number of recovered connections.
pub async fn recover_stale_running_verifications(
    conn: &mut SqliteConnection,
    now_unix: i64,
    stale_after_secs: i64,
) -> Result<usize> {
    let stale_sessions = sqlx::query(
        "SELECT session_id, provider_id, state, payload_json FROM provider_onboarding_sessions \
         WHERE state IN ('starting', 'awaiting_user', 'verifying') \
           AND expires_at <= ?",
    )
    .bind(now_unix)
    .fetch_all(&mut *conn)
    .await
    .map_err(db_err)?;

    let mut expired_verifying_revisions: BTreeMap<String, BTreeSet<i64>> = BTreeMap::new();
    for row in stale_sessions {
        let session_id: String = row.try_get("session_id").map_err(db_err)?;
        let provider_id: String = row.try_get("provider_id").map_err(db_err)?;
        let prev_state: String = row.try_get("state").map_err(db_err)?;
        let payload_json: String = row.try_get("payload_json").map_err(db_err)?;
        let parsed: PersistedOnboardingSession = serde_json::from_str(&payload_json)
            .map_err(|e| json_err("provider_onboarding_sessions.payload_json", e))?;
        if prev_state == "verifying" {
            if let PersistedOnboardingSession::Verifying(PersistedVerifyingSession {
                running_connection_revision: Some(bound_rev),
                ..
            }) = &parsed
            {
                expired_verifying_revisions
                    .entry(provider_id)
                    .or_default()
                    .insert(*bound_rev);
            }
        }
        let mut meta = parsed.meta().clone();
        meta.updated_at = now_unix.max(meta.updated_at);
        let expired = PersistedOnboardingSession::Expired { meta };
        let next_json =
            serde_json::to_string(&expired).map_err(|e| json_err("encode expired session", e))?;
        sqlx::query(
            "UPDATE provider_onboarding_sessions \
             SET state = 'expired', payload_json = ?, updated_at = ? \
             WHERE session_id = ?",
        )
        .bind(next_json)
        .bind(now_unix.max(expired.meta().updated_at))
        .bind(&session_id)
        .execute(&mut *conn)
        .await
        .map_err(db_err)?;
    }

    let connections = list_provider_connections(conn).await?;
    let mut recovered = 0usize;
    for record in connections {
        let VerificationState::Running { ref started_at } = record.verification else {
            continue;
        };
        let canonical = record.provider_id.canonical_id();
        let current_rev = record.revision;
        if has_active_unexpired_verifying_session_for_revision(
            conn,
            &canonical,
            current_rev,
            now_unix,
        )
        .await?
        {
            continue;
        }
        let matched_expired_origin = expired_verifying_revisions
            .get(&canonical)
            .is_some_and(|revs| revs.contains(&current_rev));
        let is_timed_out = OffsetDateTime::parse(started_at, &Rfc3339)
            .map(|ts| now_unix.saturating_sub(ts.unix_timestamp()) >= stale_after_secs)
            .unwrap_or(true);
        if !matched_expired_origin && !is_timed_out {
            continue;
        }
        let (category, message) = if matched_expired_origin {
            (
                VerificationFailureCategory::Other,
                "Verification session expired before completing. Retry verification.",
            )
        } else {
            (
                VerificationFailureCategory::ProbeTimeout,
                "Verification probe did not complete before timing out. Retry verification.",
            )
        };
        if clear_orphaned_running_connection(conn, record, current_rev, now_unix, category, message)
            .await?
        {
            recovered += 1;
        }
    }

    Ok(recovered)
}

pub async fn create_onboarding_session(
    conn: &mut SqliteConnection,
    session: &PersistedOnboardingSession,
    now_unix: i64,
) -> Result<CreateOnboardingSessionOutcome> {
    let meta = session.meta();
    let provider_id = meta.provider_id.canonical_id();
    let owner = meta.owner.as_str();

    expire_stale_active_sessions(conn, &provider_id, owner, now_unix).await?;

    let existing: Option<String> = sqlx::query_scalar(
        "SELECT session_id FROM provider_onboarding_sessions \
         WHERE provider_id = ? AND owner = ? \
           AND state IN ('starting', 'awaiting_user', 'verifying') \
         LIMIT 1",
    )
    .bind(&provider_id)
    .bind(owner)
    .fetch_optional(&mut *conn)
    .await
    .map_err(db_err)?;

    if let Some(existing_session_id) = existing {
        return Ok(CreateOnboardingSessionOutcome::AlreadyActive {
            existing_session_id,
        });
    }

    let payload_json =
        serde_json::to_string(session).map_err(|e| json_err("encode onboarding session", e))?;
    sqlx::query(
        "INSERT INTO provider_onboarding_sessions \
         (session_id, operator, provider_id, owner, state, mechanism, payload_json, created_at, expires_at, updated_at) \
         VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
    )
    .bind(&meta.session_id)
    .bind(&meta.operator)
    .bind(&provider_id)
    .bind(owner)
    .bind(session.state_name())
    .bind(meta.mechanism.as_str())
    .bind(payload_json)
    .bind(meta.created_at)
    .bind(meta.expires_at)
    .bind(meta.updated_at)
    .execute(&mut *conn)
    .await
    .map_err(db_err)?;

    Ok(CreateOnboardingSessionOutcome::Created)
}

/// Reads the actual persisted `provider_onboarding_sessions` row scoped to
/// `operator` without synthesizing a transient `Expired` state from the reader
/// clock.
///
/// Reconciliation uses this persisted view so an active `verifying` row past
/// its deadline is never treated as durably terminal while a writer outage
/// prevents closing it.
pub async fn get_persisted_onboarding_session_for_operator(
    conn: &mut SqliteConnection,
    session_id: &str,
    operator: &str,
) -> Result<OnboardingSessionLookup> {
    let row = sqlx::query(
        "SELECT operator, payload_json FROM provider_onboarding_sessions WHERE session_id = ?",
    )
    .bind(session_id)
    .fetch_optional(&mut *conn)
    .await
    .map_err(db_err)?;

    let Some(row) = row else {
        return Ok(OnboardingSessionLookup::NotFound);
    };
    let stored_operator: String = row.try_get("operator").map_err(db_err)?;
    if stored_operator != operator {
        return Ok(OnboardingSessionLookup::OperatorMismatch);
    }
    let payload_json: String = row.try_get("payload_json").map_err(db_err)?;
    let parsed: PersistedOnboardingSession = serde_json::from_str(&payload_json)
        .map_err(|e| json_err("provider_onboarding_sessions.payload_json", e))?;
    Ok(OnboardingSessionLookup::Found(Box::new(parsed)))
}

pub async fn get_onboarding_session_for_operator(
    conn: &mut SqliteConnection,
    session_id: &str,
    operator: &str,
    now_unix: i64,
) -> Result<OnboardingSessionLookup> {
    let lookup = get_persisted_onboarding_session_for_operator(conn, session_id, operator).await?;
    let OnboardingSessionLookup::Found(parsed) = lookup else {
        return Ok(lookup);
    };

    if parsed.is_expirable() && now_unix >= parsed.meta().expires_at {
        let mut meta = parsed.meta().clone();
        meta.updated_at = now_unix.max(meta.updated_at);
        return Ok(OnboardingSessionLookup::Found(Box::new(
            PersistedOnboardingSession::Expired { meta },
        )));
    }
    Ok(OnboardingSessionLookup::Found(parsed))
}

pub async fn update_onboarding_session(
    conn: &mut SqliteConnection,
    expected_state: &str,
    next: &PersistedOnboardingSession,
) -> Result<bool> {
    let meta = next.meta();
    let payload_json =
        serde_json::to_string(next).map_err(|e| json_err("encode onboarding session", e))?;
    let res = sqlx::query(
        "UPDATE provider_onboarding_sessions \
         SET state = ?, payload_json = ?, updated_at = ? \
         WHERE session_id = ? AND operator = ? AND state = ?",
    )
    .bind(next.state_name())
    .bind(payload_json)
    .bind(meta.updated_at)
    .bind(&meta.session_id)
    .bind(&meta.operator)
    .bind(expected_state)
    .execute(&mut *conn)
    .await
    .map_err(db_err)?;
    Ok(res.rows_affected() == 1)
}

/// Checks inside the writer transaction that the session is still owned by
/// `operator`, in `expected_state`, unexpired against `now_unix`, AND that the
/// provider connection's monotonic `revision` still matches `expected_revision`
/// BEFORE a credential broker promotes a staged candidate.
pub async fn check_onboarding_ready_for_promotion(
    conn: &mut SqliteConnection,
    session_id: &str,
    operator: &str,
    expected_state: &str,
    provider_id: &ProviderInstanceId,
    expected_revision: Option<i64>,
    now_unix: i64,
) -> Result<bool> {
    let current_rev: Option<i64> =
        sqlx::query_scalar("SELECT revision FROM provider_connections WHERE provider_id = ?")
            .bind(provider_id.canonical_id())
            .fetch_optional(&mut *conn)
            .await
            .map_err(db_err)?;
    if current_rev != expected_revision {
        return Ok(false);
    }
    let session_ok: Option<i64> = sqlx::query_scalar(
        "SELECT 1 FROM provider_onboarding_sessions \
         WHERE session_id = ? AND operator = ? AND state = ? AND expires_at > ?",
    )
    .bind(session_id)
    .bind(operator)
    .bind(expected_state)
    .bind(now_unix)
    .fetch_optional(&mut *conn)
    .await
    .map_err(db_err)?;
    Ok(session_ok.is_some())
}

/// Atomically updates an onboarding session only when it is still in
/// `expected_state` AND unexpired (`expires_at > now_unix`).
pub async fn update_onboarding_session_if_unexpired(
    conn: &mut SqliteConnection,
    expected_state: &str,
    next: &PersistedOnboardingSession,
    now_unix: i64,
) -> Result<bool> {
    let meta = next.meta();
    let payload_json =
        serde_json::to_string(next).map_err(|e| json_err("encode onboarding session", e))?;
    let res = sqlx::query(
        "UPDATE provider_onboarding_sessions \
         SET state = ?, payload_json = ?, updated_at = ? \
         WHERE session_id = ? AND operator = ? AND state = ? AND expires_at > ?",
    )
    .bind(next.state_name())
    .bind(payload_json)
    .bind(meta.updated_at)
    .bind(&meta.session_id)
    .bind(&meta.operator)
    .bind(expected_state)
    .bind(now_unix)
    .execute(&mut *conn)
    .await
    .map_err(db_err)?;
    Ok(res.rows_affected() == 1)
}

/// Atomically verifies inside one SQLite writer transaction that:
/// 1. `provider_connections` still matches monotonic `expected_revision` (or is
///    still absent when `None`), AND
/// 2. The onboarding session is owned by `operator`, in `expected_state`, and
///    strictly unexpired (`expires_at > now_unix`).
///
/// Upserts `next_conn` and returns `Ok(Some(new_revision))`, or returns
/// `Ok(None)` without mutating `provider_connections` if either guard fails.
pub async fn save_onboarding_connection_if_unexpired(
    conn: &mut SqliteConnection,
    session_id: &str,
    operator: &str,
    expected_state: &str,
    expected_revision: Option<i64>,
    next_conn: &StoredProviderConnection,
    now_unix: i64,
) -> Result<Option<i64>> {
    let ok = check_onboarding_ready_for_promotion(
        conn,
        session_id,
        operator,
        expected_state,
        &next_conn.provider_id,
        expected_revision,
        now_unix,
    )
    .await?;
    if !ok {
        return Ok(None);
    }
    let Some(new_revision) =
        upsert_provider_connection_if_revision(conn, expected_revision, next_conn).await?
    else {
        return Ok(None);
    };
    if expected_state == "verifying"
        && matches!(next_conn.verification, VerificationState::Running { .. })
    {
        sqlx::query(
            "UPDATE provider_onboarding_sessions \
             SET payload_json = json_set(payload_json, '$.running_connection_revision', ?) \
             WHERE session_id = ? AND operator = ? AND state = 'verifying'",
        )
        .bind(new_revision)
        .bind(session_id)
        .bind(operator)
        .execute(&mut *conn)
        .await
        .map_err(db_err)?;
    }
    Ok(Some(new_revision))
}

/// Atomically finalizes a verifying onboarding session and updates the provider
/// connection ONLY if:
/// 1. The `provider_connections` row still matches monotonic `expected_revision`
///    (or is still absent when `None`), immune to same-second timestamps, AND
/// 2. The onboarding session is still owned by the operator in `expected_state`
///    and unexpired against `now_unix`.
pub async fn finalize_onboarding_activation(
    conn: &mut SqliteConnection,
    expected_state: &str,
    next_session: &PersistedOnboardingSession,
    expected_revision: Option<i64>,
    next_conn: &StoredProviderConnection,
    now_unix: i64,
) -> Result<Option<i64>> {
    let current_rev: Option<i64> =
        sqlx::query_scalar("SELECT revision FROM provider_connections WHERE provider_id = ?")
            .bind(next_conn.provider_id.canonical_id())
            .fetch_optional(&mut *conn)
            .await
            .map_err(db_err)?;

    if current_rev != expected_revision {
        return Ok(None);
    }

    let claimed =
        update_onboarding_session_if_unexpired(conn, expected_state, next_session, now_unix)
            .await?;
    if !claimed {
        return Ok(None);
    }

    upsert_provider_connection_if_revision(conn, expected_revision, next_conn).await
}

struct StrictJsonValue(serde_json::Value);

impl<'de> serde::Deserialize<'de> for StrictJsonValue {
    fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        struct StrictVisitor;

        impl<'de> serde::de::Visitor<'de> for StrictVisitor {
            type Value = StrictJsonValue;

            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("any valid JSON value without duplicate object keys")
            }

            fn visit_bool<E>(self, v: bool) -> std::result::Result<Self::Value, E> {
                Ok(StrictJsonValue(serde_json::Value::Bool(v)))
            }

            fn visit_i64<E>(self, v: i64) -> std::result::Result<Self::Value, E> {
                Ok(StrictJsonValue(serde_json::Value::Number(v.into())))
            }

            fn visit_u64<E>(self, v: u64) -> std::result::Result<Self::Value, E> {
                Ok(StrictJsonValue(serde_json::Value::Number(v.into())))
            }

            fn visit_f64<E: serde::de::Error>(self, v: f64) -> std::result::Result<Self::Value, E> {
                let num = serde_json::Number::from_f64(v)
                    .ok_or_else(|| E::custom("non-finite JSON number"))?;
                Ok(StrictJsonValue(serde_json::Value::Number(num)))
            }

            fn visit_str<E>(self, v: &str) -> std::result::Result<Self::Value, E> {
                Ok(StrictJsonValue(serde_json::Value::String(v.to_owned())))
            }

            fn visit_string<E>(self, v: String) -> std::result::Result<Self::Value, E> {
                Ok(StrictJsonValue(serde_json::Value::String(v)))
            }

            fn visit_none<E>(self) -> std::result::Result<Self::Value, E> {
                Ok(StrictJsonValue(serde_json::Value::Null))
            }

            fn visit_unit<E>(self) -> std::result::Result<Self::Value, E> {
                Ok(StrictJsonValue(serde_json::Value::Null))
            }

            fn visit_seq<A>(self, mut seq: A) -> std::result::Result<Self::Value, A::Error>
            where
                A: serde::de::SeqAccess<'de>,
            {
                let mut out = Vec::new();
                while let Some(elem) = seq.next_element::<StrictJsonValue>()? {
                    out.push(elem.0);
                }
                Ok(StrictJsonValue(serde_json::Value::Array(out)))
            }

            fn visit_map<A>(self, mut map: A) -> std::result::Result<Self::Value, A::Error>
            where
                A: serde::de::MapAccess<'de>,
            {
                let mut out = serde_json::Map::new();
                while let Some((k, v)) = map.next_entry::<String, StrictJsonValue>()? {
                    if out.contains_key(&k) {
                        return Err(serde::de::Error::custom("duplicate JSON object key"));
                    }
                    out.insert(k, v.0);
                }
                Ok(StrictJsonValue(serde_json::Value::Object(out)))
            }
        }

        deserializer.deserialize_any(StrictVisitor)
    }
}

/// Strictly parses a raw `settings.agents` JSON string, rejecting empty text,
/// non-object JSON, duplicate keys at any nesting level, and malformed
/// `revision`, `disabled`, `order`, `models`, `review_models`, or role-pin
/// entries without embedding untrusted keys or values in error messages.
///
/// Shared across `disconnect_provider_atomic`, `get_strict_agents_preferences`,
/// `begin_review_if_agents_revision`, and `remember_models_if_agents_revision`
/// so planning, authorization, and disconnect enforce one identical
/// duplicate-rejecting policy boundary.
pub fn parse_strict_agents_policy_raw(
    raw: &str,
) -> Result<(
    serde_json::Map<String, serde_json::Value>,
    order_up_core::settings::StoredAgentPreferences,
)> {
    if raw.trim().is_empty() {
        return Err(OrderUpError::InvalidData(
            "settings.agents is empty; refusing to normalize or use ambiguous preferences."
                .to_owned(),
        ));
    }
    let val = serde_json::from_str::<StrictJsonValue>(raw)
        .map(|v| v.0)
        .map_err(|_| {
            OrderUpError::InvalidData(
                "settings.agents contains invalid or duplicate-key JSON; refusing to use ambiguous preferences."
                    .to_owned(),
            )
        })?;
    let serde_json::Value::Object(obj) = val else {
        return Err(OrderUpError::InvalidData(
            "settings.agents must be a JSON object.".to_owned(),
        ));
    };

    let revision = match obj.get("revision") {
        None => 0u64,
        Some(v) => v.as_u64().ok_or_else(|| {
            OrderUpError::InvalidData(
                "settings.agents.revision must be a non-negative integer.".to_owned(),
            )
        })?,
    };

    let disabled = match obj.get("disabled") {
        None => Vec::new(),
        Some(serde_json::Value::Array(arr)) => {
            let mut out = Vec::with_capacity(arr.len());
            for item in arr {
                let s = item
                    .as_str()
                    .filter(|s| !s.trim().is_empty())
                    .ok_or_else(|| {
                        OrderUpError::InvalidData(
                            "settings.agents.disabled must contain only non-empty provider strings."
                                .to_owned(),
                        )
                    })?;
                out.push(s.to_owned());
            }
            out
        }
        Some(_) => {
            return Err(OrderUpError::InvalidData(
                "settings.agents.disabled must be a JSON array; refusing to skip dispatch restriction."
                    .to_owned(),
            ));
        }
    };

    let parse_role = |key: &str| -> Result<Option<String>> {
        match obj.get(key) {
            None | Some(serde_json::Value::Null) => Ok(None),
            Some(serde_json::Value::String(s)) if !s.trim().is_empty() => Ok(Some(s.clone())),
            Some(_) => Err(OrderUpError::InvalidData(format!(
                "settings.agents.{key} must be a non-empty string or null."
            ))),
        }
    };
    let coder = parse_role("coder")?;
    let reviewer = parse_role("reviewer")?;
    let advisor = parse_role("advisor")?;
    let recon = parse_role("recon")?;

    let order = match obj.get("order") {
        None | Some(serde_json::Value::Null) => Vec::new(),
        Some(serde_json::Value::Array(items)) => {
            let mut out = Vec::with_capacity(items.len());
            for item in items {
                let s = item
                    .as_str()
                    .filter(|s| !s.trim().is_empty())
                    .ok_or_else(|| {
                        OrderUpError::InvalidData(
                            "settings.agents.order must contain only non-empty provider strings."
                                .to_owned(),
                        )
                    })?;
                out.push(s.to_owned());
            }
            out
        }
        Some(_) => {
            return Err(OrderUpError::InvalidData(
                "settings.agents.order must be a JSON array or null.".to_owned(),
            ));
        }
    };

    let parse_model_map = |key: &str| -> Result<BTreeMap<String, String>> {
        match obj.get(key) {
            None | Some(serde_json::Value::Null) => Ok(BTreeMap::new()),
            Some(serde_json::Value::Object(entries)) => {
                let mut out = BTreeMap::new();
                for (mk, mv) in entries {
                    let s = mv.as_str().ok_or_else(|| {
                        OrderUpError::InvalidData(format!(
                            "settings.agents.{key} values must be strings."
                        ))
                    })?;
                    out.insert(mk.clone(), s.to_owned());
                }
                Ok(out)
            }
            Some(_) => Err(OrderUpError::InvalidData(format!(
                "settings.agents.{key} must be a JSON object or null."
            ))),
        }
    };
    let models = parse_model_map("models")?;
    let review_models = parse_model_map("review_models")?;

    let mut extra = BTreeMap::new();
    for (k, v) in &obj {
        if !matches!(
            k.as_str(),
            "revision"
                | "coder"
                | "reviewer"
                | "advisor"
                | "recon"
                | "order"
                | "disabled"
                | "models"
                | "review_models"
        ) {
            extra.insert(k.clone(), v.clone());
        }
    }

    let prefs = order_up_core::settings::StoredAgentPreferences {
        revision,
        coder,
        reviewer,
        advisor,
        recon,
        order,
        disabled,
        models,
        review_models,
        extra,
    };
    Ok((obj, prefs))
}

/// Reads `settings.agents` using [`parse_strict_agents_policy_raw`], rejecting
/// duplicate keys and ambiguous `revision`/`disabled`/role fields.
pub async fn get_strict_agents_preferences(
    conn: &mut SqliteConnection,
) -> Result<Option<order_up_core::settings::StoredAgentPreferences>> {
    let existing_raw: Option<String> =
        sqlx::query_scalar("SELECT value FROM settings WHERE key = 'agents'")
            .fetch_optional(&mut *conn)
            .await
            .map_err(db_err)?;
    match existing_raw.as_deref() {
        None => Ok(None),
        Some(raw) => Ok(Some(parse_strict_agents_policy_raw(raw)?.1)),
    }
}

/// Atomically checks active executing runs, strictly validates & updates
/// `settings.agents` to disable future dispatch when requested, and persists the
/// disconnected connection record (bumping its monotonic `revision`) inside one
/// SQLite writer transaction.
pub async fn disconnect_provider_atomic(
    conn: &mut SqliteConnection,
    next_conn: &StoredProviderConnection,
    check_executing_runs: bool,
    force: bool,
    disable_in_agents_policy: bool,
    now_unix: i64,
) -> Result<DisconnectDbOutcome> {
    let executing_count = if check_executing_runs {
        let mut qb = sqlx::QueryBuilder::<sqlx::Sqlite>::new(
            "SELECT COUNT(*) FROM runs WHERE cancel = 0 AND stage IN (",
        );
        {
            let mut sep = qb.separated(", ");
            for stage in crate::controller_store::EXECUTING_STAGES {
                sep.push_bind(*stage);
            }
        }
        qb.push(")");
        let count: i64 = qb
            .build_query_scalar()
            .fetch_one(&mut *conn)
            .await
            .map_err(db_err)?;
        usize::try_from(count).unwrap_or(0)
    } else {
        0
    };

    if executing_count > 0 && !force {
        return Ok(DisconnectDbOutcome::BlockedByActiveRuns(
            DisconnectBlocked { executing_count },
        ));
    }

    let canonical = next_conn.provider_id.canonical_id();
    if disable_in_agents_policy {
        let existing_raw: Option<String> =
            sqlx::query_scalar("SELECT value FROM settings WHERE key = 'agents'")
                .fetch_optional(&mut *conn)
                .await
                .map_err(db_err)?;
        let (mut obj, prefs) = match existing_raw.as_deref() {
            None => (
                serde_json::Map::new(),
                order_up_core::settings::StoredAgentPreferences::default(),
            ),
            Some(raw) => parse_strict_agents_policy_raw(raw)?,
        };
        let mut disabled = prefs.disabled;
        if !disabled.iter().any(|s| s == &canonical) {
            disabled.push(canonical.clone());
        }
        obj.insert(
            "disabled".to_owned(),
            serde_json::Value::Array(
                disabled
                    .into_iter()
                    .map(serde_json::Value::String)
                    .collect(),
            ),
        );
        for role_key in ["coder", "reviewer", "advisor", "recon"] {
            if obj.get(role_key).and_then(serde_json::Value::as_str) == Some(canonical.as_str()) {
                obj.insert(role_key.to_owned(), serde_json::Value::Null);
            }
        }
        let rev = prefs.revision.checked_add(1).ok_or_else(|| {
            OrderUpError::InvalidData("settings.agents.revision overflowed u64.".to_owned())
        })?;
        obj.insert("revision".to_owned(), serde_json::Value::from(rev));
        let encoded = serde_json::to_string(&serde_json::Value::Object(obj))
            .map_err(|e| json_err("encode settings.agents", e))?;
        sqlx::query(
            "INSERT INTO settings (key, value) VALUES ('agents', ?) \
             ON CONFLICT(key) DO UPDATE SET value = excluded.value",
        )
        .bind(encoded)
        .execute(&mut *conn)
        .await
        .map_err(db_err)?;
    }

    let _ = upsert_provider_connection(conn, next_conn).await?;

    // Atomically cancel any outstanding non-terminal onboarding sessions for this
    // provider so an awaiting or in-flight session created before disconnect cannot
    // subsequently commit Connected/Ready and undo the disconnect.
    sqlx::query(
        "UPDATE provider_onboarding_sessions \
         SET state = 'cancelled', \
             updated_at = ?, \
             payload_json = json_remove( \
                 json_set(payload_json, '$.state', 'cancelled', '$.updated_at', ?), \
                 '$.failure', \
                 '$.saved_connection_revision', \
                 '$.running_connection_revision', \
                 '$.account_label', \
                 '$.verified_at', \
                 '$.reason' \
             ) \
         WHERE provider_id = ? \
           AND state IN ('starting', 'awaiting_user', 'verifying', 'credential_saved_failed_verify')",
    )
    .bind(now_unix)
    .bind(now_unix)
    .bind(&canonical)
    .execute(&mut *conn)
    .await
    .map_err(db_err)?;

    Ok(DisconnectDbOutcome::Disconnected(DisconnectCommitted {
        executing_runs_in_flight: executing_count,
        dispatch_disabled: disable_in_agents_policy,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::OrderUpWriteDb;
    use order_up_core::provider_onboarding::{
        AuthMechanismKind, ConnectionUse, OnboardingSession, Starting, VerificationFailure,
        VerificationFailureCategory,
    };
    use tokio_util::sync::CancellationToken;

    #[tokio::test]
    async fn provider_connection_and_onboarding_session_persistence_invariants() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("onboarding.sqlite3");
        let shutdown = CancellationToken::new();
        let (wdb, writer) = OrderUpWriteDb::open(&path, 8, None).await.unwrap();
        let handle = tokio::spawn({
            let shutdown = shutdown.clone();
            async move { writer.run(shutdown).await }
        });
        let rdb = wdb.read_handle();

        let provider = ProviderInstanceId::parse("kitchen-maple").unwrap();
        let conn_row = StoredProviderConnection {
            provider_id: provider.clone(),
            owner: CredentialOwner::IsolatedCook,
            install: InstallState::Ready {
                adapter_version: Some("1.0.0".into()),
                native_version: Some("0.0.34".into()),
            },
            auth: AuthState::Connected {
                account_label: Some("Dedicated API key".into()),
                auth_method: Some("api_key".into()),
            },
            verification: VerificationState::Failed(VerificationFailure {
                failed_at: "2026-12-29T23:00:00Z".into(),
                credential_saved: true,
                category: VerificationFailureCategory::ProxyOutage,
                message: "loopback proxy unavailable".into(),
            }),
            usage: UsageState::Unsupported { reason: None },
            enrollment: EnrollmentState::Disabled,
            updated_at: "2026-12-29T23:00:00Z".into(),
            revision: 1,
        };

        let rev = wdb
            .upsert_provider_connection(conn_row.clone())
            .await
            .unwrap();
        assert_eq!(rev, 1);
        let loaded = rdb
            .get_provider_connection(provider.clone())
            .await
            .unwrap()
            .expect("stored connection");
        assert_eq!(loaded, conn_row);
        assert_eq!(rdb.list_provider_connections().await.unwrap().len(), 1);

        // Start one active session for (kitchen-maple, isolated_cook).
        let session = OnboardingSession::<Starting>::new(
            "sess-1".into(),
            "alice".into(),
            provider.clone(),
            vec![ConnectionUse::AutonomousCoding],
            AuthMechanismKind::ApiKey,
            1_000,
            1_900,
        )
        .unwrap()
        .present_challenge(1_001);
        let persisted: PersistedOnboardingSession = session.into();
        assert_eq!(
            wdb.create_onboarding_session(persisted.clone(), 1_001)
                .await
                .unwrap(),
            CreateOnboardingSessionOutcome::Created
        );

        // A second concurrent active attempt for the same credential identity is rejected.
        let dup: PersistedOnboardingSession = OnboardingSession::<Starting>::new(
            "sess-2".into(),
            "alice".into(),
            provider.clone(),
            vec![ConnectionUse::AutonomousCoding],
            AuthMechanismKind::ApiKey,
            1_010,
            1_910,
        )
        .unwrap()
        .present_challenge(1_010)
        .into();
        assert_eq!(
            wdb.create_onboarding_session(dup.clone(), 1_010)
                .await
                .unwrap(),
            CreateOnboardingSessionOutcome::AlreadyActive {
                existing_session_id: "sess-1".into()
            }
        );

        // Wrong operator cannot observe alice's session.
        assert_eq!(
            rdb.get_onboarding_session_for_operator("sess-1".into(), "bob".into(), 1_020)
                .await
                .unwrap(),
            OnboardingSessionLookup::OperatorMismatch
        );

        // Once expired, a fresh session automatically retires the stale one and succeeds.
        let fresh: PersistedOnboardingSession = OnboardingSession::<Starting>::new(
            "sess-3".into(),
            "alice".into(),
            provider,
            vec![ConnectionUse::AutonomousCoding],
            AuthMechanismKind::ApiKey,
            2_000,
            2_900,
        )
        .unwrap()
        .present_challenge(2_000)
        .into();
        assert_eq!(
            wdb.create_onboarding_session(fresh.clone(), 2_000)
                .await
                .unwrap(),
            CreateOnboardingSessionOutcome::Created
        );

        // Compare-and-swap transition prevents duplicate completions.
        let cancelled = fresh.cancel("alice", 2_010).unwrap();
        assert!(wdb
            .update_onboarding_session("awaiting_user".into(), cancelled.clone())
            .await
            .unwrap());
        assert!(!wdb
            .update_onboarding_session("awaiting_user".into(), cancelled)
            .await
            .unwrap());

        drop(wdb);
        shutdown.cancel();
        let _ = handle.await;
    }

    #[tokio::test]
    async fn same_second_revision_cas_post_expiry_guard_and_strict_agents_policy_validation() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("cas.sqlite3");
        let shutdown = CancellationToken::new();
        let (wdb, writer) = OrderUpWriteDb::open(&path, 8, None).await.unwrap();
        let handle = tokio::spawn({
            let shutdown = shutdown.clone();
            async move { writer.run(shutdown).await }
        });
        let rdb = wdb.read_handle();
        let provider = ProviderInstanceId::parse("kitchen-maple").unwrap();
        let same_ts = "2026-12-29T23:00:00Z".to_owned();

        // Initial connect at `same_ts` -> revision 1.
        let mut conn_row = StoredProviderConnection {
            provider_id: provider.clone(),
            owner: CredentialOwner::IsolatedCook,
            install: InstallState::Ready {
                adapter_version: None,
                native_version: None,
            },
            auth: AuthState::Connected {
                account_label: Some("A".into()),
                auth_method: Some("api_key".into()),
            },
            verification: VerificationState::NeverChecked,
            usage: UsageState::Unsupported { reason: None },
            enrollment: EnrollmentState::Disabled,
            updated_at: same_ts.clone(),
            revision: 0,
        };
        let rev1 = wdb
            .upsert_provider_connection(conn_row.clone())
            .await
            .unwrap();
        assert_eq!(rev1, 1);

        // Create verifying session expiring at t = 1_500.
        let verifying: PersistedOnboardingSession = OnboardingSession::<Starting>::new(
            "sess-cas".into(),
            "alice".into(),
            provider.clone(),
            vec![ConnectionUse::AutonomousCoding],
            AuthMechanismKind::ApiKey,
            1_000,
            1_500,
        )
        .unwrap()
        .present_challenge(1_001)
        .begin_verification("alice", 1_002)
        .unwrap()
        .into();
        assert_eq!(
            wdb.create_onboarding_session(verifying.clone(), 1_002)
                .await
                .unwrap(),
            CreateOnboardingSessionOutcome::Created
        );

        // Post-expiry connection save MUST be rejected atomically without mutating provider_connections.
        let mut expired_conn = conn_row.clone();
        expired_conn.auth = AuthState::Connected {
            account_label: Some("Should Not Write".into()),
            auth_method: Some("api_key".into()),
        };
        assert!(wdb
            .save_onboarding_connection_if_unexpired(
                "sess-cas".into(),
                "alice".into(),
                "verifying".into(),
                Some(rev1),
                expired_conn,
                Some(1_500),
            )
            .await
            .unwrap()
            .is_none());
        assert_eq!(
            rdb.get_provider_connection(provider.clone())
                .await
                .unwrap()
                .unwrap()
                .auth,
            AuthState::Connected {
                account_label: Some("A".into()),
                auth_method: Some("api_key".into()),
            }
        );

        // Post-expiry finalization MUST be rejected even when revision matches and state is still verifying.
        let ready = PersistedOnboardingSession::Ready {
            meta: verifying.meta().clone(),
            verified_at: same_ts.clone(),
            account_label: Some("B".into()),
        };
        assert!(wdb
            .finalize_onboarding_activation(
                "verifying".into(),
                ready.clone(),
                Some(rev1),
                conn_row.clone(),
                Some(1_500),
            )
            .await
            .unwrap()
            .is_none());

        // Same-second disconnect bumps revision to 2 while keeping identical `updated_at`.
        conn_row.auth = AuthState::Missing;
        let rev2 = wdb
            .upsert_provider_connection_if_revision(Some(rev1), conn_row.clone())
            .await
            .unwrap()
            .expect("rev1 -> rev2");
        assert_eq!(rev2, 2);

        // Activation expecting rev1 with the exact same timestamp MUST fail CAS!
        assert!(wdb
            .finalize_onboarding_activation(
                "verifying".into(),
                ready,
                Some(rev1),
                conn_row.clone(),
                Some(1_200),
            )
            .await
            .unwrap()
            .is_none());
        assert_eq!(
            rdb.get_provider_connection(provider.clone())
                .await
                .unwrap()
                .unwrap()
                .auth,
            AuthState::Missing
        );

        // Strict settings.agents validation: `disabled: null` must fail closed without overwriting.
        wdb.set_setting(
            "agents".to_owned(),
            serde_json::json!({ "disabled": null, "coder": "kitchen-codex", "revision": 5 }),
        )
        .await
        .unwrap();
        let bad_null = wdb
            .disconnect_provider_atomic(conn_row.clone(), false, true, true)
            .await;
        assert!(bad_null.is_err());
        let preserved = wdb.setting_value("agents").await.unwrap().unwrap();
        assert_eq!(preserved["coder"], "kitchen-codex");
        assert_eq!(preserved["revision"], 5);

        // Duplicate JSON keys, empty raw settings, blank role strings, invalid role types,
        // malformed revision, and invalid JSON MUST all fail closed across disconnect,
        // strict planning reads, and review-authorization transitions without overwriting
        // preferences or leaking untrusted keys/parser diagnostics into error strings.
        for bad_raw in [
            r#"{"disabled":["kitchen-codex"],"disabled":[],"revision":1}"#,
            r#"{"revision":1,"revision":2,"disabled":[]}"#,
            r#"{"secret_dup_key_leak_xyz":1,"secret_dup_key_leak_xyz":2,"disabled":[]}"#,
            "",
            "   ",
            r#"{"disabled":[],"coder":"","revision":1}"#,
            r#"{"disabled":[],"reviewer":"   ","revision":1}"#,
            r#"{"disabled":[],"advisor":123,"revision":1}"#,
            r#"{"disabled":[],"revision":"not-a-number"}"#,
            r#"{"disabled":[],"revision":-1}"#,
            r#"{"disabled":[],"revision":null}"#,
            "{bad json",
        ] {
            wdb.set_raw_setting_for_test("agents".to_owned(), bad_raw.to_owned())
                .await
                .unwrap();
            let err = wdb
                .disconnect_provider_atomic(conn_row.clone(), false, true, true)
                .await
                .unwrap_err();
            assert!(
                !err.to_string().contains("secret_dup_key_leak_xyz"),
                "disconnect error must not leak untrusted JSON keys or parser diagnostics: {err}"
            );
            let strict_err = wdb.strict_agents_preferences().await.unwrap_err();
            assert!(
                !strict_err.to_string().contains("secret_dup_key_leak_xyz"),
                "strict_agents_preferences must reject ambiguous JSON without leaking keys: {strict_err}"
            );
            let remember_err = wdb
                .remember_models_if_agents_revision(
                    ("kitchen-codex".to_owned(), "gpt-6.3-astra".to_owned()),
                    Some(1),
                )
                .await
                .unwrap_err();
            assert!(
                !remember_err.to_string().contains("secret_dup_key_leak_xyz"),
                "remember_models_if_agents_revision must reject ambiguous JSON without leaking keys: {remember_err}"
            );
            let begin_err = wdb
                .begin_review_if_agents_revision(
                    ("kitchen-codex".to_owned(), "gpt-6.3-astra".to_owned()),
                    crate::RecordRunEventRequest {
                        run_id: "nonexistent-run".to_owned(),
                        stage: "reviewing".to_owned(),
                        summary: "review".to_owned(),
                        stamp: None,
                        notice: None,
                        emit_outbox: false,
                    },
                    Some(1),
                )
                .await
                .unwrap_err();
            assert!(
                !begin_err.to_string().contains("secret_dup_key_leak_xyz"),
                "begin_review_if_agents_revision must reject ambiguous JSON without leaking keys: {begin_err}"
            );
            assert!(
                wdb.remembered_models_for_test().await.unwrap().is_empty(),
                "rejected review-authorization transition must not remember models"
            );
            let stored_raw: String = {
                use sqlx::Connection as _;
                let mut raw_conn =
                    sqlx::SqliteConnection::connect(&format!("sqlite://{}", path.display()))
                        .await
                        .unwrap();
                sqlx::query_scalar("SELECT value FROM settings WHERE key = 'agents'")
                    .fetch_one(&mut raw_conn)
                    .await
                    .unwrap()
            };
            assert_eq!(
                stored_raw, bad_raw,
                "failed disconnect must leave malformed settings.agents untouched"
            );
        }

        drop(wdb);
        shutdown.cancel();
        let _ = handle.await;
    }

    #[tokio::test]
    async fn expired_verifying_and_stale_running_verifications_recover_revision_guarded() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("recover-running.sqlite3");
        let shutdown = CancellationToken::new();
        let (wdb, writer) = OrderUpWriteDb::open(&path, 8, None).await.unwrap();
        let handle = tokio::spawn({
            let shutdown = shutdown.clone();
            async move { writer.run(shutdown).await }
        });
        let rdb = wdb.read_handle();

        let cook_codex = ProviderInstanceId::parse("kitchen-codex").unwrap();
        let cook_claude = ProviderInstanceId::parse("kitchen-claude").unwrap();
        let cook_maple = ProviderInstanceId::parse("kitchen-maple").unwrap();
        let cook_gemini = ProviderInstanceId::parse("kitchen-gemini").unwrap();
        let now_unix = wdb.now().unix_timestamp();

        // 1. Expired verifying session bound to kitchen-codex's originating Running
        //    revision via `save_onboarding_connection_if_unexpired`.
        let s1 = OnboardingSession::<Starting>::new(
            "onb_exp_verifying".to_owned(),
            "alice".to_owned(),
            cook_codex.clone(),
            vec![ConnectionUse::AutonomousCoding],
            AuthMechanismKind::DeviceCode,
            now_unix - 120,
            now_unix + 60,
        )
        .unwrap()
        .present_challenge(now_unix - 110)
        .begin_verification("alice", now_unix - 100)
        .unwrap()
        .snapshot();
        assert_eq!(
            wdb.create_onboarding_session(s1, now_unix - 100)
                .await
                .unwrap(),
            CreateOnboardingSessionOutcome::Created
        );
        let codex_running = StoredProviderConnection {
            provider_id: cook_codex.clone(),
            owner: CredentialOwner::IsolatedCook,
            install: InstallState::Ready {
                adapter_version: None,
                native_version: None,
            },
            auth: AuthState::Connected {
                account_label: Some("Codex".to_owned()),
                auth_method: Some("device_code".to_owned()),
            },
            verification: VerificationState::Running {
                started_at: format_unix_seconds_iso(now_unix - 20),
            },
            usage: UsageState::Unsupported { reason: None },
            enrollment: EnrollmentState::Enabled {
                roles: vec!["coder".to_owned()],
            },
            updated_at: format_unix_seconds_iso(now_unix - 20),
            revision: 0,
        };
        let codex_rev = wdb
            .save_onboarding_connection_if_unexpired(
                "onb_exp_verifying".to_owned(),
                "alice".to_owned(),
                "verifying".to_owned(),
                None,
                codex_running,
                Some(now_unix - 20),
            )
            .await
            .unwrap()
            .unwrap();
        wdb.expire_onboarding_session_for_test("onb_exp_verifying".to_owned())
            .await
            .unwrap();

        // 2. Timed-out explicit Running connection (no session) on kitchen-claude.
        let claude_stale = StoredProviderConnection {
            provider_id: cook_claude.clone(),
            owner: CredentialOwner::IsolatedCook,
            install: InstallState::Ready {
                adapter_version: None,
                native_version: None,
            },
            auth: AuthState::Missing,
            verification: VerificationState::Running {
                started_at: format_unix_seconds_iso(now_unix - 400),
            },
            usage: UsageState::Unsupported { reason: None },
            enrollment: EnrollmentState::Disabled,
            updated_at: format_unix_seconds_iso(now_unix - 400),
            revision: 0,
        };
        let claude_rev = wdb
            .upsert_provider_connection_if_revision(None, claude_stale)
            .await
            .unwrap()
            .unwrap();

        // 3. Fresh in-flight explicit Running connection on kitchen-maple (must stay Running).
        let maple_fresh = StoredProviderConnection {
            provider_id: cook_maple.clone(),
            owner: CredentialOwner::IsolatedCook,
            install: InstallState::Ready {
                adapter_version: None,
                native_version: None,
            },
            auth: AuthState::Connected {
                account_label: Some("Maple".to_owned()),
                auth_method: Some("api_key".to_owned()),
            },
            verification: VerificationState::Running {
                started_at: format_unix_seconds_iso(now_unix - 10),
            },
            usage: UsageState::Unsupported { reason: None },
            enrollment: EnrollmentState::Enabled {
                roles: vec!["coder".to_owned()],
            },
            updated_at: format_unix_seconds_iso(now_unix - 10),
            revision: 0,
        };
        let maple_rev = wdb
            .upsert_provider_connection_if_revision(None, maple_fresh)
            .await
            .unwrap()
            .unwrap();

        // 4. Regression for PA-48f718d0: an old expired verifying session bound to
        //    kitchen-gemini's revision 1 MUST NOT fail a newer explicit Running probe
        //    written at revision 2 (within timeout) during snapshot recovery OR
        //    `expire_stale_active_sessions`.
        let s_gem_old = OnboardingSession::<Starting>::new(
            "onb_gem_old".to_owned(),
            "alice".to_owned(),
            cook_gemini.clone(),
            vec![ConnectionUse::AutonomousCoding],
            AuthMechanismKind::ApiKey,
            now_unix - 120,
            now_unix + 60,
        )
        .unwrap()
        .present_challenge(now_unix - 110)
        .begin_verification("alice", now_unix - 100)
        .unwrap()
        .snapshot();
        assert_eq!(
            wdb.create_onboarding_session(s_gem_old, now_unix - 100)
                .await
                .unwrap(),
            CreateOnboardingSessionOutcome::Created
        );
        let gem_old_running = StoredProviderConnection {
            provider_id: cook_gemini.clone(),
            owner: CredentialOwner::IsolatedCook,
            install: InstallState::Ready {
                adapter_version: None,
                native_version: None,
            },
            auth: AuthState::Connected {
                account_label: Some("Gemini".to_owned()),
                auth_method: Some("api_key".to_owned()),
            },
            verification: VerificationState::Running {
                started_at: format_unix_seconds_iso(now_unix - 90),
            },
            usage: UsageState::Unsupported { reason: None },
            enrollment: EnrollmentState::Enabled {
                roles: vec!["coder".to_owned()],
            },
            updated_at: format_unix_seconds_iso(now_unix - 90),
            revision: 0,
        };
        let gem_old_rev = wdb
            .save_onboarding_connection_if_unexpired(
                "onb_gem_old".to_owned(),
                "alice".to_owned(),
                "verifying".to_owned(),
                None,
                gem_old_running.clone(),
                Some(now_unix - 90),
            )
            .await
            .unwrap()
            .unwrap();
        // After restart, a new explicit verification writes Running at revision 2.
        let mut gem_new_explicit = gem_old_running;
        gem_new_explicit.verification = VerificationState::Running {
            started_at: format_unix_seconds_iso(now_unix - 5),
        };
        gem_new_explicit.updated_at = format_unix_seconds_iso(now_unix - 5);
        let gem_new_rev = wdb
            .upsert_provider_connection_if_revision(Some(gem_old_rev), gem_new_explicit)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(gem_new_rev, gem_old_rev + 1);
        wdb.expire_onboarding_session_for_test("onb_gem_old".to_owned())
            .await
            .unwrap();

        let recovered = wdb.recover_stale_running_verifications(210).await.unwrap();
        assert_eq!(
            recovered, 2,
            "should recover expired verifying codex and timed-out explicit claude only (never newer gemini probe)"
        );

        let gem_after = rdb
            .get_provider_connection(cook_gemini.clone())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            gem_after.revision, gem_new_rev,
            "expiring old verifying session bound to rev 1 must not clobber newer explicit probe at rev 2"
        );
        assert!(matches!(
            gem_after.verification,
            VerificationState::Running { .. }
        ));

        let codex_after = rdb
            .get_provider_connection(cook_codex.clone())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(codex_after.revision, codex_rev + 1);
        assert!(matches!(
            codex_after.verification,
            VerificationState::Failed(ref f) if f.credential_saved
        ));
        let sess_after = rdb
            .get_onboarding_session_for_operator(
                "onb_exp_verifying".to_owned(),
                "alice".to_owned(),
                now_unix,
            )
            .await
            .unwrap();
        assert!(matches!(
            sess_after,
            OnboardingSessionLookup::Found(ref s) if s.state_name() == "expired"
        ));

        let claude_after = rdb
            .get_provider_connection(cook_claude)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(claude_after.revision, claude_rev + 1);
        assert!(matches!(
            claude_after.verification,
            VerificationState::Failed(ref f)
                if !f.credential_saved && f.category == VerificationFailureCategory::ProbeTimeout
        ));

        let maple_after = rdb
            .get_provider_connection(cook_maple)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(maple_after.revision, maple_rev);
        assert!(matches!(
            maple_after.verification,
            VerificationState::Running { .. }
        ));

        // 5. Starting a new onboarding session also expires an expired verifying
        //    session and clears ONLY its own bound Running revision (and NOT a newer
        //    explicit probe revision on another provider).
        let s2 = OnboardingSession::<Starting>::new(
            "onb_exp_create".to_owned(),
            "alice".to_owned(),
            cook_codex.clone(),
            vec![ConnectionUse::AutonomousCoding],
            AuthMechanismKind::DeviceCode,
            now_unix - 120,
            now_unix + 60,
        )
        .unwrap()
        .present_challenge(now_unix - 110)
        .begin_verification("alice", now_unix - 100)
        .unwrap()
        .snapshot();
        assert_eq!(
            wdb.create_onboarding_session(s2, now_unix - 100)
                .await
                .unwrap(),
            CreateOnboardingSessionOutcome::Created
        );
        let mut codex_running_again = codex_after;
        codex_running_again.verification = VerificationState::Running {
            started_at: format_unix_seconds_iso(now_unix - 5),
        };
        let rev_before_create = wdb
            .save_onboarding_connection_if_unexpired(
                "onb_exp_create".to_owned(),
                "alice".to_owned(),
                "verifying".to_owned(),
                Some(codex_running_again.revision),
                codex_running_again,
                Some(now_unix - 5),
            )
            .await
            .unwrap()
            .unwrap();
        wdb.expire_onboarding_session_for_test("onb_exp_create".to_owned())
            .await
            .unwrap();
        let s3 = OnboardingSession::<Starting>::new(
            "onb_fresh_after_exp".to_owned(),
            "alice".to_owned(),
            cook_codex.clone(),
            vec![ConnectionUse::AutonomousCoding],
            AuthMechanismKind::DeviceCode,
            now_unix,
            now_unix + 600,
        )
        .unwrap()
        .present_challenge(now_unix)
        .into();
        assert_eq!(
            wdb.create_onboarding_session(s3, now_unix).await.unwrap(),
            CreateOnboardingSessionOutcome::Created
        );
        let codex_final = rdb
            .get_provider_connection(cook_codex)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(codex_final.revision, rev_before_create + 1);
        assert!(matches!(
            codex_final.verification,
            VerificationState::Failed(ref f) if f.credential_saved
        ));

        // Also test `expire_stale_active_sessions` does NOT clobber a newer explicit
        // probe on kitchen-gemini when an old verifying session expires on create.
        let s_gem_old2 = OnboardingSession::<Starting>::new(
            "onb_gem_old2".to_owned(),
            "alice".to_owned(),
            cook_gemini.clone(),
            vec![ConnectionUse::AutonomousCoding],
            AuthMechanismKind::ApiKey,
            now_unix - 120,
            now_unix + 60,
        )
        .unwrap()
        .present_challenge(now_unix - 110)
        .begin_verification("alice", now_unix - 100)
        .unwrap()
        .snapshot();
        assert_eq!(
            wdb.create_onboarding_session(s_gem_old2, now_unix - 100)
                .await
                .unwrap(),
            CreateOnboardingSessionOutcome::Created
        );
        let gem_bound_rev = wdb
            .save_onboarding_connection_if_unexpired(
                "onb_gem_old2".to_owned(),
                "alice".to_owned(),
                "verifying".to_owned(),
                Some(gem_after.revision),
                gem_after.clone(),
                Some(now_unix - 10),
            )
            .await
            .unwrap()
            .unwrap();
        let gem_newer_explicit_rev = wdb
            .upsert_provider_connection_if_revision(Some(gem_bound_rev), gem_after)
            .await
            .unwrap()
            .unwrap();
        wdb.expire_onboarding_session_for_test("onb_gem_old2".to_owned())
            .await
            .unwrap();
        let s_gem_new = OnboardingSession::<Starting>::new(
            "onb_gem_new".to_owned(),
            "alice".to_owned(),
            cook_gemini.clone(),
            vec![ConnectionUse::AutonomousCoding],
            AuthMechanismKind::ApiKey,
            now_unix,
            now_unix + 600,
        )
        .unwrap()
        .present_challenge(now_unix)
        .into();
        assert_eq!(
            wdb.create_onboarding_session(s_gem_new, now_unix)
                .await
                .unwrap(),
            CreateOnboardingSessionOutcome::Created
        );
        let gem_still_running = rdb
            .get_provider_connection(cook_gemini)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            gem_still_running.revision, gem_newer_explicit_rev,
            "expire_stale_active_sessions must not fail a newer explicit Running probe"
        );
        assert!(matches!(
            gem_still_running.verification,
            VerificationState::Running { .. }
        ));

        drop(wdb);
        shutdown.cancel();
        let _ = handle.await;
    }

    #[tokio::test]
    async fn expired_saved_credential_retry_projects_expired_on_operator_read() {
        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("retry_expiry.db");
        let shutdown = CancellationToken::new();
        let (wdb, writer) = OrderUpWriteDb::open(&db_path, 8, None).await.unwrap();
        let handle = tokio::spawn({
            let shutdown = shutdown.clone();
            async move { writer.run(shutdown).await }
        });
        let rdb = wdb.read_handle();

        let cook_maple = ProviderInstanceId::parse("kitchen-maple").unwrap();
        let created_at = 1_700_000_000i64;
        let expires_at = created_at + 300;
        let retryable: PersistedOnboardingSession = OnboardingSession::<Starting>::new(
            "onb_retry_exp".to_owned(),
            "alice".to_owned(),
            cook_maple,
            vec![ConnectionUse::AutonomousCoding],
            AuthMechanismKind::ApiKey,
            created_at,
            expires_at,
        )
        .unwrap()
        .present_challenge(created_at)
        .begin_verification("alice", created_at + 10)
        .unwrap()
        .mark_verification_failed(
            VerificationFailure {
                failed_at: "2026-12-30T12:00:10Z".to_owned(),
                credential_saved: true,
                category: VerificationFailureCategory::ProxyOutage,
                message: "proxy unreachable".to_owned(),
            },
            Some(1),
            created_at + 15,
        )
        .into();

        assert_eq!(
            wdb.create_onboarding_session(retryable, created_at)
                .await
                .unwrap(),
            CreateOnboardingSessionOutcome::Created
        );

        // Before deadline: operator GET returns retryable `CredentialSavedFailedVerify`.
        let before = rdb
            .get_onboarding_session_for_operator(
                "onb_retry_exp".to_owned(),
                "alice".to_owned(),
                expires_at - 1,
            )
            .await
            .unwrap();
        assert!(matches!(
            before,
            OnboardingSessionLookup::Found(ref s)
                if matches!(**s, PersistedOnboardingSession::CredentialSavedFailedVerify(_))
        ));

        // At and after deadline: operator GET projects `Expired` so UI reconciliation
        // cannot restore an expired Retry button, while `into_retryable_verification`
        // maps that projected `Expired` session cleanly to `Expired`.
        for ts in [expires_at, expires_at + 60] {
            let after = rdb
                .get_onboarding_session_for_operator(
                    "onb_retry_exp".to_owned(),
                    "alice".to_owned(),
                    ts,
                )
                .await
                .unwrap();
            let OnboardingSessionLookup::Found(sess) = after else {
                panic!("expected Found(Expired) at ts={ts}");
            };
            assert!(
                matches!(*sess, PersistedOnboardingSession::Expired { .. }),
                "expected Expired at ts={ts}, got {sess:?}"
            );
            assert_eq!(
                sess.into_retryable_verification("alice").unwrap_err(),
                order_up_core::provider_onboarding::OnboardingTransitionError::Expired
            );
        }

        drop(wdb);
        shutdown.cancel();
        let _ = handle.await;
    }
}
