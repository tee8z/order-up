//! Pure SQLite persistence for non-secret provider connection states and
//! operator-bound onboarding sessions (`0045_compatible_provider_onboarding`).
//!
//! No credentials, API keys, OAuth tokens, or raw authorization URLs are ever
//! written to these tables.

use order_up_core::provider_onboarding::{
    AuthState, CredentialOwner, EnrollmentState, InstallState, PersistedOnboardingSession,
    ProviderInstanceId, UsageState, VerificationState,
};
use order_up_core::{OrderUpError, Result};
use sqlx::{Row, SqliteConnection};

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
    })
}

pub async fn list_provider_connections(
    conn: &mut SqliteConnection,
) -> Result<Vec<StoredProviderConnection>> {
    let rows = sqlx::query(
        "SELECT provider_id, owner, install_json, auth_json, verification_json, \
         usage_json, enrollment_json, updated_at \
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
         usage_json, enrollment_json, updated_at \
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
) -> Result<()> {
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

    sqlx::query(
        "INSERT INTO provider_connections \
         (provider_id, owner, install_json, auth_json, verification_json, usage_json, enrollment_json, updated_at) \
         VALUES (?, ?, ?, ?, ?, ?, ?, ?) \
         ON CONFLICT(provider_id) DO UPDATE SET \
           owner = excluded.owner, \
           install_json = excluded.install_json, \
           auth_json = excluded.auth_json, \
           verification_json = excluded.verification_json, \
           usage_json = excluded.usage_json, \
           enrollment_json = excluded.enrollment_json, \
           updated_at = excluded.updated_at",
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
    Ok(())
}

/// Marks any expired active sessions for `(provider_id, owner)` as `expired`
/// inside the caller's write transaction before checking uniqueness.
async fn expire_stale_active_sessions(
    conn: &mut SqliteConnection,
    provider_id: &str,
    owner: &str,
    now_unix: i64,
) -> Result<()> {
    let rows = sqlx::query(
        "SELECT session_id, payload_json FROM provider_onboarding_sessions \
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

    for row in rows {
        let session_id: String = row.try_get("session_id").map_err(db_err)?;
        let payload_json: String = row.try_get("payload_json").map_err(db_err)?;
        let parsed: PersistedOnboardingSession = serde_json::from_str(&payload_json)
            .map_err(|e| json_err("provider_onboarding_sessions.payload_json", e))?;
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
    Ok(())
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

pub async fn get_onboarding_session_for_operator(
    conn: &mut SqliteConnection,
    session_id: &str,
    operator: &str,
    now_unix: i64,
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

    if parsed.is_active() && now_unix >= parsed.meta().expires_at {
        let mut meta = parsed.meta().clone();
        meta.updated_at = now_unix.max(meta.updated_at);
        return Ok(OnboardingSessionLookup::Found(Box::new(
            PersistedOnboardingSession::Expired { meta },
        )));
    }
    Ok(OnboardingSessionLookup::Found(Box::new(parsed)))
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
        };

        wdb.upsert_provider_connection(conn_row.clone())
            .await
            .unwrap();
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
}
