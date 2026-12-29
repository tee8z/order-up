-- Additive, non-secret persistence for provider connection dimensions and
-- bounded operator-scoped onboarding sessions (Stage 2 of OUOSS-PLAN-4).
-- Never stores API keys, tokens, refresh credentials, or raw authorize URLs.

CREATE TABLE provider_connections (
    provider_id TEXT PRIMARY KEY NOT NULL CHECK (length(provider_id) > 0 AND length(provider_id) <= 128),
    owner TEXT NOT NULL CHECK (owner IN ('operator', 'isolated_cook', 'hosted_runner')),
    install_json TEXT NOT NULL,
    auth_json TEXT NOT NULL,
    verification_json TEXT NOT NULL,
    usage_json TEXT NOT NULL,
    enrollment_json TEXT NOT NULL,
    updated_at TEXT NOT NULL CHECK (length(updated_at) > 0)
) STRICT;

CREATE TABLE provider_onboarding_sessions (
    session_id TEXT PRIMARY KEY NOT NULL CHECK (length(session_id) > 0 AND length(session_id) <= 128),
    operator TEXT NOT NULL CHECK (length(operator) > 0 AND length(operator) <= 128),
    provider_id TEXT NOT NULL CHECK (length(provider_id) > 0 AND length(provider_id) <= 128),
    owner TEXT NOT NULL CHECK (owner IN ('operator', 'isolated_cook', 'hosted_runner')),
    state TEXT NOT NULL CHECK (state IN (
        'starting',
        'awaiting_user',
        'verifying',
        'ready',
        'credential_saved_failed_verify',
        'expired',
        'cancelled',
        'failed'
    )),
    mechanism TEXT NOT NULL CHECK (mechanism IN (
        'device_code',
        'browser_callback',
        'authorize_code_paste',
        'api_key',
        'setup_token',
        'unsupported'
    )),
    payload_json TEXT NOT NULL,
    created_at INTEGER NOT NULL CHECK (created_at > 0),
    expires_at INTEGER NOT NULL CHECK (expires_at > created_at),
    updated_at INTEGER NOT NULL CHECK (updated_at >= created_at)
) STRICT;

-- Enforce at most one active onboarding session per (provider_id, owner).
CREATE UNIQUE INDEX idx_provider_onboarding_active_unique
    ON provider_onboarding_sessions (provider_id, owner)
    WHERE state IN ('starting', 'awaiting_user', 'verifying');

CREATE INDEX idx_provider_onboarding_operator_updated
    ON provider_onboarding_sessions (operator, updated_at DESC);
