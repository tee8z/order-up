-- Revert monotonic revision column on provider_connections, clear any orphaned
-- `running` verification state associated with interrupted `verifying` sessions,
-- and fail-close any in-flight or retryable onboarding sessions bound to the
-- dropped revision epoch while preserving all unrelated onboarding history untouched.

UPDATE provider_connections
SET verification_json = '{"state":"never_checked"}'
WHERE json_extract(verification_json, '$.state') = 'running'
  AND provider_id IN (
      SELECT provider_id
      FROM provider_onboarding_sessions
      WHERE state = 'verifying'
  );

UPDATE provider_onboarding_sessions
SET state = 'expired',
    payload_json = json_remove(
        json_set(payload_json, '$.state', 'expired'),
        '$.failure',
        '$.saved_connection_revision'
    )
WHERE state IN ('verifying', 'credential_saved_failed_verify');

ALTER TABLE provider_connections DROP COLUMN revision;
