-- Add a monotonic integer revision column to provider_connections so CAS
-- guards cannot be defeated by same-second updated_at timestamps, clear any
-- orphaned `running` verification state associated with interrupted `verifying`
-- sessions, and fail-close prior-epoch verifying or retryable onboarding
-- sessions while preserving all unrelated onboarding history untouched.

ALTER TABLE provider_connections ADD COLUMN revision INTEGER NOT NULL DEFAULT 1;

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
