-- Refuse downgrade while an active or uncertain staging image build exists.
CREATE TEMP TABLE staging_image_build_rollback_guard (active INTEGER CHECK (active = 0));
INSERT INTO staging_image_build_rollback_guard
SELECT EXISTS(
    SELECT 1 FROM staging_image_builds
    WHERE status IN ('dispatching', 'dispatched', 'uncertain')
);
DROP TABLE staging_image_build_rollback_guard;
DROP INDEX IF EXISTS idx_staging_image_builds_build_key;
DROP INDEX IF EXISTS idx_staging_image_builds_active_build_key;
DROP TABLE IF EXISTS staging_image_builds;
DROP TABLE IF EXISTS staging_image_build_approvals;
