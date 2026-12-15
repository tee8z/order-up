-- Cleanly reverse 0006_compatible_speculative_lanes.
DROP INDEX IF EXISTS idx_land_speculative_lanes_entry;
DROP INDEX IF EXISTS idx_land_speculative_lanes_train;
DROP TABLE IF EXISTS land_speculative_lanes;
