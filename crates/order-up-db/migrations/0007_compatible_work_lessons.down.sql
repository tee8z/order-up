-- Cleanly reverse 0007_compatible_work_lessons.
DROP INDEX IF EXISTS idx_work_lessons_target_repeat_rule;
DROP INDEX IF EXISTS idx_work_lessons_target_consolidated;
DROP TABLE IF EXISTS work_lessons;
