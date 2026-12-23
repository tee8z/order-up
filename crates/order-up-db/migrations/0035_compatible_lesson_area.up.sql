ALTER TABLE work_lessons ADD COLUMN area TEXT;
CREATE INDEX work_lessons_area ON work_lessons(target_id, area, created_at DESC) WHERE area IS NOT NULL;
