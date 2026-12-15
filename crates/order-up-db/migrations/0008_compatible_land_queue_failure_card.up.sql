-- Forward-compatible nullable JSON failure card for dequeued land_queue rows (LAB-133).
ALTER TABLE land_queue ADD COLUMN failure_card TEXT;
