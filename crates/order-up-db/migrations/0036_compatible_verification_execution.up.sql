-- Replay-cache rows are replaceable. Join them to a single executed
-- verification without changing the exact pass identity used for publication.
-- Earlier writers leave both fields NULL, which is not training evidence.
ALTER TABLE verifier_stage_receipts ADD COLUMN execution_id TEXT;
ALTER TABLE rounds ADD COLUMN execution_id TEXT;
