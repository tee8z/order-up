-- One shared instance per community. Match the relay watermark even across
-- origin changes. A rename or move cannot release an approved issue.
ALTER TABLE buzz_intents ADD COLUMN lific_issue INTEGER CHECK(lific_issue > 0);
CREATE UNIQUE INDEX buzz_lific_once ON buzz_intents(lific_issue) WHERE lific_issue IS NOT NULL;
