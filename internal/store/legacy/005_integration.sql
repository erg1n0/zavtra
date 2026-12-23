-- Durable digest observations outlive replaceable snapshot records, so fetching
-- unchanged publications cannot reset the first-observation freshness bound.
CREATE TABLE snapshot_observations (
 source_id TEXT,
 region_id TEXT,
 queue_key TEXT,
 date_label TEXT,
 digest TEXT,
 first_observed_at TEXT NOT NULL,
 PRIMARY KEY (source_id,region_id,queue_key,date_label,digest)
);
ALTER TABLE profiles ADD COLUMN pause_cleared_at TEXT;
-- Hash history contains no user-identifying values; append-only triggers remain.
ALTER TABLE audit_log ADD COLUMN previous_content_hash TEXT;
-- Permanent inbox failures remain acknowledged while visible to administrators.
ALTER TABLE inbox_updates ADD COLUMN failed_at TEXT;
ALTER TABLE inbox_updates ADD COLUMN failure_reason TEXT;
