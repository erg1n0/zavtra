CREATE TABLE snapshots (
 id TEXT PRIMARY KEY,
 source_id TEXT NOT NULL,
 region_id TEXT NOT NULL,
 operator_id TEXT NOT NULL,
 queue_key TEXT NOT NULL,
 date_label TEXT NOT NULL CHECK (length(date_label)=10 AND date_label GLOB '[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9]'),
 publication_state TEXT NOT NULL CHECK (publication_state IN ('scheduled','no_scheduled_outages','unpublished','unknown')),
 fetched_at TEXT NOT NULL,
 published_at TEXT,
 has_published_at INTEGER NOT NULL DEFAULT 0 CHECK (has_published_at IN (0,1)),
 first_observed_at TEXT NOT NULL,
 payload_version TEXT NOT NULL,
 canonical_digest TEXT NOT NULL,
 offset_mismatch INTEGER NOT NULL DEFAULT 0 CHECK (offset_mismatch IN (0,1)),
 stale INTEGER NOT NULL DEFAULT 0 CHECK (stale IN (0,1)),
 CHECK ((has_published_at=0 AND published_at IS NULL) OR (has_published_at=1 AND published_at IS NOT NULL)),
 UNIQUE (source_id,region_id,operator_id,queue_key,date_label,canonical_digest),
 FOREIGN KEY (region_id,operator_id,queue_key) REFERENCES queues(region_id,operator_id,queue_key)
);
CREATE TABLE intervals (
 snapshot_id TEXT NOT NULL REFERENCES snapshots(id) ON DELETE CASCADE,
 interval_id TEXT NOT NULL,
 queue_key TEXT NOT NULL,
 date_label TEXT NOT NULL,
 start_utc TEXT NOT NULL CHECK (length(start_utc)>=20 AND substr(start_utc,11,1)='T' AND substr(start_utc,-1)='Z' AND julianday(start_utc) IS NOT NULL),
 end_utc TEXT NOT NULL CHECK (length(end_utc)>=20 AND substr(end_utc,11,1)='T' AND substr(end_utc,-1)='Z' AND julianday(end_utc) IS NOT NULL),
 certainty TEXT NOT NULL CHECK (certainty IN ('definite','possible')),
 CHECK (julianday(end_utc)>julianday(start_utc)),
 PRIMARY KEY (snapshot_id,interval_id)
);
CREATE TABLE source_health (
 source_id TEXT NOT NULL,
 region_id TEXT NOT NULL REFERENCES regions(id),
 last_success_at TEXT,
 consecutive_failures INTEGER NOT NULL DEFAULT 0 CHECK (consecutive_failures>=0),
 error_class TEXT NOT NULL DEFAULT '',
 payload_version TEXT NOT NULL DEFAULT '',
 declared INTEGER NOT NULL DEFAULT 0 CHECK (declared IN (0,1)),
 enabled INTEGER NOT NULL DEFAULT 0 CHECK (enabled IN (0,1)),
 mapping_gaps TEXT NOT NULL DEFAULT '[]',
 stale INTEGER NOT NULL DEFAULT 1 CHECK (stale IN (0,1)),
 incompatible INTEGER NOT NULL DEFAULT 0 CHECK (incompatible IN (0,1)),
 PRIMARY KEY (source_id,region_id)
);
