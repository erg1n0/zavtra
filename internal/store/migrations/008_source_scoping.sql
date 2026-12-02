CREATE TABLE source_activation (
 id INTEGER PRIMARY KEY CHECK (id=1),
 source_id TEXT NOT NULL CHECK (source_id<>''),
 activated_at TEXT NOT NULL,
 epoch INTEGER NOT NULL CHECK (epoch>0)
);

ALTER TABLE snapshots ADD COLUMN unavailable_reason TEXT NOT NULL DEFAULT '';
ALTER TABLE publication_journal ADD COLUMN unavailable_reason TEXT NOT NULL DEFAULT '';

CREATE TABLE snapshot_observations_008 (
 source_id TEXT,
 region_id TEXT,
 operator_id TEXT NOT NULL,
 queue_key TEXT,
 date_label TEXT,
 digest TEXT,
 first_observed_at TEXT NOT NULL,
 PRIMARY KEY (source_id,region_id,operator_id,queue_key,date_label,digest)
);
INSERT INTO snapshot_observations_008
SELECT o.source_id,o.region_id,COALESCE((
 SELECT CASE WHEN count(DISTINCT s.operator_id)=1 THEN min(s.operator_id) END
 FROM snapshots s WHERE s.source_id=o.source_id AND s.region_id=o.region_id
 AND s.queue_key=o.queue_key AND s.date_label=o.date_label AND s.canonical_digest=o.digest
),'unattributed'),o.queue_key,o.date_label,o.digest,o.first_observed_at
FROM snapshot_observations o;
DROP TABLE snapshot_observations;
ALTER TABLE snapshot_observations_008 RENAME TO snapshot_observations;

CREATE TABLE source_health_008 (
 source_id TEXT NOT NULL,
 region_id TEXT NOT NULL REFERENCES regions(id),
 operator_id TEXT NOT NULL DEFAULT 'unattributed',
 last_success_at TEXT,
 consecutive_failures INTEGER NOT NULL DEFAULT 0 CHECK (consecutive_failures>=0),
 error_class TEXT NOT NULL DEFAULT '',
 payload_version TEXT NOT NULL DEFAULT '',
 declared INTEGER NOT NULL DEFAULT 0 CHECK (declared IN (0,1)),
 enabled INTEGER NOT NULL DEFAULT 0 CHECK (enabled IN (0,1)),
 mapping_gaps TEXT NOT NULL DEFAULT '[]',
 stale INTEGER NOT NULL DEFAULT 1 CHECK (stale IN (0,1)),
 incompatible INTEGER NOT NULL DEFAULT 0 CHECK (incompatible IN (0,1)),
 incompatible_count INTEGER NOT NULL DEFAULT 0 CHECK (incompatible_count>=0),
 unavailable_reason TEXT NOT NULL DEFAULT '',
 PRIMARY KEY (source_id,region_id,operator_id)
);
INSERT INTO source_health_008(source_id,region_id,last_success_at,consecutive_failures,error_class,payload_version,declared,enabled,mapping_gaps,stale,incompatible)
SELECT source_id,region_id,last_success_at,consecutive_failures,error_class,payload_version,declared,enabled,mapping_gaps,stale,incompatible
FROM source_health;
DROP TABLE source_health;
ALTER TABLE source_health_008 RENAME TO source_health;

DROP TRIGGER scope_watermarks_first_publication;
DROP TRIGGER scope_watermarks_activate;
DROP TRIGGER scope_watermarks_reactivate;
CREATE TABLE scope_watermarks_008 (
 profile_id TEXT NOT NULL REFERENCES profiles(id) ON DELETE CASCADE,
 source TEXT NOT NULL,
 region TEXT NOT NULL,
 operator TEXT NOT NULL,
 queue TEXT NOT NULL,
 date_label TEXT NOT NULL,
 journal_seq INTEGER NOT NULL,
 windows_json TEXT NOT NULL,
 baseline_seq INTEGER NOT NULL,
 updated_at TEXT NOT NULL,
 PRIMARY KEY (profile_id,source,region,operator,queue,date_label)
);
-- Pre-008 ran only Ranok. If the original anchor survives, keep its source
-- even on a database with additional historical streams.
INSERT INTO scope_watermarks_008
SELECT w.profile_id,coalesce(j.source,'ranok'),w.region,w.operator,w.queue,w.date_label,w.journal_seq,w.windows_json,w.baseline_seq,w.updated_at
FROM scope_watermarks w LEFT JOIN publication_journal j ON j.seq=w.journal_seq;
DROP TABLE scope_watermarks;
ALTER TABLE scope_watermarks_008 RENAME TO scope_watermarks;

-- Select the newest entry of the active stream *before* applying usability.
CREATE VIEW active_usable_publications AS
SELECT j.* FROM publication_journal j JOIN source_activation a ON a.id=1 AND a.source_id=j.source
WHERE j.state='scheduled' AND j.stale=0 AND j.unavailable_reason='' AND j.seq=(
 SELECT max(s.seq) FROM publication_journal s
 WHERE s.source=j.source AND s.region=j.region AND s.operator=j.operator AND s.queue=j.queue AND s.date_label=j.date_label
);

CREATE TRIGGER scope_watermarks_first_publication AFTER INSERT ON publication_journal
WHEN NEW.state='scheduled' AND NEW.stale=0 AND NEW.unavailable_reason=''
BEGIN
 INSERT INTO scope_watermarks(profile_id,source,region,operator,queue,date_label,journal_seq,windows_json,baseline_seq,updated_at)
 SELECT p.id,j.source,j.region,j.operator,j.queue,j.date_label,j.seq,j.intervals_json,j.seq,j.created_at
 FROM active_usable_publications j JOIN profiles p ON p.region_id=j.region AND p.operator_id=j.operator AND p.queue_key=j.queue
 WHERE j.seq=NEW.seq AND p.active=1 AND p.deletion_requested=0
 ON CONFLICT(profile_id,source,region,operator,queue,date_label) DO NOTHING;
END;

-- An identical refetch can be the first usable acceptance of a stale entry.
CREATE TRIGGER scope_watermarks_first_refresh AFTER UPDATE OF stale ON publication_journal
WHEN OLD.stale=1 AND NEW.stale=0 AND NEW.state='scheduled' AND NEW.unavailable_reason=''
BEGIN
 INSERT INTO scope_watermarks(profile_id,source,region,operator,queue,date_label,journal_seq,windows_json,baseline_seq,updated_at)
 SELECT p.id,j.source,j.region,j.operator,j.queue,j.date_label,j.seq,j.intervals_json,j.seq,j.last_seen_at
 FROM active_usable_publications j JOIN profiles p ON p.region_id=j.region AND p.operator_id=j.operator AND p.queue_key=j.queue
 WHERE j.seq=NEW.seq AND p.active=1 AND p.deletion_requested=0
 ON CONFLICT(profile_id,source,region,operator,queue,date_label) DO NOTHING;
END;

CREATE TRIGGER scope_watermarks_activate AFTER INSERT ON profiles
WHEN NEW.active=1 AND NEW.deletion_requested=0
BEGIN
 INSERT INTO scope_watermarks(profile_id,source,region,operator,queue,date_label,journal_seq,windows_json,baseline_seq,updated_at)
 SELECT NEW.id,j.source,j.region,j.operator,j.queue,j.date_label,j.seq,j.intervals_json,j.seq,NEW.updated_at
 FROM active_usable_publications j
 WHERE j.region=NEW.region_id AND j.operator=NEW.operator_id AND j.queue=NEW.queue_key;
END;

CREATE TRIGGER scope_watermarks_reactivate AFTER UPDATE OF region_id,operator_id,queue_key,active,deletion_requested ON profiles
WHEN OLD.region_id!=NEW.region_id OR OLD.operator_id!=NEW.operator_id OR OLD.queue_key!=NEW.queue_key
 OR OLD.active!=NEW.active OR OLD.deletion_requested!=NEW.deletion_requested
BEGIN
 DELETE FROM scope_watermarks WHERE profile_id=NEW.id AND source=(SELECT source_id FROM source_activation WHERE id=1);
 INSERT INTO scope_watermarks(profile_id,source,region,operator,queue,date_label,journal_seq,windows_json,baseline_seq,updated_at)
 SELECT NEW.id,j.source,j.region,j.operator,j.queue,j.date_label,j.seq,j.intervals_json,j.seq,NEW.updated_at
 FROM active_usable_publications j
 WHERE NEW.active=1 AND NEW.deletion_requested=0 AND j.region=NEW.region_id AND j.operator=NEW.operator_id AND j.queue=NEW.queue_key;
END;

-- Preserve every dependency and legacy claim while widening the intent state
-- constraint. Drop originals from leaf to root with foreign keys still on.
CREATE TABLE intents_008 (
 id TEXT PRIMARY KEY,
 dedup_key TEXT NOT NULL UNIQUE,
 user_id INTEGER NOT NULL REFERENCES users(id) ON DELETE CASCADE,
 profile_id TEXT REFERENCES profiles(id) ON DELETE CASCADE,
 kind TEXT NOT NULL,
 payload TEXT NOT NULL,
 payload_hash TEXT NOT NULL DEFAULT '',
 state TEXT NOT NULL DEFAULT 'pending' CHECK (state IN ('pending','processing','sending','held','sent','cancelled','expired','failed','uncertain','skipped','blocked')),
 not_before TEXT NOT NULL,
 expires_at TEXT NOT NULL,
 created_at TEXT NOT NULL,
 updated_at TEXT NOT NULL,
 source_id TEXT NOT NULL DEFAULT '',
 source_epoch INTEGER NOT NULL DEFAULT 0 CHECK (source_epoch>=0),
 semantic_subject TEXT,
 send_started_at TEXT,
 provenance_origin TEXT NOT NULL DEFAULT 'unknown' CHECK (provenance_origin IN ('payload','batch','inferred','unknown')),
 blocking_intent_id TEXT
);
-- The migration runner backfills source and subject in this transaction using
-- the same subject builder as live alerts, after preserving the legacy rows.
INSERT INTO intents_008(id,dedup_key,user_id,profile_id,kind,payload,payload_hash,state,not_before,expires_at,created_at,updated_at)
SELECT id,dedup_key,user_id,profile_id,kind,payload,payload_hash,state,not_before,expires_at,created_at,updated_at
FROM intents;

CREATE TABLE deliveries_008 (
 id TEXT PRIMARY KEY,
 intent_id TEXT NOT NULL UNIQUE REFERENCES intents_008(id) ON DELETE CASCADE,
 user_id INTEGER NOT NULL REFERENCES users(id) ON DELETE CASCADE,
 chat_id INTEGER NOT NULL,
 state TEXT NOT NULL DEFAULT 'pending' CHECK (state IN ('pending','in_flight','sent','failed','uncertain','cancelled','skipped','blocked')),
 telegram_message_id INTEGER,
 claimed_by TEXT,
 claimed_until TEXT,
 next_attempt_at TEXT,
 created_at TEXT NOT NULL,
 updated_at TEXT NOT NULL,
 sent_at TEXT
);
INSERT INTO deliveries_008 SELECT * FROM deliveries;
CREATE TABLE delivery_attempts_008 (
 id TEXT PRIMARY KEY,
 delivery_id TEXT NOT NULL REFERENCES deliveries_008(id) ON DELETE CASCADE,
 attempt INTEGER NOT NULL CHECK (attempt>0),
 started_at TEXT NOT NULL,
 finished_at TEXT,
 outcome TEXT NOT NULL,
 error_class TEXT NOT NULL DEFAULT '',
 retry_after_seconds INTEGER,
 UNIQUE (delivery_id,attempt)
);
INSERT INTO delivery_attempts_008 SELECT * FROM delivery_attempts;
CREATE TABLE announcement_recipients_008 (
 announcement_id TEXT NOT NULL REFERENCES announcements(id) ON DELETE CASCADE,
 user_id INTEGER NOT NULL REFERENCES users(id) ON DELETE CASCADE,
 intent_id TEXT UNIQUE REFERENCES intents_008(id) ON DELETE SET NULL,
 state TEXT NOT NULL DEFAULT 'pending',
 updated_at TEXT NOT NULL,
 PRIMARY KEY (announcement_id,user_id)
);
INSERT INTO announcement_recipients_008 SELECT * FROM announcement_recipients;
DROP TABLE announcement_recipients;
DROP TABLE delivery_attempts;
DROP TABLE deliveries;
DROP TABLE intents;
ALTER TABLE intents_008 RENAME TO intents;
ALTER TABLE deliveries_008 RENAME TO deliveries;
ALTER TABLE delivery_attempts_008 RENAME TO delivery_attempts;
ALTER TABLE announcement_recipients_008 RENAME TO announcement_recipients;
CREATE INDEX intents_dispatch ON intents(state,not_before);
CREATE INDEX deliveries_dispatch ON deliveries(state,next_attempt_at);
CREATE INDEX intents_semantic_subject ON intents(profile_id,kind,semantic_subject,state) WHERE semantic_subject IS NOT NULL;
CREATE INDEX intents_blocking_intent ON intents(blocking_intent_id) WHERE blocking_intent_id IS NOT NULL;

DROP INDEX change_batches_unresolved_scope;
CREATE UNIQUE INDEX change_batches_unresolved_scope ON change_batches(profile_id,source,region,operator,queue,date_label) WHERE state != 'closed';

-- The next usable publication after an explicit suspension is a new baseline.
-- Ordinary unknown, stale, or unpublished revisions do not reset a baseline.
CREATE TRIGGER scope_watermarks_suspend AFTER INSERT ON publication_journal
WHEN NEW.unavailable_reason='suspended' AND NEW.source=(SELECT source_id FROM source_activation WHERE id=1)
 AND NEW.seq=(SELECT max(j.seq) FROM publication_journal j
 WHERE (j.source,j.region,j.operator,j.queue,j.date_label)=(NEW.source,NEW.region,NEW.operator,NEW.queue,NEW.date_label))
BEGIN
 DELETE FROM scope_watermarks
 WHERE (source,region,operator,queue,date_label)=(NEW.source,NEW.region,NEW.operator,NEW.queue,NEW.date_label);
 UPDATE change_batches SET state='closed', close_reason='suspended'
 WHERE state!='closed' AND (source,region,operator,queue,date_label)=(NEW.source,NEW.region,NEW.operator,NEW.queue,NEW.date_label);
END;
