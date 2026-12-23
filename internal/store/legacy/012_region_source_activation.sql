-- Region-scoped source activation.
--
-- A Mykolaiv rollout selects the official JSON source while Dnipro keeps the
-- persisted miyinvertor identity. The previous single-row activation can only
-- describe one active source for every region, so this migration makes the
-- selection per region while retaining the legacy global row (region_id='')
-- as a fallback for databases and tests that have not yet recorded a region.

-- Remove both direct and view-mediated dependencies before rebuilding the table.
DROP TRIGGER IF EXISTS scope_watermarks_reactivate;
DROP TRIGGER IF EXISTS scope_watermarks_suspend;
DROP TRIGGER IF EXISTS scope_watermarks_first_publication;
DROP TRIGGER IF EXISTS scope_watermarks_first_refresh;
DROP TRIGGER IF EXISTS scope_watermarks_activate;
DROP VIEW IF EXISTS active_usable_publications;
DROP TRIGGER IF EXISTS scope_watermarks_source_insert;
DROP TRIGGER IF EXISTS scope_watermarks_source_switch;

CREATE TABLE source_activation_012 (
 id INTEGER PRIMARY KEY,
 region_id TEXT NOT NULL DEFAULT '',
 source_id TEXT NOT NULL CHECK (source_id<>''),
 activated_at TEXT NOT NULL,
 epoch INTEGER NOT NULL CHECK (epoch>0)
);
INSERT INTO source_activation_012(id,region_id,source_id,activated_at,epoch)
SELECT id,'',source_id,activated_at,epoch FROM source_activation;
DROP TABLE source_activation;
ALTER TABLE source_activation_012 RENAME TO source_activation;
CREATE UNIQUE INDEX source_activation_region ON source_activation(region_id);

CREATE VIEW active_usable_publications AS
SELECT j.* FROM publication_journal j
WHERE j.state='scheduled' AND j.stale=0 AND j.unavailable_reason=''
 AND j.source=COALESCE(
  (SELECT a.source_id FROM source_activation a WHERE a.region_id=j.region),
  (SELECT a.source_id FROM source_activation a WHERE a.region_id=''))
 AND j.seq=(
  SELECT max(s.seq) FROM publication_journal s
  WHERE s.source=j.source AND s.region=j.region AND s.operator=j.operator
   AND s.queue=j.queue AND s.date_label=j.date_label
);

-- Provenance now records the selected policy role (primary/fallback).
ALTER TABLE snapshots ADD COLUMN source_role TEXT NOT NULL DEFAULT '';

-- Health exposes the selected role, fallback reason, and catalogue evidence.
ALTER TABLE source_health ADD COLUMN source_role TEXT NOT NULL DEFAULT '';
ALTER TABLE source_health ADD COLUMN fallback_reason TEXT NOT NULL DEFAULT '';
ALTER TABLE source_health ADD COLUMN emergency_state TEXT NOT NULL DEFAULT '';
ALTER TABLE source_health ADD COLUMN gav_state TEXT NOT NULL DEFAULT '';
ALTER TABLE source_health ADD COLUMN sgav_state TEXT NOT NULL DEFAULT '';
ALTER TABLE source_health ADD COLUMN gav_fetched_at TEXT;
ALTER TABLE source_health ADD COLUMN gav_first_observed_at TEXT;
ALTER TABLE source_health ADD COLUMN sgav_fetched_at TEXT;
ALTER TABLE source_health ADD COLUMN sgav_first_observed_at TEXT;

-- A region activation seeds that region's source-local baselines. The legacy
-- global row affects only regions that have no explicit selection.
CREATE TRIGGER scope_watermarks_source_insert AFTER INSERT ON source_activation
BEGIN
 DELETE FROM scope_watermarks
 WHERE source=NEW.source_id AND (region=NEW.region_id OR
  (NEW.region_id='' AND NOT EXISTS (SELECT 1 FROM source_activation a WHERE a.region_id=scope_watermarks.region)));
 INSERT INTO scope_watermarks(profile_id,source,region,operator,queue,date_label,journal_seq,windows_json,baseline_seq,updated_at,baseline_at)
 SELECT p.id,j.source,j.region,j.operator,j.queue,j.date_label,j.seq,j.intervals_json,j.seq,NEW.activated_at,NEW.activated_at
 FROM active_usable_publications j JOIN profiles p ON (p.region_id,p.operator_id,p.queue_key)=(j.region,j.operator,j.queue)
 WHERE p.active=1 AND p.deletion_requested=0
  AND j.source=NEW.source_id
  AND (j.region=NEW.region_id OR
   (NEW.region_id='' AND NOT EXISTS (SELECT 1 FROM source_activation a WHERE a.region_id=j.region)));
END;

CREATE TRIGGER scope_watermarks_source_switch AFTER UPDATE OF source_id ON source_activation
WHEN OLD.source_id!=NEW.source_id
BEGIN
 DELETE FROM scope_watermarks
 WHERE source=NEW.source_id AND (region=NEW.region_id OR
  (NEW.region_id='' AND NOT EXISTS (SELECT 1 FROM source_activation a WHERE a.region_id=scope_watermarks.region)));
 INSERT INTO scope_watermarks(profile_id,source,region,operator,queue,date_label,journal_seq,windows_json,baseline_seq,updated_at,baseline_at)
 SELECT p.id,j.source,j.region,j.operator,j.queue,j.date_label,j.seq,j.intervals_json,j.seq,NEW.activated_at,NEW.activated_at
 FROM active_usable_publications j JOIN profiles p ON (p.region_id,p.operator_id,p.queue_key)=(j.region,j.operator,j.queue)
 WHERE p.active=1 AND p.deletion_requested=0
  AND j.source=NEW.source_id
  AND (j.region=NEW.region_id OR
   (NEW.region_id='' AND NOT EXISTS (SELECT 1 FROM source_activation a WHERE a.region_id=j.region)));
END;

-- Recreate the region-aware reactivation and suspension triggers that
-- previously consulted the single global activation row.
CREATE TRIGGER scope_watermarks_reactivate AFTER UPDATE OF region_id,operator_id,queue_key,active,deletion_requested ON profiles
WHEN OLD.region_id!=NEW.region_id OR OLD.operator_id!=NEW.operator_id OR OLD.queue_key!=NEW.queue_key
 OR OLD.active!=NEW.active OR OLD.deletion_requested!=NEW.deletion_requested
BEGIN
 DELETE FROM scope_watermarks WHERE profile_id=NEW.id AND source=COALESCE(
  (SELECT source_id FROM source_activation WHERE region_id=NEW.region_id),
  (SELECT source_id FROM source_activation WHERE region_id=''));
 INSERT INTO scope_watermarks(profile_id,source,region,operator,queue,date_label,journal_seq,windows_json,baseline_seq,updated_at,baseline_at)
 SELECT NEW.id,j.source,j.region,j.operator,j.queue,j.date_label,j.seq,j.intervals_json,j.seq,NEW.updated_at,NEW.updated_at
 FROM active_usable_publications j
 WHERE NEW.active=1 AND NEW.deletion_requested=0 AND (j.region,j.operator,j.queue)=(NEW.region_id,NEW.operator_id,NEW.queue_key);
END;

CREATE TRIGGER scope_watermarks_suspend AFTER INSERT ON publication_journal
WHEN NEW.unavailable_reason='suspended'
 AND NEW.source=COALESCE(
  (SELECT source_id FROM source_activation WHERE region_id=NEW.region),
  (SELECT source_id FROM source_activation WHERE region_id=''))
 AND NEW.seq=(SELECT max(j.seq) FROM publication_journal j
 WHERE (j.source,j.region,j.operator,j.queue,j.date_label)=(NEW.source,NEW.region,NEW.operator,NEW.queue,NEW.date_label))
BEGIN
 DELETE FROM scope_watermarks
 WHERE (source,region,operator,queue,date_label)=(NEW.source,NEW.region,NEW.operator,NEW.queue,NEW.date_label);
 UPDATE change_batches SET state='closed', close_reason='suspended'
 WHERE state!='closed' AND (source,region,operator,queue,date_label)=(NEW.source,NEW.region,NEW.operator,NEW.queue,NEW.date_label);
END;

CREATE TRIGGER scope_watermarks_first_publication AFTER INSERT ON publication_journal
WHEN NEW.state='scheduled' AND NEW.stale=0 AND NEW.unavailable_reason=''
BEGIN
 INSERT INTO scope_watermarks(profile_id,source,region,operator,queue,date_label,journal_seq,windows_json,baseline_seq,updated_at,baseline_at)
 SELECT p.id,j.source,j.region,j.operator,j.queue,j.date_label,j.seq,j.intervals_json,j.seq,j.created_at,j.created_at
 FROM active_usable_publications j JOIN profiles p ON (p.region_id,p.operator_id,p.queue_key)=(j.region,j.operator,j.queue)
 WHERE j.seq=NEW.seq AND p.active=1 AND p.deletion_requested=0
 ON CONFLICT(profile_id,source,region,operator,queue,date_label) DO NOTHING;
END;

CREATE TRIGGER scope_watermarks_first_refresh AFTER UPDATE OF stale ON publication_journal
WHEN OLD.stale=1 AND NEW.stale=0 AND NEW.state='scheduled' AND NEW.unavailable_reason=''
BEGIN
 INSERT INTO scope_watermarks(profile_id,source,region,operator,queue,date_label,journal_seq,windows_json,baseline_seq,updated_at,baseline_at)
 SELECT p.id,j.source,j.region,j.operator,j.queue,j.date_label,j.seq,j.intervals_json,j.seq,j.last_seen_at,j.last_seen_at
 FROM active_usable_publications j JOIN profiles p ON (p.region_id,p.operator_id,p.queue_key)=(j.region,j.operator,j.queue)
 WHERE j.seq=NEW.seq AND p.active=1 AND p.deletion_requested=0
 ON CONFLICT(profile_id,source,region,operator,queue,date_label) DO NOTHING;
END;

CREATE TRIGGER scope_watermarks_activate AFTER INSERT ON profiles
WHEN NEW.active=1 AND NEW.deletion_requested=0
BEGIN
 INSERT INTO scope_watermarks(profile_id,source,region,operator,queue,date_label,journal_seq,windows_json,baseline_seq,updated_at,baseline_at)
 SELECT NEW.id,j.source,j.region,j.operator,j.queue,j.date_label,j.seq,j.intervals_json,j.seq,NEW.updated_at,NEW.updated_at
 FROM active_usable_publications j
 WHERE (j.region,j.operator,j.queue)=(NEW.region_id,NEW.operator_id,NEW.queue_key);
END;
