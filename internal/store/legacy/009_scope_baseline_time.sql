-- The baseline instant does not move when journal consumption advances updated_at.
ALTER TABLE scope_watermarks ADD COLUMN baseline_at TEXT NOT NULL DEFAULT '';

-- Retain a known baseline instant for an unadvanced active miyinvertor
-- watermark. Leave legacy Ranok and already-advanced timestamps unknown.
UPDATE scope_watermarks
SET baseline_at = updated_at
WHERE source = 'miyinvertor'
 AND source = (SELECT source_id FROM source_activation WHERE id=1)
 AND journal_seq = baseline_seq;

CREATE TRIGGER scope_watermarks_source_insert AFTER INSERT ON source_activation
BEGIN
 DELETE FROM scope_watermarks WHERE source=NEW.source_id;
 INSERT INTO scope_watermarks(profile_id,source,region,operator,queue,date_label,journal_seq,windows_json,baseline_seq,updated_at,baseline_at)
 SELECT p.id,j.source,j.region,j.operator,j.queue,j.date_label,j.seq,j.intervals_json,j.seq,NEW.activated_at,NEW.activated_at
 FROM active_usable_publications j JOIN profiles p ON (p.region_id,p.operator_id,p.queue_key)=(j.region,j.operator,j.queue)
 WHERE p.active=1 AND p.deletion_requested=0;
END;

CREATE TRIGGER scope_watermarks_source_switch AFTER UPDATE OF source_id ON source_activation
WHEN OLD.source_id!=NEW.source_id
BEGIN
 DELETE FROM scope_watermarks WHERE source=NEW.source_id;
 INSERT INTO scope_watermarks(profile_id,source,region,operator,queue,date_label,journal_seq,windows_json,baseline_seq,updated_at,baseline_at)
 SELECT p.id,j.source,j.region,j.operator,j.queue,j.date_label,j.seq,j.intervals_json,j.seq,NEW.activated_at,NEW.activated_at
 FROM active_usable_publications j JOIN profiles p ON (p.region_id,p.operator_id,p.queue_key)=(j.region,j.operator,j.queue)
 WHERE p.active=1 AND p.deletion_requested=0;
END;

DROP TRIGGER scope_watermarks_first_publication;
CREATE TRIGGER scope_watermarks_first_publication AFTER INSERT ON publication_journal
WHEN NEW.state='scheduled' AND NEW.stale=0 AND NEW.unavailable_reason=''
BEGIN
 INSERT INTO scope_watermarks(profile_id,source,region,operator,queue,date_label,journal_seq,windows_json,baseline_seq,updated_at,baseline_at)
 SELECT p.id,j.source,j.region,j.operator,j.queue,j.date_label,j.seq,j.intervals_json,j.seq,j.created_at,j.created_at
 FROM active_usable_publications j JOIN profiles p ON (p.region_id,p.operator_id,p.queue_key)=(j.region,j.operator,j.queue)
 WHERE j.seq=NEW.seq AND p.active=1 AND p.deletion_requested=0
 ON CONFLICT(profile_id,source,region,operator,queue,date_label) DO NOTHING;
END;

DROP TRIGGER scope_watermarks_first_refresh;
CREATE TRIGGER scope_watermarks_first_refresh AFTER UPDATE OF stale ON publication_journal
WHEN OLD.stale=1 AND NEW.stale=0 AND NEW.state='scheduled' AND NEW.unavailable_reason=''
BEGIN
 INSERT INTO scope_watermarks(profile_id,source,region,operator,queue,date_label,journal_seq,windows_json,baseline_seq,updated_at,baseline_at)
 SELECT p.id,j.source,j.region,j.operator,j.queue,j.date_label,j.seq,j.intervals_json,j.seq,j.last_seen_at,j.last_seen_at
 FROM active_usable_publications j JOIN profiles p ON (p.region_id,p.operator_id,p.queue_key)=(j.region,j.operator,j.queue)
 WHERE j.seq=NEW.seq AND p.active=1 AND p.deletion_requested=0
 ON CONFLICT(profile_id,source,region,operator,queue,date_label) DO NOTHING;
END;

DROP TRIGGER scope_watermarks_activate;
CREATE TRIGGER scope_watermarks_activate AFTER INSERT ON profiles
WHEN NEW.active=1 AND NEW.deletion_requested=0
BEGIN
 INSERT INTO scope_watermarks(profile_id,source,region,operator,queue,date_label,journal_seq,windows_json,baseline_seq,updated_at,baseline_at)
 SELECT NEW.id,j.source,j.region,j.operator,j.queue,j.date_label,j.seq,j.intervals_json,j.seq,NEW.updated_at,NEW.updated_at
 FROM active_usable_publications j
 WHERE (j.region,j.operator,j.queue)=(NEW.region_id,NEW.operator_id,NEW.queue_key);
END;

DROP TRIGGER scope_watermarks_reactivate;
CREATE TRIGGER scope_watermarks_reactivate AFTER UPDATE OF region_id,operator_id,queue_key,active,deletion_requested ON profiles
WHEN OLD.region_id!=NEW.region_id OR OLD.operator_id!=NEW.operator_id OR OLD.queue_key!=NEW.queue_key
 OR OLD.active!=NEW.active OR OLD.deletion_requested!=NEW.deletion_requested
BEGIN
 DELETE FROM scope_watermarks WHERE profile_id=NEW.id AND source=(SELECT source_id FROM source_activation WHERE id=1);
 INSERT INTO scope_watermarks(profile_id,source,region,operator,queue,date_label,journal_seq,windows_json,baseline_seq,updated_at,baseline_at)
 SELECT NEW.id,j.source,j.region,j.operator,j.queue,j.date_label,j.seq,j.intervals_json,j.seq,NEW.updated_at,NEW.updated_at
 FROM active_usable_publications j
 WHERE NEW.active=1 AND NEW.deletion_requested=0 AND (j.region,j.operator,j.queue)=(NEW.region_id,NEW.operator_id,NEW.queue_key);
END;
