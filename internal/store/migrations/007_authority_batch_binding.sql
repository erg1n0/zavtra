-- Bind scope watermarks and batches to exact confirmed operator authority.
ALTER TABLE scope_watermarks ADD COLUMN authority_epoch INTEGER NOT NULL DEFAULT 0 CHECK(authority_epoch>=0);
ALTER TABLE scope_watermarks ADD COLUMN authority_generation INTEGER NOT NULL DEFAULT 0 CHECK(authority_generation>=0);
ALTER TABLE change_batches ADD COLUMN authority_epoch INTEGER NOT NULL DEFAULT 0 CHECK(authority_epoch>=0);
ALTER TABLE change_batches ADD COLUMN authority_generation INTEGER NOT NULL DEFAULT 0 CHECK(authority_generation>=0);
ALTER TABLE batch_events ADD COLUMN authority_epoch INTEGER NOT NULL DEFAULT 0 CHECK(authority_epoch>=0);
ALTER TABLE batch_events ADD COLUMN authority_generation INTEGER NOT NULL DEFAULT 0 CHECK(authority_generation>=0);

DROP TRIGGER scope_watermarks_source_insert;
DROP TRIGGER scope_watermarks_source_switch;
DROP TRIGGER scope_watermarks_reactivate;
DROP TRIGGER scope_watermarks_suspend;
DROP TRIGGER scope_watermarks_first_publication;
DROP TRIGGER scope_watermarks_first_refresh;
DROP TRIGGER scope_watermarks_activate;
DROP VIEW active_usable_publications;

CREATE VIEW active_usable_publications AS
SELECT j.* FROM publication_journal j
JOIN current_operator_observation a ON (a.region_id,a.operator_id,a.source_id)=(j.region,j.operator,j.source)
WHERE j.state='scheduled' AND j.stale=0 AND j.unavailable_reason=''
 AND EXISTS (SELECT 1 FROM operator_observation_publication_snapshots s WHERE s.observation_id=a.observation_id AND s.journal_seq=j.seq)
 AND j.seq=(SELECT max(j2.seq) FROM publication_journal j2 JOIN operator_observation_publication_snapshots s2 ON s2.journal_seq=j2.seq
  WHERE s2.observation_id=a.observation_id AND j2.source=j.source AND j2.region=j.region AND j2.operator=j.operator AND j2.queue=j.queue AND j2.date_label=j.date_label
   AND j2.state='scheduled' AND j2.stale=0 AND j2.unavailable_reason='');

-- Seed or re-baseline a scope watermark only from the exact confirmed
-- observation linked to the active activation. An authority change overwrites
-- an obsolete authority's baseline at the first usable publication; a same
-- authority refresh only fills missing dates.
CREATE TRIGGER scope_watermarks_authority_activation_insert AFTER INSERT ON operator_activation
WHEN NEW.observation_id IS NOT NULL BEGIN
 INSERT INTO scope_watermarks(profile_id,source,region,operator,queue,date_label,journal_seq,windows_json,baseline_seq,updated_at,baseline_at,authority_epoch,authority_generation)
 SELECT p.id,s.source,s.region,s.operator,s.queue,s.date_label,s.journal_seq,s.intervals_json,s.journal_seq,s.created_at,s.created_at,NEW.epoch,NEW.generation
 FROM operator_observation_publication_snapshots s
 JOIN profiles p ON (p.region_id,p.operator_id,p.queue_key)=(s.region,s.operator,s.queue)
 JOIN regions r ON r.id=NEW.region_id AND r.enabled=1
 JOIN operator_policy op ON (op.region_id,op.operator_id,op.generation)=(NEW.region_id,NEW.operator_id,NEW.generation)
 WHERE s.observation_id=NEW.observation_id AND s.source=NEW.source_id AND s.region=NEW.region_id AND s.operator=NEW.operator_id
  AND s.state='scheduled' AND s.stale=0 AND s.unavailable_reason=''
  AND p.active=1 AND p.deletion_requested=0
  AND s.journal_seq=(SELECT max(s2.journal_seq) FROM operator_observation_publication_snapshots s2
   WHERE s2.observation_id=s.observation_id AND s2.source=s.source AND s2.region=s.region AND s2.operator=s.operator AND s2.queue=s.queue AND s2.date_label=s.date_label
    AND s2.state='scheduled' AND s2.stale=0 AND s2.unavailable_reason='')
 ON CONFLICT(profile_id,source,region,operator,queue,date_label) DO UPDATE SET
  journal_seq=excluded.journal_seq,windows_json=excluded.windows_json,baseline_seq=excluded.baseline_seq,
  updated_at=excluded.updated_at,baseline_at=excluded.baseline_at,
  authority_epoch=excluded.authority_epoch,authority_generation=excluded.authority_generation
 WHERE scope_watermarks.authority_epoch<>excluded.authority_epoch OR scope_watermarks.authority_generation<>excluded.authority_generation;
END;

CREATE TRIGGER scope_watermarks_authority_activation_update AFTER UPDATE OF observation_id,source_id,epoch,generation ON operator_activation
WHEN NEW.observation_id IS NOT NULL AND (
 OLD.observation_id IS NOT NEW.observation_id OR OLD.source_id IS NOT NEW.source_id OR OLD.epoch IS NOT NEW.epoch OR OLD.generation IS NOT NEW.generation)
BEGIN
 INSERT INTO scope_watermarks(profile_id,source,region,operator,queue,date_label,journal_seq,windows_json,baseline_seq,updated_at,baseline_at,authority_epoch,authority_generation)
 SELECT p.id,s.source,s.region,s.operator,s.queue,s.date_label,s.journal_seq,s.intervals_json,s.journal_seq,s.created_at,s.created_at,NEW.epoch,NEW.generation
 FROM operator_observation_publication_snapshots s
 JOIN profiles p ON (p.region_id,p.operator_id,p.queue_key)=(s.region,s.operator,s.queue)
 JOIN regions r ON r.id=NEW.region_id AND r.enabled=1
 JOIN operator_policy op ON (op.region_id,op.operator_id,op.generation)=(NEW.region_id,NEW.operator_id,NEW.generation)
 WHERE s.observation_id=NEW.observation_id AND s.source=NEW.source_id AND s.region=NEW.region_id AND s.operator=NEW.operator_id
  AND s.state='scheduled' AND s.stale=0 AND s.unavailable_reason=''
  AND p.active=1 AND p.deletion_requested=0
  AND s.journal_seq=(SELECT max(s2.journal_seq) FROM operator_observation_publication_snapshots s2
   WHERE s2.observation_id=s.observation_id AND s2.source=s.source AND s2.region=s.region AND s2.operator=s.operator AND s2.queue=s.queue AND s2.date_label=s.date_label
    AND s2.state='scheduled' AND s2.stale=0 AND s2.unavailable_reason='')
 ON CONFLICT(profile_id,source,region,operator,queue,date_label) DO UPDATE SET
  journal_seq=excluded.journal_seq,windows_json=excluded.windows_json,baseline_seq=excluded.baseline_seq,
  updated_at=excluded.updated_at,baseline_at=excluded.baseline_at,
  authority_epoch=excluded.authority_epoch,authority_generation=excluded.authority_generation
 WHERE scope_watermarks.authority_epoch<>excluded.authority_epoch OR scope_watermarks.authority_generation<>excluded.authority_generation;
END;

-- Seal obsolete batches on an actual authority transition. Started attempts
-- remain owned by their intent and settle independently; only the batch row
-- is closed so not-started work cannot reserve or extend it.
CREATE TRIGGER change_batches_authority_insert AFTER INSERT ON operator_activation BEGIN
 UPDATE change_batches SET state='closed',close_reason='superseded'
 WHERE state<>'closed' AND region=NEW.region_id AND operator=NEW.operator_id
  AND (source<>NEW.source_id OR authority_epoch<>NEW.epoch OR authority_generation<>NEW.generation);
END;

CREATE TRIGGER change_batches_authority_update AFTER UPDATE OF source_id,epoch,generation,region_id,operator_id ON operator_activation
WHEN OLD.source_id IS NOT NEW.source_id OR OLD.epoch IS NOT NEW.epoch OR OLD.generation IS NOT NEW.generation
 OR OLD.region_id IS NOT NEW.region_id OR OLD.operator_id IS NOT NEW.operator_id BEGIN
 UPDATE change_batches SET state='closed',close_reason='superseded'
 WHERE state<>'closed' AND region=OLD.region_id AND operator=OLD.operator_id
  AND (source<>NEW.source_id OR authority_epoch<>NEW.epoch OR authority_generation<>NEW.generation);
END;

CREATE TRIGGER change_batches_region_disable AFTER UPDATE OF enabled ON regions
WHEN NEW.enabled=0 BEGIN
 UPDATE change_batches SET state='closed',close_reason='superseded'
 WHERE state<>'closed' AND region=NEW.id;
END;

CREATE TRIGGER change_batches_policy_generation AFTER UPDATE OF generation ON operator_policy
WHEN NEW.generation<>OLD.generation BEGIN
 UPDATE change_batches SET state='closed',close_reason='superseded'
 WHERE state<>'closed' AND region=NEW.region_id AND operator=NEW.operator_id
  AND authority_generation<>NEW.generation;
END;

CREATE TRIGGER scope_watermarks_suspend AFTER INSERT ON publication_journal
WHEN NEW.unavailable_reason='suspended'
 AND NEW.seq=(SELECT max(j.seq) FROM publication_journal j WHERE (j.source,j.region,j.operator,j.queue,j.date_label)=(NEW.source,NEW.region,NEW.operator,NEW.queue,NEW.date_label))
BEGIN
 DELETE FROM scope_watermarks WHERE (source,region,operator,queue,date_label)=(NEW.source,NEW.region,NEW.operator,NEW.queue,NEW.date_label);
 UPDATE change_batches SET state='closed',close_reason='suspended'
 WHERE state<>'closed' AND (source,region,operator,queue,date_label)=(NEW.source,NEW.region,NEW.operator,NEW.queue,NEW.date_label);
END;

-- A profile created or reactivated after the authority is already confirmed
-- captures that exact authority's current usable baseline at activation time.
-- Deactivation or a scope change drops the profile's bound watermarks so a
-- return cannot consume revisions missed under another scope.
CREATE TRIGGER scope_watermarks_activate AFTER INSERT ON profiles
WHEN NEW.active=1 AND NEW.deletion_requested=0 BEGIN
 INSERT INTO scope_watermarks(profile_id,source,region,operator,queue,date_label,journal_seq,windows_json,baseline_seq,updated_at,baseline_at,authority_epoch,authority_generation)
 SELECT NEW.id,j.source,j.region,j.operator,j.queue,j.date_label,j.seq,j.intervals_json,j.seq,NEW.updated_at,NEW.updated_at,a.epoch,a.generation
 FROM active_usable_publications j
 JOIN current_operator_observation a ON (a.region_id,a.operator_id,a.source_id)=(j.region,j.operator,j.source)
 WHERE (j.region,j.operator,j.queue)=(NEW.region_id,NEW.operator_id,NEW.queue_key)
 ON CONFLICT(profile_id,source,region,operator,queue,date_label) DO NOTHING;
END;

CREATE TRIGGER scope_watermarks_reactivate AFTER UPDATE OF region_id,operator_id,queue_key,active,deletion_requested ON profiles
WHEN OLD.region_id IS NOT NEW.region_id OR OLD.operator_id IS NOT NEW.operator_id
 OR OLD.queue_key IS NOT NEW.queue_key OR OLD.active IS NOT NEW.active
 OR OLD.deletion_requested IS NOT NEW.deletion_requested BEGIN
 DELETE FROM scope_watermarks WHERE profile_id=NEW.id;
 INSERT INTO scope_watermarks(profile_id,source,region,operator,queue,date_label,journal_seq,windows_json,baseline_seq,updated_at,baseline_at,authority_epoch,authority_generation)
 SELECT NEW.id,j.source,j.region,j.operator,j.queue,j.date_label,j.seq,j.intervals_json,j.seq,NEW.updated_at,NEW.updated_at,a.epoch,a.generation
 FROM active_usable_publications j
 JOIN current_operator_observation a ON (a.region_id,a.operator_id,a.source_id)=(j.region,j.operator,j.source)
 WHERE NEW.active=1 AND NEW.deletion_requested=0
  AND (j.region,j.operator,j.queue)=(NEW.region_id,NEW.operator_id,NEW.queue_key)
 ON CONFLICT(profile_id,source,region,operator,queue,date_label) DO NOTHING;
END;

-- The first usable publication under the current exact authority seeds every
-- active profile that does not yet have that authority's watermark. Direct
-- journal inserts without a new observation still seed exactly once.
CREATE TRIGGER scope_watermarks_first_publication AFTER INSERT ON publication_journal
WHEN NEW.state='scheduled' AND NEW.stale=0 AND NEW.unavailable_reason=''
 AND NEW.seq=(SELECT max(j.seq) FROM publication_journal j
  WHERE (j.source,j.region,j.operator,j.queue,j.date_label)=(NEW.source,NEW.region,NEW.operator,NEW.queue,NEW.date_label)
   AND j.state='scheduled' AND j.stale=0 AND j.unavailable_reason='') BEGIN
 INSERT INTO scope_watermarks(profile_id,source,region,operator,queue,date_label,journal_seq,windows_json,baseline_seq,updated_at,baseline_at,authority_epoch,authority_generation)
 SELECT p.id,NEW.source,NEW.region,NEW.operator,NEW.queue,NEW.date_label,NEW.seq,NEW.intervals_json,NEW.seq,NEW.created_at,NEW.created_at,a.epoch,a.generation
 FROM profiles p
 JOIN current_operator_observation a ON (a.region_id,a.operator_id)=(p.region_id,p.operator_id) AND a.source_id=NEW.source
 WHERE p.active=1 AND p.deletion_requested=0
  AND (p.region_id,p.operator_id,p.queue_key)=(NEW.region,NEW.operator,NEW.queue)
 ON CONFLICT(profile_id,source,region,operator,queue,date_label) DO NOTHING;
END;

CREATE TRIGGER scope_watermarks_first_refresh AFTER UPDATE OF stale ON publication_journal
WHEN OLD.stale=1 AND NEW.stale=0 AND NEW.state='scheduled' AND NEW.unavailable_reason=''
 AND NEW.seq=(SELECT max(j.seq) FROM publication_journal j
  WHERE (j.source,j.region,j.operator,j.queue,j.date_label)=(NEW.source,NEW.region,NEW.operator,NEW.queue,NEW.date_label)
   AND j.state='scheduled' AND j.stale=0 AND j.unavailable_reason='') BEGIN
 INSERT INTO scope_watermarks(profile_id,source,region,operator,queue,date_label,journal_seq,windows_json,baseline_seq,updated_at,baseline_at,authority_epoch,authority_generation)
 SELECT p.id,NEW.source,NEW.region,NEW.operator,NEW.queue,NEW.date_label,NEW.seq,NEW.intervals_json,NEW.seq,NEW.last_seen_at,NEW.last_seen_at,a.epoch,a.generation
 FROM profiles p
 JOIN current_operator_observation a ON (a.region_id,a.operator_id)=(p.region_id,p.operator_id) AND a.source_id=NEW.source
 WHERE p.active=1 AND p.deletion_requested=0
  AND (p.region_id,p.operator_id,p.queue_key)=(NEW.region,NEW.operator,NEW.queue)
 ON CONFLICT(profile_id,source,region,operator,queue,date_label) DO NOTHING;
END;

-- Disabling a region clears its active watermarks so a later re-enable under a
-- changed policy generation cannot consume revisions missed while disabled.
CREATE TRIGGER scope_watermarks_region_disable AFTER UPDATE OF enabled ON regions
WHEN NEW.enabled=0 BEGIN
 DELETE FROM scope_watermarks WHERE region=NEW.id;
END;
