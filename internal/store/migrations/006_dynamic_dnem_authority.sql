CREATE VIEW authority_regional_bindings AS
 SELECT source_id,region_id,operator_id,endpoint_id,queue_key FROM approved_regional_bindings
 UNION
 SELECT m.source_id,m.region_id,m.operator_id,r.endpoint_id,m.queue_key
 FROM queue_mappings m JOIN approved_regional_routes r
 ON (r.source_id,r.region_id,r.operator_id,r.endpoint_id)=('miyinvertor','dnipro','dnem','dnipro')
 WHERE (m.source_id,m.region_id,m.operator_id)=('miyinvertor','dnipro','dnem')
 AND m.external_id=m.queue_key AND m.verified_at IS NOT NULL
 AND length(m.queue_key) BETWEEN 3 AND 32
 AND m.queue_key NOT GLOB '*[^0-9.]*'
 AND instr(m.queue_key,'.')>1 AND instr(m.queue_key,'.')<length(m.queue_key)
 AND instr(substr(m.queue_key,instr(m.queue_key,'.')+1),'.')=0;

DROP TRIGGER operator_observation_publication_admit;
CREATE TRIGGER operator_observation_publication_admit BEFORE INSERT ON operator_observation_publications WHEN NOT EXISTS (SELECT 1 FROM operator_observations o JOIN publication_journal j ON j.seq=NEW.journal_seq AND (j.source,j.region,j.operator)=(o.source_id,o.region_id,o.operator_id) JOIN authority_regional_bindings b ON (b.source_id,b.region_id,b.operator_id,b.endpoint_id,b.queue_key)=(o.source_id,o.region_id,o.operator_id,o.endpoint_id,j.queue) WHERE o.id=NEW.observation_id) BEGIN SELECT RAISE(ABORT,'observation publication scope mismatch'); END;

DROP TRIGGER operator_observation_snapshot_admit;
CREATE TRIGGER operator_observation_snapshot_admit BEFORE INSERT ON operator_observation_publication_snapshots
 WHEN EXISTS (SELECT 1 FROM operator_observation_seals WHERE observation_id=NEW.observation_id)
 OR EXISTS (SELECT 1 FROM operator_observation_publication_snapshots WHERE rowid=NEW.rowid OR (observation_id,journal_seq)=(NEW.observation_id,NEW.journal_seq))
 OR NOT EXISTS (
  SELECT 1 FROM operator_observation_publications op
  JOIN operator_observations o ON o.id=op.observation_id
  JOIN publication_journal j ON j.seq=op.journal_seq
  JOIN authority_regional_bindings b ON (b.source_id,b.region_id,b.operator_id,b.endpoint_id,b.queue_key)=(o.source_id,o.region_id,o.operator_id,o.endpoint_id,j.queue)
  WHERE (op.observation_id,op.journal_seq)=(NEW.observation_id,NEW.journal_seq)
  AND (j.source,j.region,j.operator)=(o.source_id,o.region_id,o.operator_id)
  AND j.stale=0
  AND (NEW.source,NEW.region,NEW.operator,NEW.queue,NEW.date_label,NEW.state,NEW.stale,NEW.intervals_json,NEW.digest,NEW.fetched_at,NEW.published_at,NEW.last_seen_at,NEW.created_at,NEW.unavailable_reason)
   IS (j.source,j.region,j.operator,j.queue,j.date_label,j.state,j.stale,j.intervals_json,j.digest,j.fetched_at,j.published_at,j.last_seen_at,j.created_at,j.unavailable_reason)
 ) BEGIN SELECT RAISE(ABORT,'invalid observation snapshot'); END;

DROP TRIGGER operator_activation_snapshot_insert;
CREATE TRIGGER operator_activation_snapshot_insert BEFORE INSERT ON operator_activation WHEN NEW.observation_id IS NOT NULL AND (
 EXISTS (SELECT 1 FROM operator_observation_seals WHERE observation_id=NEW.observation_id)
 OR NOT EXISTS (SELECT 1 FROM operator_observation_publications WHERE observation_id=NEW.observation_id)
 OR EXISTS (SELECT 1 FROM operator_observation_publications op LEFT JOIN operator_observation_publication_snapshots s ON (s.observation_id,s.journal_seq)=(op.observation_id,op.journal_seq)
 LEFT JOIN operator_observations o ON o.id=op.observation_id AND (o.region_id,o.operator_id,o.source_id,o.endpoint_id,o.generation,o.epoch)=(NEW.region_id,NEW.operator_id,NEW.source_id,NEW.endpoint_id,NEW.generation,NEW.epoch)
 LEFT JOIN authority_regional_bindings b ON (b.source_id,b.region_id,b.operator_id,b.endpoint_id,b.queue_key)=(o.source_id,o.region_id,o.operator_id,o.endpoint_id,s.queue)
 WHERE op.observation_id=NEW.observation_id AND (s.observation_id IS NULL OR s.stale<>0 OR o.id IS NULL OR b.queue_key IS NULL OR (s.region,s.operator,s.source) IS NOT (o.region_id,o.operator_id,o.source_id) OR s.date_label=''))
) BEGIN SELECT RAISE(ABORT,'observation not activatable'); END;
DROP TRIGGER operator_activation_snapshot_update;
CREATE TRIGGER operator_activation_snapshot_update BEFORE UPDATE OF observation_id ON operator_activation WHEN NEW.observation_id IS NOT NULL AND NEW.observation_id IS NOT OLD.observation_id AND (
 EXISTS (SELECT 1 FROM operator_observation_seals WHERE observation_id=NEW.observation_id)
 OR NOT EXISTS (SELECT 1 FROM operator_observation_publications WHERE observation_id=NEW.observation_id)
 OR EXISTS (SELECT 1 FROM operator_observation_publications op LEFT JOIN operator_observation_publication_snapshots s ON (s.observation_id,s.journal_seq)=(op.observation_id,op.journal_seq)
 LEFT JOIN operator_observations o ON o.id=op.observation_id AND (o.region_id,o.operator_id,o.source_id,o.endpoint_id,o.generation,o.epoch)=(NEW.region_id,NEW.operator_id,NEW.source_id,NEW.endpoint_id,NEW.generation,NEW.epoch)
 LEFT JOIN authority_regional_bindings b ON (b.source_id,b.region_id,b.operator_id,b.endpoint_id,b.queue_key)=(o.source_id,o.region_id,o.operator_id,o.endpoint_id,s.queue)
 WHERE op.observation_id=NEW.observation_id AND (s.observation_id IS NULL OR s.stale<>0 OR o.id IS NULL OR b.queue_key IS NULL OR (s.region,s.operator,s.source) IS NOT (o.region_id,o.operator_id,o.source_id) OR s.date_label=''))
) BEGIN SELECT RAISE(ABORT,'observation not activatable'); END;
DROP VIEW current_operator_observation;
CREATE VIEW current_operator_observation AS
 SELECT a.region_id,a.operator_id,a.source_id,a.endpoint_id,a.epoch,a.generation,a.observation_id
 FROM operator_activation a JOIN operator_policy p ON (p.region_id,p.operator_id,p.generation)=(a.region_id,a.operator_id,a.generation)
 JOIN regions r ON r.id=a.region_id AND r.enabled=1
 WHERE a.observation_id IS NOT NULL
 AND EXISTS (SELECT 1 FROM operator_observation_seals seal WHERE seal.observation_id=a.observation_id)
 AND EXISTS (SELECT 1 FROM operator_observation_publications op WHERE op.observation_id=a.observation_id)
 AND NOT EXISTS (SELECT 1 FROM operator_observation_publications op LEFT JOIN operator_observation_publication_snapshots s ON (s.observation_id,s.journal_seq)=(op.observation_id,op.journal_seq)
 LEFT JOIN operator_observations o ON o.id=op.observation_id AND (o.region_id,o.operator_id,o.source_id,o.endpoint_id,o.generation,o.epoch)=(a.region_id,a.operator_id,a.source_id,a.endpoint_id,a.generation,a.epoch)
 LEFT JOIN authority_regional_bindings b ON (b.source_id,b.region_id,b.operator_id,b.endpoint_id,b.queue_key)=(o.source_id,o.region_id,o.operator_id,o.endpoint_id,s.queue)
 WHERE op.observation_id=a.observation_id AND (s.observation_id IS NULL OR s.stale<>0 OR o.id IS NULL OR b.queue_key IS NULL OR (s.region,s.operator,s.source) IS NOT (o.region_id,o.operator_id,o.source_id) OR s.date_label=''));
