ALTER TABLE publication_journal ADD COLUMN mutation_version INTEGER NOT NULL DEFAULT 1 CHECK(typeof(mutation_version)='integer' AND mutation_version>0);
CREATE TABLE publication_sequence_guard (id INTEGER PRIMARY KEY CHECK(id=1), max_seq INTEGER NOT NULL CHECK(typeof(max_seq)='integer' AND max_seq>=0));
INSERT INTO publication_sequence_guard
 SELECT 1, max(COALESCE((SELECT max(seq) FROM publication_journal),0), COALESCE((SELECT seq FROM sqlite_sequence WHERE name='publication_journal'),0), 0);
CREATE TRIGGER publication_sequence_guard_no_insert BEFORE INSERT ON publication_sequence_guard
 BEGIN SELECT RAISE(ABORT,'publication sequence guard immutable'); END;
CREATE TRIGGER publication_sequence_guard_no_delete BEFORE DELETE ON publication_sequence_guard
 BEGIN SELECT RAISE(ABORT,'publication sequence guard immutable'); END;
CREATE TRIGGER publication_sequence_guard_monotone BEFORE UPDATE ON publication_sequence_guard
 WHEN NEW.id IS NOT OLD.id OR NEW.max_seq <= OLD.max_seq
 OR NOT EXISTS (SELECT 1 FROM publication_journal WHERE seq=NEW.max_seq)
 BEGIN SELECT RAISE(ABORT,'publication sequence guard cannot regress'); END;
CREATE TRIGGER publication_journal_validate_insert BEFORE INSERT ON publication_journal
 WHEN NEW.source IS NULL OR NEW.region IS NULL OR NEW.operator IS NULL OR NEW.queue IS NULL
 OR NEW.date_label IS NULL OR NEW.state IS NULL OR NEW.state NOT IN ('scheduled','no_scheduled_outages','unpublished','unknown')
 OR NEW.stale IS NULL OR NEW.stale NOT IN (0,1)
 OR NEW.intervals_json IS NULL OR NEW.digest IS NULL OR NEW.fetched_at IS NULL
 OR NEW.last_seen_at IS NULL OR NEW.created_at IS NULL OR NEW.unavailable_reason IS NULL
 OR NEW.mutation_version IS NULL OR typeof(NEW.mutation_version)<>'integer' OR NEW.mutation_version<=0
 OR (NEW.seq <> -1 AND NEW.seq <= 0)
 BEGIN SELECT RAISE(ABORT,'invalid publication journal'); END;
CREATE TRIGGER publication_journal_identity_insert BEFORE INSERT ON publication_journal
 WHEN NEW.seq != -1 AND (NEW.seq >= 9223372036854775806
  OR NEW.seq != (SELECT max_seq FROM publication_sequence_guard WHERE id=1)+1)
 BEGIN SELECT RAISE(ABORT,'invalid publication sequence'); END;
CREATE TRIGGER publication_journal_identity_reserve AFTER INSERT ON publication_journal
 BEGIN
  SELECT CASE WHEN NEW.seq >= 9223372036854775806
   OR NEW.seq != (SELECT max_seq FROM publication_sequence_guard WHERE id=1)+1
   THEN RAISE(ABORT,'invalid publication sequence') END;
  UPDATE publication_sequence_guard SET max_seq=NEW.seq WHERE id=1;
 END;
CREATE TRIGGER publication_journal_identity_positive AFTER INSERT ON publication_journal
 WHEN NEW.seq <= 0 BEGIN SELECT RAISE(ABORT,'invalid publication sequence'); END;
CREATE TRIGGER publication_journal_identity_update BEFORE UPDATE ON publication_journal
 WHEN NEW.seq IS NOT OLD.seq BEGIN SELECT RAISE(ABORT,'publication sequence immutable'); END;
CREATE TRIGGER operator_observation_no_replace BEFORE INSERT ON operator_observations
 WHEN EXISTS (SELECT 1 FROM operator_observations WHERE id=NEW.id)
 BEGIN SELECT RAISE(ABORT,'observation immutable'); END;
CREATE TRIGGER publication_journal_version_guard BEFORE UPDATE OF mutation_version ON publication_journal
 WHEN NEW.mutation_version != OLD.mutation_version+1 BEGIN SELECT RAISE(ABORT,'invalid publication version'); END;
CREATE TRIGGER publication_journal_version_advance AFTER UPDATE OF source,region,operator,queue,date_label,state,stale,intervals_json,digest,fetched_at,published_at,last_seen_at,created_at,unavailable_reason ON publication_journal
 BEGIN UPDATE publication_journal SET mutation_version=OLD.mutation_version+1 WHERE seq=OLD.seq; END;

CREATE TABLE operator_observation_seals (
 observation_id TEXT NOT NULL PRIMARY KEY REFERENCES operator_observations(id)
);
INSERT INTO operator_observation_seals SELECT id FROM operator_observations;
CREATE TRIGGER operator_observation_seal_no_replace BEFORE INSERT ON operator_observation_seals
 WHEN EXISTS (SELECT 1 FROM operator_observation_seals WHERE observation_id=NEW.observation_id OR rowid=NEW.rowid)
 BEGIN SELECT RAISE(ABORT,'observation seal immutable'); END;
CREATE TRIGGER operator_observation_seal_no_update BEFORE UPDATE ON operator_observation_seals BEGIN SELECT RAISE(ABORT,'observation seal immutable'); END;
CREATE TRIGGER operator_observation_seal_no_delete BEFORE DELETE ON operator_observation_seals BEGIN SELECT RAISE(ABORT,'observation seal immutable'); END;
CREATE TRIGGER operator_observation_link_sealed BEFORE INSERT ON operator_observation_publications
 WHEN EXISTS (SELECT 1 FROM operator_observation_seals WHERE observation_id=NEW.observation_id)
 OR EXISTS (SELECT 1 FROM operator_observation_publications WHERE rowid=NEW.rowid OR (observation_id,journal_seq)=(NEW.observation_id,NEW.journal_seq))
 BEGIN SELECT RAISE(ABORT,'observation sealed or publication already linked'); END;

CREATE TABLE operator_observation_publication_snapshots (
 observation_id TEXT NOT NULL,
 journal_seq INTEGER NOT NULL,
 source TEXT NOT NULL, region TEXT NOT NULL, operator TEXT NOT NULL, queue TEXT NOT NULL,
 date_label TEXT NOT NULL, state TEXT NOT NULL, stale INTEGER NOT NULL CHECK(stale IN (0,1)),
 intervals_json TEXT NOT NULL, digest TEXT NOT NULL, fetched_at TEXT NOT NULL,
 published_at TEXT, last_seen_at TEXT NOT NULL, created_at TEXT NOT NULL,
 unavailable_reason TEXT NOT NULL,
 PRIMARY KEY(observation_id,journal_seq),
 FOREIGN KEY(observation_id,journal_seq) REFERENCES operator_observation_publications(observation_id,journal_seq)
);
CREATE TRIGGER operator_observation_snapshot_admit BEFORE INSERT ON operator_observation_publication_snapshots
 WHEN EXISTS (SELECT 1 FROM operator_observation_seals WHERE observation_id=NEW.observation_id)
 OR EXISTS (SELECT 1 FROM operator_observation_publication_snapshots WHERE rowid=NEW.rowid OR (observation_id,journal_seq)=(NEW.observation_id,NEW.journal_seq))
 OR NOT EXISTS (
  SELECT 1 FROM operator_observation_publications op
  JOIN operator_observations o ON o.id=op.observation_id
  JOIN publication_journal j ON j.seq=op.journal_seq
  JOIN approved_regional_bindings b ON (b.source_id,b.region_id,b.operator_id,b.endpoint_id,b.queue_key)=(o.source_id,o.region_id,o.operator_id,o.endpoint_id,j.queue)
  WHERE (op.observation_id,op.journal_seq)=(NEW.observation_id,NEW.journal_seq)
  AND (j.source,j.region,j.operator)=(o.source_id,o.region_id,o.operator_id)
  AND (NEW.source,NEW.region,NEW.operator,NEW.queue,NEW.date_label,NEW.state,NEW.stale,NEW.intervals_json,NEW.digest,NEW.fetched_at,NEW.published_at,NEW.last_seen_at,NEW.created_at,NEW.unavailable_reason)
   IS (j.source,j.region,j.operator,j.queue,j.date_label,j.state,j.stale,j.intervals_json,j.digest,j.fetched_at,j.published_at,j.last_seen_at,j.created_at,j.unavailable_reason)
 ) BEGIN SELECT RAISE(ABORT,'invalid observation snapshot'); END;
CREATE TRIGGER operator_observation_publication_snapshot_insert AFTER INSERT ON operator_observation_publications BEGIN
 INSERT INTO operator_observation_publication_snapshots
 SELECT NEW.observation_id,NEW.journal_seq,source,region,operator,queue,date_label,state,stale,intervals_json,digest,fetched_at,published_at,last_seen_at,created_at,unavailable_reason
 FROM publication_journal WHERE seq=NEW.journal_seq;
END;
CREATE TRIGGER operator_observation_publication_snapshot_no_update BEFORE UPDATE ON operator_observation_publication_snapshots BEGIN SELECT RAISE(ABORT,'observation publication snapshot immutable'); END;
CREATE TRIGGER operator_observation_publication_snapshot_no_delete BEFORE DELETE ON operator_observation_publication_snapshots BEGIN SELECT RAISE(ABORT,'observation publication snapshot immutable'); END;
CREATE TRIGGER operator_activation_snapshot_insert BEFORE INSERT ON operator_activation WHEN NEW.observation_id IS NOT NULL AND (
 EXISTS (SELECT 1 FROM operator_observation_seals WHERE observation_id=NEW.observation_id)
 OR NOT EXISTS (SELECT 1 FROM operator_observation_publications WHERE observation_id=NEW.observation_id)
 OR EXISTS (SELECT 1 FROM operator_observation_publications op LEFT JOIN operator_observation_publication_snapshots s ON (s.observation_id,s.journal_seq)=(op.observation_id,op.journal_seq)
 LEFT JOIN operator_observations o ON o.id=op.observation_id AND (o.region_id,o.operator_id,o.source_id,o.endpoint_id,o.generation,o.epoch)=(NEW.region_id,NEW.operator_id,NEW.source_id,NEW.endpoint_id,NEW.generation,NEW.epoch)
 LEFT JOIN approved_regional_bindings b ON (b.source_id,b.region_id,b.operator_id,b.endpoint_id,b.queue_key)=(o.source_id,o.region_id,o.operator_id,o.endpoint_id,s.queue)
 WHERE op.observation_id=NEW.observation_id AND (s.observation_id IS NULL OR o.id IS NULL OR b.queue_key IS NULL OR (s.region,s.operator,s.source) IS NOT (o.region_id,o.operator_id,o.source_id) OR s.date_label=''))
) BEGIN SELECT RAISE(ABORT,'observation not activatable'); END;
CREATE TRIGGER operator_activation_snapshot_update BEFORE UPDATE OF observation_id ON operator_activation WHEN NEW.observation_id IS NOT NULL AND NEW.observation_id IS NOT OLD.observation_id AND (
 EXISTS (SELECT 1 FROM operator_observation_seals WHERE observation_id=NEW.observation_id)
 OR NOT EXISTS (SELECT 1 FROM operator_observation_publications WHERE observation_id=NEW.observation_id)
 OR EXISTS (SELECT 1 FROM operator_observation_publications op LEFT JOIN operator_observation_publication_snapshots s ON (s.observation_id,s.journal_seq)=(op.observation_id,op.journal_seq)
 LEFT JOIN operator_observations o ON o.id=op.observation_id AND (o.region_id,o.operator_id,o.source_id,o.endpoint_id,o.generation,o.epoch)=(NEW.region_id,NEW.operator_id,NEW.source_id,NEW.endpoint_id,NEW.generation,NEW.epoch)
 LEFT JOIN approved_regional_bindings b ON (b.source_id,b.region_id,b.operator_id,b.endpoint_id,b.queue_key)=(o.source_id,o.region_id,o.operator_id,o.endpoint_id,s.queue)
 WHERE op.observation_id=NEW.observation_id AND (s.observation_id IS NULL OR o.id IS NULL OR b.queue_key IS NULL OR (s.region,s.operator,s.source) IS NOT (o.region_id,o.operator_id,o.source_id) OR s.date_label=''))
) BEGIN SELECT RAISE(ABORT,'observation not activatable'); END;
CREATE TRIGGER operator_activation_seal_insert AFTER INSERT ON operator_activation WHEN NEW.observation_id IS NOT NULL BEGIN
 INSERT INTO operator_observation_seals VALUES(NEW.observation_id);
END;
CREATE TRIGGER operator_activation_seal_update AFTER UPDATE OF observation_id ON operator_activation WHEN NEW.observation_id IS NOT NULL AND NEW.observation_id IS NOT OLD.observation_id BEGIN
 INSERT INTO operator_observation_seals VALUES(NEW.observation_id);
END;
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
 LEFT JOIN approved_regional_bindings b ON (b.source_id,b.region_id,b.operator_id,b.endpoint_id,b.queue_key)=(o.source_id,o.region_id,o.operator_id,o.endpoint_id,s.queue)
 WHERE op.observation_id=a.observation_id AND (s.observation_id IS NULL OR o.id IS NULL OR b.queue_key IS NULL OR (s.region,s.operator,s.source) IS NOT (o.region_id,o.operator_id,o.source_id) OR s.date_label=''));
