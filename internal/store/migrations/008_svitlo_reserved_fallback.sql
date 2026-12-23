-- 008: reserved, default-off Svitlo fallback storage. Additive only.
-- No legacy table, row, seed, reason, route, binding, order or history is changed.

CREATE TABLE svitlo_authorization_generations (
  generation INTEGER PRIMARY KEY CHECK(typeof(generation)='integer' AND generation>0),
  grant_id TEXT NOT NULL CHECK(length(CAST(grant_id AS BLOB)) BETWEEN 1 AND 128 AND grant_id=trim(grant_id)),
  issuer TEXT NOT NULL CHECK(length(CAST(issuer AS BLOB)) BETWEEN 1 AND 256 AND issuer=trim(issuer)),
  state TEXT NOT NULL CHECK(state IN ('active','revoked','expired')),
  manifest_digest TEXT NOT NULL CHECK(length(manifest_digest)=64 AND manifest_digest NOT GLOB '*[^0-9a-f]*'),
  profile_digest TEXT NOT NULL CHECK(length(profile_digest)=64 AND profile_digest NOT GLOB '*[^0-9a-f]*'),
  evidence_digest TEXT NOT NULL CHECK(length(evidence_digest)=64 AND evidence_digest NOT GLOB '*[^0-9a-f]*'),
  terms_ref TEXT NOT NULL CHECK(length(CAST(terms_ref AS BLOB)) BETWEEN 1 AND 256 AND terms_ref=trim(terms_ref)),
  issued_at TEXT NOT NULL CHECK(length(issued_at) BETWEEN 20 AND 40 AND julianday(issued_at) IS NOT NULL),
  not_before TEXT NOT NULL CHECK(length(not_before) BETWEEN 20 AND 40 AND julianday(not_before) IS NOT NULL),
  expires_at TEXT NOT NULL CHECK(length(expires_at) BETWEEN 20 AND 40 AND julianday(expires_at) IS NOT NULL AND julianday(expires_at)>julianday(not_before)),
  regional_requests_per_hour INTEGER NOT NULL CHECK(typeof(regional_requests_per_hour)='integer' AND regional_requests_per_hour BETWEEN 0 AND 12),
  global_requests_per_hour INTEGER NOT NULL CHECK(typeof(global_requests_per_hour)='integer' AND global_requests_per_hour BETWEEN 0 AND 36),
  min_interval_seconds INTEGER NOT NULL CHECK(typeof(min_interval_seconds)='integer' AND min_interval_seconds BETWEEN 60 AND 3600),
  regional_concurrency INTEGER NOT NULL CHECK(typeof(regional_concurrency)='integer' AND regional_concurrency BETWEEN 0 AND 1),
  global_concurrency INTEGER NOT NULL CHECK(typeof(global_concurrency)='integer' AND global_concurrency BETWEEN 0 AND 3),
  max_response_header_bytes INTEGER NOT NULL CHECK(typeof(max_response_header_bytes)='integer' AND max_response_header_bytes BETWEEN 0 AND 32768),
  max_response_header_fields INTEGER NOT NULL CHECK(typeof(max_response_header_fields)='integer' AND max_response_header_fields BETWEEN 0 AND 64),
  metadata_retention_days INTEGER NOT NULL CHECK(typeof(metadata_retention_days)='integer' AND metadata_retention_days BETWEEN 1 AND 30),
  attest_automated_access INTEGER NOT NULL CHECK(attest_automated_access IN (0,1)),
  attest_retention INTEGER NOT NULL CHECK(attest_retention IN (0,1)),
  attest_unattributed_use INTEGER NOT NULL CHECK(attest_unattributed_use IN (0,1)),
  recorded_at TEXT NOT NULL CHECK(length(recorded_at) BETWEEN 20 AND 40 AND julianday(recorded_at) IS NOT NULL)
);
CREATE TRIGGER svitlo_authorization_generation_no_update BEFORE UPDATE ON svitlo_authorization_generations
BEGIN SELECT RAISE(ABORT,'svitlo authorization generation immutable'); END;
CREATE TRIGGER svitlo_authorization_generation_no_delete BEFORE DELETE ON svitlo_authorization_generations
BEGIN SELECT RAISE(ABORT,'svitlo authorization generation immutable'); END;

CREATE TABLE svitlo_authorization_head (
  id INTEGER PRIMARY KEY CHECK(id=1),
  generation INTEGER NOT NULL CHECK(typeof(generation)='integer' AND generation>0),
  updated_at TEXT NOT NULL CHECK(length(updated_at) BETWEEN 20 AND 40 AND julianday(updated_at) IS NOT NULL),
  FOREIGN KEY(generation) REFERENCES svitlo_authorization_generations(generation)
);
CREATE TRIGGER svitlo_authorization_head_admit_insert BEFORE INSERT ON svitlo_authorization_head
WHEN NOT EXISTS (SELECT 1 FROM svitlo_authorization_generations WHERE generation=NEW.generation)
BEGIN SELECT RAISE(ABORT,'svitlo authorization generation missing'); END;
CREATE TRIGGER svitlo_authorization_head_admit_update BEFORE UPDATE ON svitlo_authorization_head
WHEN NEW.id IS NOT OLD.id OR NEW.generation<OLD.generation
 OR NOT EXISTS (SELECT 1 FROM svitlo_authorization_generations WHERE generation=NEW.generation)
BEGIN SELECT RAISE(ABORT,'svitlo authorization head cannot regress'); END;
CREATE TRIGGER svitlo_authorization_head_no_delete BEFORE DELETE ON svitlo_authorization_head
BEGIN SELECT RAISE(ABORT,'svitlo authorization head immutable'); END;

CREATE TABLE svitlo_route_scopes (
  generation INTEGER NOT NULL REFERENCES svitlo_authorization_generations(generation),
  region_id TEXT NOT NULL,
  operator_id TEXT NOT NULL,
  endpoint_id TEXT NOT NULL CHECK(length(endpoint_id) BETWEEN 1 AND 64 AND endpoint_id=trim(endpoint_id)),
  profile_digest TEXT NOT NULL CHECK(length(profile_digest)=64 AND profile_digest NOT GLOB '*[^0-9a-f]*'),
  PRIMARY KEY(generation,region_id,operator_id,endpoint_id),
  FOREIGN KEY(region_id,operator_id) REFERENCES operators(region_id,id),
  CHECK((region_id,operator_id) IN (('mykolaiv','mykolaivoblenergo'),('dnipro','dnem'),('dnipro','tsek'),('odesa','dtek-odesa')))
);
CREATE TRIGGER svitlo_route_scope_no_update BEFORE UPDATE ON svitlo_route_scopes
BEGIN SELECT RAISE(ABORT,'svitlo route scope immutable'); END;
CREATE TRIGGER svitlo_route_scope_no_delete BEFORE DELETE ON svitlo_route_scopes
BEGIN SELECT RAISE(ABORT,'svitlo route scope immutable'); END;
CREATE INDEX svitlo_route_scopes_region ON svitlo_route_scopes(generation,region_id);

CREATE TABLE svitlo_route_bindings (
  generation INTEGER NOT NULL,
  region_id TEXT NOT NULL,
  operator_id TEXT NOT NULL,
  endpoint_id TEXT NOT NULL,
  external_id TEXT NOT NULL CHECK(length(CAST(external_id AS BLOB)) BETWEEN 1 AND 64 AND external_id=trim(external_id)),
  queue_key TEXT NOT NULL CHECK(length(CAST(queue_key AS BLOB)) BETWEEN 1 AND 64 AND queue_key=trim(queue_key)),
  PRIMARY KEY(generation,region_id,operator_id,endpoint_id,external_id),
  UNIQUE(generation,region_id,operator_id,queue_key),
  FOREIGN KEY(generation,region_id,operator_id,endpoint_id) REFERENCES svitlo_route_scopes(generation,region_id,operator_id,endpoint_id),
  FOREIGN KEY(region_id,operator_id,queue_key) REFERENCES queues(region_id,operator_id,queue_key)
);
CREATE TRIGGER svitlo_route_binding_no_update BEFORE UPDATE ON svitlo_route_bindings
BEGIN SELECT RAISE(ABORT,'svitlo route binding immutable'); END;
CREATE TRIGGER svitlo_route_binding_no_delete BEFORE DELETE ON svitlo_route_bindings
BEGIN SELECT RAISE(ABORT,'svitlo route binding immutable'); END;

CREATE TABLE svitlo_region_cadence (
  region_id TEXT NOT NULL REFERENCES regions(id),
  grant_generation INTEGER NOT NULL REFERENCES svitlo_authorization_generations(generation),
  next_due_at INTEGER NOT NULL CHECK(typeof(next_due_at)='integer' AND next_due_at BETWEEN 0 AND 253402300799999),
  last_attempt_at INTEGER CHECK(last_attempt_at IS NULL OR (typeof(last_attempt_at)='integer' AND last_attempt_at BETWEEN 0 AND 253402300799999)),
  last_success_at INTEGER CHECK(last_success_at IS NULL OR (typeof(last_success_at)='integer' AND last_success_at BETWEEN 0 AND 253402300799999)),
  updated_at INTEGER NOT NULL CHECK(typeof(updated_at)='integer' AND updated_at BETWEEN 0 AND 253402300799999),
  PRIMARY KEY(region_id,grant_generation)
);
CREATE TRIGGER svitlo_region_cadence_no_delete BEFORE DELETE ON svitlo_region_cadence
BEGIN SELECT RAISE(ABORT,'svitlo region cadence retained'); END;
CREATE INDEX svitlo_region_cadence_due ON svitlo_region_cadence(grant_generation,next_due_at);

CREATE TABLE svitlo_request_reservations (
  reservation_id TEXT PRIMARY KEY CHECK(length(CAST(reservation_id AS BLOB)) BETWEEN 1 AND 128 AND reservation_id=trim(reservation_id)),
  grant_generation INTEGER NOT NULL REFERENCES svitlo_authorization_generations(generation),
  region_id TEXT NOT NULL REFERENCES regions(id),
  window_key TEXT NOT NULL CHECK(length(CAST(window_key AS BLOB)) BETWEEN 1 AND 160 AND window_key=trim(window_key)),
  reserved_at INTEGER NOT NULL CHECK(typeof(reserved_at)='integer' AND reserved_at BETWEEN 0 AND 253402300799999),
  expires_at INTEGER NOT NULL CHECK(typeof(expires_at)='integer' AND expires_at>reserved_at AND expires_at<=reserved_at+3600000),
  state TEXT NOT NULL DEFAULT 'reserved' CHECK(state IN ('reserved','consumed','released')),
  consumed_at INTEGER CHECK(consumed_at IS NULL OR (typeof(consumed_at)='integer' AND consumed_at>=reserved_at)),
  released_at INTEGER CHECK(released_at IS NULL OR (typeof(released_at)='integer' AND released_at>=reserved_at)),
  UNIQUE(grant_generation,region_id,window_key),
  CHECK((state='reserved' AND consumed_at IS NULL AND released_at IS NULL)
     OR (state='consumed' AND consumed_at IS NOT NULL AND released_at IS NULL)
     OR (state='released' AND consumed_at IS NULL AND released_at IS NOT NULL))
);
CREATE TRIGGER svitlo_request_reservation_admit BEFORE INSERT ON svitlo_request_reservations
WHEN NEW.state<>'reserved'
 OR NOT EXISTS (SELECT 1 FROM svitlo_authorization_head h JOIN svitlo_authorization_generations g ON g.generation=h.generation
   WHERE h.generation=NEW.grant_generation AND g.state='active'
     AND julianday(g.not_before)<=julianday(NEW.reserved_at/1000.0,'unixepoch')
     AND julianday(g.expires_at)>julianday(NEW.reserved_at/1000.0,'unixepoch'))
 OR NOT EXISTS (SELECT 1 FROM svitlo_route_scopes sc WHERE sc.generation=NEW.grant_generation AND sc.region_id=NEW.region_id)
 OR NOT EXISTS (SELECT 1 FROM regions r WHERE r.id=NEW.region_id AND r.enabled=1)
BEGIN SELECT RAISE(ABORT,'svitlo reservation not authorized'); END;
CREATE TRIGGER svitlo_request_reservation_transition BEFORE UPDATE ON svitlo_request_reservations
WHEN NEW.reservation_id IS NOT OLD.reservation_id OR NEW.grant_generation IS NOT OLD.grant_generation
 OR NEW.region_id IS NOT OLD.region_id OR NEW.window_key IS NOT OLD.window_key
 OR NEW.reserved_at IS NOT OLD.reserved_at OR NEW.expires_at IS NOT OLD.expires_at
 OR (OLD.state<>'reserved' AND NEW.state IS NOT OLD.state)
 OR (OLD.state='reserved' AND NEW.state NOT IN ('reserved','consumed','released'))
BEGIN SELECT RAISE(ABORT,'svitlo reservation transition invalid'); END;
CREATE TRIGGER svitlo_request_reservation_no_delete BEFORE DELETE ON svitlo_request_reservations
BEGIN SELECT RAISE(ABORT,'svitlo reservation retained'); END;
CREATE INDEX svitlo_request_reservations_window ON svitlo_request_reservations(grant_generation,region_id,reserved_at,state);
CREATE INDEX svitlo_request_reservations_global ON svitlo_request_reservations(grant_generation,reserved_at,state);
CREATE INDEX svitlo_request_reservations_expiry ON svitlo_request_reservations(expires_at,state);

CREATE TABLE svitlo_scope_health (
  grant_generation INTEGER NOT NULL,
  region_id TEXT NOT NULL,
  operator_id TEXT NOT NULL,
  endpoint_id TEXT NOT NULL,
  policy_revision INTEGER NOT NULL CHECK(typeof(policy_revision)='integer' AND policy_revision>0),
  operator_generation INTEGER NOT NULL CHECK(typeof(operator_generation)='integer' AND operator_generation>0),
  last_success_at TEXT CHECK(last_success_at IS NULL OR length(last_success_at) BETWEEN 20 AND 40),
  consecutive_failures INTEGER NOT NULL DEFAULT 0 CHECK(consecutive_failures>=0),
  error_class TEXT NOT NULL DEFAULT '' CHECK(length(error_class)<=64),
  payload_version TEXT NOT NULL DEFAULT '' CHECK(length(payload_version)<=64),
  stale INTEGER NOT NULL DEFAULT 1 CHECK(stale IN (0,1)),
  incompatible INTEGER NOT NULL DEFAULT 0 CHECK(incompatible IN (0,1)),
  incompatible_count INTEGER NOT NULL DEFAULT 0 CHECK(incompatible_count>=0),
  unavailable_reason TEXT NOT NULL DEFAULT '' CHECK(length(unavailable_reason)<=64),
  source_role TEXT NOT NULL DEFAULT 'fallback' CHECK(source_role='fallback'),
  mapping_gaps TEXT NOT NULL DEFAULT '[]' CHECK(length(mapping_gaps)<=4096 AND json_valid(mapping_gaps)),
  updated_at TEXT NOT NULL CHECK(length(updated_at) BETWEEN 20 AND 40 AND julianday(updated_at) IS NOT NULL),
  PRIMARY KEY(grant_generation,region_id,operator_id,endpoint_id),
  FOREIGN KEY(grant_generation,region_id,operator_id,endpoint_id) REFERENCES svitlo_route_scopes(generation,region_id,operator_id,endpoint_id)
);

CREATE TABLE svitlo_observations (
  id TEXT PRIMARY KEY CHECK(length(CAST(id AS BLOB)) BETWEEN 1 AND 128 AND id=trim(id)),
  grant_generation INTEGER NOT NULL,
  region_id TEXT NOT NULL,
  operator_id TEXT NOT NULL,
  endpoint_id TEXT NOT NULL,
  policy_revision INTEGER NOT NULL CHECK(typeof(policy_revision)='integer' AND policy_revision>0),
  operator_generation INTEGER NOT NULL CHECK(typeof(operator_generation)='integer' AND operator_generation>0),
  observed_at TEXT NOT NULL CHECK(length(observed_at) BETWEEN 20 AND 40 AND julianday(observed_at) IS NOT NULL),
  UNIQUE(id,grant_generation,region_id,operator_id,endpoint_id),
  FOREIGN KEY(grant_generation,region_id,operator_id,endpoint_id) REFERENCES svitlo_route_scopes(generation,region_id,operator_id,endpoint_id)
);
CREATE TRIGGER svitlo_observation_no_update BEFORE UPDATE ON svitlo_observations
BEGIN SELECT RAISE(ABORT,'svitlo observation immutable'); END;
CREATE TRIGGER svitlo_observation_no_delete BEFORE DELETE ON svitlo_observations
BEGIN SELECT RAISE(ABORT,'svitlo observation immutable'); END;
CREATE INDEX svitlo_observations_scope ON svitlo_observations(grant_generation,region_id,operator_id,observed_at);

CREATE TABLE svitlo_observation_publications (
  observation_id TEXT NOT NULL REFERENCES svitlo_observations(id),
  journal_seq INTEGER NOT NULL REFERENCES publication_journal(seq),
  PRIMARY KEY(observation_id,journal_seq)
);
CREATE TRIGGER svitlo_observation_publication_admit BEFORE INSERT ON svitlo_observation_publications
WHEN NOT EXISTS (
  SELECT 1 FROM svitlo_observations o
  JOIN publication_journal j ON j.seq=NEW.journal_seq
  JOIN svitlo_route_bindings b ON (b.generation,b.region_id,b.operator_id,b.endpoint_id,b.queue_key)=(o.grant_generation,o.region_id,o.operator_id,o.endpoint_id,j.queue)
  JOIN svitlo_journal_coverage c ON c.journal_seq=j.seq
  WHERE o.id=NEW.observation_id AND j.source='svitlo' AND j.region=o.region_id AND j.operator=o.operator_id AND j.stale=0
) BEGIN SELECT RAISE(ABORT,'svitlo observation publication scope mismatch'); END;
CREATE TRIGGER svitlo_observation_publication_no_update BEFORE UPDATE ON svitlo_observation_publications
BEGIN SELECT RAISE(ABORT,'svitlo observation publication immutable'); END;
CREATE TRIGGER svitlo_observation_publication_no_delete BEFORE DELETE ON svitlo_observation_publications
BEGIN SELECT RAISE(ABORT,'svitlo observation publication immutable'); END;
CREATE INDEX svitlo_observation_publications_seq ON svitlo_observation_publications(journal_seq);

CREATE TABLE svitlo_observation_publication_snapshots (
  observation_id TEXT NOT NULL,
  journal_seq INTEGER NOT NULL,
  source TEXT NOT NULL, region TEXT NOT NULL, operator TEXT NOT NULL, queue TEXT NOT NULL,
  date_label TEXT NOT NULL, state TEXT NOT NULL, stale INTEGER NOT NULL CHECK(stale IN (0,1)),
  intervals_json TEXT NOT NULL, digest TEXT NOT NULL, fetched_at TEXT NOT NULL,
  published_at TEXT, last_seen_at TEXT NOT NULL, created_at TEXT NOT NULL,
  unavailable_reason TEXT NOT NULL,
  coverage_version INTEGER NOT NULL CHECK(typeof(coverage_version)='integer' AND coverage_version=1),
  coverage_digest TEXT NOT NULL CHECK(length(coverage_digest)=64 AND coverage_digest NOT GLOB '*[^0-9a-f]*'),
  coverage_atoms_json TEXT NOT NULL CHECK(length(CAST(coverage_atoms_json AS BLOB))<=65536 AND json_valid(coverage_atoms_json)),
  PRIMARY KEY(observation_id,journal_seq),
  FOREIGN KEY(observation_id,journal_seq) REFERENCES svitlo_observation_publications(observation_id,journal_seq)
);
CREATE TRIGGER svitlo_observation_snapshot_admit BEFORE INSERT ON svitlo_observation_publication_snapshots
WHEN EXISTS (SELECT 1 FROM svitlo_observation_publication_snapshots WHERE rowid=NEW.rowid OR (observation_id,journal_seq)=(NEW.observation_id,NEW.journal_seq))
 OR NOT EXISTS (
  SELECT 1 FROM svitlo_observation_publications op
  JOIN svitlo_observations o ON o.id=op.observation_id
  JOIN publication_journal j ON j.seq=op.journal_seq
  JOIN svitlo_journal_coverage c ON c.journal_seq=j.seq
  JOIN svitlo_route_bindings b ON (b.generation,b.region_id,b.operator_id,b.endpoint_id,b.queue_key)=(o.grant_generation,o.region_id,o.operator_id,o.endpoint_id,j.queue)
  WHERE (op.observation_id,op.journal_seq)=(NEW.observation_id,NEW.journal_seq)
  AND j.stale=0 AND j.source='svitlo'
  AND (NEW.source,NEW.region,NEW.operator,NEW.queue,NEW.date_label,NEW.state,NEW.stale,NEW.intervals_json,NEW.digest,NEW.fetched_at,NEW.published_at,NEW.last_seen_at,NEW.created_at,NEW.unavailable_reason)
   IS (j.source,j.region,j.operator,j.queue,j.date_label,j.state,j.stale,j.intervals_json,j.digest,j.fetched_at,j.published_at,j.last_seen_at,j.created_at,j.unavailable_reason)
  AND (NEW.coverage_version,NEW.coverage_digest,NEW.coverage_atoms_json)
   IS (c.coverage_version,c.coverage_digest,c.atoms_json)
 ) BEGIN SELECT RAISE(ABORT,'invalid svitlo observation snapshot'); END;
CREATE TRIGGER svitlo_observation_publication_snapshot_insert AFTER INSERT ON svitlo_observation_publications BEGIN
 INSERT INTO svitlo_observation_publication_snapshots
 SELECT NEW.observation_id,NEW.journal_seq,j.source,j.region,j.operator,j.queue,j.date_label,j.state,j.stale,j.intervals_json,j.digest,j.fetched_at,j.published_at,j.last_seen_at,j.created_at,j.unavailable_reason,c.coverage_version,c.coverage_digest,c.atoms_json
 FROM publication_journal j JOIN svitlo_journal_coverage c ON c.journal_seq=j.seq WHERE j.seq=NEW.journal_seq;
END;
CREATE TRIGGER svitlo_observation_publication_snapshot_no_update BEFORE UPDATE ON svitlo_observation_publication_snapshots
BEGIN SELECT RAISE(ABORT,'svitlo observation publication snapshot immutable'); END;
CREATE TRIGGER svitlo_observation_publication_snapshot_no_delete BEFORE DELETE ON svitlo_observation_publication_snapshots
BEGIN SELECT RAISE(ABORT,'svitlo observation publication snapshot immutable'); END;

CREATE TABLE svitlo_activation (
  region_id TEXT NOT NULL,
  operator_id TEXT NOT NULL,
  source_id TEXT NOT NULL DEFAULT 'svitlo' CHECK(source_id='svitlo'),
  endpoint_id TEXT NOT NULL,
  grant_generation INTEGER NOT NULL,
  policy_revision INTEGER NOT NULL CHECK(typeof(policy_revision)='integer' AND policy_revision>0),
  operator_generation INTEGER NOT NULL CHECK(typeof(operator_generation)='integer' AND operator_generation>0),
  epoch INTEGER NOT NULL CHECK(typeof(epoch)='integer' AND epoch>0),
  observation_id TEXT NOT NULL,
  PRIMARY KEY(region_id,operator_id),
  FOREIGN KEY(grant_generation,region_id,operator_id,endpoint_id) REFERENCES svitlo_route_scopes(generation,region_id,operator_id,endpoint_id),
  FOREIGN KEY(observation_id,grant_generation,region_id,operator_id,endpoint_id) REFERENCES svitlo_observations(id,grant_generation,region_id,operator_id,endpoint_id)
);
CREATE TRIGGER svitlo_activation_guard_insert BEFORE INSERT ON svitlo_activation
WHEN NOT EXISTS (SELECT 1 FROM svitlo_route_scopes sc WHERE (sc.generation,sc.region_id,sc.operator_id,sc.endpoint_id)=(NEW.grant_generation,NEW.region_id,NEW.operator_id,NEW.endpoint_id))
 OR NOT EXISTS (SELECT 1 FROM svitlo_observations o WHERE (o.id,o.grant_generation,o.region_id,o.operator_id,o.endpoint_id,o.policy_revision,o.operator_generation)=(NEW.observation_id,NEW.grant_generation,NEW.region_id,NEW.operator_id,NEW.endpoint_id,NEW.policy_revision,NEW.operator_generation))
 OR NOT EXISTS (SELECT 1 FROM svitlo_observation_publications op WHERE op.observation_id=NEW.observation_id)
 OR NOT EXISTS (SELECT 1 FROM operator_policy p WHERE (p.region_id,p.operator_id,p.generation)=(NEW.region_id,NEW.operator_id,NEW.operator_generation))
 OR NOT EXISTS (SELECT 1 FROM regional_policy_revision r WHERE r.region_id=NEW.region_id AND r.revision=NEW.policy_revision)
BEGIN SELECT RAISE(ABORT,'svitlo activation not eligible'); END;
CREATE TRIGGER svitlo_activation_guard_update BEFORE UPDATE OF region_id,operator_id,source_id,endpoint_id,grant_generation,policy_revision,operator_generation,observation_id ON svitlo_activation
WHEN NOT EXISTS (SELECT 1 FROM svitlo_route_scopes sc WHERE (sc.generation,sc.region_id,sc.operator_id,sc.endpoint_id)=(NEW.grant_generation,NEW.region_id,NEW.operator_id,NEW.endpoint_id))
 OR NOT EXISTS (SELECT 1 FROM svitlo_observations o WHERE (o.id,o.grant_generation,o.region_id,o.operator_id,o.endpoint_id,o.policy_revision,o.operator_generation)=(NEW.observation_id,NEW.grant_generation,NEW.region_id,NEW.operator_id,NEW.endpoint_id,NEW.policy_revision,NEW.operator_generation))
 OR NOT EXISTS (SELECT 1 FROM svitlo_observation_publications op WHERE op.observation_id=NEW.observation_id)
 OR NOT EXISTS (SELECT 1 FROM operator_policy p WHERE (p.region_id,p.operator_id,p.generation)=(NEW.region_id,NEW.operator_id,NEW.operator_generation))
 OR NOT EXISTS (SELECT 1 FROM regional_policy_revision r WHERE r.region_id=NEW.region_id AND r.revision=NEW.policy_revision)
BEGIN SELECT RAISE(ABORT,'svitlo activation not eligible'); END;

CREATE TABLE svitlo_snapshot_coverage (
  snapshot_id TEXT PRIMARY KEY REFERENCES snapshots(id) ON DELETE CASCADE,
  coverage_version INTEGER NOT NULL CHECK(typeof(coverage_version)='integer' AND coverage_version=1),
  coverage_digest TEXT NOT NULL CHECK(length(coverage_digest)=64 AND coverage_digest NOT GLOB '*[^0-9a-f]*'),
  atoms_json TEXT NOT NULL CHECK(length(CAST(atoms_json AS BLOB))<=65536 AND json_valid(atoms_json))
);
CREATE TRIGGER svitlo_snapshot_coverage_admit_insert BEFORE INSERT ON svitlo_snapshot_coverage
WHEN NOT EXISTS (SELECT 1 FROM snapshots s WHERE s.id=NEW.snapshot_id AND s.source_id='svitlo')
 OR json_type(NEW.atoms_json) IS NOT 'array'
 OR json_array_length(NEW.atoms_json) NOT BETWEEN 1 AND 288
 OR EXISTS (
  SELECT 1 FROM json_each(NEW.atoms_json) e
  WHERE e.type IS NOT 'object'
   OR (SELECT count(*) FROM json_each(e.value))<>3
   OR EXISTS (SELECT 1 FROM json_each(e.value) f WHERE f.key NOT IN ('kind','start','end'))
   OR json_type(e.value,'$.kind') IS NOT 'text'
   OR json_extract(e.value,'$.kind') NOT IN ('definite','possible','unknown','clearance')
   OR json_type(e.value,'$.start') IS NOT 'integer'
   OR json_type(e.value,'$.end') IS NOT 'integer'
   OR json_extract(e.value,'$.start') NOT BETWEEN 0 AND 1439
   OR json_extract(e.value,'$.end') NOT BETWEEN 1 AND 1440
   OR json_extract(e.value,'$.end')<=json_extract(e.value,'$.start')
   OR (CAST(e.key AS INTEGER)=0 AND json_extract(e.value,'$.start')<>0)
   OR (CAST(e.key AS INTEGER)>0 AND json_extract(e.value,'$.start') <> (
     SELECT json_extract(p.value,'$.end') FROM json_each(NEW.atoms_json) p
     WHERE CAST(p.key AS INTEGER)=CAST(e.key AS INTEGER)-1))
 )
 OR (SELECT json_extract(value,'$.end') FROM json_each(NEW.atoms_json)
     WHERE CAST(key AS INTEGER)=(SELECT count(*)-1 FROM json_each(NEW.atoms_json)))<>1440
BEGIN SELECT RAISE(ABORT,'invalid svitlo snapshot coverage'); END;
CREATE TRIGGER svitlo_snapshot_coverage_admit_update BEFORE UPDATE ON svitlo_snapshot_coverage
WHEN NEW.snapshot_id IS NOT OLD.snapshot_id
 OR NOT EXISTS (SELECT 1 FROM snapshots s WHERE s.id=NEW.snapshot_id AND s.source_id='svitlo')
 OR json_type(NEW.atoms_json) IS NOT 'array'
 OR json_array_length(NEW.atoms_json) NOT BETWEEN 1 AND 288
 OR EXISTS (
  SELECT 1 FROM json_each(NEW.atoms_json) e
  WHERE e.type IS NOT 'object'
   OR (SELECT count(*) FROM json_each(e.value))<>3
   OR EXISTS (SELECT 1 FROM json_each(e.value) f WHERE f.key NOT IN ('kind','start','end'))
   OR json_type(e.value,'$.kind') IS NOT 'text'
   OR json_extract(e.value,'$.kind') NOT IN ('definite','possible','unknown','clearance')
   OR json_type(e.value,'$.start') IS NOT 'integer'
   OR json_type(e.value,'$.end') IS NOT 'integer'
   OR json_extract(e.value,'$.start') NOT BETWEEN 0 AND 1439
   OR json_extract(e.value,'$.end') NOT BETWEEN 1 AND 1440
   OR json_extract(e.value,'$.end')<=json_extract(e.value,'$.start')
   OR (CAST(e.key AS INTEGER)=0 AND json_extract(e.value,'$.start')<>0)
   OR (CAST(e.key AS INTEGER)>0 AND json_extract(e.value,'$.start') <> (
     SELECT json_extract(p.value,'$.end') FROM json_each(NEW.atoms_json) p
     WHERE CAST(p.key AS INTEGER)=CAST(e.key AS INTEGER)-1))
 )
 OR (SELECT json_extract(value,'$.end') FROM json_each(NEW.atoms_json)
     WHERE CAST(key AS INTEGER)=(SELECT count(*)-1 FROM json_each(NEW.atoms_json)))<>1440
BEGIN SELECT RAISE(ABORT,'invalid svitlo snapshot coverage'); END;
CREATE TRIGGER svitlo_snapshot_coverage_no_delete BEFORE DELETE ON svitlo_snapshot_coverage
WHEN EXISTS (SELECT 1 FROM snapshots s WHERE s.id=OLD.snapshot_id)
BEGIN SELECT RAISE(ABORT,'svitlo snapshot coverage immutable'); END;

CREATE TABLE svitlo_journal_coverage (
  journal_seq INTEGER PRIMARY KEY REFERENCES publication_journal(seq) ON DELETE RESTRICT,
  coverage_version INTEGER NOT NULL CHECK(typeof(coverage_version)='integer' AND coverage_version=1),
  coverage_digest TEXT NOT NULL CHECK(length(coverage_digest)=64 AND coverage_digest NOT GLOB '*[^0-9a-f]*'),
  atoms_json TEXT NOT NULL CHECK(length(CAST(atoms_json AS BLOB))<=65536 AND json_valid(atoms_json))
);
CREATE TRIGGER svitlo_publication_journal_requires_coverage BEFORE INSERT ON publication_journal
WHEN NEW.source='svitlo' AND NOT EXISTS (
 SELECT 1 FROM snapshots s JOIN svitlo_snapshot_coverage c ON c.snapshot_id=s.id
 WHERE s.source_id='svitlo' AND s.region_id=NEW.region AND s.operator_id=NEW.operator
  AND s.queue_key=NEW.queue AND s.date_label=NEW.date_label AND s.canonical_digest=NEW.digest
) BEGIN SELECT RAISE(ABORT,'svitlo publication requires coverage'); END;
CREATE TRIGGER svitlo_publication_journal_copy_coverage AFTER INSERT ON publication_journal
WHEN NEW.source='svitlo' BEGIN
 INSERT INTO svitlo_journal_coverage(journal_seq,coverage_version,coverage_digest,atoms_json)
 SELECT NEW.seq,c.coverage_version,c.coverage_digest,c.atoms_json
 FROM snapshots s JOIN svitlo_snapshot_coverage c ON c.snapshot_id=s.id
 WHERE s.source_id='svitlo' AND s.region_id=NEW.region AND s.operator_id=NEW.operator
  AND s.queue_key=NEW.queue AND s.date_label=NEW.date_label AND s.canonical_digest=NEW.digest;
END;
CREATE TRIGGER svitlo_journal_coverage_admit BEFORE INSERT ON svitlo_journal_coverage
WHEN NOT EXISTS (
 SELECT 1 FROM publication_journal j
 JOIN snapshots s ON s.source_id='svitlo' AND s.region_id=j.region AND s.operator_id=j.operator AND s.queue_key=j.queue AND s.date_label=j.date_label AND s.canonical_digest=j.digest
 JOIN svitlo_snapshot_coverage c ON c.snapshot_id=s.id
 WHERE j.seq=NEW.journal_seq AND j.source='svitlo'
  AND (NEW.coverage_version,NEW.coverage_digest,NEW.atoms_json)=(c.coverage_version,c.coverage_digest,c.atoms_json)
) BEGIN SELECT RAISE(ABORT,'svitlo journal coverage mismatch'); END;
CREATE TRIGGER svitlo_journal_coverage_no_update BEFORE UPDATE ON svitlo_journal_coverage
BEGIN SELECT RAISE(ABORT,'svitlo journal coverage immutable'); END;
CREATE TRIGGER svitlo_journal_coverage_no_delete BEFORE DELETE ON svitlo_journal_coverage
BEGIN SELECT RAISE(ABORT,'svitlo journal coverage immutable'); END;

CREATE TRIGGER svitlo_journal_scope_immutable BEFORE UPDATE OF source,region,operator,queue ON publication_journal
WHEN (NEW.source,NEW.region,NEW.operator,NEW.queue) IS NOT (OLD.source,OLD.region,OLD.operator,OLD.queue)
 AND EXISTS (SELECT 1 FROM svitlo_observation_publications WHERE journal_seq=OLD.seq)
BEGIN SELECT RAISE(ABORT,'svitlo observation publication scope immutable'); END;

CREATE TABLE svitlo_source_attempts (
  attempt_id TEXT PRIMARY KEY CHECK(length(CAST(attempt_id AS BLOB)) BETWEEN 1 AND 128 AND attempt_id=trim(attempt_id)),
  fetch_group_id TEXT NOT NULL CHECK(length(CAST(fetch_group_id AS BLOB)) BETWEEN 1 AND 128 AND fetch_group_id=trim(fetch_group_id)),
  grant_generation INTEGER NOT NULL CHECK(typeof(grant_generation)='integer' AND grant_generation>0),
  grant_id TEXT NOT NULL CHECK(length(CAST(grant_id AS BLOB)) BETWEEN 1 AND 128 AND grant_id=trim(grant_id)),
  region_id TEXT NOT NULL CHECK(region_id IN ('mykolaiv','dnipro','odesa')),
  endpoint_id TEXT NOT NULL CHECK(endpoint_id IN ('mykolaiv','dnipro','dnipro-cek','odesa')),
  policy_revision INTEGER NOT NULL CHECK(typeof(policy_revision)='integer' AND policy_revision>0),
  ordinal INTEGER NOT NULL CHECK(typeof(ordinal)='integer' AND ordinal BETWEEN 1 AND 64),
  started_at INTEGER NOT NULL CHECK(typeof(started_at)='integer' AND started_at BETWEEN 0 AND 253402300799999),
  expires_at INTEGER NOT NULL CHECK(typeof(expires_at)='integer' AND expires_at>started_at AND expires_at<=started_at+2592000000),
  protected_until INTEGER NOT NULL CHECK(typeof(protected_until)='integer' AND protected_until BETWEEN started_at AND started_at+300000),
  coordinator INTEGER NOT NULL DEFAULT 0 CHECK(coordinator IN (0,1)),
  sealed INTEGER NOT NULL DEFAULT 0 CHECK(sealed IN (0,1)),
  expected_results INTEGER CHECK(expected_results BETWEEN 0 AND 16),
  evicting INTEGER NOT NULL DEFAULT 0 CHECK(evicting IN (0,1)),
  http_succeeded INTEGER CHECK(http_succeeded IN (0,1)),
  http_status INTEGER CHECK(http_status BETWEEN 100 AND 599),
  changed INTEGER CHECK(changed IN (0,1)),
  elapsed_ms INTEGER CHECK(elapsed_ms BETWEEN 0 AND 2592000000),
  received_bytes INTEGER CHECK(received_bytes BETWEEN 0 AND 1099511627776),
  transport_class TEXT NOT NULL DEFAULT 'pending' CHECK(transport_class IN ('pending','ok','transport','read','cancelled','status','timeout','unknown')),
  connection_reused INTEGER CHECK(connection_reused IN (0,1)),
  CHECK((region_id='mykolaiv' AND endpoint_id='mykolaiv') OR (region_id='dnipro' AND endpoint_id IN ('dnipro','dnipro-cek')) OR (region_id='odesa' AND endpoint_id='odesa')),
  UNIQUE(fetch_group_id,ordinal)
);
CREATE TRIGGER svitlo_source_attempt_admit BEFORE INSERT ON svitlo_source_attempts
WHEN (SELECT attempts FROM source_storage_usage WHERE id=1)>=100000
 OR (SELECT count(*) FROM (
   SELECT fetch_group_id FROM source_attempts WHERE fetch_group_id=NEW.fetch_group_id
   UNION ALL SELECT fetch_group_id FROM svitlo_source_attempts WHERE fetch_group_id=NEW.fetch_group_id
 ) WHERE fetch_group_id=NEW.fetch_group_id)>=64
 OR EXISTS (SELECT 1 FROM source_attempts WHERE fetch_group_id=NEW.fetch_group_id AND coordinator=1 AND (sealed=1 OR evicting=1))
 OR EXISTS (SELECT 1 FROM svitlo_source_attempts WHERE fetch_group_id=NEW.fetch_group_id AND coordinator=1 AND (sealed=1 OR evicting=1))
BEGIN SELECT RAISE(ABORT,'svitlo history group unavailable'); END;
CREATE TRIGGER svitlo_source_attempt_count AFTER INSERT ON svitlo_source_attempts
BEGIN UPDATE source_storage_usage SET attempts=attempts+1 WHERE id=1; END;
CREATE TRIGGER svitlo_source_attempt_uncount AFTER DELETE ON svitlo_source_attempts
BEGIN UPDATE source_storage_usage SET attempts=attempts-1 WHERE id=1; END;
CREATE TRIGGER svitlo_source_attempt_immutable BEFORE UPDATE ON svitlo_source_attempts
WHEN NEW.attempt_id IS NOT OLD.attempt_id OR NEW.fetch_group_id IS NOT OLD.fetch_group_id
 OR NEW.grant_generation IS NOT OLD.grant_generation OR NEW.grant_id IS NOT OLD.grant_id
 OR NEW.region_id IS NOT OLD.region_id OR NEW.endpoint_id IS NOT OLD.endpoint_id
 OR NEW.policy_revision IS NOT OLD.policy_revision OR NEW.ordinal IS NOT OLD.ordinal
 OR NEW.started_at IS NOT OLD.started_at OR NEW.expires_at IS NOT OLD.expires_at
 OR NEW.protected_until IS NOT OLD.protected_until OR NEW.coordinator IS NOT OLD.coordinator
 OR NEW.sealed<OLD.sealed OR NEW.evicting<OLD.evicting
BEGIN SELECT RAISE(ABORT,'svitlo history attempt immutable'); END;
CREATE INDEX svitlo_source_attempt_group ON svitlo_source_attempts(fetch_group_id,coordinator);
CREATE UNIQUE INDEX svitlo_source_group_coordinator ON svitlo_source_attempts(fetch_group_id) WHERE coordinator=1;
CREATE INDEX svitlo_source_attempt_expiry ON svitlo_source_attempts(expires_at,protected_until) WHERE coordinator=1;
CREATE INDEX svitlo_source_attempt_tombstone ON svitlo_source_attempts(evicting,started_at) WHERE coordinator=1;

CREATE TABLE svitlo_source_results (
  result_id TEXT PRIMARY KEY CHECK(length(CAST(result_id AS BLOB)) BETWEEN 1 AND 128 AND result_id=trim(result_id)),
  fetch_group_id TEXT NOT NULL CHECK(length(CAST(fetch_group_id AS BLOB)) BETWEEN 1 AND 128 AND fetch_group_id=trim(fetch_group_id)),
  coordinator_id TEXT NOT NULL REFERENCES svitlo_source_attempts(attempt_id) ON DELETE RESTRICT,
  grant_generation INTEGER NOT NULL CHECK(typeof(grant_generation)='integer' AND grant_generation>0),
  region_id TEXT NOT NULL CHECK(region_id IN ('mykolaiv','dnipro','odesa')),
  operator_id TEXT NOT NULL CHECK(operator_id IN ('mykolaivoblenergo','dnem','tsek','dtek-odesa')),
  endpoint_id TEXT NOT NULL CHECK(endpoint_id IN ('mykolaiv','dnipro','dnipro-cek','odesa')),
  round_id TEXT NOT NULL CHECK(length(CAST(round_id AS BLOB)) BETWEEN 1 AND 128 AND round_id=trim(round_id)),
  parser_version TEXT NOT NULL CHECK(length(CAST(parser_version AS BLOB)) BETWEEN 1 AND 128 AND parser_version=trim(parser_version)),
  started_at INTEGER NOT NULL CHECK(typeof(started_at)='integer' AND started_at BETWEEN 0 AND 253402300799999),
  completed_at INTEGER CHECK(completed_at IS NULL OR (typeof(completed_at)='integer' AND completed_at BETWEEN started_at AND 253402300799999)),
  expires_at INTEGER NOT NULL CHECK(typeof(expires_at)='integer' AND expires_at>started_at AND expires_at<=started_at+2592000000),
  parse_outcome TEXT NOT NULL DEFAULT 'pending' CHECK(parse_outcome IN ('pending','accepted','rejected','failed')),
  commit_outcome TEXT NOT NULL DEFAULT 'pending' CHECK(commit_outcome IN ('pending','confirmed','failed','unknown','unattempted')),
  changed INTEGER CHECK(changed IN (0,1)),
  failure_stage TEXT NOT NULL DEFAULT '' CHECK(failure_stage IN ('','fetch','parse','validation','commit','lease','cancelled','storage')),
  failure_class TEXT NOT NULL DEFAULT '' CHECK(failure_class IN ('','transport','read','status','parse','validation','lease','cancelled','unknown','storage','capacity')),
  CHECK(changed IS NULL OR (parse_outcome='accepted' AND commit_outcome='confirmed')),
  CHECK((region_id='mykolaiv' AND operator_id='mykolaivoblenergo' AND endpoint_id='mykolaiv')
     OR (region_id='dnipro' AND operator_id='dnem' AND endpoint_id='dnipro')
     OR (region_id='dnipro' AND operator_id='tsek' AND endpoint_id='dnipro-cek')
     OR (region_id='odesa' AND operator_id='dtek-odesa' AND endpoint_id='odesa'))
);
CREATE TRIGGER svitlo_source_result_admit BEFORE INSERT ON svitlo_source_results
WHEN (SELECT results FROM source_storage_usage WHERE id=1)>=100000
 OR NOT EXISTS (SELECT 1 FROM svitlo_source_attempts WHERE attempt_id=NEW.coordinator_id AND fetch_group_id=NEW.fetch_group_id AND grant_generation=NEW.grant_generation AND region_id=NEW.region_id AND coordinator=1 AND sealed=0 AND evicting=0)
 OR (SELECT count(*) FROM (
   SELECT fetch_group_id FROM source_results WHERE fetch_group_id=NEW.fetch_group_id
   UNION ALL SELECT fetch_group_id FROM svitlo_source_results WHERE fetch_group_id=NEW.fetch_group_id
 ) WHERE fetch_group_id=NEW.fetch_group_id)>=16
BEGIN SELECT RAISE(ABORT,'svitlo history group unavailable'); END;
CREATE TRIGGER svitlo_source_result_count AFTER INSERT ON svitlo_source_results
BEGIN UPDATE source_storage_usage SET results=results+1 WHERE id=1; END;
CREATE TRIGGER svitlo_source_result_uncount AFTER DELETE ON svitlo_source_results
BEGIN UPDATE source_storage_usage SET results=results-1 WHERE id=1; END;
CREATE TRIGGER svitlo_source_result_immutable BEFORE UPDATE ON svitlo_source_results
WHEN NEW.result_id IS NOT OLD.result_id OR NEW.fetch_group_id IS NOT OLD.fetch_group_id
 OR NEW.coordinator_id IS NOT OLD.coordinator_id OR NEW.grant_generation IS NOT OLD.grant_generation
 OR NEW.region_id IS NOT OLD.region_id OR NEW.operator_id IS NOT OLD.operator_id
 OR NEW.endpoint_id IS NOT OLD.endpoint_id OR NEW.round_id IS NOT OLD.round_id
 OR NEW.parser_version IS NOT OLD.parser_version OR NEW.started_at IS NOT OLD.started_at
 OR NEW.expires_at IS NOT OLD.expires_at
BEGIN SELECT RAISE(ABORT,'svitlo history result immutable'); END;
CREATE INDEX svitlo_source_result_group ON svitlo_source_results(fetch_group_id,result_id);
CREATE INDEX svitlo_source_result_expiry ON svitlo_source_results(expires_at);

CREATE TABLE svitlo_source_result_attempts (
  result_id TEXT NOT NULL REFERENCES svitlo_source_results(result_id) ON DELETE RESTRICT,
  attempt_id TEXT NOT NULL REFERENCES svitlo_source_attempts(attempt_id) ON DELETE RESTRICT,
  PRIMARY KEY(result_id,attempt_id)
);
CREATE TRIGGER svitlo_source_consumption_admit BEFORE INSERT ON svitlo_source_result_attempts
WHEN (SELECT consumption_links FROM source_storage_usage WHERE id=1)>=200000
 OR NOT EXISTS (SELECT 1 FROM svitlo_source_results r JOIN svitlo_source_attempts a ON a.fetch_group_id=r.fetch_group_id JOIN svitlo_source_attempts c ON c.attempt_id=r.coordinator_id WHERE r.result_id=NEW.result_id AND a.attempt_id=NEW.attempt_id AND a.grant_generation=r.grant_generation AND a.region_id=r.region_id AND c.sealed=0 AND c.evicting=0)
 OR (SELECT count(*) FROM (
   SELECT r.fetch_group_id FROM source_result_attempts l JOIN source_results r ON r.result_id=l.result_id
    WHERE r.fetch_group_id=(SELECT fetch_group_id FROM svitlo_source_results WHERE result_id=NEW.result_id)
   UNION ALL
   SELECT r.fetch_group_id FROM svitlo_source_result_attempts l JOIN svitlo_source_results r ON r.result_id=l.result_id
    WHERE r.fetch_group_id=(SELECT fetch_group_id FROM svitlo_source_results WHERE result_id=NEW.result_id)
 ))>=128
BEGIN SELECT RAISE(ABORT,'svitlo history consumption unavailable'); END;
CREATE TRIGGER svitlo_source_consumption_count AFTER INSERT ON svitlo_source_result_attempts
BEGIN UPDATE source_storage_usage SET consumption_links=consumption_links+1 WHERE id=1; END;
CREATE TRIGGER svitlo_source_consumption_uncount AFTER DELETE ON svitlo_source_result_attempts
BEGIN UPDATE source_storage_usage SET consumption_links=consumption_links-1 WHERE id=1; END;
CREATE TRIGGER svitlo_source_consumption_immutable BEFORE UPDATE ON svitlo_source_result_attempts
WHEN NEW.result_id IS NOT OLD.result_id OR NEW.attempt_id IS NOT OLD.attempt_id
BEGIN SELECT RAISE(ABORT,'svitlo history consumption immutable'); END;
CREATE INDEX svitlo_source_consumption_reverse ON svitlo_source_result_attempts(attempt_id,result_id);

CREATE TABLE svitlo_source_result_publications (
  result_id TEXT NOT NULL REFERENCES svitlo_source_results(result_id) ON DELETE RESTRICT,
  journal_seq INTEGER NOT NULL REFERENCES publication_journal(seq) ON DELETE RESTRICT,
  PRIMARY KEY(result_id,journal_seq)
);
CREATE TRIGGER svitlo_source_result_publication_admit BEFORE INSERT ON svitlo_source_result_publications
WHEN NOT EXISTS (
 SELECT 1 FROM svitlo_source_results r JOIN publication_journal j ON j.seq=NEW.journal_seq
 WHERE r.result_id=NEW.result_id AND j.source='svitlo' AND j.region=r.region_id AND j.operator=r.operator_id
) OR (SELECT count(*) FROM svitlo_source_result_publications WHERE result_id=NEW.result_id)>=256
BEGIN SELECT RAISE(ABORT,'svitlo history publication link unavailable'); END;
CREATE TRIGGER svitlo_source_result_publication_immutable BEFORE UPDATE ON svitlo_source_result_publications
BEGIN SELECT RAISE(ABORT,'svitlo history publication immutable'); END;

CREATE VIEW svitlo_current_authorization AS
SELECT g.generation,g.grant_id,g.issuer,g.state,g.manifest_digest,g.profile_digest,g.evidence_digest,g.terms_ref,
 g.issued_at,g.not_before,g.expires_at,g.regional_requests_per_hour,g.global_requests_per_hour,g.min_interval_seconds,
 g.regional_concurrency,g.global_concurrency,g.max_response_header_bytes,g.max_response_header_fields,
 g.metadata_retention_days,g.attest_automated_access,g.attest_retention,g.attest_unattributed_use,g.recorded_at
FROM svitlo_authorization_head h JOIN svitlo_authorization_generations g ON g.generation=h.generation
WHERE g.state='active' AND julianday(g.not_before)<=julianday('now') AND julianday(g.expires_at)>julianday('now');

CREATE VIEW current_svitlo_observation AS
SELECT a.region_id,a.operator_id,a.grant_generation,a.endpoint_id,a.policy_revision,a.operator_generation,a.epoch,a.observation_id,a.source_id
FROM svitlo_activation a
JOIN svitlo_route_scopes sc ON (sc.generation,sc.region_id,sc.operator_id,sc.endpoint_id)=(a.grant_generation,a.region_id,a.operator_id,a.endpoint_id)
JOIN svitlo_current_authorization g ON g.generation=a.grant_generation
JOIN regions r ON r.id=a.region_id AND r.enabled=1
JOIN operator_policy p ON (p.region_id,p.operator_id,p.generation)=(a.region_id,a.operator_id,a.operator_generation)
JOIN regional_policy_revision v ON v.region_id=a.region_id AND v.revision=a.policy_revision
WHERE EXISTS (SELECT 1 FROM svitlo_observation_publications op WHERE op.observation_id=a.observation_id)
 AND NOT EXISTS (
  SELECT 1 FROM svitlo_observation_publications op
  LEFT JOIN svitlo_observation_publication_snapshots s ON (s.observation_id,s.journal_seq)=(op.observation_id,op.journal_seq)
  LEFT JOIN svitlo_route_bindings b ON (b.generation,b.region_id,b.operator_id,b.endpoint_id,b.queue_key)=(a.grant_generation,a.region_id,a.operator_id,a.endpoint_id,s.queue)
  WHERE op.observation_id=a.observation_id AND (
   s.observation_id IS NULL OR b.queue_key IS NULL
   OR (s.source,s.region,s.operator) IS NOT ('svitlo',a.region_id,a.operator_id)
   OR s.date_label='' OR s.stale<>0
  )
 );

CREATE VIEW authorized_svitlo_publications AS
SELECT a.grant_generation,a.region_id,a.operator_id,a.endpoint_id,a.policy_revision,a.operator_generation,a.epoch,a.observation_id,
 g.grant_id,g.manifest_digest,g.expires_at,
 s.journal_seq,s.source,s.queue,s.date_label,s.state,s.stale,s.intervals_json,s.digest,s.fetched_at,s.published_at,
 s.last_seen_at,s.created_at,s.unavailable_reason,
 s.coverage_version,s.coverage_digest,s.coverage_atoms_json
FROM current_svitlo_observation a
JOIN svitlo_authorization_generations g ON g.generation=a.grant_generation
JOIN svitlo_observation_publication_snapshots s ON s.observation_id=a.observation_id;

CREATE VIEW current_schedule_selection AS
SELECT 'live' AS selection_kind, c.region_id,c.operator_id,c.source_id,c.endpoint_id,
 v.revision AS policy_revision,c.generation AS authority_generation,0 AS grant_generation,'' AS grant_id,
 c.observation_id,j.seq AS journal_seq,j.queue,j.date_label,j.state,j.stale,j.intervals_json,j.digest,
 j.fetched_at,j.published_at,j.last_seen_at,j.created_at,j.unavailable_reason,
 0 AS coverage_version,'' AS coverage_digest,'' AS coverage_atoms_json
FROM current_operator_observation c
JOIN regional_policy_revision v ON v.region_id=c.region_id
JOIN active_usable_publications j ON (j.region,j.operator,j.source)=(c.region_id,c.operator_id,c.source_id)
UNION ALL
SELECT 'reserved_fallback' AS selection_kind, s.region_id,s.operator_id,s.source,s.endpoint_id,
 s.policy_revision,s.operator_generation,s.grant_generation,s.grant_id,
 s.observation_id,s.journal_seq,s.queue,s.date_label,s.state,s.stale,s.intervals_json,s.digest,
 s.fetched_at,s.published_at,s.last_seen_at,s.created_at,s.unavailable_reason,
 s.coverage_version,s.coverage_digest,s.coverage_atoms_json
FROM authorized_svitlo_publications s
WHERE NOT EXISTS (
 SELECT 1 FROM current_operator_observation c
 JOIN active_usable_publications lp ON (lp.region,lp.operator,lp.source)=(c.region_id,c.operator_id,c.source_id)
 WHERE c.region_id=s.region_id AND c.operator_id=s.operator_id
);
