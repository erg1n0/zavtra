-- Ancillary evidence only. No backfill and no cascading/deletion triggers.
CREATE TABLE source_storage_usage (
 id INTEGER PRIMARY KEY CHECK(id=1),
 attempts INTEGER NOT NULL DEFAULT 0 CHECK(attempts BETWEEN 0 AND 100000),
 results INTEGER NOT NULL DEFAULT 0 CHECK(results BETWEEN 0 AND 100000),
 consumption_links INTEGER NOT NULL DEFAULT 0 CHECK(consumption_links BETWEEN 0 AND 200000),
 result_bodies INTEGER NOT NULL DEFAULT 0 CHECK(result_bodies BETWEEN 0 AND 1000000),
 publication_links INTEGER NOT NULL DEFAULT 0 CHECK(publication_links BETWEEN 0 AND 200000),
 bodies INTEGER NOT NULL DEFAULT 0 CHECK(bodies BETWEEN 0 AND 100000),
 compressed_bytes INTEGER NOT NULL DEFAULT 0 CHECK(compressed_bytes BETWEEN 0 AND 67108864),
 cleanup_group TEXT, cleanup_digest BLOB, cleanup_reason TEXT CHECK(cleanup_reason IN ('expired','evicted')),
 CHECK(cleanup_group IS NULL OR cleanup_digest IS NULL)
);
INSERT INTO source_storage_usage(id) VALUES(1);
CREATE TABLE source_attempts (
 attempt_id TEXT PRIMARY KEY CHECK(length(attempt_id) BETWEEN 1 AND 128),
 fetch_group_id TEXT NOT NULL CHECK(length(fetch_group_id) BETWEEN 1 AND 128),
 source_id TEXT NOT NULL CHECK(source_id IN ('official','miyinvertor','ranok')),
 region_id TEXT NOT NULL CHECK(region_id IN ('mykolaiv','dnipro')),
 endpoint_id TEXT NOT NULL CHECK(endpoint_id IN ('gpv','time_series','active','gav','sgav','page','mykolaiv','dnipro','dnipro-cek')),
 ordinal INTEGER NOT NULL CHECK(ordinal BETWEEN 1 AND 64),
 started_at INTEGER NOT NULL CHECK(started_at BETWEEN 0 AND 253402300799999),
 expires_at INTEGER NOT NULL CHECK(expires_at=started_at+2592000000),
 protected_until INTEGER NOT NULL CHECK(protected_until BETWEEN started_at AND started_at+300000),
 coordinator INTEGER NOT NULL DEFAULT 0 CHECK(coordinator IN (0,1)),
 sealed INTEGER NOT NULL DEFAULT 0 CHECK(sealed IN (0,1)),
 expected_results INTEGER CHECK(expected_results BETWEEN 0 AND 16),
 evicting INTEGER NOT NULL DEFAULT 0 CHECK(evicting IN (0,1)),
 http_succeeded INTEGER CHECK(http_succeeded IN (0,1)), http_status INTEGER CHECK(http_status BETWEEN 100 AND 599),
 changed INTEGER CHECK(changed IN (0,1)),
 elapsed_ms INTEGER CHECK(elapsed_ms BETWEEN 0 AND 2592000000),
 received_bytes INTEGER CHECK(received_bytes BETWEEN 0 AND 1099511627776),
 transport_class TEXT NOT NULL DEFAULT 'pending' CHECK(transport_class IN ('pending','ok','transport','read','cancelled','status','timeout','unknown')),
 connection_reused INTEGER CHECK(connection_reused IN (0,1)),
 CHECK((source_id='official' AND region_id='mykolaiv' AND endpoint_id IN ('gpv','time_series','active','gav','sgav')) OR (source_id='ranok' AND region_id='mykolaiv' AND endpoint_id='page') OR (source_id='miyinvertor' AND ((region_id='mykolaiv' AND endpoint_id='mykolaiv') OR (region_id='dnipro' AND endpoint_id IN ('dnipro','dnipro-cek'))))),
 UNIQUE(fetch_group_id,ordinal)
);
CREATE UNIQUE INDEX source_group_coordinator ON source_attempts(fetch_group_id) WHERE coordinator=1;
CREATE INDEX source_attempt_expiry ON source_attempts(expires_at,protected_until) WHERE coordinator=1;
CREATE INDEX source_attempt_group ON source_attempts(fetch_group_id,coordinator);
CREATE INDEX source_attempt_tombstone ON source_attempts(evicting,started_at) WHERE coordinator=1;
CREATE TABLE source_results (
 result_id TEXT PRIMARY KEY CHECK(length(result_id) BETWEEN 1 AND 128),
 fetch_group_id TEXT NOT NULL CHECK(length(fetch_group_id) BETWEEN 1 AND 128),
 coordinator_id TEXT NOT NULL REFERENCES source_attempts(attempt_id) ON DELETE RESTRICT,
 source_id TEXT NOT NULL CHECK(source_id IN ('official','miyinvertor','ranok')),
 region_id TEXT NOT NULL CHECK(region_id IN ('mykolaiv','dnipro')),
 operator_id TEXT NOT NULL CHECK(operator_id IN ('mykolaivoblenergo','dnem','tsek')),
 round_id TEXT NOT NULL CHECK(length(round_id) BETWEEN 1 AND 128),
 parser_version TEXT NOT NULL CHECK(length(parser_version) BETWEEN 1 AND 128),
 started_at INTEGER NOT NULL CHECK(started_at BETWEEN 0 AND 253402300799999),
 completed_at INTEGER CHECK(completed_at BETWEEN started_at AND 253402300799999),
 expires_at INTEGER NOT NULL CHECK(expires_at=started_at+2592000000),
 parse_outcome TEXT NOT NULL DEFAULT 'pending' CHECK(parse_outcome IN ('pending','accepted','rejected','failed','catalogue_only')),
 commit_outcome TEXT NOT NULL DEFAULT 'pending' CHECK(commit_outcome IN ('pending','confirmed','failed','unknown','unattempted')),
 changed INTEGER CHECK(changed IN (0,1)),
 failure_stage TEXT NOT NULL DEFAULT '' CHECK(failure_stage IN ('','fetch','parse','validation','commit','lease','cancelled','storage')),
 failure_class TEXT NOT NULL DEFAULT '' CHECK(failure_class IN ('','transport','read','status','parse','validation','lease','cancelled','unknown','storage','capacity')),
 CHECK(changed IS NULL OR (parse_outcome='accepted' AND commit_outcome='confirmed')),
 CHECK((region_id='mykolaiv' AND operator_id='mykolaivoblenergo') OR (region_id='dnipro' AND source_id='miyinvertor' AND operator_id IN ('dnem','tsek')))
);
CREATE INDEX source_result_group ON source_results(fetch_group_id,result_id);
CREATE INDEX source_result_expiry ON source_results(expires_at);
CREATE TABLE source_result_attempts (
 result_id TEXT NOT NULL REFERENCES source_results(result_id) ON DELETE RESTRICT,
 attempt_id TEXT NOT NULL REFERENCES source_attempts(attempt_id) ON DELETE RESTRICT,
 PRIMARY KEY(result_id,attempt_id)
);
CREATE INDEX source_consumption_reverse ON source_result_attempts(attempt_id,result_id);
CREATE TABLE source_bodies (
 digest BLOB PRIMARY KEY CHECK(typeof(digest)='blob' AND length(digest)=32),
 format TEXT NOT NULL CHECK(format IN ('html','json')),
 raw_bytes INTEGER NOT NULL CHECK(raw_bytes BETWEEN 0 AND 4194304),
 gzip_bytes INTEGER NOT NULL CHECK(gzip_bytes BETWEEN 0 AND 4194304),
 gzip BLOB NOT NULL CHECK(typeof(gzip)='blob' AND length(gzip)=gzip_bytes),
 created_at INTEGER NOT NULL CHECK(created_at BETWEEN 0 AND 253402300799999),
 expires_at INTEGER NOT NULL CHECK(expires_at>created_at AND expires_at<=created_at+604800000),
 evicting INTEGER NOT NULL DEFAULT 0 CHECK(evicting IN (0,1))
);
CREATE INDEX source_body_expiry ON source_bodies(expires_at);
CREATE INDEX source_body_oldest ON source_bodies(created_at);
CREATE TABLE source_result_bodies (
 result_id TEXT NOT NULL REFERENCES source_results(result_id) ON DELETE RESTRICT,
 endpoint_id TEXT NOT NULL CHECK(endpoint_id IN ('gpv','time_series','active','gav','sgav','page','mykolaiv','dnipro','dnipro-cek')),
 purpose TEXT NOT NULL CHECK(purpose IN ('changed_publication','parser_rejection')),
 selected_attempt_id TEXT REFERENCES source_attempts(attempt_id) ON DELETE RESTRICT,
 digest BLOB REFERENCES source_bodies(digest) ON DELETE RESTRICT,
 availability TEXT NOT NULL CHECK(availability IN ('available','missing','failed','raw_too_large','compressed_too_large','capacity','storage_failure','unavailable','expired','evicted')),
 CHECK((digest IS NOT NULL AND availability='available') OR (digest IS NULL AND availability<>'available')),
 PRIMARY KEY(result_id,endpoint_id,purpose)
);
CREATE INDEX source_result_body_digest ON source_result_bodies(digest);
CREATE INDEX source_result_body_attempt ON source_result_bodies(selected_attempt_id);
CREATE TABLE source_publication_bodies (
 result_id TEXT NOT NULL REFERENCES source_results(result_id) ON DELETE RESTRICT,
 journal_seq INTEGER NOT NULL REFERENCES publication_journal(seq) ON DELETE RESTRICT,
 endpoint_id TEXT NOT NULL,
 purpose TEXT NOT NULL DEFAULT 'changed_publication' CHECK(purpose='changed_publication'),
 selected_attempt_id TEXT NOT NULL REFERENCES source_attempts(attempt_id) ON DELETE RESTRICT,
 digest BLOB NOT NULL REFERENCES source_bodies(digest) ON DELETE RESTRICT,
 PRIMARY KEY(result_id,journal_seq,endpoint_id),
 FOREIGN KEY(result_id,endpoint_id,purpose) REFERENCES source_result_bodies(result_id,endpoint_id,purpose) ON DELETE RESTRICT
);
CREATE INDEX source_publication_revision ON source_publication_bodies(journal_seq);
CREATE INDEX source_publication_digest ON source_publication_bodies(digest);
CREATE INDEX source_publication_attempt ON source_publication_bodies(selected_attempt_id);
CREATE TRIGGER source_attempt_admit BEFORE INSERT ON source_attempts BEGIN
 SELECT CASE WHEN (SELECT count(*) FROM source_attempts WHERE fetch_group_id=NEW.fetch_group_id)>=64 OR EXISTS(SELECT 1 FROM source_attempts WHERE fetch_group_id=NEW.fetch_group_id AND coordinator=1 AND (sealed=1 OR evicting=1)) THEN RAISE(ABORT,'history group unavailable') END;
END;
CREATE TRIGGER source_result_admit BEFORE INSERT ON source_results BEGIN
 SELECT CASE WHEN NOT EXISTS(SELECT 1 FROM source_attempts WHERE attempt_id=NEW.coordinator_id AND fetch_group_id=NEW.fetch_group_id AND source_id=NEW.source_id AND region_id=NEW.region_id AND coordinator=1 AND sealed=0 AND evicting=0) OR (SELECT count(*) FROM source_results WHERE fetch_group_id=NEW.fetch_group_id)>=16 THEN RAISE(ABORT,'history group unavailable') END;
END;
CREATE TRIGGER source_consumption_admit BEFORE INSERT ON source_result_attempts BEGIN
 SELECT CASE WHEN NOT EXISTS(SELECT 1 FROM source_results r JOIN source_attempts a ON a.fetch_group_id=r.fetch_group_id JOIN source_attempts c ON c.attempt_id=r.coordinator_id WHERE r.result_id=NEW.result_id AND a.attempt_id=NEW.attempt_id AND c.sealed=0 AND c.evicting=0) OR (SELECT count(*) FROM source_result_attempts l JOIN source_results r ON r.result_id=l.result_id WHERE r.fetch_group_id=(SELECT fetch_group_id FROM source_results WHERE result_id=NEW.result_id))>=128 THEN RAISE(ABORT,'history consumption unavailable') END;
END;
CREATE TRIGGER source_body_admit AFTER INSERT ON source_bodies BEGIN
 UPDATE source_storage_usage SET bodies=bodies+1,compressed_bytes=compressed_bytes+NEW.gzip_bytes WHERE id=1;
END;
CREATE TRIGGER source_result_body_admit BEFORE INSERT ON source_result_bodies BEGIN
 SELECT CASE WHEN NOT EXISTS(SELECT 1 FROM source_results r JOIN source_attempts c ON c.attempt_id=r.coordinator_id WHERE r.result_id=NEW.result_id AND c.evicting=0 AND ((r.source_id='official' AND NEW.endpoint_id IN ('gpv','time_series','active','gav','sgav')) OR (r.source_id='ranok' AND NEW.endpoint_id='page') OR (r.source_id='miyinvertor' AND ((r.operator_id='mykolaivoblenergo' AND NEW.endpoint_id='mykolaiv') OR (r.operator_id='dnem' AND NEW.endpoint_id='dnipro') OR (r.operator_id='tsek' AND NEW.endpoint_id='dnipro-cek'))))) OR (SELECT count(*) FROM source_result_bodies WHERE result_id=NEW.result_id)>=10 OR (NEW.digest IS NOT NULL AND NOT EXISTS(SELECT 1 FROM source_bodies WHERE digest=NEW.digest AND evicting=0)) OR (NEW.selected_attempt_id IS NOT NULL AND NOT EXISTS(SELECT 1 FROM source_result_attempts l JOIN source_attempts a ON a.attempt_id=l.attempt_id WHERE l.result_id=NEW.result_id AND a.attempt_id=NEW.selected_attempt_id AND a.endpoint_id=NEW.endpoint_id AND a.http_succeeded=1)) THEN RAISE(ABORT,'history evidence unavailable') END;
END;
CREATE TRIGGER source_publication_body_admit BEFORE INSERT ON source_publication_bodies BEGIN
 SELECT CASE WHEN (SELECT count(*) FROM source_publication_bodies WHERE journal_seq=NEW.journal_seq)>=10 OR NOT EXISTS(SELECT 1 FROM source_result_bodies b JOIN source_results r ON r.result_id=b.result_id JOIN source_attempts c ON c.attempt_id=r.coordinator_id JOIN source_bodies d ON d.digest=b.digest WHERE b.result_id=NEW.result_id AND b.endpoint_id=NEW.endpoint_id AND b.purpose=NEW.purpose AND b.digest=NEW.digest AND b.selected_attempt_id=NEW.selected_attempt_id AND r.changed=1 AND r.commit_outcome='confirmed' AND c.evicting=0 AND d.evicting=0) THEN RAISE(ABORT,'history publication unavailable') END;
END;
CREATE TRIGGER source_attempt_count AFTER INSERT ON source_attempts BEGIN
 UPDATE source_storage_usage SET attempts=attempts+1 WHERE id=1;
END;
CREATE TRIGGER source_result_count AFTER INSERT ON source_results BEGIN
 UPDATE source_storage_usage SET results=results+1 WHERE id=1;
END;
CREATE TRIGGER source_consumption_count AFTER INSERT ON source_result_attempts BEGIN
 UPDATE source_storage_usage SET consumption_links=consumption_links+1 WHERE id=1;
END;
CREATE TRIGGER source_result_body_count AFTER INSERT ON source_result_bodies BEGIN
 UPDATE source_storage_usage SET result_bodies=result_bodies+1 WHERE id=1;
END;
CREATE TRIGGER source_publication_body_count AFTER INSERT ON source_publication_bodies BEGIN
 UPDATE source_storage_usage SET publication_links=publication_links+1 WHERE id=1;
END;
CREATE INDEX source_group_oldest ON source_attempts(started_at,protected_until) WHERE coordinator=1;
-- Identity/reference updates are forbidden; expiry detaches are one-way.
CREATE TRIGGER source_result_body_no_reattach BEFORE UPDATE ON source_result_bodies
WHEN NEW.result_id<>OLD.result_id OR NEW.endpoint_id<>OLD.endpoint_id OR NEW.purpose<>OLD.purpose OR NEW.selected_attempt_id IS NOT OLD.selected_attempt_id OR (NEW.digest IS NOT OLD.digest AND NEW.digest IS NOT NULL)
BEGIN SELECT RAISE(ABORT,'history association immutable'); END;
CREATE TRIGGER source_body_immutable BEFORE UPDATE ON source_bodies
WHEN NEW.digest IS NOT OLD.digest OR NEW.gzip IS NOT OLD.gzip OR NEW.raw_bytes<>OLD.raw_bytes OR NEW.gzip_bytes<>OLD.gzip_bytes OR NEW.created_at<>OLD.created_at OR NEW.expires_at<>OLD.expires_at OR NEW.format<>OLD.format OR NEW.evicting<OLD.evicting
BEGIN SELECT RAISE(ABORT,'history body immutable'); END;
-- RAISE(ABORT) also protects admission when a caller uses OR IGNORE.
CREATE TRIGGER source_attempt_capacity BEFORE INSERT ON source_attempts
WHEN (SELECT attempts FROM source_storage_usage WHERE id=1)>=100000
BEGIN SELECT RAISE(ABORT,'history capacity'); END;
CREATE TRIGGER source_result_capacity BEFORE INSERT ON source_results
WHEN (SELECT results FROM source_storage_usage WHERE id=1)>=100000
BEGIN SELECT RAISE(ABORT,'history capacity'); END;
CREATE TRIGGER source_consumption_capacity BEFORE INSERT ON source_result_attempts
WHEN (SELECT consumption_links FROM source_storage_usage WHERE id=1)>=200000
BEGIN SELECT RAISE(ABORT,'history capacity'); END;
CREATE TRIGGER source_result_body_capacity BEFORE INSERT ON source_result_bodies
WHEN (SELECT result_bodies FROM source_storage_usage WHERE id=1)>=1000000
BEGIN SELECT RAISE(ABORT,'history capacity'); END;
CREATE TRIGGER source_publication_capacity BEFORE INSERT ON source_publication_bodies
WHEN (SELECT publication_links FROM source_storage_usage WHERE id=1)>=200000
BEGIN SELECT RAISE(ABORT,'history capacity'); END;
CREATE TRIGGER source_body_capacity BEFORE INSERT ON source_bodies
WHEN (SELECT bodies>=100000 OR compressed_bytes+NEW.gzip_bytes>67108864 FROM source_storage_usage WHERE id=1)
BEGIN SELECT RAISE(ABORT,'history capacity'); END;
CREATE TRIGGER source_attempt_immutable BEFORE UPDATE ON source_attempts
WHEN NEW.attempt_id IS NOT OLD.attempt_id OR NEW.fetch_group_id IS NOT OLD.fetch_group_id OR NEW.source_id IS NOT OLD.source_id OR NEW.region_id IS NOT OLD.region_id OR NEW.endpoint_id IS NOT OLD.endpoint_id OR NEW.ordinal<>OLD.ordinal OR NEW.started_at<>OLD.started_at OR NEW.expires_at<>OLD.expires_at OR NEW.protected_until<>OLD.protected_until OR NEW.coordinator<>OLD.coordinator OR NEW.sealed<OLD.sealed OR NEW.evicting<OLD.evicting
BEGIN SELECT RAISE(ABORT,'history attempt immutable'); END;
CREATE TRIGGER source_result_immutable BEFORE UPDATE ON source_results
WHEN NEW.result_id IS NOT OLD.result_id OR NEW.fetch_group_id IS NOT OLD.fetch_group_id OR NEW.coordinator_id IS NOT OLD.coordinator_id OR NEW.source_id IS NOT OLD.source_id OR NEW.region_id IS NOT OLD.region_id OR NEW.operator_id IS NOT OLD.operator_id OR NEW.round_id IS NOT OLD.round_id OR NEW.parser_version IS NOT OLD.parser_version OR NEW.started_at<>OLD.started_at OR NEW.expires_at<>OLD.expires_at
BEGIN SELECT RAISE(ABORT,'history result immutable'); END;
CREATE TRIGGER source_consumption_immutable BEFORE UPDATE ON source_result_attempts
WHEN NEW.result_id IS NOT OLD.result_id OR NEW.attempt_id IS NOT OLD.attempt_id
BEGIN SELECT RAISE(ABORT,'history consumption immutable'); END;
CREATE TRIGGER source_publication_immutable BEFORE UPDATE ON source_publication_bodies
BEGIN SELECT RAISE(ABORT,'history publication immutable'); END;
