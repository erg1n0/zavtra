CREATE TABLE publication_journal (
 seq INTEGER PRIMARY KEY AUTOINCREMENT,
 source TEXT NOT NULL,
 region TEXT NOT NULL,
 operator TEXT NOT NULL,
 queue TEXT NOT NULL,
 date_label TEXT NOT NULL,
 state TEXT NOT NULL CHECK (state IN ('scheduled','no_scheduled_outages','unpublished','unknown')),
 stale INTEGER NOT NULL DEFAULT 0 CHECK (stale IN (0,1)),
 intervals_json TEXT NOT NULL,
 digest TEXT NOT NULL,
 fetched_at TEXT NOT NULL,
 published_at TEXT,
 last_seen_at TEXT NOT NULL,
 created_at TEXT NOT NULL
);
CREATE INDEX publication_journal_stream_seq ON publication_journal(source, region, operator, queue, date_label, seq);
CREATE INDEX publication_journal_scope_date_seq ON publication_journal(region, operator, queue, date_label, seq);

CREATE TABLE profile_policy_history (
 id INTEGER PRIMARY KEY,
 user_id INTEGER NOT NULL REFERENCES users(id) ON DELETE CASCADE,
 kind TEXT NOT NULL CHECK (kind IN ('quiet','pause')),
 effective_from TEXT NOT NULL,
 effective_to TEXT,
 payload TEXT NOT NULL,
 captured_at TEXT NOT NULL
);
CREATE INDEX profile_policy_history_as_of ON profile_policy_history(user_id, kind, effective_from);

CREATE TABLE scope_watermarks (
 profile_id TEXT NOT NULL REFERENCES profiles(id) ON DELETE CASCADE,
 region TEXT NOT NULL,
 operator TEXT NOT NULL,
 queue TEXT NOT NULL,
 date_label TEXT NOT NULL,
 journal_seq INTEGER NOT NULL,
 windows_json TEXT NOT NULL,
 baseline_seq INTEGER NOT NULL,
 updated_at TEXT NOT NULL,
 PRIMARY KEY (profile_id, region, operator, queue, date_label)
);
CREATE TABLE change_batches (
 id INTEGER PRIMARY KEY AUTOINCREMENT,
 profile_id TEXT NOT NULL REFERENCES profiles(id) ON DELETE CASCADE,
 region TEXT NOT NULL,
 operator TEXT NOT NULL,
 queue TEXT NOT NULL,
 date_label TEXT NOT NULL,
 source TEXT NOT NULL,
 state TEXT NOT NULL CHECK (state IN ('open','reserved','closed')),
 baseline_seq INTEGER NOT NULL,
 baseline_windows TEXT NOT NULL,
 first_edit_at TEXT NOT NULL,
 deadline TEXT NOT NULL,
 reserved_seq INTEGER,
 reserved_windows TEXT,
 close_reason TEXT,
 suppressed_at TEXT,
 suppress_reason TEXT
);
CREATE UNIQUE INDEX change_batches_unresolved_scope ON change_batches(profile_id, region, operator, queue, date_label) WHERE state != 'closed';
CREATE INDEX change_batches_due ON change_batches(state, deadline);

CREATE TABLE batch_events (
 profile_id TEXT NOT NULL REFERENCES profiles(id) ON DELETE CASCADE,
 region TEXT NOT NULL,
 operator TEXT NOT NULL,
 queue TEXT NOT NULL,
 date_label TEXT NOT NULL,
 event_key TEXT NOT NULL,
 observed_at TEXT NOT NULL,
 source_revision INTEGER NOT NULL,
 kind TEXT NOT NULL,
 old_window TEXT,
 new_window TEXT,
 route TEXT NOT NULL CHECK (route IN ('immediate','queued','held')),
 routed_intent_key TEXT,
 consumed_by INTEGER,
 PRIMARY KEY (profile_id, region, operator, queue, date_label, event_key)
);

-- Take the current snapshot of each full stream, not its historical snapshots.
WITH ranked AS (
 SELECT s.*, row_number() OVER (
  PARTITION BY source_id, region_id, operator_id, queue_key, date_label
  ORDER BY rtrim(fetched_at,'Z') DESC, rtrim(first_observed_at,'Z') DESC, id DESC
 ) AS position
 FROM snapshots s
)
INSERT INTO publication_journal(source, region, operator, queue, date_label, state, stale, intervals_json, digest, fetched_at, published_at, last_seen_at, created_at)
SELECT s.source_id, s.region_id, s.operator_id, s.queue_key, s.date_label, s.publication_state, s.stale,
 COALESCE((SELECT json_group_array(json_object('start', start_utc, 'end', end_utc, 'certainty', certainty))
  FROM (SELECT DISTINCT start_utc, end_utc, certainty FROM intervals WHERE snapshot_id=s.id ORDER BY start_utc, end_utc, certainty)), '[]'),
 s.canonical_digest, s.fetched_at, s.published_at, s.fetched_at, strftime('%Y-%m-%dT%H:%M:%SZ','now')
FROM ranked s WHERE s.position=1
ORDER BY rtrim(s.fetched_at,'Z'), s.id;

WITH current_profiles AS (
 SELECT p.*, strftime('%Y-%m-%dT%H:%M:%SZ','now') AS captured FROM profiles p WHERE active=1
)
INSERT INTO profile_policy_history(user_id, kind, effective_from, payload, captured_at)
SELECT user_id, 'quiet', captured,
 json_object('start_minute', CAST(substr(dnd_start,1,2) AS INTEGER)*60 + CAST(substr(dnd_start,4,2) AS INTEGER),
             'end_minute', CAST(substr(dnd_end,1,2) AS INTEGER)*60 + CAST(substr(dnd_end,4,2) AS INTEGER)), captured
FROM current_profiles
UNION ALL
SELECT user_id, 'pause', captured,
 json_object('active', json(CASE WHEN notifications_enabled=0 OR paused_until IS NOT NULL THEN 'true' ELSE 'false' END),
             'until', paused_until), captured
FROM current_profiles;

-- The latest existing journal entry is the activation boundary for each date.
INSERT INTO scope_watermarks(profile_id, region, operator, queue, date_label, journal_seq, windows_json, baseline_seq, updated_at)
SELECT p.id, j.region, j.operator, j.queue, j.date_label, j.seq, j.intervals_json, j.seq, j.created_at
FROM profiles p JOIN publication_journal j ON j.region=p.region_id AND j.operator=p.operator_id AND j.queue=p.queue_key
WHERE p.active=1 AND p.deletion_requested=0 AND j.seq=(
 SELECT max(s.seq) FROM publication_journal s
 WHERE s.region=j.region AND s.operator=j.operator AND s.queue=j.queue AND s.date_label=j.date_label
);

-- A date with no stored publication has no predecessor. Its first journal
-- entry is recorded as the baseline in the same transaction as the publication.
CREATE TRIGGER scope_watermarks_first_publication AFTER INSERT ON publication_journal
BEGIN
 INSERT INTO scope_watermarks(profile_id, region, operator, queue, date_label, journal_seq, windows_json, baseline_seq, updated_at)
 SELECT id, NEW.region, NEW.operator, NEW.queue, NEW.date_label, NEW.seq, NEW.intervals_json, NEW.seq, NEW.created_at
 FROM profiles
 WHERE active=1 AND deletion_requested=0 AND region_id=NEW.region AND operator_id=NEW.operator AND queue_key=NEW.queue
 ON CONFLICT(profile_id, region, operator, queue, date_label) DO NOTHING;
END;

CREATE TRIGGER scope_watermarks_activate AFTER INSERT ON profiles
WHEN NEW.active=1 AND NEW.deletion_requested=0
BEGIN
 INSERT INTO scope_watermarks(profile_id, region, operator, queue, date_label, journal_seq, windows_json, baseline_seq, updated_at)
 SELECT NEW.id, j.region, j.operator, j.queue, j.date_label, j.seq, j.intervals_json, j.seq, NEW.updated_at
 FROM publication_journal j
 WHERE j.region=NEW.region_id AND j.operator=NEW.operator_id AND j.queue=NEW.queue_key AND j.seq=(
  SELECT max(s.seq) FROM publication_journal s
  WHERE s.region=j.region AND s.operator=j.operator AND s.queue=j.queue AND s.date_label=j.date_label
 );
END;

CREATE TRIGGER scope_watermarks_reactivate AFTER UPDATE OF region_id, operator_id, queue_key, active, deletion_requested ON profiles
WHEN OLD.region_id != NEW.region_id OR OLD.operator_id != NEW.operator_id OR OLD.queue_key != NEW.queue_key
  OR OLD.active != NEW.active OR OLD.deletion_requested != NEW.deletion_requested
BEGIN
 DELETE FROM scope_watermarks WHERE profile_id=NEW.id;
 INSERT INTO scope_watermarks(profile_id, region, operator, queue, date_label, journal_seq, windows_json, baseline_seq, updated_at)
 SELECT NEW.id, j.region, j.operator, j.queue, j.date_label, j.seq, j.intervals_json, j.seq, NEW.updated_at
 FROM publication_journal j
 WHERE NEW.active=1 AND NEW.deletion_requested=0 AND j.region=NEW.region_id AND j.operator=NEW.operator_id AND j.queue=NEW.queue_key AND j.seq=(
  SELECT max(s.seq) FROM publication_journal s
  WHERE s.region=j.region AND s.operator=j.operator AND s.queue=j.queue AND s.date_label=j.date_label
 );
END;
