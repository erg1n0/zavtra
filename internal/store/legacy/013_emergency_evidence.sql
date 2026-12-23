-- Versioned Mykolaiv regional emergency evidence and episode state.
--
-- One validated GAV/SGAV catalogue observation is recorded as its own version.
-- The row is keyed by source, region, operator, and the canonical evidence
-- digest, so an unchanged refetch never creates a new version. A known active
-- episode is retained until both catalogues are fresh, valid, and exactly
-- clear; only a verified clear followed by a new active observation opens a
-- new episode.

CREATE TABLE emergency_evidence (
 seq INTEGER PRIMARY KEY AUTOINCREMENT,
 source_id TEXT NOT NULL CHECK (source_id<>''),
 region_id TEXT NOT NULL CHECK (region_id<>''),
 operator_id TEXT NOT NULL CHECK (operator_id<>''),
 state TEXT NOT NULL CHECK (state IN ('active','clear','unknown')),
 gav_state TEXT NOT NULL CHECK (gav_state IN ('active','clear','unknown')),
 sgav_state TEXT NOT NULL CHECK (sgav_state IN ('active','clear','unknown')),
 gav_digest TEXT NOT NULL CHECK (gav_digest<>''),
 sgav_digest TEXT NOT NULL CHECK (sgav_digest<>''),
 evidence_digest TEXT NOT NULL CHECK (evidence_digest<>''),
 observed_at TEXT NOT NULL,
 first_observed_at TEXT NOT NULL,
 recorded_at TEXT NOT NULL,
 UNIQUE (source_id, region_id, operator_id, evidence_digest)
);
CREATE INDEX emergency_evidence_scope ON emergency_evidence(source_id, region_id, operator_id, seq);

CREATE TABLE emergency_episodes (
 source_id TEXT NOT NULL,
 region_id TEXT NOT NULL,
 operator_id TEXT NOT NULL,
 state TEXT NOT NULL CHECK (state IN ('active','clear','unknown')),
 episode_id TEXT NOT NULL DEFAULT '',
 evidence_digest TEXT NOT NULL DEFAULT '',
 active_since TEXT,
 cleared_at TEXT,
 version INTEGER NOT NULL DEFAULT 0 CHECK (version>=0),
 updated_at TEXT NOT NULL,
 PRIMARY KEY (source_id, region_id, operator_id)
);
