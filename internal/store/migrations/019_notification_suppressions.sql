-- Private lifecycle linkage is removed with either owner; never export these keys.
CREATE TABLE notification_suppressions (
 id TEXT PRIMARY KEY CHECK(length(id)=32 AND id NOT GLOB '*[^0-9a-f]*'),
 user_id INTEGER NOT NULL REFERENCES users(id) ON DELETE CASCADE,
 profile_id TEXT NOT NULL REFERENCES profiles(id) ON DELETE CASCADE,
 kind TEXT NOT NULL CHECK(kind IN ('quiet_prewindow','quiet_postwindow')),
 boundary_kind TEXT NOT NULL CHECK((kind='quiet_prewindow' AND boundary_kind='pre') OR (kind='quiet_postwindow' AND boundary_kind='end')),
 target_date TEXT NOT NULL CHECK(length(target_date)=10 AND date(target_date,'+0 days') IS NOT NULL AND date(target_date,'+0 days')=target_date),
 trigger_slot TEXT NOT NULL CHECK(length(trigger_slot)=20 AND strftime('%Y-%m-%dT%H:%M:00Z',trigger_slot) IS NOT NULL AND strftime('%Y-%m-%dT%H:%M:00Z',trigger_slot)=trigger_slot),
 source_id TEXT NOT NULL CHECK(length(source_id) BETWEEN 1 AND 64 AND source_id NOT GLOB '*[^a-zA-Z0-9._:-]*'),
 region_id TEXT NOT NULL CHECK(length(region_id) BETWEEN 1 AND 64 AND region_id NOT GLOB '*[^a-zA-Z0-9._:-]*'),
 operator_id TEXT NOT NULL CHECK(length(operator_id) BETWEEN 1 AND 64 AND operator_id NOT GLOB '*[^a-zA-Z0-9._:-]*'),
 queue_key TEXT NOT NULL CHECK(length(queue_key) BETWEEN 1 AND 64 AND queue_key NOT GLOB '*[^a-zA-Z0-9._:-]*'),
 source_epoch INTEGER NOT NULL CHECK(source_epoch>=1),
 reason_code TEXT NOT NULL CHECK(reason_code IN ('quiet_hours','manual_pause','notifications_disabled','all_profiles_silenced','emergency_active','snapshot_absent','snapshot_stale','snapshot_unpublished','snapshot_unknown','wrong_target_date','scope_changed','scope_mismatch','source_epoch_changed','source_unusable','applicability_unknown','profile_missing','profile_changed','recipient_blocked','deletion_requested','boundary_expired_during_pacing','boundary_timing_invalid','boundary_revision_missing','boundary_revision_changed','boundary_source_unhealthy','boundary_stale','boundary_ineligible','summary_not_relevant','urgent_only')),
 description_version INTEGER NOT NULL DEFAULT 1 CHECK(description_version=1),
 decided_at TEXT NOT NULL,
 expires_at TEXT NOT NULL CHECK(expires_at>decided_at),
 diagnostic_version INTEGER NOT NULL DEFAULT 1 CHECK(diagnostic_version=1),
 UNIQUE(profile_id,kind,boundary_kind,target_date,trigger_slot),
 FOREIGN KEY(reason_code,description_version) REFERENCES notification_reason_catalogue(code,description_version)
);
CREATE INDEX notification_suppressions_user ON notification_suppressions(user_id);
CREATE INDEX notification_suppressions_profile_date ON notification_suppressions(profile_id,target_date);
CREATE INDEX notification_suppressions_expiry ON notification_suppressions(expires_at,id);
CREATE INDEX notification_suppressions_decision ON notification_suppressions(decided_at,id);

CREATE TRIGGER notification_suppressions_owner BEFORE INSERT ON notification_suppressions
WHEN NOT EXISTS(SELECT 1 FROM profiles p JOIN users u ON u.id=p.user_id WHERE p.id=NEW.profile_id AND p.user_id=NEW.user_id AND p.deletion_requested=0 AND u.deletion_requested=0)
BEGIN SELECT RAISE(ABORT,'suppression_admission_lost'); END;

-- Decisions are immutable, including their unique opportunity and historical cause.
CREATE TRIGGER notification_suppressions_immutable BEFORE UPDATE ON notification_suppressions
BEGIN SELECT RAISE(ABORT,'suppression_immutable'); END;

-- Constant-time indexed accounting, including cascaded privacy deletion.
CREATE TABLE notification_suppression_totals (
 singleton INTEGER PRIMARY KEY CHECK(singleton=1),
 row_count INTEGER NOT NULL CHECK(row_count BETWEEN 0 AND 100000)
);
INSERT INTO notification_suppression_totals VALUES(1,0);
CREATE TABLE notification_suppression_profile_counts (
 profile_id TEXT PRIMARY KEY REFERENCES profiles(id) ON DELETE CASCADE,
 row_count INTEGER NOT NULL CHECK(row_count BETWEEN 0 AND 512)
);
CREATE TABLE notification_suppression_day_counts (
 profile_id TEXT NOT NULL REFERENCES profiles(id) ON DELETE CASCADE,
 target_date TEXT NOT NULL,
 row_count INTEGER NOT NULL CHECK(row_count BETWEEN 0 AND 16),
 PRIMARY KEY(profile_id,target_date)
);
CREATE TRIGGER notification_suppressions_capacity BEFORE INSERT ON notification_suppressions
BEGIN
 SELECT CASE WHEN COALESCE((SELECT row_count FROM notification_suppression_day_counts WHERE profile_id=NEW.profile_id AND target_date=NEW.target_date),0)>=16 THEN RAISE(ABORT,'suppression_capacity_profile_day') END;
 SELECT CASE WHEN COALESCE((SELECT row_count FROM notification_suppression_profile_counts WHERE profile_id=NEW.profile_id),0)>=512 THEN RAISE(ABORT,'suppression_capacity_profile') END;
 SELECT CASE WHEN (SELECT row_count FROM notification_suppression_totals WHERE singleton=1)>=100000 THEN RAISE(ABORT,'suppression_capacity_global') END;
END;
CREATE TRIGGER notification_suppressions_count_insert AFTER INSERT ON notification_suppressions
BEGIN
 UPDATE notification_suppression_totals SET row_count=row_count+1 WHERE singleton=1;
 INSERT INTO notification_suppression_profile_counts VALUES(NEW.profile_id,1)
 ON CONFLICT(profile_id) DO UPDATE SET row_count=row_count+1;
 INSERT INTO notification_suppression_day_counts VALUES(NEW.profile_id,NEW.target_date,1)
 ON CONFLICT(profile_id,target_date) DO UPDATE SET row_count=row_count+1;
END;
CREATE TRIGGER notification_suppressions_count_delete AFTER DELETE ON notification_suppressions
BEGIN
 UPDATE notification_suppression_totals SET row_count=row_count-1 WHERE singleton=1;
 UPDATE notification_suppression_profile_counts SET row_count=row_count-1 WHERE profile_id=OLD.profile_id;
 DELETE FROM notification_suppression_profile_counts WHERE profile_id=OLD.profile_id AND row_count=0;
 UPDATE notification_suppression_day_counts SET row_count=row_count-1 WHERE profile_id=OLD.profile_id AND target_date=OLD.target_date;
 DELETE FROM notification_suppression_day_counts WHERE profile_id=OLD.profile_id AND target_date=OLD.target_date AND row_count=0;
END;
