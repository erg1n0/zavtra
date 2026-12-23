-- Additive domain fields; existing records receive compatibility defaults.
ALTER TABLE users ADD COLUMN language_code TEXT NOT NULL DEFAULT '';
ALTER TABLE profiles ADD COLUMN lead_minutes INTEGER NOT NULL DEFAULT 15;
ALTER TABLE profiles ADD COLUMN alert_prewarning INTEGER NOT NULL DEFAULT 1 CHECK (alert_prewarning IN (0,1));
ALTER TABLE profiles ADD COLUMN alert_start INTEGER NOT NULL DEFAULT 1 CHECK (alert_start IN (0,1));
ALTER TABLE profiles ADD COLUMN alert_change INTEGER NOT NULL DEFAULT 1 CHECK (alert_change IN (0,1));
ALTER TABLE profiles ADD COLUMN alert_cancel INTEGER NOT NULL DEFAULT 1 CHECK (alert_cancel IN (0,1));
ALTER TABLE profiles ADD COLUMN alert_restoration INTEGER NOT NULL DEFAULT 1 CHECK (alert_restoration IN (0,1));
ALTER TABLE profiles ADD COLUMN alert_tomorrow_publication INTEGER NOT NULL DEFAULT 1 CHECK (alert_tomorrow_publication IN (0,1));
ALTER TABLE profiles ADD COLUMN alert_tomorrow_revision INTEGER NOT NULL DEFAULT 1 CHECK (alert_tomorrow_revision IN (0,1));
ALTER TABLE profiles ADD COLUMN emergency_bypass INTEGER NOT NULL DEFAULT 0 CHECK (emergency_bypass IN (0,1));
ALTER TABLE profiles ADD COLUMN localities TEXT NOT NULL DEFAULT '[]';
ALTER TABLE announcements ADD COLUMN content_hash TEXT NOT NULL DEFAULT '';
ALTER TABLE announcements ADD COLUMN previewed_at TEXT;
ALTER TABLE announcements ADD COLUMN expires_at TEXT;
ALTER TABLE aggregates ADD COLUMN expires_at TEXT;
ALTER TABLE audit_log ADD COLUMN content_hash TEXT;
ALTER TABLE audit_log ADD COLUMN audience TEXT;
ALTER TABLE audit_log ADD COLUMN delivered_count INTEGER NOT NULL DEFAULT 0;
ALTER TABLE audit_log ADD COLUMN failed_count INTEGER NOT NULL DEFAULT 0;
ALTER TABLE audit_log ADD COLUMN skipped_count INTEGER NOT NULL DEFAULT 0;
ALTER TABLE audit_log ADD COLUMN cancelled_count INTEGER NOT NULL DEFAULT 0;
-- Deliberately no FK: the one-attempt destination must outlive user deletion.
CREATE TABLE transient_confirmations (
 chat_id INTEGER PRIMARY KEY,
 user_id INTEGER NOT NULL,
 expires_at TEXT NOT NULL
);
