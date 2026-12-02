CREATE TABLE scheduler_leases (
 name TEXT PRIMARY KEY,
 owner TEXT NOT NULL,
 expires_at TEXT NOT NULL
);
CREATE TABLE intents (
 id TEXT PRIMARY KEY,
 dedup_key TEXT NOT NULL UNIQUE,
 user_id INTEGER NOT NULL REFERENCES users(id) ON DELETE CASCADE,
 profile_id TEXT REFERENCES profiles(id) ON DELETE CASCADE,
 kind TEXT NOT NULL,
 payload TEXT NOT NULL,
 payload_hash TEXT NOT NULL DEFAULT '',
 state TEXT NOT NULL DEFAULT 'pending' CHECK (state IN ('pending','processing','sent','cancelled','expired','failed','uncertain','skipped','blocked')),
 not_before TEXT NOT NULL,
 expires_at TEXT NOT NULL,
 created_at TEXT NOT NULL,
 updated_at TEXT NOT NULL
);
CREATE INDEX intents_dispatch ON intents(state,not_before);
CREATE TABLE deliveries (
 id TEXT PRIMARY KEY,
 intent_id TEXT NOT NULL UNIQUE REFERENCES intents(id) ON DELETE CASCADE,
 user_id INTEGER NOT NULL REFERENCES users(id) ON DELETE CASCADE,
 chat_id INTEGER NOT NULL,
 state TEXT NOT NULL DEFAULT 'pending' CHECK (state IN ('pending','in_flight','sent','failed','uncertain','cancelled','skipped','blocked')),
 telegram_message_id INTEGER,
 claimed_by TEXT,
 claimed_until TEXT,
 next_attempt_at TEXT,
 created_at TEXT NOT NULL,
 updated_at TEXT NOT NULL,
 sent_at TEXT
);
CREATE INDEX deliveries_dispatch ON deliveries(state,next_attempt_at);
CREATE TABLE delivery_attempts (
 id TEXT PRIMARY KEY,
 delivery_id TEXT NOT NULL REFERENCES deliveries(id) ON DELETE CASCADE,
 attempt INTEGER NOT NULL CHECK (attempt>0),
 started_at TEXT NOT NULL,
 finished_at TEXT,
 outcome TEXT NOT NULL,
 error_class TEXT NOT NULL DEFAULT '',
 retry_after_seconds INTEGER,
 UNIQUE (delivery_id,attempt)
);
CREATE TABLE admin_users (
 id TEXT PRIMARY KEY,
 username TEXT NOT NULL UNIQUE,
 password_hash TEXT NOT NULL,
 totp_secret_encrypted BLOB NOT NULL,
 last_totp_step INTEGER,
 failed_attempts INTEGER NOT NULL DEFAULT 0 CHECK (failed_attempts>=0),
 locked_until TEXT,
 disabled INTEGER NOT NULL DEFAULT 0 CHECK (disabled IN (0,1)),
 created_at TEXT NOT NULL,
 updated_at TEXT NOT NULL
);
CREATE TABLE recovery_codes (
 id TEXT PRIMARY KEY,
 admin_user_id TEXT NOT NULL REFERENCES admin_users(id) ON DELETE CASCADE,
 code_hash TEXT NOT NULL UNIQUE,
 used_at TEXT,
 created_at TEXT NOT NULL
);
CREATE TABLE sessions (
 token_hash TEXT PRIMARY KEY,
 admin_user_id TEXT NOT NULL REFERENCES admin_users(id) ON DELETE CASCADE,
 csrf_token_hash TEXT NOT NULL,
 created_at TEXT NOT NULL,
 last_seen_at TEXT NOT NULL,
 expires_at TEXT NOT NULL,
 revoked_at TEXT
);
CREATE TABLE announcement_templates (
 id TEXT PRIMARY KEY,
 name TEXT NOT NULL UNIQUE,
 body TEXT NOT NULL,
 created_at TEXT NOT NULL,
 updated_at TEXT NOT NULL
);
CREATE TABLE announcements (
 id TEXT PRIMARY KEY,
 body TEXT NOT NULL,
 audience TEXT NOT NULL,
 emergency INTEGER NOT NULL DEFAULT 0 CHECK (emergency IN (0,1)),
 state TEXT NOT NULL DEFAULT 'draft' CHECK (state IN ('draft','scheduled','dispatching','completed','cancelled')),
 scheduled_at TEXT,
 confirmed_at TEXT,
 dispatch_started_at TEXT,
 created_by TEXT NOT NULL REFERENCES admin_users(id),
 created_at TEXT NOT NULL,
 updated_at TEXT NOT NULL
);
CREATE TRIGGER announcements_immutable_dispatch_content BEFORE UPDATE OF body,audience,emergency ON announcements
WHEN OLD.dispatch_started_at IS NOT NULL AND (NEW.body IS NOT OLD.body OR NEW.audience IS NOT OLD.audience OR NEW.emergency IS NOT OLD.emergency)
BEGIN SELECT RAISE(ABORT,'announcement content immutable after dispatch'); END;
CREATE TABLE announcement_recipients (
 announcement_id TEXT NOT NULL REFERENCES announcements(id) ON DELETE CASCADE,
 user_id INTEGER NOT NULL REFERENCES users(id) ON DELETE CASCADE,
 intent_id TEXT UNIQUE REFERENCES intents(id) ON DELETE SET NULL,
 state TEXT NOT NULL DEFAULT 'pending',
 updated_at TEXT NOT NULL,
 PRIMARY KEY (announcement_id,user_id)
);
-- Only opaque subject references belong in immutable audit entries. Personal
-- information is held exclusively in the mutable mapping below. No free-form
-- details/message column is provided, to prevent accidental PII persistence.
CREATE TABLE audit_log (
 id TEXT PRIMARY KEY,
 actor TEXT NOT NULL,
 action TEXT NOT NULL,
 outcome TEXT NOT NULL,
 subject_ref TEXT,
 created_at TEXT NOT NULL
);
CREATE TRIGGER audit_log_no_update BEFORE UPDATE ON audit_log
BEGIN SELECT RAISE(ABORT,'audit log is append-only'); END;
CREATE TRIGGER audit_log_no_delete BEFORE DELETE ON audit_log
BEGIN SELECT RAISE(ABORT,'audit log is append-only'); END;
CREATE TABLE audit_subject_map (
 subject_ref TEXT PRIMARY KEY,
 user_id INTEGER NOT NULL UNIQUE REFERENCES users(id) ON DELETE CASCADE
);
CREATE TABLE deletion_requests (
 id TEXT PRIMARY KEY,
 user_id INTEGER NOT NULL UNIQUE REFERENCES users(id) ON DELETE CASCADE,
 requested_at TEXT NOT NULL,
 state TEXT NOT NULL DEFAULT 'pending' CHECK (state IN ('pending','processing')),
 confirmation_chat_id INTEGER,
 confirmation_expires_at TEXT
);
CREATE TABLE settings (
 key TEXT PRIMARY KEY,
 value TEXT NOT NULL,
 updated_at TEXT NOT NULL
);
CREATE TABLE aggregates (
 period TEXT NOT NULL,
 metric TEXT NOT NULL,
 region_id TEXT NOT NULL DEFAULT '',
 operator_id TEXT NOT NULL DEFAULT '',
 queue_key TEXT NOT NULL DEFAULT '',
 count INTEGER NOT NULL CHECK (count>=0),
 PRIMARY KEY (period,metric,region_id,operator_id,queue_key)
);
CREATE TABLE inbox_updates (
 update_id INTEGER PRIMARY KEY,
 payload TEXT NOT NULL,
 received_at TEXT NOT NULL,
 processed_at TEXT
);
CREATE TABLE telegram_offset (
 id INTEGER PRIMARY KEY CHECK (id=1),
 next_update_id INTEGER NOT NULL
);
INSERT INTO telegram_offset(id,next_update_id) VALUES (1,0);
