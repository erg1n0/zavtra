CREATE TABLE users (
 id INTEGER PRIMARY KEY,
 chat_id INTEGER NOT NULL UNIQUE,
 username TEXT,
 display_name TEXT NOT NULL DEFAULT '',
 photo_file_id TEXT,
 timezone TEXT NOT NULL DEFAULT 'Europe/Kyiv',
 blocked INTEGER NOT NULL DEFAULT 0 CHECK (blocked IN (0,1)),
 deletion_requested INTEGER NOT NULL DEFAULT 0 CHECK (deletion_requested IN (0,1)),
 created_at TEXT NOT NULL,
 updated_at TEXT NOT NULL
);
CREATE TABLE regions (
 id TEXT PRIMARY KEY,
 name TEXT NOT NULL,
 enabled INTEGER NOT NULL DEFAULT 0 CHECK (enabled IN (0,1))
);
CREATE TABLE operators (
 id TEXT NOT NULL,
 region_id TEXT NOT NULL REFERENCES regions(id),
 name TEXT NOT NULL,
 PRIMARY KEY (region_id,id)
);
CREATE TABLE queues (
 region_id TEXT NOT NULL,
 operator_id TEXT NOT NULL,
 queue_key TEXT NOT NULL,
 name TEXT NOT NULL DEFAULT '',
 PRIMARY KEY (region_id,operator_id,queue_key),
 FOREIGN KEY (region_id,operator_id) REFERENCES operators(region_id,id)
);
CREATE TABLE profiles (
 id TEXT PRIMARY KEY,
 user_id INTEGER NOT NULL REFERENCES users(id) ON DELETE CASCADE,
 region_id TEXT NOT NULL,
 operator_id TEXT NOT NULL,
 queue_key TEXT NOT NULL,
 active INTEGER NOT NULL DEFAULT 1 CHECK (active IN (0,1)),
 deletion_requested INTEGER NOT NULL DEFAULT 0 CHECK (deletion_requested IN (0,1)),
 dnd_start TEXT,
 dnd_end TEXT,
 paused_until TEXT,
 notifications_enabled INTEGER NOT NULL DEFAULT 1 CHECK (notifications_enabled IN (0,1)),
 created_at TEXT NOT NULL,
 updated_at TEXT NOT NULL,
 FOREIGN KEY (region_id,operator_id,queue_key) REFERENCES queues(region_id,operator_id,queue_key)
);
CREATE UNIQUE INDEX profiles_one_active_per_user ON profiles(user_id) WHERE active=1;
CREATE TABLE queue_mappings (
 source_id TEXT NOT NULL,
 region_id TEXT NOT NULL,
 operator_id TEXT NOT NULL,
 external_id TEXT NOT NULL,
 queue_key TEXT NOT NULL,
 verified_at TEXT,
 PRIMARY KEY (source_id,region_id,operator_id,external_id),
 FOREIGN KEY (region_id,operator_id,queue_key) REFERENCES queues(region_id,operator_id,queue_key)
);
