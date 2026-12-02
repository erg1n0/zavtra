-- The default backfills every existing profile without rewriting its identity or scope.
ALTER TABLE profiles ADD COLUMN profile_name TEXT NOT NULL DEFAULT 'home'
 CHECK (profile_name IN ('home','work','family'));

DROP INDEX profiles_one_active_per_user;
CREATE UNIQUE INDEX profiles_one_active_per_name ON profiles(user_id, profile_name) WHERE active=1;
CREATE UNIQUE INDEX profiles_one_active_scope ON profiles(user_id, region_id, operator_id, queue_key) WHERE active=1;

-- Leave historical pause evidence untouched. The migration ledger supplies the policy boundary.
UPDATE profiles
SET notifications_enabled=0, paused_until=NULL
WHERE active=1 AND profile_name='home' AND paused_until IS NOT NULL;

-- Pre-upgrade handles must expire, including handles for retained actions.
DELETE FROM telegram_menus;

-- SQLite cannot alter a CHECK constraint. The parent delete cascades, so
-- there are no button rows to copy into the replacement table.
DROP TABLE telegram_menu_buttons;
CREATE TABLE telegram_menu_buttons (
 handle TEXT NOT NULL PRIMARY KEY CHECK (length(handle) = 16),
 menu_token TEXT NOT NULL REFERENCES telegram_menus(token) ON DELETE CASCADE,
 action TEXT NOT NULL CHECK (action IN (
  'navigate','set_region','set_operator','set_queue','toggle_alert','set_all_alerts',
  'step_lead','set_lead','set_quiet_hour','set_quiet_minute','clear_quiet',
  'set_emergency','delete_request','delete_confirm','back','cancel',
  'select_profile','add_profile','set_profile_silence'
 )),
 target TEXT NOT NULL CHECK (length(target) BETWEEN 1 AND 73),
 issued_revision INTEGER NOT NULL CHECK (issued_revision >= 1),
 created_at TEXT NOT NULL
);
CREATE INDEX telegram_menu_buttons_menu_token ON telegram_menu_buttons(menu_token);
