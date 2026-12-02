CREATE TABLE telegram_menus (
 token TEXT NOT NULL PRIMARY KEY CHECK (length(token) = 22),
 user_id INTEGER NOT NULL REFERENCES users(id) ON DELETE CASCADE,
 chat_id INTEGER NOT NULL,
 message_id INTEGER CHECK (message_id > 0),
 screen TEXT NOT NULL,
 stack TEXT NOT NULL,
 draft TEXT NOT NULL,
 revision INTEGER NOT NULL CHECK (revision >= 1),
 expires_at TEXT NOT NULL,
 created_at TEXT NOT NULL,
 updated_at TEXT NOT NULL
);
CREATE INDEX telegram_menus_user_chat ON telegram_menus(user_id,chat_id);
CREATE UNIQUE INDEX telegram_menus_bound_message ON telegram_menus(chat_id,message_id) WHERE message_id IS NOT NULL;
CREATE INDEX telegram_menus_expiry ON telegram_menus(expires_at,token);

CREATE TABLE telegram_menu_buttons (
 handle TEXT NOT NULL PRIMARY KEY CHECK (length(handle) = 16),
 menu_token TEXT NOT NULL REFERENCES telegram_menus(token) ON DELETE CASCADE,
 action TEXT NOT NULL CHECK (action IN (
  'navigate','set_region','set_operator','set_queue','toggle_alert','set_all_alerts',
  'step_lead','set_lead','set_quiet_hour','set_quiet_minute','clear_quiet',
  'set_pause','set_pause_days','set_pause_hours','set_pause_minutes','pause_until_resumed',
  'clear_pause','set_emergency','delete_request','delete_confirm','back','cancel'
 )),
 target TEXT NOT NULL CHECK (length(target) BETWEEN 1 AND 73),
 issued_revision INTEGER NOT NULL CHECK (issued_revision >= 1),
 created_at TEXT NOT NULL
);
CREATE INDEX telegram_menu_buttons_menu_token ON telegram_menu_buttons(menu_token);
