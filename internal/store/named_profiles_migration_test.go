package store

import (
	"context"
	"database/sql"
	"errors"
	"path/filepath"
	"testing"
	"time"
)

func TestNamedProfilesMigration(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "upgrade.db")
	db, err := sql.Open("turso", path)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	exec := func(query string, args ...any) {
		t.Helper()
		if _, err := db.ExecContext(ctx, query, args...); err != nil {
			t.Fatalf("%s: %v", query, err)
		}
	}
	scalar := func(query string) string {
		t.Helper()
		var got string
		if err := db.QueryRowContext(ctx, query).Scan(&got); err != nil {
			t.Fatalf("%s: %v", query, err)
		}
		return got
	}
	assert := func(query, want string) {
		t.Helper()
		if got := scalar(query); got != want {
			t.Errorf("%s = %q, want %q", query, got, want)
		}
	}
	reject := func(query string, args ...any) {
		t.Helper()
		_, err := db.ExecContext(ctx, query, args...)
		var conflict *Conflict
		if !errors.As(Translate(err), &conflict) {
			t.Fatalf("%s (%v): got %v, want constraint violation", query, args, err)
		}
	}

	exec(`PRAGMA foreign_keys=ON`)
	assert(`PRAGMA foreign_keys`, "1")
	exec(`CREATE TABLE schema_migrations (version TEXT PRIMARY KEY, applied_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now')))`)
	entries, err := migrations.ReadDir("migrations")
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range entries {
		version := entry.Name()
		if entry.IsDir() || version >= "011" {
			continue
		}
		body, err := migrations.ReadFile("migrations/" + version)
		if err != nil {
			t.Fatal(err)
		}
		if err := applyMigration(ctx, db, version, string(body)); err != nil {
			t.Fatal(err)
		}
	}
	assert(`SELECT count(*) FROM schema_migrations`, "10")
	exec(`INSERT INTO regions(id,name) VALUES ('dnipro','Dnipro')`)
	exec(`INSERT INTO operators(id,region_id,name) VALUES ('dnem','dnipro','ДнЕМ')`)
	exec(`INSERT INTO queues(region_id,operator_id,queue_key) VALUES ('dnipro','dnem','3.1'),('dnipro','dnem','3.2'),('dnipro','dnem','3.3')`)
	exec(`INSERT INTO users(id,chat_id,created_at,updated_at) VALUES (7,77,'old','old'),(8,88,'old','old'),(9,99,'old','old')`)
	exec(`INSERT INTO profiles(id,user_id,region_id,operator_id,queue_key,dnd_start,dnd_end,paused_until,lead_minutes,
 alert_prewarning,alert_start,alert_change,alert_cancel,alert_restoration,alert_tomorrow_publication,alert_tomorrow_revision,
 emergency_bypass,localities,created_at,updated_at)
VALUES ('p',7,'dnipro','dnem','3.1','23:00','07:00','2099-11-25T10:00:00Z',30,0,1,0,1,0,1,0,1,'["district"]','old','edited')`)
	exec(`INSERT INTO profiles(id,user_id,region_id,operator_id,queue_key,active,notifications_enabled,paused_until,created_at,updated_at) VALUES
 ('inactive',7,'dnipro','dnem','3.1',0,1,'2099-11-25T10:00:00Z','old','old'),
 ('indefinite',8,'dnipro','dnem','3.1',1,0,NULL,'old','old'),
 ('enabled',9,'dnipro','dnem','3.1',1,1,NULL,'old','old')`)
	exec(`INSERT INTO profile_policy_history(id,user_id,kind,effective_from,effective_to,payload,captured_at) VALUES
 (10,7,'pause','2026-11-25T08:00:00Z','2026-11-25T09:00:00Z','{ "active":false, "until":null }','2026-11-25T08:00:00Z'),
 (11,7,'pause','2026-11-25T09:00:00Z',NULL,'{ "active":true, "until":"2099-11-25T10:00:00Z" }','2026-11-25T09:00:00Z')`)
	exec(`INSERT INTO intents(id,dedup_key,user_id,profile_id,kind,payload,state,not_before,expires_at,created_at,updated_at)
VALUES ('i','old-key',7,'p','start','{"kind":"start"}','sent','old','old','old','old')`)
	exec(`INSERT INTO deliveries(id,intent_id,user_id,chat_id,state,created_at,updated_at,telegram_message_id,sent_at)
VALUES ('d','i',7,77,'sent','old','old',42,'sent-at')`)
	exec(`INSERT INTO change_batches(id,profile_id,region,operator,queue,date_label,source,state,baseline_seq,baseline_windows,first_edit_at,deadline)
VALUES (8,'p','dnipro','dnem','3.1','2026-11-25','ranok','closed',100,'[]','old','old')`)

	const addMenu = `INSERT INTO telegram_menus(token,user_id,chat_id,message_id,screen,stack,draft,revision,expires_at,created_at,updated_at)
VALUES (?,7,77,?,'settings','[]','{}',1,'2099-11-25T10:00:00Z','old','old')`
	const addButton = `INSERT INTO telegram_menu_buttons(handle,menu_token,action,target,issued_revision,created_at)
VALUES (?,?,?,'target',1,'old')`
	exec(addMenu, "AAAAAAAAAAAAAAAAAAAAAA", 100)
	exec(addMenu, "BBBBBBBBBBBBBBBBBBBBBB", nil)
	exec(addButton, "AAAAAAAAAAAAAAAA", "AAAAAAAAAAAAAAAAAAAAAA", "set_pause")
	exec(addButton, "BBBBBBBBBBBBBBBB", "AAAAAAAAAAAAAAAAAAAAAA", "set_region")

	// Include the exact payload bytes and every other column of the two pause rows.
	const pauseRows = `SELECT json_group_array(json_array(id,user_id,kind,effective_from,effective_to,hex(payload),captured_at))
FROM (SELECT * FROM profile_policy_history WHERE kind='pause' ORDER BY id)`
	pauseBefore := scalar(pauseRows)
	if err := Migrate(ctx, db); err != nil {
		t.Fatal(err)
	}
	const boundaryQuery = `SELECT applied_at FROM schema_migrations WHERE version='011_named_profiles.sql'`
	boundary := scalar(boundaryQuery)
	if _, err := time.Parse(time.RFC3339Nano, boundary); err != nil {
		t.Fatalf("invalid migration boundary %q: %v", boundary, err)
	}
	assert(`SELECT count(*) FROM schema_migrations`, "14")
	assert(pauseRows, pauseBefore)
	assert(`SELECT json_array(profile_name,user_id,region_id,operator_id,queue_key,active,deletion_requested,
 dnd_start,dnd_end,notifications_enabled,paused_until,lead_minutes,alert_prewarning,alert_start,alert_change,alert_cancel,
 alert_restoration,alert_tomorrow_publication,alert_tomorrow_revision,emergency_bypass,localities,created_at,updated_at)
FROM profiles WHERE id='p'`, `["home",7,"dnipro","dnem","3.1",1,0,"23:00","07:00",0,null,30,0,1,0,1,0,1,0,1,"[\"district\"]","old","edited"]`)
	assert(`SELECT json_array(profile_name,notifications_enabled,paused_until) FROM profiles WHERE id='indefinite'`, `["home",0,null]`)
	assert(`SELECT json_array(profile_name,notifications_enabled,paused_until) FROM profiles WHERE id='enabled'`, `["home",1,null]`)
	assert(`SELECT json_array(profile_name,notifications_enabled,paused_until) FROM profiles WHERE id='inactive'`, `["home",1,"2099-11-25T10:00:00Z"]`)
	assert(`SELECT json_array(chat_id,created_at,updated_at) FROM users WHERE id=7`, `[77,"old","old"]`)
	assert(`SELECT json_array(dedup_key,user_id,profile_id,kind,payload,state) FROM intents WHERE id='i'`, `["old-key",7,"p","start","{\"kind\":\"start\"}","sent"]`)
	assert(`SELECT json_array(intent_id,user_id,chat_id,state,telegram_message_id,sent_at) FROM deliveries WHERE id='d'`, `["i",7,77,"sent",42,"sent-at"]`)
	assert(`SELECT json_array(profile_id,region,operator,queue,date_label,source,state,baseline_seq) FROM change_batches WHERE id=8`, `["p","dnipro","dnem","3.1","2026-11-25","ranok","closed",100]`)
	assert(`SELECT count(*) FROM sqlite_schema WHERE type='index' AND name='profiles_one_active_per_user'`, "0")
	const addProfile = `INSERT INTO profiles(id,user_id,profile_name,region_id,operator_id,queue_key,created_at,updated_at)
VALUES (?,7,?,'dnipro','dnem',?,'new','new')`
	exec(addProfile, "work", "work", "3.2")
	reject(addProfile, "duplicate-name", "work", "3.3")
	reject(addProfile, "duplicate-scope", "family", "3.1")
	reject(addProfile, "unknown-name", "other", "3.3")
	exec(addProfile, "family", "family", "3.3")
	reject(`UPDATE profiles SET queue_key='3.2' WHERE id='family'`)
	assert(`SELECT queue_key FROM profiles WHERE id='family'`, "3.3")

	assert(`SELECT count(*) FROM telegram_menus`, "0")
	assert(`SELECT count(*) FROM telegram_menu_buttons`, "0")
	const newMenu = "CCCCCCCCCCCCCCCCCCCCCC"
	exec(addMenu, newMenu, 100)
	for i, action := range []string{
		"navigate", "set_region", "set_operator", "set_queue", "toggle_alert", "set_all_alerts",
		"step_lead", "set_lead", "set_quiet_hour", "set_quiet_minute", "clear_quiet",
		"set_emergency", "delete_request", "delete_confirm", "back", "cancel",
		"select_profile", "add_profile", "set_profile_silence",
	} {
		exec(addButton, "new-menu-button"+string(rune('A'+i)), newMenu, action)
	}
	for _, action := range []string{
		"set_pause", "set_pause_days", "set_pause_hours", "set_pause_minutes",
		"pause_until_resumed", "clear_pause", "unknown_action",
	} {
		reject(addButton, "invalid-button-A", newMenu, action)
	}
	reject(addButton, "orphan-button-AA", "AAAAAAAAAAAAAAAAAAAAAA", "navigate")

	// Reopening via the migration runner must not reapply the destructive UI cleanup.
	if err := Migrate(ctx, db); err != nil {
		t.Fatal(err)
	}
	assert(boundaryQuery, boundary)
	assert(`SELECT count(*) FROM profiles WHERE user_id=7 AND active=1`, "3")
	assert(`SELECT count(*) FROM telegram_menu_buttons WHERE handle IN ('AAAAAAAAAAAAAAAA','BBBBBBBBBBBBBBBB')`, "0")
	assert(`SELECT count(*) FROM telegram_menu_buttons`, "19")
	exec(`DELETE FROM telegram_menus WHERE token=?`, newMenu)
	assert(`SELECT count(*) FROM telegram_menu_buttons`, "0")

	assert(`PRAGMA foreign_keys`, "1")
	assert(`PRAGMA integrity_check`, "ok")
	rows, err := db.QueryContext(ctx, `PRAGMA foreign_key_check`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	if rows.Next() {
		t.Fatal("foreign_key_check returned a violation")
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	t.Log("disposable upgrade: integrity_check=ok, foreign_key_check=0 violations")
}
