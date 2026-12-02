package store

import (
	"context"
	"database/sql"
	"path/filepath"
	"testing"
)

func TestMenuMigrationFromPreviousSchema(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "previous.db")
	db, err := sql.Open("turso", path)
	if err != nil {
		t.Fatal(err)
	}
	db.SetMaxOpenConns(1)
	defer db.Close()
	exec := func(query string, args ...any) {
		t.Helper()
		if _, err := db.ExecContext(ctx, query, args...); err != nil {
			t.Fatal(err)
		}
	}
	exec(`CREATE TABLE schema_migrations(version TEXT PRIMARY KEY, applied_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP)`)
	for _, version := range []string{"001_core.sql", "002_ingestion.sql", "003_delivery_admin.sql", "004_domain.sql", "005_integration.sql"} {
		body, err := migrations.ReadFile("migrations/" + version)
		if err != nil {
			t.Fatal(err)
		}
		if err := applyMigration(ctx, db, version, string(body)); err != nil {
			t.Fatal(err)
		}
	}
	exec(`INSERT INTO users(id,chat_id,created_at,updated_at) VALUES (7,7,'old','old')`)
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db, err = Open(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	var created string
	if err := db.QueryRowContext(ctx, `SELECT created_at FROM users WHERE id=7`).Scan(&created); err != nil || created != "old" {
		t.Fatalf("existing user changed: got %q, %v", created, err)
	}
	const insert = `INSERT INTO telegram_menus(token,user_id,chat_id,message_id,screen,stack,draft,revision,expires_at,created_at,updated_at) VALUES (?,7,7,?,'setup_region','[]','{}',1,'expiry','now','now')`
	exec(insert, "AAAAAAAAAAAAAAAAAAAAAA", nil)
	exec(insert, "BBBBBBBBBBBBBBBBBBBBBQ", nil)
	exec(insert, "CCCCCCCCCCCCCCCCCCCCCA", 12)
	if _, err := db.ExecContext(ctx, insert, "DDDDDDDDDDDDDDDDDDDDDQ", 12); err == nil {
		t.Fatal("allowed two menus for the same bound chat and message")
	}
	exec(`INSERT INTO telegram_menu_buttons(handle,menu_token,action,target,issued_revision,created_at) VALUES ('AAAAAAAAAAAAAAAA','CCCCCCCCCCCCCCCCCCCCCA','set_region','region:mk',1,'now')`)
	exec(`DELETE FROM users WHERE id=7`)
	for _, table := range []string{"telegram_menus", "telegram_menu_buttons"} {
		var count int
		if err := db.QueryRowContext(ctx, `SELECT COUNT(*) FROM `+table).Scan(&count); err != nil || count != 0 {
			t.Fatalf("%s after user purge: count=%d err=%v", table, count, err)
		}
	}
}
