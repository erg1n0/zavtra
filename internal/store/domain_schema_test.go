package store_test

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"energy-mk/internal/store"
)

func TestDomainMigrationAddsRequiredColumnsAndDefaults(t *testing.T) {
	db := openSchema(t)
	columns := map[string][]string{
		"users":                   {"language_code"},
		"profiles":                {"lead_minutes", "alert_prewarning", "alert_start", "alert_change", "alert_cancel", "alert_restoration", "alert_tomorrow_publication", "alert_tomorrow_revision", "emergency_bypass", "localities"},
		"announcements":           {"content_hash", "previewed_at", "expires_at"},
		"aggregates":              {"expires_at"},
		"audit_log":               {"content_hash", "audience", "delivered_count", "failed_count", "skipped_count", "cancelled_count"},
		"transient_confirmations": {"chat_id", "user_id", "expires_at"},
	}
	for table, names := range columns {
		rows, err := db.Query(fmt.Sprintf("SELECT %s FROM %s LIMIT 0", strings.Join(names, ","), table))
		if err != nil {
			t.Errorf("%s: %v", table, err)
			continue
		}
		if err := rows.Close(); err != nil {
			t.Fatal(err)
		}
	}
	if t.Failed() {
		return
	}
	seedQueue(t, db)
	seedUser(t, db)
	execSQL(t, db, `INSERT INTO profiles(id,user_id,region_id,operator_id,queue_key,created_at,updated_at) VALUES ('p',1,'mk','obl','1.1','now','now')`)
	var lead, bypass int
	var localities, language string
	if err := db.QueryRow(`SELECT lead_minutes,emergency_bypass,localities FROM profiles`).Scan(&lead, &bypass, &localities); err != nil {
		t.Fatal(err)
	}
	if err := db.QueryRow(`SELECT language_code FROM users`).Scan(&language); err != nil {
		t.Fatal(err)
	}
	if lead != 15 || bypass != 0 || localities != "[]" || language != "" {
		t.Fatal("incorrect defaults")
	}
	for _, name := range columns["profiles"][1:9] {
		var got int
		if err := db.QueryRow("SELECT " + name + " FROM profiles").Scan(&got); err != nil {
			t.Fatal(err)
		}
		want := 1
		if name == "emergency_bypass" {
			want = 0
		}
		if got != want {
			t.Errorf("%s default = %d", name, got)
		}
		rejectSQL(t, db, "UPDATE profiles SET "+name+"=2")
	}
	execSQL(t, db, `INSERT INTO transient_confirmations(chat_id,user_id,expires_at) VALUES (123,1,'2026-11-17T00:00:00Z')`)
	rejectSQL(t, db, `INSERT INTO transient_confirmations(chat_id,user_id,expires_at) VALUES (123,2,'later')`)
	if err := store.Migrate(context.Background(), db); err != nil {
		t.Fatal(err)
	}
}
