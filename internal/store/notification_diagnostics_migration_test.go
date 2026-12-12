package store

import (
	"context"
	"database/sql"
	"path/filepath"
	"testing"
)

func TestNotificationDiagnosticsMigration(t *testing.T) {
	for _, prior := range []string{"fresh", "018", "021"} {
		t.Run(prior, func(t *testing.T) {
			ctx := context.Background()
			// Explicit unique local path: never uses application configuration or environment.
			db, err := sql.Open("turso", filepath.Join(t.TempDir(), "diagnostics.db"))
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() {
				if err := db.Close(); err != nil {
					t.Error(err)
				}
			})
			db.SetMaxOpenConns(1)
			exec := func(q string) {
				t.Helper()
				if _, err := db.ExecContext(ctx, q); err != nil {
					t.Fatal(err)
				}
			}
			reject := func(q string) {
				t.Helper()
				if _, err := db.ExecContext(ctx, q); err == nil {
					t.Fatalf("invalid diagnostic accepted: %s", q)
				}
			}
			scalar := func(q string, want string) {
				t.Helper()
				var got string
				if err := db.QueryRowContext(ctx, q).Scan(&got); err != nil {
					t.Fatal(err)
				}
				if got != want {
					t.Fatalf("%s: got %q want %q", q, got, want)
				}
			}
			exec("PRAGMA foreign_keys=ON")
			if prior != "fresh" {
				exec(`CREATE TABLE schema_migrations(version TEXT PRIMARY KEY, applied_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now')))`)
				entries, err := migrations.ReadDir("migrations")
				if err != nil {
					t.Fatal(err)
				}
				for _, e := range entries {
					if e.IsDir() || e.Name() >= prior {
						continue
					}
					body, err := migrations.ReadFile("migrations/" + e.Name())
					if err != nil {
						t.Fatal(err)
					}
					if err := applyMigration(ctx, db, e.Name(), string(body)); err != nil {
						t.Fatal(err)
					}
				}
			}
			if prior == "fresh" {
				if err := Migrate(ctx, db); err != nil {
					t.Fatal(err)
				}
			}
			exec(`INSERT INTO users(id,chat_id,created_at,updated_at) VALUES(1,123,'2026-12-10T00:00:00Z','2026-12-10T00:00:00Z')`)
			exec(`INSERT INTO intents(id,dedup_key,user_id,kind,payload,not_before,expires_at,created_at,updated_at) VALUES('legacy','legacy',1,'announcement','{}','2026-12-10T00:00:00Z','2026-12-11T00:00:00Z','2026-12-10T00:00:00Z','2026-12-10T00:00:00Z')`)
			exec(`INSERT INTO deliveries(id,intent_id,user_id,chat_id,state,created_at,updated_at) VALUES('delivery','legacy',1,123,'failed','2026-12-10T00:00:00Z','2026-12-10T00:00:00Z')`)
			exec(`INSERT INTO delivery_attempts(id,delivery_id,attempt,started_at,outcome) VALUES('attempt','delivery',1,'2026-12-10T00:00:00Z','failed')`)
			if prior == "021" {
				exec(`UPDATE deliveries SET diagnostic_version=1,terminal_at='2026-12-10T00:00:00Z',terminal_reason_code='delivery_rejected',terminal_description_version=1,terminal_attempt=1,retry_disposition='no_retry_known_failure'`)
			}
			if err := Migrate(ctx, db); err != nil {
				t.Fatal(err)
			}
			scalar(`SELECT diagnostic_version||':'||(planned_at IS NULL)||':'||(trigger_code IS NULL) FROM intents WHERE id='legacy'`, "0:1:1")
			if prior == "021" {
				scalar(`SELECT diagnostic_version||':'||state||':'||terminal_reason_code||':'||terminal_description_version||':'||terminal_at||':'||terminal_attempt||':'||retry_disposition FROM deliveries`, "1:failed:delivery_rejected:1:2026-12-10T00:00:00Z:1:no_retry_known_failure")
				exec(`UPDATE deliveries SET diagnostic_version=0,terminal_reason_code=NULL,terminal_description_version=NULL,terminal_at=NULL,terminal_attempt=NULL,retry_disposition=NULL`)
			}
			scalar(`SELECT diagnostic_version||':'||(terminal_reason_code IS NULL)||':'||(terminal_at IS NULL) FROM deliveries`, "0:1:1")
			scalar(`SELECT diagnostic_version||':'||(transport_stage IS NULL)||':'||(http_status IS NULL) FROM delivery_attempts`, "0:1:1")
			scalar(`SELECT description FROM notification_reason_catalogue WHERE code='restart_unknown' AND description_version=1`, "Process stopped after send start; acceptance cannot be established, so this notification will not be retried.")
			scalar(`SELECT description FROM notification_reason_catalogue WHERE code='digest_no_net_changes' AND description_version=1`, "No schedule changes remain for this digest.")
			reject(`UPDATE notification_reason_catalogue SET description='arbitrary' WHERE code='expired'`)
			reject(`DELETE FROM notification_reason_catalogue WHERE code='expired'`)
			reject(`INSERT INTO notification_reason_catalogue VALUES('arbitrary',1,'Arbitrary.')`)
			reject(`UPDATE intents SET diagnostic_version=2`)
			reject(`UPDATE delivery_attempts SET transport_stage='arbitrary'`)
			reject(`UPDATE delivery_attempts SET http_status=600`)
			reject(`UPDATE deliveries SET diagnostic_version=1,state='failed'`)
			reject(`UPDATE deliveries SET diagnostic_version=1,state='pending',terminal_at='2026-12-10T00:00:00Z'`)
			exec(`UPDATE deliveries SET diagnostic_version=1,state='failed',terminal_at='2026-12-10T00:00:00Z',terminal_reason_code='delivery_rejected',terminal_description_version=1,retry_disposition='no_retry_known_failure'`)
			exec(`UPDATE deliveries SET terminal_reason_code='digest_no_net_changes'`)
			reject(`UPDATE deliveries SET terminal_reason_code='snapshot_absent'`)
			reject(`INSERT INTO intents(id,dedup_key,user_id,kind,payload,not_before,expires_at,created_at,updated_at,diagnostic_version) VALUES('incomplete','incomplete',1,'start','{}','2026-12-10T00:00:00Z','2026-12-11T00:00:00Z','2026-12-10T00:00:00Z','2026-12-10T00:00:00Z',1)`)
			reject(`UPDATE delivery_attempts SET api_status=-1`)
			reject(`UPDATE deliveries SET terminal_reason_code='arbitrary',terminal_description_version=1`)
			exec(`INSERT INTO intents(id,dedup_key,user_id,kind,payload,not_before,expires_at,created_at,updated_at,diagnostic_version,planned_at,trigger_code,trigger_basis,trigger_at) VALUES('announcement','announcement',1,'announcement','{}','2026-12-10T00:00:00Z','2026-12-11T00:00:00Z','2026-12-10T00:00:00Z','2026-12-10T00:00:00Z',1,'2026-12-10T00:00:00Z','announcement_dispatch','dispatch_now','2026-12-10T00:00:00Z')`)
			scalar(`SELECT (schedule_source IS NULL) AND (schedule_date IS NULL) AND (revision_id IS NULL) FROM intents WHERE id='announcement'`, "1")
			reject(`UPDATE intents SET schedule_queue='1.1' WHERE id='announcement'`)
			reject(`UPDATE intents SET trigger_at='2026-12-10T01:00:00Z' WHERE id='announcement'`)
			reject(`UPDATE intents SET part_index=2,part_count=1 WHERE id='announcement'`)
			exec(`UPDATE intents SET not_before='2026-12-10T01:00:00Z' WHERE id='announcement'`)
			scalar(`PRAGMA integrity_check`, "ok")
			rows, err := db.QueryContext(ctx, `PRAGMA foreign_key_check`)
			if err != nil {
				t.Fatal(err)
			}
			if rows.Next() {
				t.Error("foreign key violation")
			}
			if err := rows.Err(); err != nil {
				t.Error(err)
			}
			if err := rows.Close(); err != nil {
				t.Error(err)
			}
		})
	}
}
