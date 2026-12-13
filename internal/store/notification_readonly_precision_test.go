package store

import (
	"context"
	"database/sql"
	"path/filepath"
	"testing"
	"time"
)

func TestNotificationRangesAndCursorsUseInstants(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "precision.db")
	db, err := sql.Open("turso", path)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for _, q := range []string{
		`CREATE TABLE intents(id TEXT PRIMARY KEY, diagnostic_version INTEGER, state TEXT, planned_at TEXT, created_at TEXT, schedule_source TEXT, schedule_region TEXT, schedule_operator TEXT, schedule_queue TEXT, schedule_date TEXT, trigger_code TEXT, trigger_basis TEXT, trigger_at TEXT, event_start_at TEXT, event_end_at TEXT, revision_id TEXT, part_index INTEGER, part_count INTEGER, not_before TEXT)`,
		`CREATE TABLE deliveries(id TEXT PRIMARY KEY, intent_id TEXT, state TEXT, sent_at TEXT, terminal_at TEXT, terminal_reason_code TEXT, terminal_description_version INTEGER, retry_disposition TEXT, terminal_attempt INTEGER)`,
		`CREATE TABLE delivery_attempts(id TEXT PRIMARY KEY, delivery_id TEXT, started_at TEXT, finished_at TEXT, attempt INTEGER, diagnostic_version INTEGER, transport_stage TEXT, transport_class TEXT, transmission_knowledge TEXT, retry_disposition TEXT, http_status INTEGER, api_status INTEGER, retry_after_seconds INTEGER)`,
		`CREATE TABLE notification_suppressions(id TEXT PRIMARY KEY, kind TEXT, boundary_kind TEXT, target_date TEXT, source_id TEXT, region_id TEXT, operator_id TEXT, queue_key TEXT, reason_code TEXT, decided_at TEXT, description_version INTEGER, diagnostic_version INTEGER)`,
		`CREATE TABLE notification_reason_catalogue(code TEXT, description_version INTEGER, description TEXT)`,
		`INSERT INTO notification_reason_catalogue VALUES('quiet_hours',1,'Quiet hours')`,
		`INSERT INTO intents(id,created_at,planned_at,diagnostic_version,state,schedule_source,not_before) VALUES
		 ('a','2026-12-10T12:00:00Z',NULL,0,'pending','official','now'),
		 ('b','now','2026-12-10T12:00:00.000000000Z',1,'pending','official','now'),
		 ('c','now','2026-12-10T12:00:00.1Z',1,'pending','official','now'),
		 ('d','now','2026-12-10T12:00:00.100000001Z',1,'pending','official','now'),
		 ('e','now','2026-12-10T12:00:01.000Z',1,'pending','official','now')`,
		`INSERT INTO deliveries(id,intent_id,state) SELECT id,id,'pending' FROM intents`,
		`INSERT INTO delivery_attempts(id,delivery_id,started_at,attempt,diagnostic_version) SELECT id,id,coalesce(planned_at,created_at),1,1 FROM intents`,
		`INSERT INTO notification_suppressions SELECT id,'start','start','2026-12-10',schedule_source,'region','operator','queue','quiet_hours',coalesce(planned_at,created_at),1,1 FROM intents`,
	} {
		if _, err := db.Exec(q); err != nil {
			t.Fatal(err)
		}
	}
	ro, err := OpenReadOnly(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	defer ro.Close()
	start := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	f := NotificationFilter{From: start, Until: start.Add(time.Second), Source: "official", Limit: 1}
	var life, attempt, suppression *NotificationCursor
	for _, id := range []string{"a", "b", "c", "d"} {
		l, err := ro.NotificationLifecyclePage(ctx, f, life)
		if err != nil || len(l.Rows) != 1 || l.Rows[0].Correlation != NotificationDeliveryCorrelation(id) {
			t.Fatalf("lifecycle page %s: rows=%d err=%v", id, len(l.Rows), err)
		}
		a, err := ro.NotificationAttemptPage(ctx, f, attempt)
		if err != nil || len(a.Rows) != 1 || a.Rows[0].Correlation != NotificationDeliveryCorrelation(id) {
			t.Fatalf("attempt page %s: rows=%d err=%v", id, len(a.Rows), err)
		}
		s, err := ro.NotificationSuppressionPage(ctx, f, suppression)
		if err != nil || len(s.Rows) != 1 || s.Rows[0].Correlation != id {
			t.Fatalf("suppression page %s: rows=%d err=%v", id, len(s.Rows), err)
		}
		life, attempt, suppression = l.Next, a.Next, s.Next
	}
	if l, err := ro.NotificationLifecyclePage(ctx, f, life); err != nil || len(l.Rows) != 0 {
		t.Fatalf("exclusive lifecycle boundary: rows=%d err=%v", len(l.Rows), err)
	}
	if a, err := ro.NotificationAttemptPage(ctx, f, attempt); err != nil || len(a.Rows) != 0 {
		t.Fatalf("exclusive attempt boundary: rows=%d err=%v", len(a.Rows), err)
	}
	if s, err := ro.NotificationSuppressionPage(ctx, f, suppression); err != nil || len(s.Rows) != 0 {
		t.Fatalf("exclusive suppression boundary: rows=%d err=%v", len(s.Rows), err)
	}
}
