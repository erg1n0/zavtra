package store

import (
	"context"
	"path/filepath"
	"testing"
	"time"
)

func TestNotificationLifecycleReadOnlyPages(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "diagnostics.db")
	db, err := Open(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for _, q := range []string{
		`INSERT INTO users(id,chat_id,created_at,updated_at) VALUES(1,2,'now','now')`,
		`INSERT INTO intents(id,dedup_key,user_id,kind,payload,state,not_before,expires_at,created_at,updated_at) VALUES('a','private-a',1,'start','private payload','expired','2026-12-10T12:00:00Z','2026-12-11T12:00:00Z','2026-12-10T12:00:00Z','now'),('b','private-b',1,'start','private payload','pending','2026-12-10T12:00:00Z','2026-12-11T12:00:00Z','2026-12-10T12:00:00Z','now')`,
		`INSERT INTO deliveries(id,intent_id,user_id,chat_id,state,created_at,updated_at) VALUES('raw-a','a',1,2,'skipped','now','now'),('raw-b','b',1,2,'pending','now','now')`,
	} {
		if _, err = db.ExecContext(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	ro, err := OpenReadOnly(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	defer ro.Close()
	f := NotificationFilter{From: time.Date(2026, 12, 10, 0, 0, 0, 0, time.UTC), Until: time.Date(2026, 12, 11, 0, 0, 0, 0, time.UTC), Limit: 1}
	p, err := ro.NotificationLifecyclePage(ctx, f, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(p.Rows) != 1 || p.Rows[0].Outcome != "skipped" || p.Rows[0].ExplanationAvailable || p.Rows[0].PlannedAt.Valid {
		t.Fatalf("legacy projection: %+v", p)
	}
	p2, err := ro.NotificationLifecyclePage(ctx, f, p.Next)
	if err != nil {
		t.Fatal(err)
	}
	if len(p2.Rows) != 1 || p2.Rows[0].Outcome != "planned" {
		t.Fatalf("second page: %+v", p2)
	}
	p3, err := ro.NotificationLifecyclePage(ctx, f, p2.Next)
	if err != nil || len(p3.Rows) != 0 {
		t.Fatalf("end page: %+v %v", p3, err)
	}
	for _, n := range []int{0, 101} {
		f.Limit = n
		if _, err = ro.NotificationLifecyclePage(ctx, f, nil); err == nil {
			t.Fatal("accepted unbounded limit")
		}
	}
	f.Limit = 1
	f.From = time.Time{}
	if _, err = ro.NotificationLifecyclePage(ctx, f, nil); err == nil {
		t.Fatal("accepted missing time filter")
	}
	if _, err = ro.Conn.ExecContext(ctx, `DELETE FROM intents`); err == nil {
		t.Fatal("read-only connection allowed mutation")
	}
}

func TestNotificationSuppressionReadOnlyPages(t *testing.T) {
	db := suppressionDB(t)
	ctx := context.Background()
	first := suppressionFact()
	if _, ok, err := admitSuppression(db, first); err != nil || !ok {
		t.Fatalf("admit: %v %v", ok, err)
	}
	second := first
	second.TriggerSlot = second.TriggerSlot.Add(time.Minute)
	if _, ok, err := admitSuppression(db, second); err != nil || !ok {
		t.Fatalf("admit second: %v %v", ok, err)
	}
	var seq int
	var name, path string
	if err := db.QueryRow(`PRAGMA database_list`).Scan(&seq, &name, &path); err != nil {
		t.Fatal(err)
	}
	ro, err := OpenReadOnly(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	defer ro.Close()
	f := NotificationFilter{From: first.DecidedAt.Add(-time.Hour), Until: first.DecidedAt.Add(time.Hour), Region: "r", Operator: "o", Queue: "1.1", Limit: 1}
	p, err := ro.NotificationSuppressionPage(ctx, f, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(p.Rows) != 1 || p.Rows[0].ReasonCode != "snapshot_absent" || p.Rows[0].Description != "Required schedule snapshot is unavailable." {
		t.Fatalf("projection: %+v", p)
	}
	next, err := ro.NotificationSuppressionPage(ctx, f, p.Next)
	if err != nil || len(next.Rows) != 1 || next.Rows[0].Correlation == p.Rows[0].Correlation {
		t.Fatalf("cursor: %+v %v", next, err)
	}
	f.Region = "other"
	if _, err = ro.NotificationSuppressionPage(ctx, f, p.Next); err == nil {
		t.Fatal("cursor reused in another scope")
	}
	empty, err := ro.NotificationSuppressionPage(ctx, f, nil)
	if err != nil || len(empty.Rows) != 0 {
		t.Fatalf("scope: %+v %v", empty, err)
	}
}

func TestNotificationAttemptReadOnlyPages(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "attempts.db")
	db, err := Open(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for _, q := range []string{
		`INSERT INTO users(id,chat_id,created_at,updated_at) VALUES(1,2,'now','now')`,
		`INSERT INTO intents(id,dedup_key,user_id,kind,payload,not_before,expires_at,created_at,updated_at) VALUES('i','secret',1,'start','private','now','later','2026-12-10T12:00:00Z','now')`,
		`INSERT INTO deliveries(id,intent_id,user_id,chat_id,state,created_at,updated_at) VALUES('private-delivery','i',1,2,'in_flight','now','now')`,
		`INSERT INTO delivery_attempts(id,delivery_id,attempt,started_at,outcome,error_class) VALUES('a','private-delivery',1,'2026-12-10T12:00:00Z','failed','unsafe old detail')`,
		`INSERT INTO delivery_attempts(id,delivery_id,attempt,started_at,outcome,diagnostic_version,transport_stage,transport_class,http_status,transmission_knowledge,retry_disposition) VALUES('b','private-delivery',2,'2026-12-10T12:00:00Z','failed',1,'response','http_response',429,'response_received','retry_scheduled')`,
	} {
		if _, err = db.ExecContext(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	ro, err := OpenReadOnly(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	defer ro.Close()
	f := NotificationFilter{From: time.Date(2026, 12, 10, 0, 0, 0, 0, time.UTC), Until: time.Date(2026, 12, 11, 0, 0, 0, 0, time.UTC), Limit: 1}
	p, err := ro.NotificationAttemptPage(ctx, f, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(p.Rows) != 1 || p.Rows[0].Stage.Valid || p.Rows[0].ExplanationAvailable {
		t.Fatalf("legacy attempt: %+v", p)
	}
	p2, err := ro.NotificationAttemptPage(ctx, f, p.Next)
	if err != nil {
		t.Fatal(err)
	}
	if len(p2.Rows) != 1 || p2.Rows[0].HTTPStatus.Int64 != 429 || p2.Rows[0].Transmission.String != "response_received" || p2.Rows[0].Correlation != p.Rows[0].Correlation {
		t.Fatalf("safe attempt: %+v", p2)
	}
	life, err := ro.NotificationLifecyclePage(ctx, f, nil)
	if err != nil || len(life.Rows) != 1 || life.Rows[0].Outcome != "planned" {
		t.Fatalf("attempt join multiplied lifecycle: %+v %v", life, err)
	}
	if _, err = ro.Conn.ExecContext(ctx, `PRAGMA query_only=0`); err != nil {
		t.Fatal(err)
	}
	if _, err = ro.NotificationAttemptPage(ctx, f, nil); err == nil {
		t.Fatal("unverified connection accepted")
	}
}
