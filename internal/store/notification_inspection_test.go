package store

import (
	"context"
	"encoding/json"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestNotificationInspectionRequiresExistingLocalFile(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "missing.db")
	if reader, err := OpenNotificationInspection(ctx, path); !errors.Is(err, fs.ErrNotExist) {
		if reader != nil {
			reader.Close()
		}
		t.Fatalf("missing file: %v", err)
	}
	if _, err := os.Stat(path); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("created missing database: %v", err)
	}
	for _, path := range []string{"", t.TempDir(), path + "?mode=rw"} {
		if reader, err := OpenNotificationInspection(ctx, path); err == nil {
			reader.Close()
			t.Fatal("accepted non-file or connection options")
		}
	}
}

func TestNotificationInspectionBoundedPrivatePages(t *testing.T) {
	ctx := context.Background()
	db := suppressionDB(t) // A uniquely owned temporary file, never application configuration.
	fact := suppressionFact()
	if _, inserted, err := admitSuppression(db, fact); err != nil || !inserted {
		t.Fatalf("suppression fixture: %v", err)
	}
	second := fact
	second.TriggerSlot = second.TriggerSlot.Add(time.Minute)
	if _, inserted, err := admitSuppression(db, second); err != nil || !inserted {
		t.Fatalf("second suppression fixture: %v", err)
	}
	for _, q := range []string{
		`INSERT INTO intents(id,dedup_key,user_id,kind,payload,not_before,expires_at,created_at,updated_at) VALUES('private-intent','private-dedup',1,'start','private-message','2026-12-10T12:00:00Z','2026-12-11T12:00:00Z','2026-12-10T12:00:00Z','now')`,
		`INSERT INTO deliveries(id,intent_id,user_id,chat_id,state,created_at,updated_at) VALUES('private-delivery','private-intent',1,1,'in_flight','now','now')`,
		`INSERT INTO delivery_attempts(id,delivery_id,attempt,started_at,outcome,error_class) VALUES('private-attempt','private-delivery',1,'2026-12-10T12:00:00Z','failed','private-error')`,
		`INSERT INTO delivery_attempts(id,delivery_id,attempt,started_at,outcome,error_class) VALUES('private-attempt-two','private-delivery',2,'2026-12-10T12:01:00Z','failed','private-error-two')`,
	} {
		if _, err := db.ExecContext(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	var seq int
	var name, path string
	if err := db.QueryRow(`PRAGMA database_list`).Scan(&seq, &name, &path); err != nil {
		t.Fatal(err)
	}
	reader, err := OpenNotificationInspection(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := reader.Close(); err != nil {
			t.Error(err)
		}
	}()
	f := NotificationFilter{From: fact.DecidedAt.Add(-time.Hour), Until: fact.DecidedAt.Add(time.Hour), Limit: 1}
	life, err := reader.LifecyclePage(ctx, f, nil)
	if err != nil || len(life.Rows) != 1 || life.Rows[0].Outcome != "planned" || life.Rows[0].ExplanationAvailable {
		t.Fatalf("lifecycle projection: %+v %v", life, err)
	}
	attempts, err := reader.AttemptPage(ctx, f, nil)
	if err != nil || len(attempts.Rows) != 1 || attempts.Rows[0].ExplanationAvailable || attempts.Rows[0].Class.Valid {
		t.Fatalf("attempt projection: %+v %v", attempts, err)
	}
	if life.Rows[0].Correlation != attempts.Rows[0].Correlation || life.Rows[0].Correlation != NotificationDeliveryCorrelation("private-delivery") {
		t.Fatal("inconsistent opaque correlation")
	}
	suppressions, err := reader.SuppressionPage(ctx, f, nil)
	if err != nil || len(suppressions.Rows) != 1 || suppressions.Rows[0].ReasonCode != "snapshot_absent" {
		t.Fatalf("suppression projection: %+v %v", suppressions, err)
	}
	nextAttempts, err := reader.AttemptPage(ctx, f, attempts.Next)
	if err != nil || len(nextAttempts.Rows) != 1 || nextAttempts.Rows[0].Attempt != 2 {
		t.Fatalf("attempt continuation: %+v %v", nextAttempts, err)
	}
	nextSuppressions, err := reader.SuppressionPage(ctx, f, suppressions.Next)
	if err != nil || len(nextSuppressions.Rows) != 1 || nextSuppressions.Rows[0].Correlation == suppressions.Rows[0].Correlation {
		t.Fatalf("suppression continuation: %+v %v", nextSuppressions, err)
	}
	for _, page := range []any{life, attempts, suppressions} {
		encoded, err := json.Marshal(page)
		if err != nil {
			t.Fatal(err)
		}
		for _, private := range []string{"private-", "UserID", "ChatID", "ProfileID", "SourceEpoch", "TriggerSlot", "Dedup", "Payload"} {
			if strings.Contains(string(encoded), private) {
				t.Fatalf("private field leaked: %s", private)
			}
		}
	}
	for name, query := range map[string]func(NotificationFilter) error{
		"lifecycle":   func(f NotificationFilter) error { _, err := reader.LifecyclePage(ctx, f, nil); return err },
		"attempt":     func(f NotificationFilter) error { _, err := reader.AttemptPage(ctx, f, nil); return err },
		"suppression": func(f NotificationFilter) error { _, err := reader.SuppressionPage(ctx, f, nil); return err },
	} {
		for _, limit := range []int{0, 101} {
			invalid := f
			invalid.Limit = limit
			if query(invalid) == nil {
				t.Fatalf("%s accepted limit %d", name, limit)
			}
		}
		invalid := f
		invalid.From = time.Time{}
		if query(invalid) == nil {
			t.Fatalf("%s accepted missing time bound", name)
		}
	}
	if _, err := reader.reader.Conn.ExecContext(ctx, `DELETE FROM intents`); err == nil {
		t.Fatal("inspection connection accepted writes")
	}
	// Internal fault injection, not a fictional authorization check: every page
	// must refuse a connection whose verified query-only state has been lost.
	if _, err := reader.reader.Conn.ExecContext(ctx, `PRAGMA query_only=0`); err != nil {
		t.Fatal(err)
	}
	if _, err := reader.LifecyclePage(ctx, f, nil); err == nil {
		t.Fatal("lifecycle accepted writable connection")
	}
	if _, err := reader.AttemptPage(ctx, f, nil); err == nil {
		t.Fatal("attempt accepted writable connection")
	}
	if _, err := reader.SuppressionPage(ctx, f, nil); err == nil {
		t.Fatal("suppression accepted writable connection")
	}
}
