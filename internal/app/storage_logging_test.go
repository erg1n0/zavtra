package app

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"strings"
	"testing"

	"energy-mk/internal/config"
)

const appStorageFaultMessage = "internal storage failure"

func captureAppOperational(t *testing.T) (*slog.Logger, *bytes.Buffer) {
	t.Helper()
	var buf bytes.Buffer
	return slog.New(slog.NewJSONHandler(&buf, nil)), &buf
}

func appStorageFaultRecords(t *testing.T, buf *bytes.Buffer) []map[string]any {
	t.Helper()
	var records []map[string]any
	decoder := json.NewDecoder(buf)
	for decoder.More() {
		var record map[string]any
		if err := decoder.Decode(&record); err != nil {
			t.Fatalf("decode captured log record: %v", err)
		}
		if record["msg"] == appStorageFaultMessage {
			records = append(records, record)
		}
	}
	return records
}

func TestDispatchAnnouncementsSuccessEmitsNoStorageFault(t *testing.T) {
	f := newJobsFixture(t, config.Config{})
	logger, buf := captureAppOperational(t)
	f.pipeline.logger = logger
	f.seedReferenceData(t)
	f.addUser(t, 1)
	f.addAnnouncement(t, "ann-quiet", f.clock.Now(), nil)

	if err := f.pipeline.DispatchAnnouncements(context.Background()); err != nil {
		t.Fatalf("dispatch announcements: %v", err)
	}
	if got := appStorageFaultRecords(t, buf); len(got) != 0 {
		t.Fatalf("successful job emitted %d storage faults: %v", len(got), got)
	}
}

func TestDispatchAnnouncementsStorageFailureEmitsOneBoundedRecord(t *testing.T) {
	f := newJobsFixture(t, config.Config{})
	logger, buf := captureAppOperational(t)
	f.pipeline.logger = logger
	if err := f.db.Close(); err != nil {
		t.Fatalf("close database: %v", err)
	}

	err := f.pipeline.DispatchAnnouncements(context.Background())
	if err == nil {
		t.Fatal("DispatchAnnouncements on a closed database returned nil error")
	}
	if !strings.Contains(err.Error(), "list announcements") {
		t.Fatalf("returned error %q lost the list context", err)
	}

	records := appStorageFaultRecords(t, buf)
	if len(records) != 1 {
		t.Fatalf("storage faults = %d, want 1; captured %q", len(records), buf.String())
	}
	record := records[0]
	if record["component"] != "job" || record["stage"] != "job" || record["operation"] != "query" {
		t.Fatalf("record fields = %v, want component=job stage=job operation=query", record)
	}
	if record["error_class"] != "internal" {
		t.Fatalf("error_class = %v, want internal", record["error_class"])
	}
	for _, leak := range []string{"database is closed", "SELECT", "schema_migrations"} {
		if strings.Contains(buf.String(), leak) {
			t.Fatalf("captured record leaked raw text %q: %s", leak, buf.String())
		}
	}
}

func TestNewStorageFailureEmitsOneBoundedRecordAndCloses(t *testing.T) {
	logger, buf := captureAppOperational(t)
	// A directory cannot serve as a database file, so startup fails in the
	// storage boundary before the pipeline or console is composed.
	cfg := config.Config{DBPath: t.TempDir()}

	application, err := New(context.Background(), cfg, logger)
	if err == nil || application != nil {
		t.Fatalf("New returned %v, %v; want nil app and error", application, err)
	}
	if !strings.Contains(err.Error(), "open database") {
		t.Fatalf("returned error %q lost the open context", err)
	}

	records := appStorageFaultRecords(t, buf)
	if len(records) != 1 {
		t.Fatalf("storage faults = %d, want 1; captured %q", len(records), buf.String())
	}
	record := records[0]
	if record["component"] != "storage" || record["stage"] != "open" || record["operation"] != "open" {
		t.Fatalf("record fields = %v, want component=storage stage=open operation=open", record)
	}
	if record["error_class"] != "internal" {
		t.Fatalf("error_class = %v, want internal", record["error_class"])
	}
	if strings.Contains(buf.String(), cfg.DBPath) {
		t.Fatalf("captured record leaked the database path: %s", buf.String())
	}
}
