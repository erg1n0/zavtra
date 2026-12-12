package app

import (
	"bytes"
	"context"
	"log/slog"
	"strings"
	"testing"

	"energy-mk/internal/logging"
	"energy-mk/internal/schedule/model"
	"energy-mk/internal/telegram"
)

func TestDaySelectionRevisionAndMissingProvenance(t *testing.T) {
	var out bytes.Buffer
	log := slog.New(slog.NewJSONHandler(&out, &slog.HandlerOptions{Level: slog.LevelDebug}))
	f := newPipelineFixtureWithLogger(t, log)
	adapter := telegramStatus{pipeline: f.pipe}
	scope := telegram.Scope{Region: "mykolaiv", Operator: "mykolaivoblenergo", Queue: "1.1"}
	if _, err := adapter.Day(context.Background(), scope); err != nil {
		t.Fatal(err)
	}
	records := recordsForMessage(t, &out, logging.MsgScheduleRevision)
	if len(records) != 1 || records[0]["reason"] != "no_snapshot" || records[0]["revision"] != nil || records[0]["queue"] != nil {
		t.Fatalf("missing provenance: %v", records)
	}
	out.Reset()
	seedDayBoundaryHealthyHealth(t, f.db, f.now.Now())
	seedDayBoundarySnapshot(t, f.db, "revision-snapshot", "2026-11-23", string(model.StateScheduled), f.now.Now(), []dayBoundaryInterval{{id: "one", start: "10:00", end: "12:00"}})
	for _, digest := range []string{strings.Repeat("a", 64), strings.Repeat("b", 64)} {
		if _, err := f.db.ExecContext(context.Background(), `UPDATE snapshots SET canonical_digest=? WHERE id='revision-snapshot'`, digest); err != nil {
			t.Fatal(err)
		}
		if _, err := adapter.Day(context.Background(), scope); err != nil {
			t.Fatal(err)
		}
	}
	records = recordsForMessage(t, &out, logging.MsgScheduleRevision)
	if len(records) != 2 || records[0]["revision"] != strings.Repeat("a", 64) || records[1]["revision"] != strings.Repeat("b", 64) {
		t.Fatalf("revisions: %v", records)
	}
}
