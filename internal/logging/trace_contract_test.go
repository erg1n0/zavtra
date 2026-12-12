package logging

import (
	"bytes"
	"log/slog"
	"strings"
	"testing"
)

func TestRoutineRevisionAdmission(t *testing.T) {
	var out bytes.Buffer
	log := slog.New(slog.NewJSONHandler(&out, &slog.HandlerOptions{Level: slog.LevelDebug}))
	Emit(log, slog.LevelInfo, MsgScheduleRevision, CanonicalRevision(strings.Repeat("a", 64)))
	Emit(log, slog.LevelDebug, MsgOutboundRequestFailed)
	Emit(log, slog.LevelDebug, MsgScheduleRevision, CanonicalRevision(strings.Repeat("a", 64)), Queue("4.1"), DateLabel("2026-12-08"))
	if strings.Count(out.String(), "\n") != 1 || !strings.Contains(out.String(), `"queue":"4.1"`) || !strings.Contains(out.String(), `"date_label":"2026-12-08"`) || !strings.Contains(out.String(), strings.Repeat("a", 64)) {
		t.Fatalf("unexpected records: %s", out.String())
	}
}
