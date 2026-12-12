package logging

import (
	"bytes"
	"encoding/json"
	"log/slog"
	"strings"
	"testing"
)

// Emit must defend the key allowlist even when an internal caller hands it a
// hand-built Field, so a future forwarding helper cannot widen the surface.
func TestEmitRejectsUnlistedKeys(t *testing.T) {
	var buf bytes.Buffer
	log, err := New(&buf, "info")
	if err != nil {
		t.Fatal(err)
	}
	Emit(log, slog.LevelError, MsgPanicRecovered,
		Field{key: "intent_key", value: slog.StringValue("pw|profile|source"), ok: true},
		Field{key: "profile_id", value: slog.StringValue("9f2c4a1b"), ok: true},
		Field{key: keyComponent, value: slog.StringValue(ComponentPoller), ok: true},
	)

	if strings.Contains(buf.String(), "intent_key") || strings.Contains(buf.String(), "profile_id") {
		t.Fatalf("unlisted key written: %s", buf.String())
	}
	var entry map[string]any
	if err := json.Unmarshal(bytes.TrimSpace(buf.Bytes()), &entry); err != nil {
		t.Fatalf("decode entry: %v", err)
	}
	if entry[keyComponent] != ComponentPoller {
		t.Fatalf("component = %v", entry[keyComponent])
	}
}
