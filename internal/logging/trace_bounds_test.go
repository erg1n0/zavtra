package logging

import (
	"bytes"
	"encoding/json"
	"log/slog"
	"strings"
	"testing"
)

func TestTraceFieldsRejectHostileValues(t *testing.T) {
	for _, tc := range []struct {
		name   string
		fields []Field
		absent []string
	}{
		{"invalid digest", []Field{CanonicalRevision(strings.Repeat("A", 64))}, []string{"revision"}},
		{"invalid scope", []Field{Queue("1.2\nsecret"), DateLabel("2026-02-29"), Source("12345678901234567890123456789012")}, []string{"queue", "date_label", "source"}},
		{"invalid bounds", []Field{Count(-1), PollIntervalMS(0), EvalIntervalMS(86400001), LogLevel("trace"), SourcePolicy("other"), Field{key: "identity", value: slog.StringValue("secret"), ok: true}}, []string{"count", "poll_interval_ms", "eval_interval_ms", "log_level", "source_policy", "identity"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var out bytes.Buffer
			log := slog.New(slog.NewJSONHandler(&out, &slog.HandlerOptions{Level: slog.LevelDebug}))
			fields := append([]Field{Component("app")}, tc.fields...)
			Emit(log, slog.LevelDebug, MsgScheduleRevision, fields...)
			var got map[string]any
			if err := json.Unmarshal(out.Bytes(), &got); err != nil {
				t.Fatal(err)
			}
			if got["time"] == nil || got["level"] != "DEBUG" || got["component"] != "app" {
				t.Fatalf("missing stamp: %v", got)
			}
			for _, k := range tc.absent {
				if _, ok := got[k]; ok {
					t.Fatalf("%s unexpectedly present: %v", k, got)
				}
			}
			if strings.Contains(out.String(), "secret") {
				t.Fatal("secret leaked")
			}
		})
	}
}
