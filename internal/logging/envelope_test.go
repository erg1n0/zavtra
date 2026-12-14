package logging_test

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"strings"
	"testing"

	"energy-mk/internal/logging"
)

// Forged canaries that must never be formatted into a diagnostic record.
const (
	envelopeSecret  = "hunter2-super-secret-token"
	envelopeEmail   = "bob@example.com"
	envelopeChatID  = "-1001234567890"
	envelopeSQL     = "SELECT * FROM profiles WHERE token = 'x'"
	envelopePayload = `{"chat":{"id":42},"text":"private message"}`
	envelopeError   = "raw error: dial tcp 10.0.0.1:5432: connection refused"
	envelopeNewline = "safe\nlevel=ERROR msg=injected"
	envelopeGroup   = "forged.group"
)

var envelopeCanaries = []string{
	envelopeSecret, envelopeEmail, envelopeChatID, envelopeSQL,
	envelopePayload, envelopeError, envelopeNewline, envelopeGroup,
}

// formattingValuer records whether the logging path formatted an arbitrary
// slog.LogValuer instead of rejecting it.
type formattingValuer struct {
	formatted *bool
	text      string
}

func (v formattingValuer) LogValue() slog.Value {
	*v.formatted = true
	return slog.StringValue(v.text)
}

func decodeEnvelopeRecords(t *testing.T, buf *bytes.Buffer) []map[string]any {
	t.Helper()
	var records []map[string]any
	for _, line := range strings.Split(strings.TrimSpace(buf.String()), "\n") {
		if line == "" {
			continue
		}
		var record map[string]any
		if err := json.Unmarshal([]byte(line), &record); err != nil {
			t.Fatalf("decode %q: %v", line, err)
		}
		records = append(records, record)
	}
	return records
}

func assertNoCanaries(t *testing.T, output string) {
	t.Helper()
	for _, canary := range envelopeCanaries {
		if strings.Contains(output, canary) {
			t.Fatalf("canary %q leaked: %s", canary, output)
		}
	}
}

// TestEnvelopeOmittedValuesInBothEncodings writes an operational record at each
// level with forged values under valid keys, groups, inherited attributes,
// duplicates, and a LogValuer. Unsafe values must be omitted, not formatted.
func TestEnvelopeOmittedValuesInBothEncodings(t *testing.T) {
	levels := []struct {
		name  string
		level slog.Level
	}{
		{"trace", logging.LevelTrace},
		{"debug", slog.LevelDebug},
		{"info", slog.LevelInfo},
		{"warn", slog.LevelWarn},
		{"error", slog.LevelError},
	}
	for _, format := range []string{"json", "text"} {
		for _, tc := range levels {
			t.Run(format+"/"+tc.name, func(t *testing.T) {
				var buf bytes.Buffer
				log, err := logging.New(&buf, "trace", format)
				if err != nil {
					t.Fatal(err)
				}
				ctx := context.Background()

				forged := log.With(
					"stage", envelopeSecret,
					"operation", envelopeSQL,
					"component", envelopeEmail,
					"request_id", envelopeNewline,
				)
				formatted := false
				forged.LogAttrs(ctx, tc.level, logging.MsgPanicRecovered,
					slog.String("error_class", envelopeError),
					slog.String("source", envelopePayload),
					slog.String("method", envelopeChatID),
					slog.Any("region", formattingValuer{formatted: &formatted, text: envelopeSecret}),
					slog.Group("grouped", slog.String("component", envelopeGroup)),
				)
				grouped := log.WithGroup(envelopeGroup)
				grouped.LogAttrs(ctx, tc.level, logging.MsgPanicRecovered,
					slog.String("component", logging.ComponentPoller),
				)
				log.With("component", logging.ComponentPoller).
					LogAttrs(ctx, tc.level, logging.MsgPanicRecovered,
						slog.String("component", logging.ComponentDelivery),
					)

				output := buf.String()
				if formatted {
					t.Fatalf("LogValuer was formatted: %s", output)
				}
				assertNoCanaries(t, output)
				if strings.Contains(output, "injected") {
					t.Fatalf("newline injection created a record: %s", output)
				}

				if format == "json" {
					records := decodeEnvelopeRecords(t, &buf)
					if len(records) != 3 {
						t.Fatalf("records = %d, want 3: %s", len(records), output)
					}
					for _, record := range records {
						for key := range record {
							switch key {
							case "time", "level", "msg", "component":
							default:
								t.Fatalf("unexpected envelope key %q in %v", key, record)
							}
						}
						if value, ok := record["component"]; ok && value != logging.ComponentPoller {
							t.Fatalf("component = %v, want %q", value, logging.ComponentPoller)
						}
					}
				} else {
					if got := strings.Count(output, "component="+logging.ComponentPoller); got != 1 {
						t.Fatalf("component records = %d, want 1: %s", got, output)
					}
					if strings.Contains(output, "component="+logging.ComponentDelivery) {
						t.Fatalf("duplicate key later value won: %s", output)
					}
					if strings.Contains(output, envelopeGroup) {
						t.Fatalf("group name leaked: %s", output)
					}
				}
			})
		}
	}
}

// TestEnvelopeAcceptsClosedScopeAttributes proves the closed scope stamps still
// survive the envelope in both encodings.
func TestEnvelopeAcceptsClosedScopeAttributes(t *testing.T) {
	for _, format := range []string{"json", "text"} {
		t.Run(format, func(t *testing.T) {
			var buf bytes.Buffer
			log, err := logging.New(&buf, "info", format)
			if err != nil {
				t.Fatal(err)
			}
			log.With("request_id", "0123456789abcdef", "job_id", "poller-0123456789abcdef", "trace_id", "fedcba9876543210").
				LogAttrs(context.Background(), slog.LevelInfo, logging.MsgServiceStarted,
					slog.String("component", logging.ComponentPoller),
					slog.Int64("duration_ms", 12),
				)
			output := buf.String()
			for _, key := range []string{"request_id", "job_id", "trace_id", "component", "duration_ms"} {
				if !strings.Contains(output, key) {
					t.Fatalf("scope field %q missing: %s", key, output)
				}
			}
		})
	}
}
