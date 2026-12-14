package logging_test

import (
	"bytes"
	"encoding/json"
	"log/slog"
	"strings"
	"testing"

	"energy-mk/internal/logging"
)

// TestNewSupportsTraceAndBothEncodings pins the shared factory contract: the
// five accepted levels and the two standard encodings, with only the built-in
// level value relabelled for TRACE.
func TestNewSupportsTraceAndBothEncodings(t *testing.T) {
	levels := []struct {
		name  string
		level string
		want  slog.Level
		label string
	}{
		{"trace", "trace", logging.LevelTrace, "TRACE"},
		{"debug", "debug", slog.LevelDebug, "DEBUG"},
		{"info", "info", slog.LevelInfo, "INFO"},
		{"warn", "warn", slog.LevelWarn, "WARN"},
		{"error", "error", slog.LevelError, "ERROR"},
	}
	for _, encoding := range []string{"json", "text"} {
		for _, tc := range levels {
			t.Run(encoding+"/"+tc.name, func(t *testing.T) {
				var buf bytes.Buffer
				log, err := logging.New(&buf, tc.level, encoding)
				if err != nil {
					t.Fatalf("New(%q, %q): %v", tc.level, encoding, err)
				}
				log.Log(t.Context(), tc.want, "contract probe")

				if tc.want > slog.LevelDebug {
					// Levels above TRACE emit at their own threshold too.
				}
				if !strings.Contains(buf.String(), tc.label) {
					t.Fatalf("%s output lacks %s label: %q", encoding, tc.label, buf.String())
				}
				if encoding == "json" {
					var entry map[string]any
					if err := json.Unmarshal(bytes.TrimSpace(buf.Bytes()), &entry); err != nil {
						t.Fatalf("json decode: %v (%q)", err, buf.String())
					}
					if entry["level"] != tc.label || entry["msg"] != "contract probe" {
						t.Fatalf("entry = %v", entry)
					}
					if _, ok := entry["time"]; !ok {
						t.Fatalf("entry lacks time: %v", entry)
					}
				}
			})
		}
	}
}

func TestNewTrimsAndLowercasesSettings(t *testing.T) {
	var buf bytes.Buffer
	log, err := logging.New(&buf, "  DeBuG  ", " TEXT ")
	if err != nil {
		t.Fatalf("New with unnormalized settings: %v", err)
	}
	log.Debug("lowered")
	if !strings.Contains(buf.String(), "level=DEBUG") {
		t.Fatalf("text output = %q", buf.String())
	}
}

func TestNewRejectsUnsupportedFormat(t *testing.T) {
	for _, format := range []string{"yaml", "JSON Lines", "console"} {
		if _, err := logging.New(&bytes.Buffer{}, "info", format); err == nil {
			t.Fatalf("format %q accepted", format)
		}
	}
}
