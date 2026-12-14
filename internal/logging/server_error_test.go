package logging_test

import (
	"bytes"
	"context"
	"log/slog"
	"strings"
	"testing"

	"energy-mk/internal/logging"
)

func TestHTTPServerErrorLogEmitsOneBoundedRecord(t *testing.T) {
	const raw = "http: TLS handshake error from 203.0.113.7:54321: SECRET-TOKEN \\n"
	var buf bytes.Buffer
	log, err := logging.New(&buf, "debug")
	if err != nil {
		t.Fatal(err)
	}
	serverLog := logging.HTTPServerErrorLog(log)

	if written, err := serverLog.Writer().Write([]byte(raw)); err != nil {
		t.Fatalf("Write returned error: %v", err)
	} else if written != len(raw) {
		t.Fatalf("Write = %d, want %d", written, len(raw))
	}

	entries := decode(t, &buf, 1)
	entry := entries[0]
	if entry["level"] != "DEBUG" || entry["msg"] != logging.MsgHTTPServerError {
		t.Fatalf("entry = %v", entry)
	}
	if entry["component"] != "http" || entry["stage"] != "serve" || entry["error_class"] != "internal" {
		t.Fatalf("entry fields = %v", entry)
	}
	output := buf.String()
	for _, leaked := range []string{"TLS handshake", "203.0.113.7", "SECRET-TOKEN", "\\n"} {
		if strings.Contains(output, leaked) {
			t.Fatalf("raw server text %q forwarded: %s", leaked, output)
		}
	}
}

type panickingHandler struct{}

func (panickingHandler) Enabled(context.Context, slog.Level) bool  { panic("enabled") }
func (panickingHandler) Handle(context.Context, slog.Record) error { panic("handle") }
func (p panickingHandler) WithAttrs([]slog.Attr) slog.Handler      { return p }
func (p panickingHandler) WithGroup(string) slog.Handler           { return p }

func TestHTTPServerErrorLogIgnoresBrokenSink(t *testing.T) {
	// A panicking handler is isolated: the standard logger still accepts the
	// write and reports no error, and no application panic escapes.
	log := slog.New(logging.IsolateHandler(panickingHandler{}))
	serverLog := logging.HTTPServerErrorLog(log)
	if _, err := serverLog.Writer().Write([]byte("superfluous response.WriteHeader call")); err != nil {
		t.Fatalf("Write returned error: %v", err)
	}
}
