package source_test

import (
	"bytes"
	"context"
	"log/slog"
	"strings"
	"testing"

	"energy-mk/internal/apperr"
	"energy-mk/internal/logging"
	"energy-mk/internal/source"
)

// sourceCapture is one raw log sink for an explicit level and encoding.
type sourceCapture struct {
	buf bytes.Buffer
	log *slog.Logger
}

func newEncodedSourceCapture(t *testing.T, level, format string) *sourceCapture {
	t.Helper()
	capture := &sourceCapture{}
	log, err := logging.New(&capture.buf, level, format)
	if err != nil {
		t.Fatalf("new logger %s/%s: %v", level, format, err)
	}
	capture.log = log
	return capture
}

func (c *sourceCapture) text() string { return c.buf.String() }

func (c *sourceCapture) count(needle string) int { return strings.Count(c.text(), needle) }

// assertOneOfBothEntries checks that a message appears exactly once in both
// encodings. JSON and text carry the same records, so the count must match.
func assertOneEncodedRecord(t *testing.T, text, format, message string) {
	t.Helper()
	needle := `msg="` + message + `"`
	if format == "json" {
		needle = `"msg":"` + message + `"`
	}
	if got := strings.Count(text, needle); got != 1 {
		t.Fatalf("%s %q records = %d, want exactly 1: %s", format, message, got, text)
	}
}

func TestSharedRequestFailureIsOneRecordInBothEncodings(t *testing.T) {
	for _, format := range []string{"json", "text"} {
		t.Run(format, func(t *testing.T) {
			capture := newEncodedSourceCapture(t, "debug", format)
			fake := &loggingOperatorSource{err: apperr.ErrSourceUnavailable}
			selection := loggingSelection(t, capture.log, fake)
			if _, err := selection.Fetch(context.Background()); err == nil {
				t.Fatal("expected the shared failure")
			}
			out := capture.text()
			assertOneEncodedRecord(t, out, format, logging.MsgOutboundRequestFailed)
			if strings.Contains(out, logging.MsgSourceOperatorFailed) {
				t.Fatalf("%s repeated the shared failure per operator: %s", format, out)
			}
			if !strings.Contains(out, "source=fake") && !strings.Contains(out, `"source":"fake"`) {
				t.Fatalf("%s omitted the source identity: %s", format, out)
			}
			if !strings.Contains(out, "region=mykolaiv") && !strings.Contains(out, `"region":"mykolaiv"`) {
				t.Fatalf("%s omitted the region identity: %s", format, out)
			}
		})
	}
}

func TestIndependentOperatorErrorsAreOneRecordEachInBothEncodings(t *testing.T) {
	for _, format := range []string{"json", "text"} {
		t.Run(format, func(t *testing.T) {
			capture := newEncodedSourceCapture(t, "debug", format)
			fake := &loggingOperatorSource{fetches: []source.OperatorFetch{
				{Operator: "dnem", Err: apperr.ErrPayloadIncompatible},
				{Operator: "tsek", Err: apperr.ErrRegionUnsupported},
				{Operator: "good", Payload: source.RawPayload{Body: []byte("ok")}},
			}}
			selection := loggingSelection(t, capture.log, fake)
			if _, err := selection.Fetch(context.Background()); err != nil {
				t.Fatalf("shared request must succeed: %v", err)
			}
			out := capture.text()
			if got := strings.Count(out, `source operator failed`); got != 2 {
				t.Fatalf("%s operator records = %d, want one per failed operator: %s", format, got, out)
			}
			if !strings.Contains(out, "operator=dnem") && !strings.Contains(out, `"operator":"dnem"`) {
				t.Fatalf("%s omitted the first failed operator: %s", format, out)
			}
			if !strings.Contains(out, "operator=tsek") && !strings.Contains(out, `"operator":"tsek"`) {
				t.Fatalf("%s omitted the second failed operator: %s", format, out)
			}
			if strings.Contains(out, logging.MsgOutboundRequestFailed) {
				t.Fatalf("%s attributed a per-operator rejection to the shared request: %s", format, out)
			}
		})
	}
}

func TestCallerCancellationIsQuietInBothEncodings(t *testing.T) {
	for _, format := range []string{"json", "text"} {
		t.Run(format, func(t *testing.T) {
			capture := newEncodedSourceCapture(t, "debug", format)
			fake := &loggingOperatorSource{err: context.Canceled}
			selection := loggingSelection(t, capture.log, fake)
			ctx, cancel := context.WithCancel(context.Background())
			cancel()
			if _, err := selection.Fetch(ctx); err == nil {
				t.Fatal("expected the cancellation")
			}
			if out := capture.text(); out != "" {
				t.Fatalf("%s logged expected shutdown as a failure: %s", format, out)
			}
		})
	}
}
