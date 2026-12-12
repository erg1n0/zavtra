package source_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http/httptrace"
	"strings"
	"sync"
	"syscall"
	"testing"

	"energy-mk/internal/apperr"
	"energy-mk/internal/logging"
	"energy-mk/internal/schedule/model"
	"energy-mk/internal/source"
)

type opLogBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *opLogBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func newOpLogCapture(t *testing.T) (*slog.Logger, *opLogBuffer) {
	t.Helper()
	buffer := &opLogBuffer{}
	log, err := logging.New(buffer, "debug")
	if err != nil {
		t.Fatalf("new logger: %v", err)
	}
	return log, buffer
}

func (b *opLogBuffer) entries(t *testing.T) []map[string]any {
	t.Helper()
	b.mu.Lock()
	output := b.buf.String()
	b.mu.Unlock()
	var entries []map[string]any
	for _, line := range strings.Split(strings.TrimSpace(output), "\n") {
		if line == "" {
			continue
		}
		var entry map[string]any
		if err := json.Unmarshal([]byte(line), &entry); err != nil {
			t.Fatalf("decode log line %q: %v", line, err)
		}
		entries = append(entries, entry)
	}
	return entries
}

func TestTransportFailureClassificationIsBounded(t *testing.T) {
	cases := []struct {
		name      string
		err       error
		wantClass string
		wantOp    string
		wantCause string
	}{
		{"nil", nil, "other", "", "other"},
		{"reset", syscall.ECONNRESET, "read_write", "", "reset"},
		{"pipe", syscall.EPIPE, "read_write", "", "pipe"},
		{"eof", io.EOF, "read_write", "", "eof"},
		{"unexpected eof", io.ErrUnexpectedEOF, "read_write", "", "unexpected_eof"},
		{"wrapped read reset", fmt.Errorf("read: %w", &net.OpError{Op: "read", Err: syscall.ECONNRESET}), "read_write", "read", "reset"},
		{"op error write pipe", &net.OpError{Op: "write", Err: syscall.EPIPE}, "read_write", "write", "pipe"},
		{"dial refused", &net.OpError{Op: "dial", Err: syscall.ECONNREFUSED}, "connect", "other", "other"},
		{"unknown", errors.New("boom"), "other", "", "other"},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			log, capture := newOpLogCapture(t)
			source.EmitOutboundFailure(log, false, nil, "GET", "transport", 0, testCase.err)
			entries := capture.entries(t)
			if len(entries) != 1 {
				t.Fatalf("records = %d, want 1", len(entries))
			}
			entry := entries[0]
			if entry["error_class"] != testCase.wantClass {
				t.Fatalf("class = %v, want %s", entry["error_class"], testCase.wantClass)
			}
			if entry["io_reason"] != testCase.wantCause {
				t.Fatalf("io_reason = %v, want %s", entry["io_reason"], testCase.wantCause)
			}
			operation, hasOperation := entry["io_operation"]
			if testCase.wantOp == "" && hasOperation {
				t.Fatalf("io_operation = %v, want omitted", operation)
			}
			if testCase.wantOp != "" && operation != testCase.wantOp {
				t.Fatalf("io_operation = %v, want %s", operation, testCase.wantOp)
			}
			if _, ok := entry["status"]; ok {
				t.Fatalf("transport failure must omit status: %v", entry)
			}
		})
	}
}

func TestEmitOutboundFailureRecordsObservedReuseAndDuration(t *testing.T) {
	log, capture := newOpLogCapture(t)
	observation := source.NewAttemptObservation()
	observation.Trace().GotConn(httptrace.GotConnInfo{Reused: true})
	source.EmitOutboundFailure(log, true, observation, "GET", "transport", 0, io.EOF,
		logging.Source("ranok"), logging.Region("mykolaiv"))

	entries := capture.entries(t)
	if len(entries) != 1 {
		t.Fatalf("records = %d, want 1", len(entries))
	}
	entry := entries[0]
	if entry["level"] != "WARN" || entry["connection_reused"] != true {
		t.Fatalf("entry = %v", entry)
	}
	if _, ok := entry["duration_ms"]; !ok {
		t.Fatalf("missing duration: %v", entry)
	}
	if _, ok := entry["status"]; ok {
		t.Fatalf("status must be omitted: %v", entry)
	}
	if entry["source"] != "ranok" || entry["region"] != "mykolaiv" {
		t.Fatalf("identity = %v", entry)
	}
}

type loggingOperatorSource struct {
	fetches []source.OperatorFetch
	err     error
}

func (f *loggingOperatorSource) ID() model.SourceID { return "fake" }

func (f *loggingOperatorSource) Capabilities() []source.Capability {
	return []source.Capability{{Region: "mykolaiv", Kind: source.CapabilitySchedules}}
}

func (f *loggingOperatorSource) Fetch(context.Context, source.FetchRequest) ([]source.OperatorFetch, error) {
	return f.fetches, f.err
}

func loggingSelection(t *testing.T, log *slog.Logger, fake *loggingOperatorSource) source.OperatorSelection {
	t.Helper()
	registry, err := source.NewOperatorRegistry(fake)
	if err != nil {
		t.Fatalf("new registry: %v", err)
	}
	selection, ok := registry.WithLogger(log).Select("mykolaiv", source.CapabilitySchedules)
	if !ok {
		t.Fatal("mykolaiv schedules must be selected")
	}
	return selection
}

func TestSharedRequestFailureIsRecordedOnceWithoutPerOperatorFanout(t *testing.T) {
	log, capture := newOpLogCapture(t)
	selection := loggingSelection(t, log, &loggingOperatorSource{err: apperr.ErrSourceUnavailable})
	if _, err := selection.Fetch(context.Background()); err == nil {
		t.Fatal("expected the shared failure")
	}
	entries := capture.entries(t)
	if len(entries) != 1 {
		t.Fatalf("records = %d, want exactly one request record", len(entries))
	}
	entry := entries[0]
	if entry["msg"] != logging.MsgOutboundRequestFailed || entry["level"] != "WARN" {
		t.Fatalf("entry = %v", entry)
	}
	if entry["source"] != "fake" || entry["region"] != "mykolaiv" || entry["role"] != "primary" {
		t.Fatalf("identity = %v", entry)
	}
	if entry["error_class"] != "source_unavailable" {
		t.Fatalf("class = %v", entry["error_class"])
	}
	if _, ok := entry["operator"]; ok {
		t.Fatalf("a shared failure must not name an operator: %v", entry)
	}
}

func TestOperatorParseFailureIsRecordedOnceAfterSharedSuccess(t *testing.T) {
	log, capture := newOpLogCapture(t)
	selection := loggingSelection(t, log, &loggingOperatorSource{fetches: []source.OperatorFetch{
		{Operator: "good", Payload: source.RawPayload{Body: []byte("ok")}},
		{Operator: "bad", Err: apperr.ErrPayloadIncompatible},
	}})
	if _, err := selection.Fetch(context.Background()); err != nil {
		t.Fatalf("shared request must succeed: %v", err)
	}
	entries := capture.entries(t)
	if len(entries) != 1 {
		t.Fatalf("records = %d, want one operator record", len(entries))
	}
	entry := entries[0]
	if entry["msg"] != logging.MsgSourceOperatorFailed || entry["level"] != "WARN" {
		t.Fatalf("entry = %v", entry)
	}
	if entry["operator"] != "bad" || entry["stage"] != "parse" || entry["error_class"] != "payload_incompatible" {
		t.Fatalf("entry = %v", entry)
	}
	if _, ok := entry["status"]; ok {
		t.Fatalf("operator record must not claim request facts: %v", entry)
	}
}

func TestPerOperatorRequestFailureIsNotRepeated(t *testing.T) {
	log, capture := newOpLogCapture(t)
	selection := loggingSelection(t, log, &loggingOperatorSource{fetches: []source.OperatorFetch{
		{Operator: "first", Err: apperr.ErrSourceUnavailable},
		{Operator: "second", Err: apperr.ErrSourceUnavailable},
	}})
	if _, err := selection.Fetch(context.Background()); err != nil {
		t.Fatalf("fetch: %v", err)
	}
	if entries := capture.entries(t); len(entries) != 0 {
		t.Fatalf("request failures are owned by the exchange, records = %v", entries)
	}
}
