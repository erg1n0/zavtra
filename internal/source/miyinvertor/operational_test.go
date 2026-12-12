package miyinvertor

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"strings"
	"sync"
	"syscall"
	"testing"

	"energy-mk/internal/apperr"
	"energy-mk/internal/logging"
)

type miCapture struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *miCapture) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func newMiCapture(t *testing.T) (*slog.Logger, *miCapture) {
	t.Helper()
	buffer := &miCapture{}
	log, err := logging.New(buffer, "debug")
	if err != nil {
		t.Fatalf("new logger: %v", err)
	}
	return log, buffer
}

func (b *miCapture) entries(t *testing.T) []map[string]any {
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

type miBrokenBody struct {
	prefix []byte
	err    error
}

func (b *miBrokenBody) Read(p []byte) (int, error) {
	if len(b.prefix) > 0 {
		n := copy(p, b.prefix)
		b.prefix = b.prefix[n:]
		return n, nil
	}
	return 0, b.err
}

func (b *miBrokenBody) Close() error { return nil }

func miTestScope(t *testing.T) OperatorScope {
	t.Helper()
	scope, err := ScopeForPage(PageMykolaiv)
	if err != nil {
		t.Fatalf("scope: %v", err)
	}
	return scope
}

func TestAttemptBuildFailureRecordsOnce(t *testing.T) {
	log, capture := newMiCapture(t)
	client := newTestClient(t, "https://miyinvertor.example.invalid", WithLogger(log))
	scope := miTestScope(t)

	_, err, retry := client.attempt(context.Background(), "http://example.com/%zz", scope)
	if err == nil || retry {
		t.Fatalf("err = %v retry = %v, want a terminal build failure", err, retry)
	}
	entries := capture.entries(t)
	if len(entries) != 1 {
		t.Fatalf("records = %d, want 1", len(entries))
	}
	entry := entries[0]
	if entry["stage"] != "build" || entry["level"] != "ERROR" || entry["method"] != http.MethodGet {
		t.Fatalf("entry = %v", entry)
	}
	if entry["source"] != string(SourceID) || entry["operator"] != string(scope.Operator) {
		t.Fatalf("identity = %v", entry)
	}
	if _, ok := entry["status"]; ok {
		t.Fatalf("build failure must omit status: %v", entry)
	}
}

func TestAttemptTransportFailureOmitsStatusAndClassifiesIO(t *testing.T) {
	log, capture := newMiCapture(t)
	client := newTestClient(t, "https://miyinvertor.example.invalid",
		WithLogger(log),
		WithHTTPClient(&http.Client{Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
			return nil, &net.OpError{Op: "read", Net: "tcp", Err: syscall.ECONNRESET}
		})}),
	)
	scope := miTestScope(t)
	_, err, retry := client.attempt(context.Background(), "https://miyinvertor.example.invalid/grafik/mykolaiv", scope)
	if err == nil || !retry {
		t.Fatalf("err = %v retry = %v, want retryable transport failure", err, retry)
	}
	if !errors.Is(err, apperr.ErrSourceUnavailable) {
		t.Fatalf("error identity changed: %v", err)
	}
	entries := capture.entries(t)
	if len(entries) != 1 {
		t.Fatalf("records = %d, want 1", len(entries))
	}
	entry := entries[0]
	if entry["stage"] != "transport" || entry["level"] != "WARN" {
		t.Fatalf("entry = %v", entry)
	}
	if _, ok := entry["status"]; ok {
		t.Fatalf("transport failure must omit status: %v", entry)
	}
	if entry["io_reason"] != "reset" || entry["io_operation"] != "read" || entry["error_class"] != "read_write" {
		t.Fatalf("io fields = %v", entry)
	}
}

func TestAttemptStatusFailureRecordsObservedStatus(t *testing.T) {
	log, capture := newMiCapture(t)
	client := newTestClient(t, "https://miyinvertor.example.invalid",
		WithLogger(log),
		WithHTTPClient(&http.Client{Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
			return &http.Response{StatusCode: http.StatusBadGateway, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(""))}, nil
		})}),
	)
	scope := miTestScope(t)
	_, _, retry := client.attempt(context.Background(), "https://miyinvertor.example.invalid/grafik/mykolaiv", scope)
	if !retry {
		t.Fatal("5xx must stay retryable")
	}
	entries := capture.entries(t)
	if len(entries) != 1 {
		t.Fatalf("records = %d, want 1", len(entries))
	}
	entry := entries[0]
	if entry["stage"] != "status" || entry["status"] != float64(http.StatusBadGateway) {
		t.Fatalf("entry = %v", entry)
	}
}

func TestAttemptBodyReadFailureRecordsMidBodyError(t *testing.T) {
	log, capture := newMiCapture(t)
	client := newTestClient(t, "https://miyinvertor.example.invalid",
		WithLogger(log),
		WithHTTPClient(&http.Client{Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
			return &http.Response{StatusCode: http.StatusOK, Header: make(http.Header), Body: &miBrokenBody{prefix: []byte("<html>"), err: io.ErrUnexpectedEOF}}, nil
		})}),
	)
	scope := miTestScope(t)
	_, _, retry := client.attempt(context.Background(), "https://miyinvertor.example.invalid/grafik/mykolaiv", scope)
	if !retry {
		t.Fatal("a body read failure remains retryable for this client")
	}
	entries := capture.entries(t)
	if len(entries) != 1 {
		t.Fatalf("records = %d, want 1", len(entries))
	}
	entry := entries[0]
	if entry["stage"] != "read" || entry["status"] != float64(http.StatusOK) {
		t.Fatalf("entry = %v", entry)
	}
	if entry["error_class"] != "read_write" {
		t.Fatalf("class = %v", entry["error_class"])
	}
}

func TestAttemptSuccessIsQuiet(t *testing.T) {
	log, capture := newMiCapture(t)
	client := newTestClient(t, "https://miyinvertor.example.invalid",
		WithLogger(log),
		WithHTTPClient(&http.Client{Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
			return &http.Response{StatusCode: http.StatusOK, Header: make(http.Header), Body: io.NopCloser(strings.NewReader("<html></html>"))}, nil
		})}),
	)
	scope := miTestScope(t)
	if _, err, _ := client.attempt(context.Background(), "https://miyinvertor.example.invalid/grafik/mykolaiv", scope); err != nil {
		t.Fatalf("attempt: %v", err)
	}
	if entries := capture.entries(t); len(entries) != 0 {
		t.Fatalf("success must emit nothing: %v", entries)
	}
}

type miCancelBody struct{ cancel context.CancelFunc }

func (b *miCancelBody) Read([]byte) (int, error) {
	b.cancel()
	return 0, context.Canceled
}

func (b *miCancelBody) Close() error { return nil }

// TestAttemptCanceledCallerIsQuiet proves a normal shutdown writes no attempt
// record while keeping the wrapped error and retry decision.
func TestAttemptCanceledCallerIsQuiet(t *testing.T) {
	scope := miTestScope(t)
	endpoint := "https://miyinvertor.example.invalid/grafik/mykolaiv"
	assertQuiet := func(t *testing.T, err error, retry bool, capture *miCapture) {
		t.Helper()
		if err == nil || retry {
			t.Fatalf("err = %v retry = %v, want a terminal cancellation", err, retry)
		}
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("error identity changed: %v", err)
		}
		if entries := capture.entries(t); len(entries) != 0 {
			t.Fatalf("cancellation emitted %d records: %v", len(entries), entries)
		}
	}
	t.Run("transport", func(t *testing.T) {
		log, capture := newMiCapture(t)
		client := newTestClient(t, "https://miyinvertor.example.invalid",
			WithLogger(log),
			WithHTTPClient(&http.Client{Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
				return nil, context.Canceled
			})}),
		)
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		_, err, retry := client.attempt(ctx, endpoint, scope)
		assertQuiet(t, err, retry, capture)
	})
	t.Run("body read", func(t *testing.T) {
		log, capture := newMiCapture(t)
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		client := newTestClient(t, "https://miyinvertor.example.invalid",
			WithLogger(log),
			WithHTTPClient(&http.Client{Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
				return &http.Response{StatusCode: http.StatusOK, Header: make(http.Header), Body: &miCancelBody{cancel: cancel}}, nil
			})}),
		)
		_, err, retry := client.attempt(ctx, endpoint, scope)
		assertQuiet(t, err, retry, capture)
	})
}
