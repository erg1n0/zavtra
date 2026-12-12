package offenergy

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"net/http/httptrace"
	"strings"
	"sync"
	"syscall"
	"testing"

	"energy-mk/internal/apperr"
	"energy-mk/internal/logging"
	"energy-mk/internal/source"
)

type captureBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *captureBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func newCapture(t *testing.T) (*slog.Logger, *captureBuffer) {
	t.Helper()
	buffer := &captureBuffer{}
	log, err := logging.New(buffer, "debug")
	if err != nil {
		t.Fatalf("new logger: %v", err)
	}
	return log, buffer
}

func (b *captureBuffer) entries(t *testing.T) []map[string]any {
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

type opRoundTripper func(*http.Request) (*http.Response, error)

func (f opRoundTripper) RoundTrip(request *http.Request) (*http.Response, error) {
	return f(request)
}

type brokenBody struct {
	prefix []byte
	err    error
}

func (b *brokenBody) Read(p []byte) (int, error) {
	if len(b.prefix) > 0 {
		n := copy(p, b.prefix)
		b.prefix = b.prefix[n:]
		return n, nil
	}
	return 0, b.err
}

func (b *brokenBody) Close() error { return nil }

func TestAttemptBuildFailureRecordsOnce(t *testing.T) {
	log, capture := newCapture(t)
	client, err := NewClient("https://off.example.invalid", WithLogger(log))
	if err != nil {
		t.Fatalf("new client: %v", err)
	}
	client.baseURL = "http://example.com/%zz"

	_, _, err = client.attempt(context.Background(), PathGAVQueues)
	if !errors.Is(err, apperr.ErrSourceUnavailable) {
		t.Fatalf("error = %v, want source unavailable", err)
	}
	entries := capture.entries(t)
	if len(entries) != 1 {
		t.Fatalf("records = %d, want 1", len(entries))
	}
	entry := entries[0]
	if entry["stage"] != "build" || entry["level"] != "ERROR" || entry["method"] != http.MethodGet {
		t.Fatalf("entry = %v", entry)
	}
	if _, ok := entry["status"]; ok {
		t.Fatalf("build failure must omit status: %v", entry)
	}
	if _, ok := entry["duration_ms"]; !ok {
		t.Fatalf("missing duration: %v", entry)
	}
}

func TestAttemptTransportFailureOmitsStatusAndClassifiesIO(t *testing.T) {
	log, capture := newCapture(t)
	client, err := NewClient("https://off.example.invalid",
		WithLogger(log),
		WithHTTPClient(&http.Client{Transport: opRoundTripper(func(*http.Request) (*http.Response, error) {
			return nil, &net.OpError{Op: "read", Net: "tcp", Err: syscall.ECONNRESET}
		})}),
	)
	if err != nil {
		t.Fatalf("new client: %v", err)
	}
	_, retry, _ := client.attempt(context.Background(), PathGAVQueues)
	if !retry {
		t.Fatal("transport failure must stay retryable")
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
	if entry["io_reason"] != "reset" || entry["io_operation"] != "read" {
		t.Fatalf("io fields = %v", entry)
	}
	if entry["error_class"] != "read_write" {
		t.Fatalf("class = %v", entry["error_class"])
	}
}

func TestAttemptStatusFailureRecordsObservedStatus(t *testing.T) {
	log, capture := newCapture(t)
	client, err := NewClient("https://off.example.invalid",
		WithLogger(log),
		WithHTTPClient(&http.Client{Transport: opRoundTripper(func(*http.Request) (*http.Response, error) {
			return &http.Response{StatusCode: http.StatusServiceUnavailable, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(""))}, nil
		})}),
	)
	if err != nil {
		t.Fatalf("new client: %v", err)
	}
	_, retry, _ := client.attempt(context.Background(), PathGAVQueues)
	if !retry {
		t.Fatal("5xx must stay retryable")
	}
	entries := capture.entries(t)
	if len(entries) != 1 {
		t.Fatalf("records = %d, want 1", len(entries))
	}
	entry := entries[0]
	if entry["stage"] != "status" || entry["status"] != float64(http.StatusServiceUnavailable) {
		t.Fatalf("entry = %v", entry)
	}
	if entry["error_class"] != "source_unavailable" {
		t.Fatalf("class = %v", entry["error_class"])
	}
}

func TestAttemptBodyReadFailureRecordsMidBodyError(t *testing.T) {
	log, capture := newCapture(t)
	client, err := NewClient("https://off.example.invalid",
		WithLogger(log),
		WithHTTPClient(&http.Client{Transport: opRoundTripper(func(*http.Request) (*http.Response, error) {
			return &http.Response{StatusCode: http.StatusOK, Header: make(http.Header), Body: &brokenBody{prefix: []byte("{"), err: io.ErrUnexpectedEOF}}, nil
		})}),
	)
	if err != nil {
		t.Fatalf("new client: %v", err)
	}
	_, retry, _ := client.attempt(context.Background(), PathGAVQueues)
	if retry {
		t.Fatal("a body read failure is final")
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
	if _, ok := entry["io_reason"]; ok {
		t.Fatalf("body read failure must not claim a transport I/O cause: %v", entry)
	}
}

func TestAttemptSuccessIsQuiet(t *testing.T) {
	log, capture := newCapture(t)
	client, err := NewClient("https://off.example.invalid",
		WithLogger(log),
		WithHTTPClient(&http.Client{Transport: opRoundTripper(func(*http.Request) (*http.Response, error) {
			return &http.Response{StatusCode: http.StatusOK, Header: make(http.Header), Body: io.NopCloser(strings.NewReader("{}"))}, nil
		})}),
	)
	if err != nil {
		t.Fatalf("new client: %v", err)
	}
	if _, _, err := client.attempt(context.Background(), PathGAVQueues); err != nil {
		t.Fatalf("attempt: %v", err)
	}
	if entries := capture.entries(t); len(entries) != 0 {
		t.Fatalf("success must emit nothing: %v", entries)
	}
}

func TestAttemptRecordsObservedConnectionReuse(t *testing.T) {
	log, capture := newCapture(t)
	client, err := NewClient("https://off.example.invalid",
		WithLogger(log),
		WithHTTPClient(&http.Client{Transport: opRoundTripper(func(request *http.Request) (*http.Response, error) {
			if trace := httptrace.ContextClientTrace(request.Context()); trace != nil && trace.GotConn != nil {
				trace.GotConn(httptrace.GotConnInfo{Reused: true})
			}
			return nil, &net.OpError{Op: "write", Net: "tcp", Err: syscall.EPIPE}
		})}),
	)
	if err != nil {
		t.Fatalf("new client: %v", err)
	}
	if _, _, err := client.attempt(context.Background(), PathGAVQueues); err == nil {
		t.Fatal("expected a transport failure")
	}
	entries := capture.entries(t)
	if len(entries) != 1 {
		t.Fatalf("records = %d, want 1", len(entries))
	}
	entry := entries[0]
	if entry["connection_reused"] != true {
		t.Fatalf("observed reuse missing: %v", entry)
	}
	if entry["io_reason"] != "pipe" || entry["io_operation"] != "write" {
		t.Fatalf("io fields = %v", entry)
	}
}

func TestConcurrentFailingRequestsStayDistinct(t *testing.T) {
	log, capture := newCapture(t)
	statuses := map[string]int{
		PathGPVQueues:  http.StatusBadRequest,
		PathTimeSeries: http.StatusUnauthorized,
		PathActiveDays: http.StatusForbidden,
		PathGAVQueues:  http.StatusNotFound,
		PathSGAVQueues: http.StatusMethodNotAllowed,
	}
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		status, ok := statuses[request.URL.Path]
		if !ok {
			status = http.StatusInternalServerError
		}
		writer.WriteHeader(status)
	}))
	defer server.Close()

	client, err := NewClient(server.URL, WithLogger(log), WithRetryDelay(0))
	if err != nil {
		t.Fatalf("new client: %v", err)
	}
	if _, err := client.Fetch(context.Background(), source.FetchRequest{Region: Region, Kind: source.CapabilitySchedules}); err != nil {
		t.Fatalf("fetch: %v", err)
	}
	entries := capture.entries(t)
	if len(entries) != len(statuses) {
		t.Fatalf("records = %d, want %d", len(entries), len(statuses))
	}
	seen := make(map[float64]bool, len(entries))
	for _, entry := range entries {
		if entry["method"] != http.MethodGet || entry["stage"] != "status" {
			t.Fatalf("entry = %v", entry)
		}
		status, ok := entry["status"].(float64)
		if !ok || !statusesContains(statuses, int(status)) {
			t.Fatalf("unexpected per-attempt status: %v", entry)
		}
		if _, ok := entry["duration_ms"]; !ok {
			t.Fatalf("missing per-attempt duration: %v", entry)
		}
		if _, ok := entry["io_reason"]; ok {
			t.Fatalf("status failure must not claim an I/O cause: %v", entry)
		}
		seen[status] = true
	}
	if len(seen) != len(statuses) {
		t.Fatalf("statuses = %v, want %d distinct values", seen, len(statuses))
	}
}

func TestConcurrentTransportAttemptsKeepDistinctIOAndReuse(t *testing.T) {
	log, capture := newCapture(t)
	causes := map[string]error{
		PathGPVQueues:  &net.OpError{Op: "read", Net: "tcp", Err: syscall.ECONNRESET},
		PathTimeSeries: &net.OpError{Op: "write", Net: "tcp", Err: syscall.EPIPE},
		PathActiveDays: io.EOF,
		PathGAVQueues:  io.ErrUnexpectedEOF,
		PathSGAVQueues: errors.New("boom"),
	}
	client, err := NewClient("https://off.example.invalid",
		WithLogger(log),
		WithHTTPClient(&http.Client{Transport: opRoundTripper(func(request *http.Request) (*http.Response, error) {
			if trace := httptrace.ContextClientTrace(request.Context()); trace != nil && trace.GotConn != nil {
				trace.GotConn(httptrace.GotConnInfo{Reused: true})
			}
			if cause, ok := causes[request.URL.Path]; ok {
				return nil, cause
			}
			return nil, errors.New("unexpected path")
		})}),
	)
	if err != nil {
		t.Fatalf("new client: %v", err)
	}

	var wait sync.WaitGroup
	for path := range causes {
		wait.Add(1)
		go func(path string) {
			defer wait.Done()
			_, _, _ = client.attempt(context.Background(), path)
		}(path)
	}
	wait.Wait()

	entries := capture.entries(t)
	if len(entries) != len(causes) {
		t.Fatalf("records = %d, want %d", len(entries), len(causes))
	}
	reasons := make(map[any]bool, len(entries))
	for _, entry := range entries {
		if entry["method"] != http.MethodGet || entry["stage"] != "transport" {
			t.Fatalf("entry = %v", entry)
		}
		if _, ok := entry["status"]; ok {
			t.Fatalf("transport failure must omit status: %v", entry)
		}
		if entry["connection_reused"] != true {
			t.Fatalf("observed reuse missing: %v", entry)
		}
		if _, ok := entry["duration_ms"]; !ok {
			t.Fatalf("missing per-attempt duration: %v", entry)
		}
		reasons[entry["io_reason"]] = true
	}
	if len(reasons) != len(causes) {
		t.Fatalf("io reasons = %v, want %d distinct values", reasons, len(causes))
	}
}

func statusesContains(statuses map[string]int, candidate int) bool {
	for _, status := range statuses {
		if status == candidate {
			return true
		}
	}
	return false
}

type opCancelBody struct{ cancel context.CancelFunc }

func (b *opCancelBody) Read([]byte) (int, error) {
	b.cancel()
	return 0, context.Canceled
}

func (b *opCancelBody) Close() error { return nil }

// TestAttemptCanceledCallerIsQuiet proves a normal shutdown writes no attempt
// record while keeping the wrapped error and retry decision.
func TestAttemptCanceledCallerIsQuiet(t *testing.T) {
	assertQuiet := func(t *testing.T, retry bool, err error, capture *captureBuffer) {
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
		log, capture := newCapture(t)
		client, err := NewClient("https://off.example.invalid",
			WithLogger(log),
			WithHTTPClient(&http.Client{Transport: opRoundTripper(func(*http.Request) (*http.Response, error) {
				return nil, context.Canceled
			})}),
		)
		if err != nil {
			t.Fatalf("new client: %v", err)
		}
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		_, retry, fetchErr := client.attempt(ctx, PathGPVQueues)
		assertQuiet(t, retry, fetchErr, capture)
	})
	t.Run("body read", func(t *testing.T) {
		log, capture := newCapture(t)
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		client, err := NewClient("https://off.example.invalid",
			WithLogger(log),
			WithHTTPClient(&http.Client{Transport: opRoundTripper(func(*http.Request) (*http.Response, error) {
				return &http.Response{StatusCode: http.StatusOK, Header: make(http.Header), Body: &opCancelBody{cancel: cancel}}, nil
			})}),
		)
		if err != nil {
			t.Fatalf("new client: %v", err)
		}
		_, retry, fetchErr := client.attempt(ctx, PathGPVQueues)
		assertQuiet(t, retry, fetchErr, capture)
	})
}
