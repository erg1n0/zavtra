package ranok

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
	"strings"
	"sync"
	"syscall"
	"testing"

	"energy-mk/internal/apperr"
	"energy-mk/internal/logging"
)

type rkCapture struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *rkCapture) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func newRkCapture(t *testing.T) (*slog.Logger, *rkCapture) {
	t.Helper()
	buffer := &rkCapture{}
	log, err := logging.New(buffer, "debug")
	if err != nil {
		t.Fatalf("new logger: %v", err)
	}
	return log, buffer
}

func (b *rkCapture) entries(t *testing.T) []map[string]any {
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

type rkRoundTripper func(*http.Request) (*http.Response, error)

func (f rkRoundTripper) RoundTrip(request *http.Request) (*http.Response, error) {
	return f(request)
}

type rkBrokenBody struct {
	prefix []byte
	err    error
}

func (b *rkBrokenBody) Read(p []byte) (int, error) {
	if len(b.prefix) > 0 {
		n := copy(p, b.prefix)
		b.prefix = b.prefix[n:]
		return n, nil
	}
	return 0, b.err
}

func (b *rkBrokenBody) Close() error { return nil }

func newOperationalClient(t *testing.T, log *slog.Logger, transport http.RoundTripper) *Client {
	t.Helper()
	options := []Option{WithLogger(log), WithRetryDelay(0)}
	if transport != nil {
		options = append(options, WithHTTPClient(&http.Client{Transport: transport}))
	}
	client, err := NewClient("https://ranok.example.invalid", options...)
	if err != nil {
		t.Fatalf("new client: %v", err)
	}
	return client
}

func TestAttemptBuildFailureRecordsOnce(t *testing.T) {
	log, capture := newRkCapture(t)
	client := newOperationalClient(t, log, nil)
	if _, _, retry := client.attempt(context.Background(), "http://example.com/%zz", "mykolaiv", false); retry {
		t.Fatal("build failure must not be retryable")
	}
	entries := capture.entries(t)
	if len(entries) != 1 {
		t.Fatalf("records = %d, want 1", len(entries))
	}
	entry := entries[0]
	if entry["stage"] != "build" || entry["level"] != "ERROR" || entry["source"] != string(SourceID) {
		t.Fatalf("entry = %v", entry)
	}
	if _, ok := entry["status"]; ok {
		t.Fatalf("build failure must omit status: %v", entry)
	}
}

func TestAttemptTransportFailureClassifiesBeforeWrap(t *testing.T) {
	log, capture := newRkCapture(t)
	client := newOperationalClient(t, log, rkRoundTripper(func(*http.Request) (*http.Response, error) {
		return nil, &net.OpError{Op: "read", Net: "tcp", Err: syscall.ECONNRESET}
	}))
	_, err, retry := client.attempt(context.Background(), "https://ranok.example.invalid/svitlo/mykolaiv", "mykolaiv", false)
	if err == nil || !retry {
		t.Fatalf("err = %v retry = %v, want a retryable transport failure", err, retry)
	}
	if strings.Contains(err.Error(), "ECONNRESET") {
		t.Fatalf("returned error text changed: %v", err)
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
	log, capture := newRkCapture(t)
	client := newOperationalClient(t, log, rkRoundTripper(func(*http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: http.StatusBadGateway, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(""))}, nil
	}))
	if _, _, retry := client.attempt(context.Background(), "https://ranok.example.invalid/svitlo/mykolaiv", "mykolaiv", false); !retry {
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
	log, capture := newRkCapture(t)
	client := newOperationalClient(t, log, rkRoundTripper(func(*http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: http.StatusOK, Header: make(http.Header), Body: &rkBrokenBody{prefix: []byte("self.__next_f.push("), err: io.ErrUnexpectedEOF}}, nil
	}))
	if _, _, retry := client.attempt(context.Background(), "https://ranok.example.invalid/svitlo/mykolaiv", "mykolaiv", false); !retry {
		t.Fatal("body read failure is retryable for this client")
	}
	entries := capture.entries(t)
	if len(entries) != 1 {
		t.Fatalf("records = %d, want 1", len(entries))
	}
	entry := entries[0]
	if entry["stage"] != "read" || entry["status"] != float64(http.StatusOK) || entry["error_class"] != "read_write" {
		t.Fatalf("entry = %v", entry)
	}
}

func TestFetchDecodeFailureRecordsDecodeStage(t *testing.T) {
	log, capture := newRkCapture(t)
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
		_, _ = writer.Write([]byte("not a flight payload"))
	}))
	defer server.Close()
	client, err := NewClient(server.URL, WithLogger(log), WithRetryDelay(0))
	if err != nil {
		t.Fatalf("new client: %v", err)
	}
	if _, err := client.Fetch(context.Background(), "mykolaiv"); err == nil {
		t.Fatal("expected an incompatible payload error")
	}
	entries := capture.entries(t)
	if len(entries) != 1 {
		t.Fatalf("records = %d, want 1", len(entries))
	}
	entry := entries[0]
	if entry["stage"] != "decode" || entry["status"] != float64(http.StatusOK) {
		t.Fatalf("entry = %v", entry)
	}
	if entry["error_class"] != "payload_incompatible" {
		t.Fatalf("class = %v", entry["error_class"])
	}
}

func TestFetchSuccessIsQuiet(t *testing.T) {
	log, capture := newRkCapture(t)
	client := newOperationalClient(t, log, rkRoundTripper(func(*http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: http.StatusOK, Header: make(http.Header), Body: io.NopCloser(strings.NewReader("self.__next_f.push([1,\"{}\"])"))}, nil
	}))
	if _, err := client.Fetch(context.Background(), "mykolaiv"); err != nil {
		t.Fatalf("fetch: %v", err)
	}
	if entries := capture.entries(t); len(entries) != 0 {
		t.Fatalf("success must emit nothing: %v", entries)
	}
}

type rkCancelBody struct{ cancel context.CancelFunc }

func (b *rkCancelBody) Read([]byte) (int, error) {
	b.cancel()
	return 0, context.Canceled
}

func (b *rkCancelBody) Close() error { return nil }

// TestAttemptCanceledCallerIsQuiet proves a normal shutdown writes no attempt
// record while keeping the wrapped error and retry decision.
func TestAttemptCanceledCallerIsQuiet(t *testing.T) {
	endpoint := "https://ranok.example.invalid/svitlo/mykolaiv"
	assertQuiet := func(t *testing.T, err error, retry, wantRetry bool, capture *rkCapture) {
		t.Helper()
		if err == nil || retry != wantRetry {
			t.Fatalf("err = %v retry = %v, want retry = %v", err, retry, wantRetry)
		}
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("error identity changed: %v", err)
		}
		if entries := capture.entries(t); len(entries) != 0 {
			t.Fatalf("cancellation emitted %d records: %v", len(entries), entries)
		}
	}
	t.Run("transport", func(t *testing.T) {
		log, capture := newRkCapture(t)
		client := newOperationalClient(t, log, rkRoundTripper(func(*http.Request) (*http.Response, error) {
			return nil, context.Canceled
		}))
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		_, err, retry := client.attempt(ctx, endpoint, "mykolaiv", false)
		assertQuiet(t, err, retry, false, capture)
	})
	t.Run("body read", func(t *testing.T) {
		log, capture := newRkCapture(t)
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		client := newOperationalClient(t, log, rkRoundTripper(func(*http.Request) (*http.Response, error) {
			return &http.Response{StatusCode: http.StatusOK, Header: make(http.Header), Body: &rkCancelBody{cancel: cancel}}, nil
		}))
		_, err, retry := client.attempt(ctx, endpoint, "mykolaiv", false)
		assertQuiet(t, err, retry, true, capture)
	})
}

// TestFetchRetryExhaustionReportsOneWarnThenOneError proves the direct Ranok
// adapter owns exactly one record per HTTP attempt: an attempt that still has
// a retry remaining is a degraded WARN, while the confirmed final attempt of
// the round is a terminal ERROR. No additional request-level record repeats
// the same failure.
func TestFetchRetryExhaustionReportsOneWarnThenOneError(t *testing.T) {
	log, capture := newRkCapture(t)
	var attempts int
	client := newOperationalClient(t, log, rkRoundTripper(func(*http.Request) (*http.Response, error) {
		attempts++
		return &http.Response{StatusCode: http.StatusBadGateway, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(""))}, nil
	}))

	_, err := client.Fetch(context.Background(), "mykolaiv")
	if !errors.Is(err, apperr.ErrSourceUnavailable) {
		t.Fatalf("fetch error = %v, want ErrSourceUnavailable", err)
	}
	if attempts != 2 {
		t.Fatalf("attempts = %d, want exactly one retry", attempts)
	}
	entries := capture.entries(t)
	if len(entries) != 2 {
		t.Fatalf("records = %d, want one per attempt: %v", len(entries), entries)
	}
	if entries[0]["level"] != "WARN" {
		t.Fatalf("retryable attempt level = %v, want WARN", entries[0]["level"])
	}
	if entries[1]["level"] != "ERROR" {
		t.Fatalf("terminal attempt level = %v, want ERROR", entries[1]["level"])
	}
	for index, entry := range entries {
		if entry["stage"] != "status" || entry["status"] != float64(http.StatusBadGateway) {
			t.Fatalf("attempt %d record = %v, want status 502", index+1, entry)
		}
		if entry["error_class"] != "source_unavailable" {
			t.Fatalf("attempt %d class = %v, want source_unavailable", index+1, entry["error_class"])
		}
	}
}

// TestFetchFailureKeepsOneBoundedRecordAndSourceIdentity proves a direct
// adapter failure is recorded once with only allowlisted bounded fields and
// that the caller-visible SourceError identity survives the Fetch wrap.
func TestFetchFailureKeepsOneBoundedRecordAndSourceIdentity(t *testing.T) {
	log, capture := newRkCapture(t)
	client := newOperationalClient(t, log, rkRoundTripper(func(*http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: http.StatusForbidden, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(""))}, nil
	}))

	_, err := client.Fetch(context.Background(), "mykolaiv")
	var sourceErr *apperr.SourceError
	if !errors.As(err, &sourceErr) {
		t.Fatalf("error = %v, want a SourceError", err)
	}
	if sourceErr.Source != string(SourceID) || sourceErr.Region != "mykolaiv" || sourceErr.Op != "fetch" {
		t.Fatalf("source error context = %+v, want ranok/mykolaiv/fetch", sourceErr)
	}
	entries := capture.entries(t)
	if len(entries) != 1 {
		t.Fatalf("records = %d, want exactly 1: %v", len(entries), entries)
	}
	entry := entries[0]
	bounded := map[string]bool{
		"time": true, "level": true, "msg": true, "component": true,
		"stage": true, "error_class": true, "status": true,
		"source": true, "region": true, "method": true,
		"duration_ms": true, "connection_reused": true,
		"io_operation": true, "io_reason": true,
	}
	for key := range entry {
		if !bounded[key] {
			t.Fatalf("unbounded field %q in %v", key, entry)
		}
	}
	if entry["level"] != "ERROR" || entry["stage"] != "status" || entry["error_class"] != "source_unavailable" {
		t.Fatalf("entry = %v, want one terminal status failure", entry)
	}
}
