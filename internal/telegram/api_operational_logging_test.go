package telegram

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"syscall"
	"testing"
	"time"

	"energy-mk/internal/identity"
)

func newOperationalAPI(t *testing.T, baseURL string, logs *bytes.Buffer) *API {
	t.Helper()
	api, err := NewAPI(baseURL, "secret-token", http.DefaultClient, WithLogger(slog.New(slog.NewJSONHandler(logs, &slog.HandlerOptions{Level: slog.LevelDebug}))))
	if err != nil {
		t.Fatalf("new api: %v", err)
	}
	return api
}

func recordServer(t *testing.T, status int, body string) *httptest.Server {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(status)
		_, _ = w.Write([]byte(body))
	}))
	t.Cleanup(server.Close)
	return server
}

func decodeOperationalRecords(t *testing.T, logs *bytes.Buffer) []map[string]any {
	t.Helper()
	var records []map[string]any
	for _, line := range strings.Split(strings.TrimSpace(logs.String()), "\n") {
		if line == "" {
			continue
		}
		var record map[string]any
		if err := json.Unmarshal([]byte(line), &record); err != nil {
			t.Fatalf("decode log line %q: %v", line, err)
		}
		records = append(records, record)
	}
	return records
}

func TestAPIExchangeFailureRecordedOnce(t *testing.T) {
	cases := []struct {
		name       string
		status     int
		body       string
		wantStage  string
		wantClass  string
		wantStatus float64
	}{
		{
			name:       "api rejection",
			status:     http.StatusBadRequest,
			body:       `{"ok":false,"error_code":400,"description":"Bad Request: secret-token chat not found"}`,
			wantStage:  "status",
			wantClass:  "telegram_api",
			wantStatus: 400,
		},
		{
			name:       "undecodable body",
			status:     http.StatusOK,
			body:       "<html>not json</html>",
			wantStage:  "decode",
			wantClass:  "invalid_response",
			wantStatus: 200,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var logs bytes.Buffer
			server := recordServer(t, tc.status, tc.body)
			api := newOperationalAPI(t, server.URL, &logs)

			if err := api.SendMessage(context.Background(), identity.ChatID(1), "hello"); err == nil {
				t.Fatal("expected the exchange to fail")
			}

			records := decodeOperationalRecords(t, &logs)
			if len(records) != 1 {
				t.Fatalf("records = %d, want exactly one attempt record: %s", len(records), logs.String())
			}
			record := records[0]
			if record["msg"] != "outbound request failed" || record["level"] != "WARN" {
				t.Fatalf("record = %v", record)
			}
			if record["method"] != "sendMessage" || record["stage"] != tc.wantStage || record["error_class"] != tc.wantClass {
				t.Fatalf("record = %v", record)
			}
			if status, ok := record["status"].(float64); !ok || status != tc.wantStatus {
				t.Fatalf("status = %v, want %v", record["status"], tc.wantStatus)
			}
			if record["component"] != "telegram" {
				t.Fatalf("component = %v", record["component"])
			}
			for _, leak := range []string{"secret-token", "chat not found"} {
				if strings.Contains(logs.String(), leak) {
					t.Fatalf("record leaks %q: %s", leak, logs.String())
				}
			}
		})
	}
}

func TestAPITransportFailureRecordedOnce(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	server.Close()
	var logs bytes.Buffer
	api := newOperationalAPI(t, server.URL, &logs)

	if err := api.SendMessage(context.Background(), identity.ChatID(1), "hello"); err == nil {
		t.Fatal("expected the transport exchange to fail")
	}
	records := decodeOperationalRecords(t, &logs)
	if len(records) != 1 {
		t.Fatalf("records = %d, want exactly one attempt record: %s", len(records), logs.String())
	}
	record := records[0]
	if record["stage"] != "transport" || record["method"] != "sendMessage" {
		t.Fatalf("record = %v", record)
	}
	if _, ok := record["status"]; ok {
		t.Fatalf("transport failure fabricated a status: %v", record)
	}
	if _, ok := record["io_operation"]; !ok {
		t.Fatalf("transport failure omits io_operation: %v", record)
	}
	if _, ok := record["io_reason"]; !ok {
		t.Fatalf("transport failure omits io_reason: %v", record)
	}
}

type diagnosticRoundTripper func(*http.Request) (*http.Response, error)

func (f diagnosticRoundTripper) RoundTrip(r *http.Request) (*http.Response, error) {
	return f(r)
}

func TestAPITransportDiagnosticsRetainBoundedIOFacts(t *testing.T) {
	var logs bytes.Buffer
	client := &http.Client{Transport: diagnosticRoundTripper(func(*http.Request) (*http.Response, error) {
		return nil, &net.OpError{Op: "read", Net: "tcp", Err: syscall.ECONNRESET}
	})}
	api, err := NewAPI("http://example.invalid", "secret-token", client, WithLogger(slog.New(slog.NewJSONHandler(&logs, nil))))
	if err != nil {
		t.Fatal(err)
	}
	err = api.SendMessage(context.Background(), identity.ChatID(1), "hello")
	if err == nil {
		t.Fatal("expected transport failure")
	}
	records := decodeOperationalRecords(t, &logs)
	if len(records) != 1 {
		t.Fatalf("got %d records", len(records))
	}
	record := records[0]
	if record["error_class"] != "read_write" || record["io_operation"] != "read" || record["io_reason"] != "reset" {
		t.Fatalf("unexpected bounded transport facts: %v", record)
	}
	if strings.Contains(logs.String(), "secret-token") || strings.Contains(err.Error(), "example.invalid") {
		t.Fatal("transport diagnostics exposed request details")
	}
}

func TestAPISuccessIsQuiet(t *testing.T) {
	var logs bytes.Buffer
	server := recordServer(t, http.StatusOK, `{"ok":true,"result":{"message_id":1,"chat":{"id":1,"type":"private"},"date":1}}`)
	api := newOperationalAPI(t, server.URL, &logs)

	if err := api.SendMessage(context.Background(), identity.ChatID(1), "hello"); err != nil {
		t.Fatalf("send: %v", err)
	}
	if logs.Len() != 0 {
		t.Fatalf("successful exchange wrote a record: %s", logs.String())
	}
}

func TestAPIEmptyPollIsQuiet(t *testing.T) {
	var logs bytes.Buffer
	server := recordServer(t, http.StatusOK, `{"ok":true,"result":[]}`)
	api := newOperationalAPI(t, server.URL, &logs)

	if _, err := api.GetUpdates(context.Background(), 0, 10, 0); err != nil {
		t.Fatalf("get updates: %v", err)
	}
	if logs.Len() != 0 {
		t.Fatalf("empty poll wrote a record: %s", logs.String())
	}
}

// TestAPICanceledContextIsQuiet proves a caller cancellation is normal
// shutdown, not a failed attempt, so no operational record is written.
func TestAPICanceledContextIsQuiet(t *testing.T) {
	var logs bytes.Buffer
	api := newOperationalAPI(t, "http://127.0.0.1:1", &logs)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	if err := api.SendMessage(ctx, identity.ChatID(1), "hello"); !errors.Is(err, context.Canceled) {
		t.Fatalf("error = %v, want context.Canceled", err)
	}
	if records := decodeOperationalRecords(t, &logs); len(records) != 0 {
		t.Fatalf("cancellation wrote %d records: %s", len(records), logs.String())
	}
}

// TestAPIDeadlineExceededStillRecorded proves a client deadline remains a real
// failed attempt.
func TestAPIDeadlineExceededStillRecorded(t *testing.T) {
	var logs bytes.Buffer
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		// Let the caller deadline fire first, then finish so Close cannot hang.
		time.Sleep(100 * time.Millisecond)
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(server.Close)
	api := newOperationalAPI(t, server.URL, &logs)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()

	if err := api.SendMessage(ctx, identity.ChatID(1), "hello"); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("error = %v, want context.DeadlineExceeded", err)
	}
	records := decodeOperationalRecords(t, &logs)
	if len(records) != 1 {
		t.Fatalf("records = %d, want exactly one attempt record: %s", len(records), logs.String())
	}
	if records[0]["error_class"] != "deadline_exceeded" {
		t.Fatalf("record = %v, want a deadline class", records[0])
	}
}
