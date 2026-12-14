package telegram

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

// recordingInbox is an in-memory Inbox used to observe acknowledgement calls.
type recordingInbox struct {
	entries          []InboxEntry
	processed        []int64
	markProcessedErr error
}

func (r *recordingInbox) Commit(context.Context, []Update, int64) error { return nil }
func (r *recordingInbox) PendingEntry(_ context.Context, updateID int64) (InboxEntry, bool, error) {
	for _, entry := range r.entries {
		if entry.UpdateID == updateID {
			return entry, true, nil
		}
	}
	return InboxEntry{}, false, nil
}
func (r *recordingInbox) Pending(_ context.Context, _ int) ([]InboxEntry, error) {
	return r.entries, nil
}
func (r *recordingInbox) MarkProcessed(_ context.Context, updateID int64) error {
	if r.markProcessedErr != nil {
		return r.markProcessedErr
	}
	r.processed = append(r.processed, updateID)
	return nil
}
func (r *recordingInbox) Offset(context.Context) (int64, error) { return 0, nil }

// failureRecordingInbox adds the optional MarkFailed capability.
type failureRecordingInbox struct {
	recordingInbox
	failed        map[int64]string
	markFailedErr error
}

func (f *failureRecordingInbox) MarkFailed(_ context.Context, updateID int64, reason string) error {
	if f.markFailedErr != nil {
		return f.markFailedErr
	}
	if f.failed == nil {
		f.failed = make(map[int64]string)
	}
	f.failed[updateID] = reason
	return nil
}

// capturedRecord is an owned snapshot: a slog Record is only valid during
// Handle, so the handler must copy what it needs before returning.
type capturedRecord struct {
	message string
	attrs   map[string]any
	text    string
}

// recordHandler captures slog records so tests can inspect diagnostic events.
type recordHandler struct {
	records  []capturedRecord
	onRecord func(capturedRecord)
}

func (h *recordHandler) Enabled(context.Context, slog.Level) bool { return true }

func (h *recordHandler) Handle(_ context.Context, record slog.Record) error {
	captured := capturedRecord{
		message: record.Message,
		attrs:   recordAttrs(record),
		text:    recordText(record),
	}
	h.records = append(h.records, captured)
	if h.onRecord != nil {
		h.onRecord(captured)
	}
	return nil
}

func (h *recordHandler) WithAttrs([]slog.Attr) slog.Handler { return h }

func (h *recordHandler) WithGroup(string) slog.Handler { return h }

func recordAttrs(record slog.Record) map[string]any {
	attrs := make(map[string]any, record.NumAttrs())
	record.Attrs(func(attr slog.Attr) bool {
		attrs[attr.Key] = attr.Value.Any()
		return true
	})
	return attrs
}

func recordText(record slog.Record) string {
	var text strings.Builder
	text.WriteString(record.Message)
	record.Attrs(func(attr slog.Attr) bool {
		text.WriteString(" ")
		text.WriteString(attr.Key)
		text.WriteString("=")
		text.WriteString(attr.Value.String())
		return true
	})
	return text.String()
}

func findRecord(records []capturedRecord, message string) (capturedRecord, int) {
	count := 0
	var found capturedRecord
	for _, record := range records {
		if record.message == message {
			found = record
			count++
		}
	}
	return found, count
}

func updatePayload(t *testing.T, updateID int64) []byte {
	t.Helper()
	payload, err := json.Marshal(Update{UpdateID: updateID, Message: &Message{Text: "/help"}})
	if err != nil {
		t.Fatalf("marshal update: %v", err)
	}
	return payload
}

func newFailurePoller(t *testing.T, inbox Inbox, handler Handler, maxAttempts int) *Poller {
	t.Helper()
	poller, err := NewPoller(PollerOptions{API: &API{}, Inbox: inbox, Handler: handler, MaxAttempts: maxAttempts})
	if err != nil {
		t.Fatalf("new poller: %v", err)
	}
	return poller
}

func TestPollerRetryExhaustionMarksFailedWithReason(t *testing.T) {
	inbox := &failureRecordingInbox{
		recordingInbox: recordingInbox{entries: []InboxEntry{{UpdateID: 7, Payload: updatePayload(t, 7)}}},
	}
	handler := HandlerFunc(func(context.Context, Update) error { return context.DeadlineExceeded })
	poller := newFailurePoller(t, inbox, handler, 2)
	ctx := context.Background()

	if err := poller.ProcessPending(ctx); err == nil {
		t.Fatal("expected the first attempt to report the handler failure")
	}
	if inbox.failed != nil {
		t.Fatalf("failed before retry exhaustion: %v", inbox.failed)
	}
	if len(inbox.processed) != 0 {
		t.Fatalf("processed = %v, want the update retained on a retriable failure", inbox.processed)
	}

	if err := poller.ProcessPending(ctx); err != nil {
		t.Fatalf("process pending after exhaustion: %v", err)
	}
	reason, ok := inbox.failed[7]
	if !ok {
		t.Fatalf("MarkFailed not called, failed = %v", inbox.failed)
	}
	if reason != "handler failed: deadline_exceeded" {
		t.Fatalf("reason = %q, want the bounded handler failure class", reason)
	}
	if len(inbox.processed) != 0 {
		t.Fatalf("processed = %v, want MarkFailed instead of MarkProcessed", inbox.processed)
	}
}

func TestPollerCorruptPayloadMarksFailed(t *testing.T) {
	inbox := &failureRecordingInbox{
		recordingInbox: recordingInbox{entries: []InboxEntry{{UpdateID: 9, Payload: []byte("{not json")}}},
	}
	handler := HandlerFunc(func(context.Context, Update) error {
		t.Fatal("handler must not run for a corrupt payload")
		return nil
	})
	poller := newFailurePoller(t, inbox, handler, 3)

	if err := poller.ProcessPending(context.Background()); err != nil {
		t.Fatalf("process pending: %v", err)
	}
	reason, ok := inbox.failed[9]
	if !ok {
		t.Fatalf("MarkFailed not called, failed = %v", inbox.failed)
	}
	if reason != "corrupt payload" {
		t.Fatalf("reason = %q, want the fixed corrupt payload reason", reason)
	}
	if len(inbox.processed) != 0 {
		t.Fatalf("processed = %v, want MarkFailed instead of MarkProcessed", inbox.processed)
	}
}

func TestPollerRetryExhaustionFallsBackToMarkProcessed(t *testing.T) {
	// An inbox without MarkFailed must still acknowledge the poisoned update so
	// the durable drain cannot wedge.
	inbox := &recordingInbox{entries: []InboxEntry{{UpdateID: 11, Payload: updatePayload(t, 11)}}}
	handler := HandlerFunc(func(context.Context, Update) error { return context.DeadlineExceeded })
	poller := newFailurePoller(t, inbox, handler, 1)

	if err := poller.ProcessPending(context.Background()); err != nil {
		t.Fatalf("process pending: %v", err)
	}
	if len(inbox.processed) != 1 || inbox.processed[0] != 11 {
		t.Fatalf("processed = %v, want a MarkProcessed fallback for update 11", inbox.processed)
	}
}

// TestSQLInboxRetainsTerminalFailureAfterExhaustion covers the SQL adapter end
// to end: the row is acknowledged, disappears from Pending, and keeps its
// failure reason for administration.
func TestSQLInboxRetainsTerminalFailureAfterExhaustion(t *testing.T) {
	inbox, db := newTestInbox(t)
	server := newUpdatesServer(t, Update{UpdateID: 10, Message: &Message{Text: "/help"}})
	handler := HandlerFunc(func(context.Context, Update) error { return context.DeadlineExceeded })
	api, err := NewAPI(server.server.URL, "test-token", server.server.Client())
	if err != nil {
		t.Fatalf("new api: %v", err)
	}
	poller, err := NewPoller(PollerOptions{API: api, Inbox: inbox, Handler: handler, MaxAttempts: 2, Timeout: time.Second})
	if err != nil {
		t.Fatalf("new poller: %v", err)
	}
	ctx := context.Background()

	if err := poller.PollOnce(ctx); err == nil {
		t.Fatal("expected the first poll to report the handler failure")
	}
	if err := poller.PollOnce(ctx); err != nil {
		t.Fatalf("poll after retry exhaustion: %v", err)
	}

	var (
		processedAt sql.NullString
		failedAt    sql.NullString
		reason      sql.NullString
	)
	if err := db.QueryRowContext(ctx, `
SELECT processed_at, failed_at, failure_reason FROM inbox_updates WHERE update_id = ?`, 10).
		Scan(&processedAt, &failedAt, &reason); err != nil {
		t.Fatalf("read inbox row: %v", err)
	}
	if !processedAt.Valid {
		t.Fatal("processed_at is null, want the failed update acknowledged")
	}
	if !failedAt.Valid {
		t.Fatal("failed_at is null, want the terminal failure retained")
	}
	if !reason.Valid || reason.String != "handler failed: deadline_exceeded" {
		t.Fatalf("failure_reason = %q, want the bounded handler failure class", reason.String)
	}
	if pending, err := inbox.Pending(ctx, 10); err != nil {
		t.Fatalf("pending: %v", err)
	} else if len(pending) != 0 {
		t.Fatalf("pending = %d, want 0 after the failure is acknowledged", len(pending))
	}
}

// TestSQLInboxRetainsCorruptPayloadFailure covers the durable corrupt-payload
// path with the real adapter.
func TestSQLInboxRetainsCorruptPayloadFailure(t *testing.T) {
	inbox, db := newTestInbox(t)
	ctx := context.Background()
	if _, err := db.ExecContext(ctx, `
INSERT INTO inbox_updates (update_id, payload, received_at) VALUES (?, ?, ?)`,
		21, "{not json", "2026-11-17T12:00:00Z"); err != nil {
		t.Fatalf("insert corrupt update: %v", err)
	}
	poller := newFailurePoller(t, inbox, HandlerFunc(func(context.Context, Update) error { return nil }), 2)
	if err := poller.ProcessPending(ctx); err != nil {
		t.Fatalf("process pending: %v", err)
	}
	var (
		processedAt   sql.NullString
		failedAt      sql.NullString
		failureReason sql.NullString
	)
	if err := db.QueryRowContext(ctx, `
SELECT processed_at, failed_at, failure_reason FROM inbox_updates WHERE update_id = ?`, 21).
		Scan(&processedAt, &failedAt, &failureReason); err != nil {
		t.Fatalf("read inbox row: %v", err)
	}
	if !processedAt.Valid || !failedAt.Valid {
		t.Fatalf("processed_at=%v failed_at=%v, want the corrupt update acknowledged", processedAt, failedAt)
	}
	if !failureReason.Valid || failureReason.String != "corrupt payload" {
		t.Fatalf("failure_reason = %q, want the fixed corrupt payload reason", failureReason.String)
	}
}

func TestPollerFailureReasonIsBoundedClass(t *testing.T) {
	cases := []struct {
		name string
		err  error
		want string
	}{
		{name: "deadline", err: context.DeadlineExceeded, want: "handler failed: deadline_exceeded"},
		{name: "canceled", err: context.Canceled, want: "handler failed: canceled"},
		{
			name: "api description",
			err:  &APIError{Method: "sendMessage", Code: 400, Description: "Bad Request: chat not found secret-token"},
			want: "handler failed: telegram_api",
		},
		{name: "internal", err: errors.New("dial tcp: secret-token"), want: "handler failed: internal"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			inbox := &failureRecordingInbox{
				recordingInbox: recordingInbox{entries: []InboxEntry{{UpdateID: 31, Payload: updatePayload(t, 31)}}},
			}
			handler := HandlerFunc(func(context.Context, Update) error { return tc.err })
			poller := newFailurePoller(t, inbox, handler, 1)
			if err := poller.ProcessPending(context.Background()); err != nil {
				t.Fatalf("process pending: %v", err)
			}
			if reason := inbox.failed[31]; reason != tc.want {
				t.Fatalf("reason = %q, want %q", reason, tc.want)
			}
		})
	}
}

func TestPollerAckFailureLogsBoundedStorageFault(t *testing.T) {
	cases := []struct {
		name        string
		inbox       *failureRecordingInbox
		handler     Handler
		updateID    int64
		maxAttempts int
	}{
		{
			name: "mark processed",
			inbox: &failureRecordingInbox{recordingInbox: recordingInbox{
				entries:          []InboxEntry{{UpdateID: 51, Payload: updatePayload(t, 51)}},
				markProcessedErr: errors.New("ack write failed: secret-token-123"),
			}},
			handler:  HandlerFunc(func(context.Context, Update) error { return nil }),
			updateID: 51,
		},
		{
			name: "mark failed",
			// A valid payload keeps the drain on the handler-error path so the
			// only storage fault is the failing MarkFailed acknowledgement; a
			// corrupt payload would emit its own decode record first.
			inbox: &failureRecordingInbox{
				recordingInbox: recordingInbox{entries: []InboxEntry{{UpdateID: 52, Payload: updatePayload(t, 52)}}},
				markFailedErr:  errors.New("mark failed write: secret-token-456"),
			},
			handler:     HandlerFunc(func(context.Context, Update) error { return errors.New("handler failed: secret-token-456") }),
			updateID:    52,
			maxAttempts: 1,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			capture := &recordHandler{}
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			capture.onRecord = func(record capturedRecord) {
				if record.message == "internal storage failure" {
					cancel()
				}
			}
			poller, err := NewPoller(PollerOptions{
				API:         &API{},
				Inbox:       tc.inbox,
				Handler:     tc.handler,
				Logger:      slog.New(capture),
				MaxAttempts: tc.maxAttempts,
				BaseBackoff: time.Hour,
			})
			if err != nil {
				t.Fatalf("new poller: %v", err)
			}
			if err := poller.Run(ctx); err != nil {
				t.Fatalf("run: %v", err)
			}

			event, count := findRecord(capture.records, "internal storage failure")
			if count != 1 {
				t.Fatalf("storage failure events = %d, want exactly one", count)
			}
			// The acknowledgement fault is reported at the loop boundary, never
			// as the payload decode stage.
			if stage, _ := event.attrs["stage"].(string); stage != "commit" {
				t.Fatalf("stage = %v, want the acknowledgement stage", event.attrs["stage"])
			}
			if _, exists := event.attrs["update_id"]; exists {
				t.Fatalf("record carries an update id: %v", event.attrs)
			}
			if event.attrs["error_class"] != "internal" {
				t.Fatalf("error_class = %v, want internal", event.attrs["error_class"])
			}
			if strings.Contains(event.text, "secret-token") {
				t.Fatalf("diagnostic event %q exposes raw error text", event.text)
			}
		})
	}
}

func TestPollerAcknowledgesRedactedUpdatesWithoutDispatch(t *testing.T) {
	inbox := &recordingInbox{entries: []InboxEntry{{UpdateID: 7, Payload: []byte(`{"update_id":7}`)}}}
	called := false
	poller := newFailurePoller(t, inbox, HandlerFunc(func(context.Context, Update) error {
		called = true
		return nil
	}), 2)
	if err := poller.ProcessPending(context.Background()); err != nil {
		t.Fatal(err)
	}
	if called || len(inbox.processed) != 1 || inbox.processed[0] != 7 {
		t.Fatalf("redacted update dispatched=%v acknowledged=%v", called, inbox.processed)
	}
}

func TestCommandDeadlineIsOwnedByExchange(t *testing.T) {
	capture := &recordHandler{}
	client := &http.Client{Transport: diagnosticRoundTripper(func(r *http.Request) (*http.Response, error) {
		return nil, r.Context().Err()
	})}
	api, err := NewAPI("http://example.invalid", "test-token", client, WithLogger(slog.New(capture)))
	if err != nil {
		t.Fatal(err)
	}
	inbox := &recordingInbox{entries: []InboxEntry{{UpdateID: 7, Payload: updatePayload(t, 7)}}}
	poller := newFailurePoller(t, inbox, HandlerFunc(func(ctx context.Context, _ Update) error {
		ctx, cancel := context.WithDeadline(ctx, time.Time{})
		defer cancel()
		return api.SendMessage(ctx, 1, "hello")
	}), 2)
	err = poller.PollOnce(context.Background())
	if !errors.Is(err, context.DeadlineExceeded) || !isExchangeFailure(err) {
		t.Fatalf("command failure must remain deadline and exchange-owned: %v", err)
	}
	if _, count := findRecord(capture.records, "outbound request failed"); count != 1 {
		t.Fatalf("attempt records = %d, want one", count)
	}
}

// TestPollerGetUpdatesFailureOwnedOnce proves a failed getUpdates exchange
// produces exactly one Bot API attempt record and no duplicate poll-loop
// record.
func TestPollerGetUpdatesFailureOwnedOnce(t *testing.T) {
	inbox, _ := newTestInbox(t)
	server := newUpdatesServer(t)
	server.failStatus = 502
	capture := &recordHandler{}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	capture.onRecord = func(capturedRecord) { cancel() }
	api, err := NewAPI(server.server.URL, "test-token", server.server.Client(), WithLogger(slog.New(capture)))
	if err != nil {
		t.Fatalf("new api: %v", err)
	}
	poller, err := NewPoller(PollerOptions{
		API:         api,
		Inbox:       inbox,
		Handler:     HandlerFunc(func(context.Context, Update) error { return nil }),
		Logger:      slog.New(capture),
		BaseBackoff: time.Hour,
	})
	if err != nil {
		t.Fatalf("new poller: %v", err)
	}
	if err := poller.Run(ctx); err != nil {
		t.Fatalf("run: %v", err)
	}
	event, count := findRecord(capture.records, "outbound request failed")
	if count != 1 {
		t.Fatalf("attempt records = %d, want exactly one: %v", count, capture.records)
	}
	if event.attrs["method"] != "getUpdates" {
		t.Fatalf("attempt method = %v", event.attrs["method"])
	}
	switch status := event.attrs["status"].(type) {
	case int:
		if status != 502 {
			t.Fatalf("attempt status = %v", status)
		}
	case int64:
		if status != 502 {
			t.Fatalf("attempt status = %v", status)
		}
	default:
		t.Fatalf("attempt status = %v (%T)", status, status)
	}
	if _, count := findRecord(capture.records, "internal storage failure"); count != 0 {
		t.Fatalf("poll loop repeated the exchange failure %d times", count)
	}
}

// TestPollerResultDecodeFailureOwnedOnce proves an undecodable getUpdates
// result produces exactly one Bot API attempt record and no duplicate
// poll-loop record.
func TestPollerResultDecodeFailureOwnedOnce(t *testing.T) {
	inbox, _ := newTestInbox(t)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`{"ok":true,"result":{"unexpected":true}}`))
	}))
	t.Cleanup(server.Close)
	capture := &recordHandler{}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	capture.onRecord = func(capturedRecord) { cancel() }
	api, err := NewAPI(server.URL, "test-token", server.Client(), WithLogger(slog.New(capture)))
	if err != nil {
		t.Fatalf("new api: %v", err)
	}
	poller, err := NewPoller(PollerOptions{
		API:         api,
		Inbox:       inbox,
		Handler:     HandlerFunc(func(context.Context, Update) error { return nil }),
		Logger:      slog.New(capture),
		BaseBackoff: time.Hour,
	})
	if err != nil {
		t.Fatalf("new poller: %v", err)
	}
	if err := poller.Run(ctx); err != nil {
		t.Fatalf("run: %v", err)
	}
	event, count := findRecord(capture.records, "outbound request failed")
	if count != 1 {
		t.Fatalf("attempt records = %d, want exactly one: %v", count, capture.records)
	}
	if event.attrs["method"] != "getUpdates" || event.attrs["stage"] != "decode" || event.attrs["error_class"] != "invalid_response" {
		t.Fatalf("attempt record = %v", event.attrs)
	}
	if _, count := findRecord(capture.records, "internal storage failure"); count != 0 {
		t.Fatalf("poll loop repeated the exchange failure %d times", count)
	}
}
