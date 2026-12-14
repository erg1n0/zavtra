package telegram

import (
	"context"
	"errors"
	"log/slog"
	"testing"
	"time"
)

// offsetFailingInbox fails the durable offset read while keeping every other
// inbox capability available, so the poll loop must own the storage fault.
type offsetFailingInbox struct {
	recordingInbox
	err error
}

func (o *offsetFailingInbox) Offset(context.Context) (int64, error) { return 0, o.err }

// assertNoRawRecordFields pins the bounded event contract shared by the poll
// loop records: no update identifier and no raw error or payload text.
func assertNoRawRecordFields(t *testing.T, records []capturedRecord, forbidden ...string) {
	t.Helper()
	for _, record := range records {
		if _, exists := record.attrs["update_id"]; exists {
			t.Fatalf("record %q carries an update id: %v", record.message, record.attrs)
		}
		for _, raw := range forbidden {
			if raw != "" && contains(record.text, raw) {
				t.Fatalf("record %q exposes raw text %q: %s", record.message, raw, record.text)
			}
		}
	}
}

func contains(haystack, needle string) bool {
	return len(needle) > 0 && len(haystack) >= len(needle) && indexOf(haystack, needle) >= 0
}

func indexOf(haystack, needle string) int {
	for i := 0; i+len(needle) <= len(haystack); i++ {
		if haystack[i:i+len(needle)] == needle {
			return i
		}
	}
	return -1
}

// TestPollerOffsetReadFailureIsBoundedStorageFault pins the offset stage as a
// storage read: one bounded record, no update id, no raw SQL text, and no
// acknowledgement or commit of the pending update.
func TestPollerOffsetReadFailureIsBoundedStorageFault(t *testing.T) {
	inbox := &offsetFailingInbox{
		err: errors.New("offset query failed: secret-token-offset"),
	}
	capture := &recordHandler{}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	capture.onRecord = func(capturedRecord) { cancel() }
	poller, err := NewPoller(PollerOptions{
		API:         &API{},
		Inbox:       inbox,
		Handler:     HandlerFunc(func(context.Context, Update) error { t.Fatal("handler must not run"); return nil }),
		Logger:      slog.New(capture),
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
		t.Fatalf("storage fault records = %d, want exactly one: %v", count, capture.records)
	}
	if event.attrs["stage"] != "query" || event.attrs["operation"] != "query" {
		t.Fatalf("offset fault stage/operation = %v/%v, want the storage read stage", event.attrs["stage"], event.attrs["operation"])
	}
	if event.attrs["error_class"] != "internal" {
		t.Fatalf("error_class = %v, want internal", event.attrs["error_class"])
	}
	assertNoRawRecordFields(t, capture.records, "secret-token-offset", "61")
	if len(inbox.processed) != 0 {
		t.Fatalf("processed = %v, want the pending update untouched", inbox.processed)
	}
}

// TestPollerMalformedPayloadRecordIsBounded pins the stored-payload decode
// fault: one bounded record naming the read/decode stages, no update id or raw
// payload, and the fixed acknowledgement reason.
func TestPollerMalformedPayloadRecordIsBounded(t *testing.T) {
	const raw = "{not json secret-token-payload"
	inbox := &failureRecordingInbox{
		recordingInbox: recordingInbox{entries: []InboxEntry{{UpdateID: 71, Payload: []byte(raw)}}},
	}
	capture := &recordHandler{}
	poller, err := NewPoller(PollerOptions{
		API:     &API{},
		Inbox:   inbox,
		Handler: HandlerFunc(func(context.Context, Update) error { t.Fatal("handler must not run"); return nil }),
		Logger:  slog.New(capture),
	})
	if err != nil {
		t.Fatalf("new poller: %v", err)
	}
	if err := poller.ProcessPending(context.Background()); err != nil {
		t.Fatalf("process pending: %v", err)
	}
	event, count := findRecord(capture.records, "internal storage failure")
	if count != 1 {
		t.Fatalf("decode fault records = %d, want exactly one: %v", count, capture.records)
	}
	if event.attrs["stage"] != "read" || event.attrs["operation"] != "decode" ||
		event.attrs["reason"] != "malformed_payload" || event.attrs["error_class"] != "invalid_response" {
		t.Fatalf("decode fault record = %v", event.attrs)
	}
	assertNoRawRecordFields(t, capture.records, "secret-token-payload", "71", "not json")
	if reason := inbox.failed[71]; reason != "corrupt payload" {
		t.Fatalf("failed reason = %q, want the fixed corrupt payload reason", reason)
	}
}

// TestPollerTerminalDropRecordIsBounded pins the terminal dispatch drop: one
// service failure with the closed dispatch stage, the attempt count, and no
// update id or raw handler error, while the acknowledgement reason stays a
// bounded class.
func TestPollerTerminalDropRecordIsBounded(t *testing.T) {
	const raw = "dial tcp: secret-token-handler"
	inbox := &failureRecordingInbox{
		recordingInbox: recordingInbox{entries: []InboxEntry{{UpdateID: 81, Payload: updatePayload(t, 81)}}},
	}
	capture := &recordHandler{}
	poller := newFailurePollerWithLogger(t, inbox,
		HandlerFunc(func(context.Context, Update) error { return errors.New(raw) }), 2, slog.New(capture))

	if err := poller.ProcessPending(context.Background()); err == nil {
		t.Fatal("expected the first attempt to report the handler failure")
	}
	if err := poller.ProcessPending(context.Background()); err != nil {
		t.Fatalf("process pending after exhaustion: %v", err)
	}
	event, count := findRecord(capture.records, "service failed")
	if count != 1 {
		t.Fatalf("terminal records = %d, want exactly one: %v", count, capture.records)
	}
	if event.attrs["stage"] != "dispatch" || event.attrs["operation"] != "dispatch" ||
		event.attrs["error_class"] != "internal" {
		t.Fatalf("terminal record = %v", event.attrs)
	}
	if attempt, ok := event.attrs["attempt"].(int64); !ok || attempt != 2 {
		t.Fatalf("attempt = %v, want 2", event.attrs["attempt"])
	}
	assertNoRawRecordFields(t, capture.records, raw, "81", "secret-token-handler")
	if reason := inbox.failed[81]; reason != "handler failed: internal" {
		t.Fatalf("failed reason = %q, want the bounded handler class", reason)
	}
}

func newFailurePollerWithLogger(t *testing.T, inbox Inbox, handler Handler, maxAttempts int, logger *slog.Logger) *Poller {
	t.Helper()
	poller, err := NewPoller(PollerOptions{
		API:         &API{},
		Inbox:       inbox,
		Handler:     handler,
		Logger:      logger,
		MaxAttempts: maxAttempts,
		BaseBackoff: time.Hour,
	})
	if err != nil {
		t.Fatalf("new poller: %v", err)
	}
	return poller
}
