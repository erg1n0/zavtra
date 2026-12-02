package telegram

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"strings"
	"testing"
)

// This file covers task 5.3 for every terminal callback path. Locally handled
// failures (ack, edit, and the deletion-confirmation edit) log exactly once at
// the handler boundary; a cause returned to the durable inbox stays unlogged by
// the handler and is recorded by the poller as bounded attempt events plus one
// terminal dropped event. Every assertion also proves no callback data, handle,
// token, message text, user identity, quiet hours, or queue target reaches the
// log.

type expectedMenuLog struct {
	level      string
	msg        string
	stage      string
	result     string
	updateID   int64
	errorClass string // empty means the field must be absent
	attempt    int    // zero means the field must be absent
}

func TestMenuTerminalCallbackFailureLogContract(t *testing.T) {
	cases := []struct {
		name      string
		updateID  int64
		prepare   func(*testing.T, *fakeMenuStore, *fakeMenuTransport, *fakeMenuProfiles)
		wantErr   bool
		want      []expectedMenuLog
		assertRun func(*testing.T, *fakeMenuStore, *fakeMenuTransport, *fakeMenuProfiles)
	}{
		{
			name:     "transaction failure",
			updateID: 21,
			prepare: func(_ *testing.T, store *fakeMenuStore, _ *fakeMenuTransport, _ *fakeMenuProfiles) {
				store.transactErr = errors.New("database unavailable")
			},
			// The returned cause stays in the durable inbox; the poller owns its
			// attempt and terminal records (covered below), not the handler.
			wantErr: true,
		},
		{
			name:     "persistence failure inside transaction",
			updateID: 22,
			prepare: func(_ *testing.T, store *fakeMenuStore, _ *fakeMenuTransport, _ *fakeMenuProfiles) {
				store.advanceErr = errors.New("revision write failed")
			},
			wantErr: true,
		},
		{
			name:     "edit bad request",
			updateID: 23,
			prepare: func(t *testing.T, _ *fakeMenuStore, transport *fakeMenuTransport, _ *fakeMenuProfiles) {
				transport.editErr = decodeAPIError(t, http.StatusBadRequest, "Bad Request: message is not modified")
			},
			want: []expectedMenuLog{{
				level: "ERROR", msg: "telegram callback edit failed",
				stage: "callback_edit", result: "unconfirmed", updateID: 23, errorClass: "transport", attempt: 1,
			}},
		},
		{
			name:     "edit forbidden",
			updateID: 24,
			prepare: func(t *testing.T, _ *fakeMenuStore, transport *fakeMenuTransport, _ *fakeMenuProfiles) {
				transport.editErr = decodeAPIError(t, http.StatusForbidden, "Forbidden: bot was blocked by the user")
			},
			want: []expectedMenuLog{{
				level: "ERROR", msg: "telegram callback edit failed",
				stage: "callback_edit", result: "unconfirmed", updateID: 24, errorClass: "transport", attempt: 1,
			}},
		},
		{
			name:     "edit transport timeout",
			updateID: 25,
			prepare: func(_ *testing.T, _ *fakeMenuStore, transport *fakeMenuTransport, _ *fakeMenuProfiles) {
				transport.editErr = &transportError{Method: "editMessageText", Category: "timeout"}
			},
			want: []expectedMenuLog{{
				level: "ERROR", msg: "telegram callback edit failed",
				stage: "callback_edit", result: "unconfirmed", updateID: 25, errorClass: "transport", attempt: 2,
			}},
		},
		{
			name:     "deletion confirmation edit failure",
			updateID: 27,
			prepare: func(_ *testing.T, store *fakeMenuStore, transport *fakeMenuTransport, _ *fakeMenuProfiles) {
				store.button = MenuButton{Action: "delete_confirm", Target: "confirm"}
				transport.editErr = decodeAPIError(t, http.StatusBadRequest, "Bad Request: message is not modified")
			},
			want: []expectedMenuLog{{
				level: "ERROR", msg: "telegram callback edit failed",
				stage: "callback_edit", result: "unconfirmed", updateID: 27, errorClass: "transport", attempt: 1,
			}},
			assertRun: func(t *testing.T, _ *fakeMenuStore, transport *fakeMenuTransport, profiles *fakeMenuProfiles) {
				t.Helper()
				if !profiles.deleted || profiles.deleteCalls != 1 {
					t.Fatalf("deleted = %v, calls = %d, want the deletion request committed once",
						profiles.deleted, profiles.deleteCalls)
				}
				if transport.sendCalls != 1 {
					t.Fatalf("notices = %d, want one best-effort deletion notice", transport.sendCalls)
				}
			},
		},
		{
			name:     "acknowledgement failure with committed result",
			updateID: 26,
			prepare: func(_ *testing.T, store *fakeMenuStore, transport *fakeMenuTransport, _ *fakeMenuProfiles) {
				store.button = MenuButton{Action: "set_queue", Target: "queue:1.1"}
				transport.answerErr = errors.New("acknowledgement unavailable")
			},
			want: []expectedMenuLog{
				{
					level: "ERROR", msg: "telegram callback answer failed",
					stage: "callback_ack", result: "error", updateID: 26, errorClass: "transport", attempt: 1,
				},
				{
					level: "INFO", msg: "telegram callback applied",
					stage: "callback", result: "ok", updateID: 26,
				},
			},
			assertRun: func(t *testing.T, store *fakeMenuStore, transport *fakeMenuTransport, profiles *fakeMenuProfiles) {
				t.Helper()
				if profiles.applies != 1 || store.advanceCalls != 1 {
					t.Fatalf("applies = %d, advances = %d, want the change committed once despite the failed ack",
						profiles.applies, store.advanceCalls)
				}
				if transport.editCalls != 1 {
					t.Fatalf("edit calls = %d, want the committed result conveyed once", transport.editCalls)
				}
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var logs bytes.Buffer
			handler, store, transport, profiles := newFailureMenuHandler(t, new([]string), &logs)
			profiles.view.QuietHours = &QuietWindow{StartMinute: 22 * 60, EndMinute: 7 * 60}
			tc.prepare(t, store, transport, profiles)

			err := handler.Handle(context.Background(), failureMenuUpdate(tc.updateID))

			if tc.wantErr && err == nil {
				t.Fatal("expected the failure to surface for the inbox retry policy")
			}
			if !tc.wantErr && err != nil {
				t.Fatalf("terminal callback failure must not fail the handler: %v", err)
			}

			records := decodeMenuLogRecords(t, &logs)
			if len(records) != len(tc.want) {
				t.Fatalf("log records = %d, want exactly %d: %s", len(records), len(tc.want), logs.String())
			}
			for i, want := range tc.want {
				assertMenuLogRecord(t, i, records[i], want)
			}

			assertMenuLogRedacted(t, logs.String())
			if tc.assertRun != nil {
				tc.assertRun(t, store, transport, profiles)
			}
		})
	}
}

// TestMenuReturnedFailureLoggingIsPollerOwned proves the split for a failure
// that stays in the durable inbox: the handler logs nothing it returns, and the
// poller logs one bounded attempt record per retry plus exactly one terminal
// dropped record before acknowledging the update as failed.
func TestMenuReturnedFailureLoggingIsPollerOwned(t *testing.T) {
	var logs bytes.Buffer
	handler, store, _, _ := newFailureMenuHandler(t, new([]string), &logs)
	store.transactErr = errors.New("database unavailable")

	const updateID = int64(31)
	inbox := &failureRecordingInbox{
		recordingInbox: recordingInbox{entries: []InboxEntry{menuInboxEntry(t, failureMenuUpdate(updateID))}},
	}
	poller := newMenuPoller(t, inbox, handler, &logs, 2)

	if err := poller.ProcessPending(context.Background()); err == nil {
		t.Fatal("expected the first attempt to report the failure for retry")
	}
	if _, ok := inbox.failed[updateID]; ok {
		t.Fatalf("failed before retry exhaustion: %v", inbox.failed)
	}

	if err := poller.ProcessPending(context.Background()); err != nil {
		t.Fatalf("process pending after exhaustion: %v", err)
	}

	records := decodeMenuLogRecords(t, &logs)
	if got := menuLogRecordsWithMessage(records, "telegram callback failed"); len(got) != 0 {
		t.Fatalf("handler logged a returned failure %d times, want the poller to own it: %s", len(got), logs.String())
	}
	attempts := menuLogRecordsWithMessage(records, "telegram update handling failed")
	if len(attempts) != 2 {
		t.Fatalf("attempt records = %d, want one per attempt: %s", len(attempts), logs.String())
	}
	for i, want := range []int{1, 2} {
		assertMenuLogRecord(t, i, attempts[i], expectedMenuLog{
			level: "ERROR", msg: "telegram update handling failed",
			stage: "drain", result: "error", updateID: updateID, errorClass: "internal", attempt: want,
		})
	}
	dropped := menuLogRecordsWithMessage(records, "telegram update dropped after repeated failures")
	if len(dropped) != 1 {
		t.Fatalf("terminal dropped records = %d, want exactly 1: %s", len(dropped), logs.String())
	}
	assertMenuLogRecord(t, 0, dropped[0], expectedMenuLog{
		level: "ERROR", msg: "telegram update dropped after repeated failures",
		stage: "drain", result: "dropped", updateID: updateID, errorClass: "internal",
	})
	if got, ok := dropped[0]["attempts"].(float64); !ok || int(got) != 2 {
		t.Fatalf("terminal attempts = %v, want 2: %v", dropped[0]["attempts"], dropped[0])
	}
	if reason := inbox.failed[updateID]; reason != "handler failed: internal" {
		t.Fatalf("failure reason = %q, want the bounded handler class", reason)
	}
	if len(inbox.processed) != 0 {
		t.Fatalf("processed = %v, want MarkFailed instead of MarkProcessed", inbox.processed)
	}
	assertMenuLogRedacted(t, logs.String())
}

// TestMenuLocalEditFailureLoggingThroughPoller proves locally handled edit
// failures are logged exactly once at the handler boundary, and the poller
// records no failure or drop because the handler returns nil.
func TestMenuLocalEditFailureLoggingThroughPoller(t *testing.T) {
	cases := []struct {
		name      string
		prepare   func(*fakeMenuStore, *fakeMenuTransport)
		assertRun func(*testing.T, *fakeMenuTransport, *fakeMenuProfiles)
	}{
		{
			name: "callback edit",
			prepare: func(_ *fakeMenuStore, transport *fakeMenuTransport) {
				transport.editErr = decodeAPIError(t, http.StatusForbidden, "Forbidden: bot was blocked by the user")
			},
		},
		{
			name: "deletion confirmation edit",
			prepare: func(store *fakeMenuStore, transport *fakeMenuTransport) {
				store.button = MenuButton{Action: "delete_confirm", Target: "confirm"}
				transport.editErr = &transportError{Method: "editMessageText", Category: "timeout"}
			},
			assertRun: func(t *testing.T, transport *fakeMenuTransport, profiles *fakeMenuProfiles) {
				t.Helper()
				if !profiles.deleted || profiles.deleteCalls != 1 {
					t.Fatalf("deleted = %v, calls = %d, want the deletion request committed once",
						profiles.deleted, profiles.deleteCalls)
				}
				if transport.sendCalls != 1 {
					t.Fatalf("notices = %d, want one best-effort deletion notice", transport.sendCalls)
				}
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var logs bytes.Buffer
			handler, store, transport, profiles := newFailureMenuHandler(t, new([]string), &logs)
			tc.prepare(store, transport)

			const updateID = int64(41)
			inbox := &recordingInbox{entries: []InboxEntry{menuInboxEntry(t, failureMenuUpdate(updateID))}}
			poller := newMenuPoller(t, inbox, handler, &logs, 1)

			if err := poller.ProcessPending(context.Background()); err != nil {
				t.Fatalf("process pending: %v", err)
			}
			records := decodeMenuLogRecords(t, &logs)
			edits := menuLogRecordsWithMessage(records, "telegram callback edit failed")
			if len(edits) != 1 {
				t.Fatalf("edit failure records = %d, want exactly 1: %s", len(edits), logs.String())
			}
			assertMenuLogRecord(t, 0, edits[0], expectedMenuLog{
				level: "ERROR", msg: "telegram callback edit failed",
				stage: "callback_edit", result: "unconfirmed", updateID: updateID,
				errorClass: "transport", attempt: 1,
			})
			for _, message := range []string{
				"telegram update handling failed",
				"telegram update dropped after repeated failures",
			} {
				if got := menuLogRecordsWithMessage(records, message); len(got) != 0 {
					t.Fatalf("poller logged %q %d times for a locally handled failure: %s", message, len(got), logs.String())
				}
			}
			if len(inbox.processed) != 1 || inbox.processed[0] != updateID {
				t.Fatalf("processed = %v, want the local failure acknowledged as processed", inbox.processed)
			}
			assertMenuLogRedacted(t, logs.String())
			if tc.assertRun != nil {
				tc.assertRun(t, transport, profiles)
			}
		})
	}
}

// menuInboxEntry serializes one callback update exactly as the durable inbox
// stores it.
func menuInboxEntry(t *testing.T, update Update) InboxEntry {
	t.Helper()
	payload, err := json.Marshal(update)
	if err != nil {
		t.Fatalf("marshal menu update: %v", err)
	}
	return InboxEntry{UpdateID: update.UpdateID, Payload: payload}
}

func newMenuPoller(t *testing.T, inbox Inbox, handler Handler, logs *bytes.Buffer, maxAttempts int) *Poller {
	t.Helper()
	poller, err := NewPoller(PollerOptions{
		API:         &API{},
		Inbox:       inbox,
		Handler:     handler,
		Logger:      slog.New(slog.NewJSONHandler(logs, &slog.HandlerOptions{Level: slog.LevelDebug})),
		MaxAttempts: maxAttempts,
	})
	if err != nil {
		t.Fatalf("new poller: %v", err)
	}
	return poller
}

func menuLogRecordsWithMessage(records []map[string]any, message string) []map[string]any {
	var found []map[string]any
	for _, record := range records {
		if record["msg"] == message {
			found = append(found, record)
		}
	}
	return found
}

// menuLogSecrets are values from the callback fixtures that must never reach a
// log: handles, tokens, identity, schedule, quiet hours, and queue targets.
var menuLogSecrets = []string{
	failureHandle, rotatedHandle, failureCallback, failureToken, "menu-token",
	"Оксана", "olena_k", "minutes:30", "queue:1.1", "Тихі години",
}

func assertMenuLogRedacted(t *testing.T, output string) {
	t.Helper()
	for _, secret := range menuLogSecrets {
		if strings.Contains(output, secret) {
			t.Fatalf("log record leaks %q: %s", secret, output)
		}
	}
}

func decodeMenuLogRecords(t *testing.T, logs *bytes.Buffer) []map[string]any {
	t.Helper()
	text := strings.TrimSpace(logs.String())
	if text == "" {
		return nil
	}
	lines := strings.Split(text, "\n")
	records := make([]map[string]any, 0, len(lines))
	for i, line := range lines {
		var record map[string]any
		if err := json.Unmarshal([]byte(line), &record); err != nil {
			t.Fatalf("log line %d is not JSON: %v: %q", i, err, line)
		}
		records = append(records, record)
	}
	return records
}

func assertMenuLogRecord(t *testing.T, index int, record map[string]any, want expectedMenuLog) {
	t.Helper()
	if got := menuLogString(t, record, "level"); got != want.level {
		t.Fatalf("record %d level = %q, want %q: %v", index, got, want.level, record)
	}
	if got := menuLogString(t, record, "msg"); got != want.msg {
		t.Fatalf("record %d msg = %q, want %q: %v", index, got, want.msg, record)
	}
	if got := menuLogString(t, record, "stage"); got != want.stage {
		t.Fatalf("record %d stage = %q, want %q: %v", index, got, want.stage, record)
	}
	if got := menuLogString(t, record, "result"); got != want.result {
		t.Fatalf("record %d result = %q, want %q: %v", index, got, want.result, record)
	}
	gotUpdateID, ok := record["update_id"].(float64)
	if !ok || int64(gotUpdateID) != want.updateID {
		t.Fatalf("record %d update_id = %v, want %d: %v", index, record["update_id"], want.updateID, record)
	}
	if want.errorClass == "" {
		if _, exists := record["error_class"]; exists {
			t.Fatalf("record %d has an unexpected error_class: %v", index, record)
		}
	} else if got := menuLogString(t, record, "error_class"); got != want.errorClass {
		t.Fatalf("record %d error_class = %q, want %q: %v", index, got, want.errorClass, record)
	}
	if want.attempt == 0 {
		if _, exists := record["attempt"]; exists {
			t.Fatalf("record %d has an unexpected attempt: %v", index, record)
		}
	} else if got, ok := record["attempt"].(float64); !ok || int(got) != want.attempt {
		t.Fatalf("record %d attempt = %v, want %d: %v", index, record["attempt"], want.attempt, record)
	}
}

func menuLogString(t *testing.T, record map[string]any, key string) string {
	t.Helper()
	value, exists := record[key]
	if !exists {
		t.Fatalf("log record is missing %q: %v", key, record)
	}
	text, ok := value.(string)
	if !ok {
		t.Fatalf("log record %q is not a string: %v", key, value)
	}
	return text
}
