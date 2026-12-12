package telegram

import (
	"context"
	"database/sql"
	"encoding/json"
	"strings"
	"testing"
)

func callbackTestUpdate(updateID int64) Update {
	return Update{
		UpdateID: updateID,
		CallbackQuery: &CallbackQuery{
			ID:   "cb-1",
			From: &User{ID: 42, FirstName: "Оксана", Username: "olena_k"},
			Message: &Message{
				MessageID: 77,
				Chat:      Chat{ID: 42, Type: "private"},
				Date:      1700000000,
			},
			Data: "v1:AbCdEfGhIjKlMnOp",
		},
	}
}

func callbackTestPayload(t *testing.T, update Update) []byte {
	t.Helper()
	payload, err := json.Marshal(update)
	if err != nil {
		t.Fatalf("marshal callback update: %v", err)
	}
	return payload
}

// TestPollerCallbackRestartBeforeCommitKeepsUpdatePending proves a callback
// update is not processed until the inbox row and offset commit together.
func TestPollerCallbackRestartBeforeCommitKeepsUpdatePending(t *testing.T) {
	inbox, db := newTestInbox(t)
	server := newUpdatesServer(t, callbackTestUpdate(20))
	handled := 0
	handler := HandlerFunc(func(_ context.Context, update Update) error {
		handled++
		if update.CallbackQuery == nil || update.CallbackQuery.Data != "v1:AbCdEfGhIjKlMnOp" {
			t.Errorf("handler update = %+v, want the callback query", update)
		}
		return nil
	})
	poller := newTestPoller(t, server, inbox, handler)
	ctx := context.Background()

	if _, err := db.ExecContext(ctx, `CREATE TRIGGER block_callback_offset BEFORE UPDATE ON telegram_offset BEGIN SELECT RAISE(ABORT, 'offset failure'); END`); err != nil {
		t.Fatalf("create trigger: %v", err)
	}
	if err := poller.PollOnce(ctx); err == nil {
		t.Fatal("expected the commit to fail while the offset update is blocked")
	}
	if handled != 0 {
		t.Fatalf("handled = %d, want no callback processing before the commit", handled)
	}
	if offset, err := inbox.Offset(ctx); err != nil || offset != 0 {
		t.Fatalf("offset = %d, %v; want 0 after a failed commit", offset, err)
	}
	if pending, err := inbox.Pending(ctx, 10); err != nil || len(pending) != 0 {
		t.Fatalf("pending = %d, %v; want nothing stored after a failed commit", len(pending), err)
	}

	if _, err := db.ExecContext(ctx, `DROP TRIGGER block_callback_offset`); err != nil {
		t.Fatalf("drop trigger: %v", err)
	}
	if err := poller.PollOnce(ctx); err != nil {
		t.Fatalf("poll after recovery: %v", err)
	}
	if handled != 1 {
		t.Fatalf("handled = %d, want exactly one callback after recovery", handled)
	}
	if offset, err := inbox.Offset(ctx); err != nil || offset != 21 {
		t.Fatalf("offset = %d, %v; want 21", offset, err)
	}
}

// TestPollerCallbackRestartAfterCommitProcessesOnceAndIgnoresDuplicateDrain
// proves a committed callback survives a restart and is not processed twice.
func TestPollerCallbackRestartAfterCommitProcessesOnceAndIgnoresDuplicateDrain(t *testing.T) {
	inbox, _ := newTestInbox(t)
	server := newUpdatesServer(t, callbackTestUpdate(20))
	ctx := context.Background()

	first := newTestPoller(t, server, inbox, HandlerFunc(func(context.Context, Update) error { return nil }))
	if _, err := first.FetchAndCommit(ctx); err != nil {
		t.Fatalf("fetch and commit: %v", err)
	}

	handled := 0
	restarted := newTestPoller(t, server, inbox, HandlerFunc(func(_ context.Context, update Update) error {
		handled++
		if update.CallbackQuery == nil || update.CallbackQuery.ID != "cb-1" {
			t.Errorf("handler update = %+v, want the committed callback", update)
		}
		return nil
	}))
	if err := restarted.ProcessPending(ctx); err != nil {
		t.Fatalf("process pending after restart: %v", err)
	}
	if handled != 1 {
		t.Fatalf("handled = %d, want the committed callback replayed once", handled)
	}
	if err := restarted.ProcessPending(ctx); err != nil {
		t.Fatalf("duplicate drain: %v", err)
	}
	if handled != 1 {
		t.Fatalf("handled = %d, want a duplicate drain to be harmless", handled)
	}
}

func TestPollerDrainsCallbackUpdatesInOrder(t *testing.T) {
	inbox, _ := newTestInbox(t)
	ctx := context.Background()
	if err := inbox.Commit(ctx, []Update{callbackTestUpdate(51), callbackTestUpdate(52)}, 53); err != nil {
		t.Fatalf("commit: %v", err)
	}
	var order []int64
	poller := newFailurePoller(t, inbox, HandlerFunc(func(_ context.Context, update Update) error {
		if update.CallbackQuery == nil {
			t.Errorf("update = %+v, want a callback query", update)
		}
		order = append(order, update.UpdateID)
		return nil
	}), 2)
	if err := poller.ProcessPending(ctx); err != nil {
		t.Fatalf("process pending: %v", err)
	}
	if len(order) != 2 || order[0] != 51 || order[1] != 52 {
		t.Fatalf("order = %v, want [51 52]", order)
	}
}

func TestPollerCallbackTerminalFailureIsRetained(t *testing.T) {
	inbox := &failureRecordingInbox{
		recordingInbox: recordingInbox{entries: []InboxEntry{{
			UpdateID: 40,
			Payload:  callbackTestPayload(t, callbackTestUpdate(40)),
		}}},
	}
	handler := HandlerFunc(func(context.Context, Update) error { return context.DeadlineExceeded })
	poller := newFailurePoller(t, inbox, handler, 2)
	ctx := context.Background()

	if err := poller.ProcessPending(ctx); err == nil {
		t.Fatal("expected the first callback attempt to report the failure")
	}
	if inbox.failed != nil {
		t.Fatalf("failed before retry exhaustion: %v", inbox.failed)
	}
	if err := poller.ProcessPending(ctx); err != nil {
		t.Fatalf("process pending after exhaustion: %v", err)
	}
	if reason := inbox.failed[40]; reason != "handler failed: deadline_exceeded" {
		t.Fatalf("failure reason = %q, want the bounded class", reason)
	}
}

// TestInboxRedactsCallbackPayloadAfterProcessing proves the durable inbox keeps
// no callback handle or identity once a callback update is acknowledged.
func TestInboxRedactsCallbackPayloadAfterProcessing(t *testing.T) {
	inbox, db := newTestInbox(t)
	ctx := context.Background()
	update := callbackTestUpdate(30)
	if err := inbox.Commit(ctx, []Update{update}, 31); err != nil {
		t.Fatalf("commit: %v", err)
	}
	if err := inbox.MarkProcessed(ctx, 30); err != nil {
		t.Fatalf("mark processed: %v", err)
	}

	var (
		payload   string
		processed sql.NullString
	)
	if err := db.QueryRowContext(ctx, `
SELECT payload, processed_at FROM inbox_updates WHERE update_id = 30`).
		Scan(&payload, &processed); err != nil {
		t.Fatalf("read inbox row: %v", err)
	}
	if payload != inboxRedactedPayload {
		t.Fatalf("payload = %q, want %q", payload, inboxRedactedPayload)
	}
	for _, forbidden := range []string{"v1:AbCdEfGhIjKlMnOp", "cb-1", "Оксана", "olena_k", "777"} {
		if strings.Contains(payload, forbidden) {
			t.Fatalf("redacted payload retains %q", forbidden)
		}
	}
	if !processed.Valid {
		t.Fatal("processed_at is null, want the callback acknowledged")
	}
	if pending, err := inbox.Pending(ctx, 10); err != nil || len(pending) != 0 {
		t.Fatalf("pending = %d, %v; want the callback drained", len(pending), err)
	}
}

type redactAfterPendingInbox struct {
	*SQLInbox
	db       *sql.DB
	updateID int64
	redacted bool
}

func (i *redactAfterPendingInbox) Pending(ctx context.Context, limit int) ([]InboxEntry, error) {
	entries, err := i.SQLInbox.Pending(ctx, limit)
	if err != nil || i.redacted {
		return entries, err
	}
	i.redacted = true
	_, err = i.db.ExecContext(ctx, `UPDATE inbox_updates SET processed_at = ?, payload = ? WHERE update_id = ?`,
		"2026-11-17T12:00:01Z", inboxRedactedPayload, i.updateID)
	return entries, err
}

func TestPollerReloadsCallbackAfterDeletionRedaction(t *testing.T) {
	ctx := context.Background()
	inbox, db := newTestInbox(t)
	callback := callbackTestUpdate(44)
	if err := inbox.Commit(ctx, []Update{callback}, 45); err != nil {
		t.Fatal(err)
	}
	// Deletion completes after Pending returned its batch, before this callback's turn.
	racingInbox := &redactAfterPendingInbox{SQLInbox: inbox, db: db, updateID: callback.UpdateID}
	handlerCalls := 0
	poller := newTestPoller(t, newUpdatesServer(t), racingInbox, HandlerFunc(func(context.Context, Update) error {
		handlerCalls++
		return nil
	}))
	if err := poller.ProcessPending(ctx); err != nil {
		t.Fatalf("process pending: %v", err)
	}
	if handlerCalls != 0 {
		t.Fatalf("handler calls = %d, want no dispatch of redacted callback", handlerCalls)
	}
	var payload string
	if err := db.QueryRowContext(ctx, `SELECT payload FROM inbox_updates WHERE update_id = ?`, callback.UpdateID).Scan(&payload); err != nil {
		t.Fatal(err)
	}
	if payload != inboxRedactedPayload {
		t.Fatalf("payload = %q, want redacted", payload)
	}
}
