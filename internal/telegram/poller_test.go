package telegram

import (
	"context"
	"database/sql"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"energy-mk/internal/clock"
	"energy-mk/internal/store"
)

func newTestInbox(t *testing.T) (*SQLInbox, *sql.DB) {
	t.Helper()
	db, err := store.Open(context.Background(), t.TempDir()+"/test.db")
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	inbox, err := NewSQLInbox(db, clock.NewFakeClock(time.Date(2026, 11, 17, 12, 0, 0, 0, time.UTC)))
	if err != nil {
		t.Fatalf("new inbox: %v", err)
	}
	return inbox, db
}

func TestInboxCommitStoresUpdatesAndOffsetTogether(t *testing.T) {
	inbox, _ := newTestInbox(t)
	ctx := context.Background()
	updates := []Update{{UpdateID: 10}, {UpdateID: 11}}
	if err := inbox.Commit(ctx, updates, 12); err != nil {
		t.Fatalf("commit: %v", err)
	}
	offset, err := inbox.Offset(ctx)
	if err != nil {
		t.Fatalf("offset: %v", err)
	}
	if offset != 12 {
		t.Fatalf("offset = %d, want 12", offset)
	}
	pending, err := inbox.Pending(ctx, 10)
	if err != nil {
		t.Fatalf("pending: %v", err)
	}
	if len(pending) != 2 {
		t.Fatalf("pending = %d updates, want 2", len(pending))
	}
}

func TestInboxFailedOffsetUpdateRollsBackStoredUpdate(t *testing.T) {
	inbox, db := newTestInbox(t)
	ctx := context.Background()
	if _, err := db.ExecContext(ctx, `CREATE TRIGGER block_offset BEFORE UPDATE ON telegram_offset BEGIN SELECT RAISE(ABORT, 'offset failure'); END`); err != nil {
		t.Fatalf("create trigger: %v", err)
	}
	if err := inbox.Commit(ctx, []Update{{UpdateID: 5}}, 6); err == nil {
		t.Fatal("expected commit to fail while the offset update is blocked")
	}
	offset, err := inbox.Offset(ctx)
	if err != nil {
		t.Fatalf("offset: %v", err)
	}
	if offset != 0 {
		t.Fatalf("offset = %d, want 0 after a failed commit", offset)
	}
	pending, err := inbox.Pending(ctx, 10)
	if err != nil {
		t.Fatalf("pending: %v", err)
	}
	if len(pending) != 0 {
		t.Fatalf("pending = %d updates, want none after rollback", len(pending))
	}
	if _, err := db.ExecContext(ctx, `DROP TRIGGER block_offset`); err != nil {
		t.Fatalf("drop trigger: %v", err)
	}
	if err := inbox.Commit(ctx, []Update{{UpdateID: 5}}, 6); err != nil {
		t.Fatalf("commit after recovery: %v", err)
	}
	if offset, _ = inbox.Offset(ctx); offset != 6 {
		t.Fatalf("offset = %d, want 6 after recovery", offset)
	}
}

func TestInboxMarkProcessedIsIdempotent(t *testing.T) {
	inbox, _ := newTestInbox(t)
	ctx := context.Background()
	if err := inbox.Commit(ctx, []Update{{UpdateID: 3}}, 4); err != nil {
		t.Fatalf("commit: %v", err)
	}
	for range 2 {
		if err := inbox.MarkProcessed(ctx, 3); err != nil {
			t.Fatalf("mark processed: %v", err)
		}
	}
	pending, err := inbox.Pending(ctx, 10)
	if err != nil {
		t.Fatalf("pending: %v", err)
	}
	if len(pending) != 0 {
		t.Fatalf("pending = %d, want 0", len(pending))
	}
}

type fakeUpdatesServer struct {
	mu         sync.Mutex
	updates    []Update
	offsets    []int64
	server     *httptest.Server
	failStatus int
}

func newUpdatesServer(t *testing.T, updates ...Update) *fakeUpdatesServer {
	t.Helper()
	fake := &fakeUpdatesServer{updates: updates}
	fake.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Offset int64 `json:"offset"`
		}
		_ = json.NewDecoder(r.Body).Decode(&body)
		fake.mu.Lock()
		status := fake.failStatus
		fake.mu.Unlock()
		if status != 0 {
			w.WriteHeader(status)
			_ = json.NewEncoder(w).Encode(map[string]any{"ok": false, "error_code": status, "description": "injected failure"})
			return
		}
		fake.mu.Lock()
		fake.offsets = append(fake.offsets, body.Offset)
		result := []Update{}
		for _, update := range fake.updates {
			if update.UpdateID >= body.Offset {
				result = append(result, update)
			}
		}
		fake.mu.Unlock()
		_ = json.NewEncoder(w).Encode(map[string]any{"ok": true, "result": result})
	}))
	t.Cleanup(fake.server.Close)
	return fake
}

func newTestPoller(t *testing.T, server *fakeUpdatesServer, inbox Inbox, handler Handler) *Poller {
	t.Helper()
	api, err := NewAPI(server.server.URL, "test-token", server.server.Client())
	if err != nil {
		t.Fatalf("new api: %v", err)
	}
	poller, err := NewPoller(PollerOptions{API: api, Inbox: inbox, Handler: handler, Timeout: time.Second})
	if err != nil {
		t.Fatalf("new poller: %v", err)
	}
	return poller
}

func TestPollerCommitsBeforeProcessing(t *testing.T) {
	inbox, _ := newTestInbox(t)
	server := newUpdatesServer(t, Update{UpdateID: 10, Message: &Message{Text: "/help"}})
	var handlerSawOffset int64
	handler := HandlerFunc(func(ctx context.Context, update Update) error {
		handlerSawOffset, _ = inbox.Offset(ctx)
		return nil
	})
	poller := newTestPoller(t, server, inbox, handler)
	if err := poller.PollOnce(context.Background()); err != nil {
		t.Fatalf("poll once: %v", err)
	}
	if handlerSawOffset != 11 {
		t.Fatalf("handler saw offset %d, want the committed 11", handlerSawOffset)
	}
}

func TestPollerRecoversAfterFailedOffsetUpdate(t *testing.T) {
	inbox, db := newTestInbox(t)
	server := newUpdatesServer(t, Update{UpdateID: 10, Message: &Message{Text: "/help"}})
	handled := 0
	handler := HandlerFunc(func(context.Context, Update) error { handled++; return nil })
	poller := newTestPoller(t, server, inbox, handler)
	ctx := context.Background()
	if _, err := db.ExecContext(ctx, `CREATE TRIGGER block_offset BEFORE UPDATE ON telegram_offset BEGIN SELECT RAISE(ABORT, 'offset failure'); END`); err != nil {
		t.Fatalf("create trigger: %v", err)
	}
	if err := poller.PollOnce(ctx); err == nil {
		t.Fatal("expected a failed poll while the offset update is blocked")
	}
	if handled != 0 {
		t.Fatalf("handled = %d, want no processing before the offset commits", handled)
	}
	if offset, _ := inbox.Offset(ctx); offset != 0 {
		t.Fatalf("offset = %d, want 0", offset)
	}
	if _, err := db.ExecContext(ctx, `DROP TRIGGER block_offset`); err != nil {
		t.Fatalf("drop trigger: %v", err)
	}
	if err := poller.PollOnce(ctx); err != nil {
		t.Fatalf("poll after recovery: %v", err)
	}
	if handled != 1 {
		t.Fatalf("handled = %d, want exactly 1", handled)
	}
}

func TestPollerRestartAfterInboxCommitProcessesPending(t *testing.T) {
	inbox, _ := newTestInbox(t)
	server := newUpdatesServer(t, Update{UpdateID: 10, Message: &Message{Text: "/help"}})
	ctx := context.Background()
	first := newTestPoller(t, server, inbox, HandlerFunc(func(context.Context, Update) error { return nil }))
	if _, err := first.FetchAndCommit(ctx); err != nil {
		t.Fatalf("fetch and commit: %v", err)
	}
	// Simulate a restart: a new poller drains the durable inbox.
	handled := 0
	restarted := newTestPoller(t, server, inbox, HandlerFunc(func(context.Context, Update) error { handled++; return nil }))
	if err := restarted.ProcessPending(ctx); err != nil {
		t.Fatalf("process pending: %v", err)
	}
	if handled != 1 {
		t.Fatalf("handled = %d, want the committed update replayed once", handled)
	}
	if pending, _ := inbox.Pending(ctx, 10); len(pending) != 0 {
		t.Fatalf("pending = %d, want 0 after restart recovery", len(pending))
	}
}

func TestPollerDoesNotReprocessAcknowledgedUpdates(t *testing.T) {
	inbox, _ := newTestInbox(t)
	server := newUpdatesServer(t, Update{UpdateID: 10, Message: &Message{Text: "/help"}})
	handled := 0
	poller := newTestPoller(t, server, inbox, HandlerFunc(func(context.Context, Update) error { handled++; return nil }))
	ctx := context.Background()
	for i := range 2 {
		if err := poller.PollOnce(ctx); err != nil {
			t.Fatalf("poll %d: %v", i, err)
		}
	}
	if handled != 1 {
		t.Fatalf("handled = %d, want 1 for an acknowledged update", handled)
	}
}

func TestPollerRetriesAFailedHandlerAndKeepsTheUpdatePending(t *testing.T) {
	inbox, _ := newTestInbox(t)
	server := newUpdatesServer(t, Update{UpdateID: 10, Message: &Message{Text: "/help"}})
	calls := 0
	handler := HandlerFunc(func(context.Context, Update) error {
		calls++
		if calls == 1 {
			return context.DeadlineExceeded
		}
		return nil
	})
	poller := newTestPoller(t, server, inbox, handler)
	ctx := context.Background()
	if err := poller.PollOnce(ctx); err == nil {
		t.Fatal("expected the first poll to report the handler failure")
	}
	if pending, _ := inbox.Pending(ctx, 10); len(pending) != 1 {
		t.Fatalf("pending = %d, want the failed update retained", len(pending))
	}
	if err := poller.PollOnce(ctx); err != nil {
		t.Fatalf("second poll: %v", err)
	}
	if calls != 2 {
		t.Fatalf("handler calls = %d, want 2", calls)
	}
	if pending, _ := inbox.Pending(ctx, 10); len(pending) != 0 {
		t.Fatalf("pending = %d, want 0 after a successful retry", len(pending))
	}
}
