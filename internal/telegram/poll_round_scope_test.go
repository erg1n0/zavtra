package telegram

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync"
	"testing"
	"time"

	"energy-mk/internal/logging"
)

// newBatchedUpdatesServer answers each getUpdates call with one configured
// batch, so a poll round boundary is deterministic: the first call yields the
// two-update batch and the second yields the single-update batch.
func newBatchedUpdatesServer(t *testing.T, batches [][]Update) *httptest.Server {
	t.Helper()
	var mu sync.Mutex
	index := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		mu.Lock()
		batch := []Update{}
		if index < len(batches) {
			batch = batches[index]
			index++
		}
		mu.Unlock()
		_ = json.NewEncoder(w).Encode(map[string]any{"ok": true, "result": batch})
	}))
	t.Cleanup(server.Close)
	return server
}

// TestPollerPollRoundScopeIsSharedWithinOneRoundAndFreshAcrossRounds pins the
// long-polling root scope: each poll round derives exactly one server-generated
// trace id, nested dispatch and the round's poll/commit records reuse it, the
// next round starts a fresh one, and no update id, request id or job id leaks
// into the scope or the records.
func TestPollerPollRoundScopeIsSharedWithinOneRoundAndFreshAcrossRounds(t *testing.T) {
	const updateText = "secret-update-token"
	batches := [][]Update{
		{
			{UpdateID: 10, Message: &Message{Text: updateText}},
			{UpdateID: 11, Message: &Message{Text: updateText}},
		},
		{
			{UpdateID: 20, Message: &Message{Text: updateText}},
		},
	}
	server := newBatchedUpdatesServer(t, batches)
	api, err := NewAPI(server.URL, "test-token", server.Client())
	if err != nil {
		t.Fatalf("new api: %v", err)
	}
	inbox, _ := newTestInbox(t)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	type observedScope struct {
		traceID   string
		requestID string
		jobID     string
		updateID  int64
	}
	var (
		mu       sync.Mutex
		observed []observedScope
	)
	handler := HandlerFunc(func(handlerCtx context.Context, update Update) error {
		scope, _ := logging.ScopeFromContext(handlerCtx)
		mu.Lock()
		observed = append(observed, observedScope{
			traceID:   scope.TraceID,
			requestID: scope.RequestID,
			jobID:     scope.JobID,
			updateID:  update.UpdateID,
		})
		reached := len(observed)
		mu.Unlock()
		if reached == 3 {
			cancel()
		}
		return nil
	})

	var out bytes.Buffer
	poller, err := NewPoller(PollerOptions{
		API:         api,
		Inbox:       inbox,
		Handler:     handler,
		Logger:      slog.New(slog.NewJSONHandler(&out, &slog.HandlerOptions{Level: slog.LevelDebug})),
		Timeout:     time.Second,
		BaseBackoff: time.Hour,
	})
	if err != nil {
		t.Fatalf("new poller: %v", err)
	}
	if err := poller.Run(ctx); err != nil {
		t.Fatalf("run: %v", err)
	}

	mu.Lock()
	got := append([]observedScope(nil), observed...)
	mu.Unlock()
	if len(got) != 3 {
		t.Fatalf("handled updates = %d, want 3: %v", len(got), got)
	}
	for _, scope := range got {
		if scope.traceID == "" {
			t.Fatalf("update %d dispatched without a trace id: %v", scope.updateID, scope)
		}
		if scope.requestID != "" || scope.jobID != "" {
			t.Fatalf("poll scope carries sibling stamps: %v", scope)
		}
		for _, batch := range batches {
			for _, update := range batch {
				if scope.traceID == strconv.FormatInt(update.UpdateID, 10) {
					t.Fatalf("trace id equals an update id: %v", scope)
				}
			}
		}
	}
	if got[0].traceID != got[1].traceID {
		t.Fatalf("updates %d and %d in one round used different trace ids: %q/%q",
			got[0].updateID, got[1].updateID, got[0].traceID, got[1].traceID)
	}
	if got[2].traceID == got[0].traceID {
		t.Fatalf("round two reused the previous round trace id %q", got[2].traceID)
	}

	// The round's own poll and commit records must carry the same trace id as
	// the nested dispatch, so one trace id covers the whole round.
	decoder := json.NewDecoder(bytes.NewReader(out.Bytes()))
	var stages []string
	var traces []string
	for decoder.More() {
		var record map[string]any
		if err := decoder.Decode(&record); err != nil {
			t.Fatalf("decode record: %v", err)
		}
		if record["msg"] != logging.MsgTelegramPollCompleted {
			continue
		}
		if _, exists := record["update_id"]; exists {
			t.Fatalf("poll record exposes an update id: %v", record)
		}
		if record["component"] != "telegram" {
			t.Fatalf("poll record component = %v, want telegram", record["component"])
		}
		if _, exists := record["request_id"]; exists {
			t.Fatalf("poll record carries a request id: %v", record)
		}
		if _, exists := record["job_id"]; exists {
			t.Fatalf("poll record carries a job id: %v", record)
		}
		traceID, _ := record["trace_id"].(string)
		if traceID == "" {
			t.Fatalf("poll record has no trace id: %v", record)
		}
		stages = append(stages, record["stage"].(string))
		traces = append(traces, traceID)
	}
	wantStages := []string{"poll", "commit", "poll", "commit"}
	if len(stages) != len(wantStages) {
		t.Fatalf("poll records = %v, want stages %v", stages, wantStages)
	}
	for i, want := range wantStages {
		if stages[i] != want {
			t.Fatalf("poll record stages = %v, want %v", stages, wantStages)
		}
	}
	wantTraces := []string{got[0].traceID, got[0].traceID, got[2].traceID, got[2].traceID}
	for i, want := range wantTraces {
		if traces[i] != want {
			t.Fatalf("poll record traces = %v, want %v", traces, wantTraces)
		}
	}
	if bytes.Contains(out.Bytes(), []byte(updateText)) {
		t.Fatalf("poll records expose the update payload: %s", out.String())
	}
}
