package scheduler_test

import (
	"context"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"energy-mk/internal/clock"
	"energy-mk/internal/logging"
	"energy-mk/internal/scheduler"
)

// interleavedJob blocks until the test releases both jobs, then emits from a
// child goroutine so request and job records genuinely interleave.
type interleavedJob struct {
	name    string
	entered chan struct{}
	release chan struct{}
	done    chan struct{}
}

func (j *interleavedJob) Run(ctx context.Context, _ scheduler.Cycle) error {
	log := logging.FromContext(ctx, slog.New(slog.DiscardHandler))
	log.Info("job entered", "probe", j.name)
	j.entered <- struct{}{}
	<-j.release
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		log.Info("job child record", "probe", j.name)
	}()
	wg.Wait()
	j.done <- struct{}{}
	return nil
}

func TestSchedulerAndRequestScopesInterleaveWithoutSiblingStamps(t *testing.T) {
	sink := &captureSink{}
	log := slog.New(newCaptureHandler(sink))
	poll := &interleavedJob{name: "poll", entered: make(chan struct{}, 1), release: make(chan struct{}), done: make(chan struct{}, 1)}
	eval := &interleavedJob{name: "eval", entered: make(chan struct{}, 1), release: make(chan struct{}), done: make(chan struct{}, 1)}
	fake := clock.NewFakeClock(time.Now().UTC().Truncate(time.Second))
	sched, err := scheduler.New(scheduler.Options{
		DB:        openDB(t),
		Poller:    poll,
		Evaluator: eval,
		Owner:     "race-owner",
		Logger:    log,
		Clock:     fake,
		Timers:    fake,
	})
	if err != nil {
		t.Fatal(err)
	}
	cancel, _ := startScheduler(t, sched)
	<-poll.entered
	<-eval.entered

	handler := logging.Middleware(log, logging.NewHealth(), logging.ComponentHTTP, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		logging.FromContext(r.Context(), log).Info("http handled", "probe", "http")
		w.WriteHeader(http.StatusNoContent)
	}))
	var requests sync.WaitGroup
	for range 8 {
		requests.Add(1)
		go func() {
			defer requests.Done()
			req := httptest.NewRequest(http.MethodGet, "/healthz", nil)
			req.Header.Set("X-Request-ID", "external-forged-id")
			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, req)
			if got := rec.Header().Get("X-Request-ID"); got == "external-forged-id" || got == "" {
				t.Errorf("response request id = %q", got)
			}
		}()
	}
	requests.Wait()
	close(poll.release)
	close(eval.release)
	<-poll.done
	<-eval.done
	cancel()

	entries := sink.snapshot()
	jobIDs := map[string]any{}
	for _, entry := range entries {
		if entry.msg == "job entered" {
			if entry.attr(logging.AttrJobID) == nil || entry.attr(logging.AttrTraceID) == nil {
				t.Fatalf("job record lacks scope: %+v", entry)
			}
			if entry.attr(logging.AttrRequestID) != nil {
				t.Fatalf("job record inherited a request stamp: %+v", entry)
			}
			jobIDs[entry.attr("probe").(string)] = entry.attr(logging.AttrJobID)
		}
	}
	if jobIDs["poll"] == jobIDs["eval"] || jobIDs["poll"] == nil || jobIDs["eval"] == nil {
		t.Fatalf("job scopes = %+v, want distinct poll and eval ids", jobIDs)
	}
	for _, entry := range entries {
		switch entry.msg {
		case "job child record":
			probe := entry.attr("probe").(string)
			if entry.attr(logging.AttrJobID) != jobIDs[probe] || entry.attr(logging.AttrTraceID) == nil {
				t.Fatalf("child record scope = %+v, want parent %v", entry, jobIDs[probe])
			}
		case "http handled":
			requestID, _ := entry.attr(logging.AttrRequestID).(string)
			if requestID == "" || requestID == "external-forged-id" {
				t.Fatalf("http record request scope = %+v, want an internally generated id", entry)
			}
			if entry.attr(logging.AttrJobID) != nil || entry.attr(logging.AttrTraceID) != nil {
				t.Fatalf("http record inherited a job or trace stamp: %+v", entry)
			}
		}
	}
}
