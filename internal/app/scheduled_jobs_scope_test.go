package app

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"energy-mk/internal/config"
	"energy-mk/internal/logging"
)

// scopeBuffer is a concurrency-safe sink: the scheduled-jobs loop writes from
// its own goroutine while the test waits for records to appear.
type scopeBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *scopeBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *scopeBuffer) Strings() []string {
	b.mu.Lock()
	defer b.mu.Unlock()
	trimmed := strings.TrimSpace(b.buf.String())
	if trimmed == "" {
		return nil
	}
	return strings.Split(trimmed, "\n")
}

func (b *scopeBuffer) records(t *testing.T) []map[string]any {
	t.Helper()
	lines := b.Strings()
	out := make([]map[string]any, 0, len(lines))
	for _, line := range lines {
		var entry map[string]any
		if err := json.Unmarshal([]byte(line), &entry); err != nil {
			t.Fatalf("decode log record %q: %v", line, err)
		}
		out = append(out, entry)
	}
	return out
}

func (b *scopeBuffer) count(t *testing.T, msg string) int {
	t.Helper()
	count := 0
	for _, entry := range b.records(t) {
		if entry["msg"] == msg {
			count++
		}
	}
	return count
}

func TestRunScheduledJobsDerivesOneTracePerPass(t *testing.T) {
	f := newJobsFixture(t, config.Config{})
	sink := &scopeBuffer{}
	logger, err := logging.New(sink, "info")
	if err != nil {
		t.Fatal(err)
	}
	f.pipeline.logger = logger
	f.seedReferenceData(t)
	f.addUser(t, 1)
	f.addAnnouncement(t, "ann-1", f.clock.Now(), nil)

	ticks := make(chan time.Time)
	f.pipeline.scheduledTicks = func(time.Duration) (<-chan time.Time, func()) {
		return ticks, func() {}
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- f.pipeline.RunScheduledJobs(ctx) }()

	jobsWaitFor(t, func() bool { return f.announcementState(t, "ann-1") == "dispatching" })
	jobsWaitFor(t, func() bool { return sink.count(t, logging.MsgAnnouncementCommitted) == 1 })

	// A second due announcement exercises a distinct pass with its own scope.
	f.addAnnouncement(t, "ann-2", f.clock.Now(), nil)
	ticks <- f.clock.Now()
	jobsWaitFor(t, func() bool { return f.announcementState(t, "ann-2") == "dispatching" })
	jobsWaitFor(t, func() bool { return sink.count(t, logging.MsgAnnouncementCommitted) == 2 })
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("scheduled jobs: %v", err)
	}

	records := sink.records(t)
	var (
		jobIDs   []string
		traceIDs []string
	)
	for _, entry := range records {
		if entry["msg"] != logging.MsgAnnouncementCommitted {
			continue
		}
		if entry["component"] != "job" {
			t.Fatalf("dispatch record component = %v, want job: %+v", entry["component"], entry)
		}
		if _, ok := entry[logging.AttrRequestID]; ok {
			t.Fatalf("scheduled pass inherited a request stamp: %+v", entry)
		}
		jobID, _ := entry[logging.AttrJobID].(string)
		traceID, _ := entry[logging.AttrTraceID].(string)
		if !strings.HasPrefix(jobID, "scheduled_jobs-") || traceID == "" {
			t.Fatalf("scheduled pass scope = job %q trace %q, want one internal job and trace id", jobID, traceID)
		}
		jobIDs = append(jobIDs, jobID)
		traceIDs = append(traceIDs, traceID)
	}
	if len(jobIDs) != 2 || len(traceIDs) != 2 {
		t.Fatalf("dispatch records = %d, want two indexed passes", len(jobIDs))
	}
	if jobIDs[0] == jobIDs[1] || traceIDs[0] == traceIDs[1] {
		t.Fatalf("pass scopes reused: jobs %v traces %v", jobIDs, traceIDs)
	}
	for _, line := range sink.Strings() {
		if strings.Count(line, `"job_id"`) > 1 || strings.Count(line, `"trace_id"`) > 1 {
			t.Fatalf("pass record carries duplicate scope keys: %s", line)
		}
	}
}

func TestScheduledPassScopeCarriesIntoConcurrentDescendants(t *testing.T) {
	sink := &scopeBuffer{}
	logger, err := logging.New(sink, "info")
	if err != nil {
		t.Fatal(err)
	}
	pipeline := &Pipeline{logger: logger}
	passCtx := pipeline.scheduledPassContext(context.Background())
	scope, ok := logging.ScopeFromContext(passCtx)
	if !ok || scope.JobID == "" || scope.TraceID == "" {
		t.Fatalf("pass scope = %+v (present %v), want job and trace ids", scope, ok)
	}

	const children = 8
	start := make(chan struct{})
	var wg sync.WaitGroup
	for range children {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			logging.FromContext(passCtx, slog.New(slog.DiscardHandler)).
				With(logging.AttrJobID, "child-forged-id").
				Info("scheduled child record")
		}()
	}
	close(start)
	wg.Wait()

	for _, line := range sink.Strings() {
		if !strings.Contains(line, "scheduled child record") {
			continue
		}
		if strings.Count(line, `"job_id"`) != 1 || strings.Count(line, `"trace_id"`) != 1 {
			t.Fatalf("child record carries duplicate or missing scope keys: %s", line)
		}
		if !strings.Contains(line, scope.JobID) || !strings.Contains(line, scope.TraceID) {
			t.Fatalf("child record lost the pass scope: %s", line)
		}
	}
}
