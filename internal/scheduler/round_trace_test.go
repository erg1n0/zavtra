package scheduler_test

import (
	"log/slog"
	"testing"
	"time"

	"energy-mk/internal/clock"
	"energy-mk/internal/scheduler"
)

func TestRoundCompletionUsesBoundedDebugSummary(t *testing.T) {
	fake := clock.NewFakeClock(time.Now().UTC())
	sink := &captureSink{}
	s, err := scheduler.New(scheduler.Options{DB: openDB(t), Poller: newRecorder(), Owner: "trace-owner", Logger: slog.New(newCaptureHandler(sink)), Clock: fake, Timers: fake})
	if err != nil {
		t.Fatal(err)
	}
	startScheduler(t, s)
	entry := sink.waitFor(t, func(e logEntry) bool { return e.msg == "job round completed" })
	if entry.level != slog.LevelDebug || entry.attr("component") != "scheduler" || entry.attr("stage") != "job" || entry.attr("job_id") == nil || entry.attr("duration_ms") == nil {
		t.Fatalf("unexpected summary: %+v", entry)
	}
}
