package app

import (
	"bytes"
	"context"
	"log/slog"
	"testing"

	"energy-mk/internal/logging"
)

func TestUnchangedRefreshEmitsNoRevisionOrInfoChange(t *testing.T) {
	f := newReliabilityFixture(t)
	var out bytes.Buffer
	f.poller.logger = slog.New(slog.NewJSONHandler(&out, &slog.HandlerOptions{Level: slog.LevelDebug}))
	scope := RefreshScope{Region: "mykolaiv"}
	if round := f.poller.PollScope(context.Background(), scope); round.Err != nil {
		t.Fatal(round.Err)
	}
	out.Reset()
	if round := f.poller.PollScope(context.Background(), scope); round.Err != nil {
		t.Fatal(round.Err)
	}
	if records := recordsForMessage(t, &out, logging.MsgScheduleRevision); len(records) != 0 {
		t.Fatalf("unchanged revision: %v", records)
	}
	if records := recordsForMessage(t, &out, logging.MsgContentChanged); len(records) != 0 {
		t.Fatalf("unchanged info transition: %v", records)
	}
}
