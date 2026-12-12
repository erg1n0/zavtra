package app

import (
	"bytes"
	"context"
	"log/slog"
	"testing"
	"time"

	"energy-mk/internal/config"
	"energy-mk/internal/logging"
)

func TestDispatchLogsCommittedTransitionOnce(t *testing.T) {
	f := newJobsFixture(t, config.Config{})
	f.seedReferenceData(t)
	f.addUser(t, 1)
	f.addAnnouncement(t, "ann-private", f.clock.Now(), nil)
	logger, buf := captureAppOperational(t)
	f.pipeline.logger = logger
	for range 2 {
		if err := f.pipeline.DispatchAnnouncements(context.Background()); err != nil {
			t.Fatal(err)
		}
	}
	records := recordsForMessage(t, buf, logging.MsgAnnouncementCommitted)
	if len(records) != 1 || records[0]["action"] != "announcement.dispatch" || records[0]["count"] != float64(1) {
		t.Fatalf("dispatch records = %v", records)
	}
}

func TestDispatchLogsCommittedEmptyAudienceOnce(t *testing.T) {
	f := newJobsFixture(t, config.Config{})
	f.seedReferenceData(t)
	f.addAnnouncement(t, "ann-empty", f.clock.Now(), nil)
	logger, buf := captureAppOperational(t)
	f.pipeline.logger = logger
	for range 2 {
		if err := f.pipeline.DispatchAnnouncements(context.Background()); err != nil {
			t.Fatal(err)
		}
	}
	if state := f.announcementState(t, "ann-empty"); state != "completed" {
		t.Fatalf("announcement state = %q, want completed", state)
	}
	records := recordsForMessage(t, buf, logging.MsgAnnouncementCommitted)
	if len(records) != 1 || records[0]["level"] != "INFO" || records[0]["action"] != "announcement.dispatch" || records[0]["count"] != float64(0) {
		t.Fatalf("dispatch records = %v", records)
	}
}

func TestDispatchDoesNotLogExpiredAnnouncementAsDispatch(t *testing.T) {
	f := newJobsFixture(t, config.Config{})
	f.seedReferenceData(t)
	f.addUser(t, 1)
	expired := f.clock.Now()
	f.addAnnouncement(t, "ann-expired", expired.Add(-time.Hour), &expired)
	logger, buf := captureAppOperational(t)
	f.pipeline.logger = logger
	if err := f.pipeline.DispatchAnnouncements(context.Background()); err != nil {
		t.Fatal(err)
	}
	if state := f.announcementState(t, "ann-expired"); state != "completed" {
		t.Fatalf("announcement state = %q, want completed", state)
	}
	if records := recordsForMessage(t, buf, logging.MsgAnnouncementCommitted); len(records) != 0 {
		t.Fatalf("unexpected dispatch records for expired announcement: %v", records)
	}
}

func TestRetentionLogsPurgedRowsAtDebug(t *testing.T) {
	f := newJobsFixture(t, config.Config{})
	f.seedReferenceData(t)
	f.addUser(t, 1)
	f.addDelivery(t, 1, "sent", 181*24*time.Hour)
	var buf bytes.Buffer
	f.pipeline.logger = slog.New(slog.NewJSONHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug}))
	if err := f.pipeline.purgeRetention(context.Background()); err != nil {
		t.Fatal(err)
	}
	records := recordsForMessage(t, &buf, logging.MsgRetentionSummary)
	if len(records) != 1 || records[0]["count"] != float64(2) {
		t.Fatalf("retention records = %v", records)
	}
}
