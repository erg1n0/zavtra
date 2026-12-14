package app

import (
	"bytes"
	"context"
	"log/slog"
	"strings"
	"testing"
	"time"

	"energy-mk/internal/config"
	"energy-mk/internal/logging"
	"energy-mk/internal/store"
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

func TestDispatchStateIndependentOfDiagnosticSink(t *testing.T) {
	for name, logger := range map[string]*slog.Logger{
		"normal":     slog.New(slog.NewJSONHandler(&bytes.Buffer{}, nil)),
		"error-only": slog.New(slog.NewJSONHandler(&bytes.Buffer{}, &slog.HandlerOptions{Level: slog.LevelError})),
		"broken":     slog.New(&isolationErrorHandler{}),
	} {
		t.Run(name, func(t *testing.T) {
			f := newJobsFixture(t, config.Config{})
			f.seedReferenceData(t)
			f.addUser(t, 1)
			f.addAnnouncement(t, "audience", f.clock.Now(), nil)
			f.pipeline.logger = logger
			for range 2 {
				if err := f.pipeline.DispatchAnnouncements(context.Background()); err != nil {
					t.Fatal(err)
				}
			}
			var recipients int
			if err := f.db.QueryRow(`SELECT COUNT(*) FROM announcement_recipients`).Scan(&recipients); err != nil || recipients != 1 {
				t.Fatalf("recipient ledger = %d, error = %v", recipients, err)
			}
			if state := f.announcementState(t, "audience"); state != "dispatching" {
				t.Fatalf("announcement state = %q", state)
			}
		})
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

func withRetentionSinks(t *testing.T, run func(*testing.T, *jobsFixture, *bytes.Buffer)) {
	t.Helper()
	for _, sink := range []string{"json", "broken"} {
		t.Run(sink, func(t *testing.T) {
			f := newJobsFixture(t, config.Config{})
			f.seedReferenceData(t)
			f.addUser(t, 1)
			f.addDelivery(t, 1, "sent", 181*day)
			if sink == "broken" {
				f.pipeline.logger = slog.New(&isolationErrorHandler{})
				run(t, f, nil)
				return
			}
			var buf bytes.Buffer
			logger, err := logging.New(&buf, "debug", "json")
			if err != nil {
				t.Fatal(err)
			}
			f.pipeline.logger = logger
			run(t, f, &buf)
		})
	}
}

func TestRetentionPartialCommitIndependentOfSink(t *testing.T) {
	withRetentionSinks(t, func(t *testing.T, f *jobsFixture, buf *bytes.Buffer) {
		if _, err := f.db.Exec(`INSERT INTO transient_confirmations(chat_id,user_id,expires_at) VALUES (1,1,?)`, formatTime(f.clock.Now())); err != nil {
			t.Fatal(err)
		}
		// Fail the second auxiliary statement after a tentative deletion.
		if _, err := f.db.Exec(`DROP TABLE aggregates`); err != nil {
			t.Fatal(err)
		}
		f.pipeline.retentionBacklog = true
		err := f.pipeline.purgeRetention(context.Background())
		if err == nil || store.StorageClass(err) != "internal" || !f.pipeline.retentionBacklog ||
			f.count(t, `SELECT count(*) FROM deliveries`) != 0 || f.count(t, `SELECT count(*) FROM transient_confirmations`) != 1 {
			t.Fatal("partial failure changed commit, rollback, error or scheduling semantics")
		}
		if buf == nil {
			return
		}
		records := recordsForMessage(t, buf, logging.MsgRetentionSummary)
		if len(records) != 2 || records[0]["outcome"] != "committed" || records[0]["affected_rows"] != float64(2) ||
			records[1]["stage"] != "auxiliary" || records[1]["outcome"] != "failed" || records[1]["error_class"] != "internal" ||
			records[1]["affected_rows"] != nil || records[1]["budget_saturated"] != nil ||
			len(recordsForMessage(t, buf, logging.MsgRetentionPurgeFailed)) != 1 || strings.Contains(buf.String(), "aggregates") {
			t.Fatalf("wrong partial commit records: %v", records)
		}
	})
}

func TestRetentionScheduledPhasesIndependentOfSink(t *testing.T) {
	withRetentionSinks(t, func(t *testing.T, f *jobsFixture, buf *bytes.Buffer) {
		ctx := context.Background()
		if _, err := f.db.Exec(`INSERT INTO settings(key,value,updated_at) VALUES (?,?,?)`,
			settingDeliveryDays, "private-invalid", formatTime(f.clock.Now())); err != nil {
			t.Fatal(err)
		}
		if err := store.ReserveSourceHistoryAttempt(ctx, f.db, store.SourceHistoryAttempt{
			ID: "private-attempt", GroupID: "private-group", Source: "official", Region: "mykolaiv",
			Endpoint: "gpv", Ordinal: 1, StartedAt: f.clock.Now().Add(-31 * day), Coordinator: true,
		}); err != nil {
			t.Fatal(err)
		}
		// Exactly 256 mutations, with nothing left: saturation cannot prove backlog.
		if _, err := f.db.Exec(`WITH RECURSIVE seq(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM seq WHERE i<254)
				INSERT INTO transient_confirmations(chat_id,user_id,expires_at) SELECT i,1,? FROM seq`, formatTime(f.clock.Now())); err != nil {
			t.Fatal(err)
		}
		for _, saturated := range []bool{true, false} {
			f.pipeline.cleanupSourceHistory(ctx, f.clock.Now())
			if err := f.pipeline.purgeRetention(ctx); err != nil {
				t.Fatal(err)
			}
			if f.pipeline.retentionBacklog != saturated || f.count(t, `SELECT count(*) FROM source_attempts`) != 0 ||
				f.count(t, `SELECT count(*) FROM transient_confirmations`) != 0 || f.count(t, `SELECT count(*) FROM deliveries`) != 0 {
				t.Fatal("wrong schedule decision or retained rows")
			}
		}
		if buf == nil {
			return
		}
		records := recordsForMessage(t, buf, logging.MsgRetentionSummary)
		if len(records) != 6 || len(recordsForMessage(t, buf, logging.MsgRetentionOverrideMalformed)) != 2 ||
			strings.Contains(buf.String(), "private-") || strings.Contains(buf.String(), "backlog") {
			t.Fatalf("unexpected retention records: %v", records)
		}
		for i, rows := range []float64{1, 2, 254, 0, 0, 0} {
			stage := []string{"source_history", "notification", "auxiliary"}[i%3]
			r := records[i]
			if r["stage"] != stage || r["affected_rows"] != rows || r["outcome"] != "committed" || r["duration_ms"] == nil {
				t.Fatalf("phase %d: %v", i, r)
			}
		}
		if records[2]["budget_saturated"] != true || records[5]["budget_saturated"] != false {
			t.Fatalf("wrong budget decisions: %v", records)
		}
	})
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
	if len(records) != 2 || records[0]["stage"] != "notification" || records[0]["affected_rows"] != float64(2) ||
		records[1]["stage"] != "auxiliary" || records[1]["affected_rows"] != float64(0) {
		t.Fatalf("retention records = %v", records)
	}
	for _, r := range records {
		if r["operation"] != "retention" || r["outcome"] != "committed" || r["duration_ms"] == nil || r["level"] != "DEBUG" {
			t.Fatalf("incomplete phase = %v", r)
		}
	}
}
