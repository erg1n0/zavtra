package app

import (
	"bytes"
	"context"
	"log/slog"
	"testing"

	"energy-mk/internal/config"
)

func TestAlertEvaluationAndDeliveryIndependentOfDiagnosticSink(t *testing.T) {
	for _, broken := range []bool{false, true} {
		name := "error-only"
		var handler *isolationErrorHandler
		logger := slog.New(slog.NewJSONHandler(&bytes.Buffer{}, &slog.HandlerOptions{Level: slog.LevelError}))
		if broken {
			name = "failing"
			handler = &isolationErrorHandler{}
			logger = slog.New(handler)
		}
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			f := newPipelineFixtureWithLogger(t, logger)
			if err := f.pipe.PollRound(ctx); err != nil {
				t.Fatalf("poll: %v", err)
			}
			before := 0
			if handler != nil {
				before = handler.count()
			}
			if err := f.pipe.Evaluate(ctx); err != nil {
				t.Fatalf("evaluate: %v", err)
			}
			if handler != nil && handler.count() == before {
				t.Fatal("evaluation did not reach failing diagnostic sink")
			}
			if got := f.count(`SELECT COUNT(*) FROM intents i JOIN deliveries d ON d.intent_id=i.id WHERE i.kind='prewarning' AND i.state='pending' AND d.state='pending'`); got != 1 {
				t.Fatalf("pending prewarning deliveries = %d, want 1", got)
			}
			if got := f.count(`SELECT COUNT(*) FROM settings WHERE key='alert_last_evaluation'`); got != 1 {
				t.Fatalf("evaluation checkpoints = %d, want 1", got)
			}
			if err := f.pipe.Deliver(ctx); err != nil {
				t.Fatalf("deliver: %v", err)
			}
			if got := len(f.fake.sent()); got != 1 {
				t.Fatalf("sent messages = %d, want 1", got)
			}
			if got := f.count(`SELECT COUNT(*) FROM deliveries WHERE state='sent'`); got != 1 {
				t.Fatalf("sent deliveries = %d, want 1", got)
			}
		})
	}
}

func TestAnnouncementDispatchAndEmptyAudienceIndependentOfDiagnosticSink(t *testing.T) {
	for _, broken := range []bool{false, true} {
		for _, audience := range []bool{false, true} {
			name := "error-only"
			var handler *isolationErrorHandler
			logger := slog.New(slog.NewJSONHandler(&bytes.Buffer{}, &slog.HandlerOptions{Level: slog.LevelError}))
			if broken {
				name = "failing"
				handler = &isolationErrorHandler{}
				logger = slog.New(handler)
			}
			if audience {
				name += "/audience"
			} else {
				name += "/empty"
			}
			t.Run(name, func(t *testing.T) {
				f := newJobsFixture(t, config.Config{})
				f.seedReferenceData(t)
				if audience {
					f.addUser(t, 1)
				}
				f.addAnnouncement(t, "ann", f.clock.Now(), nil)
				f.pipeline.logger = logger
				for range 2 {
					if err := f.pipeline.DispatchAnnouncements(context.Background()); err != nil {
						t.Fatalf("dispatch: %v", err)
					}
				}
				if handler != nil && handler.count() == 0 {
					t.Fatal("dispatch did not reach failing diagnostic sink")
				}
				state, outcome, count := "completed", "no_recipients", 0
				if audience {
					state, outcome, count = "dispatching", "started", 1
				}
				if got := f.announcementState(t, "ann"); got != state {
					t.Errorf("state = %q, want %q", got, state)
				}
				for _, table := range []string{"announcement_recipients", "intents", "deliveries"} {
					if got := f.count(t, `SELECT COUNT(*) FROM `+table); got != count {
						t.Errorf("%s = %d, want %d", table, got, count)
					}
				}
				if got := f.count(t, `SELECT COUNT(*) FROM audit_log WHERE action='announcement.dispatch' AND outcome=? AND subject_ref='ann'`, outcome); got != 1 {
					t.Errorf("dispatch audit rows = %d, want 1", got)
				}
				if got := f.count(t, `SELECT COUNT(*) FROM audit_log WHERE action='announcement.dispatch'`); got != 1 {
					t.Errorf("total dispatch audit rows = %d, want 1", got)
				}
			})
		}
	}
}
