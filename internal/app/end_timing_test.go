package app

import (
	"context"
	"net/http"
	"testing"
	"time"

	"energy-mk/internal/clock"
	"energy-mk/internal/schedule/model"
	"energy-mk/internal/scheduler"
)

func endTimingFixture(t *testing.T, before time.Time) *pipelineFixture {
	t.Helper()
	f := newPipelineFixture(t)
	ctx := context.Background()
	if err := f.pipe.PollRound(ctx); err != nil {
		t.Fatal(err)
	}
	f.now.Set(before)
	refreshDayBoundaryClearEmergency(t, f.db, before)
	// A trustworthy clear state, which restoration/prewarning circles require,
	// needs the previous Kyiv day's published coverage.
	seedDayBoundarySnapshot(t, f.db, "end-timing-prev-day", "2026-11-22", "no_scheduled_outages", before, nil)
	for _, statement := range []string{
		`UPDATE profiles SET alert_prewarning=0,alert_start=0,alert_change=0,alert_cancel=0,alert_tomorrow_publication=0,alert_tomorrow_revision=0,alert_restoration=1 WHERE id='profile-4242'`,
		`UPDATE source_health SET last_success_at='2026-11-23T18:59:00Z',incompatible=0 WHERE source_id='miyinvertor' AND region_id='mykolaiv' AND operator_id='mykolaivoblenergo'`,
		`UPDATE snapshots SET fetched_at='2026-11-23T18:59:00Z' WHERE source_id='miyinvertor' AND region_id='mykolaiv' AND operator_id='mykolaivoblenergo'`,
		`DELETE FROM intervals WHERE snapshot_id IN (SELECT id FROM snapshots WHERE source_id='miyinvertor' AND region_id='mykolaiv' AND operator_id='mykolaivoblenergo' AND queue_key='1.1')`,
		`INSERT INTO intervals(snapshot_id,interval_id,queue_key,date_label,start_utc,end_utc,certainty) SELECT id,'timely-end','1.1','2026-11-23','2026-11-23T18:00:00Z','2026-11-23T19:00:00Z','definite' FROM snapshots WHERE source_id='miyinvertor' AND region_id='mykolaiv' AND operator_id='mykolaivoblenergo' AND queue_key='1.1' AND date_label='2026-11-23'`,
	} {
		if _, err := f.db.ExecContext(ctx, statement); err != nil {
			t.Fatal(err)
		}
	}
	return f
}

func TestObservedScheduledEndAttemptBeforeNextMinute(t *testing.T) {
	before := time.Date(2026, 11, 23, 18, 59, 30, 0, time.UTC)
	f := endTimingFixture(t, before)
	ctx := context.Background()
	if err := f.pipe.Evaluate(ctx); err != nil {
		t.Fatal(err)
	}
	attemptAt := time.Date(2026, 11, 23, 19, 0, 59, 0, time.UTC)
	f.now.Set(attemptAt)
	if err := f.pipe.Evaluate(ctx); err != nil {
		t.Fatal(err)
	}
	if err := f.pipe.Deliver(ctx); err != nil {
		t.Fatal(err)
	}
	if got := f.fake.sent(); len(got) != 1 {
		t.Fatalf("attempts = %d, want one scheduled end", len(got))
	}
	if f.now.Now().Before(time.Date(2026, 11, 23, 19, 0, 0, 0, time.UTC)) || !f.now.Now().Before(time.Date(2026, 11, 23, 19, 1, 0, 0, time.UTC)) {
		t.Fatal("attempt clock outside first minute")
	}
}

type endTimingJob struct {
	pipeline *Pipeline
	done     chan error
}

func (j *endTimingJob) Run(ctx context.Context, _ scheduler.Cycle) error {
	err := j.pipeline.Evaluate(ctx)
	j.done <- err
	return err
}

func (j *endTimingJob) NextWake() time.Time { return j.pipeline.NextScheduledEnd() }

type endTimingTimers struct {
	clock *clock.FakeClock
	armed chan time.Duration
}

func (t *endTimingTimers) After(d time.Duration) <-chan time.Time {
	ch := t.clock.After(d)
	t.armed <- d
	return ch
}

func TestObservedEndWorstRelativeWakePhase(t *testing.T) {
	end := time.Date(2026, 11, 23, 19, 0, 0, 0, time.UTC)
	before := end.Add(-time.Minute + time.Millisecond)
	f := endTimingFixture(t, before)
	job := &endTimingJob{pipeline: f.pipe, done: make(chan error, 4)}
	timers := &endTimingTimers{clock: f.now, armed: make(chan time.Duration, 4)}
	sched, err := scheduler.New(scheduler.Options{DB: f.db, Evaluator: job, Clock: f.now, Timers: timers, EvalInterval: time.Minute, Owner: "end-timing"})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- sched.Run(ctx) }()
	defer func() {
		cancel()
		if err := <-done; err != nil {
			t.Error(err)
		}
	}()
	select {
	case err := <-job.done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("initial evaluation did not finish")
	}
	select {
	case d := <-timers.armed:
		if d != time.Minute-time.Millisecond {
			t.Fatalf("scheduled wake in %s", d)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("target timer was not armed")
	}
	// The outbox tick occurs one millisecond before the end, then one second later.
	f.now.Set(end.Add(-time.Millisecond))
	if err := f.pipe.Deliver(ctx); err != nil {
		t.Fatal(err)
	}
	if got := len(f.fake.sent()); got != 0 {
		t.Fatalf("attempts before end = %d", got)
	}
	f.now.Set(end)
	select {
	case err := <-job.done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("target evaluation did not finish")
	}
	f.now.Set(end.Add(time.Second - time.Millisecond))
	if err := f.pipe.Deliver(ctx); err != nil {
		t.Fatal(err)
	}
	if got := len(f.fake.sent()); got != 1 {
		t.Fatalf("eligible end attempts = %d, want one", got)
	}
	if !f.now.Now().Before(end.Add(time.Minute)) {
		t.Fatal("attempt missed first minute")
	}
}

func TestTargetedEndRechecksCancellationRevisionDisableAndSource(t *testing.T) {
	cases := []struct {
		name   string
		change string
	}{
		{"cancelled", `DELETE FROM intervals WHERE interval_id='timely-end'`},
		{"revised", `UPDATE intervals SET end_utc='2026-11-23T20:00:00Z' WHERE interval_id='timely-end'`},
		{"disabled", `UPDATE profiles SET alert_restoration=0 WHERE id='profile-4242'`},
		{"source unavailable", `UPDATE source_health SET incompatible=1 WHERE source_id='miyinvertor' AND region_id='mykolaiv' AND operator_id='mykolaivoblenergo'`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			end := time.Date(2026, 11, 23, 19, 0, 0, 0, time.UTC)
			f := endTimingFixture(t, end.Add(-30*time.Second))
			ctx := context.Background()
			if err := f.pipe.Evaluate(ctx); err != nil {
				t.Fatal(err)
			}
			if got := f.pipe.NextScheduledEnd(); !got.Equal(end) {
				t.Fatalf("armed wake=%s, want %s", got, end)
			}
			if _, err := f.db.ExecContext(ctx, tc.change); err != nil {
				t.Fatal(err)
			}
			f.now.Set(end)
			if err := f.pipe.Evaluate(ctx); err != nil {
				t.Fatal(err)
			}
			if err := f.pipe.Deliver(ctx); err != nil {
				t.Fatal(err)
			}
			if got := len(f.fake.sent()); got != 0 {
				t.Fatalf("obsolete end attempts=%d", got)
			}
		})
	}
}

func TestObservedEndPendingSurvivesRestartAndDelayedDelivery(t *testing.T) {
	end := time.Date(2026, 11, 23, 19, 0, 0, 0, time.UTC)
	f := endTimingFixture(t, end.Add(-30*time.Second))
	ctx := context.Background()
	if err := f.pipe.Evaluate(ctx); err != nil {
		t.Fatal(err)
	}
	f.now.Set(end.Add(10 * time.Second))
	if err := f.pipe.Evaluate(ctx); err != nil {
		t.Fatal(err)
	}
	if got := f.count(`SELECT COUNT(*) FROM intents WHERE kind='restoration' AND state='pending'`); got != 1 {
		t.Fatalf("observed pending ends=%d, want one", got)
	}
	f.now.Set(end.Add(5 * time.Minute))
	restarted, err := NewPipeline(ctx, PipelineDeps{Config: f.pipe.cfg, DB: f.db, Clock: f.now, HTTPClient: &http.Client{Transport: f.fake}})
	if err != nil {
		t.Fatal(err)
	}
	if err := restarted.Evaluate(ctx); err != nil {
		t.Fatal(err)
	}
	if err := restarted.Deliver(ctx); err != nil {
		t.Fatal(err)
	}
	if got := len(f.fake.sent()); got != 1 {
		t.Fatalf("delayed durable end attempts=%d, want one", got)
	}
	if got := f.count(`SELECT COUNT(*) FROM intents WHERE kind='restoration'`); got != 1 {
		t.Fatalf("restoration intents=%d, want one", got)
	}
}

func TestTargetedEndNeverReplaysShortRestartOrLateObservation(t *testing.T) {
	for _, mode := range []string{"restart", "learned later"} {
		t.Run(mode, func(t *testing.T) {
			end := time.Date(2026, 11, 23, 19, 0, 0, 0, time.UTC)
			f := endTimingFixture(t, end.Add(-30*time.Second))
			ctx := context.Background()
			if mode == "learned later" {
				if _, err := f.db.ExecContext(ctx, `DELETE FROM intervals WHERE interval_id='timely-end'`); err != nil {
					t.Fatal(err)
				}
			}
			if err := f.pipe.Evaluate(ctx); err != nil {
				t.Fatal(err)
			}
			f.now.Set(end.Add(10 * time.Second))
			if mode == "restart" {
				restarted, err := NewPipeline(ctx, PipelineDeps{Config: f.pipe.cfg, DB: f.db, Clock: f.now, HTTPClient: &http.Client{Transport: f.fake}})
				if err != nil {
					t.Fatal(err)
				}
				f.pipe = restarted
			} else {
				_, err := f.db.ExecContext(ctx, `INSERT INTO intervals(snapshot_id,interval_id,queue_key,date_label,start_utc,end_utc,certainty) SELECT id,'timely-end','1.1','2026-11-23','2026-11-23T18:00:00Z','2026-11-23T19:00:00Z','definite' FROM snapshots WHERE source_id='miyinvertor' AND region_id='mykolaiv' AND operator_id='mykolaivoblenergo' AND queue_key='1.1' AND date_label='2026-11-23'`)
				if err != nil {
					t.Fatal(err)
				}
			}
			if err := f.pipe.Evaluate(ctx); err != nil {
				t.Fatal(err)
			}
			if err := f.pipe.Deliver(ctx); err != nil {
				t.Fatal(err)
			}
			if got := f.count(`SELECT COUNT(*) FROM intents WHERE kind='restoration'`); got != 0 {
				t.Fatalf("retrospective restorations=%d", got)
			}
			if got := len(f.fake.sent()); got != 0 {
				t.Fatalf("retrospective transport attempts=%d", got)
			}
		})
	}
}

func TestEndSuspensionRecoveryPreservesOnlyObservedPendingWork(t *testing.T) {
	for _, queuedBeforeSuspension := range []bool{false, true} {
		name := "end crossed while unavailable"
		if queuedBeforeSuspension {
			name = "durable end queued before unavailability"
		}
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			end := time.Date(2026, 11, 23, 19, 0, 0, 0, time.UTC)
			before := end.Add(-30 * time.Second)
			f := endTimingFixture(t, before)
			var id string
			if err := f.db.QueryRowContext(ctx, `SELECT id FROM snapshots WHERE source_id='miyinvertor' AND region_id='mykolaiv' AND operator_id='mykolaivoblenergo' AND queue_key='1.1' AND date_label='2026-11-23'`).Scan(&id); err != nil {
				t.Fatal(err)
			}
			interval := model.Interval{ID: "timely-end", Queue: "1.1", DateLabel: "2026-11-23", Start: end.Add(-time.Hour), End: end, Certainty: model.CertaintyDefinite}
			publish := func(at time.Time, digest string, state model.PublicationState, reason string, intervals ...model.Interval) {
				t.Helper()
				snapshot := model.Snapshot{ID: id, Source: "miyinvertor", Region: "mykolaiv", Operator: "mykolaivoblenergo", Queue: "1.1", DateLabel: "2026-11-23", State: state, Intervals: intervals, UnavailableReason: reason, Provenance: model.Provenance{Source: "miyinvertor", PayloadVersion: "test", Digest: digest, FetchedAt: at, FirstObservedAt: at}}
				if err := (&snapshotSink{db: f.db}).SaveSnapshots(ctx, []model.Snapshot{snapshot}); err != nil {
					t.Fatal(err)
				}
			}
			publish(before, "coverage-before", model.StateScheduled, "", interval)
			if err := f.pipe.Evaluate(ctx); err != nil {
				t.Fatal(err)
			}
			suspend := end.Add(-10 * time.Second)
			if queuedBeforeSuspension {
				f.now.Set(end.Add(time.Second))
				if err := f.pipe.Evaluate(ctx); err != nil {
					t.Fatal(err)
				}
				if got := f.count(`SELECT COUNT(*) FROM intents WHERE kind='restoration' AND state='pending'`); got != 1 {
					t.Fatalf("pending before suspension=%d", got)
				}
				suspend = end.Add(10 * time.Second)
			}
			f.now.Set(suspend)
			publish(suspend, "coverage-suspended", model.StateUnknown, "suspended")
			if _, err := f.db.ExecContext(ctx, `UPDATE source_health SET incompatible=1 WHERE source_id='miyinvertor' AND region_id='mykolaiv' AND operator_id='mykolaivoblenergo'`); err != nil {
				t.Fatal(err)
			}
			recovered := end
			if queuedBeforeSuspension {
				recovered = end.Add(30 * time.Second)
			}
			f.now.Set(recovered)
			publish(recovered, "coverage-recovered", model.StateScheduled, "", interval)
			if _, err := f.db.ExecContext(ctx, `UPDATE source_health SET incompatible=0,last_success_at=? WHERE source_id='miyinvertor' AND region_id='mykolaiv' AND operator_id='mykolaivoblenergo'`, formatTime(recovered)); err != nil {
				t.Fatal(err)
			}
			if err := f.pipe.Evaluate(ctx); err != nil {
				t.Fatal(err)
			}
			if err := f.pipe.Deliver(ctx); err != nil {
				t.Fatal(err)
			}
			want := 0
			if queuedBeforeSuspension {
				want = 1
			}
			if got := f.count(`SELECT COUNT(*) FROM intents WHERE kind='restoration'`); got != want {
				t.Fatalf("restoration intents=%d, want %d", got, want)
			}
			if got := len(f.fake.sent()); got != want {
				t.Fatalf("transport attempts=%d, want %d", got, want)
			}
		})
	}
}
