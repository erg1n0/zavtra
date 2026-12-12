package app

import (
	"context"
	"net/http"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"energy-mk/internal/clock"
	"energy-mk/internal/store"
	"energy-mk/internal/telegram"
)

// TestPostCommitHistoryFailuresPreserveAuthoritativeRound runs the same offline
// round with and without faults in the post-commit history operations.
func TestPostCommitHistoryFailuresPreserveAuthoritativeRound(t *testing.T) {
	type outcome struct {
		results   []OperatorResult
		requests  []string
		journal   []string
		health    []string
		snapshots int
	}
	run := func(t *testing.T, trigger string, cleanup bool) outcome {
		t.Helper()
		ctx := context.Background()
		f := newPipelineFixture(t)
		if trigger != "" {
			if _, err := f.db.ExecContext(ctx, trigger); err != nil {
				t.Fatal(err)
			}
		}
		now := clock.NewFakeClock(time.Date(2026, time.November, 23, 12, 0, 0, 0, time.UTC))
		transport := &recordingTransport{pages: map[string][]byte{
			"/grafik/dnipro":     dnemBody(t),
			"/grafik/dnipro-cek": readMiyinvertorFixture(t, "dnipro-cek.html"),
		}}
		p, _, _ := newOperatorPoller(t, dniproRegistry(t), now, transport)
		p.historyDB = f.db
		p.commit = &roundCommitStore{db: f.db}
		round := p.Poll(ctx)
		if round.Err != nil || len(round.Failures) != 0 || !operatorResultsUsable(round.Results) {
			t.Fatalf("authoritative round unusable: err=%v failures=%v", round.Err, round.Failures)
		}
		var confirmed, bodies int
		if err := f.db.QueryRowContext(ctx, `SELECT count(*) FROM source_results WHERE commit_outcome='confirmed'`).Scan(&confirmed); err != nil {
			t.Fatal(err)
		}
		if err := f.db.QueryRowContext(ctx, `SELECT count(*) FROM source_bodies`).Scan(&bodies); err != nil {
			t.Fatal(err)
		}
		switch {
		case strings.Contains(trigger, "fail_history_finalize"):
			if confirmed != 0 {
				t.Fatalf("finalization fault did not prevent recording: confirmed=%d", confirmed)
			}
		case strings.Contains(trigger, "fail_history_body"):
			if confirmed == 0 || bodies != 0 {
				t.Fatalf("body fault not observed: confirmed=%d bodies=%d", confirmed, bodies)
			}
		default:
			if confirmed == 0 || bodies == 0 {
				t.Fatalf("control history incomplete: confirmed=%d bodies=%d", confirmed, bodies)
			}
		}
		if cleanup {
			if err := store.ReserveSourceHistoryAttempt(ctx, f.db, store.SourceHistoryAttempt{
				ID: "cleanup-failure", GroupID: "cleanup-failure", Source: "official", Region: "mykolaiv",
				Endpoint: "gpv", Ordinal: 1, StartedAt: now.Now().Add(-31 * 24 * time.Hour), Coordinator: true,
			}); err != nil {
				t.Fatal(err)
			}
			if _, err := f.db.ExecContext(ctx, `CREATE TRIGGER fail_history_cleanup BEFORE DELETE ON source_attempts WHEN OLD.attempt_id='cleanup-failure' BEGIN SELECT RAISE(FAIL,'injected cleanup failure'); END`); err != nil {
				t.Fatal(err)
			}
			ticks := make(chan time.Time)
			f.pipe.clock = now
			f.pipe.scheduledTicks = func(time.Duration) (<-chan time.Time, func()) { return ticks, func() {} }
			jobCtx, cancel := context.WithCancel(ctx)
			done := make(chan error, 1)
			go func() { done <- f.pipe.RunScheduledJobs(jobCtx) }()
			select {
			case ticks <- now.Now():
			case err := <-done:
				cancel()
				t.Fatalf("scheduler stopped before cleanup: %v", err)
			case <-time.After(5 * time.Second):
				cancel()
				t.Fatal("scheduler did not reach idle wait")
			}
			cancel()
			if err := <-done; err != nil {
				t.Fatalf("scheduler failed after cleanup error: %v", err)
			}
			var remaining int
			if err := f.db.QueryRowContext(ctx, `SELECT count(*) FROM source_attempts WHERE attempt_id='cleanup-failure'`).Scan(&remaining); err != nil || remaining != 1 {
				t.Fatalf("failed cleanup remaining=%d err=%v", remaining, err)
			}
		}
		rows := func(query string) []string {
			t.Helper()
			r, err := f.db.QueryContext(ctx, query)
			if err != nil {
				t.Fatal(err)
			}
			defer r.Close()
			var out []string
			for r.Next() {
				var value string
				if err := r.Scan(&value); err != nil {
					t.Fatal(err)
				}
				out = append(out, value)
			}
			if err := r.Err(); err != nil {
				t.Fatal(err)
			}
			return out
		}
		var snapshots int
		if err := f.db.QueryRowContext(ctx, `SELECT count(*) FROM snapshots`).Scan(&snapshots); err != nil {
			t.Fatal(err)
		}
		if snapshots == 0 {
			t.Fatal("confirmed round saved no snapshots")
		}
		return outcome{round.Results, transport.paths(), rows(`SELECT printf('%s|%s|%s|%s|%s|%s|%d|%s',source,region,operator,queue,date_label,state,stale,digest) FROM publication_journal ORDER BY seq`), rows(`SELECT printf('%s|%s|%s|%d|%s|%d|%d',source_id,region_id,operator_id,consecutive_failures,error_class,stale,incompatible) FROM source_health ORDER BY operator_id`), snapshots}
	}
	baseline := run(t, "", false)
	for _, tc := range []struct{ name, trigger string }{
		{"finalization", `CREATE TRIGGER fail_history_finalize BEFORE UPDATE OF commit_outcome ON source_results WHEN NEW.commit_outcome='confirmed' BEGIN SELECT RAISE(FAIL,'injected history failure'); END`},
		{"body storage", `CREATE TRIGGER fail_history_body BEFORE INSERT ON source_bodies BEGIN SELECT RAISE(FAIL,'injected history failure'); END`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := run(t, tc.trigger, false)
			if !reflect.DeepEqual(got, baseline) {
				t.Fatalf("history failure changed authoritative round:\n got %+v\nwant %+v", got, baseline)
			}
		})
	}
	t.Run("scheduled cleanup", func(t *testing.T) {
		got := run(t, "", true)
		if !reflect.DeepEqual(got, baseline) {
			t.Fatalf("cleanup failure changed authoritative round:\n got %+v\nwant %+v", got, baseline)
		}
	})
}

// A history write fault must not change the live report or suppress an
// otherwise eligible prewarning from the same authoritative publication.
func TestHistoryBodyFailurePreservesLiveReportAndPrewarning(t *testing.T) {
	type outcome struct {
		source, trust, report, health string
		usable                        bool
		prewarnings, fetches          int
	}
	run := func(t *testing.T, fail bool) outcome {
		t.Helper()
		ctx := context.Background()
		cfg := pipelineConfig(t)
		db := openTestDB(t, cfg)
		now := clock.NewFakeClock(time.Date(2026, 11, 23, 5, 20, 0, 0, time.UTC))
		seedDayBoundaryClearEmergency(t, db, now.Now())
		transport := &historyCountingTransport{base: &fakeTransport{t: t, pages: miyinvertorFixtures(t)}}
		pipe, err := NewPipeline(ctx, PipelineDeps{Config: cfg, DB: db, Clock: now, HTTPClient: &http.Client{Transport: transport}})
		if err != nil {
			t.Fatal(err)
		}
		seedPipelineReference(t, db)
		if _, err := db.ExecContext(ctx, `INSERT INTO snapshots(id,source_id,region_id,operator_id,queue_key,date_label,publication_state,fetched_at,has_published_at,first_observed_at,payload_version,canonical_digest,stale)
VALUES ('previous-day','miyinvertor','mykolaiv','mykolaivoblenergo','1.1','2026-11-22','no_scheduled_outages',?,0,?,'miyinvertor-v1','previous-day',0)`, formatTime(now.Now()), formatTime(now.Now())); err != nil {
			t.Fatalf("seed previous-day coverage: %v", err)
		}
		if fail {
			if _, err := db.ExecContext(ctx, `CREATE TRIGGER fail_history_body BEFORE INSERT ON source_bodies BEGIN SELECT RAISE(FAIL,'injected history failure'); END`); err != nil {
				t.Fatal(err)
			}
		}
		if err := pipe.PollRound(ctx); err != nil {
			t.Fatalf("poll: %v", err)
		}
		bodies := countRows(t, db, `SELECT COUNT(*) FROM source_bodies`)
		if (fail && bodies != 0) || (!fail && bodies == 0) {
			t.Fatalf("history body fault=%v, stored bodies=%d", fail, bodies)
		}
		view, err := (&telegramStatus{pipeline: pipe}).Now(ctx, mykolaivScope)
		if err != nil {
			t.Fatalf("resolve report: %v", err)
		}
		usable, err := (&scheduleValidity{pipeline: pipe}).ScheduleUsable(ctx, "profile-4242")
		if err != nil {
			t.Fatalf("schedule eligibility: %v", err)
		}
		if err := pipe.Evaluate(ctx); err != nil {
			t.Fatalf("evaluate: %v", err)
		}
		var health string
		if err := db.QueryRowContext(ctx, `SELECT printf('%d|%s|%d|%d',consecutive_failures,error_class,stale,incompatible) FROM source_health WHERE source_id='miyinvertor' AND region_id='mykolaiv' AND operator_id='mykolaivoblenergo'`).Scan(&health); err != nil {
			t.Fatalf("read health: %v", err)
		}
		return outcome{string(view.Source), string(view.Trust), telegram.RenderNow(view), health, usable,
			countRows(t, db, `SELECT COUNT(*) FROM intents i JOIN deliveries d ON d.intent_id=i.id WHERE i.kind='prewarning' AND i.state='pending' AND d.state='pending'`), int(transport.fetches.Load())}
	}
	control := run(t, false)
	if control.source != "miyinvertor" || control.trust != string(telegram.TrustTrusted) || control.health != "0||0|0" || !control.usable || control.prewarnings == 0 || control.fetches != 3 || !strings.Contains(control.report, "Відключень не заплановано") {
		t.Fatalf("control is not an alert-eligible publication: %+v", control)
	}
	got := run(t, true)
	if got != control {
		t.Fatalf("history failure changed live behavior:\n got %+v\nwant %+v", got, control)
	}
}

type historyCountingTransport struct {
	base    *fakeTransport
	fetches atomic.Int64
}

func (t *historyCountingTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if req.URL.Host == "miyinvertor.com.ua" {
		t.fetches.Add(1)
	}
	return t.base.RoundTrip(req)
}
