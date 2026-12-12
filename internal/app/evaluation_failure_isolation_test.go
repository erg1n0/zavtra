package app

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"energy-mk/internal/alert"
	"energy-mk/internal/clock"
	"energy-mk/internal/logging"
	"energy-mk/internal/schedule/model"
	"energy-mk/internal/scheduler"
)

// This test covers change task 5.4 through the production scheduler, its
// structured logging boundary, the real alert evaluator, and a disposable
// database: one profile's evaluation fails while its sibling's intent and
// delivery survive, the failure is logged exactly once with bounded profile
// context, and no transaction can roll back the sibling.
//
// The failure is injected at the schedule-source seam for one profile's queue,
// which is where an unavailable per-queue read surfaces in production. Every
// other collaborator (profile source, intent store, evaluation state) is the
// real SQL adapter the service wires.

// failingQueueSchedules delegates to the production schedule source but fails
// for exactly one queue, standing in for an unreadable per-profile source read.
type failingQueueSchedules struct {
	inner alert.ScheduleSource
	queue model.QueueKey
	err   error
}

func (f *failingQueueSchedules) Snapshots(ctx context.Context, queue model.QueueKey) ([]model.Snapshot, error) {
	if queue == f.queue {
		return nil, f.err
	}
	return f.inner.Snapshots(ctx, queue)
}

// ScopeHistory keeps the production revision-history path intact; the failure
// is confined to the snapshot read.
func (f *failingQueueSchedules) ScopeHistory(ctx context.Context, profile alert.Profile, label string) (alert.ScopeHistory, bool, error) {
	source, ok := f.inner.(alert.RevisionSource)
	if !ok {
		return alert.ScopeHistory{}, false, nil
	}
	return source.ScopeHistory(ctx, profile, label)
}

// evaluateJob adapts the production pipeline's Evaluate pass to the scheduler
// job interface and signals when the round has returned.
type evaluateJob struct {
	pipeline *Pipeline
	done     chan<- struct{}
}

func (j evaluateJob) Run(ctx context.Context, _ scheduler.Cycle) error {
	err := j.pipeline.Evaluate(ctx)
	select {
	case j.done <- struct{}{}:
	default:
	}
	return err
}

func TestSchedulerLogsOneProfileEvaluationFailureAndSiblingDeliverySurvives(t *testing.T) {
	ctx := context.Background()
	cfg := pipelineConfig(t)
	db := openTestDB(t, cfg)
	now := clock.NewFakeClock(time.Date(2026, 11, 23, 5, 20, 0, 0, time.UTC))
	fake := &fakeTransport{t: t}
	pipe := buildTestPipeline(t, cfg, db, fake, now)

	// One member with two active named profiles in distinct scopes. The
	// classifier fan-out orders by profile id, so Home is evaluated first and
	// must keep its work even though Work fails afterwards.
	const (
		memberChat = int64(987654321)
		label      = "2026-11-23"
	)
	exec := func(query string, args ...any) {
		t.Helper()
		if _, err := db.ExecContext(ctx, query, args...); err != nil {
			t.Fatalf("seed %q: %v", query, err)
		}
	}
	exec(`INSERT INTO users(id,chat_id,display_name,created_at,updated_at)
VALUES (42,?,'Ізоляція','2026-11-23T02:00:00Z','2026-11-23T02:00:00Z')`, memberChat)
	exec(`INSERT INTO profiles(id,user_id,region_id,operator_id,queue_key,profile_name,active,notifications_enabled,created_at,updated_at)
VALUES ('profile-home',42,'mykolaiv','mykolaivoblenergo','1.1','home',1,1,'2026-11-23T02:00:00Z','2026-11-23T02:00:00Z')`)
	exec(`INSERT INTO profiles(id,user_id,region_id,operator_id,queue_key,profile_name,active,notifications_enabled,created_at,updated_at)
VALUES ('profile-work',42,'mykolaiv','mykolaivoblenergo','1.2','work',1,1,'2026-11-23T02:00:00Z','2026-11-23T02:00:00Z')`)

	// Home's queue publishes a definite window starting ten minutes from now,
	// inside the default fifteen-minute pre-warning lead. Work's queue is the
	// one whose read fails, so it never even reaches intent construction.
	fetched := formatTime(now.Now().UTC())
	exec(`INSERT INTO snapshots(id,source_id,region_id,operator_id,queue_key,date_label,
 publication_state,fetched_at,published_at,has_published_at,first_observed_at,
 payload_version,canonical_digest,offset_mismatch,stale,unavailable_reason)
VALUES ('snap-home','miyinvertor','mykolaiv','mykolaivoblenergo','1.1',?,
 'scheduled',?,?,1,?,'miyinvertor-v1','digest-home-1',0,0,'')`,
		label, fetched, fetched, fetched)
	exec(`INSERT INTO intervals(snapshot_id,interval_id,queue_key,date_label,start_utc,end_utc,certainty)
VALUES ('snap-home','home-iv-1','1.1',?,'2026-11-23T05:30:00Z','2026-11-23T06:30:00Z','definite')`, label)
	exec(`INSERT INTO source_health(source_id,region_id,operator_id,last_success_at,declared,enabled)
VALUES ('miyinvertor','mykolaiv','mykolaivoblenergo',?,1,1)`, fetched)
	// The sibling's prewarning circle requires a trustworthy clear state, which
	// needs the previous Kyiv day's published coverage.
	exec(`INSERT INTO snapshots(id,source_id,region_id,operator_id,queue_key,date_label,
 publication_state,fetched_at,has_published_at,first_observed_at,payload_version,canonical_digest,stale)
VALUES ('snap-home-prev','miyinvertor','mykolaiv','mykolaivoblenergo','1.1','2026-11-22',
 'no_scheduled_outages',?,0,?,'miyinvertor-v1','digest-home-prev',0)`,
		fetched, fetched)

	// Replace only the evaluator wiring: the production pipeline's Evaluate
	// pass stays, while one queue's schedule read is unavailable.
	injected := errors.New("read https://miyinventor.example.ua/queue/1.2?token=987654321:work-secret failed: body Світло зникне")
	evaluator, err := alert.New(
		now,
		alert.Config{
			Resolution:        cfg.EvalInterval,
			RestorationWindow: cfg.RestorationWindow,
			Source:            model.SourceID(cfg.ScheduleSource),
		},
		&alertProfiles{db: db},
		&failingQueueSchedules{inner: &alertSchedules{pipeline: pipe}, queue: "1.2", err: injected},
		&alertIntents{db: db, clock: now},
		&alertState{db: db, clock: now},
	)
	if err != nil {
		t.Fatalf("build evaluator: %v", err)
	}
	pipe.eval = evaluator

	// Production scheduler and production JSON logger: the round error must be
	// logged once at this boundary, exactly as an operator sees it.
	buf := &bytes.Buffer{}
	logger, err := logging.New(buf, "debug")
	if err != nil {
		t.Fatalf("new logger: %v", err)
	}
	roundDone := make(chan struct{}, 1)
	sched, err := scheduler.New(scheduler.Options{
		DB:           db,
		Evaluator:    evaluateJob{pipeline: pipe, done: roundDone},
		EvalInterval: time.Minute,
		Owner:        "test-evaluation-failure",
		Logger:       logger,
		Health:       logging.NewHealth(),
		Clock:        now,
		Timers:       now,
		GracePeriod:  time.Second,
	})
	if err != nil {
		t.Fatalf("new scheduler: %v", err)
	}
	runCtx, cancel := context.WithCancel(ctx)
	runErr := make(chan error, 1)
	go func() { runErr <- sched.Run(runCtx) }()
	select {
	case <-roundDone:
	case <-time.After(10 * time.Second):
		cancel()
		t.Fatal("timed out waiting for the evaluation round")
	}
	cancel()
	select {
	case err := <-runErr:
		if err != nil {
			t.Fatalf("scheduler run: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("scheduler did not stop after cancellation")
	}

	// The failure is logged exactly once, bounded to the failing profile and
	// the failing stage. No sibling identity, chat id, or payload leaks in.
	var failures []map[string]any
	for _, line := range strings.Split(strings.TrimSpace(buf.String()), "\n") {
		if line == "" {
			continue
		}
		var entry map[string]any
		if err := json.Unmarshal([]byte(line), &entry); err != nil {
			t.Fatalf("decode log line %q: %v", line, err)
		}
		if entry["level"] != "ERROR" {
			continue
		}
		failures = append(failures, entry)
	}
	if len(failures) != 1 {
		t.Fatalf("error log entries = %d, want exactly one scheduler round failure: %s", len(failures), buf.String())
	}
	failure := failures[0]
	if failure["component"] != "scheduler" || failure["msg"] != logging.MsgSchedulerRoundFailed {
		t.Fatalf("failure log boundary = component %v msg %v, want the scheduler round", failure["component"], failure["msg"])
	}
	if failure["error_class"] != "internal" {
		t.Fatalf("failure error_class = %v, want internal", failure["error_class"])
	}
	// The terminating log carries only bounded context: the owning boundary and
	// the classified outcome. The injected cause carries source scope, a token,
	// a chat id, and message text, and none of it may survive the log boundary.
	if raw, ok := failure["error"]; ok {
		t.Fatalf("failure carries raw error text: %v", raw)
	}
	for _, leak := range []string{
		"profile-home", "987654321", "home-iv-1", "digest-home-1",
		"https://", "work-secret", "queue 1.2", "Світло зникне",
		"alert: profile",
	} {
		if strings.Contains(buf.String(), leak) {
			t.Fatalf("log output leaks %q: %s", leak, buf.String())
		}
	}

	// The sibling's intent and pending delivery were committed by its own
	// transactions before the failing profile was evaluated, and Work's
	// failure left no partial rows behind.
	for _, check := range []struct {
		name  string
		query string
		want  int
	}{
		{"home pending intents", `SELECT COUNT(*) FROM intents WHERE profile_id='profile-home' AND state='pending'`, 1},
		{"home pending deliveries", `SELECT COUNT(*) FROM deliveries d JOIN intents i ON i.id=d.intent_id WHERE i.profile_id='profile-home' AND d.state='pending'`, 1},
		{"work intents", `SELECT COUNT(*) FROM intents WHERE profile_id='profile-work'`, 0},
		{"work deliveries", `SELECT COUNT(*) FROM deliveries d JOIN intents i ON i.id=d.intent_id WHERE i.profile_id='profile-work'`, 0},
	} {
		var got int
		if err := db.QueryRowContext(ctx, check.query).Scan(&got); err != nil {
			t.Fatalf("count %s: %v", check.name, err)
		}
		if got != check.want {
			t.Errorf("%s = %d, want %d", check.name, got, check.want)
		}
	}

	// The surviving delivery still dispatches through the real outbox: a
	// sibling's send is unaffected by the other profile's evaluation failure.
	if err := pipe.Deliver(ctx); err != nil {
		t.Fatalf("deliver sibling intent: %v", err)
	}
	sends := fake.sent()
	if len(sends) != 1 {
		t.Fatalf("sendMessage calls = %d, want the single surviving sibling delivery: %+v", len(sends), sends)
	}
	if sends[0].chatID != memberChat {
		t.Fatalf("sibling send chat = %d, want %d", sends[0].chatID, memberChat)
	}
	if got := countRows(t, db, `SELECT COUNT(*) FROM deliveries d JOIN intents i ON i.id=d.intent_id WHERE i.profile_id='profile-home' AND d.state='sent'`); got != 1 {
		t.Errorf("home sent deliveries = %d, want 1", got)
	}
}
