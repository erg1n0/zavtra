package app

import (
	"context"
	"errors"
	"fmt"
	"time"

	"energy-mk/internal/alert"
	"energy-mk/internal/identity"
	"energy-mk/internal/schedule/model"
	"energy-mk/internal/store"
	"testing"
	tursogo "turso.tech/database/tursogo"
)

func TestQuietBoundaryFreezesTodayAndTomorrow(t *testing.T) {
	f := newPipelineFixture(t)
	ctx := context.Background()
	if err := f.pipe.PollRound(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := f.db.ExecContext(ctx, `UPDATE profiles SET dnd_start='07:25', dnd_end='08:25' WHERE id='profile-4242'`); err != nil {
		t.Fatal(err)
	}
	if err := f.pipe.Evaluate(ctx); err != nil {
		t.Fatal(err)
	}
	if got := f.count(`SELECT COUNT(*) FROM intents WHERE dedup_key LIKE 'frozen:%' AND profile_id='profile-4242'`); got != 2 {
		t.Fatalf("frozen boundary intents = %d, want today and tomorrow", got)
	}
}

func TestQuietBoundaryDoesNotSendChangedRevision(t *testing.T) {
	f := newPipelineFixture(t)
	ctx := context.Background()
	if err := f.pipe.PollRound(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := f.db.ExecContext(ctx, `UPDATE profiles SET dnd_start='07:25', dnd_end='08:25' WHERE id='profile-4242'`); err != nil {
		t.Fatal(err)
	}
	if err := f.pipe.Evaluate(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := f.db.ExecContext(ctx, `UPDATE deliveries SET state='cancelled' WHERE intent_id IN (SELECT id FROM intents WHERE dedup_key NOT LIKE 'frozen:%')`); err != nil {
		t.Fatal(err)
	}
	if _, err := f.db.ExecContext(ctx, `UPDATE snapshots SET canonical_digest='revised' WHERE source_id='miyinvertor' AND region_id='mykolaiv' AND queue_key='1.1'`); err != nil {
		t.Fatal(err)
	}
	if err := f.pipe.Deliver(ctx); err != nil {
		t.Fatal(err)
	}
	if got := len(f.fake.sent()); got != 0 {
		t.Fatalf("sent %d obsolete boundary messages", got)
	}
}

type rejectingBoundaryPacer struct{}

func (rejectingBoundaryPacer) Wait(context.Context, identity.ChatID) error {
	return errors.New("committed view must not be paced or rendered again")
}

func TestFrozenBoundaryRestartSkipsPacingAndRender(t *testing.T) {
	f := newPipelineFixture(t)
	ctx := context.Background()
	if err := f.pipe.PollRound(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := f.db.ExecContext(ctx, `UPDATE profiles SET dnd_start='07:25', dnd_end='08:25' WHERE id='profile-4242'`); err != nil {
		t.Fatal(err)
	}
	if err := f.pipe.Evaluate(ctx); err != nil {
		t.Fatal(err)
	}
	start := time.Date(2026, 11, 23, 5, 25, 0, 0, time.UTC)
	view := alert.BoundaryView{Profile: alert.Profile{ID: "profile-4242", Source: model.SourceID("miyinvertor")}, Start: start, End: start.Add(time.Hour), DateLabel: "2026-11-23", Pre: true}
	materializer := quietBoundaryMaterializer{pipeline: f.pipe, pacer: rejectingBoundaryPacer{}}
	if err := materializer.Materialize(ctx, view); err != nil {
		t.Fatal(err)
	}
}

func TestFrozenBoundaryIdentitySurvivesSourceChange(t *testing.T) {
	f := newPipelineFixture(t)
	ctx := context.Background()
	if err := f.pipe.PollRound(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := f.db.ExecContext(ctx, `UPDATE profiles SET dnd_start='07:25', dnd_end='08:25' WHERE id='profile-4242'`); err != nil {
		t.Fatal(err)
	}
	if err := f.pipe.Evaluate(ctx); err != nil {
		t.Fatal(err)
	}
	start := time.Date(2026, 11, 23, 5, 25, 0, 0, time.UTC)
	view := alert.BoundaryView{Profile: alert.Profile{ID: "profile-4242", Source: model.SourceID("another-source")}, Start: start, End: start.Add(time.Hour), DateLabel: "2026-11-23", Pre: true}
	if err := (&quietBoundaryMaterializer{pipeline: f.pipe, pacer: rejectingBoundaryPacer{}}).Materialize(ctx, view); err != nil {
		t.Fatalf("committed occurrence was not found across source change: %v", err)
	}
}

func TestQuietBoundaryDoesNotSendWhenQuietRemoved(t *testing.T) {
	f := newPipelineFixture(t)
	ctx := context.Background()
	if err := f.pipe.PollRound(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := f.db.ExecContext(ctx, `UPDATE profiles SET dnd_start='07:25', dnd_end='08:25' WHERE id='profile-4242'`); err != nil {
		t.Fatal(err)
	}
	if err := f.pipe.Evaluate(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := f.db.ExecContext(ctx, `UPDATE deliveries SET state='cancelled' WHERE intent_id IN (SELECT id FROM intents WHERE dedup_key NOT LIKE 'frozen:%')`); err != nil {
		t.Fatal(err)
	}
	if _, err := f.db.ExecContext(ctx, `UPDATE profiles SET dnd_start=NULL,dnd_end=NULL WHERE id='profile-4242'`); err != nil {
		t.Fatal(err)
	}
	if err := f.pipe.Deliver(ctx); err != nil {
		t.Fatalf("delivery after removal: %v", err)
	}
	if got := len(f.fake.sent()); got != 0 {
		t.Fatalf("sent %d obsolete boundary messages", got)
	}
}

func TestBoundarySnapshotLookupScanErrorRemainsError(t *testing.T) {
	f := newPipelineFixture(t)
	ctx := context.Background()
	if err := f.pipe.PollRound(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := f.db.ExecContext(ctx, `PRAGMA ignore_check_constraints=ON`); err != nil {
		t.Fatal(err)
	}
	if _, err := f.db.ExecContext(ctx, `UPDATE snapshots SET has_published_at='broken' WHERE source_id='miyinvertor' AND region_id='mykolaiv' AND queue_key='1.1'`); err != nil {
		t.Fatal(err)
	}
	if _, err := f.pipe.loadSnapshots(ctx, "mykolaiv", "mykolaivoblenergo", "1.1"); err == nil {
		t.Fatal("malformed source row returned successful snapshots")
	}
}

func TestBoundaryMaterializationRetriesBothTursoConflicts(t *testing.T) {
	for _, conflict := range []error{
		tursogo.ErrTursoBusy,
		fmt.Errorf("%w: database snapshot is stale, rollback and retry the transaction", tursogo.ErrTursoGeneric),
	} {
		calls := 0
		err := retryBoundaryTransaction(context.Background(), func() error {
			calls++
			if calls == 1 {
				return conflict
			}
			return nil
		})
		if err != nil || calls != 2 {
			t.Fatalf("conflict %v: calls=%d err=%v", conflict, calls, err)
		}
	}
}

type concurrentBoundaryPacer struct {
	arrived chan struct{}
	release chan struct{}
}

func (p *concurrentBoundaryPacer) Wait(ctx context.Context, _ identity.ChatID) error {
	p.arrived <- struct{}{}
	select {
	case <-p.release:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func TestConcurrentBoundaryMaterializersFreezeOneSet(t *testing.T) {
	f := newPipelineFixture(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := f.pipe.PollRound(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := f.db.ExecContext(ctx, `UPDATE profiles SET dnd_start='07:25', dnd_end='08:25' WHERE id='profile-4242'`); err != nil {
		t.Fatal(err)
	}
	if err := f.pipe.ensureActivation(ctx); err != nil {
		t.Fatal(err)
	}
	profiles, err := (&alertProfiles{db: f.db}).ActiveProfiles(ctx)
	if err != nil || len(profiles) != 1 {
		t.Fatalf("profiles=%v err=%v", profiles, err)
	}
	profiles[0].Source = f.pipe.source
	db2, err := store.Open(ctx, f.pipe.cfg.DBPath)
	if err != nil {
		t.Fatal(err)
	}
	defer db2.Close()
	p2 := &Pipeline{db: db2, clock: f.now, source: f.pipe.source, thresholds: f.pipe.thresholds}
	pacer := &concurrentBoundaryPacer{arrived: make(chan struct{}, 2), release: make(chan struct{})}
	start := time.Date(2026, 11, 23, 5, 25, 0, 0, time.UTC)
	view := alert.BoundaryView{Profile: profiles[0], Start: start, End: start.Add(time.Hour), DateLabel: "2026-11-23", Pre: true}
	results := make(chan error, 2)
	for _, pipeline := range []*Pipeline{f.pipe, p2} {
		go func(p *Pipeline) {
			results <- (&quietBoundaryMaterializer{pipeline: p, pacer: pacer}).Materialize(ctx, view)
		}(pipeline)
	}
	for range 2 {
		select {
		case <-pacer.arrived:
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	close(pacer.release)
	for range 2 {
		if err := <-results; err != nil {
			t.Fatal(err)
		}
	}
	if count := f.count(`SELECT COUNT(*) FROM intents WHERE dedup_key LIKE 'frozen:%'`); count != 1 {
		t.Fatalf("frozen intent count = %d, want one complete view", count)
	}
}
