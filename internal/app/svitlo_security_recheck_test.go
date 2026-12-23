package app

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"testing"
	"time"

	"energy-mk/internal/clock"
	"energy-mk/internal/config"
	"energy-mk/internal/schedule/model"
	"energy-mk/internal/source"
	"energy-mk/internal/source/ranok"
	"energy-mk/internal/source/svitlo"
	"energy-mk/internal/source/svitlo/live"
	"energy-mk/internal/store"
	"energy-mk/internal/svitloauth"
	"energy-mk/internal/svitloauth/testutil"
)

func testSvitloDayIntervals(dateLabel string) ([]store.SvitloCoverageAtom, []store.SvitloSnapshotInterval) {
	loc, _ := time.LoadLocation("Europe/Kyiv")
	day, _ := time.ParseInLocation("2006-01-02", dateLabel, loc)
	return []store.SvitloCoverageAtom{{Kind: store.SvitloKindDefinite, StartMinute: 0, EndMinute: 1440}},
		[]store.SvitloSnapshotInterval{{ID: "sv-" + dateLabel, QueueKey: "1.1", DateLabel: dateLabel,
			Start: day.UTC(), End: day.AddDate(0, 0, 1).UTC(), Certainty: "definite"}}
}

func seedSvitloObservationAt(t *testing.T, db *sql.DB, now time.Time, dateLabel, obsID, digest string) {
	t.Helper()
	ctx := context.Background()
	head, err := store.ReadSvitloAuthorization(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	var policyRev, opGen int64
	if err := db.QueryRowContext(ctx, `SELECT revision FROM regional_policy_revision WHERE region_id='mykolaiv'`).Scan(&policyRev); err != nil {
		t.Fatal(err)
	}
	if err := db.QueryRowContext(ctx, `SELECT generation FROM operator_policy WHERE region_id='mykolaiv' AND operator_id='mykolaivoblenergo'`).Scan(&opGen); err != nil {
		t.Fatal(err)
	}
	endpoint, _ := svitloEndpointID("mykolaiv", "mykolaivoblenergo")
	coverage, intervals := testSvitloDayIntervals(dateLabel)
	rev, err := store.WriteSvitloSnapshot(ctx, db, store.SvitloSnapshotInput{
		ID:       svitloSnapshotID("mykolaiv", "mykolaivoblenergo", "1.1", dateLabel),
		RegionID: "mykolaiv", OperatorID: "mykolaivoblenergo", QueueKey: "1.1", DateLabel: dateLabel,
		PublicationState: "scheduled", FetchedAt: now, FirstObservedAt: now,
		PayloadVersion: svitlo.PageContractVersion, CanonicalDigest: digest, SourceRole: "fallback",
		Intervals: intervals, Coverage: coverage,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.CommitSvitloObservation(ctx, db, store.SvitloCommitObservationInput{
		ID: obsID, GrantGeneration: head.Current.Generation, RegionID: "mykolaiv",
		OperatorID: "mykolaivoblenergo", EndpointID: endpoint, PolicyRevision: policyRev,
		OperatorGeneration: opGen, ObservedAt: now, Publications: []store.PublicationRevision{rev},
	}); err != nil {
		t.Fatalf("commit %s: %v", obsID, err)
	}
	_ = store.CommitSvitloScopeHealth(ctx, db, store.SvitloScopeHealth{
		GrantGeneration: head.Current.Generation, RegionID: "mykolaiv", OperatorID: "mykolaivoblenergo",
		EndpointID: endpoint, PolicyRevision: policyRev, OperatorGeneration: opGen,
		LastSuccessAt: &now, PayloadVersion: svitlo.PageContractVersion, UpdatedAt: now,
	})
}

func TestSvitloManifestRemovalAndReplacementFenceProductionReads(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 20, 10, 0, 0, 0, time.UTC)
	pipe, db, provider, _ := newSvitloDeliveryFixture(t, now, svitloTestPage(svitlo.ApprovedProfiles()["mykolaiv"], "Сьогодні, 20.12.2026"))
	snapshot, present, err := provider.Current()
	if err != nil || !present {
		t.Fatalf("fixture provider: present=%v err=%v", present, err)
	}
	snapshot.Grant.Synthetic = false
	if err := svitloauth.ValidateAt(&snapshot.Grant, now); err != nil {
		t.Fatal(err)
	}
	snapshot.Digest, err = svitloauth.GrantDigest(&snapshot.Grant)
	if err != nil {
		t.Fatal(err)
	}
	provider.set(snapshot, true, nil)
	if err := pipe.svitlo.ReconcileStartup(ctx); err != nil {
		t.Fatalf("reconcile production manifest fixture: %v", err)
	}
	body, err := testutil.DeploymentManifestBytes(snapshot.Grant)
	if err != nil {
		t.Fatal(err)
	}
	path := writeRestrictedManifest(t, body)
	t.Setenv(config.EnvSvitloFallbackManifest, path)
	seedSvitloObservationAt(t, db, now, "2026-12-20", "obs-sec-1", "digest-sec-1")

	snaps, err := pipe.loadSnapshots(ctx, "mykolaiv", "mykolaivoblenergo", "1.1")
	if err != nil || len(snaps) == 0 {
		t.Fatalf("command before removal snapshots=%d err=%v", len(snaps), err)
	}
	if profiles, err := (&alertProfiles{db: db, pipeline: pipe}).ActiveProfiles(ctx); err != nil || len(profiles) == 0 || profiles[0].Source != "svitlo" {
		t.Fatalf("alert profiles before removal = %+v err=%v", profiles, err)
	}
	req := PreviewRequest{Region: "mykolaiv", Operator: "mykolaivoblenergo", Queue: "1.1",
		Message: PreviewNow, Now: now, Thresholds: ranok.Thresholds{FetchRecency: 15 * time.Minute, MaxPublicationAge: 24 * time.Hour}}
	preview := func() error {
		conn, err := db.Conn(ctx)
		if err != nil {
			return err
		}
		defer conn.Close()
		_, err = LoadPreviewData(ctx, conn, req)
		return err
	}
	if err := preview(); err != nil {
		t.Fatalf("preview before removal: %v", err)
	}

	// Removed manifest: no command, alert profile or preview may read persisted
	// selection evidence.
	provider.set(svitloauth.Snapshot{}, false, nil)
	snaps, err = pipe.loadSnapshots(ctx, "mykolaiv", "mykolaivoblenergo", "1.1")
	if err != nil || len(snaps) != 0 {
		t.Fatalf("command after removal snapshots=%d err=%v", len(snaps), err)
	}
	if profiles, err := (&alertProfiles{db: db, pipeline: pipe}).ActiveProfiles(ctx); err != nil || len(profiles) != 0 {
		if len(profiles) > 0 && profiles[0].Source != "" {
			t.Fatalf("alert profile retained revoked source: %+v err=%v", profiles[0], err)
		}
	}
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	if err := preview(); err == nil {
		t.Fatal("preview accepted Svitlo evidence after manifest removal")
	}

	// Replaced manifest with different digest also fences old selection.
	replacement := testutil.GrantForScopes(now, "mykolaiv")
	replacement.GrantID = "replacement-test-grant"
	if err := svitloauth.ValidateAt(&replacement, now); err != nil {
		t.Fatal(err)
	}
	digest, err := svitloauth.GrantDigest(&replacement)
	if err != nil {
		t.Fatal(err)
	}
	provider.set(svitloauth.Snapshot{Grant: replacement, Digest: digest, LoadedAt: now}, true, nil)
	snaps, err = pipe.loadSnapshots(ctx, "mykolaiv", "mykolaivoblenergo", "1.1")
	if err != nil || len(snaps) != 0 {
		t.Fatalf("command after replacement snapshots=%d err=%v", len(snaps), err)
	}
	if profiles, err := (&alertProfiles{db: db, pipeline: pipe}).ActiveProfiles(ctx); err != nil || len(profiles) != 0 {
		if len(profiles) > 0 && profiles[0].Source != "" {
			t.Fatalf("alert profile retained replaced manifest source: %+v err=%v", profiles[0], err)
		}
	}
}

func TestSvitloPreviousDayRejectsOldGenerationAndAcceptsCurrent(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 20, 10, 0, 0, 0, time.UTC)
	pipe, db, provider, _ := newSvitloDeliveryFixture(t, now, svitloTestPage(svitlo.ApprovedProfiles()["mykolaiv"], "Сьогодні, 20.12.2026"))
	seedSvitloObservationAt(t, db, now, "2026-12-20", "obs-gen1-today", "digest-gen1-today")
	seedSvitloObservationAt(t, db, now.Add(-time.Hour), "2026-12-19", "obs-gen1-prev", "digest-gen1-prev")

	// Revoke and reauthorize, advancing the grant generation.
	provider.set(svitloauth.Snapshot{}, false, nil)
	if _, err := pipe.svitlo.Enforce(ctx); err != nil {
		t.Fatal(err)
	}
	provider.set(svitloSnapshotForScopes(t, now, "mykolaiv"), true, nil)
	if err := pipe.svitlo.ReconcileStartup(ctx); err != nil {
		t.Fatal(err)
	}
	seedSvitloObservationAt(t, db, now, "2026-12-20", "obs-gen2-today", "digest-gen2-today")
	gated, err := gateForTest(ctx, pipe, db)
	if err != nil {
		t.Fatal(err)
	}
	today := model.Snapshot{Source: "svitlo", Region: "mykolaiv", Operator: "mykolaivoblenergo", Queue: "1.1", DateLabel: "2026-12-20"}
	if previous, err := pipe.loadPreviousDaySnapshot(gated, db, today); err != nil || previous != nil {
		t.Fatalf("old-generation previous-day helper = %+v err=%v", previous, err)
	}

	snaps, err := pipe.loadSnapshots(ctx, "mykolaiv", "mykolaivoblenergo", "1.1")
	if err != nil {
		t.Fatal(err)
	}
	for _, snap := range snaps {
		if snap.DateLabel == "2026-12-19" {
			t.Fatalf("old-generation previous day leaked into resolution: %+v", snap)
		}
	}
	// Fresh previous-day evidence under the current generation is accepted.
	seedSvitloObservationAt(t, db, now, "2026-12-19", "obs-gen2-prev", "digest-gen2-prev")
	if previous, err := pipe.loadPreviousDaySnapshot(gated, db, today); err != nil || previous == nil || previous.DateLabel != "2026-12-19" {
		t.Fatalf("current-generation previous-day helper = %+v err=%v", previous, err)
	}
	snaps, err = pipe.loadSnapshots(ctx, "mykolaiv", "mykolaivoblenergo", "1.1")
	if err != nil {
		t.Fatal(err)
	}
	found := false
	for _, snap := range snaps {
		if snap.DateLabel == "2026-12-19" && snap.Source == "svitlo" && snap.Coverage != nil {
			found = true
		}
	}
	if !found {
		t.Fatalf("current-generation previous day missing: %+v", snaps)
	}
}

func gateForTest(ctx context.Context, pipe *Pipeline, reader appSQLReader) (context.Context, error) {
	gated := pipe.gateSvitloRead(ctx, reader)
	allowed, generation := svitloReadGateFromContext(gated)
	if !allowed || generation <= 0 {
		return gated, fmt.Errorf("test manifest gate unavailable")
	}
	return gated, nil
}

func TestSvitloBatchProfileGateUsesManifest(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 20, 10, 0, 0, 0, time.UTC)
	pipe, db, provider, _ := newSvitloDeliveryFixture(t, now, svitloTestPage(svitlo.ApprovedProfiles()["mykolaiv"], "Сьогодні, 20.12.2026"))
	seedSvitloObservationAt(t, db, now, "2026-12-20", "obs-batch-gate", "digest-batch-gate")
	readSource := func() model.SourceID {
		var source model.SourceID
		err := store.WithTx(ctx, db, func(tx *sql.Tx) error {
			gated := pipe.gateSvitloRead(ctx, tx)
			profile, ok, err := loadAlertProfileTx(gated, tx, "profile-svitlo")
			if err != nil {
				return err
			}
			if !ok {
				return fmt.Errorf("profile missing")
			}
			source = profile.Source
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		return source
	}
	if got := readSource(); got != "svitlo" {
		t.Fatalf("batch profile source = %q, want svitlo", got)
	}
	provider.set(svitloauth.Snapshot{}, false, nil)
	if got := readSource(); got == "svitlo" {
		t.Fatal("batch profile resolved Svitlo after manifest removal")
	}
}

func TestSvitloRefreshFirstObservedAndUnpublishedIntervals(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 20, 10, 0, 0, 0, time.UTC)
	db := newSvitloAuthorityTestDB(t)
	pipe := &Pipeline{db: db, clock: clock.NewFakeClock(now)}
	profile := svitlo.ApprovedProfiles()["mykolaiv"]
	cells := []svitlo.Cell{{Kind: svitlo.KindDefinite, StartMinute: 0, EndMinute: 1440}}
	day := svitlo.Day{DateLabel: "2026-12-20", State: svitlo.DayStateScheduled, Cells: cells, Coverage: cells}
	queue := svitlo.Queue{Queue: "1.1", ExternalID: "1.1"}
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	location, err := time.LoadLocation("Europe/Kyiv")
	if err != nil {
		t.Fatal(err)
	}
	_, oldIntervals, err := svitloIntervals(location, queue.Queue, day, model.StateScheduled)
	if err != nil {
		t.Fatal(err)
	}
	oldFirst := now.Add(-time.Hour)
	old := store.SvitloSnapshotInput{
		ID: svitloSnapshotID("mykolaiv", "mykolaivoblenergo", queue.Queue, day.DateLabel),
		RegionID: "mykolaiv", OperatorID: "mykolaivoblenergo", EndpointID: "mykolaiv",
		QueueKey: queue.Queue, DateLabel: day.DateLabel, PublicationState: "scheduled",
		FetchedAt: oldFirst, FirstObservedAt: oldFirst, PayloadVersion: profile.Version,
		CanonicalDigest: "old-digest", SourceRole: "fallback", Intervals: oldIntervals,
		Coverage: []store.SvitloCoverageAtom{{Kind: store.SvitloKindDefinite, StartMinute: 0, EndMinute: 1440}},
	}
	if _, err := store.WriteSvitloSnapshotTx(ctx, tx, old); err != nil {
		t.Fatal(err)
	}
	changedAt := now.Add(time.Minute)
	changed, err := pipe.buildSvitloSnapshotInput(ctx, tx, profile, "mykolaiv", "mykolaivoblenergo", "mykolaiv", queue, day, changedAt)
	if err != nil {
		t.Fatal(err)
	}
	if !changed.FirstObservedAt.Equal(changedAt) {
		t.Fatalf("first observed across changed digest = %s, want %s", changed.FirstObservedAt, changedAt)
	}
	if _, err := store.RecordSvitloFirstObservedTx(ctx, tx, store.SvitloFirstObservationKey{
		RegionID: "mykolaiv", OperatorID: "mykolaivoblenergo", EndpointID: "mykolaiv",
		QueueKey: "1.1", DateLabel: day.DateLabel, Digest: changed.CanonicalDigest,
	}, oldFirst); err != nil {
		t.Fatal(err)
	}
	preserved := changed
	preserved.FirstObservedAt = oldFirst
	if _, err := store.WriteSvitloSnapshotTx(ctx, tx, preserved); err != nil {
		t.Fatal(err)
	}
	same, err := pipe.buildSvitloSnapshotInput(ctx, tx, profile, "mykolaiv", "mykolaivoblenergo", "mykolaiv", queue, day, now.Add(2*time.Minute))
	if err != nil {
		t.Fatal(err)
	}
	if !same.FirstObservedAt.Equal(oldFirst) {
		t.Fatalf("first observed for identical digest = %s, want %s", same.FirstObservedAt, oldFirst)
	}
	tentative := day
	tentative.DateLabel = "2026-12-21"
	tentative.Tentative = true
	tent, err := pipe.buildSvitloSnapshotInput(ctx, tx, profile, "mykolaiv", "mykolaivoblenergo", "mykolaiv", queue, tentative, now)
	if err != nil {
		t.Fatal(err)
	}
	if tent.PublicationState != "unpublished" || len(tent.Intervals) != 0 {
		t.Fatalf("tentative refresh input state=%s intervals=%d", tent.PublicationState, len(tent.Intervals))
	}
	if err := tx.Rollback(); err != nil {
		t.Fatal(err)
	}
}

type sequencedSvitloProvider struct {
	calls    int
	switchAt int
	old      svitloauth.Snapshot
	next     svitloauth.Snapshot
}

func (p *sequencedSvitloProvider) Current() (svitloauth.Snapshot, bool, error) {
	p.calls++
	if p.calls < p.switchAt {
		return p.old.Clone(), true, nil
	}
	return p.next.Clone(), true, nil
}

func TestSvitloPollManifestChangedBetweenEnforceAndDispatch(t *testing.T) {
	ctx := context.Background()
	f := newSvitloPollFixture(t, "mykolaiv")
	scope, err := f.authority.Scope(ctx, "mykolaiv", "mykolaivoblenergo")
	if err != nil || !scope.Authorized || !scope.Eligible {
		t.Fatalf("scope = %+v err=%v", scope, err)
	}
	oldProvider := f.authority.provider.(*switchableSvitloProvider)
	oldSnapshot, present, err := oldProvider.Current()
	if err != nil || !present {
		t.Fatalf("old snapshot present=%v err=%v", present, err)
	}
	replacement := oldSnapshot.Grant
	replacement.GrantID = "replacement-between-enforce-and-dispatch"
	if err := svitloauth.ValidateAt(&replacement, f.now.Now()); err != nil {
		t.Fatal(err)
	}
	nextDigest, err := svitloauth.GrantDigest(&replacement)
	if err != nil {
		t.Fatal(err)
	}
	f.authority.provider = &sequencedSvitloProvider{
		switchAt: 2, old: oldSnapshot,
		next: svitloauth.Snapshot{Grant: replacement, Digest: nextDigest, LoadedAt: f.now.Now()},
	}
	coord, err := live.NewCoordinator(f.db, live.WithCoordinatorClock(f.now.Now))
	if err != nil {
		t.Fatal(err)
	}
	poller := &miyinvertorPoller{clock: f.now, svitlo: &svitloPollDeps{
		authority: f.authority, coordinator: coord, history: f.history, db: f.db,
		clientOptions: []live.Option{live.WithRoundTripper(f.svitlo)},
	}}
	cand := &svitloCandidate{region: "mykolaiv", operator: "mykolaivoblenergo",
		generation: scope.GrantGeneration, scope: scope}
	results, failures, err := poller.pollSvitloRegion(ctx, source.Region{ID: "mykolaiv"}, []*svitloCandidate{cand})
	if err != nil || len(results) != 0 || len(failures) != 0 {
		t.Fatalf("dispatch after manifest change results=%d failures=%d err=%v", len(results), len(failures), err)
	}
	if count, _ := f.svitlo.counts(); count != 0 {
		t.Fatalf("Svitlo transport calls after manifest change = %d, want 0", count)
	}
}

func TestSvitloFailedPollLeavesNoObservationAndLaterUsesOwnTime(t *testing.T) {
	ctx := context.Background()
	f := newSvitloPollFixture(t, "mykolaiv")
	scope, err := f.authority.Scope(ctx, "mykolaiv", "mykolaivoblenergo")
	if err != nil || !scope.Authorized || !scope.Eligible {
		t.Fatalf("scope = %+v err=%v", scope, err)
	}
	loc, err := time.LoadLocation("Europe/Kyiv")
	if err != nil {
		t.Fatal(err)
	}
	failAt := f.now.Now()
	dateLabel := failAt.In(loc).Format("2006-01-02")
	cells := []svitlo.Cell{{Kind: svitlo.KindDefinite, StartMinute: 0, EndMinute: 1440}}
	day := svitlo.Day{DateLabel: dateLabel, State: svitlo.DayStateScheduled, Cells: cells, Coverage: cells}
	queue := svitlo.Queue{Queue: "1.1", ExternalID: "1.1", Days: []svitlo.Day{day}}
	schedule := svitlo.OperatorSchedule{Region: "mykolaiv", Operator: "mykolaivoblenergo", Queues: []svitlo.Queue{queue}}
	profile := svitlo.ApprovedProfiles()["mykolaiv"]
	poller := &miyinvertorPoller{clock: f.now, svitlo: &svitloPollDeps{db: f.db, authority: f.authority, history: f.history}}
	badScope := scope
	badScope.PolicyRevision = scope.PolicyRevision + 1
	bad := &svitloCandidate{region: "mykolaiv", operator: "mykolaivoblenergo", generation: scope.GrantGeneration, scope: badScope}
	if _, _, _, err := poller.commitSvitloSection(ctx, source.Region{ID: "mykolaiv"}, bad, profile, schedule, failAt); err == nil {
		t.Fatal("failed observation commit returned nil")
	}
	_, digest := svitloSnapshotStateAndDigest("mykolaiv", "mykolaivoblenergo", profile.Endpoint, queue, day)
	countObs := func() int {
		var count int
		if err := f.db.QueryRowContext(ctx, `SELECT count(*) FROM snapshot_observations WHERE source_id='svitlo:mykolaiv' AND region_id='mykolaiv' AND operator_id='mykolaivoblenergo' AND queue_key='1.1' AND date_label=? AND digest=?`, dateLabel, digest).Scan(&count); err != nil {
			t.Fatal(err)
		}
		return count
	}
	if got := countObs(); got != 0 {
		t.Fatalf("failed poll left %d snapshot observation rows", got)
	}
	later := failAt.Add(5 * time.Minute)
	good := &svitloCandidate{region: "mykolaiv", operator: "mykolaivoblenergo", generation: scope.GrantGeneration, scope: scope}
	if _, _, _, err := poller.commitSvitloSection(ctx, source.Region{ID: "mykolaiv"}, good, profile, schedule, later); err != nil {
		t.Fatalf("later successful poll: %v", err)
	}
	if got := countObs(); got != 1 {
		t.Fatalf("successful poll observation rows = %d, want 1", got)
	}
	var first string
	if err := f.db.QueryRowContext(ctx, `SELECT first_observed_at FROM snapshot_observations WHERE source_id='svitlo:mykolaiv' AND region_id='mykolaiv' AND operator_id='mykolaivoblenergo' AND queue_key='1.1' AND date_label=? AND digest=?`, dateLabel, digest).Scan(&first); err != nil {
		t.Fatal(err)
	}
	if !parseTime(first).Equal(later) {
		t.Fatalf("first observed = %s, want later successful poll time %s", first, later)
	}
}

func TestSvitloFirstObservedReappearingDigestPollRefreshParity(t *testing.T) {
	ctx := context.Background()
	db := newSvitloAuthorityTestDB(t)
	now := time.Date(2026, 12, 20, 10, 0, 0, 0, time.UTC)
	profile := svitlo.ApprovedProfiles()["mykolaiv"]
	d0Cells := []svitlo.Cell{{Kind: svitlo.KindDefinite, StartMinute: 0, EndMinute: 1440}}
	d1Cells := []svitlo.Cell{{Kind: svitlo.KindDefinite, StartMinute: 0, EndMinute: 60},
		{Kind: svitlo.KindOn, StartMinute: 60, EndMinute: 1440}}
	day0 := svitlo.Day{DateLabel: "2026-12-20", State: svitlo.DayStateScheduled, Cells: d0Cells, Coverage: d0Cells}
	day1 := svitlo.Day{DateLabel: "2026-12-20", State: svitlo.DayStateScheduled, Cells: d1Cells, Coverage: d1Cells}
	queueFor := func(day svitlo.Day) svitlo.Queue {
		return svitlo.Queue{Queue: "1.1", ExternalID: "1.1", Days: []svitlo.Day{day}}
	}
	schedule := svitlo.OperatorSchedule{Region: "mykolaiv", Operator: "mykolaivoblenergo", Queues: []svitlo.Queue{queueFor(day0)}}
	poller := &miyinvertorPoller{historyDB: db}
	t0, t1, t2 := now, now.Add(10*time.Minute), now.Add(20*time.Minute)
	_, firstPoll, err := poller.buildSvitloSnapshots(ctx, "mykolaiv", "mykolaivoblenergo", profile, schedule, t0)
	if err != nil || len(firstPoll) != 1 {
		t.Fatalf("first poll inputs=%d err=%v", len(firstPoll), err)
	}
	if !firstPoll[0].FirstObservedAt.Equal(t0) || firstPoll[0].EndpointID != "mykolaiv" {
		t.Fatalf("first poll observation = %+v", firstPoll[0])
	}
	if err := store.WithTx(ctx, db, func(tx *sql.Tx) error {
		_, err := store.WriteSvitloSnapshotTx(ctx, tx, firstPoll[0])
		return err
	}); err != nil {
		t.Fatalf("persist first poll snapshot: %v", err)
	}
	pipe := &Pipeline{db: db, clock: clock.NewFakeClock(now)}
	buildRefresh := func(day svitlo.Day, at time.Time) store.SvitloSnapshotInput {
		var input store.SvitloSnapshotInput
		if err := store.WithTx(ctx, db, func(tx *sql.Tx) error {
			var err error
			input, err = pipe.buildSvitloSnapshotInput(ctx, tx, profile, "mykolaiv", "mykolaivoblenergo", "mykolaiv", queueFor(day), day, at)
			if err != nil {
				return err
			}
			_, err = store.WriteSvitloSnapshotTx(ctx, tx, input)
			return err
		}); err != nil {
			t.Fatal(err)
		}
		return input
	}
	changed := buildRefresh(day1, t1)
	if changed.CanonicalDigest == firstPoll[0].CanonicalDigest || !changed.FirstObservedAt.Equal(t1) {
		t.Fatalf("changed refresh digest/first = %s/%s", changed.CanonicalDigest, changed.FirstObservedAt)
	}
	reappearedRefresh := buildRefresh(day0, t2)
	if reappearedRefresh.CanonicalDigest != firstPoll[0].CanonicalDigest || !reappearedRefresh.FirstObservedAt.Equal(t0) {
		t.Fatalf("reappeared refresh digest/first = %s/%s, want %s/%s",
			reappearedRefresh.CanonicalDigest, reappearedRefresh.FirstObservedAt, firstPoll[0].CanonicalDigest, t0)
	}
	_, reappearedPoll, err := poller.buildSvitloSnapshots(ctx, "mykolaiv", "mykolaivoblenergo", profile, schedule, t2.Add(time.Minute))
	if err != nil || len(reappearedPoll) != 1 || !reappearedPoll[0].FirstObservedAt.Equal(t0) ||
		reappearedPoll[0].CanonicalDigest != reappearedRefresh.CanonicalDigest || reappearedPoll[0].EndpointID != "mykolaiv" {
		t.Fatalf("reappeared poll = %+v err=%v", reappearedPoll, err)
	}
}

func TestSvitloScopeHealthFreshnessAndStrictCeiling(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 20, 10, 0, 0, 0, time.UTC)
	pipe, db, provider, _ := newSvitloDeliveryFixture(t, now, svitloTestPage(svitlo.ApprovedProfiles()["mykolaiv"], "Сьогодні, 20.12.2026"))
	seedSvitloObservationAt(t, db, now.Add(-29*time.Minute), "2026-12-20", "obs-fresh", "digest-fresh")
	scope := store.BatchScope{Source: "svitlo", Region: "mykolaiv", Operator: "mykolaivoblenergo", Queue: "1.1", DateLabel: "2026-12-20"}
	freshness, _, err := batchFreshnessTx(ctx, db, scope, now, ranok.Thresholds{FetchRecency: 15 * time.Minute, MaxPublicationAge: 24 * time.Hour})
	if err != nil || !freshness.HasLastSuccess {
		t.Fatalf("fresh scope health: %+v err=%v", freshness, err)
	}
	if _, ok, err := latestAuthoritativeSnapshot(ctx, db, scope, freshness); err != nil || !ok {
		t.Fatalf("fresh Svitlo snapshot unusable ok=%v err=%v", ok, err)
	}
	if _, err := db.ExecContext(ctx, `UPDATE svitlo_scope_health SET last_success_at=? WHERE region_id='mykolaiv'`, formatTime(now.Add(-30*time.Minute))); err != nil {
		t.Fatal(err)
	}
	freshness, _, _ = batchFreshnessTx(ctx, db, scope, now, ranok.Thresholds{FetchRecency: 15 * time.Minute, MaxPublicationAge: 24 * time.Hour})
	if _, ok, _ := latestAuthoritativeSnapshot(ctx, db, scope, freshness); ok {
		t.Fatal("exactly 30 minutes was usable")
	}
	if _, err := db.ExecContext(ctx, `UPDATE svitlo_scope_health SET last_success_at=?, stale=1 WHERE region_id='mykolaiv'`, formatTime(now.Add(-time.Minute))); err != nil {
		t.Fatal(err)
	}
	if _, ok, _ := latestAuthoritativeSnapshot(ctx, db, scope, func() ranok.Freshness {
		f, _, _ := batchFreshnessTx(ctx, db, scope, now, ranok.Thresholds{FetchRecency: 15 * time.Minute, MaxPublicationAge: 24 * time.Hour})
		return f
	}()); ok {
		t.Fatal("stale Svitlo scope health was usable")
	}
	provider.set(svitloauth.Snapshot{}, false, nil)
	if _, err := pipe.svitlo.Enforce(ctx); err != nil {
		t.Fatal(err)
	}
	f, _, _ := batchFreshnessTx(ctx, db, scope, now, ranok.Thresholds{FetchRecency: 15 * time.Minute, MaxPublicationAge: 24 * time.Hour})
	if f.HasLastSuccess {
		t.Fatal("revoked Svitlo scope health was usable")
	}
	_ = fmt.Sprint(sql.ErrNoRows)
	_ = context.Background
	_ = model.StateUnknown
}
