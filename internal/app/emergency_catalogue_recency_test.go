package app

import (
	"context"
	"errors"
	"testing"
	"time"

	"energy-mk/internal/alert"
	"energy-mk/internal/clock"
	"energy-mk/internal/schedule/status"
	"energy-mk/internal/source"
	"energy-mk/internal/source/offenergy"
	"energy-mk/internal/source/ranok"
	"energy-mk/internal/store"
)

func catalogueEvidenceInput(at time.Time, state store.EmergencyState, digest string) ([]store.CatalogueObservation, store.EmergencyEvidence) {
	evidence := store.EmergencyEvidence{
		Source:     offenergy.SourceID,
		Region:     offenergy.Region,
		Operator:   offenergy.Operator,
		GAV:        store.EmergencyCatalogue{State: state, Digest: digest},
		SGAV:       store.EmergencyCatalogue{State: state, Digest: digest},
		ObservedAt: at,
	}
	observations := make([]store.CatalogueObservation, 0, 2)
	for _, kind := range []string{offenergy.CatalogueGAV.Label(), offenergy.CatalogueSGAV.Label()} {
		observations = append(observations, store.CatalogueObservation{
			Source:     evidence.Source,
			Region:     evidence.Region,
			Operator:   evidence.Operator,
			Role:       "primary",
			Kind:       kind,
			Digest:     digest,
			ObservedAt: at,
		})
	}
	return observations, evidence
}

// TestCatalogueClearRecencyReadsAndOutOfOrderWrites covers the durable clear
// observation through the real store and reader: a committed clear round is
// current only until the fetch-recency bound passes, an out-of-order round
// cannot move the instant forward, and a failed round writes nothing.
func TestCatalogueClearRecencyReadsAndOutOfOrderWrites(t *testing.T) {
	ctx := context.Background()
	cfg := pipelineConfig(t)
	db := openTestDB(t, cfg)
	now := clock.NewFakeClock(time.Date(2026, 12, 3, 9, 0, 0, 0, time.UTC))
	recency := cfg.FetchRecency
	source := newEmergencyEvidenceSource(db, now, recency)

	read := func(label string, s *emergencyEvidenceSource, want alert.EmergencyState) {
		t.Helper()
		evidence, err := s.forScope(ctx, alert.MykolaivRegion)
		if err != nil {
			t.Fatalf("%s: %v", label, err)
		}
		if evidence.State != want {
			t.Fatalf("%s state = %q, want %q", label, evidence.State, want)
		}
	}

	observations, evidence := catalogueEvidenceInput(now.Now(), store.EmergencyClear, "clear")
	if _, err := store.RecordCatalogueEvidence(ctx, db, observations, evidence); err != nil {
		t.Fatalf("commit clear round: %v", err)
	}
	read("clear at commit", source, alert.EmergencyClear)

	// A rebuilt reader has no cached verdict: durability lives in the rows.
	restarted := newEmergencyEvidenceSource(db, now, recency)
	read("clear after restart", restarted, alert.EmergencyClear)

	now.Advance(recency + time.Second)
	read("expired clear", source, alert.EmergencyUnknown)
	read("expired clear after restart", newEmergencyEvidenceSource(db, now, recency), alert.EmergencyUnknown)

	lastObserved := func() string {
		t.Helper()
		var got string
		if err := db.QueryRowContext(ctx, `SELECT last_observed_at FROM snapshot_observations
WHERE source_id=? AND region_id=? AND operator_id=? AND queue_key=? AND digest='clear'`,
			string(offenergy.SourceID), string(offenergy.Region), string(offenergy.Operator), offenergy.CatalogueGAV.Label()).Scan(&got); err != nil {
			t.Fatalf("read last observation: %v", err)
		}
		return got
	}
	before := lastObserved()

	// A late round carrying an older fetch instant must not move the durable
	// observation or resurrect the expired clear.
	older := now.Now().Add(-recency - time.Hour)
	staleObservations, staleEvidence := catalogueEvidenceInput(older, store.EmergencyClear, "clear")
	if _, err := store.RecordCatalogueEvidence(ctx, db, staleObservations, staleEvidence); err != nil {
		t.Fatalf("out-of-order round: %v", err)
	}
	if got := lastObserved(); got != before {
		t.Fatalf("out-of-order last observation = %s, want %s", got, before)
	}
	read("after out-of-order round", source, alert.EmergencyUnknown)

	// A round rejected at the validation boundary cannot write a newer instant.
	_, failedEvidence := catalogueEvidenceInput(now.Now(), store.EmergencyClear, "clear")
	badObservations, _ := catalogueEvidenceInput(now.Now(), store.EmergencyClear, "clear")
	badObservations[0].Digest = ""
	if _, err := store.RecordCatalogueEvidence(ctx, db, badObservations, failedEvidence); err == nil {
		t.Fatal("invalid catalogue round was accepted")
	}
	if got := lastObserved(); got != before {
		t.Fatalf("failed round last observation = %s, want %s", got, before)
	}
	read("after failed round", source, alert.EmergencyUnknown)
}

// TestScheduleValidityReleasedByFreshClear pins the dispatch gate: the same
// real Mykolaiv profile and usable snapshot become dispatchable only while the
// clear verdict has fresh catalogue observations.
func TestScheduleValidityReleasedByFreshClear(t *testing.T) {
	ctx := context.Background()
	f := newPipelineFixture(t)
	if err := f.pipe.PollRound(ctx); err != nil {
		t.Fatalf("poll round: %v", err)
	}
	validity := &scheduleValidity{pipeline: f.pipe}
	record := func(state store.EmergencyState, digest string) {
		t.Helper()
		observations, evidence := catalogueEvidenceInput(f.now.Now(), state, digest)
		if _, err := store.RecordCatalogueEvidence(ctx, f.db, observations, evidence); err != nil {
			t.Fatalf("record %s evidence: %v", state, err)
		}
	}
	expect := func(state store.EmergencyState, digest string, want bool) {
		t.Helper()
		record(state, digest)
		usable, err := validity.ScheduleUsable(ctx, "profile-4242")
		if err != nil {
			t.Fatalf("%s ScheduleUsable: %v", state, err)
		}
		if usable != want {
			t.Fatalf("%s ScheduleUsable = %v, want %v", state, usable, want)
		}
	}

	expect(store.EmergencyActive, "gav-active", false)
	expect(store.EmergencyUnknown, "gav-unknown", false)
	expect(store.EmergencyClear, "clear", true)

	// The trust surface reads the same verdict: a freshly observed clear is
	// reported as clear, and the same episode becomes unresolved once both
	// catalogue observations age past the fetch bound.
	emergency := &telegramStatus{pipeline: f.pipe}
	state, err := emergency.emergency(ctx, offenergy.Region)
	if err != nil {
		t.Fatalf("fresh clear emergency: %v", err)
	}
	if state != status.EmergencyClear {
		t.Fatalf("fresh clear emergency = %q, want %q", state, status.EmergencyClear)
	}

	// Once the catalogue fetch instants age past the bound, the same clear
	// episode no longer releases the queue.
	f.now.Advance(f.pipe.thresholds.FetchRecency + time.Second)
	state, err = emergency.emergency(ctx, offenergy.Region)
	if err != nil {
		t.Fatalf("stale clear emergency: %v", err)
	}
	if state != status.EmergencyUnresolved {
		t.Fatalf("stale clear emergency = %q, want %q", state, status.EmergencyUnresolved)
	}

	usable, err := validity.ScheduleUsable(ctx, "profile-4242")
	if err != nil {
		t.Fatalf("stale clear ScheduleUsable: %v", err)
	}
	if usable {
		t.Fatal("expired clear left the Mykolaiv queue usable")
	}
}

// TestCatalogueClearRecencyRejectsInvalidFetchInstants proves a valid
// catalogue whose fetch instant is zero or in the future is never a successful
// observation: it writes no catalogue row, contributes no last observation,
// and fails the round closed as unknown instead of clear.
func TestCatalogueClearRecencyRejectsInvalidFetchInstants(t *testing.T) {
	now := time.Date(2026, 12, 3, 9, 0, 0, 0, time.UTC)
	cases := []struct {
		name       string
		gavFetched time.Time
	}{
		{name: "future fetch", gavFetched: now.Add(time.Minute)},
		{name: "zero fetch"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			cfg := pipelineConfig(t)
			db := openTestDB(t, cfg)
			clk := clock.NewFakeClock(now)
			poller := &miyinvertorPoller{
				clock:      clk,
				catalogues: &catalogueObservationRowStore{db: db},
				emergency:  &emergencyEvidenceRecorder{db: db},
				thresholds: ranok.Thresholds{FetchRecency: 15 * time.Minute, MaxPublicationAge: 24 * time.Hour},
				source:     offenergy.SourceID,
			}
			gav := offenergy.Catalogue{
				Kind:      offenergy.CatalogueGAV,
				Valid:     true,
				Digest:    "gav-invalid-fetch",
				FetchedAt: tc.gavFetched,
			}
			sgav := offenergy.Catalogue{
				Kind:      offenergy.CatalogueSGAV,
				Valid:     true,
				Digest:    "sgav-current",
				FetchedAt: now,
			}

			decision, err := poller.evaluateCatalogueEvidence(ctx, evidenceTestSelection(), evidenceTestRegion(), evidenceTestFetch(),
				normalizedPayload{GAV: gav, SGAV: sgav}, now)
			if err != nil {
				t.Fatalf("evaluate catalogue evidence: %v", err)
			}
			evidence, err := poller.recordCatalogueEvidenceOnly(ctx, decision, true)
			if err != nil {
				t.Fatalf("record catalogue evidence: %v", err)
			}
			if evidence == nil {
				t.Fatal("apply catalogue evidence returned no health evidence")
			}
			if evidence.EmergencyState != string(store.EmergencyUnknown) ||
				evidence.GAVState != string(store.EmergencyUnknown) ||
				evidence.SGAVState != string(store.EmergencyClear) {
				t.Fatalf("observed evidence = %+v, want gav unknown, sgav clear, emergency unknown", evidence)
			}

			var count int
			if err := db.QueryRowContext(ctx, `
SELECT COUNT(*) FROM snapshot_observations
WHERE source_id=? AND region_id=? AND operator_id=? AND queue_key IN (?,?)`,
				string(offenergy.SourceID), string(offenergy.Region), string(offenergy.Operator),
				offenergy.CatalogueGAV.Label(), offenergy.CatalogueSGAV.Label()).Scan(&count); err != nil {
				t.Fatalf("count catalogue observations: %v", err)
			}
			if count != 1 {
				t.Fatalf("catalogue observation rows = %d, want only the SGAV row", count)
			}
			var kind, digest, last string
			if err := db.QueryRowContext(ctx, `
SELECT queue_key, digest, COALESCE(last_observed_at, '') FROM snapshot_observations
WHERE source_id=? AND region_id=? AND operator_id=? AND queue_key IN (?,?)`,
				string(offenergy.SourceID), string(offenergy.Region), string(offenergy.Operator),
				offenergy.CatalogueGAV.Label(), offenergy.CatalogueSGAV.Label()).Scan(&kind, &digest, &last); err != nil {
				t.Fatalf("read catalogue observation: %v", err)
			}
			if kind != offenergy.CatalogueSGAV.Label() || digest != sgav.Digest || last == "" {
				t.Fatalf("written catalogue = %s/%q last_observed=%q, want SGAV/%q with a last observation",
					kind, digest, last, sgav.Digest)
			}

			var state string
			if err := db.QueryRowContext(ctx, `
SELECT state FROM emergency_episodes
WHERE source_id=? AND region_id=? AND operator_id=?`,
				string(offenergy.SourceID), string(offenergy.Region), string(offenergy.Operator)).Scan(&state); err != nil {
				t.Fatalf("read durable episode: %v", err)
			}
			if state != string(store.EmergencyUnknown) {
				t.Fatalf("durable episode state = %q, want %q", state, store.EmergencyUnknown)
			}
		})
	}
}

// TestCatalogueClearRecencyIndependentEvidenceWriteFailure proves the
// independent evidence path reports a persistence failure while keeping the
// original round failure discoverable through errors.Is.
func TestCatalogueClearRecencyIndependentEvidenceWriteFailure(t *testing.T) {
	ctx := context.Background()
	now := clock.NewFakeClock(time.Date(2026, 12, 3, 9, 0, 0, 0, time.UTC))
	sentinel := errors.New("catalogue persistence failed")
	causeErr := errors.New("schedule payload unusable")
	gav := offenergy.Catalogue{
		Kind:      offenergy.CatalogueGAV,
		Valid:     true,
		Rows:      []offenergy.QueueRow{{Enabled: true}},
		Digest:    "gav-active",
		FetchedAt: now.Now().Add(-time.Minute),
	}
	sgav := offenergy.Catalogue{
		Kind:      offenergy.CatalogueSGAV,
		Valid:     true,
		Digest:    "sgav-clear",
		FetchedAt: now.Now().Add(-time.Minute),
	}
	poller := &miyinvertorPoller{
		clock:      now,
		emergency:  &evidenceEmergencyRecorder{err: sentinel},
		thresholds: ranok.Thresholds{FetchRecency: 15 * time.Minute, MaxPublicationAge: 24 * time.Hour},
		source:     offenergy.SourceID,
	}
	selection := source.OperatorSelection{
		Source: &officialEvidenceSourceStub{
			reliabilitySource: &reliabilitySource{id: offenergy.SourceID},
			gav:               gav,
			sgav:              sgav,
		},
		Role: source.OperatorRolePrimary,
	}
	cases := []struct {
		name        string
		cause       error
		wantPartial bool
	}{
		{
			name: "partial bundle",
			cause: &offenergy.PartialBundleError{
				GAV:  gav,
				SGAV: offenergy.Catalogue{Kind: offenergy.CatalogueSGAV, Valid: false, Problem: "sgav unavailable"},
				Err:  causeErr,
			},
			wantPartial: true,
		},
		{name: "evidence fetch", cause: causeErr},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := poller.joinIndependentCatalogueEvidence(ctx, selection, evidenceTestRegion(), offenergy.Operator, now.Now(), tc.cause)
			if err == nil {
				t.Fatal("independent evidence write failure was swallowed")
			}
			if !errors.Is(err, sentinel) {
				t.Fatalf("error %v does not wrap the persistence failure %v", err, sentinel)
			}
			if !errors.Is(err, causeErr) {
				t.Fatalf("error %v does not preserve the original cause %v", err, causeErr)
			}
			var partial *offenergy.PartialBundleError
			if got := errors.As(err, &partial); got != tc.wantPartial {
				t.Fatalf("PartialBundleError discoverable = %v, want %v", got, tc.wantPartial)
			}
		})
	}
}
