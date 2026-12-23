package app

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"energy-mk/internal/apperr"
	"energy-mk/internal/clock"
	"energy-mk/internal/config"
	"energy-mk/internal/schedule/model"
	"energy-mk/internal/source"
	"energy-mk/internal/source/miyinvertor"
	"energy-mk/internal/source/offenergy"
	"energy-mk/internal/source/ranok"
)

// reliabilitySource is an operator source whose fetch behavior a test scripts.
// It records the requested region so a test can prove which source and which
// region were actually contacted.
type reliabilitySource struct {
	id           model.SourceID
	capabilities []source.Capability
	fetch        func(context.Context, source.FetchRequest) ([]source.OperatorFetch, error)

	mu    sync.Mutex
	calls map[model.RegionID]int
}

func (s *reliabilitySource) ID() model.SourceID { return s.id }

func (s *reliabilitySource) Capabilities() []source.Capability { return s.capabilities }

func (s *reliabilitySource) Fetch(ctx context.Context, request source.FetchRequest) ([]source.OperatorFetch, error) {
	s.mu.Lock()
	if s.calls == nil {
		s.calls = map[model.RegionID]int{}
	}
	s.calls[request.Region]++
	s.mu.Unlock()
	return s.fetch(ctx, request)
}

func (s *reliabilitySource) callCount(region model.RegionID) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.calls[region]
}

func readOfficialFixture(t *testing.T, name string) []byte {
	t.Helper()
	body, err := os.ReadFile(filepath.Join("..", "source", "offenergy", "testdata", name+".json"))
	if err != nil {
		t.Fatalf("read official fixture %s: %v", name, err)
	}
	return body
}

func officialEnvelope(t *testing.T) []byte {
	t.Helper()
	return []byte(fmt.Sprintf(`{"gpv":%s,"time_series":%s,"active":%s,"gav":%s,"sgav":%s}`,
		readOfficialFixture(t, "queues-type3"),
		readOfficialFixture(t, "time-series"),
		readOfficialFixture(t, "active-nov30"),
		readOfficialFixture(t, "gav-clear"),
		readOfficialFixture(t, "sgav-clear"),
	))
}

func officialEmptyActiveEnvelope(t *testing.T) []byte {
	t.Helper()
	return []byte(fmt.Sprintf(`{"gpv":%s,"time_series":%s,"active":[],"gav":%s,"sgav":%s}`,
		readOfficialFixture(t, "queues-type3"),
		readOfficialFixture(t, "time-series"),
		readOfficialFixture(t, "gav-clear"),
		readOfficialFixture(t, "sgav-clear"),
	))
}

func reliabilityRegistry(t *testing.T) *source.RegionRegistry {
	t.Helper()
	declared := source.DefaultRegions()
	regions := make([]source.Region, 0, len(declared))
	for _, region := range declared {
		if region.ID == "mykolaiv" || region.ID == "dnipro" || region.ID == "odesa" {
			regions = append(regions, region)
		}
	}
	registry, err := source.NewRegionRegistry(regions)
	if err != nil {
		t.Fatalf("region registry: %v", err)
	}
	return registry
}

// miyinvertorAnchorBody keeps the recorded operator pages usable at the test
// clock's 30 November anchor: the pages were recorded on 23-24 November, and
// relative-day labels must sit within one day of the poll anchor.
func miyinvertorAnchorBody(body []byte) []byte {
	shifted := strings.ReplaceAll(string(body), "23 листопада", "30 листопада")
	shifted = strings.ReplaceAll(shifted, "24 листопада", "1 грудня")
	return []byte(shifted)
}

func miyinvertorFetches(t *testing.T, region model.RegionID, at time.Time) []source.OperatorFetch {
	t.Helper()
	fixtures := miyinvertorFixtures(t)
	payload := func(operator model.OperatorID, name, page string) source.OperatorFetch {
		return source.OperatorFetch{
			Operator:     operator,
			OperatorName: name,
			Payload: source.RawPayload{
				Source:    miyinvertor.SourceID,
				Region:    region,
				Kind:      source.CapabilitySchedules,
				Body:      miyinvertorAnchorBody(fixtures[page]),
				FetchedAt: at,
			},
		}
	}
	if region == "mykolaiv" {
		return []source.OperatorFetch{payload("mykolaivoblenergo", "Миколаївобленерго", "mykolaiv")}
	}
	if region == "odesa" {
		return []source.OperatorFetch{payload("dtek-odesa", "ДТЕК Одеські електромережі", "odesa")}
	}
	return []source.OperatorFetch{
		payload("dnem", "ДнЕМ (ДТЕК)", "dnipro"),
		payload("tsek", "ЦЕК", "dnipro-cek"),
	}
}

type reliabilityFixture struct {
	poller   *miyinvertorPoller
	official *reliabilitySource
	fallback *reliabilitySource
	registry *source.OperatorRegistry
	now      *clock.FakeClock
}

func newReliabilityFixture(t *testing.T) *reliabilityFixture {
	t.Helper()
	ctx := context.Background()
	db := openTestDB(t, pipelineConfig(t))
	regions := reliabilityRegistry(t)
	if err := seedCatalog(ctx, db, miyinvertor.SourceID, regions.Regions()); err != nil {
		t.Fatalf("seed catalogue: %v", err)
	}
	now := clock.NewFakeClock(time.Date(2026, time.November, 30, 21, 20, 0, 0, time.UTC))
	body := officialEnvelope(t)

	official := &reliabilitySource{
		id: offenergy.SourceID,
		capabilities: []source.Capability{{
			Region:    offenergy.Region,
			Kind:      source.CapabilitySchedules,
			Official:  true,
			Operators: []model.OperatorID{offenergy.Operator},
		}},
		fetch: func(ctx context.Context, request source.FetchRequest) ([]source.OperatorFetch, error) {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			return []source.OperatorFetch{{
				Operator:     offenergy.Operator,
				OperatorName: offenergy.OperatorName,
				Payload: source.RawPayload{
					Source:           offenergy.SourceID,
					Region:           request.Region,
					Kind:             request.Kind,
					StructureVersion: offenergy.PayloadVersion,
					Body:             body,
					FetchedAt:        now.Now().UTC(),
				},
			}}, nil
		},
	}
	fallback := &reliabilitySource{
		id: miyinvertor.SourceID,
		capabilities: []source.Capability{
			{Region: "mykolaiv", Kind: source.CapabilitySchedules, Operators: []model.OperatorID{"mykolaivoblenergo"}},
			{Region: "dnipro", Kind: source.CapabilitySchedules, Operators: []model.OperatorID{"dnem", "tsek"}},
			{Region: "odesa", Kind: source.CapabilitySchedules, Operators: []model.OperatorID{"dtek-odesa"}},
		},
		fetch: func(ctx context.Context, request source.FetchRequest) ([]source.OperatorFetch, error) {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			return miyinvertorFetches(t, request.Region, now.Now().UTC()), nil
		},
	}
	registry, err := source.NewOperatorRegistryWithPolicy(operatorSourcePolicy(), fallback, official)
	if err != nil {
		t.Fatalf("operator registry: %v", err)
	}
	poller := &miyinvertorPoller{
		policy:       policyForTestRegions(regions),
		registry:     registry,
		regions:      regions,
		clock:        now,
		health:       &healthStore{db: db},
		sink:         &snapshotSink{db: db},
		commit:       &roundCommitStore{db: db},
		observations: &observationStore{db: db},
		catalogues:   &catalogueObservationRowStore{db: db},
		emergency:    &emergencyEvidenceRecorder{db: db},
		thresholds:   ranok.Thresholds{FetchRecency: time.Hour, MaxPublicationAge: 24 * time.Hour},
		source:       miyinvertor.SourceID,
	}
	return &reliabilityFixture{poller: poller, official: official, fallback: fallback, registry: registry, now: now}
}

// TestIngestionOfficialPrimaryPollsOnlyOfficial proves that a usable official
// Mykolaiv result is the only Mykolaiv source consulted, while Dnipro stays on
// Miyinvertor and Ranok is never selected or requested.
func TestIngestionOfficialPrimaryPollsOnlyOfficial(t *testing.T) {
	f := newReliabilityFixture(t)
	db := f.poller.sink.(*snapshotSink).db

	round := f.poller.Poll(context.Background())
	if round.Err != nil {
		t.Fatalf("round error = %v", round.Err)
	}
	if got := f.official.callCount("mykolaiv"); got != 1 {
		t.Fatalf("official Mykolaiv calls = %d, want 1", got)
	}
	if got := f.fallback.callCount("mykolaiv"); got != 0 {
		t.Fatalf("fallback Mykolaiv calls = %d, want 0 while the primary is usable", got)
	}
	if got := f.fallback.callCount("dnipro"); got != 1 {
		t.Fatalf("Miyinvertor Dnipro calls = %d, want 1", got)
	}
	if got := f.official.callCount("dnipro"); got != 0 {
		t.Fatalf("official Dnipro calls = %d, want 0 (official covers only Mykolaiv)", got)
	}

	result, ok := operatorResultFor(round, "mykolaivoblenergo")
	if !ok || result.Source != offenergy.SourceID || result.Role != source.OperatorRolePrimary {
		t.Fatalf("Mykolaiv result = %+v (present %v), want official primary", result, ok)
	}
	if result.PayloadVersion != offenergy.PayloadVersion {
		t.Errorf("payload version = %q, want %q", result.PayloadVersion, offenergy.PayloadVersion)
	}
	if got := countRows(t, db, `SELECT COUNT(*) FROM snapshots WHERE source_id = 'official' AND region_id = 'mykolaiv'`); got == 0 {
		t.Fatal("official primary stored no snapshots")
	}
	if got := countRows(t, db, `SELECT COUNT(*) FROM snapshots WHERE source_id = 'miyinvertor' AND region_id = 'mykolaiv'`); got != 0 {
		t.Fatalf("fallback Mykolaiv snapshots = %d, want 0 while the primary is usable", got)
	}
	if got := countRows(t, db, `SELECT COUNT(*) FROM snapshots WHERE source_id = 'miyinvertor' AND region_id = 'dnipro'`); got == 0 {
		t.Fatal("Dnipro Miyinvertor stored no snapshots")
	}

	var (
		role, digest, version, fetchedAt, firstObservedAt string
	)
	if err := db.QueryRowContext(context.Background(), `
SELECT source_role, canonical_digest, payload_version, fetched_at, first_observed_at
FROM snapshots WHERE source_id = 'official' AND region_id = 'mykolaiv'
ORDER BY date_label, queue_key LIMIT 1`).Scan(&role, &digest, &version, &fetchedAt, &firstObservedAt); err != nil {
		t.Fatalf("read official provenance: %v", err)
	}
	if role != string(source.OperatorRolePrimary) {
		t.Errorf("stored provenance role = %q, want primary", role)
	}
	if digest == "" || version != offenergy.PayloadVersion || fetchedAt == "" || firstObservedAt == "" {
		t.Errorf("incomplete stored provenance role=%q version=%q digest=%q fetched=%q first=%q",
			role, version, digest, fetchedAt, firstObservedAt)
	}

	for _, key := range f.registry.SelectionKeys() {
		route, _ := f.registry.Route(key.Region, key.Kind)
		if route.Primary.Source.ID() == ranok.SourceID {
			t.Fatalf("Ranok selected as primary for %s", key.Region)
		}
		if route.Fallback != nil && route.Fallback.Source.ID() == ranok.SourceID {
			t.Fatalf("Ranok selected as fallback for %s", key.Region)
		}
	}
}

// TestIngestionFallbackOnlyAfterConfirmedPrimaryFailure proves that a fetch,
// validation, or unusable-payload failure of the official primary consults the
// Miyinvertor fallback exactly once under fallback provenance, without merging
// the two sources.
func TestIngestionFallbackOnlyAfterConfirmedPrimaryFailure(t *testing.T) {
	cases := []struct {
		name  string
		setup func(t *testing.T, f *reliabilityFixture)
	}{
		{
			name: "fetch failure",
			setup: func(_ *testing.T, f *reliabilityFixture) {
				f.official.fetch = func(context.Context, source.FetchRequest) ([]source.OperatorFetch, error) {
					return []source.OperatorFetch{{
						Operator: offenergy.Operator,
						Err:      fmt.Errorf("%w: upstream returned 503", apperr.ErrSourceUnavailable),
					}}, nil
				}
			},
		},
		{
			name: "validation failure",
			setup: func(_ *testing.T, f *reliabilityFixture) {
				f.official.fetch = func(ctx context.Context, request source.FetchRequest) ([]source.OperatorFetch, error) {
					return []source.OperatorFetch{{
						Operator: offenergy.Operator,
						Payload: source.RawPayload{
							Source:           offenergy.SourceID,
							Region:           request.Region,
							Kind:             request.Kind,
							StructureVersion: offenergy.PayloadVersion,
							Body:             []byte(`{"gpv":[],"time_series":[],"active":[],"gav":[],"sgav":[]}`),
							FetchedAt:        f.now.Now().UTC(),
						},
					}}, nil
				}
			},
		},
		{
			name: "unusable empty publication",
			setup: func(t *testing.T, f *reliabilityFixture) {
				body := officialEmptyActiveEnvelope(t)
				f.official.fetch = func(_ context.Context, request source.FetchRequest) ([]source.OperatorFetch, error) {
					return []source.OperatorFetch{{
						Operator: offenergy.Operator,
						Payload: source.RawPayload{
							Source:           offenergy.SourceID,
							Region:           request.Region,
							Kind:             request.Kind,
							StructureVersion: offenergy.PayloadVersion,
							Body:             body,
							FetchedAt:        f.now.Now().UTC(),
						},
					}}, nil
				}
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := newReliabilityFixture(t)
			db := f.poller.sink.(*snapshotSink).db
			tc.setup(t, f)

			round := f.poller.Poll(context.Background())
			if round.Err != nil {
				t.Fatalf("round error = %v, want a successful fallback round", round.Err)
			}
			if got := f.official.callCount("mykolaiv"); got != 1 {
				t.Fatalf("official Mykolaiv calls = %d, want 1", got)
			}
			if got := f.fallback.callCount("mykolaiv"); got != 1 {
				t.Fatalf("fallback Mykolaiv calls = %d, want exactly 1", got)
			}
			if got := f.fallback.callCount("dnipro"); got != 1 {
				t.Fatalf("Miyinvertor Dnipro calls = %d, want 1", got)
			}

			result, ok := operatorResultFor(round, "mykolaivoblenergo")
			if !ok || result.Source != miyinvertor.SourceID || result.Role != source.OperatorRoleFallback {
				t.Fatalf("Mykolaiv result = %+v (present %v), want Miyinvertor fallback", result, ok)
			}
			if got := countRows(t, db, `SELECT COUNT(*) FROM snapshots WHERE source_id = 'official'`); got != 0 {
				t.Fatalf("official snapshots after a failed primary = %d, want 0", got)
			}
			if got := countRows(t, db, `SELECT COUNT(*) FROM snapshots WHERE source_id = 'miyinvertor' AND region_id = 'mykolaiv' AND source_role = 'fallback'`); got == 0 {
				t.Fatal("fallback snapshots were not stored with fallback provenance")
			}

			var (
				sources int
				roles   string
			)
			if err := db.QueryRowContext(context.Background(), `
SELECT COUNT(DISTINCT source_id), GROUP_CONCAT(DISTINCT source_role)
FROM snapshots WHERE region_id = 'mykolaiv'`).Scan(&sources, &roles); err != nil {
				t.Fatalf("read Mykolaiv sources: %v", err)
			}
			if sources != 1 || roles != string(source.OperatorRoleFallback) {
				t.Fatalf("Mykolaiv stored sources/roles = %d/%q, want one fallback source with no merging", sources, roles)
			}
		})
	}
}

// TestIngestionCancellationNeverTriggersFallback proves that shutdown is not a
// source failure: a context cancelled before Poll is rejected before any
// provider I/O across every enabled region, operator, and route, so neither the
// official nor fallback source is fetched for Mykolaiv or Dnipro. This is
// distinct from cancellation during an in-flight route, where the
// already-started request is cancelled and the round still must not advance to
// another route or report a source failure.
func TestIngestionCancellationNeverTriggersFallback(t *testing.T) {
	f := newReliabilityFixture(t)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	round := f.poller.Poll(ctx)
	for _, region := range []model.RegionID{"mykolaiv", "dnipro"} {
		if got := f.official.callCount(region); got != 0 {
			t.Fatalf("official %s calls on pre-cancelled context = %d, want 0", region, got)
		}
		if got := f.fallback.callCount(region); got != 0 {
			t.Fatalf("fallback %s calls on pre-cancelled context = %d, want 0", region, got)
		}
	}
	if len(round.Results) != 0 {
		t.Fatalf("pre-cancelled round results = %d, want 0", len(round.Results))
	}
	if !errors.Is(round.Err, context.Canceled) {
		t.Fatalf("pre-cancelled round error = %v, want context.Canceled", round.Err)
	}
}

// TestIngestionDniproHasNoFallbackOrRanokRoute proves Dnipro is Miyinvertor
// only: its route has no fallback and a Dnipro failure performs no second
// source request.
func TestIngestionDniproHasNoFallbackOrRanokRoute(t *testing.T) {
	f := newReliabilityFixture(t)
	route, ok := f.registry.Route("dnipro", source.CapabilitySchedules)
	if !ok || route.Fallback != nil {
		t.Fatalf("Dnipro route = %+v (present %v), want a primary with no fallback", route, ok)
	}
	if route.Primary.Source.ID() != miyinvertor.SourceID {
		t.Fatalf("Dnipro primary = %s, want miyinvertor", route.Primary.Source.ID())
	}

	f.fallback.fetch = func(context.Context, source.FetchRequest) ([]source.OperatorFetch, error) {
		return []source.OperatorFetch{{Operator: "dnem", Err: fmt.Errorf("%w: Dnipro unavailable", apperr.ErrSourceUnavailable)}}, nil
	}
	round := f.poller.Poll(context.Background())
	if round.Err == nil {
		t.Fatal("round error = nil, want the Dnipro failure")
	}
	if got := f.fallback.callCount("dnipro"); got != 1 {
		t.Fatalf("Dnipro source calls = %d, want exactly 1 with no fallback retry", got)
	}
	if got := f.official.callCount("dnipro"); got != 0 {
		t.Fatalf("official Dnipro calls = %d, want 0", got)
	}
	if got := f.fallback.callCount("mykolaiv"); got != 0 {
		t.Fatalf("Miyinvertor Mykolaiv calls = %d, want 0 while the official primary is usable", got)
	}
}

// TestIngestionHealthRecordsRoleAndCatalogueEvidence proves the poll writes
// the selected role, fallback reason, and validated GAV/SGAV evidence to the
// operator health row the admin view reads.
func TestIngestionHealthRecordsRoleAndCatalogueEvidence(t *testing.T) {
	t.Run("primary clear", func(t *testing.T) {
		f := newReliabilityFixture(t)
		db := f.poller.sink.(*snapshotSink).db
		if round := f.poller.Poll(context.Background()); round.Err != nil {
			t.Fatalf("round error = %v", round.Err)
		}
		health, found, err := (&healthStore{db: db}).LoadSourceHealth(context.Background(),
			offenergy.SourceID, offenergy.Region, offenergy.Operator)
		if err != nil || !found {
			t.Fatalf("load official health: found=%v err=%v", found, err)
		}
		if health.Role != string(source.OperatorRolePrimary) || health.FallbackReason != "" {
			t.Errorf("role/fallback = %q/%q, want primary with no fallback reason", health.Role, health.FallbackReason)
		}
		if health.EmergencyState != "clear" || health.GAVState != "clear" || health.SGAVState != "clear" {
			t.Errorf("catalogue states = %q/%q/%q, want clear/clear/clear",
				health.EmergencyState, health.GAVState, health.SGAVState)
		}
		if health.GAVFetchedAt.IsZero() || health.GAVFirstObservedAt.IsZero() ||
			health.SGAVFetchedAt.IsZero() || health.SGAVFirstObservedAt.IsZero() {
			t.Errorf("catalogue times incomplete: %+v", health)
		}
	})

	t.Run("fallback reason", func(t *testing.T) {
		f := newReliabilityFixture(t)
		db := f.poller.sink.(*snapshotSink).db
		f.official.fetch = func(context.Context, source.FetchRequest) ([]source.OperatorFetch, error) {
			return []source.OperatorFetch{{
				Operator: offenergy.Operator,
				Err:      fmt.Errorf("%w: upstream returned 503", apperr.ErrSourceUnavailable),
			}}, nil
		}
		if round := f.poller.Poll(context.Background()); round.Err != nil {
			t.Fatalf("round error = %v, want a successful fallback round", round.Err)
		}
		health, found, err := (&healthStore{db: db}).LoadSourceHealth(context.Background(),
			miyinvertor.SourceID, "mykolaiv", "mykolaivoblenergo")
		if err != nil || !found {
			t.Fatalf("load fallback health: found=%v err=%v", found, err)
		}
		if health.Role != string(source.OperatorRoleFallback) {
			t.Errorf("role = %q, want fallback", health.Role)
		}
		if !strings.Contains(health.FallbackReason, "primary official unusable") {
			t.Errorf("fallback reason = %q", health.FallbackReason)
		}
	})

	t.Run("unclassified emergency", func(t *testing.T) {
		f := newReliabilityFixture(t)
		db := f.poller.sink.(*snapshotSink).db
		body := []byte(fmt.Sprintf(`{"gpv":%s,"time_series":%s,"active":%s,"gav":[{"id":1,"name":"1","type_id":1,"enabled":"1"}],"sgav":%s}`,
			readOfficialFixture(t, "queues-type3"),
			readOfficialFixture(t, "time-series"),
			readOfficialFixture(t, "active-nov30"),
			readOfficialFixture(t, "sgav-clear"),
		))
		f.official.fetch = func(_ context.Context, request source.FetchRequest) ([]source.OperatorFetch, error) {
			return []source.OperatorFetch{{
				Operator:     offenergy.Operator,
				OperatorName: offenergy.OperatorName,
				Payload: source.RawPayload{
					Source:           offenergy.SourceID,
					Region:           request.Region,
					Kind:             request.Kind,
					StructureVersion: offenergy.PayloadVersion,
					Body:             body,
					FetchedAt:        f.now.Now().UTC(),
				},
			}}, nil
		}
		if round := f.poller.Poll(context.Background()); round.Err != nil {
			t.Fatalf("round error = %v, want schedules usable despite unclassified GAV", round.Err)
		}
		health, found, err := (&healthStore{db: db}).LoadSourceHealth(context.Background(),
			offenergy.SourceID, offenergy.Region, offenergy.Operator)
		if err != nil || !found {
			t.Fatalf("load official health: found=%v err=%v", found, err)
		}
		if health.GAVState != "unknown" || health.SGAVState != "clear" || health.EmergencyState != "unknown" {
			t.Errorf("catalogue states = %q/%q/%q, want unknown/clear/unknown (fail closed)",
				health.EmergencyState, health.GAVState, health.SGAVState)
		}
	})
}

// TestIngestionFailedRoundKeepsPriorGoodSnapshots proves a round in which the
// primary and fallback both fail records failure health but leaves the prior
// accepted snapshot rows, digests, and fetch times unchanged.
func TestIngestionFailedRoundKeepsPriorGoodSnapshots(t *testing.T) {
	f := newReliabilityFixture(t)
	db := f.poller.sink.(*snapshotSink).db
	ctx := context.Background()

	if round := f.poller.Poll(ctx); round.Err != nil {
		t.Fatalf("initial round error = %v", round.Err)
	}
	type stored struct {
		count     int
		digest    string
		fetchedAt string
	}
	read := func(sourceID, region string) stored {
		t.Helper()
		var value stored
		if err := db.QueryRowContext(ctx, `
SELECT COUNT(*), COALESCE(MIN(canonical_digest), ''), COALESCE(MIN(fetched_at), '')
FROM snapshots WHERE source_id = ? AND region_id = ?`, sourceID, region).
			Scan(&value.count, &value.digest, &value.fetchedAt); err != nil {
			t.Fatalf("read %s/%s snapshots: %v", sourceID, region, err)
		}
		return value
	}
	beforeMykolaiv := read("official", "mykolaiv")
	beforeDnipro := read("miyinvertor", "dnipro")
	if beforeMykolaiv.count == 0 || beforeDnipro.count == 0 {
		t.Fatalf("initial snapshots = %+v / %+v, want accepted data", beforeMykolaiv, beforeDnipro)
	}

	f.now.Advance(5 * time.Minute)
	f.official.fetch = func(context.Context, source.FetchRequest) ([]source.OperatorFetch, error) {
		return []source.OperatorFetch{{Operator: offenergy.Operator, Err: fmt.Errorf("%w: upstream error", apperr.ErrSourceUnavailable)}}, nil
	}
	f.fallback.fetch = func(_ context.Context, request source.FetchRequest) ([]source.OperatorFetch, error) {
		err := fmt.Errorf("%w: source %s region %s unavailable", apperr.ErrSourceUnavailable, miyinvertor.SourceID, request.Region)
		outcomes := make([]source.OperatorFetch, 0, 2)
		if request.Region == "mykolaiv" {
			outcomes = append(outcomes, source.OperatorFetch{Operator: "mykolaivoblenergo", Err: err})
		} else {
			outcomes = append(outcomes, source.OperatorFetch{Operator: "dnem", Err: err})
			outcomes = append(outcomes, source.OperatorFetch{Operator: "tsek", Err: err})
		}
		return outcomes, nil
	}

	round := f.poller.Poll(ctx)
	if round.Err == nil {
		t.Fatal("failed round error = nil, want both source failures reported")
	}
	afterMykolaiv := read("official", "mykolaiv")
	afterDnipro := read("miyinvertor", "dnipro")
	if afterMykolaiv != beforeMykolaiv {
		t.Fatalf("Mykolaiv snapshots changed on a failed round: before %+v after %+v", beforeMykolaiv, afterMykolaiv)
	}
	if afterDnipro != beforeDnipro {
		t.Fatalf("Dnipro snapshots changed on a failed round: before %+v after %+v", beforeDnipro, afterDnipro)
	}
	if got := countRows(t, db, `SELECT COUNT(*) FROM source_health WHERE source_id = 'official' AND region_id = 'mykolaiv' AND consecutive_failures = 1`); got != 1 {
		t.Fatalf("official failure health rows = %d, want 1", got)
	}
	if got := countRows(t, db, `SELECT COUNT(*) FROM source_health WHERE source_id = 'miyinvertor' AND region_id = 'dnipro' AND consecutive_failures = 1`); got != 2 {
		t.Fatalf("Dnipro failure health rows = %d, want 2", got)
	}
}

type officialEvidenceSourceStub struct {
	*reliabilitySource
	gav  offenergy.Catalogue
	sgav offenergy.Catalogue
}

func (s *officialEvidenceSourceStub) FetchEvidence(context.Context) (offenergy.Catalogue, offenergy.Catalogue, error) {
	return s.gav, s.sgav, nil
}

// TestPollerRecordsIndependentEvidenceWhenPrimaryFetchFails proves an active
// catalogue flag is recorded even when the primary's schedule endpoints fail
// and the round has to consult fallback.
func TestPollerRecordsIndependentEvidenceWhenPrimaryFetchFails(t *testing.T) {
	f := newReliabilityFixture(t)
	db := f.poller.sink.(*snapshotSink).db
	ctx := context.Background()
	bundle, err := offenergy.ParseBundle([]byte(fmt.Sprintf(`{"gpv":%s,"time_series":%s,"active":%s,"gav":%s,"sgav":%s}`,
		readOfficialFixture(t, "queues-type3"), readOfficialFixture(t, "time-series"),
		readOfficialFixture(t, "active-nov30"), readOfficialFixture(t, "gav-active"),
		readOfficialFixture(t, "sgav-clear"))), f.now.Now().UTC())
	if err != nil {
		t.Fatalf("parse official fixtures: %v", err)
	}
	base := &reliabilitySource{
		id: offenergy.SourceID,
		capabilities: []source.Capability{{
			Region:    offenergy.Region,
			Kind:      source.CapabilitySchedules,
			Operators: []model.OperatorID{offenergy.Operator},
		}},
	}
	stub := &officialEvidenceSourceStub{reliabilitySource: base, gav: bundle.GAV, sgav: bundle.SGAV}
	selection := source.OperatorSelection{
		Source:     stub,
		Capability: base.Capabilities()[0],
		Role:       source.OperatorRolePrimary,
	}
	region := source.Region{ID: offenergy.Region, Name: "Mykolaiv", Enabled: true}
	fetched := source.OperatorFetch{
		Operator: offenergy.Operator,
		Err:      fmt.Errorf("%w: schedule endpoint unavailable", apperr.ErrSourceUnavailable),
	}

	_, failure, _ := f.poller.pollOperator(ctx, region, fetched, selection, "")
	if failure == nil {
		t.Fatal("primary fetch failure was not recorded as an operator failure")
	}
	var state, episode string
	if err := db.QueryRowContext(ctx, `SELECT state, episode_id FROM emergency_episodes WHERE source_id='official' AND region_id='mykolaiv' AND operator_id=?`,
		string(offenergy.Operator)).Scan(&state, &episode); err != nil {
		t.Fatalf("read recorded evidence: %v", err)
	}
	if state != "active" {
		t.Fatalf("recorded emergency state = %q, want active", state)
	}
	if episode == "" {
		t.Fatal("active emergency episode id was not persisted")
	}
}

// TestOperatorResultsUsableRejectsAllStale proves a primary result with only
// stale snapshots cannot suppress the configured fallback.
func TestOperatorResultsUsableRejectsAllStale(t *testing.T) {
	stale := miySnapshot("stale-result", "stale-digest", time.Now().UTC(),
		miyInterval("stale-interval", time.Now().Add(-time.Minute), time.Now().Add(time.Minute)))
	stale.Stale = true
	if operatorResultsUsable([]OperatorResult{{Snapshots: []model.Snapshot{stale}}}) {
		t.Fatal("all-stale primary result was treated as usable")
	}
	unknown := stale
	unknown.State = model.StateUnknown
	unknown.Stale = false
	if operatorResultsUsable([]OperatorResult{{Snapshots: []model.Snapshot{unknown}}}) {
		t.Fatal("unknown-only primary result was treated as usable")
	}

	fresh := stale
	fresh.Stale = false
	if !operatorResultsUsable([]OperatorResult{{Snapshots: []model.Snapshot{fresh}}}) {
		t.Fatal("fresh primary result was not treated as usable")
	}
}

// officialTerminalMidnightEnvelope renders the synthetic official payload whose
// last time-series row is the observed terminal half hour 23:30:00-00:00:00.
func officialTerminalMidnightEnvelope(t *testing.T) []byte {
	t.Helper()
	return []byte(fmt.Sprintf(`{"gpv":%s,"time_series":%s,"active":%s,"gav":%s,"sgav":%s}`,
		readOfficialFixture(t, "queues-type3"),
		readOfficialFixture(t, "time-series-terminal-midnight"),
		readOfficialFixture(t, "active-nov30"),
		readOfficialFixture(t, "gav-clear"),
		readOfficialFixture(t, "sgav-clear"),
	))
}

// officialTerminalEnvelopeWithRow replaces exactly one time-series row so a
// test can make the terminal zero end non-terminal while keeping every other
// endpoint valid.
func officialTerminalEnvelopeWithRow(t *testing.T, old, replaced string) []byte {
	t.Helper()
	body := string(officialTerminalMidnightEnvelope(t))
	if !strings.Contains(body, old) {
		t.Fatalf("terminal envelope does not contain %q", old)
	}
	return []byte(strings.Replace(body, old, replaced, 1))
}

// newReliabilityPipelinePoller builds the scripted official/fallback sources
// and poller over an existing database so a test can drive the real pipeline
// cutover and outbox with the reliability fixtures.
func newReliabilityPipelinePoller(t *testing.T, db *sql.DB, now *clock.FakeClock) (*miyinvertorPoller, *reliabilitySource, *reliabilitySource) {
	t.Helper()
	regions := reliabilityRegistry(t)
	body := officialEnvelope(t)
	official := &reliabilitySource{
		id: offenergy.SourceID,
		capabilities: []source.Capability{{
			Region:    offenergy.Region,
			Kind:      source.CapabilitySchedules,
			Official:  true,
			Operators: []model.OperatorID{offenergy.Operator},
		}},
		fetch: func(ctx context.Context, request source.FetchRequest) ([]source.OperatorFetch, error) {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			return []source.OperatorFetch{{
				Operator:     offenergy.Operator,
				OperatorName: offenergy.OperatorName,
				Payload: source.RawPayload{
					Source:           offenergy.SourceID,
					Region:           request.Region,
					Kind:             request.Kind,
					StructureVersion: offenergy.PayloadVersion,
					Body:             body,
					FetchedAt:        now.Now().UTC(),
				},
			}}, nil
		},
	}
	fallback := &reliabilitySource{
		id: miyinvertor.SourceID,
		capabilities: []source.Capability{
			{Region: "mykolaiv", Kind: source.CapabilitySchedules, Operators: []model.OperatorID{"mykolaivoblenergo"}},
			{Region: "dnipro", Kind: source.CapabilitySchedules, Operators: []model.OperatorID{"dnem", "tsek"}},
			{Region: "odesa", Kind: source.CapabilitySchedules, Operators: []model.OperatorID{"dtek-odesa"}},
		},
		fetch: func(ctx context.Context, request source.FetchRequest) ([]source.OperatorFetch, error) {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			return miyinvertorFetches(t, request.Region, now.Now().UTC()), nil
		},
	}
	registry, err := source.NewOperatorRegistryWithPolicy(operatorSourcePolicy(), fallback, official)
	if err != nil {
		t.Fatalf("operator registry: %v", err)
	}
	poller := &miyinvertorPoller{
		policy:       policyForTestRegions(regions),
		registry:     registry,
		regions:      regions,
		clock:        now,
		health:       &healthStore{db: db},
		sink:         &snapshotSink{db: db},
		commit:       &roundCommitStore{db: db},
		observations: &observationStore{db: db},
		catalogues:   &catalogueObservationRowStore{db: db},
		emergency:    &emergencyEvidenceRecorder{db: db},
		thresholds:   ranok.Thresholds{FetchRecency: time.Hour, MaxPublicationAge: 24 * time.Hour},
		source:       miyinvertor.SourceID,
	}
	return poller, official, fallback
}

// TestIngestionOfficialTerminalMidnightPersistsNextMidnight proves the
// application stores the observed official 23:30-00:00 half hour as the next
// Kyiv midnight under the repaired payload version, without consulting the
// fallback or leaving the official primary role.
func TestIngestionOfficialTerminalMidnightPersistsNextMidnight(t *testing.T) {
	f := newReliabilityFixture(t)
	db := f.poller.sink.(*snapshotSink).db
	ctx := context.Background()
	body := officialTerminalMidnightEnvelope(t)
	f.official.fetch = func(_ context.Context, request source.FetchRequest) ([]source.OperatorFetch, error) {
		return []source.OperatorFetch{{
			Operator:     offenergy.Operator,
			OperatorName: offenergy.OperatorName,
			Payload: source.RawPayload{
				Source:           offenergy.SourceID,
				Region:           request.Region,
				Kind:             request.Kind,
				StructureVersion: offenergy.PayloadVersion,
				Body:             body,
				FetchedAt:        f.now.Now().UTC(),
			},
		}}, nil
	}

	round := f.poller.Poll(ctx)
	if round.Err != nil {
		t.Fatalf("round error = %v", round.Err)
	}
	if got := f.official.callCount("mykolaiv"); got != 1 {
		t.Fatalf("official Mykolaiv calls = %d, want 1", got)
	}
	if got := f.fallback.callCount("mykolaiv"); got != 0 {
		t.Fatalf("fallback Mykolaiv calls = %d, want 0 for a usable terminal payload", got)
	}

	result, ok := operatorResultFor(round, "mykolaivoblenergo")
	if !ok || result.Source != offenergy.SourceID || result.Role != source.OperatorRolePrimary {
		t.Fatalf("Mykolaiv result = %+v (present %v), want official primary", result, ok)
	}
	if result.PayloadVersion != offenergy.PayloadVersion {
		t.Fatalf("payload version = %q, want %q", result.PayloadVersion, offenergy.PayloadVersion)
	}
	route, routed := f.registry.Route("mykolaiv", source.CapabilitySchedules)
	if !routed || route.Primary.Source.ID() != offenergy.SourceID {
		t.Fatalf("Mykolaiv active primary = %+v (present %v), want official", route, routed)
	}

	if got := countRows(t, db, `SELECT COUNT(*) FROM snapshots WHERE source_id = 'official' AND region_id = 'mykolaiv'`); got == 0 {
		t.Fatal("official terminal-midnight payload stored no snapshots")
	}
	var versions string
	if err := db.QueryRowContext(ctx, `
SELECT GROUP_CONCAT(DISTINCT payload_version)
FROM snapshots WHERE source_id = 'official' AND region_id = 'mykolaiv'`).Scan(&versions); err != nil {
		t.Fatalf("read stored payload versions: %v", err)
	}
	if versions != offenergy.PayloadVersion {
		t.Fatalf("stored payload versions = %q, want %q", versions, offenergy.PayloadVersion)
	}
	if got := countRows(t, db, `SELECT COUNT(*) FROM intervals i JOIN snapshots s ON s.id = i.snapshot_id
WHERE s.source_id = 'official' AND s.region_id = 'mykolaiv'`); got == 0 {
		t.Fatal("official terminal-midnight payload stored no intervals")
	}
	// The terminal half hour 23:30-00:00 merges with 23:00-23:30 and ends at
	// 2026-12-01 00:00 Kyiv (UTC+2), i.e. 2026-11-30T22:00:00Z.
	var terminalEnd string
	if err := db.QueryRowContext(ctx, `
SELECT MAX(end_utc) FROM intervals WHERE queue_key = '2.1' AND date_label = '2026-11-30'`).Scan(&terminalEnd); err != nil {
		t.Fatalf("read terminal interval end: %v", err)
	}
	if terminalEnd != "2026-11-30T22:00:00Z" {
		t.Fatalf("terminal interval end = %q, want the next Kyiv midnight 2026-11-30T22:00:00Z", terminalEnd)
	}

	health, found, err := (&healthStore{db: db}).LoadSourceHealth(ctx,
		offenergy.SourceID, offenergy.Region, offenergy.Operator)
	if err != nil || !found {
		t.Fatalf("load official health: found=%v err=%v", found, err)
	}
	if health.ConsecutiveFailures != 0 || health.Stale || health.Incompatible {
		t.Fatalf("official health = %+v, want a fresh success", health)
	}
	if health.Role != string(source.OperatorRolePrimary) || health.FallbackReason != "" {
		t.Fatalf("official health role/fallback = %q/%q, want primary without fallback",
			health.Role, health.FallbackReason)
	}
	if health.PayloadVersion != offenergy.PayloadVersion {
		t.Fatalf("official health payload version = %q, want %q", health.PayloadVersion, offenergy.PayloadVersion)
	}
	if !health.LastSuccessAt.Equal(f.now.Now().UTC()) {
		t.Fatalf("official last success = %s, want %s", health.LastSuccessAt, f.now.Now().UTC())
	}
}

// TestIngestionNonTerminalZeroEndKeepsSourceUnusable proves a zero end that is
// not the observed terminal half hour rejects the whole payload: no snapshot is
// stored for the round, the retained data is marked stale and incompatible, the
// fallback is consulted only because the primary is unusable, and a
// both-source failure stays unavailable without minting a fresh all-clear.
func TestIngestionNonTerminalZeroEndKeepsSourceUnusable(t *testing.T) {
	f := newReliabilityFixture(t)
	db := f.poller.sink.(*snapshotSink).db
	ctx := context.Background()
	if round := f.poller.Poll(ctx); round.Err != nil {
		t.Fatalf("initial round error = %v", round.Err)
	}
	if got := f.fallback.callCount("mykolaiv"); got != 0 {
		t.Fatalf("fallback Mykolaiv calls after usable primary = %d, want 0", got)
	}

	history := isolationRows(t, db, `
SELECT * FROM snapshots WHERE source_id = 'official' AND region_id = 'mykolaiv' ORDER BY id`)
	if history == "" {
		t.Fatal("initial official round stored no snapshot history")
	}
	evidence := isolationRows(t, db, `
SELECT * FROM emergency_evidence WHERE source_id = 'official' AND region_id = 'mykolaiv' ORDER BY operator_id`)
	episodes := isolationRows(t, db, `
SELECT * FROM emergency_episodes WHERE source_id = 'official' AND region_id = 'mykolaiv' ORDER BY operator_id`)

	cfg := pipelineConfig(t)
	cfg.ScheduleSource = config.ScheduleSourceOfficialMiyinvertor
	pipe, err := NewPipeline(ctx, PipelineDeps{Config: cfg, DB: db, Clock: f.now})
	if err != nil {
		t.Fatalf("build pipeline: %v", err)
	}
	seedPipelineReference(t, db)

	f.now.Advance(5 * time.Minute)
	invalid := officialTerminalEnvelopeWithRow(t,
		`{"id":47,"start":"23:00:00","end":"23:30:00"}`,
		`{"id":47,"start":"23:00:00","end":"00:00:00"}`)
	f.official.fetch = func(_ context.Context, request source.FetchRequest) ([]source.OperatorFetch, error) {
		return []source.OperatorFetch{{
			Operator: offenergy.Operator,
			Payload: source.RawPayload{
				Source:           offenergy.SourceID,
				Region:           request.Region,
				Kind:             request.Kind,
				StructureVersion: offenergy.PayloadVersion,
				Body:             invalid,
				FetchedAt:        f.now.Now().UTC(),
			},
		}}, nil
	}

	// A usable fallback supplies the round, but the primary's rejection is
	// still recorded and its retained snapshots must not stay usable.
	round := f.poller.Poll(ctx)
	if round.Err != nil {
		t.Fatalf("fallback round error = %v, want the usable fallback to win", round.Err)
	}
	if got := f.fallback.callCount("mykolaiv"); got != 1 {
		t.Fatalf("fallback Mykolaiv calls = %d, want exactly 1 after primary rejection", got)
	}
	if got := isolationRows(t, db, `
SELECT * FROM snapshots WHERE source_id = 'official' AND region_id = 'mykolaiv' ORDER BY id`); got != history {
		t.Fatalf("official snapshots changed on an incompatible round:\nbefore %s\nafter %s", history, got)
	}
	health, found, err := (&healthStore{db: db}).LoadSourceHealth(ctx,
		offenergy.SourceID, offenergy.Region, offenergy.Operator)
	if err != nil || !found {
		t.Fatalf("load rejected official health: found=%v err=%v", found, err)
	}
	if !health.Incompatible {
		t.Fatalf("rejected official health = %+v, want incompatible", health)
	}
	snapshots, err := pipe.loadSnapshots(ctx, "mykolaiv", "mykolaivoblenergo", "")
	if err != nil {
		t.Fatalf("load rejected official snapshots: %v", err)
	}
	if len(snapshots) == 0 {
		t.Fatal("rejected round lost the retained official snapshots")
	}
	for _, snapshot := range snapshots {
		if !snapshot.Stale {
			t.Fatalf("official snapshot %s stayed usable after its payload was rejected", snapshot.ID)
		}
	}
	if health.ConsecutiveFailures != 1 || health.ErrorClass != apperr.Class(apperr.ErrPayloadIncompatible) {
		t.Fatalf("rejected official failures/class = %d/%q, want 1/%q",
			health.ConsecutiveFailures, health.ErrorClass, apperr.Class(apperr.ErrPayloadIncompatible))
	}
	fallbackResult, ok := operatorResultFor(round, "mykolaivoblenergo")
	if !ok || fallbackResult.Role != source.OperatorRoleFallback {
		t.Fatalf("Mykolaiv result = %+v (present %v), want fallback after primary rejection", fallbackResult, ok)
	}

	// Fail the fallback too: the round must stay unavailable, with the
	// primary's evidence unchanged and no fresh all-clear recorded.
	f.now.Advance(5 * time.Minute)
	f.fallback.fetch = func(_ context.Context, request source.FetchRequest) ([]source.OperatorFetch, error) {
		cause := fmt.Errorf("%w: source %s region %s unavailable", apperr.ErrSourceUnavailable, miyinvertor.SourceID, request.Region)
		if request.Region == "mykolaiv" {
			return []source.OperatorFetch{{Operator: "mykolaivoblenergo", Err: cause}}, nil
		}
		return []source.OperatorFetch{
			{Operator: "dnem", Err: cause},
			{Operator: "tsek", Err: cause},
		}, nil
	}
	failed := f.poller.Poll(ctx)
	if failed.Err == nil {
		t.Fatal("both-source failure error = nil, want the round reported unavailable")
	}
	if !errors.Is(failed.Err, apperr.ErrPayloadIncompatible) {
		t.Fatalf("both-source failure = %v, want the primary payload-incompatible cause", failed.Err)
	}
	if got := f.fallback.callCount("mykolaiv"); got != 2 {
		t.Fatalf("fallback Mykolaiv calls = %d, want one per unusable primary round", got)
	}
	var mykolaivResults []OperatorResult
	for _, result := range failed.Results {
		if result.Region == "mykolaiv" {
			mykolaivResults = append(mykolaivResults, result)
		}
	}
	if operatorResultsUsable(mykolaivResults) {
		t.Fatal("both-source failure still produced a usable Mykolaiv result")
	}
	health, found, err = (&healthStore{db: db}).LoadSourceHealth(ctx,
		offenergy.SourceID, offenergy.Region, offenergy.Operator)
	if err != nil || !found {
		t.Fatalf("load final official health: found=%v err=%v", found, err)
	}
	if !health.Incompatible || health.ConsecutiveFailures != 2 {
		t.Fatalf("final official health = %+v, want two incompatible failures", health)
	}
	fallbackHealth, found, err := (&healthStore{db: db}).LoadSourceHealth(ctx,
		miyinvertor.SourceID, "mykolaiv", "mykolaivoblenergo")
	if err != nil || !found {
		t.Fatalf("load fallback health: found=%v err=%v", found, err)
	}
	if fallbackHealth.ConsecutiveFailures != 1 || fallbackHealth.ErrorClass != apperr.Class(apperr.ErrSourceUnavailable) {
		t.Fatalf("fallback health = %+v, want one source-unavailable failure", fallbackHealth)
	}
	if got := isolationRows(t, db, `
SELECT * FROM snapshots WHERE source_id = 'official' AND region_id = 'mykolaiv' ORDER BY id`); got != history {
		t.Fatalf("official snapshots changed on a failed round:\nbefore %s\nafter %s", history, got)
	}
	if got := isolationRows(t, db, `
SELECT * FROM emergency_evidence WHERE source_id = 'official' AND region_id = 'mykolaiv' ORDER BY operator_id`); got != evidence {
		t.Fatalf("unavailable round minted new emergency evidence:\nbefore %s\nafter %s", evidence, got)
	}
	if got := isolationRows(t, db, `
SELECT * FROM emergency_episodes WHERE source_id = 'official' AND region_id = 'mykolaiv' ORDER BY operator_id`); got != episodes {
		t.Fatalf("unavailable round changed the emergency episode:\nbefore %s\nafter %s", episodes, got)
	}
	if got := countRows(t, db, `SELECT COUNT(*) FROM intents`); got != 0 {
		t.Fatalf("unavailable round emitted %d intents, want none", got)
	}
}

// TestIngestionFallbackCutoverRestoresOfficialTerminalMidnight proves a real
// pipeline cutover: an unusable primary makes the fallback the selected source
// and closes nothing, a later accepted terminal-midnight official payload
// switches back and closes the previous-source batch exactly once, the fallback
// rows stay historical under their own provenance, and the switch creates no
// cross-source change or cancellation alert.
func TestIngestionFallbackCutoverRestoresOfficialTerminalMidnight(t *testing.T) {
	ctx := context.Background()
	cfg := pipelineConfig(t)
	cfg.ScheduleSource = config.ScheduleSourceOfficialMiyinvertor
	db := openTestDB(t, cfg)
	now := clock.NewFakeClock(time.Date(2026, time.November, 30, 21, 20, 0, 0, time.UTC))
	pipe, err := NewPipeline(ctx, PipelineDeps{Config: cfg, DB: db, Clock: now})
	if err != nil {
		t.Fatalf("build pipeline: %v", err)
	}
	seedPipelineReference(t, db)
	poller, official, fallback := newReliabilityPipelinePoller(t, db, now)
	pipe.poller = poller

	official.fetch = func(context.Context, source.FetchRequest) ([]source.OperatorFetch, error) {
		return []source.OperatorFetch{{
			Operator: offenergy.Operator,
			Err:      fmt.Errorf("%w: upstream returned 503", apperr.ErrSourceUnavailable),
		}}, nil
	}
	if err := pipe.PollRound(ctx); err != nil {
		t.Fatalf("fallback round error = %v", err)
	}
	if got := pipe.selectedSource("mykolaiv"); got != miyinvertor.SourceID {
		t.Fatalf("Mykolaiv selected source after fallback = %q, want miyinvertor", got)
	}
	if got := countRows(t, db, `
SELECT COUNT(*) FROM snapshots WHERE source_id = 'miyinvertor' AND region_id = 'mykolaiv' AND source_role = 'fallback'`); got == 0 {
		t.Fatal("fallback round stored no fallback-provenance Mykolaiv snapshots")
	}
	fallbackHistory := isolationRows(t, db, `
SELECT * FROM snapshots WHERE source_id = 'miyinvertor' AND region_id = 'mykolaiv' ORDER BY id`)
	fallbackIntervals := isolationRows(t, db, `
SELECT i.* FROM intervals i JOIN snapshots s ON s.id = i.snapshot_id
WHERE s.source_id = 'miyinvertor' AND s.region_id = 'mykolaiv' ORDER BY i.snapshot_id, i.interval_id`)

	// Seed the open generation the fallback source owns at cutover time.
	at := formatTime(now.Now())
	if _, err := db.ExecContext(ctx, `
INSERT INTO change_batches(profile_id,region,operator,queue,date_label,source,state,
 baseline_seq,baseline_windows,first_edit_at,deadline)
VALUES ('profile-4242','mykolaiv','mykolaivoblenergo','1.1','2026-11-30','miyinvertor','open',0,'[]',?,?)`,
		at, at); err != nil {
		t.Fatalf("seed fallback batch: %v", err)
	}

	terminal := officialTerminalMidnightEnvelope(t)
	official.fetch = func(_ context.Context, request source.FetchRequest) ([]source.OperatorFetch, error) {
		return []source.OperatorFetch{{
			Operator:     offenergy.Operator,
			OperatorName: offenergy.OperatorName,
			Payload: source.RawPayload{
				Source:           offenergy.SourceID,
				Region:           request.Region,
				Kind:             request.Kind,
				StructureVersion: offenergy.PayloadVersion,
				Body:             terminal,
				FetchedAt:        now.Now().UTC(),
			},
		}}, nil
	}
	if err := pipe.PollRound(ctx); err != nil {
		t.Fatalf("terminal-midnight recovery round error = %v", err)
	}
	if got := pipe.selectedSource("mykolaiv"); got != offenergy.SourceID {
		t.Fatalf("Mykolaiv selected source after recovery = %q, want official", got)
	}
	var activationSource string
	if err := db.QueryRowContext(ctx, `
SELECT source_id FROM source_activation WHERE region_id = 'mykolaiv'`).Scan(&activationSource); err != nil {
		t.Fatalf("read Mykolaiv activation: %v", err)
	}
	if activationSource != string(offenergy.SourceID) {
		t.Fatalf("durable Mykolaiv activation = %q, want official", activationSource)
	}
	var batchState, closeReason string
	if err := db.QueryRowContext(ctx, `
SELECT state, COALESCE(close_reason,'') FROM change_batches
WHERE profile_id = 'profile-4242' AND region = 'mykolaiv'`).Scan(&batchState, &closeReason); err != nil {
		t.Fatalf("read previous-source batch: %v", err)
	}
	if batchState != "closed" || closeReason != "source_switch" {
		t.Fatalf("previous-source batch = %q/%q, want closed/source_switch", batchState, closeReason)
	}
	if got := countRows(t, db, `
SELECT COUNT(*) FROM change_batches WHERE profile_id = 'profile-4242' AND region = 'mykolaiv'`); got != 1 {
		t.Fatalf("Mykolaiv change_batches rows = %d, want the one closed previous-source batch", got)
	}

	// A second identical accepted round must not re-close or duplicate the
	// batch and must not consult the fallback again.
	if err := pipe.PollRound(ctx); err != nil {
		t.Fatalf("repeat official round error = %v", err)
	}
	if got := fallback.callCount("mykolaiv"); got != 1 {
		t.Fatalf("fallback Mykolaiv calls = %d, want only the first round", got)
	}
	if got := pipe.selectedSource("mykolaiv"); got != offenergy.SourceID {
		t.Fatalf("Mykolaiv selected source after repeat = %q, want official", got)
	}
	if err := db.QueryRowContext(ctx, `
SELECT state, COALESCE(close_reason,'') FROM change_batches
WHERE profile_id = 'profile-4242' AND region = 'mykolaiv'`).Scan(&batchState, &closeReason); err != nil {
		t.Fatalf("re-read previous-source batch: %v", err)
	}
	if batchState != "closed" || closeReason != "source_switch" {
		t.Fatalf("previous-source batch after repeat = %q/%q, want closed/source_switch exactly once",
			batchState, closeReason)
	}
	if got := countRows(t, db, `SELECT COUNT(*) FROM change_batches WHERE region = 'mykolaiv'`); got != 1 {
		t.Fatalf("Mykolaiv change_batches rows after repeat = %d, want 1", got)
	}

	if got := isolationRows(t, db, `
SELECT * FROM snapshots WHERE source_id = 'miyinvertor' AND region_id = 'mykolaiv' ORDER BY id`); got != fallbackHistory {
		t.Fatalf("fallback snapshots changed at cutover:\nbefore %s\nafter %s", fallbackHistory, got)
	}
	if got := isolationRows(t, db, `
SELECT i.* FROM intervals i JOIN snapshots s ON s.id = i.snapshot_id
WHERE s.source_id = 'miyinvertor' AND s.region_id = 'mykolaiv' ORDER BY i.snapshot_id, i.interval_id`); got != fallbackIntervals {
		t.Fatalf("fallback intervals changed at cutover:\nbefore %s\nafter %s", fallbackIntervals, got)
	}
	if got := countRows(t, db, `SELECT COUNT(*) FROM intents WHERE kind IN ('change','cancellation')`); got != 0 {
		t.Fatalf("cutover emitted %d change/cancellation intents, want 0", got)
	}
	if got := countRows(t, db, `SELECT COUNT(*) FROM snapshots WHERE source_id = 'official' AND region_id = 'mykolaiv'`); got == 0 {
		t.Fatal("recovery round stored no official terminal-midnight snapshots")
	}
}
