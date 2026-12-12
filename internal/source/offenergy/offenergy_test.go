package offenergy

import (
	"context"
	"errors"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"energy-mk/internal/apperr"
	"energy-mk/internal/schedule/model"
	"energy-mk/internal/source"
)

func fixture(t *testing.T, name string) string {
	t.Helper()
	body, err := os.ReadFile("testdata/" + name + ".json")
	if err != nil {
		t.Fatalf("read fixture %s: %v", name, err)
	}
	return string(body)
}

func envelope(gpv, gav, sgav, series, active string) []byte {
	parts := []string{
		`"gpv":` + gpv,
		`"time_series":` + series,
		`"active":` + active,
	}
	if gav != "" {
		parts = append(parts, `"gav":`+gav)
	}
	if sgav != "" {
		parts = append(parts, `"sgav":`+sgav)
	}
	return []byte("{" + strings.Join(parts, ",") + "}")
}

func defaultRegistry(t *testing.T) *source.RegionRegistry {
	t.Helper()
	registry, err := source.NewRegionRegistry(source.DefaultRegions())
	if err != nil {
		t.Fatalf("region registry: %v", err)
	}
	return registry
}

func normalEnvelope(t *testing.T) ([]byte, time.Time) {
	t.Helper()
	fetchedAt := time.Date(2026, 11, 30, 21, 20, 42, 0, time.UTC)
	return envelope(
		fixture(t, "queues-type3"),
		fixture(t, "gav-clear"),
		fixture(t, "sgav-clear"),
		fixture(t, "time-series"),
		fixture(t, "active-nov30"),
	), fetchedAt
}

func normalizeNormal(t *testing.T) Result {
	t.Helper()
	body, fetchedAt := normalEnvelope(t)
	result, err := Normalize(source.RawPayload{
		Source: SourceID, Region: Region, Body: body, FetchedAt: fetchedAt,
	}, defaultRegistry(t), RolePrimary)
	if err != nil {
		t.Fatalf("normalize: %v", err)
	}
	return result
}

func snapshotFor(t *testing.T, result Result, queue model.QueueKey, label string) model.Snapshot {
	t.Helper()
	for _, snapshot := range result.Snapshots {
		if snapshot.Queue == queue && snapshot.DateLabel == label {
			return snapshot
		}
	}
	t.Fatalf("missing snapshot %s/%s", queue, label)
	return model.Snapshot{}
}

func TestParseBundleConvertsUTCToKyivDay(t *testing.T) {
	body, fetchedAt := normalEnvelope(t)
	bundle, err := ParseBundle(body, fetchedAt)
	if err != nil {
		t.Fatalf("parse bundle: %v", err)
	}
	if len(bundle.Days) != 2 {
		t.Fatalf("days = %d, want 2", len(bundle.Days))
	}
	if bundle.Days[0].Label != "2026-11-30" || bundle.Days[1].Label != "2026-12-01" {
		t.Fatalf("day labels = %s, %s, want 2026-11-30, 2026-12-01", bundle.Days[0].Label, bundle.Days[1].Label)
	}
	if bundle.Days[0].Duration != 24*time.Hour {
		t.Fatalf("Nov 30 duration = %s, want 24h", bundle.Days[0].Duration)
	}
	if bundle.Days[0].From.UTC() != time.Date(2026, 11, 29, 22, 0, 0, 0, time.UTC) {
		t.Fatalf("Nov 30 from = %s, want 2026-11-29T22:00:00Z", bundle.Days[0].From.UTC())
	}
	if !bundle.GAV.Valid || !bundle.SGAV.Valid {
		t.Fatalf("catalogues valid = %v/%v, want both valid", bundle.GAV.Valid, bundle.SGAV.Valid)
	}
}

func TestParseBundleDSTDayBoundaries(t *testing.T) {
	cases := []struct {
		fixture  string
		label    string
		duration time.Duration
		fromUTC  string
	}{
		{"active-spring-forward", "2026-03-29", 23 * time.Hour, "2026-03-28T22:00:00Z"},
		{"active-fall-back", "2026-10-25", 25 * time.Hour, "2026-10-24T21:00:00Z"},
	}
	for _, testCase := range cases {
		t.Run(testCase.label, func(t *testing.T) {
			body := envelope(fixture(t, "queues-type3"), fixture(t, "gav-clear"), fixture(t, "sgav-clear"), fixture(t, "time-series"), fixture(t, testCase.fixture))
			bundle, err := ParseBundle(body, time.Date(2026, 11, 30, 21, 0, 0, 0, time.UTC))
			if err != nil {
				t.Fatalf("parse: %v", err)
			}
			if len(bundle.Days) != 1 {
				t.Fatalf("days = %d, want 1", len(bundle.Days))
			}
			if bundle.Days[0].Label != testCase.label {
				t.Fatalf("label = %s, want %s", bundle.Days[0].Label, testCase.label)
			}
			if bundle.Days[0].Duration != testCase.duration {
				t.Fatalf("duration = %s, want %s", bundle.Days[0].Duration, testCase.duration)
			}
			if got := bundle.Days[0].From.UTC().Format(time.RFC3339); got != testCase.fromUTC {
				t.Fatalf("from = %s, want %s", got, testCase.fromUTC)
			}
		})
	}
}

func TestParseBundleRejectsInvalidShapes(t *testing.T) {
	base, fetchedAt := normalEnvelope(t)
	text := string(base)
	cases := []struct {
		name string
		body []byte
	}{
		{"wrong local midnight", []byte(strings.Replace(text, "2026-11-29T22:00:00.000000Z", "2026-11-29T21:00:00.000000Z", 1))},
		{"reversed window", []byte(strings.Replace(text, `"start":"00:00:00","end":"00:30:00"`, `"start":"00:30:00","end":"00:00:00"`, 1))},
		{"non half hour", []byte(strings.Replace(text, `"start":"06:00:00","end":"06:30:00"`, `"start":"06:15:00","end":"06:30:00"`, 1))},
		{"duplicate day", []byte(strings.Replace(text, `"from": "2026-11-30T22:00:00.000000Z"`, `"from": "2026-11-29T22:00:00.000000Z"`, 1))},
		{"unknown time series", []byte(strings.Replace(text, `"time_series_id":13`, `"time_series_id":999`, 1))},
		{"duplicate queue name", []byte(strings.Replace(text, `"name":"6.2"`, `"name":"6.1"`, 1))},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			if _, err := ParseBundle(testCase.body, fetchedAt); !errors.Is(err, apperr.ErrPayloadIncompatible) {
				t.Fatalf("error = %v, want ErrPayloadIncompatible", err)
			}
		})
	}
}

func TestNormalizeGPVJoinsAndCertainty(t *testing.T) {
	result := normalizeNormal(t)
	if len(result.Snapshots) != 24 {
		t.Fatalf("snapshots = %d, want 12 queues x 2 days", len(result.Snapshots))
	}

	definite := snapshotFor(t, result, "1.1", "2026-11-30")
	if definite.State != model.StateScheduled || len(definite.Intervals) != 1 {
		t.Fatalf("1.1 Nov 30 = %s with %d intervals, want one scheduled interval", definite.State, len(definite.Intervals))
	}
	interval := definite.Intervals[0]
	if interval.Certainty != model.CertaintyDefinite {
		t.Fatalf("1.1 certainty = %s, want definite", interval.Certainty)
	}
	if got := interval.Start.UTC().Format(time.RFC3339); got != "2026-11-30T04:00:00Z" {
		t.Fatalf("1.1 start = %s, want 04:00Z (06:00 Kyiv)", got)
	}
	if got := interval.End.UTC().Format(time.RFC3339); got != "2026-11-30T05:00:00Z" {
		t.Fatalf("1.1 end = %s, want 05:00Z (07:00 Kyiv)", got)
	}

	possible := snapshotFor(t, result, "1.2", "2026-11-30")
	if len(possible.Intervals) != 1 || possible.Intervals[0].Certainty != model.CertaintyPossible {
		t.Fatalf("1.2 intervals = %+v, want one possible interval", possible.Intervals)
	}

	terminal := snapshotFor(t, result, "2.1", "2026-11-30")
	if len(terminal.Intervals) != 1 {
		t.Fatalf("2.1 intervals = %d, want 1", len(terminal.Intervals))
	}
	if got := terminal.Intervals[0].End.UTC().Format(time.RFC3339); got != "2026-11-30T22:00:00Z" {
		t.Fatalf("2.1 terminal end = %s, want next local midnight 22:00Z", got)
	}

	sureOff := snapshotFor(t, result, "2.2", "2026-11-30")
	if len(sureOff.Intervals) != 1 || sureOff.Intervals[0].Certainty != model.CertaintyDefinite {
		t.Fatalf("SURE_OFF cell = %+v, want one definite interval", sureOff.Intervals)
	}

	empty := snapshotFor(t, result, "3.1", "2026-11-30")
	if empty.State != model.StateUnknown || len(empty.Intervals) != 0 {
		t.Fatalf("empty queue day = %s/%d, want unknown with no intervals", empty.State, len(empty.Intervals))
	}
	emptyDay := snapshotFor(t, result, "1.1", "2026-12-01")
	if emptyDay.State != model.StateUnknown {
		t.Fatalf("empty published day = %s, want unknown", emptyDay.State)
	}
}

func TestNormalizeProvenance(t *testing.T) {
	result := normalizeNormal(t)
	snapshot := snapshotFor(t, result, "1.1", "2026-11-30")
	provenance := snapshot.Provenance
	if provenance.Source != string(SourceID) || provenance.PayloadVersion != PayloadVersion {
		t.Fatalf("provenance = %+v, want official/official-json-v2", provenance)
	}
	if provenance.HasPublishedAt || !provenance.PublishedAt.IsZero() {
		t.Fatalf("publication time = %v/%v, want unavailable", provenance.HasPublishedAt, provenance.PublishedAt)
	}
	if !provenance.FetchedAt.Equal(result.FetchedAt) || !provenance.FirstObservedAt.Equal(result.FetchedAt) {
		t.Fatalf("fetch/first observed = %s/%s, want %s", provenance.FetchedAt, provenance.FirstObservedAt, result.FetchedAt)
	}
	if result.Role != RolePrimary || result.Operator != Operator || result.Source != SourceID {
		t.Fatalf("identity = %s/%s/%s", result.Source, result.Operator, result.Role)
	}
	if provenance.Digest == "" {
		t.Fatal("missing canonical digest")
	}
}

func TestNormalizeRejectsMissingRequiredQueue(t *testing.T) {
	body, fetchedAt := normalEnvelope(t)
	body = []byte(strings.Replace(string(body), `{"id":21,"name":"6.2","type_id":3,"enabled":0}`, `{"id":21,"name":"6.2-extra","type_id":3,"enabled":0}`, 1))
	_, err := Normalize(source.RawPayload{Source: SourceID, Region: Region, Body: body, FetchedAt: fetchedAt}, defaultRegistry(t), RolePrimary)
	if !errors.Is(err, apperr.ErrPayloadIncompatible) {
		t.Fatalf("error = %v, want ErrPayloadIncompatible for missing required queue", err)
	}
}

func TestNormalizeExtraQueueIsMappingGapNotRejection(t *testing.T) {
	body, fetchedAt := normalEnvelope(t)
	body = []byte(strings.Replace(string(body), `{"id":21,"name":"6.2","type_id":3,"enabled":0}`, `{"id":21,"name":"6.2","type_id":3,"enabled":0},{"id":99,"name":"9.9","type_id":3,"enabled":0}`, 1))
	result, err := Normalize(source.RawPayload{Source: SourceID, Region: Region, Body: body, FetchedAt: fetchedAt}, defaultRegistry(t), RolePrimary)
	if err != nil {
		t.Fatalf("normalize: %v", err)
	}
	if len(result.MappingGaps) != 1 || result.MappingGaps[0] != OperatorName+"/9.9" {
		t.Fatalf("mapping gaps = %v, want one 9.9 gap", result.MappingGaps)
	}
}

func TestCatalogueEvidenceStates(t *testing.T) {
	fetchedAt := time.Date(2026, 11, 30, 21, 20, 42, 0, time.UTC)
	fresh := Freshness{Now: fetchedAt.Add(time.Minute), LastSuccessAt: fetchedAt, HasLastSuccess: true}
	parse := func(name string, kind CatalogueKind) Catalogue {
		return parseCatalogue([]byte(fixture(t, name)), "", kind, fetchedAt)
	}
	gavClear := parse("gav-clear", CatalogueGAV)
	sgavClear := parse("sgav-clear", CatalogueSGAV)
	gavActive := parse("gav-active", CatalogueGAV)
	sgavActive := parse("sgav-active", CatalogueSGAV)
	gavInvalid := parse("gav-invalid-enabled", CatalogueGAV)
	gavWrongType := parse("gav-wrong-type", CatalogueGAV)
	missing := parseCatalogue(nil, "", CatalogueGAV, fetchedAt)

	cases := []struct {
		name string
		gav  Catalogue
		sgav Catalogue
		want EvidenceState
	}{
		{"both clear", gavClear, sgavClear, EvidenceClear},
		{"active gav", gavActive, sgavClear, EvidenceActive},
		{"active sgav", gavClear, sgavActive, EvidenceActive},
		{"active gav and invalid sgav", gavActive, missing, EvidenceActive},
		{"invalid enabled", gavInvalid, sgavClear, EvidenceUnknown},
		{"wrong type", gavWrongType, sgavClear, EvidenceUnknown},
		{"missing catalogue", gavClear, missing, EvidenceUnknown},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			evidence := EvaluateEvidence(testCase.gav, testCase.sgav, fresh)
			if evidence.State != testCase.want {
				t.Fatalf("evidence = %s (%s), want %s", evidence.State, evidence.Reason, testCase.want)
			}
			if testCase.want == EvidenceUnknown && evidence.Digest != "" {
				t.Fatal("unknown evidence must not carry a digest")
			}
			if testCase.want != EvidenceUnknown && evidence.Digest == "" {
				t.Fatal("active/clear evidence must carry a digest")
			}
		})
	}

	// Catalogue staleness is per-catalogue fetch recency; the other bounds are
	// irrelevant to it.
	stale := Freshness{Now: fetchedAt.Add(2 * time.Hour), Thresholds: Thresholds{FetchRecency: time.Hour, MaxObservationAge: time.Hour}}
	if evidence := EvaluateEvidence(gavClear, sgavClear, stale); evidence.State != EvidenceUnknown {
		t.Fatalf("stale catalogues = %s, want unknown", evidence.State)
	}
}

func TestCatalogueStaleUsesPerCatalogueFetchRecency(t *testing.T) {
	fetchedAt := time.Date(2026, 11, 30, 21, 20, 42, 0, time.UTC)
	thresholds := Thresholds{FetchRecency: 15 * time.Minute, MaxObservationAge: time.Hour}
	catalogue := func(kind CatalogueKind, fetched, firstObserved time.Time) Catalogue {
		return Catalogue{Kind: kind, Valid: true, FetchedAt: fetched, FirstObservedAt: firstObserved}
	}
	freshness := Freshness{Now: fetchedAt.Add(time.Minute), Thresholds: thresholds}

	t.Run("observation age is irrelevant", func(t *testing.T) {
		// An unchanged digest can keep its original first observation for far
		// longer than the observation bound; its own recent fetch keeps it fresh.
		unchanged := catalogue(CatalogueGAV, fetchedAt, fetchedAt.Add(-48*time.Hour))
		if freshness.CatalogueStale(unchanged) {
			t.Fatal("recently fetched catalogue reported stale for observation age")
		}
		noObservation := catalogue(CatalogueGAV, fetchedAt, time.Time{})
		if freshness.CatalogueStale(noObservation) {
			t.Fatal("recently fetched catalogue reported stale without an observation instant")
		}
	})

	t.Run("exact fetch recency boundary", func(t *testing.T) {
		atBoundary := Freshness{Now: fetchedAt.Add(thresholds.FetchRecency), Thresholds: thresholds}
		if atBoundary.CatalogueStale(catalogue(CatalogueGAV, fetchedAt, fetchedAt)) {
			t.Fatal("catalogue at the exact recency boundary reported stale")
		}
		beyond := Freshness{Now: fetchedAt.Add(thresholds.FetchRecency + time.Nanosecond), Thresholds: thresholds}
		if !beyond.CatalogueStale(catalogue(CatalogueGAV, fetchedAt, fetchedAt)) {
			t.Fatal("catalogue one nanosecond beyond the recency boundary reported fresh")
		}
	})

	t.Run("unusable fetch instants", func(t *testing.T) {
		if !freshness.CatalogueStale(catalogue(CatalogueGAV, time.Time{}, fetchedAt)) {
			t.Fatal("catalogue with zero fetch time reported fresh")
		}
		if !freshness.CatalogueStale(catalogue(CatalogueGAV, freshness.Now.Add(time.Nanosecond), fetchedAt)) {
			t.Fatal("catalogue fetched after Now reported fresh")
		}
	})

	t.Run("invalid catalogue", func(t *testing.T) {
		invalid := catalogue(CatalogueGAV, fetchedAt, fetchedAt)
		invalid.Valid = false
		if !freshness.CatalogueStale(invalid) {
			t.Fatal("invalid catalogue reported fresh")
		}
	})

	t.Run("zero Now", func(t *testing.T) {
		noNow := Freshness{Thresholds: thresholds}
		if !noNow.CatalogueStale(catalogue(CatalogueGAV, fetchedAt, fetchedAt)) {
			t.Fatal("catalogue reported fresh with zero Now")
		}
	})

	t.Run("catalogues are independent", func(t *testing.T) {
		gavStale := catalogue(CatalogueGAV, fetchedAt.Add(-thresholds.FetchRecency-time.Minute), fetchedAt)
		sgavFresh := catalogue(CatalogueSGAV, fetchedAt, fetchedAt)
		if !freshness.CatalogueStale(gavStale) {
			t.Fatal("GAV beyond fetch recency reported fresh")
		}
		if freshness.CatalogueStale(sgavFresh) {
			t.Fatal("SGAV within fetch recency reported stale because of GAV")
		}
		if !freshness.CatalogueStale(catalogue(CatalogueSGAV, fetchedAt.Add(-thresholds.FetchRecency-time.Minute), fetchedAt)) {
			t.Fatal("SGAV beyond fetch recency reported fresh")
		}
		if freshness.CatalogueStale(catalogue(CatalogueGAV, fetchedAt, fetchedAt)) {
			t.Fatal("GAV within fetch recency reported stale because of SGAV")
		}
	})
}

func TestCatalogueDigestIgnoresOrderAndIDs(t *testing.T) {
	fetchedAt := time.Now().UTC()
	first := parseCatalogue([]byte(`[{"id":1,"name":"1","type_id":1,"enabled":0},{"id":2,"name":"2","type_id":1,"enabled":1}]`), "", CatalogueGAV, fetchedAt)
	reordered := parseCatalogue([]byte(`[{"id":9,"name":"2","type_id":1,"enabled":1},{"id":7,"name":"1","type_id":1,"enabled":0}]`), "", CatalogueGAV, fetchedAt)
	if !first.Valid || !reordered.Valid {
		t.Fatalf("catalogues valid = %v/%v", first.Valid, reordered.Valid)
	}
	if first.Digest != reordered.Digest {
		t.Fatalf("digest changed with order/ids: %s vs %s", first.Digest, reordered.Digest)
	}
	changed := parseCatalogue([]byte(`[{"id":1,"name":"1","type_id":1,"enabled":1},{"id":2,"name":"2","type_id":1,"enabled":1}]`), "", CatalogueGAV, fetchedAt)
	if changed.Digest == first.Digest {
		t.Fatal("digest did not change with exact enabled value")
	}
}

type memoryObservations struct {
	mu   sync.Mutex
	seen map[ObservationKey]time.Time
}

func (m *memoryObservations) FirstObservedAt(_ context.Context, key ObservationKey) (time.Time, bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	first, ok := m.seen[key]
	return first, ok, nil
}

func (m *memoryObservations) SaveFirstObservation(_ context.Context, key ObservationKey, first time.Time) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.seen[key] = first
	return nil
}

func TestUnchangedRefetchKeepsObservationAge(t *testing.T) {
	body, firstFetch := normalEnvelope(t)
	registry := defaultRegistry(t)
	normalizeAt := func(at time.Time) Result {
		result, err := Normalize(source.RawPayload{Source: SourceID, Region: Region, Body: body, FetchedAt: at}, registry, RolePrimary)
		if err != nil {
			t.Fatalf("normalize: %v", err)
		}
		return result
	}
	store := &memoryObservations{seen: make(map[ObservationKey]time.Time)}

	first, err := ApplyObservations(context.Background(), store, normalizeAt(firstFetch))
	if err != nil {
		t.Fatalf("apply first: %v", err)
	}
	refetchAt := firstFetch.Add(30 * time.Minute)
	refetched, err := ApplyObservations(context.Background(), store, normalizeAt(refetchAt))
	if err != nil {
		t.Fatalf("apply refetch: %v", err)
	}
	original := snapshotFor(t, first, "1.1", "2026-11-30")
	again := snapshotFor(t, refetched, "1.1", "2026-11-30")
	if !again.Provenance.FirstObservedAt.Equal(original.Provenance.FirstObservedAt) {
		t.Fatalf("unchanged refetch moved first observation %s -> %s", original.Provenance.FirstObservedAt, again.Provenance.FirstObservedAt)
	}
	if !again.Provenance.FetchedAt.Equal(refetchAt) {
		t.Fatalf("refetch time = %s, want %s", again.Provenance.FetchedAt, refetchAt)
	}

	freshness := Freshness{Now: refetchAt.Add(time.Minute), LastSuccessAt: refetchAt, HasLastSuccess: true, Thresholds: Thresholds{FetchRecency: 15 * time.Minute, MaxObservationAge: 30 * time.Minute}}
	if !freshness.SnapshotStale(again) {
		t.Fatal("snapshot with expired first observation reported fresh")
	}
	recent := Freshness{Now: refetchAt.Add(time.Minute), LastSuccessAt: refetchAt, HasLastSuccess: true, Thresholds: Thresholds{FetchRecency: 15 * time.Minute, MaxObservationAge: time.Hour}}
	if recent.SnapshotStale(again) {
		t.Fatal("snapshot within both local bounds reported stale")
	}
	// Catalogue freshness is its own fetch recency: an old unchanged
	// observation does not stale it, but an old fetch does.
	if freshness.CatalogueStale(refetched.GAV) {
		t.Fatal("catalogue within fetch recency reported stale for observation age")
	}
	olderCatalogue := Catalogue{Kind: CatalogueGAV, Valid: true, FetchedAt: refetchAt.Add(-16 * time.Minute), FirstObservedAt: refetchAt}
	if !freshness.CatalogueStale(olderCatalogue) {
		t.Fatal("catalogue beyond fetch recency reported fresh")
	}

	// The same content observed under a different role is a separate
	// observation identity and never shares the primary's first time.
	fallback, err := Normalize(source.RawPayload{Source: SourceID, Region: Region, Body: body, FetchedAt: refetchAt}, registry, RoleFallback)
	if err != nil {
		t.Fatalf("normalize fallback: %v", err)
	}
	fallbackApplied, err := ApplyObservations(context.Background(), store, fallback)
	if err != nil {
		t.Fatalf("apply fallback: %v", err)
	}
	if !snapshotFor(t, fallbackApplied, "1.1", "2026-11-30").Provenance.FirstObservedAt.Equal(refetchAt) {
		t.Fatal("fallback role shared the primary first observation")
	}
}
