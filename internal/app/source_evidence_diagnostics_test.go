package app

import (
	"bytes"
	"context"
	"encoding/json"
	"strings"
	"sync"
	"testing"
	"time"

	"energy-mk/internal/clock"
	"energy-mk/internal/logging"
	"energy-mk/internal/schedule/model"
	"energy-mk/internal/source"
	"energy-mk/internal/source/offenergy"
	"energy-mk/internal/source/ranok"
	"energy-mk/internal/store"
)

var evidenceTestNow = time.Date(2026, time.December, 2, 12, 0, 0, 0, time.UTC)

const (
	evidenceProblemText = "catalogue problem text SECRET"
	evidenceRowName     = "ROW-NAME-SECRET"
)

// evidenceDiagnosticsSource is the minimal operator source the catalogue
// evidence step needs: only its ID is consulted.
type evidenceDiagnosticsSource struct{ id model.SourceID }

func (s evidenceDiagnosticsSource) ID() model.SourceID { return s.id }

func (s evidenceDiagnosticsSource) Capabilities() []source.Capability { return nil }

func (s evidenceDiagnosticsSource) Fetch(context.Context, source.FetchRequest) ([]source.OperatorFetch, error) {
	return nil, nil
}

type evidenceCatalogueStore struct {
	mu   sync.Mutex
	seen map[catalogueObservationKey]time.Time
}

func (s *evidenceCatalogueStore) CatalogueObservation(_ context.Context, key catalogueObservationKey, _ string) (time.Time, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	at, ok := s.seen[key]
	return at, ok, nil
}

func (s *evidenceCatalogueStore) SaveCatalogueObservation(_ context.Context, key catalogueObservationKey, _ string, at time.Time) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.seen[key]; !ok {
		s.seen[key] = at
	}
	return nil
}

type evidenceEmergencyRecorder struct {
	mu    sync.Mutex
	state store.EmergencyState
	err   error
	calls int
}

func (r *evidenceEmergencyRecorder) RecordCatalogueEvidence(_ context.Context, _ []store.CatalogueObservation, _ store.EmergencyEvidence) (store.EmergencyEpisode, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.calls++
	if r.err != nil {
		return store.EmergencyEpisode{}, r.err
	}
	return store.EmergencyEpisode{State: r.state}, nil
}

func (r *evidenceEmergencyRecorder) count() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.calls
}

func newEvidenceDiagnosticsPoller(t *testing.T, buf *bytes.Buffer, recorder emergencyEvidenceStore) *miyinvertorPoller {
	t.Helper()
	log, err := logging.New(buf, "debug")
	if err != nil {
		t.Fatalf("logging.New(debug): %v", err)
	}
	clk := clock.NewFakeClock(evidenceTestNow)
	return &miyinvertorPoller{
		clock:       clk,
		catalogues:  &evidenceCatalogueStore{seen: map[catalogueObservationKey]time.Time{}},
		emergency:   recorder,
		thresholds:  ranok.Thresholds{FetchRecency: time.Hour, MaxPublicationAge: 24 * time.Hour},
		source:      offenergy.SourceID,
		diagnostics: newSourceDiagnostics(log, clk),
	}
}

func evidenceTestSelection() source.OperatorSelection {
	return source.OperatorSelection{
		Source: evidenceDiagnosticsSource{id: offenergy.SourceID},
		Role:   source.OperatorRolePrimary,
	}
}

func evidenceTestRegion() source.Region {
	return source.Region{ID: offenergy.Region, Name: "Mykolaiv", Enabled: true}
}

func evidenceTestFetch() source.OperatorFetch {
	return source.OperatorFetch{Operator: offenergy.Operator}
}

// validEvidenceCatalogue builds a fresh, valid catalogue whose row carries a
// sentinel name so a test can prove the name never reaches the diagnostic
// record.
func validEvidenceCatalogue(kind offenergy.CatalogueKind, enabled bool, fetchedAt time.Time) offenergy.Catalogue {
	return offenergy.Catalogue{
		Kind:      kind,
		Valid:     true,
		Rows:      []offenergy.QueueRow{{ID: 1, Name: evidenceRowName, Enabled: enabled}},
		Digest:    kind.Label() + "-digest",
		FetchedAt: fetchedAt,
	}
}

func invalidEvidenceCatalogue(kind offenergy.CatalogueKind, problem string) offenergy.Catalogue {
	return offenergy.Catalogue{Kind: kind, Problem: problem}
}

func evidenceRecords(t *testing.T, buf *bytes.Buffer) []map[string]any {
	t.Helper()
	var records []map[string]any
	for _, record := range decodeDiagnosticRecords(t, buf) {
		if record["msg"] == msgEvidenceChanged {
			records = append(records, record)
		}
	}
	return records
}

func assertEvidenceField(t *testing.T, record map[string]any, key string, want any) {
	t.Helper()
	got, ok := record[key]
	if !ok {
		t.Fatalf("record is missing %q: %v", key, record)
	}
	if got != want {
		t.Fatalf("%s = %v, want %v", key, got, want)
	}
}

func assertEvidenceRecordSafe(t *testing.T, record map[string]any) {
	t.Helper()
	for _, key := range diagnosticRecordKeys(t, record) {
		if key == "level" || key == "msg" || key == "time" {
			continue
		}
		if _, ok := diagnosticAttributeKeys[diagKey(key)]; !ok {
			t.Fatalf("record key %q is outside the allowlist: %v", key, record)
		}
	}
	encoded, err := json.Marshal(record)
	if err != nil {
		t.Fatalf("marshal evidence record: %v", err)
	}
	text := string(encoded)
	for _, secret := range []string{
		evidenceProblemText, "SECRET", evidenceRowName,
		"gpv", "chat_id", "user_id", "profile_id", "token=", "raw error",
	} {
		if strings.Contains(text, secret) {
			t.Fatalf("evidence record leaked %q: %s", secret, text)
		}
	}
	if strings.Contains(text, "0001-01-01T00:00:00") {
		t.Fatalf("evidence record marshaled a zero instant: %s", text)
	}
}

func TestEvidenceDiagnosticsActiveTransition(t *testing.T) {
	var buf bytes.Buffer
	recorder := &evidenceEmergencyRecorder{state: store.EmergencyActive}
	poller := newEvidenceDiagnosticsPoller(t, &buf, recorder)

	evidence, err := poller.applyCatalogueEvidence(context.Background(), evidenceTestSelection(), evidenceTestRegion(), evidenceTestFetch(),
		normalizedPayload{
			GAV:  validEvidenceCatalogue(offenergy.CatalogueGAV, true, evidenceTestNow.Add(-time.Minute)),
			SGAV: validEvidenceCatalogue(offenergy.CatalogueSGAV, false, evidenceTestNow.Add(-time.Minute)),
		}, evidenceTestNow)
	if err != nil {
		t.Fatalf("apply catalogue evidence: %v", err)
	}
	if evidence == nil || evidence.EmergencyState != "active" {
		t.Fatalf("health evidence = %+v, want the retained active state", evidence)
	}

	records := evidenceRecords(t, &buf)
	if len(records) != 1 {
		t.Fatalf("got %d evidence records, want 1: %s", len(records), buf.String())
	}
	record := records[0]
	assertEvidenceField(t, record, "source", string(offenergy.SourceID))
	assertEvidenceField(t, record, "region", string(offenergy.Region))
	assertEvidenceField(t, record, "operator", string(offenergy.Operator))
	assertEvidenceField(t, record, "observed_emergency_state", "active")
	assertEvidenceField(t, record, "observed_reason", "active")
	assertEvidenceField(t, record, "gav_state", "active")
	assertEvidenceField(t, record, "gav_reason", "fresh_valid")
	assertEvidenceField(t, record, "sgav_state", "clear")
	assertEvidenceField(t, record, "sgav_reason", "fresh_valid")
	assertEvidenceField(t, record, "retained_state_known", true)
	assertEvidenceField(t, record, "retained_emergency_state", "active")
	assertEvidenceField(t, record, "fetch_recency_ms", float64(time.Hour.Milliseconds()))
	if _, ok := record["max_observation_age_ms"]; ok {
		t.Fatalf("record still carries max_observation_age_ms: %v", record)
	}
	for _, key := range []string{"gav_observed_at", "sgav_observed_at", "evaluated_at"} {
		value, ok := record[key].(string)
		if !ok || value == "" {
			t.Fatalf("record is missing credible %q: %v", key, record)
		}
		if strings.HasPrefix(value, "0001-01-01") {
			t.Fatalf("record marshaled a zero %q: %v", key, record)
		}
	}
	assertEvidenceRecordSafe(t, record)
	if recorder.count() != 1 {
		t.Fatalf("emergency recorder calls = %d, want 1", recorder.count())
	}
}

func assertEvidenceCodesAccepted(t *testing.T, record map[string]any) {
	t.Helper()
	sets := map[string]map[string]struct{}{
		"observed_reason": observedEvidenceReasons,
		"gav_reason":      catalogueReasons,
		"sgav_reason":     catalogueReasons,
	}
	for key, allowed := range sets {
		value, _ := record[key].(string)
		if _, ok := allowed[value]; !ok {
			t.Fatalf("%s = %q is outside the accepted code set: %v", key, value, record)
		}
	}
	for _, key := range []string{"observed_emergency_state", "gav_state", "sgav_state", "retained_emergency_state"} {
		value, ok := record[key].(string)
		if !ok {
			continue
		}
		if _, ok := emergencyStates[value]; !ok {
			t.Fatalf("%s = %q is not a recognized emergency state: %v", key, value, record)
		}
	}
}

func TestEvidenceDiagnosticsClearTransition(t *testing.T) {
	var buf bytes.Buffer
	recorder := &evidenceEmergencyRecorder{state: store.EmergencyClear}
	poller := newEvidenceDiagnosticsPoller(t, &buf, recorder)

	if _, err := poller.applyCatalogueEvidence(context.Background(), evidenceTestSelection(), evidenceTestRegion(), evidenceTestFetch(),
		normalizedPayload{
			GAV:  validEvidenceCatalogue(offenergy.CatalogueGAV, false, evidenceTestNow.Add(-time.Minute)),
			SGAV: validEvidenceCatalogue(offenergy.CatalogueSGAV, false, evidenceTestNow.Add(-time.Minute)),
		}, evidenceTestNow); err != nil {
		t.Fatalf("apply catalogue evidence: %v", err)
	}

	records := evidenceRecords(t, &buf)
	if len(records) != 1 {
		t.Fatalf("got %d evidence records, want 1: %s", len(records), buf.String())
	}
	record := records[0]
	assertEvidenceField(t, record, "observed_emergency_state", "clear")
	assertEvidenceField(t, record, "observed_reason", "clear")
	assertEvidenceField(t, record, "gav_state", "clear")
	assertEvidenceField(t, record, "gav_reason", "fresh_valid")
	assertEvidenceField(t, record, "sgav_state", "clear")
	assertEvidenceField(t, record, "sgav_reason", "fresh_valid")
	assertEvidenceField(t, record, "retained_state_known", true)
	assertEvidenceField(t, record, "retained_emergency_state", "clear")
	assertEvidenceCodesAccepted(t, record)
	assertEvidenceRecordSafe(t, record)
}

func TestEvidenceDiagnosticsObservedUnknownRetainsActive(t *testing.T) {
	var buf bytes.Buffer
	recorder := &evidenceEmergencyRecorder{state: store.EmergencyActive}
	poller := newEvidenceDiagnosticsPoller(t, &buf, recorder)

	if _, err := poller.applyCatalogueEvidence(context.Background(), evidenceTestSelection(), evidenceTestRegion(), evidenceTestFetch(),
		normalizedPayload{
			GAV:  invalidEvidenceCatalogue(offenergy.CatalogueGAV, evidenceProblemText),
			SGAV: validEvidenceCatalogue(offenergy.CatalogueSGAV, false, evidenceTestNow.Add(-time.Minute)),
		}, evidenceTestNow); err != nil {
		t.Fatalf("apply catalogue evidence: %v", err)
	}

	records := evidenceRecords(t, &buf)
	if len(records) != 1 {
		t.Fatalf("got %d evidence records, want 1: %s", len(records), buf.String())
	}
	record := records[0]
	// An unresolved observation must never be rendered as a clear.
	assertEvidenceField(t, record, "observed_emergency_state", "unknown")
	assertEvidenceField(t, record, "observed_reason", "gav_invalid")
	assertEvidenceField(t, record, "gav_state", "unknown")
	assertEvidenceField(t, record, "gav_reason", "invalid")
	assertEvidenceField(t, record, "sgav_state", "clear")
	assertEvidenceField(t, record, "sgav_reason", "fresh_valid")
	assertEvidenceField(t, record, "retained_state_known", true)
	assertEvidenceField(t, record, "retained_emergency_state", "active")
	assertEvidenceCodesAccepted(t, record)
	assertEvidenceRecordSafe(t, record)
}

func TestEvidenceDiagnosticsSuppressesUnchangedTuple(t *testing.T) {
	var buf bytes.Buffer
	recorder := &evidenceEmergencyRecorder{state: store.EmergencyActive}
	poller := newEvidenceDiagnosticsPoller(t, &buf, recorder)
	payload := normalizedPayload{
		GAV:  validEvidenceCatalogue(offenergy.CatalogueGAV, true, evidenceTestNow.Add(-time.Minute)),
		SGAV: validEvidenceCatalogue(offenergy.CatalogueSGAV, false, evidenceTestNow.Add(-time.Minute)),
	}
	for i := range 2 {
		if _, err := poller.applyCatalogueEvidence(context.Background(), evidenceTestSelection(), evidenceTestRegion(), evidenceTestFetch(), payload, evidenceTestNow); err != nil {
			t.Fatalf("apply catalogue evidence %d: %v", i, err)
		}
	}
	// Only the fetch instants move; the observed state, reasons and retained
	// tuple remain identical, so this is still one evidence event.
	changed := normalizedPayload{
		GAV:  validEvidenceCatalogue(offenergy.CatalogueGAV, true, evidenceTestNow),
		SGAV: validEvidenceCatalogue(offenergy.CatalogueSGAV, false, evidenceTestNow.Add(-2*time.Minute)),
	}
	if _, err := poller.applyCatalogueEvidence(context.Background(), evidenceTestSelection(), evidenceTestRegion(), evidenceTestFetch(), changed, evidenceTestNow); err != nil {
		t.Fatalf("apply catalogue evidence with changed fetch instants: %v", err)
	}
	if records := evidenceRecords(t, &buf); len(records) != 1 {
		t.Fatalf("got %d evidence records, want exactly 1 for an unchanged tuple", len(records))
	}
}

func TestEvidenceDiagnosticsMissingRecorderReportsUnknownRetained(t *testing.T) {
	var buf bytes.Buffer
	poller := newEvidenceDiagnosticsPoller(t, &buf, nil)

	if _, err := poller.applyCatalogueEvidence(context.Background(), evidenceTestSelection(), evidenceTestRegion(), evidenceTestFetch(),
		normalizedPayload{
			GAV:  validEvidenceCatalogue(offenergy.CatalogueGAV, true, evidenceTestNow.Add(-time.Minute)),
			SGAV: validEvidenceCatalogue(offenergy.CatalogueSGAV, false, evidenceTestNow.Add(-time.Minute)),
		}, evidenceTestNow); err != nil {
		t.Fatalf("apply catalogue evidence: %v", err)
	}

	records := evidenceRecords(t, &buf)
	if len(records) != 1 {
		t.Fatalf("got %d evidence records, want 1 without a recorder: %s", len(records), buf.String())
	}
	record := records[0]
	assertEvidenceField(t, record, "retained_state_known", false)
	if _, ok := record["retained_emergency_state"]; ok {
		t.Fatalf("retained state emitted without a recorder return: %v", record)
	}
	assertEvidenceField(t, record, "observed_emergency_state", "active")
	assertEvidenceCodesAccepted(t, record)
	assertEvidenceRecordSafe(t, record)
}

func TestEvidenceDiagnosticsCatalogueProblemChangeIsSilent(t *testing.T) {
	var buf bytes.Buffer
	recorder := &evidenceEmergencyRecorder{state: store.EmergencyUnknown}
	poller := newEvidenceDiagnosticsPoller(t, &buf, recorder)
	payload := func(problem string) normalizedPayload {
		return normalizedPayload{
			GAV:  invalidEvidenceCatalogue(offenergy.CatalogueGAV, problem),
			SGAV: validEvidenceCatalogue(offenergy.CatalogueSGAV, false, evidenceTestNow.Add(-time.Minute)),
		}
	}
	if _, err := poller.applyCatalogueEvidence(context.Background(), evidenceTestSelection(), evidenceTestRegion(), evidenceTestFetch(), payload("first problem"), evidenceTestNow); err != nil {
		t.Fatalf("apply catalogue evidence: %v", err)
	}
	first := evidenceRecords(t, &buf)
	if len(first) != 1 {
		t.Fatalf("got %d evidence records, want 1: %s", len(first), buf.String())
	}
	assertEvidenceRecordSafe(t, first[0])
	buf.Reset()

	if _, err := poller.applyCatalogueEvidence(context.Background(), evidenceTestSelection(), evidenceTestRegion(), evidenceTestFetch(), payload(evidenceProblemText), evidenceTestNow); err != nil {
		t.Fatalf("apply catalogue evidence with changed problem: %v", err)
	}
	if records := evidenceRecords(t, &buf); len(records) != 0 {
		t.Fatalf("a changed problem text alone emitted %d records, want 0: %s", len(records), buf.String())
	}
}
