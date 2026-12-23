package app

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"slices"
	"sync"
	"testing"
	"time"

	"energy-mk/internal/clock"
	"energy-mk/internal/config"
	"energy-mk/internal/logging"
	"energy-mk/internal/schedule/model"
	"energy-mk/internal/source"
	"energy-mk/internal/source/offenergy"
	"energy-mk/internal/source/ranok"
	"energy-mk/internal/store"
)

// isolationErrorHandler accepts debug records but fails every write. slog
// treats handler errors as internal and ignores them, so this reproduces a
// broken log sink without changing any caller's outcome.
type isolationErrorHandler struct {
	mu    sync.Mutex
	calls int
}

func (h *isolationErrorHandler) Enabled(context.Context, slog.Level) bool { return true }

func (h *isolationErrorHandler) Handle(context.Context, slog.Record) error {
	h.mu.Lock()
	h.calls++
	h.mu.Unlock()
	return errors.New("isolation: diagnostic sink unavailable")
}

func (h *isolationErrorHandler) WithAttrs([]slog.Attr) slog.Handler { return h }

func (h *isolationErrorHandler) WithGroup(string) slog.Handler { return h }

func (h *isolationErrorHandler) count() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.calls
}

// isolationDiscardHandler reports debug as enabled so the observer does its
// work, then drops every record.
type isolationDiscardHandler struct{}

func (isolationDiscardHandler) Enabled(context.Context, slog.Level) bool { return true }

func (isolationDiscardHandler) Handle(context.Context, slog.Record) error { return nil }

func (isolationDiscardHandler) WithAttrs([]slog.Attr) slog.Handler {
	return isolationDiscardHandler{}
}

func (isolationDiscardHandler) WithGroup(string) slog.Handler { return isolationDiscardHandler{} }

// newIsolationPipeline builds the real pipeline around the supplied logger so
// one test can run the same round against different handlers.
func newIsolationPipeline(t *testing.T, scheduleSource string, log *slog.Logger) *pipelineFixture {
	t.Helper()
	cfg := pipelineConfig(t)
	cfg.ScheduleSource = scheduleSource
	db := openTestDB(t, cfg)
	now := clock.NewFakeClock(time.Date(2026, 11, 23, 5, 20, 0, 0, time.UTC))
	seedDayBoundaryClearEmergency(t, db, now.Now())
	fake := &fakeTransport{t: t, pages: miyinvertorFixtures(t)}
	pipe, err := NewPipeline(context.Background(), PipelineDeps{
		Config:     cfg,
		DB:         db,
		Clock:      now,
		HTTPClient: &http.Client{Transport: fake},
		Logger:     log,
	})
	if err != nil {
		t.Fatalf("build pipeline: %v", err)
	}
	seedPipelineReference(t, db)
	return &pipelineFixture{t: t, db: db, now: now, fake: fake, pipe: pipe}
}

// isolationRoundState is the observable outcome of one real poll round, taken
// only from the round error and persisted rows so a failing log handler cannot
// hide it.
type isolationRoundState struct {
	err          string
	results      int
	failures     int
	snapshotRows []string
	healthRows   []string
}

func observeIsolationRound(t *testing.T, f *pipelineFixture) isolationRoundState {
	t.Helper()
	state := isolationRoundState{}
	if err := f.pipe.runPollRound(context.Background(), RefreshScope{}); err != nil {
		state.err = err.Error()
	}
	state.snapshotRows = diagnosticIsolationRows(t, f.db,
		`SELECT source_id, region_id, operator_id, queue_key, date_label, publication_state,
		        stale, canonical_digest FROM snapshots
		 ORDER BY source_id, region_id, operator_id, queue_key, date_label, canonical_digest`)
	state.healthRows = diagnosticIsolationRows(t, f.db,
		`SELECT source_id, region_id, operator_id, COALESCE(last_success_at, ''),
		        consecutive_failures, error_class, payload_version, declared, enabled,
		        mapping_gaps, stale, incompatible, incompatible_count, unavailable_reason
		 FROM source_health
		 ORDER BY source_id, region_id, operator_id`)
	state.results = countRows(t, f.db,
		`SELECT COUNT(*) FROM (SELECT DISTINCT source_id, region_id, operator_id FROM snapshots)`)
	state.failures = countRows(t, f.db,
		`SELECT COUNT(*) FROM source_health WHERE consecutive_failures > 0 OR error_class <> ''`)
	return state
}

// isolationRows renders every returned row as a stable string so two runs can
// be compared without depending on driver value types.
func diagnosticIsolationRows(t *testing.T, db *sql.DB, query string) []string {
	t.Helper()
	rows, err := db.QueryContext(context.Background(), query)
	if err != nil {
		t.Fatalf("query rows: %v", err)
	}
	defer func() { _ = rows.Close() }()
	columns, err := rows.Columns()
	if err != nil {
		t.Fatalf("row columns: %v", err)
	}
	var rendered []string
	for rows.Next() {
		values := make([]any, len(columns))
		destinations := make([]any, len(columns))
		for index := range values {
			destinations[index] = &values[index]
		}
		if err := rows.Scan(destinations...); err != nil {
			t.Fatalf("scan row: %v", err)
		}
		parts := make([]string, len(values))
		for index, value := range values {
			parts[index] = fmt.Sprint(value)
		}
		rendered = append(rendered, fmt.Sprint(parts))
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("iterate rows: %v", err)
	}
	return rendered
}

// TestDiagnosticWriteFailureIsolation proves the diagnostic sink cannot change
// an ingestion round: a handler that fails every write and one that discards
// produce the same round error, result and failure counts, snapshot rows, and
// persisted source_health as a working JSON handler.
func TestDiagnosticWriteFailureIsolation(t *testing.T) {
	var workingBuf bytes.Buffer
	workingLog, err := logging.New(&workingBuf, "debug")
	if err != nil {
		t.Fatalf("build working logger: %v", err)
	}
	working := observeIsolationRound(t, newIsolationPipeline(t, config.ScheduleSourceMiyinvertor, workingLog))
	if working.err != "" {
		t.Fatalf("working handler round error = %q, want success", working.err)
	}
	if working.results == 0 {
		t.Fatal("working handler round persisted no operator results")
	}
	if working.failures != 0 {
		t.Fatalf("working handler round persisted %d failures, want 0", working.failures)
	}
	if got := len(diagnosticRecordsWithMessage(t, &workingBuf, msgPollRound)); got == 0 {
		t.Fatal("working debug handler emitted no round summary; the diagnostic path never ran")
	}

	erroring := &isolationErrorHandler{}
	errorState := observeIsolationRound(t, newIsolationPipeline(t, config.ScheduleSourceMiyinvertor, slog.New(erroring)))
	if erroring.count() == 0 {
		t.Fatal("erroring handler was never invoked; the diagnostic path never ran")
	}

	discarding := observeIsolationRound(t, newIsolationPipeline(t, config.ScheduleSourceMiyinvertor, slog.New(isolationDiscardHandler{})))

	for name, got := range map[string]isolationRoundState{
		"erroring handler":   errorState,
		"discarding handler": discarding,
	} {
		if got.err != working.err {
			t.Fatalf("%s round error = %q, want %q", name, got.err, working.err)
		}
		if got.results != working.results {
			t.Fatalf("%s results = %d, want %d", name, got.results, working.results)
		}
		if got.failures != working.failures {
			t.Fatalf("%s failures = %d, want %d", name, got.failures, working.failures)
		}
		if !slices.Equal(got.snapshotRows, working.snapshotRows) {
			t.Fatalf("%s snapshot rows = %v, want %v", name, got.snapshotRows, working.snapshotRows)
		}
		if !slices.Equal(got.healthRows, working.healthRows) {
			t.Fatalf("%s source_health rows = %v, want %v", name, got.healthRows, working.healthRows)
		}
	}
}

var isolationEvidenceNow = time.Date(2026, time.December, 2, 12, 0, 0, 0, time.UTC)

// isolationEvidenceSource is the minimal operator source the catalogue
// evidence step needs: only its ID is consulted.
type isolationEvidenceSource struct{ id model.SourceID }

func (s isolationEvidenceSource) ID() model.SourceID { return s.id }

func (s isolationEvidenceSource) Capabilities() []source.Capability { return nil }

func (s isolationEvidenceSource) Fetch(context.Context, source.FetchRequest) ([]source.OperatorFetch, error) {
	return nil, nil
}

type isolationCatalogueStore struct {
	seen map[catalogueObservationKey]time.Time
}

func (s *isolationCatalogueStore) CatalogueObservation(_ context.Context, key catalogueObservationKey, _ string) (time.Time, bool, error) {
	at, ok := s.seen[key]
	return at, ok, nil
}

func (s *isolationCatalogueStore) SaveCatalogueObservation(_ context.Context, key catalogueObservationKey, _ string, at time.Time) error {
	if _, ok := s.seen[key]; !ok {
		s.seen[key] = at
	}
	return nil
}

type isolationEmergencyRecorder struct {
	state store.EmergencyState
	calls int
}

func (r *isolationEmergencyRecorder) RecordCatalogueEvidence(_ context.Context, _ []store.CatalogueObservation, _ store.EmergencyEvidence) (store.EmergencyEpisode, error) {
	r.calls++
	return store.EmergencyEpisode{State: r.state}, nil
}

// isolationCatalogue builds a fresh, valid, clear catalogue so the official
// evidence path reaches EvaluateEvidence and would emit at debug.
func isolationCatalogue(kind offenergy.CatalogueKind, fetchedAt time.Time) offenergy.Catalogue {
	rows := []offenergy.QueueRow{{ID: 1, Name: kind.Label() + "-row", Enabled: false}}
	return offenergy.Catalogue{
		Kind:      kind,
		Valid:     true,
		Rows:      rows,
		Digest:    offenergy.CatalogueDigest(kind, rows),
		FetchedAt: fetchedAt,
	}
}

// TestDefaultLevelDiagnosticsQuiet proves the default info level suppresses
// every new diagnostic message. The round, the freshness read that transitions
// at debug, and the official evidence path all run for real while an existing
// info event still appears.
func TestDefaultLevelDiagnosticsQuiet(t *testing.T) {
	ctx := context.Background()
	var buf bytes.Buffer
	log, err := logging.New(&buf, "info")
	if err != nil {
		t.Fatalf("build info logger: %v", err)
	}

	// Startup observes prior selection and never reports a fabricated switch.
	official := newIsolationPipeline(t, config.ScheduleSourceOfficialMiyinvertor, log)
	if err := official.pipe.Evaluate(ctx); err != nil {
		t.Fatalf("startup evaluation: %v", err)
	}
	if got := len(diagnosticRecordsWithMessage(t, &buf, logging.MsgSourceSwitchCommitted)); got != 0 {
		t.Fatalf("startup committed switch records = %d, want 0", got)
	}

	// A real poll round persists snapshots; the read-time freshness verdict
	// would transition to stale at debug after the clock advances.
	poll := newIsolationPipeline(t, config.ScheduleSourceMiyinvertor, log)
	if err := poll.pipe.runPollRound(leasedTestContext(t, poll.db), RefreshScope{}); err != nil {
		t.Fatalf("poll round: %v", err)
	}
	snapshots, err := poll.pipe.loadSnapshots(ctx, "mykolaiv", "mykolaivoblenergo", "1.1")
	if err != nil {
		t.Fatalf("load snapshots: %v", err)
	}
	if len(snapshots) == 0 {
		t.Fatal("poll round persisted no snapshots; the freshness read never ran")
	}
	poll.now.Advance(16 * time.Minute)
	if _, err := poll.pipe.loadSnapshots(ctx, "mykolaiv", "mykolaivoblenergo", "1.1"); err != nil {
		t.Fatalf("expired load snapshots: %v", err)
	}

	// The official evidence path records durable evidence and would emit an
	// evidence change at debug.
	recorder := &isolationEmergencyRecorder{state: store.EmergencyClear}
	evidenceClock := clock.NewFakeClock(isolationEvidenceNow)
	evidencePoller := &miyinvertorPoller{
		clock:       evidenceClock,
		catalogues:  &isolationCatalogueStore{seen: map[catalogueObservationKey]time.Time{}},
		emergency:   recorder,
		thresholds:  ranok.Thresholds{FetchRecency: time.Hour, MaxPublicationAge: 24 * time.Hour},
		source:      offenergy.SourceID,
		diagnostics: newSourceDiagnostics(log, evidenceClock),
	}
	decision, err := evidencePoller.evaluateCatalogueEvidence(ctx,
		source.OperatorSelection{
			Source: isolationEvidenceSource{id: offenergy.SourceID},
			Role:   source.OperatorRolePrimary,
		},
		source.Region{ID: offenergy.Region, Name: "Mykolaiv", Enabled: true},
		source.OperatorFetch{Operator: offenergy.Operator},
		normalizedPayload{
			GAV:  isolationCatalogue(offenergy.CatalogueGAV, isolationEvidenceNow.Add(-time.Minute)),
			SGAV: isolationCatalogue(offenergy.CatalogueSGAV, isolationEvidenceNow.Add(-time.Minute)),
		},
		isolationEvidenceNow,
	)
	if err != nil {
		t.Fatalf("evaluate catalogue evidence: %v", err)
	}
	if _, err := evidencePoller.recordCatalogueEvidenceOnly(ctx, decision, true); err != nil {
		t.Fatalf("record catalogue evidence: %v", err)
	}
	if recorder.calls == 0 {
		t.Fatal("official evidence path recorded no evidence; it never ran")
	}

	for _, message := range []string{
		msgPollRound,
		msgOperatorOutcomeChanged,
		msgSelectionChanged,
		msgSelectionUnavailable,
		msgFreshnessChanged,
		msgEvidenceChanged,
	} {
		if records := diagnosticRecordsWithMessage(t, &buf, message); len(records) != 0 {
			t.Fatalf("info level emitted %q: %v", message, records)
		}
	}
	records := decodeDiagnosticRecords(t, &buf)
	if len(records) == 0 {
		t.Fatal("info level emitted no existing records at all")
	}
}
