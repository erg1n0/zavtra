package app

import (
	"bytes"
	"context"
	"database/sql"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"

	"energy-mk/internal/alert"
	"energy-mk/internal/clock"
	"energy-mk/internal/config"
	"energy-mk/internal/delivery"
	"energy-mk/internal/logging"
	"energy-mk/internal/schedule/model"
	"energy-mk/internal/source"
	"energy-mk/internal/store"
)

// newDiagnosticPipelineFixture builds the real pipeline with a JSON debug
// logger so diagnostic emission is observable at the wiring boundary.
func newDiagnosticPipelineFixture(t *testing.T, scheduleSource, level string) (*pipelineFixture, *bytes.Buffer) {
	t.Helper()
	cfg := pipelineConfig(t)
	cfg.ScheduleSource = scheduleSource
	db := openTestDB(t, cfg)
	now := clock.NewFakeClock(time.Date(2026, 11, 23, 5, 20, 0, 0, time.UTC))
	seedDayBoundaryClearEmergency(t, db, now.Now())
	fake := &fakeTransport{t: t, pages: miyinvertorFixtures(t)}
	var buf bytes.Buffer
	log, err := logging.New(&buf, level)
	if err != nil {
		t.Fatalf("build logger: %v", err)
	}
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
	// This fixture models a fresh install: no prior authority or legacy
	// activation row exists until a real publication commits.
	return &pipelineFixture{t: t, db: db, now: now, fake: fake, pipe: pipe}, &buf
}

func diagnosticRecordsWithMessage(t *testing.T, buf *bytes.Buffer, message string) []map[string]any {
	t.Helper()
	var matched []map[string]any
	for _, record := range decodeDiagnosticRecords(t, buf) {
		if record["msg"] == message {
			matched = append(matched, record)
		}
	}
	return matched
}

func resetBuffer(buf *bytes.Buffer) { buf.Reset() }

// TestStartupObservesSelectionWithoutWritingActivation proves startup reads a
// prior selection but never switches or reports a fabricated cutover: a fresh
// store stays unknown until a real publication is committed.
func TestStartupObservesSelectionWithoutWritingActivation(t *testing.T) {
	f, buf := newDiagnosticPipelineFixture(t, config.ScheduleSourceOfficialMiyinvertor, "debug")
	if got := f.pipe.selectedSource("mykolaiv"); got != "" {
		t.Fatalf("fresh store selected source = %q, want unknown", got)
	}
	if err := f.pipe.Evaluate(context.Background()); err != nil {
		t.Fatalf("startup evaluation: %v", err)
	}
	if got := f.count(`SELECT COUNT(*) FROM operator_activation`); got != 0 {
		t.Fatalf("startup wrote %d operator activations, want none", got)
	}
	if got := f.count(`SELECT COUNT(*) FROM source_activation`); got != 0 {
		t.Fatalf("startup wrote %d source activations, want none", got)
	}
	if records := diagnosticRecordsWithMessage(t, buf, "schedule source selection changed"); len(records) != 0 {
		t.Fatalf("startup emitted selection records: %v", records)
	}
	if records := diagnosticRecordsWithMessage(t, buf, logging.MsgSourceSwitchCommitted); len(records) != 0 {
		t.Fatalf("startup emitted committed switch records: %v", records)
	}
}

// TestPollSelectionReportsCommittedFallbackAndRecovery proves the committed
// activation result, not an independent read, drives the fallback and primary
// selection reasons.
func TestPollSelectionReportsCommittedFallbackAndRecovery(t *testing.T) {
	f, buf := newDiagnosticPipelineFixture(t, config.ScheduleSourceOfficialMiyinvertor, "debug")

	seedOfficialMykolaiv(t, f)
	now := f.now.Now()

	resetBuffer(buf)
	fallback := OperatorPollRound{
		Results: []OperatorResult{{
			Region: "mykolaiv", Source: "miyinvertor", Operator: "mykolaivoblenergo",
			Role: source.OperatorRoleFallback,
			Snapshots: []model.Snapshot{miySnapshot("fallback-wiring", "fallback-digest", now,
				miyInterval("fallback-interval", now.Add(-time.Minute), now.Add(time.Minute)))},
		}},
		Failures: []OperatorFailure{{
			Region: "mykolaiv", Source: "official", Operator: "mykolaivoblenergo",
			Role: source.OperatorRolePrimary, ErrorClass: "payload_incompatible",
		}},
	}
	if err := adoptTestSelections(t, f, fallback); err != nil {
		t.Fatalf("adopt fallback: %v", err)
	}
	records := diagnosticRecordsWithMessage(t, buf, "schedule source selection changed")
	if len(records) != 1 {
		t.Fatalf("fallback selection records = %d, want 1: %v", len(records), records)
	}
	record := records[0]
	if record["previous_source"] != "official" || record["source"] != "miyinvertor" ||
		record["role"] != "fallback" || record["reason"] != "fallback_after_primary_failure" ||
		record["error_class"] != "payload_incompatible" {
		t.Fatalf("fallback selection record = %v", record)
	}

	resetBuffer(buf)
	primary := OperatorPollRound{Results: []OperatorResult{{
		Region: "mykolaiv", Source: "official", Operator: "mykolaivoblenergo",
		Role: source.OperatorRolePrimary,
		Snapshots: []model.Snapshot{{
			ID: "official-wiring", Source: "official", Region: "mykolaiv",
			Operator: "mykolaivoblenergo", Queue: "1.2", DateLabel: "2026-11-23",
			State: model.StateScheduled,
			Intervals: []model.Interval{{
				ID: "official-wiring-i", Queue: "1.2", DateLabel: "2026-11-23",
				Start: now.Add(-time.Minute), End: now.Add(time.Minute), Certainty: model.CertaintyDefinite,
			}},
			Provenance: model.Provenance{
				Source: "official", PayloadVersion: "test", Digest: "official-digest",
				FetchedAt: now, FirstObservedAt: now,
			},
		}},
	}}}
	if err := adoptTestSelections(t, f, primary); err != nil {
		t.Fatalf("adopt primary: %v", err)
	}
	records = diagnosticRecordsWithMessage(t, buf, "schedule source selection changed")
	if len(records) != 1 {
		t.Fatalf("primary selection records = %d, want 1: %v", len(records), records)
	}
	record = records[0]
	if record["previous_source"] != "miyinvertor" || record["source"] != "official" ||
		record["role"] != "primary" || record["reason"] != "primary_selected" {
		t.Fatalf("primary selection record = %v", record)
	}
	if _, ok := record["error_class"]; ok {
		t.Fatalf("primary recovery fabricated an error class: %v", record)
	}
}

// TestPollSelectionUnusableFallbackOmitsClass proves a fallback without a
// same-round classified primary failure uses the unusable reason and no class.
func TestPollSelectionUnusableFallbackOmitsClass(t *testing.T) {
	f, buf := newDiagnosticPipelineFixture(t, config.ScheduleSourceOfficialMiyinvertor, "debug")

	seedOfficialMykolaiv(t, f)
	now := f.now.Now()
	resetBuffer(buf)
	round := OperatorPollRound{Results: []OperatorResult{{
		Region: "mykolaiv", Source: "miyinvertor", Operator: "mykolaivoblenergo",
		Role: source.OperatorRoleFallback,
		Snapshots: []model.Snapshot{miySnapshot("fallback-unusable", "fallback-unusable-digest", now,
			miyInterval("fallback-unusable-interval", now.Add(-time.Minute), now.Add(time.Minute)))},
	}}}
	if err := adoptTestSelections(t, f, round); err != nil {
		t.Fatalf("adopt fallback: %v", err)
	}
	records := diagnosticRecordsWithMessage(t, buf, "schedule source selection changed")
	if len(records) != 1 {
		t.Fatalf("selection records = %d, want 1: %v", len(records), records)
	}
	if records[0]["reason"] != "fallback_after_primary_unusable" {
		t.Fatalf("reason = %v, want fallback_after_primary_unusable", records[0]["reason"])
	}
	if _, ok := records[0]["error_class"]; ok {
		t.Fatalf("unusable fallback fabricated an error class: %v", records[0])
	}
}

// TestSelectionDiagnosticsQuietAtInfo proves committed changes produce no
// selection diagnostic at info while the existing info event remains.
func TestSelectionDiagnosticsQuietAtInfo(t *testing.T) {
	f, buf := newDiagnosticPipelineFixture(t, config.ScheduleSourceOfficialMiyinvertor, "info")
	if err := f.pipe.Evaluate(context.Background()); err != nil {
		t.Fatalf("startup evaluation: %v", err)
	}
	if records := diagnosticRecordsWithMessage(t, buf, "schedule source selection changed"); len(records) != 0 {
		t.Fatalf("info level emitted selection records: %v", records)
	}
	if records := diagnosticRecordsWithMessage(t, buf, logging.MsgSourceSwitchCommitted); len(records) != 0 {
		t.Fatalf("startup emitted committed switch records: %v", records)
	}
	seedOfficialMykolaiv(t, f)
	resetBuffer(buf)
	if err := adoptTestSelections(t, f, fallbackSelectionRound(f.now.Now())); err != nil {
		t.Fatalf("adopt fallback: %v", err)
	}
	if info := diagnosticRecordsWithMessage(t, buf, logging.MsgSourceSwitchCommitted); len(info) != 1 {
		t.Fatalf("committed fallback records = %d, want 1", len(info))
	}
}

// TestPollRoundDiagnosticsTransitions proves the round summary repeats while
// per-operator outcomes emit only on change.
func TestPollRoundDiagnosticsTransitions(t *testing.T) {
	f, buf := newDiagnosticPipelineFixture(t, config.ScheduleSourceMiyinvertor, "debug")
	ctx := context.Background()
	if err := f.pipe.PollRound(ctx); err != nil {
		t.Fatalf("first poll round: %v", err)
	}
	summaries := len(diagnosticRecordsWithMessage(t, buf, "schedule poll round completed"))
	outcomes := len(diagnosticRecordsWithMessage(t, buf, "schedule operator outcome changed"))
	if summaries == 0 || outcomes == 0 {
		t.Fatalf("first round summaries=%d outcomes=%d, want both emitted", summaries, outcomes)
	}

	resetBuffer(buf)
	if err := f.pipe.PollRound(ctx); err != nil {
		t.Fatalf("second poll round: %v", err)
	}
	if got := len(diagnosticRecordsWithMessage(t, buf, "schedule poll round completed")); got == 0 {
		t.Fatal("unchanged round emitted no summary")
	}
	if got := len(diagnosticRecordsWithMessage(t, buf, "schedule operator outcome changed")); got != 0 {
		t.Fatalf("unchanged round emitted %d operator outcomes, want 0", got)
	}

	resetBuffer(buf)
	f.fake.mu.Lock()
	f.fake.pageStatus = http.StatusInternalServerError
	f.fake.mu.Unlock()
	if err := f.pipe.PollRound(ctx); err == nil {
		t.Fatal("failing round returned no error")
	}
	changed := diagnosticRecordsWithMessage(t, buf, "schedule operator outcome changed")
	if len(changed) == 0 {
		t.Fatal("changed failure class emitted no operator outcome")
	}
	seen := map[string]int{}
	for _, record := range changed {
		key := record["region"].(string) + "/" + record["operator"].(string)
		seen[key]++
	}
	for key, count := range seen {
		if count != 1 {
			t.Fatalf("operator %s emitted %d outcome records in one round, want 1", key, count)
		}
	}
}

// TestFreshnessDiagnosticsExpireOnceAndRecover proves direct snapshot reads
// stay quiet while the batch freshness gate emits one expiry per scope and
// reports recovery when a later poll restores usable evidence.
func TestFreshnessDiagnosticsExpireOnceAndRecover(t *testing.T) {
	f, buf := newDiagnosticPipelineFixture(t, config.ScheduleSourceMiyinvertor, "debug")
	ctx := context.Background()
	if err := f.pipe.PollRound(ctx); err != nil {
		t.Fatalf("poll round: %v", err)
	}
	load := func() {
		t.Helper()
		snapshots, err := f.pipe.loadSnapshots(ctx, "mykolaiv", "mykolaivoblenergo", "1.1")
		if err != nil {
			t.Fatalf("load snapshots: %v", err)
		}
		if len(snapshots) == 0 {
			t.Fatal("poll stored no mykolaiv snapshots")
		}
	}

	resetBuffer(buf)
	load()
	if got := len(diagnosticRecordsWithMessage(t, buf, "schedule freshness changed")); got != 0 {
		t.Fatalf("direct snapshot read emitted %d freshness records, want 0", got)
	}
	resetBuffer(buf)
	load()
	if got := len(diagnosticRecordsWithMessage(t, buf, "schedule freshness changed")); got != 0 {
		t.Fatalf("repeated direct snapshot read emitted %d freshness records, want 0", got)
	}

	hook, batchID := newDiagnosticBatchGate(t, f)
	prepare := func() delivery.BatchPrepare {
		t.Helper()
		var got delivery.BatchPrepare
		if err := store.WithTx(ctx, f.db, func(tx *sql.Tx) error {
			var err error
			got, err = hook.Prepare(ctx, tx, delivery.BatchRequest{BatchID: batchID, Now: f.now.Now()})
			return err
		}); err != nil {
			t.Fatalf("prepare batch gate: %v", err)
		}
		return got
	}

	resetBuffer(buf)
	if got := prepare(); got.Reason != "digest_no_net_changes" {
		t.Fatalf("fresh gate suppression = %+v, want digest_no_net_changes", got)
	}
	fresh := diagnosticRecordsWithMessage(t, buf, "schedule freshness changed")
	if len(fresh) != 1 {
		t.Fatalf("fresh gate records = %d, want 1: %v", len(fresh), fresh)
	}
	if usable, _ := fresh[0]["usable"].(bool); !usable {
		t.Fatalf("fresh gate record is unusable: %v", fresh[0])
	}
	resetBuffer(buf)
	prepare()
	if got := len(diagnosticRecordsWithMessage(t, buf, "schedule freshness changed")); got != 0 {
		t.Fatalf("unchanged gate emitted %d freshness records, want 0", got)
	}

	resetBuffer(buf)
	f.now.Advance(16 * time.Minute)
	prepare()
	expired := diagnosticRecordsWithMessage(t, buf, "schedule freshness changed")
	if len(expired) != 1 {
		t.Fatalf("expiry emitted %d freshness records, want 1: %v", len(expired), expired)
	}
	if usable, _ := expired[0]["usable"].(bool); usable {
		t.Fatalf("expiry record is usable: %v", expired[0])
	}
	if expired[0]["reason"] != "fetch_recency" {
		t.Fatalf("expiry reason = %v, want fetch_recency", expired[0]["reason"])
	}
	resetBuffer(buf)
	prepare()
	if got := len(diagnosticRecordsWithMessage(t, buf, "schedule freshness changed")); got != 0 {
		t.Fatalf("repeated stale gate emitted %d freshness records, want 0", got)
	}

	resetBuffer(buf)
	load()
	if got := len(diagnosticRecordsWithMessage(t, buf, "schedule freshness changed")); got != 0 {
		t.Fatalf("stale direct read emitted %d freshness records, want 0", got)
	}
	resetBuffer(buf)
	if err := f.pipe.PollRound(ctx); err != nil {
		t.Fatalf("recovery poll round: %v", err)
	}
	prepare()
	recovered := diagnosticRecordsWithMessage(t, buf, "schedule freshness changed")
	if len(recovered) != 1 {
		t.Fatalf("recovery emitted %d freshness records, want 1: %v", len(recovered), recovered)
	}
	if usable, _ := recovered[0]["usable"].(bool); !usable {
		t.Fatalf("recovery record is stale: %v", recovered[0])
	}
	resetBuffer(buf)
	load()
	if got := len(diagnosticRecordsWithMessage(t, buf, "schedule freshness changed")); got != 0 {
		t.Fatalf("recovered direct read emitted %d freshness records, want 0", got)
	}
}

// newDiagnosticBatchGate seeds one reserved generation over the polled
// authority scope so the real pre-send hook owns freshness transition emission.
func newDiagnosticBatchGate(t *testing.T, f *pipelineFixture) (*batchHook, int64) {
	t.Helper()
	ctx := context.Background()
	authority, err := store.ReadOperatorAuthority(ctx, f.db, "mykolaiv", "mykolaivoblenergo")
	if err != nil {
		t.Fatalf("read polled authority: %v", err)
	}
	if authority.Activation == nil || authority.Observation == nil {
		t.Fatalf("polled authority is unavailable: %+v", authority)
	}
	sourceID := authority.Activation.SourceID
	const dateLabel = "2026-11-23"
	var publication *store.OperatorPublication
	for i := range authority.Observation.Publications {
		pub := &authority.Observation.Publications[i]
		if pub.Source == sourceID && pub.Region == "mykolaiv" && pub.Operator == "mykolaivoblenergo" &&
			pub.Queue == "1.1" && pub.DateLabel == dateLabel {
			publication = pub
			break
		}
	}
	if publication == nil {
		t.Fatalf("polled authority has no mykolaiv 1.1 publication: %+v", authority.Observation.Publications)
	}
	stamp := formatTime(f.now.Now())
	exec := func(query string, args ...any) sql.Result {
		t.Helper()
		result, err := f.db.ExecContext(ctx, query, args...)
		if err != nil {
			t.Fatalf("seed diagnostic gate %q: %v", query, err)
		}
		return result
	}
	exec(`INSERT INTO users(id,chat_id,created_at,updated_at) VALUES (9001,9001,?,?)`, stamp, stamp)
	exec(`INSERT INTO profiles(id,user_id,region_id,operator_id,queue_key,alert_change,alert_cancel,created_at,updated_at)
VALUES ('diagnostic-gate',9001,'mykolaiv','mykolaivoblenergo','1.1',1,1,?,?)`, stamp, stamp)
	exec(`INSERT INTO scope_watermarks(profile_id,source,region,operator,queue,date_label,
 journal_seq,windows_json,baseline_seq,updated_at)
VALUES ('diagnostic-gate',?,'mykolaiv','mykolaivoblenergo','1.1',?,?,?,?,?)`,
		sourceID, dateLabel, publication.JournalSeq, publication.IntervalsJSON, publication.JournalSeq, stamp)
	result := exec(`INSERT INTO change_batches(profile_id,region,operator,queue,date_label,source,state,
 baseline_seq,baseline_windows,first_edit_at,deadline)
VALUES ('diagnostic-gate','mykolaiv','mykolaivoblenergo','1.1',?,?,'reserved',?,?,?,?)`,
		dateLabel, sourceID, publication.JournalSeq, publication.IntervalsJSON, stamp, stamp)
	batchID, err := result.LastInsertId()
	if err != nil {
		t.Fatalf("diagnostic batch id: %v", err)
	}
	exec(`INSERT INTO batch_events(profile_id,region,operator,queue,date_label,event_key,
 observed_at,source_revision,kind,old_window,new_window,route)
VALUES ('diagnostic-gate','mykolaiv','mykolaivoblenergo','1.1',?,'diagnostic-event',?,?,'added',NULL,NULL,'queued')`,
		dateLabel, stamp, publication.JournalSeq)
	return &batchHook{
		db: f.db, clock: f.now, config: alert.Config{},
		thresholds: f.pipe.thresholds, diagnostics: f.pipe.diagnostics,
	}, batchID
}

// TestDebugLogLevelEmitsDiagnosticsAndOperationalRecords proves that with
// ENERGYMK_LOG_LEVEL=debug the existing source transition diagnostics and the
// operational records are both written for one committed switch, and that the
// operational transition is not duplicated.
func TestDebugLogLevelEmitsDiagnosticsAndOperationalRecords(t *testing.T) {
	t.Setenv(config.EnvLogLevel, "debug")
	cfg, err := config.LoadFrom(func(key string) (string, bool) {
		switch key {
		case config.EnvDBPath:
			return filepath.Join(t.TempDir(), "pipeline.db"), true
		case config.EnvScheduleSource:
			return config.ScheduleSourceOfficialMiyinvertor, true
		case config.EnvAdminTransport:
			return "loopback", true
		case config.EnvTelegramBotToken:
			return "123:test-token", true
		case config.EnvSessionKey:
			return "test-session-key-with-sufficient-entropy", true
		case config.EnvTOTPEncryptionKey:
			return "test-totp-encryption-key-32-bytes", true
		}
		return os.LookupEnv(key)
	})
	if err != nil {
		t.Fatalf("load config from debug environment: %v", err)
	}
	if cfg.LogLevel != "debug" {
		t.Fatalf("LogLevel = %q, want debug", cfg.LogLevel)
	}

	f, buf := newDiagnosticPipelineFixture(t, config.ScheduleSourceOfficialMiyinvertor, cfg.LogLevel)
	seedOfficialMykolaiv(t, f)
	resetBuffer(buf)
	if err := adoptTestSelections(t, f, fallbackSelectionRound(f.now.Now())); err != nil {
		t.Fatalf("adopt fallback: %v", err)
	}

	diagnostics := diagnosticRecordsWithMessage(t, buf, "schedule source selection changed")
	if len(diagnostics) != 1 || diagnostics[0]["level"] != "DEBUG" {
		t.Fatalf("debug selection diagnostics = %v, want one DEBUG record", diagnostics)
	}
	committed := diagnosticRecordsWithMessage(t, buf, logging.MsgSourceSwitchCommitted)
	if len(committed) != 1 || committed[0]["level"] != "INFO" {
		t.Fatalf("operational committed records = %v, want one INFO record", committed)
	}

	counts := make(map[string]int)
	for _, record := range decodeDiagnosticRecords(t, buf) {
		message, _ := record["msg"].(string)
		counts[message]++
	}
	for _, message := range []string{
		logging.MsgSourceSwitchCommitted,
		logging.MsgSourceSwitchFailed,
		logging.MsgContentChanged,
		logging.MsgHealthTransition,
		logging.MsgHealthRecovered,
		logging.MsgSourceOperatorFailed,
	} {
		if counts[message] > 1 {
			t.Fatalf("operational message %q duplicated: %d", message, counts[message])
		}
	}
	if counts[logging.MsgSourceSwitchCommitted] != 1 {
		t.Fatalf("committed switch count = %d, want 1: %v", counts[logging.MsgSourceSwitchCommitted], counts)
	}
}
