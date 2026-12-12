package app

import (
	"bytes"
	"context"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"

	"energy-mk/internal/clock"
	"energy-mk/internal/config"
	"energy-mk/internal/logging"
	"energy-mk/internal/schedule/model"
	"energy-mk/internal/source"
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
	seedPipelineReference(t, db)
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

// TestStartupActivationReportsCommittedSelection proves ensureActivation emits
// exactly the committed primary change and keeps the existing info event.
func TestStartupActivationReportsCommittedSelection(t *testing.T) {
	f, buf := newDiagnosticPipelineFixture(t, config.ScheduleSourceOfficialMiyinvertor, "debug")
	if err := f.pipe.ensureActivation(context.Background()); err != nil {
		t.Fatalf("ensure activation: %v", err)
	}
	records := diagnosticRecordsWithMessage(t, buf, "schedule source selection changed")
	if len(records) != 1 {
		t.Fatalf("selection records = %d, want 1: %v", len(records), records)
	}
	record := records[0]
	if record["region"] != "mykolaiv" || record["previous_source"] != "miyinvertor" ||
		record["source"] != "official" || record["role"] != "primary" ||
		record["reason"] != "startup_primary_activation" {
		t.Fatalf("startup selection record = %v", record)
	}
	if _, ok := record["error_class"]; ok {
		t.Fatalf("startup selection fabricated an error class: %v", record)
	}
	if info := diagnosticRecordsWithMessage(t, buf, logging.MsgSourceSwitchCommitted); len(info) != 1 {
		t.Fatalf("schedule source activated info records = %d, want 1", len(info))
	}

	resetBuffer(buf)
	f.pipe.activated = false
	if err := f.pipe.ensureActivation(context.Background()); err != nil {
		t.Fatalf("repeat ensure activation: %v", err)
	}
	if records := diagnosticRecordsWithMessage(t, buf, "schedule source selection changed"); len(records) != 0 {
		t.Fatalf("unchanged startup emitted selection records: %v", records)
	}
}

// TestPollSelectionReportsCommittedFallbackAndRecovery proves the committed
// activation result, not an independent read, drives the fallback and primary
// selection reasons.
func TestPollSelectionReportsCommittedFallbackAndRecovery(t *testing.T) {
	f, buf := newDiagnosticPipelineFixture(t, config.ScheduleSourceOfficialMiyinvertor, "debug")
	ctx := context.Background()
	if err := f.pipe.ensureActivation(ctx); err != nil {
		t.Fatalf("ensure activation: %v", err)
	}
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
	if err := f.pipe.adoptPollSelections(ctx, fallback); err != nil {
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
			Operator: "mykolaivoblenergo", Queue: "1.1", DateLabel: "2026-11-23",
			State: model.StateScheduled,
			Provenance: model.Provenance{
				Source: "official", Digest: "official-digest", FetchedAt: now, FirstObservedAt: now,
			},
		}},
	}}}
	if err := f.pipe.adoptPollSelections(ctx, primary); err != nil {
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
	ctx := context.Background()
	if err := f.pipe.ensureActivation(ctx); err != nil {
		t.Fatalf("ensure activation: %v", err)
	}
	now := f.now.Now()
	resetBuffer(buf)
	round := OperatorPollRound{Results: []OperatorResult{{
		Region: "mykolaiv", Source: "miyinvertor", Operator: "mykolaivoblenergo",
		Role: source.OperatorRoleFallback,
		Snapshots: []model.Snapshot{miySnapshot("fallback-unusable", "fallback-unusable-digest", now,
			miyInterval("fallback-unusable-interval", now.Add(-time.Minute), now.Add(time.Minute)))},
	}}}
	if err := f.pipe.adoptPollSelections(ctx, round); err != nil {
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
	if err := f.pipe.ensureActivation(context.Background()); err != nil {
		t.Fatalf("ensure activation: %v", err)
	}
	if records := diagnosticRecordsWithMessage(t, buf, "schedule source selection changed"); len(records) != 0 {
		t.Fatalf("info level emitted selection records: %v", records)
	}
	if info := diagnosticRecordsWithMessage(t, buf, logging.MsgSourceSwitchCommitted); len(info) != 1 {
		t.Fatalf("info schedule source activated records = %d, want 1", len(info))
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

// TestFreshnessDiagnosticsExpireOnceAndRecover proves read-time freshness emits
// one expiry per scope, stays quiet on repeated reads, and reports recovery.
func TestFreshnessDiagnosticsExpireOnceAndRecover(t *testing.T) {
	f, buf := newDiagnosticPipelineFixture(t, config.ScheduleSourceMiyinvertor, "debug")
	ctx := context.Background()
	if err := f.pipe.PollRound(ctx); err != nil {
		t.Fatalf("poll round: %v", err)
	}
	load := func() {
		t.Helper()
		if _, err := f.pipe.loadSnapshots(ctx, "mykolaiv", "mykolaivoblenergo", "1.1"); err != nil {
			t.Fatalf("load snapshots: %v", err)
		}
	}
	load()
	first := len(diagnosticRecordsWithMessage(t, buf, "schedule freshness changed"))
	if first == 0 {
		t.Fatal("first freshness read emitted no records")
	}
	resetBuffer(buf)
	load()
	if got := len(diagnosticRecordsWithMessage(t, buf, "schedule freshness changed")); got != 0 {
		t.Fatalf("repeated read emitted %d freshness records, want 0", got)
	}

	resetBuffer(buf)
	f.now.Advance(16 * time.Minute)
	load()
	expired := diagnosticRecordsWithMessage(t, buf, "schedule freshness changed")
	if len(expired) == 0 {
		t.Fatal("expiry emitted no freshness record")
	}
	for _, record := range expired {
		if usable, _ := record["usable"].(bool); usable {
			t.Fatalf("expiry record is usable: %v", record)
		}
		if record["reason"] != "fetch_recency" {
			t.Fatalf("expiry reason = %v, want fetch_recency", record["reason"])
		}
	}

	resetBuffer(buf)
	if err := f.pipe.PollRound(ctx); err != nil {
		t.Fatalf("recovery poll round: %v", err)
	}
	load()
	recovered := diagnosticRecordsWithMessage(t, buf, "schedule freshness changed")
	if len(recovered) == 0 {
		t.Fatal("recovery emitted no freshness record")
	}
	for _, record := range recovered {
		if usable, _ := record["usable"].(bool); !usable {
			t.Fatalf("recovery record is stale: %v", record)
		}
	}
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
	if err := f.pipe.adoptPollSelections(context.Background(), fallbackSelectionRound(f.now.Now())); err != nil {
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
