package app

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"energy-mk/internal/config"
	"energy-mk/internal/logging"
	"energy-mk/internal/schedule/model"
	"energy-mk/internal/source"
)

// fallbackSelectionRound builds one usable miyinvertor fallback result for
// mykolaiv, a genuine selection change whenever the region is on official.
func fallbackSelectionRound(now time.Time) OperatorPollRound {
	return OperatorPollRound{Results: []OperatorResult{{
		Region: "mykolaiv", Source: "miyinvertor", Operator: "mykolaivoblenergo",
		Role: source.OperatorRoleFallback,
		Snapshots: []model.Snapshot{miySnapshot("cancel-selection", "cancel-digest", now,
			miyInterval("cancel-interval", now.Add(-time.Minute), now.Add(time.Minute)))},
	}}}
}

func seedOfficialMykolaiv(t *testing.T, f *pipelineFixture) {
	t.Helper()
	if err := f.pipe.ensureActivation(context.Background()); err != nil {
		t.Fatalf("ensure activation: %v", err)
	}
	if got := f.pipe.selectedSource("mykolaiv"); got != "official" {
		t.Fatalf("seeded mykolaiv source = %q, want official", got)
	}
}

// TestPollSelectionCancellationEmitsNothing proves a cancelled activation
// writes neither a selection change nor the class-only unavailability record,
// even though the requested source differs from the durable one.
func TestPollSelectionCancellationEmitsNothing(t *testing.T) {
	f, buf := newDiagnosticPipelineFixture(t, config.ScheduleSourceOfficialMiyinvertor, "debug")
	seedOfficialMykolaiv(t, f)

	resetBuffer(buf)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	err := f.pipe.adoptPollSelections(ctx, fallbackSelectionRound(f.now.Now()))
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled adoption error = %v, want context.Canceled", err)
	}
	if records := diagnosticRecordsWithMessage(t, buf, "schedule source selection changed"); len(records) != 0 {
		t.Fatalf("cancelled adoption emitted selection records: %v", records)
	}
	if records := diagnosticRecordsWithMessage(t, buf, "selection_commit_unavailable"); len(records) != 0 {
		t.Fatalf("cancelled adoption emitted unavailability records: %v", records)
	}
	if got := f.pipe.selectedSource("mykolaiv"); got != "official" {
		t.Fatalf("durable source after cancellation = %q, want official", got)
	}
}

// TestPollSelectionCommitFailureIsClassOnly proves a failure after the
// activation write leaves the durable selection unchanged, reports no
// committed transition, and emits at most one class-only unavailability
// record with no region, source, role, or epoch attribution.
func TestPollSelectionCommitFailureIsClassOnly(t *testing.T) {
	f, buf := newDiagnosticPipelineFixture(t, config.ScheduleSourceOfficialMiyinvertor, "debug")
	seedOfficialMykolaiv(t, f)
	var epochBefore int64
	if err := f.db.QueryRow(`SELECT epoch FROM source_activation WHERE region_id='mykolaiv'`).Scan(&epochBefore); err != nil {
		t.Fatalf("read seeded epoch: %v", err)
	}
	if _, err := f.db.Exec(`CREATE TRIGGER selection_fail AFTER UPDATE ON source_activation
WHEN NEW.region_id = 'mykolaiv' BEGIN SELECT RAISE(ABORT, 'injected selection failure'); END`); err != nil {
		t.Fatalf("create failure trigger: %v", err)
	}

	resetBuffer(buf)
	err := f.pipe.adoptPollSelections(context.Background(), fallbackSelectionRound(f.now.Now()))
	if err == nil {
		t.Fatal("adoption succeeded despite the injected activation failure")
	}
	var durable string
	var epochAfter int64
	if err := f.db.QueryRow(`SELECT source_id, epoch FROM source_activation WHERE region_id='mykolaiv'`).
		Scan(&durable, &epochAfter); err != nil {
		t.Fatalf("read durable activation: %v", err)
	}
	if durable != "official" || epochAfter != epochBefore {
		t.Fatalf("durable activation after failed commit = %s@%d, want official@%d",
			durable, epochAfter, epochBefore)
	}
	if got := f.pipe.selectedSource("mykolaiv"); got != "official" {
		t.Fatalf("selected source after failed commit = %q, want official", got)
	}
	if records := diagnosticRecordsWithMessage(t, buf, "schedule source selection changed"); len(records) != 0 {
		t.Fatalf("failed commit emitted selection records: %v", records)
	}
	records := diagnosticRecordsWithMessage(t, buf, "selection_commit_unavailable")
	if len(records) > 1 {
		t.Fatalf("unavailability records = %d, want at most 1: %v", len(records), records)
	}
	if len(records) == 1 {
		record := records[0]
		if record["error_class"] == "" || record["error_class"] == nil {
			t.Fatalf("unavailability record has no error class: %v", record)
		}
		for _, key := range []string{"region", "previous_source", "source", "role", "epoch"} {
			if _, ok := record[key]; ok {
				t.Fatalf("unavailability record carries %q: %v", key, record)
			}
		}
	}
}

// TestPollSelectionCommittedSwitchEmitsOneInfoRecord proves a committed
// fallback switch writes exactly one operational info record with the
// committed attribution while keeping the existing debug transition
// diagnostic, and never reports the successful fallback as an error.
func TestPollSelectionCommittedSwitchEmitsOneInfoRecord(t *testing.T) {
	f, buf := newDiagnosticPipelineFixture(t, config.ScheduleSourceOfficialMiyinvertor, "debug")
	seedOfficialMykolaiv(t, f)
	resetBuffer(buf)

	if err := f.pipe.adoptPollSelections(context.Background(), fallbackSelectionRound(f.now.Now())); err != nil {
		t.Fatalf("adopt fallback: %v", err)
	}
	if records := diagnosticRecordsWithMessage(t, buf, "schedule source selection changed"); len(records) != 1 {
		t.Fatalf("selection diagnostics = %d, want 1: %v", len(records), records)
	}
	records := diagnosticRecordsWithMessage(t, buf, logging.MsgSourceSwitchCommitted)
	if len(records) != 1 {
		t.Fatalf("committed switch records = %d, want 1: %v", len(records), records)
	}
	record := records[0]
	if record["level"] != "INFO" {
		t.Fatalf("committed switch level = %v, want INFO", record["level"])
	}
	if record["component"] != "pipeline" || record["stage"] != "select" {
		t.Fatalf("committed switch component/stage = %v/%v", record["component"], record["stage"])
	}
	if record["region"] != "mykolaiv" || record["previous_source"] != "official" ||
		record["source"] != "miyinvertor" || record["role"] != "fallback" ||
		record["reason"] != "fallback_after_primary_failure" {
		t.Fatalf("committed switch attribution = %v", record)
	}
	if _, ok := record["epoch"]; !ok {
		t.Fatalf("committed switch omitted epoch: %v", record)
	}
	if records := diagnosticRecordsWithMessage(t, buf, logging.MsgSourceSwitchFailed); len(records) != 0 {
		t.Fatalf("successful fallback emitted error records: %v", records)
	}

	resetBuffer(buf)
	if err := f.pipe.adoptPollSelections(context.Background(), fallbackSelectionRound(f.now.Now())); err != nil {
		t.Fatalf("re-adopt same fallback: %v", err)
	}
	if records := diagnosticRecordsWithMessage(t, buf, logging.MsgSourceSwitchCommitted); len(records) != 0 {
		t.Fatalf("same-target selection emitted records: %v", records)
	}
}

// TestActivationFailureEmitsOneBoundedError proves a failed activation writes
// exactly one bounded error record, leaves the returned error unchanged, and
// never repeats the raw failure text in the log.
func TestActivationFailureEmitsOneBoundedError(t *testing.T) {
	f, buf := newDiagnosticPipelineFixture(t, config.ScheduleSourceOfficialMiyinvertor, "debug")
	if _, err := f.db.Exec(`CREATE TRIGGER selection_fail AFTER INSERT ON source_activation
WHEN NEW.region_id = 'mykolaiv' BEGIN SELECT RAISE(ABORT, 'injected activation failure'); END`); err != nil {
		t.Fatalf("create failure trigger: %v", err)
	}

	resetBuffer(buf)
	err := f.pipe.ensureActivation(context.Background())
	if err == nil {
		t.Fatal("activation succeeded despite the injected failure")
	}
	if !strings.Contains(err.Error(), "injected activation failure") ||
		!strings.Contains(err.Error(), "activate schedule source") {
		t.Fatalf("returned error changed: %v", err)
	}
	if f.pipe.activated {
		t.Fatal("failed activation latched the pipeline as activated")
	}
	records := diagnosticRecordsWithMessage(t, buf, logging.MsgSourceSwitchFailed)
	if len(records) != 1 {
		t.Fatalf("failed switch records = %d, want 1: %v", len(records), records)
	}
	record := records[0]
	if record["level"] != "ERROR" {
		t.Fatalf("failed switch level = %v, want ERROR", record["level"])
	}
	if record["component"] != "pipeline" || record["stage"] != "activate" ||
		record["operation"] != "switch" || record["reason"] != "source_switch" {
		t.Fatalf("failed switch attribution = %v", record)
	}
	class, ok := record["error_class"].(string)
	if !ok || class == "" || len(class) > 40 || strings.ContainsAny(class, " \t\n") {
		t.Fatalf("failed switch error_class is not bounded: %v", record["error_class"])
	}
	if _, ok := record["region"]; ok {
		t.Fatalf("failed startup switch fabricated a region: %v", record)
	}
	if strings.Contains(buf.String(), "injected") {
		t.Fatalf("failed switch leaked raw error text: %s", buf.String())
	}
	if records := diagnosticRecordsWithMessage(t, buf, logging.MsgSourceSwitchCommitted); len(records) != 0 {
		t.Fatalf("failed activation emitted committed records: %v", records)
	}
}

// TestSameTargetActivationIsQuiet proves an already-current activation writes
// no operational switch record, so startup does not report a fabricated switch.
func TestSameTargetActivationIsQuiet(t *testing.T) {
	f, buf := newDiagnosticPipelineFixture(t, config.ScheduleSourceMiyinvertor, "debug")
	resetBuffer(buf)
	if err := f.pipe.ensureActivation(context.Background()); err != nil {
		t.Fatalf("ensure activation: %v", err)
	}
	if records := diagnosticRecordsWithMessage(t, buf, logging.MsgSourceSwitchCommitted); len(records) != 0 {
		t.Fatalf("same-target activation emitted committed records: %v", records)
	}
	if records := diagnosticRecordsWithMessage(t, buf, logging.MsgSourceSwitchFailed); len(records) != 0 {
		t.Fatalf("same-target activation emitted failure records: %v", records)
	}
}
