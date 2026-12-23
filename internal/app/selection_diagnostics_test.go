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
	return OperatorPollRound{
		Results: []OperatorResult{{
			Region: "mykolaiv", Source: "miyinvertor", Operator: "mykolaivoblenergo",
			Role: source.OperatorRoleFallback,
			Snapshots: []model.Snapshot{miySnapshot("cancel-selection", "cancel-digest", now,
				miyInterval("cancel-interval", now.Add(-time.Minute), now.Add(time.Minute)))},
		}},
		Failures: []OperatorFailure{{
			Region: "mykolaiv", Source: "official", Operator: "mykolaivoblenergo",
			Role: source.OperatorRolePrimary, ErrorClass: "payload_incompatible",
		}},
	}
}

func seedOfficialMykolaiv(t *testing.T, f *pipelineFixture) {
	t.Helper()
	commitTestSelection(t, f.db, f.now.Now(), "mykolaiv", "mykolaivoblenergo", "official", "seed-official-mykolaiv")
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
	err := adoptTestSelectionsCtx(t, f, ctx, fallbackSelectionRound(f.now.Now()))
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
	if err := f.db.QueryRow(`SELECT epoch FROM operator_activation WHERE region_id='mykolaiv'`).Scan(&epochBefore); err != nil {
		t.Fatalf("read seeded epoch: %v", err)
	}
	if _, err := f.db.Exec(`CREATE TRIGGER selection_fail AFTER UPDATE OF source_id ON operator_activation
WHEN NEW.region_id = 'mykolaiv' BEGIN SELECT RAISE(ABORT, 'injected selection failure'); END`); err != nil {
		t.Fatalf("create failure trigger: %v", err)
	}

	resetBuffer(buf)
	err := adoptTestSelections(t, f, fallbackSelectionRound(f.now.Now()))
	if err == nil {
		t.Fatal("adoption succeeded despite the injected activation failure")
	}
	var durable string
	var epochAfter int64
	if err := f.db.QueryRow(`SELECT source_id, epoch FROM operator_activation WHERE region_id='mykolaiv'`).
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

	if err := adoptTestSelections(t, f, fallbackSelectionRound(f.now.Now())); err != nil {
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
	if err := adoptTestSelections(t, f, fallbackSelectionRound(f.now.Now())); err != nil {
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
	if _, err := f.db.Exec(`CREATE TRIGGER selection_fail AFTER INSERT ON operator_observation_publications
BEGIN SELECT RAISE(ABORT, 'injected activation failure'); END`); err != nil {
		t.Fatalf("create failure trigger: %v", err)
	}

	resetBuffer(buf)
	err := adoptTestSelections(t, f, fallbackSelectionRound(f.now.Now()))
	if err == nil {
		t.Fatal("observation commit succeeded despite the injected failure")
	}
	if !strings.Contains(err.Error(), "injected activation failure") {
		t.Fatalf("returned error changed: %v", err)
	}
	records := diagnosticRecordsWithMessage(t, buf, "selection_commit_unavailable")
	if len(records) != 1 {
		t.Fatalf("unavailability records = %d, want 1: %v", len(records), records)
	}
	record := records[0]
	for _, key := range []string{"region", "previous_source", "source", "role", "epoch"} {
		if _, ok := record[key]; ok {
			t.Fatalf("unavailability record carries %q: %v", key, record)
		}
	}
	if strings.Contains(buf.String(), "injected") {
		t.Fatalf("failed commit leaked raw error text: %s", buf.String())
	}
	if records := diagnosticRecordsWithMessage(t, buf, logging.MsgSourceSwitchCommitted); len(records) != 0 {
		t.Fatalf("failed commit emitted committed records: %v", records)
	}
}

// TestSameTargetActivationIsQuiet proves an already-current activation writes
// no operational switch record, so startup does not report a fabricated switch.
func TestSameTargetActivationIsQuiet(t *testing.T) {
	f, buf := newDiagnosticPipelineFixture(t, config.ScheduleSourceMiyinvertor, "debug")
	commitTestSelection(t, f.db, f.now.Now(), "mykolaiv", "mykolaivoblenergo", "miyinvertor", "seed-same-target")
	resetBuffer(buf)
	round := OperatorPollRound{Results: []OperatorResult{{
		Region: "mykolaiv", Source: "miyinvertor", Operator: "mykolaivoblenergo", Role: source.OperatorRoleFallback,
		Snapshots: []model.Snapshot{miySnapshot("seed-miyinvertor-mykolaiv-mykolaivoblenergo-1.1-2026-11-23", "same-target-digest", f.now.Now(),
			miyInterval("same-target-i", f.now.Now().Add(-time.Minute), f.now.Now().Add(time.Minute)))},
	}}}
	if err := adoptTestSelections(t, f, round); err != nil {
		t.Fatalf("re-adopt same source: %v", err)
	}
	if records := diagnosticRecordsWithMessage(t, buf, logging.MsgSourceSwitchCommitted); len(records) != 0 {
		t.Fatalf("same-target adoption emitted committed records: %v", records)
	}
	if records := diagnosticRecordsWithMessage(t, buf, logging.MsgSourceSwitchFailed); len(records) != 0 {
		t.Fatalf("same-target adoption emitted failure records: %v", records)
	}
}
