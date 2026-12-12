package app

import (
	"bytes"
	"context"
	"log/slog"
	"reflect"
	"testing"

	"energy-mk/internal/logging"
	"energy-mk/internal/schedule/model"
	"energy-mk/internal/source"
)

func newHealthTransitionFixture(t *testing.T) (*miyinvertorPoller, *bytes.Buffer, *fakeOperatorHealth) {
	t.Helper()
	var buf bytes.Buffer
	log, err := logging.New(&buf, "debug")
	if err != nil {
		t.Fatalf("build logger: %v", err)
	}
	health := &fakeOperatorHealth{byOp: map[model.OperatorID]model.SourceHealth{}}
	return &miyinvertorPoller{logger: log, health: health}, &buf, health
}

func healthState(verdict healthVerdict) model.SourceHealth {
	health := model.SourceHealth{
		Source: "official", Region: "mykolaiv", Operator: "mykolaivoblenergo",
		Role: string(source.OperatorRolePrimary),
	}
	switch verdict {
	case healthFailed:
		health.ConsecutiveFailures = 3
		health.ErrorClass = "source_unavailable"
	case healthSuspended:
		health.UnavailableReason = "suspended"
	case healthStale:
		health.Stale = true
	case healthIncompatible:
		health.Incompatible = true
	}
	return health
}

func healthTransitionSelection() source.OperatorSelection {
	return source.OperatorSelection{Role: source.OperatorRolePrimary}
}

// TestHealthTransitionEmitsOneRecordPerCommittedChange covers the committed
// usability transitions: a usable row that becomes failed, suspended, stale, or
// incompatible reports exactly one bounded record, and a recovery reports
// exactly one info record. The persisted health row is never rewritten by the
// logging boundary.
func TestHealthTransitionEmitsOneRecordPerCommittedChange(t *testing.T) {
	cases := []struct {
		name       string
		next       model.SourceHealth
		wantMsg    string
		wantLevel  slog.Level
		wantReason string
		wantClass  string
	}{
		{"usable to failed", healthState(healthFailed), logging.MsgHealthTransition, slog.LevelError, "source_unavailable", "source_unavailable"},
		{"usable to suspended", healthState(healthSuspended), logging.MsgHealthTransition, slog.LevelError, "suspended", ""},
		{"usable to stale", healthState(healthStale), logging.MsgHealthTransition, slog.LevelWarn, "stale", ""},
		{"usable to incompatible", healthState(healthIncompatible), logging.MsgHealthTransition, slog.LevelError, "incompatible", ""},
		{"failed to usable", healthState(healthUsable), logging.MsgHealthRecovered, slog.LevelInfo, "", ""},
		{"suspended to usable", healthState(healthUsable), logging.MsgHealthRecovered, slog.LevelInfo, "", ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			from := healthState(healthUsable)
			if tc.name == "failed to usable" {
				from = healthState(healthFailed)
			} else if tc.wantMsg == logging.MsgHealthRecovered {
				from = healthState(healthSuspended)
			}
			poller, buf, health := newHealthTransitionFixture(t)
			health.byOp[from.Operator] = from
			before, _ := health.get(from.Operator)

			poller.emitHealthTransition(context.Background(), from, tc.next, healthTransitionSelection())

			records := decodeDiagnosticRecords(t, buf)
			if len(records) != 1 {
				t.Fatalf("records = %d, want exactly 1: %v", len(records), records)
			}
			record := records[0]
			if record["msg"] != tc.wantMsg {
				t.Fatalf("msg = %v, want %q", record["msg"], tc.wantMsg)
			}
			if record["level"] != tc.wantLevel.String() {
				t.Fatalf("level = %v, want %s", record["level"], tc.wantLevel)
			}
			if record["component"] != logging.ComponentPoller || record["stage"] != "health" {
				t.Fatalf("component/stage = %v/%v", record["component"], record["stage"])
			}
			if record["source"] != "official" || record["region"] != "mykolaiv" ||
				record["operator"] != "mykolaivoblenergo" || record["role"] != "primary" {
				t.Fatalf("bounded attribution = %v", record)
			}
			reason, hasReason := record["reason"]
			if tc.wantReason == "" {
				if hasReason {
					t.Fatalf("recovery fabricated a reason: %v", record)
				}
			} else if reason != tc.wantReason {
				t.Fatalf("reason = %v, want %q", reason, tc.wantReason)
			}
			class, hasClass := record["error_class"]
			if tc.wantClass == "" {
				if hasClass {
					t.Fatalf("transition fabricated an error class: %v", record)
				}
			} else if class != tc.wantClass {
				t.Fatalf("error_class = %v, want %q", class, tc.wantClass)
			}
			for _, key := range []string{"error", "err", "body", "token", "url"} {
				if _, ok := record[key]; ok {
					t.Fatalf("record carries unbounded key %q: %v", key, record)
				}
			}
			after, _ := health.get(from.Operator)
			if !reflect.DeepEqual(before, after) {
				t.Fatalf("logging rewrote the persisted health row: before %+v after %+v", before, after)
			}
		})
	}
}

// TestHealthRepeatsAndUnchangedRefreshStayQuiet proves a repeated failure and
// an unchanged usable refresh write nothing, so a per-round failure is not
// duplicated and a healthy refresh is not reported as a transition.
func TestHealthRepeatsAndUnchangedRefreshStayQuiet(t *testing.T) {
	poller, buf, health := newHealthTransitionFixture(t)
	ctx := context.Background()
	selection := healthTransitionSelection()
	usable := healthState(healthUsable)
	failed := healthState(healthFailed)
	health.byOp[usable.Operator] = usable
	before, _ := health.get(usable.Operator)

	poller.emitHealthTransition(ctx, usable, failed, selection)
	if records := decodeDiagnosticRecords(t, buf); len(records) != 1 {
		t.Fatalf("first committed failure records = %d, want 1: %v", len(records), records)
	}

	resetBuffer(buf)
	poller.emitHealthTransition(ctx, failed, failed, selection)
	if buf.Len() != 0 {
		t.Fatalf("repeated failure emitted: %s", buf.String())
	}

	poller.emitHealthTransition(ctx, failed, usable, selection)
	records := decodeDiagnosticRecords(t, buf)
	if len(records) != 1 || records[0]["msg"] != logging.MsgHealthRecovered {
		t.Fatalf("recovery records = %v, want one %q", records, logging.MsgHealthRecovered)
	}

	resetBuffer(buf)
	poller.emitHealthTransition(ctx, usable, usable, selection)
	if buf.Len() != 0 {
		t.Fatalf("unchanged usable refresh emitted: %s", buf.String())
	}

	poller.emitHealthTransition(ctx, failed, healthState(healthSuspended), selection)
	if buf.Len() != 0 {
		t.Fatalf("failure-to-suspension emitted: %s", buf.String())
	}

	after, _ := health.get(usable.Operator)
	if !reflect.DeepEqual(before, after) {
		t.Fatalf("logging rewrote the persisted health row: before %+v after %+v", before, after)
	}
}
