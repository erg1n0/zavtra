package ranok_test

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"energy-mk/internal/apperr"
	"energy-mk/internal/schedule/model"
	"energy-mk/internal/source"
	"energy-mk/internal/source/ranok"
)

func parserFixture(t *testing.T, name string) []byte {
	t.Helper()
	body, err := os.ReadFile(filepath.Join("..", "testdata", "parser", name+".html"))
	if err != nil {
		t.Fatalf("read parser fixture %s: %v", name, err)
	}
	return body
}

func TestParseReadsTheRecordedMykolaivStructure(t *testing.T) {
	publication, err := ranok.Parse(parserFixture(t, "mykolaiv-scheduled"))
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	if publication.StructureVersion != source.PayloadStructureVersion {
		t.Fatalf("structure version = %q, want %q", publication.StructureVersion, source.PayloadStructureVersion)
	}
	if got := len(publication.Operators); got != 1 {
		t.Fatalf("operators = %d, want 1", got)
	}

	operator := publication.Operators[0]
	if operator.Name != "Миколаївобленерго" {
		t.Fatalf("operator name = %q, want Миколаївобленерго", operator.Name)
	}
	if operator.ID != 1 || operator.Status != "ok" {
		t.Fatalf("operator id/status = %d/%q, want 1/ok", operator.ID, operator.Status)
	}
	if got := len(operator.Queues); got != 12 {
		t.Fatalf("declared queues = %d, want 12", got)
	}
	if !operator.HasDataAsOf || !operator.DataAsOf.Equal(time.Date(2026, 11, 17, 8, 5, 0, 0, time.UTC)) {
		t.Fatalf("dataAsOf = %s (set %v), want 2026-11-17T08:05:00Z", operator.DataAsOf, operator.HasDataAsOf)
	}
	schedule, ok := operator.Schedules["1.1"]
	if !ok || schedule.Today == nil || schedule.Tomorrow == nil {
		t.Fatalf("queue 1.1 schedule = %+v, want both days published", schedule)
	}

	today := schedule.Today
	if today.Label != "2026-11-17" {
		t.Fatalf("today label = %q, want the literal 2026-11-17", today.Label)
	}
	if !today.OffsetMismatch {
		t.Fatal("the recorded +03:00 November label must be flagged as an offset mismatch")
	}
	if today.Status != ranok.StatusScheduleApplies {
		t.Fatalf("today status = %q, want ScheduleApplies", today.Status)
	}
	if got := len(today.Slots); got != 2 {
		t.Fatalf("today slots for queue 1.1 = %d, want 2", got)
	}
	if got := today.Slots[1]; got.ExternalQueue != "1.1" || got.StartMinutes != 360 || got.EndMinutes != 420 || got.Certainty != model.CertaintyPossible {
		t.Fatalf("recorded maybe:true slot = %+v, want inherited queue 1.1 360-420 possible", got)
	}
	if got := today.Slots[0]; got.ExternalQueue != "1.1" || got.Certainty != model.CertaintyDefinite {
		t.Fatalf("slot without maybe = %+v, want inherited queue 1.1 definite", got)
	}

	tomorrow := schedule.Tomorrow
	if tomorrow.Label != "2026-11-18" || tomorrow.Status != ranok.StatusNoOutages || len(tomorrow.Slots) != 0 {
		t.Fatalf("tomorrow = %+v, want a literal 2026-11-18 NoOutages day", tomorrow)
	}
	if !tomorrow.OffsetMismatch {
		t.Fatal("tomorrow's embedded +03:00 November offset must be flagged")
	}
}

func TestParseReadsTwoOperatorsWithMatchingOffsets(t *testing.T) {
	publication, err := ranok.Parse(parserFixture(t, "dnipro-two-operators"))
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	if got := len(publication.Operators); got != 2 {
		t.Fatalf("operators = %d, want 2", got)
	}
	if publication.Operators[0].Name != "ДнЕМ (ДТЕК)" || publication.Operators[1].Name != "ЦЕК" {
		t.Fatalf("operator names = %q, %q, want ДнЕМ (ДТЕК) and ЦЕК", publication.Operators[0].Name, publication.Operators[1].Name)
	}
	if publication.Operators[0].Schedules["1.1"].Today.Status != ranok.StatusScheduleApplies {
		t.Fatalf("ДнЕМ today status = %q, want ScheduleApplies", publication.Operators[0].Schedules["1.1"].Today.Status)
	}
	if publication.Operators[1].Schedules["1.1"].Today.Status != ranok.StatusNoOutages {
		t.Fatalf("ЦЕК today status = %q, want NoOutages", publication.Operators[1].Schedules["1.1"].Today.Status)
	}
	for _, operator := range publication.Operators {
		schedule := operator.Schedules["1.1"]
		if schedule.Today == nil || schedule.Tomorrow == nil {
			t.Fatalf("operator %q queue 1.1 must carry today and tomorrow", operator.Name)
		}
		if schedule.Today.OffsetMismatch || schedule.Tomorrow.OffsetMismatch {
			t.Fatalf("operator %q +02:00 labels match Europe/Kyiv on these dates", operator.Name)
		}
		if schedule.Tomorrow.Status != ranok.StatusWaitingForSchedule {
			t.Fatalf("operator %q tomorrow status = %q, want WaitingForSchedule", operator.Name, schedule.Tomorrow.Status)
		}
	}
}

func TestParseReadsTransitionAndCrossingFixtures(t *testing.T) {
	tests := map[string]struct {
		fixture   string
		label     string
		wantSlots [][2]int
	}{
		"midnight crossing":      {fixture: "midnight-crossing", label: "2026-11-17", wantSlots: [][2]int{{1380, 60}}},
		"dst spring forward day": {fixture: "dst-spring-forward", label: "2026-03-29", wantSlots: [][2]int{{60, 90}, {270, 300}}},
		"dst fall back day":      {fixture: "dst-fall-back", label: "2026-10-25", wantSlots: [][2]int{{30, 60}, {90, 120}}},
	}
	for name, test := range tests {
		t.Run(name, func(t *testing.T) {
			publication, err := ranok.Parse(parserFixture(t, test.fixture))
			if err != nil {
				t.Fatalf("parse: %v", err)
			}
			today := publication.Operators[0].Schedules["1.1"].Today
			if today.Label != test.label {
				t.Fatalf("label = %q, want %q", today.Label, test.label)
			}
			if today.OffsetMismatch {
				t.Fatalf("fixture %s carries the Europe/Kyiv offset in effect at its timestamp", test.fixture)
			}
			if len(today.Slots) != len(test.wantSlots) {
				t.Fatalf("slots = %d, want %d", len(today.Slots), len(test.wantSlots))
			}
			for index, want := range test.wantSlots {
				if got := today.Slots[index]; got.StartMinutes != want[0] || got.EndMinutes != want[1] {
					t.Fatalf("slot %d = %d-%d, want %d-%d", index, got.StartMinutes, got.EndMinutes, want[0], want[1])
				}
			}
		})
	}
}

func TestParseDistinguishesAbsentPublicationTimeAndAbsentDays(t *testing.T) {
	publication, err := ranok.Parse(parserFixture(t, "no-publication-time"))
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	operator := publication.Operators[0]
	if operator.HasDataAsOf {
		t.Fatal("a payload without dataAsOf must report the publication time as unavailable")
	}
	if !operator.DataAsOf.IsZero() {
		t.Fatalf("dataAsOf = %s, want the zero instant when unavailable", operator.DataAsOf)
	}

	absent, err := ranok.Parse(parserFixture(t, "tomorrow-absent"))
	if err != nil {
		t.Fatalf("parse absent tomorrow: %v", err)
	}
	if absent.Operators[0].Schedules["1.1"].Tomorrow != nil {
		t.Fatal("an absent tomorrow must stay absent, not be invented by the parser")
	}

	empty, err := ranok.Parse(parserFixture(t, "scheduled-without-slots"))
	if err != nil {
		t.Fatalf("parse day without slots: %v", err)
	}
	if len(empty.Operators[0].Schedules["1.1"].Today.Slots) != 0 {
		t.Fatal("a ScheduleApplies day with no slots must parse as an empty slot list")
	}
	if empty.Operators[0].Schedules["1.1"].Tomorrow.Status != ranok.StatusNoOutages {
		t.Fatal("explicit NoOutages must be preserved")
	}
}

func TestParseRejectsNonAdjacentOperatorDays(t *testing.T) {
	body := bytes.ReplaceAll(parserFixture(t, "mykolaiv-scheduled"), []byte("2026-11-18"), []byte("2026-11-20"))
	publication, err := ranok.Parse(body)
	if !errors.Is(err, apperr.ErrPayloadIncompatible) {
		t.Fatalf("error = %v, want ErrPayloadIncompatible for non-adjacent today/tomorrow labels", err)
	}
	if publication != nil {
		t.Fatalf("publication = %+v, want no partial result", publication)
	}
}

func TestParseRejectsUnsupportedShapesWholesale(t *testing.T) {
	fixtures := []string{
		"no-flight",
		"malformed-flight",
		"broken-chunk",
		"changed-shape",
		"unrecognized-status",
		"unreadable-date",
		"slot-queue-not-listed",
		"no-operators",
		"unknown-certainty",
		"invalid-slot-range",
		"no-outages-with-slots",
		"duplicate-queue",
	}
	for _, fixture := range fixtures {
		t.Run(fixture, func(t *testing.T) {
			publication, err := ranok.Parse(parserFixture(t, fixture))
			if !errors.Is(err, apperr.ErrPayloadIncompatible) {
				t.Fatalf("error = %v, want ErrPayloadIncompatible", err)
			}
			if publication != nil {
				t.Fatalf("publication = %+v, want no partial result", publication)
			}
		})
	}
}
