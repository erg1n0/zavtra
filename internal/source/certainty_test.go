package source_test

import (
	"errors"
	"os"
	"strings"
	"testing"
	"time"

	"energy-mk/internal/apperr"
	"energy-mk/internal/schedule/model"
	"energy-mk/internal/source"
)

func TestCertaintyMappingCoversRecordedRanokEvidence(t *testing.T) {
	tests := map[string]struct {
		maybe  []byte
		want   model.Certainty
		reject bool
	}{
		"absent flag is definite":         {maybe: nil, want: model.CertaintyDefinite},
		"explicit false is definite":      {maybe: []byte("false"), want: model.CertaintyDefinite},
		"recorded maybe true is possible": {maybe: []byte("true"), want: model.CertaintyPossible},
		"null is rejected":                {maybe: []byte("null"), reject: true},
		"string true is rejected":         {maybe: []byte(`"true"`), reject: true},
		"numeric one is rejected":         {maybe: []byte("1"), reject: true},
		"object is rejected":              {maybe: []byte("{}"), reject: true},
		"blank flag is rejected":          {maybe: []byte("  "), reject: true},
	}
	for name, test := range tests {
		t.Run(name, func(t *testing.T) {
			got, err := source.CertaintyFromMaybe(test.maybe)
			if test.reject {
				if !errors.Is(err, apperr.ErrPayloadIncompatible) {
					t.Fatalf("error = %v, want ErrPayloadIncompatible", err)
				}
				if got != "" {
					t.Fatalf("certainty = %q, want no guessed value", got)
				}
				return
			}
			if err != nil {
				t.Fatalf("map certainty: %v", err)
			}
			if got != test.want {
				t.Fatalf("certainty = %q, want %q", got, test.want)
			}
		})
	}
}

func TestCertaintyContributesToTheCanonicalDigest(t *testing.T) {
	start := time.Date(2026, 11, 17, 5, 30, 0, 0, time.UTC)
	end := time.Date(2026, 11, 17, 6, 0, 0, 0, time.UTC)
	definite := model.Interval{ID: "1.1/2026-11-17/1", Queue: "1.1", DateLabel: "2026-11-17", Start: start, End: end, Certainty: model.CertaintyDefinite}
	possible := definite
	possible.Certainty = model.CertaintyPossible

	definiteDigest := source.CanonicalDigest("1.1", "2026-11-17", model.StateScheduled, []model.Interval{definite})
	possibleDigest := source.CanonicalDigest("1.1", "2026-11-17", model.StateScheduled, []model.Interval{possible})
	if definiteDigest == possibleDigest {
		t.Fatal("certainty-only change must produce a different digest")
	}
	if again := source.CanonicalDigest("1.1", "2026-11-17", model.StateScheduled, []model.Interval{possible}); again != possibleDigest {
		t.Fatal("digest must be deterministic")
	}

	second := model.Interval{ID: "1.1/2026-11-17/2", Queue: "1.1", DateLabel: "2026-11-17", Start: end, End: end.Add(30 * time.Minute), Certainty: model.CertaintyDefinite}
	forward := source.CanonicalDigest("1.1", "2026-11-17", model.StateScheduled, []model.Interval{definite, second})
	reverse := source.CanonicalDigest("1.1", "2026-11-17", model.StateScheduled, []model.Interval{second, definite})
	if forward != reverse {
		t.Fatal("interval ordering alone must not change the digest")
	}
	if empty := source.CanonicalDigest("1.1", "2026-11-18", model.StateNoScheduledOutages, nil); empty == forward {
		t.Fatal("digest must distinguish an explicit no-outage day")
	}
}

func TestPayloadStructureVersionIsDocumentedAndSupported(t *testing.T) {
	readme, err := os.ReadFile("README.md")
	if err != nil {
		t.Fatalf("read source README: %v", err)
	}
	documented := string(readme)
	if source.PayloadStructureVersion != "ranok-nextjs-flight-v2" {
		t.Fatalf("payload structure version = %q; update the parser and README together", source.PayloadStructureVersion)
	}
	if !strings.Contains(documented, source.PayloadStructureVersion) {
		t.Fatalf("README does not document payload structure version %q", source.PayloadStructureVersion)
	}
	for _, marker := range []string{"self.__next_f.push", "maybe", "s-maxage=300", "ScheduleApplies", "NoOutages", "WaitingForSchedule"} {
		if !strings.Contains(documented, marker) {
			t.Fatalf("README does not document supported payload marker %q", marker)
		}
	}
	if !strings.Contains(documented, "1.1") || !strings.Contains(documented, "6.2") {
		t.Fatal("README must document the verified queue range 1.1–6.2")
	}
}
