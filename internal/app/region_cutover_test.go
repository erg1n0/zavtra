package app

import (
	"testing"
	"time"

	"energy-mk/internal/schedule/model"
	"energy-mk/internal/source"
)

func regionSnapshot(id, source, region, operator, queue, label string, fetched time.Time, intervals ...model.Interval) model.Snapshot {
	return model.Snapshot{
		ID:        id,
		Source:    model.SourceID(source),
		Region:    model.RegionID(region),
		Operator:  model.OperatorID(operator),
		Queue:     model.QueueKey(queue),
		DateLabel: label,
		State:     model.StateScheduled,
		Intervals: intervals,
		Provenance: model.Provenance{
			Source:          source,
			PayloadVersion:  "test",
			Digest:          id + "-digest",
			FetchedAt:       fetched,
			FirstObservedAt: fetched,
		},
	}
}

func regionInterval(id, queue, label string, start, end time.Time) model.Interval {
	return model.Interval{
		ID:        id,
		Queue:     model.QueueKey(queue),
		DateLabel: label,
		Start:     start,
		End:       end,
		Certainty: model.CertaintyDefinite,
	}
}

// TestAdoptPollSelectionsSwitchesToFallbackAndRestoresPrimary proves a fenced
// poll round can move to a fallback and back under exact operator authority.
func TestAdoptPollSelectionsSwitchesToFallbackAndRestoresPrimary(t *testing.T) {
	f := newPipelineFixture(t)
	now := f.now.Now()

	fallbackRound := OperatorPollRound{Results: []OperatorResult{{
		Region:    "mykolaiv",
		Source:    "miyinvertor",
		Role:      source.OperatorRoleFallback,
		Operator:  "mykolaivoblenergo",
		Snapshots: []model.Snapshot{miySnapshot("miy-fallback-adoption", "miy-adoption", now, miyInterval("miy-adoption-interval", now.Add(-time.Minute), now.Add(time.Minute)))},
	}}}
	if err := adoptTestSelections(t, f, fallbackRound); err != nil {
		t.Fatalf("adopt fallback selection: %v", err)
	}
	if got := f.pipe.selectedSource("mykolaiv"); got != "miyinvertor" {
		t.Fatalf("Mykolaiv selected source after fallback = %q, want miyinvertor", got)
	}

	primaryRound := OperatorPollRound{Results: []OperatorResult{{
		Region:    "mykolaiv",
		Source:    "official",
		Role:      source.OperatorRolePrimary,
		Operator:  "mykolaivoblenergo",
		Snapshots: []model.Snapshot{regionSnapshot("official-adoption", "official", "mykolaiv", "mykolaivoblenergo", "1.1", "2026-11-23", now, regionInterval("official-adoption-interval", "1.1", "2026-11-23", now.Add(-time.Minute), now.Add(time.Minute)))},
	}}}
	if err := adoptTestSelections(t, f, primaryRound); err != nil {
		t.Fatalf("adopt primary selection: %v", err)
	}
	if got := f.pipe.selectedSource("mykolaiv"); got != "official" {
		t.Fatalf("Mykolaiv selected source after primary recovery = %q, want official", got)
	}
}
