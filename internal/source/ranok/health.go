package ranok

import (
	"errors"
	"time"

	"energy-mk/internal/apperr"
	"energy-mk/internal/schedule/model"
	"energy-mk/internal/source"
)

// Coverage summarises declared versus current publication availability for one
// region. Disabled regions are listed as declared but not enabled and are
// never reported as unknown, stale, or failed.
type Coverage struct {
	Region             model.RegionID
	Declared           bool
	Enabled            bool
	Snapshots          int
	Scheduled          int
	NoScheduledOutages int
	Unpublished        int
	Unknown            int
	MappingGaps        []string
}

// Healthy reports whether a source region may be presented as healthy. Stale
// and incompatible sources are always degraded, as is any recorded failure.
func Healthy(health model.SourceHealth) bool {
	return DegradeReason(health) == ""
}

// DegradeReason returns an empty string for healthy data, otherwise a
// low-cardinality reason suitable for admin display.
func DegradeReason(health model.SourceHealth) string {
	switch {
	case !health.Declared:
		return "undeclared"
	case !health.Enabled:
		return "disabled"
	case health.Incompatible:
		return "incompatible"
	case health.Stale:
		return "stale"
	case health.ConsecutiveFailures > 0 || health.ErrorClass != "":
		return "failing"
	default:
		return ""
	}
}

// EvaluateHealth recomputes health staleness at now. A source with no recorded
// success is stale. An incompatible error class also sets Incompatible, so a
// stored record cannot look healthy after a structure change.
func EvaluateHealth(health model.SourceHealth, now time.Time, thresholds Thresholds) model.SourceHealth {
	if health.ErrorClass == "payload_incompatible" {
		health.Incompatible = true
	}
	if health.LastSuccessAt.IsZero() {
		health.Stale = true
		return health
	}
	health.Stale = !recentFetch(now, health.LastSuccessAt, thresholds.withDefaults().FetchRecency)
	return health
}

func successHealth(sourceID model.SourceID, region source.Region, at time.Time, payloadVersion string, gaps []string, stale bool) model.SourceHealth {
	return model.SourceHealth{
		Source:              sourceID,
		Region:              region.ID,
		LastSuccessAt:       at.UTC(),
		ConsecutiveFailures: 0,
		ErrorClass:          "",
		PayloadVersion:      payloadVersion,
		Declared:            true,
		Enabled:             region.Enabled,
		MappingGaps:         append([]string(nil), gaps...),
		Stale:               stale,
		Incompatible:        false,
	}
}

func failureHealth(previous model.SourceHealth, sourceID model.SourceID, region source.Region, err error, now time.Time, thresholds Thresholds) model.SourceHealth {
	previous.Source = sourceID
	previous.Region = region.ID
	previous.Declared = true
	previous.Enabled = region.Enabled
	previous.ConsecutiveFailures++
	previous.ErrorClass = apperr.Class(err)
	previous.Incompatible = errors.Is(err, apperr.ErrPayloadIncompatible)
	if previous.LastSuccessAt.IsZero() {
		previous.Stale = true
	} else {
		previous.Stale = !recentFetch(now, previous.LastSuccessAt, thresholds.withDefaults().FetchRecency)
	}
	return previous
}

func coverageFor(region source.Region, snapshots []model.Snapshot, gaps []string) Coverage {
	coverage := Coverage{
		Region:      region.ID,
		Declared:    true,
		Enabled:     region.Enabled,
		Snapshots:   len(snapshots),
		MappingGaps: append([]string(nil), gaps...),
	}
	for _, snapshot := range snapshots {
		switch snapshot.State {
		case model.StateScheduled:
			coverage.Scheduled++
		case model.StateNoScheduledOutages:
			coverage.NoScheduledOutages++
		case model.StateUnpublished:
			coverage.Unpublished++
		case model.StateUnknown:
			coverage.Unknown++
		}
	}
	return coverage
}

// DeclaredCoverage lists every declared region. Enabled regions take their
// current counts from the round; disabled regions stay declared but not
// polled, and are not reported as failed or stale.
func DeclaredCoverage(regions []source.Region, round PollRound) []Coverage {
	results := make(map[model.RegionID]RegionResult, len(round.Results))
	for _, result := range round.Results {
		results[result.Region] = result
	}
	coverage := make([]Coverage, 0, len(regions))
	for _, region := range regions {
		if result, ok := results[region.ID]; ok {
			coverage = append(coverage, result.Coverage)
			continue
		}
		coverage = append(coverage, Coverage{Region: region.ID, Declared: true, Enabled: region.Enabled})
	}
	return coverage
}
