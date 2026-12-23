package app

import (
	"context"

	"energy-mk/internal/schedule/model"
)

// selectedSource is the evaluator's RegionSource callback. It resolves the
// current source only from exact, confirmed operator observations and fails
// closed when any configured operator is missing, disabled, stale, or disagrees
// with its siblings. There is no region-wide or historical fallback.
func (p *Pipeline) selectedSource(region model.RegionID) model.SourceID {
	selected, err := currentRegionSource(context.Background(), p.db, region)
	if err != nil {
		return ""
	}
	return selected
}
