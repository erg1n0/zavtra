package app

import (
	"context"
	"fmt"
	"time"

	"energy-mk/internal/store"
)

// RegionalSuccess resolves the bounded read-only observation of committed
// ingestion health for every enabled operator in one policy snapshot. The
// observation boundary is the process start recorded during pipeline wiring;
// successes at or before it and successes after the current sample instant do
// not qualify. The fingerprint identifies the policy snapshot so samples with
// different coverage cannot be combined.
func (p *Pipeline) RegionalSuccess(ctx context.Context) (int, time.Time, string, error) {
	if p == nil || p.db == nil || p.clock == nil {
		return 0, time.Time{}, "", fmt.Errorf("app: regional observation requires a pipeline database and clock")
	}
	observation, err := store.ReadRegionalObservation(ctx, p.db, p.observationBoundary, p.clock.Now().UTC())
	if err != nil {
		return 0, time.Time{}, "", fmt.Errorf("app: regional observation: %w", err)
	}
	return observation.EnabledOperators, observation.MinimumSuccess, observation.PolicyFingerprint, nil
}
