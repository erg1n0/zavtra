package alert

import (
	"context"
	"testing"
	"time"

	"energy-mk/internal/clock"
	"energy-mk/internal/schedule/model"
)

type btEmergency struct {
	evidence EmergencyEvidence
	calls    int
}

func (f *btEmergency) EmergencyEvidence(context.Context, Profile) (EmergencyEvidence, error) {
	f.calls++
	return f.evidence, nil
}

// emergencyScope seeds one scope with a single unseen revision that would
// normally route into a schedule alert.
func emergencyScope(t *testing.T, w *btWorld, profile Profile) (BatchScope, time.Time) {
	t.Helper()
	now := btAt(t, "2026-11-17", "13:00")
	scope := btScope()
	scope.ProfileID = profile.ID
	scope.Region = profile.Region
	scope.Operator = profile.Operator
	scope.Queue = profile.Queue
	window := btWindow(t, "2026-11-17", "15:00", "16:00", model.CertaintyDefinite)
	w.addScope(scope, 0, nil, JournalEntry{
		Seq:        1,
		State:      model.StateScheduled,
		Windows:    []model.Interval{window},
		ObservedAt: now,
	})
	w.policyFn = func(time.Time) PolicyVerdict {
		return PolicyVerdict{QuietCovered: true, PauseCovered: true}
	}
	return scope, now
}

func TestBatchEmergencySuppressesConsumptionAndDigest(t *testing.T) {
	cases := []struct {
		name     string
		state    EmergencyState
		region   model.RegionID
		suppress bool
	}{
		{name: "active", state: EmergencyActive, suppress: true},
		{name: "unknown", state: EmergencyUnknown, suppress: true},
		{name: "clear", state: EmergencyClear},
		{name: "dnipro unknown", state: EmergencyUnknown, region: "dnipro"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			profile := btProfile()
			if tc.region != "" {
				profile.Region = tc.region
			}
			w := newBTWorld()
			scope, now := emergencyScope(t, w, profile)
			state := w.states[scope.String()]
			state.Generation = &BatchGeneration{ID: 9, Scope: scope, State: GenerationOpen, Deadline: now.Add(-time.Minute)}

			engine, err := NewBatchEngine(clock.NewFakeClock(now), Config{}, w, w, w)
			if err != nil {
				t.Fatalf("build engine: %v", err)
			}
			engine.SetEmergencySource(&btEmergency{evidence: EmergencyEvidence{State: tc.state, EpisodeID: "episode-1"}})
			if err := engine.Run(context.Background(), []Profile{profile}, now); err != nil {
				t.Fatalf("run: %v", err)
			}

			if tc.suppress {
				if len(w.applied) != 0 {
					t.Fatalf("applied revisions = %d, want none under emergency", len(w.applied))
				}
				if len(w.reserved) != 0 {
					t.Fatalf("reserved digests = %v, want none under emergency", w.reserved)
				}
				if len(w.closed) != 1 || w.closed[0].reason != CloseSuppressed || w.closed[0].supp != SuppressEmergency {
					t.Fatalf("closed = %+v, want one emergency suppression", w.closed)
				}
				return
			}
			if len(w.applied) == 0 {
				t.Fatal("clear or non-Mykolaiv evidence blocked normal revision routing")
			}
		})
	}
}

func TestBatchEmergencyBlocksDueGeneration(t *testing.T) {
	profile := btProfile()
	w := newBTWorld()
	scope, now := emergencyScope(t, w, profile)
	w.scopes = nil // the scope list is not the subject here
	w.addScope(scope, 1, nil)
	state := w.states[scope.String()]
	state.Generation = &BatchGeneration{ID: 9, Scope: scope, State: GenerationOpen, Deadline: now}

	engine, err := NewBatchEngine(clock.NewFakeClock(now), Config{}, w, w, w)
	if err != nil {
		t.Fatalf("build engine: %v", err)
	}
	engine.SetEmergencySource(&btEmergency{evidence: EmergencyEvidence{State: EmergencyActive, EpisodeID: "episode-1"}})
	if err := engine.Run(context.Background(), []Profile{profile}, now); err != nil {
		t.Fatalf("run: %v", err)
	}
	if len(w.reserved) != 0 {
		t.Fatalf("reserved digests = %v, want none", w.reserved)
	}
	if len(w.closed) != 1 || w.closed[0].supp != SuppressEmergency {
		t.Fatalf("closed = %+v, want an emergency suppress", w.closed)
	}
}
