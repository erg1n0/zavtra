package alert

import (
	"context"
	"errors"
	"strings"
	"testing"

	"energy-mk/internal/schedule/model"
)

// btProfileSource narrows a multi-profile test world to the scopes of the
// profile being consumed, like the production journal provider does.
type btProfileSource struct {
	*btWorld
}

func (s *btProfileSource) BatchScopes(ctx context.Context, profile Profile) ([]BatchScope, error) {
	all, err := s.btWorld.BatchScopes(ctx, profile)
	if err != nil {
		return nil, err
	}
	var mine []BatchScope
	for _, scope := range all {
		if scope.ProfileID == profile.ID {
			mine = append(mine, scope)
		}
	}
	return mine, nil
}

// btFailingSource fails one per-profile read for exactly one profile, standing
// in for an unreadable scope list or routing snapshot.
type btFailingSource struct {
	next         BatchSource
	snapshots    BatchSnapshotSource
	profileID    string
	failScopes   bool
	failSnapshot bool
	err          error
}

func (s *btFailingSource) BatchScopes(ctx context.Context, profile Profile) ([]BatchScope, error) {
	if s.failScopes && profile.ID == s.profileID {
		return nil, s.err
	}
	return s.next.BatchScopes(ctx, profile)
}

func (s *btFailingSource) BatchSnapshot(ctx context.Context, scope BatchScope) (BatchSnapshot, error) {
	if s.failSnapshot && scope.ProfileID == s.profileID {
		return BatchSnapshot{}, s.err
	}
	return s.snapshots.BatchSnapshot(ctx, scope)
}

// btApplyFailure fails the checkpointed routing commit for one profile's scope.
type btApplyFailure struct {
	*btWorld
	profileID string
	err       error
}

func (s *btApplyFailure) ApplyRevisionIfCurrent(ctx context.Context, apply RevisionApply, expected int64) error {
	if apply.Scope.ProfileID == s.profileID {
		return s.err
	}
	return s.btWorld.ApplyRevisionIfCurrent(ctx, apply, expected)
}

func (s *btFailingSource) BatchState(ctx context.Context, scope BatchScope) (BatchState, error) {
	return s.next.BatchState(ctx, scope)
}

// TestBatchProfileFailureIsBoundedAndSiblingContinues proves every batch
// per-profile failure point is reported once with only the fixed stage label:
// the terminating log cannot print the source URL, token, scope, or message
// text carried by the cause, errors.Is still reaches that cause in process,
// and the sibling profile's routing still commits its own alert.
func TestBatchProfileFailureIsBoundedAndSiblingContinues(t *testing.T) {
	sentinel := errors.New("read https://source.example/queue/1.1?token=live-secret: refused")

	cases := []struct {
		name  string
		stage string
		wire  func(w *btWorld, workID string, cause error) (BatchSource, BatchStore)
	}{
		{
			name:  "scope read",
			stage: "load batch scopes",
			wire: func(w *btWorld, workID string, cause error) (BatchSource, BatchStore) {
				base := &btProfileSource{btWorld: w}
				return &btFailingSource{next: base, snapshots: base, profileID: workID, failScopes: true, err: cause}, w
			},
		},
		{
			name:  "routing snapshot",
			stage: "read batch state",
			wire: func(w *btWorld, workID string, cause error) (BatchSource, BatchStore) {
				base := &btProfileSource{btWorld: w}
				return &btFailingSource{next: base, snapshots: base, profileID: workID, failSnapshot: true, err: cause}, w
			},
		},
		{
			name:  "routing commit",
			stage: "apply revision",
			wire: func(w *btWorld, workID string, cause error) (BatchSource, BatchStore) {
				return &btProfileSource{btWorld: w}, &btApplyFailure{btWorld: w, profileID: workID, err: cause}
			},
		},
	}

	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			now := btAt(t, "2026-11-17", "13:50")
			label := "2026-11-17"
			home := btProfile()
			home.ID = "profile-home"
			work := btProfile()
			work.ID = "profile-work"

			homeScope := btScope()
			homeScope.ProfileID = home.ID
			workScope := btScope()
			workScope.ProfileID = work.ID

			// The same urgent removal for both profiles: Home must still
			// produce its cancellation alert while Work's reads fail.
			active := btWindow(t, label, "13:40", "14:30", model.CertaintyDefinite)
			w := newBTWorld()
			w.addScope(homeScope, 1, []model.Interval{active}, btEntry(2, now))
			w.addScope(workScope, 1, []model.Interval{active}, btEntry(2, now))

			source, store := testCase.wire(w, work.ID, sentinel)
			engine, err := NewBatchEngine(nilClock{}, Config{}, source, store, w)
			if err != nil {
				t.Fatalf("new batch engine: %v", err)
			}

			err = engine.Run(context.Background(), []Profile{home, work}, now)
			if err == nil {
				t.Fatal("batch run succeeded, want the failing profile reported")
			}

			wantMessage := "alert: batch profile " + work.ID + ": " + testCase.stage
			if err.Error() != wantMessage {
				t.Fatalf("run error = %q, want the bounded %q", err.Error(), wantMessage)
			}
			if got := strings.Count(err.Error(), "alert: batch profile"); got != 1 {
				t.Fatalf("batch profile failures = %d in %q, want exactly one log line", got, err.Error())
			}
			if !errors.Is(err, sentinel) {
				t.Fatalf("run error lost the injected cause: %v", err)
			}
			var failure *profileFailure
			if !errors.As(err, &failure) || failure.profileID != work.ID {
				t.Fatalf("run error does not identify the failing profile: %v", err)
			}
			for _, leak := range []string{home.ID, "https://", "live-secret", "queue/1.1", "refused"} {
				if strings.Contains(err.Error(), leak) {
					t.Fatalf("run error %q leaks %q", err.Error(), leak)
				}
			}

			if len(w.intents) != 1 || w.intents[0].ProfileID != home.ID {
				t.Fatalf("intents = %+v, want only the sibling's cancellation alert", w.intents)
			}
		})
	}
}
