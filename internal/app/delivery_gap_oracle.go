package app

import (
	"context"
	"io"
	"sort"
	"sync"

	"energy-mk/internal/store"
)

// NotificationGapScope is an in-memory oracle key for one declared synthetic
// opportunity. It is never persisted, logged, or derived from production rows.
type NotificationGapScope struct {
	Profile, Date, Kind, Occurrence string
}

// GapOutcome is a bounded injected reconciliation outcome, not a production
// decision. Production silence never creates one.
type GapOutcome string

const (
	GapAdmitted   GapOutcome = "admitted"
	GapCommitted  GapOutcome = "committed"
	GapDenied     GapOutcome = "denied"
	GapRolledBack GapOutcome = "rolled_back"
	GapNoOp       GapOutcome = "noop"
)

// Gap categories and result values are closed and aggregate-only.
const (
	GapAdmissionDeniedNoRow = "admission_denied_no_row"
	GapRollbackNoDecision   = "rollback_no_decision"
	GapMissingDecisionFacts = "missing_decision_facts"
	GapOutcomeMissing       = "missing"
	GapOutcomeExplained     = "explained"
)

// NotificationGap is the only output of the offline oracle. It carries no
// identity, content, error text, or persisted state.
type NotificationGap struct {
	Category string
	Outcome  string
}

type gapExpectation struct{ expected GapOutcome }
type gapObservation struct {
	actual    GapOutcome
	committed bool
}

// NotificationGapOracle reconciles declared synthetic expectations with
// injected outcomes entirely in memory. No row, log record, or file is
// created; unknown runtime outcomes are never inferred from silence.
type NotificationGapOracle struct {
	mu       sync.Mutex
	expected map[string]gapExpectation
	observed map[string]gapObservation
}

func NewNotificationGapOracle() *NotificationGapOracle {
	return &NotificationGapOracle{
		expected: make(map[string]gapExpectation),
		observed: make(map[string]gapObservation),
	}
}

func gapKey(scope NotificationGapScope) string {
	return scope.Profile + "\x00" + scope.Date + "\x00" + scope.Kind + "\x00" + scope.Occurrence
}

// Declare records an offline expectation. The scope stays in process memory.
func (g *NotificationGapOracle) Declare(scope NotificationGapScope, expected GapOutcome) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.expected[gapKey(scope)] = gapExpectation{expected: expected}
}

// Expect is the legacy test-facing spelling of Declare.
func (g *NotificationGapOracle) Expect(scope NotificationGapScope, expected GapOutcome) {
	g.Declare(scope, expected)
}

// Record observes an injected outcome. An undeclared scope is retained only
// in memory and is never reported as a gap.
func (g *NotificationGapOracle) Record(scope NotificationGapScope, actual GapOutcome, committed bool) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.observed[gapKey(scope)] = gapObservation{actual: actual, committed: committed}
}

// Reconcile returns one aggregate gap per declared expectation that the
// injected outcomes cannot explain. Stable ordering avoids leaking the map's
// internal key order or any identity-bearing scope.
func (g *NotificationGapOracle) Reconcile() []NotificationGap {
	g.mu.Lock()
	defer g.mu.Unlock()
	categories := make(map[string]struct{})
	for key, expected := range g.expected {
		observed, ok := g.observed[key]
		if !ok || observed.committed {
			continue
		}
		if expected.expected == GapNoOp && observed.actual == GapNoOp {
			continue
		}
		switch observed.actual {
		case GapRolledBack:
			categories[GapRollbackNoDecision] = struct{}{}
		case GapDenied:
			categories[GapAdmissionDeniedNoRow] = struct{}{}
		}
	}
	names := make([]string, 0, len(categories))
	for category := range categories {
		names = append(names, category)
	}
	sort.Strings(names)
	gaps := make([]NotificationGap, 0, len(names))
	for _, category := range names {
		gaps = append(gaps, NotificationGap{Category: category, Outcome: GapOutcomeMissing})
	}
	return gaps
}

// Emit is deliberately inert: the gap carrier is the returned report, not a
// log stream or a durable store. A broken sink therefore changes nothing.
func (g *NotificationGapOracle) Emit(_ context.Context, _ io.Writer) (int, error) {
	return 0, nil
}

// NotificationInspectionGap classifies a private read-only lifecycle row that
// lacks versioned committed decision facts. Missing facts are omitted from the
// report rather than reconstructed, and raw row fields never leave here.
func NotificationInspectionGap(row store.NotificationLifecycleRow) NotificationGap {
	explained := row.ExplanationAvailable && row.ReasonCode.Valid && row.ReasonCode.String != "" &&
		row.DescriptionVersion.Valid && row.DescriptionVersion.Int64 == 1 &&
		row.TerminalAt.Valid && row.TerminalAt.String != ""
	if explained {
		return NotificationGap{Outcome: GapOutcomeExplained}
	}
	switch row.RawState {
	case "sent", "failed", "uncertain", "blocked", "cancelled", "skipped":
		return NotificationGap{Category: GapMissingDecisionFacts, Outcome: GapOutcomeMissing}
	default:
		return NotificationGap{Outcome: GapOutcomeExplained}
	}
}
