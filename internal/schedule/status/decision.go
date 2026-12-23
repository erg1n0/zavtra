package status

import "energy-mk/internal/schedule/model"

// Mode is the provider-independent schedule applicability and presentation
// decision. It separates what a source published from whether that publication
// applies right now, so commands, alerts and delivery consume one result.
type Mode string

const (
	// ModeTrusted permits the resolved view's own schedule colors as current
	// schedule status.
	ModeTrusted Mode = "trusted"
	// ModeQualified keeps a fresh, selected, structurally valid publication as
	// planned published-schedule content under an explicit warning. It never
	// claims actual power state, clearance or an all-clear.
	ModeQualified Mode = "qualified"
	// ModeHistorical marks a genuinely retained or fallback-only schedule that
	// may be shown only as labelled history, without colors or an all-clear.
	ModeHistorical Mode = "historical"
	// ModeEmergency permits only the regional emergency warning; no schedule
	// color or all-clear may be shown for the scope.
	ModeEmergency Mode = "emergency"
	// ModeUnavailable permits no current schedule color and no warning.
	ModeUnavailable Mode = "unavailable"
)

// QualificationReason records why a decision is qualified. It is meaningful
// only for ModeQualified; every other mode carries QualificationNone.
type QualificationReason string

const (
	// QualificationNone means the decision is not qualified.
	QualificationNone QualificationReason = "none"
	// QualificationUnresolvedRegionalEvidence means fresh selected schedule data
	// is qualified because regional emergency evidence is unresolved without an
	// active or retained-active episode.
	QualificationUnresolvedRegionalEvidence QualificationReason = "unresolved_regional_evidence"
	// QualificationApplicabilityAdvisory means fresh selected schedule data is
	// qualified by a parser-classified schedule_may_not_apply advisory.
	QualificationApplicabilityAdvisory QualificationReason = "applicability_advisory"
)

// Decision is the single structured schedule applicability/presentation result
// shared across rendering, eligibility and delivery. Classifications are
// values, never errors: failures that prevent evaluation stay errors.
type Decision struct {
	Mode   Mode
	Reason QualificationReason
}

// Qualified reports whether the decision is a qualified planned schedule.
func (d Decision) Qualified() bool { return d.Mode == ModeQualified }

// HistoricalDecision reports a genuinely retained or fallback-only schedule
// supplied outside fresh selected resolution. Fresh selected data never maps
// here, even under unresolved regional evidence.
func HistoricalDecision() Decision {
	return Decision{Mode: ModeHistorical, Reason: QualificationNone}
}

const applicabilityAdvisoryReason = "schedule_may_not_apply"

// NowDecision applies the one policy decision to a current-state view. Active
// regional evidence wins as the emergency warning; otherwise the view must be
// a fresh, selected, traceable and covered schedule publication. Unresolved
// regional evidence or a recognized applicability advisory then qualifies it.
func NowDecision(view NowView, emergency EmergencyState) Decision {
	if emergency == EmergencyActive {
		return Decision{Mode: ModeEmergency, Reason: QualificationNone}
	}
	if !eligibleNow(view) {
		return Decision{Mode: ModeUnavailable, Reason: QualificationNone}
	}
	return applicabilityDecision(emergency, view.UnavailableReason)
}

// RegionDecision applies the shared policy decision to a region-summary row.
// Unlike /now, a row may show a fresh upcoming interval when no outage is
// current, so it does not require current coverage.
func RegionDecision(view NowView, emergency EmergencyState) Decision {
	if emergency == EmergencyActive {
		return Decision{Mode: ModeEmergency, Reason: QualificationNone}
	}
	if !eligibleRegion(view) {
		return Decision{Mode: ModeUnavailable, Reason: QualificationNone}
	}
	return applicabilityDecision(emergency, view.UnavailableReason)
}

// DayDecision applies the shared policy decision to a day view. A fresh
// published day must carry a traceable selected snapshot; a scheduled day must
// carry at least one resolved segment. Unresolved regional evidence or a
// recognized applicability advisory qualifies the published day.
func DayDecision(view DayView, emergency EmergencyState) Decision {
	if emergency == EmergencyActive {
		return Decision{Mode: ModeEmergency, Reason: QualificationNone}
	}
	if !eligibleDay(view) {
		return Decision{Mode: ModeUnavailable, Reason: QualificationNone}
	}
	return applicabilityDecision(emergency, view.UnavailableReason)
}

func applicabilityDecision(emergency EmergencyState, unavailableReason string) Decision {
	if unavailableReason == applicabilityAdvisoryReason {
		if emergency == EmergencyUnresolved {
			return Decision{Mode: ModeQualified, Reason: QualificationUnresolvedRegionalEvidence}
		}
		return Decision{Mode: ModeQualified, Reason: QualificationApplicabilityAdvisory}
	}
	if emergency == EmergencyUnresolved {
		return Decision{Mode: ModeQualified, Reason: QualificationUnresolvedRegionalEvidence}
	}
	return Decision{Mode: ModeTrusted, Reason: QualificationNone}
}

func allowedPublicationState(state model.PublicationState) bool {
	return state == model.StateScheduled || state == model.StateNoScheduledOutages
}

func allowedUnavailableReason(reason string) bool {
	return reason == "" || reason == applicabilityAdvisoryReason
}

func eligibleNow(view NowView) bool {
	if view.Stale || !allowedPublicationState(view.State) || !allowedUnavailableReason(view.UnavailableReason) {
		return false
	}
	// The displayed state must be traceable to a selected snapshot authority.
	if view.Snapshot == (model.SnapshotRef{}) || view.Source == "" {
		return false
	}
	if view.Current == nil && view.PossibleCurrent == nil && !view.ClearCovered && !view.PreviousDayCovered {
		return false
	}
	return true
}

func eligibleRegion(view NowView) bool {
	if view.Stale || !allowedPublicationState(view.State) || !allowedUnavailableReason(view.UnavailableReason) {
		return false
	}
	return view.Snapshot != (model.SnapshotRef{}) && view.Source != ""
}

func eligibleDay(view DayView) bool {
	if view.Stale || !allowedPublicationState(view.State) || !allowedUnavailableReason(view.UnavailableReason) {
		return false
	}
	if view.Snapshot == (model.SnapshotRef{}) || view.Source == "" {
		return false
	}
	if view.State == model.StateScheduled && len(view.Segments) == 0 {
		return false
	}
	return true
}
