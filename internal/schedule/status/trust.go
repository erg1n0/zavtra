package status

import "energy-mk/internal/schedule/model"

// EmergencyState is the effective regional emergency evidence for one scope.
// EmergencyNotApplicable is used for regions without an official evidence feed
// (Dnipro), so their source-local rules are never affected.
type EmergencyState string

const (
	EmergencyNotApplicable EmergencyState = ""
	EmergencyClear         EmergencyState = "clear"
	EmergencyActive        EmergencyState = "active"
	EmergencyUnresolved    EmergencyState = "unresolved"
)

// Trust is the single decision that allows or suppresses current-status
// colors. The zero value TrustTrusted preserves the source-local decision;
// callers that have emergency evidence always set the explicit value.
type Trust string

const (
	// TrustTrusted permits the resolved view's own schedule colors.
	TrustTrusted Trust = ""
	// TrustEmergency permits only the regional emergency warning; no current
	// schedule color may be shown for this scope.
	TrustEmergency Trust = "emergency"
	// TrustHistorical marks a retained or fallback-only schedule that may be
	// shown as labelled history, without current-status colors and without an
	// all-clear claim.
	TrustHistorical Trust = "historical"
	// TrustUnavailable permits no current schedule color and no warning.
	TrustUnavailable Trust = "unavailable"
	// TrustApplicabilityUnknown retains the published schedule without asserting current applicability.
	TrustApplicabilityUnknown Trust = "applicability_unknown"
)

// NowTrust is a compatibility adapter over NowDecision for callers that still
// consume the Trust enum. Qualified decisions map to TrustApplicabilityUnknown;
// new code should inspect the structured Decision directly.
func NowTrust(view NowView, emergency EmergencyState) Trust {
	return trustForDecision(NowDecision(view, emergency))
}

// RegionTrust applies the trust gate to region-summary rows. Unlike /now, a
// row may show a fresh upcoming interval when no outage is current; it still
// never colors stale, unknown, unpublished, or emergency-suppressed data.
func RegionTrust(view NowView, emergency EmergencyState) Trust {
	switch emergency {
	case EmergencyActive:
		return TrustEmergency
	case EmergencyUnresolved:
		if retainedNow(view) {
			return TrustHistorical
		}
		return TrustUnavailable
	}
	if view.Stale || view.State == model.StateUnknown || view.State == model.StateUnpublished {
		return TrustUnavailable
	}
	if view.State != model.StateScheduled && view.State != model.StateNoScheduledOutages {
		return TrustUnavailable
	}
	if view.Snapshot == (model.SnapshotRef{}) {
		return TrustUnavailable
	}
	if view.UnavailableReason == "schedule_may_not_apply" {
		return TrustApplicabilityUnknown
	}
	return TrustTrusted
}

// retainedNow reports whether the view still carries a usable, fresh schedule
// that can be shown only as history: emergency evidence is unresolved and no
// retained active episode exists.
func retainedNow(view NowView) bool {
	if view.Stale || view.Snapshot == (model.SnapshotRef{}) {
		return false
	}
	return view.State == model.StateScheduled || view.State == model.StateNoScheduledOutages
}

// DayTrust is a compatibility adapter over DayDecision for callers that still
// consume the Trust enum. Qualified decisions map to TrustApplicabilityUnknown;
// new code should inspect the structured Decision directly.
func DayTrust(view DayView, emergency EmergencyState) Trust {
	return trustForDecision(DayDecision(view, emergency))
}

// trustForDecision maps a structured Decision onto the legacy Trust enum.
func trustForDecision(decision Decision) Trust {
	switch decision.Mode {
	case ModeQualified:
		return TrustApplicabilityUnknown
	case ModeHistorical:
		return TrustHistorical
	case ModeEmergency:
		return TrustEmergency
	case ModeUnavailable:
		return TrustUnavailable
	default:
		return TrustTrusted
	}
}

// RegionalEmergency reports whether a region-wide listing must show the
// warning instead of schedule colors.
func RegionalEmergency(emergency EmergencyState) bool {
	return emergency == EmergencyActive
}
