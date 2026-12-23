package alert

import (
	"errors"
	"fmt"
	"time"

	"energy-mk/internal/schedule/model"
	sharedpresentation "energy-mk/internal/schedule/presentation"
	"energy-mk/internal/schedule/status"
)

// PresentationVariant is an explicit, structured description of why an urgent
// intent is being presented now. It is derived from the semantic schedule
// change, never from translated headline text, and is persisted so delivery
// can reconstruct the decision after a restart.
type PresentationVariant string

const (
	// VariantTimingToday is an urgent timing-only revision of a current or
	// imminent interval today. It renders the shared current-day timeline.
	VariantTimingToday PresentationVariant = "timing_today"
	// VariantUpgradeFuture is a possible-to-definite upgrade that begins after
	// the send-start instant. It renders the approaching headline.
	VariantUpgradeFuture PresentationVariant = "upgrade_future"
	// VariantUpgradeCurrent is a certainty upgrade of an already-current
	// interval. It renders the neutral current-day timeline.
	VariantUpgradeCurrent PresentationVariant = "upgrade_current"
	// VariantTomorrowRevision is a change to tomorrow's published schedule.
	VariantTomorrowRevision PresentationVariant = "tomorrow_revision"
)

// VersionedPresentation is the current serialized evidence version.
const VersionedPresentation = 1

// PresentationEvidence is versioned provenance stored in the intent JSON. It
// ErrQualifiedIntentNotAllowed reports a deterministic refusal to create or
// deliver an intent whose class is outside the qualified allowlist.
var ErrQualifiedIntentNotAllowed = errors.New("alert: qualification does not allow intent")

// records the variant and the originating journal revision, including whether
// that revision carried a publication time. Newer versions must remain
// decodable by the same version gate so old queued work cannot be mistaken for
// fresh evidence.
type PresentationEvidence struct {
	Version             int                        `json:"version,omitempty"`
	Variant             PresentationVariant        `json:"variant,omitempty"`
	RevisionID          string                     `json:"revision_id,omitempty"`
	RevisionPublishedAt time.Time                  `json:"revision_published_at,omitempty"`
	FooterKnown         bool                       `json:"footer_known,omitempty"`
	PolicyMode          status.Mode                `json:"policy_mode,omitempty"`
	PolicyReason        status.QualificationReason `json:"policy_reason,omitempty"`
	QualificationFrame  string                     `json:"qualification_frame,omitempty"`
}

// QualifiedIntentAllowed applies the narrow qualification allowlist to an
// existing schedule trigger. It uses only semantic kind, date and start facts,
// never rendered text. It adds no trigger: callers must already have selected
// the intent under the ordinary rules.
func QualifiedIntentAllowed(intent Intent, payload Payload, now time.Time) bool {
	if now.IsZero() {
		return false
	}
	if payload.Kind != "" && payload.Kind != intent.Kind {
		return false
	}
	kyiv, err := time.LoadLocation(status.KyivZone)
	if err != nil {
		return false
	}
	local := now.In(kyiv)
	today := local.Format("2006-01-02")
	tomorrow := time.Date(local.Year(), local.Month(), local.Day()+1, 0, 0, 0, 0, kyiv).Format("2006-01-02")
	switch intent.Kind {
	case KindChange, KindCancellation:
		if payload.Primary == nil || payload.DateLabel == "" || payload.DateLabel != today {
			return false
		}
		return payload.Primary.End.After(now)
	case KindTomorrowRevision:
		return payload.DateLabel == tomorrow
	case KindPrewarning:
		if payload.Primary == nil || payload.Primary.Certainty != model.CertaintyDefinite {
			return false
		}
		if !now.Before(payload.Primary.Start) {
			return false
		}
		trigger := intent.PlannedFacts.TriggerAt
		if trigger.IsZero() {
			trigger = payload.TriggerAt
		}
		if trigger.IsZero() || !trigger.Before(payload.Primary.Start) || now.Before(trigger) {
			return false
		}
		return true
	default:
		return false
	}
}

// evidenceQualified validates the optional policy evidence fields. All absent
// means legacy evidence (never qualified). Qualified requires ModeQualified, an
// approved reason and the canonical frame identity.
func evidenceQualified(evidence PresentationEvidence) (bool, error) {
	mode, reason, frame := evidence.PolicyMode, evidence.PolicyReason, evidence.QualificationFrame
	if mode == "" && reason == "" && frame == "" {
		return false, nil
	}
	if mode == "" {
		return false, fmt.Errorf("alert: qualification fields without policy mode")
	}
	if mode == status.ModeQualified {
		if reason == "" || frame == "" {
			return false, fmt.Errorf("alert: incomplete qualification evidence")
		}
		switch reason {
		case status.QualificationUnresolvedRegionalEvidence, status.QualificationApplicabilityAdvisory:
		default:
			return false, fmt.Errorf("alert: unapproved qualification reason")
		}
		if frame != sharedpresentation.QualificationFrameID {
			return false, fmt.Errorf("alert: incompatible qualification frame")
		}
		return true, nil
	}
	switch mode {
	case status.ModeTrusted, status.ModeHistorical, status.ModeEmergency, status.ModeUnavailable:
	default:
		return false, fmt.Errorf("alert: unknown policy mode")
	}
	if reason != "" || frame != "" {
		return false, fmt.Errorf("alert: non-qualified evidence carries qualification fields")
	}
	return false, nil
}

// ApproachingHeadlinePrefix is the exact bold prefix of every approaching
// headline. It is the only headline a trusted status circle may replace for
// warning, late-warning and future-upgrade variants.
const ApproachingHeadlinePrefix = "<b>🔔 Наближається відключення</b>"

// Approaching reports whether the variant is presented with an approaching
// headline at the final send-start. An empty variant is legacy work: only its
// stored headline can prove that identity, so callers pass the attempt text.
func (v PresentationVariant) Approaching(text string) bool {
	switch v {
	case VariantUpgradeFuture:
		return true
	case "":
		return len(text) >= len(ApproachingHeadlinePrefix) && text[:len(ApproachingHeadlinePrefix)] == ApproachingHeadlinePrefix
	default:
		return false
	}
}

// RequiresQualifiedFrame reports whether validated evidence requires the
// canonical qualification frame on every rendered part.
func (e PresentationEvidence) RequiresQualifiedFrame() (bool, error) {
	return evidenceQualified(e)
}
