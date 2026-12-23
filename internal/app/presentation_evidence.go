package app

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"time"

	"energy-mk/internal/alert"
	"energy-mk/internal/schedule/model"
	"energy-mk/internal/schedule/presentation"
	"energy-mk/internal/schedule/status"
)

// ErrPresentationEvidence reports an urgent change whose original provenance
// cannot be proved from durable data. Such work is never silently downgraded
// to compact text or given a fabricated publication time.
var ErrPresentationEvidence = errors.New("app: insufficient presentation evidence")

// presentationReader is satisfied by both the database and a transaction, so
// evidence can be read in the same transaction that stores the intent.
type presentationReader interface {
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}

// presentationEvidence derives versioned, structured evidence from the
// semantic fields of an intent and the journal revision that generated it.
// It never inspects translated text, changes an intent key or rewrites its
// frozen body. Non-urgent kinds and legacy rows without provenance keep their
// existing presentation and carry no variant.
func presentationEvidence(ctx context.Context, reader presentationReader, intent alert.Intent) (alert.PresentationEvidence, error) {
	var payload alert.Payload
	if err := json.Unmarshal(intent.Payload, &payload); err != nil {
		return alert.PresentationEvidence{}, fmt.Errorf("app: decode presentation payload: %w", err)
	}
	variant, err := presentationVariant(intent, payload)
	if err != nil {
		return alert.PresentationEvidence{}, err
	}
	policy := intent.Presentation
	if policy != (alert.PresentationEvidence{}) {
		if err := validateEvidencePolicy(policy); err != nil {
			return alert.PresentationEvidence{}, fmt.Errorf("%w: %v", ErrPresentationEvidence, err)
		}
		if policy.PolicyMode == status.ModeQualified {
			now := intent.CreatedAt
			if now.IsZero() {
				now = intent.PlannedFacts.PlannedAt
			}
			if !alert.QualifiedIntentAllowed(intent, payload, now) {
				return alert.PresentationEvidence{}, fmt.Errorf("%w: %s", alert.ErrQualifiedIntentNotAllowed, intent.DedupKey)
			}
			if !presentation.HasQualificationFrameText(payload.Text) {
				return alert.PresentationEvidence{}, fmt.Errorf("%w: %s qualified body lacks canonical frame", ErrPresentationEvidence, intent.DedupKey)
			}
		}
	}
	if variant == "" && policy == (alert.PresentationEvidence{}) {
		return alert.PresentationEvidence{}, nil
	}
	evidence := alert.PresentationEvidence{
		Version:            alert.VersionedPresentation,
		Variant:            variant,
		PolicyMode:         policy.PolicyMode,
		PolicyReason:       policy.PolicyReason,
		QualificationFrame: policy.QualificationFrame,
	}
	if variant == "" {
		return evidence, nil
	}
	facts := intent.PlannedFacts
	if facts.RevisionID == "" {
		return alert.PresentationEvidence{}, fmt.Errorf("%w: %s has no journal revision", ErrPresentationEvidence, intent.DedupKey)
	}
	seq, err := strconv.ParseInt(facts.RevisionID, 10, 64)
	if err != nil || seq <= 0 {
		return alert.PresentationEvidence{}, fmt.Errorf("%w: %s has invalid journal revision", ErrPresentationEvidence, intent.DedupKey)
	}
	var publishedAt sql.NullString
	err = reader.QueryRowContext(ctx, `
SELECT published_at FROM publication_journal
WHERE seq=? AND source=? AND region=? AND operator=? AND queue=? AND date_label=?`,
		seq, facts.Source, facts.Region, facts.Operator, facts.Queue, facts.Date).Scan(&publishedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return alert.PresentationEvidence{}, fmt.Errorf("%w: %s journal revision %d is missing", ErrPresentationEvidence, intent.DedupKey, seq)
	}
	if err != nil {
		return alert.PresentationEvidence{}, fmt.Errorf("app: read revision publication: %w", err)
	}
	published := time.Time{}
	known := false
	if publishedAt.Valid {
		published = parseTime(publishedAt.String)
		known = !published.IsZero()
	}
	evidence.RevisionID = facts.RevisionID
	evidence.RevisionPublishedAt = published
	evidence.FooterKnown = known
	return evidence, nil
}

// presentationVariant classifies the urgent variants from semantic change
// fields and the plan time. Unknown or ambiguous changes stay empty: they keep
// their existing compact presentation and are never guessed into a timeline.
func presentationVariant(intent alert.Intent, payload alert.Payload) (alert.PresentationVariant, error) {
	switch intent.Kind {
	case alert.KindTomorrowRevision:
		if payload.DateLabel == "" {
			return "", fmt.Errorf("%w: tomorrow revision has no date", ErrPresentationEvidence)
		}
		return alert.VariantTomorrowRevision, nil
	case alert.KindChange:
		// Legacy change rows without interval or date carry no unambiguous
		// semantic evidence; they keep their historical presentation.
		if payload.Primary == nil || payload.Primary.Start.IsZero() || payload.DateLabel == "" {
			return "", nil
		}
		decided := intent.CreatedAt
		if decided.IsZero() {
			decided = intent.NotBefore
		}
		if decided.IsZero() {
			return "", fmt.Errorf("%w: change has no plan instant", ErrPresentationEvidence)
		}
		switch payload.Change {
		case string(status.ChangeCertainty):
			if variant, ok := certaintyUpgradeVariant(payload, decided); ok {
				return variant, nil
			}
			return "", nil
		case string(status.ChangeRescheduled):
			// A timing change moves the start, the end, or both; an unchanged
			// full interval is not a timing revision.
			if payload.Previous == nil ||
				(payload.Previous.Start.Equal(payload.Primary.Start) && payload.Previous.End.Equal(payload.Primary.End)) {
				return "", nil
			}
			// A combined timing and certainty edit follows the certainty
			// upgrade classification, including a future approaching form.
			if variant, ok := certaintyUpgradeVariant(payload, decided); ok {
				return variant, nil
			}
			// Only an already-current or imminent change on today's own date
			// is urgent; distant future timing edits defer to the digest.
			if !payload.Primary.Start.Before(decided.Add(time.Hour)) ||
				payload.DateLabel != decided.In(kyivLocation()).Format("2006-01-02") ||
				!decided.Before(payload.Primary.End) {
				return "", nil
			}
			return alert.VariantTimingToday, nil
		default:
			return "", nil
		}
	default:
		return "", nil
	}
}

func certaintyUpgradeVariant(payload alert.Payload, decided time.Time) (alert.PresentationVariant, bool) {
	if payload.CertaintyFrom != model.CertaintyPossible || payload.CertaintyTo != model.CertaintyDefinite ||
		payload.Primary == nil || payload.Primary.Certainty != model.CertaintyDefinite {
		return "", false
	}
	if payload.Primary.Start.After(decided) {
		return alert.VariantUpgradeFuture, true
	}
	if decided.Before(payload.Primary.End) {
		return alert.VariantUpgradeCurrent, true
	}
	return "", true
}

// presentationPointer keeps legacy rows byte-compatible: a payload with no
// urgent evidence has no presentation key at all.
func presentationPointer(evidence alert.PresentationEvidence) *alert.PresentationEvidence {
	if evidence == (alert.PresentationEvidence{}) {
		return nil
	}
	return &evidence
}

// validateStoredPresentation fails closed on malformed or insufficient
// versioned evidence read back from an intent row. A legacy payload with no
// presentation field remains valid and keeps its historical presentation.
func validateStoredPresentation(raw []byte) error {
	if len(raw) == 0 || !json.Valid(raw) {
		return fmt.Errorf("%w: invalid intent payload", ErrPresentationEvidence)
	}
	var stored struct {
		Text         string                      `json:"text"`
		Presentation *alert.PresentationEvidence `json:"presentation,omitempty"`
	}
	if err := json.Unmarshal(raw, &stored); err != nil {
		return fmt.Errorf("app: decode stored presentation: %w", err)
	}
	if stored.Presentation == nil {
		return nil
	}
	evidence := *stored.Presentation
	if evidence == (alert.PresentationEvidence{}) {
		return nil
	}
	if evidence.Version != alert.VersionedPresentation {
		return fmt.Errorf("%w: unsupported evidence version %d", ErrPresentationEvidence, evidence.Version)
	}
	switch evidence.Variant {
	case "", alert.VariantTimingToday, alert.VariantUpgradeFuture, alert.VariantUpgradeCurrent, alert.VariantTomorrowRevision:
	default:
		return fmt.Errorf("%w: unknown presentation variant", ErrPresentationEvidence)
	}
	if evidence.Variant != "" && evidence.RevisionID == "" {
		return fmt.Errorf("%w: variant without revision identity", ErrPresentationEvidence)
	}
	if evidence.FooterKnown && evidence.RevisionPublishedAt.IsZero() {
		return fmt.Errorf("%w: known footer without publication time", ErrPresentationEvidence)
	}
	if err := validateEvidencePolicy(evidence); err != nil {
		return fmt.Errorf("%w: %v", ErrPresentationEvidence, err)
	}
	if evidence.PolicyMode == status.ModeQualified && !presentation.HasQualificationFrameText(stored.Text) {
		return fmt.Errorf("%w: qualified stored body lacks canonical frame", ErrPresentationEvidence)
	}
	return nil
}

// validateEvidencePolicy enforces the optional policy evidence contract:
// absent fields are legacy, qualified requires ModeQualified with an approved
// reason and QualificationFrameID, and non-qualified modes carry no reason or
// frame. No absent field is ever treated as implicit qualification.
func validateEvidencePolicy(evidence alert.PresentationEvidence) error {
	mode, reason, frame := evidence.PolicyMode, evidence.PolicyReason, evidence.QualificationFrame
	if mode == "" && reason == "" && frame == "" {
		return nil
	}
	if mode == "" {
		return errors.New("qualification fields without policy mode")
	}
	if mode == status.ModeQualified {
		if reason == "" || frame == "" {
			return errors.New("incomplete qualified policy evidence")
		}
		if frame != presentation.QualificationFrameID {
			return errors.New("incompatible qualification frame")
		}
		switch reason {
		case status.QualificationUnresolvedRegionalEvidence, status.QualificationApplicabilityAdvisory:
		default:
			return errors.New("unapproved qualification reason")
		}
		return nil
	}
	switch mode {
	case status.ModeTrusted, status.ModeHistorical, status.ModeEmergency, status.ModeUnavailable:
	default:
		return errors.New("unknown policy mode")
	}
	if reason != "" || frame != "" {
		return errors.New("non-qualified evidence carries qualification fields")
	}
	return nil
}
