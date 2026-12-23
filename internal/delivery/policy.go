package delivery

import (
	"errors"
	"fmt"
	"time"

	"energy-mk/internal/alert"
	"energy-mk/internal/schedule/presentation"
	"energy-mk/internal/schedule/status"
)

// CheckPresentationPolicy applies the live shared policy decision to an intent
// and its immutable frozen evidence. A deterministic refusal is returned as a
// *PolicyRefusalError matched by its sentinel cause. Malformed durable policy
// evidence and malformed validation values remain evaluation errors.
func CheckPresentationPolicy(intent alert.Intent, payload alert.Payload, evidence alert.PresentationEvidence, validation ScheduleValidation, frozenText string, now time.Time) error {
	decision, err := validation.Decision()
	if err != nil {
		return fmt.Errorf("delivery: evaluate policy decision: %w", err)
	}
	requiresFrame, err := evidence.RequiresQualifiedFrame()
	if err != nil {
		return fmt.Errorf("%w: %w", ErrMalformedPolicyEvidence, err)
	}
	switch decision.Mode {
	case status.ModeQualified:
		if payload.Kind == "" {
			payload.Kind = intent.Kind
		}
		if !alert.QualifiedIntentAllowed(intent, payload, now) {
			return &PolicyRefusalError{
				Mode: decision.Mode, Reason: decision.Reason,
				Failure: ScheduleFailureQualification, Err: ErrQualificationNotAllowed,
			}
		}
		if !requiresFrame || evidence.PolicyMode != status.ModeQualified ||
			evidence.PolicyReason != decision.Reason ||
			evidence.QualificationFrame != presentation.QualificationFrameID {
			return &PolicyRefusalError{
				Mode: decision.Mode, Reason: decision.Reason,
				Failure: ScheduleFailureQualification, Err: ErrQualificationEvidence,
			}
		}
		if frozenText != "" && !presentation.HasQualificationFrameText(frozenText) {
			return &PolicyRefusalError{
				Mode: decision.Mode, Reason: decision.Reason,
				Failure: ScheduleFailureQualification, Err: ErrQualificationFrame,
			}
		}
		return nil
	case status.ModeTrusted:
		if requiresFrame || evidence.PolicyMode == status.ModeQualified ||
			presentation.HasQualificationFrameText(frozenText) {
			return &PolicyRefusalError{
				Mode: decision.Mode, Reason: decision.Reason,
				Failure: ScheduleFailureQualification, Err: ErrQualificationFrame,
			}
		}
		if evidence.PolicyMode != "" && evidence.PolicyMode != status.ModeTrusted {
			return &PolicyRefusalError{
				Mode: decision.Mode, Reason: decision.Reason,
				Failure: ScheduleFailureQualification, Err: ErrQualificationEvidence,
			}
		}
		return nil
	default:
		// Emergency, unavailable and historical values must already fail the
		// schedule validation gate; if supplied as usable they are refused.
		return &PolicyRefusalError{
			Mode: decision.Mode, Reason: decision.Reason,
			Failure: ScheduleFailureQualification, Err: ErrQualificationNotAllowed,
		}
	}
}

// principalPolicyFailure extracts a deterministic policy refusal and its
// bounded schedule failure category.
func principalPolicyFailure(err error) (ScheduleFailure, error, bool) {
	var refusal *PolicyRefusalError
	if errors.As(err, &refusal) && refusal != nil {
		failure := refusal.Failure
		if failure == "" {
			failure = ScheduleFailureQualification
		}
		return failure, refusal, true
	}
	return "", err, false
}
