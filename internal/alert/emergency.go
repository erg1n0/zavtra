package alert

import (
	"context"
	"time"

	"energy-mk/internal/schedule/model"
	"energy-mk/internal/schedule/status"
)

// MykolaivRegion is the only region with an official GAV/SGAV emergency
// evidence feed. Dnipro keeps its existing source-scoped rules.
const MykolaivRegion model.RegionID = "mykolaiv"

// EmergencyHeadline is the approved headline of the single regional warning.
const EmergencyHeadline = "⚠️ Надзвичайна ситуація"

// emergencyNotice is the only claim a warning makes: the validated catalogue
// observation marks an active GAV/SGAV queue. It never names a GPV queue,
// claims a suspended schedule or measured power, or asserts an all-clear.
const emergencyNotice = "Позначено активну чергу GAV/SGAV."

// EmergencyWarningTTL bounds how long a newly observed warning may be
// delivered. Delivery still applies the profile and emergency-bypass gates.
const EmergencyWarningTTL = time.Hour

// EmergencyState is the effective regional emergency evidence state.
type EmergencyState string

const (
	EmergencyUnknown EmergencyState = "unknown"
	EmergencyActive  EmergencyState = "active"
	EmergencyClear   EmergencyState = "clear"
)

// EmergencyEvidence is the effective regional evidence for one profile's
// source scope. EpisodeID identifies the active episode and is empty otherwise.
type EmergencyEvidence struct {
	State     EmergencyState
	EpisodeID string
}

// EmergencySource supplies the effective regional emergency evidence for a
// profile. Unknown is the fail-closed answer for missing or unusable evidence.
type EmergencySource interface {
	EmergencyEvidence(ctx context.Context, profile Profile) (EmergencyEvidence, error)
}

// SetEmergencySource attaches the optional emergency evidence reader. Without
// it no emergency warning is produced and existing behavior is unchanged.
func (e *Evaluator) SetEmergencySource(source EmergencySource) { e.emergency = source }

// emergencyEvidence reads the effective evidence and fails closed: a malformed
// active observation without an episode identity is treated as unknown, so no
// warning is fabricated.
func (e *Evaluator) emergencyEvidence(ctx context.Context, profile Profile) (EmergencyEvidence, error) {
	if e.emergency == nil || profile.Region != MykolaivRegion {
		return EmergencyEvidence{State: EmergencyUnknown}, nil
	}
	evidence, err := e.emergency.EmergencyEvidence(ctx, profile)
	if err != nil {
		return EmergencyEvidence{}, failStage("load emergency evidence", err)
	}
	switch evidence.State {
	case EmergencyActive:
		if evidence.EpisodeID == "" {
			return EmergencyEvidence{State: EmergencyUnknown}, nil
		}
		return evidence, nil
	case EmergencyClear, EmergencyUnknown:
		return EmergencyEvidence{State: evidence.State}, nil
	default:
		return EmergencyEvidence{State: EmergencyUnknown}, nil
	}
}

// emergencyBlocks reports whether normal schedule notifications must be
// suppressed for this profile. It fails closed only when an evidence reader is
// configured: active and unresolved (unknown) evidence blocks every Mykolaiv
// queue, while Dnipro keeps its existing source-local rules. A verified clear
// releases the gate.
func (e *Evaluator) emergencyBlocks(profile Profile, evidence EmergencyEvidence) bool {
	if e.emergency == nil || profile.Region != MykolaivRegion {
		return false
	}
	return evidence.State == EmergencyActive
}

// emergencyDecisionState maps alert evidence onto the shared status policy
// input. Unresolved or unknown Mykolaiv evidence qualifies permitted intents
// instead of blocking every schedule intent; active evidence still wins.
func emergencyDecisionState(profile Profile, configured bool, evidence EmergencyEvidence) status.EmergencyState {
	if !configured || profile.Region != MykolaivRegion {
		return status.EmergencyNotApplicable
	}
	switch evidence.State {
	case EmergencyActive:
		return status.EmergencyActive
	case EmergencyClear:
		return status.EmergencyClear
	default:
		return status.EmergencyUnresolved
	}
}

// emergencyWarning enqueues the single regional warning for an active episode.
// The dedup key is scoped to the profile and the episode identity, so repeated
// polls and an immediate refresh never create a second warning, while a
// verified clear followed by a new active observation does.
func (e *Evaluator) emergencyWarning(ctx context.Context, profile Profile, evidence EmergencyEvidence, now time.Time, report *Report) error {
	if evidence.State != EmergencyActive || evidence.EpisodeID == "" {
		return nil
	}
	payload := Payload{
		Region:           profile.Region,
		Operator:         profile.Operator,
		Source:           profile.Source,
		EmergencyEpisode: evidence.EpisodeID,
		Emergency:        true,
		Text:             renderEmergencyWarning(profile),
	}
	key := emergencyWarningKey(profile, evidence.EpisodeID)
	return e.enqueue(ctx, profile, KindEmergencyWarning, key, payload, now, now.Add(EmergencyWarningTTL), now, report)
}

// emergencyWarningKey is deterministic per profile and episode.
func emergencyWarningKey(profile Profile, episode string) string {
	return "emerg|" + keyScope(profile) + "|" + episode
}

// renderEmergencyWarning builds the regional warning. It contains no queue
// attribution and no current-status emoji beyond the approved warning headline.
func renderEmergencyWarning(profile Profile) string {
	return "<b>" + escape(EmergencyHeadline) + "</b>\n" +
		escape(regionLabel(profile)) + "\n" +
		escape(emergencyNotice)
}

// SetEmergencySource attaches the optional regional evidence reader for batch
// generation and digest reservation.
func (b *BatchEngine) SetEmergencySource(source EmergencySource) { b.emergency = source }

// emergencyBlocked reports whether normal batch generation must stop for this
// profile. Active and unresolved evidence blocks every Mykolaiv queue, while
// Dnipro keeps its source-local rules and a verified clear releases the gate.
func (b *BatchEngine) emergencyBlocked(ctx context.Context, profile Profile) (bool, error) {
	if b.emergency == nil || profile.Region != MykolaivRegion {
		return false, nil
	}
	evidence, err := b.emergency.EmergencyEvidence(ctx, profile)
	if err != nil {
		return false, failStage("load emergency evidence", err)
	}
	return evidence.State == EmergencyActive, nil
}

func (b *BatchEngine) emergencyDecision(ctx context.Context, profile Profile) (status.EmergencyState, error) {
	if b.emergency == nil || profile.Region != MykolaivRegion {
		return status.EmergencyNotApplicable, nil
	}
	evidence, err := b.emergency.EmergencyEvidence(ctx, profile)
	if err != nil {
		return "", failStage("load emergency evidence", err)
	}
	return emergencyDecisionState(profile, true, evidence), nil
}
