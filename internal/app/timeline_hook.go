package app

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"html"

	"energy-mk/internal/alert"
	"energy-mk/internal/delivery"
	"energy-mk/internal/schedule/model"
	"energy-mk/internal/schedule/presentation"
	"energy-mk/internal/schedule/status"
	"energy-mk/internal/store"
)

// timelineHook implements delivery's final-time presentation seam. It reads
// only durable evidence through the caller's transaction and never fetches
// schedule data from the network.
type timelineHook struct {
	pipeline  *Pipeline
	schedules *scheduleValidity
}

var _ delivery.TimelineHook = (*timelineHook)(nil)

// errTimelinePolicyMismatch marks frozen policy evidence that no longer matches
// the live shared decision. A frozen part is incompatible (Changed), while
// root preparation suppresses without rewriting.
var errTimelinePolicyMismatch = errors.New("app: frozen policy evidence conflicts with live decision")

// timelineFrozenContext is the complete context every tail needs to re-render
// its own part at a later send-start without trusting translated text.
type timelineFrozenContext struct {
	RootKey        string                    `json:"root_key"`
	Variant        alert.PresentationVariant `json:"variant"`
	Index          int                       `json:"index"`
	ProfileID      string                    `json:"profile_id"`
	Region         model.RegionID            `json:"region"`
	Operator       model.OperatorID          `json:"operator"`
	Queue          model.QueueKey            `json:"queue"`
	Source         model.SourceID            `json:"source"`
	SourceEpoch    int64                     `json:"source_epoch"`
	DateLabel      string                    `json:"date_label"`
	SnapshotID     string                    `json:"snapshot_id"`
	SnapshotDigest string                    `json:"snapshot_digest"`
	PreviousDigest string                    `json:"previous_digest,omitempty"`
	Circle         string                    `json:"circle"`
	AlertEnabled   bool                      `json:"alert_enabled"`
	OutputDigest   string                    `json:"output_digest"`
}

// timelineTailPayload keeps the root's payload contract and adds only the
// root identity and frozen context required for tail revalidation.
type timelineTailPayload struct {
	bridgedPayload
	FrozenRoot string                 `json:"frozen_root"`
	Timeline   *timelineFrozenContext `json:"timeline_frozen,omitempty"`
}

type timelineAttempt struct {
	parts   []string
	context timelineFrozenContext
}

func (h *timelineHook) PrepareTimeline(ctx context.Context, tx *sql.Tx, request delivery.TimelinePrepareRequest) (delivery.TimelinePrepare, error) {
	stored, unavailable, err := decodeTimelinePayload(request.RawPayload)
	if err != nil || unavailable {
		return delivery.TimelinePrepare{Suppress: true, Reason: "timeline_evidence_unavailable"}, err
	}
	attempt, unavailable, err := h.render(ctx, tx, request, stored)
	if errors.Is(err, errTimelinePolicyMismatch) {
		return delivery.TimelinePrepare{Suppress: true, Reason: "timeline_evidence_unavailable"}, nil
	}
	if unavailable {
		return delivery.TimelinePrepare{Suppress: true, Reason: "timeline_evidence_unavailable"}, nil
	}
	if err != nil {
		return delivery.TimelinePrepare{}, err
	}
	if !attempt.context.AlertEnabled {
		return delivery.TimelinePrepare{Suppress: true, Reason: "timeline_alert_disabled"}, nil
	}
	root := request.RootKey
	if root == "" {
		root = request.IntentKey
	}
	var expiresAt string
	if err := tx.QueryRowContext(ctx, `SELECT expires_at FROM intents WHERE dedup_key=?`, root).Scan(&expiresAt); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return delivery.TimelinePrepare{Suppress: true, Reason: "timeline_root_missing"}, nil
		}
		return delivery.TimelinePrepare{}, fmt.Errorf("app: read timeline root expiry: %w", store.Translate(err))
	}
	group := delivery.FrozenTimelineGroup(root, string(stored.Presentation.Variant))
	if group == "" {
		return delivery.TimelinePrepare{Suppress: true, Reason: "timeline_variant_unsupported"}, nil
	}
	now := request.Now.UTC()
	tail := make([]store.FrozenIntent, 0, len(attempt.parts)-1)
	for index, text := range attempt.parts[1:] {
		context := attempt.context
		context.Index = index + 1
		payload := stored
		payload.Payload.Text = text
		encoded, err := json.Marshal(timelineTailPayload{
			bridgedPayload: payload,
			FrozenRoot:     root,
			Timeline:       &context,
		})
		if err != nil {
			return delivery.TimelinePrepare{}, fmt.Errorf("app: encode timeline tail: %w", err)
		}
		digest := sha256.Sum256(encoded)
		tail = append(tail, store.FrozenIntent{
			IntentID:         rand.Text(),
			DeliveryID:       rand.Text(),
			UserID:           int64(request.UserID),
			ChatID:           int64(request.ChatID),
			SourceID:         string(request.SourceID),
			SourceEpoch:      context.SourceEpoch,
			ProfileID:        request.ProfileID,
			Kind:             request.Kind,
			Payload:          string(encoded),
			PayloadHash:      hex.EncodeToString(digest[:]),
			NotBefore:        formatTime(now),
			ExpiresAt:        expiresAt,
			CreatedAt:        formatTime(now),
			ProvenanceOrigin: "payload",
		})
	}
	return delivery.TimelinePrepare{Text: attempt.parts[0], Group: group, Tail: tail}, nil
}

func (h *timelineHook) CheckFrozenTimeline(ctx context.Context, tx *sql.Tx, request delivery.FrozenTimelineRequest) (delivery.FrozenTimelineVerdict, error) {
	var tail timelineTailPayload
	if err := json.Unmarshal([]byte(request.RawPayload), &tail); err != nil {
		return delivery.FrozenTimelineVerdict{Unavailable: true}, nil
	}
	stored := tail.bridgedPayload
	if err := validateStoredPresentation([]byte(request.RawPayload)); err != nil {
		return delivery.FrozenTimelineVerdict{Unavailable: true}, nil
	}
	if tail.Timeline == nil || tail.FrozenRoot == "" || tail.FrozenRoot != request.RootKey {
		return delivery.FrozenTimelineVerdict{Changed: true}, nil
	}
	if want := delivery.FrozenTimelineGroup(request.RootKey, string(tail.Timeline.Variant)); want == "" || want != request.Group {
		return delivery.FrozenTimelineVerdict{Changed: true}, nil
	}
	prepare := delivery.TimelinePrepareRequest{
		IntentKey: request.IntentKey, RootKey: request.RootKey, Kind: request.Kind,
		ProfileID: request.ProfileID, SourceID: request.SourceID, RawPayload: request.RawPayload,
		UserID: request.UserID, ChatID: request.ChatID, Now: request.Now,
	}
	attempt, unavailable, err := h.render(ctx, tx, prepare, stored)
	if errors.Is(err, errTimelinePolicyMismatch) {
		return delivery.FrozenTimelineVerdict{Changed: true}, nil
	}
	if unavailable {
		return delivery.FrozenTimelineVerdict{Unavailable: true}, nil
	}
	if err != nil {
		return delivery.FrozenTimelineVerdict{}, err
	}
	frozen := *tail.Timeline
	expected := attempt.context
	expected.Index = frozen.Index
	if frozen.Index <= 0 || frozen.Index >= len(attempt.parts) ||
		frozen != expected || stored.Payload.Text != attempt.parts[frozen.Index] {
		return delivery.FrozenTimelineVerdict{Changed: true}, nil
	}
	return delivery.FrozenTimelineVerdict{}, nil
}

// decodeTimelinePayload accepts only versioned, validated presentation
// evidence. Missing evidence is expected legacy work, never a timeline.
func decodeTimelinePayload(raw string) (bridgedPayload, bool, error) {
	var stored bridgedPayload
	if err := json.Unmarshal([]byte(raw), &stored); err != nil {
		return stored, true, nil
	}
	if err := validateStoredPresentation([]byte(raw)); err != nil {
		return stored, true, nil
	}
	if stored.Presentation == nil || *stored.Presentation == (alert.PresentationEvidence{}) {
		return stored, true, nil
	}
	switch stored.Presentation.Variant {
	case alert.VariantTimingToday, alert.VariantUpgradeCurrent, alert.VariantTomorrowRevision:
	default:
		return stored, true, nil
	}
	return stored, false, nil
}

// render re-resolves all trusted inputs through the caller's transaction and
// returns both the complete split output and the context that freezes it.
func (h *timelineHook) render(ctx context.Context, tx *sql.Tx, request delivery.TimelinePrepareRequest, stored bridgedPayload) (timelineAttempt, bool, error) {
	var unusable timelineAttempt
	if h.pipeline != nil {
		ctx = h.pipeline.gateSvitloRead(ctx, tx)
	} else {
		ctx = withSvitloReadGate(ctx, false, 0)
	}
	profile, found, err := loadAlertProfileTx(ctx, tx, request.ProfileID)
	if err != nil {
		return unusable, false, err
	}
	if !found || profile.UserID != request.UserID {
		return unusable, true, nil
	}
	validation, err := h.schedules.ValidateScheduleDate(ctx, tx, request.ProfileID, request.SourceID, stored.Payload.DateLabel, request.Now)
	if err != nil {
		return unusable, false, err
	}
	if !validation.Usable || !delivery.ValidStatusCircle(validation.StatusIcon) {
		return unusable, true, nil
	}
	snapshots, err := h.pipeline.loadSnapshotsReader(ctx, tx, profile.Region, profile.Operator, profile.Queue)
	if err != nil {
		return unusable, false, err
	}
	emergency, err := newEmergencyEvidenceSource(h.pipeline.db, h.pipeline.clock, h.pipeline.thresholds.FetchRecency).
		forScopeReader(ctx, tx, profile.Region)
	if err != nil {
		return unusable, false, err
	}
	resolver, err := status.New(previewClock(request.Now))
	if err != nil {
		return unusable, false, err
	}
	trustState := emergencyTrustState(profile.Region, emergency)
	evidence := *stored.Presentation
	enabled, err := timelineAlertEnabled(ctx, tx, profile.ID, evidence.Variant)
	if err != nil {
		return unusable, false, err
	}
	root := request.RootKey
	if root == "" {
		root = request.IntentKey
	}
	attempt := timelineAttempt{context: timelineFrozenContext{
		RootKey:      root,
		Variant:      evidence.Variant,
		ProfileID:    profile.ID,
		Region:       profile.Region,
		Operator:     profile.Operator,
		Queue:        profile.Queue,
		Source:       model.SourceID(validation.SourceID),
		DateLabel:    stored.Payload.DateLabel,
		Circle:       validation.StatusIcon,
		AlertEnabled: enabled,
	}}
	epoch, err := activationEpoch(ctx, tx, profile.ID, string(validation.SourceID))
	if err != nil {
		return unusable, false, err
	}
	attempt.context.SourceEpoch = epoch

	switch evidence.Variant {
	case alert.VariantTomorrowRevision:
		day := resolver.Tomorrow(snapshots, profile.Queue)
		decision := status.DayDecision(day, trustState)
		if stored.Payload.DateLabel != resolver.TomorrowLabel() ||
			day.Stale || (day.State != model.StateScheduled && day.State != model.StateNoScheduledOutages) {
			return unusable, true, nil
		}
		if !timelinePolicyAllows(evidence, decision) {
			return unusable, false, errTimelinePolicyMismatch
		}
		snapshot, ok := timelineSnapshot(snapshots, day.Snapshot)
		if !ok {
			return unusable, true, nil
		}
		previous, err := h.pipeline.loadPreviousDaySnapshot(ctx, tx, snapshot)
		if err != nil {
			return unusable, false, err
		}
		if previous != nil {
			attempt.context.PreviousDigest = previous.Provenance.Digest
		}
		label := "<b>" + html.EscapeString(profile.ProfileLabel) + "</b>"
		attempt.parts, err = alert.RenderTomorrowRevision(profile, day, label, kyivLocation(), evidence)
		if err != nil {
			if errors.Is(err, alert.ErrTimelineUnusable) {
				return unusable, true, nil
			}
			return unusable, false, err
		}
		attempt.context.DateLabel = day.Label
		attempt.context.SnapshotID = snapshot.ID
		attempt.context.SnapshotDigest = snapshot.Provenance.Digest
	case alert.VariantTimingToday, alert.VariantUpgradeCurrent:
		day := resolver.Today(snapshots, profile.Queue)
		decision := status.DayDecision(day, trustState)
		if day.Stale || (day.State != model.StateScheduled && day.State != model.StateNoScheduledOutages) {
			return unusable, true, nil
		}
		if !timelinePolicyAllows(evidence, decision) {
			return unusable, false, errTimelinePolicyMismatch
		}
		today, ok := timelineSnapshot(snapshots, day.Snapshot)
		if !ok {
			return unusable, true, nil
		}
		previous, err := h.pipeline.loadPreviousDaySnapshot(ctx, tx, today)
		if err != nil {
			return unusable, false, err
		}
		attempt.parts, err = alert.RenderChangeTimeline(profile, evidence, today, previous, request.Now, validation.StatusIcon)
		if err != nil {
			if errors.Is(err, alert.ErrTimelineUnusable) {
				return unusable, true, nil
			}
			return unusable, false, err
		}
		attempt.context.DateLabel = today.DateLabel
		attempt.context.SnapshotID = today.ID
		attempt.context.SnapshotDigest = today.Provenance.Digest
		if previous != nil {
			attempt.context.PreviousDigest = previous.Provenance.Digest
		}
	default:
		return unusable, true, nil
	}
	if len(attempt.parts) == 0 || attempt.context.SnapshotDigest == "" {
		return unusable, true, nil
	}
	attempt.context.OutputDigest = timelineOutputDigest(attempt.parts)
	return attempt, false, nil
}

// timelinePolicyAllows proves the frozen policy evidence matches the live
// shared day decision. Qualified and trusted decisions never share a body.
func timelinePolicyAllows(evidence alert.PresentationEvidence, decision status.Decision) bool {
	switch decision.Mode {
	case status.ModeTrusted:
		return (evidence.PolicyMode == "" || evidence.PolicyMode == status.ModeTrusted) &&
			(evidence.PolicyReason == "" || evidence.PolicyReason == status.QualificationNone) &&
			evidence.QualificationFrame == ""
	case status.ModeQualified:
		return evidence.PolicyMode == status.ModeQualified &&
			evidence.PolicyReason == decision.Reason &&
			evidence.QualificationFrame == presentation.QualificationFrameID
	default:
		return false
	}
}

func timelineAlertEnabled(ctx context.Context, tx *sql.Tx, profileID string, variant alert.PresentationVariant) (bool, error) {
	var change, tomorrowRevision int
	err := tx.QueryRowContext(ctx, `SELECT alert_change, alert_tomorrow_revision FROM profiles WHERE id=? AND active=1`, profileID).
		Scan(&change, &tomorrowRevision)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("app: read timeline alert settings: %w", store.Translate(err))
	}
	switch variant {
	case alert.VariantTimingToday, alert.VariantUpgradeCurrent:
		return change == 1, nil
	case alert.VariantTomorrowRevision:
		return tomorrowRevision == 1, nil
	default:
		return false, nil
	}
}

func timelineOutputDigest(parts []string) string {
	digest := sha256.New()
	for _, part := range parts {
		fmt.Fprintf(digest, "%d:", len(part))
		_, _ = digest.Write([]byte(part))
	}
	return hex.EncodeToString(digest.Sum(nil))
}

func timelineSnapshot(snapshots []model.Snapshot, ref model.SnapshotRef) (model.Snapshot, bool) {
	if ref.ID == "" {
		return model.Snapshot{}, false
	}
	for _, snapshot := range snapshots {
		if snapshot.ID == ref.ID && snapshot.DateLabel == ref.DateLabel &&
			snapshot.Provenance == ref.Provenance {
			return snapshot, true
		}
	}
	return model.Snapshot{}, false
}
