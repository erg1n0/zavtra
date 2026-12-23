package alert

import (
	"errors"
	"fmt"
	"time"

	"energy-mk/internal/schedule/model"
	"energy-mk/internal/schedule/presentation"
	"energy-mk/internal/schedule/status"
)

// Timeline headlines use the trusted current-status circle in place of the
// compact change icon; the wording itself is the approved schedule wording.
const (
	headlineChangeTimeline  = "Змінено час відключення"
	headlineUpgradeTimeline = "Змінено графік відключень"
)

// ErrTimelineUnusable reports that a timeline cannot be rendered from trusted
// evidence. Callers suppress the attempt; no compact substitute is produced.
var ErrTimelineUnusable = errors.New("alert: timeline requires trusted evidence")

func timelineHeadline(variant PresentationVariant, circle string) (string, error) {
	if circle != "🔴" && circle != "🟡" && circle != "🟢" {
		return "", fmt.Errorf("%w: untrusted current status", ErrTimelineUnusable)
	}
	var wording string
	switch variant {
	case VariantTimingToday:
		wording = headlineChangeTimeline
	case VariantUpgradeCurrent:
		wording = headlineUpgradeTimeline
	default:
		return "", fmt.Errorf("%w: unsupported timeline variant", ErrTimelineUnusable)
	}
	return "<b>" + circle + " " + wording + "</b>", nil
}

// RenderChangeTimeline renders an urgent current-day timing change or current
// certainty upgrade through the same resolver and whole-row presentation as
// /day and the digest. Completed rows are omitted, the enclosing current row
// stays whole, and the footer is the originating journal revision time only
// when the evidence says it is known.
func RenderChangeTimeline(profile Profile, evidence PresentationEvidence, today model.Snapshot, previous *model.Snapshot, now time.Time, circle string) ([]string, error) {
	headline, err := timelineHeadline(evidence.Variant, circle)
	if err != nil {
		return nil, err
	}
	if evidence.Version != VersionedPresentation {
		return nil, fmt.Errorf("%w: unsupported evidence version", ErrTimelineUnusable)
	}
	qualified, err := evidence.RequiresQualifiedFrame()
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrTimelineUnusable, err)
	}
	if today.Stale ||
		(today.UnavailableReason != "" && !(qualified && today.UnavailableReason == "schedule_may_not_apply")) ||
		(today.State != model.StateScheduled && today.State != model.StateNoScheduledOutages) {
		return nil, fmt.Errorf("%w: current day is not published and usable", ErrTimelineUnusable)
	}
	if today.DateLabel == "" {
		return nil, fmt.Errorf("%w: missing date label", ErrTimelineUnusable)
	}
	kyiv, err := time.LoadLocation(status.KyivZone)
	if err != nil {
		return nil, fmt.Errorf("alert: load %s: %w", status.KyivZone, err)
	}
	day, err := digestDay(today, previous, profile.Queue, now)
	if err != nil {
		return nil, err
	}
	timeline := presentation.Timeline{
		Headline: headline,
		Context:  []string{digestContext(profile)},
		Header:   presentation.DayHeader(profile.Queue, "сьогодні", displayLabel(today.DateLabel)) + ":",
	}
	if evidence.FooterKnown {
		timeline.Footer = updateFooter(evidence.RevisionPublishedAt, kyiv)
	}
	for _, seg := range day.Segments {
		if seg.Position == status.PositionPast {
			continue
		}
		timeline.Rows = append(timeline.Rows, presentation.Row(presentation.Segment{
			Kind:       seg.Kind,
			StartLocal: seg.StartLocal,
			EndLocal:   seg.EndLocal,
			Certainty:  seg.Certainty,
			Position:   seg.Position,
		}))
	}
	if len(timeline.Rows) == 0 {
		sentence := digestNoRemaining
		if today.State == model.StateNoScheduledOutages {
			sentence = digestNoOutages
		}
		timeline.Rows = []string{escape(displayLabel(today.DateLabel)) + " · <b>" + escape(sentence) + "</b>"}
	}
	if qualified {
		timeline = presentation.WithQualification(timeline)
	}
	parts, err := timeline.SplitTimeline(maxDigestUTF16, "")
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrDigestTooLong, err)
	}
	return parts, nil
}

// RenderTomorrowRevision renders the owning profile's complete /tomorrow view
// for a revision: the profile's command label, dated header, shared coloured
// rows and gaps, and the command footer on the final part. Like /tomorrow, the
// footer uses the resolved view's fetch instant and is omitted only when that
// instant is unknown. It adds no revision headline, diff, or detail and never
// falls back to today's schedule when tomorrow is unusable.
func RenderTomorrowRevision(profile Profile, day status.DayView, label string, kyiv *time.Location, optional ...PresentationEvidence) ([]string, error) {
	if kyiv == nil {
		location, err := time.LoadLocation(status.KyivZone)
		if err != nil {
			return nil, fmt.Errorf("alert: load %s: %w", status.KyivZone, err)
		}
		kyiv = location
	}
	qualified := false
	if len(optional) > 0 {
		ok, err := optional[0].RequiresQualifiedFrame()
		if err != nil {
			return nil, fmt.Errorf("%w: %w", ErrTimelineUnusable, err)
		}
		qualified = ok
	}
	if label == "" || day.Label == "" || day.Stale ||
		(day.State != model.StateScheduled && day.State != model.StateNoScheduledOutages) {
		return nil, fmt.Errorf("%w: tomorrow is not published and usable", ErrTimelineUnusable)
	}
	if day.UnavailableReason != "" && !(qualified && day.UnavailableReason == "schedule_may_not_apply") {
		return nil, fmt.Errorf("%w: tomorrow is not published and usable", ErrTimelineUnusable)
	}
	header := presentation.DayHeader(profile.Queue, "завтра", day.Label)
	timeline := presentation.Timeline{Context: []string{label}, Header: header + ":"}
	timeline.Footer = updateFooter(day.Snapshot.Provenance.FetchedAt, kyiv)
	if len(day.Segments) == 0 {
		if day.State == model.StateNoScheduledOutages {
			timeline.Header += " 🟢"
		}
		timeline.Header += " " + escape(digestNoOutages) + "."
	} else {
		timeline.Rows = make([]string, 0, len(day.Segments))
		for _, seg := range day.Segments {
			timeline.Rows = append(timeline.Rows, presentation.Row(presentation.Segment{
				Kind:       seg.Kind,
				StartLocal: seg.StartLocal,
				EndLocal:   seg.EndLocal,
				Certainty:  seg.Certainty,
				Position:   seg.Position,
			}))
		}
	}
	if qualified {
		timeline = presentation.WithQualification(timeline)
	}
	parts, err := timeline.SplitTimeline(maxDigestUTF16, "")
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrDigestTooLong, err)
	}
	return parts, nil
}
