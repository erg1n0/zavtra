package alert

import (
	"context"
	"fmt"
	"time"

	"energy-mk/internal/schedule/model"
	"energy-mk/internal/schedule/presentation"
	"energy-mk/internal/schedule/status"
)

// FreezeOutcome reports how a frozen multipart group insertion decided.
type FreezeOutcome int

const (
	// FreezeInserted reports that every part was inserted pending.
	FreezeInserted FreezeOutcome = iota
	// FreezeHeld reports that every part was inserted held behind another
	// source's unresolved send.
	FreezeHeld
	// FreezeDuplicate reports that the publication identity is already
	// represented — a complete committed group, or the legacy single-part
	// key reserved in a promise-holding state — and nothing was inserted.
	FreezeDuplicate
	// FreezeSuppressed reports that another source already holds the subject
	// promise and nothing was inserted.
	FreezeSuppressed
)

// GroupIntentStore freezes one ordered multipart group atomically. The store
// derives its fixed-width per-part keys from the group key, so a
// re-evaluation can never insert duplicate parts, and an incomplete committed
// group is surfaced as an error, never silently repaired or replaced.
type GroupIntentStore interface {
	FreezeGroup(ctx context.Context, group string, parts []Intent) (FreezeOutcome, error)
}

// tompubGroupKey is the frozen multipart publication group identity. It is
// deliberately distinct from the legacy single-part `tompub|` key, whose
// reservation state decides duplicates inside the freeze.
func tompubGroupKey(profile Profile, label string) string {
	return fmt.Sprintf("tompub-group|%s|%s", keyScope(profile), label)
}

// publicationTimeline renders tomorrow's resolved day view into the
// publication alert timeline: the bold publication headline, the region and
// queue line, the dated завтра header, and the full coloured rows and gaps
// the shared day-timeline renderer produces — exactly the rows /tomorrow
// renders for the same snapshot. A published-empty day without a resolved
// segment keeps the explicit no-outages sentence, while a published-empty day
// whose trusted previous-day interval crosses Kyiv midnight renders those
// shared rows like any other day. The footer instant is the rendered
// snapshot's publication time carried on the day view; it is never the
// retrieval or send clock.
func publicationTimeline(profile Profile, day status.DayView, kyiv *time.Location) (presentation.Timeline, error) {
	if day.Stale || (day.State != model.StateScheduled && day.State != model.StateNoScheduledOutages) {
		return presentation.Timeline{}, fmt.Errorf("%w: tomorrow publication requires a published day", ErrDigestUnusable)
	}
	timeline := presentation.Timeline{
		Headline: "<b>" + escape(headlineTomorrow) + "</b>",
		Context:  []string{digestContext(profile)},
		Footer:   updateFooter(day.Snapshot.Provenance.PublishedAt, kyiv),
	}
	if len(day.Segments) == 0 {
		timeline.Rows = []string{escape(displayLabel(day.Label)) + " · <b>" + escape(digestNoOutages) + "</b>"}
		return timeline, nil
	}
	timeline.Header = presentation.DayHeader("", "завтра", day.Label) + ":"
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
	return timeline, nil
}

// RenderTomorrowPublication renders the tomorrow-publication alert as ordered
// whole-row parts from the shared day-timeline presentation. The alert keeps
// the publication headline and the region/queue line and places the
// publication-time footer once; an oversized timeline splits only at
// whole-row boundaries with a reserved (k/N) marker, repeats the frame on
// every part, and keeps the footer on the final part only. /day and /tomorrow
// fetch-time footers are untouched.
func RenderTomorrowPublication(profile Profile, day status.DayView, kyiv *time.Location) ([]string, error) {
	return RenderTomorrowPublicationLabelled(profile, day, kyiv, "")
}

// RenderTomorrowPublicationLabelled renders the same publication alert and
// splits it with label reserved inside the message bound before any part is
// formed, so a labelled test message re-splits only at whole-row boundaries
// with the (k/N) markers recomputed for the labelled shape. Production
// callers pass no label.
func RenderTomorrowPublicationLabelled(profile Profile, day status.DayView, kyiv *time.Location, label string) ([]string, error) {
	if kyiv == nil {
		location, err := time.LoadLocation(status.KyivZone)
		if err != nil {
			return nil, fmt.Errorf("alert: load %s: %w", status.KyivZone, err)
		}
		kyiv = location
	}
	timeline, err := publicationTimeline(profile, day, kyiv)
	if err != nil {
		return nil, err
	}
	parts, err := timeline.SplitTimeline(maxDigestUTF16, label)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrDigestTooLong, err)
	}
	return parts, nil
}

// freezePublication freezes an oversized publication as one atomic ordered
// group at the group key. A collaborator without group support fails closed:
// a multipart publication must never degrade into one oversized message or a
// compact substitute. The store decides duplicates, the legacy-key
// reservation, and cross-source suppression; the evaluator only maps the
// outcome onto the run report.
func (e *Evaluator) freezePublication(ctx context.Context, profile Profile, label string, base Payload, parts []string, notBefore, expiresAt, now time.Time, report *Report) error {
	groups, ok := e.intents.(GroupIntentStore)
	if !ok {
		return failStage("freeze tomorrow publication", fmt.Errorf("multipart publication requires a group intent store"))
	}
	intents := make([]Intent, 0, len(parts))
	for index, text := range parts {
		payload := base
		payload.Text = text
		payload.PartIndex = index + 1
		payload.PartCount = len(parts)
		intent, err := newIntent(profile, KindTomorrowPublication, tompubGroupKey(profile, label), payload, notBefore, expiresAt, now)
		if err != nil {
			return failStage("build tomorrow publication part", err)
		}
		intents = append(intents, intent)
	}
	outcome, err := groups.FreezeGroup(ctx, tompubGroupKey(profile, label), intents)
	if err != nil {
		return failStage("freeze tomorrow publication group", err)
	}
	switch outcome {
	case FreezeInserted, FreezeHeld:
		report.Created += len(intents)
	case FreezeDuplicate, FreezeSuppressed:
		// The publication identity is already represented or held by another
		// source's promise: no row was created and the run stays silent.
	}
	return nil
}
