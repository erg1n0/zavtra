package alert

import (
	"fmt"
	"time"

	"energy-mk/internal/schedule/model"
	"energy-mk/internal/schedule/presentation"
	"energy-mk/internal/schedule/status"
)

// digestClock fixes the resolver calendar at one explicit instant, so the
// digest renders its rows for the final pre-send moment instead of an
// evaluator clock.
type digestClock struct{ now time.Time }

func (c digestClock) Now() time.Time { return c.now }

// digestDay resolves the digest's Kyiv day through the shared day resolution
// from exactly the attempt's today snapshot and its previous-day read (nil
// when missing or untrusted), so crossing rows, green gaps, and the
// previous-day trust gate match /day exactly. Only these snapshots are
// supplied: the resolver never re-selects a different snapshot for the digest
// date, because the pre-send today snapshot is the sole provenance.
func digestDay(today model.Snapshot, previous *model.Snapshot, queue model.QueueKey, now time.Time) (status.DayView, error) {
	resolver, err := status.New(digestClock{now: now})
	if err != nil {
		return status.DayView{}, fmt.Errorf("alert: build digest resolver: %w", err)
	}
	snapshots := []model.Snapshot{today}
	if previous != nil {
		snapshots = append(snapshots, *previous)
	}
	if queue == "" {
		queue = today.Queue
	}
	return resolver.Day(snapshots, queue, today.DateLabel), nil
}

// RenderDigest renders the batched schedule digest as ordered whole-row parts
// from the latest current authoritative usable snapshot of the batch's own
// full scope and date, together with the same attempt's retained previous-day
// snapshot (nil when it is missing, stale, unpublished, or unknown). Only the
// current and remaining rows stand at now: ended rows are omitted, and a
// trustworthy current or trailing green coverage row is preferred to the
// no-remaining sentence. The complete current-and-remaining timeline is split
// at whole-row boundaries within the escaped-HTML UTF-16 bound — nothing is
// ever truncated, omitted, or replaced by a compact shape. A single whole
// row, or the repeated headline/header, that cannot fit one message fails
// closed with ErrDigestTooLong and no partial text. The caller selects both
// snapshots and suppresses the digest on error.
func RenderDigest(profile Profile, today model.Snapshot, previous *model.Snapshot, now time.Time) ([]string, error) {
	return RenderDigestLabelled(profile, today, previous, now, "")
}

// RenderDigestLabelled renders the same digest and splits it with label
// reserved inside the message bound before any part is formed, so a labelled
// test message re-splits only at whole-row boundaries with the (k/N) markers
// recomputed for the labelled shape. Production callers pass no label.
func RenderDigestLabelled(profile Profile, today model.Snapshot, previous *model.Snapshot, now time.Time, label string) ([]string, error) {
	if today.Stale || (today.State != model.StateScheduled && today.State != model.StateNoScheduledOutages) {
		return nil, ErrDigestUnusable
	}
	if today.DateLabel == "" {
		return nil, fmt.Errorf("%w: missing date label", ErrDigestUnusable)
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
		Headline: "<b>" + escape(headlineDigest) + "</b>",
		Context:  []string{digestContext(profile)},
		Footer:   updateFooter(snapshotUpdatedAt(today), kyiv),
	}
	rows := make([]string, 0, len(day.Segments))
	for _, seg := range day.Segments {
		if seg.Position == status.PositionPast {
			continue
		}
		rows = append(rows, presentation.Row(presentation.Segment{
			Kind:       seg.Kind,
			StartLocal: seg.StartLocal,
			EndLocal:   seg.EndLocal,
			Certainty:  seg.Certainty,
			Position:   seg.Position,
		}))
	}
	if len(rows) == 0 {
		sentence := digestNoRemaining
		if today.State == model.StateNoScheduledOutages {
			sentence = digestNoOutages
		}
		timeline.Rows = []string{escape(displayLabel(today.DateLabel)) + " · <b>" + escape(sentence) + "</b>"}
	} else {
		timeline.Header = escape(displayLabel(today.DateLabel))
		timeline.Rows = rows
	}
	parts, err := timeline.SplitTimeline(maxDigestUTF16, label)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrDigestTooLong, err)
	}
	return parts, nil
}
