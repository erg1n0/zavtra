package alert

import (
	"errors"
	"fmt"
	"html"
	"strings"
	"time"
	"unicode/utf16"

	"energy-mk/internal/schedule/model"
	"energy-mk/internal/schedule/status"
)

// This file renders the schedule-derived user copy. Every automatic alert is
// three compact lines — a bold headline, the region and queue, the Kyiv
// schedule date and window — plus at most one short detail line for a change
// or a quiet-hours summary. Each queue-scoped alert may end with an «Оновлено»
// footer carrying the publication time of the snapshot that supplied its
// content. Every statement is explicitly schedule-derived; none claims measured
// household power or verified physical restoration, and none names the upstream
// schedule source.

// RegionFallback is used whenever a profile's region has no catalog name. The
// internal region id is never rendered.
const RegionFallback = "Обраний регіон"

// Headline map approved for compact alerts.
const (
	headlineWarning          = "🔔 Наближається відключення"
	headlineStart            = "🔴 Почалося відключення за графіком"
	headlinePossible         = "🟡 Можливе відключення за графіком"
	headlineChanged          = "🔁 Змінено час відключення"
	headlineCancelled        = "🚫 Скасовано відключення"
	headlineTomorrow         = "📅 Опубліковано графік на завтра"
	headlineTomorrowRevision = "📅 Змінено графік на завтра"
	headlineRestoration      = "⏱️ Відключення за графіком завершилося"
	headlineQuiet            = "🌙 Підсумок тихих годин"
	headlineDigest           = "🔄 Оновлено графік відключень"
)

func (e *Evaluator) renderPrewarning(profile Profile, item Item, observation observedInterval) string {
	return e.alertText(profile, headlineWarning, e.itemDate(item), itemRangeLabel(item), "", snapshotUpdatedAt(observation.snapshot))
}

func (e *Evaluator) renderStart(profile Profile, item Item, observation observedInterval) string {
	return e.alertText(profile, headlineStart, e.itemDate(item), itemRange(item), "", snapshotUpdatedAt(observation.snapshot))
}

func (e *Evaluator) renderLateWarning(profile Profile, item Item, observation observedInterval) string {
	return e.alertText(profile, headlineWarning, e.itemDate(item), itemRangeLabel(item), "", snapshotUpdatedAt(observation.snapshot))
}

func (e *Evaluator) renderCancellation(profile Profile, item Item, snapshot model.Snapshot) string {
	return e.alertText(profile, headlineCancelled, e.itemDate(item), itemRange(item), "", snapshotUpdatedAt(snapshot))
}

func (e *Evaluator) renderChange(profile Profile, payload Payload, snapshot model.Snapshot) string {
	updatedAt := snapshotUpdatedAt(snapshot)
	if payload.Primary == nil {
		return e.alertText(profile, headlineChanged, displayLabel(payload.DateLabel), "", "", updatedAt)
	}
	item := *payload.Primary
	switch {
	case payload.CertaintyTo == model.CertaintyPossible && payload.CertaintyFrom != model.CertaintyPossible:
		return e.alertText(profile, headlinePossible, e.itemDate(item), itemRange(item), "більше не підтверджено", updatedAt)
	case payload.CertaintyFrom == model.CertaintyPossible && payload.CertaintyTo == model.CertaintyDefinite:
		return e.alertText(profile, headlineWarning, e.itemDate(item), itemRange(item), "можливе → підтверджено", updatedAt)
	}
	detail := ""
	switch {
	case payload.Change == "added":
		detail = "додано"
	case payload.Previous != nil:
		previous := itemRangeLabel(*payload.Previous)
		if current := itemRangeLabel(item); previous != current {
			detail = previous + " → " + current
		}
	}
	return e.alertText(profile, headlineChanged, e.itemDate(item), itemRangeLabel(item), detail, updatedAt)
}

// Digest copy and the Telegram message bound. A digest is rendered from the
// latest snapshot at the final pre-send moment, never from frozen intent text.
const (
	digestNoOutages   = "відключень не заплановано"
	digestNoRemaining = "відключень, що лишилися, немає"
	digestOmission    = "… та ще %d відключень"
	maxDigestUTF16    = 4096
)

var (
	// ErrDigestTooLong reports that not even the unavoidable digest header fits
	// the escaped-HTML UTF-16 bound. Callers must suppress the digest.
	ErrDigestTooLong = errors.New("alert: digest exceeds the 4096 UTF-16 unit bound")
	// ErrDigestUnusable reports that the supplied snapshot is not current,
	// authoritative, and usable. Callers must suppress the digest.
	ErrDigestUnusable = errors.New("alert: digest requires a current usable snapshot")
)

// RenderDigest renders the batched schedule digest from the latest current
// authoritative usable snapshot of the batch's own full scope and date.
// Windows that have ended at now are omitted; the whole window list is
// admitted in chronological order within the escaped-HTML UTF-16 bound. The
// caller selects the snapshot and suppresses the digest on error.
func RenderDigest(profile Profile, snapshot model.Snapshot, now time.Time) (string, error) {
	if snapshot.Stale || (snapshot.State != model.StateScheduled && snapshot.State != model.StateNoScheduledOutages) {
		return "", ErrDigestUnusable
	}
	if snapshot.DateLabel == "" {
		return "", fmt.Errorf("%w: missing date label", ErrDigestUnusable)
	}
	kyiv, err := time.LoadLocation(status.KyivZone)
	if err != nil {
		return "", fmt.Errorf("alert: load %s: %w", status.KyivZone, err)
	}
	return renderDigest(profile, snapshot, now, kyiv)
}

func renderDigest(profile Profile, snapshot model.Snapshot, now time.Time, kyiv *time.Location) (string, error) {
	prefix := "<b>" + escape(headlineDigest) + "</b>\n" + digestContext(profile) + "\n" +
		escape(displayLabel(snapshot.DateLabel)) + " · <b>"
	suffix := "</b>"
	footer := updateFooter(snapshotUpdatedAt(snapshot), kyiv)

	if snapshot.State == model.StateNoScheduledOutages {
		text := prefix + escape(digestNoOutages) + suffix + footer
		if digestUTF16Units(text) > maxDigestUTF16 {
			return "", ErrDigestTooLong
		}
		return text, nil
	}

	labels := make([]string, 0, len(snapshot.Intervals))
	for _, iv := range sortedWindows(snapshot.Intervals) {
		if !iv.End.After(now) {
			continue
		}
		item := Item{
			StartLocal: iv.Start.In(kyiv).Format("15:04"),
			EndLocal:   iv.End.In(kyiv).Format("15:04"),
			Certainty:  iv.Certainty,
		}
		labels = append(labels, escape(itemRangeLabel(item)))
	}
	if len(labels) == 0 {
		text := prefix + escape(digestNoRemaining) + suffix + footer
		if digestUTF16Units(text) > maxDigestUTF16 {
			return "", ErrDigestTooLong
		}
		return text, nil
	}

	total := len(labels)
	for admitted := total; admitted >= 0; admitted-- {
		parts := append([]string(nil), labels[:admitted]...)
		if omitted := total - admitted; omitted > 0 {
			parts = append(parts, fmt.Sprintf(digestOmission, omitted))
		}
		text := prefix + strings.Join(parts, ", ") + suffix + footer
		if digestUTF16Units(text) <= maxDigestUTF16 {
			return text, nil
		}
	}
	return "", ErrDigestTooLong
}

func digestContext(profile Profile) string {
	context := escape(regionLabel(profile))
	if profile.Queue != "" {
		context += " · Черга <b>" + escape(string(profile.Queue)) + "</b>"
	}
	return context
}

func digestUTF16Units(text string) int {
	return len(utf16.Encode([]rune(text)))
}

// renderRestoration builds the neutral compact three-line restoration alert.
// The headline states only that the scheduled window ended; it never claims
// measured supply, verified physical restoration, or a clear state. The text
// is composed once at enqueue and never rewritten.
func (e *Evaluator) renderRestoration(profile Profile, item Item, snapshot model.Snapshot) string {
	return e.alertText(profile, headlineRestoration, e.itemDate(item), itemRange(item), "", snapshotUpdatedAt(snapshot))
}

func (e *Evaluator) renderTomorrowPublication(profile Profile, label string, snapshot model.Snapshot) string {
	windows := e.windowList(snapshot.Intervals)
	if len(windows) == 0 {
		windows = "відключень не заплановано"
	}
	return e.alertText(profile, headlineTomorrow, displayLabel(label), windows, "", snapshotUpdatedAt(snapshot))
}

func (e *Evaluator) renderTomorrowRevision(profile Profile, label string, snapshot model.Snapshot, changes []status.Change) string {
	date := displayLabel(label)
	updatedAt := snapshotUpdatedAt(snapshot)
	if len(changes) == 0 {
		windows := e.windowList(snapshot.Intervals)
		if len(windows) == 0 {
			windows = "без змін"
		}
		return e.alertText(profile, headlineTomorrowRevision, date, windows, "", updatedAt)
	}
	window := ""
	details := make([]string, 0, len(changes))
	for _, change := range changes {
		current := change.Interval
		previous := change.Previous
		switch {
		case current != nil:
			item := e.itemOf(*current)
			if window == "" {
				window = itemRangeLabel(item)
			}
			if previous != nil {
				details = append(details, itemRangeLabel(e.itemOf(*previous))+" → "+itemRangeLabel(item))
			} else {
				details = append(details, changeWord(string(change.Kind))+" "+itemRangeLabel(item))
			}
		case previous != nil:
			item := e.itemOf(*previous)
			if window == "" {
				window = itemRangeLabel(item)
			}
			details = append(details, changeWord(string(change.Kind))+" "+itemRangeLabel(item))
		}
	}
	return e.alertText(profile, headlineTomorrowRevision, date, window, strings.Join(details, "; "), updatedAt)
}

func (e *Evaluator) renderQuietPrewindow(profile Profile, payload Payload) string {
	date := displayLabel(payload.DateLabel)
	if date == "" {
		date = e.quietDate(payload.QuietWindowStart)
	}
	lines := make([]string, 0, len(payload.Intervals))
	for _, item := range payload.Intervals {
		lines = append(lines, fmt.Sprintf("%s %s — %s", e.itemDate(item), itemRange(item), article(item)))
	}
	window := ""
	if !payload.QuietWindowStart.IsZero() && !payload.QuietWindowEnd.IsZero() {
		window = payload.QuietWindowStart.In(e.kyiv).Format("15:04") + "–" + payload.QuietWindowEnd.In(e.kyiv).Format("15:04")
	}
	return e.alertText(profile, headlineQuiet, date, window, strings.Join(lines, "; "), time.Time{})
}

func (e *Evaluator) renderQuietPostwindow(profile Profile, payload Payload) string {
	date := displayLabel(payload.DateLabel)
	if date == "" {
		date = e.quietDate(payload.QuietWindowStart)
	}
	window := ""
	if !payload.QuietWindowStart.IsZero() && !payload.QuietWindowEnd.IsZero() {
		window = payload.QuietWindowStart.In(e.kyiv).Format("15:04") + "–" + payload.QuietWindowEnd.In(e.kyiv).Format("15:04")
	}
	parts := []string{stateSentence(payload)}
	for _, note := range payload.Changes {
		parts = append(parts, e.changeNote(note))
	}
	return e.alertText(profile, headlineQuiet, date, window, strings.Join(parts, "; "), time.Time{})
}

// snapshotUpdatedAt returns the operator publication time of the snapshot that
// supplied the rendered content. The retrieval clock is never a fallback.
func snapshotUpdatedAt(snapshot model.Snapshot) time.Time {
	if !snapshot.Provenance.HasPublishedAt {
		return time.Time{}
	}
	return snapshot.Provenance.PublishedAt
}

// updateFooter renders the publication-time footer, or nothing when the
// publication time is unknown.
func updateFooter(updatedAt time.Time, kyiv *time.Location) string {
	if updatedAt.IsZero() {
		return ""
	}
	return "\n\nОновлено: " + updatedAt.In(kyiv).Format("15:04")
}

func (e *Evaluator) updateFooter(updatedAt time.Time) string {
	return updateFooter(updatedAt, e.kyiv)
}

// alertText builds the compact three-line alert shape; detail is the optional
// single fourth line reserved for changes and quiet-hours summaries. The
// footer follows it only when the generating snapshot published a time.
func (e *Evaluator) alertText(profile Profile, headline, date, window, detail string, updatedAt time.Time) string {
	lines := []string{"<b>" + escape(headline) + "</b>"}
	context := escape(regionLabel(profile))
	if profile.Queue != "" {
		context += " · Черга <b>" + escape(string(profile.Queue)) + "</b>"
	}
	lines = append(lines, context)

	switch {
	case date != "" && window != "":
		lines = append(lines, escape(date)+" · <b>"+escape(window)+"</b>")
	case date != "":
		lines = append(lines, escape(date))
	case window != "":
		lines = append(lines, "<b>"+escape(window)+"</b>")
	}
	if detail != "" {
		lines = append(lines, escape(detail))
	}
	return strings.Join(lines, "\n") + e.updateFooter(updatedAt)
}

func escape(value string) string { return html.EscapeString(value) }

func regionLabel(profile Profile) string {
	if label := strings.TrimSpace(profile.RegionLabel); label != "" {
		return label
	}
	return RegionFallback
}

// itemDate renders the interval's Kyiv schedule date.
func (e *Evaluator) itemDate(item Item) string {
	if item.Start.IsZero() {
		return ""
	}
	return item.Start.In(e.kyiv).Format("02.01.2006")
}

func (e *Evaluator) quietDate(start time.Time) string {
	if start.IsZero() {
		return ""
	}
	return start.In(e.kyiv).Format("02.01.2006")
}

// stateSentence describes the current and next schedule state without
// claiming supply and without presenting unpublished data as an all-clear.
func stateSentence(payload Payload) string {
	switch {
	case payload.State == model.StateUnknown:
		if payload.Stale {
			return "Стан невідомий: дані застаріли"
		}
		return "Стан невідомий"
	case payload.State == model.StateUnpublished:
		return "Розклад на сьогодні ще не опубліковано"
	}
	parts := make([]string, 0, 2)
	switch {
	case payload.Current != nil:
		parts = append(parts, "Зараз триває відключення "+itemRange(*payload.Current))
	case payload.PossibleCurrent != nil:
		parts = append(parts, "Зараз можливе відключення "+itemRange(*payload.PossibleCurrent))
	default:
		parts = append(parts, "Зараз відключення не заплановано")
	}
	if payload.Next != nil {
		parts = append(parts, "наступне "+itemRange(*payload.Next))
	} else if payload.PossibleNext != nil {
		parts = append(parts, "наступне можливе "+itemRange(*payload.PossibleNext))
	}
	return strings.Join(parts, "; ")
}

// changeNote formats one evaluator-selected quiet-hours change compactly. The
// summary's date line is the quiet window's date, but selected changes may span
// several dates, so each change carries its own date.
func (e *Evaluator) changeNote(note ChangeNote) string {
	date := displayLabel(note.DateLabel)
	if date == "" {
		date = e.quietDate(note.Start)
	}
	text := note.StartLocal + "–" + note.EndLocal + " " + changeWord(note.Kind)
	if note.Certainty == model.CertaintyPossible {
		text += " (можливе)"
	}
	if date != "" {
		text = date + " " + text
	}
	return text
}

func (e *Evaluator) windowList(intervals []model.Interval) string {
	windows := make([]string, 0, len(intervals))
	for _, interval := range intervals {
		windows = append(windows, itemRangeLabel(e.itemOf(interval)))
	}
	return strings.Join(windows, ", ")
}

func article(item Item) string {
	if item.Possible() {
		return "можливе відключення"
	}
	return "відключення"
}

func itemRange(item Item) string {
	return item.StartLocal + "–" + item.EndLocal
}

// itemRangeLabel renders a window and prefixes the approved
// «можливе відключення» label for a possible interval, so a possible window is
// never read as definite while the alert keeps its compact shape.
func itemRangeLabel(item Item) string {
	if item.Possible() {
		return "можливе відключення " + itemRange(item)
	}
	return itemRange(item)
}

func displayLabel(label string) string {
	day, err := time.Parse("2006-01-02", label)
	if err != nil {
		return label
	}
	return day.Format("02.01.2006")
}

func changeWord(kind string) string {
	switch kind {
	case "added":
		return "додано"
	case "removed":
		return "скасовано"
	case "rescheduled":
		return "змінено"
	case "certainty":
		return "уточнено"
	default:
		return "змінено"
	}
}
