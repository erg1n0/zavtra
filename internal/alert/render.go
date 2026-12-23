package alert

import (
	"errors"
	"fmt"
	"html"
	"strings"
	"time"
	"unicode/utf16"

	"energy-mk/internal/schedule/model"
	sharedpresentation "energy-mk/internal/schedule/presentation"
	"energy-mk/internal/schedule/status"
)

// qualifyAlertText prepends the complete canonical qualification frame to a
// compact alert body and fails closed when the composed message exceeds the
// escaped-HTML UTF-16 bound. It never truncates or returns a partial body.
func qualifyAlertText(text string) (string, error) {
	if !sharedpresentation.HasQualificationFrameText(text) {
		text = strings.Join(sharedpresentation.QualificationFrame(), "\n") + "\n" + text
	}
	if digestUTF16Units(text) > maxDigestUTF16 {
		return "", fmt.Errorf("%w: qualified compact alert", ErrDigestTooLong)
	}
	return text, nil
}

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

// RenderAttemptStatus replaces only the icon of an eligible approaching or
// restoration headline in an attempt-local copy. Prewarning, combined late
// warning and the future possible-to-definite upgrade share the approaching
// headline; the yellow certainty downgrade and all other headlines are
// unchanged. For late warnings and changes a non-approaching headline is left
// untouched, because those kinds also carry neutral and compact presentations.
// Frozen intent text is never modified.
func RenderAttemptStatus(kind Kind, text, circle string) (string, bool) {
	var headline, icon string
	lenient := false
	switch kind {
	case KindPrewarning:
		headline, icon = headlineWarning, "🔔"
	case KindLateWarning, KindChange:
		headline, icon = headlineWarning, "🔔"
		lenient = true
	case KindRestoration:
		headline, icon = headlineRestoration, "⏱️"
	default:
		return text, true
	}
	if circle != "🔴" && circle != "🟡" && circle != "🟢" {
		return "", false
	}
	frame := qualificationTextPrefix()
	framed := strings.HasPrefix(text, frame)
	if framed {
		text = text[len(frame):]
	} else if hasMalformedQualificationFrame(text) {
		return "", false
	}
	prefix := "<b>" + headline + "</b>"
	if !strings.HasPrefix(text, prefix) {
		if lenient && !framed {
			return text, true
		}
		return "", false
	}
	rest := text[len(prefix):]
	if rest != "" && rest[0] != '\n' {
		return "", false
	}
	rendered := "<b>" + circle + strings.TrimPrefix(text[len("<b>"):], icon)
	if framed {
		return frame + rendered, true
	}
	return rendered, true
}

func qualificationTextPrefix() string {
	return strings.Join(sharedpresentation.QualificationFrame(), "\n") + "\n"
}

// hasMalformedQualificationFrame reports whether unframed text carries any
// canonical qualification line or recognizable fragment of one. Exact prefixes
// are handled separately; partial, misplaced or altered frames fail closed.
func hasMalformedQualificationFrame(text string) bool {
	if sharedpresentation.HasQualificationFrameText(text) {
		return true
	}
	frame := sharedpresentation.QualificationFrame()
	status := strings.TrimPrefix(sharedpresentation.QualificationStatusLabel, "🟡 ")
	notice := strings.TrimSuffix(sharedpresentation.QualificationNotice, ".")
	for _, line := range strings.Split(text, "\n") {
		switch {
		case line == frame[0], line == frame[1], line == frame[2]:
			return true
		case strings.Contains(line, status),
			strings.Contains(line, notice),
			strings.HasPrefix(line, sharedpresentation.QualificationPlannedLabel):
			return true
		}
	}
	return false
}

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
