package telegram

import (
	"strings"
	"time"

	"energy-mk/internal/schedule/model"
)

// Status emoji describe schedule certainty, including upcoming windows.
const (
	allCurrentEmoji  = "🔴"
	allPossibleEmoji = "🟡"
	allClearEmoji    = "🟢"
)

// Neutral labels replace a missing catalog name so an internal region or
// operator identifier never reaches a user.
const (
	neutralRegionLabel   = "Обраний регіон"
	neutralOperatorLabel = "Оператор без назви"
)
const unknownApplicabilityLabel = "🟡 Стан невідомий"
const unknownApplicabilityNotice = "Опублікований графік може не застосовуватися."

// queueStatusText projects one queue into the compact body of its single /all
// row, after «Черга X — ». Untrustworthy data never shows a status emoji or an
// all-clear; green means only that nothing is current, and any later window
// stays on the same row under lowercase «наступне:».
func queueStatusText(view NowView) string {
	if view.ExplicitCoverage && view.Current == nil && view.PossibleCurrent == nil &&
		view.Trust != TrustEmergency && view.Trust != TrustHistorical && view.Trust != TrustSuppressed {
		return "стан невідомий"
	}
	if view.Trust == TrustApplicabilityUnknown && !view.Stale &&
		(view.State == model.StateScheduled || view.State == model.StateNoScheduledOutages) {
		parts := []string{unknownApplicabilityLabel, unknownApplicabilityNotice}
		if view.Current != nil {
			parts = append(parts, intervalWindow(*view.Current))
		}
		if view.PossibleCurrent != nil {
			parts = append(parts, intervalWindow(*view.PossibleCurrent)+" (можливе)")
		}
		if next, possible := earliestNext(view); next != nil {
			part := "наступне: " + intervalWindow(*next)
			if possible {
				part += " (можливе)"
			}
			parts = append(parts, part)
		}
		return strings.Join(parts, " · ")
	}
	switch view.Trust {
	case TrustEmergency:
		return "надзвичайна ситуація"
	case TrustHistorical:
		return historicalLabel
	case TrustSuppressed:
		switch {
		case view.Stale:
			return "стан невідомий: дані застаріли"
		case view.State == model.StateUnpublished:
			return "розклад не опубліковано"
		default:
			return "стан невідомий"
		}
	}
	switch {
	case view.Stale:
		return "стан невідомий: дані застаріли"
	case view.State == model.StateUnknown:
		return "стан невідомий"
	case view.State == model.StateUnpublished:
		return "розклад не опубліковано"
	case view.State != model.StateScheduled && view.State != model.StateNoScheduledOutages:
		return "стан невідомий"
	case view.ExplicitCoverage && view.Current == nil && view.PossibleCurrent == nil:
		return "стан невідомий"
	}

	parts := make([]string, 0, 5)
	switch {
	case view.Current != nil:
		parts = append(parts, allCurrentEmoji, currentUntil(*view.Current))
		if view.PossibleCurrent != nil {
			parts = append(parts, allPossibleEmoji, currentUntil(*view.PossibleCurrent))
		}
	case view.PossibleCurrent != nil:
		parts = append(parts, allPossibleEmoji, currentUntil(*view.PossibleCurrent))
	default:
		parts = append(parts, allClearEmoji)
	}
	if next := nextClause(view); next != "" {
		parts = append(parts, next)
	}
	return strings.Join(parts, " · ")
}

// currentUntil renders a current interval with its start omitted. The range is
// kept only when no end is available.
func currentUntil(iv IntervalView) string {
	if iv.EndLocal == "" {
		return intervalWindow(iv)
	}
	return "до " + iv.EndLocal
}

// earliestNext selects one interval, preferring definite when starts coincide.
func earliestNext(view NowView) (*IntervalView, bool) {
	if view.NextPossible == nil {
		return view.Next, false
	}
	if view.Next == nil {
		return view.NextPossible, true
	}
	if !view.Next.StartAt.IsZero() && !view.NextPossible.StartAt.IsZero() {
		if view.NextPossible.StartAt.Before(view.Next.StartAt) {
			return view.NextPossible, true
		}
	} else if view.NextPossible.StartLocal < view.Next.StartLocal {
		return view.NextPossible, true
	}
	return view.Next, false
}

func nextClause(view NowView) string {
	next, possible := earliestNext(view)
	if next == nil {
		return ""
	}
	if possible {
		return "наступне: " + allPossibleEmoji + " можливе " + intervalWindow(*next)
	}
	return "наступне: " + allCurrentEmoji + " " + intervalWindow(*next)
}

func intervalWindow(iv IntervalView) string {
	return iv.StartLocal + "–" + iv.EndLocal
}

// renderRegion renders /all: a bold region/date header, bold operator sections
// only for a multi-operator region, one compact bold row per queue, and a
// source-free update line. Queues without a publication are still listed; the
// colour key lives only in /help.
func renderRegion(summary RegionSummary) string {
	name := summary.RegionName
	if name == "" {
		name = neutralRegionLabel
	}
	header := "<b>" + escape(name)
	if date := regionDateLabel(summary.Label); date != "" {
		header += " · " + escape(date)
	}
	header += "</b>"
	lines := []string{header}
	if summary.Emergency {
		lines = append(lines, emergencyHeadline)
	}
	if len(summary.Groups) == 0 {
		lines = append(lines, "Черг не знайдено.")
	}
	multiOperator := len(summary.Groups) > 1
	for _, group := range summary.Groups {
		if multiOperator {
			operator := group.OperatorName
			if operator == "" {
				operator = neutralOperatorLabel
			}
			lines = append(lines, "<b>"+escape(operator)+"</b>")
		}
		for _, queue := range group.Queues {
			lines = append(lines, "Черга <b>"+escape(string(queue.Queue))+"</b> — "+escape(queueStatusText(queue)))
		}
	}
	if update := updateClock(summary.FetchedAt); update != "" {
		lines = append(lines, "", update)
	}
	return strings.Join(lines, "\n")
}

// regionDateLabel renders the literal Kyiv date label as DD.MM.YYYY and keeps
// the raw label when it does not parse.
func regionDateLabel(label string) string {
	if label == "" {
		return ""
	}
	for _, layout := range []string{"2006-01-02", dateLayout} {
		if day, err := time.Parse(layout, label); err == nil {
			return day.Format(dateLayout)
		}
	}
	return label
}
