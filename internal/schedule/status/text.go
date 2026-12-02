package status

import (
	"fmt"
	"strings"
	"time"

	"energy-mk/internal/schedule/model"
)

const displayDateLayout = "02.01.2006"

// NowText renders the current schedule state in Ukrainian. It describes only
// published, schedule-derived outages: it never claims a measured household
// power state, a verified restoration, or supply on the basis of an empty
// schedule.
func NowText(v NowView) string {
	var text string
	switch {
	case v.State == model.StateUnknown:
		if v.Stale {
			text = "За розкладом зараз стан невідомий: дані джерела застаріли."
		} else {
			text = "За розкладом зараз стан невідомий."
		}
	case v.Current != nil:
		text = fmt.Sprintf("За розкладом зараз відключення: %s–%s.", v.Current.StartLocal, v.Current.EndLocal)
		if v.PossibleCurrent != nil {
			text += fmt.Sprintf(" Також можливе відключення: %s–%s.", v.PossibleCurrent.StartLocal, v.PossibleCurrent.EndLocal)
		}
	case v.PossibleCurrent != nil:
		text = fmt.Sprintf("За розкладом зараз можливе відключення: %s–%s.", v.PossibleCurrent.StartLocal, v.PossibleCurrent.EndLocal)
	case v.Next != nil:
		text = fmt.Sprintf("За розкладом зараз відключення не заплановано. Наступне відключення: %s–%s.", v.Next.StartLocal, v.Next.EndLocal)
		if v.NextPossible != nil {
			text += fmt.Sprintf(" Також можливе відключення: %s–%s.", v.NextPossible.StartLocal, v.NextPossible.EndLocal)
		}
	case v.NextPossible != nil:
		text = fmt.Sprintf("За розкладом зараз відключення не заплановано. Наступне можливе відключення: %s–%s.", v.NextPossible.StartLocal, v.NextPossible.EndLocal)
	case v.State == model.StateUnpublished:
		text = "Розклад на сьогодні ще не опубліковано."
	case v.State == model.StateNoScheduledOutages:
		text = "За розкладом на сьогодні відключень не заплановано."
	default:
		text = "За розкладом на сьогодні відключень більше не заплановано."
	}
	return withSource(text, string(v.Source))
}

// DayText renders the day view in Ukrainian.
func DayText(v DayView) string {
	return dayText(v, "Розклад на "+displayDate(v.Label))
}

// TomorrowText renders the tomorrow view in Ukrainian.
func TomorrowText(v DayView) string {
	return dayText(v, "Розклад на завтра ("+displayDate(v.Label)+")")
}

func dayText(v DayView, header string) string {
	var text string
	switch v.State {
	case model.StateScheduled:
		var lines []string
		for _, segment := range v.Segments {
			if segment.Kind != DaySegmentOutage {
				continue
			}
			lines = append(lines, fmt.Sprintf("• %s–%s — %s (%s)", segment.StartLocal, segment.EndLocal, daySegmentLabel(segment), positionLabel(segment.Position)))
		}
		if len(lines) == 0 {
			text = header + ": стан розкладу невідомий."
			break
		}
		text = header + ":\n" + strings.Join(lines, "\n")
	case model.StateNoScheduledOutages:
		text = header + ": відключень не заплановано."
	case model.StateUnpublished:
		text = header + " ще не опубліковано."
	default:
		if v.Stale {
			text = header + ": стан невідомий, дані джерела застаріли."
		} else {
			text = header + ": стан розкладу невідомий."
		}
	}
	return withSource(text, string(v.Source))
}

// RegionText renders the region-wide queue summary in Ukrainian, grouped by
// operator when the region has more than one. Queues without a publication
// are listed with their unpublished or unknown state.
func RegionText(s RegionSummary) string {
	header := "Огляд розкладу для регіону " + string(s.Region) + " на " + displayDate(s.Label) + ":"
	if len(s.Groups) == 0 {
		return withSource(header+" черг не знайдено.", "")
	}
	lines := []string{header}
	multiOperator := len(s.Groups) > 1
	for _, group := range s.Groups {
		if multiOperator {
			lines = append(lines, "Оператор: "+string(group.Operator))
		}
		for _, queue := range group.Queues {
			lines = append(lines, "• Черга "+string(queue.Queue)+": "+queueSummary(queue))
		}
	}
	return strings.Join(lines, "\n")
}

func queueSummary(v NowView) string {
	switch {
	case v.State == model.StateUnknown:
		if v.Stale {
			return "стан невідомий, дані джерела застаріли"
		}
		return "стан невідомий"
	case v.State == model.StateUnpublished:
		return "розклад ще не опубліковано"
	case v.Current != nil:
		line := fmt.Sprintf("зараз відключення %s–%s", v.Current.StartLocal, v.Current.EndLocal)
		if v.PossibleCurrent != nil {
			line += fmt.Sprintf(", також можливе відключення %s–%s", v.PossibleCurrent.StartLocal, v.PossibleCurrent.EndLocal)
		}
		return line
	case v.PossibleCurrent != nil:
		return fmt.Sprintf("зараз можливе відключення %s–%s", v.PossibleCurrent.StartLocal, v.PossibleCurrent.EndLocal)
	case v.Next != nil:
		line := fmt.Sprintf("наступне відключення %s–%s", v.Next.StartLocal, v.Next.EndLocal)
		if v.NextPossible != nil {
			line += fmt.Sprintf(", також можливе відключення %s–%s", v.NextPossible.StartLocal, v.NextPossible.EndLocal)
		}
		return line
	case v.NextPossible != nil:
		return fmt.Sprintf("наступне можливе відключення %s–%s", v.NextPossible.StartLocal, v.NextPossible.EndLocal)
	case v.State == model.StateNoScheduledOutages:
		return "відключень не заплановано"
	default:
		return "відключень більше не заплановано"
	}
}

func daySegmentLabel(segment DaySegment) string {
	if segment.Certainty == model.CertaintyPossible {
		return "можливе відключення"
	}
	return "відключення"
}

func positionLabel(p Position) string {
	switch p {
	case PositionPast:
		return "минуло"
	case PositionCurrent:
		return "зараз"
	default:
		return "далі"
	}
}

func displayDate(label string) string {
	day, err := time.Parse(dateLayout, label)
	if err != nil {
		return label
	}
	return day.Format(displayDateLayout)
}

func withSource(text, source string) string {
	if source == "" {
		return text
	}
	return text + " Джерело розкладу: " + source + "."
}
