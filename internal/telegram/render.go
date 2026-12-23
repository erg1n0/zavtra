package telegram

import (
	"fmt"
	"html"
	"strings"
	"time"
	"unicode/utf16"

	"energy-mk/internal/privacy"
	"energy-mk/internal/schedule/model"
	"energy-mk/internal/schedule/presentation"
)

// KyivZone is the calendar zone used for every user-visible timestamp.
const KyivZone = "Europe/Kyiv"

const dateTimeLayout = "02.01.2006 15:04"
const dateLayout = "02.01.2006"

const (
	scheduleDisclaimer = "Дані з публічно опублікованих графіків. Бот не пов'язаний з оператором мережі."
	unknownCommand     = "Невідома команда. Скористайтеся /help, щоб побачити доступні команди."

	// messageTooLongFallback answers a synchronous reply rejected before any
	// network call because it exceeds the outbound limit. It states what could
	// not be sent and what to try instead; it is never sent for other errors.
	messageTooLongFallback = "Не вдалося надіслати відповідь: вона перевищує дозволений розмір. Спробуйте /now або /help."
)

// Command is one published bot command.
type Command struct {
	Name        string
	Description string
}

// commandList is the complete supported command set. Nothing else may be
// registered: administrative and unreleased commands have no route at all.
var commandList = []Command{
	{Name: "start", Description: "Почати або продовжити налаштування"},
	{Name: "now", Description: "Поточний і наступний запланований інтервал"},
	{Name: "day", Description: "Розклад на сьогодні"},
	{Name: "tomorrow", Description: "Розклад на завтра"},
	{Name: "profiles", Description: "Профілі: регіон, оператор і черга"},
	{Name: "config", Description: "Спільні налаштування сповіщень"},
	{Name: "all", Description: "Огляд усіх черг вашого регіону"},
	{Name: "dnd", Description: "Спільні тихі години"},
	{Name: "silence", Description: "Увімкнути або вимкнути профіль"},
	{Name: "help", Description: "Довідка про бота й команди"},
}

// Commands returns the supported command list in menu order.
func Commands() []Command {
	out := make([]Command, len(commandList))
	copy(out, commandList)
	return out
}

// Menu renders the Telegram command menu. It always matches Commands.
func Menu() []BotCommand {
	menu := make([]BotCommand, 0, len(commandList))
	for _, command := range commandList {
		menu = append(menu, BotCommand{Command: command.Name, Description: command.Description})
	}
	return menu
}

func escape(value string) string { return html.EscapeString(value) }

func kyivTime(t time.Time) string {
	location, err := time.LoadLocation(KyivZone)
	if err != nil {
		return t.UTC().Format(dateTimeLayout)
	}
	return t.In(location).Format(dateTimeLayout)
}

func kyivDate(t time.Time) time.Time {
	location, err := time.LoadLocation(KyivZone)
	if err != nil {
		return t.UTC()
	}
	return t.In(location)
}

const clockLayout = "15:04"

func kyivClock(t time.Time) string {
	location, err := time.LoadLocation(KyivZone)
	if err != nil {
		return t.UTC().Format(clockLayout)
	}
	return t.In(location).Format(clockLayout)
}

// updateClock reports when the schedule was fetched as «Оновлено: HH:MM»,
// without naming its source or adding a city suffix.
func updateClock(fetchedAt time.Time) string {
	if fetchedAt.IsZero() {
		return ""
	}
	return "Оновлено: " + kyivClock(fetchedAt)
}

// updatedLine appends the fetch time to a command reply.
func updatedLine(fetchedAt time.Time) string {
	clock := updateClock(fetchedAt)
	if clock == "" {
		return ""
	}
	return "\n\n" + clock
}

// queueHeading renders the bold queue number shared by the schedule commands.
// It is empty when the view carries no queue.
func queueHeading(queue model.QueueKey) string {
	if queue == "" {
		return ""
	}
	return "Черга <b>" + escape(string(queue)) + "</b>"
}

// nowCurrentText renders a current interval with its start omitted and the
// source-derived end escaped.
func nowCurrentText(label string, iv IntervalView) string {
	if iv.EndLocal != "" {
		return label + " до " + escape(iv.EndLocal)
	}
	return label + " " + escape(intervalWindow(iv))
}

// nowUntil renders the end of a current interval, or its whole range when the
// source published no end.
func nowUntil(iv IntervalView) string {
	if iv.EndLocal != "" {
		return "до " + escape(iv.EndLocal)
	}
	return escape(intervalWindow(iv))
}

// sharedSnapshotPublishedAt returns the publication instant of the one snapshot
// identity shared by every displayed clause. Distinct snapshots, a zero
// identity, or a missing publication time report false; publication-time
// equality alone never proves a shared source.
func sharedSnapshotPublishedAt(refs ...model.SnapshotRef) (time.Time, bool) {
	if len(refs) == 0 {
		return time.Time{}, false
	}
	first := refs[0]
	if first == (model.SnapshotRef{}) {
		return time.Time{}, false
	}
	for _, ref := range refs[1:] {
		if ref != first {
			return time.Time{}, false
		}
	}
	if !first.Provenance.HasPublishedAt || first.Provenance.PublishedAt.IsZero() {
		return time.Time{}, false
	}
	return first.Provenance.PublishedAt, true
}

// publicationFooter renders the schedule publication time after a blank line.
func publicationFooter(publishedAt time.Time) string {
	if publishedAt.IsZero() {
		return ""
	}
	return "\n\n" + updateClock(publishedAt)
}

// nowUnavailable keeps the exact unavailable sentence with the queue heading.
// It never gains an event emoji, and its footer is today's snapshot publication
// time only when that identity is known.
func nowUnavailable(view NowView, sentence string) string {
	text := sentence
	if heading := queueHeading(view.Queue); heading != "" {
		text = heading + " " + sentence
	}
	if publishedAt, ok := sharedSnapshotPublishedAt(view.Snapshot); ok {
		text += publicationFooter(publishedAt)
	}
	return text
}

// emergencyHeadline is the only warning allowed to carry ⚠️. It never names a
// GPV queue or claims that the hourly schedule is suspended.
const emergencyHeadline = "⚠️ Надзвичайна ситуація"

// emergencyNotice states only what the validated catalogue observation shows.
const emergencyNotice = "Позначено активну чергу GAV/SGAV."

// emergencyNow renders the regional warning for a queue command: the approved
// headline, the region and queue, and the neutral evidence sentence. It carries
// no schedule interval and no current-status color.
func emergencyNow(view NowView) string {
	region := view.RegionName
	if region == "" {
		region = neutralRegionLabel
	}
	second := escape(region)
	if heading := queueHeading(view.Queue); heading != "" {
		second += " · " + heading
	}
	return "<b>" + emergencyHeadline + "</b>\n" + second + "\n" + escape(emergencyNotice)
}

// historicalLabel marks a retained or fallback-only schedule that is shown
// only as history: it carries no current-status color and no all-clear claim.
const historicalLabel = "Історичний графік (не поточний стан)"

// historicalNow renders a retained schedule under unresolved emergency
// evidence. The label comes first, intervals are listed without status emoji,
// and a clear day makes no all-clear claim.
func historicalNow(view NowView) string {
	region := view.RegionName
	if region == "" {
		region = neutralRegionLabel
	}
	second := escape(region)
	if heading := queueHeading(view.Queue); heading != "" {
		second += " · " + heading
	}
	lines := []string{"<b>" + historicalLabel + "</b>", second}
	var windows []string
	if view.Current != nil {
		windows = append(windows, intervalWindow(*view.Current))
	}
	if view.PossibleCurrent != nil {
		windows = append(windows, intervalWindow(*view.PossibleCurrent)+" (можливе)")
	}
	if len(windows) > 0 {
		third := escape(regionDateLabel(view.Label))
		if third != "" {
			third += " · "
		}
		third += "<b>" + strings.Join(windows, " · ") + "</b>"
		lines = append(lines, third)
	}
	return strings.Join(lines, "\n")
}

// renderNow renders /now in the shared single-queue layout: bold event
// headline, region and queue, dated bold detail, optional unbolded clauses, and
// the publication-time footer only when every displayed clause came from one
// provably identical snapshot. Untrustworthy states keep their exact safety
// sentence and never present an all-clear.
func renderNow(view NowView) string {
	qualified := view.Trust == TrustApplicabilityUnknown && !view.Stale &&
		(view.State == model.StateScheduled || view.State == model.StateNoScheduledOutages)
	switch view.Trust {
	case TrustEmergency:
		return emergencyNow(view)
	case TrustHistorical:
		return historicalNow(view)
	case TrustSuppressed:
		switch {
		case view.Stale:
			return nowUnavailable(view, "Стан розкладу зараз невідомий: дані джерела застаріли.")
		case view.State == model.StateUnpublished:
			return nowUnavailable(view, "Розклад на сьогодні ще не опубліковано.")
		default:
			return nowUnavailable(view, "Стан розкладу зараз невідомий.")
		}
	}
	switch {
	case view.Stale:
		return nowUnavailable(view, "Стан розкладу зараз невідомий: дані джерела застаріли.")
	case view.State == model.StateUnpublished:
		return nowUnavailable(view, "Розклад на сьогодні ще не опубліковано.")
	case view.State != model.StateScheduled && view.State != model.StateNoScheduledOutages:
		return nowUnavailable(view, "Стан розкладу зараз невідомий.")
	case view.ExplicitCoverage && view.Current == nil && view.PossibleCurrent == nil:
		return nowUnavailable(view, "Стан розкладу зараз невідомий: частина дня не має підтвердженого покриття.")
	}

	var (
		headline string
		emoji    string
		detail   string
		clauses  []string
		refs     []model.SnapshotRef
	)
	switch {
	case view.Current != nil:
		headline = "Відключення за графіком"
		emoji = allCurrentEmoji
		detail = nowUntil(*view.Current)
		if qualified {
			detail = escape(intervalWindow(*view.Current))
		}
		refs = append(refs, view.Current.Snapshot)
		if view.PossibleCurrent != nil {
			clause := nowCurrentText("можливе відключення", *view.PossibleCurrent)
			if qualified {
				clause = "можливе відключення " + escape(intervalWindow(*view.PossibleCurrent))
			}
			clauses = append(clauses, allPossibleEmoji+" "+clause)
			refs = append(refs, view.PossibleCurrent.Snapshot)
		}
	case view.PossibleCurrent != nil:
		headline = "Можливе відключення за графіком"
		emoji = allPossibleEmoji
		detail = nowCurrentText("можливе відключення", *view.PossibleCurrent)
		if qualified {
			detail = "можливе відключення " + escape(intervalWindow(*view.PossibleCurrent))
		}
		refs = append(refs, view.PossibleCurrent.Snapshot)
	default:
		// The clear state is schedule coverage, never measured supply: a
		// resolver-established current power gap, or an explicitly published
		// empty day whose previous Kyiv day is trustworthy. An unmarked
		// leading window stays unavailable and uncoloured.
		if !view.ClearCovered && !(view.State == model.StateNoScheduledOutages && view.PreviousDayCovered) {
			return nowUnavailable(view, "Немає даних")
		}
		headline = "Відключень не заплановано"
		emoji = allClearEmoji
		refs = append(refs, view.Snapshot)
	}
	// /now never displays a next or later interval; /all renders those markers.
	if len(refs) == 0 {
		refs = append(refs, view.Snapshot)
	}

	region := view.RegionName
	if region == "" {
		region = neutralRegionLabel
	}
	second := escape(region)
	if heading := queueHeading(view.Queue); heading != "" {
		second += " · " + heading
	}
	lines := []string{"<b>" + emoji + " " + headline + "</b>", second}
	third := escape(regionDateLabel(view.Label))
	if detail != "" {
		if third != "" {
			third += " · "
		}
		third += "<b>" + detail + "</b>"
	}
	if third != "" {
		lines = append(lines, third)
	}
	if len(clauses) > 0 {
		lines = append(lines, strings.Join(clauses, " · "))
	}
	text := strings.Join(lines, "\n")
	if qualified {
		text = strings.Join(presentation.QualificationFrame(), "\n") + "\n" + text
	}
	if publishedAt, ok := sharedSnapshotPublishedAt(refs...); ok {
		text += publicationFooter(publishedAt)
	}
	return text
}

// dayLegend is the day color key; green denotes a schedule gap, not measured supply.
const dayLegend = "🔴 відключення · 🟡 можливе · 🟢 живлення"

// dayBullet renders one day segment through the shared day-timeline renderer:
// circle, position marker, range. Outages keep their certainty circle; a power
// gap is green and carries no certainty.
func dayBullet(seg DaySegment) string {
	return presentation.Row(sharedSegment(seg))
}

// sharedSegment maps the command view's segment onto the shared renderer's
// input; the two enums carry identical values.
func sharedSegment(seg DaySegment) presentation.Segment {
	return presentation.Segment{
		Kind:       presentation.DaySegmentKind(seg.Kind),
		StartLocal: seg.StartLocal,
		EndLocal:   seg.EndLocal,
		Certainty:  seg.Certainty,
		Position:   presentation.Position(seg.Position),
	}
}

// messageUTF16Units counts the escaped HTML the way Telegram does.
func messageUTF16Units(text string) int {
	return len(utf16.Encode([]rune(text)))
}

// dayFit keeps a short or unavailable day reply in one message and reuses the
// safe fallback when even that atomic text cannot fit.
func dayFit(text string) string {
	if messageUTF16Units(text) > maxMessageUTF16Units {
		return messageTooLongFallback
	}
	return text
}

// dayReply is one scope's day reply before labelling or splitting: the dated
// header that repeats on every timeline message, the ordered whole content
// lines, and the freshness suffix that stays on the final message. A reply
// that is one state sentence keeps the dated header inline as its only line.
type dayReply struct {
	header string
	lines  []string
	suffix string
}

// newDayReply renders the shared /day and /tomorrow content for one view.
func newDayReply(view DayView, header string) dayReply {
	suffix := updatedLine(view.FetchedAt)
	if view.Trust == TrustApplicabilityUnknown && !view.Stale &&
		(view.State == model.StateScheduled || view.State == model.StateNoScheduledOutages) {
		frameHeader := strings.Join(presentation.QualificationFrame(), "\n") + "\n" + header + ":"
		if len(view.Segments) == 0 {
			sentence := "відключень не заплановано."
			if view.ExplicitCoverage || view.CoverageUnknown {
				sentence = "стан розкладу невідомий."
			} else if view.State == model.StateNoScheduledOutages {
				sentence = "🟢 відключень не заплановано."
			}
			return singleDayReply(frameHeader+" "+sentence, suffix)
		}
		lines := make([]string, 0, len(view.Segments))
		for _, seg := range view.Segments {
			lines = append(lines, dayBullet(seg))
		}
		return dayReply{header: frameHeader, lines: lines, suffix: suffix}
	}
	switch view.Trust {
	case TrustEmergency:
		return singleDayReply(header+": "+emergencyHeadline, suffix)
	case TrustHistorical:
		bullets := make([]string, 0, len(view.Segments))
		for _, seg := range view.Segments {
			if seg.Kind != DaySegmentOutage {
				continue
			}
			bullets = append(bullets, presentation.ListedRow(sharedSegment(seg), false))
		}
		return dayReply{header: "<b>" + historicalLabel + "</b>\n" + header + ":", lines: bullets, suffix: suffix}
	case TrustSuppressed:
		switch {
		case view.Stale:
			return singleDayReply(header+": стан невідомий, дані джерела застаріли.", suffix)
		case view.State == model.StateUnpublished:
			return singleDayReply(header+": ще не опубліковано.", suffix)
		default:
			return singleDayReply(header+": стан розкладу невідомий.", suffix)
		}
	}
	switch {
	case view.Stale:
		return singleDayReply(header+": стан невідомий, дані джерела застаріли.", suffix)
	case view.State == model.StateUnpublished:
		return singleDayReply(header+": ще не опубліковано.", suffix)
	case view.State == model.StateNoScheduledOutages && len(view.Segments) == 0:
		if view.ExplicitCoverage || view.CoverageUnknown {
			return singleDayReply(header+": стан розкладу невідомий.", suffix)
		}
		return singleDayReply(header+": 🟢 відключень не заплановано.", suffix)
	case view.State == model.StateScheduled || view.State == model.StateNoScheduledOutages:
		if len(view.Segments) == 0 {
			if view.ExplicitCoverage || view.CoverageUnknown {
				return singleDayReply(header+": стан розкладу невідомий.", suffix)
			}
			return singleDayReply(header+": відключень не заплановано.", suffix)
		}
		if view.ExplicitCoverage || view.CoverageUnknown {
			// Explicit coverage with known intervals and unknown gaps: show the
			// verified outage rows and neutral unknown rows, never an all-clear.
			bullets := make([]string, 0, len(view.Segments))
			for _, seg := range view.Segments {
				bullets = append(bullets, dayBullet(seg))
			}
			if view.CoverageUnknown {
				bullets = append(bullets, "⚪ Невідомі періоди не є підтвердженням живлення.")
			}
			return dayReply{header: header + ":", lines: bullets, suffix: suffix}
		}
		bullets := make([]string, len(view.Segments))
		for i, seg := range view.Segments {
			bullets[i] = dayBullet(seg)
		}
		return dayReply{header: header + ":", lines: bullets, suffix: suffix}
	default:
		return singleDayReply(header+": стан розкладу невідомий.", suffix)
	}
}

// singleDayReply builds a reply whose dated header is inline in its only line,
// so it stays one message and has no header to repeat.
func singleDayReply(text, suffix string) dayReply {
	return dayReply{lines: []string{text}, suffix: suffix}
}

// dayMessages renders the shared /day and /tomorrow reply. header already
// carries the queue and the literal day label.
func dayMessages(view DayView, header string) []string {
	return splitDayReply(newDayReply(view, header))
}

// splitDayReply renders one unlabelled day reply. A single state sentence keeps
// the existing one-message form and reuses the safe fallback when even that
// atomic text cannot fit. A timeline splits into the fewest ordered messages at
// whole bullet boundaries; every message repeats the dated header and only the
// final message carries the freshness line.
func splitDayReply(reply dayReply) []string {
	parts, err := splitDayReplyLabelled(reply, "")
	if err != nil {
		return []string{messageTooLongFallback}
	}
	return parts
}

// splitDayReplyLabelled renders one day reply with the optional visible test
// label reserved on every part before any boundary is chosen: the label's
// UTF-16 units plus its separator are subtracted from every part's budget, so
// adding the label can never push a production part over the bound and the
// split re-forms only at whole-bullet boundaries with the same repeated dated
// header and the final freshness line. Production callers pass no label and
// keep the unlabelled safe fallback; a labelled sequence that cannot keep a
// whole row within the bound fails closed with an error instead of truncating
// or dropping a row.
func splitDayReplyLabelled(reply dayReply, label string) ([]string, error) {
	prefix := ""
	reserve := 0
	if label != "" {
		prefix = label + "\n\n"
		reserve = messageUTF16Units(prefix)
	}
	if reply.header == "" {
		text := dayFit(reply.lines[0] + reply.suffix)
		if messageUTF16Units(prefix+text) > maxMessageUTF16Units {
			return nil, fmt.Errorf("telegram: labelled day reply cannot fit the message bound: the state sentence cannot carry the label")
		}
		return []string{prefix + text}, nil
	}
	full := reply.header + "\n" + strings.Join(reply.lines, "\n") + reply.suffix
	if messageUTF16Units(prefix+full) <= maxMessageUTF16Units {
		return []string{prefix + full}, nil
	}
	if len(reply.lines) == 0 {
		return []string{prefix + messageTooLongFallback}, nil
	}

	// Reserve the complete repeated frame before choosing row boundaries.
	perPart := maxMessageUTF16Units - reserve - messageUTF16Units(reply.header) - 1
	finalCapacity := perPart - messageUTF16Units(reply.suffix)
	if perPart <= 0 || finalCapacity < 0 {
		return nil, fmt.Errorf("telegram: labelled day reply cannot fit the message bound: the dated header cannot carry the label")
	}
	lines := reply.lines
	repeated := []string{reply.header}
	for _, line := range lines {
		if messageUTF16Units(line) > perPart {
			return nil, fmt.Errorf("telegram: labelled day reply cannot fit the message bound: a whole bullet cannot carry the label")
		}
	}

	parts := splitLineParts(lines, perPart, finalCapacity)
	messages := make([]string, 0, len(parts))
	for i, part := range parts {
		text := prefix + strings.Join(repeated, "\n")
		if len(part) > 0 {
			text += "\n" + strings.Join(part, "\n")
		}
		if i == len(parts)-1 {
			text += reply.suffix
		}
		if messageUTF16Units(text) > maxMessageUTF16Units {
			return nil, fmt.Errorf("telegram: labelled day reply cannot fit the message bound: a formed part exceeds the bound")
		}
		messages = append(messages, text)
	}
	return messages, nil
}

// splitLineParts partitions the ordered lines into the fewest parts that fit
// one message each: every non-final part may use capacity and the final part
// may use finalCapacity for lines. The final part carries no lines when a
// line cannot share its message with the freshness line.
func splitLineParts(lines []string, capacity, finalCapacity int) [][]string {
	for count := 2; ; count++ {
		if parts, ok := fillLineParts(lines, count, capacity, finalCapacity); ok {
			return parts
		}
	}
}

// fillLineParts greedily fills count ordered parts. Filling each non-final part
// as far as it fits leaves the smallest remainder, so a failed final part
// proves no partition with that count exists.
func fillLineParts(lines []string, count, capacity, finalCapacity int) ([][]string, bool) {
	parts := make([][]string, 0, count)
	next := 0
	for index := range count {
		limit := capacity
		if index == count-1 {
			limit = finalCapacity
		}
		used := 0
		var part []string
		for next < len(lines) {
			units := messageUTF16Units(lines[next])
			if len(part) > 0 {
				units++
			}
			if used+units > limit {
				break
			}
			part = append(part, lines[next])
			used += units
			next++
		}
		if index < count-1 && len(part) == 0 {
			return nil, false
		}
		parts = append(parts, part)
	}
	return parts, next == len(lines)
}

// qualificationFrameAtStart separates an exact leading canonical qualification
// frame from the remaining body so a split can repeat the complete frame.
func qualificationFrameAtStart(body string) (frame, rest string) {
	lines := strings.Split(body, "\n")
	want := presentation.QualificationFrame()
	if len(lines) < len(want) {
		return "", body
	}
	for i := range want {
		if lines[i] != want[i] {
			return "", body
		}
	}
	frame = strings.Join(want, "\n")
	if len(lines) > len(want) {
		rest = strings.Join(lines[len(want):], "\n")
	}
	return frame, rest
}

// dayHeader renders the shared dated header through the shared day-timeline
// renderer. The queue number is the only bold part; the literal stored label
// is escaped, never recomputed.
func dayHeader(view DayView, day string) string {
	return presentation.DayHeader(view.Queue, day, view.Label)
}

// tomorrowMessages renders /tomorrow with an explicit unpublished state.
func tomorrowMessages(view DayView) []string {
	return dayMessages(view, dayHeader(view, "завтра"))
}

// todayMessages renders /day with the date label.
func todayMessages(view DayView) []string {
	return dayMessages(view, dayHeader(view, "сьогодні"))
}

// RenderNow renders the command-equivalent /now reply as one HTML message.
// It is the production entry point the operator preview shares with the bot.
func RenderNow(view NowView) string {
	return renderNow(view)
}

// RenderTodayMessages renders the command-equivalent /day reply as ordered HTML
// message parts, split only at whole-bullet boundaries.
func RenderTodayMessages(view DayView) []string {
	return todayMessages(view)
}

// RenderTomorrowMessages renders the command-equivalent /tomorrow reply as
// ordered HTML message parts, split only at whole-bullet boundaries.
func RenderTomorrowMessages(view DayView) []string {
	return tomorrowMessages(view)
}

// RenderTodayMessagesLabelled renders the command-equivalent /day reply with a
// visible test label reserved on every part before the whole-bullet split, so
// a labelled test send re-splits only at whole-row boundaries and every part
// including the label stays within the production bound. It fails closed with
// an error instead of truncating or dropping a row.
func RenderTodayMessagesLabelled(view DayView, label string) ([]string, error) {
	return splitDayReplyLabelled(newDayReply(view, dayHeader(view, "сьогодні")), label)
}

// RenderTomorrowMessagesLabelled renders the command-equivalent /tomorrow reply
// with the same label reservation as RenderTodayMessagesLabelled.
func RenderTomorrowMessagesLabelled(view DayView, label string) ([]string, error) {
	return splitDayReplyLabelled(newDayReply(view, dayHeader(view, "завтра")), label)
}

// startText renders /start: the canonical transparency notice plus the current
// setup step. It never advertises an unimplemented feature.
func startText(view ProfileView) string {
	var builder strings.Builder
	builder.WriteString("<b>Розклад відключень</b>\n")
	builder.WriteString(privacy.NoticeText() + "\n\n")
	builder.WriteString(scheduleDisclaimer + "\n\n")
	builder.WriteString(setupText(view))
	return builder.String()
}

func setupText(view ProfileView) string {
	if view.Configured {
		return "Поточні налаштування: регіон " + optionName(view.Regions, string(view.Region)) +
			", оператор " + optionName(view.Operators, string(view.Operator)) +
			", черга " + escape(string(view.Queue)) + ".\nЗмінити їх можна через /profiles."
	}
	if view.DeletionRequested {
		return "Дані позначено для видалення. Нові сповіщення не надсилатимуться."
	}
	switch view.Step {
	case "choose_operator":
		return "Налаштування ще не завершено. Виберіть оператора: /profiles.\n" + optionsText("Оператори", view.Operators)
	case "choose_queue":
		return "Налаштування ще не завершено. Виберіть чергу: /profiles.\n" + optionsText("Черги", view.Queues)
	default:
		return "Налаштування ще не завершено. Виберіть регіон: /profiles.\n" + optionsText("Регіони", view.Regions)
	}
}

func optionsText(title string, options []Option) string {
	if len(options) == 0 {
		return title + ": немає доступних варіантів."
	}
	parts := make([]string, 0, len(options))
	for _, option := range options {
		parts = append(parts, escape(option.ID)+" — "+escape(option.Name))
	}
	return title + ": " + strings.Join(parts, ", ") + "."
}

func optionName(options []Option, id string) string {
	if id == "" {
		return "не вибрано"
	}
	for _, option := range options {
		if option.ID == id {
			if option.Name != "" {
				return escape(option.Name)
			}
			return escape(option.ID)
		}
	}
	return escape(id)
}

// helpText renders /help: the command list plus the canonical transparency
// notice and the schedule disclaimer.
func helpText() string {
	var builder strings.Builder
	builder.WriteString("<b>Довідка</b>\n")
	builder.WriteString("<b>Команди</b>\n")
	for _, command := range commandList {
		builder.WriteString("/" + command.Name + " — " + command.Description + "\n")
	}
	builder.WriteString("\n<b>Профілі</b>\n")
	builder.WriteString("Фіксовані назви: Home, Work і Family. /profiles змінює регіон, оператор і чергу профілю; /silence вмикає або вимикає окремий профіль; /config змінює спільні для всіх профілів налаштування.\n")
	builder.WriteString("Видалення даних: /config видалити — видаляються усі профілі Home, Work і Family.\n")
	builder.WriteString("\n<b>Позначки статусу</b>\n")
	builder.WriteString("У /now та /all:\n")
	builder.WriteString("· 🔴 відключення\n")
	builder.WriteString("· 🟡 можливе\n")
	builder.WriteString("· 🟢 відключень за графіком не заплановано\n")
	builder.WriteString("Наступний інтервал показує лише /all: 🔴 наступне відключення · 🟡 наступне можливе відключення; /now наступний інтервал не показує.\n")
	builder.WriteString("У розкладі дня: " + dayLegend + "\n")
	builder.WriteString("«Стан невідомий» і «розклад не опубліковано» означають відсутність придатних даних, а не відключення чи відсутність відключень.\n")
	builder.WriteString("У регіонах із кількома операторами /all показує операторів окремо: недоступний оператор позначається окремо й не успадковує час чи впевненість іншого.\n")
	builder.WriteString("Якщо вибрані для профілю регіон, оператор або черга зараз недоступні, команда радить відкрити /profiles; збережений вибір не змінюється автоматично.\n")
	builder.WriteString("Після відключення: ⏱️ Відключення за графіком завершилося — кінець запланованого вікна, не підтвердження живлення.\n")
	builder.WriteString("\n" + privacy.NoticeText() + "\n\n")
	builder.WriteString(scheduleDisclaimer)
	return builder.String()
}

// configText renders the current profile settings and the supported update
// syntax. It is used by /config and after every accepted change.
func configText(view ProfileView) string {
	var builder strings.Builder
	builder.WriteString("<b>Налаштування</b>\n")
	builder.WriteString("Спільні налаштування для всіх профілів.\n")
	builder.WriteString("Профілі: Home, Work і Family (фіксовані назви).\n")
	builder.WriteString(fmt.Sprintf("Попередження: за %d хв\n", view.LeadMinutes))
	builder.WriteString("Сповіщення:\n" + alertLines(view.Alerts) + "\n")
	builder.WriteString("Тихі години: " + quietText(view.QuietHours) + "\n")
	builder.WriteString("Екстрені сповіщення: " + onOff(view.EmergencyBypass) + "\n")
	if view.DeletionRequested {
		builder.WriteString("Дані позначено для видалення: нові сповіщення не надсилатимуться.\n")
	}
	builder.WriteString(menuPrivacyRoute + "\n")
	builder.WriteString("Регіон, оператор і черга: /profiles. Тиша профілю: /silence.\n")
	builder.WriteString("\nЗмінити спільні налаштування:\n")
	builder.WriteString("/config попередження &lt;хвилини&gt;\n")
	builder.WriteString("/config сповіщення увімк|вимк або /config сповіщення &lt;тип&gt; увімк|вимк\n")
	builder.WriteString("/config тихі 23:00-07:00 або /config тихі вимк\n")
	builder.WriteString("/config екстрені увімк|вимк\n")
	builder.WriteString("/config видалити\n")
	builder.WriteString("Видалення охоплює усі профілі Home, Work і Family.\n")
	builder.WriteString("\n" + privacy.NoticeText())
	return builder.String()
}

func onOff(enabled bool) string {
	if enabled {
		return "увімкнено"
	}
	return "вимкнено"
}

func alertLines(alerts AlertToggles) string {
	entries := []struct {
		label   string
		enabled bool
	}{
		{"попередження", alerts.PreWarning},
		{"початок", alerts.Start},
		{"зміна", alerts.Change},
		{"скасування", alerts.Cancellation},
		{"відновлення", alerts.Restoration},
		{"завтра", alerts.TomorrowPublication},
		{"зміни на завтра", alerts.TomorrowRevision},
	}
	lines := make([]string, 0, len(entries))
	for _, entry := range entries {
		lines = append(lines, entry.label+" — "+onOff(entry.enabled))
	}
	return strings.Join(lines, "\n")
}

func quietText(window *QuietWindow) string {
	if window == nil {
		return "не налаштовані"
	}
	return clockText(window.StartMinute) + "–" + clockText(window.EndMinute) + " (Київ)"
}

func clockText(minute int) string {
	if minute < 0 {
		minute = 0
	}
	minute %= 24 * 60
	return fmt.Sprintf("%02d:%02d", minute/60, minute%60)
}

func silenceConfirmation(view ProfileView) string {
	if view.Paused {
		return "Сповіщення вимкнено. Увімкнути: /silence. Тихі години не змінено."
	}
	return "Сповіщення увімкнено. Вимкнути: /silence. Тихі години не змінено."
}

func quietConfirmation(window *QuietWindow) string {
	if window == nil {
		return "Тихі години вимкнено. Звичайні сповіщення надходитимуть за налаштуваннями. Тиша не змінена."
	}
	return "Тихі години: " + quietText(window) + ". Підсумок надсилатиметься за 5 хвилин до початку та в кінці вікна. Тиша не змінена."
}
