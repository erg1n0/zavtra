package telegram

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"energy-mk/internal/schedule/model"
)

// assertLabelledWithinBound pins the outbound contract shared by the split
// replies: every message fits the UTF-16 bound, begins with the profile
// label, and is valid bot HTML.
func assertLabelledWithinBound(t *testing.T, command string, parts []string, label string) {
	t.Helper()
	if len(parts) == 0 {
		t.Fatalf("%s sent no messages", command)
	}
	for i, part := range parts {
		if units := testUTF16CodeUnits(part); units > maxMessageUTF16Units {
			t.Fatalf("%s message %d has %d UTF-16 units, above %d", command, i, units, maxMessageUTF16Units)
		}
		if !strings.HasPrefix(part, label+"\n") {
			t.Fatalf("%s message %d does not start with the profile label:\n%s", command, i, part)
		}
		assertValidBotHTML(t, fmt.Sprintf("%s message %d", command, i), part)
	}
}

// assertReconstructed proves the split messages carry the original block
// content exactly once and in order: stripping each repeated label and
// rejoining the lines reproduces the unsplit block byte for byte, so no line
// was broken, dropped, duplicated, or reordered.
func assertReconstructed(t *testing.T, parts []string, label, want string) {
	t.Helper()
	var lines []string
	for _, part := range parts {
		if !strings.HasPrefix(part, label+"\n") {
			t.Fatalf("message does not start with the profile label:\n%s", part)
		}
		lines = append(lines, strings.Split(strings.TrimPrefix(part, label+"\n"), "\n")...)
	}
	if got := strings.Join(lines, "\n"); got != want {
		t.Fatalf("split reply lost, duplicated, or reordered content:\ngot:\n%s\nwant:\n%s", got, want)
	}
}

// TestAllLabelledMaximumRegionBlockFitsOutboundBound is the labelled
// maximum-case region bound required beside the existing
// TestRenderRegionMaximumDniproFitsTelegramLimit, which measures only the
// unlabelled report: the largest enabled trial region under one profile label
// stays within the outbound bound on every message, keeps every queue row
// exactly once in order, and keeps the freshness line on the final message
// only.
func TestAllLabelledMaximumRegionBlockFitsOutboundBound(t *testing.T) {
	summary := maxDniproSummary()
	h := newHarness(t)
	h.profiles.active = []ScheduleProfile{{Name: "home", Scope: Scope{Region: "dnipro", Operator: "dnem", Queue: "1.1"}}}
	h.status.region = summary

	parts := h.sendAll(t, "/all")
	label := "<b>Home</b>"
	assertLabelledWithinBound(t, "/all", parts, label)
	// The labelled maximum-case report must fit as one message: the label is
	// the only addition over the unlabelled report, and no split is needed.
	if len(parts) != 1 {
		t.Fatalf("/all labelled maximum reply = %d messages, want exactly one within %d UTF-16 units",
			len(parts), maxMessageUTF16Units)
	}
	assertReconstructed(t, parts, label, renderRegion(summary))

	joined := strings.Join(parts, "\n")
	if got := strings.Count(joined, "Черга <b>"); got != 24 {
		t.Fatalf("labelled maximum reply lists %d queue rows, want 24", got)
	}
	if got := strings.Count(joined, "Оновлено: 14:20"); got != 1 {
		t.Fatalf("freshness line appears %d times, want once:\n%s", got, joined)
	}
	if !strings.Contains(parts[len(parts)-1], "Оновлено: 14:20") {
		t.Fatalf("freshness line is not on the final message:\n%s", parts[len(parts)-1])
	}
	if strings.Contains(joined, "🔴 відключення · 🟣 можливе") {
		t.Fatalf("labelled maximum reply repeats the legend line:\n%s", joined)
	}
}

// oversizedRegionSummary builds a region whose labelled block alone exceeds
// the outbound bound, so the reply must fall back to whole queue and
// operator-group lines.
func oversizedRegionSummary(queuesPerOperator int) RegionSummary {
	names := map[model.OperatorID]string{"dnem": "ДнЕМ (ДТЕК)", "tsek": "ЦЕК"}
	groups := make([]OperatorGroup, 0, 2)
	for g, operator := range []model.OperatorID{"dnem", "tsek"} {
		queues := make([]NowView, 0, queuesPerOperator)
		for i := 1; i <= queuesPerOperator; i++ {
			queues = append(queues, NowView{
				Queue:   model.QueueKey(fmt.Sprintf("%d.%d", g+1, i)),
				State:   model.StateScheduled,
				Current: definite("14:00", "16:00"),
				Next:    definite("19:00", "21:00"),
			})
		}
		groups = append(groups, OperatorGroup{Operator: operator, OperatorName: names[operator], Queues: queues})
	}
	return RegionSummary{
		Region:     "dnipro",
		RegionName: "Дніпропетровська область",
		Label:      "2026-11-21",
		FetchedAt:  time.Date(2026, 11, 21, 12, 20, 0, 0, time.UTC),
		Groups:     groups,
	}
}

// TestAllSplitsOversizedLabelledBlockAtWholeLines pins the region fallback: a
// single labelled block above the bound splits at whole queue and
// operator-group lines, repeats the label on every message, keeps the region
// header and each operator heading exactly once, and keeps the freshness
// line only on the final message with no legend and no lost or interleaved
// content.
func TestAllSplitsOversizedLabelledBlockAtWholeLines(t *testing.T) {
	summary := oversizedRegionSummary(60)
	h := newHarness(t)
	h.profiles.active = []ScheduleProfile{{Name: "home", Scope: Scope{Region: "dnipro", Operator: "dnem", Queue: "1.1"}}}
	h.status.region = summary

	parts := h.sendAll(t, "/all")
	if len(parts) < 2 {
		t.Fatalf("/all sent %d messages, want an ordered split", len(parts))
	}
	label := "<b>Home</b>"
	assertLabelledWithinBound(t, "/all", parts, label)
	assertReconstructed(t, parts, label, renderRegion(summary))

	joined := strings.Join(parts, "\n")
	if got := strings.Count(joined, "<b>Дніпропетровська область · 21.11.2026</b>"); got != 1 {
		t.Fatalf("region header appears %d times, want once", got)
	}
	for _, operator := range []string{"<b>ДнЕМ (ДТЕК)</b>", "<b>ЦЕК</b>"} {
		if got := strings.Count(joined, operator); got != 1 {
			t.Fatalf("operator heading %s appears %d times, want once", operator, got)
		}
	}
	if got := strings.Count(joined, "Черга <b>"); got != 120 {
		t.Fatalf("split reply lists %d queue rows, want 120", got)
	}
	if got := strings.Count(joined, "Оновлено: 14:20"); got != 1 {
		t.Fatalf("freshness line appears %d times, want once:\n%s", got, joined)
	}
	if !strings.HasSuffix(parts[len(parts)-1], "Оновлено: 14:20") {
		t.Fatalf("freshness line is not on the final message:\n%s", parts[len(parts)-1])
	}
	if strings.Contains(joined, "🔴 відключення · 🟣 можливе") {
		t.Fatalf("split reply repeats the legend line:\n%s", joined)
	}
}

// bigNowView builds a /now view whose region line leaves only one whole
// profile block per message, so the reply must split at block boundaries.
func bigNowView(marker string, queue model.QueueKey) NowView {
	return NowView{
		Region:             model.RegionID("region-" + marker),
		RegionName:         strings.Repeat(marker, 3000),
		Queue:              queue,
		Label:              "2026-11-21",
		State:              model.StateNoScheduledOutages,
		PreviousDayCovered: true,
	}
}

// TestNowSplitsOversizedWholeProfileBlocksInOrder proves /now shares the
// ordered multi-message route: whole labelled profile blocks, fixed Home
// then Work order, every message within the bound, and no profile's content
// in its sibling's message.
func TestNowSplitsOversizedWholeProfileBlocksInOrder(t *testing.T) {
	home := Scope{Region: "mykolaiv", Operator: "mykolaivoblenergo", Queue: "1.1"}
	work := Scope{Region: "dnipro", Operator: "dnem", Queue: "2.2"}
	h := newHarness(t)
	h.profiles.active = []ScheduleProfile{{Name: "home", Scope: home}, {Name: "work", Scope: work}}
	h.status.nowByScope = map[Scope]NowView{
		home: bigNowView("Х", home.Queue),
		work: bigNowView("Ц", work.Queue),
	}

	parts := h.sendAll(t, "/now")
	if len(parts) != 2 {
		t.Fatalf("/now sent %d messages, want 2 whole profile blocks", len(parts))
	}
	for i, part := range parts {
		if units := testUTF16CodeUnits(part); units > maxMessageUTF16Units {
			t.Fatalf("/now message %d has %d UTF-16 units, above %d", i, units, maxMessageUTF16Units)
		}
		assertValidBotHTML(t, fmt.Sprintf("now message %d", i), part)
	}
	if !strings.HasPrefix(parts[0], "<b>Home</b>\n") {
		t.Fatalf("/now message 0 does not start with the Home label:\n%s", parts[0])
	}
	if !strings.HasPrefix(parts[1], "<b>Work</b>\n") {
		t.Fatalf("/now message 1 does not start with the Work label:\n%s", parts[1])
	}
	if strings.Contains(parts[0], "<b>Work</b>") || strings.Contains(parts[1], "<b>Home</b>") {
		t.Fatalf("profile blocks interleaved across messages:\n%s\n---\n%s", parts[0], parts[1])
	}
	if !strings.Contains(parts[0], strings.Repeat("Х", 3000)) || strings.Contains(parts[0], strings.Repeat("Ц", 3000)) {
		t.Fatalf("/now message 0 does not carry only the Home block")
	}
	if !strings.Contains(parts[1], strings.Repeat("Ц", 3000)) || strings.Contains(parts[1], strings.Repeat("Х", 3000)) {
		t.Fatalf("/now message 1 does not carry only the Work block")
	}
}

// TestSplitLabelledBlocksPacksWholeBlocksThenWholeLines pins the shared
// splitter behind /now and /all: whole labelled blocks first with a blank
// line between them, an oversized block split at whole body lines with the
// label on every chunk and the freshness line only on the final chunk, and a
// line that cannot fit answered by the fixed too-long fallback instead of a
// truncated message.
func TestSplitLabelledBlocksPacksWholeBlocksThenWholeLines(t *testing.T) {
	whole := splitLabelledBlocks([]labelledBlock{
		newLabelledBlock("home", strings.Repeat("А", 100)),
		newLabelledBlock("work", strings.Repeat("Б", 100)),
	})
	if len(whole) != 1 {
		t.Fatalf("two small blocks sent %d messages, want 1", len(whole))
	}
	want := "<b>Home</b>\n" + strings.Repeat("А", 100) + "\n\n<b>Work</b>\n" + strings.Repeat("Б", 100)
	if whole[0] != want {
		t.Fatalf("packed message = %q, want %q", whole[0], want)
	}

	two := splitLabelledBlocks([]labelledBlock{
		newLabelledBlock("home", strings.Repeat("А", 3000)),
		newLabelledBlock("work", strings.Repeat("Б", 3000)),
	})
	if len(two) != 2 {
		t.Fatalf("two oversized blocks sent %d messages, want 2", len(two))
	}
	if !strings.HasPrefix(two[0], "<b>Home</b>\n") || !strings.HasPrefix(two[1], "<b>Work</b>\n") {
		t.Fatalf("block order or labels wrong:\n%s\n---\n%s", two[0], two[1])
	}
	for i, part := range two {
		if units := testUTF16CodeUnits(part); units > maxMessageUTF16Units {
			t.Fatalf("message %d has %d UTF-16 units, above %d", i, units, maxMessageUTF16Units)
		}
	}

	lines := make([]string, 0, 400)
	for i := range 400 {
		lines = append(lines, fmt.Sprintf("Черга <b>1.%d</b> — значення", i))
	}
	body := strings.Join(lines, "\n") + "\n\nОновлено: 14:20"
	split := splitLabelledBlocks([]labelledBlock{newLabelledBlock("home", body)})
	if len(split) < 2 {
		t.Fatalf("oversized block sent %d messages, want an ordered split", len(split))
	}
	label := "<b>Home</b>"
	assertLabelledWithinBound(t, "split", split, label)
	assertReconstructed(t, split, label, body)
	if got := strings.Count(strings.Join(split, "\n"), "Оновлено: 14:20"); got != 1 {
		t.Fatalf("freshness line appears %d times, want once", got)
	}
	if !strings.HasSuffix(split[len(split)-1], "Оновлено: 14:20") {
		t.Fatalf("freshness line is not on the final chunk:\n%s", split[len(split)-1])
	}

	unsplittable := splitLabelledBlocks([]labelledBlock{
		newLabelledBlock("home", strings.Repeat("А", maxMessageUTF16Units)),
	})
	if len(unsplittable) != 1 || unsplittable[0] != messageTooLongFallback {
		t.Fatalf("unsplittable line reply = %q, want the fixed fallback", unsplittable)
	}
}
