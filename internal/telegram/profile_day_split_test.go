package telegram

import (
	"strings"
	"testing"

	"energy-mk/internal/schedule/model"
)

// TestDayLabelledSplitRepeatsLabelAndHeaderOnEveryChunk pins the labelled /day
// split: every emitted chunk starts with the bold profile label followed by the
// dated header, splits only at whole bullet lines, keeps the freshness line
// only on the block's final chunk, and never emits a standalone label.
func TestDayLabelledSplitRepeatsLabelAndHeaderOnEveryChunk(t *testing.T) {
	scope := Scope{Region: "mykolaiv", Operator: "mykolaivoblenergo", Queue: "1.1"}
	h := newHarness(t)
	h.profiles.active = []ScheduleProfile{{Name: "home", Scope: scope}}
	h.status.dayByScope = map[Scope]DayView{
		scope: {
			Queue: "1.1", Label: "2026-11-21", State: model.StateScheduled,
			FetchedAt: renderFetchedAt, Segments: dayCycleSegments(300),
		},
	}
	parts := h.sendAll(t, "/day")
	if len(parts) < 2 {
		t.Fatalf("/day sent %d messages, want an ordered split", len(parts))
	}
	label := "<b>Home</b>"
	prefix := label + "\n" + "Черга <b>1.1</b> розклад на сьогодні (2026-11-21):" + "\n"
	var bullets []string
	for i, part := range parts {
		if part == label {
			t.Fatalf("/day part %d is a standalone label", i)
		}
		if !strings.HasPrefix(part, prefix) {
			t.Fatalf("/day part %d does not start with the label and dated header:\n%s", i, part)
		}
		if units := testUTF16CodeUnits(part); units > maxMessageUTF16Units {
			t.Fatalf("/day part %d has %d UTF-16 units, above %d", i, units, maxMessageUTF16Units)
		}
		last := i == len(parts)-1
		if strings.Contains(part, "Оновлено: 14:20") != last {
			t.Fatalf("/day part %d freshness placement is wrong:\n%s", i, part)
		}
		body := strings.TrimPrefix(part, prefix)
		if last {
			body = strings.TrimSuffix(body, "\n\nОновлено: 14:20")
		}
		bullets = append(bullets, strings.Split(body, "\n")...)
		assertValidBotHTML(t, "labelled day split", part)
	}
	if len(bullets) != 300 {
		t.Fatalf("/day split carried %d bullets, want 300", len(bullets))
	}
	for i, bullet := range bullets {
		if want := dayCycleBullets[i%len(dayCycleBullets)]; bullet != want {
			t.Fatalf("bullet %d = %q, want %q", i, bullet, want)
		}
	}
	if strings.Contains(strings.Join(parts, "\n"), dayLegend) {
		t.Fatalf("/day split repeats the color legend")
	}
}

func TestNamedProfileQualifiedDayPartsRepeatContext(t *testing.T) {
	for _, tc := range []struct {
		name          string
		trust         StatusTrust
		qualification string
	}{
		{"historical", TrustHistorical, historicalLabel},
		{"unknown applicability", TrustApplicabilityUnknown, unknownApplicabilityNotice},
	} {
		t.Run(tc.name, func(t *testing.T) {
			scope := Scope{Region: "mykolaiv", Operator: "mykolaivoblenergo", Queue: "1.1"}
			h := newHarness(t)
			h.profiles.active = []ScheduleProfile{{Name: "home", Scope: scope}}
			h.status.dayByScope = map[Scope]DayView{scope: {
				Queue: "1.1", Label: "2026-11-21", State: model.StateScheduled,
				Trust: tc.trust, Segments: dayCycleSegments(300),
			}}
			parts := h.sendAll(t, "/day")
			if len(parts) < 2 {
				t.Fatalf("got %d parts, want multiple", len(parts))
			}
			for i, part := range parts {
				for _, want := range []string{"<b>Home</b>", "Черга <b>1.1</b>", "2026-11-21", tc.qualification} {
					if !strings.Contains(part, want) {
						t.Errorf("part %d missing %q", i, want)
					}
				}
				if testUTF16CodeUnits(part) > maxMessageUTF16Units {
					t.Errorf("part %d exceeds message limit", i)
				}
			}
		})
	}
}

// TestDayMultiProfilePacksWholeBlockThenIsolatesOversizedSibling proves one
// small labelled block is packed alone before an oversized sibling splits: the
// fixed Home then Work order survives, every chunk keeps its own label and
// dated header, and no profile's content reaches the other's chunk.
func TestDayMultiProfilePacksWholeBlockThenIsolatesOversizedSibling(t *testing.T) {
	home := Scope{Region: "mykolaiv", Operator: "mykolaivoblenergo", Queue: "1.1"}
	work := Scope{Region: "dnipro", Operator: "dnem", Queue: "2.1"}
	h := newHarness(t)
	h.profiles.active = []ScheduleProfile{{Name: "home", Scope: home}, {Name: "work", Scope: work}}
	h.status.dayByScope = map[Scope]DayView{
		home: {Queue: "1.1", Label: "2026-11-21", State: model.StateNoScheduledOutages},
		work: {
			Queue: "2.1", Label: "2026-11-21", State: model.StateScheduled,
			FetchedAt: renderFetchedAt, Segments: dayCycleSegments(300),
		},
	}
	parts := h.sendAll(t, "/day")
	if len(parts) < 3 {
		t.Fatalf("/day sent %d messages, want the packed Home block plus split Work chunks", len(parts))
	}
	wantHome := "<b>Home</b>\n" + "Черга <b>1.1</b> розклад на сьогодні (2026-11-21): 🟢 відключень не заплановано."
	if parts[0] != wantHome {
		t.Fatalf("home block = %q, want %q", parts[0], wantHome)
	}
	workPrefix := "<b>Work</b>\n" + "Черга <b>2.1</b> розклад на сьогодні (2026-11-21):\n"
	for i, part := range parts[1:] {
		if !strings.HasPrefix(part, workPrefix) {
			t.Fatalf("work part %d does not start with its label and dated header:\n%s", i, part)
		}
		if strings.Contains(part, "<b>Home</b>") && i > 0 {
			t.Fatalf("work part %d repeats the Home label:\n%s", i, part)
		}
		if strings.Contains(part, "Черга <b>1.1</b>") {
			t.Fatalf("work part %d carries the home queue:\n%s", i, part)
		}
	}
	if len(h.status.scopes) != 2 || h.status.scopes[0] != home || h.status.scopes[1] != work {
		t.Fatalf("status lookups = %v, want sequential %v then %v", h.status.scopes, home, work)
	}
}

// TestDaySplitBlockCountsLabelAgainstTheBound pins the label's UTF-16 cost: a
// line that fits the outbound bound unlabelled no longer fits once the label
// and dated header prefix it, so the fixed too-long fallback replaces a
// truncated labelled message.
func TestDaySplitBlockCountsLabelAgainstTheBound(t *testing.T) {
	label := "<b>Home</b>"
	line := strings.Repeat("я", maxMessageUTF16Units-testUTF16CodeUnits(label))
	block := dayBlock{label: label, lines: []string{line}}
	if got := splitDayBlock(block); len(got) != 1 || got[0] != messageTooLongFallback {
		t.Fatalf("labelled oversize reply = %q, want the fixed fallback", got)
	}
	block.lines = []string{strings.Repeat("я", maxMessageUTF16Units-testUTF16CodeUnits(label)-1)}
	if got := splitDayBlock(block); len(got) != 1 || got[0] != label+"\n"+block.lines[0] {
		t.Fatalf("labelled fitting reply = %q, want one %d-unit message", got, maxMessageUTF16Units)
	}
}
