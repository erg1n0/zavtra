package telegram

import (
	"strings"
	"testing"

	"energy-mk/internal/schedule/model"
)

var statusEmoji = []string{"🔴", "🟡", "🟢"}

func assertNoStatusColor(t *testing.T, label, text string) {
	t.Helper()
	for _, emoji := range statusEmoji {
		if strings.Contains(text, emoji) {
			t.Fatalf("%s contains a current-status color %s:\n%s", label, emoji, text)
		}
	}
}

func TestTrustGateAllowsColorsOnlyForTrustedViews(t *testing.T) {
	cases := []struct {
		name  string
		view  NowView
		want  string
		trust StatusTrust
	}{
		{
			name:  "definite current is red",
			view:  NowView{State: model.StateScheduled, Current: definite("14:00", "16:00")},
			want:  "🔴 Відключення за графіком",
			trust: TrustTrusted,
		},
		{
			name:  "possible current is yellow",
			view:  NowView{State: model.StateScheduled, PossibleCurrent: possible("14:00", "16:00")},
			want:  "🟡 Можливе відключення за графіком",
			trust: TrustTrusted,
		},
		{
			name:  "clear with previous coverage is green",
			view:  NowView{State: model.StateNoScheduledOutages, PreviousDayCovered: true},
			want:  "🟢 Відключень не заплановано",
			trust: TrustTrusted,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			tc.view.Trust = tc.trust
			if got := renderNow(tc.view); !strings.Contains(got, tc.want) {
				t.Fatalf("renderNow = %q, want %q", got, tc.want)
			}
		})
	}
}

func TestTrustGateSuppressesColorsUnderEmergencyAndUntrustedData(t *testing.T) {
	untrusted := []struct {
		name string
		view NowView
	}{
		{name: "stale", view: NowView{State: model.StateScheduled, Stale: true, Current: definite("14:00", "16:00")}},
		{name: "unknown", view: NowView{State: model.StateUnknown}},
		{name: "unpublished", view: NowView{State: model.StateUnpublished}},
		{name: "unresolved emergency", view: NowView{
			State: model.StateScheduled, Trust: TrustSuppressed, Current: definite("14:00", "16:00"),
		}},
	}
	for _, tc := range untrusted {
		t.Run(tc.name, func(t *testing.T) {
			assertNoStatusColor(t, "renderNow", renderNow(tc.view))
			if got := queueStatusText(tc.view); strings.ContainsAny(got, "🔴🟡🟢") {
				t.Fatalf("queueStatusText = %q, want no current-status color", got)
			}
		})
	}
}

// TestTerminalMidnightIntervalKeepsTrustRendering pins the accepted
// 23:30–00:00 current interval against the unchanged trust presentation: a
// trusted fresh schedule keeps its red current status, while emergency,
// stale, unpublished, and unknown data show no status color and no all-clear;
// unresolved evidence uses the historical label.
func TestTerminalMidnightIntervalKeepsTrustRendering(t *testing.T) {
	terminal := &IntervalView{
		StartLocal: "23:30", EndLocal: "00:00",
		Certainty: model.CertaintyDefinite, Position: PositionCurrent,
	}
	cases := []struct {
		name           string
		view           NowView
		wantStatus     string
		wantEmergency  bool
		wantHistorical bool
		wantSentences  []string
	}{
		{
			name: "trusted fresh scheduled",
			view: NowView{
				Queue: "1.1", Label: "2026-11-30",
				State: model.StateScheduled, Trust: TrustTrusted, Current: terminal,
			},
			wantStatus:    "🔴 Відключення за графіком",
			wantSentences: []string{"до 00:00"},
		},
		{
			name: "active emergency",
			view: NowView{
				RegionName: "Миколаївщина", Queue: "1.1", Label: "2026-11-30",
				State: model.StateScheduled, Trust: TrustEmergency, Current: terminal,
			},
			wantEmergency: true,
		},
		{
			name: "unknown emergency",
			view: NowView{
				RegionName: "Миколаївщина", Queue: "1.1", Label: "2026-11-30",
				State: model.StateScheduled, Trust: TrustHistorical, Current: terminal,
			},
			wantHistorical: true,
			wantSentences:  []string{"23:30–00:00"},
		},
		{
			name: "stale",
			view: NowView{
				Queue: "1.1", Label: "2026-11-30",
				State: model.StateScheduled, Stale: true, Trust: TrustSuppressed, Current: terminal,
			},
			wantSentences: []string{"дані джерела застаріли"},
		},
		{
			name: "unpublished",
			view: NowView{
				Queue: "1.1", Label: "2026-11-30",
				State: model.StateUnpublished, Trust: TrustSuppressed, Current: terminal,
			},
			wantSentences: []string{"ще не опубліковано"},
		},
		{
			name: "unknown",
			view: NowView{
				Queue: "1.1", Label: "2026-11-30",
				State: model.StateUnknown, Trust: TrustSuppressed, Current: terminal,
			},
			wantSentences: []string{"невідомий"},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			text := renderNow(tc.view)
			if tc.wantStatus != "" {
				if !strings.Contains(text, tc.wantStatus) {
					t.Fatalf("renderNow = %q, want %q", text, tc.wantStatus)
				}
			} else {
				assertNoStatusColor(t, "renderNow", text)
				if strings.Contains(text, "Відключень не заплановано") {
					t.Fatalf("renderNow = %q, want no all-clear claim", text)
				}
			}
			if tc.wantEmergency != strings.Contains(text, emergencyHeadline) {
				t.Fatalf("renderNow = %q, emergency headline = %v, want %v", text, !tc.wantEmergency, tc.wantEmergency)
			}
			if tc.wantHistorical != strings.HasPrefix(text, "<b>"+historicalLabel+"</b>") {
				t.Fatalf("renderNow = %q, historical label = %v, want %v", text, !tc.wantHistorical, tc.wantHistorical)
			}
			for _, want := range tc.wantSentences {
				if !strings.Contains(text, want) {
					t.Fatalf("renderNow = %q, want %q", text, want)
				}
			}

			row := queueStatusText(tc.view)
			switch {
			case tc.wantStatus != "":
				if want := "🔴 · до 00:00"; row != want {
					t.Fatalf("queueStatusText = %q, want %q", row, want)
				}
			case tc.wantHistorical:
				if row != historicalLabel {
					t.Fatalf("queueStatusText = %q, want %q", row, historicalLabel)
				}
			default:
				assertNoStatusColor(t, "queueStatusText", row)
			}
		})
	}
}

func TestTrustGateRendersWarningOnlyUnderActiveEmergency(t *testing.T) {
	view := NowView{
		RegionName: "Миколаївщина",
		Queue:      "1.1",
		State:      model.StateScheduled,
		Trust:      TrustEmergency,
		Current:    definite("14:00", "16:00"),
	}
	got := renderNow(view)
	assertNoStatusColor(t, "emergency /now", got)
	if !strings.Contains(got, emergencyHeadline) {
		t.Fatalf("emergency /now = %q, want headline %q", got, emergencyHeadline)
	}
	for _, forbidden := range []string{"GPV", "ГПВ", "призупин", "скасован", "Відключень не заплановано"} {
		if strings.Contains(got, forbidden) {
			t.Fatalf("emergency /now contains forbidden %q:\n%s", forbidden, got)
		}
	}

	row := queueStatusText(view)
	assertNoStatusColor(t, "emergency /all row", row)

	region := renderRegion(RegionSummary{
		RegionName: "Миколаївщина",
		Label:      "2026-11-30",
		Emergency:  true,
		Groups: []OperatorGroup{{Queues: []NowView{
			view,
			{Queue: "1.2", State: model.StateNoScheduledOutages, Trust: TrustEmergency},
		}}},
	})
	assertNoStatusColor(t, "emergency /all", region)
	if !strings.Contains(region, emergencyHeadline) {
		t.Fatalf("emergency /all = %q, want headline %q", region, emergencyHeadline)
	}
}

func TestTrustGateSuppressesDayColors(t *testing.T) {
	segments := []DaySegment{
		{Kind: DaySegmentOutage, StartLocal: "14:00", EndLocal: "16:00", Certainty: model.CertaintyDefinite},
		{Kind: DaySegmentOutage, StartLocal: "18:00", EndLocal: "19:00", Certainty: model.CertaintyPossible},
		{Kind: DaySegmentPowerGap, StartLocal: "16:00", EndLocal: "18:00"},
	}
	cases := map[string]DayView{
		"active emergency":     {State: model.StateScheduled, Trust: TrustEmergency, Segments: segments},
		"unresolved emergency": {State: model.StateScheduled, Trust: TrustSuppressed, Segments: segments},
	}
	for name, view := range cases {
		t.Run(name, func(t *testing.T) {
			reply := newDayReply(view, "Черга 1.1 · 30.11.2026")
			text := strings.Join(reply.lines, "\n")
			assertNoStatusColor(t, "day reply", text)
		})
	}
}

// TestTrustGateLeavesDniproTrusted pins that a region without official
// emergency evidence keeps its ordinary source-local colors.
func TestTrustGateLeavesDniproTrusted(t *testing.T) {
	view := NowView{
		Region: "dnipro", Queue: "1.1", State: model.StateScheduled,
		Trust: TrustTrusted, Current: definite("14:00", "16:00"),
	}
	if got := renderNow(view); !strings.Contains(got, "🔴 Відключення за графіком") {
		t.Fatalf("dnipro renderNow = %q, want the unchanged red headline", got)
	}
	if got := queueStatusText(view); !strings.Contains(got, "🔴 · до 16:00") {
		t.Fatalf("dnipro /all row = %q, want the unchanged red status", got)
	}
}
