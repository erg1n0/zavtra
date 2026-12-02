package status_test

import (
	"strings"
	"testing"
	"time"

	"energy-mk/internal/schedule/model"
	"energy-mk/internal/schedule/status"
)

func queueInterval(queue model.QueueKey, label string, hour, minute, endHour, endMinute int) model.Interval {
	iv := interval(label, hour, minute, endHour, endMinute, model.CertaintyDefinite)
	iv.Queue = queue
	iv.ID = string(queue) + "/" + label + "/" + iv.Start.UTC().Format("150405") + "-" + iv.End.UTC().Format("150405")
	return iv
}

func queueIntervalPossible(queue model.QueueKey, label string, hour, minute, endHour, endMinute int) model.Interval {
	iv := interval(label, hour, minute, endHour, endMinute, model.CertaintyPossible)
	iv.Queue = queue
	iv.ID = string(queue) + "/" + label + "/" + iv.Start.UTC().Format("150405") + "-" + iv.End.UTC().Format("150405")
	return iv
}

func queueSnapshot(queue model.QueueKey, label string, state model.PublicationState, intervals ...model.Interval) model.Snapshot {
	snap := snapshot(label, state, intervals...)
	snap.Queue = queue
	snap.ID = "snap-" + string(queue) + "-" + label
	return snap
}

// forbiddenClaims are wordings that would assert measured household power or a
// verified physical restoration. Status copy is schedule-derived only.
var forbiddenClaims = []string{
	"світло",
	"електроене",
	"енергія є",
	"енергії немає",
	"відновлено",
	"відновлення",
	"перевірено",
	"фактично",
	"у вас вдома",
	"у вашому домі",
	"підтверджено відновлення",
}

func assertNoForbiddenClaims(t *testing.T, text string) {
	t.Helper()
	lower := strings.ToLower(text)
	for _, claim := range forbiddenClaims {
		if strings.Contains(lower, claim) {
			t.Fatalf("copy contains measured-power or verified-restoration claim %q:\n%s", claim, text)
		}
	}
}

func TestNowTextScheduledOutageWording(t *testing.T) {
	resolver := newResolver(t, local(t, "2026-11-17", 15, 0))
	snap := snapshot("2026-11-17", model.StateScheduled,
		interval("2026-11-17", 14, 0, 16, 0, model.CertaintyDefinite))

	text := status.NowText(resolver.Now([]model.Snapshot{snap}, "1.1"))

	if !strings.Contains(text, "За розкладом зараз відключення: 14:00–16:00") {
		t.Fatalf("copy = %q, want scheduled outage wording", text)
	}
	if !strings.Contains(text, "Джерело розкладу: ranok") {
		t.Fatalf("copy = %q, want source attribution", text)
	}
	assertNoForbiddenClaims(t, text)
}

func TestNowTextPossibleIsNeitherCurrentOutageNorAllClear(t *testing.T) {
	resolver := newResolver(t, local(t, "2026-11-17", 10, 30))
	snap := snapshot("2026-11-17", model.StateScheduled,
		interval("2026-11-17", 10, 0, 12, 0, model.CertaintyPossible))

	text := status.NowText(resolver.Now([]model.Snapshot{snap}, "1.1"))

	if !strings.Contains(text, "можливе відключення: 10:00–12:00") {
		t.Fatalf("copy = %q, want possible-outage wording", text)
	}
	if strings.Contains(text, "зараз відключення:") {
		t.Fatalf("copy = %q, must not report a possible interval as a current outage", text)
	}
	if strings.Contains(text, "не заплановано") || strings.Contains(text, "немає") {
		t.Fatalf("copy = %q, must not read as an all-clear", text)
	}
	assertNoForbiddenClaims(t, text)
}

func TestDayTextKeepsPossibleIntervalsSeparate(t *testing.T) {
	resolver := newResolver(t, local(t, "2026-11-17", 15, 0))
	snap := snapshot("2026-11-17", model.StateScheduled,
		interval("2026-11-17", 14, 0, 16, 0, model.CertaintyDefinite),
		interval("2026-11-17", 18, 0, 20, 0, model.CertaintyPossible))

	text := status.DayText(resolver.Day([]model.Snapshot{snap}, "1.1", "2026-11-17"))

	if !strings.Contains(text, "• 14:00–16:00 — відключення (зараз)") {
		t.Fatalf("copy = %q, want definite interval line", text)
	}
	if !strings.Contains(text, "• 18:00–20:00 — можливе відключення (далі)") {
		t.Fatalf("copy = %q, want separate possible interval line", text)
	}
	if strings.Contains(text, "— можливе відключення (зараз)") {
		t.Fatalf("copy = %q, possible interval must not be a current outage", text)
	}
	assertNoForbiddenClaims(t, text)
}

func TestTomorrowUnpublishedCopyIsNotAnAllClear(t *testing.T) {
	resolver := newResolver(t, local(t, "2026-11-17", 20, 0))
	today := snapshot("2026-11-17", model.StateScheduled,
		interval("2026-11-17", 14, 0, 16, 0, model.CertaintyDefinite))

	text := status.TomorrowText(resolver.Tomorrow([]model.Snapshot{today}, "1.1"))

	if !strings.Contains(text, "ще не опубліковано") {
		t.Fatalf("copy = %q, want unpublished wording", text)
	}
	if strings.Contains(text, "не заплановано") {
		t.Fatalf("copy = %q, must not describe an unpublished day as free of outages", text)
	}
	assertNoForbiddenClaims(t, text)
}

func TestStaleAndUnknownCopy(t *testing.T) {
	resolver := newResolver(t, local(t, "2026-11-17", 15, 0))
	stale := snapshot("2026-11-17", model.StateScheduled,
		interval("2026-11-17", 14, 0, 16, 0, model.CertaintyDefinite))
	stale.Stale = true

	nowText := status.NowText(resolver.Now([]model.Snapshot{stale}, "1.1"))
	if !strings.Contains(nowText, "застаріли") {
		t.Fatalf("now copy = %q, want stale wording", nowText)
	}
	dayText := status.DayText(resolver.Day([]model.Snapshot{stale}, "1.1", "2026-11-17"))
	if !strings.Contains(dayText, "застаріли") {
		t.Fatalf("day copy = %q, want stale wording", dayText)
	}
	if strings.Contains(dayText, "14:00") {
		t.Fatalf("day copy = %q, stale intervals must not be shown", dayText)
	}
	assertNoForbiddenClaims(t, nowText+dayText)
}

func TestCopyNeverClaimsMeasuredPowerOrVerifiedRestoration(t *testing.T) {
	resolver := newResolver(t, local(t, "2026-11-17", 15, 0))
	definite := snapshot("2026-11-17", model.StateScheduled,
		interval("2026-11-17", 14, 0, 16, 0, model.CertaintyDefinite))
	possible := snapshot("2026-11-17", model.StateScheduled,
		interval("2026-11-17", 14, 0, 16, 0, model.CertaintyPossible))
	empty := snapshot("2026-11-17", model.StateNoScheduledOutages)
	unknown := snapshot("2026-11-17", model.StateUnknown)

	texts := []string{
		status.NowText(resolver.Now([]model.Snapshot{definite}, "1.1")),
		status.NowText(resolver.Now([]model.Snapshot{possible}, "1.1")),
		status.NowText(resolver.Now([]model.Snapshot{empty}, "1.1")),
		status.NowText(resolver.Now([]model.Snapshot{unknown}, "1.1")),
		status.NowText(resolver.Now(nil, "1.1")),
		status.DayText(resolver.Day([]model.Snapshot{definite}, "1.1", "2026-11-17")),
		status.DayText(resolver.Day([]model.Snapshot{empty}, "1.1", "2026-11-17")),
		status.TomorrowText(resolver.Tomorrow(nil, "1.1")),
		status.RegionText(resolver.RegionSummary(
			[]model.Snapshot{definite},
			"mykolaiv",
			[]status.QueueRef{{Queue: "1.1", Operator: "mykolaivoblenergo"}, {Queue: "1.2", Operator: "mykolaivoblenergo"}},
		)),
	}
	for _, text := range texts {
		assertNoForbiddenClaims(t, text)
	}
}

func TestRegionSummaryGroupsByOperatorAndShowsUnpublishedQueues(t *testing.T) {
	now := local(t, "2026-11-17", 10, 30)
	resolver := newResolver(t, now)

	first := queueSnapshot("1.1", "2026-11-17", model.StateScheduled,
		queueInterval("1.1", "2026-11-17", 14, 0, 16, 0))
	first.Region, first.Operator = "dnipro", "dnem"
	third := queueSnapshot("2.1", "2026-11-17", model.StateScheduled,
		queueIntervalPossible("2.1", "2026-11-17", 10, 0, 12, 0))
	third.Region, third.Operator = "dnipro", "cek"
	queues := []status.QueueRef{
		{Queue: "2.1", Operator: "cek"},
		{Queue: "1.2", Operator: "dnem"},
		{Queue: "1.1", Operator: "dnem"},
	}

	summary := resolver.RegionSummary([]model.Snapshot{first, third}, "dnipro", queues)

	if len(summary.Groups) != 2 {
		t.Fatalf("groups = %d, want 2", len(summary.Groups))
	}
	if summary.Groups[0].Operator != "cek" || summary.Groups[1].Operator != "dnem" {
		t.Fatalf("operator order = %q,%q, want cek,dnem", summary.Groups[0].Operator, summary.Groups[1].Operator)
	}
	if len(summary.Groups[1].Queues) != 2 {
		t.Fatalf("dnem queues = %d, want 2", len(summary.Groups[1].Queues))
	}
	if summary.Groups[1].Queues[0].Queue != "1.1" || summary.Groups[1].Queues[1].Queue != "1.2" {
		t.Fatalf("dnem queue order = %q,%q, want 1.1,1.2", summary.Groups[1].Queues[0].Queue, summary.Groups[1].Queues[1].Queue)
	}
	if got := summary.Groups[1].Queues[1].State; got != model.StateUnpublished {
		t.Fatalf("queue 1.2 state = %q, want unpublished", got)
	}
	if summary.Groups[0].Queues[0].PossibleCurrent == nil {
		t.Fatalf("queue 2.1 possible current = nil, want the possible interval")
	}

	text := status.RegionText(summary)
	for _, want := range []string{"Оператор: cek", "Оператор: dnem", "Черга 1.1", "Черга 1.2", "Черга 2.1", "розклад ще не опубліковано", "можливе відключення"} {
		if !strings.Contains(text, want) {
			t.Fatalf("region copy missing %q:\n%s", want, text)
		}
	}
	if strings.Contains(text, "зараз відключення:") {
		t.Fatalf("region copy = %q, possible interval reported as current outage", text)
	}
	assertNoForbiddenClaims(t, text)
}

// TestRegionSummaryKeepsSiblingOperatorSnapshotsApart covers a region where two
// operators publish the same queue key. The newest snapshot for queue 1.2
// belongs to the sibling operator (and even a newer one to another region), so
// selecting by queue key alone would mask dnem's own scheduled publication.
func TestRegionSummaryKeepsSiblingOperatorSnapshotsApart(t *testing.T) {
	now := local(t, "2026-11-17", 10, 30)
	resolver := newResolver(t, now)

	own := queueSnapshot("1.2", "2026-11-17", model.StateScheduled,
		queueInterval("1.2", "2026-11-17", 11, 0, 12, 0))
	own.Region = "dnipro"
	own.Operator = "dnem"

	sibling := queueSnapshot("1.2", "2026-11-17", model.StateUnpublished)
	sibling.ID = "snap-tsek-1.2"
	sibling.Region = "dnipro"
	sibling.Operator = "tsek"
	sibling.Provenance.FetchedAt = own.Provenance.FetchedAt.Add(20 * time.Minute)

	otherRegion := queueSnapshot("1.2", "2026-11-17", model.StateUnpublished)
	otherRegion.ID = "snap-mykolaiv-1.2"
	otherRegion.Region = "mykolaiv"
	otherRegion.Operator = "dnem"
	otherRegion.Provenance.FetchedAt = own.Provenance.FetchedAt.Add(40 * time.Minute)

	queues := []status.QueueRef{
		{Operator: "dnem", Queue: "1.2"},
		{Operator: "tsek", Queue: "1.2"},
	}
	summary := resolver.RegionSummary([]model.Snapshot{own, sibling, otherRegion}, "dnipro", queues)

	views := make(map[model.OperatorID]status.NowView)
	for _, group := range summary.Groups {
		for _, view := range group.Queues {
			views[group.Operator] = view
		}
	}
	if len(views) != 2 {
		t.Fatalf("operator groups = %d, want 2", len(views))
	}

	dnem, ok := views["dnem"]
	if !ok {
		t.Fatalf("dnem group missing: %+v", summary.Groups)
	}
	if dnem.State != model.StateScheduled || dnem.Stale {
		t.Fatalf("dnem queue state = %q stale=%v, want its own scheduled publication", dnem.State, dnem.Stale)
	}
	if dnem.Operator != "dnem" || dnem.Queue != "1.2" {
		t.Fatalf("dnem view scope = %s/%s, want dnem/1.2", dnem.Operator, dnem.Queue)
	}
	if dnem.Next == nil || dnem.Next.StartLocal != "11:00" {
		t.Fatalf("dnem next = %+v, want the 11:00 own interval", dnem.Next)
	}

	tsek, ok := views["tsek"]
	if !ok {
		t.Fatalf("tsek group missing: %+v", summary.Groups)
	}
	if tsek.State != model.StateUnpublished {
		t.Fatalf("tsek queue state = %q, want its own unpublished publication", tsek.State)
	}
}
