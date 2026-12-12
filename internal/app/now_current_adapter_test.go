package app

import (
	"testing"
	"time"

	"energy-mk/internal/clock"
	"energy-mk/internal/schedule/model"
	"energy-mk/internal/schedule/status"
	"energy-mk/internal/telegram"
)

// nowScreenshotClock pins the screenshot instant: 2026-12-05 19:55 Kyiv.
func nowScreenshotClock(t *testing.T) *clock.FakeClock {
	t.Helper()
	return clock.NewFakeClock(kyivLocalUTC(t, "2026-12-05", "19:55"))
}

func nowScreenshotInterval(t *testing.T, queue, label string, startHour, startMinute, endHour, endMinute int) model.Interval {
	t.Helper()
	queueKey := model.QueueKey(queue)
	start := kyivLocalUTC(t, label, kyivClock(t, startHour, startMinute))
	end := kyivLocalUTC(t, label, kyivClock(t, endHour, endMinute))
	return model.Interval{
		ID:        queue + "-" + label + "-" + kyivClock(t, startHour, startMinute) + "-" + kyivClock(t, endHour, endMinute),
		Queue:     queueKey,
		DateLabel: label,
		Start:     start,
		End:       end,
		Certainty: model.CertaintyDefinite,
	}
}

func kyivClock(t *testing.T, hour, minute int) string {
	t.Helper()
	return time.Date(2000, 1, 1, hour, minute, 0, 0, time.UTC).Format("15:04")
}

// nowScreenshotSnapshot stores the 2026-12-05 publication published at
// 19:51 Kyiv, fetched moments before the screenshot instant.
func nowScreenshotSnapshot(t *testing.T, queue string, intervals []model.Interval, now time.Time) model.Snapshot {
	t.Helper()
	published := kyivLocalUTC(t, "2026-12-05", "19:51")
	return model.Snapshot{
		ID:        "snap-" + queue + "-2026-12-05",
		Source:    "miyinvertor",
		Region:    "dnipro",
		Operator:  "dnem",
		Queue:     model.QueueKey(queue),
		DateLabel: "2026-12-05",
		State:     model.StateScheduled,
		Intervals: intervals,
		Provenance: model.Provenance{
			FetchedAt:       now.Add(-4 * time.Minute),
			FirstObservedAt: now.Add(-4 * time.Minute),
			PublishedAt:     published,
			HasPublishedAt:  true,
		},
	}
}

// TestNowAdapterCarriesCurrentResolution pins the /now adapter onto the shared
// day resolution for the 2026-12-05 screenshot fixtures: the queue 4.1
// trailing power gap resolves to ClearCovered with no next fields, the queue
// 6.1 definite interval resolves to a current pointer, and the trust gate
// accepts the gap without previous-day coverage.
func TestNowAdapterCarriesCurrentResolution(t *testing.T) {
	now := nowScreenshotClock(t)
	resolver, err := status.New(now)
	if err != nil {
		t.Fatalf("build resolver: %v", err)
	}

	gap := nowScreenshotSnapshot(t, "4.1", []model.Interval{
		nowScreenshotInterval(t, "4.1", "2026-12-05", 13, 0, 13, 30),
		nowScreenshotInterval(t, "4.1", "2026-12-05", 13, 30, 16, 0),
		nowScreenshotInterval(t, "4.1", "2026-12-05", 16, 0, 16, 30),
	}, now.Now())
	resolved := resolver.Current([]model.Snapshot{gap}, "4.1")
	view := nowView(resolved)
	if !view.ClearCovered {
		t.Fatalf("ClearCovered = false, want the resolver-established 16:30–00:00 power gap: %+v", view)
	}
	if view.Current != nil || view.PossibleCurrent != nil {
		t.Fatalf("current pointers = %+v/%+v, want none for a power gap", view.Current, view.PossibleCurrent)
	}
	if view.Next != nil || view.NextPossible != nil {
		t.Fatal("next fields set, want /now to never carry a later interval")
	}
	if view.Snapshot != gap.Ref() {
		t.Fatalf("Snapshot = %+v, want the supplying identity %+v", view.Snapshot, gap.Ref())
	}
	if view.Label != "2026-12-05" {
		t.Fatalf("Label = %q, want the literal Kyiv date label", view.Label)
	}
	if got := status.NowTrust(resolved, status.EmergencyNotApplicable); got != status.TrustTrusted {
		t.Fatalf("NowTrust = %q, want a resolver-established gap to be trusted without previous-day coverage", got)
	}

	definiteSnapshot := nowScreenshotSnapshot(t, "6.1", []model.Interval{
		nowScreenshotInterval(t, "6.1", "2026-12-05", 19, 0, 22, 30),
	}, now.Now())
	resolved = resolver.Current([]model.Snapshot{definiteSnapshot}, "6.1")
	view = nowView(resolved)
	if view.ClearCovered {
		t.Fatal("ClearCovered = true, want a definite outage, not schedule coverage")
	}
	if view.Current == nil || view.Current.StartLocal != "19:00" || view.Current.EndLocal != "22:30" {
		t.Fatalf("current = %+v, want the 19:00–22:30 interval", view.Current)
	}
	if view.Next != nil || view.NextPossible != nil {
		t.Fatal("next fields set, want /now to never carry a later interval")
	}
	if got := status.NowTrust(resolved, status.EmergencyNotApplicable); got != status.TrustTrusted {
		t.Fatalf("NowTrust = %q, want a fresh definite current interval to be trusted", got)
	}
}

// TestNowViewCarriesClearCoveredMapping pins the adapter field mapping.
func TestNowViewCarriesClearCoveredMapping(t *testing.T) {
	if !nowView(status.NowView{ClearCovered: true}).ClearCovered {
		t.Fatal("ClearCovered = false, want the resolver projection carried through the adapter")
	}
	if nowView(status.NowView{}).ClearCovered {
		t.Fatal("ClearCovered = true, want an unestablished gap to stay unset")
	}
}

// TestNowAdapterTrustGateKeepsEmergencySuppression proves the mapped trust
// gate keeps emergency suppression ahead of the new green coverage state.
func TestNowAdapterTrustGateKeepsEmergencySuppression(t *testing.T) {
	ref := model.SnapshotRef{ID: "snap-1", DateLabel: "2026-12-05"}
	gap := status.NowView{State: model.StateScheduled, Snapshot: ref, ClearCovered: true}
	if got := telegramTrust(status.NowTrust(gap, status.EmergencyActive)); got != telegram.TrustEmergency {
		t.Fatalf("trust = %q, want active emergency evidence to win over the green gap", got)
	}
	unmarked := status.NowView{State: model.StateScheduled, Snapshot: ref}
	if got := telegramTrust(status.NowTrust(unmarked, status.EmergencyNotApplicable)); got != telegram.TrustSuppressed {
		t.Fatalf("trust = %q, want the unmarked leading window to stay unavailable", got)
	}
	uncoveredEmpty := status.NowView{State: model.StateNoScheduledOutages, Snapshot: ref}
	if got := telegramTrust(status.NowTrust(uncoveredEmpty, status.EmergencyNotApplicable)); got != telegram.TrustSuppressed {
		t.Fatalf("trust = %q, want published-empty to keep its previous-day gate", got)
	}
}
