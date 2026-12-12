package status_test

import (
	"testing"

	"energy-mk/internal/schedule/model"
	"energy-mk/internal/schedule/status"
)

func trustSnapshotRef() model.SnapshotRef {
	return model.SnapshotRef{ID: "snap-today", DateLabel: "2026-11-30"}
}

func TestNowTrustAllowsOnlyFreshTrustworthyStates(t *testing.T) {
	ref := trustSnapshotRef()
	trusted := status.NowView{
		State:    model.StateScheduled,
		Snapshot: ref,
		Current:  &status.IntervalView{Certainty: model.CertaintyDefinite},
	}
	cases := []struct {
		name      string
		view      status.NowView
		emergency status.EmergencyState
		want      status.Trust
	}{
		{name: "fresh definite current is trusted", view: trusted, emergency: status.EmergencyNotApplicable, want: status.TrustTrusted},
		{name: "fresh clear with previous coverage is trusted", view: status.NowView{
			State: model.StateNoScheduledOutages, Snapshot: ref, PreviousDayCovered: true,
		}, want: status.TrustTrusted},
		{name: "clear without previous coverage is untrusted", view: status.NowView{
			State: model.StateNoScheduledOutages, Snapshot: ref,
		}, want: status.TrustUnavailable},
		{name: "stale is untrusted", view: status.NowView{
			State: model.StateScheduled, Stale: true, Snapshot: ref,
			Current: &status.IntervalView{Certainty: model.CertaintyDefinite},
		}, want: status.TrustUnavailable},
		{name: "unknown is untrusted", view: status.NowView{State: model.StateUnknown, Snapshot: ref}, want: status.TrustUnavailable},
		{name: "unpublished is untrusted", view: status.NowView{State: model.StateUnpublished, Snapshot: ref}, want: status.TrustUnavailable},
		{name: "missing snapshot identity is untrusted", view: status.NowView{
			State: model.StateScheduled, Current: &status.IntervalView{Certainty: model.CertaintyDefinite},
		}, want: status.TrustUnavailable},
		{name: "active emergency is warning only", view: trusted, emergency: status.EmergencyActive, want: status.TrustEmergency},
		{name: "unresolved emergency with a retained schedule is history", view: trusted, emergency: status.EmergencyUnresolved, want: status.TrustHistorical},
		{name: "unresolved emergency without a supplying snapshot is unavailable", view: status.NowView{
			State: model.StateScheduled, Current: &status.IntervalView{Certainty: model.CertaintyDefinite},
		}, emergency: status.EmergencyUnresolved, want: status.TrustUnavailable},
		{name: "unresolved emergency with stale data is unavailable", view: status.NowView{
			State: model.StateScheduled, Stale: true, Snapshot: ref,
		}, emergency: status.EmergencyUnresolved, want: status.TrustUnavailable},
		{name: "clear emergency leaves source rules", view: trusted, emergency: status.EmergencyClear, want: status.TrustTrusted},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := status.NowTrust(tc.view, tc.emergency); got != tc.want {
				t.Fatalf("NowTrust = %q, want %q", got, tc.want)
			}
		})
	}
}

// TestTerminalMidnightIntervalKeepsTrustGate applies the trust gate to the
// accepted 23:30–00:00 current interval: a fresh scheduled view is trusted,
// degraded data is unavailable, active evidence is warning only, and
// unresolved evidence labels the retained interval as history.
func TestTerminalMidnightIntervalKeepsTrustGate(t *testing.T) {
	ref := trustSnapshotRef()
	current := &status.IntervalView{
		StartLocal: "23:30",
		EndLocal:   "00:00",
		Position:   status.PositionCurrent,
		Certainty:  model.CertaintyDefinite,
	}
	trusted := status.NowView{State: model.StateScheduled, Snapshot: ref, Current: current}
	cases := []struct {
		name      string
		view      status.NowView
		emergency status.EmergencyState
		want      status.Trust
	}{
		{name: "fresh scheduled terminal midnight is trusted", view: trusted, want: status.TrustTrusted},
		{name: "stale terminal midnight is unavailable", view: status.NowView{
			State: model.StateScheduled, Stale: true, Snapshot: ref, Current: current,
		}, want: status.TrustUnavailable},
		{name: "unpublished terminal midnight is unavailable", view: status.NowView{
			State: model.StateUnpublished, Snapshot: ref, Current: current,
		}, want: status.TrustUnavailable},
		{name: "unknown terminal midnight is unavailable", view: status.NowView{
			State: model.StateUnknown, Snapshot: ref, Current: current,
		}, want: status.TrustUnavailable},
		{name: "active emergency keeps warning only", view: trusted, emergency: status.EmergencyActive, want: status.TrustEmergency},
		{name: "unresolved emergency labels the retained interval as history", view: trusted, emergency: status.EmergencyUnresolved, want: status.TrustHistorical},
		{name: "unresolved emergency with stale data is unavailable", view: status.NowView{
			State: model.StateScheduled, Stale: true, Snapshot: ref, Current: current,
		}, emergency: status.EmergencyUnresolved, want: status.TrustUnavailable},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := status.NowTrust(tc.view, tc.emergency); got != tc.want {
				t.Fatalf("NowTrust = %q, want %q", got, tc.want)
			}
		})
	}
}

// TestTerminalMidnightDayKeepsTrustGate repeats the gate for a day view whose
// only segment is the accepted 23:30–00:00 outage.
func TestTerminalMidnightDayKeepsTrustGate(t *testing.T) {
	segment := status.DaySegment{
		Kind: status.DaySegmentOutage, StartLocal: "23:30", EndLocal: "00:00",
		Certainty: model.CertaintyDefinite, Position: status.PositionCurrent,
	}
	trusted := status.DayView{
		Label: "2026-11-30", Source: model.SourceID("official"),
		State: model.StateScheduled, Segments: []status.DaySegment{segment},
	}
	cases := []struct {
		name      string
		view      status.DayView
		emergency status.EmergencyState
		want      status.Trust
	}{
		{name: "fresh scheduled terminal day is trusted", view: trusted, want: status.TrustTrusted},
		{name: "stale terminal day is unavailable", view: status.DayView{
			State: model.StateScheduled, Stale: true, Segments: []status.DaySegment{segment},
		}, want: status.TrustUnavailable},
		{name: "unpublished terminal day is unavailable", view: status.DayView{
			State: model.StateUnpublished, Segments: []status.DaySegment{segment},
		}, want: status.TrustUnavailable},
		{name: "unknown terminal day is unavailable", view: status.DayView{
			State: model.StateUnknown, Segments: []status.DaySegment{segment},
		}, want: status.TrustUnavailable},
		{name: "active emergency keeps warning only", view: trusted, emergency: status.EmergencyActive, want: status.TrustEmergency},
		{name: "unresolved emergency labels the retained day as history", view: trusted, emergency: status.EmergencyUnresolved, want: status.TrustHistorical},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := status.DayTrust(tc.view, tc.emergency); got != tc.want {
				t.Fatalf("DayTrust = %q, want %q", got, tc.want)
			}
		})
	}
}

func TestDayTrustAllowsOnlyFreshPublishedDays(t *testing.T) {
	cases := []struct {
		name      string
		view      status.DayView
		emergency status.EmergencyState
		want      status.Trust
	}{
		{name: "fresh scheduled day is trusted", view: status.DayView{State: model.StateScheduled}, want: status.TrustTrusted},
		{name: "fresh clear day is trusted", view: status.DayView{State: model.StateNoScheduledOutages}, want: status.TrustTrusted},
		{name: "stale day is untrusted", view: status.DayView{State: model.StateScheduled, Stale: true}, want: status.TrustUnavailable},
		{name: "unpublished day is untrusted", view: status.DayView{State: model.StateUnpublished}, want: status.TrustUnavailable},
		{name: "unknown day is untrusted", view: status.DayView{State: model.StateUnknown}, want: status.TrustUnavailable},
		{name: "active emergency is warning only", view: status.DayView{State: model.StateScheduled}, emergency: status.EmergencyActive, want: status.TrustEmergency},
		{name: "unresolved emergency with a retained day is history", view: status.DayView{
			State: model.StateScheduled, Source: model.SourceID("miyinvertor"),
		}, emergency: status.EmergencyUnresolved, want: status.TrustHistorical},
		{name: "unresolved emergency without a usable day is unavailable", view: status.DayView{
			State: model.StateUnpublished,
		}, emergency: status.EmergencyUnresolved, want: status.TrustUnavailable},
		{name: "dnipro keeps source rules", view: status.DayView{State: model.StateScheduled}, emergency: status.EmergencyNotApplicable, want: status.TrustTrusted},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := status.DayTrust(tc.view, tc.emergency); got != tc.want {
				t.Fatalf("DayTrust = %q, want %q", got, tc.want)
			}
		})
	}
}

// TestNowTrustClearCoveredGate pins the expanded /now gate: a current power
// gap is trusted on today's snapshot alone, the unmarked leading window and
// published-empty days keep the previous-day gate, and emergency evidence
// still suppresses every color.
func TestNowTrustClearCoveredGate(t *testing.T) {
	ref := trustSnapshotRef()
	cases := []struct {
		name      string
		view      status.NowView
		emergency status.EmergencyState
		want      status.Trust
	}{
		{name: "current power gap is trusted without previous-day coverage", view: status.NowView{
			State: model.StateScheduled, Snapshot: ref, ClearCovered: true,
		}, emergency: status.EmergencyNotApplicable, want: status.TrustTrusted},
		{name: "unmarked leading window stays unavailable", view: status.NowView{
			State: model.StateScheduled, Snapshot: ref,
		}, emergency: status.EmergencyNotApplicable, want: status.TrustUnavailable},
		{name: "published-empty keeps its previous-day gate", view: status.NowView{
			State: model.StateNoScheduledOutages, Snapshot: ref,
		}, emergency: status.EmergencyNotApplicable, want: status.TrustUnavailable},
		{name: "published-empty with previous-day coverage is trusted", view: status.NowView{
			State: model.StateNoScheduledOutages, Snapshot: ref, PreviousDayCovered: true,
		}, emergency: status.EmergencyNotApplicable, want: status.TrustTrusted},
		{name: "active emergency suppresses a current power gap", view: status.NowView{
			State: model.StateScheduled, Snapshot: ref, ClearCovered: true,
		}, emergency: status.EmergencyActive, want: status.TrustEmergency},
		{name: "unresolved emergency labels a retained power gap as history", view: status.NowView{
			State: model.StateScheduled, Snapshot: ref, ClearCovered: true,
		}, emergency: status.EmergencyUnresolved, want: status.TrustHistorical},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := status.NowTrust(tc.view, tc.emergency); got != tc.want {
				t.Fatalf("NowTrust = %q, want %q", got, tc.want)
			}
		})
	}
}

func TestRegionalEmergencyUsesOnlyActiveEvidence(t *testing.T) {
	if !status.RegionalEmergency(status.EmergencyActive) {
		t.Fatal("active evidence did not select the regional warning")
	}
	for _, state := range []status.EmergencyState{status.EmergencyClear, status.EmergencyUnresolved, status.EmergencyNotApplicable} {
		if status.RegionalEmergency(state) {
			t.Fatalf("state %q selected the regional warning, want none", state)
		}
	}
}
