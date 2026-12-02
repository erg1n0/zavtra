package alert_test

import (
	"context"
	"errors"
	"strings"
	"testing"

	"energy-mk/internal/alert"
	"energy-mk/internal/schedule/model"
)

type fakeEmergency struct {
	evidence alert.EmergencyEvidence
	err      error
	calls    int
}

func (f *fakeEmergency) EmergencyEvidence(context.Context, alert.Profile) (alert.EmergencyEvidence, error) {
	f.calls++
	return f.evidence, f.err
}

func emergencyHarness(t *testing.T, profile alert.Profile) (*harness, *fakeEmergency) {
	t.Helper()
	now := at(t, "2026-11-17", "13:00")
	label := "2026-11-17"
	h := newHarness(t, now, profile, emptySnapshot(label, now))
	source := &fakeEmergency{evidence: alert.EmergencyEvidence{State: alert.EmergencyActive, EpisodeID: "episode-1"}}
	h.evaluator.SetEmergencySource(source)
	return h, source
}

func TestEmergencyWarningActiveEpisode(t *testing.T) {
	h, _ := emergencyHarness(t, defaultProfile())
	h.run(t)

	warnings := h.store.byKind(alert.KindEmergencyWarning)
	if len(warnings) != 1 {
		t.Fatalf("emergency warnings = %d, want 1", len(warnings))
	}
	intent := warnings[0]
	payload := decode(t, intent)
	if !payload.Emergency || payload.EmergencyEpisode != "episode-1" {
		t.Fatalf("payload emergency = %v/%q, want true/episode-1", payload.Emergency, payload.EmergencyEpisode)
	}
	if !strings.Contains(payload.Text, alert.EmergencyHeadline) {
		t.Fatalf("warning text = %q, want headline %q", payload.Text, alert.EmergencyHeadline)
	}
	lower := strings.ToLower(payload.Text)
	for _, forbidden := range []string{"гпв", "gpv", "призупин", "suspend", "потужн", "measured", "відбій", "all-clear", "all clear", "все чисто"} {
		if strings.Contains(lower, forbidden) {
			t.Errorf("warning text contains forbidden %q: %q", forbidden, payload.Text)
		}
	}
}

func TestEmergencyWarningOnePerEpisodeAcrossPolls(t *testing.T) {
	h, _ := emergencyHarness(t, defaultProfile())
	h.run(t)
	h.run(t)
	h.run(t)

	warnings := h.store.byKind(alert.KindEmergencyWarning)
	if len(warnings) != 1 {
		t.Fatalf("emergency warnings after repeated polls = %d, want 1", len(warnings))
	}

	h.evaluator.SetEmergencySource(&fakeEmergency{evidence: alert.EmergencyEvidence{State: alert.EmergencyActive, EpisodeID: "episode-2"}})
	h.run(t)
	h.run(t)

	warnings = h.store.byKind(alert.KindEmergencyWarning)
	if len(warnings) != 2 {
		t.Fatalf("emergency warnings after a new episode = %d, want 2", len(warnings))
	}
	episodes := map[string]bool{}
	for _, warning := range warnings {
		episodes[decode(t, warning).EmergencyEpisode] = true
	}
	if !episodes["episode-1"] || !episodes["episode-2"] || len(episodes) != 2 {
		t.Fatalf("episodes = %v, want exactly episode-1 and episode-2", episodes)
	}
}

func TestEmergencyWarningSuppressedWithoutActiveEvidence(t *testing.T) {
	cases := map[string]alert.EmergencyEvidence{
		"clear":                     {State: alert.EmergencyClear},
		"unknown":                   {State: alert.EmergencyUnknown},
		"active without episode id": {State: alert.EmergencyActive},
		"unrecognized state":        {State: alert.EmergencyState("broken")},
	}
	for name, evidence := range cases {
		t.Run(name, func(t *testing.T) {
			h, _ := emergencyHarness(t, defaultProfile())
			h.evaluator.SetEmergencySource(&fakeEmergency{evidence: evidence})
			h.run(t)
			if warnings := h.store.byKind(alert.KindEmergencyWarning); len(warnings) != 0 {
				t.Fatalf("emergency warnings = %d, want 0", len(warnings))
			}
		})
	}
}

func TestEmergencyWarningOnlyForMykolaiv(t *testing.T) {
	profile := defaultProfile()
	profile.Region = model.RegionID("dnipro")
	h, source := emergencyHarness(t, profile)
	h.run(t)

	if warnings := h.store.byKind(alert.KindEmergencyWarning); len(warnings) != 0 {
		t.Fatalf("emergency warnings = %d, want 0 outside mykolaiv", len(warnings))
	}
	if source.calls != 0 {
		t.Fatalf("emergency source calls = %d, want 0 outside mykolaiv", source.calls)
	}
}

func TestEmergencyWarningSourceErrorFailsRun(t *testing.T) {
	h, _ := emergencyHarness(t, defaultProfile())
	want := errors.New("catalogue unavailable")
	h.evaluator.SetEmergencySource(&fakeEmergency{err: want})

	if _, err := h.evaluator.Run(context.Background()); !errors.Is(err, want) {
		t.Fatalf("run error = %v, want %v", err, want)
	}
	if warnings := h.store.byKind(alert.KindEmergencyWarning); len(warnings) != 0 {
		t.Fatalf("emergency warnings = %d, want 0 after a source failure", len(warnings))
	}
}
