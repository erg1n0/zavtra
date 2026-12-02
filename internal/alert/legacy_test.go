package alert_test

import (
	"testing"

	"energy-mk/internal/alert"
)

// legacyKinds pins one frozen legacy body per allowlisted kind. The release
// this change replaces appended the same trailing attribution to every one of
// them, including the resume summary that ScheduleDerived omits.
var legacyKinds = []alert.Kind{
	alert.KindPrewarning,
	alert.KindLateWarning,
	alert.KindStart,
	alert.KindChange,
	alert.KindCancellation,
	alert.KindRestoration,
	alert.KindTomorrowPublication,
	alert.KindTomorrowRevision,
	alert.KindQuietPrewindow,
	alert.KindQuietPostwindow,
	alert.KindResumeSummary,
}

func TestStripLegacyAttributionRemovesOnlyTheExactTrailingSuffix(t *testing.T) {
	const body = "Регіон: Миколаївщина. За розкладом відключення 14:00–15:00."
	for _, kind := range legacyKinds {
		kind := kind
		t.Run(string(kind), func(t *testing.T) {
			legacy := body + " Джерело розкладу: ranok."
			if got := alert.StripLegacyAttribution(kind, legacy); got != body {
				t.Fatalf("stripped = %q, want %q", got, body)
			}
			if got := alert.StripLegacyAttribution(kind, body); got != body {
				t.Fatalf("clean text changed to %q", got)
			}
			// Idempotent reapplication.
			stripped := alert.StripLegacyAttribution(kind, legacy)
			if got := alert.StripLegacyAttribution(kind, stripped); got != stripped {
				t.Fatalf("reapplication changed %q to %q", stripped, got)
			}
		})
	}
}

func TestStripLegacyAttributionLeavesOtherShapesUnchanged(t *testing.T) {
	cases := []struct {
		name string
		kind alert.Kind
		text string
	}{
		{"announcement kind", alert.Kind("announcement"), "Оголошення. Джерело розкладу: ranok."},
		{"unknown kind", alert.Kind("future_kind"), "Текст. Джерело розкладу: ranok."},
		{"empty kind", alert.Kind(""), "Текст. Джерело розкладу: ranok."},
		{"literal mention mid-text", alert.KindPrewarning, "Джерело розкладу: ranok. Текст без суфікса."},
		{"missing final period", alert.KindPrewarning, "Текст. Джерело розкладу: ranok"},
		{"empty source token", alert.KindPrewarning, "Текст. Джерело розкладу: ."},
		{"extra words after source", alert.KindPrewarning, "Текст. Джерело розкладу: ranok extra."},
		{"suffix followed by text", alert.KindPrewarning, "Текст. Джерело розкладу: ranok. Після."},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			if got := alert.StripLegacyAttribution(testCase.kind, testCase.text); got != testCase.text {
				t.Fatalf("text changed to %q, want unchanged", got)
			}
		})
	}
}

// TestStripLegacyAttributionOnQueuedRestorationLine pins the dispatch
// normalization boundary for the new single-line restoration text: the exact
// historical suffix is removed, while a nonmatching shape of the same line is
// sent unchanged.
func TestStripLegacyAttributionOnQueuedRestorationLine(t *testing.T) {
	const body = "Черга <b>1.1</b> 🔴 → 🟢"
	const legacy = body + " Джерело розкладу: ranok."

	if got := alert.StripLegacyAttribution(alert.KindRestoration, legacy); got != body {
		t.Fatalf("stripped = %q, want %q", got, body)
	}

	for _, unchanged := range []string{
		body,
		body + " Джерело розкладу: ranok",
		body + " Джерело розкладу: ranok extra.",
		body + " Джерело розкладу: ranok. Після.",
	} {
		if got := alert.StripLegacyAttribution(alert.KindRestoration, unchanged); got != unchanged {
			t.Fatalf("text changed to %q, want unchanged %q", got, unchanged)
		}
	}
}
