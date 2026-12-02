package alert_test

import (
	"testing"
	"time"

	"energy-mk/internal/alert"
)

func quietSubjectPayload(kind alert.Kind, label string, start, end time.Time) alert.Payload {
	return alert.Payload{
		Kind:             kind,
		Region:           testRegion,
		Operator:         testOperator,
		Queue:            testQueue,
		DateLabel:        label,
		QuietWindowStart: start,
		QuietWindowEnd:   end,
	}
}

func requireQuietSubject(t *testing.T, kind alert.Kind, payload alert.Payload) string {
	t.Helper()
	subject, err := alert.EventSubject(kind, payload)
	if err != nil {
		t.Fatalf("event subject for %s: %v", kind, err)
	}
	if subject == "" {
		t.Fatalf("event subject for %s is empty", kind)
	}
	return subject
}

// A quiet summary's subject must identify the concrete window occurrence. The
// adapter interval ids in its items are not part of the identity, so the same
// window derived from two adapters maps to one subject.
func TestEventSubjectQuietSummaryIdentifiesWindowOccurrence(t *testing.T) {
	start := at(t, "2026-11-17", "22:00")
	end := at(t, "2026-11-18", "06:00")
	firstAdapter := quietSubjectPayload(alert.KindQuietPrewindow, "2026-11-17", start, end)
	firstAdapter.Intervals = []alert.Item{{ID: "ranok-iv-2200"}}

	secondAdapter := firstAdapter
	secondAdapter.Intervals = []alert.Item{{ID: "miyinvertor-iv-1"}}

	subject := requireQuietSubject(t, alert.KindQuietPrewindow, firstAdapter)
	if other := requireQuietSubject(t, alert.KindQuietPrewindow, secondAdapter); other != subject {
		t.Fatalf("adapter ids changed the subject: %q != %q", other, subject)
	}

	nextStart := at(t, "2026-11-18", "22:00")
	nextEnd := at(t, "2026-11-19", "06:00")
	nextDay := quietSubjectPayload(alert.KindQuietPrewindow, "2026-11-18", nextStart, nextEnd)
	if other := requireQuietSubject(t, alert.KindQuietPrewindow, nextDay); other == subject {
		t.Fatalf("different quiet windows share the subject %q", subject)
	}

	sameLabelLaterWindow := quietSubjectPayload(alert.KindQuietPrewindow, "2026-11-17", start.Add(time.Hour), end.Add(time.Hour))
	if other := requireQuietSubject(t, alert.KindQuietPrewindow, sameLabelLaterWindow); other == subject {
		t.Fatalf("different quiet windows on the same date share the subject %q", subject)
	}
}

// Quiet summaries cannot be identified without the window bounds or the date
// label they belong to.
func TestEventSubjectQuietSummaryRequiresScopeAndWindow(t *testing.T) {
	start := at(t, "2026-11-17", "22:00")
	end := at(t, "2026-11-18", "06:00")
	cases := []struct {
		name    string
		payload alert.Payload
	}{
		{"missing date label", quietSubjectPayload(alert.KindQuietPrewindow, "", start, end)},
		{"missing window start", quietSubjectPayload(alert.KindQuietPrewindow, "2026-11-17", time.Time{}, end)},
		{"missing window end", quietSubjectPayload(alert.KindQuietPrewindow, "2026-11-17", start, time.Time{})},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if subject, err := alert.EventSubject(alert.KindQuietPrewindow, tc.payload); err == nil {
				t.Fatalf("subject = %q, want an error", subject)
			}
		})
	}
}

// Tomorrow and digest subjects stay scope-and-date identities; schedule items
// never alter them.
func TestEventSubjectSummaryKindsUseScopeOnly(t *testing.T) {
	base := alert.Payload{
		Region:    testRegion,
		Operator:  testOperator,
		Queue:     testQueue,
		DateLabel: "2026-11-18",
	}
	for _, kind := range []alert.Kind{alert.KindDigest, alert.KindTomorrowPublication, alert.KindTomorrowRevision} {
		plain := base
		plain.Kind = kind
		withItem := base
		withItem.Kind = kind
		withItem.Primary = &alert.Item{ID: "adapter-specific"}
		subject := requireQuietSubject(t, kind, plain)
		if other := requireQuietSubject(t, kind, withItem); other != subject {
			t.Errorf("%s subject depends on schedule items: %q != %q", kind, other, subject)
		}
	}
}

// Interval alerts use the normalized scope and bounds, never the adapter's
// interval id. Two adapters publishing the same interval under different id
// formats must therefore share one cross-source subject.
func TestEventSubjectIntervalIdentityIgnoresAdapterID(t *testing.T) {
	start := at(t, "2026-11-17", "14:00")
	end := at(t, "2026-11-17", "15:00")
	base := alert.Payload{
		Region:    testRegion,
		Operator:  testOperator,
		Queue:     testQueue,
		DateLabel: "2026-11-17",
		Primary:   &alert.Item{ID: "ranok-iv-1400", Start: start, End: end},
	}
	for _, kind := range []alert.Kind{
		alert.KindPrewarning, alert.KindLateWarning, alert.KindStart,
		alert.KindChange, alert.KindCancellation, alert.KindRestoration,
	} {
		t.Run(string(kind), func(t *testing.T) {
			first := base
			first.Kind = kind
			subject := requireQuietSubject(t, kind, first)

			second := first
			item := *first.Primary
			item.ID = "miyinvertor-iv-9"
			second.Primary = &item
			if other := requireQuietSubject(t, kind, second); other != subject {
				t.Fatalf("adapter id changed the subject: %q != %q", other, subject)
			}

			shifted := first
			shiftedItem := *first.Primary
			shiftedItem.End = end.Add(30 * time.Minute)
			shifted.Primary = &shiftedItem
			if other := requireQuietSubject(t, kind, shifted); other == subject {
				t.Fatalf("different bounds share the subject %q", subject)
			}
		})
	}
}
