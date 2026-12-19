package miyinvertor

import (
	"errors"
	"testing"
	"time"

	"energy-mk/internal/apperr"
	"energy-mk/internal/schedule/model"
	"energy-mk/internal/source"
)

// cancellationNote builds a visible note-wait notice around one cancellation
// sentence.
func cancellationNote(sentence string) string {
	return `<div class="note wait"><b>Диспетчер</b><p>` + sentence + `</p></div>`
}

func parseDNEM(t *testing.T, body []byte) (*Publication, error) {
	t.Helper()
	return Parse(body, kyivFetch(2026, time.November, 23, 12, 0))
}

func TestDNEMCancellationFixtureParses(t *testing.T) {
	publication, err := parseDNEM(t, fixture(t, "dnipro-dnem-cancellation"))
	if err != nil {
		t.Fatal(err)
	}
	if PayloadStructureVersion != "miyinvertor-html-v5" {
		t.Fatalf("PayloadStructureVersion = %q, want miyinvertor-html-v5", PayloadStructureVersion)
	}
	if publication.StructureVersion != PayloadStructureVersion {
		t.Fatalf("structure version = %q, want %q", publication.StructureVersion, PayloadStructureVersion)
	}
	if !publication.EmergencyCancelled {
		t.Fatal("note-wait cancellation was not recognized")
	}
	if publication.ApplicabilityUnknown {
		t.Fatal("cancellation marked the schedule applicability unknown")
	}
	if publication.Suspended {
		t.Fatal("cancellation suspended the operator scope")
	}
	if len(publication.Queues) != 2 {
		t.Fatalf("queues = %+v", publication.Queues)
	}
	days := make(map[string]Day, 4)
	for _, queue := range publication.Queues {
		for _, day := range queue.Days {
			days[queue.External+"/"+day.Label] = day
		}
	}
	today := days["1.1/2026-11-23"]
	if today.State != DayScheduled || len(today.Definite) != 2 {
		t.Fatalf("queue 1.1 today = %+v", today)
	}
	if today.Definite[0] != (Window{StartMinutes: 8 * 60, EndMinutes: 9 * 60}) {
		t.Fatalf("queue 1.1 first window = %+v", today.Definite[0])
	}
	if today.Definite[1] != (Window{StartMinutes: 17*60 + 30, EndMinutes: 20 * 60}) {
		t.Fatalf("queue 1.1 second window = %+v", today.Definite[1])
	}
	if tomorrow := days["1.1/2026-11-24"]; tomorrow.State != DayUnpublished {
		t.Fatalf("queue 1.1 tomorrow = %+v", tomorrow)
	}
	if other := days["2.1/2026-11-23"]; other.State != DayScheduled || len(other.Definite) != 1 {
		t.Fatalf("queue 2.1 today = %+v", other)
	}
}

func TestDNEMCancellationFixtureNormalizesNormally(t *testing.T) {
	result, err := Normalize(source.RawPayload{
		Region:    "dnipro",
		Kind:      source.CapabilitySchedules,
		Body:      fixture(t, "dnipro-dnem-cancellation"),
		FetchedAt: kyivFetch(2026, time.November, 23, 12, 0),
	}, defaultRegistry(t))
	if err != nil {
		t.Fatal(err)
	}
	if len(result.MappingGaps) != 0 {
		t.Fatalf("mapping gaps = %+v", result.MappingGaps)
	}
	if len(result.Snapshots) != 4 {
		t.Fatalf("snapshots = %d, want 4", len(result.Snapshots))
	}
	scheduled := 0
	for _, snapshot := range result.Snapshots {
		if snapshot.UnavailableReason != "" {
			t.Fatalf("snapshot %s/%s reason = %q, want none", snapshot.Queue, snapshot.DateLabel, snapshot.UnavailableReason)
		}
		if snapshot.Provenance.PayloadVersion != "miyinvertor-html-v5" {
			t.Fatalf("snapshot payload version = %q", snapshot.Provenance.PayloadVersion)
		}
		if snapshot.State != model.StateScheduled {
			continue
		}
		scheduled++
		switch {
		case snapshot.Queue == "1.1" && snapshot.DateLabel == "2026-11-23":
			if len(snapshot.Intervals) != 2 {
				t.Fatalf("queue 1.1 today intervals = %+v", snapshot.Intervals)
			}
		case snapshot.Queue == "2.1" && snapshot.DateLabel == "2026-11-23":
			if len(snapshot.Intervals) != 1 {
				t.Fatalf("queue 2.1 today intervals = %+v", snapshot.Intervals)
			}
		default:
			t.Fatalf("unexpected scheduled snapshot %s/%s", snapshot.Queue, snapshot.DateLabel)
		}
	}
	if scheduled != 2 {
		t.Fatalf("scheduled snapshots = %d, want 2", scheduled)
	}
}

func TestDNEMCancellationKeepsExactQueues(t *testing.T) {
	publication, err := parseDNEM(t, fixture(t, "dnipro-dnem-cancellation"))
	if err != nil {
		t.Fatal(err)
	}
	if len(publication.Queues) != 2 || publication.Queues[0].External != "1.1" || publication.Queues[1].External != "2.1" {
		t.Fatalf("queues = %+v, want exactly 1.1 and 2.1", publication.Queues)
	}
}

func TestDNEMCancellationClockBoundaries(t *testing.T) {
	for _, clock := range []string{"00:00", "08:39", "23:59"} {
		t.Run(clock, func(t *testing.T) {
			body := dnemPage(cancellationNote("Аварійні відключення скасовано о " + clock + "."))
			publication, err := parseDNEM(t, body)
			if err != nil {
				t.Fatal(err)
			}
			if !publication.EmergencyCancelled {
				t.Fatal("valid cancellation clock was not recognized")
			}
			if publication.ApplicabilityUnknown || publication.Suspended {
				t.Fatalf("applicability unknown = %v, suspended = %v", publication.ApplicabilityUnknown, publication.Suspended)
			}
		})
	}
}

func TestDNEMRejectsInvalidCancellationClock(t *testing.T) {
	for _, clock := range []string{"24:00", "12:60", "00:60", "9:00", "08:5", "08-39", "08:3a"} {
		t.Run(clock, func(t *testing.T) {
			body := dnemPage(cancellationNote("Аварійні відключення скасовано о " + clock + "."))
			if _, err := parseDNEM(t, body); !errors.Is(err, apperr.ErrPayloadIncompatible) {
				t.Fatalf("invalid cancellation clock err = %v, want %v", err, apperr.ErrPayloadIncompatible)
			}
		})
	}
}

func TestDNEMRejectsNegatedOrEmbeddedCancellation(t *testing.T) {
	for _, test := range []struct {
		name     string
		sentence string
	}{
		{"negated", "Неправда, що Аварійні відключення скасовано о 08:39."},
		{"embedded", "Сьогодні Аварійні відключення скасовано о 08:39."},
		{"missing clock", "Аварійні відключення скасовано."},
	} {
		t.Run(test.name, func(t *testing.T) {
			body := dnemPage(cancellationNote(test.sentence))
			if _, err := parseDNEM(t, body); !errors.Is(err, apperr.ErrPayloadIncompatible) {
				t.Fatalf("unapproved cancellation err = %v, want %v", err, apperr.ErrPayloadIncompatible)
			}
		})
	}
}

func TestDNEMRejectsDuplicateCancellationTimes(t *testing.T) {
	body := dnemPage(cancellationNote("Аварійні відключення скасовано о 08:39. Аварійні відключення скасовано о 09:00."))
	if _, err := parseDNEM(t, body); !errors.Is(err, apperr.ErrPayloadIncompatible) {
		t.Fatalf("duplicate cancellation times err = %v, want %v", err, apperr.ErrPayloadIncompatible)
	}
}

func TestDNEMRejectsCancellationWithApplicabilityWarning(t *testing.T) {
	for name, body := range map[string][]byte{
		"separate blocks": dnemPage(
			cancellationNote("Аварійні відключення скасовано о 08:39.") +
				`<div class="note bad"><b>Увага</b><p>Аварійні відключення. Графік погодинних відключень зараз може не діяти.</p></div>`,
		),
		"nested in warning": dnemPage(
			`<div class="note bad"><p>Аварійні відключення скасовано о 08:39. Графік погодинних відключень зараз може не діяти.</p></div>`,
		),
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := parseDNEM(t, body); !errors.Is(err, apperr.ErrPayloadIncompatible) {
				t.Fatalf("cancellation with advisory warning err = %v, want %v", err, apperr.ErrPayloadIncompatible)
			}
		})
	}
}

func TestDNEMRejectsCancellationWithSuspension(t *testing.T) {
	body := dnemPage(
		cancellationNote("Аварійні відключення скасовано о 08:39.") +
			`<p>Графік погодинних відключень зараз не діє</p>`,
	)
	if _, err := parseDNEM(t, body); !errors.Is(err, apperr.ErrPayloadIncompatible) {
		t.Fatalf("cancellation with suspension err = %v, want %v", err, apperr.ErrPayloadIncompatible)
	}
}

func TestDNEMRejectsEncodedUnrecognizedEmergencyInNoteWait(t *testing.T) {
	sentence := `&#1040;варійні відключення не скасовано о 08:39.`
	body := dnemPage(cancellationNote(sentence))
	if _, err := parseDNEM(t, body); !errors.Is(err, apperr.ErrPayloadIncompatible) {
		t.Fatalf("encoded unrecognized emergency err = %v, want %v", err, apperr.ErrPayloadIncompatible)
	}
}

func TestDNEMRejectsUnrecognizedEmergencyInNoteWait(t *testing.T) {
	for name, sentence := range map[string]string{
		"gav":      "Аварійні відключення скасовано о 08:39. ГАВ.",
		"residual": "Аварійні відключення скасовано о 08:39. Аварійні відключення тривають.",
	} {
		t.Run(name, func(t *testing.T) {
			body := dnemPage(cancellationNote(sentence))
			if _, err := parseDNEM(t, body); !errors.Is(err, apperr.ErrPayloadIncompatible) {
				t.Fatalf("unrecognized emergency err = %v, want %v", err, apperr.ErrPayloadIncompatible)
			}
		})
	}
}

func TestDNEMHiddenCancellationIsNotEvidence(t *testing.T) {
	for name, prefix := range map[string]string{
		"hidden block":    `<div class="note wait" hidden><p>Аварійні відключення скасовано о 08:39.</p></div>`,
		"hidden ancestor": `<section hidden><div class="note wait"><p>Аварійні відключення скасовано о 08:39.</p></div></section>`,
		"hidden child":    `<div class="note wait"><span hidden>Аварійні відключення скасовано о 08:39.</span></div>`,
	} {
		t.Run(name, func(t *testing.T) {
			publication, err := parseDNEM(t, dnemPage(prefix))
			if err != nil {
				t.Fatal(err)
			}
			if publication.EmergencyCancelled {
				t.Fatal("hidden cancellation cleared the emergency")
			}
			if publication.ApplicabilityUnknown || publication.Suspended {
				t.Fatalf("applicability unknown = %v, suspended = %v", publication.ApplicabilityUnknown, publication.Suspended)
			}
		})
	}
}
