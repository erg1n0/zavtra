package miyinvertor

import (
	"errors"
	"os"
	"regexp"
	"strings"
	"testing"
	"time"

	"energy-mk/internal/apperr"
	"energy-mk/internal/schedule/model"
	"energy-mk/internal/source"
)

var mykolaivTimesBlock = regexp.MustCompile(`(?s)<p class="times">.*?</p>`)

const (
	mykolaivTargetQueueStart = `<li class="qc" id="q-1-1" data-q="1.1">`
	mykolaivUnpublishedDay   = `<p class="wait">Графік ще не опублікований</p>`
)

func loadMykolaivFixture(t *testing.T) []byte {
	t.Helper()
	body, err := os.ReadFile("testdata/mykolaiv.html")
	if err != nil {
		t.Fatalf("read mykolaiv fixture: %v", err)
	}
	if !mykolaivTimesBlock.Match(body) {
		t.Fatal("mykolaiv fixture has no times block")
	}
	return body
}

func replaceMykolaivTimes(t *testing.T, body []byte, replacement string) []byte {
	t.Helper()
	return replaceMykolaivQueueTimes(t, body, replacement, mykolaivUnpublishedDay)
}

func replaceMykolaivQueueTimes(t *testing.T, body []byte, today, tomorrow string) []byte {
	t.Helper()
	text := string(body)
	start := strings.Index(text, mykolaivTargetQueueStart)
	if start < 0 {
		t.Fatal("mykolaiv fixture has no target queue")
	}
	afterStart := start + len(mykolaivTargetQueueStart)
	end := len(text)
	if next := strings.Index(text[afterStart:], `<li class="qc"`); next >= 0 {
		end = afterStart + next
	} else if listEnd := strings.Index(text[afterStart:], `</ul>`); listEnd >= 0 {
		end = afterStart + listEnd
	}
	queue := text[start:end]
	spans := mykolaivTimesBlock.FindAllStringIndex(queue, -1)
	if len(spans) != 2 {
		t.Fatalf("target queue has %d times blocks, want 2", len(spans))
	}
	queue = queue[:spans[1][0]] + tomorrow + queue[spans[1][1]:]
	queue = queue[:spans[0][0]] + today + queue[spans[0][1]:]
	return []byte(text[:start] + queue + text[end:])
}

func normalizeMykolaiv(t *testing.T, body []byte) (Result, error) {
	t.Helper()
	registry, err := source.NewRegionRegistry(source.DefaultRegions())
	if err != nil {
		t.Fatalf("region registry: %v", err)
	}
	return Normalize(source.RawPayload{
		Region:    "mykolaiv",
		Kind:      source.CapabilitySchedules,
		Body:      body,
		FetchedAt: time.Date(2026, time.November, 23, 12, 0, 0, 0, kyivLocation),
	}, registry)
}

func TestNormalizeMykolaivExactNoScheduledOutagesMarker(t *testing.T) {
	body := replaceMykolaivTimes(t, loadMykolaivFixture(t),
		`<p class="times">Відключень немає</p>`)
	result, err := normalizeMykolaiv(t, body)
	if err != nil {
		t.Fatalf("normalize: %v", err)
	}
	if len(result.Snapshots) != 24 {
		t.Fatalf("snapshots = %d, want 24", len(result.Snapshots))
	}
	targetToday := false
	targetTomorrow := false
	for _, snapshot := range result.Snapshots {
		if snapshot.Queue != "1.1" {
			if snapshot.State != model.StateScheduled || len(snapshot.Intervals) == 0 {
				t.Fatalf("non-target queue %s %s = %s/%d, want fixture schedule", snapshot.Queue, snapshot.DateLabel, snapshot.State, len(snapshot.Intervals))
			}
			continue
		}
		switch snapshot.DateLabel {
		case "2026-11-23":
			targetToday = true
			if snapshot.State != model.StateNoScheduledOutages {
				t.Fatalf("queue %s state = %s, want %s", snapshot.Queue, snapshot.State, model.StateNoScheduledOutages)
			}
			if len(snapshot.Intervals) != 0 {
				t.Fatalf("queue %s no-outage snapshot carries %d intervals", snapshot.Queue, len(snapshot.Intervals))
			}
			if snapshot.UnavailableReason != "" {
				t.Fatalf("queue %s no-outage snapshot unavailable reason = %q", snapshot.Queue, snapshot.UnavailableReason)
			}
		case "2026-11-24":
			targetTomorrow = true
			if snapshot.State != model.StateUnpublished || len(snapshot.Intervals) != 0 {
				t.Fatalf("queue %s tomorrow = %s/%d, want unpublished with no intervals", snapshot.Queue, snapshot.State, len(snapshot.Intervals))
			}
		default:
			t.Fatalf("unexpected day label %s", snapshot.DateLabel)
		}
	}
	if !targetToday || !targetTomorrow {
		t.Fatalf("target queue days present = today:%t tomorrow:%t, want both", targetToday, targetTomorrow)
	}
}

func TestNormalizeMykolaivNoScheduledOutagesPossibleOnlyIsScheduled(t *testing.T) {
	body := replaceMykolaivTimes(t, loadMykolaivFixture(t),
		`<p class="times">Відключень немає · <em>можливо <span>02:00–06:00</span>, <span>22:00–24:00</span></em></p>`)
	result, err := normalizeMykolaiv(t, body)
	if err != nil {
		t.Fatalf("normalize: %v", err)
	}
	if len(result.Snapshots) != 24 {
		t.Fatalf("snapshots = %d, want 24", len(result.Snapshots))
	}
	wantStart := []time.Time{
		time.Date(2026, time.November, 23, 2, 0, 0, 0, kyivLocation),
		time.Date(2026, time.November, 23, 22, 0, 0, 0, kyivLocation),
	}
	wantEnd := []time.Time{
		time.Date(2026, time.November, 23, 6, 0, 0, 0, kyivLocation),
		time.Date(2026, time.November, 24, 0, 0, 0, 0, kyivLocation),
	}
	targetToday := false
	targetTomorrow := false
	for _, snapshot := range result.Snapshots {
		if snapshot.Queue != "1.1" {
			if snapshot.State != model.StateScheduled || len(snapshot.Intervals) == 0 {
				t.Fatalf("non-target queue %s %s = %s/%d, want fixture schedule", snapshot.Queue, snapshot.DateLabel, snapshot.State, len(snapshot.Intervals))
			}
			continue
		}
		if snapshot.DateLabel == "2026-11-24" {
			targetTomorrow = true
			if snapshot.State != model.StateUnpublished || len(snapshot.Intervals) != 0 {
				t.Fatalf("queue %s tomorrow = %s/%d, want unpublished", snapshot.Queue, snapshot.State, len(snapshot.Intervals))
			}
			continue
		}
		if snapshot.DateLabel != "2026-11-23" {
			t.Fatalf("unexpected day label %s", snapshot.DateLabel)
		}
		targetToday = true
		if snapshot.State != model.StateScheduled {
			t.Fatalf("queue %s state = %s, want scheduled", snapshot.Queue, snapshot.State)
		}
		if len(snapshot.Intervals) != 2 {
			t.Fatalf("queue %s intervals = %d, want 2 possible intervals", snapshot.Queue, len(snapshot.Intervals))
		}
		for index, interval := range snapshot.Intervals {
			if interval.Certainty != model.CertaintyPossible {
				t.Fatalf("queue %s interval %d certainty = %s, want %s", snapshot.Queue, index, interval.Certainty, model.CertaintyPossible)
			}
			if !interval.Start.Equal(wantStart[index]) || !interval.End.Equal(wantEnd[index]) {
				t.Fatalf("queue %s interval %d = %s–%s, want %s–%s", snapshot.Queue, index, interval.Start, interval.End, wantStart[index], wantEnd[index])
			}
		}
	}
	if !targetToday || !targetTomorrow {
		t.Fatalf("target queue days present = today:%t tomorrow:%t, want both", targetToday, targetTomorrow)
	}
}

func TestNormalizeMykolaivRejectsInvalidNoScheduledOutagesMarkers(t *testing.T) {
	cases := []struct {
		name        string
		replacement string
	}{
		{"dangling separator", `<p class="times">Відключень немає ·</p>`},
		{"possible qualifier without windows", `<p class="times">Відключень немає · <em>можливо</em></p>`},
		{"possible without em", `<p class="times">Відключень немає · можливо <span>02:00–06:00</span></p>`},
		{"unclosed possible em", `<p class="times">Відключень немає · <em>можливо <span>02:00–06:00</span></p>`},
		{"wrapped marker is not exact", `<p class="times"><span>Відключень немає</span></p>`},
		{"marker with extra day word", `<p class="times">Відключень немає сьогодні</p>`},
		{"alternate no-outage wording", `<p class="times">Немає відключень</p>`},
		{"marker with trailing punctuation", `<p class="times">Відключень немає.</p>`},
		{"entity-separated marker", `<p class="times">Відключень&nbsp;немає</p>`},
		{"marker with definite windows", `<p class="times"><span>07:30–10:00</span> · Відключень немає</p>`},
		{"marker with mixed definite label", `<p class="times">Відключень немає · Без світла: <em>можливо <span>02:00–06:00</span></em></p>`},
		{"marker possible plus definite span", `<p class="times">Відключень немає · <span>07:30–10:00</span> · <em>можливо <span>22:00–24:00</span></em></p>`},
		{"marker with trailing qualifier", `<p class="times">Відключень немає · <em>можливо <span>02:00–06:00</span></em> · додатково</p>`},
		{"marker with inner qualifier", `<p class="times">Відключень немає · <em>можливо <span>02:00–06:00</span> додатково</em></p>`},
		{"marker with duplicate possible qualifier", `<p class="times">Відключень немає · <em>можливо можливо <span>02:00–06:00</span></em></p>`},
		{"marker possible with definite label inside em", `<p class="times">Відключень немає · <em>можливо Без світла: <span>02:00–06:00</span></em></p>`},
		{"marker possible with arbitrary tag", `<p class="times">Відключень немає · <em>можливо <b>02:00–06:00</b></em></p>`},
		{"marker possible with unwrapped interval", `<p class="times">Відключень немає · <em>можливо 02:00–06:00</em></p>`},
		{"marker possible with hidden span", `<p class="times">Відключень немає · <em>можливо <span hidden>02:00–06:00</span></em></p>`},
		{"marker possible with attributed span", `<p class="times">Відключень немає · <em>можливо <span style="display:none">02:00–06:00</span></em></p>`},
		{"marker conflicting with unpublished", `<p class="times">Відключень немає</p><p class="wait">Графік ще не опублікований</p>`},
		{"marker conflicting with second times block", `<p class="times">Відключень немає</p><p class="times">Без світла: <span>07:30–10:00</span></p>`},
		{"hidden descendant marker", `<p class="times"><span hidden>Відключень немає</span></p>`},
		{"aria-hidden descendant marker", `<p class="times"><span aria-hidden="true">Відключень немає</span></p>`},
		{"style-hidden descendant marker", `<p class="times"><span style="display:none">Відключень немає</span></p>`},
		{"class-hidden descendant marker", `<p class="times"><span class="hidden">Відключень немає</span></p>`},
		{"hidden ancestor marker", `<div hidden><p class="times">Відключень немає</p></div>`},
		{"hidden times marker", `<p class="times" hidden>Відключень немає</p>`},
		{"hidden marker beside visible schedule", `<p class="times">Без світла: <span>07:30–10:00</span><span hidden>Відключень немає</span></p>`},
	}
	fixture := loadMykolaivFixture(t)
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			body := replaceMykolaivTimes(t, fixture, testCase.replacement)
			result, err := normalizeMykolaiv(t, body)
			if !errors.Is(err, apperr.ErrPayloadIncompatible) {
				t.Fatalf("error = %v, want incompatible payload rejection", err)
			}
			if len(result.Snapshots) != 0 {
				t.Fatalf("rejected payload produced %d snapshots", len(result.Snapshots))
			}
		})
	}
}

func TestNormalizeMykolaivCommentedTimesMarkerIsNotEvidence(t *testing.T) {
	body := replaceMykolaivTimes(t, loadMykolaivFixture(t),
		`<p class="times"><!-- <span hidden>Відключень немає</span> --></p>`)
	result, err := normalizeMykolaiv(t, body)
	if err != nil {
		t.Fatalf("normalize: %v", err)
	}
	if len(result.Snapshots) != 24 {
		t.Fatalf("snapshots = %d, want 24", len(result.Snapshots))
	}
	found := false
	for _, snapshot := range result.Snapshots {
		if snapshot.Queue == "1.1" && snapshot.DateLabel == "2026-11-23" {
			found = true
			if snapshot.State != model.StateUnknown || len(snapshot.Intervals) != 0 {
				t.Fatalf("queue %s commented times = %s/%d, want unknown with no intervals", snapshot.Queue, snapshot.State, len(snapshot.Intervals))
			}
		}
	}
	if !found {
		t.Fatal("target queue today snapshot missing")
	}
}

func TestNormalizeMykolaivPreservesUnknownAndSuspensionProtection(t *testing.T) {
	t.Run("empty times stays unknown", func(t *testing.T) {
		fixture := loadMykolaivFixture(t)
		for _, replacement := range []string{`<p class="times"></p>`, `<p class="times">Без світла:</p>`} {
			result, err := normalizeMykolaiv(t, replaceMykolaivTimes(t, fixture, replacement))
			if err != nil {
				t.Fatalf("normalize %q: %v", replacement, err)
			}
			if len(result.Snapshots) != 24 {
				t.Fatalf("snapshots = %d, want 24", len(result.Snapshots))
			}
			targetToday := false
			untouchedToday := false
			for _, snapshot := range result.Snapshots {
				if snapshot.DateLabel != "2026-11-23" {
					continue
				}
				switch snapshot.Queue {
				case "1.1":
					targetToday = true
					if snapshot.State != model.StateUnknown || len(snapshot.Intervals) != 0 {
						t.Fatalf("queue %s unknown day = %s/%d, want unknown with no intervals", snapshot.Queue, snapshot.State, len(snapshot.Intervals))
					}
				case "1.2":
					untouchedToday = true
					if snapshot.State != model.StateScheduled || len(snapshot.Intervals) == 0 {
						t.Fatalf("queue %s untouched day = %s/%d, want scheduled with intervals", snapshot.Queue, snapshot.State, len(snapshot.Intervals))
					}
				}
			}
			if !targetToday {
				t.Fatal("target queue 1.1 today snapshot missing")
			}
			if !untouchedToday {
				t.Fatal("untouched queue 1.2 today snapshot missing")
			}
		}
	})

	t.Run("suspension overrides no-outage marker", func(t *testing.T) {
		body := replaceMykolaivTimes(t, loadMykolaivFixture(t),
			`<p class="times">Відключень немає</p>`)
		body = []byte(strings.Replace(string(body), `<ul class="queues" id="queues">`,
			`<p>Графік погодинних відключень зараз не діє</p><ul class="queues" id="queues">`, 1))
		result, err := normalizeMykolaiv(t, body)
		if err != nil {
			t.Fatalf("normalize: %v", err)
		}
		if !result.Suspended {
			t.Fatal("suspended result = false, want true")
		}
		if len(result.Snapshots) != 24 {
			t.Fatalf("snapshots = %d, want 24", len(result.Snapshots))
		}
		for _, snapshot := range result.Snapshots {
			if snapshot.State != model.StateUnknown || len(snapshot.Intervals) != 0 {
				t.Fatalf("queue %s %s suspended day = %s/%d, want unknown", snapshot.Queue, snapshot.DateLabel, snapshot.State, len(snapshot.Intervals))
			}
		}
	})
}
