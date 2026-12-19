package offenergy

import (
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"energy-mk/internal/apperr"
	"energy-mk/internal/source"
)

var terminalSeriesFixtures = []string{"time-series", "time-series-terminal-midnight"}

// terminalDayFixture injects the terminal half-hour cell into an existing
// active-day fixture so DST days keep the published day boundary while the
// schedule references row 48.
func terminalDayFixture(t *testing.T, name string) string {
	t.Helper()
	body := fixture(t, name)
	injected := strings.Replace(body, `"series":[]`, `"series":[{"outage_queue_id":14,"time_series_id":48,"type":"OFF"}]`, 1)
	if injected == body {
		t.Fatalf("fixture %s has no empty series to inject", name)
	}
	return injected
}

func terminalEnvelope(t *testing.T, seriesFixture, activeFixture string) []byte {
	t.Helper()
	return envelope(
		fixture(t, "queues-type3"),
		fixture(t, "gav-clear"),
		fixture(t, "sgav-clear"),
		fixture(t, seriesFixture),
		activeFixture,
	)
}

func kyivMidnight(year int, month time.Month, day int) time.Time {
	return time.Date(year, month, day, 0, 0, 0, 0, kyivLocation)
}

func TestParseBundleAcceptsBothTerminalSpellings(t *testing.T) {
	fetchedAt := time.Date(2026, 11, 30, 21, 20, 42, 0, time.UTC)
	for _, seriesFixture := range terminalSeriesFixtures {
		t.Run(seriesFixture, func(t *testing.T) {
			body := terminalEnvelope(t, seriesFixture, fixture(t, "active-nov30"))
			bundle, err := ParseBundle(body, fetchedAt)
			if err != nil {
				t.Fatalf("parse bundle: %v", err)
			}
			if len(bundle.TimeSeries) != 48 {
				t.Fatalf("time series rows = %d, want 48", len(bundle.TimeSeries))
			}
			terminal := bundle.TimeSeries[47]
			if terminal.ID != 48 || terminal.StartMinute != 23*60+30 || terminal.EndMinute != 24*60 {
				t.Fatalf("terminal row = %+v, want id 48 start 1410 end 1440", terminal)
			}
		})
	}
}

func TestParseBundleRejectsInvalidTerminalForms(t *testing.T) {
	fetchedAt := time.Date(2026, 11, 30, 21, 20, 42, 0, time.UTC)
	base := string(terminalEnvelope(t, "time-series-terminal-midnight", fixture(t, "active-nov30")))
	cases := []struct {
		name     string
		old      string
		replaced string
		rowID    int
		start    string
		end      string
	}{
		{
			name:     "zero to zero",
			old:      `{"id":1,"start":"00:00:00","end":"00:30:00"}`,
			replaced: `{"id":1,"start":"00:00:00","end":"00:00:00"}`,
			rowID:    1, start: "00:00:00", end: "00:00:00",
		},
		{
			name:     "zero thirty to zero",
			old:      `{"id":2,"start":"00:30:00","end":"01:00:00"}`,
			replaced: `{"id":2,"start":"00:30:00","end":"00:00:00"}`,
			rowID:    2, start: "00:30:00", end: "00:00:00",
		},
		{
			name:     "twenty three to zero",
			old:      `{"id":47,"start":"23:00:00","end":"23:30:00"}`,
			replaced: `{"id":47,"start":"23:00:00","end":"00:00:00"}`,
			rowID:    47, start: "23:00:00", end: "00:00:00",
		},
		{
			name:     "terminal clock as start",
			old:      `{"id":48,"start":"23:30:00","end":"00:00:00"}`,
			replaced: `{"id":48,"start":"24:00:00","end":"00:00:00"}`,
			rowID:    48, start: "24:00:00", end: "00:00:00",
		},
		{
			name:     "terminal clock past midnight as end",
			old:      `{"id":48,"start":"23:30:00","end":"00:00:00"}`,
			replaced: `{"id":48,"start":"23:30:00","end":"24:30:00"}`,
			rowID:    48, start: "23:30:00", end: "24:30:00",
		},
		{
			name:     "nonzero seconds",
			old:      `{"id":48,"start":"23:30:00","end":"00:00:00"}`,
			replaced: `{"id":48,"start":"23:30:01","end":"00:00:00"}`,
			rowID:    48, start: "23:30:01", end: "00:00:00",
		},
		{
			name:     "non half hour start",
			old:      `{"id":2,"start":"00:30:00","end":"01:00:00"}`,
			replaced: `{"id":2,"start":"00:15:00","end":"01:00:00"}`,
			rowID:    2, start: "00:15:00", end: "01:00:00",
		},
		{
			name:     "malformed start clock",
			old:      `{"id":2,"start":"00:30:00","end":"01:00:00"}`,
			replaced: `{"id":2,"start":"0:30:00","end":"01:00:00"}`,
			rowID:    2, start: "0:30:00", end: "01:00:00",
		},
		{
			name:     "malformed end clock",
			old:      `{"id":48,"start":"23:30:00","end":"00:00:00"}`,
			replaced: `{"id":48,"start":"23:30:00","end":"00:0X:00"}`,
			rowID:    48, start: "23:30:00", end: "00:0X:00",
		},
		{
			name:     "signed plus zero seconds start",
			old:      `{"id":48,"start":"23:30:00","end":"00:00:00"}`,
			replaced: `{"id":48,"start":"23:30:+0","end":"00:00:00"}`,
			rowID:    48, start: "23:30:+0", end: "00:00:00",
		},
		{
			name:     "signed minus zero seconds start",
			old:      `{"id":48,"start":"23:30:00","end":"00:00:00"}`,
			replaced: `{"id":48,"start":"23:30:-0","end":"00:00:00"}`,
			rowID:    48, start: "23:30:-0", end: "00:00:00",
		},
		{
			name:     "ordinary reversed range",
			old:      `{"id":15,"start":"07:00:00","end":"07:30:00"}`,
			replaced: `{"id":15,"start":"07:30:00","end":"07:00:00"}`,
			rowID:    15, start: "07:30:00", end: "07:00:00",
		},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			body := []byte(strings.Replace(base, testCase.old, testCase.replaced, 1))
			if string(body) == base {
				t.Fatalf("fixture mutation %q did not apply", testCase.name)
			}
			bundle, err := ParseBundle(body, fetchedAt)
			if !errors.Is(err, apperr.ErrPayloadIncompatible) {
				t.Fatalf("error = %v, want ErrPayloadIncompatible", err)
			}
			if len(bundle.TimeSeries) != 0 || len(bundle.Days) != 0 {
				t.Fatalf("bundle = %+v, want no rows on rejection", bundle)
			}
			want := fmt.Sprintf("time series %d range %s-%s", testCase.rowID, testCase.start, testCase.end)
			if !strings.Contains(err.Error(), want) {
				t.Fatalf("error = %q, want it to name %q", err, want)
			}
		})
	}
}

func TestNormalizeTerminalMidnightBothSpellings(t *testing.T) {
	fetchedAt := time.Date(2026, 11, 30, 21, 20, 42, 0, time.UTC)
	nextMidnight := kyivMidnight(2026, time.December, 1)
	for _, seriesFixture := range terminalSeriesFixtures {
		t.Run(seriesFixture, func(t *testing.T) {
			body := terminalEnvelope(t, seriesFixture, fixture(t, "active-nov30"))
			result, err := Normalize(source.RawPayload{
				Source: SourceID, Region: Region, Body: body, FetchedAt: fetchedAt,
			}, defaultRegistry(t), RolePrimary)
			if err != nil {
				t.Fatalf("normalize: %v", err)
			}
			snapshot := snapshotFor(t, result, "2.1", "2026-11-30")
			if len(snapshot.Intervals) != 1 {
				t.Fatalf("2.1 intervals = %d, want 1", len(snapshot.Intervals))
			}
			interval := snapshot.Intervals[0]
			if interval.DateLabel != "2026-11-30" {
				t.Fatalf("date label = %s, want 2026-11-30", interval.DateLabel)
			}
			if !interval.End.Equal(nextMidnight) {
				t.Fatalf("interval end = %s, want next Kyiv midnight %s", interval.End.UTC(), nextMidnight.UTC())
			}
			if got := interval.End.UTC().Format(time.RFC3339); got != "2026-11-30T22:00:00Z" {
				t.Fatalf("interval end = %s, want 2026-11-30T22:00:00Z", got)
			}
			if err := interval.Validate(); err != nil {
				t.Fatalf("interval validation: %v", err)
			}
			provenance := snapshot.Provenance
			if provenance.Source != string(SourceID) || provenance.PayloadVersion != "official-json-v3" {
				t.Fatalf("provenance = %+v, want official/official-json-v3", provenance)
			}
		})
	}
}

func TestNormalizeTerminalMidnightDSTDays(t *testing.T) {
	fetchedAt := time.Date(2026, 11, 30, 21, 20, 42, 0, time.UTC)
	cases := []struct {
		name      string
		label     string
		dayLength time.Duration
		year      int
		month     time.Month
		day       int
	}{
		{"spring forward", "2026-03-29", 23 * time.Hour, 2026, time.March, 29},
		{"fall back", "2026-10-25", 25 * time.Hour, 2026, time.October, 25},
	}
	for _, testCase := range cases {
		for _, seriesFixture := range terminalSeriesFixtures {
			t.Run(testCase.name+"/"+seriesFixture, func(t *testing.T) {
				body := terminalEnvelope(t, seriesFixture, terminalDayFixture(t, "active-"+strings.ReplaceAll(testCase.name, " ", "-")))
				bundle, err := ParseBundle(body, fetchedAt)
				if err != nil {
					t.Fatalf("parse bundle: %v", err)
				}
				if len(bundle.Days) != 1 {
					t.Fatalf("days = %d, want 1", len(bundle.Days))
				}
				labelDate := kyivMidnight(testCase.year, testCase.month, testCase.day)
				next := labelDate.AddDate(0, 0, 1)
				expectedEnd := kyivMidnight(next.Year(), next.Month(), next.Day())
				if got := bundle.Days[0].Duration; got != testCase.dayLength {
					t.Fatalf("day duration = %s, want %s", got, testCase.dayLength)
				}
				if got := expectedEnd.Sub(labelDate); got != testCase.dayLength {
					t.Fatalf("derived day length = %s, want %s", got, testCase.dayLength)
				}

				result, err := Normalize(source.RawPayload{
					Source: SourceID, Region: Region, Body: body, FetchedAt: fetchedAt,
				}, defaultRegistry(t), RolePrimary)
				if err != nil {
					t.Fatalf("normalize: %v", err)
				}
				snapshot := snapshotFor(t, result, "1.1", testCase.label)
				if snapshot.DateLabel != testCase.label {
					t.Fatalf("snapshot label = %s, want %s", snapshot.DateLabel, testCase.label)
				}
				if len(snapshot.Intervals) != 1 {
					t.Fatalf("intervals = %d, want 1", len(snapshot.Intervals))
				}
				interval := snapshot.Intervals[0]
				if interval.DateLabel != testCase.label {
					t.Fatalf("interval label = %s, want %s", interval.DateLabel, testCase.label)
				}
				if !interval.End.Equal(expectedEnd) {
					t.Fatalf("interval end = %s, want %s", interval.End.UTC(), expectedEnd.UTC())
				}
				expectedStart := time.Date(testCase.year, testCase.month, testCase.day, 23, 30, 0, 0, kyivLocation)
				if !interval.Start.Equal(expectedStart) {
					t.Fatalf("interval start = %s, want %s", interval.Start.UTC(), expectedStart.UTC())
				}
				if err := interval.Validate(); err != nil {
					t.Fatalf("interval validation: %v", err)
				}
			})
		}
	}
}
