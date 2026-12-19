package offenergy

import (
	"errors"
	"strconv"
	"strings"
	"testing"
	"time"

	"energy-mk/internal/apperr"
	"energy-mk/internal/schedule/model"
	"energy-mk/internal/source"
)

func envelopeWithQueueMarker(t *testing.T, queueID, timeseriesID int, marker string) ([]byte, time.Time) {
	t.Helper()
	row := `{"outage_queue_id":` + strconv.Itoa(queueID) + `,"time_series_id":` + strconv.Itoa(timeseriesID) + `,"type":"` + marker + `"}`
	active := `[{"id":207,"from":"2026-11-29T22:00:00.000000Z","to":"2026-11-30T21:59:00.000000Z","series":[` + row + `]}` + `,{"id":208,"from":"2026-11-30T22:00:00.000000Z","to":"2026-12-01T21:59:00.000000Z","series":[]}]`
	fetchedAt := time.Date(2026, 11, 30, 21, 20, 42, 0, time.UTC)
	return envelope(
		fixture(t, "queues-type3"),
		fixture(t, "gav-clear"),
		fixture(t, "sgav-clear"),
		fixture(t, "time-series"),
		active,
	), fetchedAt
}

func TestParseBundleAcceptsPossibleOutageAlongsideDefinite(t *testing.T) {
	body, fetchedAt := envelopeWithQueueMarker(t, 15, 16, "POSSIBLE_OUTAGE")
	bundle, err := ParseBundle(body, fetchedAt)
	if err != nil {
		t.Fatalf("parse bundle: %v", err)
	}
	if len(bundle.Days) != 2 {
		t.Fatalf("days = %d, want 2", len(bundle.Days))
	}
	got := false
	for _, cell := range bundle.Days[0].Cells {
		if cell.QueueID == 15 && cell.TimeSeriesID == 16 {
			if cell.Type != CellType("POSSIBLE_OUTAGE") {
				t.Fatalf("cell type = %q, want POSSIBLE_OUTAGE", cell.Type)
			}
			got = true
		}
	}
	if !got {
		t.Fatal("POSSIBLE_OUTAGE cell was not parsed")
	}

	body, fetchedAt = envelopeWithQueueMarker(t, 15, 16, "PROBABLY_OFF")
	bundle, err = ParseBundle(body, fetchedAt)
	if err != nil {
		t.Fatalf("parse PROBABLY_OFF: %v", err)
	}
	if len(bundle.Days) != 2 {
		t.Fatalf("days = %d, want 2", len(bundle.Days))
	}
}

func TestNormalizePossibleOutageMixedWithDefinite(t *testing.T) {
	base, fetchedAt := normalEnvelope(t)
	text := strings.Replace(string(base), `"type":"PROBABLY_OFF"`, `"type":"POSSIBLE_OUTAGE"`, 1)
	if text == string(base) {
		t.Fatal("fixture did not contain PROBABLY_OFF")
	}
	result, err := Normalize(source.RawPayload{
		Source: SourceID, Region: Region, Body: []byte(text), FetchedAt: fetchedAt,
	}, defaultRegistry(t), RolePrimary)
	if err != nil {
		t.Fatalf("normalize: %v", err)
	}

	possible := snapshotFor(t, result, "1.2", "2026-11-30")
	if possible.State != model.StateScheduled || len(possible.Intervals) != 1 {
		t.Fatalf("1.2 = %s/%d intervals, want scheduled with one interval", possible.State, len(possible.Intervals))
	}
	if possible.Intervals[0].Certainty != model.CertaintyPossible {
		t.Fatalf("1.2 certainty = %s, want possible", possible.Intervals[0].Certainty)
	}

	definite := snapshotFor(t, result, "1.1", "2026-11-30")
	if definite.State != model.StateScheduled || len(definite.Intervals) != 1 {
		t.Fatalf("1.1 = %s/%d intervals, want scheduled with one interval", definite.State, len(definite.Intervals))
	}
	if definite.Intervals[0].Certainty != model.CertaintyDefinite {
		t.Fatalf("1.1 certainty = %s, want definite", definite.Intervals[0].Certainty)
	}

	sureOff := snapshotFor(t, result, "2.2", "2026-11-30")
	if len(sureOff.Intervals) != 1 || sureOff.Intervals[0].Certainty != model.CertaintyDefinite {
		t.Fatalf("2.2 intervals = %+v, want one definite interval", sureOff.Intervals)
	}
}

func TestParseBundleRejectsUnknownPossibleMarker(t *testing.T) {
	body, fetchedAt := envelopeWithQueueMarker(t, 15, 16, "POSSIBLE_OUTAGE_UNKNOWN")
	if _, err := ParseBundle(body, fetchedAt); !errors.Is(err, apperr.ErrPayloadIncompatible) {
		t.Fatalf("error = %v, want ErrPayloadIncompatible", err)
	}
}
