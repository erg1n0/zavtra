package app

import (
	"context"
	"strings"
	"testing"
	"time"

	"energy-mk/internal/schedule/model"
	"energy-mk/internal/schedule/status"
	"energy-mk/internal/telegram"
)

// scopeFixture polls once so the fixture stores real mykolaiv snapshots and
// returns the status adapter wired to the same pipeline.
func scopeFixture(t *testing.T) (*pipelineFixture, *telegramStatus) {
	t.Helper()
	f := newPipelineFixture(t)
	if err := f.pipe.PollRound(context.Background()); err != nil {
		t.Fatalf("poll round: %v", err)
	}
	return f, &telegramStatus{pipeline: f.pipe}
}

var mykolaivScope = telegram.Scope{Region: "mykolaiv", Operator: "mykolaivoblenergo", Queue: "1.1"}

func TestTelegramStatusNowFillsRegionNameAndSnapshot(t *testing.T) {
	f, adapter := scopeFixture(t)
	wantName := ""
	if err := f.db.QueryRowContext(context.Background(),
		`SELECT name FROM regions WHERE id = 'mykolaiv'`).Scan(&wantName); err != nil {
		t.Fatalf("read seeded region name: %v", err)
	}
	if wantName == "" {
		t.Fatal("seeded region name is empty, want the publishable catalog name")
	}

	got, err := adapter.Now(context.Background(), mykolaivScope)
	if err != nil {
		t.Fatalf("Now: %v", err)
	}
	if got.RegionName != wantName {
		t.Fatalf("RegionName = %q, want the catalog name %q", got.RegionName, wantName)
	}
	if got.Snapshot == (model.SnapshotRef{}) {
		t.Fatal("Snapshot = zero, want today's supplying snapshot identity")
	}
	if got.Snapshot.DateLabel != got.Label {
		t.Fatalf("Snapshot.DateLabel = %q, want the view's literal label %q", got.Snapshot.DateLabel, got.Label)
	}
	for _, view := range []*telegram.IntervalView{got.Current, got.PossibleCurrent, got.Next, got.NextPossible} {
		if view == nil {
			continue
		}
		if view.Snapshot == (model.SnapshotRef{}) {
			t.Fatalf("interval %s–%s carries a zero Snapshot, want its supplying identity", view.StartLocal, view.EndLocal)
		}
		if view.Snapshot.ID == "" {
			t.Fatalf("interval %s–%s Snapshot.ID is empty", view.StartLocal, view.EndLocal)
		}
	}
}

func TestTelegramStatusNowMissingRegionRowYieldsEmptyName(t *testing.T) {
	_, adapter := scopeFixture(t)

	scope := mykolaivScope
	scope.Region = "region-without-catalog-row"
	got, err := adapter.Now(context.Background(), scope)
	if err != nil {
		t.Fatalf("Now: %v", err)
	}
	if got.RegionName != "" {
		t.Fatalf("RegionName = %q, want an empty name for the renderer's neutral fallback", got.RegionName)
	}
}

func TestTelegramStatusNowReturnsRegionNameReadErrorOnce(t *testing.T) {
	f, adapter := scopeFixture(t)
	if _, err := f.db.ExecContext(context.Background(), `ALTER TABLE regions RENAME TO regions_unavailable`); err != nil {
		t.Fatalf("rename regions: %v", err)
	}

	_, err := adapter.Now(context.Background(), mykolaivScope)
	if err == nil {
		t.Fatal("Now error = nil, want the catalog read failure")
	}
	if !strings.Contains(err.Error(), "app: read region name:") {
		t.Fatalf("Now error = %q, want it wrapped once as app: read region name", err)
	}
}

func TestTelegramStatusRegionKeepsFetchTimeAndQueueSnapshots(t *testing.T) {
	_, adapter := scopeFixture(t)

	got, err := adapter.Region(context.Background(), "mykolaiv")
	if err != nil {
		t.Fatalf("Region: %v", err)
	}
	if got.FetchedAt.IsZero() {
		t.Fatal("RegionSummary.FetchedAt is zero, want the existing fetch-time update line preserved")
	}
	if got.RegionName == "" {
		t.Fatal("RegionSummary.RegionName is empty, want the catalog name")
	}
	if len(got.Groups) == 0 || len(got.Groups[0].Queues) == 0 {
		t.Fatalf("groups = %+v, want at least one queue", got.Groups)
	}
	queue := got.Groups[0].Queues[0]
	if queue.Snapshot == (model.SnapshotRef{}) {
		t.Fatal("queue NowView.Snapshot is zero, want the /all adapter to carry supplying identities")
	}
}

// TestTelegramStatusRegionAttributesFetchTimeToTheQueuesOwnOperator proves the
// /all update line never borrows a sibling operator's retrieval time when both
// operators publish the same queue key in one region.
func TestTelegramStatusRegionAttributesFetchTimeToTheQueuesOwnOperator(t *testing.T) {
	f := newPipelineFixture(t)
	adapter := &telegramStatus{pipeline: f.pipe}
	own := time.Date(2026, 11, 23, 2, 0, 0, 0, time.UTC)
	sibling := own.Add(90 * time.Minute)
	for _, row := range []struct {
		id       string
		operator string
		fetched  time.Time
	}{
		{id: "dnem-1.1", operator: "dnem", fetched: own},
		{id: "tsek-1.1", operator: "tsek", fetched: sibling},
	} {
		at := formatTime(row.fetched)
		if _, err := f.db.ExecContext(context.Background(), `INSERT INTO snapshots(id,source_id,region_id,operator_id,queue_key,date_label,
 publication_state,fetched_at,has_published_at,first_observed_at,payload_version,canonical_digest,stale)
VALUES (?,?,'dnipro',?,'1.1','2026-11-23','unpublished',?,0,?,'1',?,0)`,
			row.id, "miyinvertor", row.operator, at, at, row.id); err != nil {
			t.Fatalf("seed snapshot %s: %v", row.id, err)
		}
	}
	// DNEM snapshots are only current when the exact queue is in the latest
	// validated publication, so seed that catalogue membership explicitly.
	for _, statement := range []string{
		`INSERT INTO queues(region_id,operator_id,queue_key,name) VALUES ('dnipro','dnem','1.1','1.1') ON CONFLICT DO NOTHING`,
		`INSERT INTO dnem_publication(source_id,region_id,operator_id,digest,fetched_at)
VALUES ('miyinvertor','dnipro','dnem','test','` + formatTime(own) + `')
ON CONFLICT(source_id,region_id,operator_id) DO UPDATE SET digest=excluded.digest,fetched_at=excluded.fetched_at`,
		`INSERT INTO dnem_publication_queues(source_id,region_id,operator_id,queue_key)
VALUES ('miyinvertor','dnipro','dnem','1.1') ON CONFLICT DO NOTHING`,
	} {
		if _, err := f.db.ExecContext(context.Background(), statement); err != nil {
			t.Fatalf("seed current dnem publication: %v", err)
		}
	}

	got, err := adapter.Region(context.Background(), "dnipro")
	if err != nil {
		t.Fatalf("Region: %v", err)
	}
	if !got.FetchedAt.Equal(own) {
		t.Fatalf("RegionSummary.FetchedAt = %s, want the first queue's own operator fetch time %s, not the sibling operator's %s",
			got.FetchedAt.UTC(), own, sibling)
	}
}
func TestTelegramStatusDayKeepsFetchTime(t *testing.T) {
	_, adapter := scopeFixture(t)

	got, err := adapter.Day(context.Background(), mykolaivScope)
	if err != nil {
		t.Fatalf("Day: %v", err)
	}
	if got.FetchedAt.IsZero() {
		t.Fatal("DayView.FetchedAt is zero, want the unchanged /day fetch-time update line")
	}
}

func TestNowViewMapsAbsoluteIntervalStart(t *testing.T) {
	start := time.Date(2025, 10, 26, 0, 30, 0, 0, time.UTC)
	view := nowView(status.NowView{Next: &status.IntervalView{Start: start}})
	if view.Next == nil || !view.Next.StartAt.Equal(start) {
		t.Fatalf("Next = %+v, want absolute start %s", view.Next, start)
	}
}

func TestNowViewMapsSnapshotIdentities(t *testing.T) {
	ref := model.SnapshotRef{ID: "snap-1", DateLabel: "2026-11-17"}
	view := nowView(status.NowView{
		Label:    "2026-11-17",
		Snapshot: ref,
		Current: &status.IntervalView{
			StartLocal: "10:00", EndLocal: "11:00",
			Certainty: model.CertaintyDefinite, Position: status.PositionCurrent, Snapshot: ref,
		},
	})

	if view.Snapshot != ref {
		t.Fatalf("NowView.Snapshot = %+v, want %+v", view.Snapshot, ref)
	}
	if view.Current == nil || view.Current.Snapshot != ref {
		t.Fatalf("Current = %+v, want the interval identity mapped", view.Current)
	}
}

func TestNowViewKeepsDistinctIntervalSnapshots(t *testing.T) {
	today := model.SnapshotRef{ID: "snap-today", DateLabel: "2026-11-17"}
	yesterday := model.SnapshotRef{ID: "snap-yesterday", DateLabel: "2026-11-16"}
	view := nowView(status.NowView{
		Label:    "2026-11-17",
		Snapshot: today,
		Current: &status.IntervalView{
			StartLocal: "23:00", EndLocal: "00:30",
			Certainty: model.CertaintyDefinite, Position: status.PositionCurrent, Snapshot: yesterday,
		},
		Next: &status.IntervalView{
			StartLocal: "21:00", EndLocal: "23:00",
			Certainty: model.CertaintyDefinite, Position: status.PositionUpcoming, Snapshot: today,
		},
	})

	if view.Snapshot != today {
		t.Fatalf("NowView.Snapshot = %+v, want today's %+v", view.Snapshot, today)
	}
	if view.Current == nil || view.Current.Snapshot != yesterday {
		t.Fatalf("Current = %+v, want the previous-day identity %+v", view.Current, yesterday)
	}
	if view.Next == nil || view.Next.Snapshot != today {
		t.Fatalf("Next = %+v, want today's identity %+v", view.Next, today)
	}
	if view.Current.Snapshot == view.Next.Snapshot {
		t.Fatal("cross-day clauses collapsed to one identity, want the supplying snapshots kept distinct")
	}
}
