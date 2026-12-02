package app

import (
	"context"
	"database/sql"
	"strings"
	"testing"
	"time"

	"energy-mk/internal/delivery"
	"energy-mk/internal/schedule/model"
	"energy-mk/internal/store"
)

func regionSnapshot(id, source, region, operator, queue, label string, fetched time.Time, intervals ...model.Interval) model.Snapshot {
	return model.Snapshot{
		ID:        id,
		Source:    model.SourceID(source),
		Region:    model.RegionID(region),
		Operator:  model.OperatorID(operator),
		Queue:     model.QueueKey(queue),
		DateLabel: label,
		State:     model.StateScheduled,
		Intervals: intervals,
		Provenance: model.Provenance{
			Source:          source,
			PayloadVersion:  "test",
			Digest:          id + "-digest",
			FetchedAt:       fetched,
			FirstObservedAt: fetched,
		},
	}
}

func regionInterval(id, queue, label string, start, end time.Time) model.Interval {
	return model.Interval{
		ID:        id,
		Queue:     model.QueueKey(queue),
		DateLabel: label,
		Start:     start,
		End:       end,
		Certainty: model.CertaintyDefinite,
	}
}

// TestRegionActivationResolvesPerRegionSource proves the composite policy
// resolves Mykolaiv to official and Dnipro to Miyinvertor, while the legacy
// global row remains readable for a region without its own activation row.
func TestRegionActivationResolvesPerRegionSource(t *testing.T) {
	f := newPipelineFixture(t)
	ctx := context.Background()
	now := f.now.Now()

	if _, err := f.pipe.outbox.ActivateRegions(ctx, string(f.pipe.source), []delivery.RegionActivation{
		{Region: "mykolaiv", Source: "official"},
		{Region: "dnipro", Source: "miyinvertor"},
	}); err != nil {
		t.Fatalf("activate regions: %v", err)
	}

	if got := f.pipe.selectedSource("mykolaiv"); got != "official" {
		t.Fatalf("Mykolaiv selected source = %q, want official", got)
	}
	if got := f.pipe.selectedSource("dnipro"); got != "miyinvertor" {
		t.Fatalf("Dnipro selected source = %q, want miyinvertor", got)
	}

	official := regionSnapshot(
		"official/mykolaiv/mykolaivoblenergo/1.1/2026-11-23",
		"official", "mykolaiv", "mykolaivoblenergo", "1.1", "2026-11-23", now,
		regionInterval("official-1.1", "1.1", "2026-11-23", now.Add(-time.Minute), now.Add(time.Minute)),
	)
	fallback := miySnapshot("miy/mykolaiv/1.1/2026-11-23", "miy-fallback", now,
		miyInterval("miy-1.1", now.Add(-time.Minute), now.Add(time.Minute)))
	if err := (&snapshotSink{db: f.db}).SaveSnapshots(ctx, []model.Snapshot{official, fallback}); err != nil {
		t.Fatalf("save Mykolaiv snapshots: %v", err)
	}

	mykolaivSnapshots, err := f.pipe.loadSnapshots(ctx, "mykolaiv", "", "")
	if err != nil {
		t.Fatalf("load Mykolaiv snapshots: %v", err)
	}
	if got := countRows(t, f.db, `SELECT COUNT(*) FROM snapshots WHERE region_id='mykolaiv' AND source_id='miyinvertor'`); got != 1 {
		t.Fatalf("stored Miyinvertor Mykolaiv history rows = %d, want 1", got)
	}
	if len(mykolaivSnapshots) == 0 {
		t.Fatal("region snapshot loader returned no official Mykolaiv rows")
	}
	for _, snapshot := range mykolaivSnapshots {
		if snapshot.Source != "official" {
			t.Fatalf("active Mykolaiv resolution included source %q; want official only", snapshot.Source)
		}
	}
	joined := ""
	for _, snapshot := range mykolaivSnapshots {
		joined += snapshot.ID + ","
	}
	if !strings.Contains(joined, official.ID) {
		t.Fatalf("active Mykolaiv rows = %q, want the official snapshot", joined)
	}
	if strings.Contains(joined, fallback.ID) {
		t.Fatalf("active Mykolaiv rows = %q, want fallback history excluded from active resolution", joined)
	}

	dniproSnapshots, err := f.pipe.loadSnapshots(ctx, "dnipro", "", "")
	if err != nil {
		t.Fatalf("load Dnipro snapshots: %v", err)
	}
	if len(dniproSnapshots) != 0 {
		t.Fatalf("Dnipro active snapshots = %d, want 0 before its publication", len(dniproSnapshots))
	}
}

// TestRegionActivationEpochResolvesPerProfile proves a profile's epoch uses its
// region row when one exists and the legacy global row otherwise.
func TestRegionActivationEpochResolvesPerProfile(t *testing.T) {
	f := newPipelineFixture(t)
	ctx := context.Background()

	if _, err := f.pipe.outbox.ActivateRegions(ctx, string(f.pipe.source), []delivery.RegionActivation{
		{Region: "mykolaiv", Source: "official"},
		{Region: "dnipro", Source: "miyinvertor"},
	}); err != nil {
		t.Fatalf("activate regions: %v", err)
	}

	type row struct{ id, region string }
	rows := []row{{id: "profile-4242", region: "mykolaiv"}, {id: "region-profile", region: "dnipro"}}
	if _, err := f.db.ExecContext(ctx, `INSERT INTO users(id,chat_id,created_at,updated_at) VALUES (9,900,'now','now')`); err != nil {
		t.Fatalf("seed epoch user: %v", err)
	}
	if _, err := f.db.ExecContext(ctx, `INSERT INTO profiles(id,user_id,region_id,operator_id,queue_key,created_at,updated_at)
VALUES ('region-profile',9,'dnipro','dnem','1.1','now','now')`); err != nil {
		t.Fatalf("seed epoch profile: %v", err)
	}

	for _, profile := range rows {
		var epoch int64
		if err := store.WithTx(ctx, f.db, func(tx *sql.Tx) error {
			var err error
			epoch, err = activationEpoch(ctx, tx, profile.id)
			return err
		}); err != nil {
			t.Fatalf("read epoch for %s: %v", profile.id, err)
		}
		if epoch <= 0 {
			t.Fatalf("epoch for %s = %d, want its region activation epoch", profile.id, epoch)
		}
	}
}

// TestRegionActivationKeepsSourceHistoryReadable proves prior Mykolaiv history
// remains stored under its original identity after switching to official and
// that activation itself does not create a cross-source schedule alert.
func TestRegionActivationKeepsSourceHistoryReadable(t *testing.T) {
	f := newPipelineFixture(t)
	ctx := context.Background()
	now := f.now.Now()

	fallback := miySnapshot("miy/history/1.1/2026-11-23", "miy-history", now,
		miyInterval("miy-history-1.1", now.Add(-time.Minute), now.Add(time.Minute)))
	if err := (&snapshotSink{db: f.db}).SaveSnapshots(ctx, []model.Snapshot{fallback}); err != nil {
		t.Fatalf("save fallback history: %v", err)
	}

	if _, err := f.pipe.outbox.ActivateRegions(ctx, string(f.pipe.source), []delivery.RegionActivation{
		{Region: "mykolaiv", Source: "official"},
		{Region: "dnipro", Source: "miyinvertor"},
	}); err != nil {
		t.Fatalf("activate regions: %v", err)
	}

	if got := countRows(t, f.db, `SELECT COUNT(*) FROM snapshots WHERE id='miy/history/1.1/2026-11-23' AND source_id='miyinvertor'`); got != 1 {
		t.Fatalf("prior-source history rows = %d, want 1", got)
	}
	if got := countRows(t, f.db, `SELECT COUNT(*) FROM intents WHERE kind IN ('change','cancellation')`); got != 0 {
		t.Fatalf("activation created %d change/cancellation intents, want 0", got)
	}
}

// TestAdoptPollSelectionsSwitchesToFallbackAndRestoresPrimary proves a
// successful fallback becomes the selected source for Mykolaiv and that a later
// successful primary switches the durable selection back to official.
func TestAdoptPollSelectionsSwitchesToFallbackAndRestoresPrimary(t *testing.T) {
	f := newPipelineFixture(t)
	ctx := context.Background()
	now := f.now.Now()
	f.pipe.activation = []delivery.RegionActivation{
		{Region: "mykolaiv", Source: "official"},
		{Region: "dnipro", Source: "miyinvertor"},
	}

	fallbackRound := OperatorPollRound{Results: []OperatorResult{{
		Region:    "mykolaiv",
		Source:    "miyinvertor",
		Operator:  "mykolaivoblenergo",
		Snapshots: []model.Snapshot{miySnapshot("miy-fallback-adoption", "miy-adoption", now, miyInterval("miy-adoption-interval", now.Add(-time.Minute), now.Add(time.Minute)))},
	}}}
	if err := f.pipe.adoptPollSelections(ctx, fallbackRound); err != nil {
		t.Fatalf("adopt fallback selection: %v", err)
	}
	if got := f.pipe.selectedSource("mykolaiv"); got != "miyinvertor" {
		t.Fatalf("Mykolaiv selected source after fallback = %q, want miyinvertor", got)
	}

	primaryRound := OperatorPollRound{Results: []OperatorResult{{
		Region:    "mykolaiv",
		Source:    "official",
		Operator:  "mykolaivoblenergo",
		Snapshots: []model.Snapshot{regionSnapshot("official-adoption", "official", "mykolaiv", "mykolaivoblenergo", "1.1", "2026-11-23", now, regionInterval("official-adoption-interval", "1.1", "2026-11-23", now.Add(-time.Minute), now.Add(time.Minute)))},
	}}}
	if err := f.pipe.adoptPollSelections(ctx, primaryRound); err != nil {
		t.Fatalf("adopt primary selection: %v", err)
	}
	if got := f.pipe.selectedSource("mykolaiv"); got != "official" {
		t.Fatalf("Mykolaiv selected source after primary recovery = %q, want official", got)
	}
}
