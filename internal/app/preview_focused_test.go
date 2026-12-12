package app

import (
	"context"
	"database/sql"
	"reflect"
	"strings"
	"testing"
	"time"

	"energy-mk/internal/schedule/status"
)

func seedPreviewSnapshotRow(t *testing.T, db *sql.DB, id, source, region, operator, queue, label, state string, fetched time.Time) {
	t.Helper()
	ctx := context.Background()
	if _, err := db.ExecContext(ctx, `INSERT INTO snapshots(id,source_id,region_id,operator_id,queue_key,date_label,
		publication_state,fetched_at,published_at,has_published_at,first_observed_at,payload_version,
		canonical_digest,offset_mismatch,stale,unavailable_reason)
		VALUES (?,?,?,?,?,?,?,?,?,1,?,'v1',?,0,0,'')`,
		id, source, region, operator, queue, label, state, formatTime(fetched),
		formatTime(fetched), formatTime(fetched), id+"-digest"); err != nil {
		t.Fatalf("seed snapshot %s: %v", id, err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO intervals(snapshot_id,interval_id,queue_key,date_label,start_utc,end_utc,certainty)
		VALUES (?,?,?,?,?,?,'definite')`, id, id+"-i", queue, label,
		formatTime(fetched.Add(-time.Hour)), formatTime(fetched)); err != nil {
		t.Fatalf("seed interval %s: %v", id, err)
	}
}

func previewParityLabels(t *testing.T, now time.Time) (string, string, string) {
	t.Helper()
	kyiv, err := time.LoadLocation(status.KyivZone)
	if err != nil {
		t.Fatalf("load Kyiv zone: %v", err)
	}
	local := now.In(kyiv)
	return local.Format("2006-01-02"), local.AddDate(0, 0, -1).Format("2006-01-02"), local.AddDate(0, 0, 1).Format("2006-01-02")
}

// TestPreviewDNEMCatalogueExclusionMatchesLive proves task 6.3's catalogue
// filter at the preview boundary: a dnipro/dnem queue absent from
// dnem_publication_queues is excluded exactly as the live loader excludes it,
// and the preview fails closed instead of using a retained snapshot.
func TestPreviewDNEMCatalogueExclusionMatchesLive(t *testing.T) {
	f, ctx := previewFixture(t)
	now := f.pipe.clock.Now()
	today, _, _ := previewParityLabels(t, now)
	fresh := now.Add(-time.Minute)
	exec := func(query string, args ...any) {
		t.Helper()
		if _, err := f.db.ExecContext(ctx, query, args...); err != nil {
			t.Fatalf("seed: %v", err)
		}
	}
	exec(`INSERT OR IGNORE INTO regions(id,name) VALUES ('dnipro','Дніпро')`)
	exec(`INSERT OR IGNORE INTO operators(region_id,id,name) VALUES ('dnipro','dnem','ДнЕМ')`)
	for _, queue := range []string{"4.1", "9.9"} {
		exec(`INSERT OR IGNORE INTO queues(region_id,operator_id,queue_key,name) VALUES ('dnipro','dnem',?,?)`, queue, queue)
	}
	exec(`INSERT OR REPLACE INTO source_activation(region_id,source_id,activated_at,epoch) VALUES ('','miyinvertor','2026-12-01T00:00:00Z',1)`)
	exec(`INSERT OR REPLACE INTO source_health(source_id,region_id,operator_id,last_success_at,incompatible) VALUES ('miyinvertor','dnipro','dnem',?,0)`, formatTime(fresh))
	exec(`INSERT OR REPLACE INTO dnem_publication(source_id,region_id,operator_id,digest,fetched_at) VALUES ('miyinvertor','dnipro','dnem','catalogue-digest',?)`, formatTime(fresh))
	exec(`INSERT OR REPLACE INTO dnem_publication_queues(source_id,region_id,operator_id,queue_key) VALUES ('miyinvertor','dnipro','dnem','4.1')`)
	// The poll fixture already published these queue keys; replace its rows so
	// the catalogue and snapshot assertions describe only this test's setup.
	exec(`DELETE FROM snapshots WHERE region_id='dnipro' AND operator_id='dnem' AND queue_key IN ('4.1','9.9')`)
	seedPreviewSnapshotRow(t, f.db, "dnem-listed", "miyinvertor", "dnipro", "dnem", "4.1", today, "scheduled", fresh)
	seedPreviewSnapshotRow(t, f.db, "dnem-unlisted", "miyinvertor", "dnipro", "dnem", "9.9", today, "scheduled", fresh)

	live, err := f.pipe.loadSnapshots(ctx, "dnipro", "dnem", "4.1")
	if err != nil {
		t.Fatalf("live loader: %v", err)
	}
	if len(live) != 1 || live[0].ID != "dnem-listed" {
		t.Fatalf("live loader did not exclude the unlisted queue: %+v", live)
	}
	conn, err := f.db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	data, err := LoadPreviewData(ctx, conn, PreviewRequest{
		Region: "dnipro", Operator: "dnem", Queue: "4.1",
		Message: PreviewDay, Now: now, Thresholds: f.pipe.thresholds,
	})
	if err != nil {
		t.Fatalf("preview: %v", err)
	}
	if !reflect.DeepEqual(data.Snapshots, live) {
		t.Fatalf("preview snapshots = %+v, want live %+v", data.Snapshots, live)
	}

	unlisted, err := f.pipe.loadSnapshotsReader(ctx, conn, "dnipro", "dnem", "9.9")
	if err != nil {
		t.Fatalf("live loader, unlisted queue: %v", err)
	}
	if len(unlisted) != 0 {
		t.Fatalf("live loader returned an unlisted queue: %+v", unlisted)
	}
	if _, err := LoadPreviewData(ctx, conn, PreviewRequest{
		Region: "dnipro", Operator: "dnem", Queue: "9.9",
		Message: PreviewDay, Now: now, Thresholds: f.pipe.thresholds,
	}); err == nil {
		t.Fatal("preview accepted a queue excluded by the ДнЕМ catalogue")
	} else if !strings.Contains(err.Error(), "no snapshot for the primary day") {
		t.Fatalf("preview failed for a reason other than catalogue exclusion: %v", err)
	}
}

type previewActivationCase struct {
	regional bool
	wantID   string
	wantPrev string
}

// TestPreviewActivationFallbackAndPreviousDayParity proves task 6.3's two
// remaining selection rules: a regional source_activation row wins over the
// global row (and the global row is used without one), and the immediately
// previous Kyiv day is loaded for the same scope in every message kind.
func TestPreviewActivationFallbackAndPreviousDayParity(t *testing.T) {
	f, ctx := previewFixture(t)
	now := f.pipe.clock.Now()
	today, previous, tomorrow := previewParityLabels(t, now)
	fresh := now.Add(-time.Minute)
	exec := func(query string, args ...any) {
		t.Helper()
		if _, err := f.db.ExecContext(ctx, query, args...); err != nil {
			t.Fatalf("seed: %v", err)
		}
	}
	exec(`INSERT OR REPLACE INTO source_activation(region_id,source_id,activated_at,epoch) VALUES ('','official','2026-12-01T00:00:00Z',1)`)
	exec(`INSERT OR REPLACE INTO source_activation(region_id,source_id,activated_at,epoch) VALUES ('mykolaiv','miyinvertor','2026-12-02T00:00:00Z',2)`)
	exec(`INSERT OR REPLACE INTO source_health(source_id,region_id,operator_id,last_success_at,incompatible) VALUES ('official','mykolaiv','mykolaivoblenergo',?,0)`, formatTime(fresh))
	seedPreviewSnapshotRow(t, f.db, "act-regional", "miyinvertor", "mykolaiv", "mykolaivoblenergo", "1.1", today, "scheduled", fresh)
	seedPreviewSnapshotRow(t, f.db, "act-prev-regional", "miyinvertor", "mykolaiv", "mykolaivoblenergo", "1.1", previous, "scheduled", fresh)
	seedPreviewSnapshotRow(t, f.db, "act-global", "official", "mykolaiv", "mykolaivoblenergo", "1.1", today, "scheduled", fresh)
	seedPreviewSnapshotRow(t, f.db, "act-prev-global", "official", "mykolaiv", "mykolaivoblenergo", "1.1", previous, "scheduled", fresh)
	seedPreviewSnapshotRow(t, f.db, "act-tomorrow-global", "official", "mykolaiv", "mykolaivoblenergo", "1.1", tomorrow, "scheduled", fresh)

	scope := mykolaivScope
	for _, tc := range []previewActivationCase{
		{regional: true, wantID: "act-regional", wantPrev: "act-prev-regional"},
		{regional: false, wantID: "act-global", wantPrev: "act-prev-global"},
	} {
		name := "regional activation wins"
		if !tc.regional {
			name = "global fallback without a regional row"
			exec(`DELETE FROM source_activation WHERE region_id='mykolaiv'`)
		}
		t.Run(name, func(t *testing.T) {
			want, err := f.pipe.loadSnapshots(ctx, scope.Region, scope.Operator, scope.Queue)
			if err != nil {
				t.Fatalf("live loader: %v", err)
			}
			wantIDs := map[string]bool{}
			for _, snap := range want {
				wantIDs[snap.ID] = true
			}
			if !wantIDs[tc.wantID] || !wantIDs[tc.wantPrev] {
				t.Fatalf("live loader missed the selected source or previous day: %+v", want)
			}
			for _, message := range []PreviewMessage{PreviewNow, PreviewDay, PreviewTomorrow, PreviewDigest, PreviewTomorrowPublication} {
				conn, err := f.db.Conn(ctx)
				if err != nil {
					t.Fatal(err)
				}
				data, err := LoadPreviewData(ctx, conn, PreviewRequest{
					Region: scope.Region, Operator: scope.Operator, Queue: scope.Queue,
					Message: message, Now: now, Thresholds: f.pipe.thresholds,
				})
				if closeErr := conn.Close(); closeErr != nil {
					t.Fatal(closeErr)
				}
				if err != nil {
					t.Fatalf("%s: preview: %v", message, err)
				}
				if !reflect.DeepEqual(data.Snapshots, want) {
					t.Fatalf("%s snapshots = %+v, want live %+v", message, data.Snapshots, want)
				}
				gotIDs := map[string]bool{}
				for _, snap := range data.Snapshots {
					gotIDs[snap.ID] = true
				}
				if !gotIDs[tc.wantID] || !gotIDs[tc.wantPrev] {
					t.Fatalf("%s: selected source or previous Kyiv day missing: %+v", message, gotIDs)
				}
			}
		})
	}
}
