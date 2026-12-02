package store

import (
	"context"
	"database/sql"
	"path/filepath"
	"testing"
	"time"

	"energy-mk/internal/schedule/model"
)

func openEmergencyDB(t *testing.T) (*sql.DB, context.Context) {
	t.Helper()
	ctx := context.Background()
	db, err := Open(ctx, filepath.Join(t.TempDir(), "emergency.db"))
	if err != nil {
		t.Fatalf("open database: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return db, ctx
}

func emergencyObservation(at time.Time, gav, sgav EmergencyCatalogue) EmergencyEvidence {
	return EmergencyEvidence{
		Source:     model.SourceID("offenergy"),
		Region:     model.RegionID("mykolaiv"),
		Operator:   model.OperatorID("mykolaivoblenergo"),
		GAV:        gav,
		SGAV:       sgav,
		ObservedAt: at,
	}
}

func TestRecordEmergencyEvidenceTransitionsAndNewEpisode(t *testing.T) {
	db, ctx := openEmergencyDB(t)
	t0 := time.Date(2026, 11, 30, 8, 0, 0, 0, time.UTC)
	active := EmergencyCatalogue{State: EmergencyActive, Digest: "gav-active"}
	clear := EmergencyCatalogue{State: EmergencyClear, Digest: "gav-clear"}

	episode, err := RecordEmergencyEvidence(ctx, db,
		emergencyObservation(t0, active, EmergencyCatalogue{State: EmergencyClear, Digest: "sgav-clear"}))
	if err != nil {
		t.Fatalf("record active: %v", err)
	}
	if episode.State != EmergencyActive || !episode.NewEpisode || episode.EpisodeID == "" {
		t.Fatalf("active episode = %+v, want new active episode", episode)
	}
	firstEpisode := episode.EpisodeID
	if !episode.ActiveSince.Equal(t0) {
		t.Errorf("active since = %s, want %s", episode.ActiveSince, t0)
	}

	unknown := emergencyObservation(t0.Add(5*time.Minute),
		EmergencyCatalogue{State: EmergencyUnknown, Digest: "gav-missing"},
		EmergencyCatalogue{State: EmergencyUnknown, Digest: "sgav-missing"})
	retained, err := RecordEmergencyEvidence(ctx, db, unknown)
	if err != nil {
		t.Fatalf("record unknown: %v", err)
	}
	if retained.State != EmergencyActive || retained.EpisodeID != firstEpisode || retained.NewEpisode {
		t.Fatalf("after unknown = %+v, want retained active episode %q", retained, firstEpisode)
	}

	oneClear := emergencyObservation(t0.Add(10*time.Minute),
		clear, EmergencyCatalogue{State: EmergencyUnknown, Digest: "sgav-missing"})
	retained, err = RecordEmergencyEvidence(ctx, db, oneClear)
	if err != nil {
		t.Fatalf("record partial clear: %v", err)
	}
	if retained.State != EmergencyActive || retained.EpisodeID != firstEpisode {
		t.Fatalf("after one clear = %+v, want retained active episode %q", retained, firstEpisode)
	}

	cleared, err := RecordEmergencyEvidence(ctx, db,
		emergencyObservation(t0.Add(15*time.Minute), clear, EmergencyCatalogue{State: EmergencyClear, Digest: "sgav-clear"}))
	if err != nil {
		t.Fatalf("record clear: %v", err)
	}
	if cleared.State != EmergencyClear || cleared.EpisodeID != "" {
		t.Fatalf("after clear = %+v, want clear without episode", cleared)
	}
	if !cleared.ClearedAt.Equal(t0.Add(15 * time.Minute)) {
		t.Errorf("cleared at = %s, want %s", cleared.ClearedAt, t0.Add(15*time.Minute))
	}

	renewed, err := RecordEmergencyEvidence(ctx, db,
		emergencyObservation(t0.Add(20*time.Minute), active, EmergencyCatalogue{State: EmergencyClear, Digest: "sgav-clear"}))
	if err != nil {
		t.Fatalf("record renewed active: %v", err)
	}
	if renewed.State != EmergencyActive || !renewed.NewEpisode || renewed.EpisodeID == "" {
		t.Fatalf("renewed episode = %+v, want a new active episode", renewed)
	}
	if renewed.EpisodeID == firstEpisode {
		t.Fatal("new episode reuses the verified-clear episode identity")
	}
}

func TestRecordEmergencyEvidenceRepeatedObservationIsIdempotent(t *testing.T) {
	db, ctx := openEmergencyDB(t)
	at := time.Date(2026, 11, 30, 9, 0, 0, 0, time.UTC)
	observation := emergencyObservation(at,
		EmergencyCatalogue{State: EmergencyActive, Digest: "gav-active"},
		EmergencyCatalogue{State: EmergencyClear, Digest: "sgav-clear"})

	first, err := RecordEmergencyEvidence(ctx, db, observation)
	if err != nil {
		t.Fatalf("record first: %v", err)
	}
	second, err := RecordEmergencyEvidence(ctx, db, observation)
	if err != nil {
		t.Fatalf("record repeated: %v", err)
	}
	if second.EpisodeID != first.EpisodeID || second.NewEpisode {
		t.Fatalf("repeated poll = %+v, want stable episode %q", second, first.EpisodeID)
	}

	var versions int
	if err := db.QueryRowContext(ctx, `SELECT count(*) FROM emergency_evidence`).Scan(&versions); err != nil {
		t.Fatal(err)
	}
	if versions != 1 {
		t.Fatalf("evidence versions = %d, want 1 for an unchanged observation", versions)
	}
	var episodes int
	if err := db.QueryRowContext(ctx, `SELECT count(*) FROM emergency_episodes`).Scan(&episodes); err != nil {
		t.Fatal(err)
	}
	if episodes != 1 {
		t.Fatalf("episode rows = %d, want 1", episodes)
	}
}

func TestRecordEmergencyEvidenceUnknownWithoutActiveStaysUnknown(t *testing.T) {
	db, ctx := openEmergencyDB(t)
	unknown := emergencyObservation(time.Date(2026, 11, 30, 10, 0, 0, 0, time.UTC),
		EmergencyCatalogue{State: EmergencyUnknown, Digest: "gav-missing"},
		EmergencyCatalogue{State: EmergencyUnknown, Digest: "sgav-missing"})

	episode, err := RecordEmergencyEvidence(ctx, db, unknown)
	if err != nil {
		t.Fatalf("record unknown: %v", err)
	}
	if episode.State != EmergencyUnknown || episode.EpisodeID != "" || episode.NewEpisode {
		t.Fatalf("unknown episode = %+v, want unknown without episode", episode)
	}
}

func TestRecordEmergencyEvidenceRejectsIncompleteEvidence(t *testing.T) {
	db, ctx := openEmergencyDB(t)
	valid := emergencyObservation(time.Date(2026, 11, 30, 11, 0, 0, 0, time.UTC),
		EmergencyCatalogue{State: EmergencyActive, Digest: "gav-active"},
		EmergencyCatalogue{State: EmergencyClear, Digest: "sgav-clear"})

	cases := map[string]func(*EmergencyEvidence){
		"missing source":      func(e *EmergencyEvidence) { e.Source = "" },
		"missing region":      func(e *EmergencyEvidence) { e.Region = "" },
		"missing operator":    func(e *EmergencyEvidence) { e.Operator = "" },
		"missing observed at": func(e *EmergencyEvidence) { e.ObservedAt = time.Time{} },
		"invalid gav state":   func(e *EmergencyEvidence) { e.GAV.State = "broken" },
		"missing sgav digest": func(e *EmergencyEvidence) { e.SGAV.Digest = "" },
	}
	for name, mutate := range cases {
		t.Run(name, func(t *testing.T) {
			evidence := valid
			mutate(&evidence)
			if _, err := RecordEmergencyEvidence(ctx, db, evidence); err == nil {
				t.Fatal("recorded incomplete evidence without an error")
			}
		})
	}
}
