package store

import (
	"database/sql"
	"fmt"
	"testing"
	"time"
)

func catalogueTestInput() ([]CatalogueObservation, EmergencyEvidence) {
	at := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	clear := EmergencyCatalogue{State: EmergencyClear, Digest: "clear"}
	e := emergencyObservation(at, clear, clear)
	observations := make([]CatalogueObservation, 2)
	for i, kind := range []string{"GAV", "SGAV"} {
		observations[i] = CatalogueObservation{Source: e.Source, Region: e.Region, Operator: e.Operator, Role: "primary", Kind: kind, Digest: "clear", ObservedAt: at}
	}
	return observations, e
}

func TestCatalogueEvidenceNullAndMissingRecency(t *testing.T) {
	db, ctx := openEmergencyDB(t)
	observations, e := catalogueTestInput()
	var last sql.NullString
	query := `SELECT last_observed_at FROM snapshot_observations WHERE queue_key='GAV'`
	if err := db.QueryRowContext(ctx, query).Scan(&last); err != sql.ErrNoRows {
		t.Fatalf("missing: %v", err)
	}
	if _, err := RecordCatalogueEvidence(ctx, db, observations, e); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, `UPDATE snapshot_observations SET last_observed_at=NULL`); err != nil {
		t.Fatal(err)
	}
	if err := db.QueryRowContext(ctx, query).Scan(&last); err != nil || last.Valid {
		t.Fatalf("null = %+v, %v", last, err)
	}
	observations[0].ObservedAt = e.ObservedAt.Add(time.Hour)
	if _, err := RecordCatalogueEvidence(ctx, db, observations, e); err != nil {
		t.Fatal(err)
	}
	if err := db.QueryRowContext(ctx, query).Scan(&last); err != nil || !last.Valid || last.String != formatEmergencyTime(observations[0].ObservedAt) {
		t.Fatalf("filled = %+v, %v", last, err)
	}
}

func TestCatalogueEvidenceTransitions(t *testing.T) {
	db, ctx := openEmergencyDB(t)
	observations, e := catalogueTestInput()
	cases := []struct {
		gav, sgav, want  EmergencyState
		withObservations bool
	}{
		{EmergencyClear, EmergencyUnknown, EmergencyUnknown, false},
		{EmergencyActive, EmergencyUnknown, EmergencyActive, true},
		{EmergencyUnknown, EmergencyClear, EmergencyActive, false},
		{EmergencyClear, EmergencyClear, EmergencyClear, true},
		{EmergencyClear, EmergencyUnknown, EmergencyUnknown, true},
		{EmergencyClear, EmergencyClear, EmergencyClear, false},
	}
	for i, tc := range cases {
		e.GAV = EmergencyCatalogue{State: tc.gav, Digest: fmt.Sprint("gav", i)}
		e.SGAV = EmergencyCatalogue{State: tc.sgav, Digest: fmt.Sprint("sgav", i)}
		e.ObservedAt = e.ObservedAt.Add(time.Minute)
		var input []CatalogueObservation
		if tc.withObservations {
			input = observations
		}
		got, err := RecordCatalogueEvidence(ctx, db, input, e)
		if err != nil || got.State != tc.want {
			t.Fatalf("step %d: %+v, %v", i, got, err)
		}
	}
}

func TestCatalogueEvidenceRollbackEveryWrite(t *testing.T) {
	injections := map[string]string{
		"first catalogue":  `CREATE TRIGGER fail_write BEFORE INSERT ON snapshot_observations WHEN NEW.queue_key='GAV' BEGIN SELECT RAISE(ABORT,'injected'); END`,
		"second catalogue": `CREATE TRIGGER fail_write BEFORE INSERT ON snapshot_observations WHEN NEW.queue_key='SGAV' BEGIN SELECT RAISE(ABORT,'injected'); END`,
		"evidence":         `CREATE TRIGGER fail_write BEFORE INSERT ON emergency_evidence BEGIN SELECT RAISE(ABORT,'injected'); END`,
		"episode":          `CREATE TRIGGER fail_write BEFORE INSERT ON emergency_episodes BEGIN SELECT RAISE(ABORT,'injected'); END`,
		"commit":           `CREATE TABLE failure_parent(id INTEGER PRIMARY KEY); CREATE TABLE failure_child(id INTEGER REFERENCES failure_parent(id) DEFERRABLE INITIALLY DEFERRED); CREATE TRIGGER fail_write AFTER UPDATE ON emergency_episodes BEGIN INSERT INTO failure_child VALUES(1); END`,
	}
	for name, injection := range injections {
		t.Run(name, func(t *testing.T) {
			db, ctx := openEmergencyDB(t)
			observations, e := catalogueTestInput()
			prior, err := RecordCatalogueEvidence(ctx, db, observations, e)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := db.ExecContext(ctx, injection); err != nil {
				t.Fatal(err)
			}
			for i := range observations {
				observations[i].ObservedAt = observations[i].ObservedAt.Add(time.Hour)
			}
			e.GAV = EmergencyCatalogue{State: EmergencyActive, Digest: "active"}
			if _, err := RecordCatalogueEvidence(ctx, db, observations, e); err == nil {
				t.Fatal("expected injected failure")
			}
			var count int
			if err := db.QueryRowContext(ctx, `SELECT count(*) FROM snapshot_observations WHERE last_observed_at=?`, formatEmergencyTime(e.ObservedAt)).Scan(&count); err != nil || count != 2 {
				t.Fatalf("catalogue rollback count=%d, %v", count, err)
			}
			if err := db.QueryRowContext(ctx, `SELECT count(*) FROM emergency_evidence`).Scan(&count); err != nil || count != 1 {
				t.Fatalf("evidence rollback count=%d, %v", count, err)
			}
			got, found, err := LoadEmergencyEpisode(ctx, db, e.Source, e.Region, e.Operator)
			if err != nil || !found || got.Version != prior.Version || got.State != prior.State {
				t.Fatalf("episode rollback=%+v, %v", got, err)
			}
		})
	}
}

func TestCatalogueEvidenceRejectsIncompleteObservation(t *testing.T) {
	for _, field := range []string{"source", "role", "region", "operator", "kind", "digest", "time"} {
		t.Run(field, func(t *testing.T) {
			db, ctx := openEmergencyDB(t)
			observations, e := catalogueTestInput()
			o := &observations[1]
			switch field {
			case "source":
				o.Source = ""
			case "role":
				o.Role = ""
			case "region":
				o.Region = ""
			case "operator":
				o.Operator = ""
			case "kind":
				o.Kind = ""
			case "digest":
				o.Digest = ""
			case "time":
				o.ObservedAt = time.Time{}
			}
			if _, err := RecordCatalogueEvidence(ctx, db, observations, e); err == nil {
				t.Fatal("expected validation error")
			}
			var count int
			if err := db.QueryRowContext(ctx, `SELECT count(*) FROM snapshot_observations`).Scan(&count); err != nil || count != 0 {
				t.Fatalf("partial write: %d, %v", count, err)
			}
		})
	}
}
