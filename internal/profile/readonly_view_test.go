package profile_test

import (
	"context"
	"database/sql"
	"encoding/json"
	"reflect"
	"testing"

	"energy-mk/internal/profile"
	"energy-mk/internal/schedule/model"
	"energy-mk/internal/store"
)

func readonlyDatabasePath(t *testing.T, db *sql.DB) string {
	t.Helper()
	var path string
	if err := db.QueryRow(`SELECT file FROM pragma_database_list WHERE name = 'main'`).Scan(&path); err != nil {
		t.Fatalf("read database path: %v", err)
	}
	return path
}

func newReadOnlyProfileService(t *testing.T, db *sql.DB, opts profile.Options) (*profile.Service, *store.ReadOnlyDB) {
	t.Helper()
	ro, err := store.OpenReadOnly(context.Background(), readonlyDatabasePath(t, db))
	if err != nil {
		t.Fatalf("open read-only database: %v", err)
	}
	t.Cleanup(func() { _ = ro.Close() })
	service, err := profile.New(ro.Conn, opts)
	if err != nil {
		t.Fatalf("new read-only profile service: %v", err)
	}
	return service, ro
}

type readonlyDatabaseState struct {
	Settings map[string]string
	Profiles int
}

func snapshotReadonlyDatabaseState(t *testing.T, db *sql.DB) readonlyDatabaseState {
	t.Helper()
	state := readonlyDatabaseState{Settings: make(map[string]string)}
	rows, err := db.Query(`SELECT key, value FROM settings ORDER BY key`)
	if err != nil {
		t.Fatalf("read settings: %v", err)
	}
	defer rows.Close()
	for rows.Next() {
		var key, value string
		if err := rows.Scan(&key, &value); err != nil {
			t.Fatalf("scan setting: %v", err)
		}
		state.Settings[key] = value
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("iterate settings: %v", err)
	}
	if err := db.QueryRow(`SELECT COUNT(*) FROM profiles`).Scan(&state.Profiles); err != nil {
		t.Fatalf("count profiles: %v", err)
	}
	return state
}

type readonlyHomeDraft struct {
	Region   string `json:"region"`
	Operator string `json:"operator,omitempty"`
}

func writeReadonlyHomeDraft(t *testing.T, db *sql.DB, region, operator string) {
	t.Helper()
	payload, err := json.Marshal(readonlyHomeDraft{Region: region, Operator: operator})
	if err != nil {
		t.Fatalf("encode draft: %v", err)
	}
	_, err = db.Exec(`
INSERT INTO settings (key, value, updated_at) VALUES (?, ?, ?)
ON CONFLICT(key) DO UPDATE SET value = excluded.value, updated_at = excluded.updated_at`,
		"profile_setup:42", string(payload), "2026-11-17T12:00:00Z")
	if err != nil {
		t.Fatalf("write home draft: %v", err)
	}
}

func readonlyStartUser(t *testing.T, service *profile.Service) {
	t.Helper()
	if _, err := service.Start(context.Background(), contact()); err != nil {
		t.Fatalf("start user: %v", err)
	}
}

func TestReadOnlyViewMatchesActiveProfileViewWithoutWrites(t *testing.T) {
	ctx := context.Background()
	opts := profile.Options{Source: "ranok"}
	service, db := newService(t, opts)
	configured(t, service, "1.1")

	want, err := service.View(ctx, 42)
	if err != nil {
		t.Fatalf("view: %v", err)
	}
	before := snapshotReadonlyDatabaseState(t, db)

	readOnlyService, ro := newReadOnlyProfileService(t, db, opts)
	got, writeRequired, err := readOnlyService.ReadOnlyView(ctx, 42)
	if err != nil {
		t.Fatalf("read-only view: %v", err)
	}
	if writeRequired {
		t.Fatal("writeRequired = true for active profile, want false")
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("read-only view differs from view:\ngot  %+v\nwant %+v", got, want)
	}
	if after := snapshotReadonlyDatabaseState(t, db); !reflect.DeepEqual(after, before) {
		t.Fatalf("database changed during read-only view: before=%+v after=%+v", before, after)
	}
	if err := ro.Check(ctx); err != nil {
		t.Fatalf("read-only connection check: %v", err)
	}
}

func TestReadOnlyViewWorkAndFamilyOnlyMemberNeedsNoWrite(t *testing.T) {
	ctx := context.Background()
	opts := profile.Options{Source: "ranok"}
	service, db := newService(t, opts)
	readonlyStartUser(t, service)
	for _, setup := range []struct {
		target profile.Name
		queue  model.QueueKey
	}{
		{profile.Work, "1.1"},
		{profile.Family, "1.2"},
	} {
		if _, err := service.ApplyInteractive(ctx, 42, profile.InteractiveChange{
			Kind: profile.InteractiveRegion, Target: setup.target, Region: "mykolaiv",
		}); err != nil {
			t.Fatalf("stage %s region: %v", setup.target, err)
		}
		if _, err := service.ApplyInteractive(ctx, 42, profile.InteractiveChange{
			Kind: profile.InteractiveQueue, Target: setup.target, Queue: setup.queue,
		}); err != nil {
			t.Fatalf("activate %s queue: %v", setup.target, err)
		}
	}

	before := snapshotReadonlyDatabaseState(t, db)
	readOnlyService, ro := newReadOnlyProfileService(t, db, opts)
	got, writeRequired, err := readOnlyService.ReadOnlyView(ctx, 42)
	if err != nil {
		t.Fatalf("read-only view: %v", err)
	}
	if writeRequired {
		t.Fatal("writeRequired = true for Work/Family-only member, want false")
	}
	if got.Step != profile.StepNew || got.Profile != nil {
		t.Fatalf("step/profile = %q/%v, want %q/nil", got.Step, got.Profile != nil, profile.StepNew)
	}
	if after := snapshotReadonlyDatabaseState(t, db); !reflect.DeepEqual(after, before) {
		t.Fatalf("database changed during read-only view: before=%+v after=%+v", before, after)
	}
	if err := ro.Check(ctx); err != nil {
		t.Fatalf("read-only connection check: %v", err)
	}
}

func TestReadOnlyViewReportsWriteRequiredBranchesWithoutWriting(t *testing.T) {
	ctx := context.Background()
	opts := profile.Options{Source: "ranok"}
	for _, tc := range []struct {
		name          string
		region        string
		operator      string
		seedDraft     bool
		writeRequired bool
		wantStep      profile.Step
		wantDraft     profile.Draft
	}{
		{
			name:          "disabled region clears draft",
			region:        "odesa",
			seedDraft:     true,
			writeRequired: true,
			wantStep:      profile.StepNew,
		},
		{
			name:          "default operator applies operator",
			region:        "mykolaiv",
			seedDraft:     true,
			writeRequired: true,
			wantStep:      profile.StepQueue,
			wantDraft:     profile.Draft{Region: "mykolaiv", Operator: "obl"},
		},
		{
			name:          "stale operator saves cleared operator",
			region:        "dnipro",
			operator:      "gone",
			seedDraft:     true,
			writeRequired: true,
			wantStep:      profile.StepOperator,
			wantDraft:     profile.Draft{Region: "dnipro"},
		},
		{
			name:          "no draft is step new without write",
			writeRequired: false,
			wantStep:      profile.StepNew,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			service, db := newService(t, opts)
			readonlyStartUser(t, service)
			if tc.seedDraft {
				writeReadonlyHomeDraft(t, db, tc.region, tc.operator)
			}
			before := snapshotReadonlyDatabaseState(t, db)

			readOnlyService, ro := newReadOnlyProfileService(t, db, opts)
			got, writeRequired, err := readOnlyService.ReadOnlyView(ctx, 42)
			if err != nil {
				t.Fatalf("read-only view: %v", err)
			}
			if writeRequired != tc.writeRequired {
				t.Fatalf("writeRequired = %v, want %v", writeRequired, tc.writeRequired)
			}
			if got.Step != tc.wantStep {
				t.Fatalf("step = %q, want %q", got.Step, tc.wantStep)
			}
			if got.Draft.Region != tc.wantDraft.Region || got.Draft.Operator != tc.wantDraft.Operator {
				t.Fatalf("draft = %+v, want region=%q operator=%q", got.Draft, tc.wantDraft.Region, tc.wantDraft.Operator)
			}
			if after := snapshotReadonlyDatabaseState(t, db); !reflect.DeepEqual(after, before) {
				t.Fatalf("database changed during read-only view: before=%+v after=%+v", before, after)
			}
			if err := ro.Check(ctx); err != nil {
				t.Fatalf("read-only connection check: %v", err)
			}
		})
	}
}
