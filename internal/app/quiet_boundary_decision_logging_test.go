package app

import (
	"context"
	"fmt"
	"log/slog"
	"strings"
	"testing"
	"time"

	"energy-mk/internal/alert"
	"energy-mk/internal/store"
)

// newQuietSuppressionLoggingFixture reaches a genuine pre-intent suppression
// opportunity with only the supplied process logger active.
func newQuietSuppressionLoggingFixture(t *testing.T, logger *slog.Logger) (*pipelineFixture, alert.BoundaryView, string, int64) {
	t.Helper()
	f := newPipelineFixture(t)
	ctx := context.Background()
	if err := f.pipe.PollRound(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := f.db.ExecContext(ctx, `UPDATE profiles SET dnd_start='07:25', dnd_end='08:25' WHERE id='profile-4242'`); err != nil {
		t.Fatal(err)
	}
	if _, err := f.db.ExecContext(ctx, `UPDATE snapshots SET publication_state='unpublished' WHERE source_id='miyinvertor' AND region_id='mykolaiv'`); err != nil {
		t.Fatal(err)
	}
	profiles, err := (&alertProfiles{db: f.db}).ActiveProfiles(ctx)
	if err != nil || len(profiles) != 1 {
		t.Fatalf("profiles=%v err=%v", profiles, err)
	}
	// The pre-window occurrence starts at the configured quiet start
	// (07:25 Kyiv = 05:25Z) and its publication target is tomorrow.
	start := f.now.Now().Add(5 * time.Minute)
	view := alert.BoundaryView{
		Profile: profiles[0], Start: start, End: start.Add(time.Hour),
		DateLabel: "2026-11-24", Pre: true,
	}
	sourceID, epoch, err := boundaryActivation(ctx, f.db, view.Profile.ID)
	if err != nil {
		t.Fatal(err)
	}
	f.pipe.logger = logger
	return f, view, sourceID, epoch
}

func TestQuietSuppressionEmitsOneDecisionAfterCommit(t *testing.T) {
	logger, buf := captureAppOperational(t)
	f, view, sourceID, epoch := newQuietSuppressionLoggingFixture(t, logger)
	group := "quiet|profile-4242|pre|boundary|2026-11-23"
	decidedAt := f.now.Now().UTC().Format(time.RFC3339Nano)

	if err := recordQuietSuppression(context.Background(), f.pipe, view, group, sourceID, epoch); err != nil {
		t.Fatal(err)
	}

	var id, reason string
	if err := f.db.QueryRow(`SELECT id,reason_code FROM notification_suppressions WHERE profile_id='profile-4242'`).Scan(&id, &reason); err != nil {
		t.Fatalf("read committed suppression: %v", err)
	}
	records := recordsForMessage(t, buf, "notification decision committed")
	if len(records) != 1 {
		t.Fatalf("decision records = %v, want one", records)
	}
	record := records[0]
	if record["delivery_id"] != store.NotificationDeliveryCorrelation(id) {
		t.Fatalf("correlation = %v, want projection of committed suppression ID", record["delivery_id"])
	}
	if record["reason_code"] != "snapshot_unpublished" || record["description_version"] != float64(1) {
		t.Fatalf("bounded decision fields = %v", record)
	}
	if record["decided_at"] != decidedAt {
		t.Fatalf("decided_at = %v, want %v", record["decided_at"], decidedAt)
	}
	if record["source"] != sourceID || record["region"] != string(view.Profile.Region) ||
		record["operator"] != string(view.Profile.Operator) || record["queue"] != string(view.Profile.Queue) {
		t.Fatalf("scope fields = %v", record)
	}
	for _, forbidden := range []string{id, group, view.Profile.ID, fmt.Sprint(view.Profile.ChatID)} {
		if strings.Contains(buf.String(), forbidden) {
			t.Fatalf("private value leaked into decision log: %q", forbidden)
		}
	}
}
