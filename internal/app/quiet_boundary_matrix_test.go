package app

import (
	"context"
	"encoding/hex"
	"testing"
	"time"

	"energy-mk/internal/alert"
)

func quietSuppressionCandidate(t *testing.T) (*pipelineFixture, alert.BoundaryView, string, int64) {
	t.Helper()
	f := newPipelineFixture(t)
	ctx := context.Background()
	if err := f.pipe.PollRound(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := f.db.Exec(`UPDATE profiles SET dnd_start='07:25',dnd_end='08:25' WHERE id='profile-4242'`); err != nil {
		t.Fatal(err)
	}
	profiles, err := (&alertProfiles{db: f.db}).ActiveProfiles(ctx)
	if err != nil || len(profiles) != 1 {
		t.Fatalf("profiles=%v err=%v", profiles, err)
	}
	start := time.Date(2026, 11, 23, 5, 25, 0, 0, time.UTC)
	view := alert.BoundaryView{Profile: profiles[0], Start: start, End: start.Add(time.Hour), DateLabel: "2026-11-24", Pre: true, Tomorrow: true}
	source, epoch, err := boundaryActivation(ctx, f.db, view.Profile.ID)
	if err != nil {
		t.Fatal(err)
	}
	return f, view, source, epoch
}

func TestQuietSuppressionCauseMatrix(t *testing.T) {
	cases := []struct {
		name, reason, sql string
		args              []any
		source            string
		epoch             int64
		moveNow           bool
	}{
		{name: "missing snapshot", reason: "snapshot_absent", sql: `DELETE FROM snapshots WHERE source_id='miyinvertor' AND region_id='mykolaiv'`},
		{name: "stale snapshot", reason: "snapshot_stale", sql: `UPDATE source_health SET last_success_at='2020-01-01T00:00:00Z',consecutive_failures=5 WHERE source_id='miyinvertor' AND region_id='mykolaiv'`},
		{name: "unpublished", reason: "snapshot_unpublished", sql: `UPDATE snapshots SET publication_state='unpublished' WHERE source_id='miyinvertor' AND region_id='mykolaiv'`},
		{name: "unknown", reason: "snapshot_unknown", sql: `UPDATE snapshots SET publication_state='unknown' WHERE source_id='miyinvertor' AND region_id='mykolaiv'`},
		{name: "wrong date", reason: "wrong_target_date"},
		{name: "quiet window", reason: "quiet_hours", sql: `UPDATE profiles SET dnd_start='07:20',dnd_end='08:20' WHERE id='profile-4242'`},
		{name: "pause", reason: "manual_pause", sql: `UPDATE profiles SET paused_until='2026-11-23T06:00:00Z' WHERE id='profile-4242'`},
		{name: "unusable source", reason: "source_unusable", sql: `UPDATE snapshots SET unavailable_reason='source_unavailable' WHERE source_id='miyinvertor' AND region_id='mykolaiv'`},
		{name: "timing invalid", reason: "boundary_timing_invalid", sql: `UPDATE profiles SET dnd_start='07:30',dnd_end='08:30' WHERE id='profile-4242'`},
		{name: "notifications disabled", reason: "notifications_disabled", sql: `UPDATE profiles SET notifications_enabled=0 WHERE id='profile-4242'`},
		{name: "scope changed", reason: "scope_changed", sql: `UPDATE profiles SET queue_key='2.1' WHERE id='profile-4242'`},
		{name: "source epoch", reason: "source_epoch_changed", sql: `UPDATE source_activation SET epoch=epoch+1`},
		{name: "expired", reason: "boundary_expired_during_pacing", moveNow: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f, view, source, epoch := quietSuppressionCandidate(t)
			if tc.sql != "" {
				if _, err := f.db.Exec(tc.sql, tc.args...); err != nil {
					t.Fatal(err)
				}
			}
			if tc.name == "wrong date" {
				view.DateLabel = "2026-11-23"
			}
			if tc.moveNow {
				f.now.Advance(6 * time.Minute)
			}
			if err := recordQuietSuppression(context.Background(), f.pipe, view, "quiet|profile-4242|pre|boundary|2026-11-23", source, epoch); err != nil {
				t.Fatal(err)
			}
			if got := f.count(`SELECT COUNT(*) FROM notification_suppressions WHERE profile_id='profile-4242' AND reason_code=?`, tc.reason); got != 1 {
				t.Fatalf("rows for %s=%d", tc.reason, got)
			}
		})
	}
}

func TestQuietSuppressionDuplicatePollAndRoutineNoRows(t *testing.T) {
	f, view, source, epoch := quietSuppressionCandidate(t)
	ctx := context.Background()
	if _, err := f.db.Exec(`UPDATE snapshots SET publication_state='unpublished' WHERE source_id='miyinvertor' AND region_id='mykolaiv'`); err != nil {
		t.Fatal(err)
	}
	group := "quiet|profile-4242|pre|boundary|2026-11-23"
	for i := 0; i < 2; i++ {
		if err := recordQuietSuppression(ctx, f.pipe, view, group, source, epoch); err != nil {
			t.Fatal(err)
		}
	}
	if got := f.count(`SELECT COUNT(*) FROM notification_suppressions WHERE profile_id='profile-4242'`); got != 1 {
		t.Fatalf("duplicate polls produced %d rows", got)
	}
	f2, v2, s2, e2 := quietSuppressionCandidate(t)
	if err := recordQuietSuppression(ctx, f2.pipe, v2, "routine", s2, e2); err != nil {
		t.Fatal(err)
	}
	if got := f2.count(`SELECT COUNT(*) FROM notification_suppressions`); got != 0 {
		t.Fatalf("routine call produced %d rows", got)
	}
}

// Guard loss is not a decision: a candidate that is no longer owned, is
// deleted, blocked, inactive, or already has an equivalent frozen intent
// creates no suppression row even though a genuine cause exists.
func TestQuietSuppressionGuardLossCreatesNoRow(t *testing.T) {
	group := "quiet|profile-4242|pre|boundary|2026-11-23"
	cases := []struct {
		name string
		sql  string
	}{
		{name: "deletion requested", sql: `UPDATE users SET deletion_requested=1 WHERE id=4242`},
		{name: "blocked", sql: `UPDATE users SET blocked=1 WHERE id=4242`},
		{name: "inactive profile", sql: `UPDATE profiles SET active=0 WHERE id='profile-4242'`},
		{name: "owner chat changed", sql: `UPDATE users SET chat_id=999999 WHERE id=4242`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f, view, source, epoch := quietSuppressionCandidate(t)
			if _, err := f.db.Exec(`UPDATE snapshots SET publication_state='unpublished' WHERE source_id='miyinvertor' AND region_id='mykolaiv'`); err != nil {
				t.Fatal(err)
			}
			if _, err := f.db.Exec(tc.sql); err != nil {
				t.Fatal(err)
			}
			if err := recordQuietSuppression(context.Background(), f.pipe, view, group, source, epoch); err != nil {
				t.Fatal(err)
			}
			if got := f.count(`SELECT COUNT(*) FROM notification_suppressions WHERE profile_id='profile-4242'`); got != 0 {
				t.Fatalf("guard-loss suppressions = %d, want none", got)
			}
		})
	}
	t.Run("equivalent intent", func(t *testing.T) {
		f, view, source, epoch := quietSuppressionCandidate(t)
		if _, err := f.db.Exec(`UPDATE snapshots SET publication_state='unpublished' WHERE source_id='miyinvertor' AND region_id='mykolaiv'`); err != nil {
			t.Fatal(err)
		}
		prefix := "frozen:" + hex.EncodeToString([]byte(group)) + ":"
		now := f.now.Now().UTC().Format(time.RFC3339)
		if _, err := f.db.Exec(`INSERT INTO intents(id,dedup_key,user_id,profile_id,kind,payload,state,not_before,expires_at,created_at,updated_at)
VALUES('equivalent-intent',?,4242,'profile-4242','quiet_prewindow','{}','pending',?,?,?,?)`, prefix+"part-0", now, now, now, now); err != nil {
			t.Fatal(err)
		}
		if err := recordQuietSuppression(context.Background(), f.pipe, view, group, source, epoch); err != nil {
			t.Fatal(err)
		}
		if got := f.count(`SELECT COUNT(*) FROM notification_suppressions WHERE profile_id='profile-4242'`); got != 0 {
			t.Fatalf("equivalent-intent suppressions = %d, want none", got)
		}
	})
}
