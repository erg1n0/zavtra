package app

import (
	"context"
	"testing"
	"time"

	"energy-mk/internal/alert"
	"energy-mk/internal/clock"
	"energy-mk/internal/config"
	"energy-mk/internal/source/offenergy"
)

func TestEmergencyEvidenceSourceFailsClosed(t *testing.T) {
	cfg := pipelineConfig(t)
	db := openTestDB(t, cfg)
	ctx := context.Background()
	now := clock.NewFakeClock(time.Date(2026, 11, 30, 9, 0, 0, 0, time.UTC))
	source := newEmergencyEvidenceSource(db, now, 15*time.Minute)

	expect := func(state alert.EmergencyState, episode string) {
		t.Helper()
		evidence, err := source.forScope(ctx, alert.MykolaivRegion)
		if err != nil {
			t.Fatalf("evidence: %v", err)
		}
		if evidence.State != state || evidence.EpisodeID != episode {
			t.Fatalf("evidence = %+v, want %s/%q", evidence, state, episode)
		}
	}
	write := func(state, episode, updated string) {
		t.Helper()
		if _, err := db.ExecContext(ctx, `DELETE FROM emergency_evidence WHERE source_id=? AND region_id=? AND operator_id=?`,
			string(offenergy.SourceID), "mykolaiv", string(offenergy.Operator)); err != nil {
			t.Fatalf("clear evidence: %v", err)
		}
		if _, err := db.ExecContext(ctx, `
INSERT INTO emergency_evidence(source_id,region_id,operator_id,state,gav_state,sgav_state,gav_digest,sgav_digest,evidence_digest,observed_at,first_observed_at,recorded_at)
VALUES (?,?,?,?,?,?,?,?,?,?,?,?)`,
			string(offenergy.SourceID), "mykolaiv", string(offenergy.Operator), state, state, state,
			"gav", "sgav", state+"-"+updated, updated, updated, updated); err != nil {
			t.Fatalf("write evidence: %v", err)
		}
		if _, err := db.ExecContext(ctx, `
INSERT INTO emergency_episodes(source_id,region_id,operator_id,state,episode_id,evidence_digest,updated_at)
VALUES (?,?,?,?,?,?,?)
ON CONFLICT(source_id,region_id,operator_id) DO UPDATE SET
 state=excluded.state, episode_id=excluded.episode_id, evidence_digest=excluded.evidence_digest, updated_at=excluded.updated_at`,
			string(offenergy.SourceID), "mykolaiv", string(offenergy.Operator), state, episode, state+"-"+updated,
			updated); err != nil {
			t.Fatalf("write episode: %v", err)
		}
		if _, err := db.ExecContext(ctx, `
INSERT INTO snapshot_observations(source_id,region_id,operator_id,queue_key,date_label,digest,first_observed_at,last_observed_at)
VALUES (?,?,?,?,?,?,?,?), (?,?,?,?,?,?,?,?)
ON CONFLICT(source_id,region_id,operator_id,queue_key,date_label,digest) DO UPDATE SET
 last_observed_at=excluded.last_observed_at`,
			string(offenergy.SourceID), "mykolaiv", string(offenergy.Operator), "gav", "primary", "gav", updated, updated,
			string(offenergy.SourceID), "mykolaiv", string(offenergy.Operator), "sgav", "primary", "sgav", updated, updated); err != nil {
			t.Fatalf("write catalogue observations: %v", err)
		}
	}

	expect(alert.EmergencyUnknown, "")

	fresh := formatTime(now.Now())
	write("active", "episode-1", fresh)
	expect(alert.EmergencyActive, "episode-1")

	write("active", "", fresh)
	expect(alert.EmergencyUnknown, "")

	write("clear", "", fresh)
	expect(alert.EmergencyClear, "")

	write("unknown", "", fresh)
	expect(alert.EmergencyUnknown, "")

	// A stale active row is retained until a verified clear.
	write("active", "episode-2", formatTime(now.Now().Add(-16*time.Minute)))
	expect(alert.EmergencyActive, "episode-2")

	write("clear", "", formatTime(now.Now().Add(-16*time.Minute)))
	expect(alert.EmergencyUnknown, "")

	// The same persisted row never supplies evidence for another region.
	evidence, err := source.forScope(ctx, "dnipro")
	if err != nil {
		t.Fatalf("dnipro evidence: %v", err)
	}
	if evidence.State != alert.EmergencyUnknown {
		t.Fatalf("dnipro evidence = %+v, want unknown", evidence)
	}
}

// TestEmergencyEvidenceSourceDBErrorFailsClosed proves a read failure can never
// be reported as a verified clear, even when a fresh clear episode is durable.
func TestEmergencyEvidenceSourceDBErrorFailsClosed(t *testing.T) {
	cfg := pipelineConfig(t)
	db := openTestDB(t, cfg)
	ctx := context.Background()
	now := clock.NewFakeClock(time.Date(2026, 12, 3, 9, 0, 0, 0, time.UTC))
	seedDayBoundaryClearEmergency(t, db, now.Now())
	source := newEmergencyEvidenceSource(db, now, 15*time.Minute)

	evidence, err := source.forScope(ctx, alert.MykolaivRegion)
	if err != nil {
		t.Fatalf("seeded clear precondition: %v", err)
	}
	if evidence.State != alert.EmergencyClear {
		t.Fatalf("seeded evidence state = %q, want clear", evidence.State)
	}

	if err := db.Close(); err != nil {
		t.Fatalf("close database: %v", err)
	}
	evidence, err = source.forScope(ctx, alert.MykolaivRegion)
	if err == nil {
		t.Fatal("forScope on a closed database returned no error")
	}
	if evidence.State == alert.EmergencyClear {
		t.Fatalf("failed read returned clear evidence: %+v", evidence)
	}
}

// TestScheduleValiditySuppressesMykolaivUnderEmergency pins the delivery-time
// gate: a persisted schedule intent is unusable while evidence is active or
// unresolved, with no fallback or current-state replay.
func TestScheduleValiditySuppressesMykolaivUnderEmergency(t *testing.T) {
	cfg := config.Config{
		DBPath:           t.TempDir() + "/gate.db",
		TelegramBotToken: "123:gate-token",
		ScheduleSource:   config.ScheduleSourceMiyinvertor,
		FetchRecency:     15 * time.Minute,
	}
	db := openTestDB(t, cfg)
	now := clock.NewFakeClock(time.Date(2026, 11, 30, 9, 0, 0, 0, time.UTC))
	pipe, err := NewPipeline(context.Background(), PipelineDeps{Config: cfg, DB: db, Clock: now})
	if err != nil {
		t.Fatalf("build pipeline: %v", err)
	}
	stamp := formatTime(now.Now())
	ctx := context.Background()
	if _, err := db.ExecContext(ctx,
		`INSERT INTO users(id,chat_id,display_name,created_at,updated_at) VALUES (4242,777000,'Emergency',?,?)`,
		stamp, stamp); err != nil {
		t.Fatalf("seed user: %v", err)
	}
	if _, err := db.ExecContext(ctx,
		`INSERT INTO profiles(id,user_id,region_id,operator_id,queue_key,created_at,updated_at)
VALUES ('profile-em','4242','mykolaiv','mykolaivoblenergo','1.1',?,?)`, stamp, stamp); err != nil {
		t.Fatalf("seed profile: %v", err)
	}
	write := func(state, episode string) {
		t.Helper()
		if _, err := db.ExecContext(ctx, `DELETE FROM emergency_evidence WHERE source_id=? AND region_id=? AND operator_id=?`,
			string(offenergy.SourceID), "mykolaiv", string(offenergy.Operator)); err != nil {
			t.Fatalf("clear evidence: %v", err)
		}
		if _, err := db.ExecContext(ctx, `
INSERT INTO emergency_evidence(source_id,region_id,operator_id,state,gav_state,sgav_state,gav_digest,sgav_digest,evidence_digest,observed_at,first_observed_at,recorded_at)
VALUES (?,?,?,?,?,?,?,?,?,?,?,?)`,
			string(offenergy.SourceID), "mykolaiv", string(offenergy.Operator), state, state, state,
			"gav", "sgav", state+"-"+stamp, stamp, stamp, stamp); err != nil {
			t.Fatalf("write evidence: %v", err)
		}
		if _, err := db.ExecContext(ctx, `
INSERT INTO emergency_episodes(source_id,region_id,operator_id,state,episode_id,evidence_digest,updated_at)
VALUES (?,?,?,?,?,?,?)
ON CONFLICT(source_id,region_id,operator_id) DO UPDATE SET
 state=excluded.state, episode_id=excluded.episode_id, evidence_digest=excluded.evidence_digest, updated_at=excluded.updated_at`,
			string(offenergy.SourceID), "mykolaiv", string(offenergy.Operator), state, episode, state+"-"+stamp, stamp); err != nil {
			t.Fatalf("write episode: %v", err)
		}
	}
	validity := &scheduleValidity{pipeline: pipe}

	for _, state := range []string{"active", "unknown"} {
		write(state, "episode-1")
		usable, err := validity.ScheduleUsable(ctx, "profile-em")
		if err != nil {
			t.Fatalf("%s ScheduleUsable: %v", state, err)
		}
		if usable {
			t.Fatalf("%s evidence left the Mykolaiv queue usable", state)
		}
	}
}

func TestEmergencyClearExpiresByCatalogueLastObservation(t *testing.T) {
	cfg := pipelineConfig(t)
	db := openTestDB(t, cfg)
	ctx := context.Background()
	now := clock.NewFakeClock(time.Date(2026, 11, 30, 9, 0, 0, 0, time.UTC))
	source := newEmergencyEvidenceSource(db, now, 15*time.Minute)

	writeEpisode := func(updated time.Time) {
		t.Helper()
		if _, err := db.ExecContext(ctx, `
INSERT OR REPLACE INTO emergency_episodes(source_id,region_id,operator_id,state,episode_id,evidence_digest,version,updated_at)
VALUES ('official','mykolaiv','mykolaivoblenergo','clear','','clear',1,?)`, formatTime(updated)); err != nil {
			t.Fatalf("write episode: %v", err)
		}
	}
	if _, err := db.ExecContext(ctx, `
INSERT OR REPLACE INTO emergency_evidence(source_id,region_id,operator_id,state,gav_state,sgav_state,gav_digest,sgav_digest,evidence_digest,observed_at,first_observed_at,recorded_at)
VALUES ('official','mykolaiv','mykolaivoblenergo','clear','clear','clear','gav','sgav','clear',?,?,?)`,
		formatTime(now.Now()), formatTime(now.Now().Add(-25*time.Hour)), formatTime(now.Now())); err != nil {
		t.Fatalf("write evidence: %v", err)
	}
	observe := func(gav, sgav time.Time) {
		t.Helper()
		if _, err := db.ExecContext(ctx, `
INSERT OR REPLACE INTO snapshot_observations(source_id,region_id,operator_id,queue_key,date_label,digest,first_observed_at,last_observed_at)
VALUES ('official','mykolaiv','mykolaivoblenergo','gav','primary','gav',?,?),
       ('official','mykolaiv','mykolaivoblenergo','sgav','primary','sgav',?,?)`,
			formatTime(gav.Add(-24*time.Hour)), formatTime(gav),
			formatTime(sgav.Add(-24*time.Hour)), formatTime(sgav)); err != nil {
			t.Fatalf("write catalogue observations: %v", err)
		}
	}
	expect := func(want alert.EmergencyState, label string) {
		t.Helper()
		evidence, err := source.forScope(ctx, alert.MykolaivRegion)
		if err != nil {
			t.Fatalf("%s: %v", label, err)
		}
		if evidence.State != want {
			t.Fatalf("%s state = %q, want %q", label, evidence.State, want)
		}
	}

	// An old first observation does not matter when the last successful fetch
	// of each unchanged digest is recent; the episode's own UpdatedAt age no
	// longer expires a verified clear.
	writeEpisode(now.Now().Add(-25 * time.Hour))
	observe(now.Now().Add(-time.Minute), now.Now().Add(-time.Minute))
	expect(alert.EmergencyClear, "old first observation with recent last")

	observe(now.Now().Add(-16*time.Minute), now.Now())
	expect(alert.EmergencyUnknown, "stale gav")

	observe(now.Now(), now.Now().Add(-16*time.Minute))
	expect(alert.EmergencyUnknown, "stale sgav")

	observe(now.Now(), now.Now())
	expect(alert.EmergencyClear, "both current")

	if _, err := db.ExecContext(ctx, `DELETE FROM snapshot_observations WHERE queue_key='sgav'`); err != nil {
		t.Fatalf("delete sgav observation: %v", err)
	}
	expect(alert.EmergencyUnknown, "missing sgav observation")

	observe(now.Now(), now.Now())
	if _, err := db.ExecContext(ctx, `UPDATE snapshot_observations SET last_observed_at=? WHERE queue_key='sgav'`, formatTime(now.Now().Add(time.Minute))); err != nil {
		t.Fatalf("future sgav observation: %v", err)
	}
	expect(alert.EmergencyUnknown, "future sgav observation")

	if _, err := db.ExecContext(ctx, `UPDATE snapshot_observations SET last_observed_at=NULL WHERE queue_key='sgav'`); err != nil {
		t.Fatalf("null sgav observation: %v", err)
	}
	expect(alert.EmergencyUnknown, "null sgav observation")
}
