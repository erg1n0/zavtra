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
	source := newEmergencyEvidenceSource(db, now, 15*time.Minute, 24*time.Hour)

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

func TestEmergencyClearExpiresByCatalogueObservationAge(t *testing.T) {
	cfg := pipelineConfig(t)
	db := openTestDB(t, cfg)
	ctx := context.Background()
	now := clock.NewFakeClock(time.Date(2026, 11, 30, 9, 0, 0, 0, time.UTC))
	source := newEmergencyEvidenceSource(db, now, 15*time.Minute, 24*time.Hour)

	write := func(firstObserved time.Time) {
		t.Helper()
		if _, err := db.ExecContext(ctx, `
INSERT OR REPLACE INTO emergency_episodes(source_id,region_id,operator_id,state,episode_id,evidence_digest,version,updated_at)
VALUES ('official','mykolaiv','mykolaivoblenergo','clear','','clear',1,?)`, formatTime(now.Now())); err != nil {
			t.Fatalf("write episode: %v", err)
		}
		if _, err := db.ExecContext(ctx, `
INSERT OR REPLACE INTO emergency_evidence(source_id,region_id,operator_id,state,gav_state,sgav_state,gav_digest,sgav_digest,evidence_digest,observed_at,first_observed_at,recorded_at)
VALUES ('official','mykolaiv','mykolaivoblenergo','clear','clear','clear','clear','clear','clear',?,?,?)`,
			formatTime(firstObserved), formatTime(firstObserved), formatTime(now.Now())); err != nil {
			t.Fatalf("write evidence: %v", err)
		}
	}

	write(now.Now().Add(-25 * time.Hour))
	evidence, err := source.forScope(ctx, alert.MykolaivRegion)
	if err != nil {
		t.Fatalf("expired clear: %v", err)
	}
	if evidence.State != alert.EmergencyUnknown {
		t.Fatalf("expired clear state = %q, want unknown", evidence.State)
	}

	write(now.Now())
	evidence, err = source.forScope(ctx, alert.MykolaivRegion)
	if err != nil {
		t.Fatalf("fresh clear: %v", err)
	}
	if evidence.State != alert.EmergencyClear {
		t.Fatalf("fresh clear state = %q, want clear", evidence.State)
	}

	if _, err := db.ExecContext(ctx, `
INSERT OR REPLACE INTO snapshot_observations(source_id,region_id,operator_id,queue_key,date_label,digest,first_observed_at)
VALUES ('official','mykolaiv','mykolaivoblenergo','gav','primary','clear',?),
       ('official','mykolaiv','mykolaivoblenergo','sgav','primary','clear',?)`,
		formatTime(now.Now().Add(-25*time.Hour)), formatTime(now.Now())); err != nil {
		t.Fatalf("write catalogue observations: %v", err)
	}
	evidence, err = source.forScope(ctx, alert.MykolaivRegion)
	if err != nil {
		t.Fatalf("expired catalogue: %v", err)
	}
	if evidence.State != alert.EmergencyUnknown {
		t.Fatalf("expired catalogue state = %q, want unknown", evidence.State)
	}

	if _, err := db.ExecContext(ctx, `UPDATE snapshot_observations SET first_observed_at=? WHERE queue_key='gav'`, formatTime(now.Now())); err != nil {
		t.Fatalf("refresh catalogue observation: %v", err)
	}
	evidence, err = source.forScope(ctx, alert.MykolaivRegion)
	if err != nil {
		t.Fatalf("fresh catalogues: %v", err)
	}
	if evidence.State != alert.EmergencyClear {
		t.Fatalf("fresh catalogues state = %q, want clear", evidence.State)
	}
}
