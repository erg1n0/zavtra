package app

import (
	"context"
	"testing"
	"time"

	"energy-mk/internal/alert"
	"energy-mk/internal/schedule/model"
)

// TestAlertProfilesFansOutEveryActiveProfileWithSharedSettingsAndSilence pins
// the production profile source that feeds the evaluator: every active profile
// of a member is returned with its own scope and silence state, while the
// member-shared lead, quiet window, and alert-category toggles arrive on each
// profile row. Another member's profile keeps its own values.
func TestAlertProfilesFansOutEveryActiveProfileWithSharedSettingsAndSilence(t *testing.T) {
	ctx := context.Background()
	db := openTestDB(t, pipelineConfig(t))
	exec := func(query string, args ...any) {
		t.Helper()
		if _, err := db.ExecContext(ctx, query, args...); err != nil {
			t.Fatal(err)
		}
	}
	exec(`INSERT INTO regions(id,name) VALUES ('mykolaiv','Миколаїв'),('kyiv','Київ')`)
	exec(`INSERT INTO operators(id,region_id,name) VALUES ('obl','mykolaiv','Обленерго'),('kyivobl','kyiv','Київобленерго')`)
	exec(`INSERT INTO queues(region_id,operator_id,queue_key) VALUES ('mykolaiv','obl','1.1'),('kyiv','kyivobl','2.1')`)
	exec(`INSERT INTO users(id,chat_id,created_at,updated_at) VALUES (1,1001,'now','now'),(2,2002,'now','now')`)
	exec(`INSERT INTO profiles(id,user_id,region_id,operator_id,queue_key,profile_name,
 notifications_enabled,lead_minutes,alert_prewarning,alert_start,alert_change,alert_cancel,
 alert_restoration,alert_tomorrow_publication,alert_tomorrow_revision,dnd_start,dnd_end,
 emergency_bypass,created_at,updated_at)
VALUES
 ('p-home',1,'mykolaiv','obl','1.1','home',1,5,1,1,0,1,1,1,0,'22:00','06:00',1,'now','now'),
 ('p-work',1,'kyiv','kyivobl','2.1','work',0,5,1,1,0,1,1,1,0,'22:00','06:00',1,'now','now'),
 ('p-other',2,'mykolaiv','obl','1.1','home',1,30,0,0,0,0,0,0,0,NULL,NULL,0,'now','now')`)

	profiles, err := (&alertProfiles{db: db}).ActiveProfiles(ctx)
	if err != nil {
		t.Fatalf("active profiles: %v", err)
	}
	if len(profiles) != 3 {
		t.Fatalf("active profiles = %d, want both of member 1 plus the unrelated member: %+v", len(profiles), profiles)
	}
	byID := make(map[string]alert.Profile, len(profiles))
	for _, profile := range profiles {
		byID[profile.ID] = profile
	}

	member1 := []alert.Profile{byID["p-home"], byID["p-work"]}
	for index, profile := range member1 {
		if profile.UserID != 1 {
			t.Fatalf("profile %s belongs to user %d, want 1", profile.ID, profile.UserID)
		}
		if profile.Settings.Lead != 5*time.Minute {
			t.Fatalf("profile %s lead = %s, want the shared 5 minutes", profile.ID, profile.Settings.Lead)
		}
		if profile.Settings.Quiet == nil || profile.Settings.Quiet.StartMinute != 22*60 || profile.Settings.Quiet.EndMinute != 6*60 {
			t.Fatalf("profile %s quiet window = %+v, want the shared 22:00-06:00", profile.ID, profile.Settings.Quiet)
		}
		if !profile.Settings.PreWarning || !profile.Settings.Start || profile.Settings.Change ||
			!profile.Settings.Cancellation || !profile.Settings.Restoration ||
			!profile.Settings.TomorrowPublication || profile.Settings.TomorrowRevision {
			t.Fatalf("profile %s alert toggles = %+v, want the shared category selection", profile.ID, profile.Settings)
		}
		other := member1[1-index]
		if profile.Settings.PreWarning != other.Settings.PreWarning ||
			profile.Settings.Start != other.Settings.Start ||
			profile.Settings.Change != other.Settings.Change ||
			profile.Settings.Cancellation != other.Settings.Cancellation ||
			profile.Settings.Restoration != other.Settings.Restoration ||
			profile.Settings.TomorrowPublication != other.Settings.TomorrowPublication ||
			profile.Settings.TomorrowRevision != other.Settings.TomorrowRevision {
			t.Fatalf("shared alert toggles diverged between %s and %s", profile.ID, other.ID)
		}
	}

	home, work := byID["p-home"], byID["p-work"]
	if home.Region != model.RegionID("mykolaiv") || home.Operator != model.OperatorID("obl") || home.Queue != model.QueueKey("1.1") {
		t.Fatalf("home scope = %s/%s/%s", home.Region, home.Operator, home.Queue)
	}
	if work.Region != model.RegionID("kyiv") || work.Operator != model.OperatorID("kyivobl") || work.Queue != model.QueueKey("2.1") {
		t.Fatalf("work scope = %s/%s/%s", work.Region, work.Operator, work.Queue)
	}
	if home.NotificationsEnabled != true || home.Pause.Active {
		t.Fatalf("home silence state = enabled:%v pause:%v, want enabled", home.NotificationsEnabled, home.Pause.Active)
	}
	if work.NotificationsEnabled != false || !work.Pause.Active {
		t.Fatalf("work silence state = enabled:%v pause:%v, want silenced", work.NotificationsEnabled, work.Pause.Active)
	}

	other := byID["p-other"]
	if other.UserID != 2 || other.Settings.Lead != 30*time.Minute || other.Settings.Quiet != nil {
		t.Fatalf("unrelated member profile = %+v, want its own lead and unset quiet window", other)
	}
	if other.Settings.PreWarning || other.Settings.Start || other.Pause.Active || !other.NotificationsEnabled {
		t.Fatalf("unrelated member profile inherited member 1 settings: %+v", other)
	}
}
