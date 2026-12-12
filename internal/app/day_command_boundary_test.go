package app

import (
	"context"
	"database/sql"
	"strings"
	"testing"
	"time"

	"energy-mk/internal/schedule/model"
	"energy-mk/internal/telegram"
)

// dayBoundaryInterval is one stored selected-day window given in Kyiv local
// wall time on the literal date label.
type dayBoundaryInterval struct {
	id        string
	start     string
	end       string
	certainty model.Certainty
	possible  bool
}

// seedDayBoundaryHealthyHealth records a recent successful fetch so
// loadSnapshots keeps the seeded rows fresh instead of collapsing the day to
// unknown.
func seedDayBoundaryHealthyHealth(t *testing.T, db *sql.DB, lastSuccess time.Time) {
	t.Helper()
	if _, err := db.ExecContext(context.Background(), `
INSERT OR REPLACE INTO source_health(source_id,region_id,operator_id,last_success_at,declared,enabled,stale,incompatible)
VALUES ('miyinvertor','mykolaiv','mykolaivoblenergo',?,1,1,0,0)`, formatTime(lastSuccess)); err != nil {
		t.Fatalf("seed source health: %v", err)
	}
}

// seedDayBoundaryClearEmergency records a fresh verified-clear official
// observation so Mykolaiv colors follow the schedule state in these tests
// instead of failing closed on missing emergency evidence. The clear verdict
// also needs both catalogue digests observed at the current clock.
func seedDayBoundaryClearEmergency(t *testing.T, db *sql.DB, at time.Time) {
	t.Helper()
	ctx := context.Background()
	if _, err := db.ExecContext(ctx, `
INSERT OR REPLACE INTO emergency_episodes(source_id,region_id,operator_id,state,episode_id,evidence_digest,version,updated_at)
VALUES ('official','mykolaiv','mykolaivoblenergo','clear','','clear',1,?)`, formatTime(at.Add(24*time.Hour))); err != nil {
		t.Fatalf("seed clear emergency evidence: %v", err)
	}
	if _, err := db.ExecContext(ctx, `
INSERT OR REPLACE INTO emergency_evidence(source_id,region_id,operator_id,state,gav_state,sgav_state,gav_digest,sgav_digest,evidence_digest,observed_at,first_observed_at,recorded_at)
VALUES ('official','mykolaiv','mykolaivoblenergo','clear','clear','clear','clear','clear','clear',?,?,?)`,
		formatTime(at.Add(24*time.Hour)), formatTime(at.Add(24*time.Hour)), formatTime(at.Add(24*time.Hour))); err != nil {
		t.Fatalf("seed clear emergency observation: %v", err)
	}
	for _, kind := range []string{"gav", "sgav"} {
		if _, err := db.ExecContext(ctx, `
INSERT INTO snapshot_observations(source_id,region_id,operator_id,queue_key,date_label,digest,first_observed_at,last_observed_at)
VALUES ('official','mykolaiv','mykolaivoblenergo',?,'primary','clear',?,?)
ON CONFLICT(source_id,region_id,operator_id,queue_key,date_label,digest) DO UPDATE SET
last_observed_at=excluded.last_observed_at`, kind, formatTime(at), formatTime(at)); err != nil {
			t.Fatalf("seed clear catalogue %s observation: %v", kind, err)
		}
	}
}

// refreshDayBoundaryClearEmergency represents a successful official poll at
// at: only the last fetch instants move, never the first observation, the
// evidence, or the episode.
func refreshDayBoundaryClearEmergency(t *testing.T, db *sql.DB, at time.Time) {
	t.Helper()
	for _, kind := range []string{"gav", "sgav"} {
		result, err := db.ExecContext(context.Background(), `
UPDATE snapshot_observations SET last_observed_at=?
WHERE source_id='official' AND region_id='mykolaiv' AND operator_id='mykolaivoblenergo'
AND queue_key=? AND date_label='primary' AND digest='clear'`, formatTime(at), kind)
		if err != nil {
			t.Fatalf("refresh clear catalogue %s observation: %v", kind, err)
		}
		count, err := result.RowsAffected()
		if err != nil || count != 1 {
			t.Fatalf("refresh clear catalogue %s rows = %d, %v", kind, count, err)
		}
	}
}

// seedDayBoundarySnapshot stores one selected-day snapshot with its windows so
// the real pipeline loader resolves exactly the intended timeline.
func seedDayBoundarySnapshot(t *testing.T, db *sql.DB, id, label, state string, fetched time.Time, windows []dayBoundaryInterval) {
	t.Helper()
	ctx := context.Background()
	if _, err := db.ExecContext(ctx, `
INSERT INTO snapshots(id,source_id,region_id,operator_id,queue_key,date_label,publication_state,
 fetched_at,has_published_at,first_observed_at,payload_version,canonical_digest,stale)
VALUES (?, 'miyinvertor','mykolaiv','mykolaivoblenergo','1.1',?,?,?,0,?,'v1',?,0)`,
		id, label, state, formatTime(fetched), formatTime(fetched), id+"-digest"); err != nil {
		t.Fatalf("seed snapshot %s: %v", id, err)
	}
	for _, window := range windows {
		start := kyivLocalUTC(t, label, window.start)
		end := kyivLocalUTC(t, label, window.end)
		certainty := window.certainty
		if certainty == "" {
			certainty = model.CertaintyDefinite
		}
		if _, err := db.ExecContext(ctx, `
INSERT INTO intervals(snapshot_id,interval_id,queue_key,date_label,start_utc,end_utc,certainty)
VALUES (?,?,?,?,?,?,?)`,
			id, window.id, "1.1", label, formatTime(start), formatTime(end), string(certainty)); err != nil {
			t.Fatalf("seed interval %s: %v", window.id, err)
		}
	}
}

// kyivLocalUTC converts a Kyiv wall-clock HH:MM on a literal date label to UTC.
func kyivLocalUTC(t *testing.T, label, clock string) time.Time {
	t.Helper()
	loc, err := time.LoadLocation("Europe/Kyiv")
	if err != nil {
		t.Fatalf("load Kyiv location: %v", err)
	}
	parsed, err := time.ParseInLocation("2006-01-02 15:04", label+" "+clock, loc)
	if err != nil {
		t.Fatalf("parse %s %s: %v", label, clock, err)
	}
	return parsed
}

// sendDayCommand drives one command through the real router and pipeline
// snapshot loading and returns the single reply text.
func sendDayCommand(t *testing.T, f *pipelineFixture, command string) string {
	t.Helper()
	update := telegram.Update{
		UpdateID: 1,
		Message: &telegram.Message{
			MessageID: 10,
			From:      &telegram.User{ID: 4242, FirstName: "Тест"},
			Chat:      telegram.Chat{ID: 777000, Type: "private"},
			Text:      command,
		},
	}
	if err := f.pipe.HandleUpdate(context.Background(), update); err != nil {
		t.Fatalf("%s handle update: %v", command, err)
	}
	sends := f.fake.sent()
	if len(sends) != 1 {
		t.Fatalf("%s sendMessage calls = %d, want 1", command, len(sends))
	}
	if sends[0].chatID != 777000 {
		t.Fatalf("%s reply chat = %d, want 777000", command, sends[0].chatID)
	}
	return sends[0].text
}

// TestDayCommandBoundaryRendersUntrustedPreviousGaps proves /day and
// /tomorrow each resolve through stored snapshots and render the exact
// untrusted-previous-day bullet sequence: interior and trailing green bullets,
// no leading green bullet, and no added or replacement state sentence.
func TestDayCommandBoundaryRendersUntrustedPreviousGaps(t *testing.T) {
	windows := []dayBoundaryInterval{
		{id: "iv-1", start: "10:00", end: "12:00"},
		{id: "iv-2", start: "14:00", end: "16:00"},
	}
	cases := []struct {
		name    string
		command string
		label   string
		header  string
	}{
		{
			name:    "day",
			command: "/day",
			label:   "2026-11-23",
			header:  "Черга <b>1.1</b> розклад на сьогодні (2026-11-23):",
		},
		{
			name:    "tomorrow",
			command: "/tomorrow",
			label:   "2026-11-24",
			header:  "Черга <b>1.1</b> розклад на завтра (2026-11-24):",
		},
	}

	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			f := newPipelineFixture(t)
			seedDayBoundaryClearEmergency(t, f.db, f.now.Now())
			seedDayBoundaryHealthyHealth(t, f.db, f.now.Now())
			seedDayBoundarySnapshot(t, f.db, "snap-"+testCase.label, testCase.label,
				string(model.StateScheduled), f.now.Now(), windows)

			reply := sendDayCommand(t, f, testCase.command)

			wantBullets := []string{
				"• 🔴 <b>+</b> 10:00–12:00",
				"• 🟢 <b>+</b> 12:00–14:00",
				"• 🔴 <b>+</b> 14:00–16:00",
				"• 🟢 <b>+</b> 16:00–00:00",
			}
			want := "<b>Home</b>\n" + testCase.header + "\n" + strings.Join(wantBullets, "\n") + "\n\nОновлено: 07:20"
			if reply != want {
				t.Fatalf("%s reply:\n%s\nwant:\n%s", testCase.command, reply, want)
			}
			if strings.Contains(reply, "• 🟢 <b>+</b> 00:00") {
				t.Fatalf("%s reply renders a leading green bullet:\n%s", testCase.command, reply)
			}
			for _, sentence := range []string{"не опубліковано", "невідомий", "застаріли", "не заплановано"} {
				if strings.Contains(reply, sentence) {
					t.Fatalf("%s reply adds the state sentence %q:\n%s", testCase.command, sentence, reply)
				}
			}
		})
	}
}

// TestDayCommandBoundaryUnavailableSelectedDayKeepsSentenceAndNoGreen proves
// both day commands render the explicit selected-day state sentence and no
// green rows for stale, unknown, and unpublished selected days.
func TestDayCommandBoundaryUnavailableSelectedDayKeepsSentenceAndNoGreen(t *testing.T) {
	cases := []struct {
		name     string
		command  string
		label    string
		header   string
		sentence string
		seed     func(*pipelineFixture)
	}{
		{
			name:     "day unpublished",
			command:  "/day",
			label:    "2026-11-23",
			header:   "Черга <b>1.1</b> розклад на сьогодні (2026-11-23):",
			sentence: "ще не опубліковано.",
		},
		{
			name:     "tomorrow unpublished",
			command:  "/tomorrow",
			label:    "2026-11-24",
			header:   "Черга <b>1.1</b> розклад на завтра (2026-11-24):",
			sentence: "ще не опубліковано.",
		},
		{
			name:     "day unknown",
			command:  "/day",
			label:    "2026-11-23",
			header:   "Черга <b>1.1</b> розклад на сьогодні (2026-11-23):",
			sentence: "стан розкладу невідомий.",
			seed: func(f *pipelineFixture) {
				seedDayBoundaryHealthyHealth(t, f.db, f.now.Now())
				seedDayBoundarySnapshot(t, f.db, "snap-unknown", "2026-11-23",
					string(model.StateUnknown), f.now.Now(), nil)
			},
		},
		{
			name:     "tomorrow unknown",
			command:  "/tomorrow",
			label:    "2026-11-24",
			header:   "Черга <b>1.1</b> розклад на завтра (2026-11-24):",
			sentence: "стан розкладу невідомий.",
			seed: func(f *pipelineFixture) {
				seedDayBoundaryHealthyHealth(t, f.db, f.now.Now())
				seedDayBoundarySnapshot(t, f.db, "snap-unknown", "2026-11-24",
					string(model.StateUnknown), f.now.Now(), nil)
			},
		},
		{
			name:     "day stale",
			command:  "/day",
			label:    "2026-11-23",
			header:   "Черга <b>1.1</b> розклад на сьогодні (2026-11-23):",
			sentence: "стан невідомий, дані джерела застаріли.",
			seed: func(f *pipelineFixture) {
				seedDayBoundarySnapshot(t, f.db, "snap-stale", "2026-11-23",
					string(model.StateScheduled), f.now.Now(), []dayBoundaryInterval{
						{id: "iv-1", start: "10:00", end: "12:00"},
					})
				seedDayBoundaryHealthyHealth(t, f.db, f.now.Now().Add(-2*time.Hour))
			},
		},
		{
			name:     "tomorrow stale",
			command:  "/tomorrow",
			label:    "2026-11-24",
			header:   "Черга <b>1.1</b> розклад на завтра (2026-11-24):",
			sentence: "стан невідомий, дані джерела застаріли.",
			seed: func(f *pipelineFixture) {
				seedDayBoundarySnapshot(t, f.db, "snap-stale", "2026-11-24",
					string(model.StateScheduled), f.now.Now(), []dayBoundaryInterval{
						{id: "iv-1", start: "10:00", end: "12:00"},
					})
				seedDayBoundaryHealthyHealth(t, f.db, f.now.Now().Add(-2*time.Hour))
			},
		},
	}

	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			f := newPipelineFixture(t)
			seedDayBoundaryClearEmergency(t, f.db, f.now.Now())
			if testCase.seed != nil {
				testCase.seed(f)
			} else {
				seedDayBoundaryHealthyHealth(t, f.db, f.now.Now())
			}

			reply := sendDayCommand(t, f, testCase.command)

			if !strings.HasPrefix(reply, "<b>Home</b>\n"+testCase.header) {
				t.Fatalf("%s reply:\n%s\nwant the header %q", testCase.command, reply, testCase.header)
			}
			if !strings.Contains(reply, testCase.sentence) {
				t.Fatalf("%s reply %q does not contain the explicit sentence %q", testCase.command, reply, testCase.sentence)
			}
			if strings.Contains(reply, "🟢") {
				t.Fatalf("%s unavailable reply renders a green row:\n%s", testCase.command, reply)
			}
			if strings.Contains(reply, "не заплановано") {
				t.Fatalf("%s unavailable reply claims the day is empty:\n%s", testCase.command, reply)
			}
		})
	}
}
