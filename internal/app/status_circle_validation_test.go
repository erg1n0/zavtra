package app

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"energy-mk/internal/delivery"
)

// readIntentState scans one state column from the fixture database.
func readIntentState(t *testing.T, f *pipelineFixture, query string) string {
	t.Helper()
	var state string
	if err := f.db.QueryRowContext(context.Background(), query).Scan(&state); err != nil {
		t.Fatalf("read state %q: %v", query, err)
	}
	return state
}

// seedFreshOperatorHealth marks the operator's last fetch successful so the
// snapshot freshness layer does not substitute staleness for the coverage
// condition under test.
func seedFreshOperatorHealth(t *testing.T, f *pipelineFixture, at time.Time) {
	t.Helper()
	if _, err := f.db.ExecContext(context.Background(), `
INSERT INTO source_health(source_id,region_id,operator_id,last_success_at,incompatible,stale)
VALUES ('miyinvertor','mykolaiv','mykolaivoblenergo',?,0,0)
ON CONFLICT(source_id,region_id,operator_id) DO UPDATE SET
last_success_at=excluded.last_success_at,incompatible=0,stale=0`, formatTime(at)); err != nil {
		t.Fatalf("seed source health: %v", err)
	}
}

// TestStatusCircleRequiresTrustedCoverage proves that a fresh published day
// with no current interval and no previous-day coverage can neither carry a
// current-status circle nor deliver a prewarning/restoration attempt.
func TestStatusCircleRequiresTrustedCoverage(t *testing.T) {
	const (
		sourceID    = "miyinvertor"
		sourceEpoch = int64(1)
		profileID   = "profile-4242"
	)
	for _, tc := range []struct {
		kind string
		text string
	}{
		{"prewarning", "<b>🔔 Наближається відключення</b>\n1.1"},
		{"restoration", "<b>⏱️ Відключення за графіком завершилося</b>\n1.1"},
	} {
		t.Run(tc.kind, func(t *testing.T) {
			ctx := context.Background()
			f := newPipelineFixture(t)
			now := f.now.Now()
			seedFreshOperatorHealth(t, f, now)
			// Pin the durable selection and the intent's recorded source epoch to
			// the same values, so an activation/source mismatch cannot be what
			// suppresses the attempt.
			if _, err := f.db.ExecContext(ctx, `
INSERT INTO source_activation(id,region_id,source_id,activated_at,epoch)
VALUES (1,'',?,?,?)
ON CONFLICT(id) DO UPDATE SET
region_id=excluded.region_id,source_id=excluded.source_id,
activated_at=excluded.activated_at,epoch=excluded.epoch`,
				sourceID, formatTime(now), sourceEpoch); err != nil {
				t.Fatalf("seed activation: %v", err)
			}
			// 07:30 Kyiv is merely upcoming at 07:20 Kyiv, and no previous Kyiv
			// day was published, so the clear state cannot be established.
			seedDayBoundarySnapshot(t, f.db, "uncovered-today", "2026-11-23", "scheduled", now,
				[]dayBoundaryInterval{{id: "uncovered-window", start: "07:30", end: "09:00"}})

			validation, err := (&scheduleValidity{pipeline: f.pipe}).ValidateSchedule(ctx, nil, profileID, sourceID, now)
			if err != nil {
				t.Fatalf("validate schedule: %v", err)
			}
			// Prove freshness, exact scope and every earlier gate pass; only
			// the missing previous-day coverage may leave the circle empty.
			if !validation.Usable || validation.Reason != "" {
				t.Fatalf("validation = %+v, want fresh usable evidence with earlier gates passing", validation)
			}
			if validation.SourceID != sourceID || validation.RegionID != "mykolaiv" ||
				validation.OperatorID != "mykolaivoblenergo" || validation.QueueKey != "1.1" {
				t.Fatalf("validation scope = %+v, want exact selected profile/source scope", validation)
			}
			if !validation.FetchedAt.Equal(now) {
				t.Fatalf("validation fetch = %s, want %s", validation.FetchedAt, now)
			}
			if failure := validation.FailureFor(profileID, sourceID, now); failure != delivery.ScheduleFailureNone {
				t.Fatalf("validation failure = %q, want freshness and scope to pass", failure)
			}
			if validation.StatusIcon != "" {
				t.Fatalf("StatusIcon = %q, want empty for uncovered evidence", validation.StatusIcon)
			}

			intentID := "intent-uncovered-" + tc.kind
			deliveryID := "delivery-uncovered-" + tc.kind
			encoded, err := json.Marshal(map[string]any{
				"text": tc.text, "requires_fresh_schedule": true, "quiet": "suppress",
			})
			if err != nil {
				t.Fatalf("encode payload: %v", err)
			}
			payload := string(encoded)
			if _, err := f.db.ExecContext(ctx, `
INSERT INTO intents(id,dedup_key,user_id,profile_id,kind,payload,state,not_before,expires_at,created_at,updated_at,source_id,source_epoch)
VALUES (?,?,4242,'profile-4242',?,?, 'pending', ?, ?, ?, ?, ?, ?)`,
				intentID, "uncovered-"+tc.kind, tc.kind, payload,
				formatTime(now.Add(-time.Minute)), formatTime(now.Add(time.Hour)),
				formatTime(now), formatTime(now), sourceID, sourceEpoch); err != nil {
				t.Fatalf("seed intent: %v", err)
			}
			if _, err := f.db.ExecContext(ctx, `
INSERT INTO deliveries(id,intent_id,user_id,chat_id,state,created_at,updated_at)
VALUES (?,?,4242,777000,'pending',?,?)`,
				deliveryID, intentID, formatTime(now), formatTime(now)); err != nil {
				t.Fatalf("seed delivery: %v", err)
			}

			before := len(f.fake.sent())
			if err := f.pipe.Deliver(ctx); err != nil {
				t.Fatalf("deliver: %v", err)
			}
			if sends := len(f.fake.sent()) - before; sends != 0 {
				t.Fatalf("%s sent %d Telegram messages, want none", tc.kind, sends)
			}
			if state := readIntentState(t, f, "SELECT state FROM deliveries WHERE id='"+deliveryID+"'"); state != "skipped" {
				t.Fatalf("delivery state = %q, want skipped", state)
			}
			if state := readIntentState(t, f, "SELECT state FROM intents WHERE id='"+intentID+"'"); state != "skipped" {
				t.Fatalf("intent state = %q, want skipped", state)
			}
			if got := f.count(`SELECT COUNT(*) FROM deliveries`); got != 1 {
				t.Fatalf("deliveries = %d, want no replay or duplicate row", got)
			}
			if got := f.count(`SELECT COUNT(*) FROM intents`); got != 1 {
				t.Fatalf("intents = %d, want no replay or duplicate row", got)
			}
			if got := f.count(`SELECT COUNT(*) FROM delivery_attempts WHERE delivery_id=?`, deliveryID); got != 1 {
				t.Fatalf("attempts = %d, want exactly one closed attempt", got)
			}
			if got := f.count(`SELECT COUNT(*) FROM delivery_attempts WHERE delivery_id=? AND outcome='cancelled' AND finished_at IS NOT NULL`, deliveryID); got != 1 {
				t.Fatalf("closed attempts = %d, want the skipped attempt closed as cancelled", got)
			}
		})
	}
}

// TestStatusCircleTrustedViews keeps the approved red/yellow/green rendering
// for trustworthy evidence: a definite current interval, a possible current
// interval, and a covered clear state.
func TestStatusCircleTrustedViews(t *testing.T) {
	for _, tc := range []struct {
		name    string
		state   string
		windows []dayBoundaryInterval
		want    string
	}{
		{
			name:  "trusted clear",
			state: "no_scheduled_outages",
			want:  "🟢",
		},
		{
			name:  "definite current",
			state: "scheduled",
			windows: []dayBoundaryInterval{
				{id: "definite-window", start: "07:00", end: "08:00"},
			},
			want: "🔴",
		},
		{
			name:  "possible current",
			state: "scheduled",
			windows: []dayBoundaryInterval{
				{id: "possible-window", start: "07:00", end: "08:00", certainty: "possible"},
			},
			want: "🟡",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newPipelineFixture(t)
			now := f.now.Now()
			seedFreshOperatorHealth(t, f, now)
			seedDayBoundarySnapshot(t, f.db, "trusted-prev-day", "2026-11-22", "no_scheduled_outages", now, nil)
			seedDayBoundarySnapshot(t, f.db, "trusted-today", "2026-11-23", tc.state, now, tc.windows)

			validation, err := (&scheduleValidity{pipeline: f.pipe}).ValidateSchedule(context.Background(), nil, "profile-4242", "miyinvertor", now)
			if err != nil {
				t.Fatalf("validate schedule: %v", err)
			}
			if !validation.Usable || validation.StatusIcon != tc.want {
				t.Fatalf("validation = %+v, want usable icon %q", validation, tc.want)
			}
		})
	}
}
