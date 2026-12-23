package app

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"energy-mk/internal/alert"
	"energy-mk/internal/store/storetest"
)

func TestDigestPolicyWithoutLegacyLedgerIgnoresPause(t *testing.T) {
	ctx := context.Background()
	db, err := storetest.Create(ctx, filepath.Join(t.TempDir(), "policy.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	at := time.Date(2026, 11, 17, 12, 0, 0, 0, time.UTC)
	if _, err := db.ExecContext(ctx, `INSERT INTO users(id,chat_id,created_at,updated_at) VALUES (42,42,?,?)`, formatTime(at), formatTime(at)); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO profile_policy_history(user_id,kind,effective_from,effective_to,payload,captured_at)
VALUES (42,'quiet',?,NULL,'{"start_minute":null,"end_minute":null}',?),
       (42,'pause',?,NULL,'{"active":true,"until":null}',?)`,
		formatTime(at.Add(-time.Hour)), formatTime(at), formatTime(at.Add(-time.Hour)), formatTime(at)); err != nil {
		t.Fatal(err)
	}
	verdict, err := (&batchPolicy{db: db}).AsOf(ctx, 42, at)
	if err != nil {
		t.Fatal(err)
	}
	if reason, suppressed := verdict.Suppression(); suppressed {
		t.Fatalf("legacy pause suppressed digest as %q: %+v", reason, verdict)
	}
	var payload string
	if err := db.QueryRowContext(ctx, `SELECT payload FROM profile_policy_history WHERE user_id=42 AND kind='pause'`).Scan(&payload); err != nil {
		t.Fatal(err)
	}
	if payload != `{"active":true,"until":null}` {
		t.Fatalf("pause history changed: %q", payload)
	}
}

func TestDigestPolicyQuietHistoryAtDeadline(t *testing.T) {
	ctx := context.Background()
	db, err := storetest.Create(ctx, filepath.Join(t.TempDir(), "quiet.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	deadline := time.Date(2026, 11, 17, 12, 0, 0, 0, time.UTC)
	if _, err := db.ExecContext(ctx, `INSERT INTO users(id,chat_id,created_at,updated_at) VALUES (42,42,?,?)`, formatTime(deadline), formatTime(deadline)); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO profile_policy_history(user_id,kind,effective_from,effective_to,payload,captured_at)
VALUES (42,'quiet',?,?, '{"start_minute":0,"end_minute":1439}',?),
       (42,'quiet',?,NULL,'{"start_minute":null,"end_minute":null}',?)`,
		formatTime(deadline.Add(-time.Hour)), formatTime(deadline.Add(time.Minute)), formatTime(deadline), formatTime(deadline.Add(time.Minute)), formatTime(deadline.Add(time.Minute))); err != nil {
		t.Fatal(err)
	}
	policy := &batchPolicy{db: db}
	for _, tc := range []struct {
		name    string
		at      time.Time
		reason  alert.SuppressReason
		blocked bool
	}{
		{"missing evidence", deadline.Add(-2 * time.Hour), alert.SuppressNoPolicyEvidence, true},
		{"deadline quiet", deadline, alert.SuppressQuiet, true},
		{"later cleared", deadline.Add(2 * time.Minute), "", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			verdict, err := policy.AsOf(ctx, 42, tc.at)
			if err != nil {
				t.Fatal(err)
			}
			reason, blocked := verdict.Suppression()
			if reason != tc.reason || blocked != tc.blocked {
				t.Fatalf("suppression = %q/%v, want %q/%v", reason, blocked, tc.reason, tc.blocked)
			}
		})
	}
}
