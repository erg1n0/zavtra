package app

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"energy-mk/internal/alert"
	"energy-mk/internal/identity"
	"energy-mk/internal/store"
)

// TestDigestPolicyBoundary covers the migration-ledger pause-policy boundary:
// recorded pause history still decides deadlines before the ledger instant,
// while a deadline at or after it treats pause policy as covered and inactive.
func TestDigestPolicyBoundary(t *testing.T) {
	ctx := context.Background()
	db, err := store.Open(ctx, filepath.Join(t.TempDir(), "policy-boundary.db"))
	if err != nil {
		t.Fatalf("open database: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })

	var raw string
	if err := db.QueryRowContext(ctx, `SELECT applied_at FROM schema_migrations WHERE version=?`, namedProfilesMigration).Scan(&raw); err != nil {
		t.Fatalf("read migration boundary: %v", err)
	}
	boundary, err := time.Parse(time.RFC3339Nano, raw)
	if err != nil {
		t.Fatalf("parse migration boundary %q: %v", raw, err)
	}
	boundary = boundary.UTC()

	for _, user := range []int64{42, 43, 44} {
		if _, err := db.ExecContext(ctx, `
INSERT INTO users(id,chat_id,created_at,updated_at) VALUES (?,?,?,?)`,
			user, user, raw, raw); err != nil {
			t.Fatalf("seed user %d: %v", user, err)
		}
		if _, err := db.ExecContext(ctx, `
INSERT INTO profile_policy_history(user_id,kind,effective_from,effective_to,payload,captured_at)
VALUES (?,'quiet',?,NULL,'{"start_minute":null,"end_minute":null}',?)`,
			user, formatTime(boundary.Add(-4*time.Hour)), formatTime(boundary.Add(-4*time.Hour))); err != nil {
			t.Fatalf("seed quiet history for user %d: %v", user, err)
		}
	}
	const pausePayload = `{"active":true,"until":null}`
	if _, err := db.ExecContext(ctx, `
INSERT INTO profile_policy_history(user_id,kind,effective_from,effective_to,payload,captured_at)
VALUES (42,'pause',?,NULL,?,?)`,
		formatTime(boundary.Add(-4*time.Hour)), pausePayload, formatTime(boundary.Add(-4*time.Hour))); err != nil {
		t.Fatalf("seed pause history: %v", err)
	}
	// Preserved representative pause history recorded before the migration
	// boundary. The payloads are the exact recorded bytes kept by
	// TestNamedProfilesMigration, including a timed pause whose expiry lies past
	// the boundary; only the effective instants are anchored to this database's
	// boundary so the rows stay historical on every run.
	const (
		preservedInactivePayload = `{ "active":false, "until":null }`
		preservedTimedPayload    = `{ "active":true, "until":"2099-11-25T10:00:00Z" }`
	)
	if _, err := db.ExecContext(ctx, `
INSERT INTO profile_policy_history(user_id,kind,effective_from,effective_to,payload,captured_at)
VALUES (44,'pause',?,?,?,?),(44,'pause',?,NULL,?,?)`,
		formatTime(boundary.Add(-5*time.Hour)), formatTime(boundary.Add(-4*time.Hour)),
		preservedInactivePayload, formatTime(boundary.Add(-5*time.Hour)),
		formatTime(boundary.Add(-4*time.Hour)),
		preservedTimedPayload, formatTime(boundary.Add(-4*time.Hour))); err != nil {
		t.Fatalf("seed preserved timed pause history: %v", err)
	}
	const preservedRows = `SELECT json_group_array(json_array(id,kind,effective_from,effective_to,hex(payload),captured_at))
FROM (SELECT * FROM profile_policy_history WHERE user_id=44 AND kind='pause' ORDER BY effective_from)`
	var preservedBefore string
	if err := db.QueryRowContext(ctx, preservedRows).Scan(&preservedBefore); err != nil {
		t.Fatalf("snapshot preserved pause history: %v", err)
	}

	policy := &batchPolicy{db: db}
	cases := []struct {
		name             string
		user             identity.UserID
		at               time.Time
		want             alert.SuppressReason
		blocked          bool
		wantPauseCovered bool
	}{
		{name: "historical active pause before boundary", user: 42, at: boundary.Add(-time.Hour), want: alert.SuppressPause, blocked: true, wantPauseCovered: true},
		{name: "immediately before boundary", user: 42, at: boundary.Add(-time.Second), want: alert.SuppressPause, blocked: true, wantPauseCovered: true},
		{name: "exactly at boundary", user: 42, at: boundary, wantPauseCovered: true},
		{name: "immediately after boundary", user: 42, at: boundary.Add(time.Second), wantPauseCovered: true},
		{name: "long after boundary", user: 42, at: boundary.Add(24 * time.Hour), wantPauseCovered: true},
		{name: "preserved timed pause immediately before boundary", user: 44, at: boundary.Add(-time.Second), want: alert.SuppressPause, blocked: true, wantPauseCovered: true},
		{name: "preserved timed pause exactly at boundary", user: 44, at: boundary, wantPauseCovered: true},
		{name: "preserved timed pause immediately after boundary", user: 44, at: boundary.Add(time.Second), wantPauseCovered: true},
		{name: "missing pause evidence before boundary", user: 43, at: boundary.Add(-time.Second), want: alert.SuppressNoPolicyEvidence, blocked: true},
		{name: "missing pause evidence after boundary", user: 43, at: boundary.Add(time.Second), wantPauseCovered: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			verdict, err := policy.AsOf(ctx, tc.user, tc.at)
			if err != nil {
				t.Fatalf("policy as of %s: %v", formatTime(tc.at), err)
			}
			if !verdict.QuietCovered || verdict.QuietActive {
				t.Fatalf("quiet verdict = %+v, want covered and inactive", verdict)
			}
			if verdict.PauseCovered != tc.wantPauseCovered {
				t.Fatalf("pause covered = %v, want %v: %+v", verdict.PauseCovered, tc.wantPauseCovered, verdict)
			}
			reason, suppressed := verdict.Suppression()
			if suppressed != tc.blocked || reason != tc.want {
				t.Fatalf("suppression = %q/%v, want %q/%v", reason, suppressed, tc.want, tc.blocked)
			}
			if !tc.at.Before(boundary) && verdict.PauseActive {
				t.Fatalf("pause active after boundary: %+v", verdict)
			}
		})
	}

	var payload string
	if err := db.QueryRowContext(ctx, `SELECT payload FROM profile_policy_history WHERE user_id=42 AND kind='pause'`).Scan(&payload); err != nil {
		t.Fatalf("read pause history: %v", err)
	}
	if payload != pausePayload {
		t.Fatalf("pause history payload = %q, want %q", payload, pausePayload)
	}

	var preservedAfter string
	if err := db.QueryRowContext(ctx, preservedRows).Scan(&preservedAfter); err != nil {
		t.Fatalf("re-read preserved pause history: %v", err)
	}
	if preservedAfter != preservedBefore {
		t.Fatalf("preserved pause history changed: got %s, want %s", preservedAfter, preservedBefore)
	}
}
