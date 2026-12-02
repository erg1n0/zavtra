package app

import (
	"context"
	"database/sql"
	"testing"
	"time"

	"energy-mk/internal/alert"
	"energy-mk/internal/identity"
	"energy-mk/internal/profile"
)

// Policy history survives only as long as an unresolved generation can need
// it, and a resolved or invalidated user never keeps it. These tests cover the
// production intent adapter (change task 3.3).

func insertPolicyHistory(t *testing.T, db *sql.DB, userID int64, from, to, payload string) {
	t.Helper()
	var until any
	if to != "" {
		until = to
	}
	if _, err := db.Exec(`
INSERT INTO profile_policy_history(user_id, kind, effective_from, effective_to, payload, captured_at)
VALUES (?, 'quiet', ?, ?, ?, ?)`, userID, from, until, payload, from); err != nil {
		t.Fatalf("insert policy history: %v", err)
	}
}

func insertChangeGeneration(t *testing.T, db *sql.DB, profileID, date, state, closeReason, deadline string) {
	t.Helper()
	var reason any
	if closeReason != "" {
		reason = closeReason
	}
	if _, err := db.Exec(`
INSERT INTO change_batches(profile_id, region, operator, queue, date_label, source, state,
 baseline_seq, baseline_windows, first_edit_at, deadline, close_reason)
VALUES (?, 'mykolaiv', 'obl', '1.1', ?, 'ranok', ?, 1, '[]', ?, ?, ?)`,
		profileID, date, state, deadline, deadline, reason); err != nil {
		t.Fatalf("insert change generation: %v", err)
	}
}

func generationState(t *testing.T, db *sql.DB, profileID, date string) (string, sql.NullString) {
	t.Helper()
	var state string
	var reason sql.NullString
	if err := db.QueryRow(`SELECT state, close_reason FROM change_batches WHERE profile_id=? AND date_label=?`,
		profileID, date).Scan(&state, &reason); err != nil {
		t.Fatalf("generation state: %v", err)
	}
	return state, reason
}

func countPolicyHistory(t *testing.T, db *sql.DB, userID int64, closed bool) int {
	t.Helper()
	query := `SELECT COUNT(*) FROM profile_policy_history WHERE user_id = ?`
	if closed {
		query += ` AND effective_to IS NOT NULL`
	}
	var n int
	if err := db.QueryRow(query, userID).Scan(&n); err != nil {
		t.Fatalf("count policy history: %v", err)
	}
	return n
}

func TestScopeChangeClosesGenerationsAndPrunesSettledHistory(t *testing.T) {
	f := newIntentFixture(t, nil)
	ctx := context.Background()
	later := intentTestNow.Add(20 * time.Minute).Format(time.RFC3339)

	f.insertIntent(t, storedIntent{
		id:        "scope-pw",
		dedupKey:  "pw|" + f.profileID + "|iv-1",
		profileID: f.profileID,
		kind:      string(alert.KindPrewarning),
		payload:   prewarningPayload(f.profileID, intentTestNow.Add(time.Hour), intentTestNow.Add(2*time.Hour)),
		state:     string(alert.StatePending),
		notBefore: intentTestNow.Add(30 * time.Minute),
		expiresAt: intentTestNow.Add(2 * time.Hour),
	})
	insertChangeGeneration(t, f.db, f.profileID, "2026-11-17", "open", "", later)
	insertChangeGeneration(t, f.db, f.profileID, "2026-11-18", "reserved", "", later)
	insertChangeGeneration(t, f.db, f.profileID, "2026-11-19", "closed", "sent", later)
	insertPolicyHistory(t, f.db, 42, "2026-11-17T08:00:00Z", "2026-11-17T09:00:00Z", `{"start_minute":null,"end_minute":null}`)

	if err := f.invalidator.Invalidate(ctx, identity.UserID(42), profile.ReasonScopeChange); err != nil {
		t.Fatalf("invalidate scope: %v", err)
	}

	for _, date := range []string{"2026-11-17", "2026-11-18"} {
		state, reason := generationState(t, f.db, f.profileID, date)
		if state != "closed" || reason.String != "settings_off" {
			t.Errorf("generation %s = %s/%q, want closed/settings_off", date, state, reason.String)
		}
	}
	state, reason := generationState(t, f.db, f.profileID, "2026-11-19")
	if state != "closed" || reason.String != "sent" {
		t.Errorf("already closed generation changed to %s/%q", state, reason.String)
	}
	if got := f.intentState(t, "scope-pw"); got != string(alert.StateCancelled) {
		t.Errorf("pending intent state = %s, want cancelled", got)
	}
	if got := countPolicyHistory(t, f.db, 42, true); got != 0 {
		t.Errorf("closed policy rows after invalidation = %d, want 0", got)
	}
	if got := countPolicyHistory(t, f.db, 42, false); got == 0 {
		t.Error("no open policy row survived invalidation")
	}
}

func TestLeadChangePruningKeepsHistoryForUnresolvedDeadline(t *testing.T) {
	f := newIntentFixture(t, nil)
	ctx := context.Background()
	deadline := intentTestNow.Add(-time.Hour).Format(time.RFC3339)

	insertChangeGeneration(t, f.db, f.profileID, "2026-11-17", "open", "", deadline)
	insertPolicyHistory(t, f.db, 42, "2026-11-17T08:00:00Z", "2026-11-17T09:00:00Z", `{"start_minute":null,"end_minute":null}`)
	insertPolicyHistory(t, f.db, 42, "2026-11-17T09:00:00Z", intentTestNow.Format(time.RFC3339), `{"start_minute":"22:00","end_minute":"06:00"}`)

	if err := f.invalidator.Invalidate(ctx, identity.UserID(42), profile.ReasonLeadChange); err != nil {
		t.Fatalf("invalidate lead: %v", err)
	}

	state, _ := generationState(t, f.db, f.profileID, "2026-11-17")
	if state != "open" {
		t.Errorf("lead change generation state = %s, want open", state)
	}
	var endingBefore, endingAfter int
	if err := f.db.QueryRow(`SELECT COUNT(*) FROM profile_policy_history WHERE user_id=42 AND effective_to='2026-11-17T09:00:00Z'`).Scan(&endingBefore); err != nil {
		t.Fatalf("count pruned row: %v", err)
	}
	if err := f.db.QueryRow(`SELECT COUNT(*) FROM profile_policy_history WHERE user_id=42 AND effective_to=?`, intentTestNow.Format(time.RFC3339)).Scan(&endingAfter); err != nil {
		t.Fatalf("count surviving row: %v", err)
	}
	if endingBefore != 0 {
		t.Error("history that ended before the unresolved deadline survived")
	}
	if endingAfter != 1 {
		t.Error("history covering the unresolved deadline was pruned")
	}
}

func TestDeletionClosesGenerationsAndRemovesAllHistory(t *testing.T) {
	f := newIntentFixture(t, nil)
	ctx := context.Background()
	now := intentTestNow.Format(time.RFC3339)

	insertChangeGeneration(t, f.db, f.profileID, "2026-11-17", "open", "", now)
	insertPolicyHistory(t, f.db, 42, "2026-11-17T08:00:00Z", "2026-11-17T09:00:00Z", `{"start_minute":null,"end_minute":null}`)
	if _, err := f.db.Exec(`INSERT INTO users(id,chat_id,display_name,created_at,updated_at) VALUES (43,43,'Інший',?,?)`, now, now); err != nil {
		t.Fatalf("seed other user: %v", err)
	}
	insertPolicyHistory(t, f.db, 43, "2026-11-17T08:00:00Z", "", `{"start_minute":null,"end_minute":null}`)

	if err := f.invalidator.Invalidate(ctx, identity.UserID(42), profile.ReasonDeletion); err != nil {
		t.Fatalf("invalidate deletion: %v", err)
	}

	state, reason := generationState(t, f.db, f.profileID, "2026-11-17")
	if state != "closed" || reason.String != "invalidated" {
		t.Errorf("generation = %s/%q, want closed/invalidated", state, reason.String)
	}
	if got := countPolicyHistory(t, f.db, 42, false); got != 0 {
		t.Errorf("policy history after deletion = %d, want 0", got)
	}
	if got := countPolicyHistory(t, f.db, 43, false); got != 1 {
		t.Errorf("other user's policy history = %d, want 1", got)
	}
}
