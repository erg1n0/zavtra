package app

import (
	"context"
	"testing"
	"time"

	"energy-mk/internal/alert"
	"energy-mk/internal/identity"
	"energy-mk/internal/schedule/model"
)

const rekeyPrewarningKey = "pw|profile-4242|2026-11-23T07:00"

func seedPrewarning(t *testing.T, f *gateFixture, key, subject string) {
	t.Helper()
	const notBefore = "2026-11-23T05:20:00Z"
	f.exec(`INSERT INTO intents (id,dedup_key,user_id,profile_id,kind,payload,payload_hash,state,
 not_before,expires_at,created_at,updated_at,semantic_subject)
VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)`,
		"intent-"+key, key, gateUserID, gateProfileID, string(alert.KindPrewarning),
		`{"kind":"prewarning","profile_id":"`+gateProfileID+`","text":"old"}`,
		"hash-a", "pending", notBefore, "2026-11-23T09:00:00Z", notBefore, notBefore, subject)
	f.exec(`INSERT INTO deliveries (id,intent_id,user_id,chat_id,state,created_at,updated_at)
VALUES (?,?,?,?,?,?,?)`, "delivery-"+key, "intent-"+key, gateUserID, gateChatID, "pending", notBefore, notBefore)
}

func revisedPrewarning(key, subject, notBefore string) alert.Intent {
	revised := alert.Intent{
		ID:              "intent-" + key,
		DedupKey:        key,
		UserID:          identity.UserID(gateUserID),
		ProfileID:       gateProfileID,
		Kind:            alert.KindPrewarning,
		Payload:         []byte(`{"kind":"prewarning","profile_id":"` + gateProfileID + `","text":"revised"}`),
		PayloadHash:     "hash-" + subject,
		State:           alert.StatePending,
		ExpiresAt:       gateTime(9, 0),
		CreatedAt:       gateTime(5, 20),
		UpdatedAt:       gateTime(5, 40),
		Source:          model.SourceID("miyinvertor"),
		SemanticSubject: subject,
	}
	revised.NotBefore = gateTime(5, 40)
	return revised
}

// TestRekeyPrewarningRefreshesPendingRowInPlace proves a revision refreshes the
// trigger provenance of the still-pending prewarning without creating a second
// intent or delivery row.
func TestRekeyPrewarningRefreshesPendingRowInPlace(t *testing.T) {
	f := newGateFixture(t)
	seedPrewarning(t, f, rekeyPrewarningKey, "subject-a")

	previous := alert.Intent{DedupKey: rekeyPrewarningKey, Kind: alert.KindPrewarning}
	revised := revisedPrewarning(rekeyPrewarningKey, "subject-b", "2026-11-23T05:40:00Z")
	outcome, err := f.intents().RekeyPrewarning(context.Background(), previous, revised)
	if err != nil {
		t.Fatalf("rekey prewarning: %v", err)
	}
	if outcome != alert.RekeyRefreshed {
		t.Fatalf("outcome = %v, want refreshed", outcome)
	}
	var (
		state, hash, notBefore, subject string
	)
	if err := f.db.QueryRowContext(context.Background(), `
SELECT state, payload_hash, not_before, COALESCE(semantic_subject,'') FROM intents WHERE dedup_key = ?`, rekeyPrewarningKey).
		Scan(&state, &hash, &notBefore, &subject); err != nil {
		t.Fatalf("read rekeyed intent: %v", err)
	}
	if state != "pending" || hash != "hash-subject-b" || notBefore != "2026-11-23T05:40:00Z" || subject != "subject-b" {
		t.Fatalf("rekeyed intent = (%q, %q, %q, %q)", state, hash, notBefore, subject)
	}
	if got := f.count(`SELECT COUNT(*) FROM intents WHERE dedup_key = ?`, rekeyPrewarningKey); got != 1 {
		t.Fatalf("intent rows = %d, want 1", got)
	}
	if got := f.count(`SELECT COUNT(*) FROM deliveries WHERE state = 'pending'`); got != 1 {
		t.Fatalf("pending deliveries = %d, want the single preserved row", got)
	}
}

// TestRekeyPrewarningSupersededByAcceptedEvent proves a re-key onto an event
// that already has an accepted decision cancels the stale pending row instead
// of re-sending the event.
func TestRekeyPrewarningSupersededByAcceptedEvent(t *testing.T) {
	f := newGateFixture(t)
	seedPrewarning(t, f, rekeyPrewarningKey, "subject-a")
	const stamp = "2026-11-23T05:20:00Z"
	f.exec(`INSERT INTO intents (id,dedup_key,user_id,profile_id,kind,payload,payload_hash,state,
 not_before,expires_at,created_at,updated_at,source_id,source_epoch,semantic_subject,send_started_at)
VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)`,
		"intent-accepted", "pw|accepted", gateUserID, gateProfileID, string(alert.KindPrewarning),
		`{"kind":"prewarning","profile_id":"`+gateProfileID+`","text":"accepted"}`,
		"hash-accepted", "sent", stamp, "2026-11-23T09:00:00Z", stamp, stamp, "miyinvertor", 1, "subject-b", stamp)

	previous := alert.Intent{DedupKey: rekeyPrewarningKey, Kind: alert.KindPrewarning}
	revised := revisedPrewarning(rekeyPrewarningKey, "subject-b", "2026-11-23T05:40:00Z")
	outcome, err := f.intents().RekeyPrewarning(context.Background(), previous, revised)
	if err != nil {
		t.Fatalf("rekey prewarning: %v", err)
	}
	if outcome != alert.RekeySuperseded {
		t.Fatalf("outcome = %v, want superseded", outcome)
	}
	var state string
	if err := f.db.QueryRowContext(context.Background(), `SELECT state FROM intents WHERE dedup_key = ?`, rekeyPrewarningKey).Scan(&state); err != nil {
		t.Fatalf("read superseded intent: %v", err)
	}
	if state != "cancelled" {
		t.Fatalf("superseded intent state = %q, want cancelled", state)
	}
	if got := f.count(`SELECT COUNT(*) FROM deliveries WHERE intent_id = ? AND state = 'cancelled'`, "intent-"+rekeyPrewarningKey); got != 1 {
		t.Fatalf("cancelled deliveries = %d, want 1", got)
	}

	reserved, err := f.intents().Reserved(context.Background(), gateProfileID, alert.KindPrewarning, "subject-b")
	if err != nil || !reserved {
		t.Fatalf("reserved(subject-b) = %t, %v; want true", reserved, err)
	}
	if reserved, err := f.intents().Reserved(context.Background(), gateProfileID, alert.KindPrewarning, "subject-c"); err != nil || reserved {
		t.Fatalf("reserved(subject-c) = %t, %v; want false", reserved, err)
	}
}

// gateTime returns one UTC instant on the gate fixture's fixed date.
func gateTime(hour, minute int) time.Time {
	return time.Date(2026, 11, 23, hour, minute, 0, 0, time.UTC)
}
