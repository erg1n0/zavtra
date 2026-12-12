package store_test

import (
	"context"
	"database/sql"
	"errors"
	"path/filepath"
	"testing"

	"energy-mk/internal/store"
)

// semanticEventDB returns an owned disposable database with one seeded profile
// scope. It never reads application configuration or environment.
func semanticEventDB(t *testing.T) *sql.DB {
	t.Helper()
	ctx := context.Background()
	db, err := store.Open(ctx, filepath.Join(t.TempDir(), "semantic-events.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := db.Close(); err != nil {
			t.Error(err)
		}
	})
	for _, q := range []string{
		`INSERT INTO users(id,chat_id,created_at,updated_at) VALUES(1,1,'now','now')`,
		`INSERT INTO users(id,chat_id,created_at,updated_at) VALUES(2,2,'now','now')`,
		`INSERT INTO regions(id,name) VALUES('r','region')`,
		`INSERT INTO operators(id,region_id,name) VALUES('o','r','operator')`,
		`INSERT INTO queues(region_id,operator_id,queue_key) VALUES('r','o','1.1')`,
		`INSERT INTO profiles(id,user_id,region_id,operator_id,queue_key,created_at,updated_at) VALUES('p',1,'r','o','1.1','now','now')`,
		`INSERT INTO profiles(id,user_id,region_id,operator_id,queue_key,created_at,updated_at) VALUES('q',2,'r','o','1.1','now','now')`,
	} {
		if _, err := db.ExecContext(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	return db
}

func seedSemanticEvent(t *testing.T, db *sql.DB, id, dedup, profile, kind, subject, state string) {
	t.Helper()
	var subjectArg any
	if subject != "" {
		subjectArg = subject
	}
	if _, err := db.ExecContext(context.Background(), `
INSERT INTO intents(id,dedup_key,user_id,profile_id,kind,payload,payload_hash,state,not_before,expires_at,created_at,updated_at,semantic_subject)
VALUES(?,?,1,?,?,'{}','',?,'now','later','now','now',?)`,
		id, dedup, profile, kind, state, subjectArg); err != nil {
		t.Fatal(err)
	}
}

const (
	semanticRedSubject   = `["mykolaiv","moe","1.1","2026-12-10","2026-12-10T10:00:00Z","2026-12-10T11:00:00Z"]`
	semanticMovedSubject = `["mykolaiv","moe","1.1","2026-12-10","2026-12-10T12:00:00Z","2026-12-10T13:00:00Z"]`
	semanticOtherDateKey = `["mykolaiv","moe","1.1","2026-12-11","2026-12-10T10:00:00Z","2026-12-10T11:00:00Z"]`
)

// A re-keyed warning has a different dedup identity but the same semantic red
// event; an accepted outcome for the old key must reserve the subject.
func TestSemanticEventReservationBlocksRekeyReplay(t *testing.T) {
	ctx := context.Background()
	db := semanticEventDB(t)
	seedSemanticEvent(t, db, "accepted", "pw|p|official|moe|old-interval", "p", "prewarning", semanticRedSubject, "sent")

	got, err := store.SemanticEventReservation(ctx, db, store.SemanticEventKey{
		ProfileID: "p", Kind: "prewarning", Subject: semanticRedSubject,
	})
	if err != nil {
		t.Fatal(err)
	}
	if !got.Reserved || got.State != "sent" || got.IntentID != "accepted" {
		t.Fatalf("re-keyed subject reservation = %+v, want accepted row", got)
	}

	// A genuinely moved interval is a different semantic event.
	moved, err := store.SemanticEventReservation(ctx, db, store.SemanticEventKey{
		ProfileID: "p", Kind: "prewarning", Subject: semanticMovedSubject,
	})
	if err != nil {
		t.Fatal(err)
	}
	if moved.Reserved {
		t.Fatalf("moved interval unexpectedly reserved: %+v", moved)
	}
}

func TestSemanticEventReservationOnlyCountsAcceptedOrUncertain(t *testing.T) {
	ctx := context.Background()
	db := semanticEventDB(t)
	for _, state := range []string{"pending", "processing", "sending", "held", "cancelled", "expired", "failed", "skipped", "blocked"} {
		subject := `["mykolaiv","moe","1.1","2026-12-10","` + state + `"]`
		seedSemanticEvent(t, db, "id-"+state, "dedup-"+state, "p", "prewarning", subject, state)
		got, err := store.SemanticEventReservation(ctx, db, store.SemanticEventKey{ProfileID: "p", Kind: "prewarning", Subject: subject})
		if err != nil {
			t.Fatal(err)
		}
		if got.Reserved {
			t.Fatalf("state %q reserved an accepted/uncertain event: %+v", state, got)
		}
	}

	seedSemanticEvent(t, db, "uncertain", "dedup-uncertain", "p", "prewarning", semanticRedSubject, "uncertain")
	got, err := store.SemanticEventReservation(ctx, db, store.SemanticEventKey{ProfileID: "p", Kind: "prewarning", Subject: semanticRedSubject})
	if err != nil {
		t.Fatal(err)
	}
	if !got.Reserved || got.State != "uncertain" || got.IntentID != "uncertain" {
		t.Fatalf("uncertain reservation = %+v", got)
	}
}

func TestSemanticEventReservationPrefersAcceptedAndScopesExactly(t *testing.T) {
	ctx := context.Background()
	db := semanticEventDB(t)
	seedSemanticEvent(t, db, "uncertain-row", "dedup-a", "p", "prewarning", semanticRedSubject, "uncertain")
	seedSemanticEvent(t, db, "accepted-row", "dedup-b", "p", "prewarning", semanticRedSubject, "sent")
	// Same subject under another profile, kind or with no subject must not match.
	seedSemanticEvent(t, db, "other-profile", "dedup-c", "q", "prewarning", semanticOtherDateKey, "sent")
	seedSemanticEvent(t, db, "other-kind", "dedup-d", "p", "start", semanticOtherDateKey, "sent")
	seedSemanticEvent(t, db, "no-subject", "dedup-e", "p", "prewarning", "", "sent")

	got, err := store.SemanticEventReservation(ctx, db, store.SemanticEventKey{ProfileID: "p", Kind: "prewarning", Subject: semanticRedSubject})
	if err != nil {
		t.Fatal(err)
	}
	if !got.Reserved || got.State != "sent" || got.IntentID != "accepted-row" {
		t.Fatalf("accepted priority = %+v, want accepted-row", got)
	}

	for _, key := range []store.SemanticEventKey{
		{ProfileID: "p", Kind: "prewarning", Subject: semanticOtherDateKey},
	} {
		got, err := store.SemanticEventReservation(ctx, db, key)
		if err != nil {
			t.Fatal(err)
		}
		if got.Reserved {
			t.Fatalf("unrelated key %+v reserved: %+v", key, got)
		}
	}
	// The same subject under another kind is visible only for that kind.
	other, err := store.SemanticEventReservation(ctx, db, store.SemanticEventKey{ProfileID: "p", Kind: "start", Subject: semanticOtherDateKey})
	if err != nil {
		t.Fatal(err)
	}
	if !other.Reserved || other.IntentID != "other-kind" {
		t.Fatalf("other kind reservation = %+v", other)
	}
}

func TestSemanticEventReservationValidatesIdentity(t *testing.T) {
	ctx := context.Background()
	db := semanticEventDB(t)
	for name, key := range map[string]store.SemanticEventKey{
		"empty profile": {Kind: "prewarning", Subject: semanticRedSubject},
		"empty kind":    {ProfileID: "p", Subject: semanticRedSubject},
		"empty subject": {ProfileID: "p", Kind: "prewarning"},
		"control":       {ProfileID: "p", Kind: "prewarning", Subject: "subject\x00"},
		"oversized":     {ProfileID: "p", Kind: "prewarning", Subject: string(make([]byte, 513))},
	} {
		_, err := store.SemanticEventReservation(ctx, db, key)
		var defect *store.DecisionMappingError
		if !errors.As(err, &defect) {
			t.Fatalf("%s: expected mapping defect, got %v", name, err)
		}
	}
}

func TestSemanticEventReservationTxSeesOwnUncommittedRow(t *testing.T) {
	ctx := context.Background()
	db := semanticEventDB(t)
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	// The disposable DB has one connection, so the uncommitted row is inserted
	// through the same transaction that runs the read helper.
	if _, err := tx.ExecContext(ctx, `
INSERT INTO intents(id,dedup_key,user_id,profile_id,kind,payload,payload_hash,state,not_before,expires_at,created_at,updated_at,semantic_subject)
VALUES('tx-accepted','dedup-tx',1,'p','prewarning','{}','','sent','now','later','now','now',?)`, semanticRedSubject); err != nil {
		t.Fatal(err)
	}
	got, err := store.SemanticEventReservationTx(ctx, tx, store.SemanticEventKey{ProfileID: "p", Kind: "prewarning", Subject: semanticRedSubject})
	if err != nil {
		t.Fatal(err)
	}
	if !got.Reserved || got.IntentID != "tx-accepted" {
		t.Fatalf("transactional reservation = %+v", got)
	}
	if err := tx.Rollback(); err != nil {
		t.Fatal(err)
	}
	committed, err := store.SemanticEventReservation(ctx, db, store.SemanticEventKey{ProfileID: "p", Kind: "prewarning", Subject: semanticRedSubject})
	if err != nil {
		t.Fatal(err)
	}
	if committed.Reserved {
		t.Fatalf("rolled-back row reserved: %+v", committed)
	}
}

func TestSemanticEventReservationIsSelectOnly(t *testing.T) {
	ctx := context.Background()
	db := semanticEventDB(t)
	seedSemanticEvent(t, db, "accepted", "dedup", "p", "prewarning", semanticRedSubject, "sent")
	var before int
	if err := db.QueryRowContext(ctx, `SELECT COUNT(*) FROM intents`).Scan(&before); err != nil {
		t.Fatal(err)
	}
	if _, err := store.SemanticEventReservation(ctx, db, store.SemanticEventKey{ProfileID: "p", Kind: "prewarning", Subject: semanticRedSubject}); err != nil {
		t.Fatal(err)
	}
	var after int
	var state string
	if err := db.QueryRowContext(ctx, `SELECT COUNT(*) FROM intents`).Scan(&after); err != nil {
		t.Fatal(err)
	}
	if err := db.QueryRowContext(ctx, `SELECT state FROM intents WHERE id='accepted'`).Scan(&state); err != nil {
		t.Fatal(err)
	}
	if before != after || state != "sent" {
		t.Fatalf("query changed rows: before=%d after=%d state=%q", before, after, state)
	}
}
