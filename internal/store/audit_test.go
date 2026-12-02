package store_test

import (
	"context"
	"database/sql"
	"testing"

	"energy-mk/internal/store"
)

func TestAuditAppendSurvivesSubjectDeletion(t *testing.T) {
	db := openSchema(t)
	seedUser(t, db)
	ctx := context.Background()
	if err := store.WithTx(ctx, db, func(tx *sql.Tx) error {
		if err := store.EnsureSubject(ctx, tx, "opaque", 1); err != nil {
			return err
		}
		if err := store.EnsureSubject(ctx, tx, "opaque", 1); err != nil {
			return err
		}
		return store.Append(ctx, tx, "admin", "support_view", "ok", "opaque")
	}); err != nil {
		t.Fatal(err)
	}
	if err := store.WithTx(ctx, db, func(tx *sql.Tx) error { return store.EnsureSubject(ctx, tx, "other", 1) }); err == nil {
		t.Fatal("user mapped twice")
	}
	execSQL(t, db, `INSERT INTO users(id,chat_id,created_at,updated_at) VALUES (2,456,'now','now')`)
	if err := store.WithTx(ctx, db, func(tx *sql.Tx) error { return store.EnsureSubject(ctx, tx, "opaque", 2) }); err == nil {
		t.Fatal("subject mapped twice")
	}
	var id, created string
	if err := db.QueryRow(`SELECT id,created_at FROM audit_log`).Scan(&id, &created); err != nil {
		t.Fatal(err)
	}
	if id == "" || created == "" {
		t.Fatal("missing audit identity/time")
	}
	if err := store.WithTx(ctx, db, func(tx *sql.Tx) error { return store.DeleteSubject(ctx, tx, 1) }); err != nil {
		t.Fatal(err)
	}
	var count int
	if err := db.QueryRow(`SELECT count(*) FROM audit_subject_map`).Scan(&count); err != nil || count != 0 {
		t.Fatalf("mappings = %d: %v", count, err)
	}
	var actor, action, outcome, subject, after string
	if err := db.QueryRow(`SELECT actor,action,outcome,subject_ref,created_at FROM audit_log WHERE id=?`, id).Scan(&actor, &action, &outcome, &subject, &after); err != nil {
		t.Fatal(err)
	}
	if actor != "admin" || action != "support_view" || outcome != "ok" || subject != "opaque" || after != created {
		t.Fatal("audit row changed")
	}
	rejectSQL(t, db, `UPDATE audit_log SET outcome='changed'`)
	rejectSQL(t, db, `DELETE FROM audit_log`)
}
