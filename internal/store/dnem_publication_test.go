package store

import (
	"context"
	"database/sql"
	"errors"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"
)

func TestDNEMPublicationReplacementSurvivesRestart(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "catalogue.db") // Explicit isolated target; no environment DSN.
	db, err := Open(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if db != nil {
			db.Close()
		}
	}()
	for _, q := range []string{
		`INSERT INTO regions(id,name) VALUES ('dnipro','Dnipro')`,
		`INSERT INTO operators(id,region_id,name) VALUES ('dnem','dnipro','DNEM'),('tsek','dnipro','TSEK')`,
		`INSERT INTO queues VALUES ('dnipro','dnem','1.1','old'),('dnipro','tsek','1.1','other')`,
		`INSERT INTO queue_mappings VALUES ('miyinvertor','dnipro','dnem','1.1','1.1','old')`,
		`INSERT INTO users(id,chat_id,created_at,updated_at) VALUES (1,1,'now','now')`,
		`INSERT INTO profiles(id,user_id,region_id,operator_id,queue_key,created_at,updated_at) VALUES ('saved',1,'dnipro','dnem','1.1','now','now')`,
	} {
		if _, err := db.ExecContext(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := CurrentDNEMPublication(ctx, db); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("unvalidated bootstrap = %v", err)
	}
	p := DNEMPublication{Source: "miyinvertor", Region: "dnipro", Operator: "dnem", Digest: "first", FetchedAt: time.Date(2026, 12, 4, 10, 0, 0, 0, time.UTC), QueueIDs: []string{"1.1", "7.2"}}
	save := func() error {
		return WithTx(ctx, db, func(tx *sql.Tx) error { return ReplaceDNEMPublication(ctx, tx, p) })
	}
	if err := save(); err != nil {
		t.Fatal(err)
	}
	// Each rejected publication must preserve the complete prior validated set.
	for _, invalid := range []DNEMPublication{
		{Source: "miyinvertor", Region: "dnipro", Operator: "tsek", Digest: "bad", FetchedAt: p.FetchedAt, QueueIDs: []string{"1.1"}},
		{Source: p.Source, Region: p.Region, Operator: p.Operator, Digest: "empty", FetchedAt: p.FetchedAt},
		{Source: p.Source, Region: p.Region, Operator: p.Operator, Digest: "duplicate", FetchedAt: p.FetchedAt, QueueIDs: []string{"1.1", "1.1"}},
		{Source: p.Source, Region: p.Region, Operator: p.Operator, Digest: "malformed", FetchedAt: p.FetchedAt, QueueIDs: []string{"1.1", "1.2.3"}},
		{Source: p.Source, Region: p.Region, Operator: p.Operator, Digest: "long", FetchedAt: p.FetchedAt, QueueIDs: []string{strings.Repeat("1", 31) + ".1"}},
		{Source: p.Source, Region: p.Region, Operator: p.Operator, Digest: "many", FetchedAt: p.FetchedAt, QueueIDs: make([]string, MaxDNEMQueues+1)},
		{Source: p.Source, Region: p.Region, Operator: p.Operator, Digest: "old", FetchedAt: p.FetchedAt.Add(-time.Second), QueueIDs: []string{"9.1"}},
	} {
		if err := WithTx(ctx, db, func(tx *sql.Tx) error { return ReplaceDNEMPublication(ctx, tx, invalid) }); err == nil {
			t.Fatalf("accepted invalid publication %+v", invalid)
		}
		got, err := CurrentDNEMPublication(ctx, db)
		if err != nil || !reflect.DeepEqual(got, p) {
			t.Fatalf("invalid replacement changed catalogue: %+v, %v", got, err)
		}
	}
	// Inject a database failure after a first new ID was inserted. The entire
	// replacement, including newly created mapping/queue identities, rolls back.
	if _, err := db.ExecContext(ctx, `CREATE TRIGGER reject_test_queue BEFORE INSERT ON dnem_publication_queues WHEN NEW.queue_key='9.2' BEGIN SELECT RAISE(ABORT,'test failure'); END`); err != nil {
		t.Fatal(err)
	}
	failed := p
	failed.Digest = "failed"
	failed.QueueIDs = []string{"9.1", "9.2"}
	if err := WithTx(ctx, db, func(tx *sql.Tx) error { return ReplaceDNEMPublication(ctx, tx, failed) }); err == nil {
		t.Fatal("injected membership failure succeeded")
	}
	gotBefore, err := CurrentDNEMPublication(ctx, db)
	if err != nil || !reflect.DeepEqual(gotBefore, p) {
		t.Fatalf("partial replacement survived: %+v, %v", gotBefore, err)
	}
	var leaked int
	if err := db.QueryRowContext(ctx, `SELECT count(*) FROM queues WHERE queue_key='9.1'`).Scan(&leaked); err != nil || leaked != 0 {
		t.Fatalf("partial queue leaked: %d, %v", leaked, err)
	}
	if _, err := db.ExecContext(ctx, `DROP TRIGGER reject_test_queue`); err != nil {
		t.Fatal(err)
	}
	p.Digest = "second"
	p.FetchedAt = p.FetchedAt.Add(time.Minute)
	p.QueueIDs = []string{"7.2", "01.2"}
	if err := save(); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db = nil
	db, err = Open(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	got, err := CurrentDNEMPublication(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	if got.Digest != "second" || !got.FetchedAt.Equal(p.FetchedAt) || !reflect.DeepEqual(got.QueueIDs, []string{"01.2", "7.2"}) {
		t.Fatalf("current publication = %+v", got)
	}
	var key string
	if err := db.QueryRowContext(ctx, `SELECT queue_key FROM profiles WHERE id='saved'`).Scan(&key); err != nil || key != "1.1" {
		t.Fatalf("profile identity = %q, %v", key, err)
	}
	var n int
	if err := db.QueryRowContext(ctx, `SELECT count(*) FROM queue_mappings WHERE source_id='miyinvertor' AND operator_id='dnem' AND external_id='1.1'`).Scan(&n); err != nil || n != 1 {
		t.Fatalf("historical mapping = %d, %v", n, err)
	}
	if err := db.QueryRowContext(ctx, `SELECT count(*) FROM queues WHERE operator_id='tsek'`).Scan(&n); err != nil || n != 1 {
		t.Fatalf("other operator changed = %d, %v", n, err)
	}
}
