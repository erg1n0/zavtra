package app

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"energy-mk/internal/schedule/model"
	"energy-mk/internal/store"
)

func TestHealthReadUsesCallerTransaction(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	db, err := store.Open(ctx, filepath.Join(t.TempDir(), "transaction-reads.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	for _, query := range []string{
		`INSERT INTO regions(id,name) VALUES ('dnipro','Dnipro')`,
		`INSERT INTO operators(id,region_id,name) VALUES ('dnem','dnipro','DNEM')`,
	} {
		if _, err := tx.ExecContext(ctx, query); err != nil {
			t.Fatal(err)
		}
	}
	want := model.SourceHealth{Source: "miyinvertor", Region: "dnipro", Operator: "dnem", Declared: true, Enabled: true, ConsecutiveFailures: 2, ErrorClass: "fetch_failed"}
	if err := (&healthStore{}).saveSourceHealthTx(ctx, tx, want); err != nil {
		t.Fatal(err)
	}
	got, found, err := loadSourceHealthReader(ctx, tx, want.Source, want.Region, want.Operator)
	if err != nil || !found {
		t.Fatalf("read uncommitted health: found=%v err=%v", found, err)
	}
	if got.Source != want.Source || got.Region != want.Region || got.Operator != want.Operator || got.ConsecutiveFailures != 2 || got.ErrorClass != "fetch_failed" || !got.Enabled || !got.Declared {
		t.Fatalf("unexpected health: %+v", got)
	}
	if _, found, err := loadSourceHealthReader(ctx, tx, want.Source, "mykolaiv", want.Operator); err != nil || found {
		t.Fatalf("scope leaked: found=%v err=%v", found, err)
	}
	if err := tx.Rollback(); err != nil {
		t.Fatal(err)
	}
	if _, found, err := (&healthStore{db: db}).LoadSourceHealth(ctx, want.Source, want.Region, want.Operator); err != nil || found {
		t.Fatalf("rolled back health persisted: found=%v err=%v", found, err)
	}
}

func TestRecipientReadUsesCallerTransaction(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	db, err := store.Open(ctx, filepath.Join(t.TempDir(), "recipient-reads.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	if _, err := tx.ExecContext(ctx, `INSERT INTO users(id,chat_id,blocked,created_at,updated_at) VALUES (1,42,1,'now','now')`); err != nil {
		t.Fatal(err)
	}
	got, err := (&deliveryRecipients{db: db}).recipientReader(ctx, tx, 1, "")
	if err != nil || !got.Found || !got.Blocked || got.ChatID != 42 {
		t.Fatalf("uncommitted recipient: %+v err=%v", got, err)
	}
}

func TestSnapshotReadUsesCallerTransaction(t *testing.T) {
	f := newPipelineFixture(t)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := f.pipe.PollRound(ctx); err != nil {
		t.Fatal(err)
	}
	tx, err := f.db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	if _, err := tx.ExecContext(ctx, `UPDATE source_health SET incompatible = 1 WHERE region_id = 'mykolaiv'`); err != nil {
		t.Fatal(err)
	}
	snapshots, err := f.pipe.loadSnapshotsReader(ctx, tx, "mykolaiv", "mykolaivoblenergo", "1.1")
	if err != nil {
		t.Fatal(err)
	}
	if len(snapshots) == 0 {
		t.Fatal("missing snapshots")
	}
	for _, snapshot := range snapshots {
		if !snapshot.Stale {
			t.Fatal("uncommitted source rejection was not visible")
		}
		if len(snapshot.Intervals) == 0 {
			t.Fatal("transaction reader omitted intervals")
		}
	}
}

func TestSnapshotReadUsesTransactionDNEMMembership(t *testing.T) {
	f := newPipelineFixture(t)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := f.pipe.PollRound(ctx); err != nil {
		t.Fatal(err)
	}
	tx, err := f.db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	before, err := f.pipe.loadSnapshotsReader(ctx, tx, "dnipro", "dnem", "1.1")
	if err != nil || len(before) == 0 {
		t.Fatalf("current membership snapshots=%d err=%v", len(before), err)
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM dnem_publication_queues WHERE queue_key = '1.1'`); err != nil {
		t.Fatal(err)
	}
	after, err := f.pipe.loadSnapshotsReader(ctx, tx, "dnipro", "dnem", "1.1")
	if err != nil || len(after) != 0 {
		t.Fatalf("removed membership snapshots=%d err=%v", len(after), err)
	}
}
