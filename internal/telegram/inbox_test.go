package telegram

import (
	"context"
	"database/sql"
	"strings"
	"testing"
)

func TestInboxPermanentFailureIsVisibleAndAcknowledged(t *testing.T) {
	inbox, db := newTestInbox(t)
	ctx := context.Background()
	if err := inbox.Commit(ctx, []Update{{UpdateID: 7}, {UpdateID: 8}}, 9); err != nil {
		t.Fatal(err)
	}
	if err := inbox.MarkFailed(ctx, 7, "handler retries exhausted"); err != nil {
		t.Fatal(err)
	}
	if err := inbox.MarkFailed(ctx, 7, "replacement"); err != nil {
		t.Fatal(err)
	}
	if err := inbox.MarkProcessed(ctx, 7); err != nil {
		t.Fatal(err)
	}
	var failed, processed, reason string
	if err := db.QueryRowContext(ctx, `SELECT failed_at,processed_at,failure_reason FROM inbox_updates WHERE update_id=7`).Scan(&failed, &processed, &reason); err != nil {
		t.Fatal(err)
	}
	if failed != "2026-11-17T12:00:00Z" || processed != failed || reason != "handler retries exhausted" {
		t.Fatalf("failure marker = %q, %q, %q", failed, processed, reason)
	}
	pending, err := inbox.Pending(ctx, 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(pending) != 1 || pending[0].UpdateID != 8 {
		t.Fatalf("pending = %+v", pending)
	}
	if offset, err := inbox.Offset(ctx); err != nil || offset != 9 {
		t.Fatalf("offset = %d, %v", offset, err)
	}
	if err := inbox.MarkProcessed(ctx, 8); err != nil {
		t.Fatal(err)
	}
	if err := inbox.MarkFailed(ctx, 8, "late failure"); err != nil {
		t.Fatal(err)
	}
	var failedAt *string
	if err := db.QueryRowContext(ctx, `SELECT failed_at FROM inbox_updates WHERE update_id=8`).Scan(&failedAt); err != nil {
		t.Fatal(err)
	}
	if failedAt != nil {
		t.Fatal("successful acknowledgement overwritten by late failure")
	}
}

// TestInboxRedactsMessagePayloadAfterProcessingAndTerminalFailure proves the
// durable inbox never keeps identifying message content once an update is
// acknowledged. Only non-identifying metadata, the update id, the timestamps
// and the failure reason remain for administrative inspection.
func TestInboxRedactsMessagePayloadAfterProcessingAndTerminalFailure(t *testing.T) {
	inbox, db := newTestInbox(t)
	ctx := context.Background()
	updates := []Update{
		{UpdateID: 30, Message: &Message{
			MessageID: 1,
			From:      &User{ID: 4242, FirstName: "Олена", LastName: "Коваль", Username: "olena_k"},
			Chat:      Chat{ID: 777000, Type: "private"},
			Text:      "Моя адреса: вул. Соборна 12, квартира 7",
		}},
		{UpdateID: 31, Message: &Message{
			MessageID: 2,
			From:      &User{ID: 5151, FirstName: "Богдан", Username: "bohdan_777"},
			Chat:      Chat{ID: 777001, Type: "private"},
			Text:      "Секретний текст другого користувача",
		}},
	}
	if err := inbox.Commit(ctx, updates, 32); err != nil {
		t.Fatalf("commit: %v", err)
	}
	if err := inbox.MarkProcessed(ctx, 30); err != nil {
		t.Fatalf("mark processed: %v", err)
	}
	if err := inbox.MarkFailed(ctx, 31, "handler retries exhausted"); err != nil {
		t.Fatalf("mark failed: %v", err)
	}

	forbidden := []string{
		"Олена", "Коваль", "olena_k", "Богдан", "bohdan_777",
		"Соборна", "квартира", "Секретний", "секретний",
		"777000", "777001", "4242", "5151",
	}
	for _, updateID := range []int64{30, 31} {
		var (
			payload   string
			processed sql.NullString
		)
		if err := db.QueryRowContext(ctx, `
SELECT payload, processed_at FROM inbox_updates WHERE update_id = ?`, updateID).
			Scan(&payload, &processed); err != nil {
			t.Fatalf("read inbox row %d: %v", updateID, err)
		}
		if payload != inboxRedactedPayload {
			t.Fatalf("update %d payload = %q, want %q", updateID, payload, inboxRedactedPayload)
		}
		for _, secret := range forbidden {
			if strings.Contains(payload, secret) {
				t.Fatalf("update %d retained identifying content %q in %q", updateID, secret, payload)
			}
		}
		if !processed.Valid {
			t.Fatalf("update %d has no processed timestamp", updateID)
		}
	}

	var (
		failedAt sql.NullString
		reason   sql.NullString
	)
	if err := db.QueryRowContext(ctx, `
SELECT failed_at, failure_reason FROM inbox_updates WHERE update_id = 31`).
		Scan(&failedAt, &reason); err != nil {
		t.Fatalf("read failed row: %v", err)
	}
	if !failedAt.Valid || !reason.Valid || reason.String != "handler retries exhausted" {
		t.Fatalf("failure metadata = %q, %q; want retained timestamp and reason", failedAt.String, reason.String)
	}

	var rows int
	if err := db.QueryRowContext(ctx, `SELECT COUNT(*) FROM inbox_updates`).Scan(&rows); err != nil {
		t.Fatalf("count inbox rows: %v", err)
	}
	if rows != 2 {
		t.Fatalf("inbox rows = %d, want the acknowledged rows retained", rows)
	}
	if pending, err := inbox.Pending(ctx, 10); err != nil {
		t.Fatalf("pending: %v", err)
	} else if len(pending) != 0 {
		t.Fatalf("pending = %d, want every acknowledged row drained", len(pending))
	}
}
