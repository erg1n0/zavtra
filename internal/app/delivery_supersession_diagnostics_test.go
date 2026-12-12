package app

import (
	"bytes"
	"context"
	"fmt"
	"net/http"
	"strconv"
	"testing"
	"time"

	"energy-mk/internal/clock"
	"energy-mk/internal/logging"
	"energy-mk/internal/store"
)

// A real supersession inside the wired pipeline must leave a production-visible
// record at the default info level, with only redacted fields. The outbox's raw
// identifiers and every other outbox message stay off the process log surface.
func TestProductionSupersessionDiagnosticIsRedactedAndNarrow(t *testing.T) {
	ctx := context.Background()
	cfg := pipelineConfig(t)
	now := clock.NewFakeClock(time.Date(2026, 11, 23, 10, 0, 0, 0, time.UTC))
	db := openTestDB(t, cfg)
	seedDayBoundaryClearEmergency(t, db, now.Now())
	fake := &fakeTransport{t: t, pages: miyinvertorFixtures(t)}
	var buf bytes.Buffer
	log, err := logging.New(&buf, "info")
	if err != nil {
		t.Fatalf("build info logger: %v", err)
	}
	pipe, err := NewPipeline(ctx, PipelineDeps{
		Config: cfg, DB: db, Clock: now,
		HTTPClient: &http.Client{Transport: fake}, Logger: log,
	})
	if err != nil {
		t.Fatalf("build pipeline: %v", err)
	}
	seedPipelineReference(t, db)

	stamp := now.Now().UTC().Format(time.RFC3339)
	exec := func(query string, args ...any) {
		t.Helper()
		if _, err := db.ExecContext(ctx, query, args...); err != nil {
			t.Fatalf("seed %q: %v", query, err)
		}
	}
	// An authoritative snapshot newer than the one frozen into the group makes
	// the real publication freshness hook supersede its next part.
	exec(`INSERT INTO source_health(source_id,region_id,operator_id,last_success_at,declared,enabled)
VALUES ('miyinvertor','mykolaiv','mykolaivoblenergo',?,1,1)`, stamp)
	exec(`INSERT INTO snapshots(id,source_id,region_id,operator_id,queue_key,date_label,
publication_state,fetched_at,has_published_at,first_observed_at,payload_version,canonical_digest,stale)
VALUES ('sup-snapshot','miyinvertor','mykolaiv','mykolaivoblenergo','1.1','2026-11-24',?,?,0,?,'test','new-digest',0)`,
		"scheduled", stamp, stamp)

	group := "tompub-group|4242|miyinvertor|2026-11-24"
	parts := make([]store.FrozenIntent, 0, 3)
	for i := range 3 {
		payload := `{"text":"part ` + strconv.Itoa(i) + `","region":"mykolaiv",` +
			`"operator":"mykolaivoblenergo","queue":"1.1","date_label":"2026-11-24",` +
			`"snapshot_digest":"old-digest","source":"miyinvertor"}`
		parts = append(parts, store.FrozenIntent{
			IntentID: fmt.Sprintf("sup-%d-i", i), DeliveryID: fmt.Sprintf("%032x", i+1),
			Kind: "tomorrow_publication", Payload: payload,
			UserID: 4242, ChatID: 777000, ProfileID: "profile-4242",
			SourceID: "miyinvertor", SourceEpoch: 1,
			NotBefore: stamp, ExpiresAt: now.Now().Add(4 * time.Hour).UTC().Format(time.RFC3339),
			CreatedAt: stamp,
		})
	}
	if _, duplicate, err := store.InsertFrozenIntents(ctx, db, group, parts, nil); err != nil || duplicate {
		t.Fatalf("insert frozen group: duplicate=%v err=%v", duplicate, err)
	}
	if _, err := pipe.outbox.ProcessOnce(ctx); err != nil {
		t.Fatalf("deliver superseded part: %v", err)
	}
	for _, part := range parts {
		state := ""
		if err := db.QueryRowContext(ctx, `SELECT state FROM intents WHERE id=?`, part.IntentID).Scan(&state); err != nil {
			t.Fatalf("read intent state: %v", err)
		}
		if state != "cancelled" {
			t.Fatalf("intent %s state = %q, want cancelled", part.IntentID, state)
		}
	}
	if len(fake.sent()) != 0 {
		t.Fatalf("superseded group sent %d messages", len(fake.sent()))
	}

	records := decodeDiagnosticRecords(t, &buf)
	if len(records) != 2 {
		t.Fatalf("production log records = %d, want only the two diagnostics: %v", len(records), records)
	}
	byMessage := map[string]map[string]any{}
	for _, record := range records {
		message, ok := record["msg"].(string)
		if !ok {
			t.Fatalf("record without message: %v", record)
		}
		if _, duplicate := byMessage[message]; duplicate {
			t.Fatalf("duplicate diagnostic %q: %v", message, record)
		}
		if record["level"] != "INFO" {
			t.Fatalf("diagnostic %q level = %v, want INFO", message, record["level"])
		}
		byMessage[message] = record
	}
	cancellation := byMessage[logging.MsgDeliveryCancellation]
	if cancellation == nil {
		t.Fatalf("missing supersession record: %v", records)
	}
	if cancellation["reason"] != "publication_superseded" ||
		cancellation["delivery_state"] != "cancelled" || cancellation["kind"] != "tomorrow_publication" {
		t.Fatalf("supersession record = %v", cancellation)
	}
	deliveryID, ok := cancellation["delivery_id"].(string)
	if !ok || !deliveryIDPattern.MatchString(deliveryID) {
		t.Fatalf("supersession record delivery_id = %v, want opaque 32-hex identifier", cancellation["delivery_id"])
	}
	successors := byMessage[logging.MsgFrozenSuccessorsCancelled]
	if successors == nil {
		t.Fatalf("missing partial-group record: %v", records)
	}
	if successors["reason"] != "part_predecessor_cancelled" ||
		successors["kind"] != "tomorrow_publication" || successors["cancelled"] != float64(2) {
		t.Fatalf("partial-group record = %v", successors)
	}
	for _, record := range []map[string]any{cancellation, successors} {
		for _, key := range []string{"group", "intent_key", "text", "profile_id", "user_id", "chat_id"} {
			if _, present := record[key]; present {
				t.Fatalf("diagnostic exposes %q: %v", key, record)
			}
		}
	}
	for _, leaked := range []string{group, "frozen:", "4242", "old-digest", "part 0"} {
		if bytes.Contains(buf.Bytes(), []byte(leaked)) {
			t.Fatalf("production log leaked %q: %q", leaked, buf.String())
		}
	}
}
