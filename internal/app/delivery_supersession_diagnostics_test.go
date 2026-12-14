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
	// One cancellation per decision: the superseded predecessor plus each of
	// the two cancelled frozen successors. The partial-group summary is the
	// fourth record.
	if len(records) != 4 {
		t.Fatalf("production log records = %d, want predecessor, two successor cancellations and one partial-group record: %v", len(records), records)
	}
	wantIDs := make(map[string]struct{}, len(parts))
	for _, part := range parts {
		wantIDs[store.NotificationDeliveryCorrelation(part.DeliveryID)] = struct{}{}
	}
	seenIDs := make(map[string]struct{}, len(parts))
	var (
		cancellations []map[string]any
		origin        map[string]any
		successors    map[string]any
	)
	for _, record := range records {
		if record["level"] != "INFO" {
			t.Fatalf("diagnostic level = %v, want INFO: %v", record["level"], record)
		}
		switch record["msg"] {
		case logging.MsgDeliveryCancellation:
			cancellations = append(cancellations, record)
			deliveryID, ok := record["delivery_id"].(string)
			if !ok || !deliveryIDPattern.MatchString(deliveryID) {
				t.Fatalf("cancellation delivery_id = %v, want opaque 32-hex identifier", record["delivery_id"])
			}
			if _, duplicate := seenIDs[deliveryID]; duplicate {
				t.Fatalf("duplicate cancellation delivery_id %s: %v", deliveryID, record)
			}
			seenIDs[deliveryID] = struct{}{}
		case logging.MsgFrozenSuccessorsCancelled:
			if successors != nil {
				t.Fatalf("duplicate partial-group record: %v", record)
			}
			successors = record
		default:
			t.Fatalf("unexpected diagnostic %q: %v", record["msg"], record)
		}
	}
	if len(cancellations) != 3 {
		t.Fatalf("cancellations = %d, want predecessor plus two successors: %v", len(cancellations), cancellations)
	}
	successorCancellations := 0
	for _, record := range cancellations {
		if record["delivery_state"] != "cancelled" || record["kind"] != "tomorrow_publication" {
			t.Fatalf("cancellation record = %v", record)
		}
		switch record["reason"] {
		case "publication_superseded":
			if origin != nil {
				t.Fatalf("duplicate supersession record: %v", record)
			}
			origin = record
		case "predecessor_terminal":
			if record["reason_code"] != "predecessor_terminal" {
				t.Fatalf("successor record = %v", record)
			}
			successorCancellations++
		default:
			t.Fatalf("unexpected cancellation reason: %v", record)
		}
	}
	if origin == nil {
		t.Fatalf("missing supersession record: %v", records)
	}
	if origin["delivery_id"] != store.NotificationDeliveryCorrelation(parts[0].DeliveryID) {
		t.Fatalf("supersession record delivery_id = %v, want the frozen predecessor", origin["delivery_id"])
	}
	if successorCancellations != 2 {
		t.Fatalf("successor cancellations = %d, want 2: %v", successorCancellations, cancellations)
	}
	if len(seenIDs) != len(wantIDs) {
		t.Fatalf("cancellation identities = %d, want %d: %v", len(seenIDs), len(wantIDs), records)
	}
	for id := range wantIDs {
		if _, ok := seenIDs[id]; !ok {
			t.Fatalf("missing cancellation for frozen part %s: %v", id, records)
		}
	}
	if successors == nil {
		t.Fatalf("missing partial-group record: %v", records)
	}
	if successors["reason"] != "part_predecessor_cancelled" ||
		successors["kind"] != "tomorrow_publication" || successors["cancelled"] != float64(2) {
		t.Fatalf("partial-group record = %v", successors)
	}
	for _, record := range append(cancellations, successors) {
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
