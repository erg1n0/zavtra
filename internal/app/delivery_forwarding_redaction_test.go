package app

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"energy-mk/internal/delivery"
	"energy-mk/internal/identity"
	"energy-mk/internal/logging"
	"energy-mk/internal/store"
)

// captureDeliveryForwarding builds the real forwarding boundary in front of a
// capturing JSON handler, so assertions see exactly what would reach the
// production log surface.
func captureDeliveryForwarding(t *testing.T) (*slog.Logger, *bytes.Buffer) {
	t.Helper()
	var buf bytes.Buffer
	return newDeliveryDiagnostics(slog.New(slog.NewJSONHandler(&buf, nil))), &buf
}

// TestDeliveryForwardingKeepsSuccessfulFanoutSilent pins the success side of
// the contract: a sent message owns no lifecycle record, and the fan-out plus
// forwarding path must not fabricate or duplicate one. Every send below
// succeeds, two profiles and one announcement fan-out are involved, and the
// captured output must stay empty.
func TestDeliveryForwardingKeepsSuccessfulFanoutSilent(t *testing.T) {
	f := newDeliveryIsolationFixture(t)
	f.member(1, 101)
	f.profile("p-home", 1, "home", 1, 0)
	f.profile("p-work", 1, "work", 1, 0)
	f.enqueue("start|home", "p-home", "start", "home start", delivery.QuietSuppress, false)
	f.enqueue("digest|home", "p-home", "digest", "home digest", delivery.QuietSuppress, false)
	f.enqueue("start|work", "p-work", "start", "work start", delivery.QuietSuppress, false)
	f.enqueue("digest|work", "p-work", "digest", "work digest", delivery.QuietSuppress, false)

	f.exec(`INSERT INTO admin_users(id,username,password_hash,totp_secret_encrypted,created_at,updated_at)
VALUES ('admin-1','admin','hash',x'00',?,?)`, isolationStamp, isolationStamp)
	f.exec(`INSERT INTO announcements(id,body,audience,created_by,created_at,updated_at)
VALUES ('ann-1','text','{"kind":"all"}','admin-1',?,?)`, isolationStamp, isolationStamp)
	fanout, err := delivery.NewFanout(f.db, delivery.FanoutOptions{
		Clock:      f.clock,
		Recipients: &deliveryRecipients{db: f.db, clock: f.clock},
	})
	if err != nil {
		t.Fatalf("new fanout: %v", err)
	}
	if _, err := fanout.Dispatch(context.Background(), delivery.FanoutRequest{
		AnnouncementID: "ann-1",
		Recipients:     []identity.UserID{1},
		Kind:           "announcement",
		Text:           "notice",
		ExpiresAt:      f.clock.Now().Add(time.Hour),
	}); err != nil {
		t.Fatalf("dispatch announcement: %v", err)
	}

	f.process()

	if sent := f.sender.sent(); len(sent) != 5 {
		t.Fatalf("sent = %d messages %v, want four profile messages plus one fan-out notice", len(sent), sent)
	}
	if records := decodeDiagnosticRecords(t, f.logs); len(records) != 0 {
		t.Fatalf("forwarded records = %v, want none for successful sends", records)
	}
	if raw := strings.TrimSpace(f.logs.String()); raw != "" {
		t.Fatalf("captured output = %q, want empty for successful sends", raw)
	}
}

// TestDeliveryForwardingForwardsEachOwnedTransitionOnce pins the transition
// side of the contract: each committed failure forwards exactly one record
// with its own opaque delivery identifier, successful siblings forward none,
// and the fan-out success adds no second copy.
func TestDeliveryForwardingForwardsEachOwnedTransitionOnce(t *testing.T) {
	f := newDeliveryIsolationFixture(t)
	f.member(1, 101)
	f.profile("p-home", 1, "home", 1, 0)
	f.profile("p-work", 1, "work", 1, 0)
	f.sender.fail = map[string]error{
		"home start":  delivery.Permanent(errors.New("bot api rejected chat 101")),
		"work digest": delivery.Permanent(errors.New("bot api rejected chat 101")),
	}
	f.enqueue("start|home", "p-home", "start", "home start", delivery.QuietSuppress, false)
	f.enqueue("digest|home", "p-home", "digest", "home digest", delivery.QuietSuppress, false)
	f.enqueue("start|work", "p-work", "start", "work start", delivery.QuietSuppress, false)
	f.enqueue("digest|work", "p-work", "digest", "work digest", delivery.QuietSuppress, false)

	f.exec(`INSERT INTO admin_users(id,username,password_hash,totp_secret_encrypted,created_at,updated_at)
VALUES ('admin-1','admin','hash',x'00',?,?)`, isolationStamp, isolationStamp)
	f.exec(`INSERT INTO announcements(id,body,audience,created_by,created_at,updated_at)
VALUES ('ann-1','text','{"kind":"all"}','admin-1',?,?)`, isolationStamp, isolationStamp)
	fanout, err := delivery.NewFanout(f.db, delivery.FanoutOptions{
		Clock:      f.clock,
		Recipients: &deliveryRecipients{db: f.db, clock: f.clock},
	})
	if err != nil {
		t.Fatalf("new fanout: %v", err)
	}
	if _, err := fanout.Dispatch(context.Background(), delivery.FanoutRequest{
		AnnouncementID: "ann-1",
		Recipients:     []identity.UserID{1},
		Kind:           "announcement",
		Text:           "notice",
		ExpiresAt:      f.clock.Now().Add(time.Hour),
	}); err != nil {
		t.Fatalf("dispatch announcement: %v", err)
	}

	f.process()

	if sent := f.sender.sent(); len(sent) != 3 {
		t.Fatalf("sent = %v, want the two healthy profile messages and the notice", sent)
	}
	if state := f.deliveryState("start|home"); state != "failed" {
		t.Fatalf("home start delivery = %q, want failed", state)
	}
	if state := f.deliveryState("digest|work"); state != "failed" {
		t.Fatalf("work digest delivery = %q, want failed", state)
	}

	records := decodeDiagnosticRecords(t, f.logs)
	if len(records) != 2 {
		t.Fatalf("forwarded records = %d %v, want one operational record per failed delivery", len(records), records)
	}
	owned := map[string]int{}
	byKind := map[string]int{}
	for _, record := range records {
		id, ok := record["delivery_id"].(string)
		if !ok || !deliveryIDPattern.MatchString(id) {
			t.Fatalf("delivery_id = %v, want opaque 32-hex identifier", record["delivery_id"])
		}
		if record["msg"] != logging.MsgDeliveryTerminal {
			t.Fatalf("unexpected forwarded message %v", record["msg"])
		}
		if record["error_class"] != "permanent" || record["delivery_state"] != "failed" ||
			record["attempt"] != float64(1) {
			t.Fatalf("terminal record fields = %v", record)
		}
		// The committed decision facts ride on the one existing record.
		if record["reason_code"] != "delivery_rejected" || record["description_version"] != float64(1) {
			t.Fatalf("decision fields = %v", record)
		}
		owned[id]++
		byKind[record["kind"].(string)]++
	}
	if len(owned) != 2 {
		t.Fatalf("owned deliveries = %v, want two", owned)
	}
	for id, count := range owned {
		if count != 1 {
			t.Fatalf("delivery %s records=%d, want exactly one", id, count)
		}
	}
	if byKind["start"] != 1 || byKind["digest"] != 1 || len(byKind) != 2 {
		t.Fatalf("forwarded kinds = %v, want one start and one digest", byKind)
	}
	for _, forbidden := range []string{"p-home", "p-work", "home start", "work digest", "bot api rejected", "chat 101", "notice"} {
		if strings.Contains(f.logs.String(), forbidden) {
			t.Fatalf("captured output leaks %q: %s", forbidden, f.logs.String())
		}
	}
}

// deliveryRedactionFixture holds the realistic identity values that must never
// reach the process surface. The deduplication key and the frozen group key
// use the production formats so a substring leak anywhere in the output is
// detected.
type deliveryRedactionFixture struct {
	dedupKey  string
	groupKey  string
	profileID string
	source    string
	operator  string
	interval  string
	userID    string
	chatID    string
	member    string
	rawError  string
}

func newDeliveryRedactionFixture() deliveryRedactionFixture {
	f := deliveryRedactionFixture{
		profileID: "profile-home-4242",
		source:    "miyinvertor",
		operator:  "dnem",
		interval:  "iv-777",
		userID:    "4242",
		chatID:    "9911",
		member:    "member-7777",
		rawError:  "telegram: bot api rejected chat 9911 for member-7777",
	}
	f.dedupKey = fmt.Sprintf("pw|%s|%s|%s|%s", f.profileID, f.source, f.operator, f.interval)
	f.groupKey = fmt.Sprintf("tompub-group|%s-tomorrow|%s|%s|2026-12-09", f.profileID, f.source, f.operator)
	return f
}

func (f deliveryRedactionFixture) identityArgs() []any {
	return []any{
		slog.String("intent_key", f.dedupKey),
		slog.String("group", f.groupKey),
		slog.String("profile_id", f.profileID),
		slog.String("user_id", f.userID),
		slog.String("chat_id", f.chatID),
		slog.String("member", f.member),
		slog.String("error", f.rawError),
	}
}

func (f deliveryRedactionFixture) forbidden() []string {
	return []string{
		f.dedupKey, f.groupKey, f.profileID, f.source, f.operator,
		f.interval, f.userID, f.chatID, f.member, f.rawError,
		"pw|", "tompub-group|", "bot api rejected",
		`"intent_key"`, `"profile_id"`, `"user_id"`, `"chat_id"`, `"group"`, `"error"`,
	}
}

// TestDeliveryForwardingRedactsWholeOutput feeds the real forwarding boundary
// records whose attributes carry real-format dedup keys, frozen group keys,
// profile/member/chat/user identifiers, and contextual error text. Every
// allowlisted carrier is exercised: values are either dropped with their
// record or rebuilt from the closed set, and the entire captured output stays
// free of raw identity values and raw error text.
func TestDeliveryForwardingRedactsWholeOutput(t *testing.T) {
	f := newDeliveryRedactionFixture()
	logger, buf := captureDeliveryForwarding(t)
	ctx := context.Background()
	validID := func(n int) string { return fmt.Sprintf("%032x", n) }

	// One forwarded record per owned transition, each carrying identity values
	// under keys outside the allowlist or under no key at all.
	logger.ErrorContext(ctx, logging.MsgDeliveryTerminal,
		append([]any{
			slog.String("delivery_id", validID(1)),
			slog.Int64("attempt", 2),
			slog.String("error_class", "permanent"),
			slog.String("delivery_state", "failed"),
			slog.String("kind", "start"),
			slog.String("reason", "permanent"),
		}, f.identityArgs()...)...)
	logger.InfoContext(ctx, logging.MsgDeliveryRetryScheduled,
		append([]any{
			slog.String("delivery_id", validID(2)),
			slog.Int64("attempt", 1),
			slog.String("error_class", "rate_limited"),
			slog.String("delivery_state", "pending"),
			slog.String("kind", "digest"),
			slog.String("reason", "retryable"),
		}, f.identityArgs()...)...)
	logger.InfoContext(ctx, logging.MsgDeliveryCancellation,
		append([]any{
			slog.String("delivery_id", validID(3)),
			slog.String("delivery_state", "cancelled"),
			slog.String("kind", "tomorrow_publication"),
			slog.String("reason", "publication_superseded"),
		}, f.identityArgs()...)...)
	logger.InfoContext(ctx, logging.MsgDeliveryTerminalSkip,
		append([]any{
			slog.String("delivery_id", validID(4)),
			slog.String("delivery_state", "skipped"),
			slog.String("kind", "prewarning"),
			slog.String("reason", "recipient_missing"),
		}, f.identityArgs()...)...)
	logger.InfoContext(ctx, logging.MsgFrozenSuccessorsCancelled,
		append([]any{
			slog.String("kind", "tomorrow_publication"),
			slog.String("reason", "part_predecessor_cancelled"),
			slog.Int64("cancelled", 3),
		}, f.identityArgs()...)...)

	// Value smuggling: an identity value placed under an allowlisted key must
	// drop the whole record, not pass through as an opaque value.
	logger.ErrorContext(ctx, logging.MsgDeliveryTerminal,
		slog.String("delivery_id", f.dedupKey),
		slog.Int64("attempt", 1),
		slog.String("error_class", "permanent"),
		slog.String("delivery_state", "failed"),
		slog.String("kind", "start"),
		slog.String("reason", "permanent"))
	logger.ErrorContext(ctx, logging.MsgDeliveryTerminal,
		slog.String("delivery_id", validID(5)),
		slog.String("error_class", f.profileID),
		slog.String("delivery_state", "failed"),
		slog.String("kind", "start"))
	logger.ErrorContext(ctx, logging.MsgDeliveryTerminal,
		slog.String("delivery_id", validID(6)),
		slog.String("error_class", "permanent"),
		slog.String("delivery_state", "failed"),
		slog.String("kind", f.groupKey))
	logger.InfoContext(ctx, logging.MsgDeliveryCancellation,
		slog.String("delivery_id", validID(7)),
		slog.String("delivery_state", "cancelled"),
		slog.String("kind", "digest"),
		slog.String("reason", f.rawError))
	logger.InfoContext(ctx, logging.MsgDeliveryRetryScheduled,
		slog.String("delivery_id", validID(8)),
		slog.Int64("attempt", 0),
		slog.String("error_class", "rate_limited"),
		slog.String("delivery_state", "pending"),
		slog.String("kind", "digest"),
		slog.String("reason", "retryable"))
	logger.InfoContext(ctx, logging.MsgFrozenSuccessorsCancelled,
		slog.String("kind", "digest"),
		slog.String("reason", "part_predecessor_failed"),
		slog.Int64("cancelled", 0))
	logger.InfoContext(ctx, logging.MsgFrozenSuccessorsCancelled,
		slog.String("kind", "digest"),
		slog.String("reason", "part_predecessor_failed"),
		slog.String("cancelled", "3"))
	logger.InfoContext(ctx, f.dedupKey,
		slog.String("delivery_id", validID(9)),
		slog.String("delivery_state", "skipped"),
		slog.String("kind", "digest"),
		slog.String("reason", "not_due"))

	records := decodeDiagnosticRecords(t, buf)
	if len(records) != 5 {
		t.Fatalf("forwarded records = %d %v, want the five owned transitions only", len(records), records)
	}
	wantAttrs := map[string][]string{
		logging.MsgDeliveryTerminal:          {"delivery_id", "attempt", "error_class", "delivery_state", "kind", "reason"},
		logging.MsgDeliveryRetryScheduled:    {"delivery_id", "attempt", "error_class", "delivery_state", "kind", "reason"},
		logging.MsgDeliveryCancellation:      {"delivery_id", "delivery_state", "kind", "reason"},
		logging.MsgDeliveryTerminalSkip:      {"delivery_id", "delivery_state", "kind", "reason"},
		logging.MsgFrozenSuccessorsCancelled: {"kind", "reason", "cancelled"},
	}
	seen := map[string]int{}
	for _, record := range records {
		message, _ := record["msg"].(string)
		want, ok := wantAttrs[message]
		if !ok {
			t.Fatalf("unexpected forwarded message %q: %v", message, record)
		}
		for key := range record {
			switch key {
			case "time", "level", "msg":
				continue
			}
			allowed := false
			for _, wantKey := range want {
				if key == wantKey {
					allowed = true
					break
				}
			}
			if !allowed {
				t.Fatalf("%q record carries non-allowlisted attribute %q: %v", message, key, record)
			}
		}
		if id, ok := record["delivery_id"].(string); ok {
			seen[message+"|"+id]++
		}
	}
	for key, count := range seen {
		if count != 1 {
			t.Fatalf("transition %s forwarded %d times: %v", key, count, records)
		}
	}
	raw := buf.String()
	for _, forbidden := range f.forbidden() {
		if strings.Contains(raw, forbidden) {
			t.Fatalf("captured output leaks %q: %s", forbidden, raw)
		}
	}
}
func TestDeliveryForwardingAcceptsCatalogueReasonsAndRejectsUnknown(t *testing.T) {
	logger, buf := captureDeliveryForwarding(t)
	validID := func(n int) string { return fmt.Sprintf("%032x", n) }
	for i, reason := range []string{"predecessor_terminal", "superseded", "notifications_disabled", "profile_changed"} {
		logger.Info(logging.MsgDeliveryCancellation,
			slog.String("delivery_id", validID(i+1)),
			slog.String("delivery_state", "cancelled"),
			slog.String("kind", "start"),
			slog.String("reason", reason))
	}
	logger.Info(logging.MsgDeliveryCancellation,
		slog.String("delivery_id", validID(10)),
		slog.String("delivery_state", "cancelled"),
		slog.String("kind", "start"),
		slog.String("reason", "not_a_catalogue_reason"))
	records := decodeDiagnosticRecords(t, buf)
	if len(records) != 4 {
		t.Fatalf("forwarded records = %d, want four catalogue reasons: %v", len(records), records)
	}
}

func TestDeliveryForwardingFrozenRetryUsesOpaqueCorrelation(t *testing.T) {
	logger, buf := captureDeliveryForwarding(t)
	id := "FROZEN7DELIVERY7ID7NON7HEX00"
	logger.Info(logging.MsgDeliveryRetryScheduled, "delivery_id", id, "attempt", 1,
		"error_class", "unreachable", "delivery_state", "pending",
		"kind", "digest", "reason", "retryable")
	records := decodeDiagnosticRecords(t, buf)
	if len(records) != 1 || records[0]["delivery_id"] != store.NotificationDeliveryCorrelation(id) {
		t.Fatalf("frozen retry records = %v", records)
	}
	if strings.Contains(buf.String(), id) {
		t.Fatal("raw frozen ID leaked")
	}
}

func TestDeliveryDecisionForwardingUsesOpaqueCorrelation(t *testing.T) {
	logger, buf := captureDeliveryForwarding(t)
	rawID := "FROZEN7DELIVERY7ID7NON7HEX00"
	logger.Info("notification decision committed",
		"delivery_id", rawID,
		"reason_code", "quiet_hours",
		"description_version", 1,
		"decided_at", "2026-12-10T12:30:00Z",
		"source", "miyinvertor",
		"region", "dnipro",
		"operator", "dnipro",
		"queue", "queue-1",
	)
	records := decodeDiagnosticRecords(t, buf)
	if len(records) != 1 {
		t.Fatalf("records = %v, want one decision record", records)
	}
	record := records[0]
	if record["delivery_id"] != store.NotificationDeliveryCorrelation(rawID) {
		t.Fatalf("correlation = %v, want stable projection", record["delivery_id"])
	}
	if strings.Contains(buf.String(), rawID) {
		t.Fatalf("raw delivery ID leaked: %s", buf.String())
	}
}

// TestDeliveryForwardingRedactsConcurrentAttempts runs many overlapping
// forwarding calls through one handler. Each attempt must reach the surface
// exactly once with its own opaque identifier, and the shared output must not
// contain any concurrent attempt's identity values.
func TestDeliveryForwardingRedactsConcurrentAttempts(t *testing.T) {
	logger, buf := captureDeliveryForwarding(t)
	const workers = 32
	ids := make([]string, workers)
	var wg sync.WaitGroup
	for i := range workers {
		ids[i] = fmt.Sprintf("%032x", i+1)
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			dedupKey := fmt.Sprintf("pw|profile-%d|miyinvertor|dnem|iv-%d", 9000+i, i)
			groupKey := fmt.Sprintf("tompub-group|profile-%d-tomorrow|miyinvertor|dnem|2026-12-09", 9000+i)
			logger.InfoContext(context.Background(), logging.MsgDeliveryRetryScheduled,
				slog.String("delivery_id", ids[i]),
				slog.Int64("attempt", 1),
				slog.String("error_class", "rate_limited"),
				slog.String("delivery_state", "pending"),
				slog.String("kind", "digest"),
				slog.String("reason", "retryable"),
				slog.String("intent_key", dedupKey),
				slog.String("group", groupKey),
				slog.String("error", fmt.Sprintf("telegram: chat %d rejected", 9000+i)))
		}(i)
	}
	wg.Wait()

	records := decodeDiagnosticRecords(t, buf)
	if len(records) != workers {
		t.Fatalf("forwarded records = %d, want exactly one per concurrent attempt", len(records))
	}
	seen := map[string]int{}
	for _, record := range records {
		id, ok := record["delivery_id"].(string)
		if !ok || !deliveryIDPattern.MatchString(id) {
			t.Fatalf("delivery_id = %v, want opaque 32-hex identifier", record["delivery_id"])
		}
		if record["msg"] != logging.MsgDeliveryRetryScheduled || record["attempt"] != float64(1) {
			t.Fatalf("concurrent record fields = %v", record)
		}
		seen[id]++
	}
	for i, id := range ids {
		if got := seen[store.NotificationDeliveryCorrelation(id)]; got != 1 {
			t.Fatalf("delivery %d forwarded %d times, want once", i+1, got)
		}
	}
	raw := buf.String()
	for i := range workers {
		for _, forbidden := range []string{
			fmt.Sprintf("pw|profile-%d|miyinvertor|dnem|iv-%d", 9000+i, i),
			fmt.Sprintf("tompub-group|profile-%d-tomorrow", 9000+i),
			fmt.Sprintf("telegram: chat %d rejected", 9000+i),
		} {
			if strings.Contains(raw, forbidden) {
				t.Fatalf("concurrent output leaks %q", forbidden)
			}
		}
	}
}
