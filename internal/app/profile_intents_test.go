package app

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"energy-mk/internal/alert"
	"energy-mk/internal/clock"
	"energy-mk/internal/delivery"
	"energy-mk/internal/identity"
	"energy-mk/internal/profile"
	"energy-mk/internal/store"
)

// These tests cover change task 4.3 against the production intent adapter.
// A scope change cancels only pending schedule-derived intents for the user's
// active profile and their pending deliveries, leaving announcements, other
// profiles, and other users untouched. A lead change re-evaluates the same
// pending pre-warning row in place (same id and dedup key, same delivery), so a
// restart or a repeated change can never duplicate the warning. Sent and
// in-flight rows are never modified, and a rejected or rolled-back change
// leaves every pending row exactly as it was.

type intentInvalidation struct {
	userID identity.UserID
	reason string
}

type leadReschedule struct {
	userID  identity.UserID
	minutes int
	reason  string
}

// recordingIntentInvalidator observes the exact reason and lead the profile
// service passes and delegates to the production adapter, so the assertions
// cover both the service seam and the real SQL.
type recordingIntentInvalidator struct {
	calls       *[]intentInvalidation
	reschedules *[]leadReschedule
	inner       profile.TxIntentInvalidator
}

func (r *recordingIntentInvalidator) Invalidate(ctx context.Context, userID identity.UserID, reason string) error {
	*r.calls = append(*r.calls, intentInvalidation{userID: userID, reason: reason})
	return r.inner.Invalidate(ctx, userID, reason)
}

func (r *recordingIntentInvalidator) InvalidateProfile(ctx context.Context, userID identity.UserID, profileID string, reason string) error {
	*r.calls = append(*r.calls, intentInvalidation{userID: userID, reason: reason})
	return r.inner.InvalidateProfile(ctx, userID, profileID, reason)
}

func (r *recordingIntentInvalidator) RescheduleLead(ctx context.Context, userID identity.UserID, minutes int, reason string) error {
	*r.reschedules = append(*r.reschedules, leadReschedule{userID: userID, minutes: minutes, reason: reason})
	rescheduler, ok := r.inner.(profile.LeadIntentRescheduler)
	if !ok {
		return errors.New("test: inner invalidator does not reschedule leads")
	}
	return rescheduler.RescheduleLead(ctx, userID, minutes, reason)
}

func (r *recordingIntentInvalidator) WithTx(tx *sql.Tx) profile.IntentInvalidator {
	return &recordingIntentInvalidator{
		calls:       r.calls,
		reschedules: r.reschedules,
		inner:       r.inner.WithTx(tx).(profile.TxIntentInvalidator),
	}
}

var (
	_ profile.TxIntentInvalidator   = (*recordingIntentInvalidator)(nil)
	_ profile.LeadIntentRescheduler = (*recordingIntentInvalidator)(nil)
)

var intentTestNow = time.Date(2026, 11, 17, 12, 0, 0, 0, time.UTC)

type intentFixture struct {
	db             *sql.DB
	clock          *clock.FakeClock
	invalidator    *profileIntents
	service        *profile.Service
	profileID      string
	otherProfileID string
}

func newIntentFixture(t *testing.T, wrap func(profile.TxIntentInvalidator) profile.IntentInvalidator) *intentFixture {
	t.Helper()
	ctx := context.Background()
	db, err := store.Open(ctx, filepath.Join(t.TempDir(), "profile-intents.db"))
	if err != nil {
		t.Fatalf("open test database: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	seedProfileIntentCatalog(t, db)

	now := clock.NewFakeClock(intentTestNow)
	invalidator := newProfileIntents(db, now)
	var service *profile.Service
	if wrap == nil {
		// Exercises the same constructor the pipeline uses.
		service, err = newProfileService(db, now, "miyinvertor")
		if err != nil {
			t.Fatalf("new profile service: %v", err)
		}
	} else {
		service, err = profile.New(db, profile.Options{
			Clock:   now,
			Source:  "miyinvertor",
			Intents: wrap(invalidator),
		})
		if err != nil {
			t.Fatalf("new profile service: %v", err)
		}
	}

	if _, err := service.Start(ctx, profile.Contact{UserID: 42, ChatID: 42, DisplayName: "Тест"}); err != nil {
		t.Fatalf("start profile: %v", err)
	}
	if _, err := service.SelectRegion(ctx, 42, "mykolaiv"); err != nil {
		t.Fatalf("select region: %v", err)
	}
	active, err := service.SelectQueue(ctx, 42, "1.1")
	if err != nil {
		t.Fatalf("select queue: %v", err)
	}
	// A second, inactive profile proves scope invalidation selects the active
	// profile only instead of every profile of the user.
	otherID := "profile-other"
	if _, err := db.Exec(`INSERT INTO profiles(id,user_id,region_id,operator_id,queue_key,active,created_at,updated_at)
VALUES (?,42,'mykolaiv','obl','1.2',0,?,?)`, otherID, "2026-11-17T12:00:00Z", "2026-11-17T12:00:00Z"); err != nil {
		t.Fatalf("seed other profile: %v", err)
	}
	return &intentFixture{
		db:             db,
		clock:          now,
		invalidator:    invalidator,
		service:        service,
		profileID:      active.ID,
		otherProfileID: otherID,
	}
}

func (f *intentFixture) activeProfile(t *testing.T) profile.Profile {
	t.Helper()
	active, err := f.service.ActiveProfile(context.Background(), 42)
	if err != nil {
		t.Fatalf("active profile: %v", err)
	}
	return active
}

func seedProfileIntentCatalog(t *testing.T, db *sql.DB) {
	t.Helper()
	stmts := []string{
		`INSERT INTO regions(id,name,enabled) VALUES ('mykolaiv','Миколаївська область',1)`,
		`INSERT INTO operators(id,region_id,name) VALUES ('obl','mykolaiv','Миколаївобленерго')`,
		`INSERT INTO queues(region_id,operator_id,queue_key,name) VALUES ('mykolaiv','obl','1.1','1.1')`,
		`INSERT INTO queues(region_id,operator_id,queue_key,name) VALUES ('mykolaiv','obl','1.2','1.2')`,
		`INSERT INTO queues(region_id,operator_id,queue_key,name) VALUES ('mykolaiv','obl','1.3','1.3')`,
		`INSERT INTO queue_mappings(source_id,region_id,operator_id,external_id,queue_key,verified_at) VALUES ('miyinvertor','mykolaiv','obl','mk-1.1','1.1','2026-11-17T00:00:00Z')`,
		`INSERT INTO queue_mappings(source_id,region_id,operator_id,external_id,queue_key,verified_at) VALUES ('miyinvertor','mykolaiv','obl','mk-1.2','1.2','2026-11-17T00:00:00Z')`,
		`INSERT INTO queue_mappings(source_id,region_id,operator_id,external_id,queue_key,verified_at) VALUES ('miyinvertor','mykolaiv','obl','mk-1.3','1.3','2026-11-17T00:00:00Z')`,
	}
	for _, stmt := range stmts {
		if _, err := db.Exec(stmt); err != nil {
			t.Fatalf("seed %q: %v", stmt, err)
		}
	}
}

type storedIntent struct {
	id        string
	dedupKey  string
	userID    identity.UserID
	profileID string
	kind      string
	payload   any
	state     string
	notBefore time.Time
	expiresAt time.Time
}

func TestQuietChangeCancelsClaimedUnstartedBoundaryOnly(t *testing.T) {
	f := newIntentFixture(t, nil)
	for _, item := range []struct{ id, state, kind string }{
		{"boundary", "processing", string(alert.KindQuietPrewindow)},
		{"individual", "processing", string(alert.KindStart)},
		{"started", "sending", string(alert.KindQuietPostwindow)},
	} {
		f.insertIntent(t, storedIntent{id: item.id, dedupKey: item.id, profileID: f.profileID, kind: item.kind, payload: map[string]string{}, state: item.state, notBefore: intentTestNow, expiresAt: intentTestNow.Add(time.Hour)})
		f.insertDelivery(t, "delivery-"+item.id, item.id, 42, "in_flight")
	}
	window, err := profile.ParseQuietHours("23:00", "07:00")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.service.SetQuietHours(context.Background(), 42, &window); err != nil {
		t.Fatal(err)
	}
	if got := f.intentState(t, "boundary"); got != "cancelled" {
		t.Fatalf("claimed boundary state = %q, want cancelled", got)
	}
	if got := f.intentState(t, "individual"); got != "processing" {
		t.Fatalf("individual state = %q, want processing", got)
	}
	if got := f.intentState(t, "started"); got != "sending" {
		t.Fatalf("started boundary state = %q, want sending", got)
	}
}

func TestSilenceToggleNeverRevivesClaimedBoundary(t *testing.T) {
	f := newIntentFixture(t, nil)
	f.insertIntent(t, storedIntent{id: "claimed-boundary", dedupKey: "claimed-boundary", profileID: f.profileID, kind: string(alert.KindQuietPrewindow), payload: map[string]string{}, state: "processing", notBefore: intentTestNow, expiresAt: intentTestNow.Add(time.Hour)})
	f.insertDelivery(t, "delivery-claimed-boundary", "claimed-boundary", 42, "in_flight")
	if _, err := f.service.SetSilence(context.Background(), 42, f.profileID, true); err != nil {
		t.Fatal(err)
	}
	if _, err := f.service.SetSilence(context.Background(), 42, f.profileID, false); err != nil {
		t.Fatal(err)
	}
	if got := f.intentState(t, "claimed-boundary"); got != "cancelled" {
		t.Fatalf("claimed boundary after silence toggle = %q, want cancelled", got)
	}
}

func TestProfileInvalidationPersistsTerminalReasons(t *testing.T) {
	for _, tc := range []struct{ change, want string }{
		{profile.ReasonScopeChange, "scope_changed"},
		{profile.ReasonSilence, "notifications_disabled"},
		{"quiet_change", "profile_changed"},
		{profile.ReasonDeletion, "deletion_requested"},
	} {
		t.Run(tc.change, func(t *testing.T) {
			f := newIntentFixture(t, nil)
			f.insertIntent(t, storedIntent{id: "pending", dedupKey: "pending", profileID: f.profileID, kind: string(alert.KindQuietPrewindow), payload: map[string]string{}, state: "pending", notBefore: intentTestNow, expiresAt: intentTestNow.Add(time.Hour)})
			f.insertDelivery(t, "delivery-pending", "pending", 42, "pending")
			if err := f.invalidator.Invalidate(context.Background(), 42, tc.change); err != nil {
				t.Fatal(err)
			}
			var state, reason string
			if err := f.db.QueryRow(`SELECT state,COALESCE(terminal_reason_code,'') FROM deliveries WHERE id='delivery-pending'`).Scan(&state, &reason); err != nil {
				t.Fatal(err)
			}
			if state != "cancelled" || reason != tc.want {
				t.Fatalf("delivery = %s/%s, want cancelled/%s", state, reason, tc.want)
			}
		})
	}
}

func TestAlertCancellationRecordsSupersededAndProtectsTerminalIntent(t *testing.T) {
	f := newIntentFixture(t, nil)
	for _, row := range []struct{ id, state string }{{"pending-alert", "pending"}, {"sent-alert", "sent"}} {
		f.insertIntent(t, storedIntent{id: row.id, dedupKey: row.id, profileID: f.profileID, kind: string(alert.KindStart), payload: map[string]string{}, state: row.state, notBefore: intentTestNow, expiresAt: intentTestNow.Add(time.Hour)})
		f.insertDelivery(t, "delivery-"+row.id, row.id, 42, "pending")
	}
	a := &alertIntents{db: f.db, clock: f.clock}
	if err := a.Cancel(context.Background(), []string{"pending-alert", "sent-alert"}); err != nil {
		t.Fatal(err)
	}
	var state, reason string
	if err := f.db.QueryRow(`SELECT state,COALESCE(terminal_reason_code,'') FROM deliveries WHERE id='delivery-pending-alert'`).Scan(&state, &reason); err != nil {
		t.Fatal(err)
	}
	if state != "cancelled" || reason != "superseded" {
		t.Fatalf("delivery = %s/%s", state, reason)
	}
	if got := f.deliveryState(t, "delivery-sent-alert"); got != "pending" {
		t.Fatalf("protected delivery = %s", got)
	}
}

func TestAlertCancellationCommitsBoundedChunks(t *testing.T) {
	f := newIntentFixture(t, nil)
	keys := make([]string, 101)
	for i := range keys {
		id := fmt.Sprintf("bulk-%03d", i)
		keys[i] = id
		f.insertIntent(t, storedIntent{id: id, dedupKey: id, profileID: f.profileID, kind: string(alert.KindStart), payload: map[string]string{}, state: "pending", notBefore: intentTestNow, expiresAt: intentTestNow.Add(time.Hour)})
		f.insertDelivery(t, "delivery-"+id, id, 42, "pending")
	}
	if _, err := f.db.Exec(`CREATE TRIGGER reject_last BEFORE UPDATE OF state ON deliveries WHEN OLD.id='delivery-bulk-100' BEGIN SELECT RAISE(ABORT, 'rejected'); END`); err != nil {
		t.Fatal(err)
	}
	err := (&alertIntents{db: f.db, clock: f.clock}).Cancel(context.Background(), keys)
	if err == nil {
		t.Fatal("expected second chunk to fail")
	}
	var cancelled int
	if err := f.db.QueryRow(`SELECT COUNT(*) FROM deliveries WHERE state='cancelled'`).Scan(&cancelled); err != nil {
		t.Fatal(err)
	}
	if cancelled != 100 {
		t.Fatalf("committed cancellations = %d, want 100", cancelled)
	}
}

func TestProfileInvalidationCommitsBoundedChunks(t *testing.T) {
	f := newIntentFixture(t, nil)
	var logs bytes.Buffer
	f.invalidator.log = slog.New(slog.NewTextHandler(&logs, nil))
	for i := range 101 {
		id := fmt.Sprintf("profile-bulk-%03d", i)
		f.insertIntent(t, storedIntent{id: id, dedupKey: id, profileID: f.profileID, kind: string(alert.KindStart), payload: map[string]string{}, state: "pending", notBefore: intentTestNow, expiresAt: intentTestNow.Add(time.Hour)})
		f.insertDelivery(t, "delivery-"+id, id, 42, "pending")
	}
	if _, err := f.db.Exec(`CREATE TRIGGER reject_profile_last BEFORE UPDATE OF state ON deliveries WHEN OLD.id='delivery-profile-bulk-100' BEGIN SELECT RAISE(ABORT, 'rejected'); END`); err != nil {
		t.Fatal(err)
	}
	if err := f.invalidator.Invalidate(context.Background(), 42, profile.ReasonScopeChange); err == nil {
		t.Fatal("expected second chunk to fail")
	}
	var cancelled int
	if err := f.db.QueryRow(`SELECT COUNT(*) FROM deliveries WHERE state='cancelled'`).Scan(&cancelled); err != nil {
		t.Fatal(err)
	}
	if cancelled != 100 {
		t.Fatalf("committed cancellations = %d, want 100", cancelled)
	}
	if got := strings.Count(logs.String(), "reason_code=scope_changed"); got != 100 {
		t.Fatalf("committed decision records=%d, want 100", got)
	}
}

type failingDecisionWriter struct{}

func (failingDecisionWriter) Write([]byte) (int, error) { return 0, errors.New("logging unavailable") }

func TestProfileCommitIgnoresLoggingFailure(t *testing.T) {
	f := newIntentFixture(t, func(i profile.TxIntentInvalidator) profile.IntentInvalidator { return i })
	f.invalidator.log = slog.New(slog.NewTextHandler(failingDecisionWriter{}, nil))
	f.insertIntent(t, storedIntent{id: "log-failure", dedupKey: "log-failure", profileID: f.profileID, kind: string(alert.KindQuietPrewindow), payload: map[string]string{}, state: "pending", notBefore: intentTestNow, expiresAt: intentTestNow.Add(time.Hour)})
	f.insertDelivery(t, "delivery-log-failure", "log-failure", 42, "pending")
	window, err := profile.ParseQuietHours("23:00", "07:00")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.service.SetQuietHours(context.Background(), 42, &window); err != nil {
		t.Fatalf("committed change returned logging error: %v", err)
	}
	if got := f.deliveryState(t, "delivery-log-failure"); got != "cancelled" {
		t.Fatalf("delivery state = %s", got)
	}
}

func TestProfileCancellationReachesSafeProductionLog(t *testing.T) {
	for _, tc := range []struct{ change, reason string }{
		{"quiet_change", "profile_changed"},
		{profile.ReasonSilence, "notifications_disabled"},
		{profile.ReasonScopeChange, "scope_changed"},
		{profile.ReasonDeletion, "deletion_requested"},
	} {
		t.Run(tc.reason, func(t *testing.T) {
			f := newIntentFixture(t, nil)
			logger, logs := captureDeliveryForwarding(t)
			f.invalidator.log = logger
			const id = "0123456789abcdef0123456789abcdef"
			f.insertIntent(t, storedIntent{id: "private-intent", dedupKey: "private-intent", profileID: f.profileID, kind: string(alert.KindQuietPrewindow), payload: map[string]string{}, state: "pending", notBefore: intentTestNow, expiresAt: intentTestNow.Add(time.Hour)})
			f.insertDelivery(t, id, "private-intent", 42, "pending")
			if err := f.invalidator.Invalidate(context.Background(), 42, tc.change); err != nil {
				t.Fatal(err)
			}
			records := decodeDiagnosticRecords(t, logs)
			if len(records) != 1 {
				t.Fatalf("records = %v, want exactly one committed cancellation", records)
			}
			record := records[0]
			if record["msg"] != "delivery terminal cancellation" || record["reason"] != tc.reason || record["reason_code"] != tc.reason || record["delivery_state"] != "cancelled" || record["delivery_id"] != store.NotificationDeliveryCorrelation(id) {
				t.Fatalf("unexpected cancellation record: %v", record)
			}
			if strings.Contains(logs.String(), id) || strings.Contains(logs.String(), "private-intent") {
				t.Fatalf("private identity leaked: %s", logs.String())
			}
		})
	}
}

func TestCatalogueReasonsReachSafeProductionLog(t *testing.T) {
	f := newIntentFixture(t, nil)
	rows, err := f.db.Query(`SELECT code FROM notification_reason_catalogue WHERE description_version=1 ORDER BY code`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	logger, logs := captureDeliveryForwarding(t)
	var reasons []string
	for rows.Next() {
		var reason string
		if err := rows.Scan(&reason); err != nil {
			t.Fatal(err)
		}
		reasons = append(reasons, reason)
		delivery.EmitCommittedDecisions(context.Background(), logger, nil, []store.TerminalChange{{
			DeliveryID: "fedcba9876543210fedcba9876543210", State: "cancelled", Reason: store.ReasonCode(reason),
			DescriptionVersion: 1, At: intentTestNow,
		}}, string(alert.KindStart), 0, "", "")
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	records := decodeDiagnosticRecords(t, logs)
	if len(records) != len(reasons) || len(reasons) == 0 {
		t.Fatalf("forwarded %d records for %d catalogue reasons", len(records), len(reasons))
	}
	for i, reason := range reasons {
		if records[i]["reason"] != reason || records[i]["reason_code"] != reason || records[i]["msg"] != "delivery terminal cancellation" {
			t.Fatalf("reason %q: unexpected record %v", reason, records[i])
		}
	}
}

func TestProfilePolicyCommitEmitsCancellationRecords(t *testing.T) {
	f := newIntentFixture(t, func(i profile.TxIntentInvalidator) profile.IntentInvalidator { return i })
	var logs bytes.Buffer
	f.invalidator.log = slog.New(slog.NewTextHandler(&logs, nil))
	for i := range 101 {
		id := fmt.Sprintf("policy-%03d", i)
		f.insertIntent(t, storedIntent{id: id, dedupKey: id, profileID: f.profileID, kind: string(alert.KindQuietPrewindow), payload: map[string]string{}, state: "pending", notBefore: intentTestNow, expiresAt: intentTestNow.Add(time.Hour)})
		f.insertDelivery(t, "delivery-"+id, id, 42, "pending")
	}
	window, err := profile.ParseQuietHours("23:00", "07:00")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.service.SetQuietHours(context.Background(), 42, &window); err != nil {
		t.Fatal(err)
	}
	if got := strings.Count(logs.String(), "reason_code=profile_changed"); got != 101 {
		t.Fatalf("committed decision records=%d, want 101", got)
	}
}

func TestProfileOuterTransactionCommitRollbackAndDispatch(t *testing.T) {
	for _, commit := range []bool{false, true} {
		t.Run(fmt.Sprint(commit), func(t *testing.T) {
			f := newIntentFixture(t, func(i profile.TxIntentInvalidator) profile.IntentInvalidator { return i })
			var logs bytes.Buffer
			f.invalidator.log = newDeliveryDiagnostics(slog.New(slog.NewTextHandler(&logs, nil)))
			for i := range 101 {
				id := fmt.Sprintf("outer-%03d", i)
				kind := string(alert.KindPrewarning)
				if i%2 == 1 {
					kind = string(alert.KindStart)
				}
				f.insertIntent(t, storedIntent{id: id, dedupKey: id, profileID: f.profileID, kind: kind, payload: prewarningPayload(f.profileID, intentTestNow.Add(time.Hour), intentTestNow.Add(2*time.Hour)), state: "pending", notBefore: intentTestNow.Add(-time.Minute), expiresAt: intentTestNow.Add(2 * time.Hour)})
				f.insertDelivery(t, fmt.Sprintf("%032x", i+1), id, 42, "pending")
			}
			ctx := context.Background()
			tx, err := f.db.BeginTx(ctx, nil)
			if err != nil {
				t.Fatal(err)
			}
			bound := f.service.WithTx(tx)
			if _, err := bound.ApplyInteractive(ctx, 42, profile.InteractiveChange{Kind: profile.InteractiveQueue, Queue: "1.2"}); err != nil {
				t.Fatal(err)
			}
			if logs.Len() != 0 {
				t.Fatal("logged before transaction completed")
			}
			if commit {
				if err := tx.Commit(); err != nil {
					t.Fatal(err)
				}
				bound.EmitCommitted(ctx)
				bound.EmitCommitted(ctx)
				if got := strings.Count(logs.String(), "reason_code=scope_changed"); got != 101 {
					t.Fatalf("records=%d, want 101", got)
				}
				if got := strings.Count(logs.String(), "kind=prewarning"); got != 51 {
					t.Fatalf("prewarning records=%d, want 51", got)
				}
				if got := strings.Count(logs.String(), "kind=start"); got != 50 {
					t.Fatalf("start records=%d, want 50", got)
				}
				for i := range 101 {
					id := fmt.Sprintf("%032x", i+1)
					kind := "prewarning"
					if i%2 == 1 {
						kind = "start"
					}
					matches := 0
					for _, line := range strings.Split(logs.String(), "\n") {
						if strings.Contains(line, "delivery_id="+store.NotificationDeliveryCorrelation(id)) {
							matches++
							if !strings.Contains(line, "kind="+kind) || !strings.Contains(line, "reason_code=scope_changed") {
								t.Errorf("incorrect decision for %s: %s", id, line)
							}
						}
					}
					if matches != 1 {
						t.Errorf("records for %s = %d, want 1", id, matches)
					}
				}
				sender := &countingSender{}
				outbox, err := delivery.NewOutbox(f.db, delivery.Options{Clock: f.clock, Sender: sender, Recipients: alwaysRecipient{}})
				if err != nil {
					t.Fatal(err)
				}
				if _, err := outbox.ProcessOnce(ctx); err != nil {
					t.Fatal(err)
				}
				if sender.count() != 0 {
					t.Fatalf("cancelled work dispatched: %d", sender.count())
				}
			} else {
				if err := tx.Rollback(); err != nil {
					t.Fatal(err)
				}
				if logs.Len() != 0 {
					t.Fatal("rollback emitted records")
				}
				if got := f.count(t, `SELECT COUNT(*) FROM deliveries WHERE state='pending'`); got != 101 {
					t.Fatalf("pending after rollback=%d", got)
				}
			}
		})
	}
}

func TestProfileStandaloneClaimedAndExpiredDecisions(t *testing.T) {
	f := newIntentFixture(t, nil)
	var logs bytes.Buffer
	f.invalidator.log = newDeliveryDiagnostics(slog.New(slog.NewTextHandler(&logs, nil)))
	f.insertIntent(t, storedIntent{id: "quiet", dedupKey: "quiet", profileID: f.profileID, kind: string(alert.KindQuietPrewindow), payload: map[string]string{}, state: "processing", notBefore: intentTestNow, expiresAt: intentTestNow.Add(time.Hour)})
	f.insertDelivery(t, "5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a", "quiet", 42, "in_flight")
	if err := f.invalidator.Invalidate(context.Background(), 42, profile.ReasonScopeChange); err != nil {
		t.Fatal(err)
	}
	f.insertIntent(t, storedIntent{id: "expired", dedupKey: "expired", profileID: f.profileID, kind: string(alert.KindPrewarning), payload: prewarningPayload(f.profileID, intentTestNow.Add(-time.Minute), intentTestNow.Add(time.Hour)), state: "pending", notBefore: intentTestNow, expiresAt: intentTestNow.Add(time.Hour)})
	f.insertDelivery(t, "6b6b6b6b6b6b6b6b6b6b6b6b6b6b6b6b", "expired", 42, "pending")
	if err := f.invalidator.RescheduleLead(context.Background(), 42, 10, "lead_change"); err != nil {
		t.Fatal(err)
	}
	for _, want := range []struct{ id, kind, reason string }{
		{"5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a", "quiet_prewindow", "scope_changed"},
		{"6b6b6b6b6b6b6b6b6b6b6b6b6b6b6b6b", "prewarning", "expired"},
	} {
		matches := 0
		for _, line := range strings.Split(logs.String(), "\n") {
			if strings.Contains(line, "delivery_id="+store.NotificationDeliveryCorrelation(want.id)) {
				matches++
				if !strings.Contains(line, "kind="+want.kind) || !strings.Contains(line, "reason_code="+want.reason) {
					t.Errorf("incorrect decision for %s: %s", want.id, line)
				}
			}
		}
		if matches != 1 {
			t.Errorf("records for %s = %d, want 1; logs: %s", want.id, matches, logs.String())
		}
	}
}

func (f *intentFixture) insertIntent(t *testing.T, in storedIntent) {
	t.Helper()
	if in.userID == 0 {
		in.userID = 42
	}
	var profileArg any
	if in.profileID != "" {
		profileArg = in.profileID
	}
	raw, err := json.Marshal(in.payload)
	if err != nil {
		t.Fatalf("marshal payload for %s: %v", in.id, err)
	}
	now := intentTestNow.Format(time.RFC3339)
	if _, err := f.db.Exec(`INSERT INTO intents(id,dedup_key,user_id,profile_id,kind,payload,payload_hash,state,not_before,expires_at,created_at,updated_at)
VALUES (?,?,?,?,?,?,'hash',?,?,?,?,?)`,
		in.id, in.dedupKey, int64(in.userID), profileArg, in.kind, string(raw), in.state,
		in.notBefore.UTC().Format(time.RFC3339), in.expiresAt.UTC().Format(time.RFC3339), now, now); err != nil {
		t.Fatalf("insert intent %s: %v", in.id, err)
	}
}

func (f *intentFixture) insertDelivery(t *testing.T, id, intentID string, userID identity.UserID, state string) {
	t.Helper()
	if userID == 0 {
		userID = 42
	}
	now := intentTestNow.Format(time.RFC3339)
	if _, err := f.db.Exec(`INSERT INTO deliveries(id,intent_id,user_id,chat_id,state,created_at,updated_at)
VALUES (?,?,?,?,?,?,?)`, id, intentID, int64(userID), int64(userID), state, now, now); err != nil {
		t.Fatalf("insert delivery %s: %v", id, err)
	}
}

func prewarningPayload(profileID string, start, end time.Time) alert.Payload {
	return alert.Payload{
		Kind:      alert.KindPrewarning,
		ProfileID: profileID,
		Primary: &alert.Item{
			ID:         "iv-1",
			Start:      start.UTC(),
			End:        end.UTC(),
			StartLocal: start.UTC().Format("15:04"),
			EndLocal:   end.UTC().Format("15:04"),
		},
		Text: "За розкладом очікується відключення.",
	}
}

// seedAnnouncement stores one announcement whose recipient row is still pending.
// Announcements are not schedule-derived and must survive scope invalidation.
func (f *intentFixture) seedAnnouncement(t *testing.T, intentID, deliveryID string) {
	t.Helper()
	now := intentTestNow.Format(time.RFC3339)
	exec := func(query string, args ...any) {
		t.Helper()
		if _, err := f.db.Exec(query, args...); err != nil {
			t.Fatalf("seed %q: %v", query, err)
		}
	}
	exec(`INSERT INTO admin_users(id,username,password_hash,totp_secret_encrypted,created_at,updated_at)
VALUES ('admin','admin','hash',x'00',?,?)`, now, now)
	exec(`INSERT INTO announcements(id,body,audience,emergency,state,created_by,created_at,updated_at)
VALUES ('announcement-1','body','all',0,'draft','admin',?,?)`, now, now)
	exec(`INSERT INTO announcement_recipients(announcement_id,user_id,intent_id,state,updated_at)
VALUES ('announcement-1',42,?,'pending',?)`, intentID, now)
}

func (f *intentFixture) seedOtherUser(t *testing.T, intentID, deliveryID string) {
	t.Helper()
	now := intentTestNow.Format(time.RFC3339)
	if _, err := f.db.Exec(`INSERT INTO users(id,chat_id,display_name,created_at,updated_at)
VALUES (43,43,'Інший',?,?)`, now, now); err != nil {
		t.Fatalf("seed other user: %v", err)
	}
	f.insertIntent(t, storedIntent{
		id:        intentID,
		dedupKey:  "pw|profile-other-user|iv-9",
		userID:    43,
		profileID: f.otherProfileID,
		kind:      string(alert.KindPrewarning),
		payload:   prewarningPayload(f.otherProfileID, intentTestNow.Add(time.Hour), intentTestNow.Add(2*time.Hour)),
		state:     string(alert.StatePending),
		notBefore: intentTestNow.Add(45 * time.Minute),
		expiresAt: intentTestNow.Add(2 * time.Hour),
	})
	f.insertDelivery(t, deliveryID, intentID, 43, "pending")
}

func (f *intentFixture) intentState(t *testing.T, id string) string {
	t.Helper()
	var state string
	if err := f.db.QueryRow(`SELECT state FROM intents WHERE id=?`, id).Scan(&state); err != nil {
		t.Fatalf("intent %s state: %v", id, err)
	}
	return state
}

func (f *intentFixture) intentNotBefore(t *testing.T, id string) string {
	t.Helper()
	var notBefore string
	if err := f.db.QueryRow(`SELECT not_before FROM intents WHERE id=?`, id).Scan(&notBefore); err != nil {
		t.Fatalf("intent %s not_before: %v", id, err)
	}
	return notBefore
}

func (f *intentFixture) intentDedupKey(t *testing.T, id string) string {
	t.Helper()
	var key string
	if err := f.db.QueryRow(`SELECT dedup_key FROM intents WHERE id=?`, id).Scan(&key); err != nil {
		t.Fatalf("intent %s dedup key: %v", id, err)
	}
	return key
}

func (f *intentFixture) deliveryState(t *testing.T, id string) string {
	t.Helper()
	var state string
	if err := f.db.QueryRow(`SELECT state FROM deliveries WHERE id=?`, id).Scan(&state); err != nil {
		t.Fatalf("delivery %s state: %v", id, err)
	}
	return state
}

func (f *intentFixture) count(t *testing.T, query string, args ...any) int {
	t.Helper()
	return countRows(t, f.db, query, args...)
}

func TestScopeChangeCancelsOnlyPendingScheduleIntentsForActiveProfile(t *testing.T) {
	var calls []intentInvalidation
	var reschedules []leadReschedule
	f := newIntentFixture(t, func(inner profile.TxIntentInvalidator) profile.IntentInvalidator {
		return &recordingIntentInvalidator{calls: &calls, reschedules: &reschedules, inner: inner}
	})

	start := intentTestNow.Add(time.Hour)
	end := intentTestNow.Add(2 * time.Hour)
	// Active-profile schedule-derived rows are cancelled.
	f.insertIntent(t, storedIntent{
		id: "pw-active", dedupKey: "pw|" + f.profileID + "|iv-1", profileID: f.profileID,
		kind: string(alert.KindPrewarning), payload: prewarningPayload(f.profileID, start, end),
		state: string(alert.StatePending), notBefore: intentTestNow.Add(45 * time.Minute), expiresAt: end,
	})
	f.insertDelivery(t, "delivery-pw-active", "pw-active", 42, "pending")
	f.insertIntent(t, storedIntent{
		id: "start-active", dedupKey: "start|" + f.profileID + "|iv-1", profileID: f.profileID,
		kind: string(alert.KindStart), payload: prewarningPayload(f.profileID, start, end),
		state: string(alert.StatePending), notBefore: start, expiresAt: end,
	})
	f.insertDelivery(t, "delivery-start-active", "start-active", 42, "pending")

	// An announcement is never schedule-derived and keeps its recipient row.
	f.insertIntent(t, storedIntent{
		id: "announcement-intent", dedupKey: "ann|announcement-1|42", kind: "announcement",
		payload:   map[string]string{"kind": "announcement", "text": "Оголошення"},
		state:     string(alert.StatePending),
		notBefore: intentTestNow.Add(-time.Hour), expiresAt: end,
	})
	f.insertDelivery(t, "delivery-announcement", "announcement-intent", 42, "pending")
	f.seedAnnouncement(t, "announcement-intent", "delivery-announcement")

	// Another profile of the same user and another user are out of scope.
	f.insertIntent(t, storedIntent{
		id: "pw-other", dedupKey: "pw|" + f.otherProfileID + "|iv-2", profileID: f.otherProfileID,
		kind: string(alert.KindPrewarning), payload: prewarningPayload(f.otherProfileID, start, end),
		state: string(alert.StatePending), notBefore: intentTestNow.Add(45 * time.Minute), expiresAt: end,
	})
	f.insertDelivery(t, "delivery-pw-other", "pw-other", 42, "pending")
	f.seedOtherUser(t, "pw-user-43", "delivery-pw-user-43")

	// A processing pre-warning and a sent one are never touched.
	f.insertIntent(t, storedIntent{
		id: "pw-processing", dedupKey: "pw|" + f.profileID + "|iv-3", profileID: f.profileID,
		kind: string(alert.KindPrewarning), payload: prewarningPayload(f.profileID, start, end),
		state: "processing", notBefore: intentTestNow.Add(45 * time.Minute), expiresAt: end,
	})
	f.insertDelivery(t, "delivery-pw-processing", "pw-processing", 42, "in_flight")
	f.insertIntent(t, storedIntent{
		id: "pw-sent", dedupKey: "pw|" + f.profileID + "|iv-4", profileID: f.profileID,
		kind: string(alert.KindPrewarning), payload: prewarningPayload(f.profileID, start, end),
		state: string(alert.StateSent), notBefore: intentTestNow.Add(-time.Hour), expiresAt: end,
	})
	f.insertDelivery(t, "delivery-pw-sent", "pw-sent", 42, "sent")

	ctx := context.Background()
	err := store.WithTx(ctx, f.db, func(tx *sql.Tx) error {
		_, err := f.service.WithTx(tx).ApplyInteractive(ctx, 42, profile.InteractiveChange{
			Kind:  profile.InteractiveQueue,
			Queue: "1.2",
		})
		return err
	})
	if err != nil {
		t.Fatalf("apply scope change: %v", err)
	}

	if len(calls) != 1 || calls[0].userID != 42 || calls[0].reason != profile.ReasonScopeChange {
		t.Fatalf("invalidations = %+v, want exactly one scope_change for user 42", calls)
	}
	if len(reschedules) != 0 {
		t.Fatalf("scope change rescheduled leads: %+v", reschedules)
	}

	for _, id := range []string{"pw-active", "start-active"} {
		if got := f.intentState(t, id); got != string(alert.StateCancelled) {
			t.Fatalf("intent %s state = %q, want cancelled", id, got)
		}
	}
	for _, id := range []string{"delivery-pw-active", "delivery-start-active"} {
		if got := f.deliveryState(t, id); got != "cancelled" {
			t.Fatalf("delivery %s state = %q, want cancelled", id, got)
		}
	}
	for _, id := range []string{"announcement-intent", "pw-other", "pw-user-43"} {
		if got := f.intentState(t, id); got != string(alert.StatePending) {
			t.Fatalf("intent %s state = %q, want pending", id, got)
		}
	}
	for _, id := range []string{"delivery-announcement", "delivery-pw-other", "delivery-pw-user-43"} {
		if got := f.deliveryState(t, id); got != "pending" {
			t.Fatalf("delivery %s state = %q, want pending", id, got)
		}
	}
	if got := f.count(t, `SELECT COUNT(*) FROM announcement_recipients WHERE user_id=42 AND state='pending'`); got != 1 {
		t.Fatalf("pending announcement recipients = %d, want 1", got)
	}
	for _, id := range []string{"pw-processing", "pw-sent"} {
		if got := f.intentState(t, id); got != stateFor(id) {
			t.Fatalf("intent %s state changed to %q", id, got)
		}
	}
	if got := f.deliveryState(t, "delivery-pw-processing"); got != "in_flight" {
		t.Fatalf("in-flight delivery state = %q", got)
	}
	if got := f.deliveryState(t, "delivery-pw-sent"); got != "sent" {
		t.Fatalf("sent delivery state = %q", got)
	}
	if queue := f.activeProfile(t).Queue; queue != "1.2" {
		t.Fatalf("active queue = %q, want 1.2", queue)
	}
}

// A scope edit of one fixed slot closes only that slot's unresolved change
// generations and cancels only its pending schedule intents. A sibling slot's
// queued digest and intents survive, because its selection did not change.
func TestWorkScopeChangeLeavesHomeGenerationsAndIntentsIntact(t *testing.T) {
	var calls []intentInvalidation
	f := newIntentFixture(t, func(inner profile.TxIntentInvalidator) profile.IntentInvalidator {
		return &recordingIntentInvalidator{calls: &calls, reschedules: new([]leadReschedule), inner: inner}
	})
	ctx := context.Background()
	work, err := f.service.CreateNamedProfile(ctx, 42, profile.Work, profile.Scope{
		Region: "mykolaiv", Operator: "obl", Queue: "1.3",
	})
	if err != nil {
		t.Fatalf("create work profile: %v", err)
	}

	start := intentTestNow.Add(time.Hour)
	end := intentTestNow.Add(2 * time.Hour)
	f.insertIntent(t, storedIntent{
		id: "home-pw", dedupKey: "pw|" + f.profileID + "|home", profileID: f.profileID,
		kind: string(alert.KindPrewarning), payload: prewarningPayload(f.profileID, start, end),
		state: string(alert.StatePending), notBefore: intentTestNow.Add(45 * time.Minute), expiresAt: end,
	})
	f.insertDelivery(t, "delivery-home-pw", "home-pw", 42, "pending")
	f.insertIntent(t, storedIntent{
		id: "work-pw", dedupKey: "pw|" + work.ID + "|work", profileID: work.ID,
		kind: string(alert.KindPrewarning), payload: prewarningPayload(work.ID, start, end),
		state: string(alert.StatePending), notBefore: intentTestNow.Add(45 * time.Minute), expiresAt: end,
	})
	f.insertDelivery(t, "delivery-work-pw", "work-pw", 42, "pending")

	later := intentTestNow.Add(20 * time.Minute).Format(time.RFC3339)
	insertChangeGeneration(t, f.db, f.profileID, "2026-11-17", "open", "", later)
	insertChangeGeneration(t, f.db, work.ID, "2026-11-17", "open", "", later)

	err = store.WithTx(ctx, f.db, func(tx *sql.Tx) error {
		_, err := f.service.WithTx(tx).ApplyInteractive(ctx, 42, profile.InteractiveChange{
			Kind:   profile.InteractiveQueue,
			Target: profile.Work,
			Queue:  "1.2",
		})
		return err
	})
	if err != nil {
		t.Fatalf("apply work scope change: %v", err)
	}

	if len(calls) != 1 || calls[0].userID != 42 || calls[0].reason != profile.ReasonScopeChange {
		t.Fatalf("invalidations = %+v, want exactly one scope_change for user 42", calls)
	}

	// Home's queued digest and pending warning must survive a Work edit.
	if state, reason := generationState(t, f.db, f.profileID, "2026-11-17"); state != "open" || reason.Valid {
		t.Fatalf("home generation = %s/%v, want open with no close reason", state, reason)
	}
	if got := f.intentState(t, "home-pw"); got != string(alert.StatePending) {
		t.Fatalf("home intent state = %q, want pending", got)
	}
	if got := f.deliveryState(t, "delivery-home-pw"); got != "pending" {
		t.Fatalf("home delivery state = %q, want pending", got)
	}

	// The edited Work slot loses the work derived from its previous scope.
	if state, reason := generationState(t, f.db, work.ID, "2026-11-17"); state != "closed" || reason.String != "settings_off" {
		t.Fatalf("work generation = %s/%q, want closed/settings_off", state, reason.String)
	}
	if got := f.intentState(t, "work-pw"); got != string(alert.StateCancelled) {
		t.Fatalf("work intent state = %q, want cancelled", got)
	}
	if got := f.deliveryState(t, "delivery-work-pw"); got != "cancelled" {
		t.Fatalf("work delivery state = %q, want cancelled", got)
	}

	home, err := f.service.ActiveProfileByName(ctx, 42, profile.Home)
	if err != nil {
		t.Fatalf("load home profile: %v", err)
	}
	if home.Queue != "1.1" {
		t.Fatalf("home queue = %q, want 1.1", home.Queue)
	}
	edited, err := f.service.ActiveProfileByName(ctx, 42, profile.Work)
	if err != nil {
		t.Fatalf("load work profile: %v", err)
	}
	if edited.Queue != "1.2" {
		t.Fatalf("work queue = %q, want 1.2", edited.Queue)
	}
}

func stateFor(id string) string {
	if id == "pw-processing" {
		return "processing"
	}
	return string(alert.StateSent)
}

func TestLeadChangeReschedulesPendingPrewarningInPlace(t *testing.T) {
	var calls []intentInvalidation
	var reschedules []leadReschedule
	f := newIntentFixture(t, func(inner profile.TxIntentInvalidator) profile.IntentInvalidator {
		return &recordingIntentInvalidator{calls: &calls, reschedules: &reschedules, inner: inner}
	})

	start := intentTestNow.Add(time.Hour) // 13:00
	end := intentTestNow.Add(2 * time.Hour)
	dedupKey := "pw|" + f.profileID + "|iv-1"
	f.insertIntent(t, storedIntent{
		id: "pw-active", dedupKey: dedupKey, profileID: f.profileID,
		kind: string(alert.KindPrewarning), payload: prewarningPayload(f.profileID, start, end),
		state: string(alert.StatePending), notBefore: intentTestNow.Add(45 * time.Minute), expiresAt: end,
	})
	f.insertDelivery(t, "delivery-pw-active", "pw-active", 42, "pending")

	// Notifications that are not pre-warnings stay pending.
	f.insertIntent(t, storedIntent{
		id: "announcement-intent", dedupKey: "ann|announcement-1|42", kind: "announcement",
		payload:   map[string]string{"kind": "announcement", "text": "Оголошення"},
		state:     string(alert.StatePending),
		notBefore: intentTestNow.Add(-time.Hour), expiresAt: end,
	})
	f.insertDelivery(t, "delivery-announcement", "announcement-intent", 42, "pending")
	f.insertIntent(t, storedIntent{
		id: "pw-other", dedupKey: "pw|" + f.otherProfileID + "|iv-2", profileID: f.otherProfileID,
		kind: string(alert.KindPrewarning), payload: prewarningPayload(f.otherProfileID, start, end),
		state: string(alert.StatePending), notBefore: intentTestNow.Add(45 * time.Minute), expiresAt: end,
	})
	f.insertDelivery(t, "delivery-pw-other", "pw-other", 42, "pending")

	ctx := context.Background()
	err := store.WithTx(ctx, f.db, func(tx *sql.Tx) error {
		_, err := f.service.WithTx(tx).ApplyInteractive(ctx, 42, profile.InteractiveChange{
			Kind:        profile.InteractiveLead,
			LeadMinutes: 30,
		})
		return err
	})
	if err != nil {
		t.Fatalf("apply lead change: %v", err)
	}

	if len(calls) != 0 {
		t.Fatalf("lead change invalidated intents: %+v", calls)
	}
	if len(reschedules) != 1 || reschedules[0].userID != 42 || reschedules[0].minutes != 30 || reschedules[0].reason != profile.ReasonLeadChange {
		t.Fatalf("reschedules = %+v, want one lead_change to 30 for user 42", reschedules)
	}

	if got := f.intentState(t, "pw-active"); got != string(alert.StatePending) {
		t.Fatalf("prewarning state = %q, want pending", got)
	}
	if got := f.intentNotBefore(t, "pw-active"); got != "2026-11-17T12:30:00Z" {
		t.Fatalf("prewarning not_before = %q, want 12:30", got)
	}
	if got := f.intentDedupKey(t, "pw-active"); got != dedupKey {
		t.Fatalf("prewarning dedup key = %q, want %q", got, dedupKey)
	}
	if got := f.deliveryState(t, "delivery-pw-active"); got != "pending" {
		t.Fatalf("prewarning delivery state = %q, want pending", got)
	}
	if got := f.count(t, `SELECT COUNT(*) FROM intents WHERE dedup_key=?`, dedupKey); got != 1 {
		t.Fatalf("intents with dedup key %q = %d, want 1", dedupKey, got)
	}
	if got := f.count(t, `SELECT COUNT(*) FROM deliveries WHERE intent_id='pw-active'`); got != 1 {
		t.Fatalf("deliveries for prewarning = %d, want 1", got)
	}
	if got := f.count(t, `SELECT COUNT(*) FROM intents WHERE user_id=42 AND state='cancelled'`); got != 0 {
		t.Fatalf("cancelled intents = %d, want 0", got)
	}
	for _, id := range []string{"announcement-intent", "pw-other"} {
		if got := f.intentState(t, id); got != string(alert.StatePending) {
			t.Fatalf("intent %s state = %q, want pending", id, got)
		}
		if got := f.intentNotBefore(t, id); got == "2026-11-17T12:30:00Z" {
			t.Fatalf("intent %s was rescheduled despite another owner", id)
		}
	}
	if lead := f.activeProfile(t).LeadMinutes; lead != 30 {
		t.Fatalf("profile lead = %d, want 30", lead)
	}
}

func TestLeadChangeClampsPastDueToNow(t *testing.T) {
	f := newIntentFixture(t, nil)
	start := intentTestNow.Add(20 * time.Minute)
	end := intentTestNow.Add(2 * time.Hour)
	f.insertIntent(t, storedIntent{
		id: "pw-active", dedupKey: "pw|" + f.profileID + "|iv-1", profileID: f.profileID,
		kind: string(alert.KindPrewarning), payload: prewarningPayload(f.profileID, start, end),
		state: string(alert.StatePending), notBefore: intentTestNow.Add(5 * time.Minute), expiresAt: end,
	})
	f.insertDelivery(t, "delivery-pw-active", "pw-active", 42, "pending")

	if _, err := f.service.SetLeadMinutes(context.Background(), 42, 60); err != nil {
		t.Fatalf("set lead minutes: %v", err)
	}
	if got := f.intentNotBefore(t, "pw-active"); got != "2026-11-17T12:00:00Z" {
		t.Fatalf("clamped not_before = %q, want now", got)
	}
	if got := f.intentState(t, "pw-active"); got != string(alert.StatePending) {
		t.Fatalf("prewarning state = %q, want pending", got)
	}
	if got := f.deliveryState(t, "delivery-pw-active"); got != "pending" {
		t.Fatalf("prewarning delivery state = %q, want pending", got)
	}
}

func TestLeadChangeCancelsStartedPrewarningWithoutReplay(t *testing.T) {
	f := newIntentFixture(t, nil)
	start := intentTestNow // exactly at the interval start
	end := intentTestNow.Add(2 * time.Hour)
	f.insertIntent(t, storedIntent{
		id: "pw-started", dedupKey: "pw|" + f.profileID + "|iv-1", profileID: f.profileID,
		kind: string(alert.KindPrewarning), payload: prewarningPayload(f.profileID, start, end),
		state: string(alert.StatePending), notBefore: intentTestNow.Add(-10 * time.Minute), expiresAt: end,
	})
	f.insertDelivery(t, "delivery-pw-started", "pw-started", 42, "pending")
	// A later, still-upcoming prewarning is rescheduled, not cancelled.
	laterStart := intentTestNow.Add(3 * time.Hour)
	laterEnd := intentTestNow.Add(4 * time.Hour)
	f.insertIntent(t, storedIntent{
		id: "pw-later", dedupKey: "pw|" + f.profileID + "|iv-2", profileID: f.profileID,
		kind: string(alert.KindPrewarning), payload: prewarningPayload(f.profileID, laterStart, laterEnd),
		state: string(alert.StatePending), notBefore: intentTestNow.Add(45 * time.Minute), expiresAt: laterEnd,
	})
	f.insertDelivery(t, "delivery-pw-later", "pw-later", 42, "pending")
	// Sent and in-flight rows are never touched.
	f.insertIntent(t, storedIntent{
		id: "pw-processing", dedupKey: "pw|" + f.profileID + "|iv-3", profileID: f.profileID,
		kind: string(alert.KindPrewarning), payload: prewarningPayload(f.profileID, start, end),
		state: "processing", notBefore: intentTestNow.Add(-10 * time.Minute), expiresAt: end,
	})
	f.insertDelivery(t, "delivery-pw-processing", "pw-processing", 42, "in_flight")
	f.insertIntent(t, storedIntent{
		id: "pw-sent", dedupKey: "pw|" + f.profileID + "|iv-4", profileID: f.profileID,
		kind: string(alert.KindPrewarning), payload: prewarningPayload(f.profileID, start, end),
		state: string(alert.StateSent), notBefore: intentTestNow.Add(-time.Hour), expiresAt: end,
	})
	f.insertDelivery(t, "delivery-pw-sent", "pw-sent", 42, "sent")

	if _, err := f.service.SetLeadMinutes(context.Background(), 42, 45); err != nil {
		t.Fatalf("set lead minutes: %v", err)
	}

	if got := f.intentState(t, "pw-started"); got != string(alert.StateCancelled) {
		t.Fatalf("started prewarning state = %q, want cancelled", got)
	}
	if got := f.deliveryState(t, "delivery-pw-started"); got != "cancelled" {
		t.Fatalf("started prewarning delivery = %q, want cancelled", got)
	}
	if got := f.intentState(t, "pw-later"); got != string(alert.StatePending) {
		t.Fatalf("upcoming prewarning state = %q, want pending", got)
	}
	if got := f.intentNotBefore(t, "pw-later"); got != "2026-11-17T14:15:00Z" {
		t.Fatalf("upcoming prewarning not_before = %q, want 14:15", got)
	}
	if got := f.count(t, `SELECT COUNT(*) FROM intents WHERE dedup_key='pw|`+f.profileID+`|iv-1'`); got != 1 {
		t.Fatalf("rows for started prewarning dedup key = %d, want 1", got)
	}
	if got := f.intentState(t, "pw-processing"); got != "processing" {
		t.Fatalf("processing intent state = %q", got)
	}
	if got := f.deliveryState(t, "delivery-pw-processing"); got != "in_flight" {
		t.Fatalf("in-flight delivery state = %q", got)
	}
	if got := f.intentState(t, "pw-sent"); got != string(alert.StateSent) {
		t.Fatalf("sent intent state = %q", got)
	}
	if got := f.deliveryState(t, "delivery-pw-sent"); got != "sent" {
		t.Fatalf("sent delivery state = %q", got)
	}
}

// A pending pre-warning whose stored payload or expiry cannot be re-evaluated
// must fail the whole lead change. Silently skipping it would commit the new
// lead while leaving the warning on the old schedule.
func TestLeadChangeFailsClosedOnUnreadablePrewarning(t *testing.T) {
	start := intentTestNow.Add(time.Hour)
	end := intentTestNow.Add(2 * time.Hour)
	cases := []struct {
		name      string
		payload   any
		badExpiry bool
	}{
		{"malformed payload", "not-json", false},
		// Primary is present but Start is zero: the production guard must reject
		// the row instead of treating it as a re-evaluable pre-warning.
		{"missing interval start", alert.Payload{
			Kind:    alert.KindPrewarning,
			Primary: &alert.Item{ID: "iv-1", End: end.UTC(), EndLocal: end.UTC().Format("15:04")},
		}, false},
		{"unparseable expiry", nil, true},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := newIntentFixture(t, nil)
			payload := tc.payload
			if payload == nil {
				payload = prewarningPayload(f.profileID, start, end)
			}
			f.insertIntent(t, storedIntent{
				id: "pw-active", dedupKey: "pw|" + f.profileID + "|iv-1", profileID: f.profileID,
				kind: string(alert.KindPrewarning), payload: payload,
				state: string(alert.StatePending), notBefore: intentTestNow.Add(45 * time.Minute), expiresAt: end,
			})
			f.insertDelivery(t, "delivery-pw-active", "pw-active", 42, "pending")
			if tc.badExpiry {
				if _, err := f.db.Exec(`UPDATE intents SET expires_at='not-a-time' WHERE id='pw-active'`); err != nil {
					t.Fatalf("corrupt expiry: %v", err)
				}
			}

			if _, err := f.service.SetLeadMinutes(context.Background(), 42, 30); err == nil {
				t.Fatalf("%s: lead change unexpectedly succeeded", tc.name)
			}
			if got := f.intentState(t, "pw-active"); got != string(alert.StatePending) {
				t.Fatalf("prewarning state = %q, want pending", got)
			}
			if got := f.intentNotBefore(t, "pw-active"); got != "2026-11-17T12:45:00Z" {
				t.Fatalf("prewarning not_before = %q, want untouched", got)
			}
			if got := f.deliveryState(t, "delivery-pw-active"); got != "pending" {
				t.Fatalf("prewarning delivery = %q, want pending", got)
			}
			if got := f.count(t, `SELECT COUNT(*) FROM intents WHERE user_id=42 AND state='cancelled'`); got != 0 {
				t.Fatalf("cancelled intents = %d, want 0", got)
			}
			if lead := f.activeProfile(t).LeadMinutes; lead != profile.DefaultLeadMinutes {
				t.Fatalf("profile lead = %d, want unchanged %d", lead, profile.DefaultLeadMinutes)
			}
		})
	}
}

func TestRepeatedLeadRescheduleIsIdempotentAcrossRestart(t *testing.T) {
	f := newIntentFixture(t, nil)
	start := intentTestNow.Add(time.Hour)
	end := intentTestNow.Add(2 * time.Hour)
	dedupKey := "pw|" + f.profileID + "|iv-1"
	f.insertIntent(t, storedIntent{
		id: "pw-active", dedupKey: dedupKey, profileID: f.profileID,
		kind: string(alert.KindPrewarning), payload: prewarningPayload(f.profileID, start, end),
		state: string(alert.StatePending), notBefore: intentTestNow.Add(45 * time.Minute), expiresAt: end,
	})
	f.insertDelivery(t, "delivery-pw-active", "pw-active", 42, "pending")

	ctx := context.Background()
	if _, err := f.service.SetLeadMinutes(ctx, 42, 30); err != nil {
		t.Fatalf("set lead 30: %v", err)
	}
	if got := f.intentNotBefore(t, "pw-active"); got != "2026-11-17T12:30:00Z" {
		t.Fatalf("not_before after 30m lead = %q", got)
	}
	if _, err := f.service.SetLeadMinutes(ctx, 42, 60); err != nil {
		t.Fatalf("set lead 60: %v", err)
	}
	if got := f.intentNotBefore(t, "pw-active"); got != "2026-11-17T12:00:00Z" {
		t.Fatalf("not_before after 60m lead = %q", got)
	}

	// A restarted process sees the same pending row and must update it instead
	// of inserting a second warning.
	restarted := newProfileIntents(f.db, f.clock)
	service, err := profile.New(f.db, profile.Options{Clock: f.clock, Source: "miyinvertor", Intents: restarted})
	if err != nil {
		t.Fatalf("restarted profile service: %v", err)
	}
	if _, err := service.SetLeadMinutes(ctx, 42, 30); err != nil {
		t.Fatalf("restarted set lead 30: %v", err)
	}

	if got := f.count(t, `SELECT COUNT(*) FROM intents WHERE dedup_key=?`, dedupKey); got != 1 {
		t.Fatalf("intents with dedup key %q = %d, want 1", dedupKey, got)
	}
	if got := f.count(t, `SELECT COUNT(*) FROM deliveries WHERE intent_id='pw-active'`); got != 1 {
		t.Fatalf("deliveries for prewarning = %d, want 1", got)
	}
	if got := f.intentNotBefore(t, "pw-active"); got != "2026-11-17T12:30:00Z" {
		t.Fatalf("not_before after restart = %q, want 12:30", got)
	}
	if got := f.intentState(t, "pw-active"); got != string(alert.StatePending) {
		t.Fatalf("prewarning state = %q, want pending", got)
	}
	if got := f.deliveryState(t, "delivery-pw-active"); got != "pending" {
		t.Fatalf("prewarning delivery = %q, want pending", got)
	}
	if got := f.count(t, `SELECT COUNT(*) FROM intents WHERE user_id=42 AND state='cancelled'`); got != 0 {
		t.Fatalf("cancelled intents = %d, want 0", got)
	}
}

func TestRejectedScopeAndLeadChangesLeavePendingRowsUntouched(t *testing.T) {
	cases := []struct {
		name   string
		change profile.InteractiveChange
	}{
		{"unmapped queue", profile.InteractiveChange{Kind: profile.InteractiveQueue, Queue: "9.9"}},
		{"lead out of range", profile.InteractiveChange{Kind: profile.InteractiveLead, LeadMinutes: 121}},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := newIntentFixture(t, nil)
			start := intentTestNow.Add(time.Hour)
			end := intentTestNow.Add(2 * time.Hour)
			f.insertIntent(t, storedIntent{
				id: "pw-active", dedupKey: "pw|" + f.profileID + "|iv-1", profileID: f.profileID,
				kind: string(alert.KindPrewarning), payload: prewarningPayload(f.profileID, start, end),
				state: string(alert.StatePending), notBefore: intentTestNow.Add(45 * time.Minute), expiresAt: end,
			})
			f.insertDelivery(t, "delivery-pw-active", "pw-active", 42, "pending")
			before := f.activeProfile(t)

			if _, err := f.service.ApplyInteractive(context.Background(), 42, tc.change); err == nil {
				t.Fatalf("rejected %s unexpectedly succeeded", tc.name)
			}

			if got := f.intentState(t, "pw-active"); got != string(alert.StatePending) {
				t.Fatalf("prewarning state = %q, want pending", got)
			}
			if got := f.intentNotBefore(t, "pw-active"); got != "2026-11-17T12:45:00Z" {
				t.Fatalf("prewarning not_before = %q, want untouched", got)
			}
			if got := f.deliveryState(t, "delivery-pw-active"); got != "pending" {
				t.Fatalf("prewarning delivery = %q, want pending", got)
			}
			if got := f.count(t, `SELECT COUNT(*) FROM intents WHERE user_id=42 AND state='cancelled'`); got != 0 {
				t.Fatalf("cancelled intents = %d, want 0", got)
			}
			after := f.activeProfile(t)
			if before.Queue != after.Queue || before.LeadMinutes != after.LeadMinutes {
				t.Fatalf("rejected %s changed profile: before %+v after %+v", tc.name, before, after)
			}
		})
	}
}

func TestRolledBackChangesRestoreEveryPendingRow(t *testing.T) {
	rollback := errors.New("force rollback")

	t.Run("scope change", func(t *testing.T) {
		f := newIntentFixture(t, nil)
		start := intentTestNow.Add(time.Hour)
		end := intentTestNow.Add(2 * time.Hour)
		f.insertIntent(t, storedIntent{
			id: "pw-active", dedupKey: "pw|" + f.profileID + "|iv-1", profileID: f.profileID,
			kind: string(alert.KindPrewarning), payload: prewarningPayload(f.profileID, start, end),
			state: string(alert.StatePending), notBefore: intentTestNow.Add(45 * time.Minute), expiresAt: end,
		})
		f.insertDelivery(t, "delivery-pw-active", "pw-active", 42, "pending")

		err := store.WithTx(context.Background(), f.db, func(tx *sql.Tx) error {
			if _, err := f.service.WithTx(tx).ApplyInteractive(context.Background(), 42, profile.InteractiveChange{
				Kind:  profile.InteractiveQueue,
				Queue: "1.2",
			}); err != nil {
				return err
			}
			return rollback
		})
		if !errors.Is(err, rollback) {
			t.Fatalf("transaction error = %v, want %v", err, rollback)
		}
		if got := f.intentState(t, "pw-active"); got != string(alert.StatePending) {
			t.Fatalf("prewarning state = %q, want pending", got)
		}
		if got := f.deliveryState(t, "delivery-pw-active"); got != "pending" {
			t.Fatalf("prewarning delivery = %q, want pending", got)
		}
		if queue := f.activeProfile(t).Queue; queue != "1.1" {
			t.Fatalf("rolled-back queue = %q, want 1.1", queue)
		}
	})

	t.Run("lead change", func(t *testing.T) {
		f := newIntentFixture(t, nil)
		start := intentTestNow.Add(time.Hour)
		end := intentTestNow.Add(2 * time.Hour)
		f.insertIntent(t, storedIntent{
			id: "pw-active", dedupKey: "pw|" + f.profileID + "|iv-1", profileID: f.profileID,
			kind: string(alert.KindPrewarning), payload: prewarningPayload(f.profileID, start, end),
			state: string(alert.StatePending), notBefore: intentTestNow.Add(45 * time.Minute), expiresAt: end,
		})
		f.insertDelivery(t, "delivery-pw-active", "pw-active", 42, "pending")

		err := store.WithTx(context.Background(), f.db, func(tx *sql.Tx) error {
			if _, err := f.service.WithTx(tx).SetLeadMinutes(context.Background(), 42, 45); err != nil {
				return err
			}
			return rollback
		})
		if !errors.Is(err, rollback) {
			t.Fatalf("transaction error = %v, want %v", err, rollback)
		}
		if got := f.intentNotBefore(t, "pw-active"); got != "2026-11-17T12:45:00Z" {
			t.Fatalf("prewarning not_before = %q, want rolled back", got)
		}
		if got := f.intentState(t, "pw-active"); got != string(alert.StatePending) {
			t.Fatalf("prewarning state = %q, want pending", got)
		}
		if lead := f.activeProfile(t).LeadMinutes; lead != profile.DefaultLeadMinutes {
			t.Fatalf("rolled-back lead = %d, want %d", lead, profile.DefaultLeadMinutes)
		}
	})

	t.Run("silence", func(t *testing.T) {
		f := newIntentFixture(t, nil)
		ctx := context.Background()
		work, err := f.service.CreateNamedProfile(ctx, 42, profile.Work, profile.Scope{
			Region: "mykolaiv", Operator: "obl", Queue: "1.3",
		})
		if err != nil {
			t.Fatalf("create work profile: %v", err)
		}
		start := intentTestNow.Add(time.Hour)
		end := intentTestNow.Add(2 * time.Hour)
		f.insertIntent(t, storedIntent{
			id: "pw-work", dedupKey: "pw|" + work.ID + "|iv-1", profileID: work.ID,
			kind: string(alert.KindPrewarning), payload: prewarningPayload(work.ID, start, end),
			state: string(alert.StatePending), notBefore: intentTestNow.Add(45 * time.Minute), expiresAt: end,
		})
		f.insertDelivery(t, "delivery-pw-work", "pw-work", 42, "pending")
		deadline := intentTestNow.Add(20 * time.Minute).Format(time.RFC3339)
		insertChangeGeneration(t, f.db, work.ID, "2026-11-17", "open", "", deadline)
		pauseRowsBefore := f.count(t, `SELECT COUNT(*) FROM profile_policy_history WHERE user_id=42 AND kind='pause'`)

		err = store.WithTx(ctx, f.db, func(tx *sql.Tx) error {
			if _, err := f.service.WithTx(tx).SetSilence(ctx, 42, work.ID, true); err != nil {
				return err
			}
			return rollback
		})
		if !errors.Is(err, rollback) {
			t.Fatalf("transaction error = %v, want %v", err, rollback)
		}
		if got := f.intentState(t, "pw-work"); got != string(alert.StatePending) {
			t.Fatalf("work prewarning state = %q, want pending", got)
		}
		if got := f.deliveryState(t, "delivery-pw-work"); got != "pending" {
			t.Fatalf("work prewarning delivery = %q, want pending", got)
		}
		if state, reason := generationState(t, f.db, work.ID, "2026-11-17"); state != "open" || reason.Valid {
			t.Fatalf("work batch = %s/%v, want open after rollback", state, reason)
		}
		var enabled int
		if err := f.db.QueryRow(`SELECT notifications_enabled FROM profiles WHERE id=?`, work.ID).Scan(&enabled); err != nil {
			t.Fatalf("read work silence: %v", err)
		}
		if enabled != 1 {
			t.Fatalf("rolled-back work notifications_enabled = %d, want 1", enabled)
		}
		if got := f.count(t, `SELECT COUNT(*) FROM profile_policy_history WHERE user_id=42 AND kind='pause'`); got != pauseRowsBefore {
			t.Fatalf("pause history rows after silence = %d, want the %d pre-silence rows unchanged", got, pauseRowsBefore)
		}

	})
}

// countingSender records attempts without responding to Telegram.
type countingSender struct {
	mu    sync.Mutex
	sends int
}

func (s *countingSender) Send(context.Context, delivery.SendRequest) (delivery.SendResult, error) {
	s.mu.Lock()
	s.sends++
	s.mu.Unlock()
	return delivery.SendResult{MessageID: 1}, nil
}

func (s *countingSender) count() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.sends
}

// alwaysRecipient reports a reachable user so a live intent would be claimable.
type alwaysRecipient struct{}

func (alwaysRecipient) Recipient(_ context.Context, userID identity.UserID, _ string) (delivery.Recipient, error) {
	return delivery.Recipient{UserID: userID, ChatID: identity.ChatID(userID), Found: true, NotificationsEnabled: true}, nil
}

func (alwaysRecipient) RecipientTx(_ context.Context, _ *sql.Tx, userID identity.UserID, _ string) (delivery.Recipient, error) {
	return alwaysRecipient{}.Recipient(context.Background(), userID, "")
}

func (alwaysRecipient) MarkBlocked(context.Context, identity.UserID) error { return nil }

func TestCancelledRowsAreNeverSelectedForDispatch(t *testing.T) {
	f := newIntentFixture(t, nil)
	start := intentTestNow.Add(time.Hour)
	end := intentTestNow.Add(2 * time.Hour)
	f.insertIntent(t, storedIntent{
		id: "pw-active", dedupKey: "pw|" + f.profileID + "|iv-1", profileID: f.profileID,
		kind: string(alert.KindPrewarning), payload: prewarningPayload(f.profileID, start, end),
		state: string(alert.StatePending), notBefore: intentTestNow.Add(-time.Minute), expiresAt: end,
	})
	f.insertDelivery(t, "delivery-pw-active", "pw-active", 42, "pending")

	if _, err := f.service.ApplyInteractive(context.Background(), 42, profile.InteractiveChange{
		Kind:  profile.InteractiveQueue,
		Queue: "1.2",
	}); err != nil {
		t.Fatalf("apply scope change: %v", err)
	}
	if got := f.intentState(t, "pw-active"); got != string(alert.StateCancelled) {
		t.Fatalf("prewarning state = %q, want cancelled", got)
	}

	sender := &countingSender{}
	outbox, err := delivery.NewOutbox(f.db, delivery.Options{
		Clock:      f.clock,
		Sender:     sender,
		Recipients: alwaysRecipient{},
	})
	if err != nil {
		t.Fatalf("new outbox: %v", err)
	}
	if _, err := outbox.ProcessOnce(context.Background()); err != nil {
		t.Fatalf("dispatch pass: %v", err)
	}
	if sender.count() != 0 {
		t.Fatalf("cancelled intent was dispatched: %d sends", sender.count())
	}
	if got := countRows(t, f.db, `SELECT COUNT(*) FROM intents WHERE user_id=42 AND state='pending'`); got != 0 {
		t.Fatalf("dispatch resurrected %d pending intents", got)
	}
}
