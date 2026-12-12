package delivery_test

import (
	"context"
	"database/sql"
	"errors"
	"testing"
	"time"

	"energy-mk/internal/apperr"
	"energy-mk/internal/delivery"
	"energy-mk/internal/identity"
	"energy-mk/internal/store"
)

type refreshFailureSchedule struct{ err error }

func (s refreshFailureSchedule) ValidateSchedule(context.Context, *sql.Tx, string, string, time.Time) (delivery.ScheduleValidation, error) {
	return delivery.ScheduleValidation{}, nil
}
func (s refreshFailureSchedule) RefreshSchedule(context.Context, string, string) error { return s.err }

type matrixBoundary struct{ verdict delivery.BoundaryVerdict }

func (b matrixBoundary) CheckBoundary(context.Context, *sql.Tx, delivery.BoundaryRequest) (delivery.BoundaryVerdict, error) {
	return b.verdict, nil
}

func assertGatedDecision(t *testing.T, f *fixture, key, want string) {
	t.Helper()
	var reason, started sql.NullString
	if err := f.db.QueryRow(`SELECT d.terminal_reason_code,i.send_started_at FROM deliveries d JOIN intents i ON i.id=d.intent_id WHERE i.dedup_key=?`, key).Scan(&reason, &started); err != nil {
		t.Fatal(err)
	}
	if !reason.Valid || reason.String != want || started.Valid || f.sender.sentCount() != 0 {
		t.Fatalf("reason=%v started=%v sends=%d; want %q without send-start or transport", reason, started, f.sender.sentCount(), want)
	}
}

func TestRefreshFailuresPersistClosedReasons(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
		want string
	}{
		{"conflict", apperr.ErrRefreshConflict, "refresh_conflict"},
		{"lease lost", apperr.ErrLeaseLost, "refresh_lease_lost"},
		{"unavailable", errors.New("provider unavailable"), "refresh_unavailable"},
		{"cancelled", context.Canceled, "shutdown"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newFixture(t, fixtureOptions{users: []identity.UserID{7}})
			outbox, err := delivery.NewOutbox(f.db, delivery.Options{Clock: f.clock, Sender: f.sender, Recipients: f.recipients, StrictSchedule: refreshFailureSchedule{tc.err}, Config: delivery.Config{Location: kyivLocation(t)}, Pacer: unlimitedPacer{}})
			if err != nil {
				t.Fatal(err)
			}
			f.enqueue(t, "refresh-failure", 7, func(req *delivery.EnqueueRequest) { req.RequiresFreshSchedule = true })
			mustProcess(t, outbox)
			assertGatedDecision(t, f, "refresh-failure", tc.want)
		})
	}
}

func TestFinalRecipientGateReasons(t *testing.T) {
	for _, tc := range []struct {
		name, want string
		change     func(*delivery.Recipient)
	}{
		{"missing", "recipient_missing", func(r *delivery.Recipient) { r.Found = false }},
		{"blocked", "recipient_blocked", func(r *delivery.Recipient) { r.Blocked = true }},
		{"deletion", "deletion_requested", func(r *delivery.Recipient) { r.DeletionRequested = true }},
		{"pause", "manual_pause", func(r *delivery.Recipient) { r.NotificationsEnabled = false }},
		{"quiet", "quiet_hours", func(r *delivery.Recipient) {
			r.QuietHours = &delivery.QuietWindow{StartMinute: 11 * 60, EndMinute: 13 * 60}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newFixture(t, fixtureOptions{users: []identity.UserID{7}})
			f.enqueue(t, "final-gate", 7, nil)
			reads := 0
			f.recipients.onRead = func() {
				reads++
				if reads == 2 {
					f.recipients.set(7, tc.change)
				}
			}
			mustProcess(t, f.outbox)
			assertGatedDecision(t, f, "final-gate", tc.want)
		})
	}
}

func TestQuietBoundaryDecisionReasons(t *testing.T) {
	for _, tc := range []struct {
		name, want string
		guard      delivery.BoundaryGuard
	}{
		{"missing guard", "boundary_ineligible", nil},
		{"ineligible", "boundary_ineligible", matrixBoundary{}},
		{"superseded", "boundary_superseded", matrixBoundary{delivery.BoundaryVerdict{Superseded: true}}},
	} {
		for _, kind := range []string{"quiet_prewindow", "quiet_postwindow"} {
			t.Run(kind+"/"+tc.name, func(t *testing.T) {
				f := newFixture(t, fixtureOptions{users: []identity.UserID{7}})
				outbox, err := delivery.NewOutbox(f.db, delivery.Options{Clock: f.clock, Sender: f.sender, Recipients: f.recipients, Boundary: tc.guard, Config: delivery.Config{Location: kyivLocation(t)}, Pacer: unlimitedPacer{}})
				if err != nil {
					t.Fatal(err)
				}
				f.enqueue(t, "boundary", 7, func(req *delivery.EnqueueRequest) { req.Kind = kind })
				mustProcess(t, outbox)
				assertGatedDecision(t, f, "boundary", tc.want)
			})
		}
	}
}

func TestFrozenFreshnessPersistsOriginReason(t *testing.T) {
	for _, tc := range []struct {
		name, kind, group, reason string
		fields                    map[string]string
		digest                    *fakeDigestFreshness
		publication               *fakePublicationFreshness
	}{
		{"digest superseded", "digest", "digest-group|matrix", "digest_superseded", digestIdentityFields, &fakeDigestFreshness{supersede: true}, nil},
		{"publication superseded", "tomorrow_publication", "tompub-group|matrix", "publication_superseded", map[string]string{"region": "mk", "operator": "obl", "queue": "1.1", "date_label": "2026-12-07", "snapshot_digest": "digest-1"}, nil, &fakePublicationFreshness{supersede: true}},
		{"publication unavailable", "tomorrow_publication", "tompub-group|matrix", "publication_unavailable", map[string]string{"region": "mk", "operator": "obl", "queue": "1.1", "date_label": "2026-12-07", "snapshot_digest": "digest-1"}, nil, &fakePublicationFreshness{unavailable: true}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			now := kyivTime(t, "2026-11-17 12:00")
			db := testDB(t)
			user := identity.UserID(81)
			seedUser(t, db, user)
			seedBatchProfile(t, db, user)
			parts := []store.FrozenIntent{frozenPart("matrix-first", tc.kind, identityPayload("part", tc.fields), tc.group, user, now, now.Add(2*time.Hour))}
			if _, duplicate, err := store.InsertFrozenIntents(context.Background(), db, tc.group, parts, nil); err != nil || duplicate {
				t.Fatalf("insert frozen part: duplicate=%v err=%v", duplicate, err)
			}
			sender := &fakeSender{}
			outbox := newFrozenOutbox(t, db, now, sender, tc.digest, tc.publication, nil)
			if _, err := outbox.ProcessOnce(context.Background()); err != nil {
				t.Fatal(err)
			}
			var reason, started sql.NullString
			if err := db.QueryRow(`SELECT d.terminal_reason_code,i.send_started_at FROM deliveries d JOIN intents i ON i.id=d.intent_id WHERE d.id='matrix-first-d'`).Scan(&reason, &started); err != nil {
				t.Fatal(err)
			}
			if !reason.Valid || reason.String != tc.reason || started.Valid || sender.sentCount() != 0 {
				t.Fatalf("reason=%v started=%v sends=%d, want %q without send-start or transport", reason, started, sender.sentCount(), tc.reason)
			}
		})
	}
}
