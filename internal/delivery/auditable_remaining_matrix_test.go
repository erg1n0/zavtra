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

type stagedMatrixSchedule struct {
	final      delivery.ScheduleValidation
	finalErr   error
	postErr    error
	refreshErr error
	calls      int
}

func (s *stagedMatrixSchedule) ValidateSchedule(_ context.Context, tx *sql.Tx, profile, source string, now time.Time) (delivery.ScheduleValidation, error) {
	if tx != nil {
		return s.final, s.finalErr
	}
	s.calls++
	if s.calls == 2 && s.postErr != nil {
		return delivery.ScheduleValidation{}, s.postErr
	}
	if s.calls == 2 && s.refreshErr != nil {
		return delivery.ScheduleValidation{}, nil
	}
	return delivery.ScheduleValidation{ProfileID: profile, SourceID: source, RegionID: "r", OperatorID: "o", QueueKey: "q", FetchedAt: now, Usable: true, StatusIcon: delivery.StatusCircleClear}, nil
}
func (s *stagedMatrixSchedule) RefreshSchedule(context.Context, string, string) error {
	return s.refreshErr
}

type failingMatrixBoundary struct{ err error }

func (b failingMatrixBoundary) CheckBoundary(context.Context, *sql.Tx, delivery.BoundaryRequest) (delivery.BoundaryVerdict, error) {
	return delivery.BoundaryVerdict{}, b.err
}

func TestPostPacingRefreshDecisionReasons(t *testing.T) {
	for _, tc := range []struct {
		name, want                string
		validationErr, refreshErr error
	}{
		{"validation", "validation_error", errors.New("validation"), nil},
		{"conflict", "refresh_conflict", nil, apperr.ErrRefreshConflict},
		{"lease", "refresh_lease_lost", nil, apperr.ErrLeaseLost},
		{"unavailable", "refresh_unavailable", nil, errors.New("unavailable")},
		{"shutdown", "shutdown", nil, context.Canceled},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newFixture(t, fixtureOptions{users: []identity.UserID{7}})
			s := &stagedMatrixSchedule{postErr: tc.validationErr, refreshErr: tc.refreshErr}
			outbox, err := delivery.NewOutbox(f.db, delivery.Options{Clock: f.clock, Sender: f.sender, Recipients: f.recipients, StrictSchedule: s, Config: delivery.Config{Location: kyivLocation(t)}, Pacer: unlimitedPacer{}})
			if err != nil {
				t.Fatal(err)
			}
			f.enqueue(t, "post-refresh", 7, func(req *delivery.EnqueueRequest) { req.RequiresFreshSchedule = true })
			mustProcess(t, outbox)
			assertGatedDecision(t, f, "post-refresh", tc.want)
			if s.calls != 2 {
				t.Fatalf("validation calls=%d, want 2", s.calls)
			}
		})
	}
}

func TestFinalTransactionalScheduleAndRendererReasons(t *testing.T) {
	for _, tc := range []struct {
		name, kind, want string
		finalErr         error
		valid, icon      bool
		renderer         delivery.AttemptStatusRenderer
	}{
		{name: "validation error", want: "validation_error", finalErr: errors.New("validation")},
		{name: "unusable", want: "source_unusable"},
		{name: "missing renderer", kind: "prewarning", want: "source_unusable", valid: true, icon: true},
		{name: "invalid icon", kind: "restoration", want: "source_unusable", valid: true, renderer: func(string, string, string) (string, bool) { return "ok", true }},
		{name: "renderer rejects", kind: "prewarning", want: "source_unusable", valid: true, icon: true, renderer: func(string, string, string) (string, bool) { return "", false }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newFixture(t, fixtureOptions{users: []identity.UserID{7}})
			s := &stagedMatrixSchedule{finalErr: tc.finalErr}
			if tc.valid {
				s.final = delivery.ScheduleValidation{RegionID: "r", OperatorID: "o", QueueKey: "q", FetchedAt: f.clock.Now(), Usable: true}
			}
			if tc.icon {
				s.final.StatusIcon = delivery.StatusCircleClear
			}
			outbox, err := delivery.NewOutbox(f.db, delivery.Options{Clock: f.clock, Sender: f.sender, Recipients: f.recipients, StrictSchedule: s, AttemptStatus: tc.renderer, Config: delivery.Config{Location: kyivLocation(t)}, Pacer: unlimitedPacer{}})
			if err != nil {
				t.Fatal(err)
			}
			f.enqueue(t, "final-schedule", 7, func(req *delivery.EnqueueRequest) {
				req.RequiresFreshSchedule = true
				if tc.kind != "" {
					req.Kind = tc.kind
				}
			})
			mustProcess(t, outbox)
			assertGatedDecision(t, f, "final-schedule", tc.want)
		})
	}
}

func TestEligibleBoundaryCommitsBeforeTransport(t *testing.T) {
	for _, kind := range []string{"quiet_prewindow", "quiet_postwindow"} {
		t.Run(kind, func(t *testing.T) {
			f := newFixture(t, fixtureOptions{users: []identity.UserID{7}})
			outbox, err := delivery.NewOutbox(f.db, delivery.Options{Clock: f.clock, Sender: f.sender, Recipients: f.recipients, Boundary: matrixBoundary{delivery.BoundaryVerdict{Eligible: true}}, Config: delivery.Config{Location: kyivLocation(t)}, Pacer: unlimitedPacer{}})
			if err != nil {
				t.Fatal(err)
			}
			f.enqueue(t, "boundary-eligible", 7, func(req *delivery.EnqueueRequest) { req.Kind = kind })
			f.sender.onSend = func() {
				var started sql.NullString
				if err := f.db.QueryRow(`SELECT send_started_at FROM intents WHERE dedup_key='boundary-eligible'`).Scan(&started); err != nil || !started.Valid {
					t.Errorf("send-start=%v err=%v", started, err)
				}
			}
			mustProcess(t, outbox)
			if f.sender.sentCount() != 1 {
				t.Fatalf("sends=%d", f.sender.sentCount())
			}
		})
	}
}

func TestSendStartClaimLossPreservesOtherOwner(t *testing.T) {
	f := newFixture(t, fixtureOptions{users: []identity.UserID{7}})
	f.enqueue(t, "lost-claim", 7, nil)
	reads := 0
	f.recipients.onRead = func() {
		reads++
		if reads == 2 {
			if _, err := f.db.Exec(`UPDATE deliveries SET claimed_by='other-owner' WHERE intent_id=(SELECT id FROM intents WHERE dedup_key='lost-claim')`); err != nil {
				t.Fatal(err)
			}
		}
	}
	mustProcess(t, f.outbox)
	assertUnstartedClaim(t, f.db, "lost-claim", f.sender)
	var owner string
	if err := f.db.QueryRow(`SELECT claimed_by FROM deliveries WHERE intent_id=(SELECT id FROM intents WHERE dedup_key='lost-claim')`).Scan(&owner); err != nil || owner != "other-owner" {
		t.Fatalf("owner=%q err=%v", owner, err)
	}
}

func TestBoundaryErrorLeavesUnstartedClaim(t *testing.T) {
	f := newFixture(t, fixtureOptions{users: []identity.UserID{7}})
	failure := errors.New("boundary read")
	outbox, err := delivery.NewOutbox(f.db, delivery.Options{Clock: f.clock, Sender: f.sender, Recipients: f.recipients, Boundary: failingMatrixBoundary{failure}, Config: delivery.Config{Location: kyivLocation(t)}, Pacer: unlimitedPacer{}})
	if err != nil {
		t.Fatal(err)
	}
	f.enqueue(t, "boundary-error", 7, func(req *delivery.EnqueueRequest) { req.Kind = "quiet_prewindow" })
	_, err = outbox.ProcessOnce(context.Background())
	var storage *delivery.DiagnosticStorageError
	if !errors.As(err, &storage) || !errors.Is(err, failure) {
		t.Fatalf("error=%v", err)
	}
	assertUnstartedClaim(t, f.db, "boundary-error", f.sender)
}

func assertUnstartedClaim(t *testing.T, db *sql.DB, key string, sender *fakeSender) {
	t.Helper()
	var state string
	var reason, started sql.NullString
	if err := db.QueryRow(`SELECT d.state,d.terminal_reason_code,i.send_started_at FROM deliveries d JOIN intents i ON i.id=d.intent_id WHERE i.dedup_key=?`, key).Scan(&state, &reason, &started); err != nil {
		t.Fatal(err)
	}
	if state != "in_flight" || reason.Valid || started.Valid || sender.sentCount() != 0 {
		t.Fatalf("state=%s reason=%v started=%v sends=%d", state, reason, started, sender.sentCount())
	}
}

func TestFrozenFreshnessReadErrorsLeaveUnstartedClaim(t *testing.T) {
	for _, tc := range []struct {
		name, kind, group string
		fields            map[string]string
		digest            *fakeDigestFreshness
		publication       *fakePublicationFreshness
	}{
		{"digest", "digest", "digest-group|error", digestIdentityFields, &fakeDigestFreshness{err: errors.New("read")}, nil},
		{"publication", "tomorrow_publication", "tompub-group|error", map[string]string{"region": "mk", "operator": "obl", "queue": "1.1", "date_label": "2026-12-07", "snapshot_digest": "d1"}, nil, &fakePublicationFreshness{err: errors.New("read")}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			now := kyivTime(t, "2026-11-17 12:00")
			db := testDB(t)
			user := identity.UserID(81)
			seedUser(t, db, user)
			seedBatchProfile(t, db, user)
			parts := []store.FrozenIntent{frozenPart("matrix-error", tc.kind, identityPayload("part", tc.fields), tc.group, user, now, now.Add(time.Hour))}
			if _, duplicate, err := store.InsertFrozenIntents(context.Background(), db, tc.group, parts, nil); err != nil || duplicate {
				t.Fatalf("insert duplicate=%v err=%v", duplicate, err)
			}
			sender := &fakeSender{}
			outbox := newFrozenOutbox(t, db, now, sender, tc.digest, tc.publication, nil)
			_, err := outbox.ProcessOnce(context.Background())
			var storage *delivery.DiagnosticStorageError
			if !errors.As(err, &storage) {
				t.Fatalf("expected diagnostic storage error, got %v", err)
			}
			var state string
			var reason, started sql.NullString
			if err := db.QueryRow(`SELECT d.state,d.terminal_reason_code,i.send_started_at FROM deliveries d JOIN intents i ON i.id=d.intent_id WHERE d.id='matrix-error-d'`).Scan(&state, &reason, &started); err != nil {
				t.Fatal(err)
			}
			if state != "in_flight" || reason.Valid || started.Valid || sender.sentCount() != 0 {
				t.Fatalf("state=%s reason=%v started=%v sends=%d", state, reason, started, sender.sentCount())
			}
		})
	}
}
