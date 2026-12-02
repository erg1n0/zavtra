package app

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"testing"
	"time"

	"energy-mk/internal/alert"
	"energy-mk/internal/delivery"
	"energy-mk/internal/profile"
	"energy-mk/internal/store"
)

type boundaryScriptSender struct {
	attempts   []string
	firstError error
}

func (s *boundaryScriptSender) Send(_ context.Context, request delivery.SendRequest) (delivery.SendResult, error) {
	s.attempts = append(s.attempts, request.Text)
	if len(s.attempts) == 1 && s.firstError != nil {
		return delivery.SendResult{}, s.firstError
	}
	return delivery.SendResult{MessageID: int64(len(s.attempts))}, nil
}

func boundaryPartFixture(t *testing.T) (*pipelineFixture, []store.FrozenIntent) {
	t.Helper()
	f := newPipelineFixture(t)
	ctx := context.Background()
	if err := f.pipe.PollRound(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := f.db.ExecContext(ctx, `UPDATE profiles SET dnd_start='07:25',dnd_end='08:25' WHERE id='profile-4242'`); err != nil {
		t.Fatal(err)
	}
	if err := f.pipe.ensureActivation(ctx); err != nil {
		t.Fatal(err)
	}
	profiles, err := (&alertProfiles{db: f.db}).ActiveProfiles(ctx)
	if err != nil || len(profiles) != 1 {
		t.Fatalf("profiles=%v err=%v", profiles, err)
	}
	profiles[0].Source = f.pipe.source
	start := time.Date(2026, 11, 23, 5, 25, 0, 0, time.UTC)
	view := alert.BoundaryView{Profile: profiles[0], Start: start, End: start.Add(time.Hour), DateLabel: "2026-11-23", Pre: true}
	if err := (&quietBoundaryMaterializer{pipeline: f.pipe, pacer: immediatePacer{}}).Materialize(ctx, view); err != nil {
		t.Fatal(err)
	}
	group := fmt.Sprintf("quiet|%s|pre|%s|%s", profiles[0].ID, start.Format(time.RFC3339Nano), view.DateLabel)
	parts, found, err := store.LoadFrozenIntents(ctx, f.db, group)
	if err != nil || !found || len(parts) != 1 {
		t.Fatalf("load source part: %v found=%v err=%v", parts, found, err)
	}
	if _, err := f.db.ExecContext(ctx, `UPDATE deliveries SET state='cancelled' WHERE intent_id=?`, parts[0].IntentID); err != nil {
		t.Fatal(err)
	}
	if _, err := f.db.ExecContext(ctx, `UPDATE intents SET state='cancelled' WHERE id=?`, parts[0].IntentID); err != nil {
		t.Fatal(err)
	}
	var payload frozenBoundaryPayload
	if err := json.Unmarshal([]byte(parts[0].Payload), &payload); err != nil {
		t.Fatal(err)
	}
	pair := make([]store.FrozenIntent, 2)
	for i := range pair {
		pair[i] = parts[0]
		pair[i].IntentID = fmt.Sprintf("fixture-boundary-i-%d", 1-i)
		pair[i].DeliveryID = fmt.Sprintf("fixture-boundary-d-%d", i)
		payload.PartIndex, payload.PartCount, payload.Text = i, len(pair), fmt.Sprintf("boundary part %d", i+1)
		raw, err := json.Marshal(payload)
		if err != nil {
			t.Fatal(err)
		}
		pair[i].Payload = string(raw)
	}
	if _, duplicate, err := store.InsertFrozenIntents(ctx, f.db, "boundary-test-pair", pair, nil); err != nil || duplicate {
		t.Fatalf("insert pair duplicate=%v err=%v", duplicate, err)
	}
	return f, pair
}

func boundaryTestOutbox(t *testing.T, f *pipelineFixture, sender delivery.Sender) *delivery.Outbox {
	t.Helper()
	outbox, err := delivery.NewOutbox(f.db, delivery.Options{
		Clock: f.now, Sender: sender, Recipients: &deliveryRecipients{db: f.db, clock: f.now},
		Schedule: &scheduleValidity{pipeline: f.pipe}, Boundary: &quietBoundaryGuard{pipeline: f.pipe},
		Pacer: immediatePacer{}, Config: delivery.Config{BatchSize: 1}, Jitter: func() float64 { return 0 },
	})
	if err != nil {
		t.Fatal(err)
	}
	return outbox
}

func TestFrozenPartsStopAfterRevisionBetweenSends(t *testing.T) {
	f, pair := boundaryPartFixture(t)
	ctx := context.Background()
	sender := &boundaryScriptSender{}
	outbox := boundaryTestOutbox(t, f, sender)
	if _, err := outbox.ProcessOnce(ctx); err != nil {
		t.Fatal(err)
	}
	if len(sender.attempts) != 1 || sender.attempts[0] != "boundary part 1" {
		t.Fatalf("attempts=%v", sender.attempts)
	}
	if _, err := f.db.ExecContext(ctx, `UPDATE snapshots SET canonical_digest='changed' WHERE source_id='miyinvertor' AND region_id='mykolaiv' AND queue_key='1.1'`); err != nil {
		t.Fatal(err)
	}
	if _, err := outbox.ProcessOnce(ctx); err != nil {
		t.Fatal(err)
	}
	if len(sender.attempts) != 1 {
		t.Fatalf("obsolete second part attempted: %v", sender.attempts)
	}
	var first, second string
	if err := f.db.QueryRowContext(ctx, `SELECT state FROM intents WHERE id=?`, pair[0].IntentID).Scan(&first); err != nil {
		t.Fatal(err)
	}
	if err := f.db.QueryRowContext(ctx, `SELECT state FROM intents WHERE id=?`, pair[1].IntentID).Scan(&second); err != nil {
		t.Fatal(err)
	}
	if first != "sent" || second != "cancelled" {
		t.Fatalf("part states=%s/%s", first, second)
	}
}

func TestFrozenPartRestartRetriesOnlyProvenUndelivered(t *testing.T) {
	for _, tc := range []struct {
		name      string
		first     error
		wantCalls int
	}{
		{"unreachable", delivery.Unreachable(errors.New("connection refused")), 3},
		{"uncertain", delivery.Ambiguous(errors.New("unknown outcome")), 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f, _ := boundaryPartFixture(t)
			sender := &boundaryScriptSender{firstError: tc.first}
			outbox := boundaryTestOutbox(t, f, sender)
			if _, err := outbox.ProcessOnce(context.Background()); err != nil {
				t.Fatal(err)
			}
			if tc.name == "unreachable" {
				if _, err := outbox.ProcessOnce(context.Background()); err != nil {
					t.Fatal(err)
				}
				if len(sender.attempts) != 1 {
					t.Fatalf("later part overtook retry: %v", sender.attempts)
				}
			}
			f.now.Advance(10 * time.Second)
			outbox = boundaryTestOutbox(t, f, sender)
			for range 3 {
				if _, err := outbox.ProcessOnce(context.Background()); err != nil {
					t.Fatal(err)
				}
			}
			if len(sender.attempts) != tc.wantCalls {
				t.Fatalf("attempts=%v, want %d", sender.attempts, tc.wantCalls)
			}
			if sender.attempts[0] != "boundary part 1" || sender.attempts[len(sender.attempts)-1] != "boundary part 2" {
				t.Fatalf("part ordering across restart = %v", sender.attempts)
			}
			if tc.name == "unreachable" && sender.attempts[1] != "boundary part 1" {
				t.Fatalf("proven-undelivered retry ordering = %v", sender.attempts)
			}
		})
	}
}

func TestFrozenPartSourceLookupErrorAfterPacingRemainsError(t *testing.T) {
	f, _ := boundaryPartFixture(t)
	ctx := context.Background()
	sender := &boundaryScriptSender{}
	pacer := &profileStatePacer{mutate: func(ctx context.Context) {
		if _, err := f.db.ExecContext(ctx, `ALTER TABLE source_health RENAME TO unavailable_source_health`); err != nil {
			t.Fatal(err)
		}
	}}
	outbox, err := delivery.NewOutbox(f.db, delivery.Options{
		Clock: f.now, Sender: sender, Recipients: &deliveryRecipients{db: f.db, clock: f.now},
		Schedule: &scheduleValidity{pipeline: f.pipe}, Boundary: &quietBoundaryGuard{pipeline: f.pipe},
		Pacer: pacer, Config: delivery.Config{BatchSize: 1},
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := outbox.ProcessOnce(ctx); err == nil {
		t.Fatal("source lookup error was reported as success")
	}
	if len(sender.attempts) != 0 {
		t.Fatalf("transport called after source lookup error: %v", sender.attempts)
	}
}

func TestFrozenPartAcceptedBeforeRestartIsNotReplayed(t *testing.T) {
	f, _ := boundaryPartFixture(t)
	sender := &boundaryScriptSender{}
	if _, err := boundaryTestOutbox(t, f, sender).ProcessOnce(context.Background()); err != nil {
		t.Fatal(err)
	}
	restarted := boundaryTestOutbox(t, f, sender)
	if _, err := restarted.ProcessOnce(context.Background()); err != nil {
		t.Fatal(err)
	}
	if _, err := restarted.ProcessOnce(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(sender.attempts) != 2 || sender.attempts[0] != "boundary part 1" || sender.attempts[1] != "boundary part 2" {
		t.Fatalf("attempts across restart = %v, want each frozen part once", sender.attempts)
	}
}

func TestBoundaryQuietChangeDuringPacingCancelsClaimAndRemainder(t *testing.T) {
	f, pair := boundaryPartFixture(t)
	ctx := context.Background()
	service, err := newProfileService(f.db, f.now, f.pipe.source)
	if err != nil {
		t.Fatal(err)
	}
	sender := &boundaryScriptSender{}
	pacer := &profileStatePacer{mutate: func(ctx context.Context) {
		window, err := profile.ParseQuietHours("22:00", "06:00")
		if err != nil {
			t.Fatal(err)
		}
		if _, err := service.SetQuietHours(ctx, 4242, &window); err != nil {
			t.Fatal(err)
		}
		window, err = profile.ParseQuietHours("07:25", "08:25")
		if err != nil {
			t.Fatal(err)
		}
		if _, err := service.SetQuietHours(ctx, 4242, &window); err != nil {
			t.Fatal(err)
		}
	}}
	outbox, err := delivery.NewOutbox(f.db, delivery.Options{
		Clock: f.now, Sender: sender, Recipients: &deliveryRecipients{db: f.db, clock: f.now},
		Schedule: &scheduleValidity{pipeline: f.pipe}, Boundary: &quietBoundaryGuard{pipeline: f.pipe},
		Pacer: pacer, Config: delivery.Config{BatchSize: 1},
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := outbox.ProcessOnce(ctx); err != nil {
		t.Fatal(err)
	}
	if len(sender.attempts) != 0 {
		t.Fatalf("transport called after invalidation: %v", sender.attempts)
	}
	for _, part := range pair {
		var state string
		if err := f.db.QueryRowContext(ctx, `SELECT state FROM intents WHERE id=?`, part.IntentID).Scan(&state); err != nil {
			t.Fatal(err)
		}
		if state != "cancelled" {
			t.Fatalf("part %s state = %s, want cancelled", part.IntentID, state)
		}
	}
}

func TestBoundaryDeletionDuringPacingCancelsClaimAndRemainder(t *testing.T) {
	f, pair := boundaryPartFixture(t)
	ctx := context.Background()
	service, err := newProfileService(f.db, f.now, f.pipe.source)
	if err != nil {
		t.Fatal(err)
	}
	sender := &boundaryScriptSender{}
	pacer := &profileStatePacer{mutate: func(ctx context.Context) {
		if _, err := service.RequestDeletion(ctx, 4242); err != nil {
			t.Fatal(err)
		}
	}}
	outbox, err := delivery.NewOutbox(f.db, delivery.Options{
		Clock: f.now, Sender: sender, Recipients: &deliveryRecipients{db: f.db, clock: f.now},
		Schedule: &scheduleValidity{pipeline: f.pipe}, Boundary: &quietBoundaryGuard{pipeline: f.pipe},
		Pacer: pacer, Config: delivery.Config{BatchSize: 1},
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := outbox.ProcessOnce(ctx); err != nil {
		t.Fatal(err)
	}
	if len(sender.attempts) != 0 {
		t.Fatalf("transport called after deletion: %v", sender.attempts)
	}
	for _, part := range pair {
		var state string
		if err := f.db.QueryRowContext(ctx, `SELECT state FROM intents WHERE id=?`, part.IntentID).Scan(&state); err != nil {
			t.Fatal(err)
		}
		if state != "cancelled" {
			t.Fatalf("part %s state = %s, want cancelled", part.IntentID, state)
		}
	}
}
