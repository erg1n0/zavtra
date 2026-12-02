package app

import (
	"context"
	"encoding/json"
	"energy-mk/internal/profile"
	"fmt"
	"testing"
	"time"

	"energy-mk/internal/alert"
	"energy-mk/internal/delivery"
	"energy-mk/internal/store"
)

// mpOutbox builds an outbox with the production boundary guard and the given
// batch size so a frozen multi-part group can be drained in one pass.
func mpOutbox(t *testing.T, f *pipelineFixture, sender delivery.Sender, batchSize int, pacer delivery.Pacer) *delivery.Outbox {
	t.Helper()
	outbox, err := delivery.NewOutbox(f.db, delivery.Options{
		Clock: f.now, Sender: sender, Recipients: &deliveryRecipients{db: f.db, clock: f.now},
		Schedule: &scheduleValidity{pipeline: f.pipe}, Boundary: &quietBoundaryGuard{pipeline: f.pipe},
		Pacer: pacer, Config: delivery.Config{BatchSize: batchSize}, Jitter: func() float64 { return 0 },
	})
	if err != nil {
		t.Fatal(err)
	}
	return outbox
}

func mpLoadParts(t *testing.T, f *pipelineFixture, group string) []store.FrozenIntent {
	t.Helper()
	parts, found, err := store.LoadFrozenIntents(context.Background(), f.db, group)
	if err != nil || !found {
		t.Fatalf("load frozen group: found=%v err=%v", found, err)
	}
	return parts
}

func mpPartTexts(t *testing.T, parts []store.FrozenIntent) []string {
	t.Helper()
	texts := make([]string, len(parts))
	for i, part := range parts {
		var payload frozenBoundaryPayload
		if err := json.Unmarshal([]byte(part.Payload), &payload); err != nil {
			t.Fatal(err)
		}
		if payload.PartIndex != i || payload.PartCount != len(parts) {
			t.Fatalf("part %d payload index/count = %d/%d, want %d/%d", i, payload.PartIndex, payload.PartCount, i, len(parts))
		}
		texts[i] = payload.Text
	}
	return texts
}

func mpIntentState(t *testing.T, f *pipelineFixture, id string) string {
	t.Helper()
	var state string
	if err := f.db.QueryRowContext(context.Background(), `SELECT state FROM intents WHERE id=?`, id).Scan(&state); err != nil {
		t.Fatal(err)
	}
	return state
}

// mpLongTimeline inserts many whole-day outage intervals into every snapshot
// for the fixture's 2026-11-23 label so the real /day renderer splits one
// boundary view into several messages at whole-bullet boundaries.
func mpLongTimeline(t *testing.T, f *pipelineFixture) {
	t.Helper()
	ctx := context.Background()
	rows, err := f.db.QueryContext(ctx, `SELECT id FROM snapshots WHERE source_id='miyinvertor' AND region_id='mykolaiv' AND operator_id='mykolaivoblenergo' AND queue_key='1.1' AND date_label='2026-11-23'`)
	if err != nil {
		t.Fatal(err)
	}
	var ids []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			rows.Close()
			t.Fatal(err)
		}
		ids = append(ids, id)
	}
	if err := rows.Close(); err != nil {
		t.Fatal(err)
	}
	if len(ids) == 0 {
		t.Fatal("fixture has no 2026-11-23 snapshot to extend")
	}
	base := time.Date(2026, 11, 23, 0, 30, 0, 0, time.UTC)
	for _, id := range ids {
		for i := range 240 {
			start := base.Add(time.Duration(i) * 3 * time.Minute)
			if _, err := f.db.ExecContext(ctx, `INSERT INTO intervals(snapshot_id,interval_id,queue_key,date_label,start_utc,end_utc,certainty) VALUES (?,?,?,?,?,?,?)`,
				id, fmt.Sprintf("mp-%03d", i), "1.1", "2026-11-23", formatTime(start), formatTime(start.Add(time.Minute)), "definite"); err != nil {
				t.Fatal(err)
			}
		}
	}
}

func TestBoundaryMultipartFreezesOrderedPartsWithoutRerender(t *testing.T) {
	f := newPipelineFixture(t)
	ctx := context.Background()
	if err := f.pipe.PollRound(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := f.db.ExecContext(ctx, `UPDATE profiles SET dnd_start='07:25',dnd_end='08:25' WHERE id='profile-4242'`); err != nil {
		t.Fatal(err)
	}
	mpLongTimeline(t, f)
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
	parts := mpLoadParts(t, f, group)
	if len(parts) < 2 {
		t.Fatalf("frozen parts = %d, want the real renderer to split the long view", len(parts))
	}
	texts := mpPartTexts(t, parts)

	// A restart must reuse the stored set: the rejecting pacer fails the test
	// if the committed occurrence is paced or rendered again.
	if err := (&quietBoundaryMaterializer{pipeline: f.pipe, pacer: rejectingBoundaryPacer{}}).Materialize(ctx, view); err != nil {
		t.Fatalf("restart re-materialized committed parts: %v", err)
	}
	if again := mpLoadParts(t, f, group); len(again) != len(parts) {
		t.Fatalf("restart changed part count: %d -> %d", len(parts), len(again))
	}

	sender := &boundaryScriptSender{}
	outbox := mpOutbox(t, f, sender, 1, immediatePacer{})
	for range len(parts) {
		if _, err := outbox.ProcessOnce(ctx); err != nil {
			t.Fatal(err)
		}
	}
	if len(sender.attempts) != len(texts) {
		t.Fatalf("sent %d messages, want %d", len(sender.attempts), len(texts))
	}
	for i := range texts {
		if sender.attempts[i] != texts[i] {
			t.Fatalf("part %d sent out of order: %q != %q", i, sender.attempts[i], texts[i])
		}
	}
}

func TestBoundaryInvalidationBeforeClaimCancelsPartsWithoutRevival(t *testing.T) {
	cases := []struct {
		name    string
		mutate  func(t *testing.T, f *pipelineFixture)
		restore func(t *testing.T, f *pipelineFixture)
	}{
		{
			name: "profile-disabled",
			mutate: func(t *testing.T, f *pipelineFixture) {
				if _, err := f.db.ExecContext(context.Background(), `UPDATE profiles SET active=0 WHERE id='profile-4242'`); err != nil {
					t.Fatal(err)
				}
			},
			restore: func(t *testing.T, f *pipelineFixture) {
				if _, err := f.db.ExecContext(context.Background(), `UPDATE profiles SET active=1 WHERE id='profile-4242'`); err != nil {
					t.Fatal(err)
				}
			},
		},
		{
			name: "profile-silence",
			mutate: func(t *testing.T, f *pipelineFixture) {
				service, err := newProfileService(f.db, f.now, f.pipe.source)
				if err != nil {
					t.Fatal(err)
				}
				if _, err := service.SetSilence(context.Background(), 4242, "profile-4242", true); err != nil {
					t.Fatal(err)
				}
			},
			restore: func(t *testing.T, f *pipelineFixture) {
				service, err := newProfileService(f.db, f.now, f.pipe.source)
				if err != nil {
					t.Fatal(err)
				}
				if _, err := service.SetSilence(context.Background(), 4242, "profile-4242", false); err != nil {
					t.Fatal(err)
				}
			},
		},
		{
			name: "quiet-setting-change",
			mutate: func(t *testing.T, f *pipelineFixture) {
				service, err := newProfileService(f.db, f.now, f.pipe.source)
				if err != nil {
					t.Fatal(err)
				}
				window, err := profile.ParseQuietHours("22:00", "06:00")
				if err != nil {
					t.Fatal(err)
				}
				if _, err := service.SetQuietHours(context.Background(), 4242, &window); err != nil {
					t.Fatal(err)
				}
			},
			restore: func(t *testing.T, f *pipelineFixture) {
				service, err := newProfileService(f.db, f.now, f.pipe.source)
				if err != nil {
					t.Fatal(err)
				}
				window, err := profile.ParseQuietHours("07:25", "08:25")
				if err != nil {
					t.Fatal(err)
				}
				if _, err := service.SetQuietHours(context.Background(), 4242, &window); err != nil {
					t.Fatal(err)
				}
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f, pair := boundaryPartFixture(t)
			ctx := context.Background()
			tc.mutate(t, f)
			sender := &boundaryScriptSender{}
			outbox := mpOutbox(t, f, sender, 2, immediatePacer{})
			if _, err := outbox.ProcessOnce(ctx); err != nil {
				t.Fatal(err)
			}
			if len(sender.attempts) != 0 {
				t.Fatalf("transport called while ineligible: %v", sender.attempts)
			}
			for _, part := range pair {
				if state := mpIntentState(t, f, part.IntentID); state != "cancelled" {
					t.Fatalf("part %s state = %s, want cancelled", part.IntentID, state)
				}
			}
			tc.restore(t, f)
			if _, err := outbox.ProcessOnce(ctx); err != nil {
				t.Fatal(err)
			}
			if len(sender.attempts) != 0 {
				t.Fatalf("re-enable revived cancelled parts: %v", sender.attempts)
			}
		})
	}
}

func TestBoundaryAcceptedPartOutcomeSurvivesLaterInvalidation(t *testing.T) {
	f, pair := boundaryPartFixture(t)
	ctx := context.Background()
	sender := &boundaryScriptSender{}
	outbox := mpOutbox(t, f, sender, 1, immediatePacer{})
	if _, err := outbox.ProcessOnce(ctx); err != nil {
		t.Fatal(err)
	}
	if len(sender.attempts) != 1 || sender.attempts[0] != "boundary part 1" {
		t.Fatalf("first attempt = %v", sender.attempts)
	}
	service, err := newProfileService(f.db, f.now, f.pipe.source)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := service.SetSilence(ctx, 4242, "profile-4242", true); err != nil {
		t.Fatal(err)
	}
	if _, err := outbox.ProcessOnce(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := service.SetSilence(ctx, 4242, "profile-4242", false); err != nil {
		t.Fatal(err)
	}
	if _, err := outbox.ProcessOnce(ctx); err != nil {
		t.Fatal(err)
	}
	if len(sender.attempts) != 1 {
		t.Fatalf("accepted part replayed or cancelled part revived: %v", sender.attempts)
	}
	if state := mpIntentState(t, f, pair[0].IntentID); state != "sent" {
		t.Fatalf("accepted part state = %s, want sent", state)
	}
	if state := mpIntentState(t, f, pair[1].IntentID); state != "cancelled" {
		t.Fatalf("unaccepted part state = %s, want cancelled", state)
	}
}
