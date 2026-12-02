package app

import (
	"context"
	"sync"
	"testing"
	"time"

	"energy-mk/internal/delivery"
	"energy-mk/internal/identity"
)

func TestIndividualQuietSuppressionAtClaimAndAfterPacing(t *testing.T) {
	for _, paced := range []bool{false, true} {
		name := "quiet at claim"
		if paced {
			name = "quiet starts during pacing"
		}
		t.Run(name, func(t *testing.T) {
			f := newDeliveryIsolationFixture(t)
			f.member(1, 101)
			f.profile("p-home", 1, "home", 1, 0)
			f.exec(`UPDATE profiles SET dnd_start='12:00',dnd_end='13:00' WHERE id='p-home'`)
			if paced {
				f.clock.Set(f.clock.Now().Add(-time.Minute))
			}
			f.enqueue("quiet-start", "p-home", "start", "individual", delivery.QuietSuppress, false)
			var before string
			if err := f.db.QueryRowContext(context.Background(), `SELECT not_before FROM intents WHERE dedup_key='quiet-start'`).Scan(&before); err != nil {
				t.Fatal(err)
			}
			if paced {
				f.withPacer(&profileStatePacer{mutate: func(context.Context) { f.clock.Set(f.clock.Now().Add(time.Minute)) }})
			}
			f.process()
			if state := f.deliveryState("quiet-start"); state != "skipped" {
				t.Fatalf("delivery state = %s, want skipped", state)
			}
			if sent := f.sender.sent(); len(sent) != 0 {
				t.Fatalf("sent = %v, want none", sent)
			}
			var after string
			if err := f.db.QueryRowContext(context.Background(), `SELECT not_before FROM intents WHERE dedup_key='quiet-start'`).Scan(&after); err != nil {
				t.Fatal(err)
			}
			if after != before {
				t.Fatalf("not_before changed from %s to %s", before, after)
			}
		})
	}
}

// profileStatePacer applies one profile-state change at the moment the outbox
// parks an intent in pacing. The change therefore lands after dispatch's
// initial gate but before the post-pacing eligibility recheck, which is the
// window a real profile-menu toggle can hit.
type profileStatePacer struct {
	once   sync.Once
	mutate func(context.Context)
}

func (p *profileStatePacer) Wait(ctx context.Context, _ identity.ChatID) error {
	p.once.Do(func() { p.mutate(ctx) })
	return nil
}

func (f *deliveryIsolationFixture) withPacer(pacer delivery.Pacer) {
	f.t.Helper()
	outbox, err := delivery.NewOutbox(f.db, delivery.Options{
		Clock:      f.clock,
		Sender:     f.sender,
		Recipients: &deliveryRecipients{db: f.db, clock: f.clock},
		Pacer:      pacer,
	})
	if err != nil {
		f.t.Fatalf("new paced outbox: %v", err)
	}
	f.outbox = outbox
}

func (f *deliveryIsolationFixture) inFlightProfile() string {
	f.t.Helper()
	var profileID string
	err := f.db.QueryRowContext(context.Background(), `
SELECT i.profile_id FROM deliveries d JOIN intents i ON i.id = d.intent_id
WHERE d.state = 'in_flight'`).Scan(&profileID)
	if err != nil {
		f.t.Fatalf("read in-flight profile: %v", err)
	}
	return profileID
}

func (f *deliveryIsolationFixture) pendingDeliveries() int {
	f.t.Helper()
	var count int
	if err := f.db.QueryRowContext(context.Background(),
		`SELECT COUNT(*) FROM deliveries WHERE state = 'pending'`).Scan(&count); err != nil {
		f.t.Fatalf("count pending deliveries: %v", err)
	}
	return count
}

func (f *deliveryIsolationFixture) silenceProfile(id string) {
	f.t.Helper()
	f.exec(`UPDATE profiles SET notifications_enabled = 0, updated_at = ? WHERE id = ?`, isolationStamp, id)
}

// TestPacedRecheckGatesOwningProfileOnly drives the real recheck seam with a
// database-backed recipient adapter and two active profiles. The owning
// profile's intent is parked in the pacer while its profile state, or the
// sibling profile's state, flips. The post-pacing recheck must decide from the
// owning profile's fresh state only: silencing the owning profile must skip
// its message even though the sibling stays enabled, and silencing the sibling
// must not suppress the owning profile's message.
func TestPacedRecheckGatesOwningProfileOnly(t *testing.T) {
	keys := map[string]string{"p-home": "start|home", "p-work": "start|work"}
	texts := map[string]string{"p-home": "home message", "p-work": "work message"}

	cases := []struct {
		name       string
		target     string
		wantStates map[string]string
		wantSent   string
	}{
		{
			name:       "owning profile silenced while its intent is paced",
			target:     "owning",
			wantStates: map[string]string{"owning": "skipped", "sibling": "sent"},
			wantSent:   "sibling",
		},
		{
			name:       "sibling profile silenced while the owning intent is paced",
			target:     "sibling",
			wantStates: map[string]string{"owning": "sent", "sibling": "skipped"},
			wantSent:   "owning",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := newDeliveryIsolationFixture(t)
			f.member(1, 101)
			f.profile("p-home", 1, "home", 1, 0)
			f.profile("p-work", 1, "work", 1, 0)
			f.enqueue(keys["p-home"], "p-home", "start", texts["p-home"], delivery.QuietSuppress, false)
			f.enqueue(keys["p-work"], "p-work", "start", texts["p-work"], delivery.QuietSuppress, false)

			var owning, sibling string
			pacer := &profileStatePacer{mutate: func(context.Context) {
				owning = f.inFlightProfile()
				if owning == "p-home" {
					sibling = "p-work"
				} else {
					sibling = "p-home"
				}
				// The owning intent passed its initial gate and is parked in
				// pacing; the sibling delivery is still ungated.
				if pending := f.pendingDeliveries(); pending != 1 {
					t.Fatalf("pending deliveries while paced = %d, want the sibling still ungated", pending)
				}
				target := owning
				if tc.target == "sibling" {
					target = sibling
				}
				f.silenceProfile(target)
			}}
			f.withPacer(pacer)
			f.process()

			roles := map[string]string{"owning": owning, "sibling": sibling}
			for role, profile := range roles {
				if got, want := f.deliveryState(keys[profile]), tc.wantStates[role]; got != want {
					t.Fatalf("%s profile %s delivery = %q, want %q", role, profile, got, want)
				}
			}
			wantText := texts[roles[tc.wantSent]]
			if got := f.sender.sent(); len(got) != 1 || got[0] != wantText {
				t.Fatalf("sent = %v, want only the %s profile message %q", got, tc.wantSent, wantText)
			}
		})
	}
}
