package delivery_test

import (
	"context"
	"sync"
	"testing"
	"time"

	"energy-mk/internal/delivery"
	"energy-mk/internal/identity"
)

type manualTime struct {
	mu sync.Mutex
	at time.Time
}

func (m *manualTime) now() time.Time {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.at
}

func (m *manualTime) after(d time.Duration) <-chan time.Time {
	m.mu.Lock()
	m.at = m.at.Add(d)
	at := m.at
	m.mu.Unlock()
	ch := make(chan time.Time, 1)
	ch <- at
	return ch
}

func TestPacerEnforcesPerChatSpacing(t *testing.T) {
	clock := &manualTime{at: time.Date(2026, 11, 17, 12, 0, 0, 0, time.UTC)}
	pacer := delivery.NewPacer(delivery.PacerOptions{
		GlobalPerSecond: 1000,
		ChatPerSecond:   2,
		Now:             clock.now,
		After:           clock.after,
	})

	var sent []time.Time
	for range 5 {
		if err := pacer.Wait(context.Background(), 42); err != nil {
			t.Fatalf("wait: %v", err)
		}
		sent = append(sent, clock.now())
	}
	for index := 1; index < len(sent); index++ {
		if gap := sent[index].Sub(sent[index-1]); gap != 500*time.Millisecond {
			t.Fatalf("gap %d = %s, want 500ms", index, gap)
		}
	}
}

func TestPacerEnforcesGlobalSpacingAcrossChats(t *testing.T) {
	clock := &manualTime{at: time.Date(2026, 11, 17, 12, 0, 0, 0, time.UTC)}
	pacer := delivery.NewPacer(delivery.PacerOptions{
		GlobalPerSecond: 5,
		ChatPerSecond:   1000,
		Now:             clock.now,
		After:           clock.after,
	})

	chats := []identity.ChatID{1, 2, 3, 4, 5}
	var sent []time.Time
	for _, chat := range chats {
		if err := pacer.Wait(context.Background(), chat); err != nil {
			t.Fatalf("wait: %v", err)
		}
		sent = append(sent, clock.now())
	}
	for index := 1; index < len(sent); index++ {
		if gap := sent[index].Sub(sent[index-1]); gap != 200*time.Millisecond {
			t.Fatalf("gap %d = %s, want 200ms", index, gap)
		}
	}
}

func TestPacerAppliesTheTighterLimit(t *testing.T) {
	clock := &manualTime{at: time.Date(2026, 11, 17, 12, 0, 0, 0, time.UTC)}
	pacer := delivery.NewPacer(delivery.PacerOptions{
		GlobalPerSecond: 4,
		ChatPerSecond:   1,
		Now:             clock.now,
		After:           clock.after,
	})

	base := clock.now()
	for _, chat := range []identity.ChatID{1, 2, 3} {
		if err := pacer.Wait(context.Background(), chat); err != nil {
			t.Fatalf("wait chat %d: %v", chat, err)
		}
	}
	// The global budget spaces the first three sends at 250ms.
	if advanced := clock.now().Sub(base); advanced != 500*time.Millisecond {
		t.Fatalf("three sends advanced %s, want 500ms", advanced)
	}
	// The second message to chat 1 must wait for its 1/s chat slot even though
	// the global slot is free earlier.
	before := clock.now()
	if err := pacer.Wait(context.Background(), 1); err != nil {
		t.Fatalf("wait chat 1 again: %v", err)
	}
	if waited := clock.now().Sub(before); waited != 500*time.Millisecond {
		t.Fatalf("second chat-1 send waited %s, want 500ms", waited)
	}
}

func TestPacerHonoursCancellation(t *testing.T) {
	pacer := delivery.NewPacer(delivery.PacerOptions{
		GlobalPerSecond: 1,
		ChatPerSecond:   1,
		Now:             time.Now,
		After:           func(time.Duration) <-chan time.Time { return make(chan time.Time) },
	})
	if err := pacer.Wait(context.Background(), 1); err != nil {
		t.Fatalf("first wait: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := pacer.Wait(ctx, 1); err == nil {
		t.Fatal("wait did not report cancellation")
	}
}

func TestPacerUnlimitedRateNeverWaits(t *testing.T) {
	clock := &manualTime{at: time.Date(2026, 11, 17, 12, 0, 0, 0, time.UTC)}
	pacer := delivery.NewPacer(delivery.PacerOptions{Now: clock.now, After: clock.after})
	for range 100 {
		if err := pacer.Wait(context.Background(), 1); err != nil {
			t.Fatalf("wait: %v", err)
		}
	}
	if advanced := clock.now().Sub(time.Date(2026, 11, 17, 12, 0, 0, 0, time.UTC)); advanced != 0 {
		t.Fatalf("unlimited pacing advanced time by %s", advanced)
	}
}
