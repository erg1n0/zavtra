package load_test

import (
	"context"
	"testing"
	"time"

	"energy-mk/internal/config"
	"energy-mk/internal/testutil"
)

// TestPacingLoadSmokeAtTwoRegionScale exercises the private-trial scale: two
// enabled regions carrying three operators and a representative announcement
// audience. It asserts the polling cycle shape and that outbound sends respect
// the configured pacing limits without ever overlapping on one chat.
func TestPacingLoadSmokeAtTwoRegionScale(t *testing.T) {
	ctx := context.Background()
	pages := map[string][]byte{
		"mykolaiv": trialPage(t),
		"dnipro":   dniproPage(t),
		// A declared but disabled region has a servable page installed so an
		// accidental poll would be observable instead of failing loudly.
		"lviv": trialPage(t),
	}

	const (
		globalPerSecond = 20
		chatPerSecond   = 20
	)
	h := newHarness(t, pages, func(cfg *config.Config) {
		cfg.GlobalSendPerSec = globalPerSecond
		cfg.ChatSendPerSec = chatPerSecond
	})

	// One polling cycle fetches every enabled region exactly once, never a
	// disabled region, and never a second time for an extra operator or queue.
	for cycle := 1; cycle <= 3; cycle++ {
		if err := h.pipe.PollRound(ctx); err != nil {
			t.Fatalf("poll round %d: %v", cycle, err)
		}
		hits := h.rec.ranokHits()
		if len(hits) != cycle*2 {
			t.Fatalf("after poll round %d: source requests = %d, want %d", cycle, len(hits), cycle*2)
		}
		perCycle := make(map[string]int, 2)
		for _, hit := range hits[(cycle-1)*2:] {
			perCycle[hit.region]++
		}
		for _, region := range []string{"mykolaiv", "dnipro"} {
			if perCycle[region] != 1 {
				t.Fatalf("after poll round %d: requests for %s = %d, want 1 (per-region counts: %v)",
					cycle, region, perCycle[region], perCycle)
			}
		}
		for region, count := range perCycle {
			if region != "mykolaiv" && region != "dnipro" {
				t.Fatalf("after poll round %d: disabled region %q was polled %d times", cycle, region, count)
			}
		}
	}
	if sends := h.rec.sendRecords(); len(sends) != 0 {
		t.Fatalf("polling produced %d telegram sends, want none", len(sends))
	}

	// A representative announcement audience: eight users per trial operator.
	members := h.seedAudience(t, 8)
	if len(members) != 24 {
		t.Fatalf("seeded audience = %d, want 24", len(members))
	}
	h.seedAnnouncement(t, "ann-load-1", "Планове повідомлення: перевірте графік на завтра.", false)
	h.seedAnnouncement(t, "ann-load-2", "Аварійне відключення: перевірте графік зараз.", true)

	if err := h.pipe.DispatchAnnouncements(ctx); err != nil {
		t.Fatalf("dispatch announcements: %v", err)
	}
	wantIntents := len(members) * 2
	if got := testutil.CountKind(t, h.db, "announcement", "pending"); got != wantIntents {
		t.Fatalf("pending announcement intents = %d, want %d", got, wantIntents)
	}

	if err := h.pipe.Deliver(ctx); err != nil {
		t.Fatalf("deliver announcement fan-out: %v", err)
	}

	sends := h.rec.sendRecords()
	if len(sends) != wantIntents {
		t.Fatalf("telegram sends = %d, want %d", len(sends), wantIntents)
	}
	if highest := h.rec.maxConcurrentPerChat(); highest > 1 {
		t.Fatalf("maximum simultaneous sends for one chat = %d, want at most 1", highest)
	}

	// Per-chat pacing: the two announcements to one chat must be spaced by the
	// configured chat limit. Allow a small tolerance for timer granularity.
	chatGap := time.Second / chatPerSecond
	tolerance := chatGap * 8 / 10
	perChat := make(map[int64][]time.Time, len(members))
	for _, send := range sends {
		perChat[send.chat] = append(perChat[send.chat], send.at)
	}
	for chat, times := range perChat {
		if len(times) != 2 {
			t.Fatalf("chat %d received %d messages, want 2", chat, len(times))
		}
		if gap := times[1].Sub(times[0]); gap < tolerance {
			t.Fatalf("chat %d messages %s apart, want at least %s (configured %d/s)",
				chat, gap, tolerance, chatPerSecond)
		}
	}

	// Global pacing: consecutive sends must be spaced by the configured global
	// limit, and no one-second window may exceed that limit.
	times := make([]time.Time, len(sends))
	for index, send := range sends {
		times[index] = send.at
	}
	globalGap := time.Second / globalPerSecond
	globalTolerance := globalGap * 8 / 10
	for index := 1; index < len(times); index++ {
		if gap := times[index].Sub(times[index-1]); gap < globalTolerance {
			t.Fatalf("sends %d and %d are %s apart, want at least %s (configured %d/s)",
				index-1, index, gap, globalTolerance, globalPerSecond)
		}
	}
	if peak := peakInWindow(times, time.Second); peak > globalPerSecond {
		t.Fatalf("peak sends in a one-second window = %d, want at most %d", peak, globalPerSecond)
	}
}

// peakInWindow returns the largest number of timestamps inside any half-open
// window of the given width. The input must be sorted ascending.
func peakInWindow(times []time.Time, width time.Duration) int {
	peak := 0
	for start := range times {
		count := 0
		for end := start; end < len(times) && times[end].Sub(times[start]) < width; end++ {
			count++
		}
		if count > peak {
			peak = count
		}
	}
	return peak
}
