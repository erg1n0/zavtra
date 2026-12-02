package delivery

import (
	"context"
	"sync"
	"time"

	"energy-mk/internal/identity"
)

// Pacer spaces sends to respect global and per-chat Telegram limits. Wait
// blocks until the next slot for chat is available or ctx ends.
type Pacer interface {
	Wait(ctx context.Context, chat identity.ChatID) error
}

// PacerOptions configures rate limiting. A non-positive rate disables that
// dimension. Now and After are injectable for deterministic tests.
type PacerOptions struct {
	GlobalPerSecond float64
	ChatPerSecond   float64
	Now             func() time.Time
	After           func(time.Duration) <-chan time.Time
}

// RatePacer is the default Pacer. It reserves a global slot and a per-chat
// slot under one lock, so concurrent workers never exceed either limit and
// never send two messages to the same chat at once.
type RatePacer struct {
	mu         sync.Mutex
	globalGap  time.Duration
	chatGap    time.Duration
	nextGlobal time.Time
	nextChat   map[identity.ChatID]time.Time
	now        func() time.Time
	after      func(time.Duration) <-chan time.Time
}

// NewPacer returns a paced limiter. A nil clock source uses the wall clock.
func NewPacer(opts PacerOptions) *RatePacer {
	now := opts.Now
	if now == nil {
		now = time.Now
	}
	after := opts.After
	if after == nil {
		after = time.After
	}
	return &RatePacer{
		globalGap: gapFor(opts.GlobalPerSecond),
		chatGap:   gapFor(opts.ChatPerSecond),
		nextChat:  make(map[identity.ChatID]time.Time),
		now:       now,
		after:     after,
	}
}

func gapFor(perSecond float64) time.Duration {
	if perSecond <= 0 {
		return 0
	}
	return time.Duration(float64(time.Second) / perSecond)
}

// Wait reserves and waits for the next send slot for chat.
func (p *RatePacer) Wait(ctx context.Context, chat identity.ChatID) error {
	if p == nil {
		return nil
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	now := p.now()

	p.mu.Lock()
	start := now
	if p.nextGlobal.After(start) {
		start = p.nextGlobal
	}
	if next, ok := p.nextChat[chat]; ok && next.After(start) {
		start = next
	}
	if p.globalGap > 0 {
		p.nextGlobal = start.Add(p.globalGap)
	}
	if p.chatGap > 0 {
		p.nextChat[chat] = start.Add(p.chatGap)
	}
	delay := start.Sub(now)
	p.mu.Unlock()

	if delay <= 0 {
		return nil
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-p.after(delay):
		return nil
	}
}
