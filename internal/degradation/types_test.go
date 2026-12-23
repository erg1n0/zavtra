package degradation

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"
)

func TestSignalConstants(t *testing.T) {
	cases := []struct {
		got  Signal
		want string
	}{
		{SignalCPU, "cpu"},
		{SignalCommand, "command"},
		{SignalPoolWait, "pool_wait"},
		{SignalTxHold, "tx_hold"},
		{SignalEvaluation, "evaluation"},
		{SignalIngestion, "ingestion"},
	}
	for _, tc := range cases {
		if string(tc.got) != tc.want {
			t.Errorf("signal constant = %q, want %q", tc.got, tc.want)
		}
	}
}

func TestIsShutdownCancellation(t *testing.T) {
	active, cancelActive := context.WithCancel(context.Background())
	defer cancelActive()
	cancelled, cancel := context.WithCancel(context.Background())
	cancel()
	deadline, cancelDeadline := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
	defer cancelDeadline()
	<-deadline.Done()

	cases := []struct {
		name string
		err  error
		ctx  context.Context
		want bool
	}{
		{"nil error", nil, cancelled, false},
		{"active context cancelled error", context.Canceled, active, false},
		{"active context deadline error", context.DeadlineExceeded, active, false},
		{"active context wrapped cancel", fmt.Errorf("op: %w", context.Canceled), active, false},
		{"shutdown nil error", nil, cancelled, false},
		{"shutdown cancel", context.Canceled, cancelled, true},
		{"shutdown wrapped cancel", fmt.Errorf("op: %w", context.Canceled), cancelled, true},
		{"shutdown joined cancel", errors.Join(errors.New("cleanup"), context.Canceled), cancelled, true},
		{"shutdown other error", errors.New("boom"), cancelled, false},
		{"shutdown deadline", context.DeadlineExceeded, cancelled, false},
		{"expired service deadline", context.DeadlineExceeded, deadline, true},
		{"nil context", context.Canceled, nil, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := IsShutdownCancellation(tc.err, tc.ctx); got != tc.want {
				t.Errorf("IsShutdownCancellation(%v, ctx) = %v, want %v", tc.err, got, tc.want)
			}
		})
	}
}

func TestObserverContextRoundTrip(t *testing.T) {
	if got := ObserverFrom(context.Background()); got != nil {
		t.Fatalf("ObserverFrom(background) = %v, want nil", got)
	}
	if got := ObserverFrom(nil); got != nil {
		t.Fatalf("ObserverFrom(nil) = %v, want nil", got)
	}
	if got := WithObserver(nil, &recordingObserver{}); got != nil {
		t.Fatalf("WithObserver(nil, observer) = %v, want nil", got)
	}
	ctx := context.Background()
	if got := WithObserver(ctx, nil); got != ctx {
		t.Fatalf("WithObserver(ctx, nil) changed context")
	}
	if got := ObserverFrom(WithObserver(ctx, nil)); got != nil {
		t.Fatalf("ObserverFrom after nil observer = %v, want nil", got)
	}
	obs := &recordingObserver{}
	ctx = WithObserver(ctx, obs)
	if got := ObserverFrom(ctx); got != obs {
		t.Fatalf("ObserverFrom = %v, want %v", got, obs)
	}
}

type recordingObserver struct{}

func (*recordingObserver) Observe(Signal, time.Duration, error) {}
