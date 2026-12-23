// Package degradation observes bounded process degradation signals and emits
// one allowlisted warning on episode entry, periodic aggregates and one info
// recovery. Measurement is observational and failure-isolated.
package degradation

import (
	"context"
	"errors"
	"time"
)

// Signal names one bounded degradation signal.
type Signal string

const (
	SignalCPU        Signal = "cpu"
	SignalCommand    Signal = "command"
	SignalPoolWait   Signal = "pool_wait"
	SignalTxHold     Signal = "tx_hold"
	SignalEvaluation Signal = "evaluation"
	SignalIngestion  Signal = "ingestion"
)

// Observer accepts completed operation samples. It performs only an atomic
// maximum update and never blocks on emission.
type Observer interface {
	Observe(signal Signal, elapsed time.Duration, err error)
}

// Monitor is the context-owned degradation sampler.
type Monitor interface {
	Observer() Observer
	Run(ctx context.Context)
}

// ErrCPUSignalUnsupported reports that process CPU measurement is unavailable
// on this platform or could not be read.
var ErrCPUSignalUnsupported = errors.New("degradation: cpu signal unsupported")

// CPUReader returns cumulative process CPU time (user plus system).
type CPUReader interface {
	Read() (time.Duration, error)
}

// Clock provides wall time to the sampler.
type Clock interface {
	Now() time.Time
}

// Ticker delivers sampler ticks.
type Ticker interface {
	C() <-chan time.Time
	Stop()
}

// TickerFactory creates the sampler ticker inside the sampler goroutine.
type TickerFactory func(time.Duration) Ticker

// IsShutdownCancellation reports whether err is an expected cancellation of
// the monitor's captured service lifetime. An active service context never
// classifies, so operation-local deadlines and handled failures count.
func IsShutdownCancellation(err error, serviceCtx context.Context) bool {
	if err == nil || serviceCtx == nil {
		return false
	}
	serviceErr := serviceCtx.Err()
	if serviceErr == nil {
		return false
	}
	return errors.Is(err, serviceErr)
}

type observerContextKey struct{}

// WithObserver attaches observer to ctx. A nil context or observer is returned
// unchanged.
func WithObserver(ctx context.Context, observer Observer) context.Context {
	if ctx == nil || observer == nil {
		return ctx
	}
	return context.WithValue(ctx, observerContextKey{}, observer)
}

// ObserverFrom returns the observer stored in ctx, if any.
func ObserverFrom(ctx context.Context) Observer {
	if ctx == nil {
		return nil
	}
	observer, _ := ctx.Value(observerContextKey{}).(Observer)
	return observer
}
