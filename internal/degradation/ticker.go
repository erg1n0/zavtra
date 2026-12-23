package degradation

import "time"

// NewTicker returns the default real-time ticker wrapper.
func NewTicker(d time.Duration) Ticker {
	return realTicker{ticker: time.NewTicker(d)}
}

type realTicker struct {
	ticker *time.Ticker
}

func (t realTicker) C() <-chan time.Time { return t.ticker.C }
func (t realTicker) Stop()               { t.ticker.Stop() }

type systemClock struct{}

func (systemClock) Now() time.Time { return time.Now() }
