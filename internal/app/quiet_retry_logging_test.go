package app

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"testing"
	"testing/synctest"
	"time"

	"energy-mk/internal/logging"
	tursogo "turso.tech/database/tursogo"
)

func TestQuietRetryObservation(t *testing.T) {
	busy := fmt.Errorf("private-canary: %w", tursogo.ErrTursoBusy)
	stale := fmt.Errorf("private-canary: %w: database snapshot is stale, rollback and retry the transaction", tursogo.ErrTursoGeneric)
	unknown := errors.New("private-canary: database is locked")
	for _, tc := range []struct {
		name                      string
		first, last               error
		calls                     int
		outcome, class, stepClass string
	}{
		{"recover", busy, nil, 2, "recovered", "", "busy"},
		{"existing_stale_policy", stale, nil, 2, "recovered", "", "internal"},
		{"exhaust", busy, busy, 8, "exhausted", "busy", "busy"},
		{"cancel", busy, context.Canceled, 1, "failed", "canceled", "busy"},
		{"deadline", busy, context.DeadlineExceeded, 1, "failed", "deadline_exceeded", "busy"},
		{"different_failure", busy, unknown, 2, "failed", "internal", "busy"},
		{"no_retry", unknown, unknown, 1, "", "", ""},
	} {
		for _, format := range []string{"json", "text"} {
			for _, level := range []string{"info", "debug", "trace"} {
				t.Run(tc.name+"/"+format+"/"+level, func(t *testing.T) {
					synctest.Test(t, func(t *testing.T) {
						var buf bytes.Buffer
						log, err := logging.New(&buf, level, format)
						if err != nil {
							t.Fatal(err)
						}
						ctx := logging.WithLogger(t.Context(), log)
						if tc.name == "cancel" {
							var cancel context.CancelFunc
							ctx, cancel = context.WithCancel(ctx)
							cancel()
						} else if tc.name == "deadline" {
							var cancel context.CancelFunc
							ctx, cancel = context.WithTimeout(ctx, time.Microsecond)
							defer cancel()
						}
						calls := 0
						err = retryBoundaryTransaction(ctx, func() error {
							calls++
							if calls == 1 {
								return tc.first
							}
							return tc.last
						})
						if calls != tc.calls || !errors.Is(err, tc.last) {
							t.Fatal("replay or error changed")
						}
						if bytes.Contains(buf.Bytes(), []byte("private-canary")) {
							t.Fatal("raw error")
						}
						records := decodeLogRecords(t, buf.String(), format)
						if level == "info" || tc.outcome == "" {
							if len(records) != 0 {
								t.Fatalf("unexpected retry detail: %v", records)
							}
							return
						}
						steps := 0
						if level == "trace" {
							steps = min(tc.calls, 7)
							if tc.calls == 2 {
								steps = 1
							}
						}
						// Backoff steps precede the one terminal summary.
						if len(records) != steps+1 {
							t.Fatalf("records = %d, want %d: %v", len(records), steps+1, records)
						}
						for i := range steps {
							record := records[i]
							duration, numeric := record["duration_ms"].(float64)
							if record["level"] != "TRACE" || record["msg"] != "database step" || record["stage"] != "backoff" || record["attempt"] != float64(i+1) || record["error_class"] != tc.stepClass || !numeric || duration < 0 {
								t.Fatalf("unexpected step %d: %v", i+1, record)
							}
						}
						summary := records[len(records)-1]
						class, _ := summary["error_class"].(string)
						if summary["level"] != "DEBUG" || summary["operation"] != "quiet_boundary" || summary["stage"] != "retry" || summary["attempt"] != float64(tc.calls) || summary["outcome"] != tc.outcome || class != tc.class || summary["duration_ms"] != float64(tc.calls-1) {
							t.Fatalf("unexpected summary %v", summary)
						}
					})
				})
			}
		}
	}
}
