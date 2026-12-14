package logging

import (
	"context"
	"database/sql"
	"errors"
	"log/slog"
	"time"
)

// TransactionObservation belongs to one transaction owner. Never pass it to
// borrowed callbacks or write to the handler before the owner's cleanup.
type TransactionObservation struct {
	PersistenceEvent
	log      *slog.Logger
	start    time.Time
	primary  error
	cleanup  error
	classify func(error) string
}

func ObserveTransaction(ctx context.Context, fallback *slog.Logger, operation, stage string, classify func(error) string) TransactionObservation {
	log := PersistenceLogger(ctx, fallback)
	o := TransactionObservation{log: log, classify: classify, PersistenceEvent: PersistenceEvent{Operation: operation, Stage: stage}}
	if DiagnosticEnabled(ctx, log, slog.LevelDebug) {
		o.start = time.Now()
	}
	return o
}

func (o *TransactionObservation) Acquired() {
	if !o.start.IsZero() {
		wait := time.Since(o.start)
		o.Wait = &wait
	}
}

// Primary snapshots the outcome before a cleanup error can join the return.
// A callback unwinding without either a result or an error did not succeed.
func (o *TransactionObservation) Primary(err error) {
	if o.Outcome != "" {
		return
	}
	o.primary = err
	if err == nil {
		o.Outcome = "panic"
	} else {
		o.Outcome = "failed"
	}
}

func (o *TransactionObservation) RecordRollback(err error) {
	if o.Outcome == "committed" || o.Rollback != "" {
		return
	}
	switch {
	case err == nil:
		o.Rollback = "rolled_back"
	case errors.Is(err, sql.ErrTxDone):
		o.Rollback = "unknown"
	default:
		o.Rollback = "failed"
		o.cleanup = err
	}
}

func (o *TransactionObservation) Finish(ctx context.Context, result *error) {
	if !o.start.IsZero() {
		o.Duration = time.Since(o.start)
		// A skipped migration only read the ledger. Other owners have no aggregate
		// row count, even when individual statements happened to succeed.
		if o.Operation == "migration" && o.Outcome == "skipped" {
			o.AffectedRows = new(int64)
		}
		o.Primary(*result)
		if o.primary != nil {
			o.Class = o.classify(o.primary)
		}
		if o.Wait != nil && DiagnosticEnabled(ctx, o.log, LevelTrace) {
			step := PersistenceEvent{Operation: o.Operation, Stage: "acquire", Outcome: "success", Wait: o.Wait, Duration: *o.Wait}
			if o.Stage == "acquire" {
				step.Outcome, step.Class = o.Outcome, o.Class
			}
			step.Emit(ctx, o.log, MsgDatabaseStep)
		}
		o.Emit(ctx, o.log, MsgDatabaseTransaction)
	}
	if o.cleanup != nil && DiagnosticEnabled(ctx, o.log, slog.LevelWarn) {
		PersistenceEvent{Operation: o.Operation, Stage: "rollback", Outcome: "failed", Class: o.classify(o.cleanup)}.Emit(ctx, o.log, MsgDatabaseCleanup)
	}
}
