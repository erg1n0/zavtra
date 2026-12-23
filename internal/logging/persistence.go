package logging

import (
	"context"
	"log/slog"
	"time"
)

// PersistenceLogger never falls back to the process default for an unobserved operation.
func PersistenceLogger(ctx context.Context, fallback *slog.Logger) *slog.Logger {
	if log, _ := ctx.Value(contextKey{}).(*slog.Logger); log != nil {
		return log
	}
	return fallback
}

// PersistenceEnabled isolates optional diagnostics from a broken handler.
func PersistenceEnabled(ctx context.Context, log *slog.Logger, level slog.Level) (enabled bool) {
	defer func() { _ = recover() }()
	return log != nil && log.Enabled(ctx, level)
}

// PersistenceEvent carries only fixed vocabulary and measured scalar facts. A
// nil measurement means unknown, unlike an observed zero.
type PersistenceEvent struct {
	Operation, Stage, Outcome, Class string
	Duration                         time.Duration
	Wait                             *time.Duration
	Migrations                       *MigrationCounts
	Rollback                         string
	AffectedRows                     *int64
	BudgetSaturated                  *bool
	Attempt                          int
}

type MigrationCounts struct{ Scanned, Skipped, Applied int64 }

const (
	MsgDatabaseInitialization = "database initialization"
	MsgDatabaseTransaction    = "database transaction"
	MsgDatabaseCleanup        = "database cleanup failed"
	MsgDatabaseStep           = "database step"
)

var persistenceOperations = stringSet("open", "preview", "migrate", "transaction", "migration", "profile_policy", "quiet_boundary", "retention")
var persistenceStages = stringSet("open", "ping", "configure", "ledger", "migrate", "acquire", "verify", "begin", "callback", "fence", "commit", "rollback", "retry", "backoff", "notification", "auxiliary", "source_history", "manifest", "connect", "schema", "settings")
var persistenceOutcomes = stringSet("success", "failed", "committed", "panic", "skipped", "recovered", "exhausted", "retrying")
var rollbackOutcomes = stringSet("rolled_back", "failed", "unknown")
var persistenceClasses = stringSet("internal", "canceled", "deadline_exceeded", "busy", "lease_lost", "absent", "legacy", "ledger", "schema", "incompatible", "uncertain_commit", "conflict", "read_write")

func (e PersistenceEvent) Emit(ctx context.Context, log *slog.Logger, msg string) {
	level := slog.LevelDebug
	switch msg {
	case MsgDatabaseStep:
		level = LevelTrace
	case MsgDatabaseCleanup:
		level = slog.LevelWarn
	case MsgDatabaseInitialization, MsgStoreOpenSummary, MsgDatabaseTransaction, MsgRetentionSummary:
	default:
		return
	}
	if !DiagnosticEnabled(ctx, log, level) {
		return
	}
	component := "storage"
	if msg == MsgRetentionSummary {
		component = "job"
	}
	attrs := operationalAttrs([]Field{Component(component)})
	if msg != MsgDatabaseCleanup {
		if f := Duration(e.Duration); f.ok {
			attrs = append(attrs, slog.Attr{Key: f.key, Value: f.value})
		}
	}
	for _, f := range [...]Field{
		Attempt(e.Attempt),
		tokenField(keyOperation, e.Operation, persistenceOperations),
		tokenField(keyStage, e.Stage, persistenceStages),
		tokenField(keyOutcome, e.Outcome, persistenceOutcomes),
		tokenField("rollback", e.Rollback, rollbackOutcomes),
		tokenField(keyErrorClass, e.Class, persistenceClasses),
	} {
		if f.ok {
			attrs = append(attrs, slog.Attr{Key: f.key, Value: f.value})
		}
	}
	if e.Wait != nil {
		if f := Duration(*e.Wait); f.ok {
			attrs = append(attrs, slog.Attr{Key: "wait_ms", Value: f.value})
		}
	}
	addCount := func(key string, n int64) {
		if f := Count(n); f.ok {
			attrs = append(attrs, slog.Attr{Key: key, Value: f.value})
		}
	}
	if e.BudgetSaturated != nil && msg == MsgRetentionSummary {
		attrs = append(attrs, slog.Bool(keyBudgetSaturated, *e.BudgetSaturated))
	}
	if e.AffectedRows != nil {
		addCount(keyAffectedRows, *e.AffectedRows)
	}
	if m := e.Migrations; m != nil {
		addCount("scanned", m.Scanned)
		addCount("skipped", m.Skipped)
		addCount("applied", m.Applied)
	}
	defer func() { _ = recover() }()
	log.LogAttrs(ctx, level, msg, attrs...)
}
