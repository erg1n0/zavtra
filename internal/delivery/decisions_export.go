package delivery

import (
	"context"
	"database/sql"
	"log/slog"

	"energy-mk/internal/store"
)

// EmitCommittedDecisions emits records only after the changes' transaction has
// committed. The logger must route raw delivery IDs to the app redacting handler.
func EmitCommittedDecisions(ctx context.Context, log *slog.Logger, db *sql.DB, changes []store.TerminalChange, kind string, attempt int, class Class, reason string) {
	emitCommittedDecisions(ctx, log, db, changes, decisionRecord{kind: kind, attempt: attempt, class: class, reason: reason})
}
