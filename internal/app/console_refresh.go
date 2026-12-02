package app

import (
	"context"
	"database/sql"
	"errors"

	"energy-mk/internal/admin"
	"energy-mk/internal/apperr"
	"energy-mk/internal/schedule/model"
	"energy-mk/internal/store"
)

// refreshRunner is the pipeline entry point the console adapter calls. The
// pipeline owns the lease, coalescing, and cadence rules; the adapter only
// translates the administrator-visible scope and outcome.
type refreshRunner interface {
	Refresh(ctx context.Context, scope RefreshScope) error
}

// pipelineRefresh adapts the pipeline's typed refresh errors to the console's
// accepted/conflict outcomes. The console reports success as accepted; a lease
// held elsewhere is a conflict, and any other failure stays an error.
type pipelineRefresh struct{ runner refreshRunner }

func (p *pipelineRefresh) Refresh(ctx context.Context, scope string) (admin.RefreshOutcome, error) {
	target := RefreshScope{}
	if scope != "" && scope != "all" {
		target.Region = model.RegionID(scope)
	}
	err := p.runner.Refresh(ctx, target)
	switch {
	case err == nil:
		return admin.RefreshAccepted, nil
	case errors.Is(err, apperr.ErrRefreshConflict), errors.Is(err, apperr.ErrConflict):
		return admin.RefreshConflict, nil
	default:
		return "", err
	}
}

// consoleRefreshAudit appends the privileged-refresh audit event. It records
// only the actor, scope-derived action, and outcome; no session or CSRF token
// reaches the row.
type consoleRefreshAudit struct{ db *sql.DB }

func (a *consoleRefreshAudit) AppendRefresh(ctx context.Context, entry admin.RefreshAuditEntry) error {
	return store.WithTx(ctx, a.db, func(tx *sql.Tx) error {
		return store.Append(ctx, tx, entry.Actor, entry.Action(), string(entry.Outcome), "")
	})
}
