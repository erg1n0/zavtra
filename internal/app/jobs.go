package app

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"time"

	"energy-mk/internal/announcement"
	"energy-mk/internal/apperr"
	"energy-mk/internal/delivery"
	"energy-mk/internal/logging"
	"energy-mk/internal/privacy"
	"energy-mk/internal/store"
)

const (
	// scheduledJobTick is the announcement dispatch cadence.
	scheduledJobTick = time.Minute
	// retentionInterval is the minimum spacing between retention purges.
	retentionInterval = 24 * time.Hour
	retentionBudget   = 256
	day               = 24 * time.Hour
)

// DispatchAnnouncements runs one pass over scheduled announcements. Due and
// expired announcements are resolved through the announcement service, which
// starts or resumes fan-out idempotently; a dispatching announcement is resumed
// after a restart. Expected context cancellation yields no error.
func (p *Pipeline) DispatchAnnouncements(ctx context.Context) error {
	service, err := p.announcementService()
	if err != nil {
		return err
	}
	log := p.loggerFor(ctx)
	items, err := service.List(ctx)
	if err != nil {
		if canceled(ctx) {
			return nil
		}
		logging.EmitContext(ctx, log, slog.LevelError, logging.MsgInternalStorageFault,
			logging.Component("job"),
			logging.Stage("job"),
			logging.Operation("query"),
			logging.ErrorClass(apperr.Class(err)),
		)
		return fmt.Errorf("app: list announcements: %w", err)
	}

	now := p.clock.Now().UTC()
	var failures []error
	for _, item := range items {
		if canceled(ctx) {
			return errors.Join(failures...)
		}
		if !item.State.Active() {
			continue
		}
		if item.State == announcement.StateScheduled {
			due := item.ScheduledAt != nil && !item.ScheduledAt.After(now)
			expired := item.ExpiresAt != nil && !item.ExpiresAt.After(now)
			if !due && !expired {
				continue
			}
		}
		result, err := service.Dispatch(ctx, item.ID)
		if err != nil {
			if canceled(ctx) {
				return errors.Join(failures...)
			}
			failures = append(failures, fmt.Errorf("app: dispatch announcement %s: %w", item.ID, err))
			continue
		}
		// UpdatedAt is the service's dispatch decision time, including when a
		// scheduled announcement expires before an audience is resolved.
		// A resumed dispatch has no new audience and must remain quiet.
		if (result.Recipients > 0 && result.Announcement.State == announcement.StateDispatching) ||
			(item.State == announcement.StateScheduled && result.Announcement.State == announcement.StateCompleted &&
				(result.Announcement.ExpiresAt == nil || result.Announcement.UpdatedAt.Before(*result.Announcement.ExpiresAt))) {
			logging.EmitContext(ctx, log, slog.LevelInfo, logging.MsgAnnouncementCommitted,
				logging.Component("job"), logging.Action("announcement.dispatch"), logging.Count(int64(result.Recipients)))
		}
	}
	return errors.Join(failures...)
}

// scheduledPassContext derives one trusted scope for a scheduled-jobs pass.
// A pass is a multi-step fan-out root: one internally generated job and trace
// identifier covers announcement dispatch, cleanup and retention, and nested
// work rederives its logger from this context instead of stacking stamps.
func (p *Pipeline) scheduledPassContext(ctx context.Context) context.Context {
	base := p.logger
	if base == nil {
		base = slog.New(slog.DiscardHandler)
	}
	scope := logging.Scope{JobID: "scheduled_jobs-" + logging.NewID(), TraceID: logging.NewID()}
	return logging.WithLogger(logging.WithScope(ctx, scope), scope.Logger(logging.FromContext(ctx, base)))
}

// loggerFor returns the correlated logger from ctx, falling back to the
// component logger. A nil component logger stays silent instead of defaulting
// to the global logger.
func (p *Pipeline) loggerFor(ctx context.Context) *slog.Logger {
	fallback := p.logger
	if fallback == nil {
		fallback = slog.New(slog.DiscardHandler)
	}
	return logging.FromContext(ctx, fallback)
}

// RunScheduledJobs dispatches due announcements every minute and purges
// user-linked records daily until the context ends. Cancellation is expected
// and returns nil.
func (p *Pipeline) RunScheduledJobs(ctx context.Context) error {
	ticks := p.scheduledTicks
	if ticks == nil {
		ticks = func(d time.Duration) (<-chan time.Time, func()) {
			ticker := time.NewTicker(d)
			return ticker.C, ticker.Stop
		}
	}
	tick, stop := ticks(scheduledJobTick)
	defer stop()

	var nextRetention time.Time
	for {
		passCtx := p.scheduledPassContext(ctx)
		if err := p.DispatchAnnouncements(passCtx); err != nil {
			return err
		}
		now := p.clock.Now().UTC()
		p.cleanupSourceHistory(passCtx, now)
		if nextRetention.IsZero() || !now.Before(nextRetention) {
			retentionErr := p.purgeRetention(passCtx)
			templateBacklog, templateErr := p.purgeTemplateRetention(passCtx)
			if err := errors.Join(retentionErr, templateErr); err != nil {
				return err
			}
			nextRetention = p.clock.Now().UTC().Add(retentionInterval)
			if p.retentionBacklog || templateBacklog {
				// A full pass warrants another check, not proof of remaining work.
				nextRetention = p.clock.Now().UTC().Add(scheduledJobTick)
			}
		}
		select {
		case <-ctx.Done():
			if errors.Is(ctx.Err(), context.Canceled) {
				return nil
			}
			return ctx.Err()
		case <-tick:
		}
	}
}

func (p *Pipeline) cleanupSourceHistory(ctx context.Context, now time.Time) {
	if p.db == nil {
		return
	}
	log := p.loggerFor(ctx)
	started, _ := logging.DiagnosticDetail(ctx, log, slog.LevelDebug, time.Now)
	count, err := store.CleanupSourceHistory(ctx, p.db, now)
	p.observeRetention(ctx, started, "source_history", count, nil, err)
	if err != nil {
		log.WarnContext(ctx, "source history unavailable", "component", "source_history", "operation", "cleanup")
	}
	if _, err := store.CleanupSvitloSourceHistory(ctx, p.db, now); err != nil {
		log.WarnContext(ctx, "svitlo source history unavailable", "component", "source_history", "operation", "cleanup")
	}
}

// announcementService builds the service over the pipeline's database,
// outbox fan-out, and audit table. It is stateless, so one instance per pass is
// cheap and needs no pipeline field.
func (p *Pipeline) announcementService() (*announcement.Service, error) {
	if p.fanout == nil {
		return nil, fmt.Errorf("app: announcement dispatch requires a fan-out")
	}
	service, err := announcement.New(announcement.Options{
		Clock:      p.clock,
		Repository: &announcementRepository{db: p.db, clock: p.clock},
		Directory:  &announcementDirectory{db: p.db},
		Dispatcher: &announcementDispatcher{db: p.db, fanout: p.fanout, renderer: announcement.HTMLRenderer{}},
		Audit:      &announcementAudit{db: p.db},
	})
	if err != nil {
		return nil, fmt.Errorf("app: build announcement service: %w", err)
	}
	return service, nil
}

// purgeTemplateRetention uses its own transaction and mutation budget so that
// notification cleanup cannot starve template cleanup or vice versa.
func (p *Pipeline) purgeTemplateRetention(ctx context.Context) (bool, error) {
	const batch = 64
	log := p.loggerFor(ctx)
	if p.cfg.TemplateRetentionDays == 0 {
		logging.EmitContext(ctx, log, slog.LevelInfo, logging.MsgTemplateRetentionDisabled,
			logging.Component("job"))
		return false, nil
	}
	cutoff := p.clock.Now().UTC().Add(-time.Duration(p.cfg.TemplateRetentionDays) * day).Format("2006-01-02T15:04:05.000000000Z")
	var count int64
	err := store.WithTx(ctx, p.db, func(tx *sql.Tx) error {
		result, err := tx.ExecContext(ctx, `DELETE FROM announcement_templates
WHERE id IN (SELECT id FROM announcement_templates WHERE deleted_at IS NOT NULL AND deleted_at < ? ORDER BY deleted_at,id LIMIT ?)
AND deleted_at IS NOT NULL AND deleted_at < ?`, cutoff, batch, cutoff)
		if err != nil {
			return fmt.Errorf("purge templates: %w", store.Translate(err))
		}
		count, err = result.RowsAffected()
		if err != nil {
			return fmt.Errorf("count purged templates: %w", err)
		}
		return nil
	})
	if err != nil {
		logging.EmitContext(ctx, log, slog.LevelError, logging.MsgTemplateRetentionFailed,
			logging.Component("job"), logging.ErrorClass(store.StorageClass(err)))
		return false, fmt.Errorf("app: template retention purge: %w", err)
	}
	logging.EmitContext(ctx, log, slog.LevelInfo, logging.MsgTemplateRetentionCommitted,
		logging.Component("job"), logging.Count(count))
	return count == batch, nil
}

// purgeRetention removes records outside the configured delivery and aggregate
// retention windows.
func (p *Pipeline) purgeRetention(ctx context.Context) error {
	policy, err := p.retentionPolicy(ctx)
	if err != nil {
		if canceled(ctx) {
			return nil
		}
		return err
	}
	retention, err := delivery.NewRetention(p.db, p.clock)
	if err != nil {
		return fmt.Errorf("app: build retention job: %w", err)
	}
	log := p.loggerFor(ctx)
	started, _ := logging.DiagnosticDetail(ctx, log, slog.LevelDebug, time.Now)
	report, err := retention.Purge(ctx, delivery.RetentionPolicy{
		DeliveryRetention:  policy.DeliveryRetention,
		AggregateRetention: policy.AggregateRetention,
		MinGroup:           policy.MinGroup,
	})
	remaining := retentionBudget - report.Mutations
	p.observeRetention(ctx, started, "notification", report.Mutations, nil, err)
	auxiliary := 0
	if err == nil {
		started, _ = logging.DiagnosticDetail(ctx, log, slog.LevelDebug, time.Now)
		auxiliary, err = p.purgeRetentionAuxiliary(ctx, remaining)
		p.observeRetention(ctx, started, "auxiliary", auxiliary, &remaining, err)
	}
	if err != nil {
		if canceled(ctx) {
			return nil
		}
		logging.EmitContext(ctx, log, slog.LevelError, logging.MsgRetentionPurgeFailed,
			logging.Component("job"),
			logging.Stage("purge"),
			logging.Operation("retention"),
			logging.ErrorClass(apperr.Class(err)),
		)
		return fmt.Errorf("app: retention purge: %w", err)
	}
	p.retentionBacklog = auxiliary >= remaining
	return nil
}

func (p *Pipeline) observeRetention(ctx context.Context, started time.Time, stage string, count int, remaining *int, err error) {
	if started.IsZero() {
		return
	}
	event := logging.PersistenceEvent{Operation: "retention", Stage: stage, Duration: time.Since(started)}
	switch {
	case err != nil:
		event.Outcome, event.Class = "failed", store.StorageClass(err)
	case remaining != nil && *remaining <= 0:
		// The notification phase consumed the budget; no auxiliary transaction ran.
		event.Outcome = "skipped"
	default:
		rows := int64(count)
		event.Outcome, event.AffectedRows = "committed", &rows
	}
	if err == nil && remaining != nil {
		saturated := count >= *remaining
		event.BudgetSaturated = &saturated
	}
	event.Emit(ctx, p.loggerFor(ctx), logging.MsgRetentionSummary)
}

// purgeRetentionAuxiliary shares the notification cleanup's mutation budget.
// Expired menu buttons are removed first, so cascading deletion cannot exceed
// the remaining budget even for menus with large numbers of buttons.
func (p *Pipeline) purgeRetentionAuxiliary(ctx context.Context, budget int) (int, error) {
	if budget <= 0 {
		return 0, nil
	}
	now := p.clock.Now().UTC()
	used := 0
	err := store.WithTx(ctx, p.db, func(tx *sql.Tx) error {
		steps := []struct {
			query string
			stamp string
		}{
			{`DELETE FROM transient_confirmations WHERE rowid IN (SELECT rowid FROM transient_confirmations WHERE expires_at<=? ORDER BY expires_at,rowid LIMIT ?)`, formatTime(now)},
			{`DELETE FROM aggregates WHERE rowid IN (SELECT rowid FROM aggregates WHERE expires_at IS NOT NULL AND expires_at<=? ORDER BY expires_at,rowid LIMIT ?)`, formatTime(now)},
			{`DELETE FROM telegram_menu_buttons WHERE handle IN (SELECT b.handle FROM telegram_menu_buttons b JOIN telegram_menus m ON m.token=b.menu_token WHERE m.expires_at<=? ORDER BY m.expires_at,m.token,b.handle LIMIT ?)`, store.TelegramMenuTime(now)},
			{`DELETE FROM telegram_menus WHERE token IN (SELECT m.token FROM telegram_menus m WHERE m.expires_at<=? AND NOT EXISTS (SELECT 1 FROM telegram_menu_buttons b WHERE b.menu_token=m.token) ORDER BY m.expires_at,m.token LIMIT ?)`, store.TelegramMenuTime(now)},
		}
		for _, step := range steps {
			if used == budget {
				break
			}
			result, err := tx.ExecContext(ctx, step.query, step.stamp, budget-used)
			if err != nil {
				return fmt.Errorf("purge expired auxiliary records: %w", store.Translate(err))
			}
			n, err := result.RowsAffected()
			if err != nil {
				return fmt.Errorf("count expired auxiliary records: %w", err)
			}
			used += int(n)
		}
		return nil
	})
	if err != nil {
		return 0, err
	}
	return used, nil
}

// retentionPolicy starts from the approved defaults, applies the process
// configuration, then console-saved settings overrides.
func (p *Pipeline) retentionPolicy(ctx context.Context) (privacy.RetentionPolicy, error) {
	policy := privacy.DefaultRetentionPolicy()
	if p.cfg.DeliveryRetention > 0 {
		policy.DeliveryRetention = p.cfg.DeliveryRetention
	}
	if p.cfg.AggregateRetention > 0 {
		policy.AggregateRetention = p.cfg.AggregateRetention
	}
	if p.cfg.MinAggregateGroup > 0 {
		policy.MinGroup = p.cfg.MinAggregateGroup
	}

	for _, override := range []struct {
		key   string
		apply func(int)
	}{
		{settingDeliveryDays, func(days int) { policy.DeliveryRetention = time.Duration(days) * day }},
		{settingAggregateDays, func(days int) { policy.AggregateRetention = time.Duration(days) * day }},
		{settingMinGroup, func(group int) { policy.MinGroup = group }},
	} {
		var raw string
		err := p.db.QueryRowContext(ctx, `SELECT value FROM settings WHERE key = ?`, override.key).Scan(&raw)
		if errors.Is(err, sql.ErrNoRows) {
			continue
		}
		if err != nil {
			return policy, fmt.Errorf("app: read retention setting: %w", store.Translate(err))
		}
		if value, convErr := strconv.Atoi(raw); convErr == nil {
			override.apply(value)
		} else {
			logging.EmitContext(ctx, p.loggerFor(ctx), slog.LevelWarn, logging.MsgRetentionOverrideMalformed,
				logging.Component("job"),
				logging.Stage("retention"),
				logging.Action(override.key),
				logging.Reason(retentionParseClass(convErr)),
			)
		}
	}
	return policy, nil
}

// retentionParseClass maps a stored retention value conversion failure to the
// bounded parse class recorded with the malformed-override warning.
func retentionParseClass(err error) string {
	var numErr *strconv.NumError
	if errors.As(err, &numErr) && errors.Is(numErr.Err, strconv.ErrSyntax) {
		return "unparseable"
	}
	return "parse_error"
}

// canceled reports expected shutdown cancellation.
func canceled(ctx context.Context) bool {
	return errors.Is(ctx.Err(), context.Canceled)
}
