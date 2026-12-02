package app

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strconv"
	"time"

	"energy-mk/internal/announcement"
	"energy-mk/internal/privacy"
	"energy-mk/internal/store"
)

const (
	// scheduledJobTick is the announcement dispatch cadence.
	scheduledJobTick = time.Minute
	// retentionInterval is the minimum spacing between retention purges.
	retentionInterval = 24 * time.Hour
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
	items, err := service.List(ctx)
	if err != nil {
		if canceled(ctx) {
			return nil
		}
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
		if _, err := service.Dispatch(ctx, item.ID); err != nil {
			if canceled(ctx) {
				return errors.Join(failures...)
			}
			failures = append(failures, fmt.Errorf("app: dispatch announcement %s: %w", item.ID, err))
		}
	}
	return errors.Join(failures...)
}

// RunScheduledJobs dispatches due announcements every minute and purges
// user-linked records daily until the context ends. Cancellation is expected
// and returns nil.
func (p *Pipeline) RunScheduledJobs(ctx context.Context) error {
	ticker := time.NewTicker(scheduledJobTick)
	defer ticker.Stop()

	var nextRetention time.Time
	for {
		if err := p.DispatchAnnouncements(ctx); err != nil {
			return err
		}
		now := p.clock.Now().UTC()
		if nextRetention.IsZero() || !now.Before(nextRetention) {
			if err := p.purgeRetention(ctx); err != nil {
				return err
			}
			nextRetention = p.clock.Now().UTC().Add(retentionInterval)
		}
		select {
		case <-ctx.Done():
			if errors.Is(ctx.Err(), context.Canceled) {
				return nil
			}
			return ctx.Err()
		case <-ticker.C:
		}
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
	retention, err := privacy.NewRetention(p.db, p.clock)
	if err != nil {
		return fmt.Errorf("app: build retention job: %w", err)
	}
	if _, err := retention.Purge(ctx, policy); err != nil {
		if canceled(ctx) {
			return nil
		}
		return fmt.Errorf("app: retention purge: %w", err)
	}
	return nil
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
		}
	}
	return policy, nil
}

// canceled reports expected shutdown cancellation.
func canceled(ctx context.Context) bool {
	return errors.Is(ctx.Err(), context.Canceled)
}
