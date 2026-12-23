package profile

import (
	"context"
	"database/sql"
	"errors"
	"fmt"

	"energy-mk/internal/apperr"
	"energy-mk/internal/schedule/model"
	"energy-mk/internal/store"
)

// EnabledRegions lists the regions enabled for the active source.
func (s *Service) EnabledRegions(ctx context.Context) ([]RegionOption, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT id, name FROM regions WHERE enabled = 1 ORDER BY name`)
	if err != nil {
		return nil, fmt.Errorf("list enabled regions: %w", err)
	}
	defer rows.Close()
	var regions []RegionOption
	for rows.Next() {
		var region RegionOption
		if err := rows.Scan((*string)(&region.ID), &region.Name); err != nil {
			return nil, fmt.Errorf("scan enabled region: %w", err)
		}
		regions = append(regions, region)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list enabled regions: %w", err)
	}
	return regions, nil
}

func (s *Service) enabledRegion(ctx context.Context, region model.RegionID) (RegionOption, error) {
	var name string
	err := s.db.QueryRowContext(ctx, `SELECT name FROM regions WHERE id = ? AND enabled = 1`, string(region)).Scan(&name)
	if errors.Is(err, errNoRows) {
		return RegionOption{}, &apperr.ValidationError{Field: "region", Err: apperr.ErrRegionUnsupported}
	}
	if err != nil {
		return RegionOption{}, fmt.Errorf("load region %s: %w", region, err)
	}
	return RegionOption{ID: region, Name: name}, nil
}

// Operators lists the operators serving a region.
func (s *Service) Operators(ctx context.Context, region model.RegionID) ([]OperatorOption, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT id, name FROM operators WHERE region_id = ? ORDER BY name`, string(region))
	if err != nil {
		return nil, fmt.Errorf("list operators for region %s: %w", region, err)
	}
	defer rows.Close()
	var operators []OperatorOption
	for rows.Next() {
		var operator OperatorOption
		if err := rows.Scan((*string)(&operator.ID), &operator.Name); err != nil {
			return nil, fmt.Errorf("scan operator: %w", err)
		}
		operators = append(operators, operator)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list operators for region %s: %w", region, err)
	}
	return operators, nil
}

func (s *Service) operatorExists(ctx context.Context, region model.RegionID, operator model.OperatorID) (bool, error) {
	var count int
	err := s.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM operators WHERE region_id = ? AND id = ?`, string(region), string(operator)).Scan(&count)
	if err != nil {
		return false, fmt.Errorf("load operator %s/%s: %w", region, operator, err)
	}
	return count > 0, nil
}

// Queues returns current source-derived options for a region and operator.
func (s *Service) Queues(ctx context.Context, region model.RegionID, operator model.OperatorID) ([]QueueOption, error) {
	if region == "dnipro" && operator == "dnem" && (s.source == "miyinvertor" || s.source == "") {
		publication, err := store.CurrentDNEMPublication(ctx, s.db)
		if errors.Is(err, sql.ErrNoRows) {
			return nil, nil
		}
		if err != nil {
			return nil, fmt.Errorf("list dnem publication queues: %w", err)
		}
		queues := make([]QueueOption, 0, len(publication.QueueIDs))
		for _, id := range publication.QueueIDs {
			queues = append(queues, QueueOption{Key: model.QueueKey(id), Name: id})
		}
		return queues, nil
	}
	query := `
SELECT DISTINCT m.queue_key, COALESCE(q.name, '')
FROM queue_mappings m
LEFT JOIN queues q ON q.region_id = m.region_id AND q.operator_id = m.operator_id AND q.queue_key = m.queue_key
WHERE m.region_id = ? AND m.operator_id = ? AND m.verified_at IS NOT NULL`
	args := []any{string(region), string(operator)}
	if s.source != "" {
		query += ` AND m.source_id = ?`
		args = append(args, string(s.source))
	}
	query += ` ORDER BY m.queue_key`
	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("list queues for %s/%s: %w", region, operator, err)
	}
	defer rows.Close()
	var queues []QueueOption
	for rows.Next() {
		var queue QueueOption
		if err := rows.Scan((*string)(&queue.Key), &queue.Name); err != nil {
			return nil, fmt.Errorf("scan queue: %w", err)
		}
		queues = append(queues, queue)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list queues for %s/%s: %w", region, operator, err)
	}
	return queues, nil
}

// queueMapped validates that the source publishes a verified mapping for the
// exact region, operator, and queue selection.
func (s *Service) queueMapped(ctx context.Context, region model.RegionID, operator model.OperatorID, queue model.QueueKey) error {
	if region == "dnipro" && operator == "dnem" && (s.source == "miyinvertor" || s.source == "") {
		queues, err := s.Queues(ctx, region, operator)
		if err != nil {
			return err
		}
		for _, option := range queues {
			if option.Key == queue {
				return nil
			}
		}
		return &apperr.ValidationError{Field: "queue", Err: apperr.ErrUnmappedQueue}
	}
	query := `SELECT COUNT(*) FROM queue_mappings WHERE region_id = ? AND operator_id = ? AND queue_key = ? AND verified_at IS NOT NULL`
	args := []any{string(region), string(operator), string(queue)}
	if s.source != "" {
		query += ` AND source_id = ?`
		args = append(args, string(s.source))
	}
	var count int
	if err := s.db.QueryRowContext(ctx, query, args...).Scan(&count); err != nil {
		return fmt.Errorf("verify queue mapping %s/%s/%s: %w", region, operator, queue, err)
	}
	if count == 0 {
		return &apperr.ValidationError{Field: "queue", Err: apperr.ErrUnmappedQueue}
	}
	return nil
}

// ScopeAvailable reports whether a saved scope is still offered by current
// policy: an enabled region, an existing operator route and the exact mapped
// queue. It is read-only: an unavailable scope keeps the profile and its
// settings intact and never substitutes a different region, operator or queue.
func (s *Service) ScopeAvailable(ctx context.Context, region model.RegionID, operator model.OperatorID, queue model.QueueKey) (bool, error) {
	if region == "" || operator == "" || queue == "" {
		return false, nil
	}
	if _, err := s.enabledRegion(ctx, region); err != nil {
		if errors.Is(err, apperr.ErrRegionUnsupported) {
			return false, nil
		}
		return false, err
	}
	exists, err := s.operatorExists(ctx, region, operator)
	if err != nil {
		return false, err
	}
	if !exists {
		return false, nil
	}
	if err := s.queueMapped(ctx, region, operator, queue); err != nil {
		if errors.Is(err, apperr.ErrUnmappedQueue) {
			return false, nil
		}
		return false, err
	}
	return true, nil
}

// Localities returns the verified list for a region. A region without a
// verified list yields no options and no picker.
func (s *Service) Localities(ctx context.Context, region model.RegionID) ([]LocalityOption, error) {
	if s.localities == nil {
		return nil, nil
	}
	options, err := s.localities.Localities(ctx, region)
	if errors.Is(err, apperr.ErrNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("list localities for region %s: %w", region, err)
	}
	return options, nil
}

// LookupSupported reports whether the active source supports voluntary house
// lookup for the region.
func (s *Service) LookupSupported(region model.RegionID) bool {
	if s.lookup == nil || region == "" {
		return false
	}
	return s.lookup.SupportsAddressLookup(region)
}
