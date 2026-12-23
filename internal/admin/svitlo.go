package admin

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"maps"
	"strconv"
	"time"

	"energy-mk/internal/schedule/model"
	"energy-mk/internal/store"
)

// FallbackGate identifies the generation currently admitted by the deployment.
type FallbackGate interface {
	CurrentReservedGeneration(ctx context.Context) (int64, bool, error)
}

// FallbackReader restricts the console to local diagnostic queries.
type FallbackReader interface {
	QueryContext(context.Context, string, ...any) (*sql.Rows, error)
}

type scopeKey struct {
	region   model.RegionID
	operator model.OperatorID
}
type reservedStatus struct {
	Operator, State, Outcome, DataTime, Checked, Failures, Gaps string
	Selected, usable                                            bool
}

func reservedScope(region model.RegionID, operator model.OperatorID) bool {
	switch region {
	case "mykolaiv":
		return operator == "mykolaivoblenergo"
	case "dnipro":
		return operator == "dnem" || operator == "tsek"
	case "odesa":
		return operator == "dtek-odesa"
	}
	return false
}

// Fence both the scope and the authorization: a replacement between gate and
// query must not expose another generation. A concurrent tombstone may show
// the prior scope's terminal state, but cannot join any health or publications.
const grantQuery = `
SELECT CASE WHEN g.state='revoked' THEN 'revoked'
            WHEN g.state='expired' OR julianday(g.expires_at)<=julianday('now') THEN 'expired'
            WHEN a.generation IS NOT NULL THEN 'active' ELSE 'off' END,
 sc.region_id,sc.operator_id,h.updated_at,h.last_success_at,h.consecutive_failures,
 coalesce(h.error_class,''),coalesce(h.stale OR h.incompatible OR h.unavailable_reason<>'' OR h.mapping_gaps<>'[]',0),
 act.observation_id IS NOT NULL, p.queue,p.date_label,p.state,p.fetched_at,p.coverage_version,p.coverage_digest,p.coverage_atoms_json
FROM svitlo_authorization_head head
JOIN svitlo_authorization_generations g ON g.generation=head.generation
JOIN svitlo_route_scopes sc ON sc.generation=CASE WHEN g.state='active' THEN head.generation ELSE head.generation-1 END
LEFT JOIN svitlo_current_authorization a ON a.generation=head.generation AND a.generation = ?
LEFT JOIN operator_policy op ON op.region_id=sc.region_id AND op.operator_id=sc.operator_id
LEFT JOIN regional_policy_revision v ON v.region_id=sc.region_id
LEFT JOIN svitlo_scope_health h ON h.grant_generation=a.generation AND h.region_id=sc.region_id AND h.operator_id=sc.operator_id AND h.endpoint_id=sc.endpoint_id AND h.operator_generation=op.generation AND h.policy_revision=v.revision
LEFT JOIN svitlo_activation act ON act.grant_generation=a.generation AND act.region_id=sc.region_id AND act.operator_id=sc.operator_id AND act.endpoint_id=sc.endpoint_id
LEFT JOIN current_schedule_selection p ON p.selection_kind='reserved_fallback' AND p.grant_generation=a.generation AND p.region_id=sc.region_id AND p.operator_id=sc.operator_id AND p.endpoint_id=sc.endpoint_id
WHERE sc.generation = ?`

type evidence struct {
	reservedStatus
	success            time.Time
	seen               map[[2]string]bool
	invalid, activated bool
}

func safeOutcome(class string) string {
	switch class {
	case "":
		return ""
	case "transport", "read", "status", "parse", "validation", "lease", "cancelled", "storage", "capacity", "source_unavailable", "payload_incompatible", "deadline_exceeded", "source", "internal":
		return class
	default:
		return "невідомо"
	}
}

func (s *Server) diagnosticHealth(ctx context.Context) (HealthSnapshot, error) {
	snapshot, err := s.health.Health(ctx)
	if err != nil || s.fallbackDB == nil || s.fallbackGate == nil {
		return snapshot, err
	}
	generation, active, err := s.fallbackGate.CurrentReservedGeneration(ctx)
	if err != nil {
		s.logger.Warn("reserved diagnostics unavailable", "component", "admin", "stage", "authorization")
		return snapshot, nil
	}
	if !active || generation <= 0 {
		return snapshot, nil
	}
	rows, err := s.fallbackDB.QueryContext(ctx, grantQuery, generation, generation)
	if err != nil {
		return HealthSnapshot{}, err
	}
	now := s.clock.Now().In(kyivLocation)
	today, tomorrow := now.Format(time.DateOnly), now.AddDate(0, 0, 1).Format(time.DateOnly)
	records := make(map[scopeKey]*evidence)
	for rows.Next() {
		var state, class string
		var key scopeKey
		var checked, success, queue, date, publication, fetched, digest, atoms sql.NullString
		var failures, version sql.NullInt64
		var invalid, activated bool
		if err := rows.Scan(&state, &key.region, &key.operator, &checked, &success, &failures, &class, &invalid, &activated, &queue, &date, &publication, &fetched, &version, &digest, &atoms); err != nil {
			return HealthSnapshot{}, errors.Join(err, rows.Close())
		}
		e := records[key]
		if e == nil {
			e = &evidence{activated: activated, invalid: invalid || class != "" || failures.Int64 > 0}
			records[key] = e
			switch state {
			case "revoked":
				e.State = "Дозвіл відкликано"
			case "expired":
				e.State = "Строк дозволу минув"
			case "active":
				e.State = "Дозволено, не вибрано"
			}
			e.Outcome = safeOutcome(class)
			if checked.Valid {
				t, _ := time.Parse(time.RFC3339Nano, checked.String)
				e.Checked = formatDateTime(t)
			}
			if failures.Valid && failures.Int64 > 0 {
				e.Failures = strconv.FormatInt(failures.Int64, 10)
			}
			e.success, _ = time.Parse(time.RFC3339Nano, success.String)
		}
		if !queue.Valid {
			continue
		}
		e.Selected = true
		if date.String != today && date.String != tomorrow {
			continue
		}
		if e.seen == nil {
			e.seen = make(map[[2]string]bool)
		}
		t, parseErr := time.Parse(time.RFC3339Nano, fetched.String)
		if parseErr != nil || t.After(now) || now.Sub(t) >= 30*time.Minute {
			e.invalid = true
			e.Outcome = "застарілі або відсутні дані"
		} else if e.success.IsZero() || t.Before(e.success) {
			e.success = t
		}
		coverage, err := store.ParseSvitloCoverage(int(version.Int64), digest.String, atoms.String)
		known := err == nil && publication.String == "scheduled"
		for _, atom := range coverage.Atoms {
			if atom.Kind == store.SvitloKindUnknown {
				known = false
				break
			}
		}
		if !known {
			e.invalid = true
		}
		e.seen[[2]string{queue.String, date.String}] = known
	}
	if err := errors.Join(rows.Err(), rows.Close()); err != nil {
		return HealthSnapshot{}, err
	}
	if len(records) == 0 {
		return snapshot, nil
	}
	snapshot.reserved = make(map[scopeKey]reservedStatus, len(records))
	snapshot.ActiveByOperator = maps.Clone(snapshot.ActiveByOperator)
	if snapshot.ActiveByOperator == nil {
		snapshot.ActiveByOperator = make(map[model.RegionID]map[model.OperatorID]model.SourceID)
	}
	for _, region := range snapshot.Regions {
		var selected map[model.OperatorID]model.SourceID
		for _, op := range region.Operators {
			key := scopeKey{region.ID, op.ID}
			e := records[key]
			if e == nil {
				continue
			}
			if !e.success.IsZero() && !e.success.After(now) {
				e.DataTime = formatDateTime(e.success) + " (" + formatAge(now, e.success) + ")"
			}
			if e.Selected && region.EnabledKnown && region.Enabled {
				if selected == nil {
					selected = make(map[model.OperatorID]model.SourceID)
					maps.Copy(selected, snapshot.ActiveByOperator[region.ID])
					snapshot.ActiveByOperator[region.ID] = selected
				}
				selected[op.ID] = "svitlo"
				missing := 0
				for _, q := range op.Queues {
					for _, d := range []string{today, tomorrow} {
						if !e.seen[[2]string{q, d}] {
							missing++
						}
					}
				}
				e.Gaps = fmt.Sprintf("Відсутні або невідомі пари черга/дата: %d", missing)
				if len(op.Queues) == 0 {
					e.Gaps = "невідомо"
				}
				e.usable = !e.invalid && missing == 0 && len(op.Queues) > 0 && !e.success.IsZero() && !e.success.After(now) && now.Sub(e.success) < 30*time.Minute
				if e.usable {
					e.State = "Активний дозволений резерв"
					e.Outcome = "підтверджено"
				} else {
					e.State = "Непридатні дані"
				}
			} else if e.invalid || (e.activated && snapshot.ActiveByOperator[region.ID][op.ID] == "") {
				e.State = "Непридатні дані"
				e.Gaps = "відсутні або невідомі дані"
			}
			snapshot.reserved[key] = e.reservedStatus
		}
	}
	return snapshot, nil
}
