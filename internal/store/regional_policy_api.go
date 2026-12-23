package store

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"time"
)

var ErrUnsupportedRegionalPolicy = errors.New("unsupported regional policy")
var ErrRegionalPolicyConflict = errors.New("regional policy revision conflict")
var ErrInvalidRegionalPolicy = errors.New("invalid regional policy")
var ErrLastEnabledRegion = errors.New("cannot disable last enabled region")

type RegionalOperatorEdit struct {
	OperatorID string
	Routes     []RegionalRoute
}
type RegionalPolicyEdit struct {
	RegionID         string
	ExpectedRevision int64
	Enabled          bool
	Actor            string
	Operators        []RegionalOperatorEdit
}

// ReplaceRegionalPolicy atomically validates and replaces a complete policy.
// On ErrUncertainCommit callers must reread the policy before retrying.
func ReplaceRegionalPolicy(ctx context.Context, db *sql.DB, edit RegionalPolicyEdit) (err error) {
	if edit.Actor == "" || len(edit.Actor) > 256 {
		return ErrInvalidRegionalPolicy
	}
	plan, err := buildReconcilePlan(nil)
	if err != nil {
		return err
	}
	return replaceRegionalPolicy(ctx, db, edit, plan)
}

func replaceRegionalPolicy(ctx context.Context, db *sql.DB, edit RegionalPolicyEdit, plan *reconcilePlan) (err error) {
	region, ok := plan.ByRegion[edit.RegionID]
	if !ok || !region.Supported || len(region.Operators) == 0 {
		return ErrUnsupportedRegionalPolicy
	}
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin policy update: %w", err)
	}
	defer func() { err = errors.Join(err, rollback(tx)) }()
	// Obtain the SQLite write lock before reading any state, so competing edits
	// of different regions cannot both pass the last-enabled-region check.
	if _, err = tx.ExecContext(ctx, `UPDATE regional_policy_revision SET revision=revision WHERE region_id=?`, edit.RegionID); err != nil {
		return fmt.Errorf("lock policy: %w", err)
	}
	old, err := readRegionalPolicy(ctx, tx, edit.RegionID)
	if err != nil {
		return err
	}
	if old.Revision != edit.ExpectedRevision {
		return ErrRegionalPolicyConflict
	}
	desired := make(map[string][]RegionalRoute, len(edit.Operators))
	for _, op := range edit.Operators {
		if _, exists := desired[op.OperatorID]; exists {
			return ErrInvalidRegionalPolicy
		}
		desired[op.OperatorID] = op.Routes
	}
	if len(desired) != len(region.Operators) || len(old.Operators) != len(region.Operators) {
		return ErrInvalidRegionalPolicy
	}
	changed := make(map[string]bool)
	seenOperators := make(map[string]bool, len(old.Operators))
	for _, op := range old.Operators {
		seenOperators[op.OperatorID] = true
	}
	for _, op := range region.Operators {
		routes, exists := desired[op.ID]
		if !exists || len(routes) != len(op.Schedule) {
			return ErrInvalidRegionalPolicy
		}
		if !seenOperators[op.ID] {
			return ErrRegionalPolicy
		}
		allowed := make(map[RegionalRoute]bool, len(op.Schedule))
		for _, r := range op.Schedule {
			allowed[RegionalRoute{r.Source, r.Endpoint}] = true
		}
		for _, r := range routes {
			if !allowed[r] {
				return ErrInvalidRegionalPolicy
			}
			delete(allowed, r)
		}
		for _, existing := range old.Operators {
			if existing.OperatorID == op.ID {
				if len(existing.Routes) != len(routes) {
					return ErrRegionalPolicy
				}
				for i, r := range routes {
					if existing.Routes[i] != r {
						changed[op.ID] = true
					}
				}
				break
			}
		}
	}
	if old.Enabled && !edit.Enabled {
		var count int
		if err = tx.QueryRowContext(ctx, `SELECT count(*) FROM regions WHERE enabled=1`).Scan(&count); err != nil {
			return fmt.Errorf("count enabled regions: %w", err)
		}
		if count <= 1 {
			return ErrLastEnabledRegion
		}
	}
	if old.Enabled == edit.Enabled && len(changed) == 0 {
		return nil
	}
	previous, err := policyAuditOrder(old.Operators, nil)
	if err != nil {
		return err
	}
	next, err := policyAuditOrder(old.Operators, desired)
	if err != nil {
		return err
	}
	if len(previous) > 65536 || len(next) > 65536 {
		return ErrInvalidRegionalPolicy
	}
	if _, err = tx.ExecContext(ctx, `UPDATE regions SET enabled=? WHERE id=?`, boolInt(edit.Enabled), edit.RegionID); err != nil {
		return fmt.Errorf("update region: %w", err)
	}
	if _, err = tx.ExecContext(ctx, `UPDATE regional_policy_revision SET revision=revision+1 WHERE region_id=? AND revision=?`, edit.RegionID, edit.ExpectedRevision); err != nil {
		return fmt.Errorf("advance policy revision: %w", err)
	}
	for _, op := range old.Operators {
		if changed[op.OperatorID] {
			// Keep route rows in place: the selected activation refers to them by FK.
			if _, err = tx.ExecContext(ctx, `UPDATE operator_route_order SET rank=rank+1000000 WHERE region_id=? AND operator_id=?`, edit.RegionID, op.OperatorID); err != nil {
				return fmt.Errorf("stage route order: %w", err)
			}
			for i, r := range desired[op.OperatorID] {
				if _, err = tx.ExecContext(ctx, `UPDATE operator_route_order SET rank=? WHERE region_id=? AND operator_id=? AND source_id=? AND endpoint_id=?`, i+1, edit.RegionID, op.OperatorID, r.SourceID, r.EndpointID); err != nil {
					return fmt.Errorf("update route order: %w", err)
				}
			}
		}
		if changed[op.OperatorID] || old.Enabled != edit.Enabled {
			if _, err = tx.ExecContext(ctx, `UPDATE operator_policy SET generation=generation+1 WHERE region_id=? AND operator_id=?`, edit.RegionID, op.OperatorID); err != nil {
				return fmt.Errorf("advance operator generation: %w", err)
			}
		}
	}
	var id [16]byte
	if _, err = rand.Read(id[:]); err != nil {
		return fmt.Errorf("create policy audit id: %w", err)
	}
	if _, err = tx.ExecContext(ctx, `INSERT INTO regional_policy_audit(id,actor,region_id,revision,previous_enabled,new_enabled,previous_order,new_order,created_at,outcome) VALUES(?,?,?,?,?,?,?,?,?,'success')`, hex.EncodeToString(id[:]), edit.Actor, edit.RegionID, old.Revision+1, boolInt(old.Enabled), boolInt(edit.Enabled), previous, next, time.Now().UTC().Format(time.RFC3339Nano)); err != nil {
		return fmt.Errorf("record policy audit: %w", err)
	}
	if err = tx.Commit(); err != nil {
		return errors.Join(ErrUncertainCommit, fmt.Errorf("commit policy: %w", err))
	}
	return nil
}

func policyAuditOrder(ops []OperatorRegionalPolicy, desired map[string][]RegionalRoute) (string, error) {
	type auditOperator struct {
		Operator string   `json:"operator"`
		Routes   []string `json:"routes"`
	}
	payload := make([]auditOperator, 0, len(ops))
	for _, op := range ops {
		routes := op.Routes
		if desired != nil {
			routes = desired[op.OperatorID]
		}
		a := auditOperator{Operator: op.OperatorID, Routes: make([]string, 0, len(routes))}
		for _, r := range routes {
			a.Routes = append(a.Routes, r.SourceID+":"+r.EndpointID)
		}
		payload = append(payload, a)
	}
	b, err := json.Marshal(payload)
	return string(b), err
}

type RegionalRoute struct{ SourceID, EndpointID string }
type RegionalActivation struct {
	SourceID, EndpointID string
	Epoch, Generation    int64
	ObservationID        string
	Eligible             bool
}
type OperatorRegionalPolicy struct {
	OperatorID string
	Generation int64
	Routes     []RegionalRoute
	Activation *RegionalActivation
}
type RegionalPolicy struct {
	RegionID  string
	Enabled   bool
	Revision  int64
	Operators []OperatorRegionalPolicy
}

// ReadRegionalPolicy returns one transactionally consistent policy snapshot.
func ReadRegionalPolicy(ctx context.Context, db *sql.DB, regionID string) (p RegionalPolicy, err error) {
	tx, err := db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return p, fmt.Errorf("begin policy read: %w", err)
	}
	defer func() { err = errors.Join(err, rollback(tx)) }()
	return readRegionalPolicy(ctx, tx, regionID)
}

func readRegionalPolicy(ctx context.Context, tx *sql.Tx, regionID string) (p RegionalPolicy, err error) {
	p.RegionID = regionID
	err = tx.QueryRowContext(ctx, `SELECT r.enabled,v.revision FROM regions r JOIN regional_policy_revision v ON v.region_id=r.id WHERE r.id=?`, regionID).Scan(&p.Enabled, &p.Revision)
	if errors.Is(err, sql.ErrNoRows) {
		return p, ErrUnsupportedRegionalPolicy
	}
	if err != nil {
		return p, fmt.Errorf("read policy: %w", err)
	}
	rows, err := tx.QueryContext(ctx, `SELECT p.operator_id,p.generation,o.source_id,o.endpoint_id,o.rank,a.source_id,a.endpoint_id,a.epoch,a.generation,a.observation_id,CASE WHEN c.observation_id IS NOT NULL THEN 1 ELSE 0 END FROM operator_policy p JOIN operator_route_order o ON (o.region_id,o.operator_id)=(p.region_id,p.operator_id) LEFT JOIN operator_activation a ON (a.region_id,a.operator_id)=(p.region_id,p.operator_id) LEFT JOIN current_operator_observation c ON (c.region_id,c.operator_id)=(p.region_id,p.operator_id) WHERE p.region_id=? ORDER BY p.operator_id,o.rank`, regionID)
	if err != nil {
		return p, fmt.Errorf("read operator policies: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var id, source, endpoint string
		var generation, rank int64
		var as, ae, ob sql.NullString
		var epoch, ag sql.NullInt64
		var eligible bool
		if err = rows.Scan(&id, &generation, &source, &endpoint, &rank, &as, &ae, &epoch, &ag, &ob, &eligible); err != nil {
			return p, fmt.Errorf("scan policy: %w", err)
		}
		if len(p.Operators) == 0 || p.Operators[len(p.Operators)-1].OperatorID != id {
			op := OperatorRegionalPolicy{OperatorID: id, Generation: generation}
			if as.Valid {
				op.Activation = &RegionalActivation{SourceID: as.String, EndpointID: ae.String, Epoch: epoch.Int64, Generation: ag.Int64, ObservationID: ob.String, Eligible: eligible}
			}
			p.Operators = append(p.Operators, op)
		}
		op := &p.Operators[len(p.Operators)-1]
		if rank != int64(len(op.Routes)+1) {
			return p, ErrRegionalPolicy
		}
		op.Routes = append(op.Routes, RegionalRoute{source, endpoint})
	}
	if err = rows.Err(); err != nil {
		return p, fmt.Errorf("read policy rows: %w", err)
	}
	if len(p.Operators) == 0 {
		return p, ErrRegionalPolicy
	}
	return p, nil
}
