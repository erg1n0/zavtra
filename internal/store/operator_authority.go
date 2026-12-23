package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"energy-mk/internal/apperr"
)

var ErrOperatorGeneration = errors.New("operator policy generation changed")
var ErrRegionDisabled = errors.New("region disabled")
var ErrOperatorRoute = errors.New("operator route not approved or role mismatch")
var ErrInvalidOperatorObservation = errors.New("invalid operator observation")
var ErrPublicationVersion = errors.New("staged publication version changed")

// OperatorAuthority is a consistent operator-scoped policy and current observation.
type OperatorAuthority struct {
	RegionID, OperatorID string
	Enabled              bool
	Revision, Generation int64
	Routes               []RegionalRoute
	Activation           *RegionalActivation
	Observation          *OperatorObservation
}
type OperatorObservation struct {
	ID              string
	ObservedAt      string
	PublicationSeqs []int64
	Publications    []OperatorPublication
}

// OperatorPublication is the publication state captured by the fenced observation.
// JournalSeq identifies history only; schedule resolution must use these fields.
type OperatorPublication struct {
	JournalSeq                                        int64
	Source, Region, Operator, Queue, DateLabel, State string
	Stale                                             bool
	IntervalsJSON, Digest, FetchedAt                  string
	PublishedAt                                       sql.NullString
	LastSeenAt, CreatedAt, UnavailableReason          string
}

// ReadOperatorAuthority never substitutes regional or historical authority.
func ReadOperatorAuthority(ctx context.Context, db *sql.DB, region, operator string) (result OperatorAuthority, err error) {
	tx, err := db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return OperatorAuthority{}, fmt.Errorf("begin operator authority read: %w", err)
	}
	defer func() {
		err = errors.Join(err, rollback(tx))
		if err != nil {
			result = OperatorAuthority{}
		}
	}()
	return readOperatorAuthority(ctx, tx, region, operator)
}
func readOperatorAuthority(ctx context.Context, tx *sql.Tx, region, operator string) (a OperatorAuthority, err error) {
	a.RegionID, a.OperatorID = region, operator
	err = tx.QueryRowContext(ctx, `SELECT r.enabled,v.revision,p.generation FROM regions r JOIN regional_policy_revision v ON v.region_id=r.id JOIN operator_policy p ON p.region_id=r.id WHERE r.id=? AND p.operator_id=?`, region, operator).Scan(&a.Enabled, &a.Revision, &a.Generation)
	if errors.Is(err, sql.ErrNoRows) {
		return a, ErrUnsupportedRegionalPolicy
	}
	if err != nil {
		return a, fmt.Errorf("read operator authority: %w", err)
	}
	rows, err := tx.QueryContext(ctx, `SELECT source_id,endpoint_id,rank FROM operator_route_order WHERE region_id=? AND operator_id=? ORDER BY rank`, region, operator)
	if err != nil {
		return a, fmt.Errorf("read operator routes: %w", err)
	}
	for rows.Next() {
		var r RegionalRoute
		var rank int
		if err = rows.Scan(&r.SourceID, &r.EndpointID, &rank); err != nil {
			break
		}
		if rank != len(a.Routes)+1 {
			err = ErrRegionalPolicy
			break
		}
		a.Routes = append(a.Routes, r)
	}
	if err == nil {
		err = rows.Err()
	}
	err = errors.Join(err, rows.Close())
	if err != nil {
		return a, fmt.Errorf("read operator routes: %w", err)
	}
	if len(a.Routes) == 0 {
		return a, ErrRegionalPolicy
	}
	var act RegionalActivation
	var ob sql.NullString
	err = tx.QueryRowContext(ctx, `SELECT a.source_id,a.endpoint_id,a.epoch,a.generation,a.observation_id,CASE WHEN c.observation_id IS NULL THEN 0 ELSE 1 END FROM operator_activation a LEFT JOIN current_operator_observation c ON (c.region_id,c.operator_id)=(a.region_id,a.operator_id) WHERE a.region_id=? AND a.operator_id=?`, region, operator).Scan(&act.SourceID, &act.EndpointID, &act.Epoch, &act.Generation, &ob, &act.Eligible)
	if errors.Is(err, sql.ErrNoRows) {
		return a, nil
	}
	if err != nil {
		return a, fmt.Errorf("read operator activation: %w", err)
	}
	act.ObservationID = ob.String
	a.Activation = &act
	if !act.Eligible {
		return a, nil
	}
	obs := &OperatorObservation{ID: act.ObservationID}
	if err = tx.QueryRowContext(ctx, `SELECT observed_at FROM operator_observations WHERE id=?`, obs.ID).Scan(&obs.ObservedAt); err != nil {
		return a, fmt.Errorf("read current observation: %w", err)
	}
	rows, err = tx.QueryContext(ctx, `SELECT journal_seq,source,region,operator,queue,date_label,state,stale,intervals_json,digest,fetched_at,published_at,last_seen_at,created_at,unavailable_reason FROM operator_observation_publication_snapshots WHERE observation_id=? ORDER BY journal_seq`, obs.ID)
	if err != nil {
		return a, fmt.Errorf("read current publications: %w", err)
	}
	for rows.Next() {
		var p OperatorPublication
		if err = rows.Scan(&p.JournalSeq, &p.Source, &p.Region, &p.Operator, &p.Queue, &p.DateLabel, &p.State, &p.Stale, &p.IntervalsJSON, &p.Digest, &p.FetchedAt, &p.PublishedAt, &p.LastSeenAt, &p.CreatedAt, &p.UnavailableReason); err != nil {
			break
		}
		obs.PublicationSeqs = append(obs.PublicationSeqs, p.JournalSeq)
		obs.Publications = append(obs.Publications, p)
	}
	if err == nil {
		err = rows.Err()
	}
	err = errors.Join(err, rows.Close())
	if err != nil {
		return a, fmt.Errorf("read current publications: %w", err)
	}
	a.Observation = obs
	return a, nil
}

type CommitOperatorObservationInput struct {
	RegionID, OperatorID       string
	Generation                 int64
	Lease                      Lease
	SourceID, EndpointID, Role string
	ObservationID              string
	ObservedAt                 time.Time
	Publications               []PublicationRevision
}
type OperatorTransition struct {
	Previous *RegionalActivation
	Selected RegionalActivation
	Role     string
	Changed  bool
}

// CommitOperatorObservation atomically installs exact staged journal identities.
// A transition is returned only after a confirmed commit; on ErrUncertainCommit
// callers must reread authority before deciding whether to retry.
func CommitOperatorObservation(ctx context.Context, db *sql.DB, in CommitOperatorObservationInput) (out OperatorTransition, err error) {
	if in.RegionID == "" || in.OperatorID == "" || in.Generation <= 0 || in.ObservationID == "" || in.ObservedAt.IsZero() || len(in.Publications) == 0 {
		return out, ErrInvalidOperatorObservation
	}
	if in.Lease.Name == "" || in.Lease.Owner == "" || in.Lease.Generation <= 0 {
		return out, apperr.ErrLeaseLost
	}
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return out, fmt.Errorf("begin operator observation: %w", err)
	}
	defer func() {
		err = errors.Join(err, rollback(tx))
		if err != nil {
			out = OperatorTransition{}
		}
	}()
	out, err = CommitOperatorObservationTx(ctx, tx, in)
	if err != nil {
		return out, err
	}
	if err = tx.Commit(); err != nil {
		return out, errors.Join(ErrUncertainCommit, fmt.Errorf("commit operator observation: %w", err))
	}
	return out, nil
}

// CommitOperatorObservationTx stages an operator transition in the caller's
// transaction. The transition is provisional until the caller commits; the
// caller must roll back on error and owns commit uncertainty handling.
func CommitOperatorObservationTx(ctx context.Context, tx *sql.Tx, in CommitOperatorObservationInput) (out OperatorTransition, err error) {
	if in.RegionID == "" || in.OperatorID == "" || in.Generation <= 0 || in.ObservationID == "" || in.ObservedAt.IsZero() || len(in.Publications) == 0 {
		return out, ErrInvalidOperatorObservation
	}
	if in.Lease.Name == "" || in.Lease.Owner == "" || in.Lease.Generation <= 0 {
		return out, apperr.ErrLeaseLost
	}
	// Serialize with policy edits before reading either policy or predecessor.
	if _, err = tx.ExecContext(ctx, `UPDATE regional_policy_revision SET revision=revision WHERE region_id=?`, in.RegionID); err != nil {
		return out, fmt.Errorf("lock operator authority: %w", err)
	}
	a, err := readOperatorAuthority(ctx, tx, in.RegionID, in.OperatorID)
	if err != nil {
		return out, err
	}
	if !a.Enabled {
		return out, ErrRegionDisabled
	}
	if a.Generation != in.Generation {
		return out, ErrOperatorGeneration
	}
	if err = checkLease(ctx, tx, in.Lease); err != nil {
		return out, err
	}
	approved := false
	for i, r := range a.Routes {
		if r.SourceID == in.SourceID && r.EndpointID == in.EndpointID && ((i == 0 && in.Role == "primary") || (i > 0 && in.Role == "fallback")) {
			approved = true
			break
		}
	}
	if !approved {
		return out, ErrOperatorRoute
	}
	epoch := int64(1)
	changed := true
	if a.Activation != nil {
		epoch = a.Activation.Epoch
		changed = a.Activation.SourceID != in.SourceID
		if changed {
			epoch++
		}
	}
	authorityChanged := a.Activation == nil || a.Activation.SourceID != in.SourceID ||
		a.Activation.Epoch != epoch || a.Activation.Generation != in.Generation
	if _, err = tx.ExecContext(ctx, `INSERT INTO operator_observations(id,region_id,operator_id,source_id,endpoint_id,generation,epoch,observed_at) VALUES(?,?,?,?,?,?,?,?)`, in.ObservationID, in.RegionID, in.OperatorID, in.SourceID, in.EndpointID, in.Generation, epoch, in.ObservedAt.UTC().Format(time.RFC3339Nano)); err != nil {
		return out, fmt.Errorf("insert operator observation: %w", Translate(err))
	}
	for _, publication := range in.Publications {
		if publication.Seq <= 0 || publication.Version <= 0 {
			return out, ErrInvalidOperatorObservation
		}
		var version int64
		var stale int
		if err = tx.QueryRowContext(ctx, `SELECT mutation_version,stale FROM publication_journal WHERE seq=?`, publication.Seq).Scan(&version, &stale); errors.Is(err, sql.ErrNoRows) {
			return out, ErrPublicationVersion
		} else if err != nil {
			return out, fmt.Errorf("read staged publication version: %w", Translate(err))
		}
		if version != publication.Version {
			return out, ErrPublicationVersion
		}
		if stale != 0 {
			return out, ErrInvalidOperatorObservation
		}
		if _, err = tx.ExecContext(ctx, `INSERT INTO operator_observation_publications(observation_id,journal_seq) VALUES(?,?)`, in.ObservationID, publication.Seq); err != nil {
			return out, fmt.Errorf("link operator publication: %w", Translate(err))
		}
	}
	if _, err = tx.ExecContext(ctx, `INSERT INTO operator_activation(region_id,operator_id,source_id,endpoint_id,epoch,generation,observation_id) VALUES(?,?,?,?,?,?,?) ON CONFLICT(region_id,operator_id) DO UPDATE SET source_id=excluded.source_id,endpoint_id=excluded.endpoint_id,epoch=excluded.epoch,generation=excluded.generation,observation_id=excluded.observation_id`, in.RegionID, in.OperatorID, in.SourceID, in.EndpointID, epoch, in.Generation, in.ObservationID); err != nil {
		return out, fmt.Errorf("activate operator observation: %w", Translate(err))
	}
	if err = checkLease(ctx, tx, in.Lease); err != nil {
		return out, err
	}
	if authorityChanged {
		// A switch or return may reuse an existing semantic journal revision
		// whose created_at predates this authority. Anchor the new authority's
		// baseline at the observation that confirmed it, never at the old
		// revision's earlier acceptance instant.
		if _, err = tx.ExecContext(ctx, `
UPDATE scope_watermarks SET baseline_at=?
WHERE source=? AND region=? AND operator=? AND authority_epoch=? AND authority_generation=?
 AND baseline_seq IN (SELECT journal_seq FROM operator_observation_publications WHERE observation_id=?)`,
			in.ObservedAt.UTC().Format(time.RFC3339Nano), in.SourceID, in.RegionID, in.OperatorID,
			epoch, in.Generation, in.ObservationID); err != nil {
			return out, fmt.Errorf("align authority baseline: %w", Translate(err))
		}
	}
	if err = checkLease(ctx, tx, in.Lease); err != nil {
		return out, err
	}
	return OperatorTransition{Previous: a.Activation, Selected: RegionalActivation{SourceID: in.SourceID, EndpointID: in.EndpointID, Epoch: epoch, Generation: in.Generation, ObservationID: in.ObservationID, Eligible: true}, Role: in.Role, Changed: changed}, nil
}
