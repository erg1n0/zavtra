package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"energy-mk/internal/apperr"
)

// Lease is one scheduler lease held by an exact owner and fencing generation.
// The generation increases monotonically for a lease name, including across a
// handover, so an expired owner can never commit against a newer owner.
type Lease struct {
	Name       string
	Owner      string
	Generation int64
}

type leaseContextKey struct{}

// WithLease fences every transaction store.WithTx opens with ctx: the commit
// fails with apperr.ErrLeaseLost when the lease row no longer matches the
// owner, generation, and unexpired deadline. A cancelled round therefore
// cannot publish snapshots, health, or alert intents after handover.
func WithLease(ctx context.Context, lease Lease) context.Context {
	return context.WithValue(ctx, leaseContextKey{}, lease)
}

// leaseFromContext returns the fencing lease attached to ctx, if any.
func leaseFromContext(ctx context.Context) (Lease, bool) {
	lease, ok := ctx.Value(leaseContextKey{}).(Lease)
	return lease, ok && lease.Name != "" && lease.Owner != "" && lease.Generation > 0
}

// checkLease verifies inside tx that the committing round still owns the lease
// under the same generation. It never extends the deadline.
func checkLease(ctx context.Context, tx *sql.Tx, lease Lease) error {
	var generation int64
	err := tx.QueryRowContext(ctx,
		`SELECT generation FROM scheduler_leases WHERE name=? AND owner=? AND julianday(expires_at)>julianday(?)`,
		lease.Name, lease.Owner, time.Now().UTC().Format(time.RFC3339Nano),
	).Scan(&generation)
	if errors.Is(err, sql.ErrNoRows) {
		return fmt.Errorf("fenced commit lease %s: %w", lease.Name, apperr.ErrLeaseLost)
	}
	if err != nil {
		return fmt.Errorf("fenced commit lease %s: %w", lease.Name, Translate(err))
	}
	if generation != lease.Generation {
		return fmt.Errorf("fenced commit lease %s generation %d: %w", lease.Name, lease.Generation, apperr.ErrLeaseLost)
	}
	return nil
}

// AcquireLease claims an absent, released, or expired lease with a fresh
// generation. Even the current owner must renew rather than acquire while its
// lease is live. The returned Lease carries the generation to fence commits.
func AcquireLease(ctx context.Context, tx *sql.Tx, name, owner string, ttl time.Duration) (Lease, bool, error) {
	if name == "" || owner == "" || ttl <= 0 {
		return Lease{}, false, fmt.Errorf("acquire lease: name, owner and positive ttl required")
	}
	now := time.Now().UTC()
	result, err := tx.ExecContext(ctx, `
INSERT INTO scheduler_leases(name,owner,expires_at,generation) VALUES (?,?,?,1)
ON CONFLICT(name) DO UPDATE SET owner=excluded.owner, expires_at=excluded.expires_at,
 generation=scheduler_leases.generation+1
WHERE julianday(scheduler_leases.expires_at)<=julianday(?)`,
		name, owner, now.Add(ttl).Format(time.RFC3339Nano), now.Format(time.RFC3339Nano))
	if err != nil {
		return Lease{}, false, fmt.Errorf("acquire lease: %w", Translate(err))
	}
	n, err := result.RowsAffected()
	if err != nil {
		return Lease{}, false, fmt.Errorf("count acquired leases: %w", err)
	}
	if n != 1 {
		return Lease{}, false, nil
	}
	var generation int64
	if err := tx.QueryRowContext(ctx,
		`SELECT generation FROM scheduler_leases WHERE name=? AND owner=?`, name, owner,
	).Scan(&generation); err != nil {
		return Lease{}, false, fmt.Errorf("read acquired lease: %w", Translate(err))
	}
	return Lease{Name: name, Owner: owner, Generation: generation}, true, nil
}

// RenewLease extends a still-live lease only for its current owner and
// generation. A false result means the owner has already lost the lease.
func RenewLease(ctx context.Context, tx *sql.Tx, lease Lease, ttl time.Duration) (bool, error) {
	if lease.Name == "" || lease.Owner == "" || lease.Generation <= 0 || ttl <= 0 {
		return false, fmt.Errorf("renew lease: name, owner, generation and positive ttl required")
	}
	now := time.Now().UTC()
	result, err := tx.ExecContext(ctx,
		`UPDATE scheduler_leases SET expires_at=? WHERE name=? AND owner=? AND generation=? AND julianday(expires_at)>julianday(?)`,
		now.Add(ttl).Format(time.RFC3339Nano), lease.Name, lease.Owner, lease.Generation, now.Format(time.RFC3339Nano))
	if err != nil {
		return false, fmt.Errorf("renew lease: %w", Translate(err))
	}
	n, err := result.RowsAffected()
	if err != nil {
		return false, fmt.Errorf("count renewed leases: %w", err)
	}
	return n == 1, nil
}

// ReleaseLease is an owner-and-generation-matched compare-and-set: it marks
// the row released without deleting its generation, so a stale owner cannot
// match it and the generation keeps increasing on the next acquisition.
func ReleaseLease(ctx context.Context, tx *sql.Tx, lease Lease) (bool, error) {
	if lease.Name == "" || lease.Owner == "" || lease.Generation <= 0 {
		return false, fmt.Errorf("release lease: name, owner and generation required")
	}
	result, err := tx.ExecContext(ctx,
		`UPDATE scheduler_leases SET owner='', expires_at=? WHERE name=? AND owner=? AND generation=?`,
		time.Now().UTC().Format(time.RFC3339Nano), lease.Name, lease.Owner, lease.Generation)
	if err != nil {
		return false, fmt.Errorf("release lease: %w", Translate(err))
	}
	n, err := result.RowsAffected()
	if err != nil {
		return false, fmt.Errorf("count released leases: %w", err)
	}
	return n == 1, nil
}

// Acquire claims an absent or expired lease. It is the unfenced compatibility
// form; new refresh code uses AcquireLease and fences its commits.
func Acquire(ctx context.Context, tx *sql.Tx, name, owner string, ttl time.Duration) (bool, error) {
	_, ok, err := AcquireLease(ctx, tx, name, owner, ttl)
	return ok, err
}

// Renew extends a still-live lease for its current owner regardless of the
// stored generation. Fenced refresh code uses RenewLease.
func Renew(ctx context.Context, tx *sql.Tx, name, owner string, ttl time.Duration) (bool, error) {
	lease, ok, err := ownerLease(ctx, tx, name, owner)
	if err != nil || !ok {
		return false, err
	}
	return RenewLease(ctx, tx, lease, ttl)
}

// Release is idempotent and cannot remove another owner's lease.
func Release(ctx context.Context, tx *sql.Tx, name, owner string) error {
	lease, ok, err := ownerLease(ctx, tx, name, owner)
	if err != nil || !ok {
		return err
	}
	_, err = ReleaseLease(ctx, tx, lease)
	return err
}

// ownerLease reads the generation currently stored for owner.
func ownerLease(ctx context.Context, tx *sql.Tx, name, owner string) (Lease, bool, error) {
	if name == "" || owner == "" {
		return Lease{}, false, fmt.Errorf("read lease: name and owner required")
	}
	var generation int64
	err := tx.QueryRowContext(ctx,
		`SELECT generation FROM scheduler_leases WHERE name=? AND owner=?`, name, owner,
	).Scan(&generation)
	if errors.Is(err, sql.ErrNoRows) {
		return Lease{}, false, nil
	}
	if err != nil {
		return Lease{}, false, fmt.Errorf("read lease: %w", Translate(err))
	}
	return Lease{Name: name, Owner: owner, Generation: generation}, true, nil
}
