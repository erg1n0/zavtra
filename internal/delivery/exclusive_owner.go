package delivery

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"sync"
	"time"

	"energy-mk/internal/store"
)

// ErrExclusiveDispatch reports an overlapping worker-mode or direct-pass entry
// on an outbox reserved for one serialized application owner. It is returned
// before any claim or transport work.
var ErrExclusiveDispatch = errors.New("delivery: exclusive dispatch owner already active")

// ownerGuard holds only in-process ownership state. Every critical section is
// short: it never waits on a database pool, pacing, or transport.
type ownerGuard struct {
	mu        sync.Mutex
	exclusive bool
	worker    bool
	passes    int
	active    map[string]struct{}
	claimed   bool
}

func newOwnerGuard() *ownerGuard {
	return &ownerGuard{active: make(map[string]struct{})}
}

func (g *ownerGuard) enableExclusive() {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.exclusive = true
}

func (g *ownerGuard) enterWorker() error {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.exclusive || g.worker {
		return ErrExclusiveDispatch
	}
	g.worker = true
	return nil
}

func (g *ownerGuard) exitWorker() {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.worker = false
}

func (g *ownerGuard) beginPass() error {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.exclusive && g.passes > 0 {
		return ErrExclusiveDispatch
	}
	g.passes++
	return nil
}

func (g *ownerGuard) endPass() {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.passes > 0 {
		g.passes--
	}
}

func (g *ownerGuard) register(token string) {
	if token == "" {
		return
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	g.active[token] = struct{}{}
}

func (g *ownerGuard) release(token string) {
	if token == "" {
		return
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	delete(g.active, token)
}

// markClaim records that this process has actually claimed work. A fresh
// process has not: its one-time startup recovery must still exclude active
// owners, while an explicit mid-claim recovery may race a live worker.
func (g *ownerGuard) markClaim() {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.claimed = true
}

func (g *ownerGuard) startupPhase() bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	return !g.claimed
}

func (g *ownerGuard) isActive(token string) bool {
	if token == "" {
		return false
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	_, ok := g.active[token]
	return ok
}

// ownerGuard initializes the in-process ownership state lazily so both the
// constructor and direct struct construction used by internal fixtures get a
// usable guard. The sync.Once is safe under concurrent first use.
func (o *Outbox) ownerGuard() *ownerGuard {
	o.ownerOnce.Do(func() {
		if o.owners == nil {
			o.owners = newOwnerGuard()
		}
	})
	return o.owners
}

// EnableExclusive reserves this outbox for the single application-owned
// delivery pass. Concurrent Run calls and overlapping direct passes are then
// rejected before any claim.
func (o *Outbox) EnableExclusive() { o.ownerGuard().enableExclusive() }

// RecoverExpiredClaims settles at most one bounded batch of claims whose
// claimed_until has passed. It is callable only by the serialized application
// owner after startup recovery. A live active token is skipped even when its
// stored TTL has passed: TTL alone is not abandonment. Demonably unsent work
// is released without transport; any possible acceptance settles terminal
// uncertain through the existing token-guarded recovery path.
func (o *Outbox) RecoverExpiredClaims(ctx context.Context) (int, error) {
	now := o.now().UTC()
	rows, err := o.db.QueryContext(ctx, `
SELECT d.id, d.intent_id, i.dedup_key, i.kind, COALESCE(d.claimed_by,'')
FROM deliveries d JOIN intents i ON i.id=d.intent_id
WHERE d.state='in_flight' AND COALESCE(d.claimed_by,'')<>''
 AND d.claimed_until <= ?
ORDER BY d.claimed_until ASC, d.id ASC LIMIT 100`, formatTime(now))
	if err != nil {
		return 0, fmt.Errorf("scan expired claims: %w", store.Translate(err))
	}
	var candidates []interrupted
	for rows.Next() {
		var entry interrupted
		if err := rows.Scan(&entry.deliveryID, &entry.intentID, &entry.key, &entry.kind, &entry.claimedBy); err != nil {
			rows.Close()
			return 0, fmt.Errorf("scan expired claim: %w", err)
		}
		entry.expired = true
		candidates = append(candidates, entry)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return 0, fmt.Errorf("iterate expired claims: %w", err)
	}
	if err := rows.Close(); err != nil {
		return 0, err
	}

	settled := 0
	for _, entry := range candidates {
		if o.ownerGuard().isActive(entry.claimedBy) {
			continue
		}
		unsent, err := o.expiredClaimUnsent(ctx, entry, now)
		if err != nil {
			return settled, err
		}
		if unsent {
			released, err := o.releaseExpiredUnsent(ctx, entry, now)
			if err != nil {
				return settled, err
			}
			if released {
				settled++
			}
			continue
		}
		count, err := o.recoverInterrupted(ctx, entry, now, false)
		if err != nil {
			return settled, err
		}
		if count > 0 {
			settled++
		}
	}
	return settled, nil
}

// expiredClaimUnsent rereads durable send-start and attempt evidence. A claim
// without a committed send-start and without a transport attempt is provably
// unsent; anything else keeps the stricter uncertainty treatment.
func (o *Outbox) expiredClaimUnsent(ctx context.Context, entry interrupted, now time.Time) (bool, error) {
	var unsent int
	err := o.db.QueryRowContext(ctx, `
SELECT CASE WHEN i.send_started_at IS NULL AND i.state='processing'
 AND NOT EXISTS (SELECT 1 FROM delivery_attempts a WHERE a.delivery_id=d.id AND a.outcome NOT IN ('cancelled','undelivered'))
 THEN 1 ELSE 0 END
FROM deliveries d JOIN intents i ON i.id=d.intent_id
WHERE d.id=? AND d.state='in_flight' AND COALESCE(d.claimed_by,'')=? AND d.claimed_until <= ?`,
		entry.deliveryID, entry.claimedBy, formatTime(now)).Scan(&unsent)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("read expired claim evidence: %w", store.Translate(err))
	}
	return unsent == 1, nil
}

// releaseExpiredUnsent returns a provably unsent claim to the pending queue in
// one guarded transaction. The token and expiry recheck make a stale selection
// a no-op, so a live owner that settled or reclaimed first is never stolen.
func (o *Outbox) releaseExpiredUnsent(ctx context.Context, entry interrupted, now time.Time) (bool, error) {
	var released bool
	err := o.withTx(ctx, func(tx *sql.Tx) error {
		result, err := tx.ExecContext(ctx, `
UPDATE deliveries SET state='pending', claimed_by=NULL, claimed_until=NULL,
 next_attempt_at=NULL, updated_at=?
WHERE id=? AND state='in_flight' AND claimed_by=? AND claimed_until <= ?
 AND EXISTS (SELECT 1 FROM intents i WHERE i.id=deliveries.intent_id
  AND i.state='processing' AND i.send_started_at IS NULL)
 AND NOT EXISTS (SELECT 1 FROM delivery_attempts a WHERE a.delivery_id=deliveries.id
  AND a.outcome NOT IN ('cancelled','undelivered'))`,
			formatTime(now), entry.deliveryID, entry.claimedBy, formatTime(now))
		if err != nil {
			return fmt.Errorf("release expired claim: %w", store.Translate(err))
		}
		changed, err := result.RowsAffected()
		if err != nil {
			return fmt.Errorf("count released claim: %w", err)
		}
		if changed == 0 {
			return nil
		}
		if _, err := tx.ExecContext(ctx, `UPDATE intents SET state='pending', updated_at=? WHERE id=?`,
			formatTime(now), entry.intentID); err != nil {
			return fmt.Errorf("release expired intent: %w", store.Translate(err))
		}
		released = true
		return nil
	})
	return released, err
}
