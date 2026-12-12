package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"regexp"
	"time"
)

const (
	MaxDNEMQueues       = 256
	MaxDNEMQueueIDBytes = 32
)

var dnemQueueID = regexp.MustCompile(`^[0-9]+\.[0-9]+$`)

// DNEMPublication is a complete, identity-verified source publication, not a
// partial parser result. FetchedAt is its successful fetch instant. Health is
// deliberately separate: membership alone does not establish freshness/usability.
type DNEMPublication struct {
	Source, Region, Operator, Digest string
	FetchedAt                        time.Time
	QueueIDs                         []string
}

// ReplaceDNEMPublication participates in the caller's fenced snapshot/health
// transaction. Any error must abort that transaction. Removed IDs remain in
// queues/mappings and existing profiles are never rewritten or deleted.
func ReplaceDNEMPublication(ctx context.Context, tx *sql.Tx, p DNEMPublication) error {
	if p.Source != "miyinvertor" || p.Region != "dnipro" || p.Operator != "dnem" || p.Digest == "" || p.FetchedAt.IsZero() {
		return fmt.Errorf("replace dnem publication: invalid scope or provenance")
	}
	if len(p.QueueIDs) == 0 || len(p.QueueIDs) > MaxDNEMQueues {
		return fmt.Errorf("replace dnem publication: invalid queue count")
	}
	seen := make(map[string]struct{}, len(p.QueueIDs))
	for _, key := range p.QueueIDs {
		if len(key) > MaxDNEMQueueIDBytes || !dnemQueueID.MatchString(key) {
			return fmt.Errorf("replace dnem publication: invalid queue identifier")
		}
		if _, ok := seen[key]; ok {
			return fmt.Errorf("replace dnem publication: duplicate queue identifier")
		}
		seen[key] = struct{}{}
	}
	var previous string
	err := tx.QueryRowContext(ctx, `SELECT fetched_at FROM dnem_publication`).Scan(&previous)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return fmt.Errorf("read dnem publication provenance: %w", err)
	}
	if err == nil {
		at, err := time.Parse(time.RFC3339Nano, previous)
		if err != nil {
			return fmt.Errorf("read dnem publication fetch instant: %w", err)
		}
		if p.FetchedAt.Before(at) {
			return fmt.Errorf("replace dnem publication: older fetch instant")
		}
	}
	at := p.FetchedAt.UTC().Format(time.RFC3339Nano)
	if _, err := tx.ExecContext(ctx, `INSERT INTO dnem_publication(source_id,region_id,operator_id,digest,fetched_at) VALUES (?,?,?,?,?) ON CONFLICT(source_id,region_id,operator_id) DO UPDATE SET digest=excluded.digest,fetched_at=excluded.fetched_at`, p.Source, p.Region, p.Operator, p.Digest, at); err != nil {
		return fmt.Errorf("save dnem publication: %w", err)
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM dnem_publication_queues`); err != nil {
		return fmt.Errorf("replace dnem membership: %w", err)
	}
	for _, key := range p.QueueIDs {
		if _, err := tx.ExecContext(ctx, `INSERT INTO queues(region_id,operator_id,queue_key,name) VALUES (?,?,?,?) ON CONFLICT(region_id,operator_id,queue_key) DO NOTHING`, p.Region, p.Operator, key, key); err != nil {
			return fmt.Errorf("save dnem queue: %w", err)
		}
		result, err := tx.ExecContext(ctx, `INSERT INTO queue_mappings(source_id,region_id,operator_id,external_id,queue_key,verified_at) VALUES (?,?,?,?,?,?) ON CONFLICT(source_id,region_id,operator_id,external_id) DO UPDATE SET verified_at=excluded.verified_at WHERE queue_mappings.queue_key=excluded.queue_key`, p.Source, p.Region, p.Operator, key, key, at)
		if err != nil {
			return fmt.Errorf("save dnem exact mapping: %w", err)
		}
		n, err := result.RowsAffected()
		if err != nil {
			return fmt.Errorf("read dnem mapping result: %w", err)
		}
		if n != 1 {
			return fmt.Errorf("save dnem exact mapping: conflicting historical identity")
		}
		if _, err := tx.ExecContext(ctx, `INSERT INTO dnem_publication_queues(source_id,region_id,operator_id,queue_key) VALUES (?,?,?,?)`, p.Source, p.Region, p.Operator, key); err != nil {
			return fmt.Errorf("save dnem membership: %w", err)
		}
	}
	return nil
}

type dnemPublicationReader interface {
	QueryContext(context.Context, string, ...any) (*sql.Rows, error)
}

// CurrentDNEMPublication reads provenance and exact membership from one SQL
// statement (a consistent view on DB or Tx). No validated publication returns
// sql.ErrNoRows. Historical mappings are intentionally not a fallback.
func CurrentDNEMPublication(ctx context.Context, db dnemPublicationReader) (DNEMPublication, error) {
	rows, err := db.QueryContext(ctx, `SELECT p.source_id,p.region_id,p.operator_id,p.digest,p.fetched_at,q.queue_key FROM dnem_publication p JOIN dnem_publication_queues q USING(source_id,region_id,operator_id) ORDER BY q.queue_key`)
	if err != nil {
		return DNEMPublication{}, fmt.Errorf("read dnem publication: %w", err)
	}
	defer rows.Close()
	var p DNEMPublication
	for rows.Next() {
		var at, key string
		if err := rows.Scan(&p.Source, &p.Region, &p.Operator, &p.Digest, &at, &key); err != nil {
			return DNEMPublication{}, fmt.Errorf("scan dnem publication: %w", err)
		}
		p.FetchedAt, err = time.Parse(time.RFC3339Nano, at)
		if err != nil {
			return DNEMPublication{}, fmt.Errorf("parse dnem fetch instant: %w", err)
		}
		p.QueueIDs = append(p.QueueIDs, key)
	}
	if err := rows.Err(); err != nil {
		return DNEMPublication{}, fmt.Errorf("read dnem membership: %w", err)
	}
	if len(p.QueueIDs) == 0 {
		return DNEMPublication{}, sql.ErrNoRows
	}
	return p, nil
}
