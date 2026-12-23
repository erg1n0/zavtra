package store

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"energy-mk/internal/logging"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
)

type queryer interface {
	QueryContext(context.Context, string, ...any) (*sql.Rows, error)
	QueryRowContext(context.Context, string, ...any) *sql.Row
}

const catalogSQL = `SELECT type,name,tbl_name,coalesce(sql,'') FROM sqlite_schema WHERE name NOT GLOB 'sqlite_*' AND name NOT GLOB '__turso_internal_*' ORDER BY type,name,tbl_name`
const reasonsSQL = `SELECT code,description_version,description,'' FROM notification_reason_catalogue ORDER BY code,description_version`

// Length-prefix fields so delimiters in definitions cannot alias another row.
func signature(ctx context.Context, q queryer, query string) (digest string, err error) {
	rows, err := q.QueryContext(ctx, query)
	if err != nil {
		return "", err
	}
	defer func() { err = errors.Join(err, rows.Close()) }()
	h := sha256.New()
	var a, b, c, d string
	for rows.Next() {
		if err := rows.Scan(&a, &b, &c, &d); err != nil {
			return "", err
		}
		fmt.Fprintf(h, "%d:%s%d:%s%d:%s%d:%s", len(a), a, len(b), b, len(c), c, len(d), d)
	}
	return fmt.Sprintf("%x", h.Sum(nil)), rows.Err()
}

var (
	ErrLedger          = errors.New("unrecognized migration ledger")
	ErrLegacy          = errors.New("legacy database generation")
	ErrSchema          = errors.New("incompatible database schema or seeds")
	ErrUncertainCommit = errors.New("migration commit uncertain; reopen and verify before proceeding")
)

type expectedState struct{ catalog, reasons string }
type migration struct {
	name, body, digest string
	state              expectedState
}
type chain []migration

// Reviewed on tursogo v0.8.3, both inside the migration and after close/reopen.
// A new version needs its own reviewed catalog and immutable seed signature.
var embeddedChain = sync.OnceValues(func() (chain, error) {
	states := map[string]expectedState{"001_foundation.sql": {
		catalog: "72bb91e0a6b8a375a606e5ff2ae48aefbca7941f6a6289046ade1840e0196557",
		reasons: "e88251572181bdd1b95222b98f60ef9c9955c987d0605ac8dcd017f281a5da2e",
	}, "002_prewindow_retired.sql": {
		catalog: "72bb91e0a6b8a375a606e5ff2ae48aefbca7941f6a6289046ade1840e0196557",
		reasons: "10d93b7a3de0e00691a3eaf27d0674d9a6bf2fd92dd1ac5c2f6ca0eaea2bd684",
	}, "003_regional_source_policy.sql": {
		catalog: "bb3396fd1d0c735f3993ca6b54c7030790244e99bc709d97935ba6a6b6e7561b",
		reasons: "10d93b7a3de0e00691a3eaf27d0674d9a6bf2fd92dd1ac5c2f6ca0eaea2bd684",
	}, "004_operator_publication_snapshots.sql": {
		catalog: "388d50ed8a68b587b4068f374046730667a370d3ec7c9696da8c312fae27c90f",
		reasons: "10d93b7a3de0e00691a3eaf27d0674d9a6bf2fd92dd1ac5c2f6ca0eaea2bd684",
	}, "005_legacy_activation_expansion.sql": {
		catalog: "388d50ed8a68b587b4068f374046730667a370d3ec7c9696da8c312fae27c90f",
		reasons: "10d93b7a3de0e00691a3eaf27d0674d9a6bf2fd92dd1ac5c2f6ca0eaea2bd684",
	}, "006_dynamic_dnem_authority.sql": {
		catalog: "d87f70ba0cc0af2764888faf80fabb699f0b1b5d2cb67671d353753d4d3c412f",
		reasons: "10d93b7a3de0e00691a3eaf27d0674d9a6bf2fd92dd1ac5c2f6ca0eaea2bd684",
	}, "007_authority_batch_binding.sql": {
		catalog: "a30e75e8795aada0920a8460f3c9c89e13eef35a4b253b83ca4fcbd1297e29db",
		reasons: "10d93b7a3de0e00691a3eaf27d0674d9a6bf2fd92dd1ac5c2f6ca0eaea2bd684",
	}, "008_svitlo_reserved_fallback.sql": {
		catalog: "3e97e035717c8f4e6308728c00cde52ed562f66ef96b2858a2766ba840c90882",
		reasons: "10d93b7a3de0e00691a3eaf27d0674d9a6bf2fd92dd1ac5c2f6ca0eaea2bd684",
	}}
	entries, err := migrations.ReadDir("migrations")
	if err != nil {
		return nil, err
	}
	if len(entries) == 0 || len(entries) != len(states) {
		return nil, ErrLedger
	}
	c := make(chain, len(entries))
	for i, entry := range entries {
		name := entry.Name()
		state, ok := states[name]
		if !ok || !strings.HasPrefix(name, fmt.Sprintf("%03d_", i+1)) || i == 0 && name != "001_foundation.sql" {
			return nil, ErrLedger
		}
		body, err := migrations.ReadFile("migrations/" + name)
		if err != nil {
			return nil, err
		}
		c[i] = migration{name, string(body), fmt.Sprintf("%x", sha256.Sum256(body)), state}
	}
	return c, nil
})

func (c chain) ledger(ctx context.Context, q queryer) (n int, err error) {
	rows, err := q.QueryContext(ctx, `SELECT position,version,sha256 FROM schema_migrations ORDER BY position`)
	if err != nil {
		var legacy int
		if probe := q.QueryRowContext(ctx, `SELECT count(*) FROM schema_migrations WHERE version='001_core.sql'`).Scan(&legacy); probe == nil && legacy > 0 {
			return 0, ErrLegacy
		}
		var tables int
		if probe := q.QueryRowContext(ctx, `SELECT count(*) FROM sqlite_schema WHERE type='table' AND name='schema_migrations'`).Scan(&tables); probe == nil && tables == 0 {
			return 0, errors.Join(ErrLedger, err)
		}
		return 0, err
	}
	defer func() { err = errors.Join(err, rows.Close()) }()
	for rows.Next() {
		var position int
		var name, digest string
		if err := rows.Scan(&position, &name, &digest); err != nil {
			return 0, errors.Join(ErrLedger, err)
		}
		if n >= len(c) || position != n+1 || name != c[n].name || digest != c[n].digest {
			return 0, ErrLedger
		}
		n++
	}
	if err := rows.Err(); err != nil {
		return 0, err
	}
	if n == 0 {
		return 0, ErrLedger
	}
	return n, nil
}

func (c chain) prefix(ctx context.Context, q queryer) (int, error) {
	n, err := c.ledger(ctx, q)
	if err != nil {
		return 0, withStoragePhase("ledger", err)
	}
	want := c[n-1].state
	catalog, err := signature(ctx, q, catalogSQL)
	if err != nil {
		return 0, withStoragePhase("schema", err)
	}
	if catalog != want.catalog {
		return 0, withStoragePhase("schema", ErrSchema)
	}
	reasons, err := signature(ctx, q, reasonsSQL)
	if err != nil {
		return 0, withStoragePhase("schema", err)
	}
	if reasons != want.reasons {
		return 0, withStoragePhase("schema", ErrSchema)
	}
	var seeded int
	if err := q.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM telegram_offset WHERE id=1) AND EXISTS(SELECT 1 FROM source_storage_usage WHERE id=1) AND EXISTS(SELECT 1 FROM notification_suppression_totals WHERE singleton=1)`).Scan(&seeded); err != nil {
		return 0, withStoragePhase("schema", err)
	}
	if seeded != 1 {
		return 0, withStoragePhase("schema", ErrSchema)
	}
	return n, nil
}

func (c chain) current(ctx context.Context, q queryer) error {
	n, err := c.prefix(ctx, q)
	if err != nil {
		return err
	}
	if n != len(c) {
		return withStoragePhase("verify", ErrLedger)
	}
	return nil
}

// Verify checks a single consistent snapshot without upgrading or repairing it.
func Verify(ctx context.Context, db *sql.DB) (err error) {
	c, err := embeddedChain()
	if err != nil {
		return withStoragePhase("manifest", err)
	}
	return c.verify(ctx, db)
}
func (c chain) verify(ctx context.Context, db *sql.DB) (err error) {
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return withStoragePhase("verify", err)
	}
	defer func() {
		if rb := rollback(tx); rb != nil {
			err = errors.Join(err, withStoragePhase("verify", rb))
		}
	}()
	return c.current(ctx, tx)
}
func rollback(tx *sql.Tx) error {
	err := tx.Rollback()
	if errors.Is(err, sql.ErrTxDone) {
		return nil
	}
	return err
}

// ApprovedQueueBinding identifies an explicitly trusted source-to-queue mapping.
type ApprovedQueueBinding struct {
	Source, Region, Operator, ExternalID, QueueKey string
}

// ErrUnapprovedPersistedQueueBinding identifies a persisted mapping absent from
// the trusted input.
var ErrUnapprovedPersistedQueueBinding = errors.New("unapproved persisted queue binding")

// PreflightPersistedQueueBindings checks every persisted mapping against the
// trusted input without changing the database. Validated dynamic ДнЕМ queue
// identifiers remain valid historical bindings for their exact scope.
// Migration and reconciliation callers must invoke it in their own transaction
// after verifying the schema prefix and before any writes, using the same
// transaction for subsequent work.
func PreflightPersistedQueueBindings(ctx context.Context, tx *sql.Tx, approved []ApprovedQueueBinding) (err error) {
	allowed := make(map[ApprovedQueueBinding]struct{}, len(approved))
	for _, binding := range approved {
		allowed[binding] = struct{}{}
	}
	rows, err := tx.QueryContext(ctx, `SELECT source_id,region_id,operator_id,external_id,queue_key FROM queue_mappings`)
	if err != nil {
		return fmt.Errorf("read persisted queue bindings: %w", err)
	}
	defer func() { err = errors.Join(err, rows.Close()) }()
	for rows.Next() {
		var binding ApprovedQueueBinding
		if err := rows.Scan(&binding.Source, &binding.Region, &binding.Operator, &binding.ExternalID, &binding.QueueKey); err != nil {
			return fmt.Errorf("read persisted queue binding: %w", err)
		}
		if _, ok := allowed[binding]; !ok &&
			!(binding.Source == "miyinvertor" && binding.Region == "dnipro" &&
				binding.Operator == "dnem" && binding.ExternalID == binding.QueueKey &&
				validDynamicDNEMQueue(binding.QueueKey)) {
			return ErrUnapprovedPersistedQueueBinding
		}
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("read persisted queue bindings: %w", err)
	}
	return nil
}

func (c chain) apply(ctx context.Context, db *sql.DB, i int, log *slog.Logger) (err error) {
	obs := logging.ObserveTransaction(ctx, log, "migration", "begin", StorageClass)
	defer obs.Finish(ctx, &err)
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return withMigrationPhase("migrate", i+1, err)
	}
	defer func() {
		obs.Primary(err)
		e := tx.Rollback()
		obs.RecordRollback(e)
		if !errors.Is(e, sql.ErrTxDone) {
			err = errors.Join(err, e)
		}
	}()
	obs.Stage = "ledger"
	if i > 0 {
		n, err := c.prefix(ctx, tx)
		if err != nil {
			return err
		}
		if n != i {
			return withStoragePhase("ledger", ErrLedger)
		}
	}
	m := c[i]
	obs.Stage = "migrate"
	if _, err := tx.ExecContext(ctx, m.body); err != nil {
		return withMigrationPhase("migrate", i+1, fmt.Errorf("apply migration: %w", err))
	}
	if m.name == "003_regional_source_policy.sql" {
		obs.Stage = "migrate"
		if err := applyRegionalPolicyMigration(ctx, tx); err != nil {
			return withMigrationPhase("migrate", i+1, fmt.Errorf("apply migration: %w", err))
		}
	}
	obs.Stage = "ledger"
	if _, err := tx.ExecContext(ctx, `INSERT INTO schema_migrations(position,version,sha256) VALUES(?,?,?)`, i+1, m.name, m.digest); err != nil {
		return withMigrationPhase("migrate", i+1, fmt.Errorf("record migration: %w", err))
	}
	obs.Stage = "verify"
	if err := c[:i+1].current(ctx, tx); err != nil {
		return err
	}
	obs.Stage = "commit"
	if err := tx.Commit(); err != nil {
		return withMigrationPhase("commit", i+1, errors.Join(ErrUncertainCommit, err))
	}
	obs.Outcome = "committed"
	return nil
}
