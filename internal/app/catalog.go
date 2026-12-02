package app

import (
	"context"
	"database/sql"
	"fmt"

	"energy-mk/internal/schedule/model"
	"energy-mk/internal/source"
	"energy-mk/internal/store"
)

// catalogVerifiedAt is the recorded verification instant of the trial queue
// mappings. The change design records them as verified on 2026-11-17; seeding
// stores that evidence instead of inventing a fresher date.
const catalogVerifiedAt = "2026-11-17T00:00:00Z"

// seedCatalog inserts the declared source catalogue into a migrated database.
// The declared regions are the single source of truth, so a freshly deployed
// database can serve onboarding and persist source health. The insert is
// idempotent and never overwrites an existing region, operator, queue, or
// mapping row.
func seedCatalog(ctx context.Context, db *sql.DB, sourceID model.SourceID, regions []source.Region) error {
	if db == nil {
		return fmt.Errorf("app: seed catalogue requires a database")
	}
	return store.WithTx(ctx, db, func(tx *sql.Tx) error {
		for _, region := range regions {
			if _, err := tx.ExecContext(ctx, `
INSERT INTO regions (id, name, enabled) VALUES (?, ?, ?)
ON CONFLICT(id) DO NOTHING`,
				string(region.ID), region.Name, boolInt(region.Enabled)); err != nil {
				return fmt.Errorf("app: seed region %s: %w", region.ID, store.Translate(err))
			}
			for _, operator := range region.Operators {
				if _, err := tx.ExecContext(ctx, `
INSERT INTO operators (id, region_id, name) VALUES (?, ?, ?)
ON CONFLICT(region_id, id) DO NOTHING`,
					string(operator.ID), string(region.ID), operator.Name); err != nil {
					return fmt.Errorf("app: seed operator %s/%s: %w", region.ID, operator.ID, store.Translate(err))
				}
				for _, queue := range operator.Queues {
					if _, err := tx.ExecContext(ctx, `
INSERT INTO queues (region_id, operator_id, queue_key, name) VALUES (?, ?, ?, ?)
ON CONFLICT(region_id, operator_id, queue_key) DO NOTHING`,
						string(region.ID), string(operator.ID), string(queue.Key), string(queue.Key)); err != nil {
						return fmt.Errorf("app: seed queue %s/%s/%s: %w", region.ID, operator.ID, queue.Key, store.Translate(err))
					}
					if !region.Enabled {
						continue
					}
					if _, err := tx.ExecContext(ctx, `
INSERT INTO queue_mappings (source_id, region_id, operator_id, external_id, queue_key, verified_at)
VALUES (?, ?, ?, ?, ?, ?)
ON CONFLICT(source_id, region_id, operator_id, external_id) DO NOTHING`,
						string(sourceID), string(region.ID), string(operator.ID), queue.External, string(queue.Key), catalogVerifiedAt); err != nil {
						return fmt.Errorf("app: seed queue mapping %s/%s/%s: %w", region.ID, operator.ID, queue.External, store.Translate(err))
					}
				}
			}
		}
		return nil
	})
}
