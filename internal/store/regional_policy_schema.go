package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
)

// regionalApprovedRoute comes from the independently validated catalogue, not
// persisted history. Endpoint is the adapter's fixed endpoint identifier.
type regionalApprovedRoute struct{ Source, Region, Operator, Endpoint string }

type regionalApprovedBinding struct{ Source, Region, Operator, Endpoint, ExternalID, QueueKey string }

// installRegionalPolicySchema installs only the new relations. The caller owns
// prefix verification, catalogue reconciliation, legacy cutover and commit.
// This helper is not a migration and does not change the migration ledger.
func installRegionalPolicySchema(ctx context.Context, tx *sql.Tx, routes []regionalApprovedRoute, bindings []regionalApprovedBinding) (err error) {
	if _, err = tx.ExecContext(ctx, `SAVEPOINT regional_policy_install`); err != nil {
		return fmt.Errorf("begin policy install: %w", err)
	}
	defer func() {
		if err == nil {
			return
		}
		cleanupCtx := context.WithoutCancel(ctx)
		if _, e := tx.ExecContext(cleanupCtx, `ROLLBACK TO regional_policy_install`); e != nil {
			err = errors.Join(err, fmt.Errorf("rollback policy install: %w", e), rollback(tx))
			return
		}
		if _, e := tx.ExecContext(cleanupCtx, `RELEASE regional_policy_install`); e != nil {
			err = errors.Join(err, fmt.Errorf("release policy install: %w", e), rollback(tx))
		}
	}()
	for _, ddl := range regionalPolicyDDL {
		if _, err = tx.ExecContext(ctx, ddl); err != nil {
			return fmt.Errorf("install policy schema: %w", err)
		}
	}
	for _, r := range routes {
		if _, err = tx.ExecContext(ctx, `INSERT INTO approved_regional_routes(source_id,region_id,operator_id,endpoint_id) VALUES(?,?,?,?)`, r.Source, r.Region, r.Operator, r.Endpoint); err != nil {
			return fmt.Errorf("install approved route: %w", err)
		}
	}
	for _, b := range bindings {
		if _, err = tx.ExecContext(ctx, `INSERT INTO approved_regional_bindings(source_id,region_id,operator_id,endpoint_id,external_id,queue_key) VALUES(?,?,?,?,?,?)`, b.Source, b.Region, b.Operator, b.Endpoint, b.ExternalID, b.QueueKey); err != nil {
			return fmt.Errorf("install approved binding: %w", err)
		}
	}
	if _, err = tx.ExecContext(ctx, `RELEASE regional_policy_install`); err != nil {
		return fmt.Errorf("finish policy install: %w", err)
	}
	return nil
}

var regionalPolicyDDL = []string{
	`CREATE TABLE approved_regional_routes (source_id TEXT NOT NULL CHECK(source_id<>''), region_id TEXT NOT NULL, operator_id TEXT NOT NULL, endpoint_id TEXT NOT NULL CHECK(endpoint_id<>''), PRIMARY KEY(source_id,region_id,operator_id,endpoint_id), FOREIGN KEY(region_id,operator_id) REFERENCES operators(region_id,id))`,
	`CREATE TABLE approved_regional_bindings (source_id TEXT NOT NULL, region_id TEXT NOT NULL, operator_id TEXT NOT NULL, endpoint_id TEXT NOT NULL, external_id TEXT NOT NULL CHECK(external_id<>''), queue_key TEXT NOT NULL CHECK(queue_key<>''), PRIMARY KEY(source_id,region_id,operator_id,external_id), FOREIGN KEY(source_id,region_id,operator_id,endpoint_id) REFERENCES approved_regional_routes(source_id,region_id,operator_id,endpoint_id), FOREIGN KEY(region_id,operator_id,queue_key) REFERENCES queues(region_id,operator_id,queue_key))`,
	`CREATE TABLE regional_policy_revision (region_id TEXT PRIMARY KEY REFERENCES regions(id), revision INTEGER NOT NULL CHECK(typeof(revision)='integer' AND revision>0))`,
	`CREATE TABLE operator_policy (region_id TEXT NOT NULL, operator_id TEXT NOT NULL, generation INTEGER NOT NULL CHECK(typeof(generation)='integer' AND generation>0), PRIMARY KEY(region_id,operator_id), FOREIGN KEY(region_id,operator_id) REFERENCES operators(region_id,id))`,
	`CREATE TABLE operator_route_order (region_id TEXT NOT NULL, operator_id TEXT NOT NULL, source_id TEXT NOT NULL, endpoint_id TEXT NOT NULL, rank INTEGER NOT NULL CHECK(typeof(rank)='integer' AND rank>0), PRIMARY KEY(region_id,operator_id,source_id), UNIQUE(region_id,operator_id,source_id,endpoint_id), UNIQUE(region_id,operator_id,rank), FOREIGN KEY(region_id,operator_id) REFERENCES operator_policy(region_id,operator_id), FOREIGN KEY(source_id,region_id,operator_id,endpoint_id) REFERENCES approved_regional_routes(source_id,region_id,operator_id,endpoint_id))`,
	`CREATE TABLE operator_observations (id TEXT PRIMARY KEY CHECK(id<>''), region_id TEXT NOT NULL, operator_id TEXT NOT NULL, source_id TEXT NOT NULL, endpoint_id TEXT NOT NULL, generation INTEGER NOT NULL CHECK(typeof(generation)='integer' AND generation>0), epoch INTEGER NOT NULL CHECK(typeof(epoch)='integer' AND epoch>0), observed_at TEXT NOT NULL CHECK(observed_at<>''), UNIQUE(id,region_id,operator_id,source_id,endpoint_id,generation,epoch), FOREIGN KEY(source_id,region_id,operator_id,endpoint_id) REFERENCES approved_regional_routes(source_id,region_id,operator_id,endpoint_id))`,
	`CREATE TABLE operator_observation_publications (observation_id TEXT NOT NULL REFERENCES operator_observations(id), journal_seq INTEGER NOT NULL REFERENCES publication_journal(seq), PRIMARY KEY(observation_id,journal_seq))`,
	`CREATE TRIGGER operator_observation_publication_admit BEFORE INSERT ON operator_observation_publications WHEN NOT EXISTS (SELECT 1 FROM operator_observations o JOIN publication_journal j ON j.seq=NEW.journal_seq AND (j.source,j.region,j.operator)=(o.source_id,o.region_id,o.operator_id) JOIN approved_regional_bindings b ON (b.source_id,b.region_id,b.operator_id,b.endpoint_id,b.queue_key)=(o.source_id,o.region_id,o.operator_id,o.endpoint_id,j.queue) WHERE o.id=NEW.observation_id) BEGIN SELECT RAISE(ABORT,'observation publication scope mismatch'); END`,
	`CREATE TRIGGER operator_observation_journal_scope_immutable BEFORE UPDATE OF source,region,operator,queue ON publication_journal WHEN (NEW.source,NEW.region,NEW.operator,NEW.queue) IS NOT (OLD.source,OLD.region,OLD.operator,OLD.queue) AND EXISTS (SELECT 1 FROM operator_observation_publications WHERE journal_seq=OLD.seq) BEGIN SELECT RAISE(ABORT,'observation publication scope immutable'); END`,
	`CREATE TRIGGER operator_observation_publication_no_update BEFORE UPDATE ON operator_observation_publications BEGIN SELECT RAISE(ABORT,'observation publication immutable'); END`,
	`CREATE TRIGGER operator_observation_publication_no_delete BEFORE DELETE ON operator_observation_publications BEGIN SELECT RAISE(ABORT,'observation publication immutable'); END`,
	`CREATE TRIGGER operator_observation_no_update BEFORE UPDATE ON operator_observations BEGIN SELECT RAISE(ABORT,'observation immutable'); END`,
	`CREATE TRIGGER operator_observation_no_delete BEFORE DELETE ON operator_observations BEGIN SELECT RAISE(ABORT,'observation immutable'); END`,
	`CREATE TABLE operator_activation (region_id TEXT NOT NULL, operator_id TEXT NOT NULL, source_id TEXT NOT NULL, endpoint_id TEXT NOT NULL, epoch INTEGER NOT NULL CHECK(typeof(epoch)='integer' AND epoch>0), generation INTEGER NOT NULL CHECK(typeof(generation)='integer' AND generation>0), observation_id TEXT, PRIMARY KEY(region_id,operator_id), FOREIGN KEY(region_id,operator_id) REFERENCES operator_policy(region_id,operator_id), FOREIGN KEY(region_id,operator_id,source_id,endpoint_id) REFERENCES operator_route_order(region_id,operator_id,source_id,endpoint_id), FOREIGN KEY(observation_id,region_id,operator_id,source_id,endpoint_id,generation,epoch) REFERENCES operator_observations(id,region_id,operator_id,source_id,endpoint_id,generation,epoch))`,
	`CREATE TRIGGER operator_activation_generation_insert BEFORE INSERT ON operator_activation WHEN NOT EXISTS (SELECT 1 FROM operator_policy p WHERE (p.region_id,p.operator_id,p.generation)=(NEW.region_id,NEW.operator_id,NEW.generation)) BEGIN SELECT RAISE(ABORT,'activation generation mismatch'); END`,
	`CREATE TRIGGER operator_activation_generation_update BEFORE UPDATE OF region_id,operator_id,generation ON operator_activation WHEN NOT EXISTS (SELECT 1 FROM operator_policy p WHERE (p.region_id,p.operator_id,p.generation)=(NEW.region_id,NEW.operator_id,NEW.generation)) BEGIN SELECT RAISE(ABORT,'activation generation mismatch'); END`,
	`CREATE VIEW current_operator_observation AS SELECT a.region_id,a.operator_id,a.source_id,a.endpoint_id,a.epoch,a.generation,a.observation_id FROM operator_activation a JOIN operator_policy p ON (p.region_id,p.operator_id,p.generation)=(a.region_id,a.operator_id,a.generation) JOIN regions r ON r.id=a.region_id AND r.enabled=1 WHERE a.observation_id IS NOT NULL AND EXISTS (SELECT 1 FROM operator_observation_publications op WHERE op.observation_id=a.observation_id)`,
	`CREATE TABLE regional_policy_audit (id TEXT PRIMARY KEY CHECK(id<>''), actor TEXT NOT NULL CHECK(actor<>''), region_id TEXT NOT NULL REFERENCES regions(id), revision INTEGER NOT NULL CHECK(typeof(revision)='integer' AND revision>0), previous_enabled INTEGER NOT NULL CHECK(previous_enabled IN (0,1)), new_enabled INTEGER NOT NULL CHECK(new_enabled IN (0,1)), previous_order TEXT NOT NULL CHECK(length(previous_order)<=65536 AND json_valid(previous_order)), new_order TEXT NOT NULL CHECK(length(new_order)<=65536 AND json_valid(new_order)), created_at TEXT NOT NULL CHECK(created_at<>''), outcome TEXT NOT NULL CHECK(outcome='success'))`,
	`CREATE TRIGGER regional_policy_audit_no_replace BEFORE INSERT ON regional_policy_audit WHEN EXISTS (SELECT 1 FROM regional_policy_audit WHERE id=NEW.id) BEGIN SELECT RAISE(ABORT,'policy audit immutable'); END`,
	`CREATE TRIGGER regional_policy_audit_no_update BEFORE UPDATE ON regional_policy_audit BEGIN SELECT RAISE(ABORT,'policy audit immutable'); END`,
	`CREATE TRIGGER regional_policy_audit_no_delete BEFORE DELETE ON regional_policy_audit BEGIN SELECT RAISE(ABORT,'policy audit immutable'); END`,
}
