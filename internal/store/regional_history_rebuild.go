package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
)

// rebuildRegionalSourceHistory rebuilds the 002 evidence tables within the
// caller's transaction. It neither verifies the migration prefix nor records a
// migration; the eventual migration caller must do both in the same transaction.
// A savepoint restores all schema and data on any failure. The accepted routes
// are the historical 002 routes plus the reviewed MiyInvertor Odesa route.
func rebuildRegionalSourceHistory(ctx context.Context, tx *sql.Tx) (err error) {
	if _, err = tx.ExecContext(ctx, `SAVEPOINT regional_history_rebuild`); err != nil {
		return fmt.Errorf("begin history rebuild: %w", err)
	}
	defer func() {
		if err != nil {
			cleanupCtx := context.WithoutCancel(ctx)
			_, rollbackErr := tx.ExecContext(cleanupCtx, `ROLLBACK TO regional_history_rebuild`)
			_, releaseErr := tx.ExecContext(cleanupCtx, `RELEASE regional_history_rebuild`)
			if rollbackErr != nil || releaseErr != nil {
				err = errors.Join(err, rollbackErr, releaseErr, tx.Rollback())
			}
		}
	}()
	// Reject inconsistencies before any table replacement. Existing source-result
	// associations may include sibling endpoints, but body evidence is specific.
	for _, q := range []string{
		`SELECT count(*) FROM source_attempts WHERE NOT ((source_id='official' AND region_id='mykolaiv' AND endpoint_id IN ('gpv','time_series','active','gav','sgav')) OR (source_id='ranok' AND region_id='mykolaiv' AND endpoint_id='page') OR (source_id='miyinvertor' AND ((region_id='mykolaiv' AND endpoint_id='mykolaiv') OR (region_id='dnipro' AND endpoint_id IN ('dnipro','dnipro-cek')) OR (region_id='odesa' AND endpoint_id='odesa'))))`,
		`SELECT count(*) FROM source_results WHERE NOT ((region_id='mykolaiv' AND operator_id='mykolaivoblenergo' AND source_id IN ('official','ranok','miyinvertor')) OR (region_id='dnipro' AND source_id='miyinvertor' AND operator_id IN ('dnem','tsek')) OR (region_id='odesa' AND source_id='miyinvertor' AND operator_id='dtek-odesa'))`,
		`SELECT count(*) FROM source_results r LEFT JOIN source_attempts a ON a.attempt_id=r.coordinator_id WHERE a.attempt_id IS NULL OR a.fetch_group_id<>r.fetch_group_id OR a.source_id<>r.source_id OR a.region_id<>r.region_id OR a.coordinator<>1`,
		`SELECT count(*) FROM source_result_attempts l LEFT JOIN source_results r ON r.result_id=l.result_id LEFT JOIN source_attempts a ON a.attempt_id=l.attempt_id WHERE r.result_id IS NULL OR a.attempt_id IS NULL OR r.fetch_group_id<>a.fetch_group_id`,
		`SELECT count(*) FROM source_result_bodies b WHERE b.selected_attempt_id IS NOT NULL AND NOT EXISTS (SELECT 1 FROM source_result_attempts l JOIN source_attempts a ON a.attempt_id=l.attempt_id WHERE l.result_id=b.result_id AND a.attempt_id=b.selected_attempt_id AND a.endpoint_id=b.endpoint_id)`,
		`SELECT count(*) FROM source_result_bodies b LEFT JOIN source_bodies d ON d.digest=b.digest WHERE b.digest IS NOT NULL AND d.digest IS NULL`,
		`SELECT count(*) FROM source_publication_bodies p LEFT JOIN source_result_bodies b ON b.result_id=p.result_id AND b.endpoint_id=p.endpoint_id AND b.purpose=p.purpose WHERE b.result_id IS NULL OR b.digest IS NOT p.digest OR b.selected_attempt_id IS NOT p.selected_attempt_id OR NOT EXISTS (SELECT 1 FROM publication_journal j WHERE j.seq=p.journal_seq)`,
		`SELECT count(*) FROM source_result_bodies b LEFT JOIN source_results r ON r.result_id=b.result_id WHERE r.result_id IS NULL OR NOT ((r.source_id='official' AND r.region_id='mykolaiv' AND r.operator_id='mykolaivoblenergo' AND b.endpoint_id IN ('gpv','time_series','active','gav','sgav')) OR (r.source_id='ranok' AND r.region_id='mykolaiv' AND r.operator_id='mykolaivoblenergo' AND b.endpoint_id='page') OR (r.source_id='miyinvertor' AND ((r.region_id='mykolaiv' AND r.operator_id='mykolaivoblenergo' AND b.endpoint_id='mykolaiv') OR (r.region_id='dnipro' AND r.operator_id='dnem' AND b.endpoint_id='dnipro') OR (r.region_id='dnipro' AND r.operator_id='tsek' AND b.endpoint_id='dnipro-cek') OR (r.region_id='odesa' AND r.operator_id='dtek-odesa' AND b.endpoint_id='odesa'))))`,
	} {
		var n int
		if e := tx.QueryRowContext(ctx, q).Scan(&n); e != nil {
			return fmt.Errorf("preflight history: %w", e)
		}
		if n != 0 {
			return errors.New("unapproved or contradictory persisted history")
		}
	}
	tables := []string{"source_attempts", "source_results", "source_result_attempts", "source_result_bodies", "source_publication_bodies"}
	type schema struct{ table, ddl string }
	var schemas []schema
	for _, table := range tables {
		rows, e := tx.QueryContext(ctx, `SELECT type,sql FROM sqlite_schema WHERE tbl_name=? AND sql IS NOT NULL AND type IN ('table','index','trigger') ORDER BY CASE type WHEN 'table' THEN 0 WHEN 'index' THEN 1 ELSE 2 END,name`, table)
		if e != nil {
			return fmt.Errorf("read history schema: %w", e)
		}
		for rows.Next() {
			var kind, ddl string
			if e = rows.Scan(&kind, &ddl); e != nil {
				rows.Close()
				return e
			}
			schemas = append(schemas, schema{kind, ddl})
		}
		e = errors.Join(rows.Err(), rows.Close())
		if e != nil {
			return e
		}
	}
	for _, table := range tables {
		if _, e := tx.ExecContext(ctx, `CREATE TEMP TABLE regional_history_backup_`+table+` AS SELECT * FROM `+table); e != nil {
			return fmt.Errorf("copy history: %w", e)
		}
	}
	for i := len(tables) - 1; i >= 0; i-- {
		if _, e := tx.ExecContext(ctx, `DROP TABLE `+tables[i]); e != nil {
			return fmt.Errorf("replace history table: %w", e)
		}
	}
	for _, s := range schemas {
		if s.table != "table" {
			continue
		}
		ddl, e := regionalHistoryDDL(s.ddl)
		if e != nil {
			return e
		}
		if _, e = tx.ExecContext(ctx, ddl); e != nil {
			return fmt.Errorf("create history table: %w", e)
		}
	}
	for _, table := range tables {
		if _, e := tx.ExecContext(ctx, `INSERT INTO `+table+` SELECT * FROM regional_history_backup_`+table); e != nil {
			return fmt.Errorf("restore history: %w", e)
		}
	}
	for _, s := range schemas {
		if s.table == "table" {
			continue
		}
		ddl, e := regionalHistoryDDL(s.ddl)
		if e != nil {
			return e
		}
		if _, e = tx.ExecContext(ctx, ddl); e != nil {
			return fmt.Errorf("restore history protection: %w", e)
		}
	}
	for _, table := range tables {
		if _, e := tx.ExecContext(ctx, `DROP TABLE regional_history_backup_`+table); e != nil {
			return fmt.Errorf("remove history copy: %w", e)
		}
	}
	if _, err = tx.ExecContext(ctx, `RELEASE regional_history_rebuild`); err != nil {
		return fmt.Errorf("finish history rebuild: %w", err)
	}
	return nil
}

func regionalHistoryDDL(ddl string) (string, error) {
	replacements := [][2]string{}
	switch {
	case strings.HasPrefix(ddl, "CREATE TABLE source_attempts "):
		replacements = append(replacements, [2]string{"region_id IN ('mykolaiv','dnipro')", "region_id IN ('mykolaiv','dnipro','odesa')"}, [2]string{"endpoint_id IN ('gpv','time_series','active','gav','sgav','page','mykolaiv','dnipro','dnipro-cek')", "endpoint_id IN ('gpv','time_series','active','gav','sgav','page','mykolaiv','dnipro','dnipro-cek','odesa')"}, [2]string{"(region_id='dnipro' AND endpoint_id IN ('dnipro','dnipro-cek'))", "(region_id='dnipro' AND endpoint_id IN ('dnipro','dnipro-cek')) OR (region_id='odesa' AND endpoint_id='odesa')"})
	case strings.HasPrefix(ddl, "CREATE TABLE source_results "):
		replacements = append(replacements, [2]string{"region_id IN ('mykolaiv','dnipro')", "region_id IN ('mykolaiv','dnipro','odesa')"}, [2]string{"operator_id IN ('mykolaivoblenergo','dnem','tsek')", "operator_id IN ('mykolaivoblenergo','dnem','tsek','dtek-odesa')"}, [2]string{"(region_id='dnipro' AND source_id='miyinvertor' AND operator_id IN ('dnem','tsek'))", "(region_id='dnipro' AND source_id='miyinvertor' AND operator_id IN ('dnem','tsek')) OR (region_id='odesa' AND source_id='miyinvertor' AND operator_id='dtek-odesa')"})
	case strings.HasPrefix(ddl, "CREATE TABLE source_result_bodies "):
		replacements = append(replacements, [2]string{"'dnipro','dnipro-cek'))", "'dnipro','dnipro-cek','odesa'))"})
	case strings.HasPrefix(ddl, "CREATE TRIGGER source_result_body_admit "):
		replacements = append(replacements, [2]string{"(r.operator_id = 'tsek' AND NEW.endpoint_id = 'dnipro-cek')", "(r.operator_id = 'tsek' AND NEW.endpoint_id = 'dnipro-cek') OR (r.region_id = 'odesa' AND r.operator_id = 'dtek-odesa' AND NEW.endpoint_id = 'odesa')"})
	}
	for _, p := range replacements {
		if strings.Count(ddl, p[0]) != 1 {
			return "", errors.New("unexpected 002 history schema")
		}
		ddl = strings.Replace(ddl, p[0], p[1], 1)
	}
	return ddl, nil
}
