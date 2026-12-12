package store

import (
	"context"
	"database/sql"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// All SQL targets a uniquely named SQLite database owned by this test. Counter
// seeding uses the existing capacity seam; constraints and triggers stay enabled.
func historyBoundsFixture(t *testing.T) *sql.DB {
	t.Helper()
	db, err := Open(context.Background(), filepath.Join(t.TempDir(), "bounds.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	for _, q := range []string{
		`INSERT INTO source_attempts(attempt_id,fetch_group_id,source_id,region_id,endpoint_id,ordinal,started_at,expires_at,protected_until,coordinator,http_succeeded) VALUES('a','g','official','mykolaiv','gpv',1,0,2592000000,0,1,1)`,
		`INSERT INTO source_results(result_id,fetch_group_id,coordinator_id,source_id,region_id,operator_id,round_id,parser_version,started_at,expires_at,parse_outcome,commit_outcome,changed) VALUES('r','g','a','official','mykolaiv','mykolaivoblenergo','round','v1',0,2592000000,'accepted','confirmed',1)`,
		`INSERT INTO source_bodies(digest,format,raw_bytes,gzip_bytes,gzip,created_at,expires_at) VALUES(zeroblob(32),'json',3,2,zeroblob(2),2591999999,2592000001)`,
		`INSERT INTO publication_journal(source,region,operator,queue,date_label,state,intervals_json,digest,fetched_at,last_seen_at,created_at) VALUES('official','mykolaiv','mykolaivoblenergo','1.1','2026-12-09','scheduled','[]','journal','old','old','old')`,
	} {
		if _, err := db.Exec(q); err != nil {
			t.Fatal(err)
		}
	}
	return db
}

const boundsResultBody = `INSERT OR IGNORE INTO source_result_bodies(result_id,endpoint_id,purpose,selected_attempt_id,digest,availability) VALUES('r','gpv','changed_publication','a',zeroblob(32),'available')`
const boundsPublication = `INSERT OR IGNORE INTO source_publication_bodies(result_id,journal_seq,endpoint_id,selected_attempt_id,digest) SELECT 'r',seq,'gpv','a',zeroblob(32) FROM publication_journal`

func TestSourceHistoryRemainingGlobalCapacityBoundaries(t *testing.T) {
	for _, tc := range []struct {
		counter, table, insert string
		maximum                int
	}{
		{"results", "source_results", `INSERT OR IGNORE INTO source_results(result_id,fetch_group_id,coordinator_id,source_id,region_id,operator_id,round_id,parser_version,started_at,expires_at) VALUES('r2','g','a','official','mykolaiv','mykolaivoblenergo','round','v1',0,2592000000)`, 100000},
		{"consumption_links", "source_result_attempts", `INSERT OR IGNORE INTO source_result_attempts(result_id,attempt_id) VALUES('r','a')`, 200000},
		{"result_bodies", "source_result_bodies", boundsResultBody, 1000000},
		{"publication_links", "source_publication_bodies", boundsPublication, 200000},
	} {
		t.Run(tc.counter, func(t *testing.T) {
			db := historyBoundsFixture(t)
			if tc.counter == "result_bodies" || tc.counter == "publication_links" {
				if _, err := db.Exec(`INSERT INTO source_result_attempts VALUES('r','a')`); err != nil {
					t.Fatal(err)
				}
			}
			if tc.counter == "publication_links" {
				if _, err := db.Exec(boundsResultBody); err != nil {
					t.Fatal(err)
				}
			}
			tx, err := db.Begin()
			if err != nil {
				t.Fatal(err)
			}
			defer tx.Rollback()
			if _, err = tx.Exec(`UPDATE source_storage_usage SET `+tc.counter+`=?`, tc.maximum-1); err != nil {
				t.Fatal(err)
			}
			var before int
			if err = tx.QueryRow(`SELECT count(*) FROM ` + tc.table).Scan(&before); err != nil {
				t.Fatal(err)
			}
			if _, err = tx.Exec(tc.insert); err != nil {
				t.Fatalf("last available slot rejected: %v", err)
			}
			if _, err = tx.Exec(tc.insert); err == nil || !strings.Contains(err.Error(), "history capacity") {
				t.Fatalf("OR IGNORE capacity rejection: %v", err)
			}
			var count, usage int
			if err = tx.QueryRow(`SELECT count(*) FROM ` + tc.table).Scan(&count); err != nil {
				t.Fatal(err)
			}
			if err = tx.QueryRow(`SELECT ` + tc.counter + ` FROM source_storage_usage`).Scan(&usage); err != nil {
				t.Fatal(err)
			}
			if count != before+1 || usage != tc.maximum {
				t.Fatalf("rows=%d want %d usage=%d want %d", count, before+1, usage, tc.maximum)
			}
		})
	}
}

func TestSourceHistoryPopulatedPublicationCleanupAccounting(t *testing.T) {
	for _, mode := range []string{"group", "digest"} {
		t.Run(mode, func(t *testing.T) {
			db := historyBoundsFixture(t)
			for _, q := range []string{`INSERT INTO source_result_attempts VALUES('r','a')`, boundsResultBody, boundsPublication} {
				if _, err := db.Exec(q); err != nil {
					t.Fatal(err)
				}
			}
			check := func(want [7]int) {
				t.Helper()
				var got [7]int
				if err := db.QueryRow(`SELECT attempts,results,consumption_links,result_bodies,publication_links,bodies,compressed_bytes FROM source_storage_usage`).Scan(&got[0], &got[1], &got[2], &got[3], &got[4], &got[5], &got[6]); err != nil {
					t.Fatal(err)
				}
				if got != want {
					t.Fatalf("usage=%v want=%v", got, want)
				}
				var journal int
				if err := db.QueryRow(`SELECT count(*) FROM publication_journal WHERE digest='journal'`).Scan(&journal); err != nil || journal != 1 {
					t.Fatalf("journal=%d: %v", journal, err)
				}
			}
			check([7]int{1, 1, 1, 1, 1, 1, 2})
			if mode == "group" {
				if n, err := CleanupSourceHistory(context.Background(), db, time.UnixMilli(2592000000)); err != nil || n != 5 {
					t.Fatalf("group cleanup=%d: %v", n, err)
				}
				check([7]int{0, 0, 0, 0, 0, 1, 2})
				if n, err := CleanupSourceHistory(context.Background(), db, time.UnixMilli(2592000001)); err != nil || n != 1 {
					t.Fatalf("body cleanup=%d: %v", n, err)
				}
				check([7]int{})
			} else {
				if n, err := ReclaimSourceHistory(context.Background(), db, time.UnixMilli(300001)); err != nil || n != 3 {
					t.Fatalf("digest reclaim=%d: %v", n, err)
				}
				check([7]int{1, 1, 1, 1, 0, 0, 0})
				var state string
				var detached bool
				if err := db.QueryRow(`SELECT availability,digest IS NULL FROM source_result_bodies`).Scan(&state, &detached); err != nil || state != "evicted" || !detached {
					t.Fatalf("detach=%s %v: %v", state, detached, err)
				}
			}
		})
	}
}

func TestSourceHistoryInvalidReferencesLeaveEvidenceUnchanged(t *testing.T) {
	db := historyBoundsFixture(t)
	for _, q := range []string{`INSERT INTO source_result_attempts VALUES('r','a')`, boundsResultBody, boundsPublication} {
		if _, err := db.Exec(q); err != nil {
			t.Fatal(err)
		}
	}
	for _, tc := range []struct{ name, q string }{
		{"consumption result", `INSERT INTO source_result_attempts VALUES('missing','a')`},
		{"consumption attempt", `INSERT INTO source_result_attempts VALUES('r','missing')`},
		{"result coordinator", `INSERT INTO source_results(result_id,fetch_group_id,coordinator_id,source_id,region_id,operator_id,round_id,parser_version,started_at,expires_at) VALUES('bad','g','missing','official','mykolaiv','mykolaivoblenergo','round','v1',0,2592000000)`},
		{"body result", strings.Replace(boundsResultBody, "VALUES('r',", "VALUES('missing',", 1)},
		{"body attempt", strings.Replace(boundsResultBody, "'a',zeroblob", "'missing',zeroblob", 1)},
		{"body digest", strings.Replace(boundsResultBody, "zeroblob(32)", "randomblob(32)", 1)},
		{"publication result", strings.Replace(boundsPublication, "SELECT 'r',", "SELECT 'missing',", 1)},
		{"publication journal", strings.Replace(boundsPublication, "'r',seq,", "'r',seq+100,", 1)},
		{"publication endpoint", strings.Replace(boundsPublication, "'gpv'", "'active'", 1)},
		{"publication attempt", strings.Replace(boundsPublication, "'a',zeroblob", "'missing',zeroblob", 1)},
		{"publication digest", strings.Replace(boundsPublication, "zeroblob(32)", "randomblob(32)", 1)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := db.Exec(tc.q); err == nil {
				t.Fatal("invalid reference admitted")
			}
			var total int
			if err := db.QueryRow(`SELECT attempts+results+consumption_links+result_bodies+publication_links+bodies+compressed_bytes FROM source_storage_usage`).Scan(&total); err != nil || total != 8 {
				t.Fatalf("usage=%d: %v", total, err)
			}
		})
	}
}
