package storetest

import (
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"maps"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func checkDiagnostics(t *testing.T, out, level, stage, class string) {
	t.Helper()
	var faults, summaries int
	for line := range strings.SplitSeq(out, "\n") {
		if !strings.HasPrefix(line, "{") {
			continue
		}
		var r map[string]any
		if err := json.Unmarshal([]byte(line), &r); err != nil {
			t.Fatal(err)
		}
		switch r["msg"] {
		case "internal storage failure":
			faults++
			if r["level"] != "ERROR" || r["component"] != "storage" || r["stage"] != stage || r["error_class"] != class {
				t.Errorf("%s: expected storage error %s/%s, got stage %v class %v", level, stage, class, r["stage"], r["error_class"])
			}
		case "database initialization":
			summaries++
			ms, ok := r["duration_ms"].(float64)
			if !ok || ms < 0 || r["outcome"] != "failed" {
				t.Error("missing failure timing or outcome")
			}
		}
	}
	want := 1
	if level == "info" {
		want = 0
	}
	if faults != 1 || summaries != want {
		t.Errorf("%s: got %d terminal faults and %d summaries", level, faults, summaries)
	}
}

// RejectedStores exercises command boundaries on private targets. The callback
// receives only the synthetic filename and logging level.
func RejectedStores(t *testing.T, run func(*testing.T, string, string) string) {
	t.Helper()
	for _, tc := range []struct {
		name, class string
		write, read byte
	}{
		{"absent", "absent", 0, 0}, {"rollback", "incompatible", 1, 1},
		{"mixed-write", "incompatible", 1, 2}, {"mixed-read", "incompatible", 2, 1},
		{"unknown", "incompatible", 3, 3}, {"truncated", "incompatible", 2, 2},
		{"unreadable", "read_write", 2, 2}, {"legacy", "legacy", 0, 0}, {"drift", "ledger", 0, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			path := filepath.Join(dir, "private-marker.db")
			switch tc.name {
			case "absent":
			case "legacy", "drift":
				var db *sql.DB
				var err error
				stmt := `CREATE TABLE schema_migrations(version TEXT PRIMARY KEY); INSERT INTO schema_migrations VALUES('001_core.sql')`
				if tc.name == "legacy" {
					db, err = sql.Open("turso", path)
				} else {
					db, err = Create(t.Context(), path)
					stmt = `UPDATE schema_migrations SET sha256=lower(hex(zeroblob(32)))`
				}
				if err != nil {
					t.Fatal(err)
				}
				_, err = db.ExecContext(t.Context(), stmt)
				if closeErr := db.Close(); err != nil || closeErr != nil {
					t.Fatal(err, closeErr)
				}
			default:
				// Empty 4096-byte SQLite database with a sqlite_schema leaf.
				page := make([]byte, 4096)
				copy(page, "SQLite format 3\x00")
				page[16], page[18], page[19] = 16, tc.write, tc.read
				page[21], page[22], page[23] = 64, 32, 32
				page[27], page[31], page[47], page[59], page[95] = 1, 1, 4, 1, 1
				page[100], page[105] = 13, 16
				if tc.name == "truncated" {
					page = page[:99]
				}
				for suffix, body := range map[string][]byte{"": page, "-wal": []byte("wal-marker"), "-shm": []byte("shm-marker")} {
					if err := os.WriteFile(path+suffix, body, 0600); err != nil {
						t.Fatal(err)
					}
				}
			}
			inventory := func() map[string][32]byte {
				entries, err := os.ReadDir(dir)
				if err != nil {
					t.Fatal(err)
				}
				files := make(map[string][32]byte)
				for _, entry := range entries {
					body, err := os.ReadFile(filepath.Join(dir, entry.Name()))
					if err != nil {
						t.Fatal(err)
					}
					files[entry.Name()] = sha256.Sum256(body)
				}
				return files
			}
			before := inventory()
			for _, level := range []string{"info", "debug", "trace"} {
				if tc.name == "unreadable" {
					if os.Geteuid() == 0 {
						t.Skip("root bypasses file permissions")
					}
					if err := os.Chmod(path, 0); err != nil {
						t.Fatal(err)
					}
				}
				out := run(t, path, level)
				if tc.name == "unreadable" {
					if err := os.Chmod(path, 0600); err != nil {
						t.Fatal(err)
					}
				}
				if !maps.Equal(before, inventory()) {
					t.Fatalf("%s: rejected store or sidecars changed", level)
				}
				stage := "open"
				if tc.class == "legacy" || tc.class == "ledger" {
					stage = "ledger"
				}
				checkDiagnostics(t, out, level, stage, tc.class)
				for _, marker := range []string{"private-marker", "test-token", "test-session-key", "test-totp-key", "private-user", "schema_migrations", "SELECT ", "wal-marker", "shm-marker", "committed"} {
					if strings.Contains(out, marker) {
						t.Fatalf("%s: unsafe diagnostic or false commit", level)
					}
				}
			}
		})
	}
}
