package privacy_test

import (
	"context"
	"strings"
	"testing"
)

func TestSchemaStoresNoContactMessageOrImageData(t *testing.T) {
	f := newFixture(t)
	for _, table := range []string{"users", "profiles", "deliveries", "audit_log"} {
		columns := tableColumns(t, f, table)
		for _, forbidden := range []string{"phone", "contact", "message_body", "message_text", "history", "address", "image", "photo_blob"} {
			for _, column := range columns {
				if strings.Contains(column.name, forbidden) {
					t.Errorf("table %s has forbidden column %q", table, column.name)
				}
			}
		}
	}

	users := tableColumns(t, f, "users")
	photo, ok := users["photo_file_id"]
	if !ok {
		t.Fatal("users.photo_file_id is missing")
	}
	if !strings.EqualFold(photo.kind, "TEXT") {
		t.Errorf("photo_file_id kind = %q, want TEXT reference", photo.kind)
	}

	for _, column := range []string{"user_id", "chat_id", "username", "display_name", "name"} {
		if _, ok := tableColumns(t, f, "audit_log")[column]; ok {
			t.Errorf("audit_log has user-identifying column %q", column)
		}
	}

	var messageTables int
	if err := f.db.QueryRow(`SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND (name LIKE '%message%' OR name LIKE '%history%')`).Scan(&messageTables); err != nil {
		t.Fatalf("inspect tables: %v", err)
	}
	if messageTables != 0 {
		t.Errorf("schema contains message/history tables: %d", messageTables)
	}
}

type columnInfo struct {
	name string
	kind string
}

func tableColumns(t *testing.T, db *fixture, table string) map[string]columnInfo {
	t.Helper()
	rows, err := db.db.QueryContext(context.Background(), `PRAGMA table_info(`+table+`)`)
	if err != nil {
		t.Fatalf("table info %s: %v", table, err)
	}
	defer rows.Close()
	columns := make(map[string]columnInfo)
	for rows.Next() {
		var (
			cid        int
			name       string
			kind       string
			notNull    int
			defaultV   any
			primaryKey int
		)
		if err := rows.Scan(&cid, &name, &kind, &notNull, &defaultV, &primaryKey); err != nil {
			t.Fatalf("scan table info %s: %v", table, err)
		}
		columns[strings.ToLower(name)] = columnInfo{name: name, kind: kind}
	}
	return columns
}
