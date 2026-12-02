package store_test

import (
	"context"
	"database/sql"
	"errors"
	"testing"

	"energy-mk/internal/store"
)

func TestWithTxCommitsAndRollsBack(t *testing.T) {
	db := openSchema(t)
	boom := errors.New("callback failed")
	for _, mode := range []string{"commit", "error", "panic"} {
		t.Run(mode, func(t *testing.T) {
			func() {
				defer func() {
					p := recover()
					if mode == "panic" {
						if p != boom {
							t.Errorf("panic = %v", p)
						}
					} else if p != nil {
						t.Errorf("unexpected panic: %v", p)
					}
				}()
				err := store.WithTx(context.Background(), db, func(tx *sql.Tx) error {
					if _, err := tx.Exec(`INSERT INTO settings(key,value,updated_at) VALUES (?,'v','now')`, mode); err != nil {
						return err
					}
					if mode == "panic" {
						panic(boom)
					}
					if mode == "error" {
						return boom
					}
					return nil
				})
				if mode == "error" && !errors.Is(err, boom) {
					t.Errorf("error = %v", err)
				}
				if mode == "commit" && err != nil {
					t.Error(err)
				}
			}()
			var count int
			if err := db.QueryRow(`SELECT count(*) FROM settings WHERE key=?`, mode).Scan(&count); err != nil {
				t.Fatal(err)
			}
			want := 0
			if mode == "commit" {
				want = 1
			}
			if count != want {
				t.Fatalf("rows = %d, want %d", count, want)
			}
		})
	}
}
