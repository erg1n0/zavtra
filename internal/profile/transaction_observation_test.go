package profile

import (
	"bytes"
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"testing"

	"energy-mk/internal/logging"
	"energy-mk/internal/store"
)

// A private connector makes rollback failures observable and lets the test
// reclaim the deliberately unclosed transaction after callback panic.
type policyConn struct {
	driver.Conn
	begin, commit, rollback error
	rollbacks               int
}

func (c *policyConn) Driver() driver.Driver                        { return nil }
func (c *policyConn) Connect(context.Context) (driver.Conn, error) { return c, nil }
func (c *policyConn) Close() error                                 { return nil }
func (c *policyConn) Begin() (driver.Tx, error) {
	if c.begin != nil {
		return nil, c.begin
	}
	return c, nil
}
func (c *policyConn) Commit() error   { return c.commit }
func (c *policyConn) Rollback() error { c.rollbacks++; return c.rollback }

type policyWriter struct {
	bytes.Buffer
	db   *sql.DB
	held bool
}

func (w *policyWriter) Write(p []byte) (int, error) {
	w.held = w.held || w.db.Stats().InUse != 0
	return w.Buffer.Write(p)
}

func TestPolicyTransactionObservation(t *testing.T) {
	for _, mode := range []string{"begin", "callback", "rollback", "commit", "success", "borrowed", "panic"} {
		t.Run(mode, func(t *testing.T) {
			primary := errors.New("private-primary")
			c := &policyConn{}
			db := sql.OpenDB(c)
			defer db.Close()
			out := &policyWriter{db: db}
			log, err := logging.New(out, "debug", "json")
			if err != nil {
				t.Fatal(err)
			}
			ctx := logging.WithLogger(context.Background(), log)
			s, err := New(db, Options{})
			if err != nil {
				t.Fatal(err)
			}
			stage, outcome, operation := mode, "failed", "profile_policy"
			wantErr := primary
			var callback error
			switch mode {
			case "begin":
				c.begin = primary
			case "callback":
				callback = primary
			case "rollback":
				stage, callback, c.rollback = "callback", primary, errors.New("private-secondary")
			case "commit":
				c.commit = primary
			case "success", "borrowed":
				stage, outcome, wantErr = "commit", "committed", nil
			}
			fn := func(bound *Service) error {
				if mode == "panic" {
					panic(primary)
				}
				return callback
			}
			switch mode {
			case "borrowed":
				operation = "transaction"
				err = store.WithTx(ctx, db, func(tx *sql.Tx) error { return s.WithTx(tx).transactPolicy(ctx, fn) })
			case "panic":
				var owned *sql.Tx
				var caught any
				func() {
					defer func() { caught = recover() }()
					_ = s.transactPolicy(ctx, func(bound *Service) error { owned = bound.db.(txDB).tx; return fn(bound) })
				}()
				if owned == nil {
					t.Fatal("callback not reached")
				}
				defer owned.Rollback()
				if caught != primary || c.rollbacks != 0 || out.Len() != 0 || db.Stats().InUse != 1 {
					t.Fatal("panic swallowed or cleanup/summary invented")
				}
				return
			default:
				err = s.transactPolicy(ctx, fn)
			}
			if !errors.Is(err, wantErr) || mode == "rollback" && err != primary || out.held || bytes.Contains(out.Bytes(), []byte("private-")) {
				t.Fatal("changed error, redaction or release ordering")
			}
			dec := json.NewDecoder(&out.Buffer)
			var summaries, warnings int
			for dec.More() {
				var r map[string]any
				if err := dec.Decode(&r); err != nil {
					t.Fatal(err)
				}
				switch r["level"] {
				case "DEBUG":
					summaries++
					if r["msg"] != "database transaction" || r["stage"] != stage || r["operation"] != operation || r["outcome"] != outcome || mode == "callback" && r["rollback"] != "rolled_back" || mode == "rollback" && r["rollback"] != "failed" || mode == "commit" && r["rollback"] != nil {
						t.Fatalf("unexpected summary %v", r)
					}
				case "WARN":
					warnings++
					if r["stage"] != "rollback" {
						t.Fatalf("unexpected warning %v", r)
					}
				default:
					t.Fatal("unexpected primary report")
				}
			}
			wantWarnings := 0
			if mode == "rollback" {
				wantWarnings = 1
			}
			if summaries != 1 || warnings != wantWarnings {
				t.Fatalf("summaries=%d warnings=%d", summaries, warnings)
			}
		})
	}
}
