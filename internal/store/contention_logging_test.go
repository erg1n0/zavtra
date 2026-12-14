package store_test

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"testing"
	"testing/synctest"
	"time"

	"energy-mk/internal/apperr"
	"energy-mk/internal/logging"
	"energy-mk/internal/store"
	tursogo "turso.tech/database/tursogo"
)

func TestTransactionContentionClass(t *testing.T) {
	for _, tc := range []struct {
		cause error
		class string
	}{
		{tursogo.ErrTursoBusy, "busy"},
		{apperr.ErrLeaseLost, "lease_lost"},
		{errors.New("turso: database is busy"), "internal"},
		{tursogo.ErrTursoGeneric, "internal"},
		{context.Canceled, "canceled"},
		{context.DeadlineExceeded, "deadline_exceeded"},
	} {
		transactionMatrix(t, tc.class, func(t *testing.T, level, format string) txReport {
			db := sql.OpenDB(&faultConn{begin: fmt.Errorf("private-canary: %w", tc.cause)})
			defer db.Close()
			var buf bytes.Buffer
			log, err := logging.New(&buf, level, format)
			if err != nil {
				t.Fatal(err)
			}
			err = store.WithTx(logging.WithLogger(t.Context(), log), db, func(*sql.Tx) error { panic("unexpected callback") })
			if !errors.Is(err, tc.cause) || bytes.Contains(buf.Bytes(), []byte("private-canary")) {
				t.Fatal("error identity or redaction")
			}
			return txReport{output: buf.String(), stage: "begin", outcome: "failed", class: tc.class}
		})
	}
}

func TestTransactionPoolWait(t *testing.T) {
	transactionMatrix(t, "timeout", func(t *testing.T, level, format string) txReport {
		var buf bytes.Buffer
		synctest.Test(t, func(t *testing.T) {
			db := sql.OpenDB(&faultConn{})
			defer db.Close()
			db.SetMaxOpenConns(1)
			conn, err := db.Conn(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			defer conn.Close()
			log, err := logging.New(&buf, level, format)
			if err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithTimeout(logging.WithLogger(t.Context(), log), 23*time.Millisecond)
			defer cancel()
			err = store.WithTx(ctx, db, func(*sql.Tx) error { panic("unexpected callback") })
			if !errors.Is(err, context.DeadlineExceeded) || db.Stats().WaitCount != 1 {
				t.Fatal("expected pool timeout")
			}
		})
		return txReport{output: buf.String(), stage: "acquire", outcome: "failed", class: "deadline_exceeded", poolTimeout: true}
	})
}
