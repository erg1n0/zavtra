package delivery

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"log/slog"
	"path/filepath"
	"testing"

	"energy-mk/internal/identity"
	"energy-mk/internal/logging"
	"energy-mk/internal/store"
)

type workerStubSender struct{}

func (workerStubSender) Send(context.Context, SendRequest) (SendResult, error) {
	return SendResult{}, nil
}

type workerStubRecipients struct{}

func (workerStubRecipients) Recipient(context.Context, identity.UserID, string) (Recipient, error) {
	return Recipient{}, nil
}

func (workerStubRecipients) RecipientTx(context.Context, *sql.Tx, identity.UserID, string) (Recipient, error) {
	return Recipient{}, nil
}

func (workerStubRecipients) MarkBlocked(context.Context, identity.UserID) error { return nil }

// cancelOnRecord cancels the worker context as soon as the first record is
// handled, so a failing pass is observed exactly once without polling.
type cancelOnRecord struct {
	inner  slog.Handler
	cancel context.CancelFunc
}

func (h cancelOnRecord) Enabled(ctx context.Context, level slog.Level) bool {
	return h.inner.Enabled(ctx, level)
}

func (h cancelOnRecord) Handle(ctx context.Context, record slog.Record) error {
	h.cancel()
	return h.inner.Handle(ctx, record)
}

func (h cancelOnRecord) WithAttrs(attrs []slog.Attr) slog.Handler {
	return cancelOnRecord{inner: h.inner.WithAttrs(attrs), cancel: h.cancel}
}

func (h cancelOnRecord) WithGroup(name string) slog.Handler {
	return cancelOnRecord{inner: h.inner.WithGroup(name), cancel: h.cancel}
}

type alwaysFailHandler struct{}

func (alwaysFailHandler) Enabled(context.Context, slog.Level) bool { return true }
func (alwaysFailHandler) Handle(context.Context, slog.Record) error {
	return errors.New("diagnostics sink unavailable")
}
func (f alwaysFailHandler) WithAttrs([]slog.Attr) slog.Handler { return f }
func (f alwaysFailHandler) WithGroup(string) slog.Handler      { return f }

// newWorkerFailureOutbox builds an outbox around a real database, then closes
// it so the next pass fails at its first statement.
func newWorkerFailureOutbox(t *testing.T, lifecycle, diagnostics *slog.Logger) *Outbox {
	t.Helper()
	db, err := store.Open(context.Background(), filepath.Join(t.TempDir(), "delivery.db"))
	if err != nil {
		t.Fatalf("open test database: %v", err)
	}
	t.Cleanup(func() { db.Close() })
	outbox, err := NewOutbox(db, Options{
		Sender:      workerStubSender{},
		Recipients:  workerStubRecipients{},
		Logger:      lifecycle,
		Diagnostics: diagnostics,
	})
	if err != nil {
		t.Fatalf("new outbox: %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("close test database: %v", err)
	}
	return outbox
}

func decodeWorkerRecords(t *testing.T, buf *bytes.Buffer) []map[string]any {
	t.Helper()
	var records []map[string]any
	for _, line := range bytes.Split(bytes.TrimSpace(buf.Bytes()), []byte("\n")) {
		if len(bytes.TrimSpace(line)) == 0 {
			continue
		}
		var record map[string]any
		if err := json.Unmarshal(line, &record); err != nil {
			t.Fatalf("decode record %q: %v", line, err)
		}
		records = append(records, record)
	}
	return records
}

// TestWorkerPassFailureReachesGeneralDiagnosticsOnce pins the separation of
// the delivery lifecycle sink from general diagnostics: a failed worker pass
// is reported once at the owning boundary with bounded fields, while the
// filtered lifecycle logger stays empty.
func TestWorkerPassFailureReachesGeneralDiagnosticsOnce(t *testing.T) {
	var lifecycleBuf, diagnosticsBuf bytes.Buffer
	lifecycle := slog.New(slog.NewJSONHandler(&lifecycleBuf, nil))
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	diagnostics := slog.New(cancelOnRecord{
		inner:  slog.NewJSONHandler(&diagnosticsBuf, nil),
		cancel: cancel,
	})
	outbox := newWorkerFailureOutbox(t, lifecycle, diagnostics)

	outbox.worker(ctx)

	records := decodeWorkerRecords(t, &diagnosticsBuf)
	if len(records) != 1 {
		t.Fatalf("worker pass records = %d %v, want one", len(records), records)
	}
	record := records[0]
	if record["msg"] != logging.MsgServiceFailed || record["level"] != "ERROR" ||
		record["component"] != logging.ComponentDelivery || record["stage"] != "dispatch" ||
		record["operation"] != "dispatch" || record["error_class"] != "internal" {
		t.Fatalf("worker pass record = %v", record)
	}
	if lifecycleBuf.Len() != 0 {
		t.Fatalf("lifecycle sink received %q, want the worker fault kept out", lifecycleBuf.String())
	}
}

// TestWorkerPassFailureSurvivesDiagnosticsSinkFault pins that a broken
// diagnostics sink neither duplicates the record nor changes the worker loop.
func TestWorkerPassFailureSurvivesDiagnosticsSinkFault(t *testing.T) {
	var lifecycleBuf bytes.Buffer
	lifecycle := slog.New(slog.NewJSONHandler(&lifecycleBuf, nil))
	ctx, cancel := context.WithCancel(context.Background())
	diagnostics := slog.New(cancelOnRecord{inner: alwaysFailHandler{}, cancel: cancel})
	outbox := newWorkerFailureOutbox(t, lifecycle, diagnostics)

	outbox.worker(ctx)

	if lifecycleBuf.Len() != 0 {
		t.Fatalf("lifecycle sink received %q, want the worker fault kept out", lifecycleBuf.String())
	}
}
