package privacy_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"strings"
	"testing"

	"energy-mk/internal/identity"
	"energy-mk/internal/logging"
	"energy-mk/internal/privacy"
)

// recordsForMessage decodes the captured JSON log lines with the given msg.
func recordsForMessage(t *testing.T, buf *bytes.Buffer, message string) []map[string]any {
	t.Helper()
	var records []map[string]any
	for _, line := range strings.Split(strings.TrimSpace(buf.String()), "\n") {
		if line == "" {
			continue
		}
		var record map[string]any
		if err := json.Unmarshal([]byte(line), &record); err != nil {
			t.Fatalf("decode record %q: %v", line, err)
		}
		if record["msg"] == message {
			records = append(records, record)
		}
	}
	return records
}

func newLoggingService(t *testing.T, f *fixture) (*privacy.Service, *bytes.Buffer) {
	t.Helper()
	buf := &bytes.Buffer{}
	svc, err := privacy.New(f.db, privacy.Options{
		Clock:        f.clock,
		Confirmation: f.sender,
		Logger:       slog.New(slog.NewJSONHandler(buf, nil)),
	})
	if err != nil {
		t.Fatalf("new logging service: %v", err)
	}
	return svc, buf
}

// TestCompleteDeletionLogsCleanupFailuresIndependently proves the post-commit
// transient-destination removal and confirmation-audit failures each produce
// their own record without changing the deletion result or confirmation
// outcome.
func TestCompleteDeletionLogsCleanupFailuresIndependently(t *testing.T) {
	f := newFixture(t)
	f.addUser(t, 7)
	if _, err := f.svc.RequestDeletion(context.Background(), identity.UserID(7)); err != nil {
		t.Fatalf("request deletion: %v", err)
	}
	for _, statement := range []string{
		`CREATE TRIGGER fail_transient_cleanup BEFORE DELETE ON transient_confirmations
		 BEGIN SELECT RAISE(ABORT, 'cleanup blocked'); END`,
		`CREATE TRIGGER fail_confirmation_audit BEFORE INSERT ON audit_log
		 WHEN NEW.action = 'user.deletion.confirm'
		 BEGIN SELECT RAISE(ABORT, 'audit blocked'); END`,
	} {
		if _, err := f.db.Exec(statement); err != nil {
			t.Fatalf("seed failure trigger: %v", err)
		}
	}

	svc, buf := newLoggingService(t, f)
	report, err := svc.CompleteDeletion(context.Background(), "admin1", identity.UserID(7))
	if err == nil {
		t.Fatal("CompleteDeletion = nil, want the joined cleanup failures")
	}
	if !report.ConfirmationSent || report.ConfirmationError != nil {
		t.Fatalf("primary confirmation outcome = %+v, want unchanged success", report)
	}
	if got := f.count(t, `SELECT COUNT(*) FROM users WHERE id=7`); got != 0 {
		t.Error("deletion rolled back after cleanup failures")
	}

	records := recordsForMessage(t, buf, logging.MsgCleanupFailed)
	if len(records) != 2 {
		t.Fatalf("cleanup records = %d, want 2", len(records))
	}
	stages := map[string]bool{}
	for _, record := range records {
		stage, _ := record["stage"].(string)
		stages[stage] = true
		for _, key := range []string{"component", "stage", "operation", "reason", "error_class"} {
			if value, ok := record[key].(string); !ok || value == "" {
				t.Errorf("cleanup record %s = %v, want a bounded value", key, record[key])
			}
		}
	}
	if !stages["cleanup"] || !stages["audit"] {
		t.Fatalf("cleanup record stages = %v, want cleanup and audit", stages)
	}
	for _, forbidden := range []string{"700", "user7", "Name 7", "cleanup blocked", "audit blocked"} {
		if strings.Contains(buf.String(), forbidden) {
			t.Errorf("cleanup log contains identifier or raw error text %q", forbidden)
		}
	}
}

type brokenCleanupHandler struct{}

func (brokenCleanupHandler) Enabled(context.Context, slog.Level) bool { return true }
func (brokenCleanupHandler) Handle(context.Context, slog.Record) error {
	return errors.New("sink failure")
}
func (h brokenCleanupHandler) WithAttrs([]slog.Attr) slog.Handler { return h }
func (h brokenCleanupHandler) WithGroup(string) slog.Handler      { return h }

func TestDeletionCleanupAndAuditIndependentOfDiagnosticSink(t *testing.T) {
	for name, logger := range map[string]*slog.Logger{
		"normal":     slog.New(slog.NewJSONHandler(&bytes.Buffer{}, nil)),
		"error-only": slog.New(slog.NewJSONHandler(&bytes.Buffer{}, &slog.HandlerOptions{Level: slog.LevelError})),
		"broken":     slog.New(brokenCleanupHandler{}),
	} {
		t.Run(name, func(t *testing.T) {
			f := newFixture(t)
			f.addUser(t, 7)
			if _, err := f.svc.RequestDeletion(context.Background(), identity.UserID(7)); err != nil {
				t.Fatal(err)
			}
			if _, err := f.db.Exec(`CREATE TRIGGER fail_transient_cleanup BEFORE DELETE ON transient_confirmations BEGIN SELECT RAISE(ABORT, 'cleanup blocked'); END`); err != nil {
				t.Fatal(err)
			}
			svc, err := privacy.New(f.db, privacy.Options{Clock: f.clock, Confirmation: f.sender, Logger: logger})
			if err != nil {
				t.Fatal(err)
			}
			report, err := svc.CompleteDeletion(context.Background(), "admin1", identity.UserID(7))
			if err == nil || !report.ConfirmationSent || report.ConfirmationError != nil {
				t.Fatalf("confirmation = %+v, cleanup error = %v", report, err)
			}
			if got := f.count(t, `SELECT COUNT(*) FROM users WHERE id=7`); got != 0 {
				t.Fatalf("deleted users remaining = %d", got)
			}
			if got := f.count(t, `SELECT COUNT(*) FROM audit_log WHERE action='user.deletion.confirm' AND outcome='sent'`); got != 1 {
				t.Fatalf("confirmation audit records = %d", got)
			}
		})
	}
}

// TestCompleteDeletionCleanupSuccessLogsNothing proves an ordinary approved
// deletion emits no cleanup record.
func TestCompleteDeletionCleanupSuccessLogsNothing(t *testing.T) {
	f := newFixture(t)
	f.addUser(t, 7)
	if _, err := f.svc.RequestDeletion(context.Background(), identity.UserID(7)); err != nil {
		t.Fatalf("request deletion: %v", err)
	}
	svc, buf := newLoggingService(t, f)
	if _, err := svc.CompleteDeletion(context.Background(), "admin1", identity.UserID(7)); err != nil {
		t.Fatalf("complete deletion: %v", err)
	}
	if got := recordsForMessage(t, buf, logging.MsgCleanupFailed); len(got) != 0 {
		t.Fatalf("cleanup records = %d, want 0", len(got))
	}
	if strings.TrimSpace(buf.String()) != "" {
		t.Fatalf("ordinary deletion logged output: %s", buf.String())
	}
}
