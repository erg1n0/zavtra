package auth_test

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"log/slog"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"energy-mk/internal/auth"
	"energy-mk/internal/clock"
	"energy-mk/internal/logging"
	"energy-mk/internal/store"
)

// newFaultService builds a service backed by a disposable database and a
// capture logger so tests can assert the exact operational record surface.
func newFaultService(t *testing.T) (*auth.Service, *sql.DB, *clock.FakeClock, *bytes.Buffer) {
	t.Helper()
	db, err := store.Open(context.Background(), filepath.Join(t.TempDir(), "auth-faults.db"))
	if err != nil {
		t.Fatalf("open database: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	fake := clock.NewFakeClock(testNow)
	var logs bytes.Buffer
	service, err := auth.New(auth.Config{
		DB:                db,
		Clock:             fake,
		SessionKey:        []byte("session-key-material-for-tests-0123456789"),
		TOTPEncryptionKey: []byte("totp-encryption-key-material-for-tests-0123456789"),
		Params:            testParams,
		LockoutThreshold:  3,
		LockoutDuration:   10 * time.Minute,
		Logger:            slog.New(slog.NewJSONHandler(&logs, nil)),
	})
	if err != nil {
		t.Fatalf("new service: %v", err)
	}
	return service, db, fake, &logs
}

func provisionAndLogin(t *testing.T, service *auth.Service, fake *clock.FakeClock) auth.LoginResult {
	t.Helper()
	enrollment, err := service.Provision(context.Background(), "operator", []byte(testPassword))
	if err != nil {
		t.Fatalf("provision: %v", err)
	}
	login := func() auth.LoginResult {
		code, err := auth.TOTPCodeAt(enrollment.TOTPSecret, fake.Now())
		if err != nil {
			t.Fatalf("totp code: %v", err)
		}
		result, err := service.Authenticate(context.Background(), auth.Credentials{
			Username: "operator",
			Password: []byte(testPassword),
			TOTPCode: code,
		})
		if err != nil {
			t.Fatalf("authenticate: %v", err)
		}
		return result
	}
	return login()
}

// singleLogRecord decodes the one JSON record a fault is expected to emit.
func singleLogRecord(t *testing.T, raw string) map[string]any {
	t.Helper()
	lines := strings.Split(strings.TrimSpace(raw), "\n")
	if len(lines) != 1 {
		t.Fatalf("log records = %d, want exactly 1: %q", len(lines), raw)
	}
	var record map[string]any
	if err := json.Unmarshal([]byte(lines[0]), &record); err != nil {
		t.Fatalf("decode log record: %v: %q", err, raw)
	}
	return record
}

func requireRecordField(t *testing.T, record map[string]any, key, want string) {
	t.Helper()
	got, ok := record[key]
	if !ok {
		t.Fatalf("log record missing %q: %v", key, record)
	}
	if got != want {
		t.Fatalf("log record %q = %v, want %q", key, got, want)
	}
}

func TestValidateSessionStorageFaultLogsOnce(t *testing.T) {
	service, db, fake, logs := newFaultService(t)
	session := provisionAndLogin(t, service, fake)
	logs.Reset()

	if _, err := db.ExecContext(context.Background(), "DROP TABLE sessions"); err != nil {
		t.Fatalf("drop sessions table: %v", err)
	}
	_, err := service.ValidateSession(context.Background(), session.SessionToken)
	if !errors.Is(err, auth.ErrInternalFault) {
		t.Fatalf("ValidateSession error = %v, want ErrInternalFault", err)
	}

	raw := logs.String()
	record := singleLogRecord(t, raw)
	requireRecordField(t, record, "msg", logging.MsgInternalAuthFault)
	requireRecordField(t, record, "component", "auth")
	requireRecordField(t, record, "stage", "session")
	requireRecordField(t, record, "action", "session.validate")
	requireRecordField(t, record, "error_class", "internal")
	if strings.Contains(raw, "no such table") {
		t.Fatalf("raw storage error leaked into the record: %q", raw)
	}
}

func TestLogoutAuditFaultLogsOnce(t *testing.T) {
	service, db, fake, logs := newFaultService(t)
	session := provisionAndLogin(t, service, fake)
	logs.Reset()

	if _, err := db.ExecContext(context.Background(), "DROP TABLE audit_log"); err != nil {
		t.Fatalf("drop audit table: %v", err)
	}
	err := service.Logout(context.Background(), session.SessionToken)
	if !errors.Is(err, auth.ErrInternalFault) {
		t.Fatalf("Logout error = %v, want ErrInternalFault", err)
	}

	raw := logs.String()
	record := singleLogRecord(t, raw)
	requireRecordField(t, record, "msg", logging.MsgInternalStorageFault)
	requireRecordField(t, record, "component", "auth")
	requireRecordField(t, record, "stage", "audit")
	requireRecordField(t, record, "action", "session.logout")
	requireRecordField(t, record, "error_class", "internal")
	if strings.Contains(raw, "no such table") {
		t.Fatalf("raw storage error leaked into the record: %q", raw)
	}
}

func TestOrdinarySessionOutcomesStayQuiet(t *testing.T) {
	service, _, fake, logs := newFaultService(t)

	if _, err := service.ValidateSession(context.Background(), ""); !errors.Is(err, auth.ErrNoSession) {
		t.Fatalf("empty token error = %v, want ErrNoSession", err)
	}
	if _, err := service.ValidateSession(context.Background(), "not-a-real-session-token"); !errors.Is(err, auth.ErrNoSession) {
		t.Fatalf("unknown token error = %v, want ErrNoSession", err)
	}

	first := provisionAndLogin(t, service, fake)
	if err := service.VerifyCSRF(auth.Session{CSRFToken: first.CSRFToken}, "wrong-token"); !errors.Is(err, auth.ErrCSRF) {
		t.Fatalf("csrf error = %v, want ErrCSRF", err)
	}

	// A successful logout then a replayed token is an ordinary revocation.
	if err := service.Logout(context.Background(), first.SessionToken); err != nil {
		t.Fatalf("logout: %v", err)
	}
	if _, err := service.ValidateSession(context.Background(), first.SessionToken); !errors.Is(err, auth.ErrNoSession) {
		t.Fatalf("revoked token error = %v, want ErrNoSession", err)
	}

	// A fresh session past the absolute lifetime is an ordinary expiry. It
	// uses its own service so the administrator is provisioned only once.
	expiryService, _, expiryClock, expiryLogs := newFaultService(t)
	second := provisionAndLogin(t, expiryService, expiryClock)
	expiryClock.Advance(auth.DefaultAbsoluteTimeout + time.Minute)
	if _, err := expiryService.ValidateSession(context.Background(), second.SessionToken); !errors.Is(err, auth.ErrSessionExpired) {
		t.Fatalf("expired token error = %v, want ErrSessionExpired", err)
	}
	if expiryLogs.Len() != 0 {
		t.Fatalf("expiry emitted operational records: %q", expiryLogs.String())
	}

	if logs.Len() != 0 {
		t.Fatalf("ordinary outcomes emitted operational records: %q", logs.String())
	}
}
