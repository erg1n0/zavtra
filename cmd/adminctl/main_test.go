package main

import (
	"context"
	"database/sql"
	"errors"
	"io"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"energy-mk/internal/auth"
	"energy-mk/internal/clock"
	"energy-mk/internal/config"
	"energy-mk/internal/logging"
	"energy-mk/internal/store"
)

const (
	cliOldPassword = "old-operator-password-value"
	cliNewPassword = "new-operator-password-value"
)

var cliParams = auth.Params{Memory: 8 * 1024, Iterations: 2, Parallelism: 1, SaltLength: 16, KeyLength: 32}

func TestRunRejectsUnknownCommandAndMissingUsername(t *testing.T) {
	var stderr strings.Builder
	if code := run(context.Background(), []string{"register"}, nil, strings.NewReader(""), &strings.Builder{}, &stderr, Dependencies{}); code != 2 {
		t.Fatalf("unknown command exit = %d, want 2", code)
	}
	stderr.Reset()
	if code := run(context.Background(), []string{"bootstrap"}, nil, strings.NewReader(""), &strings.Builder{}, &stderr, Dependencies{}); code != 2 {
		t.Fatalf("missing username exit = %d, want 2", code)
	}
	if !strings.Contains(stderr.String(), "-username") {
		t.Fatalf("usage does not mention -username: %q", stderr.String())
	}
	stderr.Reset()
	if code := run(context.Background(), []string{"password"}, nil, strings.NewReader(""), &strings.Builder{}, &stderr, Dependencies{}); code != 2 {
		t.Fatalf("password without username exit = %d, want 2", code)
	}
	if !strings.Contains(stderr.String(), "-username") {
		t.Fatalf("password usage does not mention -username: %q", stderr.String())
	}
}

func TestBootstrapRequiresAWiredHook(t *testing.T) {
	var stderr strings.Builder
	env := map[string]string{config.EnvDBPath: filepath.Join(t.TempDir(), "admin.db")}
	code := run(context.Background(), []string{"bootstrap", "-username", "operator"}, lookup(env), strings.NewReader(""), &strings.Builder{}, &stderr, Dependencies{})
	if code != 1 {
		t.Fatalf("exit = %d, want 1", code)
	}
	if !strings.Contains(stderr.String(), "not available") {
		t.Fatalf("stderr = %q", stderr.String())
	}
}

func TestBootstrapOpensMigratedDatabaseAndCallsHook(t *testing.T) {
	env := map[string]string{config.EnvDBPath: filepath.Join(t.TempDir(), "admin.db")}
	var gotUsername string
	var migrations int
	hook := func(ctx context.Context, db *sql.DB, username string) error {
		gotUsername = username
		return db.QueryRowContext(ctx, `SELECT COUNT(*) FROM schema_migrations`).Scan(&migrations)
	}
	code := run(context.Background(), []string{"bootstrap", "-username", "operator"}, lookup(env), strings.NewReader(""), &strings.Builder{}, &strings.Builder{}, Dependencies{Bootstrap: hook})
	if code != 0 {
		t.Fatalf("exit = %d, want 0", code)
	}
	if gotUsername != "operator" {
		t.Fatalf("hook username = %q", gotUsername)
	}
	if migrations == 0 {
		t.Fatal("hook received an unmigrated database")
	}
}

func TestBootstrapContextAndStoreOpenCarryConfiguredLogger(t *testing.T) {
	env := map[string]string{
		config.EnvDBPath:   filepath.Join(t.TempDir(), "admin.db"),
		config.EnvLogLevel: "debug",
	}
	var hookCtx context.Context
	hook := func(ctx context.Context, _ *sql.DB, _ string) error {
		hookCtx = ctx
		return nil
	}
	var stderr strings.Builder
	code := run(context.Background(), []string{"bootstrap", "-username", "operator"}, lookup(env),
		strings.NewReader(""), &strings.Builder{}, &stderr, Dependencies{Bootstrap: hook})
	if code != 0 {
		t.Fatalf("exit = %d, want 0; stderr = %q", code, stderr.String())
	}
	if hookCtx == nil {
		t.Fatal("bootstrap hook did not receive a context")
	}
	log := logging.PersistenceLogger(hookCtx, nil)
	if log == nil {
		t.Fatal("bootstrap context lacks the configured logger")
	}
	log.DebugContext(hookCtx, "admin-context-logger-canary", "component", "test")
	if !strings.Contains(stderr.String(), "admin-context-logger-canary") {
		t.Fatalf("hook logger does not target the configured stream: %q", stderr.String())
	}
	if !strings.Contains(stderr.String(), "database initialization") {
		t.Fatalf("store.Open was not wired with the configured logger: %q", stderr.String())
	}
}

func TestPasswordContextCarriesConfiguredLogger(t *testing.T) {
	env := map[string]string{
		config.EnvDBPath:   filepath.Join(t.TempDir(), "admin.db"),
		config.EnvLogLevel: "debug",
	}
	var hookCtx context.Context
	hook := func(ctx context.Context, _ *sql.DB, _ string, _ io.Reader, _ io.Writer) error {
		hookCtx = ctx
		return nil
	}
	var stderr strings.Builder
	code := run(context.Background(), []string{"password", "-username", "operator"}, lookup(env),
		strings.NewReader(""), &strings.Builder{}, &stderr, Dependencies{ResetPassword: hook})
	if code != 0 {
		t.Fatalf("exit = %d, want 0; stderr = %q", code, stderr.String())
	}
	if hookCtx == nil {
		t.Fatal("password hook did not receive a context")
	}
	log := logging.PersistenceLogger(hookCtx, nil)
	if log == nil {
		t.Fatal("password context lacks the configured logger")
	}
	log.DebugContext(hookCtx, "admin-context-logger-canary", "component", "test")
	if !strings.Contains(stderr.String(), "admin-context-logger-canary") {
		t.Fatalf("hook logger does not target the configured stream: %q", stderr.String())
	}
	if !strings.Contains(stderr.String(), "database initialization") {
		t.Fatalf("store.Open was not wired with the configured logger: %q", stderr.String())
	}
}

func TestHelpExitsZero(t *testing.T) {
	var stdout strings.Builder
	if code := run(context.Background(), []string{"help"}, nil, strings.NewReader(""), &stdout, &strings.Builder{}, Dependencies{}); code != 0 {
		t.Fatalf("help exit = %d, want 0", code)
	}
	if !strings.Contains(stdout.String(), "bootstrap") || !strings.Contains(stdout.String(), "password") {
		t.Fatalf("help output = %q", stdout.String())
	}
}

func TestPasswordRequiresAWiredHook(t *testing.T) {
	var stderr strings.Builder
	env := map[string]string{config.EnvDBPath: filepath.Join(t.TempDir(), "admin.db")}
	code := run(context.Background(), []string{"password", "-username", "operator"}, lookup(env), strings.NewReader(""), &strings.Builder{}, &stderr, Dependencies{})
	if code != 1 {
		t.Fatalf("exit = %d, want 1", code)
	}
	if !strings.Contains(stderr.String(), "not available") {
		t.Fatalf("stderr = %q", stderr.String())
	}
}

// cliSetup opens a disposable database, provisions one administrator, and
// completes TOTP enrollment so a session exists before the offline reset.
func cliSetup(t *testing.T, dbPath string) (*sql.DB, *auth.Service, auth.LoginResult, string) {
	t.Helper()
	t.Setenv(config.EnvSessionKey, "session-key-material-for-cli-tests-0123456789")
	t.Setenv(config.EnvTOTPEncryptionKey, "totp-encryption-key-material-for-cli-tests-0123456789")
	db, err := store.Open(context.Background(), dbPath)
	if err != nil {
		t.Fatalf("open database: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	fake := clock.NewFakeClock(time.Date(2026, 11, 30, 10, 0, 0, 0, time.UTC))
	service, err := auth.New(auth.Config{
		DB:                db,
		Clock:             fake,
		SessionKey:        []byte("session-key-material-for-cli-tests-0123456789"),
		TOTPEncryptionKey: []byte("totp-encryption-key-material-for-cli-tests-0123456789"),
		Params:            cliParams,
	})
	if err != nil {
		t.Fatalf("new service: %v", err)
	}
	enrollment, err := service.Provision(context.Background(), "operator", []byte(cliOldPassword))
	if err != nil {
		t.Fatalf("provision: %v", err)
	}
	code, err := auth.TOTPCodeAt(enrollment.TOTPSecret, fake.Now())
	if err != nil {
		t.Fatalf("totp code: %v", err)
	}
	login, err := service.Authenticate(context.Background(), auth.Credentials{
		Username: "operator", Password: []byte(cliOldPassword), TOTPCode: code,
	})
	if err != nil {
		t.Fatalf("login: %v", err)
	}
	return db, service, login, hashFor(t, db, "operator")
}

func hashFor(t *testing.T, db *sql.DB, username string) string {
	t.Helper()
	var hash string
	if err := db.QueryRow(`SELECT password_hash FROM admin_users WHERE username = ?`, username).Scan(&hash); err != nil {
		t.Fatalf("read stored hash: %v", err)
	}
	return hash
}

func auditFor(t *testing.T, db *sql.DB) int {
	t.Helper()
	var count int
	if err := db.QueryRow(`SELECT COUNT(*) FROM audit_log`).Scan(&count); err != nil {
		t.Fatalf("count audit rows: %v", err)
	}
	return count
}

// testResetHook mirrors the production wiring while using the cheap test
// Argon2id parameters.
func testResetHook(ctx context.Context, db *sql.DB, username string, in io.Reader, out io.Writer) error {
	return auth.ResetPasswordWithIO(ctx, db, username, in, out, cliParams)
}

func TestPasswordReadsFromInputAndPrintsNoCredentialMaterial(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "admin.db")
	db, service, login, oldHash := cliSetup(t, dbPath)
	env := map[string]string{config.EnvDBPath: dbPath}

	var stdout, stderr strings.Builder
	code := run(context.Background(), []string{"password", "-username", "operator"}, lookup(env),
		strings.NewReader(cliNewPassword+"\n"), &stdout, &stderr, Dependencies{ResetPassword: testResetHook})
	if code != 0 {
		t.Fatalf("exit = %d, want 0; stderr = %q", code, stderr.String())
	}
	newHash := hashFor(t, db, "operator")
	if newHash == oldHash {
		t.Fatal("password hash was not replaced")
	}
	if ok, err := auth.VerifyPassword(newHash, []byte(cliNewPassword)); err != nil || !ok {
		t.Fatalf("new password does not verify: ok=%v err=%v", ok, err)
	}
	combined := stdout.String() + stderr.String()
	for _, secret := range []string{cliNewPassword, cliOldPassword, oldHash, newHash, "$argon2id$"} {
		if strings.Contains(combined, secret) {
			t.Fatalf("command output leaks credential material: %q", combined)
		}
	}
	if _, err := service.ValidateSession(context.Background(), login.SessionToken); !errors.Is(err, auth.ErrNoSession) {
		t.Fatalf("pre-reset session error = %v, want ErrNoSession", err)
	}
}

func TestPasswordUnknownAdministratorLeavesStateUntouched(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "admin.db")
	db, service, login, oldHash := cliSetup(t, dbPath)
	env := map[string]string{config.EnvDBPath: dbPath}
	beforeAudit := auditFor(t, db)

	var stdout, stderr strings.Builder
	code := run(context.Background(), []string{"password", "-username", "no-such-operator"}, lookup(env),
		strings.NewReader(cliNewPassword+"\n"), &stdout, &stderr, Dependencies{ResetPassword: testResetHook})
	if code != 1 {
		t.Fatalf("exit = %d, want 1", code)
	}
	if !strings.Contains(stderr.String(), "does not exist") {
		t.Fatalf("stderr = %q, want a redacted not-found diagnosis", stderr.String())
	}
	if strings.Contains(stdout.String()+stderr.String(), cliNewPassword) {
		t.Fatal("output leaks the new password")
	}
	if got := hashFor(t, db, "operator"); got != oldHash {
		t.Fatal("existing administrator's hash changed")
	}
	if got := auditFor(t, db); got != beforeAudit {
		t.Fatalf("audit rows = %d, want unchanged %d", got, beforeAudit)
	}
	if _, err := service.ValidateSession(context.Background(), login.SessionToken); err != nil {
		t.Fatalf("existing session was affected: %v", err)
	}
}

func TestPasswordPolicyFailureLeavesStateUntouched(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "admin.db")
	db, service, login, oldHash := cliSetup(t, dbPath)
	env := map[string]string{config.EnvDBPath: dbPath}
	beforeAudit := auditFor(t, db)

	var stdout, stderr strings.Builder
	code := run(context.Background(), []string{"password", "-username", "operator"}, lookup(env),
		strings.NewReader("short\n"), &stdout, &stderr, Dependencies{ResetPassword: testResetHook})
	if code != 1 {
		t.Fatalf("exit = %d, want 1", code)
	}
	if !strings.Contains(stderr.String(), "minimum") {
		t.Fatalf("stderr = %q, want a redacted policy diagnosis", stderr.String())
	}
	if strings.Contains(stdout.String()+stderr.String(), "short\n") {
		t.Fatal("output leaks the rejected password")
	}
	if got := hashFor(t, db, "operator"); got != oldHash {
		t.Fatal("hash changed after a policy rejection")
	}
	if got := auditFor(t, db); got != beforeAudit {
		t.Fatalf("audit rows = %d, want unchanged %d", got, beforeAudit)
	}
	if _, err := service.ValidateSession(context.Background(), login.SessionToken); err != nil {
		t.Fatalf("session revoked by a rejected reset: %v", err)
	}
}

// TestPasswordPreconditionFailureLeavesStateUntouched models the runbook's
// backup-verification gate: if the operator's precondition check fails, the
// command must abort without changing credentials or revoking sessions.
func TestPasswordPreconditionFailureLeavesStateUntouched(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "admin.db")
	db, service, login, oldHash := cliSetup(t, dbPath)
	env := map[string]string{config.EnvDBPath: dbPath}
	beforeAudit := auditFor(t, db)

	var stdout, stderr strings.Builder
	code := run(context.Background(), []string{"password", "-username", "operator"}, lookup(env),
		strings.NewReader(cliNewPassword+"\n"), &stdout, &stderr, Dependencies{
			ResetPassword: func(ctx context.Context, db *sql.DB, username string, in io.Reader, out io.Writer) error {
				return errors.New("backup verification failed; exclusive access not established")
			},
		})
	if code != 1 {
		t.Fatalf("exit = %d, want 1", code)
	}
	if !strings.Contains(stderr.String(), "password reset failed") {
		t.Fatalf("stderr = %q, want the fixed failure message", stderr.String())
	}
	if strings.Contains(stderr.String(), "backup verification failed") {
		t.Fatalf("stderr echoed the raw precondition error: %q", stderr.String())
	}
	if strings.Contains(stdout.String()+stderr.String(), cliNewPassword) {
		t.Fatal("output leaks the new password")
	}
	if got := hashFor(t, db, "operator"); got != oldHash {
		t.Fatal("hash changed despite the failed precondition")
	}
	if got := auditFor(t, db); got != beforeAudit {
		t.Fatalf("audit rows = %d, want unchanged %d", got, beforeAudit)
	}
	if _, err := service.ValidateSession(context.Background(), login.SessionToken); err != nil {
		t.Fatalf("session revoked despite the failed precondition: %v", err)
	}
}

func lookup(env map[string]string) func(string) string {
	return func(key string) string { return env[key] }
}
