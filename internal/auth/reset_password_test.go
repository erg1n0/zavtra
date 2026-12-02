package auth_test

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"energy-mk/internal/auth"
	"energy-mk/internal/clock"
)

const resetPassword = "new-correct-horse-battery-staple"

func storedHash(t *testing.T, h *harness, username string) string {
	t.Helper()
	var hash string
	if err := h.db.QueryRow(`SELECT password_hash FROM admin_users WHERE username = ?`, username).Scan(&hash); err != nil {
		t.Fatalf("read stored hash: %v", err)
	}
	return hash
}

func storedSecondFactor(t *testing.T, h *harness) ([]byte, sql.NullInt64) {
	t.Helper()
	var secret []byte
	var step sql.NullInt64
	if err := h.db.QueryRow(`SELECT totp_secret_encrypted, last_totp_step FROM admin_users WHERE username = 'operator'`).
		Scan(&secret, &step); err != nil {
		t.Fatalf("read second factor: %v", err)
	}
	return secret, step
}

func recoveryCodeRows(t *testing.T, h *harness) []string {
	t.Helper()
	rows, err := h.db.Query(`SELECT id, code_hash, ifnull(used_at, '') FROM recovery_codes ORDER BY id`)
	if err != nil {
		t.Fatalf("read recovery codes: %v", err)
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var row [3]string
		if err := rows.Scan(&row[0], &row[1], &row[2]); err != nil {
			t.Fatalf("scan recovery code: %v", err)
		}
		out = append(out, strings.Join(row[:], "|"))
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("iterate recovery codes: %v", err)
	}
	return out
}

func auditRowCount(t *testing.T, h *harness) int {
	t.Helper()
	var count int
	if err := h.db.QueryRow(`SELECT COUNT(*) FROM audit_log`).Scan(&count); err != nil {
		t.Fatalf("count audit rows: %v", err)
	}
	return count
}

func assertAuditHasNoSecrets(t *testing.T, h *harness, secrets ...string) {
	t.Helper()
	rows, err := h.db.Query(`SELECT actor, action, outcome, ifnull(subject_ref, '') FROM audit_log`)
	if err != nil {
		t.Fatalf("read audit log: %v", err)
	}
	defer rows.Close()
	for rows.Next() {
		var row [4]string
		if err := rows.Scan(&row[0], &row[1], &row[2], &row[3]); err != nil {
			t.Fatalf("scan audit row: %v", err)
		}
		for _, value := range row {
			for _, secret := range secrets {
				if secret != "" && strings.Contains(value, secret) {
					t.Fatalf("audit row leaks credential material: %q", row)
				}
			}
		}
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("iterate audit log: %v", err)
	}
}

func TestResetPasswordReplacesHashRevokesSessionsAndPreservesSecondFactor(t *testing.T) {
	ctx := context.Background()
	h := newHarness(t)
	login := h.enroll(t, "operator")
	beforeHash := storedHash(t, h, "operator")
	beforeSecret, beforeStep := storedSecondFactor(t, h)
	beforeCodes := recoveryCodeRows(t, h)

	if err := h.service.ResetPassword(ctx, "operator", []byte(resetPassword)); err != nil {
		t.Fatalf("reset password: %v", err)
	}

	afterHash := storedHash(t, h, "operator")
	if afterHash == beforeHash {
		t.Fatal("password hash was not replaced")
	}
	if ok, err := auth.VerifyPassword(afterHash, []byte(resetPassword)); err != nil || !ok {
		t.Fatalf("new password does not verify against the stored hash: ok=%v err=%v", ok, err)
	}
	if ok, err := auth.VerifyPassword(afterHash, []byte(testPassword)); err != nil {
		t.Fatalf("verify old password: %v", err)
	} else if ok {
		t.Fatal("old password still verifies")
	}

	afterSecret, afterStep := storedSecondFactor(t, h)
	if !bytes.Equal(beforeSecret, afterSecret) {
		t.Fatal("TOTP enrollment material changed")
	}
	if beforeStep != afterStep {
		t.Fatalf("last TOTP step changed from %v to %v", beforeStep, afterStep)
	}
	if got := recoveryCodeRows(t, h); strings.Join(got, ",") != strings.Join(beforeCodes, ",") {
		t.Fatal("recovery codes changed")
	}

	var resets int
	if err := h.db.QueryRow(`SELECT COUNT(*) FROM audit_log WHERE action = 'auth.password_reset' AND outcome = 'success'`).Scan(&resets); err != nil {
		t.Fatalf("read reset audit: %v", err)
	}
	if resets != 1 {
		t.Fatalf("password reset audit entries = %d, want 1", resets)
	}

	if _, err := h.service.ValidateSession(ctx, login.SessionToken); !errors.Is(err, auth.ErrNoSession) {
		t.Fatalf("pre-reset session error = %v, want ErrNoSession", err)
	}

	h.clock.Advance(31 * time.Second)
	code, err := auth.TOTPCodeAt(h.provisionedSecret(t, "operator"), h.clock.Now())
	if err != nil {
		t.Fatalf("totp code: %v", err)
	}
	result, err := h.service.Authenticate(ctx, auth.Credentials{
		Username: "operator", Password: []byte(resetPassword), TOTPCode: code,
	})
	if err != nil {
		t.Fatalf("login with reset password: %v", err)
	}
	if result.EnrolledNow {
		t.Fatal("reset re-ran TOTP enrollment")
	}

	assertAuditHasNoSecrets(t, h, testPassword, resetPassword, beforeHash, afterHash)
}

func TestResetPasswordRejectsUnknownAdministratorWithoutChanges(t *testing.T) {
	ctx := context.Background()
	h := newHarness(t)
	login := h.enroll(t, "operator")
	beforeHash := storedHash(t, h, "operator")
	beforeAudit := auditRowCount(t, h)

	err := h.service.ResetPassword(ctx, "no-such-operator", []byte(resetPassword))
	if !errors.Is(err, auth.ErrAdminNotFound) {
		t.Fatalf("unknown administrator error = %v, want ErrAdminNotFound", err)
	}
	if strings.Contains(err.Error(), resetPassword) {
		t.Fatalf("diagnosis leaks the new password: %v", err)
	}
	if got := storedHash(t, h, "operator"); got != beforeHash {
		t.Fatal("existing administrator's hash changed")
	}
	if got := auditRowCount(t, h); got != beforeAudit {
		t.Fatalf("audit rows = %d, want unchanged %d", got, beforeAudit)
	}
	if _, err := h.service.ValidateSession(ctx, login.SessionToken); err != nil {
		t.Fatalf("existing session was affected: %v", err)
	}
}

func TestResetPasswordRejectsPasswordPolicyViolations(t *testing.T) {
	ctx := context.Background()
	h := newHarness(t)
	login := h.enroll(t, "operator")
	beforeHash := storedHash(t, h, "operator")
	beforeAudit := auditRowCount(t, h)

	err := h.service.ResetPassword(ctx, "operator", []byte("too-short"))
	if !errors.Is(err, auth.ErrPasswordPolicy) {
		t.Fatalf("weak password error = %v, want ErrPasswordPolicy", err)
	}
	if strings.Contains(err.Error(), "too-short") {
		t.Fatalf("diagnosis leaks the rejected password: %v", err)
	}
	if got := storedHash(t, h, "operator"); got != beforeHash {
		t.Fatal("hash changed after a policy rejection")
	}
	if got := auditRowCount(t, h); got != beforeAudit {
		t.Fatalf("audit rows = %d, want unchanged %d", got, beforeAudit)
	}
	if _, err := h.service.ValidateSession(ctx, login.SessionToken); err != nil {
		t.Fatalf("existing session was revoked by a rejected reset: %v", err)
	}
}

func TestResetPasswordRollsBackCompletelyOnLateFailure(t *testing.T) {
	ctx := context.Background()
	h := newHarness(t)
	login := h.enroll(t, "operator")
	beforeHash := storedHash(t, h, "operator")
	beforeAudit := auditRowCount(t, h)

	if _, err := h.db.Exec(`CREATE TRIGGER fail_password_reset BEFORE INSERT ON audit_log
		WHEN NEW.action = 'auth.password_reset'
		BEGIN SELECT RAISE(ABORT, 'simulated late failure'); END`); err != nil {
		t.Fatalf("install failure trigger: %v", err)
	}

	err := h.service.ResetPassword(ctx, "operator", []byte(resetPassword))
	if err == nil {
		t.Fatal("reset reported success despite the injected failure")
	}
	if strings.Contains(err.Error(), resetPassword) || strings.Contains(err.Error(), "$argon2id$") {
		t.Fatalf("diagnosis leaks credential material: %v", err)
	}
	if got := storedHash(t, h, "operator"); got != beforeHash {
		t.Fatal("hash changed despite the rolled-back reset")
	}
	if got := auditRowCount(t, h); got != beforeAudit {
		t.Fatalf("audit rows = %d, want unchanged %d", got, beforeAudit)
	}
	if _, err := h.service.ValidateSession(ctx, login.SessionToken); err != nil {
		t.Fatalf("session was revoked despite the rolled-back reset: %v", err)
	}
}

func TestResetPasswordReadsOnlyProtectedInput(t *testing.T) {
	ctx := context.Background()
	sessionKey := "session-key-material-for-tests-0123456789"
	totpKey := "totp-encryption-key-material-for-tests-0123456789"
	t.Setenv("ENERGYMK_SESSION_KEY", sessionKey)
	t.Setenv("ENERGYMK_TOTP_ENCRYPTION_KEY", totpKey)

	db := openTestDB(t)
	service, err := auth.New(auth.Config{
		DB:                db,
		Clock:             clock.NewFakeClock(testNow),
		SessionKey:        []byte(sessionKey),
		TOTPEncryptionKey: []byte(totpKey),
		Params:            testParams,
	})
	if err != nil {
		t.Fatalf("new service: %v", err)
	}
	if _, err := service.Provision(ctx, "operator", []byte(testPassword)); err != nil {
		t.Fatalf("provision: %v", err)
	}
	var before string
	if err := db.QueryRow(`SELECT password_hash FROM admin_users WHERE username = 'operator'`).Scan(&before); err != nil {
		t.Fatalf("read hash: %v", err)
	}

	path := filepath.Join(t.TempDir(), "reset-password")
	if err := os.WriteFile(path, []byte(resetPassword+"\n"), 0o644); err != nil {
		t.Fatalf("write password file: %v", err)
	}
	file, err := os.Open(path)
	if err != nil {
		t.Fatalf("open password file: %v", err)
	}
	defer file.Close()

	var out bytes.Buffer
	err = auth.ResetPasswordWithIO(ctx, db, "operator", file, &out, testParams)
	if err == nil {
		t.Fatal("world-readable password input was accepted")
	}
	if !strings.Contains(err.Error(), "other users") {
		t.Fatalf("error does not explain the permission requirement: %v", err)
	}
	var after string
	if err := db.QueryRow(`SELECT password_hash FROM admin_users WHERE username = 'operator'`).Scan(&after); err != nil {
		t.Fatalf("read hash: %v", err)
	}
	if after != before {
		t.Fatal("hash changed after an unprotected input was refused")
	}

	if err := os.Chmod(path, 0o600); err != nil {
		t.Fatalf("protect password file: %v", err)
	}
	if _, err := file.Seek(0, 0); err != nil {
		t.Fatalf("rewind password file: %v", err)
	}
	out.Reset()
	if err := auth.ResetPasswordWithIO(ctx, db, "operator", file, &out, testParams); err != nil {
		t.Fatalf("reset from protected input: %v", err)
	}
	if strings.Contains(out.String(), resetPassword) || strings.Contains(out.String(), "$argon2id$") {
		t.Fatalf("output leaks credential material: %q", out.String())
	}
	if ok, err := auth.VerifyPassword(after, []byte(resetPassword)); err != nil || ok {
		t.Fatalf("old hash verifies the new password: ok=%v err=%v", ok, err)
	}
}
