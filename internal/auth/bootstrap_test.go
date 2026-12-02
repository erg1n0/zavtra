package auth_test

import (
	"bytes"
	"context"
	"encoding/base32"
	"errors"
	"strings"
	"testing"

	"energy-mk/internal/auth"
)

func TestFreshDeploymentHasNoAdministrator(t *testing.T) {
	h := newHarness(t)
	var count int
	if err := h.db.QueryRow(`SELECT COUNT(*) FROM admin_users`).Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count != 0 {
		t.Fatalf("fresh database contains %d administrator accounts", count)
	}
	_, err := h.service.Authenticate(context.Background(), auth.Credentials{
		Username: "admin",
		Password: []byte("admin"),
	})
	if !errors.Is(err, auth.ErrInvalidCredentials) {
		t.Fatalf("default credentials authenticate: %v", err)
	}
}

func TestProvisionStoresOnlySaltedHashAndEncryptedTOTPSecret(t *testing.T) {
	h := newHarness(t)
	enrollment := h.provision(t, "operator")
	if enrollment.Username != "operator" || enrollment.OtpauthURL == "" {
		t.Fatalf("enrollment = %+v", enrollment)
	}
	if _, err := base32.StdEncoding.WithPadding(base32.NoPadding).DecodeString(enrollment.TOTPSecret); err != nil {
		t.Fatalf("enrollment secret is not base32: %v", err)
	}

	var storedHash string
	var storedSecret []byte
	if err := h.db.QueryRow(`SELECT password_hash, totp_secret_encrypted FROM admin_users WHERE username='operator'`).
		Scan(&storedHash, &storedSecret); err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(storedHash, "$argon2id$") {
		t.Fatalf("stored credential = %q, want argon2id", storedHash)
	}
	if strings.Contains(storedHash, testPassword) {
		t.Fatal("stored credential contains the plaintext password")
	}
	if bytes.Contains(storedSecret, []byte(enrollment.TOTPSecret)) {
		t.Fatal("TOTP secret is stored in plaintext")
	}
	if len(storedSecret) == 0 {
		t.Fatal("TOTP secret was not stored")
	}
	ok, err := auth.VerifyPassword(storedHash, []byte(testPassword))
	if err != nil || !ok {
		t.Fatalf("stored hash does not verify the operator password: ok=%v err=%v", ok, err)
	}
}

func TestProvisionRefusesASecondAdministratorAndWeakPasswords(t *testing.T) {
	h := newHarness(t)
	if _, err := h.service.Provision(context.Background(), "operator", []byte("short")); err == nil {
		t.Fatal("short password accepted")
	}
	if _, err := h.service.Provision(context.Background(), "", []byte(testPassword)); err == nil {
		t.Fatal("empty username accepted")
	}
	h.provision(t, "operator")
	if _, err := h.service.Provision(context.Background(), "intruder", []byte(testPassword)); !errors.Is(err, auth.ErrAlreadyProvisioned) {
		t.Fatalf("second provision error = %v, want ErrAlreadyProvisioned", err)
	}
	var count int
	if err := h.db.QueryRow(`SELECT COUNT(*) FROM admin_users`).Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count != 1 {
		t.Fatalf("administrators = %d, want 1", count)
	}
}

func TestProvisionAuditsBootstrapWithoutSecrets(t *testing.T) {
	h := newHarness(t)
	enrollment := h.provision(t, "operator")
	var action, outcome, actor string
	if err := h.db.QueryRow(`SELECT actor, action, outcome FROM audit_log`).Scan(&actor, &action, &outcome); err != nil {
		t.Fatal(err)
	}
	if action != "auth.bootstrap" || outcome != "success" || actor == "" {
		t.Fatalf("audit = actor %q action %q outcome %q", actor, action, outcome)
	}
	rows, err := h.db.Query(`SELECT actor, action, outcome FROM audit_log`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	for rows.Next() {
		var row [3]string
		if err := rows.Scan(&row[0], &row[1], &row[2]); err != nil {
			t.Fatal(err)
		}
		for _, value := range row {
			if strings.Contains(value, testPassword) || strings.Contains(value, enrollment.TOTPSecret) {
				t.Fatalf("audit row leaks a secret: %q", row)
			}
		}
	}
}

func TestBootstrapReadsThePasswordFromTheOperator(t *testing.T) {
	db := openTestDB(t)
	t.Setenv("ENERGYMK_TOTP_ENCRYPTION_KEY", "totp-encryption-key-material-for-tests-0123456789")
	var out bytes.Buffer
	err := auth.BootstrapWithIO(context.Background(), db, "operator",
		strings.NewReader(testPassword+"\n"), &out, testParams)
	if err != nil {
		t.Fatalf("bootstrap: %v", err)
	}
	if !strings.Contains(out.String(), "otpauth://totp/") {
		t.Fatalf("bootstrap did not show the enrollment URI: %q", out.String())
	}
	if strings.Contains(out.String(), testPassword) {
		t.Fatal("bootstrap echoed the password")
	}
	var count int
	if err := db.QueryRow(`SELECT COUNT(*) FROM admin_users`).Scan(&count); err != nil || count != 1 {
		t.Fatalf("administrators = %d: %v", count, err)
	}
}
