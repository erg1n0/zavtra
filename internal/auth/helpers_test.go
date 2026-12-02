package auth_test

import (
	"context"
	"database/sql"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"energy-mk/internal/auth"
	"energy-mk/internal/clock"
	"energy-mk/internal/store"
)

var testParams = auth.Params{Memory: 8 * 1024, Iterations: 2, Parallelism: 1, SaltLength: 16, KeyLength: 32}

const testPassword = "correct-horse-battery-staple"

var testNow = time.Date(2026, 11, 17, 9, 30, 0, 0, time.UTC)

type harness struct {
	service *auth.Service
	db      *sql.DB
	clock   *clock.FakeClock
	mu      sync.Mutex
	secrets map[string]string
}

func openTestDB(t *testing.T) *sql.DB {
	t.Helper()
	db, err := store.Open(context.Background(), filepath.Join(t.TempDir(), "auth.db"))
	if err != nil {
		t.Fatalf("open database: %v", err)
	}
	t.Cleanup(func() {
		if err := db.Close(); err != nil {
			t.Errorf("close database: %v", err)
		}
	})
	return db
}

func newHarness(t *testing.T) *harness {
	t.Helper()
	db := openTestDB(t)
	fake := clock.NewFakeClock(testNow)
	service, err := auth.New(auth.Config{
		DB:                db,
		Clock:             fake,
		SessionKey:        []byte("session-key-material-for-tests-0123456789"),
		TOTPEncryptionKey: []byte("totp-encryption-key-material-for-tests-0123456789"),
		Params:            testParams,
		LockoutThreshold:  3,
		LockoutDuration:   10 * time.Minute,
	})
	if err != nil {
		t.Fatalf("new service: %v", err)
	}
	return &harness{service: service, db: db, clock: fake, secrets: map[string]string{}}
}

// provision creates an administrator and, when enroll is true, completes TOTP
// enrollment through the public login flow, returning the session and the
// one-time recovery codes.
func (h *harness) provision(t *testing.T, username string) auth.Enrollment {
	t.Helper()
	enrollment, err := h.service.Provision(context.Background(), username, []byte(testPassword))
	if err != nil {
		t.Fatalf("provision %s: %v", username, err)
	}
	h.mu.Lock()
	h.secrets[username] = enrollment.TOTPSecret
	h.mu.Unlock()
	return enrollment
}

func (h *harness) login(t *testing.T, username, password string) (auth.LoginResult, error) {
	t.Helper()
	code, err := auth.TOTPCodeAt(h.provisionedSecret(t, username), h.clock.Now())
	if err != nil {
		t.Fatalf("totp code: %v", err)
	}
	return h.service.Authenticate(context.Background(), auth.Credentials{
		Username: username,
		Password: []byte(password),
		TOTPCode: code,
	})
}

// provisionedSecret keeps the enrollment secret of each provisioned username
// so tests can produce current codes.
func (h *harness) provisionedSecret(t *testing.T, username string) string {
	t.Helper()
	h.mu.Lock()
	defer h.mu.Unlock()
	secret, ok := h.secrets[username]
	if !ok {
		t.Fatalf("no enrollment secret for %q", username)
	}
	return secret
}

// advanceWithActivity advances the fake clock in steps shorter than the idle
// timeout, validating token after every step so its idle window slides the way
// real request activity would. It fails the test if the session drops.
func (h *harness) advanceWithActivity(t *testing.T, token string, d time.Duration) {
	t.Helper()
	const step = 20 * time.Minute
	for d > 0 {
		next := min(step, d)
		h.clock.Advance(next)
		d -= next
		if _, err := h.service.ValidateSession(context.Background(), token); err != nil {
			t.Fatalf("active session rejected after %s: %v", next, err)
		}
	}
}
