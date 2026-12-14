package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"io"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"energy-mk/internal/config"
)

// decodeBootstrap asserts exactly one fixed-schema startup event.
func decodeBootstrap(t *testing.T, raw string) map[string]string {
	t.Helper()
	lines := strings.Split(strings.TrimSuffix(raw, "\n"), "\n")
	if len(lines) != 1 {
		t.Fatalf("bootstrap output = %q, want exactly one line", raw)
	}
	var rec struct {
		Time       string `json:"time"`
		Level      string `json:"level"`
		Msg        string `json:"msg"`
		Component  string `json:"component"`
		Stage      string `json:"stage"`
		ErrorClass string `json:"error_class"`
		Field      string `json:"field"`
	}
	if err := json.Unmarshal([]byte(lines[0]), &rec); err != nil {
		t.Fatalf("bootstrap output is not JSON: %v (%q)", err, raw)
	}
	if rec.Level != "ERROR" || rec.Msg != "startup failed" || rec.Component != "adminctl" {
		t.Fatalf("bootstrap envelope = %+v", rec)
	}
	if _, err := time.Parse(time.RFC3339Nano, rec.Time); err != nil {
		t.Fatalf("bootstrap time %q is not RFC3339: %v", rec.Time, err)
	}
	return map[string]string{
		"stage": rec.Stage, "error_class": rec.ErrorClass, "field": rec.Field,
	}
}

// TestInvalidLoggingConfigurationFailsBeforeDependencyCalls proves the shared
// logging settings are validated once at entry, before storage or hooks, with
// one bounded event that never echoes the supplied value.
func TestInvalidLoggingConfigurationFailsBeforeDependencyCalls(t *testing.T) {
	const supplied = "verbose\nINJECTED"
	called := false
	env := map[string]string{
		config.EnvLogLevel: supplied,
		config.EnvDBPath:   filepath.Join(t.TempDir(), "admin.db"),
	}
	var stderr strings.Builder
	code := run(context.Background(), []string{"bootstrap", "-username", "operator"}, lookup(env),
		strings.NewReader(""), &strings.Builder{}, &stderr, Dependencies{
			Bootstrap: func(context.Context, *sql.DB, string) error {
				called = true
				return nil
			},
		})
	if code != 1 || called {
		t.Fatalf("exit = %d, hook called = %v", code, called)
	}
	rec := decodeBootstrap(t, stderr.String())
	if rec["stage"] != "config" || rec["error_class"] != "validation" || rec["field"] != config.EnvLogLevel {
		t.Fatalf("bootstrap event = %v", rec)
	}
	if strings.Contains(stderr.String(), "verbose") || strings.Contains(stderr.String(), "INJECTED") {
		t.Fatalf("bootstrap output echoed the supplied value: %q", stderr.String())
	}
}

// TestBadFlagsAreNotEchoed proves the default flag parser's raw echo is
// suppressed while the exit code is unchanged.
func TestBadFlagsAreNotEchoed(t *testing.T) {
	for _, command := range []string{"bootstrap", "password"} {
		t.Run(command, func(t *testing.T) {
			var stderr strings.Builder
			code := run(context.Background(), []string{command, "-secret-flag=SECRET"}, nil,
				strings.NewReader(""), &strings.Builder{}, &stderr, Dependencies{})
			if code != 2 {
				t.Fatalf("exit = %d, want 2", code)
			}
			if strings.Contains(stderr.String(), "SECRET") || strings.Contains(stderr.String(), "secret-flag") {
				t.Fatalf("stderr echoed the rejected flag: %q", stderr.String())
			}
			if !strings.Contains(stderr.String(), "invalid "+command+" arguments") {
				t.Fatalf("stderr = %q", stderr.String())
			}
		})
	}
}

// TestBootstrapCancellationAndFailuresAreSafe proves cancellation and a
// secret-bearing hook error produce fixed messages without the raw text or the
// username.
func TestBootstrapCancellationAndFailuresAreSafe(t *testing.T) {
	env := map[string]string{config.EnvDBPath: filepath.Join(t.TempDir(), "admin.db")}
	for _, tc := range []struct {
		name string
		err  error
		want string
	}{
		{"canceled", context.Canceled, "bootstrap cancelled"},
		{"secret", errors.New("token=SECRET"), "bootstrap administrator failed"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var stderr strings.Builder
			code := run(context.Background(), []string{"bootstrap", "-username", "operator"}, lookup(env),
				strings.NewReader(""), &strings.Builder{}, &stderr, Dependencies{
					Bootstrap: func(context.Context, *sql.DB, string) error { return tc.err },
				})
			if code != 1 {
				t.Fatalf("exit = %d, want 1", code)
			}
			if !strings.Contains(stderr.String(), tc.want) {
				t.Fatalf("stderr = %q, want %q", stderr.String(), tc.want)
			}
			if strings.Contains(stderr.String(), "SECRET") {
				t.Fatalf("stderr echoed raw error text: %q", stderr.String())
			}
		})
	}
}

// TestBootstrapSuccessDoesNotEchoUsername proves a successful run reports a
// fixed result instead of the operator-supplied name.
func TestBootstrapSuccessDoesNotEchoUsername(t *testing.T) {
	env := map[string]string{config.EnvDBPath: filepath.Join(t.TempDir(), "admin.db")}
	var stderr strings.Builder
	code := run(context.Background(), []string{"bootstrap", "-username", "operator\nINJECTED"}, lookup(env),
		strings.NewReader(""), &strings.Builder{}, &stderr, Dependencies{
			Bootstrap: func(context.Context, *sql.DB, string) error { return nil },
		})
	if code != 0 {
		t.Fatalf("exit = %d, want 0", code)
	}
	if strings.Contains(stderr.String(), "INJECTED") {
		t.Fatalf("stderr echoed the username: %q", stderr.String())
	}
	if !strings.Contains(stderr.String(), "administrator created") {
		t.Fatalf("stderr = %q", stderr.String())
	}
}

// TestCloseFailureKeepsResultAndHidesRawError proves a database close failure
// is reported with one fixed diagnostic while the command's own result and
// exit status stay unchanged and the raw close error is never written.
func TestCloseFailureKeepsResultAndHidesRawError(t *testing.T) {
	const rawClose = "close failed: operator=SECRET"
	for _, tc := range []struct {
		name       string
		command    string
		hookErr    error
		wantExit   int
		wantResult string
	}{
		{"bootstrap success", "bootstrap", nil, 0, "administrator created"},
		{"bootstrap failure", "bootstrap", errors.New("token=SECRET"), 1, "bootstrap administrator failed"},
		{"password success", "password", nil, 0, "password reset succeeded"},
		{"password failure", "password", errors.New("token=SECRET"), 1, "password reset failed"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			env := map[string]string{config.EnvDBPath: filepath.Join(t.TempDir(), "admin.db")}
			closeCalls := 0
			var stdout, stderr strings.Builder
			code := run(context.Background(), []string{tc.command, "-username", "operator"}, lookup(env),
				strings.NewReader(""), &stdout, &stderr, Dependencies{
					Bootstrap:     func(context.Context, *sql.DB, string) error { return tc.hookErr },
					ResetPassword: func(context.Context, *sql.DB, string, io.Reader, io.Writer) error { return tc.hookErr },
					CloseDB: func(closer io.Closer) error {
						closeCalls++
						if err := closer.Close(); err != nil {
							return errors.Join(err, errors.New(rawClose))
						}
						return errors.New(rawClose)
					},
				})
			if code != tc.wantExit {
				t.Fatalf("exit = %d, want %d (stderr = %q)", code, tc.wantExit, stderr.String())
			}
			if !strings.Contains(stderr.String(), tc.wantResult) {
				t.Fatalf("stderr = %q, want the command result %q", stderr.String(), tc.wantResult)
			}
			if !strings.Contains(stderr.String(), "adminctl: cannot close database") {
				t.Fatalf("stderr = %q, want the close diagnostic", stderr.String())
			}
			if strings.Contains(stderr.String(), rawClose) || strings.Contains(stderr.String(), "SECRET") {
				t.Fatalf("stderr leaked the raw close error: %q", stderr.String())
			}
			if stdout.Len() != 0 {
				t.Fatalf("stdout = %q, want no output", stdout.String())
			}
			if closeCalls != 1 {
				t.Fatalf("close calls = %d, want 1", closeCalls)
			}
		})
	}
}
