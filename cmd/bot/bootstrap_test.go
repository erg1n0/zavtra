package main

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"strings"
	"testing"
	"time"

	"energy-mk/internal/apperr"
	"energy-mk/internal/config"
)

// bootstrapRecord is the decoded fixed-schema startup failure event.
type bootstrapRecord struct {
	Time       string `json:"time"`
	Level      string `json:"level"`
	Msg        string `json:"msg"`
	Component  string `json:"component"`
	Stage      string `json:"stage"`
	ErrorClass string `json:"error_class"`
	Field      string `json:"field"`
}

// decodeBootstrap asserts exactly one JSON line and returns its bounded fields.
func decodeBootstrap(t *testing.T, raw string) bootstrapRecord {
	t.Helper()
	lines := strings.Split(strings.TrimSuffix(raw, "\n"), "\n")
	if len(lines) != 1 {
		t.Fatalf("bootstrap output = %q, want exactly one line", raw)
	}
	var rec bootstrapRecord
	if err := json.Unmarshal([]byte(lines[0]), &rec); err != nil {
		t.Fatalf("bootstrap output is not JSON: %v (%q)", err, raw)
	}
	if rec.Level != "ERROR" || rec.Msg != "startup failed" || rec.Component != "bot" {
		t.Fatalf("bootstrap envelope = %+v", rec)
	}
	if _, err := time.Parse(time.RFC3339Nano, rec.Time); err != nil {
		t.Fatalf("bootstrap time %q is not RFC3339: %v", rec.Time, err)
	}
	return rec
}

// TestBootstrapEmitterWritesFixedSchemaWithoutRawError proves the emitter's
// whole surface: it accepts only bounded values, writes one JSON line, and has
// no field that can carry an error string.
func TestBootstrapEmitterWritesFixedSchemaWithoutRawError(t *testing.T) {
	const secret = "telegram-secret-token-value"
	err := apperr.WrapValidation(config.EnvTelegramBotToken, errors.New("token="+secret))

	var out strings.Builder
	boot := newBootstrapEmitter(&out)
	if boot.Reported() {
		t.Fatal("new emitter already reported an event")
	}
	boot.Emit(bootstrapStageConfig, bootstrapClassOf(err), bootstrapFieldOf(err))

	rec := decodeBootstrap(t, out.String())
	if rec.Stage != "config" || rec.ErrorClass != "validation" || rec.Field != config.EnvTelegramBotToken {
		t.Fatalf("event = %+v", rec)
	}
	if !boot.Reported() {
		t.Fatal("emitter did not record the written event")
	}
	if strings.Contains(out.String(), secret) || strings.Contains(out.String(), "token=") {
		t.Fatalf("event leaked raw error text: %q", out.String())
	}
}

func TestBootstrapEmitterBoundsUntrustedValues(t *testing.T) {
	tests := []struct {
		name  string
		stage string
		class string
		field string
		want  bootstrapRecord
	}{
		{
			name:  "unknown stage and class use fixed values",
			stage: "whatever",
			class: "boom",
			want:  bootstrapRecord{Stage: "startup", ErrorClass: "unknown"},
		},
		{
			name:  "value-shaped field is dropped",
			stage: bootstrapStageLogging,
			class: bootstrapClassUnknown,
			field: "token=" + "secret",
			want:  bootstrapRecord{Stage: "logging", ErrorClass: "unknown"},
		},
		{
			name:  "bounded env name is kept",
			stage: bootstrapStageConfig,
			class: bootstrapClassValidation,
			field: config.EnvTelegramBotToken,
			want:  bootstrapRecord{Stage: "config", ErrorClass: "validation", Field: config.EnvTelegramBotToken},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var out strings.Builder
			newBootstrapEmitter(&out).Emit(tc.stage, tc.class, tc.field)
			rec := decodeBootstrap(t, out.String())
			if rec.Stage != tc.want.Stage || rec.ErrorClass != tc.want.ErrorClass || rec.Field != tc.want.Field {
				t.Fatalf("event = %+v, want %+v", rec, tc.want)
			}
		})
	}
}

// TestRunConfigFailureEmitsOneBootstrapEvent runs the real configuration
// loader with a secret-bearing environment and proves Run returns its error
// unchanged while writing exactly one fixed-schema event without the secret.
func TestRunConfigFailureEmitsOneBootstrapEvent(t *testing.T) {
	const secret = "telegram-secret-token-value"
	env := baseEnv(t)
	env[config.EnvTelegramBotToken] = secret
	delete(env, config.EnvSessionKey)

	var out strings.Builder
	deps := Dependencies{Bootstrap: newBootstrapEmitter(&out)}
	err := Run(context.Background(), envLookup(env), io.Discard, deps)
	if err == nil {
		t.Fatal("Run accepted a configuration without the session key")
	}
	var validation *apperr.ValidationError
	if !errors.As(err, &validation) || validation.Field != config.EnvSessionKey {
		t.Fatalf("Run did not return the configuration validation error: %v", err)
	}
	if !strings.Contains(err.Error(), config.EnvSessionKey) {
		t.Fatalf("returned error does not name the invalid variable: %v", err)
	}

	rec := decodeBootstrap(t, out.String())
	if rec.Stage != "config" || rec.ErrorClass != "validation" || rec.Field != config.EnvSessionKey {
		t.Fatalf("bootstrap event = %+v", rec)
	}
	if strings.Contains(out.String(), secret) {
		t.Fatalf("bootstrap output leaked the secret: %q", out.String())
	}
}

// TestRunInvalidLogFormatEmitsBootstrapBeforeWork proves an unsupported format
// fails at the entry point with one bounded event naming only the setting.
func TestRunInvalidLogFormatEmitsBootstrapBeforeWork(t *testing.T) {
	env := baseEnv(t)
	env[config.EnvLogFormat] = "yaml"

	var stderr strings.Builder
	code := run(context.Background(), envLookup(env), io.Discard, &stderr, Dependencies{Pipeline: nil})
	if code != 1 {
		t.Fatalf("exit = %d, want 1", code)
	}
	rec := decodeBootstrap(t, stderr.String())
	if rec.Stage != "config" || rec.ErrorClass != "validation" || rec.Field != config.EnvLogFormat {
		t.Fatalf("bootstrap event = %+v", rec)
	}
}

// TestRunCleanShutdownEmitsNoBootstrapEvent proves a successful start and
// clean shutdown exit zero without a bootstrap event.
func TestRunCleanShutdownEmitsNoBootstrapEvent(t *testing.T) {
	env := baseEnv(t)
	runtime := newFakeRuntime(t, http.NotFoundHandler())

	listenerCh := make(chan net.Listener, 1)
	deps := Dependencies{
		Pipeline: runtime,
		Listen: func(network, _ string) (net.Listener, error) {
			ln, err := net.Listen(network, "127.0.0.1:0")
			if err != nil {
				return nil, err
			}
			listenerCh <- ln
			return ln, nil
		},
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var stderr strings.Builder
	code := make(chan int, 1)
	go func() { code <- run(ctx, envLookup(env), io.Discard, &stderr, deps) }()

	select {
	case <-listenerCh:
	case got := <-code:
		t.Fatalf("run exited early with code %d: %s", got, stderr.String())
	case <-time.After(10 * time.Second):
		t.Fatal("listener was not created")
	}

	cancel()
	select {
	case got := <-code:
		if got != 0 {
			t.Fatalf("exit code = %d, want 0; stderr: %s", got, stderr.String())
		}
	case <-time.After(15 * time.Second):
		t.Fatal("run did not stop after cancellation")
	}
	if stderr.Len() != 0 {
		t.Fatalf("successful run wrote bootstrap output: %q", stderr.String())
	}
}

// TestRunAppliesConfiguredEncoding proves the shared logging configuration is
// read once and applied to the process logger: text format produces text
// records, not the default JSON encoding.
func TestRunAppliesConfiguredEncoding(t *testing.T) {
	env := baseEnv(t)
	env[config.EnvLogFormat] = "text"
	runtime := newFakeRuntime(t, http.NotFoundHandler())

	listenerCh := make(chan net.Listener, 1)
	deps := Dependencies{
		Pipeline: runtime,
		Listen: func(network, _ string) (net.Listener, error) {
			ln, err := net.Listen(network, "127.0.0.1:0")
			if err != nil {
				return nil, err
			}
			listenerCh <- ln
			return ln, nil
		},
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var stdout, stderr strings.Builder
	code := make(chan int, 1)
	go func() { code <- run(ctx, envLookup(env), &stdout, &stderr, deps) }()
	select {
	case <-listenerCh:
	case got := <-code:
		t.Fatalf("run exited early with code %d: %s", got, stderr.String())
	case <-time.After(10 * time.Second):
		t.Fatal("listener was not created")
	}
	cancel()
	select {
	case <-code:
	case <-time.After(15 * time.Second):
		t.Fatal("run did not stop after cancellation")
	}
	if !strings.Contains(stdout.String(), "level=INFO") || !strings.Contains(stdout.String(), `msg="service started"`) {
		t.Fatalf("configured text encoding was not applied: %q", stdout.String())
	}
}

// TestRunExitCodeIsNonZeroOnConfigFailure verifies the main-entry exit code
// without calling os.Exit.
func TestRunExitCodeIsNonZeroOnConfigFailure(t *testing.T) {
	const secret = "telegram-secret-token-value"
	env := baseEnv(t)
	env[config.EnvTelegramBotToken] = secret
	delete(env, config.EnvSessionKey)

	var stderr strings.Builder
	code := run(context.Background(), envLookup(env), io.Discard, &stderr, Dependencies{})
	if code != 1 {
		t.Fatalf("exit code = %d, want 1", code)
	}
	rec := decodeBootstrap(t, stderr.String())
	if rec.Stage != "config" || rec.ErrorClass != "validation" || rec.Field != config.EnvSessionKey {
		t.Fatalf("bootstrap event = %+v", rec)
	}
	if strings.Contains(stderr.String(), secret) {
		t.Fatalf("bootstrap output leaked the secret: %q", stderr.String())
	}
}
