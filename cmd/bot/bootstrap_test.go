package main

import (
	"context"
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

	want := `{"stage":"config","error_class":"validation","field":"` + config.EnvTelegramBotToken + `"}` + "\n"
	if out.String() != want {
		t.Fatalf("event = %q, want %q", out.String(), want)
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
		want  string
	}{
		{
			name:  "unknown stage and class use fixed values",
			stage: "whatever",
			class: "boom",
			want:  `{"stage":"startup","error_class":"unknown"}` + "\n",
		},
		{
			name:  "value-shaped field is dropped",
			stage: bootstrapStageLogging,
			class: bootstrapClassUnknown,
			field: "token=" + "secret",
			want:  `{"stage":"logging","error_class":"unknown"}` + "\n",
		},
		{
			name:  "bounded env name is kept",
			stage: bootstrapStageConfig,
			class: bootstrapClassValidation,
			field: config.EnvTelegramBotToken,
			want:  `{"stage":"config","error_class":"validation","field":"` + config.EnvTelegramBotToken + `"}` + "\n",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var out strings.Builder
			newBootstrapEmitter(&out).Emit(tc.stage, tc.class, tc.field)
			if out.String() != tc.want {
				t.Fatalf("event = %q, want %q", out.String(), tc.want)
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

	want := `{"stage":"config","error_class":"validation","field":"` + config.EnvSessionKey + `"}` + "\n"
	if out.String() != want {
		t.Fatalf("bootstrap output = %q, want exactly %q", out.String(), want)
	}
	if strings.Contains(out.String(), secret) {
		t.Fatalf("bootstrap output leaked the secret: %q", out.String())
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
	want := `{"stage":"config","error_class":"validation","field":"` + config.EnvSessionKey + `"}` + "\n"
	if stderr.String() != want {
		t.Fatalf("bootstrap output = %q, want exactly %q", stderr.String(), want)
	}
	if strings.Contains(stderr.String(), secret) {
		t.Fatalf("bootstrap output leaked the secret: %q", stderr.String())
	}
}
