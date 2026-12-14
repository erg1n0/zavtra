package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"strings"
	"testing"
	"time"

	"energy-mk/internal/config"
	"energy-mk/internal/logging"
)

func TestLifecycleRecordsExcludeConfigurationSecrets(t *testing.T) {
	env := baseEnv(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var out bytes.Buffer
	deps := Dependencies{Pipeline: newFakeRuntime(t, nil), Listen: func(network, _ string) (net.Listener, error) {
		l, err := net.Listen(network, "127.0.0.1:0")
		cancel()
		return l, err
	}}
	if err := Run(ctx, envLookup(env), &out, deps); err != nil {
		t.Fatal(err)
	}
	text := out.String()
	for _, forbidden := range []string{"test-token", "test-session-key", "test-totp-key", "127.0.0.1", "db_path", "http_addr", "admin_bind"} {
		if strings.Contains(text, forbidden) {
			t.Fatalf("leaked %q in %s", forbidden, text)
		}
	}
	decoder := json.NewDecoder(strings.NewReader(text))
	starts, stops := 0, 0
	for decoder.More() {
		var r map[string]any
		if err := decoder.Decode(&r); err != nil {
			t.Fatal(err)
		}
		switch r["msg"] {
		case "service started":
			starts++
			if r["component"] != "app" || r["log_level"] != "info" || r["source_policy"] != "official_primary" || r["poll_interval_ms"] == nil || r["eval_interval_ms"] == nil {
				t.Fatalf("bad start: %v", r)
			}
		case "service stopped":
			stops++
			if r["component"] != "app" {
				t.Fatalf("bad stop: %v", r)
			}
		}
	}
	if starts != 1 || stops != 1 {
		t.Fatalf("starts=%d stops=%d output=%s", starts, stops, text)
	}
}

func TestRuntimeComponentContextsCarryProcessLogger(t *testing.T) {
	env := baseEnv(t)
	env[config.EnvLogLevel] = "debug"
	runtime := newFakeRuntime(t, nil)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var out bytes.Buffer
	deps := Dependencies{Pipeline: runtime, Listen: func(network, _ string) (net.Listener, error) {
		return net.Listen(network, "127.0.0.1:0")
	}}
	done := make(chan error, 1)
	go func() { done <- Run(ctx, envLookup(env), &out, deps) }()
	for _, name := range []string{"telegram", "delivery", "scheduled_jobs"} {
		name := name
		waitFor(t, name+" component context", func() bool { return runtime.contextFor(name) != nil })
	}
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Run returned error on shutdown: %v", err)
		}
	case <-time.After(15 * time.Second):
		t.Fatal("Run did not stop after cancellation")
	}
	for _, name := range []string{"telegram", "delivery", "scheduled_jobs"} {
		cctx := runtime.contextFor(name)
		log := logging.PersistenceLogger(cctx, nil)
		if log == nil {
			t.Fatalf("%s context lacks the configured process logger", name)
		}
		log.DebugContext(cctx, "runtime-context-logger-canary", "component", "test")
	}
	if got := strings.Count(out.String(), "runtime-context-logger-canary"); got != 3 {
		t.Fatalf("runtime logger records = %d, want 3: %s", got, out.String())
	}
}

func TestPipelineShutdownTimeoutLogsBoundedFailure(t *testing.T) {
	var out bytes.Buffer
	log, err := logging.New(&out, "info")
	if err != nil {
		t.Fatal(err)
	}
	logPipelineShutdownTimeout(log)
	assertBoundedRuntimeRecord(t, out.String(), assertRuntimeRecord{
		level: "ERROR", component: "app", stage: "shutdown", operation: "shutdown", class: "internal", msg: logging.MsgServiceFailed,
	})
}

func TestRunRoutesStandardHTTPServerErrorsThroughBoundedAdapter(t *testing.T) {
	env := baseEnv(t)
	env[config.EnvLogLevel] = "debug"
	admin := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
		// net/http reports this second call through http.Server.ErrorLog.
		w.WriteHeader(http.StatusNoContent)
	})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var out bytes.Buffer
	deps := Dependencies{
		Pipeline: newFakeRuntime(t, admin),
		Listen: func(network, _ string) (net.Listener, error) {
			listener, err := net.Listen(network, "127.0.0.1:0")
			if err != nil {
				return nil, err
			}
			go func() {
				client := &http.Client{Timeout: 5 * time.Second}
				resp, err := client.Get("http://" + listener.Addr().String() + "/")
				if err == nil {
					_ = resp.Body.Close()
				}
				cancel()
			}()
			return listener, nil
		},
	}
	if err := Run(ctx, envLookup(env), &out, deps); err != nil {
		t.Fatal(err)
	}
	text := out.String()
	var serverErrors int
	decoder := json.NewDecoder(strings.NewReader(text))
	for decoder.More() {
		var record map[string]any
		if err := decoder.Decode(&record); err != nil {
			t.Fatal(err)
		}
		if record["msg"] != logging.MsgHTTPServerError {
			continue
		}
		serverErrors++
		if record["level"] != "DEBUG" || record["component"] != "http" || record["stage"] != "serve" {
			t.Fatalf("server error record = %v", record)
		}
	}
	if serverErrors == 0 {
		t.Fatalf("no bounded server error record: %s", text)
	}
	if strings.Contains(text, "superfluous") || strings.Contains(text, "app.go") {
		t.Fatalf("raw standard-library server text forwarded: %s", text)
	}
}

func TestFailedHTTPServeDoesNotLogSuccessfulStopOrSensitiveData(t *testing.T) {
	env := baseEnv(t)
	cause := errors.New("raw failure SECRET user:pass@example.invalid")
	var out, bootstrap bytes.Buffer
	deps := Dependencies{
		Pipeline:  newFakeRuntime(t, nil),
		Bootstrap: newBootstrapEmitter(&bootstrap),
		Listen: func(string, string) (net.Listener, error) {
			return &failingListener{err: cause}, nil
		},
	}
	err := Run(context.Background(), envLookup(env), &out, deps)
	if !errors.Is(err, cause) {
		t.Fatalf("Run error = %v, want wrapped listener error", err)
	}
	if bootstrap.Len() != 0 {
		t.Fatalf("unexpected bootstrap event: %s", &bootstrap)
	}
	text := out.String()
	for _, forbidden := range []string{
		"raw failure", "SECRET", "user:pass", "test-token", "test-session-key",
		"test-totp-key", env[config.EnvDBPath], "127.0.0.1",
		"db_path", "http_addr", "admin_bind",
	} {
		if forbidden != "" && strings.Contains(text, forbidden) {
			t.Fatalf("output leaked %q: %s", forbidden, text)
		}
	}
	assertBoundedRuntimeRecord(t, text, assertRuntimeRecord{
		level: "ERROR", component: "http", stage: "serve", operation: "unknown", class: "internal", msg: "service failed",
	})
	decoder := json.NewDecoder(strings.NewReader(text))
	starts, stops := 0, 0
	for decoder.More() {
		var record map[string]any
		if err := decoder.Decode(&record); err != nil {
			t.Fatal(err)
		}
		switch record["msg"] {
		case "service started":
			starts++
		case "service stopped":
			stops++
		}
	}
	if starts != 1 || stops != 0 {
		t.Fatalf("starts=%d stops=%d, want 1 start and no successful stop: %s", starts, stops, text)
	}
}
