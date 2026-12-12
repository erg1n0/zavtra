package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net"
	"strings"
	"testing"

	"energy-mk/internal/config"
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
