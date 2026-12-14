package config_test

import (
	"strings"
	"testing"

	"energy-mk/internal/config"
)

// TestLoadLoggingDefaultsAndOverrides pins the logging-only parser shared by
// the bot and adminctl: it must not require any bot secret.
func TestLoadLoggingDefaultsAndOverrides(t *testing.T) {
	logging, err := config.LoadLoggingFrom(lookupFrom(nil))
	if err != nil {
		t.Fatalf("LoadLoggingFrom() error = %v", err)
	}
	if logging.Level != "info" || logging.Format != "json" {
		t.Fatalf("defaults = %+v, want info/json", logging)
	}

	logging, err = config.LoadLoggingFrom(lookupFrom(map[string]string{
		config.EnvLogLevel:  "  TRACE ",
		config.EnvLogFormat: " Text ",
	}))
	if err != nil {
		t.Fatalf("LoadLoggingFrom() error = %v", err)
	}
	if logging.Level != "trace" || logging.Format != "text" {
		t.Fatalf("normalized = %+v, want trace/text", logging)
	}

	if _, err := config.LoadLoggingFrom(lookupFrom(map[string]string{
		config.EnvLogLevel:  "verbose",
		config.EnvLogFormat: "yaml",
	})); err == nil {
		t.Fatal("invalid settings accepted")
	} else {
		message := err.Error()
		if !strings.Contains(message, config.EnvLogLevel) || !strings.Contains(message, config.EnvLogFormat) {
			t.Fatalf("error does not name both settings: %v", err)
		}
	}
}

func TestLoadFromCarriesLoggingFormatAndTrace(t *testing.T) {
	env := baseEnv()
	env[config.EnvLogLevel] = "trace"
	env[config.EnvLogFormat] = "text"
	cfg, err := config.LoadFrom(lookupFrom(env))
	if err != nil {
		t.Fatalf("LoadFrom() error = %v", err)
	}
	if cfg.LogLevel != "trace" || cfg.LogFormat != "text" {
		t.Fatalf("logging settings = %q/%q, want trace/text", cfg.LogLevel, cfg.LogFormat)
	}
}
