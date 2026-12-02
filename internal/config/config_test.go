package config_test

import (
	"errors"
	"strings"
	"testing"
	"time"

	"energy-mk/internal/apperr"
	"energy-mk/internal/config"
)

func baseEnv() map[string]string {
	return map[string]string{
		"ENERGYMK_TELEGRAM_BOT_TOKEN":  "123456:bot-token",
		"ENERGYMK_SESSION_KEY":         "session-key-material",
		"ENERGYMK_TOTP_ENCRYPTION_KEY": "totp-encryption-key-material",
		"ENERGYMK_ADMIN_TRANSPORT":     "loopback",
		"ENERGYMK_SCHEDULE_SOURCE":     "official-miyinvertor",
	}
}

func lookupFrom(env map[string]string) config.LookupFunc {
	return func(key string) (string, bool) {
		value, ok := env[key]
		return value, ok
	}
}

func TestLoadFromAppliesDefaults(t *testing.T) {
	cfg, err := config.LoadFrom(lookupFrom(baseEnv()))
	if err != nil {
		t.Fatalf("LoadFrom() error = %v, want nil", err)
	}

	durationDefaults := map[string]struct {
		got  time.Duration
		want time.Duration
	}{
		"poll interval":       {cfg.PollInterval, 5 * time.Minute},
		"evaluation interval": {cfg.EvalInterval, time.Minute},
		"fetch recency":       {cfg.FetchRecency, 15 * time.Minute},
		"max publication age": {cfg.MaxPublicationAge, 24 * time.Hour},
		"restoration window":  {cfg.RestorationWindow, 15 * time.Minute},
		"delivery retention":  {cfg.DeliveryRetention, 4320 * time.Hour},
		"aggregate retention": {cfg.AggregateRetention, 17520 * time.Hour},
	}
	for name, d := range durationDefaults {
		if d.got != d.want {
			t.Errorf("%s = %v, want %v", name, d.got, d.want)
		}
	}

	if cfg.DBPath != "energy.db" {
		t.Errorf("DBPath = %q, want %q", cfg.DBPath, "energy.db")
	}
	if cfg.AdminTransport != config.AdminTransportLoopback {
		t.Errorf("AdminTransport = %q, want %q", cfg.AdminTransport, config.AdminTransportLoopback)
	}
	if cfg.AdminBind != "127.0.0.1:8090" {
		t.Errorf("AdminBind = %q, want %q", cfg.AdminBind, "127.0.0.1:8090")
	}
	if cfg.HTTPAddr != "127.0.0.1:8080" {
		t.Errorf("HTTPAddr = %q, want %q", cfg.HTTPAddr, "127.0.0.1:8080")
	}
	if cfg.MinAggregateGroup != 5 {
		t.Errorf("MinAggregateGroup = %d, want %d", cfg.MinAggregateGroup, 5)
	}
	if cfg.GlobalSendPerSec != 25 {
		t.Errorf("GlobalSendPerSec = %d, want %d", cfg.GlobalSendPerSec, 25)
	}
	if cfg.ChatSendPerSec != 1 {
		t.Errorf("ChatSendPerSec = %d, want %d", cfg.ChatSendPerSec, 1)
	}
	if cfg.LogLevel != "info" {
		t.Errorf("LogLevel = %q, want %q", cfg.LogLevel, "info")
	}
	if cfg.TrustedProxyCIDR != "" {
		t.Errorf("TrustedProxyCIDR = %q, want empty", cfg.TrustedProxyCIDR)
	}
	if cfg.OfficialBaseURL != "https://off.energy.mk.ua" {
		t.Errorf("OfficialBaseURL = %q, want %q", cfg.OfficialBaseURL, "https://off.energy.mk.ua")
	}
	if cfg.MiyinvertorBaseURL != "https://miyinvertor.com.ua" {
		t.Errorf("MiyinvertorBaseURL = %q, want %q", cfg.MiyinvertorBaseURL, "https://miyinvertor.com.ua")
	}
}

func TestLoadFromReadsConfiguredValues(t *testing.T) {
	env := baseEnv()
	env["ENERGYMK_DB_PATH"] = "/var/lib/energymk/service.db"
	env["ENERGYMK_ADMIN_TRANSPORT"] = "proxy"
	env["ENERGYMK_ADMIN_BIND"] = "0.0.0.0:9443"
	env["ENERGYMK_TRUSTED_PROXY_CIDR"] = "10.0.0.0/8"
	env["ENERGYMK_OFFICIAL_BASE_URL"] = "https://official.example.test/feed"
	env["ENERGYMK_MIYINVERTOR_BASE_URL"] = "http://127.0.0.1:8081"
	env["ENERGYMK_HTTP_ADDR"] = ":8081"
	env["ENERGYMK_POLL_INTERVAL"] = "10m"
	env["ENERGYMK_EVAL_INTERVAL"] = "90s"
	env["ENERGYMK_FETCH_RECENCY"] = "30m"
	env["ENERGYMK_MAX_PUBLICATION_AGE"] = "36h"
	env["ENERGYMK_RESTORATION_WINDOW"] = "20m"
	env["ENERGYMK_DELIVERY_RETENTION"] = "2160h"
	env["ENERGYMK_AGGREGATE_RETENTION"] = "8760h"
	env["ENERGYMK_MIN_AGGREGATE_GROUP"] = "10"
	env["ENERGYMK_GLOBAL_SEND_PER_SEC"] = "12"
	env["ENERGYMK_CHAT_SEND_PER_SEC"] = "2"
	env["ENERGYMK_LOG_LEVEL"] = "debug"

	cfg, err := config.LoadFrom(lookupFrom(env))
	if err != nil {
		t.Fatalf("LoadFrom() error = %v, want nil", err)
	}

	if cfg.DBPath != "/var/lib/energymk/service.db" {
		t.Errorf("DBPath = %q, want configured path", cfg.DBPath)
	}
	if cfg.TelegramBotToken != "123456:bot-token" {
		t.Errorf("TelegramBotToken = %q, want configured token", cfg.TelegramBotToken)
	}
	if cfg.SessionKey != "session-key-material" {
		t.Errorf("SessionKey = %q, want configured key", cfg.SessionKey)
	}
	if cfg.TOTPEncryptionKey != "totp-encryption-key-material" {
		t.Errorf("TOTPEncryptionKey = %q, want configured key", cfg.TOTPEncryptionKey)
	}
	if cfg.AdminTransport != config.AdminTransportProxy {
		t.Errorf("AdminTransport = %q, want %q", cfg.AdminTransport, config.AdminTransportProxy)
	}
	if cfg.AdminBind != "0.0.0.0:9443" {
		t.Errorf("AdminBind = %q, want %q", cfg.AdminBind, "0.0.0.0:9443")
	}
	if cfg.TrustedProxyCIDR != "10.0.0.0/8" {
		t.Errorf("TrustedProxyCIDR = %q, want %q", cfg.TrustedProxyCIDR, "10.0.0.0/8")
	}
	if cfg.HTTPAddr != ":8081" {
		t.Errorf("HTTPAddr = %q, want %q", cfg.HTTPAddr, ":8081")
	}

	durations := map[string][2]time.Duration{
		"poll interval":       {cfg.PollInterval, 10 * time.Minute},
		"evaluation interval": {cfg.EvalInterval, 90 * time.Second},
		"fetch recency":       {cfg.FetchRecency, 30 * time.Minute},
		"max publication age": {cfg.MaxPublicationAge, 36 * time.Hour},
		"restoration window":  {cfg.RestorationWindow, 20 * time.Minute},
		"delivery retention":  {cfg.DeliveryRetention, 2160 * time.Hour},
		"aggregate retention": {cfg.AggregateRetention, 8760 * time.Hour},
	}
	for name, d := range durations {
		if d[0] != d[1] {
			t.Errorf("%s = %v, want %v", name, d[0], d[1])
		}
	}

	if cfg.MinAggregateGroup != 10 {
		t.Errorf("MinAggregateGroup = %d, want %d", cfg.MinAggregateGroup, 10)
	}
	if cfg.GlobalSendPerSec != 12 {
		t.Errorf("GlobalSendPerSec = %d, want %d", cfg.GlobalSendPerSec, 12)
	}
	if cfg.ChatSendPerSec != 2 {
		t.Errorf("ChatSendPerSec = %d, want %d", cfg.ChatSendPerSec, 2)
	}
	if cfg.LogLevel != "debug" {
		t.Errorf("LogLevel = %q, want %q", cfg.LogLevel, "debug")
	}
	if cfg.ScheduleSource != config.ScheduleSourceOfficialMiyinvertor {
		t.Errorf("ScheduleSource = %q, want %q", cfg.ScheduleSource, config.ScheduleSourceOfficialMiyinvertor)
	}
	if cfg.OfficialBaseURL != "https://official.example.test/feed" {
		t.Errorf("OfficialBaseURL = %q, want configured value", cfg.OfficialBaseURL)
	}
	if cfg.MiyinvertorBaseURL != "http://127.0.0.1:8081" {
		t.Errorf("MiyinvertorBaseURL = %q, want configured value", cfg.MiyinvertorBaseURL)
	}
}

func TestLoadFromRequiresSecretsAndTransport(t *testing.T) {
	tests := []struct {
		name       string
		remove     []string
		wantFields []string
	}{
		{
			name:       "missing bot token",
			remove:     []string{"ENERGYMK_TELEGRAM_BOT_TOKEN"},
			wantFields: []string{"ENERGYMK_TELEGRAM_BOT_TOKEN"},
		},
		{
			name:       "missing session key",
			remove:     []string{"ENERGYMK_SESSION_KEY"},
			wantFields: []string{"ENERGYMK_SESSION_KEY"},
		},
		{
			name:       "missing totp encryption key",
			remove:     []string{"ENERGYMK_TOTP_ENCRYPTION_KEY"},
			wantFields: []string{"ENERGYMK_TOTP_ENCRYPTION_KEY"},
		},
		{
			name:       "missing admin transport",
			remove:     []string{"ENERGYMK_ADMIN_TRANSPORT"},
			wantFields: []string{"ENERGYMK_ADMIN_TRANSPORT"},
		},
		{
			name:       "missing schedule source",
			remove:     []string{"ENERGYMK_SCHEDULE_SOURCE"},
			wantFields: []string{"ENERGYMK_SCHEDULE_SOURCE"},
		},
		{
			name:       "missing all required",
			remove:     []string{"ENERGYMK_TELEGRAM_BOT_TOKEN", "ENERGYMK_SESSION_KEY", "ENERGYMK_TOTP_ENCRYPTION_KEY", "ENERGYMK_ADMIN_TRANSPORT"},
			wantFields: []string{"ENERGYMK_TELEGRAM_BOT_TOKEN", "ENERGYMK_SESSION_KEY", "ENERGYMK_TOTP_ENCRYPTION_KEY", "ENERGYMK_ADMIN_TRANSPORT"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			env := baseEnv()
			for _, key := range tt.remove {
				delete(env, key)
			}

			_, err := config.LoadFrom(lookupFrom(env))
			if err == nil {
				t.Fatalf("LoadFrom() = nil, want validation error")
			}

			fields := validationFields(err)
			for _, want := range tt.wantFields {
				if !fields[want] {
					t.Errorf("validation fields = %v, want %q", fields, want)
				}
			}
			if len(fields) != len(tt.wantFields) {
				t.Errorf("validation fields = %v, want exactly %v", fields, tt.wantFields)
			}
		})
	}
}

func TestLoadFromRejectsInvalidValues(t *testing.T) {
	tests := []struct {
		name       string
		env        map[string]string
		wantFields []string
	}{
		{"malformed poll interval", map[string]string{"ENERGYMK_POLL_INTERVAL": "five minutes"}, []string{"ENERGYMK_POLL_INTERVAL"}},
		{"zero eval interval", map[string]string{"ENERGYMK_EVAL_INTERVAL": "0s"}, []string{"ENERGYMK_EVAL_INTERVAL"}},
		{"negative fetch recency", map[string]string{"ENERGYMK_FETCH_RECENCY": "-5m"}, []string{"ENERGYMK_FETCH_RECENCY"}},
		{"missing publication age unit", map[string]string{"ENERGYMK_MAX_PUBLICATION_AGE": "24"}, []string{"ENERGYMK_MAX_PUBLICATION_AGE"}},
		{"zero restoration window", map[string]string{"ENERGYMK_RESTORATION_WINDOW": "0m"}, []string{"ENERGYMK_RESTORATION_WINDOW"}},
		{"malformed delivery retention", map[string]string{"ENERGYMK_DELIVERY_RETENTION": "180d"}, []string{"ENERGYMK_DELIVERY_RETENTION"}},
		{"negative aggregate retention", map[string]string{"ENERGYMK_AGGREGATE_RETENTION": "-1h"}, []string{"ENERGYMK_AGGREGATE_RETENTION"}},
		{"non-numeric minimum group", map[string]string{"ENERGYMK_MIN_AGGREGATE_GROUP": "many"}, []string{"ENERGYMK_MIN_AGGREGATE_GROUP"}},
		{"minimum group below two", map[string]string{"ENERGYMK_MIN_AGGREGATE_GROUP": "1"}, []string{"ENERGYMK_MIN_AGGREGATE_GROUP"}},
		{"zero global send rate", map[string]string{"ENERGYMK_GLOBAL_SEND_PER_SEC": "0"}, []string{"ENERGYMK_GLOBAL_SEND_PER_SEC"}},
		{"global send rate above telegram ceiling", map[string]string{"ENERGYMK_GLOBAL_SEND_PER_SEC": "31"}, []string{"ENERGYMK_GLOBAL_SEND_PER_SEC"}},
		{"non-numeric chat send rate", map[string]string{"ENERGYMK_CHAT_SEND_PER_SEC": "fast"}, []string{"ENERGYMK_CHAT_SEND_PER_SEC"}},
		{"chat rate above global rate", map[string]string{"ENERGYMK_GLOBAL_SEND_PER_SEC": "1", "ENERGYMK_CHAT_SEND_PER_SEC": "2"}, []string{"ENERGYMK_CHAT_SEND_PER_SEC"}},
		{"unknown log level", map[string]string{"ENERGYMK_LOG_LEVEL": "verbose"}, []string{"ENERGYMK_LOG_LEVEL"}},
		{"unknown schedule source", map[string]string{"ENERGYMK_SCHEDULE_SOURCE": "ranok"}, []string{"ENERGYMK_SCHEDULE_SOURCE"}},
		{"legacy schedule source", map[string]string{"ENERGYMK_SCHEDULE_SOURCE": "miyinvertor"}, []string{"ENERGYMK_SCHEDULE_SOURCE"}},
		{"comma separated schedule sources", map[string]string{"ENERGYMK_SCHEDULE_SOURCE": "miyinvertor,official"}, []string{"ENERGYMK_SCHEDULE_SOURCE"}},
		{"partial official schedule source", map[string]string{"ENERGYMK_SCHEDULE_SOURCE": "official"}, []string{"ENERGYMK_SCHEDULE_SOURCE"}},
		{"blank schedule source", map[string]string{"ENERGYMK_SCHEDULE_SOURCE": "  "}, []string{"ENERGYMK_SCHEDULE_SOURCE"}},
		{"unknown admin transport", map[string]string{"ENERGYMK_ADMIN_TRANSPORT": "public"}, []string{"ENERGYMK_ADMIN_TRANSPORT"}},
		{"admin bind without port", map[string]string{"ENERGYMK_ADMIN_BIND": "127.0.0.1"}, []string{"ENERGYMK_ADMIN_BIND"}},
		{"admin bind port zero", map[string]string{"ENERGYMK_ADMIN_BIND": ":0"}, []string{"ENERGYMK_ADMIN_BIND"}},
		{"admin bind port out of range", map[string]string{"ENERGYMK_ADMIN_BIND": "localhost:70000"}, []string{"ENERGYMK_ADMIN_BIND"}},
		{"http addr not a host port", map[string]string{"ENERGYMK_HTTP_ADDR": "nonsense"}, []string{"ENERGYMK_HTTP_ADDR"}},
		{"malformed trusted proxy cidr", map[string]string{"ENERGYMK_TRUSTED_PROXY_CIDR": "10.0.0.0"}, []string{"ENERGYMK_TRUSTED_PROXY_CIDR"}},
		{"multiple invalid fields", map[string]string{
			"ENERGYMK_POLL_INTERVAL":       "nope",
			"ENERGYMK_LOG_LEVEL":           "chatty",
			"ENERGYMK_GLOBAL_SEND_PER_SEC": "-2",
		}, []string{"ENERGYMK_POLL_INTERVAL", "ENERGYMK_LOG_LEVEL", "ENERGYMK_GLOBAL_SEND_PER_SEC"}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			env := baseEnv()
			for key, value := range tt.env {
				env[key] = value
			}

			_, err := config.LoadFrom(lookupFrom(env))
			if err == nil {
				t.Fatalf("LoadFrom() = nil, want validation error")
			}

			fields := validationFields(err)
			for _, want := range tt.wantFields {
				if !fields[want] {
					t.Errorf("validation fields = %v, want %q", fields, want)
				}
			}
			if len(fields) != len(tt.wantFields) {
				t.Errorf("validation fields = %v, want exactly %v", fields, tt.wantFields)
			}
		})
	}
}

func TestValidationErrorsDoNotLeakSecrets(t *testing.T) {
	env := baseEnv()
	env["ENERGYMK_TELEGRAM_BOT_TOKEN"] = "987654:super-secret-bot-token"
	env["ENERGYMK_SESSION_KEY"] = "super-secret-session-key"
	env["ENERGYMK_TOTP_ENCRYPTION_KEY"] = "super-secret-totp-key"
	env["ENERGYMK_POLL_INTERVAL"] = "invalid"

	_, err := config.LoadFrom(lookupFrom(env))
	if err == nil {
		t.Fatalf("LoadFrom() = nil, want validation error")
	}

	message := err.Error()
	for _, secret := range []string{"super-secret-bot-token", "super-secret-session-key", "super-secret-totp-key"} {
		if strings.Contains(message, secret) {
			t.Errorf("validation error message %q contains secret %q", message, secret)
		}
	}
}

func TestAdminTransportValues(t *testing.T) {
	if got := string(config.AdminTransportProxy); got != "proxy" {
		t.Errorf("AdminTransportProxy = %q, want %q", got, "proxy")
	}
	if got := string(config.AdminTransportLoopback); got != "loopback" {
		t.Errorf("AdminTransportLoopback = %q, want %q", got, "loopback")
	}
	if !config.AdminTransportProxy.Valid() {
		t.Errorf("AdminTransportProxy.Valid() = false, want true")
	}
	if !config.AdminTransportLoopback.Valid() {
		t.Errorf("AdminTransportLoopback.Valid() = false, want true")
	}
	if config.AdminTransport("public").Valid() {
		t.Errorf("AdminTransport(public).Valid() = true, want false")
	}
}
func TestScheduleSourcePolicyValues(t *testing.T) {
	tests := []struct {
		name    string
		value   string
		unset   bool
		want    string
		wantErr bool
	}{
		{name: "composite policy", value: "official-miyinvertor", want: "official-miyinvertor"},
		{name: "unset", unset: true, wantErr: true},
		{name: "blank", value: "  ", wantErr: true},
		{name: "unknown source", value: "ranok", wantErr: true},
		{name: "legacy miyinvertor only", value: "miyinvertor", wantErr: true},
		{name: "comma separated", value: "official,miyinvertor", wantErr: true},
		{name: "comma separated legacy", value: "miyinvertor,ranok", wantErr: true},
		{name: "partially configured official", value: "official", wantErr: true},
		{name: "partially configured reversed", value: "miyinvertor-official", wantErr: true},
		{name: "partially configured extended", value: "official-miyinvertor-ranok", wantErr: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			env := baseEnv()
			if tt.unset {
				delete(env, "ENERGYMK_SCHEDULE_SOURCE")
			} else {
				env["ENERGYMK_SCHEDULE_SOURCE"] = tt.value
			}

			cfg, err := config.LoadFrom(lookupFrom(env))
			if tt.wantErr {
				if err == nil {
					t.Fatalf("LoadFrom() = nil, want schedule source validation error")
				}
				fields := validationFields(err)
				if !fields["ENERGYMK_SCHEDULE_SOURCE"] {
					t.Fatalf("validation fields = %v, want ENERGYMK_SCHEDULE_SOURCE", fields)
				}
				if len(fields) != 1 {
					t.Fatalf("validation fields = %v, want only ENERGYMK_SCHEDULE_SOURCE", fields)
				}
				return
			}
			if err != nil {
				t.Fatalf("LoadFrom() error = %v, want nil", err)
			}
			if cfg.ScheduleSource != tt.want {
				t.Fatalf("ScheduleSource = %q, want %q", cfg.ScheduleSource, tt.want)
			}
		})
	}
}

func TestBaseURLDefaultsAndOverrides(t *testing.T) {
	cfg, err := config.LoadFrom(lookupFrom(baseEnv()))
	if err != nil {
		t.Fatalf("LoadFrom() error = %v, want nil", err)
	}
	if cfg.OfficialBaseURL != "https://off.energy.mk.ua" {
		t.Fatalf("OfficialBaseURL = %q, want the verified official default", cfg.OfficialBaseURL)
	}
	if cfg.MiyinvertorBaseURL != "https://miyinvertor.com.ua" {
		t.Fatalf("MiyinvertorBaseURL = %q, want the existing miyinvertor default", cfg.MiyinvertorBaseURL)
	}

	env := baseEnv()
	env["ENERGYMK_OFFICIAL_BASE_URL"] = "https://official.example.test/feed/"
	env["ENERGYMK_MIYINVERTOR_BASE_URL"] = "http://127.0.0.1:18081/base"
	cfg, err = config.LoadFrom(lookupFrom(env))
	if err != nil {
		t.Fatalf("LoadFrom() with overrides error = %v, want nil", err)
	}
	if cfg.OfficialBaseURL != "https://official.example.test/feed/" {
		t.Errorf("OfficialBaseURL = %q, want the override", cfg.OfficialBaseURL)
	}
	if cfg.MiyinvertorBaseURL != "http://127.0.0.1:18081/base" {
		t.Errorf("MiyinvertorBaseURL = %q, want the override", cfg.MiyinvertorBaseURL)
	}
}

func TestLoadFromRejectsInvalidBaseURLs(t *testing.T) {
	tests := []struct {
		name  string
		key   string
		value string
	}{
		{name: "official without scheme", key: "ENERGYMK_OFFICIAL_BASE_URL", value: "off.energy.mk.ua"},
		{name: "official unsupported scheme", key: "ENERGYMK_OFFICIAL_BASE_URL", value: "ftp://off.energy.mk.ua"},
		{name: "official missing host", key: "ENERGYMK_OFFICIAL_BASE_URL", value: "https:///path"},
		{name: "official with credentials", key: "ENERGYMK_OFFICIAL_BASE_URL", value: "https://user:pass@off.energy.mk.ua"},
		{name: "official with query", key: "ENERGYMK_OFFICIAL_BASE_URL", value: "https://off.energy.mk.ua/?x=1"},
		{name: "official with fragment", key: "ENERGYMK_OFFICIAL_BASE_URL", value: "https://off.energy.mk.ua/#top"},
		{name: "miyinvertor without scheme", key: "ENERGYMK_MIYINVERTOR_BASE_URL", value: "miyinvertor.com.ua"},
		{name: "miyinvertor unsupported scheme", key: "ENERGYMK_MIYINVERTOR_BASE_URL", value: "file:///tmp/site"},
		{name: "miyinvertor with query", key: "ENERGYMK_MIYINVERTOR_BASE_URL", value: "https://miyinvertor.com.ua/grafik?x=1"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			env := baseEnv()
			env[tt.key] = tt.value

			_, err := config.LoadFrom(lookupFrom(env))
			if err == nil {
				t.Fatalf("LoadFrom() = nil, want base URL validation error")
			}
			fields := validationFields(err)
			if !fields[tt.key] {
				t.Fatalf("validation fields = %v, want %s", fields, tt.key)
			}
			if len(fields) != 1 {
				t.Fatalf("validation fields = %v, want only %s", fields, tt.key)
			}
		})
	}
}

func validationFields(err error) map[string]bool {
	fields := make(map[string]bool)
	var walk func(error)
	walk = func(current error) {
		if current == nil {
			return
		}
		if validationErr, ok := current.(*apperr.ValidationError); ok {
			fields[validationErr.Field] = true
			return
		}
		var joined interface{ Unwrap() []error }
		if errors.As(current, &joined) {
			for _, inner := range joined.Unwrap() {
				walk(inner)
			}
		}
	}
	walk(err)
	return fields
}
