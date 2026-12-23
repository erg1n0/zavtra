// Package config loads and validates the service configuration from the
// environment. Invalid or missing values fail startup with typed validation
// errors that name each offending variable without echoing secret values.
package config

import (
	"errors"
	"fmt"
	"net"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"

	"energy-mk/internal/apperr"
)

// Environment variables understood by the service.
const (
	EnvDBPath                 = "ENERGYMK_DB_PATH"
	EnvTelegramBotToken       = "ENERGYMK_TELEGRAM_BOT_TOKEN"
	EnvSessionKey             = "ENERGYMK_SESSION_KEY"
	EnvTOTPEncryptionKey      = "ENERGYMK_TOTP_ENCRYPTION_KEY"
	EnvScheduleSource         = "ENERGYMK_SCHEDULE_SOURCE"
	EnvOfficialBaseURL        = "ENERGYMK_OFFICIAL_BASE_URL"
	EnvMiyinvertorBaseURL     = "ENERGYMK_MIYINVERTOR_BASE_URL"
	EnvAdminTransport         = "ENERGYMK_ADMIN_TRANSPORT"
	EnvAdminBind              = "ENERGYMK_ADMIN_BIND"
	EnvTrustedProxyCIDR       = "ENERGYMK_TRUSTED_PROXY_CIDR"
	EnvHTTPAddr               = "ENERGYMK_HTTP_ADDR"
	EnvPollInterval           = "ENERGYMK_POLL_INTERVAL"
	EnvEvalInterval           = "ENERGYMK_EVAL_INTERVAL"
	EnvFetchRecency           = "ENERGYMK_FETCH_RECENCY"
	EnvMaxPublicationAge      = "ENERGYMK_MAX_PUBLICATION_AGE"
	EnvRestorationWindow      = "ENERGYMK_RESTORATION_WINDOW"
	EnvDeliveryRetention      = "ENERGYMK_DELIVERY_RETENTION"
	EnvAggregateRetention     = "ENERGYMK_AGGREGATE_RETENTION"
	EnvTemplateRetentionDays  = "ENERGYMK_TEMPLATE_RETENTION_DAYS"
	EnvMinAggregateGroup      = "ENERGYMK_MIN_AGGREGATE_GROUP"
	EnvGlobalSendPerSec       = "ENERGYMK_GLOBAL_SEND_PER_SEC"
	EnvChatSendPerSec         = "ENERGYMK_CHAT_SEND_PER_SEC"
	EnvLogLevel               = "ENERGYMK_LOG_LEVEL"
	EnvLogFormat              = "ENERGYMK_LOG_FORMAT"
	EnvPerfCPUPercent         = "ENERGYMK_PERF_CPU_PERCENT"
	EnvPerfCommand            = "ENERGYMK_PERF_COMMAND"
	EnvPerfPoolWait           = "ENERGYMK_PERF_POOL_WAIT"
	EnvPerfTxHold             = "ENERGYMK_PERF_TX_HOLD"
	EnvPerfEvaluation         = "ENERGYMK_PERF_EVALUATION"
	EnvPerfIngestion          = "ENERGYMK_PERF_INGESTION"
	EnvPerfSummaryInterval    = "ENERGYMK_PERF_SUMMARY_INTERVAL"
	EnvSvitloFallbackManifest = "ENERGYMK_SVITLO_FALLBACK_MANIFEST"
)

// AdminTransport selects how the administration console is reached.
type AdminTransport string

const (
	// AdminTransportProxy trusts a TLS-terminating reverse proxy that asserts
	// the forwarded scheme.
	AdminTransportProxy AdminTransport = "proxy"
	// AdminTransportLoopback binds the console to a loopback address reached
	// through a local SSH tunnel.
	AdminTransportLoopback AdminTransport = "loopback"
)

// Valid reports whether the transport is one of the supported modes.
func (t AdminTransport) Valid() bool {
	return t == AdminTransportProxy || t == AdminTransportLoopback
}

// LookupFunc resolves an environment variable, following os.LookupEnv
// semantics. It is injectable so tests do not depend on the process
// environment.
type LookupFunc func(key string) (string, bool)

// Config is the validated service configuration.
type Config struct {
	DBPath                 string
	TelegramBotToken       string
	SessionKey             string
	TOTPEncryptionKey      string
	ScheduleSource         string
	SvitloFallbackManifest string
	OfficialBaseURL        string
	MiyinvertorBaseURL     string
	AdminTransport         AdminTransport
	AdminBind              string
	TrustedProxyCIDR       string
	HTTPAddr               string
	PollInterval           time.Duration
	EvalInterval           time.Duration
	FetchRecency           time.Duration
	MaxPublicationAge      time.Duration
	RestorationWindow      time.Duration
	DeliveryRetention      time.Duration
	AggregateRetention     time.Duration
	TemplateRetentionDays  int
	MinAggregateGroup      int
	GlobalSendPerSec       int
	ChatSendPerSec         int
	LogLevel               string
	LogFormat              string
	Performance            PerformanceConfig
}

// PerformanceConfig carries the bot-only degradation thresholds. Defaults are
// provisional, not measured service objectives.
type PerformanceConfig struct {
	CPUPercent      int
	Command         time.Duration
	PoolWait        time.Duration
	TxHold          time.Duration
	Evaluation      time.Duration
	Ingestion       time.Duration
	SummaryInterval time.Duration
}

// Logging is the shared logging-only configuration. It never requires bot
// secrets, so the operator CLI and the service normalize the same settings.
type Logging struct {
	Level  string
	Format string
}

// Defaults applied when a variable is unset.
const (
	defaultDBPath              = "energy.db"
	defaultAdminBind           = "127.0.0.1:8090"
	defaultHTTPAddr            = "127.0.0.1:8080"
	defaultPollInterval        = 5 * time.Minute
	defaultEvalInterval        = time.Minute
	defaultFetchRecency        = 15 * time.Minute
	defaultMaxPublicationAge   = 24 * time.Hour
	defaultRestorationWindow   = 15 * time.Minute
	defaultDeliveryRetention   = 4320 * time.Hour
	defaultAggregateRetention  = 17520 * time.Hour
	defaultMinAggregateGroup   = 5
	defaultGlobalSendPerSec    = 25
	defaultChatSendPerSec      = 1
	defaultLogLevel            = "info"
	defaultLogFormat           = "json"
	defaultPerfCPUPercent      = 80
	defaultPerfCommand         = 2 * time.Second
	defaultPerfPoolWait        = 500 * time.Millisecond
	defaultPerfTxHold          = time.Second
	defaultPerfEvaluation      = 10 * time.Second
	defaultPerfIngestion       = 30 * time.Second
	defaultPerfSummaryInterval = 15 * time.Minute
	defaultOfficialBaseURL     = "https://off.energy.mk.ua"
	defaultMiyinvertorBaseURL  = "https://miyinvertor.com.ua"
	// Telegram's documented global ceiling is 30 messages per second.
	maxGlobalSendPerSec = 30
	maxChatSendPerSec   = 30
)

// Load reads the configuration from the process environment.
func Load() (Config, error) {
	return LoadFrom(os.LookupEnv)
}

// LoadFrom reads the configuration through lookup. It returns a typed
// validation error naming every invalid variable when any value is missing or
// malformed.
func LoadFrom(lookup LookupFunc) (Config, error) {
	if lookup == nil {
		lookup = func(string) (string, bool) { return "", false }
	}
	loader := &loader{lookup: lookup}

	cfg := Config{
		DBPath:                 loader.text(EnvDBPath, defaultDBPath),
		TelegramBotToken:       loader.required(EnvTelegramBotToken),
		SessionKey:             loader.required(EnvSessionKey),
		TOTPEncryptionKey:      loader.required(EnvTOTPEncryptionKey),
		ScheduleSource:         loader.scheduleSource(),
		SvitloFallbackManifest: loader.text(EnvSvitloFallbackManifest, ""),
		OfficialBaseURL:        loader.baseURL(EnvOfficialBaseURL, defaultOfficialBaseURL),
		MiyinvertorBaseURL:     loader.baseURL(EnvMiyinvertorBaseURL, defaultMiyinvertorBaseURL),
		AdminBind:              loader.text(EnvAdminBind, defaultAdminBind),
		TrustedProxyCIDR:       loader.text(EnvTrustedProxyCIDR, ""),
		HTTPAddr:               loader.text(EnvHTTPAddr, defaultHTTPAddr),
		PollInterval:           loader.duration(EnvPollInterval, defaultPollInterval),
		EvalInterval:           loader.duration(EnvEvalInterval, defaultEvalInterval),
		FetchRecency:           loader.duration(EnvFetchRecency, defaultFetchRecency),
		MaxPublicationAge:      loader.duration(EnvMaxPublicationAge, defaultMaxPublicationAge),
		RestorationWindow:      loader.duration(EnvRestorationWindow, defaultRestorationWindow),
		DeliveryRetention:      loader.duration(EnvDeliveryRetention, defaultDeliveryRetention),
		AggregateRetention:     loader.duration(EnvAggregateRetention, defaultAggregateRetention),
		TemplateRetentionDays:  loader.optionalTemplateRetentionDays(),
		MinAggregateGroup:      loader.integer(EnvMinAggregateGroup, defaultMinAggregateGroup, 2, 1_000_000),
		LogLevel:               loader.logLevel(),
		LogFormat:              loader.logFormat(),
		Performance:            loader.performanceConfig(),
	}

	cfg.AdminTransport = loader.adminTransport()
	loader.address(EnvAdminBind, cfg.AdminBind)
	loader.address(EnvHTTPAddr, cfg.HTTPAddr)
	loader.cidr(EnvTrustedProxyCIDR, cfg.TrustedProxyCIDR)

	global, globalOK := loader.integerResult(EnvGlobalSendPerSec, defaultGlobalSendPerSec, 1, maxGlobalSendPerSec)
	chat, chatOK := loader.integerResult(EnvChatSendPerSec, defaultChatSendPerSec, 1, maxChatSendPerSec)
	if globalOK && chatOK && chat > global {
		loader.add(EnvChatSendPerSec, "must not exceed "+EnvGlobalSendPerSec)
	}
	cfg.GlobalSendPerSec = global
	cfg.ChatSendPerSec = chat

	if len(loader.errs) > 0 {
		return Config{}, errors.Join(loader.errs...)
	}
	return cfg, nil
}

// Freshness carries the two deployment freshness thresholds the bot and the
// operator preview share. It is duration-only: no token, session, or transport
// value is read for it, so offline tools that must never load service secrets
// can resolve the same thresholds as the deployment.
type Freshness struct {
	FetchRecency      time.Duration
	MaxPublicationAge time.Duration
}

// LoadLogging reads the shared logging settings from the process environment.
func LoadLogging() (Logging, error) { return LoadLoggingFrom(os.LookupEnv) }

// LoadLoggingFrom reads the logging settings used by both the service and the
// operator CLI. It reads only ENERGYMK_LOG_LEVEL and ENERGYMK_LOG_FORMAT, so
// it never requires bot secrets. Unset or blank values mean info and json.
func LoadLoggingFrom(lookup LookupFunc) (Logging, error) {
	if lookup == nil {
		lookup = func(string) (string, bool) { return "", false }
	}
	loader := &loader{lookup: lookup}
	out := Logging{Level: loader.logLevel(), Format: loader.logFormat()}
	if len(loader.errs) > 0 {
		return Logging{}, errors.Join(loader.errs...)
	}
	return out, nil
}

// LoadFreshness reads the deployment freshness thresholds from the process
// environment.
func LoadFreshness() (Freshness, error) {
	return LoadFreshnessFrom(os.LookupEnv)
}

// LoadFreshnessFrom reads the freshness thresholds through lookup. Unset
// variables keep the bot's defaults (15m fetch recency, 24h maximum
// publication age); a malformed or non-positive value is a typed validation
// error naming the variable, never a silent fallback to different defaults.
func LoadFreshnessFrom(lookup LookupFunc) (Freshness, error) {
	if lookup == nil {
		lookup = func(string) (string, bool) { return "", false }
	}
	loader := &loader{lookup: lookup}
	out := Freshness{
		FetchRecency:      loader.duration(EnvFetchRecency, defaultFetchRecency),
		MaxPublicationAge: loader.duration(EnvMaxPublicationAge, defaultMaxPublicationAge),
	}
	if len(loader.errs) > 0 {
		return Freshness{}, errors.Join(loader.errs...)
	}
	return out, nil
}

type loader struct {
	lookup LookupFunc
	errs   []error
}

func (l *loader) raw(key string) string {
	value, ok := l.lookup(key)
	if !ok {
		return ""
	}
	return value
}

func (l *loader) add(field, reason string) {
	l.errs = append(l.errs, &apperr.ValidationError{Field: field, Err: errors.New(reason)})
}

func (l *loader) required(key string) string {
	value := l.raw(key)
	if strings.TrimSpace(value) == "" {
		l.add(key, "is required")
	}
	return value
}

func (l *loader) text(key, fallback string) string {
	value := strings.TrimSpace(l.raw(key))
	if value == "" {
		return fallback
	}
	return value
}

func (l *loader) performanceConfig() PerformanceConfig {
	return PerformanceConfig{
		CPUPercent:      l.strictCPUPercent(EnvPerfCPUPercent, defaultPerfCPUPercent),
		Command:         l.strictDuration(EnvPerfCommand, defaultPerfCommand),
		PoolWait:        l.strictDuration(EnvPerfPoolWait, defaultPerfPoolWait),
		TxHold:          l.strictDuration(EnvPerfTxHold, defaultPerfTxHold),
		Evaluation:      l.strictDuration(EnvPerfEvaluation, defaultPerfEvaluation),
		Ingestion:       l.strictDuration(EnvPerfIngestion, defaultPerfIngestion),
		SummaryInterval: l.strictDuration(EnvPerfSummaryInterval, defaultPerfSummaryInterval),
	}
}

// strictDuration parses a bot-only performance duration. An absent key uses
// the fallback; a present blank, malformed, non-positive, or overflowed value
// is a validation error naming the variable and never its value.
func (l *loader) strictDuration(key string, fallback time.Duration) time.Duration {
	raw, present := l.lookup(key)
	if !present {
		return fallback
	}
	raw = strings.TrimSpace(raw)
	if raw == "" {
		l.add(key, "must be a positive duration")
		return 0
	}
	value, err := time.ParseDuration(raw)
	if err != nil {
		l.add(key, "must be a valid positive duration")
		return 0
	}
	if value <= 0 {
		l.add(key, "must be a positive duration")
		return 0
	}
	return value
}

// strictCPUPercent parses the bot-only CPU threshold as an integer percent of
// one core. An absent key uses the fallback; a present blank, malformed,
// overflowed, or out-of-range value is a validation error naming the variable
// and never its value.
func (l *loader) strictCPUPercent(key string, fallback int) int {
	raw, present := l.lookup(key)
	if !present {
		return fallback
	}
	raw = strings.TrimSpace(raw)
	if raw == "" {
		l.add(key, "must be an integer between 1 and 100")
		return 0
	}
	value, err := strconv.Atoi(raw)
	if err != nil || value < 1 || value > 100 {
		l.add(key, "must be an integer between 1 and 100")
		return 0
	}
	return value
}

func (l *loader) duration(key string, fallback time.Duration) time.Duration {
	raw := strings.TrimSpace(l.raw(key))
	if raw == "" {
		return fallback
	}
	value, err := time.ParseDuration(raw)
	if err != nil {
		l.add(key, "must be a valid duration")
		return 0
	}
	if value <= 0 {
		l.add(key, "must be a positive duration")
		return 0
	}
	return value
}

func (l *loader) optionalTemplateRetentionDays() int {
	raw, configured := l.lookup(EnvTemplateRetentionDays)
	if !configured {
		return 0
	}
	value, err := strconv.Atoi(strings.TrimSpace(raw))
	if err != nil || value < 1 || value > 3650 {
		l.add(EnvTemplateRetentionDays, "must be an integer between 1 and 3650")
		return 0
	}
	return value
}

func (l *loader) integer(key string, fallback, minimum, maximum int) int {
	value, ok := l.integerResult(key, fallback, minimum, maximum)
	if !ok {
		return 0
	}
	return value
}

func (l *loader) integerResult(key string, fallback, minimum, maximum int) (int, bool) {
	raw := strings.TrimSpace(l.raw(key))
	if raw == "" {
		return fallback, true
	}
	value, err := strconv.Atoi(raw)
	if err != nil {
		l.add(key, "must be an integer")
		return 0, false
	}
	if value < minimum {
		l.add(key, fmt.Sprintf("must be at least %d", minimum))
		return 0, false
	}
	if value > maximum {
		l.add(key, fmt.Sprintf("must be at most %d", maximum))
		return 0, false
	}
	return value, true
}

func (l *loader) logLevel() string {
	raw := strings.ToLower(strings.TrimSpace(l.raw(EnvLogLevel)))
	if raw == "" {
		return defaultLogLevel
	}
	switch raw {
	case "trace", "debug", "info", "warn", "error":
		return raw
	default:
		l.add(EnvLogLevel, "must be one of trace, debug, info, warn, error")
		return ""
	}
}

// logFormat accepts only the two standard slog encodings. Format controls
// encoding only; it never changes record visibility.
func (l *loader) logFormat() string {
	raw := strings.ToLower(strings.TrimSpace(l.raw(EnvLogFormat)))
	if raw == "" {
		return defaultLogFormat
	}
	switch raw {
	case "json", "text":
		return raw
	default:
		l.add(EnvLogFormat, "must be one of json, text")
		return ""
	}
}

func (l *loader) adminTransport() AdminTransport {
	raw := strings.ToLower(strings.TrimSpace(l.raw(EnvAdminTransport)))
	if raw == "" {
		l.add(EnvAdminTransport, "is required")
		return ""
	}
	transport := AdminTransport(raw)
	if !transport.Valid() {
		l.add(EnvAdminTransport, "must be proxy or loopback")
		return ""
	}
	return transport
}

// ScheduleSourceOfficialMiyinvertor is the only accepted schedule-source
// policy for this build. It is a policy value, not a source identity: it means
// Mykolaiv uses the official JSON source as primary with miyinvertor as
// fallback, while Dnipro uses miyinvertor only. There is no implicit default,
// so a missing or mistyped value fails startup instead of silently querying an
// unintended publisher.
const ScheduleSourceOfficialMiyinvertor = "official-miyinvertor"

// ScheduleSourceMiyinvertor is the persisted source identity retained for
// existing history. It is not accepted as an ENERGYMK_SCHEDULE_SOURCE policy
// value; operators must select ScheduleSourceOfficialMiyinvertor instead.
const ScheduleSourceMiyinvertor = "miyinvertor"

func (l *loader) scheduleSource() string {
	raw := strings.TrimSpace(l.raw(EnvScheduleSource))
	if raw == "" {
		l.add(EnvScheduleSource, "is required")
		return ""
	}
	if raw == ScheduleSourceMiyinvertor {
		l.add(EnvScheduleSource, "legacy single-source value is not accepted; must be "+ScheduleSourceOfficialMiyinvertor)
		return ""
	}
	if strings.Contains(raw, ",") {
		l.add(EnvScheduleSource, "must be the composite policy "+ScheduleSourceOfficialMiyinvertor+", not a source list")
		return ""
	}
	if raw != ScheduleSourceOfficialMiyinvertor {
		l.add(EnvScheduleSource, "must be "+ScheduleSourceOfficialMiyinvertor)
		return ""
	}
	return raw
}

// baseURL validates an absolute http or https base URL without credentials,
// query, or fragment. An empty value keeps the documented default.
func (l *loader) baseURL(key, fallback string) string {
	raw := l.text(key, fallback)
	parsed, err := url.Parse(raw)
	if err != nil {
		l.add(key, "must be an absolute http or https URL")
		return ""
	}
	if parsed.Scheme != "http" && parsed.Scheme != "https" {
		l.add(key, "must use the http or https scheme")
		return ""
	}
	if parsed.Hostname() == "" {
		l.add(key, "must include a host")
		return ""
	}
	if parsed.User != nil {
		l.add(key, "must not include credentials")
		return ""
	}
	if parsed.RawQuery != "" || parsed.Fragment != "" {
		l.add(key, "must not include a query or fragment")
		return ""
	}
	return raw
}

func (l *loader) address(key, value string) bool {
	host, port, err := net.SplitHostPort(value)
	if err != nil {
		l.add(key, "must be a host:port address")
		return false
	}
	_ = host // An empty host is a valid wildcard bind.
	if port == "" {
		l.add(key, "must be a host:port address")
		return false
	}
	number, err := strconv.Atoi(port)
	if err != nil || number < 1 || number > 65535 {
		l.add(key, "port must be between 1 and 65535")
		return false
	}
	return true
}

func (l *loader) cidr(key, value string) bool {
	if value == "" {
		return true
	}
	if _, _, err := net.ParseCIDR(value); err != nil {
		l.add(key, "must be a valid CIDR block")
		return false
	}
	return true
}
