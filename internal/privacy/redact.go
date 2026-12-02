package privacy

import (
	"context"
	"log/slog"
	"regexp"
	"strings"
)

// redacted replaces any sensitive value in log output.
const redacted = "[REDACTED]"

var (
	botTokenPattern = regexp.MustCompile(`\b\d{6,}:[A-Za-z0-9_-]{20,}\b`)
	totpPattern     = regexp.MustCompile(`\b[A-Z2-7]{16,}\b`)
	recoveryPattern = regexp.MustCompile(`\b[A-Z0-9]{4,10}-[A-Z0-9]{4,10}\b`)
)

// sensitive keys are dropped wholesale: their values are message bodies,
// identities, or credentials that must never reach a log.
var sensitiveKeys = map[string]struct{}{
	"body":            {},
	"text":            {},
	"message":         {},
	"message_body":    {},
	"payload":         {},
	"content":         {},
	"password":        {},
	"token":           {},
	"bot_token":       {},
	"secret":          {},
	"totp":            {},
	"totp_secret":     {},
	"recovery_code":   {},
	"recovery_codes":  {},
	"display_name":    {},
	"username":        {},
	"first_name":      {},
	"last_name":       {},
	"name":            {},
	"phone":           {},
	"phone_number":    {},
	"contact":         {},
	"contacts":        {},
	"address":         {},
	"message_history": {},
}

// Redactor removes configured secret values and recognizable secret patterns.
type Redactor struct {
	secrets []string
}

// NewRedactor creates a redactor. Values passed here are always removed from
// rendered messages and attribute values.
func NewRedactor(secrets ...string) *Redactor {
	filtered := make([]string, 0, len(secrets))
	for _, secret := range secrets {
		if secret != "" {
			filtered = append(filtered, secret)
		}
	}
	return &Redactor{secrets: filtered}
}

// Redact returns value with secrets and recognizable credentials replaced.
func (r *Redactor) Redact(value string) string {
	if value == "" {
		return value
	}
	for _, secret := range r.secrets {
		value = strings.ReplaceAll(value, secret, redacted)
	}
	value = botTokenPattern.ReplaceAllString(value, redacted)
	value = totpPattern.ReplaceAllString(value, redacted)
	value = recoveryPattern.ReplaceAllString(value, redacted)
	return value
}

// NewRedactingHandler wraps next so message bodies, names, and credentials are
// redacted before they are serialized.
func NewRedactingHandler(next slog.Handler, secrets ...string) slog.Handler {
	return &redactingHandler{next: next, redactor: NewRedactor(secrets...)}
}

type redactingHandler struct {
	next     slog.Handler
	redactor *Redactor
}

func (h *redactingHandler) Enabled(ctx context.Context, level slog.Level) bool {
	return h.next.Enabled(ctx, level)
}

func (h *redactingHandler) Handle(ctx context.Context, record slog.Record) error {
	clean := slog.NewRecord(record.Time, record.Level, h.redactor.Redact(record.Message), record.PC)
	record.Attrs(func(attr slog.Attr) bool {
		clean.AddAttrs(h.redactAttr(attr))
		return true
	})
	return h.next.Handle(ctx, clean)
}

func (h *redactingHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	clean := make([]slog.Attr, 0, len(attrs))
	for _, attr := range attrs {
		clean = append(clean, h.redactAttr(attr))
	}
	return &redactingHandler{next: h.next.WithAttrs(clean), redactor: h.redactor}
}

func (h *redactingHandler) WithGroup(name string) slog.Handler {
	return &redactingHandler{next: h.next.WithGroup(name), redactor: h.redactor}
}

func (h *redactingHandler) redactAttr(attr slog.Attr) slog.Attr {
	attr.Value = attr.Value.Resolve()
	if _, sensitive := sensitiveKeys[strings.ToLower(attr.Key)]; sensitive {
		return slog.String(attr.Key, redacted)
	}
	switch attr.Value.Kind() {
	case slog.KindString:
		return slog.String(attr.Key, h.redactor.Redact(attr.Value.String()))
	case slog.KindGroup:
		group := attr.Value.Group()
		clean := make([]any, 0, len(group))
		for _, member := range group {
			clean = append(clean, h.redactAttr(member))
		}
		return slog.Group(attr.Key, clean...)
	default:
		return attr
	}
}
