package logging

import (
	"context"
	"log/slog"
	"strings"
)

// Fixed Svitlo diagnostic messages. EmitSvitlo ignores any other message.
const (
	// MsgSvitloAttempt reports one bounded regional metadata attempt outcome.
	MsgSvitloAttempt = "svitlo regional attempt"
	// MsgSvitloOperatorResult reports one bounded per-operator metadata outcome.
	MsgSvitloOperatorResult = "svitlo operator result"
	// MsgSvitloHistoryGap reports an ancillary metadata history gap.
	MsgSvitloHistoryGap = "svitlo history gap"
	// MsgSvitloCleanup reports one bounded Svitlo metadata cleanup pass.
	MsgSvitloCleanup = "svitlo history cleanup"
)

const (
	keySvitloEndpoint        = "endpoint_id"
	keySvitloGrantGeneration = "grant_generation"
	keySvitloAttemptID       = "attempt_id"
	keySvitloGroupID         = "group_id"
	keySvitloClass           = "class"
)

var (
	svitloMessages = stringSet(
		MsgSvitloAttempt, MsgSvitloOperatorResult, MsgSvitloHistoryGap, MsgSvitloCleanup,
	)

	svitloSourceValues   = stringSet("svitlo")
	svitloRegionValues   = stringSet("mykolaiv", "dnipro", "odesa")
	svitloOperatorValues = stringSet("mykolaivoblenergo", "dnem", "tsek", "dtek-odesa")
	svitloEndpointValues = stringSet("mykolaiv", "dnipro", "dnipro-cek", "odesa")
	svitloClassValues    = stringSet(
		"ok", "accepted", "rejected", "failed", "confirmed", "unknown",
		"unattempted", "pending", "transport", "read", "status", "cancelled",
		"timeout", "parse", "validation", "lease", "storage", "capacity",
		"history_gap", "invalid", "fenced",
	)

	svitloFieldKeys = stringSet(
		keyComponent, keySource, keyRegion, keyOperator,
		keySvitloEndpoint, keySvitloGrantGeneration,
		keySvitloAttemptID, keySvitloGroupID, keySvitloClass, keyCount,
	)
)

// SvitloField is one validated attribute of a Svitlo diagnostic record. It can
// only be built through the constructors below; a disallowed or raw value
// yields a zero field that is dropped before emission.
type SvitloField struct {
	key   string
	value slog.Value
	ok    bool
}

// SvitloComponent names the bounded emitting component.
func SvitloComponent(raw string) SvitloField {
	return svitloTokenField(keyComponent, raw, componentValues)
}

// SvitloSource is the reserved Svitlo source identifier.
func SvitloSource(raw string) SvitloField {
	return svitloTokenField(keySource, raw, svitloSourceValues)
}

// SvitloRegion is one approved Svitlo region identifier.
func SvitloRegion(raw string) SvitloField {
	return svitloTokenField(keyRegion, raw, svitloRegionValues)
}

// SvitloOperator is one approved Svitlo operator identifier.
func SvitloOperator(raw string) SvitloField {
	return svitloTokenField(keyOperator, raw, svitloOperatorValues)
}

// SvitloEndpoint is one approved bounded endpoint identifier. Raw URLs are
// never accepted.
func SvitloEndpoint(raw string) SvitloField {
	return svitloTokenField(keySvitloEndpoint, raw, svitloEndpointValues)
}

// SvitloGrantGeneration is the positive bounded authorization generation.
func SvitloGrantGeneration(generation int64) SvitloField {
	if generation < 1 || generation > 1_000_000_000 {
		return SvitloField{}
	}
	return SvitloField{
		key:   keySvitloGrantGeneration,
		value: slog.Int64Value(generation),
		ok:    true,
	}
}

// SvitloAttemptID is a server-generated bounded attempt identifier.
func SvitloAttemptID(raw string) SvitloField {
	return svitloIDField(keySvitloAttemptID, raw, "svitlo-attempt-")
}

// SvitloGroupID is a server-generated bounded group identifier.
func SvitloGroupID(raw string) SvitloField {
	return svitloIDField(keySvitloGroupID, raw, "svitlo-group-")
}

func svitloIDField(key, raw, prefix string) SvitloField {
	if len(raw) != len(prefix)+32 || !strings.HasPrefix(raw, prefix) {
		return SvitloField{}
	}
	for _, r := range raw[len(prefix):] {
		if (r < '0' || r > '9') && (r < 'a' || r > 'f') {
			return SvitloField{}
		}
	}
	return SvitloField{key: key, value: slog.StringValue(raw), ok: true}
}

// SvitloClass is a bounded transport, parse, commit, history or failure class.
func SvitloClass(raw string) SvitloField {
	return svitloTokenField(keySvitloClass, raw, svitloClassValues)
}

func svitloTokenField(key, raw string, allowed map[string]struct{}) SvitloField {
	value, ok := canonicalToken(raw)
	if !ok {
		return SvitloField{}
	}
	if allowed != nil {
		if _, found := allowed[value]; !found {
			return SvitloField{}
		}
	}
	return SvitloField{key: key, value: slog.StringValue(value), ok: true}
}

// SvitloCount is a bounded non-negative count.
func SvitloCount(n int64) SvitloField {
	if n < 0 || n > 1_000_000 {
		return SvitloField{}
	}
	return SvitloField{key: keyCount, value: slog.Int64Value(n), ok: true}
}

// EmitSvitlo writes one Svitlo diagnostic record using only the closed Svitlo
// field allowlist. Unknown messages, disallowed levels and disallowed or raw
// field values are dropped before emission.
func EmitSvitlo(log *slog.Logger, level slog.Level, msg string, fields ...SvitloField) {
	EmitSvitloContext(context.Background(), log, level, msg, fields...)
}

// EmitSvitloContext is EmitSvitlo with the caller's context.
func EmitSvitloContext(ctx context.Context, log *slog.Logger, level slog.Level, msg string, fields ...SvitloField) {
	if log == nil || ctx == nil {
		return
	}
	if _, allowed := svitloMessages[msg]; !allowed {
		return
	}
	switch level {
	case slog.LevelDebug, slog.LevelInfo, slog.LevelWarn, slog.LevelError:
	default:
		return
	}
	log.LogAttrs(ctx, level, msg, svitloAttrs(fields)...)
}

func svitloAttrs(fields []SvitloField) []slog.Attr {
	attrs := make([]slog.Attr, 0, len(fields))
	seen := make(map[string]struct{}, len(fields))
	for _, field := range fields {
		if !field.ok {
			continue
		}
		if _, allowed := svitloFieldKeys[field.key]; !allowed {
			continue
		}
		if _, duplicate := seen[field.key]; duplicate {
			continue
		}
		seen[field.key] = struct{}{}
		attrs = append(attrs, slog.Attr{Key: field.key, Value: field.value})
	}
	return attrs
}
