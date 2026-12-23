package logging

import (
	"context"
	"log/slog"
	"time"
)

// Envelope key set. Operational records carry the built-in time/level/msg
// fields, one component and applicable scope stamps, plus only the allowlisted
// scalar facts below. Inherited attributes and groups are filtered here as
// well, so a forged value cannot enter through With or WithGroup.
const (
	AttrTraceID = "trace_id"

	keyOutcome         = "outcome"
	keyWaitMS          = "wait_ms"
	keyScanned         = "scanned"
	keySkipped         = "skipped"
	keyApplied         = "applied"
	keyAffectedRows    = "affected_rows"
	keyBudgetSaturated = "budget_saturated"
	keyCancelled       = "cancelled"
	keyDatabaseClass   = "class"
)

// envelopeStringFields maps an allowlisted key to its existing constructor so
// handler-level validation and the typed builders share one closed value set.
var envelopeStringFields = map[string]func(string) Field{
	keyComponent:      Component,
	keyStage:          Stage,
	keyOperation:      Operation,
	keyReason:         Reason,
	keyErrorClass:     ErrorClass,
	keySource:         Source,
	keyPreviousSource: PreviousSource,
	keyFallbackSource: FallbackSource,
	keyRegion:         Region,
	keyOperator:       Operator,
	keyRole:           Role,
	keyAction:         Action,
	keyMethod:         Method,
	keyIOOperation:    IOOperation,
	keyIOReason:       IOReason,
	keyDeliveryID:     DeliveryID,
	keyPanicClass:     PanicClass,
	keyDeliveryState:  DeliveryState,
	keyKind:           Kind,
	keyLogLevel:       LogLevel,
	keySourcePolicy:   SourcePolicy,
	keyRevision:       CanonicalRevision,
	keyQueue:          Queue,
	keyDateLabel:      DateLabel,
	keyReasonCode:     DecisionReason,
	keySignal:         Signal,
}

// envelopeHandler validates every inherited attribute at With time and every
// attribute of an operational record at Handle time. Non-operational legacy
// diagnostics keep their own contract until they migrate to the typed events.
type envelopeHandler struct {
	inner slog.Handler
	keys  map[string]struct{}
	depth int
}

func newEnvelopeHandler(inner slog.Handler) slog.Handler {
	return &envelopeHandler{inner: inner}
}

func (h *envelopeHandler) Enabled(ctx context.Context, level slog.Level) bool {
	return h.inner.Enabled(ctx, level)
}

func (h *envelopeHandler) Handle(ctx context.Context, record slog.Record) error {
	if h.depth > 0 {
		// Groups are rejected: only the record envelope remains.
		return h.inner.Handle(ctx, stripAttrs(record))
	}
	if !envelopeRecord(record.Message) {
		return h.inner.Handle(ctx, record)
	}
	seen := make(map[string]struct{}, len(h.keys)+record.NumAttrs())
	for key := range h.keys {
		seen[key] = struct{}{}
	}
	forward := slog.NewRecord(record.Time, record.Level, record.Message, record.PC)
	record.Attrs(func(attr slog.Attr) bool {
		if _, duplicate := seen[attr.Key]; duplicate {
			return true
		}
		valid, ok := validateEnvelopeAttr(attr)
		if !ok {
			return true
		}
		seen[valid.Key] = struct{}{}
		forward.AddAttrs(valid)
		return true
	})
	return h.inner.Handle(ctx, forward)
}

func (h *envelopeHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	if len(attrs) == 0 || h.depth > 0 {
		return h
	}
	valid := make([]slog.Attr, 0, len(attrs))
	keys := make(map[string]struct{}, len(h.keys)+len(attrs))
	for key := range h.keys {
		keys[key] = struct{}{}
	}
	for _, attr := range attrs {
		if _, duplicate := keys[attr.Key]; duplicate {
			continue
		}
		value, ok := validateEnvelopeAttr(attr)
		if !ok {
			continue
		}
		keys[value.Key] = struct{}{}
		valid = append(valid, value)
	}
	if len(valid) == 0 {
		return h
	}
	return &envelopeHandler{inner: h.inner.WithAttrs(valid), keys: keys, depth: h.depth}
}

func (h *envelopeHandler) WithGroup(string) slog.Handler {
	return &envelopeHandler{inner: h.inner, keys: h.keys, depth: h.depth + 1}
}

func stripAttrs(record slog.Record) slog.Record {
	return slog.NewRecord(record.Time, record.Level, record.Message, record.PC)
}

func envelopeRecord(msg string) bool {
	if _, ok := operationalMessages[msg]; ok {
		return true
	}
	if _, ok := routineDebugMessages[msg]; ok {
		return true
	}
	return msg == MsgDatabaseInitialization || msg == MsgDatabaseTransaction || msg == MsgDatabaseCleanup || msg == MsgDatabaseStep
}

// validateEnvelopeAttr returns the normalized attribute only when its key is
// closed and its scalar value passes the matching constructor. Groups, Any
// values (including LogValuers), reserved envelope keys and unknown keys are
// rejected without formatting the value.
func validateEnvelopeAttr(attr slog.Attr) (slog.Attr, bool) {
	switch attr.Key {
	case slog.TimeKey, slog.LevelKey, slog.MessageKey:
		return slog.Attr{}, false
	}
	switch attr.Key {
	case AttrRequestID, AttrJobID, AttrTraceID:
		if attr.Value.Kind() != slog.KindString || !validCorrelationID(attr.Value.String()) {
			return slog.Attr{}, false
		}
		return attr, true
	case keyStack:
		if attr.Value.Kind() != slog.KindString {
			return slog.Attr{}, false
		}
		frames := attr.Value.String()
		if frames == "" || sanitizeFrames(frames) != frames {
			return slog.Attr{}, false
		}
		return attr, true
	case keyDecidedAt:
		if attr.Value.Kind() != slog.KindString {
			return slog.Attr{}, false
		}
		at, err := time.Parse(time.RFC3339Nano, attr.Value.String())
		if err != nil || at.IsZero() {
			return slog.Attr{}, false
		}
		return attr, true
	}

	switch attr.Value.Kind() {
	case slog.KindString:
		var vocabulary map[string]struct{}
		switch attr.Key {
		case keyOutcome:
			vocabulary = persistenceOutcomes
		case "rollback":
			vocabulary = rollbackOutcomes
		case keyOperation:
			vocabulary = persistenceOperations
		case keyStage:
			vocabulary = persistenceStages
		}
		if _, ok := vocabulary[attr.Value.String()]; ok {
			return attr, true
		}
		constructor, ok := envelopeStringFields[attr.Key]
		if !ok {
			return slog.Attr{}, false
		}
		field := constructor(attr.Value.String())
		if !field.ok || field.key != attr.Key {
			return slog.Attr{}, false
		}
		return slog.Attr{Key: attr.Key, Value: field.value}, true
	case slog.KindInt64:
		n := attr.Value.Int64()
		if !validEnvelopeInt(attr.Key, n) {
			return slog.Attr{}, false
		}
		return attr, true
	case slog.KindBool:
		if attr.Key != keyConnectionReused && attr.Key != keyBudgetSaturated {
			return slog.Attr{}, false
		}
		return attr, true
	default:
		return slog.Attr{}, false
	}
}

func validEnvelopeInt(key string, n int64) bool {
	switch key {
	case keyStatus:
		return n >= 100 && n <= 599
	case keyDurationMS, keyWaitMS, keyObservedMS, keyPeakMS, keyEpisodeMS:
		return n >= 0 && n <= 24*60*60*1000
	case keyPollIntervalMS, keyEvalIntervalMS:
		return n >= 1 && n <= 86_400_000
	case keyAttempt, keyCancelled:
		return n >= 1 && n <= 1_000_000
	case keyCount, keyWindowCount, keyScanned, keySkipped, keyApplied, keyAffectedRows:
		return n >= 0 && n <= 1_000_000
	case keyEpoch:
		return n >= 0 && n <= 1_000_000_000
	case keyDescriptionVersion:
		return n == 1
	case keyMigrationPosition:
		return n >= 1 && n <= 999
	default:
		return false
	}
}

// validCorrelationID accepts the bounded server-generated identifiers used for
// request, job and trace stamps. Whitespace, newlines and quoted content are
// rejected, so a forged stamp cannot inject a record.
func validCorrelationID(raw string) bool {
	if raw == "" || len(raw) > 128 {
		return false
	}
	for _, r := range raw {
		switch {
		case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r >= '0' && r <= '9':
		case r == '-', r == '_', r == '.', r == ':':
		default:
			return false
		}
	}
	return true
}
