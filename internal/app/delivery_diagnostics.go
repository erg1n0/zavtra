package app

import (
	"context"
	"database/sql"
	"log/slog"
	"regexp"
	"time"

	"energy-mk/internal/delivery"
	"energy-mk/internal/logging"
	"energy-mk/internal/store"
)

// The outbox is the sole owner of delivery lifecycle records. Its own log
// surface may still carry intent keys, frozen group names and other
// identifiers, so the serving pipeline discards it and forwards only the
// fixed records below. Each forwarded record is rebuilt from an allowlisted,
// identifier-free attribute set: the opaque delivery identifier, the numeric
// attempt, bounded classes/states/kinds/reasons, and the frozen successor
// count. The source attribute map is never copied.
var (
	deliveryIDPattern = regexp.MustCompile(`^[0-9a-f]{32}$`)

	scopeTokenPattern = regexp.MustCompile(`^[a-z0-9][a-z0-9_-]{0,63}$`)
	// Queue identifiers are numeric dotted tokens ("1.1", "6.2") in the
	// schedule catalogue, so they cannot use the plain scope pattern.
	queueScopePattern       = regexp.MustCompile(`^[a-z0-9][a-z0-9._-]{0,63}$`)
	deliveryRetryClasses    = setOf("rate_limited", "unreachable")
	deliveryTerminalClasses = setOf(
		"rate_limited", "unreachable", "permanent", "recipient_blocked",
		"ambiguous", "crash_in_flight",
	)
	deliveryKinds = setOf(
		"prewarning", "late_warning", "start", "change", "digest",
		"cancellation", "restoration", "tomorrow_publication",
		"tomorrow_revision", "quiet_prewindow", "quiet_postwindow",
		"resume_summary", "emergency_warning", "announcement",
	)
	deliveryTerminalReasons = setOf(
		"rate_limited", "unreachable", "permanent", "recipient_blocked",
		"ambiguous", "crash_in_flight", "retry_budget_exhausted",
	)
	deliveryCancellationReasons = setOf(
		"recipient_missing", "deletion_requested", "stale_schedule",
		"cancelled_at_dispatch", "scope_changed", "boundary_superseded",
		"digest_superseded", "publication_superseded", "publication_unavailable",
		"source_epoch_changed", "source_switch", "unusable_schedule",
		"incompatible_source", "unknown_applicability", "missing_fetch",
		"future_fetch", "stale_fetch", "scope_mismatch", "validation_error",
		"refresh_unavailable", "refresh_conflict", "refresh_lease_lost",
		"cancelled", "shutdown", "announcement_cancelled",
		"announcement_recipient_ineligible",
	)
	deliverySkipReasons = setOf(
		"recipient_missing", "deletion_requested", "stale_schedule",
		"cancelled_at_dispatch", "scope_changed", "boundary_ineligible",
		"boundary_timing_invalid", "not_due", "manual_pause", "manual_pause_indefinite",
		"quiet_hours", "quiet", "expired", "expired_before_window_end",
		"unusable_schedule", "incompatible_source", "unknown_applicability",
		"missing_fetch", "future_fetch", "stale_fetch", "scope_mismatch",
		"source_epoch_changed", "validation_error", "refresh_unavailable",
		"refresh_conflict", "refresh_lease_lost", "cancelled",
		"batch_hook_missing", "recipient_blocked", "announcement_recipient_ineligible",
	)
	deliveryTerminalStates = setOf("failed", "blocked", "uncertain")
	// A secondary cleanup failure is classified by the cleanup owner, so it
	// keeps its own class in addition to the terminal send classes.
	deliveryCleanupClasses = setOf("internal")
	deliveryCleanupStages  = setOf("persist", "cleanup")
	deliveryPartialReasons = setOf(
		"part_predecessor_cancelled", "part_predecessor_failed",
		"part_predecessor_uncertain", "part_predecessor_blocked",
		"part_predecessor_skipped", "part_predecessor_expired",
	)
)

func setOf(values ...string) map[string]struct{} {
	set := make(map[string]struct{}, len(values))
	for _, value := range values {
		set[value] = struct{}{}
	}
	return set
}

func deliveryBool(set map[string]struct{}, value string) bool {
	_, ok := set[value]
	return ok
}
func validDecisionReason(reason string, legacy map[string]struct{}) bool {
	return deliveryBool(legacy, reason) || store.ReasonCode(reason).Validate() == nil
}

// forwardedIdentityMessage lists records whose delivery identity is handed to
// this boundary raw and replaced here with the opaque correlation. Ordinary
// lifecycle records still require the hex delivery identity up front.
func forwardedIdentityMessage(msg string) bool {
	switch msg {
	case logging.MsgNotificationDecisionCommitted, logging.MsgDeliveryTerminal,
		logging.MsgDeliveryTerminalSkip, logging.MsgDeliveryCancellation:
		return true
	}
	return false
}

// decisionFacts are the committed decision attributes carried by the existing
// terminal records. A record carries either the complete validated set or none
// of it; a partial or invalid set drops the record instead of forwarding it.
type decisionFacts struct {
	reasonCode, decidedAt           string
	version                         int64
	versionOK                       bool
	source, region, operator, queue string
}

func (d decisionFacts) present() bool {
	return d.reasonCode != "" || d.decidedAt != "" || d.versionOK
}

func (d decisionFacts) valid() bool {
	if !d.present() {
		return true
	}
	if store.ReasonCode(d.reasonCode).Validate() != nil ||
		!d.versionOK || d.version != 1 {
		return false
	}
	if _, err := time.Parse(time.RFC3339Nano, d.decidedAt); err != nil {
		return false
	}
	for _, scope := range []string{d.source, d.region, d.operator} {
		if scope != "" && !scopeTokenPattern.MatchString(scope) {
			return false
		}
	}
	return d.queue == "" || queueScopePattern.MatchString(d.queue)
}

func (d decisionFacts) appendTo(forward *slog.Record) {
	if !d.present() {
		return
	}
	forward.AddAttrs(
		slog.String("reason_code", d.reasonCode),
		slog.Int64("description_version", d.version),
		slog.String("decided_at", d.decidedAt))
	if d.source != "" {
		forward.AddAttrs(slog.String("source", d.source))
	}
	if d.region != "" {
		forward.AddAttrs(slog.String("region", d.region))
	}
	if d.operator != "" {
		forward.AddAttrs(slog.String("operator", d.operator))
	}
	if d.queue != "" {
		forward.AddAttrs(slog.String("queue", d.queue))
	}
}

// validForwardedID bounds the raw identity the outbox and quiet boundary hand
// to this redacting handler. Delivery identities are opaque tokens (hex
// outbox IDs and base32 frozen IDs), so only alphanumerics plus dash and
// underscore are accepted; separators and punctuation that belong to dedup or
// frozen group keys drop the record instead of being hashed into a
// correlation.
func validForwardedID(raw string) bool {
	if raw == "" || len(raw) > 128 {
		return false
	}
	for _, r := range raw {
		switch {
		case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r >= '0' && r <= '9':
		case r == '-' || r == '_':
		default:
			return false
		}
	}
	return true
}

// newDeliveryDiagnostics returns a logger that forwards only validated
// delivery lifecycle records to the process logger. A nil logger stays
// silent. The outbox's messages and levels are unchanged; only records whose
// every forwarded value belongs to its closed set reach the process surface.
// emitDeliveryDecisions forwards committed delivery decisions through the
// redacting boundary. Callers pass the process logger; raw identities never
// reach it.
func emitDeliveryDecisions(ctx context.Context, log *slog.Logger, db *sql.DB, changes []store.TerminalChange, kind string) {
	if log == nil || len(changes) == 0 {
		return
	}
	delivery.EmitCommittedDecisions(ctx, newDeliveryDiagnostics(log), db, changes, kind, 0, delivery.ClassPermanent, "")
}

func newDeliveryDiagnostics(log *slog.Logger) *slog.Logger {
	if log == nil {
		return slog.New(slog.DiscardHandler)
	}
	return slog.New(&deliveryDiagnosticsHandler{inner: log.Handler()})
}

type deliveryDiagnosticsHandler struct {
	inner slog.Handler
}

func (h *deliveryDiagnosticsHandler) Enabled(ctx context.Context, level slog.Level) bool {
	return h.inner.Enabled(ctx, level)
}

func (h *deliveryDiagnosticsHandler) Handle(ctx context.Context, record slog.Record) error {
	if record.Level != slog.LevelInfo && record.Level != slog.LevelError {
		return nil
	}
	var (
		deliveryID, class, state, kind, reason, stage          string
		reasonCode, decidedAt, source, region, operator, queue string
		descriptionVersion, attempt, cancelled                 int64
		idOK, attemptOK, cancelledOK, descriptionVersionOK     bool
	)
	record.Attrs(func(attr slog.Attr) bool {
		switch attr.Key {
		case "delivery_id":
			if attr.Value.Kind() == slog.KindString {
				deliveryID, idOK = attr.Value.String(), true
			}
		case "error_class":
			if attr.Value.Kind() == slog.KindString {
				class = attr.Value.String()
			}
		case "delivery_state":
			if attr.Value.Kind() == slog.KindString {
				state = attr.Value.String()
			}
		case "kind":
			if attr.Value.Kind() == slog.KindString {
				kind = attr.Value.String()
			}
		case "reason":
			if attr.Value.Kind() == slog.KindString {
				reason = attr.Value.String()
			}
		case "reason_code":
			if attr.Value.Kind() == slog.KindString {
				reasonCode = attr.Value.String()
			}
		case "decided_at":
			if attr.Value.Kind() == slog.KindString {
				decidedAt = attr.Value.String()
			}
		case "description_version":
			if attr.Value.Kind() == slog.KindInt64 {
				descriptionVersion, descriptionVersionOK = attr.Value.Int64(), true
			}
		case "source":
			if attr.Value.Kind() == slog.KindString {
				source = attr.Value.String()
			}
		case "region":
			if attr.Value.Kind() == slog.KindString {
				region = attr.Value.String()
			}
		case "operator":
			if attr.Value.Kind() == slog.KindString {
				operator = attr.Value.String()
			}
		case "queue":
			if attr.Value.Kind() == slog.KindString {
				queue = attr.Value.String()
			}
		case "stage":
			if attr.Value.Kind() == slog.KindString {
				stage = attr.Value.String()
			}
		case "attempt":
			if attr.Value.Kind() == slog.KindInt64 {
				attempt, attemptOK = attr.Value.Int64(), true
			}
		case "cancelled":
			if attr.Value.Kind() == slog.KindInt64 {
				cancelled, cancelledOK = attr.Value.Int64(), true
			}
		}
		return true
	})
	if idOK && !forwardedIdentityMessage(record.Message) && !deliveryIDPattern.MatchString(deliveryID) {
		return nil
	}
	if attemptOK && attempt <= 0 {
		return nil
	}
	decision := decisionFacts{
		reasonCode: reasonCode, decidedAt: decidedAt,
		version: descriptionVersion, versionOK: descriptionVersionOK,
		source: source, region: region, operator: operator, queue: queue,
	}
	forward := slog.NewRecord(record.Time, record.Level, record.Message, record.PC)
	addCorrelation := func() {
		if idOK {
			forward.AddAttrs(slog.String("delivery_id", store.NotificationDeliveryCorrelation(deliveryID)))
		}
		if attemptOK {
			forward.AddAttrs(slog.Int64("attempt", attempt))
		}
	}
	switch record.Message {
	case logging.MsgNotificationDecisionCommitted:
		// Pre-intent quiet-summary suppressions have no existing operational
		// record. The raw identity is deliberately forwarded from the quiet
		// boundary; only this boundary replaces it with the shared opaque
		// correlation. Frozen identities are not hex, so a hex check would drop
		// legitimate decisions.
		if !idOK || !validForwardedID(deliveryID) || !decision.present() || !decision.valid() {
			return nil
		}
		forward.AddAttrs(slog.String("delivery_id", store.NotificationDeliveryCorrelation(deliveryID)))
		decision.appendTo(&forward)
	case logging.MsgDeliveryRetryScheduled:
		if !idOK || !attemptOK || !deliveryBool(deliveryRetryClasses, class) ||
			state != "pending" || !deliveryBool(deliveryKinds, kind) || reason != "retryable" {
			return nil
		}
		addCorrelation()
		forward.AddAttrs(
			slog.String("error_class", class),
			slog.String("delivery_state", state),
			slog.String("kind", kind),
			slog.String("reason", reason),
		)
	case logging.MsgDeliveryTerminal:
		if !deliveryBool(deliveryTerminalClasses, class) ||
			!deliveryBool(deliveryTerminalStates, state) ||
			!deliveryBool(deliveryKinds, kind) ||
			(idOK && !validForwardedID(deliveryID)) || !decision.valid() {
			return nil
		}
		if reason != "" && !validDecisionReason(reason, deliveryTerminalReasons) {
			return nil
		}
		addCorrelation()
		forward.AddAttrs(
			slog.String("error_class", class),
			slog.String("delivery_state", state),
			slog.String("kind", kind),
		)
		if reason != "" {
			forward.AddAttrs(slog.String("reason", reason))
		}
		decision.appendTo(&forward)
	case logging.MsgDeliveryRestartUncertain:
		if !idOK || !attemptOK || class != "crash_in_flight" || state != "uncertain" ||
			!deliveryBool(deliveryKinds, kind) || reason != "restart" {
			return nil
		}
		addCorrelation()
		forward.AddAttrs(
			slog.String("error_class", class),
			slog.String("delivery_state", state),
			slog.String("kind", kind),
			slog.String("reason", reason),
		)
	case logging.MsgDeliveryCancellation:
		if !idOK || !validForwardedID(deliveryID) || state != "cancelled" ||
			!deliveryBool(deliveryKinds, kind) ||
			!validDecisionReason(reason, deliveryCancellationReasons) || !decision.valid() {
			return nil
		}
		addCorrelation()
		forward.AddAttrs(
			slog.String("delivery_state", state),
			slog.String("kind", kind),
			slog.String("reason", reason),
		)
		decision.appendTo(&forward)
	case logging.MsgDeliveryTerminalSkip:
		if !idOK || !validForwardedID(deliveryID) || state != "skipped" ||
			!deliveryBool(deliveryKinds, kind) ||
			!validDecisionReason(reason, deliverySkipReasons) || !decision.valid() {
			return nil
		}
		addCorrelation()
		forward.AddAttrs(
			slog.String("delivery_state", state),
			slog.String("kind", kind),
			slog.String("reason", reason),
		)
		decision.appendTo(&forward)
	case logging.MsgCleanupFailed:
		if !idOK ||
			!(deliveryBool(deliveryTerminalClasses, class) || deliveryBool(deliveryCleanupClasses, class)) ||
			reason != "cleanup_failed" {
			return nil
		}
		addCorrelation()
		forward.AddAttrs(slog.String("error_class", class))
		if deliveryBool(deliveryCleanupStages, stage) {
			forward.AddAttrs(slog.String("stage", stage))
		}
		forward.AddAttrs(slog.String("reason", reason))
	case logging.MsgFrozenSuccessorsCancelled:
		if !deliveryBool(deliveryKinds, kind) ||
			!deliveryBool(deliveryPartialReasons, reason) ||
			!cancelledOK || cancelled <= 0 {
			return nil
		}
		forward.AddAttrs(
			slog.String("kind", kind),
			slog.String("reason", reason),
			slog.Int64("cancelled", cancelled),
		)
	default:
		return nil
	}
	return h.inner.Handle(ctx, forward)
}

func (h *deliveryDiagnosticsHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	return &deliveryDiagnosticsHandler{inner: h.inner.WithAttrs(attrs)}
}

func (h *deliveryDiagnosticsHandler) WithGroup(name string) slog.Handler {
	return &deliveryDiagnosticsHandler{inner: h.inner.WithGroup(name)}
}
