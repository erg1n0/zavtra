package delivery

import (
	"context"
	"log/slog"

	"energy-mk/internal/logging"
)

// ClosureEvidence is the identifier-free decision fact set of one changed
// digest closure. The key is a stable opaque source for correlation; it is
// projected by the app redacting boundary before reaching the process log.
type ClosureEvidence struct {
	Key, ReasonCode, DecidedAt      string
	Source, Region, Operator, Queue string
	Attempt                         int
}

type closureBufferKey struct{}

func withClosureBuffer(ctx context.Context) (context.Context, *[]ClosureEvidence) {
	if existing, ok := ctx.Value(closureBufferKey{}).(*[]ClosureEvidence); ok && existing != nil {
		return ctx, existing
	}
	buffer := &[]ClosureEvidence{}
	return context.WithValue(ctx, closureBufferKey{}, buffer), buffer
}

// BufferClosure records changed closure facts on the current transaction's
// in-memory buffer. Nothing is emitted until the outermost commit succeeds.
func BufferClosure(ctx context.Context, evidence ClosureEvidence) {
	if buffer, ok := ctx.Value(closureBufferKey{}).(*[]ClosureEvidence); ok && buffer != nil {
		*buffer = append(*buffer, evidence)
	}
}

// flushClosures emits only after a confirmed commit. A rollback or unknown
// outcome never reaches this call, so uncommitted facts are simply discarded.
func (o *Outbox) flushClosures(ctx context.Context, buffer *[]ClosureEvidence) {
	if buffer == nil {
		return
	}
	for _, evidence := range *buffer {
		EmitClosureEvidence(ctx, o.log, evidence)
	}
	*buffer = (*buffer)[:0]
}

// streamClosure emits one immediately after a standalone transaction commits.
func streamClosure(ctx context.Context, log *slog.Logger, evidence ClosureEvidence) {
	EmitClosureEvidence(ctx, log, evidence)
}

// EmitClosureEvidence writes one `notification decision committed` record.
// Only the opaque correlation, bounded catalogue code, fixed version,
// decision instant, known scope, and optional numeric attempt are carried.
func EmitClosureEvidence(ctx context.Context, log *slog.Logger, evidence ClosureEvidence) {
	if log == nil || evidence.Key == "" {
		return
	}
	fields := []logging.Field{
		logging.Component(logging.ComponentDelivery),
		logging.ForwardedDeliveryID(evidence.Key),
		logging.DecisionReason(evidence.ReasonCode),
		logging.DecisionVersion(1),
		logging.DecidedAt(parseTime(evidence.DecidedAt)),
	}
	if evidence.Source != "" {
		fields = append(fields, logging.Source(evidence.Source))
	}
	if evidence.Region != "" {
		fields = append(fields, logging.Region(evidence.Region))
	}
	if evidence.Operator != "" {
		fields = append(fields, logging.Operator(evidence.Operator))
	}
	if evidence.Queue != "" {
		fields = append(fields, logging.Queue(evidence.Queue))
	}
	if evidence.Attempt > 0 {
		fields = append(fields, logging.Attempt(evidence.Attempt))
	}
	logging.EmitContext(ctx, log, slog.LevelInfo, logging.MsgNotificationDecisionCommitted, fields...)
}

// ClosureReasonCode maps a persisted batch close reason onto the existing
// immutable reason catalogue. No raw reason text, suppression error, or
// identity is used as a log value.
func ClosureReasonCode(reason, suppressReason string) string {
	switch reason {
	case "sent":
		return "batch_reserved"
	case "failed":
		return "delivery_rejected"
	case "blocked":
		return "recipient_blocked"
	case "cancelled", "shutdown":
		return "shutdown"
	case "skipped", "expired":
		return "batch_closed"
	case "invalidated":
		return "notifications_disabled"
	case "settings_off":
		return "batch_settings_off"
	case "urgent_only":
		return "urgent_only"
	case "noop":
		return "digest_no_net_changes"
	case "superseded", "duplicate_of_previous_source":
		return "superseded"
	case "suspended":
		return "applicability_unknown"
	case "suppressed":
		switch suppressReason {
		case "pause":
			return "manual_pause"
		case "quiet":
			return "quiet_hours"
		case "emergency":
			return "emergency_active"
		default:
			return "applicability_unknown"
		}
	default:
		return "batch_closed"
	}
}
