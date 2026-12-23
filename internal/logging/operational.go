package logging

import (
	"context"
	"log/slog"
	"reflect"
	"regexp"
	"runtime"
	"strconv"
	"strings"
	"time"
)

// Operational event contract.
//
// The helpers in this file are the single place that defines which operational
// records the service may write, at which fixed messages, and with which
// bounded attributes. Every call site builds a fresh record from Field values;
// no raw error object, error text, attribute map, or identity value is
// accepted. Emit drops an attribute instead of widening the surface when its
// key or value is not allowed.
//
// The same contract governs the panic boundary in logging.go: a recovered
// panic is recorded once with a bounded panic_class and a frame-only stack.

// Fixed operational messages. Only these messages are written by this
// contract; Emit ignores any other string.
const (
	// MsgOutboundRequestFailed reports one failed outbound HTTP exchange
	// attempt, either retryable (warn) or terminal (error).
	MsgOutboundRequestFailed = "outbound request failed"
	// MsgSourceOperatorFailed reports one operator-scoped parse, provenance,
	// normalization, validation, or commit failure after a shared success.
	MsgSourceOperatorFailed = "source operator failed"
	// MsgContentChanged reports a committed durable schedule content change.
	MsgContentChanged = "schedule content changed"
	// MsgHealthTransition reports a committed source health failure or
	// suspension transition.
	MsgHealthTransition = "source health changed"
	// MsgHealthRecovered reports a committed source health recovery.
	MsgHealthRecovered = "source health recovered"
	// MsgSourceSwitchCommitted reports a committed dynamic source activation
	// or switch.
	MsgSourceSwitchCommitted = "source switch committed"
	// MsgSourceSwitchFailed reports a failed source switch attempt.
	MsgSourceSwitchFailed = "source switch failed"
	// MsgDeliveryRetryScheduled reports a committed outbox retry scheduling
	// transition.
	MsgDeliveryRetryScheduled = "delivery retry scheduled"
	// MsgDeliveryTerminal reports a committed terminal delivery failure,
	// block, or uncertainty (see DeliveryState).
	MsgDeliveryTerminal = "delivery terminal failure"
	// MsgDeliveryRestartUncertain reports a delivery left uncertain by a
	// restart.
	MsgDeliveryRestartUncertain = "delivery attempt uncertain after restart"
	// MsgDeliveryCancellation reports a committed terminal delivery
	// cancellation or suppression.
	MsgDeliveryCancellation = "delivery terminal cancellation"
	// MsgDeliveryTerminalSkip reports a committed terminal delivery skip.
	MsgDeliveryTerminalSkip = "delivery terminal skip"
	// MsgFrozenSuccessorsCancelled reports frozen part successors cancelled by
	// a committed terminal transition.
	MsgFrozenSuccessorsCancelled = "frozen successors cancelled"
	// MsgCleanupFailed reports a secondary cleanup failure independent of the
	// primary outcome.
	MsgCleanupFailed = "cleanup failed"
	// MsgInternalStorageFault reports an internal storage or audit fault,
	// distinct from an ordinary denial or not-found outcome.
	MsgInternalStorageFault = "internal storage failure"
	// MsgInternalAuthFault reports an internal authentication fault, distinct
	// from an ordinary denial, expiry, or revocation.
	MsgInternalAuthFault = "internal authentication failure"
	// MsgRetentionOverrideMalformed reports an unparseable stored retention
	// override while the default policy stays in effect.
	MsgRetentionOverrideMalformed = "retention override malformed"
	// MsgRetentionPurgeFailed reports a failed retention purge job.
	MsgRetentionPurgeFailed = "retention purge failed"
	// MsgPanicRecovered reports one recovered panic at its owning boundary.
	MsgPanicRecovered = "panic recovered"
	// MsgSchedulerRoundFailed reports one failed scheduled round owned by the
	// scheduler boundary.
	MsgSchedulerRoundFailed = "scheduler round failed"
	// MsgSchedulerLeaseFailed reports a failed scheduler lease acquire or
	// release operation.
	MsgSchedulerLeaseFailed = "scheduler lease failed"
	// MsgServiceFailed reports a failing service runtime boundary such as the
	// HTTP server or a stopped pipeline component.
	MsgServiceFailed = "service failed"
	// MsgHTTPServerError reports one standard library HTTP server error. The
	// adapter records it at DEBUG because net/http reports benign second
	// response writes and TLS noise there as well as genuine faults.
	MsgHTTPServerError               = "http server error"
	MsgServiceStarted                = "service started"
	MsgServiceStopped                = "service stopped"
	MsgSourceDecision                = "source decision"
	MsgScheduleRevision              = "schedule revision"
	MsgTelegramPollCompleted         = "telegram poll completed"
	MsgJobRoundCompleted             = "job round completed"
	MsgAlertEvaluationSummary        = "alert evaluation summary"
	MsgProfileChangeCommitted        = "profile change committed"
	MsgAnnouncementCommitted         = "announcement committed"
	MsgRetentionSummary              = "retention summary"
	MsgStoreOpenSummary              = "storage open summary"
	MsgJournalHistoryGap             = "batch journal history gap"
	MsgNotificationDecisionCommitted = "notification decision committed"
	// MsgTemplateRetentionDisabled reports that template retention is off.
	MsgTemplateRetentionDisabled = "template retention disabled"
	// MsgTemplateRetentionCommitted reports one committed template purge.
	MsgTemplateRetentionCommitted = "template retention committed"
	// MsgTemplateRetentionFailed reports a failed template purge.
	MsgTemplateRetentionFailed = "template retention failed"
	// MsgDegradationOnset reports one sustained degradation episode opening.
	MsgDegradationOnset = "degradation_onset"
	// MsgDegradationSummary reports one bounded aggregate of continued
	// degradation windows.
	MsgDegradationSummary = "degradation_summary"
	// MsgDegradationRecovery reports one degradation episode ending.
	MsgDegradationRecovery = "degradation_recovery"
	// MsgDegradationMonitorError reports one recovered monitor failure without
	// changing readiness.
	MsgDegradationMonitorError = "degradation_monitor_error"
)

// operationalMessages is the closed message set. Emit ignores anything else.
var operationalMessages = stringSet(
	MsgOutboundRequestFailed,
	MsgSourceOperatorFailed,
	MsgContentChanged,
	MsgHealthTransition,
	MsgHealthRecovered,
	MsgSourceSwitchCommitted,
	MsgSourceSwitchFailed,
	MsgDeliveryRetryScheduled,
	MsgDeliveryTerminal,
	MsgDeliveryRestartUncertain,
	MsgDeliveryCancellation,
	MsgDeliveryTerminalSkip,
	MsgFrozenSuccessorsCancelled,
	MsgCleanupFailed,
	MsgInternalStorageFault,
	MsgInternalAuthFault,
	MsgRetentionOverrideMalformed,
	MsgRetentionPurgeFailed,
	MsgPanicRecovered,
	MsgSchedulerRoundFailed,
	MsgSchedulerLeaseFailed,
	MsgServiceFailed,
	MsgServiceStarted, MsgServiceStopped, MsgProfileChangeCommitted,
	MsgAnnouncementCommitted, MsgJournalHistoryGap,
	MsgNotificationDecisionCommitted,
	MsgTemplateRetentionDisabled, MsgTemplateRetentionCommitted,
	MsgTemplateRetentionFailed,
	MsgDegradationOnset, MsgDegradationSummary, MsgDegradationRecovery,
	MsgDegradationMonitorError,
)

var routineDebugMessages = stringSet(
	MsgSourceDecision, MsgScheduleRevision, MsgTelegramPollCompleted,
	MsgJobRoundCompleted, MsgAlertEvaluationSummary, MsgRetentionSummary,
	MsgStoreOpenSummary, MsgHTTPServerError,
)

// Attribute keys of the operational allowlist.
const (
	keyComponent          = "component"
	keyStage              = "stage"
	keyOperation          = "operation"
	keyReason             = "reason"
	keyErrorClass         = "error_class"
	keySource             = "source"
	keyRegion             = "region"
	keyOperator           = "operator"
	keyRole               = "role"
	keyMethod             = "method"
	keyStatus             = "status"
	keyDurationMS         = "duration_ms"
	keyConnectionReused   = "connection_reused"
	keyIOOperation        = "io_operation"
	keyIOReason           = "io_reason"
	keyAttempt            = "attempt"
	keyDeliveryID         = "delivery_id"
	keyAction             = "action"
	keyEpoch              = "epoch"
	keyPanicClass         = "panic_class"
	keyStack              = "stack"
	keyDeliveryState      = "delivery_state"
	keyKind               = "kind"
	keyPreviousSource     = "previous_source"
	keyRevision           = "revision"
	keyCount              = "count"
	keyFallbackSource     = "fallback_source"
	keyLogLevel           = "log_level"
	keyPollIntervalMS     = "poll_interval_ms"
	keyEvalIntervalMS     = "eval_interval_ms"
	keySourcePolicy       = "source_policy"
	keyQueue              = "queue"
	keyDateLabel          = "date_label"
	keyReasonCode         = "reason_code"
	keyDescriptionVersion = "description_version"
	keyDecidedAt          = "decided_at"
	keyMigrationPosition  = "migration_position"
	keySignal             = "signal"
	keyWindowCount        = "window_count"
	keyObservedMS         = "observed_ms"
	keyPeakMS             = "peak_ms"
	keyEpisodeMS          = "episode_ms"
)

// operationalFieldKeys is the closed attribute allowlist. Emit drops any
// attribute whose key is missing here, even if a caller built the Field
// directly inside this package.
var operationalFieldKeys = stringSet(
	keyComponent, keyStage, keyOperation, keyReason, keyErrorClass,
	keySource, keyRegion, keyOperator, keyRole, keyMethod, keyStatus,
	keyDurationMS, keyConnectionReused, keyIOOperation, keyIOReason,
	keyAttempt, keyDeliveryID, keyAction, keyEpoch, keyPanicClass, keyStack,
	keyDeliveryState, keyKind, keyPreviousSource,
	keyRevision, keyCount, keyFallbackSource, keyLogLevel, keyPollIntervalMS,
	keyEvalIntervalMS, keySourcePolicy, keyQueue, keyDateLabel,
	keyReasonCode, keyDescriptionVersion, keyDecidedAt, keyMigrationPosition,
	keySignal, keyWindowCount, keyObservedMS, keyPeakMS, keyEpisodeMS,
)

// Closed value sets. Values outside these sets are dropped; a call site cannot
// invent a new class, stage, operation, reason, state, or kind by itself.

var errorClassValues = stringSet(
	// internal/apperr Class vocabulary.
	"none", "canceled", "deadline_exceeded", "validation", "not_found",
	"conflict", "not_published", "unknown_schedule", "source_unavailable",
	"payload_incompatible", "unmapped_queue", "region_unsupported",
	"lookup_unsupported", "unauthorized", "rate_limited", "recipient_blocked",
	"expired_intent", "refresh_conflict", "lease_lost", "source", "delivery",
	"internal", "busy", "absent", "legacy", "ledger", "schema", "incompatible", "uncertain_commit",
	// internal/telegram diagnostics vocabulary.
	"dns", "connect", "tls", "timeout", "read_write", "invalid_response",
	"telegram_api", "other",
	// internal/delivery attempt classes.
	"unreachable", "permanent", "ambiguous", "crash_in_flight",
)

var componentValues = stringSet(
	ComponentHTTP, ComponentPoller, ComponentEvaluator, ComponentDelivery,
	"bot", "scheduler", "telegram", "admin", "auth", "privacy", "storage",
	"app", "render", "job", "source", "pipeline", "announcement", "profile",
	"config", "logging", "degradation",
)

var signalValues = stringSet(
	"cpu", "command", "pool_wait", "tx_hold", "evaluation", "ingestion",
)

var stageValues = stringSet(
	"build", "transport", "status", "body", "read", "decode", "encode",
	"parse", "validate", "provenance", "normalize", "commit", "persist",
	"health", "activate", "select", "switch", "send", "reply", "callback",
	"edit", "menu", "poll", "confirm", "delete", "cleanup", "render",
	"session", "audit", "retention", "purge", "migrate", "open", "query",
	"transaction", "scan", "exec", "shutdown", "startup", "config", "load",
	"classify", "forward", "handle", "dispatch", "serve", "close", "job",
	"ledger", "lease", "manifest", "connect", "schema", "settings", "verify",
)

var operationValues = stringSet(
	"fetch", "poll", "send", "build", "transport", "status", "body", "read",
	"decode", "parse", "validate", "provenance", "normalize", "commit",
	"persist", "activate", "switch", "select", "dispatch", "delete",
	"cleanup", "retention", "purge", "render", "session", "audit", "migrate",
	"query", "transaction", "open", "close", "shutdown", "startup", "config",
	"classify", "update", "enqueue", "confirm", "unknown",
)

var reasonValues = stringSet(
	"allowed", "emergency_bypass", "emergency", "manual_pause",
	"manual_pause_indefinite", "quiet_hours", "quiet", "pause", "urgent_only",
	"settings_off", "expired", "expired_before_window_end",
	"recipient_missing", "deletion_requested", "recipient_blocked",
	"stale_schedule", "not_due", "scope_changed", "cancelled_at_dispatch",
	"boundary_ineligible", "boundary_superseded", "prewindow_retired", "digest_superseded",
	"publication_superseded", "publication_unavailable",
	"retry_budget_exhausted", "part_predecessor_cancelled",
	"part_predecessor_failed", "part_predecessor_uncertain",
	"part_predecessor_blocked", "part_predecessor_skipped",
	"part_predecessor_expired", "source_switch", "superseded", "active",
	"invalidated", "clear", "stale", "incompatible", "incompatible_source",
	"unknown_applicability", "unusable_schedule", "missing_fetch",
	"future_fetch", "stale_fetch", "scope_mismatch", "source_epoch_changed",
	"validation_error", "refresh_unavailable", "refresh_conflict",
	"refresh_lease_lost", "source_unavailable", "payload_incompatible",
	"batch_closed", "batch_not_reserved", "no_success", "fetch_recency",
	"observation_age", "unavailable_timestamp", "no_policy_evidence",
	"gav_invalid", "gav_stale", "sgav_invalid", "sgav_stale", "invalid",
	"suspended", "primary_selected", "fallback_after_primary_failure",
	"noop", "suppressed", "malformed_override", "unparseable", "parse_error",
	"storage_fault", "audit_fault", "template_fault", "cleanup_failed",
	"claim_lost", "retryable", "terminal", "crash_in_flight", "restart",
	"shutdown", "canceled", "deadline_exceeded", "unknown",
	"fallback_consulted", "accepted", "no_snapshot",
	// Version-one notification catalogue values also appear as lifecycle reasons.
	"notifications_disabled", "all_profiles_silenced", "emergency_active",
	"snapshot_absent", "snapshot_stale", "snapshot_unpublished", "snapshot_unknown",
	"wrong_target_date", "activation_changed", "source_unusable", "applicability_unknown",
	"profile_missing", "profile_changed", "profile_deleted",
	"boundary_expired_during_pacing", "boundary_timing_invalid", "boundary_revision_missing",
	"boundary_revision_changed", "boundary_source_unhealthy", "boundary_stale",
	"summary_not_relevant", "announcement_cancelled", "announcement_recipient_ineligible",
	"malformed_payload", "pacing_gate", "batch_reserved", "batch_hook_missing",
	"batch_settings_off", "batch_no_network", "predecessor_terminal", "predecessor_uncertain",
	"digest_no_net_changes", "retry_exhausted", "delivery_rejected", "permanent_failure",
	"send_outcome_uncertain", "restart_unknown", "transport_network", "transport_timeout",
	"transport_permanent",
)

var deliveryStateValues = stringSet(
	"pending", "sent", "failed", "blocked", "uncertain", "cancelled",
	"canceled", "skipped", "expired", "retry_scheduled",
)

var deliveryKindValues = stringSet(
	"prewarning", "late_warning", "start", "change", "digest", "cancellation",
	"restoration", "tomorrow_publication", "tomorrow_revision",
	"quiet_prewindow", "quiet_postwindow", "resume_summary",
	"emergency_warning", "announcement",
)

var ioOperationValues = stringSet("read", "write", "other", "unknown")

var ioReasonValues = stringSet("reset", "pipe", "eof", "unexpected_eof", "other")

// Panic classes. A recovered panic value is reduced to its kind; its text is
// never recorded.
const (
	panicClassRuntime = "runtime"
	panicClassError   = "error"
	panicClassString  = "string"
	panicClassOther   = "other"
)

var panicClassValues = stringSet(panicClassRuntime, panicClassError, panicClassString, panicClassOther)

func stringSet(values ...string) map[string]struct{} {
	set := make(map[string]struct{}, len(values))
	for _, value := range values {
		set[value] = struct{}{}
	}
	return set
}

// Change distinguishes an externally meaningful durable change from a normal
// no-op. EmitChange writes no record for NoOp.
type Change int

const (
	// NoOp means the observed state is unchanged; no record is written.
	NoOp Change = iota
	// Changed means a durable, externally meaningful change was committed.
	Changed
)

// Field is one validated attribute of an operational record. Construct fields
// only through the exported constructors below: a value outside its closed
// set, an identity-shaped value, or an unlisted key is omitted from the
// record instead of being logged.
type Field struct {
	key   string
	value slog.Value
	ok    bool
}

// Component names the runtime boundary that wrote the record.
func Component(raw string) Field { return tokenField(keyComponent, raw, componentValues) }

// Stage names the failed stage of an operation.
func Stage(raw string) Field { return tokenField(keyStage, raw, stageValues) }

// Operation names the operation that failed.
func Operation(raw string) Field { return tokenField(keyOperation, raw, operationValues) }

// Reason names a closed-set decision or cause.
func Reason(raw string) Field { return tokenField(keyReason, raw, reasonValues) }

// ErrorClass names the bounded error classification.
func ErrorClass(raw string) Field { return tokenField(keyErrorClass, raw, errorClassValues) }

// Source names the provider source identifier.
func Source(raw string) Field { return tokenField(keySource, raw, nil) }

// PreviousSource names the source that was selected before a committed
// switch, when it differs from the currently selected source.
func PreviousSource(raw string) Field { return tokenField(keyPreviousSource, raw, nil) }

func FallbackSource(raw string) Field { return tokenField(keyFallbackSource, raw, nil) }

var revisionPattern = regexp.MustCompile(`^[0-9a-f]{64}$`)
var queuePattern = regexp.MustCompile(`^[0-9]+\.[0-9]+$`)

func CanonicalRevision(raw string) Field {
	if !revisionPattern.MatchString(raw) {
		return Field{}
	}
	return stringField(keyRevision, raw)
}

func Queue(raw string) Field {
	if len(raw) < 3 || len(raw) > 32 || !queuePattern.MatchString(raw) {
		return Field{}
	}
	return stringField(keyQueue, raw)
}

func DateLabel(raw string) Field {
	date, err := time.Parse("2006-01-02", raw)
	if err != nil || date.Format("2006-01-02") != raw {
		return Field{}
	}
	return stringField(keyDateLabel, raw)
}

// DecisionReason is a closed token from the immutable reason catalogue. The
// receiving app boundary validates it against store.ReasonCode.
func DecisionReason(raw string) Field { return tokenField(keyReasonCode, raw, nil) }

// DecisionVersion is the fixed version of the immutable reason description.
func DecisionVersion(version int) Field {
	if version != 1 {
		return Field{}
	}
	return Field{key: keyDescriptionVersion, value: slog.IntValue(version), ok: true}
}

// DecidedAt is the UTC instant persisted with the committed decision.
func DecidedAt(at time.Time) Field {
	if at.IsZero() {
		return Field{}
	}
	return stringField(keyDecidedAt, at.UTC().Format(time.RFC3339Nano))
}

// MigrationPosition is the bounded one-based position of the migration being
// applied or committed. Only the migrate and commit stages may carry it.
func MigrationPosition(position int) Field {
	if position < 1 || position > 999 {
		return Field{}
	}
	return Field{key: keyMigrationPosition, value: slog.IntValue(position), ok: true}
}

// ForwardedDeliveryID carries the private delivery identity to the app's
// redacting diagnostics boundary, which replaces it with the opaque
// correlation before the process logger sees it. Frozen identities are not
// hex, so the ordinary DeliveryID constructor cannot be used here.
func ForwardedDeliveryID(raw string) Field {
	if raw == "" || len(raw) > 128 {
		return Field{}
	}
	for _, r := range raw {
		if r <= ' ' || r == 0x7f {
			return Field{}
		}
	}
	return stringField(keyDeliveryID, raw)
}

func Count(n int64) Field {
	if n < 0 || n > 1_000_000 {
		return Field{}
	}
	return Field{key: keyCount, value: slog.Int64Value(n), ok: true}
}

func LogLevel(raw string) Field {
	return tokenField(keyLogLevel, raw, stringSet("debug", "info", "warn", "error"))
}
func SourcePolicy(raw string) Field {
	return tokenField(keySourcePolicy, raw, stringSet("official_primary"))
}

func PollIntervalMS(n int64) Field { return intervalField(keyPollIntervalMS, n) }
func EvalIntervalMS(n int64) Field { return intervalField(keyEvalIntervalMS, n) }
func intervalField(key string, n int64) Field {
	if n < 1 || n > 86_400_000 {
		return Field{}
	}
	return Field{key: key, value: slog.Int64Value(n), ok: true}
}

// Region names the region identifier.
func Region(raw string) Field { return tokenField(keyRegion, raw, nil) }

// Operator names the operator identifier.
func Operator(raw string) Field { return tokenField(keyOperator, raw, nil) }

// Role names the source role, such as primary or fallback.
func Role(raw string) Field { return tokenField(keyRole, raw, nil) }

// Action names an administrative or delivery action.
func Action(raw string) Field { return tokenField(keyAction, raw, nil) }

// Method names the outbound HTTP or Bot API method. Method names are
// case-sensitive, so the value is preserved as given.
func Method(raw string) Field {
	value := strings.TrimSpace(raw)
	if value == "" || len(value) > 32 || !isMethodValue(value) {
		return Field{}
	}
	return stringField(keyMethod, value)
}

// Status is an observed HTTP or Bot API status code.
func Status(code int) Field {
	if code < 100 || code > 599 {
		return Field{}
	}
	return Field{key: keyStatus, value: slog.IntValue(code), ok: true}
}

// DurationMS is a bounded elapsed duration in milliseconds.
func DurationMS(milliseconds int64) Field {
	if milliseconds < 0 || milliseconds > 24*int64(time.Hour/time.Millisecond) {
		return Field{}
	}
	return Field{key: keyDurationMS, value: slog.Int64Value(milliseconds), ok: true}
}

// Duration reports an elapsed duration as whole milliseconds.
func Duration(elapsed time.Duration) Field {
	if elapsed < 0 {
		return Field{}
	}
	return DurationMS(elapsed.Milliseconds())
}

// Signal names the bounded degradation signal.
func Signal(raw string) Field { return tokenField(keySignal, raw, signalValues) }

// WindowCount is the nonnegative bounded count of elapsed windows.
func WindowCount(n int64) Field {
	if n < 0 || n > 1_000_000 {
		return Field{}
	}
	return Field{key: keyWindowCount, value: slog.Int64Value(n), ok: true}
}

// ObservedMS is a nonnegative bounded observed duration in milliseconds.
func ObservedMS(milliseconds int64) Field {
	return boundedMillisecondsField(keyObservedMS, milliseconds)
}

// PeakMS is a nonnegative bounded peak duration in milliseconds.
func PeakMS(milliseconds int64) Field {
	return boundedMillisecondsField(keyPeakMS, milliseconds)
}

// EpisodeMS is a nonnegative bounded episode duration in milliseconds.
func EpisodeMS(milliseconds int64) Field {
	return boundedMillisecondsField(keyEpisodeMS, milliseconds)
}

func boundedMillisecondsField(key string, milliseconds int64) Field {
	if milliseconds < 0 || milliseconds > 24*int64(time.Hour/time.Millisecond) {
		return Field{}
	}
	return Field{key: key, value: slog.Int64Value(milliseconds), ok: true}
}

// ConnectionReused reports observed transport connection reuse. Only call this
// when the transport actually reported reuse.
func ConnectionReused(reused bool) Field {
	return Field{key: keyConnectionReused, value: slog.BoolValue(reused), ok: true}
}

// IOOperation is the bounded I/O operation of a transport failure.
func IOOperation(raw string) Field { return tokenField(keyIOOperation, raw, ioOperationValues) }

// IOReason is the bounded I/O cause of a transport failure.
func IOReason(raw string) Field { return tokenField(keyIOReason, raw, ioReasonValues) }

// Attempt is the positive delivery attempt number.
func Attempt(number int) Field {
	if number <= 0 || number > 1_000_000 {
		return Field{}
	}
	return Field{key: keyAttempt, value: slog.IntValue(number), ok: true}
}

var deliveryIDPattern = regexp.MustCompile(`^[0-9a-f]{32}$`)

// DeliveryID is the opaque random delivery identifier: 32 lowercase hex
// characters. Anything else, including a profile or dedup identifier, is
// dropped.
func DeliveryID(raw string) Field {
	if !deliveryIDPattern.MatchString(raw) {
		return Field{}
	}
	return stringField(keyDeliveryID, raw)
}

// Epoch is the committed source activation epoch.
func Epoch(epoch int64) Field {
	if epoch < 0 || epoch > 1_000_000_000 {
		return Field{}
	}
	return Field{key: keyEpoch, value: slog.Int64Value(epoch), ok: true}
}

// PanicClass is the bounded class of a recovered panic value.
func PanicClass(raw string) Field { return tokenField(keyPanicClass, raw, panicClassValues) }

// Stack is a frame-only stack built from runtime.Callers. Each line must be
// "function (file:line)"; anything else, including a secret-bearing line, is
// dropped.
func Stack(frames string) Field {
	sanitized := sanitizeFrames(frames)
	if sanitized == "" {
		return Field{}
	}
	return stringField(keyStack, sanitized)
}

// DeliveryState is the committed lifecycle state of a delivery.
func DeliveryState(raw string) Field { return tokenField(keyDeliveryState, raw, deliveryStateValues) }

// Kind is the delivery intent kind.
func Kind(raw string) Field { return tokenField(keyKind, raw, deliveryKindValues) }

// Emit writes one operational record at the given level. msg must be one of
// the Msg* constants and level must be info, warn, or error; otherwise Emit
// writes nothing. Fields whose key or value is not allowed are dropped. A nil
// logger writes nothing.
func Emit(log *slog.Logger, level slog.Level, msg string, fields ...Field) {
	EmitContext(context.Background(), log, level, msg, fields...)
}

// EmitContext is Emit with the caller's context.
func EmitContext(ctx context.Context, log *slog.Logger, level slog.Level, msg string, fields ...Field) {
	if log == nil || ctx == nil {
		return
	}
	allowed := false
	if level == slog.LevelDebug {
		_, allowed = routineDebugMessages[msg]
	} else if operationalLevel(level) {
		_, allowed = operationalMessages[msg]
	}
	if !allowed {
		return
	}
	log.LogAttrs(ctx, level, msg, operationalAttrs(fields)...)
}

// EmitChange writes an operational record only for Changed. NoOp writes
// nothing, which is the normal outcome for an unchanged refresh or read.
func EmitChange(log *slog.Logger, change Change, level slog.Level, msg string, fields ...Field) {
	EmitChangeContext(context.Background(), log, change, level, msg, fields...)
}

// EmitChangeContext is EmitChange with the caller's context.
func EmitChangeContext(ctx context.Context, log *slog.Logger, change Change, level slog.Level, msg string, fields ...Field) {
	if change != Changed {
		return
	}
	EmitContext(ctx, log, level, msg, fields...)
}

func operationalLevel(level slog.Level) bool {
	switch level {
	case slog.LevelInfo, slog.LevelWarn, slog.LevelError:
		return true
	default:
		return false
	}
}

func operationalAttrs(fields []Field) []slog.Attr {
	attrs := make([]slog.Attr, 0, len(fields))
	seen := make(map[string]struct{}, len(fields))
	for _, field := range fields {
		if !field.ok {
			continue
		}
		if _, allowed := operationalFieldKeys[field.key]; !allowed {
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

func stringField(key, value string) Field {
	return Field{key: key, value: slog.StringValue(value), ok: true}
}

func tokenField(key, raw string, allowed map[string]struct{}) Field {
	value, ok := canonicalToken(raw)
	if !ok {
		return Field{}
	}
	if allowed != nil {
		if _, found := allowed[value]; !found {
			return Field{}
		}
	}
	return stringField(key, value)
}

// canonicalToken lowercases and validates a bounded identifier-like value.
// The value must be 1-48 characters of [a-z0-9_.-] including at least one
// letter, and must not have the shape of an opaque 128- or 256-bit identifier.
// The rules reject dedup/intent/profile/member/chat/group values placed under
// an allowlisted key.
func canonicalToken(raw string) (string, bool) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" || len(trimmed) > 48 {
		return "", false
	}
	lower := strings.ToLower(trimmed)
	hasLetter := false
	for _, r := range lower {
		switch {
		case r >= 'a' && r <= 'z':
			hasLetter = true
		case r >= '0' && r <= '9', r == '_', r == '.', r == '-':
		default:
			return "", false
		}
	}
	if !hasLetter || opaqueIdentifier(lower) {
		return "", false
	}
	return lower, true
}

// opaqueIdentifier reports the shape of a 16- or 32-byte random identifier.
// Delivery IDs and profile IDs share this shape, so it is allowed only for
// delivery_id, whose contract is exactly that.
func opaqueIdentifier(value string) bool {
	if len(value) != 32 && len(value) != 64 {
		return false
	}
	for _, r := range value {
		if (r < '0' || r > '9') && (r < 'a' || r > 'f') {
			return false
		}
	}
	return true
}

func isMethodValue(value string) bool {
	hasLetter := false
	for _, r := range value {
		switch {
		case r >= 'A' && r <= 'Z', r >= 'a' && r <= 'z':
			hasLetter = true
		case r >= '0' && r <= '9', r == '_':
		default:
			return false
		}
	}
	if !hasLetter {
		return false
	}
	return !opaqueIdentifier(strings.ToLower(value))
}

const (
	maxPanicFrames = 24
	maxFrameLength = 256
	maxStackLength = 16 * 1024
)

var framePattern = regexp.MustCompile(`^[A-Za-z0-9_./*@~$\[\]()<>+-]+ \([^()\s]+:[0-9]+\)$`)

// sanitizeFrames keeps only recognizably shaped function/source-location
// frames, bounded in count and length.
func sanitizeFrames(raw string) string {
	var builder strings.Builder
	count := 0
	for _, line := range strings.Split(raw, "\n") {
		line = strings.TrimSpace(line)
		if line == "" || len(line) > maxFrameLength || !framePattern.MatchString(line) {
			continue
		}
		if builder.Len() > 0 {
			builder.WriteByte('\n')
		}
		builder.WriteString(line)
		count++
		if count == maxPanicFrames {
			break
		}
	}
	if builder.Len() == 0 || builder.Len() > maxStackLength {
		return ""
	}
	return builder.String()
}

// loggingPackagePrefix identifies frames from this package so the panic
// boundary reports caller frames only.
var loggingPackagePrefix = reflect.TypeOf(Field{}).PkgPath() + "."

// capturePanicFrames builds a frame-only stack from runtime.Callers, skipping
// the runtime and this package and capping the frame count. It never captures
// argument values or a goroutine/runtime dump.
func capturePanicFrames() string {
	pcs := make([]uintptr, 64)
	// Skip runtime.Callers and capturePanicFrames itself.
	count := runtime.Callers(2, pcs)
	frames := runtime.CallersFrames(pcs[:count])
	var builder strings.Builder
	written := 0
	for written < maxPanicFrames {
		frame, more := frames.Next()
		if frame.Function == "" {
			break
		}
		if !strings.HasPrefix(frame.Function, loggingPackagePrefix) {
			line := frame.Function + " (" + frame.File + ":" + strconv.Itoa(frame.Line) + ")"
			if len(line) <= maxFrameLength && framePattern.MatchString(line) {
				if builder.Len() > 0 {
					builder.WriteByte('\n')
				}
				builder.WriteString(line)
				written++
			}
		}
		if !more {
			break
		}
	}
	return builder.String()
}

// panicClassOf reduces a recovered panic value to a bounded class without
// formatting it.
func panicClassOf(recovered any) string {
	if recovered == nil {
		return panicClassOther
	}
	if _, ok := recovered.(runtime.Error); ok {
		return panicClassRuntime
	}
	switch recovered.(type) {
	case error:
		return panicClassError
	case string:
		return panicClassString
	default:
		return panicClassOther
	}
}
