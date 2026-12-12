package source

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http/httptrace"
	"sync/atomic"
	"syscall"
	"time"

	"energy-mk/internal/apperr"
	"energy-mk/internal/logging"
)

// componentSource is the bounded component attribute for source-layer records.
const componentSource = "source"

// AttemptObservation carries one HTTP attempt's start time and observed
// connection reuse. A fresh observation is built per attempt, so concurrent
// attempts never share mutable attribute state.
type AttemptObservation struct {
	started time.Time
	reused  atomic.Bool
}

// NewAttemptObservation starts observing one HTTP attempt.
func NewAttemptObservation() *AttemptObservation {
	return &AttemptObservation{started: time.Now()}
}

// CallerCanceled reports whether the caller's context was canceled. A canceled
// caller is normal shutdown, not a failed outbound attempt, so the client must
// not emit an attempt record. A deadline remains a real failure.
func CallerCanceled(ctx context.Context) bool {
	return errors.Is(ctx.Err(), context.Canceled)
}

// Trace returns the httptrace hook that records observed connection reuse. The
// reuse flag is set only when the transport reports a reused connection.
func (o *AttemptObservation) Trace() *httptrace.ClientTrace {
	return &httptrace.ClientTrace{
		GotConn: func(info httptrace.GotConnInfo) {
			if info.Reused {
				o.reused.Store(true)
			}
		},
	}
}

// Elapsed reports the time since the attempt started.
func (o *AttemptObservation) Elapsed() time.Duration {
	return time.Since(o.started)
}

// Reused reports whether the transport observed connection reuse.
func (o *AttemptObservation) Reused() bool {
	return o.reused.Load()
}

// TransportErrorClass maps a transport failure to a bounded class. The result
// is always one of the allowlisted network classes; raw error text is never
// inspected or returned.
func TransportErrorClass(err error) string {
	switch {
	case err == nil:
		return "other"
	case errors.Is(err, context.Canceled):
		return "canceled"
	case errors.Is(err, context.DeadlineExceeded):
		return "timeout"
	}
	var dnsErr *net.DNSError
	if errors.As(err, &dnsErr) {
		return "dns"
	}
	var netErr net.Error
	if errors.As(err, &netErr) && netErr.Timeout() {
		return "timeout"
	}
	if errors.Is(err, syscall.ECONNREFUSED) {
		return "connect"
	}
	var opErr *net.OpError
	if errors.As(err, &opErr) {
		switch opErr.Op {
		case "dial":
			return "connect"
		case "read", "readfrom", "write", "writeto":
			return "read_write"
		}
	}
	if errors.Is(err, syscall.ECONNRESET) || errors.Is(err, syscall.EPIPE) ||
		errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
		return "read_write"
	}
	return "other"
}

// TransportIOFields returns the bounded io_operation and io_reason attributes
// of a transport failure. An unknown operation is omitted, never guessed.
func TransportIOFields(err error) []logging.Field {
	fields := []logging.Field{logging.IOReason(transportIOReason(err))}
	if operation := transportIOOperation(err); operation != "" {
		fields = append(fields, logging.IOOperation(operation))
	}
	return fields
}

func transportIOReason(err error) string {
	switch {
	case errors.Is(err, syscall.ECONNRESET):
		return "reset"
	case errors.Is(err, syscall.EPIPE):
		return "pipe"
	case errors.Is(err, io.ErrUnexpectedEOF):
		return "unexpected_eof"
	case errors.Is(err, io.EOF):
		return "eof"
	default:
		return "other"
	}
}

func transportIOOperation(err error) string {
	var opErr *net.OpError
	if !errors.As(err, &opErr) {
		return ""
	}
	switch opErr.Op {
	case "read", "readfrom":
		return "read"
	case "write", "writeto":
		return "write"
	default:
		return "other"
	}
}

// EmitOutboundFailure writes one operational record for a failed HTTP attempt.
// retryable selects the warn severity of a retryable attempt and the error
// severity of a terminal one. The observed status is recorded only when a
// response was received, the elapsed duration only when the attempt started,
// and connection reuse only when the transport reported it. Transport failures
// also carry the bounded I/O operation and reason.
func EmitOutboundFailure(
	log *slog.Logger,
	retryable bool,
	observation *AttemptObservation,
	method string,
	stage string,
	status int,
	err error,
	fields ...logging.Field,
) {
	level := slog.LevelError
	if retryable {
		level = slog.LevelWarn
	}
	record := make([]logging.Field, 0, 8+len(fields))
	record = append(record,
		logging.Component(componentSource),
		logging.Method(method),
		logging.Stage(stage),
		logging.ErrorClass(failureClass(stage, err)),
	)
	if status != 0 {
		record = append(record, logging.Status(status))
	}
	if observation != nil {
		record = append(record, logging.Duration(observation.Elapsed()))
		if observation.Reused() {
			record = append(record, logging.ConnectionReused(true))
		}
	}
	if stage == "transport" {
		record = append(record, TransportIOFields(err)...)
	}
	record = append(record, fields...)
	logging.Emit(log, level, logging.MsgOutboundRequestFailed, record...)
}

func failureClass(stage string, err error) string {
	switch stage {
	case "transport", "read":
		// A body read failure is commonly an I/O cause such as EOF or a reset.
		return TransportErrorClass(err)
	default:
		return apperrClass(err)
	}
}

// apperrClass isolates the apperr dependency to one place so the class always
// belongs to the allowlisted set.
func apperrClass(err error) string {
	class := apperr.Class(err)
	switch class {
	case "none", "canceled", "deadline_exceeded", "validation", "not_found",
		"conflict", "not_published", "unknown_schedule", "source_unavailable",
		"payload_incompatible", "unmapped_queue", "region_unsupported",
		"lookup_unsupported", "unauthorized", "rate_limited", "recipient_blocked",
		"expired_intent", "refresh_conflict", "lease_lost", "source", "delivery",
		"internal":
		return class
	default:
		return "other"
	}
}
