package logging

import (
	"context"
	"log/slog"
)

// IsolateHandler wraps a diagnostic handler so that a broken sink cannot fail,
// retry, or recursively log the operation being observed. Panics raised by the
// wrapped handler's Enabled, Handle, WithAttrs, and WithGroup methods are
// contained at this boundary; handler errors and discarded records are ignored.
// Application panics are never recovered here.
//
// A nil inner handler yields a handler that reports every level disabled and
// discards records, so a missing diagnostic sink stays silent.
func IsolateHandler(inner slog.Handler) slog.Handler {
	if inner == nil {
		return discardHandler{}
	}
	return &isolatedHandler{inner: inner}
}

type isolatedHandler struct {
	inner slog.Handler
}

func (h *isolatedHandler) Enabled(ctx context.Context, level slog.Level) (enabled bool) {
	defer func() {
		if recover() != nil {
			enabled = false
		}
	}()
	return h.inner.Enabled(ctx, level)
}

func (h *isolatedHandler) Handle(ctx context.Context, record slog.Record) error {
	defer func() { _ = recover() }()
	_ = h.inner.Handle(ctx, record)
	return nil
}

func (h *isolatedHandler) WithAttrs(attrs []slog.Attr) (derived slog.Handler) {
	defer func() {
		if recover() != nil || derived == nil {
			derived = h
		}
	}()
	inner := h.inner.WithAttrs(attrs)
	if inner == nil {
		return h
	}
	return &isolatedHandler{inner: inner}
}

func (h *isolatedHandler) WithGroup(name string) (derived slog.Handler) {
	defer func() {
		if recover() != nil || derived == nil {
			derived = h
		}
	}()
	inner := h.inner.WithGroup(name)
	if inner == nil {
		return h
	}
	return &isolatedHandler{inner: inner}
}

// discardHandler reports every level disabled and drops every record.
type discardHandler struct{}

func (discardHandler) Enabled(context.Context, slog.Level) bool  { return false }
func (discardHandler) Handle(context.Context, slog.Record) error { return nil }
func (d discardHandler) WithAttrs([]slog.Attr) slog.Handler      { return d }
func (d discardHandler) WithGroup(string) slog.Handler           { return d }

// DiagnosticEnabled reports whether a diagnostic record at level is enabled,
// containing a panic from the handler's Enabled method as disabled. A nil
// logger is disabled: optional diagnostics stay silent instead of falling back
// to the process default.
func DiagnosticEnabled(ctx context.Context, log *slog.Logger, level slog.Level) (enabled bool) {
	if log == nil {
		return false
	}
	defer func() {
		if recover() != nil {
			enabled = false
		}
	}()
	return log.Enabled(ctx, level)
}

// DiagnosticDetail returns build's result only when the diagnostic is enabled.
// While disabled it returns the zero value and never calls build, so expensive
// summaries, clocks used only for detail, and step collections cost nothing.
// Callers use the bool result to skip building the remaining attributes. A
// panic from build is an application panic and is not recovered here.
func DiagnosticDetail[T any](ctx context.Context, log *slog.Logger, level slog.Level, build func() T) (detail T, enabled bool) {
	if build == nil {
		return detail, false
	}
	if !DiagnosticEnabled(ctx, log, level) {
		return detail, false
	}
	return build(), true
}
