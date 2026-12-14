package logging

import (
	"context"
	"log/slog"
)

// Scope is the closed set of internally generated correlation stamps carried
// across nested work. An empty field means the operation does not have that
// stamp; a value is only ever produced by server-generated identifiers such as
// NewID or a scheduler cycle, never by a request header, update or identity.
type Scope struct {
	RequestID string
	JobID     string
	TraceID   string
}

type scopeContextKey struct{}

// WithScope stores the typed scope metadata in ctx so nested callers can
// rederive their own logger from a trusted base instead of stacking
// correlation attributes.
func WithScope(ctx context.Context, scope Scope) context.Context {
	return context.WithValue(ctx, scopeContextKey{}, scope)
}

// ScopeFromContext returns the typed scope stored in ctx, if any.
func ScopeFromContext(ctx context.Context) (Scope, bool) {
	scope, ok := ctx.Value(scopeContextKey{}).(Scope)
	return scope, ok
}

// Logger stamps the scope's non-empty identifiers on base exactly once, in a
// fixed order. Callers derive their logger through this method so a nested
// adapter cannot add a second request, job or trace key.
func (s Scope) Logger(base *slog.Logger) *slog.Logger {
	if base == nil {
		base = slog.Default()
	}
	attrs := make([]any, 0, 6)
	if s.RequestID != "" {
		attrs = append(attrs, AttrRequestID, s.RequestID)
	}
	if s.JobID != "" {
		attrs = append(attrs, AttrJobID, s.JobID)
	}
	if s.TraceID != "" {
		attrs = append(attrs, AttrTraceID, s.TraceID)
	}
	if len(attrs) == 0 {
		return base
	}
	return base.With(attrs...)
}
