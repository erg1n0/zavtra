// Package logging provides the service-wide structured logger, correlation
// helpers, a component health registry, and panic recovery for goroutine and
// HTTP boundaries.
//
// Logs are JSON through log/slog. An error is either returned or logged, never
// both: terminating boundaries such as the scheduler, delivery workers, and
// the HTTP server log once and attach low-cardinality attributes. Panic
// recovery logs the panic with a stack and marks the owning component
// degraded; it never turns a failed operation into apparent success.
package logging

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"sort"
	"strings"
	"sync"
	"time"
)

// Attribute keys shared by every boundary so log aggregation stays queryable.
const (
	AttrComponent     = "component"
	AttrCorrelationID = "correlation_id"
	AttrRequestID     = "request_id"
	AttrJobID         = "job_id"
	AttrLease         = "lease"
	AttrPanic         = "panic"
	AttrStack         = "stack"
)

// Component names used by the runtime boundaries.
const (
	ComponentHTTP      = "http"
	ComponentPoller    = "poller"
	ComponentEvaluator = "evaluator"
	ComponentDelivery  = "delivery"
)

// LevelTrace is the opt-in verbosity below DEBUG. It is used only for bounded
// complex or concurrent orchestration steps, never routine entry and exit.
const LevelTrace = slog.Level(-8)

// New builds the shared slog logger writing to w at the given level and
// encoding. Levels are trace, debug, info, warn, and error; the encoding is
// json (the default when format is omitted) or text. Both encodings carry the
// same records; only the encoding differs.
func New(w io.Writer, level string, format ...string) (*slog.Logger, error) {
	parsed, err := parseLevel(level)
	if err != nil {
		return nil, err
	}
	if w == nil {
		return nil, fmt.Errorf("logging: nil writer")
	}
	encoding := "json"
	if len(format) > 1 {
		return nil, fmt.Errorf("logging: at most one format is accepted")
	}
	if len(format) == 1 {
		encoding, err = parseFormat(format[0])
		if err != nil {
			return nil, err
		}
	}
	options := &slog.HandlerOptions{
		Level:       parsed,
		ReplaceAttr: levelLabel,
	}
	if encoding == "text" {
		return slog.New(IsolateHandler(newEnvelopeHandler(slog.NewTextHandler(w, options)))), nil
	}
	// A failing or panicking sink must never fail or recursively log observed
	// work, so the shared handler is isolated at its invocation boundary.
	return slog.New(IsolateHandler(newEnvelopeHandler(slog.NewJSONHandler(w, options)))), nil
}

func parseLevel(level string) (slog.Level, error) {
	switch strings.ToLower(strings.TrimSpace(level)) {
	case "", "info":
		return slog.LevelInfo, nil
	case "trace":
		return LevelTrace, nil
	case "debug":
		return slog.LevelDebug, nil
	case "warn":
		return slog.LevelWarn, nil
	case "error":
		return slog.LevelError, nil
	default:
		return 0, fmt.Errorf("logging: unsupported level %q", level)
	}
}

func parseFormat(format string) (string, error) {
	switch strings.ToLower(strings.TrimSpace(format)) {
	case "", "json":
		return "json", nil
	case "text":
		return "text", nil
	default:
		return "", fmt.Errorf("logging: unsupported format %q", format)
	}
}

// levelLabel maps only the built-in top-level level value below DEBUG to the
// fixed TRACE label. It is not a redaction or string-substitution mechanism:
// debug, info, warn, and error keep slog's standard labels in both encodings.
func levelLabel(_ []string, attr slog.Attr) slog.Attr {
	if attr.Key != slog.LevelKey {
		return attr
	}
	if level, ok := attr.Value.Any().(slog.Level); ok && level == LevelTrace {
		return slog.String(slog.LevelKey, "TRACE")
	}
	return attr
}

// WithComponent returns a logger that stamps the component on every entry.
func WithComponent(log *slog.Logger, component string) *slog.Logger {
	if log == nil {
		log = slog.Default()
	}
	return log.With(AttrComponent, component)
}

// WithJob returns a logger correlated with one scheduler job round.
func WithJob(log *slog.Logger, jobID string) *slog.Logger {
	if log == nil {
		log = slog.Default()
	}
	return log.With(AttrJobID, jobID)
}

// NewID returns a random, opaque correlation identifier. It carries no user or
// host identifying information.
func NewID() string {
	var raw [8]byte
	if _, err := rand.Read(raw[:]); err != nil {
		// crypto/rand does not fail on supported platforms; a timestamp keeps
		// correlation working instead of panicking or dropping the log.
		return fmt.Sprintf("%x", time.Now().UnixNano())
	}
	return hex.EncodeToString(raw[:])
}

type contextKey struct{}

// WithLogger stores a correlated logger in ctx.
func WithLogger(ctx context.Context, log *slog.Logger) context.Context {
	return context.WithValue(ctx, contextKey{}, log)
}

// FromContext returns the logger stored in ctx, or fallback when none is set.
func FromContext(ctx context.Context, fallback *slog.Logger) *slog.Logger {
	if log, ok := ctx.Value(contextKey{}).(*slog.Logger); ok && log != nil {
		return log
	}
	if fallback == nil {
		return slog.Default()
	}
	return fallback
}

type requestIDKey struct{}

// WithRequestID stores the HTTP request correlation identifier in ctx.
func WithRequestID(ctx context.Context, id string) context.Context {
	return context.WithValue(ctx, requestIDKey{}, id)
}

// RequestIDFromContext returns the request correlation identifier, if any.
func RequestIDFromContext(ctx context.Context) string {
	id, _ := ctx.Value(requestIDKey{}).(string)
	return id
}

// ComponentState reports why a component is degraded.
type ComponentState struct {
	Component string    `json:"component"`
	Reason    string    `json:"reason"`
	Since     time.Time `json:"since"`
}

// Health is a concurrency-safe registry of degraded components. Degradation is
// sticky for the lifetime of the process: a recovered panic means an invariant
// was violated, so the component is not reported healthy again until restart.
type Health struct {
	mu       sync.Mutex
	degraded map[string]ComponentState
}

// NewHealth returns an empty, healthy registry.
func NewHealth() *Health {
	return &Health{degraded: make(map[string]ComponentState)}
}

// Degrade records component as degraded. The first reason and time are kept.
// The stored reason is bounded and never contains raw error text: a recovered
// panic stores panic:<class>, and any other error stores "degraded". The
// signature, the sticky lifetime, and the absence of a clearing path are
// unchanged.
func (h *Health) Degrade(component string, err error) {
	if h == nil || component == "" {
		return
	}
	reason := degradedReason(err)
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.degraded == nil {
		h.degraded = make(map[string]ComponentState)
	}
	if _, exists := h.degraded[component]; exists {
		return
	}
	h.degraded[component] = ComponentState{Component: component, Reason: reason, Since: time.Now().UTC()}
}

// panicError carries only the bounded panic class into the health registry.
type panicError struct{ class string }

func (e *panicError) Error() string { return "panic:" + e.class }

// degradedReason returns a bounded reason for a degraded component. Raw error
// text may carry tokens, identifiers, or user content, so it is never stored.
func degradedReason(err error) string {
	var panicFailure *panicError
	if errors.As(err, &panicFailure) {
		return "panic:" + panicFailure.class
	}
	return "degraded"
}

// Healthy reports whether no component is degraded.
func (h *Health) Healthy() bool {
	if h == nil {
		return true
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	return len(h.degraded) == 0
}

// Degraded returns the degraded components sorted by name.
func (h *Health) Degraded() []ComponentState {
	if h == nil {
		return nil
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	out := make([]ComponentState, 0, len(h.degraded))
	for _, state := range h.degraded {
		out = append(out, state)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Component < out[j].Component })
	return out
}

// Recover is the deferred panic boundary for worker goroutines. It logs the
// panic exactly once with a bounded panic class and frame-only caller stack,
// and marks the component degraded. The panic value itself is never formatted.
// Normal returns are left untouched.
func Recover(log *slog.Logger, health *Health, component string) {
	recovered := recover()
	if recovered == nil {
		return
	}
	if log == nil {
		log = slog.Default()
	}
	class := panicClassOf(recovered)
	Emit(log, slog.LevelError, MsgPanicRecovered,
		Component(component),
		PanicClass(class),
		Stack(capturePanicFrames()),
	)
	if health != nil {
		health.Degrade(component, &panicError{class: class})
	}
}

// Middleware correlates each HTTP request with a generated request id, exposes
// a correlated logger through the request context, and recovers handler panics
// with a single ERROR log entry, a degraded component, and a generic 500.
func Middleware(log *slog.Logger, health *Health, component string, next http.Handler) http.Handler {
	if log == nil {
		log = slog.Default()
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		id := NewID()
		log := log.With(AttrComponent, component, AttrRequestID, id)
		ctx := WithLogger(r.Context(), log)
		ctx = WithRequestID(ctx, id)
		w.Header().Set("X-Request-ID", id)

		tracked := &trackingWriter{ResponseWriter: w}
		defer func() {
			recovered := recover()
			if recovered == nil {
				return
			}
			class := panicClassOf(recovered)
			EmitContext(r.Context(), log, slog.LevelError, MsgPanicRecovered,
				PanicClass(class),
				Stack(capturePanicFrames()),
			)
			if health != nil {
				health.Degrade(component, &panicError{class: class})
			}
			if !tracked.wrote {
				tracked.WriteHeader(http.StatusInternalServerError)
				_, _ = tracked.Write([]byte(`{"error":"internal"}`))
			}
		}()
		next.ServeHTTP(tracked, r.WithContext(ctx))
	})
}

type trackingWriter struct {
	http.ResponseWriter
	wrote bool
}

func (w *trackingWriter) WriteHeader(status int) {
	w.wrote = true
	w.ResponseWriter.WriteHeader(status)
}

func (w *trackingWriter) Write(body []byte) (int, error) {
	w.wrote = true
	return w.ResponseWriter.Write(body)
}
