// Package bootstrap writes the single fixed-schema startup failure event used
// before a process logger exists, such as a configuration validation or logger
// construction failure. It deliberately bypasses log/slog: those paths may be
// the very reason the logger could not be built.
//
// The event carries only the common timestamp, ERROR severity, a fixed event
// name and component, and bounded stage, error class, and field values. Raw
// error text, secret values, and formatted arguments are never written.
package bootstrap

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"time"

	"energy-mk/internal/apperr"
)

// Components are the closed set of command entry points that emit the event.
const (
	ComponentBot      = "bot"
	ComponentAdminctl = "adminctl"
)

// Stages name the pre-logger boundary that failed. A caller value outside this
// closed set is reported as StageStartup.
const (
	StageConfig  = "config"
	StageLogging = "logging"
	StageStartup = "startup"
)

// Error classes are a closed set. Unknown failures are reported as
// ClassUnknown instead of exposing the raw error.
const (
	ClassValidation = "validation"
	ClassCanceled   = "canceled"
	ClassTimeout    = "timeout"
	ClassUnknown    = "unknown"
)

// maxField bounds the optional field name; configuration variable names are
// shorter than this.
const maxField = 64

// eventMsg is the fixed event name shared by both entry points.
const eventMsg = "startup failed"

// event is the complete JSON schema of a bootstrap failure record. There is no
// message or error field by design.
type event struct {
	Time       string `json:"time"`
	Level      string `json:"level"`
	Msg        string `json:"msg"`
	Component  string `json:"component"`
	Stage      string `json:"stage"`
	ErrorClass string `json:"error_class"`
	Field      string `json:"field,omitempty"`
}

// Emitter writes at most one fixed-schema event per failure to a supplied
// writer. It is used on the single-threaded startup path and is not safe for
// concurrent use. Write failures are ignored: reporting a startup problem must
// never add a new one.
type Emitter struct {
	w         io.Writer
	component string
	reported  bool
}

// New returns an emitter writing to w. A nil writer falls back to os.Stderr;
// an unknown component is bounded to ComponentBot.
func New(w io.Writer, component string) *Emitter {
	if w == nil {
		w = os.Stderr
	}
	return &Emitter{w: w, component: boundedComponent(component)}
}

// Reported reports whether an event was already written.
func (e *Emitter) Reported() bool {
	return e != nil && e.reported
}

// Emit writes one bootstrap event. stage, class, and field are sanitized to
// their closed/bounded forms; an invalid field is omitted.
func (e *Emitter) Emit(stage, class, field string) {
	if e == nil {
		return
	}
	payload, err := json.Marshal(event{
		Time:       time.Now().UTC().Format(time.RFC3339Nano),
		Level:      "ERROR",
		Msg:        eventMsg,
		Component:  e.component,
		Stage:      boundedStage(stage),
		ErrorClass: boundedClass(class),
		Field:      boundedField(field),
	})
	if err != nil {
		return
	}
	payload = append(payload, '\n')
	if _, err := e.w.Write(payload); err != nil {
		return
	}
	e.reported = true
}

// ClassOf derives a bounded class from typed or sentinel errors. It never
// inspects error text.
func ClassOf(err error) string {
	var validation *apperr.ValidationError
	switch {
	case err == nil:
		return ClassUnknown
	case errors.As(err, &validation):
		return ClassValidation
	case errors.Is(err, context.Canceled):
		return ClassCanceled
	case errors.Is(err, context.DeadlineExceeded):
		return ClassTimeout
	default:
		return ClassUnknown
	}
}

// FieldOf returns the bounded setting name for a typed validation error, or an
// empty string when no safe name is available.
func FieldOf(err error) string {
	var validation *apperr.ValidationError
	if errors.As(err, &validation) {
		return boundedField(validation.Field)
	}
	return ""
}

func boundedComponent(component string) string {
	switch component {
	case ComponentAdminctl:
		return ComponentAdminctl
	default:
		return ComponentBot
	}
}

func boundedStage(stage string) string {
	switch stage {
	case StageConfig, StageLogging:
		return stage
	default:
		return StageStartup
	}
}

func boundedClass(class string) string {
	switch class {
	case ClassValidation, ClassCanceled, ClassTimeout:
		return class
	default:
		return ClassUnknown
	}
}

// boundedField accepts only uppercase configuration-style names: a leading
// letter followed by letters, digits, or underscores. Anything else is dropped
// rather than risk logging a value.
func boundedField(field string) string {
	if len(field) < 1 || len(field) > maxField {
		return ""
	}
	for i := range len(field) {
		c := field[i]
		if c >= 'A' && c <= 'Z' {
			continue
		}
		if i > 0 && (c == '_' || c >= '0' && c <= '9') {
			continue
		}
		return ""
	}
	return field
}
