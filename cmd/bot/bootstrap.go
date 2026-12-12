package main

// The bootstrap emitter reports startup failures that happen before any
// process logger exists, such as configuration validation or logger
// construction. It deliberately bypasses log/slog: those paths may be the very
// reason the logger could not be built.
//
// The emitted event has a fixed schema and carries only bounded values. The raw
// returned error text is never written, so a secret embedded in a validation
// value cannot leak to stderr.

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"

	"energy-mk/internal/apperr"
)

// Bootstrap stages name the pre-logger boundary that failed. A caller value
// outside this closed set is reported as bootstrapStageStartup.
const (
	bootstrapStageConfig  = "config"
	bootstrapStageLogging = "logging"
	bootstrapStageStartup = "startup"
)

// Bootstrap error classes are a closed set. Unknown failures are reported as
// bootstrapClassUnknown instead of exposing the raw error.
const (
	bootstrapClassValidation = "validation"
	bootstrapClassCanceled   = "canceled"
	bootstrapClassTimeout    = "timeout"
	bootstrapClassUnknown    = "unknown"
)

// maxBootstrapField bounds the optional field name; configuration variable
// names are shorter than this.
const maxBootstrapField = 64

// bootstrapEvent is the complete JSON schema of a bootstrap failure record.
// There is no message or error field by design.
type bootstrapEvent struct {
	Stage      string `json:"stage"`
	ErrorClass string `json:"error_class"`
	Field      string `json:"field,omitempty"`
}

// bootstrapEmitter writes at most one fixed-schema event per failure to a
// supplied writer. It is used on the single-threaded startup path and is not
// safe for concurrent use. Write failures are ignored: reporting a startup
// problem must never add a new one.
type bootstrapEmitter struct {
	w        io.Writer
	reported bool
}

// newBootstrapEmitter returns an emitter writing to w. A nil writer falls back
// to os.Stderr.
func newBootstrapEmitter(w io.Writer) *bootstrapEmitter {
	if w == nil {
		w = os.Stderr
	}
	return &bootstrapEmitter{w: w}
}

// Reported reports whether an event was already written. main uses it to avoid
// a second event for an error Run has already reported before returning.
func (e *bootstrapEmitter) Reported() bool {
	return e != nil && e.reported
}

// Emit writes one bootstrap event. stage, class, and field are sanitized to
// their closed/bounded forms; an invalid field is omitted.
func (e *bootstrapEmitter) Emit(stage, class, field string) {
	if e == nil {
		return
	}
	event := bootstrapEvent{
		Stage:      boundedBootstrapStage(stage),
		ErrorClass: boundedBootstrapClass(class),
		Field:      boundedBootstrapField(field),
	}
	payload, err := json.Marshal(event)
	if err != nil {
		return
	}
	payload = append(payload, '\n')
	if _, err := e.w.Write(payload); err != nil {
		return
	}
	e.reported = true
}

// bootstrapClassOf derives a bounded class from typed or sentinel errors. It
// never inspects error text.
func bootstrapClassOf(err error) string {
	var validation *apperr.ValidationError
	switch {
	case err == nil:
		return bootstrapClassUnknown
	case errors.As(err, &validation):
		return bootstrapClassValidation
	case errors.Is(err, context.Canceled):
		return bootstrapClassCanceled
	case errors.Is(err, context.DeadlineExceeded):
		return bootstrapClassTimeout
	default:
		return bootstrapClassUnknown
	}
}

// bootstrapFieldOf returns the bounded setting name for a typed validation
// error, or an empty string when no safe name is available.
func bootstrapFieldOf(err error) string {
	var validation *apperr.ValidationError
	if errors.As(err, &validation) {
		return boundedBootstrapField(validation.Field)
	}
	return ""
}

func boundedBootstrapStage(stage string) string {
	switch stage {
	case bootstrapStageConfig, bootstrapStageLogging:
		return stage
	default:
		return bootstrapStageStartup
	}
}

func boundedBootstrapClass(class string) string {
	switch class {
	case bootstrapClassValidation, bootstrapClassCanceled, bootstrapClassTimeout:
		return class
	default:
		return bootstrapClassUnknown
	}
}

// boundedBootstrapField accepts only uppercase configuration-style names: a
// leading letter followed by letters, digits, or underscores. Anything else is
// dropped rather than risk logging a value.
func boundedBootstrapField(field string) string {
	if len(field) < 1 || len(field) > maxBootstrapField {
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
