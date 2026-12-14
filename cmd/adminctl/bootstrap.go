package main

// The operator CLI reports pre-logger startup failures through the shared
// fixed-schema bootstrap event, on the same diagnostic stream as its other
// diagnostics and never on stdout.

import (
	"io"

	"energy-mk/internal/bootstrap"
)

const (
	bootstrapStageConfig  = bootstrap.StageConfig
	bootstrapStageLogging = bootstrap.StageLogging
)

const (
	bootstrapClassValidation = bootstrap.ClassValidation
	bootstrapClassCanceled   = bootstrap.ClassCanceled
	bootstrapClassTimeout    = bootstrap.ClassTimeout
	bootstrapClassUnknown    = bootstrap.ClassUnknown
)

type bootstrapEmitter = bootstrap.Emitter

func newBootstrapEmitter(w io.Writer) *bootstrapEmitter {
	return bootstrap.New(w, bootstrap.ComponentAdminctl)
}

func bootstrapClassOf(err error) string { return bootstrap.ClassOf(err) }

func bootstrapFieldOf(err error) string { return bootstrap.FieldOf(err) }
