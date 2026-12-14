package main

// The bot entry point reports pre-logger startup failures through the shared
// fixed-schema bootstrap event. These aliases keep the event vocabulary local
// to this command while the schema itself is defined once in internal/bootstrap.

import (
	"io"

	"energy-mk/internal/bootstrap"
)

const (
	bootstrapStageConfig  = bootstrap.StageConfig
	bootstrapStageLogging = bootstrap.StageLogging
	bootstrapStageStartup = bootstrap.StageStartup
)

const (
	bootstrapClassValidation = bootstrap.ClassValidation
	bootstrapClassCanceled   = bootstrap.ClassCanceled
	bootstrapClassTimeout    = bootstrap.ClassTimeout
	bootstrapClassUnknown    = bootstrap.ClassUnknown
)

type bootstrapEmitter = bootstrap.Emitter

func newBootstrapEmitter(w io.Writer) *bootstrapEmitter {
	return bootstrap.New(w, bootstrap.ComponentBot)
}

func bootstrapClassOf(err error) string { return bootstrap.ClassOf(err) }

func bootstrapFieldOf(err error) string { return bootstrap.FieldOf(err) }
