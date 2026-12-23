package main

import (
	"context"
	"energy-mk/internal/store"
	"errors"
	"io"
	"os"
	"os/signal"
	"syscall"

	"energy-mk/internal/config"
)

// version is overridden by the container build.
var version = "dev"

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	os.Exit(run(ctx, os.LookupEnv, os.Stdout, os.Stderr, Dependencies{}))
}

// run executes the service and returns the process exit code. Failures are
// reported as one fixed-schema bootstrap event; the raw error text is never
// written. Run reports configuration and logger-construction failures itself,
// so run only adds an event for an error Run has not already reported.
func run(ctx context.Context, lookup config.LookupFunc, stdout, stderr io.Writer, deps Dependencies) int {
	boot := newBootstrapEmitter(stderr)
	deps.Bootstrap = boot
	if err := Run(ctx, lookup, stdout, deps); err != nil {
		if !boot.Reported() && !errors.Is(err, store.ErrStartupReported) {
			boot.Emit(bootstrapStageStartup, bootstrapClassOf(err), bootstrapFieldOf(err))
		}
		return 1
	}
	return 0
}
