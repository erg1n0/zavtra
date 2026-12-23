// Command adminctl is the local operator CLI. It is the only path that may
// create the first administrator or reset a password offline: there is no web
// registration, no default account, and no reset through the running bot. The
// actions themselves are injected by the authentication package so this
// command does not depend on it.
package main

import (
	"context"
	"database/sql"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"strings"
	"time"

	"energy-mk/internal/auth"
	"energy-mk/internal/config"
	"energy-mk/internal/logging"
	"energy-mk/internal/store"
)

// BootstrapFunc creates the first administrator. It must hash the credential
// with Argon2id, never accept a default, and return an error instead of
// printing secret material.
type BootstrapFunc func(ctx context.Context, db *sql.DB, username string) error

// ResetPasswordFunc replaces an existing administrator's password offline. It
// receives the operator input and output streams so the password is read from
// an interactive prompt or protected stdin and never from arguments or the
// environment.
type ResetPasswordFunc func(ctx context.Context, db *sql.DB, username string, in io.Reader, out io.Writer) error

// Dependencies holds the injectable command hooks.
type Dependencies struct {
	Bootstrap     BootstrapFunc
	ResetPassword ResetPasswordFunc
	// APIBaseURL overrides the Telegram Bot API base URL for the preview send
	// path; empty keeps the production default. HTTPClient bounds its
	// requests, and Now fixes the rendering clock in tests.
	APIBaseURL string
	HTTPClient *http.Client
	Now        func() time.Time
	// Logger is the single process logger configured by run from the shared
	// logging settings and written to stderr. A nil logger keeps diagnostics
	// silent for direct subcommand tests.
	Logger *slog.Logger
	// CloseDB releases an opened database. A nil hook calls the database's own
	// Close. It is injectable so the fixed close-failure diagnostic, which a
	// healthy driver cannot produce, stays covered without changing the
	// command result.
	CloseDB func(io.Closer) error
}

// version is overridden by the container build.
var version = "dev"

func main() {
	os.Exit(run(context.Background(), os.Args[1:], os.Getenv, os.Stdin, os.Stdout, os.Stderr,
		Dependencies{Bootstrap: auth.Bootstrap, ResetPassword: auth.ResetPassword}))
}

func run(ctx context.Context, args []string, getenv func(string) string, stdin io.Reader, stdout, stderr io.Writer, deps Dependencies) int {
	boot := newBootstrapEmitter(stderr)
	log, err := configureLogging(getenv, boot, stderr)
	if err != nil {
		return 1
	}
	deps.Logger = log
	ctx = logging.WithLogger(ctx, log)
	if len(args) == 0 {
		usage(stderr)
		return 2
	}
	switch args[0] {
	case "init":
		if len(args) != 1 {
			fmt.Fprintln(stderr, "adminctl: init accepts no arguments")
			return 2
		}
		if err := store.Initialize(ctx, databasePath(getenv), store.WithLogger(log)); err != nil {
			fmt.Fprintln(stderr, "adminctl: initialization failed; preserve the target and inspect storage diagnostics")
			return 1
		}
		fmt.Fprintln(stderr, "adminctl: database initialized")
		return 0
	case "bootstrap":
		return runBootstrap(ctx, args[1:], getenv, stderr, deps)
	case "password":
		return runPassword(ctx, args[1:], getenv, stdin, stdout, stderr, deps)
	case "preview":
		return runPreview(ctx, args[1:], getenv, stdout, stderr, deps)
	case "help", "-h", "--help":
		usage(stdout)
		return 0
	default:
		fmt.Fprintln(stderr, "adminctl: unknown command")
		usage(stderr)
		return 2
	}
}

// configureLogging reads the shared logging settings once, before any command
// work. An invalid setting fails with one bounded bootstrap event that names
// only the setting, never the supplied value.
func configureLogging(getenv func(string) string, boot *bootstrapEmitter, stderr io.Writer) (*slog.Logger, error) {
	lookup := func(key string) (string, bool) {
		if getenv == nil {
			return "", false
		}
		value := getenv(key)
		return value, value != ""
	}
	settings, err := config.LoadLoggingFrom(lookup)
	if err != nil {
		boot.Emit(bootstrapStageConfig, bootstrapClassOf(err), bootstrapFieldOf(err))
		return nil, err
	}
	log, err := logging.New(stderr, settings.Level, settings.Format)
	if err != nil {
		boot.Emit(bootstrapStageLogging, bootstrapClassOf(err), "")
		return nil, err
	}
	return log, nil
}

func runBootstrap(ctx context.Context, args []string, getenv func(string) string, stderr io.Writer, deps Dependencies) int {
	flags := flag.NewFlagSet("bootstrap", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	username := flags.String("username", "", "administrator login name")
	if err := flags.Parse(args); err != nil {
		fmt.Fprintln(stderr, "adminctl: invalid bootstrap arguments")
		return 2
	}
	if *username == "" {
		fmt.Fprintln(stderr, "adminctl: bootstrap requires -username")
		return 2
	}
	if deps.Bootstrap == nil {
		fmt.Fprintln(stderr, "adminctl: admin bootstrap is not available in this build")
		return 1
	}

	db, err := store.Open(ctx, databasePath(getenv), store.WithLogger(deps.Logger))
	if err != nil {
		reportOpenFailure(stderr, err)
		return 1
	}
	defer closeDatabase(db, deps, stderr, "database")
	if err := deps.Bootstrap(ctx, db, *username); err != nil {
		if errors.Is(err, context.Canceled) {
			fmt.Fprintln(stderr, "adminctl: bootstrap cancelled")
			return 1
		}
		if errors.Is(err, auth.ErrAlreadyProvisioned) {
			fmt.Fprintln(stderr, "adminctl: administrator already exists")
			return 1
		}
		fmt.Fprintln(stderr, "adminctl: bootstrap administrator failed")
		return 1
	}
	fmt.Fprintln(stderr, "adminctl: administrator created")
	return 0
}

func runPassword(ctx context.Context, args []string, getenv func(string) string, stdin io.Reader, stdout, stderr io.Writer, deps Dependencies) int {
	flags := flag.NewFlagSet("password", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	username := flags.String("username", "", "administrator login name")
	if err := flags.Parse(args); err != nil {
		fmt.Fprintln(stderr, "adminctl: invalid password arguments")
		return 2
	}
	if strings.TrimSpace(*username) == "" {
		fmt.Fprintln(stderr, "adminctl: password requires -username")
		return 2
	}
	if deps.ResetPassword == nil {
		fmt.Fprintln(stderr, "adminctl: password reset is not available in this build")
		return 1
	}

	db, err := store.Open(ctx, databasePath(getenv), store.WithLogger(deps.Logger))
	if err != nil {
		reportOpenFailure(stderr, err)
		return 1
	}
	defer closeDatabase(db, deps, stderr, "database")
	if err := deps.ResetPassword(ctx, db, *username, stdin, stdout); err != nil {
		if errors.Is(err, context.Canceled) {
			fmt.Fprintln(stderr, "adminctl: password reset cancelled")
			return 1
		}
		if errors.Is(err, auth.ErrAdminNotFound) {
			fmt.Fprintln(stderr, "adminctl: administrator does not exist")
			return 1
		}
		if errors.Is(err, auth.ErrPasswordPolicy) {
			fmt.Fprintln(stderr, "adminctl: password does not meet the minimum requirements")
			return 1
		}
		fmt.Fprintln(stderr, "adminctl: password reset failed")
		return 1
	}
	fmt.Fprintln(stderr, "adminctl: password reset succeeded")
	return 0
}

// closeDatabase releases db and reports a close failure with one fixed
// diagnostic. The raw error is never written: it can carry driver detail. The
// command's result and exit status are already decided when the deferred close
// runs, so a close failure never changes them.
func closeDatabase(db io.Closer, deps Dependencies, stderr io.Writer, label string) {
	var err error
	if deps.CloseDB != nil {
		err = deps.CloseDB(db)
	} else {
		err = db.Close()
	}
	if err != nil {
		fmt.Fprintf(stderr, "adminctl: cannot close %s\n", label)
	}
}

func usage(w io.Writer) {
	fmt.Fprint(w, `usage: adminctl <command> [flags]

Commands:
  init                        initialize an absent database offline
  bootstrap -username <name>  create the first administrator (local only)
  password -username <name>   reset an existing administrator's password
                              offline; reads the new password from a prompt
                              or protected stdin, never argv or environment
  preview -config <file> [-send]
                              render one scope's schedule message from the
                              database read-only; -send delivers the parts as
                              labelled test messages (docs/preview.md)
  help                        show this help

The database path comes from ENERGYMK_DB_PATH (default energy.db). Other
service settings are not required; this CLI never starts the bot or HTTP
server. Stop every database opener and create a verified backup before any
credential change.
`)
}
func databasePath(getenv func(string) string) string {
	if path := getenv(config.EnvDBPath); path != "" {
		return path
	}
	return "energy.db"
}
func reportOpenFailure(stderr io.Writer, err error) {
	if errors.Is(err, store.ErrAbsent) {
		fmt.Fprintln(stderr, "adminctl: database absent; run adminctl init offline")
		return
	}
	fmt.Fprintln(stderr, "adminctl: cannot open database; preserve the target and inspect storage diagnostics")
}
