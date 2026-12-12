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
	"net/http"
	"os"
	"strings"
	"time"

	"energy-mk/internal/auth"
	"energy-mk/internal/config"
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
}

// version is overridden by the container build.
var version = "dev"

func main() {
	os.Exit(run(context.Background(), os.Args[1:], os.Getenv, os.Stdin, os.Stdout, os.Stderr,
		Dependencies{Bootstrap: auth.Bootstrap, ResetPassword: auth.ResetPassword}))
}

func run(ctx context.Context, args []string, getenv func(string) string, stdin io.Reader, stdout, stderr io.Writer, deps Dependencies) int {
	if len(args) == 0 {
		usage(stderr)
		return 2
	}
	switch args[0] {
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
		fmt.Fprintf(stderr, "adminctl: unknown command %q\n", args[0])
		usage(stderr)
		return 2
	}
}

func runBootstrap(ctx context.Context, args []string, getenv func(string) string, stderr io.Writer, deps Dependencies) int {
	flags := flag.NewFlagSet("bootstrap", flag.ContinueOnError)
	flags.SetOutput(stderr)
	username := flags.String("username", "", "administrator login name")
	if err := flags.Parse(args); err != nil {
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

	dbPath := getenv(config.EnvDBPath)
	if dbPath == "" {
		dbPath = "energy.db"
	}
	db, err := store.Open(ctx, dbPath)
	if err != nil {
		fmt.Fprintf(stderr, "adminctl: open database: %v\n", err)
		return 1
	}
	defer func() {
		if closeErr := db.Close(); closeErr != nil {
			fmt.Fprintf(stderr, "adminctl: close database: %v\n", closeErr)
		}
	}()
	if err := deps.Bootstrap(ctx, db, *username); err != nil {
		if errors.Is(err, context.Canceled) {
			fmt.Fprintln(stderr, "adminctl: bootstrap cancelled")
			return 1
		}
		fmt.Fprintf(stderr, "adminctl: bootstrap administrator: %v\n", err)
		return 1
	}
	fmt.Fprintf(stderr, "adminctl: administrator %q created\n", *username)
	return 0
}

func runPassword(ctx context.Context, args []string, getenv func(string) string, stdin io.Reader, stdout, stderr io.Writer, deps Dependencies) int {
	flags := flag.NewFlagSet("password", flag.ContinueOnError)
	flags.SetOutput(stderr)
	username := flags.String("username", "", "administrator login name")
	if err := flags.Parse(args); err != nil {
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

	dbPath := getenv(config.EnvDBPath)
	if dbPath == "" {
		dbPath = "energy.db"
	}
	db, err := store.Open(ctx, dbPath)
	if err != nil {
		fmt.Fprintf(stderr, "adminctl: open database: %v\n", err)
		return 1
	}
	defer func() {
		if closeErr := db.Close(); closeErr != nil {
			fmt.Fprintf(stderr, "adminctl: close database: %v\n", closeErr)
		}
	}()
	if err := deps.ResetPassword(ctx, db, *username, stdin, stdout); err != nil {
		if errors.Is(err, context.Canceled) {
			fmt.Fprintln(stderr, "adminctl: password reset cancelled")
			return 1
		}
		fmt.Fprintf(stderr, "adminctl: reset password: %v\n", err)
		return 1
	}
	fmt.Fprintf(stderr, "adminctl: password reset for %q succeeded\n", *username)
	return 0
}

func usage(w io.Writer) {
	fmt.Fprint(w, `usage: adminctl <command> [flags]

Commands:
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
