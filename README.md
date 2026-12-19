# energy-mk

Telegram bot and small server-rendered admin console that report published
electricity outage schedules for two regions (Миколаївщина and
Дніпропетровщина). It is a single-instance, local-first Go service: one process
runs the scheduler, the Telegram surface, and the admin console against an
embedded Turso-family database file.

The source of truth is the schedule published by the regional operator. The bot
only reports published schedules; it never measures household power and never
claims a verified restoration.

## Status

This repository is being implemented under the OpenSpec change
`add-electricity-notification-bot`. The runtime skeleton is in place:
configuration loading, database startup with migrations, the five-minute source
polling cadence and one-minute evaluation cadence behind database leases,
structured logging with panic recovery, health endpoints, container packaging,
and the operator CLI entry point. Domain services are wired into
`cmd/bot` through narrow hooks as they land; deferred capabilities (official
source plugin, additional regions, backup automation, public release) are not
delivered by this change.

## Requirements

- Go 1.27.4
- Podman with podman-compose for the local container deployment
- No external services beyond Telegram and the schedule source

## Configuration

All settings come from `ENERGYMK_*` environment variables. Required values are
validated at startup and the process exits with a message naming the offending
variable; secret values are never echoed. The full reference, including
defaults and the database driver decision, is in
[docs/configuration.md](docs/configuration.md).

For non-container development, copy `.env.example` and export the variables
into the process environment; Go does not automatically load `.env`. For the
canonical container deployment, use `deploy/.env.example` and the
[local deployment guide](docs/local-deployment.md) instead.

Required: `ENERGYMK_TELEGRAM_BOT_TOKEN`, `ENERGYMK_SESSION_KEY`,
`ENERGYMK_TOTP_ENCRYPTION_KEY`, `ENERGYMK_SCHEDULE_SOURCE`, and
`ENERGYMK_ADMIN_TRANSPORT` (`proxy` or `loopback`).
`ENERGYMK_SCHEDULE_SOURCE` is required with no implicit default; the only
accepted value is `official-miyinvertor`. It is a composite policy, not a
comma-separated provider list: Mykolaiv uses the official JSON source as
primary with miyinvertor as fallback, and Dnipro uses miyinvertor only.
Ranok is never queried or used as a fallback. Legacy single-source values such
as `miyinvertor` alone fail startup. The `proxy` transport additionally requires
`ENERGYMK_TRUSTED_PROXY_CIDR`; startup fails until it lists the reverse proxy
address or network.

`ENERGYMK_MIYINVERTOR_BASE_URL` optionally overrides the miyinvertor
publication host (default `https://miyinvertor.com.ua`). The repository ships
no credentials; tests point it at a local fixture server.

The ДнЕМ parser supports structure version `miyinvertor-html-v5`
(`internal/source/miyinvertor.PayloadStructureVersion`) and fails closed on any
other shape. It accepts identity only when the complete document, the page
`<title>`, and the heading all identify ДнЕМ; wording inside comments, scripts,
styles, or templates never establishes identity. Hidden content is excluded
only from ДнЕМ advisory classification: a callout block or emergency wording
inside an element hidden by `hidden`, `aria-hidden="true"`, `display:none`,
`visibility:hidden`, or a `hidden` class (including on an ancestor) is not
advisory evidence. Hidden filtering does not apply to page identity or queue
extraction.

The dynamic ДнЕМ queue catalogue contains exactly the published `data-q`
identifiers: unique, nonempty, at most 256 entries and 32 bytes each, and in
`digits.digits` form. Identifiers are never positionally remapped. A malformed,
duplicate, unsupported, or out-of-bounds identifier rejects the whole
publication as incompatible; no partial catalogue is made current. A visible
`div.note.bad` raises applicability-unknown only for a whole approved warning
sentence, and a visible `div.note.wait` records emergency cancellation only for
the whole decoded sentence `Аварійні відключення скасовано о HH:MM` with a
valid 24-hour time. A hidden note block is ignored, while negated, embedded, or
conflicting warning, suspension, or cancellation wording rejects the payload.
Encoding is not decoded before every conflict check, so entity-encoded variants
are not guaranteed to be recognized. See
[`internal/source/README.md`](internal/source/README.md) for validation, date,
suspension, explicit no-outage marker, and watermark details.

Response sizes are bounded before parsing. Each miyinvertor page (both
operators) is limited to 8 MiB; a larger HTTP 200 page is a non-retryable size
failure that retains the payload-incompatibility error contract, and the body
is neither parsed nor captured. Each official JSON endpoint has a 4 MiB cap; an
oversized endpoint body is a non-retryable payload-incompatibility failure for
that endpoint and is never parsed as schedule data. The other endpoints of the
same round are still fetched: an oversized required schedule endpoint fails the
round while independently fetched GAV/SGAV evidence is retained, and an
oversized optional catalogue endpoint leaves that catalogue invalid. Non-200
responses keep their status-based classification and retry behavior.

## Build, test, and run

```sh
go build ./...
go test ./... -count=1
go run ./cmd/bot
```

The service opens and migrates the database at startup, then runs the
scheduler, the Telegram surface, the delivery worker, and one HTTP listener
(`ENERGYMK_HTTP_ADDR`, default `127.0.0.1:8080`) serving:

- `GET /healthz` (also `HEAD`) — liveness; `200` with `{"status":"ok"}` while
  the process is running.
- `GET /readyz` (also `HEAD`) — readiness; `200` with `{"status":"ready"}` only
  when the database answers a ping within 2 seconds, the migration ledger
  still reports the migrations applied at startup, and no component is
  degraded. Otherwise `503` with `{"status":"not_ready","checks":{...}}`.
- `/` and `/admin/...` — the server-rendered administration console, including
  the unauthenticated login at `/admin/login`.

There is no second console listener: `ENERGYMK_ADMIN_BIND` is validated and
logged, but the console is served on the same `ENERGYMK_HTTP_ADDR` listener.
Before any console handler or session runs, the transport policy rejects
requests with `421 Misdirected Request` unless they arrived over the chosen
path: through a trusted proxy (`ENERGYMK_TRUSTED_PROXY_CIDR`) asserting
`X-Forwarded-Proto: https`, or from a loopback peer with the `loopback`
transport. `/healthz` and `/readyz` are registered ahead of the console and are
not subject to that policy.

Readiness failures are also logged once with the check states. Expected
shutdown cancellation is not logged as an error.

### Container

The canonical local Podman Compose deployment is documented in the
[local deployment guide](docs/local-deployment.md). Docker Compose support and
verification are deferred and unverified. The deployment runs the bot as
`10001:10001`, persists `/data` in a dedicated bind mount, and in the tracked
Compose configuration publishes only the TLS proxy on
`192.168.122.119:8443`; the bot port is not host-published, and the loopback
`127.0.0.1:8443` mapping is commented out. Follow that
guide for provider prerequisites, permissions, TLS and exclusive bootstrap.

## Operator CLI

`adminctl bootstrap -username <name>` creates the first administrator; there
is no web registration or default account. It opens and migrates the database,
uses `ENERGYMK_DB_PATH` (default `energy.db`), requires
`ENERGYMK_TOTP_ENCRYPTION_KEY`, prompts for a password, and prints TOTP
enrollment material once. Recovery codes are issued
at first login. The CLI must have exclusive access to the database: do not
`exec` it into the running bot container. For the exact fail-safe container
procedure and private handling of enrollment and recovery material, see the
[local deployment guide](docs/local-deployment.md#first-start-and-exclusive-administrator-bootstrap).
For a checkout, `go run ./cmd/adminctl bootstrap -username <name>` is likewise
safe only after all other database openers are stopped and the same database
path and TOTP encryption key are configured.

## Operations

- **Start/stop:** start the container or `go run ./cmd/bot`; stop with
  `SIGTERM`/`SIGINT`. On shutdown the service stops new rounds, cancels
  in-flight work, shuts the HTTP listener down with a 15-second budget, waits up
  to 15 seconds for the scheduler, Telegram, delivery, and scheduled-job loops,
  releases its database leases, and closes the database. Compose allows 30
  seconds before killing the container.
- **Rotate the bot token:** update `.env`, then restart the service. The
  previous token stops working when Telegram accepts the new one.
- **Read source health:** the admin console reports freshness, consecutive
  failures, error class, payload compatibility, coverage, and mapping gaps;
  stale or incompatible sources are shown as degraded, never healthy.
- **Source incompatibility:** the parser rejects unknown payload shapes rather
  than guessing; the source is reported degraded and no partial schedule is
  stored. Oversized responses are rejected before parsing as non-retryable
  size or payload-incompatibility failures, never as successful parses.
  Investigate the source package README before changing the parser.
- **Source outage:** the service continues in a degraded, truthful state and
  never emits an outage, restoration, cancellation, or all-clear alert from
  unpublished, unknown, or stale data.
- **Logs:** JSON on stdout with `component`, `request_id`/`job_id`,
  `error_class`, and stack traces for recovered panics. Message bodies, tokens,
  TOTP material, and recovery codes are never logged.

Backups and off-host restore are a deferred follow-up recorded in the change,
not an automated capability of this version.

## Layout

```
cmd/bot          service entry point, health endpoints, signal handling
cmd/adminctl     local operator CLI
internal/config  environment loading and validation
internal/logging structured logging, correlation, panic recovery, health
internal/scheduler polling/evaluation cadences and database leases
internal/store   embedded database, migrations, repository helpers
internal/...     domain packages (schedule, source, alerts, delivery, telegram,
                 admin, auth, privacy)
```

OpenSpec planning is kept in the external store `energy-mk` at
`/home/default/openspec/energy-mk`. The repository-root `openspec` is a local
symlink to that store; it is not part of the repository and is ignored. Pass
`--store energy-mk` to spec and change commands.
