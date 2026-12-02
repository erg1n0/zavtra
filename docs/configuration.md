# Configuration reference

All configuration is read from the process environment at startup. Missing or
malformed values fail startup with a typed validation error naming every
offending variable; secret values are never echoed.

## Variables

| Variable | Required | Default | Allowed values / notes |
| --- | --- | --- | --- |
| `ENERGYMK_DB_PATH` | yes (defaulted) | `energy.db` | Path to the database file. In the container: `/data/energy.db`. Parent directory must be writable. |
| `ENERGYMK_SCHEDULE_SOURCE` | yes | — | Composite source policy. The only accepted value is `official-miyinvertor`: Mykolaiv uses the official JSON source as primary with miyinvertor as fallback, and Dnipro uses miyinvertor with no fallback. This is a policy value, not a source ID and not a comma-separated provider list. Unset, unknown, legacy `miyinvertor`-only, comma-separated, or partially configured values fail startup with a typed error naming this variable. `miyinvertor` remains the persisted source identity for existing history. Ranok is never queried, used as a fallback, or merged. |
| `ENERGYMK_TELEGRAM_BOT_TOKEN` | yes | — | Telegram Bot API token. Never logged. |
| `ENERGYMK_SESSION_KEY` | yes | — | Secret used to protect admin sessions and CSRF state. Never logged. |
| `ENERGYMK_TOTP_ENCRYPTION_KEY` | yes | — | Secret used to encrypt TOTP material at rest. Never logged. |
| `ENERGYMK_ADMIN_TRANSPORT` | yes | — | `proxy` (TLS-terminating reverse proxy that asserts the forwarded scheme) or `loopback` (loopback-only peers reached through a local tunnel). No default so the operator chooses deliberately. |
| `ENERGYMK_ADMIN_BIND` | no | `127.0.0.1:8090` | Validated as a `host:port` and logged at startup, but it does not create a listener: the console is served on the `ENERGYMK_HTTP_ADDR` listener. Kept for explicit operator intent and future use. |
| `ENERGYMK_TRUSTED_PROXY_CIDR` | required for `proxy` | empty | Comma-separated CIDR blocks allowed to assert forwarded headers. `proxy` startup fails until at least one valid CIDR is listed; with `loopback` the value is unused. |
| `ENERGYMK_HTTP_ADDR` | no | `127.0.0.1:8080` | `host:port` for the single HTTP listener. It serves `/healthz`, `/readyz`, and the administration console (`/`, `/admin/login`, `/admin/...`). Console requests pass the transport guard first; health endpoints do not. |
| `ENERGYMK_MIYINVERTOR_BASE_URL` | no | `https://miyinvertor.com.ua` | Base URL of the miyinvertor publication host. The active client fetches operator pages under `/grafik/<page>`. Deployment configuration only; the repository supplies no credentials. Tests point it at a local fixture server. |
| `ENERGYMK_OFFICIAL_BASE_URL` | no | `https://off.energy.mk.ua` | Base URL of the official Mykolaiv JSON source. Absolute `http` or `https` URL without credentials, query, or fragment. There is no implicit source default outside this setting. |
| `ENERGYMK_POLL_INTERVAL` | no | `5m` | Source polling cadence. Positive Go duration. One logical round per cycle regardless of user count. |
| `ENERGYMK_EVAL_INTERVAL` | no | `1m` | Alert/summary evaluation cadence. Positive Go duration. |
| `ENERGYMK_FETCH_RECENCY` | no | `15m` | Maximum age of the last successful fetch before a source is stale. |
| `ENERGYMK_MAX_PUBLICATION_AGE` | no | `24h` | Maximum age of the miyinvertor operator-scoped first observation of an unchanged queue/day digest before data is stale. A page-level `Оновлено` timestamp is never used as a publication time. |
| `ENERGYMK_RESTORATION_WINDOW` | no | `15m` | Relevance window for restoration alerts. |
| `ENERGYMK_DELIVERY_RETENTION` | no | `4320h` (180 days) | Retention for user-linked delivery records. |
| `ENERGYMK_AGGREGATE_RETENTION` | no | `17520h` (~24 months) | Retention for anonymized aggregates. |
| `ENERGYMK_MIN_AGGREGATE_GROUP` | no | `5` | Smallest group size reported in analytics; minimum `2`. |
| `ENERGYMK_GLOBAL_SEND_PER_SEC` | no | `25` | Global Telegram send ceiling, `1`–`30` (Telegram's documented maximum). |
| `ENERGYMK_CHAT_SEND_PER_SEC` | no | `1` | Per-chat send ceiling, `1`–`30`, and never above the global limit. |
| `ENERGYMK_LOG_LEVEL` | no | `info` | `debug`, `info`, `warn`, or `error`. Output is JSON on stdout. |

Durations use Go syntax (`30s`, `5m`, `24h`). Integer bounds are enforced at
startup; out-of-range values are rejected rather than clamped.

## Schedule source

`ENERGYMK_SCHEDULE_SOURCE` selects one explicit, fail-closed source policy:
`official-miyinvertor`. It is a policy value, not a source identity. The
policy means:

- `mykolaiv/schedules`: primary `official`, fallback `miyinvertor`;
- `dnipro/schedules`: `miyinvertor` only, with no fallback.

The stored source identities are `official` for the new official JSON source
and `miyinvertor` for the existing publication host. `miyinvertor` keeps its
history and is not renamed to the composite policy value. There is no implicit
default: an unset, unknown, legacy `miyinvertor`-only, comma-separated, or
partially configured value fails startup with a typed error naming
`ENERGYMK_SCHEDULE_SOURCE`. Ranok is historical only; it is never queried,
configured as a fallback, or merged with an active source.

Both publication hosts are configured separately. `ENERGYMK_OFFICIAL_BASE_URL`
defaults to `https://off.energy.mk.ua` and has no implicit source default
outside configuration. `ENERGYMK_MIYINVERTOR_BASE_URL` keeps its existing
default `https://miyinvertor.com.ua` and environment override. Both values are
validated at startup as absolute `http`/`https` URLs without credentials,
query, or fragment; an invalid value fails startup naming that variable.

During a polling round only the primary is fetched. The fallback is consulted
once, and only after the primary ends in a confirmed fetch, validation, or
unusable-data outcome; a cancelled round never triggers fallback. Fallback
rows keep their own `miyinvertor` identity and freshness and are never merged
with official rows. Two primaries, an unknown source ID, a fallback for
Dnipro, or an enabled capability without a route is a typed configuration
conflict at startup. When no usable source exists for a queue, its data stays
unavailable/stale and no outage, change, cancellation, restoration, digest, or
all-clear message is produced.

The miyinvertor HTML parser covers `mykolaiv` (one `Миколаївобленерго` page)
and `dnipro` (independent `ДнЕМ (ДТЕК)` and `ЦЕК` pages). Supported payload
structure version is `miyinvertor-html-v1`; see
[`internal/source/README.md`](../internal/source/README.md) for the observed
HTML structure, validation precedence, date anchoring, suspension behavior, and
source-local watermark rules.

The miyinvertor parser rejects a whole operator payload when a required queue is missing or
duplicated, a present day block has an unrecognized marker, a time is reversed
or outside its anchored day, the structure changes, or emergency/no-outage
wording cannot be classified. An absent day block is `unknown` and does not
reject the payload; an unmapped queue identifier is recorded as a health mapping
gap and resolves to unknown. The recognized suspension statement makes the
whole operator scope unavailable with no intervals until the first usable
publication after recovery, which re-seeds the baseline without replaying the
suspended period.

Published no-outage support is deferred by explicit user approval (2026-11-23):
the service never emits `no_scheduled_outages` and never presents or alerts an
all-clear from a no-outage-like marker. Absence, an empty block, an unpublished
marker, a missing day, or an unestablished marker resolves to
`unknown`/`unpublished`; unclassifiable no-outage wording rejects the payload.
Supporting the deferred state requires a separate evidence-backed change with a
committed target-compatible fixture plus the publisher's published wording.

Batch baselines and watermarks are source-local
(`profile, source, region, operator, queue, date_label`). Ranok history is
retained read-only and never gates miyinvertor baselines. The admin console
shows the activated source and per-operator health at `/admin/sources`,
including a `suspended` reason.

## Telegram settings
The named-profile settings change is still being integrated and has not
completed its real-client verification. Do not assume that an existing
deployment has the menus below until its deployed version has been verified.

The bot registers exactly ten commands and routes no other command:

| Command | Registered description |
| --- | --- |
| `/start` | Почати або продовжити налаштування |
| `/now` | Поточний і наступний запланований інтервал |
| `/day` | Розклад на сьогодні |
| `/tomorrow` | Розклад на завтра |
| `/profiles` | Профілі: регіон, оператор і черга |
| `/config` | Спільні налаштування сповіщень |
| `/all` | Огляд усіх черг вашого регіону |
| `/dnd` | Спільні тихі години |
| `/silence` | Увімкнути або вимкнути профіль |
| `/help` | Довідка про бота й команди |

Schedule views use 🔴 for definite outages and 🟡 for possible outages. When a next interval is shown, it is the earliest upcoming interval, with a definite interval preferred only when start times tie. Green rows describe gaps in the published schedule; they do not confirm that electricity is available. Scheduled-end alerts report that a published interval ended, not that power was restored. The first-minute goal applies to a local send attempt for an observed end under healthy conditions; it is not a Telegram delivery guarantee. An end first reached during downtime or unavailable schedule coverage is not replayed after recovery.

`/profiles` is the only scope editor. It lists the fixed slots `Home`, `Work`,
and `Family` in that order, showing each configured profile's region, operator,
queue, and 🔔/🔕 silence state, and offers guided setup for a free slot. A scope
change edits only the selected slot; profile names are fixed, so there is no
user-defined or duplicate profile name.

Selecting a configured profile in `/profiles` opens `Профіль: <назва>` with its
scope and a `Сповіщення` on/off control. The settings text shows the committed
state `Сповіщення: 🔔 увімкнено` or `Сповіщення: 🔕 вимкнено`, and the control
button reads `Сповіщення: увімкнено` or `Сповіщення: вимкнено`. Pressing it
changes only that named profile and writes the same absolute state as the
per-profile `/silence` control, so the two surfaces show the same value after
either change and a repeated absolute change leaves the state unchanged. New
profiles start enabled. The control does not change quiet hours, alert-type
toggles, profile scope, sibling profiles, or which commands are registered and
shown; the screen directs quiet hours and alert types to
`/config`. If the save fails, the profile keeps its previous state and the bot
sends one `Не вдалося виконати зміну. Відкрийте /config або /profiles і спробуйте ще раз.` notice.
No immediate-refresh command is provided.

`/config` edits member-shared settings only, and every configured profile uses
a new value at its next evaluation: the warning lead in minutes (allowed
1–120), alert-category toggles, quiet hours, emergency bypass, and the data
deletion request. It never changes a profile's region, operator, queue, or
silence state. The typed forms remain available:
`/config попередження <хвилини>`,
`/config сповіщення увімк|вимк` or `/config сповіщення <тип> увімк|вимк`,
`/config тихі 23:00-07:00` or `/config тихі вимк`,
`/config екстрені увімк|вимк`, and `/config видалити`. The typed scope forms are
retired: `/config регіон`, `/config оператор`, and `/config черга` change
nothing and explain that region, operator, and queue are edited per profile in
`/profiles`. These forms do not require a new environment variable.

Deletion is the one member-level action on `/config`: the request stops
notifications for every profile immediately, and completion removes all named
profiles `Home`, `Work`, and `Family` together with their user-linked delivery
records. `/help` lists the fixed labels, describes the per-profile `/silence`
toggle and the shared `/config` settings, and states that deletion covers every
profile.

`/silence` opens the per-profile silence menu. Each profile is an indefinite
on/off switch: pressing its control changes only that profile's silence state,
asks for no duration, and leaves shared quiet hours unchanged. Any argument form
such as `/silence 2 год` is treated as an unknown command and changes nothing.
`/pause` is not registered or routed: `/pause` and any pause-duration form are
answered as an unknown command pointing to `/help`, and no timed or manual pause
entry point exists.

`/dnd` controls the member-shared quiet-hours window in Kyiv time. Without
arguments it reports the current window; `/dnd 23:00-07:00` sets it and
`/dnd вимк` clears it. Clearing quiet hours leaves profile silence untouched.

The privacy summary stays available through `/help`. If a menu has expired,
reopen the command that opened it (`/config`, `/profiles`, `/dnd`, or
`/silence`). The flow does not offer locality, address, or house lookup.

## Database driver decision (recorded 2026-11-17)

- **Driver:** `turso.tech/database/tursogo v0.8.3`, used through
  `database/sql` and explicit standard SQL. No ORM and no driver-specific API
  leaks into domain code.
- **Licence:** MIT.
- **CGO:** not required. The driver is pure Go (purego) and loads an embedded
  platform shared library at runtime.
- **Container base:** glibc, `debian:bookworm-slim`. Alpine/musl is not used;
  the driver ships separate glibc and musl artifacts and the supported path here
  is glibc.
- **Runtime cache:** the loader extracts the shared library into
  `TURSO_GO_CACHE_DIR` (falling back to the user cache directory, then the
  temporary directory). That location must be writable by the unprivileged
  runtime user; the image sets it to `/home/energymk/.cache/turso`.
- **Caveats:** the driver is upstream-labelled beta, so only standard SQL is
  relied on. Foreign-key enforcement is per-connection and off by default; the
  repository opens one connection (`SetMaxOpenConns(1)`) and applies
  `PRAGMA foreign_keys=ON`, WAL journaling, and a 5000 ms busy timeout.
- **Rejected alternative:** `github.com/tursodatabase/go-libsql` — its bundled
  LTO archive failed to link with the toolchain used for verification.

Empirical checks performed before the schema work: WAL mode, busy timeout,
partial unique index, triggers, and rollback all behaved as required. The
database is a local file; no Turso Cloud migration is designed or promised.

## Logging and failure semantics

- JSON `slog` output on stdout with stable attributes: `component`,
  `request_id` (HTTP requests), `job_id` (scheduler rounds), `error_class`.
- Single handling: an error is either returned or logged once at the
  terminating boundary (scheduler round, delivery worker, HTTP handler).
- Panic recovery at poller, evaluator, delivery-worker, and HTTP boundaries logs
  the panic once with a stack, marks the component degraded, and keeps the
  process alive where safe. Recovery never converts a failed operation into
  apparent success.
- `context.Canceled` during shutdown is expected and is not logged as an error.
- Secrets, Telegram message bodies, TOTP material, and recovery codes never
  appear in logs.

## HTTP listener and console access

One listener (`ENERGYMK_HTTP_ADDR`) serves everything. There is no second
console port: `ENERGYMK_ADMIN_BIND` is validated and logged but never bound.

Registration order in the mux is `/healthz`, `/readyz`, then the console at
`/`. The console subtree (`/`, `/admin/login`, `/admin/...`) is wrapped in the
transport guard, which answers `421 Misdirected Request` before any handler or
session is served:

- `proxy`: the peer must fall inside `ENERGYMK_TRUSTED_PROXY_CIDR` and send
  `X-Forwarded-Proto: https`. Startup fails when the CIDR list is empty or
  invalid, so an untrusted peer can never assert the scheme.
- `loopback`: the peer must be a loopback address; remote plaintext requests
  are rejected even if the port is published.

The canonical [local container deployment](local-deployment.md) publishes only
the TLS proxy at `127.0.0.1:8443`; the bot listener is not published. Its proxy
trust is restricted to the configured proxy peer `/32`.

## Readiness

`/readyz` reports `200` with `{"status":"ready"}` only when:

1. the database answers a ping,
2. the migration ledger still reports the number of migrations applied at
   startup,
3. no component is degraded.

Otherwise it returns `503` with `{"status":"not_ready","checks":{...}}` and logs
the check states once. `/healthz` stays `200` while the process runs.

## Database lease settings

The scheduler uses the `scheduler_leases` table. Lease names are `source_poll`
and `alert_eval`; the TTL defaults to the corresponding cadence and can be
overridden in code through the scheduler options. A live lease owned by another
instance makes the cycle skip without an error. Leases are released on graceful
shutdown; a crashed instance's lease expires and the restarted instance resumes
on the next cadence.

## Rollback and recovery constraints

Configuration does not authorize a live deployment, rebuild, restart, restore,
or message. The operator procedure and full constraints are in
[local container deployment](local-deployment.md#rollback-and-recovery-constraints);
any configuration change that recreates a container or touches the database
follows them:

- **Preserve the environment.** Keep the private environment file, token and
  keys, database mount, TLS material, proxy bind, and subscriptions in place.
  Never rotate, regenerate, or relocate them to make a restart or rollback
  succeed.
- **Back up stopped.** Take a backup only with every database opener stopped,
  as one protected timestamped snapshot of `energy.db` and its present
  sidecars, and verify it on a disposable copy before relying on it.
- **Pin images.** Record the full bot and proxy image IDs in use and confirm
  they match their Compose tags. Rollback retags and recreates those immutable
  IDs without building or pulling; mutable tags are not a rollback guarantee.
- **Proxy first.** Stop the proxy before the bot, and recreate the proxy only
  after the bot's `/readyz` returns 200.
- **Exclusive database access.** Stop and verify every database opener before
  credential or migration work; Compose status is not a lock.
- **No image-only rollback after migrations.** Migration 011 is forward-only.
  Once data has been migrated, an older image must not open that database.
  Rollback is restore-based, discards writes made since the snapshot, and
  requires its own approval.
- **Bounded recovery.** Preserve state, diagnose, and allow at most one
  diagnosed repeat when safe; do not auto-restart or auto-restore.
- **Explicit approval.** Rollout and restore each need separate explicit
  operator authorization naming the operation; uncertain write status is
  treated as written.

## Release checklist (private trial)

Approved defaults recorded for the current change. Every item is enforced by
configuration, profile defaults, or evaluator defaults; nothing in this list
promises a capability that is not implemented.

- [ ] Restoration alerts are enabled for new profiles, together with the
      pre-warning, start, change, cancellation, tomorrow-publication, and
      tomorrow-revision alerts.
- [ ] Quiet hours are unset (`NULL`) until the user configures a window; the
      profiles do not invent a default quiet period. Per-profile silence is a
      separate control, defaults to off, has no duration, and leaves quiet
      hours unchanged.
- [ ] The pre-outage warning lead is 15 minutes by default, shared by every
      profile of a member, and configurable between 1 and 120 minutes.
- [ ] The restoration relevance window is 15 minutes
      (`ENERGYMK_RESTORATION_WINDOW`, default `15m`); a restoration alert is
      generated only while the ended interval is inside that window.
- [ ] Alert semantics stay advisory: a restoration alert reports that the
      published interval ended. It never claims a verified restoration, and no
      alert is emitted from unpublished, unknown, or stale data.
- [ ] Data freshness is bounded by `ENERGYMK_FETCH_RECENCY` (`15m`) and
      `ENERGYMK_MAX_PUBLICATION_AGE` (`24h`).
- [ ] The console is reachable only through the configured transport, and the
      container publishes host loopback only.
- [ ] This release does **not** include a backup or restore drill, off-host
      backup automation, or any verified restore procedure.
- [ ] This release is **not** a public release: scope is the private two-region
      trial (Миколаївщина and Дніпропетровщина). Public distribution, additional
      regions, and public onboarding are not implied by this checklist.

## Deferred configuration

Backups/off-host storage and any restore drill, public release, additional
regions, and source credentials are out of scope for this change. No
environment variable implies those capabilities, and the release checklist does
not require them.
