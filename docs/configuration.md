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
| `ENERGYMK_LOG_LEVEL` | no | `info` | `trace`, `debug`, `info`, `warn`, or `error`; trimmed and lower-cased, with absent or empty meaning `info`. Read once at startup, so a change needs a restart; any other value fails startup naming this variable without echoing the value. This is the only verbosity control; see [logging streams and profiles](#logging-streams-and-profiles) and [source-evidence diagnostics](#source-evidence-diagnostics). |
| `ENERGYMK_LOG_FORMAT` | no | `json` | `json` or `text`; trimmed and lower-cased, with absent or empty meaning `json`. Encoding only: it never changes which records are written. Invalid values fail startup before storage or dependencies are opened, with one fixed bootstrap event naming this variable and never the value. |

Durations use Go syntax (`30s`, `5m`, `24h`). Integer bounds are enforced at
startup; out-of-range values are rejected rather than clamped.

## Logging streams and profiles

Both commands read `ENERGYMK_LOG_LEVEL` and `ENERGYMK_LOG_FORMAT` once at entry,
before any storage or dependency call. `trace` adds only bounded orchestration
steps and is not a supported operating profile. Choose one of:

| Profile | Settings | Use |
| --- | --- | --- |
| Production | `ENERGYMK_LOG_LEVEL=info`, `ENERGYMK_LOG_FORMAT=json` (defaults) | The deployed service; routine work stays quiet. |
| Private trial | `ENERGYMK_LOG_LEVEL=debug`, `ENERGYMK_LOG_FORMAT=json` | Temporary diagnostic trial under its own authorization. |
| Local development | `ENERGYMK_LOG_LEVEL=debug`, `ENERGYMK_LOG_FORMAT=text` | Readable local runs. |

Streams are fixed per command:

- `bot`: diagnostic records on standard output; the pre-logger bootstrap event
  (configuration or logger-construction failure) on standard error. Help text,
  prompts, and exit codes are unchanged and are not log records.
- `adminctl`: diagnostics on standard error. Standard output is reserved for
  command results, such as the rendered `preview` parts; `preview -send`
  performs no database write and never retries a part. Help, prompts, fixed
  failure messages, and safe part counts are separate from log records.

A configuration load or logger construction failure writes exactly one
fixed-schema JSON `startup failed` event with the common timestamp, `ERROR`
severity, `component`, bounded `stage`, `error_class`, and an optional bounded
setting name. It never contains the raw error, a secret, or the supplied value,
and it does not change the returned error or non-zero exit.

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
structure version is `miyinvertor-html-v3`; see
[`internal/source/README.md`](../internal/source/README.md) for the observed
HTML structure, validation precedence, date anchoring, suspension behavior, and
source-local watermark rules. ДнЕМ identity is accepted only when the complete
document, the page `<title>`, and the heading all identify ДнЕМ; wording in
comments, scripts, styles, or templates supplies no identity evidence. Hidden
content is excluded only from ДнЕМ advisory classification: a callout block or
emergency wording inside an element hidden by `hidden`, `aria-hidden="true"`,
`display:none`, `visibility:hidden`, or a `hidden` class (including on an
ancestor) is not advisory evidence, and hidden filtering does not apply to page
identity or queue extraction. The dynamic ДнЕМ queue catalogue keeps exactly
the published `data-q` identifiers (unique, nonempty, at most 256 entries and
32 bytes each, matching `digits.digits`) with no positional remapping; a
malformed, duplicate, unsupported, or out-of-bounds identifier rejects the
whole publication as incompatible. ДнЕМ advisory text is recognized only as a whole
approved sentence inside a visible `note bad` block or a whole paragraph (the observed compound
`note bad` block also mentions `Аварійні відключення`); such a block marks the
operator's schedule applicability unknown while the published intervals are
retained. A visible `note wait` block carrying the whole sentence `Аварійні
відключення скасовано о HH:MM` with a valid 24-hour clock is recognized as an
emergency cancellation: it sets `EmergencyCancelled` without changing
applicability, suspension, or `unavailable_reason`, and the published intervals
normalize normally. A hidden note block is ignored. An unapproved note block, a
negated/embedded/malformed cancellation, a cancellation conflicting with an
applicability warning or suspension, or other negated/embedded wording rejects
the payload. Not every validation step decodes entities before classifying the
text, so an entity-encoded variant is not guaranteed to be recognized.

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

### Privileged local notification inspection

Notification inspection is a local Go library seam, not a support page, HTTP
endpoint, UI, or command. An operator must already have host permission to open
the database file (and access its directory/WAL files as required by the driver).
Application support roles grant no filesystem access. Do not broaden file
permissions or run the application as root to make inspection work.
OS-privileged reads are **not application-support audited**.

Use `store.OpenNotificationInspection(ctx, explicitPath)` from trusted local
code within this module. It requires an existing regular database file, rejects
connection options in the filename, reads no environment defaults, and runs no
migrations. It uses a dedicated connection whose `query_only` setting is
verified at open and before and after each page. Failure to establish or retain
read-only state fails the query; there is no writable fallback. The returned
handle exposes only bounded notification pages and `Close`, not SQL execution.

For example, the body of a trusted local Go retrieval function can read one
page of each kind (using `context`, `errors`, `time`, and
`energy-mk/internal/store`; the function has a named `err error` result):

```go
inspection, err := store.OpenNotificationInspection(ctx, "/data/energy.db")
if err != nil {
    return err
}
defer func() { err = errors.Join(err, inspection.Close()) }()

filter := store.NotificationFilter{
    From: time.Date(2026, 12, 10, 0, 0, 0, 0, time.UTC),
    Until: time.Date(2026, 12, 11, 0, 0, 0, 0, time.UTC),
    Source: "official", Region: "mykolaiv",
    Operator: "mykolaivoblenergo", Queue: "6.1",
    Limit: 50,
}
lifecycle, err := inspection.LifecyclePage(ctx, filter, nil)
if err != nil {
    return err
}
attempts, err := inspection.AttemptPage(ctx, filter, nil)
if err != nil {
    return err
}
suppression, err := inspection.SuppressionPage(ctx, filter, nil)
if err != nil {
    return err
}
// Consume lifecycle.Rows, attempts.Rows, and suppression.Rows locally.
// For one further lifecycle page, retain the opaque in-process cursor:
if lifecycle.Next != nil && len(lifecycle.Rows) != 0 {
    nextLifecycle, err := inspection.LifecyclePage(ctx, filter, lifecycle.Next)
    if err != nil {
        return err
    }
    // Consume nextLifecycle.Rows locally; retain its cursor only if needed.
}
```

Replace the example path and immutable source/region/operator/queue scope with
the exact database and scope being investigated; these are not inferred from a
user's current profile. Both endpoints of the half-open UTC time range are
mandatory, and every page requires a limit of 1–100. Scope filters are optional;
set them for a targeted investigation. Lifecycle time filtering uses the plan
time (legacy creation time only for positioning), attempts use attempt start,
and suppressions use decision time.

Keep cursors local and separate for lifecycle, attempts, and suppressions, with
the same time/scope filter. A page may be empty; stop at an empty page or a nil
cursor rather than requesting with nil again (nil starts from the beginning).
There is no unbounded attempt expansion or whole-history export operation.
Rows contain the approved diagnostic projection and opaque delivery correlation,
not user/chat/profile IDs, payloads, raw errors, deduplication keys, or suppression
ownership/uniqueness fields. Legacy version-0 facts remain explicitly unavailable,
not reconstructed from message text or present-day settings. The caller owns
resource cleanup and its normal privacy-safe logging boundary; do not dump raw
database rows, connection details, or errors containing local paths to support
logs.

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

### Operational records

Operational records report a failure or an externally meaningful state change
that an operator must see at the default `info` configuration. They are written
only through the helpers in `internal/logging` (`Emit`, `EmitContext`,
`EmitChange`, `EmitChangeContext`), which enforce the fixed message set and
attribute allowlist below. A call site cannot invent a message, attribute,
component, stage, operation, reason, class, state, or kind: an unknown message
or a level other than `info`, `warn`, or `error` writes nothing, and a key or
value outside the allowlist is dropped. A nil logger writes nothing, and a
duplicated key keeps its first value.

`ENERGYMK_LOG_LEVEL` remains the only verbosity control; there is no separate
operational, diagnostic, or redaction setting, and no log storage is added.
Operational records are independent of the `debug`-only source diagnostics
described below: at `debug` both surfaces are written, and an operational
record is never duplicated by the diagnostics.

#### Change versus no-op

An operational record is written only for a failure owned by a boundary or for
an externally meaningful change: a changed durable schedule revision after a
successful commit, a committed source activation or switch, a committed health
transition or recovery, a terminal delivery lifecycle outcome, or a recovered
panic. Each is reported once, at the boundary that owns it.

A normal no-op writes nothing: an unchanged successful poll or refetch, an
unchanged health refresh or repeated read of the same state, a successful
request or send, same-target activation, routine successful database or
filesystem work, an ordinary login denial, expiry, revocation, or CSRF
rejection, a deliberate quiet or eligibility skip already recorded as a
non-error state, expected lease or refresh contention, an ordinary empty poll,
and cancellation caused by shutdown. `EmitChange` encodes the rule directly:
it writes only for a durable change and never for a no-op.

#### Severity

The level is fixed by the event; a failure is never downgraded to `info`, and a
successful request or successful fallback is never relabeled as an error.

| Level | Events |
| --- | --- |
| `error` | Terminal delivery `failed`, `blocked`, or `uncertain`; restart uncertainty; failed source-switch attempt; scheduler round failure or lease acquire failure; failing service boundary; recovered panic; internal storage or authentication fault; retention purge failure. |
| `warn` | Retryable outbound attempt failure; operator parse, validation, provenance, or commit failure; health failure or suspension; malformed stored retention override; secondary cleanup failure; scheduler lease release failure; pipeline component stop during shutdown. |
| `info` | Committed schedule content change; committed source switch; health recovery; committed retry scheduling; terminal delivery cancellation or skip; frozen successors cancelled. |

#### Fixed messages

Only these messages are emitted by the operational contract. The quoted string
is the exact JSON `msg` value.

| Message | Level | Meaning |
| --- | --- | --- |
| `outbound request failed` | `warn` retryable, `error` terminal | One failed outbound HTTP or Telegram Bot API exchange attempt at the owning boundary. |
| `source operator failed` | `warn` | One operator-scoped parse, provenance, normalization, validation, or commit failure after a shared request succeeded. |
| `schedule content changed` | `info` | The committed durable snapshot content differs from the prior revision. |
| `source health changed` | `warn` | A committed source health failure or suspension transition. |
| `source health recovered` | `info` | A committed source health recovery to a usable state. |
| `source switch committed` | `info` | A committed dynamic primary or fallback switch. |
| `source switch failed` | `error` | A failed source switch attempt or an unavailable commit outcome. |
| `delivery retry scheduled` | `info` | The outbox requeue transaction committed a retry. |
| `delivery terminal failure` | `error` | The outbox committed a terminal `failed`, `blocked`, or `uncertain` outcome. |
| `delivery attempt uncertain after restart` | `error` | Restart recovery left an interrupted attempt uncertain. |
| `delivery terminal cancellation` | `info` | A terminal delivery cancellation or suppression committed. |
| `delivery terminal skip` | `info` | A terminal delivery skip committed. |
| `frozen successors cancelled` | `info` | A committed terminal transition cancelled frozen part successors. |
| `cleanup failed` | `warn` | A secondary cleanup failure independent of the primary outcome. |
| `internal storage failure` | `error` | A session, audit, or storage fault distinct from ordinary denial or not-found. |
| `internal authentication failure` | `error` | An authentication fault distinct from denial, expiry, or revocation. |
| `retention override malformed` | `warn` | A stored retention override could not be parsed; the default policy stays in force. |
| `retention purge failed` | `error` | The retention purge job failed. |
| `panic recovered` | `error` | One recovered panic at its owning boundary. |
| `scheduler round failed` | `error` | One scheduled round failed. |
| `scheduler lease failed` | `error` acquire, `warn` release | A scheduler lease acquire or release failed. |
| `service failed` | `error` | A failing service runtime boundary such as the HTTP server or a stopped pipeline component. |

#### Attribute allowlist

Records use only these keys. Unlisted keys are dropped even when a caller
constructs an internal field directly, so a future forwarder cannot widen the
surface.

| Attribute | Value rule |
| --- | --- |
| `component` | Closed set: the runtime boundary that wrote the record, for example `bot`, `scheduler`, `telegram`, `source`, `pipeline`, `admin`, `auth`, `privacy`, `storage`, `http`, `poller`, `evaluator`, `delivery`, `job`, `render`, `config`, `logging`. |
| `stage` | Closed set: the failed stage, for example `build`, `transport`, `status`, `body`, `read`, `decode`, `parse`, `validate`, `provenance`, `normalize`, `commit`, `persist`, `health`, `activate`, `switch`, `send`, `reply`, `callback`, `edit`, `menu`, `poll`, `confirm`, `delete`, `cleanup`, `render`, `session`, `audit`, `retention`, `purge`, `migrate`, `open`, `query`, `transaction`, `shutdown`, `startup`, `config`, `load`, `lease`, `ledger`. |
| `operation` | Closed set: the operation that failed, for example `fetch`, `send`, `parse`, `commit`, `activate`, `switch`, `select`, `delete`, `cleanup`, `retention`, `render`, `session`, `audit`, `query`, `transaction`, `close`, `shutdown`, `startup`, `config`, `classify`, `confirm`. |
| `reason` | Closed set: a bounded decision or cause such as `retryable`, `terminal`, `retry_budget_exhausted`, `claim_lost`, `restart`, `malformed_override`, `storage_fault`, `source_switch`, `quiet_hours`, `suppressed`, `canceled`. |
| `error_class` | Closed set: the bounded class from `apperr` or the shared diagnostics vocabulary, for example `canceled`, `validation`, `not_found`, `source_unavailable`, `payload_incompatible`, `unauthorized`, `rate_limited`, `recipient_blocked`, `lease_lost`, `internal`, `timeout`, `read_write`, `invalid_response`, `telegram_api`, `ambiguous`, `crash_in_flight`. |
| `source`, `region`, `operator`, `role`, `action` | Bounded lowercase token of 1–48 characters from `[a-z0-9_.-]` with at least one letter, such as `miyinvertor`, `mykolaiv`, `dnem`, `primary`, `support_lookup`. |
| `previous_source` | Bounded lowercase token: the previously selected source when a committed switch changed it. |
| `method` | Observed HTTP or Bot API method, case preserved and shape-validated, such as `GET`, `sendMessage`, `getUpdates`. |
| `status` | Observed numeric HTTP or Bot API status code; omitted when no response was received. |
| `duration_ms` | Elapsed attempt duration as bounded whole milliseconds. |
| `connection_reused` | Boolean; written only when the transport actually observed reuse, otherwise omitted. |
| `io_operation` | Closed set: `read`, `write`, `other`, or `unknown`, when known for a transport failure. |
| `io_reason` | Closed set: `reset`, `pipe`, `eof`, `unexpected_eof`, or `other`. |
| `attempt` | Positive numeric delivery attempt number from the existing attempt ledger. |
| `delivery_id` | Exactly 32 lowercase hexadecimal characters: the opaque random `deliveries.id`. |
| `epoch` | Committed source activation epoch. |
| `panic_class` | Closed set: `runtime`, `error`, `string`, or `other`. |
| `stack` | Frame-only stack: `function (file:line)` lines only. |
| `delivery_state` | Closed set: `pending`, `sent`, `failed`, `blocked`, `uncertain`, `cancelled`, `canceled`, `skipped`, `expired`, `retry_scheduled`. |
| `kind` | Closed set: the delivery intent kind, such as `prewarning`, `late_warning`, `start`, `change`, `digest`, `cancellation`, `restoration`, `tomorrow_publication`, `tomorrow_revision`, `quiet_prewindow`, `quiet_postwindow`, `resume_summary`, `emergency_warning`, `announcement`. |

The complete closed value sets, including every allowed `component`, `stage`,
`operation`, `reason`, `error_class`, `delivery_state`, and `kind`, are defined
in `internal/logging/operational.go`. A value outside its set is dropped rather
than logged.

#### Correlation and forbidden identity

Delivery correlation uses only the existing opaque random `delivery_id` and its
numeric `attempt`. Together they identify a delivery attempt without carrying
any recipient-derived value; the identifier is 16 random bytes encoded as 32
lowercase hexadecimal characters and is independent of user, profile, member,
chat, and group identity. When a boundary does not have both values it omits
correlation instead of substituting anything else.

Raw intent, dedup, profile, member, user, chat, and group keys and values are
not allowlisted. A value placed under an allowlisted key is still validated:
token-shaped attributes are lowercased and length-bounded, must contain a
letter, and reject the 32- or 64-character hexadecimal shape of an opaque
identifier, so a profile identifier or a dedup/intent key is dropped even when
smuggled into `source`, `operator`, `role`, or `action`.

#### Forwarding and scrubbing

A forwarder rebuilds a new record from validated allowlisted values; it never
copies an attribute map or stringifies an error. The outbox owns its retry,
terminal, cancellation, skip, and restart-uncertainty records and the Bot API
exchange owns the attempt-failure record; forwarding one of those through the
serving pipeline produces exactly one validated copy and no duplicate. The
whole forwarded output contains no raw identity value.

#### Panic records

Panic recovery at the poller, evaluator, delivery-worker, and HTTP boundaries
still writes the panic once, marks the component degraded, returns the existing
generic response where applicable, and keeps the process alive where safe.
The record carries `panic_class`, reduced from the recovered value's kind and
never its text, and a frame-only `stack` containing function and `file:line`
frames (at most 24 frames, 256 characters per frame, 16 KiB total). Panic
text, error text, argument values, register words, goroutine dumps, and other
runtime state never appear. Degradation stays sticky for the process lifetime
with a bounded `panic:<class>` reason; there is no automatic clearing and no
degraded-to-healthy record.

#### Pre-logger bootstrap event

Configuration load and logger construction fail before any process logger
exists. Each such failure writes one fixed-schema JSON event to the supplied
writer (default standard error) carrying only a bounded `stage`, a bounded
`error_class`, and an optional bounded field name. The event never contains the
raw returned error, a secret value, or formatted arguments, and it does not
change the returned error, the non-zero exit, or the startup outcome. A
successful startup writes no bootstrap event.

### Coverage to test map

Each row of the proposal acceptance matrix maps to focused tests. A row marked
pending verification has no test yet for the named event; it is not claimed as
covered.

| Proposal matrix row | Focused test file and scenario | Status |
| --- | --- | --- |
| Runtime, startup, configuration | `cmd/bot/bootstrap_test.go`: `TestRunConfigFailureEmitsOneBootstrapEvent`, `TestBootstrapEmitterWritesFixedSchemaWithoutRawError`, `TestBootstrapEmitterBoundsUntrustedValues`, `TestRunCleanShutdownEmitsNoBootstrapEvent`; `cmd/bot/app_test.go`: `TestRunLogsHTTPServeFailureBounded`, `TestRuntimeLifecycleHelpersLogBoundedRecords`; `internal/logging/logging_test.go`: `TestRecoverLogsOnceAndMarksComponentDegraded`, `TestRecoverRedactsPanicValue`, `TestMiddlewareRecoversPanicWithSingleLogAndServerError`, `TestMiddlewareRedactsPanicValue`, `TestHealthDegradeIsStickyAndSorted`. | Covered. |
| Database and storage | `internal/store/open_logging_test.go`: `TestOpenAndMigrateSuccessEmitNoOperationalRecord`, `TestOpenPingFailureEmitsOneBoundedRecord`, `TestOpenCanceledContextEmitsOneClassifiedRecord`, `TestMigrateClosedDatabaseEmitsOneLedgerRecord`, `TestOpenMigrationFailureEmitsOneRecordAndCloses`, `TestOpenEmptyPathEmitsOneRecord`; `internal/app/storage_logging_test.go`: `TestDispatchAnnouncementsSuccessEmitsNoStorageFault`, `TestDispatchAnnouncementsStorageFailureEmitsOneBoundedRecord`, `TestNewStorageFailureEmitsOneBoundedRecordAndCloses`; `internal/scheduler/scheduler_logging_test.go`: `TestSchedulerLeaseAcquireFailureLogsOneStorageError`. | Covered. |
| Scheduler and jobs | `internal/scheduler/scheduler_logging_test.go`: `TestSchedulerSuccessfulRoundIsQuiet`, `TestSchedulerRoundFailureLogsOneBoundedError`, `TestSchedulerRefreshContentionIsNotAnError`, `TestSchedulerLeaseContentionIsNotAnError`, `TestSchedulerLeaseAcquireFailureLogsOneStorageError`, `TestSchedulerLeaseReleaseFailureLogsOneWarning`; retention/settings job faults: `internal/app/jobs_retention_logging_test.go`. | Covered. |
| Provider requests and responses | `internal/source/miyinvertor/operational_test.go`, `internal/source/offenergy/operational_test.go`, and `internal/source/ranok/operational_test.go`: `TestAttemptBuildFailureRecordsOnce`, `TestAttemptTransportFailureOmitsStatusAndClassifiesIO`, `TestAttemptStatusFailureRecordsObservedStatus`, `TestAttemptBodyReadFailureRecordsMidBodyError`, plus `TestFetchDecodeFailureRecordsDecodeStage` (ranok) and `TestConcurrentTransportAttemptsKeepDistinctIOAndReuse` (offenergy); `internal/source/operational_logging_test.go`: `TestTransportFailureClassificationIsBounded`, `TestEmitOutboundFailureRecordsObservedReuseAndDuration`. | Covered. |
| Provider parse, persistence, health | `internal/source/operational_logging_test.go`: `TestSharedRequestFailureIsRecordedOnceWithoutPerOperatorFanout`, `TestOperatorParseFailureIsRecordedOnceAfterSharedSuccess`, `TestPerOperatorRequestFailureIsNotRepeated`; `internal/app/miyinvertor_poll_test.go`: `TestMiyinvertorPollSharedRequestFailureLogsOneRequestRecord`, `TestMiyinvertorPollBadOperatorLogsOneOperatorRecord`, `TestMiyinvertorPollCommitFailureLogsOneStorageRecord`, `TestMiyinvertorPollHealthSaveFailureLogsOneStorageRecord`; `internal/app/round_commit_test.go`: `TestRoundCommitReportsContentChange`, `TestRoundCommitContentChangeEmitsOneInfoAfterCommit`; `internal/app/health_transition_diagnostics_test.go`: `TestHealthTransitionEmitsOneRecordPerCommittedChange`, `TestHealthRepeatsAndUnchangedRefreshStayQuiet`. | Covered. |
| Source activation and switching | `internal/app/selection_diagnostics_test.go`: `TestPollSelectionCommittedSwitchEmitsOneInfoRecord`, `TestActivationFailureEmitsOneBoundedError`, `TestSameTargetActivationIsQuiet`; `internal/app/source_diagnostics_wiring_test.go`: `TestDebugLogLevelEmitsDiagnosticsAndOperationalRecords`; `internal/app/source_diagnostics_test.go`: `TestDebugLoggerKeepsDiagnosticAndOperationalRecordsDistinct`. | Covered. |
| Telegram methods and handling | `internal/telegram/api_operational_logging_test.go`: `TestAPIExchangeFailureRecordedOnce`, `TestAPITransportFailureRecordedOnce`, `TestAPISuccessIsQuiet`, `TestAPIEmptyPollIsQuiet`; `internal/telegram/poller_failure_test.go`: `TestPollerGetUpdatesFailureOwnedOnce`; `internal/telegram/menu_logging_test.go`: `TestMenuTerminalCallbackFailureLogContract`, `TestMenuReturnedFailureLoggingIsPollerOwned`, `TestMenuLocalEditFailureLoggingThroughPoller`. | Covered. |
| Delivery and outbox | `internal/delivery/operational_logging_test.go`: `TestRetryScheduledRecordCarriesOnlyOpaqueCorrelation`, `TestTerminalRecordCarriesOnlyOpaqueCorrelation`, `TestRestartUncertainRecordIsEmittedOnceAfterCommit`, `TestSuppressedIntentProducesNoAttemptOrFailureRecord`; `internal/delivery/outbox_test.go`: `TestTerminalFailureLoggedOnceWithoutBodyOrToken`; `internal/app/delivery_forwarding_redaction_test.go`: `TestDeliveryForwardingKeepsSuccessfulFanoutSilent`, `TestDeliveryForwardingForwardsEachOwnedTransitionOnce`, `TestDeliveryForwardingRedactsWholeOutput`, `TestDeliveryForwardingRedactsConcurrentAttempts`; `internal/app/delivery_isolation_test.go`, internal/app/delivery_supersession_diagnostics_test.go`. | Covered. |
| Admin, auth, audit, render | `internal/auth/faults_test.go`: `TestValidateSessionStorageFaultLogsOnce`, `TestLogoutAuditFaultLogsOnce`, `TestOrdinarySessionOutcomesStayQuiet`; `internal/admin/console_test.go`: `TestAdminInternalFaultsLogOneBoundedRecord`, `TestOrdinaryAdminOutcomesLogNothing`; `internal/admin/render_fault_test.go`: `TestRenderFaultLogsOnceAndKeepsGenericResponse`, `TestRenderMissingPageLogsOnceAndKeepsGenericResponse`. | Covered. |
| Retention and cleanup | `internal/app/jobs_retention_logging_test.go`: `TestRetentionPolicyMalformedOverrideLogsOneWarning`, `TestRetentionPolicyValidAndMissingOverridesStayQuiet`, `TestRetentionPolicySQLFailureStaysQuiet`, `TestPurgeRetentionFailureLogsOnce`, `TestPurgeRetentionSuccessStaysQuiet`; `internal/privacy/deletion_cleanup_logging_test.go`: `TestCompleteDeletionLogsCleanupFailuresIndependently`, `TestCompleteDeletionCleanupSuccessLogsNothing`; `internal/telegram/menu_open_test.go`: `TestMenuOpenSendAndCleanupFailuresRecordIndependently`. | Covered. |

## Source-evidence diagnostics

The service writes structured source-diagnostic records only at `debug`. They
are observational: enabling them, suppressing them, or a failing log handler
never changes polling, fallback, selection, freshness, evaluation, delivery, or
persisted health, and never fails a round. At the default `info` level none of
these records is written, while existing `info`, `warn`, and `error` events,
including `schedule source activated`, keep their current behavior.

`ENERGYMK_LOG_LEVEL` is the only verbosity control; there is no separate
diagnostic flag, alias, or environment variable. The level is read once at
startup, so a change takes effect only after the process restarts. The value is
trimmed and lower-cased; absent or empty means `info`, and any value other than
`debug`, `info`, `warn`, or `error` fails startup with a typed error naming
`ENERGYMK_LOG_LEVEL`.

Emission is transition-based: a scope is reported the first time it is observed
after startup and then only when its recorded state changes.

| Message | Scope and attributes |
| --- | --- |
| `schedule poll round completed` | One per round: `started_at`, `duration_ms`, and per-region/role counts `accepted`, `failed`, `suspended`, `unusable`. |
| `schedule operator outcome changed` | One per operator only when its outcome, `error_class`, or `role` differs from the last recorded outcome: `source`, `region`, `operator`, `role`, `outcome`, `error_class`. |
| `schedule source selection changed` | One per region whose committed effective source changed: `region`, `previous_source`, `source`, `role`, and a bounded `reason` (`startup_primary_activation`, `primary_selected`, `fallback_after_primary_failure`, `fallback_after_primary_unusable`), with `error_class` only for a same-round classified primary failure. |
| `schedule freshness changed` | One per source/region/operator/queue/date-label scope whose usable state changed: `usable`, `first_observation`, a bounded `reason` (`fetch_recency`, `no_success`, `incompatible`, `observation_age`, `unavailable_timestamp`), the relevant limits, and known times and ages. |
| `schedule emergency evidence changed` | One per official/region/operator when the observed tuple changes: `observed_emergency_state` with a bounded reason (`active`, `clear`, `gav_invalid`, `sgav_invalid`, `gav_stale`, `sgav_stale`, `unresolved`), `gav_state` and `sgav_state` with per-catalogue reasons (`fresh_valid`, `invalid`, `stale`), the limits and times used, and `retained_emergency_state` only when the same durable write returns it with `retained_state_known=true`. |

Selection attribution comes only from the per-region transitions committed by
`ActivateRegions`; an independent read never reconstructs the previous or
current source. When activation returns an error, the commit outcome is not
attributable: no source-change record is written, and at most one class-only
`selection_commit_unavailable` record is written when the error is classified,
carrying `error_class` only and no source, region, epoch, or role fields. A
cancelled context writes nothing.

The freshness transition cache is in-process only and is never persisted. It is
keyed by source, region, operator, queue, and date label and is bounded to the
evaluated Kyiv calendar date ±1 day (yesterday through tomorrow): labels outside
that window are neither retained nor reported, so historical reads stay quiet.
The map is hard-capped at 4096 entries; before each insert the observer drops
out-of-window labels and then the least-recently-seen entries. A dropped scope
is forgotten, so its next observation is an explicit `first_observation=true`
record with no claimed previous state, never a fabricated usable/stale
transition. A restart clears the cache and each live scope is reported once
again. No user, chat, or profile key is stored.

An unknown timestamp is omitted and a `<key>_known=false` companion is written
instead, for example `last_success_known=false` with no `last_success_at`, or
`retained_state_known=false` with no `retained_emergency_state`; a zero or
fabricated time is never emitted. Records use only allowlisted scalars: source,
region, operator, queue, date label, role, state or outcome, bounded reason code,
error class (from `apperr.Class`), counts, epoch, timestamps, ages, and limits.
They never contain payloads, page bodies, message text, credentials, connection
strings, user, chat, or profile identifiers, raw error strings, or raw catalogue
problem text.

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
the TLS proxy, on the configured private-LAN address (`192.168.122.119:8443` in
the tracked Compose file); its loopback mapping is commented out, and the bot
listener is not published. Proxy trust is restricted to the configured proxy
peer `/32`.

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
      container publishes only the TLS proxy on the configured private-LAN bind.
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
