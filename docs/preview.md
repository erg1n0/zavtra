# `adminctl preview` — operator schedule-message preview

`adminctl preview` renders the exact schedule message the bot would produce
for one region/operator/queue scope — the same renderers, the same trust
gates, the same freshness thresholds — from the production database, and can
optionally deliver the result as clearly labelled test messages.

The command never mutates the database, never creates intents, outbox rows,
attempts, or profiles, and never starts the bot or HTTP server. It is a local
operator tool: the bot exposes no command or callback route for the preview or
for test messages.

## Configuration file

The preview reads its parameters from a JSON file passed with `-config`. The
file carries only non-secret values:

```json
{
  "db_path": "/opt/deploy/energy-mk/energy.db",
  "region": "dnipro",
  "operator": "dnem",
  "queue": "4.1",
  "message": "day",
  "chat_id": 123456789
}
```

- `db_path` — path to the SQLite database. A relative path resolves against
  the config file's own directory.
- `region`, `operator`, `queue` — the schedule scope to preview; all three are
  required and must name an existing scope.
- `message` — one of `now`, `day`, `tomorrow`, `digest`,
  `tomorrow_publication`.
- `chat_id` — the Telegram chat that receives the test messages. Required
  only with `-send`; a print-only preview may omit it.

Validation is strict and happens before any database read or network call:

- unknown fields, missing fields, a malformed value, or trailing data are
  rejected;
- any field whose name contains `token` is rejected — the Bot API token comes
  only from the `ENERGYMK_TELEGRAM_BOT_TOKEN` environment variable, never from
  the file or argv;
- an unknown `message` kind is rejected;
- with `-send`, a missing or zero `chat_id` is rejected.

## Read-only database access

The preview opens the database strictly read-only (`store.OpenReadOnly`): no
migration runs, the journal mode is left untouched, and the single dedicated
connection is put into `query_only` mode and the setting is verified by
reading it back before and after the read phase. If the engine cannot prove
the connection is read-only, the preview exits non-zero instead of falling
back to a read-write connection.

Run the preview against a verified copy of the production database when you
want zero footprint on the live files; against the live database the only
non-`SELECT` statement the CLI ever issues is the connection-scoped
`PRAGMA query_only=1`.

## Freshness thresholds

Staleness is decided exactly as the deployment configures it, through the
same environment variables the bot uses:

- `ENERGYMK_FETCH_RECENCY` — how long a source's last successful fetch stays
  current (default `15m`);
- `ENERGYMK_MAX_PUBLICATION_AGE` — how long a published schedule stays usable
  (default `24h`).

Unset variables keep the bot's defaults; a malformed or non-positive value is
a validation error, never a silent fallback.

## Rendering and sending

Without `-send`, the rendered parts are printed to stdout in order, separated
by `--- part k/N ---` framing lines. The framing is not part of any message
text. No token is required for a print-only preview and no network call is
made.

Schedule colors describe the published schedule only; they do not measure physical power supply.

With `-send`, every part is delivered through the Bot API with the visible
label `🧪 ТЕСТОВЕ ПОВІДОМЛЕННЯ (не сповіщення)` as its first line. The label's
size is reserved before any part is split, so every labelled part stays within
the 4096 UTF-16 unit message bound; a part that cannot carry the label fails
the whole run closed before anything is sent. Parts are sent in order with
exactly one attempt per part and no retry. The run stops at the first part the
API rejects or whose outcome is ambiguous (for example a transport failure),
sends no later part, and reports the sent prefix, the failed or uncertain
part, and the unsent tail. Nothing is ever truncated, omitted, or compacted.

```bash
adminctl preview -config preview-day.json
adminctl preview -config preview-day.json -send
```

`-send` requires `ENERGYMK_TELEGRAM_BOT_TOKEN` in the environment; without it
the command exits before any read or network call. `ENERGYMK_TELEGRAM_API_BASE_URL`
may redirect the Bot API endpoint (used by tests with a fake server); unset it
for production sends.

Exit codes: `0` success, `2` configuration or usage error, `1` a failed read,
render, or send.
