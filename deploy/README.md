# Deploy operator scripts

## Bot image update (no migration)

`deploy/update-bot.sh` is the one-command entry point for a bot image update when
no database migration is involved. Run it as the deployment user from any
directory:

```sh
deploy/update-bot.sh          # asks one [y/N] before any mutation
deploy/update-bot.sh --yes    # non-interactive; same checks
```

It resolves the repository itself, runs Compose from `deploy/`, and uses the
documented rootless Podman deployment. No separate install step is needed: the
script compiles the trusted helper in `deploy/tools/migration-manifest` with the
local Go toolchain into a private temporary directory on every run. It never
opens the database, creates a backup, pulls an image, or rolls back
automatically.

### What it does

1. **Preflight (read-only):** required commands, a compatible local Go
   toolchain, and the trusted migration helper compiled before any mutation;
   rootless Podman and the `podman compose` provider;
   `/opt/deploy/energy-mk/.env` presence/mode and non-empty required keys
   (values are never printed), `official-miyinvertor` policy, repository
   Compose with no override files or `COMPOSE_FILE`, exactly one running bot
   and proxy, bot health and `/readyz` (`status: ready`, `migrations: ok`),
   effective compose secret values equal to the running container's (compared
   without printing), and a certificate-verified HTTPS `/healthz` and `/readyz`
   probe of the existing endpoint with the configured CA.
2. **Compose contract:** resolves the bot service in memory and verifies the
   image reference, `env_file`, `ENERGYMK_DB_PATH`, and the single read-write
   data mount against the actual running container. It also verifies the proxy
   image and that the baked `nginx.conf` matches `deploy/nginx.conf`. Resolved
   configuration is never printed. Immediately before recreation it re-resolves
   the same contract and compares a fingerprint of the complete effective
   Compose configuration (from the same provider, working directory, and
   environment as `up`) together with the exact bytes of every resolved service
   `env_file`. The fingerprint is an internal digest and is never printed;
   drift in any rendered setting (image reference, mounts, `user`, `networks`,
   `command`, `HTTP_ADDR`, and so on) aborts before mutation. It then compares
   the three secret keys with the running container.
3. **Migration safety:** copies `/usr/local/bin/bot` out of the running container
   and out of the built image with non-starting `podman cp`/`podman create`, then
   runs the trusted helper with `-check internal/store/migrations` against each
   binary. The helper reads the embedded `//go:embed` table, so it proves exact
   equality of both the migration filenames and their SHA-256 bodies with the
   repository, and fails on any addition, removal, or body drift. Before any
   mutation it also confirms the running bot reports `migrations: ok`, so the
   verified embedded set matches the ledger in use. If exact equality cannot be
   established, it stops with the old bot still serving and performs no backup
   or database access.
4. **Pin:** tags the actual running bot and proxy image IDs under unique
   `rollback-<stamp>` tags, asserting the mutable references resolve to those
   IDs first.
5. **Build:** builds `localhost/energymk:latest` from `deploy/` without stopping
   services, and compares the build-context digest before and after. The digest
   covers only the files the Dockerfile consumes (Dockerfile, .dockerignore,
   go.mod, go.sum, cmd, internal); the updater's helper under deploy/tools is
   not copied into the image and is intentionally excluded. On drift it
   quarantines the tag and stops.
6. **Mutate:** recreates only the bot from the verified image
   (`up -d --no-deps --no-build --force-recreate bot`), waits for a bounded
   `/readyz`, restarts the existing proxy so nginx re-resolves the bot's dynamic
   IP, and performs bounded certificate-verified HTTPS `/healthz` and `/readyz`
   against the approved LAN endpoint. `-k` is never used. If the readiness or log
   gate fails after recreation, the proxy is refreshed to the recreated bot before
   the script exits with the original failure; it never rolls back automatically.

On success it prints the actual image IDs and the pinned tags. Readiness and
HTTPS are start gates only: confirm per-region source activation and ingestion
in `/admin/sources`; health does not prove source ingestion.

### Failure and rollback

A preflight or migration-safety failure leaves both services untouched. A
failure after the bot recreate leaves the new bot running, refreshes the proxy
to the recreated bot when possible, and prints the diagnosis; the script never
restores, retries the update, or repeats a reset.

Both bot binaries are verified against the repository before recreation, so this
update changes no migration and the database ledger is unchanged. The pinned tags
still allow only a manual image-only rollback; that rollback does not undo data
written by the new bot and cannot reverse forward-only migrations:

```sh
podman tag localhost/energymk:rollback-<stamp> localhost/energymk:latest
cd deploy && podman compose --env-file /opt/deploy/energy-mk/.env \
  up -d --no-build --no-deps --force-recreate bot
podman restart deploy_proxy_1
```

### Requirements

A compatible local Go toolchain for the module version declared in `go.mod`
(the helper is compiled with `GOTOOLCHAIN=local`, so nothing is downloaded),
rootless Podman with the `podman compose` provider, `curl`, `awk`, `grep`,
`find`, `sort`, `xargs`, `sha256sum`, `mktemp`, `date`, `sleep`, `timeout`,
`systemctl`, and `stat`. The bot and proxy must already be running and healthy,
and the mkcert CA must be readable at `~/.local/share/mkcert/rootCA.pem` (or set
`ENERGYMK_UPDATE_TLS_CA`).

### Configuration and test seams

Nonsecret overrides for fixtures and tests; keep the defaults in production:

| `ENERGYMK_UPDATE_ENV_FILE` | env file for Compose interpolation and preflight |
| `ENERGYMK_UPDATE_DATA_DIR` | data directory used for mount validation |
| `ENERGYMK_UPDATE_MIGRATION_DIR` | repository migration directory |
| `ENERGYMK_UPDATE_BOT_IMAGE_REF` / `..._PROXY_IMAGE_REF` | expected Compose image references |
| `ENERGYMK_UPDATE_BOT_BINARY` / `..._PROXY_CONFIG` | in-container paths copied/read by `podman cp`/`exec` |
| `ENERGYMK_UPDATE_HTTPS_URL` | approved HTTPS endpoint (default `https://192.168.122.119:8443`) |
| `ENERGYMK_UPDATE_TLS_CA` | CA file for HTTPS verification; default is the mkcert CA when readable |
| `ENERGYMK_UPDATE_READY_TIMEOUT` / `..._HTTPS_TIMEOUT` | bounded waits in seconds (150 / 45) |
| `ENERGYMK_UPDATE_PIN_STAMP` | rollback tag stamp |
| `COMPOSE_PROJECT_NAME` | Compose project name when it differs from `deploy` |
| `PODMAN`, `COMPOSE`, `CURL`, `AWK`, `GREP`, `FIND`, `SORT`, `XARGS`, `SHA256SUM`, `MKTEMP`, `DATE`, `SLEEP`, `TIMEOUT`, `SYSTEMCTL`, `STAT` | command overrides for mocks |
| `GO` | Go toolchain used to build the trusted helper (default `go`) |
| `ENERGYMK_UPDATE_MIGRATION_MANIFEST` | prebuilt helper executable for isolated tests; default builds `deploy/tools/migration-manifest` |

`COMPOSE` may be a command plus arguments (for example `podman compose`). For
behavioral tests without live services, prepend a mock command directory to
`PATH` or set the command overrides and point the path overrides at a fixture
tree. Do not run a real update merely to test the script.

For a test that must not invoke a real Go build, set
`ENERGYMK_UPDATE_MIGRATION_MANIFEST` to a stub executable that implements
`-check DIR BINARY`; the default path always compiles the trusted repository
source before any mutation.

Scoped syntax check:

```sh
bash -n deploy/update-bot.sh
```

## Persistent private-trial logging profile (separately authorized)

This profile is prepared offline as two tracked artifacts:

- `deploy/trial-logging.env.example` contains the durable
  `ENERGYMK_LOG_LEVEL=debug` and `ENERGYMK_LOG_FORMAT=json` entries to merge
  into the bot's existing env_file `/opt/deploy/energy-mk/.env`. Do not export
  them from a shell; preserve every unrelated entry and the file mode/owner.
- `deploy/trial-logging.override.yml` selects the `journald` driver for the bot
  only. It is never a standalone definition. Every bot create, recreate, update
  and recovery while the profile is active must pass both files:

  ```sh
  cd deploy
  podman compose --env-file /opt/deploy/energy-mk/.env \
    -f docker-compose.yml -f trial-logging.override.yml \
    up -d --no-build --no-deps --force-recreate bot
  ```

  A deliberate, separately authorized reversal restores the saved Compose
  selection instead of using the override.

Production remains INFO/JSON. Do not use the base-only `deploy/update-bot.sh`
or the rollback command it prints while the persistent profile is active; use
the explicit base-plus-override invocation above for updates and recovery too.
Admission of this profile, a
live activation, any restart or recreation, and every reversal are separately
authorized operator actions; they are not performed by this change or by an
apply task.

### Preflight (operator, before any live change)

- Confirm no temporary trial state exists: `deploy/debug-trial.sh status` must
  report no active trial, and no saved restore profile may be pending.
- Confirm the provider really honors the journald driver, and record the
  effective shared journal policy: `SystemMaxUse` at most 256 MiB,
  `SystemMaxFileSize` at most 16 MiB, `MaxRetentionSec` positive and at most
  seven days. All of these must be finite and positive, and the equivalent
  production policy must also be verified finite. Missing evidence or
  incompatible shared-host policy blocks activation; do not tune the host
  automatically.
- Prove effective read access to current and rotated bot records is limited to
  the dedicated deployment account, explicitly approved Energy-MK operations
  staff and trusted host administrators. Check group membership, ACLs, runtime
  access and any forwarding destination. An unrelated reader, unknown
  principal or incomplete evidence blocks activation; do not broaden
  permissions or print identities. Retain only aggregate pass/fail evidence.
- Check protected backups, the pinned image, unchanged database/migration
  compatibility, TLS material and binds before disruption. Privately save the
  exact prior environment entries, including absence, permissions, ownership
  and the prior Compose selection.

### Fresh-instance verification

For each authorized creation and recreation, record an opaque instance ID and
start boundary, then assemble a private evidence directory and run:

```sh
deploy/tools/verify-persistent-trial.sh --evidence /path/to/private/evidence
```

The check accepts only an approved reader roster; rejects missing or
ineffective journald, unbounded or excessive size/rotation/age, stale or
malformed records, TRACE, missing DEBUG or an approved poll/decision DEBUG
record, failed health/readiness/certificate-verified HTTPS probes and
incomplete restoration; and prints only sanitized aggregates. Require at least
one approved JSON DEBUG poll or decision event within ten minutes of each
start. Never send test messages. Missing evidence is failure, not permission to
restart. Offline checks: `deploy/tools/persistent-trial-test.sh`.

### Update, recovery and reversal

A trial update or recovery retains the trial override until deliberate
reversal: use the explicit base-plus-override invocation above, then refresh
the proxy so nginx resolves the recreated bot, and verify health, readiness,
certificate-verified HTTPS and fresh DEBUG/JSON evidence. Never roll back
automatically.

Reversal requires separate explicit authorization. Restore the exact saved
environment entries and the prior Compose selection (drop the trial override),
recreate from the pinned compatible definition, and verify the normalized
effective settings against the prior policy plus health, readiness, HTTPS and
fresh non-DEBUG/TRACE evidence. Do not restore data, run a migration, delete
volumes or replace data as a rollback step. On a failed reversal, keep the
protected recovery state and stop.

## Controlled debug trial (operator-run)

`deploy/debug-trial.sh` is the single entry point for the controlled
`ENERGYMK_LOG_LEVEL=debug` trial. The procedure is **user-run** and needs
separate explicit authorization for the enable and restore mutation groups; an
agent does not execute it. It changes only the single `ENERGYMK_LOG_LEVEL`
env-file entry, keeps the running bot image frozen under a private
`rollback-<UTC stamp>-<pid>-<random>` tag, and never uses, starts from, pulls, builds, or retags
`localhost/energymk:latest`. It never opens the database and needs no database
backup or migration.

```sh
deploy/debug-trial.sh status                       # paths, stage, pin (no values)
deploy/debug-trial.sh run                          # typed ENABLE and RESTORE
deploy/debug-trial.sh run --yes-enable --yes-restore  # non-interactive
```

Actions: `run` (default), `preflight`, `enable`, `verify`, `restore`, `status`.
`run` with a TTY requires the operator to type `ENABLE` before the first
mutation and `RESTORE` before the final one; it refuses to start without a TTY
unless both `--yes-enable` and `--yes-restore` are given. If `RESTORE` is
declined, debug stays enabled and the script prints the state directory and the
exact `deploy/debug-trial.sh restore` command.

### What it does

1. **Read-only level check.** Reads the running effective level with
   `podman exec <bot> printenv ENERGYMK_LOG_LEVEL` (non-zero means absent) and
   independently extracts the bot's `ENERGYMK_LOG_LEVEL` from the
   provider-rendered configuration. When the provider leaves `env_file` entries
   unexpanded (as `podman-compose` does), the script reads the bot's declared
   env-file paths itself, with the last entry taking precedence. Both observed
   levels are normalized with trim, lower case, and absent-or-empty meaning
   `info`; the resolved configuration and environment values are never printed.
   Any drift stops before a state file, tag, override, or env change exists.
2. **Already debug.** If the normalized running level is `debug` (and both
   observed levels agree), the script creates and mutates nothing, verifies
   that at least one of the five diagnostic message names appears in filtered
   logs, then checks bot health, `/readyz` readiness/migrations, and
   certificate-checked HTTPS. It reports `already debug; no trial mutation` and
   exits 0.
3. **Preflight (local state only).** Records the bot/proxy container and image
   IDs, pins the running bot image ID under `<repo>:rollback-<UTC stamp>-<pid>-<random>`
   (refusing a pin name that already resolves), and saves the exact env-file
   bytes in a private state directory. The canonical state path must be outside
   the repository, OpenSpec store, and deployment data; an existing state path
   must be a real directory owned by the current user with mode 0700, and its
   `state` file mode 0600, or the script refuses to read it. It records the
   original mode/owner, key count, and a SHA-256 of the file with the
   `ENERGYMK_LOG_LEVEL` line removed. It creates a mode-0600 override containing
   only `services.bot.image` pinned to the frozen reference, then proves without
   starting anything that the merged bot image is the pin, the merged
   configuration with the bot image normalized is byte-identical to the
   repository-only rendering, the pin resolves to the frozen image ID, and
   Compose `up` supports `--no-build` and `--pull=never`. Duplicate
   `ENERGYMK_LOG_LEVEL` entries fail here, before mutation.
4. **Enable.** Requires stage `ready`, rechecks drift, the pin, and that the
   current env file is byte-identical to the saved snapshot (a change made after
   preflight is refused without overwriting), then changes only the single saved
   `ENERGYMK_LOG_LEVEL` entry (preserving prefix, quoting, CR/line ending, and
   appending exactly one line when it was absent) and atomically replaces the
   env file with the original mode/owner.
   It verifies the filtered digest, byte equality outside that entry,
   mode/owner, and key count, then force-recreates only the bot with
   `up -d --no-deps --no-build --pull=never --force-recreate bot`. The bot is
   recreated rather than restarted because `env_file` is container
   configuration. It verifies the image ID, health, `/readyz`
   readiness/migrations, and that the running effective level is `debug`.
5. **Verify.** Waits one configured poll interval, counts `"level":"DEBUG"` and
   the five diagnostic message names from filtered logs only, and requires at
   least one diagnostic message. It then restarts the proxy, verifies
   proxy-to-bot name resolution and health, and verifies certificate-checked
   HTTPS `/healthz` and `/readyz`. `-k` is never used.
6. **Restore.** Requires stage `enabled` or `verified`, then verifies the
   current file still matches the saved snapshot outside `ENERGYMK_LOG_LEVEL`
   and the original mode/owner. If another env change was made during the trial,
   restore refuses and leaves that change and the private state intact. Otherwise
   it restores the exact saved bytes (or exact absence) atomically, verifies
   byte equality with `cmp`, the filtered digest, mode/owner, and key count, and
   rechecks the pin. It captures the log boundary immediately before
   force-recreating only the bot the same way, verifies image
   ID/health/readiness/migrations, compares the normalized running effective
   level with the preflight level, waits one poll interval and requires zero new
   `"level":"DEBUG"` records since that boundary, then refreshes the proxy and
   re-verifies proxy-to-bot and TLS. Only on success does it remove the override
   and private state.

### Safety and failure behavior

- Both recreations run the absolute repository Compose file from the deploy
  directory with `-p deploy` and `--env-file`, plus the protected override.
  `--project-directory` is not used because `podman-compose` does not accept
  it; every start names the pinned image and uses `--pull=never --no-build`.
  The mutable tag is never a start reference.
- A level drift or preflight failure performs no service mutation and removes
  the local state, override, and pin it created. An unsafe or non-canonical
  state path is refused rather than read.
- An enable failure before bot recreation restores the saved env bytes and
  leaves stage `ready` for a retry.
- Any failure after bot recreation leaves the debug-enabled container running,
  keeps the private state, pin, and override, refreshes the proxy when the
  recreated bot is running, prints the state directory and
  `deploy/debug-trial.sh restore`, and exits non-zero. It never rolls back
  automatically, never pulls/builds/retags, and never resets credentials.
- A restore failure after recreation keeps the private state and override and
  prints the state path without printing file contents.
- A failed `up` that leaves the old container running is not treated as an
  enabled trial; the saved env bytes are restored and the stage stays `ready`.
- Restore never overwrites an env file that changed outside
  `ENERGYMK_LOG_LEVEL` after preflight; it reports the state path so the
  operator can resolve the conflict.

### Requirements and test seams

Rootless Podman with the `podman compose` provider, `curl`, `awk`, `grep`,
`sort`, `sha256sum`, `mktemp`, `date`, `sleep`, `stat`, `cmp`, and `perl`. The
bot and proxy must be running, and the mkcert CA must be readable at
`~/.local/share/mkcert/rootCA.pem` (or set `ENERGYMK_DEBUG_TLS_CA`); an empty CA
is a hard failure.

Nonsecret overrides for fixtures and tests; keep the defaults in production:

| `ENERGYMK_DEBUG_ENV_FILE` | deployment env file (default `/opt/deploy/energy-mk/.env`) |
| `ENERGYMK_DEBUG_ENDPOINT` | approved HTTPS endpoint |
| `ENERGYMK_DEBUG_TLS_CA` | CA file; defaults to the readable mkcert CA |
| `ENERGYMK_DEBUG_BOT_CONTAINER` / `..._PROXY_CONTAINER` | container names |
| `ENERGYMK_DEBUG_BOT_IMAGE` | repository prefix used only for the pin tag |
| `ENERGYMK_DEBUG_OVERRIDE` | protected Compose override path |
| `ENERGYMK_DEBUG_STATE_ROOT` / `..._STATE_DIR` | private state location |
| `ENERGYMK_DEBUG_POLL_WAIT` / `..._HEALTH_TIMEOUT` | bounded waits in seconds (300 / 150) |
| `PODMAN`, `COMPOSE`, `CURL`, `AWK`, `GREP`, `SORT`, `SHA256SUM`, `MKTEMP`, `DATE`, `SLEEP`, `STAT`, `CMP`, `PERL` | command overrides for mocks |

For behavioral tests without live services, prepend a mock command directory to
`PATH` or set the command overrides and point the path overrides at a fixture
tree. Do not run a real trial merely to test the script.

Scoped syntax check and offline harness:

```sh
bash -n deploy/debug-trial.sh deploy/tools/debug-trial-test.sh
deploy/tools/debug-trial-test.sh
```

## Administrator password reset

See [admin/README.md](admin/README.md) for `deploy/admin/reset-password.sh`.

## Failed-build storage cleanup (operator-run)

`deploy/cleanup-dnem-build-cache.sh` inventories the single untagged failed
image layer and rebuildable caches by default; `--apply` deletes them after one
`[y/N]` confirmation. See [cleanup-dnem-build-cache.md](cleanup-dnem-build-cache.md).

## Approved obsolete-artifact cleanup (operator-run)

`deploy/cleanup-approved-resources.sh` inventories three approved tagged
images, their proven-exclusive intermediates, two approved volumes and one
disposable temp tree by default; `--apply` deletes only those after one
`[y/N]` confirmation. See [cleanup-approved-resources.md](cleanup-approved-resources.md).
