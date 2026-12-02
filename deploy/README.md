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

## Administrator password reset

See [admin/README.md](admin/README.md) for `deploy/admin/reset-password.sh`.
