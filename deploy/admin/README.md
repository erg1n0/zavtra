# Administrator password reset

Offline operator entry point for resetting an existing administrator password in
the local Podman deployment. It wraps `adminctl password` with the preconditions
and backup/restart steps from `docs/local-deployment.md`.

Run it as the user that operates the deployment (not with `sudo` for rootless
Podman), from any directory:

```sh
deploy/admin/reset-password.sh <username>
```

The script resolves the repository's `deploy/` directory itself and runs Compose
from there. It asks one `[y/N]` question before downtime; `-y` skips it. The new
password is read from an interactive no-echo prompt. Do not pipe or capture the
output, and do not put the password in argv, a shell variable, or the
environment.

## Requirements

- The deployment is running under rootless Podman with the `podman compose`
  provider documented in `docs/local-deployment.md`.
- Run as the deployment user. The data directory may be owned by the container's
  mapped subuid; the script reads it through `podman unshare`, so host `sudo` is
  not required and the shared data mount is never relabelled.
- `podman`, `podman compose`, `podman unshare`, `lsof`, `sqlite3`, `tar`,
  `sha256sum`, and `flock` are available. `flock` from util-linux with
  `--close` is preferred: the script re-executes itself as the child of a
  lock-holder process whose descriptor is closed before the script starts, so no
  container runtime process can inherit the reset lock. Any other `flock` still
  excludes concurrent runs; the script then closes the lock descriptor (fd 9)
  around commands that start container runtime processes. See "Concurrent runs
  and stale inherited locks" below. `curl` is needed for the post-restart HTTPS
  check; without it the reset still runs and the check is reported as skipped.
- `/opt/deploy/energy-mk/.env` exists, is readable by the operator, is mode
  `0600` or stricter, and contains non-empty `ENERGYMK_SESSION_KEY` and
  `ENERGYMK_TOTP_ENCRYPTION_KEY`.
- The backup parent (default `/opt/deploy/energy-mk-backups`) is mode `0700` or
  stricter and writable by the operator.
- The Compose bot image is present locally and embeds the same migration
  versions as the stopped database ledger. The script extracts the embedded
  migration names from `/usr/local/bin/adminctl` inside the compose-selected
  image using a non-starting container; it does not read the repository
  checkout, build, pull, or start a container. If the image has migrations the
  ledger does not, it stops before changing the password rather than letting
  `adminctl` migrate. If the ledger has newer versions than the image, it warns
  and continues.

`lsof` is required rather than `fuser`: on a rootless deployment whose data is
owned by a mapped subuid, `lsof` run in the deployment user namespace sees open
database files, while `fuser` can miss them and falsely report exclusive access.

## Source history and evidence access

The database, WAL and journal sidecars are restricted to the mapped bot identity
and authorized deployment operators under the private data-directory policy in
[`docs/local-deployment.md`](../../docs/local-deployment.md#data-identity-retention-and-access).
Verify ownership and mode/ACL metadata only; never print evidence bodies. Retained
public-source response bytes are untrusted data: they are never executed,
rendered, logged, or served through bot/admin interfaces.

Live source-history metadata expires after 30 days; retained bodies expire no
later than seven days after initial retention and can be evicted earlier under
fixed capacity bounds. Seven-day expiry applies to the live store only; stopped
backups retain their separately managed lifetime under the existing backup
policy. This does not impose a database or WAL file-size ceiling, guarantee
compaction, or add a backup deletion feature.

Recorder, storage, or capacity failures leave a local history gap but must not
prevent fetching or alter authoritative schedule processing, source health, or
fallback. Missing or pending attempt history and unconfirmed commits can have
unknown outcomes; do not infer failed, successful, or unchanged processing from
the gap.

## What it does

1. Validates the username, env file mode and keys, data access through
   `podman unshare`, backup root protection, required tools, Compose, and that
   no `adminctl` is already running. It then takes one exclusive lock at
   `<backup-root>/.reset-password.lock` for the rest of the run, so a second
   reset cannot start while one is active.
2. Resolves exactly one bot and proxy container from the Compose project and
   reads the resolved `services.bot` contract in memory: image reference, local
   image ID, `env_file`, `ENERGYMK_DB_PATH`, and the data mount. The running bot
   image ID, database path, and mounts must match the Compose-resolved contract.
   The Compose bot may mount only the data directory, read-write, at the
   database directory; any mount whose source is a parent of the database path
   is rejected. Long-syntax `env_file`/`volumes` and inline `environment:` are
   rejected so the effective contract can be verified. Resolved Compose
   configuration is parsed in memory and never printed because it embeds the
   environment file. It never builds, pulls, or retags an image.
3. Extracts the migration names embedded in `/usr/local/bin/adminctl` from the
   compose-selected image with a non-starting `podman create` container and
   `podman cp`, into a disposable directory. Names are sorted and validated by
   pattern; no database is opened and no container is started. The disposable
   container and directory are removed afterwards.
4. Checks for active/enabled systemd units and notes the Compose restart policy.
   On rootless Podman it queries the user manager (`systemctl --user`); otherwise
   the system manager. It stops before downtime if the manager cannot be queried
   or the active/enabled state is unknown. The operator must also hold any cron
   job, watchdog, or other restarter.
5. Stops the proxy first, then the bot, and verifies both are stopped, no running
   container mounts the data directory or any parent of the database, and `lsof`
   sees no open database files.
6. Creates a new, unique `0700` backup directory under the backup root and
   streams the stopped `energy.db` and present `-wal`/`-shm` files out through
   `podman unshare` into it. It hashes the stopped source and the extracted
   backup and compares them, then sets files to `0600`. Earlier backups are
   never overwritten.
7. Copies the backup to a disposable `0700` directory and checks
   `PRAGMA integrity_check`, `PRAGMA foreign_key_check`, and the
   `schema_migrations` ledger. It compares the ledger with the migration names
   embedded in the compose-selected image, not with the repository checkout. It
   stops if the image would apply a migration the ledger does not have, and
   warns if the ledger has versions the image does not embed. The disposable
   copy is removed immediately.
8. Re-checks stopped state, exclusive access, and the Compose bot contract
   fingerprint (image, env file, database path, mount, and embedded migrations),
   then runs `adminctl password -username <name>` in a one-off Compose container.
   It does not `exec` into the bot. The prompt is interactive and no echo; no
   secret is written by the script.
9. Starts the same bot container, waits up to 90 seconds for `/readyz`, then
   restarts the existing proxy so nginx re-resolves the bot. It does not rebuild
   the proxy; rebuild it only when `deploy/nginx.conf` changes.
10. Checks HTTPS `/healthz` on the proxy's published address after startup,
    within a bounded window (`ENERGYMK_ADMIN_HTTPS_TIMEOUT`, default 45 seconds;
    30–60 seconds is the intended range). Only transient transport failures
    (DNS, connection refused, timeout, TLS handshake, truncated transfer) are
    retried. Certificate/trust-store failures and HTTP status failures are
    reported on the first attempt. TLS verification is never disabled: curl
    uses `--cacert` when `ENERGYMK_ADMIN_TLS_CA` is set and the host trust store
    otherwise, and `-k` is never used. A TLS failure is reported after a
    successful password reset and does not trigger an automatic rollback.

## Failure and recovery

If a precondition fails before downtime, nothing is stopped or changed. If a
step after downtime fails, the script leaves services stopped and prints the
backup path and the exact manual restart commands. It never restores the backup
automatically: a restore would discard writes made after the snapshot and is a
separate operator decision.

If the reset command is interrupted, do not assume it failed or succeeded.
Verify the account state with exclusive database access before retrying. A
failed `adminctl` transaction does not commit a password hash, but an interrupted
response is ambiguous.

If the password reset succeeds but the bot is not ready, the proxy stays stopped.
Diagnose the bot first. If HTTPS validation fails, the bot and proxy are running;
check the certificate SAN, trust store, published bind, and proxy logs instead of
disabling TLS verification.

If the password reset succeeds but the proxy restart or the HTTPS check fails,
the password is already changed and the script says so. Do not re-run the reset
to fix a proxy or certificate problem; only setting another password requires
re-running it.

## Concurrent runs and stale inherited locks

The lock file is never deleted, truncated, or replaced, and holder processes are
never killed: a new inode would let another reset run concurrently while the
stale descriptor keeps the old lock, and killing runtime processes can take the
deployment down.

An older script version, or a `flock` without `--close`, could leave the lock
held after exit because a long-lived container runtime process (conmon or
rootlessport) inherited fd 9. The next reset then stops with "another
reset-password.sh run appears to be active" even though no reset is running.
Identify the holder read-only, replace it through the normal restart sequence,
then retry:

```sh
# 1. Identification. Expect a conmon/rootlessport process of deploy_bot_1 or
#    deploy_proxy_1, not another reset-password.sh.
lsof /opt/deploy/energy-mk-backups/.reset-password.lock
podman ps --format '{{.Names}}\t{{.Status}}'

# 2. Restore service in the documented order: bot ready first, then the proxy.
#    Restarting the container replaces the runtime process that holds the lock.
podman exec deploy_bot_1 curl --fail --silent --show-error http://127.0.0.1:8080/readyz
podman restart deploy_proxy_1
# If lsof still names the bot's own conmon/rootlessport, restart the bot with
# the normal procedure, wait for /readyz, then restart the proxy as above.

# 3. Confirm the lock is free (no output), then retry the reset.
lsof /opt/deploy/energy-mk-backups/.reset-password.lock
deploy/admin/reset-password.sh <username>
```

If the lock is still held after the runtime processes have been replaced, stop
and investigate; do not remove the lock file to force a reset.

## Configuration and test seams

All defaults describe `docs/local-deployment.md`. These nonsecret overrides are
for fixtures and tests; keep the defaults in production:

| `ENERGYMK_ADMIN_ENV_FILE` | env file for Compose interpolation and preflight |
| `ENERGYMK_ADMIN_DATA_DIR` | database directory used for backup/exclusivity |
| `ENERGYMK_ADMIN_BACKUP_ROOT` | protected backup parent |
| `ENERGYMK_ADMIN_DB_NAME` | database filename (default `energy.db`) |
| `ENERGYMK_ADMIN_BOT_IMAGE_REF` | optional expected Compose bot image reference; empty uses the resolved Compose image |
| `ENERGYMK_ADMIN_READY_TIMEOUT` | bounded `/readyz` wait in seconds |
| `ENERGYMK_ADMIN_TLS_CA` | CA file for the HTTPS `/healthz` check |
| `ENERGYMK_ADMIN_HTTPS_TIMEOUT` | bounded HTTPS `/healthz` wait in seconds (default 45) |
| `COMPOSE_PROJECT_NAME` | Compose project name when it differs from `deploy` |
| `PODMAN`, `COMPOSE`, `SQLITE3`, `CURL`, `LSOF`, `TAR`, `FLOCK`, `SYSTEMCTL`, `DATE`, `MKTEMP`, `SHA256SUM` | command overrides for mocks |

The Compose file itself still mounts its configured data path and reads its
configured `env_file`; changing the path overrides does not change the service
definition. Use the defaults unless testing a fixture.

For behavioral tests without live services, prepend a mock command directory to
`PATH` (or set the command overrides above), and point the path overrides at a
fixture tree. `podman unshare` and `podman compose` are invoked by name, so the
same mocks cover them. Do not run a real reset merely to test the script.

Scoped syntax check:

```sh
bash -n deploy/admin/reset-password.sh
```

## Notes

- The script refuses to run without an interactive TTY on stdin and stdout. It
  deliberately does not support password files or piped input in this entrypoint;
  use the manual procedure in `docs/local-deployment.md` if protected stdin is
  required.
- The backup and its disposable verification copy contain database data. Keep
  the backup root `0700`. The verification copy is removed before the password
  change; after an abnormal kill, remove any leftover
  `<backup-root>/.verify.*` directory.
- The script does not change `.env`, TLS material, proxy configuration, Compose
  files, image tags, or OpenSpec artifacts.
