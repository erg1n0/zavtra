# Local container deployment

This is the single-instance, private-LAN Podman Compose deployment. It requires
a Linux host, Podman with the `podman-compose` provider, `mkcert`, `openssl`,
and `curl`. Podman 6.1.4 with podman-compose 1.6.0 has been exercised for this
deployment. Record the installed versions with `podman version` and
`podman-compose version`, and check the provider reported by `podman compose`.
The provider must support static IPAM, reserved allocation ranges, bind labels,
`--env-file`, `--no-deps`, `--entrypoint`, interactive `run`, and
`up --no-deps`. If any behavior below cannot be verified, treat that
provider/host combination as unsupported; do not relax security. Acceptance
on one host does not imply acceptance on another. Docker Compose support and
verification are deferred and unverified.
The tracked Compose file publishes only the TLS proxy, on the private-LAN
address `192.168.122.119:8443`; the bot listener is not published, and the
loopback port mapping is commented out. That describes the tracked
configuration, not proof of the live listener; confirm the actual bind before
use. Normal bot operation contacts Telegram and the schedule source; use
authorized credentials and network access.

This document is an operator reference. It records procedures and constraints;
it is not authorization to deploy. The change that produced the current
migration and configuration does not authorize a live deployment, image
rebuild, service restart or recreation, database restore, or bot message.

## Optional interactive settings check

The interactive settings change is still being integrated and has not completed
real-client verification. Do not assume an existing deployment has the button
flow until its deployed version has been verified; see
[Telegram settings](configuration.md#telegram-settings).

Only after the interactive build is available to an authorized operator, a manual
check may use the **existing private-trial bot** and its existing runtime
configuration. Preserve the bot token, database, and proxy settings exactly:
do not rotate or replace credentials, point the bot at another database, or
alter proxy configuration. Do not deploy as part of this check. Use only an
authorized private-trial account; do not access other users' data or send
unsolicited messages. Keep secrets out of logs, screenshots, and reports.

In the bot's private chat, exercise available selections, back/cancel, quiet
hours, silence settings, and menu expiry. Do not request or confirm deletion.
Deletion remains covered by automated tests unless the user explicitly
approves a disposable trial profile. This optional UI check does not complete
or modify baseline private-trial task 12.11.

## Compose setup

All Compose commands below run from the repository's `deploy/` directory.
Define this shell function for the procedure:

```sh
compose() { podman compose "$@"; }
cd deploy
```

Compose resolves the build context (`..`) relative to the Compose file.
`deploy/nginx.Dockerfile` embeds the tracked `deploy/nginx.conf` in the locally
built `localhost/energymk-proxy:1.27.5` image; it is not mounted at runtime.
Rebuild and recreate the proxy after changing that configuration. Runtime state
is outside the repository at
`/opt/deploy/energy-mk`: `.env`, `data/`, and `tls/`. Both Compose interpolation
(`--env-file /opt/deploy/energy-mk/.env`) and the bot's `env_file` use that
same file; these are separate mechanisms. Shell variables can override
interpolation. Do not print expanded Compose configuration or environment
values into shared logs. If supported, use `compose --env-file
/opt/deploy/energy-mk/.env config --quiet` for syntax only; it does not prove
application configuration, permissions, or TLS work.

The runtime root must be on a filesystem that supports the selected runtime's
private bind labeling and mapped identities. Do not copy or delete prior state
automatically: inspect any old `temp/container/` data and keys separately,
stop all database openers, and use an explicit, verified transition or retain
the old setup for rollback. Existing `deploy/.env` is not read by this setup.
Keep it private and transfer needed values deliberately, without exposing them.
If directory creation or ownership requires privilege, ask the host
administrator; do not weaken modes or SELinux policy.

## Secrets and local TLS

```sh
umask 077
mkdir -p /opt/deploy/energy-mk/data /opt/deploy/energy-mk/tls
# Check existing ownership and permissions before changing anything.
# Only create the environment file if it does not already exist:
(set -C; cat .env.example > /opt/deploy/energy-mk/.env)
# Edit /opt/deploy/energy-mk/.env privately; fill in the token and keys.
```

Never commit or share `.env`, the private key, CA key, credentials, enrollment
URI, or recovery codes. Use independent cryptographically random session and
TOTP keys, for example run `openssl rand -base64 32` twice in a private terminal
and put one different result in each corresponding variable; clear terminal
scrollback as appropriate. Never reuse keys. Keep the TOTP key stable with the
database: changing it makes existing encrypted TOTP material inaccessible. The
app requires `ENERGYMK_TELEGRAM_BOT_TOKEN`, `ENERGYMK_SESSION_KEY`,
`ENERGYMK_TOTP_ENCRYPTION_KEY`, and `ENERGYMK_SCHEDULE_SOURCE`. Set
`ENERGYMK_SCHEDULE_SOURCE=official-miyinvertor`: it is required, has no
implicit default, and rejects any other value. The three secrets are blank in
the template: fill in the actual token and the two independently generated
keys before startup. Do not substitute example or predictable values. The
Compose service supplies `ENERGYMK_DB_PATH=/data/energy.db`,
`ENERGYMK_HTTP_ADDR=0.0.0.0:8080`, `ENERGYMK_ADMIN_TRANSPORT=proxy`, and the
narrow `ENERGYMK_TRUSTED_PROXY_CIDR`; do not override these inconsistently.

The source policy applies per region: Mykolaiv uses the official JSON source
as primary with miyinvertor as fallback; Dnipro uses miyinvertor only, with no
fallback. Ranok is historical only: it is never queried, configured as a
fallback, or merged with an active source. `ENERGYMK_OFFICIAL_BASE_URL` and
`ENERGYMK_MIYINVERTOR_BASE_URL` optionally override the publication hosts
(defaults `https://off.energy.mk.ua` and `https://miyinvertor.com.ua`). After
startup, `/admin/sources` shows the activated source and per-operator health,
including a `suspended` reason when the publisher's applicable-schedule
banner is present. Other timing variables are described in
[configuration.md](configuration.md).

Install mkcert's local CA into only the trust stores you control with
`mkcert -install`; follow mkcert's instructions for browser-specific trust.
This deliberately changes local trust, not DNS or a public CA. Keep mkcert's CA
private key in its own protected location, never in the repository, image, or
TLS mount. Create the certificate and key with the filenames expected by nginx
in the dedicated runtime TLS directory, without overwriting existing files:

```sh
test ! -e /opt/deploy/energy-mk/tls/localhost-lan.pem &&
test ! -e /opt/deploy/energy-mk/tls/localhost-lan-key.pem &&
mkcert -cert-file /opt/deploy/energy-mk/tls/localhost-lan.pem \
       -key-file /opt/deploy/energy-mk/tls/localhost-lan-key.pem localhost &&
chmod 600 /opt/deploy/energy-mk/tls/localhost-lan-key.pem
```

The example covers `localhost` only. The certificate's subject alternative
names (SANs) must include the actual approved DNS name or IP address used by
each client; add those names or IPs as arguments to `mkcert` when creating or
renewing the certificate. An IP address requires a matching IP SAN. Adding SANs
does not change the listener bind or itself authorize access.

The nginx master runs as container UID 0 and reads the key at startup and reload; workers
run unprivileged. The bot remains UID:GID `10001:10001`. Make the TLS directory
`0700` and key `0600`, owned by the *host identity mapped to nginx container
UID 0*. For default rootless Podman this is normally the invoking user. Check
the actual container namespace mapping, including parent-directory traversal
and SELinux access, rather than assuming a mapping applies to your runtime.
Change ownership narrowly, using `sudo` only when required. Verify master and
worker identities and successful key read at startup and after renewal.
For renewal regenerate the certificate and key in this dedicated directory,
restore mapped ownership and modes, then reload or restart only the proxy; check
its logs and HTTPS again. On failure retain a known working certificate securely
and do not bypass TLS. To remove local trust, use `mkcert -uninstall` and remove
any independently imported browser trust following that browser's instructions;
this may affect other local certificates signed by the same CA.

The tracked Compose file publishes `192.168.122.119:8443`, not loopback; its
loopback mapping is commented out. This describes the tracked configuration,
not proof of the live listener. Confirm the actual bind and authorized client
access before use. With that bind and a certificate valid for `localhost`, a
local client can use `curl --resolve` as shown below; browser access requires an
approved hostname resolving to the listener and a matching certificate SAN.
Do not bypass certificate verification or change the bind merely to pass a check.

## Data identity, retention, and access

The bot's SQLite database, WAL and journal sidecars reside together in
`/opt/deploy/energy-mk/data`, mounted privately for the bot running as
container UID:GID `10001:10001`. On rootless Podman, access is through the
mapped host identity (typically the invoking user in the Podman user
namespace); verify actual namespace mappings rather than assuming host UID
10001. Keep this dedicated directory private and accessible only to that mapped
bot identity and authorized deployment operators. Do not attach the data mount
to unrelated containers. See [Data identity and permission
preflight](#data-identity-and-permission-preflight) for the ownership, label,
and disposable write checks.

Source history uses fixed internal bounds: request/result metadata expires after
30 days; retained evidence bodies expire no later than seven days after initial
retention, and may be evicted earlier to meet fixed capacity limits. Evidence
limits are not a ceiling on the database file, WAL, or authoritative journal
size. Deleting expired rows frees reusable database pages; it does not promise
file truncation or compaction. There is no separate database/WAL file-size
ceiling.

Retained response bytes are untrusted public-source input. They remain
restricted in the database, are never executed, rendered, logged, or served
through bot/admin interfaces, and must not be copied into diagnostics. Evidence
storage failure or capacity exhaustion is a local history gap: fetching and
authoritative schedule processing continue normally. A pending attempt, missing
attempt, or unconfirmed commit may have an unknown outcome; do not infer
success, failure, or unchanged state from missing history. These gaps do not
change source health, fallback, freshness, or alert eligibility.

The seven-day expiry applies only to the live evidence store. Stopped-state
backups have a separately managed lifetime and are not deleted by live-store
cleanup; this guide introduces no backup deletion feature. Never print or
inspect evidence bodies while checking permissions.

## Data identity and permission preflight

The bot stores the database, WAL and journal sidecars together under the
persistent `/opt/deploy/energy-mk/data` bind. Prepare it before starting. For
rootless Podman inspect `podman unshare cat /proc/self/uid_map` and
`podman unshare cat /proc/self/gid_map`; verify that this namespace matches the
actual service container. For its default mapping, `podman unshare chown
10001:10001 /opt/deploy/energy-mk/data` assigns the mapped host IDs. Host UID
10001 by itself is not generally correct. For a rootful or custom namespace,
inspect the actual container's `/proc/self/uid_map` and `gid_map`, calculate
the mapped host UID and GID for container 10001 and nginx UID 0 separately, and
apply the corresponding narrow ownership or ACL; stop if you cannot establish
the mapping.

The private runtime root also needs traversal for the mapped bot UID. If it is
owned by the operator and supports POSIX ACLs, grant only that identity execute
access, for example `setfacl -m u:<mapped-bot-host-uid>:--x
/opt/deploy/energy-mk`. Do not grant directory listing or access to `.env` or
`tls/`. Avoid a subsequent `chmod 700` on the root: it masks this ACL.

Before using real data, verify traversal and create/write/delete of a disposable
file and sidecar-like files as the mapped bot identity in this mount. Build the
image, then use Podman:

```sh
compose --env-file /opt/deploy/energy-mk/.env build bot
podman run --rm --network none --user 10001:10001 \
  -v "/opt/deploy/energy-mk/data:/data:Z" \
  --entrypoint /bin/sh localhost/energymk:latest -c '
    set -eu
    d=$(mktemp -d /data/.permission-check.XXXXXXXX)
    trap '\''rm -rf "$d"'\'' EXIT
    for f in probe probe-wal probe-journal; do
      printf test > "$d/$f"
      test -s "$d/$f"
    done'
```

Confirm the actual mapping and mount options match the service rather than
relying on a host-user write test. This removes only its uniquely created test
directory, not any database. Permission denied means fix mapped ownership,
parent traversal, ACL or labeling; never use `chmod 777` or make the key
world-readable. If the provider cannot honor the label, stop and diagnose.

On SELinux-enforcing hosts, the data and TLS binds need separate private `:Z`
labels where the engine and Compose provider support them. Relabel only those
two dedicated directories, never a shared or broad parent. A private label is
not shared between unrelated containers; do not attach the data or TLS mount to
other services. Confirm the deployed Compose mount options and labels actually
work on the selected provider. Diagnose denials using the host's SELinux audit
records without exposing secrets; do not disable SELinux. A failed mapping,
relabel, or write preflight is a stop condition.

## Network preflight and diagnostics

The dedicated non-internal bridge is `172.29.99.0/24`; nginx is reserved at
`172.29.99.2`, dynamic allocation uses `172.29.99.128/25`, and the bot trusts
only `172.29.99.2/32`. The bridge permits bot egress; no other service should
join it. Before starting, check host routes (`ip route`) and existing Podman
networks (`podman network ls`, then inspect relevant networks) for overlap. If
there is a conflict, stop:
choose a non-overlapping subnet, reserved proxy address, allocation range, and
matching `/32` together in the deployment configuration. Never broaden trust to
the entire subnet or guess the gateway. The host/runtime administrator remains
trusted and can attach containers.

Inspect the actual Compose network and proxy address, and observe the TCP peer
at the bot's network namespace while making a local HTTPS request. It must be
exactly the configured proxy `/32`; static IP alone does not prove source
preservation. If the provider changes the peer or cannot reserve the address
from dynamic allocation, stop and treat that provider as unverified until a
narrow mapping is established. Requests from an untrusted peer or with forged
forwarded scheme must not grant console access; nginx overwrites the scheme.
The console returns `421` if its actual peer is untrusted or the scheme is not
HTTPS. Health endpoints bypass this guard. Do not alter external DNS, firewall,
network services, or authentication to work around a local failure.

Missing `.env` or blank required variables prevent startup: correct the private
file, then restart the bot. Invalid CIDR or example placeholders also require
correcting the private configuration; nonempty placeholders may not be rejected.
Compose syntax validation is not app validation. A missing, invalid, or unreadable
TLS file prevents proper proxy startup: check paths, mapped owner, permissions,
label, certificate validity and proxy logs. Keep logs and diagnostics free of
secret contents; never paste expanded configuration, private keys, tokens, login
bodies, or enrollment data.

## First start and exclusive administrator bootstrap

Run these steps in order, from `deploy/`, in a private interactive terminal.
First stop any existing proxy, then build/start **only** the bot and wait for
startup migrations and readiness:

```sh
compose --env-file /opt/deploy/energy-mk/.env stop proxy &&
compose --env-file /opt/deploy/energy-mk/.env up -d --build --no-deps bot &&
compose --env-file /opt/deploy/energy-mk/.env logs --tail=100 bot &&
compose --env-file /opt/deploy/energy-mk/.env exec -T bot curl --fail --silent --show-error http://127.0.0.1:8080/readyz
```

A readiness error or `503` is not success. Stop the bot and investigate rather
than proceeding. Then stop the proxy and bot, suspend any external service manager,
auto-start, or operator that could restart either, and verify all bot instances
have exited and no other process/container owns the database. Inspect Compose
status, runtime containers and host open-file information as appropriate; Compose
stop is not a cross-process lock. Do not proceed if exclusivity is uncertain.

```sh
compose --env-file /opt/deploy/energy-mk/.env stop proxy bot
compose --env-file /opt/deploy/energy-mk/.env ps
```

Once exclusive access is established, run (replace `<name>` with the desired
administrator name, without angle brackets):

```sh
compose --env-file /opt/deploy/energy-mk/.env run --rm --no-deps --entrypoint /usr/local/bin/adminctl bot bootstrap -username <name>
```

Do not use `exec` on a running bot: `adminctl` is a separate database opener and
multiprocess access is not assumed safe. Do not pass a password on the command
line, disable stdin/TTY, or capture the output. Verify the one-off inherits the
same `/data` mount, DB path, TOTP key, non-root `10001:10001` identity and
writable Turso cache, and that the chosen provider honors `--no-deps` without
restarting services. The explicit entrypoint replaces the image's bot entrypoint.
The command opens and migrates the DB, prompts for the password and displays a
TOTP enrollment secret and URI once. Enroll it privately in an authenticator.

Only after bootstrap succeeds and the one-off exits, start the bot, wait for
`/readyz` to return 200 as above, then build and recreate the proxy without
starting additional dependencies. Do not build or start the proxy during
bootstrap:

```sh
compose --env-file /opt/deploy/energy-mk/.env up -d --no-deps bot &&
compose --env-file /opt/deploy/energy-mk/.env exec -T bot curl --fail --silent --show-error http://127.0.0.1:8080/readyz &&
compose --env-file /opt/deploy/energy-mk/.env up -d --build --no-deps --force-recreate proxy
```

On any stop, exclusivity, bootstrap, or readiness failure leave both services
stopped, preserve state, and investigate. A failed bootstrap can have created an
account despite an interrupted response: check account state safely with
exclusive database access before retrying; bootstrap refuses an existing
administrator. Do not assume a retry is safe. Restore suspended automation only
after the entire sequence succeeds. Open the HTTPS login, enter the password and
current TOTP code to complete enrollment. Recovery codes are issued at first
login, not at bootstrap: store them privately in a secure location, never in
logs, screenshots, repository files or chat. Each code is single-use.

## Offline administrator password reset

Use `adminctl password` only when an administrator has lost the password and no
session can change it. This is an explicit operator action on the same
persistent database. Never `exec` into the running bot, rebuild or recreate it,
or change a credential while any other database opener may be running. The
reset changes only the password hash and revokes that administrator's sessions;
TOTP enrollment, recovery codes, the private environment file, data and
sidecars, TLS material, proxy binding, and subscriptions remain untouched. The
new password is read from an interactive prompt or protected stdin (a regular
input file must be mode `0600` or stricter), never from argv, the environment,
or a log, and the command prints neither the password nor its hash.

### Stop conditions

Stop before any credential change and leave every service stopped if any of the
following is true:

- a bot instance, `adminctl`, migration helper, backup job, or any other
  database opener may still be running, or exclusivity is uncertain;
- a restart supervisor (Compose restart policy, systemd unit or timer, cron,
  watchdog, or autostart) cannot be held off;
- there is no new timestamped backup of `energy.db` and its present
  `-wal`/`-shm` sidecars, or an earlier backup would be overwritten;
- integrity or foreign-key verification fails or cannot be performed on a
  disposable copy;
- the running image, environment file, database mount, identity, or TOTP key
  cannot be identified or reproduced;
- the password input is redirected from a file other local users can read or
  modify.

Report the unmet precondition and the redacted diagnosis. Do not restart,
restore, or retry automatically.

### Procedure

Run from `deploy/` in a private interactive terminal with the `compose` function
defined above. Stop every database opener, including the bot, in the documented
order, then hold all restart supervisors:

```sh
compose --env-file /opt/deploy/energy-mk/.env stop proxy bot
compose --env-file /opt/deploy/energy-mk/.env ps
```

Confirm with runtime and host checks that the bot and every other database
opener have exited; Compose status alone is not a cross-process lock. The proxy
does not open the database, but leave it stopped if it would make the stopped
bot reachable.

With all openers stopped, create a new protected timestamped backup directory
under `/opt/deploy/energy-mk-backups/`. Preserve `energy.db` and its present
`energy.db-wal` and `energy.db-shm` sidecars as one stopped snapshot. Never
overwrite or delete an earlier backup:

```sh
umask 077
backup=/opt/deploy/energy-mk-backups/reset-$(date -u +%Y%m%dT%H%M%SZ)
mkdir -p "$backup"
cp -a /opt/deploy/energy-mk/data/energy.db "$backup"/
for sidecar in energy.db-wal energy.db-shm; do
  [ ! -e "/opt/deploy/energy-mk/data/$sidecar" ] || cp -a "/opt/deploy/energy-mk/data/$sidecar" "$backup"/
done
```

Verify the backup on a **disposable copy**, leaving the new backup and the live
directory untouched. Use the image's SQLite tooling or a host `sqlite3`, and
stop if neither is available or either check fails:

```sh
verify=$(mktemp -d /tmp/energy-mk-reset-verify.XXXXXXXX)
cp -a "$backup"/. "$verify"/
sqlite3 "$verify/energy.db" 'PRAGMA integrity_check; PRAGMA foreign_key_check;'
```

Then run a one-off container from the same pinned image with the deployment's
private env file, `/data` mount, `10001:10001` identity, TOTP key, and an
explicit entrypoint that executes only `adminctl password`. Replace `<name>`
without angle brackets:

```sh
compose --env-file /opt/deploy/energy-mk/.env run --rm --no-deps --entrypoint /usr/local/bin/adminctl bot password -username <name>
```

Do not use `exec`, do not rebuild or recreate the bot, do not pass the password
on the command line or through the environment, do not disable stdin/TTY, and
do not capture or paste the command output. If stdin is redirected from a file,
create it mode `0600` and remove it afterwards. On success the command reports
that the reset succeeded, the one-off container exits, that administrator's
sessions are revoked, and the next login requires the new password and the
existing TOTP or an unused recovery code. TOTP enrollment and recovery codes
are unchanged.

On any failure, including an unknown administrator, a policy rejection, a
failed backup verification, or an interrupted transaction, no password hash is
changed, no session is revoked, prior audit rows and backups are preserved, and
the command returns a redacted diagnosis without the password or hash. Leave
services stopped with state and backups preserved. Do not auto restart, auto
restore, or overwrite data; restoring a backup is a separate explicit operator
decision because it can discard writes made after it. Re-enable supervisors and
start the services only after the cause is understood and the operator approves.
Never write passwords, hashes, tokens, TOTP secrets, or recovery codes into
this file, logs, shell history, or reports.

## Persistent private-trial logging profile (separately authorized)

This profile keeps the bot at DEBUG/JSON in durable configuration while
routing its diagnostics to journald. It is prepared offline only:
`deploy/trial-logging.env.example` supplies the two entries to merge privately
into `/opt/deploy/energy-mk/.env`, and `deploy/trial-logging.override.yml`
supplies the bot-only journald driver. Do not export the settings from a shell,
add application log files, or replace unrelated entries. Production remains
INFO/JSON.

Every bot create, recreate, update or recovery while the profile is active must
name both Compose files; never use the base-only `deploy/update-bot.sh` or its
printed rollback command during the trial:

```sh
cd deploy
podman compose --env-file /opt/deploy/energy-mk/.env \
  -f docker-compose.yml -f trial-logging.override.yml \
  up -d --no-build --no-deps --force-recreate bot
```

Then refresh the proxy so nginx resolves the recreated bot. Admission of the
profile, every live activation/recreation/restart and any reversal require
separate explicit authorization; documenting or preparing it is not an apply
action.

Before activation, and again after each creation, verify an approved-only
reader roster for current and rotated records, including groups, ACLs, runtime
access and forwarding destinations: only the dedicated deployment account,
explicitly approved Energy-MK operations staff and trusted host administrators
may read them. Unknown or excessive access blocks acceptance without changing
host permissions. Verify finite effective journal policy too:
`SystemMaxUse` at most 256 MiB, `SystemMaxFileSize` at most 16 MiB,
`MaxRetentionSec` positive and at most seven days, plus a verified finite
equivalent production policy. Missing or incompatible evidence blocks
activation; do not tune the host automatically. Privately save the exact prior
environment entries, including absence, modes, ownership and the prior Compose
selection.

For fresh-instance evidence, record an opaque instance ID and start time,
assemble the private evidence directory, and run
`deploy/tools/verify-persistent-trial.sh --evidence DIR`. It rejects
unauthorized readers, missing/ineffective journald, unbounded or excessive
limits, stale or malformed records, TRACE, missing DEBUG or an approved
poll/decision event, failed probes and incomplete restoration, and prints only
sanitized aggregates. Require an approved JSON DEBUG poll/decision record
within ten minutes of each start, healthy readiness and certificate-verified
HTTPS. Do not send test messages. Missing evidence is failure, not permission
to restart.

An authorized update or recovery retains the trial override until deliberate
reversal, as shown above, and is followed by the same verification. Deliberate
reversal restores the exact saved environment entries and prior Compose
selection, recreates from the pinned compatible definition, and verifies the
normalized effective settings against the prior policy plus health, readiness,
HTTPS and fresh evidence. Do not restore data, apply an ad-hoc migration,
delete volumes or replace data as a reversal step. On failure, keep the
protected recovery state and stop. Offline checks:
`deploy/tools/persistent-trial-test.sh`.

## Guarded debug trial script

`deploy/debug-trial.sh` performs an operator-controlled debug-log trial. It
changes only the `ENERGYMK_LOG_LEVEL` entry in `/opt/deploy/energy-mk/.env`,
freezes the running bot image under a private `rollback-<stamp>` tag, recreates
only the bot from that pinned reference with `--no-build --pull=never`, and then
restores the exact prior env-file bytes and force-recreates the bot from the
pinned image. The restored bot is a new container from the frozen image: the
original container identity and any state held only in its writable layer are
not restored. Run it as the deployment user:

```sh
deploy/debug-trial.sh status    # read-only state paths and stage
deploy/debug-trial.sh preflight # read-only checks, pin, private state, override
deploy/debug-trial.sh enable    # apply debug and recreate the bot
deploy/debug-trial.sh verify    # one poll interval of diagnostic evidence, TLS
deploy/debug-trial.sh restore   # exact env bytes; new bot from the pinned image
```

`run` performs the whole sequence with typed `ENABLE` and `RESTORE`
confirmations and requires a TTY unless both `--yes-enable` and
`--yes-restore` are given. Confirm that the rendered Compose configuration
still matches the one reviewed before the trial: the script itself re-checks
only the pinned bot image, not the complete configuration. It never builds,
pulls, retags, prints env values, or rolls back automatically. A failure after
a bot recreation is intended to keep the private state and print the exact
`restore` command, but recovery state is not guaranteed: the script can
misclassify a missing original or replacement container. Inspect the actual
container and the preserved private state; do not assume `restore` is safe or
that container or data state was recovered. Offline behavioral tests run with
mocks only:
`deploy/tools/debug-trial-test.sh`.

## Routine operation and persistence

nginx resolves `bot` when its configuration loads. Whenever the bot container
is recreated, its address can change while an existing proxy retains the old
address. Stop the proxy before recreating the bot; after the bot is ready,
rebuild and recreate the proxy so nginx resolves the current address and uses
the current embedded configuration. Apply this order to manual changes and any
automation that recreates the bot. If readiness fails, leave the proxy stopped
and investigate. Changes to `deploy/nginx.conf` require rebuilding and
recreating the proxy image; restarting the existing container alone does not
apply them.

For routine startup or rebuilding the bot:

```sh
compose --env-file /opt/deploy/energy-mk/.env stop proxy &&
compose --env-file /opt/deploy/energy-mk/.env up -d --build --no-deps bot &&
compose --env-file /opt/deploy/energy-mk/.env exec -T bot curl --fail --silent --show-error http://127.0.0.1:8080/readyz &&
compose --env-file /opt/deploy/energy-mk/.env up -d --build --no-deps --force-recreate proxy
```

For a routine restart, preserve the same readiness order:

```sh
compose --env-file /opt/deploy/energy-mk/.env stop proxy &&
compose --env-file /opt/deploy/energy-mk/.env restart bot &&
compose --env-file /opt/deploy/energy-mk/.env exec -T bot curl --fail --silent --show-error http://127.0.0.1:8080/readyz &&
compose --env-file /opt/deploy/energy-mk/.env up -d --build --no-deps --force-recreate proxy
```

Other operational commands:

```sh
compose --env-file /opt/deploy/energy-mk/.env ps
compose --env-file /opt/deploy/energy-mk/.env logs --tail=100 bot proxy
compose --env-file /opt/deploy/energy-mk/.env stop proxy bot
# Remove service containers/network without deleting persistent data:
compose --env-file /opt/deploy/energy-mk/.env down
```

Do not use `down -v`, remove the bind directory, or run a second database opener
while the bot is live. After confirming the actual bind matches tracked Compose
and the certificate is valid for `localhost`, secure health checks are:

```sh
curl --fail --silent --show-error --resolve localhost:8443:192.168.122.119 https://localhost:8443/healthz
curl --fail --silent --show-error --resolve localhost:8443:192.168.122.119 https://localhost:8443/readyz
```

`/healthz` is liveness (200 while running); `/readyz` returns 200 only when the
database, migrations and component health are ready, otherwise 503 with check
states. Inspect safe bot/proxy logs and fix the actual cause; a live process is
not necessarily ready. The bind directory persists across stop, restart and
ordinary down. The Turso cache is writable inside the image. Backups and restore
are not implemented or verified; persistence and the transition below are not
a backup guarantee.

## Named-profile migration 011: separately authorized rollout

This is a rollout plan, not authorization to operate the existing trial bot.
Obtain separate explicit user authorization naming the existing bot, stopped
database backup, image rebuild, proxy stop/start order, bot and proxy
recreation, restore-based rollback, and any optional trial-account messages
and reversible settings changes, including their restoration. Without it, do
not deploy, access the live database, or generate user messages. Complete the
image and disposable-database preflight before requesting rollout.

Migration `011_named_profiles.sql` is embedded and forward-only: it names
existing profiles `Home`, converts a timed pause to indefinite silence, expires
old menus, and adds per-name and per-scope uniqueness. There is no down
migration. The previous image must never open a database migrated to 011;
image-only rollback is unsupported.

Before mutation, record the actual full running bot and proxy image IDs, check
that each agrees with its Compose image tag, and pin backup tags for both.
Stop if an ID is absent or disagrees. Record the existing database path, backup
directory, token configuration and proxy bind without revealing credentials;
preserve the existing environment, database, TLS and network settings. The
Compose file currently maps `/opt/deploy/energy-mk/data` to `/data` and sets
the database to `/data/energy.db`; confirm the actual deployment matches.
Confirm the approved HTTPS hostname, certificate and actual bind match before
using the health checks below; do not change the bind to make a check pass.

After authorization, from `deploy/` with the `compose` function defined above:

1. Stop the proxy, then the bot, in that order:

   ```sh
   compose --env-file /opt/deploy/energy-mk/.env stop proxy
   compose --env-file /opt/deploy/energy-mk/.env stop bot
   compose --env-file /opt/deploy/energy-mk/.env ps
   ```

   Suspend service managers, timers and other restarters; confirm all bot
   instances and other database openers have exited. Compose status alone
   does not establish exclusive access. Stop if exclusivity is uncertain.
2. With all openers stopped, make a protected, new timestamped backup directory
   under `/opt/deploy/energy-mk-backups/`. Preserve `energy.db` and its
   `energy.db-wal` and `energy.db-shm` sidecars when present as one stopped
   snapshot; record their presence, inventory and metadata. Never overwrite a
   prior backup. Verify integrity and foreign keys on a disposable copy, and
   record users, profiles, intents, deliveries and batches counts, preserved
   configuration, token configuration and proxy bind without exposing secrets.
   Also apply 011 to a separate disposable copy and verify integrity, foreign
   keys, counts, preserved settings and pause history. Keep the original
   backup untouched. Stop if any check fails or a safe copy/check method is
   unavailable; persistence alone is not a verified backup.
3. With the proxy stopped and backup tags pinned, build and force-recreate the
   bot using the approved image; startup applies pending migrations. Wait for
   bot readiness before rebuilding and recreating the proxy:

   ```sh
   compose --env-file /opt/deploy/energy-mk/.env up -d --build --no-deps --force-recreate bot
   compose --env-file /opt/deploy/energy-mk/.env exec -T bot curl --fail --silent --show-error http://127.0.0.1:8080/readyz
   compose --env-file /opt/deploy/energy-mk/.env up -d --build --no-deps --force-recreate proxy
   ```

   Proceed to each command only after the preceding step succeeds and bot
   readiness returns 200. Check HTTPS `/healthz` and `/readyz` using the
   approved certificate-valid address and existing bind, and observe successful
   Telegram `getUpdates` polling in safe logs without sending a user message.
   Re-enable suspended restarters only after verification passes. Perform live
   trial-account smoke messages or settings changes only if separately named
   in the authorization; restore and confirm any changed setting.

On any rollout or rollback failure, including bot or proxy startup, readiness,
or verification failure, stop the proxy first and then the bot. Suspend service
managers, timers, and other restarters; confirm both services and every other
database opener have exited using runtime and host checks, not Compose status
alone. If a stop fails or exclusivity is uncertain, do not proceed. Preserve
the pre-migration snapshot and the current database state, including any
sidecars and partially restored files, without overwriting either. Do not
restart either service or allow automation to restart it before diagnosing the
failure and preserving both states. After diagnosis, make at most one diagnosed
repeat when safe.

Restore-based rollback requires **separate explicit authorization for the
potential loss of all writes since the snapshot**, even if rollout was
authorized. If write status is uncertain, treat it as written. Never start the
previous bot against the migrated database.

After that authorization, stop proxy then bot, suspend all restarters, and
independently establish exclusive access as in steps 1–2. From `deploy/`, select
the actual verified pre-migration snapshot directory and the recorded immutable
image IDs below; these are operator-supplied values, not literal paths or tags.
Verify the snapshot inventory includes `energy.db` and exactly the sidecars
recorded at backup time. Verify the backup on a disposable copy using a
host- and engine-verified integrity and foreign-key procedure. Stop if any
check, identity mapping, image ID, or exclusivity is uncertain.

```sh
compose --env-file /opt/deploy/energy-mk/.env stop proxy
compose --env-file /opt/deploy/energy-mk/.env stop bot
compose --env-file /opt/deploy/energy-mk/.env ps
# Suspend restarters and verify all database openers have exited before continuing.
snapshot=ACTUAL_VERIFIED_PRE_MIGRATION_BACKUP_DIRECTORY
previous_bot_image=RECORDED_FULL_BOT_IMAGE_ID
previous_proxy_image=RECORDED_FULL_PROXY_IMAGE_ID
```

In a private shell, with those values set and exclusive access confirmed, the
following preserves the migrated files in a new protected evidence directory,
then restores the exact snapshot file set. It fails rather than overwriting an
existing evidence directory. Keep the snapshot and evidence until independently
verified and retained according to the operator's policy.

```sh
(
  set -eu
  data=/opt/deploy/energy-mk/data
  umask 077
  test -f "$snapshot/energy.db"
  evidence=$(mktemp -d /opt/deploy/energy-mk-backups/migrated-011.XXXXXXXX)
  printf 'Migrated database evidence: %s\n' "$evidence"
  for name in energy.db energy.db-wal energy.db-shm; do
    if test -e "$data/$name"; then mv -- "$data/$name" "$evidence/$name"; fi
  done
  for name in energy.db energy.db-wal energy.db-shm; do
    if test -e "$snapshot/$name"; then cp -a -- "$snapshot/$name" "$data/$name"; fi
  done
)
```

If any command fails, leave services stopped, preserve both directories and
investigate; do not rerun blindly against a partially restored directory.
Confirm restored inventory and metadata match the recorded snapshot, including
absence of sidecars that were absent from it. Restore the mapped bot UID/GID
ownership and private `:Z` label using the data identity and permission
preflight above; do not assume host UID 10001. Verify integrity and foreign
keys on a disposable copy of the restored files, and confirm the actual
provider honors the mount label before proceeding.

Pin the mutable Compose tags to the recorded previous image IDs, then recreate
without building or pulling. Confirm the tags resolve to those IDs before
starting; stop on mismatch. The previous proxy image must contain the correct
saved configuration.

```sh
podman tag "$previous_bot_image" localhost/energymk:latest
podman tag "$previous_proxy_image" localhost/energymk-proxy:1.27.5
podman image inspect --format '{{.Id}}' localhost/energymk:latest
podman image inspect --format '{{.Id}}' localhost/energymk-proxy:1.27.5
# Compare both displayed IDs with the recorded full IDs before continuing.
compose --env-file /opt/deploy/energy-mk/.env up -d --no-build --no-deps --force-recreate bot
compose --env-file /opt/deploy/energy-mk/.env exec -T bot curl --fail --silent --show-error http://127.0.0.1:8080/readyz
compose --env-file /opt/deploy/energy-mk/.env up -d --no-build --no-deps --force-recreate proxy
```

Proceed to each command only after the previous one succeeds and readiness is
200. Verify HTTPS health with the approved certificate-valid address and actual
bind, and verify polling in safe logs. Restore automation only after verification.
Backup and restore must be verified for the actual host and database engine;
this plan is not evidence that they have been exercised.

## Rollback and recovery constraints

Every rollout, credential change, and migration in this document is subject to
the constraints below, in addition to the specific steps in its own section.
Following a procedure here does not itself authorize a deployment or a restore.

- **Stopped-state backups.** Back up only after every database opener—bot,
  `adminctl`, migration helper, backup job, and any other process or
  container—has exited. Preserve `energy.db` and its present `-wal`/`-shm`
  sidecars as one snapshot in a new protected timestamped directory, verify it
  on a disposable copy, and never overwrite an earlier backup. Compose status
  alone does not establish a stopped state.
- **Pinned rollback images.** Before mutation, record the full running bot and
  proxy image IDs, confirm each agrees with its Compose tag, and pin backup
  tags. Rollback uses those recorded immutable IDs, retagged and recreated
  without building or pulling, and stops on any mismatch or unrecorded ID.
- **Proxy first.** Stop the proxy before the bot, and recreate the proxy only
  after the bot's `/readyz` returns 200. If readiness fails, leave the proxy
  stopped and investigate instead of reopening access.
- **Exclusive database access.** Establish and verify exclusive access before
  any credential change, migration, backup, or restore. Passwords, hashes,
  tokens, TOTP material, and recovery codes are changed only in a one-off
  container that is not `exec`ed into the running bot.
- **No image-only rollback after migrations.** Migration 011 is forward-only.
  Once a database has been migrated, the previous image must never open it;
  image-only rollback is unsupported and must not be claimed as a recovery
  path. Recovery is restore-based, can discard every write made since the
  snapshot, and is a separate decision.
- **Bounded recovery.** On failure, stop the proxy then the bot, hold off all
  restarters, preserve both the pre-change snapshot and the current state, and
  diagnose before acting. Make at most one diagnosed repeat when it is safe; do
  not auto-restart, auto-restore, or rerun blindly against partial state.
- **Explicit operator approval.** Rollout and restore each require separate
  explicit authorization that names the operation; authorization for rollout
  does not authorize a restore, and authorization for a restore does not
  authorize a new rollout. Restore approval must acknowledge the loss of writes
  since the snapshot, and an uncertain write status is treated as written.

## Transition from the old named volume

Do not run the old and new bot at once. Retain the old Compose configuration and
identify its exact runtime and named volume using the old project's Compose
configuration and Podman's volume inspection. If the old volume is not managed
by Podman, stop and establish a separately verified transition; do not assume
Podman can access it. Stop the old service cleanly,
suspend restarters, and verify no process/container has the volume open. Inspect
the stopped volume's complete contents, including database and sidecars, using
a temporary container with the volume mounted read-only. If the source, target,
or exclusive state is uncertain, stop. Prepare the mapped and labeled bind as
above and ensure it is empty; never overwrite existing target data.

Select the exact old Podman volume name from inspection. With all openers
stopped, a built bot image can perform a local copy without downloading a helper
image:

```sh
old_volume=EXACT_OLD_VOLUME_NAME
podman run --rm --network none --user 0:0 \
  -v "$old_volume:/source:ro" \
  -v "/opt/deploy/energy-mk/data:/target:Z" \
  --entrypoint /bin/sh localhost/energymk:latest -c '
    set -eu
    test -z "$(ls -A /target)" || { echo "Target is not empty" >&2; exit 1; }
    ls -la /source
    cp -a /source/. /target/
    ls -la /target'
```

The volume name must be the inspected actual name, not the example placeholder.
Copy the **entire** stopped directory, including hidden files and sidecars.
Check source and destination inventory, sizes and ownership without exposing
contents. Adjust the destination's mapped bot ownership and private labels as
necessary, rerun the non-destructive write preflight, and only then start the
new bot and verify readiness. Never delete or overwrite the old volume. For
rollback, stop the new
bot and proxy, establish exclusivity, and return to the saved old configuration
and retained volume. Writes made after cutover are **not** automatically merged
back: decide how to handle them before rollback. This stopped copy is a
transition, not a tested backup or restore procedure.
