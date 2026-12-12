# ДнЕМ compound-warning parser update

Scope: ship the bot image that recognizes both the verified
`<div class="note bad">` applicability warning and the explicit
`<div class="note wait">` emergency-cancellation notice.

This update adds **no database migration**. The live ledger and repository both
contain 16 migrations (`001`–`016`), so no stopped-state backup is repeated. Credentials, database,
profiles and TLS are not modified.

## One command

```sh
/home/default/projects/energy-mk/deploy/update-bot-dnem-warning.sh
```

## What it reuses

The wrapper delegates to `deploy/update-bot.sh --yes`, the existing no-migration
bot updater. That script:

- runs read-only preflight checks (rootless Podman, Compose contract, env and
  TLS presence, health/HTTPS, local base images);
- compares the running and newly built bot binaries' embedded migration names
  and SHA-256 bodies with `internal/store/migrations` and **refuses if any
  migration is pending**;
- pins the running bot and proxy image IDs under rollback tags;
- builds the candidate without pulling and without stopping services;
- recreates only the bot, restarts the existing proxy to refresh the dynamic
  bot IP, and verifies certificate-validated HTTPS health and readiness.

It never opens the database, creates a backup, pulls an image, restores, or
rolls back automatically.

## If a migration is pending

The updater stops before mutation. Do not bypass it and do not reuse this
wrapper for a migration rollout; use the guarded migration rollout procedure
instead (a verified stopped-state backup is mandatory before any migration).

## Verification after the update

The script prints the new bot image/container ID, rollback pins, and HTTPS
health/readiness. Natural ДнЕМ acceptance remains pending until a fresh page
with the approved compound warning is fetched and the scoped unknown behavior
is observed. Do not inject events or force alerts.
