# notification-decisions-auditable — guarded rollout stages

Change: `notification-decisions-auditable` (OpenSpec store `energy-mk`, repo
`/home/default/projects/energy-mk`).

Scope: deploy the bot image that embeds migrations **018–021** to the local
rootless Podman Compose deployment, then recreate the existing proxy so nginx
re-resolves the new bot container IP.

Status: **prepared, not executed.** Nothing here was built, stopped, started,
retagged, recreated, migrated, or restored. The only actions taken were
read-only inspection, `bash -n`, and an offline mocked guard suite.

These scripts are **operator-run** in the operator's own terminal. Running a
stage is that stage's authorization. Do not run a stage until the controller
has verified the previous stage's output. Never run Stage 03–06 without the
explicit authorization for this rollout.

No stage edits `deploy/`, Go code, the OpenSpec store,
`/opt/deploy/energy-mk/.env`, TLS material, or the live database. No stage
performs an automatic rollback. `ENERGYMK_SCHEDULE_SOURCE` is verified
(`official-miyinvertor`), never edited. These tracked scripts and their state
live under `deploy/rollout/`; the image Dockerfile copies only `cmd/` and
`internal/`, so neither the scripts nor their state enter the image.

## Exact command per stage

```sh
/home/default/projects/energy-mk/deploy/rollout/stage-01-pin-running-images.sh
/home/default/projects/energy-mk/deploy/rollout/stage-02-build-candidate-image.sh
# STOP: controller verifies stage 02 first.
/home/default/projects/energy-mk/deploy/rollout/stage-03-stop-services.sh
# STOP: controller verifies stage 03 first (services must stay stopped).
/home/default/projects/energy-mk/deploy/rollout/stage-04-stopped-state-backup.sh
# STOP: controller verifies the verified marker first.
/home/default/projects/energy-mk/deploy/rollout/stage-05-start-new-bot.sh
# STOP: controller verifies stage 05 first (proxy still stopped).
/home/default/projects/energy-mk/deploy/rollout/stage-06-restore-proxy.sh
```

Shared state: `deploy/rollout/state/`
(directory 0700, files 0600, `%q`-quoted). Stage 01 refuses to run if
`state/stage-01.env` already exists; use a fresh copy of the directory for a new
attempt. Later stages reject a missing, symlinked, wrongly-owned, or
wrongly-permissioned state path/file.

Optional diagnostics: `ENERGYMK_STAGE_LOG_LEVEL=debug` (default `info`). Never
required for a rollout.

| Stage | Mutation | Never does |
|---|---|---|
| 01 | proves both compose services serve; proves the running bot binary embeds exactly 001–017 and a fresh read-only DB copy has ledger exactly 001–017; tags the immutable running bot/proxy image IDs as `…:rollback-notify-<stamp>`; records readyz, env/TLS fingerprints, source policy, migration-set digest, free space | stop, start, build, pull, DB write |
| 02 | accepts only a stage-01 baseline that has not changed, requires the helper, verifier, and local base images, checks the 256 MiB pre-build free-space guard and a build-context digest before/after, then builds a **fresh unique** `localhost/energymk:candidate-notify-<stage-01 stamp>` with `--pull=never`; extracts the binary without running it, requires exactly **21** embedded migrations and proves the exact filename→body mapping with `migration-manifest -check` (the Python verifier is supplementary). An existing candidate tag is refused, so a prior unproven candidate is never silently reused | move `:latest`, stop/start, pull, DB access |
| 03 | verifies stage-01+02 state, candidate verification, env/TLS/policy/migration-set, frozen container IDs, and no supervisor; **re-verifies the running binary and a fresh DB copy are still 001–017 before the first stop**; then stops proxy → bot (resumable) and proves exclusive DB access (fuser, lsof with FUSE-warning pair filter, `/proc` device:inode scan) | start anything, open the DB in place, delete data |
| 04 | creates `/opt/deploy/energy-mk/backups/pre-notifications-<stamp>` (root 0700), copies DB plus present WAL/SHM with `cp -a`, pins the stopped bot image as `…:backup-pre-notifications-<stamp>`, verifies a disposable copy: integrity/quick/FK, exact **001–017** ledger, **018–021 absent**, 7 history tables present; `.verified` is the last write | start anything, open the live DB in place, restore |
| 05 | requires `BACKUP_VERIFIED=1`, marker, verification fields, checksums, digest/migration-set/env/TLS/policy, full 21-migration candidate check, and the 001–017 backup ledger; requires the live stopped DB and sidecars to be byte-identical to the verified backup and exclusively held; **writes a durable start intent (`state/stage-05.intent`) before promotion**, promotes `:latest`, starts **only the bot**, bounded `/readyz`, fatal-log scan, then live-copy ledger **001–021** + schema checks. An interrupted run resumes from the intent: a running candidate is verified without recreate, a stopped bot with unchanged DB reuses the original UTC; drift forces a separately authorized restore | build, pull, start the proxy, open the live DB in place, auto-rollback, second compose start |
| 06 | recreates **only** the proxy on the frozen image; verifies baked config, IP/bind/trust CIDR/DNS, CA-verified HTTPS (never `-k`), env/TLS, and that **the currently selected source in every enabled region** has a post-stage-05 `source_health` success; source attempts, inactive/stale/failed health, another region's health, or pre-boundary success do not satisfy the gate | build, pull, restart the bot, open the live DB in place, use `-k` |

## Why stages 03–05 are mandatory

The **read-only root evidence collected earlier** is the live baseline: the
running bot binary embeds exactly **001–017**, a sampled live DB copy has
`quick_check=ok` and a ledger of exactly **001–017**, while the repository has
**001–021**. Stage 01 re-proves that baseline and refuses before pinning if it
has drifted; Stage 03 re-proves it again before the first stop. Migration 021
reshapes `deliveries` (drop/rename `terminal_description_version`, adds
`digest_no_net_changes`). There are no down migrations. Once the new binary
starts, it applies 018–021. **Image-only rollback is forbidden**: the old binary
does not know the new schema and data changes are not reverted by retagging.

The Stage 04 backup is the recovery proof: it is a stopped-state exclusive copy
verified on a disposable copy (integrity/quick/FK, exact 001–017 ledger,
018–021 absent) and sealed by its `.verified` marker.

Recovery after a Stage 05 start is **restore-based** and needs separate explicit
authorization:

1. Stop the bot and proxy (a new, separately authorized stop; do not reuse a
   stage script as a rollback).
2. Restore the Stage 04 stopped-state backup (`pre-notifications-<stamp>`:
   `energy.db` plus any `-wal`/`-shm`, verified by its `SHA256SUMS`) over
   `/opt/deploy/energy-mk/data`, preserving ownership and mode.
3. Start the **old pinned bot image** (`…:rollback-notify-<stamp>` /
   `…:backup-pre-notifications-<stamp>`), not the candidate.
4. Recreate the proxy so it resolves the restored bot IP, then verify health.

Do not improvise a destructive rollback inside a stage. A failure after
Stage 05 begins means migrations may already have applied.

## Preflight evidence used to prepare these stages (read-only, earlier)

- Rootless Podman Compose project `deploy`; `deploy_bot_1` healthy and
  `deploy_proxy_1` running; `:latest` bot and `:1.27.5` proxy both pinned to the
  observed image IDs; restart `unless-stopped`; no `io.containers.autoupdate`.
- Live sampled DB copy: `quick_check=ok`, ledger exactly `001`–`017`; running
  binary embeds exactly 001–017; repository has 21 migrations ending
  `021_digest_no_net_changes.sql`. Any existing candidate image from an earlier
  attempt is **unproven** and is not reused; Stage 02 requires a fresh unique
  candidate tag.
- `.env` mode 0600; data 0700; TLS 0700 with 0600 files; readiness
  `status ready`, migrations ok, database ok; CA-verified HTTPS healthy.
- No systemd/user unit, timer, crontab, quadlet, or autoupdate supervises the
  stack. Stage 03 still rechecks and fails closed if one appears.
- Backups root `/opt/deploy/energy-mk/backups` is root:root 0700; existing
  backups are left untouched.
- The repository `deploy/docker-compose.yml` is authoritative; the host copy is
  stale and is not used.
- The shared helpers `deploy/tools/verify_embedded_migrations.py` (supplementary) and `deploy/tools/migration-manifest` (exact name→body proof) are present; Stage 02 refuses to build without both, and Stage 05 re-proves the candidate binary before promotion. The helper source tree and the built helper binary are hashed before and after use.

## Validation performed for this preparation

- `bash -n` on `lib.sh`, all six stage scripts, and
  `deploy/tools/notification-rollout-stage-test.sh`: OK.
- Offline mocked suite (`deploy/tools/notification-rollout-stage-test.sh`):
  **93 passed, 0 failed**, exit 0 (plus the suite's own `bash -n` line). It runs
  every stage under `ENERGYMK_ROLLOUT_SANDBOX=/tmp/energymk-rollout-test.*`
  with local `podman` and `go` stubs and throwaway repo/env/TLS/DB trees; each
  run registers its trees in a run-scoped list and removes exactly those on
  exit. No real `go build`, image, container, network, database, env file, TLS
  material, or live resource is touched. Cases cover: sandbox refusal; stale
  stage-01 state; migration-set drift; verifier failure; exact `-check`
  invocation for the 001–017 baseline and the candidate; `-check` failure at
  stages 01, 02, 03, and 05 blocking pins, candidate persistence, the first
  stop, and promotion while the bot and proxy stay untouched; baseline ledger
  mismatch (stages 01 and 03); wrong candidate ID; stopped-state ledger/WAL
  drift; backup marker missing; final state persistence failure; env drift
  before start; readiness timeout; proxy start failure; live DB byte/WAL drift
  before promotion; durable start-intent content, boundary, and resume reuse;
  missing or inconsistent start intent; Stage 06 post-boundary ingestion gates
  (wrong-region, inactive, attempt-only, stale, failed, pre-boundary); Stage 06
  proxy wrong-image and unchanged-container-ID refusals; and the resumed
  stopped-candidate path including its DB-drift refusal.
- `shellcheck` is not installed on this host; only `bash -n` static checking.
- Helper source-tree hashing was checked directly as well: a relocated copy of
  the helper tree keeps the same digest, and adding a nested source file
  changes it.

## Migration proof: exact mapping, supplementary verifier, helper integrity

Three separate layers, in order of authority:

1. **Exact filename→body mapping (authoritative).**
   `deploy/tools/migration-manifest -check DIR BINARY` reads the `//go:embed`
   table from the stripped ELF binary, hashes exactly the stored bytes per
   embedded name, and exits 0 only when the embedded set under the prefix
   exactly equals the `.sql` files in `DIR` and every SHA-256 matches. It never
   executes the binary or opens a database. Stages 01 and 03 run it against the
   extracted running bot binary and the 001–017 repository subset; Stages 02
   and 05 run it against the candidate binary and the 001–021 repository
   migrations. Any failure aborts the stage before its mutation.
2. **Supplementary Python verifier.**
   `python3 deploy/tools/verify_embedded_migrations.py --binary FILE
   --migration-dir DIR --expected-count N` proves only the name set, the count,
   and verbatim body presence; it cannot prove which body belongs to which
   name. Stages 02 and 05 require it to pass (and `lib.sh` fails closed with
   "does not embed exactly" when it does not), but its success is **not** the
   mapping proof.
3. **Helper source and build integrity.** `lib.sh` hashes the complete
   `deploy/tools/migration-manifest` source tree — every regular file, sorted
   relative path plus per-file SHA-256 — before the build, re-hashes it after
   the build and before/after every `-check`, and hashes the built helper
   binary and re-hashes it before each use. Any change in the source tree or
   helper binary aborts. The tree hash covers nested and extra files, not only
   `main.go` (today the tree is the single `main.go`); the exact digest is
   reported in the stage log and must not be hardcoded. The build is
   `GOTOOLCHAIN=local CGO_ENABLED=0 go build -trimpath -buildvcs=false` into a
   private scratch directory after the local Go version is checked against
   `go.mod`.

## Controller verification checklist (read-only)

State files are 0600 and `%q`-quoted; sourcing them in a shell is safe. Verify
reported IDs/digests yourself with `podman inspect/image inspect`, `stat`,
`sha256sum`, `/readyz`, and a `/tmp` DB copy. Never stop/start/retag/build or
open the live DB while verifying.

After each stage, confirm at minimum:

- **01**: bot/proxy container IDs and image IDs match the report; both pins
  resolve; `:latest` and `:1.27.5` still point at the running images; env/TLS
  digests unchanged; both services still serving.
- **02**: candidate tag resolves to a new image ID different from the old bot;
  `:latest` unchanged; both services still running; candidate verification
  reported exactly 21 migrations.
- **03**: both containers `exited`, same container IDs and images; fuser/lsof
  clean; state records the present DB files.
- **04**: `.verified` exists; `verification.txt` has `ledger_count=17`,
  `ledger_highest=017_source_fetch_history.sql`, `notification_tables=0`,
  `migration_021_applied=0`; `sha256sum -c` passes in the backup; backup tag
  points at the old bot image.
- **05**: bot runs the candidate; proxy still `exited`; `/readyz` ready;
  live-copy ledger exactly 001–021; 6 notification tables; 021 catalogue row
  `digest_no_net_changes` present; `.env` unchanged; `state/stage-05.intent`
  exists and its `STAGE05_INTENT_UTC` equals the reported
  `STAGE05_STARTED_UTC` (`STAGE05_RESUMED=0` on first start, `=1` on resume
  with the same original UTC and no second bot compose).
- **06**: proxy recreated on the frozen image; IP `172.29.99.2`, bind
  `192.168.122.119:8443`; trust CIDR `172.29.99.2/32`; CA-verified `/healthz`
  and `/readyz`; every **enabled** region's **currently selected** source has a
  `source_health` success strictly after `STAGE05_STARTED_UTC`. Source attempts,
  inactive/stale/failed health, another region's health, and pre-boundary
  success do not satisfy the gate.

Readiness and HTTPS are start gates only; they do not prove alert delivery.
