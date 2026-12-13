#!/usr/bin/env bash
# Stage 03 - guarded, resumable stop of the proxy then the bot, with an exclusive-access proof.
#
# Operator-run. This is the guarded-rollout interruption and needs that run's
# explicit authorization. All prerequisites are verified before the first stop:
# a verified candidate build, unchanged env/TLS/policy/migration set, frozen
# container identities, and no supervisor that would restart the stack.
# Stopping is resumable: an already-stopped frozen container stays stopped.
# It never starts anything and never opens the database in place. Before the
# first stop it re-proves that the running bot binary embeds exactly 001-017 and
# that a fresh private copy of the running database passes quick_check with
# exactly that ledger; a drift stops the stage with both services untouched.
#
# Run from any directory:
#   /home/default/projects/energy-mk/deploy/rollout/stage-03-stop-services.sh

set -Eeuo pipefail
SCRIPT_DIR=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
STAGE_COMPONENT=stage03
# shellcheck source=lib.sh
. "$SCRIPT_DIR/lib.sh"
trap rollout_cleanup EXIT

require_cmd podman
require_cmd stat
require_cmd date
require_cmd mktemp
require_cmd fuser
require_cmd lsof
require_cmd grep
require_cmd awk
require_cmd sqlite3
require_cmd python3
require_cmd diff
require_cmd wc
require_cmd tail
require_cmd cp
require_cmd sha256sum
require_cmd go

STAMP=$(date -u +%Y%m%dT%H%M%SZ)
UTC=$(date -u +%Y-%m-%dT%H:%M:%SZ)

cd "$REPO"

step "preflight: prior stages, verified candidate, and frozen identities"
require_state_dir
load_state "$STATE/stage-01.env"
load_state "$STATE/stage-02.env"
[ -n "${BOT_IMAGE_ID:-}" ] && [ -n "${PROXY_IMAGE_ID:-}" ] || fail "stage-01 state is incomplete"
[ -n "${BOT_CONTAINER_ID:-}" ] && [ -n "${PROXY_CONTAINER_ID:-}" ] || fail "stage-01 state has no container IDs"
[ -n "${BOT_PIN:-}" ] && [ -n "${PROXY_PIN:-}" ] || fail "stage-01 has no rollback pins"
[ -n "${ENV_SHA256:-}" ] && [ -n "${TLS_MANIFEST_SHA256:-}" ] || fail "stage-01 has no env/TLS fingerprints"
[ -n "${MIGRATION_SET_SHA256:-}" ] || fail "stage-01 has no migration set fingerprint"
[ -n "${CANDIDATE_IMAGE_ID:-}" ] && [ -n "${CANDIDATE_TAG:-}" ] || fail "stage-02 state is incomplete"
[ "${CANDIDATE_VERIFIED:-}" = 1 ] || fail "stage-02 did not record a verified candidate; do not stop anything"
require_not_root
require_privilege
for c in "$BOT" "$PROXY"; do
  podman container exists "$c" >/dev/null 2>&1 || fail "expected container does not exist: $c"
  status=$(container_status "$c") || fail "cannot read the state of $c"
  case $status in
    running|exited) ;;
    *) fail "$c is in unexpected state '$status'; this stage only accepts running or exited" ;;
  esac
done
[ "$(container_id "$BOT")" = "$BOT_CONTAINER_ID" ] || fail "$BOT container ID changed since stage 01"
[ "$(container_id "$PROXY")" = "$PROXY_CONTAINER_ID" ] || fail "$PROXY container ID changed since stage 01"
[ "$(container_image_id "$BOT")" = "$BOT_IMAGE_ID" ] || fail "$BOT no longer runs the pinned image"
[ "$(container_image_id "$PROXY")" = "$PROXY_IMAGE_ID" ] || fail "$PROXY no longer runs the pinned image"
[ "$(image_id "$CANDIDATE_TAG")" = "$CANDIDATE_IMAGE_ID" ] || fail "candidate tag no longer resolves to the built image"
[ "$(image_id "$BOT_PIN")" = "$BOT_IMAGE_ID" ] || fail "bot rollback pin no longer resolves to the running image"
[ "$(image_id "$PROXY_PIN")" = "$PROXY_IMAGE_ID" ] || fail "proxy rollback pin no longer resolves to the running image"

step "preflight: env, TLS, policy, and migration set unchanged since stage 01"
check_env_and_tls "$ENV_SHA256" "$TLS_MANIFEST_SHA256"
POLICY=$(check_source_policy) || exit 1
now_migrations=$(migration_set_sha) || fail "cannot hash the repository migration set"
[ "$now_migrations" = "$MIGRATION_SET_SHA256" ] ||
  fail "the repository migration set changed since stage 01; refusing to stop"
log "env, TLS fingerprints, policy ($POLICY), and migration set unchanged"

step "preflight: no supervisor would restart the stopped services"
units=$(systemctl --user list-unit-files 2>/dev/null | grep -i energymk || true)
timers=$(systemctl --user list-timers --all --no-pager 2>/dev/null | grep -i energymk || true)
if command -v crontab >/dev/null 2>&1; then
  cron=$(crontab -l 2>/dev/null | grep -i energymk || true)
else
  cron=
  log_debug "crontab is not installed; no per-user crontab supervisor exists"
fi
[ -z "$units$timers$cron" ] ||
  fail "a systemd unit, timer, or crontab entry manages energymk; an explicit stop would not stay stopped"
if [ "$SANDBOX_MODE" -eq 0 ]; then
  if sudo -n test -d /etc/cron.d; then
    system_cron=$(sudo -n grep -Ril energymk /etc/cron.d /etc/crontab 2>/dev/null || true)
    [ -z "$system_cron" ] ||
      fail "a system-wide cron entry manages energymk: $system_cron; an explicit stop would not stay stopped"
  fi
fi
if compgen -G "${HOME:-}/.config/containers/systemd/*energymk*" >/dev/null; then
  fail "a quadlet file manages energymk; an explicit stop would not stay stopped"
fi
for c in "$BOT" "$PROXY"; do
  autoupdate=$(container_label "$c" io.containers.autoupdate)
  [ -z "$autoupdate" ] || fail "$c carries io.containers.autoupdate=$autoupdate; an explicit stop could be undone"
done
if systemctl --user is-enabled podman-restart.service >/dev/null 2>&1; then
  log_warn "REVIEW REQUIRED: podman-restart.service is enabled; a host reboot during the window could restart containers"
fi
priv_test -f "$DATA_DIR/energy.db" || fail "database file is missing or unreadable: $DATA_DIR/energy.db"
log "no energymk supervisor found; database file present"
[ -f "$MANIFEST_TOOL_DIR/main.go" ] ||
  fail "trusted migration manifest helper source is missing: $MANIFEST_TOOL_DIR/main.go (required before the pre-stop baseline)"
step "baseline: running binary and fresh read-only DB copy are still exactly 001-017"
TMP_DIR=$(mktemp -d /tmp/energymk-rollout-stage03.XXXXXXXX) || fail "cannot create a scratch directory"
LIVE_COPY=
verify_running_live_baseline "$TMP_DIR"
log "pre-stop baseline verified; the live ledger is still the pre-018 ledger"

echo
echo "This stage performs the guarded-rollout stop: proxy first, then bot."
echo "A container that is already stopped is left stopped; nothing is restarted."
echo "It will not start either service and does not open the database."

stop_one() {
  local c=$1 cstatus
  if container_running "$c"; then
    podman stop --time 30 "$c" || fail "could not stop $c"
    container_running "$c" && fail "$c is still running after podman stop"
    log "$c stopped"
  else
    cstatus=$(container_status "$c") || fail "cannot read the state of $c"
    [ "$cstatus" = exited ] || fail "$c is not running and not exited (status '$cstatus')"
    log "$c was already stopped (status exited); leaving it stopped"
  fi
}

step "mutation: stop the proxy (if still running)"
stop_one "$PROXY"

step "mutation: stop the bot (if still running)"
stop_one "$BOT"

step "postcondition: both containers are stopped and unchanged"
[ "$(container_status "$PROXY")" = exited ] || fail "$PROXY status is not exited"
[ "$(container_status "$BOT")" = exited ] || fail "$BOT status is not exited"
container_running "$BOT" && fail "$BOT is running again"
container_running "$PROXY" && fail "$PROXY is running again"
[ "$(container_id "$BOT")" = "$BOT_CONTAINER_ID" ] || fail "$BOT container ID changed while stopping"
[ "$(container_id "$PROXY")" = "$PROXY_CONTAINER_ID" ] || fail "$PROXY container ID changed while stopping"
[ "$(container_image_id "$BOT")" = "$BOT_IMAGE_ID" ] || fail "$BOT container image changed while stopping"
[ "$(container_image_id "$PROXY")" = "$PROXY_IMAGE_ID" ] || fail "$PROXY container image changed while stopping"

step "exclusive access: enumerate the database files present after the clean stop"
db_files=(energy.db)
for sidecar in energy.db-wal energy.db-shm; do
  if priv_test -e "$DATA_DIR/$sidecar"; then
    db_files+=("$sidecar")
  fi
done
priv_test -f "$DATA_DIR/energy.db" || fail "energy.db disappeared after the stop"
log "present: ${db_files[*]}"

step "exclusive access: fuser (mandatory), lsof, and a descriptor scan"
require_exclusive "${db_files[@]}"

step "exclusive access: no other running container mounts the data directory"
while IFS= read -r c; do
  [ -n "$c" ] || continue
  mounts=$(container_mounts "$c") || fail "cannot read the mounts of running container $c"
  if grep -Fxq -- "$DATA_DIR" <<<"$mounts"; then
    fail "running container $c also mounts $DATA_DIR"
  fi
done <<<"$(podman ps --format '{{.Names}}')"

db_words=()
for f in "${db_files[@]}"; do db_words+=("$(q "$f")"); done
save_state "$STATE/stage-03.env" \
  "STAGE03_STAMP=$(q "$STAMP")" \
  "STOPPED_AT=$(q "$UTC")" \
  "DB_FILES=(${db_words[*]})"

echo
echo "STAGE 3 RESULT: proxy and bot stopped; no process holds the database files."
echo "  proxy:     $PROXY stopped (image $PROXY_IMAGE_ID)"
echo "  bot:       $BOT stopped (image $BOT_IMAGE_ID)"
echo "  db files:  ${db_files[*]}"
echo "  proofs:    fuser -v (no output, rc 1, no stderr), lsof (no match), /proc device:inode scan (no hit)"
echo "  state:     $STATE/stage-03.env"
echo "Do not start anything by hand. Next (after the controller verifies this output): stage-04-stopped-state-backup.sh"
