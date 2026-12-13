#!/usr/bin/env bash
# Stage 01 - pin the exact running bot/proxy image IDs and record a fresh baseline.
#
# Operator-run. It never stops, starts, builds, pulls, or recreates a service.
# It copies the database read-only into a private directory, never opens it in
# place. It proves the two compose services are serving, proves the running bot
# binary embeds exactly migrations 001-017 and the running DB ledger is exactly
# 001-017, records their immutable image IDs under unique rollback tags derived
# from those IDs, and freezes the non-secret env/TLS fingerprints plus the
# build inputs used by later stages.
#
# Run from any directory:
#   /home/default/projects/energy-mk/deploy/rollout/stage-01-pin-running-images.sh

set -Eeuo pipefail
SCRIPT_DIR=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
STAGE_COMPONENT=stage01
# shellcheck source=lib.sh
. "$SCRIPT_DIR/lib.sh"
trap rollout_cleanup EXIT

require_cmd podman
require_cmd stat
require_cmd date
require_cmd mktemp
require_cmd df
require_cmd awk
require_cmd find
require_cmd sort
require_cmd xargs
require_cmd sha256sum
require_cmd tr
require_cmd timeout
require_cmd sqlite3
require_cmd python3
require_cmd diff
require_cmd wc
require_cmd tail
require_cmd cp
require_cmd go

STAMP=$(date -u +%Y%m%dT%H%M%SZ)
UTC=$(date -u +%Y-%m-%dT%H:%M:%SZ)
BOT_PIN="localhost/energymk:rollback-notify-$STAMP"
PROXY_PIN="localhost/energymk-proxy:rollback-notify-$STAMP"
SPACE_MIN=$((128 * 1024 * 1024))

cd "$REPO"

step "preflight: identity, repository, and protected inputs"
require_not_root
[ -d "$REPO" ] && [ -d "$DEPLOY" ] || fail "repository or deploy directory is missing"
[ -f "$ENV_FILE" ] && [ -r "$ENV_FILE" ] || fail "env file is missing or unreadable: $ENV_FILE (values are never printed)"
[ "$(stat -c '%a' "$ENV_FILE")" = 600 ] || fail "env file mode is not 0600: $ENV_FILE"
[ -d "$TLS_DIR" ] || fail "TLS directory is missing: $TLS_DIR"
[ "$(stat -c '%a' "$TLS_DIR")" = 700 ] || fail "TLS directory mode is not 0700: $TLS_DIR"
tls_files=$(find "$TLS_DIR" -maxdepth 1 -type f | wc -l | tr -d ' ')
[ "$tls_files" -ge 2 ] || fail "TLS directory holds fewer than two files: $TLS_DIR"
[ "$(podman info --format '{{.Host.Security.Rootless}}' 2>/dev/null)" = true ] ||
  fail "podman is not running rootless"
log "podman $(podman --version | awk '{print $3}'), repo $REPO"

step "preflight: compose containers are the expected running services"
for c in "$BOT" "$PROXY"; do
  podman container exists "$c" >/dev/null 2>&1 || fail "expected container does not exist: $c"
  container_running "$c" || fail "$c is not running"
done
[ "$(container_label "$BOT" com.docker.compose.project)" = "$PROJECT" ] ||
  fail "$BOT is not in compose project $PROJECT"
[ "$(container_label "$BOT" com.docker.compose.service)" = bot ] || fail "$BOT is not the compose bot service"
[ "$(container_label "$PROXY" com.docker.compose.project)" = "$PROJECT" ] ||
  fail "$PROXY is not in compose project $PROJECT"
[ "$(container_label "$PROXY" com.docker.compose.service)" = proxy ] ||
  fail "$PROXY is not the compose proxy service"

BOT_CONTAINER_ID=$(container_id "$BOT") || fail "cannot read the bot container ID"
PROXY_CONTAINER_ID=$(container_id "$PROXY") || fail "cannot read the proxy container ID"
BOT_ID=$(container_image_id "$BOT") || fail "cannot read the bot image ID"
PROXY_ID=$(container_image_id "$PROXY") || fail "cannot read the proxy image ID"
[ -n "$BOT_ID" ] && [ -n "$PROXY_ID" ] || fail "empty container image ID"
BOT_IMAGE_ID=$BOT_ID
PROXY_IMAGE_ID=$PROXY_ID

step "preflight: mutable references already resolve to the running images"
[ "$(image_id "$BOT_IMAGE_REF")" = "$BOT_ID" ] ||
  fail "$BOT_IMAGE_REF does not resolve to the running bot image; refusing to pin an ambiguous reference"
[ "$(image_id "$PROXY_IMAGE_REF")" = "$PROXY_ID" ] ||
  fail "$PROXY_IMAGE_REF does not resolve to the running proxy image"
log "bot:   $BOT container $BOT_CONTAINER_ID image $BOT_ID"
log "proxy: $PROXY container $PROXY_CONTAINER_ID image $PROXY_ID"

step "preflight: source policy and build-input migration set"
POLICY=$(check_source_policy) || exit 1
require_candidate_ledger_files
[ -f "$MANIFEST_TOOL_DIR/main.go" ] ||
  fail "trusted migration manifest helper source is missing: $MANIFEST_TOOL_DIR/main.go (required before the baseline check)"
MIGRATION_SET_SHA256=$(migration_set_sha) || fail "cannot hash the repository migration set"
[ -n "$MIGRATION_SET_SHA256" ] || fail "empty migration set fingerprint"
log "source policy: $POLICY (verified, not edited)"
log "repository migrations: $EXPECTED_CANDIDATE_COUNT files ending $EXPECTED_CANDIDATE_HIGHEST; set sha256 $MIGRATION_SET_SHA256"
step "baseline: the running binary and a fresh read-only DB copy are exactly 001-017"
TMP_DIR=$(mktemp -d /tmp/energymk-rollout-stage01.XXXXXXXX) || fail "cannot create a scratch directory"
LIVE_COPY=
verify_running_live_baseline "$TMP_DIR"
log "running bot embeds 001-017; fresh DB copy quick_check=ok and ledger exactly 001-017"

step "preflight: service readiness baseline"
wait_ready "$BOT" "$READY_TIMEOUT"
log "bot readyz: $READY_BODY"

step "preflight: state directory"
refuse_existing_state "$STATE/stage-01.env"
if [ -e "$STATE" ]; then
  [ -d "$STATE" ] && [ ! -L "$STATE" ] || fail "state path is not a real directory: $STATE"
  [ "$(stat -c '%u:%a' "$STATE")" = "$(id -u):700" ] ||
    fail "state directory must be owned by $(id -u) with mode 0700: $STATE"
else
  mkdir -p -- "$STATE" || fail "cannot create state directory: $STATE"
  chmod 700 -- "$STATE" || fail "cannot set state directory mode: $STATE"
fi

step "preflight: protected fingerprints, pin tags, and free space"
ENV_SHA256=$(sha256sum "$ENV_FILE" | awk '{print $1}') || fail "cannot hash the env file"
[ -n "$ENV_SHA256" ] || fail "empty env fingerprint"
TLS_MANIFEST_SHA256=$(tls_digest) || fail "cannot hash the TLS file set"
[ -n "$TLS_MANIFEST_SHA256" ] || fail "empty TLS fingerprint"
FREE_BYTES_ROOT=$(free_bytes /) || fail "cannot read free space for /"
FREE_BYTES_OPT=$(free_bytes /opt) || fail "cannot read free space for /opt"
for n in "$FREE_BYTES_ROOT" "$FREE_BYTES_OPT"; do
  case $n in ''|*[!0-9]*) fail "free-space value is not numeric: '$n'" ;; esac
done
for pin in "$BOT_PIN" "$PROXY_PIN"; do
  if podman image exists "$pin" >/dev/null 2>&1; then
    fail "pin tag already exists: $pin"
  fi
done
log "env sha256: $ENV_SHA256"
log "tls files:  $tls_files, manifest sha256: $TLS_MANIFEST_SHA256"
log "free space: / $((FREE_BYTES_ROOT / 1048576)) MiB, /opt $((FREE_BYTES_OPT / 1048576)) MiB"
if [ "$FREE_BYTES_ROOT" -lt "$SPACE_MIN" ]; then
  log_warn "free space is below the 128 MiB stage-02 guard; the build will refuse to start"
fi

step "mutation: tag the immutable running image IDs for rollback"
podman tag "$BOT_ID" "$BOT_PIN" || fail "could not tag the bot image"
podman tag "$PROXY_ID" "$PROXY_PIN" || fail "could not tag the proxy image"

step "postcondition: pins resolve to the observed IDs and services are untouched"
pinned_bot=$(image_id "$BOT_PIN") || fail "cannot resolve $BOT_PIN"
pinned_proxy=$(image_id "$PROXY_PIN") || fail "cannot resolve $PROXY_PIN"
[ "$pinned_bot" = "$BOT_ID" ] || fail "$BOT_PIN resolves to $pinned_bot, expected $BOT_ID"
[ "$pinned_proxy" = "$PROXY_ID" ] || fail "$PROXY_PIN resolves to $pinned_proxy, expected $PROXY_ID"
[ "$(image_id "$BOT_IMAGE_REF")" = "$BOT_ID" ] || fail "$BOT_IMAGE_REF changed during pinning"
[ "$(image_id "$PROXY_IMAGE_REF")" = "$PROXY_ID" ] || fail "$PROXY_IMAGE_REF changed during pinning"
[ "$(container_image_id "$BOT")" = "$BOT_ID" ] || fail "the running bot image changed during pinning"
[ "$(container_image_id "$PROXY")" = "$PROXY_ID" ] || fail "the running proxy image changed during pinning"
container_running "$BOT" || fail "$BOT is no longer running"
container_running "$PROXY" || fail "$PROXY is no longer running"

save_state "$STATE/stage-01.env" \
  "STAGE01_STAMP=$(q "$STAMP")" \
  "STAGE01_UTC=$(q "$UTC")" \
  "REPO=$(q "$REPO")" \
  "BOT_CONTAINER=$(q "$BOT")" \
  "PROXY_CONTAINER=$(q "$PROXY")" \
  "BOT_CONTAINER_ID=$(q "$BOT_CONTAINER_ID")" \
  "PROXY_CONTAINER_ID=$(q "$PROXY_CONTAINER_ID")" \
  "BOT_IMAGE_REF=$(q "$BOT_IMAGE_REF")" \
  "PROXY_IMAGE_REF=$(q "$PROXY_IMAGE_REF")" \
  "BOT_IMAGE_ID=$(q "$BOT_ID")" \
  "PROXY_IMAGE_ID=$(q "$PROXY_ID")" \
  "BOT_PIN=$(q "$BOT_PIN")" \
  "PROXY_PIN=$(q "$PROXY_PIN")" \
  "ENV_SHA256=$(q "$ENV_SHA256")" \
  "TLS_MANIFEST_SHA256=$(q "$TLS_MANIFEST_SHA256")" \
  "SOURCE_POLICY=$(q "$POLICY")" \
  "MIGRATION_SET_SHA256=$(q "$MIGRATION_SET_SHA256")" \
  "EXPECTED_LIVE_LEDGER_COUNT=$(q "$EXPECTED_LIVE_LEDGER_COUNT")" \
  "EXPECTED_CANDIDATE_COUNT=$(q "$EXPECTED_CANDIDATE_COUNT")" \
  "FREE_BYTES_ROOT=$(q "$FREE_BYTES_ROOT")" \
  "FREE_BYTES_OPT=$(q "$FREE_BYTES_OPT")"

echo
echo "STAGE 1 RESULT: running images pinned and baseline recorded; nothing was stopped, started, built, pulled, or opened."
echo "  bot:        $BOT container $BOT_CONTAINER_ID image $BOT_ID"
echo "  bot pin:    $BOT_PIN -> $pinned_bot"
echo "  proxy:      $PROXY container $PROXY_CONTAINER_ID image $PROXY_ID"
echo "  proxy pin:  $PROXY_PIN -> $pinned_proxy"
echo "  env sha256: $ENV_SHA256"
echo "  tls sha256: $TLS_MANIFEST_SHA256"
echo "  policy:     $POLICY (not edited)"
echo "  migrations: repository $EXPECTED_CANDIDATE_COUNT files, set sha256 $MIGRATION_SET_SHA256"
echo "  readyz:     $READY_BODY"
echo "  state:      $STATE/stage-01.env"
echo
echo "Both services are still serving. Next (after the controller verifies this output): stage-02-build-candidate-image.sh"
