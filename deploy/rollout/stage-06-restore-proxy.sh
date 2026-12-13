#!/usr/bin/env bash
# Stage 06 - recreate the proxy on its frozen image and verify the rollout.
#
# Operator-run. Recreates only the proxy from the already-present pinned proxy
# image (no build, no pull, no bot change), so nginx re-resolves the new bot IP.
# It verifies the proxy IP, port binding, bot trust CIDR, name resolution, the
# baked nginx config, and certificate-validated HTTPS /healthz and /readyz
# (-k is never used). Finally it proves active-source ingestion advances after
# the rollout by sampling a read-only database copy within a bounded window.
# No automatic rollback. Any failure after stage 05 started the candidate means
# migrations may already have applied; image-only rollback is forbidden.
#
# Run from any directory:
#   /home/default/projects/energy-mk/deploy/rollout/stage-06-restore-proxy.sh

set -Eeuo pipefail
SCRIPT_DIR=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
STAGE_COMPONENT=stage06
# shellcheck source=lib.sh
. "$SCRIPT_DIR/lib.sh"
trap rollout_cleanup EXIT

require_cmd podman
require_cmd stat
require_cmd date
require_cmd mktemp
require_cmd curl
require_cmd ip
require_cmd getent
require_cmd timeout
require_cmd sha256sum
require_cmd find
require_cmd sort
require_cmd xargs
require_cmd awk
require_cmd grep
require_cmd cmp
require_cmd sqlite3

STAMP=$(date -u +%Y%m%dT%H%M%SZ)
PROXY_CONFIG=/etc/nginx/conf.d/default.conf
EXPECTED_PROXY_IP=172.29.99.2
EXPECTED_NETWORK=deploy_private
EXPECTED_SUBNET=172.29.99.0/24
EXPECTED_HOST_IP=192.168.122.119
EXPECTED_BIND=192.168.122.119:8443
INGESTION_TIMEOUT=300
if [ "$SANDBOX_MODE" -eq 1 ]; then
  INGESTION_TIMEOUT=${ENERGYMK_STAGE_INGESTION_TIMEOUT:-3}
fi
LIVE_COPY=

https_get() {
  timeout --kill-after=2 15 curl --fail --silent --show-error --connect-timeout 3 --max-time 10 \
    --cacert "$TLS_CA" "$ENDPOINT$1"
}

sample_ingestion() { # prints "region|selected-source|ok|<newest last_success_at>" per enabled region
  refresh_live_copy || return 1
  local db=$LIVE_COPY/energy.db out
  out=$(printf '%s\n' "
WITH selected AS (
  SELECT r.id AS region_id,
    COALESCE((SELECT a.source_id FROM source_activation a WHERE a.region_id = r.id),
             (SELECT a.source_id FROM source_activation a WHERE a.region_id = '')) AS source_id
  FROM regions r WHERE r.enabled = 1
)
SELECT s.region_id || '|' || COALESCE(s.source_id, '(none)') || '|' ||
  CASE WHEN s.source_id IS NOT NULL AND EXISTS (
    SELECT 1 FROM source_health h
    WHERE h.region_id = s.region_id AND h.source_id = s.source_id
      AND h.enabled = 1 AND h.incompatible = 0 AND h.stale = 0
      AND h.consecutive_failures = 0
      AND h.last_success_at IS NOT NULL
      AND julianday(h.last_success_at) IS NOT NULL
      AND julianday(h.last_success_at) > julianday('$STAGE05_STARTED_UTC')
  ) THEN 1 ELSE 0 END || '|' ||
  COALESCE((SELECT h.last_success_at FROM source_health h
            WHERE h.region_id = s.region_id AND h.source_id = s.source_id
              AND h.enabled = 1 AND h.incompatible = 0 AND h.stale = 0
              AND h.consecutive_failures = 0
              AND h.last_success_at IS NOT NULL
              AND julianday(h.last_success_at) IS NOT NULL
              AND julianday(h.last_success_at) > julianday('$STAGE05_STARTED_UTC')
            ORDER BY julianday(h.last_success_at) DESC LIMIT 1), '')
FROM selected s ORDER BY s.region_id;" |
    timeout 300 sqlite3 -batch -bail "$db") || out=
  rm -rf -- "$LIVE_COPY" >/dev/null 2>&1 || priv rm -rf -- "$LIVE_COPY" >/dev/null 2>&1 || true
  LIVE_COPY=
  [ -n "$out" ] || return 1
  printf '%s\n' "$out"
}

step "preflight: prior stages, running bot, frozen proxy"
require_state_dir
load_state "$STATE/stage-01.env"
load_state "$STATE/stage-02.env"
load_state "$STATE/stage-04.env"
load_state "$STATE/stage-05.env"
[ -n "${PROXY_IMAGE_ID:-}" ] && [ -n "${PROXY_PIN:-}" ] || fail "stage-01 state is incomplete"
[ -n "${BOT_IMAGE_ID:-}" ] && [ -n "${BOT_PIN:-}" ] || fail "stage-01 state is incomplete"
[ -n "${PROXY_CONTAINER_ID:-}" ] || fail "stage-01 state has no proxy container ID"
[ -n "${ENV_SHA256:-}" ] && [ -n "${TLS_MANIFEST_SHA256:-}" ] || fail "stage-01 has no env/TLS fingerprints"
[ "${BACKUP_VERIFIED:-}" = 1 ] || fail "stage-04 verified backup state is incomplete"
[ -n "${NEW_BOT_CONTAINER_ID:-}" ] && [ -n "${NEW_BOT_IMAGE_ID:-}" ] || fail "stage-05 state is incomplete"
[ -n "${CANDIDATE_TAG:-}" ] && [ -n "${CANDIDATE_IMAGE_ID:-}" ] || fail "stage-02 state is incomplete"
[ "$CANDIDATE_IMAGE_ID" = "$NEW_BOT_IMAGE_ID" ] ||
  fail "stage-05 bot image $NEW_BOT_IMAGE_ID is not the stage-02 candidate $CANDIDATE_IMAGE_ID"
[ "$(image_id "$CANDIDATE_TAG")" = "$CANDIDATE_IMAGE_ID" ] ||
  fail "candidate tag no longer resolves to the built candidate image"
[ -n "${STAGE05_STARTED_UTC:-}" ] || fail "stage-05 state has no STAGE05_STARTED_UTC marker"
[[ $STAGE05_STARTED_UTC =~ ^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}Z$ ]] ||
  fail "stage-05 STAGE05_STARTED_UTC is not an RFC3339 UTC-second timestamp: $STAGE05_STARTED_UTC"
date -u -d "$STAGE05_STARTED_UTC" +%Y-%m-%dT%H:%M:%SZ >/dev/null 2>&1 ||
  fail "stage-05 STAGE05_STARTED_UTC does not parse: $STAGE05_STARTED_UTC"
require_not_root
[ -f "$ENV_FILE" ] && [ -r "$ENV_FILE" ] || fail "env file is missing or unreadable"
[ -r "$TLS_CA" ] || fail "TLS CA is missing or unreadable: $TLS_CA (set ENERGYMK_STAGE_TLS_CA)"

for c in "$BOT" "$PROXY"; do
  podman container exists "$c" >/dev/null 2>&1 || fail "expected container does not exist: $c"
done
container_running "$BOT" || fail "$BOT is not running; stage 06 expects the started bot"
[ "$(container_id "$BOT")" = "$NEW_BOT_CONTAINER_ID" ] || fail "$BOT container ID changed since stage 05"
[ "$(container_image_id "$BOT")" = "$NEW_BOT_IMAGE_ID" ] || fail "$BOT does not run the verified candidate image"
PROXY_STATUS=$(container_status "$PROXY") || fail "cannot read the proxy state"
PROXY_ID_NOW=$(container_id "$PROXY") || fail "cannot read the proxy container ID"
[ "$(container_image_id "$PROXY")" = "$PROXY_IMAGE_ID" ] || fail "$PROXY container image is not the frozen image"
REPROVISION=1
case $PROXY_STATUS in
  exited)
    [ "$PROXY_ID_NOW" = "$PROXY_CONTAINER_ID" ] || fail "$PROXY container ID changed while stopped"
    ;;
  running)
    if [ "$PROXY_ID_NOW" = "$PROXY_CONTAINER_ID" ]; then
      log_warn "REVIEW REQUIRED: the proxy is already running on the pre-rollout container; it will be force-recreated"
    else
      REPROVISION=0
      log_warn "REVIEW REQUIRED: the proxy appears already recreated from an interrupted stage-06 attempt; verifying without recreating"
    fi
    ;;
  *) fail "$PROXY is in unexpected state '$PROXY_STATUS'; expected exited or running" ;;
esac
[ "$(image_id "$PROXY_IMAGE_REF")" = "$PROXY_IMAGE_ID" ] ||
  fail "$PROXY_IMAGE_REF no longer resolves to the frozen proxy image"
[ "$(image_id "$PROXY_PIN")" = "$PROXY_IMAGE_ID" ] || fail "proxy rollback pin no longer resolves to the frozen image"
[ "$(image_id "$BOT_IMAGE_REF")" = "$NEW_BOT_IMAGE_ID" ] || fail "$BOT_IMAGE_REF no longer resolves to the verified candidate"
[ "$(image_id "$BOT_PIN")" = "$BOT_IMAGE_ID" ] || fail "bot rollback pin no longer resolves to the old image"
[ "$(image_id "$BACKUP_TAG")" = "$BOT_IMAGE_ID" ] ||
  fail "old bot image is no longer reachable from the backup tag"
[ "$(image_id "$BOT_IMAGE_REF")" = "$CANDIDATE_IMAGE_ID" ] ||
  fail "$BOT_IMAGE_REF no longer resolves to the stage-02 candidate"

wait_ready "$BOT" "$READY_TIMEOUT"
log "bot readyz: $READY_BODY"

step "preflight: env/TLS fingerprints unchanged since stage 01"
check_env_and_tls "$ENV_SHA256" "$TLS_MANIFEST_SHA256"
log "env and TLS fingerprints unchanged"

step "preflight: frozen proxy baked config, host address, and network"
TMP_DIR=$(mktemp -d /tmp/energymk-rollout-stage06.XXXXXXXX) || fail "cannot create a scratch directory"
conf_before=$TMP_DIR/default.conf.before
podman cp "$PROXY:$PROXY_CONFIG" "$conf_before" >/dev/null ||
  fail "cannot read the baked proxy config from the stopped proxy"
cmp -s "$conf_before" "$DEPLOY/nginx.conf" ||
  fail "the frozen proxy baked config differs from deploy/nginx.conf; do not recreate it from this image"
log "baked proxy config matches deploy/nginx.conf ($(sha256sum "$DEPLOY/nginx.conf" | awk '{print $1}'))"
if [ "$SANDBOX_MODE" -eq 0 ]; then
  addrs=$(ip -brief addr show) || fail "cannot read host addresses"
  grep -q " $EXPECTED_HOST_IP/" <<<"$addrs" ||
    fail "host address $EXPECTED_HOST_IP is not present; the proxy port bind would fail"
  subnet=$(podman network inspect "$EXPECTED_NETWORK" --format '{{range .Subnets}}{{.Subnet}}{{end}}') ||
    fail "cannot inspect network $EXPECTED_NETWORK"
  [ "$subnet" = "$EXPECTED_SUBNET" ] || fail "network $EXPECTED_NETWORK subnet is '$subnet', expected $EXPECTED_SUBNET"
fi

if [ "$REPROVISION" -eq 1 ]; then
  step "mutation: force-recreate only the proxy on the frozen image after the bot recreation"
  compose_do -f "$DEPLOY/docker-compose.yml" up -d --no-deps --no-build --pull=never --force-recreate proxy ||
    fail "compose could not recreate the proxy; the bot is unaffected and was not restarted. Inspect the observed state before any manual recovery."
else
  step "mutation: proxy already recreated from an interrupted stage-06 attempt; no second recreate"
fi

step "postcondition: proxy identity, IP, port bind, and bot isolation"
podman container exists "$PROXY" >/dev/null 2>&1 || fail "$PROXY does not exist after recreation"
container_running "$PROXY" || fail "$PROXY is not running after recreation"
NEW_PROXY_ID=$(container_id "$PROXY") || fail "cannot read the new proxy container ID"
PROXY_IMAGE_NOW=$(container_image_id "$PROXY") || fail "cannot read the recreated proxy image"
[ "$PROXY_IMAGE_NOW" = "$PROXY_IMAGE_ID" ] ||
  fail "recreated proxy runs $PROXY_IMAGE_NOW, expected the frozen image $PROXY_IMAGE_ID"
[ "$NEW_PROXY_ID" != "$PROXY_CONTAINER_ID" ] ||
  fail "the proxy container ID did not change; it was not actually recreated"
[ "$(container_id "$BOT")" = "$NEW_BOT_CONTAINER_ID" ] ||
  fail "the bot container changed during the proxy recreation"
container_running "$BOT" || fail "the bot stopped during the proxy recreation"
[ "$(container_ip "$PROXY")" = "$EXPECTED_PROXY_IP" ] ||
  fail "proxy IP is '$(container_ip "$PROXY")', expected $EXPECTED_PROXY_IP"
bot_ip=$(container_ip "$BOT") || fail "cannot read the bot IP"
case $bot_ip in
  172.29.99.*) ;;
  *) fail "bot IP '$bot_ip' is outside $EXPECTED_SUBNET" ;;
esac
[ "$bot_ip" != "$EXPECTED_PROXY_IP" ] || fail "bot and proxy share IP $EXPECTED_PROXY_IP"
[ "$bot_ip" != "172.29.99.1" ] || fail "bot uses the network gateway address"
bound=$(podman inspect --format '{{range $p, $b := .HostConfig.PortBindings}}{{$p}} {{range $b}}{{.HostIp}}:{{.HostPort}}{{end}}{{end}}' "$PROXY") ||
  fail "cannot read the proxy port binding"
[ "$bound" = "443/tcp $EXPECTED_BIND" ] || fail "proxy port binding is '$bound', expected '443/tcp $EXPECTED_BIND'"
log "proxy: $NEW_PROXY_ID image $PROXY_IMAGE_ID ip $EXPECTED_PROXY_IP bind $bound"

step "postcondition: bot trust CIDR and the recreated proxy baked config"
trust=$(container_env "$BOT" | awk -F= '$1=="ENERGYMK_TRUSTED_PROXY_CIDR"{print $2}') ||
  fail "cannot read the bot trusted proxy CIDR"
[ "$trust" = "$EXPECTED_PROXY_IP/32" ] || fail "bot trust CIDR is '$trust', expected $EXPECTED_PROXY_IP/32"
conf_after=$TMP_DIR/default.conf.after
podman cp "$PROXY:$PROXY_CONFIG" "$conf_after" >/dev/null ||
  fail "cannot read the baked proxy config from the recreated proxy"
cmp -s "$conf_after" "$DEPLOY/nginx.conf" ||
  fail "the recreated proxy baked config differs from deploy/nginx.conf"
log "bot trust CIDR: $trust; recreated proxy config verified"

step "postcondition: proxy resolves the bot name to the current bot IP"
deadline=$((SECONDS + 20))
resolved=
while :; do
  [ "$((deadline - SECONDS))" -gt 0 ] || fail "proxy cannot resolve the upstream name 'bot' within 20s"
  probe=$((deadline - SECONDS))
  [ "$probe" -gt 5 ] && probe=5
  resolved=$(timeout --kill-after=2 "$probe" podman exec "$PROXY" getent hosts bot 2>/dev/null || true)
  case $resolved in
    "$bot_ip"*) break ;;
  esac
  sleep 1
done
log "proxy resolves bot -> $resolved"

step "postcondition: certificate-validated HTTPS (no -k)"
attempt=1
health_body=
while [ "$attempt" -le 15 ]; do
  if health_body=$(https_get /healthz); then break; fi
  health_body=
  attempt=$((attempt + 1))
  [ "$attempt" -le 15 ] && sleep 2
done
[ -n "$health_body" ] || fail "HTTPS /healthz did not succeed with the configured CA"
[[ $health_body == *'"status":"ok"'* ]] || fail "HTTPS /healthz is not ok: $health_body"
ready_body=$(https_get /readyz) || fail "HTTPS /readyz failed with the configured CA"
[[ $ready_body == *'"status":"ready"'* ]] || fail "HTTPS /readyz is not ready: $ready_body"
[[ $ready_body == *'"migrations":"ok"'* ]] || fail "HTTPS /readyz does not report migrations ok: $ready_body"
[[ $ready_body == *'"database":"ok"'* ]] || fail "HTTPS /readyz does not report the database ok: $ready_body"

step "postcondition: env/TLS fingerprints still unchanged"
check_env_and_tls "$ENV_SHA256" "$TLS_MANIFEST_SHA256"

step "postcondition: the currently selected source in every enabled region ingested after stage 05"
ingestion_timeout=$INGESTION_TIMEOUT
deadline=$((SECONDS + ingestion_timeout))
advanced=0
report=
while :; do
  report=$(sample_ingestion) || report=
  if [ -n "$report" ] && ! grep -q '|0|' <<<"$report"; then
    advanced=1
    break
  fi
  [ "$((deadline - SECONDS))" -gt 0 ] || break
  sleep 2
done
[ "$advanced" = 1 ] ||
  fail "no selected-source ingestion success after stage 05 (${STAGE05_STARTED_UTC}) within ${ingestion_timeout}s; per enabled region (region|source|ok|last_success): ${report:-<no selected region>}; source_attempts, inactive sources, and other-region health do not satisfy this gate. The bot and proxy remain running for diagnosis"
log "selected-source ingestion advanced after $STAGE05_STARTED_UTC: $report"

save_state "$STATE/stage-06.env" \
  "STAGE06_STAMP=$(q "$STAMP")" \
  "NEW_PROXY_CONTAINER_ID=$(q "$NEW_PROXY_ID")" \
  "PROXY_IP=$(q "$EXPECTED_PROXY_IP")" \
  "BOT_IP=$(q "$bot_ip")" \
  "BOT_CONTAINER_ID=$(q "$NEW_BOT_CONTAINER_ID")" \
  "INGESTION_REGIONS=$(q "$report")" \
  "STAGE05_STARTED_UTC=$(q "$STAGE05_STARTED_UTC")" \
  "PROXY_RECREATED=$(q "$REPROVISION")" \
  "HTTPS_RESULT=$(q ok)"

echo
echo "STAGE 6 RESULT: proxy recreated on the frozen image; certificate-validated HTTPS is healthy and ingestion advances."
echo "  proxy container: $NEW_PROXY_ID ($PROXY) image $PROXY_IMAGE_ID"
echo "  proxy ip/bind:   $EXPECTED_PROXY_IP, 443/tcp -> $EXPECTED_BIND"
echo "  bot container:   $NEW_BOT_CONTAINER_ID ($bot_ip) image $NEW_BOT_IMAGE_ID"
echo "  bot trust CIDR:  $trust"
echo "  https /healthz:  $health_body"
echo "  https /readyz:   $ready_body"
echo "  ingestion:       every enabled region's selected source ingested after $STAGE05_STARTED_UTC"
echo "  ingestion rows:  $(tr '\n' ';' <<<"$report")"
echo "  rollbacks:       $BOT_PIN (old bot image), $PROXY_PIN (proxy image)"
echo "  backup:          ${BACKUP_DIR:-<stage-04 state>} (tag ${BACKUP_TAG:-unknown})"
echo "  state:           $STATE/stage-06.env"
echo "Readiness and HTTPS are start gates only; they do not prove alert delivery."
echo "Migrations 018-021 are forward-only: an image-only rollback does not undo them or restore data."
echo "Recovery requires a separately authorized restore of the stage-04 stopped-state backup and the old pinned bot image."
