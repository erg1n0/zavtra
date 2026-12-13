#!/usr/bin/env bash
# Stage 02 - build a unique candidate bot image while both services keep serving.
#
# Operator-run. It builds to an immutable candidate tag, never moves
# localhost/energymk:latest, never stops or starts a service, never pulls a base
# image, and never opens the database. It proves the candidate binary embeds
# exactly 21 repository migrations with matching bodies via the shared verifier
# deploy/tools/verify_embedded_migrations.py.
#
# Run from any directory:
#   /home/default/projects/energy-mk/deploy/rollout/stage-02-build-candidate-image.sh

set -Eeuo pipefail
SCRIPT_DIR=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
STAGE_COMPONENT=stage02
# shellcheck source=lib.sh
. "$SCRIPT_DIR/lib.sh"
trap rollout_cleanup EXIT

require_cmd podman
require_cmd stat
require_cmd date
require_cmd mktemp
require_cmd find
require_cmd sort
require_cmd xargs
require_cmd sha256sum
require_cmd awk
require_cmd df
require_cmd grep
require_cmd cut
require_cmd wc
require_cmd diff
require_cmd python3
require_cmd go

STAMP=$(date -u +%Y%m%dT%H%M%SZ)
SPACE_MIN_PRE=$((256 * 1024 * 1024))
SPACE_MIN_POST=$((128 * 1024 * 1024))
VERIFIER=$DEPLOY/tools/verify_embedded_migrations.py
BASE_IMAGES=(
  docker.io/library/golang:1.27-bookworm
  docker.io/library/debian:bookworm-slim
)

cd "$REPO"

step "preflight: prior stage state and untouched running services"
require_state_dir
load_state "$STATE/stage-01.env"
[ -n "${BOT_IMAGE_ID:-}" ] && [ -n "${PROXY_IMAGE_ID:-}" ] || fail "stage-01 state is incomplete"
[ -n "${BOT_CONTAINER_ID:-}" ] && [ -n "${PROXY_CONTAINER_ID:-}" ] || fail "stage-01 state has no container IDs"
[ -n "${BOT_PIN:-}" ] && [ -n "${PROXY_PIN:-}" ] || fail "stage-01 has no rollback pins"
[ -n "${ENV_SHA256:-}" ] && [ -n "${TLS_MANIFEST_SHA256:-}" ] || fail "stage-01 has no env/TLS fingerprints"
[ -n "${MIGRATION_SET_SHA256:-}" ] || fail "stage-01 has no migration set fingerprint"
[ "${SOURCE_POLICY:-}" = "$SOURCE_POLICY_EXPECTED" ] || fail "stage-01 source policy state is incomplete"
require_not_root
[ -f "$ENV_FILE" ] && [ -r "$ENV_FILE" ] || fail "env file is missing or unreadable: $ENV_FILE"
for c in "$BOT" "$PROXY"; do
  podman container exists "$c" >/dev/null 2>&1 || fail "expected container does not exist: $c"
  container_running "$c" || fail "$c is not running; stage 02 builds with both services serving"
done
[ "$(container_id "$BOT")" = "$BOT_CONTAINER_ID" ] || fail "$BOT container ID changed since stage 01"
[ "$(container_id "$PROXY")" = "$PROXY_CONTAINER_ID" ] || fail "$PROXY container ID changed since stage 01"
[ "$(container_image_id "$BOT")" = "$BOT_IMAGE_ID" ] || fail "$BOT no longer runs the pinned image"
[ "$(container_image_id "$PROXY")" = "$PROXY_IMAGE_ID" ] || fail "$PROXY no longer runs the pinned image"
[ "$(image_id "$BOT_IMAGE_REF")" = "$BOT_IMAGE_ID" ] ||
  fail "$BOT_IMAGE_REF no longer resolves to the running bot image"
[ "$(image_id "$PROXY_IMAGE_REF")" = "$PROXY_IMAGE_ID" ] ||
  fail "$PROXY_IMAGE_REF no longer resolves to the running proxy image"
[ "$(image_id "$BOT_PIN")" = "$BOT_IMAGE_ID" ] || fail "bot rollback pin no longer resolves to the running image"
[ "$(image_id "$PROXY_PIN")" = "$PROXY_IMAGE_ID" ] || fail "proxy rollback pin no longer resolves to the running image"

step "preflight: env, TLS, policy, and migration set unchanged since stage 01"
check_env_and_tls "$ENV_SHA256" "$TLS_MANIFEST_SHA256"
POLICY=$(check_source_policy) || exit 1
now_migrations=$(migration_set_sha) || fail "cannot hash the repository migration set"
[ "$now_migrations" = "$MIGRATION_SET_SHA256" ] ||
  fail "the repository migration set changed since stage 01 ($now_migrations vs $MIGRATION_SET_SHA256)"
log "env, TLS, policy ($POLICY), and migration set unchanged"

step "preflight: build inputs, verifier, and local base images"
[ -f "$REPO/Dockerfile" ] || fail "missing $REPO/Dockerfile"
[ -f "$REPO/.dockerignore" ] || fail "missing $REPO/.dockerignore"
[ -f "$REPO/go.mod" ] && [ -f "$REPO/go.sum" ] || fail "missing go.mod or go.sum"
[ -d "$REPO/cmd" ] && [ -d "$REPO/internal" ] || fail "missing cmd or internal"
grep -qx 'temp/' "$REPO/.dockerignore" || fail ".dockerignore does not exclude temp/"
[ -f "$VERIFIER" ] || fail "candidate verifier is missing: $VERIFIER (required before any build)"
[ -f "$MANIFEST_TOOL_DIR/main.go" ] ||
  fail "trusted migration manifest helper source is missing: $MANIFEST_TOOL_DIR/main.go (required before any build)"
require_candidate_ledger_files
for img in "${BASE_IMAGES[@]}"; do
  podman image exists "$img" >/dev/null 2>&1 ||
    fail "base image is not present locally: $img (refusing to pull during this stage)"
  log "base image present: $img $(image_id "$img")"
done

step "preflight: free space (hard guard ${SPACE_MIN_PRE} bytes before, ${SPACE_MIN_POST} bytes after)"
free_root=$(free_bytes /) || fail "cannot read free space for /"
free_opt=$(free_bytes /opt) || fail "cannot read free space for /opt"
for n in "$free_root" "$free_opt"; do
  case $n in ''|*[!0-9]*) fail "free-space value is not numeric: '$n'" ;; esac
done
[ "$free_root" -ge "$SPACE_MIN_PRE" ] ||
  fail "only $((free_root / 1048576)) MiB free on /; the build needs at least $((SPACE_MIN_PRE / 1048576)) MiB. Reclaim space manually; this script never prunes images."
[ "$free_opt" -ge "$SPACE_MIN_PRE" ] ||
  fail "only $((free_opt / 1048576)) MiB free on /opt; the build needs at least $((SPACE_MIN_PRE / 1048576)) MiB."
log "free space: / $((free_root / 1048576)) MiB, /opt $((free_opt / 1048576)) MiB"

CANDIDATE_TAG="localhost/energymk:candidate-notify-${STAGE01_STAMP:-$STAMP}"
if podman image exists "$CANDIDATE_TAG" >/dev/null 2>&1; then
  fail "candidate tag already exists: $CANDIDATE_TAG; inspect it and, if it is a failed build, quarantine it yourself with 'podman untag' before rerunning"
fi

step "build-context digest before build"
before=$(digest) || fail "could not compute the build-context digest"
[ -n "$before" ] || fail "empty build-context digest"
log "digest before: $before"

step "mutation: build $CANDIDATE_TAG with services running (no latest retag, no start)"
podman build --pull=never --tag "$CANDIDATE_TAG" --file "$REPO/Dockerfile" "$REPO" ||
  fail "bot image build failed; no service was stopped and :latest was not moved"

step "postcondition: digest unchanged, candidate distinct, running services untouched"
after=$(digest) || fail "could not recompute the build-context digest"
CANDIDATE_ID=$(image_id "$CANDIDATE_TAG") || fail "cannot resolve the candidate image"
[ -n "$CANDIDATE_ID" ] || fail "empty candidate image ID"
if [ "$before" != "$after" ]; then
  podman untag "$CANDIDATE_TAG" >/dev/null 2>&1 || true
  fail "build-context digest changed during the build (before $before, after $after); the candidate tag was quarantined, no service was touched"
fi
[ "$CANDIDATE_ID" != "$BOT_IMAGE_ID" ] ||
  fail "the build produced the running image ID; the source did not change or the build was not performed"
[ "$(image_id "$BOT_IMAGE_REF")" = "$BOT_IMAGE_ID" ] ||
  fail "$BOT_IMAGE_REF moved during the build; the running tag must stay pinned to the old image"
[ "$(container_id "$BOT")" = "$BOT_CONTAINER_ID" ] || fail "$BOT container changed during the build"
container_running "$BOT" || fail "$BOT stopped during the build"
container_running "$PROXY" || fail "$PROXY stopped during the build"
[ "$(container_image_id "$BOT")" = "$BOT_IMAGE_ID" ] || fail "$BOT image changed during the build"
[ "$(container_image_id "$PROXY")" = "$PROXY_IMAGE_ID" ] || fail "$PROXY image changed during the build"
[ "$(image_id "$BOT_PIN")" = "$BOT_IMAGE_ID" ] || fail "bot rollback pin changed during the build"
[ "$(image_id "$PROXY_PIN")" = "$PROXY_IMAGE_ID" ] || fail "proxy rollback pin changed during the build"

step "migration evidence: extract the candidate binary from a non-started container"
TMP_DIR=$(mktemp -d /tmp/energymk-rollout-stage02.XXXXXXXX) || fail "cannot create a scratch directory"
cand_bin=$TMP_DIR/bot
extract_image_binary "$CANDIDATE_ID" "$cand_bin"
verify_embedded_migrations "$cand_bin" "$EXPECTED_CANDIDATE_COUNT" "$MIG_DIR" "$TMP_DIR"
log "candidate embeds exactly $EXPECTED_CANDIDATE_COUNT migrations ending $EXPECTED_CANDIDATE_HIGHEST"

free_after=$(free_bytes /) || fail "cannot read free space after the build"
case $free_after in ''|*[!0-9]*) fail "post-build free-space value is not numeric: '$free_after'" ;; esac
[ "$free_after" -ge "$SPACE_MIN_POST" ] ||
  fail "only $((free_after / 1048576)) MiB free after the build; stage 04 needs room for the stopped-state backup. Reclaim space manually; nothing was rolled back."
log "free space after build: $((free_after / 1048576)) MiB (post-build guard $((SPACE_MIN_POST / 1048576)) MiB)"

save_state "$STATE/stage-02.env" \
  "STAGE02_STAMP=$(q "$STAMP")" \
  "CANDIDATE_TAG=$(q "$CANDIDATE_TAG")" \
  "CANDIDATE_IMAGE_ID=$(q "$CANDIDATE_ID")" \
  "CANDIDATE_VERIFIED=$(q 1)" \
  "BUILD_DIGEST_BEFORE=$(q "$before")" \
  "BUILD_DIGEST_AFTER=$(q "$after")" \
  "MIGRATION_COUNT=$(q "$EXPECTED_CANDIDATE_COUNT")" \
  "MIGRATION_SET_SHA256=$(q "$MIGRATION_SET_SHA256")" \
  "FREE_BYTES_AFTER=$(q "$free_after")"

echo
echo "STAGE 2 RESULT: candidate image built and migration-verified; both services kept serving and :latest was not moved."
echo "  candidate:  $CANDIDATE_TAG"
echo "  image ID:   $CANDIDATE_ID"
echo "  old bot:    $BOT_IMAGE_ID (still :latest and $BOT_PIN)"
echo "  embedded:   exactly $EXPECTED_CANDIDATE_COUNT migrations, ending $EXPECTED_CANDIDATE_HIGHEST"
echo "  digest:     $before (unchanged before/after)"
echo "  free:       $((free_after / 1048576)) MiB after the build"
echo "  state:      $STATE/stage-02.env"
echo "Next (after the controller verifies this output): stage-03-stop-services.sh"
echo "Stage 03 is the guarded stop and must not run without the operator authorization."
