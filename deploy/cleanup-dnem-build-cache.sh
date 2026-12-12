#!/usr/bin/env bash
# Narrow, operator-run cleanup after the failed ДнЕМ build hit ENOSPC.
#
# Default: inventory/dry-run, no changes:
#   deploy/cleanup-dnem-build-cache.sh
# With --apply: one simple y/N prompt, then delete only the inventoried items:
#   deploy/cleanup-dnem-build-cache.sh --apply
#
# Deletes only:
#   - the single untagged, unused failed-build image ID (if still present);
#   - rebuildable host caches: pip, uv, Playwright, bun, Go build.
#
# It never prunes, and never removes tagged images, containers, volumes,
# databases, backups, credentials, TLS, rollback pins, root-owned /var/tmp
# files, repo temp/ files, or other projects' images/caches.
#
# Run as the deployment user in the operator's own terminal.

set -Eeuo pipefail
export LC_ALL=C LANG=C

fail() { echo; echo "STOP: $*"; echo "Nothing further was executed."; exit 1; }
log() { printf '%s\n' "$*"; }

MODE=inventory
case "${1-}" in
  "") ;;
  --apply) MODE=apply ;;
  -h|--help)
    log "Usage: $0 [--apply]   (no argument: inventory/dry-run only)"
    exit 0
    ;;
  *) fail "unknown argument: $1 (use --apply or no argument)" ;;
esac
[ "$#" -le 1 ] || fail "expected at most one argument"

# Immutable evidence from the failed build and the live stack.
CANDIDATE_IMAGE=0ffcb269983e76f629606b1298fa72792fd3e9553f273aa06019787e9b741d46
BOT_ID=d61521889083f7a47da6bce3bd77b569c7f128b7ad966dd71fd21b2c2c24c673
BOT_ROLLBACK_ID=58277debc4bacada7d26daebbc9eccf5d0249daaa7f125aae02045c36395dd43
PROXY_ID=fd0ce7886067a86f6d4e3258f4e781db818bdeb5cf197825db847f5c6a5b532a
PROTECTED_IMAGES=(
  "localhost/energymk:latest|$BOT_ID"
  "localhost/energymk:rollback-dnem-20261204T135853Z|$BOT_ROLLBACK_ID"
  "localhost/energymk:backup-pre-dnem-20261204T140040Z|$BOT_ROLLBACK_ID"
  "localhost/energymk-proxy:1.27.5|$PROXY_ID"
  "localhost/energymk-proxy:rollback-dnem-20261204T135853Z|$PROXY_ID"
)
CACHE_DIRS=(
  "${HOME:?}/.cache/pip"
  "${HOME:?}/.cache/uv"
  "${HOME:?}/.cache/ms-playwright"
  "${HOME:?}/.cache/bun"
  "${HOME:?}/.cache/go-build"
)

command -v podman >/dev/null 2>&1 || fail "podman is required"
[ "$EUID" -ne 0 ] || fail "run as the deployment user, not root"

free_bytes() { df -P -B1 /home | awk 'NR==2 {print $4}'; }
dir_bytes() { du -sB1 -- "$1" | awk '{print $1}'; }

assert_no_symlink() {
  local p=$1
  [ -n "$p" ] || fail "refusing empty cache path"
  while :; do
    [ -L "$p" ] && fail "refusing symlink in cache path: $p"
    [ "$p" = / ] && break
    p=${p%/*}
    [ -n "$p" ] || p=/
  done
}

assert_cache_path_safe() {
  local dir=$1
  case "$dir" in
    "${HOME}/.cache/pip"|"${HOME}/.cache/uv"|"${HOME}/.cache/ms-playwright"|"${HOME}/.cache/bun"|"${HOME}/.cache/go-build") ;;
    *) fail "refusing unexpected cache path: $dir" ;;
  esac
  assert_no_symlink "$dir"
  [ -d "$dir" ] && [ ! -L "$dir" ] || fail "cache path is not a real directory: $dir"
  [ "$(stat -c '%U' "$dir")" = "$(id -un)" ] ||
    fail "cache path is not owned by $(id -un): $dir"
}

verify_protected() {
  local quiet=${1-0} entry ref want got
  [ "$quiet" = 1 ] || log "Protected images (verified, untouched):"
  for entry in "${PROTECTED_IMAGES[@]}"; do
    ref=${entry%%|*}
    want=${entry#*|}
    got=$(podman image inspect -f '{{.Id}}' "$ref") ||
      fail "protected image is missing: $ref"
    [ "$got" = "$want" ] ||
      fail "protected image moved: $ref ($got != $want)"
    [ "$quiet" = 1 ] || log "  $ref -> ${got:0:12}"
  done
}

verify_live_containers() {
  local running pair name want got all
  # podman ps reports short image IDs; inspect gives the immutable full ID.
  running=$(podman ps --format '{{.Names}}') ||
    fail "cannot list running containers"
  for pair in "deploy_bot_1|$BOT_ID" "deploy_proxy_1|$PROXY_ID"; do
    name=${pair%%|*}
    want=${pair#*|}
    grep -qx "$name" <<<"$running" ||
      fail "$name is not running"
    got=$(podman inspect -f '{{.Image}}' "$name") ||
      fail "cannot inspect $name"
    [ "$got" = "$want" ] ||
      fail "$name is not running on the recorded image ($got != $want)"
  done
  all=$(podman ps -a --format '{{.Names}}') ||
    fail "cannot list all containers"
  while IFS= read -r name; do
    [ -n "$name" ] || continue
    got=$(podman inspect -f '{{.Image}}' "$name") ||
      fail "cannot inspect container $name"
    if [ "$got" = "$CANDIDATE_IMAGE" ]; then
      fail "failed-build layer is used by container $name"
    fi
  done <<<"$all"
}

verify_candidate_image_state() {
  local dangling refs
  if ! podman image inspect "$CANDIDATE_IMAGE" >/dev/null 2>&1; then
    return 1
  fi
  dangling=$(podman images --filter dangling=true --format '{{.Id}}') ||
    fail "cannot list dangling images"
  grep -qx "$CANDIDATE_IMAGE" <<<"$dangling" ||
    fail "failed-build layer is no longer dangling: $CANDIDATE_IMAGE (nothing removed)"
  refs=$(podman images --format '{{.Repository}}:{{.Tag}} {{.Id}}' |
    awk -v id="$CANDIDATE_IMAGE" '$2==id {print $1}' | grep -v '^<none>:<none>$' || true)
  [ -z "$refs" ] || fail "failed-build layer is tagged: $CANDIDATE_IMAGE ($refs)"
  return 0
}

verify_protected 0
verify_live_containers
image_present=0
image_bytes=0
if verify_candidate_image_state; then
  image_present=1
  image_bytes=$(podman image inspect -f '{{.Size}}' "$CANDIDATE_IMAGE") ||
    fail "cannot inspect $CANDIDATE_IMAGE"
  log "dangling failed-build layer: $CANDIDATE_IMAGE ($((image_bytes / 1048576)) MiB)"
else
  log "recorded failed-build layer is already absent; no image removal"
fi

cache_dirs=()
cache_bytes=0
for dir in "${CACHE_DIRS[@]}"; do
  [ -e "$dir" ] || continue
  assert_cache_path_safe "$dir"
  bytes=$(dir_bytes "$dir") || fail "cannot measure cache: $dir"
  cache_dirs+=("$dir")
  cache_bytes=$((cache_bytes + bytes))
  log "rebuildable cache: $dir ($((bytes / 1048576)) MiB)"
done

total=$((image_bytes + cache_bytes))
if [ "$total" -eq 0 ]; then
  log
  log "NOTHING TO REMOVE: the inventoried artifacts are already absent."
  exit 0
fi
before=$(free_bytes) || fail "cannot read free space"
log
log "Estimated reclaim: $((total / 1048576)) MiB; current free: $((before / 1048576)) MiB."
log "No tagged image, container, volume, database, backup, credential, TLS,"
log "repo temp/ file or other project's data is touched."

if [ "$MODE" = inventory ]; then
  log
  log "INVENTORY ONLY: nothing was removed. Re-run with --apply to delete."
  exit 0
fi

read -r -p "Remove these build/scratch artifacts? [y/N] " answer ||
  fail "prompt failed; run from a terminal"
case "$answer" in
  y|Y|yes|YES|Yes) ;;
  *) fail "cleanup declined" ;;
esac
if [ "$image_present" -eq 1 ]; then
  verify_candidate_image_state || fail "candidate changed during confirmation"
  verify_protected 1
  verify_live_containers
  podman rmi --no-prune "$CANDIDATE_IMAGE" ||
    fail "could not remove dangling layer $CANDIDATE_IMAGE"
  log "removed dangling layer $CANDIDATE_IMAGE"
fi
for dir in "${cache_dirs[@]}"; do
  assert_cache_path_safe "$dir"
  rm -rf -- "$dir" || fail "could not remove cache dir $dir"
  log "removed cache dir $dir"
done


if [ "$image_present" -eq 1 ] && podman image inspect "$CANDIDATE_IMAGE" >/dev/null 2>&1; then
  fail "failed-build layer is still present"
fi
for dir in "${cache_dirs[@]}"; do
  [ ! -e "$dir" ] || fail "cache dir still present: $dir"
done

after=$(free_bytes) || fail "cannot read free space after cleanup"
log
log "CLEANUP RESULT: inventoried build/scratch artifacts removed."
log "  free before: $((before / 1048576)) MiB"
log "  free after:  $((after / 1048576)) MiB"
log "  delta:       $(((after - before) / 1048576)) MiB"
log "Next: re-run /home/default/projects/energy-mk/deploy/update-bot-dnem-warning.sh"
