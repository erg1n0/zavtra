#!/usr/bin/env bash
# Narrow, operator-run cleanup of explicitly approved obsolete test artifacts.
#
# Default: inventory/dry-run, no changes:
#   deploy/cleanup-approved-resources.sh
# With --apply: one simple y/N prompt, then remove only the inventoried items:
#   deploy/cleanup-approved-resources.sh --apply
#
# Approved by the operator on 2026-12-04 (irreversible volume/data deletion):
#   tagged images (frozen full ID <- approved tag):
#     c2a94e055ef9... <- localhost/task83-run11:prepared
#     ae1e803e95da... <- localhost/omp-station-acceptance-nss-complete:20261103
#     802d8bbf9801... <- mcr.microsoft.com/playwright:v1.52.0-noble
#   five untagged intermediates proven exclusive to those two builds
#     (single-parent/single-child chain between playwright and task83);
#   volumes omp-test-ollama and omp-stage3-fresh-prep-20261026-181404.
#   The repo temp tree temp/named-profiles-disposable.2230vm8l is NOT approved
#   for deletion and is preserved unconditionally: its filesystem has no birth
#   metadata, so it is excluded from inventory and identity checks entirely.
#
# Refuses any other tag, container use, unproven intermediate, unexpected
# volume path/symlink or drifted protected image. Never uses -f, --all, prune,
# or a broad rm. The displayed candidate set is frozen: anything appearing
# after the prompt stops the run before the first removal; displayed items
# that vanished are skipped only after a successful existence check confirms
# they are absent. A volume or image inspection/storage error stops the run
# instead of being read as absence: a failed inspect is confirmed against a
# separate, successful existence query before anything is called absent.
# Directory identities (device, inode, birth) of
# each volume parent/_data are frozen read-only and checked for every surviving
# volume before the first removal and again immediately before its own removal;
# a missing birth time fails closed. Keep all writers and cleanup processes
# quiescent: a late mismatch cannot roll back earlier removals. Removals are
# leaf-to-root and every item is revalidated again immediately before its own
# removal. Run in the operator's own terminal.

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

# Frozen evidence captured read-only on the host, 2026-12-04.
TASK83_ID=c2a94e055ef961e8f31ea4a0017c03ace66df71190a45a94ac303e20e51dba19
ACCEPTANCE_ID=ae1e803e95da54934bd5537b4a72a1373b831b814dda8981b72991e7570d4772
PLAYWRIGHT_ID=802d8bbf98014788dce355b482ea8201684d328b55188021265f734b30ffa858
APPROVED_IMAGES=(
  "$TASK83_ID|localhost/task83-run11:prepared"
  "$ACCEPTANCE_ID|localhost/omp-station-acceptance-nss-complete:20261103"
  "$PLAYWRIGHT_ID|mcr.microsoft.com/playwright:v1.52.0-noble"
)
# id|expected parent|expected child, listed leaf-to-root. An expected child is
# tolerated as absent after it has been removed by this script; any other
# child, any tag or any container use is a hard stop.
INTERMEDIATES=(
  "445e54cc89484edf79d040f826219457d896a3bccc38b68e14940032264adea2|0f6e8770660e7dc0152bc611b76164ff1ffa3552cc48349b46be6ad7cafa44ec|c2a94e055ef961e8f31ea4a0017c03ace66df71190a45a94ac303e20e51dba19"
  "0f6e8770660e7dc0152bc611b76164ff1ffa3552cc48349b46be6ad7cafa44ec|80a046e011689e15179571673d2885d9a60ec3ba8e226830217e9fcf88b34dcb|445e54cc89484edf79d040f826219457d896a3bccc38b68e14940032264adea2"
  "80a046e011689e15179571673d2885d9a60ec3ba8e226830217e9fcf88b34dcb|34924394915d3c4cf39745b733188d13db278bb1f59ac8986b27f7419102a07a|0f6e8770660e7dc0152bc611b76164ff1ffa3552cc48349b46be6ad7cafa44ec"
  "34924394915d3c4cf39745b733188d13db278bb1f59ac8986b27f7419102a07a|150c976d666a5170391ec697877c8f71590ef889e5890487dd6ec2040f6b0cc4|80a046e011689e15179571673d2885d9a60ec3ba8e226830217e9fcf88b34dcb"
  "150c976d666a5170391ec697877c8f71590ef889e5890487dd6ec2040f6b0cc4|802d8bbf98014788dce355b482ea8201684d328b55188021265f734b30ffa858|34924394915d3c4cf39745b733188d13db278bb1f59ac8986b27f7419102a07a"
)
APPROVED_VOLUMES=(
  omp-test-ollama
  omp-stage3-fresh-prep-20261026-181404
)
VOL_ROOT="${HOME:?}/.local/share/containers/storage/volumes"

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
PROTECTED_CONTAINERS=(
  "deploy_bot_1|$BOT_ID"
  "deploy_proxy_1|$PROXY_ID"
)

command -v podman >/dev/null 2>&1 || fail "podman is required"
[ "$EUID" -ne 0 ] || fail "run as the deployment user, not root"

free_bytes() { df -P -B1 /home | awk 'NR==2 {print $4}'; }
dir_bytes() { du -sB1 -- "$1" | awk '{print $1}'; }

# Reject a symlink at the path or at any ancestor, not just at the leaf.
assert_no_symlink() {
  local p=$1
  [ -n "$p" ] || fail "refusing empty path"
  while :; do
    [ -L "$p" ] && fail "refusing symlink in path: $p"
    [ "$p" = / ] && break
    p=${p%/*}
    [ -n "$p" ] || p=/
  done
}

# Device|inode|birth identity of a real directory. Birth is mandatory: a
# recreated path could otherwise pass on a reused inode. Return 1 when stat
# fails, the path is not a real directory, or birth time is unavailable.
dir_identity() {
  local dir=$1 out dev inode birth extra
  [ -d "$dir" ] && [ ! -L "$dir" ] || return 1
  out=$(stat -c '%d|%i|%w' -- "$dir" 2>/dev/null) || return 1
  IFS='|' read -r dev inode birth extra <<<"$out"
  [ -n "$dev" ] && [ -n "$inode" ] || return 1
  [ -n "$birth" ] && [ "$birth" != "-" ] || return 1
  printf '%s|%s|%s' "$dev" "$inode" "$birth"
}

# Return 0 for a present image, 1 only when a successful existence query
# confirms genuine absence. A failed inspect is never a no-op: the operator
# must not lose approved artifacts because storage was temporarily unreadable.
image_exists() {
  local id=$1 rc
  podman image inspect "$id" >/dev/null 2>&1 && return 0
  rc=$?
  if podman image exists "$id" >/dev/null 2>&1; then
    fail "cannot inspect image $id (inspect exited $rc); refusing to assume it is absent"
  else
    rc=$?
  fi
  [ "$rc" -eq 1 ] ||
    fail "cannot determine image existence for $id (podman image exists exited $rc); refusing to assume it is absent"
  return 1
}
image_id_of_ref() { podman image inspect -f '{{.Id}}' "$1"; }
image_tags() { podman image inspect -f '{{json .RepoTags}}' "$1"; }
image_parent() { podman image inspect -f '{{.Parent}}' "$1"; }
image_size() { podman image inspect -f '{{.Size}}' "$1"; }

declare -a ALL_CONTAINERS=()
declare -A CHILDREN=()

verify_protected() {
  local entry ref want got
  for entry in "${PROTECTED_IMAGES[@]}"; do
    ref=${entry%%|*}
    want=${entry#*|}
    got=$(image_id_of_ref "$ref") || fail "protected image is missing: $ref"
    [ "$got" = "$want" ] || fail "protected image moved: $ref ($got != $want)"
  done
}

verify_no_overlap() {
  local entry id ref protected
  for entry in "${APPROVED_IMAGES[@]}"; do
    id=${entry%%|*}
    ref=${entry#*|}
    for protected in "${PROTECTED_IMAGES[@]}"; do
      [ "$id" != "${protected#*|}" ] ||
        fail "approved image $ref collides with a protected image"
      [ "$ref" != "${protected%%|*}" ] ||
        fail "approved tag collides with a protected tag: $ref"
    done
  done
  for entry in "${INTERMEDIATES[@]}"; do
    id=${entry%%|*}
    for protected in "${PROTECTED_IMAGES[@]}"; do
      [ "$id" != "${protected#*|}" ] ||
        fail "approved intermediate collides with a protected image"
    done
  done
}

refresh_containers() {
  local running names pair name want got c
  running=$(podman ps --format '{{.Names}}') || fail "cannot list running containers"
  names=$(podman ps -a --format '{{.Names}}') || fail "cannot list all containers"
  ALL_CONTAINERS=()
  while IFS= read -r c; do
    [ -n "$c" ] && ALL_CONTAINERS+=("$c")
  done <<<"$names"
  for pair in "${PROTECTED_CONTAINERS[@]}"; do
    name=${pair%%|*}
    want=${pair#*|}
    grep -qx "$name" <<<"$running" || fail "$name is not running"
    got=$(podman inspect -f '{{.Image}}' "$name") || fail "cannot inspect $name"
    [ "$got" = "$want" ] ||
      fail "$name is not running on the recorded image ($got != $want)"
  done
}

container_uses_image() {
  local want=$1 c got
  for c in "${ALL_CONTAINERS[@]}"; do
    got=$(podman inspect -f '{{.Image}}' "$c") || fail "cannot inspect container $c"
    [ "$got" = "$want" ] && return 0
  done
  return 1
}

container_uses_volume() {
  local want=$1 c mounts
  for c in "${ALL_CONTAINERS[@]}"; do
    mounts=$(podman inspect -f '{{range .Mounts}}{{.Name}}{{"\n"}}{{end}}' "$c") ||
      fail "cannot inspect mounts of container $c"
    grep -qx "$want" <<<"$mounts" && return 0
  done
  return 1
}

# Full-ID parent map for the proven-exclusive chain; child lists are full IDs.
refresh_children() {
  local ids out full parent listed
  # Capture the listing directly: process substitution would discard podman's
  # exit status and turn a listing failure into an empty, accepted child map.
  listed=$(podman images -a --format '{{.ID}}') || fail "cannot list images"
  [ -n "$listed" ] || fail "cannot list images"
  mapfile -t ids <<<"$listed"
  out=$(podman image inspect -f '{{.Id}}|{{.Parent}}' "${ids[@]}") ||
    fail "cannot inspect image parents"
  CHILDREN=()
  while IFS='|' read -r full parent; do
    [ -n "$full" ] || continue
    [ -n "$parent" ] || continue
    CHILDREN["$parent"]+=" $full"
  done <<<"$out"
}

# A tagged image is removable only if its full ID still carries exactly its
# one approved tag, the tag was not moved to another image, and no container
# uses the ID. Return 1 means "already absent" (no-op), not a guard failure.
verify_image() {
  local id=$1 ref=$2 got tags expected
  image_exists "$id" || return 1
  got=$(image_id_of_ref "$ref" 2>/dev/null) || {
    # An unresolvable tag is only a no-op if the tag itself is truly gone.
    if image_exists "$ref"; then
      fail "cannot resolve approved tag $ref"
    fi
    got=""
  }
  if [ -n "$got" ] && [ "$got" != "$id" ]; then
    fail "approved tag $ref now resolves to an unapproved image ($got); left untouched"
  fi
  tags=$(image_tags "$id") || fail "cannot read tags of $id"
  expected="[\"$ref\"]"
  [ "$tags" = "$expected" ] || fail "image $id has unexpected tags: $tags"
  container_uses_image "$id" && fail "image $id is used by a container"
  return 0
}

verify_intermediate() {
  local id=$1 parent=$2 child=$3 tags kids k allowed=" "
  image_exists "$id" || return 1
  tags=$(image_tags "$id") || fail "cannot read tags of intermediate $id"
  case "$tags" in
    '[]'|'["<none>:<none>"]') ;;
    *) fail "intermediate $id is tagged: $tags" ;;
  esac
  [ "$(image_parent "$id")" = "$parent" ] ||
    fail "intermediate $id parent changed (expected $parent)"
  [ -z "$child" ] || allowed=" $child "
  kids=${CHILDREN[$id]-}
  for k in $kids; do
    case "$allowed" in
      *" $k "*) ;;
      *) fail "intermediate $id has unapproved child $k" ;;
    esac
  done
  container_uses_image "$id" && fail "intermediate $id is used by a container"
  return 0
}

verify_volume() {
  local name=$1 line gotname driver mp want rc
  if ! line=$(podman volume inspect -f '{{.Name}}|{{.Driver}}|{{.Mountpoint}}' "$name" 2>/dev/null); then
    # Only a confirmed absent volume is a no-op. If inspect failed but the
    # volume still exists, its identity is unverifiable and the run stops.
    if podman volume exists "$name" >/dev/null 2>&1; then
      fail "cannot inspect volume $name; refusing to assume it is absent"
    else
      rc=$?
      if [ "$rc" -eq 1 ]; then
        return 1
      fi
      fail "cannot determine volume existence for $name (podman volume exists exited $rc); refusing to assume it is absent"
    fi
  fi
  IFS='|' read -r gotname driver mp <<<"$line"
  [ "$gotname" = "$name" ] || fail "volume identity mismatch: $gotname != $name"
  [ "$driver" = local ] || fail "volume $name driver is not local: $driver"
  want="$VOL_ROOT/$name/_data"
  [ "$mp" = "$want" ] || fail "volume $name mountpoint is not the frozen data path: $mp"
  assert_no_symlink "$mp"
  [ -d "$mp" ] && [ ! -L "$mp" ] || fail "volume data path is not a real directory: $mp"
  [ "$(stat -c '%U' "$mp")" = "$(id -un)" ] ||
    fail "volume data path is not owned by $(id -un): $mp"
  container_uses_volume "$name" && fail "volume $name is used by a container"
  return 0
}

declare -a PRESENT_IMAGES PRESENT_INTERMEDIATES PRESENT_VOLUMES
declare -A FROZEN_VOL_IDENTITY=() FROZEN_VOL_DATA_IDENTITY=()
inventory() {
  local quiet=${1-0} entry id ref parent child name sz bytes vol_id data_id
  verify_protected
  verify_no_overlap
  refresh_containers
  refresh_children
  PRESENT_IMAGES=()
  PRESENT_INTERMEDIATES=()
  PRESENT_VOLUMES=()

  for entry in "${APPROVED_IMAGES[@]}"; do
    id=${entry%%|*}
    ref=${entry#*|}
    if verify_image "$id" "$ref"; then
      PRESENT_IMAGES+=("$entry")
      if [ "$quiet" = 0 ]; then
        sz=$(image_size "$id") || fail "cannot size image $ref"
        log "approved image: $ref -> ${id:0:12} ($((sz / 1048576)) MiB)"
      fi
    elif [ "$quiet" = 0 ]; then
      log "approved image already absent: $ref"
    fi
  done

  for entry in "${INTERMEDIATES[@]}"; do
    IFS='|' read -r id parent child <<<"$entry"
    if verify_intermediate "$id" "$parent" "$child"; then
      PRESENT_INTERMEDIATES+=("$entry")
      [ "$quiet" = 0 ] || continue
      log "proven-exclusive untagged intermediate: ${id:0:12} (child ${child:0:12})"
    elif [ "$quiet" = 0 ]; then
      log "intermediate already absent: ${id:0:12}"
    fi
  done

  for name in "${APPROVED_VOLUMES[@]}"; do
    if verify_volume "$name"; then
      PRESENT_VOLUMES+=("$name")
      if [ "$quiet" = 0 ]; then
        vol_id=$(dir_identity "$VOL_ROOT/$name") ||
          fail "cannot freeze volume identity: $name"
        data_id=$(dir_identity "$VOL_ROOT/$name/_data") ||
          fail "cannot freeze volume data identity: $name"
        FROZEN_VOL_IDENTITY["$name"]=$vol_id
        FROZEN_VOL_DATA_IDENTITY["$name"]=$data_id
        bytes=$(dir_bytes "$VOL_ROOT/$name/_data") || fail "cannot size volume $name"
        log "approved volume: $name ($((bytes / 1048576)) MiB data)"
      fi
    elif [ "$quiet" = 0 ]; then
      log "approved volume already absent: $name"
    fi
  done

}

in_list() {
  local needle=$1 item
  shift
  for item in "$@"; do
    if [ "$item" = "$needle" ]; then
      return 0
    fi
  done
  return 1
}

assert_no_new_candidates() {
  local entry id
  for entry in "${PRESENT_IMAGES[@]}"; do
    if ! in_list "$entry" "${DISPLAY_IMAGES[@]}"; then
      fail "new approved image appeared after prompt: ${entry#*|}; nothing was removed"
    fi
  done
  for entry in "${PRESENT_INTERMEDIATES[@]}"; do
    if ! in_list "$entry" "${DISPLAY_INTERMEDIATES[@]}"; then
      id=${entry%%|*}
      fail "new approved intermediate appeared after prompt: ${id:0:12}; nothing was removed"
    fi
  done
  for entry in "${PRESENT_VOLUMES[@]}"; do
    if ! in_list "$entry" "${DISPLAY_VOLUMES[@]}"; then
      fail "new approved volume appeared after prompt: $entry; nothing was removed"
    fi
  done
}

assert_frozen_identity() {
  local name id actual
  for name in "${DISPLAY_VOLUMES[@]}"; do
    in_list "$name" "${PRESENT_VOLUMES[@]}" || continue
    id=${FROZEN_VOL_IDENTITY[$name]-}
    [ -n "$id" ] || fail "no frozen volume identity for $name"
    actual=$(dir_identity "$VOL_ROOT/$name") ||
      fail "cannot read volume identity after prompt: $name"
    [ "$actual" = "$id" ] || fail "volume identity changed after prompt: $name"
    id=${FROZEN_VOL_DATA_IDENTITY[$name]-}
    [ -n "$id" ] || fail "no frozen volume data identity for $name"
    actual=$(dir_identity "$VOL_ROOT/$name/_data") ||
      fail "cannot read volume data identity after prompt: $name"
    [ "$actual" = "$id" ] || fail "volume data identity changed after prompt: $name"
  done
}

assert_volume_identity_before_removal() {
  local name=$1 id actual
  id=${FROZEN_VOL_IDENTITY[$name]-}
  [ -n "$id" ] || fail "no frozen volume identity for $name"
  actual=$(dir_identity "$VOL_ROOT/$name") ||
    fail "cannot read volume identity before removal: $name"
  [ "$actual" = "$id" ] || fail "volume identity changed before removal: $name"
  id=${FROZEN_VOL_DATA_IDENTITY[$name]-}
  [ -n "$id" ] || fail "no frozen volume data identity for $name"
  actual=$(dir_identity "$VOL_ROOT/$name/_data") ||
    fail "cannot read volume data identity before removal: $name"
  [ "$actual" = "$id" ] || fail "volume data identity changed before removal: $name"
}

remove_listed_image() {
  local id=${1%%|*} ref=${1#*|}
  if ! verify_image "$id" "$ref"; then
    log "image already absent before removal: $ref"
    return 0
  fi
  podman rmi --no-prune "$id" || fail "podman rmi failed for $ref"
  if image_exists "$id"; then
    fail "image still present after removal: $ref"
  fi
  log "removed image: $ref"
}

remove_listed_intermediate() {
  local entry=$1 id parent child
  IFS='|' read -r id parent child <<<"$entry"
  # Children change with each removal; rebuild the map for this check.
  refresh_children
  if ! verify_intermediate "$id" "$parent" "$child"; then
    log "intermediate already absent before removal: ${id:0:12}"
    return 0
  fi
  podman rmi --no-prune "$id" || fail "podman rmi failed for intermediate ${id:0:12}"
  if image_exists "$id"; then
    fail "intermediate still present after removal: ${id:0:12}"
  fi
  log "removed proven-exclusive intermediate: ${id:0:12}"
}

before=$(free_bytes) || fail "cannot read free space"
log "Approved-resource cleanup inventory (read-only):"
inventory 0
# Snapshot exactly what the operator saw; never written again after this point.
declare -gar DISPLAY_IMAGES=("${PRESENT_IMAGES[@]}")
declare -gar DISPLAY_INTERMEDIATES=("${PRESENT_INTERMEDIATES[@]}")
declare -gar DISPLAY_VOLUMES=("${PRESENT_VOLUMES[@]}")
log
log "Image sizes are per-image and share base layers; do not sum them as"
log "reclaimed space. Volume sizes are data bytes. Nothing else is touched:"
log "project's image is removed; no force, no prune."
log "Current free space: $((before / 1048576)) MiB."

if [ "$MODE" = inventory ]; then
  log
  log "Dry-run only; nothing was removed. Re-run with --apply to remove"
  log "exactly the items above."
  exit 0
fi

log
read -r -p "Remove the approved images and volumes listed above (irreversible)? [y/N] " answer ||
  fail "prompt failed; run from a terminal"
case "$answer" in
  [yY]) ;;
  *) log "Declined; nothing was removed."; exit 0 ;;
esac

# Recheck everything after the prompt: a tag, container, symlink, protected
# image or child could have appeared while the operator was answering.
log "Re-checking after confirmation, before any removal..."
inventory 1
assert_no_new_candidates
assert_frozen_identity
log "All guards still pass; removing only the displayed, still-present items."

# Leaf-to-root: task83, the five intermediates in array order, then their
# root playwright. Acceptance is independent and removed last.
for entry in "${DISPLAY_IMAGES[@]}"; do
  id=${entry%%|*}
  if [ "$id" = "$TASK83_ID" ]; then
    remove_listed_image "$entry"
  fi
done

for entry in "${DISPLAY_INTERMEDIATES[@]}"; do
  remove_listed_intermediate "$entry"
done

for entry in "${DISPLAY_IMAGES[@]}"; do
  id=${entry%%|*}
  if [ "$id" = "$PLAYWRIGHT_ID" ]; then
    remove_listed_image "$entry"
  fi
done

for entry in "${DISPLAY_IMAGES[@]}"; do
  id=${entry%%|*}
  if [ "$id" = "$ACCEPTANCE_ID" ]; then
    remove_listed_image "$entry"
  fi
done

for name in "${DISPLAY_VOLUMES[@]}"; do
  if ! verify_volume "$name"; then
    log "volume already absent before removal: $name"
    continue
  fi
  assert_volume_identity_before_removal "$name"
  podman volume rm "$name" || fail "podman volume rm failed for $name"
  if podman volume inspect "$name" >/dev/null 2>&1; then
    fail "volume still present after removal: $name"
  fi
  log "removed volume: $name"
done

after=$(free_bytes) || fail "cannot read free space after cleanup"
log
log "CLEANUP RESULT: inventoried approved artifacts removed."
log "  free before: $((before / 1048576)) MiB"
log "  free after:  $((after / 1048576)) MiB"
log "  delta:       $(((after - before) / 1048576)) MiB"
log "No other image, volume, container, tag or file was touched; the repo temp tree was preserved untouched."
