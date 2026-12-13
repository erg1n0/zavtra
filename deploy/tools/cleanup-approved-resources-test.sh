#!/usr/bin/env bash
# Offline safety tests for deploy/cleanup-approved-resources.sh.
# Stubs podman and uses a throwaway HOME: no live image, volume, container or
# project temp tree is touched. A throwaway temp-tree sentinel is asserted
# intact after every --apply case to prove the script preserves it.
# Default: every case. Run a subset by number: $0 19 21 22
set -Eeuo pipefail
export LC_ALL=C LANG=C

ROOT=$(cd "$(dirname "$0")/../.." && pwd)
SCRIPT=$ROOT/deploy/cleanup-approved-resources.sh
bash -n "$SCRIPT" || { echo "FAIL: bash -n production script"; exit 1; }
echo "PASS: bash -n production script"

TASK83=c2a94e055ef961e8f31ea4a0017c03ace66df71190a45a94ac303e20e51dba19
ACCEPT=ae1e803e95da54934bd5537b4a72a1373b831b814dda8981b72991e7570d4772
PLAY=802d8bbf98014788dce355b482ea8201684d328b55188021265f734b30ffa858
I1=445e54cc89484edf79d040f826219457d896a3bccc38b68e14940032264adea2
I2=0f6e8770660e7dc0152bc611b76164ff1ffa3552cc48349b46be6ad7cafa44ec
I3=80a046e011689e15179571673d2885d9a60ec3ba8e226830217e9fcf88b34dcb
I4=34924394915d3c4cf39745b733188d13db278bb1f59ac8986b27f7419102a07a
I5=150c976d666a5170391ec697877c8f71590ef889e5890487dd6ec2040f6b0cc4
BOT=d61521889083f7a47da6bce3bd77b569c7f128b7ad966dd71fd21b2c2c24c673
BACKUP=58277debc4bacada7d26daebbc9eccf5d0249daaa7f125aae02045c36395dd43
PROXY=fd0ce7886067a86f6d4e3258f4e781db818bdeb5cf197825db847f5c6a5b532a
MISSING=0000000000000000000000000000000000000000000000000000000000000000
ANC=1111111111111111111111111111111111111111111111111111111111111111
VOL1=omp-test-ollama
VOL2=omp-stage3-fresh-prep-20261026-181404

die() { echo "FAIL: $*"; exit 1; }
declare -a TEMPS=()
cleanup() {
  local d
  for d in "${TEMPS[@]}"; do
    [ -n "$d" ] && rm -rf -- "$d"
  done
}
trap cleanup EXIT

# Bash resolves `stat` to its builtin before PATH, so a PATH stub cannot reach
# the production script. Export a function; it honours the mock's birth-time
# injection and otherwise defers to the real binary.
stat() {
  if [ -n "${MOCK_STATE-}" ] && [ -f "$MOCK_STATE/no_birth" ] &&
    [ "${1-}" = -c ] && [ "${2-}" = '%d|%i|%w' ]; then
    printf '49|12345|-\n'
    return 0
  fi
  /usr/bin/stat "$@"
}
export -f stat

SELECTED=("$@")

setup() {
  T=$(mktemp -d /tmp/energymk-approved-cleanup.XXXXXX)
  TEMPS+=("$T")
  S=$T/state
  C=$S/canonical
  mkdir -p "$S" "$T/bin" "$C" \
    "$T/home/.local/share/containers/storage/volumes" \
    "$T/repo/temp/named-profiles-disposable.2230vm8l"
  : >"$S/images.tsv"
  : >"$S/tags.tsv"
  : >"$S/containers.tsv"
  : >"$S/running"
  : >"$S/all"
  : >"$S/volumes.tsv"

  cat >"$T/bin/podman" <<'STUB'
#!/usr/bin/env bash
set -Eeuo pipefail
S=$MOCK_STATE
stop() { echo "$*" >&2; exit 1; }
row() { awk -F'\t' -v i="$1" '$1==i{print;exit}' "$S/images.tsv"; }
field() { awk -F'\t' -v i="$1" -v n="$2" '$1==i{print $n;exit}' "$S/images.tsv"; }
tag_id() { awk -F'\t' -v r="$1" '$1==r{print $2;exit}' "$S/tags.tsv"; }
resolve() {
  local a=$1 id
  if [[ "$a" == *:* ]]; then id=$(tag_id "$a"); else id=$a; fi
  [ -n "$id" ] || return 1
  [ -n "$(row "$id")" ] || return 1
  printf '%s' "$id"
}

replace_volume() {
  local d="$MOCK_VOL_ROOT/$1"
  [ -n "${MOCK_VOL_ROOT-}" ] || stop "no mock volume root"
  rm -rf -- "$d"
  mkdir -p -- "$d/_data"
  printf 'replacement\n' >"$d/_data/sentinel"
}
fire_hooks() {
  [ "$1" = 2 ] || return 0
  if [ -f "$S/race_image" ]; then
    cat "$S/canonical/task83.img" >>"$S/images.tsv"
    cat "$S/canonical/task83.tag" >>"$S/tags.tsv"
    echo "race: image appeared" >&2
  fi
  if [ -f "$S/race_intermediate" ]; then
    cat "$S/canonical/i3.img" >>"$S/images.tsv"
    echo "race: intermediate appeared" >&2
  fi
  if [ -f "$S/race_volume" ]; then
    cat "$S/canonical/vol1.tsv" >>"$S/volumes.tsv"
    echo "race: volume appeared" >&2
  fi
  if [ -f "$S/depart_image" ]; then
    awk -F'\t' -v i="$TASK83" '$1!=i' "$S/images.tsv" >"$S/x" && mv "$S/x" "$S/images.tsv"
    awk -F'\t' -v i="$TASK83" '$2!=i' "$S/tags.tsv" >"$S/x" && mv "$S/x" "$S/tags.tsv"
    echo "race: image departed" >&2
  fi
  if [ -f "$S/depart_volume" ]; then
    awk -F'\t' -v n="$VOL1" '$1!=n' "$S/volumes.tsv" >"$S/x" && mv "$S/x" "$S/volumes.tsv"
    echo "race: volume departed" >&2
  fi
  if [ -f "$S/race_tag" ]; then
    awk -F'\t' -v i="$TASK83" 'BEGIN{OFS="\t"} $1==i{$3="[\"localhost/task83-run11:prepared\",\"localhost/other:extra\"]"} 1' \
      "$S/images.tsv" >"$S/x" && mv "$S/x" "$S/images.tsv"
    echo "race: tag added" >&2
  fi
  if [ -f "$S/replace_volume" ]; then
    replace_volume "$VOL1"
    echo "race: volume replaced" >&2
  fi
}
case "$1" in
  image)
    if [ "${2-}" = exists ]; then
      id=$(resolve "${3-}") || exit 1
      if [ -f "$S/image_exists_error" ]; then
        echo "Error: image storage is unavailable" >&2
        exit 125
      fi
      exit 0
    fi
    [ "${2-}" = inspect ] || stop "bad image command"
    shift 2
    fmt=
    if [ "${1-}" = -f ] || [ "${1-}" = --format ]; then fmt=$2; shift 2; fi
    [ "$#" -gt 0 ] || stop "missing image ID"
    for a in "$@"; do
      id=$(resolve "$a") || stop "no such image: $a"
      if [ -z "$fmt" ] && [ -f "$S/image_inspect_error" ]; then
        echo "Error: image storage is unavailable" >&2
        exit 125
      fi
      if [ -z "$fmt" ]; then
        printf '{"Id":"%s"}\n' "$id"
        continue
      fi
      case "$fmt" in
        '{{.Id}}') printf '%s\n' "$id" ;;
        '{{.Size}}') field "$id" 4 ;;
        '{{.Parent}}') field "$id" 2 ;;
        '{{json .RepoTags}}') field "$id" 3 ;;
        '{{.Id}}|{{.Parent}}')
          awk -F'\t' -v i="$id" '$1==i{printf "%s|%s\n",$1,$2;exit}' "$S/images.tsv" ;;
        *) stop "unsupported image format: $fmt" ;;
      esac
    done
    ;;
  images)
    p=$(cat "$S/childpass" 2>/dev/null || echo 0); p=$((p+1)); echo "$p" >"$S/childpass"
    awk -F'\t' '{print $1}' "$S/images.tsv"
    ;;
  ps)
    if [ "${2-}" != -a ]; then
      p=$(cat "$S/pass" 2>/dev/null || echo 0); p=$((p+1)); echo "$p" >"$S/pass"
      fire_hooks "$p"
      cat "$S/running"
    else
      cat "$S/all"
    fi
    ;;
  inspect)
    [ "${2-}" = -f ] || stop "bad container inspect"
    fmt=$3; name=$4
    awk -F'\t' -v n="$name" '$1==n{found=1} END{if(!found) exit 1}' "$S/containers.tsv" ||
      stop "no such container: $name"
    case "$fmt" in
      '{{.Image}}') awk -F'\t' -v n="$name" '$1==n{print $2;exit}' "$S/containers.tsv" ;;
      *Mounts*) awk -F'\t' -v n="$name" '$1==n{print $3;exit}' "$S/containers.tsv" | tr ',' '\n' ;;
      *) stop "unsupported container format: $fmt" ;;
    esac
    ;;
  rmi)
    no_prune=0
    rest=()
    for a in "$@"; do
      case "$a" in
        --no-prune) no_prune=1 ;;
        -f|--force|--all) stop "destructive rmi option not permitted: $a" ;;
        *) rest+=("$a") ;;
      esac
    done
    id=${rest[${#rest[@]}-1]}
    printf 'rmi\t%s\t%s\n' "$id" "$no_prune" >>"$S/rmi_flags"
    parents=$(awk -F'\t' -v i="$id" '$1==i{print $2}' "$S/images.tsv")
    kids=$(awk -F'\t' -v i="$id" '$2==i{print $1}' "$S/images.tsv")
    [ -z "$kids" ] || stop "child images exist for $id"
    awk -F'\t' -v i="$id" '$1!=i' "$S/images.tsv" >"$S/x" && mv "$S/x" "$S/images.tsv"
    awk -F'\t' -v i="$id" '$2!=i' "$S/tags.tsv" >"$S/x" && mv "$S/x" "$S/tags.tsv"
    printf 'image\t%s\t%s\n' "$(cat "$S/childpass" 2>/dev/null || echo 0)" "$id" >>"$S/removed"
    # Model Podman's default dangling-image prune: without --no-prune, an
    # untagged parent left childless by this removal is removed incidentally.
    if [ "$no_prune" -eq 0 ]; then
      for p in $parents; do
        [ -n "$p" ] || continue
        tags=$(awk -F'\t' -v i="$p" '$1==i{print $3}' "$S/images.tsv")
        [ "$tags" = '[]' ] || continue
        remaining=$(awk -F'\t' -v i="$p" '$2==i{print $1}' "$S/images.tsv")
        [ -z "$remaining" ] || continue
        awk -F'\t' -v i="$p" '$1!=i' "$S/images.tsv" >"$S/x" && mv "$S/x" "$S/images.tsv"
        printf 'pruned\t%s\n' "$p" >>"$S/pruned"
      done
    fi
    ;;
  volume)
    case "${2-}" in
      exists)
        name=${3-}
        [ -n "$name" ] || stop "missing volume name"
        # Exit 1 means genuinely absent; >1 is an inspection/storage error.
        if [ -f "$S/exists_fail" ]; then
          echo "Error: volume storage is unavailable" >&2
          exit 125
        fi
        if awk -F'\t' -v n="$name" '$1==n{f=1} END{exit f?0:1}' "$S/volumes.tsv"; then
          exit 0
        fi
        exit 1
        ;;
      inspect)
        shift 2
        fmt=
        if [ "${1-}" = -f ] || [ "${1-}" = --format ]; then fmt=$2; shift 2; fi
        name=$1
        # An existing volume whose inspect fails must never look absent.
        if [ -f "$S/inspect_fail" ]; then
          echo "Error: volume storage is unavailable" >&2
          exit 125
        fi
        line=$(awk -F'\t' -v n="$name" '$1==n{print;exit}' "$S/volumes.tsv")
        [ -n "$line" ] || stop "no such volume: $name"
        if [ -n "$fmt" ]; then
          n=$(cat "$S/volfmtpass" 2>/dev/null || echo 0); n=$((n + 1)); echo "$n" >"$S/volfmtpass"
          if [ -f "$S/late_volume" ] && [ "$n" -eq 5 ]; then
            replace_volume "$VOL2"
            : >"$S/late_volume_fired"
          fi
          awk -F'\t' -v n="$name" '$1==n{printf "%s|%s|%s\n",$1,$2,$3;exit}' "$S/volumes.tsv"
        else
          printf '%s\n' "$line"
        fi
        ;;
      rm)
        name=$3
        awk -F'\t' -v n="$name" '$1!=n' "$S/volumes.tsv" >"$S/x" && mv "$S/x" "$S/volumes.tsv"
        [ -z "${MOCK_VOL_ROOT-}" ] || rm -rf -- "$MOCK_VOL_ROOT/$name"
        printf 'volume\t%s\n' "$name" >>"$S/removed"
        ;;
      *) stop "bad volume command" ;;
    esac
    ;;
  *) stop "unsupported podman command: $1" ;;
esac
STUB
  chmod +x "$T/bin/podman"

  printf '%s\t%s\t%s\t%s\n' "$TASK83" "$I1" '["localhost/task83-run11:prepared"]' 2898646744 >"$C/task83.img"
  printf '%s\t%s\n' 'localhost/task83-run11:prepared' "$TASK83" >"$C/task83.tag"
  printf '%s\t%s\t%s\t%s\n' "$I3" "$I4" '[]' 1 >"$C/i3.img"
  printf '%s\tlocal\t%s\n' "$VOL1" \
    "$T/home/.local/share/containers/storage/volumes/$VOL1/_data" >"$C/vol1.tsv"

  cat "$C/task83.img" >>"$S/images.tsv"
  printf '%s\t%s\t%s\t%s\n' "$ACCEPT" '' '["localhost/omp-station-acceptance-nss-complete:20261103"]' 2889675687 >>"$S/images.tsv"
  printf '%s\t%s\t%s\t%s\n' "$PLAY" '' '["mcr.microsoft.com/playwright:v1.52.0-noble"]' 4859266814 >>"$S/images.tsv"
  printf '%s\t%s\t%s\t%s\n' "$I1" "$I2" '[]' 1 >>"$S/images.tsv"
  printf '%s\t%s\t%s\t%s\n' "$I2" "$I3" '[]' 1 >>"$S/images.tsv"
  cat "$C/i3.img" >>"$S/images.tsv"
  printf '%s\t%s\t%s\t%s\n' "$I4" "$I5" '[]' 1 >>"$S/images.tsv"
  printf '%s\t%s\t%s\t%s\n' "$I5" "$PLAY" '[]' 1 >>"$S/images.tsv"
  for pair in "$TASK83|localhost/task83-run11:prepared" \
    "$ACCEPT|localhost/omp-station-acceptance-nss-complete:20261103" \
    "$PLAY|mcr.microsoft.com/playwright:v1.52.0-noble" \
    "$BOT|localhost/energymk:latest" \
    "$BACKUP|localhost/energymk:rollback-dnem-20261204T135853Z" \
    "$BACKUP|localhost/energymk:backup-pre-dnem-20261204T140040Z" \
    "$PROXY|localhost/energymk-proxy:1.27.5" \
    "$PROXY|localhost/energymk-proxy:rollback-dnem-20261204T135853Z"; do
    printf '%s\t%s\n' "${pair#*|}" "${pair%%|*}" >>"$S/tags.tsv"
  done
  printf '%s\t%s\t%s\n' "$BOT" '' '[]' >>"$S/images.tsv"
  printf '%s\t%s\t%s\n' "$BACKUP" '' '[]' >>"$S/images.tsv"
  printf '%s\t%s\t%s\n' "$PROXY" '' '[]' >>"$S/images.tsv"
  printf 'deploy_bot_1\t%s\t-\n' "$BOT" >>"$S/containers.tsv"
  printf 'deploy_proxy_1\t%s\t-\n' "$PROXY" >>"$S/containers.tsv"
  printf 'deploy_bot_1\ndeploy_proxy_1\n' >"$S/running"
  cp "$S/running" "$S/all"
  for v in "$VOL1" "$VOL2"; do
    d="$T/home/.local/share/containers/storage/volumes/$v/_data"
    mkdir -p "$d"; printf 'keep\n' >"$d/sentinel"
    printf '%s\tlocal\t%s\n' "$v" "$d" >>"$S/volumes.tsv"
  done
  printf 'evidence\n' >"$T/repo/temp/named-profiles-disposable.2230vm8l/old-evidence"

  stub_selfcheck
}

stub_selfcheck() {
  local p=$T/bin/podman
  MOCK_STATE="$S" MOCK_REPO="$T/repo" "$p" image inspect "$MISSING" >/dev/null 2>&1 &&
    die "stub: absent image inspect succeeded"
  MOCK_STATE="$S" MOCK_REPO="$T/repo" "$p" image exists "$MISSING" >/dev/null 2>&1 &&
    die "stub: absent image exists succeeded"
  MOCK_STATE="$S" MOCK_REPO="$T/repo" "$p" image exists "$TASK83" >/dev/null 2>&1 ||
    die "stub: present image exists failed"
  MOCK_STATE="$S" "$p" image inspect -f '{{.Id}}' "$MISSING" >/dev/null 2>&1 &&
    die "stub: formatted absent image inspect succeeded"
  MOCK_STATE="$S" "$p" inspect -f '{{.Image}}' missing-container >/dev/null 2>&1 &&
    die "stub: absent container inspect succeeded"
  MOCK_STATE="$S" "$p" volume exists "$MISSING" >/dev/null 2>&1 &&
    die "stub: absent volume exists succeeded"
  MOCK_STATE="$S" "$p" volume exists "$VOL1" >/dev/null 2>&1 ||
    die "stub: present volume exists failed"
: >"$S/no_birth"
[ "$(MOCK_STATE="$S" bash -c 'stat -c "%d|%i|%w" /')" = '49|12345|-' ] ||
  die "stub: exported stat injection ineffective"
rm -f "$S/no_birth"
[ "$(MOCK_STATE="$S" bash -c 'stat -c "%U" "$1"' _ "$T")" = "$(/usr/bin/stat -c '%U' "$T")" ] ||
  die "stub: exported stat does not fall back to the real binary"
  return 0
}

run() { # $1 answer, $2 mode
  local -a envs=(
    PATH="$T/bin:$PATH"
    HOME="$T/home"
    MOCK_STATE="$S"
    MOCK_REPO="$T/repo"
    MOCK_VOL_ROOT="$T/home/.local/share/containers/storage/volumes"
    TASK83="$TASK83"
    VOL1="$VOL1"
    VOL2="$VOL2"
    PLAY="$PLAY"
  )
  set +e
  printf '%s\n' "$1" | env "${envs[@]}" \
    bash "$SCRIPT" "$2" >"$T/out" 2>&1
  echo $? >"$T/rc"
  set -e
}

check() { grep -Fq -- "$2" "$T/out" || { echo "FAIL: $1"; cat "$T/out"; exit 1; }; echo "PASS: $1"; }
check_not() { ! grep -Fq -- "$2" "$T/out" || { echo "FAIL: $1"; cat "$T/out"; exit 1; }; echo "PASS: $1"; }
rc_is() {
  local got; got=$(cat "$T/rc")
  [ "$got" = "$1" ] || { echo "FAIL: rc $got != $1"; cat "$T/out"; exit 1; }
}
img_present() { awk -F'\t' -v i="$1" '$1==i{f=1} END{exit f?0:1}' "$S/images.tsv"; }
vol_present() { awk -F'\t' -v n="$1" '$1==n{f=1} END{exit f?0:1}' "$S/volumes.tsv"; }
temp_intact() {
  local d="$T/repo/temp/named-profiles-disposable.2230vm8l"
  [ -d "$d" ] && [ ! -L "$d" ] && [ "$(cat "$d/old-evidence" 2>/dev/null)" = evidence ]
}
no_removals() {
  [ ! -s "$S/removed" ] || { echo "FAIL: removal before guard stopped the run"; cat "$S/removed"; exit 1; }
}
drop_image() {
  local id=$1
  awk -F'\t' -v i="$id" '$1!=i' "$S/images.tsv" >"$S/x" && mv "$S/x" "$S/images.tsv"
  awk -F'\t' -v i="$id" '$2!=i' "$S/tags.tsv" >"$S/x" && mv "$S/x" "$S/tags.tsv"
}
drop_volume() {
  awk -F'\t' -v n="$1" '$1!=n' "$S/volumes.tsv" >"$S/x" && mv "$S/x" "$S/volumes.tsv"
}

vol_replaced() { grep -Fxq 'replacement' "$T/home/.local/share/containers/storage/volumes/$1/_data/sentinel"; }

# 1. Default dry-run.
case_1() {
setup; run "" ""; rc_is 0; check "dry-run says no removal" 'nothing was removed'
temp_intact || die "temp sentinel lost by dry-run"; img_present "$TASK83" || die "image removed by dry-run"
no_removals; echo "PASS: dry-run no-op, temp sentinel intact"
}

# 2. Decline.
case_2() {
setup; run n --apply; rc_is 0; check "decline no-op" 'Declined'
temp_intact || die "temp sentinel lost on decline"; no_removals
echo "PASS: decline no-op, temp sentinel intact"
}

# 3. Approved deletion, leaf-to-root order, fresh child map per intermediate.
case_3() {
setup; run y --apply; rc_is 0
for id in "$TASK83" "$ACCEPT" "$PLAY" "$I1" "$I2" "$I3" "$I4" "$I5"; do
  img_present "$id" && die "image survived: $id"
done
vol_present "$VOL1" && die "volume survived: $VOL1"
vol_present "$VOL2" && die "volume survived: $VOL2"
temp_intact || die "temp sentinel lost by approved apply"
img_present "$BOT" || die "protected bot removed"
img_present "$PROXY" || die "protected proxy removed"
mapfile -t order < <(awk -F'\t' '$1=="image"{print $3}' "$S/removed")
mapfile -t tokens < <(awk -F'\t' '$1=="image"{print $2}' "$S/removed")
expected=("$TASK83" "$I1" "$I2" "$I3" "$I4" "$I5" "$PLAY" "$ACCEPT")
[ "${#order[@]}" -eq "${#expected[@]}" ] || die "unexpected removal count: ${#order[@]}"
for i in "${!expected[@]}"; do
  [ "${order[$i]}" = "${expected[$i]}" ] || die "wrong removal order at $i: ${order[$i]}"
done
for ((i = 1; i <= 5; i++)); do
  [ "${tokens[$i]}" -gt "${tokens[$i-1]}" ] || die "intermediate $i used a stale child map"
done
echo "PASS: approved deletion only, leaf-to-root, temp sentinel intact"
}

# 4. Extra tag on approved image.
case_4() {
setup
awk -F'\t' -v i="$TASK83" 'BEGIN{OFS="\t"} $1==i{$3="[\"localhost/task83-run11:prepared\",\"localhost/other:extra\"]"} 1' \
  "$S/images.tsv" >"$S/x" && mv "$S/x" "$S/images.tsv"
run y --apply; rc_is 1; check "extra tag rejected" 'unexpected tags'
no_removals; img_present "$TASK83" || die "tagged image removed"
temp_intact || die "temp sentinel lost"
echo "PASS: shared tag exclusion, temp intact"
}

# 5. Container uses approved image.
case_5() {
setup
printf 'test_user\t%s\t-\n' "$PLAY" >>"$S/containers.tsv"
printf 'test_user\n' >>"$S/running"; printf 'test_user\n' >>"$S/all"
run y --apply; rc_is 1; check "container use rejected" 'used by a container'
no_removals; img_present "$PLAY" || die "used image removed"
temp_intact || die "temp sentinel lost"
echo "PASS: container-use exclusion, temp intact"
}

# 6. Unapproved child of intermediate.
case_6() {
setup
printf '%s\t%s\t%s\t1\n' "${BOT}child" "$I5" '[]' >>"$S/images.tsv"
run y --apply; rc_is 1; check "unapproved child rejected" 'unapproved child'
no_removals; img_present "$I5" || die "intermediate removed"
temp_intact || die "temp sentinel lost"
echo "PASS: intermediate exclusivity exclusion, temp intact"
}

# 7. Symlinked volume path.
case_7() {
setup
v="$T/home/.local/share/containers/storage/volumes/$VOL1"
mv "$v" "$v-real"; ln -s "$v-real" "$v"
run y --apply; rc_is 1; check "symlinked volume path rejected" 'refusing symlink'
no_removals; vol_present "$VOL1" || die "symlinked volume removed"
temp_intact || die "temp sentinel lost"
echo "PASS: volume symlink exclusion, temp intact"
}

# 8. Race: extra tag added after the prompt.
case_8() {
setup; : >"$S/race_tag"
run y --apply; rc_is 1; check "post-prompt tag race caught" 'unexpected tags'
check "tag race hook fired" 'race: tag added'; no_removals
img_present "$TASK83" || die "raced image removed"
temp_intact || die "temp sentinel lost"
echo "PASS: post-prompt tag race exclusion, temp intact"
}

# 9. Absent candidates at display are no-ops; the rest still delete.
case_9() {
setup
drop_image "$TASK83"; drop_volume "$VOL1"
run y --apply; rc_is 0
check "absent image reported" 'approved image already absent: localhost/task83-run11:prepared'
check "absent volume reported" "approved volume already absent: $VOL1"
if img_present "$ACCEPT"; then die "acceptance image survived"; fi
if img_present "$PLAY"; then die "playwright image survived"; fi
temp_intact || die "temp sentinel lost"
echo "PASS: absent candidates no-op, acceptance removed, temp intact"
}

# 10. Empty parent field in the TSV is not silently collapsed.
case_10() {
setup
awk -F'\t' -v i="$I3" 'BEGIN{OFS="\t"} $1==i{$2=""} 1' "$S/images.tsv" >"$S/x" && mv "$S/x" "$S/images.tsv"
run y --apply; rc_is 1; check "empty parent rejected" 'parent changed'
no_removals
echo "PASS: empty parent field exclusion"
}

# 11. Race: an initially absent approved image appears after the prompt.
case_11() {
setup; drop_image "$TASK83"; : >"$S/race_image"
run y --apply; rc_is 1; check "appeared image hook fired" 'race: image appeared'
check "appeared image rejected" 'new approved image appeared after prompt'
no_removals; img_present "$TASK83" || die "raced image removed"
echo "PASS: post-prompt image appearance stops all removals"
}

# 12. Race: an initially absent approved intermediate appears after the prompt.
case_12() {
setup; drop_image "$I3"; : >"$S/race_intermediate"
run y --apply; rc_is 1; check "appeared intermediate hook fired" 'race: intermediate appeared'
check "appeared intermediate rejected" 'new approved intermediate appeared after prompt'
no_removals; img_present "$I3" || die "raced intermediate removed"
echo "PASS: post-prompt intermediate appearance stops all removals"
}

# 13. Race: an initially absent approved volume appears after the prompt.
case_13() {
setup; drop_volume "$VOL1"; : >"$S/race_volume"
run y --apply; rc_is 1; check "appeared volume hook fired" 'race: volume appeared'
check "appeared volume rejected" 'new approved volume appeared after prompt'
no_removals; vol_present "$VOL1" || die "raced volume removed"
echo "PASS: post-prompt volume appearance stops all removals"
}

# 14. Displayed image disappears after the prompt: skip it safely.
case_14() {
setup; : >"$S/depart_image"
run y --apply; rc_is 0; check "departed image hook fired" 'race: image departed'
check "departed image skipped" "image already absent before removal: localhost/task83-run11:prepared"
if img_present "$I1" || img_present "$PLAY" || img_present "$ACCEPT"; then
  die "remaining approved images were not removed"
fi
temp_intact || die "temp sentinel lost"
echo "PASS: departed image skipped, rest removed, temp intact"
}

# 15. Displayed volume disappears after the prompt: skip it safely.
case_15() {
setup; : >"$S/depart_volume"
run y --apply; rc_is 0
check "departed volume skipped" "volume already absent before removal: $VOL1"
if vol_present "$VOL2"; then die "remaining volume not removed"; fi
for id in "$TASK83" "$ACCEPT" "$PLAY" "$I1" "$I2" "$I3" "$I4" "$I5"; do
  img_present "$id" && die "image survived: $id"
done
temp_intact || die "temp sentinel lost"
echo "PASS: departed volume skipped, rest removed, temp intact"
}

# 16. The production script has no temp deletion or inventory logic at all.
case_16() {
for token in TEMP_DIR verify_temp assert_temp_identity FROZEN_TEMP PRESENT_TEMP DISPLAY_TEMP 'rm -rf'; do
  grep -Fq "$token" "$SCRIPT" &&
    die "production script still references temp deletion logic: $token"
done
echo "PASS: temp tree fully excluded from inventory and deletion"
}

# 17. Race: a displayed volume is replaced at the same path during the prompt.
case_17() {
setup; : >"$S/replace_volume"
run y --apply; rc_is 1
check "volume replacement hook fired" 'race: volume replaced'
check "volume replacement stops before removal" "volume identity changed after prompt: $VOL1"
no_removals
vol_present "$VOL1" || die "replacement volume vanished"
vol_replaced "$VOL1" || die "replacement volume data was overwritten"
temp_intact || die "temp sentinel lost by replacement test"
echo "PASS: prompt-time volume replacement stops all removals, temp intact"
}

# 18. Late volume replacement is caught by the per-item check, before that
# volume's removal; earlier removals are not rolled back.
case_18() {
setup; : >"$S/late_volume"
run y --apply; rc_is 1
[ -f "$S/late_volume_fired" ] || die "late volume hook did not fire"
check "late volume identity caught" "volume identity changed before removal: $VOL2"
vol_present "$VOL2" || die "late replacement volume was removed"
vol_replaced "$VOL2" || die "late replacement volume data lost"
mapfile -t late_vols < <(awk -F'\t' '$1=="volume"{print $2}' "$S/removed")
[ "${#late_vols[@]}" -eq 1 ] && [ "${late_vols[0]}" = "$VOL1" ] ||
  die "unexpected volume removals after late mismatch: ${late_vols[*]-}"
temp_intact || die "temp sentinel lost"
echo "PASS: late volume replacement survives; no subsequent volume removal"
}

# 19. Fail closed when birth time is unavailable.
case_19() {
setup; : >"$S/no_birth"
run y --apply; rc_is 1
check "missing birth rejected" 'cannot freeze volume identity: omp-test-ollama'
no_removals
vol_present "$VOL1" || die "volume removed without birth identity"
temp_intact || die "temp sentinel lost"
echo "PASS: missing birth time fails closed before any removal"
}

# 20. Approved removals must not prune unlisted ancestor images.
case_20() {
setup
awk -F'\t' -v i="$ACCEPT" -v a="$ANC" 'BEGIN{OFS="\t"} $1==i{$2=a} 1' \
  "$S/images.tsv" >"$S/x" && mv "$S/x" "$S/images.tsv"
printf '%s\t%s\t%s\t%s\n' "$ANC" '' '[]' 1 >>"$S/images.tsv"
run y --apply; rc_is 0
img_present "$ANC" || die "unlisted ancestor image was pruned"
[ ! -s "$S/pruned" ] || die "dangling image was pruned: $(cat "$S/pruned")"
mapfile -t prune_flags < <(awk -F'\t' '$1=="rmi"{print $3}' "$S/rmi_flags")
[ "${#prune_flags[@]}" -eq 8 ] || die "unexpected rmi count: ${#prune_flags[@]}"
for f in "${prune_flags[@]}"; do
  [ "$f" = 1 ] || die "an approved image removal omitted --no-prune"
done
temp_intact || die "temp sentinel lost"
echo "PASS: unlisted ancestor preserved; all approved removals used --no-prune"
}
# 21. A present volume whose inspect fails is an error, never "absent".
case_21() {
setup; : >"$S/inspect_fail"
run y --apply; rc_is 1
check "inspection failure rejected" 'cannot inspect volume omp-test-ollama'
check "inspection failure does not claim absence" 'refusing to assume it is absent'
no_removals
vol_present "$VOL1" || die "volume removed after failed inspect"
temp_intact || die "temp sentinel lost"
echo "PASS: volume inspect failure fails closed before any removal"
}

# 22. When inspect and the existence fallback both hit a storage error, the
# volume is not treated as genuinely absent.
case_22() {
setup; : >"$S/inspect_fail"; : >"$S/exists_fail"
run y --apply; rc_is 1
check "existence storage error rejected" 'cannot determine volume existence for omp-test-ollama'
no_removals
vol_present "$VOL1" || die "volume removed after failed existence check"
temp_intact || die "temp sentinel lost"
echo "PASS: volume existence storage error fails closed before any removal"
}
# 23. A failed plain image inspect is an inspection error, never "absent".
case_23() {
  setup; : >"$S/image_inspect_error"
  run y --apply; rc_is 1
  check "image inspect error rejected" 'cannot inspect image'
  check "inspect error not read as absence" 'refusing to assume it is absent'
  no_removals
  for id in "$TASK83" "$ACCEPT" "$PLAY" "$I1" "$I2" "$I3" "$I4" "$I5"; do
    img_present "$id" || die "image removed despite inspect error: $id"
  done
  vol_present "$VOL1" && vol_present "$VOL2" || die "volume removed despite inspect error"
  temp_intact || die "temp sentinel lost"
  echo "PASS: image inspection error stops every removal"
}

# 24. When inspect and the existence fallback both fail, the image is not
# treated as genuinely absent either.
case_24() {
  setup; : >"$S/image_inspect_error"; : >"$S/image_exists_error"
  run y --apply; rc_is 1
  check "image existence storage error rejected" 'cannot determine image existence for'
  no_removals
  img_present "$TASK83" || die "image removed after existence storage error"
  temp_intact || die "temp sentinel lost"
  echo "PASS: image existence storage error stops every removal"
}

CASES=("${SELECTED[@]}")
if [ "${#CASES[@]}" -eq 0 ]; then
  CASES=(1 2 3 4 5 6 7 8 9 10 11 12 13 14 15 16 17 18 19 20 21 22 23 24)
fi
for c in "${CASES[@]}"; do
  case "$c" in
    ''|*[!0-9]*) die "usage: $0 [case-number ...] (valid 1-24)" ;;
  esac
  declare -F "case_$c" >/dev/null || die "unknown case: $c (valid 1-24)"
  "case_$c"
done
echo "ALL MOCK SAFETY CASES PASSED"
