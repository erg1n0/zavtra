#!/usr/bin/env bash
# Offline safety tests for deploy/cleanup-dnem-build-cache.sh.
# Stubs podman and stat with a throwaway HOME and state directory: no live
# image, container or cache is touched. A stub self-check proves the fixture
# models Podman's default dangling-parent prune, the image-existence fallback
# and birth-time injection, so the inspection/identity cases cannot pass
# vacuously. Run a subset by number: $0 1 3 8
set -Eeuo pipefail
export LC_ALL=C LANG=C

ROOT=$(cd "$(dirname "$0")/../.." && pwd)
SCRIPT=$ROOT/deploy/cleanup-dnem-build-cache.sh
bash -n "$SCRIPT" || { echo "FAIL: bash -n production script"; exit 1; }
echo "PASS: bash -n production script"

CAND=0ffcb269983e76f629606b1298fa72792fd3e9553f273aa06019787e9b741d46
ANC=1111111111111111111111111111111111111111111111111111111111111111
BOT=d61521889083f7a47da6bce3bd77b569c7f128b7ad966dd71fd21b2c2c24c673
ROLLBACK=58277debc4bacada7d26daebbc9eccf5d0249daaa7f125aae02045c36395dd43
PROXY=fd0ce7886067a86f6d4e3258f4e781db818bdeb5cf197825db847f5c6a5b532a
MISSING=0000000000000000000000000000000000000000000000000000000000000000

die() { echo "FAIL: $*"; exit 1; }
declare -a TEMPS=()
cleanup() {
  local d
  for d in "${TEMPS[@]}"; do
    [ -n "$d" ] && rm -rf -- "$d"
  done
}
trap cleanup EXIT

# Bash resolves `stat` ahead of PATH here, so export a function: it honours
# the mock's birth-time/injection markers and otherwise uses the real binary.
stat() {
  local -a args=("$@")
  if [ -n "${MOCK_STATE-}" ] && [ "${1-}" = -c ]; then
    if [ -f "$MOCK_STATE/no_birth" ] && [ "${2-}" = '%d|%i|%w' ]; then
      printf '49|12345|-\n'
      return 0
    fi
    if [ "${2-}" = '%d|%i|%w' ]; then
      local dir=${3-}
      [ "$dir" = -- ] && dir=${4-}
      if [ -f "$MOCK_STATE/cache_stat_fail" ] && [ "$dir" = "${MOCK_CACHE_DIR-}" ]; then
        return 1
      fi
      if [ -f "$MOCK_STATE/late_cache" ] && [ "$dir" = "${MOCK_CACHE_DIR-}" ]; then
        local n
        n=$(cat "$MOCK_STATE/stat_count" 2>/dev/null || echo 0)
        n=$((n + 1))
        printf '%s' "$n" >"$MOCK_STATE/stat_count"
        if [ "$n" -eq "${MOCK_LATE_N:-3}" ]; then
          rm -rf -- "$dir"
          mkdir -p -- "$dir"
          printf 'replacement\n' >"$dir/payload"
          : >"$MOCK_STATE/late_fired"
        fi
      fi
    fi
  fi
  /usr/bin/stat "${args[@]}"
}
export -f stat

SELECTED=("$@")

setup() {
  T=$(mktemp -d /tmp/energymk-dnem-cleanup.XXXXXX)
  TEMPS+=("$T")
  S=$T/state
  PIPE_CACHE="$T/home/.cache/pip"
  mkdir -p "$S" "$T/bin" "$PIPE_CACHE" "$T/home/.cache/unlisted"
  printf 'payload\n' >"$PIPE_CACHE/payload"
  printf 'keep\n' >"$T/home/.cache/unlisted/sentinel"
  : >"$S/pruned"
  : >"$S/removed"
  : >"$S/rmi_flags"

  cat >"$T/bin/podman" <<'STUB'
#!/usr/bin/env bash
set -Eeuo pipefail
S=$MOCK_STATE
stop() { echo "$*" >&2; exit 1; }
has() { awk -F'\t' -v i="$1" '$1==i{f=1} END{exit f?0:1}' "$S/images.tsv"; }
get() { awk -F'\t' -v i="$1" -v n="$2" '$1==i{print $n;exit}' "$S/images.tsv"; }
tagged() { awk -F'\t' -v i="$1" '$2==i{f=1} END{exit f?0:1}' "$S/tags.tsv"; }
resolve() {
  local a=$1 id
  id=$(awk -F'\t' -v r="$a" '$1==r{print $2;exit}' "$S/tags.tsv")
  [ -n "$id" ] || id=$a
  has "$id" || return 1
  printf '%s' "$id"
}

cmd=$1
shift
case "$cmd" in
  image)
    if [ "${1-}" = exists ]; then
      id=$(resolve "${2-}") || exit 1
      if [ -f "$S/image_exists_error" ]; then
        echo "Error: image storage is unavailable" >&2
        exit 125
      fi
      exit 0
    fi
    [ "${1-}" = inspect ] || stop "bad image command"
    shift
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
        '{{.Size}}') get "$id" 3 ;;
        *) stop "unsupported image format: $fmt" ;;
      esac
    done
    ;;
  images)
    dangling=0
    for a in "$@"; do
      [ "$a" = dangling=true ] && dangling=1
    done
    if [ "$dangling" -eq 1 ]; then
      awk -F'\t' '$4==1{print $1}' "$S/images.tsv"
    else
      if [ -f "$S/images_list_error" ]; then
        echo "Error: cannot list images" >&2
        exit 125
      fi
      while IFS=$'\t' read -r id _ _ _; do
        mapfile -t refs < <(awk -F'\t' -v i="$id" '$2==i{print $1}' "$S/tags.tsv")
        if [ "${#refs[@]}" -eq 0 ]; then
          printf '<none>:<none> %s\n' "$id"
        else
          for r in "${refs[@]}"; do printf '%s %s\n' "$r" "$id"; done
        fi
      done <"$S/images.tsv"
    fi
    ;;
  ps)
    printf 'deploy_bot_1\ndeploy_proxy_1\n'
    ;;
  inspect)
    [ "${1-}" = -f ] || stop "bad container inspect"
    fmt=$2
    name=$3
    [ "$fmt" = '{{.Image}}' ] || stop "unsupported container format: $fmt"
    case "$name" in
      deploy_bot_1) printf '%s\n' "$MOCK_BOT_ID" ;;
      deploy_proxy_1) printf '%s\n' "$MOCK_PROXY_ID" ;;
      *) stop "no such container: $name" ;;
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
    [ "${#rest[@]}" -gt 0 ] || stop "missing rmi target"
    id=$(resolve "${rest[${#rest[@]}-1]}") || stop "no such image"
    printf 'rmi\t%s\t%s\n' "$id" "$no_prune" >>"$S/rmi_flags"
    kids=$(awk -F'\t' -v i="$id" '$2==i{print $1}' "$S/images.tsv")
    [ -z "$kids" ] || stop "child images exist for $id"
    parents=$(get "$id" 2)
    awk -F'\t' -v i="$id" '$1!=i' "$S/images.tsv" >"$S/x" && mv "$S/x" "$S/images.tsv"
    printf 'image\t%s\n' "$id" >>"$S/removed"
    # Model Podman's default dangling-image prune: without --no-prune, an
    # untagged parent left childless by this removal is deleted incidentally.
    if [ "$no_prune" -eq 0 ]; then
      for p in $parents; do
        [ -n "$p" ] || continue
        tagged "$p" && continue
        [ -z "$(awk -F'\t' -v i="$p" '$2==i{print $1}' "$S/images.tsv")" ] || continue
        awk -F'\t' -v i="$p" '$1!=i' "$S/images.tsv" >"$S/x" && mv "$S/x" "$S/images.tsv"
        printf 'pruned\t%s\n' "$p" >>"$S/pruned"
      done
    fi
    ;;
  *) stop "unsupported podman command: $cmd" ;;
esac
STUB
  chmod +x "$T/bin/podman"
  printf '%s\t%s\t%s\t%s\n' "$CAND" "$ANC" 1048576 1 >"$S/images.tsv"
  printf '%s\t%s\t%s\t%s\n' "$ANC" '' 2097152 0 >>"$S/images.tsv"
  printf '%s\t%s\t%s\t%s\n' "$BOT" '' 1 0 >>"$S/images.tsv"
  printf '%s\t%s\t%s\t%s\n' "$ROLLBACK" '' 1 0 >>"$S/images.tsv"
  printf '%s\t%s\t%s\t%s\n' "$PROXY" '' 1 0 >>"$S/images.tsv"

  printf 'localhost/energymk:latest\t%s\n' "$BOT" >"$S/tags.tsv"
  printf 'localhost/energymk:rollback-dnem-20261204T135853Z\t%s\n' "$ROLLBACK" >>"$S/tags.tsv"
  printf 'localhost/energymk:backup-pre-dnem-20261204T140040Z\t%s\n' "$ROLLBACK" >>"$S/tags.tsv"
  printf 'localhost/energymk-proxy:1.27.5\t%s\n' "$PROXY" >>"$S/tags.tsv"
  printf 'localhost/energymk-proxy:rollback-dnem-20261204T135853Z\t%s\n' "$PROXY" >>"$S/tags.tsv"

  stub_selfcheck
}

img_present() { awk -F'\t' -v i="$1" '$1==i{f=1} END{exit f?0:1}' "$S/images.tsv"; }
no_removals() {
  [ ! -s "$S/removed" ] || { echo "FAIL: removal before guard stopped the run"; cat "$S/removed"; exit 1; }
}
cache_replaced() { grep -Fxq 'replacement' "$PIPE_CACHE/payload"; }

stub_selfcheck() {
  local p=$T/bin/podman
  MOCK_STATE=$S "$p" image inspect -f '{{.Id}}' "$MISSING" >/dev/null 2>&1 &&
    die "stub: absent image inspect succeeded"
  MOCK_STATE=$S "$p" image exists "$MISSING" >/dev/null 2>&1 &&
    die "stub: absent image exists succeeded"
  MOCK_STATE=$S "$p" image exists "$CAND" >/dev/null 2>&1 ||
    die "stub: present image exists failed"
  cp "$S/images.tsv" "$S/images.sav"
  MOCK_STATE=$S MOCK_BOT_ID=$BOT MOCK_PROXY_ID=$PROXY "$p" rmi "$CAND" >/dev/null 2>&1 ||
    die "stub: prune self-check rmi failed"
  img_present "$ANC" && die "stub: fixture does not model default dangling prune"
  awk -F'\t' -v i="$ANC" '$1=="pruned"&&$2==i{f=1} END{exit f?0:1}' "$S/pruned" ||
    die "stub: default prune was not recorded"
  mv "$S/images.sav" "$S/images.tsv"
  : >"$S/pruned"
  : >"$S/removed"
  : >"$S/rmi_flags"
  : >"$S/no_birth"
  [ "$(MOCK_STATE=$S MOCK_CACHE_DIR="$PIPE_CACHE" bash -c 'stat -c "%d|%i|%w" /')" = '49|12345|-' ] ||
    die "stub: exported stat injection ineffective"
  rm -f "$S/no_birth"
  local mock_owner real_owner
  mock_owner=$(MOCK_STATE=$S MOCK_CACHE_DIR="$PIPE_CACHE" bash -c 'stat -c "%U" "$1"' _ "$PIPE_CACHE")
  real_owner=$(/usr/bin/stat -c '%U' "$PIPE_CACHE")
  [ "$mock_owner" = "$real_owner" ] ||
    die "stub: exported stat does not fall back to the real binary"
}

run() { # $1 answer, $2 mode, $3 optional late-hit number
  local -a envs=(
    PATH="$T/bin:$PATH"
    HOME="$T/home"
    MOCK_STATE="$S"
    MOCK_BOT_ID="$BOT"
    MOCK_PROXY_ID="$PROXY"
    MOCK_CACHE_DIR="$PIPE_CACHE"
    MOCK_LATE_N="${3-3}"
  )
  set +e
  printf '%s\n' "$1" | env "${envs[@]}" bash "$SCRIPT" "$2" >"$T/out" 2>&1
  echo $? >"$T/rc"
  set -e
}

rc_is() {
  local got
  got=$(cat "$T/rc")
  [ "$got" = "$1" ] || { echo "FAIL: rc $got != $1"; cat "$T/out"; exit 1; }
}

check() { grep -Fq -- "$2" "$T/out" || { echo "FAIL: $1"; cat "$T/out"; exit 1; }; echo "PASS: $1"; }
check_not() { ! grep -Fq -- "$2" "$T/out" || { echo "FAIL: $1"; cat "$T/out"; exit 1; }; echo "PASS: $1"; }

# 1. Approved apply: candidate removed with --no-prune, only inventoried cache
# removed, unlisted ancestor image and unlisted cache untouched.
case_1() {
  setup; run y --apply; rc_is 0
  check "candidate removal reported" "removed dangling layer $CAND"
  img_present "$CAND" && die "candidate image survived apply"
  img_present "$ANC" || die "unlisted ancestor image was pruned"
  img_present "$BOT" || die "protected bot image removed"
  img_present "$PROXY" || die "protected proxy image removed"
  [ ! -s "$S/pruned" ] || die "dangling ancestor was pruned: $(cat "$S/pruned")"
  mapfile -t targets < <(awk -F'\t' '$1=="rmi"{print $2}' "$S/rmi_flags")
  mapfile -t flags < <(awk -F'\t' '$1=="rmi"{print $3}' "$S/rmi_flags")
  [ "${#targets[@]}" -eq 1 ] && [ "${targets[0]}" = "$CAND" ] ||
    die "unexpected image removals: ${targets[*]-}"
  for f in "${flags[@]}"; do
    [ "$f" = 1 ] || die "an image removal omitted --no-prune"
  done
  [ ! -e "$PIPE_CACHE" ] || die "rebuildable cache dir survived apply"
  [ -f "$T/home/.cache/unlisted/sentinel" ] || die "unlisted cache was touched"
  echo "PASS: explicit inventory only; unlisted ancestor and cache preserved"
}

# 2. Default inventory is read-only.
case_2() {
  setup; run n ""; rc_is 0
  check "inventory only" 'INVENTORY ONLY'
  no_removals
  img_present "$CAND" || die "candidate removed by inventory"
  [ -f "$PIPE_CACHE/payload" ] || die "cache removed by inventory"
  echo "PASS: inventory run removes nothing"
}

# 3. A failed plain image inspect is an error, never "already absent".
case_3() {
  setup; : >"$S/image_inspect_error"
  run y --apply; rc_is 1
  check "image inspect error rejected" 'cannot inspect image'
  check "inspect error not read as absence" 'refusing to assume it is absent'
  no_removals
  img_present "$CAND" || die "candidate removed despite inspect error"
  [ -f "$PIPE_CACHE/payload" ] || die "cache removed despite inspect error"
  echo "PASS: candidate image inspection error stops every removal"
}

# 4. Inspect plus the existence fallback both fail: no absence assumption.
case_4() {
  setup; : >"$S/image_inspect_error"; : >"$S/image_exists_error"
  run y --apply; rc_is 1
  check "image existence storage error rejected" 'cannot determine image existence for'
  no_removals
  img_present "$CAND" || die "candidate removed after existence error"
  [ -f "$PIPE_CACHE/payload" ] || die "cache removed after existence error"
  echo "PASS: candidate existence storage error stops every removal"
}

# 5. The image-reference listing error must not be swallowed as "untagged".
case_5() {
  setup; : >"$S/images_list_error"
  run y --apply; rc_is 1
  check "image listing error rejected" 'cannot list images'
  no_removals
  img_present "$CAND" || die "candidate removed after image listing error"
  [ -f "$PIPE_CACHE/payload" ] || die "cache removed after image listing error"
  echo "PASS: image listing error stops every removal"
}

# 6. A cache dir with no birth time fails closed before any removal.
case_6() {
  setup; : >"$S/no_birth"
  run y --apply; rc_is 1
  check "missing cache birth rejected" 'cannot freeze cache identity'
  no_removals
  img_present "$CAND" || die "candidate removed without cache birth identity"
  [ -f "$PIPE_CACHE/payload" ] || die "cache removed without birth identity"
  echo "PASS: missing cache birth time stops every removal"
}

# 7. A stat error while freezing cache identity fails closed.
case_7() {
  setup; : >"$S/cache_stat_fail"
  run y --apply; rc_is 1
  check "cache stat failure rejected" 'cannot freeze cache identity'
  no_removals
  img_present "$CAND" || die "candidate removed after cache stat failure"
  [ -f "$PIPE_CACHE/payload" ] || die "cache removed after stat failure"
  echo "PASS: cache identity inspection error stops every removal"
}

# 8. A cache dir replaced after the prompt but before its own removal is
# caught by the immediate pre-deletion identity check; its data survives.
case_8() {
  setup; : >"$S/late_cache"
  run y --apply; rc_is 1
  [ -f "$S/late_fired" ] || die "late cache hook did not fire"
  check "late cache identity caught" 'cache identity changed before removal'
  cache_replaced || die "late replacement cache data was overwritten"
  [ -d "$PIPE_CACHE" ] || die "replaced cache directory was removed"
  echo "PASS: late cache identity mismatch prevents recursive deletion"
}

# 9. A replacement during the prompt is caught by the post-prompt recheck,
# before even the image removal.
case_9() {
  setup; : >"$S/late_cache"
  run y --apply 2; rc_is 1
  [ -f "$S/late_fired" ] || die "prompt-time cache hook did not fire"
  check "prompt cache identity caught" 'cache identity changed after prompt'
  no_removals
  cache_replaced || die "prompt-time replacement cache data was overwritten"
  echo "PASS: prompt-time cache identity mismatch stops every removal"
}

CASES=("${SELECTED[@]}")
if [ "${#CASES[@]}" -eq 0 ]; then
  CASES=(1 2 3 4 5 6 7 8 9)
fi
for c in "${CASES[@]}"; do
  case "$c" in
    ''|*[!0-9]*) die "usage: $0 [case-number ...] (valid 1-9)" ;;
  esac
  declare -F "case_$c" >/dev/null || die "unknown case: $c (valid 1-9)"
  "case_$c"
done
echo "ALL MOCK DNEM CLEANUP CASES PASSED"
