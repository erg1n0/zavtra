#!/usr/bin/env bash
# Offline safety tests for deploy/cleanup-dnem-build-cache.sh.
# Stubs podman with a throwaway HOME and state dir: no live image, container or
# cache is touched. A stub self-check proves the fixture models Podman's
# default dangling-parent prune, so the ancestor case below cannot pass
# vacuously; the real case proves the script asks for --no-prune.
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

die() { echo "FAIL: $*"; exit 1; }

T=$(mktemp -d /tmp/energymk-dnem-cleanup.XXXXXX)
trap 'rm -rf -- "$T"' EXIT
S=$T/state

setup() {
  mkdir -p "$S" "$T/bin" "$T/home/.cache/pip"
  printf 'payload\n' >"$T/home/.cache/pip/payload"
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
    [ "${1-}" = inspect ] || stop "bad image command"
    shift
    fmt=
    if [ "${1-}" = -f ] || [ "${1-}" = --format ]; then fmt=$2; shift 2; fi
    [ "$#" -gt 0 ] || stop "missing image ID"
    for a in "$@"; do
      id=$(resolve "$a") || stop "no such image: $a"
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

stub_selfcheck() {
  local p=$T/bin/podman
  MOCK_STATE=$S "$p" image inspect -f '{{.Id}}' missing >/dev/null 2>&1 &&
    die "stub: absent image inspect succeeded"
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
}

run() {
  set +e
  printf 'y\n' | env PATH="$T/bin:$PATH" HOME="$T/home" MOCK_STATE="$S" \
    MOCK_BOT_ID="$BOT" MOCK_PROXY_ID="$PROXY" \
    bash "$SCRIPT" --apply >"$T/out" 2>&1
  echo $? >"$T/rc"
  set -e
}

rc_is() {
  local got
  got=$(cat "$T/rc")
  [ "$got" = "$1" ] || { echo "FAIL: rc $got != $1"; cat "$T/out"; exit 1; }
}

check() { grep -Fq -- "$2" "$T/out" || { echo "FAIL: $1"; cat "$T/out"; exit 1; }; echo "PASS: $1"; }

setup
run
rc_is 0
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
[ ! -e "$T/home/.cache/pip" ] || die "rebuildable cache dir survived apply"
echo "PASS: unlisted ancestor preserved; failed-build removal used --no-prune"
echo "ALL MOCK DNEM CLEANUP CASES PASSED"
