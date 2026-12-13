#!/usr/bin/env bash
# Focused offline guard tests for the notification-decisions-auditable rollout.
#
# Every stage runs with ENERGYMK_ROLLOUT_SANDBOX pointing at a throwaway
# /tmp/energymk-rollout-test.* tree. Paths are redirected there, privileges are
# not elevated, and podman is a local stub: no live image, container, network,
# database, env file, or TLS material is touched.
#
# Run:  deploy/tools/notification-rollout-stage-test.sh
set -Eeuo pipefail
export LC_ALL=C LANG=C

ROOT=$(cd "$(dirname "$0")/../.." && pwd)
# The guarded stage scripts are tracked under deploy/rollout so this harness
# runs in a clean checkout. Nothing here reads ignored temp/ fixtures.
WORK_SRC=$ROOT/deploy/rollout
PASS=0
FAIL=0
# prepare() runs in a command substitution, so an in-memory tree list never
# reaches this shell and every run leaked its sandboxes. Register them in a
# run-scoped file instead, then remove exactly those trees on exit.
TREE_REGISTRY=$(mktemp "/tmp/energymk-rollout-test.trees.XXXXXX")

die() { echo "FAIL: $*"; exit 1; }

cleanup() {
  local d
  if [ -f "$TREE_REGISTRY" ]; then
    while IFS= read -r d; do
      case $d in /tmp/energymk-rollout-test.*) [ -n "$d" ] && rm -rf -- "$d" ;; esac
    done <"$TREE_REGISTRY"
    rm -f -- "$TREE_REGISTRY"
  fi
}
trap cleanup EXIT

for s in "$WORK_SRC"/lib.sh "$WORK_SRC"/stage-0*.sh; do
  bash -n "$s" || die "bash -n $s"
done
echo "PASS: bash -n on lib and six stages"

# --- podman stub -----------------------------------------------------------
write_stub() {
  local d=$1
  mkdir -p "$d/bin"
  cat >"$d/bin/podman" <<'STUB'
#!/usr/bin/env bash
set -Eeuo pipefail
M=${MOCK_STATE:?}
S=$M/state
mkdir -p "$S" "$M/binaries"
images=$S/images.tsv
containers=$S/containers.tsv
touch "$images" "$containers"

id_for_ref() { awk -F'\t' -v r="$1" '{n=split($2,a,","); for(i=1;i<=n;i++) if(a[i]==r){print $1; exit}}' "$images"; }
row() { awk -F'\t' -v n="$1" '$1==n{print; exit}' "$containers"; }
field() { awk -F'\t' -v n="$1" -v k="$2" '$1==n{print $k; exit}' "$containers"; }
newid() { n=$(cat "$S/counter" 2>/dev/null || echo 100); n=$((n+1)); echo "$n" >"$S/counter"; printf '%064x' "$n"; }
add_image() { # id ref (tag move semantics: the ref leaves every other image)
  local id=$1 ref=$2
  awk -F'\t' -v r="$ref" 'BEGIN{OFS="\t"}{n=split($2,a,","); o=""; for(i=1;i<=n;i++) if(a[i]!=r){o=o (o?",":"") a[i]}; $2=o} 1' "$images" >"$S/x" && mv "$S/x" "$images"
  if awk -F'\t' -v i="$id" '$1==i{found=1} END{exit !found}' "$images"; then
    awk -F'\t' -v i="$id" -v r="$ref" 'BEGIN{OFS="\t"} $1==i{if(index(","$2",",","r",")==0) $2=$2","r} 1' "$images" >"$S/x" && mv "$S/x" "$images"
  else
    printf '%s\t%s\n' "$id" "$ref" >>"$images"
  fi
  [ -f "$M/binaries/$id" ] || printf '#!/bin/sh\nexit 0\n' >"$M/binaries/$id"
}
resolve_image() { local a=$1 id; id=$(id_for_ref "$a"); [ -n "$id" ] && { printf '%s' "$id"; return 0; }; printf '%s' "$a"; }
set_container() { # name id image status ip
  awk -F'\t' -v n="$1" '$1!=n' "$containers" >"$S/x" && mv "$S/x" "$containers"
  printf '%s\t%s\t%s\t%s\t%s\n' "$1" "$2" "$3" "$4" "$5" >>"$containers"
}

cmd=${1-}
case $cmd in
  --version) echo "podman version 6.2.0" ;;
  info) echo true ;;
  image)
    sub=${2-}; shift 2 || true
    case $sub in
      exists) [ -n "$(id_for_ref "$1")" ] ;;
      inspect)
        fmt=; if [ "${1-}" = --format ] || [ "${1-}" = -f ]; then fmt=$2; shift 2; fi
        id=$(resolve_image "$1"); [ -n "$id" ] || exit 1
        [ "$fmt" = '{{.Id}}' ] && printf '%s\n' "$id" || exit 1 ;;
      *) echo "stub image: unsupported $sub" >&2; exit 2 ;;
    esac ;;
  container)
    sub=${2-}; shift 2 || true
    case $sub in
      exists) [ -n "$(row "$1")" ] ;;
      *) echo "stub container: unsupported $sub" >&2; exit 2 ;;
    esac ;;
  inspect)
    shift
    fmt=; if [ "${1-}" = --format ] || [ "${1-}" = -f ]; then fmt=$2; shift 2; fi
    name=$1; line=$(row "$name"); [ -n "$line" ] || exit 1
    case $fmt in
      '{{.State.Running}}') [ "$(field "$name" 4)" = running ] && echo true || echo false ;;
      '{{.State.Status}}') field "$name" 4 ;;
      '{{.Id}}') field "$name" 2 ;;
      '{{.Image}}') field "$name" 3 ;;
      '{{index .Config.Labels "com.docker.compose.project"}}') echo deploy ;;
      '{{index .Config.Labels "com.docker.compose.service"}}')
        [ "$name" = deploy_bot_1 ] && echo bot || echo proxy ;;
      '{{index .Config.Labels "io.containers.autoupdate"}}') echo "" ;;
      '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}') field "$name" 5 ;;
      '{{range .Config.Env}}{{println .}}{{end}}')
        printf 'ENERGYMK_TRUSTED_PROXY_CIDR=172.29.99.2/32\n' ;;
      '{{range .Mounts}}{{.Source}}{{"\n"}}{{end}}') echo "/opt/deploy/energy-mk/data" ;;
      '{{range $p, $b := .HostConfig.PortBindings}}{{$p}} {{range $b}}{{.HostIp}}:{{.HostPort}}{{end}}{{end}}')
        echo "443/tcp 192.168.122.119:8443" ;;
      *) echo "stub inspect: unsupported format $fmt" >&2; exit 2 ;;
    esac ;;
  ps) awk -F'\t' '$4=="running"{print $1}' "$containers" ;;
  tag) shift; add_image "$(resolve_image "$1")" "$2" ;;
  untag)
    shift
    awk -F'\t' -v r="$1" 'BEGIN{OFS="\t"}{n=split($2,a,","); out=""; for(i=1;i<=n;i++) if(a[i]!=r){out=out (out?",":"") a[i]}; $2=out} 1' "$images" >"$S/x" && mv "$S/x" "$images" ;;
  build)
    tag=; args=("$@")
    for ((i=0;i<${#args[@]};i++)); do [ "${args[i]}" = --tag ] && tag=${args[i+1]}; done
    [ -n "$tag" ] || { echo "stub build: no tag" >&2; exit 2; }
    id=$(newid); add_image "$id" "$tag"; printf '%s\n' "$id" ;;
  create)
    shift; name=; image=
    while [ $# -gt 0 ]; do case $1 in --name) name=$2; shift 2;; *) image=$1; shift;; esac; done
    [ -n "$name" ] && [ -n "$image" ] || exit 2
    echo "$(resolve_image "$image")" >"$S/tie.$name" ;;
  cp)
    shift
    src=$1; dst=$2
    tie=${src%%:*}; path=${src#*:}
    if [ -f "$S/tie.$tie" ]; then id=$(cat "$S/tie.$tie"); else id=$(field "$tie" 3); fi
    [ -n "$id" ] || exit 1
    case $path in
      /usr/local/bin/bot) cp "$M/binaries/$id" "$dst" ;;
      /etc/nginx/conf.d/default.conf) printf 'server { proxy_pass http://bot:8080; }\n' >"$dst" ;;
      *) exit 1 ;;
    esac ;;
  rm) name=${@: -1}; rm -f "$S/tie.$name" ;;
  stop) name=${@: -1}; set_container "$name" "$(field "$name" 2)" "$(field "$name" 3)" exited "$(field "$name" 5)" ;;
  exec)
    shift; name=$1; shift
    if printf '%s\n' "$@" | grep -q /readyz; then
      if [ -f "$S/readyz_fail" ]; then echo '{"status":"starting","migrations":"pending","database":"ok"}'; else echo '{"status":"ready","migrations":"ok","database":"ok"}'; fi
    elif [ "$name" = deploy_proxy_1 ] && printf '%s\n' "$@" | grep -q getent; then
      echo "$(field deploy_bot_1 5) bot"
    else exit 0; fi ;;
  logs) [ -f "$S/logs" ] && cat "$S/logs" || echo '{"level":"INFO","msg":"started"}' ;;
  network) echo 172.29.99.0/24 ;;
  compose)
    printf '%s\n' "$*" >>"$S/compose.log"
    target=; for a in "$@"; do case $a in bot|proxy) target=$a;; esac; done
    if [ -f "$S/compose_fail_$target" ]; then echo "stub compose: forced failure for $target" >&2; exit 1; fi
    if [ "$target" = bot ]; then
      root=$(dirname "$M")
      if [ -f "$root/work/state/stage-05.intent" ]; then
        cat "$root/work/state/stage-05.intent" >"$S/intent_at_bot_compose" || exit 1
        rm -f "$S/intent_absent_at_bot_compose"
      else
        : >"$S/intent_absent_at_bot_compose"
      fi
      id=$(newid); ref=localhost/energymk:latest
      set_container deploy_bot_1 "$id" "$(resolve_image "$ref")" running 172.29.99.131
      root=$(dirname "$M")
      db=$root/data/energy.db
      if [ -f "$db" ] && [ ! -f "$S/skip_migrations" ]; then
        for f in "$root"/repo/internal/store/migrations/0{18..21}_*.sql; do
          [ -f "$f" ] || continue
          v=$(basename "$f")
          if [ "$(sqlite3 "$db" "SELECT COUNT(*) FROM schema_migrations WHERE version='$v';")" = 0 ]; then
            sqlite3 -batch -bail "$db" <"$f" || exit 1
            sqlite3 -batch -bail "$db" "INSERT INTO schema_migrations(version) VALUES('$v');" || exit 1
          fi
        done
      fi
    else
      id=$(newid); ref=localhost/energymk-proxy:1.27.5
      if [ -f "$S/keep_proxy_id" ] && [ -n "$(field deploy_proxy_1 2)" ]; then
        id=$(field deploy_proxy_1 2)
      fi
      set_container deploy_proxy_1 "$id" "$(resolve_image "$ref")" running 172.29.99.2
    fi ;;
  *) echo "stub podman: unsupported command $cmd" >&2; exit 2 ;;
esac
STUB
  chmod +x "$d/bin/podman"
}

# The stages build the trusted migration-manifest helper with the repository's
# Go pattern. Offline, `go` is a stub that emits a checker stub: no real
# toolchain or build runs, and the checker records every invocation and fails
# on request. A stub cannot prove the helper's ELF parser detects a name/body
# mismatch, so no such negative mapping case is claimed here.
write_go_stub() {
  local d=$1
  mkdir -p "$d/bin"
  cat >"$d/bin/go" <<'GOSTUB'
#!/usr/bin/env bash
set -Eeuo pipefail
M=${MOCK_STATE:?}
if [ "${1-}" = env ] && [ "${2-}" = GOVERSION ]; then
  echo "go1.27"
  exit 0
fi
if [ "${1-}" = build ]; then
  out=
  args=("$@")
  for ((i=0;i<${#args[@]};i++)); do [ "${args[i]}" = -o ] && out=${args[i+1]}; done
  [ -n "$out" ] || { echo "stub go: build without -o" >&2; exit 2; }
  cat >"$out" <<'CHECKER'
#!/usr/bin/env bash
set -Eeuo pipefail
M=${MOCK_STATE:?}
S=$M/state
printf 'manifest-check\t%s\t%s\t%s\n' "${1-}" "${2-}" "${3-}" >>"$S/manifest_calls.log"
[ "${1-}" = -check ] && [ -n "${2-}" ] && [ -n "${3-}" ] ||
  { echo "stub manifest: unexpected arguments: $*" >&2; exit 2; }
[ ! -f "$S/manifest_fail" ]
CHECKER
  chmod +x "$out"
  exit 0
fi
echo "stub go: unsupported invocation: $*" >&2
exit 2
GOSTUB
  chmod +x "$d/bin/go"
}

prepare() { # name
  local name=$1 S M
  S=$(mktemp -d "/tmp/energymk-rollout-test.${name}.XXXXXX")
  printf "%s\n" "$S" >>"$TREE_REGISTRY"
  M=$S/mock
  mkdir -p "$S/work" "$S/repo/deploy/tools" "$S/repo/internal/store/migrations" \
    "$S/repo/cmd/bot" "$S/repo/internal/app" "$S/etc/tls" "$S/data" "$S/backups" "$M/state" "$M/binaries"
  cp "$WORK_SRC"/lib.sh "$WORK_SRC"/stage-0*.sh "$S/work/"
  chmod +x "$S/work"/*.sh
  cp -a "$ROOT/internal/store/migrations/." "$S/repo/internal/store/migrations/"
  printf 'FROM scratch\n' >"$S/repo/Dockerfile"
  mkdir -p "$S/repo/deploy/tools/migration-manifest"
  cp -a "$ROOT/deploy/tools/migration-manifest/main.go" "$S/repo/deploy/tools/migration-manifest/main.go"
  printf 'temp/\n' >"$S/repo/.dockerignore"
  printf 'module example.test/energymk\n\ngo 1.27\n' >"$S/repo/go.mod"
  : >"$S/repo/go.sum"
  printf 'package main\n' >"$S/repo/cmd/bot/main.go"
  printf 'package app\n' >"$S/repo/internal/app/app.go"
  printf 'services: {}\n' >"$S/repo/deploy/docker-compose.yml"
  printf 'server { proxy_pass http://bot:8080; }\n' >"$S/repo/deploy/nginx.conf"
  cat >"$S/repo/deploy/tools/verify_embedded_migrations.py" <<'PY'
#!/usr/bin/env python3
import sys
sys.exit(1 if __import__("os").path.exists(__import__("os").environ["MOCK_STATE"] + "/state/verifier_fail") else 0)
PY
  chmod +x "$S/repo/deploy/tools/verify_embedded_migrations.py"
  printf 'ENERGYMK_SCHEDULE_SOURCE=official-miyinvertor\n' >"$S/etc/env"
  chmod 600 "$S/etc/env"
  printf 'ca\n' >"$S/etc/ca.pem"
  printf 'cert\n' >"$S/etc/tls/localhost-lan.pem"
  printf 'key\n' >"$S/etc/tls/localhost-lan-key.pem"
  chmod 700 "$S/etc/tls"
  chmod 700 "$S/backups"

  local db=$S/data/energy.db
  sqlite3 -batch -bail "$db" "CREATE TABLE schema_migrations(version TEXT PRIMARY KEY, applied_at TEXT NOT NULL DEFAULT '');"
  local f
  for f in "$S"/repo/internal/store/migrations/0{01..17}_*.sql; do
    sqlite3 -batch -bail "$db" <"$f" || die "fixture migration $f"
  done
  for f in "$S"/repo/internal/store/migrations/0{01..17}_*.sql; do
    sqlite3 -batch -bail "$db" "INSERT INTO schema_migrations(version) VALUES('$(basename "$f")');"
  done
  chmod 600 "$db"

  write_stub "$M"
  write_go_stub "$M"
  local bot_old=aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa
  local proxy_old=fd0ce7886067a86f6d4e3258f4e781db818bdeb5cf197825db847f5c6a5b532a
  printf '%s\tlocalhost/energymk:latest\n' "$bot_old" >"$M/state/images.tsv"
  printf '%s\tlocalhost/energymk-proxy:1.27.5\n' "$proxy_old" >>"$M/state/images.tsv"
  printf '%s\tdocker.io/library/golang:1.27-bookworm\n' "dddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd" >>"$M/state/images.tsv"
  printf '%s\tdocker.io/library/debian:bookworm-slim\n' "eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee" >>"$M/state/images.tsv"
  printf 'deploy_bot_1\t1111111111111111111111111111111111111111111111111111111111111111\t%s\trunning\t172.29.99.131\n' "$bot_old" >"$M/state/containers.tsv"
  printf 'deploy_proxy_1\t2222222222222222222222222222222222222222222222222222222222222222\t%s\trunning\t172.29.99.2\n' "$proxy_old" >>"$M/state/containers.tsv"
  : >"$M/state/compose.log"
  printf '#!/bin/sh\nexit 0\n' >"$M/binaries/$bot_old"
  printf '#!/bin/sh\nexit 0\n' >"$M/binaries/$proxy_old"
  cat >"$S/mock/bin/curl" <<'CURL'
#!/usr/bin/env bash
set -Eeuo pipefail
url=${@: -1}
case $url in
  */healthz)
    [ -f "${MOCK_STATE:?}/state/curl_health_fail" ] && exit 22
    printf '{"status":"ok"}\n' ;;
  */readyz)
    printf '{"status":"ready","migrations":"ok","database":"ok"}\n' ;;
  *) exit 22 ;;
esac
CURL
  chmod +x "$S/mock/bin/curl"
  printf '%s\n' "$S" 
}

run_stage() { # sandbox stage-number [env assignments...]
  local S=$1 num=$2; shift 2
  env MOCK_STATE=$S/mock PATH="$S/mock/bin:$PATH" ENERGYMK_ROLLOUT_SANDBOX=$S "$@" \
    "$S/work/stage-${num}"-*.sh
}

expect_fail() { # label pattern command...
  local label=$1 pat=$2; shift 2
  local out rc=0
  out=$("$@" 2>&1) || rc=$?
  if [ "$rc" -eq 0 ]; then echo "FAIL: $label (expected failure, got success)"; FAIL=$((FAIL+1)); return 1; fi
  if ! grep -q "$pat" <<<"$out"; then echo "FAIL: $label (missing '$pat')"; echo "$out" | tail -5; FAIL=$((FAIL+1)); return 1; fi
  echo "PASS: $label"; PASS=$((PASS+1))
}

ok() { local label=$1; shift; if "$@" >/dev/null 2>&1; then echo "PASS: $label"; PASS=$((PASS+1)); else echo "FAIL: $label"; FAIL=$((FAIL+1)); fi; }

state_get() { # state-file variable
  local file=$1 name=$2
  ( unset -v "$name"; . "$file" >/dev/null 2>&1; printf '%s' "${!name}" )
}

image_ref_id() { # images.tsv ref
  awk -F'\t' -v r="$2" '{n=split($2,a,","); for(i=1;i<=n;i++) if(a[i]==r){print $1; exit}}' "$1"
}

container_field() { # containers.tsv container field-index
  awk -F'\t' -v n="$2" -v k="$3" '$1==n{print $k; exit}' "$1"
}

set_container_field() { # containers.tsv container field-index value
  awk -F'\t' -v n="$2" -v k="$3" -v v="$4" 'BEGIN{OFS="\t"} $1==n{$k=v} 1' "$1"
}

prepare_stopped() { # name -> prints the sandbox root after stages 01-04
  local S
  S=$(prepare "$1")
  run_stage "$S" 01 >/dev/null || die "stage01 fixture ($1)"
  run_stage "$S" 02 >/dev/null || die "stage02 fixture ($1)"
  run_stage "$S" 03 >/dev/null || die "stage03 fixture ($1)"
  run_stage "$S" 04 >/dev/null || die "stage04 fixture ($1)"
  printf '%s\n' "$S"
}

# Seed one enabled region whose selected source is 'official'. The mode controls
# exactly which source-health fact is present, so each stage-06 ingestion gate
# is exercised against real database rows rather than source text.
seed_sources() { # sandbox mode
  local S=$1 mode=$2 db=$S/data/energy.db boundary after before
  boundary=$(state_get "$S/work/state/stage-05.env" STAGE05_STARTED_UTC)
  after=$(date -u -d "$boundary + 60 seconds" +%Y-%m-%dT%H:%M:%SZ)
  before=$(date -u -d "$boundary - 60 seconds" +%Y-%m-%dT%H:%M:%SZ)
  sqlite3 -batch -bail "$db" <<SQL
DELETE FROM source_health;
DELETE FROM source_activation;
DELETE FROM source_attempts;
DELETE FROM regions;
INSERT INTO regions(id,name,enabled) VALUES('mykolaiv','Mykolaiv',1);
INSERT INTO source_activation(region_id,source_id,activated_at,epoch) VALUES('mykolaiv','official','$before',1);
SQL
  case $mode in
    good)
      sqlite3 -batch -bail "$db" "INSERT INTO source_health(source_id,region_id,last_success_at,consecutive_failures,declared,enabled,stale,incompatible) VALUES('official','mykolaiv','$after',0,1,1,0,0);" ;;
    wrong-region)
      sqlite3 -batch -bail "$db" "INSERT INTO regions(id,name,enabled) VALUES('dnipro','Dnipro',0);
        INSERT INTO source_health(source_id,region_id,last_success_at,consecutive_failures,declared,enabled,stale,incompatible) VALUES('official','dnipro','$after',0,1,1,0,0);" ;;
    inactive)
      sqlite3 -batch -bail "$db" "INSERT INTO source_health(source_id,region_id,last_success_at,consecutive_failures,declared,enabled,stale,incompatible) VALUES('official','mykolaiv','$after',0,1,0,0,0);" ;;
    attempt-only)
      sqlite3 -batch -bail "$db" "INSERT INTO source_attempts(attempt_id,fetch_group_id,source_id,region_id,endpoint_id,ordinal,started_at,expires_at,protected_until,coordinator,transport_class) VALUES('attempt-only','group-only','official','mykolaiv','gpv',1,1765400000000,1767992000000,1765400000000,1,'ok');" ;;
    stale)
      sqlite3 -batch -bail "$db" "INSERT INTO source_health(source_id,region_id,last_success_at,consecutive_failures,declared,enabled,stale,incompatible) VALUES('official','mykolaiv','$after',0,1,1,1,0);" ;;
    failed)
      sqlite3 -batch -bail "$db" "INSERT INTO source_health(source_id,region_id,last_success_at,consecutive_failures,declared,enabled,stale,incompatible) VALUES('official','mykolaiv','$after',1,1,1,0,0);" ;;
    preboundary)
      sqlite3 -batch -bail "$db" "INSERT INTO source_health(source_id,region_id,last_success_at,consecutive_failures,declared,enabled,stale,incompatible) VALUES('official','mykolaiv','$before',0,1,1,0,0);" ;;
    *) die "unknown seed mode: $mode" ;;
  esac
}

# 1. sandbox must be /tmp/energymk-rollout-*
T=$(mktemp -d /tmp/energymk-rollout-test.sandbox.XXXXXX); printf "%s\n" "$T" >>"$TREE_REGISTRY"
mkdir -p "$T/repo"
expect_fail "sandbox outside /tmp is refused" "REFUSING" \
  env ENERGYMK_ROLLOUT_SANDBOX=/etc "$WORK_SRC/stage-01-pin-running-images.sh"

# 2. stage02 rejects an incomplete (stale) stage-01 state before any build
S=$(prepare stale)
mkdir -p "$S/work/state" && chmod 700 "$S/work/state"
printf "BOT_IMAGE_ID='x'\n" >"$S/work/state/stage-01.env"
chmod 600 "$S/work/state/stage-01.env"
expect_fail "stage02 rejects stale/incomplete stage-01 state" "stage-01 state is incomplete" \
  run_stage "$S" 02

# 3. stage02 rejects a repository migration set that is not exactly 21
S=$(prepare count)
run_stage "$S" 01 || die "stage01 fixture"
rm "$S"/repo/internal/store/migrations/021_digest_no_net_changes.sql
expect_fail "stage02 rejects a migration set drift before building" "migration set changed" \
  run_stage "$S" 02
if grep -q candidate-notify "$S/mock/state/images.tsv"; then echo "FAIL: candidate image was built"; FAIL=$((FAIL+1)); else echo "PASS: no candidate image built"; PASS=$((PASS+1)); fi

# 4. stage02 rejects a candidate binary whose migrations fail verification
S=$(prepare verifier)
run_stage "$S" 01 || die "stage01 fixture"
: >"$S/mock/state/verifier_fail"
expect_fail "stage02 rejects verifier body/count mismatch" "does not embed exactly" \
  run_stage "$S" 02


# 4b. The exact embedded name->body checker is invoked for the 001-017
# baseline and for the candidate, and its failure blocks the mutation. The
# checker is a stub here: no real go build runs, and no name->body mismatch
# detection is claimed (a stub cannot exercise the ELF parser).
S=$(prepare manifestcalls)
run_stage "$S" 01 >/dev/null || die "stage01 manifest fixture"
run_stage "$S" 02 >/dev/null || die "stage02 manifest fixture"
calls=$S/mock/state/manifest_calls.log
ok "stage01 invoked the exact manifest checker for the 001-017 baseline" \
  awk -F'\t' '$1=="manifest-check" && $2=="-check" && $3 ~ /\/live-migrations$/ && $4 ~ /\/running-bot$/ {found=1} END{exit !found}' "$calls"
ok "stage02 invoked the exact manifest checker for the candidate" \
  awk -F'\t' '$1=="manifest-check" && $2=="-check" && $3 ~ /\/repo\/internal\/store\/migrations$/ && $4 ~ /\/bot$/ {found=1} END{exit !found}' "$calls"

S=$(prepare manifestfail01)
: >"$S/mock/state/manifest_fail"
expect_fail "stage01 fails when the exact manifest checker rejects the baseline" \
  "migration manifest does not exactly match" run_stage "$S" 01
ok "stage01 wrote no rollback pins after a manifest failure" \
  bash -c '! grep -q rollback-notify "$1"' sh "$S/mock/state/images.tsv"
ok "stage01 left the bot running after a manifest failure" \
  test "$(container_field "$S/mock/state/containers.tsv" deploy_bot_1 4)" = running

S=$(prepare manifestfail02)
run_stage "$S" 01 >/dev/null || die "stage01 manifest fixture"
: >"$S/mock/state/manifest_fail"
expect_fail "stage02 refuses a candidate when the exact manifest checker fails" \
  "migration manifest does not exactly match" run_stage "$S" 02
ok "stage02 persisted no verified candidate after a manifest failure" \
  test ! -e "$S/work/state/stage-02.env"

S=$(prepare manifestfail03)
run_stage "$S" 01 >/dev/null || die "stage01 manifest fixture"
run_stage "$S" 02 >/dev/null || die "stage02 manifest fixture"
: >"$S/mock/state/manifest_fail"
expect_fail "stage03 refuses to stop when the exact manifest checker rejects the baseline" \
  "migration manifest does not exactly match" run_stage "$S" 03
ok "stage03 left the bot running after a manifest failure" \
  test "$(container_field "$S/mock/state/containers.tsv" deploy_bot_1 4)" = running
ok "stage03 left the proxy running after a manifest failure" \
  test "$(container_field "$S/mock/state/containers.tsv" deploy_proxy_1 4)" = running

S=$(prepare_stopped manifestfail05)
: >"$S/mock/state/manifest_fail"
expect_fail "stage05 refuses promotion when the candidate manifest check fails" \
  "migration manifest does not exactly match" run_stage "$S" 05
ok "no start intent recorded after a candidate manifest failure" \
  test ! -e "$S/work/state/stage-05.intent"
ok ":latest still resolves to the old bot image after a candidate manifest failure" \
  test "$(image_ref_id "$S/mock/state/images.tsv" localhost/energymk:latest)" = \
    "$(state_get "$S/work/state/stage-01.env" BOT_IMAGE_ID)"
ok "the bot stayed stopped after a candidate manifest failure" \
  test "$(container_field "$S/mock/state/containers.tsv" deploy_bot_1 4)" = exited
# 5. stage03 refuses to stop when the candidate tag resolves elsewhere
S=$(prepare wrongid)
run_stage "$S" 01 || die "stage01 fixture"
run_stage "$S" 02 || die "stage02 fixture"
printf 'ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff\tlocalhost/energymk:candidate-notify-x\n' >>"$S/mock/state/images.tsv"
# move the candidate tag off the built image
awk -F'\t' 'BEGIN{OFS="\t"} {n=split($2,a,","); o=""; for(i=1;i<=n;i++) if(a[i] ~ /^localhost\/energymk:candidate-notify-/ && $1!="ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff"){} else {o=o (o?",":"") a[i]}; $2=o} 1' "$S/mock/state/images.tsv" >"$S/x" && mv "$S/x" "$S/mock/state/images.tsv"
expect_fail "stage03 refuses a mismatched candidate image before stopping" "candidate tag no longer resolves" \
  run_stage "$S" 03
[ "$(awk -F'\t' '$1=="deploy_bot_1"{print $4}' "$S/mock/state/containers.tsv")" = running ] &&
  echo "PASS: bot stayed running after failed stage03" && PASS=$((PASS+1)) ||
  { echo "FAIL: bot was stopped"; FAIL=$((FAIL+1)); }

# 6. stage04 ledger drift (missing 017 row) fails without a verified marker
S=$(prepare ledger)
run_stage "$S" 01 || die "stage01 fixture"
run_stage "$S" 02 || die "stage02 fixture"
run_stage "$S" 03 || die "stage03 fixture"
sqlite3 "$S/data/energy.db" "DELETE FROM schema_migrations WHERE version='017_source_fetch_history.sql';"
expect_fail "stage04 rejects a stopped ledger that is not 001-017" "not exactly 001-017" \
  run_stage "$S" 04
if find "$S/backups" -name .verified -print -quit | grep -q .; then echo "FAIL: verified marker was written"; FAIL=$((FAIL+1)); else echo "PASS: no verified marker after ledger failure"; PASS=$((PASS+1)); fi

# Inventory drift must fail before copying even if container identities match.
S=$(prepare sidecars)
run_stage "$S" 01 || die "stage01 fixture"
run_stage "$S" 02 || die "stage02 fixture"
run_stage "$S" 03 || die "stage03 fixture"
: >"$S/data/energy.db-wal"
: >"$S/data/energy.db-shm"
expect_fail "stage04 rejects newly appeared WAL/SHM" "database file inventory changed" \
  run_stage "$S" 04
if find "$S/backups" -mindepth 1 -print -quit | grep -q .; then echo "FAIL: backup accepted after inventory drift"; FAIL=$((FAIL+1)); else echo "PASS: no backup or marker after inventory drift"; PASS=$((PASS+1)); fi

# Force the final state rename to fail, without changing stage code or permissions.
S=$(prepare statewrite)
run_stage "$S" 01 || die "stage01 fixture"
run_stage "$S" 02 || die "stage02 fixture"
run_stage "$S" 03 || die "stage03 fixture"
real_mv=$(type -P mv)
cat >"$S/mock/bin/mv" <<EOF
#!/usr/bin/env bash
if [[ "\${*: -1}" == */stage-04.env ]]; then exit 1; fi
exec "$real_mv" "\$@"
EOF
chmod +x "$S/mock/bin/mv"
expect_fail "stage04 fails when final state cannot be persisted" "cannot replace" \
  run_stage "$S" 04
if find "$S/backups" -name .verified -print -quit | grep -q .; then echo "FAIL: verified marker survived state persistence failure"; FAIL=$((FAIL+1)); else echo "PASS: no verified marker after state persistence failure"; PASS=$((PASS+1)); fi
expect_fail "stage05 refuses backup after state persistence failure" "missing state file" \
  run_stage "$S" 05
ok "bot stays stopped after state persistence failure" \
  test "$(awk -F'\t' '$1=="deploy_bot_1"{print $4}' "$S/mock/state/containers.tsv")" = exited

# 7. stage05 refuses to start without the verified backup marker
S=$(prepare marker)
run_stage "$S" 01 || die "stage01 fixture"
run_stage "$S" 02 || die "stage02 fixture"
run_stage "$S" 03 || die "stage03 fixture"
run_stage "$S" 04 || die "stage04 fixture"
backup=$(find "$S/backups" -maxdepth 1 -mindepth 1 -type d | head -1)
rm -f "$backup/.verified"
expect_fail "stage05 refuses to start without the verified marker" "verified marker is missing" \
  run_stage "$S" 05
[ "$(awk -F'\t' '$1=="deploy_bot_1"{print $4}' "$S/mock/state/containers.tsv")" = exited ] &&
  echo "PASS: bot stayed stopped without the marker" && PASS=$((PASS+1)) ||
  { echo "FAIL: bot was started"; FAIL=$((FAIL+1)); }

# 8. stage05 env drift fails before promotion/start
S=$(prepare envdrift)
run_stage "$S" 01 || die "stage01 fixture"
run_stage "$S" 02 || die "stage02 fixture"
run_stage "$S" 03 || die "stage03 fixture"
run_stage "$S" 04 || die "stage04 fixture"
printf '# drift\n' >>"$S/etc/env"
expect_fail "stage05 rejects env drift before start" "env file changed" \
  run_stage "$S" 05

# 9. stage05 readiness timeout after starting the candidate
S=$(prepare readiness)
run_stage "$S" 01 || die "stage01 fixture"
run_stage "$S" 02 || die "stage02 fixture"
run_stage "$S" 03 || die "stage03 fixture"
run_stage "$S" 04 || die "stage04 fixture"
: >"$S/mock/state/readyz_fail"
expect_fail "stage05 fails the bounded readiness gate" "did not become ready" \
  run_stage "$S" 05 ENERGYMK_STAGE_READY_TIMEOUT=1
[ "$(awk -F'\t' '$1=="deploy_proxy_1"{print $4}' "$S/mock/state/containers.tsv")" = exited ] &&
  echo "PASS: proxy stayed stopped on readiness failure" && PASS=$((PASS+1)) ||
  { echo "FAIL: proxy was started"; FAIL=$((FAIL+1)); }

# 10. stage06 proxy start failure leaves the bot untouched
S=$(prepare proxyfail)
run_stage "$S" 01 || die "stage01 fixture"
run_stage "$S" 02 || die "stage02 fixture"
run_stage "$S" 03 || die "stage03 fixture"
run_stage "$S" 04 || die "stage04 fixture"
cand=$(awk -F'\t' '$2 ~ /candidate-notify/ {print $1; exit}' "$S/mock/state/images.tsv")
MOCK_STATE=$S/mock PATH="$S/mock/bin:$PATH" podman tag "$cand" localhost/energymk:latest
printf 'deploy_bot_1\t3333333333333333333333333333333333333333333333333333333333333333\t%s\trunning\t172.29.99.140\n' "$cand" >"$S/mock/state/containers.bot"
awk -F'\t' '$1!="deploy_bot_1"' "$S/mock/state/containers.tsv" >"$S/mock/state/x" && cat "$S/mock/state/containers.bot" >>"$S/mock/state/x" && mv "$S/mock/state/x" "$S/mock/state/containers.tsv"
{ printf "NEW_BOT_CONTAINER_ID='3333333333333333333333333333333333333333333333333333333333333333'\n"
  printf "NEW_BOT_IMAGE_ID='%s'\n" "$cand"
  printf "LIVE_ATTEMPTS='5'\nLIVE_LAST_SUCCESS='2026-12-10T00:00:00Z'\nSTAGE05_STARTED_UTC='2026-12-10T00:00:00Z'\n"; } >"$S/work/state/stage-05.env"
chmod 600 "$S/work/state/stage-05.env"
: >"$S/mock/state/compose_fail_proxy"
expect_fail "stage06 reports proxy start failure without touching the bot" "compose could not recreate the proxy" \
  run_stage "$S" 06
[ "$(awk -F'\t' '$1=="deploy_bot_1"{print $2}' "$S/mock/state/containers.tsv")" = 3333333333333333333333333333333333333333333333333333333333333333 ] &&
  echo "PASS: bot container unchanged after proxy failure" && PASS=$((PASS+1)) ||
  { echo "FAIL: bot container changed"; FAIL=$((FAIL+1)); }

# 11. stage01 refuses a baseline ledger mismatch before pinning or touching services
S=$(prepare baseline01)
sqlite3 -batch -bail "$S/data/energy.db" "INSERT INTO schema_migrations(version) VALUES('018_extra.sql');"
expect_fail "stage01 refuses a baseline ledger mismatch before pinning" "not exactly 001-017" \
  run_stage "$S" 01
ok "stage01 wrote no rollback pin tags" bash -c '! grep -q rollback-notify "$1"' sh "$S/mock/state/images.tsv"
ok "stage01 left the bot running after a baseline mismatch" \
  test "$(container_field "$S/mock/state/containers.tsv" deploy_bot_1 4)" = running
ok "stage01 left the proxy running after a baseline mismatch" \
  test "$(container_field "$S/mock/state/containers.tsv" deploy_proxy_1 4)" = running

# 12. stage03 refuses a baseline ledger drift before the first stop
S=$(prepare baseline03)
run_stage "$S" 01 >/dev/null || die "stage01 fixture"
run_stage "$S" 02 >/dev/null || die "stage02 fixture"
sqlite3 -batch -bail "$S/data/energy.db" "INSERT INTO schema_migrations(version) VALUES('018_extra.sql');"
expect_fail "stage03 refuses a baseline ledger mismatch before stopping" "not exactly 001-017" \
  run_stage "$S" 03
ok "stage03 left the bot running after a baseline mismatch" \
  test "$(container_field "$S/mock/state/containers.tsv" deploy_bot_1 4)" = running
ok "stage03 left the proxy running after a baseline mismatch" \
  test "$(container_field "$S/mock/state/containers.tsv" deploy_proxy_1 4)" = running

# 13. stage05 refuses live DB/sidecar drift before promoting :latest or writing intent
S=$(prepare_stopped drift)
bot_img=$(state_get "$S/work/state/stage-01.env" BOT_IMAGE_ID)
backup=$(state_get "$S/work/state/stage-04.env" BACKUP_DIR)
printf 'drift' >>"$S/data/energy.db"
expect_fail "stage05 refuses live DB byte drift before promotion" "not byte-identical" \
  run_stage "$S" 05
ok ":latest still resolves to the old bot image after DB drift" \
  test "$(image_ref_id "$S/mock/state/images.tsv" localhost/energymk:latest)" = "$bot_img"
ok "no start intent recorded after DB drift" test ! -e "$S/work/state/stage-05.intent"
ok "the bot compose was not invoked after DB drift" \
  bash -c '! grep -q "force-recreate bot" "$1"' sh "$S/mock/state/compose.log"
ok "the bot stayed stopped after DB drift" \
  test "$(container_field "$S/mock/state/containers.tsv" deploy_bot_1 4)" = exited
cp -a "$backup/energy.db" "$S/data/energy.db"
: >"$S/data/energy.db-wal"
expect_fail "stage05 refuses a newly appeared live WAL sidecar before promotion" \
  "differs from the verified backup set" run_stage "$S" 05
ok ":latest still resolves to the old bot image after sidecar drift" \
  test "$(image_ref_id "$S/mock/state/images.tsv" localhost/energymk:latest)" = "$bot_img"
ok "no start intent recorded after sidecar drift" test ! -e "$S/work/state/stage-05.intent"

# 14. stage05 writes the durable start intent before compose, then resumes it
S=$(prepare_stopped intent)
run_stage "$S" 05 >/dev/null || die "stage05 first-start fixture"
intent=$S/work/state/stage-05.intent
ok "stage05 persisted a durable start intent" test -s "$intent"
ok "the start intent existed before the bot compose call" test -s "$S/mock/state/intent_at_bot_compose"
ok "the bot compose did not run without a start intent" test ! -e "$S/mock/state/intent_absent_at_bot_compose"
orig_utc=$(state_get "$intent" STAGE05_INTENT_UTC)
ok "the start intent carries an RFC3339 UTC boundary" \
  bash -c '[[ $1 =~ ^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}Z$ ]]' sh "$orig_utc"
ok "stage05 state records the intent boundary" \
  test "$(state_get "$S/work/state/stage-05.env" STAGE05_STARTED_UTC)" = "$orig_utc"
compose_bot_before=$(grep -c 'force-recreate bot' "$S/mock/state/compose.log" || true)
run_stage "$S" 05 >/dev/null || die "stage05 resume fixture"
ok "resume preserved the exact original intent UTC" \
  test "$(state_get "$intent" STAGE05_INTENT_UTC)" = "$orig_utc"
ok "resumed stage state keeps the original boundary UTC" \
  test "$(state_get "$S/work/state/stage-05.env" STAGE05_STARTED_UTC)" = "$orig_utc"
ok "resumed stage state is marked as a resume" \
  test "$(state_get "$S/work/state/stage-05.env" STAGE05_RESUMED)" = 1
ok "resume did not run a second bot compose" \
  test "$(grep -c 'force-recreate bot' "$S/mock/state/compose.log" || true)" = "$compose_bot_before"
cp "$intent" "$intent.saved"
rm -f "$intent"
expect_fail "stage05 refuses a running candidate with no start intent" "no recorded stage-05 start intent" \
  run_stage "$S" 05
# Tamper the intent without breaking the state contract: write the mutation to
# a same-directory temp file, restore mode 0600, then replace atomically.
intent_tmp=$(mktemp "$S/work/state/.tamper.XXXXXX")
sed 's/^STAGE05_INTENT_CANDIDATE_ID=.*/STAGE05_INTENT_CANDIDATE_ID=deadbeef/' "$intent.saved" >"$intent_tmp"
chmod 600 "$intent_tmp"
mv -f "$intent_tmp" "$intent"
expect_fail "stage05 refuses an inconsistent start intent candidate" \
  "does not match the stage-02 candidate" run_stage "$S" 05
ok "the bot still runs the candidate after intent refusals" \
  test "$(container_field "$S/mock/state/containers.tsv" deploy_bot_1 4)" = running
ok "intent refusals did not run another bot compose" \
  test "$(grep -c 'force-recreate bot' "$S/mock/state/compose.log" || true)" = "$compose_bot_before"

# 15. stage06 succeeds only when every enabled region's selected source advanced
S=$(prepare_stopped stage06)
run_stage "$S" 05 >/dev/null || die "stage05 fixture for stage06"
cand=$(state_get "$S/work/state/stage-02.env" CANDIDATE_IMAGE_ID)
bot_img=$(state_get "$S/work/state/stage-01.env" BOT_IMAGE_ID)
proxy_img=$(state_get "$S/work/state/stage-01.env" PROXY_IMAGE_ID)
proxy_container=$(state_get "$S/work/state/stage-01.env" PROXY_CONTAINER_ID)
seed_sources "$S" good
run_stage "$S" 06 >/dev/null || die "stage06 valid selected-source fixture"
report=$(state_get "$S/work/state/stage-06.env" INGESTION_REGIONS)
ok "stage06 succeeds when the selected source ingested after the boundary" \
  bash -c '[[ $1 == mykolaiv\|official\|1\|* ]]' sh "$report"
ok "stage06 recorded the proxy recreation" \
  test "$(state_get "$S/work/state/stage-06.env" PROXY_RECREATED)" = 1

for mode in wrong-region inactive attempt-only stale failed preboundary; do
  seed_sources "$S" "$mode"
  expect_fail "stage06 refuses '$mode' health as not advanced" \
    "no selected-source ingestion success after stage 05" \
    run_stage "$S" 06 ENERGYMK_STAGE_INGESTION_TIMEOUT=1
done
ok "the bot stayed running after failed ingestion gates" \
  test "$(container_field "$S/mock/state/containers.tsv" deploy_bot_1 4)" = running
ok "the proxy stayed running after failed ingestion gates" \
  test "$(container_field "$S/mock/state/containers.tsv" deploy_proxy_1 4)" = running

# 16. stage06 refuses a proxy on the wrong image
set_container_field "$S/mock/state/containers.tsv" deploy_proxy_1 3 "$bot_img" >"$S/mock/state/x" &&
  mv "$S/mock/state/x" "$S/mock/state/containers.tsv"
expect_fail "stage06 refuses a proxy on the wrong image" "not the frozen image" \
  run_stage "$S" 06
set_container_field "$S/mock/state/containers.tsv" deploy_proxy_1 3 "$proxy_img" >"$S/mock/state/x" &&
  mv "$S/mock/state/x" "$S/mock/state/containers.tsv"
ok "the bot was untouched by the wrong-image refusal" \
  test "$(container_field "$S/mock/state/containers.tsv" deploy_bot_1 2)" = \
    "$(state_get "$S/work/state/stage-05.env" NEW_BOT_CONTAINER_ID)"

# 17. stage06 refuses a recreate that keeps the old proxy container ID
set_container_field "$S/mock/state/containers.tsv" deploy_proxy_1 2 "$proxy_container" >"$S/mock/state/x" &&
  mv "$S/mock/state/x" "$S/mock/state/containers.tsv"
set_container_field "$S/mock/state/containers.tsv" deploy_proxy_1 4 exited >"$S/mock/state/x" &&
  mv "$S/mock/state/x" "$S/mock/state/containers.tsv"
: >"$S/mock/state/keep_proxy_id"
expect_fail "stage06 refuses a proxy recreate that did not change the container ID" \
  "did not change; it was not actually recreated" run_stage "$S" 06
rm -f "$S/mock/state/keep_proxy_id"
ok "the bot was untouched by the unchanged-ID refusal" \
  test "$(container_field "$S/mock/state/containers.tsv" deploy_bot_1 4)" = running

# 18. a failed fsync of the start intent must block promotion and start
S=$(prepare_stopped fsyncfail)
bot_img=$(state_get "$S/work/state/stage-01.env" BOT_IMAGE_ID)
printf '#!/usr/bin/env bash\nexit 1\n' >"$S/mock/bin/sync"
chmod +x "$S/mock/bin/sync"
expect_fail "stage05 refuses to promote when the start-intent fsync fails" \
  "cannot fsync the temporary state file" run_stage "$S" 05
ok ":latest still resolves to the old bot image after fsync failure" \
  test "$(image_ref_id "$S/mock/state/images.tsv" localhost/energymk:latest)" = "$bot_img"
ok "no start intent recorded after fsync failure" test ! -e "$S/work/state/stage-05.intent"
ok "the bot compose was not invoked after fsync failure" \
  bash -c '! grep -q "force-recreate bot" "$1"' sh "$S/mock/state/compose.log"
ok "the bot stayed stopped after fsync failure" \
  test "$(container_field "$S/mock/state/containers.tsv" deploy_bot_1 4)" = exited

# 19. a pre-existing disposable-container name must survive a refused extract
S=$(prepare_stopped tiepreexisting)
bot_img=$(state_get "$S/work/state/stage-01.env" BOT_IMAGE_ID)
printf 'energymk-rollout-tie-tiepreexisting\t9999999999999999999999999999999999999999999999999999999999999999\t%s\texited\t172.29.99.150\n' \
  "$bot_img" >>"$S/mock/state/containers.tsv"
expect_fail "stage05 refuses an already existing disposable container" \
  "disposable container energymk-rollout-tie-tiepreexisting already exists" \
  run_stage "$S" 05 ENERGYMK_STAGE_REQUEST_ID=tiepreexisting
ok "the pre-existing disposable container survived the refusal" \
  grep -q '^energymk-rollout-tie-tiepreexisting' "$S/mock/state/containers.tsv"

# Build the interrupted state: a durable intent plus the candidate container
# stopped with a new ID, while the live DB still matches the verified backup.
seed_stopped_candidate() { # sandbox
  local S=$1 cand bot_img backup marker intent tmp
  cand=$(state_get "$S/work/state/stage-02.env" CANDIDATE_IMAGE_ID)
  bot_img=$(state_get "$S/work/state/stage-01.env" BOT_IMAGE_ID)
  backup=$(state_get "$S/work/state/stage-04.env" BACKUP_DIR)
  marker=$(state_get "$S/work/state/stage-04.env" VERIFIED_MARKER)
  intent=$S/work/state/stage-05.intent
  tmp=$(mktemp "$S/work/state/.intent.XXXXXX")
  printf "STAGE05_INTENT_UTC='2026-12-10T00:00:00Z'\nSTAGE05_INTENT_CANDIDATE_ID='%s'\nSTAGE05_INTENT_BOT_IMAGE_ID='%s'\nSTAGE05_INTENT_BACKUP_DIR='%s'\nSTAGE05_INTENT_VERIFIED_MARKER='%s'\n" \
    "$cand" "$bot_img" "$backup" "$marker" >"$tmp"
  chmod 600 "$tmp"
  mv -f "$tmp" "$intent"
  awk -F'\t' 'BEGIN{OFS="\t"} $1=="deploy_bot_1" {$2="7777777777777777777777777777777777777777777777777777777777777777"; $3=cand; $4="exited"} 1' \
    cand="$cand" "$S/mock/state/containers.tsv" >"$S/mock/state/x"
  mv "$S/mock/state/x" "$S/mock/state/containers.tsv"
}

# 20. a stopped candidate from an interrupted attempt resumes only with an
# identical backup, keeping the original start boundary
S=$(prepare_stopped stoppedcandidate)
seed_stopped_candidate "$S"
cand=$(state_get "$S/work/state/stage-02.env" CANDIDATE_IMAGE_ID)
run_stage "$S" 05 >/dev/null || die "stopped-candidate resume fixture"
ok "stopped candidate with an identical backup forward-resumed" \
  test "$(container_field "$S/mock/state/containers.tsv" deploy_bot_1 3)" = "$cand"
ok "stopped-candidate resume started the bot" \
  test "$(container_field "$S/mock/state/containers.tsv" deploy_bot_1 4)" = running
ok "stopped-candidate resume preserved the original intent UTC" \
  test "$(state_get "$S/work/state/stage-05.env" STAGE05_STARTED_UTC)" = 2026-12-10T00:00:00Z
ok "stopped-candidate resume recorded the resume marker" \
  test "$(state_get "$S/work/state/stage-05.env" STAGE05_RESUMED)" = 1

# 21. a changed DB on the stopped-candidate path must fail before any restart
S=$(prepare_stopped stoppedcandidate-drift)
seed_stopped_candidate "$S"
printf 'drift' >>"$S/data/energy.db"
expect_fail "stage05 refuses a stopped candidate whose DB differs from the backup" \
  "not byte-identical" run_stage "$S" 05
ok "the stopped candidate stayed stopped after DB drift" \
  test "$(container_field "$S/mock/state/containers.tsv" deploy_bot_1 4)" = exited
ok "no bot compose ran after stopped-candidate DB drift" \
  bash -c '! grep -q "force-recreate bot" "$1"' sh "$S/mock/state/compose.log"
ok ":latest still resolves to the old bot image after stopped-candidate DB drift" \
  test "$(image_ref_id "$S/mock/state/images.tsv" localhost/energymk:latest)" = \
    "$(state_get "$S/work/state/stage-01.env" BOT_IMAGE_ID)"
echo
echo "RESULT: $PASS passed, $FAIL failed"
[ "$FAIL" -eq 0 ]
