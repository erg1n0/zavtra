#!/usr/bin/env bash
# One-command bot image update for the local rootless Podman deployment.
#
# Scope: an update that adds or removes no migration. The script preflights the
# deployment, compiles the local migration-manifest helper into a private temp
# directory, pins the running images under unique tags, builds the bot image
# without stopping services, proves the running and built bot binaries embed
# exactly the repository migration names and SHA-256 bodies, then recreates only
# the bot and restarts the existing proxy. It never opens the database, creates
# a backup, pulls an image, or rolls back automatically. See deploy/README.md.
#
# All external commands are invoked by name so a test can prepend a mock
# command directory to PATH; see the seam table in deploy/README.md.

set -Eeuo pipefail
umask 077
export LC_ALL=C LANG=C

SCRIPT_PATH=$(readlink -f -- "${BASH_SOURCE[0]}") || {
  printf 'ERROR: cannot resolve script path\n' >&2
  exit 1
}
DEPLOY_DIR=$(cd -- "$(dirname -- "$SCRIPT_PATH")" && pwd -P) || {
  printf 'ERROR: cannot resolve deploy directory\n' >&2
  exit 1
}
ROOT_DIR=$(cd -- "$DEPLOY_DIR/.." && pwd -P) || {
  printf 'ERROR: cannot resolve repository root\n' >&2
  exit 1
}

# --- Nonsecret path and command configuration ---------------------------------
# Defaults describe docs/local-deployment.md. Every value may be overridden for
# fixtures and tests; the Compose file itself still supplies env_file, mounts,
# and the image references.
ENV_FILE=${ENERGYMK_UPDATE_ENV_FILE:-/opt/deploy/energy-mk/.env}
DATA_DIR=${ENERGYMK_UPDATE_DATA_DIR:-/opt/deploy/energy-mk/data}
MIGRATION_DIR=${ENERGYMK_UPDATE_MIGRATION_DIR:-$ROOT_DIR/internal/store/migrations}
COMPOSE_PROJECT=${COMPOSE_PROJECT_NAME:-$(basename -- "$DEPLOY_DIR")}
BOT_IMAGE_REF=${ENERGYMK_UPDATE_BOT_IMAGE_REF:-localhost/energymk:latest}
PROXY_IMAGE_REF=${ENERGYMK_UPDATE_PROXY_IMAGE_REF:-localhost/energymk-proxy:1.27.5}
BOT_BINARY=${ENERGYMK_UPDATE_BOT_BINARY:-/usr/local/bin/bot}
PROXY_CONFIG=${ENERGYMK_UPDATE_PROXY_CONFIG:-/etc/nginx/conf.d/default.conf}
HTTPS_URL=${ENERGYMK_UPDATE_HTTPS_URL:-https://192.168.122.119:8443}
READY_TIMEOUT=${ENERGYMK_UPDATE_READY_TIMEOUT:-150}
HTTPS_TIMEOUT=${ENERGYMK_UPDATE_HTTPS_TIMEOUT:-45}
TLS_CA=${ENERGYMK_UPDATE_TLS_CA:-}
if [ -z "$TLS_CA" ] && [ -r "${HOME:-}/.local/share/mkcert/rootCA.pem" ]; then
  TLS_CA=$HOME/.local/share/mkcert/rootCA.pem
fi

PODMAN=${PODMAN:-podman}
COMPOSE=${COMPOSE:-$PODMAN compose}
CURL=${CURL:-curl}
GO=${GO:-go}
MIGRATION_MANIFEST=${ENERGYMK_UPDATE_MIGRATION_MANIFEST:-}
AWK=${AWK:-awk}
GREP=${GREP:-grep}
FIND=${FIND:-find}
SORT=${SORT:-sort}
XARGS=${XARGS:-xargs}
SHA256SUM=${SHA256SUM:-sha256sum}
MKTEMP=${MKTEMP:-mktemp}
DATE=${DATE:-date}
SLEEP=${SLEEP:-sleep}
TIMEOUT=${TIMEOUT:-timeout}
SYSTEMCTL=${SYSTEMCTL:-systemctl}
STAT=${STAT:-stat}
ENV_PROBE_KEYS=(
  ENERGYMK_DB_PATH
  ENERGYMK_TELEGRAM_BOT_TOKEN
  ENERGYMK_SESSION_KEY
  ENERGYMK_TOTP_ENCRYPTION_KEY
  ENERGYMK_SCHEDULE_SOURCE
)
EFFECTIVE_ENV_UNSET=__ENERGYMK_UPDATE_UNSET_$$

PIN_STAMP=${ENERGYMK_UPDATE_PIN_STAMP:-$("$DATE" -u +%Y%m%dT%H%M%SZ)-$$}
BOT_REPO=${BOT_IMAGE_REF%:*}
PROXY_REPO=${PROXY_IMAGE_REF%:*}
BOT_PIN=$BOT_REPO:rollback-$PIN_STAMP
PROXY_PIN=$PROXY_REPO:rollback-$PIN_STAMP

# --- Arguments ----------------------------------------------------------------
ASSUME_YES=0
usage() {
  printf 'Usage: %s [--yes]\n' "${0##*/}"
}
case ${1:-} in
  --yes|-y) ASSUME_YES=1 ;;
  '') ;;
  -h|--help) usage; exit 0 ;;
  *) usage >&2; printf 'ERROR: unknown argument: %s\n' "$1" >&2; exit 2 ;;
esac
if [ "$#" -gt 1 ]; then
  usage >&2
  printf 'ERROR: unexpected extra arguments\n' >&2
  exit 2
fi

# --- State -------------------------------------------------------------------
BOT_ID=
BOT_NAME=
BOT_IMAGE_ID=
PROXY_ID=
PROXY_NAME=
PROXY_IMAGE_ID=
COMPOSE_IMAGE_REF=
COMPOSE_IMAGE_ID=
COMPOSE_ENV_FILE=
INLINE_ENV_RAW=
ENVFILE_ENV_RAW=
COMPOSE_DB_PATH=
COMPOSE_MOUNT_TARGET=
PINNED_CONTRACT=
BUILT_IMAGE_ID=
TMP_DIR=
TIE_CONTAINER=
TIE_CREATED=0

log() { printf '%s\n' "$*"; }
step() { printf '\n== %s\n' "$*"; }
fail() {
  printf '\nFAIL: %s\n' "$*" >&2
  printf 'No automatic rollback or restore was performed. The old bot is still serving unless a later step already reported a service change.\n' >&2
  exit 1
}

cleanup() {
  if [ "$TIE_CREATED" = 1 ] && [ -n "$TIE_CONTAINER" ]; then
    "$PODMAN" rm -f "$TIE_CONTAINER" >/dev/null 2>&1 || true
  fi
  if [ -n "$TMP_DIR" ]; then
    rm -rf "$TMP_DIR"
  fi
}
trap cleanup EXIT

require_command() {
  command -v "$1" >/dev/null 2>&1 || fail "required command not found: $1"
}

# COMPOSE is either a single executable (a test mock) or a command plus
# arguments such as the default "podman compose". Word splitting is intentional.
compose() {
  local -a cmd
  read -r -a cmd <<<"$COMPOSE"
  ((${#cmd[@]} > 0)) || fail "COMPOSE is empty"
  "${cmd[@]}" "$@"
}

container_name() {
  local name
  name=$("$PODMAN" inspect --format '{{.Name}}' "$1") || fail "podman inspect failed for $1"
  printf -v "$2" '%s' "${name#/}"
}

container_image() {
  local image
  image=$("$PODMAN" inspect --format '{{.Image}}' "$1") || fail "podman inspect failed for $1"
  printf -v "$2" '%s' "$image"
}

container_state() {
  "$PODMAN" inspect --format '{{.State.Status}}' "$1" 2>/dev/null || true
}

container_health() {
  "$PODMAN" inspect --format '{{if .State.Health}}{{.State.Health.Status}}{{end}}' "$1" 2>/dev/null || true
}

container_env_value() {
  local key=$1 envs
  envs=$("$PODMAN" inspect --format '{{range .Config.Env}}{{println .}}{{end}}' "$2") || return 1
  local line value found=0
  while IFS= read -r line; do
    if [[ $line == "$key="* ]]; then
      value=${line#*=}
      found=1
    fi
  done <<<"$envs"
  if [ "$found" = 1 ]; then
    printf '%s\n' "$value"
    return 0
  fi
  return 1
}

image_env_value() {
  local key=$1 envs
  envs=$("$PODMAN" image inspect --format '{{range .Config.Env}}{{println .}}{{end}}' "$2") || return 1
  local line value found=0
  while IFS= read -r line; do
    if [[ $line == "$key="* ]]; then
      value=${line#*=}
      found=1
    fi
  done <<<"$envs"
  if [ "$found" = 1 ]; then
    printf '%s\n' "$value"
    return 0
  fi
  return 1
}
env_raw_value() {
  local key=$1 source=${2:-} kind a b value found=1
  while IFS=$'\t' read -r kind a b; do
    case $kind in
      envkv)
        if [ "$a" = "$key" ]; then
          value=$(strip_quotes "$b")
          found=0
        fi
        ;;
      envitem)
        if [[ $a == "$key="* ]]; then
          value=$(strip_quotes "${a#*=}")
          found=0
        fi
        ;;
    esac
  done <<<"$source"
  if [ "$found" = 0 ]; then
    printf '%s\n' "$value"
    return 0
  fi
  return 1
}

# Service env_file values are parsed by the Compose provider's dotenv parser.
# The probe exposes them through compose-file interpolation; the target keys are
# unset in the probe subshell because a service env_file value is not overridden
# by the caller's shell environment, while compose-file interpolation would
# otherwise prefer the shell value.
envfile_env_value() {
  local key=$1 value
  value=$(env_raw_value "$key" "$ENVFILE_ENV_RAW") || return 1
  [ "$value" = "$EFFECTIVE_ENV_UNSET" ] && return 1
  printf '%s\n' "$value"
}

compose_env_value() {
  local key=$1 value
  if value=$(env_raw_value "$key" "$INLINE_ENV_RAW"); then
    printf '%s\n' "$value"
    return 0
  fi
  if value=$(envfile_env_value "$key"); then
    printf '%s\n' "$value"
    return 0
  fi
  image_env_value "$key" "$COMPOSE_IMAGE_ID"
}

container_mounts() {
  "$PODMAN" inspect --format '{{range .Mounts}}{{printf "%s\t%s\n" .Source .Destination}}{{end}}' "$1"
}

resolve_container() {
  local service=$1 var=$2 expected listing line id name
  local -a ids=()
  expected="${COMPOSE_PROJECT}_${service}_1"

  listing=$("$PODMAN" ps -a --format '{{.ID}} {{.Names}}' --filter "name=$expected") ||
    fail "podman ps failed while resolving the $service container"
  while IFS= read -r line; do
    if [[ -z $line ]]; then continue; fi
    id=${line%% *}
    name=${line#* }
    if [[ $name == "$expected" ]]; then ids+=("$id"); fi
  done <<<"$listing"

  if ((${#ids[@]} == 0)); then
    listing=$("$PODMAN" ps -a --format '{{.ID}}' \
      --filter "label=com.docker.compose.project=$COMPOSE_PROJECT" \
      --filter "label=com.docker.compose.service=$service") ||
      fail "podman ps failed while resolving the $service container by label"
    while IFS= read -r id; do
      if [[ -n $id ]]; then ids+=("$id"); fi
    done <<<"$listing"
  fi

  if ((${#ids[@]} != 1)); then
    fail "found ${#ids[@]} containers for $service (expected exactly one); set COMPOSE_PROJECT_NAME or remove stale one-off containers"
  fi
  printf -v "$var" '%s' "${ids[0]}"
}

canonical_path() {
  local resolved
  resolved=$(readlink -f -- "$1") || return 1
  [ -n "$resolved" ] || return 1
  printf '%s\n' "$resolved"
}

path_covers() {
  local child=$1 ancestor=$2
  [ "$ancestor" = / ] && return 0
  [ "$child" = "$ancestor" ] || [ "$child" = "$ancestor"/* ]
}

strip_quotes() {
  local value=$1
  if [[ $value == \"*\" && $value == *\" ]]; then
    value=${value:1:${#value}-2}
  elif [[ $value == \'*\' && $value == *\' ]]; then
    value=${value:1:${#value}-2}
  fi
  printf '%s\n' "$value"
}

# --- Compose contract (parsed in memory; never printed) -----------------------
compose_config_raw() {
  local raw
  if raw=$(cd "$DEPLOY_DIR" && compose --env-file "$ENV_FILE" config --no-normalize 2>/dev/null); then
    printf '%s\n' "$raw"
    return 0
  fi
  if raw=$(cd "$DEPLOY_DIR" && compose --env-file "$ENV_FILE" config 2>/dev/null); then
    printf '%s\n' "$raw"
    return 0
  fi
  return 1
}

compose_effective_config_raw() {
  local raw
  # A service env_file value is not overridden by the caller's shell, but
  # compose-file interpolation prefers the shell environment. Unset only the
  # probed keys in this subshell so a shell value cannot shadow the env_file;
  # keep every other variable so interpolation dependencies inside the env file
  # still resolve exactly as they do for the provider.
  if raw=$(cd "$DEPLOY_DIR" &&
      unset "${ENV_PROBE_KEYS[@]}" &&
      compose -f "$TMP_DIR/effective-env.yml" \
        --env-file "$ENV_FILE" config --no-normalize 2>/dev/null); then
    printf '%s\n' "$raw"
    return 0
  fi
  if raw=$(cd "$DEPLOY_DIR" &&
      unset "${ENV_PROBE_KEYS[@]}" &&
      compose -f "$TMP_DIR/effective-env.yml" \
        --env-file "$ENV_FILE" config 2>/dev/null); then
    printf '%s\n' "$raw"
    return 0
  fi
  return 1
}

write_effective_env_probe() {
  local file=$TMP_DIR/effective-env.yml key
  {
    printf 'services:\n  effective:\n    image: scratch\n    environment:\n'
    for key in "${ENV_PROBE_KEYS[@]}"; do
      printf '      %s: ${%s-%s}\n' "$key" "$key" "$EFFECTIVE_ENV_UNSET"
    done
  } > "$file"
}

filter_compose_service() { # $1=service name; resolved YAML on stdin
  "$AWK" -v service="$1" '
    function trim(s, t) { t=s; sub(/^[ \t]+/, "", t); sub(/[ \t]+$/, "", t); return t }
    BEGIN { in_services=0; in_service=0; mode="" }
    /^services:[ \t]*$/ { in_services=1; next }
    in_services && /^[^ \t#]/ { in_services=0 }
    !in_services { next }
    /^  [A-Za-z0-9._-]+:[ \t]*$/ {
      name=$0; sub(/^  /, "", name); sub(/:.*/, "", name)
      in_service=(name==service); mode=""; next
    }
    !in_service { next }
    /^    [A-Za-z0-9._-]+:[ \t]*/ {
      key=$0; sub(/^    /, "", key); sub(/:.*/, "", key)
      value=$0; sub(/^[^:]*:[ \t]*/, "", value); value=trim(value)
      if (key=="image") {
        if (value=="") print "error\tcompose bot image is empty"; else print "image\t" value
        mode=""
      } else if (key=="environment") {
        mode="environment"
        if (value!="") print "error\tinline environment syntax is unsupported"
      } else if (key=="env_file") {
        mode="env_file"
        if (value!="") print "envfile\t" value
      } else if (key=="volumes") {
        mode="volumes"
        if (value!="") print "volume\t" value
      } else {
        mode=""
      }
      next
    }
    /^    - [^ \t]/ {
      item=trim(substr($0, 7))
      if (mode=="env_file") {
        if (item ~ /^(path|source):/) print "envfilelong\t" item; else print "envfile\t" item
      } else if (mode=="volumes") {
        if (item ~ /^(type|source|target|read_only):/) print "volumelong\t" item; else print "volume\t" item
      } else if (mode=="environment") {
        print "envitem\t" item
      }
      next
    }
    /^      - [^ \t]/ {
      if (mode=="environment") {
        item=trim(substr($0, 9))
        print "envitem\t" item
      }
      next
    }
    /^      [A-Za-z_][A-Za-z0-9_]*:/ {
      if (mode=="environment") {
        key=$0; sub(/^      /, "", key); sub(/:.*/, "", key)
        value=$0; sub(/^[^:]*:[ \t]*/, "", value)
        print "envkv\t" key "\t" trim(value)
      }
      next
    }
  '
}

parse_compose_bot() {
  local raw
  raw=$(compose_config_raw) || fail "could not resolve the Compose configuration"
  printf '%s\n' "$raw" | filter_compose_service bot
}

parse_effective_env() {
  local raw
  raw=$(compose_effective_config_raw) || fail "could not resolve effective env_file values"
  printf '%s\n' "$raw" | filter_compose_service effective
}

refresh_effective_env() {
  INLINE_ENV_RAW=$(parse_compose_bot) || fail "could not resolve the Compose bot environment"
  write_effective_env_probe
  ENVFILE_ENV_RAW=$(parse_effective_env) || fail "could not resolve effective env_file values"
}

resolve_compose_contract() {
  local parsed kind a b
  local -a image_refs=() env_files=() volumes=()
  refresh_effective_env
  parsed=$INLINE_ENV_RAW

  while IFS=$'\t' read -r kind a b; do
    case $kind in
      image) image_refs+=("$(strip_quotes "$a")") ;;
      envfile) env_files+=("$(strip_quotes "$a")") ;;
      envkv|envitem) ;;
      volume) volumes+=("$(strip_quotes "$a")") ;;
      envfilelong|volumelong)
        fail "compose bot uses long-syntax $kind entries; use the documented short syntax"
        ;;
      error) fail "compose bot configuration problem: $a" ;;
    esac
  done <<<"$parsed"


  ((${#image_refs[@]} == 1)) || fail "compose bot must resolve to exactly one image reference"
  COMPOSE_IMAGE_REF=${image_refs[0]}
  [[ $COMPOSE_IMAGE_REF == "$BOT_IMAGE_REF" ]] ||
    fail "compose bot image '$COMPOSE_IMAGE_REF' does not match the expected '$BOT_IMAGE_REF'"
  COMPOSE_IMAGE_ID=$("$PODMAN" image inspect --format '{{.Id}}' "$COMPOSE_IMAGE_REF" 2>/dev/null) ||
    fail "compose bot image is not present locally: $COMPOSE_IMAGE_REF"
  [[ ${COMPOSE_IMAGE_ID#sha256:} == "${BOT_IMAGE_ID#sha256:}" ]] ||
    fail "compose bot image ($COMPOSE_IMAGE_ID) does not match the running bot image ($BOT_IMAGE_ID)"

  ((${#env_files[@]} > 0)) || fail "compose bot must declare env_file"
  local env_canon
  for env_canon in "${env_files[@]}"; do
    env_canon=$(canonical_path "$env_canon") || fail "cannot canonicalize compose bot env_file"
    [[ $env_canon == "$ENV_FILE" ]] ||
      fail "compose bot env_file '$env_canon' does not match the deployment env file '$ENV_FILE'"
  done
  COMPOSE_ENV_FILE=$ENV_FILE

  COMPOSE_DB_PATH=$(compose_env_value ENERGYMK_DB_PATH) ||
    fail "could not resolve ENERGYMK_DB_PATH from the compose bot environment, env_file, or image"
  [[ -n $COMPOSE_DB_PATH ]] ||
    fail "compose bot ENERGYMK_DB_PATH is empty"
  [[ $COMPOSE_DB_PATH == /* ]] ||
    fail "compose bot ENERGYMK_DB_PATH must be absolute"
  [[ ${COMPOSE_DB_PATH##*/} == energy.db ]] ||
    fail "compose bot database filename must be energy.db"
  COMPOSE_MOUNT_TARGET=${COMPOSE_DB_PATH%/*}
  [[ -n $COMPOSE_MOUNT_TARGET && $COMPOSE_MOUNT_TARGET != / ]] ||
    fail "compose bot database must be below a dedicated mounted directory"

  local spec src rest target opts src_canon
  local -a data_mounts=()
  for spec in "${volumes[@]}"; do
    [[ $spec == *:* ]] || fail "compose bot volume entry is not short syntax: $spec"
    src=${spec%%:*}; rest=${spec#*:}; target=${rest%%:*}
    if [[ $rest == *:* ]]; then opts=${rest#*:}; else opts=; fi
    [[ -n $src && -n $target && $target == /* ]] || fail "malformed compose bot volume: $spec"
    src_canon=$(canonical_path "$src") || fail "cannot canonicalize compose bot volume source: $src"
    if [[ $src_canon == "$DATA_DIR" && $target == "$COMPOSE_MOUNT_TARGET" ]]; then
      case ",$opts," in
        *,ro,*) fail "compose bot data mount '$spec' is read-only" ;;
      esac
      data_mounts+=("$spec")
    elif path_covers "$COMPOSE_DB_PATH" "$src_canon"; then
      fail "compose bot mounts '$src_canon' over the database path"
    elif path_covers "$COMPOSE_DB_PATH" "$target"; then
      fail "compose bot mount target '$target' shadows the database path"
    fi
  done
  ((${#data_mounts[@]} == 1)) ||
    fail "compose bot must mount '$DATA_DIR' read-write at '$COMPOSE_MOUNT_TARGET' exactly once"
}

verify_running_contract() {
  local img db mounts src dst src_canon found=0 key val
  container_image "$BOT_ID" img
  [[ ${img#sha256:} == "${COMPOSE_IMAGE_ID#sha256:}" ]] ||
    fail "the running bot image ($img) is not the compose-selected image ($COMPOSE_IMAGE_ID)"
  db=$(container_env_value ENERGYMK_DB_PATH "$BOT_ID") ||
    fail "the running bot container does not define ENERGYMK_DB_PATH"
  [[ $db == "$COMPOSE_DB_PATH" ]] ||
    fail "the running bot database path '$db' does not match the compose-resolved path '$COMPOSE_DB_PATH'"
  mounts=$(container_mounts "$BOT_ID") || fail "podman inspect failed for the running bot mounts"
  while IFS=$'\t' read -r src dst; do
    [[ -z $src && -z $dst ]] && continue
    src_canon=$(canonical_path "$src") || fail "cannot canonicalize running bot mount source: $src"
    if [[ $src_canon == "$DATA_DIR" && $dst == "$COMPOSE_MOUNT_TARGET" ]]; then
      found=$((found + 1))
    elif path_covers "$COMPOSE_DB_PATH" "$src_canon"; then
      fail "the running bot mounts '$src_canon' over the database path"
    elif path_covers "$COMPOSE_DB_PATH" "$dst"; then
      fail "the running bot mount target '$dst' shadows the database path"
    fi
  done <<<"$mounts"
  [ "$found" = 1 ] ||
    fail "the running bot must mount '$DATA_DIR' at '$COMPOSE_MOUNT_TARGET' exactly once (found $found)"
  verify_secret_parity
}

# Fingerprint every resolved input that determines recreation: the complete
# effective Compose configuration from the same provider, working directory and
# environment that `up` uses, plus the exact bytes of every resolved service
# env_file. This catches drift in settings that the narrow contract does not
# name (user, networks, command, HTTP_ADDR, and so on). Only a SHA-256 digest is
# returned; the configuration, env_file contents and digest are never printed.
# Callers re-resolve first so this reflects the current provider result.
compose_contract_fingerprint() {
  local raw kind a b env_file config_digest file_digest
  local -a env_files=() canonical_env_files=() env_lines=()

  raw=$(compose_config_raw) || return 1
  [[ -n $raw ]] || return 1

  while IFS=$'\t' read -r kind a b; do
    case $kind in
      envfile) env_files+=("$(strip_quotes "$a")") ;;
      envfilelong) return 1 ;;
      error) return 1 ;;
      image|envkv|envitem|volume) ;;
    esac
  done < <(printf '%s\n' "$raw" | filter_compose_service bot)

  ((${#env_files[@]} > 0)) || return 1
  # The provider reads relative env_file paths from the Compose project
  # directory; resolve them the same way regardless of the caller's cwd.
  for env_file in "${env_files[@]}"; do
    case $env_file in
      /*) ;;
      *) env_file=$DEPLOY_DIR/$env_file ;;
    esac
    env_file=$(canonical_path "$env_file") || return 1
    [ -r "$env_file" ] || return 1
    canonical_env_files+=("$env_file")
  done

  config_digest=$(printf '%s\n' "$raw" | "$SHA256SUM" | "$AWK" '{print $1}') ||
    return 1
  for env_file in "${canonical_env_files[@]}"; do
    file_digest=$("$SHA256SUM" -- "$env_file" | "$AWK" '{print $1}') ||
      return 1
    env_lines+=("$(printf 'env_file\t%s\t%s' "$env_file" "$file_digest")")
  done
  {
    printf 'compose_config\t%s\n' "$config_digest"
    printf '%s\n' "${env_lines[@]}"
  } | "$SHA256SUM" | "$AWK" '{print $1}'
}

# Callers must refresh the Compose resolution first; the probe values are read
# from INLINE_ENV_RAW and ENVFILE_ENV_RAW.

verify_secret_parity() {
  local key val expected
  for key in ENERGYMK_TELEGRAM_BOT_TOKEN ENERGYMK_SESSION_KEY ENERGYMK_TOTP_ENCRYPTION_KEY; do
    val=$(container_env_value "$key" "$BOT_ID") || fail "the running bot is missing $key"
    [ -n "$val" ] || fail "the running bot has an empty $key"
    expected=$(compose_env_value "$key") ||
      fail "could not resolve the effective compose value for $key"
    [ "$val" = "$expected" ] ||
      fail "the effective compose value for $key differs from the running bot; refusing to recreate with changed secrets"
  done
}

# --- Build context digest -----------------------------------------------------
# Dockerfile copies only cmd and internal into the image build; deploy/tools is
# not part of the image context, so the updater's helper is intentionally
# excluded from this digest.
digest() {
  (cd "$ROOT_DIR" && "$FIND" Dockerfile .dockerignore go.mod go.sum cmd internal -type f -print0 |
    "$SORT" -z | "$XARGS" -0 "$SHA256SUM" | "$SHA256SUM" | "$AWK" '{print $1}')
}

# --- Migration evidence ------------------------------------------------------
# The trusted local helper reads the exact embedded //go:embed table from a
# stripped ELF binary. -check DIR compares embedded base names and SHA-256
# bodies with the repository .sql files and fails on any addition, removal, or
# body drift. It never executes the binary or opens a database.
build_migration_helper() {
  if [ -n "$MIGRATION_MANIFEST" ]; then
    [ -x "$MIGRATION_MANIFEST" ] ||
      fail "ENERGYMK_UPDATE_MIGRATION_MANIFEST is set but not executable: $MIGRATION_MANIFEST"
    log "migration helper: $MIGRATION_MANIFEST (prebuilt override)"
    return
  fi
  local source=$DEPLOY_DIR/tools/migration-manifest required current
  [ -f "$source/main.go" ] || fail "trusted migration helper source is missing: $source/main.go"
  require_command "$GO"
  required=$("$AWK" '$1=="go" {print $2; exit}' "$ROOT_DIR/go.mod")
  current=$(GOTOOLCHAIN=local "$GO" env GOVERSION 2>/dev/null) ||
    fail "cannot query the Go toolchain version"
  current=${current#go}
  current=${current%% *}
  [ -n "$required" ] && [ -n "$current" ] ||
    fail "cannot determine the required or current Go version"
  printf '%s\n%s\n' "$required" "$current" | "$SORT" -V -C ||
    fail "Go $current is older than the module requirement $required; install a compatible Go toolchain"
  MIGRATION_MANIFEST=$TMP_DIR/migration-manifest
  (cd "$ROOT_DIR" &&
    GOTOOLCHAIN=local CGO_ENABLED=0 "$GO" build -trimpath -buildvcs=false \
      -o "$MIGRATION_MANIFEST" ./deploy/tools/migration-manifest) ||
    fail "could not build the trusted migration helper with the local Go toolchain"
  [ -x "$MIGRATION_MANIFEST" ] || fail "the built migration helper is not executable"
  log "migration helper: built from deploy/tools/migration-manifest with Go $current"
}

check_migrations() {
  local binary=$1 label=$2
  "$MIGRATION_MANIFEST" -check "$MIGRATION_DIR" "$binary" ||
    fail "$label migration manifest does not exactly match $MIGRATION_DIR; stopping with the old bot still serving. No backup or database access was performed; a migration rollout is a separate change."
}

# --- Readiness and HTTPS ------------------------------------------------------
wait_bot_ready() {
  local deadline=$((SECONDS + READY_TIMEOUT)) remaining probe_timeout body
  while :; do
    remaining=$((deadline - SECONDS))
    [ "$remaining" -gt 0 ] || fail "the bot did not become ready within ${READY_TIMEOUT}s"
    probe_timeout=$((remaining < 10 ? remaining : 10))
    body=$("$TIMEOUT" --kill-after=2 "$probe_timeout" "$PODMAN" exec "$BOT_ID" \
      curl --fail --silent --show-error --connect-timeout 3 --max-time 5 \
      http://127.0.0.1:8080/readyz 2>/dev/null || true)
    if [[ $body == *'"status":"ready"'* && $body == *'"migrations":"ok"'* ]]; then
      log "readyz: $body"
      return 0
    fi
    remaining=$((deadline - SECONDS))
    [ "$remaining" -gt 0 ] || fail "the bot did not become ready within ${READY_TIMEOUT}s; last response: ${body:-<none>}"
    "$SLEEP" $((remaining < 5 ? remaining : 5))
  done
}

refresh_proxy() {
  local deadline=$((SECONDS + 30)) state current
  "$PODMAN" restart "$PROXY_ID" >/dev/null 2>&1 || return 1
  while :; do
    state=$(container_state "$PROXY_ID")
    [ "$state" = running ] && break
    [ "$SECONDS" -lt "$deadline" ] || return 1
    "$SLEEP" 2
  done
  current=$("$PODMAN" inspect --format '{{.Image}}' "$PROXY_ID" 2>/dev/null) || return 1
  [ "$current" = "$PROXY_IMAGE_ID" ] || return 1
  return 0
}

# Read-only diagnosis after a failed recreate: refresh the proxy only when the
# replacement already happened (built image running). A surviving old bot means
# the proxy must not be restarted.
failed_recreate_left_running_built_bot() {
  local id image state listing
  local -a ids=()
  listing=$("$PODMAN" ps -a --format '{{.ID}}' \
    --filter "label=com.docker.compose.project=$COMPOSE_PROJECT" \
    --filter "label=com.docker.compose.service=bot" 2>/dev/null) || return 1
  while IFS= read -r id; do
    [ -n "$id" ] && ids+=("$id")
  done <<<"$listing"
  if ((${#ids[@]} == 0)); then
    log "failed recreate: no bot container found; the proxy was not restarted"
    return 1
  fi
  if ((${#ids[@]} != 1)); then
    log "failed recreate: multiple bot containers found; the proxy was not restarted"
    return 1
  fi
  id=${ids[0]}
  image=$("$PODMAN" inspect --format '{{.Image}}' "$id" 2>/dev/null) || return 1
  state=$("$PODMAN" inspect --format '{{.State.Status}}' "$id" 2>/dev/null) || return 1
  log "failed recreate state: bot $id image $image state ${state:-unknown}"
  [ "$image" = "$BUILT_IMAGE_ID" ] && [ "$state" = running ]
}

https_get() {
  local path=$1 deadline=$((SECONDS + HTTPS_TIMEOUT)) remaining rc output max_time connect_timeout
  local -a args
  while :; do
    remaining=$((deadline - SECONDS))
    [ "$remaining" -gt 0 ] || return 1
    max_time=$((remaining < 5 ? remaining : 5))
    connect_timeout=$((remaining < 3 ? remaining : 3))
    args=(--fail --silent --show-error --connect-timeout "$connect_timeout" --max-time "$max_time")
    if [ -n "$TLS_CA" ]; then args+=(--cacert "$TLS_CA"); fi
    rc=0
    output=$("$CURL" "${args[@]}" "$HTTPS_URL$path" 2>&1) || rc=$?
    if [ "$rc" -eq 0 ]; then
      printf '%s' "$output"
      return 0
    fi
    case $rc in
      6|7|28|35|52|55|56) ;; # DNS, connect, timeout, handshake, transfer
      *)
        printf 'curl exit %s for %s: %s\n' "$rc" "$path" "$output" >&2
        return 1
        ;;
    esac
    remaining=$((deadline - SECONDS))
    if [ "$remaining" -le 0 ]; then
      printf 'no successful HTTPS response for %s within %ss (curl exit %s)\n' "$path" "$HTTPS_TIMEOUT" "$rc" >&2
      return 1
    fi
    "$SLEEP" $((remaining < 2 ? remaining : 2))
  done
}

scan_logs() {
  local logs fatal review
  logs=$("$PODMAN" logs --since 10m "$BOT_ID" 2>&1 || true)
  fatal=$("$GREP" -E 'service failed|panic|fatal|failed to start|migration failed|failed to apply' <<<"$logs" || true)
  [ -z "$fatal" ] || fail "fatal log lines after recreate: $fatal"
  review=$("$GREP" -E 'ERROR|error=' <<<"$logs" || true)
  if [ -n "$review" ]; then
    log "REVIEW REQUIRED (non-fatal log lines; source errors can legitimately precede fallback):"
    printf '%s\n' "$review"
  else
    log "no ERROR log lines since recreate"
  fi
}

# --- Preflight ---------------------------------------------------------------
step "preflight: commands and rootless Podman"
for tool in "$PODMAN" "$CURL" "$AWK" "$GREP" "$FIND" "$SORT" "$XARGS" "$SHA256SUM" "$MKTEMP" "$DATE" "$SLEEP" "$TIMEOUT" "$SYSTEMCTL" "$STAT"; do
  require_command "$tool"
done
compose version >/dev/null 2>&1 || fail "the podman compose provider is not available"
[ "$EUID" -ne 0 ] || fail "run as the deployment user, not root"
rootless=$("$PODMAN" info --format '{{.Host.Security.Rootless}}' 2>/dev/null) || fail "cannot query podman"
[ "$rootless" = true ] || fail "podman is not running rootless"
log "podman: $("$PODMAN" --version)"

step "preflight: trusted migration helper and Go toolchain"
TMP_DIR=$("$MKTEMP" -d) || fail "could not create a temporary directory"
build_migration_helper

step "preflight: Compose identity and overrides"
[ -z "${COMPOSE_FILE:-}" ] || fail "COMPOSE_FILE is set; refusing unrelated Compose files"
for override in "$DEPLOY_DIR/docker-compose.override.yml" "$DEPLOY_DIR/compose.override.yml"; do
  [ -e "$override" ] && fail "unexpected Compose override: $override"
done
log "compose project: $COMPOSE_PROJECT (repository compose only)"

step "preflight: environment file (secret-safe)"
[ -f "$ENV_FILE" ] && [ -r "$ENV_FILE" ] || fail "env file is missing or unreadable: $ENV_FILE"
mode=$("$STAT" -c '%a' "$ENV_FILE")
case $mode in
  600|400|0) ;;
  *) fail "env file mode $mode is not 0600 or stricter" ;;
esac
write_effective_env_probe
ENVFILE_ENV_RAW=$(parse_effective_env) || fail "could not resolve env file values"
for key in ENERGYMK_TELEGRAM_BOT_TOKEN ENERGYMK_SESSION_KEY ENERGYMK_TOTP_ENCRYPTION_KEY; do
  value=$(envfile_env_value "$key") || fail "env file is missing $key"
  [ -n "$value" ] || fail "env file has an empty $key"
done
policy=$(envfile_env_value ENERGYMK_SCHEDULE_SOURCE) ||
  fail "env file is missing ENERGYMK_SCHEDULE_SOURCE"
[ "$policy" = official-miyinvertor ] ||
  fail "ENERGYMK_SCHEDULE_SOURCE is not official-miyinvertor (observed '$policy')"
log "env file present, mode $mode, required keys non-empty, policy official-miyinvertor"

step "preflight: running containers"
resolve_container bot BOT_ID
resolve_container proxy PROXY_ID
container_name "$BOT_ID" BOT_NAME
container_name "$PROXY_ID" PROXY_NAME
container_image "$BOT_ID" BOT_IMAGE_ID
container_image "$PROXY_ID" PROXY_IMAGE_ID
[ "$(container_state "$BOT_ID")" = running ] || fail "bot container is not running"
[ "$(container_state "$PROXY_ID")" = running ] || fail "proxy container is not running"
health=$(container_health "$BOT_ID")
deadline=$((SECONDS + 30))
while [ "$health" != healthy ]; do
  [ "$health" = unhealthy ] && fail "bot health is unhealthy"
  [ "$SECONDS" -lt "$deadline" ] || fail "bot health is '${health:-unknown}', want healthy"
  "$SLEEP" 2
  health=$(container_health "$BOT_ID")
done
log "bot: $BOT_NAME image $BOT_IMAGE_ID health $health"
log "proxy: $PROXY_NAME image $PROXY_IMAGE_ID"

step "preflight: running bot readiness and migrations"
readyz=$("$TIMEOUT" --kill-after=2 10 "$PODMAN" exec "$BOT_ID" \
  curl --fail --silent --show-error --connect-timeout 3 --max-time 5 \
  http://127.0.0.1:8080/readyz 2>/dev/null || true)
[[ $readyz == *'"status":"ready"'* ]] || fail "running bot /readyz is not ready: ${readyz:-<none>}"
[[ $readyz == *'"migrations":"ok"'* ]] || fail "running bot /readyz does not report migrations ok: ${readyz:-<none>}"
log "readyz: $readyz"

step "preflight: Compose contract and actual use (secret-free)"
resolve_compose_contract
verify_running_contract
PINNED_CONTRACT=$(compose_contract_fingerprint) ||
  fail "could not fingerprint the resolved Compose bot contract"
proxy_compose_id=$("$PODMAN" image inspect --format '{{.Id}}' "$PROXY_IMAGE_REF" 2>/dev/null) ||
  fail "proxy image is not present locally: $PROXY_IMAGE_REF"
[[ ${proxy_compose_id#sha256:} == "${PROXY_IMAGE_ID#sha256:}" ]] ||
  fail "proxy image reference does not match the running proxy image"
[ "$("$PODMAN" image inspect --format '{{.Id}}' "$BOT_IMAGE_REF" 2>/dev/null)" = "$BOT_IMAGE_ID" ] ||
  fail "$BOT_IMAGE_REF no longer resolves to the running bot image"
[ "$("$PODMAN" image inspect --format '{{.Id}}' "$PROXY_IMAGE_REF" 2>/dev/null)" = "$PROXY_IMAGE_ID" ] ||
  fail "$PROXY_IMAGE_REF no longer resolves to the running proxy image"
log "compose bot image: $COMPOSE_IMAGE_REF ($COMPOSE_IMAGE_ID)"
log "compose env_file: $COMPOSE_ENV_FILE"
log "compose database: $COMPOSE_DB_PATH at mount $DATA_DIR:$COMPOSE_MOUNT_TARGET"

step "preflight: proxy configuration is the frozen baked file"
baked=$("$PODMAN" exec "$PROXY_ID" cat "$PROXY_CONFIG" 2>/dev/null) ||
  fail "cannot read the baked proxy config from $PROXY_CONFIG"
repo_conf=$(<"$DEPLOY_DIR/nginx.conf")
[ "$baked" = "$repo_conf" ] ||
  fail "the running proxy config differs from deploy/nginx.conf; rebuild the proxy separately before updating the bot"
log "proxy baked config matches deploy/nginx.conf"

step "preflight: TLS CA and existing HTTPS endpoint"
[ -n "$TLS_CA" ] ||
  fail "no TLS CA configured; set ENERGYMK_UPDATE_TLS_CA or install the mkcert CA at ~/.local/share/mkcert/rootCA.pem"
[ -f "$TLS_CA" ] && [ -r "$TLS_CA" ] || fail "TLS CA is missing or unreadable: $TLS_CA"
health_body=$(https_get /healthz) ||
  fail "the existing HTTPS /healthz failed; refusing to update before TLS is verified"
[[ $health_body == *'"status":"ok"'* ]] ||
  fail "the existing HTTPS /healthz is not ok: $health_body"
ready_body=$(https_get /readyz) ||
  fail "the existing HTTPS /readyz failed; refusing to update before TLS is verified"
[[ $ready_body == *'"status":"ready"'* ]] ||
  fail "the existing HTTPS /readyz is not ready: $ready_body"
[[ $ready_body == *'"migrations":"ok"'* ]] ||
  fail "the existing HTTPS /readyz does not report migrations ok: $ready_body"
log "existing HTTPS /healthz and /readyz verified with the configured CA"

step "preflight: no unexpected supervisor"
units=$("$SYSTEMCTL" --user list-unit-files 2>/dev/null | "$GREP" -i energymk || true)
timers=$("$SYSTEMCTL" --user list-timers --all --no-pager 2>/dev/null | "$GREP" -i energymk || true)
cron=$(crontab -l 2>/dev/null | "$GREP" -i energymk || true)
[ -z "$units$timers$cron" ] || fail "an unexpected systemd unit, timer, or crontab entry manages energymk"
if compgen -G "${HOME:-}/.config/containers/systemd/*energymk*" >/dev/null; then
  fail "unexpected quadlet files under ~/.config/containers/systemd"
fi
log "no energymk supervisor found"

step "preflight: running bot migration evidence (exact embedded bodies)"
"$PODMAN" cp "$BOT_ID:$BOT_BINARY" "$TMP_DIR/running-bot" >/dev/null ||
  fail "could not copy the running bot binary"
check_migrations "$TMP_DIR/running-bot" "running bot"
log "running bot embeds exactly the repository migration names and SHA-256 bodies"

step "operator confirmation"
printf '\nPreflight passed. The script will now:\n'
printf '  - pin the running images as %s and %s\n' "$BOT_PIN" "$PROXY_PIN"
printf '  - build the bot image (services keep running)\n'
printf '  - recreate only the bot container from the built image\n'
printf '  - restart the existing proxy so nginx re-resolves the bot\n'
printf 'It will not open the database, create a backup, or roll back automatically.\n'
if [ "$ASSUME_YES" = 0 ]; then
  [ -t 0 ] || fail "interactive confirmation required (stdin is not a TTY); use --yes for automation"
  read -r -p 'Proceed? [y/N] ' answer
  case $answer in
    y|Y|yes|YES) ;;
    *) log 'Aborted; nothing changed.'; exit 0 ;;
  esac
fi

# --- Pin immutable running IDs ------------------------------------------------
step "pin running image IDs"
pin() {
  local id=$1 tag=$2 current
  if "$PODMAN" image exists "$tag" 2>/dev/null; then
    current=$("$PODMAN" image inspect --format '{{.Id}}' "$tag")
    [ "$current" = "$id" ] || fail "$tag already points to $current, not $id; refusing to repoint"
    log "$tag already pins $id"
  else
    "$PODMAN" tag "$id" "$tag" >/dev/null || fail "could not pin $id as $tag"
    log "pinned $tag -> $id"
  fi
  [ "$("$PODMAN" image inspect --format '{{.Id}}' "$tag")" = "$id" ] ||
    fail "$tag does not resolve to $id"
}
pin "$BOT_IMAGE_ID" "$BOT_PIN"
pin "$PROXY_IMAGE_ID" "$PROXY_PIN"

# --- Build --------------------------------------------------------------------
step "build bot image (services keep running)"
before=$(digest)
log "build-context digest before: $before"
(cd "$DEPLOY_DIR" && compose --env-file "$ENV_FILE" build bot) || fail "bot image build failed"
after=$(digest)
if [ "$before" != "$after" ]; then
  "$PODMAN" untag "$BOT_IMAGE_REF" >/dev/null 2>&1 || true
  fail "build context changed during the build (before=$before after=$after); $BOT_IMAGE_REF tag quarantined"
fi
BUILT_IMAGE_ID=$("$PODMAN" image inspect --format '{{.Id}}' "$BOT_IMAGE_REF")
if [ "$BUILT_IMAGE_ID" = "$BOT_IMAGE_ID" ]; then
  log "build produced the same image ID as the running bot; nothing to update"
  exit 0
fi
container_image "$BOT_ID" current_image
[ "$current_image" = "$BOT_IMAGE_ID" ] || fail "the running bot changed during the build"
log "built image: $BUILT_IMAGE_ID"
log "build-context digest after: $after"

# --- Migration safety for the built image ------------------------------------
step "prove the built image embeds exactly the repository migrations"
TIE_CONTAINER=energy-update-tie-$$
if "$PODMAN" container exists "$TIE_CONTAINER" 2>/dev/null; then
  fail "disposable container $TIE_CONTAINER already exists"
fi
"$PODMAN" create --name "$TIE_CONTAINER" "$BUILT_IMAGE_ID" >/dev/null || fail "could not create a disposable container"
TIE_CREATED=1
"$PODMAN" cp "$TIE_CONTAINER:$BOT_BINARY" "$TMP_DIR/built-bot" >/dev/null ||
  fail "could not copy the built bot binary"
"$PODMAN" rm -f "$TIE_CONTAINER" >/dev/null
TIE_CREATED=0
TIE_CONTAINER=
check_migrations "$TMP_DIR/built-bot" "built bot"
log "built image embeds exactly the repository migration names and SHA-256 bodies"

step "pre-recreate: resolved compose contract and secret parity are unchanged"
refresh_effective_env
contract_now=$(compose_contract_fingerprint) ||
  fail "could not re-resolve the Compose bot contract before recreation"
[ "$contract_now" = "$PINNED_CONTRACT" ] ||
  fail "the resolved compose bot contract changed after preflight; refusing to recreate with a stale contract"
verify_secret_parity

# --- Recreate the bot ---------------------------------------------------------
step "recreate bot from the built image (no rebuild, no pull)"
[ "$("$PODMAN" image inspect --format '{{.Id}}' "$BOT_IMAGE_REF" 2>/dev/null)" = "$BUILT_IMAGE_ID" ] ||
  fail "$BOT_IMAGE_REF no longer resolves to the built image"
up_rc=0
(cd "$DEPLOY_DIR" && compose --env-file "$ENV_FILE" up -d --no-deps --no-build --force-recreate bot) ||
  up_rc=$?
if [ "$up_rc" -ne 0 ]; then
  if failed_recreate_left_running_built_bot; then
    log "the failed recreate had already replaced the bot; refreshing the proxy before exiting"
    refresh_proxy || log "proxy refresh failed; inspect the proxy and bot container IPs manually"
  else
    log "the failed recreate did not leave a running built bot; the proxy was not restarted"
  fi
  fail "bot recreate failed (compose exit $up_rc); no automatic rollback"
fi
resolve_container bot BOT_ID
container_name "$BOT_ID" BOT_NAME
container_image "$BOT_ID" current_image
if [ "$current_image" != "$BUILT_IMAGE_ID" ]; then
  log "the new bot container is not running the built image; refreshing the proxy before exiting"
  if refresh_proxy; then
    log "proxy refreshed to the recreated bot"
  else
    log "proxy refresh also failed; the proxy may still target the removed bot IP; do not repeat the update"
  fi
  fail "the new bot container is not running the built image"
fi
log "bot container $BOT_NAME runs $BUILT_IMAGE_ID"

step "bounded readiness gate"
gate_rc=0
( wait_bot_ready; scan_logs ) || gate_rc=$?
if [ "$gate_rc" -ne 0 ]; then
  log "readiness/log gate failed (exit $gate_rc); refreshing the proxy to the recreated bot before exiting"
  if refresh_proxy; then
    log "proxy refreshed to the recreated bot; the failed gate result is preserved"
  else
    log "proxy refresh after the failed gate also failed; the proxy may still target the removed bot IP; do not repeat the update"
  fi
  exit "$gate_rc"
fi

# --- Refresh the proxy --------------------------------------------------------
step "restart the existing proxy (dynamic bot IP refresh)"
refresh_proxy ||
  fail "the bot is ready, but the proxy failed to restart; do not repeat the update to fix the proxy"
log "proxy restarted on $PROXY_IMAGE_ID"

step "certificate-verified HTTPS checks (no -k)"
health_body=$(https_get /healthz) || fail "HTTPS /healthz failed"
[[ $health_body == *'"status":"ok"'* ]] || fail "HTTPS /healthz is not ok: $health_body"
ready_body=$(https_get /readyz) || fail "HTTPS /readyz failed"
[[ $ready_body == *'"status":"ready"'* ]] || fail "HTTPS /readyz is not ready: $ready_body"
[[ $ready_body == *'"migrations":"ok"'* ]] || fail "HTTPS /readyz does not report migrations ok: $ready_body"
log "https /healthz: $health_body"
log "https /readyz: $ready_body"

# --- Result -------------------------------------------------------------------
step "update complete"
container_image "$BOT_ID" BOT_IMAGE_ID
container_image "$PROXY_ID" PROXY_IMAGE_ID
log "bot container:      $BOT_NAME ($BOT_ID)"
log "bot image:          $BOT_IMAGE_ID"
log "proxy container:    $PROXY_NAME ($PROXY_ID)"
log "proxy image:        $PROXY_IMAGE_ID"
log "pinned rollback:    $BOT_PIN, $PROXY_PIN"
log ''
log 'Readiness and HTTPS are start gates only. Confirm per-region source activation and'
log 'ingestion in the admin UI (/admin/sources); health does not prove source ingestion.'
log 'No automatic rollback or restore was performed. The running and built bot binaries'
log 'were verified to embed exactly the repository migration names and SHA-256 bodies, so'
log 'this update changes no migration. The pinned tags allow a manual image-only rollback,'
log 'but that does not undo data written by the new bot or reverse forward-only migrations.'
log "  $PODMAN tag $BOT_PIN $BOT_IMAGE_REF && (cd $DEPLOY_DIR && $COMPOSE --env-file $ENV_FILE up -d --no-build --no-deps --force-recreate bot) && $PODMAN restart $PROXY_ID"
