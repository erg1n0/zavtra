#!/usr/bin/env bash
# Operator-controlled debug trial for the local rootless Podman deployment.
#
# This script changes exactly one env-file entry (ENERGYMK_LOG_LEVEL), keeps the
# running bot image frozen under a private rollback tag, from which every bot
# recreation starts with --no-build --pull=never, and restores the exact prior
# env-file bytes afterwards. It never builds, pulls, retags, opens the database,
# or rolls back automatically. See deploy/README.md.
#
# All external commands are invoked by name so a test can override them; see
# the seam table in deploy/README.md and deploy/tools/debug-trial-test.sh.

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

# --- Nonsecret path and command configuration --------------------------------
# Defaults describe the documented deployment. Every value may be overridden
# for fixtures and tests; secrets are never read into this script's output.
ENV_FILE=${ENERGYMK_DEBUG_ENV_FILE:-/opt/deploy/energy-mk/.env}
ENDPOINT=${ENERGYMK_DEBUG_ENDPOINT:-https://192.168.122.119:8443}
BOT=${ENERGYMK_DEBUG_BOT_CONTAINER:-deploy_bot_1}
PROXY=${ENERGYMK_DEBUG_PROXY_CONTAINER:-deploy_proxy_1}
BOT_IMAGE_REF=${ENERGYMK_DEBUG_BOT_IMAGE:-localhost/energymk:latest}
OVERRIDE=${ENERGYMK_DEBUG_OVERRIDE:-$DEPLOY_DIR/debug-trial.override.yml}
STATE_ROOT=${ENERGYMK_DEBUG_STATE_ROOT:-${TMPDIR:-/tmp}}
STATE_DIR_INPUT=${ENERGYMK_DEBUG_STATE_DIR:-$STATE_ROOT/energymk-debug-trial}
POLL_WAIT=${ENERGYMK_DEBUG_POLL_WAIT:-300}
HEALTH_TIMEOUT=${ENERGYMK_DEBUG_HEALTH_TIMEOUT:-150}
COMPOSE_PROJECT=${COMPOSE_PROJECT_NAME:-$(basename -- "$DEPLOY_DIR")}
COMPOSE_FILE=$DEPLOY_DIR/docker-compose.yml

TLS_CA=${ENERGYMK_DEBUG_TLS_CA:-}
if [ -z "$TLS_CA" ] && [ -r "${HOME:-}/.local/share/mkcert/rootCA.pem" ]; then
  TLS_CA=$HOME/.local/share/mkcert/rootCA.pem
fi

PODMAN=${PODMAN:-podman}
COMPOSE=${COMPOSE:-"$PODMAN compose"}
CURL=${CURL:-curl}

AWK=${AWK:-awk}
GREP=${GREP:-grep}
SORT=${SORT:-sort}
SHA256SUM=${SHA256SUM:-sha256sum}
MKTEMP=${MKTEMP:-mktemp}
DATE=${DATE:-date}
SLEEP=${SLEEP:-sleep}
STAT=${STAT:-stat}
CMP=${CMP:-cmp}
PERL=${PERL:-perl}
READLINK=${READLINK:-readlink}
ID=${ID:-id}

if ! STATE_DIR=$("$READLINK" -m -- "$STATE_DIR_INPUT"); then
  printf 'ERROR: could not canonicalize the state directory path\n' >&2
  exit 1
fi
STATE_FILE=$STATE_DIR/state

# Diagnostic message names emitted only at debug level. Only exact message
# names are counted; records themselves are never printed.
DIAG_MESSAGES=(
  'schedule poll round completed'
  'schedule operator outcome changed'
  'schedule freshness changed'
  'schedule emergency evidence changed'
  'schedule source selection changed'
)

# --- State -------------------------------------------------------------------
PHASE=levels
ACTION=run
ASSUME_ENABLE=0
ASSUME_RESTORE=0
LEVEL_ONLY=0
ENV_MUTATED=0
BOT_RECREATED=0
STATE_CREATED=0
OVERRIDE_CREATED=0
PIN_CREATED=0
ENV_TMP=
S_STAGE=
S_STAMP=
S_BOT_ID=
S_PROXY_ID=
S_BOT_IMAGE_ID=
S_PROXY_IMAGE_ID=
S_PIN=
S_SAVED=
S_PRIOR_META=
S_PRIOR_KEY_COUNT=0
S_PRIOR_DIGEST=
S_CONFIG_SIG=
S_PRIOR_LEVEL=
S_HAS_KEY=0
RUNNING_LEVEL=
ENVFILE_LEVEL=
RUNNING_FORMAT=
ENVFILE_FORMAT=

log() { printf '%s\n' "$*"; }
warn() { printf 'WARN: %s\n' "$*" >&2; }
step() { printf '\n== %s\n' "$*"; }

usage() {
  cat <<'EOF'
Usage: debug-trial.sh [run|preflight|enable|verify|restore|status]
                      [--yes-enable] [--yes-restore] [--help]

Run an operator-controlled debug trial that changes only the single
ENERGYMK_LOG_LEVEL env-file entry, freezes the running bot image under a
private rollback tag, and restores the exact prior bytes and the original
container afterwards.

Actions:
  run         full trial (default): read-only level check, preflight, typed
              ENABLE confirmation, enable, verify, typed RESTORE confirmation,
              restore
  preflight   read-only level check plus local pin/state/override preparation
  enable      apply debug and force-recreate only the bot from the pinned image
  verify      wait one poll interval, count debug records, refresh the proxy,
              and verify proxy-to-bot and certificate-checked HTTPS
  restore     restore the exact prior env-file bytes and recreate the bot
  status      print trial state paths and stage (never env values)

Options:
  --yes-enable   skip the typed ENABLE confirmation
  --yes-restore  skip the typed RESTORE confirmation
  -h, --help     show this help

`run` refuses to start without a TTY unless both --yes-enable and
--yes-restore are given. The script never prints env-file values, never builds,
pulls, retags, or uses localhost/energymk:latest as a start reference, and never
rolls back automatically after a bot recreation.
EOF
}

fail() {
  trap - ERR
  printf 'ERROR: %s\n' "$*" >&2
  handle_failure 1
}

on_err() {
  local rc=$1 line=$2
  trap - ERR
  printf '\nERROR: command failed during "%s" (line %s, exit %s).\n' \
    "$PHASE" "$line" "$rc" >&2
  handle_failure "$rc"
}

on_signal() {
  trap - INT TERM HUP
  printf '\nInterrupted during "%s".\n' "$PHASE" >&2
  handle_failure 130
}

trap 'on_err $? $LINENO' ERR
trap on_signal INT TERM HUP

print_resume() {
  printf 'State kept at: %s\n' "$STATE_DIR" >&2
  printf 'Resume with: %s restore\n' "$SCRIPT_PATH" >&2
}

# Failure policy:
#  - before any env mutation: remove the local state, override and pin.
#  - enable/verify failure before recreation: restore the saved env bytes.
#  - any failure after recreation: leave the debug-enabled container running,
#    keep the private state and override, refresh the proxy when the frozen bot
#    is running, and print the exact restore command. Never auto-rollback.
handle_failure() {
  local rc=${1:-1}
  trap - ERR

  if [ "$PHASE" = preflight ] || [ "$LEVEL_ONLY" = 1 ] || [ "$PHASE" = confirm-enable ]; then
    if [ "$PIN_CREATED" = 1 ]; then
      "$PODMAN" rmi "$S_PIN" >/dev/null 2>&1 || true
    fi
    if [ "$OVERRIDE_CREATED" = 1 ]; then
      rm -f -- "$OVERRIDE" || true
    fi
    if [ "$STATE_CREATED" = 1 ]; then
      rm -rf -- "$STATE_DIR" || true
    fi
    exit "$rc"
  fi

  if [ "$PHASE" = restore ]; then
    if [ -d "$STATE_DIR" ]; then
      if bot_is_frozen_running; then
        refresh_proxy >/dev/null 2>&1 || true
      fi
      print_resume
    fi
    exit "$rc"
  fi

  if [ "$S_STAGE" = enabled ] || [ "$S_STAGE" = verified ]; then
    if [ -d "$STATE_DIR" ]; then
      save_state 2>/dev/null || true
    fi
    if bot_is_frozen_running; then
      refresh_proxy >/dev/null 2>&1 || true
    fi
    print_resume
    exit "$rc"
  fi
  if [ "$ENV_MUTATED" = 1 ] && [ "$BOT_RECREATED" = 0 ]; then
    if env_restore_safe && restore_env_bytes >/dev/null 2>&1; then
      S_STAGE=ready
      save_state 2>/dev/null || true
      printf 'Restored the saved env-file bytes; the bot was not recreated.\n' >&2
      printf 'Retry with: %s enable\n' "$SCRIPT_PATH" >&2
    else
      printf 'WARNING: the env file changed outside ENERGYMK_LOG_LEVEL or could not be restored; leaving it untouched.\n' >&2
      printf 'The saved copy is %s\n' "$S_SAVED" >&2
      print_resume
    fi
    exit "$rc"
  fi

  if [ "$ENV_MUTATED" = 1 ] || [ "$BOT_RECREATED" = 1 ]; then
    if [ -d "$STATE_DIR" ]; then
      S_STAGE=enabled
      save_state 2>/dev/null || true
    fi
    if bot_is_frozen_running; then
      refresh_proxy >/dev/null 2>&1 || true
    fi
    print_resume
    exit "$rc"
  fi

  exit "$rc"
}

require_command() {
  command -v "$1" >/dev/null 2>&1 || fail "required command not found: $1"
}

require_tools() {
  local tool
  for tool in "$PODMAN" "$CURL" "$AWK" "$GREP" "$SORT" "$SHA256SUM" "$MKTEMP" \
    "$DATE" "$SLEEP" "$STAT" "$CMP" "$PERL" "$READLINK" "$ID"; do
    require_command "$tool"
  done
  require_command "${COMPOSE%% *}"
}

# State directories are local trust boundaries: canonical paths prevent
# repository/OpenSpec aliasing, and only owner-private 0700/0600 state is read.
check_state_dir_trust() {
  local mode uid current
  [ ! -L "$STATE_DIR_INPUT" ] ||
    fail "the state directory path must not be a symbolic link: $STATE_DIR"
  [ -d "$STATE_DIR" ] && [ ! -L "$STATE_DIR" ] ||
    fail "the state directory is not a real directory: $STATE_DIR"
  current=$("$ID" -u) || fail "could not determine the current user for state checks"
  uid=$("$STAT" -c '%u' -- "$STATE_DIR") ||
    fail "could not inspect the state directory owner: $STATE_DIR"
  [ "$uid" = "$current" ] ||
    fail "the state directory is not owned by the current user: $STATE_DIR"
  mode=$("$STAT" -c '%a' -- "$STATE_DIR") ||
    fail "could not inspect the state directory mode: $STATE_DIR"
  (( (8#$mode & 077) == 0 )) ||
    fail "the state directory permissions are too broad (require 0700): $STATE_DIR"
}

check_state_file_trust() {
  local mode uid current
  [ -f "$STATE_FILE" ] && [ ! -L "$STATE_FILE" ] ||
    fail "the state file is not a regular file: $STATE_FILE"
  current=$("$ID" -u) || fail "could not determine the current user for state checks"
  uid=$("$STAT" -c '%u' -- "$STATE_FILE") ||
    fail "could not inspect the state file owner: $STATE_FILE"
  [ "$uid" = "$current" ] ||
    fail "the state file is not owned by the current user: $STATE_FILE"
  mode=$("$STAT" -c '%a' -- "$STATE_FILE") ||
    fail "could not inspect the state file mode: $STATE_FILE"
  [ "$mode" = 600 ] || fail "the state file permissions must be 0600: $STATE_FILE"
}

# A prior trial that has not been restored is a recovery boundary. Never start
# a second trial or reinterpret its debug level as an already-debug baseline.
check_no_pending_trial_state() {
  if [ -e "$STATE_DIR" ] || [ -L "$STATE_DIR_INPUT" ]; then
    fail "pending trial restore state exists at $STATE_DIR; use restore or status to preserve recovery access"
  fi
}
# COMPOSE is either a single executable (a test mock) or a command plus
# arguments such as the default "podman compose". Word splitting is intentional.
compose() {
  local -a cmd
  read -r -a cmd <<<"$COMPOSE"
  ((${#cmd[@]} > 0)) || fail "COMPOSE is empty"
  "${cmd[@]}" "$@"
}

compose_do() {
  # podman-compose has no --project-directory flag; running the provider from
  # the deploy directory gives the same project directory for both providers.
  (cd "$DEPLOY_DIR" &&
    compose -p "$COMPOSE_PROJECT" \
      --env-file "$ENV_FILE" "$@")
}

# --- Resolved configuration parsing (never printed) --------------------------
# Extract one services.bot.environment key from the provider's resolved
# configuration. Handles both mapping and list environment forms.
awk_env_value() {
  local key=$1
  "$AWK" -v key="$key" '
    BEGIN { q=sprintf("%c",39); inserv=0; inbot=0; inenv=0; found=0; val="" }
    { line=$0; sub(/\r$/, "", line) }
    line == "services:" { inserv=1; inbot=0; inenv=0; next }
    inserv && line ~ /^[^ \t]/ { inserv=0; inbot=0; inenv=0 }
    inserv && line ~ /^  [A-Za-z0-9_.-]+:[ \t]*$/ {
      name=line; sub(/^  /, "", name); sub(/:[ \t]*$/, "", name)
      inbot=(name == "bot"); inenv=0; next
    }
    inbot && line ~ /^    environment:[ \t]*$/ { inenv=1; next }
    inbot && inenv && line ~ /^      - / {
      item=line; sub(/^      - /, "", item)
      k=item; sub(/=.*/, "", k)
      if (k == key) { val=substr(item, index(item, "=") + 1); found=1 }
      next
    }
    inbot && inenv && line ~ /^      [A-Za-z0-9_.-]+:/ {
      k=line; sub(/^      /, "", k); sub(/:.*/, "", k)
      if (k == key) {
        v=line; sub(/^      [A-Za-z0-9_.-]+:[ \t]*/, "", v)
        if (v ~ /^".*"$/) v=substr(v, 2, length(v) - 2)
        else if (length(v) >= 2 && substr(v,1,1) == q && substr(v,length(v),1) == q)
          v=substr(v, 2, length(v) - 2)
        val=v; found=1
      }
      next
    }
    END { if (found) printf "1\t%s\n", val }
  '
}

awk_env_level() { awk_env_value ENERGYMK_LOG_LEVEL; }
awk_env_format() { awk_env_value ENERGYMK_LOG_FORMAT; }

# Extract the bot service env_file paths from the provider's resolved
# configuration. podman-compose leaves env_file entries unexpanded, so the
# script must read the referenced files itself.
awk_bot_env_files() {
  "$AWK" '
    BEGIN { q=sprintf("%c",39); inserv=0; inbot=0; inenv=0 }
    { line=$0; sub(/\r$/, "", line) }
    line == "services:" { inserv=1; inbot=0; inenv=0; next }
    inserv && line ~ /^[^ \t]/ { inserv=0; inbot=0; inenv=0 }
    inserv && line ~ /^  [A-Za-z0-9_.-]+:[ \t]*$/ {
      name=line; sub(/^  /, "", name); sub(/:[ \t]*$/, "", name)
      inbot=(name == "bot"); inenv=0; next
    }
    inbot && line ~ /^    env_file:[ \t]*$/ { inenv=1; next }
    inbot && line ~ /^    env_file:[ \t]*/ {
      v=line; sub(/^    env_file:[ \t]*/, "", v)
      if (v != "" && v != "[]") { gsub(/[\[\]]/, "", v); print v }
      inenv=0; next
    }
    inbot && inenv && line ~ /^[ \t]+- / {
      item=line; sub(/^[ \t]+- /, "", item)
      sub(/^path:[ \t]*/, "", item)
      if (item ~ /^".*"$/) item=substr(item, 2, length(item) - 2)
      else if (length(item) >= 2 && substr(item,1,1) == q && substr(item,length(item),1) == q)
        item=substr(item, 2, length(item) - 2)
      print item; next
    }
    inbot && inenv && line ~ /^    [A-Za-z0-9_.-]+:/ { inenv=0 }
  '
}

# Read one key from an env_file, last occurrence wins. Prints "1<TAB>value"
# when the key is present (including an empty value) and nothing otherwise.
env_file_key_value() {
  local file=$1 key=$2
  "$AWK" -v key="$key" '
    BEGIN { q=sprintf("%c",39); seen=0; val="" }
    { line=$0; sub(/\r$/, "", line) }
    line ~ ("^[ \t]*" key "[ \t]*=") {
      v=line; sub(/^[^=]*=[ \t]*/, "", v)
      if (v ~ /^".*"$/) v=substr(v, 2, length(v) - 2)
      else if (length(v) >= 2 && substr(v,1,1) == q && substr(v,length(v),1) == q)
        v=substr(v, 2, length(v) - 2)
      val=v; seen=1
    }
    END { if (seen) printf "1\t%s\n", val }
  ' "$file"
}

env_file_key_from_config() {
  local config=$1 key=$2 paths path out raw=
  paths=$(printf '%s\n' "$config" | awk_bot_env_files) ||
    fail "could not extract the bot env_file entries"
  while IFS= read -r path; do
    [ -n "$path" ] || continue
    case $path in
      /*) ;;
      *) path=$DEPLOY_DIR/$path ;;
    esac
    [ -r "$path" ] || fail "compose bot env_file is unreadable: $path"
    out=$(env_file_key_value "$path" "$key") ||
      fail "could not read the compose bot env_file: $path"
    if [ -n "$out" ]; then
      raw=${out#*$'\t'}
    fi
  done <<<"$paths"
  printf '%s\n' "$raw"
}

env_file_level_from_config() {
  env_file_key_from_config "$1" ENERGYMK_LOG_LEVEL
}

env_file_format_from_config() {
  env_file_key_from_config "$1" ENERGYMK_LOG_FORMAT
}

awk_bot_image() {
  "$AWK" '
    BEGIN { inserv=0; inbot=0 }
    { line=$0; sub(/\r$/, "", line) }
    line == "services:" { inserv=1; inbot=0; next }
    inserv && line ~ /^[^ \t]/ { inserv=0; inbot=0 }
    inserv && line ~ /^  [A-Za-z0-9_.-]+:[ \t]*$/ {
      name=line; sub(/^  /, "", name); sub(/:[ \t]*$/, "", name)
      inbot=(name == "bot"); next
    }
    inbot && line ~ /^    image:[ \t]*/ {
      v=line; sub(/^    image:[ \t]*/, "", v)
      if (v ~ /^".*"$/) v=substr(v, 2, length(v) - 2)
      print v; exit
    }
  '
}

# Canonical rendering with the two things this script is authorized to change
# excluded: the bot image (replaced by the protected override pin) and the
# single ENERGYMK_LOG_LEVEL entry (the trial mutation). The repository-only and
# override-merged configurations must hash identically before and after the
# authorized mutation, so any other rendered drift changes the fingerprint.
awk_config_signature() {
  "$AWK" '
    { line=$0; sub(/\r$/, "", line) }
    line == "services:" { inserv=1; inbot=0; print line; next }
    inserv && line ~ /^[^ \t]/ { inserv=0; inbot=0 }
    inserv && line ~ /^  [A-Za-z0-9_.-]+:[ \t]*$/ {
      name=line; sub(/^  /, "", name); sub(/:[ \t]*$/, "", name)
      inbot=(name == "bot"); print line; next
    }
    inbot && line ~ /^    image:/ { print "    image: __ENERGYMK_DEBUG_IMAGE__"; next }
    # The sole authorized env mutation may also append the key, so its value
    # and presence are excluded here and checked byte-exactly by the env-file
    # helpers instead.
    inbot && line ~ /^      ENERGYMK_LOG_LEVEL[ \t]*:/ { next }
    inbot && line ~ /^      - ENERGYMK_LOG_LEVEL=/ { next }
    { print line }
  ' | "$SHA256SUM" | "$AWK" '{ print $1 }'
}

# --- Env file helpers --------------------------------------------------------
normalize_level() {
  local v=${1:-}
  v=${v#"${v%%[![:space:]]*}"}
  v=${v%"${v##*[![:space:]]}"}
  v=${v,,}
  printf '%s\n' "${v:-info}"
}

normalize_format() {
  local v=${1:-}
  v=${v#"${v%%[![:space:]]*}"}
  v=${v%"${v##*[![:space:]]}"}
  v=${v,,}
  printf '%s\n' "${v:-json}"
}

require_valid_format() {
  local value=${1:-} where=${2:-log format}
  case $value in
    json|text) return 0;;
  esac
  fail "$where is not one of json or text; the value is withheld"
}

require_valid_level() {
  local value=${1:-} where=${2:-log level}
  case $value in
    debug|info|warn|error) return 0;;
  esac
  fail "$where is not one of debug, info, warn, or error; the value is withheld"
}

env_key_count() {
  local n
  n=$("$GREP" -c -E '^[[:space:]]*ENERGYMK_LOG_LEVEL[[:space:]]*=' "$1" 2>/dev/null || true)
  printf '%s\n' "${n:-0}"
}

env_filtered_digest() {
  { "$GREP" -v -E '^[[:space:]]*ENERGYMK_LOG_LEVEL[[:space:]]*=' "$1" || true; } |
    "$SHA256SUM" | "$AWK" '{ print $1 }'
}

env_filtered_to() {
  { "$GREP" -v -E '^[[:space:]]*ENERGYMK_LOG_LEVEL[[:space:]]*=' "$1" || true; } > "$2"
}

env_meta() {
  "$STAT" -c '%a %u:%g' "$1"
}
env_saved_unchanged_exactly() {
  [ -r "$S_SAVED" ] || fail "the saved env-file copy is missing: $S_SAVED"
  "$CMP" -s -- "$ENV_FILE" "$S_SAVED" ||
    fail "the env file changed since preflight; refusing to change it"
  [ "$(env_meta "$ENV_FILE")" = "$S_PRIOR_META" ] ||
    fail "the env-file mode or owner changed since preflight; refusing to change it"
  [ "$(env_key_count "$ENV_FILE")" -eq "$S_PRIOR_KEY_COUNT" ] ||
    fail "the ENERGYMK_LOG_LEVEL key count changed since preflight; refusing to change it"
}

env_restore_safe() {
  local current=$STATE_DIR/restore.current.filtered saved=$STATE_DIR/restore.saved.filtered ok=1
  [ -r "$ENV_FILE" ] && [ -r "$S_SAVED" ] || return 1
  env_filtered_to "$ENV_FILE" "$current" || return 1
  env_filtered_to "$S_SAVED" "$saved" || return 1
  if ! "$CMP" -s -- "$current" "$saved"; then
    ok=0
  fi
  rm -f -- "$current" "$saved"
  [ "$(env_meta "$ENV_FILE" 2>/dev/null || true)" = "$S_PRIOR_META" ] || ok=0
  [ "$ok" -eq 1 ]
}

restore_env_precheck() {
  [ -r "$ENV_FILE" ] || fail "env file is missing or unreadable: $ENV_FILE"
  [ -r "$S_SAVED" ] || fail "the saved env-file copy is missing: $S_SAVED"
  env_restore_safe ||
    fail "the env file changed outside ENERGYMK_LOG_LEVEL or its mode/owner changed since preflight; refusing to restore and leaving it untouched"
}

read_running_level() {
  local raw=
  if ! raw=$("$PODMAN" exec "$BOT" printenv ENERGYMK_LOG_LEVEL 2>/dev/null); then
    raw=
  fi
  printf '%s\n' "$raw"
}

read_running_format() {
  local raw=
  if ! raw=$("$PODMAN" exec "$BOT" printenv ENERGYMK_LOG_FORMAT 2>/dev/null); then
    raw=
  fi
  printf '%s\n' "$raw"
}

read_running_log_driver() {
  "$PODMAN" inspect --format '{{.HostConfig.LogConfig.Type}}' "$BOT" 2>/dev/null || true
}

# The temporary helper is only for its existing JSON-only, non-journald mode.
# A persistent trial profile uses DEBUG/JSON plus journald and must be operated
# with the separate durable procedure; a non-JSON sink makes filtered record
# counting invalid.
require_temporary_sink() {
  local driver
  driver=$(read_running_log_driver)
  [ "$driver" != journald ] ||
    fail "the bot uses the persistent trial journald sink; use the persistent profile procedure instead of the temporary helper"
}

determine_levels() {
  local config inline raw inline_format raw_format
  config=$(compose_do -f "$COMPOSE_FILE" config) ||
    fail "could not resolve the env-file effective level through the Compose provider"
  inline=$(printf '%s\n' "$config" | awk_env_level) ||
    fail "could not extract the bot log level"
  if [ -n "$inline" ]; then
    raw=${inline#*$'\t'}
  else
    raw=$(env_file_level_from_config "$config")
  fi
  inline_format=$(printf '%s\n' "$config" | awk_env_format) ||
    fail "could not extract the bot log format"
  if [ -n "$inline_format" ]; then
    raw_format=${inline_format#*$'\t'}
  else
    raw_format=$(env_file_format_from_config "$config")
  fi
  RUNNING_LEVEL=$(normalize_level "$(read_running_level)")
  ENVFILE_LEVEL=$(normalize_level "$raw")
  RUNNING_FORMAT=$(normalize_format "$(read_running_format)")
  ENVFILE_FORMAT=$(normalize_format "$raw_format")
  require_valid_level "$RUNNING_LEVEL" "the running effective log level"
  require_valid_level "$ENVFILE_LEVEL" "the env-file effective log level"
  require_valid_format "$RUNNING_FORMAT" "the running effective log format"
  require_valid_format "$ENVFILE_FORMAT" "the env-file effective log format"
  [ "$RUNNING_FORMAT" = "$ENVFILE_FORMAT" ] ||
    fail "format drift: running effective format is '$RUNNING_FORMAT' but the env-file effective format is '$ENVFILE_FORMAT'; no mutation performed"
  [ "$RUNNING_FORMAT" = json ] ||
    fail "the temporary debug trial requires effective JSON logging (observed '$RUNNING_FORMAT'); no mutation performed"
}

# --- Container and image helpers --------------------------------------------
container_id() {
  "$PODMAN" inspect --format '{{.Id}}' "$1"
}
container_image() {
  "$PODMAN" inspect --format '{{.Image}}' "$1"
}
container_state() {
  "$PODMAN" inspect --format '{{.State.Status}}' "$1" 2>/dev/null || true
}
container_health() {
  "$PODMAN" inspect --format '{{if .State.Health}}{{.State.Health.Status}}{{end}}' "$1" 2>/dev/null || true
}
image_id_of() {
  "$PODMAN" image inspect --format '{{.Id}}' "$1"
}
pin_exists() {
  "$PODMAN" image inspect --format '{{.Id}}' "$1" >/dev/null 2>&1
}

bot_is_frozen_running() {
  local image state
  image=$(container_image "$BOT" 2>/dev/null || true)
  state=$(container_state "$BOT" 2>/dev/null || true)
  [ -n "$S_BOT_IMAGE_ID" ] && [ "$image" = "$S_BOT_IMAGE_ID" ] && [ "$state" = running ]
}

wait_bot_health() {
  local deadline=$((SECONDS + HEALTH_TIMEOUT)) health
  while :; do
    health=$(container_health "$BOT")
    [ "$health" = healthy ] && return 0
    [ "$SECONDS" -lt "$deadline" ] || return 1
    "$SLEEP" 2
  done
}

bot_readyz_body() {
  "$PODMAN" exec "$BOT" curl --fail --silent --show-error \
    --connect-timeout 3 --max-time 5 http://127.0.0.1:8080/readyz 2>/dev/null || true
}

check_bot_ready() {
  local body
  body=$(bot_readyz_body)
  [[ $body == *'"status":"ready"'* ]] || fail "bot /readyz is not ready: ${body:-<none>}"
  [[ $body == *'"migrations":"ok"'* ]] || fail "bot /readyz does not report migrations ok: ${body:-<none>}"
}

https_get() {
  local path=$1
  "$CURL" --fail --silent --show-error --connect-timeout 3 --max-time 10 \
    --cacert "$TLS_CA" "$ENDPOINT$path"
}

check_tls() {
  local health ready
  [ -n "$TLS_CA" ] || fail "no TLS CA configured; set ENERGYMK_DEBUG_TLS_CA or install the mkcert CA"
  [ -r "$TLS_CA" ] || fail "TLS CA is missing or unreadable: $TLS_CA"
  health=$(https_get /healthz) || fail "certificate-checked HTTPS /healthz failed"
  [[ $health == *'"status":"ok"'* ]] || fail "HTTPS /healthz is not ok: $health"
  ready=$(https_get /readyz) || fail "certificate-checked HTTPS /readyz failed"
  [[ $ready == *'"status":"ready"'* ]] || fail "HTTPS /readyz is not ready: $ready"
  [[ $ready == *'"migrations":"ok"'* ]] || fail "HTTPS /readyz does not report migrations ok: $ready"
}

refresh_proxy() {
  local deadline=$((SECONDS + 30)) state
  "$PODMAN" restart "$PROXY" >/dev/null 2>&1 || return 1
  while :; do
    state=$(container_state "$PROXY")
    [ "$state" = running ] && break
    [ "$SECONDS" -lt "$deadline" ] || return 1
    "$SLEEP" 2
  done
  return 0
}

verify_proxy_path() {
  local hosts health
  hosts=$("$PODMAN" exec "$PROXY" getent hosts bot 2>/dev/null) ||
    fail "the proxy cannot resolve the bot name"
  [ -n "$hosts" ] || fail "the proxy returned no address for the bot name"
  health=$("$PODMAN" exec "$PROXY" curl --fail --silent --show-error \
    --connect-timeout 3 --max-time 5 http://bot:8080/healthz 2>/dev/null) ||
    fail "proxy-to-bot /healthz failed"
  [[ $health == *'"status":"ok"'* ]] || fail "proxy-to-bot /healthz is not ok: $health"
}

logs_count() {
  local since=$1 pattern=$2 logs n
  if ! logs=$("$PODMAN" logs --since "$since" "$BOT" 2>&1); then
    return 1
  fi
  n=$("$GREP" -F -c -- "$pattern" <<<"$logs" || true)
  printf '%s\n' "${n:-0}"
}

# --- State persistence -------------------------------------------------------
save_state() {
  local tmp
  [ -d "$STATE_DIR" ] || return 1
  tmp=$STATE_DIR/state.tmp.$$
  {
    printf 'S_STAGE=%q\n' "$S_STAGE"
    printf 'S_STAMP=%q\n' "$S_STAMP"
    printf 'S_BOT_ID=%q\n' "$S_BOT_ID"
    printf 'S_PROXY_ID=%q\n' "$S_PROXY_ID"
    printf 'S_BOT_IMAGE_ID=%q\n' "$S_BOT_IMAGE_ID"
    printf 'S_PROXY_IMAGE_ID=%q\n' "$S_PROXY_IMAGE_ID"
    printf 'S_PIN=%q\n' "$S_PIN"
    printf 'S_SAVED=%q\n' "$S_SAVED"
    printf 'S_PRIOR_META=%q\n' "$S_PRIOR_META"
    printf 'S_PRIOR_KEY_COUNT=%q\n' "$S_PRIOR_KEY_COUNT"
    printf 'S_PRIOR_DIGEST=%q\n' "$S_PRIOR_DIGEST"
    printf 'S_CONFIG_SIG=%q\n' "$S_CONFIG_SIG"
    printf 'S_PRIOR_LEVEL=%q\n' "$S_PRIOR_LEVEL"
    printf 'S_HAS_KEY=%q\n' "$S_HAS_KEY"
  } > "$tmp"
  chmod 600 "$tmp"
  mv -f "$tmp" "$STATE_FILE"
}

load_state() {
  if [ -e "$STATE_DIR" ] || [ -L "$STATE_DIR_INPUT" ]; then
    check_state_dir_trust
  fi
  if [ -f "$STATE_FILE" ]; then
    check_state_file_trust
    # shellcheck disable=SC1090
    . "$STATE_FILE"
  fi
}

# --- Env-file mutation (byte-exact except the single authorized entry) --------
apply_debug_level() {
  local tmp mode owner
  [ -r "$S_SAVED" ] || fail "the saved env-file copy is missing: $S_SAVED"
  mode=${S_PRIOR_META%% *}
  owner=${S_PRIOR_META#* }
  tmp=$("$MKTEMP" "$(dirname -- "$ENV_FILE")/.env.debug-trial.XXXXXX") ||
    fail "could not create a temporary env file next to $ENV_FILE"
  ENV_TMP=$tmp
  cp -p -- "$S_SAVED" "$tmp" || fail "could not copy the saved env file"
  chmod "$mode" "$tmp" || fail "could not set the env-file mode"
  chown "$owner" "$tmp" 2>/dev/null || true
  "$PERL" -0777 -i -pe '
    my $changed=0;
    s{^([ \t]*ENERGYMK_LOG_LEVEL[ \t]*=[ \t]*)(("[^"\r\n]*")|(\x27[^\x27\r\n]*\x27)|([^\r\n]*))(\r?)$}{
      my ($p,$raw,$dq,$sq,$plain,$cr)=($1,$2,$3,$4,$5,$6);
      my $q = defined $dq ? "\"" : defined $sq ? chr(39) : "";
      $changed=1;
      $p.$q."debug".$q.$cr
    }me;
    if (!$changed) {
      my $nl = /\r\n/ ? "\r\n" : "\n";
      $_ .= $nl unless /\n\z/;
      $_ .= "ENERGYMK_LOG_LEVEL=debug$nl";
    }
  ' "$tmp" || fail "could not change the ENERGYMK_LOG_LEVEL entry"
  mv -f -- "$tmp" "$ENV_FILE" || fail "could not replace the env file atomically"
  ENV_TMP=
  ENV_MUTATED=1
}

verify_enabled_env() {
  local digest
  digest=$(env_filtered_digest "$ENV_FILE")
  [ "$digest" = "$S_PRIOR_DIGEST" ] ||
    fail "the env file changed outside ENERGYMK_LOG_LEVEL"
  [ "$(env_key_count "$ENV_FILE")" -eq 1 ] ||
    fail "the env file does not contain exactly one ENERGYMK_LOG_LEVEL entry"
  [ "$(env_meta "$ENV_FILE")" = "$S_PRIOR_META" ] ||
    fail "the env-file mode or owner changed"
  env_filtered_to "$ENV_FILE" "$STATE_DIR/current.filtered"
  env_filtered_to "$S_SAVED" "$STATE_DIR/saved.filtered"
  "$CMP" -s "$STATE_DIR/current.filtered" "$STATE_DIR/saved.filtered" ||
    fail "env-file bytes outside ENERGYMK_LOG_LEVEL differ from the saved copy"
  rm -f -- "$STATE_DIR/current.filtered" "$STATE_DIR/saved.filtered"
}

restore_env_bytes() {
  local tmp mode owner digest
  [ -r "$S_SAVED" ] || return 1
  mode=${S_PRIOR_META%% *}
  owner=${S_PRIOR_META#* }
  tmp=$("$MKTEMP" "$(dirname -- "$ENV_FILE")/.env.debug-trial.XXXXXX") || return 1
  cp -p -- "$S_SAVED" "$tmp" || { rm -f -- "$tmp"; return 1; }
  chmod "$mode" "$tmp" || { rm -f -- "$tmp"; return 1; }
  chown "$owner" "$tmp" 2>/dev/null || true
  mv -f -- "$tmp" "$ENV_FILE" || { rm -f -- "$tmp"; return 1; }
  "$CMP" -s -- "$ENV_FILE" "$S_SAVED" || return 1
  digest=$(env_filtered_digest "$ENV_FILE")
  [ "$digest" = "$S_PRIOR_DIGEST" ] || return 1
  [ "$(env_meta "$ENV_FILE")" = "$S_PRIOR_META" ] || return 1
  [ "$(env_key_count "$ENV_FILE")" = "$S_PRIOR_KEY_COUNT" ] || return 1
  return 0
}

# --- Pin, override, and recreation -------------------------------------------
check_pin() {
  local config merged image_id
  config=$(compose_do -f "$COMPOSE_FILE" -f "$OVERRIDE" config) ||
    fail "could not resolve the merged Compose bot image"
  merged=$(printf '%s\n' "$config" | awk_bot_image)
  [ "$merged" = "$S_PIN" ] ||
    fail "the merged Compose bot image is not the pinned reference (observed '$merged')"
  image_id=$(image_id_of "$S_PIN") ||
    fail "the pinned image reference no longer resolves: $S_PIN"
  [ "$image_id" = "$S_BOT_IMAGE_ID" ] ||
    fail "the pinned reference no longer resolves to the frozen bot image"
}

# Re-resolve the complete effective Compose configuration through the same
# provider and working directory as `up`, then compare the canonical
# fingerprint recorded at preflight. The protected override may change only the
# bot image, so the repository and merged renderings must stay identical after
# the image placeholder substitution. Any rendered drift stops before mutation.
verify_compose_fingerprint() {
  local base merged base_sig merged_sig
  base=$(compose_do -f "$COMPOSE_FILE" config) ||
    fail "could not resolve the repository Compose configuration"
  merged=$(compose_do -f "$COMPOSE_FILE" -f "$OVERRIDE" config) ||
    fail "could not resolve the merged Compose configuration"
  base_sig=$(printf '%s\n' "$base" | awk_config_signature) ||
    fail "could not fingerprint the repository Compose configuration"
  merged_sig=$(printf '%s\n' "$merged" | awk_config_signature) ||
    fail "could not fingerprint the merged Compose configuration"
  [ "$base_sig" = "$merged_sig" ] ||
    fail "the protected override changes settings other than the bot image"
  [ -n "$S_CONFIG_SIG" ] || fail "no preflight Compose fingerprint is recorded in the private state"
  [ "$base_sig" = "$S_CONFIG_SIG" ] ||
    fail "the resolved Compose configuration changed since preflight; refusing to continue (re-run preflight)"
}

write_override() {
  (
    umask 077
    printf 'services:\n  bot:\n    image: %s\n' "$S_PIN" > "$OVERRIDE"
  ) || fail "could not write the protected Compose override"
  chmod 600 "$OVERRIDE" || fail "could not protect the Compose override"
  OVERRIDE_CREATED=1
}

recreate_bot() {
  local before after rc=0
  before=$(container_id "$BOT" 2>/dev/null || true)
  [ -n "$before" ] ||
    warn "no existing bot container was found; the pinned image will create a replacement"
  (compose_do -f "$COMPOSE_FILE" -f "$OVERRIDE" \
    up -d --no-deps --no-build --pull=never --force-recreate bot) || rc=$?
  if [ "$rc" -ne 0 ]; then
    after=$(container_id "$BOT" 2>/dev/null || true)
    if [ -z "$after" ] || [ "$after" != "$before" ]; then
      # The original container is gone, whether or not a replacement exists.
      # Keep the private state so recovery is explicit and never auto-rolls
      # back a bot that may already have been recreated.
      BOT_RECREATED=1
    fi
    fail "bot recreation failed (exit $rc)"
  fi
  after=$(container_id "$BOT") ||
    fail "could not inspect the recreated bot container"
  [ -z "$before" ] || [ "$after" != "$before" ] ||
    fail "bot recreation did not replace the container (the original container is still running)"
  BOT_RECREATED=1
}
# The frozen image must be a new container after a successful recreation; a
# failed up whose original container still runs is not a recreation.
verify_recreated_bot() {
  local image
  wait_bot_health || fail "the bot did not become healthy within ${HEALTH_TIMEOUT}s"
  image=$(container_image "$BOT") || fail "could not inspect the recreated bot image"
  [ "$image" = "$S_BOT_IMAGE_ID" ] ||
    fail "the recreated bot image is not the frozen image (observed '$image')"
  check_bot_ready
}

# --- Stages ------------------------------------------------------------------
preflight() {
  PHASE=preflight
  local config base_config merged_config base_sig merged_sig help count latest_id

  require_tools
  check_no_pending_trial_state
  require_temporary_sink
  [ -f "$ENV_FILE" ] && [ -r "$ENV_FILE" ] ||
    fail "env file is missing or unreadable: $ENV_FILE"
  [ -n "$TLS_CA" ] && [ -r "$TLS_CA" ] ||
    fail "no readable TLS CA; set ENERGYMK_DEBUG_TLS_CA or install the mkcert CA"

  case "$STATE_DIR" in
    "$ROOT_DIR"|"$ROOT_DIR"/*|"$DEPLOY_DIR"|"$DEPLOY_DIR"/*|/home/default/openspec/*|/opt/deploy/energy-mk/data|/opt/deploy/energy-mk/data/*)
      fail "the state directory must be outside the repository, the OpenSpec store, and deployment data: $STATE_DIR"
      ;;
  esac

  determine_levels
  [ "$RUNNING_LEVEL" = "$ENVFILE_LEVEL" ] ||
    fail "level drift: running effective level is '$RUNNING_LEVEL' but the env-file effective level is '$ENVFILE_LEVEL'; no mutation performed"
  [ "$ENVFILE_LEVEL" != debug ] ||
    fail "the effective level is already debug; no trial mutation is needed"

  count=$(env_key_count "$ENV_FILE")
  [ "$count" -le 1 ] ||
    fail "duplicate ENERGYMK_LOG_LEVEL entries ($count); fix the env file before a trial"

  [ ! -e "$OVERRIDE" ] || fail "unexpected Compose override already exists: $OVERRIDE"

  step "preflight: container identities"
  [ "$(container_state "$BOT")" = running ] || fail "the bot container is not running"
  [ "$(container_state "$PROXY")" = running ] || fail "the proxy container is not running"
  S_BOT_ID=$(container_id "$BOT") || fail "could not inspect the bot container"
  S_PROXY_ID=$(container_id "$PROXY") || fail "could not inspect the proxy container"
  S_BOT_IMAGE_ID=$(container_image "$BOT") || fail "could not record the bot image ID"
  S_PROXY_IMAGE_ID=$(container_image "$PROXY") || fail "could not record the proxy image ID"
  [ -n "$S_BOT_IMAGE_ID" ] || fail "the running bot image ID is empty"
  S_STAMP=$("$DATE" -u +%Y%m%dT%H%M%SZ)-$$-${RANDOM}${RANDOM}
  S_PIN="${BOT_IMAGE_REF%:*}:rollback-$S_STAMP"
  latest_id=$(image_id_of "$BOT_IMAGE_REF" 2>/dev/null || true)
  if [ "$latest_id" != "$S_BOT_IMAGE_ID" ]; then
    log "note: $BOT_IMAGE_REF has drifted from the running image; the trial uses the pinned reference"
  fi

  step "preflight: freeze the running image and private state"
  if pin_exists "$S_PIN"; then
    fail "the pin reference already exists: $S_PIN"
  fi
  "$PODMAN" tag "$S_BOT_IMAGE_ID" "$S_PIN" || fail "could not tag the frozen bot image"
  PIN_CREATED=1
  [ "$(image_id_of "$S_PIN")" = "$S_BOT_IMAGE_ID" ] ||
    fail "the pinned reference does not resolve to the frozen image"

  mkdir -p -- "$(dirname -- "$STATE_DIR")" ||
    fail "could not create the private state parent directory"
  mkdir -m 700 -- "$STATE_DIR" ||
    fail "could not create the private state directory (it may already exist)"
  STATE_CREATED=1
  check_state_dir_trust
  S_SAVED=$STATE_DIR/env.saved
  cp -p -- "$ENV_FILE" "$S_SAVED" || fail "could not save the exact env-file bytes"
  chmod 600 "$S_SAVED" || fail "could not protect the saved env-file copy"
  S_PRIOR_META=$(env_meta "$ENV_FILE") || fail "could not record env-file mode and owner"
  S_PRIOR_KEY_COUNT=$count
  S_HAS_KEY=0
  [ "$count" -eq 1 ] && S_HAS_KEY=1
  S_PRIOR_DIGEST=$(env_filtered_digest "$ENV_FILE") ||
    fail "could not fingerprint the env file"
  S_PRIOR_LEVEL=$RUNNING_LEVEL

  write_override

  step "preflight: non-starting Compose and image checks"
  merged_config=$(compose_do -f "$COMPOSE_FILE" -f "$OVERRIDE" config) ||
    fail "could not resolve the merged Compose configuration"
  base_config=$(compose_do -f "$COMPOSE_FILE" config) ||
    fail "could not resolve the repository Compose configuration"
  check_pin
  base_sig=$(printf '%s\n' "$base_config" | awk_config_signature) ||
    fail "could not fingerprint the repository configuration"
  merged_sig=$(printf '%s\n' "$merged_config" | awk_config_signature) ||
    fail "could not fingerprint the merged configuration"
  [ "$base_sig" = "$merged_sig" ] ||
    fail "the protected override changes settings other than the bot image"
  S_CONFIG_SIG=$base_sig
  help=$(compose_do -f "$COMPOSE_FILE" -f "$OVERRIDE" up --help) ||
    fail "could not read Compose up options"
  "$GREP" -q -F -- '--no-build' <<<"$help" || fail "Compose up does not support --no-build"
  "$GREP" -q -F -- '--pull' <<<"$help" || fail "Compose up does not support --pull"
  "$GREP" -q -F -- 'never' <<<"$help" || fail "Compose up does not support --pull=never"

  step "preflight: health, readiness, and TLS"
  wait_bot_health || fail "the running bot is not healthy"
  check_bot_ready
  check_tls

  S_STAGE=ready
  save_state
  log "preflight complete; frozen image $S_BOT_IMAGE_ID as $S_PIN"
  log "state directory: $STATE_DIR"
}

enable() {
  PHASE=enable
  load_state
  [ "$S_STAGE" = ready ] || fail "enable requires stage 'ready' (current: '${S_STAGE:-none}')"
  require_tools
  require_temporary_sink
  [ -r "$S_SAVED" ] || fail "the saved env-file copy is missing: $S_SAVED"

  step "enable: recheck drift and the frozen image"
  determine_levels
  [ "$RUNNING_LEVEL" = "$ENVFILE_LEVEL" ] ||
    fail "level drift: running '$RUNNING_LEVEL' vs env-file '$ENVFILE_LEVEL'"
  [ "$ENVFILE_LEVEL" != debug ] || fail "the effective level is already debug"
  check_pin
  verify_compose_fingerprint
  env_saved_unchanged_exactly

  step "enable: change only ENERGYMK_LOG_LEVEL"
  apply_debug_level
  verify_enabled_env
  log "env file updated; all other bytes, mode, and owner verified unchanged"

  # Immediately before starting: the merged image is the pin and resolves to the
  # frozen ID, and the complete resolved configuration is unchanged. Never
  # build, pull, retag, or use the mutable reference.
  check_pin
  verify_compose_fingerprint
  step "enable: force-recreate only the bot from the pinned image"
  recreate_bot
  S_STAGE=enabled
  save_state
  verify_recreated_bot
  local raw level
  raw=$(read_running_level)
  level=$(normalize_level "$raw")
  require_valid_level "$level" "the recreated bot's effective log level"
  [ "$level" = debug ] ||
    fail "the recreated bot's effective level is not debug"
  log "debug enabled; bot runs the frozen image $S_BOT_IMAGE_ID"
}

verify() {
  PHASE=verify
  load_state
  [ "$S_STAGE" = enabled ] || fail "verify requires stage 'enabled' (current: '${S_STAGE:-none}')"
  require_tools

  step "verify: wait one configured poll interval"
  "$SLEEP" "$POLL_WAIT"
  local total msg n diag_total=0
  total=$(logs_count 10m '"level":"DEBUG"') ||
    fail "could not read bot logs to count DEBUG records"
  log "debug records: $total"
  for msg in "${DIAG_MESSAGES[@]}"; do
    n=$(logs_count 10m "\"msg\":\"$msg\"") ||
      fail "could not read bot logs for the diagnostic message counts"
    log "  $msg: $n"
    diag_total=$((diag_total + n))
  done
  [ "$total" -ne 0 ] ||
    fail "no DEBUG records observed in the last 10 minutes after one poll interval; the trial did not verify debug output"
  [ "$diag_total" -gt 0 ] ||
    fail "no diagnostic DEBUG records observed in the last 10 minutes after one poll interval; the trial did not verify diagnostic evidence"

  step "verify: refresh the proxy and check proxy-to-bot plus TLS"
  refresh_proxy || fail "the proxy failed to restart"
  verify_proxy_path
  check_tls

  S_STAGE=verified
  save_state
  log "verification complete"
}

restore() {
  load_state
  if [ -z "$S_STAGE" ]; then
    log "no debug trial state at $STATE_DIR; nothing to restore"
    return 0
  fi

  if [ "$S_STAGE" = ready ]; then
    step "restore: no trial mutation occurred"
    rm -f -- "$OVERRIDE"
    OVERRIDE_CREATED=0
    rm -rf -- "$STATE_DIR"
    STATE_CREATED=0
    log "no env change was applied; removed the override and private state"
    return 0
  fi

  [ "$S_STAGE" = enabled ] || [ "$S_STAGE" = verified ] ||
    fail "restore requires stage 'enabled' or 'verified' (current: '$S_STAGE')"
  PHASE=restore
  require_tools
  local raw level restored_at n

  step "restore: verify the frozen Compose contract"
  check_pin
  verify_compose_fingerprint

  step "restore: restore the exact saved env-file bytes"
  restore_env_precheck
  restore_env_bytes || fail "could not restore the saved env-file bytes exactly"
  log "env file restored byte-for-byte; filtered digest, mode, owner, and key count verified"

  check_pin
  verify_compose_fingerprint
  step "restore: force-recreate only the bot from the pinned image"
  restored_at=$("$DATE" -u +%Y-%m-%dT%H:%M:%SZ)
  recreate_bot
  verify_recreated_bot

  raw=$(read_running_level)
  level=$(normalize_level "$raw")
  require_valid_level "$level" "the restored bot's effective log level"
  [ "$level" = "$S_PRIOR_LEVEL" ] ||
    fail "restored normalized effective level does not match the prior level"

  step "restore: confirm diagnostic records stop"
  "$SLEEP" "$POLL_WAIT"
  n=$(logs_count "$restored_at" '"level":"DEBUG"') ||
    fail "could not read bot logs to confirm diagnostic records stopped"
  [ "$n" -eq 0 ] ||
    fail "new DEBUG records appeared after the restore recreation ($n)"

  step "restore: refresh the proxy and verify TLS"
  refresh_proxy || fail "the proxy failed to restart"
  verify_proxy_path
  check_tls

  S_STAGE=restored
  save_state
  rm -f -- "$OVERRIDE"
  OVERRIDE_CREATED=0
  rm -rf -- "$STATE_DIR"
  STATE_CREATED=0
  log "restore complete; the original level is active on the frozen image"
}

verify_existing_debug() {
  PHASE=already-debug
  local total msg n diag_total=0
  [ "$(container_state "$BOT")" = running ] || fail "the bot container is not running"
  wait_bot_health || fail "the bot is not healthy"
  check_bot_ready
  total=$(logs_count 10m '"level":"DEBUG"') ||
    fail "could not read bot logs to count existing DEBUG records"
  log "existing debug records: $total"
  for msg in "${DIAG_MESSAGES[@]}"; do
    n=$(logs_count 10m "\"msg\":\"$msg\"") ||
      fail "could not read bot logs for the diagnostic message counts"
    log "  $msg: $n"
    diag_total=$((diag_total + n))
  done
  [ "$diag_total" -gt 0 ] ||
    fail "no diagnostic DEBUG records observed in the last 10 minutes; existing debug output did not include the expected diagnostic messages"
  check_tls
  log "already debug; no trial mutation"
}

status() {
  load_state
  if [ -f "$STATE_FILE" ]; then
    printf 'stage:      %s\n' "${S_STAGE:-unknown}"
    printf 'state dir:   %s\n' "$STATE_DIR"
    printf 'env file:    %s\n' "$ENV_FILE"
    printf 'override:    %s\n' "$OVERRIDE"
    printf 'pin:         %s\n' "${S_PIN:-<none>}"
    printf 'stamp:       %s\n' "${S_STAMP:-<none>}"
  else
    printf 'stage:      none\n'
    printf 'state dir:   %s\n' "$STATE_DIR"
    printf 'env file:    %s\n' "$ENV_FILE"
    printf 'override:    %s\n' "$OVERRIDE"
    printf 'pin:         <none>\n'
  fi
}

confirm_word() {
  local want=$1 prompt=$2 answer
  printf '%s' "$prompt" >&2
  IFS= read -r answer || return 1
  [ "$answer" = "$want" ]
}

abort_confirmation() {
  trap - ERR
  rm -f -- "$OVERRIDE"
  OVERRIDE_CREATED=0
  if [ "$PIN_CREATED" = 1 ]; then
    "$PODMAN" rmi "$S_PIN" >/dev/null 2>&1 || true
  fi
  rm -rf -- "$STATE_DIR"
  STATE_CREATED=0
  printf 'Aborted before any service mutation.\n' >&2
  exit 1
}

action_run() {
  if [ ! -t 0 ] && { [ "$ASSUME_ENABLE" = 0 ] || [ "$ASSUME_RESTORE" = 0 ]; }; then
    fail "run requires a TTY unless both --yes-enable and --yes-restore are given"
  fi

  require_tools
  check_no_pending_trial_state
  require_temporary_sink
  LEVEL_ONLY=1
  determine_levels
  [ "$RUNNING_LEVEL" = "$ENVFILE_LEVEL" ] ||
    fail "level drift: running effective level is '$RUNNING_LEVEL' but the env-file effective level is '$ENVFILE_LEVEL'; no mutation performed"
  if [ "$RUNNING_LEVEL" = debug ]; then
    LEVEL_ONLY=0
    verify_existing_debug
    exit 0
  fi
  LEVEL_ONLY=0

  preflight

  PHASE=confirm-enable
  if [ "$ASSUME_ENABLE" = 0 ]; then
    if ! confirm_word ENABLE 'Type ENABLE to apply debug and recreate the bot: '; then
      abort_confirmation
    fi
  fi

  enable
  verify

  PHASE=confirm-restore
  if [ "$ASSUME_RESTORE" = 0 ]; then
    if ! confirm_word RESTORE 'Type RESTORE to restore the original level and recreate the bot: '; then
      printf '\nRESTORE declined: debug remains enabled.\n' >&2
      printf 'State: %s\n' "$STATE_DIR" >&2
      printf 'Resume with: %s restore\n' "$SCRIPT_PATH" >&2
      exit 0
    fi
  fi

  restore
}

while (($#)); do
  case $1 in
    run|preflight|enable|verify|restore|status) ACTION=$1;;
    --yes-enable) ASSUME_ENABLE=1;;
    --yes-restore) ASSUME_RESTORE=1;;
    -h|--help) usage; exit 0;;
    *)
      printf 'ERROR: unknown argument: %s\n' "$1" >&2
      usage >&2
      exit 2;;
  esac
  shift
done

case $ACTION in
  run) action_run;;
  preflight) require_tools; preflight;;
  enable) enable;;
  verify) verify;;
  restore) restore;;
  status) status;;
esac
