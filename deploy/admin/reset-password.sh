#!/usr/bin/env bash
# Offline administrator password reset for the local Podman deployment.
#
# This is an operator entry point around `adminctl password`. It stops the proxy
# and bot, verifies exclusive stopped state, creates and verifies a new protected
# backup, runs the reset in a one-off container from the running bot image, and
# then restarts the bot and proxy.
#
# It never uses `podman exec` on the bot, rebuilds images, copies deployment
# secrets, or restores a backup. All external commands are invoked by name, so a
# test can prepend a mock command directory to PATH; see README.md.

set -Eeuo pipefail
umask 077
export LC_ALL=C

SCRIPT_PATH=$(readlink -f -- "${BASH_SOURCE[0]}") || {
  printf 'ERROR: cannot resolve script path\n' >&2
  exit 1
}
DEPLOY_DIR=$(cd -- "$(dirname -- "$SCRIPT_PATH")/.." && pwd -P) || {
  printf 'ERROR: cannot resolve deploy directory\n' >&2
  exit 1
}

# Nonsecret path and command configuration. Defaults describe the documented
# deployment; all values may be overridden for fixtures and tests.
ENV_FILE=${ENERGYMK_ADMIN_ENV_FILE:-/opt/deploy/energy-mk/.env}
DATA_DIR=${ENERGYMK_ADMIN_DATA_DIR:-/opt/deploy/energy-mk/data}
BACKUP_ROOT=${ENERGYMK_ADMIN_BACKUP_ROOT:-/opt/deploy/energy-mk-backups}
DB_NAME=${ENERGYMK_ADMIN_DB_NAME:-energy.db}
COMPOSE_PROJECT=${COMPOSE_PROJECT_NAME:-$(basename -- "$DEPLOY_DIR")}
EXPECTED_IMAGE_REF=${ENERGYMK_ADMIN_BOT_IMAGE_REF:-}
READY_TIMEOUT=${ENERGYMK_ADMIN_READY_TIMEOUT:-90}
HTTPS_TIMEOUT=${ENERGYMK_ADMIN_HTTPS_TIMEOUT:-45}
TLS_CA=${ENERGYMK_ADMIN_TLS_CA:-}

PODMAN=${PODMAN:-podman}
COMPOSE=${COMPOSE:-"$PODMAN compose"}
SQLITE3=${SQLITE3:-sqlite3}
CURL=${CURL:-curl}
LSOF=${LSOF:-lsof}
TAR=${TAR:-tar}
FLOCK=${FLOCK:-flock}
SYSTEMCTL=${SYSTEMCTL:-systemctl}
DATE=${DATE:-date}
MKTEMP=${MKTEMP:-mktemp}
SHA256SUM=${SHA256SUM:-sha256sum}

PHASE=preflight
DOWNTIME_STARTED=0
RESET_DONE=0
BACKUP_DIR=
VERIFY_DIR=
BOT_ID=
BOT_NAME=
BOT_IMAGE=
BOT_STATE=unknown
PROXY_ID=
PROXY_NAME=
PROXY_IMAGE=
PROXY_STATE=unknown
TLS_STATUS=unknown
TLS_DETAIL=
# Resolved Compose bot contract. These values are derived from `compose config`
# in memory; the raw configuration is never printed because it contains the
# appended environment file.
COMPOSE_IMAGE_REF=
COMPOSE_IMAGE_ID=
COMPOSE_ENV_FILE=
COMPOSE_MOUNT_SOURCE=
COMPOSE_MOUNT_TARGET=
COMPOSE_DB_PATH=
CONTRACT_FINGERPRINT=
PINNED_CONTRACT=
ROOTLESS=unknown
IMAGE_MIGRATIONS=()
IMAGE_EXTRACT_DIR=
IMAGE_EXTRACT_CONTAINER=
# 1 only in the legacy fd-9 lock mode. Runtime children then get fd 9 closed so
# a long-lived conmon/rootlessport cannot keep the reset lock after exit.
LOCK_FD_OPEN=0

log() { printf '%s\n' "$*"; }
warn() { printf 'WARN: %s\n' "$*" >&2; }

# COMPOSE is either a single executable (a test mock) or a command plus arguments
# such as the default "podman compose". Word splitting is intentional here.
compose() {
  local -a cmd
  read -r -a cmd <<<"$COMPOSE"
  ((${#cmd[@]} > 0)) || fail "COMPOSE is empty"
  "${cmd[@]}" "$@"
}

# The deployment data directory may be owned by the container's mapped UID
# rather than the invoking host user. Run file reads and the open-file check in
# the same user namespace the rootless containers use; as root, run directly.
ns_run() {
  if ((EUID == 0)); then
    "$@"
  else
    "$PODMAN" unshare "$@"
  fi
}

# Runtime children (conmon, rootlessport) inherit every descriptor the Podman
# client holds. In the legacy fd-9 lock mode, close the lock descriptor for any
# command that can spawn a long-lived runtime process so the lock is released
# when this script exits. The preferred flock --close wrapper never exposes the
# lock descriptor to this process at all.
run_runtime() {
  if ((LOCK_FD_OPEN)); then
    "$@" 9>&-
  else
    "$@"
  fi
}

# Deterministic ownership evidence for the flock --close wrapper. The parent
# must reference the lock file through one of its own descriptors, and
# /proc/locks must contain the parent's FLOCK record for the same device and
# inode. The environment marker alone, a parent whose name is flock, or a
# contended lock are not evidence: an unrelated flock parent holding a
# different file while another process owns this lock must not bypass
# exclusion. Unreadable or inconsistent evidence returns failure, so the
# caller acquires the lock normally and fails closed when it is held.
lock_owned_by_parent() {
  local lock=$1 parent=$PPID dev ino major minor fd ref referenced=0
  local id type mode rw pid devino rest pmaj pmin pino
  [[ $parent =~ ^[0-9]+$ ]] || return 1
  [[ -r /proc/$parent/status && -r /proc/locks ]] || return 1
  dev=$(stat -L -c '%d' -- "$lock" 2>/dev/null) || return 1
  ino=$(stat -L -c '%i' -- "$lock" 2>/dev/null) || return 1
  [[ $dev =~ ^[0-9]+$ && $ino =~ ^[0-9]+$ ]] || return 1

  for fd in /proc/"$parent"/fd/*; do
    [[ -e $fd ]] || continue
    ref=$(stat -L -c '%d %i' -- "$fd" 2>/dev/null) || continue
    if [[ $ref == "$dev $ino" ]]; then
      referenced=1
      break
    fi
  done
  ((referenced)) || return 1

  # /proc/locks prints major:minor in hexadecimal and the inode in decimal.
  major=$((((dev >> 8) & 0xfff)))
  minor=$(((dev & 0xff) | ((dev >> 12) & 0xfff00)))
  while read -r id type mode rw pid devino rest; do
    [[ $type == FLOCK && $pid == "$parent" ]] || continue
    pmaj=${devino%%:*}
    rest=${devino#*:}
    pmin=${rest%%:*}
    pino=${rest#*:}
    [[ $pmaj =~ ^[0-9a-fA-F]+$ && $pmin =~ ^[0-9a-fA-F]+$ && $pino =~ ^[0-9]+$ ]] || continue
    if ((16#$pmaj == major && 16#$pmin == minor && 10#$pino == ino)); then
      return 0
    fi
  done </proc/locks
  return 1
}

# Hold one exclusive lock for the whole run. With util-linux `flock --close`,
# re-execute this script as the child of a lock-holder process: the lock
# descriptor is closed before exec, so no command this script starts can
# inherit it. Older/busybox flock falls back to fd 9 and run_runtime closes it
# around runtime-spawning commands. The lock file is never deleted or replaced:
# a new inode would let another reset run concurrently with the stale holder.
acquire_reset_lock() {
  local lock="$BACKUP_ROOT/.reset-password.lock" help=
  if ! command -v "$FLOCK" >/dev/null 2>&1; then
    warn "$FLOCK not found; concurrent reset runs are not prevented"
    return 0
  fi

  help=$("$FLOCK" --help 2>&1) || true
  if [[ $help == *--close* ]]; then
    # Only skip acquisition when deterministic procfs evidence shows the parent
    # really holds this lock file. A forged or stale marker, an unrelated flock
    # parent, and a merely contended lock are not sufficient, so exclusion
    # cannot be bypassed; the normal acquisition below then fails closed when
    # another run owns the lock.
    if [[ ${ENERGYMK_ADMIN_RESET_LOCK_HELD:-} == 1 ]]; then
      if lock_owned_by_parent "$lock"; then
        return 0
      fi
      warn "reset-lock marker was not backed by a verified lock-holding parent; acquiring the lock normally"
    fi
    if ! "$FLOCK" -n "$lock" true >/dev/null 2>&1; then
      fail "another reset-password.sh run appears to be active"
    fi
    export ENERGYMK_ADMIN_RESET_LOCK_HELD=1
    exec "$FLOCK" --close -n "$lock" "${BASH:?this script must run under bash}" \
      "$SCRIPT_PATH" "${LOCK_EXEC_ARGS[@]}"
  fi

  LOCK_FD_OPEN=1
  exec 9>>"$lock" || fail "could not open the reset lock file"
  "$FLOCK" -n 9 || fail "another reset-password.sh run appears to be active"
}

recovery_hint() {
  if ((DOWNTIME_STARTED == 0)); then
    printf 'No services were stopped and no password change was attempted.\n' >&2
    return 0
  fi

  printf '\nRecovery: services are not restarted automatically.\n' >&2
  printf '  backup directory: %s\n' "${BACKUP_DIR:-<none created>}" >&2
  printf '  bot container:    %s\n' "${BOT_NAME:-<unresolved>}" >&2
  printf '  proxy container:  %s\n' "${PROXY_NAME:-<unresolved>}" >&2
  if ((RESET_DONE)); then
    printf '  The password reset already reported success; do not repeat it to fix a later failure.\n' >&2
    printf '  Re-running this script would change the password again; only do that to set a new password.\n' >&2
  else
    printf '  No password change is assumed. If the reset command was interrupted, verify the account state before retrying.\n' >&2
  fi
  if [[ -n $BOT_NAME && -n $PROXY_NAME ]]; then
    printf '\nAfter diagnosing, restore service manually in this order:\n' >&2
    printf '  %q start %q\n' "$PODMAN" "$BOT_NAME" >&2
    printf '  %q exec %q curl --fail --silent --show-error http://127.0.0.1:8080/readyz\n' "$PODMAN" "$BOT_NAME" >&2
    printf '  %q restart %q\n' "$PODMAN" "$PROXY_NAME" >&2
  fi
  printf 'Do not restore the backup automatically; that would discard writes made after it.\n' >&2
}

fail() {
  local msg=$*
  trap - ERR
  printf 'ERROR: %s\n' "$msg" >&2
  recovery_hint >&2
  exit 1
}

on_err() {
  local rc=$1 line=$2
  trap - ERR
  printf '\nERROR: command failed during "%s" (line %s, exit %s).\n' "$PHASE" "$line" "$rc" >&2
  recovery_hint >&2
  exit "$rc"
}

on_signal() {
  trap - INT TERM HUP
  printf '\nInterrupted during "%s".\n' "$PHASE" >&2
  recovery_hint >&2
  exit 130
}

cleanup() {
  trap - EXIT
  if [[ -n $IMAGE_EXTRACT_CONTAINER ]]; then
    if ! "$PODMAN" rm -f -v "$IMAGE_EXTRACT_CONTAINER" >/dev/null 2>&1; then
      printf 'WARN: could not remove disposable image-extraction container: %s\n' "$IMAGE_EXTRACT_CONTAINER" >&2
    fi
  fi
  if [[ -n $IMAGE_EXTRACT_DIR && -d $IMAGE_EXTRACT_DIR ]]; then
    if ! rm -rf -- "$IMAGE_EXTRACT_DIR"; then
      printf 'WARN: could not remove disposable image-extraction directory: %s\n' "$IMAGE_EXTRACT_DIR" >&2
    fi
  fi
  if [[ -n $VERIFY_DIR && -d $VERIFY_DIR ]]; then
    if ! rm -rf -- "$VERIFY_DIR"; then
      printf 'WARN: could not remove disposable verification copy: %s\n' "$VERIFY_DIR" >&2
    fi
  fi
}

trap 'on_err $? $LINENO' ERR
trap cleanup EXIT
trap on_signal INT TERM HUP

usage() {
  cat <<'EOF'
Usage: reset-password.sh [options] <username>

Reset an existing administrator's password offline in the local Podman
deployment. The command stops the proxy and bot, verifies exclusive stopped
state, creates and verifies a timestamped backup, runs `adminctl password` in a
one-off container from the running bot image, then restarts the bot and proxy.

The new password is read from an interactive no-echo prompt. Run this from a
private terminal; do not pipe or capture the output.

Options:
  -y, --yes   skip the single downtime confirmation
  -h, --help  show this help

Environment overrides (nonsecret paths and test seams):
  ENERGYMK_ADMIN_ENV_FILE       deployment env file (default /opt/deploy/energy-mk/.env)
  ENERGYMK_ADMIN_DATA_DIR       database directory (default /opt/deploy/energy-mk/data)
  ENERGYMK_ADMIN_BACKUP_ROOT    backup parent (default /opt/deploy/energy-mk-backups)
  ENERGYMK_ADMIN_DB_NAME        database filename (default energy.db)
  ENERGYMK_ADMIN_BOT_IMAGE_REF  optional expected compose bot image reference (empty: use compose)
  ENERGYMK_ADMIN_READY_TIMEOUT  bot readiness timeout seconds (default 90)
  ENERGYMK_ADMIN_HTTPS_TIMEOUT  bounded post-restart HTTPS wait in seconds (default 45)
  ENERGYMK_ADMIN_TLS_CA         CA file for the post-restart HTTPS health check
  COMPOSE_PROJECT_NAME          Compose project name if not the deploy directory
  PODMAN, COMPOSE, SQLITE3, CURL, LSOF, TAR, FLOCK, SYSTEMCTL, DATE, MKTEMP,
  SHA256SUM                     command overrides for fixtures/mocks
EOF
}

assume_yes=0
while (($#)); do
  case $1 in
    -y | --yes)
      assume_yes=1
      shift
      ;;
    -h | --help)
      usage
      exit 0
      ;;
    --)
      shift
      break
      ;;
    -*)
      usage >&2
      printf 'ERROR: unknown option: %s\n' "$1" >&2
      exit 2
      ;;
    *) break ;;
  esac
done

if (($# != 1)); then
  usage >&2
  exit 2
fi
username=$1
shift
if (($# != 0)); then
  usage >&2
  printf 'ERROR: unexpected extra arguments\n' >&2
  exit 2
fi

require_command() {
  command -v "$1" >/dev/null 2>&1 || fail "required command not found: $1"
}

container_name() {
  local _name
  _name=$("$PODMAN" inspect --format '{{.Name}}' "$1") || fail "podman inspect failed for container $1"
  printf -v "$2" '%s' "${_name#/}"
}

container_image() {
  local _image
  _image=$("$PODMAN" inspect --format '{{.Image}}' "$1") || fail "podman inspect failed for container $1"
  printf -v "$2" '%s' "$_image"
}

container_is_running() {
  local state
  state=$("$PODMAN" inspect --format '{{.State.Running}}' "$1") || fail "podman inspect failed for container $1"
  [[ $state == true ]]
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
  local input=$1 resolved
  resolved=$(readlink -f -- "$input") || return 1
  [[ -n $resolved ]] || return 1
  printf '%s\n' "$resolved"
}

path_covers() {
  local child=$1 ancestor=$2
  [[ $ancestor == / ]] && return 0
  [[ $child == "$ancestor" || $child == "$ancestor"/* ]]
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

env_value() {
  local key=$1 data=$2 line value= found=0
  while IFS= read -r line; do
    if [[ $line == "$key="* ]]; then
      value=${line#*=}
      found=1
    fi
  done <<<"$data"
  ((found)) || return 1
  printf '%s\n' "$value"
}

image_env_value() {
  local id=$1 key=$2 envs
  envs=$("$PODMAN" image inspect --format '{{range .Config.Env}}{{println .}}{{end}}' "$id") ||
    return 1
  env_value "$key" "$envs"
}

container_env_value() {
  local id=$1 key=$2 envs
  envs=$("$PODMAN" inspect --format '{{range .Config.Env}}{{println .}}{{end}}' "$id") ||
    return 1
  env_value "$key" "$envs"
}

container_mounts() {
  local id=$1
  "$PODMAN" inspect --format '{{range .Mounts}}{{printf "%s\t%s\n" .Source .Destination}}{{end}}' "$id"
}

compose_config_raw() {
  local raw
  if raw=$(compose --env-file "$ENV_FILE" config --no-normalize 2>/dev/null); then
    printf '%s\n' "$raw"
    return 0
  fi
  if raw=$(compose --env-file "$ENV_FILE" config 2>/dev/null); then
    printf '%s\n' "$raw"
    return 0
  fi
  return 1
}

parse_compose_bot() {
  local raw
  raw=$(compose_config_raw) ||
    fail "could not resolve the Compose configuration; no services were stopped"
  printf '%s\n' "$raw" | awk '
    function trim(s, t) { t=s; sub(/^[ \t]+/, "", t); sub(/[ \t]+$/, "", t); return t }
    BEGIN { in_services=0; in_bot=0; mode="" }
    /^services:[ \t]*$/ { in_services=1; next }
    in_services && /^[^ \t#]/ { in_services=0 }
    !in_services { next }
    /^  [A-Za-z0-9._-]+:[ \t]*$/ {
      name=$0; sub(/^  /, "", name); sub(/:.*/, "", name)
      in_bot=(name=="bot"); mode=""; next
    }
    !in_bot { next }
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

resolve_compose_contract() {
  local parsed kind a b c spec src rest target opts src_canon env_canon
  local db_found=0 db_value=
  local -a image_refs=() env_files=() volumes=() env_keys=() env_vals=() data_mounts=()
  local -a seen_env=()

  parsed=$(parse_compose_bot) || fail "could not parse the resolved Compose bot service"
  while IFS=$'\t' read -r kind a b c; do
    case $kind in
      image) image_refs+=("$(strip_quotes "$a")") ;;
      envfile) env_files+=("$(strip_quotes "$a")") ;;
      envkv) env_keys+=("$a"); env_vals+=("$(strip_quotes "$b")") ;;
      envitem)
        [[ $a == *=* ]] || fail "compose bot environment entry is not NAME=value: $a"
        env_keys+=("${a%%=*}"); env_vals+=("$(strip_quotes "${a#*=}")")
        ;;
      volume) volumes+=("$(strip_quotes "$a")") ;;
      envfilelong | volumelong)
        fail "compose bot uses long-syntax $kind entries; use the documented short syntax so the preflight can verify the effective env file and data mount"
        ;;
      error) fail "compose bot configuration problem: $a" ;;
    esac
  done <<<"$parsed"

  ((${#image_refs[@]} == 1)) ||
    fail "compose bot service must resolve to exactly one image reference (found ${#image_refs[@]})"
  COMPOSE_IMAGE_REF=${image_refs[0]}
  [[ -n $COMPOSE_IMAGE_REF ]] || fail "compose bot service image is empty"
  if [[ -n $EXPECTED_IMAGE_REF && $COMPOSE_IMAGE_REF != "$EXPECTED_IMAGE_REF" ]]; then
    fail "compose bot image '$COMPOSE_IMAGE_REF' does not match the expected reference '$EXPECTED_IMAGE_REF'; align the compose file or the override"
  fi
  COMPOSE_IMAGE_ID=$("$PODMAN" image inspect --format '{{.Id}}' "$COMPOSE_IMAGE_REF" 2>/dev/null) ||
    fail "compose bot image '$COMPOSE_IMAGE_REF' is not present locally; do not build or pull during a reset"
  [[ ${COMPOSE_IMAGE_ID#sha256:} == "${BOT_IMAGE#sha256:}" ]] ||
    fail "compose bot image '$COMPOSE_IMAGE_REF' ($COMPOSE_IMAGE_ID) does not match the running bot image ($BOT_IMAGE); do not rebuild. Align the compose file with the running image, then retry."

  ((${#env_files[@]} > 0)) ||
    fail "compose bot service must declare env_file matching the validated deployment env file"
  for env_canon in "${env_files[@]}"; do
    env_canon=$(canonical_path "$env_canon") ||
      fail "could not canonicalize a compose bot env_file path"
    [[ $env_canon == "$ENV_FILE" ]] ||
      fail "compose bot env_file '$env_canon' does not match the validated deployment env file '$ENV_FILE'; align the compose file or the override"
  done
  COMPOSE_ENV_FILE=$ENV_FILE

  local i
  for ((i = 0; i < ${#env_keys[@]}; i++)); do
    if [[ ${env_keys[i]} == ENERGYMK_DB_PATH ]]; then
      db_found=1
      db_value=${env_vals[i]}
    fi
  done
  if ((db_found)); then
    COMPOSE_DB_PATH=$db_value
  else
    COMPOSE_DB_PATH=$(image_env_value "$COMPOSE_IMAGE_ID" ENERGYMK_DB_PATH) ||
      fail "could not read ENERGYMK_DB_PATH from the compose bot image"
  fi
  [[ -n $COMPOSE_DB_PATH ]] ||
    fail "the compose bot service and image do not define a non-empty ENERGYMK_DB_PATH"
  [[ $COMPOSE_DB_PATH == /* ]] ||
    fail "compose bot ENERGYMK_DB_PATH must be absolute: $COMPOSE_DB_PATH"
  case $COMPOSE_DB_PATH in
    *'/../'* | *'/..' | *'/./'* | *'/.') fail "compose bot ENERGYMK_DB_PATH is not normalized: $COMPOSE_DB_PATH" ;;
  esac
  [[ $COMPOSE_DB_PATH != *'//'* ]] ||
    fail "compose bot ENERGYMK_DB_PATH contains an empty path component: $COMPOSE_DB_PATH"
  target=${COMPOSE_DB_PATH%/*}
  [[ -n $target ]] || target=/
  [[ $target != / ]] ||
    fail "compose bot ENERGYMK_DB_PATH must be below a dedicated mounted directory, not at /"
  [[ ${COMPOSE_DB_PATH##*/} == "$DB_NAME" ]] ||
    fail "compose bot database filename '${COMPOSE_DB_PATH##*/}' does not match ENERGYMK_ADMIN_DB_NAME '$DB_NAME'"

  for spec in "${volumes[@]}"; do
    [[ $spec == *:* ]] || fail "compose bot volume entry is not short syntax: $spec"
    src=${spec%%:*}; rest=${spec#*:}
    target=${rest%%:*}
    if [[ $rest == *:* ]]; then opts=${rest#*:}; else opts=; fi
    [[ -n $src && -n $target ]] || fail "compose bot volume entry is malformed: $spec"
    [[ $target == /* ]] || fail "compose bot volume target is not absolute: $target"
    src_canon=$(canonical_path "$src") ||
      fail "could not canonicalize compose bot volume source: $src"
    if [[ $src_canon == "$DATA_DIR" && $target == "${COMPOSE_DB_PATH%/*}" ]]; then
      case ",$opts," in
        *,ro,*) fail "compose bot data mount $src_canon is read-only; the password reset requires read-write access" ;;
      esac
      data_mounts+=("$spec")
    elif path_covers "$DB_PATH" "$src_canon"; then
      fail "compose bot mounts '$src_canon' at '$target', which covers the target database '$DB_PATH'; mount only '$DATA_DIR' at '${COMPOSE_DB_PATH%/*}'"
    elif path_covers "$COMPOSE_DB_PATH" "$target"; then
      fail "compose bot mounts '$src_canon' at '$target', which shadows the target database '$COMPOSE_DB_PATH'; mount only '$DATA_DIR' at '${COMPOSE_DB_PATH%/*}'"
    fi
  done
  ((${#data_mounts[@]} == 1)) ||
    fail "compose bot service must mount '$DATA_DIR' read-write at '${COMPOSE_DB_PATH%/*}' exactly once (found ${#data_mounts[@]})"
  COMPOSE_MOUNT_SOURCE=$DATA_DIR
  COMPOSE_MOUNT_TARGET=${COMPOSE_DB_PATH%/*}
}

compose_contract_fingerprint() {
  printf '%s\n' \
    "image_ref=$COMPOSE_IMAGE_REF" \
    "image_id=$COMPOSE_IMAGE_ID" \
    "env_file=$COMPOSE_ENV_FILE" \
    "mount_source=$COMPOSE_MOUNT_SOURCE" \
    "mount_target=$COMPOSE_MOUNT_TARGET" \
    "db_path=$COMPOSE_DB_PATH" \
    "migrations=${IMAGE_MIGRATIONS[*]}" |
    "$SHA256SUM" | awk '{print $1}'
}

verify_running_contract() {
  local img db mounts src dst src_canon found=0
  container_image "$BOT_ID" img || fail "podman inspect failed for the running bot image"
  [[ ${img#sha256:} == "${COMPOSE_IMAGE_ID#sha256:}" ]] ||
    fail "the running bot image ($img) is not the compose-selected image ($COMPOSE_IMAGE_ID)"
  db=$(container_env_value "$BOT_ID" ENERGYMK_DB_PATH) ||
    fail "the running bot container does not define ENERGYMK_DB_PATH"
  [[ $db == "$COMPOSE_DB_PATH" ]] ||
    fail "the running bot database path '$db' does not match the compose-resolved path '$COMPOSE_DB_PATH'"
  mounts=$(container_mounts "$BOT_ID") ||
    fail "podman inspect failed for the running bot mounts"
  while IFS=$'\t' read -r src dst; do
    [[ -z $src && -z $dst ]] && continue
    src_canon=$(canonical_path "$src") ||
      fail "could not canonicalize running bot mount source: $src"
    if [[ $src_canon == "$DATA_DIR" && $dst == "$COMPOSE_MOUNT_TARGET" ]]; then
      ((found += 1))
    elif path_covers "$DB_PATH" "$src_canon"; then
      fail "the running bot container mounts '$src_canon' at '$dst', which covers the target database '$DB_PATH'"
    elif path_covers "$COMPOSE_DB_PATH" "$dst"; then
      fail "the running bot container mounts '$src_canon' at '$dst', which shadows the target database '$COMPOSE_DB_PATH'"
    fi
  done <<<"$mounts"
  ((found == 1)) ||
    fail "the running bot container must mount '$DATA_DIR' at '$COMPOSE_MOUNT_TARGET' exactly once (found $found)"
}

extract_image_migrations() {
  local image=$1 dir cid binary name entries
  dir=$("$MKTEMP" -d "${TMPDIR:-/tmp}/energy-mk-migrations.XXXXXXXX") ||
    fail "could not create a disposable image-extraction directory"
  IMAGE_EXTRACT_DIR=$dir
  cid=$("$PODMAN" create --pull=never "$image") ||
    fail "could not create a non-starting disposable container from compose bot image '$image'"
  IMAGE_EXTRACT_CONTAINER=$cid
  binary="$dir/adminctl"
  "$PODMAN" cp "$cid:/usr/local/bin/adminctl" "$binary" ||
    fail "the compose bot image does not contain /usr/local/bin/adminctl; cannot verify its embedded migrations"
  [[ -s $binary ]] || fail "extracted adminctl from the compose bot image is empty"
  entries=$(LC_ALL=C grep -aoE 'migrations/[0-9]{3}_[A-Za-z0-9_]+\.sql' "$binary" |
    sed 's#^migrations/##' | LC_ALL=C sort -u) ||
    fail "could not extract the embedded migration list from the compose bot image"
  IMAGE_MIGRATIONS=()
  while IFS= read -r name; do
    [[ -z $name ]] && continue
    [[ $name =~ ^[0-9]{3}_[A-Za-z0-9_]+\.sql$ ]] ||
      fail "unexpected migration name extracted from the compose bot image: $name"
    IMAGE_MIGRATIONS+=("$name")
  done <<<"$entries"
  ((${#IMAGE_MIGRATIONS[@]} > 0)) ||
    fail "no embedded migrations were found in the compose bot image's adminctl; cannot verify the stopped database ledger"
  log "compose bot image embeds ${#IMAGE_MIGRATIONS[@]} migrations"
}

check_systemd_unit() {
  local manager=$1 unit=$2 service=$3 rc=0 state enabled
  local -a sc=("$SYSTEMCTL")
  [[ $manager == user ]] && sc+=(--user)
  if ! "${sc[@]}" show-environment >/dev/null 2>&1; then
    fail "cannot query the $manager systemd manager for $service unit '$unit'; supervised state is unknown. Hold or remove the supervisor and retry."
  fi
  state=$("${sc[@]}" is-active "$unit" 2>/dev/null) || rc=$?
  case $state in
    inactive | failed | unknown) ;;
    active | reloading | activating | deactivating)
      fail "$service is controlled by $manager systemd unit '$unit' (state '$state'); stop and disable or mask it before resetting"
      ;;
    *)
      fail "could not determine the active state of $manager systemd unit '$unit' (status $rc, state '${state:-unknown}'); supervised state is unknown"
      ;;
  esac
  if ((rc == 0)); then
    fail "$service is controlled by $manager systemd unit '$unit'; stop and disable or mask it before resetting"
  fi
  rc=0
  enabled=$("${sc[@]}" is-enabled "$unit" 2>/dev/null) || rc=$?
  case $enabled in
    disabled | masked | not-found) ;;
    "") ;;
    *)
      fail "$service is controlled by enabled $manager systemd unit '$unit' (state '$enabled'); disable or mask it before resetting"
      ;;
  esac
  ((rc == 0 || rc == 1 || rc == 4)) ||
    fail "could not determine the enabled state of $manager systemd unit '$unit' (status $rc, state '${enabled:-unknown}'); supervised state is unknown"
}

check_supervisor() {
  local id=$1 service=$2 unit policy manager
  unit=$("$PODMAN" inspect --format '{{with .Config.Labels}}{{index . "PODMAN_SYSTEMD_UNIT"}}{{end}}' "$id") ||
    fail "podman inspect failed for the $service supervisor label"
  if [[ -n $unit ]]; then
    require_command "$SYSTEMCTL"
    if [[ $ROOTLESS == true ]]; then manager=user; else manager=system; fi
    check_systemd_unit "$manager" "$unit" "$service"
  fi
  policy=$("$PODMAN" inspect --format '{{.HostConfig.RestartPolicy.Name}}' "$id") ||
    fail "podman inspect failed for the $service restart policy"
  if [[ $policy == always || $policy == unless-stopped ]]; then
    log "note: $service uses restart policy '$policy'; an explicit stop is honored, but hold any external supervisor."
  fi
}

check_adminctl_process() {
  if ! command -v pgrep >/dev/null 2>&1; then
    return 0
  fi
  local pids
  pids=$(pgrep -x adminctl || true)
  if [[ -n $pids ]]; then
    fail "an adminctl process is already running (PIDs: ${pids//$'\n'/, }); stop it and retry"
  fi
}

wait_stopped() {
  local id=$1 label=$2 deadline
  deadline=$((SECONDS + 30))
  while ((SECONDS < deadline)); do
    if ! container_is_running "$id"; then return 0; fi
    sleep 1
  done
  fail "$label did not stop within 30 seconds"
}

wait_running() {
  local id=$1 label=$2 deadline
  deadline=$((SECONDS + 30))
  while ((SECONDS < deadline)); do
    if container_is_running "$id"; then return 0; fi
    sleep 1
  done
  fail "$label did not start within 30 seconds"
}

check_other_mounts() {
  local listing id mounts src dst src_canon
  listing=$("$PODMAN" ps -q) || fail "podman ps failed"
  while IFS= read -r id; do
    if [[ -z $id ]]; then continue; fi
    mounts=$(container_mounts "$id") ||
      fail "podman inspect failed for running container $id"
    while IFS=$'\t' read -r src dst; do
      [[ -z $src && -z $dst ]] && continue
      src_canon=$(canonical_path "$src") ||
        fail "could not canonicalize mount source '$src' of running container $id"
      if path_covers "$DB_PATH" "$src_canon"; then
        fail "running container $id mounts '$src_canon' at '$dst', which covers the database '$DB_PATH'; stop it before resetting"
      fi
    done <<<"$mounts"
  done <<<"$listing"
}

check_exclusive() {
  local name out err rc=0 errfile
  local -a files=()
  for name in "$DB_NAME" "${DB_NAME}-wal" "${DB_NAME}-shm"; do
    if ns_run sh -c 'test -e "$1"' _ "$DATA_DIR/$name"; then
      files+=("$DATA_DIR/$name")
    fi
  done
  ((${#files[@]} > 0)) || fail "database files are missing under $DATA_DIR"

  errfile=$("$MKTEMP" "${TMPDIR:-/tmp}/energy-mk-exclusive.XXXXXXXX") || fail "could not create a temporary file"
  out=$(ns_run "$LSOF" -t "${files[@]}" 2>"$errfile") || rc=$?
  err=$(<"$errfile")
  rm -f -- "$errfile" || true

  if [[ -n $err ]]; then
    fail "exclusive-access check reported an error: $err"
  fi
  if ((rc == 0)); then
    fail "database files are still open (${out//$'\n'/, }); a database opener is still running"
  fi
  if ((rc != 1)); then
    fail "exclusive-access check failed with exit status $rc"
  fi
}

create_backup() {
  local stamp now name src hash
  local -a names=()
  local -A source_hashes=()
  stamp=$("$DATE" -u +%Y%m%dT%H%M%SZ) || fail "could not create a backup timestamp"
  BACKUP_DIR=$("$MKTEMP" -d "$BACKUP_ROOT/reset-$stamp.XXXXXXXX") ||
    fail "could not create a unique backup directory under $BACKUP_ROOT"
  chmod 700 -- "$BACKUP_DIR" || fail "could not protect backup directory $BACKUP_DIR"
  now=$("$DATE" -u +%Y-%m-%dT%H:%M:%SZ) || fail "could not record the backup time"

  for name in "$DB_NAME" "${DB_NAME}-wal" "${DB_NAME}-shm"; do
    src="$DATA_DIR/$name"
    if ns_run sh -c 'test -e "$1"' _ "$src"; then
      names+=("$name")
      hash=$(ns_run "$SHA256SUM" -- "$src" | awk '{print $1}') ||
        fail "could not hash $src"
      [[ -n $hash ]] || fail "could not hash $src"
      source_hashes["$name"]=$hash
    elif [[ $name == "$DB_NAME" ]]; then
      fail "database file disappeared: $src"
    fi
  done
  ((${#names[@]} > 0)) || fail "no database files found under $DATA_DIR"

  {
    printf 'created_utc=%s\n' "$now"
    printf 'username=%s\n' "$username"
    printf 'bot_container=%s\n' "$BOT_NAME"
    printf 'bot_image_id=%s\n' "$BOT_IMAGE"
    printf 'proxy_container=%s\n' "$PROXY_NAME"
    printf 'proxy_image_id=%s\n' "$PROXY_IMAGE"
    printf 'database=%s\n' "$DB_NAME"
    printf 'image_migrations=%s\n' "${#IMAGE_MIGRATIONS[@]}"
  } >"$BACKUP_DIR/manifest.txt" || fail "could not write the backup manifest"

  # Stream the stopped files out of the deployment user namespace as one
  # archive. This avoids requiring host read access to a subuid-owned directory
  # and never relabels the shared data mount.
  if ! ns_run "$TAR" -cf - -C "$DATA_DIR" "${names[@]}" |
    "$TAR" -xf - --no-same-owner -C "$BACKUP_DIR"; then
    fail "could not create the backup archive"
  fi

  for name in "${names[@]}"; do
    chmod 600 -- "$BACKUP_DIR/$name" || fail "could not protect backup file $BACKUP_DIR/$name"
    hash=$("$SHA256SUM" -- "$BACKUP_DIR/$name" | awk '{print $1}') ||
      fail "could not hash backup file $BACKUP_DIR/$name"
    if [[ $hash != "${source_hashes[$name]}" ]]; then
      fail "backup copy differs from the stopped source file $name"
    fi
    printf '%s  %s\n' "$hash" "$name" >>"$BACKUP_DIR/manifest.txt" ||
      fail "could not record the backup checksum"
  done
  chmod 600 -- "$BACKUP_DIR/manifest.txt" || fail "could not protect the backup manifest"
  log "backup created: $BACKUP_DIR (${names[*]})"
}

manifest_append() {
  printf '%s\n' "$*" >>"$BACKUP_DIR/manifest.txt" || fail "could not update the backup manifest"
}

discard_verify() {
  if [[ -n $VERIFY_DIR ]]; then
    rm -rf -- "$VERIFY_DIR" || fail "could not remove disposable verification copy: $VERIFY_DIR"
    VERIFY_DIR=
  fi
}

verify_backup() {
  local integrity foreign ledger ledger_count ledger_file image_file pending extra verify_db verified_now
  VERIFY_DIR=$("$MKTEMP" -d "$BACKUP_ROOT/.verify.XXXXXXXX") ||
    fail "could not create a disposable verification directory"
  cp -a -- "$BACKUP_DIR"/. "$VERIFY_DIR"/ || fail "could not copy the backup for verification"
  verify_db="$VERIFY_DIR/$DB_NAME"
  [[ -f $verify_db ]] || fail "backup verification copy is missing $DB_NAME"

  integrity=$("$SQLITE3" "$verify_db" 'PRAGMA integrity_check;') ||
    fail "backup integrity check could not run"
  if [[ $integrity != ok ]]; then
    fail "backup integrity check failed: ${integrity//$'\n'/; }"
  fi

  foreign=$("$SQLITE3" "$verify_db" 'PRAGMA foreign_key_check;') ||
    fail "backup foreign-key check could not run"
  if [[ -n $foreign ]]; then
    local foreign_count
    foreign_count=$(printf '%s\n' "$foreign" | wc -l) || fail "could not count foreign-key violations"
    fail "backup foreign-key check reported $foreign_count row(s)"
  fi

  ledger=$("$SQLITE3" "$verify_db" 'SELECT version FROM schema_migrations ORDER BY version;') ||
    fail "could not read schema_migrations from the verified backup"
  if [[ -z $ledger ]]; then fail "schema_migrations is empty in the verified backup"; fi

  ledger_file="$VERIFY_DIR/ledger.txt"
  image_file="$VERIFY_DIR/image-migrations.txt"
  printf '%s\n' "$ledger" | sort >"$ledger_file" || fail "could not sort the database ledger"
  printf '%s\n' "${IMAGE_MIGRATIONS[@]}" | sort >"$image_file" || fail "could not sort the image migrations"
  pending=$(comm -13 "$ledger_file" "$image_file") || fail "could not compare migration ledgers"
  extra=$(comm -23 "$ledger_file" "$image_file") || fail "could not compare migration ledgers"

  if [[ -n $pending ]]; then
    printf 'Migrations embedded in the selected image but not in the database ledger:\n%s\n' "$pending" >&2
    fail "the database ledger is behind the compose-selected image; adminctl would apply migrations. Run the deployment migration procedure; no password change was made."
  fi
  if [[ -n $extra ]]; then
    warn "the database ledger contains versions not embedded in the selected image: ${extra//$'\n'/, }; no action taken"
  fi

  ledger_count=$(printf '%s\n' "$ledger" | wc -l) || fail "could not count ledger versions"
  verified_now=$("$DATE" -u +%Y-%m-%dT%H:%M:%SZ) || fail "could not record the verification time"
  manifest_append "verified_utc=$verified_now"
  manifest_append "ledger_versions=$ledger_count"
  log "backup verified on a disposable copy (integrity, foreign keys, migration ledger)"
  discard_verify
}

run_reset() {
  if ! run_runtime compose --env-file "$ENV_FILE" run --rm --no-deps \
    --entrypoint /usr/local/bin/adminctl bot password -username "$username"; then
    fail "adminctl password reset failed; review the redacted message above"
  fi
  RESET_DONE=1
}

wait_ready() {
  local deadline
  deadline=$((SECONDS + READY_TIMEOUT))
  while ((SECONDS < deadline)); do
    if ! container_is_running "$BOT_ID"; then
      fail "the password reset succeeded, but the bot container exited during startup"
    fi
    if "$PODMAN" exec "$BOT_ID" curl --fail --silent --show-error --max-time 3 \
      http://127.0.0.1:8080/readyz >/dev/null 2>&1; then
      return 0
    fi
    sleep 2
  done
  fail "the password reset succeeded, but the bot did not become ready within ${READY_TIMEOUT} seconds; the proxy remains stopped"
}

validate_tls() {
  TLS_STATUS=failed
  TLS_DETAIL=
  if ! command -v "$CURL" >/dev/null 2>&1; then
    TLS_STATUS=skipped
    TLS_DETAIL="curl is not installed"
    return 0
  fi

  local all candidate addr host port
  all=$("$PODMAN" port "$PROXY_ID" 443/tcp) || {
    TLS_DETAIL="could not read the published proxy port"
    return 0
  }
  addr=
  while IFS= read -r candidate; do
    if [[ -n $candidate && $candidate != 0.0.0.0:* && $candidate != '[::]:'* ]]; then
      addr=$candidate
      break
    fi
  done <<<"$all"
  if [[ -z $addr ]]; then addr=${all%%$'\n'*}; fi
  if [[ -z $addr || $addr != *:* ]]; then
    TLS_DETAIL="the proxy does not publish a usable 443/tcp address"
    return 0
  fi

  host=${addr%:*}
  port=${addr##*:}
  if [[ ! $port =~ ^[0-9]+$ ]]; then
    TLS_DETAIL="could not parse the published proxy port: $addr"
    return 0
  fi
  case $host in
    0.0.0.0) host=127.0.0.1 ;;
    '::' | '[::]') host='[::1]' ;;
  esac

  # Bounded deadline; only transient transport failures are retried. Certificate,
  # trust-store, and HTTP-status failures are reported immediately and TLS
  # verification is never weakened.
  local -a args
  local deadline remaining connect_timeout max_time pause rc=0 output=
  deadline=$((SECONDS + HTTPS_TIMEOUT))
  while :; do
    remaining=$((deadline - SECONDS))
    if ((remaining <= 0)); then
      TLS_DETAIL="no successful HTTPS response within ${HTTPS_TIMEOUT}s"
      return 0
    fi
    # Cap every attempt and pause by the remaining absolute window so the
    # configured bound is honored even when connect or transfer stalls.
    max_time=$((remaining < 5 ? remaining : 5))
    connect_timeout=$((remaining < 3 ? remaining : 3))
    args=(--fail --silent --show-error --connect-timeout "$connect_timeout" \
      --max-time "$max_time" --output /dev/null)
    if [[ -n $TLS_CA ]]; then args+=(--cacert "$TLS_CA"); fi
    rc=0
    output=$("$CURL" "${args[@]}" "https://${host}:${port}/healthz" 2>&1) || rc=$?
    if ((rc == 0)); then
      TLS_STATUS=ok
      TLS_DETAIL="https://${host}:${port}/healthz"
      return 0
    fi
    case $rc in
      6 | 7 | 28 | 35 | 52 | 55 | 56) ;; # DNS, connect, timeout, handshake, transfer
      *)
        TLS_DETAIL="curl exit $rc: $output"
        return 0
        ;;
    esac
    remaining=$((deadline - SECONDS))
    if ((remaining <= 0)); then
      TLS_DETAIL="no successful HTTPS response within ${HTTPS_TIMEOUT}s (last curl exit $rc: $output)"
      return 0
    fi
    pause=$((remaining < 2 ? remaining : 2))
    sleep "$pause"
  done
}

# ---------------------------------------------------------------------------
# Preflight: validate every precondition that can be checked before downtime.
# ---------------------------------------------------------------------------

PHASE=preflight
cd -- "$DEPLOY_DIR" || fail "cannot enter deploy directory: $DEPLOY_DIR"

if [[ -z $username ]]; then fail "username is required"; fi
if [[ $username == -* ]]; then fail "username must not start with '-'"; fi
if [[ $username == *[[:space:][:cntrl:]]* ]]; then
  fail "username must not contain spaces or control characters"
fi
if (($(printf '%s' "$username" | wc -c) > 64)); then
  fail "username must not exceed 64 bytes"
fi

for cmd in "$PODMAN" "$SQLITE3" "$LSOF" "$TAR" "$MKTEMP" "$DATE" "$SHA256SUM" \
  readlink dirname basename sh chmod cp stat grep awk sort comm wc mkdir rm sleep; do
  require_command "$cmd"
done
if ! command -v "$CURL" >/dev/null 2>&1; then
  warn "$CURL not found; HTTPS validation after restart will be skipped"
fi
if [[ ! $READY_TIMEOUT =~ ^[1-9][0-9]*$ ]]; then
  fail "ENERGYMK_ADMIN_READY_TIMEOUT must be a positive integer"
fi
if [[ ! $HTTPS_TIMEOUT =~ ^[1-9][0-9]*$ ]]; then
  fail "ENERGYMK_ADMIN_HTTPS_TIMEOUT must be a positive integer"
fi
if [[ ! -t 0 || ! -t 1 ]]; then
  fail "password reset requires an interactive terminal on stdin and stdout; do not pipe or capture the output"
fi
if ! compose version >/dev/null 2>&1; then
  fail "podman compose is not available or its provider failed to start"
fi

ENV_FILE=$(canonical_path "$ENV_FILE") || fail "could not canonicalize the deployment env file path"
DATA_DIR=$(canonical_path "$DATA_DIR") || fail "could not canonicalize the data directory path"
[[ -f $ENV_FILE ]] || fail "deployment env file not found: $ENV_FILE (this script never creates or copies it)"
[[ -r $ENV_FILE ]] || fail "deployment env file is not readable: $ENV_FILE"
env_mode=$(stat -c '%a' -- "$ENV_FILE") || fail "could not inspect the env file mode"
if (((8#$env_mode & 077) != 0)); then
  fail "deployment env file must not be readable or writable by other users (mode $env_mode)"
fi
for key in ENERGYMK_SESSION_KEY ENERGYMK_TOTP_ENCRYPTION_KEY; do
  if ! grep -Eq "^[[:space:]]*${key}=.*[^[:space:]]" -- "$ENV_FILE"; then
    fail "deployment env file is missing a non-empty $key"
  fi
done

if [[ -z $DB_NAME || $DB_NAME == */* || $DB_NAME == . || $DB_NAME == .. ]]; then
  fail "ENERGYMK_ADMIN_DB_NAME must be a plain filename, not a path: $DB_NAME"
fi
[[ -d $DATA_DIR ]] || fail "data directory not found: $DATA_DIR"
DB_PATH="$DATA_DIR/$DB_NAME"
if ! ns_run sh -c 'test -f "$1" && test -r "$1"' _ "$DB_PATH"; then
  fail "database file is not readable with podman unshare: $DB_PATH"
fi
if ! ns_run sh -c 'test -d "$1" && test -w "$1"' _ "$DATA_DIR"; then
  fail "data directory is not writable with podman unshare: $DATA_DIR"
fi

if [[ ! -d $BACKUP_ROOT ]]; then
  mkdir -p -- "$BACKUP_ROOT" || fail "could not create backup root: $BACKUP_ROOT"
fi
[[ -d $BACKUP_ROOT && -w $BACKUP_ROOT ]] || fail "backup root is not a writable directory: $BACKUP_ROOT"
backup_mode=$(stat -c '%a' -- "$BACKUP_ROOT") || fail "could not inspect the backup root mode"
if (((8#$backup_mode & 077) != 0)); then
  fail "backup root is accessible to other users (mode $backup_mode); chmod 700 it"
fi

LOCK_EXEC_ARGS=()
if ((assume_yes)); then LOCK_EXEC_ARGS+=(-y); fi
LOCK_EXEC_ARGS+=(-- "$username")
acquire_reset_lock


if [[ -n $TLS_CA ]]; then
  [[ -f $TLS_CA && -r $TLS_CA ]] || fail "ENERGYMK_ADMIN_TLS_CA is not a readable file: $TLS_CA"
fi

resolve_container bot BOT_ID
resolve_container proxy PROXY_ID
container_name "$BOT_ID" BOT_NAME
container_image "$BOT_ID" BOT_IMAGE
container_name "$PROXY_ID" PROXY_NAME
container_image "$PROXY_ID" PROXY_IMAGE
[[ -n $BOT_IMAGE ]] || fail "could not determine the running bot image ID"
if ! "$PODMAN" image exists "$BOT_IMAGE" >/dev/null 2>&1; then
  fail "the running bot image $BOT_IMAGE is not present locally; do not rebuild or pull for a password reset"
fi
ROOTLESS=$("$PODMAN" info --format '{{.Host.Security.Rootless}}') ||
  fail "could not determine whether Podman is rootless; supervised state is unknown"
case $ROOTLESS in
  true | false) ;;
  *) fail "Podman reported an unrecognized rootless state '$ROOTLESS'; supervised state is unknown" ;;
esac
resolve_compose_contract
verify_running_contract
extract_image_migrations "$COMPOSE_IMAGE_REF"
CONTRACT_FINGERPRINT=$(compose_contract_fingerprint) || fail "could not fingerprint the Compose bot contract"
PINNED_CONTRACT=$CONTRACT_FINGERPRINT

check_supervisor "$BOT_ID" bot
check_supervisor "$PROXY_ID" proxy
check_adminctl_process

if ((assume_yes == 0)); then
  printf '\nReset the password for administrator "%s"?\n' "$username" >&2
  printf 'This stops the proxy and bot, creates and verifies a backup in %s, resets the password offline, then restarts the bot and proxy.\n' "$BACKUP_ROOT" >&2
  printf 'Ensure no cron job, watchdog, or other external supervisor will restart the containers.\n' >&2
  printf 'Continue? [y/N] ' >&2
  read -r reply || true
  case ${reply,,} in
    y | yes) ;;
    *)
      printf 'Aborted; no services were stopped and no password was changed.\n' >&2
      exit 0
      ;;
  esac
else
  log "proceeding without confirmation (-y)"
fi

# ---------------------------------------------------------------------------
# Down time: stop proxy first, then bot, and prove exclusive stopped state.
# ---------------------------------------------------------------------------

PHASE="stopping services"
DOWNTIME_STARTED=1
if container_is_running "$PROXY_ID"; then
  log "stopping proxy $PROXY_NAME"
  run_runtime "$PODMAN" stop --time 30 "$PROXY_ID" >/dev/null || fail "could not stop the proxy; services may be partially stopped"
fi
if container_is_running "$BOT_ID"; then
  log "stopping bot $BOT_NAME"
  run_runtime "$PODMAN" stop --time 30 "$BOT_ID" >/dev/null || fail "could not stop the bot; services may be partially stopped"
fi
wait_stopped "$PROXY_ID" proxy
wait_stopped "$BOT_ID" bot

PHASE="verifying exclusive access"
check_other_mounts
check_adminctl_process
check_exclusive
if container_is_running "$BOT_ID" || container_is_running "$PROXY_ID"; then
  fail "a container restarted after the stop; hold all supervisors and retry"
fi
log "exclusive stopped state verified"

# ---------------------------------------------------------------------------
# Backup, disposable verification, migration precheck, then the reset.
# ---------------------------------------------------------------------------

PHASE="creating backup"
create_backup

PHASE="verifying backup"
verify_backup

PHASE="checking stopped state before mutation"
if container_is_running "$BOT_ID" || container_is_running "$PROXY_ID"; then
  fail "a supervisor restarted a container; hold it before mutating the database"
fi
check_exclusive
check_other_mounts
resolve_compose_contract
CONTRACT_FINGERPRINT=$(compose_contract_fingerprint) ||
  fail "could not fingerprint the re-resolved Compose bot contract"
if [[ $CONTRACT_FINGERPRINT != "$PINNED_CONTRACT" ]]; then
  fail "the compose bot contract changed during downtime (pinned $PINNED_CONTRACT, now $CONTRACT_FINGERPRINT); services remain stopped. Re-run the reset after aligning the compose file."
fi
verify_running_contract

PHASE="resetting password"
log "running adminctl password in a one-off container from compose image $COMPOSE_IMAGE_REF"
log "enter the new password at the prompt; input is not echoed and is never stored by this script"
run_reset

PHASE="starting bot"
run_runtime "$PODMAN" start "$BOT_ID" >/dev/null || fail "the password reset succeeded, but the bot container failed to start"
wait_ready
log "bot is ready"

PHASE="restarting proxy"
run_runtime "$PODMAN" restart "$PROXY_ID" >/dev/null ||
  fail "the password reset succeeded and the bot is ready, but the proxy failed to restart; do not repeat the reset to fix this"
wait_running "$PROXY_ID" proxy
log "proxy restarted"

PHASE="validating HTTPS"
validate_tls

if [[ $TLS_STATUS == failed ]]; then
  printf '\nPassword reset for "%s" succeeded, and the bot is ready, but the HTTPS health check failed.\n' "$username" >&2
  printf 'The proxy is running; do not change TLS material or the bind just to make the check pass.\n' >&2
  printf 'Detail: %s\n' "$TLS_DETAIL" >&2
  printf 'Backup: %s\n' "$BACKUP_DIR" >&2
  printf 'Do not repeat this reset: the password change already succeeded. Diagnose the proxy and certificate instead.\n' >&2
  printf 'Manual check with the approved certificate and host:\n' >&2
  printf '  %q --fail --silent --show-error --cacert <ca.pem> https://<approved-host>:<port>/healthz\n' "$CURL" >&2
  exit 1
fi

PHASE=complete
log ""
log "Password reset for administrator \"$username\" succeeded."
log "Sessions for that administrator were revoked; TOTP enrollment and recovery codes are unchanged."
log "Backup: $BACKUP_DIR"
if [[ $TLS_STATUS == ok ]]; then
  log "Services: bot ready, proxy restarted, HTTPS health check passed ($TLS_DETAIL)."
else
  warn "Services: bot ready and proxy restarted, but HTTPS validation was skipped: $TLS_DETAIL"
  warn "Verify HTTPS manually with the approved certificate before relying on the console."
fi
