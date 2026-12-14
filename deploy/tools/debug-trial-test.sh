#!/usr/bin/env bash
# Offline behavioral tests for deploy/debug-trial.sh.
#
# Every external command the trial script uses is replaced by a mock in a
# temporary directory. The mocks never contact Podman, Compose, curl, the
# deployment directory, or the network; they replay fixture files and append
# each invocation (arguments only) to a log for assertions.
#
# Usage: deploy/tools/debug-trial-test.sh

set -uo pipefail
export LC_ALL=C LANG=C

HERE=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd -P) || exit 1
DEPLOY_DIR=$(cd -- "$HERE/.." && pwd -P) || exit 1
SCRIPT=$DEPLOY_DIR/debug-trial.sh
SELF=$HERE/debug-trial-test.sh

HARNESS_TMP=$(mktemp -d "${TMPDIR:-/tmp}/energymk-debug-trial-test.XXXXXX") || exit 1
BIN=$HARNESS_TMP/bin
mkdir -p "$BIN"
PASSED=0
FAILED=0
CASE=
CASE_OK=1
OUT=
RC=0

cleanup() {
  rm -rf -- "$HARNESS_TMP"
}
trap cleanup EXIT

# --- Mock commands -----------------------------------------------------------
cat > "$BIN/podman" <<'MOCK'
#!/usr/bin/env bash
set -uo pipefail
printf '%s\n' "$*" >> "${MOCK_LOG:?}"
cmd=${1:-}
shift || true

running_level() {
  local file=${MOCK_RUNNING_LEVEL_FILE:-}
  if [[ -n $file && -s $file ]]; then
    cat -- "$file"
    return 0
  fi
  return 1
}

env_file_key() {
  local file=$1 key=$2 q
  q=$(printf "\\047")
  "$MOCK_AWK" -v q="$q" -v key="$key" '
    $0 ~ "^[ \\t]*" key "[ \\t]*=" {
      v=$0
      sub(/^[^=]*=/, "", v)
      sub(/\r$/, "", v)
      sub(/^[ \t]+/, "", v)
      sub(/[ \t]+$/, "", v)
      if (v ~ /^".*"$/) v=substr(v,2,length(v)-2)
      else if (substr(v,1,1)==q && substr(v,length(v),1)==q) v=substr(v,2,length(v)-2)
      print v
      exit
    }
  ' "$file"
}

set_running_from_env() {
  local file=$1 level format
  level=$(env_file_key "$file" ENERGYMK_LOG_LEVEL)
  if [[ -n $level ]]; then
    printf '%s\n' "$level" > "${MOCK_RUNNING_LEVEL_FILE:?}"
  else
    rm -f -- "${MOCK_RUNNING_LEVEL_FILE:?}"
  fi
  format=$(env_file_key "$file" ENERGYMK_LOG_FORMAT)
  if [[ -n $format ]]; then
    printf '%s\n' "$format" > "${MOCK_RUNNING_FORMAT_FILE:?}"
  else
    rm -f -- "${MOCK_RUNNING_FORMAT_FILE:?}"
  fi
}

compose_handle() {
  local -a args=("$@")
  local env_file= base_file= override_file=
  local -a files=() rest=()
  local i=0 sub= a
  while ((i < ${#args[@]})); do
    a=${args[i]}
    case $a in
      --env-file)
        env_file=${args[i+1]:-}; i=$((i+2));;
      -f)
        files+=("${args[i+1]:-}"); i=$((i+2));;
      -p|--project-directory)
        i=$((i+2));;
      config|up|version)
        sub=$a; rest=("${args[@]:i+1}"); break;;
      *)
        i=$((i+1));;
    esac
  done
  base_file=${files[0]:-}
  override_file=${files[1]:-}

  case $sub in
    version)
      printf 'podman compose mock 0.0.0\n';;
    config)
      local image=localhost/energymk:latest level= format=
      if [[ -n $override_file && -r $override_file ]]; then
        image=$("$MOCK_AWK" '/^[ \t]*image:[ \t]*/ { v=$0; sub(/^[^:]*:[ \t]*/, "", v); print v; exit }' "$override_file")
        [[ -n $image ]] || image=localhost/energymk:latest
      fi
      if [[ -n $env_file && -r $env_file ]]; then
        level=$(env_file_key "$env_file" ENERGYMK_LOG_LEVEL)
        format=$(env_file_key "$env_file" ENERGYMK_LOG_FORMAT)
      fi
      if [[ ${MOCK_CONFIG_FORM:-map} == envfile ]]; then
        printf 'services:\n  bot:\n    image: %s\n    env_file:\n    - %s\n    environment:\n      ENERGYMK_DB_PATH: /data/energy.db\n' "$image" "$env_file"
      else
        printf 'services:\n  bot:\n    image: %s\n    environment:\n' "$image"
        if [[ ${MOCK_CONFIG_FORM:-map} == list ]]; then
          printf '      - ENERGYMK_DB_PATH=/data/energy.db\n'
          [[ -n $level ]] && printf '      - ENERGYMK_LOG_LEVEL=%s\n' "$level"
          [[ -n $format ]] && printf '      - ENERGYMK_LOG_FORMAT=%s\n' "$format"
        else
          printf '      ENERGYMK_DB_PATH: /data/energy.db\n'
          [[ -n $level ]] && printf '      ENERGYMK_LOG_LEVEL: "%s"\n' "$level"
          [[ -n $format ]] && printf '      ENERGYMK_LOG_FORMAT: "%s"\n' "$format"
        fi
      fi
      if [[ ${MOCK_CONFIG_DRIFT:-0} == 1 ]]; then
        printf '      ENERGYMK_HTTP_ADDR: 0.0.0.0:9999\n'
      fi
      printf '  proxy:\n    image: localhost/energymk-proxy:1.27.5\n';;
    up)
      if [[ ${rest[*]:-} == *--help* ]]; then
        printf 'Usage: compose up [options]\n  --no-build          do not build\n  --pull string       pull before running (always|missing|never)\n'
        return 0
      fi
      local count=0
      [[ -r ${MOCK_UP_COUNT_FILE:?} ]] && count=$(cat -- "$MOCK_UP_COUNT_FILE")
      count=$((count + 1))
      printf '%s\n' "$count" > "$MOCK_UP_COUNT_FILE"
      if [[ ${MOCK_UP_FAIL:-0} == 1 ]]; then
        return 7
      fi
      if [[ ${MOCK_UP_FAIL_AFTER_REPLACE:-0} == 1 ]]; then
        printf 'botid%04d\n' "$((count + 1))" > "$MOCK_BOT_ID_FILE"
        echo exited > "$MOCK_BOT_STATE_FILE"
        return 7
      fi
      if [[ -n ${MOCK_BOT_ID_FILE:-} ]]; then
        printf 'botid%04d\n' "$((count + 1))" > "$MOCK_BOT_ID_FILE"
      fi
      if [[ -n ${MOCK_SNAPSHOT_DIR:-} ]]; then
        mkdir -p -- "$MOCK_SNAPSHOT_DIR"
        [[ -n $env_file ]] && cp -- "$env_file" "$MOCK_SNAPSHOT_DIR/env-$count"
      fi
      [[ -n $env_file ]] && set_running_from_env "$env_file"
      printf '%s\n' "${MOCK_AFTER_UP_HEALTH:-healthy}" > "${MOCK_HEALTH_FILE:?}"
      ;;
    *)
      printf 'mock compose: unsupported invocation: %s\n' "$*" >&2; return 2;;
  esac
}
[[ $cmd == compose ]] && { compose_handle "$@"; exit $?; }

case $cmd in
  inspect)
    fmt= name=
    while (($#)); do
      case $1 in
        --format) fmt=${2:-}; shift 2;;
        *) name=$1; shift;;
      esac
    done
    if [[ ${MOCK_BOT_MISSING:-0} == 1 && $name != *proxy* ]]; then
      exit 1
    fi
    case $name in
      *proxy*) id=proxyid0001; image=sha256:frozenproxy;;
      *) id=botid0001
         [[ -n ${MOCK_BOT_ID_FILE:-} && -r ${MOCK_BOT_ID_FILE:-} ]] && id=$(cat -- "$MOCK_BOT_ID_FILE")
         image=sha256:frozenbot;;
    esac
    case $fmt in
      *Health*) cat -- "${MOCK_HEALTH_FILE:?}";;
      *State.Status*) cat -- "${MOCK_BOT_STATE_FILE:?}";;
      *LogConfig.Type*) cat -- "${MOCK_LOG_DRIVER_FILE:?}";;
      *Image*) printf '%s\n' "$image";;
      *Name*) printf '/%s\n' "$name";;
      *) printf '%s\n' "$id";;
    esac
    ;;
  image)
    [[ ${1:-} == inspect ]] || exit 2
    shift
    ref=
    while (($#)); do
      case $1 in
        --format) shift 2;;
        *) ref=$1; shift;;
      esac
    done
    if [[ $ref == *:rollback-* ]]; then
      if [[ ${MOCK_PIN_EXISTS:-0} == 1 ]]; then
        printf 'sha256:existingpin\n'
        exit 0
      fi
      if [[ -n ${MOCK_PIN_FILE:-} && -r ${MOCK_PIN_FILE:-} ]] &&
        grep -Fqx -- "$ref" "$MOCK_PIN_FILE"; then
        printf 'sha256:frozenbot\n'
        exit 0
      fi
      exit 1
    fi
    printf 'sha256:frozenbot\n'
    ;;
  tag)
    printf '%s\n' "${2:-}" >> "${MOCK_PIN_FILE:-/dev/null}"
    ;;
  rmi)
    ;;
  exec)
    container=${1:-}; shift || true
    if [[ $container == *proxy* ]]; then
      case ${1:-} in
        getent) printf '172.29.99.3 bot\n';;
        curl)
          case ${*: -1} in
            */readyz) printf '{"status":"ready","migrations":"ok"}\n';;
            *) printf '{"status":"ok"}\n';;
          esac;;
        *) exit 2;;
      esac
    else
      case ${1:-} in
        printenv)
          case ${2:-} in
            ENERGYMK_LOG_LEVEL) running_level;;
            ENERGYMK_LOG_FORMAT)
              [[ -n ${MOCK_RUNNING_FORMAT_FILE:-} && -s ${MOCK_RUNNING_FORMAT_FILE} ]] &&
                cat -- "$MOCK_RUNNING_FORMAT_FILE" || exit 1;;
            *) exit 1;;
          esac;;
        curl)
          case ${*: -1} in
            */readyz) printf '{"status":"ready","migrations":"ok"}\n';;
            *) printf '{"status":"ok"}\n';;
          esac;;
        *) exit 2;;
      esac
    fi
    ;;
  logs)
    [[ ${MOCK_LOGS_FAIL:-0} == 1 ]] && exit 9
    since=
    while (($#)); do
      case $1 in
        --since) since=${2:-}; shift 2;;
        *) shift;;
      esac
    done
    if [[ $since == *T*Z ]]; then
      # ISO boundary: only the restore-window startup DEBUG record is visible.
      if [[ ${MOCK_RESTORE_DEBUG:-0} == 1 && $since == 2026-12-02T00:00:00Z ]]; then
        printf '{"level":"DEBUG","msg":"startup debug during restore"}\n'
      fi
    else
      [[ -r ${MOCK_LOGS_FILE:-} ]] && cat -- "$MOCK_LOGS_FILE"
    fi
    ;;
  restart)
    ;;
  ps)
    ;;
  *)
    printf 'mock podman: unsupported command: %s %s\n' "$cmd" "$*" >&2
    exit 2;;
esac
MOCK

cat > "$BIN/curl" <<'MOCK'
#!/usr/bin/env bash
set -uo pipefail
printf 'curl %s\n' "$*" >> "${MOCK_LOG:?}"
url=${*: -1}
case $url in
  */readyz) printf '{"status":"ready","migrations":"ok"}\n';;
  */healthz) printf '{"status":"ok"}\n';;
  *) printf '{"status":"ok"}\n';;
esac
MOCK

cat > "$BIN/sleep" <<'MOCK'
#!/usr/bin/env bash
printf 'sleep %s\n' "$*" >> "${MOCK_LOG:?}"
exit 0
MOCK
cat > "$BIN/date" <<'MOCK'
#!/usr/bin/env bash
if [[ ${MOCK_DATE_BY_UP:-0} == 1 ]]; then
  count=0
  [[ -r ${MOCK_UP_COUNT_FILE:-} ]] && count=$(cat -- "$MOCK_UP_COUNT_FILE")
  if ((count >= 2)); then
    printf '2026-12-02T00:00:01Z\n'
  else
    printf '2026-12-02T00:00:00Z\n'
  fi
  exit 0
fi
exec date "$@"
MOCK

chmod +x "$BIN/podman" "$BIN/curl" "$BIN/sleep" "$BIN/date"

export MOCK_AWK=$(command -v awk)

# --- Assertions --------------------------------------------------------------
bad() {
  printf '    FAIL: %s\n' "$*"
  CASE_OK=0
}

ok() { :; }

check_rc() { # $1=expected
  if [[ $RC -eq $1 ]]; then ok; else bad "exit $RC (expected $1); output: $OUT"; fi
}
check_rc_nonzero() {
  if [[ $RC -ne 0 ]]; then ok; else bad "exit 0 (expected non-zero); output: $OUT"; fi
}
check_out_contains() {
  if [[ $OUT == *"$1"* ]]; then ok; else bad "output does not contain '$1'; output: $OUT"; fi
}
check_out_lacks() {
  if [[ $OUT != *"$1"* ]]; then ok; else bad "output unexpectedly contains '$1'"; fi
}
check_exists() {
  if [[ -e $1 ]]; then ok; else bad "expected to exist: $1"; fi
}
check_absent() {
  if [[ ! -e $1 ]]; then ok; else bad "expected absent: $1"; fi
}
check_log_has() {
  if grep -Eq -- "$1" "$MOCK_LOG"; then ok; else bad "mock log lacks /$1/"; fi
}
check_log_lacks() {
  if grep -Eq -- "$1" "$MOCK_LOG"; then bad "mock log unexpectedly matches /$1/"; else ok; fi
}

# --- Fixture setup -----------------------------------------------------------
reset_case() {
  CASE=$(mktemp -d "$HARNESS_TMP/case.XXXXXX")
  ENV=$CASE/.env
  ORIGINAL=$CASE/original.env
  STATE=$CASE/state/energymk-debug-trial
  OVERRIDE=$CASE/override.yml
  MOCK_LOG=$CASE/mock.log
  MOCK_LOGS_FILE=$CASE/logs
  MOCK_HEALTH_FILE=$CASE/health
  MOCK_RUNNING_LEVEL_FILE=$CASE/running-level
  MOCK_RUNNING_FORMAT_FILE=$CASE/running-format
  MOCK_LOG_DRIVER_FILE=$CASE/log-driver
  MOCK_UP_COUNT_FILE=$CASE/up-count
  MOCK_SNAPSHOT_DIR=$CASE/snap
  MOCK_BOT_ID_FILE=$CASE/bot-id
  MOCK_PIN_FILE=$CASE/pins
  MOCK_BOT_STATE_FILE=$CASE/bot-state
  : > "$MOCK_LOG"
  : > "$MOCK_LOGS_FILE"
  : > "$MOCK_PIN_FILE"
  printf 'botid0001\n' > "$MOCK_BOT_ID_FILE"
  echo running > "$MOCK_BOT_STATE_FILE"
  echo healthy > "$MOCK_HEALTH_FILE"
  echo 0 > "$MOCK_UP_COUNT_FILE"
  mkdir -p "$CASE/state" "$CASE/tmp" "$CASE/snap"
  printf 'dummy-ca\n' > "$CASE/ca.pem"
  rm -f -- "$MOCK_RUNNING_LEVEL_FILE" "$MOCK_RUNNING_FORMAT_FILE"
  echo k8s-file > "$MOCK_LOG_DRIVER_FILE"
  CASE_OK=1
}
write_env() { # $1 = optional full line set marker; stdin = body
  cat > "$ENV"
  chmod 600 "$ENV"
  cp -p "$ENV" "$ORIGINAL"
}

write_logs_fixture() {
  cat > "$MOCK_LOGS_FILE" <<'LOGS'
{"level":"DEBUG","msg":"schedule poll round completed"}
{"level":"DEBUG","msg":"schedule operator outcome changed"}
{"level":"DEBUG","msg":"schedule freshness changed"}
{"level":"DEBUG","msg":"schedule emergency evidence changed"}
{"level":"DEBUG","msg":"schedule source selection changed"}
{"level":"INFO","msg":"ordinary record"}
LOGS
}

run_trial() {
  local -a state_args=()
  [[ -n ${MOCK_STATE_DIR:-} ]] && state_args=(ENERGYMK_DEBUG_STATE_DIR="$MOCK_STATE_DIR")
  OUT=$(env \
    ENERGYMK_DEBUG_ENV_FILE="$ENV" \
    ENERGYMK_DEBUG_ENDPOINT="https://192.168.122.119:8443" \
    ENERGYMK_DEBUG_TLS_CA="$CASE/ca.pem" \
    ENERGYMK_DEBUG_BOT_CONTAINER=deploy_bot_1 \
    ENERGYMK_DEBUG_PROXY_CONTAINER=deploy_proxy_1 \
    ENERGYMK_DEBUG_BOT_IMAGE=localhost/energymk:latest \
    ENERGYMK_DEBUG_OVERRIDE="$OVERRIDE" \
    ENERGYMK_DEBUG_STATE_ROOT="$CASE/state" \
    ENERGYMK_DEBUG_POLL_WAIT=0 \
    ENERGYMK_DEBUG_HEALTH_TIMEOUT=1 \
    COMPOSE_PROJECT_NAME=deploy \
    PODMAN="$BIN/podman" \
    COMPOSE="$BIN/podman compose" \
    CURL="$BIN/curl" \
    SLEEP="$BIN/sleep" \
    DATE="$BIN/date" \
    MOCK_LOG="$MOCK_LOG" \
    MOCK_LOGS_FILE="$MOCK_LOGS_FILE" \
    MOCK_HEALTH_FILE="$MOCK_HEALTH_FILE" \
    MOCK_RUNNING_LEVEL_FILE="$MOCK_RUNNING_LEVEL_FILE" \
    MOCK_RUNNING_FORMAT_FILE="$MOCK_RUNNING_FORMAT_FILE" \
    MOCK_LOG_DRIVER_FILE="$MOCK_LOG_DRIVER_FILE" \
    MOCK_UP_COUNT_FILE="$MOCK_UP_COUNT_FILE" \
    MOCK_SNAPSHOT_DIR="$MOCK_SNAPSHOT_DIR" \
    MOCK_BOT_ID_FILE="$MOCK_BOT_ID_FILE" \
    MOCK_BOT_STATE_FILE="$MOCK_BOT_STATE_FILE" \
    MOCK_PIN_FILE="$MOCK_PIN_FILE" \
    PERL="${MOCK_PERL:-perl}" \
    MOCK_CONFIG_FORM="${MOCK_CONFIG_FORM:-map}" \
    MOCK_AFTER_UP_HEALTH="${MOCK_AFTER_UP_HEALTH:-healthy}" \
    MOCK_UP_FAIL="${MOCK_UP_FAIL:-0}" \
    MOCK_UP_FAIL_AFTER_REPLACE="${MOCK_UP_FAIL_AFTER_REPLACE:-0}" \
    MOCK_LOGS_FAIL="${MOCK_LOGS_FAIL:-0}" \
    MOCK_RESTORE_DEBUG="${MOCK_RESTORE_DEBUG:-0}" \
    MOCK_PIN_EXISTS="${MOCK_PIN_EXISTS:-0}" \
    MOCK_DATE_BY_UP="${MOCK_DATE_BY_UP:-0}" \
    MOCK_CONFIG_DRIFT="${MOCK_CONFIG_DRIFT:-0}" \
    MOCK_BOT_MISSING="${MOCK_BOT_MISSING:-0}" \
    "${state_args[@]}" \
    "$SCRIPT" "$@" 2>&1)
  RC=$?
}

count_key_lines() {
  local n
  n=$(grep -c -E '^[[:space:]]*ENERGYMK_LOG_LEVEL[[:space:]]*=' "$1" 2>/dev/null || true)
  printf '%s\n' "${n:-0}"
}

without_key() {
  grep -v -E '^[[:space:]]*ENERGYMK_LOG_LEVEL[[:space:]]*=' "$1" || true
}

# --- Cases -------------------------------------------------------------------
case_syntax_and_help() {
  if bash -n "$SCRIPT"; then ok; else bad "bash -n $SCRIPT failed"; fi
  if bash -n "$SELF"; then ok; else bad "bash -n $SELF failed"; fi
  OUT=$("$SCRIPT" --help 2>&1); RC=$?
  check_rc 0
  check_out_contains "Usage:"
}

case_drift() {
  reset_case
  write_env <<'EOF'
ENERGYMK_TELEGRAM_BOT_TOKEN=SUPERSECRET_TOKEN_VALUE
ENERGYMK_LOG_LEVEL=debug
EOF
  printf 'INFO\n' > "$MOCK_RUNNING_LEVEL_FILE"
  run_trial run --yes-enable --yes-restore
  check_rc_nonzero
  check_out_contains "drift"
  check_absent "$STATE"
  check_absent "$OVERRIDE"
  check_log_lacks '(^| )tag( |$)'
  check_log_lacks '(^| )up( |$)'
}

case_drift_with_running_debug() {
  reset_case
  write_env <<'EOF'
ENERGYMK_TELEGRAM_BOT_TOKEN=SUPERSECRET_TOKEN_VALUE
ENERGYMK_LOG_LEVEL=info
EOF
  printf 'debug\n' > "$MOCK_RUNNING_LEVEL_FILE"
  write_logs_fixture
  run_trial run --yes-enable --yes-restore
  check_rc_nonzero
  check_out_contains "drift"
  check_out_lacks "already debug"
  check_absent "$STATE"
  check_absent "$OVERRIDE"
  check_log_lacks '(^| )tag( |$)'
  check_log_lacks '(^| )up( |$)'
}

case_no_debug_records() {
  reset_case
  write_env <<'EOF'
ENERGYMK_TELEGRAM_BOT_TOKEN=SUPERSECRET_TOKEN_VALUE
ENERGYMK_LOG_LEVEL="Info"
EOF
  printf 'Info\n' > "$MOCK_RUNNING_LEVEL_FILE"
  : > "$MOCK_LOGS_FILE"
  run_trial run --yes-enable --yes-restore
  check_rc_nonzero
  check_out_contains "no DEBUG records"
  check_out_lacks "SUPERSECRET_TOKEN_VALUE"
  check_exists "$STATE"
  check_exists "$OVERRIDE"
  if grep -q '"debug"' "$ENV"; then ok; else bad "env file does not keep the enabled debug level after a verify failure"; fi
  if [[ -r $STATE/state ]] && grep -q '^S_STAGE=enabled$' "$STATE/state"; then ok; else bad "state stage is not enabled after a verify failure"; fi
}

case_already_debug() {
  reset_case
  write_env <<'EOF'
ENERGYMK_TELEGRAM_BOT_TOKEN=SUPERSECRET_TOKEN_VALUE
ENERGYMK_LOG_LEVEL=debug
EOF
  printf 'debug\n' > "$MOCK_RUNNING_LEVEL_FILE"
  write_logs_fixture
  run_trial run --yes-enable --yes-restore
  check_rc 0
  check_out_contains "already debug"
  check_out_lacks "SUPERSECRET_TOKEN_VALUE"
  check_absent "$STATE"
  check_absent "$OVERRIDE"
  check_log_lacks '(^| )tag( |$)'
  check_log_lacks '(^| )up( |$)'
  check_log_has 'exec deploy_bot_1 curl .*readyz'
  check_log_has 'https://192\.168\.122\.119:8443/healthz'
  check_log_has 'https://192\.168\.122\.119:8443/readyz'
}

case_happy_path() {
  reset_case
  write_env <<'EOF'
ENERGYMK_TELEGRAM_BOT_TOKEN=SUPERSECRET_TOKEN_VALUE
ENERGYMK_SESSION_KEY=SECRETSESSIONVALUE
ENERGYMK_LOG_LEVEL="Info"
EOF
  printf 'Info\n' > "$MOCK_RUNNING_LEVEL_FILE"
  write_logs_fixture
  run_trial run --yes-enable --yes-restore
  check_rc 0
  check_out_lacks "SUPERSECRET_TOKEN_VALUE"
  check_log_has '^tag sha256:frozenbot localhost/energymk:rollback-[0-9]{8}T[0-9]{6}Z-[0-9]+-[0-9]+$'
  # podman-compose rejects --project-directory; the script must run the
  # provider from the deploy directory instead.
  check_log_lacks --project-directory

  check_exists "$CASE/snap/env-1"
  if [[ -r $CASE/snap/env-1 ]]; then
    if grep -qx 'ENERGYMK_LOG_LEVEL="debug"' "$CASE/snap/env-1"; then ok; else bad "enable did not preserve quoting on debug value"; fi
    if diff -q <(without_key "$CASE/snap/env-1") <(without_key "$ORIGINAL") >/dev/null; then ok; else bad "enable changed bytes outside ENERGYMK_LOG_LEVEL"; fi
  fi
  if [[ -r $CASE/snap/env-2 ]]; then
    if cmp -s "$CASE/snap/env-2" "$ORIGINAL"; then ok; else bad "restore recreation env is not byte-identical to the original"; fi
  else
    bad "second bot recreation did not snapshot the env file"
  fi
  if cmp -s "$ENV" "$ORIGINAL"; then ok; else bad "restored env file differs from the original"; fi
  check_absent "$STATE"
  check_absent "$OVERRIDE"

  local ups
  ups=$(grep -c ' up .*--no-deps --no-build --pull=never --force-recreate bot' "$MOCK_LOG" || true)
  if [[ ${ups:-0} -eq 2 ]]; then ok; else bad "expected 2 pinned bot recreations, saw ${ups:-0}"; fi
  local restarts
  restarts=$(grep -c '^restart deploy_proxy_1$' "$MOCK_LOG" || true)
  if [[ ${restarts:-0} -eq 2 ]]; then ok; else bad "expected 2 proxy restarts, saw ${restarts:-0}"; fi
}

case_provider_env_file_form() {
  export MOCK_CONFIG_FORM=envfile
  case_happy_path
  unset MOCK_CONFIG_FORM
}

case_absent_entry() {
  reset_case
  write_env <<'EOF'
ENERGYMK_TELEGRAM_BOT_TOKEN=SUPERSECRET_TOKEN_VALUE
ENERGYMK_SESSION_KEY=SECRETSESSIONVALUE
EOF
  rm -f -- "$MOCK_RUNNING_LEVEL_FILE"
  write_logs_fixture
  export MOCK_CONFIG_FORM=list
  run_trial run --yes-enable --yes-restore
  unset MOCK_CONFIG_FORM
  check_rc 0
  check_out_lacks "SUPERSECRET_TOKEN_VALUE"

  check_exists "$CASE/snap/env-1"
  if [[ -r $CASE/snap/env-1 ]]; then
    local n
    n=$(count_key_lines "$CASE/snap/env-1")
    if [[ $n -eq 1 ]]; then ok; else bad "enable appended $n level lines (expected 1)"; fi
    if grep -qx 'ENERGYMK_LOG_LEVEL=debug' "$CASE/snap/env-1"; then ok; else bad "appended line is not ENERGYMK_LOG_LEVEL=debug"; fi
    if diff -q <(without_key "$CASE/snap/env-1") <(without_key "$ORIGINAL") >/dev/null; then ok; else bad "enable changed bytes outside ENERGYMK_LOG_LEVEL"; fi
  fi
  if cmp -s "$ENV" "$ORIGINAL"; then ok; else bad "restore did not return to exact original bytes without the key"; fi
  if [[ "$(count_key_lines "$ENV")" -eq 0 ]]; then ok; else bad "restore did not remove the appended line"; fi
  check_absent "$STATE"
  check_absent "$OVERRIDE"
}

case_duplicate_entry() {
  reset_case
  write_env <<'EOF'
ENERGYMK_TELEGRAM_BOT_TOKEN=SUPERSECRET_TOKEN_VALUE
ENERGYMK_LOG_LEVEL=info
ENERGYMK_LOG_LEVEL=info
EOF
  printf 'info\n' > "$MOCK_RUNNING_LEVEL_FILE"
  run_trial run --yes-enable --yes-restore
  check_rc_nonzero
  check_out_contains "duplicate"
  check_absent "$STATE"
  check_absent "$OVERRIDE"
  check_log_lacks '(^| )tag( |$)'
  check_log_lacks '(^| )up( |$)'
}

case_failure_after_recreation() {
  reset_case
  write_env <<'EOF'
ENERGYMK_TELEGRAM_BOT_TOKEN=SUPERSECRET_TOKEN_VALUE
ENERGYMK_LOG_LEVEL="Info"
EOF
  printf 'Info\n' > "$MOCK_RUNNING_LEVEL_FILE"
  export MOCK_AFTER_UP_HEALTH=starting
  run_trial run --yes-enable --yes-restore
  unset MOCK_AFTER_UP_HEALTH
  check_rc_nonzero
  check_out_contains "restore"
  check_out_lacks "SUPERSECRET_TOKEN_VALUE"
  if grep -q '"debug"' "$ENV"; then ok; else bad "env file does not keep the enabled debug level after failure"; fi
  check_exists "$STATE"
  check_exists "$OVERRIDE"
  if [[ -r $STATE/state ]] && grep -q '^S_STAGE=enabled$' "$STATE/state"; then ok; else bad "state stage is not enabled after a post-recreation failure"; fi
  if [[ "$(cat "$MOCK_UP_COUNT_FILE")" -eq 1 ]]; then ok; else bad "expected exactly one bot recreation attempt"; fi
  check_log_has '(^| )tag( |$)'
}

case_no_forbidden_commands() {
  reset_case
  write_env <<'EOF'
ENERGYMK_TELEGRAM_BOT_TOKEN=SUPERSECRET_TOKEN_VALUE
ENERGYMK_LOG_LEVEL="Info"
EOF
  printf 'Info\n' > "$MOCK_RUNNING_LEVEL_FILE"
  write_logs_fixture
  run_trial run --yes-enable --yes-restore
  check_rc 0
  check_log_lacks '(^| )build( |$)'
  check_log_lacks '(^| )pull( |$)'
  check_log_lacks 'restart deploy_bot_1'
  check_log_lacks '(^| )-k( |$)'
  # Every start must go through the protected pinned-image override with no
  # build or pull, and must never use the mutable tag.
  local bad_start=0 line starts=0
  while IFS= read -r line; do
    [[ $line == *' up '* ]] || continue
    [[ $line == *'--help'* ]] && continue
    starts=$((starts + 1))
    if [[ $line == *'localhost/energymk:latest'* ]]; then bad_start=1; fi
    if [[ $line != *'--pull=never'* || $line != *'--no-build'* ]]; then bad_start=1; fi
    if [[ $line != *"$OVERRIDE"* ]]; then bad_start=1; fi
  done < "$MOCK_LOG"
  if [[ $starts -eq 0 ]]; then bad_start=1; fi
  if grep -Eq '(^| )tag( |$)' "$MOCK_LOG"; then ok; else bad_start=1; fi
  if [[ $bad_start -eq 0 ]]; then ok; else bad "a bot start used a mutable reference or omitted the pinned override/flags"; fi
}
case_state_dir_trust() {
  reset_case
  write_env <<'EOF'
ENERGYMK_TELEGRAM_BOT_TOKEN=SUPERSECRET_TOKEN_VALUE
ENERGYMK_LOG_LEVEL=info
EOF
  printf 'info\n' > "$MOCK_RUNNING_LEVEL_FILE"

  mkdir -p "$STATE"
  chmod 0755 "$STATE"
  run_trial status
  check_rc_nonzero
  check_out_contains "permissions"
  check_exists "$STATE"
  rm -rf -- "$STATE"

  mkdir -p "$STATE"
  chmod 0700 "$STATE"
  printf 'S_STAGE=enabled\n' > "$STATE/state"
  chmod 0644 "$STATE/state"
  run_trial status
  check_rc_nonzero
  check_out_contains "0600"
  check_out_lacks "stage:      enabled"
  check_exists "$STATE/state"
}

case_state_dir_symlink() {
  reset_case
  write_env <<'EOF'
ENERGYMK_LOG_LEVEL=info
EOF
  printf 'info\n' > "$MOCK_RUNNING_LEVEL_FILE"
  mkdir -p "$CASE/realstate"
  chmod 0700 "$CASE/realstate"
  ln -s "$CASE/realstate" "$STATE"
  run_trial status
  check_rc_nonzero
  check_out_contains "symbolic link"
  check_exists "$STATE"
  check_exists "$CASE/realstate"
}

case_state_dir_canonical_exclusion() {
  reset_case
  write_env <<'EOF'
ENERGYMK_LOG_LEVEL=info
EOF
  printf 'info\n' > "$MOCK_RUNNING_LEVEL_FILE"
  export MOCK_STATE_DIR="$DEPLOY_DIR/../deploy/../deploy/debug-trial-alias"
  run_trial run --yes-enable --yes-restore
  unset MOCK_STATE_DIR
  check_rc_nonzero
  check_out_contains "outside the repository"
  check_absent "$DEPLOY_DIR/debug-trial-alias"
  check_log_lacks '(^| )tag( |$)'
  check_log_lacks '(^| )up( |$)'
}

case_external_change_before_enable() {
  reset_case
  write_env <<'EOF'
ENERGYMK_TELEGRAM_BOT_TOKEN=SUPERSECRET_TOKEN_VALUE
ENERGYMK_LOG_LEVEL="Info"
EOF
  printf 'Info\n' > "$MOCK_RUNNING_LEVEL_FILE"
  run_trial preflight
  check_rc 0
  printf 'ENERGYMK_UNRELATED=changed\n' >> "$ENV"
  run_trial enable
  check_rc_nonzero
  check_out_contains "changed since preflight"
  if grep -q '"debug"' "$ENV"; then bad "enable changed the env file despite an external change"; else ok; fi
  if grep -qx 'ENERGYMK_UNRELATED=changed' "$ENV"; then ok; else bad "enable did not preserve the external env change"; fi
  if [[ -r $STATE/state ]] && grep -q '^S_STAGE=ready$' "$STATE/state"; then ok; else bad "state stage is not ready after refusing enable"; fi
  check_exists "$OVERRIDE"
  check_log_lacks 'up .*--force-recreate'
}

case_external_change_before_restore() {
  reset_case
  write_env <<'EOF'
ENERGYMK_TELEGRAM_BOT_TOKEN=SUPERSECRET_TOKEN_VALUE
ENERGYMK_LOG_LEVEL="Info"
EOF
  printf 'Info\n' > "$MOCK_RUNNING_LEVEL_FILE"
  run_trial preflight
  check_rc 0
  run_trial enable
  check_rc 0
  printf 'ENERGYMK_UNRELATED=changed\n' >> "$ENV"
  run_trial restore
  check_rc_nonzero
  check_out_contains "outside ENERGYMK_LOG_LEVEL"
  if grep -q '"debug"' "$ENV"; then ok; else bad "restore removed the enabled debug entry before refusing"; fi
  if grep -qx 'ENERGYMK_UNRELATED=changed' "$ENV"; then ok; else bad "restore did not preserve the external env change"; fi
  check_exists "$STATE"
  check_exists "$OVERRIDE"
}

case_invalid_level_withheld() {
  reset_case
  write_env <<'EOF'
ENERGYMK_TELEGRAM_BOT_TOKEN=SUPERSECRET_TOKEN_VALUE
ENERGYMK_LOG_LEVEL=SeCrEtLeAkVaLuE
EOF
  printf 'SeCrEtLeAkVaLuE\n' > "$MOCK_RUNNING_LEVEL_FILE"
  run_trial run --yes-enable --yes-restore
  check_rc_nonzero
  check_out_lacks "SeCrEtLeAkVaLuE"
  check_out_lacks "secretleakvalue"
  check_absent "$STATE"
  check_absent "$OVERRIDE"
  check_log_lacks '(^| )tag( |$)'
  check_log_lacks '(^| )up( |$)'
}

case_pin_collision() {
  reset_case
  write_env <<'EOF'
ENERGYMK_LOG_LEVEL="Info"
EOF
  printf 'Info\n' > "$MOCK_RUNNING_LEVEL_FILE"
  export MOCK_PIN_EXISTS=1
  run_trial preflight
  unset MOCK_PIN_EXISTS
  check_rc_nonzero
  check_out_contains "already exists"
  check_log_lacks '(^| )tag( |$)'
  check_log_lacks '(^| )rmi( |$)'
  check_absent "$STATE"
  check_absent "$OVERRIDE"
}

case_failed_recreation_not_enabled() {
  reset_case
  write_env <<'EOF'
ENERGYMK_TELEGRAM_BOT_TOKEN=SUPERSECRET_TOKEN_VALUE
ENERGYMK_LOG_LEVEL="Info"
EOF
  printf 'Info\n' > "$MOCK_RUNNING_LEVEL_FILE"
  export MOCK_UP_FAIL=1
  run_trial run --yes-enable --yes-restore
  unset MOCK_UP_FAIL
  check_rc_nonzero
  check_out_contains "not recreated"
  check_out_lacks "SUPERSECRET_TOKEN_VALUE"
  if cmp -s "$ENV" "$ORIGINAL"; then ok; else bad "a failed recreation did not restore the exact saved env bytes"; fi
  if [[ -r $STATE/state ]] && grep -q '^S_STAGE=ready$' "$STATE/state"; then ok; else bad "state stage is not ready after a failed recreation"; fi
  check_exists "$OVERRIDE"
  if [[ "$(cat "$MOCK_UP_COUNT_FILE")" -eq 1 ]]; then ok; else bad "expected exactly one failed recreation attempt"; fi
}

case_failed_replacement_keeps_state() {
  reset_case
  write_env <<'EOF'
ENERGYMK_TELEGRAM_BOT_TOKEN=SUPERSECRET_TOKEN_VALUE
ENERGYMK_LOG_LEVEL="Info"
EOF
  printf 'Info\n' > "$MOCK_RUNNING_LEVEL_FILE"
  write_logs_fixture
  export MOCK_UP_FAIL_AFTER_REPLACE=1
  run_trial run --yes-enable --yes-restore
  unset MOCK_UP_FAIL_AFTER_REPLACE
  check_rc_nonzero
  check_out_contains "State kept at"
  check_out_contains "restore"
  check_out_lacks "not recreated"
  if grep -q '"debug"' "$ENV"; then ok; else bad "a replaced-but-stopped bot restored the env instead of keeping debug"; fi
  if [[ -r $STATE/state ]] && grep -q '^S_STAGE=enabled$' "$STATE/state"; then ok; else bad "state stage is not enabled after a replaced-but-stopped bot"; fi
  check_exists "$OVERRIDE"
}

case_recovery_conflict_preserved() {
  reset_case
  write_env <<'EOF'
ENERGYMK_TELEGRAM_BOT_TOKEN=SUPERSECRET_TOKEN_VALUE
ENERGYMK_LOG_LEVEL="Info"
EOF
  printf 'Info\n' > "$MOCK_RUNNING_LEVEL_FILE"
  write_logs_fixture
  local real_perl
  real_perl=$(command -v perl)
  cat > "$CASE/perl-extra" <<EOF
#!/usr/bin/env bash
"$real_perl" "\$@"
last=\${!#}
printf 'ENERGYMK_UNRELATED=changed\n' >> "\$last"
EOF
  chmod +x "$CASE/perl-extra"
  export MOCK_PERL=$CASE/perl-extra
  run_trial run --yes-enable --yes-restore
  unset MOCK_PERL
  check_rc_nonzero
  check_out_contains "leaving it untouched"
  check_out_lacks "SUPERSECRET_TOKEN_VALUE"
  if grep -q '"debug"' "$ENV"; then ok; else bad "recovery conflict lost the applied debug value"; fi
  if grep -qx 'ENERGYMK_UNRELATED=changed' "$ENV"; then ok; else bad "recovery conflict overwrote the unrelated env change"; fi
  if [[ -r $STATE/state ]] && grep -q '^S_STAGE=ready$' "$STATE/state"; then ok; else bad "recovery conflict did not keep a ready retry state"; fi
  check_exists "$OVERRIDE"
}

case_resumed_verify_failure_refreshes() {
  reset_case
  write_env <<'EOF'
ENERGYMK_LOG_LEVEL="Info"
EOF
  printf 'Info\n' > "$MOCK_RUNNING_LEVEL_FILE"
  write_logs_fixture
  run_trial preflight
  check_rc 0
  run_trial enable
  check_rc 0
  : > "$MOCK_LOGS_FILE"
  printf 'starting\n' > "$MOCK_HEALTH_FILE"
  run_trial verify
  check_rc_nonzero
  check_out_contains "no DEBUG records"
  check_exists "$STATE"
  check_exists "$OVERRIDE"
  check_log_has '^restart deploy_proxy_1$'
  check_out_contains "restore"
}

case_log_read_failure_keeps_state() {
  reset_case
  write_env <<'EOF'
ENERGYMK_LOG_LEVEL="Info"
EOF
  printf 'Info\n' > "$MOCK_RUNNING_LEVEL_FILE"
  write_logs_fixture
  run_trial preflight
  check_rc 0
  run_trial enable
  check_rc 0
  export MOCK_LOGS_FAIL=1
  run_trial verify
  check_rc_nonzero
  check_out_contains "could not read bot logs"
  check_exists "$STATE"
  if [[ -r $STATE/state ]] && grep -q '^S_STAGE=enabled$' "$STATE/state"; then ok; else bad "state stage is not enabled after a log-read failure"; fi
  run_trial restore
  check_rc_nonzero
  check_out_contains "could not read bot logs"
  check_exists "$STATE"
  check_exists "$OVERRIDE"
  unset MOCK_LOGS_FAIL
}

case_diagnostic_evidence_required() {
  reset_case
  write_env <<'EOF'
ENERGYMK_LOG_LEVEL="Info"
EOF
  printf 'Info\n' > "$MOCK_RUNNING_LEVEL_FILE"
  printf '{"level":"DEBUG","msg":"ordinary"}\n' > "$MOCK_LOGS_FILE"
  run_trial run --yes-enable --yes-restore
  check_rc_nonzero
  check_out_contains "diagnostic"
  check_out_contains "debug records: 1"
  check_exists "$STATE"
  check_exists "$OVERRIDE"
  if grep -q '"debug"' "$ENV"; then ok; else bad "env file did not keep the enabled debug level"; fi
}

case_existing_debug_requires_diagnostics() {
  reset_case
  write_env <<'EOF'
ENERGYMK_LOG_LEVEL=debug
EOF
  printf 'debug\n' > "$MOCK_RUNNING_LEVEL_FILE"
  printf '{"level":"DEBUG","msg":"ordinary"}\n' > "$MOCK_LOGS_FILE"
  run_trial run --yes-enable --yes-restore
  check_rc_nonzero
  check_out_contains "diagnostic"
  check_absent "$STATE"
  check_absent "$OVERRIDE"
  check_log_lacks '(^| )tag( |$)'
  check_log_lacks '(^| )up( |$)'
}

# The original container can disappear while a failed recreation is in flight.
# That is not the same as "nothing was recreated": the env file may already be
# debug-enabled and the bot may be gone, so the private state must survive for
# explicit recovery instead of being reported as an unmutated retry.
case_failed_recreation_missing_container_keeps_state() {
  reset_case
  write_env <<'EOF'
ENERGYMK_TELEGRAM_BOT_TOKEN=SUPERSECRET_TOKEN_VALUE
ENERGYMK_LOG_LEVEL="Info"
EOF
  printf 'Info\n' > "$MOCK_RUNNING_LEVEL_FILE"
  run_trial preflight
  check_rc 0
  export MOCK_BOT_MISSING=1 MOCK_UP_FAIL=1
  run_trial enable
  unset MOCK_BOT_MISSING MOCK_UP_FAIL
  check_rc_nonzero
  check_out_contains "bot recreation failed"
  check_out_contains "replacement"
  check_out_lacks "not recreated"
  check_out_contains "State kept at"
  check_out_contains "restore"
  if grep -q '"debug"' "$ENV"; then ok; else bad "missing-container failure restored the env although recreation is uncertain"; fi
  if [[ -r $STATE/state ]] && grep -q '^S_STAGE=enabled$' "$STATE/state"; then ok; else bad "state stage is not enabled after a missing-container recreation failure"; fi
  check_exists "$OVERRIDE"

  # Recovery must still work when no old container exists to compare against.
  run_trial restore
  check_rc 0
  if cmp -s "$ENV" "$ORIGINAL"; then ok; else bad "restore did not recover the original env bytes without an old container"; fi
  check_absent "$STATE"
  check_absent "$OVERRIDE"
  check_log_has 'up .*--force-recreate bot'
}

# A changed resolved Compose configuration after preflight must block enable
# before any env mutation, and the recorded signature must be a fingerprint of
# every rendered setting, not just the pinned image.
case_compose_drift_blocks_enable() {
  reset_case
  write_env <<'EOF'
ENERGYMK_TELEGRAM_BOT_TOKEN=SUPERSECRET_TOKEN_VALUE
ENERGYMK_LOG_LEVEL="Info"
EOF
  printf 'Info\n' > "$MOCK_RUNNING_LEVEL_FILE"
  run_trial preflight
  check_rc 0
  export MOCK_CONFIG_DRIFT=1
  run_trial enable
  unset MOCK_CONFIG_DRIFT
  check_rc_nonzero
  check_out_contains "Compose configuration changed since preflight"
  if cmp -s "$ENV" "$ORIGINAL"; then ok; else bad "enable mutated the env file despite Compose drift"; fi
  check_log_lacks 'up .*--force-recreate bot'
  if [[ -r $STATE/state ]] && grep -q '^S_STAGE=ready$' "$STATE/state"; then ok; else bad "state stage is not ready after refusing a drifted configuration"; fi
}

case_compose_drift_blocks_restore() {
  reset_case
  write_env <<'EOF'
ENERGYMK_TELEGRAM_BOT_TOKEN=SUPERSECRET_TOKEN_VALUE
ENERGYMK_LOG_LEVEL="Info"
EOF
  printf 'Info\n' > "$MOCK_RUNNING_LEVEL_FILE"
  write_logs_fixture
  run_trial preflight
  check_rc 0
  run_trial enable
  check_rc 0
  export MOCK_CONFIG_DRIFT=1
  run_trial restore
  unset MOCK_CONFIG_DRIFT
  check_rc_nonzero
  check_out_contains "Compose configuration changed since preflight"
  if grep -q '"debug"' "$ENV"; then ok; else bad "restore reverted the env despite Compose drift"; fi
  check_exists "$STATE"
  check_exists "$OVERRIDE"
}

case_restore_debug_boundary() {
  reset_case
  write_env <<'EOF'
ENERGYMK_LOG_LEVEL="Info"
EOF
  printf 'Info\n' > "$MOCK_RUNNING_LEVEL_FILE"
  write_logs_fixture
  export MOCK_RESTORE_DEBUG=1 MOCK_DATE_BY_UP=1
  run_trial run --yes-enable --yes-restore
  unset MOCK_RESTORE_DEBUG MOCK_DATE_BY_UP
  check_rc_nonzero
  check_out_contains "new DEBUG records"
  check_exists "$STATE"
  check_exists "$OVERRIDE"
}


case_persistent_debug_baseline_refused() {
  reset_case
  write_env <<'EOF'
ENERGYMK_LOG_LEVEL=debug
ENERGYMK_LOG_FORMAT=json
EOF
  printf 'debug\n' > "$MOCK_RUNNING_LEVEL_FILE"
  printf 'json\n' > "$MOCK_RUNNING_FORMAT_FILE"
  echo journald > "$MOCK_LOG_DRIVER_FILE"
  write_logs_fixture
  run_trial run --yes-enable --yes-restore
  check_rc_nonzero
  check_out_contains "journald"
  check_absent "$STATE"
  check_absent "$OVERRIDE"
  check_log_lacks '(^| )tag( |$)'
  check_log_lacks '(^| )up( |$)'
  if cmp -s "$ENV" "$ORIGINAL"; then ok; else bad "refused persistent baseline mutated the env file"; fi
}

case_conflicting_format_refused() {
  reset_case
  write_env <<'EOF'
ENERGYMK_TELEGRAM_BOT_TOKEN=SUPERSECRET_TOKEN_VALUE
ENERGYMK_LOG_LEVEL=Info
ENERGYMK_LOG_FORMAT=text
EOF
  printf 'Info\n' > "$MOCK_RUNNING_LEVEL_FILE"
  printf 'text\n' > "$MOCK_RUNNING_FORMAT_FILE"
  write_logs_fixture
  run_trial run --yes-enable --yes-restore
  check_rc_nonzero
  check_out_contains "JSON"
  check_absent "$STATE"
  check_absent "$OVERRIDE"
  check_log_lacks '(^| )tag( |$)'
  check_log_lacks '(^| )up( |$)'
  if cmp -s "$ENV" "$ORIGINAL"; then ok; else bad "refused format trial did not preserve the env bytes exactly"; fi
}

case_pending_restore_state_preserved() {
  reset_case
  write_env <<'EOF'
ENERGYMK_TELEGRAM_BOT_TOKEN=SUPERSECRET_TOKEN_VALUE
ENERGYMK_LOG_LEVEL=debug
ENERGYMK_LOG_FORMAT=json
EOF
  printf 'debug\n' > "$MOCK_RUNNING_LEVEL_FILE"
  mkdir -p "$STATE"
  chmod 0700 "$STATE"
  printf 'S_STAGE=enabled\nS_SAVED=%q\nS_HAS_KEY=0\n' "$STATE/env.saved" > "$STATE/state"
  chmod 0600 "$STATE/state"
  cp -p "$ORIGINAL" "$STATE/env.saved"
  before=$(sha256sum "$STATE/state" "$STATE/env.saved" | sha256sum)
  run_trial run --yes-enable --yes-restore
  check_rc_nonzero
  check_out_contains "pending trial restore state"
  check_log_lacks '(^| )tag( |$)'
  check_log_lacks '(^| )up( |$)'
  if [[ $(sha256sum "$STATE/state" "$STATE/env.saved" | sha256sum) == "$before" ]]; then
    ok
  else
    bad "pending recovery evidence changed during refusal"
  fi
  run_trial status
  check_rc 0
  check_out_contains "stage:      enabled"
}

run_case() {
  local name=$1 fn=$2
  CASE_OK=1
  printf 'CASE: %s\n' "$name"
  "$fn"
  if [[ $CASE_OK -eq 1 ]]; then
    printf 'PASS: %s\n' "$name"
    PASSED=$((PASSED + 1))
  else
    printf 'FAIL: %s\n' "$name"
    FAILED=$((FAILED + 1))
  fi
  if [[ -n $CASE && -d $CASE ]]; then rm -rf -- "$CASE"; fi
  CASE=
}

printf 'Offline debug trial test harness\n'
run_case "syntax and help" case_syntax_and_help
run_case "level drift stops before mutation" case_drift
run_case "already debug creates no trial state" case_already_debug
run_case "drift with running debug stops before already-debug" case_drift_with_running_debug
run_case "zero debug records fail verification and keep restartable state" case_no_debug_records
run_case "happy path enable and restore" case_happy_path
run_case "provider env_file form resolves the same level" case_provider_env_file_form
run_case "absent entry append and removal" case_absent_entry
run_case "duplicate entry rejected" case_duplicate_entry
run_case "failure after recreation keeps restartable state" case_failure_after_recreation
run_case "no build, pull, bot restart, -k, or latest start" case_no_forbidden_commands
run_case "state directory trust checks" case_state_dir_trust
run_case "state directory symlink refused" case_state_dir_symlink
run_case "canonical state path exclusion" case_state_dir_canonical_exclusion
run_case "external env change before enable is preserved" case_external_change_before_enable
run_case "external env change before restore is preserved" case_external_change_before_restore
run_case "invalid level value is withheld" case_invalid_level_withheld
run_case "pin tag collision refused" case_pin_collision
run_case "failed recreation is not treated as enabled" case_failed_recreation_not_enabled
run_case "replaced-but-stopped bot keeps enabled state" case_failed_replacement_keeps_state
run_case "recovery conflict preserves unrelated env change" case_recovery_conflict_preserved
run_case "resumed verify failure refreshes proxy and hints restore" case_resumed_verify_failure_refreshes
run_case "log read failure keeps private state" case_log_read_failure_keeps_state
run_case "verification requires diagnostic evidence" case_diagnostic_evidence_required
run_case "already-debug requires diagnostic evidence" case_existing_debug_requires_diagnostics
run_case "failed recreation with a missing container keeps recovery state" case_failed_recreation_missing_container_keeps_state
run_case "compose drift blocks enable" case_compose_drift_blocks_enable
run_case "compose drift blocks restore" case_compose_drift_blocks_restore
run_case "restore captures boundary before recreation" case_restore_debug_boundary
run_case "persistent journald DEBUG baseline refused" case_persistent_debug_baseline_refused
run_case "conflicting log format refused before mutation" case_conflicting_format_refused
run_case "pending restore state preserved on refusal" case_pending_restore_state_preserved

printf '\n%d passed, %d failed\n' "$PASSED" "$FAILED"
[[ $FAILED -eq 0 ]]
