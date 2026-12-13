#!/usr/bin/env bash
# Shared helpers for the notification-decisions-auditable guarded rollout.
# Sourced by the six operator stages; never executed directly.
#
# Paths default to the real deployment. The only relocation mechanism is
# ENERGYMK_ROLLOUT_SANDBOX, which must be a real directory under
# /tmp/energymk-rollout-*; it exists so deploy/tools/notification-rollout-stage-test.sh
# can exercise the guards without touching live images, services, or the database.
# Never set it for a real rollout.

[ "${BASH_SOURCE[0]}" != "$0" ] || {
  echo "lib.sh is a sourced library, not a script" >&2
  exit 2
}

export LC_ALL=C LANG=C
umask 077

# ---------------------------------------------------------------------------
# Logging: timestamp + level + component + request id on every record.
# No log file is written; output is bounded to the operator terminal.
# ---------------------------------------------------------------------------
STAGE_COMPONENT=${STAGE_COMPONENT:-rollout}
STAGE_REQUEST_ID=${ENERGYMK_STAGE_REQUEST_ID:-"$(date -u +%Y%m%dT%H%M%SZ)-$$"}
ROLLOUT_LOG_LEVEL=${ENERGYMK_STAGE_LOG_LEVEL:-info}

log_level_num() {
  case $1 in
    debug) printf '1' ;;
    info) printf '2' ;;
    warn) printf '3' ;;
    error) printf '4' ;;
    *) printf '2' ;;
  esac
}

log_event() { # level message...
  local level=$1
  shift
  [ "$(log_level_num "$level")" -ge "$(log_level_num "$ROLLOUT_LOG_LEVEL")" ] || return 0
  printf '%s level=%-5s component=%s request_id=%s %s\n' \
    "$(date -u +%Y-%m-%dT%H:%M:%SZ)" "$level" "$STAGE_COMPONENT" "$STAGE_REQUEST_ID" "$*"
}
log_debug() { log_event debug "$*"; }
log_info() { log_event info "$*"; }
log_warn() { log_event warn "$*"; }
log_error() { log_event error "$*"; }

fail() {
  log_error "$*"
  echo
  echo "STOP: $*"
  echo "Nothing further was executed."
  exit 1
}
step() {
  log_info "step=$*"
  printf '\n== %s\n' "$*"
}
log() { printf '%s\n' "$*"; }
q() { printf '%q' "$1"; }

require_cmd() {
  command -v "$1" >/dev/null 2>&1 || fail "required command not found: $1"
}

# ---------------------------------------------------------------------------
# Paths and sandbox redirection
# ---------------------------------------------------------------------------
SCRIPT_DIR=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)

SANDBOX_MODE=0
SANDBOX=
if [ -n "${ENERGYMK_ROLLOUT_SANDBOX:-}" ]; then
  SANDBOX=$ENERGYMK_ROLLOUT_SANDBOX
  case $SANDBOX in
    /tmp/energymk-rollout-*) ;;
    *) echo "REFUSING: ENERGYMK_ROLLOUT_SANDBOX must be under /tmp/energymk-rollout-*" >&2; exit 2 ;;
  esac
  [ -d "$SANDBOX" ] && [ ! -L "$SANDBOX" ] || {
    echo "REFUSING: ENERGYMK_ROLLOUT_SANDBOX is not a real directory: $SANDBOX" >&2
    exit 2
  }
  [ "$(stat -c '%u' "$SANDBOX")" = "$(id -u)" ] || {
    echo "REFUSING: ENERGYMK_ROLLOUT_SANDBOX must be owned by the current user" >&2
    exit 2
  }
  SANDBOX_MODE=1
fi

if [ "$SANDBOX_MODE" -eq 1 ]; then
  REPO=$SANDBOX/repo
  WORK=$SANDBOX/work
  DEPLOY=$REPO/deploy
  ENV_FILE=$SANDBOX/etc/env
  TLS_DIR=$SANDBOX/etc/tls
  DATA_DIR=$SANDBOX/data
  BACKUP_ROOT=$SANDBOX/backups
  TLS_CA=$SANDBOX/etc/ca.pem
  ENDPOINT=https://127.0.0.1:8443
  log_warn "TEST SANDBOX MODE: paths redirected under $SANDBOX; no live resource may be touched"
else
  REPO=/home/default/projects/energy-mk
  WORK=$SCRIPT_DIR
  DEPLOY=$REPO/deploy
  ENV_FILE=/opt/deploy/energy-mk/.env
  TLS_DIR=/opt/deploy/energy-mk/tls
  DATA_DIR=/opt/deploy/energy-mk/data
  BACKUP_ROOT=/opt/deploy/energy-mk/backups
  TLS_CA=${ENERGYMK_STAGE_TLS_CA:-$HOME/.local/share/mkcert/rootCA.pem}
  ENDPOINT=${ENERGYMK_STAGE_ENDPOINT:-https://192.168.122.119:8443}
fi
STATE=$WORK/state
MIG_DIR=$REPO/internal/store/migrations

# Deployment constants.
PROJECT=deploy
BOT=deploy_bot_1
PROXY=deploy_proxy_1
BOT_IMAGE_REF=localhost/energymk:latest
PROXY_IMAGE_REF=localhost/energymk-proxy:1.27.5
SOURCE_POLICY_EXPECTED=official-miyinvertor

# Live ledger before this rollout and candidate ledger after it.
EXPECTED_LIVE_LEDGER_COUNT=17
EXPECTED_LIVE_LEDGER_HIGHEST=017_source_fetch_history.sql
EXPECTED_CANDIDATE_COUNT=21
EXPECTED_CANDIDATE_HIGHEST=021_digest_no_net_changes.sql
# Tables introduced by migrations 018-020 and absent from the live 001-017 DB.
NOTIFICATION_TABLES=(
  notification_reason_catalogue
  notification_suppressions
  notification_suppression_totals
  notification_suppression_profile_counts
  notification_suppression_day_counts
  notification_qualified_aggregates
)

# Scratch state removed by rollout_cleanup.
TIE=
TMP_DIR=
STAGE_TMP=

rollout_cleanup() {
  local rc=$?
  if [ -n "$TIE" ]; then
    podman rm -f "$TIE" >/dev/null 2>&1 || true
  fi
  local d
  for d in "$TMP_DIR" "$STAGE_TMP" "$LIVE_COPY"; do
    if [ -n "$d" ] && [ -d "$d" ]; then
      priv rm -rf -- "$d" >/dev/null 2>&1 || true
    fi
  done
  return $rc
}
LIVE_COPY=

# ---------------------------------------------------------------------------
# Privilege wrapper: live rollout uses passwordless sudo; the sandbox runs as
# the invoking user against files it owns.
# ---------------------------------------------------------------------------
if [ "$SANDBOX_MODE" -eq 1 ]; then
  priv() { "$@"; }
  priv_test() { test "$@"; }
else
  priv() { sudo -n "$@"; }
  priv_test() { sudo -n test "$@"; }
fi

require_not_root() {
  [ "$EUID" -ne 0 ] || fail "run as the deployment user, not root"
}
require_privilege() {
  if [ "$SANDBOX_MODE" -eq 0 ]; then
    sudo -n true 2>/dev/null || fail "passwordless sudo is required for this stage"
  fi
}

# ---------------------------------------------------------------------------
# Shared state: mode 0700 directory, mode 0600 files, %q-quoted values.
# ---------------------------------------------------------------------------
require_state_dir() {
  [ -d "$STATE" ] || fail "missing state directory: $STATE (run stage-01 first)"
  [ ! -L "$STATE" ] || fail "state path is a symlink: $STATE"
  [ "$(stat -c '%u:%a' "$STATE")" = "$(id -u):700" ] ||
    fail "state directory must be owned by $(id -u) with mode 0700: $STATE"
}

load_state() {
  local f=$1
  [ -f "$f" ] || fail "missing state file: $f (run the earlier stage first)"
  [ ! -L "$f" ] || fail "state file is a symlink: $f"
  [ "$(stat -c '%u:%a' "$f")" = "$(id -u):600" ] ||
    fail "state file must be owned by $(id -u) with mode 0600: $f"
  # shellcheck disable=SC1090
  set -a
  . "$f"
  set +a
}
# Optional variant for resume markers: absent means "not present", not an error.
load_optional_state() {
  [ -e "$1" ] || return 1
  load_state "$1"
  return 0
}

save_state() {
  local dest=$1
  shift
  local tmp dir
  tmp=$(mktemp "$STATE/.tmp.XXXXXX") || fail "cannot create a temporary state file"
  if ! printf '%s\n' "$@" >"$tmp"; then
    rm -f -- "$tmp"
    fail "cannot write a temporary state file"
  fi
  if ! chmod 600 "$tmp"; then
    rm -f -- "$tmp"
    fail "cannot set the temporary state file mode"
  fi
  # The state file gates promotion and start, so its content, inode metadata,
  # and the replacing directory entry must be durable before the caller acts.
  # sync(1) with a path fsyncs that descriptor; any failure is fatal.
  if ! sync -- "$tmp"; then
    rm -f -- "$tmp"
    fail "cannot fsync the temporary state file $tmp; refusing to treat unpersisted state as durable"
  fi
  if ! mv -f "$tmp" "$dest"; then
    rm -f -- "$tmp"
    fail "cannot replace $dest"
  fi
  dir=$(dirname -- "$dest")
  if ! sync -- "$dir"; then
    fail "cannot fsync the state directory $dir after replacing $dest; refusing to treat unpersisted state as durable"
  fi
}

refuse_existing_state() {
  [ ! -e "$1" ] ||
    fail "state already exists: $1 (this workdir has been used; use a fresh copy of the rollout scripts)"
}

# ---------------------------------------------------------------------------
# Fingerprints and deployment inspection
# ---------------------------------------------------------------------------
container_running() { [ "$(podman inspect --format '{{.State.Running}}' "$1" 2>/dev/null)" = true ]; }
container_status() { podman inspect --format '{{.State.Status}}' "$1" 2>/dev/null; }
container_id() { podman inspect --format '{{.Id}}' "$1" 2>/dev/null; }
container_image_id() { podman inspect --format '{{.Image}}' "$1" 2>/dev/null; }
image_id() { podman image inspect --format '{{.Id}}' "$1" 2>/dev/null; }
container_label() {
  podman inspect --format "{{index .Config.Labels \"$2\"}}" "$1" 2>/dev/null
}
container_ip() {
  podman inspect --format '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}' "$1" 2>/dev/null
}
container_env() {
  podman inspect --format '{{range .Config.Env}}{{println .}}{{end}}' "$1" 2>/dev/null
}
container_mounts() {
  podman inspect --format '{{range .Mounts}}{{.Source}}{{"\n"}}{{end}}' "$1" 2>/dev/null
}

free_bytes() { df -P -B1 -- "$1" | awk 'NR==2 {print $4}'; }

tls_digest() {
  (cd "$TLS_DIR" && find . -maxdepth 1 -type f -print0 |
    sort -z | xargs -0 -r sha256sum | sha256sum | awk '{print $1}')
}

source_policy() {
  awk -F= '$1=="ENERGYMK_SCHEDULE_SOURCE"{print substr($0, index($0,"=")+1)}' "$ENV_FILE"
}

source_policy_count() {
  awk -F= '$1=="ENERGYMK_SCHEDULE_SOURCE"{n++} END{print n+0}' "$ENV_FILE"
}

digest() {
  (cd "$REPO" && find Dockerfile .dockerignore go.mod go.sum cmd internal -type f -print0 |
    sort -z | xargs -0 -r sha256sum | sha256sum | awk '{print $1}')
}

migration_set_sha() {
  (cd "$MIG_DIR" && find . -maxdepth 1 -name '*.sql' -type f -print0 |
    sort -z | xargs -0 -r sha256sum | sha256sum | awk '{print $1}')
}

compose_do() {
  # podman-compose has no --project-directory flag; run it from deploy/.
  (cd "$DEPLOY" && podman compose -p "$PROJECT" --env-file "$ENV_FILE" "$@")
}

check_env_and_tls() { # expected-env expected-tls
  local env_now tls_now
  env_now=$(sha256sum "$ENV_FILE" | awk '{print $1}') || fail "cannot hash the env file"
  [ "$env_now" = "$1" ] || fail "the env file changed since stage 01; stop and re-baseline"
  tls_now=$(tls_digest) || fail "cannot hash the TLS file set"
  [ "$tls_now" = "$2" ] || fail "the TLS file set changed since stage 01; stop and re-baseline"
}

check_source_policy() {
  local count value
  count=$(source_policy_count) || fail "cannot read the source policy line"
  [ "$count" = 1 ] || fail "expected exactly one ENERGYMK_SCHEDULE_SOURCE line, found $count"
  value=$(source_policy) || fail "cannot read the source policy value"
  [ "$value" = "$SOURCE_POLICY_EXPECTED" ] ||
    fail "source policy is '$value', expected '$SOURCE_POLICY_EXPECTED'; this rollout does not edit the env file"
  printf '%s' "$value"
}

# ---------------------------------------------------------------------------
# Migration ledgers
# ---------------------------------------------------------------------------
list_repo_migrations() { (cd "$MIG_DIR" && printf '%s\n' *.sql | sort); }

require_candidate_ledger_files() {
  local count highest
  [ -d "$MIG_DIR" ] || fail "missing migrations directory: $MIG_DIR"
  count=$(list_repo_migrations | wc -l | tr -d ' ')
  [ "$count" -eq "$EXPECTED_CANDIDATE_COUNT" ] ||
    fail "repository holds $count migrations, expected exactly $EXPECTED_CANDIDATE_COUNT"
  highest=$(list_repo_migrations | tail -n 1)
  [ "$highest" = "$EXPECTED_CANDIDATE_HIGHEST" ] ||
    fail "repository migrations end at '$highest', expected $EXPECTED_CANDIDATE_HIGHEST"
}

# Exact embedded name->body mapping proof. deploy/tools/migration-manifest
# reads the //go:embed file table from the stripped ELF binary and hashes
# exactly the stored bytes for each embedded name; it compares those hashes
# with the repository .sql files of the same base name. It never executes the
# binary or opens a database. The Python verifier below is only supplementary:
# it proves the name set, the count, and verbatim body presence, but it cannot
# prove which body belongs to which name, so its exit status is never the
# mapping proof.
MANIFEST_TOOL_DIR=$DEPLOY/tools/migration-manifest
MANIFEST_CHECKER=
MANIFEST_SOURCE_SHA256=
MANIFEST_CHECKER_SHA256=

# Hash the complete helper source tree (every regular file, sorted relative
# path + per-file sha256), not just main.go: a nested or extra source file must
# change the digest and therefore block a build whose source changed under it.
migration_manifest_source_sha() {
  local dir=$MANIFEST_TOOL_DIR files
  [ -d "$dir" ] || return 1
  files=$(cd "$dir" && find . -type f -print0 | LC_ALL=C sort -z | xargs -0 -r sha256sum --) ||
    return 1
  [ -n "$files" ] || return 1
  printf '%s\n' "$files" | sha256sum | awk '{print $1}'
}

# Build the trusted helper into a private fresh directory with the repository's
# established pattern (see deploy/update-bot.sh build_migration_helper).
build_migration_manifest_checker() { # destination directory
  local dest=$1 required current after
  [ -f "$MANIFEST_TOOL_DIR/main.go" ] ||
    fail "trusted migration manifest helper source is missing: $MANIFEST_TOOL_DIR/main.go"
  [ -d "$dest" ] || mkdir -p -- "$dest" || fail "cannot create the private helper directory: $dest"
  MANIFEST_SOURCE_SHA256=$(migration_manifest_source_sha) ||
    fail "cannot hash the migration manifest helper source"
  [ -n "$MANIFEST_SOURCE_SHA256" ] || fail "empty migration manifest helper source digest"
  require_cmd go
  required=$(awk '$1=="go" {print $2; exit}' "$REPO/go.mod")
  current=$(GOTOOLCHAIN=local go env GOVERSION 2>/dev/null) ||
    fail "cannot query the local Go toolchain version"
  current=${current#go}
  current=${current%% *}
  [ -n "$required" ] && [ -n "$current" ] ||
    fail "cannot determine the required or local Go version"
  printf '%s\n%s\n' "$required" "$current" | sort -V -C ||
    fail "local Go $current is older than the module requirement $required"
  MANIFEST_CHECKER=$dest/migration-manifest
  (cd "$REPO" && GOTOOLCHAIN=local CGO_ENABLED=0 go build -trimpath -buildvcs=false -o "$MANIFEST_CHECKER" ./deploy/tools/migration-manifest) ||
    fail "could not build the trusted migration manifest helper with the local Go toolchain"
  [ -x "$MANIFEST_CHECKER" ] || fail "the built migration manifest helper is not executable"
  MANIFEST_CHECKER_SHA256=$(sha256sum -- "$MANIFEST_CHECKER" | awk '{print $1}') ||
    fail "cannot hash the built migration manifest helper"
  [ -n "$MANIFEST_CHECKER_SHA256" ] || fail "empty migration manifest helper binary digest"
  after=$(migration_manifest_source_sha) ||
    fail "cannot re-hash the migration manifest helper source"
  [ "$after" = "$MANIFEST_SOURCE_SHA256" ] ||
    fail "the migration manifest helper source changed while it was built ($after vs $MANIFEST_SOURCE_SHA256)"
  log_info "manifest helper built from deploy/tools/migration-manifest ($(migration_manifest_source_file_count) source files): source tree sha256 $MANIFEST_SOURCE_SHA256, binary sha256 $MANIFEST_CHECKER_SHA256"
}

run_migration_manifest_check() { # binary migration-dir label
  local binary=$1 dir=$2 label=$3 now
  [ -n "$MANIFEST_CHECKER" ] && [ -x "$MANIFEST_CHECKER" ] ||
    fail "the migration manifest helper was not built; refusing $label verification"
  now=$(sha256sum -- "$MANIFEST_CHECKER" | awk '{print $1}') ||
    fail "cannot re-hash the migration manifest helper"
  [ "$now" = "$MANIFEST_CHECKER_SHA256" ] ||
    fail "the migration manifest helper binary changed after its digest was recorded ($now vs $MANIFEST_CHECKER_SHA256)"
  "$MANIFEST_CHECKER" -check "$dir" "$binary" ||
    fail "$label migration manifest does not exactly match the embedded name->body table for $dir"
  now=$(migration_manifest_source_sha) ||
    fail "cannot re-hash the migration manifest helper source"
  [ "$now" = "$MANIFEST_SOURCE_SHA256" ] ||
    fail "the migration manifest helper source changed during verification ($now vs $MANIFEST_SOURCE_SHA256)"
}

migration_manifest_source_file_count() {
  (cd "$MANIFEST_TOOL_DIR" && find . -type f -print0 | tr -cd '\0' | wc -c | tr -d ' ')
}

verify_embedded_migrations() { # binary expected-count [migration-dir] [scratch-dir]
  local verifier=$DEPLOY/tools/verify_embedded_migrations.py
  local binary=$1 expected=$2 dir=${3:-$MIG_DIR} scratch=${4:-${TMP_DIR:-}}
  [ -f "$verifier" ] || fail "supplementary migration verifier is missing: $verifier"
  [ -d "$dir" ] || fail "migration directory is missing: $dir"
  [ -n "$scratch" ] && [ -d "$scratch" ] ||
    fail "no private scratch directory for the exact migration manifest helper"
  require_cmd python3
  # Supplementary only: name set, count, and verbatim body presence.
  python3 "$verifier" --binary "$binary" --migration-dir "$dir" --expected-count "$expected" ||
    fail "the binary does not embed exactly $expected migrations from $dir; the supplementary name/count check rejected it"
  # Proof of association: exact embedded name->body hashes.
  build_migration_manifest_checker "$scratch/migration-manifest"
  run_migration_manifest_check "$binary" "$dir" "binary"
  log_info "exact embedded name->body mapping verified for $expected migrations in $dir"
}
# Build a private directory holding only the pre-018 repository migrations so
# the shared verifier can prove a binary embeds exactly the 001-017 ledger.
prepare_live_migration_dir() { # destination directory
  local dest=$1 f count highest
  mkdir -p -- "$dest" || fail "cannot create the live migration subset directory: $dest"
  while IFS= read -r f; do
    [ -f "$MIG_DIR/$f" ] || fail "repository migration is missing: $f"
    cp -- "$MIG_DIR/$f" "$dest/$f" || fail "cannot copy $f into the live migration subset"
  done < <(list_repo_migrations | grep -E '^0(0[1-9]|1[0-7])_')
  count=$(find "$dest" -maxdepth 1 -type f -name '*.sql' | wc -l | tr -d ' ')
  [ "$count" -eq "$EXPECTED_LIVE_LEDGER_COUNT" ] ||
    fail "the live migration subset holds $count files, expected $EXPECTED_LIVE_LEDGER_COUNT"
  highest=$(find "$dest" -maxdepth 1 -type f -name '*.sql' -printf '%f\n' | sort | tail -n 1)
  [ "$highest" = "$EXPECTED_LIVE_LEDGER_HIGHEST" ] ||
    fail "the live migration subset ends at '$highest', expected $EXPECTED_LIVE_LEDGER_HIGHEST"
}
# Prove the currently running bot binary embeds exactly 001-017 and a fresh,
# private copy of the live database passes quick_check with exactly that
# ledger. Read-only: the live database file is copied, never opened in place.
verify_running_live_baseline() { # scratch directory
  local scratch=$1 subset bin db expected quick count
  [ -d "$scratch" ] || fail "baseline scratch directory is missing: $scratch"
  subset=$scratch/live-migrations
  prepare_live_migration_dir "$subset"
  bin=$scratch/running-bot
  extract_image_binary "$BOT_IMAGE_ID" "$bin"
  verify_embedded_migrations "$bin" "$EXPECTED_LIVE_LEDGER_COUNT" "$subset" "$scratch"
  expected=$scratch/live-expected
  (cd "$subset" && find . -maxdepth 1 -name '*.sql' -printf '%f\n' | sort) >"$expected" ||
    fail "cannot list the expected live ledger"
  refresh_live_copy || fail "cannot take a fresh integrity-checked copy of the running database"
  db=$LIVE_COPY/energy.db
  quick=$(timeout 300 sqlite3 -batch -bail "$db" 'PRAGMA quick_check;') ||
    fail "PRAGMA quick_check failed on the fresh live database copy"
  [ "$quick" = ok ] || fail "PRAGMA quick_check returned: $quick"
  sqlite3 -batch -bail "$db" 'SELECT version FROM schema_migrations ORDER BY version;' \
    >"$scratch/live-versions.txt" || fail "cannot read the running migration ledger"
  diff -u "$expected" "$scratch/live-versions.txt" ||
    fail "the running database ledger is not exactly 001-017; stop and re-baseline before any stop"
  count=$(timeout 300 sqlite3 -batch -bail "$db" 'SELECT COUNT(*) FROM schema_migrations;') ||
    fail "cannot count the running migration ledger"
  [ "$count" = "$EXPECTED_LIVE_LEDGER_COUNT" ] ||
    fail "the running ledger count is $count, expected $EXPECTED_LIVE_LEDGER_COUNT"
  priv rm -rf -- "$LIVE_COPY" >/dev/null 2>&1 || true
  LIVE_COPY=
  log_info "running baseline verified: binary embeds 001-017; fresh DB copy quick_check=ok ledger=$count"
}

extract_image_binary() { # image-ref destination
  local ref=$1 dest=$2 name
  name="energymk-rollout-tie-$STAGE_REQUEST_ID"
  if podman container exists "$name" >/dev/null 2>&1; then
    fail "disposable container $name already exists"
  fi
  podman create --name "$name" "$ref" >/dev/null || fail "cannot create a disposable container from $ref"
  # Register only the container this invocation created, so the EXIT trap can
  # never remove a pre-existing container that merely shares the name.
  TIE=$name
  podman cp "$TIE:/usr/local/bin/bot" "$dest" >/dev/null || fail "cannot copy the bot binary from $ref"
  podman rm -f "$TIE" >/dev/null || fail "cannot remove the disposable container"
  TIE=
  [ -s "$dest" ] || fail "the extracted bot binary is empty"
}

# ---------------------------------------------------------------------------
# Readiness
# ---------------------------------------------------------------------------
READY_TIMEOUT=150
if [ "$SANDBOX_MODE" -eq 1 ]; then
  READY_TIMEOUT=${ENERGYMK_STAGE_READY_TIMEOUT:-3}
fi

wait_ready() { # container timeout-seconds; sets READY_BODY
  local c=$1 timeout_s=$2 deadline probe body
  deadline=$((SECONDS + timeout_s))
  READY_BODY=
  while :; do
    [ "$((deadline - SECONDS))" -gt 0 ] ||
      fail "$c /readyz did not become ready within ${timeout_s}s; last response: ${READY_BODY:-<none>}"
    probe=$((deadline - SECONDS))
    [ "$probe" -gt 10 ] && probe=10
    body=$(timeout --kill-after=2 "$probe" podman exec "$c" curl --fail --silent --show-error \
      --connect-timeout 3 --max-time 5 http://127.0.0.1:8080/readyz 2>/dev/null || true)
    if [[ $body == *'"status":"ready"'* && $body == *'"migrations":"ok"'* &&
      $body == *'"database":"ok"'* ]]; then
      READY_BODY=$body
      return 0
    fi
    READY_BODY=$body
    sleep 1
  done
}

# ---------------------------------------------------------------------------
# Exclusive-access proof for the stopped database. Psmisc 23.7 rejects "--";
# lsof emits benign WARNING pairs for unrelated unstatable FUSE mounts.
# ---------------------------------------------------------------------------
lsof_real_diagnostics() {
  awk '
    /^lsof: WARNING: can.t stat\(\) [^ ]+ file system / { skip_cont=1; next }
    skip_cont && /^[[:space:]]+Output information may be incomplete\.[[:space:]]*$/ { skip_cont=0; next }
    { skip_cont=0; print }
  ' "$1"
}

check_fuser() {
  local path=$1 out err rc
  out=$(mktemp) || fail "cannot create a temporary file"
  err=$(mktemp) || fail "cannot create a temporary file"
  rc=0
  priv fuser -v "$path" >"$out" 2>"$err" || rc=$?
  if [ -s "$out" ]; then
    cat "$out"
    rm -f -- "$out" "$err"
    fail "fuser reports a process holding $path"
  fi
  if [ -s "$err" ]; then
    cat "$err"
    rm -f -- "$out" "$err"
    fail "fuser wrote diagnostics for $path; lack of permission is not proof of no opener"
  fi
  rm -f -- "$out" "$err"
  case $rc in
    0) fail "fuser exited 0 for $path without output; treating it as an opener" ;;
    1) ;;
    *) fail "fuser exited $rc for $path" ;;
  esac
}

check_lsof() {
  local path=$1 out err realerr rc
  out=$(mktemp) || fail "cannot create a temporary file"
  err=$(mktemp) || fail "cannot create a temporary file"
  rc=0
  priv lsof "$path" >"$out" 2>"$err" || rc=$?
  if [ -s "$out" ]; then
    cat "$out"
    rm -f -- "$out" "$err"
    fail "lsof reports a process holding $path"
  fi
  realerr=$(lsof_real_diagnostics "$err") || fail "cannot filter lsof diagnostics for $path"
  if [ -n "$realerr" ]; then
    cat "$err"
    rm -f -- "$out" "$err"
    fail "lsof wrote diagnostics for $path"
  fi
  rm -f -- "$out" "$err"
  case $rc in
    0) fail "lsof exited 0 for $path without a match; treating it as an opener" ;;
    1) ;;
    *) fail "lsof exited $rc for $path" ;;
  esac
}

check_inode_scan() {
  local -a paths=("$@")
  local targets hits
  targets=$(
    for p in "${paths[@]}"; do priv stat -Lc '%d:%i' "$p" || exit 1; done | sort -u | tr '\n' ' '
  ) || fail "cannot stat the database files for the descriptor scan"
  [ -n "$targets" ] || fail "empty descriptor-scan target set"
  hits=$(priv bash -c '
    targets=" $1 "
    for f in /proc/[0-9]*/fd/*; do
      [ -e "$f" ] || continue
      t=$(stat -Lc "%d:%i" "$f" 2>/dev/null) || continue
      case "$targets" in
        *" $t "*) printf "%s -> %s\n" "$f" "$t" ;;
      esac
    done
    exit 0
  ' _ "$targets") || fail "the /proc descriptor scan failed"
  if [ -n "$hits" ]; then
    printf '%s\n' "$hits"
    fail "a process still holds a database descriptor"
  fi
}

require_exclusive() { # file names relative to DATA_DIR
  local f
  for f in "$@"; do
    check_fuser "$DATA_DIR/$f"
    check_lsof "$DATA_DIR/$f"
  done
  local -a paths=()
  for f in "$@"; do paths+=("$DATA_DIR/$f"); done
  check_inode_scan "${paths[@]}"
}

# ---------------------------------------------------------------------------
# Database copies (read-only sampling; never opens the live file in place)
# ---------------------------------------------------------------------------
copy_db_files() { # destination directory, source directory; wal/shm before db
  local dest=$1 src=$2 f
  for f in energy.db-wal energy.db-shm energy.db; do
    if priv_test -e "$src/$f"; then
      priv cp -- "$src/$f" "$dest/$f" || return 1
    fi
  done
  priv chown -R "$(id -u):$(id -g)" "$dest" || return 1
  chmod 700 "$dest" || return 1
  chmod 600 "$dest"/* 2>/dev/null || true
  return 0
}

refresh_live_copy() { # sets LIVE_COPY directory
  local attempt=1 dir
  while [ "$attempt" -le 3 ]; do
    dir=$(mktemp -d /tmp/energymk-rollout-live.XXXXXXXX) || return 1
    if copy_db_files "$dir" "$DATA_DIR" &&
      [ "$(timeout 300 sqlite3 -batch -bail "$dir/energy.db" 'PRAGMA integrity_check;')" = ok ]; then
      LIVE_COPY=$dir
      return 0
    fi
    rm -rf -- "$dir" >/dev/null 2>&1 || true
    attempt=$((attempt + 1))
    sleep 2
  done
  return 1
}

# ---------------------------------------------------------------------------
# Backup root ownership
# ---------------------------------------------------------------------------
require_backup_root() {
  local expected
  if [ "$SANDBOX_MODE" -eq 1 ]; then
    expected="$(id -u):$(id -g):700"
  else
    expected='0:0:700'
  fi
  if priv_test -e "$BACKUP_ROOT"; then
    priv_test -d "$BACKUP_ROOT" && ! priv_test -L "$BACKUP_ROOT" ||
      fail "backup root is not a real directory: $BACKUP_ROOT"
    [ "$(priv stat -c '%u:%g:%a' "$BACKUP_ROOT")" = "$expected" ] ||
      fail "backup root must be $expected: $BACKUP_ROOT"
  else
    if [ "$SANDBOX_MODE" -eq 1 ]; then
      priv install -d -m 0700 "$BACKUP_ROOT" || fail "cannot create the backup root"
    else
      priv install -d -m 0700 -o 0 -g 0 "$BACKUP_ROOT" || fail "cannot create the backup root"
    fi
  fi
}
