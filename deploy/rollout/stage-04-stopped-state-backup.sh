#!/usr/bin/env bash
# Stage 04 - protected stopped-state backup with disposable-copy verification.
#
# Operator-run while both services are stopped. It copies energy.db plus any
# present -wal/-shm, preserves mode/owner/size, pins the stopped bot image under
# a backup tag, and verifies a disposable copy with PRAGMA integrity_check,
# quick_check, foreign_key_check, and an exact pre-migration ledger 001-017.
# It proves migrations 018-021 are absent (notification tables, 018 diagnostic
# columns, 021 reshaped column) while the 017 history tables are present.
# The verification marker is the last fallible write and is removed on failure.
# It never starts a service, never restores, and never opens the live database.
#
# Run from any directory:
#   /home/default/projects/energy-mk/deploy/rollout/stage-04-stopped-state-backup.sh

set -Eeuo pipefail
SCRIPT_DIR=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
STAGE_COMPONENT=stage04
# shellcheck source=lib.sh
. "$SCRIPT_DIR/lib.sh"

require_cmd podman
require_cmd stat
require_cmd date
require_cmd mktemp
require_cmd sha256sum
require_cmd sort
require_cmd grep
require_cmd diff
require_cmd sqlite3
require_cmd wc
require_cmd tail
require_cmd timeout
require_cmd awk
require_cmd install

STAMP=$(date -u +%Y%m%dT%H%M%SZ)
UTC=$(date -u +%Y-%m-%dT%H:%M:%SZ)
BACKUP=$BACKUP_ROOT/pre-notifications-$STAMP
BACKUP_TAG="localhost/energymk:backup-pre-notifications-$STAMP"
SUCCESS=0
VERIFY_COPY=
SCRATCH_FILES=()

cleanup() {
  local rc=$? f
  if [ -n "$VERIFY_COPY" ] && [ -d "$VERIFY_COPY" ]; then
    priv rm -rf -- "$VERIFY_COPY" >/dev/null 2>&1 || rm -rf -- "$VERIFY_COPY" >/dev/null 2>&1 || true
  fi
  for f in "${SCRATCH_FILES[@]}"; do
    [ -n "$f" ] && rm -f -- "$f" >/dev/null 2>&1 || true
  done
  if [ -n "$BACKUP" ] && priv_test -d "$BACKUP" 2>/dev/null && [ "$SUCCESS" -ne 1 ]; then
    priv rm -f -- "$BACKUP/.verified" >/dev/null 2>&1 || true
    priv rm -f -- "$BACKUP/verification.txt" >/dev/null 2>&1 || true
    echo "Backup left without a verified marker at: $BACKUP" >&2
  fi
  return $rc
}
trap cleanup EXIT

cd "$REPO"

step "preflight: prior stages and stopped services"
require_state_dir
load_state "$STATE/stage-01.env"
load_state "$STATE/stage-03.env"
[ -n "${BOT_IMAGE_ID:-}" ] && [ -n "${BOT_PIN:-}" ] || fail "stage-01 state is incomplete"
[ -n "${PROXY_IMAGE_ID:-}" ] || fail "stage-01 state is incomplete"
[ -n "${BOT_CONTAINER_ID:-}" ] && [ -n "${PROXY_CONTAINER_ID:-}" ] || fail "stage-01 state has no container IDs"
[ -n "${MIGRATION_SET_SHA256:-}" ] || fail "stage-01 has no migration set fingerprint"
declare -p DB_FILES >/dev/null 2>&1 || fail "stage-03 state has no database file list"
[ "${#DB_FILES[@]}" -gt 0 ] || fail "stage-03 state has an empty database file list"
require_not_root
require_privilege
for c in "$BOT" "$PROXY"; do
  podman container exists "$c" >/dev/null 2>&1 || fail "expected container does not exist: $c"
  container_running "$c" && fail "$c is running; the backup requires the stopped state"
  [ "$(container_status "$c")" = exited ] || fail "$c status is not exited"
done
[ "$(container_id "$BOT")" = "$BOT_CONTAINER_ID" ] || fail "$BOT container ID changed since stage 01"
[ "$(container_id "$PROXY")" = "$PROXY_CONTAINER_ID" ] || fail "$PROXY container ID changed since stage 01"
[ "$(container_image_id "$BOT")" = "$BOT_IMAGE_ID" ] || fail "$BOT container image is not the pinned image"
[ "$(container_image_id "$PROXY")" = "$PROXY_IMAGE_ID" ] || fail "$PROXY container image is not the pinned image"
[ "$(image_id "$BOT_PIN")" = "$BOT_IMAGE_ID" ] || fail "bot rollback pin no longer resolves to the stopped image"
now_migrations=$(migration_set_sha) || fail "cannot hash the repository migration set"
[ "$now_migrations" = "$MIGRATION_SET_SHA256" ] ||
  fail "the repository migration set changed since stage 01; refusing to take an unmatched backup"

step "preflight: database file inventory still matches stage 03"
db_files=()
for f in energy.db energy.db-wal energy.db-shm; do
  if priv_test -e "$DATA_DIR/$f"; then db_files+=("$f"); fi
done
[ "${db_files[*]}" = "${DB_FILES[*]}" ] ||
  fail "database file inventory changed since stage 03; repeat the stopped-state exclusivity proof"
priv_test -f "$DATA_DIR/energy.db" || fail "database file is missing: $DATA_DIR/energy.db"
log "files to back up: ${db_files[*]}"

step "preflight: backup root and target names"
require_backup_root
priv_test -e "$BACKUP" && fail "backup target already exists: $BACKUP"
if podman image exists "$BACKUP_TAG" >/dev/null 2>&1; then
  fail "backup image tag already exists: $BACKUP_TAG"
fi

step "exclusive access at copy time"
require_exclusive "${db_files[@]}"
log "fuser and lsof report no opener for: ${db_files[*]}"

step "mutation: create the protected backup directory"
priv mkdir -m 0700 -- "$BACKUP" || fail "cannot create the backup directory"

step "mutation: copy the database files (cp -a, metadata preserved)"
for f in "${db_files[@]}"; do
  priv cp -a -- "$DATA_DIR/$f" "$BACKUP/$f" || fail "copy failed for $f"
done

step "postcondition: copied metadata matches the source"
for f in "${db_files[@]}"; do
  src=$(priv stat -c '%u:%g:%a:%s' "$DATA_DIR/$f") || fail "cannot stat source $f"
  dst=$(priv stat -c '%u:%g:%a:%s' "$BACKUP/$f") || fail "cannot stat backup $f"
  [ "$src" = "$dst" ] || fail "metadata mismatch for $f (source $src, backup $dst)"
done
log "mode/owner/size preserved for: ${db_files[*]}"

step "mutation: checksum manifest"
priv bash -c '
  cd "$1" || exit 1
  shift
  : > SHA256SUMS || exit 1
  for n in "$@"; do sha256sum -- "$n" >> SHA256SUMS || exit 1; done
  chmod 0600 SHA256SUMS
' sh "$BACKUP" "${db_files[@]}" || fail "cannot create SHA256SUMS"
priv bash -c 'cd "$1" && sha256sum -c SHA256SUMS' sh "$BACKUP" >/dev/null ||
  fail "the backup does not match its checksum manifest"

step "verification: disposable copy only (the backup is never opened in place)"
VERIFY_COPY=$(mktemp -d /tmp/energymk-rollout-verify.XXXXXXXX) || fail "cannot create a scratch directory"
for f in "${db_files[@]}"; do
  priv cp -a -- "$BACKUP/$f" "$VERIFY_COPY/$f" || fail "cannot copy $f to the scratch directory"
done
priv cp -- "$BACKUP/SHA256SUMS" "$VERIFY_COPY/SHA256SUMS" || fail "cannot copy SHA256SUMS"
priv chown -R "$(id -u):$(id -g)" "$VERIFY_COPY" || fail "cannot take ownership of the scratch copy"
chmod 700 "$VERIFY_COPY" && chmod 600 "$VERIFY_COPY"/* || fail "cannot protect the scratch copy"
(cd "$VERIFY_COPY" && sha256sum -c SHA256SUMS >/dev/null) || fail "scratch checksum verification failed"

verify_db=$VERIFY_COPY/energy.db
[ -f "$verify_db" ] || fail "scratch database is missing"

integrity=$(timeout 300 sqlite3 -batch -bail "$verify_db" 'PRAGMA integrity_check;') ||
  fail "PRAGMA integrity_check failed on the disposable copy"
[ "$integrity" = ok ] || fail "PRAGMA integrity_check returned: $integrity"
quick=$(timeout 300 sqlite3 -batch -bail "$verify_db" 'PRAGMA quick_check;') ||
  fail "PRAGMA quick_check failed on the disposable copy"
[ "$quick" = ok ] || fail "PRAGMA quick_check returned: $quick"
fk=$(timeout 300 sqlite3 -batch -bail "$verify_db" 'PRAGMA foreign_key_check;') ||
  fail "PRAGMA foreign_key_check failed on the disposable copy"
[ -z "$fk" ] || fail "PRAGMA foreign_key_check reported rows: $fk"

step "verification: the stopped ledger is exactly 001-017 and migrations 018-021 are absent"
list_repo_migrations | grep -E "^0(0[1-9]|1[0-7])_" >"$VERIFY_COPY/expected-live" ||
  fail "cannot build the expected stopped ledger"
[ "$(wc -l <"$VERIFY_COPY/expected-live")" -eq "$EXPECTED_LIVE_LEDGER_COUNT" ] ||
  fail "expected stopped ledger list does not hold $EXPECTED_LIVE_LEDGER_COUNT rows"
[ "$(tail -n 1 "$VERIFY_COPY/expected-live")" = "$EXPECTED_LIVE_LEDGER_HIGHEST" ] ||
  fail "expected stopped ledger does not end at $EXPECTED_LIVE_LEDGER_HIGHEST"
sqlite3 -batch -bail "$verify_db" 'SELECT version FROM schema_migrations ORDER BY version;' >"$VERIFY_COPY/versions.txt" ||
  fail "cannot read the migration ledger from the disposable copy"
diff -u "$VERIFY_COPY/expected-live" "$VERIFY_COPY/versions.txt" ||
  fail "stopped ledger is not exactly 001-017"
ledger_count=$(timeout 300 sqlite3 -batch -bail "$verify_db" 'SELECT COUNT(*) FROM schema_migrations;') ||
  fail "cannot count the stopped ledger"
[ "$ledger_count" = "$EXPECTED_LIVE_LEDGER_COUNT" ] ||
  fail "stopped ledger count is $ledger_count, expected $EXPECTED_LIVE_LEDGER_COUNT"

notification_tables=$(timeout 300 sqlite3 -batch -bail "$verify_db" \
  "SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name IN ('notification_reason_catalogue','notification_suppressions','notification_suppression_totals','notification_suppression_profile_counts','notification_suppression_day_counts','notification_qualified_aggregates');") ||
  fail "cannot inspect the notification table set"
[ "$notification_tables" = 0 ] ||
  fail "notification tables from migrations 018-020 already exist (found $notification_tables)"
intents_diag=$(timeout 300 sqlite3 -batch -bail "$verify_db" \
  "SELECT COUNT(*) FROM pragma_table_info('intents') WHERE name IN ('diagnostic_version','planned_at','trigger_code');") ||
  fail "cannot inspect intents columns"
[ "$intents_diag" = 0 ] || fail "migration 018 intents columns already exist (found $intents_diag)"
deliveries_diag=$(timeout 300 sqlite3 -batch -bail "$verify_db" \
  "SELECT COUNT(*) FROM pragma_table_info('deliveries') WHERE name IN ('diagnostic_version','terminal_at','retry_disposition');") ||
  fail "cannot inspect deliveries columns"
[ "$deliveries_diag" = 0 ] || fail "migration 018 deliveries columns already exist (found $deliveries_diag)"
deliveries_021=$(timeout 300 sqlite3 -batch -bail "$verify_db" \
  "SELECT COUNT(*) FROM pragma_table_info('deliveries') WHERE name='terminal_description_version_021';") ||
  fail "cannot inspect the 021 intermediate column"
[ "$deliveries_021" = 0 ] || fail "migration 021 has already been applied to this database"
history_tables=$(timeout 300 sqlite3 -batch -bail "$verify_db" \
  "SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name IN ('source_storage_usage','source_attempts','source_results','source_result_attempts','source_bodies','source_result_bodies','source_publication_bodies');") ||
  fail "cannot inspect the 017 table set"
[ "$history_tables" = 7 ] || fail "expected 7 migration-017 history tables, found $history_tables"
journal_table=$(timeout 300 sqlite3 -batch -bail "$verify_db" \
  "SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name='publication_journal';") ||
  fail "cannot inspect the 016 table set"
[ "$journal_table" = 1 ] || fail "publication_journal from migration 016 is missing"
snapshot_count=$(timeout 300 sqlite3 -batch -bail "$verify_db" 'SELECT COUNT(*) FROM snapshot_observations;') ||
  fail "cannot read the snapshot observation count"
case $snapshot_count in ''|*[!0-9]*) fail "snapshot observation count is not a nonnegative integer: $snapshot_count" ;; esac
log "integrity_check=ok quick_check=ok foreign_key_check=clean ledger=$EXPECTED_LIVE_LEDGER_COUNT notification_tables=0 018_columns=0 021_applied=0 history_tables=7 snapshots=$snapshot_count"

step "pin the stopped bot image under a backup tag"
podman tag "$BOT_IMAGE_ID" "$BACKUP_TAG" || fail "could not tag the stopped bot image"
[ "$(image_id "$BACKUP_TAG")" = "$BOT_IMAGE_ID" ] || fail "$BACKUP_TAG does not resolve to $BOT_IMAGE_ID"
[ "$(container_image_id "$BOT")" = "$BOT_IMAGE_ID" ] || fail "$BOT container image changed during backup"

step "record verification evidence inside the protected backup"
sums_sha=$(priv sha256sum "$BACKUP/SHA256SUMS" | awk '{print $1}') || fail "cannot hash the manifest"
verification=$(mktemp) || fail "cannot create a temporary file"
SCRATCH_FILES+=("$verification")
{
  printf 'created_utc=%s\n' "$UTC"
  printf 'source=%s\n' "$DATA_DIR"
  printf 'method=stopped exclusive cp -a; mode/owner/size verified\n'
  printf 'files=%s\n' "${db_files[*]}"
  printf 'integrity_check=ok\nquick_check=ok\nforeign_key_check=clean\n'
  printf 'ledger_count=%s\nledger_highest=%s\n' "$ledger_count" "$EXPECTED_LIVE_LEDGER_HIGHEST"
  printf 'notification_tables=%s\nintents_018_columns=%s\ndeliveries_018_columns=%s\nmigration_021_applied=%s\n' \
    "$notification_tables" "$intents_diag" "$deliveries_diag" "$deliveries_021"
  printf 'history_tables=%s\npublication_journal=%s\nsnapshot_observations=%s\n' \
    "$history_tables" "$journal_table" "$snapshot_count"
  printf 'bot_image_id=%s\nbackup_tag=%s\nsha256sums_sha256=%s\n' "$BOT_IMAGE_ID" "$BACKUP_TAG" "$sums_sha"
  printf 'restore=separate explicit approval; migrations 018-021 are forward-only\n'
} >"$verification" || fail "cannot write verification evidence"
priv cp -- "$verification" "$BACKUP/verification.txt" || fail "cannot install verification.txt"
priv chmod 0600 "$BACKUP/verification.txt" || fail "cannot protect verification.txt"

step "re-verify the backup bytes in place"
priv bash -c 'cd "$1" && sha256sum -c SHA256SUMS' sh "$BACKUP" >/dev/null ||
  fail "the backup no longer matches its checksum manifest"

step "persist backup state before publishing the verified marker"
db_words=()
for f in "${db_files[@]}"; do db_words+=("$(q "$f")"); done
save_state "$STATE/stage-04.env" \
  "STAGE04_STAMP=$(q "$STAMP")" \
  "STAGE04_UTC=$(q "$UTC")" \
  "BACKUP_DIR=$(q "$BACKUP")" \
  "BACKUP_TAG=$(q "$BACKUP_TAG")" \
  "BACKUP_DB_FILES=(${db_words[*]})" \
  "VERIFIED_MARKER=$(q "$BACKUP/.verified")" \
  "BACKUP_VERIFIED=$(q 1)" \
  "BACKUP_LEDGER_COUNT=$(q "$ledger_count")" \
  "BACKUP_LEDGER_HIGHEST=$(q "$EXPECTED_LIVE_LEDGER_HIGHEST")" \
  "BACKUP_NOTIFICATION_TABLES=$(q "$notification_tables")" \
  "BACKUP_MIGRATION_021_APPLIED=$(q "$deliveries_021")" \
  "BACKUP_HISTORY_TABLES=$(q "$history_tables")" \
  "BACKUP_SNAPSHOT_COUNT=$(q "$snapshot_count")"

step "last fallible write: the verified marker"
marker=$(mktemp) || fail "cannot create a temporary marker"
SCRATCH_FILES+=("$marker")
{
  printf 'verified_utc=%s\n' "$(date -u +%Y-%m-%dT%H:%M:%SZ)"
  printf 'backup=%s\n' "$BACKUP"
  printf 'backup_tag=%s\n' "$BACKUP_TAG"
  printf 'bot_image_id=%s\n' "$BOT_IMAGE_ID"
  printf 'ledger=%s\nintegrity_check=ok\nquick_check=ok\nforeign_key_check=clean\nnotification_tables=0\nmigration_021_applied=0\n' \
    "$EXPECTED_LIVE_LEDGER_COUNT"
} >"$marker" || fail "cannot write the verified marker"
priv install -m 0600 -- "$marker" "$BACKUP/.verified" || fail "cannot install the verified marker"
priv_test -s "$BACKUP/.verified" || fail "the verified marker is empty"
verified_lines=$(priv grep -c '^verified_utc=' "$BACKUP/.verified" || true)
[ "$verified_lines" = 1 ] || fail "the verified marker must hold exactly one verified_utc line, found '$verified_lines'"
SUCCESS=1

echo
echo "STAGE 4 RESULT: verified stopped-state backup created; the backup marker is the last write."
echo "  backup:     $BACKUP"
echo "  files:      ${db_files[*]}"
echo "  backup tag: $BACKUP_TAG -> $BOT_IMAGE_ID"
echo "  checks:     integrity_check=ok quick_check=ok foreign_key_check=clean"
echo "  ledger:     $EXPECTED_LIVE_LEDGER_COUNT rows, exactly 001-017; migrations 018-021 absent"
echo "  marker:     $BACKUP/.verified"
echo "  state:      $STATE/stage-04.env"
echo "Next (after the controller verifies this output): stage-05-start-new-bot.sh"
