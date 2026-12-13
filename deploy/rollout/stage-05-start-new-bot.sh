#!/usr/bin/env bash
# Stage 05 - verify the backup, ledger, candidate, env/TLS and digest, then start the new bot.
#
# Operator-run while both services are stopped and the stage-04 backup is
# verified. Every gate runs before the candidate is promoted or started:
# backup marker and checksums, exact 001-017 ledger, candidate embedded
# migrations, build-context digest, migration set, env/TLS fingerprints, and
# source policy. Then it promotes :latest, starts only the bot, gates on /readyz,
# and verifies the live ledger 001-021 and migration-018+ schema through a
# disposable database copy. The live database is never opened in place.
#
# A durable start intent (state/stage-05.intent) records the start boundary and
# the candidate identity before promotion or start. If the stage is interrupted,
# a rerun resumes from that intent:
#   - bot already running the candidate: do not restart/recreate it; verify
#     readiness and the actual ledger (the live DB may already be migrated, so
#     the old backup is deliberately not re-compared);
#   - bot still stopped on the pinned old image and live DB/sidecars
#     byte-identical to the verified backup: resume the promotion/start with the
#     original boundary timestamp;
#   - bot stopped as the candidate container from an interrupted attempt
#     (matching image and start intent) and live DB/sidecars byte-identical to
#     the verified backup: forward-resume promotion/start only, never an
#     image-only rollback;
#   - bot stopped but the live DB differs (possibly partially migrated): stop
#     and require a separately authorized restore of the stage-04 backup.
# No automatic rollback is ever performed.
#
# Run from any directory:
#   /home/default/projects/energy-mk/deploy/rollout/stage-05-start-new-bot.sh

set -Eeuo pipefail
SCRIPT_DIR=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
STAGE_COMPONENT=stage05
# shellcheck source=lib.sh
. "$SCRIPT_DIR/lib.sh"
trap rollout_cleanup EXIT

require_cmd podman
require_cmd stat
require_cmd date
require_cmd mktemp
require_cmd sha256sum
require_cmd sort
require_cmd grep
require_cmd diff
require_cmd awk
require_cmd sqlite3
require_cmd timeout
require_cmd cut
require_cmd wc
require_cmd tail
require_cmd find
require_cmd xargs
require_cmd cmp
require_cmd fuser
require_cmd lsof
require_cmd python3
require_cmd go

STAMP=$(date -u +%Y%m%dT%H%M%SZ)
START_INTENT=$STATE/stage-05.intent
START_INTENT_PRESENT=0
START_UTC=
RUNNING_CANDIDATE=0
STOPPED_CANDIDATE=0
LIVE_COPY=
SUCCESS=0

step "preflight: prior stages, verified backup, and frozen identities"
require_state_dir
load_state "$STATE/stage-01.env"
load_state "$STATE/stage-02.env"
load_state "$STATE/stage-04.env"
[ -n "${BOT_IMAGE_ID:-}" ] && [ -n "${PROXY_IMAGE_ID:-}" ] || fail "stage-01 state is incomplete"
[ -n "${BOT_CONTAINER_ID:-}" ] && [ -n "${PROXY_CONTAINER_ID:-}" ] || fail "stage-01 state has no container IDs"
[ -n "${BOT_PIN:-}" ] && [ -n "${PROXY_PIN:-}" ] || fail "stage-01 has no rollback pins"
[ "${SOURCE_POLICY:-}" = "$SOURCE_POLICY_EXPECTED" ] || fail "stage-01 source policy state is incomplete"
[ -n "${ENV_SHA256:-}" ] && [ -n "${TLS_MANIFEST_SHA256:-}" ] || fail "stage-01 has no env/TLS fingerprints"
[ -n "${MIGRATION_SET_SHA256:-}" ] || fail "stage-01 has no migration set fingerprint"
[ -n "${CANDIDATE_TAG:-}" ] && [ -n "${CANDIDATE_IMAGE_ID:-}" ] || fail "stage-02 state is incomplete"
[ "${CANDIDATE_VERIFIED:-}" = 1 ] || fail "stage-02 candidate was not verified"
[ -n "${BUILD_DIGEST_BEFORE:-}" ] && [ -n "${BUILD_DIGEST_AFTER:-}" ] || fail "stage-02 has no build digest"
[ -n "${BACKUP_DIR:-}" ] && [ -n "${VERIFIED_MARKER:-}" ] && [ -n "${BACKUP_TAG:-}" ] ||
  fail "stage-04 state is incomplete"
[ "${BACKUP_VERIFIED:-}" = 1 ] || fail "stage-04 did not record a verified backup; refusing to start the candidate"
[ "$BACKUP_LEDGER_COUNT" = "$EXPECTED_LIVE_LEDGER_COUNT" ] || fail "stage-04 backup ledger count is not $EXPECTED_LIVE_LEDGER_COUNT"
[ "$BACKUP_MIGRATION_021_APPLIED" = 0 ] || fail "stage-04 backup already contains migration 021"

if load_optional_state "$START_INTENT"; then
  START_INTENT_PRESENT=1
  [ -n "${STAGE05_INTENT_UTC:-}" ] || fail "stage-05 start intent has no UTC timestamp; do not start the candidate"
  [[ $STAGE05_INTENT_UTC =~ ^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}Z$ ]] ||
    fail "stage-05 start intent UTC is not an RFC3339 UTC-second timestamp: $STAGE05_INTENT_UTC"
  date -u -d "$STAGE05_INTENT_UTC" +%Y-%m-%dT%H:%M:%SZ >/dev/null 2>&1 ||
    fail "stage-05 start intent UTC does not parse: $STAGE05_INTENT_UTC"
  [ -n "${STAGE05_INTENT_CANDIDATE_ID:-}" ] || fail "stage-05 start intent has no candidate identity"
  [ "$STAGE05_INTENT_CANDIDATE_ID" = "$CANDIDATE_IMAGE_ID" ] ||
    fail "start intent candidate $STAGE05_INTENT_CANDIDATE_ID does not match the stage-02 candidate $CANDIDATE_IMAGE_ID"
  [ "${STAGE05_INTENT_BOT_IMAGE_ID:-}" = "$BOT_IMAGE_ID" ] ||
    fail "start intent old-bot image does not match the pinned pre-rollout image"
  [ "${STAGE05_INTENT_BACKUP_DIR:-}" = "$BACKUP_DIR" ] ||
    fail "start intent backup directory does not match the stage-04 backup"
  START_UTC=$STAGE05_INTENT_UTC
  log_info "resuming with the original start intent UTC=$START_UTC candidate=$CANDIDATE_IMAGE_ID"
else
  log_debug "no stage-05 start intent yet; this run prepares the first start"
fi

require_not_root
require_privilege
[ -f "$ENV_FILE" ] && [ -r "$ENV_FILE" ] || fail "env file is missing or unreadable: $ENV_FILE"

for c in "$BOT" "$PROXY"; do
  podman container exists "$c" >/dev/null 2>&1 || fail "expected container does not exist: $c"
done
[ "$(container_status "$PROXY")" = exited ] || fail "$PROXY status is not exited; stage 05 expects the proxy stopped"
[ "$(container_id "$PROXY")" = "$PROXY_CONTAINER_ID" ] || fail "$PROXY container ID changed since stage 01"
[ "$(container_image_id "$PROXY")" = "$PROXY_IMAGE_ID" ] || fail "$PROXY container image is not the pinned old image"
[ "$(image_id "$CANDIDATE_TAG")" = "$CANDIDATE_IMAGE_ID" ] || fail "$CANDIDATE_TAG no longer resolves to the built image"
[ "$(image_id "$BOT_PIN")" = "$BOT_IMAGE_ID" ] || fail "bot rollback pin no longer resolves to the old image"
[ "$(image_id "$PROXY_PIN")" = "$PROXY_IMAGE_ID" ] || fail "proxy rollback pin no longer resolves to the old image"
[ "$(image_id "$BACKUP_TAG")" = "$BOT_IMAGE_ID" ] || fail "backup image tag no longer resolves to the old image"

BOT_STATUS=$(container_status "$BOT") || fail "cannot read the bot state"
BOT_IMAGE_NOW=$(container_image_id "$BOT") || fail "cannot read the bot image"
case $BOT_STATUS in
  exited)
    if [ "$(container_id "$BOT")" = "$BOT_CONTAINER_ID" ] && [ "$BOT_IMAGE_NOW" = "$BOT_IMAGE_ID" ]; then
      latest_now=$(image_id "$BOT_IMAGE_REF") || fail "cannot resolve $BOT_IMAGE_REF"
      [ "$latest_now" = "$BOT_IMAGE_ID" ] || [ "$latest_now" = "$CANDIDATE_IMAGE_ID" ] ||
        fail "$BOT_IMAGE_REF resolves to $latest_now, expected the old or candidate image"
    elif [ "$BOT_IMAGE_NOW" = "$CANDIDATE_IMAGE_ID" ]; then
      # An interrupted stage 05 can leave the newly created candidate container
      # stopped. Resume forward only when the recorded intent matches and the
      # live DB is proven byte-identical to the verified backup below.
      [ "$START_INTENT_PRESENT" -eq 1 ] ||
        fail "$BOT is a stopped candidate container but no recorded stage-05 start intent exists; refusing to infer a safe resume. Inspect the container manually"
      latest_now=$(image_id "$BOT_IMAGE_REF") || fail "cannot resolve $BOT_IMAGE_REF"
      [ "$latest_now" = "$BOT_IMAGE_ID" ] || [ "$latest_now" = "$CANDIDATE_IMAGE_ID" ] ||
        fail "$BOT_IMAGE_REF resolves to $latest_now, expected the old or candidate image"
      STOPPED_CANDIDATE=1
      log_warn "REVIEW REQUIRED: $BOT is a stopped candidate container from an interrupted stage-05 attempt; the backup equality gate must pass before an idempotent promotion/start, and no image-only rollback is allowed"
    else
      fail "$BOT container ID or image changed since stage 01 and is neither the pinned old bot nor the verified candidate; inspect before continuing"
    fi
    ;;
  running)
    [ "$BOT_IMAGE_NOW" = "$CANDIDATE_IMAGE_ID" ] ||
      fail "$BOT is running an image that is not the verified candidate; inspect before continuing"
    [ "$START_INTENT_PRESENT" -eq 1 ] ||
      fail "$BOT already runs the candidate but no recorded stage-05 start intent exists; refusing to infer a start boundary. Inspect the container manually"
    [ "$(image_id "$BOT_IMAGE_REF")" = "$CANDIDATE_IMAGE_ID" ] ||
      fail "$BOT_IMAGE_REF no longer resolves to the running candidate"
    RUNNING_CANDIDATE=1
    log_warn "REVIEW REQUIRED: the bot already runs the candidate from an interrupted stage-05 attempt; resuming checks without restarting or recreating it"
    ;;
  *) fail "$BOT is in unexpected state '$BOT_STATUS'; expected exited or a running candidate" ;;
esac
log "bot state: $BOT_STATUS (running_candidate=$RUNNING_CANDIDATE stopped_candidate=$STOPPED_CANDIDATE intent=$START_INTENT_PRESENT); proxy stopped"

step "preflight: the stage-04 backup is marked verified and intact"
priv_test -f "$VERIFIED_MARKER" || fail "stage-04 verified marker is missing: $VERIFIED_MARKER"
priv_test -s "$VERIFIED_MARKER" || fail "stage-04 verified marker is empty"
verified_lines=$(priv grep -c '^verified_utc=' "$VERIFIED_MARKER" || true)
[ "$verified_lines" = 1 ] || fail "the verified marker must hold exactly one verified_utc line, found '$verified_lines'"
for field in integrity_check=ok quick_check=ok foreign_key_check=clean \
  "ledger_count=$EXPECTED_LIVE_LEDGER_COUNT" "ledger_highest=$EXPECTED_LIVE_LEDGER_HIGHEST" \
  notification_tables=0 migration_021_applied=0 history_tables=7 publication_journal=1; do
  priv grep -qx "$field" "$BACKUP_DIR/verification.txt" ||
    fail "stage-04 verification.txt is missing the line: $field"
done
priv bash -c 'cd "$1" && sha256sum -c SHA256SUMS' sh "$BACKUP_DIR" >/dev/null ||
  fail "the stage-04 backup no longer matches its checksum manifest"
log "backup marker and checksums verified"
backup_files=()
if declare -p BACKUP_DB_FILES >/dev/null 2>&1; then
  backup_files=("${BACKUP_DB_FILES[@]}")
fi
[ "${#backup_files[@]}" -gt 0 ] || fail "stage-04 state has no database file list"

restore_recovery_note() {
  if [ "$START_INTENT_PRESENT" -eq 1 ]; then
    fail "$*; the interrupted start intent is preserved. Migrations 018-021 may be partially applied and no image-only retry is allowed: restore the verified stage-04 backup under separate authorization, then re-run stage 05"
  fi
  fail "$*"
}

if [ "$RUNNING_CANDIDATE" -eq 1 ]; then
  step "gate: the candidate already started; the live database is not re-compared to the old backup"
  log_warn "the bot already ran migrations during the interrupted start, so the pre-start backup comparison and exclusivity proof are deliberately skipped"
else
  step "gate: the live stopped database and sidecars are byte-identical to the verified backup"
  live_files=()
  for f in energy.db energy.db-wal energy.db-shm; do
    if priv_test -e "$DATA_DIR/$f"; then live_files+=("$f"); fi
  done
  [ "${live_files[*]}" = "${backup_files[*]}" ] ||
    restore_recovery_note "live database file set '${live_files[*]}' differs from the verified backup set '${backup_files[*]}'; refusing promotion"
  for f in "${live_files[@]}"; do
    priv_test -f "$BACKUP_DIR/$f" || fail "the verified backup is missing $f"
    priv cmp -s -- "$DATA_DIR/$f" "$BACKUP_DIR/$f" ||
      restore_recovery_note "live $f is not byte-identical to the verified stage-04 backup; refusing promotion"
  done
  require_exclusive "${live_files[@]}"
  log "live DB and sidecars byte-identical to the verified backup; exclusive access re-proven"
fi

step "preflight: source policy, env, TLS, digest, and migration set unchanged"
check_env_and_tls "$ENV_SHA256" "$TLS_MANIFEST_SHA256"
POLICY=$(check_source_policy) || exit 1
now_digest=$(digest) || fail "cannot recompute the build-context digest"
[ "$now_digest" = "$BUILD_DIGEST_BEFORE" ] ||
  fail "build-context digest is $now_digest, expected the stage-02 before-digest $BUILD_DIGEST_BEFORE"
[ "$now_digest" = "$BUILD_DIGEST_AFTER" ] ||
  fail "build-context digest is $now_digest, expected the stage-02 after-digest $BUILD_DIGEST_AFTER"
now_migrations=$(migration_set_sha) || fail "cannot hash the repository migration set"
[ "$now_migrations" = "$MIGRATION_SET_SHA256" ] ||
  fail "the repository migration set changed since stage 01"
log "policy $POLICY; env/TLS fingerprints, digest $now_digest, and migration set unchanged"
[ -f "$MANIFEST_TOOL_DIR/main.go" ] ||
  fail "trusted migration manifest helper source is missing: $MANIFEST_TOOL_DIR/main.go (required before verifying the candidate)"

step "verify the candidate binary embeds exactly $EXPECTED_CANDIDATE_COUNT repository migrations"
TMP_DIR=$(mktemp -d /tmp/energymk-rollout-stage05.XXXXXXXX) || fail "cannot create a scratch directory"
cand_bin=$TMP_DIR/bot
extract_image_binary "$CANDIDATE_IMAGE_ID" "$cand_bin"
verify_embedded_migrations "$cand_bin" "$EXPECTED_CANDIDATE_COUNT" "$MIG_DIR" "$TMP_DIR"
log "candidate embeds exactly $EXPECTED_CANDIDATE_COUNT migrations ending $EXPECTED_CANDIDATE_HIGHEST"

if [ "$RUNNING_CANDIDATE" -eq 0 ]; then
  step "verify the stopped ledger from the stage-04 backup (disposable copy)"
  STAGE_TMP=$(mktemp -d /tmp/energymk-rollout-ledger.XXXXXXXX) || fail "cannot create a scratch directory"
  for f in "${backup_files[@]}"; do
    priv cp -a -- "$BACKUP_DIR/$f" "$STAGE_TMP/$f" || fail "cannot copy $f from the backup"
  done
  priv chown -R "$(id -u):$(id -g)" "$STAGE_TMP" || fail "cannot take ownership of the scratch copy"
  chmod 700 "$STAGE_TMP" && chmod 600 "$STAGE_TMP"/* || fail "cannot protect the scratch copy"

  expected_all=$STAGE_TMP/expected-all
  list_repo_migrations >"$expected_all" || fail "cannot list the repository migrations"
  [ "$(wc -l <"$expected_all")" -eq "$EXPECTED_CANDIDATE_COUNT" ] ||
    fail "repository does not hold exactly $EXPECTED_CANDIDATE_COUNT migrations"
  [ "$(tail -n 1 "$expected_all")" = "$EXPECTED_CANDIDATE_HIGHEST" ] ||
    fail "repository migrations do not end at $EXPECTED_CANDIDATE_HIGHEST"
  expected_stopped=$STAGE_TMP/expected-stopped
  grep -E '^0(0[1-9]|1[0-7])_' "$expected_all" >"$expected_stopped" || fail "cannot build the stopped ledger expectation"
  sqlite3 -batch -bail "$STAGE_TMP/energy.db" 'SELECT version FROM schema_migrations ORDER BY version;' >"$STAGE_TMP/versions.txt" ||
    fail "cannot read the stopped ledger from the backup copy"
  diff -u "$expected_stopped" "$STAGE_TMP/versions.txt" || fail "stopped ledger is not exactly 001-017"
  stopped_count=$(timeout 300 sqlite3 -batch -bail "$STAGE_TMP/energy.db" 'SELECT COUNT(*) FROM schema_migrations;') ||
    fail "cannot count the stopped ledger"
  [ "$stopped_count" = "$EXPECTED_LIVE_LEDGER_COUNT" ] ||
    fail "stopped ledger count is $stopped_count, expected $EXPECTED_LIVE_LEDGER_COUNT"
  log "stopped ledger: 001-017 exactly ($stopped_count rows)"
else
  step "skip the stopped-ledger check: the candidate is already running and may have migrated"
fi

if [ "$RUNNING_CANDIDATE" -eq 0 ]; then
  step "mutation: record the durable start intent before promotion or start"
  if [ "$START_INTENT_PRESENT" -eq 0 ]; then
    START_UTC=$(date -u +%Y-%m-%dT%H:%M:%SZ)
    save_state "$START_INTENT" \
      "STAGE05_INTENT_UTC=$(q "$START_UTC")" \
      "STAGE05_INTENT_CANDIDATE_ID=$(q "$CANDIDATE_IMAGE_ID")" \
      "STAGE05_INTENT_BOT_IMAGE_ID=$(q "$BOT_IMAGE_ID")" \
      "STAGE05_INTENT_BACKUP_DIR=$(q "$BACKUP_DIR")" \
      "STAGE05_INTENT_VERIFIED_MARKER=$(q "$VERIFIED_MARKER")"
    log "start intent written: UTC=$START_UTC candidate=$CANDIDATE_IMAGE_ID old=$BOT_IMAGE_ID"
  else
    log "start intent preserved: UTC=$START_UTC candidate=$CANDIDATE_IMAGE_ID (original boundary retained)"
  fi

  step "mutation: promote :latest to the verified candidate"
  podman tag "$CANDIDATE_IMAGE_ID" "$BOT_IMAGE_REF" || fail "cannot promote the candidate to $BOT_IMAGE_REF"
  [ "$(image_id "$BOT_IMAGE_REF")" = "$CANDIDATE_IMAGE_ID" ] || fail "$BOT_IMAGE_REF does not resolve to the candidate"
  [ "$(image_id "$BOT_PIN")" = "$BOT_IMAGE_ID" ] || fail "bot rollback pin changed during promotion"
  [ "$(image_id "$BACKUP_TAG")" = "$BOT_IMAGE_ID" ] || fail "backup image tag changed during promotion"
  [ "$(image_id "$PROXY_PIN")" = "$PROXY_IMAGE_ID" ] || fail "proxy rollback pin changed during promotion"
  [ "$(container_image_id "$PROXY")" = "$PROXY_IMAGE_ID" ] || fail "proxy container image changed"

  step "mutation: start only the bot (no build, no pull, no proxy)"
  compose_do -f "$DEPLOY/docker-compose.yml" up -d --no-deps --no-build --pull=never --force-recreate bot ||
    fail "compose could not recreate the bot; the proxy remains stopped and nothing was rolled back. The start intent is preserved for a guarded resume. Inspect the observed state before any manual recovery."
else
  step "mutation: bot already running the candidate; no promotion and no recreate"
fi

step "postcondition: new bot identity and proxy still stopped"
podman container exists "$BOT" >/dev/null 2>&1 || fail "$BOT does not exist after recreation"
container_running "$BOT" || fail "$BOT is not running after recreation"
NEW_BOT_ID=$(container_id "$BOT") || fail "cannot read the new bot container ID"
NEW_BOT_IMAGE=$(container_image_id "$BOT") || fail "cannot read the new bot image"
[ "$NEW_BOT_IMAGE" = "$CANDIDATE_IMAGE_ID" ] ||
  fail "new bot runs $NEW_BOT_IMAGE, expected the candidate $CANDIDATE_IMAGE_ID"
container_running "$PROXY" && fail "$PROXY was started unexpectedly"
[ "$(container_id "$PROXY")" = "$PROXY_CONTAINER_ID" ] || fail "proxy container ID changed"
[ "$(container_image_id "$PROXY")" = "$PROXY_IMAGE_ID" ] || fail "proxy container image changed"
log "new bot container: $NEW_BOT_ID image $NEW_BOT_IMAGE"

step "bounded readiness gate"
wait_ready "$BOT" "$READY_TIMEOUT"
log "readyz: $READY_BODY"

step "scoped startup-log check (readiness is the hard gate; source errors may be legitimate)"
logfile=$TMP_DIR/bot-start.log
timeout --kill-after=2 20 podman logs --tail 300 "$BOT" >"$logfile" 2>&1 || true
if grep -Eq 'panic|fatal|service failed|failed to start|migration failed|migration error|failed to migrate' "$logfile"; then
  grep -E 'panic|fatal|service failed|failed to start|migration failed|migration error|failed to migrate' "$logfile" | tail -20 || true
  fail "startup logs contain a fatal service or migration failure; inspect the logs above; no rollback was performed"
fi
if grep -Eq '"level":"ERROR"' "$logfile"; then
  log_warn "REVIEW REQUIRED: ERROR log lines were printed by the new bot:"
  grep -E '"level":"ERROR"' "$logfile" | tail -20 | cut -c1-300 || true
fi
log "no fatal startup or migration failure lines found"

step "post-start database assertions on a disposable copy (live copy, findings Likely)"
refresh_live_copy || fail "could not obtain an integrity-checked live database copy; the bot was left running for diagnosis"
live_db=$LIVE_COPY/energy.db
if [ -z "${expected_all:-}" ] || [ ! -s "${expected_all:-}" ]; then
  STAGE_TMP=$(mktemp -d /tmp/energymk-rollout-ledger-stage05.XXXXXXXX) || fail "cannot create a scratch directory"
  expected_all=$STAGE_TMP/expected-all
  list_repo_migrations >"$expected_all" || fail "cannot list the repository migrations"
fi
timeout 300 sqlite3 -batch -bail "$live_db" 'SELECT version FROM schema_migrations ORDER BY version;' >"$LIVE_COPY/versions.txt" ||
  fail "cannot read the live ledger copy"
diff -u "$expected_all" "$LIVE_COPY/versions.txt" ||
  fail "live ledger is not exactly 001-021; inspect before any recovery. Migrations are forward-only, so recovery requires a separately authorized restore of the stage-04 backup, not an image-only rollback"
live_count=$(timeout 300 sqlite3 -batch -bail "$live_db" 'SELECT COUNT(*) FROM schema_migrations;') ||
  fail "cannot count the live ledger copy"
[ "$live_count" = "$EXPECTED_CANDIDATE_COUNT" ] || fail "live ledger count is $live_count, expected $EXPECTED_CANDIDATE_COUNT"
notification_tables=$(timeout 300 sqlite3 -batch -bail "$live_db" \
  "SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name IN ('notification_reason_catalogue','notification_suppressions','notification_suppression_totals','notification_suppression_profile_counts','notification_suppression_day_counts','notification_qualified_aggregates');") ||
  fail "cannot inspect the post-migration notification tables"
[ "$notification_tables" = 6 ] || fail "expected 6 notification tables, found $notification_tables"
deliveries_021=$(timeout 300 sqlite3 -batch -bail "$live_db" \
  "SELECT COUNT(*) FROM pragma_table_info('deliveries') WHERE name='terminal_description_version_021';") ||
  fail "cannot inspect the 021 intermediate column"
[ "$deliveries_021" = 0 ] || fail "migration 021 left its intermediate column in place"
terminal_col=$(timeout 300 sqlite3 -batch -bail "$live_db" \
  "SELECT COUNT(*) FROM pragma_table_info('deliveries') WHERE name='terminal_description_version';") ||
  fail "cannot inspect the delivered terminal description column"
[ "$terminal_col" = 1 ] || fail "deliveries.terminal_description_version is missing after migration 021"
reason_row=$(timeout 300 sqlite3 -batch -bail "$live_db" \
  "SELECT COUNT(*) FROM notification_reason_catalogue WHERE code='digest_no_net_changes' AND description_version=1;") ||
  fail "cannot inspect the reason catalogue"
[ "$reason_row" = 1 ] || fail "migration 021 reason 'digest_no_net_changes' is missing"
attempts=$(timeout 300 sqlite3 -batch -bail "$live_db" 'SELECT COUNT(*) FROM source_attempts;') ||
  fail "cannot count source attempts"
results=$(timeout 300 sqlite3 -batch -bail "$live_db" 'SELECT COUNT(*) FROM source_results;') ||
  fail "cannot count source results"
last_success=$(timeout 300 sqlite3 -batch -bail "$live_db" "SELECT COALESCE(MAX(last_success_at),'') FROM source_health;") ||
  fail "cannot read the newest source success timestamp"
log "live copy: ledger 001-021 exactly; $notification_tables notification tables; 021 reason present; attempts=$attempts; results=$results; last_success=${last_success:-<none>}"

save_state "$STATE/stage-05.env" \
  "STAGE05_STAMP=$(q "$STAMP")" \
  "NEW_BOT_CONTAINER_ID=$(q "$NEW_BOT_ID")" \
  "STAGE05_STARTED_UTC=$(q "$START_UTC")" \
  "STAGE05_START_INTENT=$(q "$START_INTENT")" \
  "STAGE05_RESUMED=$(q "$START_INTENT_PRESENT")" \
  "NEW_BOT_IMAGE_ID=$(q "$CANDIDATE_IMAGE_ID")" \
  "LIVE_LEDGER=$(q '001-021')" \
  "LIVE_ATTEMPTS=$(q "$attempts")" \
  "LIVE_RESULTS=$(q "$results")" \
  "LIVE_LAST_SUCCESS=$(q "$last_success")" \
  "LIVE_NOTIFICATION_TABLES=$(q "$notification_tables")"
SUCCESS=1

echo
echo "STAGE 5 RESULT: new bot verified and running; proxy is still stopped."
echo "  bot container: $NEW_BOT_ID ($BOT)"
echo "  bot image:     $CANDIDATE_IMAGE_ID (:latest promoted; old image kept at $BOT_PIN)"
echo "  start:         intent UTC $START_UTC; resumed=$START_INTENT_PRESENT"
echo "  embedded:      exactly $EXPECTED_CANDIDATE_COUNT migrations ending $EXPECTED_CANDIDATE_HIGHEST"
echo "  ledger:        stopped 001-017; live 001-021"
echo "  schema:        $notification_tables notification tables; migration 021 applied; reason catalogue row present"
echo "  ingestion:     attempts=$attempts results=$results last_success=${last_success:-<none>}"
echo "  readyz:        status ready, migrations ok, database ok"
echo "  policy:        $POLICY (env file not edited)"
echo "  state:         $STATE/stage-05.env (start intent $START_INTENT)"
echo "Next (after the controller verifies this output): stage-06-restore-proxy.sh"
