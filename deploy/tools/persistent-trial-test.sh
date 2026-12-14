#!/usr/bin/env bash
# Focused offline checks for the persistent private-trial logging profile.
#
# Uses only synthetic paths, a temporary render copy of the tracked Compose
# definition, and local evidence fixtures. podman-compose `config` renders
# configuration without starting containers. No live service, database, TLS
# material or network endpoint is touched.
#
# Run: deploy/tools/persistent-trial-test.sh

set -uo pipefail
export LC_ALL=C LANG=C

HERE=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd -P) || exit 1
DEPLOY=$(cd -- "$HERE/.." && pwd -P) || exit 1
ROOT=$(cd -- "$DEPLOY/.." && pwd -P) || exit 1
VERIFY=$HERE/verify-persistent-trial.sh
TMP=$(mktemp -d "${TMPDIR:-/tmp}/energymk-persistent-trial.XXXXXX") || exit 1
PASSED=0
FAILED=0
RENDER=
cleanup() {
  [ -z "$RENDER" ] || rm -f -- "$RENDER"
  rm -rf -- "$TMP"
}
trap cleanup EXIT

bad() {
  printf 'FAIL: %s\n' "$*"
  FAILED=$((FAILED + 1))
}
ok() { PASSED=$((PASSED + 1)); }
check() { # $1=condition result $2=description
  if eval "$1"; then ok; else bad "$2"; fi
}

compose_bin=$(command -v podman-compose || true)
[ -n "$compose_bin" ] || { echo "FAIL: podman-compose not found" >&2; exit 1; }

mkdir -p "$TMP/root/data" "$TMP/root/tls" "$TMP/deploy"
printf '%s\n' \
  'ENERGYMK_LOG_LEVEL=info' \
  'ENERGYMK_TELEGRAM_BOT_TOKEN=x' \
  >"$TMP/root/.env"
{
  cat "$TMP/root/.env"
  grep -E '^ENERGYMK_LOG_(LEVEL|FORMAT)=' "$DEPLOY/trial-logging.env.example"
} >"$TMP/root/trial.env"

# Synthetic runtime paths only; the tracked definition keeps /opt defaults.
RENDER=$(mktemp "$DEPLOY/.persistent-trial-render.XXXXXX.yml")
sed "s#/opt/deploy/energy-mk#$TMP/root#g" "$DEPLOY/docker-compose.yml" >"$RENDER"
cp "$DEPLOY/trial-logging.override.yml" "$TMP/deploy/trial-logging.override.yml"
cp "$RENDER" "$TMP/deploy/docker-compose.yml"
grep -q '/opt/deploy/energy-mk' "$DEPLOY/docker-compose.yml" || bad "base Compose lost its production default paths"
check 'grep -q "^ENERGYMK_LOG_LEVEL=debug$" "$DEPLOY/trial-logging.env.example"' "trial env example does not set debug"
check 'grep -q "^ENERGYMK_LOG_FORMAT=json$" "$DEPLOY/trial-logging.env.example"' "trial env example does not set json"
check 'grep -q "driver: journald" "$DEPLOY/trial-logging.override.yml"' "trial override does not select journald"

render() { # env-file files...
  local env_file=$1
  shift
  (cd "$TMP/deploy" &&
    ENERGYMK_LOG_LEVEL=error ENERGYMK_LOG_FORMAT=text \
      "$compose_bin" --env-file "$env_file" "$@" config) 2>/dev/null
}
prod=$(render "$TMP/root/.env" -f docker-compose.yml) || bad "production render failed"
trial1=$(render "$TMP/root/trial.env" -f docker-compose.yml -f trial-logging.override.yml) || bad "trial render failed"
trial2=$(render "$TMP/root/trial.env" -f docker-compose.yml -f trial-logging.override.yml) || bad "second trial render failed"
[ "$trial1" = "$trial2" ] && ok || bad "trial render is not deterministic"

# Remove the one authorized bot logging block for an unrelated-settings diff.
normalize() {
  awk '
    /^  bot:[ \t]*$/ { inbot = 1; print; next }
    /^  [A-Za-z0-9_.-]+:[ \t]*$/ { inbot = 0; logging = 0 }
    inbot && /^    logging:[ \t]*$/ { logging = 1; next }
    logging && /^      / { next }
    { logging = 0; print }
  '
}
printf '%s\n' "$prod" | normalize >"$TMP/prod.norm"
printf '%s\n' "$trial1" | normalize >"$TMP/trial.norm"
cmp -s "$TMP/prod.norm" "$TMP/trial.norm" && ok ||
  bad "trial render changes settings other than the bot logging driver"
printf '%s\n' "$prod" | grep -q 'driver: journald' && bad "production render selects journald" || ok
[ "$(printf '%s\n' "$trial1" | grep -c 'driver: journald')" -eq 1 ] && ok ||
  bad "trial render does not select exactly one journald driver"
printf '%s\n' "$trial1" | awk '
  /^  proxy:[ \t]*$/ { p = 1; next }
  p && /^    logging:/ { exit 1 }
' && ok || bad "proxy gained a logging override"
printf '%s\n' "$trial1" | grep -q '192.168.122.119:8443:443' && ok || bad "bind changed"
printf '%s\n' "$trial1" | grep -q "$TMP/root/data:/data:Z" && ok || bad "data mount changed"
printf '%s\n' "$trial1" | grep -q "$TMP/root/tls:/etc/nginx/tls:ro,Z" && ok || bad "TLS mount changed"
printf '%s\n' "$trial1" | grep -q 'ENERGYMK_TRUSTED_PROXY_CIDR: 172.29.99.2/32' && ok || bad "trusted proxy CIDR changed"
printf '%s\n' "$trial1" | grep -q 'ENERGYMK_DB_PATH: /data/energy.db' && ok || bad "database path changed"
printf '%s\n' "$trial1" | grep -qi 'TRACE' && bad "trial render mentions TRACE" || ok

# --- Evidence verifier fixtures ---------------------------------------------
make_evidence() {
  local dir=$1 phase=${2:-initial} started=2026-12-14T00:00:00Z checked=2026-12-14T00:05:00Z
  rm -rf -- "$dir"
  mkdir -p "$dir"
  printf 'instance_id=synthetic-instance\nstarted_at=%s\nchecked_at=%s\nphase=%s\n' \
    "$started" "$checked" "$phase" >"$dir/instance.env"
  cat >"$dir/journal.env" <<'EOF'
driver=journald
driver_effective=1
SystemMaxUse=100M
SystemMaxFileSize=8M
MaxRetentionSec=3day
ProductionSystemMaxUse=512M
ProductionSystemMaxFileSize=32M
ProductionMaxRetentionSec=14day
EOF
  cat >"$dir/readers.env" <<'EOF'
current=deploy,ops1
rotated=ops1
acl=
group=
runtime=deploy
forwarding=ops1
EOF
  printf 'deploy\nops1\n' >"$dir/approved.txt"
  cat >"$dir/records.jsonl" <<'EOF'
{"time":"2026-12-14T00:01:00Z","level":"DEBUG","component":"app","msg":"schedule poll round completed"}
{"time":"2026-12-14T00:02:00Z","level":"INFO","component":"app","msg":"service started"}
EOF
  cat >"$dir/probe.env" <<'EOF'
health=ok
readyz=ok
https_health=ok
https_readyz=ok
tls_verified=1
proxy_to_bot=ok
instance_active=1
message_sent=0
raw_logs_exported=0
EOF
  cat >"$dir/restore.env" <<'EOF'
restoration=complete
restored_settings=prior
restored_runtime=prior
restored_health=ok
restored_readyz=ok
restored_https=ok
restored_fresh=yes
restored_trace=none
database_restore=0
pinned_definition=verified
saved_evidence_retained=1
EOF
}

verify_ok() {
  local out
  out=$("$VERIFY" --evidence "$1") || { bad "verifier rejected: $2"; return; }
  [[ $out == *"RESULT PASS"* ]] || bad "verifier did not pass: $2"
  [[ $out != *deploy* && $out != *ops1* && $out != *synthetic-instance* &&
    $out != *2026-12-14* && $out != *"schedule poll round completed"* ]] ||
    bad "verifier leaked sensitive evidence: $2"
  ok
}

verify_fail() {
  local out
  out=$("$VERIFY" --evidence "$1" 2>&1)
  if [[ $? -ne 0 && $out == *"RESULT FAIL"* ]]; then ok; else bad "verifier accepted: $2"; fi
}

make_evidence "$TMP/ev"
verify_ok "$TMP/ev" "valid activation evidence"
make_evidence "$TMP/evr" reversal
verify_ok "$TMP/evr" "valid reversal evidence"

make_evidence "$TMP/ev-bad"
printf 'current=deploy,ops1\nrotated=ops1\nacl=\ngroup=deploy,stranger\nruntime=deploy\nforwarding=ops1\n' >"$TMP/ev-bad/readers.env"
out=$("$VERIFY" --evidence "$TMP/ev-bad" 2>&1) || true
[[ $out == *"FAIL readers"* && $out != *stranger* ]] && ok || bad "unauthorized group reader not rejected safely"
verify_fail "$TMP/ev-bad" "unauthorized group reader"

for mutation in \
  'sed -i "s/^driver_effective=1/driver_effective=0/" DIR/journal.env|ineffective driver' \
  'sed -i "s/^SystemMaxUse=100M/SystemMaxUse=infinity/" DIR/journal.env|unbounded size' \
  'sed -i "s/^SystemMaxFileSize=8M/SystemMaxFileSize=32M/" DIR/journal.env|excessive rotation' \
  'sed -i "s/^MaxRetentionSec=3day/MaxRetentionSec=0/" DIR/journal.env|zero age' \
  'sed -i "s/^ProductionMaxRetentionSec=14day/ProductionMaxRetentionSec=infinity/" DIR/journal.env|unbounded production age' \
  'printf "{\\n" >> DIR/records.jsonl|malformed record' \
  'printf "{\\"time\\":\\"2026-12-13T23:00:00Z\\",\\"level\\":\\"DEBUG\\",\\"component\\":\\"app\\",\\"msg\\":\\"schedule freshness changed\\"}\\n" >> DIR/records.jsonl|stale record' \
  'printf "{\\"time\\":\\"2026-12-14T00:03:00Z\\",\\"level\\":\\"TRACE\\",\\"component\\":\\"app\\",\\"msg\\":\\"schedule poll round completed\\"}\\n" >> DIR/records.jsonl|TRACE record' \
  'printf "{\\"time\\":\\"2026-12-14T00:03:00Z\\",\\"level\\":\\"DEBUG\\",\\"component\\":\\"app\\",\\"msg\\":\\"schedule freshness changed\\",\\"chat_id\\":1}\\n" >> DIR/records.jsonl|forbidden field' \
  'sed -i "s/^health=ok/health=bad/" DIR/probe.env|failed probe' \
  'sed -i "s/^restored_https=ok/restored_https=bad/" DIR/restore.env|incomplete restoration'; do
  cmd=${mutation%%|*}
  desc=${mutation#*|}
  phase=initial
  [ "$desc" = "incomplete restoration" ] && phase=reversal
  make_evidence "$TMP/ev-mut" "$phase"
  eval "${cmd//DIR/$TMP/ev-mut}"
  verify_fail "$TMP/ev-mut" "$desc"
done
make_evidence "$TMP/ev-nodebug"
printf '{"time":"2026-12-14T00:02:00Z","level":"INFO","component":"app","msg":"service started"}\n' >"$TMP/ev-nodebug/records.jsonl"
verify_fail "$TMP/ev-nodebug" "missing DEBUG"

# --- Runbook contract --------------------------------------------------------
section() {
  awk -v want="$1" '
    $0 ~ "^## .*" want { inside = 1; next }
    inside && /^## / { exit }
    inside { print }
  ' "$2"
}
for doc in "$DEPLOY/README.md" "$ROOT/docs/local-deployment.md"; do
  body=$(section "Persistent private-trial logging profile" "$doc")
  [[ -n $body ]] || { bad "missing persistent trial section in $doc"; continue; }
  [[ $body == *"-f docker-compose.yml -f trial-logging.override.yml"* ]] &&
    ok || bad "trial section does not require base+override in $doc"
  [[ $body == *"trial-logging.env.example"* ]] && ok || bad "trial section does not name the env example in $doc"
  [[ $body == *"verify-persistent-trial.sh"* ]] && ok || bad "trial section does not name the verifier in $doc"
  if printf '%s\n' "$body" | grep -F 'update-bot.sh' |
    grep -Evq 'Do not use|never use'; then
    bad "trial section instructs the base-only update helper in $doc"
  else
    ok
  fi
done

# Update and recovery invocations retain the override until deliberate reversal.
mkdir -p "$TMP/mockbin"
cat >"$TMP/mockbin/podman" <<'EOF'
#!/usr/bin/env bash
printf '%s\n' "$*" >>"${MOCK_LOG:?}"
EOF
chmod +x "$TMP/mockbin/podman"
: >"$TMP/inv.log"
for action in update recovery; do
  MOCK_LOG=$TMP/inv.log PATH="$TMP/mockbin:$PATH" \
    podman compose --env-file "$TMP/root/trial.env" \
    -f docker-compose.yml -f trial-logging.override.yml \
    up -d --no-build --no-deps --force-recreate bot
done
[ "$(grep -c -- '-f docker-compose.yml -f trial-logging.override.yml' "$TMP/inv.log")" -eq 2 ] &&
  ok || bad "update/recovery invocation did not retain the trial override"

printf '\n%d passed, %d failed\n' "$PASSED" "$FAILED"
[[ $FAILED -eq 0 ]]
