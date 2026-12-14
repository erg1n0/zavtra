#!/usr/bin/env bash
# Offline verifier for the persistent private-trial logging profile evidence.
#
# This script never contacts the host, Podman, the network, or the deployment
# database. It consumes a private evidence directory assembled by the operator
# (or by focused tests) and prints only sanitized aggregate PASS/FAIL lines:
# no reader identities, instance identifiers, timestamps, messages, payloads or
# raw records leave the check.
#
# Evidence layout (all files are plain key=value unless stated):
#   instance.env  instance_id, started_at (RFC3339 UTC), checked_at, phase
#                 (initial|recreated|reversal)
#   journal.env   driver=journald, driver_effective=1,
#                 SystemMaxUse, SystemMaxFileSize, MaxRetentionSec,
#                 ProductionSystemMaxUse, ProductionSystemMaxFileSize,
#                 ProductionMaxRetentionSec
#   readers.env   current, rotated, acl, group, runtime, forwarding
#                 (comma-separated effective principals; empty means none)
#   approved.txt  one explicitly approved principal per line
#   records.jsonl one structured bot record per line
#   probe.env     health=ok, readyz=ok, https_health=ok, https_readyz=ok,
#                 tls_verified=1, proxy_to_bot=ok, instance_active=1,
#                 message_sent=0, raw_logs_exported=0
#   restore.env   required for phase=reversal: restoration=complete,
#                 restored_settings=prior, restored_runtime=prior,
#                 restored_health=ok, restored_readyz=ok, restored_https=ok,
#                 restored_fresh=yes, restored_trace=none,
#                 database_restore=0, pinned_definition=verified,
#                 saved_evidence_retained=1
#
# Usage: verify-persistent-trial.sh --evidence DIR [--help]
#
# See deploy/README.md and docs/local-deployment.md. Actual activation,
# recreation and reversal remain separately authorized operator actions.

set -Eeuo pipefail
umask 077
export LC_ALL=C LANG=C

EVIDENCE=${ENERGYMK_TRIAL_EVIDENCE:-}

usage() {
  cat <<'EOF'
Usage: verify-persistent-trial.sh --evidence DIR [--help]

Verify persistent private-trial logging evidence offline. Only sanitized
aggregate PASS/FAIL lines are printed. This check neither activates nor
changes the deployment.
EOF
}

while (($#)); do
  case $1 in
    --evidence)
      EVIDENCE=${2:-}
      [ -n "$EVIDENCE" ] || { printf 'ERROR: --evidence requires a directory\n' >&2; exit 2; }
      shift 2
      ;;
    -h|--help) usage; exit 0;;
    *) printf 'ERROR: unknown argument\n' >&2; exit 2;;
  esac
done

if [ -z "$EVIDENCE" ] || [ ! -d "$EVIDENCE" ]; then
  printf 'FAIL evidence missing\n'
  printf 'RESULT FAIL\n'
  exit 2
fi

require_tools() {
  local tool
  for tool in awk date python3; do
    command -v "$tool" >/dev/null 2>&1 || {
      printf 'FAIL tools missing\nRESULT FAIL\n'
      exit 2
    }
  done
}

# Read the last value for KEY from a strict KEY=value file.
get_key() {
  awk -v k="$2" '
    /^[ \t]*#/ { next }
    index($0, "=") > 0 {
      key = substr($0, 1, index($0, "=") - 1)
      gsub(/^[ \t]+|[ \t]+$/, "", key)
      if (key == k) {
        val = substr($0, index($0, "=") + 1)
        gsub(/^[ \t]+|[ \t]+$/, "", val)
        found = 1
      }
    }
    END { if (found) printf "%s", val }
  ' "$1"
}

key_present() {
  awk -v k="$2" '
    /^[ \t]*#/ { next }
    index($0, "=") > 0 {
      key = substr($0, 1, index($0, "=") - 1)
      gsub(/^[ \t]+|[ \t]+$/, "", key)
      if (key == k) found = 1
    }
    END { exit(found ? 0 : 1) }
  ' "$1"
}

trim() {
  local v=$1
  v=${v#"${v%%[![:space:]]*}"}
  v=${v%"${v##*[![:space:]]}"}
  printf '%s' "$v"
}

# Convert a finite journald size (K/M/G/T, KiB/MiB/GiB/TiB, KB/MB/GB/TB,
# case-insensitive) to bytes. Rejects empty, zero, negative, infinity and
# percentages.
bytes_of_size() {
  local v num suffix mult=1
  v=${1,,}
  v=${v//[[:space:]]/}
  [ -n "$v" ] || return 1
  [ "$v" != infinity ] || return 1
  [[ $v != *%* ]] || return 1
  if [[ $v =~ ^([0-9]+)(kib|ki|kb|k|mib|mi|mb|m|gib|gi|gb|g|tib|ti|tb|t)?$ ]]; then
    num=${BASH_REMATCH[1]}
    suffix=${BASH_REMATCH[2]}
  else
    return 1
  fi
  case $suffix in
    k|kb|ki|kib) mult=1024;;
    m|mb|mi|mib) mult=$((1024 ** 2));;
    g|gb|gi|gib) mult=$((1024 ** 3));;
    t|tb|ti|tib) mult=$((1024 ** 4));;
    '') mult=1;;
    *) return 1;;
  esac
  num=$((10#$num))
  [ "$num" -gt 0 ] || return 1
  printf '%s' "$((num * mult))"
}

# Convert a finite journald time span to seconds. Rejects empty, zero,
# negative, infinity and percentages.
seconds_of_span() {
  local v num suffix mult=1
  v=${1,,}
  v=${v//[[:space:]]/}
  [ -n "$v" ] || return 1
  [ "$v" != infinity ] || return 1
  [[ $v != *%* ]] || return 1
  if [[ $v =~ ^([0-9]+)(seconds|second|secs|sec|s|minutes|minute|mins|min|m|hours|hour|hrs|hr|h|days|day|d|weeks|week|w)?$ ]]; then
    num=${BASH_REMATCH[1]}
    suffix=${BASH_REMATCH[2]}
  else
    return 1
  fi
  case $suffix in
    s|sec|secs|second|seconds|'') mult=1;;
    m|min|mins|minute|minutes) mult=60;;
    h|hr|hrs|hour|hours) mult=3600;;
    d|day|days) mult=86400;;
    w|week|weeks) mult=604800;;
    *) return 1;;
  esac
  num=$((10#$num))
  [ "$num" -gt 0 ] || return 1
  printf '%s' "$((num * mult))"
}

check_policy_category() {
  local ok=1 size file age
  # Trial ceilings: SystemMaxUse <= 256 MiB, SystemMaxFileSize <= 16 MiB,
  # MaxRetentionSec > 0 and <= 7 days.
  size=$(get_key "$EVIDENCE/journal.env" SystemMaxUse)
  if b=$(bytes_of_size "$size") && [ "$b" -le $((256 * 1024 * 1024)) ]; then :; else ok=0; fi
  file=$(get_key "$EVIDENCE/journal.env" SystemMaxFileSize)
  if b=$(bytes_of_size "$file") && [ "$b" -le $((16 * 1024 * 1024)) ]; then :; else ok=0; fi
  age=$(get_key "$EVIDENCE/journal.env" MaxRetentionSec)
  if s=$(seconds_of_span "$age") && [ "$s" -ge 1 ] && [ "$s" -le $((7 * 86400)) ]; then :; else ok=0; fi
  # The equivalent production policy must also be finite and positive.
  size=$(get_key "$EVIDENCE/journal.env" ProductionSystemMaxUse)
  if b=$(bytes_of_size "$size") && [ "$b" -gt 0 ]; then :; else ok=0; fi
  file=$(get_key "$EVIDENCE/journal.env" ProductionSystemMaxFileSize)
  if b=$(bytes_of_size "$file") && [ "$b" -gt 0 ]; then :; else ok=0; fi
  age=$(get_key "$EVIDENCE/journal.env" ProductionMaxRetentionSec)
  if s=$(seconds_of_span "$age") && [ "$s" -ge 1 ]; then :; else ok=0; fi
  if [ "$(get_key "$EVIDENCE/journal.env" driver)" = journald ] &&
    [ "$(get_key "$EVIDENCE/journal.env" driver_effective)" = 1 ]; then :; else ok=0; fi
  if [ "$ok" -eq 1 ]; then
    printf 'PASS policy driver=journald effective=yes limits=in-range production=finite\n'
  else
    printf 'FAIL policy\n'
  fi
  [ "$ok" -eq 1 ]
}

check_readers_category() {
  local ok=1 src value principal checked=0 approved_count=0
  local -A approved=()
  local -a principals=()
  if [ ! -r "$EVIDENCE/approved.txt" ]; then
    printf 'FAIL readers\n'
    return 1
  fi
  while IFS= read -r principal || [ -n "$principal" ]; do
    principal=$(trim "$principal")
    [ -n "$principal" ] || continue
    case $principal in \#*) continue;; esac
    approved["$principal"]=1
    approved_count=$((approved_count + 1))
  done <"$EVIDENCE/approved.txt"
  [ "$approved_count" -gt 0 ] || ok=0
  for src in current rotated acl group runtime forwarding; do
    key_present "$EVIDENCE/readers.env" "$src" || { ok=0; continue; }
    value=$(get_key "$EVIDENCE/readers.env" "$src")
    IFS=',' read -r -a principals <<<"$value"
    for principal in "${principals[@]}"; do
      principal=$(trim "$principal")
      [ -n "$principal" ] || continue
      checked=$((checked + 1))
      [ -n "${approved[$principal]:-}" ] || ok=0
    done
  done
  if [ "$ok" -eq 1 ]; then
    printf 'PASS readers sources=6 approved=%d checked=%d unauthorized=0\n' "$approved_count" "$checked"
  else
    printf 'FAIL readers\n'
  fi
  [ "$ok" -eq 1 ]
}

check_instance_category() {
  local phase started checked
  if [ ! -r "$EVIDENCE/instance.env" ]; then
    printf 'FAIL instance\n'
    return 1
  fi
  phase=$(get_key "$EVIDENCE/instance.env" phase)
  started=$(get_key "$EVIDENCE/instance.env" started_at)
  checked=$(get_key "$EVIDENCE/instance.env" checked_at)
  if [ -z "$(get_key "$EVIDENCE/instance.env" instance_id)" ]; then
    printf 'FAIL instance\n'
    return 1
  fi
  case $phase in initial|recreated|reversal) :;; *) printf 'FAIL instance\n'; return 1;; esac
  if ! date -u -d "$started" +%s >/dev/null 2>&1 ||
    ! date -u -d "$checked" +%s >/dev/null 2>&1; then
    printf 'FAIL instance\n'
    return 1
  fi
  if [ "$(date -u -d "$checked" +%s)" -lt "$(date -u -d "$started" +%s)" ]; then
    printf 'FAIL instance\n'
    return 1
  fi
  printf 'PASS instance phase=%s boundaries=parsed\n' "$phase"
}

check_records_category() {
  local started checked summary malformed stale trace debug diag forbidden
  if [ ! -r "$EVIDENCE/records.jsonl" ] || [ ! -r "$EVIDENCE/instance.env" ]; then
    printf 'FAIL records\n'
    return 1
  fi
  started=$(get_key "$EVIDENCE/instance.env" started_at)
  checked=$(get_key "$EVIDENCE/instance.env" checked_at)
  summary=$(python3 - "$EVIDENCE/records.jsonl" "$started" "$checked" <<'PY'
import json
import sys
from datetime import datetime, timedelta, timezone

path, started_s, checked_s = sys.argv[1:4]


def parse(ts):
    if not isinstance(ts, str):
        raise ValueError
    text = ts.strip()
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    value = datetime.fromisoformat(text)
    if value.tzinfo is None:
        raise ValueError
    return value.astimezone(timezone.utc)


started = parse(started_s)
checked = parse(checked_s)
limit = started + timedelta(minutes=10)
allowed = {
    "schedule poll round completed",
    "schedule operator outcome changed",
    "schedule freshness changed",
    "schedule emergency evidence changed",
    "schedule source selection changed",
}
forbidden = {
    "token", "chat_id", "user_id", "username", "message", "payload",
    "headers", "sql", "dsn", "password", "secret", "session", "cookie",
    "ip", "email", "body", "raw", "error", "err", "stack",
}

malformed = stale = trace = debug = diag = forbidden_hits = total = 0


def contains_forbidden(value):
    if isinstance(value, dict):
        for key, item in value.items():
            if str(key).lower() in forbidden:
                return True
            if contains_forbidden(item):
                return True
    elif isinstance(value, list):
        return any(contains_forbidden(item) for item in value)
    return False


with open(path, "r", encoding="utf-8") as handle:
    for raw in handle:
        line = raw.strip()
        if not line:
            continue
        total += 1
        try:
            record = json.loads(line)
        except Exception:
            malformed += 1
            continue
        if not isinstance(record, dict) or not all(
            key in record for key in ("time", "level", "msg", "component")
        ):
            malformed += 1
            continue
        if contains_forbidden(record):
            forbidden_hits += 1
        try:
            stamp = parse(record["time"])
        except Exception:
            malformed += 1
            continue
        if stamp < started or stamp > limit or stamp > checked:
            stale += 1
        level = str(record["level"]).upper()
        if level == "TRACE":
            trace += 1
        if level == "DEBUG":
            debug += 1
            if str(record.get("msg", "")) in allowed:
                diag += 1
print(f"total={total}")
print(f"malformed={malformed}")
print(f"stale={stale}")
print(f"trace={trace}")
print(f"debug={debug}")
print(f"diag={diag}")
print(f"forbidden={forbidden_hits}")
PY
  ) || {
    printf 'FAIL records\n'
    return 1
  }
  malformed=$(awk -F= '$1=="malformed"{print $2}' <<<"$summary")
  stale=$(awk -F= '$1=="stale"{print $2}' <<<"$summary")
  trace=$(awk -F= '$1=="trace"{print $2}' <<<"$summary")
  debug=$(awk -F= '$1=="debug"{print $2}' <<<"$summary")
  diag=$(awk -F= '$1=="diag"{print $2}' <<<"$summary")
  forbidden=$(awk -F= '$1=="forbidden"{print $2}' <<<"$summary")
  if [ "${malformed:-1}" -eq 0 ] && [ "${stale:-1}" -eq 0 ] &&
    [ "${trace:-1}" -eq 0 ] && [ "${forbidden:-1}" -eq 0 ] &&
    [ "${debug:-0}" -ge 1 ] && [ "${diag:-0}" -ge 1 ]; then
    printf 'PASS records debug=%s diagnostic=%s malformed=0 stale=0 trace=0 forbidden=0\n' "$debug" "$diag"
    return 0
  fi
  printf 'FAIL records\n'
  return 1
}

check_probe_category() {
  local ok=1 key want
  if [ ! -r "$EVIDENCE/probe.env" ]; then
    printf 'FAIL probes\n'
    return 1
  fi
  for key in health readyz https_health https_readyz proxy_to_bot; do
    [ "$(get_key "$EVIDENCE/probe.env" "$key")" = ok ] || ok=0
  done
  [ "$(get_key "$EVIDENCE/probe.env" tls_verified)" = 1 ] || ok=0
  [ "$(get_key "$EVIDENCE/probe.env" instance_active)" = 1 ] || ok=0
  [ "$(get_key "$EVIDENCE/probe.env" message_sent)" = 0 ] || ok=0
  [ "$(get_key "$EVIDENCE/probe.env" raw_logs_exported)" = 0 ] || ok=0
  if [ "$ok" -eq 1 ]; then
    printf 'PASS probes health=ok readiness=ok https=verified tls=yes messages=0 raw_export=0\n'
  else
    printf 'FAIL probes\n'
  fi
  [ "$ok" -eq 1 ]
}

check_restoration_category() {
  local phase ok=1 key want
  phase=$(get_key "$EVIDENCE/instance.env" phase)
  if [ "$phase" != reversal ]; then
    printf 'PASS restoration not-required\n'
    return 0
  fi
  if [ ! -r "$EVIDENCE/restore.env" ]; then
    printf 'FAIL restoration\n'
    return 1
  fi
  [ "$(get_key "$EVIDENCE/restore.env" restoration)" = complete ] || ok=0
  [ "$(get_key "$EVIDENCE/restore.env" restored_settings)" = prior ] || ok=0
  [ "$(get_key "$EVIDENCE/restore.env" restored_runtime)" = prior ] || ok=0
  [ "$(get_key "$EVIDENCE/restore.env" restored_health)" = ok ] || ok=0
  [ "$(get_key "$EVIDENCE/restore.env" restored_readyz)" = ok ] || ok=0
  [ "$(get_key "$EVIDENCE/restore.env" restored_https)" = ok ] || ok=0
  [ "$(get_key "$EVIDENCE/restore.env" restored_fresh)" = yes ] || ok=0
  [ "$(get_key "$EVIDENCE/restore.env" restored_trace)" = none ] || ok=0
  [ "$(get_key "$EVIDENCE/restore.env" database_restore)" = 0 ] || ok=0
  [ "$(get_key "$EVIDENCE/restore.env" pinned_definition)" = verified ] || ok=0
  [ "$(get_key "$EVIDENCE/restore.env" saved_evidence_retained)" = 1 ] || ok=0
  if [ "$ok" -eq 1 ]; then
    printf 'PASS restoration complete settings=prior runtime=prior evidence=retained\n'
  else
    printf 'FAIL restoration\n'
  fi
  [ "$ok" -eq 1 ]
}

require_tools
FAILED=0
check_policy_category || FAILED=1
check_instance_category || FAILED=1
check_records_category || FAILED=1
check_readers_category || FAILED=1
check_probe_category || FAILED=1
check_restoration_category || FAILED=1
if [ "$FAILED" -eq 0 ]; then
  printf 'RESULT PASS\n'
  exit 0
fi
printf 'RESULT FAIL\n'
exit 1
