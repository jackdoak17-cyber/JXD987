#!/usr/bin/env bash
set -euo pipefail
umask 077

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
source "$ROOT/scripts/vps/common.sh"
verify_runtime_manifest_or_exit "$0"
require_default_trial_lock_paths_or_exit
require_no_cron_transition
require_runtime_manifest_entries_or_exit "$0" \
  "scripts/leaderboard_dedicated_lane_check.py" \
  "scripts/leaderboard_dedicated_lane_recovery.py" \
  "scripts/leaderboard_shadow_worker.py"

ENV_FILE="${LEADERBOARD_SHADOW_ENV_FILE:-/etc/oddssearch/leaderboard-shadow.env}"
PLATFORM_ENV_FILE="${LEADERBOARD_DEDICATED_PLATFORM_ENV_FILE:-/opt/odds-sync/JXD987/.env}"
STATE_DIRECTORY="${LEADERBOARD_DEDICATED_LANE_STATE_DIR:-/var/lib/oddssearch/leaderboard-dedicated-lane}"
RECEIPT_DIRECTORY="${LEADERBOARD_DEDICATED_LANE_RECEIPT_DIR:-/var/lib/oddssearch/leaderboard-dedicated-lane/receipts}"
LAST_RUN_STATE="$STATE_DIRECTORY/last-run.json"
LANE_QUARANTINE="$STATE_DIRECTORY/quarantine.json"

recovery_mode=false
recovery_receipt_id=""
recovery_run_id=""
if [[ $# -gt 0 ]]; then
  if [[ $# -ne 3 || $1 != "--recover-completed" ||
        ! $2 =~ ^[0-9]{8}T[0-9]{6}Z-[0-9a-f]{16}$ ||
        ! $3 =~ ^[1-9][0-9]*$ ]]; then
    echo "usage: $0 [--recover-completed RECEIPT_ID RUN_ID]" >&2
    exit 2
  fi
  recovery_mode=true
  recovery_receipt_id="$2"
  recovery_run_id="$3"
fi

[[ $(id -u) == 0 ]] || { echo "dedicated lane requires root" >&2; exit 1; }
[[ -r "$ENV_FILE" && -r "$PLATFORM_ENV_FILE" ]] || {
  echo "dedicated lane environment is unavailable" >&2; exit 1;
}
mkdir -p -m 0700 "$STATE_DIRECTORY" "$RECEIPT_DIRECTORY"
[[ ! -L "$STATE_DIRECTORY" && ! -L "$RECEIPT_DIRECTORY" ]] || exit 1

# Load the platform key first, then restore the worker's reviewed database and
# release settings from its narrower environment.
set -a
# shellcheck disable=SC1090
source "$PLATFORM_ENV_FILE"
# shellcheck disable=SC1090
source "$ENV_FILE"
set +a
require_default_trial_lock_paths_or_exit
: "${SUPABASE_URL:?Supabase metrics URL is required}"
: "${SUPABASE_SERVICE_ROLE_KEY:?Supabase metrics key is required}"
: "${LEADERBOARD_SHADOW_RELEASE_SHA:?reviewed worker release is required}"
[[ "$LEADERBOARD_SHADOW_RELEASE_SHA" =~ ^[0-9a-f]{40}$ ]] || exit 1
export LEADERBOARD_DEDICATED_LANE_RELEASE_SHA="$LEADERBOARD_SHADOW_RELEASE_SHA"

scope_args=(--league-ids "8,9,82,301,384,564")
if [[ -n ${LEADERBOARD_DEDICATED_LANE_COHORT:-} ]]; then
  if [[ ! $LEADERBOARD_DEDICATED_LANE_COHORT =~ ^([1-9][0-9]*)/([1-9][0-9]*)$ ]]; then
    echo "dedicated lane cohort scope must be league/season" >&2
    exit 1
  fi
  scope_args=(
    --league-id "${BASH_REMATCH[1]}"
    --season-id "${BASH_REMATCH[2]}"
    --cohort-limit 1
  )
fi

exec 9<"$TRIAL_WORKER_LOCK"
check_trial_lock_fd worker "$TRIAL_WORKER_LOCK" 9
flock -n 9 || exit 0
if has_quarantine_marker "$TRIAL_WORKER_LOCK"; then
  echo "dedicated lane blocked by quarantine" >&2
  exit 1
fi
auto_recovery_mode=false
if [[ $recovery_mode == false && ( -e "$LANE_QUARANTINE" || -L "$LANE_QUARANTINE" ) ]]; then
  auto_recovery_mode=true
fi
if [[ $recovery_mode == true && ! -f "$LANE_QUARANTINE" ]]; then
  echo "dedicated lane recovery requires its retained quarantine" >&2
  exit 1
fi

receipt_id="$(date -u +%Y%m%dT%H%M%SZ)-$(openssl rand -hex 8)"
receipt="$RECEIPT_DIRECTORY/$receipt_id.json"
work="$(mktemp -d "$STATE_DIRECTORY/.run.XXXXXX")"
cleanup() { rm -r -- "$work" 2>/dev/null || true; }
trap cleanup EXIT

log_admission_failure() {
  python3 - "$1" "$2" <<'PY' >&2
import datetime,json,sys
try:
    reason=json.load(open(sys.argv[1],encoding='utf-8')).get('reason','')
except (OSError,ValueError,TypeError):
    reason=''
codes=(
    ('latest source cycle is not a successful matching release','source_release_mismatch'),
    ('latest source cycle is stale for worker admission','source_stale'),
    ('database admission found nonzero idle_in_transaction','idle_transaction'),
    ('database admission found nonzero lock_waiters','lock_waiter'),
    ('pipeline state is outside the green-or-p95 lane envelope','resource_envelope'),
    ('disk resource evidence is not fresh enough','disk_evidence_stale'),
    ('canceling statement due to lock timeout','resource_lock_timeout'),
)
code=next((value for prefix,value in codes if reason.startswith(prefix)),
          'other_preflight_rejection')
when=datetime.datetime.now(datetime.timezone.utc).isoformat(timespec='seconds')
print(f'{when} dedicated leaderboard lane ADMISSION_DENIED phase={sys.argv[2]} reason_code={code}')
PY
}

recover_completed_run() {
    if [[ -n $recovery_run_id ]]; then
      if ! "$ROOT/.venv/bin/python3" "$ROOT/scripts/leaderboard_dedicated_lane_check.py" recover \
        --run-id "$recovery_run_id" --receipt-id "$recovery_receipt_id" \
        >"$work/database-recovery.json"; then
        log_admission_failure "$work/database-recovery.json" recovery
        return 75
      fi
    else
      if ! "$ROOT/.venv/bin/python3" "$ROOT/scripts/leaderboard_dedicated_lane_check.py" recover-auto \
        --receipt-id "$recovery_receipt_id" >"$work/database-recovery.json"; then
        log_admission_failure "$work/database-recovery.json" auto_recovery
        return 75
      fi
    fi
    if python3 - "$work/database-recovery.json" <<'PY'
import json,sys
value=json.load(open(sys.argv[1],encoding='utf-8'))
raise SystemExit(0 if value.get('ok') is True and value.get('mode')=='recover-empty' else 1)
PY
    then
      "$ROOT/.venv/bin/python3" "$ROOT/scripts/leaderboard_dedicated_lane_recovery.py" \
        --empty --quarantine "$LANE_QUARANTINE" \
        --receipt "$RECEIPT_DIRECTORY/$recovery_receipt_id.json" \
        --receipt-id "$recovery_receipt_id" \
        --database-evidence "$work/database-recovery.json"
      return 0
    fi
    read -r recovery_run_id recovery_release_sha < <(python3 - "$work/database-recovery.json" <<'PY'
import json,re,sys
value=json.load(open(sys.argv[1],encoding='utf-8'))
run=value.get('run') or {}
run_id=run.get('run_id')
release_sha=run.get('release_sha')
if type(run_id) is not int or run_id <= 0: raise SystemExit(1)
if not isinstance(release_sha,str) or not re.fullmatch(r'[0-9a-f]{40}',release_sha):
    raise SystemExit(1)
print(run_id,release_sha)
PY
 )
    "$ROOT/.venv/bin/python3" "$ROOT/scripts/leaderboard_dedicated_lane_recovery.py" \
      --quarantine "$LANE_QUARANTINE" \
      --receipt "$RECEIPT_DIRECTORY/$recovery_receipt_id.json" \
      --last-run "$LAST_RUN_STATE" \
      --receipt-id "$recovery_receipt_id" \
      --run-id "$recovery_run_id" \
      --release-sha "$recovery_release_sha" \
      --database-evidence "$work/database-recovery.json"
}

if [[ $recovery_mode == true ]]; then
  run_with_database_heavy_lock 0 recover_completed_run
  echo "dedicated leaderboard lane RECOVERED receipt=$recovery_receipt_id run_id=$recovery_run_id"
  exit 0
fi

if [[ $auto_recovery_mode == true ]]; then
  recovery_receipt_id="$("$ROOT/.venv/bin/python3" - "$LANE_QUARANTINE" "$ROOT" <<'PY'
import re,sys
sys.path.insert(0,sys.argv[2])
from scripts.leaderboard_dedicated_lane_recovery import read_private_json
marker=read_private_json(__import__('pathlib').Path(sys.argv[1]))
receipt_id=marker.get('receipt_id')
if marker.get('state') not in ('worker_started','worker_completed') \
   or not isinstance(receipt_id,str) \
   or not re.fullmatch(r'\d{8}T\d{6}Z-[0-9a-f]{16}',receipt_id):
    raise SystemExit('retained quarantine identity is invalid')
print(receipt_id)
PY
)"
  recovery_run_id=""
  run_with_database_heavy_lock 0 recover_completed_run
  echo "dedicated leaderboard lane AUTO-RECOVERED receipt=$recovery_receipt_id"
  exit 0
fi

# Check admission inside the same database-heavy lease as publication.
# A guarded source worker cannot enter between the last check and worker start.
admit_one() {
# Begin bounded ordinary admission recheck.
if ! "$ROOT/.venv/bin/python3" "$ROOT/scripts/leaderboard_dedicated_lane_check.py" before \
  >"$work/database-before.json"; then
  # Preserve a concise, secret-free code before the temporary verdict is removed.
  log_admission_failure "$work/database-before.json" before
  if python3 - "$work/database-before.json" <<'PY'
import json,sys
try:
    result=json.load(open(sys.argv[1],encoding='utf-8'))
except (OSError,ValueError,TypeError):
    result={}
allowed={
    'database admission found nonzero idle_in_transaction',
    'database admission found nonzero lock_waiters',
}
raise SystemExit(0 if result.get('ok') is False and result.get('reason') in allowed else 1)
PY
  then
    sleep 4
    if ! "$ROOT/.venv/bin/python3" "$ROOT/scripts/leaderboard_dedicated_lane_check.py" before \
      >"$work/database-before-recheck.json"; then
      log_admission_failure "$work/database-before-recheck.json" recheck
      exit 75
    fi
    mv -- "$work/database-before-recheck.json" "$work/database-before.json"
  else
    exit 75
  fi
fi
# End bounded ordinary admission recheck.
}

run_one() {
  admit_one || return "$?"
  python3 - "$LANE_QUARANTINE" "$receipt_id" <<'PY'
import json,os,sys
fd=os.open(sys.argv[1],os.O_WRONLY|os.O_CREAT|os.O_EXCL|os.O_NOFOLLOW,0o600)
with os.fdopen(fd,'w') as target:
    json.dump({'receipt_id':sys.argv[2],'state':'worker_started'},target,sort_keys=True)
    target.write('\n');target.flush();os.fsync(target.fileno())
PY
  export LEADERBOARD_DEDICATED_LANE_TOKEN
  LEADERBOARD_DEDICATED_LANE_TOKEN="$(openssl rand -hex 16)"
  "$ROOT/.venv/bin/python3" "$ROOT/scripts/leaderboard_shadow_worker.py" run-once \
    --allow-source-p95-yellow --fixture-limit 50 --max-seconds 180 \
    --capture-limit 25 --cohort-limit 8 --job-limit 25 \
    "${scope_args[@]}" >"$work/worker.json"
}

set +e
run_with_database_heavy_lock 0 run_one
worker_status=$?
set -e
if (( worker_status == 75 )); then
  echo "[SKIPPED] source or database-heavy lane has priority" >&2
  exit 75
elif (( worker_status != 0 )); then
  exit "$worker_status"
fi

run_id="$(python3 - "$work/worker.json" <<'PY'
import json,sys
value=json.load(open(sys.argv[1],encoding='utf-8'))
run_id=value.get('run_id')
if type(run_id) is not int or run_id <= 0: raise SystemExit(1)
print(run_id)
PY
)"
python3 - "$LANE_QUARANTINE" "$receipt_id" "$run_id" "$LEADERBOARD_SHADOW_RELEASE_SHA" <<'PY'
import json,os,pathlib,sys,tempfile
marker,receipt_id,run_id,release_sha=sys.argv[1:]
target=pathlib.Path(marker)
current=json.loads(target.read_text(encoding='utf-8'))
if current != {'receipt_id':receipt_id,'state':'worker_started'}: raise SystemExit(1)
value={'receipt_id':receipt_id,'state':'worker_completed','run_id':int(run_id),'release_sha':release_sha}
fd,temp=tempfile.mkstemp(prefix='.'+target.name+'.',dir=target.parent)
os.fchmod(fd,0o600)
with os.fdopen(fd,'w') as stream:
  json.dump(value,stream,sort_keys=True);stream.write('\n');stream.flush();os.fsync(stream.fileno())
os.replace(temp,target)
directory=os.open(target.parent,os.O_RDONLY|os.O_DIRECTORY)
try: os.fsync(directory)
finally: os.close(directory)
PY
"$ROOT/.venv/bin/python3" "$ROOT/scripts/leaderboard_dedicated_lane_check.py" after \
  --run-id "$run_id" >"$work/database-after.json"

# Persist the exact successful database result before releasing the fence.
# Host telemetry is useful evidence, but it cannot turn a fully committed,
# fully acknowledged database run into an "incomplete" run.
python3 - "$receipt_id" "$run_id" "$work" "$receipt" "$LAST_RUN_STATE" <<'PY'
import datetime,json,os,pathlib,sys,tempfile
receipt_id,run_id,work,receipt,last=sys.argv[1:]
work=pathlib.Path(work)
finished_at=datetime.datetime.now(datetime.timezone.utc).isoformat().replace('+00:00','Z')
value={
  'ok':True,'receipt_id':receipt_id,'run_id':int(run_id),
  'finished_at':finished_at,
  'state':'database_verified',
  'database_before':json.loads((work/'database-before.json').read_text()),
  'worker':json.loads((work/'worker.json').read_text()),
  'database_after':json.loads((work/'database-after.json').read_text()),
}
for target,document in ((pathlib.Path(receipt),value),(pathlib.Path(last),{
    'receipt_id':receipt_id,'run_id':int(run_id),'finished_at':finished_at})):
  fd,temp=tempfile.mkstemp(prefix='.'+target.name+'.',dir=target.parent)
  os.fchmod(fd,0o600)
  with os.fdopen(fd,'w') as stream:
    json.dump(document,stream,sort_keys=True);stream.write('\n');stream.flush();os.fsync(stream.fileno())
  os.replace(temp,target)
  directory=os.open(target.parent,os.O_RDONLY|os.O_DIRECTORY)
  try: os.fsync(directory)
  finally: os.close(directory)
PY

# Removal acknowledges the already verified database run. Only open, failed,
# or unverifiable work retains quarantine.
rm -- "$LANE_QUARANTINE"
sync "$STATE_DIRECTORY"

echo "dedicated leaderboard lane PASS receipt=$receipt run_id=$run_id"
