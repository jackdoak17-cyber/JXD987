#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
# shellcheck source=./common.sh
source "${SCRIPT_DIR}/common.sh"
verify_runtime_manifest_or_exit "$0"
require_default_trial_lock_paths_or_exit
require_no_cron_transition
require_runtime_manifest_entries_or_exit "$0" \
  "config/league_ids.txt" \
  "scripts/reconcile_stats_provider_queue.py"

# The cron entry injects the transaction-pool URL for the bounded source job.
# Keep it before the repository environment is loaded, then use the same URL
# for the one-statement completion heartbeat.  A short INSERT does not need a
# reserved session-pool connection, and using one can deadlock its own evidence
# write while the source worker legitimately occupies the small transaction
# pool with bounded parallel database work.
STATS_RECONCILE_TRANSACTION_DATABASE_URL="${SUPABASE_DB_URL_SESSION:-}"
if [[ -f "${REPO_ROOT}/.env" ]]; then
  set -a
  # shellcheck disable=SC1091
  source "${REPO_ROOT}/.env"
  set +a
fi
if [[ -n "${STATS_RECONCILE_TRANSACTION_DATABASE_URL}" ]]; then
  export OPERATIONS_CHECK_RUNNER_DATABASE_URL="${STATS_RECONCILE_TRANSACTION_DATABASE_URL}"
fi
require_default_trial_lock_paths_or_exit

export PYTHONPATH="${REPO_ROOT}"
export REPO_ROOT
export STATS_RECONCILE_LEAGUES="${STATS_RECONCILE_LEAGUES:-$(supported_league_csv)}"
# Keep each historical lock hold below the live settlement cadence, then leave
# a real handoff window for the scheduled writers. Operators can raise these
# values for an isolated maintenance window, but the production defaults are
# deliberately live-safe. Provider fetch is bulked, and candidate ordering
# plus the cohort cap keeps the larger batch within a bounded projection
# fan-out. The global wrapper still refuses to start when the remaining lease
# is too short.
export STATS_RECONCILE_BATCH_SIZE="${STATS_RECONCILE_BATCH_SIZE:-20}"
export STATS_RECONCILE_MAX_COHORTS="${STATS_RECONCILE_MAX_COHORTS:-2}"
# Retry delay after a live writer owns the lock. The scheduler gate below
# decides whether a new batch may begin; this delay is not the handoff policy.
export STATS_RECONCILE_SLEEP_SECONDS="${STATS_RECONCILE_SLEEP_SECONDS:-60}"
# A foreground job polls for the canonical lock while this historical worker
# drains. Leave a short deterministic handoff after every successful batch so
# the foreground waiter can acquire it instead of being starved by this loop.
export STATS_RECONCILE_SUCCESS_HANDOFF_SECONDS="${STATS_RECONCILE_SUCCESS_HANDOFF_SECONDS:-75}"
export STATS_RECONCILE_LIVE_TICK_SECONDS="${STATS_RECONCILE_LIVE_TICK_SECONDS:-900}"
# The live settlement normally owns the spool for several minutes after the
# quarter-hour tick. Do not race that work; begin historical reconciliation
# after this guard and let the canonical lease cap the run before the next
# tick.
export STATS_RECONCILE_LIVE_SETTLEMENT_GUARD_SECONDS="${STATS_RECONCILE_LIVE_SETTLEMENT_GUARD_SECONDS:-420}"
export STATS_RECONCILE_LIVE_GRACE_SECONDS="${STATS_RECONCILE_LIVE_GRACE_SECONDS:-60}"
export STATS_RECONCILE_MAX_HOLD_SECONDS="${STATS_RECONCILE_MAX_HOLD_SECONDS:-600}"
# Production evidence showed a 50-fixture batch could exceed the available
# lease and repeatedly reacquire the spool before a waiting P3 publisher. A
# 20-fixture, two-cohort batch fits the measured live window, and the handoff
# is longer than four foreground 15-second retry intervals.
export ODDS_SYNC_MIN_NORMAL_LEASE_SECONDS="${STATS_RECONCILE_MIN_LEASE_SECONDS:-270}"
# An otherwise idle tail of the live-safe window can carry at most two newly
# finished fixtures or due first confirmations. The canonical wrapper checks
# the actual remaining lease again after both locks and before provider work.
STATS_RECONCILE_SHORT_MIN_LEASE_SECONDS=150
STATS_RECONCILE_SHORT_MAX_HOLD_SECONDS=120
export STATS_RECONCILE_REPORT="${STATS_RECONCILE_REPORT:-/tmp/stats_reconcile_provider_batch.json}"
export STATS_RECONCILE_RUN_LOG="${STATS_RECONCILE_RUN_LOG:-/tmp/stats_reconcile_provider_batch.log}"
export STATS_RECONCILE_TIMING_FILE="${STATS_RECONCILE_TIMING_FILE:-/tmp/stats_reconcile_provider_batch.timing.$$}"
if [[ "${STATS_RECONCILE_SUPERVISOR_LOCK:-$STATS_SUPERVISOR_LOCK}" != "$STATS_SUPERVISOR_LOCK" ]]; then
  log_error "statistics reconciliation supervisor lock differs from the shared path"
  exit 1
fi
export STATS_RECONCILE_SUPERVISOR_LOCK="$STATS_SUPERVISOR_LOCK"
# Existing source reconciliation is the priority workload. If a bounded
# leaderboard publication is already in flight, wait just beyond its 30-second
# ceiling; while waiting we do not hold the canonical SQLite writer lock.
export STATS_RECONCILE_DB_HEAVY_LOCK_WAIT_SECONDS="${STATS_RECONCILE_DB_HEAVY_LOCK_WAIT_SECONDS:-35}"
export RUNTIME_RELEASE_ID="${RUNTIME_RELEASE_ID:-$(runtime_release_id)}"

if [[ ! -f "$STATS_SUPERVISOR_LOCK" || -L "$STATS_SUPERVISOR_LOCK" || ! -O "$STATS_SUPERVISOR_LOCK" ]]; then
  log_error "statistics reconciliation supervisor lock must be an existing owned file"
  exit 1
fi
exec 9<"$STATS_SUPERVISOR_LOCK"
if ! flock --nonblock 9; then
  log_info "[SKIPPED] stats reconciliation supervisor already running"
  exit 0
fi

# A reviewed immutable source release registers its exact manifest before its
# first provider read. A different active trial is a recorded conflict and
# cannot silently make the publisher accept an unregistered source release.
source_manifest_sha1="$(hash_file "$RUNTIME_MANIFEST_PATH")"
if [[ "$source_manifest_sha1" != "$RUNTIME_RELEASE_ID"* ]]; then
  log_error "source manifest identity changed before trial registration"
  exit 1
fi
if ! source_control_json="$(psql "$OPERATIONS_CHECK_RUNNER_DATABASE_URL" -XAt \
  -v ON_ERROR_STOP=1 -v release_id="$RUNTIME_RELEASE_ID" \
  -v manifest_sha1="$source_manifest_sha1" <<'SQL'
select leaderboard_shadow_v1.register_reviewed_source_trial_v1(
  :'release_id',:'manifest_sha1',
  'reviewed immutable source cron manifest before provider work');
SQL
)"; then
  log_error "source release registration preflight failed"
  exit 75
fi
source_control_verdict="$(python3 -c 'import json,sys; print(json.loads(sys.stdin.read())["verdict"])' \
  <<<"$source_control_json")"
case "$source_control_verdict" in
  baseline|registered|already_registered) ;;
  *) log_error "source release registration rejected: $source_control_verdict"; exit 75 ;;
esac

# Let the canonical wrapper own the shared spool lock. This gives the
# provider worker the same deadline-aware lease as every other normal writer;
# Python inherits descriptor 9 and therefore must not flock the path twice.
export STATS_RECONCILE_LOCK_HELD=1
export ODDS_SYNC_JOB_PRIORITY=normal
export ODDS_SYNC_P3_MAX_DURATION_SECONDS="${STATS_RECONCILE_MAX_HOLD_SECONDS}"
export ODDS_SYNC_LIVE_TICK_SECONDS="${STATS_RECONCILE_LIVE_TICK_SECONDS}"
export ODDS_SYNC_LIVE_GRACE_SECONDS="${STATS_RECONCILE_LIVE_GRACE_SECONDS}"

RECONCILIATION_COMMAND=$(cat <<'CHAIN'
export STATS_HISTORY_ROTATION=1
exec "${REPO_ROOT}/.venv/bin/python" \
  "${REPO_ROOT}/scripts/reconcile_stats_provider_queue.py" \
  --leagues "${STATS_RECONCILE_LEAGUES}" \
  --batch-size "${STATS_RECONCILE_BATCH_SIZE}" \
  --max-cohorts "${STATS_RECONCILE_MAX_COHORTS}" \
  --max-batches 1 \
  --report-json "${STATS_RECONCILE_REPORT}" \
  >"${STATS_RECONCILE_RUN_LOG}" 2>&1
CHAIN
)
SHORT_RECONCILIATION_COMMAND=$(cat <<'CHAIN'
exec "${REPO_ROOT}/.venv/bin/python" \
  "${REPO_ROOT}/scripts/reconcile_stats_provider_queue.py" \
  --leagues "${STATS_RECONCILE_LEAGUES}" \
  --short-window-due-only \
  --batch-size 2 \
  --max-cohorts 2 \
  --max-batches 1 \
  --report-json "${STATS_RECONCILE_REPORT}" \
  >"${STATS_RECONCILE_RUN_LOG}" 2>&1
CHAIN
)

normal_lease_remaining_seconds() {
  local now phase
  now="$(date -u +%s)"
  phase=$((now % STATS_RECONCILE_LIVE_TICK_SECONDS))
  printf '%s\n' "$((STATS_RECONCILE_LIVE_TICK_SECONDS - phase - STATS_RECONCILE_LIVE_GRACE_SECONDS))"
}

wait_for_live_window() {
  local now phase delay tick guard grace
  tick="${STATS_RECONCILE_LIVE_TICK_SECONDS}"
  guard="${STATS_RECONCILE_LIVE_SETTLEMENT_GUARD_SECONDS}"
  grace="${STATS_RECONCILE_LIVE_GRACE_SECONDS}"
  now="$(date -u +%s)"
  phase=$((now % tick))
  delay=0

  # Do not start while the live settlement is expected to own the spool. Start
  # only after the measured post-tick guard, and stop starting new batches once
  # there is not enough time to hand the bounded lease back before the next
  # tick. The canonical wrapper also caps an already-running lease.
  if (( phase < guard )); then
    delay=$((guard - phase))
  elif (( phase >= tick - grace )); then
    delay=$((tick - phase + guard))
  fi

  if (( delay > 0 )); then
    log_info "waiting ${delay}s for the next live-safe reconciliation window"
    sleep "${delay}" 9>&-
  fi
}

while true; do
  wait_for_live_window
  require_no_cron_transition
  available_lease="$(normal_lease_remaining_seconds)"
  reconciliation_command="${RECONCILIATION_COMMAND}"
  export ODDS_SYNC_MIN_NORMAL_LEASE_SECONDS="${STATS_RECONCILE_MIN_LEASE_SECONDS:-270}"
  export ODDS_SYNC_P3_MAX_DURATION_SECONDS="${STATS_RECONCILE_MAX_HOLD_SECONDS}"
  short_window=0
  if (( available_lease < ODDS_SYNC_MIN_NORMAL_LEASE_SECONDS )); then
    if (( available_lease < STATS_RECONCILE_SHORT_MIN_LEASE_SECONDS )); then
      log_info "waiting for a normal-writer lease with at least ${STATS_RECONCILE_SHORT_MIN_LEASE_SECONDS}s"
      sleep "${STATS_RECONCILE_SLEEP_SECONDS}" 9>&-
      continue
    fi
    short_window=1
    reconciliation_command="${SHORT_RECONCILIATION_COMMAND}"
    export ODDS_SYNC_MIN_NORMAL_LEASE_SECONDS="${STATS_RECONCILE_SHORT_MIN_LEASE_SECONDS}"
    export ODDS_SYNC_P3_MAX_DURATION_SECONDS="${STATS_RECONCILE_SHORT_MAX_HOLD_SECONDS}"
  fi
  # The supervisor is intentionally long-lived. Refresh the release label for
  # every bounded batch so hot deployments cannot leave delivery reports and
  # ledger rows attributed to the release that started the parent shell.
  export RUNTIME_RELEASE_ID="$(runtime_release_id)"
  rm -f "${STATS_RECONCILE_REPORT}" "${STATS_RECONCILE_RUN_LOG}" "${STATS_RECONCILE_TIMING_FILE}"
  RUN_STARTED_AT="$(date -u +"%Y-%m-%dT%H:%M:%SZ")"
  export STATS_RECONCILE_RUN_STARTED_AT="${RUN_STARTED_AT}"
  RUN_STARTED_EPOCH_MS="$(epoch_milliseconds)"
  set +e
  run_with_database_heavy_lock_timed "${STATS_RECONCILE_DB_HEAVY_LOCK_WAIT_SECONDS}" \
    "${STATS_RECONCILE_TIMING_FILE}" \
    run_with_global_lock_and_timeout "${reconciliation_command}"
  status=$?
  set -e
  if [[ "${status}" -eq 75 ]]; then
    log_info "stats reconciliation deferred until database-heavy slot is available"
    sleep "${STATS_RECONCILE_SLEEP_SECONDS}" 9>&-
    continue
  fi
  RUN_FINISHED_AT="$(date -u +"%Y-%m-%dT%H:%M:%SZ")"
  RUN_FINISHED_EPOCH_MS="$(epoch_milliseconds)"
  TOTAL_DURATION_MS=$((RUN_FINISHED_EPOCH_MS - RUN_STARTED_EPOCH_MS))

  QUEUE_WAIT_MS=""
  EXECUTION_DURATION_MS=""
  if [[ -f "${STATS_RECONCILE_TIMING_FILE}" ]]; then
    timing_acquired_ms="$(sed -n '1p' "${STATS_RECONCILE_TIMING_FILE}")"
    timing_finished_ms="$(sed -n '2p' "${STATS_RECONCILE_TIMING_FILE}")"
    if [[ "${timing_acquired_ms}" =~ ^[0-9]+$ && "${timing_finished_ms}" =~ ^[0-9]+$ ]]; then
      QUEUE_WAIT_MS=$((timing_acquired_ms - RUN_STARTED_EPOCH_MS))
      EXECUTION_DURATION_MS=$((timing_finished_ms - timing_acquired_ms))
    fi
  fi

  if [[ ! -f "${STATS_RECONCILE_REPORT}" ]]; then
    record_pipeline_job_run \
      "run_stats_reconciliation" "Stats reconciliation" "${status}" \
      "${RUN_STARTED_AT}" "${RUN_FINISHED_AT}" "${TOTAL_DURATION_MS}" \
      "${QUEUE_WAIT_MS}" "${EXECUTION_DURATION_MS}" "" "" ""
    # The Python worker exits without a report when another SQLite writer owns
    # the canonical lock. Wait and retry without contending or spinning.
    sleep "${STATS_RECONCILE_SLEEP_SECONDS}" 9>&-
    continue
  fi

  batches="$(${REPO_ROOT}/.venv/bin/python - "${STATS_RECONCILE_REPORT}" <<'PY'
import json
import sys

with open(sys.argv[1], encoding="utf-8") as handle:
    report = json.load(handle)
print(int(report.get("batches", 0)))
PY
)"

  read -r work_units provider_duration_ms < <(${REPO_ROOT}/.venv/bin/python - "${STATS_RECONCILE_REPORT}" <<'PY'
import json
import sys

with open(sys.argv[1], encoding="utf-8") as handle:
    report = json.load(handle)
provider_ms = round(float(report.get("stage_seconds", {}).get("provider_fetch", 0)) * 1000)
print(int(report.get("fixtures_selected", 0)), provider_ms)
PY
)
  processing_duration_ms=""
  if [[ "${EXECUTION_DURATION_MS}" =~ ^[0-9]+$ && "${provider_duration_ms}" =~ ^[0-9]+$ ]]; then
    processing_duration_ms=$((EXECUTION_DURATION_MS - provider_duration_ms))
    if (( processing_duration_ms < 0 )); then
      processing_duration_ms=0
    fi
  fi

  PIPELINE_EVIDENCE_FILE="${STATS_RECONCILE_REPORT}" record_pipeline_job_run \
    "run_stats_reconciliation" \
    "Stats reconciliation" \
    "${status}" \
    "${RUN_STARTED_AT}" \
    "${RUN_FINISHED_AT}" \
    "${TOTAL_DURATION_MS}" \
    "${QUEUE_WAIT_MS}" \
    "${EXECUTION_DURATION_MS}" \
    "${work_units}" \
    "${provider_duration_ms}" \
    "${processing_duration_ms}"

  if [[ "$status" -eq 0 && "$source_control_verdict" != baseline ]]; then
    if promotion_json="$(psql "$OPERATIONS_CHECK_RUNNER_DATABASE_URL" -XAt \
      -v ON_ERROR_STOP=1 -v release_id="$RUNTIME_RELEASE_ID" <<'SQL'
select leaderboard_shadow_v1.promote_qualified_source_trial_v1(
  :'release_id','automatic guarded promotion after a persisted source heartbeat');
SQL
)"; then
      promotion_verdict="$(python3 -c 'import json,sys; print(json.loads(sys.stdin.read())["verdict"])' \
        <<<"$promotion_json")"
      log_info "source promotion gate: $promotion_verdict"
      if [[ "$promotion_verdict" == promoted ]]; then
        source_control_verdict=baseline
      fi
    else
      log_error "source promotion gate could not record its decision; next ordinary cycle will retry"
    fi
  fi

  if [[ "${status}" -ne 0 ]]; then
    tail -n 20 "${STATS_RECONCILE_RUN_LOG}" >&2 || true
    sleep "${STATS_RECONCILE_SLEEP_SECONDS}" 9>&-
    continue
  fi

  if [[ "${batches}" -eq 0 ]]; then
    if [[ "${short_window}" -eq 1 ]]; then
      log_info "short-window due queue empty; ordinary reconciliation remains scheduled"
      sleep "${STATS_RECONCILE_SLEEP_SECONDS}" 9>&-
      continue
    fi
    log_info "stats reconciliation queue drained"
    exit 0
  fi

  tail -n 8 "${STATS_RECONCILE_RUN_LOG}" || true
  sleep "${STATS_RECONCILE_SUCCESS_HANDOFF_SECONDS}" 9>&-
done
