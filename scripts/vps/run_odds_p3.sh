#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
# shellcheck source=./common.sh
source "${SCRIPT_DIR}/common.sh"
verify_runtime_manifest_or_exit "$0"
require_runtime_manifest_entries_or_exit "$0" \
  "config/fixture_core_contract.json" \
  "scripts/fixture_core_contract.py" \
  "config/league_ids.txt" \
  "config/odds_api_leagues.json" \
  "config/odds_api_sync_excluded_leagues.json" \
  "config/odds_api_bookmakers.json" \
  "jxd/__init__.py" \
  "jxd/db.py" \
  "jxd/models.py" \
  "jxd/odds_api_client.py" \
  "jxd/sportmonks_client.py" \
  "jxd/sync.py" \
  "scripts/sync_odds.py" \
  "scripts/p3_report_handoff.py" \
  "scripts/odds_quote_verification.py" \
  "scripts/odds_delivery_quote_verification.py" \
  "scripts/odds_atomic_publication.py" \
  "scripts/reconcile_fixture_delivery_odds.py" \
  "scripts/fixture_odds_receipts.py" \
  "scripts/validate_moneyline_coverage.py" \
  "scripts/p3_stage_evidence_freshness.py" \
  "scripts/fixture_placeholder_policy.py" \
  "scripts/p3_stage_fixture_eligibility.py" \
  "scripts/p3_active_conflict_retry.py" \
  "scripts/reconcile_p3_fixture_scope.py" \
  "scripts/validate_odds_api_market_catalog.py" \
  "scripts/export_odds_to_supabase_psql.py" \
  "scripts/odds_retention_psql.py" \
  "scripts/validate_moneyline_coverage.py"

export REPO_ROOT
# Cron/operator values are the runtime contract.  Capture them before loading
# shared defaults so a value in .env cannot silently shorten a recovery run or
# redirect an immutable release to a different SQLite spool.
runtime_jxd_db_path="${JXD_DB_PATH:-}"
runtime_lock_retry_attempts="${ODDS_SYNC_LOCK_RETRY_ATTEMPTS:-}"
runtime_verify_only="${ODDS_P3_VERIFY_ONLY:-false}"
if [[ -f "${REPO_ROOT}/.env" ]]; then
  set -a
  # shellcheck disable=SC1091
  source "${REPO_ROOT}/.env"
  set +a
fi
if [[ -n "${runtime_jxd_db_path}" ]]; then
  export JXD_DB_PATH="${runtime_jxd_db_path}"
fi
if [[ -n "${runtime_lock_retry_attempts}" ]]; then
  export ODDS_SYNC_LOCK_RETRY_ATTEMPTS="${runtime_lock_retry_attempts}"
fi
export ODDS_P3_VERIFY_ONLY="${runtime_verify_only}"

export FIXTURE_CORE_CONTRACT_PATH="${FIXTURE_CORE_CONTRACT_PATH:-${REPO_ROOT}/config/fixture_core_contract.json}"
contract_value() {
  python3 "${REPO_ROOT}/scripts/fixture_core_contract.py" \
    --contract "${FIXTURE_CORE_CONTRACT_PATH}" \
    --field "$1"
}

export ODDS_LEAGUES="${ODDS_LEAGUE_IDS:-$(odds_league_csv)}"
export SETTLED_HISTORY_DAYS="$(contract_value history_window_days)"
export ODDS_SYNC_DAYS_BACK="${ODDS_SYNC_DAYS_BACK:-0}"
export DAYS_FORWARD="$(contract_value odds_window_days)"
export ODDS_BOOKMAKERS="${ODDS_BOOKMAKERS:-$(odds_bookmaker_csv)}"
# Observability only; no additional provider calls or canonical publication.
export ODDS_PROVIDER_METRICS_DIR="${ODDS_PROVIDER_METRICS_DIR:-/var/lib/odds-sync/provider-run-metrics}"
export INGEST_MAX_RUNTIME_MINUTES="${ODDS_INGEST_MAX_RUNTIME_MINUTES:-25}"
export ODDS_EXPORT_DAYS_BACK="${SETTLED_HISTORY_DAYS}"
export RETENTION_DAYS_BACK="${RETENTION_DAYS_BACK:-${SETTLED_HISTORY_DAYS}}"
export RETENTION_DAYS_FORWARD="$(contract_value odds_window_days)"
export RETENTION_SNAPSHOT_DAYS="${RETENTION_SNAPSHOT_DAYS:-30}"
export MONEYLINE_COVERAGE_DAYS_FORWARD="${MONEYLINE_COVERAGE_DAYS_FORWARD:-7}"
export MONEYLINE_COVERAGE_MIN_PCT="${MONEYLINE_COVERAGE_MIN_PCT:-100}"
export PIPELINE_EVIDENCE_FILE="${PIPELINE_EVIDENCE_FILE:-/tmp/odds_ingest_report_p3.json}"
export ODDS_P3_STAGE_DIR="${ODDS_P3_STAGE_DIR:-/var/lib/odds-sync/p3-staging}"
export ODDS_P3_STAGE_MAX_AGE_MINUTES="${ODDS_P3_STAGE_MAX_AGE_MINUTES:-480}"
export ODDS_P3_PIPELINE_MAX_DURATION_SECONDS="${ODDS_P3_PIPELINE_MAX_DURATION_SECONDS:-1800}"
export ODDS_P3_PIPELINE_LOCK_FILE="${ODDS_P3_PIPELINE_LOCK_FILE:-/var/lock/odds-p3-pipeline.lock}"

if ! [[ "${RETENTION_DAYS_BACK}" =~ ^[0-9]+$ ]]; then
  echo "RETENTION_DAYS_BACK must be a non-negative integer" >&2
  exit 1
fi
if (( RETENTION_DAYS_BACK < SETTLED_HISTORY_DAYS )); then
  echo "RETENTION_DAYS_BACK=${RETENTION_DAYS_BACK} cannot be less than settled history window ${SETTLED_HISTORY_DAYS}" >&2
  exit 1
fi
if ! [[ "${ODDS_P3_STAGE_MAX_AGE_MINUTES}" =~ ^[1-9][0-9]*$ ]]; then
  echo "ODDS_P3_STAGE_MAX_AGE_MINUTES must be a positive integer" >&2
  exit 1
fi

# Provider fetch/parsing runs under the dedicated P3 overlap lock. Stage apply
# and atomic publication each use the settlement-aware writer admission; the
# publisher releases that writer flock after preparing a stable SQLite CSV and
# acquiring its database transaction lock. A handoff reuses the saved stages.
export ODDS_SYNC_LOCK_RETRY_ATTEMPTS="${ODDS_SYNC_LOCK_RETRY_ATTEMPTS:-${ODDS_P3_LOCK_RETRY_ATTEMPTS:-60}}"
export ODDS_SYNC_LOCK_RETRY_DELAY_SECONDS="${ODDS_SYNC_LOCK_RETRY_DELAY_SECONDS:-${ODDS_P3_LOCK_RETRY_DELAY_SECONDS:-15}}"
export ODDS_SYNC_P3_MAX_DURATION_SECONDS="${ODDS_P3_APPLY_MAX_RUNTIME_SECONDS:-300}"
export ODDS_SYNC_MIN_NORMAL_LEASE_SECONDS="${ODDS_P3_MIN_NORMAL_LEASE_SECONDS:-60}"

# Exercise the helper contract before switching a scheduled P3 entrant. This
# path performs no provider fetch, spool change, database write or heartbeat.
if [[ "${ODDS_P3_VERIFY_ONLY:-false}" == "true" ]]; then
  odds_league_csv >/dev/null
  odds_bookmaker_csv >/dev/null
  smoke_lock="$(mktemp "${TMPDIR:-/tmp}/odds-p3-smoke.XXXXXX")"
  if run_with_dedicated_lock_and_timeout ':' "${smoke_lock}" 5 "P3 verify-only"; then
    rm -f -- "${smoke_lock}"
    log_info "P3 helper contract verified release=$(runtime_release_id)"
    exit 0
  fi
  rm -f -- "${smoke_lock}"
  exit 1
fi

if [[ "${RUN_COVERAGE:-false}" == "true" || "${RUN_COVERAGE:-false}" == "1" ]]; then
  export COVERAGE_ARGS=""
else
  export COVERAGE_ARGS="--skip-coverage --skip-verification"
fi

CHAIN_COMMAND=$(cat <<'CHAIN'
set -euo pipefail

cd "${REPO_ROOT}"
source .venv/bin/activate
export PYTHONPATH="${REPO_ROOT}"
source "${REPO_ROOT}/scripts/vps/common.sh"

export SUPABASE_DB_URL_SESSION="${SUPABASE_DB_URL_SESSION:-${SUPABASE_DB_URL:-}}"
export PGSSLMODE="${PGSSLMODE:-require}"
mkdir -p "${ODDS_P3_STAGE_DIR}"
VERIFICATION_SPOOL_DIR="${ODDS_QUOTE_VERIFICATION_SPOOL_DIR:-/var/lib/odds-sync/quote-verifications}"
mkdir -p "${VERIFICATION_SPOOL_DIR}/pending"
HISTORY_STAGE="${ODDS_P3_STAGE_DIR}/history.ndjson.gz"
P3_STAGE="${ODDS_P3_STAGE_DIR}/p3.ndjson.gz"
VERIFICATION_STAGE="${ODDS_P3_STAGE_DIR}/p3-verification.json.gz"
VERIFICATION_PENDING="${VERIFICATION_SPOOL_DIR}/pending/p3-staged-verification.json.gz"
HISTORY_REPORT="${ODDS_P3_STAGE_DIR}/history-report.json"
P3_REPORT="${ODDS_P3_STAGE_DIR}/p3-report.json"

# The fixture-core publisher may use its own SQLite working copy.  Reconcile
# identities present in the canonical Supabase fixture window but missing from
# this odds spool through the existing SportMonks fixture owner path.  The
# global writer admission protects the shared SQLite file and settlement.
SCOPE_REPORT="/tmp/p3_fixture_scope_report.json"
printf -v SCOPE_COMMAND \
  'python scripts/reconcile_p3_fixture_scope.py --leagues %q --days-forward %q --report-out %q' \
  "${ODDS_LEAGUES}" "${DAYS_FORWARD}" "${SCOPE_REPORT}"
run_with_global_lock_and_retry "${SCOPE_COMMAND}"

# Detect provider catalogue renames and response-shape changes explicitly,
# before a missing market can be misreported as local data loss.
if ! python scripts/validate_odds_api_market_catalog.py \
  --sport football \
  --allow-provider-missing \
  --report-out "/tmp/odds_api_market_catalog_p3.json"; then
  python scripts/p3_report_handoff.py --archive-failed "${P3_REPORT}"
  exit 1
fi

# A previous interrupted publish leaves complete stages in place. Reuse them
# within the bounded age contract instead of charging the provider twice.
stage_invalid=0
for stage_path in "${HISTORY_STAGE}" "${P3_STAGE}"; do
  if [[ -f "${stage_path}" ]]; then
    gzip -t "${stage_path}" || stage_invalid=1
    if [[ ! -f "${stage_path}.sha256" ]] || ! (cd "$(dirname "${stage_path}")" && sha256sum -c "$(basename "${stage_path}").sha256" >/dev/null); then
      stage_invalid=1
    fi
    if [[ -n "$(find "${stage_path}" -mmin "+${ODDS_P3_STAGE_MAX_AGE_MINUTES}" -print -quit)" ]]; then
      stage_invalid=1
    fi
  fi
done
if [[ -f "${VERIFICATION_STAGE}" ]]; then
  gzip -t "${VERIFICATION_STAGE}" || stage_invalid=1
  if [[ -n "$(find "${VERIFICATION_STAGE}" -mmin "+${ODDS_P3_STAGE_MAX_AGE_MINUTES}" -print -quit)" ]]; then
    stage_invalid=1
  fi
fi
# The stage transport permits up to eight hours of reuse, while the moneyline
# guard accepts provider evidence for six hours by default. Reserve the full
# remaining pipeline deadline so an interrupted publish cannot replay evidence
# that will expire during export or validation.
if [[ "${stage_invalid}" -eq 0 && -f "${P3_REPORT}" ]]; then
  if ! python scripts/p3_stage_evidence_freshness.py \
    --report "${P3_REPORT}" \
    --max-age-hours "${MONEYLINE_PROVIDER_REPORT_MAX_AGE_HOURS:-6}" \
    --remaining-runtime-seconds "${ODDS_P3_PIPELINE_MAX_DURATION_SECONDS}" \
    --safety-seconds 60; then
    stage_invalid=1
  fi
fi
if [[ "${stage_invalid}" -eq 0 && -f "${P3_REPORT}" ]]; then
  if ! python scripts/p3_stage_fixture_eligibility.py \
    --report "${P3_REPORT}" --scope-report "${SCOPE_REPORT}" --leagues "${ODDS_LEAGUES}" \
    --days-back "${ODDS_SYNC_DAYS_BACK}" --days-forward "${DAYS_FORWARD}" \
    --remaining-runtime-seconds "${ODDS_P3_PIPELINE_MAX_DURATION_SECONDS}"; then
    stage_invalid=1
  fi
fi
if [[ "${stage_invalid}" -eq 0 && -f "${P3_REPORT}" ]]; then
  if ! python - "${SCOPE_REPORT}" "${P3_REPORT}" <<'PY'
import json
import sys
scope = json.load(open(sys.argv[1], encoding="utf-8"))
provider = json.load(open(sys.argv[2], encoding="utf-8"))
excluded_ids = {row["fixture_id"] for row in provider["fixture_eligibility"]["excluded"]}
required_ids = set(scope["p3_fixture_ids"]) - excluded_ids
evidenced_ids = {row["fixture_id"] for row in provider["moneyline_coverage"]}
sys.exit(0 if excluded_ids <= set(scope["p3_fixture_ids"]) and required_ids <= evidenced_ids else 1)
PY
  then
    stage_invalid=1
  fi
fi
if [[ "${stage_invalid}" -ne 0 ]]; then
  log_info "discarding invalid or expired P3 stages before provider fetch"
  rm -f "${HISTORY_STAGE}" "${P3_STAGE}" "${VERIFICATION_STAGE}" "${HISTORY_STAGE}.sha256" "${P3_STAGE}.sha256"
fi

if [[ ! -f "${HISTORY_STAGE}" || ! -f "${P3_STAGE}" || ! -f "${VERIFICATION_STAGE}" || ! -f "${HISTORY_REPORT}" || ! -f "${P3_REPORT}" ]]; then
  # Readers retain the last complete provider report while the next fetch is
  # in flight. sync_odds.py replaces these reports atomically on completion.
  rm -f "${HISTORY_STAGE}" "${P3_STAGE}" "${VERIFICATION_STAGE}" "${HISTORY_STAGE}.sha256" "${P3_STAGE}.sha256"
  # Fixture-core and post-match settlement own fixture identity/status. This
  # odds-only lane consumes their canonical snapshot and stages no SQLite write.
  if ! python scripts/sync_odds.py \
    --leagues "${ODDS_LEAGUES}" \
    --days-back "${SETTLED_HISTORY_DAYS}" \
    --days-forward 0 \
    --priority settled-history \
    --bookmakers "${ODDS_BOOKMAKERS}" \
    --stage-out "${HISTORY_STAGE}" \
    --report-out "${HISTORY_REPORT}" \
    --unmatched-out "/tmp/unmatched_players_history_p3.json"; then
    python scripts/p3_report_handoff.py --archive-failed "${P3_REPORT}"
    exit 1
  fi

  if ! python scripts/sync_odds.py \
    --leagues "${ODDS_LEAGUES}" \
    --days-back "${ODDS_SYNC_DAYS_BACK}" \
    --days-forward "${DAYS_FORWARD}" \
    --priority p3 \
    --p3-source-scope-report "${SCOPE_REPORT}" \
    --bookmakers "${ODDS_BOOKMAKERS}" \
    --stage-out "${P3_STAGE}" \
    --verification-out "${VERIFICATION_STAGE}" \
    --report-out "${P3_REPORT}" \
    --unmatched-out "/tmp/unmatched_players_p3.json"; then
    python scripts/p3_report_handoff.py --archive-failed "${P3_REPORT}"
    exit 1
  fi
else
  log_info "reusing complete P3 stages after an interrupted publish"
fi

printf -v ELIGIBILITY_COMMAND \
  'python scripts/p3_stage_fixture_eligibility.py --report %q --scope-report %q --leagues %q --days-back %q --days-forward %q --remaining-runtime-seconds %q' \
  "${P3_REPORT}" "${SCOPE_REPORT}" "${ODDS_LEAGUES}" "${ODDS_SYNC_DAYS_BACK}" "${DAYS_FORWARD}" "${ODDS_P3_PIPELINE_MAX_DURATION_SECONDS}"
APPLY_COMMAND=$(printf \
  '%s && python scripts/sync_odds.py --apply-stage %q --stage-max-age-minutes %q && python scripts/sync_odds.py --apply-stage %q --stage-max-age-minutes %q' \
  "${ELIGIBILITY_COMMAND}" \
  "${HISTORY_STAGE}" "${ODDS_P3_STAGE_MAX_AGE_MINUTES}" \
  "${P3_STAGE}" "${ODDS_P3_STAGE_MAX_AGE_MINUTES}")
run_with_global_lock_and_retry "${APPLY_COMMAND}"

# A previously isolated fixture can age into P2/P1 before the providers fix
# their dates. Retry only that exact fixture during this ordinary P3 entrant.
RETRY_REPORT="${ODDS_P3_STAGE_DIR}/active-conflict-retry.json"
python scripts/p3_active_conflict_retry.py \
  --scope-report "${SCOPE_REPORT}" --report-out "${RETRY_REPORT}"

export ODDS_SYNC_REPORT_PATH="${P3_REPORT}"
export ODDS_P3_SOURCE_SCOPE_REPORT="${SCOPE_REPORT}"
export ODDS_P3_ACTIVE_RETRY_REPORT="${RETRY_REPORT}"
PUBLISH_ARGS=(python scripts/export_odds_to_supabase_psql.py \
  --leagues "${ODDS_LEAGUES}" \
  --days-back "${ODDS_EXPORT_DAYS_BACK}" \
  --days-forward "${DAYS_FORWARD}" \
  --calendar-window \
  --csv-out "/tmp/odds_outcomes_export_p3.csv" \
  --no-include-fixture-leagues \
  --progress-rows 10000 \
  --progress-fixtures 100 \
  --max-runtime-minutes "${INGEST_MAX_RUNTIME_MINUTES}" \
  --report-out "/tmp/odds_ingest_report_p3.json" \
  --skip-retention \
  --skip-retention-snapshots)
if [[ -n "${COVERAGE_ARGS}" ]]; then
  PUBLISH_ARGS+=(--skip-coverage --skip-verification)
fi
printf -v PUBLISH_COMMAND '%q ' "${PUBLISH_ARGS[@]}"
# Keep provider evidence private until the publisher owns the same global
# writer lock used by website delivery. Exposing it earlier lets another
# delivery consume observations before the matching SQLite stage is ready.
# The stable pending name is intentionally overwritten on a retry; the atomic
# publisher restores failed claims and the P3 overlap lock prevents two P3
# runs from racing this handoff.
printf -v VERIFICATION_HANDOFF_COMMAND '%s && cp -- %q %q && ODDS_ATOMIC_PUBLISH_MODE=p3 %s' \
  "${ELIGIBILITY_COMMAND}" "${VERIFICATION_STAGE}" "${VERIFICATION_PENDING}" "${PUBLISH_COMMAND}"
run_with_global_lock_and_retry "${VERIFICATION_HANDOFF_COMMAND}"

python scripts/odds_retention_psql.py \
  --days-back "${RETENTION_DAYS_BACK}" \
  --days-forward "${RETENTION_DAYS_FORWARD}" \
  --calendar-window \
  --snapshot-days "${RETENTION_SNAPSHOT_DAYS}" \
  --report-out "/tmp/odds_retention_report_p3.json"

# The atomic exporter has checked moneyline coverage and committed canonical
# odds, readable release odds and exact quote observations together.

# Only discard resumable stages after publication and validation both succeed.
rm -f "${HISTORY_STAGE}" "${P3_STAGE}" "${VERIFICATION_STAGE}" "${HISTORY_STAGE}.sha256" "${P3_STAGE}.sha256"
CHAIN
)

# The heartbeat reads the export report after the pipeline exits. Remove any
# previous run's report before starting so an early fetch or staging failure
# cannot be reported with stale success evidence.
rm -f "${PIPELINE_EVIDENCE_FILE}"

started_at="$(date -u +"%Y-%m-%dT%H:%M:%SZ")"
started_epoch="$(date -u +%s)"
status=0
run_with_dedicated_lock_and_timeout \
  "${CHAIN_COMMAND}" \
  "${ODDS_P3_PIPELINE_LOCK_FILE}" \
  "${ODDS_P3_PIPELINE_MAX_DURATION_SECONDS}" \
  "P3 odds pipeline" || status=$?
finished_at="$(date -u +"%Y-%m-%dT%H:%M:%SZ")"
finished_epoch="$(date -u +%s)"
record_pipeline_job_run \
  "run_p3" \
  "P3 Supabase ingest" \
  "${status}" \
  "${started_at}" \
  "${finished_at}" \
  "$(((finished_epoch - started_epoch) * 1000))"
finalize_with_healthcheck "${status}" "${HEALTHCHECK_PING_URL_P3:-${HEALTHCHECK_PING_URL:-}}"
