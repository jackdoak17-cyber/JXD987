#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
# shellcheck source=./common.sh
source "${SCRIPT_DIR}/common.sh"
verify_runtime_manifest_or_exit "$0"
require_runtime_manifest_entries_or_exit "$0" \
  "config/league_ids.txt" \
  "config/odds_api_bookmakers.json" \
  "config/odds_api_leagues.json" \
  "config/odds_api_sync_excluded_leagues.json" \
  "jxd/__init__.py" \
  "jxd/db.py" \
  "jxd/models.py" \
  "jxd/odds_api_client.py" \
  "jxd/sportmonks_client.py" \
  "jxd/sync.py" \
  "scripts/sync_odds.py"

export REPO_ROOT
export ODDS_LEAGUES="${ODDS_LEAGUE_IDS:-$(odds_league_csv)}"
export DAYS_FORWARD="${ODDS_DAYS_FORWARD:-14}"
export ODDS_BOOKMAKERS="${ODDS_BOOKMAKERS:-$(odds_bookmaker_csv)}"
export ODDS_SYNC_LOCK_RETRY_ATTEMPTS="${P1_LOCK_RETRY_ATTEMPTS:-40}"
export ODDS_SYNC_LOCK_RETRY_DELAY_SECONDS="${P1_LOCK_RETRY_DELAY_SECONDS:-15}"
export PIPELINE_EVIDENCE_FILE="${PIPELINE_EVIDENCE_FILE:-/tmp/odds_sync_report_p1.json}"

CHAIN_COMMAND=$(cat <<'CHAIN'
set -euo pipefail

cd "${REPO_ROOT}"
source .venv/bin/activate
export PYTHONPATH="${REPO_ROOT}"

if [[ -f ./.env ]]; then
  set -a
  source ./.env
  set +a
fi

VERIFICATION_SPOOL_DIR="${ODDS_QUOTE_VERIFICATION_SPOOL_DIR:-/var/lib/odds-sync/quote-verifications}"
mkdir -p "${VERIFICATION_SPOOL_DIR}/pending"
export ODDS_API_RETRIES=1
python scripts/sync_odds.py \
  --leagues "${ODDS_LEAGUES}" \
  --days-forward "${DAYS_FORWARD}" \
  --priority p1 \
  --bookmakers "${ODDS_BOOKMAKERS}" \
  --verification-out "${VERIFICATION_SPOOL_DIR}/pending/p1-$(date -u +%Y%m%dT%H%M%S)-$$.json.gz" \
  --report-out "/tmp/odds_sync_report_p1.json" \
  --unmatched-out "/tmp/unmatched_players_p1.json"
CHAIN
)

status=0
run_recorded_pipeline_job \
  "run_p1" \
  "P1 imminent odds refresh" \
  "${CHAIN_COMMAND}" \
  "${PIPELINE_EVIDENCE_FILE}" || status=$?
# Safely collected markets can still publish on a partial provider error.
# Keep the failure status for monitoring.
publish_collected_odds || status=$?
finalize_with_healthcheck "${status}" "${HEALTHCHECK_PING_URL_P1:-${HEALTHCHECK_PING_URL:-}}"
