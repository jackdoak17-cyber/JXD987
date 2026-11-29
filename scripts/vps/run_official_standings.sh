#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
# shellcheck source=./common.sh
source "${SCRIPT_DIR}/common.sh"
verify_runtime_manifest_or_exit "$0"
require_runtime_manifest_entries_or_exit "$0" \
  "config/league_ids.txt" \
  "jxd/__init__.py" \
  "jxd/sportmonks_client.py" \
  "scripts/sync_official_standings.py"

export REPO_ROOT
export STATS_LEAGUES="${FIXTURE_LEAGUE_IDS:-${STATS_LEAGUE_IDS:-$(supported_league_csv)}}"
validate_supported_leagues "${STATS_LEAGUES}"
export STANDINGS_RECENT_FINAL_HOURS="${STANDINGS_RECENT_FINAL_HOURS:-36}"
export STANDINGS_PROVIDER_RETRY_HOURS="${STANDINGS_PROVIDER_RETRY_HOURS:-6}"
export STANDINGS_REPORT_OUT="${STANDINGS_REPORT_OUT:-/tmp/official_standings_report.json}"

cd "${REPO_ROOT}"
source .venv/bin/activate
export PYTHONPATH="${REPO_ROOT}"

if [[ -f ./.env ]]; then
  set -a
  # shellcheck disable=SC1091
  source ./.env
  set +a
fi

python scripts/sync_official_standings.py \
  --leagues "${STATS_LEAGUES}" \
  --recent-final-hours "${STANDINGS_RECENT_FINAL_HOURS}" \
  --provider-retry-hours "${STANDINGS_PROVIDER_RETRY_HOURS}" \
  --continue-on-error \
  --report-out "${STANDINGS_REPORT_OUT}"
