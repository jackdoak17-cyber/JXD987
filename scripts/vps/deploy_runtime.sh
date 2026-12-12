#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/../.." && pwd)"
RUNTIME_FILE_LIST="${SCRIPT_DIR}/runtime_files.txt"
RUNTIME_MANIFEST="${SCRIPT_DIR}/runtime_manifest.sha1"

TARGET_HOST="${1:-${VPS_HOST:-}}"
TARGET_REPO_ROOT="${2:-${VPS_REPO_ROOT:-}}"
TARGET_USER="${VPS_USER:-root}"
SSH_KEY="${VPS_SSH_KEY:-}"
TARGET_ODDS_DELIVERY_DB_PATH="${ODDS_DELIVERY_DB_PATH:-}"

if [[ -z "${TARGET_HOST}" || -z "${TARGET_REPO_ROOT}" ]]; then
  echo "Usage: $(basename "$0") <host> <remote_repo_root>" >&2
  echo "Or set VPS_HOST and VPS_REPO_ROOT (plus VPS_USER / VPS_SSH_KEY)." >&2
  exit 1
fi
if [[ -z "${TARGET_ODDS_DELIVERY_DB_PATH}" || "${TARGET_ODDS_DELIVERY_DB_PATH}" != /* ]]; then
  echo "ODDS_DELIVERY_DB_PATH must name the absolute shared matcher SQLite database" >&2
  exit 1
fi

if [[ ! -f "${RUNTIME_FILE_LIST}" ]]; then
  echo "Missing runtime file list: ${RUNTIME_FILE_LIST}" >&2
  exit 1
fi

# The stats reconciliation worker is a production dependency. Fail before
# touching the VPS if a stale/alternate checkout supplies an incomplete list.
required_runtime_entries=(
  "scripts/refresh_fixture_delivery.py"
  "scripts/fixture_source_generation.py"
  "scripts/sync_official_standings.py"
  "scripts/fixture_delivery_dirty_state.py"
  "scripts/reconcile_fixture_delivery_odds.py"
  "scripts/fixture_odds_receipts.py"
  "scripts/vps/run_odds_delivery.sh"
  "scripts/vps/run_p3.sh"
  "scripts/vps/run_postmatch_settlement.sh"
  "scripts/vps/run_official_standings.sh"
  "scripts/vps/run_fixture_delivery_publisher.sh"
  "scripts/reconcile_stats_provider_queue.py"
  "scripts/postmatch_fixture_detail_delivery.py"
  "scripts/vps/run_stats_reconciliation.sh"
  "scripts/leaderboard_shadow_capture.py"
  "scripts/leaderboard_shadow_worker.py"
  "scripts/leaderboard_finite_trial_supervisor.py"
  "scripts/leaderboard_hosted_boundary.py"
  "scripts/leaderboard_restricted_runtime.py"
  "scripts/leaderboard_quarantine_release.py"
  "scripts/vps/run_leaderboard_shadow_worker.sh"
  "scripts/vps/run_leaderboard_finite_trial.sh"
  "scripts/vps/verify_finite_trial_host_cutover.sh"
  "scripts/vps/install_leaderboard_crontab.py"
  "scripts/vps/verify_leaderboard_worker_cutover.sh"
  "scripts/vps/install_leaderboard_worker_crontab.py"
)
for required_entry in "${required_runtime_entries[@]}"; do
  if [[ ! -f "${REPO_ROOT}/${required_entry}" ]]; then
    echo "Runtime source missing required production entry: ${required_entry}" >&2
    exit 1
  fi
  if ! grep -Fqx -- "${required_entry}" < <(sed -e '/^[[:space:]]*#/d' -e '/^[[:space:]]*$/d' "${RUNTIME_FILE_LIST}"); then
    echo "Runtime file list missing required production entry: ${required_entry}" >&2
    exit 1
  fi
done

# The runtime archive includes the dedicated leaderboard checker. Reject a
# candidate that fails its incident regression before any VPS write.
python3 -m pytest -q "${REPO_ROOT}/tests/test_leaderboard_dedicated_lane_check.py"
python3 -m pytest -q "${REPO_ROOT}/tests/test_postmatch_fixture_detail_delivery.py"
python3 -m pytest -q "${REPO_ROOT}/tests/test_reconcile_stats_provider_queue.py"
if [[ "${RUNTIME_RELEASE_PREFLIGHT_ONLY:-0}" == "1" ]]; then
  exit 0
fi

"${SCRIPT_DIR}/update_runtime_manifest.sh"

ssh_cmd=(ssh)
rsync_rsh=(ssh)
if [[ -n "${SSH_KEY}" ]]; then
  ssh_cmd+=(-i "${SSH_KEY}")
  rsync_rsh+=(-i "${SSH_KEY}")
fi
ssh_cmd+=("${TARGET_USER}@${TARGET_HOST}")

files_to_sync=("scripts/vps/runtime_files.txt")
while IFS= read -r relpath || [[ -n "${relpath}" ]]; do
  [[ -n "${relpath}" ]] || continue
  [[ "${relpath}" == \#* ]] && continue
  files_to_sync+=("${relpath}")
done < "${RUNTIME_FILE_LIST}"

(
  cd "${REPO_ROOT}"
  rsync -avR -e "$(printf '%q ' "${rsync_rsh[@]}")" "${files_to_sync[@]}" "${TARGET_USER}@${TARGET_HOST}:${TARGET_REPO_ROOT}/"
)

# Publish the manifest last. During a runtime update, wrappers either see the
# previous complete release or fail closed on a manifest mismatch; they never
# execute a partially copied release as valid.
(
  cd "${REPO_ROOT}"
  rsync -avR -e "$(printf '%q ' "${rsync_rsh[@]}")" \
    scripts/vps/runtime_manifest.sha1 "${TARGET_USER}@${TARGET_HOST}:${TARGET_REPO_ROOT}/"
)

"${ssh_cmd[@]}" "cd '${TARGET_REPO_ROOT}' && shasum -c scripts/vps/runtime_manifest.sha1 && grep -Fqx -- 'scripts/refresh_fixture_delivery.py' < <(awk '{print \$2}' scripts/vps/runtime_manifest.sha1) && grep -Fqx -- 'scripts/fixture_source_generation.py' < <(awk '{print \$2}' scripts/vps/runtime_manifest.sha1) && grep -Fqx -- 'scripts/sync_official_standings.py' < <(awk '{print \$2}' scripts/vps/runtime_manifest.sha1) && grep -Fqx -- 'scripts/vps/run_p3.sh' < <(awk '{print \$2}' scripts/vps/runtime_manifest.sha1) && grep -Fqx -- 'scripts/vps/run_postmatch_settlement.sh' < <(awk '{print \$2}' scripts/vps/runtime_manifest.sha1) && grep -Fqx -- 'scripts/vps/run_fixture_delivery_publisher.sh' < <(awk '{print \$2}' scripts/vps/runtime_manifest.sha1) && grep -Fqx -- 'scripts/fixture_delivery_dirty_state.py' < <(awk '{print \$2}' scripts/vps/runtime_manifest.sha1) && grep -Fqx -- 'scripts/reconcile_fixture_delivery_odds.py' < <(awk '{print \$2}' scripts/vps/runtime_manifest.sha1) && grep -Fqx -- 'scripts/vps/run_odds_delivery.sh' < <(awk '{print \$2}' scripts/vps/runtime_manifest.sha1) && grep -Fqx -- 'scripts/reconcile_stats_provider_queue.py' < <(awk '{print \$2}' scripts/vps/runtime_manifest.sha1) && grep -Fqx -- 'scripts/postmatch_fixture_detail_delivery.py' < <(awk '{print \$2}' scripts/vps/runtime_manifest.sha1) && grep -Fqx -- 'scripts/vps/run_stats_reconciliation.sh' < <(awk '{print \$2}' scripts/vps/runtime_manifest.sha1)"
printf -v quoted_delivery_db '%q' "${TARGET_ODDS_DELIVERY_DB_PATH}"
"${ssh_cmd[@]}" "cd '${TARGET_REPO_ROOT}' && ODDS_DELIVERY_VERIFY_ONLY=true ODDS_DELIVERY_DB_PATH=${quoted_delivery_db} /bin/bash scripts/vps/run_odds_delivery.sh"
echo "Runtime deployed and verified on ${TARGET_USER}@${TARGET_HOST}:${TARGET_REPO_ROOT}"
