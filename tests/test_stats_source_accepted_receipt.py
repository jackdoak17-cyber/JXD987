"""The persisted source heartbeat must retain typed acceptance evidence."""

from __future__ import annotations

import hashlib
import json
import os
import subprocess
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
COMMON = ROOT / "scripts/vps/common.sh"
MANIFEST = ROOT / "scripts/vps/runtime_manifest.sha1"


def capture_receipt(tmp_path: Path, report: dict) -> dict:
    report_path = tmp_path / "report.json"
    capture_path = tmp_path / "receipt.json"
    report_path.write_text(json.dumps(report), encoding="utf-8")
    shell = r'''
set -euo pipefail
source "$COMMON_PATH"
psql() {
  python3 - "$CAPTURE_PATH" "$@" <<'PY'
import json,sys
values={}
for arg in sys.argv[2:]:
    if arg.startswith(("evidence_json=", "evidence=", "release_id=")):
        key,value=arg.split("=",1)
        values[key]=value
open(sys.argv[1],"w").write(json.dumps(values))
PY
}
record_pipeline_job_run run_stats_reconciliation 'Stats reconciliation' 0 \
  '2026-12-12T18:52:00Z' '2026-12-12T18:52:12Z' 12000 100 11900 16 2200 9700
'''
    subprocess.run(
        ["bash", "-c", shell],
        env={**os.environ, "COMMON_PATH": str(COMMON),
             "PIPELINE_EVIDENCE_FILE": str(report_path),
             "OPERATIONS_CHECK_RUNNER_DATABASE_URL": "stub-not-a-database",
             "CAPTURE_PATH": str(capture_path)},
        check=True, capture_output=True, text=True,
    )
    return json.loads(capture_path.read_text(encoding="utf-8"))


def report(accepted: int) -> dict:
    release = hashlib.sha1(MANIFEST.read_bytes()).hexdigest()[:12]
    return {"release_id": release, "status": "success", "lane": "ordinary",
            "fixtures_selected": 16, "fixtures_accepted": accepted,
            "projection_rows": {"9:27903": 42} if accepted else {},
            "provider_calls": 16, "provider_http_calls": 2}


def test_accepted_cycle_survives_bounded_text_summary(tmp_path: Path):
    captured = capture_receipt(tmp_path, report(2))
    typed = json.loads(captured["evidence_json"])["source_reconciliation"]
    assert typed == {"release_id": captured["release_id"], "status": "success",
                     "lane": "ordinary", "fixtures_selected": 16,
                     "fixtures_accepted": 2, "cohorts": ["9:27903"]}
    assert len(captured["evidence"]) <= 500


def test_zero_acceptance_or_wrong_release_cannot_prove_published_change(tmp_path: Path):
    zero = capture_receipt(tmp_path, report(0))
    assert json.loads(zero["evidence_json"])["source_reconciliation"]["fixtures_accepted"] == 0
    wrong = report(2)
    wrong["release_id"] = "0" * 12
    assert json.loads(capture_receipt(tmp_path, wrong)["evidence_json"]) == {}
