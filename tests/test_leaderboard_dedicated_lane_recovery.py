import json
import os

import pytest

from scripts.leaderboard_dedicated_lane_recovery import read_private_json, recover, recover_empty


RECEIPT = "20261128T215304Z-e38c5ac5babc4dfd"
RELEASE = "a" * 40


def private_json(path, value):
    path.write_text(json.dumps(value) + "\n", encoding="utf-8")
    os.chmod(path, 0o600)


def evidence():
    return {
        "ok": True,
        "mode": "recover",
        "run": {
            "run_id": 2663,
            "release_sha": RELEASE,
            "claimed_count": 106,
            "succeeded_count": 106,
            "failed_count": 0,
            "resource_window_finished_at": "2026-11-28T21:56:05Z",
        },
        "receipt_binding": {
            "exact": True,
            "receipt_id": RECEIPT,
            "run_id": 2663,
        },
    }


def run(tmp_path, fail_after=None):
    quarantine = tmp_path / "quarantine.json"
    private_json(quarantine, {"receipt_id": RECEIPT, "state": "worker_started"})
    database = evidence()
    return quarantine, tmp_path / "receipt.json", tmp_path / "last-run.json", lambda: recover(
        quarantine=quarantine, receipt=tmp_path / "receipt.json",
        last_run=tmp_path / "last-run.json", receipt_id=RECEIPT,
        run_id=2663, release_sha=RELEASE, database_evidence=database,
        fail_after=fail_after,
    )


def test_recovery_writes_durable_evidence_before_final_acknowledgement(tmp_path):
    quarantine, receipt, last_run, action = run(tmp_path)
    assert action()["recovered"] is True
    assert not quarantine.exists()
    assert read_private_json(receipt)["run_id"] == 2663
    assert read_private_json(last_run)["receipt_id"] == RECEIPT


def test_recovery_accepts_future_worker_completed_marker(tmp_path):
    quarantine, receipt, last_run, action = run(tmp_path)
    private_json(quarantine, {
        "receipt_id": RECEIPT,
        "state": "worker_completed",
        "run_id": 2663,
        "release_sha": RELEASE,
    })
    assert action()["run_id"] == 2663
    assert not quarantine.exists()


@pytest.mark.parametrize("stage", ["receipt", "last_run"])
def test_crash_and_retry_keeps_the_fence_then_recovers(tmp_path, stage):
    quarantine, receipt, last_run, action = run(tmp_path, stage)
    with pytest.raises(RuntimeError, match="injected crash"):
        action()
    assert quarantine.exists()
    assert receipt.exists()
    receipt_bytes = receipt.read_bytes()
    if stage == "last_run":
        assert last_run.exists()
    database = evidence()
    recover(
        quarantine=quarantine, receipt=receipt, last_run=last_run,
        receipt_id=RECEIPT, run_id=2663, release_sha=RELEASE,
        database_evidence=database,
    )
    assert not quarantine.exists()
    assert receipt.read_bytes() == receipt_bytes


def test_recovery_rejects_changed_identity_or_incomplete_work(tmp_path):
    quarantine, receipt, last_run, _ = run(tmp_path)
    database = evidence()
    database["run"]["succeeded_count"] = 105
    with pytest.raises(RuntimeError, match="does not match"):
        recover(
            quarantine=quarantine, receipt=receipt, last_run=last_run,
            receipt_id=RECEIPT, run_id=2663, release_sha=RELEASE,
            database_evidence=database,
        )
    assert quarantine.exists()


def test_recovery_rejects_adjacent_successful_run_evidence(tmp_path):
    quarantine, receipt, last_run, _ = run(tmp_path)
    database = evidence()
    database["run"]["run_id"] = 2662
    database["receipt_binding"]["run_id"] = 2662
    with pytest.raises(RuntimeError, match="does not match"):
        recover(
            quarantine=quarantine, receipt=receipt, last_run=last_run,
            receipt_id=RECEIPT, run_id=2663, release_sha=RELEASE,
            database_evidence=database,
        )
    assert quarantine.exists()


def test_recovery_records_an_exact_acknowledged_control_failure(tmp_path):
    quarantine, receipt, last_run, _ = run(tmp_path)
    database = evidence()
    failure = "leaderboard shadow resource guard paused processing: rolling_temp_bytes_limit"
    database["run"].update({"failed_count": 1, "failure_summary": failure})
    database["acknowledged_failure"] = failure
    document = recover(
        quarantine=quarantine, receipt=receipt, last_run=last_run,
        receipt_id=RECEIPT, run_id=2663, release_sha=RELEASE,
        database_evidence=database,
    )
    assert document["acknowledged_failure"] == failure
    assert not quarantine.exists()


def empty_evidence():
    return {
        "ok": True, "mode": "recover-empty",
        "receipt_binding": {"exact": True, "receipt_id": RECEIPT, "run_id": None},
        "database": {
            "open_runs": 0, "open_windows": 0,
            "open_trial_reservations": 0, "open_rolling_reservations": 0,
        },
    }


def test_pre_admission_recovery_preserves_last_successful_run(tmp_path):
    quarantine = tmp_path / "quarantine.json"
    receipt = tmp_path / "receipt.json"
    last_run = tmp_path / "last-run.json"
    private_json(quarantine, {"receipt_id": RECEIPT, "state": "worker_started"})
    private_json(last_run, {"receipt_id": "previous-run", "run_id": 2662})
    document = recover_empty(
        quarantine=quarantine, receipt=receipt, receipt_id=RECEIPT,
        database_evidence=empty_evidence(),
    )
    assert document["no_run_admitted"] is True
    assert not quarantine.exists()
    assert read_private_json(receipt)["no_run_admitted"] is True
    assert read_private_json(last_run) == {"receipt_id": "previous-run", "run_id": 2662}


def test_pre_admission_recovery_rejects_a_completed_marker_or_open_run(tmp_path):
    quarantine = tmp_path / "quarantine.json"
    receipt = tmp_path / "receipt.json"
    private_json(quarantine, {"receipt_id": RECEIPT, "state": "worker_completed"})
    with pytest.raises(RuntimeError, match="identity changed"):
        recover_empty(
            quarantine=quarantine, receipt=receipt, receipt_id=RECEIPT,
            database_evidence=empty_evidence(),
        )
    private_json(quarantine, {"receipt_id": RECEIPT, "state": "worker_started"})
    bad = empty_evidence()
    bad["database"]["open_runs"] = 1
    with pytest.raises(RuntimeError, match="zero admitted work"):
        recover_empty(
            quarantine=quarantine, receipt=receipt, receipt_id=RECEIPT,
            database_evidence=bad,
        )
    assert quarantine.exists()
