import datetime as dt
from decimal import Decimal
import json
import os
from pathlib import Path
import re
import shlex
import subprocess
import sys

import pytest

from scripts.leaderboard_dedicated_lane_check import (
    MAX_DATABASE_WINDOW_WAL_BYTES,
    MAX_DATABASE_WINDOW_TEMP_BYTES,
    MAX_RECOVERY_TEMP_BYTES,
    MAX_RESOURCE_EVIDENCE_AGE_SECONDS,
    MAX_SOURCE_ADMISSION_AGE_SECONDS,
    MAX_RUN_TEMP_BYTES,
    MAX_RUN_DURATION_SECONDS,
    MAX_RUN_WAL_BYTES,
    P95,
    RETIRED_ROLLING_TEMP_FAILURE,
    SOURCE_EVIDENCE_FAILURE,
    GUARD_LOCK_TIMEOUT,
    discover_recovery_run,
    validate_after,
    validate_before,
    validate_recovery,
    validate_not_admitted,
    validate_project_binding,
    validate_resource_evidence,
)


NOW = dt.datetime.now(dt.timezone.utc)
RELEASE = "a" * 40


def snapshot():
    return {
        "status": {
            "release_sha": RELEASE,
            "worker_enabled": True,
            "capture_enabled": True,
            "backfill_enabled": False,
            "resource_paused": True,
            "resource_pause_reason": P95,
            "resource_guard": {
                "ok": False, "breaches": [P95],
                "source_ingestion_release_id": "source-a",
            },
        },
        "database": {
            "database_name": "postgres",
            "database_user": "postgres",
            "network_connection": True,
            "max_connections": 90,
            "total_connections": 40,
            "active_connections": 3,
            "idle_in_transaction": 0,
            "lock_waiters": 0,
            "open_runs": 0,
            "open_windows": 0,
            "open_trial_reservations": 0,
            "open_rolling_reservations": 0,
        },
        "source": {
            "latest_status": "success",
            "latest_release_id": "source-a",
            "release_id": "source-a",
            "latest_work_units": 6,
            "work_units": 20,
            "sample_count": 40,
            "latest_observed_at": NOW - dt.timedelta(minutes=2),
            "processing_p95_ms": 141_000,
        },
        "trial": {
            "source_trial_release_id": None,
            "source_trial_expires_at": None,
        },
    }


def test_preflight_accepts_only_the_reviewed_p95_lane_envelope():
    result = validate_before(snapshot(), RELEASE)
    assert result["ok"] is True
    assert result["mode"] == "before"
    assert result["resource_envelope"] == "source_p95_yellow"


def test_preflight_accepts_the_fully_green_resource_envelope():
    value = snapshot()
    value["status"].update({"resource_paused": False, "resource_pause_reason": None})
    value["status"]["resource_guard"] = {
        "ok": True, "breaches": [], "source_ingestion_release_id": "source-a",
    }
    result = validate_before(value, RELEASE)
    assert result["resource_envelope"] == "green"


def test_postpromotion_ordinary_admission_requires_a_refreshed_baseline_guard():
    value = snapshot()
    value["status"].update({"resource_paused": False, "resource_pause_reason": None})
    value["status"]["resource_guard"] = {
        "ok": True, "breaches": [], "source_ingestion_release_id": "old-source",
    }
    value["source"].update({"latest_release_id": "new-source", "latest_status": "success"})
    value["trial"]["source_trial_release_id"] = None
    with pytest.raises(RuntimeError, match="successful matching release"):
        validate_before(value, RELEASE)

    value["status"]["resource_guard"]["source_ingestion_release_id"] = "new-source"
    assert validate_before(value, RELEASE)["ok"] is True
    value["source"]["latest_status"] = "failure"
    with pytest.raises(RuntimeError, match="successful matching release"):
        validate_before(value, RELEASE)


def test_preflight_accepts_only_the_exact_reviewed_previous_release_for_first_run():
    value = snapshot()
    value["status"]["release_sha"] = "b" * 40
    assert validate_before(value, RELEASE, "b" * 40)["ok"] is True
    with pytest.raises(RuntimeError, match="release differs"):
        validate_before(value, RELEASE, "c" * 40)


@pytest.mark.parametrize(("section", "field", "value", "message"), [
    ("status", "resource_pause_reason", "rolling_wal_bytes_limit", "green-or-p95"),
    ("status", "worker_enabled", False, "green-or-p95"),
    ("database", "total_connections", 82, "90 percent"),
    ("database", "lock_waiters", 1, "lock_waiters"),
    ("source", "latest_status", "failure", "latest source cycle"),
])
def test_preflight_fails_closed_on_each_changed_condition(section, field, value, message):
    value_snapshot = snapshot()
    value_snapshot[section][field] = value
    with pytest.raises(RuntimeError, match=message):
        validate_before(value_snapshot, RELEASE)


def test_broad_connection_and_activity_signals_warn_without_stalling_the_lane():
    value = snapshot()
    value["database"]["total_connections"] = 68
    value["database"]["active_connections"] = 11
    result = validate_before(value, RELEASE)
    assert result["ok"] is True
    assert result["admission_warnings"] == [
        "database_connections_above_75_percent",
        "active_database_sessions_above_10",
    ]


def test_preflight_defers_when_the_latest_source_cycle_is_stale():
    value = snapshot()
    value["source"]["latest_observed_at"] = NOW - dt.timedelta(hours=2)
    with pytest.raises(RuntimeError, match="stale for worker admission"):
        validate_before(value, RELEASE)


def test_preflight_keeps_margin_before_the_database_source_ttl():
    assert MAX_SOURCE_ADMISSION_AGE_SECONDS == 14 * 60 + 30
    value = snapshot()
    value["source"]["latest_observed_at"] = (
        dt.datetime.now(dt.timezone.utc) - dt.timedelta(minutes=14, seconds=50)
    )
    with pytest.raises(RuntimeError, match="stale for worker admission"):
        validate_before(value, RELEASE)


def test_preflight_accepts_low_confidence_samples_from_a_recent_importer():
    value = snapshot()
    value["source"].update({"sample_count": 0, "release_id": None})
    assert validate_before(value, RELEASE)["ok"] is True


def test_preflight_accepts_a_successful_zero_work_cycle_when_backlog_can_remain():
    value = snapshot()
    value["source"]["latest_work_units"] = 0
    assert validate_before(value, RELEASE)["ok"] is True


def test_registered_candidate_success_keeps_worker_active_without_repinning_old_baseline():
    value = snapshot()
    value["trial"] = {
        "source_trial_release_id": "b" * 12,
        "source_trial_expires_at": NOW + dt.timedelta(hours=3),
    }
    value["source"].update({"latest_release_id": "b" * 12, "sample_count": 1})
    result = validate_before(value, RELEASE)
    assert result["ok"] is True
    assert result["admission_warnings"] == ["source_trial_active"]
    assert result["status"]["resource_guard"]["source_ingestion_release_id"] == "source-a"


def test_registered_candidate_failure_and_staleness_warn_while_accepted_data_continues():
    value = snapshot()
    value["trial"] = {
        "source_trial_release_id": "b" * 12,
        "source_trial_expires_at": NOW - dt.timedelta(minutes=1),
    }
    value["source"].update({
        "latest_release_id": "b" * 12,
        "latest_status": "failure",
        "latest_observed_at": NOW - dt.timedelta(minutes=30),
    })
    result = validate_before(value, RELEASE)
    assert result["ok"] is True
    assert result["admission_warnings"] == [
        "source_trial_active", "source_trial_source_unhealthy", "source_trial_overdue",
    ]


def test_emergency_handoff_expires_as_a_hard_admission_stop():
    value = snapshot()
    value["trial"] = {
        "source_trial_release_id": "b" * 12,
        "source_trial_expires_at": NOW - dt.timedelta(seconds=1),
        "emergency_handoff_active": True,
    }
    value["source"]["latest_release_id"] = "b" * 12
    with pytest.raises(RuntimeError, match="emergency source trial has expired"):
        validate_before(value, RELEASE)


def test_emergency_handoff_admits_only_registered_release_before_expiry():
    value = snapshot()
    value["trial"] = {
        "source_trial_release_id": "b" * 12,
        "source_trial_expires_at": NOW + dt.timedelta(minutes=30),
        "emergency_handoff_active": True,
    }
    value["source"]["latest_release_id"] = "b" * 12
    assert validate_before(value, RELEASE)["ok"] is True
    value["source"]["latest_release_id"] = "c" * 12
    with pytest.raises(RuntimeError, match="unregistered release"):
        validate_before(value, RELEASE)


def test_source_trial_does_not_admit_unknown_release_or_hard_resource_stop():
    value = snapshot()
    value["trial"] = {
        "source_trial_release_id": "b" * 12,
        "source_trial_expires_at": NOW + dt.timedelta(hours=3),
    }
    value["source"]["latest_release_id"] = "c" * 12
    with pytest.raises(RuntimeError, match="unregistered release"):
        validate_before(value, RELEASE)
    value["source"]["latest_release_id"] = "b" * 12
    value["status"]["resource_pause_reason"] = "shadow_bytes_limit"
    with pytest.raises(RuntimeError, match="green-or-p95"):
        validate_before(value, RELEASE)


def test_preflight_rejects_a_source_timestamp_in_the_future():
    value = snapshot()
    value["source"]["latest_observed_at"] = dt.datetime.now(dt.timezone.utc) + dt.timedelta(minutes=1)
    with pytest.raises(RuntimeError, match="in the future"):
        validate_before(value, RELEASE)


def write_resource_evidence(tmp_path, observed_at):
    path = tmp_path / "resource.json"
    path.write_text(json.dumps({
        "disk_available_bytes": 80 * 1024**3,
        "observed_at": observed_at.isoformat().replace("+00:00", "Z"),
    }))
    os.chmod(path, 0o600)
    return path


def test_resource_evidence_preflight_accepts_a_fresh_private_observation(tmp_path):
    path = write_resource_evidence(
        tmp_path,
        NOW - dt.timedelta(seconds=MAX_RESOURCE_EVIDENCE_AGE_SECONDS - 1),
    )
    result = validate_resource_evidence(path, NOW)
    assert result["disk_available_bytes"] == 80 * 1024**3


def test_resource_evidence_preflight_accepts_the_observed_cron_boundary(tmp_path):
    assert MAX_RESOURCE_EVIDENCE_AGE_SECONDS == 4 * 60 + 30
    path = write_resource_evidence(tmp_path, NOW - dt.timedelta(seconds=240.5))
    assert validate_resource_evidence(path, NOW)["disk_available_bytes"] == 80 * 1024**3


def test_resource_evidence_preflight_defers_before_the_database_ttl_gap(tmp_path):
    path = write_resource_evidence(
        tmp_path,
        NOW - dt.timedelta(seconds=MAX_RESOURCE_EVIDENCE_AGE_SECONDS + 1),
    )
    with pytest.raises(RuntimeError, match="not fresh enough"):
        validate_resource_evidence(path, NOW)


def test_resource_evidence_preflight_rejects_an_untrusted_file(tmp_path):
    path = write_resource_evidence(tmp_path, NOW)
    os.chmod(path, 0o644)
    with pytest.raises(RuntimeError, match="untrusted"):
        validate_resource_evidence(path, NOW)


def test_automatic_recovery_requires_one_exact_reviewed_run():
    class Cursor:
        def __init__(self, rows): self.rows = rows
        def __enter__(self): return self
        def __exit__(self, *_args): return None
        def execute(self, *_args): return None
        def fetchall(self): return self.rows

    class Connection:
        def __init__(self, rows): self.rows = rows
        def cursor(self, **_kwargs): return Cursor(self.rows)

    receipt_id = "20261203T080608Z-afcae5816df8b0f9"
    assert discover_recovery_run(
        Connection([{"run_id": 2741, "release_sha": RELEASE}]),
        RELEASE, receipt_id,
    ) == 2741
    assert discover_recovery_run(Connection([]), RELEASE, receipt_id) is None
    for rows in ([{"run_id": 2741, "release_sha": RELEASE},
                     {"run_id": 2742, "release_sha": RELEASE}],
                 [{"run_id": 2741, "release_sha": "b" * 40}]):
        with pytest.raises(RuntimeError, match="uniquely match"):
            discover_recovery_run(Connection(rows), RELEASE, receipt_id)


def test_pre_admission_recovery_requires_no_open_database_work():
    value = snapshot()
    receipt_id = "20261203T080608Z-afcae5816df8b0f9"
    result = validate_not_admitted(value, receipt_id)
    assert result["mode"] == "recover-empty"
    assert result["receipt_binding"]["run_id"] is None
    value["database"]["open_windows"] = 1
    with pytest.raises(RuntimeError, match="open_windows"):
        validate_not_admitted(value, receipt_id)
    value = snapshot()
    value["database"]["database_name"] = "other"
    with pytest.raises(RuntimeError, match="identity changed"):
        validate_not_admitted(value, receipt_id)


def test_recovery_binds_the_api_and_database_to_one_project():
    project = "cxgnnelmgoagopngjosv"
    validate_project_binding(
        f"postgresql://postgres.{project}:secret@pooler.supabase.com:5432/postgres",
        f"https://{project}.supabase.co",
    )
    with pytest.raises(RuntimeError, match="project binding changed"):
        validate_project_binding(
            "postgresql://postgres.otherproject123456:secret@pooler.supabase.com/postgres",
            f"https://{project}.supabase.co",
        )


def test_dedicated_wrapper_uses_the_steady_two_lock_scheduler():
    wrapper = (Path(__file__).parents[1] / "scripts/vps/run_leaderboard_dedicated_lane.sh").read_text(
        encoding="utf-8"
    )
    assert "PUBLISHER_WINDOW" not in wrapper
    assert "publisher_window_available" not in wrapper
    assert "leaderboard_resource_meter.py" not in wrapper
    assert "sleep 60" not in wrapper
    assert "fixture_core_reservation" not in wrapper
    assert "canonical_lock" not in wrapper
    assert 'flock -n 9' in wrapper
    assert 'run_with_database_heavy_lock 0 run_one' in wrapper
    ordinary = wrapper.split("run_one() {", 1)[1]
    assert ordinary.index('admit_one || return "$?"') < ordinary.index("worker_started")
    assert 'ADMISSION_DENIED phase=' in wrapper
    assert 'log_admission_failure "$work/database-before.json" before' in wrapper
    assert 'log_admission_failure "$work/database-recovery.json" auto_recovery' in wrapper
    assert 'source_release_mismatch' in wrapper
    assert 'idle_transaction' in wrapper
    assert 'resource_lock_timeout' in wrapper
    assert "--fixture-limit 50 --max-seconds 180" in wrapper
    assert "--capture-limit 25 --cohort-limit 8 --job-limit 25" in wrapper
    assert '--league-ids "8,9,82,301,384,564"' in wrapper


def test_admission_logger_redacts_synthetic_failed_json(tmp_path):
    wrapper = (Path(__file__).resolve().parents[1] /
               "scripts/vps/run_leaderboard_dedicated_lane.sh").read_text()
    embedded = re.search(
        r"log_admission_failure\(\) \{\n  python3 - \"\$1\" \"\$2\" <<'PY' >&2\n(.*?)\nPY\n\}",
        wrapper, re.S,
    )
    assert embedded is not None
    failure = tmp_path / "failed.json"
    failure.write_text(json.dumps({"ok": False,
        "reason": "canceling statement due to lock timeout; token=NEVER_PRINT_ME"}))
    result = subprocess.run(
        [sys.executable, "-c", embedded.group(1), str(failure), "auto_recovery"],
        capture_output=True, text=True, check=True,
    )
    assert "phase=auto_recovery reason_code=resource_lock_timeout" in result.stdout
    assert "NEVER_PRINT_ME" not in result.stdout + result.stderr
    failure.write_text("invalid json with NEVER_PRINT_ME")
    result = subprocess.run(
        [sys.executable, "-c", embedded.group(1), str(failure), "before"],
        capture_output=True, text=True, check=True,
    )
    assert "phase=before reason_code=other_preflight_rejection" in result.stdout
    assert "NEVER_PRINT_ME" not in result.stdout + result.stderr
    assert "LEADERBOARD_DEDICATED_LANE_COHORT" in wrapper
    assert '--cohort-limit 1' in wrapper
    assert '"${scope_args[@]}"' in wrapper
    assert MAX_RUN_DURATION_SECONDS == 185


@pytest.mark.parametrize("reasons,expected_status,expected_phases,expected_checks", [
    ([None], 0, [], 1),
    (["database admission found nonzero idle_in_transaction", None], 0, ["before"], 2),
    (["database admission found nonzero lock_waiters",
      "database admission found nonzero lock_waiters"], 75, ["before", "recheck"], 2),
    (["database admission found nonzero idle_in_transaction",
      "latest source cycle is not a successful matching release"], 75,
     ["before", "recheck"], 2),
    (["disk resource evidence is not fresh enough to start the lane"], 75,
     ["before"], 1),
])
def test_ordinary_admission_rechecks_only_transient_blockers(
    tmp_path, reasons, expected_status, expected_phases, expected_checks,
):
    wrapper = (Path(__file__).resolve().parents[1] /
               "scripts/vps/run_leaderboard_dedicated_lane.sh").read_text()
    block = wrapper.split("# Begin bounded ordinary admission recheck.", 1)[1].split(
        "# End bounded ordinary admission recheck.", 1)[0]
    block = block[block.index('if ! "$ROOT/.venv/bin/python3"'):]
    root = tmp_path / "runtime"
    mock = root / ".venv/bin/python3"
    mock.parent.mkdir(parents=True)
    mock.write_text("#!" + sys.executable + "\n" + """
import json,os,sys
from pathlib import Path
counter=Path(os.environ['MOCK_INDEX_FILE'])
index=int(counter.read_text()) if counter.exists() else 0
sequence=json.loads(os.environ['MOCK_SEQUENCE'])
counter.write_text(str(index+1))
reason=sequence[index]
print(json.dumps({'ok':reason is None,'reason':reason}))
sys.exit(0 if reason is None else 1)
""")
    mock.chmod(0o755)
    work = tmp_path / "work"
    work.mkdir()
    phases = tmp_path / "phases"
    sleeps = tmp_path / "sleeps"
    shell = ("set -euo pipefail\n"
             + "ROOT=" + shlex.quote(str(root)) + "\n"
             + "work=" + shlex.quote(str(work)) + "\n"
             + 'log_admission_failure() { printf "%s\\n" "$2" >> "$PHASES"; }\n'
             + 'sleep() { printf "%s\\n" "$1" >> "$SLEEPS"; }\n'
             + block + '\nprintf "ADMITTED\\n"\n')
    env = {**os.environ, "MOCK_INDEX_FILE": str(tmp_path / "index"),
           "MOCK_SEQUENCE": json.dumps(reasons), "PHASES": str(phases),
           "SLEEPS": str(sleeps)}
    result = subprocess.run(["bash", "-c", shell], env=env,
                            capture_output=True, text=True)
    assert result.returncode == expected_status, result.stderr
    if expected_status == 0:
        assert json.loads((work / "database-before.json").read_text()) == {"ok": True, "reason": None}
    assert int((tmp_path / "index").read_text()) == expected_checks
    assert (phases.read_text().splitlines() if phases.exists() else []) == expected_phases
    assert (sleeps.read_text().splitlines() if sleeps.exists() else []) == (
        ["4"] if expected_checks == 2 else [])
    assert ("ADMITTED" in result.stdout) is (expected_status == 0)
    assert "--recover-completed" in wrapper
    assert "recover-auto" in wrapper
    assert "--empty --quarantine" in wrapper
    assert "AUTO-RECOVERED" in wrapper
    assert "leaderboard_dedicated_lane_recovery.py" in wrapper
    assert "--receipt-id \"$recovery_receipt_id\"" in wrapper
    assert '--release-sha "$recovery_release_sha"' in wrapper
    assert "'state':'worker_completed'" in wrapper
    assert 'rm -- "$LANE_QUARANTINE"' in wrapper
    assert wrapper.index('rm -- "$LANE_QUARANTINE"') < wrapper.index(
        'echo "dedicated leaderboard lane PASS'
    )


@pytest.mark.parametrize(("accounting_mode", "expected_wal_limit", "expected_temp_limit"), [
    ("statement_exact", MAX_RUN_WAL_BYTES, MAX_RUN_TEMP_BYTES),
    ("database_window", MAX_DATABASE_WINDOW_WAL_BYTES, MAX_DATABASE_WINDOW_TEMP_BYTES),
])
def test_clean_runs_fit_the_reviewed_per_run_envelope(
    accounting_mode, expected_wal_limit, expected_temp_limit,
):
    class Cursor:
        def __enter__(self): return self
        def __exit__(self, *_args): return None
        def execute(self, *_args): return None
        def fetchone(self):
            return {
                "run_id": 2666,
                "release_sha": RELEASE,
                "started_at": NOW - dt.timedelta(seconds=175),
                "finished_at": NOW,
                "claimed_count": 109,
                "succeeded_count": 109,
                "failed_count": 0,
                "wal_bytes": 17_518_736,
                "resource_temp_bytes": 67_387_392,
                "resource_accounting_mode": accounting_mode,
                "resource_window_finished_at": NOW,
                "failure_summary": None,
            }

    class Connection:
        def cursor(self, **_kwargs): return Cursor()

    value = snapshot()
    result = validate_after(value, Connection(), RELEASE, 2666)
    assert result["ok"] is True
    assert result["per_run_limits"] == {
        "wal_bytes": expected_wal_limit,
        "wal_enforced": True,
        "temp_bytes": expected_temp_limit,
        "temp_enforced": True,
    }
    assert MAX_RUN_WAL_BYTES == 128 * 1024 * 1024
    assert MAX_DATABASE_WINDOW_WAL_BYTES == 256 * 1024 * 1024
    assert MAX_RUN_TEMP_BYTES == 128 * 1024 * 1024
    assert MAX_DATABASE_WINDOW_TEMP_BYTES == 384 * 1024 * 1024


@pytest.mark.parametrize(("accounting_mode", "wal_bytes", "passes"), [
    ("database_window", 244_309_040, True),  # Production run 3051; all 14 claims completed.
    ("database_window", MAX_DATABASE_WINDOW_WAL_BYTES + 1, False),
    ("statement_exact", 244_309_040, False),
])
def test_shared_window_wal_stop_distinguishes_database_from_exact_attribution(
    accounting_mode, wal_bytes, passes,
):
    class Cursor:
        def __enter__(self): return self
        def __exit__(self, *_args): return None
        def execute(self, *_args): return None
        def fetchone(self):
            return {
                "run_id": 3051, "release_sha": RELEASE,
                "started_at": NOW - dt.timedelta(seconds=104), "finished_at": NOW,
                "claimed_count": 14, "succeeded_count": 14, "failed_count": 0,
                "wal_bytes": wal_bytes, "resource_temp_bytes": 146_738_890,
                "resource_accounting_mode": accounting_mode,
                "resource_window_finished_at": NOW, "failure_summary": None,
            }

    class Connection:
        def cursor(self, **_kwargs): return Cursor()

    if passes:
        result = validate_after(snapshot(), Connection(), RELEASE, 3051)
        assert result["per_run_limits"]["wal_bytes"] == MAX_DATABASE_WINDOW_WAL_BYTES
    else:
        with pytest.raises(RuntimeError, match="per-run WAL or temp stop"):
            validate_after(snapshot(), Connection(), RELEASE, 3051)


@pytest.mark.parametrize(("accounting_mode", "temp_bytes", "passes"), [
    ("statement_exact", MAX_RUN_TEMP_BYTES, True),
    ("statement_exact", MAX_RUN_TEMP_BYTES + 1, False),
    ("database_window", 172_875_025, True),
    ("database_window", MAX_DATABASE_WINDOW_TEMP_BYTES, True),
    ("database_window", MAX_DATABASE_WINDOW_TEMP_BYTES + 1, False),
])
def test_temp_stop_distinguishes_exact_from_shared_database_accounting(
    accounting_mode, temp_bytes, passes,
):
    class Cursor:
        def __enter__(self): return self
        def __exit__(self, *_args): return None
        def execute(self, *_args): return None
        def fetchone(self):
            return {
                "run_id": 2669,
                "release_sha": RELEASE,
                "started_at": NOW - dt.timedelta(seconds=80),
                "finished_at": NOW,
                "claimed_count": 50,
                "succeeded_count": 50,
                "failed_count": 0,
                "wal_bytes": 2_819_144,
                "resource_temp_bytes": temp_bytes,
                "resource_accounting_mode": accounting_mode,
                "resource_window_finished_at": NOW,
                "failure_summary": None,
            }

    class Connection:
        def cursor(self, **_kwargs): return Cursor()

    if passes:
        result = validate_after(snapshot(), Connection(), RELEASE, 2669)
        expected = (
            MAX_RUN_TEMP_BYTES
            if accounting_mode == "statement_exact"
            else MAX_DATABASE_WINDOW_TEMP_BYTES
        )
        assert result["per_run_limits"]["temp_bytes"] == expected
    else:
        with pytest.raises(RuntimeError, match="per-run WAL or temp stop"):
            validate_after(snapshot(), Connection(), RELEASE, 2669)


@pytest.mark.parametrize(("accounting_mode", "claimed_count", "passes"), [
    ("database_window", 0, True),
    ("database_window", 1, False),
    ("statement_exact", 0, False),
])
def test_only_shared_database_window_temp_is_unattributed_for_zero_work(
    accounting_mode, claimed_count, passes,
):
    class Cursor:
        def __enter__(self): return self
        def __exit__(self, *_args): return None
        def execute(self, *_args): return None
        def fetchone(self):
            return {
                "run_id": 2695, "release_sha": RELEASE,
                "started_at": NOW - dt.timedelta(seconds=72), "finished_at": NOW,
                "claimed_count": claimed_count, "succeeded_count": claimed_count,
                "failed_count": 0, "wal_bytes": 1_315_008,
                "resource_temp_bytes": MAX_DATABASE_WINDOW_TEMP_BYTES + 200_000_000,
                "resource_accounting_mode": accounting_mode,
                "resource_window_finished_at": NOW, "failure_summary": None,
            }

    class Connection:
        def cursor(self, **_kwargs): return Cursor()

    if passes:
        result = validate_after(snapshot(), Connection(), RELEASE, 2695)
        assert result["shared_database_temp_unattributed"] is True
        assert result["per_run_limits"]["temp_enforced"] is False
    else:
        with pytest.raises(RuntimeError, match="per-run WAL or temp stop"):
            validate_after(snapshot(), Connection(), RELEASE, 2695)


@pytest.mark.parametrize(("accounting_mode", "claimed_count", "passes"), [
    ("database_window", 0, True),
    ("database_window", 1, False),
    ("statement_exact", 0, False),
])
def test_zero_claim_database_window_does_not_quarantine_on_shared_wal(
    accounting_mode, claimed_count, passes,
):
    class Cursor:
        def __enter__(self): return self
        def __exit__(self, *_args): return None
        def execute(self, *_args): return None
        def fetchone(self):
            return {
                "run_id": 2855, "release_sha": RELEASE,
                "started_at": NOW - dt.timedelta(seconds=80), "finished_at": NOW,
                "claimed_count": claimed_count, "succeeded_count": claimed_count,
                "failed_count": 0, "wal_bytes": MAX_DATABASE_WINDOW_WAL_BYTES + 1,
                "resource_temp_bytes": 170_128_272,
                "resource_accounting_mode": accounting_mode,
                "resource_window_finished_at": NOW, "failure_summary": None,
            }

    class Connection:
        def cursor(self, **_kwargs): return Cursor()

    if passes:
        result = validate_after(snapshot(), Connection(), RELEASE, 2855)
        assert result["shared_database_wal_unattributed"] is True
        assert result["per_run_limits"]["wal_enforced"] is False
        assert result["per_run_limits"]["temp_enforced"] is False
    else:
        with pytest.raises(RuntimeError, match="per-run WAL or temp stop"):
            validate_after(snapshot(), Connection(), RELEASE, 2855)


def test_recovery_requires_a_later_green_database_interval(monkeypatch):
    value = snapshot()
    value["status"].update({"resource_paused": False, "resource_pause_reason": None})
    value["status"]["resource_guard"] = {"ok": True, "breaches": []}

    class Cursor:
        def __init__(self): self.query_count = 0
        def __enter__(self): return self
        def __exit__(self, *_args): return None
        def execute(self, *_args): self.query_count += 1
        def fetchone(self):
            return {
                "run_id": 2663, "release_sha": RELEASE,
                "started_at": NOW - dt.timedelta(seconds=100), "finished_at": NOW,
                "claimed_count": 106, "succeeded_count": 106, "failed_count": 0,
                "wal_bytes": 1, "resource_temp_bytes": 1,
                "resource_accounting_mode": "statement_exact",
                "resource_window_finished_at": NOW, "failure_summary": None,
            }
        def fetchall(self):
            return [{
                "run_id": 2663, "release_sha": RELEASE,
                "started_at": dt.datetime(2026, 11, 28, 21, 53, 6, tzinfo=dt.timezone.utc),
            }]

    class Connection:
        def cursor(self, **_kwargs): return Cursor()

    result = validate_recovery(
        value, Connection(), RELEASE, 2663, "20261128T215304Z-e38c5ac5babc4dfd",
    )
    assert result["mode"] == "recover"
    assert result["receipt_binding"]["run_id"] == 2663

    new_release = "b" * 40
    transitioned = validate_recovery(
        value, Connection(), new_release, 2663,
        "20261128T215304Z-e38c5ac5babc4dfd", RELEASE,
    )
    assert transitioned["run"]["release_sha"] == RELEASE
    assert transitioned["receipt_binding"]["release_sha"] == RELEASE
    with pytest.raises(RuntimeError, match="outside the exact transition pair"):
        validate_recovery(
            value, Connection(), new_release, 2663,
            "20261128T215304Z-e38c5ac5babc4dfd",
        )

    class AdjacentCursor(Cursor):
        def fetchall(self):
            return [
                {
                    "run_id": 2662, "release_sha": RELEASE,
                    "started_at": dt.datetime(2026, 11, 28, 21, 53, 5, tzinfo=dt.timezone.utc),
                },
                *super().fetchall(),
            ]

    class AdjacentConnection:
        def cursor(self, **_kwargs): return AdjacentCursor()

    with pytest.raises(RuntimeError, match="not uniquely bound"):
        validate_recovery(
            value, AdjacentConnection(), RELEASE, 2663,
            "20261128T215304Z-e38c5ac5babc4dfd",
        )
    value["database"]["open_rolling_reservations"] = 1
    with pytest.raises(RuntimeError, match="open_rolling_reservations"):
        validate_recovery(
            value, Connection(), RELEASE, 2663, "20261128T215304Z-e38c5ac5babc4dfd",
        )


def test_recovery_has_a_separate_bounded_temp_ceiling_for_committed_work():
    value = snapshot()
    value["status"].update({"resource_paused": False, "resource_pause_reason": None})
    value["status"]["resource_guard"] = {"ok": True, "breaches": []}

    class Cursor:
        def __init__(self, temp_bytes):
            self.temp_bytes = temp_bytes
        def __enter__(self): return self
        def __exit__(self, *_args): return None
        def execute(self, *_args): return None
        def fetchone(self):
            return {
                "run_id": 2667, "release_sha": RELEASE,
                "started_at": dt.datetime(2026, 12, 2, 21, 8, 11, tzinfo=dt.timezone.utc),
                "finished_at": dt.datetime(2026, 12, 2, 21, 9, 59, tzinfo=dt.timezone.utc),
                "claimed_count": 250, "succeeded_count": 250, "failed_count": 0,
                "wal_bytes": 7_243_592, "resource_temp_bytes": self.temp_bytes,
                "resource_accounting_mode": "database_window",
                "resource_window_finished_at": NOW, "failure_summary": None,
            }
        def fetchall(self):
            return [{
                "run_id": 2667, "release_sha": RELEASE,
                "started_at": dt.datetime(2026, 12, 2, 21, 8, 11, tzinfo=dt.timezone.utc),
            }]

    class Connection:
        def __init__(self, temp_bytes): self.temp_bytes = temp_bytes
        def cursor(self, **_kwargs): return Cursor(self.temp_bytes)

    receipt_id = "20261202T210809Z-2caf8069c1d5b42b"
    committed_temp_bytes = 341_584_690
    result = validate_recovery(
        value, Connection(committed_temp_bytes), RELEASE, 2667, receipt_id,
    )
    assert result["per_run_limits"]["temp_bytes"] == MAX_RECOVERY_TEMP_BYTES
    assert MAX_RECOVERY_TEMP_BYTES == 384 * 1024 * 1024
    with pytest.raises(RuntimeError, match="per-run WAL or temp stop"):
        validate_recovery(
            value, Connection(MAX_RECOVERY_TEMP_BYTES + 1), RELEASE, 2667, receipt_id,
        )


def test_recovery_acknowledges_only_completed_known_guard_failures():
    value = snapshot()
    value["status"].update({"resource_paused": False, "resource_pause_reason": None})
    value["status"]["resource_guard"] = {"ok": True, "breaches": []}

    class Cursor:
        def __init__(self, failure_summary): self.failure_summary = failure_summary
        def __enter__(self): return self
        def __exit__(self, *_args): return None
        def execute(self, *_args): return None
        def fetchone(self):
            return {
                "run_id": 2668, "release_sha": RELEASE,
                "started_at": dt.datetime(2026, 12, 2, 21, 23, 8, tzinfo=dt.timezone.utc),
                "finished_at": dt.datetime(2026, 12, 2, 21, 24, 30, tzinfo=dt.timezone.utc),
                "claimed_count": 75, "succeeded_count": 75, "failed_count": 1,
                "wal_bytes": 1_185_224, "resource_temp_bytes": 170_962_446,
                "resource_accounting_mode": "database_window",
                "resource_window_finished_at": NOW,
                "failure_summary": self.failure_summary,
            }
        def fetchall(self):
            return [{
                "run_id": 2668, "release_sha": RELEASE,
                "started_at": dt.datetime(2026, 12, 2, 21, 23, 8, tzinfo=dt.timezone.utc),
            }]

    class Connection:
        def __init__(self, failure_summary): self.failure_summary = failure_summary
        def cursor(self, **_kwargs): return Cursor(self.failure_summary)

    receipt_id = "20261202T212306Z-ed34688beffb81ca"
    result = validate_recovery(
        value, Connection(RETIRED_ROLLING_TEMP_FAILURE), RELEASE, 2668, receipt_id,
    )
    assert result["acknowledged_failure"] == RETIRED_ROLLING_TEMP_FAILURE
    source_result = validate_recovery(
        value, Connection(SOURCE_EVIDENCE_FAILURE), RELEASE, 2668, receipt_id,
    )
    assert source_result["acknowledged_failure"] == SOURCE_EVIDENCE_FAILURE
    with pytest.raises(RuntimeError, match="recorded a failure"):
        validate_recovery(
            value, Connection("some other failure"), RELEASE, 2668, receipt_id,
        )


def test_exact_completed_guard_lock_timeout_requires_later_green_interval():
    started = dt.datetime(2026, 12, 13, 17, 59, 7, tzinfo=dt.timezone.utc)
    finished = dt.datetime(2026, 12, 13, 18, 0, 42, tzinfo=dt.timezone.utc)
    summary = (
        'canceling statement due to lock timeout\n'
        'CONTEXT:  while locking tuple (31,5) in relation "pipeline_state"\n'
        'SQL statement "SELECT *                     FROM leaderboard_shadow_v1.pipeline_state\n'
        '  WHERE singleton\n  FOR UPDATE"\n'
        'PL/pgSQL function leaderboard_shadow_v1.enforce_resource_guard(boolean) line 20 at SQL statement\n'
        'PL/pgSQL function leaderboard_shadow_v1.enforce_dedicated_lane_resource_guard_v1(boolean) line 10 at assignment\n'
    )
    assert GUARD_LOCK_TIMEOUT.fullmatch(summary)
    run = {
        "run_id": 8353, "release_sha": RELEASE, "started_at": started,
        "finished_at": finished, "claimed_count": 26, "succeeded_count": 26,
        "failed_count": 1, "failure_summary": summary,
        "resource_accounting_mode": "database_window_fallback",
        "resource_window_finished_at": finished,
        "wal_bytes": 116_107_552, "resource_temp_bytes": 124_410_412,
    }

    class Cursor:
        def __enter__(self): return self
        def __exit__(self, *_args): return None
        def execute(self, *_args): return None
        def fetchone(self): return run
        def fetchall(self): return [run]

    class Connection:
        def cursor(self, **_kwargs): return Cursor()

    value = snapshot()
    value["status"].update({"resource_paused": False, "resource_pause_reason": None})
    value["status"]["resource_guard"] = {"ok": True, "breaches": []}
    value["trial"]["last_resource_check_at"] = finished + dt.timedelta(seconds=1)
    receipt = "20261213T175906Z-2cf0d9a6bffc5ecc"
    with pytest.raises(RuntimeError, match="recorded a failure"):
        validate_after(value, Connection(), RELEASE, 8353)
    assert validate_recovery(value, Connection(), RELEASE, 8353, receipt)[
        "acknowledged_failure"] == summary
    value["trial"]["last_resource_check_at"] = finished - dt.timedelta(seconds=3)
    with pytest.raises(RuntimeError, match="later resource check"):
        validate_recovery(value, Connection(), RELEASE, 8353, receipt)
    value["trial"]["last_resource_check_at"] = finished + dt.timedelta(seconds=1)
    run["failure_summary"] = summary.replace('relation "pipeline_state"', 'relation "other_state"')
    with pytest.raises(RuntimeError, match="recorded a failure"):
        validate_recovery(value, Connection(), RELEASE, 8353, receipt)
    run["failure_summary"] = summary
    for field,bad in (("wal_bytes", None), ("wal_bytes", -1),
                      ("wal_bytes", Decimal("NaN")),
                      ("resource_temp_bytes", None), ("resource_temp_bytes", -1)):
        original = run[field]
        run[field] = bad
        with pytest.raises(RuntimeError, match="lacks measured WAL or temp bytes"):
            validate_recovery(value, Connection(), RELEASE, 8353, receipt)
        run[field] = original
    run["wal_bytes"] = MAX_DATABASE_WINDOW_WAL_BYTES + 1
    with pytest.raises(RuntimeError, match="WAL or temp stop"):
        validate_recovery(value, Connection(), RELEASE, 8353, receipt)
