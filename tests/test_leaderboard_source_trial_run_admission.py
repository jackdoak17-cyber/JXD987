import datetime as dt

import pytest

from scripts.leaderboard_shadow_worker import (
    SOURCE_P95_BREACH,
    start_worker_run,
    verify_locked_worker_admission,
)


NOW = dt.datetime.now(dt.timezone.utc)
WORKER = "a" * 40
BASELINE = "92247c491a27"
TRIAL = "d8a8788635c1"


def state():
    return {
        "release_sha": WORKER,
        "worker_enabled": True,
        "capture_enabled": True,
        "backfill_enabled": False,
        "resource_paused": False,
        "resource_pause_reason": None,
        "source_ingestion_release_id": BASELINE,
        "source_trial_release_id": TRIAL,
        "source_trial_expires_at": NOW + dt.timedelta(minutes=30),
        "latest_release_id": TRIAL,
        "emergency_handoff_active": True,
    }


def test_locked_admission_accepts_the_registered_trial_and_p95_yellow():
    row = state()
    verify_locked_worker_admission(row, WORKER, NOW)
    row.update(resource_paused=True, resource_pause_reason=SOURCE_P95_BREACH)
    verify_locked_worker_admission(row, WORKER, NOW)


@pytest.mark.parametrize("change,reason", [
    ({"release_sha": "b" * 40}, "worker release changed"),
    ({"source_trial_release_id": "73e504eecdd6", "emergency_handoff_active": False},
     "source release changed"),
    ({"emergency_handoff_active": False}, "registration changed"),
    ({"source_trial_expires_at": NOW - dt.timedelta(seconds=1)}, "expired"),
    ({"resource_paused": True, "resource_pause_reason": "shadow_bytes_limit"},
     "control state changed"),
])
def test_locked_admission_rejects_changed_state(change, reason):
    row = state()
    row.update(change)
    with pytest.raises(RuntimeError, match=reason):
        verify_locked_worker_admission(row, WORKER, NOW)


def test_run_start_rechecks_under_row_lock_before_any_run_insert(monkeypatch):
    from scripts import leaderboard_shadow_worker as worker

    monkeypatch.setattr(worker, "RELEASE_SHA", WORKER)
    row = state()
    row.update(source_trial_release_id="73e504eecdd6", emergency_handoff_active=False)
    columns = (
        "release_sha", "worker_enabled", "capture_enabled", "backfill_enabled",
        "resource_paused", "resource_pause_reason", "source_ingestion_release_id",
        "source_trial_release_id", "source_trial_expires_at", "latest_release_id",
        "emergency_handoff_active",
    )

    class Cursor:
        def __init__(self):
            self.sql = []

        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return False

        def execute(self, sql, _params=None):
            self.sql.append(sql.lower())

        def fetchone(self):
            return tuple(row[key] for key in columns)

    class Connection:
        def __init__(self):
            self.cur = Cursor()

        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return False

        def cursor(self):
            return self.cur

    conn = Connection()
    with pytest.raises(RuntimeError, match="source release changed"):
        start_worker_run(conn, "local-test")
    assert any("for update of state" in sql for sql in conn.cur.sql)
    assert not any("insert into leaderboard_shadow_v1.worker_runs" in sql
                   for sql in conn.cur.sql)
