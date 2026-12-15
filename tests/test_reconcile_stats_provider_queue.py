from __future__ import annotations

import json
import sqlite3
import subprocess
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace

from scripts import reconcile_stats_provider_queue as queue
from scripts import postmatch_fixture_detail_delivery as postmatch
from scripts.postmatch_fixture_detail_delivery import (
    HANDOFF_REQUEUE_REASON,
    LEGACY_PENDING_REASON,
    ensure_ledger,
    hydrate_missing_source_delivery_history,
    recover_stale_running,
    repair_legacy_ledger,
    interleave_candidate_lanes,
    interleave_retry_lanes,
    target_candidate_quotas,
    target_retry_lane_quotas,
)


class FakeSportMonksClient:
    calls: list[str] = []
    responses: dict[str, list[int]] = {}

    def __init__(self) -> None:
        pass

    def request(self, method: str, endpoint: str, params: dict[str, object]) -> dict[str, object]:
        assert method == "GET"
        assert params["include"] == queue.DETAIL_INCLUDE
        self.calls.append(endpoint)
        ids = [int(value) for value in endpoint.rsplit("/", 1)[1].split(",")]
        returned = self.responses.get(endpoint, ids)
        rows = [
            {"id": fixture_id, "statistics": [], "lineups": [],
             "periods": [{"id": fixture_id * 10, "sort_order": 2, "ended": 1730000000}]}
            for fixture_id in returned
        ]
        return {"data": rows if "/multi/" in endpoint else rows[0]}


def test_confirmed_sparse_publish_lock_gets_one_ordinary_early_retry(monkeypatch) -> None:
    """The 19732590 failure must not inherit the fourth attempt's 180m delay."""
    updates: list[dict[str, object]] = []
    publications: list[int] = []
    monkeypatch.setattr(queue, "update_ledger", lambda *_args, **kwargs: updates.append(kwargs))
    monkeypatch.setattr(queue, "publish_delivery_status", lambda _url, _conn, fixture_id, **_kwargs:
                        publications.append(fixture_id))
    now = datetime(2026, 12, 13, 17, 41, 5, tzinfo=timezone.utc)
    failure = queue.ExportCommandResult.failure(
        fixture_ids=[19732590], failure_class="exporter", stage="fixture_detail_publish",
        message="Atomic fixture-detail publish failed for fixture 19732590: "
                "canceling statement due to lock timeout",
    )
    candidate = {
        "fixture_id": 19732590, "attempt": 4,
        "assessment": SimpleNamespace(status="provider_sparse"),
        "source": object(), "snapshot_id": 310065, "stable_count": 2,
        "prior_export_lock_retry_used": False,
    }
    due, early = queue.record_export_failure(None, "postgres://unused", candidate, failure, now=now)
    assert (due, early) == ("2026-12-13T17:56:05Z", True)
    assert updates[-1]["next_attempt_at"] == "2026-12-13T17:56:05Z"
    assert str(updates[-1]["error"]).startswith(postmatch.EXPORT_LOCK_EARLY_RETRY_MARKER)
    assert updates[-1]["assessment"] is candidate["assessment"]
    assert updates[-1]["source"] is candidate["source"]
    assert publications == [19732590]

    candidate["attempt"] = 5
    candidate["prior_export_lock_retry_used"] = True
    due, early = queue.record_export_failure(None, "postgres://unused", candidate, failure, now=now)
    assert (due, early) == (postmatch.backoff_time(5, now), True)
    assert updates[-1]["next_attempt_at"] == postmatch.backoff_time(5, now)
    assert str(updates[-1]["error"]).startswith(postmatch.EXPORT_LOCK_EARLY_RETRY_MARKER)
    assert publications == [19732590, 19732590]


def test_early_publish_retry_keeps_quality_and_exact_failure_guards() -> None:
    now = datetime(2026, 12, 13, 17, 41, 5, tzinfo=timezone.utc)
    base = dict(
        fixture_id=19732590, attempt=4, now=now,
        message="Atomic fixture-detail publish failed for fixture 19732590: "
                "canceling statement due to lock timeout",
        failure_class="exporter", stage="fixture_detail_publish",
        assessment=SimpleNamespace(status="provider_sparse"),
        stable_count=2, snapshot_id=310065, prior_retry_used=False,
    )
    for attempt, expected_due, expected_used in (
        (1, "2026-12-13T17:56:05Z", False),
        (2, "2026-12-13T17:56:05Z", True),
        (4, "2026-12-13T17:56:05Z", True),
    ):
        assert postmatch.export_lock_retry_decision(**(base | {"attempt": attempt})) == (
            expected_due, expected_used,
        )
    # The same normalized payload's second lock failure cannot earn a second
    # early slot, including when the first one occurred at attempt two.
    assert postmatch.export_lock_retry_decision(**(base | {
        "attempt": 3, "prior_retry_used": True,
    })) == (postmatch.backoff_time(3, now), True)
    for changed in (
        {"stable_count": 1}, {"snapshot_id": None},
        {"assessment": SimpleNamespace(status="provider_pending")},
        {"failure_class": "provider"}, {"stage": "batch_outcome_unverified"},
        {"message": "Atomic fixture-detail publish failed for fixture 19732590: foreign key violation"},
        {"message": "Atomic fixture-detail publish failed for fixture 19732591: canceling statement due to lock timeout"},
        {"prior_retry_used": True},
    ):
        due, _used = postmatch.export_lock_retry_decision(**(base | changed))
        assert due == postmatch.backoff_time(4, now)


def test_early_retry_marker_survives_a_crashed_running_attempt() -> None:
    conn = sqlite3.connect(":memory:")
    ensure_ledger(conn)
    marker = postmatch.EXPORT_LOCK_EARLY_RETRY_MARKER
    conn.execute(
        "insert into fixture_detail_deliveries "
        "(fixture_id,status,attempts,first_seen_at,updated_at,last_error) "
        "values (19732590,'export_failed',4,'2026-12-13T15:07:06Z',"
        "'2026-12-13T17:41:05Z',?)",
        (marker + " exporter:fixture_detail_publish: lock timeout",),
    )
    attempt = postmatch.ledger_attempt_start(
        conn, 19732590, datetime(2026, 12, 13, 18, 7, tzinfo=timezone.utc),
    )
    assert attempt == 5
    status, last_error = conn.execute(
        "select status,last_error from fixture_detail_deliveries where fixture_id=19732590"
    ).fetchone()
    assert status == "running"
    assert last_error.startswith(marker)
    postmatch.update_ledger(conn, 19732590, "running", attempt, error=last_error)
    assert conn.execute(
        "select last_error from fixture_detail_deliveries where fixture_id=19732590"
    ).fetchone()[0].startswith(marker)

    conn.execute("update fixture_detail_deliveries set last_error='ordinary failure' where fixture_id=19732590")
    postmatch.ledger_attempt_start(
        conn, 19732590, datetime(2026, 12, 13, 18, 22, tzinfo=timezone.utc),
    )
    assert conn.execute(
        "select last_error from fixture_detail_deliveries where fixture_id=19732590"
    ).fetchone()[0] is None


def test_no_candidate_run_skips_source_schema_preparation(monkeypatch, tmp_path) -> None:
    source = sqlite3.connect(":memory:")
    report_path = tmp_path / "queue.json"
    sqlite_path = tmp_path / "source.sqlite"

    monkeypatch.setenv("SUPABASE_DB_URL_SESSION", "postgres://unused")
    monkeypatch.setenv("JXD_DB_PATH", str(sqlite_path))
    monkeypatch.setattr(queue, "source_connection", lambda: source)
    monkeypatch.setattr(queue, "acquire_process_lock", lambda: 0)
    monkeypatch.setattr(queue, "SportMonksClient", FakeSportMonksClient)
    monkeypatch.setattr(queue, "candidate_target_fixture_ids", lambda *args: [])
    monkeypatch.setattr(
        queue,
        "ensure_source_schema_once",
        lambda *args: (_ for _ in ()).throw(AssertionError("schema preparation must be lazy")),
    )
    monkeypatch.setattr(
        sys,
        "argv",
        [
            "reconcile_stats_provider_queue",
            "--leagues",
            "8",
            "--report-json",
            str(report_path),
        ],
    )

    assert queue.main() == 0
    report = json.loads(report_path.read_text(encoding="utf-8"))
    assert report["fixtures_selected"] == 0
    assert "source_schema" not in report["stage_seconds"]


def test_short_window_is_due_only_and_bounded_at_the_worker(monkeypatch, tmp_path) -> None:
    source = sqlite3.connect(":memory:")
    report_path = tmp_path / "short.json"
    selected: list[tuple[object, ...]] = []
    monkeypatch.setenv("SUPABASE_DB_URL_SESSION", "postgres://unused")
    monkeypatch.setenv("JXD_DB_PATH", str(tmp_path / "source.sqlite"))
    monkeypatch.setattr(queue, "source_connection", lambda: source)
    monkeypatch.setattr(queue, "acquire_process_lock", lambda: 0)
    monkeypatch.setattr(queue, "SportMonksClient", FakeSportMonksClient)

    def candidates(*args, **kwargs):
        selected.append((args, kwargs))
        return []

    monkeypatch.setattr(queue, "candidate_target_fixture_ids", candidates)
    monkeypatch.setattr(queue, "ensure_source_schema_once", lambda *_: (_ for _ in ()).throw(AssertionError("no provider work")))
    monkeypatch.setattr(sys, "argv", [
        "reconcile_stats_provider_queue", "--leagues", "8", "--batch-size", "20",
        "--max-cohorts", "0", "--candidate-pool-multiplier", "10",
        "--max-batches", "0", "--short-window-due-only", "--report-json", str(report_path),
    ])
    assert queue.main() == 0
    report = json.loads(report_path.read_text())
    assert selected == [(("postgres://unused", [8], 2), {"season_ids": None, "short_window_due_only": True})]
    assert report["lane"] == "short_window_due_only"
    assert report["max_cohorts"] == 2
    assert report["candidate_pool_multiplier"] == 1
    assert report["fetch_concurrency"] <= 2
    assert report["bulk_size"] <= 2
    assert report["provider_http_calls"] == 0


def test_short_window_only_retries_a_due_confirmed_publish_lock(monkeypatch) -> None:
    queries: list[str] = []
    limits: list[int] = []

    class Cursor:
        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return False

        def execute(self, statement, params):
            queries.append(statement)
            limits.append(params[-1])

        def fetchall(self):
            return []

    class Connection:
        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return False

        def cursor(self):
            return Cursor()

    monkeypatch.setattr(postmatch.psycopg2, "connect", lambda *_args, **_kwargs: Connection())
    assert postmatch.candidate_target_fixture_ids(
        "postgres://unused", [8, 9, 82, 301, 384, 564], 20,
        short_window_due_only=True,
    ) == []
    assert len(queries) == 1
    assert limits == [2]
    sql = queries[0]
    assert "d.status = 'export_failed'" in sql
    assert "d.stable_fetch_count >= 2" in sql
    assert "d.provider_finished is true" in sql
    assert "d.accepted_snapshot_id is null" in sql
    assert "d.next_attempt_at <= now()" in sql
    assert "d.next_attempt_at <= d.last_attempted_at + interval '20 minutes'" in sql
    assert "now() - interval '15 minutes'" in sql
    assert "finish.finished_at is not null" in sql
    assert postmatch.EXPORT_LOCK_EARLY_RETRY_MARKER in sql


def test_jef_short_lease_uses_actual_canonical_admission_clock(tmp_path) -> None:
    """06:40 full work is rejected; a 120s due batch fits a 150s lease."""
    root = Path(__file__).resolve().parents[1]
    common = root / "scripts/vps/common.sh"
    marker = tmp_path / "ran"
    runtime = tmp_path / "runtime"
    lock = tmp_path / "writer.lock"
    script = f'''set -u
source "{common}"
date() {{
  if [[ "$1" == "-u" && "$2" == "+%s" ]]; then printf '%s\\n' "$FAKE_EPOCH"; else command date "$@"; fi
}}
flock() {{
  if [[ "${{BLOCK_WRITER:-0}}" == 1 && "$1" == "--nonblock" ]]; then return 1; fi
  return 0
}}
timeout() {{
  printf '%s\\n' "$3" >"$TEST_RUNTIME"
  bash -lc "$6"
}}
run_with_global_lock_and_timeout 'touch "$TEST_MARKER"'
'''
    base = datetime(2026, 12, 5, 6, 40, 28, tzinfo=timezone.utc)
    env = {
        "FAKE_EPOCH": str(int(base.timestamp())), "TEST_MARKER": str(marker),
        "TEST_RUNTIME": str(runtime), "ODDS_SYNC_LOCK_FILE": str(lock),
        "ODDS_SYNC_JOB_PRIORITY": "normal", "ODDS_SYNC_LIVE_TICK_SECONDS": "900",
        "ODDS_SYNC_LIVE_GRACE_SECONDS": "60", "ODDS_SYNC_LIVE_RESERVE_SECONDS": "180",
        "ODDS_SYNC_P3_MAX_DURATION_SECONDS": "600",
    }
    import os
    full = subprocess.run(["bash", "-c", script], env={**os.environ, **env,
        "ODDS_SYNC_MIN_NORMAL_LEASE_SECONDS": "270"}, capture_output=True, text=True)
    assert full.returncode == 2
    assert "available=212s minimum=270s" in full.stdout + full.stderr
    assert not marker.exists()

    short_env = {**os.environ, **env, "ODDS_SYNC_MIN_NORMAL_LEASE_SECONDS": "150",
                 "ODDS_SYNC_P3_MAX_DURATION_SECONDS": "120"}
    short = subprocess.run(["bash", "-c", script], env=short_env, capture_output=True, text=True)
    assert short.returncode == 0, short.stderr
    assert marker.exists()
    assert runtime.read_text().strip() == "120"

    marker.unlink()
    short_env["FAKE_EPOCH"] = str(int((base + timedelta(minutes=1)).timestamp()))
    last_safe = subprocess.run(["bash", "-c", script], env=short_env, capture_output=True, text=True)
    assert last_safe.returncode == 0, last_safe.stderr
    assert runtime.read_text().strip() == "120"
    assert 152 - (120 + 5) == 27  # timeout kill grace still ends before the 60s live grace

    marker.unlink()
    short_env["FAKE_EPOCH"] = str(int((base + timedelta(minutes=1, seconds=3)).timestamp()))
    too_late = subprocess.run(["bash", "-c", script], env=short_env, capture_output=True, text=True)
    assert too_late.returncode == 2
    assert "available=149s minimum=150s" in too_late.stdout + too_late.stderr
    assert not marker.exists()

    short_env["FAKE_EPOCH"] = str(int((base + timedelta(minutes=1, seconds=34)).timestamp()))
    reserved = subprocess.run(["bash", "-c", script], env=short_env, capture_output=True, text=True)
    assert reserved.returncode == 2
    assert "live settlement reservation active" in reserved.stdout + reserved.stderr
    assert not marker.exists()

    short_env["FAKE_EPOCH"] = str(int(base.timestamp()))
    short_env["BLOCK_WRITER"] = "1"
    blocked = subprocess.run(["bash", "-c", script], env=short_env, capture_output=True, text=True)
    assert blocked.returncode == 2
    assert "lock unavailable" in blocked.stdout + blocked.stderr
    assert not marker.exists()


def test_short_supervisor_keeps_the_full_lane_and_handoff() -> None:
    source = (Path(__file__).resolve().parents[1] / "scripts/vps/run_stats_reconciliation.sh").read_text()
    assert "STATS_RECONCILE_BATCH_SIZE:-20" in source
    assert "STATS_RECONCILE_MAX_COHORTS:-2" in source
    assert "STATS_RECONCILE_MIN_LEASE_SECONDS:-270" in source
    assert "STATS_RECONCILE_SHORT_MIN_LEASE_SECONDS=150" in source
    assert "STATS_RECONCILE_SHORT_MAX_HOLD_SECONDS=120" in source
    assert "--short-window-due-only" in source
    assert "--batch-size 2" in source
    assert "--max-cohorts 2" in source
    assert 'run_with_database_heavy_lock_timed "${STATS_RECONCILE_DB_HEAVY_LOCK_WAIT_SECONDS}"' in source
    assert 'run_with_global_lock_and_timeout "${reconciliation_command}"' in source
    assert "STATS_RECONCILE_SUCCESS_HANDOFF_SECONDS:-75" in source
    assert "short-window due queue empty; ordinary reconciliation remains scheduled" in source


def test_short_work_defers_when_shared_database_slot_is_busy(tmp_path) -> None:
    common = Path(__file__).resolve().parents[1] / "scripts/vps/common.sh"
    marker = tmp_path / "ran"
    script = f'''source "{common}"
flock() {{ return 1; }}
ODDSSEARCH_DB_HEAVY_LOCK_FILE="{tmp_path / 'heavy.lock'}" \\
  run_with_database_heavy_lock_timed 0 "{tmp_path / 'timing'}" touch "{marker}"
'''
    result = subprocess.run(["bash", "-c", script], capture_output=True, text=True)
    assert result.returncode == 75
    assert "database-heavy maintenance slot unavailable" in result.stdout + result.stderr
    assert not marker.exists()


def test_short_candidate_query_requires_recent_final_and_due_confirmation(monkeypatch) -> None:
    statements: list[tuple[str, list[object]]] = []

    class Cursor:
        def __enter__(self):
            return self

        def __exit__(self, *_):
            return False

        def execute(self, statement, params):
            statements.append((statement, params))

        def fetchall(self):
            return [(19719182,), (19719189,)]

    class Connection:
        def __enter__(self):
            return self

        def __exit__(self, *_):
            return False

        def cursor(self):
            return Cursor()

    monkeypatch.setattr(postmatch.psycopg2, "connect", lambda *_args, **_kwargs: Connection())
    ids = postmatch.candidate_target_fixture_ids(
        "postgres://target", [8], 20, short_window_due_only=True,
    )
    assert ids == [19719182, 19719189]
    assert len(statements) == 1
    sql, params = statements[0]
    assert params == [[8], 2]
    assert "f.starting_at >= now() - interval '8 hours'" in sql
    assert "d.fixture_id is null" in sql
    assert "d.status = 'provider_pending'" in sql
    assert sql.count("d.accepted_snapshot_id is null") == 4
    assert "d.status = 'running'" in sql
    assert "<= now() - interval '2 minutes'" in sql
    assert "'provider_pending_optional_metrics'" in sql
    assert "'provider_pending_identity'" in sql
    assert "d.stable_fetch_count = 1" in sql
    assert "d.next_attempt_at <= now()" in sql
    assert "<= now() - interval '15 minutes'" in sql
    assert "finish.finished_at <= now() - interval '45 minutes'" in sql
    assert "when d.fixture_id is null then 1" in sql
    assert "order by s.fetched_at desc limit 1" in sql
    assert "d.status in ('verified', 'provider_sparse')" not in sql
    assert "provider_pending_shrink" not in sql


def test_short_timeout_reenters_one_due_ledger_row_without_duplicate_rows() -> None:
    conn = sqlite3.connect(":memory:")
    ensure_ledger(conn)
    first = datetime(2026, 12, 5, 6, 40, 28, tzinfo=timezone.utc)
    after_timeout = datetime(2026, 12, 5, 6, 43, 30, tzinfo=timezone.utc)
    assert postmatch.ledger_attempt_start(conn, 19719189, first, 8, 28000) == 1
    conn.execute(
        "insert into fixture_detail_deliveries(fixture_id,status,first_seen_at,last_attempted_at,updated_at) "
        "values(19719182,'verified','2026-12-05T06:24:12Z','2026-12-05T06:40:28Z','2026-12-05T06:40:28Z')"
    )
    # A timed-out short batch leaves the target's due cursor in place. The
    # next admitted worker re-enters that fixture under the same process lock.
    assert postmatch.ledger_attempt_start(conn, 19719189, after_timeout, 8, 28000) == 2
    assert conn.execute("select count(*) from fixture_detail_deliveries where fixture_id=19719189").fetchone()[0] == 1
    assert conn.execute("select attempts from fixture_detail_deliveries where fixture_id=19719189").fetchone()[0] == 2
    assert conn.execute("select status from fixture_detail_deliveries where fixture_id=19719182").fetchone()[0] == "verified"
    assert recover_stale_running(conn, now=after_timeout) == 0


def test_target_candidate_quotas_reserve_historical_progress() -> None:
    assert target_candidate_quotas(50) == (40, 10)
    assert target_candidate_quotas(50, urgent_retry_count=30) == (20, 30)
    assert target_candidate_quotas(50, urgent_retry_count=100) == (10, 40)
    assert target_candidate_quotas(1) == (1, 0)
    assert target_candidate_quotas(0) == (0, 0)


def test_retry_lane_quotas_reserve_each_failure_category() -> None:
    assert target_retry_lane_quotas(10) == (3, 4, 3)
    assert target_retry_lane_quotas(10, urgent_pending_count=7) == (1, 8, 1)
    assert target_retry_lane_quotas(2) == (1, 1, 0)
    assert target_retry_lane_quotas(0) == (0, 0, 0)


def test_retry_categories_are_interleaved_before_cohort_cap() -> None:
    assert interleave_retry_lanes(
        [101, 102, 103],
        [201, 202, 203, 204],
        [301, 302, 303],
    ) == [101, 201, 301, 102, 202, 302, 103, 203, 303, 204]


def test_candidate_lanes_put_retries_before_a_later_cohort_cap() -> None:
    assert interleave_candidate_lanes(
        list(range(1, 9)),
        [101, 102],
    ) == [101, 1, 2, 3, 4, 102, 5, 6, 7, 8]


def test_recent_due_pending_cohorts_rotate_without_displacing_new_finals(
    monkeypatch,
) -> None:
    """The live 20-fixture/two-cohort cap must not bury due retries forever."""
    new_ids = list(range(5000, 5080))
    recovery_ids = [6000]
    pending_ids = [3871, 821, 4441, 19778790, 721, 19746531]
    revalidation_ids = list(range(7000, 7100))
    pending_recent = True
    urgent_pending = False
    queries: list[str] = []
    metadata = {fixture_id: (567, 28479, None, 0, 0) for fixture_id in new_ids}
    metadata.update({fixture_id: (9, 27903, None, 0, 0) for fixture_id in recovery_ids + revalidation_ids})
    metadata.update({fixture_id: (league, 28000, None, 0, 0) for fixture_id, league in zip(
        pending_ids, [387, 82, 444, 944, 72, 600], strict=True,
    )})

    class Cursor:
        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return False

        def execute(self, statement, params):
            queries.append(statement)
            limit = params[-1]
            if "row_number() over" in statement:
                ids = pending_ids if urgent_pending else []
                self.rows = [(fixture_id, 2, metadata[fixture_id][0], metadata[fixture_id][1])
                             for fixture_id in ids[:limit]]
                return
            if "d.fixture_id is null" in statement:
                ids = new_ids
            elif "d.status in ('failed', 'export_failed'" in statement:
                ids = recovery_ids
            elif "d.status = 'provider_pending'" in statement:
                ids = pending_ids if "when f.starting_at" in statement or urgent_pending else []
            else:
                ids = revalidation_ids
            self.rows = [(fixture_id, pending_recent) for fixture_id in ids[:limit]]

        def fetchall(self):
            return self.rows

    class Connection:
        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return False

        def cursor(self):
            return Cursor()

    monkeypatch.setattr(postmatch.psycopg2, "connect", lambda *args, **kwargs: Connection())
    start = datetime(2026, 12, 4, 20, 30, tzinfo=timezone.utc)
    seen_due: set[int] = set()
    for turn in range(12):
        # Alternate recovery and pending windows. Every pending window must
        # advance the oldest due fixture while a new final retains its slot.
        monkeypatch.setattr(postmatch, "utc_now", lambda turn=turn: start + timedelta(minutes=15 * turn))
        candidates = postmatch.candidate_target_fixture_ids("postgres://target", [9, 567, 600, 944], 100)
        batch = queue.cohort_limited_fixture_ids(candidates, metadata, 2)[:20]
        assert len(batch) <= 20
        assert len({metadata[fixture_id][:2] for fixture_id in batch}) <= 2
        assert new_ids[0] in batch
        if turn % 2 == 0:
            assert pending_ids[0] in batch
            seen_due.update(set(batch).intersection(pending_ids))
            pending_ids[:] = [fixture_id for fixture_id in pending_ids if fixture_id not in batch]
        else:
            assert recovery_ids[0] in batch

    assert 19778790 in seen_due
    assert 19746531 in seen_due
    assert len(queries) == 12 * 7  # Six existing lanes plus one bounded live-cohort read.

    pending_ids[:] = [3871]
    pending_recent = False
    monkeypatch.setattr(postmatch, "utc_now", lambda: start)
    candidates = postmatch.candidate_target_fixture_ids("postgres://target", [9, 567, 387], 100)
    batch = queue.cohort_limited_fixture_ids(candidates, metadata, 2)[:20]
    assert recovery_ids[0] in batch
    assert pending_ids[0] not in batch

    pending_recent = True
    urgent_pending = True
    monkeypatch.setattr(postmatch, "utc_now", lambda: start + timedelta(minutes=15))
    candidates = postmatch.candidate_target_fixture_ids("postgres://target", [9, 567, 387], 100)
    batch = queue.cohort_limited_fixture_ids(candidates, metadata, 2)[:20]
    assert pending_ids[0] in batch  # A breached SLA cannot wait for the next rotation.
    assert new_ids[0] in batch


def test_six_recent_finished_cohorts_get_a_bounded_confirmation_turn(monkeypatch) -> None:
    """Two-cohort batches must reach six due live cohorts in three safe windows."""
    live_ids = [8101, 9101, 8201, 30101, 38401, 56401]
    original_live_ids = live_ids.copy()
    new_ids = [70001 + index for index in range(60)]
    recovery_ids = [80001]
    metadata = {fixture_id: (league, 28000, None, 0, 0) for fixture_id, league in zip(
        live_ids, [8, 9, 82, 301, 384, 564], strict=True,
    )}
    metadata.update({fixture_id: (567, 28001, None, 0, 0) for fixture_id in new_ids})
    metadata[recovery_ids[0]] = (387, 28002, None, 0, 0)

    class Cursor:
        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return False

        def execute(self, statement, params):
            if "row_number() over" in statement:
                ids = live_ids
            elif "d.fixture_id is null" in statement:
                ids = new_ids
            elif "d.status in ('failed', 'export_failed'" in statement:
                ids = recovery_ids
            elif "d.status = 'provider_pending'" in statement:
                ids = live_ids
            else:
                ids = []
            self.rows = (
                [(fixture_id, 1, metadata[fixture_id][0], metadata[fixture_id][1])
                 for fixture_id in ids[:params[-1]]]
                if "row_number() over" in statement else
                [(fixture_id, True) for fixture_id in ids[:params[-1]]]
            )

        def fetchall(self):
            return self.rows

    class Connection:
        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return False

        def cursor(self):
            return Cursor()

    monkeypatch.setattr(postmatch.psycopg2, "connect", lambda *args, **kwargs: Connection())
    start = datetime.fromtimestamp(900 * 1000, tz=timezone.utc)
    served: set[int] = set()
    for turn in range(3):
        monkeypatch.setattr(postmatch, "utc_now", lambda turn=turn: start + timedelta(minutes=15 * turn))
        candidates = postmatch.candidate_target_fixture_ids("postgres://target", [8, 9, 82, 301, 384, 564, 567], 100)
        batch = queue.cohort_limited_fixture_ids(candidates, metadata, 2)[:20]
        assert len(batch) <= 20
        assert len({metadata[fixture_id][:2] for fixture_id in batch}) <= 2
        served.update(set(batch) & set(live_ids))
        live_ids[:] = [fixture_id for fixture_id in live_ids if fixture_id not in served]
    assert len(served) == 6
    live_ids[:] = original_live_ids
    monkeypatch.setattr(postmatch, "utc_now", lambda: start + timedelta(minutes=60))
    background = postmatch.candidate_target_fixture_ids("postgres://target", [8, 9, 82, 301, 384, 564, 567], 100)
    batch = queue.cohort_limited_fixture_ids(background, metadata, 2)[:20]
    assert new_ids[0] in batch  # Every fifth window preserves background progress.


def test_recent_launch_final_gets_one_probe_per_trusted_core_revision(monkeypatch) -> None:
    """An observed finish can jump a long backoff once, then resume it."""
    assert postmatch.backoff_time(
        4, datetime(2026, 12, 11, 21, 7, 13, tzinfo=timezone.utc),
    ) == "2026-12-12T00:07:13Z"
    assert postmatch.backoff_time(
        3, datetime(2026, 12, 11, 21, 53, 41, tzinfo=timezone.utc),
    ) == "2026-12-11T22:53:41Z"
    monkeypatch.setattr(postmatch, "utc_now", lambda: datetime.fromtimestamp(900 * 1000, tz=timezone.utc))
    queries: list[str] = []

    class Cursor:
        rows: list[tuple[int, int]] = []

        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return False

        def execute(self, statement, params):
            queries.append(statement)
            self.rows = ([(19735084, 1, 82, 28321), (19732589, 1, 564, 27965)]
                         if "row_number() over" in statement else [])[:params[-1]]

        def fetchall(self):
            return self.rows

    class Connection:
        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return False

        def cursor(self):
            return Cursor()

    monkeypatch.setattr(postmatch.psycopg2, "connect", lambda *_args, **_kwargs: Connection())
    candidates = postmatch.candidate_target_fixture_ids(
        "postgres://target", [82, 564], 20,
    )
    metadata = {
        19735084: (82, 28321, None, 0, 0),
        19732589: (564, 27965, None, 0, 0),
    }
    batch = queue.cohort_limited_fixture_ids(candidates, metadata, 2)
    assert batch == [19735084, 19732589]
    assert len(batch) <= 20
    assert len({metadata[fixture_id][:2] for fixture_id in batch}) <= 2
    live_sql = next(query for query in queries if "row_number() over" in query)
    assert "f.league_id in (8,9,82,301,384,564)" in live_sql
    assert "f.starting_at >= now() - interval '4 hours'" in live_sql
    assert "d.provider_finished is not true" in live_sql
    assert "d.accepted_snapshot_id is null" in live_sql
    assert "d.last_attempted_at <= now() - interval '30 minutes'" in live_sql
    assert "f.detail_finish_evidence_at > d.last_attempted_at" in live_sql
    assert "upper(coalesce(nullif(btrim(f.status), ''), 'FT'))" in live_sql
    assert "upper(coalesce(nullif(btrim(f.status_code), ''), 'FT'))" in live_sql
    assert "d.next_attempt_at > now()" in live_sql
    assert "then d.last_attempted_at + interval '30 minutes'" in live_sql
    assert "coalesce(finish.finished_at, f.detail_finish_evidence_at)" in live_sql
    assert "coalesce(live.finished_at, live.detail_finish_evidence_at, live.due_at)" in live_sql


def test_verified_finish_deadline_survives_background_reservation(monkeypatch) -> None:
    """Two due league-82 finishes must retain a bounded slot on the fifth tick."""
    class Cursor:
        rows: list[tuple[int, ...]] = []

        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return False

        def execute(self, statement, params):
            if "row_number() over" in statement:
                self.rows = [(19735097, 0, 82, 28321), (19735095, 0, 82, 28321)]
            elif "d.fixture_id is null" in statement:
                self.rows = [(70001,)]
            else:
                self.rows = []

        def fetchall(self):
            return self.rows

    class Connection:
        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return False

        def cursor(self):
            return Cursor()

    monkeypatch.setattr(postmatch.psycopg2, "connect", lambda *_args, **_kwargs: Connection())
    monkeypatch.setattr(postmatch, "utc_now", lambda: datetime.fromtimestamp(900 * 1004, tz=timezone.utc))
    candidates = postmatch.candidate_target_fixture_ids("postgres://target", [82, 567], 20)
    metadata = {
        19735097: (82, 28321, None, 0, 0),
        19735095: (82, 28321, None, 0, 0),
        70001: (567, 28000, None, 0, 0),
    }
    bounded = queue.cohort_limited_fixture_ids(candidates, metadata, 2)[:20]
    assert bounded[:2] == [19735097, 19735095]
    assert 70001 in bounded


def test_first_null_launch_deadlines_preempt_nonlaunch_and_duplicate_cohort(monkeypatch) -> None:
    """The PSG/Lecce first-read case gets two launch cohorts in one bounded batch."""
    queries: list[str] = []
    metadata = {
        19715514: (301, 28083, None, 0, 0),
        19715515: (301, 28083, None, 0, 0),
        19713471: (384, 28083, None, 0, 0),
        72001: (72, 28083, None, 0, 0),
        46201: (462, 28083, None, 0, 0),
    }

    class Cursor:
        rows: list[tuple[int, ...]] = []

        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return False

        def execute(self, statement, params):
            queries.append(statement)
            if "row_number() over" in statement:
                # SQL's deadline-first order. The duplicate league-301 row
                # is still eligible for the later batch, not this prefix.
                self.rows = [
                    (19715514, 0, 301, 28083),
                    (19715515, 0, 301, 28083),
                    (19713471, 0, 384, 28083),
                    (72001, 2, 72, 28083),
                    (46201, 2, 462, 28083),
                ][:params[-1]]
            elif "d.fixture_id is null" in statement:
                self.rows = [(72001,), (46201,)]
            else:
                self.rows = []

        def fetchall(self):
            return self.rows

    class Connection:
        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return False

        def cursor(self):
            return Cursor()

    monkeypatch.setattr(postmatch.psycopg2, "connect", lambda *_args, **_kwargs: Connection())
    monkeypatch.setattr(postmatch, "utc_now", lambda: datetime.fromtimestamp(900 * 1000, tz=timezone.utc))
    candidates = postmatch.candidate_target_fixture_ids(
        "postgres://target", [72, 301, 384, 462], 20,
    )
    batch = queue.cohort_limited_fixture_ids(candidates, metadata, 2)[:20]
    assert batch[:2] == [19715514, 19713471]
    assert len({metadata[fixture_id][:2] for fixture_id in batch}) <= 2
    assert len(batch) <= 20
    live_sql = next(query for query in queries if "row_number() over" in query)
    assert "when f.league_id in (8,9,82,301,384,564)" in live_sql
    assert "d.status = 'export_failed'" in live_sql
    assert "left(d.last_error, length('export_lock_early_retry_used;'))" in live_sql
    assert "d.stable_fetch_count >= 2" in live_sql
    assert "d.next_attempt_at <= now()" in live_sql
    assert "finish.finished_at is not null" in live_sql
    assert "then 0" in live_sql and "then 1" in live_sql
    assert "else 3" in live_sql


def test_target_selection_requeues_legacy_accepted_rows_for_v2_evidence(
    monkeypatch,
) -> None:
    queries: list[str] = []

    class Cursor:
        def __enter__(self):
            return self

        def __exit__(self, *args):
            return False

        def execute(self, statement, params):
            del params
            queries.append(statement)

        def fetchall(self):
            return []

    class Connection:
        def __enter__(self):
            return self

        def __exit__(self, *args):
            return False

        def cursor(self):
            return Cursor()

    monkeypatch.setattr(postmatch.psycopg2, "connect", lambda *args, **kwargs: Connection())

    assert postmatch.candidate_target_fixture_ids("postgres://target", [8], 10) == []
    retry_queries = [query for query in queries if "next_attempt_at" in query]
    assert retry_queries
    assert any("coalesce(d.delivery_contract_version, 1) < 2" in query for query in queries)
    assert any("d.player_stat_parity is distinct from true" in query for query in queries)
    assert any("d.lineup_parity is distinct from true" in query for query in queries)
    assert any("d.status in ('failed', 'export_failed'" in query for query in queries)
    assert any("d.status = 'running'" in query for query in queries)
    assert any("now() - interval '30 minutes'" in query for query in queries)
    assert any("d.status = 'excluded'" in query for query in queries)
    assert any("d.next_attempt_at <= now()" in query for query in queries)
    assert any("d.status = 'provider_pending'" in query for query in queries)
    pending_query = next(query for query in queries if "d.status = 'provider_pending'" in query and "when f.starting_at" in query)
    assert "d.stable_fetch_count = 1" in pending_query
    assert "now() - interval '15 minutes'" in pending_query
    assert "d.first_seen_at <= now() - interval '24 hours'" in pending_query
    assert "f.starting_at >= date_trunc('day', now()) - interval '30 days'" in pending_query
    assert pending_query.index("coalesce(d.next_attempt_at") < pending_query.index("f.season_id desc")


def test_ledger_upgrade_does_not_promote_pre_contract_rows_to_v2() -> None:
    conn = sqlite3.connect(":memory:")
    conn.execute(
        "create table fixture_detail_deliveries ("
        "fixture_id integer primary key, status text not null, "
        "first_seen_at text not null, updated_at text not null)"
    )
    conn.execute(
        "insert into fixture_detail_deliveries values (1, 'verified', '2026-08-24T10:00:00Z', '2026-08-24T10:00:00Z')"
    )

    ensure_ledger(conn)

    row = conn.execute(
        "select delivery_contract_version,reason_code from fixture_detail_deliveries where fixture_id=1"
    ).fetchone()
    assert row == (1, "legacy_unclassified")


def test_cohort_limit_preserves_clustered_prefix() -> None:
    metadata = {
        1: (8, 25583, None, 0, 0),
        2: (8, 25583, None, 0, 0),
        3: (387, 26164, None, 0, 0),
        4: (648, 23265, None, 0, 0),
    }

    assert queue.cohort_limited_fixture_ids([1, 2, 3, 4], metadata, 2) == [1, 2, 3]
    assert queue.cohort_limited_fixture_ids([1, 4, 2, 3], metadata, 2) == [1, 4, 2]
    assert queue.cohort_limited_fixture_ids([1, 2, 3, 4], metadata, 0) == [1, 2, 3, 4]


def test_stale_running_rows_are_requeued_with_a_reason() -> None:
    conn = sqlite3.connect(":memory:")
    ensure_ledger(conn)
    now = datetime(2026, 8, 24, 18, 0, tzinfo=timezone.utc)
    conn.execute(
        "insert into fixture_detail_deliveries(fixture_id,status,first_seen_at,last_attempted_at,updated_at) "
        "values (1,'running',?,?,?)",
        ("2026-08-24T17:00:00Z", "2026-08-24T17:00:00Z", "2026-08-24T17:00:00Z"),
    )
    conn.execute(
        "insert into fixture_detail_deliveries(fixture_id,status,first_seen_at,last_attempted_at,updated_at) "
        "values (2,'running',?,?,?)",
        ("2026-08-24T17:58:00Z", "2026-08-24T17:58:00Z", "2026-08-24T17:58:00Z"),
    )
    conn.commit()

    assert recover_stale_running(conn, now=now) == 1
    stale = conn.execute(
        "select status,next_attempt_at,last_error,reason_code from fixture_detail_deliveries where fixture_id=1"
    ).fetchone()
    fresh = conn.execute(
        "select status from fixture_detail_deliveries where fixture_id=2"
    ).fetchone()
    assert stale[0] == "provider_pending"
    assert stale[1] == "2026-08-24T18:00:00Z"
    assert "requeued" in stale[2]
    assert stale[3] == "provider_pending_structure"
    assert fresh[0] == "running"


def test_missing_source_ledger_preserves_target_retry_age_and_attempts() -> None:
    conn = sqlite3.connect(":memory:")
    ensure_ledger(conn)
    target_meta = (
        567,
        28479,
        "2026-09-05 16:30:00+00:00",
        12,
        40,
        4,
        "2026-09-05 16:52:05+00:00",
        "2026-09-06 19:44:56+00:00",
    )

    assert hydrate_missing_source_delivery_history(
        conn,
        19745097,
        target_meta,
        now=datetime(2026, 9, 9, 4, 0, tzinfo=timezone.utc),
    )
    row = conn.execute(
        "select league_id,season_id,status,attempts,first_seen_at,last_attempted_at,reason_code "
        "from fixture_detail_deliveries where fixture_id=19745097"
    ).fetchone()
    assert row == (
        567,
        28479,
        "provider_pending",
        4,
        "2026-09-05 16:52:05+00:00",
        "2026-09-06 19:44:56+00:00",
        "legacy_unclassified",
    )
    assert not hydrate_missing_source_delivery_history(conn, 19745097, target_meta)


def test_legacy_provider_pending_rows_are_repaired_and_due() -> None:
    conn = sqlite3.connect(":memory:")
    ensure_ledger(conn)
    now = datetime(2026, 8, 24, 18, 0, tzinfo=timezone.utc)
    conn.execute(
        "insert into fixture_detail_deliveries(fixture_id,status,first_seen_at,updated_at) "
        "values (1,'provider_pending',?,?)",
        ("2026-08-24T17:00:00Z", "2026-08-24T17:00:00Z"),
    )
    conn.execute(
        "insert into fixture_detail_deliveries(fixture_id,status,first_seen_at,last_error,updated_at) "
        "values (2,'failed',?,?,?)",
        (
            "2026-08-24T17:00:00Z",
            "Controlled reconciliation worker handoff; fixture requeued",
            "2026-08-24T17:00:00Z",
        ),
    )
    conn.commit()

    repaired = repair_legacy_ledger(conn, now=now)

    assert repaired == {"legacy_pending": [1], "handoff_failed": [2]}
    rows = conn.execute(
        "select fixture_id,status,next_attempt_at,last_error,reason_code,delivery_contract_version "
        "from fixture_detail_deliveries order by fixture_id"
    ).fetchall()
    assert rows == [
        (1, "provider_pending", "2026-08-24T18:00:00Z", LEGACY_PENDING_REASON, "legacy_unclassified", 2),
        (2, "provider_pending", "2026-08-24T18:00:00Z", HANDOFF_REQUEUE_REASON, "legacy_unclassified", 2),
    ]


def test_bulk_fetch_preserves_each_fixture_and_reports_one_http_call(monkeypatch) -> None:
    FakeSportMonksClient.calls = []
    FakeSportMonksClient.responses = {}
    monkeypatch.setattr(queue, "SportMonksClient", FakeSportMonksClient)

    fetched, errors, calls = queue.fetch_provider_fixture_batch([101, 202])

    assert sorted(fetched) == [101, 202]
    assert errors == {}
    assert calls == 1
    assert FakeSportMonksClient.calls == ["fixtures/multi/101,202"]
    assert "periods" in queue.DETAIL_INCLUDE.split(";")
    assert fetched[101]["periods"][0]["ended"] == 1730000000


def test_bulk_fetch_keeps_provider_omissions_per_fixture(monkeypatch) -> None:
    FakeSportMonksClient.calls = []
    FakeSportMonksClient.responses = {"fixtures/multi/101,202": [101]}
    monkeypatch.setattr(queue, "SportMonksClient", FakeSportMonksClient)

    fetched, errors, calls = queue.fetch_provider_fixture_batch([101, 202])

    assert sorted(fetched) == [101]
    assert list(errors) == [202]
    assert "omitted requested fixture" in str(errors[202])
    assert calls == 1


def test_bulk_fetch_splits_batches_and_counts_http_requests(monkeypatch) -> None:
    FakeSportMonksClient.calls = []
    FakeSportMonksClient.responses = {}
    monkeypatch.setattr(queue, "SportMonksClient", FakeSportMonksClient)

    fetched, errors, calls = queue.fetch_provider_fixtures([1, 2, 3, 4, 5], 2, 2)

    assert sorted(fetched) == [1, 2, 3, 4, 5]
    assert errors == {}
    assert calls == 3
    assert sorted(FakeSportMonksClient.calls) == [
        "fixtures/multi/1,2",
        "fixtures/multi/3,4",
        "fixtures/multi/5",
    ]


def test_bulk_omission_falls_back_to_single_fixture(monkeypatch) -> None:
    FakeSportMonksClient.calls = []
    FakeSportMonksClient.responses = {"fixtures/multi/101,202": [101]}
    monkeypatch.setattr(queue, "SportMonksClient", FakeSportMonksClient)

    fetched, errors, calls = queue.fetch_provider_fixtures([101, 202], 2, 50)

    assert sorted(fetched) == [101, 202]
    assert errors == {}
    assert calls == 2
    assert sorted(FakeSportMonksClient.calls) == ["fixtures/202", "fixtures/multi/101,202"]


def test_confirmed_absent_fallback_enters_provider_review_after_three_attempts(monkeypatch) -> None:
    calls: list[str] = []

    class MissingFixtureClient:
        def request(self, method: str, endpoint: str, params: dict[str, object]) -> dict[str, object]:
            assert method == "GET"
            calls.append(endpoint)
            if endpoint.startswith("fixtures/multi/"):
                return {"data": [{"id": 101}]}
            return {"data": None}

    monkeypatch.setattr(queue, "SportMonksClient", MissingFixtureClient)
    fetched, errors, http_calls = queue.fetch_provider_fixtures([101, 202], 2, 50)

    assert sorted(fetched) == [101]
    assert http_calls == 2
    assert calls == ["fixtures/multi/101,202", "fixtures/202"]
    missing = errors[202]
    assert isinstance(missing, queue.ProviderFixtureAbsentError)
    assert queue.classify_provider_fetch_error(missing, 2) is missing
    assert isinstance(
        queue.classify_provider_fetch_error(missing, 3),
        queue.ProviderFixtureUnavailableError,
    )
    transient = RuntimeError("provider request timed out")
    assert queue.classify_provider_fetch_error(transient, 77) is transient


def test_recent_revalidation_starts_with_confirmation_headroom() -> None:
    from datetime import timedelta
    now = datetime(2026, 9, 10, 2, 0, tzinfo=timezone.utc)
    scheduled = postmatch.parse_iso(postmatch.revalidation_time(now - timedelta(days=12), now))
    assert scheduled == now + timedelta(hours=12)
    assert scheduled + timedelta(minutes=15) < now + timedelta(hours=24)
    assert postmatch.parse_iso(postmatch.revalidation_time(now - timedelta(hours=24), now)) == now + timedelta(hours=6)
    assert postmatch.parse_iso(postmatch.revalidation_time(now - timedelta(days=60), now)) == now + timedelta(days=7)


def test_due_rechecks_receive_capacity_without_starving_other_work() -> None:
    new, retry = target_candidate_quotas(50, urgent_retry_count=100)
    assert new >= 10
    recovery, pending, revalidation = target_retry_lane_quotas(
        retry, urgent_pending_count=2, urgent_revalidation_count=98,
    )
    assert recovery >= 1 and pending >= 1
    assert pending > retry * 0.8
    assert recovery + pending + revalidation == retry
    assert target_retry_lane_quotas(retry, 0, 98)[2] > retry * 0.8
    for size in range(3, 51):
        for pending_count, revalidation_count in [(0, 100), (100, 1), (50, 50)]:
            quotas = target_retry_lane_quotas(size, pending_count, revalidation_count)
            assert sum(quotas) == size
            assert min(quotas) >= 1


def test_due_confirmations_survive_large_revalidation_backlog_and_cohort_cap() -> None:
    recovery, pending, revalidation = target_retry_lane_quotas(200, 55, 250)
    due_ids = list(range(1, 56))
    recheck_ids = list(range(101, 351))
    selected = interleave_retry_lanes([], due_ids[:pending], recheck_ids[:revalidation])
    selected += recheck_ids[revalidation:]
    metadata = {i: (8 + (i % 4), 2026, None, 0, 0) for i in due_ids}
    metadata.update({i: (82, 2026, None, 0, 0) for i in recheck_ids})
    batch = queue.cohort_limited_fixture_ids(selected, metadata, 5)[:50]
    assert sum(i in due_ids for i in batch) == 49
    assert len(set(batch)) == 50
