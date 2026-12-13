import json
import sys
from datetime import datetime, timedelta, timezone
import pytest

from scripts import reconcile_p3_fixture_scope as scope


@pytest.fixture(autouse=True)
def _stub_new_identity_reads(monkeypatch):
    monkeypatch.setattr(scope, "canonical_placeholder_rows", lambda *_args: {})
    monkeypatch.setattr(scope, "local_identity_rows", lambda *_args: {})


class _Connection:
    def __enter__(self):
        return self

    def __exit__(self, *_args):
        return False

    def set_session(self, **_kwargs):
        pass


class _Session:
    def close(self):
        pass


class _Engine:
    def dispose(self):
        pass


def _run(monkeypatch, tmp_path, reconciled):
    existing = set()

    class _Service:
        def __init__(self, *_args):
            pass

        def ensure_schema(self):
            pass

        def reconcile_fixtures(self, fixture_ids, includes):
            assert fixture_ids == [19912651]
            assert includes == ["participants", "scores", "state"]
            if reconciled:
                existing.update(fixture_ids)
            return len(fixture_ids) if reconciled else 0

    monkeypatch.setattr(scope.psycopg2, "connect", lambda *_a, **_kw: _Connection())
    monkeypatch.setattr(scope, "get_db_url", lambda: "postgres://unused")
    monkeypatch.setattr(scope, "canonical_ids", lambda *_a: ([19912651], [19912651],
                                                       {19912651: datetime.now(timezone.utc) + timedelta(days=3)}))
    monkeypatch.setattr(scope, "canonical_placeholder_evidence", lambda *_a: {})
    monkeypatch.setattr(scope, "local_ids", lambda *_a: set(existing))
    monkeypatch.setattr(scope, "local_kickoffs", lambda *_a: {})
    monkeypatch.setattr(scope, "local_placeholder_evidence", lambda *_a: {})
    monkeypatch.setattr(scope, "create_engine", lambda *_a, **_kw: _Engine())
    monkeypatch.setattr(scope, "get_session", lambda *_a: _Session())
    monkeypatch.setattr(scope, "SportMonksClient", lambda: object())
    monkeypatch.setattr(scope, "SyncService", _Service)
    report_path = tmp_path / "scope.json"
    monkeypatch.setattr(
        sys, "argv", ["scope", "--leagues", "779", "--days-forward", "14", "--report-out", str(report_path)]
    )
    return scope.main(), json.loads(report_path.read_text())


def test_reconciles_missing_fixture_through_provider(monkeypatch, tmp_path):
    status, report = _run(monkeypatch, tmp_path, reconciled=True)
    assert status == 0
    assert report["missing_fixture_ids"] == [19912651]
    assert report["provider_reconciled_count"] == 1
    assert report["unresolved_fixture_ids"] == []


def test_refuses_unresolved_fixture(monkeypatch, tmp_path):
    status, report = _run(monkeypatch, tmp_path, reconciled=False)
    assert status == 1
    assert report["unresolved_fixture_ids"] == [19912651]
    assert report["ok"] is False


def test_refreshes_present_old_placeholder_and_verifies_new_observation(monkeypatch, tmp_path):
    now = datetime.now(timezone.utc)
    local = {19914176: (True, None)}

    class Service:
        def __init__(self, *_args):
            pass
        def ensure_schema(self):
            pass
        def reconcile_fixtures(self, fixture_ids, includes):
            assert fixture_ids == [19914176]
            assert includes == ["participants", "scores", "state"]
            local[19914176] = (True, datetime.now(timezone.utc))
            return 1

    monkeypatch.setattr(scope.psycopg2, "connect", lambda *_a, **_kw: _Connection())
    monkeypatch.setattr(scope, "get_db_url", lambda: "postgres://unused")
    monkeypatch.setattr(scope, "canonical_ids", lambda *_a: ([19914176], [19914176],
                                                       {19914176: datetime.now(timezone.utc) + timedelta(days=3)}))
    monkeypatch.setattr(scope, "canonical_placeholder_evidence", lambda *_a: {19914176: (True, now)})
    monkeypatch.setattr(scope, "local_ids", lambda *_a: {19914176})
    monkeypatch.setattr(scope, "local_kickoffs", lambda *_a: {})
    monkeypatch.setattr(scope, "local_placeholder_evidence", lambda *_a: dict(local))
    monkeypatch.setattr(scope, "create_engine", lambda *_a, **_kw: _Engine())
    monkeypatch.setattr(scope, "get_session", lambda *_a: _Session())
    monkeypatch.setattr(scope, "SportMonksClient", lambda: object())
    monkeypatch.setattr(scope, "SyncService", Service)
    report_path = tmp_path / "scope.json"
    monkeypatch.setattr(sys, "argv", ["scope", "--leagues", "779", "--days-forward", "14",
                                   "--report-out", str(report_path)])
    assert scope.main() == 0
    report = json.loads(report_path.read_text())
    assert report["placeholder_evidence_refresh_ids"] == [19914176]
    assert report["unresolved_placeholder_evidence_ids"] == []
    assert report["provider_reconciled_count"] == 1


def test_unanswered_provider_refresh_fails_even_if_old_flags_were_fresh(monkeypatch, tmp_path):
    now = datetime.now(timezone.utc)
    local = {19914176: (True, now - timedelta(hours=1))}

    class Service:
        def __init__(self, *_args):
            pass
        def ensure_schema(self):
            pass
        def reconcile_fixtures(self, fixture_ids, includes):
            return 0

    monkeypatch.setattr(scope.psycopg2, "connect", lambda *_a, **_kw: _Connection())
    monkeypatch.setattr(scope, "get_db_url", lambda: "postgres://unused")
    monkeypatch.setattr(scope, "canonical_ids", lambda *_a: ([19914176], [19914176],
                                                       {19914176: datetime.now(timezone.utc) + timedelta(days=3)}))
    monkeypatch.setattr(scope, "canonical_placeholder_evidence", lambda *_a: {19914176: (False, None)})
    monkeypatch.setattr(scope, "local_ids", lambda *_a: {19914176})
    monkeypatch.setattr(scope, "local_kickoffs", lambda *_a: {})
    monkeypatch.setattr(scope, "local_placeholder_evidence", lambda *_a: dict(local))
    monkeypatch.setattr(scope, "create_engine", lambda *_a, **_kw: _Engine())
    monkeypatch.setattr(scope, "get_session", lambda *_a: _Session())
    monkeypatch.setattr(scope, "SportMonksClient", lambda: object())
    monkeypatch.setattr(scope, "SyncService", Service)
    report_path = tmp_path / "scope.json"
    monkeypatch.setattr(sys, "argv", ["scope", "--leagues", "779", "--days-forward", "14",
                                   "--report-out", str(report_path)])
    assert scope.main() == 1
    assert json.loads(report_path.read_text())["provider_refresh_incomplete"] is True


def test_refreshes_present_kickoff_from_provider_and_checks_source_parity(monkeypatch, tmp_path):
    fixture_id = 19744935
    source_kickoff = datetime.now(timezone.utc) + timedelta(days=3)
    local = {fixture_id: datetime.now(timezone.utc) + timedelta(hours=20)}

    class Service:
        def __init__(self, *_args):
            pass
        def ensure_schema(self):
            pass
        def reconcile_fixtures(self, fixture_ids, includes):
            assert fixture_ids == [fixture_id]
            assert includes == ["participants", "scores", "state"]
            local[fixture_id] = source_kickoff  # Fresh by-ID provider result, never source copy.
            return 1

    monkeypatch.setattr(scope.psycopg2, "connect", lambda *_a, **_kw: _Connection())
    monkeypatch.setattr(scope, "get_db_url", lambda: "postgres://unused")
    monkeypatch.setattr(scope, "canonical_ids", lambda *_a: ([fixture_id], [fixture_id],
                                                       {fixture_id: source_kickoff}))
    monkeypatch.setattr(scope, "canonical_placeholder_evidence", lambda *_a: {})
    monkeypatch.setattr(scope, "local_ids", lambda *_a: {fixture_id})
    monkeypatch.setattr(scope, "local_kickoffs", lambda *_a: dict(local))
    monkeypatch.setattr(scope, "local_placeholder_evidence", lambda *_a: {})
    monkeypatch.setattr(scope, "create_engine", lambda *_a, **_kw: _Engine())
    monkeypatch.setattr(scope, "get_session", lambda *_a: _Session())
    monkeypatch.setattr(scope, "SportMonksClient", lambda: object())
    monkeypatch.setattr(scope, "SyncService", Service)
    report_path = tmp_path / "scope.json"
    monkeypatch.setattr(sys, "argv", ["scope", "--leagues", "567", "--days-forward", "14",
                                   "--report-out", str(report_path)])
    assert scope.main() == 0
    report = json.loads(report_path.read_text())
    assert report["kickoff_drift_refresh_ids"] == [fixture_id]
    assert report["unresolved_kickoff_drift_ids"] == []
    assert report["provider_reconciled_count"] == 1


def test_provider_kickoff_conflicting_with_canonical_source_stays_blocked(monkeypatch, tmp_path):
    fixture_id = 19744935
    source_kickoff = datetime.now(timezone.utc) + timedelta(days=3)
    provider_kickoff = source_kickoff + timedelta(days=1)
    local = {fixture_id: datetime.now(timezone.utc) + timedelta(hours=20)}

    class Service:
        def __init__(self, *_args):
            pass
        def ensure_schema(self):
            pass
        def reconcile_fixtures(self, fixture_ids, includes):
            local[fixture_id] = provider_kickoff
            return 1

    monkeypatch.setattr(scope.psycopg2, "connect", lambda *_a, **_kw: _Connection())
    monkeypatch.setattr(scope, "get_db_url", lambda: "postgres://unused")
    monkeypatch.setattr(scope, "canonical_ids", lambda *_a: ([fixture_id], [fixture_id],
                                                       {fixture_id: source_kickoff}))
    monkeypatch.setattr(scope, "canonical_placeholder_evidence", lambda *_a: {})
    monkeypatch.setattr(scope, "local_ids", lambda *_a: {fixture_id})
    monkeypatch.setattr(scope, "local_kickoffs", lambda *_a: dict(local))
    monkeypatch.setattr(scope, "local_placeholder_evidence", lambda *_a: {})
    monkeypatch.setattr(scope, "create_engine", lambda *_a, **_kw: _Engine())
    monkeypatch.setattr(scope, "get_session", lambda *_a: _Session())
    monkeypatch.setattr(scope, "SportMonksClient", lambda: object())
    monkeypatch.setattr(scope, "SyncService", Service)
    report_path = tmp_path / "scope.json"
    monkeypatch.setattr(sys, "argv", ["scope", "--leagues", "567", "--days-forward", "14",
                                   "--report-out", str(report_path)])
    assert scope.main() == 1
    report = json.loads(report_path.read_text())
    assert report["unresolved_kickoff_drift_ids"] == [fixture_id]
    assert report["ok"] is False


def test_reconcile_cap_blocks_provider_calls_for_mass_drift(monkeypatch, tmp_path):
    ids = list(range(1000, 1026))
    source_time = datetime.now(timezone.utc) + timedelta(days=3)
    local_time = datetime.now(timezone.utc) + timedelta(hours=20)
    monkeypatch.setattr(scope.psycopg2, "connect", lambda *_a, **_kw: _Connection())
    monkeypatch.setattr(scope, "get_db_url", lambda: "postgres://unused")
    monkeypatch.setattr(scope, "canonical_ids", lambda *_a: (ids, ids,
                                                       {id: source_time for id in ids}))
    monkeypatch.setattr(scope, "canonical_placeholder_evidence", lambda *_a: {})
    monkeypatch.setattr(scope, "local_ids", lambda *_a: set(ids))
    monkeypatch.setattr(scope, "local_kickoffs", lambda *_a: {id: local_time for id in ids})
    monkeypatch.setattr(scope, "local_placeholder_evidence", lambda *_a: {})
    monkeypatch.setattr(scope, "SportMonksClient", lambda: (_ for _ in ()).throw(AssertionError("provider called")))
    report_path = tmp_path / "scope.json"
    monkeypatch.setattr(sys, "argv", ["scope", "--leagues", "567", "--days-forward", "14",
                                   "--report-out", str(report_path)])
    assert scope.main() == 1
    report = json.loads(report_path.read_text())
    assert report["reconcile_request_limit_exceeded"] is True
    assert report["provider_reconciled_count"] == 0


def test_six_kickoff_conflicts_are_selected_without_unrelated_rows():
    source = {fixture_id: datetime(2026, 12, 13, 20, tzinfo=timezone.utc)
              for fixture_id in range(19744935, 19744941)}
    source[19800000] = datetime(2026, 12, 14, 20, tzinfo=timezone.utc)
    local = {fixture_id: datetime(2026, 12, 13, tzinfo=timezone.utc)
             for fixture_id in range(19744935, 19744941)}
    local[19800000] = source[19800000]
    now = datetime(2026, 12, 12, 9, 24, tzinfo=timezone.utc)
    assert scope.kickoff_drift_ids(source, local, now) == list(range(19744935, 19744941))


def test_same_lane_kickoff_change_is_not_a_p3_scope_refresh():
    now = datetime(2026, 12, 12, 9, 24, tzinfo=timezone.utc)
    source = {19744924: datetime(2026, 12, 14, 20, tzinfo=timezone.utc)}
    local = {19744924: datetime(2026, 12, 14, tzinfo=timezone.utc)}
    assert scope.kickoff_drift_ids(source, local, now) == []


def test_p3_cutoff_uses_same_clock_as_source_window():
    now = datetime(2026, 12, 12, 9, 24, tzinfo=timezone.utc)
    rows = [(1, now + timedelta(hours=24)),
            (2, now + timedelta(hours=24, seconds=1)),
            (3, now + timedelta(days=14)),
            (4, now + timedelta(days=14, seconds=1))]

    class Cursor:
        def __enter__(self):
            return self
        def __exit__(self, *_args):
            pass
        def execute(self, _sql, params):
            assert params[1] == params[2] == now
        def fetchall(self):
            return rows

    class Connection:
        def cursor(self):
            return Cursor()

    ids, p3_ids, kickoffs = scope.canonical_ids(Connection(), [567], 14, now)
    assert ids == [1, 2, 3, 4]
    assert p3_ids == [2, 3]
    assert kickoffs[2] == rows[1][1]
