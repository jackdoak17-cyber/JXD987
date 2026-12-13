import json
import sys
from datetime import datetime, timedelta, timezone
import pytest

from scripts import reconcile_p3_fixture_scope as scope
from jxd.sync import SyncService

REAL_LOCAL_IDENTITY_ROWS = scope.local_identity_rows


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
        assert _kwargs == {"readonly": True, "isolation_level": "REPEATABLE READ"}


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

        def reconcile_fixtures(self, fixture_ids, includes, **kwargs):
            assert kwargs == {"require_exact_id": True, "mark_provider_observed": True}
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
        def reconcile_fixtures(self, fixture_ids, includes, **kwargs):
            assert kwargs == {"require_exact_id": True, "mark_provider_observed": True}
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
        def reconcile_fixtures(self, fixture_ids, includes, **kwargs):
            assert kwargs == {"require_exact_id": True, "mark_provider_observed": True}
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
        def reconcile_fixtures(self, fixture_ids, includes, **kwargs):
            assert kwargs == {"require_exact_id": True, "mark_provider_observed": True}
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
        def reconcile_fixtures(self, fixture_ids, includes, **kwargs):
            assert kwargs == {"require_exact_id": True, "mark_provider_observed": True}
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


def test_targeted_fetch_rejects_wrong_response_id_and_persists_exact_observation(monkeypatch):
    class Client:
        data = {"id": 19914175}
        def request(self, method, path, params):
            assert method == "GET" and path == "fixtures/19914176"
            return {"data": self.data}
    class Session:
        def commit(self):
            pass
    client = Client()
    service = SyncService(client, Session())
    stored = []
    monkeypatch.setattr(service, "_store_fixture_raw", lambda raw, **_kwargs: stored.append(raw))
    assert service.reconcile_fixtures([19914176], includes=["participants", "scores", "state"],
                                      require_exact_id=True, mark_provider_observed=True) == 0
    assert stored == []
    client.data = {"id": 19914176, "placeholder": False, "participants": [
        {"id": 292, "placeholder": False}, {"id": 641, "placeholder": False}], "scores": []}
    before = datetime.now(timezone.utc)
    assert service.reconcile_fixtures([19914176], includes=["participants", "scores", "state"],
                                      require_exact_id=True, mark_provider_observed=True) == 1
    after = datetime.now(timezone.utc)
    assert len(stored) == 1
    observed = datetime.fromisoformat(stored[0]["_provider_observed_at"])
    assert before <= observed <= after
    assert service._map_fixture(stored[0])["extra"]["_provider_observed_at"] == stored[0]["_provider_observed_at"]


@pytest.mark.parametrize("stale_observation", [False, True])
def test_scope_report_binds_preexisting_resolved_sqlite_to_this_exact_refresh(monkeypatch, tmp_path, stale_observation):
    import sqlite3
    fixture_id = 19914176
    now = datetime.now(timezone.utc)
    source_start = now + timedelta(days=6)
    provider_start = now + timedelta(days=7)
    db = tmp_path / "fixtures.sqlite"
    with sqlite3.connect(db) as conn:
        conn.execute("create table fixtures (id integer primary key, league_id integer, starting_at text, status text, status_code text, home_team_id integer, away_team_id integer, home_score integer, away_score integer, extra text)")
        conn.execute("insert into fixtures values (19914176,779,?,'NS','NS',292,641,null,null,?)", (
            provider_start.isoformat(), json.dumps({"placeholder": False, "scores": [], "participants": [
                {"id": 292, "placeholder": False}, {"id": 641, "placeholder": False}],
                "_provider_observed_at": (now - timedelta(hours=1)).isoformat()})))
    source_row = {"fixture_id": fixture_id, "starting_at": source_start, "status": "NS", "status_code": "NS",
                  "home_team_id": 260131, "away_team_id": 260131, "home_score": None, "away_score": None,
                  "home_ht_score": None, "away_ht_score": None, "has_provider_scores": False,
                  "provider_placeholder": True, "provider_participant_placeholder": True,
                  "provider_observed_at": now - timedelta(hours=3)}
    monkeypatch.setattr(scope.psycopg2, "connect", lambda *_a, **_kw: _Connection())
    monkeypatch.setattr(scope, "get_db_url", lambda: "postgres://unused")
    monkeypatch.setattr(scope, "_db_path", lambda: str(db))
    monkeypatch.setattr(scope, "canonical_ids", lambda *_args: ([fixture_id], [fixture_id], {fixture_id: source_start}))
    monkeypatch.setattr(scope, "canonical_placeholder_evidence", lambda *_args: {fixture_id: (True, now - timedelta(hours=3))})
    monkeypatch.setattr(scope, "canonical_placeholder_rows", lambda *_args: {fixture_id: source_row})
    monkeypatch.setattr(scope, "local_identity_rows", REAL_LOCAL_IDENTITY_ROWS)
    monkeypatch.setattr(scope, "create_engine", lambda *_args, **_kwargs: _Engine())
    monkeypatch.setattr(scope, "get_session", lambda *_args: _Session())
    monkeypatch.setattr(scope, "SportMonksClient", lambda: object())
    class Service:
        def __init__(self, *_args):
            pass
        def ensure_schema(self):
            pass
        def reconcile_fixtures(self, fixture_ids, includes, **kwargs):
            assert fixture_ids == [fixture_id]
            assert kwargs == {"require_exact_id": True, "mark_provider_observed": True}
            with sqlite3.connect(db) as conn:
                extra = json.loads(conn.execute("select extra from fixtures where id=?", (fixture_id,)).fetchone()[0])
                extra["_provider_observed_at"] = ((now - timedelta(hours=1)) if stale_observation
                                                 else datetime.now(timezone.utc)).isoformat()
                conn.execute("update fixtures set extra=? where id=?", (json.dumps(extra), fixture_id))
            return 1
    monkeypatch.setattr(scope, "SyncService", Service)
    report_path = tmp_path / "scope.json"
    monkeypatch.setattr(sys, "argv", ["scope", "--leagues", "779", "--days-forward", "14",
                                   "--report-out", str(report_path)])
    assert scope.main() == 0
    report = json.loads(report_path.read_text())
    assert report["placeholder_evidence_refresh_ids"] == [fixture_id]
    assert report["canonical_p3_starting_at"][str(fixture_id)] == source_start.isoformat()
    pending = report["canonical_pending_placeholder_resolutions"]
    assert len(pending) == (0 if stale_observation else 1)
    if pending:
        assert pending[0]["source"]["home_team_id"] == 260131
        assert pending[0]["provider"]["home_team_id"] == 292
        assert pending[0]["provider"]["provider_observed_at"] == pending[0]["provider_refreshed_at"]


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
