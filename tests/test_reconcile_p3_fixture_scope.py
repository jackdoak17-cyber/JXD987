import json
import sys
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import Mock
import pytest

from scripts import reconcile_p3_fixture_scope as scope
from jxd.sync import SyncService
from scripts.p3_identity_isolation import POLICY_VERSION, certify, scope_sha256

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
    fixture_id = 19912651
    source_start = datetime.now(timezone.utc) + timedelta(days=3)
    observed = {"at": None}
    source_row = {"fixture_id": fixture_id, "league_id": 779, "starting_at": source_start,
                  "status": "NS", "status_code": "NS", "home_team_id": 31, "away_team_id": 32,
                  "home_score": None, "away_score": None, "home_ht_score": None, "away_ht_score": None,
                  "provider_placeholder": False, "provider_participant_placeholder": False,
                  "provider_observed_at": None, "has_provider_scores": False}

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
                observed["at"] = datetime.now(timezone.utc).isoformat()
            return len(fixture_ids) if reconciled else 0

    monkeypatch.setattr(scope.psycopg2, "connect", lambda *_a, **_kw: _Connection())
    monkeypatch.setattr(scope, "get_db_url", lambda: "postgres://unused")
    monkeypatch.setattr(scope, "canonical_ids", lambda *_a: ([fixture_id], [fixture_id], {fixture_id: source_start}))
    monkeypatch.setattr(scope, "canonical_placeholder_evidence", lambda *_a: {})
    monkeypatch.setattr(scope, "canonical_placeholder_rows", lambda *_a: {fixture_id: source_row})
    monkeypatch.setattr(scope, "local_identity_rows", lambda *_a: {fixture_id: dict(
        source_row, starting_at=source_start.isoformat(), provider_observed_at=observed["at"],
        raw_provider_fixture_id=fixture_id)} if existing else {})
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
    assert report["initial_missing_fixture_ids"] == [19912651]
    assert report["missing_fixture_ids"] == []
    assert [row["fixture_id"] for row in report["recovered_missing_fixtures"]] == [19912651]
    assert report["provider_reconciled_count"] == 1
    assert report["unresolved_fixture_ids"] == []


def test_refuses_unresolved_fixture(monkeypatch, tmp_path):
    status, report = _run(monkeypatch, tmp_path, reconciled=False)
    assert status == 1
    assert report["unresolved_fixture_ids"] == [19912651]
    assert report["ok"] is False


@pytest.mark.parametrize("recovered_count,reported_count,stale_observation,expected_ok", [
    (3, 3, False, True), (2, 2, False, False), (2, 3, False, False), (3, 3, True, False),
])
def test_three_new_p3_fixtures_require_exact_final_recovery(
    monkeypatch, tmp_path, recovered_count, reported_count, stale_observation, expected_ok,
):
    ids = [19722706, 19725972, 19768732]
    now = datetime.now(timezone.utc)
    starts = {fixture_id: now + timedelta(days=13, hours=3, minutes=index * 30)
              for index, fixture_id in enumerate(ids)}
    leagues = dict(zip(ids, (501, 208, 387)))
    teams = dict(zip(ids, ((314, 66), (2555, 355), (1000, 1216))))
    existing = set()
    observed = {}
    source_rows = {fixture_id: {
        "fixture_id": fixture_id, "league_id": leagues[fixture_id], "starting_at": starts[fixture_id],
        "status": "NS", "status_code": "NS", "home_team_id": teams[fixture_id][0],
        "away_team_id": teams[fixture_id][1], "home_score": None, "away_score": None,
        "home_ht_score": None, "away_ht_score": None, "provider_placeholder": False,
        "provider_participant_placeholder": False, "provider_observed_at": None,
        "has_provider_scores": False,
    } for fixture_id in ids}
    class Service:
        def __init__(self, *_args):
            pass
        def ensure_schema(self):
            pass
        def reconcile_fixtures(self, fixture_ids, includes, **kwargs):
            assert fixture_ids == ids
            assert kwargs == {"require_exact_id": True, "mark_provider_observed": True}
            for fixture_id in ids[:recovered_count]:
                existing.add(fixture_id)
                observed[fixture_id] = ((now - timedelta(hours=1)) if stale_observation
                                        else datetime.now(timezone.utc)).isoformat()
            return reported_count
    monkeypatch.setattr(scope.psycopg2, "connect", lambda *_a, **_kw: _Connection())
    monkeypatch.setattr(scope, "get_db_url", lambda: "postgres://unused")
    monkeypatch.setattr(scope, "canonical_ids", lambda *_a: (ids, ids, starts))
    monkeypatch.setattr(scope, "canonical_placeholder_evidence", lambda *_a: {})
    monkeypatch.setattr(scope, "canonical_placeholder_rows", lambda *_a: source_rows)
    monkeypatch.setattr(scope, "local_ids", lambda *_a: set(existing))
    monkeypatch.setattr(scope, "local_kickoffs", lambda *_a: {})
    monkeypatch.setattr(scope, "local_placeholder_evidence", lambda *_a: {})
    monkeypatch.setattr(scope, "local_identity_rows", lambda *_a: {
        fixture_id: dict(source_rows[fixture_id], starting_at=starts[fixture_id].isoformat(),
                         provider_observed_at=observed[fixture_id], raw_provider_fixture_id=fixture_id)
        for fixture_id in existing})
    monkeypatch.setattr(scope, "create_engine", lambda *_a, **_kw: _Engine())
    monkeypatch.setattr(scope, "get_session", lambda *_a: _Session())
    monkeypatch.setattr(scope, "SportMonksClient", lambda: object())
    monkeypatch.setattr(scope, "SyncService", Service)
    report_path = tmp_path / "scope.json"
    monkeypatch.setattr(sys, "argv", ["scope", "--leagues", "501,208,387", "--days-forward", "14",
                                   "--report-out", str(report_path)])
    assert (scope.main() == 0) is expected_ok
    saved = json.loads(report_path.read_text())
    assert saved["initial_missing_fixture_ids"] == ids
    assert saved["missing_fixture_ids"] == ids[recovered_count:]
    assert saved["final_source_fixture_count"] == recovered_count
    report = {"priority": "p3", "generated_at": datetime.now(timezone.utc).isoformat(),
              "identity_isolation_policy_version": POLICY_VERSION,
              "canonical_scope_sha256": scope_sha256(saved),
              "fixture_eligibility": {"eligible_fixture_ids": ids, "excluded": []},
              "moneyline_coverage": [{"fixture_id": fixture_id, "league_id": leagues[fixture_id],
                                      "matching_status": "matched", "event_id": 800 + index,
                                      "candidate_event_ids": [800 + index],
                                      "event": {"date": starts[fixture_id].isoformat(), "status": "pending"},
                                      "odds_response_status": "received"}
                                     for index, fixture_id in enumerate(ids)],
              "fixtures_in_scope": 3, "events_matched": 3,
              "errors": [], "warnings": [], "coverage_gaps": [], "market_parse_gaps": []}
    if expected_ok:
        assert [row["fixture_id"] for row in saved["recovered_missing_fixtures"]] == ids
        assert certify(report, saved, datetime.now(timezone.utc)) == []
        forged = json.loads(json.dumps(saved))
        forged["recovered_missing_fixtures"][1]["provider"]["raw_provider_fixture_id"] = ids[0]
        forged_report = dict(report, canonical_scope_sha256=scope_sha256(forged))
        with pytest.raises(ValueError, match="exact provider proof"):
            certify(forged_report, forged, datetime.now(timezone.utc))
        shifted = json.loads(json.dumps(saved))
        shifted["canonical_initial_missing_starting_at"][str(ids[1])] = (starts[ids[1]] + timedelta(days=1)).isoformat()
        shifted_report = dict(report, canonical_scope_sha256=scope_sha256(shifted))
        with pytest.raises(ValueError, match="canonical kickoff"):
            certify(shifted_report, shifted, datetime.now(timezone.utc))
    else:
        with pytest.raises(ValueError):
            certify(report, saved, datetime.now(timezone.utc))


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


@pytest.mark.parametrize("complete,populated,matching", [
    (True, True, True),
    (False, True, True),
    (True, False, True),
    (True, True, False),
])
def test_p3_frontier_recovery_requires_complete_and_exact_identity(monkeypatch, complete, populated, matching):
    now = datetime.now(timezone.utc)
    kickoff = now + timedelta(days=14)
    ids = list(range(19727522, 19727563))
    canonical = {
        fixture_id: {
            "fixture_id": fixture_id, "league_id": 12, "starting_at": kickoff,
            "status": "NS", "status_code": "NS", "home_team_id": 31, "away_team_id": 32,
            "home_score": None, "away_score": None, "home_ht_score": None, "away_ht_score": None,
            "provider_placeholder": False, "provider_participant_placeholder": False,
            "has_provider_scores": False,
        } for fixture_id in ids
    }
    stored = {}
    def collection(endpoint, *, params, includes, per_page, completion):
        assert endpoint == f"fixtures/between/{kickoff.date()}/{kickoff.date()}"
        assert params == {"filters": "fixtureLeagues:12"}
        assert includes == ["participants", "scores", "state"]
        assert per_page == 50
        count = len(ids) if populated else len(ids) - 1
        completion.update(page_count=1, rows=count, complete=False)
        for fixture_id in ids[:count]:
            yield {"id": fixture_id, "league_id": 12, "starting_at": kickoff.isoformat()}
        completion["complete"] = complete

    def store(raw):
        fixture_id = raw["id"]
        stored[fixture_id] = {**canonical[fixture_id], "raw_provider_fixture_id": fixture_id,
                              "provider_observed_at": raw["_provider_observed_at"]}
        if not matching:
            stored[fixture_id]["home_team_id"] = 99

    monkeypatch.setattr(scope, "read_local_identity_rows", lambda *_: stored)
    session = Mock()
    service = SimpleNamespace(client=SimpleNamespace(fetch_collection=collection), session=session,
                              _store_fixture_raw=store)
    if complete and populated and matching:
        count, receipt = scope.recover_frontier(service, [12], ids, kickoff.date(), canonical, now)
        assert count == 41 and receipt == {"page_count": 1, "rows": 41, "complete": True}
        session.commit.assert_called_once_with()
    else:
        with pytest.raises(ValueError):
            scope.recover_frontier(service, [12], ids, kickoff.date(), canonical, now)
        session.commit.assert_not_called()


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


@pytest.mark.parametrize("extra_missing, drift_count, partial_frontier, partial_exact, should_admit, should_pass", [
    (0, 3, False, False, True, True),  # retained 29 + 3 incident
    (2, 3, False, False, True, True),  # earlier UTC days use exact lookup
    (1, 25, False, False, False, False),
    (0, 3, True, False, True, False),
    (0, 3, False, True, True, False),
])
def test_mixed_frontier_recovery(monkeypatch, tmp_path, extra_missing, drift_count,
                                 partial_frontier, partial_exact, should_admit, should_pass):
    class Clock(datetime):
        @classmethod
        def now(cls, tz=None):
            return datetime(2026, 12, 18, 17, 24, tzinfo=timezone.utc)

    monkeypatch.setattr(scope, "datetime", Clock)
    now = Clock.now(timezone.utc)
    frontier_ids = list(range(1000, 1029))
    earlier_ids = list(range(2000, 2000 + extra_missing))
    drift_ids = list(range(3000, 3000 + drift_count))
    missing_ids = frontier_ids + earlier_ids
    starts = {fid: datetime(2027, 1, 1, 15, tzinfo=timezone.utc) for fid in frontier_ids}
    starts.update({fid: now + timedelta(days=3, hours=index) for index, fid in enumerate(earlier_ids + drift_ids)})
    source = {fid: {
        "fixture_id": fid, "league_id": 12, "starting_at": start.isoformat(), "status": "NS", "status_code": "NS",
        "home_team_id": 31, "away_team_id": 32, "home_score": None, "away_score": None,
        "home_ht_score": None, "away_ht_score": None, "provider_placeholder": False,
        "provider_participant_placeholder": False, "has_provider_scores": False,
    } for fid, start in starts.items()}
    local = {fid: dict(source[fid], starting_at=now - timedelta(hours=1)) for fid in drift_ids}
    calls = []

    def persist(ids):
        for fid in ids:
            local[fid] = dict(source[fid], starting_at=starts[fid].isoformat(),
                              provider_observed_at=now.isoformat(), raw_provider_fixture_id=fid)

    def recover(_service, leagues, ids, frontier, *_args):
        assert leagues == [12] and ids == frontier_ids and frontier.isoformat() == "2027-01-01"
        calls.append("frontier")
        if partial_frontier:
            raise ValueError("provider response omitted a fixture")
        persist(ids)
        return len(ids), {"complete": True, "page_count": 1, "rows": len(ids)}

    def exact(ids, **_kwargs):
        assert ids == earlier_ids + drift_ids
        calls.append("exact")
        completed = ids[:-1] if partial_exact else ids
        persist(completed)
        return len(completed)

    for name, fake in {
        "get_db_url": lambda: "postgres://unused",
        "canonical_ids": lambda *_: (list(starts), list(starts), starts),
        "canonical_placeholder_evidence": lambda *_: {},
        "canonical_placeholder_rows": lambda *_: source,
        "local_ids": lambda *_: set(local),
        "local_kickoffs": lambda *_: {fid: scope._observed(row["starting_at"]) for fid, row in local.items()},
        "local_placeholder_evidence": lambda *_: {},
        "local_identity_rows": lambda _path, ids: {fid: local[fid] for fid in ids if fid in local},
        "create_engine": lambda *_a, **_kw: _Engine(),
        "get_session": lambda *_: Mock(),
        "SportMonksClient": lambda: object(),
        "SyncService": lambda *_: SimpleNamespace(ensure_schema=lambda: None, reconcile_fixtures=exact),
        "recover_frontier": recover,
    }.items():
        monkeypatch.setattr(scope, name, fake)
    monkeypatch.setattr(scope.psycopg2, "connect", lambda *_a, **_kw: _Connection())
    report_path = tmp_path / "scope.json"
    monkeypatch.setattr(sys, "argv", ["scope", "--leagues", "12", "--days-forward", "14",
                                   "--report-out", str(report_path)])
    assert scope.main() == (0 if should_pass else 1)
    report = json.loads(report_path.read_text())
    assert report["ok"] is should_pass
    assert calls == ([] if not should_admit else ["frontier"] if partial_frontier else ["frontier", "exact"])
    if should_pass:
        from scripts.p3_identity_isolation import verified_frontier_collection

        assert report["reconcile_request_count"] == len(missing_ids) + len(drift_ids)
        assert verified_frontier_collection(report, now)
        report["frontier_collection"]["exact_fixture_ids"][0] = frontier_ids[0]
        assert not verified_frontier_collection(report, now)
