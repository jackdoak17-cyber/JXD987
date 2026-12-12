import json
import sys
from datetime import datetime, timedelta, timezone

from scripts import reconcile_p3_fixture_scope as scope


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
    monkeypatch.setattr(scope, "canonical_ids", lambda *_a: ([19912651], [19912651]))
    monkeypatch.setattr(scope, "canonical_placeholder_evidence", lambda *_a: {})
    monkeypatch.setattr(scope, "local_ids", lambda *_a: set(existing))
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
    monkeypatch.setattr(scope, "canonical_ids", lambda *_a: ([19914176], [19914176]))
    monkeypatch.setattr(scope, "canonical_placeholder_evidence", lambda *_a: {19914176: (True, now)})
    monkeypatch.setattr(scope, "local_ids", lambda *_a: {19914176})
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
    monkeypatch.setattr(scope, "canonical_ids", lambda *_a: ([19914176], [19914176]))
    monkeypatch.setattr(scope, "canonical_placeholder_evidence", lambda *_a: {19914176: (False, None)})
    monkeypatch.setattr(scope, "local_ids", lambda *_a: {19914176})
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
