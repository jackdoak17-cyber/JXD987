from __future__ import annotations

from datetime import date, datetime, timedelta, timezone
from unittest.mock import Mock
from zoneinfo import ZoneInfo

import pytest

from jxd.sportmonks_client import SportMonksError
from jxd.sync import SyncService
from scripts.fixture_core_contract import load_contract
from scripts import fixture_source_generation as source
from tests.test_fixture_schedule_quality import fixture, incident, NOW, START, END
from tests.test_sportmonks_client import StubSportMonksClient


@pytest.mark.parametrize(("changes", "expected"), [
    ({}, True),
    ({"error": source.SOURCE_UNVERIFIED_PREFIX + "source generation does not cover the requested publication; "
      + source.SOURCE_HASH_DRIFT}, True),
    ({"published": True}, False),
    ({"stage": "schedule_validation"}, False),
    ({"error_class": "QueryCanceled"}, False),
    ({"error": source.SOURCE_UNVERIFIED_PREFIX + "no compatible complete source generation"}, False),
    ({"error": source.SOURCE_UNVERIFIED_PREFIX + source.SOURCE_HASH_DRIFT + " unexpectedly"}, False),
])
def test_recovery_is_limited_to_a_confirmed_source_hash_mismatch(changes, expected):
    report = {
        "published": False,
        "stage": "source_freshness",
        "error_class": "RuntimeError",
        "error": source.SOURCE_UNVERIFIED_PREFIX + source.SOURCE_HASH_DRIFT,
    }
    assert source.is_recoverable_source_drift_report({**report, **changes}) is expected


def proof(ids=None):
    ids = [101, 19914176] if ids is None else ids
    return {
        "version": 1, "complete": True, "time_basis": "UTC", "leagues": [8, 779],
        "requested_start": str(START), "requested_end": str(END),
        "started_at": (NOW - timedelta(minutes=1)).isoformat(),
        "completed_at": (NOW - timedelta(seconds=5)).isoformat(),
        "fixture_ids": ids,
        "collections": [{"requested_start": str(START), "requested_end": str(END),
                         "page_count": 1, "rows": len(ids), "complete": True}],
    }


def test_exact_provider_reschedule_can_exit_the_source_window():
    original = {"id": 17, "league_id": 8, "season_id": 81,
                "home_team_id": 120, "away_team_id": 121,
                "starting_at": NOW + timedelta(days=1), "status": "NS", "status_code": "NS"}
    moved_at = f"{END} 19:45:00"
    provider = {"id": 17, "league_id": 8, "season_id": 81, "placeholder": False,
                "state_id": 1, "starting_at": moved_at,
                "participants": [{"id": 120, "meta": {"location": "home"}},
                                 {"id": 121, "meta": {"location": "away"}}]}
    fetch = Mock(return_value=provider)
    receipts = source.confirm_window_exits(proof(), [original], fetch, clock=lambda: NOW)
    assert receipts[0]["old_kickoff"] == original["starting_at"].isoformat()
    assert receipts[0]["new_kickoff"] == source.instant(moved_at).isoformat()
    fetch.assert_called_once_with(17)

    cur = Mock(rowcount=1)
    source.apply_window_exits(cur, receipts)
    assert cur.execute.call_args.args[1] == receipts[0]
    cur.rowcount = 0
    with pytest.raises(ValueError, match="changed during source window exit"):
        source.apply_window_exits(cur, receipts)

    for changes in ({"id": 18}, {"season_id": 82}, {"placeholder": True}, {"state_id": 5},
                    {"starting_at": original["starting_at"].isoformat()}, {"participants": []}):
        with pytest.raises(ValueError, match="unverified fixture source omission"):
            source.confirm_window_exits(proof(), [original], lambda _: {**provider, **changes},
                                        clock=lambda: NOW)


def test_window_exit_guard_skips_observed_and_hidden_rows_and_bounds_provider_calls():
    rows = [{"id": 101, "status": "NS"}, {"id": 17, "status_code": "POST"}]
    fetch = Mock()
    assert source.confirm_window_exits(proof(), rows, fetch) == []
    with pytest.raises(ValueError, match="bounded fixture budget"):
        source.confirm_window_exits(proof(), [
            {"id": fixture_id, "status": "NS"} for fixture_id in range(20, 40)], fetch)
    fetch.assert_not_called()


class SourceCursor:
    def __init__(self, rows, candidates=None):
        self.rows = rows
        self.candidates = candidates or []
        self.result = []

    def execute(self, sql, params=()):
        if "fixture_stats_quality_exclusions" in sql:
            self.result = []
        elif "pg_advisory" in sql or "select evidence->'fixture_source_revision'" in sql:
            self.result = []
        elif "select job_id" in sql:
            self.result = self.candidates
        elif "from public.fixtures" in sql:
            self.result = [tuple(row.get(field) for field in source.CORE_FIELDS) for row in self.rows]
        else:
            raise AssertionError(sql)

    def fetchall(self):
        return self.result


def test_exact_incident_identity_is_in_generation_even_when_schedule_quarantines_it():
    rows = [fixture(), incident()]
    result = source.build_generation(SourceCursor(rows), proof(), rows, "primary", now=NOW)
    assert result["source_rows"] == result["provider"]["fixture_rows"] == result["export"]["readback_rows"] == 2
    assert len(result["scopes"]) == 2 * (END - START).days
    assert result["content_sha256"] == source.core_snapshot(list(reversed(rows)))[1]


@pytest.mark.parametrize("change", [
    lambda p: p.update(complete=False),
    lambda p: p["collections"][0].update(complete=False),
    lambda p: p["collections"][0].update(requested_end="2026-12-20"),
    lambda p: p["collections"][0].update(requested_start="2026-12-07"),
    lambda p: p["collections"][0].update(rows=1),
    lambda p: p.update(fixture_ids=[101, 101]),
])
def test_incomplete_provider_evidence_cannot_certify_source(change):
    evidence = proof()
    change(evidence)
    with pytest.raises(ValueError):
        source.validate_retrieval(evidence)


def test_partial_export_and_wrong_readback_are_rejected():
    rows = [fixture(), incident()]
    with pytest.raises(ValueError, match="every observed"):
        source.build_generation(SourceCursor(rows), proof(), rows[:1], "primary", now=NOW)
    wrong = [fixture(away_team_id=999), incident()]
    with pytest.raises(ValueError, match="read-back differs"):
        source.build_generation(SourceCursor(wrong), proof(), rows, "primary", now=NOW)


def test_unexplained_persisted_fixture_cannot_be_borrowed_from_old_source():
    with pytest.raises(ValueError, match="absent from complete provider"):
        source.build_generation(SourceCursor([fixture(), incident(), fixture(202)]), proof(),
                                [fixture(), incident()], "fallback", now=NOW)


def test_previously_hidden_rows_are_explicit_retained_suppressions():
    rows = [fixture(), incident()]
    hidden = fixture(202, status="CANCL", status_code="CANCL")
    result = source.build_generation(SourceCursor([*rows, hidden]), proof(), rows, "primary", now=NOW)
    assert result["source_rows"] == 3 and result["provider"]["fixture_rows"] == 2
    assert result["retained_suppressed_fixture_ids"] == [202]


def test_bst_history_boundary_requires_previous_utc_day_and_shared_buffer_covers_it():
    contract = load_contract()
    day = date(2026, 7, 8)
    source_start = datetime.combine(day - timedelta(days=contract.source_window_days_back), datetime.min.time(), timezone.utc)
    publication_start = datetime.combine(day - timedelta(days=contract.history_window_days), datetime.min.time(), ZoneInfo("Europe/London"))
    assert source_start < publication_start
    assert publication_start.astimezone(timezone.utc).date() == day - timedelta(days=3)
    # The old two-day UTC interval would be one hour too short in summer.
    assert datetime.combine(day - timedelta(days=2), datetime.min.time(), timezone.utc) > publication_start


def test_dense_scopes_are_utc_dates_and_explicitly_include_inactive_leagues():
    result = source.dense_scopes([fixture(starting_at=datetime(2026, 7, 8, 0, 30, tzinfo=ZoneInfo("Europe/London")))],
                                 "2026-07-07", "2026-07-09", [8, 779])
    assert result == [
        {"league_id": 8, "fixture_date": "2026-07-07", "rows": 1},
        {"league_id": 8, "fixture_date": "2026-07-08", "rows": 0},
        {"league_id": 779, "fixture_date": "2026-07-07", "rows": 0},
        {"league_id": 779, "fixture_date": "2026-07-08", "rows": 0},
    ]


def test_complete_pagination_records_real_page_count_and_terminal_state():
    client = StubSportMonksClient([
        {"data": [{"id": 101}], "pagination": {"current_page": 1, "has_more": True, "next_page": 2}},
        {"data": [{"id": 19914176}], "pagination": {"current_page": 2, "has_more": False}},
    ])
    evidence = {}
    assert len(list(client.fetch_collection("fixtures", completion=evidence))) == 2
    assert evidence == {"complete": True, "page_count": 2, "rows": 2}


@pytest.mark.parametrize("responses", [
    [{"data": [{"id": 101}]}],
    [{"data": []}],
    [{"error": "provider partial"}],
    [{"data": [{"id": 101}], "pagination": {"current_page": 1, "has_more": True, "next_page": 3}},
     {"data": [{"id": 102}], "pagination": {"current_page": 3, "has_more": False}}],
    [{"data": [{"id": 101}], "pagination": {"current_page": 3, "has_more": False}}],
    [{"data": [{"id": 101}], "pagination": {"current_page": 1, "has_more": False, "total": 2}}],
    [{"data": [{"id": 101}], "pagination": {"current_page": 1, "has_more": True, "next_page": "https://api.sportmonks.com/v3/football/fixtures?page=3"}}],
    [{"data": [{"id": 101}], "pagination": {"current_page": 1, "has_more": False, "next_page": 2}}],
    [{"data": [{"id": 101}], "pagination": {"current_page": 1, "has_more": True, "total": 3}},
     {"data": [{"id": 102}], "pagination": {"current_page": 2, "has_more": False, "total": 2}}],
    [{"data": [], "pagination": {"has_more": True, "next_page": 2}}],
    [{"data": [{"id": 101}], "pagination": {"has_more": True, "next_page": 2}},
     {"data": [{"id": 101}], "pagination": {"has_more": False}}],
])
def test_ambiguous_partial_or_repeated_provider_pages_never_complete(responses):
    client = StubSportMonksClient(responses)
    evidence = {}
    with pytest.raises(SportMonksError):
        list(client.fetch_collection("fixtures", completion=evidence))
    assert evidence["complete"] is False


def test_explicit_empty_provider_response_is_verified_zero():
    evidence = {}
    client = StubSportMonksClient([{"data": [], "pagination": {"has_more": False}}])
    assert list(client.fetch_collection("fixtures", completion=evidence)) == []
    assert evidence == {"complete": True, "page_count": 1, "rows": 0}


def test_source_service_manifest_is_only_complete_after_all_storage_and_pages():
    raw = {"id": 19914176, "league_id": 779, "starting_at": "2026-12-18 00:00:00"}
    service = SyncService(StubSportMonksClient([{"data": [raw], "pagination": {"has_more": False}}]), Mock())
    service._store_fixture_raw = Mock()
    evidence = {}
    assert service.sync_fixtures_between(START, END - timedelta(days=1), [8, 779],
                                        includes=["participants"], completion=evidence) == 1
    assert source.validate_retrieval(evidence)["fixture_ids"] == [19914176]
    assert evidence["requested_end"] == str(END)
    service._store_fixture_raw.assert_called_once()


def test_hash_changes_when_source_identity_status_or_scores_change():
    row = fixture()
    baseline = source.core_snapshot([row])[1]
    for changes in [{"away_team_id": 30}, {"status": "FT"}, {"home_score": 0},
                    {"starting_at": row["starting_at"] + timedelta(minutes=1)}]:
        assert source.core_snapshot([{**row, **changes}])[1] != baseline


@pytest.mark.parametrize("failure", [None, "wrong_league", "wrong_team", "still_empty", "wrong_kickoff"])
def test_complete_source_retries_only_the_exact_unresolved_fixture(failure):
    from datetime import datetime, timezone

    today = datetime.now(timezone.utc).date()
    kickoff = f"{today + timedelta(days=37)} 00:00:00"
    original = {
        "id": 19926211, "league_id": 648, "season_id": 29792,
        "starting_at": kickoff, "state_id": 1, "placeholder": False, "scores": [],
        "participants": [{"id": 10, "meta": {"location": "home"}}],
    }
    good = {"id": 19926212, "league_id": 648, "starting_at": kickoff, "state_id": 1,
            "placeholder": False, "participants": [
                {"id": 20, "meta": {"location": "home"}}, {"id": 30, "meta": {"location": "away"}},
            ]}
    followup = {**original, "participants": [
        {"id": 10, "meta": {"location": "home"}}, {"id": 40, "meta": {"location": "away"}},
    ]}
    if failure == "wrong_league":
        followup["league_id"] = 8
    elif failure == "wrong_team":
        followup["participants"][0]["id"] = 50
    elif failure == "still_empty":
        followup["participants"] = []
    elif failure == "wrong_kickoff":
        followup["starting_at"] = f"{today + timedelta(days=38)} 00:00:00"
    client = StubSportMonksClient([
        {"data": [original, good], "pagination": {"has_more": False}}, {"data": followup},
    ])
    service = SyncService(client, Mock())
    service._store_fixture_raw = Mock()
    evidence = {}
    assert service.sync_fixtures_between(today, today + timedelta(days=38), [648],
                                        includes=["participants"], completion=evidence) == 2
    assert source.validate_retrieval(evidence)["fixture_ids"] == [19926211, 19926212]
    issues = evidence["identity_retries"]
    assert issues == [{
        "fixture_id": 19926211, "league_id": 648,
        "outcome": "identity_still_unresolved" if failure else "recovered",
    }]
    assert service._store_fixture_raw.call_count == (2 if failure else 3)
    if not failure:
        service._store_fixture_raw.assert_called_with(followup)


def test_empty_provider_participants_cannot_reuse_old_populated_team_ids():
    observed = proof([19926211])
    observed["identity_retries"] = [{
        "fixture_id": 19926211, "league_id": 8, "outcome": "identity_still_unresolved",
        "confirmed_missing_participants": {"id": 19926211, "league_id": 8, "season_id": 10,
                                           "starting_at": f"{START}T23:30:00Z"},
    }]
    with pytest.raises(ValueError, match="unresolved provider identity has populated local teams"):
        source.isolate_pending_identities(observed, [])
