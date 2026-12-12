from datetime import datetime, timedelta, timezone
import json

from sqlalchemy import create_engine, text
from sqlalchemy.orm import Session

from scripts.fixture_placeholder_policy import expected_unresolved_placeholder
from scripts.p3_stage_fixture_eligibility import reusable
from scripts.reconcile_p3_fixture_scope import evidence_refresh_ids
from scripts.sync_odds import LeagueResult, league_coverage_gap, p3_eligibility_snapshot
from scripts import sync_odds


NOW = datetime(2026, 12, 12, 9, tzinfo=timezone.utc)


def fixture(**changes):
    row = {
        "fixture_id": 19914176, "league_id": 779,
        "starting_at": NOW + timedelta(days=6),
        "status": "NS", "status_code": "NS", "home_team_id": 260131,
        "away_team_id": 260131, "home_team_name": "TBC", "away_team_name": "TBC",
        "home_score": None, "away_score": None,
        "provider_placeholder": True, "provider_participant_placeholder": True,
        "provider_observed_at": (NOW - timedelta(hours=3)).isoformat(),
    }
    row.update(changes)
    return row


def test_only_fresh_future_unscored_provider_placeholder_is_excluded():
    assert expected_unresolved_placeholder(fixture(), NOW)
    for change in (
        {"provider_observed_at": None},
        {"provider_observed_at": (NOW - timedelta(hours=37)).isoformat()},
        {"provider_placeholder": None},
        {"provider_participant_placeholder": False},
        {"starting_at": NOW - timedelta(minutes=1)},
        {"status": "FT"},
        {"home_score": 1},
    ):
        assert not expected_unresolved_placeholder(fixture(**change), NOW)
    assert not expected_unresolved_placeholder(fixture(
        home_team_id=31, away_team_id=32, home_team_name="Home", away_team_name="Away",
        provider_placeholder=False, provider_participant_placeholder=False), NOW)


def test_guard_keeps_real_eligible_matching_gap_red():
    normal = fixture(fixture_id=99, league_id=8, provider_placeholder=False,
                     provider_participant_placeholder=False)
    eligible, report = p3_eligibility_snapshot([fixture(), normal], NOW)
    assert [row["fixture_id"] for row in eligible] == [99]
    assert [row["fixture_id"] for row in report["excluded"]] == [19914176]
    gap = league_coverage_gap(LeagueResult(8, "League", 1, [], 1, 0, None,
                                           events_returned=3, events_matched=0))
    assert gap["reason"] == "provider_events_but_no_fixture_matches"


def test_replay_rejects_changed_identity_resolution_and_expiring_evidence():
    original = fixture(provider_observed_at=(NOW - timedelta(hours=35, minutes=45)).isoformat())
    _, saved = p3_eligibility_snapshot([original], NOW)
    assert reusable(saved, [original], NOW, 0)
    assert not reusable(saved, [original], NOW, 1800)
    corrected = fixture(home_team_id=31, away_team_id=32,
                        provider_placeholder=False, provider_participant_placeholder=False)
    assert not reusable(saved, [corrected], NOW, 0)


def test_existing_old_or_changed_placeholder_is_refetched_by_provider():
    source = {19914176: (True, NOW - timedelta(minutes=5))}
    assert evidence_refresh_ids(source, {19914176: (True, None)}, NOW) == [19914176]
    assert evidence_refresh_ids(source, {19914176: (True, NOW - timedelta(hours=40))}, NOW) == [19914176]
    assert evidence_refresh_ids(source, {19914176: (True, NOW - timedelta(hours=1))}, NOW) == [19914176]
    assert evidence_refresh_ids({19914176: (False, None)},
                                {19914176: (True, NOW - timedelta(hours=1))}, NOW) == [19914176]
    assert evidence_refresh_ids(source, {19914176: (True, NOW)}, NOW) == []


def test_p3_reads_provider_flags_and_observation_from_shared_sqlite(monkeypatch):
    engine = create_engine("sqlite:///:memory:")
    with engine.begin() as conn:
        conn.execute(text("create table teams (id integer primary key, name text, short_code text)"))
        conn.execute(text("create table fixtures (id integer primary key, league_id integer, starting_at text, status text, status_code text, home_team_id integer, away_team_id integer, home_score integer, away_score integer, extra text)"))
        conn.execute(text("insert into teams values (260131, 'TBC', null)"))
        conn.execute(text("insert into fixtures values (19914176,779,'2026-12-18 00:00:00','NS','NS',260131,260131,null,null,:extra)"),
                     {"extra": json.dumps({"placeholder": True, "participants": [{"placeholder": True}],
                                           "_provider_observed_at": NOW.isoformat()})})
    monkeypatch.setattr(sync_odds, "fixture_window_bounds", lambda *_args: (NOW, NOW + timedelta(days=14)))
    monkeypatch.setattr(sync_odds, "load_fixture_moneyline_completeness", lambda *_args: set())
    with Session(engine) as session:
        rows = sync_odds.load_fixtures(session, [779], 0, 14)
    eligible, report = p3_eligibility_snapshot(rows, NOW)
    assert eligible == []
    assert [row["fixture_id"] for row in report["excluded"]] == [19914176]
