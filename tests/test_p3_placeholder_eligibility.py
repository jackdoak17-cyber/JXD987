from datetime import datetime, timedelta, timezone
import json
import pytest

from sqlalchemy import create_engine, text
from sqlalchemy.orm import Session

from scripts.fixture_placeholder_policy import expected_unresolved_placeholder
from scripts.p3_stage_fixture_eligibility import reusable
from scripts.reconcile_p3_fixture_scope import evidence_refresh_ids, pending_placeholder_resolutions
from scripts.sync_odds import LeagueResult, league_coverage_gap, p3_eligibility_snapshot
from scripts import sync_odds
from scripts.p3_identity_isolation import POLICY_VERSION as ISOLATION_VERSION, certify, scope_sha256


NOW = datetime(2026, 12, 12, 9, tzinfo=timezone.utc)


def fixture(**changes):
    row = {
        "fixture_id": 19914176, "league_id": 779,
        "starting_at": NOW + timedelta(days=6),
        "status": "NS", "status_code": "NS", "home_team_id": 260131,
        "away_team_id": 260131, "home_team_name": "TBC", "away_team_name": "TBC",
        "home_score": None, "away_score": None,
        "home_ht_score": None, "away_ht_score": None, "has_provider_scores": False,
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


def test_canonical_placeholder_resolved_only_in_targeted_provider_refresh_is_deferred_then_readmitted():
    now = datetime(2026, 12, 13, 9, 24, tzinfo=timezone.utc)
    canonical_start = datetime(2026, 12, 18, 0, tzinfo=timezone.utc)
    provider_start = datetime(2026, 12, 19, 2, tzinfo=timezone.utc)
    source = fixture(starting_at=canonical_start, provider_observed_at=(now - timedelta(hours=3)).isoformat())
    resolved = fixture(starting_at=provider_start, home_team_id=292, away_team_id=641,
                       home_team_name="Vancouver Whitecaps", away_team_name="New England",
                       provider_placeholder=False, provider_participant_placeholder=False,
                       provider_observed_at=(now - timedelta(minutes=1)).isoformat())
    other = fixture(fixture_id=88, league_id=8, starting_at=provider_start,
                    home_team_id=1, away_team_id=2, provider_placeholder=False,
                    provider_participant_placeholder=False)
    provider = {key: resolved[key] for key in (
        "fixture_id", "starting_at", "status", "status_code", "home_team_id",
        "away_team_id", "home_score", "away_score", "provider_placeholder",
        "provider_participant_placeholder", "provider_observed_at", "home_ht_score",
        "away_ht_score", "has_provider_scores")}
    provider["starting_at"] = provider_start.isoformat()
    source_row = {key: source[key] for key in provider}
    source_row["starting_at"] = canonical_start.isoformat()
    source_row["provider_observed_at"] = source["provider_observed_at"]
    scope = {
        "source": "public.fixtures", "ok": True, "observed_at": now.isoformat(),
        "p3_fixture_ids": [19914176, 88],
        "canonical_p3_starting_at": {"19914176": canonical_start.isoformat(), "88": provider_start.isoformat()},
        "canonical_pending_placeholder_resolutions": [{
            "fixture_id": 19914176, "source": source_row, "provider": provider,
            "provider_refreshed_at": resolved["provider_observed_at"],
        }],
        "missing_fixture_ids": [], "unresolved_kickoff_drift_ids": [],
        "unresolved_fixture_ids": [], "unresolved_placeholder_evidence_ids": [],
        "source_recovery_contract_version": 1, "source_fixture_count": 2,
        "final_source_fixture_count": 2, "initial_missing_fixture_ids": [],
        "canonical_initial_missing_starting_at": {},
        "recovered_missing_fixtures": [], "reconcile_request_count": 0,
        "provider_reconciled_count": 0, "reconcile_request_limit": 25,
    }
    assert [row["fixture_id"] for row in pending_placeholder_resolutions(
        {19914176: source_row}, {19914176: provider}, [19914176], [19914176], 1,
        now - timedelta(minutes=2), now, now
    )] == [19914176]
    assert pending_placeholder_resolutions(
        {19914176: source_row}, {19914176: provider}, [19914176], [19914176], 0,
        now - timedelta(minutes=2), now, now
    ) == []
    assert pending_placeholder_resolutions(
        {19914176: source_row}, {19914176: provider}, [], [19914176], 1,
        now - timedelta(minutes=2), now, now
    ) == []
    eligible, eligibility = p3_eligibility_snapshot([resolved, other], now, scope)
    assert [row["fixture_id"] for row in eligible] == [88]
    assert eligibility["excluded"][0]["reason"] == "canonical_placeholder_pending"
    assert reusable(eligibility, [resolved, other], now, 1800, scope)
    matched = lambda fixture_id: {
        "fixture_id": fixture_id, "league_id": 8, "matching_status": "matched",
        "event_id": 76760660 if fixture_id == 19914176 else 800,
        "candidate_event_ids": [76760660 if fixture_id == 19914176 else 800],
        "event": {"date": provider_start.isoformat(), "status": "pending"}, "odds_response_status": "received",
    }
    report = {
        "priority": "p3", "generated_at": (now + timedelta(minutes=1)).isoformat(),
        "identity_isolation_policy_version": ISOLATION_VERSION,
        "canonical_scope_sha256": scope_sha256(scope), "fixture_eligibility": eligibility,
        "moneyline_coverage": [matched(88)], "fixtures_in_scope": 1, "events_matched": 1,
        "errors": [], "warnings": [], "coverage_gaps": [], "market_parse_gaps": [],
    }
    assert certify(report, scope, now + timedelta(minutes=2)) == []
    unmatched = dict(report, coverage_gaps=[{"league_id": 8, "reason": "provider_events_but_no_fixture_matches"}])
    with pytest.raises(ValueError, match="incomplete"):
        certify(unmatched, scope, now + timedelta(minutes=2))
    unexplained = dict(report, moneyline_coverage=[dict(matched(88), matching_status="unmatched")], events_matched=0)
    with pytest.raises(ValueError, match="unexplained"):
        certify(unexplained, scope, now + timedelta(minutes=2))
    forged = dict(scope, canonical_pending_placeholder_resolutions=[dict(
        scope["canonical_pending_placeholder_resolutions"][0], provider=dict(provider, provider_placeholder=None))])
    with pytest.raises(ValueError):
        p3_eligibility_snapshot([resolved, other], now, forged)

    corrected = dict(scope, canonical_p3_starting_at={"19914176": provider_start.isoformat(), "88": provider_start.isoformat()},
                     canonical_pending_placeholder_resolutions=[])
    readmitted, after = p3_eligibility_snapshot([resolved, other], now, corrected)
    assert {row["fixture_id"] for row in readmitted} == {19914176, 88}
    recovered_report = dict(report, canonical_scope_sha256=scope_sha256(corrected), fixture_eligibility=after,
                            moneyline_coverage=[matched(19914176), matched(88)], fixtures_in_scope=2, events_matched=2)
    assert certify(recovered_report, corrected, now + timedelta(minutes=2)) == []
    shifted = dict(recovered_report, moneyline_coverage=[
        dict(matched(19914176), event={"date": canonical_start.isoformat()}), matched(88)])
    with pytest.raises(ValueError, match="wrong date"):
        certify(shifted, corrected, now + timedelta(minutes=2))


def test_exact_pending_fixture_survives_local_future_window_move(monkeypatch):
    now = datetime(2026, 12, 13, 9, 24, tzinfo=timezone.utc)
    source_start = now + timedelta(days=6)
    provider_start = now + timedelta(days=20)
    engine = create_engine("sqlite:///:memory:")
    with engine.begin() as conn:
        conn.execute(text("create table teams (id integer primary key, name text, short_code text)"))
        conn.execute(text("create table fixtures (id integer primary key, league_id integer, starting_at text, status text, status_code text, home_team_id integer, away_team_id integer, home_score integer, away_score integer, extra text)"))
        conn.execute(text("insert into teams values (292,'Vancouver Whitecaps','VAN'),(641,'New England','NER')"))
        conn.execute(text("insert into fixtures values (19914176,779,:start,'NS','NS',292,641,null,null,:extra)"), {
            "start": provider_start.isoformat(),
            "extra": json.dumps({"placeholder": False, "scores": [], "participants": [
                {"id": 292, "placeholder": False}, {"id": 641, "placeholder": False}],
                "_provider_observed_at": (now - timedelta(minutes=1)).isoformat()}),
        })
    monkeypatch.setattr(sync_odds, "fixture_window_bounds", lambda *_args: (now, now + timedelta(days=14)))
    monkeypatch.setattr(sync_odds, "utc_now_naive", lambda: now.replace(tzinfo=None))
    monkeypatch.setattr(sync_odds, "load_fixture_moneyline_completeness", lambda *_args: set())
    with Session(engine) as session:
        assert sync_odds.load_fixtures(session, [779], 0, 14) == []
        forced = sync_odds.load_fixtures(session, [779], 0, 14, force_fixture_ids=[19914176])
    assert [row["fixture_id"] for row in sync_odds.filter_fixtures_by_priority(forced, "p3", [19914176])] == [19914176]
    source = fixture(starting_at=source_start, provider_observed_at=(now - timedelta(hours=3)).isoformat())
    source["starting_at"] = source_start.isoformat()
    provider = fixture(starting_at=provider_start, home_team_id=292, away_team_id=641,
                       provider_placeholder=False, provider_participant_placeholder=False,
                       provider_observed_at=(now - timedelta(minutes=1)).isoformat())
    provider["starting_at"] = provider_start.isoformat()
    scope = {"source": "public.fixtures", "observed_at": now.isoformat(),
             "p3_fixture_ids": [19914176], "canonical_p3_starting_at": {"19914176": source_start.isoformat()},
             "canonical_pending_placeholder_resolutions": [{"fixture_id": 19914176, "source": source,
                                                               "provider": provider,
                                                               "provider_refreshed_at": provider["provider_observed_at"]}]}
    eligible, report = p3_eligibility_snapshot(forced, now, scope)
    assert eligible == []
    assert report["excluded"][0]["reason"] == "canonical_placeholder_pending"
