"""A fixture stored at 00:00 UTC whose one provider event is on another date has
no confirmed date. Its odds are held back; every other fixture is published."""

from __future__ import annotations

import copy
import gzip
import json
from datetime import datetime, timedelta

import pytest

from scripts.p3_identity_isolation import certify, schedule_holds
from scripts.p3_stage_fixture_eligibility import event_dates_match_source
from scripts.sync_odds import league_coverage_gap
from tests.test_p3_same_day_kickoff import (FakeProvider, certified, event, fetch, fixture, provider_events, run_p3,
                                            same_day_rows, statuses, upcoming)

# The six fixtures that stopped the 17:24 scan on 27 December 2026.
REAL_CASES = [
    (19744905, "Real Sociedad II", "Eldense", "Real Sociedad San Sebastian B", "Club Deportivo Eldense", "11T19:30"),
    (19744906, "Mallorca", "Real Oviedo", "RCD Mallorca", "Real Oviedo", "09T17:30"),
    (19744908, "Ceuta", "Girona", "AD Ceuta", "Girona FC", "09T20:00"),
    (19744909, "Celta Fortuna", "Granada", "RC Celta Fortuna", "Granada CF", "09T13:00"),
    (19744911, "Almería", "Las Palmas", "UD Almeria", "UD Las Palmas", "09T17:30"),
    (19744912, "Albacete", "FC Andorra", "Albacete Balompie", "FC Andorra", "09T15:15"),
]
HELD_IDS = [case[0] for case in REAL_CASES]
MIDNIGHT_ISO = "2027-01-10T00:00:00+00:00"


def held_rows(cases=REAL_CASES):
    provider = FakeProvider([event(fixture_id + 1, home, away, f"2027-01-{date}:00Z")
                             for fixture_id, _, _, home, away, date in cases])
    rows = fetch([fixture(fixture_id, home, away) for fixture_id, home, away, *_ in cases], provider).moneyline_coverage
    assert provider.odds_requests == []
    return rows


def genuine_conflict(fixture_id=7):
    """FC Thun v FC Sion, 12 December: a real kickoff and an event the day before."""
    rows = fetch([fixture(fixture_id, "FC Thun", "FC Sion", start=datetime(2027, 1, 10, 15, 30))],
                 FakeProvider([event(8000 + fixture_id, "FC Thun", "FC Sion", "2027-01-09T14:00:00Z")])).moneyline_coverage
    assert rows[0]["matching_status"] == "identity_conflict"
    return rows[0]


def report_for(rows, same_day_ids=(), **starts):
    kickoffs = {str(row["fixture_id"]): MIDNIGHT_ISO for row in rows}
    kickoffs.update({key.strip("_"): value for key, value in starts.items()})
    return certified(rows, kickoffs, same_day_ids)


def test_the_six_real_fixtures_are_held_without_asking_for_their_odds():
    rows = held_rows()
    assert {row["matching_status"] for row in rows} == {"schedule_unconfirmed"}
    assert all(row["event_id"] is None and row["supported_moneyline_bookmakers"] == [] for row in rows)


def test_six_holds_do_not_stop_the_scan_or_use_the_conflict_limit():
    matched = same_day_rows()[:4]
    rows = matched + held_rows() + [genuine_conflict()]
    report, scope, now = report_for(rows, [row["fixture_id"] for row in matched], _7="2027-01-10T15:30:00+00:00")
    conflicts = certify(report, scope, now)
    assert [row["fixture_id"] for row in conflicts] == [7]
    holds = schedule_holds(report, scope)
    assert [row["fixture_id"] for row in holds] == HELD_IDS
    assert holds[0]["source_starting_at"] == MIDNIGHT_ISO
    assert holds[0]["provider_starting_at"] == "2027-01-11T19:30:00+00:00"
    report.update(identity_isolation_conflicts=conflicts, schedule_holds=holds)
    assert event_dates_match_source(report, scope)


def test_two_genuine_conflicts_still_stop_the_scan_beside_holds():
    rows = held_rows() + [genuine_conflict(7), genuine_conflict(8)]
    report, scope, now = report_for(rows, _7="2027-01-10T15:30:00+00:00", _8="2027-01-10T15:30:00+00:00")
    with pytest.raises(ValueError, match="not isolated"):
        certify(report, scope, now)


OTHER_DAY = "2027-01-09T20:00:00Z"


@pytest.mark.parametrize("name,fixtures,events", [
    ("announced kickoff", [fixture(start=datetime(2027, 1, 10, 15, 30))], [event(date="2027-01-09T14:00:00Z")]),
    ("two possible events", [fixture()], [event(date=OTHER_DAY), event(901, date="2027-01-11T20:00:00Z")]),
    ("one on the day, one not", [fixture()], [event(date=OTHER_DAY), event(901)]),
    ("same day but cancelled", [fixture()], [event(status="cancelled")]),
    ("fixture has a score", [fixture(home_score=0, away_score=0)], [event(date=OTHER_DAY)]),
    ("fixture is live by its status code", [fixture(status_code="LIVE")], [event(date=OTHER_DAY)]),
    ("duplicate fixture records", [fixture(1), fixture(2)], [event(date=OTHER_DAY)]),
    ("another club's event", [fixture(home="Dundee", away="Hibernian",
                                      league_team_names=["Dundee", "Dundee United", "Hibernian"])],
     [event(home="Dundee United", away="Hibernian", date=OTHER_DAY)]),
])
def test_only_an_unannounced_kickoff_with_one_clear_event_is_held(name, fixtures, events):
    result = fetch(fixtures, FakeProvider(events))
    assert set(statuses(result).values()) == {"identity_conflict"}, name


@pytest.mark.parametrize("status", ["pending", "live", "cancelled", None])
def test_no_event_status_can_release_the_odds(status):
    provider = FakeProvider([event(date=OTHER_DAY, status=status)])
    assert statuses(fetch([fixture()], provider)) == {1: "schedule_unconfirmed"}
    assert provider.odds_requests == []


def test_an_event_more_than_three_days_away_is_not_held():
    rows = fetch([fixture()], FakeProvider([event(date="2027-01-13T01:00:00Z")])).moneyline_coverage
    assert rows[0]["matching_status"] == "provider_gap"  # an unlisted match still stops the scan
    with pytest.raises(ValueError, match="provider event gap"):
        certify(*report_for(rows))


@pytest.mark.parametrize("name,change,start", [
    ("announced kickoff", lambda row: None, "2027-01-10T15:30:00+00:00"),
    ("event on the same date", lambda row: row["stale_event_candidates"][0].update(date="2027-01-10T18:00:00Z"), MIDNIGHT_ISO),
    ("event too far away", lambda row: row["stale_event_candidates"][0].update(date="2027-01-14T18:00:00Z"), MIDNIGHT_ISO),
    ("two events", lambda row: row["stale_event_candidates"].append(dict(row["stale_event_candidates"][0])), MIDNIGHT_ISO),
    ("no events", lambda row: row.update(stale_event_candidates=[]), MIDNIGHT_ISO),
    ("no team name", lambda row: row["stale_event_candidates"][0].update(home=""), MIDNIGHT_ISO),
    ("an accepted event", lambda row: row.update(event_id=5), MIDNIGHT_ISO),
    ("a price request", lambda row: row.update(odds_response_status="received"), MIDNIGHT_ISO),
    ("failed day lookup", lambda row: row["provider_event_probe"].update(response_status="error"), MIDNIGHT_ISO),
    ("no day lookup", lambda row: row.pop("provider_event_probe"), MIDNIGHT_ISO),
])
def test_later_checks_do_not_trust_the_held_status_alone(name, change, start):
    row = copy.deepcopy(held_rows(REAL_CASES[:1])[0])
    change(row)
    report, scope, now = report_for([row], _19744905=start)
    with pytest.raises(ValueError):
        certify(report, scope, now)


def test_a_stage_whose_recorded_holds_were_changed_is_not_reused():
    report, scope, now = report_for(held_rows())
    report.update(identity_isolation_conflicts=certify(report, scope, now), schedule_holds=schedule_holds(report, scope))
    assert event_dates_match_source(report, scope)
    report["schedule_holds"] = report["schedule_holds"][:-1]
    assert not event_dates_match_source(report, scope)
    del report["schedule_holds"]
    assert not event_dates_match_source(report, scope)


def test_p3_command_holds_two_fixtures_and_stages_the_rest(tmp_path, monkeypatch):
    run_p3(tmp_path, monkeypatch, upcoming(0), provider_events(upcoming(20, day_offset=-1)))
    report = json.loads((tmp_path / "p3-report.json").read_text())
    assert {row["fixture_id"]: row["matching_status"] for row in report["moneyline_coverage"]} == {
        1: "schedule_unconfirmed", 2: "schedule_unconfirmed", 3: "matched"}
    assert [row["fixture_id"] for row in report["schedule_holds"]] == [1, 2]
    assert report["identity_isolation_conflicts"] == []
    records = [json.loads(line) for line in gzip.open(tmp_path / "p3.ndjson.gz", "rt")]
    assert [row["fixture_id"] for row in records if row["type"] == "schedule_hold"] == [1, 2]
    assert records[-1]["schedule_hold_ids"] == [1, 2]
    assert not (tmp_path / "p3-report.rejected.json").exists()


def test_p3_command_accepts_a_league_with_only_held_fixtures(tmp_path, monkeypatch):
    # La Liga 2 from 4 January 2027: every fixture in the window is stored at 00:00.
    day_before = upcoming(20, day_offset=-1)
    events = provider_events(day_before)[:2] + [event(902, "FC Porto", "CD Nacional", day_before.isoformat() + "Z")]
    run_p3(tmp_path, monkeypatch, upcoming(0), events, third_start=upcoming(0))
    report = json.loads((tmp_path / "p3-report.json").read_text())
    assert [row["matching_status"] for row in report["moneyline_coverage"]] == ["schedule_unconfirmed"] * 3
    assert report["coverage_gaps"] == []
    assert [row["fixture_id"] for row in report["schedule_holds"]] == [1, 2, 3]


@pytest.mark.parametrize("name,fixtures,events", [
    ("one held, one a conflict", [fixture(1), fixture(2, "Porto", "Nacional", start=datetime(2027, 1, 10, 15))],
     [event(date=OTHER_DAY), event(901, "FC Porto", "CD Nacional", OTHER_DAY)]),
    ("one held, one not listed", [fixture(1), fixture(2, "Porto", "Nacional")], [event(date=OTHER_DAY)]),
    ("none recognised", [fixture(1)], [event(home="Leeds", away="Hull")]),
])
def test_a_league_with_any_other_unmatched_fixture_is_still_reported(name, fixtures, events):
    gap = league_coverage_gap(fetch(fixtures, FakeProvider(events)))
    assert gap and gap["reason"] == "provider_events_but_no_fixture_matches", name


@pytest.mark.parametrize("date", ["2027-01-09T21:00:00Z", "2027-01-10T00:59:59+01:00"])
def test_near_midnight_previous_utc_date_is_held(date):
    provider = FakeProvider([event(date=date)])
    rows = fetch([fixture()], provider).moneyline_coverage
    assert rows[0]["matching_status"] == "schedule_unconfirmed"
    assert provider.odds_requests == []
    report, scope, now = report_for(rows)
    report.update(identity_isolation_conflicts=certify(report, scope, now), schedule_holds=schedule_holds(report, scope))
    assert event_dates_match_source(report, scope)


def test_previous_evening_rival_is_never_priced_or_treated_as_a_clear_hold():
    provider = FakeProvider([event(home="Dundee United", away="Hibernian", date="2027-01-09T23:00:00Z")])
    source = fixture(home="Dundee", away="Hibernian", league_team_names=["Dundee", "Dundee United", "Hibernian"])
    assert statuses(fetch([source], provider)) == {1: "identity_conflict"}
    assert provider.odds_requests == []


def test_near_midnight_previous_date_match_cannot_be_reused():
    rows = same_day_rows()[:1]
    rows[0]["event"]["date"] = "2027-01-09T23:00:00Z"
    report, scope, now = report_for(rows)
    report.update(identity_isolation_conflicts=[], schedule_holds=[])
    assert not event_dates_match_source(report, scope)
    with pytest.raises(ValueError):
        certify(report, scope, now)


@pytest.mark.parametrize("start,date", [
    (datetime(2027, 1, 10), "2027-01-09T23:00:00-01:00"),
    (datetime(2027, 1, 10, 0, 30), "2027-01-09T23:00:00Z"),
])
def test_real_midnight_and_announced_cross_date_matches_keep_normal_window(start, date):
    provider = FakeProvider([event(date=date)])
    rows = fetch([fixture(start=start)], provider).moneyline_coverage
    assert rows[0]["matching_status"] == "matched"
    assert provider.odds_requests == [900]
    report, scope, now = report_for(rows, _1=start.isoformat() + "Z")
    assert certify(report, scope, now) == []
    assert event_dates_match_source(report, scope)


@pytest.mark.parametrize("events,reason", [
    ([event(away="Moreirensa", date="2027-01-09T23:00:00Z")], "provider event gap"),
    ([event(date="2027-01-09T23:00:00Z"), event(901)], "identity conflict is not isolated"),
])
def test_previous_evening_does_not_relax_name_or_uniqueness_checks(events, reason):
    provider = FakeProvider(events)
    rows = fetch([fixture()], provider).moneyline_coverage
    assert provider.odds_requests == []
    with pytest.raises(ValueError, match=reason):
        certify(*report_for(rows))
