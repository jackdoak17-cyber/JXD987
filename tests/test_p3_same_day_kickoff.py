"""A fixture stored at 00:00 UTC (time not announced) may use the one provider
event with the same teams on the same UTC date. Everything else stays strict."""

from __future__ import annotations

import json
import subprocess
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import pytest

from scripts.p3_identity_isolation import POLICY_VERSION, certify, scope_sha256
from scripts.p3_report_handoff import write_rejected_report
from scripts.p3_stage_fixture_eligibility import event_dates_match_source
from scripts.sync_odds import fetch_league_odds_payload, match_event_to_fixture, team_aliases
from scripts.validate_moneyline_coverage import classify_provider_evidence

MIDNIGHT = datetime(2027, 1, 10)


def fixture(fixture_id=1, home="Rio Ave", away="Moreirense", start=MIDNIGHT, status="NS", **extra):
    return {"fixture_id": fixture_id, "league_id": 462, "starting_at": start,
            "source_match_starting_at": start, "status": status, "status_code": status,
            "home_score": None, "away_score": None, "is_settled": False,
            "home_alias": team_aliases(home), "away_alias": team_aliases(away),
            "has_complete_moneyline_odds": False, **extra}


def event(event_id=900, home="Rio Ave FC", away="Moreirense FC", date="2027-01-10T18:00:00Z", status="pending"):
    return {"id": event_id, "home": home, "away": away, "date": date, "status": status}


class FakeProvider:
    """Answers the event list, the one-day probe and the odds request."""

    def __init__(self, bulk, day=None, fail_day=False):
        self.bulk, self.day, self.fail_day = bulk, bulk if day is None else day, fail_day
        self.odds_requests = []
        self.stats = SimpleNamespace(total_calls=0, calls_by_endpoint={}, api_time_seconds=0.0,
                                     rate_limit_hits=0, rate_limit_sleeps=0, last_rate_limit=None)

    def request(self, endpoint, params):
        if endpoint == "odds/multi":
            ids = [int(value) for value in params["eventIds"].split(",")]
            self.odds_requests += ids
            return [{"id": value, "bookmakers": {}} for value in ids]
        assert endpoint == "events"
        if "status" in params:
            return self.bulk
        if self.fail_day:
            raise RuntimeError("provider unavailable")
        return [row for row in self.day if row["date"][:10] == params["from"][:10]]


def fetch(fixtures, provider):
    with patch("scripts.sync_odds.OddsApiClient", return_value=provider):
        return fetch_league_odds_payload(462, "portugal-liga-portugal", fixtures, "football", 0, 14, ["Unibet"], 0)


def statuses(result):
    return {row["fixture_id"]: row["matching_status"] for row in result.moneyline_coverage}


@pytest.mark.parametrize("hour", ["11:00", "18:00", "20:30", "23:59"])
def test_single_same_day_event_is_matched_and_priced(hour):
    provider = FakeProvider([event(date=f"2027-01-10T{hour}:00Z")])
    result = fetch([fixture()], provider)
    assert result.error is None
    row = result.moneyline_coverage[0]
    assert (row["matching_status"], row["event_id"], row["candidate_event_ids"]) == ("matched", 900, [900])
    assert row["kickoff_rule"] == "same_day_time_unannounced"
    assert row["odds_response_status"] == "received"
    assert provider.odds_requests == [900]
    assert result.events_matched == 1
    assert [record["event_id"] for record in result.odds_records] == [900]


@pytest.mark.parametrize("name,fixtures,events", [
    ("previous day", [fixture()], [event(date="2027-01-09T20:00:00Z")]),
    ("next day", [fixture()], [event(date="2027-01-11T00:00:00Z")]),
    ("two same-day events", [fixture()], [event(), event(901, date="2027-01-10T20:00:00Z")]),
    ("second event within 72 hours", [fixture()], [event(), event(901, date="2027-01-12T20:00:00Z")]),
    ("real kickoff, 18 hours out", [fixture(start=datetime(2027, 1, 10, 0, 30))], [event(date="2027-01-10T18:30:00Z")]),
    ("fixture not open", [fixture(status="POSTP")], [event()]),
    ("fixture has a score", [fixture(home_score=0, away_score=0)], [event()]),
    ("event cancelled", [fixture()], [event(status="cancelled")]),
    ("event has no status", [fixture()], [event(status=None)]),
    ("duplicate fixture records", [fixture(1), fixture(2)], [event()]),
])
def test_everything_else_stays_a_conflict(name, fixtures, events):
    provider = FakeProvider(events)
    result = fetch(fixtures, provider)
    assert set(statuses(result).values()) == {"identity_conflict"}, name
    assert provider.odds_requests == []


@pytest.mark.parametrize("name,events", [
    ("swapped home and away", [event(home="Moreirense FC", away="Rio Ave FC")]),
    ("different opponent", [event(away="Porto")]),
])
def test_wrong_teams_are_never_matched(name, events):
    provider = FakeProvider(events)
    assert statuses(fetch([fixture()], provider)) == {1: "identity_unresolved"}, name
    assert provider.odds_requests == []


@pytest.mark.parametrize("first,second", [
    (("Dundee", "Hibernian"), ("Dundee United", "Hibernian")),
    # The only same-day pair in three years of fixtures whose names both cross.
    (("FC Tokyo", "Gamba Osaka"), ("Tokyo Verdy", "Cerezo Osaka")),
])
def test_similar_club_names_claimed_twice_are_refused(first, second):
    # Name scoring gives shortened and full club names the same exact score.
    provider = FakeProvider([event(home=second[0], away=second[1])])
    result = fetch([fixture(1, *first), fixture(2, *second)], provider)
    assert set(statuses(result).values()) == {"identity_conflict"}
    assert provider.odds_requests == []


def test_failed_day_lookup_cannot_use_the_rule():
    result = fetch([fixture()], FakeProvider([event()], fail_day=True))
    assert result.error is not None
    assert result.moneyline_coverage == []


def test_day_lookup_can_reveal_a_second_event():
    provider = FakeProvider([event()], day=[event(), event(901, date="2027-01-10T21:00:00Z")])
    assert statuses(fetch([fixture()], provider)) == {1: "identity_conflict"}


def test_real_midnight_kickoff_uses_the_normal_rule():
    result = fetch([fixture()], FakeProvider([event(date="2027-01-10T00:00:00Z")]))
    row = result.moneyline_coverage[0]
    assert row["matching_status"] == "matched"
    assert "kickoff_rule" not in row


def test_announced_time_keeps_the_same_event_under_the_normal_rule():
    provider = FakeProvider([event()])
    row = fetch([fixture(start=datetime(2027, 1, 10, 18))], provider).moneyline_coverage[0]
    assert (row["matching_status"], row["event_id"]) == ("matched", 900)
    assert "kickoff_rule" not in row


def test_faster_lanes_select_the_same_event():
    # P1 and P2 do not attach a source kickoff.
    lane_fixture = fixture()
    del lane_fixture["source_match_starting_at"]
    row = fetch([lane_fixture], FakeProvider([event()])).moneyline_coverage[0]
    assert (row["matching_status"], row["event_id"]) == ("matched", 900)
    assert match_event_to_fixture(event(), [lane_fixture])["fixture_id"] == 1


def certified(rows, starts):
    now = datetime(2026, 12, 27, 13, 26, tzinfo=timezone.utc)
    ids = [row["fixture_id"] for row in rows]
    scope = {
        "source": "public.fixtures", "ok": True, "observed_at": (now - timedelta(minutes=1)).isoformat(),
        "p3_fixture_ids": ids, "canonical_p3_starting_at": starts,
        "missing_fixture_ids": [], "unresolved_kickoff_drift_ids": [], "unresolved_fixture_ids": [],
        "unresolved_placeholder_evidence_ids": [], "source_recovery_contract_version": 1,
        "source_fixture_count": len(ids), "final_source_fixture_count": len(ids),
        "initial_missing_fixture_ids": [], "canonical_initial_missing_starting_at": {},
        "recovered_missing_fixtures": [], "reconcile_request_count": 0,
        "provider_reconciled_count": 0, "reconcile_request_limit": 25,
    }
    report = {
        "priority": "p3", "generated_at": now.isoformat(), "identity_isolation_policy_version": POLICY_VERSION,
        "canonical_scope_sha256": scope_sha256(scope),
        "fixture_eligibility": {"eligible_fixture_ids": ids, "excluded": []},
        "moneyline_coverage": rows, "fixtures_in_scope": len(ids),
        "events_matched": sum(row["matching_status"] == "matched" for row in rows),
        "errors": [], "warnings": [], "coverage_gaps": [], "market_parse_gaps": [],
    }
    return report, scope, now


# The 15 fixtures that stopped P3 on 27 December 2026, with the provider's names.
REAL_CASES = [
    (19736706, "Rio Ave", "Moreirense", "Rio Ave FC", "Moreirense FC", "18:00"),
    (19736709, "Sporting Braga", "Porto", "SC Braga", "FC Porto", "20:30"),
    (19736710, "Arouca", "Benfica", "FC Arouca", "SL Benfica", "18:00"),
    (19736713, "Academico Viseu", "Casa Pia", "Academico de Viseu FC", "Casa Pia Lisbon", "18:00"),
    (19744902, "Tenerife", "Burgos", "Tenerife CD", "Burgos CF", "19:00"),
    (19744903, "Sporting Gijón", "Córdoba", "Sporting Gijon", "Cordoba CF", "19:00"),
    (19744904, "Sabadell", "Real Valladolid", "CE Sabadell FC", "Real Valladolid", "19:00"),
    (19744905, "Real Sociedad II", "Eldense", "Real Sociedad San Sebastian B", "Club Deportivo Eldense", "19:00"),
    (19744906, "Mallorca", "Real Oviedo", "RCD Mallorca", "Real Oviedo", "19:00"),
    (19744907, "Leganés", "SD Eibar", "CD Leganes", "SD Eibar", "19:00"),
    (19744908, "Ceuta", "Girona", "AD Ceuta", "Girona FC", "19:00"),
    (19744909, "Celta Fortuna", "Granada", "RC Celta Fortuna", "Granada CF", "19:00"),
    (19744910, "Castellón", "Cádiz", "CD Castellon", "Cadiz CF", "19:00"),
    (19744911, "Almería", "Las Palmas", "UD Almeria", "UD Las Palmas", "19:00"),
    (19744912, "Albacete", "FC Andorra", "Albacete Balompie", "FC Andorra", "19:00"),
]


def same_day_rows(cases=REAL_CASES):
    fixtures = [fixture(fixture_id, home, away) for fixture_id, home, away, *_ in cases]
    events = [event(fixture_id + 1, home, away, f"2027-01-10T{time}:00Z")
              for fixture_id, _, _, home, away, time in cases]
    return fetch(fixtures, FakeProvider(events)).moneyline_coverage


def test_the_fifteen_real_fixtures_certify_with_no_conflicts():
    rows = same_day_rows()
    assert {row["fixture_id"]: row["event_id"] for row in rows} == {case[0]: case[0] + 1 for case in REAL_CASES}
    starts = {str(row["fixture_id"]): "2027-01-10T00:00:00+00:00" for row in rows}
    report, scope, now = certified(rows, starts)
    assert certify(report, scope, now) == []
    assert event_dates_match_source(report, scope)
    assert classify_provider_evidence(19736706, {row["fixture_id"]: row for row in rows})[0] != "UPSTREAM_UNMATCHED"


@pytest.mark.parametrize("name,change,start", [
    ("rule not recorded", lambda row: row.pop("kickoff_rule"), "2027-01-10T00:00:00+00:00"),
    ("unknown rule", lambda row: row.update(kickoff_rule="anything"), "2027-01-10T00:00:00+00:00"),
    ("another day", lambda row: row["event"].update(date="2027-01-11T18:00:00Z"), "2027-01-10T00:00:00+00:00"),
    ("more than one candidate", lambda row: row["candidate_event_ids"].append(901), "2027-01-10T00:00:00+00:00"),
    ("kickoff is not midnight", lambda row: None, "2027-01-10T00:30:00+00:00"),
])
def test_later_checks_do_not_trust_the_recorded_rule_alone(name, change, start):
    rows = same_day_rows(REAL_CASES[:1])
    change(rows[0])
    report, scope, now = certified(rows, {"19736706": start})
    with pytest.raises(ValueError, match="wrong date"):
        certify(report, scope, now)
    assert not event_dates_match_source(report, scope), name


def test_rejected_report_is_kept_apart_from_the_reusable_report(tmp_path):
    report_path = tmp_path / "p3-report.json"
    report_path.write_text('{"good": true}')
    saved = write_rejected_report(report_path, {"moneyline_coverage": [{"fixture_id": 1}]}, "not isolated")
    assert saved == tmp_path / "p3-report.rejected.json"
    assert json.loads(saved.read_text()) == {
        "moneyline_coverage": [{"fixture_id": 1}], "rejected": True, "rejection_reason": "not isolated"}
    assert json.loads(report_path.read_text()) == {"good": True}
    write_rejected_report(report_path, {"moneyline_coverage": []}, "second")
    assert json.loads(saved.read_text())["rejection_reason"] == "second"
    assert sorted(path.name for path in tmp_path.iterdir()) == ["p3-report.json", "p3-report.rejected.json"]


def test_rejected_report_survives_the_wrapper_archiving_the_previous_one(tmp_path):
    report_path = tmp_path / "p3-report.json"
    report_path.write_text("{}")
    saved = write_rejected_report(report_path, {}, "not isolated")
    script = Path(__file__).resolve().parents[1] / "scripts/p3_report_handoff.py"
    subprocess.run([sys.executable, str(script), "--archive-failed", str(report_path)], check=True)
    assert saved.exists() and not report_path.exists()


def run_p3(tmp_path, monkeypatch, start, events):
    """Run the real P3 fetch command against a disposable SQLite file."""
    from sqlalchemy import create_engine
    from sqlalchemy.orm import sessionmaker
    from jxd.models import Base, Fixture, Team
    from scripts import sync_odds

    engine = create_engine(f"sqlite:///{tmp_path / 'odds.sqlite'}")
    Base.metadata.create_all(engine)
    session = sessionmaker(bind=engine)()
    names = ["Rio Ave", "Moreirense", "Arouca", "Benfica", "Porto", "Nacional"]
    session.add_all([Team(id=n + 1, name=name) for n, name in enumerate(names)])
    starts = {1: start, 2: start, 3: upcoming(20)}  # the third always has a normal event
    session.add_all([
        Fixture(id=fixture_id, league_id=462, starting_at=starts[fixture_id], status="NS", status_code="NS",
                home_team_id=home, away_team_id=away, extra={"placeholder": False})
        for fixture_id, home, away in [(1, 1, 2), (2, 3, 4), (3, 5, 6)]])
    session.commit()

    now = datetime.now(timezone.utc)
    _, scope, _ = certified([{"fixture_id": key, "matching_status": ""} for key in starts],
                            {str(key): value.isoformat() + "+00:00" for key, value in starts.items()})
    scope["observed_at"] = now.isoformat()
    (tmp_path / "scope.json").write_text(json.dumps(scope))
    monkeypatch.setattr(sync_odds, "get_engine", lambda: engine)
    monkeypatch.delenv("ODDS_PROVIDER_METRICS_DIR", raising=False)
    monkeypatch.setattr(sync_odds, "OddsApiClient", lambda *args, **kwargs: FakeProvider(events))
    monkeypatch.setattr(sys, "argv", [
        "sync_odds.py", "--leagues", "462", "--days-back", "0", "--days-forward", "14", "--priority", "p3",
        "--p3-source-scope-report", str(tmp_path / "scope.json"),
        "--stage-out", str(tmp_path / "p3.ndjson.gz"), "--report-out", str(tmp_path / "p3-report.json"),
        "--verification-out", str(tmp_path / "verification.json.gz"),
        "--unmatched-out", str(tmp_path / "unmatched.json")])
    sync_odds.main()


def upcoming(hour, day_offset=0):
    day = (datetime.now(timezone.utc) + timedelta(days=5 + day_offset)).date()
    return datetime(day.year, day.month, day.day, hour)


def provider_events(start):
    date = start.isoformat() + "Z"
    return [event(900, date=date), event(901, "FC Arouca", "SL Benfica", date),
            event(902, "FC Porto", "CD Nacional", upcoming(20).isoformat() + "Z")]


def test_p3_command_stages_two_unannounced_kickoffs(tmp_path, monkeypatch):
    run_p3(tmp_path, monkeypatch, upcoming(0), provider_events(upcoming(18)))
    report = json.loads((tmp_path / "p3-report.json").read_text())
    assert [row["matching_status"] for row in report["moneyline_coverage"]] == ["matched"] * 3
    assert report["identity_isolation_conflicts"] == []
    assert (tmp_path / "p3.ndjson.gz").exists()
    assert not (tmp_path / "p3-report.rejected.json").exists()


def test_p3_command_keeps_the_reasons_when_it_refuses_a_run(tmp_path, monkeypatch):
    # Announced times with events on the previous day: two genuine conflicts.
    with pytest.raises(SystemExit, match="identity isolation refused"):
        run_p3(tmp_path, monkeypatch, upcoming(15), provider_events(upcoming(14, day_offset=-1)))
    assert not (tmp_path / "p3-report.json").exists()
    assert not (tmp_path / "p3.ndjson.gz").exists()
    rejected = json.loads((tmp_path / "p3-report.rejected.json").read_text())
    assert "not isolated" in rejected["rejection_reason"]
    assert {row["fixture_id"]: row["matching_status"] for row in rejected["moneyline_coverage"]} == {
        1: "identity_conflict", 2: "identity_conflict", 3: "matched"}
