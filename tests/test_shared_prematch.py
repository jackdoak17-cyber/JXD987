"""Exercise the scheduled lanes at their real SQLite and provider boundaries."""
import gzip
import json
import sys
from datetime import datetime, timedelta

import pytest
from sqlalchemy import create_engine, text
from sqlalchemy.orm import Session

from jxd.models import Base, Fixture, Team
from scripts import sync_odds as sync
from tests.test_p3_same_day_kickoff import FakeProvider, event, fixture, fetch, statuses

START = datetime(2032, 1, 10)
PREVIOUS = "2032-01-09T23:00:00Z"
ON_DAY = "2032-01-10T18:00:00Z"


class Provider(FakeProvider):
    def __init__(self, events, **overrides):
        super().__init__(events)
        self.overrides = overrides

    def request(self, endpoint, params):
        result = super().request(endpoint, params)
        if endpoint == "odds/multi":
            for row in result:
                row.update(bookmakers={"Bet365": [{"name": "ML", "odds": [{"home": 2.5, "draw": 3, "away": 4}]}]})
                row.update(self.overrides)
        return result


@pytest.fixture
def db(tmp_path, monkeypatch):
    engine = create_engine(f"sqlite:///{tmp_path / 'source.sqlite'}")
    Base.metadata.create_all(engine)
    with Session(engine) as session:
        session.add_all(Team(id=i, name=name) for i, name in enumerate(
            ("Rio Ave", "Moreirense", "Porto", "Nacional", "Dundee", "Dundee United", "Hibernian"), 1))
        for i, home, away in [(1, 1, 2), (2, 3, 4), (3, 5, 7), (4, 6, 7)]:
            session.add(Fixture(id=i, league_id=462, starting_at=START if i < 3 else START+timedelta(days=6),
                                home_team_id = home, away_team_id = away, status = "NS", status_code = "NS", extra = {}))
        session.execute(text("""insert into odds_outcomes
            (fixture_id,bookmaker_id,market_key,selection_key,price_decimal)
            values (1,2,'moneyline','home',1.2)"""))
        session.commit()
    monkeypatch.setattr(sync, "get_engine", lambda: engine)
    monkeypatch.delenv("ODDS_PROVIDER_METRICS_DIR", raising=False)
    monkeypatch.delenv("ODDS_MARKET_ALLOWLIST", raising=False)
    return engine


def run(tmp_path, monkeypatch, lane, provider, hours=None):
    hours = hours if hours is not None else (1.5 if lane == "p1" else 10)
    monkeypatch.setattr(sync, "utc_now_naive", lambda: START-timedelta(hours=hours))
    monkeypatch.setattr(sync, "OddsApiClient", lambda **kwargs: provider)
    monkeypatch.setattr(sys, "argv", [
        "sync_odds.py", "--leagues", "462", "--days-back", "0", "--days-forward", "14",
        "--priority", lane, "--bookmakers", "Bet365", "--report-out", str(tmp_path/"report.json"),
        "--verification-out", str(tmp_path/"quotes.json.gz"), "--unmatched-out", str(tmp_path/"unmatched.json")])
    sync.main()
    report = json.loads((tmp_path/"report.json").read_text())
    return {row["fixture_id"]: row["matching_status"] for row in report["moneyline_coverage"]}


def prices(engine, fixture_id=1):
    with engine.connect() as conn:
        return conn.execute(text("select price_decimal from odds_outcomes where fixture_id=:id"),
                            {"id": fixture_id}).scalars().all()


def neighbour():
    return event(901, "FC Porto", "CD Nacional", "2032-01-10T00:00:00Z")


@pytest.mark.parametrize("lane", ["p1", "p2"])
def test_other_day_clears_prices_and_recovers_on_confirmed_date(db, tmp_path, monkeypatch, lane):
    provider = Provider([event(date=PREVIOUS), neighbour()])
    assert run(tmp_path, monkeypatch, lane, provider) == {1: "schedule_unconfirmed", 2: "matched"}
    assert provider.odds_requests == [901]
    assert prices(db) == []
    assert 2.5 in prices(db, 2)
    assert all(q["fixture_id"] != 1 for q in json.load(gzip.open(tmp_path/"quotes.json.gz"))["quotes"])
    assert run(tmp_path, monkeypatch, lane, Provider([event(date=ON_DAY), neighbour()]))[1] == "matched"
    assert 2.5 in prices(db)


@pytest.mark.parametrize("lane", ["p1", "p2"])
@pytest.mark.parametrize("status", ["live", "finished", "cancelled", None])
def test_unsafe_event_withholds_only_its_own_prices(db, tmp_path, monkeypatch, lane, status):
    provider = Provider([event(date="2032-01-10T00:15:00Z", status=status), neighbour()])
    result = run(tmp_path, monkeypatch, lane, provider)
    assert result[1] != "matched" and result[2] == "matched"
    assert provider.odds_requests == [901]
    assert not prices(db) and prices(db, 2)


def test_p2_overlap_never_writes_or_verifies_unsafe_quotes(db, tmp_path, monkeypatch):
    for hours in (1, 26):
        provider = Provider([event(date=PREVIOUS), neighbour()])
        run(tmp_path, monkeypatch, "p2", provider, hours)
        assert provider.odds_requests == [901]
        assert prices(db) == [1.2] and not prices(db, 2)


@pytest.mark.parametrize("change", [{"status": "live"}, {"date": PREVIOUS}, {"home": "Another club"}])
def test_changed_quote_payload_is_discarded(db, tmp_path, monkeypatch, change):
    provider = Provider([event(date=ON_DAY), neighbour()], **change)
    run(tmp_path, monkeypatch, "p1", provider)
    assert not prices(db)
    assert json.load(gzip.open(tmp_path/"quotes.json.gz"))["quotes"] == []


@pytest.mark.parametrize("case", ["rival", "ambiguous", "expired", "scored", "live_source", "half_time", "provider_scores"])
@pytest.mark.parametrize("lane", ["p1", "p2", "p3"])
def test_identical_safety_veto_for_every_lane(lane, case, monkeypatch):
    start = START+timedelta(hours=2)
    monkeypatch.setattr(sync, "utc_now_naive", lambda: START)
    source = fixture(start=start, _prematch_lane=lane)
    events = [event(date="2032-01-10T02:00:00Z")]
    if case == "rival":
        source = fixture(home="Dundee", away="Hibernian", start=start, _prematch_lane=lane,
                       league_team_names = ["Dundee", "Dundee United", "Hibernian"])
        events[0].update(home="Dundee United", away="Hibernian")
    elif case == "ambiguous":
        events.append(event(901, date="2032-01-10T03:00:00Z"))
    elif case == "expired":
        events[0].update(date="2032-01-10T00:00:00Z")
    elif case == "scored":
        source["home_score"] = 0
    elif case == "live_source":
        source["status_code"] = "LIVE"
    elif case == "half_time":
        source["away_ht_score"] = 0
    else:
        source["has_provider_scores"] = True
    provider = Provider(events)
    result = fetch([source], provider)
    assert result.error is None and not provider.odds_requests and not result.odds_records
    assert statuses(result) == {1: "prematch_withheld"}
    assert sync.league_coverage_gap(result) is None
    from tests.test_p3_same_day_kickoff import certified
    from scripts.p3_identity_isolation import certify, schedule_holds
    report, scope, now = certified(result.moneyline_coverage, {"1": start.isoformat()+"Z"})
    assert certify(report, scope, now) == []
    assert schedule_holds(report, scope)[0]["unsafe_event"] is True


def test_empty_provider_feed_is_not_a_withdrawal(db, tmp_path, monkeypatch):
    with pytest.raises(SystemExit, match = "coverage"):
        run(tmp_path, monkeypatch, "p1", Provider([]))
    assert prices(db) == [1.2]


def test_real_midnight_and_earlier_announced_match_are_preserved(db, tmp_path, monkeypatch):
    with db.begin() as connection:
        connection.execute(text("update fixtures set starting_at='2032-01-10 00:30:00' where id=1"))
    assert run(tmp_path, monkeypatch, "p1", Provider([event(date=PREVIOUS), neighbour()])) == {1: "matched", 2: "matched"}
    assert 2.5 in prices(db) and 2.5 in prices(db, 2)


def test_duplicate_local_pair_does_not_award_the_first_fixture_the_prices(monkeypatch):
    monkeypatch.setattr(sync, "utc_now_naive", lambda: START - timedelta(hours=1))
    fixtures = [fixture(i, start=START, _prematch_lane="p1") for i in (1, 2)]
    provider = Provider([event(date="2032-01-10T00:00:00Z")])
    result = fetch(fixtures, provider)
    assert statuses(result) == {1: "prematch_withheld", 2: "prematch_withheld"}
    assert provider.odds_requests == []


@pytest.mark.parametrize("missing", ["status", "candidate_event_ids"])
def test_reuse_demands_explicit_pending_and_unique_evidence(missing):
    from tests.test_p3_identity_isolation import evidence
    from scripts.p3_identity_isolation import certify
    from scripts.p3_stage_fixture_eligibility import event_dates_match_source
    report, scope, now = evidence()
    report["identity_isolation_conflicts"] = certify(report, scope, now)
    assert event_dates_match_source(report, scope)
    row = report["moneyline_coverage"][1]
    (row["event"] if missing == "status" else row).pop(missing, None)
    with pytest.raises(ValueError):
        certify(report, scope, now)
    assert not event_dates_match_source(report, scope)


def test_p1_does_not_remove_the_record_for_a_finished_fixture(db, tmp_path, monkeypatch):
    with db.begin() as conn:
        conn.execute(text("update fixtures set status='FT',status_code='FT',home_score=1,away_score=0 where id=1"))
    provider = Provider([event(date="2032-01-10T00:00:00Z", status="finished"), neighbour()])
    run(tmp_path, monkeypatch, "p1", provider)
    assert provider.odds_requests == [901]
    assert prices(db) == [1.2]


@pytest.mark.parametrize("lane", ["p1", "p2"])
def test_held_event_beside_valid_day_gap(db, tmp_path, monkeypatch, lane):
    result = run(tmp_path, monkeypatch, lane, Provider([event(date="2032-01-10T00:00:00Z", status="live")]))
    assert result == {1: "prematch_withheld", 2: "provider_gap"}
    rows = json.loads((tmp_path/"report.json").read_text())["moneyline_coverage"]
    assert rows[1]["provider_gap_reason"] == "no_matching_event_for_fixture_date"
    assert not prices(db)


@pytest.mark.parametrize("lane", ["p1", "p2"])
def test_only_match_moved_four_hours(db, tmp_path, monkeypatch, lane):
    with db.begin() as conn:
        conn.execute(text("delete from fixtures where id=2"))
        conn.execute(text("update fixtures set starting_at='2032-01-10 00:15:00' where id=1"))
    result = run(tmp_path, monkeypatch, lane, Provider([event(date="2032-01-10T04:15:00Z")]))
    assert result == {1: "identity_conflict"}
    assert not prices(db)


@pytest.mark.parametrize("boundary", ["events", "odds/multi"])
def test_p1_kickoff_during_request_preserves_previous_prices(db, tmp_path, monkeypatch, boundary):
    class CrossingProvider(Provider):
        def request(self, endpoint, params):
            rows = super().request(endpoint, params)
            if endpoint == boundary:
                monkeypatch.setattr(sync, "utc_now_naive", lambda: START)
            return rows

    provider = CrossingProvider([event(date="2032-01-10T00:00:00Z"), neighbour()])
    result = run(tmp_path, monkeypatch, "p1", provider)
    assert result[1] == "prematch_withheld"
    assert prices(db) == [1.2]
    assert not json.load(gzip.open(tmp_path/"quotes.json.gz"))["quotes"]
