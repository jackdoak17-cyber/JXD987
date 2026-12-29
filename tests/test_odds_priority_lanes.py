import unittest
from pathlib import Path
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import patch

from sqlalchemy import create_engine, text
from scripts import sync_odds

from scripts.sync_odds import (
    filter_fixtures_by_priority,
    fixture_priority_bucket,
    fixture_priority_in_scope,
)


class OddsPriorityLaneTests(unittest.TestCase):
    def setUp(self) -> None:
        self.now = datetime(2026, 9, 8, 18, 0, 0)

    def test_all_lanes_use_the_configured_bookmakers(self):
        for name in ("run_p1", "run_p2", "run_odds_p3"):
            wrapper = Path(f"scripts/vps/{name}.sh").read_text()
            self.assertIn("${ODDS_BOOKMAKERS:-$(odds_bookmaker_csv)}", wrapper)

    def test_single_writer_ownership_boundaries_are_unchanged(self) -> None:
        self.assertEqual(fixture_priority_bucket(self.now + timedelta(hours=2), self.now), "p1")
        self.assertEqual(fixture_priority_bucket(self.now + timedelta(hours=24), self.now), "p2")
        self.assertEqual(fixture_priority_bucket(self.now + timedelta(hours=25), self.now), "p3")

    def test_p2_observes_p1_window(self) -> None:
        kickoff = self.now + timedelta(minutes=30)
        self.assertTrue(fixture_priority_in_scope(kickoff, self.now, "p1"))
        self.assertTrue(fixture_priority_in_scope(kickoff, self.now, "p2"))

    def test_p2_overlaps_p3(self) -> None:
        kickoff = self.now + timedelta(hours=26, minutes=59)
        self.assertEqual(fixture_priority_bucket(kickoff, self.now), "p3")
        self.assertTrue(fixture_priority_in_scope(kickoff, self.now, "p2"))
        self.assertTrue(fixture_priority_in_scope(kickoff, self.now, "p3"))

    def test_overlap_is_eligible_for_ordered_publication(self) -> None:
        fixtures = [{"starting_at": datetime.now() + timedelta(hours=25)}]
        filtered = filter_fixtures_by_priority(fixtures, "p2")
        self.assertEqual(len(filtered), 1)
        self.assertTrue(filtered[0]["_priority_write_owned"])

    def test_overlap_is_bounded(self) -> None:
        for lane, minutes in [("p1", 195), ("p2", 1770)]:
            edge = self.now + timedelta(minutes=minutes)
            self.assertTrue(fixture_priority_in_scope(edge, self.now, lane))
            self.assertFalse(fixture_priority_in_scope(edge + timedelta(seconds=1), self.now, lane))
            early = {"starting_at": datetime.now() + timedelta(minutes=minutes - 1)}
            self.assertTrue(filter_fixtures_by_priority([early], lane)[0]["_priority_write_owned"])
        kickoff = self.now + timedelta(minutes=1770, seconds=1)
        self.assertFalse(fixture_priority_in_scope(kickoff, self.now, "p2"))
        self.assertTrue(fixture_priority_in_scope(kickoff, self.now, "p3"))

    def test_overlap_and_historical_fallback_preserve_last_complete_book(self):
        engine = create_engine("sqlite:///:memory:")
        self.addCleanup(engine.dispose)
        kickoff = datetime.now(timezone.utc).replace(tzinfo=None) + timedelta(minutes=10)
        fixture = dict(fixture_id=17, league_id=8, starting_at=kickoff, home_team_id=101,
                       away_team_id=202, home_alias=sync_odds.team_aliases("Home FC"),
                       away_alias=sync_odds.team_aliases("Away FC"))
        event = dict(id=8001, home="Home FC", away="Away FC", date=kickoff.isoformat()+"Z", status="prematch")
        prices = dict(home="2.1", draw="3.4", away="3.2")
        payload = {"id": 8001, "bookmakers": {"Bet365": [{"name": "ML", "odds": [prices]}]}}

        def fetch(endpoint, params):
            return {"events": [event], "odds/multi": [payload], "historical/odds": payload}[endpoint]

        args = ["sync_odds.py", "--leagues", "8", "--priority", "p1", "--bookmakers", "Bet365"]
        with patch.object(sync_odds, "get_engine", return_value=engine), \
                patch.object(sync_odds, "load_fixtures", return_value=[fixture]), \
                patch.object(sync_odds, "load_league_map", return_value={8: ["league"]}), \
                patch.object(sync_odds, "OddsApiClient") as client, patch("sys.argv", args):
            client.return_value.request.side_effect = fetch
            client.return_value.stats = SimpleNamespace(total_calls=0, calls_by_endpoint={}, api_time_seconds=0,
                                                         rate_limit_hits=0, rate_limit_sleeps=0, last_rate_limit=None)
            sync_odds.main()
            with engine.connect() as db:
                stored = db.execute(text("select count(*) from odds_outcomes")).scalar()
                original = db.execute(text("select requested_at from odds_snapshot_clock")).scalar()
            self.assertEqual(stored, 3)
            for lane, status, away in [
                ("p2", "prematch", "bad"), ("p2", "prematch", "-1"),
                ("p1", "finished", "3.5"), ("p2", "finished", "3.5"),
            ]:
                args[4], event["status"], prices["away"] = lane, status, away
                sync_odds.main()
                with engine.connect() as db:
                    self.assertEqual(db.execute(text("select count(*) from odds_outcomes")).scalar(), 3)
                    self.assertEqual(db.execute(text("select requested_at from odds_snapshot_clock")).scalar(), original)

            event["status"] = "prematch"
            prices["away"] = "3.2"
            markets = payload["bookmakers"]["Bet365"]
            btts = dict(yes="1.5", no="2.5")
            total = dict(hdp="2.5", over="2.0", under="1.9")
            markets.extend([dict(name="BTTS", odds=[btts]), dict(name="Totals", odds=[total])])
            sync_odds.main()
            btts["no"], total["under"], prices["away"] = "bad", "bad", "3.5"
            sync_odds.main()
            with engine.connect() as db:
                actual = sorted(db.execute(text("select price_decimal from odds_outcomes")).scalars())
                self.assertEqual(actual, [1.5, 1.9, 2.0, 2.1, 2.5, 3.4, 3.5])

            markets[0]["status"] = "suspended"
            sync_odds.main()
            with engine.connect() as db:
                actual = sorted(db.execute(text("select price_decimal from odds_outcomes")).scalars())
                self.assertEqual(actual, [1.5, 1.9, 2.0, 2.5])

    def test_past_fixture_is_not_in_live_lane(self) -> None:
        kickoff = self.now - timedelta(seconds=1)
        self.assertFalse(fixture_priority_in_scope(kickoff, self.now, "p1"))
        self.assertFalse(fixture_priority_in_scope(kickoff, self.now, "p2"))
        self.assertFalse(fixture_priority_in_scope(kickoff, self.now, "p3"))


if __name__ == "__main__":
    unittest.main()
