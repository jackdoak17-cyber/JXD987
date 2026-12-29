from __future__ import annotations

import json
import hashlib
import os
import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import patch

from sqlalchemy import select

from jxd.db import get_engine, get_session
from jxd.models import Base, Fixture, OddsOutcome
from scripts.sync_odds import (
    DEFAULT_MARKET_ALLOWLIST, ODDS_STAGE_SCHEMA_VERSION, OddsStageWriter, apply_odds_stage, available_markets, complete_book_snapshot,
    invalid_price_markets, market_over_under_rows, load_excluded_league_ids, load_league_map, replace_snapshot,
)
from scripts import odds_delivery_quote_verification as delivery, odds_quote_verification as evidence
from scripts.p3_identity_isolation import POLICY_VERSION as P3_ISOLATION_POLICY_VERSION


class OddsStageTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temp_dir = tempfile.TemporaryDirectory()
        self.db_path = Path(self.temp_dir.name) / "jxd.sqlite"
        self.env = patch.dict(
            os.environ,
            {"JXD_DB_PATH": str(self.db_path), "JXD_DB_URL": ""},
            clear=False,
        )
        self.kickoffs = {}
        self.env.start()
        self.engine = get_engine()
        Base.metadata.create_all(self.engine)

    def tearDown(self) -> None:
        self.engine.dispose()
        self.env.stop()
        self.temp_dir.cleanup()

    @staticmethod
    def row(fixture_id: int, price: float) -> dict[str, object]:
        return {
            "fixture_id": fixture_id,
            "bookmaker_id": 2,
            "market_key": "player_shots",
            "selection_key": "over",
            "participant_type": "player",
            "participant_id": 99,
            "line": 1.5,
            "price_decimal": price,
            "price_american": 120,
            "last_updated_at": datetime.now(timezone.utc).replace(tzinfo=None),
        }

    def add_fixture(self, fixture_id: int, hours_from_now: int) -> None:
        session = get_session(self.engine)
        self.kickoffs[fixture_id] = datetime.now(timezone.utc).replace(tzinfo=None) + timedelta(hours=hours_from_now)
        session.add(
            Fixture(
                id=fixture_id,
                league_id=8,
                home_team_id=101, away_team_id=202,
                starting_at=self.kickoffs[fixture_id],
            )
        )
        session.commit()
        session.close()

    def prices(self, fixture_id: int) -> list[float]:
        session = get_session(self.engine)
        values = session.execute(
            select(OddsOutcome.price_decimal).where(OddsOutcome.fixture_id == fixture_id)
        ).scalars().all()
        session.close()
        return [float(value) for value in values]

    def test_delayed_mixed_stage_cannot_restore_changed_or_withdrawn_prices(self):
        stage = Path(self.temp_dir.name) / "delayed.ndjson.gz"
        writer = OddsStageWriter(stage, priority="p3", calendar_history=False)
        for fixture in (21, 22, 23):
            self.add_fixture(fixture, 25)
            writer.write_operation(fixture_id=fixture, teams=(101, 202), kickoff=self.kickoffs[fixture], bookmaker_id=2,
                                   market_keys=["player_shots"], rows=[self.row(fixture, 1.667)])
        writer.complete()
        session = get_session(self.engine)
        request = datetime.now(timezone.utc).isoformat(timespec="microseconds")
        for fixture, rows in [(21, [self.row(21, 1.666)]), (22, [])]:
            self.assertTrue(replace_snapshot(session, fixture, 2, ["player_shots"], rows, request))
        session.commit()
        session.close()
        self.assertEqual(apply_odds_stage(stage, 60)["operations_applied"], 1)
        self.assertEqual(self.prices(21), [1.666])
        self.assertEqual(self.prices(22), [])
        self.assertEqual(self.prices(23), [1.667])

    def test_only_accepted_request_can_verify_an_identical_price(self):
        self.add_fixture(42, 25)
        session = get_session(self.engine)
        row = self.row(42, 1.30)
        now = datetime.now(timezone.utc)
        requests = [(now - timedelta(minutes=n)).isoformat(timespec="microseconds") for n in [2, 1]]
        for request in requests:
            self.assertTrue(replace_snapshot(session, 42, 2, ["player_shots"], [row], request))
        session.commit()
        session.close()
        quotes = [dict(evidence.observation_from_row(row, now.isoformat()), requested_at=r) for r in requests]
        for reader in (delivery, evidence):
            self.assertEqual(reader.current_customer_quotes(self.db_path, quotes, [8]), [quotes[1]])

    def test_changed_price_with_regressing_revision_waits_for_confirmation(self):
        self.add_fixture(49, 25)
        row = self.row(49, 1.83)
        session = get_session(self.engine)
        for price, expected in [(1.83, [1.83]), (1.83, [1.83]), (1.80, []), (1.80, [1.80])]:
            row["price_decimal"] = price
            row["last_updated_at"] -= timedelta(minutes=1)
            replace_snapshot(session, 49, 2, ["player_shots"], [row], datetime.now(timezone.utc).isoformat())
            session.commit()
            self.assertEqual(self.prices(49), expected)
        session.close()

    def test_malformed_or_partial_responses_cannot_replace(self):
        for event in ({}, {"bookmakers": None}, {"partial": True, "bookmakers": {}},
                      {"bookmakers": {"Bet365": [{}]}}, {"bookmakers": {"Bet365": None}}):
            self.assertFalse(complete_book_snapshot(event))
        for invalid in ({"partial": True}, {"complete": False}, {"error": "incomplete"}):
            quote = {"home": "2.1", "draw": "3.4", "away": "bad", **invalid}
            self.assertFalse(complete_book_snapshot({"bookmakers": {"Bet365": [{"name": "ML", "odds": [quote]}]}}))
        self.assertTrue(complete_book_snapshot({"bookmakers": {}}))

    def test_price_validation_allows_one_sided_offers_and_holds_only_invalid_markets(self):
        market = {"name": "Player Shots", "odds": [{"label": "Player", "hdp": "0.5", "over": "1.8"}]}
        self.assertEqual(invalid_price_markets([market], DEFAULT_MARKET_ALLOWLIST), set())
        compact = {"name": "Totals", "odds": [{"over_2.5": "2.4"}]}
        self.assertEqual(invalid_price_markets([compact], DEFAULT_MARKET_ALLOWLIST), set())
        for value in ("invalid", "-1", "0.99", "nan", "501", None):
            invalid = {"name": "Totals", "odds": [{"hdp": "2.5", "over": "1.9", "under": value}]}
            self.assertEqual(invalid_price_markets([market, invalid], DEFAULT_MARKET_ALLOWLIST),
                             {"goals_over_under"})

    def test_paired_totals_keep_real_side_and_reject_non_offer(self):
        pairs = [{"hdp": 0.5, "over": "1.00", "under": "17.00"},
                 {"hdp": 2.5, "over": "1.9", "under": "1.9"},
                 {"hdp": 7.5, "over": "41.00", "under": "1.0"}]
        totals = {"name": "Totals", "odds": pairs}
        self.assertEqual(invalid_price_markets([totals], DEFAULT_MARKET_ALLOWLIST), set())
        rows = market_over_under_rows(1, 4, "goals_over_under", pairs, None, None, None)
        self.assertEqual([(r["line"], r["selection_key"], r["price_decimal"]) for r in rows],
                         [(0.5, "under", 17), (2.5, "over", 1.9), (2.5, "under", 1.9), (7.5, "over", 41)])
        for bad in ({"hdp": 2.5, "over": "1.0"}, {"hdp": 2.5, "over": "1.0", "under": 1},
                    {"hdp": 2.5, "over": "1.0", "under": None}):
            self.assertEqual(invalid_price_markets([dict(totals, odds=[bad])], DEFAULT_MARKET_ALLOWLIST),
                             {"goals_over_under"})

    def test_withdrawals_include_last_selection_and_whole_book(self):
        market = {"name": "ML", "odds": [{"price": 1.5}, {"price": 1.8, "suspended": True}]}
        self.assertEqual(available_markets([market])[0]["odds"], [{"price": 1.5}])
        self.assertEqual(available_markets([dict(market, status="closed")]), [])
        self.assertEqual(available_markets([dict(market, odds=[{"active": False}])]), [])

    def test_staged_quote_requires_both_original_teams(self):
        stage = Path(self.temp_dir.name) / "changed-teams.ndjson.gz"
        writer = OddsStageWriter(stage, priority="p3", calendar_history=False)
        for fixture in (32, 33, 34):
            self.add_fixture(fixture, 48)
            writer.write_operation(
                fixture_id=fixture, teams=(101, 202), kickoff=self.kickoffs[fixture],
                bookmaker_id=2, market_keys=["player_shots"], rows=[self.row(fixture, 1.4)],
            )
        writer.complete()
        with get_session(self.engine) as session:
            session.get(Fixture, 32).home_team_id = 303
            session.get(Fixture, 33).away_team_id = 303
            session.commit()
        self.assertEqual(apply_odds_stage(stage, 60)["operations_applied"], 1)
        self.assertEqual([self.prices(f) for f in (32, 33, 34)], [[], [], [1.4]])

    def test_staged_quote_cannot_cross_kickoff_change(self):
        self.add_fixture(31, 48)
        stage = Path(self.temp_dir.name) / "rescheduled.ndjson.gz"
        writer = OddsStageWriter(stage, priority="p3", calendar_history=False)
        writer.write_operation(fixture_id=31, teams=(101, 202), bookmaker_id=2, market_keys=["player_shots"],
                               kickoff=datetime.now() + timedelta(hours=30), rows=[self.row(31, 1.4)])
        writer.complete()
        self.assertEqual(apply_odds_stage(stage, 60)["operations_applied"], 0)
        self.assertEqual(self.prices(31), [])

    def test_player_identity_conflict_withholds_only_the_ambiguous_line(self):
        self.add_fixture(30, 25)
        session = get_session(self.engine)
        one = self.row(30, 1.3)
        rows = [one, dict(one, selection_key="other_alias", price_decimal=1.5), dict(one, line=2.5, price_decimal=2.3)]
        replace_snapshot(session, 30, 2, ["player_shots"], rows, datetime.now(timezone.utc).isoformat())
        session.commit()
        self.assertEqual(self.prices(30), [2.3])
        session.close()

    def test_all_configured_leagues_books_and_markets(self):
        leagues = load_league_map(Path("config/odds_api_leagues.json")).keys() - load_excluded_league_ids()
        self.assertEqual(len(leagues), 24)
        self.assertEqual(DEFAULT_MARKET_ALLOWLIST, delivery.CUSTOMER_MARKETS)
        session = get_session(self.engine)
        for league in leagues:
            session.add(Fixture(id=league, league_id=league, starting_at=datetime.now() + timedelta(days=1)))
        session.commit()
        for league in leagues:
            for book in [2, 4, 5, 8]:
                rows = [dict(self.row(league, 1.666), bookmaker_id=book, market_key=market)
                        for market in DEFAULT_MARKET_ALLOWLIST]
                stamp = datetime.now(timezone.utc).isoformat()
                self.assertTrue(replace_snapshot(session, league, book, DEFAULT_MARKET_ALLOWLIST, rows, stamp))
                self.assertFalse(replace_snapshot(session, league, book, DEFAULT_MARKET_ALLOWLIST, [], stamp))
        session.commit()
        self.assertEqual(session.query(OddsOutcome).count(), 2016)
        session.close()

    def test_complete_stage_applies_idempotently(self) -> None:
        self.add_fixture(1001, 48)
        stage = Path(self.temp_dir.name) / "p3.ndjson.gz"
        writer = OddsStageWriter(stage, priority="p3", calendar_history=False)
        writer.write_operation(
            fixture_id=1001, teams=(101, 202), kickoff=self.kickoffs[1001],
            bookmaker_id=2,
            market_keys=["player_shots"],
            rows=[self.row(1001, 2.2)],
        )
        writer.complete()

        first = apply_odds_stage(stage, 60)
        second = apply_odds_stage(stage, 60)

        self.assertEqual(first["operations_applied"], 1)
        self.assertEqual(second["operations_applied"], 0)
        self.assertEqual(self.prices(1001), [2.2])

    def test_delete_only_stage_removes_quotes_rejected_by_new_parser(self) -> None:
        self.add_fixture(1005, 12)
        seed = Path(self.temp_dir.name) / "seed.ndjson.gz"
        seed_writer = OddsStageWriter(seed, priority="p2", calendar_history=False)
        seed_writer.write_operation(
            fixture_id=1005, teams=(101, 202), kickoff=self.kickoffs[1005],
            bookmaker_id=2,
            market_keys=["player_shots"],
            rows=[self.row(1005, 15.0)],
        )
        seed_writer.complete()
        apply_odds_stage(seed, 60)
        self.assertEqual(self.prices(1005), [15.0])

        cleanup = Path(self.temp_dir.name) / "cleanup.ndjson.gz"
        cleanup_writer = OddsStageWriter(cleanup, priority="p2", calendar_history=False)
        cleanup_writer.write_operation(
            fixture_id=1005, teams=(101, 202), kickoff=self.kickoffs[1005],
            bookmaker_id=2,
            market_keys=["player_shots"],
            rows=[],
        )
        cleanup_writer.complete()

        result = apply_odds_stage(cleanup, 60)

        self.assertEqual(result["operations_applied"], 1)
        self.assertEqual(self.prices(1005), [])

    def test_incomplete_stage_rolls_back_every_operation(self) -> None:
        self.add_fixture(1002, 48)
        stage = Path(self.temp_dir.name) / "incomplete.ndjson"
        stage.write_text(
            "\n".join(
                [
                    json.dumps(
                        {
                            "type": "header",
                            "schema_version": ODDS_STAGE_SCHEMA_VERSION,
                            "generated_at": datetime.now(timezone.utc).isoformat(),
                            "priority": "p3",
                            "identity_isolation_policy_version": P3_ISOLATION_POLICY_VERSION,
                            "calendar_history": False,
                        }
                    ),
                    json.dumps(
                        {
                            "type": "operation",
                            "requested_at": datetime.now(timezone.utc).isoformat(),
                            "fixture_id": 1002,
                            "teams": [101, 202],
                            "kickoff": self.kickoffs[1002].isoformat(),
                            "bookmaker_id": 2,
                            "market_keys": ["player_shots"],
                            "rows": [self.row(1002, 2.4)],
                        },
                        default=str,
                    ),
                ]
            ),
            encoding="utf-8",
        )
        stage.with_name(f"{stage.name}.sha256").write_text(
            f"{hashlib.sha256(stage.read_bytes()).hexdigest()}  {stage.name}\n",
            encoding="utf-8",
        )

        with self.assertRaisesRegex(SystemExit, "stage is incomplete"):
            apply_odds_stage(stage, 60)

        self.assertEqual(self.prices(1002), [])

    def test_p3_stage_cannot_overwrite_a_fixture_now_owned_by_p1(self) -> None:
        self.add_fixture(1003, 2)
        stage = Path(self.temp_dir.name) / "p3.ndjson.gz"
        writer = OddsStageWriter(stage, priority="p3", calendar_history=False)
        writer.write_operation(
            fixture_id=1003, teams=(101, 202), kickoff=self.kickoffs[1003],
            bookmaker_id=2,
            market_keys=["player_shots"],
            rows=[self.row(1003, 2.6)],
        )
        writer.complete()

        result = apply_odds_stage(stage, 60)

        self.assertEqual(result["operations_applied"], 0)
        self.assertEqual(result["operations_skipped_out_of_scope"], 1)
        self.assertEqual(self.prices(1003), [])

    def test_modified_stage_is_rejected_before_database_changes(self) -> None:
        self.add_fixture(1004, 48)
        stage = Path(self.temp_dir.name) / "p3.ndjson.gz"
        writer = OddsStageWriter(stage, priority="p3", calendar_history=False)
        writer.write_operation(
            fixture_id=1004, teams=(101, 202), kickoff=self.kickoffs[1004],
            bookmaker_id=2,
            market_keys=["player_shots"],
            rows=[self.row(1004, 2.8)],
        )
        writer.complete()
        stage.write_bytes(stage.read_bytes() + b"modified")

        with self.assertRaisesRegex(SystemExit, "checksum does not match"):
            apply_odds_stage(stage, 60)

        self.assertEqual(self.prices(1004), [])

    def test_p3_identity_exclusion_removes_only_conflicted_fixture(self) -> None:
        self.add_fixture(1006, 48)
        self.add_fixture(1007, 48)
        seed = Path(self.temp_dir.name) / "seed.ndjson.gz"
        writer = OddsStageWriter(seed, priority="p3", calendar_history=False)
        writer.write_operation(fixture_id=1006, teams=(101, 202), kickoff=self.kickoffs[1006], bookmaker_id=2, market_keys=["player_shots"], rows=[self.row(1006, 2.2)])
        writer.write_operation(fixture_id=1007, teams=(101, 202), kickoff=self.kickoffs[1007], bookmaker_id=2, market_keys=["player_shots"], rows=[self.row(1007, 2.4)])
        writer.complete()
        apply_odds_stage(seed, 60)

        stage = Path(self.temp_dir.name) / "isolated.ndjson.gz"
        writer = OddsStageWriter(stage, priority="p3", calendar_history=False)
        writer.write_identity_exclusion(1006)
        writer.complete()
        result = apply_odds_stage(stage, 60)
        self.assertEqual(result["operations_applied"], 1)
        self.assertEqual(self.prices(1006), [])
        self.assertEqual(self.prices(1007), [2.4])


if __name__ == "__main__":
    unittest.main()
