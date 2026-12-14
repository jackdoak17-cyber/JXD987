from __future__ import annotations

import json
import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

from scripts.sync_odds import (
    DEFAULT_BOOKMAKERS,
    attach_p3_source_kickoffs,
    select_p3_source_fixtures,
    ambiguous_shortened_player_names,
    canonicalize_bookmakers,
    fixture_window_bounds,
    fetch_league_odds_payload,
    inspect_upstream_moneyline,
    is_ambiguous_provider_player_label,
    ambiguous_numbered_player_names,
    authoritative_replacement_market_keys,
    load_fixture_moneyline_completeness,
    load_default_bookmakers,
    match_event_to_fixture,
    market_parse_gap_keys,
    normalize_bookmaker_key,
    observed_canonical_market_keys,
    offer_book_evidence,
    parse_double_chance_rows,
    parse_markets_for_fixture_extended,
    parse_player_market_rows,
    refresh_settled_history_fixtures,
    resolve_player_id,
    resolve_market_key,
    should_enforce_market_parse_canary,
    team_aliases,
)
from scripts.validate_moneyline_coverage import classify_provider_evidence


def build_fixture(
    fixture_id: int,
    home_name: str,
    away_name: str,
    starting_at: datetime,
) -> dict[str, object]:
    return {
        "fixture_id": fixture_id,
        "league_id": 0,
        "starting_at": starting_at,
        "home_alias": team_aliases(home_name),
        "away_alias": team_aliases(away_name),
        "has_moneyline_odds": False,
    }


def build_event(home_name: str, away_name: str, date_iso: str) -> dict[str, object]:
    return {
        "home": home_name,
        "away": away_name,
        "date": date_iso,
    }


class MatchEventToFixtureRegressionTests(unittest.TestCase):
    def test_p3_uses_canonical_scope_when_local_spool_has_extra_fixture(self) -> None:
        now = datetime(2026, 12, 14, 9, 24, tzinfo=timezone.utc)
        scope = {"source": "public.fixtures", "observed_at": now.isoformat(),
                 "p3_fixture_ids": [42],
                 "canonical_p3_starting_at": {"42": "2026-12-20T15:30:00+00:00"}}
        canonical = build_fixture(42, "FC Thun", "FC Sion", datetime(2026, 12, 20, 13))
        local_only = build_fixture(43, "Other", "Fixture", datetime(2026, 12, 20, 13))
        selected = select_p3_source_fixtures([canonical, local_only], scope, now)
        self.assertEqual([fixture["fixture_id"] for fixture in selected], [42])
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "scope.json"
            path.write_text(json.dumps(scope))
            attach_p3_source_kickoffs(selected, path, now)
        self.assertEqual(canonical["source_match_starting_at"], datetime(2026, 12, 20, 15, 30))
        with self.assertRaisesRegex(ValueError, "missing canonical fixtures: \\[42\\]"):
            select_p3_source_fixtures([local_only], scope, now)

    def test_p3_source_scope_requires_fresh_complete_tz_aware_kickoffs(self) -> None:
        fixture = build_fixture(42, "FC Thun", "FC Sion", datetime(2026, 12, 20, 13))
        now = datetime(2026, 12, 12, 13, 24, tzinfo=timezone.utc)
        scope = {"source": "public.fixtures", "observed_at": now.isoformat(),
                 "p3_fixture_ids": [42], "canonical_p3_starting_at": {"42": "2026-12-20T15:30:00+00:00"}}
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "scope.json"
            path.write_text(json.dumps(scope))
            attach_p3_source_kickoffs([fixture], path, now)
            self.assertEqual(fixture["source_match_starting_at"], datetime(2026, 12, 20, 15, 30))
            scope["observed_at"] = (now - timedelta(minutes=31)).isoformat()
            path.write_text(json.dumps(scope))
            with self.assertRaisesRegex(ValueError, "stale"):
                attach_p3_source_kickoffs([fixture], path, now)
            scope["observed_at"] = now.isoformat()
            scope["canonical_p3_starting_at"] = {}
            path.write_text(json.dumps(scope))
            with self.assertRaisesRegex(ValueError, "incomplete"):
                attach_p3_source_kickoffs([fixture], path, now)
            scope["canonical_p3_starting_at"] = {"42": "2026-12-20T15:30:00+00:00"}
            for invalid_ids in ([42, 42], [42, "bad"], [42, 0]):
                scope["p3_fixture_ids"] = invalid_ids
                path.write_text(json.dumps(scope))
                with self.assertRaisesRegex(ValueError, "incomplete"):
                    attach_p3_source_kickoffs([fixture], path, now)
            scope["p3_fixture_ids"] = [42]
            scope["observed_at"] = (now + timedelta(seconds=1)).isoformat()
            path.write_text(json.dumps(scope))
            with self.assertRaisesRegex(ValueError, "stale"):
                attach_p3_source_kickoffs([fixture], path, now)
            scope["observed_at"] = now.isoformat()
            scope["canonical_p3_starting_at"] = {"42": "2026-12-20T15:30:00"}
            path.write_text(json.dumps(scope))
            with self.assertRaisesRegex(ValueError, "no timezone"):
                attach_p3_source_kickoffs([fixture], path, now)

    @patch("scripts.sync_odds.OddsApiClient")
    def test_p3_stale_same_team_event_requires_correct_date_probe(self, client_type) -> None:
        stale = {"id": 74379884, "home": "FC Thun", "away": "FC Sion",
                 "date": "2026-12-19T14:00:00Z", "status": "pending"}
        correct = {"id": 74380000, "home": "FC Thun", "away": "FC Sion",
                   "date": "2026-12-20T15:30:00Z", "status": "pending"}
        fixture = build_fixture(19719930, "FC Thun", "FC Sion", datetime(2026, 12, 20, 13))
        fixture["source_match_starting_at"] = datetime(2026, 12, 20, 15, 30)

        for probe_events, expected in [([], "identity_conflict"), ([correct], "matched")]:
            client = MagicMock()
            client.request.side_effect = [
                [stale], probe_events,
                [{"id": correct["id"], "bookmakers": {}}] if probe_events else [],
            ]
            client.stats = SimpleNamespace(total_calls=3 if probe_events else 2,
                calls_by_endpoint={"events": 2, "odds/multi": 1 if probe_events else 0},
                api_time_seconds=0.1, rate_limit_hits=0, rate_limit_sleeps=0, last_rate_limit=None)
            client_type.return_value = client
            result = fetch_league_odds_payload(591, "switzerland-super-league", [fixture],
                                                "football", 0, 14, ["Unibet"], 0)
            self.assertIsNone(result.error)
            row = result.moneyline_coverage[0]
            self.assertEqual(row["matching_status"], expected)
            self.assertEqual(client.request.call_args_list[1].kwargs["params"]["from"],
                             "2026-12-20T00:00:00Z")
            if not probe_events:
                self.assertEqual(row["stale_event_candidates"][0]["event_id"], 74379884)
                self.assertEqual(classify_provider_evidence(19719930, {19719930: row})[0],
                                 "UPSTREAM_UNMATCHED")
                self.assertEqual(result.odds_records, [])
            else:
                self.assertEqual(row["event_id"], correct["id"])
                self.assertEqual(result.odds_records[0]["event_id"], correct["id"])

    @patch("scripts.sync_odds.OddsApiClient")
    def test_p3_nonempty_wrong_date_probe_is_hard_unmatched(self, client_type) -> None:
        fixture = build_fixture(42, "FC Thun", "FC Sion", datetime(2026, 12, 20, 13))
        fixture["source_match_starting_at"] = datetime(2026, 12, 20, 15, 30)
        client = MagicMock()
        client.request.side_effect = [[], [{"id": 99, "home": "Other", "away": "Club",
                                               "date": "2026-12-20T15:30:00Z", "status": "pending"}]]
        client.stats = SimpleNamespace(total_calls=2, calls_by_endpoint={"events": 2},
            api_time_seconds=0.1, rate_limit_hits=0, rate_limit_sleeps=0, last_rate_limit=None)
        client_type.return_value = client
        result = fetch_league_odds_payload(591, "switzerland-super-league", [fixture],
                                            "football", 0, 14, ["Unibet"], 0)
        row = result.moneyline_coverage[0]
        self.assertEqual(row["matching_status"], "identity_unresolved")
        self.assertEqual(classify_provider_evidence(42, {42: row})[0], "UPSTREAM_UNMATCHED")

    def test_p3_doubleheader_uses_each_authoritative_kickoff(self) -> None:
        first = build_fixture(41, "FC Thun", "FC Sion", datetime(2026, 12, 19, 14))
        second = build_fixture(42, "FC Thun", "FC Sion", datetime(2026, 12, 20, 13))
        first["source_match_starting_at"] = datetime(2026, 12, 19, 14)
        second["source_match_starting_at"] = datetime(2026, 12, 20, 15, 30)
        self.assertEqual(match_event_to_fixture(build_event("FC Thun", "FC Sion", "2026-12-19T14:00:00Z"),
                                                [first, second])["fixture_id"], 41)
        self.assertEqual(match_event_to_fixture(build_event("FC Thun", "FC Sion", "2026-12-20T15:30:00Z"),
                                                [first, second])["fixture_id"], 42)

    @patch("scripts.sync_odds.OddsApiClient")
    def test_p3_failed_date_probe_cannot_establish_no_offer(self, client_type) -> None:
        fixture = build_fixture(42, "FC Thun", "FC Sion", datetime(2026, 12, 20, 13))
        fixture["source_match_starting_at"] = datetime(2026, 12, 20, 15, 30)
        client = MagicMock()
        client.request.side_effect = [
            [{"id": 99, "home": "FC Thun", "away": "FC Sion",
              "date": "2026-12-19T14:00:00Z", "status": "pending"}],
            {"partial": True},
        ]
        client.stats = SimpleNamespace(total_calls=2, calls_by_endpoint={"events": 2},
            api_time_seconds=0.1, rate_limit_hits=0, rate_limit_sleeps=0, last_rate_limit=None)
        client_type.return_value = client
        result = fetch_league_odds_payload(591, "switzerland-super-league", [fixture],
                                            "football", 0, 14, ["Unibet"], 0)
        self.assertIsNotNone(result.error)
        self.assertEqual(result.odds_records, [])

    def test_retained_p1_josh_acheampong_quote_maps_to_unique_chelsea_roster_id(self) -> None:
        # A bounded reconstruction from the retained quote and unmatched-name
        # rows; the original provider label itself was not retained.
        sample = json.loads((Path(__file__).parent / "fixtures" /
                             "p1_20261205_josh_acheampong_identity.json").read_text())
        self.assertEqual(sample["run_id"], "p1-20261205T121728-1972453")
        session = MagicMock()

        def execute(statement, params):
            if "fixture_players" in str(statement):
                rows = []
            elif "display_name" in str(statement):
                self.fail("the exact roster alias should resolve before display fallback")
            else:
                self.assertEqual(params["team_ids"], [18, 8])
                rows = [(37631362, 18, "Joshua Kofi Acheampong", "J. Acheampong", None)]
            return SimpleNamespace(fetchall=lambda: rows)

        session.execute.side_effect = execute
        odd = {"label": sample["raw_name"], "hdp": str(sample["line"]),
               "over": str(sample["price_decimal"])}
        unmatched: list[dict[str, object]] = []
        rows = parse_player_market_rows(
            {"fixture_id": sample["fixture_id"], "home_team_id": 18, "away_team_id": 8},
            sample["market_key"], [odd], sample["bookmaker_id"],
            datetime.fromisoformat(sample["source_last_updated_at"].replace("Z", "+00:00")),
            session, unmatched,
        )
        self.assertEqual(len(rows), 1)
        self.assertEqual((rows[0]["selection_key"], rows[0]["line"],
                          rows[0]["price_decimal"], rows[0]["participant_id"]),
                         ("josh_acheampong_over", 0.5, 1.615, 37631362))
        self.assertEqual(unmatched, [])
        book, samples = offer_book_evidence(
            fixture_id=sample["fixture_id"], event_id=sample["event_id"],
            bookmaker_id=sample["bookmaker_id"],
            bookmaker_present=True, selected_for_fixture=True,
            write_owned=True, staged=False,
            markets=[{"name": "Player Fouls Drawn", "odds": [odd]}],
            rows=rows, market_allowlist={"player_fouls_drawn"},
        )
        self.assertEqual(book["player_markets"][0]["mapped_rows"], 1)
        self.assertEqual(samples, [])

    def test_josh_alias_rejects_wrong_team_and_multiple_roster_ids(self) -> None:
        for candidates in (
            [(37631362, 999)],
            [(37631362, 18), (42, 8)],
        ):
            with self.subTest(candidates=candidates):
                self.assertIsNone(resolve_player_id(
                    "Josh Acheampong", {},
                    {"joshuakofiacheampong": candidates},
                    team_ids=[18, 8], fuzzy_candidates=[],
                ))

    def test_fixture_display_name_recovers_retained_rahim_quote_without_changing_price(self) -> None:
        # The deployed matcher sees the name variant but rejects its first name:
        # the authoritative player record begins with "Abdel".
        self.assertIsNone(resolve_player_id(
            "Rahim Alhassane", {}, {"rahimalhassane": [(37550824, 8513)]},
            team_ids=[8513, 8686],
            fuzzy_candidates=[{"player_id": 37550824, "team_id": 8513,
                               "first": "abdel", "first_initial": "a",
                               "last": "bonkano", "name": "Abdel Rahim Alhassane Bonkano"}],
        ))
        player_rows = [
            (37550824, 8513, "Abdel Rahim Alhassane Bonkano", "A. Alhassane Bonkan", None),
        ]
        session = MagicMock()

        def execute(statement, params):
            query = str(statement)
            if "fixture_players" in query:
                rows = []
            elif "display_name" in query:
                rows = [(37550824, "Rahim Alhassane")]
            else:
                rows = player_rows
            return SimpleNamespace(fetchall=lambda: rows)

        session.execute.side_effect = execute
        unmatched: list[dict[str, object]] = []
        rows = parse_player_market_rows(
            {"fixture_id": 19713487, "home_team_id": 8513, "away_team_id": 8686},
            "player_shots_on_target",
            [
                {"label": "Rahim Alhassane", "hdp": "0.5", "over": "3.6"},
                {"label": "Rahim Alhassane", "hdp": "1.5", "over": "18"},
            ],
            4,
            datetime(2026, 12, 4, 19, 13, 8, tzinfo=timezone.utc),
            session,
            unmatched,
        )
        self.assertEqual([row["participant_id"] for row in rows], [37550824, 37550824])
        self.assertEqual([row["line"] for row in rows], [0.5, 1.5])
        self.assertEqual([row["price_decimal"] for row in rows], [3.6, 18.0])
        self.assertEqual([row["selection_key"] for row in rows], ["rahim_alhassane_over"] * 2)
        self.assertEqual(unmatched, [])

    def test_display_name_fallback_rejects_ambiguity_and_wrong_team(self) -> None:
        for display_rows in (
            [(1, "Rahim Alhassane"), (2, "Rahim Alhassane")],
            [(3, "Rahim Alhassane")],  # This player belongs to another team.
        ):
            with self.subTest(display_rows=display_rows):
                session = MagicMock()
                def execute(statement, params):
                    if "display_name" not in str(statement):
                        return SimpleNamespace(fetchall=lambda: [])
                    self.assertEqual(params["team_ids"], [8513, 8686])
                    rows = display_rows if display_rows[0][0] != 3 else []
                    return SimpleNamespace(fetchall=lambda: rows)

                session.execute.side_effect = execute
                unmatched: list[dict[str, object]] = []
                rows = parse_player_market_rows(
                    {"fixture_id": 19713487, "home_team_id": 8513, "away_team_id": 8686},
                    "player_shots_on_target",
                    [{"label": "Rahim Alhassane", "hdp": "0.5", "over": "3.6"}],
                    4, None, session, unmatched,
                )
                self.assertIsNone(rows[0]["participant_id"])
                self.assertEqual(len(unmatched), 1)

    def test_existing_resolved_player_id_does_not_consult_display_name_fallback(self) -> None:
        session = MagicMock()
        session.execute.side_effect = lambda statement, params: SimpleNamespace(
            fetchall=lambda: [(84495, 8513, "Jens Odgaard", None, None)]
            if "select id, team_id, name" in str(statement) else []
        )
        rows = parse_player_market_rows(
            {"fixture_id": 19713487, "home_team_id": 8513, "away_team_id": 8686},
            "player_shots_on_target",
            [{"label": "Jens Odgaard", "hdp": "0.5", "over": "1.67"}],
            4, None, session, [],
        )
        self.assertEqual(rows[0]["participant_id"], 84495)
        self.assertEqual(rows[0]["price_decimal"], 1.67)
        self.assertFalse(any("display_name" in str(call.args[0]) for call in session.execute.call_args_list))

    def test_parses_provider_compact_double_chance_keys(self) -> None:
        rows = parse_double_chance_rows(
            {
                "fixture_id": 1,
                "home_alias": team_aliases("Everton"),
                "away_alias": team_aliases("Liverpool"),
            },
            2,
            [{"12": "1.222", "1X": "2.100", "X2": "1.181"}],
            None,
        )

        self.assertEqual(
            {(row["selection_key"], row["price_decimal"]) for row in rows},
            {
                ("home_or_draw", 2.1),
                ("away_or_draw", 1.181),
                ("home_or_away", 1.222),
            },
        )

    def test_extended_parser_keeps_first_half_goal_totals(self) -> None:
        fixture = {
            "fixture_id": 1,
            "home_team_id": 10,
            "away_team_id": 20,
            "home_alias": team_aliases("Everton"),
            "away_alias": team_aliases("Liverpool"),
        }
        markets = [
            {
                "name": "Totals HT",
                "odds": [
                    {"hdp": 0.5, "over": "1.300", "under": "3.450"},
                    {"hdp": 1.5, "over": "2.350", "under": "1.575"},
                ],
            }
        ]

        rows = parse_markets_for_fixture_extended(
            fixture,
            markets,
            "Bet365",
            {"goals_over_under_first_half"},
            MagicMock(),
            [],
        )

        self.assertEqual(len(rows), 4)
        self.assertEqual({row["market_key"] for row in rows}, {"goals_over_under_first_half"})
        self.assertEqual(
            {(row["selection_key"], row["line"]) for row in rows},
            {("over", 0.5), ("under", 0.5), ("over", 1.5), ("under", 1.5)},
        )

    def test_first_half_corner_totals_cannot_become_goal_totals(self) -> None:
        fixture = {
            "fixture_id": 1,
            "home_team_id": 10,
            "away_team_id": 20,
            "home_alias": team_aliases("Celta de Vigo"),
            "away_alias": team_aliases("Villarreal"),
        }
        markets = [
            {
                "name": "Totals HT",
                "updatedAt": "2026-11-29T14:03:11.354Z",
                "odds": [
                    {"hdp": 0.5, "over": "1.35", "under": "2.95"},
                    {"hdp": 2.5, "over": "6.40", "under": "1.08"},
                ],
            },
            {
                "name": "Corners Totals HT",
                "updatedAt": "2026-11-29T14:03:11.354Z",
                "odds": [
                    {"hdp": 3.5, "over": "1.55", "under": "2.15"},
                    {"hdp": 4.5, "over": "2.15", "under": "1.55"},
                ],
            },
        ]

        rows = parse_markets_for_fixture_extended(
            fixture,
            markets,
            "Unibet",
            {"goals_over_under_first_half"},
            MagicMock(),
            [],
        )

        self.assertEqual(
            {(row["selection_key"], row["line"], row["price_decimal"]) for row in rows},
            {
                ("over", 0.5, 1.35),
                ("under", 0.5, 2.95),
                ("over", 2.5, 6.4),
                ("under", 2.5, 1.08),
            },
        )
        self.assertNotIn("goals_over_under_first_half", observed_canonical_market_keys(
            [markets[1]], {"goals_over_under_first_half"},
        ))

    def test_team_totals_duplicated_in_generic_totals_are_not_match_goals(self) -> None:
        fixture = {
            "fixture_id": 19728939,
            "home_team_id": 29,
            "away_team_id": 65,
            "home_alias": team_aliases("Wolverhampton Wanderers"),
            "away_alias": team_aliases("Southampton"),
        }
        timestamp = "2026-11-28T16:50:33.023Z"
        markets = [
            {
                "name": "Totals",
                "updatedAt": timestamp,
                "odds": [
                    {"hdp": 0.5, "over": "1.020", "under": "12.500"},
                    {"hdp": 1.5, "over": "3.000", "under": "1.339"},
                    {"hdp": 2.5, "over": "7.750", "under": "1.071"},
                    {"hdp": 3.5, "over": "21.000", "under": "1.004"},
                    {"hdp": 4.5, "over": "4.750", "under": "1.160"},
                ],
            },
            {
                "name": "Team Total Away",
                "updatedAt": timestamp,
                "odds": [
                    {"hdp": 0.5, "over": "1.426", "under": "2.650"},
                    {"hdp": 1.5, "over": "3.000", "under": "1.339"},
                    {"hdp": 2.5, "over": "7.750", "under": "1.071"},
                    {"hdp": 3.5, "over": "21.000", "under": "1.004"},
                ],
            },
        ]

        rows = parse_markets_for_fixture_extended(
            fixture,
            markets,
            "BetMGM",
            {"goals_over_under", "team_total_goals"},
            MagicMock(),
            [],
        )

        match_rows = [row for row in rows if row["market_key"] == "goals_over_under"]
        self.assertEqual(
            {(row["selection_key"], row["line"], row["price_decimal"]) for row in match_rows},
            {
                ("over", 0.5, 1.02),
                ("under", 0.5, 12.5),
                ("over", 4.5, 4.75),
                ("under", 4.5, 1.16),
            },
        )
        self.assertEqual(
            {row["line"] for row in rows if row["market_key"] == "team_total_goals"},
            {0.5, 1.5, 2.5, 3.5},
        )

    def test_non_monotonic_player_price_ladder_fails_closed(self) -> None:
        fixture = {
            "fixture_id": 19735105,
            "home_team_id": 90,
            "away_team_id": 100,
            "home_alias": team_aliases("TSG Hoffenheim"),
            "away_alias": team_aliases("FC Augsburg"),
        }
        markets = [
            {
                "name": "Player Shots",
                "updatedAt": "2026-11-29T14:10:30.308Z",
                "odds": [
                    {"label": "Adam Hlozek", "hdp": 0.5, "over": "1.05"},
                    {"label": "Adam Hlozek", "hdp": 1.5, "over": "1.02"},
                    {"label": "Adam Hlozek", "hdp": 2.5, "over": "1.13"},
                ],
            },
            {
                "name": "Player Shots on Target",
                "updatedAt": "2026-11-29T14:10:30.308Z",
                "odds": [
                    {"label": "Adam Hlozek", "hdp": 0.5, "over": "1.13"},
                    {"label": "Adam Hlozek", "hdp": 1.5, "over": "1.62"},
                    {"label": "Adam Hlozek", "hdp": 2.5, "over": "3.20"},
                ],
            },
        ]

        rows = parse_markets_for_fixture_extended(
            fixture,
            markets,
            "Paddy Power",
            {"player_shots", "player_shots_on_target"},
            MagicMock(),
            [],
        )

        self.assertFalse(any(row["market_key"] == "player_shots" for row in rows))
        self.assertEqual(
            {(row["line"], row["price_decimal"]) for row in rows},
            {(0.5, 1.13), (1.5, 1.62), (2.5, 3.2)},
        )

    def test_parser_canary_rejects_observed_market_without_rows(self) -> None:
        self.assertEqual(
            market_parse_gap_keys(
                {"double_chance", "goals_over_under_first_half", "player_shots"},
                [{"market_key": "goals_over_under_first_half"}],
            ),
            {"double_chance"},
        )

    def test_parser_canary_is_fail_closed_only_for_upcoming_lanes(self) -> None:
        self.assertTrue(should_enforce_market_parse_canary("p1"))
        self.assertTrue(should_enforce_market_parse_canary("p2"))
        self.assertTrue(should_enforce_market_parse_canary("p3"))
        self.assertFalse(should_enforce_market_parse_canary("settled-history"))

    def test_resolves_unique_provider_mononym_inside_full_player_name(self) -> None:
        candidates = [
            {
                "player_id": 11298616,
                "team_id": 52,
                "first_initial": "f",
                "first": "francisco",
                "last": "barbosa",
                "name": "Francisco Evanilson de Lima Barbosa",
            },
            {
                "player_id": 26803,
                "team_id": 52,
                "first_initial": "j",
                "first": "justin",
                "last": "kluivert",
                "name": "Justin Kluivert",
            },
        ]

        self.assertEqual(
            resolve_player_id(
                "Evanilson",
                {},
                {},
                team_ids=[11, 52],
                fuzzy_candidates=candidates,
            ),
            11298616,
        )

    def test_rejects_provider_mononym_shared_by_multiple_fixture_players(self) -> None:
        candidates = [
            {"player_id": 1, "team_id": 11, "name": "Joao Junior Silva"},
            {"player_id": 2, "team_id": 52, "name": "Pedro Junior Santos"},
        ]

        self.assertIsNone(
            resolve_player_id(
                "Junior",
                {},
                {},
                team_ids=[11, 52],
                fuzzy_candidates=candidates,
            )
        )

    def test_provider_snapshot_tracks_market_when_all_selections_are_rejected(self) -> None:
        markets = [
            {
                "name": "Player Shots",
                "odds": [{"label": "Ramon Lima (1)", "hdp": "2.5", "over": "15"}],
            }
        ]

        self.assertEqual(
            observed_canonical_market_keys(markets, {"player_shots"}),
            {"player_shots"},
        )

    def test_does_not_merge_first_card_scorer_with_player_to_be_booked(self) -> None:
        self.assertIsNone(resolve_market_key("Player Cards"))
        self.assertEqual(resolve_market_key("Player to be Booked"), "player_card")

    def test_rejects_provider_numbered_duplicate_player_labels(self) -> None:
        self.assertTrue(is_ambiguous_provider_player_label("Ramon Lima (1)"))
        self.assertTrue(is_ambiguous_provider_player_label("Ramon Lima (2)"))
        self.assertFalse(is_ambiguous_provider_player_label("Ramon Ramos Lima"))
        self.assertEqual(
            ambiguous_numbered_player_names([
                {"label": "Ramon Lima (1)"},
                {"label": "Ramon Lima (2)"},
            ]),
            {("ramon", "lima")},
        )

        session = MagicMock()
        session.execute.return_value.fetchall.return_value = []
        unmatched: list[dict[str, object]] = []
        rows = parse_player_market_rows(
            {
                "fixture_id": 1,
                "home_team_id": 10,
                "away_team_id": 20,
            },
            "player_shots",
            [
                {"label": "Ramon Lima (1)", "hdp": "2.5", "over": "15"},
                {"label": "Ramon Lima (2)", "hdp": "2.5", "over": "1.909"},
            ],
            2,
            None,
            session,
            unmatched,
        )

        self.assertEqual(rows, [])
        self.assertEqual(
            [item["reason"] for item in unmatched],
            ["ambiguous_provider_player_label", "ambiguous_provider_player_label"],
        )

    def test_accepts_repeated_single_provider_suffix_when_roster_identity_is_unique(self) -> None:
        session = MagicMock()
        session.execute.return_value.fetchall.return_value = []
        unmatched: list[dict[str, object]] = []

        with patch(
            "scripts.sync_odds.load_fixture_player_map",
            return_value={"quilindschy hartman": [(37344112, 106)]},
        ), patch(
            "scripts.sync_odds.load_team_player_map",
            return_value={"quilindschy hartman": [(37344112, 106)]},
        ), patch(
            "scripts.sync_odds.build_fuzzy_candidates",
            return_value=[{
                "player_id": 37344112,
                "team_id": 106,
                "first": "quilindschy",
                "first_initial": "q",
                "last": "hartman",
                "name": "Quilindschy Hartman",
            }],
        ):
            rows = parse_player_market_rows(
                {"fixture_id": 19732608, "home_team_id": 528, "away_team_id": 106},
                "player_fouls_committed",
                [
                    {"label": "Quilindschy Hartman (1)", "hdp": "2.5", "over": "8"},
                    {"label": "Quilindschy Hartman (1)", "hdp": "3.5", "over": "21"},
                ],
                2,
                None,
                session,
                unmatched,
            )

        self.assertEqual(ambiguous_numbered_player_names([
            {"label": "Quilindschy Hartman (1)"},
            {"label": "Quilindschy Hartman (1)"},
        ]), set())
        self.assertEqual([row["line"] for row in rows], [2.5, 3.5])
        self.assertEqual({row["participant_id"] for row in rows}, {37344112})
        self.assertEqual(unmatched, [])

    def test_complete_upcoming_snapshot_replaces_withdrawn_allowlisted_markets(self) -> None:
        allowlist = {"moneyline", "player_fouls_committed", "player_tackles"}
        self.assertEqual(
            authoritative_replacement_market_keys(
                {"moneyline"},
                [{"market_key": "moneyline"}],
                allowlist,
                snapshot_complete=True,
            ),
            allowlist,
        )
        self.assertEqual(
            authoritative_replacement_market_keys(
                set(),
                [],
                allowlist,
                snapshot_complete=True,
            ),
            allowlist,
        )
        self.assertEqual(
            authoritative_replacement_market_keys(
                {"moneyline"},
                [],
                allowlist,
                snapshot_complete=False,
            ),
            {"moneyline"},
        )

    def test_rejects_short_name_when_provider_also_quotes_fuller_identity(self) -> None:
        odds = [
            {"label": "Ramon Lima", "hdp": "2.5", "over": "2.4"},
            {"label": "Ramon Ramos Lima", "hdp": "2.5", "over": "6"},
        ]
        self.assertEqual(ambiguous_shortened_player_names(odds), {("ramon", "lima")})

        session = MagicMock()
        session.execute.return_value.fetchall.return_value = []
        unmatched: list[dict[str, object]] = []
        rows = parse_player_market_rows(
            {"fixture_id": 1, "home_team_id": 10, "away_team_id": 20},
            "player_shots",
            odds,
            4,
            None,
            session,
            unmatched,
        )

        self.assertEqual([row["selection_key"] for row in rows], ["ramon_ramos_lima_over"])
        self.assertEqual(unmatched[0]["reason"], "ambiguous_shortened_player_label")

    def test_default_bookmakers_match_the_user_facing_contract(self) -> None:
        self.assertEqual(DEFAULT_BOOKMAKERS, ["Bet365", "Paddy Power", "Unibet UK", "BetMGM UK"])
        self.assertEqual(load_default_bookmakers(), DEFAULT_BOOKMAKERS)

    def test_uk_feeds_remain_distinct_from_international_provider_keys(self) -> None:
        self.assertEqual(normalize_bookmaker_key("Unibet UK"), "unibetuk")
        self.assertEqual(normalize_bookmaker_key("Unibet"), "unibet")
        self.assertEqual(normalize_bookmaker_key("BetMGM UK"), "betmgmuk")
        self.assertEqual(normalize_bookmaker_key("BetMGM"), "betmgm")
        bookmakers, unknown = canonicalize_bookmakers(
            ["Unibet UK", "BetMGM UK", "Unibet", "BetMGM"]
        )
        self.assertEqual(bookmakers, ["Unibet UK", "BetMGM UK"])
        self.assertEqual(unknown, ["Unibet", "BetMGM"])

    def test_matches_current_diriyah_provider_rename(self) -> None:
        fixture = build_fixture(
            19777688,
            "Al Diraiyah FC",
            "Al-Qadsiah",
            datetime(2026, 9, 3, 18, 0),
        )

        matched = match_event_to_fixture(
            build_event("Diriyah Club", "Al Qadsiah", "2026-09-03T18:00:00Z"),
            [fixture],
        )

        self.assertIsNotNone(matched)
        self.assertEqual(matched["fixture_id"], 19777688)

    def test_settled_history_window_uses_complete_utc_calendar_days(self) -> None:
        start, end = fixture_window_bounds(2, 0, calendar_history=True)

        self.assertEqual(end.tzinfo, None)
        self.assertEqual(end.hour, 0)
        self.assertEqual(end.minute, 0)
        self.assertEqual(end.second, 0)
        self.assertEqual((end - start).days, 2)
        self.assertEqual(end.date(), datetime.now(timezone.utc).date())

    @patch("scripts.sync_odds.SyncService")
    @patch("scripts.sync_odds.SportMonksClient")
    def test_settled_history_refresh_hydrates_exact_calendar_dates(self, client_type, service_type) -> None:
        service = service_type.return_value

        refreshed = refresh_settled_history_fixtures(
            MagicMock(),
            [8, 384],
            datetime(2026, 8, 30, 0, 0),
            datetime(2026, 9, 1, 0, 0),
        )

        self.assertEqual(refreshed, service.sync_fixtures_between.return_value)
        service.ensure_schema.assert_called_once_with()
        service.sync_fixtures_between.assert_called_once_with(
            datetime(2026, 8, 30).date(),
            datetime(2026, 8, 31).date(),
            league_ids=[8, 384],
            includes=["participants", "scores", "state"],
        )

    def test_historical_fetch_is_required_until_all_moneyline_sides_exist(self) -> None:
        session = MagicMock()
        session.execute.return_value.fetchall.return_value = [
            (1, 100, 200, "team", 100, "home", 2.1),
            (1, 100, 200, "team", 200, "away", 3.2),
            (1, 100, 200, None, None, "draw", 3.4),
            (2, 100, 200, "team", 100, "home", 2.1),
        ]

        self.assertEqual(load_fixture_moneyline_completeness(session, [1, 2]), {1})

    def test_inspects_only_usable_configured_moneyline_markets(self) -> None:
        sides = inspect_upstream_moneyline(
            {
                "Unibet": [
                    {"name": "ML", "odds": [{"home": "2.1", "draw": "3.4", "away": "3.2"}]},
                    {"name": "ML HT", "odds": [{"home": "2.0", "draw": "3.0", "away": "4.0"}]},
                ],
                "Unknown": [{"name": "ML", "odds": [{"home": "2.0"}]}],
            },
            {"unibet"},
        )

        self.assertEqual(sides, {"Unibet": ["home", "draw", "away"]})

    def test_does_not_treat_invalid_or_non_moneyline_prices_as_provider_support(self) -> None:
        sides = inspect_upstream_moneyline(
            {
                "Bet365": [
                    {"name": "ML", "odds": [{"home": "1", "draw": "501", "away": "not-a-price"}]},
                    {"name": "Totals", "odds": [{"home": "2.0"}]},
                ]
            },
            {"bet365"},
        )

        self.assertEqual(sides, {})

    @patch("scripts.sync_odds.OddsApiClient")
    def test_fetch_emits_per_fixture_evidence_for_matched_provider_response(self, client_type) -> None:
        client = MagicMock()
        client.request.side_effect = [
            [
                {
                    "id": 7001,
                    "home": "Home FC",
                    "away": "Away FC",
                    "date": "2026-09-04T16:00:00Z",
                    "status": "pending",
                }
            ],
            [
                {
                    "id": 7001,
                    "bookmakers": {
                        "Unibet": [
                            {"name": "ML", "odds": [{"home": "2.1", "draw": "3.4", "away": "3.2"}]}
                        ]
                    },
                }
            ],
        ]
        client.stats = SimpleNamespace(
            total_calls=2,
            calls_by_endpoint={"events": 1, "odds/multi": 1},
            api_time_seconds=0.1,
            rate_limit_hits=0,
            rate_limit_sleeps=0,
            last_rate_limit=None,
        )
        client_type.return_value = client

        result = fetch_league_odds_payload(
            444,
            "test-league",
            [build_fixture(19629715, "Home FC", "Away FC", datetime(2026, 9, 4, 16, 0))],
            "football",
            0,
            14,
            ["Unibet"],
            0,
        )

        self.assertIsNone(result.error)
        self.assertEqual(len(result.moneyline_coverage), 1)
        evidence = result.moneyline_coverage[0]
        self.assertEqual(evidence["matching_status"], "matched")
        self.assertEqual(evidence["odds_response_status"], "received")
        self.assertEqual(evidence["supported_moneyline_bookmakers"], ["Unibet"])
        self.assertEqual(
            evidence["moneyline_sides_by_bookmaker"],
            {"Unibet": ["home", "draw", "away"]},
        )
        self.assertRegex(result.odds_records[0]["observed_at"], r"Z$")

    @patch("scripts.sync_odds.OddsApiClient")
    def test_empty_date_probe_emits_explicit_provider_gap_evidence(self, client_type) -> None:
        client = MagicMock()
        client.request.side_effect = [
            [
                {
                    "id": 7000,
                    "home": "Earlier Home FC",
                    "away": "Earlier Away FC",
                    "date": "2026-09-06T16:00:00Z",
                    "status": "pending",
                }
            ],
            [],
        ]
        client.stats = SimpleNamespace(
            total_calls=2,
            calls_by_endpoint={"events": 2},
            api_time_seconds=0.1,
            rate_limit_hits=0,
            rate_limit_sleeps=0,
            last_rate_limit=None,
        )
        client_type.return_value = client

        result = fetch_league_odds_payload(
            989,
            "china-chinese-super-league",
            [build_fixture(19674675, "Tianjin Jinmen Tiger", "Liaoning Tieren FC", datetime(2026, 9, 12, 11, 0))],
            "football",
            0,
            14,
            ["Unibet"],
            0,
        )

        self.assertIsNone(result.error)
        evidence = result.moneyline_coverage[0]
        self.assertEqual(evidence["matching_status"], "provider_gap")
        self.assertEqual(evidence["provider_gap_reason"], "no_events_for_fixture_date")
        self.assertEqual(evidence["provider_event_feed_status"], "empty")
        self.assertEqual(evidence["provider_event_probe"]["events_returned"], 0)
        self.assertEqual(evidence["provider_event_probe"]["response_status"], "ok")
        self.assertEqual(client.request.call_args_list[1].args[0], "events")
        self.assertEqual(
            client.request.call_args_list[1].kwargs["params"]["from"],
            "2026-09-12T00:00:00Z",
        )

    @patch("scripts.sync_odds.OddsApiClient")
    def test_date_probe_recovers_event_before_marking_fixture_unmatched(self, client_type) -> None:
        client = MagicMock()
        client.request.side_effect = [
            [
                {
                    "id": 7000,
                    "home": "Earlier Home FC",
                    "away": "Earlier Away FC",
                    "date": "2026-09-06T16:00:00Z",
                    "status": "pending",
                }
            ],
            [
                {
                    "id": 7001,
                    "home": "Tianjin Jinmen Tiger",
                    "away": "Liaoning Tieren FC",
                    "date": "2026-09-12T11:00:00Z",
                    "status": "pending",
                }
            ],
            [
                {
                    "id": 7001,
                    "bookmakers": {
                        "Unibet": [
                            {"name": "ML", "odds": [{"home": "2.1", "draw": "3.4", "away": "3.2"}]}
                        ]
                    },
                }
            ],
        ]
        client.stats = SimpleNamespace(
            total_calls=3,
            calls_by_endpoint={"events": 2, "odds/multi": 1},
            api_time_seconds=0.1,
            rate_limit_hits=0,
            rate_limit_sleeps=0,
            last_rate_limit=None,
        )
        client_type.return_value = client

        result = fetch_league_odds_payload(
            989,
            "china-chinese-super-league",
            [build_fixture(19674675, "Tianjin Jinmen Tiger", "Liaoning Tieren FC", datetime(2026, 9, 12, 11, 0))],
            "football",
            0,
            14,
            ["Unibet"],
            0,
        )

        self.assertIsNone(result.error)
        evidence = result.moneyline_coverage[0]
        self.assertEqual(evidence["matching_status"], "matched")
        self.assertEqual(evidence["event_id"], 7001)
        self.assertEqual(evidence["odds_response_status"], "received")
        self.assertEqual(len(result.odds_records), 1)

    @patch("scripts.sync_odds.OddsApiClient")
    def test_non_empty_date_probe_without_fixture_match_emits_provider_gap_evidence(self, client_type) -> None:
        client = MagicMock()
        client.request.side_effect = [
            [
                {
                    "id": 7000,
                    "home": "Earlier Home FC",
                    "away": "Earlier Away FC",
                    "date": "2026-09-06T16:00:00Z",
                    "status": "pending",
                }
            ],
            [
                {
                    "id": 7002,
                    "home": "Nautico PE",
                    "away": "Operario Ferroviario EC PR",
                    "date": "2026-09-15T22:30:00Z",
                    "status": "pending",
                }
            ],
        ]
        client.stats = SimpleNamespace(
            total_calls=2,
            calls_by_endpoint={"events": 2},
            api_time_seconds=0.1,
            rate_limit_hits=0,
            rate_limit_sleeps=0,
            last_rate_limit=None,
        )
        client_type.return_value = client

        result = fetch_league_odds_payload(
            651,
            "brazil-brasileiro-serie-b",
            [build_fixture(19667164, "Londrina", "Ponte Preta", datetime(2026, 9, 15, 22, 30))],
            "football",
            0,
            14,
            ["Unibet"],
            0,
        )

        self.assertIsNone(result.error)
        evidence = result.moneyline_coverage[0]
        self.assertEqual(evidence["matching_status"], "provider_gap")
        self.assertEqual(evidence["provider_gap_reason"], "no_matching_event_for_fixture_date")
        self.assertEqual(evidence["provider_event_feed_status"], "non_empty")
        self.assertEqual(evidence["provider_event_probe"]["events_returned"], 1)
        self.assertEqual(evidence["candidate_event_ids"], [])

    @patch("scripts.sync_odds.OddsApiClient")
    def test_settled_history_uses_historical_endpoint_and_emits_evidence(self, client_type) -> None:
        client = MagicMock()
        client.request.side_effect = [
            [
                {
                    "id": 8001,
                    "home": "Home FC",
                    "away": "Away FC",
                    "date": "2026-08-31T16:00:00Z",
                    "status": "finished",
                }
            ],
            {
            "bookmakers": {
                "Unibet": [
                    {"name": "ML", "odds": [{"home": "2.1", "draw": "3.4", "away": "3.2"}]}
                ]
            }
            },
        ]
        stats = SimpleNamespace(
            total_calls=2,
            calls_by_endpoint={"historical/events": 1, "historical/odds": 1},
            api_time_seconds=0.2,
            rate_limit_hits=0,
            rate_limit_sleeps=0,
            last_rate_limit=None,
        )
        client.stats = stats
        client_type.return_value = client

        result = fetch_league_odds_payload(
            444,
            "test-league",
            [build_fixture(19629715, "Home FC", "Away FC", datetime(2026, 8, 31, 16, 0))],
            "football",
            2,
            0,
            ["Unibet"],
            0,
            calendar_history=True,
        )

        self.assertIsNone(result.error)
        self.assertEqual(client.request.call_args_list[0].args[0], "historical/events")
        self.assertEqual(client.request.call_args_list[1].args[0], "historical/odds")
        self.assertEqual(client.request.call_args_list[1].kwargs["params"], {"eventId": "8001", "bookmakers": "Unibet"})
        self.assertEqual(len(result.odds_records), 1)
        self.assertRegex(result.odds_records[0]["observed_at"], r"Z$")
        self.assertEqual(result.moneyline_coverage[0]["odds_response_status"], "received")

    def test_accepts_all_supported_odds_bookmakers(self) -> None:
        bookmakers, unknown = canonicalize_bookmakers(
            ["Unibet UK", "BetMGM UK", "Betfair Exchange", "Paddy Power", "Bet365"]
        )

        self.assertEqual(
            bookmakers,
            ["Unibet UK", "BetMGM UK", "Betfair Exchange", "Paddy Power", "Bet365"],
        )
        self.assertEqual(unknown, [])

    def test_matches_midnight_placeholder_when_names_are_exact(self) -> None:
        event = build_event(
            "Racing Club De Lens",
            "Toulouse FC",
            "2026-04-17T18:45:00Z",
        )
        fixture = build_fixture(
            19467900,
            "Lens",
            "Toulouse",
            datetime(2026, 4, 19, 0, 0, 0),
        )

        matched = match_event_to_fixture(event, [fixture])

        self.assertIsNotNone(matched)
        self.assertEqual(matched["fixture_id"], 19467900)

    def test_matches_provider_city_suffixes_against_midnight_placeholder(self) -> None:
        event = build_event(
            "Goztepe Izmir",
            "Kasimpasa Istanbul",
            "2026-04-12T14:00:00Z",
        )
        fixture = build_fixture(
            19443188,
            "Göztepe",
            "Kasımpaşa",
            datetime(2026, 4, 12, 0, 0, 0),
        )

        matched = match_event_to_fixture(event, [fixture])

        self.assertIsNotNone(matched)
        self.assertEqual(matched["fixture_id"], 19443188)

    def test_prefers_precise_kickoff_over_placeholder_candidate(self) -> None:
        event = build_event(
            "Istanbul Basaksehir",
            "Genclerbirligi SK",
            "2026-04-11T11:30:00Z",
        )
        placeholder = build_fixture(
            19443183,
            "İstanbul Başakşehir",
            "Gençlerbirliği",
            datetime(2026, 4, 12, 0, 0, 0),
        )
        precise = build_fixture(
            19443179,
            "İstanbul Başakşehir",
            "Gençlerbirliği",
            datetime(2026, 4, 11, 11, 30, 0),
        )

        matched = match_event_to_fixture(event, [placeholder, precise])

        self.assertIsNotNone(matched)
        self.assertEqual(matched["fixture_id"], 19443179)

    def test_rejects_placeholder_fixture_when_date_gap_is_too_large(self) -> None:
        event = build_event(
            "Paris Saint-Germain",
            "FC Nantes",
            "2026-04-22T17:00:00Z",
        )
        fixture = build_fixture(
            19467899,
            "Paris Saint Germain",
            "Nantes",
            datetime(2026, 4, 19, 0, 0, 0),
        )

        matched = match_event_to_fixture(event, [fixture])

        self.assertIsNone(matched)

    def test_matches_formal_provider_name_to_short_local_name(self) -> None:
        event = build_event(
            "Kocaelispor",
            "Amed Sportif Faaliyetler",
            "2026-08-24T18:30:00Z",
        )
        fixture = build_fixture(
            19746638,
            "Kocaelispor",
            "Amed SK",
            datetime(2026, 8, 24, 18, 30, 0),
        )

        matched = match_event_to_fixture(event, [fixture])

        self.assertIsNotNone(matched)
        self.assertEqual(matched["fixture_id"], 19746638)

    def test_matches_formal_provider_name_to_short_local_name_with_placeholder_kickoff(self) -> None:
        event = build_event(
            "Amed Sportif Faaliyetler",
            "Istanbul Basaksehir",
            "2026-09-13T15:00:00Z",
        )
        fixture = build_fixture(
            19746615,
            "Amed SK",
            "İstanbul Başakşehir",
            datetime(2026, 9, 13, 0, 0, 0),
        )

        matched = match_event_to_fixture(event, [fixture])

        self.assertIsNotNone(matched)
        self.assertEqual(matched["fixture_id"], 19746615)

    def test_does_not_match_unrelated_teams_sharing_the_al_prefix(self) -> None:
        event = build_event(
            "Al-Fayha FC",
            "Al-Kholood",
            "2026-04-17T15:55:00Z",
        )
        fixture = build_fixture(
            19467901,
            "Al Draih",
            "Al-Qadsiah",
            datetime(2026, 4, 17, 15, 55, 0),
        )

        matched = match_event_to_fixture(event, [fixture])

        self.assertIsNone(matched)

    def test_matches_exact_teams_that_use_the_al_prefix(self) -> None:
        event = build_event(
            "Al Draih",
            "Al-Qadsiah",
            "2026-04-17T15:55:00Z",
        )
        fixture = build_fixture(
            19467902,
            "Al Draih",
            "Al-Qadsiah",
            datetime(2026, 4, 17, 15, 55, 0),
        )

        matched = match_event_to_fixture(event, [fixture])

        self.assertIsNotNone(matched)
        self.assertEqual(matched["fixture_id"], 19467902)

    def test_matches_provider_renamed_saudi_club(self) -> None:
        event = build_event(
            "Diriyah Club",
            "Al-Kholood",
            "2026-08-26T18:00:00Z",
        )
        fixture = build_fixture(
            19777692,
            "Al Draih",
            "Al Kholood",
            datetime(2026, 8, 26, 18, 0, 0),
        )

        matched = match_event_to_fixture(event, [fixture])

        self.assertIsNotNone(matched)
        self.assertEqual(matched["fixture_id"], 19777692)

    def test_matches_brazilian_provider_state_qualifiers(self) -> None:
        event = build_event(
            "Botafogo FR RJ",
            "CA Paranaense PR",
            "2026-08-24T23:00:00Z",
        )
        fixture = build_fixture(
            19621848,
            "Botafogo",
            "Athletico PR",
            datetime(2026, 8, 24, 23, 0, 0),
        )

        matched = match_event_to_fixture(event, [fixture])

        self.assertIsNotNone(matched)
        self.assertEqual(matched["fixture_id"], 19621848)

    def test_matches_brazilian_provider_long_names_to_short_names(self) -> None:
        event = build_event(
            "Athletic Club Sjdr MG",
            "Gremio Novorizontino SP",
            "2026-08-24T22:30:00Z",
        )
        fixture = build_fixture(
            19667205,
            "Athletic Club",
            "Novorizontino",
            datetime(2026, 8, 24, 22, 30, 0),
        )

        matched = match_event_to_fixture(event, [fixture])

        self.assertIsNotNone(matched)
        self.assertEqual(matched["fixture_id"], 19667205)

    def test_matches_brazilian_state_qualifiers_with_schedule_drift(self) -> None:
        event = build_event(
            "Botafogo FC SP",
            "Goias EC GO",
            "2026-09-12T18:00:00Z",
        )
        fixture = build_fixture(
            19667167,
            "Botafogo SP",
            "Goiás",
            datetime(2026, 9, 14, 22, 30, 0),
        )

        matched = match_event_to_fixture(event, [fixture])

        self.assertIsNotNone(matched)
        self.assertEqual(matched["fixture_id"], 19667167)


if __name__ == "__main__":
    unittest.main()
