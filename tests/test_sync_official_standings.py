from __future__ import annotations

from itertools import combinations

import pytest

from scripts.sync_official_standings import (
    SeasonTarget,
    filter_targets_with_recent_finals,
    load_targets,
    normalize_corrections,
    normalize_standings,
    parse_expectations,
    reconcile_final_la_liga_positions,
    selected_stage,
    verify_expectations,
    verify_fixture_team_completeness,
)


def test_final_la_liga_head_to_head_corrects_all_eight_2024_25_positions() -> None:
    target = SeasonTarget(league_id=564, season_id=23621, start_date="2024-08-01")
    # The published provider order and point groups for the completed season.
    values = [
        (83, 88, 63, 102), (3468, 84, 40, 78), (7980, 76, 38, 68),
        (13258, 70, 25, 54), (3477, 70, 20, 71), (485, 60, 7, 57),
        (36, 55, 2, 59), (459, 52, -4, 48), (377, 52, -4, 41),
        (645, 48, -9, 35), (214, 46, -10, 44), (594, 46, -11, 35),
        (106, 42, -5, 34), (2975, 42, -10, 38), (528, 42, -11, 40),
        (676, 41, -13, 42), (231, 41, -16, 44), (844, 40, -17, 39),
        (2921, 32, -21, 40), (361, 16, -64, 26),
    ]
    standings = [
        {
            "team_id": team_id, "position": index, "points": points,
            "goal_diff": goal_diff, "goals_for": goals_for,
            "goals_against": goals_for - goal_diff,
            "played": 38, "wins": 0, "draws": 38, "losses": 0,
            "group_id": None,
        }
        for index, (team_id, points, goal_diff, goals_for) in enumerate(values, 1)
    ]
    head_to_head = {
        (377, 459): (3, 1), (459, 377): (1, 1),
        (594, 214): (3, 0), (214, 594): (1, 0),
        (528, 106): (1, 0), (106, 528): (1, 0),
        (528, 2975): (3, 2), (2975, 528): (0, 1),
        (106, 2975): (2, 0), (2975, 106): (0, 1),
        (676, 231): (0, 2), (231, 676): (1, 2),
    }
    fixtures = []
    for a, b in combinations([row["team_id"] for row in standings], 2):
        for home, away in [(a, b), (b, a)]:
            home_goals, away_goals = head_to_head.get((home, away), (0, 0))
            fixtures.append((home, away, home_goals, away_goals))

    changes = reconcile_final_la_liga_positions(target, standings, fixtures)
    assert {row["team_id"]: row["position"] for row in standings if row["team_id"] in
            {377, 459, 594, 214, 528, 2975, 231, 676}} == {
        377: 8, 459: 9, 594: 11, 214: 12,
        528: 14, 2975: 15, 231: 16, 676: 17,
    }
    assert len(changes) == 8
    assert {row["team_id"]: row["provider_position"] for row in changes} == {
        377: 9, 459: 8, 594: 12, 214: 11,
        528: 15, 2975: 14, 231: 17, 676: 16,
    }
    with pytest.raises(ValueError, match="expected 380"):
        reconcile_final_la_liga_positions(target, standings, fixtures[:-1])
    # Removing the reverse leg and duplicating the first leg retains both
    # clubs' game counts, but does not prove the completed schedule.
    with pytest.raises(ValueError, match="one match per home and away pairing"):
        reconcile_final_la_liga_positions(target, standings, fixtures[:1] + fixtures[:1] + fixtures[2:])


def test_unfinished_la_liga_keeps_provider_positions() -> None:
    target = SeasonTarget(league_id=564, season_id=28084, start_date="2026-08-01")
    standings = [{"team_id": 377, "position": 9, "played": 15}]
    assert reconcile_final_la_liga_positions(target, standings, []) == []
    assert standings[0]["position"] == 9


class RecordingCursor:
    def __init__(self) -> None:
        self.query = ""
        self.params = ()

    def execute(self, query, params) -> None:
        self.query = query
        self.params = params

    def fetchall(self):
        return [(9, 27903, "2026-08-01")]


def details(*, played: int, wins: int, draws: int, losses: int, goals_for: int, goals_against: int):
    return [
        {"type_id": 129, "value": played},
        {"type_id": 130, "value": wins},
        {"type_id": 131, "value": draws},
        {"type_id": 132, "value": losses},
        {"type_id": 133, "value": goals_for},
        {"type_id": 134, "value": goals_against},
        {"type_id": 179, "value": goals_for - goals_against},
    ]


def standing(team_id: int, position: int, points: int, **record: int):
    return {
        "id": 900000 + team_id,
        "participant_id": team_id,
        "league_id": 9,
        "season_id": 27903,
        "stage_id": 77480001,
        "group_id": None,
        "round_id": 340000,
        "standing_rule_id": 180,
        "position": position,
        "result": "equal",
        "points": points,
        "details": details(**record),
        "participant": {
            "id": team_id,
            "name": "Southampton" if team_id == 65 else f"Team {team_id}",
            "short_code": "SOU" if team_id == 65 else None,
            "image_path": f"https://cdn.example/{team_id}.png",
        },
    }


def test_southampton_official_points_and_rank_are_not_recomputed_from_record() -> None:
    target = SeasonTarget(league_id=9, season_id=27903, start_date="2026-08-01")
    rows = [
        standing(
            65,
            6,
            27,
            played=16,
            wins=9,
            draws=4,
            losses=3,
            goals_for=31,
            goals_against=15,
        ),
        standing(
            66,
            5,
            28,
            played=16,
            wins=8,
            draws=4,
            losses=4,
            goals_for=25,
            goals_against=18,
        ),
    ]

    normalized = normalize_standings(target, 77480001, rows)
    southampton = next(row for row in normalized if row["team_id"] == 65)

    assert southampton["position"] == 6
    assert southampton["points"] == 27
    assert southampton["played"] == 16
    assert southampton["wins"] == 9
    assert southampton["draws"] == 4
    assert southampton["losses"] == 3


def test_active_correction_is_preserved_as_audit_evidence() -> None:
    target = SeasonTarget(league_id=9, season_id=27903, start_date="2026-08-01")
    rows = [
        {
            "id": 7001,
            "season_id": 27903,
            "stage_id": 77480001,
            "group_id": None,
            "participant_id": 65,
            "type_id": 190,
            "value": 4,
            "calc_type": "-",
            "active": True,
        }
    ]

    corrections = normalize_corrections(target, rows)

    assert corrections == [
        {
            "provider_correction_id": 7001,
            "league_id": 9,
            "season_id": 27903,
            "stage_id": 77480001,
            "group_id": None,
            "team_id": 65,
            "type_id": 190,
            "value": 4,
            "calc_type": "-",
            "active": True,
        }
    ]


def test_current_table_stage_wins_over_later_pending_stage() -> None:
    stages = [
        {"id": 10, "sort_order": 1, "is_current": True, "pending": False},
        {"id": 20, "sort_order": 2, "is_current": False, "pending": True},
    ]
    standings = [{"stage_id": 10}, {"stage_id": 20}]

    assert selected_stage(stages, standings) == 10


def test_latest_finished_table_is_used_when_current_knockout_has_no_table() -> None:
    stages = [
        {"id": 10, "sort_order": 1, "is_current": False, "pending": False},
        {"id": 20, "sort_order": 2, "is_current": True, "pending": False},
    ]
    standings = [{"stage_id": 10}]

    assert selected_stage(stages, standings) == 10


def test_incomplete_standing_is_rejected_instead_of_publishing_partial_data() -> None:
    target = SeasonTarget(league_id=9, season_id=27903, start_date="2026-08-01")
    rows = [
        standing(
            65,
            6,
            27,
            played=16,
            wins=9,
            draws=4,
            losses=3,
            goals_for=31,
            goals_against=15,
        ),
        standing(
            66,
            5,
            28,
            played=16,
            wins=8,
            draws=4,
            losses=4,
            goals_for=25,
            goals_against=18,
        ),
    ]
    rows[0]["details"] = [detail for detail in rows[0]["details"] if detail["type_id"] != 134]

    with pytest.raises(ValueError, match="missing details"):
        normalize_standings(target, 77480001, rows)


def test_duplicate_team_is_rejected() -> None:
    target = SeasonTarget(league_id=9, season_id=27903, start_date="2026-08-01")
    row = standing(
        65,
        6,
        27,
        played=16,
        wins=9,
        draws=4,
        losses=3,
        goals_for=31,
        goals_against=15,
    )
    duplicate = {**row, "id": 900999, "position": 7}

    with pytest.raises(ValueError, match="duplicate team"):
        normalize_standings(target, 77480001, [row, duplicate])


def test_grouped_table_preserves_provider_group_identity_and_name() -> None:
    target = SeasonTarget(league_id=9, season_id=27903, start_date="2026-08-01")
    west = standing(
        65, 1, 27, played=16, wins=9, draws=4, losses=3, goals_for=31, goals_against=15,
    )
    east = standing(
        66, 1, 28, played=16, wins=8, draws=4, losses=4, goals_for=25, goals_against=18,
    )
    west.update({"group_id": 253478, "group": {"id": 253478, "name": "Western Conference"}})
    east.update({"group_id": 253479, "group": {"id": 253479, "name": "Eastern Conference"}})

    normalized = normalize_standings(target, 77480001, [west, east])

    assert [(row["group_id"], row["group_name"], row["position"]) for row in normalized] == [
        (253478, "Western Conference", 1),
        (253479, "Eastern Conference", 1),
    ]


def test_grouped_table_fails_closed_without_group_include() -> None:
    target = SeasonTarget(league_id=9, season_id=27903, start_date="2026-08-01")
    rows = [
        standing(65, 1, 27, played=16, wins=9, draws=4, losses=3, goals_for=31, goals_against=15),
        standing(66, 2, 28, played=16, wins=8, draws=4, losses=4, goals_for=25, goals_against=18),
    ]
    rows[0]["group_id"] = 253478

    with pytest.raises(ValueError, match="missing the requested group include"):
        normalize_standings(target, 77480001, rows)


def test_fixture_team_completeness_requires_every_real_participant() -> None:
    target = SeasonTarget(league_id=9, season_id=27903, start_date="2026-08-01")
    standings = [
        {"team_id": 65},
        {"team_id": 66},
    ]

    verify_fixture_team_completeness(target, standings, {65, 66})

    with pytest.raises(ValueError, match=r"missing fixture teams.*67"):
        verify_fixture_team_completeness(target, standings, {65, 66, 67})


def test_exact_provider_expectation_guards_southampton_contract() -> None:
    target = SeasonTarget(league_id=9, season_id=27903, start_date="2026-08-01")
    standings = [{"team_id": 65, "position": 6, "points": 27}]
    expectations = parse_expectations(["27903:65:6:27"])

    verify_expectations(target, standings, expectations)

    with pytest.raises(ValueError, match="standing expectation failed"):
        verify_expectations(target, standings, parse_expectations(["27903:65:3:31"]))


def test_routine_target_scope_is_current_only_not_implicit_historical_backfill() -> None:
    cursor = RecordingCursor()

    targets = load_targets(cursor, [9], [])

    assert targets == [SeasonTarget(league_id=9, season_id=27903, start_date="2026-08-01")]
    assert "season_rank = 1" in cursor.query
    assert "official_team_standings" not in cursor.query
    assert cursor.params == ([9], False)


def test_recent_final_filter_recovers_stale_leagues_regardless_of_final_age() -> None:
    class RecentFinalCursor(RecordingCursor):
        def fetchall(self):
            return [(8, 28083)]

    cursor = RecentFinalCursor()
    targets = [
        SeasonTarget(league_id=8, season_id=28083, start_date="2026-08-01"),
        SeasonTarget(league_id=9, season_id=27903, start_date="2026-08-01"),
    ]

    selected = filter_targets_with_recent_finals(cursor, targets, 36, 6)

    assert selected == [targets[0]]
    assert "upper(coalesce(f.status, f.status_code" in cursor.query
    assert "f.home_score is not null" in cursor.query
    assert "official_team_standings" in cursor.query
    assert "rf.latest_final_at > ls.fetched_at" in cursor.query
    assert "f.starting_at >= now()" not in cursor.query
    assert cursor.params == (6,)
