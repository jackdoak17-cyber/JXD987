from datetime import datetime, timedelta, timezone
import copy
import unittest
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

from scripts.history_review import keeper_conflict, event_conflict, provider_key, review


def fixture():
    def player(i, role, minutes):
        return dict(id=i, team_id=1, player_id=i, position_id=24, type_id=role,
                    details=[dict(type_id=119, data=dict(value=minutes))])
    return dict(id=5, state_id=5, league_id=2, season_id=3, starting_at="2026-01-01",
                lineups=[player(1, 11, 79), player(2, 12, 11)],
                participants=[dict(id=1, meta=dict(location="home"))],
                statistics=[dict(type_id=52, data=dict(value=0))], scores=[dict(participant_id=1,type_id=1,score=dict(goals=0))], periods=[dict(type_id=1)],
                events=[dict(type_id=18, participant_id=1, player_id=2, related_player_id=1, minute=79)])


class TestHistory(unittest.TestCase):
    def test_keeper(self):
        data = fixture()
        for a, b, expected in [(90, 90, True), (79, 11, False), (90, 0, False), (60, 30, False), (105, 16, False)]:
            for player, minutes in zip(data["lineups"], [a, b]):
                player["details"][0]["data"]["value"] = minutes
            self.assertEqual(keeper_conflict(data), expected)
        data["lineups"][1]["team_id"] = 2
        self.assertFalse(keeper_conflict(data))

    def test_evidence(self):
        data = fixture()
        original = provider_key(data)
        data["lineups"].reverse()
        data["updated_at"] = "later"
        self.assertEqual(original, provider_key(data))
        self.assertIsNone(event_conflict(data))
        for field, attr, value in [("events", "minute", 67), ("lineups", "player_id", None),
                                   ("lineups", "player_id", 1), ("lineups", "team_id", 2)]:
            changed = copy.deepcopy(data)
            changed[field][0][attr] = value
            self.assertNotEqual(original, provider_key(changed))
            self.assertTrue(event_conflict(changed))
        data["events"].append(dict(type_id=15, participant_id=2, player_id=2))
        data["lineups"][0]["details"].append(dict(type_id=324, data=dict(value=1)))
        self.assertIsNone(event_conflict(data))

    def test_spaced_observations(self):
        now = datetime.now(timezone.utc)
        data = fixture()
        key = provider_key(data)
        for prior, version, age, previous, decision in [
            (key, "v", 15, "retained", "retained"), (key, "v", 15, "matched", "matched"),
            ("old", "v", 16, "matched", "checking"), (key, "stale", 18, "retained", "checking"),
            (key, "v", 14, "checking", "checking"), (key, "v", 15, "checking", "matched"),
        ]:
            db = MagicMock()
            db.cursor.return_value.__enter__.return_value.fetchone.side_effect = [
                (1, "verified", prior, previous, "reason", now-timedelta(minutes=age), now, "v", version, 1, key, "v", "matched", "original"),
                (now+timedelta(days=7),)]
            with patch("scripts.history_review.compare", return_value=None) as stage:
                result = review(db, 5, data, SimpleNamespace(finished=True, status="ready"))
                self.assertEqual(result[-1], decision)
                self.assertEqual(stage.called, previous == "checking" and age >= 15)

    def test_errors_surface(self):
        db = MagicMock()
        db.cursor.return_value.__enter__.return_value.execute.side_effect = RuntimeError("offline")
        with self.assertRaises(RuntimeError):
            review(db, 5, fixture(), None)

    def test_new_finding_and_changed_hold(self):
        now = datetime.now(timezone.utc)
        data = fixture()
        assessment = SimpleNamespace(finished=True, status="ready")
        db = MagicMock()
        cur = db.cursor.return_value.__enter__.return_value
        cur.fetchone.return_value = None
        self.assertIsNone(review(db, 5, data, assessment))
        self.assertEqual(cur.execute.call_count, 1)
        for original, conflict in [("retained", None), ("matched", "fixture_players")]:
            cur.fetchone.side_effect = [
                (1, "verified", provider_key(data), "checking", "reason", now-timedelta(days=1),
                 now, "v", "v", 1, "before", "v", original, "evidence"), (now,)]
            with patch("scripts.history_review.compare", return_value=conflict):
                self.assertEqual(review(db, 5, data, assessment)[-1], "checking")

    def test_missing_entry(self):
        data = fixture()
        data["events"].clear()
        self.assertTrue(event_conflict(data))

    def test_ratio_rebuild(self):
        import sqlite3
        from scripts.rebuild_derived_leaderboard_stats import insert_player_ratio_stat
        db = sqlite3.connect(":memory:")
        db.execute("create table fixture_player_statistics(fixture_id,player_id,team_id,type_id,code,name,value,extra)")
        for player, kind, value in [(1, 98, 2), (1, 1533, 50), (2, 98, 2),
                                    (2, 1533, 50), (2, 99, 0), (3, 98, 3), (3, 99, 1)]:
            db.execute("insert into fixture_player_statistics values (1,?,1,?,null,null,?,null)",
                       (player, kind, value))
        insert_player_ratio_stat(db, 200012, "accuracy", "Cross accuracy", 99, 98, [1])
        self.assertEqual(db.execute("select player_id,value from fixture_player_statistics where type_id=200012 order by 1").fetchall(), [(2, 0), (3, 33.3333)])
        db.close()

    def test_reservation_preserves_urgent_work_and_limit(self):
        from scripts.history_review import reserve_checks
        ordinary = list(range(1, 31))
        for due in ([], [50, 51], [1, 51], [4, 5], [19, 20]):
            batch = reserve_checks(ordinary, due, 20)
            self.assertEqual(batch[:2], [1, 2])
            self.assertEqual(len(set(batch)), 20)
            self.assertTrue(set(due) <= set(batch))
        self.assertEqual(reserve_checks([], [50], 20), [50])
