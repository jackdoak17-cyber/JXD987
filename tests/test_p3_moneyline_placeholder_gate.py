import json
import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path

from scripts.validate_moneyline_coverage import (
    evaluate_provider_aware_failures,
    fetch_league_coverage,
    p3_placeholder_candidates,
    validation_succeeded,
)


NOW = datetime(2026, 12, 12, 9, 27, tzinfo=timezone.utc)
MISSING_BY_LEAGUE = {
    14: [19727555],
    208: [19725985],
    944: [19778819, 19778821, 19778830, 19778832, 19778836],
    968: [19719161, 19719163, *range(19719201, 19719211)],
}
PLACEHOLDER = 19914176


def report():
    ids = [fixture_id for group in MISSING_BY_LEAGUE.values() for fixture_id in group]
    return {
        "generated_at": (NOW - timedelta(minutes=1)).isoformat(),
        "fixture_eligibility": {
            "policy_version": "provider-placeholder-v1",
            "scope_sha256": "a" * 64,
            "eligible_fixture_ids": ids,
            "excluded": [{
                "fixture_id": PLACEHOLDER,
                "league_id": 779,
                "reason": "fresh_provider_placeholder",
                "provider_observed_at": (NOW - timedelta(minutes=6)).isoformat(),
            }],
        },
        "moneyline_coverage": [{"fixture_id": fixture_id} for fixture_id in ids],
    }


def candidates(data):
    with tempfile.TemporaryDirectory() as temp:
        path = Path(temp) / "p3-report.json"
        path.write_text(json.dumps(data), encoding="utf-8")
        return p3_placeholder_candidates(str(path), NOW, 6)


class P3MoneylinePlaceholderGateTests(unittest.TestCase):
    def test_coverage_sql_rechecks_current_fixture_before_exclusion(self):
        class Cursor:
            def __enter__(self):
                return self

            def __exit__(self, *_args):
                return False

            def execute(self, query, params):
                self.query, self.params = query, params

            def fetchall(self):
                return []

        class Connection:
            def __init__(self):
                self.current = Cursor()

            def cursor(self, **_kwargs):
                return self.current

        conn = Connection()
        self.assertEqual(fetch_league_coverage(conn, [779], 7, 1, 500, candidates(report())), [])
        self.assertIn("certified.fixture_id = f.id and certified.league_id = f.league_id", conn.current.query)
        for field in ("provider_placeholder", "provider_participant_placeholder",
                      "provider_observed_at", "home_score", "away_score",
                      "home_ht_score", "away_ht_score"):
            self.assertIn(f"f.{field}", conn.current.query)
        self.assertIn([PLACEHOLDER], conn.current.params)
        self.assertIn([779], conn.current.params)

    def test_archived_20_fixture_shape_passes_only_after_certified_placeholder_exclusion(self):
        certified = candidates(report())
        self.assertEqual([(item["fixture_id"], item["league_id"]) for item in certified], [(PLACEHOLDER, 779)])
        self.assertEqual(certified[0]["policy_version"], "provider-placeholder-v1")
        self.assertEqual(certified[0]["scope_sha256"], "a" * 64)
        evidence = {
            fixture_id: {
                "fixture_id": fixture_id,
                "matching_status": "matched",
                "event_id": fixture_id,
                "odds_response_status": "received",
                "supported_moneyline_bookmakers": [],
            }
            for group in MISSING_BY_LEAGUE.values() for fixture_id in group
        }
        leagues = [
            {"league_id": league_id, "fixtures_in_window": len(ids) + 1,
             "fixtures_with_complete_moneyline": 1, "missing_fixture_ids": ids}
            for league_id, ids in MISSING_BY_LEAGUE.items()
        ]
        leagues.append({"league_id": 779, "fixtures_in_window": 2,
                        "fixtures_with_complete_moneyline": 2, "missing_fixture_ids": []})
        failures, gaps, pipeline, unresolved = evaluate_provider_aware_failures(leagues, evidence, 100)
        self.assertEqual(len(gaps), 19)
        self.assertEqual((failures, pipeline, unresolved), ([], [], []))
        self.assertTrue(validation_succeeded(failures, []))
        leagues[-1] = {"league_id": 779, "fixtures_in_window": 3,
                       "fixtures_with_complete_moneyline": 2, "missing_fixture_ids": [PLACEHOLDER]}
        failures, _, _, unresolved = evaluate_provider_aware_failures(leagues, evidence, 100)
        self.assertEqual([item["fixture_id"] for item in unresolved], [PLACEHOLDER])
        self.assertFalse(validation_succeeded(failures, []))

    def test_stale_or_incomplete_scope_cannot_exclude(self):
        for change in ("stale", "missing_row", "eligible_overlap", "wrong_policy", "unknown_reason"):
            data = report()
            scope = data["fixture_eligibility"]
            if change == "stale":
                data["generated_at"] = (NOW - timedelta(hours=7)).isoformat()
            elif change == "missing_row":
                data["moneyline_coverage"].pop()
            elif change == "eligible_overlap":
                scope["eligible_fixture_ids"].append(PLACEHOLDER)
                data["moneyline_coverage"].append({"fixture_id": PLACEHOLDER})
            elif change == "wrong_policy":
                scope["policy_version"] = "other"
            else:
                scope["excluded"][0]["reason"] = "unknown"
            with self.subTest(change=change):
                self.assertEqual(candidates(data), [])

    def test_offered_but_missing_and_incomplete_response_still_fail(self):
        fixture_id = 19727555
        leagues = [{"league_id": 14, "fixtures_in_window": 2,
                    "fixtures_with_complete_moneyline": 1, "missing_fixture_ids": [fixture_id]}]
        offered = {fixture_id: {"matching_status": "matched", "event_id": 123,
                                "odds_response_status": "received",
                                "supported_moneyline_bookmakers": ["Bet365"]}}
        failures, gaps, pipeline, unresolved = evaluate_provider_aware_failures(leagues, offered, 100)
        self.assertEqual((len(failures), len(gaps), len(pipeline), len(unresolved)), (1, 0, 1, 0))
        incomplete = {fixture_id: {**offered[fixture_id], "odds_response_status": "invalid"}}
        failures, gaps, pipeline, unresolved = evaluate_provider_aware_failures(leagues, incomplete, 100)
        self.assertEqual((len(failures), len(gaps), len(pipeline), len(unresolved)), (1, 0, 0, 1))


if __name__ == "__main__":
    unittest.main()
