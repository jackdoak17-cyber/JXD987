import unittest

from scripts.validate_moneyline_coverage import (
    evaluate_failures,
    evaluate_provider_aware_failures,
    fetch_league_coverage,
    validation_succeeded,
)


class ValidateMoneylineCoverageTests(unittest.TestCase):
    def test_restricted_fixture_source_keeps_placeholder_guard_and_odds_join(self) -> None:
        class Cursor:
            def __enter__(self):
                return self

            def __exit__(self, *_args):
                return False

            def execute(self, query, params):
                self.query = query
                self.params = params

            def fetchall(self):
                return []

        class Connection:
            def __init__(self):
                self.cur = Cursor()

            def cursor(self, **_kwargs):
                return self.cur

        candidate = [{"fixture_id": 19914176, "league_id": 779}]
        for source, table, id_column in (
            ("public", "public.fixtures", "f.id"),
            ("operations", "operations.fixture_schedule_source_evidence", "f.fixture_id"),
        ):
            with self.subTest(source=source):
                connection = Connection()
                fetch_league_coverage(
                    connection, [779], 7, 1.0, 500.0, candidate,
                    fixture_source=source,
                )
                query = connection.cur.query
                self.assertIn(f"from {table} f", query)
                self.assertIn(f"{id_column} as id", query)
                self.assertIn(f"certified.fixture_id = {id_column}", query)
                self.assertIn("f.provider_observed_at between statement_timestamp()", query)
                self.assertIn("join visible_fixtures vf on vf.id = o.fixture_id", query)
                self.assertEqual(connection.cur.params[5:7], [[19914176], [779]])

    def test_stale_supplemental_report_does_not_override_complete_fresh_evidence(self) -> None:
        self.assertTrue(
            validation_succeeded(
                failures=[],
                provider_evidence_errors=[
                    "provider evidence report is stale: /tmp/odds_sync_report_p2.json"
                ],
            )
        )

    def test_missing_fixture_evidence_still_fails_closed(self) -> None:
        self.assertFalse(
            validation_succeeded(
                failures=[{"reason": "missing fixture evidence"}],
                provider_evidence_errors=[
                    "provider evidence report is stale: /tmp/odds_sync_report_p2.json"
                ],
            )
        )

    def test_passes_when_league_meets_threshold(self) -> None:
        failures = evaluate_failures(
            [
                {
                    "league_id": 444,
                    "fixtures_in_window": 8,
                    "fixtures_with_complete_moneyline": 8,
                    "coverage_pct": 100.0,
                    "missing_fixture_ids": [],
                    "first_missing_starting_at": None,
                }
            ],
            fail_below_pct=100.0,
        )
        self.assertEqual(failures, [])

    def test_fails_when_league_drops_below_threshold(self) -> None:
        failures = evaluate_failures(
            [
                {
                    "league_id": 444,
                    "fixtures_in_window": 8,
                    "fixtures_with_complete_moneyline": 7,
                    "coverage_pct": 87.5,
                    "missing_fixture_ids": [19629715],
                    "first_missing_starting_at": "2026-04-11T12:00:00+00:00",
                }
            ],
            fail_below_pct=100.0,
        )
        self.assertEqual(len(failures), 1)
        self.assertEqual(failures[0]["league_id"], 444)
        self.assertEqual(failures[0]["missing_fixture_ids"], [19629715])

    def test_ignores_leagues_without_upcoming_fixtures(self) -> None:
        failures = evaluate_failures(
            [
                {
                    "league_id": 600,
                    "fixtures_in_window": 0,
                    "fixtures_with_complete_moneyline": 0,
                    "coverage_pct": 0.0,
                    "missing_fixture_ids": [],
                    "first_missing_starting_at": None,
                }
            ],
            fail_below_pct=100.0,
        )
        self.assertEqual(failures, [])

    def test_accepts_matched_event_without_supported_market_as_provider_gap(self) -> None:
        failures, provider_gaps, pipeline_failures, unresolved = evaluate_provider_aware_failures(
            [
                {
                    "league_id": 444,
                    "fixtures_in_window": 2,
                    "fixtures_with_complete_moneyline": 1,
                    "coverage_pct": 50.0,
                    "missing_fixture_ids": [19629715],
                }
            ],
            {
                19629715: {
                    "fixture_id": 19629715,
                    "event_id": 7001,
                    "matching_status": "matched",
                    "odds_response_status": "received",
                    "supported_moneyline_bookmakers": [],
                }
            },
            fail_below_pct=100.0,
        )

        self.assertEqual(failures, [])
        self.assertEqual([row["fixture_id"] for row in provider_gaps], [19629715])
        self.assertEqual(pipeline_failures, [])
        self.assertEqual(unresolved, [])

    def test_accepts_verified_non_empty_event_feed_without_fixture_match_as_provider_gap(self) -> None:
        failures, provider_gaps, pipeline_failures, unresolved = evaluate_provider_aware_failures(
            [
                {
                    "league_id": 651,
                    "fixtures_in_window": 2,
                    "fixtures_with_complete_moneyline": 1,
                    "coverage_pct": 50.0,
                    "missing_fixture_ids": [19667164],
                }
            ],
            {
                19667164: {
                    "fixture_id": 19667164,
                    "matching_status": "unmatched",
                    "provider_event_feed_status": "non_empty",
                    "provider_event_probe": {
                        "endpoint": "events",
                        "response_status": "ok",
                        "from": "2026-09-15T00:00:00Z",
                        "to": "2026-09-15T23:59:59Z",
                        "events_returned": 1,
                    },
                    "event_id": None,
                    "candidate_event_ids": [],
                    "odds_response_status": "not_applicable",
                    "supported_moneyline_bookmakers": [],
                }
            },
            fail_below_pct=100.0,
        )

        self.assertEqual(failures, [])
        self.assertEqual([row["fixture_id"] for row in provider_gaps], [19667164])
        self.assertEqual(pipeline_failures, [])
        self.assertEqual(unresolved, [])

    def test_keeps_usable_upstream_market_as_pipeline_failure(self) -> None:
        failures, provider_gaps, pipeline_failures, unresolved = evaluate_provider_aware_failures(
            [
                {
                    "league_id": 444,
                    "fixtures_in_window": 2,
                    "fixtures_with_complete_moneyline": 1,
                    "coverage_pct": 50.0,
                    "missing_fixture_ids": [19629715],
                }
            ],
            {
                19629715: {
                    "fixture_id": 19629715,
                    "event_id": 7001,
                    "matching_status": "matched",
                    "odds_response_status": "received",
                    "supported_moneyline_bookmakers": ["Unibet"],
                }
            },
            fail_below_pct=100.0,
        )

        self.assertEqual(len(failures), 1)
        self.assertEqual([row["fixture_id"] for row in pipeline_failures], [19629715])
        self.assertEqual(provider_gaps, [])
        self.assertEqual(unresolved, [])

    def test_accepts_valid_empty_odds_response_as_provider_gap(self) -> None:
        failures, provider_gaps, pipeline_failures, unresolved = evaluate_provider_aware_failures(
            [
                {
                    "league_id": 444,
                    "fixtures_in_window": 2,
                    "fixtures_with_complete_moneyline": 1,
                    "coverage_pct": 50.0,
                    "missing_fixture_ids": [19629715],
                }
            ],
            {
                19629715: {
                    "fixture_id": 19629715,
                    "event_id": 7001,
                    "matching_status": "matched",
                    "odds_response_status": "empty",
                    "supported_moneyline_bookmakers": [],
                }
            },
            fail_below_pct=100.0,
        )

        self.assertEqual(failures, [])
        self.assertEqual([row["fixture_id"] for row in provider_gaps], [19629715])
        self.assertEqual(pipeline_failures, [])
        self.assertEqual(unresolved, [])

    def test_accepts_only_a_valid_empty_date_scoped_event_probe_as_provider_gap(self) -> None:
        failures, provider_gaps, pipeline_failures, unresolved = evaluate_provider_aware_failures(
            [
                {
                    "league_id": 989,
                    "fixtures_in_window": 2,
                    "fixtures_with_complete_moneyline": 1,
                    "coverage_pct": 50.0,
                    "missing_fixture_ids": [19674675],
                }
            ],
            {
                19674675: {
                    "fixture_id": 19674675,
                    "odds_api_league": "china-chinese-super-league",
                    "matching_status": "provider_gap",
                    "provider_gap_reason": "no_events_for_fixture_date",
                    "provider_event_feed_status": "empty",
                    "provider_event_probe": {
                        "endpoint": "events",
                        "response_status": "ok",
                        "from": "2026-09-12T00:00:00Z",
                        "to": "2026-09-12T23:59:59Z",
                        "events_returned": 0,
                    },
                    "event_id": None,
                    "odds_response_status": "not_applicable",
                    "supported_moneyline_bookmakers": [],
                }
            },
            fail_below_pct=100.0,
        )

        self.assertEqual(failures, [])
        self.assertEqual([row["fixture_id"] for row in provider_gaps], [19674675])
        self.assertEqual(pipeline_failures, [])
        self.assertEqual(unresolved, [])

    def test_rejects_unproven_provider_gap_evidence(self) -> None:
        failures, provider_gaps, pipeline_failures, unresolved = evaluate_provider_aware_failures(
            [
                {
                    "league_id": 989,
                    "fixtures_in_window": 1,
                    "fixtures_with_complete_moneyline": 0,
                    "coverage_pct": 0.0,
                    "missing_fixture_ids": [19674675],
                }
            ],
            {
                19674675: {
                    "fixture_id": 19674675,
                    "matching_status": "provider_gap",
                    "provider_gap_reason": "no_events_for_fixture_date",
                    "provider_event_feed_status": "empty",
                    "provider_event_probe": {
                        "endpoint": "events",
                        "response_status": "ok",
                        "from": "2026-09-12T00:00:00Z",
                        "to": "2026-09-12T23:59:59Z",
                        "events_returned": 1,
                    },
                }
            },
            fail_below_pct=100.0,
        )

        self.assertEqual(len(failures), 1)
        self.assertEqual(provider_gaps, [])
        self.assertEqual(pipeline_failures, [])
        self.assertEqual([row["fixture_id"] for row in unresolved], [19674675])

    def test_missing_provider_evidence_fails_closed(self) -> None:
        failures, provider_gaps, pipeline_failures, unresolved = evaluate_provider_aware_failures(
            [
                {
                    "league_id": 444,
                    "fixtures_in_window": 2,
                    "fixtures_with_complete_moneyline": 1,
                    "coverage_pct": 50.0,
                    "missing_fixture_ids": [19629715],
                }
            ],
            {},
            fail_below_pct=100.0,
        )

        self.assertEqual(len(failures), 1)
        self.assertEqual(provider_gaps, [])
        self.assertEqual(pipeline_failures, [])
        self.assertEqual([row["fixture_id"] for row in unresolved], [19629715])


if __name__ == "__main__":
    unittest.main()
