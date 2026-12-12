import unittest
from datetime import datetime, timedelta, timezone

from scripts.moneyline_shadow_diagnostics import diagnose


NOW = datetime(2026, 12, 12, 8, 30, tzinfo=timezone.utc)
STAMP = (NOW - timedelta(minutes=10)).isoformat()
BOOKS = ["Bet365", "Paddy Power", "Unibet UK", "BetMGM UK"]
INCIDENT = {
    14: [19727555],
    208: [19725985],
    944: [19778819, 19778821, 19778830, 19778832, 19778836],
    968: [19719161, 19719163, *range(19719201, 19719211)],
    779: [19914176],
}


def snapshots():
    fixtures = []
    stored = []
    leagues = []
    for league_id, ids in INCIDENT.items():
        leagues.append({"league_id": league_id, "missing_fixture_ids": ids})
        for fixture_id in ids:
            placeholder = fixture_id == 19914176
            fixtures.append({
                "fixture_id": fixture_id,
                "league_id": league_id,
                "starting_at": "2026-12-18T00:00:00Z",
                "status": "NS",
                "home_score": None,
                "away_score": None,
                "provider_placeholder": placeholder,
                "provider_participant_placeholder": placeholder,
                "provider_observed_at": STAMP,
            })
            stored.append({"fixture_id": fixture_id, "has_home": False, "has_draw": False, "has_away": False})
    fixture_source = {"generated_at": STAMP, "complete": True, "commitments": {"league_ids": list(INCIDENT), "bookmakers": BOOKS}, "fixtures": fixtures}
    schedule = {"generated_at": STAMP, "complete": True, "fixture_ids": [f["fixture_id"] for f in fixtures if f["fixture_id"] != 19914176]}
    coverage = {"ok": False, "leagues": leagues}
    stored_moneyline = {"generated_at": STAMP, "complete": True, "fixtures": stored}
    return fixture_source, schedule, coverage, stored_moneyline


def raw(fixture_id, league_id, offers):
    return {
        "fixture_id": fixture_id,
        "league_id": league_id,
        "observed_at": STAMP,
        "source_kind": "independently_decoded_raw_response",
        "raw_response_sha256": "a" * 64,
        "event_match_status": "matched",
        "event_id": 72342482,
        "event_starting_at": "2026-12-18T00:00:00Z",
        "event_identity_verified": True,
        "response_kind": "full_snapshot",
        "http_status": 200,
        "response_complete": True,
        "event_present": True,
        "bookmakers_payload_kind": "object",
        "event_ids_requested": [72342482],
        "markets_requested": None,
        "bookmakers_requested": BOOKS,
        "offers": offers,
    }


def run(*snapshots, raw_observations=None, canonical_state="missing"):
    return diagnose(*snapshots, raw_observations, {"state": canonical_state}, NOW)


class MoneylineShadowDiagnosticsTests(unittest.TestCase):
    def test_replays_twenty_as_nineteen_unknown_and_one_placeholder(self):
        result = run(*snapshots())
        states = {row["fixture_id"]: row["state"] for row in result["findings"]}
        self.assertEqual(len(states), 20)
        self.assertEqual(sum(state == "unknown_offer_evidence" for state in states.values()), 19)
        self.assertEqual(states[19914176], "provider_placeholder")
        self.assertIn("canonical_provider_report_missing", result["diagnostic_alerts"])
        self.assertFalse(result["existing_coverage_ok"])

    def test_complete_raw_no_offer_is_only_shadow_unavailable(self):
        result = run(*snapshots(), raw_observations={"observations": [raw(19727555, 14, [])]})
        states = {row["fixture_id"]: row["state"] for row in result["findings"]}
        self.assertEqual(states[19727555], "scoped_no_offer_observed")
        self.assertEqual(states[19725985], "unknown_offer_evidence")

    def test_offered_three_way_price_dropped_from_storage_is_detected(self):
        offers = [{"bookmaker": "Bet365", "side": side, "price_decimal": 2.1} for side in ("home", "draw", "away")]
        result = run(*snapshots(), raw_observations={"observations": [raw(19727555, 14, offers)]})
        state = next(row["state"] for row in result["findings"] if row["fixture_id"] == 19727555)
        self.assertEqual(state, "offered_but_missing")

    def test_partial_or_stale_response_cannot_prove_no_offer(self):
        incomplete = raw(19727555, 14, [])
        incomplete["response_complete"] = False
        stale = raw(19725985, 208, [])
        stale["observed_at"] = (NOW - timedelta(hours=7)).isoformat()
        result = run(*snapshots(), raw_observations={"observations": [incomplete, stale]})
        states = {row["fixture_id"]: row["state"] for row in result["findings"]}
        self.assertEqual(states[19727555], "unknown_offer_evidence")
        self.assertEqual(states[19725985], "unknown_offer_evidence")

    def test_omitted_event_or_non_ml_market_scope_is_unknown(self):
        omitted = raw(19727555, 14, [])
        omitted["event_present"] = False
        wrong_market = raw(19725985, 208, [])
        wrong_market["markets_requested"] = ["Totals"]
        result = run(*snapshots(), raw_observations={"observations": [omitted, wrong_market]})
        states = {row["fixture_id"]: row["state"] for row in result["findings"]}
        self.assertEqual(states[19727555], "unknown_offer_evidence")
        self.assertEqual(states[19725985], "unknown_offer_evidence")

    def test_conflicting_duplicate_observation_cannot_prove_no_offer(self):
        first = raw(19727555, 14, [])
        second = raw(19727555, 14, [{"bookmaker": "Bet365", "side": "home", "price_decimal": 2.1}])
        result = run(*snapshots(), raw_observations={"observations": [first, second]})
        row = next(row for row in result["findings"] if row["fixture_id"] == 19727555)
        self.assertEqual(row["state"], "unknown_offer_evidence")

    def test_provider_fixture_missing_from_schedule_is_kept(self):
        source, schedule, coverage, stored = snapshots()
        schedule["fixture_ids"].remove(19727555)
        result = run(source, schedule, coverage, stored)
        row = next(row for row in result["findings"] if row["fixture_id"] == 19727555)
        self.assertTrue(row["schedule_omission"])
        self.assertEqual(row["state"], "unknown_offer_evidence")

    def test_scored_fixture_cannot_use_placeholder_exemption(self):
        source, schedule, coverage, stored = snapshots()
        fixture = next(row for row in source["fixtures"] if row["fixture_id"] == 19914176)
        fixture["home_score"] = 1
        result = run(source, schedule, coverage, stored)
        row = next(row for row in result["findings"] if row["fixture_id"] == 19914176)
        self.assertEqual(row["state"], "unknown_offer_evidence")

    def test_complete_stored_price_is_positive_control(self):
        source, schedule, coverage, stored = snapshots()
        row = next(row for row in stored["fixtures"] if row["fixture_id"] == 19727555)
        row.update(has_home=True, has_draw=True, has_away=True)
        coverage["leagues"][0]["missing_fixture_ids"] = []
        result = run(source, schedule, coverage, stored)
        finding = next(row for row in result["findings"] if row["fixture_id"] == 19727555)
        self.assertEqual(finding["state"], "stored_complete")
        self.assertFalse(finding["validator_disagreement"])

    def test_incomplete_schedule_cannot_assert_omission(self):
        source, schedule, coverage, stored = snapshots()
        schedule["complete"] = False
        schedule["fixture_ids"].remove(19727555)
        result = run(source, schedule, coverage, stored)
        row = next(row for row in result["findings"] if row["fixture_id"] == 19727555)
        self.assertFalse(row["schedule_omission"])
        self.assertIn("customer_schedule_invalid_or_stale", result["diagnostic_alerts"])


if __name__ == "__main__":
    unittest.main()
