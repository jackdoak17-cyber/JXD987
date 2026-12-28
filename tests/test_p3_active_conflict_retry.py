from __future__ import annotations

from scripts.p3_active_conflict_retry import capture, matching_events, source_identity


class Source:
    def __init__(self, state="NS"):
        self.state = state
        self.calls = 0

    def request(self, method, endpoint, params):
        self.calls += 1
        return {"data": {"id": 19719930, "league_id": 591, "starting_at": "2026-12-20 15:30:00",
            "participants": [{"id": 10655, "meta": {"location": "home"}},
                             {"id": 462, "meta": {"location": "away"}}],
            "state": {"short_name": self.state}}}


class Odds:
    def __init__(self, events, response):
        self.events = events
        self.response = response
        self.calls = []

    def request(self, endpoint, params):
        self.calls.append(endpoint)
        return self.events if endpoint == "events" else self.response


FIXTURE = {"fixture_id": 19719930, "league_id": 591,
           "starting_at": "2026-12-20T15:30:00Z", "home_team_id": 10655,
           "away_team_id": 462, "home_team_name": "Thun", "away_team_name": "Sion"}
SCOPE = {"p3_fixture_ids": []}
CORRECT = {"id": 9001, "status": "pending", "date": "2026-12-20T15:30:00Z", "home": "FC Thun", "away": "FC Sion"}
WRONG_DATE = {"id": 74379884, "status": "pending", "date": "2026-12-19T14:00:00Z", "home": "FC Thun", "away": "FC Sion"}


def test_exact_fixture_retry_recovers_only_the_correct_date_pair():
    assert matching_events([WRONG_DATE, CORRECT], FIXTURE) == [
        {"event_id": 9001, "date": "2026-12-20T15:30:00+00:00", "home": "FC Thun", "away": "FC Sion"}]
    odds = Odds([CORRECT], [{"id": 9001, "bookmakers": {}}])
    result = capture({"fixture_id": 19719930}, FIXTURE, SCOPE, Source(), odds)
    assert result["status"] == "matched"
    assert result["event"]["event_id"] == 9001
    assert odds.calls == ["events", "odds/multi"]


def test_wrong_date_keeps_hold_and_final_fixture_needs_no_odds_api():
    odds = Odds([WRONG_DATE], [])
    result = capture({"fixture_id": 19719930}, FIXTURE, SCOPE, Source(), odds)
    assert result["status"] == "unmatched"
    assert odds.calls == ["events"]
    final_odds = Odds([], [])
    final = capture({"fixture_id": 19719930}, FIXTURE, SCOPE, Source("FT"), final_odds)
    assert final["status"] == "official_final"
    assert final_odds.calls == []


def test_exact_odds_response_accepts_string_id_but_rejects_unrelated_event():
    string_id = capture({"fixture_id": 19719930}, FIXTURE, SCOPE, Source(),
                        Odds([CORRECT], [{"id": "9001", "bookmakers": {}}]))
    assert string_id["odds_response_status"] == "received"
    wrong_event = capture({"fixture_id": 19719930}, FIXTURE, SCOPE, Source(),
                          Odds([CORRECT], [{"id": "9002", "bookmakers": {}}]))
    assert wrong_event["status"] == "source_or_provider_error"


def test_source_identity_or_scope_mismatch_cannot_release_hold():
    source = Source()
    odds = Odds([CORRECT], [{"id": 9001}])
    in_scope = capture({"fixture_id": 19719930}, FIXTURE, {"p3_fixture_ids": [19719930]}, source, odds)
    assert in_scope["status"] == "in_p3_scope"
    assert source.calls == 0
    bad = {**FIXTURE, "home_team_id": 100}
    assert not source_identity(source.request("GET", "fixture", {})["data"], bad)
    assert capture({"fixture_id": 19719930}, bad, SCOPE, source, odds)["status"] == "source_mismatch"


def test_retry_does_not_release_on_live_or_changed_events():
    for status in ("live", "finished", "cancelled", None):
        assert matching_events([{**CORRECT, "status": status}], FIXTURE) == []
    changed = Odds([CORRECT], [{"id": 9001, "status": "live", "bookmakers": {}}])
    assert capture({"fixture_id": 19719930}, FIXTURE, SCOPE, Source(), changed)["status"] == "source_or_provider_error"
    midnight = {**FIXTURE, "starting_at": "2026-12-20T00:00:00Z"}
    assert matching_events([{**CORRECT, "date": "2026-12-19T23:00:00Z"}], midnight) == []
