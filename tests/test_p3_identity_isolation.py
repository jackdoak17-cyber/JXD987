from __future__ import annotations

from datetime import datetime, timezone

import pytest

from scripts.p3_identity_isolation import POLICY_VERSION, certify, scope_sha256, verified_frontier_collection


def evidence():
    now = datetime(2026, 12, 12, 17, 26, 40, tzinfo=timezone.utc)
    scope = {
        "source": "public.fixtures", "ok": True,
        "observed_at": "2026-12-12T17:25:33Z",
        "p3_fixture_ids": [1, 2, 3],
        "canonical_p3_starting_at": {
            "1": "2026-12-20T15:30:00Z", "2": "2026-12-20T15:30:00Z", "3": "2026-12-20T15:30:00Z",
        },
        "missing_fixture_ids": [], "unresolved_kickoff_drift_ids": [],
        "unresolved_fixture_ids": [], "unresolved_placeholder_evidence_ids": [],
        "source_recovery_contract_version": 1, "source_fixture_count": 3,
        "final_source_fixture_count": 3, "initial_missing_fixture_ids": [],
        "canonical_initial_missing_starting_at": {},
        "recovered_missing_fixtures": [], "reconcile_request_count": 0,
        "provider_reconciled_count": 0, "reconcile_request_limit": 25,
    }
    matched = lambda fixture_id: {
        "fixture_id": fixture_id, "league_id": 591, "matching_status": "matched",
        "event_id": 800 + fixture_id, "candidate_event_ids": [800 + fixture_id],
        "event": {"date": "2026-12-20T15:30:00Z", "status": "pending"},
        "odds_response_status": "received",
    }
    conflict = {
        "fixture_id": 1, "league_id": 591, "matching_status": "identity_conflict",
        "event_id": None, "candidate_event_ids": [], "odds_response_status": "not_applicable",
        "provider_event_probe": {"endpoint": "events", "response_status": "ok",
                                 "from": "2026-12-20T00:00:00Z", "to": "2026-12-20T23:59:59Z", "events_returned": 2},
        "stale_event_candidates": [{"event_id": 74379884, "date": "2026-12-19T14:00:00Z", "home": "FC Thun", "away": "FC Sion"}],
    }
    report = {
        "priority": "p3", "generated_at": "2026-12-12T17:26:33Z",
        "identity_isolation_policy_version": POLICY_VERSION,
        "canonical_scope_sha256": scope_sha256(scope),
        "fixture_eligibility": {"eligible_fixture_ids": [1, 2, 3], "excluded": []},
        "moneyline_coverage": [conflict, matched(2), matched(3)],
        "fixtures_in_scope": 3, "events_matched": 2,
        "errors": [], "warnings": [], "coverage_gaps": [], "market_parse_gaps": [],
    }
    return report, scope, now


def test_one_wrong_date_isolated_with_full_denominator():
    report, scope, now = evidence()
    assert [row["fixture_id"] for row in certify(report, scope, now)] == [1]


def test_frontier_collection_must_prove_same_day_full_scope_within_budget():
    _, scope, now = evidence()
    ids = list(range(1000, 1041))
    scope.update(
        frontier_collection={"date": "2026-12-26", "complete": True, "page_count": 1, "rows": 41},
        initial_missing_fixture_ids=ids,
        canonical_initial_missing_starting_at={str(value): "2026-12-26T15:00:00Z" for value in ids},
        reconcile_request_count=len(ids),
    )
    assert verified_frontier_collection(scope, now)
    digest = scope_sha256(scope)
    scope["frontier_collection"]["page_count"] = 4
    assert not verified_frontier_collection(scope, now)
    assert scope_sha256(scope) != digest
    scope["frontier_collection"]["page_count"] = 1
    scope["canonical_initial_missing_starting_at"]["1000"] = "2026-12-25T15:00:00Z"
    assert not verified_frontier_collection(scope, now)


@pytest.mark.parametrize("mutation", [
    lambda r, s: r["moneyline_coverage"].pop(),
    lambda r, s: r["moneyline_coverage"][1].update(matching_status="provider_gap"),
    lambda r, s: r["moneyline_coverage"][1]["event"].update(date="2026-12-19T15:30:00Z"),
    lambda r, s: r["moneyline_coverage"][0]["provider_event_probe"].update(response_status="error"),
    lambda r, s: r.update(errors=["provider failed"]),
    lambda r, s: s.update(provider_refresh_incomplete=True),
    lambda r, s: s["canonical_p3_starting_at"].update({"1": "2026-12-21T15:30:00Z"}),
])
def test_unexplained_or_incomplete_capture_stays_fail_closed(mutation):
    report, scope, now = evidence()
    mutation(report, scope)
    with pytest.raises(ValueError):
        certify(report, scope, now)
