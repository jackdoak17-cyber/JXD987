"""Certify one isolated P3 event-date conflict against the complete source scope.

This module only classifies a freshly captured report. It never treats an
unmatched event, failed provider request, or missing quote as an exclusion.
"""

from __future__ import annotations

import hashlib
import json
from datetime import datetime, timedelta, timezone
from scripts.fixture_placeholder_policy import MAX_PENDING_REFRESH_AGE, expected_unresolved_placeholder, resolved_provider_identity

POLICY_VERSION = "p3-identity-isolation-v1"
MAX_CONFLICTS = 1
MAX_SOURCE_AGE = timedelta(minutes=30)
MAX_REPORT_AGE = timedelta(hours=6)
MAX_EVENT_DRIFT = timedelta(hours=3)  # config/odds_api_matcher_contract.json


def scope_sha256(scope: dict) -> str:
    payload = {
        "p3_fixture_ids": scope.get("p3_fixture_ids"),
        "canonical_p3_starting_at": scope.get("canonical_p3_starting_at"),
        "canonical_pending_placeholder_resolutions": scope.get("canonical_pending_placeholder_resolutions", []),
    }
    return hashlib.sha256(json.dumps(payload, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def _instant(value: object) -> datetime:
    parsed = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    if parsed.tzinfo is None:
        raise ValueError("identity evidence has no timezone")
    return parsed.astimezone(timezone.utc)


def certify(report: dict, scope: dict, now: datetime) -> list[dict]:
    """Return certified conflicts or raise, preserving the full P3 denominator."""
    if now.tzinfo is None:
        raise ValueError("current time has no timezone")
    now = now.astimezone(timezone.utc)
    if report.get("identity_isolation_policy_version") != POLICY_VERSION:
        raise ValueError("P3 isolation policy is absent or stale")
    if report.get("priority") != "p3" or scope.get("source") != "public.fixtures":
        raise ValueError("P3 report or source has the wrong lane")
    if scope.get("ok") is not True or scope.get("provider_refresh_incomplete") is True or scope.get("reconcile_request_limit_exceeded") is True:
        raise ValueError("P3 source reconciliation did not finish cleanly")
    source_at = _instant(scope.get("observed_at"))
    report_at = _instant(report.get("generated_at"))
    if not timedelta(0) <= now - source_at <= MAX_SOURCE_AGE:
        raise ValueError("P3 source observation is stale")
    if not timedelta(0) <= now - report_at <= MAX_REPORT_AGE:
        raise ValueError("P3 provider observation is stale")
    if report.get("canonical_scope_sha256") != scope_sha256(scope):
        raise ValueError("P3 canonical fixture scope changed")
    if any(report.get(key) for key in ("errors", "warnings", "coverage_gaps", "market_parse_gaps")):
        raise ValueError("P3 provider capture is incomplete")
    if any(scope.get(key) for key in ("missing_fixture_ids", "unresolved_kickoff_drift_ids", "unresolved_fixture_ids", "unresolved_placeholder_evidence_ids")):
        raise ValueError("P3 canonical scope is incomplete")

    source_ids = scope.get("p3_fixture_ids")
    kickoffs = scope.get("canonical_p3_starting_at")
    eligibility = report.get("fixture_eligibility")
    rows = report.get("moneyline_coverage")
    if not isinstance(source_ids, list) or not isinstance(kickoffs, dict) or not isinstance(eligibility, dict) or not isinstance(rows, list):
        raise ValueError("P3 denominator is missing")
    if any(type(value) is not int or value <= 0 for value in source_ids) or len(set(source_ids)) != len(source_ids):
        raise ValueError("P3 source IDs are invalid")
    if set(kickoffs) != {str(value) for value in source_ids}:
        raise ValueError("P3 source kickoffs are incomplete")
    pending_rows = scope.get("canonical_pending_placeholder_resolutions", [])
    if not isinstance(pending_rows, list):
        raise ValueError("P3 pending placeholder evidence is malformed")
    pending_ids: set[int] = set()
    for evidence in pending_rows:
        if not isinstance(evidence, dict) or type(evidence.get("fixture_id")) is not int:
            raise ValueError("P3 pending placeholder identity is malformed")
        fixture_id = evidence["fixture_id"]
        source, provider = evidence.get("source"), evidence.get("provider")
        if (fixture_id in pending_ids or fixture_id not in source_ids
                or not isinstance(source, dict) or not isinstance(provider, dict)
                or source.get("fixture_id") != fixture_id or provider.get("fixture_id") != fixture_id
                or provider.get("provider_observed_at") != evidence.get("provider_refreshed_at")
                or source.get("starting_at") != kickoffs[str(fixture_id)]
                or not expected_unresolved_placeholder(source, now)
                or not resolved_provider_identity(provider, now)):
            raise ValueError("P3 pending placeholder evidence disagrees")
        refreshed = _instant(evidence.get("provider_refreshed_at"))
        if not timedelta(0) <= source_at - refreshed <= timedelta(minutes=30) or not timedelta(0) <= now - refreshed <= MAX_PENDING_REFRESH_AGE:
            raise ValueError("P3 pending placeholder provider observation is stale")
        pending_ids.add(fixture_id)
    eligible = eligibility.get("eligible_fixture_ids")
    excluded = eligibility.get("excluded")
    if not isinstance(eligible, list) or not isinstance(excluded, list):
        raise ValueError("P3 eligibility is incomplete")
    eligible_ids = set(eligible)
    excluded_ids = {row.get("fixture_id") for row in excluded if isinstance(row, dict)}
    if (len(eligible_ids) != len(eligible) or len(excluded_ids) != len(excluded)
            or eligible_ids & excluded_ids or eligible_ids | excluded_ids != set(source_ids)):
        raise ValueError("P3 eligibility does not account for source scope")
    pending_excluded = {row.get("fixture_id") for row in excluded if isinstance(row, dict)
                        and row.get("reason") == "canonical_placeholder_pending"}
    if pending_excluded != pending_ids:
        raise ValueError("P3 pending placeholder exclusion disagrees with source")
    covered = {row.get("fixture_id") for row in rows if isinstance(row, dict)}
    if len(covered) != len(rows) or covered != eligible_ids or report.get("fixtures_in_scope") != len(eligible_ids):
        raise ValueError("P3 provider coverage does not account for eligible fixtures")

    conflicts: list[dict] = []
    matched_count = 0
    for row in rows:
        fixture_id = row["fixture_id"]
        status = row.get("matching_status")
        if status == "matched":
            event = row.get("event")
            if (not isinstance(event, dict) or type(row.get("event_id")) is not int
                    or row.get("odds_response_status") not in {"received", "empty"}):
                raise ValueError("P3 matched event identity is incomplete")
            if abs(_instant(event.get("date")) - _instant(kickoffs[str(fixture_id)])) > MAX_EVENT_DRIFT:
                raise ValueError("P3 matched event has the wrong date")
            matched_count += 1
            continue
        if status == "provider_gap":
            raise ValueError(f"P3 unexplained provider event gap for fixture {fixture_id}")
        if status != "identity_conflict":
            raise ValueError(f"P3 unexplained event identity for fixture {fixture_id}")
        stale = row.get("stale_event_candidates")
        probe = row.get("provider_event_probe")
        source_dt = _instant(kickoffs[str(fixture_id)])
        if (len(conflicts) >= MAX_CONFLICTS or not isinstance(stale, list) or len(stale) != 1
                or not isinstance(probe, dict) or probe.get("endpoint") != "events"
                or probe.get("response_status") != "ok" or type(probe.get("events_returned")) is not int
                or probe["events_returned"] < 0 or row.get("event_id") is not None
                or row.get("candidate_event_ids") != [] or row.get("odds_response_status") != "not_applicable"):
            raise ValueError("P3 identity conflict is not isolated")
        expected_from = source_dt.strftime("%Y-%m-%dT00:00:00Z")
        expected_to = source_dt.strftime("%Y-%m-%dT23:59:59Z")
        if probe.get("from") != expected_from or probe.get("to") != expected_to:
            raise ValueError("P3 conflict probe used the wrong source date")
        candidate = stale[0]
        if (not isinstance(candidate, dict) or type(candidate.get("event_id")) is not int
                or not str(candidate.get("home") or "").strip() or not str(candidate.get("away") or "").strip()):
            raise ValueError("P3 stale event identity is incomplete")
        event_dt = _instant(candidate.get("date"))
        if abs(event_dt - source_dt) <= MAX_EVENT_DRIFT:
            raise ValueError("P3 stale event date is within the allowed match window")
        conflicts.append({
            "fixture_id": fixture_id,
            "league_id": row["league_id"],
            "source_starting_at": source_dt.isoformat(),
            "provider_event_id": candidate["event_id"],
            "provider_starting_at": event_dt.isoformat(),
            "source_observed_at": source_at.isoformat(),
            "provider_observed_at": report_at.isoformat(),
        })
    if matched_count != report.get("events_matched"):
        raise ValueError("P3 matched-event count disagrees with coverage")
    return conflicts
