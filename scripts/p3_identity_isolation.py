"""Certify one isolated P3 event-date conflict against the complete source scope.

This module only classifies a freshly captured report. It never treats an
unmatched event, failed provider request, or missing quote as an exclusion.
"""

from __future__ import annotations

import hashlib
import json
from datetime import datetime, timedelta, timezone
from scripts.fixture_placeholder_policy import MAX_PENDING_REFRESH_AGE, expected_unresolved_placeholder, resolved_provider_identity

POLICY_VERSION = "p3-identity-isolation-v2"
MAX_CONFLICTS = 1
MAX_SOURCE_AGE = timedelta(minutes=30)
MAX_REPORT_AGE = timedelta(hours=6)
MAX_EVENT_DRIFT = timedelta(hours=3)  # config/odds_api_matcher_contract.json
MAX_HOLD_DRIFT = timedelta(hours=72)  # exactNameKickoffDriftHours in the same file
SCHEDULE_HOLD = "schedule_unconfirmed"
RECOVERY_CONTRACT_VERSION = 1
MAX_RECONCILE_IDS = 25
MAX_FRONTIER_ROWS = 100
MAX_FRONTIER_PAGES = 3


def scope_sha256(scope: dict) -> str:
    payload = {
        "p3_fixture_ids": scope.get("p3_fixture_ids"),
        "canonical_p3_starting_at": scope.get("canonical_p3_starting_at"),
        "canonical_pending_placeholder_resolutions": scope.get("canonical_pending_placeholder_resolutions", []),
        "source_recovery_contract_version": scope.get("source_recovery_contract_version"),
        "initial_missing_fixture_ids": scope.get("initial_missing_fixture_ids"),
        "canonical_initial_missing_starting_at": scope.get("canonical_initial_missing_starting_at"),
        "missing_fixture_ids": scope.get("missing_fixture_ids"),
        "recovered_missing_fixtures": scope.get("recovered_missing_fixtures"),
        "final_source_fixture_count": scope.get("final_source_fixture_count"),
    }
    if scope.get("frontier_collection") is not None:
        payload["frontier_collection"] = scope["frontier_collection"]
    return hashlib.sha256(json.dumps(payload, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def _instant(value: object) -> datetime:
    parsed = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    if parsed.tzinfo is None:
        raise ValueError("identity evidence has no timezone")
    return parsed.astimezone(timezone.utc)


def kickoff_unannounced(source_start: datetime) -> bool:
    """SportMonks stores 00:00 UTC until a kickoff time is announced."""
    return (source_start.hour, source_start.minute, source_start.second) == (0, 0, 0)


def same_day_unannounced(source_start: datetime, event_start: datetime) -> bool:
    return kickoff_unannounced(source_start) and source_start.date() == event_start.date()


def other_day_unannounced(source_start: datetime, event_start: datetime) -> bool:
    """The 00:00 date is not confirmed either: the provider lists another one."""
    return (kickoff_unannounced(source_start) and source_start.date() != event_start.date()
            and abs(event_start - source_start) <= MAX_HOLD_DRIFT)


def event_date_accepted(row: dict, source_start: datetime, event_start: datetime, same_day_ids: object) -> bool:
    """Accept a matched event near kickoff, or the recorded same-day exception.

    The report lists the fixtures matched by that exception. Their dates,
    event status and single candidate are checked again here. The list is kept
    out of the fixture rows because the coverage validator rejects a fixture
    whose P3 and P2 rows differ in any field.
    """
    if str(row["event"].get("status", "pending")).strip().lower() != "pending":
        return False
    if row.get("candidate_event_ids", [row.get("event_id")]) != [row.get("event_id")]:
        return False
    if abs(event_start - source_start) <= MAX_EVENT_DRIFT:
        return not other_day_unannounced(source_start, event_start)
    return (isinstance(same_day_ids, list) and row.get("fixture_id") in same_day_ids
            and str(row["event"].get("status") or "").strip().lower() == "pending"
            and row.get("candidate_event_ids") == [row.get("event_id")]
            and same_day_unannounced(source_start, event_start))


def verified_missing_recovery(evidence: dict, now: datetime) -> bool:
    """Prove one initially absent SQLite fixture came from this exact provider observation."""
    try:
        fixture_id = evidence["fixture_id"]
        source, provider = evidence["source"], evidence["provider"]
        started = _instant(evidence["fetch_started_at"])
        completed = _instant(evidence["fetch_completed_at"])
        observed = _instant(provider["provider_observed_at"])
        source_start = _instant(source["starting_at"])
        provider_start = _instant(provider["starting_at"])
        fields = ("league_id", "status", "status_code", "home_team_id", "away_team_id",
                  "home_score", "away_score", "home_ht_score", "away_ht_score",
                  "provider_placeholder", "provider_participant_placeholder", "has_provider_scores")
        return (
            type(fixture_id) is int and fixture_id > 0
            and source.get("fixture_id") == provider.get("fixture_id") == provider.get("raw_provider_fixture_id") == fixture_id
            and all(field in source and field in provider for field in fields)
            and all(source.get(field) == provider.get(field) for field in fields)
            and abs(source_start - provider_start) <= timedelta(seconds=1)
            and started <= observed <= completed <= now
            and now - observed <= MAX_PENDING_REFRESH_AGE
        )
    except (KeyError, TypeError, ValueError):
        return False


def verified_frontier_collection(scope: dict, source_at: datetime) -> bool:
    receipt = scope.get("frontier_collection")
    if not isinstance(receipt, dict) or receipt.get("complete") is not True:
        return False
    ids, starts = scope["initial_missing_fixture_ids"], scope["canonical_initial_missing_starting_at"]
    page_count, rows = receipt.get("page_count"), receipt.get("rows")
    try:
        frontier = (source_at + timedelta(days=14)).date()
        if receipt.get("date") != frontier.isoformat() or not (
            type(page_count) is int and 1 <= page_count <= MAX_FRONTIER_PAGES
            and type(rows) is int and 1 <= rows <= MAX_FRONTIER_ROWS
        ):
            return False
        # Keep previously captured single-collection evidence replayable.
        if "fixture_ids" not in receipt and "exact_fixture_ids" not in receipt:
            return (
                MAX_RECONCILE_IDS < len(ids) <= rows
                and len(ids) == scope["reconcile_request_count"]
                and all(_instant(starts[str(fixture_id)]).date() == frontier for fixture_id in ids)
            )
        frontier_ids, exact_ids = receipt["fixture_ids"], receipt["exact_fixture_ids"]
        if (not isinstance(frontier_ids, list) or not isinstance(exact_ids, list)
                or any(type(value) is not int or value <= 0 for value in frontier_ids + exact_ids)):
            return False
        frontier_scope = {value for value in ids if _instant(starts[str(value)]).date() == frontier}
        exact_scope = (set(ids) | set(scope["placeholder_evidence_refresh_ids"])
                       | set(scope["kickoff_drift_refresh_ids"])) - frontier_scope
        return (
            0 < len(frontier_ids) <= rows
            and len(frontier_ids) == len(frontier_scope) and set(frontier_ids) == frontier_scope
            and len(exact_ids) <= MAX_RECONCILE_IDS
            and len(exact_ids) == len(exact_scope) and set(exact_ids) == exact_scope
            and MAX_RECONCILE_IDS < scope["reconcile_request_count"] == len(frontier_ids) + len(exact_ids)
        )
    except (KeyError, TypeError, ValueError):
        return False


def _unmatched_event(row: dict, report: dict, scope: dict) -> dict:
    """Check the evidence that one provider event disagrees with the stored date."""
    fixture_id = row["fixture_id"]
    stale = row.get("stale_event_candidates")
    probe = row.get("provider_event_probe")
    source_dt = _instant(scope["canonical_p3_starting_at"][str(fixture_id)])
    if (not isinstance(stale, list) or len(stale) != 1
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
    if abs(event_dt - source_dt) <= MAX_EVENT_DRIFT and not other_day_unannounced(source_dt, event_dt):
        raise ValueError("P3 stale event date is within the allowed match window")
    return {
        "fixture_id": fixture_id,
        "league_id": row["league_id"],
        "source_starting_at": source_dt.isoformat(),
        "provider_event_id": candidate["event_id"],
        "provider_starting_at": event_dt.isoformat(),
        "source_observed_at": _instant(scope.get("observed_at")).isoformat(),
        "provider_observed_at": _instant(report.get("generated_at")).isoformat(),
    }


def schedule_holds(report: dict, scope: dict) -> list[dict]:
    """Return the fixtures whose odds are held back until their date is confirmed.

    These are not identity conflicts: the teams are certain and only an
    unannounced kickoff differs. They do not count towards MAX_CONFLICTS, and
    must never be written to the conflict table, which hides the fixture.
    """
    holds = [_unmatched_event(row, report, scope) for row in report.get("moneyline_coverage") or []
             if row.get("matching_status") == SCHEDULE_HOLD]
    if not all(other_day_unannounced(_instant(row["source_starting_at"]), _instant(row["provider_starting_at"]))
               for row in holds):
        raise ValueError("P3 held fixture does not have an unconfirmed date")
    # A pending fixture may also have an unsafe normal-window event. Withhold
    # its prices, but never use this as proof to clear an identity conflict.
    for row in report.get("moneyline_coverage") or []:
        if row.get("matching_status") != "prematch_withheld":
            continue
        events = row.get("withheld_events")
        fid = row["fixture_id"]
        if (row.get("reason") not in {"not_prematch", "ambiguous", "team_identity", "source_not_open", "quote_changed"}
                or row.get("event_id") is not None or row.get("candidate_event_ids") != []
                or row.get("odds_response_status") != "discarded" or row.get("supported_moneyline_bookmakers") != []
                or not isinstance(events, list) or not events
                or any(not isinstance(e, dict) or type(e.get("event_id")) is not int for e in events)):
            raise ValueError("invalid withheld pre-match event")
        start = _instant(scope["canonical_p3_starting_at"][str(fid)])
        for event in events:
            when = _instant(event.get("date"))
            if abs(when - start) > MAX_EVENT_DRIFT and not same_day_unannounced(start, when):
                raise ValueError("withheld event outside pre-match scope")
        holds.append({"fixture_id": fid, "league_id": row["league_id"], "unsafe_event": True,
                      "source_starting_at": start.isoformat()})
    return holds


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

    initial_missing = scope.get("initial_missing_fixture_ids")
    recovered = scope.get("recovered_missing_fixtures")
    initial_starts = scope.get("canonical_initial_missing_starting_at")
    if (scope.get("source_recovery_contract_version") != RECOVERY_CONTRACT_VERSION
            or not isinstance(initial_missing, list) or not isinstance(recovered, list)
            or not isinstance(initial_starts, dict)
            or any(type(value) is not int or value <= 0 for value in initial_missing)
            or len(initial_missing) != len(set(initial_missing))
            or set(initial_starts) != {str(value) for value in initial_missing}
            or scope.get("final_source_fixture_count") != scope.get("source_fixture_count")
            or type(scope.get("source_fixture_count")) is not int
            or type(scope.get("reconcile_request_count")) is not int
            or type(scope.get("provider_reconciled_count")) is not int
            or scope["provider_reconciled_count"] != scope["reconcile_request_count"]
            or {row.get("fixture_id") for row in recovered if isinstance(row, dict)} != set(initial_missing)
            or len(recovered) != len(initial_missing)):
        raise ValueError("P3 recovered source scope is unverified")
    if scope["reconcile_request_count"] > MAX_RECONCILE_IDS or scope.get("frontier_collection") is not None:
        if not verified_frontier_collection(scope, source_at):
            raise ValueError("P3 frontier collection proof is invalid")
    for evidence in recovered:
        if not isinstance(evidence, dict) or not verified_missing_recovery(evidence, source_at):
            raise ValueError("P3 recovered fixture lacks exact provider proof")
        fixture_id = evidence["fixture_id"]
        canonical_start = initial_starts[str(fixture_id)]
        if evidence["source"]["starting_at"] != canonical_start:
            raise ValueError("P3 recovered fixture changed canonical kickoff")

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
            if not event_date_accepted(row, _instant(kickoffs[str(fixture_id)]), _instant(event.get("date")),
                                       report.get("same_day_kickoff_fixture_ids")):
                raise ValueError("P3 matched event has the wrong date")
            matched_count += 1
            continue
        if status in {SCHEDULE_HOLD, "prematch_withheld"}:
            continue  # checked together below
        if status == "provider_gap":
            raise ValueError(f"P3 unexplained provider event gap for fixture {fixture_id}")
        if status != "identity_conflict":
            raise ValueError(f"P3 unexplained event identity for fixture {fixture_id}")
        if len(conflicts) >= MAX_CONFLICTS:
            raise ValueError("P3 identity conflict is not isolated")
        conflicts.append(_unmatched_event(row, report, scope))
    schedule_holds(report, scope)
    if matched_count != report.get("events_matched"):
        raise ValueError("P3 matched-event count disagrees with coverage")
    return conflicts
