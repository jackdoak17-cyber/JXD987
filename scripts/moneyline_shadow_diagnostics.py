#!/usr/bin/env python3
"""Read-only moneyline evidence comparison. Never changes the coverage verdict.

Inputs are immutable snapshots. In particular, a sync_odds.py summary is *not*
an independent observation of bookmaker offers. Only a separately decoded raw
response with a complete request/response envelope can prove an offer or no offer.
"""

from __future__ import annotations

import argparse
import json
import re
from datetime import datetime, timedelta, timezone
from pathlib import Path


SIDES = {"home", "draw", "away"}
HIDDEN = {"POST", "POSTP", "POSTPONED", "CANCL", "CANCELLED", "CANCELED", "ABANDONED", "SUSPENDED", "INTERRUPTED"}


def timestamp(value: object) -> datetime | None:
    if not isinstance(value, str):
        return None
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None
    return parsed.astimezone(timezone.utc) if parsed.tzinfo else None


def read_json(path: str) -> dict:
    value = json.loads(Path(path).read_text(encoding="utf-8"))
    if not isinstance(value, dict):
        raise ValueError(f"expected JSON object: {path}")
    return value


def report_state(path: str, now: datetime, max_age: timedelta) -> dict:
    file = Path(path)
    if not file.is_file():
        return {"path": path, "state": "missing"}
    try:
        report = read_json(path)
    except (OSError, ValueError, json.JSONDecodeError):
        return {"path": path, "state": "invalid"}
    generated = timestamp(report.get("generated_at"))
    if generated is None or generated > now + timedelta(minutes=15) or not isinstance(report.get("moneyline_coverage"), list):
        return {"path": path, "state": "invalid_timestamp"}
    return {
        "path": path,
        "state": "fresh" if now - generated <= max_age else "stale",
        "generated_at": generated.isoformat(),
        "fixture_count": len(report.get("moneyline_coverage", [])) if isinstance(report.get("moneyline_coverage"), list) else None,
    }


def complete_raw_observation(row: dict, now: datetime, max_age: timedelta, fixture: dict, bookmakers: set[str]) -> bool:
    observed = timestamp(row.get("observed_at"))
    if observed is None or observed > now + timedelta(minutes=15) or now - observed > max_age:
        return False
    if row.get("fixture_id") != fixture.get("fixture_id") or row.get("league_id") != fixture.get("league_id"):
        return False
    if row.get("event_match_status") != "matched" or not isinstance(row.get("event_id"), int) or row["event_id"] <= 0:
        return False
    event_start = timestamp(row.get("event_starting_at"))
    fixture_start = timestamp(fixture.get("starting_at"))
    if row.get("event_identity_verified") is not True or event_start is None or fixture_start is None or abs(event_start - fixture_start) > timedelta(hours=2):
        return False
    if row.get("response_kind") != "full_snapshot" or row.get("http_status") != 200 or row.get("response_complete") is not True:
        return False
    if row.get("event_present") is not True or row.get("bookmakers_payload_kind") != "object":
        return False
    if row.get("source_kind") != "independently_decoded_raw_response" or not re.fullmatch(r"[0-9a-f]{64}", str(row.get("raw_response_sha256", ""))):
        return False
    requested_events = row.get("event_ids_requested")
    if not isinstance(requested_events, list) or row["event_id"] not in requested_events or len(requested_events) > 10:
        return False
    market_filter = row.get("markets_requested")
    if market_filter is not None and (not isinstance(market_filter, list) or "ML" not in market_filter):
        return False
    requested = row.get("bookmakers_requested")
    if not isinstance(requested, list) or len(requested) != len(bookmakers) or set(requested) != bookmakers:
        return False
    offers = row.get("offers")
    return isinstance(offers, list) and all(
        isinstance(offer, dict)
        and offer.get("bookmaker") in bookmakers
        and offer.get("side") in SIDES
        and isinstance(offer.get("price_decimal"), (int, float))
        and 1 < offer["price_decimal"] <= 500
        for offer in offers
    )


def diagnose(
    fixture_source: dict,
    customer_schedule: dict,
    coverage: dict,
    stored_moneyline: dict,
    raw_observations: dict | None,
    canonical_report: dict,
    now: datetime,
    max_age: timedelta = timedelta(hours=6),
) -> dict:
    """Compare independent fixture and odds snapshots; return shadow findings only."""
    commitments = fixture_source.get("commitments", {})
    leagues = set(commitments.get("league_ids", []))
    bookmakers = set(commitments.get("bookmakers", []))
    source_time = timestamp(fixture_source.get("generated_at"))
    source_valid = (
        fixture_source.get("complete") is True
        and source_time is not None
        and timedelta(0) <= now - source_time <= max_age
        and bool(leagues) and bool(bookmakers)
        and isinstance(fixture_source.get("fixtures"), list)
    )
    schedule_time = timestamp(customer_schedule.get("generated_at"))
    schedule_valid = (
        customer_schedule.get("complete") is True
        and schedule_time is not None
        and timedelta(0) <= now - schedule_time <= max_age
        and isinstance(customer_schedule.get("fixture_ids"), list)
    )
    stored_time = timestamp(stored_moneyline.get("generated_at"))
    stored_valid = (
        stored_moneyline.get("complete") is True
        and stored_time is not None
        and timedelta(0) <= now - stored_time <= max_age
        and isinstance(stored_moneyline.get("fixtures"), list)
    )
    schedule_ids = set(customer_schedule.get("fixture_ids", []))
    missing_odds = {
        fixture_id
        for league in coverage.get("leagues", [])
        for fixture_id in league.get("missing_fixture_ids", [])
    }
    stored_by_id = {row.get("fixture_id"): row for row in stored_moneyline.get("fixtures", []) if isinstance(row, dict)}
    raw_rows = (raw_observations or {}).get("observations", [])
    if not isinstance(raw_rows, list):
        raw_rows = []
    raw_by_id = {}
    duplicate_raw_ids = set()
    for row in raw_rows:
        if not isinstance(row, dict):
            continue
        fixture_id = row.get("fixture_id")
        if fixture_id in raw_by_id:
            duplicate_raw_ids.add(fixture_id)
        else:
            raw_by_id[fixture_id] = row
    findings = []
    source_ids = set()
    for fixture in fixture_source.get("fixtures", []):
        if not isinstance(fixture, dict) or not isinstance(fixture.get("fixture_id"), int):
            continue
        fixture_id = fixture["fixture_id"]
        source_ids.add(fixture_id)
        start = timestamp(fixture.get("starting_at"))
        if fixture.get("league_id") not in leagues or start is None or not now <= start < now + timedelta(days=7):
            continue
        if str(fixture.get("status", "")).upper() in HIDDEN:
            continue
        placeholder_time = timestamp(fixture.get("provider_observed_at"))
        placeholder = (
            fixture.get("provider_placeholder") is True
            and fixture.get("provider_participant_placeholder") is True
            and fixture.get("status") == "NS"
            and fixture.get("home_score") is None
            and fixture.get("away_score") is None
            and placeholder_time is not None
            and timedelta(0) <= now - placeholder_time <= max_age
        )
        stored = stored_by_id.get(fixture_id)
        stored_complete = isinstance(stored, dict) and all(stored.get(f"has_{side}") is True for side in SIDES)
        if not source_valid:
            state = "unknown_fixture_source"
        elif placeholder:
            state = "provider_placeholder"
        elif not stored_valid or not isinstance(stored, dict):
            state = "unknown_stored_state"
        elif stored_complete:
            state = "stored_complete"
        else:
            raw = raw_by_id.get(fixture_id)
            if fixture_id in duplicate_raw_ids or not isinstance(raw, dict) or not complete_raw_observation(raw, now, max_age, fixture, bookmakers):
                state = "unknown_offer_evidence"
            else:
                offered_sides = {offer["side"] for offer in raw["offers"]}
                state = "offered_but_missing" if offered_sides == SIDES else (
                    "scoped_no_offer_observed" if not offered_sides else "partial_offer_unknown"
                )
        findings.append({
            "fixture_id": fixture_id,
            "league_id": fixture.get("league_id"),
            "state": state,
            "in_customer_schedule": (fixture_id in schedule_ids) if schedule_valid else None,
            "schedule_omission": schedule_valid and fixture_id not in schedule_ids and not placeholder,
            "stored_moneyline_complete": stored_complete if stored_valid and isinstance(stored, dict) else None,
            "validator_disagreement": stored_valid and isinstance(stored, dict) and (stored_complete == (fixture_id in missing_odds)),
        })
    if schedule_valid and source_valid:
        for fixture_id in sorted(schedule_ids - source_ids):
            findings.append({"fixture_id": fixture_id, "state": "schedule_without_source"})
    return {
        "mode": "shadow_read_only",
        "generated_at": now.isoformat(),
        "source_valid": source_valid,
        "schedule_valid": schedule_valid,
        "stored_valid": stored_valid,
        "canonical_provider_report": canonical_report,
        "diagnostic_alerts": [
            *([] if source_valid else ["fixture_source_invalid_or_stale"]),
            *([] if schedule_valid else ["customer_schedule_invalid_or_stale"]),
            *([] if stored_valid else ["stored_moneyline_invalid_or_stale"]),
            *([] if canonical_report.get("state") == "fresh" else ["canonical_provider_report_" + str(canonical_report.get("state"))]),
        ],
        "findings": sorted(findings, key=lambda row: row["fixture_id"]),
        "existing_coverage_ok": coverage.get("ok"),
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--fixture-source", required=True)
    parser.add_argument("--customer-schedule", required=True)
    parser.add_argument("--coverage-report", required=True)
    parser.add_argument("--stored-moneyline", required=True)
    parser.add_argument("--raw-observations")
    parser.add_argument("--canonical-provider-report", required=True)
    parser.add_argument("--out-json", required=True)
    args = parser.parse_args()
    now = datetime.now(timezone.utc)
    result = diagnose(
        read_json(args.fixture_source),
        read_json(args.customer_schedule),
        read_json(args.coverage_report),
        read_json(args.stored_moneyline),
        read_json(args.raw_observations) if args.raw_observations else None,
        report_state(args.canonical_provider_report, now, timedelta(hours=6)),
        now,
    )
    Path(args.out_json).write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8")


if __name__ == "__main__":
    main()
