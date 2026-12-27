#!/usr/bin/env python3
"""Reject P3 stages with changed fixture scope or mismatched event dates."""

from __future__ import annotations

import argparse
import json
from datetime import datetime, timedelta, timezone
from pathlib import Path

from jxd.db import get_engine, get_session
from scripts.p3_identity_isolation import certify as certify_p3_isolation, event_date_accepted, schedule_holds
from scripts.sync_odds import (load_fixtures,
                               p3_eligibility_snapshot, p3_scope_starts,
                               select_p3_source_fixtures)


def event_dates_match_source(report: dict, scope: dict) -> bool:
    """A matched odds event must represent the fixture shown in the schedule."""
    starts = scope.get("canonical_p3_starting_at")
    scope_ids = scope.get("p3_fixture_ids")
    rows = report.get("moneyline_coverage")
    if not isinstance(starts, dict) or not isinstance(scope_ids, list) or not isinstance(rows, list):
        return False
    if set(starts) != {str(value) for value in scope_ids if type(value) is int and value > 0}:
        return False
    try:
        if (report.get("schedule_holds") or []) != schedule_holds(report, scope):
            return False
    except (AttributeError, KeyError, TypeError, ValueError):
        return False
    for row in rows:
        if not isinstance(row, dict) or type(row.get("fixture_id")) is not int:
            return False
        # An unresolved current-date probe cannot make a staged run reusable,
        # even if other fixtures have valid quote rows.
        if row.get("matching_status") == "identity_unresolved":
            return False
        if row.get("matching_status") == "identity_conflict":
            if not report.get("identity_isolation_conflicts"):
                return False
            continue
        if row.get("matching_status") != "matched":
            continue
        fixture_id = str(row["fixture_id"])
        event = row.get("event")
        if fixture_id not in starts or not isinstance(event, dict):
            return False
        try:
            source_dt = datetime.fromisoformat(str(starts[fixture_id]).replace("Z", "+00:00"))
            event_dt = datetime.fromisoformat(str(event["date"]).replace("Z", "+00:00"))
            if source_dt.tzinfo is None or event_dt.tzinfo is None:
                return False
            if not event_date_accepted(row, source_dt.astimezone(timezone.utc), event_dt.astimezone(timezone.utc),
                                       report.get("same_day_kickoff_fixture_ids")):
                return False
        except (KeyError, TypeError, ValueError):
            return False
    return True


def reusable(saved: dict, fixtures: list[dict], now: datetime, remaining_seconds: int,
             source_scope: dict | None = None) -> bool:
    if saved.get("policy_version") is None or remaining_seconds < 0:
        return False
    # An exclusion must remain justified until the current pipeline deadline.
    _, current = p3_eligibility_snapshot(fixtures, now + timedelta(seconds=remaining_seconds), source_scope)
    return (
        saved.get("policy_version") == current["policy_version"]
        and saved.get("scope_sha256") == current["scope_sha256"]
        and saved.get("eligible_fixture_ids") == current["eligible_fixture_ids"]
        and saved.get("excluded") == current["excluded"]
    )


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--report", type=Path, required=True)
    parser.add_argument("--scope-report", type=Path, required=True)
    parser.add_argument("--leagues", required=True)
    parser.add_argument("--days-back", type=int, required=True)
    parser.add_argument("--days-forward", type=int, required=True)
    parser.add_argument("--remaining-runtime-seconds", type=int, required=True)
    args = parser.parse_args()
    report = json.loads(args.report.read_text(encoding="utf-8"))
    scope = json.loads(args.scope_report.read_text(encoding="utf-8"))
    try:
        conflicts = certify_p3_isolation(report, scope, datetime.now(timezone.utc))
    except (TypeError, ValueError):
        return 1
    if report.get("identity_isolation_conflicts") != conflicts or not event_dates_match_source(report, scope):
        return 1
    engine = get_engine()
    session = get_session(engine)
    try:
        forced = [int(fixture_id) for fixture_id in p3_scope_starts(scope, datetime.now(timezone.utc))]
        fixtures = load_fixtures(session, [int(value) for value in args.leagues.split(",") if value],
                                 args.days_back, args.days_forward, force_fixture_ids=forced)
    finally:
        session.close()
        engine.dispose()
    fixtures = select_p3_source_fixtures(fixtures, scope, datetime.now(timezone.utc))
    return 0 if reusable(report.get("fixture_eligibility") or {}, fixtures,
                         datetime.now(timezone.utc), args.remaining_runtime_seconds, scope) else 1


if __name__ == "__main__":
    raise SystemExit(main())
