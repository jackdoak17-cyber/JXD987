#!/usr/bin/env python3
"""Reject P3 stage replay when its provider fixture scope changed or expired."""

from __future__ import annotations

import argparse
import json
from datetime import datetime, timedelta, timezone
from pathlib import Path

from jxd.db import get_engine, get_session
from scripts.sync_odds import filter_fixtures_by_priority, load_fixtures, p3_eligibility_snapshot


def reusable(saved: dict, fixtures: list[dict], now: datetime, remaining_seconds: int) -> bool:
    if saved.get("policy_version") is None or remaining_seconds < 0:
        return False
    # An exclusion must remain justified until the current pipeline deadline.
    _, current = p3_eligibility_snapshot(fixtures, now + timedelta(seconds=remaining_seconds))
    return (
        saved.get("policy_version") == current["policy_version"]
        and saved.get("scope_sha256") == current["scope_sha256"]
        and saved.get("eligible_fixture_ids") == current["eligible_fixture_ids"]
        and saved.get("excluded") == current["excluded"]
    )


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--report", type=Path, required=True)
    parser.add_argument("--leagues", required=True)
    parser.add_argument("--days-back", type=int, required=True)
    parser.add_argument("--days-forward", type=int, required=True)
    parser.add_argument("--remaining-runtime-seconds", type=int, required=True)
    args = parser.parse_args()
    report = json.loads(args.report.read_text(encoding="utf-8"))
    engine = get_engine()
    session = get_session(engine)
    try:
        fixtures = load_fixtures(session, [int(value) for value in args.leagues.split(",") if value],
                                 args.days_back, args.days_forward)
    finally:
        session.close()
        engine.dispose()
    fixtures = filter_fixtures_by_priority(fixtures, "p3")
    return 0 if reusable(report.get("fixture_eligibility") or {}, fixtures,
                         datetime.now(timezone.utc), args.remaining_runtime_seconds) else 1


if __name__ == "__main__":
    raise SystemExit(main())
