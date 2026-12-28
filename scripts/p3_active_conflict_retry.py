#!/usr/bin/env python3
"""Retry one previously isolated fixture during an ordinary P3 tick.

The normal P3 report owns fixtures still in its priority band. This exact-ID
probe covers a conflict that has aged into P2/P1 or settled history. It never
writes fixtures or odds and cannot by itself release the customer hold.
"""

from __future__ import annotations

import argparse
import json
import os
from datetime import datetime, timedelta, timezone
from pathlib import Path

import psycopg2

from jxd import SportMonksClient
from jxd.odds_api_client import OddsApiClient
from scripts.p3_identity_isolation import other_day_unannounced
from scripts.sync_odds import EXACT_TEAM_SCORE, load_league_map, same_provider_event, score_name_match, team_aliases
from scripts.validate_moneyline_coverage import get_db_url

MAX_EVENT_DRIFT = timedelta(hours=3)
FINAL_STATES = {"FT", "AET", "PEN", "FT_PEN"}


def instant(value: object) -> datetime:
    parsed = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    return parsed.replace(tzinfo=timezone.utc) if parsed.tzinfo is None else parsed.astimezone(timezone.utc)


def source_identity(data: dict, fixture: dict) -> bool:
    participants = data.get("participants")
    if not isinstance(participants, list):
        return False
    positions = {p.get("meta", {}).get("location"): p.get("id") for p in participants if isinstance(p, dict) and isinstance(p.get("meta"), dict)}
    return (data.get("id") == fixture["fixture_id"] and data.get("league_id") == fixture["league_id"]
            and instant(data.get("starting_at")) == instant(fixture["starting_at"])
            and positions.get("home") == fixture["home_team_id"]
            and positions.get("away") == fixture["away_team_id"])


def matching_events(events: list, fixture: dict) -> list[dict]:
    source_at = instant(fixture["starting_at"])
    home_aliases = team_aliases(fixture["home_team_name"])
    away_aliases = team_aliases(fixture["away_team_name"])
    matches = []
    for event in events:
        if not isinstance(event, dict) or not str(event.get("id", "")).isdigit():
            continue
        try:
            event_at = instant(event.get("date"))
        except (TypeError, ValueError):
            continue
        if (abs(event_at - source_at) <= MAX_EVENT_DRIFT
                and not other_day_unannounced(source_at, event_at)
                and str(event.get("status")).strip().lower() == "pending"
                and score_name_match(str(event.get("home") or ""), home_aliases) >= EXACT_TEAM_SCORE
                and score_name_match(str(event.get("away") or ""), away_aliases) >= EXACT_TEAM_SCORE):
            matches.append({"event_id": int(event["id"]), "date": event_at.isoformat(),
                            "home": event.get("home"), "away": event.get("away")})
    return sorted(matches, key=lambda row: row["event_id"])


def capture(active: dict, fixture: dict, scope: dict, sportmonks: SportMonksClient, odds: OddsApiClient) -> dict:
    report = {"version": 1, "fixture_id": fixture["fixture_id"], "status": "unresolved",
              "source_observed_at": None, "provider_observed_at": None, "event": None,
              "odds_response_status": None}
    if fixture["fixture_id"] in scope.get("p3_fixture_ids", []):
        report["status"] = "in_p3_scope"
        return report
    try:
        source = sportmonks.request("GET", f"fixtures/{fixture['fixture_id']}",
                                    params={"include": "participants;state;scores"})
        source_at = datetime.now(timezone.utc).isoformat()
        data = source.get("data") if isinstance(source, dict) else None
        report["source_observed_at"] = source_at
        if not isinstance(data, dict) or not source_identity(data, fixture):
            report["status"] = "source_mismatch"
            return report
        state = str((data.get("state") or {}).get("short_name") or "").upper()
        report["official_state"] = state
        if state in FINAL_STATES:
            report["status"] = "official_final"
            return report
        if state != "NS" or data.get("scores"):
            report["status"] = "source_not_open"
            return report
        aliases = load_league_map(Path(__file__).resolve().parents[1] / "config" / "odds_api_leagues.json").get(fixture["league_id"], [])
        if not 1 <= len(aliases) <= 2:
            report["status"] = "league_alias_unavailable"
            return report
        day = instant(fixture["starting_at"]).strftime("%Y-%m-%d")
        events_by_id: dict[int, dict] = {}
        for alias in aliases:
            events = odds.request("events", {"sport": "football", "league": alias,
                                             "from": f"{day}T00:00:00Z", "to": f"{day}T23:59:59Z"})
            if not isinstance(events, list):
                raise ValueError("date-scoped provider events were not a list")
            for event in events:
                if isinstance(event, dict) and str(event.get("id", "")).isdigit():
                    previous = events_by_id.setdefault(int(event["id"]), event)
                    if not same_provider_event(previous, event):
                        raise ValueError("conflicting exact fixture observations")
        report["provider_observed_at"] = datetime.now(timezone.utc).isoformat()
        candidates = matching_events(list(events_by_id.values()), fixture)
        report["candidate_event_ids"] = [row["event_id"] for row in candidates]
        if len(candidates) != 1:
            report["status"] = "unmatched" if not candidates else "ambiguous"
            return report
        event = candidates[0]
        response = odds.request("odds/multi", {"eventIds": str(event["event_id"]),
                                               "bookmakers": os.environ.get("ODDS_BOOKMAKERS", "bet365,paddypower,unibet,betmgm")})
        if not isinstance(response, list):
            raise ValueError("exact provider odds response was not a list")
        report["provider_observed_at"] = datetime.now(timezone.utc).isoformat()
        report["event"] = event
        matching_odds = [row for row in response if isinstance(row, dict)
                         and str(row.get("id")) == str(event["event_id"])]
        if response and (len(matching_odds) != 1 or len(response) != 1):
            raise ValueError("exact provider odds response did not identify only the selected event")
        original = events_by_id[event["event_id"]]
        if matching_odds and not same_provider_event(original, {**original, **matching_odds[0]}):
            raise ValueError("exact fixture status or identity changed during pricing")
        report["odds_response_status"] = "received" if matching_odds else "empty"
        report["status"] = "matched"
        return report
    except Exception as error:
        report["status"] = "source_or_provider_error"
        report["error_type"] = type(error).__name__
        return report


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--scope-report", type=Path, required=True)
    parser.add_argument("--report-out", type=Path, required=True)
    args = parser.parse_args()
    scope = json.loads(args.scope_report.read_text(encoding="utf-8"))
    with psycopg2.connect(get_db_url(), connect_timeout=15) as conn:
        conn.set_session(readonly=True)
        with conn.cursor() as cur:
            cur.execute("select fixture_id from public.fixture_odds_active_conflicts order by fixture_id")
            active = [int(row[0]) for row in cur.fetchall()]
            if len(active) > 1:
                raise SystemExit("More than one active P3 identity conflict")
            fixture = None
            if active:
                cur.execute("""select f.id, f.league_id, f.starting_at, f.home_team_id, f.away_team_id,
                                     home.name, away.name from public.fixtures f
                              join public.teams home on home.id = f.home_team_id
                              join public.teams away on away.id = f.away_team_id where f.id = %s""", (active[0],))
                row = cur.fetchone()
                if row:
                    fixture = dict(zip(("fixture_id", "league_id", "starting_at", "home_team_id", "away_team_id",
                                        "home_team_name", "away_team_name"), row))
    report = {"version": 1, "generated_at": datetime.now(timezone.utc).isoformat(),
              "active_fixture_ids": active, "retry": None}
    if active:
        if fixture is None:
            report["retry"] = {"version": 1, "fixture_id": active[0], "status": "source_missing"}
        elif active[0] in scope.get("p3_fixture_ids", []):
            report["retry"] = {"version": 1, "fixture_id": active[0], "status": "in_p3_scope"}
        else:
            report["retry"] = capture({"fixture_id": active[0]}, fixture, scope, SportMonksClient(), OddsApiClient())
    args.report_out.parent.mkdir(parents=True, exist_ok=True)
    temp = args.report_out.with_suffix(args.report_out.suffix + ".tmp")
    temp.write_text(json.dumps(report, sort_keys=True, default=str), encoding="utf-8")
    temp.replace(args.report_out)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
