#!/usr/bin/env python3
"""Bring P3's separate SQLite fixture copy up to canonical provider evidence.

Missing identities, kickoffs that change P3 ownership, and outdated placeholder
evidence are fetched by ID under the existing SQLite writer lock. When a full
UTC day enters the forward edge at once, use one complete provider collection
for that day and retain the same fixture-level recovery proof.
"""

from __future__ import annotations

import argparse
import json
import sqlite3
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import psycopg2
from sqlalchemy import create_engine

from jxd import SportMonksClient, SyncService
from jxd.db import get_session, _db_path
from jxd.sportmonks_client import SportMonksError
from scripts.validate_moneyline_coverage import HIDDEN_FIXTURE_STATUSES, get_db_url
from scripts.fixture_placeholder_policy import MAX_EVIDENCE_AGE, expected_unresolved_placeholder, resolved_provider_identity
from scripts.export_to_supabase import extract_half_time_scores
from scripts.p3_identity_isolation import (
    MAX_FRONTIER_PAGES, MAX_FRONTIER_ROWS, MAX_RECONCILE_IDS,
    RECOVERY_CONTRACT_VERSION, verified_missing_recovery,
)

FIXTURE_INCLUDES = ["participants", "scores", "state"]
KICKOFF_TOLERANCE = timedelta(seconds=1)


def canonical_ids(conn, league_ids: list[int], days_forward: int,
                  now: datetime) -> tuple[list[int], list[int], dict[int, datetime | None]]:
    with conn.cursor() as cur:
        cur.execute(
            """
            select id, starting_at from public.fixtures
            where league_id = any(%s)
              and starting_at >= %s
              and starting_at < %s + (%s || ' days')::interval
              and upper(regexp_replace(coalesce(status, ''), '[^A-Z0-9]+', '_', 'g')) <> all(%s)
              and upper(regexp_replace(coalesce(status_code, ''), '[^A-Z0-9]+', '_', 'g')) <> all(%s)
            order by id
            """,
            (league_ids, now, now, days_forward, HIDDEN_FIXTURE_STATUSES, HIDDEN_FIXTURE_STATUSES),
        )
        rows = cur.fetchall()
        ids = [int(row[0]) for row in rows]
        p3_ids = [
            int(row[0]) for row in rows
            if 24 < (row[1] - now).total_seconds() / 3600 <= 14 * 24
        ]
        return ids, p3_ids, {int(row[0]): _observed(row[1]) for row in rows}


def local_ids(db_path: str, ids: list[int]) -> set[int]:
    if not ids:
        return set()
    with sqlite3.connect(f"file:{Path(db_path).resolve()}?mode=ro", uri=True) as conn:
        return {
            int(row[0])
            for row in conn.execute(
                f"select id from fixtures where id in ({','.join('?' for _ in ids)})", ids
            )
        }


def local_kickoffs(db_path: str, ids: list[int]) -> dict[int, datetime | None]:
    if not ids:
        return {}
    with sqlite3.connect(f"file:{Path(db_path).resolve()}?mode=ro", uri=True) as conn:
        return {
            int(row[0]): _observed(row[1])
            for row in conn.execute(
                f"select id, starting_at from fixtures where id in ({','.join('?' for _ in ids)})", ids
            )
        }


def _p3_time(kickoff: datetime | None, now: datetime) -> bool:
    return kickoff is not None and timedelta(hours=24) < kickoff - now <= timedelta(days=14)


def recover_frontier(service, league_ids: list[int], fixture_ids: list[int], frontier: date,
                     canonical_rows: dict[int, dict], fetch_started_at: datetime) -> tuple[int, dict]:
    """Read one complete collection before changing any local fixture."""
    completion = {}
    scope = set(fixture_ids)
    fetched = {}
    for raw in service.client.fetch_collection(
        f"fixtures/between/{frontier.isoformat()}/{frontier.isoformat()}",
        params={"filters": f"fixtureLeagues:{','.join(map(str, league_ids))}"},
        includes=FIXTURE_INCLUDES,
        per_page=50,
        completion=completion,
    ):
        kickoff = _observed(raw.get("starting_at"))
        fixture_id = raw.get("id")
        if (completion["page_count"] > MAX_FRONTIER_PAGES or completion["rows"] > MAX_FRONTIER_ROWS
                or type(fixture_id) is not int or raw.get("league_id") not in league_ids
                or kickoff is None or kickoff.date() != frontier):
            raise ValueError("P3 frontier collection exceeded or contradicted its bounded scope")
        if fixture_id in scope:
            if fixture_id in fetched:
                raise ValueError("P3 frontier collection repeated a requested fixture")
            fetched[fixture_id] = raw
    if (completion.get("complete") is not True or completion["page_count"] > MAX_FRONTIER_PAGES
            or completion["rows"] > MAX_FRONTIER_ROWS or set(fetched) != scope):
        raise ValueError("P3 frontier collection did not prove all requested fixture identities")

    observed_at = datetime.now(timezone.utc).isoformat()
    for fixture_id in fixture_ids:
        service._store_fixture_raw({**fetched[fixture_id], "_provider_observed_at": observed_at})
    service.session.flush()
    rows = read_local_identity_rows(service.session.connection().connection.driver_connection, fixture_ids)
    verified_at = datetime.now(timezone.utc)
    if not all(verified_missing_recovery(
        recovery_evidence(fixture_id, canonical_rows.get(fixture_id), rows.get(fixture_id), fetch_started_at, verified_at),
        verified_at,
    ) for fixture_id in fixture_ids):
        raise ValueError("P3 frontier fixture did not match its canonical provider identity")
    service.session.commit()
    return len(fetched), completion


def kickoff_drift_ids(source: dict[int, datetime | None],
                      local: dict[int, datetime | None], now: datetime) -> list[int]:
    """Refresh only kickoff differences that change P3 ownership."""
    return sorted(fixture_id for fixture_id, kickoff in source.items()
                  if fixture_id in local and
                  _p3_time(kickoff, now) != _p3_time(local[fixture_id], now))


def _observed(value: object) -> datetime | None:
    try:
        parsed = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
        return parsed.replace(tzinfo=timezone.utc) if parsed.tzinfo is None else parsed.astimezone(timezone.utc)
    except (TypeError, ValueError):
        return None


def canonical_placeholder_evidence(conn, ids: list[int]) -> dict[int, tuple[bool, datetime | None]]:
    if not ids:
        return {}
    with conn.cursor() as cur:
        cur.execute("""select id, provider_placeholder, provider_participant_placeholder,
                              provider_observed_at from public.fixtures where id = any(%s)""", (ids,))
        return {int(row[0]): (row[1] is True and row[2] is True, _observed(row[3]))
                for row in cur.fetchall()}


def canonical_placeholder_rows(conn, ids: list[int]) -> dict[int, dict]:
    if not ids:
        return {}
    with conn.cursor() as cur:
        cur.execute("""select id, league_id, starting_at, status, status_code, home_team_id, away_team_id,
                              home_score, away_score, home_ht_score, away_ht_score, provider_placeholder,
                              provider_participant_placeholder, provider_observed_at
                       from public.fixtures where id = any(%s)""", (ids,))
        return {int(row[0]): dict(zip(
            ("fixture_id", "league_id", "starting_at", "status", "status_code", "home_team_id",
             "away_team_id", "home_score", "away_score", "home_ht_score", "away_ht_score",
             "provider_placeholder", "provider_participant_placeholder", "provider_observed_at"), row
        )) | {"has_provider_scores": any(value is not None for value in row[7:11])}
                for row in cur.fetchall()}


def local_identity_rows(db_path: str, ids: list[int]) -> dict[int, dict]:
    if not ids:
        return {}
    with sqlite3.connect(f"file:{Path(db_path).resolve()}?mode=ro", uri=True) as conn:
        return read_local_identity_rows(conn, ids)


def read_local_identity_rows(conn, ids: list[int]) -> dict[int, dict]:
    rows = conn.execute(
        f"select id, league_id, starting_at, status, status_code, home_team_id, away_team_id, "
        f"home_score, away_score, extra from fixtures where id in ({','.join('?' for _ in ids)})", ids
    ).fetchall()
    result = {}
    for row in rows:
        try:
            extra = json.loads(row[9]) if isinstance(row[9], str) else row[9]
        except (TypeError, ValueError):
            extra = None
        extra = extra if isinstance(extra, dict) else {}
        participants = extra.get("participants")
        participants = [p for p in participants if isinstance(p, dict)] if isinstance(participants, list) else []
        participant_ids = {p.get("id") for p in participants}
        real_participants = (len(participants) == 2
                             and participant_ids == {row[5], row[6]}
                             and all(p.get("placeholder") is False for p in participants))
        home_ht_score, away_ht_score = extract_half_time_scores(extra)
        result[int(row[0])] = dict(zip(
            ("fixture_id", "league_id", "starting_at", "status", "status_code", "home_team_id",
             "away_team_id", "home_score", "away_score"), row[:9]
        )) | {
            "provider_placeholder": extra.get("placeholder"),
            "provider_participant_placeholder": False if real_participants else None,
            "provider_observed_at": extra.get("_provider_observed_at"),
            "raw_provider_fixture_id": extra.get("id"),
            "home_ht_score": home_ht_score,
            "away_ht_score": away_ht_score,
            "has_provider_scores": bool(extra.get("scores")),
        }
    return result


def recovery_evidence(fixture_id, source_row, local_row, fetch_started_at, fetch_completed_at):
    if source_row is None or local_row is None:
        return {}
    local_start = _observed(local_row.get("starting_at"))
    return {
        "fixture_id": fixture_id,
        "source": {key: value.isoformat() if isinstance(value, datetime) else value for key, value in source_row.items()},
        "provider": {**local_row, "starting_at": local_start.isoformat() if local_start else None},
        "fetch_started_at": fetch_started_at.isoformat(),
        "fetch_completed_at": fetch_completed_at.isoformat(),
    }


def local_placeholder_evidence(db_path: str, ids: list[int]) -> dict[int, tuple[bool, datetime | None]]:
    if not ids:
        return {}
    with sqlite3.connect(f"file:{Path(db_path).resolve()}?mode=ro", uri=True) as conn:
        result = {}
        for fixture_id, raw_extra in conn.execute(
            f"select id, extra from fixtures where id in ({','.join('?' for _ in ids)})", ids
        ):
            try:
                extra = json.loads(raw_extra) if isinstance(raw_extra, str) else raw_extra
            except (TypeError, ValueError):
                extra = None
            extra = extra if isinstance(extra, dict) else {}
            participants = extra.get("participants")
            flags = [row.get("placeholder") for row in participants if isinstance(row, dict)] if isinstance(participants, list) else []
            result[int(fixture_id)] = (
                extra.get("placeholder") is True and any(flag is True for flag in flags),
                _observed(extra.get("_provider_observed_at")),
            )
        return result


def evidence_refresh_ids(source: dict[int, tuple[bool, datetime | None]],
                         local: dict[int, tuple[bool, datetime | None]], now: datetime) -> list[int]:
    """Refresh only changed/unknown placeholders, never all ordinary fixtures."""
    refresh = []
    for fixture_id, (source_flag, source_at) in source.items():
        if fixture_id not in local:
            continue
        local_flag, local_at = local[fixture_id]
        if source_flag != local_flag or (
            local_flag and (local_at is None or now - local_at > MAX_EVIDENCE_AGE
                            or (source_at is not None and source_at > local_at))
        ):
            refresh.append(fixture_id)
    return sorted(refresh)


def pending_placeholder_resolutions(source_rows: dict[int, dict], resolved_rows: dict[int, dict],
                                    refresh_ids: list[int], requested_ids: list[int],
                                    reconciled: int, fetch_started_at: datetime | None,
                                    fetch_completed_at: datetime | None, now: datetime) -> list[dict]:
    """Source placeholders resolved by this exact targeted provider fetch only."""
    if reconciled != len(requested_ids) or fetch_started_at is None or fetch_completed_at is None:
        return []
    pending = []
    for fixture_id in sorted(set(refresh_ids) & set(requested_ids)):
        source_row = source_rows.get(fixture_id)
        local_row = resolved_rows.get(fixture_id)
        if (source_row is None or local_row is None
                or not expected_unresolved_placeholder(source_row, now)
                or not resolved_provider_identity(local_row, now)):
            continue
        observed = _observed(local_row.get("provider_observed_at"))
        if observed is None or not fetch_started_at <= observed <= fetch_completed_at:
            continue
        pending.append({
            "fixture_id": fixture_id,
            "source": {key: value.isoformat() if isinstance(value, datetime) else value
                       for key, value in source_row.items()},
            "provider": local_row,
            "provider_refreshed_at": observed.isoformat(),
        })
    return pending


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--leagues", required=True)
    parser.add_argument("--days-forward", type=int, required=True)
    parser.add_argument("--report-out", type=Path, required=True)
    args = parser.parse_args()
    league_ids = sorted({int(value) for value in args.leagues.split(",") if value.strip()})
    if not league_ids or args.days_forward < 1 or args.days_forward > 43:
        parser.error("requires league IDs and a 1–43 day horizon")

    now = datetime.now(timezone.utc)
    with psycopg2.connect(get_db_url(), connect_timeout=15) as conn:
        conn.set_session(readonly=True, isolation_level="REPEATABLE READ")
        source_ids, p3_ids, source_kickoffs = canonical_ids(conn, league_ids, args.days_forward, now)
        source_evidence = canonical_placeholder_evidence(conn, p3_ids)
        source_placeholder_rows = canonical_placeholder_rows(conn, source_ids)
    missing = sorted(set(source_ids) - local_ids(_db_path(), source_ids))
    refresh = evidence_refresh_ids(source_evidence,
                                   local_placeholder_evidence(_db_path(), p3_ids), now)
    local_before = local_kickoffs(_db_path(), source_ids)
    drift = kickoff_drift_ids(source_kickoffs, local_before, now)
    same_scope_drift = sorted(
        fixture_id for fixture_id, kickoff in source_kickoffs.items()
        if fixture_id in local_before and fixture_id not in drift
        and kickoff is not None and local_before[fixture_id] is not None
        and abs(kickoff - local_before[fixture_id]) > KICKOFF_TOLERANCE
    )
    requested = sorted(set(missing) | set(refresh) | set(drift))
    reconciled = 0
    fetch_started_at = None
    fetch_completed_at = None
    over_budget = len(requested) > MAX_RECONCILE_IDS
    frontier = (now + timedelta(days=args.days_forward)).date()
    frontier_ids = [
        fixture_id for fixture_id in missing
        if source_kickoffs[fixture_id] is not None
        and source_kickoffs[fixture_id].date() == frontier
    ] if args.days_forward == 14 and over_budget else []
    exact_ids = sorted(set(requested) - set(frontier_ids))
    frontier_allowed = 0 < len(frontier_ids) <= MAX_FRONTIER_ROWS and len(exact_ids) <= MAX_RECONCILE_IDS
    frontier_receipt = None
    frontier_failed = False
    if requested and (not over_budget or frontier_allowed):
        engine = create_engine(f"sqlite:///{Path(_db_path()).resolve()}", future=True)
        session = get_session(engine)
        try:
            service = SyncService(SportMonksClient(), session)
            service.ensure_schema()
            fetch_started_at = datetime.now(timezone.utc)
            if frontier_allowed:
                try:
                    reconciled, completion = recover_frontier(
                        service, league_ids, frontier_ids, frontier, source_placeholder_rows, fetch_started_at,
                    )
                    frontier_receipt = {
                        "date": frontier.isoformat(), **completion,
                        "fixture_ids": frontier_ids, "exact_fixture_ids": exact_ids,
                    }
                except (ValueError, SportMonksError):
                    session.rollback()
                    frontier_failed = True
            if exact_ids and not frontier_failed:
                reconciled += service.reconcile_fixtures(
                    exact_ids, includes=FIXTURE_INCLUDES,
                    require_exact_id=True, mark_provider_observed=True,
                )
            fetch_completed_at = datetime.now(timezone.utc)
        finally:
            session.close()
            engine.dispose()
    final_local_ids = local_ids(_db_path(), source_ids)
    unresolved = sorted(set(source_ids) - final_local_ids)
    provider_refresh_incomplete = reconciled != len(requested)
    local_after = local_kickoffs(_db_path(), source_ids)
    unresolved_kickoffs = sorted(set(kickoff_drift_ids(source_kickoffs, local_after, now)) | {
        fixture_id for fixture_id in drift
        if source_kickoffs[fixture_id] is None or local_after.get(fixture_id) is None
        or abs(source_kickoffs[fixture_id] - local_after[fixture_id]) > KICKOFF_TOLERANCE
    })
    after = local_placeholder_evidence(_db_path(), p3_ids)
    resolved_rows = local_identity_rows(_db_path(), refresh) if reconciled == len(requested) else {}
    pending_resolutions = pending_placeholder_resolutions(
        source_placeholder_rows, resolved_rows, refresh, requested, reconciled,
        fetch_started_at, fetch_completed_at, now
    )
    report_at = datetime.now(timezone.utc)
    recovered_rows = local_identity_rows(_db_path(), missing) if missing and not provider_refresh_incomplete else {}
    recovered_missing = []
    unverified_recovered = []
    for fixture_id in missing:
        evidence = recovery_evidence(
            fixture_id, source_placeholder_rows.get(fixture_id), recovered_rows.get(fixture_id),
            fetch_started_at, fetch_completed_at,
        )
        if verified_missing_recovery(evidence, report_at):
            recovered_missing.append(evidence)
        else:
            unverified_recovered.append(fixture_id)
    unresolved_evidence = sorted(fixture_id for fixture_id in refresh if (
        fixture_id not in after or
        (after[fixture_id][0] and (after[fixture_id][1] is None
                                  or datetime.now(timezone.utc) - after[fixture_id][1] > MAX_EVIDENCE_AGE))
    ))
    report = {
        "observed_at": report_at.isoformat(),
        "source": "public.fixtures",
        "source_recovery_contract_version": RECOVERY_CONTRACT_VERSION,
        "source_fixture_count": len(source_ids),
        "final_source_fixture_count": len(set(source_ids) & final_local_ids),
        "p3_fixture_ids": p3_ids,
        "initial_missing_fixture_ids": missing,
        "canonical_initial_missing_starting_at": {
            str(fixture_id): source_kickoffs[fixture_id].isoformat() if source_kickoffs[fixture_id] else None
            for fixture_id in missing
        },
        "missing_fixture_ids": unresolved,
        "recovered_missing_fixtures": recovered_missing,
        "unverified_recovered_fixture_ids": unverified_recovered,
        "placeholder_evidence_refresh_ids": refresh,
        "kickoff_drift_refresh_ids": drift,
        "unresolved_kickoff_drift_ids": unresolved_kickoffs,
        "same_scope_kickoff_difference_ids": same_scope_drift,
        "canonical_p3_starting_at": {
            str(fixture_id): source_kickoffs[fixture_id].isoformat()
            if source_kickoffs[fixture_id] else None for fixture_id in p3_ids
        },
        "canonical_pending_placeholder_resolutions": pending_resolutions,
        "kickoff_drift_comparison": [
            {"fixture_id": fixture_id,
             "canonical_starting_at": source_kickoffs[fixture_id].isoformat() if source_kickoffs[fixture_id] else None,
             "local_before": local_before[fixture_id].isoformat() if local_before.get(fixture_id) else None,
             "local_after": local_after[fixture_id].isoformat() if local_after.get(fixture_id) else None}
            for fixture_id in drift
        ],
        "reconcile_request_count": len(requested),
        "reconcile_request_limit": MAX_RECONCILE_IDS,
        "reconcile_request_limit_exceeded": over_budget and frontier_receipt is None,
        "frontier_collection": frontier_receipt,
        "frontier_collection_failed": frontier_failed,
        "provider_reconciled_count": reconciled,
        "provider_refresh_incomplete": provider_refresh_incomplete,
        "unresolved_fixture_ids": unresolved,
        "unresolved_placeholder_evidence_ids": unresolved_evidence,
        "ok": not unresolved and not unverified_recovered and not unresolved_evidence and not unresolved_kickoffs
              and not provider_refresh_incomplete,
    }
    args.report_out.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    return 0 if report["ok"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
