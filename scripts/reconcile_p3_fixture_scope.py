#!/usr/bin/env python3
"""Bring the P3 SQLite fixture scope up to the canonical published scope.

Only missing fixture identities are fetched, by ID, from SportMonks.  The
caller must hold the canonical SQLite writer lock.  Existing fixtures and
odds are never copied from Supabase or changed by this reconciliation.
"""

from __future__ import annotations

import argparse
import json
import sqlite3
from datetime import datetime, timezone
from pathlib import Path

import psycopg2
from sqlalchemy import create_engine

from jxd import SportMonksClient, SyncService
from jxd.db import get_session, _db_path
from scripts.validate_moneyline_coverage import HIDDEN_FIXTURE_STATUSES, get_db_url


def canonical_ids(conn, league_ids: list[int], days_forward: int) -> tuple[list[int], list[int]]:
    with conn.cursor() as cur:
        cur.execute(
            """
            select id, starting_at from public.fixtures
            where league_id = any(%s)
              and starting_at >= (now() at time zone 'utc')
              and starting_at < (now() at time zone 'utc') + (%s || ' days')::interval
              and upper(regexp_replace(coalesce(status, ''), '[^A-Z0-9]+', '_', 'g')) <> all(%s)
              and upper(regexp_replace(coalesce(status_code, ''), '[^A-Z0-9]+', '_', 'g')) <> all(%s)
            order by id
            """,
            (league_ids, days_forward, HIDDEN_FIXTURE_STATUSES, HIDDEN_FIXTURE_STATUSES),
        )
        rows = cur.fetchall()
        now = datetime.now(timezone.utc)
        ids = [int(row[0]) for row in rows]
        p3_ids = [
            int(row[0]) for row in rows
            if 24 < (row[1] - now).total_seconds() / 3600 <= 14 * 24
        ]
        return ids, p3_ids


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


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--leagues", required=True)
    parser.add_argument("--days-forward", type=int, required=True)
    parser.add_argument("--report-out", type=Path, required=True)
    args = parser.parse_args()
    league_ids = sorted({int(value) for value in args.leagues.split(",") if value.strip()})
    if not league_ids or args.days_forward < 1 or args.days_forward > 43:
        parser.error("requires league IDs and a 1–43 day horizon")

    with psycopg2.connect(get_db_url(), connect_timeout=15) as conn:
        conn.set_session(readonly=True)
        source_ids, p3_ids = canonical_ids(conn, league_ids, args.days_forward)
    missing = sorted(set(source_ids) - local_ids(_db_path(), source_ids))
    reconciled = 0
    if missing:
        engine = create_engine(f"sqlite:///{Path(_db_path()).resolve()}", future=True)
        session = get_session(engine)
        try:
            service = SyncService(SportMonksClient(), session)
            service.ensure_schema()
            reconciled = service.reconcile_fixtures(
                missing, includes=["participants", "scores", "state"]
            )
        finally:
            session.close()
            engine.dispose()
    unresolved = sorted(set(source_ids) - local_ids(_db_path(), source_ids))
    report = {
        "observed_at": datetime.now(timezone.utc).isoformat(),
        "source": "public.fixtures",
        "source_fixture_count": len(source_ids),
        "p3_fixture_ids": p3_ids,
        "missing_fixture_ids": missing,
        "provider_reconciled_count": reconciled,
        "unresolved_fixture_ids": unresolved,
        "ok": not unresolved,
    }
    args.report_out.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    return 0 if not unresolved else 1


if __name__ == "__main__":
    raise SystemExit(main())
