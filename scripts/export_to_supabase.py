#!/usr/bin/env python3
"""
Export a pruned subset of SQLite data to Supabase via REST.
- seasons: current + previous per league
- teams: only those referenced by exported fixtures
- fixtures: finished fixtures plus upcoming scheduled fixtures (next 45 days)
- players: only players referenced by exported fixture player stats/lineups
- player_team_history: player team timeline from squad syncs
- fixture_players: only for exported fixtures
- fixture_statistics: only for exported fixtures
- fixture_player_statistics: only for exported fixtures
- fixture_players/fixture_player_statistics: replace rows per fixture to avoid stale data
- odds_snapshots/odds_outcomes: only for exported fixtures

Supports --dry-run to print the payload counts without hitting Supabase.
"""

import argparse
import json
import logging
import os
import sqlite3
import time
from contextlib import closing
from decimal import Decimal
from pathlib import Path
from datetime import datetime, timedelta, timezone
from typing import Dict, List, Optional, Sequence, Set, Tuple

import requests

try:
    from scripts.leaderboard_shadow_capture import capture_fixture_id
except ModuleNotFoundError:  # Direct `python scripts/export_to_supabase.py` execution.
    from leaderboard_shadow_capture import capture_fixture_id

try:
    from scripts.fixture_source_generation import (apply_window_exits, build_generation, confirm_window_exits, isolate_pending_identities,
                                                   load_retrieval_report, read_source, record_generation,
                                                   begin_core_revision, finish_core_revision, lock_source_writes)
except ModuleNotFoundError:
    from fixture_source_generation import (apply_window_exits, build_generation, confirm_window_exits, isolate_pending_identities,
                                           load_retrieval_report, read_source, record_generation,
                                           begin_core_revision, finish_core_revision, lock_source_writes)

try:
    import psycopg2
except Exception:  # pragma: no cover - optional runtime dependency on some hosts
    psycopg2 = None

DB_PATH = os.environ.get("JXD_DB_PATH", "data/jxd.sqlite")
SUPABASE_URL = os.environ.get("SUPABASE_URL")
SUPABASE_KEY = os.environ.get("SUPABASE_SERVICE_ROLE_KEY")
SUPABASE_DB_URL = os.environ.get("SUPABASE_DB_URL_SESSION") or os.environ.get("SUPABASE_DB_URL")
REST_PATH = "/rest/v1"
ODDS_MIN_PRICE = float(os.environ.get("ODDS_MIN_PRICE", "1.0"))
ODDS_MAX_PRICE = float(os.environ.get("ODDS_MAX_PRICE", "500"))

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s: %(message)s")
log = logging.getLogger(__name__)
REQUIRED_TABLES = [
    "seasons",
    "rounds",
    "teams",
    "fixtures",
    "players",
    "sidelined_players",
    "player_team_history",
    "fixture_players",
    "fixture_statistics",
    "fixture_player_statistics",
    "odds_snapshots",
    "odds_outcomes",
]
FIXTURE_CORE_TABLES = [
    "seasons",
    "rounds",
    "teams",
    "fixtures",
]
FALLBACK_REMOTE_COLUMNS: Dict[str, Set[str]] = {
    "fixture_players": {
        "fixture_id",
        "player_id",
        "team_id",
        "is_starter",
        "minutes_played",
        "position_name",
        "detailed_position_id",
        "detailed_position_name",
        "detailed_position_code",
        "formation_field",
        "formation_position",
        "lineup_detailed_position_id",
        "lineup_detailed_position_name",
        "lineup_detailed_position_code",
        "position_abbr",
    },
    # GitHub REST export jobs may not have a direct database connection for
    # information_schema discovery. Keep the deployed fixture-detail contract
    # here so source-only fields cannot reach PostgREST after target cleanup.
    "fixture_statistics": {
        "fixture_id",
        "team_id",
        "type_id",
        "value",
        "provider_snapshot_id",
    },
    "fixture_player_statistics": {
        "fixture_id",
        "player_id",
        "team_id",
        "type_id",
        "value",
        "updated_at",
        "provider_snapshot_id",
    },
}
REMOTE_TABLE_COLUMNS_CACHE: Dict[str, Optional[Set[str]]] = {}
REMOTE_TABLE_FILTER_LOGGED: Set[str] = set()


def _is_timeout_error_message(text: str) -> bool:
    msg = (text or "").lower()
    return (
        "statement timeout" in msg
        or "canceling statement due to statement timeout" in msg
        or '"code":"57014"' in msg
        or '"code": "57014"' in msg
        or "code=57014" in msg
    )


def _write_json_report(path_str: str, payload: Dict) -> None:
    if not path_str:
        return
    path = Path(path_str)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")


def _valid_odds_price(value: object) -> bool:
    try:
        price = float(value)
    except (TypeError, ValueError):
        return False
    return ODDS_MIN_PRICE < price <= ODDS_MAX_PRICE


def _odds_outcome_identity(row: Dict[str, object]) -> Tuple[object, ...]:
    return (
        row.get("fixture_id"),
        row.get("market_key"),
        row.get("bookmaker_id"),
        row.get("participant_type") or "",
        row.get("participant_id") if row.get("participant_id") is not None else -1,
        row.get("selection_key") or "",
        row.get("line") if row.get("line") is not None else -9999,
    )


def _odds_outcome_rank(row: Dict[str, object]) -> Tuple[str, int]:
    last_updated_at = row.get("last_updated_at")
    rank_time = str(last_updated_at or "")
    rank_rowid = int(row.get("_rowid") or 0)
    return (rank_time, rank_rowid)


def require_env(dry_run: bool) -> None:
    if dry_run:
        return
    missing = []
    if not SUPABASE_URL:
        missing.append("SUPABASE_URL")
    if not SUPABASE_KEY:
        missing.append("SUPABASE_SERVICE_ROLE_KEY")
    if missing:
        raise SystemExit(f"Missing env vars: {', '.join(missing)}")


def get_remote_table_columns(table: str) -> Optional[Set[str]]:
    if table in REMOTE_TABLE_COLUMNS_CACHE:
        return REMOTE_TABLE_COLUMNS_CACHE[table]

    columns: Optional[Set[str]] = None
    if SUPABASE_DB_URL and psycopg2 is not None:
        conn = None
        try:
            conn = psycopg2.connect(SUPABASE_DB_URL)
            cur = conn.cursor()
            cur.execute(
                """
                select column_name
                from information_schema.columns
                where table_schema = 'public'
                  and table_name = %s
                """,
                (table,),
            )
            fetched = {str(row[0]) for row in cur.fetchall() if row and row[0]}
            if fetched:
                columns = fetched
        except Exception as exc:  # pragma: no cover - best-effort schema discovery
            log.warning("Remote schema discovery failed for %s: %s", table, exc)
        finally:
            if conn is not None:
                conn.close()

    if not columns:
        fallback = FALLBACK_REMOTE_COLUMNS.get(table)
        if fallback:
            columns = set(fallback)

    REMOTE_TABLE_COLUMNS_CACHE[table] = columns
    return columns


def filter_rows_for_remote_schema(table: str, rows: List[Dict]) -> List[Dict]:
    columns = get_remote_table_columns(table)
    if not columns:
        return rows

    unsupported = sorted({key for row in rows for key in row.keys() if key not in columns})
    if unsupported and table not in REMOTE_TABLE_FILTER_LOGGED:
        log.info(
            "Filtering unsupported %s columns for Supabase export: %s",
            table,
            ",".join(unsupported),
        )
        REMOTE_TABLE_FILTER_LOGGED.add(table)

    filtered = [{key: value for key, value in row.items() if key in columns} for row in rows]
    return [row for row in filtered if row]


def get_conn() -> sqlite3.Connection:
    if not os.path.exists(DB_PATH):
        raise SystemExit(f"SQLite DB not found at {DB_PATH}")
    return sqlite3.connect(DB_PATH)


def ensure_tables_exist(conn: sqlite3.Connection, tables: Sequence[str]) -> None:
    cur = conn.cursor()
    cur.execute("select name from sqlite_master where type='table'")
    existing = {row[0] for row in cur.fetchall()}
    missing = [t for t in tables if t not in existing]
    if missing:
        raise SystemExit(f"Missing required tables in SQLite: {', '.join(missing)}")


def ensure_fixture_columns(conn: sqlite3.Connection) -> None:
    cur = conn.cursor()
    cur.execute("PRAGMA table_info(fixtures)")
    existing = {row[1] for row in cur.fetchall()}
    desired = {
        "lineup_confirmed": "INTEGER",
    }
    for name, ddl_type in desired.items():
        if name not in existing:
            cur.execute(f"ALTER TABLE fixtures ADD COLUMN {name} {ddl_type}")
    conn.commit()


def choose_keep_seasons(
    conn: sqlite3.Connection,
    league_ids: Sequence[int] | None = None,
    keep_all: bool = False,
) -> Set[int]:
    cur = conn.cursor()
    keep: Set[int] = set()
    if league_ids:
        q = ",".join("?" for _ in league_ids)
        cur.execute(f"select distinct league_id from seasons where league_id in ({q})", league_ids)
    else:
        cur.execute("select distinct league_id from seasons")
    leagues = [row[0] for row in cur.fetchall()]
    for league_id in leagues:
        cur.execute(
            """
            select id, is_current, end_date
            from seasons
            where league_id = ?
            order by is_current desc, end_date desc
            """,
            (league_id,),
        )
        rows = cur.fetchall()
        if not rows:
            continue
        current = next((r for r in rows if r[1]), None)
        if current:
            keep.add(current[0])
        if keep_all:
            keep.update(row[0] for row in rows)
            continue
        for r in rows:
            if current and r[0] == current[0]:
                continue
            keep.add(r[0])
            break
    return keep


def fetch_seasons(conn: sqlite3.Connection, keep_ids: Sequence[int]) -> List[Dict]:
    cur = conn.cursor()
    q = ",".join("?" for _ in keep_ids)
    cur.execute(
        f"select id, league_id, name, start_date, end_date, is_current from seasons where id in ({q})",
        keep_ids,
    )
    return [
        {
            "id": r[0],
            "league_id": r[1],
            "name": r[2],
            "start_date": r[3],
            "end_date": r[4],
            "is_current": bool(r[5]) if r[5] is not None else None,
        }
        for r in cur.fetchall()
    ]


def fetch_rounds(conn: sqlite3.Connection, keep_ids: Sequence[int]) -> List[Dict]:
    cur = conn.cursor()
    q = ",".join("?" for _ in keep_ids)
    cur.execute(
        f"""
        select id, league_id, season_id, stage_id, name, starting_at, ending_at,
               is_current, games_in_current_week, finished
        from rounds
        where season_id in ({q})
        """,
        keep_ids,
    )
    return [
        {
            "id": r[0],
            "league_id": r[1],
            "season_id": r[2],
            "stage_id": r[3],
            "name": r[4],
            "starting_at": r[5],
            "ending_at": r[6],
            "is_current": bool(r[7]),
            "games_in_current_week": bool(r[8]),
            "finished": bool(r[9]),
        }
        for r in cur.fetchall()
    ]


def extract_half_time_scores(extra_raw: object) -> Tuple[Optional[int], Optional[int]]:
    if not extra_raw:
        return None, None
    extra = None
    if isinstance(extra_raw, (dict, list)):
        extra = extra_raw
    else:
        try:
            extra = json.loads(extra_raw)
        except Exception:
            extra = None
    if not isinstance(extra, dict):
        return None, None
    scores = extra.get("scores")
    if not isinstance(scores, list):
        return None, None
    home_ht = None
    away_ht = None
    for score in scores:
        if not isinstance(score, dict):
            continue
        if str(score.get("description") or "").upper() != "1ST_HALF":
            continue
        score_obj = score.get("score") or {}
        if not isinstance(score_obj, dict):
            continue
        goals = score_obj.get("goals")
        participant = score_obj.get("participant")
        try:
            goals_val = int(goals) if goals is not None else None
        except Exception:
            goals_val = None
        if participant == "home":
            home_ht = goals_val
        elif participant == "away":
            away_ht = goals_val
    return home_ht, away_ht


def extract_placeholder_evidence(extra_raw: object) -> dict:
    """Keep explicit Sportmonks identity evidence; missing fields stay unknown."""
    try:
        extra = json.loads(extra_raw) if isinstance(extra_raw, str) else extra_raw
    except (TypeError, ValueError):
        extra = None
    if not isinstance(extra, dict):
        extra = {}
    participants = extra.get("participants")
    participant_flags = [p.get("placeholder") for p in participants if isinstance(p, dict)] if isinstance(participants, list) else []
    return {
        "provider_placeholder": extra.get("placeholder") if isinstance(extra.get("placeholder"), bool) else None,
        "provider_participant_placeholder": any(flag is True for flag in participant_flags) if participant_flags else None,
        "provider_observed_at": extra.get("_provider_observed_at"),
    }


def fetch_fixtures(
    conn: sqlite3.Connection,
    keep_ids: Sequence[int],
    upcoming_days: int = 45,
    days_back: Optional[int] = None,
) -> List[Dict]:
    cur = conn.cursor()
    q = ",".join("?" for _ in keep_ids)
    now = datetime.utcnow()
    upcoming_end = now + timedelta(days=max(upcoming_days, 0))
    if days_back is None:
        days_back = int(os.environ.get("EXPORT_DAYS_BACK", "0") or "0")
    days_back = max(days_back, 0)
    finished_start = (
        datetime.combine((now - timedelta(days=days_back)).date(), datetime.min.time())
        if days_back > 0
        else None
    )
    now_iso = now.isoformat(sep=" ")
    upcoming_iso = upcoming_end.isoformat(sep=" ")
    finished_iso = finished_start.isoformat(sep=" ") if finished_start else None
    # Null-scored postponements must still update serving status after kickoff.
    # Keep this extra lane bounded even when completed-history export is unbounded.
    postponed_iso = finished_iso or datetime.combine(
        (now - timedelta(days=2)).date(), datetime.min.time()
    ).isoformat(sep=" ")
    finished_clause = "home_score is not null and away_score is not null"
    if finished_iso:
        finished_clause += " and starting_at >= ?"
    cur.execute(
        f"""
        select id, league_id, season_id, starting_at, status, status_code,
               home_team_id, away_team_id, home_score, away_score, lineup_confirmed, extra
        from fixtures
        where season_id in ({q})
          and home_team_id is not null
          and away_team_id is not null
          and (
            ({finished_clause})
            or ((upper(coalesce(status, '')) in ('POST','POSTP','POSTPONED')
                 or upper(coalesce(status_code, '')) in ('POST','POSTP','POSTPONED'))
                and starting_at >= ? and starting_at <= ?)
            or (starting_at >= ? and starting_at <= ?)
          )
        """,
        [*keep_ids, *( [finished_iso] if finished_iso else []), postponed_iso, now_iso, now_iso, upcoming_iso],
    )
    fixtures = []
    for row in cur.fetchall():
        home_ht_score, away_ht_score = extract_half_time_scores(row[11])
        fixtures.append(
            {
                "id": row[0],
                "league_id": row[1],
                "season_id": row[2],
                "starting_at": row[3],
                "status": row[4],
                "status_code": row[5],
                "home_team_id": row[6],
                "away_team_id": row[7],
                "home_score": row[8],
                "away_score": row[9],
                "lineup_confirmed": bool(row[10]) if row[10] is not None else None,
                "home_ht_score": home_ht_score,
                "away_ht_score": away_ht_score,
                **extract_placeholder_evidence(row[11]),
            }
        )
    return fixtures


def fetch_fixtures_by_ids(conn: sqlite3.Connection, fixture_ids: Sequence[int]) -> List[Dict]:
    """Read an explicit fixture manifest without applying the rolling date window."""
    if not fixture_ids:
        return []
    cur = conn.cursor()
    q = ",".join("?" for _ in fixture_ids)
    cur.execute(
        f"""
        select id, league_id, season_id, starting_at, status, status_code,
               home_team_id, away_team_id, home_score, away_score, lineup_confirmed, extra
          from fixtures
         where id in ({q})
         order by starting_at desc, id desc
        """,
        list(fixture_ids),
    )
    fixtures: List[Dict] = []
    for row in cur.fetchall():
        home_ht_score, away_ht_score = extract_half_time_scores(row[11])
        fixtures.append(
            {
                "id": row[0],
                "league_id": row[1],
                "season_id": row[2],
                "starting_at": row[3],
                "status": row[4],
                "status_code": row[5],
                "home_team_id": row[6],
                "away_team_id": row[7],
                "home_score": row[8],
                "away_score": row[9],
                "lineup_confirmed": bool(row[10]) if row[10] is not None else None,
                "home_ht_score": home_ht_score,
                "away_ht_score": away_ht_score,
                **extract_placeholder_evidence(row[11]),
            }
        )
    found = {int(fixture["id"]) for fixture in fixtures}
    missing = sorted(set(int(value) for value in fixture_ids).difference(found))
    if missing:
        raise SystemExit(f"Explicit fixture export could not find source fixture IDs: {missing[:20]}")
    return fixtures


def validate_detail_payload(
    conn: sqlite3.Connection,
    fixtures: Sequence[Dict],
    require_player_stats: bool = False,
) -> List[int]:
    """Return completed fixtures whose source detail payload is unsafe to publish."""
    completed = [
        fixture
        for fixture in fixtures
        if fixture.get("home_score") is not None and fixture.get("away_score") is not None
    ]
    if not completed:
        return []
    fixture_ids = [int(fixture["id"]) for fixture in completed]
    q = ",".join("?" for _ in fixture_ids)
    lineup_rows = conn.execute(
        f"""
        select fixture_id, team_id, count(*) as row_count
          from fixture_players
         where fixture_id in ({q})
         group by fixture_id, team_id
        """,
        fixture_ids,
    ).fetchall()
    player_rows = conn.execute(
        f"""
        select fixture_id, team_id, count(distinct player_id || ':' || type_id) as row_count
          from fixture_player_statistics
         where fixture_id in ({q})
         group by fixture_id, team_id
        """,
        fixture_ids,
    ).fetchall()
    team_rows = conn.execute(
        f"""
        select fixture_id, team_id, count(distinct type_id) as row_count
          from fixture_statistics
         where fixture_id in ({q})
         group by fixture_id, team_id
        """,
        fixture_ids,
    ).fetchall()
    lineup_counts = {(int(row[0]), int(row[1])): int(row[2] or 0) for row in lineup_rows}
    player_counts = {(int(row[0]), int(row[1])): int(row[2] or 0) for row in player_rows}
    team_counts = {(int(row[0]), int(row[1])): int(row[2] or 0) for row in team_rows}
    unsafe: List[int] = []
    for fixture in completed:
        fixture_id = int(fixture["id"])
        teams = (int(fixture["home_team_id"]), int(fixture["away_team_id"]))
        if any(
            lineup_counts.get((fixture_id, team_id), 0) <= 0
            or team_counts.get((fixture_id, team_id), 0) <= 0
            for team_id in teams
        ):
            unsafe.append(fixture_id)
            continue
        if any(player_counts.get((fixture_id, team_id), 0) <= 0 for team_id in teams):
            unsafe.append(fixture_id)
    return sorted(set(unsafe))


def fetch_teams(conn: sqlite3.Connection, team_ids: Sequence[int]) -> List[Dict]:
    if not team_ids:
        return []
    cur = conn.cursor()
    q = ",".join("?" for _ in team_ids)
    cur.execute(
        f"select id, name, short_code, image_path from teams where id in ({q})", team_ids
    )
    return [
        {"id": r[0], "name": r[1], "short_code": r[2], "image_path": r[3]}
        for r in cur.fetchall()
    ]


def fetch_fixture_players(conn: sqlite3.Connection, fixture_ids: Sequence[int]) -> List[Dict]:
    if not fixture_ids:
        return []
    cur = conn.cursor()
    q = ",".join("?" for _ in fixture_ids)
    cur.execute(
        f"""
        select fixture_id, player_id, team_id, name, position, lineup_type, jersey_number,
               is_starter, minutes_played, position_name,
               detailed_position_id, detailed_position_name, detailed_position_code,
               formation_field, formation_position,
               lineup_detailed_position_id, lineup_detailed_position_name, lineup_detailed_position_code,
               position_abbr, extra
        from fixture_players
        where fixture_id in ({q})
        """,
        fixture_ids,
    )
    return [
        {
            "fixture_id": r[0],
            "player_id": r[1],
            "team_id": r[2],
            "name": r[3],
            "position": r[4],
            "lineup_type": r[5],
            "jersey_number": r[6],
            "is_starter": r[7],
            "minutes_played": r[8],
            "position_name": r[9],
            "detailed_position_id": r[10],
            "detailed_position_name": r[11],
            "detailed_position_code": r[12],
            "formation_field": r[13],
            "formation_position": r[14],
            "lineup_detailed_position_id": r[15],
            "lineup_detailed_position_name": r[16],
            "lineup_detailed_position_code": r[17],
            "position_abbr": r[18],
            "extra": r[19],
        }
        for r in cur.fetchall()
    ]


def fetch_fixture_statistics(conn: sqlite3.Connection, fixture_ids: Sequence[int]) -> List[Dict]:
    if not fixture_ids:
        return []
    cur = conn.cursor()
    q = ",".join("?" for _ in fixture_ids)
    cur.execute(
        f"""
        select fixture_id, team_id, type_id, max(code) as code, max(name) as name,
               max(location) as location, max(value) as value, max(extra) as extra
        from fixture_statistics
        where fixture_id in ({q})
        group by fixture_id, team_id, type_id
        """,
        fixture_ids,
    )
    return [
        {
            "fixture_id": r[0],
            "team_id": r[1],
            "type_id": r[2],
            "code": r[3],
            "name": r[4],
            "location": r[5],
            "value": r[6],
            "extra": r[7],
        }
        for r in cur.fetchall()
    ]


def fetch_fixture_player_statistics(conn: sqlite3.Connection, fixture_ids: Sequence[int]) -> List[Dict]:
    if not fixture_ids:
        return []
    cur = conn.cursor()
    q = ",".join("?" for _ in fixture_ids)
    cur.execute(
        f"""
        select fixture_id, player_id, team_id, type_id, code, name, value, extra
        from fixture_player_statistics
        where fixture_id in ({q})
        """,
        fixture_ids,
    )
    return [
        {
            "fixture_id": r[0],
            "player_id": r[1],
            "team_id": r[2],
            "type_id": r[3],
            "code": r[4],
            "name": r[5],
            "value": r[6],
            "extra": r[7],
        }
        for r in cur.fetchall()
    ]


def fetch_odds_snapshots(conn: sqlite3.Connection, fixture_ids: Sequence[int]) -> List[Dict]:
    if not fixture_ids:
        return []
    cur = conn.cursor()
    q = ",".join("?" for _ in fixture_ids)
    cur.execute(
        f"""
        select id, fixture_id, bookmaker_id, pulled_at, raw
        from odds_snapshots
        where fixture_id in ({q})
        """,
        fixture_ids,
    )
    def parse_raw(raw_value):
        if raw_value is None:
            return None
        if isinstance(raw_value, (dict, list)):
            return raw_value
        try:
            return json.loads(raw_value)
        except Exception:
            return raw_value

    return [
        {
            "id": r[0],
            "fixture_id": r[1],
            "bookmaker_id": r[2],
            "pulled_at": r[3],
            "raw": parse_raw(r[4]),
        }
        for r in cur.fetchall()
    ]


def fetch_odds_outcomes(conn: sqlite3.Connection, fixture_ids: Sequence[int]) -> List[Dict]:
    if not fixture_ids:
        return []
    cur = conn.cursor()
    q = ",".join("?" for _ in fixture_ids)
    cur.execute(
        f"""
        select rowid, fixture_id, bookmaker_id, market_key, selection_key,
               participant_type, participant_id, line,
               price_decimal, price_american, last_updated_at
        from odds_outcomes
        where fixture_id in ({q})
        """,
        fixture_ids,
    )
    deduped_rows: Dict[Tuple[object, ...], Dict] = {}
    skipped_invalid = 0
    skipped_duplicates = 0
    skipped_samples: List[str] = []
    for r in cur.fetchall():
        if not _valid_odds_price(r[8]):
            skipped_invalid += 1
            if len(skipped_samples) < 5:
                skipped_samples.append(
                    f"fixture_id={r[1]} market_key={r[3]} selection_key={r[4]} price_decimal={r[8]}"
                )
            continue
        row = {
            "_rowid": r[0],
            "fixture_id": r[1],
            "bookmaker_id": r[2],
            "market_key": r[3],
            "selection_key": r[4],
            "participant_type": r[5],
            "participant_id": r[6],
            "line": r[7],
            "price_decimal": r[8],
            "price_american": r[9],
            "last_updated_at": r[10],
        }
        identity = _odds_outcome_identity(row)
        existing = deduped_rows.get(identity)
        if existing is not None:
            skipped_duplicates += 1
            if _odds_outcome_rank(row) <= _odds_outcome_rank(existing):
                continue
        deduped_rows[identity] = row
    if skipped_invalid:
        sample_text = "; ".join(skipped_samples)
        log.warning(
            "Skipped %s odds_outcomes rows outside allowed price range [%s, %s]. Samples: %s",
            skipped_invalid,
            ODDS_MIN_PRICE,
            ODDS_MAX_PRICE,
            sample_text,
        )
    if skipped_duplicates:
        log.warning(
            "Collapsed %s duplicate odds_outcomes rows to the latest row per natural key.",
            skipped_duplicates,
        )
    return [
        {key: value for key, value in row.items() if key != "_rowid"}
        for row in deduped_rows.values()
    ]


def fetch_players(conn: sqlite3.Connection, player_ids: Sequence[int]) -> List[Dict]:
    if not player_ids:
        return []
    cur = conn.cursor()
    q = ",".join("?" for _ in player_ids)
    cur.execute(
        "select 1 from sqlite_master where name = 'team_squad_memberships' "
        "and type in ('table', 'view') limit 1"
    )
    has_squad_memberships = cur.fetchone() is not None

    if has_squad_memberships:
        cur.execute("pragma table_info(team_squad_memberships)")
        squad_columns = {str(row[1]) for row in cur.fetchall()}
    else:
        squad_columns = set()

    required_squad_columns = {"player_id", "team_id", "is_active"}
    if required_squad_columns.issubset(squad_columns):
        seen_expression = "last_seen_at" if "last_seen_at" in squad_columns else "NULL"
        order_columns = []
        if "provider_started_at" in squad_columns:
            order_columns.append("provider_started_at desc")
        if "last_seen_at" in squad_columns:
            order_columns.append("last_seen_at desc")
        if "last_snapshot_id" in squad_columns:
            order_columns.append("last_snapshot_id desc")
        order_columns.append("team_id asc")
        cur.execute(
            f"""
            with current_assignment as (
                select player_id, team_id, {seen_expression} as last_seen_at,
                       row_number() over (
                           partition by player_id
                           order by {', '.join(order_columns)}
                       ) as assignment_rank
                from team_squad_memberships
                where is_active = 1
            )
            select p.id, p.name, p.display_name, p.short_name, p.common_name,
                   ca.team_id, coalesce(ca.last_seen_at, p.team_updated_at), p.image_path
            from players p
            left join current_assignment ca
              on ca.player_id = p.id and ca.assignment_rank = 1
            where p.id in ({q})
            """,
            player_ids,
        )
    else:
        # Older local databases may predate squad memberships. Keep the
        # exporter usable there, while current databases always use the
        # canonical active assignment above.
        cur.execute(
            f"""
            select id, name, display_name, short_name, common_name, team_id, team_updated_at, image_path
            from players
            where id in ({q})
            """,
            player_ids,
        )
    return [
        {
            "id": r[0],
            "name": r[1],
            "display_name": r[2],
            "short_name": r[3],
            "common_name": r[4],
            "team_id": r[5],
            "team_updated_at": r[6],
            "image_path": r[7],
        }
        for r in cur.fetchall()
    ]


def fetch_player_team_history(conn: sqlite3.Connection, player_ids: Sequence[int]) -> List[Dict]:
    if not player_ids:
        return []
    cur = conn.cursor()
    q = ",".join("?" for _ in player_ids)
    cur.execute(
        f"""
        select id, player_id, team_id, source, effective_from, effective_to, created_at, updated_at
        from player_team_history
        where player_id in ({q})
        """,
        player_ids,
    )
    return [
        {
            "id": r[0],
            "player_id": r[1],
            "team_id": r[2],
            "source": r[3],
            "effective_from": r[4],
            "effective_to": r[5],
            "created_at": r[6],
            "updated_at": r[7],
        }
        for r in cur.fetchall()
    ]


def fetch_sidelined_players(conn: sqlite3.Connection, team_ids: Sequence[int]) -> List[Dict]:
    if not team_ids:
        return []
    cur = conn.cursor()
    q = ",".join("?" for _ in team_ids)
    cur.execute(
        f"""
        select id, player_id, team_id, category, type_id, season_id,
               start_date, end_date, games_missed, completed, updated_at, extra
        from sidelined_players
        where team_id in ({q})
        """,
        team_ids,
    )
    return [
        {
            "id": r[0],
            "player_id": r[1],
            "team_id": r[2],
            "category": r[3],
            "type_id": r[4],
            "season_id": r[5],
            "start_date": r[6],
            "end_date": r[7],
            "games_missed": r[8],
            "completed": r[9],
            "updated_at": r[10],
            "extra": r[11],
        }
        for r in cur.fetchall()
    ]


def rest_headers() -> Dict[str, str]:
    return {
        "apikey": SUPABASE_KEY,
        "Authorization": f"Bearer {SUPABASE_KEY}",
        "Content-Type": "application/json",
        "Prefer": "return=minimal,resolution=merge-duplicates",
    }


def delete_fixture_rows(table: str, fixture_ids: Sequence[int], dry_run: bool) -> Tuple[int, List[int]]:
    if not fixture_ids or dry_run:
        return 0, []

    url = SUPABASE_URL.rstrip("/") + REST_PATH + f"/{table}"
    chunk = max(int(os.environ.get("SUPABASE_DELETE_CHUNK", os.environ.get("SUPABASE_EXPORT_CHUNK", "50"))), 1)
    pause = max(float(os.environ.get("SUPABASE_EXPORT_SLEEP", "0.5")), 0.0)
    max_retries = max(int(os.environ.get("SUPABASE_EXPORT_RETRIES", "3")), 0)
    headers = {**rest_headers(), "Prefer": "count=exact"}
    fixture_ids = list(fixture_ids)
    total_batches = (len(fixture_ids) + chunk - 1) // chunk
    total = 0
    missed_fixture_ids: List[int] = []

    def run_delete_batch(batch_ids: List[int]) -> Tuple[bool, Optional[requests.Response], Optional[Exception]]:
        attempt = 0
        while True:
            try:
                resp = requests.delete(
                    url,
                    headers=headers,
                    params={"fixture_id": f"in.({','.join(str(x) for x in batch_ids)})"},
                    timeout=60,
                )
            except requests.RequestException as exc:
                if attempt >= max_retries:
                    return False, None, exc
                attempt += 1
                time.sleep(pause * (2**attempt))
                continue
            if resp.ok:
                return True, resp, None
            if attempt >= max_retries:
                return False, resp, None
            attempt += 1
            time.sleep(pause * (2**attempt))

    def delete_with_split(batch_ids: List[int]) -> None:
        nonlocal total
        ok, resp, exc = run_delete_batch(batch_ids)
        if ok and resp is not None:
            content_range = resp.headers.get("Content-Range", "")
            if "/" in content_range:
                count = content_range.split("/")[-1]
                if count and count != "*":
                    try:
                        total += int(count)
                    except ValueError:
                        pass
            return

        error_text = str(exc) if exc is not None else f"{resp.status_code}: {resp.text}" if resp is not None else "unknown"
        timeout_like = _is_timeout_error_message(error_text)

        if timeout_like and len(batch_ids) > 1:
            mid = len(batch_ids) // 2
            left = batch_ids[:mid]
            right = batch_ids[mid:]
            log.warning(
                "Delete timeout-like failure on %s (%s fixtures). Splitting into %s + %s.",
                table,
                len(batch_ids),
                len(left),
                len(right),
            )
            delete_with_split(left)
            delete_with_split(right)
            return

        if timeout_like:
            log.error("Delete failed after split to single fixture on %s fixture_id=%s: %s", table, batch_ids[0], error_text)
            missed_fixture_ids.extend(batch_ids)
            return

        raise SystemExit(f"Supabase delete from {table} failed: {error_text}")

    for i in range(0, len(fixture_ids), chunk):
        batch_ids = fixture_ids[i : i + chunk]
        batch_index = i // chunk + 1
        log.info("Deleting %s batch %s/%s (%s fixtures)", table, batch_index, total_batches, len(batch_ids))
        delete_with_split(batch_ids)
        if pause:
            time.sleep(pause)
    return total, sorted(set(missed_fixture_ids))


def upsert_season_metadata(target_conn, rows: Sequence[Dict]) -> None:
    """Merge fixture-derived season stubs without replacing known metadata."""
    from psycopg2.extras import execute_values

    values = []
    for row in sorted(rows, key=lambda row: row["id"]):
        fields = []
        for column in ("name", "start_date", "end_date"):
            value = row.get(column)
            if isinstance(value, str):
                value = value.strip() or None
            fields.append(value)
        values.append((row["id"], row["league_id"], *fields, row.get("is_current")))

    with target_conn.cursor() as cursor:
        # The fixture feed can send a season ID without metadata, and its
        # SQLite stub defaults is_current to false. Use that flag only when
        # the incoming season includes its dates.
        execute_values(cursor, """
            insert into public.seasons as existing
                (id, league_id, name, start_date, end_date, is_current)
            values %s
            on conflict (id) do update set
                league_id = excluded.league_id,
                name = coalesce(excluded.name, existing.name),
                start_date = coalesce(excluded.start_date, existing.start_date),
                end_date = coalesce(excluded.end_date, existing.end_date),
                is_current = case
                    when excluded.start_date is not null and excluded.end_date is not null
                    then coalesce(excluded.is_current, existing.is_current)
                    else existing.is_current
                end
        """, values, page_size=500)


def confirmed_postponement_score(cur, fixture, quarantine_checked_at) -> bool:
    """Corroborate the score independently of changes to optional match detail."""
    from scripts.postmatch_fixture_detail_delivery import (
        FINISHED_STATUSES, ProviderDetailIncompleteError, parse_iso,
        revalidation_fixture_status, strict_status_identity,
    )

    statuses = {str(fixture.get(key) or "").upper() for key in ("status", "status_code")} - {""}
    start = parse_iso(fixture.get("starting_at"))
    expected = (fixture["home_score"], fixture["away_score"])
    if (not statuses or not statuses <= FINISHED_STATUSES or not start or not quarantine_checked_at
            or any(type(score) is not int or score < 0 for score in expected)):
        return False
    cutoff = max(start, quarantine_checked_at)
    cur.execute("""select payload, fetched_at, last_seen_at
                   from public.fixture_detail_snapshots
                   where fixture_id = %s and last_seen_at > %s
                   order by last_seen_at desc, id desc limit 2""", (fixture["id"], cutoff))
    observations = {}
    for payload, fetched_at, last_seen_at in cur.fetchall():
        for observed_at in {fetched_at, last_seen_at}:
            if observed_at > cutoff:
                observations[observed_at] = payload
    latest = sorted(observations, reverse=True)[:2]
    if len(latest) != 2 or (latest[0] - latest[1]).total_seconds() < 60:
        return False
    identity = {key: fixture[key] for key in ("home_team_id", "away_team_id")}
    identity["fixture_id"] = fixture["id"]
    for observed_at in latest:
        payload = observations[observed_at]
        try:
            strict_status_identity(payload, identity)
            if (revalidation_fixture_status(payload) not in FINISHED_STATUSES
                    or parse_iso(payload.get("starting_at")) != start
                    or any(type(payload.get(key)) is not int or payload[key] != fixture.get(key)
                           for key in ("league_id", "season_id"))):
                return False
        except (AttributeError, ProviderDetailIncompleteError, TypeError, ValueError):
            return False
        scores = {}
        raw_scores = payload.get("scores")
        if not isinstance(raw_scores, list):
            return False
        for entry in raw_scores:
            if not isinstance(entry, dict) or entry.get("type_id") != 1525:
                continue
            value = entry.get("score")
            side = value.get("participant") if isinstance(value, dict) else None
            if (side not in ("home", "away") or side in scores
                    or entry.get("participant_id") != identity[f"{side}_team_id"]
                    or entry.get("fixture_id") != fixture["id"]
                    or type(value.get("goals")) is not int or value["goals"] < 0):
                return False
            scores[side] = value["goals"]
        if (scores.get("home"), scores.get("away")) != expected:
            return False
    return True


def upsert_fixture_core(target_conn, rows: Sequence[Dict], *, defer_commit: bool = False) -> list[Dict]:
    """Write fixture core rows and return the expected values after the score guard."""
    from psycopg2 import sql
    from psycopg2.extras import Json, execute_values

    if not rows:
        return []
    try:
        with target_conn.cursor() as cur:
            revision_contexts = begin_core_revision(cur)
            expected_writes = []
            # Bound round trips and acquire overlapping batches in ID order.
            for offset in range(0, len(rows), 500):
                batch = sorted((dict(row) for row in rows[offset:offset + 500]), key=lambda row: row["id"])
                ids = [row["id"] for row in batch]
                cur.execute("select id from public.fixtures where id = any(%s) order by id for update", (ids,))
                cur.execute("""select fixture_id, exclusion_type, evidence, last_checked_at from public.fixture_stats_quality_exclusions
                               where fixture_id = any(%s) order by fixture_id for update""", (ids,))
                recovering = {fixture_id: checked_at for fixture_id, kind, evidence, checked_at in cur.fetchall()
                                  if kind == "provider_unavailable"
                                  and str((evidence or {}).get("provider_status", "")).upper() in {"POST", "POSTP", "POSTPONED"}}
                columns = list(batch[0])
                if not {"home_score", "away_score"} <= set(columns):
                    raise ValueError("Fixture core export requires explicit score fields")
                update_columns = [key for key in columns if key != "id"]
                if not update_columns:
                    raise ValueError("Fixture core export requires mutable columns")
                for row in batch:
                    if set(row) != set(columns):
                        raise ValueError("Fixture core batch has inconsistent columns")
                    postponed = {str(row.get(key) or "").upper() for key in ("status", "status_code")} & {"POST", "POSTP", "POSTPONED"}
                    if postponed or (row["id"] in recovering and not confirmed_postponement_score(
                            cur, row, recovering[row["id"]])):
                        row["home_score"] = row["away_score"] = None
                expected_writes.extend(batch)
                statement = sql.SQL(
                    "insert into public.fixtures as target ({}) values %s "
                    "on conflict (id) do update set {} "
                    "where ({}) is distinct from ({})"
                ).format(
                    sql.SQL(",").join(map(sql.Identifier, columns)),
                    sql.SQL(",").join(sql.SQL("{} = excluded.{}").format(sql.Identifier(key), sql.Identifier(key))
                                      for key in update_columns),
                    sql.SQL(",").join(sql.Identifier("target", key) for key in update_columns),
                    sql.SQL(",").join(sql.Identifier("excluded", key) for key in update_columns),
                )
                execute_values(cur, statement, [[Json(row.get(key)) if isinstance(row.get(key), (dict, list))
                                                else row.get(key) for key in columns] for row in batch], page_size=500)
                postponed = [(row["id"], next(str(row.get(key)).upper() for key in ("status", "status_code")
                              if str(row.get(key) or "").upper() in {"POST", "POSTP", "POSTPONED"}))
                             for row in batch if {str(row.get(key) or "").upper() for key in ("status", "status_code")}
                             & {"POST", "POSTP", "POSTPONED"}]
                if postponed:
                    # Discovery itself must establish the gate. No detail worker
                    # runs for POST, so relying on that worker leaves a gap.
                    execute_values(cur, """
                        insert into public.fixture_stats_quality_exclusions
                          (fixture_id, league_id, season_id, exclusion_type, reason, source, evidence,
                           next_review_at, last_checked_at, updated_at)
                        select f.id, f.league_id, f.season_id, 'provider_unavailable',
                               'Postponed fixture observed by core discovery',
                               'fixture_core_discovery',
                               jsonb_build_object('provider_status', observed.status,
                                                  'source', 'fixture_core_discovery'),
                               now() + interval '7 days', now(), now()
                        from (values %s) as observed(id,status)
                        join public.fixtures f on f.id = observed.id
                        on conflict (fixture_id) do update set
                          evidence = fixture_stats_quality_exclusions.evidence || excluded.evidence,
                          last_checked_at = now(), updated_at = now()
                        where fixture_stats_quality_exclusions.exclusion_type = 'provider_unavailable'
                          and upper(coalesce(fixture_stats_quality_exclusions.evidence->>'provider_status',''))
                              in ('POST','POSTP','POSTPONED')
                    """, postponed, page_size=500)
            finish_core_revision(cur, revision_contexts, expected_writes, "fixture_core_export")
        if not defer_commit:
            target_conn.commit()
        return expected_writes
    except Exception:
        if not defer_commit:
            target_conn.rollback()
        raise


def reviewed_abandoned_result(fixture_id: int, fixture: Sequence,
                              exclusion: Sequence) -> bool:
    """The KNVB awarded this stopped match as a 4-0 league result.

    This is a single reviewed exception, not a rule for abandoned matches.
    https://www.knvb.nl/nieuws/organisatie/berichten/72372/cambuur-go-ahead-eagles-definitief-gestaakt
    """
    return (fixture_id == 19714606
            and tuple(fixture) == (1435, 664, 72, 27958, "FT", 4, 0)
            and exclusion[0] == "provider_unavailable"
            and (exclusion[1] or {}).get("provider_status") == "ABANDONED"
            and exclusion[4] == "stats_integrity_audit")


def verified_abandoned_reschedule(cur, fixture_id: int, fixture: Sequence,
                                  data: Dict, observed_at: datetime) -> bool:
    """Require an archived earlier abandoned kickoff and a proved later replay."""
    from psycopg2.extras import Json
    from scripts.postmatch_fixture_detail_delivery import strict_status_identity

    kickoff_epoch = data.get("starting_at_timestamp")
    if type(kickoff_epoch) is not int or (data.get("league_id"), data.get("season_id")) != tuple(fixture[2:4]):
        return False

    cur.execute("""
        select f.starting_at,
               leaderboard_shadow_v1.fixture_verified_finished_at_v1(
                   %s::jsonb, f.status, f.starting_at, %s::timestamptz
               )
        from public.fixtures f where f.id = %s
    """, (Json(data), observed_at, fixture_id))
    kickoff, verified_finish = cur.fetchone()
    if (kickoff is None or verified_finish is None
            or int(kickoff.timestamp()) != kickoff_epoch):
        return False

    cur.execute("""
        select payload, fetched_at from public.fixture_detail_snapshots
        where fixture_id = %s and provider_status = 'ABANDONED'
          and fetched_at < %s
          and payload->>'starting_at_timestamp' <> %s
        order by fetched_at desc limit 1
    """, (fixture_id, kickoff, str(kickoff_epoch)))
    archived = cur.fetchone()
    if not archived:
        return False
    previous, fetched_at = archived
    identity = {"fixture_id": fixture_id, "home_team_id": fixture[0], "away_team_id": fixture[1]}
    strict_status_identity(previous, identity)
    previous_epoch = previous.get("starting_at_timestamp")
    return (
        type(previous_epoch) is int and 0 < previous_epoch < kickoff_epoch
        and (previous.get("league_id"), previous.get("season_id")) == tuple(fixture[2:4])
        and datetime.fromtimestamp(previous_epoch, timezone.utc) <= fetched_at
        and datetime.fromtimestamp(previous_epoch, timezone.utc).date() < kickoff.astimezone(timezone.utc).date()
    )


def lock_fixture_recovery(cur, fixture_id: int, snapshot_id: int | None,
                          appearances: Sequence[Dict], team_stats: Sequence[Dict],
                          player_stats: Sequence[Dict]) -> bool:
    """Validate recovery under the parent/exclusion locks used by quarantine writers.

    The caller holds the fixture source transaction fence.

    SQLite is only staging. Replacement, quarantine release, projection and
    accepted-snapshot activation must commit together on the serving database.
    """
    cur.execute("""select home_team_id, away_team_id, league_id, season_id,
                          status, home_score, away_score
                   from public.fixtures where id = %s for update""", (fixture_id,))
    fixture = cur.fetchone()
    if not fixture:
        raise ValueError("Fixture recovery has no canonical fixture")
    cur.execute("""select exclusion_type, evidence, last_checked_at, next_review_at, source
                   from public.fixture_stats_quality_exclusions
                   where fixture_id = %s for update""", (fixture_id,))
    exclusion = cur.fetchone()
    if not exclusion:
        return False
    if exclusion[0] != "provider_unavailable" or snapshot_id is None:
        raise ValueError("Fixture quarantine cannot be released by this export")
    old_status = (exclusion[1] or {}).get("provider_status")
    reviewed_abandoned = reviewed_abandoned_result(fixture_id, fixture, exclusion)
    needs_reschedule_proof = bool(
        old_status and str(old_status).upper() not in {"POST", "POSTP", "POSTPONED"} and not reviewed_abandoned
    )
    if needs_reschedule_proof and (old_status != "ABANDONED" or exclusion[4] != "stats_integrity_audit"):
        raise ValueError("Non-postponement status quarantine requires separate review")
    cur.execute("""select payload, quality_status, last_seen_at, normalized_hash from public.fixture_detail_snapshots
                   where id = %s and fixture_id = %s for update""", (snapshot_id, fixture_id))
    snapshot = cur.fetchone()
    if not snapshot or snapshot[1] not in {"ready", "accepted", "provider_sparse"}:
        raise ValueError("Quarantine recovery requires validated provider detail")
    if exclusion[2] is None or snapshot[2] <= exclusion[2]:
        raise ValueError("Provider snapshot predates the current quarantine evidence")

    from jxd.sync import _extract_stat_value, _extract_minutes, _is_starter
    from scripts.postmatch_fixture_detail_delivery import (
        DERIVED_STAT_TYPE_IDS, FINISHED_STATUSES, assess_provider_payload,
        revalidation_fixture_status, strict_status_identity,
    )

    data = snapshot[0]
    _, teams = strict_status_identity(data, {"fixture_id": fixture_id,
                                           "home_team_id": fixture[0], "away_team_id": fixture[1]})
    assessment = assess_provider_payload(data)
    if (revalidation_fixture_status(data) not in FINISHED_STATUSES
            or assessment.status not in {"ready", "provider_sparse"}):
        raise ValueError("Provider recovery identity, status or detail evidence is inconsistent")
    if assessment.status == "provider_sparse":
        # This is the existing two-response policy, persisted by the ordinary
        # detail worker after source validation, not a status-only certificate.
        cur.execute("""select stable_fetch_count, last_normalized_hash, last_checked_at, source_snapshot
                       from public.fixture_detail_delivery_status
                       where fixture_id = %s and status = 'running' and provider_finished
                       for update""", (fixture_id,))
        confirmation = cur.fetchone()
        if (not confirmation or (confirmation[0] or 0) < 2 or confirmation[1] != snapshot[3]
                or confirmation[2] is None or confirmation[2] <= exclusion[2] or not confirmation[3]):
            raise ValueError("Provider-sparse recovery requires current durable matching-response evidence")
    raw_appearances = {(row.get("player_id"), row.get("team_id")) for row in data["lineups"]}
    if raw_appearances != {(row.get("player_id"), row.get("team_id")) for row in appearances}:
        raise ValueError("Recovery export does not contain the provider appearances")
    expected_lineups = {}
    for lineup in data["lineups"]:
        player_id, team_id = lineup.get("player_id"), lineup.get("team_id")
        starter = _is_starter(lineup.get("type") or lineup.get("type_id") or lineup.get("lineup_type"))
        minutes = _extract_minutes(lineup, lineup.get("details", []))
        if (type(player_id) is not int or player_id <= 0 or type(team_id) is not int
                or team_id not in teams or starter is None
                or ("fixture_id" in lineup and (type(lineup["fixture_id"]) is not int or lineup["fixture_id"] != fixture_id))):
            raise ValueError("Recovery appearance identity/participation is incomplete")
        if starter and (minutes is None or minutes < 0):
            raise ValueError("Recovery starter minutes are incomplete")
        expected_lineups[player_id, team_id] = (starter, minutes)
    if any(sum(starter for (player, side), (starter, minutes) in expected_lineups.items() if side == team) != 11
           for team in teams):
        raise ValueError("Recovery requires the complete starting lineups")
    if expected_lineups != {(row["player_id"], row["team_id"]): (row.get("is_starter"), row.get("minutes_played"))
                            for row in appearances}:
        raise ValueError("Recovery export differs from the provider participation")
    for raw, exported, player in ((data["statistics"], team_stats, False),
                                  ([(dict(detail, player_id=lineup.get("player_id"), team_id=lineup.get("team_id")))
                                    for lineup in data["lineups"] for detail in lineup.get("details", [])], player_stats, True)):
        def key(row):
            team_id = row.get("team_id") or row.get("participant_id")
            type_id = row.get("type_id") or (row.get("type") or {}).get("id")
            identities = [team_id, type_id] + ([row.get("player_id")] if player else [])
            if (any(type(value) is not int or value <= 0 for value in identities)
                    or team_id not in teams
                    or ("fixture_id" in row and (type(row["fixture_id"]) is not int or row["fixture_id"] != fixture_id))):
                raise ValueError("Recovery statistic identity is malformed or inconsistent")
            return (row.get("player_id") if player else None, team_id, type_id)
        provided = {key(row): Decimal(str(row["value"])) for row in exported
                    if row.get("value") is not None and row.get("type_id") not in DERIVED_STAT_TYPE_IDS}
        expected = {}
        for row in raw:
            value = _extract_stat_value(row.get("data") or row.get("value"))
            if value is not None:
                expected[key(row)] = Decimal(str(value))
        if provided != expected:
            raise ValueError("Recovery export differs from the captured provider statistics")
    from jxd.sync import SyncService
    home_score, away_score = SyncService(None, None)._extract_scores(data.get("scores") or data.get("score"))
    if home_score is None or away_score is None:
        raise ValueError("Recovery requires explicit completed-match scores")
    if reviewed_abandoned and (home_score, away_score) != (4, 0):
        raise ValueError("Adjudicated match score differs from the KNVB final result")
    if needs_reschedule_proof and (
        (home_score, away_score) != tuple(fixture[5:7])
        or not verified_abandoned_reschedule(cur, fixture_id, fixture, data, snapshot[2])
    ):
        raise ValueError("Abandoned fixture recovery requires a verified rescheduled match")
    revision_contexts = begin_core_revision(cur)
    cur.execute("update public.fixtures set home_score = %s, away_score = %s where id = %s",
                (home_score, away_score, fixture_id))
    finish_core_revision(cur, revision_contexts,
                         [{"id": fixture_id, "home_score": home_score, "away_score": away_score}],
                         "fixture_quarantine_recovery")
    return True


def read_bulk_detail_deferrals(target_conn, fixture_ids: Sequence[int]) -> Dict[int, str]:
    """Recognize no-write outcomes of the snapshotless bulk publisher.

    Accepted snapshot evidence is durable. Unknown and eligible first-time
    fixtures still go through the locked publisher and all its live checks.
    """
    deferred = {}
    try:
        with target_conn.cursor() as cur:
            for offset in range(0, len(fixture_ids), 1000):
                cur.execute(
                    """
                    select f.id, case
                      when exclusion.fixture_id is not null then 'quarantine_requires_validated_snapshot'
                      when delivery.accepted_snapshot_id is not null or exists (
                        select 1 from public.fixture_detail_snapshots snapshot
                        where snapshot.fixture_id = f.id and snapshot.accepted_at is not null
                      ) then 'verified_snapshot_required'
                    end
                    from public.fixtures f
                    left join public.fixture_stats_quality_exclusions exclusion on exclusion.fixture_id = f.id
                    left join public.fixture_detail_delivery_status delivery on delivery.fixture_id = f.id
                    where f.id = any(%s::bigint[])
                    """,
                    (list(fixture_ids[offset:offset + 1000]),),
                )
                deferred.update((fixture_id, reason) for fixture_id, reason in cur.fetchall() if reason)
    finally:
        target_conn.rollback()
    return deferred


def atomic_fixture_detail_publish(
    target_conn,
    *,
    fixture_id: int,
    snapshot_id: int | None,
    fixture_players: Sequence[Dict],
    fixture_statistics: Sequence[Dict],
    fixture_player_statistics: Sequence[Dict],
    player_dimensions: Sequence[Dict] = (),
    defer_quarantined: bool = False,
) -> Dict:
    """Replace one fixture's raw detail through the dependency-safe RPC."""
    def json_rows(rows: Sequence[Dict]) -> list[Dict]:
        normalized: list[Dict] = []
        for row in rows:
            value = dict(row)
            if isinstance(value.get("extra"), str):
                try:
                    value["extra"] = json.loads(value["extra"])
                except (TypeError, ValueError, json.JSONDecodeError):
                    pass
            normalized.append(value)
        return normalized

    payloads = (
        json.dumps(json_rows(player_dimensions), default=str),
        json.dumps(json_rows(fixture_players), default=str),
        json.dumps(json_rows(fixture_statistics), default=str),
        json.dumps(json_rows(fixture_player_statistics), default=str),
    )
    try:
        with target_conn.cursor() as cur:
            lock_source_writes(cur)
            if defer_quarantined and snapshot_id is None:
                cur.execute("select id from public.fixtures where id = %s for update", (fixture_id,))
                cur.execute("select fixture_id from public.fixture_stats_quality_exclusions where fixture_id = %s for update", (fixture_id,))
                if cur.fetchone():
                    target_conn.commit()
                    return {"fixture_id": fixture_id, "deferred": "quarantine_requires_validated_snapshot"}
            recovering = lock_fixture_recovery(cur, fixture_id, snapshot_id,
                                                fixture_players, fixture_statistics,
                                                fixture_player_statistics)
            cur.execute(
                """
                select public.publish_fixture_detail_atomic_v2(
                  %s, %s, %s::jsonb, %s::jsonb, %s::jsonb, %s::jsonb
                )
                """,
                (fixture_id, snapshot_id, *payloads),
            )
            row = cur.fetchone()
            if row and row[0].get("deferred") == "verified_snapshot_required":
                target_conn.commit()
                return row[0]
            if recovering:
                cur.execute("delete from public.fixture_stats_quality_exclusions where fixture_id = %s", (fixture_id,))
                cur.execute("select public.refresh_player_stats_for_fixture(%s)", (fixture_id,))
                cur.execute("""update public.fixture_detail_snapshots
                               set quality_status = 'accepted', accepted_at = coalesce(accepted_at, now())
                               where id = %s and fixture_id = %s""", (snapshot_id, fixture_id))
            capture_fixture_id(cur, fixture_id)
        target_conn.commit()
        return row[0] if row else {"fixture_id": fixture_id}
    except Exception:
        target_conn.rollback()
        raise


def load_batch_snapshot_ids(path: str, fixture_ids_csv: str | None) -> Dict[int, int]:
    """Validate the exact fixture-to-snapshot map before any export writes."""
    if not fixture_ids_csv:
        raise ValueError("batch snapshot IDs require explicit fixture IDs")
    fixture_ids = [int(value.strip()) for value in fixture_ids_csv.split(",") if value.strip()]
    if not 1 <= len(fixture_ids) <= 20 or any(value <= 0 for value in fixture_ids):
        raise ValueError("batch export requires 1..20 positive fixture IDs")
    if len(set(fixture_ids)) != len(fixture_ids):
        raise ValueError("batch fixture IDs must be unique")

    def unique_object(pairs):
        result = {}
        for key, value in pairs:
            if key in result:
                raise ValueError("duplicate fixture ID in snapshot map")
            result[key] = value
        return result

    raw = json.loads(Path(path).read_text(encoding="utf-8"), object_pairs_hook=unique_object)
    if not isinstance(raw, dict) or set(raw) != {str(value) for value in fixture_ids}:
        raise ValueError("batch snapshot IDs must match the explicit fixture IDs exactly")
    if any(not isinstance(value, int) or isinstance(value, bool) or value <= 0 for value in raw.values()):
        raise ValueError("batch snapshot IDs must be positive integers")
    return {int(key): value for key, value in raw.items()}


def upsert_table(table: str, rows: List[Dict], on_conflict: str, dry_run: bool) -> Tuple[int, int]:
    if not rows:
        return 0, 0
    rows = filter_rows_for_remote_schema(table, rows)
    if not rows:
        return 0, 0
    if dry_run:
        return len(rows), 0
    if table == "seasons":
        if not SUPABASE_DB_URL or psycopg2 is None:
            raise RuntimeError("Season export requires PostgreSQL for safe partial metadata updates")
        with closing(psycopg2.connect(SUPABASE_DB_URL, connect_timeout=20)) as target_conn, target_conn:
            upsert_season_metadata(target_conn, rows)
        return len(rows), 0
    if table == "fixtures":
        if not SUPABASE_DB_URL or psycopg2 is None:
            raise RuntimeError("Fixture core export requires PostgreSQL for quarantine-safe result publication")
        with psycopg2.connect(SUPABASE_DB_URL, connect_timeout=20) as target_conn:
            upsert_fixture_core(target_conn, rows)
        return len(rows), 0

    url = SUPABASE_URL.rstrip("/") + REST_PATH + f"/{table}"
    total = 0
    # Keep the REST exporter within the P3 SLA without weakening correctness.
    # The request is split recursively on a provider timeout, so a larger
    # starting batch is safe while avoiding thousands of 50-row requests.
    # Operators can still tune these explicitly for a constrained Supabase
    # project, but the production defaults are sized for the largest detail
    # table (fixture_player_statistics).
    chunk = max(int(os.environ.get("SUPABASE_EXPORT_CHUNK", "500")), 1)
    pause = max(float(os.environ.get("SUPABASE_EXPORT_SLEEP", "0.05")), 0.0)
    max_retries = max(int(os.environ.get("SUPABASE_EXPORT_RETRIES", "3")), 0)
    headers = rest_headers()
    total_batches = (len(rows) + chunk - 1) // chunk
    timeout_split_count = 0

    def run_upsert_batch(batch_rows: List[Dict]) -> Tuple[bool, Optional[requests.Response], Optional[Exception]]:
        attempt = 0
        while True:
            try:
                resp = requests.post(
                    url,
                    headers=headers,
                    params={"on_conflict": on_conflict},
                    data=json.dumps(batch_rows),
                    timeout=60,
                )
            except requests.RequestException as exc:
                if attempt >= max_retries:
                    return False, None, exc
                attempt += 1
                time.sleep(pause * (2**attempt))
                continue
            if resp.ok:
                return True, resp, None
            if attempt >= max_retries:
                return False, resp, None
            attempt += 1
            time.sleep(pause * (2**attempt))

    def upsert_with_split(batch_rows: List[Dict]) -> int:
        nonlocal timeout_split_count
        ok, resp, exc = run_upsert_batch(batch_rows)
        if ok:
            return len(batch_rows)

        error_text = str(exc) if exc is not None else f"{resp.status_code}: {resp.text}" if resp is not None else "unknown"
        timeout_like = _is_timeout_error_message(error_text)
        if timeout_like and len(batch_rows) > 1:
            timeout_split_count += 1
            mid = len(batch_rows) // 2
            left = batch_rows[:mid]
            right = batch_rows[mid:]
            log.warning(
                "Upsert timeout-like failure on %s (%s rows). Splitting into %s + %s.",
                table,
                len(batch_rows),
                len(left),
                len(right),
            )
            return upsert_with_split(left) + upsert_with_split(right)
        if timeout_like:
            raise SystemExit(f"Supabase upsert to {table} failed on single-row batch after timeout retries: {error_text}")
        raise SystemExit(f"Supabase upsert to {table} failed: {error_text}")

    for i in range(0, len(rows), chunk):
        batch_index = i // chunk + 1
        log.info("Upserting %s batch %s/%s (%s rows)", table, batch_index, total_batches, len(rows[i : i + chunk]))
        batch = rows[i : i + chunk]
        total += upsert_with_split(batch)
        if pause:
            time.sleep(pause)
    return total, timeout_split_count


def prune_fixtures(keep_ids: Sequence[int], dry_run: bool) -> int:
    if dry_run:
        return 0
    if not keep_ids or not SUPABASE_DB_URL or psycopg2 is None:
        raise ValueError("Fixture pruning requires explicit retained seasons and PostgreSQL")
    # A membership change cannot produce a status/score successor. It must
    # still share the writer fence so no certified revision races a deletion.
    with psycopg2.connect(SUPABASE_DB_URL, connect_timeout=20) as target:
        with target.cursor() as cur:
            cur.execute("set local lock_timeout = '5s'")
            cur.execute("set local statement_timeout = '20s'")
            lock_source_writes(cur)
            cur.execute("delete from public.fixtures where season_id <> all(%s)", (list(keep_ids),))
            return cur.rowcount


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--strict", action="store_true", default=True)
    parser.add_argument("--log-detail-inventory", action="store_true",
                        help="Log the ordered fixture IDs and successful atomic detail outcomes for reconciliation.")
    parser.add_argument("--dry-run", action="store_true", help="Compute payload sizes without sending to Supabase")
    parser.add_argument("--leagues", default=os.environ.get("LEAGUE_IDS", ""), help="Comma-separated league IDs")
    parser.add_argument(
        "--days-back",
        type=int,
        default=None,
        help="Override the finished-fixture export lookback window in days.",
    )
    parser.add_argument(
        "--fixture-ids",
        default=None,
        help="Optional comma-separated explicit fixture IDs; bypasses the rolling date window.",
    )
    parser.add_argument(
        "--protect-empty-detail",
        action="store_true",
        help="Refuse to delete or publish completed fixture detail when either team has no source lineup rows.",
    )
    parser.add_argument(
        "--require-detail",
        action="store_true",
        help="Require non-empty source player statistics for both teams as well as lineups.",
    )
    parser.add_argument(
        "--atomic-fixture-detail",
        action="store_true",
        help="Publish each explicit fixture's detail through the target-side atomic publisher.",
    )
    parser.add_argument(
        "--provider-snapshot-id",
        type=int,
        default=None,
        help="Accepted provider snapshot ID to link to atomically published fixture detail.",
    )
    parser.add_argument(
        "--provider-snapshot-ids-json",
        default=None,
        help="Protected fixture-to-snapshot JSON map for one bounded atomic batch.",
    )
    parser.add_argument(
        "--upcoming-days",
        type=int,
        default=int(os.environ.get("EXPORT_DAYS_FORWARD", "45") or "45"),
        help="Number of upcoming days to export for scheduled fixtures.",
    )
    parser.add_argument(
        "--fixture-core-only",
        action="store_true",
        default=False,
        help="Export only seasons, rounds, teams, and fixtures for lightweight refresh runs.",
    )
    parser.add_argument(
        "--skip-odds-snapshots",
        action="store_true",
        default=False,
        help="Skip exporting odds_snapshots (reduces Supabase load)",
    )
    parser.add_argument(
        "--skip-odds-outcomes",
        action="store_true",
        default=False,
        help="Skip exporting odds_outcomes (useful for fixture-only refresh runs)",
    )
    parser.add_argument(
        "--skip-prune",
        action="store_true",
        default=False,
        help="Skip pruning fixtures outside kept seasons.",
    )
    parser.add_argument(
        "--keep-all-seasons",
        action="store_true",
        default=False,
        help="Retain every provider season for the selected leagues.",
    )
    parser.add_argument(
        "--report-json",
        default=os.environ.get("SUPABASE_EXPORT_REPORT_JSON", ""),
        help="Optional path to write detailed export report (including timeout splits/missed fixture deletes).",
    )
    parser.add_argument("--source-generation-refresh-report", default="",
                        help="Complete provider source-only retrieval report to certify independently")
    parser.add_argument("--source-generation-kind", choices=("primary", "fallback"))
    args = parser.parse_args()
    source_retrieval = None
    if args.source_generation_refresh_report or args.source_generation_kind:
        if (not args.source_generation_refresh_report or not args.source_generation_kind
                or not args.fixture_core_only or not args.strict or args.dry_run
                or not args.skip_prune or args.fixture_ids or args.atomic_fixture_detail):
            raise SystemExit("Source generation requires strict source-only export, complete retrieval report and no pruning")
        source_retrieval = load_retrieval_report(args.source_generation_refresh_report)

    batch_snapshot_ids: Dict[int, int] | None = None
    if args.provider_snapshot_ids_json is not None:
        if (args.provider_snapshot_id is not None or args.dry_run
            or not args.atomic_fixture_detail or not args.fixture_ids
            or not args.protect_empty_detail or not args.require_detail
            or not args.keep_all_seasons or not args.skip_odds_snapshots
            or not args.skip_odds_outcomes or not args.skip_prune):
            raise SystemExit("batch snapshot map requires the guarded explicit-fixture detail flags")
        try:
            batch_snapshot_ids = load_batch_snapshot_ids(
                args.provider_snapshot_ids_json, args.fixture_ids
            )
        except (OSError, ValueError, TypeError) as exc:
            raise SystemExit(f"invalid batch snapshot map: {exc}") from exc

    if not args.dry_run and not args.fixture_core_only and not args.atomic_fixture_detail:
        raise SystemExit("Fixture detail export requires --atomic-fixture-detail; REST replacement is not quarantine-safe")

    require_env(args.dry_run)

    conn = get_conn()
    ensure_tables_exist(conn, FIXTURE_CORE_TABLES if args.fixture_core_only else REQUIRED_TABLES)
    ensure_fixture_columns(conn)

    league_ids = [int(x) for x in args.leagues.split(",") if x.strip()] if args.leagues else []
    source_manifest_fixtures = None
    if source_retrieval is not None:
        if sorted(league_ids) != source_retrieval["leagues"]:
            raise SystemExit("Source export leagues differ from the completed provider retrieval")
        source_manifest_fixtures = fetch_fixtures_by_ids(conn, source_retrieval["fixture_ids"])
    keep_ids = choose_keep_seasons(
        conn,
        league_ids if league_ids else None,
        keep_all=args.keep_all_seasons,
    )
    if source_manifest_fixtures is not None:
        keep_ids.update(row["season_id"] for row in source_manifest_fixtures if row["season_id"] is not None)
    if not keep_ids and source_retrieval is None:
        raise SystemExit("No seasons to export")

    seasons = fetch_seasons(conn, list(keep_ids))
    rounds = fetch_rounds(conn, list(keep_ids))
    explicit_fixture_ids = [
        int(value.strip())
        for value in (args.fixture_ids or "").split(",")
        if value.strip()
    ]
    fixtures = source_manifest_fixtures if source_manifest_fixtures is not None else (
        fetch_fixtures_by_ids(conn, explicit_fixture_ids)
        if explicit_fixture_ids
        else fetch_fixtures(
            conn,
            list(keep_ids),
            upcoming_days=args.upcoming_days,
            days_back=args.days_back,
        )
    )
    team_ids = {f["home_team_id"] for f in fixtures} | {f["away_team_id"] for f in fixtures}
    teams = fetch_teams(conn, list(team_ids))
    known_team_ids = {t["id"] for t in teams}
    filtered_fixtures = [f for f in fixtures if f["home_team_id"] in known_team_ids and f["away_team_id"] in known_team_ids]
    dropped = len(fixtures) - len(filtered_fixtures)
    pending_identities = []
    if args.strict and (dropped > 0 or source_retrieval is not None):
        unresolved = [f for f in fixtures if f["home_team_id"] not in known_team_ids or f["away_team_id"] not in known_team_ids]
        try:
            if source_retrieval is None:
                raise ValueError("no completed provider identity receipt")
            pending_identities = isolate_pending_identities(source_retrieval, unresolved)
        except (ValueError, TypeError, KeyError) as error:
            _write_json_report(args.report_json, {
                "status": "failed", "failed_stage": "fixture_source_identity", "dry_run": args.dry_run,
                "fixtures_selected": len(fixtures), "fixtures_with_valid_teams": len(filtered_fixtures),
                "missing_identity_count": dropped,
                "missing_fixture_ids": [row["id"] for row in unresolved[:50]],
                "identity_error": str(error),
            })
            raise SystemExit(f"Strict export refused unresolved team identities: {error}") from None
    if source_retrieval is not None and (
        {row["id"] for row in filtered_fixtures} | {row["id"] for row in pending_identities}
        != set(source_retrieval["fixture_ids"])
    ):
        raise SystemExit("Source export lost a fixture from the provider manifest")
    fixtures = filtered_fixtures

    if args.protect_empty_detail and not args.fixture_core_only:
        unsafe_detail_ids = validate_detail_payload(
            conn,
            fixtures,
            require_player_stats=args.require_detail,
        )
        if unsafe_detail_ids:
            if explicit_fixture_ids or args.require_detail:
                raise SystemExit(
                    "Refusing fixture-detail export because source detail is empty for completed "
                    f"fixture IDs: {unsafe_detail_ids[:50]}"
                )
            log.warning(
                "Skipping %s completed fixtures with incomplete source detail during rolling export: %s",
                len(unsafe_detail_ids),
                unsafe_detail_ids[:50],
            )
            unsafe_set = set(unsafe_detail_ids)
            fixtures = [fixture for fixture in fixtures if int(fixture["id"]) not in unsafe_set]

    fixture_ids: Set[int] = {f["id"] for f in fixtures}

    if args.log_detail_inventory:
        ordered_ids = sorted(fixture_ids)
        log.info("Detail inventory: %s fixtures", len(ordered_ids))
        for offset in range(0, len(ordered_ids), 100):
            log.info("Detail inventory offset %s: %s", offset, ordered_ids[offset:offset + 100])

    if args.fixture_core_only:
        fixture_players = []
        fixture_stats = []
        fixture_player_stats = []
        odds_snapshots = []
        odds_outcomes = []
        players = []
        player_team_history = []
        sidelined_players = []
    else:
        fixture_players = fetch_fixture_players(conn, list(fixture_ids))
        fixture_stats = fetch_fixture_statistics(conn, list(fixture_ids))
        fixture_player_stats = fetch_fixture_player_statistics(conn, list(fixture_ids))
        odds_snapshots = [] if args.skip_odds_snapshots else fetch_odds_snapshots(conn, list(fixture_ids))
        odds_outcomes = [] if args.skip_odds_outcomes else fetch_odds_outcomes(conn, list(fixture_ids))

        player_ids: Set[int] = set()
        for fp in fixture_players:
            if fp.get("player_id"):
                player_ids.add(fp["player_id"])
        for fps in fixture_player_stats:
            if fps.get("player_id"):
                player_ids.add(fps["player_id"])

        players = fetch_players(conn, list(player_ids))
        player_team_history = fetch_player_team_history(conn, list(player_ids))
        sidelined_players = fetch_sidelined_players(conn, list(team_ids))

        # Apply the target contract before any destructive fixture-scoped
        # operation. upsert_table repeats this defensively, but doing it here
        # prevents a payload mismatch from being discovered only after rows
        # have been deleted.
        fixture_players = filter_rows_for_remote_schema("fixture_players", fixture_players)
        fixture_stats = filter_rows_for_remote_schema("fixture_statistics", fixture_stats)
        fixture_player_stats = filter_rows_for_remote_schema(
            "fixture_player_statistics", fixture_player_stats
        )

    log.info("Payload counts: seasons=%s teams=%s fixtures=%s players=%s", len(seasons), len(teams), len(fixtures), len(players))
    log.info("Payload counts: rounds=%s", len(rounds))
    log.info(
        "Payload counts: fixture_players=%s fixture_statistics=%s fixture_player_statistics=%s",
        len(fixture_players),
        len(fixture_stats),
        len(fixture_player_stats),
    )
    log.info(
        "Payload counts: player_team_history=%s sidelined_players=%s",
        len(player_team_history),
        len(sidelined_players),
    )
    log.info("Payload counts: odds_snapshots=%s odds_outcomes=%s", len(odds_snapshots), len(odds_outcomes))

    delete_stats: Dict[str, Dict[str, object]] = {}
    if fixture_ids and not args.fixture_core_only and not args.atomic_fixture_detail:
        log.info("Deleting existing fixture-scoped rows before upsert")
        deleted_fixture_players, missed_fixture_players = delete_fixture_rows("fixture_players", fixture_ids, args.dry_run)
        deleted_fixture_player_stats, missed_fixture_player_stats = delete_fixture_rows(
            "fixture_player_statistics", fixture_ids, args.dry_run
        )
        deleted_fixture_stats, missed_fixture_stats = delete_fixture_rows(
            "fixture_statistics", fixture_ids, args.dry_run
        )
        delete_stats["fixture_players"] = {
            "deleted": deleted_fixture_players,
            "missed_fixture_ids": missed_fixture_players,
        }
        delete_stats["fixture_player_statistics"] = {
            "deleted": deleted_fixture_player_stats,
            "missed_fixture_ids": missed_fixture_player_stats,
        }
        delete_stats["fixture_statistics"] = {
            "deleted": deleted_fixture_stats,
            "missed_fixture_ids": missed_fixture_stats,
        }
        deleted_odds_outcomes = 0
        missed_odds_outcomes: List[int] = []
        skip_odds_delete = os.environ.get("SUPABASE_SKIP_ODDS_OUTCOMES_DELETE", "1").strip().lower() not in {"0", "false", "no"}
        if not args.skip_odds_outcomes and not skip_odds_delete:
            deleted_odds_outcomes, missed_odds_outcomes = delete_fixture_rows("odds_outcomes", fixture_ids, args.dry_run)
        elif not args.skip_odds_outcomes and skip_odds_delete:
            log.info("Skipping odds_outcomes fixture-scoped delete (SUPABASE_SKIP_ODDS_OUTCOMES_DELETE enabled).")
        delete_stats["odds_outcomes"] = {
            "deleted": deleted_odds_outcomes,
            "missed_fixture_ids": missed_odds_outcomes,
            "delete_skipped": bool(skip_odds_delete),
        }
        missed_detail_deletes = sorted(
            set(missed_fixture_players)
            | set(missed_fixture_player_stats)
            | set(missed_fixture_stats)
        )
        if missed_detail_deletes and (explicit_fixture_ids or args.protect_empty_detail):
            raise SystemExit(
                "Refusing to publish fixture detail after incomplete target cleanup; "
                f"fixture IDs: {missed_detail_deletes[:50]}"
            )
        log.info(
            "Deleted rows: fixture_players=%s fixture_statistics=%s fixture_player_statistics=%s odds_outcomes=%s",
            deleted_fixture_players,
            deleted_fixture_stats,
            deleted_fixture_player_stats,
            deleted_odds_outcomes,
        )

    exported: Dict[str, int] = {}
    exports = [
        ("seasons", seasons, "id"),
        ("rounds", rounds, "id"),
        ("teams", teams, "id"),
    ]
    if source_retrieval is None:
        exports.append(("fixtures", fixtures, "id"))
    post_atomic_exports = []
    if not args.fixture_core_only:
        if args.atomic_fixture_detail and not args.dry_run:
            # The v2 RPC inserts missing player parents in the same transaction
            # as detail publication.  Keep dependent ancillary exports after
            # that boundary; do not REST-merge canonical player rows first.
            post_atomic_exports = [
                ("sidelined_players", sidelined_players, "id"),
                ("player_team_history", player_team_history, "id"),
            ]
        else:
            exports.extend(
                [
                    ("players", players, "id"),
                    ("sidelined_players", sidelined_players, "id"),
                    ("player_team_history", player_team_history, "id"),
                ]
            )

    if not args.fixture_core_only and (not args.atomic_fixture_detail or args.dry_run):
        exports.extend(
            [
                ("fixture_players", fixture_players, "fixture_id,player_id"),
                ("fixture_statistics", fixture_stats, "fixture_id,team_id,type_id"),
                ("fixture_player_statistics", fixture_player_stats, "fixture_id,player_id,type_id"),
            ]
        )

    def export_rows(rows_to_export):
        for table, rows, on_conflict in rows_to_export:
            log.info("Exporting %s (%s rows)", table, len(rows))
            exported_count, timeout_splits = upsert_table(table, rows, on_conflict, args.dry_run)
            exported[table] = exported_count
            if timeout_splits:
                log.warning("Timeout split recovery used for %s: %s split events", table, timeout_splits)

    # Fixture-detail publication depends on the core fixture/team rows.  Make
    # that ordering explicit even though the v2 RPC also preflights the FKs.
    export_rows(exports)

    atomic_published: Dict[str, int] = {}
    atomic_deferred: list[int] = []
    atomic_failures: list[Dict[str, object]] = []
    if args.atomic_fixture_detail and not args.dry_run:
        if psycopg2 is None or not SUPABASE_DB_URL:
            raise SystemExit("--atomic-fixture-detail requires SUPABASE_DB_URL and psycopg2")
        target_conn = psycopg2.connect(SUPABASE_DB_URL, connect_timeout=20)
        try:
            player_ids_by_fixture: Dict[int, Set[int]] = {}
            for detail_row in fixture_players + fixture_player_stats:
                detail_fixture_id = detail_row.get("fixture_id")
                detail_player_id = detail_row.get("player_id")
                if detail_fixture_id is None or detail_player_id is None:
                    continue
                player_ids_by_fixture.setdefault(int(detail_fixture_id), set()).add(int(detail_player_id))
            ordered_fixture_ids = sorted(fixture_ids)
            bulk_deferrals = (
                read_bulk_detail_deferrals(target_conn, ordered_fixture_ids)
                if not explicit_fixture_ids and args.provider_snapshot_id is None and batch_snapshot_ids is None
                else {}
            )
            for fixture_id in ordered_fixture_ids:
                if reason := bulk_deferrals.get(fixture_id):
                    atomic_deferred.append(int(fixture_id))
                    log.info("Deferred fixture %s: %s", fixture_id, reason)
                    continue
                try:
                    outcome = atomic_fixture_detail_publish(
                        target_conn,
                        fixture_id=int(fixture_id),
                        snapshot_id=(
                            batch_snapshot_ids[int(fixture_id)]
                            if batch_snapshot_ids is not None else args.provider_snapshot_id
                        ),
                        defer_quarantined=not explicit_fixture_ids,
                        player_dimensions=[
                            row
                            for row in players
                            if int(row["id"]) in player_ids_by_fixture.get(int(fixture_id), set())
                        ],
                        fixture_players=[row for row in fixture_players if int(row["fixture_id"]) == int(fixture_id)],
                        fixture_statistics=[row for row in fixture_stats if int(row["fixture_id"]) == int(fixture_id)],
                        fixture_player_statistics=[
                            row for row in fixture_player_stats if int(row["fixture_id"]) == int(fixture_id)
                        ],
                    )
                    if reason := outcome.get("deferred"):
                        atomic_deferred.append(int(fixture_id))
                        log.info("Deferred fixture %s: %s", fixture_id, reason)
                    else:
                        atomic_published[str(fixture_id)] = 1
                        if args.log_detail_inventory:
                            log.info("Published fixture %s", fixture_id)
                except Exception as exc:
                    failure = {
                        "status": "failed",
                        "failure_class": "database",
                        "stage": "atomic_fixture_detail_publish",
                        "fixture_id": int(fixture_id),
                        "error": str(exc)[-4000:],
                    }
                    if batch_snapshot_ids is not None:
                        atomic_failures.append(failure)
                        continue
                    _write_json_report(args.report_json, failure)
                    raise SystemExit(
                        f"Atomic fixture-detail publish failed for fixture {fixture_id}: {exc}"
                    ) from exc
        finally:
            target_conn.close()

    if batch_snapshot_ids is not None and atomic_failures:
        published_ids = {int(value) for value in atomic_published}
        published_players = {
            int(row["player_id"])
            for row in fixture_players + fixture_player_stats
            if int(row["fixture_id"]) in published_ids and row.get("player_id") is not None
        }
        published_teams = {
            int(fixture[key])
            for fixture in fixtures if int(fixture["id"]) in published_ids
            for key in ("home_team_id", "away_team_id") if fixture.get(key) is not None
        }
        post_atomic_exports = [
            ("sidelined_players", [row for row in sidelined_players
                                   if row.get("team_id") in published_teams], "id"),
            ("player_team_history", [row for row in player_team_history
                                     if row.get("player_id") in published_players], "id"),
        ] if published_ids else []

    if post_atomic_exports:
        export_rows(post_atomic_exports)

    if args.fixture_core_only or args.skip_odds_snapshots:
        exported["odds_snapshots"] = 0
    else:
        log.info("Exporting odds_snapshots (%s rows)", len(odds_snapshots))
        exported["odds_snapshots"], _ = upsert_table("odds_snapshots", odds_snapshots, "id", args.dry_run)

    if args.fixture_core_only or args.skip_odds_outcomes:
        exported["odds_outcomes"] = 0
    else:
        log.info("Exporting odds_outcomes (%s rows)", len(odds_outcomes))
        exported["odds_outcomes"], _ = upsert_table(
            "odds_outcomes",
            odds_outcomes,
            "fixture_id,bookmaker_id,market_key,selection_key,line",
            args.dry_run,
        )
    pruned = 0 if args.skip_prune else prune_fixtures(list(keep_ids), args.dry_run)

    summary = {
        **({"status": "degraded", "pending_fixture_ids": [row["id"] for row in pending_identities]}
           if pending_identities else {}),
        "dry_run": args.dry_run,
        "fixture_core_only": args.fixture_core_only,
        "explicit_fixture_ids": explicit_fixture_ids,
        "fixtures_selected": len(fixtures),
        "quarantined_detail_deferred": atomic_deferred,
        "keep_season_ids": list(keep_ids),
        "fixtures_exported": exported.get("fixtures", 0),
        "teams_exported": exported["teams"],
        "seasons_exported": exported["seasons"],
        "rounds_exported": exported["rounds"],
        "players_exported": exported.get("players", 0),
        "player_team_history_exported": exported.get("player_team_history", 0),
        "fixture_players_exported": exported.get("fixture_players", 0),
        "fixture_statistics_exported": exported.get("fixture_statistics", 0),
        "fixture_player_statistics_exported": exported.get("fixture_player_statistics", 0),
        "odds_snapshots_exported": exported["odds_snapshots"],
        "odds_outcomes_exported": exported["odds_outcomes"],
        "fixtures_dropped_missing_teams": dropped,
        "fixtures_pruned_other_seasons": pruned,
        "delete_stats": delete_stats,
    }
    if source_retrieval is not None:
        if psycopg2 is None or not SUPABASE_DB_URL:
            raise RuntimeError("Source generation requires a direct read-back database connection")
        # This independent commit remains true if the following delivery
        # publication fails. No wrapper timestamp can substitute for it.
        from jxd.sportmonks_client import SportMonksClient, SportMonksError

        def fetch_exit_fixture(fixture_id):
            try:
                return SportMonksClient(timeout=5, max_retries=1).fetch_single(
                    f"fixtures/{fixture_id}", params={"include": "participants;state"})
            except SportMonksError:
                raise ValueError(f"could not verify a provider fixture window exit: {fixture_id}") from None

        try:
            core_rows = filter_rows_for_remote_schema("fixtures", fixtures)
            if len(core_rows) != len(fixtures):
                raise ValueError("fixture core contains an incomplete managed projection")
            with closing(psycopg2.connect(SUPABASE_DB_URL, connect_timeout=20)) as source_conn:
                with source_conn, source_conn.cursor() as cur:
                    cur.execute("set transaction read only")
                    cur.execute("set local transaction_timeout = '8s'")
                    observed = read_source(cur, source_retrieval["requested_start"],
                                           source_retrieval["requested_end"], source_retrieval["leagues"])
                confirmed = confirm_window_exits(source_retrieval, observed, fetch_exit_fixture)
                with source_conn, source_conn.cursor() as cur:
                    cur.execute("set local transaction_timeout = '8s'")
                    cur.execute("set local lock_timeout = '5s'")
                    lock_source_writes(cur)
                    apply_window_exits(cur, confirmed)
                    expected_writes = upsert_fixture_core(source_conn, core_rows, defer_commit=True)
                    generation = build_generation(cur, source_retrieval, expected_writes, args.source_generation_kind,
                                                  runtime_release=os.environ.get("FIXTURE_SOURCE_RUNTIME_RELEASE", ""),
                                                  pending_identities=pending_identities)
                    generation["confirmed_window_exits"] = confirmed
                    record_generation(cur, generation)
        except (ValueError, psycopg2.Error) as error:
            summary["failed_stage"] = "fixture_source_generation"
            summary["source_generation_error"] = str(error) if isinstance(error, ValueError) else error.pgcode
            _write_json_report(args.report_json, summary)
            raise
        summary["fixtures_exported"] = len(core_rows)
        summary["fixture_source_generation"] = generation
    if batch_snapshot_ids is not None:
        summary["atomic_published_fixture_ids"] = sorted(int(value) for value in atomic_published)
        summary["atomic_failed_fixtures"] = atomic_failures
    _write_json_report(args.report_json, summary)
    print(json.dumps(summary))
    if atomic_failures:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
